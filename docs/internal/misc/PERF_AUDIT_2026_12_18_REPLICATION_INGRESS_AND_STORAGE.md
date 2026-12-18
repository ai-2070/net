# Performance audit: replication, ingress, RPC and storage (2026-12-18)

Written at `master` `c8b113c08`. Line numbers refer to that commit. Paths are
relative to `net/crates/net/` unless they start with `docs/`.

This pass was a static read of the current code; no runtime benchmarks were
run. Prior measured figures are cited from
`docs/internal/misc/PERF_AUDIT_2026_12_17_STREAMS_AND_NRPC.md` and the June
audits. Labels:

- **Code arithmetic** — derived from constants and control flow in the source.
- **Read** — confirmed in the cited code, not timed in this pass.
- **Prior measured** — measured by an earlier audit on the cited machine.

## Summary

| # | Opportunity | Evidence | Effect |
|---|---|---|---|
| 1 | Replica catch-up is capped at 8 KB per 500 ms | Code arithmetic | ~15.7 KiB/s per channel; 1 GiB backlog ≈ 18.6 h |
| 2 | Millisecond-scale work runs inline on the single ingress task | Read + prior measured | Stalls every peer's traffic |
| 3 | Paid-A2A journal reparses and rewrites the entire history | Read | Per-task cost grows with ledger size |
| 4 | nRPC responses are decoded and copied again; streaming replies rebuild channel state per chunk | Read | Per-response and per-chunk overhead |
| 5 | Capability-parts housekeeping full-scans every 50 ms | Prior measured | ~30% of one core at 20k origins |
| 6 | Storage write amplification and inline blocking I/O | Read | O(file/history) work on hot paths |
| 7 | Per-packet heap allocation and unconditional `Bytes` clone | Read + prior audit | Allocator and refcount pressure at packet rate |
| 8 | Stream grant drainer emits standalone ACK datagrams aggressively | Prior measured | ~15% of RPC CPU in the Dec 17 profile |

## 1. Replication catch-up runs at ~15.7 KiB/s, not 512 KiB/s

The Dec 17 audit estimated 512 KiB/s from the 256 KiB chunk default. The
response is also clamped to what fits in **one unfragmented packet**:

- `SYNC_REQUEST_CHUNK_MAX_DEFAULT` is 256 KiB
  (`src/adapter/net/redex/replication_step.rs:45`) and is passed to `tick`
  (`src/adapter/net/redex/replication_runtime.rs:1287`).
- A lagging replica emits a `SyncRequest` only from `on_tick`, which runs on
  the heartbeat interval (`replication_runtime.rs:850-890`). The default
  interval is 500 ms (`replication_config.rs:66`).
- `SYNC_RESPONSE_TRANSPORT_EVENT_BUDGET` is
  `MAX_EVENT_SIZE - SYNC_RESPONSE_FIXED_BYTES` = 8104 - 71 = **8033 bytes**
  (`replication_catchup.rs:72-80`), and `handle_sync_request` clamps the
  requested chunk to it (`replication_catchup.rs:327-328`).
- `send_subprotocol_to_node` refuses any payload above `MAX_EVENT_SIZE`
  (`src/adapter/net/mesh.rs:51504-51516`), and receiving a chunk does not
  schedule another tick (`replication_runtime.rs:1708-1900`).

**Code arithmetic:** at most 8,104 bytes every 500 ms = **16,066 B/s
(15.7 KiB/s) per channel**, or about 55 MiB/hour. A 100 MiB backlog takes
~1.8 hours; a 1 GiB backlog takes ~18.6 hours, regardless of link bandwidth.
A test explicitly pins the single-packet response shape
(`replication_catchup.rs:1593`).

**Fix direction:**

1. When `apply_sync_response_async` advances the tail and the leader is still
   ahead, request the next chunk immediately instead of waiting for the next
   heartbeat tick. This preserves one outstanding request while changing the
   ceiling to ~8 KiB per RTT.
2. Carry catch-up responses over a reliable/fragmenting stream, or allow
   multiple response frames per round, so the configured 256 KiB chunk budget
   is usable. Keep the leader bandwidth budget in force.

## 2. Work blocking the single ingress task

All UDP ingress runs through `dispatch_packet` on one task
(`src/adapter/net/mesh.rs:33119`). The following run inline on it.

### 2.1 Blob chunk verification

`BlobTransferEngine::finish_verified` hashes the fully reassembled chunk with
`blake3::hash` inline (`src/adapter/net/dataforts/blob/transfer.rs:644-650`),
reached synchronously from `dispatch_packet` via `engine.on_data`
(`mesh.rs:36864-36875`). **Prior measured:** 0.70 ms for 4 MiB and 2.9 ms for
16 MiB on the ingress task. Every other peer's packets wait for the hash to
finish.

**Fix direction:** offload the verification to the blocking pool, or verify
incrementally off the ingress path, mirroring the existing blob hashing
offload helpers in `src/adapter/net/dataforts/blob/mesh.rs`.

### 2.2 Scoped relay verifies before dedup

`decide_scoped_relay` verifies the Ed25519 envelope at
`src/adapter/net/behavior/org_scoped_relay.rs:830` before consulting the dedup
gate at `:840-850`. Every duplicate copy pays a full signature verification
before being dropped.

**Fix direction:** parse the outer identity fields without verifying, perform
a read-only dedup lookup, and only verify and insert on a miss. This preserves
the property that a malformed frame never primes the dedup gate.

### 2.3 Sensing leader rescans every announcement

Every capability announcement calls `reconcile_sensing_leader_fold`
(`mesh.rs:48107-48114`). That calls `legacy_interest_capability_ids`
(`src/adapter/net/behavior/sensing/rendezvous.rs:1647`), whose
`capability_ids_where` builds a `Vec` using `ids.contains(...)` per interest
(`rendezvous.rs:1661-1667`) — quadratic in distinct live interests.

**Fix direction:** maintain an indexed set of distinct capability ids by
capability class, as the organization path does, and avoid rescanning on
announcements that did not change the relevant projection.

### 2.4 Announcement forwarding and replay re-encode inline

Forwarding clones the announcement and calls `to_bytes()` before handing it
to the forwarding task (`mesh.rs:47960-47973`). Replay calls `ann.to_bytes()`
for every held announcement on every newly attaching peer
(`mesh.rs:48417-48437`).

**Fix direction:** retain pre-encoded announcement bytes and encode once per
hop increment; replay can reuse the encoded bytes instead of re-serializing
for each peer.

## 3. Paid-A2A journal is O(history) per operation

`A2aAdmissionJournal`:

- `lookup` reads and parses the entire JSON file
  (`sdk/src/a2a_journal.rs:2730-2739`).
- `mutate_if` loads and parses the whole file, applies one change, and
  `publish` serializes **pretty-printed JSON**, writes a temp file, fsyncs,
  and renames the whole document (`a2a_journal.rs:2294-2300`,
  `:2649-2673`).
- A single paid prepare performs a lookup, ledger check, and mutation across
  separate store calls (`sdk/src/mesh_a2a.rs:1689-1724`).

**Cost:** read and write volume grow with every retained admission and
attempt note. The journal already holds exclusive ownership.

**Fix direction:** keep authoritative state in memory behind the journal's
lock so `lookup` requires no disk I/O; persist compact JSON or an append-only
journal with periodic snapshots. The existing blocking worker, fsync, and
atomic rename can remain as the durability boundary.

## 4. nRPC response and streaming overheads

### 4.1 Unary response decode + full-frame copy

`prepare_response_to_caller` fully decodes the response payload just to test
for the large-response header (`src/adapter/net/mesh_rpc.rs:4784-4791`), then
`insert_rpc_route` allocates a new buffer and copies the entire frame
(`mesh_rpc.rs:4798`; `src/adapter/net/cortex/rpc.rs:148-159`). This happens
on every server-to-caller response.

**Fix direction:** pass the fragmentation flag from where the payload is
built, and encode `EventMeta || route || body` directly once.

### 4.2 Streaming reply channel rebuilt per chunk

All three streaming emitters `format!` the reply channel name, validate it,
and recompute channel hash and stream id per response chunk
(`mesh_rpc.rs:6414-6441`; the client-stream and duplex copies at `:6963` and
`:7622`). The unary path already caches this tuple.

**Fix direction:** cache the per-call reply channel tuple in each streaming
path as well.

### 4.3 Admission-header prefilter scans the whole frame

`strip_public_admission_header` and `ingest_relayed_org_revocations` run a
naive byte-window search over the entire request frame, body included
(`mesh_rpc.rs:1141-1144`, `:1193-1196`). The first runs on every public
request via `mesh_rpc.rs:895`.

**Fix direction:** search only the header section, or parse headers without
copying the body.

## 5. Capability-parts housekeeping full-scans every 50 ms

The housekeeping loop ticks every 50 ms unconditionally
(`src/adapter/net/capability_parts.rs:198`, `:2748-2763`) and runs
`receiver.tick`, `store.expire`, cache pruning, and several `retain` passes
under one lock (`capability_parts.rs:1711-1724`, `:1748-1795`). Expiry is
granular to whole seconds, so most passes cannot expire anything.

**Prior measured:** at 20,000 origins the two main scans alone (`tick` and
`expire`) took 15.2 ms per 50 ms pass — about 30% of one core (Dec 17 audit,
finding 7).

**Fix direction:** run expiry scans only when the second changes; use a
deadline-ordered structure for larger meshes. Keep receiver-window maintenance
on its own cadence so idle or unchanged stores do no scan work.

## 6. Storage write amplification and inline blocking I/O

### 6.1 Redex retention rewrites the surviving log

Compaction reads the entire `dat` file into memory and copies the surviving
tail (`src/adapter/net/redex/disk.rs:1592-1599`), and the disk-pressure path
calls it inline from the replication runtime. Cost is O(file size) memory and
copy plus rewrite time.

**Fix direction:** compact only past a threshold, stream-copy the tail without
loading the whole payload file, and run the compaction off the async runtime
thread if it is not already.

### 6.2 Redex batch append copies payloads under the lock

Every batch copies all non-inline payloads into a newly allocated `dat_buf`
while holding the file state lock (`redex/disk.rs:1282-1292`; lock held from
`redex/file.rs:840`). The index and timestamp buffers are also built there.

**Fix direction:** build buffers outside the lock or write payloads with
vectored I/O directly from their slices; avoid copying under the file-wide
lock.

### 6.3 Blob first store opens a Redex file synchronously

On cache miss, `open_chunk_file_cached` calls `redex.open_file` from the async
store path (`src/adapter/net/dataforts/blob/mesh.rs:2626-2638`), including
directory creation and generation lookup.

**Fix direction:** move the open to `spawn_blocking` or prefetch handles.

### 6.4 Payments rewrite the full engine state, sometimes twice

`mutate_json` acquires the global lock, loads and parses the whole engine
state, mutates it, serializes the whole file, writes, fsyncs, and renames
(`payments/src/policy/store.rs:389-399`). `publish_billing` then performs a
second full rewrite solely to set `billing_published`
(`payments/src/engine/mod.rs:2265-2271`).

**Fix direction:** keep engine state in memory with WAL/snapshot persistence.
At minimum, fold the `billing_published` update into the primary mutation or
persist it as a small separate marker.

## 7. Packet and event hot-path allocations

- `PacketReceiver::recv` clears, reserves `MAX_PACKET_SIZE`, and returns a
  frozen split (`src/adapter/net/transport.rs:333-337`); `NetSocket::recv`
  uses the same shape at `:322-338`. The June full-crate audit measured this
  as an ~8 KiB allocation per inbound packet; the shape is unchanged.
  **Fix direction:** receive into a pooled fixed-size buffer or `recvmmsg`
  slab and hand out reference-counted slices.
- `EventFrame::read_events` allocates a fresh `Vec<Bytes>` for each packet
  (`wire/src/protocol.rs:622-638`). **Fix direction:** iterate frames over
  `Bytes` slices or use a small inline container for the common one-event
  packet.
- Under the default `DropOldest` backpressure mode (`src/config.rs:69`),
  `push_with_backpressure` unconditionally clones `raw` before attempting the
  push (`src/shard/mod.rs:688-690`), even when the push succeeds. **Fix
  direction:** check fullness first under the producer-held shard lock, or
  restructure so ownership is retained and cloning happens only on the
  eviction path.

## 8. Stream grant drainer CPU

The Dec 17 CPU profile attributed about **15%** of unary RPC CPU to the
standalone stream-grant drainer and its sends. The drainer wakes immediately
on every enqueue (`mesh.rs:37435-37453`), swaps the pending map, groups by
session, and emits one control datagram per drained batch
(`mesh.rs:37501-37515`). Sparse but steady streams can therefore produce near
one ACK datagram per data packet.

ACK piggybacking was explicitly rejected. The remaining opportunity is to
micro-batch/coalesce grants (for example, a bounded 50–200 µs delay or a batch
threshold) and measure the throughput/latency tradeoff against the 1 ms safety
tick.

## Suggested order

1. Replication catch-up: trigger the next request immediately after progress,
   then investigate a multi-frame or streaming response path.
2. Ingress blocking: offload blob hashing and move scoped-relay dedup ahead
   of signature verification.
3. Paid-A2A journal: move authoritative state into memory and stop full-file
   reads on lookup.
4. nRPC response path: encode the route in place, pass the fragmentation flag,
   and cache the streaming reply channel.
5. Capability-parts housekeeping and storage write paths when workloads show
   large origin counts, large Redex logs, or payment state growth.

The combined slice order across all open performance audits is in
[`../plans/PERF_AUDIT_2026_12_18_REMEDIATION_PLAN.md`](../plans/PERF_AUDIT_2026_12_18_REMEDIATION_PLAN.md).
