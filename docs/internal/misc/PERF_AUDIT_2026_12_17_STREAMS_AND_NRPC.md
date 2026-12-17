# Performance audit: streams, nRPC and the ingress task (2026-12-17)

Written at `master` `90f03babb`. Line numbers refer to that commit. Paths are
relative to `net/crates/net/` unless they start with `docs/`.

> **Status (2026-12-17): findings 1, 2 and 3 are fixed** on
> `LZL0/performance`, and so is the peer scan in finding 6; see
> [What was fixed](#what-was-fixed). The rest of finding 6 and findings 4, 5
> and 7–9 are open. The sections below describe the code as audited, before the fixes.

The June audits (`PERF_AUDIT_2026_06_09_HOT_PATH.md`,
`PERF_AUDIT_2026_06_10_FULL_CRATE.md`) closed most of what they found.
`mesh.rs` has had 715 commits since 2026-06-13, so this pass looked mainly at
what was added after them.

## Summary

| # | Finding | Evidence | Effect |
|---|---|---|---|
| 1 | Stream senders sleep instead of waking when credit arrives | Measured, prototyped | 10 → 335 MB/s at default settings (8 KB events) |
| 2 | Three avoidable costs on every unary RPC call | Measured, prototyped | +15% calls/s at 64 independent callers |
| 3 | Many simultaneous first calls to a peer lock the caller out for 30 s | Observed, cause confirmed by test | Reliability, not speed |
| 4 | Replica catch-up is limited to one 256 KiB chunk per 500 ms | Read | About 512 KiB/s per channel |
| 5 | The paid-A2A journal rewrites its whole file on every change | Read | Cost per task grows with history |
| 6 | Work that blocks the single ingress task | Read, one part measured | Stalls every peer's traffic |
| 7 | Capability-parts housekeeping scans everything every 50 ms | Scans measured | Negligible at 1,000 origins, 30% of a core at 20,000 |
| 8 | nRPC response, streaming and admission overheads | Read | Not measured |
| 9 | Storage and payments write costs | Read | Not measured |

## What was fixed

| # | Change | Commit |
|---|---|---|
| 1 | A sender waiting on a full window is woken by the grant or SACK-range ack (`src/adapter/net/tx_progress.rs`). The backoff stays as the fallback and still bounds the total wait. The committed-prefix flush, large-response fragments and nRPC's chunk, upload and grant publishes wait the same way. | `352cbce75` |
| 3 | One caller per `(target, service)` subscribes to the reply channel and the others take its outcome; the first subscribe at a target goes alone (`src/adapter/net/single_flight.rs`). A subscribe that stalls is relieved by a waiter after 50 ms, and a membership request is repeated after 200 ms: sharing alone let one lost datagram hold up every later call. | `f3dddaa9b`, `2f7fef6f1` |
| 2 | The stranded-call walk runs only while a reply holds fragment budget. One 100 ms pass per node replaces the per-call timer. The node's own origin hash comes from its keypair. | `55a95c172` |
| 6 | A direct frame that misses the address lookup is resolved through `session_id_to_node` instead of a scan of every peer. | `f64b1ef42` |

Measured at `55a95c172` against `90f03babb`, Linux, six interleaved rounds,
medians:

| Workload | Before | After |
|---|---|---|
| Stream, 8,000 B events, 64 KiB window (default) | 10.4 MB/s | 319 MB/s |
| Stream, 8,000 B events, 256,000 B window | 105 MB/s | 514 MB/s |
| Stream, 1,024 B events, 64 KiB window (default) | 129 MB/s | 165 MB/s |
| Unary RPC, 64 independent callers | 126,900/s | 145,300/s (+14.5%) |
| Unary RPC, 16 independent callers | 96,500/s | 97,600/s (within noise) |
| Unary RPC, one call at a time | 7,600/s | 7,700/s (within noise) |
| Server streaming, 1 KiB chunks | 90,800/s | 97,700/s (+7.6%) |

The server still recomputes the *peer's* origin hash once per request
(`mesh_rpc.rs`, `authenticated_peer_origin`).

**Evidence labels.** *Measured*: timed in this audit. *Read*: the code was
checked at the cited lines, but the cost was not timed. Anything inferred is
called out where it appears.

## How this was measured

- **Machine:** 32 logical CPUs, Windows 11. Linux numbers are from a
  `rust:1` container on Docker Desktop (WSL2), with no CPU limit. Windows
  numbers are native.
- **Build:** release, thin LTO, 16 codegen units; SDK features `net`, `cortex`.
  This is not the shipped profile (full LTO, 1 codegen unit).
- **Load:** two `Mesh` nodes in one process over loopback UDP, on a tokio
  runtime with 4 worker threads.
- **A/B runs:** one binary with a runtime toggle per change. The RPC arms were
  interleaved over 6 rounds; the tables give medians.
- **Loopback limits:** real links add latency and loss, and this setup shows
  neither.

---

## 1. Stream senders sleep instead of waking when credit arrives

**Where:** `send_with_retry` (`src/adapter/net/mesh.rs:56805`), `send_blocking`
(`:56833`), and `await_credit_or_stall` (`:295`), which the multi-packet flush
paths use.

When the stream's credit window is full, the send returns `Backpressure` and
the helper sleeps 5 ms, doubling to a 200 ms cap. The receiver's `StreamWindow`
grant usually lands far sooner, at `mesh.rs:35236` (`state.apply_grant`), but
nothing signals the waiting sender. At the default 64 KiB window, 8 KB events
fill the window after a few packets, so throughput is set by the sleep and not
by the link.

**Measured** (reliable stream, one event per call, Linux). The prototype wakes
the sender on every applied grant and keeps the backoff as a fallback. Each
arm ran twice; ranges show both runs.

| Event size | Window | Today | Prototype |
|---|---|---|---|
| 8,000 B | 64 KiB (default) | 10.3–10.4 MB/s | 334–336 MB/s |
| 8,000 B | 256,000 B | 100–137 MB/s | 509–533 MB/s |
| 1,024 B | 64 KiB (default) | 135–141 MB/s | 167–170 MB/s |

Windows, stock build, against a loop that retries at once instead of sleeping
(an upper bound, since it burns CPU):

| Event size | Window | Today | Immediate retry |
|---|---|---|---|
| 8,000 B | 64 KiB (default) | 4.8 MB/s | 695 MB/s |
| 8,000 B | 256,000 B | 507 MB/s | 831 MB/s |
| 1,024 B | 64 KiB (default) | 143 MB/s | 146 MB/s |

**Who is affected**

- The Node, Python and C/Go bindings call the same two helpers.
- Blob transfer sends every frame through `send_with_retry`
  (`src/adapter/net/dataforts/blob/transfer.rs:796`) with a 256,000 B window.
  The comment on `TRANSFER_STREAM_WINDOW_BYTES` calls the backoff "negligible
  on the loopback-latency-bound path". The 256,000 B rows above disagree. They
  used an unscheduled stream, and no blob transfer was timed end to end.
- nRPC has the same shape with 1–32 ms naps: `mesh_rpc.rs:2543` and
  `:4196` (grants), `:2809` (uploads), `:4631` (streamed reply chunks). Not
  measured.

**Fix direction**

- Add a per-stream wake on grant application. The prototype used one
  process-wide `Notify`, which wakes every waiter and is not suitable to ship.
- `net-mesh-wire` is tokio-free, so the signal has to live in core or go
  through a hook.
- Register the waiter before retrying the send, or a grant that lands between
  the refusal and the wait is missed.
- Keep the timed fallback: a full scheduler queue also returns `Backpressure`,
  and no grant follows that.

---

## 2. Three avoidable costs on every unary call

1. **Stranded-call sweep.** `register_large` (`src/adapter/net/cortex/rpc.rs:9307`)
   calls `sweep_stranded_unary` (`:9228`) on every call. It walks the pending
   map until it has seen its maximum number of entries, so with few calls in
   flight it visits every DashMap shard. Each visited shard costs a lock and an
   `Arc` allocation. The shard count grows with the number of CPUs.
2. **Recomputed origin hash.** `EntityId::origin_hash()`
   (`src/adapter/net/identity/entity.rs:47`) runs keyed BLAKE2s each time, while
   `EntityKeypair::origin_hash()` (`:282`) returns a cached value. These sites
   use the slow one: `mesh.rs:50813`, `:50865` and `:38998`. The server also
   recomputes the peer's hash on each request (`mesh_rpc.rs:645`); the
   prototype did not change that one.
3. **Per-call 100 ms timer.** `mesh_rpc.rs:9068` creates a `tokio::time::interval`
   for every call, to notice a session that died.

**Measured** (32 B JSON echo, Linux, median of 6):

| Change | 64 independent callers | 16 independent callers | 64 calls driven by one task |
|---|---|---|---|
| Today | 134,418/s | 103,933/s | 94,250/s |
| No sweep | 147,432/s (+9.7%) | 109,613/s (+5.5%) | 119,246/s (+26.5%) |
| Cached origin hash | 138,573/s (+3.1%) | 104,386/s (+0.4%) | 102,234/s (+8.5%) |
| No timer | 135,509/s (+0.8%) | 104,266/s (+0.3%) | 97,389/s (+3.3%) |
| All three | **154,588/s (+15.0%)** | 110,165/s (+6.0%) | 136,055/s (+44.4%) |

With all three, median latency at 64 independent callers fell from 471 to
407 µs. A single call at a time (about 123 µs) did not change.

**Read the first column as the headline.** In the last column one task drives
every call, so caller-side CPU is the bottleneck and any saving there is
exaggerated. `sdk/benches/nrpc_qps.rs` has that same shape.

**Fix direction**

- **Sweep:** it protects the node-wide fragment budget from entries whose
  receiver is gone, so the protection has to move, not disappear. Options are
  to check `tx.is_closed()` when a fragment arrives for the entry, or to sweep
  on every Nth registration. The sweep also always starts at the first shard,
  so past its limit it keeps inspecting the same entries.
- **Origin hash:** use `self.identity.origin_hash()`.
- **Timer:** it exists for correctness. Replace it with a cancel driven by
  session retirement, or one node-wide check. The prototype removed it without
  a replacement, so its figure is an upper limit.

---

## 3. Many simultaneous first calls lock the caller out

This is a reliability finding that came out of the benchmark.

> **Confirmed while fixing it.** The refusals are `Unauthorized`, 16 are
> counted, and 64 first calls to 64 *different* services fail the same way,
> since the limit is per peer. Nodes with no channel registry are unaffected;
> the SDK installs one.

**Observed:** on a fresh pair of nodes, 64 tasks each making their first call
to the same service failed with `NoRoute … membership request rejected:
RateLimited`. Retrying every 1 ms, they were still failing when the 4 s run
ended. With 8 tasks nothing failed, and neither did 64 tasks after one warm-up
call.

**Cause:**

- `ensure_reply_subscription_pass` (`mesh_rpc.rs:9313`) does not combine
  concurrent callers. Each one subscribes to the same reply channel until one
  success is cached.
- The target refuses those subscribes as `Unauthorized` until it has pinned
  this node's identity from its announcement.
- Each refusal counts in `record_auth_failure` (`mesh.rs:49488`). The default
  limit is 16 failures in 60 s, followed by a 30 s throttle (`mesh.rs:4265`).
- `RateLimited` is not retried inside the call.

**Fix direction:** let one caller per `(target, service)` do the subscribe while
the others wait for its result.

---

## 4. Replica catch-up runs at about 512 KiB/s

`src/adapter/net/redex/replication_step.rs:241` sends at most one `SyncRequest`
per heartbeat tick. The defaults are 500 ms (`replication_config.rs:66`) and
256 KiB (`replication_step.rs:45`), so a 1 GiB backlog takes about 35 minutes
whatever the bandwidth. This is arithmetic from the defaults, not a timed
catch-up.

The cadence is deliberate: the comment there relies on it to bound repeated
requests.

**Fix direction:** when a response advances the tail and the leader is still
ahead, request the next chunk immediately. Keeping one request outstanding
preserves the bound, and the leader's bandwidth budget still applies.

---

## 5. The paid-A2A journal rewrites its whole file on every change

`mutate_if` (`sdk/src/a2a_journal.rs:2649`) loads and parses the whole file,
applies the change, then publishes the whole state as pretty-printed JSON
(`:2294`). `lookup` also loads the whole file. A paid submit does several of
these.

Nothing in the SDK was found to call `prune` on its own, so the cost of each
task grows with history unless the application prunes.

The blocking worker, the fsync and the atomic rename are deliberate and should
stay.

**Fix direction:** the journal already has a single owner, so keep the state in
memory and stop reloading it. Serialize compact JSON. Longer term, append the
ledger rather than rewriting it.

---

## 6. Work that blocks the single ingress task

All UDP ingress runs through `dispatch_packet` on one task, which is the
structural limit recorded as §2.11 in the June full-crate audit. Anything slow
in there delays every peer.

- **Blob chunk hashing.** `finish_verified` (`dataforts/blob/transfer.rs:644`)
  hashes the whole chunk inline, called from `mesh.rs:36594`. BLAKE3 alone
  measured 0.70 ms for 4 MiB and 2.9 ms for 16 MiB. The store path already
  offloads large hashes. *Fix:* hash incrementally per frame, or offload.
- **Scoped announcements verify before dedup.** `decide_scoped_relay`
  (`behavior/org_scoped_relay.rs:827`) checks the Ed25519 signature before the
  duplicate gate, so every duplicate copy costs a full verify. The ordering
  keeps a malformed frame from priming the gate. *Fix:* look the key up
  without inserting, then verify, then admit.
- **Unknown session ids scan every peer.** On the direct path a miss falls back
  to `peers.iter().find(..)` (`mesh.rs:33504`), before any authentication. The
  routed path uses `session_id_to_node` for the same lookup (`:33300`).
  *Fixed* in `f64b1ef42`: the index is used here too.
- **Sensing leader rescans on every announcement.** With sensing coalescing on,
  `mesh.rs:47812` collects every legacy capability id with live interest, and
  the de-duplication is a linear search per entry
  (`behavior/sensing/rendezvous.rs:1657`). *Fix:* keep an index by capability,
  as the org path does.
- **Announcement forwarding.** Each forwarded announcement is cloned and
  re-encoded to JSON inline (`mesh.rs:47659`). Replay to a new session also
  re-encodes every held announcement (`:48130`), off the ingress task. *Fix:*
  encode in the forward task and keep the encoded bytes.
- **Scoped relay gate sweep.** Once a second, the first scoped announcement
  scans the whole gate (`org_scoped_relay.rs:362`). Only matters at large org
  scale. *Fix:* a deadline-ordered queue.
- **Scoped store at capacity.** A new key arriving at a full store triggers
  expiry sweeps (`behavior/org_scoped_store.rs:436`). Failing closed is
  deliberate; the repeated scan is not needed.
- **Session projection rebuild.** A peer's first identity pin rebuilds the rows
  for every peer (`build_session_rows`, `mesh.rs:11990`). The rebuild is
  deliberate for correctness, so changing it needs a design decision.

---

## 7. Capability-parts housekeeping

`housekeeping` (`src/adapter/net/capability_parts.rs:1711`) runs every 50 ms
(`PARTS_TICK`, `:198`) and walks every held entry. It runs on its own task but
holds the lock that inbound parts need. Expiry is compared in whole seconds, so
most passes cannot expire anything.

**Measured:** the two main scans, `CapPartReceiver::tick` and
`EntryStore::expire`, on synthetic data with 20 entries per origin:

| Origins | Time per 50 ms pass | Share of one core |
|---|---|---|
| 100 | 0.014 ms | 0.0% |
| 1,000 | 0.28 ms | 0.6% |
| 5,000 | 1.7 ms | 3.5% |
| 20,000 | 15.2 ms | 30.3% |

This is not worth fixing for meshes of about 1,000 origins or fewer.

**Fix direction:** run the expiry scans only when the second changes; for larger
meshes, keep a deadline index as the capability fold does.

---

## 8. nRPC: smaller costs, not measured

- **Responses are decoded and copied again before sending.**
  `prepare_response_to_caller` (`mesh_rpc.rs:4759`) decodes the frame it was
  just handed to look for one header, then `insert_rpc_route`
  (`cortex/rpc.rs:148`) copies the whole frame to add the 8-byte route.
  *Fix:* write the route while encoding, and pass the flag through.
- **Streaming replies rebuild the reply channel per chunk.**
  `mesh_rpc.rs:6389` formats the name, validates it and hashes it for every
  chunk. The unary path caches this, and the comment there calls the streaming
  case a follow-up.
- **Admission header checks search the whole frame, body included.**
  `mesh_rpc.rs:1141` and `:1193` do a naive byte-window search per request.
  *Fix:* look only at the header section.
- **Protected streaming takes several registry locks per chunk.**
  `send_charged` (`cortex/rpc.rs:2457`) reserves bytes and opens a commit for
  each chunk. This exclusion is deliberate; only the cost of the locks is open
  to change.

---

## 9. Storage and payments: not measured

- **Persistent blob chunks are one RedEX file each.** The first store of a chunk
  opens its file synchronously on the async path (`dataforts/blob/mesh.rs:2626`,
  `redex/disk.rs:358`), including directory creation and generation lookup.
  *Fix:* move the open to the blocking pool.
- **Retention rewrites the whole surviving log.** `redex/disk.rs:1590` reads the
  full data file and copies the tail. The disk-pressure path calls it inline
  from the replication runtime (`replication_runtime.rs:2315`). *Fix:* compact
  only past a threshold.
- **Batch appends copy every payload under the file lock**
  (`redex/disk.rs:1282`). The lock itself is §5.9 of the June audit and is
  still open.
- **Billing rewrites the engine store to set one flag.** `publish_billing`
  (`payments/src/engine/mod.rs:2255`) does a separate state write for
  `billing_published`. *Fix:* fold it into the next write to that record.
- **The SDK `EventStream` clones each event out of its buffer**
  (`sdk/src/stream.rs:137`). Minor: the payload itself is reference-counted.

---

## Where unary RPC time goes

CPU profile (`perf`, cpu-clock) of the stock build at 64 calls in flight, driven
by one task:

- 53% of samples are in the kernel. Sending packets accounts for about 30% of
  all samples.
- The stream-grant drainer (`spawn_stream_grant_drainer_loop`) accounts for
  about 15%, counting the sends it makes. These are standalone ACK/credit
  packets.
- BLAKE2s is 2.5%, most plausibly finding 2's origin hash.

## Already planned elsewhere

- **ACK piggybacking** (`docs/internal/plans/NRPC_ACK_PIGGYBACK_PROTOCOL_PLAN.md`)
  would remove much of the grant traffic above, but it will not be built
  (owner decision, 2026-12-17).
- **Org-protected calls** re-verify every credential signature on each call.
  `docs/internal/plans/ORG_CALL_CREDENTIAL_CACHE_PLAN.md` covers it.
- **Still open from June:** single-task ingress (§2.11), one send syscall per
  packet by default (§2.1), and a `String` id per delivered event (§2.3).

## Suggested order for what is open

1. **Finding 6, first two items.** Each is contained.
2. **Findings 4 and 5.** Time them first, to confirm the read.

Findings 7–9 can wait for a workload that shows them.
