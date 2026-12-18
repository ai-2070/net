# Performance audit follow-up: transport, publish, MeshDB, MeshOS and client paths (2026-12-18)

Written at `master` `c8b113c08`. Line numbers refer to that commit. Paths are
relative to `net/crates/net/` unless they start with `docs/`.

This is a second static pass after
`docs/internal/misc/PERF_AUDIT_2026_12_18_REPLICATION_INGRESS_AND_STORAGE.md`.
It does not repeat that file's findings (replication catch-up, inline blob
verification, scoped-relay dedup ordering, sensing rescan, A2A journal,
nRPC response decode+copy, capability-parts scans, Redex batch write
amplification, etc.) or the open findings in the June and December 17 audits.
Where a finding is adjacent to an earlier one, only the distinct mechanism is
described. No runtime benchmarks were run in this pass.

Labels:

- **Code arithmetic** — derived from constants and control flow in the source.
- **Read** — confirmed in the cited code, not timed in this pass.

## Summary

| # | Opportunity | Evidence | Effect |
|---|---|---|---|
| 1 | Reliable stream packets take extra shard locks, reliability mutexes and heap allocations | Read | Per-packet overhead on reliable streams |
| 2 | Retransmit tick walks every stream three times per 25 ms; NACK/SACK scans are superlinear | Read | Idle work and contention scale with open streams; loss recovery slows under window pressure |
| 3 | Routed/scheduled sends copy whole packets; full-size TX packets reallocate their 8 KiB buffer | Read | Allocator and memcpy overhead on relay and bulk-stream paths |
| 4 | Protected relay hops compute a full-packet BLAKE2s MAC twice per hop | Read | Gateway forwarding CPU scales with packet bytes twice |
| 5 | Linux batched receiver polls with a 1 ms sleep and rebuilds all 64 recv slots per syscall | Read | Up to 1 ms added latency and 1,000 idle wakeups/s on NetAdapter ingress |
| 6 | Token-gated publish verifies Ed25519 and clones config/capability state every publish | Read | Hard ceiling on authenticated publish throughput |
| 7 | nRPC routing and MeshDB planning scan all publishers / re-enter the capability fold | Read | O(publishers × tags) work per call or query |
| 8 | MeshDB cache deep-copies result sets under a global mutex and re-serializes plans per hit | Read | Large allocations and long cache-lock holds |
| 9 | Protected-call removal ledger grows without bound; large RPC fragments allocate metadata per chunk | Read | Unbounded memory growth; per-fragment garbage |
| 10 | Blob and Redex paths repeat hashing/copies, read tree leaves serially, re-register stripes, and checksum under the file lock | Read | Storage latency and write contention |
| 11 | MeshOS rebuilds and clones its snapshot twice per 500 ms tick and appends chains synchronously | Read | Control-plane CPU and event-loop stalls |
| 12 | Payments reopen lock files/parse JSON per operation, repair the billing tail per record, and allocate through `Value` for canonical encoding | Read | Per-payment persistence and signing overhead |
| 13 | MCP describes on every invoke and double-encodes JSON; SDK/A2A clients clone and re-encode payloads | Read | Added RPC round trips and client CPU/allocation |
| 14 | Smaller per-packet and infrastructure overheads | Read | Avoidable lock, syscall and wire work |

## 1. Reliable streams: per-packet tax and maintenance scans

### 1.1 Every reliable packet pays extra map locks, mutexes and allocations

- **RX:** `account_inbound_stream_packet` calls
  `session.get_or_create_stream_for_packet` (`src/adapter/net/mesh.rs:37137`),
  which uses `self.streams.entry(stream_id)`
  (`wire/src/session.rs:865-888`) — an exclusive DashMap shard write guard
  even when the stream already exists. The same path then calls
  `stream.with_reliability` up to three times: `rx_ack_seq()` for the frontier
  (`mesh.rs:37162`), `on_receive(seq)` (`:37169`), and `rx_ack_seq()` again
  (`:37176`). Each call locks the stream's `reliability` mutex
  (`wire/src/session.rs:4287-4293`).
- **TX:** `admit_tx` does a `streams.get` plus a reliability lock
  (`wire/src/session.rs:1215-1233`); after the socket await,
  `TxTicket::commit` looks the stream up again and locks reliability again
  (`:1615-1623`). `send_on_stream` also allocates
  `Vec::with_capacity(64)` for every call, even a one-event send
  (`src/adapter/net/mesh.rs:56583`), and every reliable packet's descriptor
  allocates an `Arc` plus `events.to_vec()` (`mesh.rs:447-461`).
- **Effect:** a small reliable message pays several lock operations and at
  least two heap allocations; single-event blob/stream frames pay the full
  64-slot scratch allocation. Concurrent send/receive on one stream contends
  on the same DashMap shard and reliability mutex.

**Fix direction:** use a read fast path (`streams.get`) for existing streams
or store `Arc<StreamState>` values; return enough information from one
reliability closure to avoid the repeated locks; carry the admitted stream
state/epoch in `TxTicket`; store single-event descriptors inline (or behind
`Arc<[Bytes]>`) instead of allocating a `Vec` per packet; use a stack or
small-size seed for `current_batch`.

### 1.2 The 25 ms retransmit loop scans every stream repeatedly; NACK/SACK work is superlinear

- `RETRANSMIT_TICK` is 25 ms (`src/adapter/net/mesh.rs:117`). Each tick does
  four `peers.iter()` walks (`mesh.rs:37628`, `:37675`, `:37697`, `:37757`).
  Three of those walks iterate every stream in every session:
  `collect_timed_out_retransmits` (`wire/src/session.rs:910-916`),
  `take_failed_stream_ids` (`:967-975`), and `collect_gap_reports`
  (`:938-960`), each taking the stream reliability lock. Inside the first
  walk, `get_timed_out` `retain_mut`s over the entire pending window
  (`wire/src/reliability.rs:1480-1535`).
- `ReliableStream::on_nack` linearly scans the pending window for every
  missing sequence (`wire/src/reliability.rs:1390-1452`), and
  `on_ack_ranges` does a full `retain` scanning all `ranges` for each pending
  packet (`:1647-1715`). Worst-case work is proportional to
  `missing × pending` and `pending × ranges` with a window up to 16,384.
- **Effect:** even idle streams are walked and locked 40 times per second;
  loss episodes with large windows hit the worst paths precisely when the
  path is under stress.

**Fix direction:** maintain per-session pending/gap counters and a deadline
heap so idle sessions are skipped; combine the stream walks into one pass
that returns timed-out, failed, terminal and gap state together; index
`pending` by sequence offset (ring/array or binary search + bounded scan)
and merge sorted SACK ranges with a two-pointer pass instead of `retain`.

## 2. Forwarding, scheduling and packet copies

### 2.1 Router stats, scheduler and write-only timestamps

- `NetRouter::route_packet` takes `Instant::now()` at entry and again for
  `queued_at` (`src/adapter/net/router.rs:887,1009`), does a DashMap route
  lookup (`src/adapter/net/route.rs:1058-1063`), and calls `record_in` and
  `record_out` (`router.rs:975,1015`). Both stats calls go through
  `stream_entry_admitted`, which takes `stream_stats.entry(stream_id)` — a
  shard write guard even when the entry exists (`route.rs:1374-1425`).
  `record_in` also reads the clock (`route.rs:56-60`). `queued_at` is written
  in production and is never read.
- `FairScheduler::enqueue` takes a DashMap `streams.entry` write guard, clones
  the `Arc<StreamQueue>`, and calls `notify_one()` on every packet
  (`router.rs:454-491`). `dequeue` increments an atomic every call, clones
  the `ArcSwap` active-stream snapshot, and takes a DashMap read guard per
  candidate stream (plus a second full pass when quanta are exhausted)
  (`:499-600`).
- **Effect:** a forwarded or scheduled packet pays repeated shard
  write/read locks, atomic counter updates and clock reads on the router's
  hot path.

**Fix direction:** make stream stats read-mostly with an atomic update path
and a single combined `record_in_out`; remove or test-gate `queued_at`;
snapshot `(stream_id, Arc<StreamQueue>)` in `active_streams`; cache the
producer's queue handle; notify only on an empty-to-non-empty transition;
batch enqueue/dequeue updates where possible.

### 2.2 Routed and scheduled sends copy the full packet

- `WireRoute::frame` allocates `Vec::with_capacity(ROUTING_HEADER_SIZE +
  packet.len())` and copies the routing header and the entire packet for
  every routed send/retransmit/control packet
  (`src/adapter/net/mesh.rs:4957-4966`; used, for example, at `:51134` and
  `:37654`).
- `deliver_stream_packet` copies a scheduled stream packet with
  `Bytes::copy_from_slice(packet)` before enqueueing it
  (`mesh.rs:57077-57090`) even though the builder already returned an owned
  `Bytes`.
- `PacketBuilder` initializes a `MAX_PACKET_SIZE` (8,192-byte) buffer and
  hands it away with `split().freeze()` (`wire/src/pool.rs:18-29,98,320-321`).
  For a packet that fills 8,192 bytes, `split` leaves no remaining capacity,
  so the next build allocates a fresh 8 KiB buffer. The pool amortizes only
  packets smaller than the maximum.

**Fix direction:** write the routing header into the same pooled packet
buffer or reuse a per-session scratch buffer for routed sends; pass owned
`Bytes` into `QueuedPacket`; use a shared slab or per-packet allocation
strategy that does not hand away the entire builder capacity for full-size
frames.

### 2.3 Protected relay hops authenticate the full packet twice

`route_hop::compute_tag` feeds the complete inner packet into BLAKE2s
(`wire/src/route_hop.rs:150-168`). `open` verifies it for the inbound hop
(`:341-356`); `seal_into` copies the inner packet into the outbound envelope
and computes the tag again (`:206-236`). Every protected-hop forward pays two
full-packet scalar MAC passes in addition to the copy.

**Fix direction:** move the hop tag to a SIMD-accelerated keyed hash if the
wire format can change, or authenticate a reusable inner-packet digest
against the hop header so a forwarding node does not re-read the payload
twice. Keep buffer reuse (`seal_into`) in either case.

## 3. Linux batched receiver sleeps on every empty poll and rebuilds all slots

`BatchedPacketReceiver` calls `recv_batch(MAX_BATCH_SIZE)` and, when it
returns an empty batch, sleeps for 1 ms (`src/adapter/net/transport.rs:875-887`);
the same 1 ms sleep happens on `WouldBlock`/`Interrupted` (`:911-916`).
`BatchedTransport::recv_batch` calls `prepare_recv_slots(count)` before every
syscall (`src/adapter/net/linux.rs:339`), and `prepare_recv_slots` clears and
reserves all 64 buffers, zeroes every `sockaddr_in`/`mmsghdr`, and rewrites
the constant iovec fields (`linux.rs:426-450`), including when `recvmmsg`
immediately returns `EAGAIN` or only one packet arrives.

`BatchedPacketReceiver` is always used by `NetAdapter::spawn_receiver` on
Linux (`transport.rs:775`), and is used by the mesh receiver when
`batched_ingress` is enabled (`src/adapter/net/mesh.rs:32860-32873`). The
separate per-packet 8 KiB allocation in `collect_recv_slots` is already
reported in the Dec 18 audit and is not repeated here.

**Effect:** sparse arrivals pay up to 1 ms latency, an idle receiver wakes
1,000 times per second, and every poll does O(batch) setup work even with no
packets.

**Fix direction:** wait on socket readiness (tokio `AsyncFd`/epoll or a
blocking `recvmmsg` with a shutdown eventfd) instead of poll-and-sleep;
initialize the static parts of each `msghdr`/`iovec` once when slots are
allocated and reset only lengths per call; size the batch to recent
occupancy so a single-packet receive does not prepare 64 slots.

## 4. Publish authorization verifies Ed25519 and clones state per publish

For a registered channel, `publish_many` resolves the config with
`resolve_by_name`, which clones the whole `ChannelConfig` (including token
roots and publish-capability filters) on every publish
(`src/adapter/net/channel/config.rs:697-705,1243-1256`;
`src/adapter/net/mesh.rs:50312-50319`). If the channel has `publish_caps` or
requires a token, it also clones the local `CapabilitySet`
(`mesh.rs:50322-50327`), clones any held chain and builds a
`Vec<TokenChain>` of candidates (`:50372-50405`), then calls `can_publish`
(`:50320-50422`). `can_publish` reaches `token_gate`
(`channel/config.rs:525-560`), which calls `TokenChain::verify_authorizes`
(`identity/token.rs:886-904`) — full Ed25519 verification of every link.

`TokenChain::verify_authorizes_presigned` already exists
(`identity/token.rs:906-934`) and rechecks time bounds, revocation, root
anchoring, binding, continuity and scope while skipping only the immutable
signature check. The publisher's local self-check still uses the full
verification path on every event.

**Effect:** token-gated publishing spends a signature-verification pass plus
multiple allocations per event; ACL-only channels still clone the config and
capability set per publish.

**Fix direction:** store channel configs and the local capability snapshot
behind cheap `Arc`/`ArcSwap` handles; cache a chain's verification status
keyed by chain identity plus roots/revocation epoch and call
`verify_authorizes_presigned` on subsequent publishes; reuse a candidate
buffer and avoid rebuilding `TokenChain::single` wrappers per call.

## 5. Capability fold scans on nRPC routing and MeshDB planning

### 5.1 Service routing takes two fold snapshots and scans per candidate

`find_service_nodes` formats `nrpc:<service>` and calls
`find_nodes_matching` (`src/adapter/net/mesh_rpc.rs:8315-8321`).
`routable_service_candidates` formats the tag again and calls
`may_execute_batch` (`mesh_rpc.rs:8477-8482,8568-8578`), taking a second
capability-fold snapshot. `may_execute_batch` collects a `Vec<bool>`
(`src/adapter/net/behavior/fold/capability_bridge.rs:1431-1458`), and
`may_execute_with_caller` builds three temporary allow-list vectors per
candidate and copies every entry's allow-lists into them before checking for
a match (`capability_bridge.rs:1519-1568`).

**Effect:** each `call_service`/`call_service_streaming` takes the fold twice,
leaves a consistency window between discovery and authorization, and copies
all candidate allow-lists per call even though most targets have none.

**Fix direction:** add one fold-snapshot query that returns candidates that
carry `nrpc:<service>` and are already authorized for the caller; scan
borrowed entries directly and only copy allow-list data when needed; avoid
the intermediate `Vec<bool>`; derive caller axes once.

### 5.2 MeshDB coverage, lineage and predicate planning sweep all publishers

- `collect_coverage` calls `capability_tags_for_all`
  (`src/adapter/net/behavior/meshdb/planner.rs:1111-1147`), which builds a
  `HashMap<NodeId, Vec<String>>` and a tag-union allocation per publisher
  (`src/adapter/net/behavior/fold/capability.rs:1529-1539`). This runs for
  `plan_at`, `plan_between`, `plan_latest`, and `best_tip`
  (`planner.rs:528,579,610,1028`).
- `children_of` snapshots every publisher id and then calls
  `capability_tags_for` once per publisher, taking the fold lock once per
  node (`planner.rs:988-1000`). Lineage planning calls `best_tip` and
  `children_of` repeatedly (`planner.rs:837,872,879`).
- `filter_by_predicate` snapshots every publisher id, synthesizes an owned
  `CapabilitySet` per publisher, and clones its tags into a new `Vec` for
  predicate evaluation (`capability_bridge.rs:1967-1985`).

**Effect:** planning work grows with all publishers and all tags, not just
the queried chain or matching nodes, and lineage multiplies this by depth.

**Fix direction:** maintain reverse indexes for `causal:`/`fork-of:` tags;
perform coverage, children and predicate evaluation in one borrow-only fold
traversal; allocate owned capability sets only for matches; avoid
`synthesize_capability_set` for non-matching publishers.

## 6. MeshDB result cache and plan-key allocation

- `LruResultCache::get` holds the global cache mutex and returns
  `g.nodes[idx].value.clone()` (`src/adapter/net/behavior/meshdb/cache.rs:352-363`).
  `CachedResult` owns `Vec<ResultRow>`, and `ResultRow` contains
  `payload: Vec<u8>` (`meshdb/query.rs:440-449`), so a hit deep-copies every
  row and payload while holding the lock. A miss clones the whole row vector
  into the cache and streams the original (`meshdb/executor.rs:374-384`).
  The federated path adds `collected.clone()` and a
  `.into_iter().map(Ok).collect()` wrapper (`meshdb/federated.rs:223-255`).
  The cache may hold up to 256 MiB (`cache.rs:280-288`).
- `CacheKey::for_plan` serializes the whole `ExecutionPlan` with
  `postcard::to_allocvec` into a fresh `Vec<u8>` and hashes it with
  `DefaultHasher` on every query, including cache hits
  (`cache.rs:116-124`; call sites `executor.rs:360`, `federated.rs:219`).

**Fix direction:** store cached rows as `Arc<[ResultRow]>` (or share each
payload via `Bytes`/`Arc`), return an `Arc` clone from `get`, stream from the
shared buffer, and insert the same value into the cache without cloning.
Compute the plan key directly into a keyed hasher (or cache it on the plan)
rather than serializing the plan to a fresh allocation per query. Avoid the
intermediate `Vec<Result<...>>` in federated streaming.

## 7. Protected nRPC ledger and large-response fragments

- `ProtectedCallRegistry` has a `removals:
  Mutex<HashMap<(ProtectedCallKey, u64), usize>>` (`src/adapter/net/cortex/rpc.rs:4763`).
  Every successful removal locks it, clones the key and inserts/increments an
  entry (`cortex/rpc.rs:5674-5679`). The only reader is the observability
  accessor `removals()` (`:4882-4888`); there is no pruning or eviction. A
  long-lived node accumulates one entry per completed protected call.
- `rpc_large_response::emit` evaluates `encoded_len()` twice (`:75-82`), then
  for every 4 KiB fragment allocates a `Vec` for the header value, converts
  `HEADER` into an owned `String`, and allocates a one-element header `Vec`
  (`src/adapter/net/cortex/rpc_large_response.rs:87-98`). A 1 MiB response
  performs this for 256 fragments.

**Fix direction:** bound or compile-test the removal ledger, or replace it
with a ring/counter that does not grow per call. For fragmentation, use a
static or shared `Cow` header name, precompute metadata, and compute/encode
the body length once.

## 8. Blob, erasure and Redex storage paths

### 8.1 Blob store/publish repeats hashing and copies payloads for offload

- `store_dir` runs `chunk_payload(&bytes)` (`src/adapter/net/dataforts/dir.rs:426`),
  which hashes the inline payload or every chunk (`blob/blob_ref.rs:1065-1102`),
  then immediately computes `blake3::hash(&bytes)` over the whole payload
  again (`dir.rs:427`). The subsequent `adapter.store` re-runs
  `chunk_payload` for manifests (`blob/mesh.rs:3447`) or re-hashes an inline
  payload in `MeshBlobAdapter::store_chunk` (`mesh.rs:2697-2709`). This is
  up to three full BLAKE3 passes on one store, with `publish_blob_ref` also
  hashing before calling the adapter (`blob/dispatch.rs:263-265`).
- `emit_tree_chunk` and `store_chunk` copy every chunk at or above the
  offload threshold (128 KiB) with `Bytes::copy_from_slice` solely to pass an
  owned snapshot to `spawn_blocking` (`blob/mesh.rs:2252-2254,2697-2699`).
  Manifest storage copies the entire payload into a `Bytes` for concurrent
  slicing (`mesh.rs:3503`).
- On read, `resolve_payload` re-hashes the Small payload or every manifest
  chunk (`blob/dispatch.rs:83-107`), while `MeshBlobAdapter::fetch_chunk`
  already verifies each chunk (`mesh.rs:2871-2877`). The layered verification
  is an intentional trust boundary, but the built-in adapter pays for the
  same bytes twice.

**Fix direction:** add an owned-bytes/prehashed store seam so callers that
just chunked/hashed do not redo it; move bytes into the blocking hash task
instead of copying while borrowed; avoid copying the whole manifest payload;
allow a verified-adapter result or trusted marker to skip duplicate
verification at the dispatch boundary, preserving independent verification
for untrusted adapters.

### 8.2 Blob tree reads are serial; erasure leaves re-register stripes on every read

- `walk_tree_range` awaits child nodes sequentially
  (`blob/mesh.rs:2088-2102`), awaits each leaf chunk one at a time
  (`:2131`), and awaits erasure stripes one at a time (`:2208-2217,2362`).
  The manifest paths already use order-preserving `buffered(16)`
  (`:3662,3834`). Deep trees therefore serialize N chunk reads/hashes/locks.
- On every `ErasureLeaf` decode, the read path allocates a member hash
  vector per stripe and takes the global `stripe_index` lock
  (`mesh.rs:2181-2189`). `register_stripe` recomputes a BLAKE3 fingerprint
  over all member hashes before noticing the stripe is already registered,
  then clones the full `StripeRecord` into every member's list
  (`blob/stripe_index.rs:155-170`) — O(members²) hash storage. GC pin checks
  evaluate the presence predicate per member (`stripe_index.rs:184-199`).

**Fix direction:** batch tree leaf and stripe fetches with order-preserving
`buffered(N)`; fast-path stripe registration by the node/stripe id before
allocating or hashing; store `Arc<StripeRecord>` shared across members; derive
member presence from the refcount/bitmap instead of probing each chunk file.

### 8.3 Redex heap segments copy the live buffer on read→append interleaving; reads checksum under the global lock

- `HeapSegment::read` freezes the active `BytesMut` and returns a zero-copy
  `Bytes` slice (`src/adapter/net/redex/segment.rs:208-218`). The next append
  calls `ensure_mut` (`:119-133`); if any reader still holds a slice,
  `try_into_mut` fails and the segment allocates and copies the entire live
  region (up to the 3 GiB segment cap, `segment.rs:20`). A watcher or
  consumer retaining events across appends can trigger that copy on every
  append.
- `read_range`, `read_range_limited`, and `read_one` hold the file state
  mutex while `materialize` computes the xxh3 payload checksum for every
  returned payload (`redex/file.rs:1358-1372,1410-1435,1446-1454,1972-1989`).
  Every append also takes the state mutex, so a large read blocks writers for
  the duration of the checksum pass.

**Fix direction:** back heap segments with immutable chunks/slabs so appends
do not require copying a live region; snapshot `Bytes` slices under the lock
and verify checksums after releasing it (or track that heap-resident entries
were already checksummed at append, while retaining checks on disk/recovered
entries).

## 9. MeshOS control loop

### 9.1 Two full snapshots and ring clones every tick

`publish_snapshot` builds `MeshOsSnapshot::from_state` and then a second
structural `from_state_at` from the same state on every tick
(`src/adapter/net/behavior/meshos/event_loop.rs:1926-1959`; `from_state`
delegates to `from_state_at` at `snapshot.rs:568-570`). Each build clones the
entire `admin_audit_ring` and `log_ring` into new `Arc` arrays
(`snapshot.rs:827-845`), along with daemon maps, strings and failure records;
the loop then deep-compares the new structural snapshot with the previous one
(`event_loop.rs:1987-1989`). Defaults are a 500 ms tick
(`meshos/config.rs:63`), a 2,048-record log ring (`meshos/logs.rs:34`) and a
256-record admin audit ring (`meshos/ice.rs:716`). On desired-state
generation changes, `store_desired_view` also clones the whole `DesiredState`
(`event_loop.rs:748-756`).

The comment at `event_loop.rs:1969-1986` explicitly chooses this rebuild and
deep-equality design for robustness. The opportunity is to keep that
correctness property while maintaining an incremental structural revision
(or a version bumped by every mutating path, including time-triggered
transitions) and sharing immutable ring snapshots via `Arc`/copy-on-write
only when a ring actually changes.

### 9.2 Chain appends run synchronously on the loop and executor

Admin-audit and log recording push into the ring and then synchronously call
`admin_audit_appender.append` / `log_appender.append`
(`event_loop.rs:1401-1405,1458-1462`). The action executor similarly calls
`append_dispatched`/`append_failed` inline on its dispatch loop
(`meshos/executor.rs:703-706,733-759`). Those appenders serialize the record
and perform the Redex append on the calling task; a burst of log
lines or failures stalls reconcile ticks and action dispatch.

**Fix direction:** hand chain records to a bounded writer task with batching
or group commit; update the in-memory ring immediately with `chain_pending`,
and report append completion/failure back asynchronously.

## 10. Payments persistence and canonical encoding

- `LockGuard::acquire` creates parent directories and opens the `.lock`
  sidecar through `spawn_blocking` on every transaction
  (`payments/src/policy/store.rs:90-128`). `mutate_json_if_changed` then
  reads and parses the entire store (`store.rs:420-433`) even for read-only
  denial arms: `redeem_for_invocation` and `redeem_for_task` route all
  outcomes through this function and only skip the write when `dirty == false`
  (`payments/src/engine/mod.rs:2662-2671,2777-2781`). Read-only `re_verify`
  and `status` load the whole JSON store (`engine/mod.rs:2013-2021,3010-3018`).
- `BillingLog::append` runs for every billing event: reacquires the lock,
  calls `create_dir_all`, clones the file handle, runs `repair_torn_tail` in
  `spawn_blocking` (which reopens the file, checks metadata, seeks and reads),
  then writes and `sync_all`s the record
  (`payments/src/billing/mod.rs:120-191,275-315`). The clean path pays the
  handle clone and blocking repair task on every event.
- `canonical_bytes` and `signed_payload_bytes` serialize the envelope to a
  `serde_json::Value` and then walk it (`payments/src/core/canonical.rs:79-104`).
  The writer allocates a `String` for every integer, a `Vec<u8>` for every
  string/key, and collects/sorts every object's entries even when the
  `serde_json::Map` is already ordered (`canonical.rs:106-157`). Signing and
  verification each repeat the pass.

**Fix direction:** keep parsed payment state behind an in-process
generation/mtime cache and serialize mutations through one writer; reuse an
open lock-file handle; avoid per-append directory creation and tail-repair
unless the tail state is unknown; stream canonical encoding directly from a
serializer into the output buffer without building `Value`, sorting already
ordered maps, or allocating per scalar. Preserve the durable-write boundary
and cross-process lock semantics.

## 11. MCP bridge and client paths

### 11.1 MCP describes every invocation and re-fetches catalogs

`gated_invoke` calls `gateway.describe(id)` before every invocation for
schema validation and credential status (`adapters/mcp/src/serve/gated.rs:115-124`).
For `MeshGateway`, `describe_on` resolves the provider's catalog through
`fetch_catalog`, which performs an RPC and JSON encode/decode
(`serve/mesh_gateway.rs:256-281`). `search` fetches the full catalog from
every bridge provider on every search (`mesh_gateway.rs:539-560`), and
`promoted_pinned_tools` describes every approved pin on each `tools/list` and
background poll (`serve/shim.rs:392-412`).

**Fix direction:** add a TTL/versioned catalog and descriptor cache,
single-flight concurrent fetches, and invalidation on provider
`tools/list_changed` or explicit refresh; let invoke reuse cached schema and
credential-status data instead of describing first.

### 11.2 MCP shim/stdio double-encode and double-parse JSON

- `json_result` pretty-prints the data into a text content block while also
  storing the same value as `structured_content`
  (`adapters/mcp/src/serve/shim.rs:619-629`). `dispatch_tool` converts the
  result to a `Value` with `to_value_or_null` and serializes the JSON-RPC
  envelope again (`shim.rs:338-350,596-617`).
- The stdio client deserializes each line into `Incoming { result:
  Option<Value> }`, then `request<T>` calls `serde_json::from_value` to
  produce the typed result (`adapters/mcp/src/wrap/stdio.rs:301-307,495-514`).

**Fix direction:** use typed generic request/response decoding directly from
the line bytes, serialize the success result once, and avoid keeping both a
pretty text copy and a structured copy when the host supports structured
content (or emit a compact text copy).

### 11.3 SDK `EventStream` clones every buffered event and filter

`EventStream::poll_next` returns buffered events with
`this.buffer[this.buffer_idx].clone()` (`sdk/src/stream.rs:136-139`) and the
first event of a new batch with `this.buffer[0].clone()` (`:252-254`).
`StoredEvent` contains an owned `String id` and `Option<String> dedup_id`
(`wire/src/event.rs:24-44`), so every delivered event allocates on clone. Each
new poll also clones `opts.filter` into the request (`sdk/src/stream.rs:158-160`).

**Fix direction:** move events out of the buffer (`VecDeque::pop_front`,
`std::mem::take`, or an `Option` slot), store the filter/request template in
the stream and borrow it while constructing `ConsumeRequest`.

### 11.4 A2A body envelope double-parses and inflates payloads

`typed_body` parses the outer JSON body into a `Vec<u8>`, and handlers such
as `SubmitHandler` decode the inner JSON again (`sdk/src/mesh_a2a.rs:737-739,802`).
`json_ok` serializes the inner `Vec<u8>` as a JSON array of numbers
(`mesh_a2a.rs:745-751`), which inflates byte payloads several-fold and costs
encode/decode CPU on both sides. The comment at `:730-736` states the
envelope is kept for cross-version compatibility, and `raw_ok` already
provides a raw body for `describe` (`:753-767`).

**Fix direction:** negotiate a raw or base64 body envelope for the remaining
A2A verbs across the SDKs, keeping the legacy array shape for older peers
until the version boundary permits removal.

## 12. Smaller per-packet and infrastructure wins

- **Empty-map lookups on every datagram:** `dispatch_packet` calls
  `partition_filter.contains(&source)` (`src/adapter/net/mesh.rs:33121`), and
  UDP relay ingress calls `relay_clients.get(&from)` (`mesh.rs:33044`), even
  when the filter/map is empty. Gate both with an atomic non-empty count.
- **Replay bitmap and header work:** `ReplayWindow::shift_bitmap_up` shifts
  every bitmap word on each in-order packet (`wire/src/crypto.rs:751-801`);
  `PacketBuilder` builds `header.aad()` and `header.to_bytes()` separately
  per packet (`wire/src/pool.rs:272-273`); `PacketCipher::verify` allocates a
  `BytesMut` copy per heartbeat (`crypto.rs:1045-1062`). Use a ring-indexed
  replay window with a head counter, derive AAD and serialized header from
  the same field pass (or patch in place), and verify small heartbeats from a
  stack buffer.
- **Redex single-event disk append:** a non-inline append takes separate
  `dat_file`, `idx_file`, and `ts_file` mutexes and issues separate
  `write_all` calls, including the 8-byte timestamp sidecar
  (`src/adapter/net/redex/disk.rs:1069-1072,1113,1156`). Batch/group-commit
  small appends or co-locate the timestamp; the earlier audit covered the
  batch-copy-under-lock issue, not this per-event syscall/lock count.
- **Redundant MeshDB terminal frame:** after sending a `final = true` batch,
  the server still sends `MeshDbResponse::End` (`meshdb/transport.rs:1145-1153`),
  which the receiver already treats as redundant. Make it optional or remove
  it behind a version negotiation to save one encode/encrypt/send/decode per
  query.
- **FS blob path canonicalization:** `path_within_root` caches the root
  canonical path but still calls `std::fs::canonicalize(path)` for every
  fetch/exists/range (`dataforts/blob/fs.rs:194-213`). A directory-fd/openat
  containment check or cached resolution would remove a syscall per read.
- **Fold audit callbacks under write locks:** when an audit sink is installed,
  `Fold::apply` and replacement paths invoke `emit_audit` while holding both
  state and index write guards (`behavior/fold/mod.rs:428-458,500-505`; sink
  call at `:995-998`). The default sink is `None` (`behavior/fold/audit.rs:6-9`),
  but deployments that attach a durable or tracing sink block all fold
  readers/writers. Build owned audit events, drop the guards, then call the
  sink.
- **Aggregator snapshots:** `append_to_latest` clones the whole 32-entry
  buffer under the write lock (`behavior/aggregator/daemon.rs:144,601-613`)
  and eviction uses a nested scan (`:752-762`); query RPC paths use
  `latest_summaries()` deep clones instead of the Arc accessor
  (`aggregator/query_service.rs:157-184`). Lower impact because the cap is 32,
  but easy to make copy-on-write/indexed.

## Suggested order

1. **Publish authorization (section 4).** Caching chain verification and
   sharing config/capability snapshots removes a direct throughput ceiling on
   authenticated channels.
2. **Reliable streams and retransmit maintenance (section 1).** The per-packet
   locks/allocations touch every reliable message; the 25 ms scans scale with
   open streams.
3. **MeshDB cache and capability planning (sections 5-6).** `Arc` rows plus
   single-snapshot/borrowed planning remove the largest query-time copies.
4. **Blob and Redex storage (section 8).** Repeated hashing, serial tree reads,
   stripe re-registration and the Redex copy/checksum lock are all on
   data-plane paths.
5. **Routing/scheduled sends and Linux batched ingress (sections 2-3).** These
   are the main relay and NetAdapter data-plane costs.
6. **MeshOS, payments, MCP and SDK (sections 9-11).** Worth doing once the
   hot data paths above are covered, or earlier for deployments dominated by
   those surfaces.

The combined slice order across all open performance audits is in
[`../plans/PERF_AUDIT_2026_12_18_REMEDIATION_PLAN.md`](../plans/PERF_AUDIT_2026_12_18_REMEDIATION_PLAN.md).
