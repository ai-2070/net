# Performance audit third pass: core, clients, compute and control plane (2026-12-18)

Written at `master` `c8b113c08` (documentation HEAD `9fc2d04ec`). Paths are
relative to `net/crates/net/` unless prefixed `go/` (repository root).
All findings below are **static inference** from code inspection - no new
benches were run for this pass. Numbers are code arithmetic, not measurements.

> **Status (2026-12-18): open, planned.** Added to the
> [Dec 18 remediation plan](../plans/PERF_AUDIT_2026_12_18_REMEDIATION_PLAN.md)
> in slices 1.5, 2.5-2.8, 3.4-3.7, 4.4-4.6, 5.4-5.6, 6.1 and 6.4-6.5, plus
> updates to baseline 0.1 and slices 4.1/6.2. Findings already listed in an
> older subsystem analysis are marked **legacy-open** and listed separately
> at the end after re-verification against current code. Items in the main
> list are new in this pass.

## Summary

| # | Finding | Evidence | Effect |
|---|---|---|---|
| 1 | `BatchWorker::flush` allocates a full `max_size` `Vec` on every flush | `src/shard/batch.rs:351-355` | ~480 KiB alloc/free per flush per active shard; trickle traffic at 10 ms flushes churns tens of MiB/s |
| 2 | Consumer poll clones every event ID into the merge heap; cursor decode builds two maps + per-shard strings; poll holds an `ArcSwap` debt guard across the adapter await | `src/consumer/merge.rs:52-112,247-290`; `src/bus.rs:1313-1316` | Per-event/per-poll allocations; slow backend polls can delay topology swaps |
| 3 | SDK/FFI/binding boundaries still double-serialize or double-copy payloads (Rust SDK `Value`, Node `raw` + `Buffer`, Go/base64+JSON, Python raw ingest) | `sdk/src/net.rs:117-154`; `bindings/node/src/lib.rs:742-756,2253-2273`; `src/ffi/mesh.rs:1888-1913,2423-2455` | Per-event allocation/copy on every publish or consume path |
| 4 | FFI `net_poll` builds an owned JSON `String` and Go allocates 64 KiB + repeats the entire poll on overflow; `net_poll_ex` boxes each ID/payload | `src/ffi/mod.rs:1204-1240,1311-1364,1983-2004`; `go/net.go:572-611` | Large page serialization/copying, O(log n) retry work |
| 5 | Python async streams use `asyncio.to_thread` per page; `NetMesh.poll` detaches the GIL and enters `block_on` once per shard | `sdk-py/src/net_sdk/stream.py:168-172`; `bindings/python/src/lib.rs:2392-2407` | Executor wakeups / GIL transitions per poll |
| 6 | Replica placement resolves the full fold and synthesizes capability sets on every 500 ms tick; replication runtime also does per-tick file-lock/digest/Vec work | `src/adapter/net/redex/replication_placement.rs:146-166`; `replication_runtime.rs:1006-1020,1191-1258` | O(channels x publishers x tags) idle work plus allocations every tick |
| 7 | Load balancer still allocates/clones endpoint vectors per `select`, rebuilds and sorts the consistent-hash ring per call, and still clones `LoadMetrics` in least-latency/adaptive paths | `src/adapter/net/behavior/loadbalance.rs:902-921,1374-1412,1423-1439` | Per-event O(E) allocation and O(R log R) ring work; residual #149 clone sites |
| 8 | Periodic direct-upgrade and sensing loops scan peers/interests and take capability-fold locks before cheap filters; election RTT lookup is O(proximity nodes) per candidate | `src/adapter/net/mesh.rs:58063-58229`; `behavior/sensing/table.rs:319-343,560-572`; `redex/manager.rs:866-879` | Idle control-plane CPU and failover latency scaling |
| 9 | Greedy observer spawns a task and formats a `ChannelName` per event, locks the global cache twice, and clones the full local tag set even when the intent gate is disabled | `src/adapter/net/dataforts/greedy/runtime.rs:119-122,943-1027,1344-1374`; `greedy/admission.rs:156-184` | Per-event async scheduling, allocations and contention |
| 10 | `ReplayGuard::admit` performs an O(n) `retain` scan under one mutex on every protected-call admission; blind relay decodes and re-encodes each DATA payload | `src/adapter/net/behavior/org_stream_registry.rs:884-907`; `traversal/blind_relay.rs:383-418,749-781` | O(window) admission cost; 2x payload copies per relayed datagram |
| 11 | Org-revocation apply/publish reread, parse, clone, prune, serialize and rescan the whole state on every change | `src/adapter/net/behavior/org_revocation.rs:354-381,451-491,1010-1117,2802-2836` | O(retained floors/grants) CPU and JSON work per apply |
| 12 | MeshDB server walks every result row twice (size pass + encode pass) and sends a redundant `End` frame after the terminal `final = true` batch | `src/adapter/net/behavior/meshdb/transport.rs:120-125,1072-1117,1134-1153` | ~2x row serialization CPU plus one extra query frame |
| 13 | Deck tail streams deep-clone the whole `MeshOsSnapshot` every 100 ms and clone every ring record before the watermark filter; the TUI deep-clones the snapshot every 120 ms | `src/adapter/net/behavior/deck.rs:260-266,2103-2118,2247-2260,2316-2330`; `deck/src/app.rs:1050-1081` | ~30 full snapshot clones/sec plus ring clones; the TUI adds 8.3/sec |
| 14 | Cortex tasks/memories queries collect and sort all matches before applying `limit`; tasks watcher executes twice and recomputes/clones on every change; view reads re-parse JSON text per field | `src/adapter/net/cortex/tasks/query.rs:94-107`; `tasks/adapter.rs:385-394`; `tasks/watch.rs:138-151,179-188`; `view/state.rs:143-168` | O(tasks x watchers) clones and sort cost; per-read JSON parse |
| 15 | Payment quotes are decoded, integrity-checked and signature-verified more than once per payment; engine/spend retention sweeps scan all records per operation | `payments/src/flow/mod.rs:703-719,1028-1040,1280-1290`; `payments/src/engine/mod.rs:665-690,1274-1278,3023-3029`; `payments/src/policy/spend.rs:428-434,873-897` | Repeated Ed25519 verification and O(state) scans under the state lock |
| 16 | A2A purchase waits poll the whole JSON store every 250 ms up to 8 times and the per-key waiter map grows without cleanup; facilitator ops re-parse/re-serialize preserved JSON | `payments/src/flow/a2a.rs:104-108,873-891,2154-2203`; `payments/src/facilitator/client.rs:201-229` | Repeated full-store parses and unbounded waiter-map growth |
| 17 | Leaf inbound `on_datagram` already owns `Bytes` but copies the entire datagram into `open_packet`; cloning `parsed.payload` defeats in-place decrypt | `leaf/src/node.rs:3749-3770`; `leaf/src/session.rs:1002-1019` | Two packet-size allocations/copies per inbound leaf datagram |

## 1. Core event bus and consumer

### 1.1 `BatchWorker::flush` replaces the batch buffer with a full `max_size` Vec

`BatchWorker::flush` swaps `current_batch` for
`Vec::with_capacity(self.config.max_size)` (`src/shard/batch.rs:351-355`).
`BatchConfig::default` sets `max_size = 10_000`, `min_size = 1_000`, and
`max_delay = 10 ms` (`src/config.rs:323-328`). `InternalEvent` is a `Bytes`,
a `u64` timestamp and a `u16` shard id (`src/event.rs:239-249`), so 10,000
slots is roughly 480 KiB on 64-bit.

On a trickle workload that flushes one event every 10 ms, each flush
allocates and drops a 480 KiB buffer rather than reusing the adaptive batch
size or a pool. At 100 flush/s per active shard that is tens of MiB/s of
allocator churn even though one slot is used. The existing adaptive
`min_size`/`batch_size` logic does not size this replacement.

**Fix direction:** replace with `self.batcher.batch_size()` (or the actual
drained length) and grow on demand; preferably swap buffers with a small
per-worker freelist so capacity follows observed traffic instead of the
configured ceiling.

### 1.2 Consumer poll: per-event ID clone, per-poll cursor maps, held `ArcSwap` guard

- **InsertionTs merge heap clones every event ID.** `merge_by_insertion_ts`
  stores `id: String` in each heap `Head` and builds every next head with
  `e.id.clone()` (`src/consumer/merge.rs:52-112`, especially `:68,:95`). A
  10,000-event ordered page pays 10,000 `String` allocations/copies solely
  for tie-breaking, although the ID already lives in the queue's
  `StoredEvent`. Use heap keys holding only `(queue, ts, shard)` and compare
  current heads by reference, or a small `O(shards)` head scan for the
  common case.
- **Composite cursor decode allocates two maps and a String per shard on
  every poll.** `CompositeCursor::decode` base64-decodes to a temporary Vec,
  parses `HashMap<String, CursorPos>`, builds a second `HashMap<u16, ...>`,
  and calls `id.to_string()` for canonicality checking
  (`src/consumer/merge.rs:247-290`). A custom serde visitor can validate
  canonical decimal keys directly into the final compact map, eliminating
  the intermediate String map and per-shard `to_string` temporaries. (The
  base64 output allocation remains unless the cursor is cached.)
- **`EventBus::poll` holds an `ArcSwap::load()` debt guard across the async
  adapter poll.** `let merger = self.poll_merger.load(); merger.poll(request).await`
  (`src/bus.rs:1313-1316`). Topology writers call `poll_merger.store(...)`
  while holding `poll_merger_swap_lock` (`src/bus.rs:854-860,1133-1138`);
  `ArcSwap::store` waits for outstanding guards. A slow Redis/JetStream/long
  poll therefore holds the guard for the whole network round trip and can
  delay shard add/remove publication. Use `load_full()` and await on the
  owned `Arc`; in-flight polls keep their old merger alive while `store`
  publishes immediately.

## 2. SDK, FFI and binding boundaries

### 2.1 Rust SDK typed `emit` / `emit_batch` round-trip through `Value`

`Net::emit` calls `serde_json::to_value(event)`, wraps it in `Event::new`,
and passes it to `EventBus::ingest`, which serializes that `Value` tree again
in the shard path (`sdk/src/net.rs:117-124`; `src/bus.rs:1237-1244`;
`src/shard/mod.rs:738-741`). `emit_batch` repeats the `to_value` ->
`RawEvent::from_value` -> `to_vec` path for every element
(`sdk/src/net.rs:148-154`). Every typed Rust SDK publish builds a temporary
JSON DOM before producing the bytes the ring stores.

**Fix direction:** serialize `T` directly once with `serde_json::to_vec`
(or a pre-sized writer), create `RawEvent::from_bytes`, and call
`ingest_raw` / `ingest_raw_batch`. The typed API keeps the same schema
validation without an intermediate `Value` tree.

### 2.2 Node poll copies every payload twice

Both `Net.poll` and `NetMesh::map_events` compute:

```rust
let raw = e.raw_str().unwrap_or("").to_string();
let raw_bytes = Buffer::from(e.raw.to_vec());
```

(`bindings/node/src/lib.rs:742-756,2253-2273`). The payload is scanned and
copied into an owned `String`, then copied again into a separate `Buffer`
(and empty strings are still produced for non-UTF-8 payloads). Fix: return
one binary `Buffer` from native (prefer ownership transfer where N-API
allows it) and expose `raw` as an SDK-side lazy getter, or make `includeRaw`
opt-in. This affects both `poll` and `poll_shard`.

### 2.3 Poll/recv FFI and Go paths: temporary JSON, 64 KiB retries, boxed per-event slices

- **`net_poll` materializes the whole envelope as a heap `String` then copies
  it to the caller buffer.** `build_poll_envelope_json` builds a `Vec<EventOut>`
  and calls `serde_json::to_string` into an owned `String`
  (`src/ffi/mod.rs:1204-1240`); `net_poll` then `ptr::copy_nonoverlapping`s it
  into `out_buffer` (`:1357-1364`). The June RawValue fix removed the DOM tree,
  but the full temporary String and copy remain. On overflow (`:1331-1355`) it
  returns a fallback with the original cursor, and **Go `PollWith` allocates a
  new zeroed 64 KiB `make([]byte, bufferSize)` and calls `net_poll` again**,
  doubling until the buffer fits (`go/net.go:572-611`). Each retry repeats
  the backend poll and full envelope serialization, and each attempt allocates
  a growing zeroed buffer. Serialize directly into the caller buffer (or
  expose a required-size query / binary bulk ABI), and have Go keep a
  reusable growable slice.
- **`net_poll_ex` boxes each ID and payload separately.** The loop does
  `event.id.as_bytes().to_vec().into_boxed_slice()` and
  `event.raw.to_vec().into_boxed_slice()` per event
  (`src/ffi/mod.rs:1983-2004`): two heap allocations and copies per event
  (plus the array), freed one by one in `net_free_poll_result`. A contiguous
  arena with an offset/length table (or one allocation per family) removes
  the per-event allocation/free pattern; preserve the old ABI only if a
  versioned transition requires it.

### 2.4 Go `RecvShard` round-trips every payload through base64 and two JSON layers

`net_mesh_recv_shard` maps each event to `RecvEventJson { payload_b64:
encode_b64(&e.raw), ... }` and serializes the vector to a JSON string/CString
(`src/ffi/mesh.rs:2423-2455`). Go copies the C string to a Go string, unmarshals
the JSON, and base64-decodes every payload (`go/mesh.go:1298-1333`). Per
event this is bytes -> base64 String -> JSON String -> CString copy -> Go
string copy -> JSON parser -> base64 decode: several payload copies and
base64 CPU on every `RecvShard`. Add a binary bulk receive ABI (one contiguous
buffer + offsets, like the structured poll path) and copy each payload once
into Go slices.

### 2.5 Raw ingestion still copies owned strings and parses throwaway `Value`s

- **Node raw ingest:** `ingest_raw_sync`, `ingest_raw_batch_sync`,
  `ingest_fire`, and `ingest_batch_fire` take owned `String`/`Vec<String>`
  but call `RawEvent::from_str(&json)` / `.iter().map(...)`
  (`bindings/node/src/lib.rs:608-668`), which copies into fresh
  `Bytes` (`src/event.rs:168-171`). `ingest` also parses the entire string
  into `serde_json::Value` only to validate it and then calls the raw path
  again (`bindings/node/src/lib.rs:687-691`). Add
  `RawEvent::from_string(String)` that moves `String::into_bytes()` into
  `Bytes` (hashing in place) and iterate `events.into_iter()` in batch
  methods; validate with a lightweight `IgnoredAny`-style check or document
  the raw path as the pre-validated fast path.
- **Python raw ingest** has the same `&str`/`Vec<String>` -> `Bytes` copy in
  `bindings/python/src/lib.rs:732-738,772-778` (scout inspection); route
  owned Python `String`s through the same owning constructor.
- **FFI `net_ingest` / `net_ingest_batch` parse a JSON `Value` tree then
  re-serialize.** `net_ingest` uses `Event::from_str` and `bus.ingest`
  (`src/ffi/mod.rs:855-876`); `net_ingest_batch` parses the outer array into
  `Vec<serde_json::Value>`, builds `Vec<Event>`, then `bus.ingest_batch`
  converts to raw and serializes again (`:1065-1077`;
  `src/bus.rs:1237-1244`). Validate with `RawValue`/`IgnoredAny` and feed
  `RawEvent::from_bytes` directly; stream-parse the outer array for batches.
- **Batch payload APIs allocate one `Bytes` per event.** Node
  `push_batch` maps each JS Buffer through `Bytes::copy_from_slice`
  (`bindings/node/src/lib.rs:548-598`); FFI `collect_payloads` copies every
  pointer/length pair individually (`src/ffi/mesh.rs:1888-1913`); FFI
  `net_ingest_raw_batch` constructs one `RawEvent`/allocation per string.
  Copy the batch into one contiguous `BytesMut`/`Vec<u8>` slab and create
  `Bytes` views with `split_to(...).freeze()`, reducing N allocator calls to
  one while keeping each event independently owned by the slab refcount.

### 2.6 Python async and sync poll overhead

- **Async SDK `EventStream` submits one thread-pool job per page.**
  `await asyncio.to_thread(self._poll)` (`sdk-py/src/net_sdk/stream.py:168-172`)
  pays executor submission, wakeup, context switch and completion future for
  every poll page; small-limit streams approach per-event overhead and
  low-rate streams pay a thread hop on every poll. Expose a native async
  `Net.poll` through the existing pyo3 async bridge or keep one dedicated
  poll worker per stream.
- **`NetMesh.poll` detaches/reattaches the GIL and enters `block_on` once per
  shard.** `for offset in 0..shards { let result = py.detach(|| self.runtime.block_on(...)) }`
  (`bindings/python/src/lib.rs:2392-2407`). Move the whole shard loop inside
  one `py.detach(|| self.runtime.block_on(async { ... }))`, collect
  `StoredEvent`s, and build Python objects after reattaching. This removes N
  GIL transitions and makes the rotating-shard sweep atomic from Python's
  viewpoint.

## 3. Compute, placement and periodic control-plane scans

### 3.1 Load balancer: per-select allocations, consistent-hash ring rebuild, residual metric clones

`LoadBalancer::select` calls `get_available_endpoints` on every event
selection (`src/adapter/net/behavior/loadbalance.rs:902-921,1101`), which
allocates a new `Vec<Arc<EndpointState>>` and clones every eligible
`Arc`; the retry loop repeats that work after reservation races
(`:921-960`, legacy #163). `select_consistent_hash` then collects the entire
`DashMap` ring into a `Vec`, sorts it, binary-searches it, and linearly scans
`endpoints` for each candidate node (`:1374-1412`; legacy #150/#169) - an
O(R log R + R x E) operation on every event using consistent hashing.

There is also a residual from the old #149 fix: `EndpointState::load_score`
is lock-free via `ArcSwap`, but `select_least_latency` still calls
`a.metrics().avg_response_time_ms` in its comparator (`:1423-1439`), and
adaptive/other paths still use `metrics()` rather than `load_score()`;
`metrics()` deep-clones the load struct. `effective_weight()` calls
`health()` (an `RwLock::read`) multiple times per endpoint in weighted
round-robin (`:1199-1204,1250-1264`, `:335-341`). Cache an immutable
LoadMetrics snapshot in the strategy closure, use `load_score`/a direct field
accessor, keep the hash ring sorted incrementally (or maintain a sorted
`Arc<[(u64, NodeId)]>` snapshot per topology generation), and avoid rebuilding
the eligible endpoint vector for strategies that can iterate the map once.

### 3.2 Replica placement runs full capability-fold work on every heartbeat tick

`resolve_placement()` is called from every replication runtime tick
(default `heartbeat_ms = 500`, `src/adapter/net/redex/replication_config.rs:62-66`)
for Standard/ColocationStrict channels
(`src/adapter/net/redex/replication_runtime.rs:1006-1020,1191`). Its
`resolve()` calls `find_replica_candidates`, scans the capability fold, builds
a fresh `StandardPlacement` plus `IntentRegistry::defaults()` (BTreeMap,
String and policy allocations) every call, then calls `placement_score` per
candidate (`src/adapter/net/redex/replication_placement.rs:146-166`).
`placement_score` synthesizes a new `CapabilitySet` for every candidate by
`Tag::parse`-ing every tag and cloning every metadata key/value
(`src/adapter/net/behavior/placement.rs:549-550`;
`fold/capability_bridge.rs:981-1002`).

That is `O(channels x fold_entries x tags)` per 500 ms plus String/parse
allocations for an idle replicated node. Cache the resolved replica set and
recompute only on a capability-fold revision or roster change; keep one
resolver/placement/IntentRegistry object instead of rebuilding defaults each
tick; reuse parsed per-publisher capability entries or the
revision-validated capability-set cache.

The same runtime also does unconditional per-tick work even when it sends
nothing: `current_replica_set` clones a `Vec`; a Leader allocates a
`peer_tail_seqs()` Vec just to compute a max (`replication_runtime.rs:1235-1242`);
`chain_digest_before` takes the file-state mutex and binary-searches the index
for every role (`:1258`), although only Replica requests use
`prefix_digest`; `tick()` allocates a `BTreeSet`/outbound Vec and serializes
heartbeats per target. Gate the digest on role/actual request and use
borrowed iteration/scratch buffers.

### 3.3 Scheduler placement, direct-upgrade scan and proximity lookups

- **Scheduler `find_migration_targets`** still clones `daemon_filter` and
  allocates `MIGRATION_TAG.to_string()` per call
  (`src/adapter/net/compute/scheduler.rs:200-260`; legacy #156). Placement
  scoring per candidate has the capability-set synthesis cost noted above
  (`behavior/placement.rs:549-550`, legacy #113/#114/#4.9 residual).
- **Direct-upgrade loop tests the expensive fold-dependent predicates before
  the cheap relay filter.** Every second it iterates all peers
  (`src/adapter/net/mesh.rs:58186-58229`) and calls
  `upgrade_is_loop_candidate_at` (`:58063-58072`), which calls
  `upgrade_initiates_for` first. That path calls `peer_reflex_addr`
  (`behavior/fold` lock + tag scan, `mesh.rs:54583-54585`), and in some cases
  `pair_action_for`/`peer_nat_class` and `peer_announces_rtc` (two more fold
  scans, `:54620-54635,:54749-54766`) before checking the cheap
  `is_relayed_peer` filter at `:58068`. Reorder so `is_relayed_peer` and
  backoff checks run first, and cache/event-drive the per-peer flags instead
  of rescanning the fold every second.
- **Proximity graph path and election lookups scan/rebuild the whole graph.**
  `ProximityGraph::bfs_path_to` allocates an adjacency `HashMap<NodeId, Vec<_>>`
  and iterates every edge on every path query, then allocates parent/visited/
  queue maps (`src/adapter/net/behavior/proximity.rs:1185-1235`); callers
  include route failover and sensing route estimates
  (`sensing/snapshot.rs:216`, `mesh.rs:41950`). Maintain an incremental
  adjacency index alongside `edges` and BFS over neighbors directly.
  Election's `rtt_lookup` calls `nearest_rtt(|n| n.node_id == graph_id)`,
  which scans every proximity node for an exact-ID match
  (`redex/manager.rs:866-879`; `proximity.rs:1115-1122`) for every replica
  candidate during an election. Add a direct ID map lookup or cached latency
  snapshot.

## 4. Mesh control plane and dataforts

### 4.1 Greedy observer: per-event task, channel-name format and global locks; admission clones tags while disabled

`GreedyRuntime::observe_event` allocates a fresh channel name with
`format!("dataforts/greedy/{:04x}", channel_hash)`, acquires an in-flight
permit, and `tokio::spawn`s a task per observed event
(`src/adapter/net/dataforts/greedy/runtime.rs:119-122,1344-1374`). In
steady state `dispatch_event` takes the global `cache` mutex once to clone
the file handle, takes the shared append-accounting lock, then takes the
`cache` mutex again for `note_appended`/lookup/eviction, updates a global
per-channel metrics map, and calls the fold-based capability checks
(`:943-1027`; `greedy/admission.rs:156-184`). The old #175 fix removed the
`local_caps` mutex clone, but the per-event task/format/global-lock work
remains; in addition `passes_intent_gate` unconditionally clones the entire
local tag set into a `Vec<Tag>` **before** returning `true` for
`IntentMatchPolicy::Disabled` (the default) or checking whether the chain has
an intent key (`admission.rs:156-184`).

**Fix direction:** precompute/cache `ChannelName` by `channel_hash`, keep a
per-channel file/budget handle snapshot, batch multiple events per lock hold
or feed a bounded per-channel worker instead of spawning per event, and test
`Disabled`/the intent key before building any `EvalContext` or cloning tags.

### 4.2 Sensing leader sweep/poll allocations and double spec validation

On each heartbeat tick the leader's `InterestTable::expire` clones every
interest key into a `Vec` and scans every downstream map (`behavior/sensing/table.rs:319-343`).
`SensingRelay::poll`/`on_admitted_beat` iterates every key, calls
`table.downstreams(key, now)` which allocates/fills a new `Vec<DownstreamId>`,
then looks up `table.downstream_entry(key, downstream)` again for each
downstream and calls `self.slots.get_mut(&(key.clone(), downstream))`, cloning
the full interest key (including constraints/spec) per downstream
(`delivery.rs:300-372`). At high coalescing fanout this is several clones,
Vec allocations and duplicate hash lookups per branch per tick.

Also `Leader::register_from_frame` calls `frame.validated_spec(counters)`
(validates constraints, canonicalizes and rehashes the interest digest at
`rendezvous.rs:1018-1028`), and the dispatch path calls
`frame.validated_spec` again to get the spec for upstream frames
(`mesh.rs:42617-42623`). Return the validated spec/seed from registration
instead of reconstructing and rehashing it.

### 4.3 `ReplayGuardModel::admit` scans all retained call keys under one mutex

`ReplayGuardModel::admit` locks the single `HashMap` and calls
`entries.retain(|_, entry| entry.expires_at_ns > now_ns)` before checking or
inserting the new key (`src/adapter/net/behavior/org_stream_registry.rs:884-907`).
Entries live for proof expiry plus `GUARD_RETENTION_GRACE_NS` (300 s), so the
retained set tracks recent admission rate and every protected call pays an
O(retained keys) scan while holding the global guard lock. Use expiry-ordered
buckets/min-heap and sweep only when the deadline advances (or periodically
outside the admission critical section).

### 4.4 Blind relay decodes and re-encodes every DATA payload

`Message::decode` for `kind::DATA` allocates and copies the entire body with
`body[4..].to_vec()` (`src/adapter/net/traversal/blind_relay.rs:383-418`).
`Core::forward` then constructs `Message::Data { channel, payload }.encode()`,
allocating and copying the payload again (`:749-781`); `Shared::deliver` then
sends the resulting Vec (`:1084-1096`). Each forwarded datagram pays two full
payload copies and two allocations on the relay's main path (TCP tunnel frame
read/write has the same per-frame ownership pattern). Parse the fixed DATA
header from the incoming slice and write `[kind || channel || payload_slice]`
via vectored I/O or a reusable mutable buffer; avoid constructing an owned
payload between receive and send.

### 4.5 Org-revocation persistence rewrites and rescans the whole state per change

`OrgRevocationState::apply_locked` rereads and parses the entire state file,
clones the parsed state (`let mut merged = disk.clone()`), prunes expired
grants by scanning all `revoked_grants`, serializes the full state on change,
and `publish` scans all live floors/revocations to enforce monotonicity and
collect raised/newly revoked vectors (`src/adapter/net/behavior/org_revocation.rs:2802-2836,354-381,451-491,1010-1117`).
`to_file_bytes` allocates a `PersistedRevokedGrant` with `String`/hex values
for every retained grant and pretty-prints the whole file. The redundant
clone of the parsed disk state alone doubles live-state memory; prune via an
expiry-ordered index and merge deltas into the owned parsed state instead of
rereading+cloning+reserializing+rescanning all history. (Retention can hold
entries for a week past expiry.)

## 5. MeshDB

### 5.1 Server measures every result row with a full postcard pass and sends a redundant `End` frame

`run_server_call` calls `encoded_row_len(&row)` for every row
(`src/adapter/net/behavior/meshdb/transport.rs:1072`), which runs a full
`postcard::serialize_with_flavor(row, Size)` traversal
(`:119-125`), then pushes the row into a batch whose frame is serialized again
when sent (`:1096-1117`). Each result row therefore pays two full postcard
traversals (including payload byte handling) and one extra size pass. Encode
each row once into bytes (or a shared arena), measure the encoded length, and
build the frame from those bytes.

After sending the residual `final = true` batch, `run_server_call`
unconditionally sends another `MeshDbResponse::End` frame
(`:1134-1153`). The receiver already terminates on `End`, `Error`, or a
`final = true` `Batch` (`:621-641`); the comment calls the End "redundant
terminal kept for wire-uniformity". That is one extra frame and packet per
completed query. Remove it with a wire-compatibility check (or gate it for
older peers).

## 6. Deck and MeshOS snapshot consumers

`MeshOsSnapshotReader::read()` deep-clones the entire `MeshOsSnapshot`
(`src/adapter/net/behavior/meshos/event_loop.rs:413-419`), even though
`load()` already returns an `ArcSwap` guard without cloning (`:421-427`).
Deck's three tail streams poll at the default 100 ms (`behavior/deck.rs:260-266`):
`AuditStream`, `LogStream`, and `FailureStream` each call
`self.reader.read()` and then clone every ring record **before** checking
`record.seq <= last_seq` (`:2103-2118,2247-2260,2316-2330`). That is about
30 full snapshot deep clones/sec whenever the three streams are open, plus
hundreds/thousands of redundant record clones per poll.

The TUI independently calls `self.deck.status()` every 120 ms
(`deck/src/app.rs:1050-1081`), which also calls `read()` and deep-clones the
snapshot; `Logs` then projects lines for all matching records before slicing
the visible tail (`deck/src/tabs/logs.rs:159-213,263-300`). Use
`MeshOsSnapshotReader::load()`/borrowed snapshots in streams, seek from the
tail or retain a ring cursor to touch only records after `last_seq`, wake on
the snapshot change generation instead of polling every 100 ms, and share an
`Arc` snapshot in Deck until the generation changes. (The event-loop's own
double snapshot build is already reported in the second-pass audit §9.1;
this is the consumer-side amplification.)

## 7. Cortex tasks, memories and views

### 7.1 Queries clone all matches before sorting/limiting; task watcher recomputes twice

`TasksFilterSpec::execute` filters `state.tasks`, deep-clones every matching
`Task`, collects them, optionally sorts, then truncates to `limit`
(`src/adapter/net/cortex/tasks/query.rs:94-107`). With a small limit this
still pays O(total matches) deep clones and a full sort. `TasksQuery::first`
also calls `collect()` and forces `limit = Some(1)` after collection
(`:217-221`). `MemoriesQuery::execute` similarly collects all matching `Arc`s
before sorting/truncating (`memories/query.rs:134-147`; legacy #82/#89 for
linear scan/top-K). Use bounded top-K/partial sort when `limit` is set, and
maintain secondary indexes/dirty tracking for common filters where warranted.

`TasksWatcher::stream` runs `spec.execute` for its initial value
(`tasks/watch.rs:138-151`); `TasksAdapter::snapshot_and_watch` already ran
`execute` for its snapshot (`tasks/adapter.rs:385-394`) and then calls
`watcher.stream()`, duplicating the initial full query. On each change the
watcher re-runs the full scan/clone/sort, compares full `Vec<Task>` values,
and clones the whole Vec again for `tx.send` (`tasks/watch.rs:179-188`). Pass
the initial snapshot into the stream, track a revision/hash/dirty state
before rebuilding, and send shared `Arc<[Task]>` values if possible.

### 7.2 Cortex view reads re-parse JSON cell text per field

`ViewState` stores `Cell::Json(String)`/canonical text; `row_value` calls
`json_text` (`serde_json::from_str`) for every `Cell::Json` and every element
of `Cell::List`/`Cell::Set` on every read, and clones each field name
(`src/adapter/net/cortex/view/state.rs:143-168`). `ViewState::list` also
clones every key (`:115-133`). Parse each cell once at row/cell construction
(or retain `Value`/`Arc<Value>` alongside the text), and avoid per-read field
name clones by borrowing config names during serialization.

## 8. Payments and A2A

### 8.1 Quote decode/integrity/signature verification repeats across payment paths

`PaymentQuote::from_json_bytes` deserializes the quote and calls
`ensure_tag`, `check_integrity` and `verify_signature`
(`payments/src/core/quote.rs:172-179`). The provider channel then calls
`PaymentEngine::accept_payment` (`payments/src/flow/mod.rs:703-719`), whose
`accept_payment` calls `check_quote`, which runs `check_integrity` and
`verify_signature` **again** (`payments/src/engine/mod.rs:1274-1278,3023-3029`).
The caller flow also calls `PaymentQuote::from_json_bytes` before handing
the quote back (`payments/src/flow/mod.rs:1028-1040,1280-1290`). A quote
therefore pays integrity hashing and Ed25519 verification on each side of
the flow plus the engine's own check, even when the sender just produced it.

**Fix direction:** separate wire decoding from verification (e.g.
`PaymentQuote::decode_bytes` vs `verify_quote`), pass a `VerifiedQuote`
newtype/token from the channel into `accept_payment`, or cache the
verification result keyed by exact quote bytes/quote id for the short
request window. Keep explicit verification at every trust boundary; remove
duplicate checks on the same immutable bytes in the same process.

### 8.2 Stateful payment/spend sweeps run per operation under the store lock

Beyond the whole-file persistence cost already recorded in the second-pass
§10:

- `prune_terminal` builds a `Vec<String>` of every prunable quote and scans
  all `s.quotes` on every `accept_payment` inside the locked mutation
  (`payments/src/engine/mod.rs:665-690,1334-1335`).
- `SpendPolicy::check_and_reserve` runs `s.counters.retain(...)` and
  `s.reservations.retain(...)` across all entries on every check
  (`payments/src/policy/spend.rs:428-434` with `:873-897` in the approval
  lookup).
- `find_approved` loads the store and scans every approval record; for a
  candidate it base64-decodes `quote_b64` and calls
  `PaymentQuote::from_json_bytes` (full decode + integrity + signature
  verify) until it finds one matching the requested input (`:873-897`).
- `BillingLog::export_jsonl` reads and verifies the entire log, dedups by
  cloning every `billing_event_id` into a `HashSet`, then canonical
  re-encodes every event into one in-memory `Vec` before writing
  (`payments/src/billing/mod.rs:202-249`). Stream export with a buffered
  writer and reuse verified line bytes where possible.

Use expiry-ordered indexes/time wheels for retention, index approvals by
capability/input and store a verification cache/typed quote alongside each
held approval; skip the sweeps when no entry can have expired.

### 8.3 A2A purchase waits re-read the whole store and leak waiter entries

`purchase_task` loops up to `MAX_WAIT_STEPS = 8` times with a 250 ms
`Notify` timeout (`payments/src/flow/a2a.rs:104-108,2154-2203`); each loop
calls `self.store.attempt(&key)`, which calls
`load_json(&self.path).await` and parses the entire purchase file
(`:873-891`). A cross-process waiter therefore re-reads and parses the full
JSON store up to 8 times per purchase (in addition to every write's
whole-file rewrite), and in-process waiters still reparse once per wake.
`A2aPurchaseStore::waiter` allocates `key_id.to_string()` and inserts into
`waiters: Mutex<HashMap<String, Arc<Notify>>>` with no removal path
(`:800,872-883`), so one entry per distinct purchase key remains for the
life of the process.

**Fix direction:** keep an in-memory snapshot/index of attempts behind a
generation/watch counter for in-process waiters (only reread the file on a
cross-process change signal or file mtime/size change), remove/weak-reference
waiter entries after terminal transitions, and bound/clean the waiter map.

### 8.4 Facilitator request body re-parses and re-serializes preserved JSON

`post_payment_op` parses `payload.as_json_str()` and
`requirements.as_json_str()` into `&RawValue` with `serde_json::from_str`,
then serializes a wrapper into a fresh `Vec` (`payments/src/facilitator/client.rs:201-229`).
The preserved carries are already JSON strings; validating them with
`RawValue` still walks the whole payload each call and the wrapper encoder
copies it again. Build the request body directly from the preserved byte
slices/template (or cache validated `Arc<RawValue>` bytes on the carry) and
reserve the output capacity once.

## 9. Smaller new gaps

- **SDK A2A `TaskRegistry::reserve` scans all tasks under one mutex per
  submission.** `map.retain(...)` runs over the entire task map before every
  insert (`sdk/src/a2a.rs:1259-1271`), and `launch` clones `brief` and the
  key (`:1050-1056`). Track terminal expiry in a time-ordered queue and avoid
  copying the brief for the spawned task where ownership can move.
- **MCP pin loop re-reads/parses the pin store every second.** `serve` runs
  `approved_signature().await` every 1 s, whose `load_pins` calls
  `PinStore::load` (file read + parse) (`adapters/mcp/src/serve/shim.rs:43,125-142,176-211`),
  and every fifth poll re-describes the promoted catalog. Cache the parsed
  pin store by mtime/size or reuse the advertised catalog snapshot until a
  change is observed; the `tools/list`/invocation catalog-describe gap is
  already in second-pass §11.1, this adds the idle file I/O/polling side.
- **Leaf capability-parts canonical JSON builds `Value::String` per key.**
  `write_canonical` allocates a cloned `Value::String` and calls `to_string`
  for each object key and scalar (`leaf/src/cap_parts.rs:290-312`); emit
  escaped JSON strings directly into the existing `String` with capacity
  reserved from the input size. This is announcement/part-build cadence, not
  per-packet.

## 10. Leaf browser node: inbound datagram copied twice

`LeafNode::on_datagram` consumes an owned `Bytes` and `dispatch::unwrap_routing`
returns an owned `Bytes` (`leaf/src/node.rs:3731-3751`), yet the session call
is `session.open_packet(&inner)` (`:3770`), and `open_packet` starts with
`ParsedPacket::parse(Bytes::copy_from_slice(raw), ...)`
(`leaf/src/session.rs:1002-1004`). That copies the entire inbound datagram.
It then passes `parsed.payload.clone()` to `decrypt_to_bytes`
(`:1017-1019`); because `parsed` still holds its payload reference, the clone
keeps refcount >= 2, so `decrypt_to_bytes` cannot take the in-place
`try_into_mut` fast path and allocates a fresh plaintext buffer. Both costs
hit every browser/WASM datagram.

**Fix direction:** add `open_packet_bytes(Bytes)` that parses the owned buffer
without copying; read the header fields needed for AAD/state first and move
`parsed.payload` out (or destructure `ParsedPacket`) before calling
`decrypt_to_bytes`, allowing in-place open with zero extra payload copy.

## Legacy still-open items re-verified (not in the Dec 18 plan)

These were already described in older subsystem analyses; they remain in
current code and are not covered by the Dec 17/18 audits or remediation plan.
They are listed here so the plan can absorb them without pretending they are
newly discovered.

| Item | Current evidence | Prior note |
|---|---|---|
| `ingest_raw_batch` still builds a `Vec<Vec<Bytes>>` of shard buckets plus an intermediate `Vec<RawEvent>` from `ingest_batch`; pre-sizing reserves capacity in every shard bucket even when few shards receive events | `src/shard/mod.rs:817-895`; `src/bus.rs:1237-1244` | June audit §1.7 (pre-size landed; flat/counting-sort alternative remains) |
| Filtered consumer polls parse each event into full JSON (`event.parse()`) before matching compiled filters; over-fetch multiplies parses | `src/consumer/merge.rs:572-574,860`; `wire/src/event.rs:91-92` | Perf #15/#16 follow-up path parser still not implemented |
| Load balancer `get_available_endpoints` O(E) allocation/clone per select; `select_consistent_hash` collects+sorts ring and linearly searches endpoints; weighted RR recomputes totals + `health()` locks; retry loop re-filters | `src/adapter/net/behavior/loadbalance.rs:902-921,1101,1199-1204,1374-1412` | `net-compute-analysis.md` #148/#150/#160/#163/#169 |
| Placement scoring still synthesizes a fresh `CapabilitySet` (`Tag::parse` + metadata clone) per candidate; `find_migration_targets` clones filter + allocates tag string | `src/adapter/net/behavior/placement.rs:549-550`; `fold/capability_bridge.rs:981-1002`; `compute/scheduler.rs:200-260` | `net-discovery-routing-analysis.md` #113/#114; compute #156; June §4.9 partial |
| Greedy overflow `pick_target` iterates every publisher and calls `synthesize_capability_set` per node for every overflow candidate; blob heat `bump` calls `powf` per event; `chunk_payload` hashes chunks sequentially | `src/adapter/net/dataforts/blob/overflow.rs:788-838`; `gravity/counter.rs:78-81`; `gravity/counter.rs:249-266`; `blob/blob_ref.rs:1065` | `net-dataforts-analysis.md` #179/#182/#183 (first heat registry remains O(n) at cap) |
| MeshDB `synthetic_row_view` parses JSON + flattens every row per filter; `hash_join_one_sided` clones both rows per match; federated failover waits full `response_timeout` per silent target and clones `plan` per attempt; server `inflight` uses `RwLock<HashMap>` write lock per request (client side is DashMap) | `meshdb/row.rs:60-73`; `meshdb/executor.rs:801`; `meshdb/federated.rs:370-396`; `meshdb/transport.rs:895-900` | `net-meshdb-analysis.md` #192/#196/#199/#202/#203/#207 (MeshDB is `meshdb` feature, disabled by default) |
| `MemoriesQuery::execute` still linearly scans and sorts all matches before truncating; `TasksQuery` has the same all-match shape (new section 7.1 adds the watcher double-execute) | `cortex/memories/query.rs:134-147` | `net-perf-analysis.md` #82/#89 |

## Suggested order for these new items

1. **Batch flush + consumer poll** (summary 1-2): largest core allocation
   churn and per-event/per-poll merge/cursor cost.
2. **Client boundaries and FFI/Go/Node/Python** (3-5): high per-event costs on
   every SDK consume/ingest path.
3. **Replica placement / LB / periodic control-plane scans** (6-8): idle CPU
   and failover latency scaling with fleet size.
4. **Greedy / sensing / replay / blind relay / org revocation** (9-11):
   contention and O(n) work on hot control-plane paths.
5. **MeshDB row serialization + Deck snapshots + Cortex queries + payments/A2A
   + leaf packet copies** (12-17).
6. **Legacy table items** when their gates/features are enabled (MeshDB,
   overflow, filtered consumer workloads).
