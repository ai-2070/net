# Performance audit fourth pass: adapters, clients, RTC, leaf/browser and runtime services (2026-12-18)

Written at `master` `c8b113c08` (documentation HEAD `0704388504`). Paths are
relative to `net/crates/net/` unless prefixed `go/` (repository root). For
brevity, mesh paths under `src/adapter/net/` may appear relative to that
directory (`mesh.rs`, `rtc/...`, `behavior/...`, `dataforts/...`,
`cortex/...`, `redex/...`); leaf, wire and SDK paths carry their crate prefix.
All findings below are **static inference** from code inspection; no new
benchmarks were run for this pass. Numbers are code arithmetic.

> **Status (2026-12-18): open.** None of these findings is in the
> [Dec 18 remediation plan](../plans/PERF_AUDIT_2026_12_18_REMEDIATION_PLAN.md)
> yet. Findings already listed in the Dec 17/18 audits or older subsystem
> analyses are marked **legacy-open** or **residual**; the rest are new in
> this pass.

## Summary

| # | Finding | Evidence | Effect |
|---|---|---|---|
| 1 | JetStream `poll_shard` does one broker RTT per event plus an unused `stream.info()` RTT; JetStream/Redis decode copies each payload; publish paths allocate per event | `src/adapter/jetstream.rs:99-112,129-151,786-813,900-915,994-1027`; `src/adapter/redis.rs:186-199,475-520` | Poll latency `O(limit x RTT)`; payload-sized alloc/copies on durable-adapter paths |
| 2 | SDK-TS `parseJsonLossless` is quadratic on JSON numbers; Python Deck streams parse full snapshots per 100ms; Deck `BlobsTail` lists 5,000 blobs every 500ms and clones on every draw | `sdk-ts/src/_internal.ts:322-343`; `sdk-py/src/net_sdk/deck.py:267-283,354-367,418`; `deck/src/streams.rs:327-328,352-407`; `deck/src/main.rs:139-145` | `O(k x N)` string copies per snapshot; GIL-held JSON decode; 5k-entry inventory churn |
| 3 | Leaf/browser events eagerly JSON/base64-encode and browser-ts runs a fresh regex + JSON.parse + base64 decode per event; browser store `encodeMessage` validates via full re-parse; HandleLedger sorts all entries per action; store diffs use per-entity JSON.stringify | `leaf/src/wasm.rs:1445-1461,1951-1991`; `leaf/src/node.rs:300-317`; `browser-ts/src/events.ts:491-495`; `browser-ts/src/store/wire.ts:967-990`; `browser-ts/src/store/ledger.ts:208-270`; `browser-ts/src/store/owner.ts:1798-1854,2078,2110` | Per-event base64/regex/DOM cost on main thread; per-action/commit allocation |
| 4 | Leaf outbound payload is copied 2-3x; leader proxy copies event JSON twice and spawns per event; leaf inbound reorder allocates/clones per record and StreamOwnership clones/closes per stream | `leaf/src/frame.rs:145-174`; `leaf/src/session.rs:669-705`; `leaf/src/leader_session.rs:1834-1905`; `leaf/src/leader.rs:985-1100`; `leaf/src/node.rs:3909-4092`; `leaf/src/stream.rs:263-270`; `leaf/src/stream_ownership.rs:369-387` | Per-send copies, per-event task spawns, per-record Vec clones, O(N^2) stream teardown |
| 5 | RTC driver scans/locks every session per turn and per datagram; RTC fragment and leaf reassemblers walk all groups per piece/datagram; RTC ingress takes a `peers` write lock per frame; RTC submit copies under queue lock | `rtc/driver.rs:1522-1620,2226-2229`; `rtc/fragment.rs:1145,1208,1471-1481`; `leaf/src/node.rs:3747,3808,3952`; `mesh.rs:47300-47323,47437-47452`; `rtc/transport.rs:371-398` | Per-datagram O(sessions/groups), lock contention, extra payload copies at browser-anchor scale |
| 6 | Scoped routing rescans all scoped records per grant key under mutex; scoped announcements copy full envelopes 3+ times and per peer on fanout; WebRTC transit takes a write lock + unbounded map entry per forwarded packet; redial rewrites/sorts/syncs the whole peer store per dial; liveness refresh probes two maps per packet; `NetProxy::track_latency` is ignored | `mesh.rs:13479-13550,33552-33560,48187-48241`; `behavior/org_scoped_store.rs:564-587,1580-1601`; `behavior/org_scoped_ann.rs:878-910,981-1003,1066-1088`; `redial.rs:113-158,214-234,318-328`; `mesh.rs:35144-35160`; `failure.rs:336-355`; `route.rs:1479-1505`; `proxy.rs:254-339,448-453` | O(quantum x entries) under lock, per-forward map contention, O(N^2) startup fsyncs, per-packet clock/map work |
| 7 | Core `org_request_digest` clones headers/service and encodes the full body twice per protected RPC; leaf protected admission copies canonical request/transcripts; core/leaf nRPC header decoding allocates per header and re-parses prefixes | `org_admission_gate.rs:61-95`; `leaf/src/org/digest.rs:51-77`; `leaf/src/org/proof.rs:184-198,305-329,450-465`; `cortex/rpc.rs:1040-1100`; `leaf/src/rpc_serve.rs:1277-1285`; `leaf/src/rpc_wire.rs:783-831,1067-1100` | Per-RPC payload-sized copies and per-header allocations on control paths |
| 8 | Capability-part duplicate checks fully decode records before dedup; verification copies the whole part; `CapPartReceiver::receive` scans/sorts all partials per part; slice assembly clones bodies/IDs repeatedly; packet pools eagerly allocate 64 x 8 KiB buffers per session | `leaf/src/node.rs:3590-3612`; `wire/src/cap_part/header.rs:186-229,259-276`; `wire/src/cap_part/record.rs:253-263`; `wire/src/cap_part/receiver.rs:825-827,1165-1179,1287-1303,1399-1412`; `wire/src/pool.rs:124-138,846-854`; `wire/src/session.rs:350-351` | Control-plane replay cost; ~512 KiB eager memory per native peer session plus cipher state |
| 9 | RS stripe close runs GF encoding + parity BLAKE3 inline on a tokio worker; replica catch-up fsyncs all three segment files per chunk; `sync_blob` does serial fsyncs on async task; GC sweep holds refcount + files shard locks across close/unlink; blob publish/store re-chunks and hashes payloads twice | `dataforts/blob/erasure.rs:555-628`; `redex/replication_catchup.rs:632-655`; `dataforts/blob/mesh.rs:1156-1288,3313-3396,4187-4220`; `dataforts/blob/publish_with_blob.rs:172,190` | Millisecond worker stalls, catch-up throughput capped by fsync latency, multi-second durable publish/GC stalls under locks |
| 10 | MeshOS backpressure retains two maps per action; reconcile collects+sorts chain key sets every 500ms; proximity probes deep-clone every node/CapabilitySet twice per tick; Redex retention scans all retained entries under state lock; gravity tick scans all counters with `powf`+retain; MeshDB lineage repeats full-fold coverage per depth | `behavior/meshos/executor.rs:604-606`; `behavior/meshos/backpressure.rs:238-241`; `behavior/meshos/reconcile.rs:208-232`; `behavior/meshos/probes.rs:135-153,193-217`; `behavior/proximity.rs:307-325,1071-1073`; `redex/retention.rs:53-66,96-104`; `redex/file.rs:1566-1574`; `dataforts/gravity/counter.rs:291-353`; `behavior/meshdb/planner.rs:812,837,1027-1032,1111-1151` | Idle/control-plane O(N) work, `powf` and CapabilitySet clones, retention lock stalls |
| 11 | Payments A2A queue listing reparses the entire store per key (N+2 reads); quote/spending/check paths re-decode or clone state; billing append clones events with no subscribers; quote-request replay guard rebuilds whole map per sweep; HTTP-402 fetch recomputes full asset-registry hash each fetch | `payments/src/flow/a2a/json.rs:511-571`; `payments/src/flow/a2a.rs:888-915`; `payments/src/engine/mod.rs:2307-2328,3189-3231`; `policy/spend.rs:374-505`; `billing/mod.rs:194-196`; `core/quote_request.rs:533,604-645`; `flow/http402.rs:546-554` | O(N x S) listing, repeated JSON/base64 parsing and Ed25519/hash work on payment paths |
| 12 | Cortex `watch_tools` reruns full fold scans per watcher/change; view fold canonicalization allocates per JSON key; ViewAdapter parses/copies each event twice; checkpoint restore reads+parses old checkpoint and copies state; MCP describe clones all tool schemas and search recomputes fingerprints; nRPC stream headers allocate per chunk | `mesh.rs:39534-39603,39684-39748`; `cortex/tool.rs:168-200`; `cortex/view/fold.rs:195-203,327-406`; `cortex/view/config.rs:799-830`; `cortex/view/adapter.rs:242-276`; `cortex/checkpoint.rs:78-131`; `adapters/mcp/src/wrap/catalog.rs:153-210`; `adapters/mcp/src/serve/mesh_gateway.rs:577-591`; `adapters/mcp/src/serve/grouping.rs:105-203` | Per-fold/per-request schema and JSON churn; multi-GB checkpoint double parse/copy |
| 13 | Go/FFI boundary: Redex range/tail uses hex+JSON, watch/tail loops poll every 50ms, nRPC copies service/body into C heap, stream sends allocate/pin C pointer arrays, inbox recv copies twice, Redis dedup uses CString+cgo per entry, FFI C-string inputs are copied to owned String, FFI watcher serializes JSON while holding cursor mutex | `src/ffi/cortex.rs:1392-1461,2268-2289`; `go/cortex.go:410-451`; `go/mesh_rpc.go:830-880,1927-1944`; `go/mesh.go:1139-1179`; `go/stream_inbox.go:70-101`; `src/ffi/mesh.rs:2284-2330`; `go/redis_dedup.go:157-181`; `src/ffi/mesh.rs:303-311` | Per-event payload inflation/copies, idle wakeups, cgo/allocator churn |
| 14 | Consumer poll residual costs beyond slice 2.6: cursor encode builds JSON String+base64; `set_checked` reparses both IDs per shard and allocates `Arc<str>`; unfiltered poll clones cursor map; filtered poll compiles filter and allocates 4 maps/sets per poll | `src/consumer/merge.rs:238-244,327-352,735-739,783,921-924,971,980-1046`; `src/consumer/filter.rs:214-238` | Per-poll heap churn/ID parsing; noticeable on high-frequency small/filtered polls |
| 15 | Legacy structural items still open: default send syscall per packet; per-event `StoredEvent` String id formatting; single-task ingress; streaming `RpcHeader` allocations; semver RHS reparse; `may_execute` verdict cache; RedexIndex/NetDB full scans | `src/adapter/net/mod.rs:1558-1564`; `src/adapter/net/mesh.rs:37017-37019`; `src/bus.rs` ingress loop; `src/adapter/net/mesh_rpc.rs:3145-3160`; `src/adapter/net/behavior/predicate.rs:1520-1542`; `src/adapter/net/redex/index.rs` (unused for NetDB) | Known ceilings that were deferred/structural in June and are still absent from the Dec 18 plan |

## 1. Core adapters and consumer

### 1.1 JetStream `poll_shard` performs one broker round trip per event

`poll_shard` calls `stream.info().await` on every poll as a liveness probe
(`src/adapter/jetstream.rs:790-803`), then loops
`direct_get_next_for_subject(subject_str.clone(), Some(current_seq)).await`
until `fetch_limit` events are collected (`:786-813`). A `limit`-event poll
therefore pays roughly `limit + 1` sequential broker RTTs and clones the
subject String per iteration; `stream.info()` is not needed on the happy path.
The final `events.into_iter().take(limit).collect()` (`:910`) also allocates a
second `Vec` instead of truncating in place.

**Fix:** use a JetStream pull/batch consumer fetch returning up to
`limit + 1` records in one request (or the available batch API for
next-by-subject), probe `stream.info()` only on error, hoist the converted
subject outside the loop, and `events.truncate(limit)`.

### 1.2 JetStream/Redis decode copies owned payloads; publish paths allocate per event

Both durable adapters parse the stored wrapper with `RawValue`, then copy the
`r` payload into fresh `Bytes` even though the caller owns the source buffer:
`Bytes::copy_from_slice(parsed.r.get().as_bytes())` at
`src/adapter/jetstream.rs:150-151` and `src/adapter/redis.rs:197-199`.
JetStream receives `msg.payload: Bytes`; Redis owns the `Value` field's
`Vec<u8>`. Pass an owned-buffer decode seam and slice the source buffer around
the `r` range (JetStream `Bytes::slice`; Redis move the field out and slice).

Publish paths also allocate per event:
- JetStream formats `event.insertion_ts.to_string()` and
  `event.shard_id.to_string()` per event (`jetstream.rs:99-112`), builds a
  `publishes` Vec and `HeaderMap` per event (`:628-638`), and collects the
  batch futures with `try_collect::<Vec<()>>()` (`:994-1027`). Write decimal
  fields into the existing buffer with `std::io::Write`, and fold the publish
  stream to `()`/bounded window instead of materializing the whole batch.
- Redis serializes each event into a `Vec<u8>` held in a batch-wide
  `Vec<Vec<u8>>` (`redis.rs:475-478`) and then passes slices to
  `redis::cmd().arg(...)` (`:501-520`), which copies each payload again and
  re-encodes the stream key per command; build the command/RESP buffer once
  per batch.

### 1.3 Consumer poll residual allocations (complements plan 2.6)

Plan slice 2.6 covers cursor decoding, merge-heap IDs, `poll_merger.load_full`
and per-event filter JSON parsing. Current code still pays:

- **Cursor encode:** `serde_json::to_string(&self.positions)` then
  `BASE64.encode` allocates two Strings on every returned cursor
  (`src/consumer/merge.rs:238-244`). Encode JSON directly into a base64
  writer/reusable buffer.
- **Per-shard cursor update:** `set_checked` reparses both old and new IDs via
  `id_format` and allocates `Arc::from(new_id)` even though the adapter's
  `next_id` is already an owned String (`:327-352`). Carry the ID format with
  each position and move the owned String into `Arc<str>`.
- **Unfiltered clone:** `final_cursor = cursor.clone()` clones the whole
  position map (`:971`), and `set_checked` runs per polled shard
  (`:1045-1046`).
- **Filtered compile/maps:** every filtered poll recompiles the filter
  (`:735-739`; `filter.rs:214-238` clones filter values and allocates
  segment Vecs) and builds `matched_per_shard`, `rolled_back`,
  `returned_per_shard` and `seen_shards` maps/sets (`:921-924,980-1000,1030-1032`).
  Cache the compiled filter on the request/filter object and reuse small
  shard-indexed Vecs/scratch buffers.

## 2. SDK, Deck and Python clients

### 2.1 SDK-TS `parseJsonLossless` is quadratic on numeric JSON

`sdk-ts/src/_internal.ts` parses with `num()` running
`/^-?.../.exec(text.slice(i))` (`:332-334`). Every numeric token copies the
entire remaining document with `slice(i)`, so a document with `k` numbers of
size `N` copies `O(k x N)` bytes; `str()` also slices every string token and
re-enters `JSON.parse` (`:322-330`). The parser is used for every Deck
snapshot (`sdk-ts/src/deck.ts:262`), status (`:421`), audit stream (`:628`),
audit collect (`:698`) and blast-radius query (`:823`); snapshot cadence
defaults to 100 ms.

**Fix:** use a sticky regex with `lastIndex` (or scan digits directly on the
original string) in `num()`; scan strings to the closing quote and decode
escapes only if present, avoiding per-token substring copies.

### 2.2 Python Deck streams parse full JSON snapshots every emission

`sdk-py/src/net_sdk/deck.py` `SnapshotStream.__next__` calls
`json.loads(next(self._raw))` (`:267-283`), `_AuditStreamWrapper.__next__`
does the same (`:354-367`), and `AuditQuery.collect` maps `json.loads` across
all rows (`:418`). The PyO3 side serializes the full snapshot to JSON at the
100 ms cadence; Python then decodes the whole tree while holding the GIL.
Expose a typed/structured snapshot (as `StatusSummaryStream` does at `:289-294`)
or emit deltas/ring-tail updates instead of full JSON snapshots.

### 2.3 Deck `BlobsTail` re-lists 5,000 blobs every 500 ms and clones on every draw

`deck/src/main.rs:139-145` spawns `spawn_blobs_poll` with a 500 ms interval;
`deck/src/streams.rs:352-407` asks each adapter for
`BlobListOptions { limit: BLOBS_TAIL_CAP (5,000) }` (`:369-375`), allocates a
fresh `merged: Vec<BlobInventoryEntry>` every poll, and `snapshot()` clones the
whole vector (`:327-328`). `deck/src/app.rs` calls `snapshot` on every 120 ms
idle draw/key event (`:1835,1973,3846`), and `open_blob_detail` clones again
and clones every matching entry (`:1835-1849`). Use an `Arc<Vec<...>>`/bounded
tail (like `NrpcTail::snapshot_tail` at `streams.rs:89-99`), a delta/cursor
poll or a smaller visible/hot cap, and reuse the merge buffer.

## 3. Leaf and browser-ts

### 3.1 Leaf/browser event boundary eagerly JSON/base64-encodes and decodes every event

On the leaf side `LeafNode::on_event` collects events by calling
`event.to_json()` eagerly (`leaf/src/wasm.rs:1445-1461`) before
`dispatch_events` checks listener stream filters (`:1951-1991`). `to_json`
base64-encodes the full payload with `base64::encode` and builds a JSON
String for every `ChannelMessage`/`StreamData` (`leaf/src/node.rs:300-317`),
even when no listener wants the event.

On the browser side, `browser-ts/src/events.ts::parseEvent` calls
`parseJsonPreservingU64` (`:270-273`), which rebuilds `U64_EVENT_KEYS.join('|')`
and `new RegExp(...)` on **every event** (`:491-495`) and runs
`json.replace(regex, ...)` followed by `JSON.parse`. `LeafStream::decode`
(`browser-ts/src/stream.ts:353-376`) then validates and base64-decodes the
payload via `fromBase64` (`events.ts:572-577`: `atob` plus byte-by-byte
`Uint8Array` loop). Every stream payload therefore pays: Rust base64 encode,
JSON String formatting, JS regex replace/compile, JSON.parse, JS base64
decode, and Uint8Array allocation.

**Fix:** keep typed events in the wasm outbox and JSON-encode lazily only for
the first matching listener; add a binary stream/event callback path that
transfers payload bytes as `Uint8Array` (avoiding base64-in-JSON entirely).
At minimum hoist the regex to a module constant, fast-path numeric-empty
strings (`JSON.parse` directly when leaf output already quotes all u64
fields), and decode base64 into a preallocated buffer.

### 3.2 Leaf outbound payload copies and leader proxy event amplification

`leaf/src/frame.rs:145-174` `split_payload` returns
`vec![Fragment { data: Bytes::copy_from_slice(payload) }]` even for an
unfragmented payload, and fragments copy each chunk. `session.rs:549,669-705`
then allocates a `Vec<Bytes>` and passes each fragment to `PacketBuilder`,
which copies the payload again into the packet buffer. WASM entry points also
copy the JS `Uint8Array` via `to_vec()` (`wasm.rs:2553,4564,7106`). An ordinary
single-packet send pays a JS->wasm copy, two Vec allocations, a payload
`Bytes` allocation/copy, and a packet-builder copy.

In the multi-tab leader path, `leader_session.rs:1834-1854` pushes a JSON
string into `broadcasts` and calls `emit`; `emit` pushes a second JSON string
and unconditionally calls `spawn_local` per event (`:1887-1905`).
`leader.rs:985-1100,1704-1708` then clones/escapes the JSON into a
`serde_json::Value` envelope, serializes it, parses a full DOM on receive and
re-clones every string. Queue one owned payload and use a scheduled-drain
flag instead of a task per event; add a typed/raw JSON envelope instead of
`Value::String` escaping.

### 3.3 Leaf inbound delivery allocations and StreamOwnership cloning

`leaf/src/node.rs:3909-3922` allocates `delivered` and `records` Vecs per
packet; `leaf/src/stream.rs:263-270` `RxStream::drain` allocates a fresh Vec
per accept; `node.rs:4050-4092` extends `delivered` and then does
`for payload in record.payloads.clone()`, cloning the payload Vec even though
the record is not reused afterward. Move `record.payloads` out (or iterate
by value after extracting scalar fields) and use an inline/single-record path
with a reusable released-record buffer.

`leaf/src/stream_ownership.rs:369-387`: `with` clones the stored stream to
release the map borrow; for WASM `LeafStream` that deep-clones
`subscriptions: RefCell<Vec<u64>>` on every proxied send
(`wasm.rs:4506-4513`). `remove` removes the entry then scans the entire
`identities` map with `retain(|_, owner| *owner != handle)`, making teardown
of N streams `O(N^2)`. Share subscriptions behind `Rc`/`Arc`, store identity
alongside the handle, and delete it directly on remove.

### 3.4 Browser store: `encodeMessage` re-parses every outbound frame; ledger and diffs sort/stringify per operation

- **Outbound validation cost:** `browser-ts/src/store/wire.ts:967-990`
  `encodeMessage` first walks payload fields with `inadmissibleValue`, builds
  the ordered body, calls `JSON.stringify`, then calls
  `decodeMessage(text, { maxBytes: Number.MAX_SAFE_INTEGER, as: side })`,
  which runs `utf8Length` (a per-character loop, `:396-404`), the custom
  `parseStoreJson` parser (`:424`), and all field validators (`:431-680`).
  Every outgoing store frame is therefore serialized and then fully parsed
  and validated again. On the receive side frames also pay `utf8Length` +
  `parseStoreJson` on each frame.
  **Fix:** validate source values once and emit canonical JSON without
  re-parsing own output; for received frames fast-reject by `.length` before
  `utf8Length` (UTF-8 length >= JS length) and only run the full character
  scan near the cap.
- **HandleLedger sorting:** `browser-ts/src/store/ledger.ts:208-270`
  `disposition()` calls `expire()`, which calls `ordered()` (copies and sorts
  all entries); `retain()` calls `evict()`, which calls `expire()` again and
  then `ordered()[0]` inside the eviction loop. Every action/input therefore
  sorts the full ledger map one or more times, plus allocates
  `s.to_string()` keys in `disposition`/`retain`/`drop`
  (`:212,237,263`). Entries already arrive in monotonic sequence order in the
  common case; maintain a deque/heap by `s` and `at` and only expire/evict
  when caps or the next age deadline require it.
- **Diff JSON.stringify:** `browser-ts/src/store/owner.ts` uses
  `JSON.stringify` equality repeatedly per handle/commit: per-entity
  interest changes (`:1798-1803,1843`), whole-subtree fallback (`:1837`,
  `:2078`), and per-entry map diffs (`:2110`). `propagate` still computes
  `project(previous)` and `project(current)` per distinct audience and diffs
  them (`:551-569`). For large per-player views this serializes the same
  unchanged values once per audience; carry structural change paths/revisions
  from the reducer or compare borrowed values structurally instead of
  serializing.

### 3.5 Leaf ticker, RTC send, signed announcements and packet pools

- **50 ms tick scans every call:** `leaf/src/wasm.rs:113,5062-5066` runs
  `LeafNode::tick` every 50 ms; `node.rs:1793-1795` calls
  `StreamCallRegistry::advance` and `ServeRegistry::advance`, which collect
  all call IDs/keys into temporary Vecs and then `retain` the whole maps
  (`leaf/src/rpc_stream.rs:909-943`, `rpc_serve.rs:953-968`), while
  `CallTable::expire` scans and collects expired calls every tick
  (`leaf/src/rpc.rs:275-289`). Track the nearest deadline/heap and drive
  cleanup from state transitions; skip the scans when no deadline is due.
- **Browser RTC send:** `leaf/src/rtc.rs:926-934` clones the
  `RtcDataChannel` JS handle per send; `:962-964` calls
  `channel.buffered_amount()`, then `flush_link` calls
  `channel.buffered_amount()` again immediately for the first queued packet
  (`:1109-1114`). Measure once and borrow disjoint `PeerLink` fields.
- **Signed announcements:** `leaf/src/announce.rs:331-343,430-442,451-500`
  builds/serializes a second JSON `Map` by cloning every field for signing
  and parses the entire document into `serde_json::Value` on verify, then
  clones capability tags/metadata into `VerifiedAnnouncement`. Use a typed
  canonical writer that omits unsigned fields and deserialize/validate from
  the same parse.
- **Packet pools:** every native session constructs a `ThreadLocalPool` of
  `pool_size` (default 64) `PacketBuilder`s eagerly
  (`wire/src/session.rs:350-351`, `wire/src/pool.rs:846-854`); each builder
  allocates an 8 KiB `BytesMut` and a `PacketCipher` with a boxed `AeadKey`
  and replay mutex (`pool.rs:124-138`). That is about 512 KiB plus cipher
  state per idle/native peer session, though builders only use TX state.
  Start with a small pool and grow on demand; share the immutable key
  schedule and omit per-builder RX state.

## 4. RTC, traversal and mesh transport

### 4.1 RTC driver scans every session per turn and per inbound datagram

`src/adapter/net/rtc/driver.rs:1522-1540` allocates
`slots: Vec<u32>` from all sessions each loop turn, then calls `pump_peer` for
every slot (`:1528-1540`), walks every slot again for advisory refresh
(`:1550-1558`, taking each queue mutex via `queued_packets`), walks every
slot for timeouts (`:1570-1589`), calls `reap` (`:1598`, scanning and
allocating a `dead` Vec at `:2092-2100`), collects `pending_evictions` by
walking all slots again (`:1603`; `rtc/transport.rs:602-617`), and computes
the next timeout by scanning all sessions (`:1616-1620`). Every inbound
datagram then resolves the owning session with
`sessions.iter().find(|(_, s)| s.rtc.accepts(&input))` (`:2226-2229`).

Keep an endpoint/channel-to-slot index for established sessions (fall back to
`accepts` only during ICE/DTLS setup), maintain an active/session deadline
structure and ready-queue state incrementally, and remove the per-turn
`slots`/`dead`/eviction Vec allocations.

### 4.2 Fragment and leaf reassembly expiry sweeps on every piece

The RTC fragmenter calls `self.expire(now)` at the top of every
`accept_under_lifetime` (`src/adapter/net/rtc/fragment.rs:1145`), which
`retain`s all reassembly sessions and walks every session's groups
(`:1471-1481`; `SessionState::expire` at `:550-586`), then calls
`state.expire(...)` again inside `accept_locked` (`:1208`). The leaf
reassembler has the same pattern: `leaf/src/node.rs:3747` sweeps on every
datagram; `frame.rs:812-834` runs two `HashMap::retain`s over groups and
completed entries; fragmented packets call `admits`/`accept_piece` which
expire again (`node.rs:3808,3952`; `frame.rs:558,610`).

Track the earliest group deadline and skip sweeps until it passes (or when
maps are empty); rely on the existing periodic sweeps for idle state and
perform only the current group/session expiry on the accept path.

### 4.3 RTC ingress takes a peer write lock and repeats admission lookups per frame

`mesh.rs:47300-47323` `charge_provisional_ingress` does
`ctx.peers.get_mut(&node_id)` on every RTC frame even for ordinary admitted
sessions; only provisional sessions need the mutable budget charge. The same
frame then calls `admits`/`rtc_upstream`/`admission_allows` paths resolving
`addr_to_node` + `peers.get` again (`:47437-47483`, call sites `:32930-32933`,
`:33500-33508`, `:36978-36980`). Read with `get` first, take `get_mut` only
when provisional, and resolve/carry `PeerAdmission` once per frame.

### 4.4 RTC `submit` copies owned packets under the queue mutex

`src/adapter/net/rtc/transport.rs:371-398` locks `slot.queue`, checks limits,
then calls `queue.push_back(Bytes::copy_from_slice(packet))` while holding the
mutex. Callers in the router already own `QueuedPacket.data: Bytes`. Add an
owned-`Bytes` submission path (allocate/copy before locking when a borrowed
caller is used) and pass owned packets from `PeerSink::send`/`try_send`.

### 4.5 Scoped routing rescans the whole grant store per demanded key

`mesh.rs:13479` holds `scoped_discovery.lock()` while iterating all `keys`
(`:13487`). For each `Grant` key it calls
`state.find_grant_exact_private_providers(...)` (`:13548`), which calls
`OrgScopedStore::find_capabilities_for_grant`, a linear scan of
`self.entries.values()` (`behavior/org_scoped_store.rs:564-587`), and for every match
clones `(scope, provider)` to probe `declarations_by_record`
(`:1580-1601`). With up to 64 keys per quantum, work is
`O(quantum_keys x scoped_entries)` under the lock that also blocks ingest and
expiry. Add a grant-plane capability index keyed by
`(grant/scope, capability)` (mirroring `owner_by_capability`), or batch keys
per grant/scope and avoid per-record key clones.

### 4.6 Scoped-announcement encode/decode and fan-out copy the full frame

`src/adapter/net/behavior/org_scoped_ann.rs`: `encode_unsigned` allocates and
copies `ciphertext` (`:878-892`); `signing_input` calls it and copies again
(`:897-903`); `to_bytes` encodes again (`:906-910`); `from_bytes` copies the
ciphertext (`:981`) and then verifies over `env.signing_input()`
(`:1002`), rebuilding/copying the envelope a third time; `associated_data()`
allocates a Vec per `open_with` (`:1066-1088`). On fan-out
`mesh.rs:48225` executes `Bytes::copy_from_slice(&frame)` inside the
per-peer loop after receiving `frame: Vec<u8>` (`:48187-48241`). Convert the
frame to `Bytes` once before the spawned task/loop, verify over a slice
prefix, build AAD in a stack/fixed array, and serialize into a caller buffer.

### 4.7 WebRTC transit increments an unbounded app-packet map under a write lock per forwarded packet

`mesh.rs:33552-33560` reads the inner `NetHeader` subprotocol and then does
`*ctx.forwarded_app_packets.entry((routing_header.src_id, routing_header.dest_id)).or_insert(0) += 1`
for every non-signalling transit packet. `forwarded_app_packets` is a
`DashMap<(u32, u64), u64>` (`:2727`) with no eviction/cleanup. At browser
anchors this takes a shard write guard and hashes an attacker-influenced
source id per forwarded packet, while growing with distinct pairs. Count at a
coarse cadence in a bounded/sharded counter or inspect only the fixed
subprotocol byte instead of parsing `NetHeader`.

### 4.8 Redial store persistence rewrites the whole store synchronously per event

`redial.rs:113-158` calls `persist()` from `record_dial`, `keep_with` and
`release`; `persist()` (`:214-234`) takes the kept lock, formats every kept
peer line, sorts all lines, allocates a full text buffer and calls
synchronous `std::fs::write` + `rename` (`:318-328`) on the async task.
Establishing N sessions redoes and sorts O(N) lines N times with blocking I/O
per dial (O(N^2) startup burst). Mark dirty and coalesce/debounce writes on a
background task (snapshot under a short lock; write off the async worker),
avoiding sorting when order is unchanged.

### 4.9 Authenticated-packet liveness refresh probes two maps and clocks per packet

`mesh.rs:35144-35160` calls `failure_detector.observe_liveness` and
`routing_table.refresh_authenticated_adjacency` for every authenticated
packet. `failure.rs:336-355` does a `nodes.get` + `last_heartbeat.elapsed()`
read; `route.rs:1479-1505` does a `routes.get` + `updated_at.elapsed()` and
sometimes `get_mut`. Both refreshes are rate-limited far coarser than packet
cadence. Keep a per-session/per-peer atomic last-refresh stamp and sample one
clock in `dispatch_packet`; refresh heartbeats/adjacency from a periodic sweep
or only when the atomic says due.

### 4.10 Standalone `NetProxy::forward` ignores `track_latency` and updates hop map per packet

`proxy.rs:254-255` calls `Instant::now()` unconditionally, `:331-339` samples
`start.elapsed()` and calls `record_hop_forward` per forwarded packet, and
`:448-453` does a `hop_stats.entry(dest_id)` DashMap lookup/write per packet,
even though `ProxyConfig::track_latency` (`:29`) exists and `config` is not
consulted (stored with dead-code allowance at `:184-210`). Gate clock/latency
counters on `track_latency`; cache per-destination `Arc<HopStats>` or use
sharded counters instead of a map entry per packet.

## 5. Protected RPC, nRPC codecs and capability parts

### 5.1 Core and leaf protected-RPC admission allocate full canonical copies per call

`src/adapter/net/org_admission_gate.rs:61-95` computes
`org_request_digest` by cloning every non-admission header, cloning the
service name, constructing a second `RpcRequestPayload`, allocating
`Vec::with_capacity(canonical.encoded_len())`, encoding the entire request
(including the full body), and hashing it. It is called on both provider
admission (`mesh_rpc.rs:1445-1450`) and caller proof minting (`:10241`).
The leaf has the same shape: `leaf/src/org/digest.rs:51-77` clones headers and
body into a canonical Vec; `proof.rs:184-198,305-329,450-465` plus
`cert.rs:524-530`/`grant.rs:590-596,953-960` allocate credential canonical
bytes and fixed-size transcripts per sign/verify.

Stream canonical fields directly into `blake3::derive_key`/`Hasher` (skip
admission headers without cloning), hash borrowed credential slices or stack
arrays, and build fixed binding transcripts in stack buffers. Keep a reusable
scratch buffer for the encoded path if the hasher needs contiguous bytes.

### 5.2 Core and leaf nRPC header decoders copy every header and reparse prefixes

`src/adapter/net/cortex/rpc.rs:1040-1100` `decode_headers` allocates a new
`String` for every header name (`:1075-1077`) and a new `Vec<u8>` for every
header value (`:1094-1098`), even though bodies are sliced zero-copy from the
input `Bytes`. Trace extraction also copies trace strings
(`:962-984`). In the leaf, `rpc_serve.rs:1277-1285` allocates a fresh header
Vec/string/bytes for every streaming `continue` chunk; `node.rs:4617-4624`
calls `decode_reply_frame(payload.clone())` and then `decode_route(&payload)`;
`rpc_wire.rs:783-831` parses `EventMeta` in both `decode_reply_frame` and
`decode_frame`; `decode_headers` (`:1067-1100`) allocates per header as above.
Use borrowed/Bytes-backed header views and static/shared streaming header
tuples; parse route/meta once and pass the parsed value through.

### 5.3 Capability-part dedup decodes first, verification copies the whole part, receiver sweeps partials per part

- `leaf/src/node.rs:3590-3612` calls `Part::decode(bytes)` before
  `is_duplicate`; `wire/src/cap_part/header.rs:186-229` runs
  `decode_records(body)` and allocates a `Vec<EntryRecord>`
  (`record.rs:253-263`) for every part, so duplicates pay full record decode.
  `cap_parts.rs:194-198` then calls `part.signing_message()`
  (`header.rs:259-276`), allocating a part-sized Vec just to verify Ed25519.
- `wire/src/cap_part/receiver.rs:825-827` calls `expire_partials(now)` at the
  start of every `receive`; `expire_partials` (`:1399-1412`) scans every open
  partial, allocates a `Vec<(u64, PartialId)>`, filters and sorts by `seq`,
  including for duplicate/expired/stale/over-budget parts. (The planned 50 ms
  housekeeping tick scan is separate; this runs synchronously on ingress.)
- Slice assembly copies each buffered slice (`receiver.rs:1287`), concatenates
  all slices into a new `Vec` (`:1299-1303`), copies the record body into a
  new `Bytes` (`:1167-1168`), clones `record.id` and the whole `Entry` into
  state (`:1173`), then `leaf/src/cap_parts.rs:880-904` clones the id again
  for the view map and `PartsChange`.

Add header-only/prefix decode and check duplicate before record decode; verify
with a stack/borrowed domain-prefixed message; track a minimum partial
deadline and ordered per-peer queue for expiry; keep `Bytes` views through
assembly and store shared `Arc<str>`/`Arc<Entry>` IDs where ownership permits.

## 6. Dataforts, Redex, MeshOS, MeshDB and aggregator

### 6.1 RS stripe close and durable blob/replica sync block or serialize async work

- **RS stripe close inline:** `dataforts/blob/erasure.rs:555-628`
  `close_stripe_with_rs` runs `encoder.encode_slices(&data_views)` (`:618`)
  and hashes every parity shard with `blake3::hash` (`:620-623`) synchronously
  inside the awaited `push_chunk`/stream loop (`blob/mesh.rs:1786-1808`).
  Data-chunk hashing is offloaded elsewhere but stripe close over k padded
  shards (40 MiB at 10 x 4 MiB) stalls the tokio worker. Offload RS encode +
  parity hashing to a bounded blocking pool or pipeline stripe close.
- **Replica catch-up fsync per chunk:** `redex/replication_catchup.rs:632-655`
  calls `file.sync()` after every `apply_sync_response`; `file.rs:1862-1876` /
  `disk.rs:1394-1415` issue three sequential `sync_all` calls (dat, idx, ts).
  Plan 1.1 removes the 500 ms heartbeat quantization, leaving catch-up capped
  at ~`chunk_size / (3 x fsync_latency)` per channel (roughly 12-50 MB/s at
  256 KiB chunks and 5-20 ms fsync). Coalesce durability syncs by bytes/time
  or before advertising a durable tail; keep barriers at heartbeat/close.
- **`sync_blob` serial fsyncs:** `dataforts/blob/mesh.rs:4187-4220` loops all
  chunks, re-derives `chunk_channel(&hash)` (`:4205`), does `get_file` and
  `file.sync()` (`:4209-4217`) synchronously on the async task. A 1 GiB
  manifest at 4 MiB chunks issues 768 serial fsyncs. Run in `spawn_blocking`
  with bounded concurrency and reuse cached chunk file/handle names.
- **GC sweep locks:** `blob/mesh.rs:1156-1288` calls `sweep_gc` ->
  `refcount.delete_if_deletable` (`:1231-1243`) whose closure invokes
  `redex.close_and_unlink_file` (`:1241`). `delete_if_deletable`
  (`blob/refcount.rs:370-399`) holds the DashMap shard write lock across
  `delete`; `close_and_unlink_file` (`redex/manager.rs:1046-1089`) holds the
  `files` DashMap entry/shard lock across `file.close()` and
  `std::fs::remove_dir_all` (`:1072-1082`). Each deletion blocks a tokio
  worker and all concurrent refcount/store/open operations in those shards.
  Move unlink/close outside locks (lifecycle reservation/deleting state) and
  run filesystem work on a blocking pool.

### 6.2 Blob publish and streaming helpers duplicate chunking/hashing/copies

- `blob/publish_with_blob.rs:172` computes `chunk_payload(&bytes)` and then
  calls `adapter.store(&blob_ref, &bytes)` (`:190`); `MeshBlobAdapter::store`
  (`blob/mesh.rs:3404-3520`) calls `chunk_payload(bytes)` again (`:3447`),
  verifies every chunk (`:3475-3487`) and copies the full payload into
  `Bytes::copy_from_slice(bytes)` (`:3503`). The copy is in plan 4.1's seam;
  the duplicate chunk/hash call site is a residual. Feed the already-computed
  chunks/hashes into a prehashed owned-bytes store path.
- `store_blob_reader` (`blob/mesh.rs:3313-3396`) hashes each up-to-4 MiB chunk
  inline with `blake3::hash` (`:3364`) and awaits `store_chunk_prehashed`
  before reading/hashing the next (`:3367`), serializing hash/write on the
  async task. Offload hashing above the existing threshold and pipeline
  hash/store with bounded in-flight count.
- Smaller: `fetch_chunk` calls `file.read_range(0, len)`
  (`blob/mesh.rs:2868-2875`), allocating two index Vecs for the normal
  single-event chunk instead of `read_one(0)`; `GreedyCacheRegistry::touch`
  (`dataforts/greedy/cache.rs:347-365`) clones `ChannelName` per read.

### 6.3 MeshOS/Redex/aggregator/MeshDB runtime scans

- **Backpressure tick per action:** `behavior/meshos/executor.rs:604-606` calls
  `self.backpressure.tick(now)` inside every `handle_one_retry`;
  `behavior/meshos/backpressure.rs:238-241` runs full `retain`s over `daemon_gates`
  and `chain_stabilization` plus `gc_drain_window`. Use deadline heaps/
  generation or prune only on the 100 ms tick/at a deadline boundary.
- **Reconcile per-tick sorts:** `behavior/meshos/reconcile.rs:208-209,231-232`
  collects and sorts every desired local/count chain key set every 500 ms just
  for deterministic order; `diff_scheduler` scans all `actual.replicas`
  (`:492-500`). Store desired maps in `BTreeMap`/revisioned sorted snapshots
  and cache the led-chain set.
- **Proximity probes clone CapabilitySets:** `behavior/meshos/probes.rs:135-153`
  calls `graph.all_nodes()` for RTT and `:193-217` again for health; each
  `ProximityNode` clone (`behavior/proximity.rs:307-325`) takes its `full_capabilities`
  `RwLock` and deep-clones the `CapabilitySet` when populated. Add a borrowed
  node iterator/scalar snapshot (`node_id`, `latency_us`, `last_seen`) and
  never clone capabilities for probes.
- **Redex retention scans under lock:** `redex/file.rs:1566-1574` holds
  `state.lock()` while `compute_eviction_count` walks all retained entries
  for `max_bytes` and all timestamps for `max_age` (`retention.rs:53-66,96-104`),
  even when no cap is exceeded; on eviction it builds several full-array
  copies (`file.rs:1629-1690`). Track retained bytes and expiry indices or use
  monotone binary search with a cheap prefix/suffix check, and build the
  post-eviction arrays once.
- **Gravity tick scans all counters:** `dataforts/gravity/counter.rs:291-319`
  iterates every counter calling `decay_to` (which calls `powf` at `:55-74`)
  and `commit_emissions` (`:333-353`) runs `counters.retain` under the
  registry mutex; blob twin repeats in `BlobHeatRegistry::tick_flight`/`prune_settled`.
  Keep an active set of nonzero counters and an explicit prunable set so tick
  work is O(active/changes), not O(capacity) with per-counter `powf`.
- **MeshDB lineage repeats full-fold coverage:** `behavior/meshdb/planner.rs:802-840,861-910`
  calls `best_tip` per visited lineage entry (`:812,837,872,907`);
  `best_tip` (`:1027-1032`) calls `collect_coverage(chain)` (`:1111-1151`),
  which calls `capability_tags_for_all` (one fold lock, a
  `HashMap<NodeId, Vec<String>>` and cloned unioned tags for every publisher)
  per call. Depth D costs `O(D x publishers x tags)` and D map/Vec builds.
  Build one fold snapshot per plan and memoize coverage/best-tip per chain;
  use borrowed tag iteration.
- **Aggregator query-client cache clones:** `aggregator/query_client.rs:277-305`
  returns `entry.summaries.clone()` while holding the cache read guard; insert
  also clones. `aggregator/query_v2.rs:501-517` returns
  `entry.records.clone()` under the guard and clones on insert. Store
  `Arc<[...]>`/`Arc<Vec<...>>` and clone one Arc.
- Smaller/residual: `MeshDB planner children_of/parent_of` takes one fold lock
  per publisher via `capability_tags_for` (`planner.rs:988-1025`, same class
  as plan 3.2); `RedexIndex` exists but NetDB/Cortex query paths still use
  full-table scans (`redex/index.rs` mostly tests; `memories/state.rs:103-108`,
  `tasks/state.rs:76-81`).

## 7. Payments, A2A, Cortex and MCP

### 7.1 A2A queue listing reads and parses the entire purchase store per attempt key

`payments/src/flow/a2a/json.rs:511-531` `attempts_json` calls `my_keys`
(`:551-563`), which calls `flow.attempts()` -> `A2aPurchaseStore::attempts()`
(full `load_json`), then for each key calls
`flow.stored_attempt(provider, task_id)` -> `A2aPurchaseStore::attempt()`
(another full `load_json` per key, `a2a.rs:888-890`), and finally
`retained_attempts()` (another full load, `a2a.rs:909-915`). For N keys of
serialized size S, listing does N+2 whole-file reads/parses and O(N x S) JSON
work; `attempt_row` also converts each record through
`serde_json::to_value` (`:537-543`). Add one `snapshot()`/partition load and
serialize borrowed row projection fields.

### 7.2 Payment state checks re-decode requirements/payloads, clone limits, sweep guards and clone billing events

- **Spend limits cloning:** `payments/src/policy/spend.rs:374-405,440-444,486-505`
  clones `network`, `asset_caip`, `quote_id`, `capability`,
  `requirements_asset`, formats `counter_key`/`approve_hint` on every check,
  and clones `SpendLimits` (contains `Vec<String>` allowed networks/assets) via
  `s.get(&capability).unwrap_or(&s.defaults).clone()` (`:440-444`). Borrow
  quote fields, avoid the limits clone, build `approve_hint` only on deny,
  and materialize `asset_caip` only when needed.
- **Settlement re-decode:** `payments/src/engine/mod.rs:3189-3231`
  `build_billing` and `required_amount_from` base64-decode `requirements_b64`
  and call `X402Carry::from_bytes`/validate just to read `network`/`asset`/
  `amount`, though `accept_payment` already holds parsed requirements;
  `re_verify_with_checker` (`:2307-2328`) decodes requirements and
  `payload_b64` again before every checker call. Pass parsed values into
  billing and cache derived fields/payer authorization from settlement.
- **Quote-request replay guard:** `payments/src/core/quote_request.rs:533,645`
  allocates `nonce.to_string()` per admit/release; `sweep` (`:604-630`) runs
  `seen.retain` and then clears/rebuilds `per_caller` by iterating every
  surviving `(caller, nonce)` and re-hashing caller keys at a sweep every
  `capacity/8` = 12,500 admits at the 100k default. Update per-caller counts
  incrementally, use compact/borrowed nonce keys, and deadline-bucket sweeps.
- **Billing broadcast clone:** `payments/src/billing/mod.rs:194-196` always
  `self.tx.send(event.clone())` after durable write, cloning all String fields
  even when `receiver_count() == 0`. Check subscribers or broadcast
  `Arc<BillingEvent>`/serialized bytes.
- **HTTP-402 registry hash:** `payments/src/flow/http402.rs:546-554` calls
  `self.registry.reference()` when minting each local pseudo-quote;
  `AssetRegistry::reference` (`core/registry.rs:127-131`) canonicalizes
  (serde_json::to_value + recursive sort + hex + blake3) the entire immutable
  registry per fetch. Precompute/cache `RegistryRef` with the flow/registry.

### 7.3 Cortex `watch_tools`, view folds/ingest and checkpoint restore

- **Tool watch rescans fold per watcher/change:** `mesh.rs:39534-39603`
  `list_tools` walks every fold entry, parses every tag into `Vec<Tag>`,
  builds input/output schema metadata keys with `format!`, and clones every
  descriptor/tag/schema via `ToolDescriptor::from_capability`
  (`cortex/tool.rs:168-200`); it then buckets/sorts results. `watch_tools`
  runs this for initial snapshot (`mesh.rs:39684-39688`) and again after
  every fold change per watch (`:39744-39748`) with no coalescing/revision
  cache. Maintain an indexed tool map keyed by `(tool_id, version)` or cache
  `Arc<Vec<ToolDescriptor>>` per fold revision, coalesce changes, filter
  entries by `tool:` presence before `Tag::parse`, and diff cached snapshots.
- **View ingestion double parses/copies, fold canonicalizes per key:**
  `cortex/view/adapter.rs:242-245` `ingest(&Value)` calls
  `payload.to_string().as_bytes()` then the fold parses the bytes back
  (`view/fold.rs:337`); `ingest_json_with_dispatch`
  (`adapter.rs:256-276`) parses the whole payload into `IgnoredAny` to
  validate, then appends raw text and copies `meta + json` into a fresh Vec.
  `view/fold.rs:195-203,278-286` calls `canonical_json` per updated field;
  `view/config.rs:799-830` allocates output with no capacity, collects/sorts
  `Vec<&String>` per object and serializes each key via
  `Value::String(k.clone()).to_string()`; fold also allocates fresh
  `updates`/`faults` Vecs per event (`fold.rs:333,374-375`). Serialize once
  into a reusable header+payload buffer, use a streaming/borrowed canonical
  JSON writer, and reuse scratch vectors.
- **Checkpoint restore/store double reads/copies:**
  `cortex/checkpoint.rs:119-131` `store` calls `load(redex, ...)` first,
  which reads the whole existing checkpoint (up to 4 GiB) and `postcard`
  decodes the full state just to check version/origin (`:78-101`); it then
  copies `state.to_vec()` into `Checkpoint` and `postcard::to_allocvec`
  copies the envelope again (`:126-131`). Validate a fixed header/prefix
  without deserializing state, and serialize header + borrowed state slice
  directly.

### 7.4 MCP provider-side describe/search clones and fingerprints

- `adapters/mcp/src/wrap/catalog.rs:153-210` `DescribeHandler::call` takes a
  catalog read-guard snapshot, builds visible refs, then `render` maps every
  selected tool through `(*t).clone()` (`:201-209`) before
  `serde_json::to_vec`. Each `BridgedToolInfo` owns strings and full
  `serde_json::Value` schemas; a single-tool request still clones matching
  schema trees (and filters the full catalog). Serialize borrowed tools with a
  wrapper or cache rendered catalog bytes per generation; index by `tool_id`.
- `adapters/mcp/src/serve/mesh_gateway.rs:148-163,577-591` search calls
  `remember_fingerprint` per tool, locking a `Mutex` and allocating
  `(capability.to_string(), node)` keys; `group_capabilities`
  (`grouping.rs:105-203`) recomputes `descriptor_fingerprint` for each tool;
  each `schema_hash` (`wrap/descriptor.rs:103-151`) deep-clones and sorts the
  whole JSON schema and serializes it. Compute fingerprints once per catalog
  item, carry them into grouping, batch inserts, and avoid per-lookup string
  keys.

## 8. Go bindings and FFI

- **Go Redex hex/JSON transport:** `src/ffi/cortex.rs:1392-1461,1586-1641`
  converts every Redex payload to `payload_hex` via `hex_encode` (`:1404,1411`),
  serializes as JSON, then Go `go/cortex.go:184-199,312-352,389-451` unmarshals
  and hex-decodes every payload (`:192,427-428`). Add a binary range/tail ABI
  returning length-prefixed record blocks (seq, checksum, flags, payload
  length, raw payload) and parse in Go without hex/JSON.
- **Go watch/tail idle polling:** `go/cortex.go:416-418,728,1049` and
  `go/view.go:537` call `net_*_next(cursor, 50, ...)` in a goroutine loop so
  every open watch wakes 20 times/sec, takes a Tokio mutex/timer and returns
  timeout even with no events. Add a close/cancel operation that wakes blocked
  `next` (Notify/oneshot), call with `timeout_ms == 0`, and close from a
  context watcher.
- **Go nRPC call copies:** `go/mesh_rpc.go:830-880,1530-1532,1602-1604,2112,2308,2572,2774`
  uses `stringToCBytes`/`bytesToCBytes` (`:1927-1944`), which first copies Go
  string/bytes into a Go []byte and then allocates/copies C memory per call
  (then frees). Pass Go pointers with `runtime.KeepAlive` for synchronous FFI
  calls or reuse scratch buffers; keep `C.CBytes` only for retained callbacks.
- **Go stream send/inbox/Redis dedup/cstrings:** `go/mesh.go:1139-1179`
  allocates two C arrays (`ptrBytes`, `lenBytes` at `:1151-1152`) and pins
  every payload per `Send`; add a single-payload FFI fast path and reuse one
  contiguous C allocation. `src/ffi/mesh.rs:2284-2330` allocates C memory and
  copies each event (`:2317-2322`), then `go/stream_inbox.go:70-101` copies
  it into Go and frees (`:97`); add `recv_into`/bulk ABI. `go/redis_dedup.go:157-181`
  locks a Go mutex, allocates `C.CString` (`:176`), crosses cgo, validates
  UTF-8, and locks a Rust mutex (`src/ffi/redis_dedup.rs:167-179`) per Redis
  entry; add a length-taking FFI and borrow Go bytes with `KeepAlive`.
  `src/ffi/mesh.rs:303-311` `c_str_to_string` copies every C string to owned
  `String` before synchronous borrow (used by publish/channel/token/view/
  predicate/schema paths); borrow `CStr::to_str()` or accept `(ptr, len)`.
- **FFI watcher lock hold:** `src/ffi/cortex.rs:2268-2289` (tasks),
  `:2982-3003` (memories) and `:5129-5148` (view) keep the cursor
  `stream.lock().await` guard alive while converting rows and calling
  `write_json_out` (JSON serialization + C allocation). Extract the guard
  before serialization (mirroring `net_redex_tail_next` at `:1639-1641`),
  especially for large batches.
- **Smaller FFI:** `net_redex_file_read_range` and `net_poll_ex`-style
  per-record JSON/network serialization overheads remain for new binary ABIs;
  metrics scrapes allocate per-channel/per-service (`redex/replication_metrics.rs:286-306,388-431,540-548`;
  `dataforts/blob/metrics.rs:373-485`; `mesh_rpc_metrics.rs:309-344`) and can
  render with one `write!` buffer and fixed bucket arrays.

## 9. Legacy structural/deferred items still open (not in the Dec 18 plan)

| Item | Current evidence | Prior note |
|---|---|---|
| Default send syscall per packet; `sendmmsg` only on scheduled/router drain | Direct publish sends `sink.send(&wire, next_hop).await` per packet (e.g. `mesh.rs:51150-51155` and `adapter/net/mod.rs:1558-1564`); router batching at `router.rs:1106-1260` only handles scheduled queue | June §2.1 structural; per-socket egress aggregator needed |
| Per-event `StoredEvent` `String` ID formatting | `mesh.rs:37016-37019` and `adapter/net/mod.rs:1298-1302` allocate `String::with_capacity(24)` + `write!("{}:{}", seq, i)` per delivered event | June §2.3 deferred (public `StoredEvent.id: String` API design) |
| Single-task ingress ceiling | Ingress decrypt/dispatch remains on one task; plan 1.3 offloads only blob/scoped-relay blocking work | June §2.11 structural (sharded receive tasks not planned) |
| Streaming RPC per-chunk header allocations | `core`/leaf clients allocate header `String`/Vec per continue chunk (`mesh_rpc.rs:3145-3160`; `leaf/rpc_serve.rs:1277-1285`; leaf wire decoder) | June §3.9 deferred (`RpcHeader` typedef/wire-adjacent) |
| Semver RHS reparse per predicate evaluation | `behavior/predicate.rs:1520-1542` calls `parse_semver(version)` on every evaluate; enum codec-adjacent | June §4.8 deferred |
| `may_execute` verdict cache not built | `capability_bridge.rs:1307-1448` derives caller axes per call; plan 3.2 batches but does not cache verdicts | June §4.2 partial (verdict cache pending) |
| NetDB/Redex query full-table scans; `RedexIndex` not wired to query paths | `cortex/memories/state.rs:103-108`, `tasks/state.rs:76-81` scan tables; `redex/index.rs` is exported/test-only; Redex retention/compute still scans | June §5.10 structural |
| Loopback pps and replication catch-up benchmark coverage | Bench coverage gaps remain; new Dec 18 catch-up/replication math is not yet a regular benchmark | June bench gaps #2/#3 |

## Suggested order for these new findings

1. **High-throughput data and client boundaries:** JetStream poll RTT,
   JetStream/Redis decode copies, SDK-TS Deck quadratic parser, Go Redex/watch/
   nRPC/stream inbox, Leaf/browser event boundary and leaf outbound copies.
2. **Browser store and RTC scale:** browser-ts `encodeMessage` re-validation,
   HandleLedger sort, owner diffs, RTC driver/session scans, RTC/leaf
   reassembly sweeps, RTC ingress/`submit` copies.
3. **Durability/dataforts and control-plane scans:** RS stripe offload,
   catch-up/sync_blob fsync coalescing, GC lock scopes, Redex retention,
   MeshOS backpressure/reconcile/probes, scoped routing/announcements,
   `org_request_digest`, protected RPC/capability-part copies.
4. **Payments/Cortex/MCP/Deck:** A2A N+2 listing, spend/settlement re-decodes,
   quote replay sweep, view ingestion/double parse, checkpoint prefix,
   `watch_tools` revision cache, MCP describe/search, Deck BlobsTail/Python
   JSON snapshots.
5. **Legacy structural items** once a protocol/API boundary decision allows:
   sendmmsg default, compact `StoredEvent` ID, sharded ingress, streaming
   headers, semver caching, verdict cache, RedexIndex wiring.
