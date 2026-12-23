# Performance audit: failure modes, scale and the recent fixes (2026-12-23)

Written at `master` `7359e2a95`. Line numbers refer to that commit. Paths are
relative to `net/crates/net/` unless they start with `docs/`, `go/` or `web/`;
`net/` stands for `src/adapter/net/`.

[`PERF_ISSUES_RANKED_PLAN.md`](../plans/PERF_ISSUES_RANKED_PLAN.md) ranks issues
1–51 and
[`PERF_AUDIT_2026_12_19_REMAINING_SURFACES.md`](PERF_AUDIT_2026_12_19_REMAINING_SURFACES.md)
adds 52–113. This audit adds 50 more, **numbered 114–163 so the lists can be
merged**: 1 Critical, 22 High, 21 Medium and 6 Low.

- **Nothing here was run or timed.** Every cost is arithmetic from constants in
  the code, or an estimate and marked so. Measure an issue before scheduling it.
- **Several are correctness problems as much as speed problems:** calls that
  never end (116, 117), an upload that loses data and reports success (118),
  and disk space that is never reclaimed (127).
- **Eleven come from, or are left over by, recorded fixes.** See
  [Effect on recorded issues](#effect-on-recorded-issues).

## How this was done

Eight read-only passes: the perf commits since 2026-12-19; blocking work and
locks across the crate; scaling with peers and churn; nRPC end to end; storage;
the wire, WebRTC and browser paths; bindings, SDKs, payments and MCP; and the
capability, organization, MeshDB and compute layer. Each finding had to name a
production call chain, the quantity that grows, any cap on it, and what would
disprove it.

The cited code was then read a second time for the Critical finding, every High
finding and most of the rest. That second reading checked the mechanism, not the
cost. **Rows marked † were read by one pass only**, in whole or in the part the
note names.

## How to read the tables

| Severity | Meaning |
|---|---|
| Critical | A hard ceiling or an outright failure at ordinary load |
| High | Limits throughput, stalls unrelated traffic, or grows without bound |
| Medium | A clear cost at scale or in one feature |
| Low | Real but small; fix it when already working in that code |

Severity is for a deployment that uses the feature. "Needs" names what must be
on for the issue to exist.

| Difficulty | Meaning |
|---|---|
| Easy | Contained change, no contract or ordering question |
| Medium | Touches concurrency, caching or a security check; needs new tests |
| Hard | Changes a wire format, a storage format or a core structure |

"Ingress task" means the single task that receives and dispatches every packet
(plan issue 12).

## Critical

| # | Issue | Difficulty | Needs |
|---|---|---|---|
| 114 | A persistent Tasks, Memories or NetDb store replays its whole history on every open and stops accepting writes at 3 GiB of it | Medium | A persistent store |

### 114. Persistent Cortex stores fill up for good

- **Where:** `net/cortex/tasks/adapter.rs:157` and `:522`,
  `net/cortex/memories/adapter.rs:181` and `:525`, `net/cortex/checkpoint.rs:108`,
  `net/redex/segment.rs:21`, `net/netdb/db.rs:368`.
- **Why:** opening resumes from a checkpoint, but the only code that writes one
  is the restore of a foreign snapshot, which records that it covers nothing
  (`resume = None`). So every open folds the log from the start. NetDb's file
  has no retention and no option for it. The heap segment keeps every payload,
  and appends fail with `PayloadTooLarge` at `MAX_SEGMENT_BYTES`.
- **Cost:** deleting rows frees nothing. At an assumed 1 KiB per event, 3 GiB is
  3.1 million events: 3.6 days at 10/s, 36 days at 1/s. All of it is in memory.
- **No way out today (†):** restoring a snapshot into the same store still
  replays everything, and sweeping retention through `open_with_config` leaves a
  gap that makes the next open fail with `FoldStoppedBeforeSeq`.
- **Fix:** write checkpoints that carry this log's own position, resume from
  them, then trim below them. The `None` is right for a foreign snapshot, so a
  same-log checkpoint has to be told apart from one.
- **Disproof:** a persistent reopen that folds fewer than `next_seq` events.
- **Not affected (†):** Workflow and generic `CortexAdapter` restores use
  `last_seq`.

## High

| # | Issue | Difficulty | Needs |
|---|---|---|---|
| 115 | A departed peer is never evicted, because our own sends reset its idle clock | Easy | Default |
| 116 | A streaming call never ends when its provider dies, even with a deadline | Easy to Medium | nRPC streaming |
| 117 | A provider keeps a public streaming call after its caller vanishes | Medium | nRPC streaming, no deadline |
| 118 | A default client-streaming upload silently loses chunks when the handler is slower | Easy | nRPC streaming |
| 119 | Every replicated channel copies the node's whole tag set every 500 ms, under one lock | Easy | Replication with non-pinned placement |
| 120 | A full inbound queue is treated as packet loss and shrinks the whole session's window | Medium | Default |
| 121 | Announcements are flooded one packet per peer, twice, and JSON-decoded before the duplicate check | Easy, then Medium | Hundreds of direct peers |
| 122 | Every peer failure floods every peer, dead ones included, and copies the route table | Medium | Many failures at once |
| 123 | The retransmit timeout has no margin on a steady path, so a small delay step resends the window | Easy | Default |
| 124 | One reordered packet is treated as a loss | Medium | Default |
| 125 | Net's retransmit timeout runs on top of the browser's reliable channel | Medium | WebRTC |
| 126 | 8 KB datagrams multiply packet loss about six times at a 1,500-byte MTU | Hard | UDP over the internet |
| 127 | Blob disk space from earlier runs is never reclaimed | Hard | Persistent blobs |
| 128 | Every in-memory Redex file reserves 64 MiB when opened | Easy | Default config; worst on Windows |
| 129 | A retention sweep on a persistent file rewrites everything that survives, under the file lock | Easy, then Hard | Persistent file with retention |
| 130 | Creating persistent chunks is serial, with several fsyncs each, on an async worker | Easy, then Medium | Persistent blobs |
| 131 | Serving a chunk reads and hashes on an async worker, with no task limit | Easy to Medium | Persistent, unreplicated blobs |
| 132 | Hedged calls in Node and Python wait for the slowest provider | Easy | Node or Python hedging |
| 133 | Every waiting Go call or stream read holds an OS thread; 10,000 ends the process | Easy cap, then Hard | Go |
| 134 | Python Redex `sync` and `close` hold the GIL through their fsyncs | Easy | Persistent file |
| 135 | Idle async Python subscribers occupy the default thread pool | Easy to Medium | Async Python |
| 136 | `persistStore` in the TypeScript SDK grows until appends fail | Easy | `persistStore` |

### 115. Departed peers are never evicted

- **Where:** the eviction sweep, `net/mesh.rs:39556`; `is_timed_out`,
  `wire/src/session.rs:2805`; the sends that call `touch()`, `net/mesh.rs:13363`
  (even when the send failed) and `:52790`.
- **Why:** a Failed peer goes only after 30 × `session_timeout`, 900 s, without
  activity. `last_activity` counts our own sends. The 150 s re-announcement
  (`broadcast_emission`, `:54063`) goes to every entry in `peers` with no check
  for failure, and so does each forwarded announcement (`:49300`). UDP to a dead
  host normally reports success.
- **Grows:** peers, sessions, address maps and detector entries, one per departed
  node id, with no cap found. A reconnect under the same id replaces its entry.
- **Cost:** 100 departures per 10 minutes leaves 14,400 dead peers after a day.
  At the 0.95 µs per peer and tick measured for issue 98, the retransmit loop
  alone is about 55% of a core.
- **It also holds up other cleanup.** A unary call ends early only when the
  peer's session leaves `peers` (`holds_live_session`, `:24566`), so a call with
  no deadline to a peer that stays in the table waits with it. 116 and 117 need
  eviction too.
- **WebRTC (†):** those peers get 90 s, so forwarded announcements less than 90 s
  apart can pin a vanished browser in a `max_peers` slot.
- **Fix:** judge eviction by `last_inbound`, which exists (`heard_within`,
  `wire/src/session.rs:2782`), and leave Failed peers out of announcement
  fan-outs.
- **Disproof:** a test whose re-announce interval is shorter than the dead-peer
  timeout and still evicts. `tests/peer_death_evicts_peer_map.rs` uses 9 s
  against the 150 s default, so it does not see this (†).

### 116. A caller's stream never ends when the provider dies

- **Where:** `retire_unary`, `net/cortex/rpc.rs:9424`; the pass that calls it,
  `net/mesh.rs:38546`; `RpcStream::poll_next`, `net/mesh_rpc.rs:2694`;
  `DuplexStream::poll_next`, `:3833`.
- **Why:** the only cleanup of pending calls on session loss skips every entry
  that is not `Unary`. The two streams poll their channel and nothing else; the
  caller's deadline is not enforced on its own side.
- **Effect:** `next()` waits forever. `finish()` on a client stream does honour
  a deadline (`:3341`), but with the default `deadline: None` it also waits
  forever.
- **Grows:** a pending entry, a channel and the application's task per stream
  open when a provider dies.
- **Fix:** keep the session id in streaming entries and retire them in the same
  pass; add a local deadline timer.
- **Disproof:** another path that cancels these entries. None was found.

### 117. A provider keeps abandoned public streams

- **Where:** the pump's wait for credit, `net/cortex/rpc.rs:6420`; session-loss
  retirement, `net/mesh.rs:29942` and `:39647`, which covers protected calls
  only; the reply fallback, `net/mesh_rpc.rs:5330`; `publish` with no
  subscribers, `net/mesh.rs:51831`.
- **Why:** once the session is gone, a chunk falls back to the roster, has no
  subscriber and returns `Ok`. The pump counts it as sent, uses up its 64
  credits and waits for a grant that cannot come.
- **Cost per abandoned call:** two tasks and a queue of up to 1,024 chunks, so up
  to about 8 MiB at 8 KiB each. A handler waiting for input or for queue space
  never returns.
- **Limits:** a nonzero deadline ends it.
- **Fix:** retire public calls by `(peer, session)` on eviction, and treat "no
  session, no subscriber" as unsent.
- **Disproof:** kill a caller mid-stream with no deadline and see the provider's
  in-flight count return to 0.

### 118. Default uploads lose chunks

- **Where:** `net/cortex/rpc.rs:7634` (`try_send`, then a debug log);
  `request_window_initial: None`, `net/mesh_rpc.rs:249`.
- **Why:** a public upload has no window by default. A chunk that meets the full
  1,024-slot queue is dropped after the transport has acknowledged it, and the
  handler can return `Ok` over the gap. Protected calls end with
  `ResourceExhausted` instead.
- **Status:** the code calls this the "drop-and-continue contract (Q3)", so
  changing it is an owner decision. Issue 74 gave responses a default window but
  not uploads.
- **Cost:** at an assumed 50,000 chunks/s in and 10,000/s handled, the queue
  fills in about 26 ms.
- **Fix:** a default upload window. Flow-controlled uploads are refused for
  relayed callers (`net/mesh_rpc.rs:2232`, †), which has to be settled first.
- **Disproof:** 5,000 chunks with default options to a handler that sleeps 1 ms
  per chunk arrive whole.

### 119. Replica candidacy costs K² in replicated channels

- **Where:** `claim_replica_candidate`, `net/mesh.rs:54613`;
  `advertises_replica_candidate`, `:54533`; called every tick from
  `resolve_placement`, `net/redex/replication_runtime.rs:1234`.
- **Why:** each channel, each 500 ms, takes a node-wide mutex, clones the whole
  `CapabilitySet` and formats tags to strings until one matches. Each replicated
  channel adds a tag, and each replicated blob chunk is a channel. Issue 26
  cached the `resolve()` on the next line, and 96 quietened heartbeats but not
  the tick.
- **Cost (estimate, 110 ns per tag):** 256 chunks (1 GiB), 1.5% of a core; 2,560
  chunks (10 GiB), 1.4 cores. The mutex serializes the calls, so ticks and
  heartbeats fall behind near 9 GiB.
- **Second cost:** the `resolve()` cache is keyed on `change_generation()`
  (`net/redex/replication_placement.rs:176`), which keep-alives bump (†). Issue
  69 added a content-only signal that it could use.
- **Fix:** look the parsed tag up by reference, or remember the claim.
- **Disproof:** a profile of an idle node with 2,560 replicated chunks.

### 120. A full inbound queue looks like loss

- **Where:** `net/mesh.rs:37472` (returns with no acknowledgement or signal);
  `get_timed_out`, `wire/src/reliability.rs:1615`; `cut`, `wire/src/path.rs:353`.
- **Why:** issue 62 refuses a reliable packet when the application's queue
  (64 MiB) is full. The sender times out. On the second timeout the cut is
  `Loss::Again`, which drops the window to two packets, and issue 59 made that
  window shared by every reliable stream to the peer.
- **Effect:** one unread application queue slows nRPC replies and blob transfers
  from the same sender. While the window is full, other streams get one packet in
  flight each: at 50 ms, about 20 packets/s per stream.
- **Fix:** withhold stream credit when the queue is full, or send an explicit
  "receiver full" that does not cut the window.
- **Disproof:** fill a small `inbound_queue_bytes` and measure concurrent nRPC
  through a 50 ms proxy.

### 121. Announcement flooding

- **Where:** `handle_capability_announcement`, `net/mesh.rs:48633` (decode) and
  `:48743` (duplicate check); `finish_capability_announcement`, `:49007`;
  `forward_announcement_frame`, `:49300`.
- **Why:** each statement is sealed and sent to each peer in its own packet, from
  its own task with its own copy of the peer list. The whole announcement is
  JSON-decoded on the ingress task before the duplicate check. The duplicate key
  includes whether the copy was direct, so a node that gets both a direct and a
  relayed copy verifies and forwards both.
- **Cost in a full mesh (†, arithmetic):**

| Direct peers | Sends/s per node | Duplicate decodes/s |
|---|---|---|
| 1,000 | up to ~20,000 | up to ~13,300 |
| 3,000 | up to ~180,000 | up to ~120,000 |

  At an assumed 10 µs per decode, the ingress task is full near 2,700 peers.
- **Fix:** check for a duplicate before the full decode, and forward once per
  (origin, version). Then batch per peer, as issue 61 did for pingwaves. The
  direct copy must still be processed: it is what pins the peer's identity.
- **Disproof:** a decode under 1 µs, or no deployment above a few hundred direct
  peers.

### 122. Failure floods

- **Where:** `check_all`, `net/failure.rs:418`; `on_failure`,
  `net/mesh.rs:17573`; `run_route_withdrawal_flood`, `:7974`;
  `all_route_candidates`, `net/reroute.rs:247`.
- **Why:** each failed peer spawns a task that copies all peers and seals one
  packet for each, failed ones included. Withdrawals for several destinations are
  not combined. Each failure also copies the route table on the heartbeat task.
  The damper is per destination, so it does not limit distinct failures.
- **Cost:** F failures cost F × P sends. 100 leaving a 1,000-peer mesh is 100,000
  sends per node. Losing the uplink with 1,000 peers is up to 1 million, all to
  peers that are gone.
- **Differs from the December 19 audit**, which found route withdrawal fine.
- **Fix:** gather the failures of one `check_all`, scan routes once, skip Failed
  targets and send one packet of several events per live peer.
- **Disproof:** a trace in which correlated failures always spread over many
  ticks.

### 123. No margin on the retransmit timeout

- **Where:** `update_rto`, `wire/src/reliability.rs:1099`:
  `(srtt + 4·rttvar).clamp(10 ms, 2 s)`.
- **Why:** `rttvar` loses a quarter with each steady sample, and only the total
  has a floor. At a steady 100 ms the margin is about 2 ms after 16 samples. What
  is left is the 0–25 ms tick. Linux keeps about 200 ms.
- **Cost:** a delay step of more than about 25 ms marks nearly everything in
  flight as lost: up to a window is sent twice and the window is halved. Real
  jitter keeps `rttvar` up, so the steadiest paths are the most exposed.
- **Fix:** a floor on the variance term, for example
  `max(4·rttvar, 25 ms + srtt/8)`.
- **Disproof:** a proxy with 30 ms delay steps and no loss that shows no resends.

### 124. Reordering is treated as loss

- **Where:** `build_session_control_events`, `net/mesh.rs:1103` (a NACK with any
  gap); `on_nack`, `wire/src/reliability.rs:1502` (resends and cuts at once).
- **Why:** there is no reordering threshold. TCP and QUIC wait for three later
  packets.
- **Cost (†, a model of the rules in `path.rs`, 1 MiB window at 100 ms):** one
  reordering per round trip holds a stream near 0.66 MB/s, one per five round
  trips near 10 MB/s; if the path is judged to have a queue, 0.25 and 0.66 MB/s.
- **Limit:** packets swapped within microseconds may both arrive before the
  drainer runs.
- **Fix:** wait for three later packets or an eighth of a round trip before
  cutting. The SACK ranges carry what that needs.
- **Disproof:** a proxy that reorders without loss and causes no NACK resends.

### 125. Two layers of retransmission on WebRTC

- **Where:** the reliable, ordered DataChannel, `leaf/src/rtc.rs:609`;
  `spawn_retransmit_loop`, `net/mesh.rs:38570`, which does not exempt RTC peers;
  the leaf's own resends, `leaf/src/session.rs:855` (†).
- **Why:** on this channel a packet can be late but not lost. SCTP needs at least
  a round trip to repair a lost chunk, and everything behind it waits. With 123,
  Net's timeout expires for the window meanwhile and queues duplicates behind the
  blockage.
- **Cost (estimate):** one lost chunk of about 1.2 KB can cause up to 64 KiB of
  duplicates per stream.
- **Fix:** on the reliable channel, no timeout resends, or only after several
  seconds. A session routed onward over UDP still needs them.
- **Disproof:** `retransmit_packets_sent` near zero on an RTC link with 1% loss.

### 126. 8 KB datagrams

- **Where:** `MAX_PACKET_SIZE`, `wire/src/protocol.rs:33`.
- **Why:** at a 1,500-byte MTU, a full packet is six IP fragments, and losing one
  loses all six.
- **Cost:** 1% loss becomes 5.9%, and 3% becomes 16.7%. A path that drops
  fragments loses every large packet. The 1% figures in
  `docs/internal/plans/STREAM_WINDOW_AND_CONGESTION_PLAN.md` appear to come from
  dropping whole datagrams (†), so a real link would do worse.
- **Partly known:** `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md` states the
  dependency (†), and capability parts already use 1,232 bytes.
- **Fix:** a packet size that depends on the path. It means more packets per
  byte, so it interacts with issue 12.
- **Disproof:** a `tc netem` loss test at MTU 1,500 that matches the proxy.

### 127. Blob space is never reclaimed

- **Where:** `sweep_gc`, `net/dataforts/blob/mesh.rs:1205`; the in-memory table
  it reads, created empty at `:551` and filled only by stores (`:2999`, `:3007`);
  `net-blob gc`, `src/bin/net-blob.rs:680`.
- **Why:** the sweep sees only chunks stored since the process started. The one
  non-test caller is `net-blob gc`, a new process, so it always sweeps nothing.
  The Node, Python and Go bindings expose no sweep.
- **Do not simply schedule the sweep.** Almost nothing in production adds
  references (†), so it would delete live chunks once they pass the retention
  floor.
- **Fix:** rebuild the table from the chunk directories at open, and add a durable
  source of references first.
- **Disproof:** `net-blob put`, then `net-blob gc --retention 0s` in a second
  process, reclaiming a chunk.

### 128. 64 MiB reserved per in-memory file

- **Where:** `max_memory_bytes`, `net/redex/config.rs:198`; `RedexFile::new`,
  `net/redex/file.rs:161`; `with_capacity`, `net/redex/segment.rs:89`.
- **Cost:** 1,000 channels reserve 62.5 GiB. Windows, and Linux with strict
  overcommit, count that as committed, so allocation fails and the process
  aborts. Default Linux reserves address space only.
- **Partly known:** the comment in `chunk_file_config`
  (`net/dataforts/blob/mesh.rs:2754`) describes this failure. Only blob chunks
  were changed.
- **Fix:** reserve nothing by default. The segment already grows in pieces of up
  to 1 MiB without copying.
- **Disproof:** flat commit charge on Windows while opening 1,000 default files.

### 129. Retention rewrites the survivors

- **Where:** `try_sweep_retention`, `net/redex/file.rs:1603`; `compact_to`,
  `net/redex/disk.rs:1518`.
- **Why:** one expired event is enough to copy everything that survives and fsync
  it, with the file's lock held. There is no slack.
- **Cost:** with a 1 GiB cap, a sweep every 60 s and an assumed 10 KB/s of input,
  each sweep writes 1 GiB to drop 600 KB: about 1,800 times, 1.4 TiB a day.
  Appends and reads on the file wait for each one.
- **Relation to 32:** that fix removed the memory spike and recorded that the lock
  remains. It does not mention the amplification.
- **Fix:** sweep only an eighth past the limit, as 97 did for the greedy cache.
  Segmented files that drop whole segments are the full fix.
- **Disproof:** bytes written per sweep that track bytes evicted.

### 130. Persistent chunk creation is serial

- **Where:** `store_chunk_locked`, `net/dataforts/blob/mesh.rs:2942`; the first
  generation, `net/redex/disk.rs:2322`, and `write_manifest_atomic`, `:1962`;
  `store_dir`, `net/dataforts/dir.rs:472`.
- **Why:** a new chunk opens a file and fsyncs the directory, the manifest and the
  directory again (on Windows, one fsync and a write-through rename), inline on an
  async worker. `store_dir` allows 16 at once with `buffer_unordered` in one task,
  and these calls never yield, so the stores run one after another. Hashing was
  moved off the worker by 21.
- **Cost:** 30,000 small files make 90,000 fsyncs: 90 s at an assumed 1 ms each,
  12 minutes at 8 ms. Under the default policy the chunk's own bytes are not
  synced, so these protect the manifest of an empty file.
- **Relation to 72 and 111:** 72 counted these fsyncs for unknown hashes only; 111
  moved the open out from under the map's lock, not off the worker.
- **Fix:** skip the fsync for a first-generation manifest, after a durability
  review. Run the store on the blocking pool, which also makes the 16 real.
- **Disproof:** a count of fsyncs, or more than one store in progress at a time.

### 131. Chunk serving on async workers

- **Where:** `on_request`, `net/dataforts/blob/transfer.rs:477` (one task per
  request); `fetch_chunk`, `net/dataforts/blob/mesh.rs:3027`.
- **Why:** a closed chunk is opened, read and hashed inline. Issue 71's fix
  introduced that read, and its 64 MiB bound does not cover copies being sent. 72
  already notes the missing task limit.
- **Cost:** 1.6 ms per closed 4 MiB chunk (measured for 71). 100 clients with 8
  chunks outstanding each take 1.28 s of worker time and hold up to 3.1 GiB.
- **Fix:** read and hash on the blocking pool, behind a limit per node and per
  peer.
- **Disproof:** a server-side admission limit that was missed.

### 132. Node and Python hedges wait for every provider

- **Where:** `bindings/node/mesh_rpc.ts:2414` (`Promise.all`);
  `bindings/python/python/net/mesh_rpc.py:2341` (`join` on every thread).
- **Why:** both record the first success, then wait for the rest anyway.
- **Cost:** a 5 s primary and a 5 ms backup return after 5 s instead of about
  55 ms. In Node a fast primary is slowed as well, because the backup's 50 ms
  sleep is always awaited. The Rust version returns on the first success.
- **Fix:** return on the first success; cancel the rest.
- **Disproof:** a slow primary and a fast backup returning before the primary.

### 133. Go holds a thread per waiting call

- **Where:** `net_rpc_call`, `bindings/go/rpc-ffi/src/lib.rs:1019`; the stream
  read, `:2152`; `go/mesh_rpc.go:862`, `:902` and, for streams, `:1709`.
- **Why:** each blocks in cgo for the whole round trip, or for as long as a stream
  is idle. Go ends the process past 10,000 threads by default, and the binding
  neither changes nor guards that limit. Issue 78 covers inbound handlers only.
- **Cost:** 2,000 calls/s against a provider stalled for 5 s reaches it. So do
  10,000 idle streams.
- **Also (†):** `Tail` and the task, memory and view watchers poll in 50 ms slices,
  about one thread and 20 wakeups/s each.
- **Fix:** a limit that returns an error, with idle streams counted separately;
  then calls that complete through a queue drained by a few threads.
- **Disproof:** a flat thread count with 1,000 concurrent calls to a sleeping
  handler.

### 134. Python Redex fsync under the GIL

- **Where:** `bindings/python/src/cortex.rs:1075`, `:1104` (`RedexFile`), `:1279`
  and `:1302` (`AsyncRedexFile`); `sync`, `net/redex/disk.rs:1399`, three
  `sync_all` calls.
- **Why:** none of the four releases the GIL, and the async class runs them on the
  event loop's thread. `sweep_retention` beside them does both correctly.
- **Cost:** an append with its fsyncs was measured at 1.76 ms, so 200 syncs/s
  blocks every Python thread about 35% of the time.
- **Fix:** `py.detach`. Making the async methods awaitable changes their API.
- **Disproof:** another thread making progress during a slow `sync()`.

### 135. Idle async Python subscribers use up threads

- **Where:** `sdk-py/src/net_sdk/stream.py:236`.
- **Why:** issue 86's fix replaced `asyncio.sleep` with `asyncio.to_thread`, so an
  idle subscriber now holds a thread of the default pool for up to 100 ms at a
  time. The pool has `min(32, cpu + 4)` threads and also runs the stream's own
  polls and the application's `to_thread` calls.
- **Cost:** 64 idle subscribers on 8 cores need about 530 ms for one round, longer
  than the 100 ms backoff the fix removed.
- **Fix:** a native awaitable, as in Node, or one shared waiter per bus.
- **Disproof:** the time `asyncio.to_thread(lambda: None)` takes with 64 idle
  subscribers.

### 136. `persistStore` never sweeps

- **Where:** `writeSnapshot`, `sdk-ts/src/store-persist.ts:134`.
- **Why:** it appends the whole document every 5 s if it changed. Its docs say to
  keep `retentionMaxEvents` small, but retention runs only when something sweeps,
  and neither this file nor its docs say to.
- **Cost:** an assumed 100 KB document that changes every tick writes about
  1.7 GB a day, in memory and on disk, and appends fail after about 1.8 days.
  `restoreStore` reads all of it.
- **Fix:** call `sweepRetention()` after a snapshot. See 129 for its cost; the
  file is small here.
- **Disproof:** a sweep of this file elsewhere.

## Medium

| # | Issue and place | Difficulty | Cost | Needs |
|---|---|---|---|---|
| 137 | The default retry policy retries a `Timeout` with the same, already passed deadline (`sdk/src/mesh_rpc_resilience.rs:130`, `:274`) | Easy | Up to 3 handler starts per timeout, when the provider is already slow. That the late requests are sent and started is † | Rust retry helpers |
| 138 | Service hedging sends every primary to the lowest node id (`sdk/src/mesh_rpc_resilience.rs:500`) | Easy | 10 providers have the capacity of one. A primary that fails at once still waits out the 50 ms | Rust service hedging |
| 139 | A full 1,024-slot service queue drops acknowledged frames, with no reply, log or counter (`net/mesh_rpc.rs:6167`, `:6755`, `:7240`, `:7859`) | Easy to report, Medium to fix | A dropped request waits out its deadline, or forever by default. Protected openings are the likely cause (†) | Bursts from many callers |
| 140 | Issue 57's remainder: the 8-slot limit on large replies is checked after the handler has run (`net/mesh_rpc.rs:5438`), and answers `Backpressure`, which is retried. The caller also has a fixed 8 MiB reassembly budget per node (`net/cortex/rpc_large_response.rs:14`) | Easy to Medium | A finished handler runs again, up to 3 times | Replies over one packet |
| 141 | Unary servers have no limit on running handlers (`net/cortex/rpc.rs:2240`) | Easy to Medium | 5,000 requests/s for 30 s against a stalled dependency: 150,000 tasks | A slow handler |
| 142 | † Subscribe token chains are verified on the ingress task, repeats included (`net/mesh.rs:41904`, `net/channel/config.rs:526`) | Medium | 33 µs per link. 1,000 peers rejoining 10 channels: 0.33 s of ingress at one link, 2.6 s at eight | Channels with token roots |
| 143 | Past 1,024 (target, service) pairs, reply subscriptions can miss every time (`net/mesh_rpc.rs:10146`) | Easy | A scan of 1,024 entries and a subscribe round trip per call | A caller cycling over more pairs |
| 144 | † Pingwave volume still grows with the square of the peers (`net/mesh.rs:204`, `:215`) | Hard | Full mesh: ~20,000 datagrams/s at 1,000 peers, ~120,000 at 3,000 | Large full meshes |
| 145 | Proximity limits are fixed at 10,000 nodes and 40,000 edges (`net/mesh.rs:16886`) | Easy | Past them, new origins install no pingwave route; announced routes still work (†) | More than 10,000 nodes, or dense meshes |
| 146 | The manager's retention sweep compacts files while iterating the map (`net/redex/manager.rs:1275`) | Easy | Opens and closes in that shard wait for each compaction. `open_files()` beside it is the fix | Manager-wide sweeps |
| 147 | An open persistent channel holds six file handles (`net/redex/disk.rs:703`) | Easy to halve, Medium to close idle files | At a soft limit of 1,024, opens fail near 170 channels | Many persistent channels |
| 148 | Interval fsync also syncs idle files (`net/redex/disk.rs:1399`) | Easy | 1,000 idle files at 1 s: 3,000 syncs/s | Interval fsync policy |
| 149 | Each task or memory watcher re-runs its query over the whole store per change (`net/cortex/tasks/watch.rs:162`) | Medium | 100 watchers over 10,000 tasks: about 9 ms of CPU per change, from the 0.09 ms of 42 | Many watchers |
| 150 | The bus drain worker can wake once per event, and allocates 1,000 slots for each chunk (`src/bus.rs:3105`) | Easy | Estimate: 4–10% of a core at 20,000 events/s, under 1% before 84 | Default, moderate rates |
| 151 | Opening a persistent file reads and checks it on the Node event loop, or with the GIL held (`bindings/node/src/cortex.rs:600`, `bindings/python/src/cortex.rs:372`) | Easy in Python, Medium in Node | Estimate: 1 s per GiB | Large persistent files |
| 152 | The blind relay's TCP tunnel leaves Nagle on (`net/traversal/blind_relay.rs:1141`, `:1514`) | Easy | Up to a round trip and a delayed ACK per small frame, on each leg. `nodelay` appears nowhere in `src/` or `sdk/src/` | TCP fallback |
| 153 | A session's least round trip never expires (`wire/src/path.rs:198`) | Easy | If the path gets longer, the window grows one packet per round trip: 256 KiB to 1 MiB takes 9.6 s at 100 ms (†) | Route changes |
| 154 | A browser replica validates the whole document for every delta (`browser-ts/src/store/core.ts:379`) | Medium | Estimate: 16 ms per delta at 8,000 entities, from the host's figure | Large browser stores |
| 155 | A federated join drains its left side before its right (`net/behavior/meshdb/federated.rs:479`) | Easy | The right server gets no credit and gives up after 60 s (†), so a slow left side fails the join | MeshDB |
| 156 | The MeshDB server runs queries on async workers, with no limit on calls in flight (`net/behavior/meshdb/transport.rs:960`) | Easy to Medium | Each may hold 256 MiB of reads (†); as many large scans as workers stall the runtime | MeshDB |
| 157 | † Federated aggregates, filters and windows send every row to the caller (`net/behavior/meshdb/federated.rs:507`) | Medium | A count over 1M rows of 1 KiB passes the 256 MiB budget and is refused | MeshDB |

Notes on these:

- **138:** the order is documented as deterministic. Its effect on load is not.
- **141:** `RpcStatus::Backpressure` is documented as "per-service queue is at
  `max_in_flight` capacity", but no such setting was found. The default is an
  owner decision.
- **155–158:** MeshDB needs its feature and a call to `enable_meshdb_on_mesh`,
  which only tests make in this repository (†). Without a deployment that uses
  it, all four are Low.

## Low

| # | Issue | Difficulty | Cost |
|---|---|---|---|
| 158 | Planning a MeshDB `Discovered` reference builds every publisher's tag set (`net/behavior/fold/capability_bridge.rs:2030`) | Medium | Estimate: 50–200 ms at 10,000 publishers |
| 159 | A closed blob chunk is read and hashed again on every fetch and never kept open (`net/dataforts/blob/mesh.rs:3034`) | Easy | 1.6 against 0.9 ms for 4 MiB, 0.16 against 0.004 ms for 8 KiB (measured for 71) |
| 160 | `AsyncMeshNode.events()` still polls on a 10 ms sleep (`sdk-py/src/net_sdk/mesh.py:1221`) | Medium | Up to 10 ms of latency, 100 polls/s per idle consumer |
| 161 | The browser's leader tab broadcasts every node event, followers or not (`leaf/src/leader.rs:1704`) | Easy, then Medium | Base64 in JSON in JSON, parsed by every open tab |
| 162 | Every Cortex fold event wakes every waiter (`net/cortex/adapter.rs:1346`) | Medium | Estimate: up to 1M wakeups/s at 100 events/s and 10,000 row watchers |
| 163 | The paid-A2A waiter map is never pruned (`payments/src/flow/a2a.rs:873`) | Easy | Estimate: 100–200 bytes per purchased task |

## Effect on recorded issues

| Recorded | What this audit found |
|---|---|
| 25 | Does not cover `Discovered` origins (158) |
| 26, 96 | The candidacy claim beside the cached call still costs the whole tag set per tick (119) |
| 57 | The 8-slot refusal comes after the handler has run, and is retried (140) |
| 59 with 62 | Together they let one full queue shrink a whole session's window (120) |
| 61 | Batching helped, but the volume is still quadratic (144) |
| 71 | Introduced a synchronous read on the serving path (131, 159) |
| 73 | Credit was designed for one reader; a join has two (155) |
| 74 | Uploads got no default window (118), and a finite one gives an abandoned stream somewhere to park (117) |
| 84 | Lost the batching the old sleep gave (150) |
| 86 | Async Python now holds threads while idle (135) |
| 92 | Better than refusing, but can thrash past the cap (143) |

The December 19 audit listed route withdrawal as fine. 122 disagrees for
failures that come together.

## Checked and dismissed

Do not spend time on these without new evidence. All rows are †.

| Suspect | What was found |
|---|---|
| Pingwave forwarder queue (61), publish fan-out (89), reply drainer (57) | Bounded; one slow caller does not hold up others |
| Session projection (65) | The full rebuild runs only in debug builds |
| Reconnect storms | Redial backs off exponentially with jitter |
| Route-withdrawal ordering gate | Capped at 8,192 entries |
| Scans over calls in flight | One pass per 100 ms per node |
| First-call subscription stampede | Concurrent first calls share one subscribe |
| Lost wakeups in retry and shutdown (`tx_progress.rs`), `take_waiting` (101), arrival signals | None found |
| Redex tail fan-out under the lock | Each copy is a reference-count bump |
| Closing cached chunk files | Does not fsync |
| `find_chain_holders` | Scans the fold, but has no caller. Fix it before using it |
| Gang scheduling and `claim_island` retries | No callers outside tests, or already accepted in the gang audit |
| Scoped store, relay gate, revocation relay, token cache | Capped or indexed |
| Standby, replica and fork groups | At most 255 members |
| `SafetyEnforcer`, `ApiRegistry`, `MetadataStore`, `RuleEngine` | No production callers |
| Python `bytes` arguments copied item by item | pyo3 has a fast path |
| Payments HTTP client | Built once and reused |
| MCP delegation gate's nonce walk | Opt-in, and tool calls rarely reach its ~826 calls/s |
| Leaf sends no SACK ranges | Harmless on an ordered channel |
| 32 reorder ranges per stream | The congestion window prevents reaching them at 8 KB packets |

## Not examined

- **Network:** `swarm.rs`, `contested/`, `continuity/`, most of `subnet/` and
  `traversal/`, scheduling in `router.rs`, and `crypto.rs`, `pool.rs` and
  `route_hop.rs` in detail.
- **RPC:** loss on the reply stream shared by one caller's calls to a service,
  lock contention in `ProtectedCallRegistry`, and `sdk/src/mesh_a2a.rs`.
- **Storage:** erasure repair, content-defined chunking, `blob_tree`, overflow and
  gravity controllers, and most of the replication runtime.
- **Control plane:** the bodies of `org_routing_registry.rs` and
  `org_sensing_demand.rs`, predicate evaluation, and aggregator internals.
- **Clients:** most of `cli/`, `sdk/src/rtc_bootstrap.rs`, `sdk/src/compute.rs`,
  MeshDB in Node and Python, background-tab throttling, and memory per browser
  peer on an anchor.
- **Recent diffs not read:** the migration series, the MCP changes, range
  replication, and the leaf and browser changes.

## Suggested order

1. **Small and contained:** 115, 128, 132, 134, 136, 146, 152.
2. **Calls that hang or lose data:** 116 and 117 (with 115, which they depend on),
   then 118 once its contract is decided.
3. **Left over from this week's fixes:** 119, 120, 131, 135.
4. **Loss recovery:** extend the delay proxy with delay steps, reordering and
   per-fragment loss first. Then 123, which also eases 125, then 124.
5. **Storage lifetime:** 114, then 129 and 130. Design 127 before writing any of
   it.
6. **Large meshes:** 122 and 121, if meshes of more than a few hundred direct
   peers are planned.
