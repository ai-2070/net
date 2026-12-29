# Performance audit: failure modes, scale and the recent fixes (2026-12-23)

Written at `master` `7359e2a95`. Line numbers refer to that commit. Paths are
relative to `net/crates/net/` unless they start with `docs/`, `go/` or `web/`;
`net/` stands for `src/adapter/net/`.

[`PERF_ISSUES_RANKED_PLAN.md`](../plans/PERF_ISSUES_RANKED_PLAN.md) ranks issues
1–51 and
[`PERF_AUDIT_2026_12_19_REMAINING_SURFACES.md`](PERF_AUDIT_2026_12_19_REMAINING_SURFACES.md)
adds 52–113. This audit adds 112 more, **numbered 114–225 so the lists can be
merged**: 3 Critical, 42 High, 46 Medium and 21 Low. 114–163 come from the first
pass; 164–225 from a second pass over what the first had not read.

- **Nothing here was run or timed.** Every cost is arithmetic from constants in
  the code, or an estimate and marked so. Measure an issue before scheduling it.
- **Several are correctness problems as much as speed problems:** calls that
  never end (116, 117), an upload that loses data and reports success (118),
  consumers that silently lose events (166), a migration that can lose its daemon
  (180), and disk space that is never reclaimed (127).
- **Many come from, or are left over by, recorded fixes.** See
  [Effect on recorded issues](#effect-on-recorded-issues).

## How this was done

Eight read-only passes: the perf commits since 2026-12-19; blocking work and
locks across the crate; scaling with peers and churn; nRPC end to end; storage;
the wire, WebRTC and browser paths; bindings, SDKs, payments and MCP; and the
capability, organization, MeshDB and compute layer. Each finding had to name a
production call chain, the quantity that grows, any cap on it, and what would
disprove it.

A second round of eight passes the same day covered the first round's "Not
examined" list: the packet path and router; subnets and NAT traversal; reply
streams, A2A and compute; blob internals; the replication runtime; the
organization control plane and aggregator; the CLI, Deck, MCP and MeshDB bindings;
and the browser leaf and WebRTC anchor. Findings that two passes shared were
merged.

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
| 164 | A node cannot replicate more than about 8,190 channels, blob chunks included | Easy to report, Hard to fix | Replication with non-pinned placement |
| 165 | The point-to-point adapter stops sending for good after 128 packets per shard in reliable mode | Medium | `AdapterConfig::Net` with `light` or `full` reliability (default is none) |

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

### 164. Replicated channels stop at the tag cap

- **Where:** `announce_replica_candidate`, `net/mesh.rs:54541`;
  `check_augmented_announceable`, `:53438`; `MAX_CAPABILITY_TAGS` (8,192),
  `net/behavior/fold/tag_dictionary.rs:37`; `ensure_candidate`,
  `net/redex/replication_placement.rs:199`.
- **Why:** each replicated channel adds one tag to the node's single capability
  set. An announcement over the cap is refused whole, before the new tag is
  recorded, so the node is never a candidate for that channel and it stays
  `Idle`. The only signal is a warning.
- **Grows:** open replicated channels. Every replicated blob chunk is one, and
  chunk files are not closed while replication is on (`closes_chunk_files`,
  `net/dataforts/blob/mesh.rs:2705`). Every other tag shares the allowance.
- **Cost:** 8,192 small files reach it, or 32 GiB of full chunks, whose payloads
  are also held in memory. Each channel past the cap retries every 500 ms. At an
  assumed 1 µs per tag that is about 8 ms under `baseline_rmw`, so about 60 of
  them keep that lock busy.
- **Relation to 119:** that is the cost per tick. Fixing it leaves this limit.
- **Fix:** advertise candidacy outside the tag set, per store or per hash range.
  First, back off after `AnnounceRefused` and count the refusals.
- **Disproof:** open 8,300 replicated heap channels and see the last ones leave
  `Idle`.

### 165. Reliable mode on the point-to-point adapter

`NetAdapter` (`net/mod.rs`) is what the event bus uses for `AdapterConfig::Net`,
from the SDK's `NetBuilder::mesh`, the C and Go JSON config, Node and Python. The
event-bus guide uses it as its main example (†). `MeshNode` does not use it.

- **Where:** `on_batch`, `net/mod.rs:1545`; `process_packet`, `:1189`;
  `try_reserve`, `wire/src/reliability.rs:1853`.
- **Why:** each packet takes a retransmit slot, but the adapter never sends or
  handles an acknowledgement and has no retransmit task. Nothing frees a slot.
- **Cost:** 65,536 / 512 = 128 slots per stream, one stream per shard. After about
  1 MiB of full packets, or 128 small batches, every batch gets `Backpressure`,
  and `adapter_batch_retries` defaults to 0, so it is dropped. A lost packet is
  never resent either.
- **Fix:** acknowledgements and a retransmit tick, or refuse `light` and `full`
  until they exist.
- **Disproof:** more than 128 batches on one shard arriving with `full`. The one
  reliable-mode test sends five events (†).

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
| 166 | Point-to-point consumers silently lose events when the sender has more than one shard | Easy | `AdapterConfig::Net` |
| 167 | The point-to-point adapter's inbound queue has no limit | Easy | `AdapterConfig::Net`, a receiver that polls too slowly |
| 168 | One stuck relay tunnel stops heartbeats and scheduled sends to every peer | Easy | A peer relayed over TCP |
| 169 | A relay tunnel that dies silently is never dropped, and UDP is never tried again | Easy, then Medium | Blind relay over TCP |
| 170 | A blob fetch without a named holder waits 10 s, per chunk, on every peer that does not serve blobs | Easy | `fetch_blob_discovered` |
| 171 | A failed or cancelled `fetch_dir` keeps downloading | Easy | Directory transfer |
| 172 | `store_dir` reads each file whole into memory, and `send-dir` without `--store` keeps them all | Easy to Medium | Directory transfer, large files |
| 173 | Single-blob downloads still fetch one 4 MiB chunk at a time | Easy to Medium | Default |
| 174 | `repair_blob` holds one async worker for the whole blob | Easy | Erasure-coded blobs |
| 175 | A 1.5 s stall makes a replica elect itself | Easy to Medium | Replication |
| 176 | Channels catching up share no bandwidth limit | Medium | Replication |
| 177 | A persistent replica behind the leader's retention never recovers, and a new one cannot join | Medium to Hard | Persistent replication with retention |
| 178 | Losing a node that led K channels costs K² | Easy to Medium | Replication, thousands of channels |
| 179 | Cancelling or timing out an MCP call does not stop the tool | Easy | MCP |
| 180 | Retrying an abandoned migration to the same target can lose the daemon | Medium | Daemon migration |
| 181 | Migration checks run in the heartbeat task and can wait for a daemon's `snapshot()` | Easy | `DaemonRuntime` started |
| 182 | Each protected stream keeps a record per chunk until the call ends | Easy | Org-protected streaming |
| 183 | A follower tab that goes away leaves its streams, services and subscriptions in the leader | Medium | Browser, two or more tabs |
| 184 | An idle browser node is marked Failed after 90 s and silently loses its subscriptions | Easy | Browser |
| 185 | The WebRTC driver visits every session for each datagram it reads | Medium | WebRTC anchor, hundreds of peers |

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
  apart can pin a vanished browser in a `max_peers` slot. The driver also ignores
  the earlier sign that it has gone (210).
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
- **Since `427dd21d2` (2026-12-28):** a relay leaves out peers with a direct link to
  the origin, apart from two relays, which makes the sends linear in the peers and
  not quadratic. It already hurt at 16 nodes: a start took 220 ms and not 17. Open:
  nodes with more than 128 direct peers, and batching per peer.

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
- **Why:** on this channel SCTP does not lose a packet, only delays it. (The ends
  still can: see 208 and 209.) SCTP needs at least
  a round trip to repair a lost chunk, and everything behind it waits. With 123,
  Net's timeout expires for the window meanwhile and queues duplicates behind the
  blockage.
- **Cost (estimate):** one lost chunk of about 1.2 KB can cause up to 64 KiB of
  duplicates per stream.
- **Fix:** on the reliable channel, resend on timeout only after several seconds.
  Not resending at all would make the drops in 208 and 209 permanent.
  A session routed onward over UDP still needs them.
- **Disproof:** `retransmit_packets_sent` near zero on an RTC link with 1% loss.

### 126. 8 KB datagrams

- **Where:** `MAX_PACKET_SIZE`, `wire/src/protocol.rs:33`.
- **Why:** at a 1,500-byte MTU, a full packet is six IP fragments, and losing one
  loses all six.
- **Cost:** 1% loss becomes 5.9%, and 3% becomes 16.7%. A path that drops
  fragments loses every large packet. The 1% figures in
  `docs/internal/plans/STREAM_WINDOW_AND_CONGESTION_PLAN.md` appear to come from
  dropping whole datagrams (†), so a real link would do worse.
- **Worse on Linux** (measured 2026-12-29 in the vehicle testbed): a receiver holds
  at most 4 MiB of incomplete datagrams, each for 30 s. About 360 lost ones fill
  it, and then every datagram over the MTU to that host is dropped. At a loss of
  0.1 % and 117 MB/s, reliable streams fail.
- **Plan:** [`PATH_SIZED_PACKETS_PLAN.md`](../plans/PATH_SIZED_PACKETS_PLAN.md).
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

### 166. Point-to-point consumers lose events

- **Where:** `poll_shard`, `net/mod.rs:1617`; `num_shards: 1`,
  `net/config.rs:141`; `src/bus.rs:424`; the cursor passed back by
  `sdk/src/stream.rs:165` and `src/consumer/merge.rs`.
- **Why:** the sender numbers each shard's packets from 0. The receiver puts all
  shards in one queue, because nothing copies the bus's shard count into the
  adapter, and `poll_shard` pops an event and drops it if its id is not past the
  cursor. The id does not say which shard it came from.
- **Cost:** if a page ends at sequence 1,000 of one shard, every later event at or
  below 1,000 from any other is discarded, with no counter or log. With one shard,
  a packet reordered across a page boundary is lost the same way.
- **Fix:** ignore `from_id`, as `MeshNode::poll_shard` does with a comment giving
  this reason (`net/mesh.rs:61109`), and copy the shard count.
- **Disproof:** two sender shards at very different rates, polled through
  `EventStream`, with every event received.

### 167. Point-to-point inbound queue

- **Where:** `net/mod.rs:1306`.
- **Why:** every received event goes into a `SegQueue` with no cap, drop counter or
  flow control. Issue 62 bounded `MeshNode`'s queue, not this one.
- **Cost:** a consumer 10 MB/s behind grows by about 36 GB an hour.
- **Fix:** a cap in bytes and events, with a counter.
- **Disproof:** memory that levels off on a receiver that never polls.

### 168. A stuck relay tunnel blocks shared loops

Two passes found this independently.

- **Where:** `PeerSink::send`, `net/transport.rs:577`; the heartbeat loop,
  `net/mesh.rs:38982`; the scheduler's send loop, `net/router.rs:1183`; the control
  sender, `net/mesh.rs:1199`; `write_tunnel_frame`,
  `net/traversal/blind_relay.rs:206`.
- **Why:** a frame for a tunnelled peer waits for space in a 1,024-frame queue with
  no deadline, and the task that empties the queue writes to TCP with none either.
  The heartbeat loop sends to one peer after another, and the same tick runs the
  route sweep and the migration checks.
- **Cost:** a hub with 100 relayed peers queues about 40 heartbeat frames/s, so a
  dead tunnel fills in about 26 s plus the TCP buffer. After the 30 s session
  timeout, healthy peers see this node as silent. With few relayed peers and no
  data it takes much longer.
- **Fix:** `try_send` for tunnelled peers in shared loops, and a write deadline that
  closes the tunnel.
- **Disproof:** heartbeats that stay on time while a tunnel's far end stops
  reading.

### 169. Dead relay tunnels

- **Where:** `exchange_path`, `net/traversal/blind_relay.rs:1441`; `register`,
  `:1650`; the client's read loop, `:1550`.
- **Why:** only `Closed` removes the tunnel. A `Timeout` is returned as the answer
  and the tunnel stays, there is no TCP keepalive, and the client side has no idle
  limit. Every later exchange prefers the tunnel, so UDP is not tried again.
- **Cost:** the relay forgets the registration after 90 s, and the node cannot be
  reached through it until the operating system gives up on the connection,
  commonly about 15 minutes on Linux. Likely causes are a Wi-Fi change or a
  firewall dropping its state.
- **Even a healthy tunnel is one-way:** two unanswered UDP attempts open it, and it
  is kept for as long as it lives. At an assumed 1% independent loss each way that
  is about two moves to TCP per node per day, after which its relayed traffic
  shares one ordered stream (see 152).
- **Fix:** drop the tunnel on `Timeout`, add an idle limit, and retry UDP every few
  minutes. Moving back needs its channels bound again (†).
- **Disproof:** a silent drop of the TCP path from which a registration recovers in
  under two minutes.

### 170. Discovered blob fetches

- **Where:** `transfer_fetch_chunk_discovered`, `net/mesh.rs:55339`; the silent
  drop, `:37003`.
- **Why:** peers are tried one at a time with a 10 s limit. The comment relies on a
  prompt `NotFound`, but a peer that never called `serve_blob_transfer` drops the
  request without a reply. The holder of one chunk is not remembered for the next.
- **Cost:** one such peer ahead of the holder adds 256 × 10 s, about 43 minutes, to
  a 1 GiB blob. The 10 s covers the whole chunk, so a holder slower than about
  420 KB/s never delivers a full one.
- **Fix:** answer `NotFound` with no engine installed; remember the last good
  holder; skip peers that timed out; probe several at once.
- **Disproof:** three nodes, one without the service, and a discovered fetch of an
  absent hash that returns quickly.

### 171. `fetch_dir` does not stop

- **Where:** `net/dataforts/dir.rs:779`.
- **Why:** one spawned task per file, held as plain `JoinHandle`s. Returning on the
  first error, or dropping the future, detaches the rest.
- **Cost:** a bad entry early in a 100,000-file, 10 GB tree still downloads most of
  it, since one-chunk files are fetched before the write fails. Retries stack. A
  dropped future also leaves its temporary directory, and the cleanup after an
  error races the writers. Only long-lived processes are affected.
- **Fix:** a `JoinSet`, awaited before the directory is removed, and a drop guard
  for the directory.
- **Disproof:** no requests at the holder after `fetch_dir` returns an error.

### 172. `store_dir` holds whole files

- **Where:** `read_and_hash`, `net/dataforts/dir.rs:313`, called at `:434`;
  `cli/src/commands/transfer.rs:512`.
- **Why:** each file is read with `std::fs::read`, while the 8 MiB budget charges a
  file at most one chunk. `send-dir` without `--store` puts every file into an
  in-memory store only to print the reference; its comment says "bytes not
  retained".
- **Cost:** two 20 GB files need about 40 GB. A 20 GiB directory without `--store`
  needs about 20 GiB.
- **Fix:** stream files over one chunk, as `send-blob` does (†), check the size
  first, and hash without storing when there is no `--store`.
- **Disproof:** peak memory near one chunk while storing an 8 GB file.

### 173. Single-blob downloads are serial

Two passes found this independently.

- **Where:** `sdk/src/transport.rs:267` and `:373`;
  `bindings/node/src/transport.rs:221`, `:245`;
  `bindings/python/src/transport.rs:219`, `:278`; `src/ffi/transport.rs:198` (†).
- **Why:** each chunk is awaited before the next is asked for, and each opens a new
  stream whose window starts at 64 KiB. `fetch_dir` was changed to eight chunks at
  a time; these were not.
- **Cost:** at 100 ms, about 5 to 7 MB/s whatever the link: 150 to 205 s for 1 GiB,
  against roughly 26 s with eight in flight.
- **Also:** the Node and Python versions reserve the manifest's unverified
  `total_size` before fetching anything. The SDK caps that.
- **Fix:** one shared helper with `buffered(8)`, a byte budget and the retry that
  `fetch_dir` has.
- **Disproof:** `recv-blob` of a large file matching `recv-dir` of a directory that
  holds only that file, at 100 ms.

### 174. Repair does not yield

- **Where:** `repair_stripe`, `net/dataforts/blob/mesh.rs:3244`; `fetch_chunk`,
  `:3027`; `reconstruct_data`, `:2557` and `:3371`.
- **Why:** `fetch_chunk` has no await point, and repair awaits little else, hashes
  every chunk a second time and rebuilds inline. Issue 11 moved only the encode to
  the blocking pool.
- **Cost:** about 32 ms per healthy 10+4 stripe, so about 82 s without a yield for a
  healthy 100 GiB blob. Through Node and async Python that is a shared worker. A
  read of one lost chunk reads and rebuilds its whole stripe, every time.
- **Fix:** one `spawn_blocking` per stripe, without the second hash. For reads, the
  offload in 131.
- **Disproof:** a 10 ms ticker that keeps time on a one-worker runtime during a
  repair.

### 175. False elections after a stall

- **Where:** the `biased` select, `net/redex/replication_runtime.rs:1092`; the
  silence check, `net/redex/replication_step.rs:231`; self at zero round trip,
  `net/redex/replication_election.rs:123`; the fsync awaited before heartbeats go
  out, `net/redex/replication_runtime.rs:1428`.
- **Why:** after a stall the overdue tick runs before the heartbeats already waiting
  in the inbox. It sees an old `last_seen` and elects, and a node nearly always
  elects itself. On equal tails the lower node id then keeps leadership, so a
  stalled replica can take it from a healthy leader.
- **Trigger:** three missed 500 ms heartbeats: a paused process, or enough disk
  channels synced in one tick. About 850 if the disk serializes 1.76 ms each.
- **What may follow (†):** `append` does not check the role. If the old leader's
  application writes before it notices, its log diverges and it is quarantined
  until an operator acts.
- **Fix:** drain waiting heartbeats before judging silence, and send heartbeats
  before the fsync. What a demoted writer should do is a separate decision.
- **Disproof:** a 2 s `sync()` on a replica with the lower id that changes no leader.

### 176. No shared catch-up limit

- **Where:** `net/redex/manager.rs:876`; `RANGE_WINDOW_BYTES`,
  `net/redex/replication_range.rs:42`.
- **Why:** each channel has its own budget, taken from an assumed 1 Gbit/s link.
  Nothing limits a node or a peer.
- **Cost:** 1,000 channels behind can ask for 250 MiB within about a second, into a
  4 MiB receive buffer. The excess is lost, on the socket that also carries
  heartbeats and nRPC, so it can set off 175.
- **Fix:** one budget per node or per peer, and a limit on pulls at once.
- **Disproof:** 1,000 channels of 1 MiB and one joining replica, with no socket
  drops.

### 177. Persistent replicas and trimmed logs

- **Where:** `skip_to`, `net/redex/file.rs:1776`, which refuses persistent files;
  its callers, `net/redex/replication_runtime.rs:2244` and `:2469`.
- **Partly known:** REPL-10 in `BUG_AUDIT_2026_11_14.md` records the refusal as a v1
  limit.
- **What that does not say:** a new, empty replica needs the same skip, so once a
  persistent channel has been trimmed no replacement can join. The "heartbeat-cycle
  recovery" named in the comments repeats the same request and gets the same
  refusal every tick, with no backoff (†).
- **Fix:** a durable starting sequence for an empty file, then a durable reset for
  one with data. First, back off and report the replica as stuck.
- **Disproof:** trim a persistent leader, add an empty persistent replica, and see
  it catch up.

### 178. Losing a leader of many channels

- **Where:** `net/redex/replication_coordinator.rs:595`; `announce_chain_held`,
  `net/mesh.rs:54581`.
- **Why:** each survivor that becomes leader of a channel announces its chain, which
  copies, checks and signs the node's whole capability set under two node-wide
  locks. The rate limit saves only the broadcast. Every channel of one `Redex`
  rewrites the same tag (†).
- **Cost:** at an assumed 1 µs per tag, about 7 s for 2,560 channels and 64 s for
  8,000. A channel waiting its turn sends no heartbeats.
- **Relation to 119:** the same shape on another path.
- **Fix:** skip the announcement when the tag is already held, or merge the pending
  ones.
- **Disproof:** the failover time of 2,560 channels.

### 179. Cancelled MCP calls keep running

- **Where:** `adapters/mcp/src/wrap/invoke.rs:440`;
  `adapters/mcp/src/wrap/stdio.rs:312` and `PendingSlot::drop`; `net/cortex/rpc.rs:2243`.
- **Why:** the provider awaits the tool with no time limit and never looks at the
  call's cancellation. Nothing sends `notifications/cancelled` to the wrapped
  server. Issue 77's fix sends the mesh cancel; it has no effect on the tool.
- **Cost:** one hung call a minute leaves 1,440 tasks a day, until the wrapped server
  exits. Where retries are allowed (`--no-credentials --force`), a tool that takes
  150 s is started four times and fails after about 480 s.
- **Fix:** select on the cancellation, forward it to the server, set a maximum
  duration, and do not retry a full timeout.
- **Disproof:** cancel a call to a tool that sleeps for an hour and see
  `handler_in_flight` return to 0.

### 180. Retried migrations

- **Where:** `net/subprotocol/migration_handler.rs:1640`; `abandon_orphans`, which
  only the source has, `net/compute/migration_source.rs:311`; `_restored_seq`
  ignored, `net/compute/orchestrator.rs:1840`; the source's unregister,
  `net/compute/migration_source.rs:385`.
- **Why:** if an attempt ends without its abort reaching the target, the restored
  copy stays there. A retry finds `is_migrating` true, skips the restore and reports
  success for the new snapshot. The cutover goes ahead and the source gives up its
  daemon. The final events start past what the old copy has, so activation is
  deferred with nothing to complete it.
- **Cost:** the daemon runs nowhere, and state since the first snapshot is lost. It
  takes at least one event between the attempts. The old copy also has no age limit.
- **Fix:** age out orphans on the target; restore again when the snapshot differs;
  refuse a cutover when the target is behind the snapshot.
- **Disproof:** a test that drops the abort, processes one event, retries, and finds
  the daemon live on the target. The sequence was traced, not reproduced.

### 181. Migration checks in the heartbeat task

- **Where:** `net/mesh.rs:38997`; `start_migration`,
  `net/compute/orchestrator.rs:1577`; `check_progress`, `:2067`; `on_cutover`,
  `net/compute/migration_source.rs:262`.
- **Why:** the check walks a map while `start_migration` holds an entry of it across
  the daemon's `snapshot()`, encoding, chunking and signing. `abandon_orphans` can
  wait for `on_cutover` in the same way.
- **Cost:** all heartbeats and route sweeps stop for as long as that user code runs.
  Past 30 s, peers call this node failed. A worker is blocked as well.
- **Fix:** run the check in its own task, and claim the origin with a marker rather
  than by holding the entry.
- **Disproof:** heartbeats on time while a daemon's `snapshot()` sleeps 5 s.

### 182. Records per chunk on protected streams

- **Where:** `commit_with`, `net/cortex/rpc.rs:5953`; cleared only at retirement,
  `:5751`.
- **Why:** each item pushes its permit onto the call's `queued` list. Consuming the
  item empties the permit and leaves the entry.
- **Cost:** at an estimated 120 bytes, 10,000 chunks/s for the default 300 s lifetime
  is about 360 MB, and for the 3,600 s maximum about 4.3 GB. Growing and clearing the
  list happens under a node-wide lock. A remote caller can drive it with small
  chunks.
- **Fix:** drop consumed entries from the front on each push.
- **Disproof:** `queued_items()` staying near the real queue depth on a long stream.

### 183. Departed follower tabs

- **Where:** the `Detach` arm, `leaf/src/leader.rs:1761`; `NodeBackend`,
  `leaf/src/leader_session.rs:2031`; `close()`, `:940`; `adopt`,
  `leaf/src/stream_ownership.rs:347`.
- **Why:** `Detach` releases channel subscriptions only. Streams and served org
  methods stay until leadership changes. No page handler sends `Detach`, so closing
  or reloading a tab does not even release subscriptions.
- **Effect:** `joinStore` uses a fixed stream label per store
  (`browser-ts/src/store/join.ts:227`), so a follower that reloads and joins the same
  store is refused as a duplicate. A service it served answers `AlreadyServed`, and
  callers of the dead registration wait out their deadlines (†).
- **Fix:** release everything a follower owns on `Detach`, send it on `pagehide`, and
  have each follower hold a Web Lock so the leader notices a crash.
- **Disproof:** open a store in a follower tab, reload the tab, and join again with
  no change of leader. Not run in a browser.

### 184. Idle browser nodes

- **Where:** `tick`, `leaf/src/node.rs:1765`; the anchor's detector,
  `net/failure.rs:121`; roster removal, `net/mesh.rs:17451`; `on_recovery`, `:17600`.
- **Why:** the leaf sends no heartbeat, in the foreground or not. After 3 × 30 s of
  silence the anchor marks it Failed and removes it from every channel. Recovery
  restores routes and capabilities but not subscriptions, and the page is not told.
- **Partly known:** the docs record that quiet nodes expire and blame background
  tabs (†). The lost subscriptions are not recorded. Each expiry also sets off 122.
- **Who is safe:** pages that send something every 90 s, as `joinStore` and the lobby
  do (†). A reliable publish draws an acknowledgement, so a busy channel hides it.
- **Fix:** send `build_heartbeat` every 20 s, and raise an event when the anchor
  drops the session.
- **Disproof:** subscribe, stay silent for two minutes, then receive a publish.

### 185. The WebRTC driver's turn

- **Where:** `net/rtc/driver.rs:1543` to `:1674`; `DEFAULT_ANCHOR_MAX_PEERS` (1,024),
  `cli/src/commands/anchor.rs:1177`.
- **Why:** each turn makes several passes over all sessions (pump, buffer readings,
  timeouts, reaping, the next deadline), then reads one datagram. One task serves
  every browser. Issue 31's record says the scan is unchanged.
- **Cost, at a guessed 0.35 µs per session and turn:**

| Sessions | Per turn | Datagrams/s, whole anchor |
|---|---|---|
| 256 | 0.09 ms | ~11,000 |
| 1,024 | 0.36 ms | ~2,800 |
| 10,000 | 3.5 ms | ~285 |

  At 20 datagrams/s per player that is about 380 players.
- **Fix:** a set of sessions with output, a heap of deadlines, and many datagrams per
  turn.
- **Disproof:** a turn under 50 µs at 1,000 sessions.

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
| 186 | Stopping an aggregator waits for the next timer tick, one replica at a time, and a scale-down holds the group's lock meanwhile (`net/behavior/aggregator/daemon.rs:319`, `net/behavior/lifecycle/monitor.rs:241`) | Easy | 3 replicas at 1 s: up to 7 s, against the client's 3 s deadline (†). At the 30 s library default, minutes | Aggregator |
| 187 | The scheduler scans all streams per packet and deletes momentarily empty queues every 1,024 calls, then rebuilds them with 1,024 slots each (`net/router.rs:467`, `:499`, `:538`) | Medium | Estimate: 100–200 MB/s in total at 1,000 chunk streams; minor below 100 | Blob serving to many clients |
| 188 | Packet builders of 8 KiB collect per session and per worker thread (`wire/src/pool.rs:926`) | Easy | Heartbeats alone: 125 MiB at 1,000 peers and 16 workers, 1.2 GiB at 10,000 | Many peers |
| 189 | A revocation floor drops every admitted context of its authority, and unaffected members are not told to present again (`net/subnet/auth.rs:1225`, `net/mesh.rs:24859`, `cli/src/commands/lifecycle.rs:1023`) | Medium | Up to about 16 h without admission, until renewal or a new session (†) | Subnets with revocation |
| 190 | The blind relay allows 16 binds and 4 splices per 10 s per registration (`net/traversal/blind_relay.rs:488`) | Easy | 1,000 joiners of one hub need at least 625 s to return | Relay |
| 191 | Port mapping stops for good after one failed probe or install, or repeated failed renewals (`net/traversal/portmap/mod.rs:596`, `:688`) | Easy | No direct address until restart. A single lost NAT-PMP datagram counts (†) | Port mapping |
| 192 | `publish_blob_ref` makes one chunk whatever the size, and fetches refuse more than 16 MiB (`net/dataforts/blob/dispatch.rs:263`, `net/dataforts/blob/transfer.rs:163`) | Easy | Such a blob can be read locally but not by a peer | Go and C `Publish` (†), SDK |
| 193 | Repair does not restore lost parity and counts the stripe healthy (`net/dataforts/blob/mesh.rs:3316`) | Easy | A 10+4 stripe with no parity left passes every repair; the next loss is permanent | Erasure-coded blobs |
| 194 | The greedy cache is in memory with a 10 GiB default cap (`net/dataforts/greedy/config.rs:23`, `net/dataforts/greedy/runtime.rs:951`) | Easy | Its comment sizes it for a small disk. Fills in about 6 minutes at the default budget (†) | Greedy cache |
| 195 | † Small files in `fetch_dir` are limited to 16 round trips at a time (`net/dataforts/dir.rs:47`) | Easy, then Medium | 50,000 files at 100 ms: 310 s whatever the bandwidth | Directory transfer, long links |
| 196 | Replica catch-up is one 256 KiB window per round trip (`net/redex/replication_range.rs:42`) | Medium | 26 MB/s at 10 ms, 2.6 MB/s at 100 ms per channel. Fix 176 first | Replication, long links |
| 197 | † Ordinary idle replicated channels still send each heartbeat separately; 96 covered blob chunks only (`net/redex/replication_step.rs:205`) | Medium | 10,000 channels at factor 3: 40,000 packets/s each way | Many replicated channels |
| 198 | Each arriving range packet scans the proximity graph to find one node (`net/redex/replication_runtime.rs:2689`, `net/behavior/proximity.rs:1115`) | Easy | Estimate: 8% of a core at 1,000 nodes, 77% at 10,000, at full rate | Replication in large meshes |
| 199 | A replica that restarts quickly on a quiet channel gets no heartbeat for up to 10 s and elects itself (`peers_settled`, `net/redex/replication_runtime.rs:835`) | Easy | † About 85% of such restarts; two leaders until the next quiet heartbeat, then 175's risk | `quiet_when_idle`, always on for chunks |
| 200 | An MCP provider that does not answer is asked four times, 5 s each, by every search (`adapters/mcp/src/serve/mesh_gateway.rs:745`, `:381`) | Easy | About 20 s per search until it leaves the index | MCP search |
| 201 | MCP failover checks equivalent providers one after another (`adapters/mcp/src/serve/mesh_gateway.rs:519`) | Easy | Up to 20 s per dead candidate, even when the first is healthy | `--trust-equivalent-providers` |
| 202 | A migration's `wait()` returns success at `Complete`, before the target is live (`sdk/src/compute.rs:2436`) | Easy | The caller misses a later `OutcomeUnknown`, so 180 is silent. `cancel()` is not refused after cutover either | Daemon migration |
| 203 | After cutover the whole event log has 60 s to transfer and replay, nothing counts as progress, and it is queued again every 2 s (`net/compute/orchestrator.rs:2048`, `net/subprotocol/migration_handler.rs:864`) | Medium | † A 64 MiB log fails below about 1.1 MiB/s, and 1M events above 60 µs each. The daemon is down meanwhile | Migrating busy daemons |
| 204 | All replies from a service to one caller share one ordered stream (`net/mesh_rpc.rs:5290`) | Medium to Hard | Estimate: at 1,000 replies/s, 1% loss and 50 ms, stalled about 40% of the time (†) | Concurrent calls on lossy links |
| 205 | A reply over one packet gives up after 1 s without window, and its error has 50 ms on the same full stream (`net/mesh.rs:52216`, `net/mesh_rpc.rs:5426`) | Easy | The handler's work is discarded, and the caller waits out its deadline. One-packet replies wait 30 s (†) | Large replies |
| 206 | A caller's unread protected streams use up its 64 MiB, and then the node's 512 MiB (`net/cortex/rpc.rs:4166`); each release wakes every parked sender (`:4491`) | Medium | † 8 unread streams stall the caller's others; 8 such callers stall the node's | Org-protected streaming |
| 207 | A daemon runtime holds one lock while it leaves channels one at a time over the network (`sdk/src/compute.rs:2085`) | Medium | 1,000 channels at 50 ms: every subscribe waits 50 s; up to 5 s per channel on a silent publisher (†) | Daemons with many subscriptions |
| 208 | The leaf refuses a packet when 96 KiB is buffered, before its own queue, and the caller only logs it (`leaf/src/rtc.rs:962`, `leaf/src/wasm.rs:1424`) | Easy to Medium | A reliable packet waits for its retransmit timer, 300 ms and up; the stream fails after 7 retries (†) | Browser uploads on slow links |
| 209 | One 1,024-packet inbound queue serves every WebRTC peer and drops when full, after SCTP has delivered (`net/rtc/driver.rs:2088`) | Easy | One packet per peer on a full anchor. Net has to resend it, which corrects 125 | WebRTC anchor |
| 210 | The driver ignores ICE `Disconnected`, so a vanished browser is noticed only by the 90 s sweep (`net/rtc/driver.rs:2107`) | Easy | About 11 silent departures/s fill 1,024 slots; with 115, any rate does eventually | WebRTC anchor |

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
| 211 | † The blind relay forwards all UDP on one task, with no share per registration (`net/traversal/blind_relay.rs:1048`) | Medium | One core at most; one heavy device can crowd out the rest |
| 212 | Subnet floors are signature-checked before their revision is compared (`net/subnet/auth.rs:1189`); extends 94 | Easy | Estimate: 2 ms of ingress per 8 KB packet of repeats |
| 213 | † Packets are encrypted before they wait in the scheduler, so a long queue can fall out of the receiver's 1,024-packet replay window (`net/mesh.rs:58315`) | Medium | Resent as if lost, with no counter. Unlikely at current windows |
| 214 | † Scheduled packets to a WebRTC peer are dropped after one immediate retry when its queue is full (`net/router.rs:753`) | Medium | Lost and resent once the window passes the 256 KiB queue |
| 215 | The blob sweep pins an erasure-coded stripe once fewer than `k` chunks remain (`net/dataforts/blob/stripe_index.rs:191`) | Medium | A dead 10+4 stripe keeps nine chunks for good. No effect until 127 is fixed; fix them together |
| 216 | A chain read once announces its cooling heat at every halving, for about a day (`net/dataforts/gravity/policy.rs:244`) | Easy | † About 52 announcements, some 47 of them "0.00" |
| 217 | Each replicated channel reserves a 256-entry map for one or two entries (`net/redex/replication_runtime.rs:578`) | Easy | Estimate: 80 MB at 10,000 channels |
| 218 | MeshDB queries in the bindings scan on shared workers and hold the lock `append` takes on the Node event loop (`bindings/node/src/meshdb.rs:1222`), or with the GIL held in Python (†) | Easy | Estimate: 0.5–2.5 s for 256 MiB. These bindings query only a store the application fills |
| 219 | With 64 MCP calls in flight the shim stops reading, cancels included (`adapters/mcp/src/serve/shim.rs:217`) | Easy | A cancel waits for a call to end |
| 220 | The Deck's LOGS tab copies and formats all 5,000 records per frame (`deck/src/app.rs:3795`, `deck/src/tabs/logs.rs:263`) | Easy | Estimate: 11 MB/s copied while the tab is open |
| 221 | A migration started at its source encodes, seals and signs the snapshot on the caller's async worker (`sdk/src/compute.rs:1515`); 66 covered the remote path | Easy to Medium | † About six copies: 384 MiB for a 64 MiB snapshot |
| 222 | The event log of a migrated daemon is freed only by a later migration (`net/compute/migration_source.rs:368`) | Easy | Up to 64 MiB per departed daemon |
| 223 | † Every sender blocked on a stream wakes on each window update (`net/tx_progress.rs:62`) | Medium | Estimate: under one core with 64 blocked calls |
| 224 | Follower tabs poll for org calls and stream items every 50 ms (`leaf/src/leader_session.rs:3557`) | Medium | Up to 50 ms per item; 1 s with the leader hidden |
| 225 | The browser's connect deadline counts 50 ms per loop, not time (`leaf/src/wasm.rs:4852`) | Easy | 10 s becomes about 200 s in a throttled tab |

## Fixed since

By commit subject on the branch `LZL0/failure-mode-fixes` (2026-12-23). None was timed
before or after.

| # | Commit | What is left |
|---|---|---|
| 114 | fix(cortex): checkpoint persistent stores and trim their logs | A replicated store, or one with an event that cannot be decoded, keeps its whole log. The ids of deleted rows are kept for good. In-memory stores are not trimmed |
| 115 | fix(mesh): evict a departed peer by what it sent, not by what we send it | Announcements are still sent to failed peers until they are evicted |
| 128 | perf(redex): reserve no memory for a file until something is appended |  |
| 132 | perf(bindings): return a hedged call's first answer in Node and Python | The losing calls run to their end; they are not cancelled |
| 134 | perf(python): release the GIL while a Redex file syncs or closes | The async class still syncs on the event loop's thread |
| 136 | fix(sdk-ts): sweep the file persistStore writes to |  |
| 146 | perf(redex): do not hold the file map while retention rewrites files |  |
| 152 | perf(relay): send small frames over the relay's TCP streams at once |  |
| 164 | fix(replication): back off and count refused candidacies | **The limit itself.** A node still replicates no more channels than its tags allow. Advertising candidacy outside the tag set changes what goes over the wire; proposed in [`REPLICA_CANDIDACY_ENTRIES_PLAN.md`](../plans/REPLICA_CANDIDACY_ENTRIES_PLAN.md) |
| 165 | fix(net): acknowledge and retransmit on the point-to-point adapter | Both ends need it. `Light` and `Full` do the same. A batch cut short by a timeout has been sent in part |
| 166 | fix(net): do not drop queued events by another shard's cursor | The shard count is not copied, so all shards still share one queue |
| 168 | fix(relay): one stuck tunnel no longer stops sends to every peer |  |
| 170 | perf(blob): answer a blob request on a node that serves none | Peers are still asked one at a time; one that predates the fix still costs 10 s until a holder is known |
| 171 | fix(blob): stop a directory fetch when it fails or is dropped | A file write already on the blocking pool finishes before it stops |
| 179 | fix(mcp): stop the tool when a call to it is cancelled | No limit on how long a tool may run, and the retry policy is unchanged |
| 180 | fix(compute): restore again when a migration is retried | Against a target of an older version, the orchestrator notices only if the daemon has sent something between the attempts |
| 181 | fix(compute): check on migrations outside the heartbeat task |  |
| 182 | perf(rpc): do not keep a record of every chunk a protected stream carried |  |
| 184 | fix(leaf): send heartbeats, so an idle page keeps its subscriptions | The page is still not told when its anchor drops it |
| 186 | perf(aggregator): stop without waiting for the next tick | Replicas are still stopped one after another |
| 198 | perf(replication): look a peer's round trip up instead of scanning for it |  |
| 210 | perf(rtc): free a vanished browser's slot when ICE loses it |  |

### Second round

On the branch `LZL0/fixes-2` (2026-12-25). Nothing was timed here either. An issue that is also in
the table above had something left over from the first round.

| # | Commit | What is left |
|---|---|---|
| 115 | perf(mesh): do not send announcements to a peer that is down | A recovered peer gets other origins' announcements only when they are next renewed |
| 116, 117 | fix(nrpc): end streaming calls whose other side is gone | A provider keeps a vanished caller's public stream for three session timeouts, 90 s by default |
| 119 | perf(replication): check a replica candidacy without copying the capability set |  |
| 120 | fix(mesh): stop a sender by its window when the application queue fills | A sender with no credit window can still meet the refusal at the hard limit |
| 121 | perf(mesh): drop a repeated announcement before decoding it, and forward it once | Not batched per peer. Since then, peers with a direct link to the origin are left out (`427dd21d2`), up to 128 links |
| 122 | perf(mesh): tell each live peer once about peers that fail together | A node passing on withdrawals it received still sends one per destination |
| 123 | fix(wire): keep a margin on the retransmit timeout of a steady path |  |
| 124 | fix(wire): do not cut the window for a packet that was only overtaken | The resend still goes at once, so an overtaken packet costs one duplicate |
| 125 | perf(rtc): do not resend what a browser's reliable channel only delayed | A silent peer's stream gives up after 24 s |
| 130 | perf(blob): store chunks that go to disk off the async workers | Every fsync stays; skipping the first manifest's needs a durability review |
| 131 | perf(blob): limit how many chunks a node serves at once | 512 per node, 128 per peer |
| 132 | perf(bindings): cancel the hedged calls that lost in Node and Python | Not when the caller passes its own cancel token |
| 133 | fix(go): fail a call before the process runs out of threads | Each wait still holds a thread. Blob transfers, `WaitForSeq`, mesh sends and Deck/MeshOS waits are not counted |
| 135 | perf(python): idle async subscribers hold no threads | Polls still use the thread pool |
| 137 | fix(sdk): do not retry a call whose deadline has passed |  |
| 138 | fix(sdk): fire the backup at once when a hedged call's primary fails | Primaries still go to the lowest node id, as documented |
| 139 | fix(nrpc): answer a request that meets a full service queue | A dropped frame of a running call still leaves a gap |
| 140, 205 | fix(nrpc): deliver a large reply late rather than run its handler again | The caller's reassembly budget is unchanged. Node and Python follow in fix(bindings): do not run a handler again when only its reply was lost |
| 142 | perf(channel): do not verify the signatures of a token chain again | The first check of a chain still runs on the ingress task |
| 143 | fix(nrpc): remember 16,384 reply subscriptions, not 1,024 | Cycling over more still misses |
| 145 | feat(mesh): make the proximity graph's limits configurable | Not in the Node, Python and Go bindings |
| 147 | perf(redex): open each file of a persistent channel once | Three handles, not six. Idle files are not closed |
| 148 | perf(redex): do not fsync idle files on a timer |  |
| 149 | perf(cortex): run a watcher's query only for changes that can alter it | A watcher that shows the changed row runs the whole query |
| 150 | perf(bus): do not allocate a full batch for every few events | The worker still wakes once per event |
| 151 | perf(python): release the GIL while a Redex file opens | Node's open is synchronous |
| 153 | fix(wire): forget the shortest round trip of a path after a while | A queue that never empties comes to count as part of the path |
| 154 | perf(store): validate only the changed entities of a replica's delta | Only for collections listed in `entities` |
| 155 | fix(meshdb): read both sides of a federated join at once |  |
| 156 | perf(meshdb): run scans off the async workers, a few at a time | Calls in flight are not limited |
| 157 | perf(meshdb): compute an aggregate on the node that holds the chain | Only over a single read. Filters and windows need a wire change |
| 158 | perf(meshdb): look only at chain holders to discover a chain |  |
| 159 | perf(blob): keep a chunk open that is read again |  |
| 160 | perf(python): AsyncMeshNode.events() wakes when an event arrives |  |
| 161 | perf(leaf): broadcast node events only while another tab follows | With a follower, every tab still gets every event |
| 162 | perf(cortex): wake only the waiters an event concerns | Filtered watches still wake for every event |
| 163 | fix(payments): forget a paid task's waiter once nobody waits on it |  |
| 166 | fix(net): give each shard of a receiving bus its own queue, and always poll them |  |
| 167 | fix(net): bound what the point-to-point adapter holds for a reader that does not poll | A reader that stops for longer than the sender resends loses the connection |
| 169 | fix(relay): replace a tunnel that died silently, and try UDP again | A node that opened its own channel through the tunnel stays on TCP |
| 170 | perf(blob): ask several peers at once who holds a chunk | Until a holder is known, up to four may send the same chunk |
| 172 | perf(blob): do not hold whole files in memory to store or hash a directory |  |
| 173 | perf(blob): fetch a blob several chunks at a time from every binding |  |
| 174 | perf(blob): read, check and rebuild chunks off the async workers | A degraded read still rebuilds its stripe every time |
| 175 | fix(replication): a stalled replica no longer elects itself over a live leader | What a demoted writer should do is undecided |
| 176 | perf(replication): channels that catch up together share the link | A leader sends each peer at most 1 Gbit/s, which cannot be configured |
| 177 | fix(replication): report a persistent replica that retention has left behind; fix(replication): a persistent replica can join a trimmed channel; feat(replication): reset a persistent replica that retention has left behind | One that holds events is reset only if its channel says so (`on_behind_retention`) ([plan](../plans/REPLICA_DURABLE_START_PLAN.md)), and a typed store on it only together with its leader's state ([plan](../plans/TYPED_STORE_SNAPSHOT_TRANSFER_PLAN.md)) |
| 178 | perf(replication): one announcement for many channels that change leader |  |
| 183 | fix(leaf): release what a closed or crashed follower tab held |  |
| 184 | fix(leaf): tell the page when its anchor is gone |  |
| 185 | perf(rtc): let a turn of the driver visit only the sessions with work |  |
| 186 | perf(aggregator): stop a group's replicas at the same time |  |
| 187 | perf(mesh): do not pass over idle streams for each packet sent |  |
| 188 | perf(wire): bound the packet builders that a thread keeps | About one builder per session remains |
| 192 | fix(blob): publish a blob over 16 MiB in chunks a peer can fetch | C and Go cannot fetch a chunked blob whole |
| 193 | fix(blob): restore lost parity when repairing a blob |  |
| 195 | perf(blob): fetch more small files of a directory at once | Only when the caller names no concurrency |
| 196 | perf(replication): catch up by several windows a round trip | At most three windows a pull |
| 197 | perf(replication): send the heartbeats of many channels in one packet |  |
| 199 | fix(replication): a replica that restarts on a quiet channel finds its leader |  |
| 200 | fix(mcp): a provider that does not answer costs a search 5 s, not 20 s | 5 s per search until it leaves the index |
| 201 | perf(mcp): ask equivalent providers at the same time when failing over | 5 s per eight silent candidates |
| 202 | fix(compute): wait for a migrated daemon to be live on its target |  |
| 203 | fix(compute): give a long event log the time it needs to move |  |
| 206 | perf(org): wake only the senders that a released budget has room for | The budgets are unchanged |
| 207 | perf(compute): one lock per channel for daemon subscriptions |  |
| 208 | fix(leaf): queue a burst past the channel's buffer instead of refusing it |  |
| 209 | fix(rtc): hold what a browser sent while the node's input is full |  |
| 213 | feat(mesh): count packets dropped because too many overtook them | **Counted, not prevented** |
| 214 | fix(rtc): do not drop scheduled reliable packets when a peer's queue is full | Dropped past four times the peer's reservation |
| 216 | perf(gravity): stop announcing heat that reads 0.00 |  |
| 217 | perf(replication): reserve no request table for an idle channel |  |
| 218 | perf(meshdb): binding queries no longer hold up appends or workers |  |
| 219 | fix(mcp): read a cancel while 64 calls are running | Not past 1,024 more waiting calls |
| 220 | perf(deck): copy only the lines the LOGS tab shows | Other pages still copy the whole log per frame |
| 221 | perf(compute): start a migration off the async workers | Encoding each chunk to send is still on one |
| 222 | fix(compute): free a migrated daemon's event log in time | Freed after 10 minutes |
| 223 | perf(mesh): wake one blocked sender per window update, not all |  |
| 224 | perf(leaf): wake a follower's held calls when there is something to read | The leader tab's own calls still poll |
| 225 | fix(leaf): count connect deadlines by the clock, not by timer ticks |  |

### Still open

| # | Why |
|---|---|
| 118, 141, 190, 194 | A default, a limit or a contract that the owner has to set |
| 129 | Every sweep is an explicit call, and the docs promise that the caps apply at once. Slack would change that |
| 189 | Fixed, then reverted: `SUBNET_AUTH_PLAN.md` asks for a fresh challenge after a floor, and the fix kept unaffected peers admitted without one |
| 191, 212 | See below |
| 211 | A share per registration is an abuse limit for the owner to set. Measure a busy relay first |
| 126, 127 with 215, 144, 204 | Need a design |

Not taken with the small ones:

- **191** follows a recorded decision: `PortMapperTask::run` does not retry a failed probe
  ("plan decision 3: best-effort side quest"). Changing it is an owner decision.
- **212** moves a signature check on a security path to save little.

## Effect on recorded issues

| Recorded | What this audit found |
|---|---|
| 25 | Does not cover `Discovered` origins (158) |
| 26, 96 | The candidacy claim beside the cached call still costs the whole tag set per tick (119). Ordinary idle channels were not covered (197), and quiet ones can elect twice (199) |
| 57 | The 8-slot refusal comes after the handler has run, and is retried (140). Each fragment has a fixed 1 s limit (205) |
| 59 with 62 | Together they let one full queue shrink a whole session's window (120) |
| 61 | Batching helped, but the volume is still quadratic (144) |
| 71 | Introduced a synchronous read on the serving path (131, 159) |
| 73 | Credit was designed for one reader; a join has two (155) |
| 74 | Uploads got no default window (118), and a finite one gives an abandoned stream somewhere to park (117) |
| 84 | Lost the batching the old sleep gave (150) |
| 86 | Async Python now holds threads while idle (135) |
| 92 | Better than refusing, but can thrash past the cap (143) |
| 11 | Moved the encode to the blocking pool, not the rebuild (174) |
| 31 | The scan it left alone caps a full anchor (185) |
| 33 | Builders still collect per thread (188) |
| 62 | The point-to-point adapter's queue was not covered (167) |
| 66 | Covered remote sources only (221) |
| 77 | The cancel is sent but does not stop the tool (179), and is not read at 64 calls (219) |
| 94 | Floors still verify before the revision check (212) |
| 100 | The cache covers only providers that answer (200) |
| 103 | The queue allocation it moved comes back on scheduled streams (187) |
| 112 | Handed-over logs have the same weakness (222) |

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

From the second pass:

| Suspect | What was found |
|---|---|
| `LocalGraph` in `swarm.rs`; detection and reconciliation in `contested/` | No callers outside tests |
| `continuity/` | Only fork records and one small record per migration are used |
| Org routing registry | Not constructed in production yet. Capped at 256 slots |
| Sensing demand | Off by default, with capped populations |
| Predicate evaluation | No regex; cheap clauses run first; parsed once per request |
| Commit `dc3816ce1` (one grant's range) | Correct |
| Cost per relayed hop | No allocation. Relays do not use the fair scheduler |
| Pool exhaustion | Never blocks; it makes a new builder |
| Subnet gateway per packet; relay and rendezvous tables | Map lookups only; capped and swept |
| Repair storms after a node leaves | None: repair works on the local store only |
| Overflow controller, blob migration ticks, blob heat ticks | No callers outside tests |
| Leader reads per replica; a slow replica holding back appends | Reads come from memory; replication is pull-only |
| `org_stream_registry.rs` | A model for tests. The production registry is in `net/cortex/rpc.rs`, with short lock holds |
| `sdk/src/mesh_a2a.rs` | Nothing beyond 6, 29, 102 and 163 |
| Replica, standby and fork groups; `scheduler.rs` | Bounded, and per operation |
| CLI `rpc`, `blob`, `db` and `port` | Stubs that are not wired up |
| Deck `BlobsTail` | Runs only with the `demo` feature |
| Abandoned WebRTC handshakes, bootstrap tables, ICE gathering | Bounded; candidates are trickled |
| Tasks per browser peer on an anchor | None that last; one driver serves all |

## Not examined

What neither pass read:

- **Network:** `behavior/proximity.rs` and `route.rs` beyond what is cited;
  `rtc/engine.rs`, `fragment.rs`, `signal.rs` and most of `rtc/admission.rs`; parts
  of `crypto.rs` and `route_hop.rs`; the bodies of the unused `contested/` and
  `continuity/` modules.
- **Subnets and organizations:** `org_authority.rs` bodies, about half of
  `subnet/auth.rs`, `subnet/provision.rs`, `assignment.rs` and `id.rs`, the codecs in
  `reflex.rs` and `rendezvous.rs`, and the leader side of coalesced sensing.
- **RPC:** NACK timing on the shared reply stream, `org_admission_replay.rs`, and
  the A2A journal and stores.
- **Storage:** the encoders in `blob_tree.rs` and `erasure.rs`, `blob/admission.rs`,
  the blob and greedy metrics, `replication_state.rs`, and the append path in
  `redex/file.rs`.
- **Compute:** the first 270 lines of `orchestrator.rs` and most of `fork_group.rs`.
- **Clients:** about half of `cli/src/commands/` (`org`, `subnet`, `identity`,
  `typegen` and others), most Deck tabs, `adapters/mcp/src/forward/`, delegation and
  policy, and the replication, aggregator and blob-adapter bindings.
- **Browser:** `leaf/src/stream.rs`, `dispatch.rs`, `announce.rs`, `cap_parts.rs` and
  `org/`, `sdk/src/game_anchor.rs`, ACME renewal, and most of `store/`, `netcode/`
  and `world/`. One lead: store handles expire after 60 s
  (`browser-ts/src/store/owner.ts:88`), the interval of a throttled background timer.

## Suggested order

1. **Losing data or a daemon:** 166 and 180, then 165 (refusing the setting is
   enough at first), 192, and 118 once its contract is decided.
2. **Small and contained:** 115, 128, 132, 134, 136, 146, 152, 168, 170, 171, 179,
   181, 182, 184, 186, 191, 198, 210, 212.
3. **Calls that hang:** 116 and 117 (with 115, which they depend on), 205.
4. **Replication:** 175 and 176 first; then 119, 164 and 178 together, since all
   three come from one tag per channel; then 199, 177 and 196.
5. **Transfers:** 173 and 172, 131 with 174, then 187 and 195.
6. **Left over from this week's fixes:** 120 and 135.
7. **Loss recovery:** extend the delay proxy with delay steps, reordering and
   per-fragment loss first. Then 123, which also eases 125, then 124. 208 and 209
   come before 125.
8. **Storage lifetime:** 114, then 129 and 130. Design 127 and 215 together before
   writing any of it.
9. **Large meshes and full anchors:** 185, 188, 122 and 121, if meshes of more than a
   few hundred direct peers are planned.
