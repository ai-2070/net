---
title: "v0.50.0 — Free Bird"
description: "Release notes for Net v0.50.0 — Free Bird — what shipped, what changed, and what it means for compatibility."
---
# Net v0.50 — "Free Bird"

*Lynyrd Skynyrd, 1973. v0.50 is a performance release: work that used to wait behind other work no longer does. One stream over a 50 ms round trip goes from 1.2 to 14 MB/s, a replica that fell behind catches up at the bandwidth budget instead of 13.6 KiB/s, and an idle node stops waking a thousand times a second. Daemons keep their events when they move, and buffers that could grow without limit now have one. 0.49 and 0.50 nodes work together, with one rule for daemon migrations: upgrade sources before targets.*

## What's in it

- **Faster streams on real links.** A stream's window grows from 64 KiB to 1 MiB while it is the limit, and all streams of a session share one congestion window, so parallel streams no longer swamp a slow link.
- **Replication that keeps up.** Catch-up is held by the bandwidth budget instead of one packet per heartbeat, and events larger than a packet replicate at all.
- **Daemon migrations that finish.** They survive packet loss, end when nobody answers, and keep the events and subscriptions that change during the move. A target takes a daemon only from where the daemon itself says.
- **Bounded memory.** The inbound event queue, streaming replies, large MeshDB results and stored announcements each have a limit now.
- **Quieter idle.** An idle subscriber wakes when events arrive, and keep-alives cost what changed instead of everything held.
- **Slow handlers hold up less.** MCP tool calls run side by side, and Python handlers no longer take the GIL on the threads that read packets.
- **`events_evicted`** counts the events a full buffer gives up. Until now that loss could not be seen.
- **Smaller default ring buffer:** 65,536 events per shard instead of 1,048,576.

The measurements below come from different machines and setups, named with each table. Loopback has no real delay or loss.

---

## Streams

Every stream could have 64 KiB in flight, so one stream moved at most 64 KiB per round trip, whatever the link. Each stream also had its own congestion window, so nothing limited what a session sent in total.

- **Windows grow.** A reliable stream with the default window doubles it, up to 1 MiB, after a round trip in which the window held it back. A window you set yourself does not change, and neither does a fire-and-forget stream.
- **One congestion window per session.** Every reliable packet asks for room just before it is sent, resends included. A stream with nothing in flight may always send one packet, so none starves.
- **A session learns its round trip from its first exchange.** Until then a packet is resent after 300 ms, not 50, so a long path no longer sends its first burst twice.
- **Loss costs less.** A NACK no longer uses up a packet's retries, which could end a healthy stream within milliseconds, and the last acknowledgement of a closing stream is no longer lost.

| Linux container | Before | After |
|---|---|---|
| 1 stream, 10 / 50 / 100 / 200 ms round trip | 5.1 / 1.2 / 0.6 / 0.3 MB/s | 55 / 14 / 7.0 / 3.6 MB/s |
| 1 stream, 1% loss, 50 ms | 1.2 MB/s | 6.3–9.3 MB/s |
| 1 stream, loopback | 330 MB/s | 860–880 MB/s |
| 8 streams at once, 1 MB/s link | some fail | none fail |

The single-stream "before" figures were taken during this release, just before windows could grow; the 64 KiB window that limits them is the one 0.49 has.

Windows grow only towards a peer that can hold what arrives behind a lost packet, up to 4 MiB per connection. 0.49 nodes and browser peers stay at 64 KiB.

**Some cases get slower.** Eight streams at 1% random loss and 50 ms go from 9.4 to about 6 MB/s, because one window recovers more slowly than eight. Many transfers at once over loopback with Linux's default socket buffers can also be slower; raise `net.core.rmem_max`.

---

## Replication and storage

| Loopback, one Windows machine | Before | After |
|---|---|---|
| Replication, 1 KiB events, on disk | 13.6 KiB/s | 62,500 KiB/s |
| Replication, 9,000-byte events | none arrived | 61,800 KiB/s |
| Append 1 KiB while a reader holds a slice of a 256 MiB file | 82 ms | 0.6 µs |

The replication figures are the default budget of 62.5 MB/s, not a protocol limit.

- **A replica asks for the next range as soon as one lands**, up to 256 KiB per round trip, instead of waiting for the next heartbeat. Events of up to 64 MiB replicate. Both nodes need 0.50.
- **In-memory files with retention keep working past 4 GiB** of appends.
- **Opening a file no longer blocks others.** The first open of a stored file reads and checks all of it, and other files used to wait for that.
- **`quiet_when_idle`** lets a channel written once or rarely heartbeat every 20 intervals while nothing changes. A failed peer on a quiet channel is noticed after about 30 s instead of 1.5 s. It is off by default, and always on for blob chunks. Node: `quietWhenIdle`. Python: `replication_quiet_when_idle`. Go: `QuietWhenIdle`. C: `quiet_when_idle` in the config JSON.

### Blobs

- **The first send of each chunk works.** Scheduled packets left from a loopback socket, so only resends reached another machine. A 4 MiB chunk between two nodes on a LAN address: 6.46 to 0.050 s.
- **Idle chunk files are closed** past 64 files or 64 MiB, so a node no longer keeps in memory everything it ever stored. Reading a closed 4 MiB chunk takes 1.6 ms instead of about 1 ms. Replicated and in-memory chunks still stay open.
- **Looking for a chunk that is not there** no longer creates a file or starts a replication pull. `prefetch` still does.

---

## Daemon migration

A migration was thousands of datagrams that nothing resent. One lost message left it stuck for good, and anything the daemon processed while its snapshot travelled was lost.

- **Messages travel on reliable streams** between 0.50 nodes. A 60 MiB snapshot over loopback never arrived before; it now takes about half a second.
- **A migration ends.** It fails when a peer it needs fails, or after 60 s without progress (`MigrationOpts::progress_timeout`), and the source keeps its daemon. Once the handover has been ordered nothing is undone, because the daemon could then run twice: a migration still unanswered ends with the new kind `outcome-unknown`.
- **Events and subscription changes during the move are kept.** The source logs them and the target replays them, dropping outputs the source already sent. If they cannot be handed over, the daemon stays where it was. **`process()` must reach the same state when it gets the same events again**, as standby groups already required.
- **The daemon says who may deliver it.** The source signs the snapshot with the daemon's own key, for one target and one orchestrator. Every migration message is accepted only from the participant that sends it.
- **Snapshots over 64 MiB** are refused at the source with `SnapshotTooLarge`, before anything is sent.
- **A target can drive the migration**, as the docs always said.

---

## Event bus and channels

- **`events_evicted`.** Under `DropOldest`, the default mode, a full buffer gives up its oldest events and tells the producer nothing. `stats()` now counts them: `eventsEvicted` in TypeScript, `EventsEvicted` in Go. In C it is in the JSON of `net_stats`; `net_stats_t` is unchanged.
- **`flush()` after an eviction** no longer waits out its whole deadline.
- **A reliable publish waits for a full subscriber**, up to 5 s, instead of failing at once. Set it with `PublishConfig::max_wait`, `max_wait_ms` (Python and C), `maxWaitMs` (TypeScript) or `MaxWaitMs` (Go); 0 never waits. Fire-and-forget publishes still do not wait.
- **Large publishes use several cores.** To 256 subscribers on a 32-thread machine: 2.8 to 0.75 ms. It applies from 32 subscribers, except for `FailFast`.
- **An idle subscriber wakes when events arrive** instead of sleeping up to 100 ms, in Rust, TypeScript and Python. On Redis and JetStream this covers only events the node itself wrote.
- **A default poll fetches what it returns.** 100 events over 16 shards used to fetch 224, and high-numbered shards could starve.
- **Typed channels skip other channels' events** without parsing them: 17 ns instead of 741 ns for a 189-byte event.
- **A slow storage adapter gets larger batches** when it falls behind.
- **Python:** a filter passed to a typed channel's `subscribe` or `subscribe_raw` now narrows the channel. It used to replace the channel's own filter, so events from other channels came through.
- **Rust:** typed `emit` and `emit_batch` write JSON fields in the order you declared them, not sorted.

### Bindings

- **Go and C read event payloads as bytes** instead of hex or base64 in JSON. `ReadRange` of 100 events of 1 KiB: 1.52 to 0.029 ms. The new C functions are `net_redex_file_read_range_bytes`, `net_redex_tail_next_bytes` and `net_mesh_recv_shard_bytes`; the JSON ones remain.
- **Waiting for events from a binding:** Node `arrivalMark` and `waitForArrivals`, Python `arrival_mark` and `wait_for_arrivals`.

---

## nRPC and organizations

- **Replies are no longer dropped when the reply window is full.** They wait, up to 30 s. In a test with 64 calls finishing together, 56 replies used to be lost.
- **Requests wait for a full window**, up to their deadline, instead of failing at once.
- **Streaming replies have a default window of 64 chunks.** A caller that read slowly used to buffer everything the server sent. Set `stream_window_initial` for more.
- **A long-lived caller can talk to more than 1,024 peer and service pairs.** Past that, every new pair used to fail with `NoRoute`.
- **Protected calls** sustain about 200 a second per caller by default when the node is busy, up from about 12, and more when it is not. `MeshBuilder::admission_replay` and `protected_call_limits` set the limits in Rust.
- **Signatures are checked once** for cached tokens, retained subscriptions and an org client's own credentials. Time limits, revocation and scope are still checked every time, and a provider still verifies everything it is sent.
- **Go handlers reuse threads**, with at most 4,096 running at once.
- **Python handlers** start off the threads that read packets, so Python code that holds the GIL no longer stalls the node. Daemon callbacks are not covered.

---

## Mesh, MCP and MeshOS

- **The inbound event queue is bounded** at 64 MiB (`MeshBuilder::inbound_queue_bytes`). A node that never read it kept everything its peers sent. Past the limit reliable events wait with their sender, and fire-and-forget events are dropped.
- **Large MeshDB results arrive whole**, at the reader's pace, between 0.50 nodes. A lost packet could silently take up to 64 rows with it.
- **Large meshes cost less per node.** Route announcements are forwarded in batches off the receive task. With 10,000 pinned peers, one joining or leaving costs 1.8 µs instead of 2.2 ms. A keep-alive that changed nothing no longer re-signs or rebuilds a node's capabilities.
- **Replaying announcements to a new peer** is limited to 64 MiB and paced. A peer that joins a hub with 10,000 nodes gets them over about 6 s.
- **Handshakes through a relay** are rate-limited and no longer hold up other packets.
- **Packets to a browser** leave at once on a quiet session, instead of after up to 5 ms.
- **`net-mesh mcp serve`** answers up to 64 requests at once and honours `notifications/cancelled`. Responses can arrive in a different order than the requests, which JSON-RPC allows. This was not tried with a real MCP host.
- **MCP search** reuses a provider's catalog while its announcement is unchanged, for up to 5 minutes.
- **MeshOS forgets stopped daemons** after five minutes, so they also leave the Deck (`MeshOsConfig::stopped_daemon_retention`).

---

## Version bump

Everything published moves to **0.50.0**: every manifest and pin, the Python bounds and the lockfiles.

---

## Breaking changes

**On the wire**, nothing stops 0.49 and 0.50 nodes from talking. New messages go only to peers that announce support. Daemon migration between the two versions is limited:

- **From 0.49 to 0.50:** 0.49 does not sign snapshots, so a 0.50 target refuses them unless its `MigrationOrchestratorPolicy` or `bind_expected_orchestrator` names the orchestrator.
- **From 0.50 to 0.49:** if the daemon got events or changed subscriptions during the move, it stays at its source. Before, it moved and lost them.

**Behaviour**

- The default ring buffer is 16 times smaller, so `DropOldest` evicts, and the other modes refuse, sooner in a long burst.
- A reliable publish can block for up to 5 s. In Go and C the call blocks.
- A streaming call pauses after 64 unread chunks.
- A reader that stops for good makes its senders' reliable streams fail, where events used to pile up in memory.
- Rust's typed `emit` keeps field order, so an event's content hash, and the shard it goes to, can differ from 0.49.
- A Python channel subscription with a filter returns only that channel's events, and a filter that is not valid JSON raises at `subscribe`.
- A peer that never acknowledged anything is given up on after 12 s, not 7.
- At the new defaults the replay guard can use up to about 300 MiB, allocated as protected calls arrive.
- A subnet revocation from the control channel takes effect at once but is written to disk just after. A crash in those milliseconds loses it on restart.

**Rust API**

- New public fields break struct literals: `PublishConfig::max_wait`, `ReplicationConfig::quiet_when_idle`, `MeshNodeConfig::inbound_queue_bytes` and `protected_call_limits`, `MigrationOpts::progress_timeout`, `MeshOsConfig::stopped_daemon_retention`, `AdmissionReplayConfig::fair_share_from_percent`, the SDK's `Stats::events_evicted`, and `StreamConfig` in `net-mesh-wire`.
- `MigrationFailureReason` has a new variant, and three `MigrationMessage` variants have new fields.
- `MigrationSourceHandler::buffer_event` and `take_buffered_events` are gone.
- `CachedResult::rows` is an `Arc<[ResultRow]>`.

The C ABI only grows, by the three functions above. The Go binding needs a `libnet` that has them.

---

## How to upgrade

Bump to 0.50.0 and rebuild. Nodes can be upgraded one at a time. The faster streams, range replication and reliable MeshDB results start once both ends run 0.50.

Then, where it applies:

- **Daemon migration:** upgrade the nodes daemons move from before the nodes they move to, or name the orchestrator on both. Check that `process()` can be given the same events twice.
- **Long bursts:** set `ring_buffer_capacity` if you relied on the old default, and watch `events_evicted`.
- **Publishers that must not wait:** set `max_wait` to 0.
- **Streams of many small chunks over long distances:** set a larger `stream_window_initial`.
- **Linux nodes that move blobs:** raise `net.core.rmem_max`. The node asks for a 4 MiB receive buffer.
- **Rust struct literals:** use the constructors, or `..Default::default()`.

---

## Not in this release

- **Payments storage** still goes through one file lock and rewrites the whole file, and **JetStream polling** still makes one broker round trip per event.
- **Migration:** a daemon that subscribes to a channel during a move misses what is published there between the handover and the join. A snapshot's signature carries no date. The bindings do not expose `progress_timeout`.
- **Blobs:** replicated chunks stay open in memory.
- **Python:** daemon callbacks still take the GIL on the calling thread.
- **Organizations:** an origin still re-seals its org-private capabilities at every keep-alive.
- **Limits set only in Rust:** the inbound queue, protected calls and the replay guard.
- **The public mesh:** a plan for joining one with a single command is in `docs/internal/plans/PUBLIC_MESH_JOIN_PLAN.md`. None of it is built.
- **The open items of v0.49**, other than replica catch-up.

---

Released 2026-12-22.

## License

See [LICENSE](https://github.com/ai-2070/net/blob/master/net/crates/net/LICENSE-APACHE).
