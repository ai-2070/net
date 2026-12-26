---
title: "v0.51.0 — DooM Dance"
description: "Release notes for Net v0.51.0 — DooM Dance — what shipped, what changed, and what it means for compatibility."
---
# Net v0.51 — "DooM Dance"

*Gunship, featuring Carpenter Brut and Gavin Rossdale, 2023. v0.51 routes AI inference across GPU clusters: each cluster says how soon it can start a model, and each request goes where it starts soonest. Building that and breaking it on purpose turned up faults that affect every service, so calls, streams and first connections now survive packet loss, outages and restarts much better. One call can carry 4 MiB each way, and daemons with up to 4 GiB of state can move. 0.50 and 0.51 nodes still exchange small calls, but larger ones, agent tasks (A2A), readiness updates and stream resets do not cross between them, so upgrade the nodes that use any of these together.*

## What's in it

- **GPU federation.** A new example and guide put one Net node in front of each GPU cluster, with an OpenAI-style HTTP endpoint. It works with simulated clusters or with servers such as vLLM and LM Studio.
- **Organization calls that weigh more.** A call can prefer the provider that has its prompt cached, put a price on a partner's capacity, and avoid a provider that just failed. These are in Rust. `prepare`, in every language, saves the first call a round trip.
- **Readiness for large fleets.** A node can watch 4,096 pairs of service and provider, up from 256, and updates that travel together share one signature.
- **Messages up to 4 MiB.** Requests, replies and stream items used to need cutting up by hand past about 8 KB. Only unary replies could be larger, up to 1 MiB.
- **Outages end calls instead of hanging them.** After a 15 s outage, an nRPC service could never answer that caller again.
- **First connections survive packet loss.** At 10% loss, 17 of 200 connections used to fail. Now none do.
- **Larger daemon moves.** A daemon with up to 4 GiB of state can migrate, if the target allows it. A target that crashes in the handover no longer takes the daemon with it.
- **Replicas that fell too far behind can recover**, together with a tasks or memories store on them.
- **Stores that trim themselves.** A persistent tasks or memories store no longer keeps its whole history, or refuses writes at 3 GiB.
- **Fewer things that pile up or wait forever**, from several rounds of failure-mode fixes.

The measurements below come from different machines and setups, named with each table. The GPU clusters in them are simulated. **Nothing here has been run on a real GPU yet.**

---

## GPU federation

Net federates clusters and leaves the GPUs inside each one to that cluster's own scheduler. Each site announces its models and signs how soon it could start each one. An ingress ranks the sites by that wait and by the measured distance to them. The site then checks the request again and can turn it away before doing any work.

- **The example** is in `sdk/examples/gpu_federation`, and the HTTP endpoint in `examples/gpu-federation`. The guide is `guides/gpu-federation`.
- **Real servers.** Requests and answers pass through unchanged, apart from the model's name and `system_fingerprint`. These servers do not say how long a request will wait, so the site estimates it.
- **Separate machines.** `net-gpu-ingress init` writes one secret file per machine, `site` runs beside a server, and `ingress` serves HTTP. `check site` and `check ingress` say what is wrong and how to fix it. Whoever holds a machine's file is that node, and it lasts 30 days.
- **Conversations go back** to the site that has their prompt cached, unless waiting there costs more than reading the prompt again.
- **Partner organizations** can take the overflow, at a price you set.

| Simulated sites on one Mac, time to first token | Sensing off | Sensing on |
|---|---|---|
| Uneven sites, p95 | 1185 ms | 210 ms |
| Identical sites, p95 | 257 ms | 143 ms |
| Chat, 80 ms between regions, p95 | 6873 ms | 700 ms |

The first two rows are means of six runs and the last of three, taken at different points of this release. Single runs vary a lot.

Settlement is not part of it. Sites keep usage records, and billing is up to the operator.

---

## Organization calls

Between ready providers, a call goes to the one that can start soonest, counting the round trip.

- **Near ties go to the least busy.** Among ready providers within 50 ms of the best, a call goes to the one with the fewest calls open from this node. **This applies to every organization call with sensing on.**
- **Distance is measured.** A direct peer used to count as 50 ms away whatever the link. Nodes with sensing on now time it.
- **`prepare(service)`** subscribes to the replies of every provider a call could pick, so the first call to each takes one round trip, not two. Over a 40 ms link, the median first token went from 106 to 64 ms in a fleet where most calls were a first one. It is in Rust, TypeScript, Python, Go (`Prepare`) and C (`net_org_prepare`). Repeat it now and then, because providers come and go.

New on the Rust `OrgClient`:

| Method | What it does |
|---|---|
| `preferring(node, head_start)` | Gives one provider a head start, for example one with a cached prompt |
| `insisting()` | Stays with that provider while it is not ready, unless another ready one is idle |
| `avoiding(nodes)` | Tries these last, for example after they failed a request |
| `charging(price)` | Ranks every organization's providers together, with a price in time on each |

- **One name for both kinds of caller.** `OrgAccess::SameOrgOrGranted` serves a name to your own organization and to grant holders. A call with a grant has to pass every check for grants, and one without has to pass every check for members. Both share the service's readiness, so a grant that permits sensing shows the partner how busy the service is, including load from your own members. Rust only.
- **Organization-only services arrive after a lost packet.** A new peer that missed their first delivery used to wait up to 150 s for them.

---

## Readiness (sensing)

- **More to watch.** 4,096 pairs of service and provider, 512 demand handles and 1,024 slots, up from 256, 64 and 256. Past the limit, `SensedProvider::is_watched()` says so in Rust, and the node logs a warning. It used to be silent.
- **One signature for up to 16 updates.** With 20 sites of 50 models each and one GPU pool per site, signatures fell from 7,896 to 819 a second and CPU use from 2.1 to 1.0 cores.
- **Changed waits arrive at once.** An estimate that moves by 50 ms or more no longer waits for the next two-second sample.
- **"Not ready" can say when.** With nobody ready, a call goes to the provider that will be ready soonest.
- **Lost updates are asked for again** after about a round trip, also through relays and organization leaders. On loopback, a lost first subscription is repaired in 0.10–0.22 s instead of about 1 s, and an update lost behind a relay or leader in 0.11–0.23 s instead of 1.0–2.1 s.
- **Providers stay in sight.** Subscriptions that stay unanswered or go quiet are sent again within seconds instead of at the 15 s renewal. A new announcement or a restart no longer hides a provider's other services.
- **Updates reach peers that dialed in.** A node that connected with `connect_via` never got any, and nothing said so.

| 20 sites × 50 models, 3 ingresses, separate processes on one Mac | Before | After |
|---|---|---|
| Some model out of sight, 5% packet loss | 32 of 70 s | 0 of 40 s |
| Every site in sight after a start, 5% packet loss | 5–17 s | 4–6 s |
| Site out of sight while it announces four times in 9 s, no loss | 2.0 and 4.1 s | 0 s, twice |

"Before" is during this release, just before each fix, and "After" is from before lost updates were asked for again. The first row is one run each; two shorter runs after the fix had 0.1 and 1.0 s of 25 s.

---

## Calls, streams and connections

| | Before | After |
|---|---|---|
| New calls after a 15 s outage with a streamed call open | hang until their deadline | work 0.8 s after the link returns |
| The open call, if the link never returns | still waiting after 70 s | an error after about 15 s |
| 200 first connections, 10% loss, 80 ms round trip | 17 fail | none fail |
| 200 first connections, 20% loss, 80 ms round trip | 38 fail | none fail |
| Requests that fail or take over 3 s while one of two sites is cut off | 45 of 240 | 0 |
| A restarted site is called again | after 9–19 s | after about 1 s |

- **One `send` is one item, up to 4 MiB,** for requests, replies and stream items, native and in the browser. It spends one flow-control credit. Each node limits what it holds for one peer and in total, and answers `Backpressure` past that. A protected service checks the caller's credentials before it takes in the whole body.
- **nRPC streams resume after an outage.** Calls that were open on them end with a transport error, so an answer that was cut never looks complete. They may have run.
- **A stopping provider says so.** Its calls end with `Internal`, which the default retry policy retries. They used to end as "cancelled by caller".
- **A large reply that is lost does not run the handler again.** The error says the handler ran (`handler_ran` in Rust and Python, `handlerRan` in Node), and default retry policies leave it alone.
- **Retries and hedges.** A call whose deadline has passed is not retried. A hedged call starts its backup as soon as the first one fails, and Node and Python cancel the losers unless you passed your own cancel token.
- **Busy servers answer.** A request that meets a full service queue gets `Backpressure`. Large replies wait for a slot, 64 per node.
- **Lost packets are resent sooner.** A second loss on a reliable stream no longer waits for a doubling timeout.
- **The end of a stream can be watched.** `onStreamTerminal` in Node and TypeScript, `open_stream_terminals` in Python, `OpenStreamTerminals` in Go and `net_mesh_open_stream_terminals` in C say when a raw stream has ended for good.
- **A lost handshake reply is repeated before `start()` too**, for as long as the peer keeps asking. Packets read before `start()` are kept in order instead of dropped.
- **Keep-attached in Go and C**, with a `peer_store` that redials after a restart.
- **The point-to-point adapter** acknowledges, resends and orders reliable streams, and bounds what it holds. A slow reader holds the sender back instead of losing the connection.
- **A file sender that gives up says so.** If it closed the stream right after giving up, the receiver was never told and waited 15 seconds before it could retry.
- **Removed capabilities stay removed.** When a node held as many entries of one origin as it may, a removal could be forgotten, and an older announcement arriving late brought the entry back. An expired entry could also stay for a moment after the clock stepped back.

---

## Daemon migration

A snapshot over 64 MiB is written to disk in 4 MiB chunks, encrypted for the target. The source sends a signed reference, and the target checks it against its own limits before it fetches anything.

| Two nodes on one Windows machine, loopback | Live on the target | Stood still |
|---|---|---|
| 200 MiB of state, 99 MiB of events during the move | 1.3 s | 0.34 s |
| 200 MiB of state, 309 MiB of events during the move | 2.0 s | 1.0 s |
| 4,095 MiB of state, 99 MiB of events during the move | 37.4 s | 0.38 s |

- **It is off until the target allows it.** Call `set_migration_limits` before `start()`: `setMigrationLimits` in TypeScript, `SetMigrationLimits` in Go, `net_compute_runtime_set_migration_limits` in C. Both nodes need a chunk directory and a session with each other.
- **State in pieces.** A daemon can give and take its state with `snapshot_chunk` and `restore_chunk`, so it is not copied whole in memory.
- **A target crash in the handover does not lose the daemon.** The source keeps the stopped daemon frozen until the target says it is live. If the target restarts without it, the daemon goes on at the source. If the target stays silent, `frozen_daemons()` lists the copy and `bring_back()` has it go on, in every language. Do that only if the target stays down, or two copies may run. A frozen copy is kept for an hour.
- **Large events move too.** Events over 7,000 bytes, up to 64 MiB each, used to break a move off.
- **Signed snapshots carry a date.** A target takes one only within 10 minutes of its own clock, and never restores the same one twice. It remembers that across a restart if it has a chunk directory.
- **Channels joined during a move** no longer miss what is published in between.
- **The last events are kept** when the source itself drives the move. They could be dropped if a heartbeat came at the wrong moment.
- **`wait()` returns once the daemon is live** on its target.
- **The progress timeout** can be set from every language.

---

## Storage, blobs and replication

- **Persistent tasks, memories and NetDB stores checkpoint and trim their own log.** Replicated stores, and those with an event that cannot be decoded, keep all of it.
- **Blobs over 16 MiB can be fetched by a peer.** The mesh adapter publishes them as 4 MiB chunks. In Go and C, `FetchBlobRef` and `net_fetch_blob_ref` fetch one whole, up to 256 MiB.
- **Blob transfers survive a lost request.** At 5 to 10% loss, some used to fail with `no data for 15s`.
- **Several chunks travel at once** from every binding, and silent peers no longer hold up the search for a holder.
- **`retention_slack`**, off by default, lets a persistent file go an eighth over its caps before a sweep rewrites it.
- **`peer_sync_bytes_per_s`** limits how much a leader sends one replica that is catching up, 125 MB/s by default. Use one value on every channel.
- **A replica can start where its leader's log begins.** An empty persistent replica does so by itself, so new ones can join a trimmed channel. One that holds events keeps them and waits, unless you set `on_behind_retention` to `Reset`: then its old log is set aside on disk and it starts again. A tasks or memories store on it takes over the leader's state, up to 512 MiB, if the store is open on both.
- **A store stops at a hole in its log** instead of carrying on as if nothing were missing.
- **A stalled replica no longer elects itself** over a live leader.
- **An unused Redex file reserves no memory.** `max_memory_bytes` now defaults to 0.

---

## Bindings, browser, agents and MCP

- **Agent tasks (A2A)** are plain JSON of up to 4 MiB. What accompanies a prompt is limited to 64 KiB, and an executor limits what it holds for one submitter and in total. Every status reply carries the whole brief, so put bulk in an artifact.
- **A new `agent_swarm` example** has agents of one organization talk through hubs, and cuts them off when they are revoked.
- **Limits in every binding:** the inbound queue, protected calls and the replay guard. A replay setting that contradicts itself is now an error, not a panic.
- **Go** fails with `ErrTooManyWaiting` past 4,000 waiting calls or 4,000 waiting stream reads, before the runtime runs out of threads. `SetWaitLimits` changes that.
- **Python:** idle async subscribers hold no threads, and `AsyncMeshNode.events()` wakes when an event arrives.
- **Browser:** the page gets `disconnected` when its anchor is lost, an idle page keeps its subscriptions, and what a crashed tab held is released.
- **MCP:** a cancelled tool call stops the tool, a cancel is read even while 64 calls run, and a silent provider costs a search 5 s instead of 20.
- **Departed peers** are evicted by what they last sent, and one stuck relay tunnel no longer stops sends to everyone.

Most of the changes in this section and the one before it were not timed.

---

## Version bump

Everything published moves to **0.51.0**: every manifest and pin, the Python bounds and the lockfiles.

---

## Breaking changes

**On the wire.** 0.50 and 0.51 nodes connect and call each other, with six limits:

- **Requests, replies and items over about 8 KB** do not cross between versions. This includes unary replies up to 1 MiB, which 0.50 nodes can send each other: the old format is gone, and nothing is negotiated.
- **A2A has a new encoding.** Both ends need the same version, whatever the size.
- **Readiness updates (`0x0C03`) have a new layout.** Each version drops the other's, so providers look unknown across versions, and calls are placed without readiness.
- **`StreamReset` grew from 8 to 16 bytes.** Between versions, a stream that fails in an outage stays failed for the session, as before. This includes browser pages and their anchors.
- **Daemon migration from 0.50 to 0.51:** 0.50 does not date its snapshots, so a target refuses them unless its own `MigrationOrchestratorPolicy` or `bind_expected_orchestrator` names the orchestrator. With 0.50 on any side there is no frozen copy, and an event over 7,000 bytes still breaks the move off.
- **The point-to-point adapter** is reliable only when both ends run 0.51.

**On disk.** 0.50 refuses to open a tasks, memories or NetDB store once 0.51 has checkpointed it. Back it up if you may need to go back.

**Behaviour**

- Opening a tasks or memories store whose saved state ends before its log begins fails with `StateBehindLog`.
- A persistent store's log is no longer its full history. Tailing from 0 returns `Lagged` once a checkpoint exists.
- A blob over 16 MiB published through the mesh adapter has no single content hash, so `net_blob_ref_hash` fails for it. Fetch it by its reference.
- Calls of a provider that stops end with `Internal`, not `Cancelled`, and are retried by default.
- A call that lost nothing can still end when its stream is reset, with an error that says it may have run.
- Near-tied organization calls spread by open calls instead of all going to the best rank.
- Migrations need clocks that agree within 10 minutes.
- Go calls and stream reads past the wait limits fail instead of blocking.

**Rust API**

- The minimum Rust version goes from 1.100 to 1.101.
- `OrgAccess` and `OrgAdmission` each have a new variant, and `ReadinessEvaluation::NotReady` a new field. Exhaustive matches need an update.
- `MigrationMessage` has new variants, `SnapshotProof` has a date and a variable size, and `SnapshotProof::is_valid` is now `check`.
- `decode_attestation` is now `decode_attestations` and returns a list.
- New public fields break struct literals: `RedexFileConfig::retention_slack`, `ReplicationConfig::peer_sync_bytes_per_s` and `on_behind_retention`, `NetAdapterConfig::inbound_queue_bytes` and `inbound_queue_events`, `MeshNodeConfig::proximity_max_nodes` and `proximity_max_edges`, and `StreamReset::resume_at`.

The C ABI only grows. `NET_ORG_ABI_VERSION` goes from `0x0002` to `0x0003`, so rebuild Go and C programs against the new `libnet`.

---

## How to upgrade

Bump to 0.51.0 and rebuild, with Rust 1.101 or later if you build from source. Nodes can be upgraded one at a time, with these exceptions:

- **Calls over 8 KB and A2A:** upgrade both ends together.
- **Sensing:** upgrade providers and the nodes that call them together. Until then, calls work but ignore load.
- **Browser pages:** ship the page and its anchor together.
- **Daemon migration:** upgrade sources and orchestrators before targets, and keep clocks in step.
- **Persistent stores:** back them up first if you may go back to 0.50.
- **Code that tails a store's log from 0:** read the store's state first, then tail from there.
- **Go programs with thousands of idle streams:** raise `SetWaitLimits` together with `debug.SetMaxThreads`.
- **Rust struct literals:** use the constructors, or `..Default::default()`.

---

## Not in this release

- **GPU federation** on real GPUs or on Windows, and end-user identity in usage records.
- **Rust only so far:** `preferring`, `insisting`, `avoiding`, `charging`, `SameOrgOrGranted`, `is_watched` and the proximity graph's limits.
- **Sensing:** a lost first subscription still takes about 1 s over a path nobody has measured, as does a lost first update from a restarted provider. Interests registered without a lease are not repeated.
- **Large protected requests on slow links:** a call's proof lasts at most 30 s, so 4 MiB needs about 1.2 Mbit/s.
- **Replication:** stores built on your own `CortexAdapter` fold do not take over a leader's state.
- **Migration:** a daemon can still be lost if its source and target both crash in the handover.
- **Performance figures** for the failure-mode fixes. What each one leaves open is in `docs/internal/misc/PERF_AUDIT_2026_12_23_FAILURE_MODES.md`.
- **The public mesh:** still a plan.

---

Released 2026-12-26.

## License

See [LICENSE](https://github.com/ai-2070/net/blob/master/net/crates/net/LICENSE-APACHE).
