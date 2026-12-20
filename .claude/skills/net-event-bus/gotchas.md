# Migration Gotchas — Broker Thinking → Net Thinking

Read this when the user is migrating from Kafka, NATS, Redis Streams, Pulsar, RabbitMQ, or any other broker, **or** when their language reveals broker assumptions that won't hold in Net.

Each gotcha is a sentence the user might say, followed by what's actually true in Net, followed by what to do about it.

---

## "Where do I run the broker?"

**There is no broker.** The bus is the mesh of nodes themselves. There is nothing to provision, scale, or fail over.

What to do: explain that "the broker" maps to "the publisher's local roster + the mesh transport." If they want operational simplicity, single-process memory transport works for tests. For production, every host that participates is a node — there is no separate cluster to run.

## "How do I create a topic?"

**There is no cluster-wide create step** — no metadata to register with a broker, no replication factor to set. Whether there is a *local* step depends on which channel surface they are on (`concepts.md` § Channel opens with the split):

- **Tagged EventBus topic** (TS/Python `node.channel("sensors/temp")`): genuinely nothing to create. The name becomes a `_channel` label on locally ingested events and a filter on the subscribe side. No roster, no authorization, and no delivery to another process unless the node's transport was already carrying those events.
- **Distributed mesh channel**: the publisher calls `register_channel(config)` first. That config is what joins are validated against, and a subscribe for a name with no exact entry and no covering prefix ACL is rejected with `UnknownChannel`. Publishing to an unsubscribed channel is still a zero-cost no-op — the roster is empty and the fan-out loop runs zero times.

What to do: find out whether they need cross-process delivery. If yes, they want the mesh surface and they do have a registration step.

## "What's the partitioning strategy / partition count / partition key?"

**Net doesn't have Kafka-style partitions.** The `shards` parameter is a parallelism knob for local ingestion, not a partitioning scheme. There is no partition leader, no partition assignment, no rebalancing.

What to do: ignore the partitioning concept. If they want ordered delivery per entity, that's a per-stream property (causal chain on the mesh transport). If they want load balancing, the mesh routes by capability — they don't pick which node handles what.

## "How do I configure replication factor?"

**Net doesn't replicate the bus.** The bus is transient. If they want durability, they pick a persistence layer (RedEX, Redis, JetStream) and durability is whatever that layer provides.

What to do: ask what they actually need durability for. If "survive a node restart" → RedEX. If "survive a datacenter outage" → Redis/JetStream with their own replication. The bus itself is not the durability layer.

## "What's my consumer group?"

**No consumer groups.** Each subscriber is independent. There is no "deliver each message to exactly one of N workers" semantics built in.

What to do: if they want work-queue semantics, the publisher can implement it: maintain its own list of workers and pick one per emit. Or use a different abstraction entirely (a daemon group with deterministic identity — see `README.md` § Mikoshi). For most event-bus use cases, broadcast-to-all-subscribers is what they want anyway.

## "Where do I commit my offset?"

**There are no offsets** in the bus itself. Subscriptions are hot — you see what arrives after you joined. If they want offsets, they need a persistence layer (RedEX exposes per-channel monotonic sequence numbers).

What to do: ask what they're trying to recover from. "Crashed and need to resume" → RedEX or an adapter. "Just want to start where I left off after restart" → same. "Need exactly-once" → application-level idempotency (event hash dedup), not bus-level.

## "How do I scale the cluster?"

**Adding capacity = adding nodes to the mesh.** No cluster reconfiguration, no rebalancing. Removing a node triggers rerouting around it (sub-microsecond) — not an outage.

What to do: just spin up more `NetNode` instances on more hosts. Configure them to know at least one bootstrap peer; the rest is emergent.

## "How do I monitor my brokers?"

**Monitor the nodes.** Each node exposes `stats()` (events ingested, dropped, shard counts). The mesh has no centralized observability — observability is per-node.

What to do: instrument each node with whatever metrics infrastructure they use (Prometheus, OpenTelemetry, etc.). Pull stats in their own loop. There is no `kafka-consumer-groups.sh` equivalent because there's no equivalent abstraction.

## "I'm getting dropped messages — how do I fix it?"

**Drops are the design**, not a failure. The producer sent faster than the consumer (or the network) could absorb. The default `Backpressure::DropOldest` evicts the oldest entry from the ring buffer when full.

What to do: a few options.
- Tune the producer down (rate-limit at the source).
- Increase ring buffer capacity (`buffer_capacity` / `ring_buffer_capacity`).
- Add more consumer nodes — the mesh fan-out absorbs more.
- Switch to `Backpressure::FailProducer` so the producer learns about the failure and can react.
- If they need lossless delivery, switch to mesh transport with `Reliability::Reliable` per stream, or use a persistence adapter.

Drops in Net are silent-by-protocol, and **only partly loud-by-stats**: `events_dropped` counts producer-boundary refusals, so it moves under `drop_newest` / `fail_producer` and stays at zero under the default `drop_oldest`. What that mode evicts is in `events_evicted`.

## "How do I do request/reply (RPC)?"

**The bus is one-way, but nRPC isn't.** The bus surface (`channel.publish` / `channel.subscribe` / `node.emit`) is broadcast pub/sub with no return value. **nRPC** is a separate convention layer that ships in the same library and adds typed request/response over the mesh — with deadlines, retries, hedging, response streaming, and end-to-end cancellation.

What to do: read `nrpc.md` and use `TypedMeshRpc.serve` + `TypedMeshRpc.call`. Don't roll your own with two channels + correlation id — that's exactly what nRPC already implements, with the resilience helpers and cross-binding contract baked in.

```rust
// Rust: feature = "cortex"
let _h = server.serve_rpc_typed("echo", |req: Req| async { Ok::<_, String>(handle(req)) })?;
let resp: Resp = client.call_typed(target, "echo", &req,
    CallOptions::default().with_deadline(Duration::from_millis(200))).await?;
```

If RPC is the **dominant** pattern (most calls, no broadcast) and the user wants a stable IDL with codegen, gRPC is still the right tool. nRPC's wire format is JSON over the mesh and there's no IDL step — typed serializers on each side are the contract. nRPC's value-add is "RPC over the same encrypted mesh you're already using for pub/sub, no separate broker / proxy / sidecar."

If the constraint is **"only organization X may call this"**, that is not a hand-rolled gate around `serve_rpc` — it is the org facade: register with `serve_org` (or `serve_org_streaming` / `serve_org_client_stream` / `serve_org_duplex`) and have the caller bind `mesh.org(credentials)?`, then `org.call(..)`. The service is invisible to everyone outside the audience, not merely refused. Read `org.md`.

## "I need ordering guarantees across all consumers"

**Net only orders per-stream, not globally.** There is no global sequence number across the mesh.

What to do: ask why they need global ordering — usually it's a workaround for a stronger guarantee (consistency, idempotency) that has a better solution. If they truly need it, they need a persistence layer that imposes it (Redis Streams' monotonic ID, JetStream's sequence) — and they'll pay the broker tax.

## "How does authentication work?"

**Identity is built in.** Every node has an ed25519 keypair; that's the authentication. Channel-level auth uses signed permission tokens (see `concepts.md` § Identity, capabilities, and routing).

What to do: for a basic trusted mesh, you don't configure anything — identity is automatic. For multi-tenant or untrusted scenarios, point at `README.md` § Security surface for permission tokens — and if the question is *"only this organization may call my service"*, the canonical answer is the org chapter (`org.md`): an organization **is** its ed25519 key, issuance is offline and occasional (never per-call), and a protected service is *invisible* — not merely refused — to everyone outside the audience, because its announcement is encrypted to the audience key. The recipe is in `patterns.md`.

## "Where are my events stored?"

**Nowhere, by default.** The bus is transient. Events live in ring buffers on the nodes they pass through, for as long as they're relevant, then they're gone.

What to do: see "I want events to survive a process restart" in `patterns.md`. Pick a persistence layer if they need durability. The default is "no storage."

## "I need exactly-once delivery"

**Net does not provide this at the bus level.** No bus does, actually — at-least-once + idempotency is the universal pattern.

What to do: include a unique event ID (hash of payload + timestamp) and have consumers deduplicate. Or use a persistence adapter that gives offsets and let consumers track what they've processed.

**If you're on the Redis transport, the dedup primitive is already there.** The Redis adapter writes a stable `dedup_id` field on every XADD entry (`{producer_nonce}:{shard}:{seq_start}:{i}`) so a producer-retry-induced duplicate has the same `dedup_id` as its original. Net ships an LRU-bounded consumer-side helper across every SDK that filters those duplicates without you maintaining the set yourself. Sizing rule of thumb: `events_per_sec × dedup_window_seconds`.

```rust
// Rust — needs `net-mesh-sdk = { version = "0.34", features = ["redis"] }`;
// the export is behind `#[cfg(feature = "redis")]` and is absent on defaults.
use net_sdk::RedisStreamDedup;
let mut dedup = RedisStreamDedup::with_capacity(600_000);
if !dedup.is_duplicate(&entry.dedup_id) { process(entry); }
```
```typescript
// TypeScript
import { RedisStreamDedup } from '@net-mesh/sdk';
const dedup = new RedisStreamDedup(600_000);
if (!dedup.isDuplicate(entry.message.dedup_id)) await process(entry);
```
```python
# Python
from net import RedisStreamDedup
dedup = RedisStreamDedup(capacity=600_000)
if not dedup.is_duplicate(entry["dedup_id"]): process(entry)
```

Go (`net.NewRedisStreamDedup`) and C (`net_redis_dedup_new`) ship the same surface. The helper is local + per-consumer; on a consumer-group rebalance, call `clear()` rather than trying to share state across consumers.

## "How do I do schema evolution?"

**There is no schema registry.** Wire format is JSON. Producer and consumer must agree on the shape — typically by sharing the type definition (TS interface, Python dataclass, Rust struct) across packages.

What to do: version your event types in the payload (`{ "v": 2, "data": ... }`). Or use a versioning scheme in the channel name (`sensors/temperature/v2`). Don't try to install a registry — that's broker thinking.

## "What's the network port?"

**Mesh transport uses UDP.** The port is configurable per node (default depends on SDK version — check the mesh config). For memory transport, no port.

What to do: configure the bind address on the node (`mesh_bind` parameter or equivalent). Open the UDP port in the firewall. NAT traversal is opt-in (feature flag).

One V3 wrinkle: the CLI blind relay (`net-mesh relay serve`) listens on **UDP and TCP on the same port number**. That TCP listener is not general mesh transport — it is the last-resort **tunnel** a node falls back to when UDP *to the relay* goes unanswered (a network that blocks UDP). It carries the same end-to-end ciphertext, but it is plain TCP and is **not** claimed to cross proxies or TLS-inspecting middleboxes; the enrolling node reports it as `relay_transport: tcp` / `attach_path: relay_tcp`.

## "I left the mesh — am I revoked?"

**No. Leaving is local, not revocation.** A whole-mesh `leave`, or one-relation `channel leave` / `subnet leave` / `org leave`, is recorded durably before anything else and survives restart — but the credential itself stays valid until it expires or the operator removes the device (`subnet remove` / `org remove`). Leaving stops this device presenting the relation; it does not withdraw authority at the verifier.

What to do: get the distinction right before telling a user a compromised device is cut off. Only `remove` — a floor signed offline by the root and applied at each named verifier, attested per node — actually revokes; `complete` holds only when every named verifier persisted it.

## "My device holds the credential — why isn't it publishing / subscribed?"

**Holding a credential is not readiness.** Admission (`joined.subnet.admitted`) and subscription (`joined.channel.subscribed`) are reported from the **live session**, and publish readiness only while the device's own channel config trusts the root here — never implied by a credential the device merely holds. The node re-establishes admission and subscription itself after every reconnect, so "credential present + a gap in the session" is normal, not a config problem.

What to do: read the live status (`channel status`, `node status`) instead of assuming. `gate: open` means the local channel is ungated — no credential evidence; and delivery counts are this node's sends, not subscriber receipts.

## "Can I present two subnet credentials to one verifier?"

**Only one is active per verifier.** A device may *hold* several subnet relations there, but exactly one is presented; the rest stay stored and renewed and report inactive. A new relation becomes active by itself only when the verifier has no active attachment; otherwise it is refused unless `subnet join --switch` is given, and `subnet activate <scope>` switches explicitly (withdrawing the previous one, which stays stored).

What to do: don't expect two scopes active at once — that is not multi-attachment routing.

## "Can I paste a join token into a ticket / log?"

**A join token is a bearer secret unless bound.** `netmesh-join_…` authorizes whoever holds it. `--for <ENTITY>` binds it to one device's entity id, and `--require-approval` holds issuance until `invite approve` — but neither is a substitute for treating the token as a secret.

What to do: write unbound tokens to an owner-only file (`--out`) and transport them out-of-band, never into a ticket, a log, or a shell history.

## "Should I be using Net for this at all?"

Ask it early — the honest "no" is cheaper than a migration. The value of Net shows up precisely when the world is **distributed, changing, and stateful**; reaching for a discovery mesh when one HTTP call would do is the same mistake as standing up Kafka to move ten messages a day.

**Net earns its keep when:**

- capabilities must be **discovered at runtime** — the set of tools / models / services changes and isn't a fixed config;
- the work lives **across machines or organizations**, not on the box you're running on;
- **credentials must stay local** — the node holding a secret should run the work, and the caller should never see it;
- **peers coordinate**, not just one app calling one API;
- callers need **typed schemas discovered at runtime**;
- work has **live state** — failures, retries, artifacts, streams that a status code can't express;
- **provider availability changes** (the GPU is busy, the model unloads, the service moves);
- resources like GPUs should be **matched by what they can do**, not addressed by hostname;
- workflows need **visibility and recovery** — which step failed, replayable — rather than reconciliation tomorrow.

**Say no when:**

- **one API call solves it.** No discovery, no work state → no mesh.
- **a single server and database are enough.** No distribution, no presence.
- **HTTP/gRPC request-response is sufficient** — nothing live to model.
- **MCP alone is enough** because the tools are hand-wired and local. If nothing needs *discovering*, MCP is simpler (`mcp.md`).
- **a normal queue or job runner already matches the workflow** — fixed producer, fixed consumer, a broker you're happy operating. Net's discovery and presence buy nothing there.
- **none of "discovery, presence, policy, artifacts, streams, recovery" describes the problem.** Then Net is overhead.

The two-question test: *does anything need to be discovered at runtime, and does the work have state I have to observe or recover?* Two nos means they don't need Net yet — say so. One yes is worth the conversation.

Related framing, worth having ready: **REST/webhooks are the dirty edge, not the model.** They're the right integration surface for legacy SaaS, browser-only apps, and dashboards — a thin adapter that speaks HTTP on one side and announces a capability (or publishes/consumes events) on the other. Modeling the mesh *internally* as REST is the mistake that makes people mistake Net for an API gateway. Note there is **no first-class REST adapter shipped** today (unlike MCP, Redis, and JetStream) — an edge adapter is code the user writes.

## "Can I use Net as a drop-in replacement for [my broker]?"

**No.** The mental model is different enough that direct drop-in usually produces working-but-wrong code (e.g. assuming durability that isn't there, expecting consumer groups, depending on broker-side ordering). 

What to do: walk them through `concepts.md`. Then map their use case to the recipes in `patterns.md`. The translation usually simplifies their architecture (fewer moving parts) but it isn't mechanical.

## "Should my event mean success? Can I publish `x.ok` / `status: 200` / `delivered: true`?"

**No — an event is a fact observed at one layer, not an end-to-end acknowledgement.** Transport success is not application success, and application success is not business success. A Net receipt confirms bytes were accepted for fan-out (and, with an opt-in reliability/persistence layer, that they were delivered or logged). It says nothing about whether a downstream effect actually landed — and neither should the event payload. Shaping an event as "the operation is OK" bakes a claim onto the wire that the producer usually can't back up; the quiet failure is the partial one, where the top said OK but a later stage didn't.

What to do: read `event-semantics.md`. Name events after what occurred (`order.placed`, `door.unlocked`), past tense, at the layer that observed it. Make distinct outcomes **distinct events** (`job.submitted` / `job.applied` / `job.failed`), not one boolean — a failure is its own fact, not the absence of a success. Keep transport truth in the transport (`Receipt` / `Reliability::Reliable` / RedEX cursor), not in `{"delivered": true}`. Let consumers fold facts into their own success view (CortEX). If a caller genuinely needs to learn an outcome, that's nRPC (`nrpc.md`) — and even the reply is a fact, not a guarantee.

## Further reading

- [When to Use Net](https://ai2070.net/docs/worldview/right-and-wrong-use-cases)
- [MCP vs Net](https://ai2070.net/docs/worldview/how-net-compares#mcp-and-net)
- [REST vs Net](https://ai2070.net/docs/worldview/how-net-compares#http-and-net)
