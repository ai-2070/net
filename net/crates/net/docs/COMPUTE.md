# Compute Runtime

Stateful event processors that run on the mesh. The `MeshDaemon` trait defines the processing contract. The runtime handles causal chain production, horizon tracking, snapshot packaging, capability-based placement, and 6-phase migration.

## MeshDaemon Trait

The core abstraction for event processors. Daemons consume causal events and produce output payloads. The runtime wraps outputs in `CausalLink`s automatically.

```rust
pub trait MeshDaemon: Send + Sync {
    fn name(&self) -> &str;
    fn requirements(&self) -> CapabilityFilter;
    fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError>;
    fn snapshot(&self) -> Option<Bytes>;           // None for stateless daemons
    fn restore(&mut self, state: Bytes) -> Result<(), DaemonError>;
}
```

**Design constraints:**
- `process()` must complete in microseconds -- heavy work should be deferred to background tasks
- All methods are synchronous (no async) for WASM compatibility
- Input/output are `Bytes` -- maps cleanly to WASM linear memory
- No generics or associated types

## Daemon Host

`DaemonHost` manages the lifecycle of a daemon instance: spawning, feeding events, collecting output, and coordinating migration.

The host wraps a `MeshDaemon` with:
- A `CausalChainBuilder` that automatically chains output events
- Horizon tracking (what the daemon has observed)
- Stats collection (`DaemonStats`)

## Daemon Registry

`DaemonRegistry` tracks all locally-running daemons. Lookup by origin hash or name. Used by the scheduler to know what's running where.

## Capability-Based Placement

`Scheduler` decides where to place daemons based on capability requirements.

```rust
pub struct PlacementDecision {
    pub target_node: u64,
    pub reason: PlacementReason,
}

pub enum PlacementReason {
    CapabilityMatch,       // Node has required capabilities
    AffinityMatch,         // Node has affinity tags
    LoadBalance,           // Least-loaded node with required caps
    Migration,             // Migrating from overloaded node
}
```

The `Scheduler` (`compute/scheduler.rs`) queries the `CapabilityIndex` from the behavior plane to find nodes matching a daemon's `requirements()` and ranks them with `StandardPlacement` — the default scorer combining capability match, load, anti-affinity, resource fit, and proximity.

### Daemon capability authoring

Each `MeshDaemon` exposes legacy placement requirements via `requirements() -> CapabilityFilter`, and v2 placement capabilities via `required_capabilities()` / `optional_capabilities()` (both `CapabilitySet`). The runtime publishes the required + optional sets as part of the daemon's identity-bound announcement so the placement scheduler — and any custom filter — can consult them. Bindings expose the same hook through their daemon-caps dispatcher (`net_compute_set_daemon_caps_dispatcher` at the C ABI; the equivalent Python / TS / Go callback during factory registration).

### Custom placement-filter callbacks

When the built-in axes don't fit a placement rule, plug a host-language predicate into `StandardPlacement.custom_filter_id` — the scheduler calls back per candidate, weighting your verdict alongside its native axes. Same shape across every binding:

- **Rust SDK**: `placement_filter_from_fn(...)` returns a `PlacementFilter` you wire into `StandardPlacement::with_custom_filter_id(id)`.
- **TS / Python / Go**: `placementFilterFromFn` / `placement_filter_from_fn` / `PlacementFilterFromFn` — same surface, host closure receives the candidate's `(tags, metadata)` and returns a boolean.
- **C ABI**: `net_compute_set_placement_filter_dispatcher(fn)` installs the dispatcher (one-shot, after-which `net_compute_register_placement_filter(mesh_arc, id_ptr, id_len)` registers per-id callbacks).

Predicates authored via the substrate's `Predicate` AST evaluate identically in every binding, so a `placement_filter_from_fn` closure that wraps `evaluate_predicate(pred, cand.tags, cand.metadata)` produces the same result whether the daemon factory ships in TS, Python, Go, or Rust.

## 6-Phase Migration

Migration moves a daemon between nodes while preserving causal chain continuity. The process is a strict state machine:

```
Snapshot -> Transfer -> Restore -> Replay -> Cutover -> Complete
```

| Phase | What happens |
|-------|-------------|
| **Snapshot** | Take `StateSnapshot` on source node (daemon state + chain head + horizon) |
| **Transfer** | Send snapshot to target node via `SUBPROTOCOL_MIGRATION` (0x0500), chunked if needed |
| **Restore** | Reassemble chunks, resolve local `DaemonFactoryRegistry` entry, call `DaemonHost::from_snapshot()` and register the daemon on target. Target starts buffering in-flight events. |
| **Replay** | Target replays buffered events in strict sequence order from source, drains to daemon |
| **Cutover** | Source stops accepting writes; routing switches so new events go to the target. Source does not tear down the daemon yet. |
| **Complete** | Source unregisters the daemon from its local registry; orchestrator emits `ActivateTarget`; target calls `activate()`, drains remaining events, replies with `ActivateAck`; orchestrator removes the migration record |

Phase transitions are validated -- calling `set_snapshot()` in the wrong phase returns `MigrationError::WrongPhase`. The snapshot's `origin_hash` is verified against the daemon being migrated.

The daemon goes on working at its source until the cutover, and callers get its outputs from there as before. Its host logs the events it processes after the snapshot. At the cutover the source stops it, and the target replays the logged events onto the restored state; their outputs are dropped, since the source has sent them. So `process()` has to lead to the same state when it gets the same events again. Events are placed by their position after the snapshot, not by their own sequence, which counts one sender's events.

Channels that the daemon subscribes to or leaves through `DaemonRuntime` during the move are logged with the events, and the target brings the publishers in line when it goes live. Before the source stops the daemon, it has the target join the channels that were added, and waits up to ten seconds for that, so that nothing published meanwhile is missed. A target or orchestrator that runs version 0.50 or older does not do this: it joins when the daemon is live there.

If the target could not reach the daemon's state that way, the source refuses the cutover: the migration fails and the daemon stays where it was. That happens when more than 64 MiB of events (`max_log_bytes`, see [Large daemons](#large-daemons)) or a single event of more than that arrived during the move, when an event over 7,000 bytes arrived and the target or the orchestrator runs version 0.50 or older, when a standby group replaced the daemon's state meanwhile, or when events arrived and the target runs a version that cannot replay them.

### Migration Orchestrator

`MigrationOrchestrator` coordinates the full 6-phase lifecycle from a controller node (which may be the source, target, or a third party). It tracks in-flight migrations, manages phase transitions, and produces outbound messages for the source and target handlers.

#### Who may orchestrate

`TakeSnapshot` is the message that *establishes* the orchestrator binding for a daemon. Every later message is accepted only from the one participant that sends it, as recorded earlier in the migration. The target learns who the source is from the orchestrator, once it has restored the daemon, and replays events from that node only. But the first message has nothing to check against — so the source decides by policy. The target's first message is a chunk of the snapshot, and there the daemon decides: see "What a target accepts" below.

Handling `TakeSnapshot` is a privileged operation: the source snapshots the named daemon, returns the chunks to the sender, and — when identity transport is enabled — seals the daemon's private Ed25519 seed to whatever `target_node` the *sender* named. Mesh admission is not a sufficient boundary for that, so `MigrationOrchestratorPolicy` gates it:

| Variant | Accepts `TakeSnapshot` from |
|---|---|
| `LocalOnly` (default) | this node only |
| `Allowlist(nodes)` | this node plus the named nodes |
| `AnyAdmittedPeer` | any peer that completed the handshake |

The default is fail-closed, so a **cross-node migration requires the source to name its orchestrator**:

```rust
runtime.set_migration_orchestrator_policy(
    MigrationOrchestratorPolicy::allowlist([control_plane_node]),
)?;
```

Call it before `DaemonRuntime::start()`; the policy is captured when the subprotocol handler is installed, and setting it later returns an error rather than silently not applying. A refused request gets a `MigrationFailed` reply naming the reason, so a misconfigured orchestrator fails loudly instead of timing out.

An empty allowlist means "no remote orchestrators", not "all" — the unconfigured case never widens access. `AnyAdmittedPeer` restores the pre-0.35 behaviour and is defensible only where the PSK is held exclusively by trusted operators.

**What a target accepts.** The source signs the snapshot with the daemon's own key, and the signature names the target and the orchestrator. The target takes a snapshot only if

- it expects the daemon (`expect_migration`, `register_migration_target_identity`), and
- the daemon has signed it for this target and for the node that delivers it, no more than ten minutes from the time on the target's clock, and
- the target has not restored this very snapshot before.

Anything else is refused before a byte of it is kept. An older source does not sign, or (version 0.50) does not say when, and an orchestrator that runs 0.50 passes the snapshot on without its date. A source that runs the daemon without its private key does not sign either. A target takes these snapshots only from an orchestrator that it has named itself, in its own `MigrationOrchestratorPolicy` or with `DaemonFactoryRegistry::bind_expected_orchestrator`. So upgrade sources and orchestrators before targets, or name the orchestrator on both.

The clocks of the source and the target must agree to within ten minutes, less the time that the move waits for its first chunk. A target remembers each snapshot it has restored until the snapshot is too old to be taken. With a `chunk_dir` (see [Large daemons](#large-daemons)) it writes this to a file `restored` there before it answers the restore, for daemons of any size, and so knows it after a restart too. Without one it is only in memory: for ten minutes at most, a restarted target that expects the daemon again could take the snapshot of an earlier migration once more from the node that orchestrated it.

If the file cannot be written, the migration fails and the daemon stays at its source. If it is there and cannot be read, the target takes no daemon for ten minutes, as any snapshot may be one that it has restored. The same goes for a target that has restored 10,000 daemons within those minutes, until some of the records have expired.

This is a deployment control, not a transferable authority: it cannot express delegation, expiry, or per-daemon scope. An issuer-signed migration entitlement binding subject, source origin, target, permitted phases and validity remains the complete design.

```
                  ┌─────────────────────────┐
                  │  MigrationOrchestrator   │
                  │  (controller node)       │
                  └────────┬────────────────┘
                           │
              MigrationMessage (0x0500)
                           │
            ┌──────────────┼──────────────┐
            ▼                             ▼
┌───────────────────────┐     ┌───────────────────────┐
│ MigrationSourceHandler│     │ MigrationTargetHandler │
│ (source node)         │     │ (target node)          │
│                       │     │                        │
│ snapshot() ──────────────────> restore()             │
│ on_cutover() ────────────────> replay_from()         │
│                       │     │ activate()             │
│ cleanup()             │     │                        │
└───────────────────────┘     └────────────────────────┘
```

**Auto-target selection:** `start_migration_auto()` uses the `Scheduler` to find the best migration-capable target by querying the `CapabilityIndex` for nodes advertising `subprotocol:0x0500`.

### Source Handler

`MigrationSourceHandler` manages the source node's role:
- Takes a snapshot of the local daemon
- Has the daemon's host log the events it processes from then on, and hands them over at cutover
- Stops accepting writes at cutover
- Unregisters the daemon after cleanup

### Target Handler

`MigrationTargetHandler` manages the target node's role:
- Restores a daemon from a snapshot via `DaemonHost::from_snapshot()`, using a factory + keypair + config resolved from a local `DaemonFactoryRegistry`
- Replays buffered events in strict sequence order (uses `BTreeMap` for out-of-order arrival handling)
- Activates as the authoritative copy after cutover

### DaemonFactoryRegistry

`DaemonHost::from_snapshot()` needs a freshly constructed daemon instance plus the daemon's `EntityKeypair` and host config. Neither can cross the wire (closures aren't serializable; key transfer is a separate security problem). The `DaemonFactoryRegistry` on each potential target resolves `origin_hash → {factory, keypair, config}` locally when a `SnapshotReady` arrives. Entries are consumed on `take()` so double-restore surfaces loudly instead of silently re-initialising state. Construct the handler with `MigrationTargetHandler::new_with_factories(registry, factories)` to enable auto-restore; `::new(registry)` keeps the registry empty for source-only nodes.

### Migration Wire Protocol

10 message types over `SUBPROTOCOL_MIGRATION` (0x0500):

| Message | Direction | Purpose |
|---------|-----------|---------|
| `TakeSnapshot` | Orchestrator → Source | Request snapshot |
| `SnapshotReady` | Source → Orchestrator → Target | Snapshot data (chunked for large snapshots) |
| `SnapshotByRef` | Source → Orchestrator → Target | Instead of `SnapshotReady` over 64 MiB: what to fetch from the source |
| `SnapshotProgress` | Source or Target → Orchestrator | A large snapshot or log has come further |
| `RestoreComplete` | Target → Orchestrator | Daemon restored |
| `BufferedEvents` | Orchestrator → Target | Events to replay |
| `ReplayComplete` | Target → Orchestrator | Replay done |
| `CutoverNotify` | Orchestrator → Source | Stop writes |
| `LogByRef` | Source → Target | Instead of the last events if they are over 64 MiB: what to fetch from the source |
| `CleanupComplete` | Source → Orchestrator | Source cleaned up |
| `ActivateTarget` | Orchestrator → Target | Go live — drain remaining events and become authoritative |
| `ActivateAck` | Target → Orchestrator | Activation complete; migration terminus |
| `MigrationFailed` | Any → All | Abort |

### Snapshot Chunking

Snapshots larger than 7,000 bytes (fitting within the 8,192-byte MTU) are automatically chunked into multiple `SnapshotReady` messages. Each carries `chunk_index: u32` and `total_chunks: u32` metadata. The `SnapshotReassembler` on the receiving side collects chunks keyed by `(daemon_origin, seq_through)` and reassembles them in order. Chunks from different snapshot generations cannot be mixed.

### Transfer Limits

| Constraint | Limit | Source |
|---|---|---|
| `MAX_SNAPSHOT_CHUNK_SIZE` | 7,000 bytes per chunk | Wire overhead + 8,192-byte MTU |
| `MAX_SNAPSHOT_SIZE` | 64 MiB | The most that is sent in messages, and the default of `max_snapshot_bytes` |
| `MAX_LARGE_SNAPSHOT_SIZE` | 4 GiB | The most that `max_snapshot_bytes` can be set to |

A snapshot larger than the target accepts is refused at the source with `MigrationError::SnapshotTooLarge`, before anything is sent.

### Large daemons

A daemon with more than 64 MiB of state can move if the operators of both nodes allow it, with `DaemonRuntime::set_migration_limits` before `start()`:

| Limit | Default | What it is |
|---|---|---|
| `max_snapshot_bytes` | 64 MiB | The largest snapshot this node accepts, up to 4 GiB |
| `max_inflight_bytes` | one full snapshot | The most that all large snapshots on their way to this node add up to |
| `max_log_bytes` | 64 MiB | The most that the log of what a daemon does during its move may take, up to 4 GiB. The smaller of the source's and the target's counts |
| `chunk_dir` | none | A directory for the moves of one node alone. Large moves need it on the source and on the target. A target also records there which snapshots it has restored |

The bindings have the same method (`setMigrationLimits`, `set_migration_limits`, `SetMigrationLimits`, `net_compute_runtime_set_migration_limits`). It needs the `dataforts` feature on both nodes.

The source writes such a snapshot to `chunk_dir` in encrypted chunks of 4 MiB, and the target fetches them from there. The key is random for each snapshot and sealed to the target, so another peer that learns the hash of a chunk reads only ciphertext. The daemon signs what is to be fetched, for this target and this orchestrator, and the target checks that and its limits before it reserves or fetches anything.

- The source has to have a session with the target that the source opened, because it needs the target's key. The daemon has to run with its private key.
- The disk of each node needs room for the state, and for the log if that is allowed to be large.
- The chunks are deleted when the daemon is live on the target. After a move that failed they stay for ten minutes: if the daemon has not changed, the next attempt fetches only what is missing.
- The daemon stands still from the cutover until the target has fetched and replayed the log.

Without more, a move needs the size of the state again in memory at each end. A daemon that cannot afford that implements `MeshDaemon::write_snapshot` and `restore_from`, and is never asked for all of a large state at once. In the bindings these are `snapshotChunk` and `restoreChunk` (`snapshot_chunk` and `restore_chunk` in Python, `DaemonChunkSnapshotter` and `DaemonChunkRestorer` in Go), which give and take a piece at a time. The daemon processes nothing while it writes, which for a large state is as long as the disk takes. One that knows about how large it is should say so in `snapshot_size_hint` (Rust), so that a move which the target would refuse does not cost it a snapshot.

### Capability Advertisement

Nodes advertise migration support through the capability graph. `SubprotocolRegistry::enrich_capabilities()` injects `subprotocol:0x0500` into the node's `CapabilitySet`, which is broadcast via `CapabilityAnnouncement`. The `Scheduler` queries the `CapabilityIndex` for this tag when finding migration targets, combined with the daemon's own capability requirements.

### Superposition

During migration, a `SuperpositionState` tracks the entity's observational phase. The entity exists on both nodes briefly during replay, then collapses to the target at cutover. See [CONTINUITY.md](CONTINUITY.md) for details.

### What this enables: immortal daemons

With all six phases wired over the subprotocol, a daemon's *worldline* — its causal chain and entity identity — survives the host node going away. The orchestrator fires `start_migration(origin, source, target)` once; every subsequent step (snapshot, reassembly, restore, buffered-event drain, replay, cutover, source cleanup, target activation) chains autonomously through `SUBPROTOCOL_MIGRATION` messages. No human in the loop, no hand-off script, no per-migration state outside the nodes themselves.

**What the daemon keeps across a move:**

- **`EntityId`** — the ed25519 public key is part of the snapshot. Clients addressing the daemon by origin don't notice the move.
- **Causal-chain sequence.** The target resumes at `snapshot.through_seq + 1`. Events produced before cutover and events produced after cutover form a single contiguous chain; observers can verify continuity via `CausalLink.parent_hash`.
- **Observed horizon.** `StateSnapshot.horizon` is preserved in memory on the source but not carried across the wire today — the compact snapshot format omits it, so the target reconstructs a fresh horizon on restore. Good enough for current workloads; worth tightening if cross-entity causal reasoning becomes load-bearing.
- **In-flight events.** Events that the source processed while the migration was flying are logged there, shipped to the target in `BufferedEvents`, and replayed in the same order. Nothing is dropped.
- **Routing.** Peers reach the daemon by its `origin_hash`, which didn't change. The routing plane (`SUBPROTOCOL_MIGRATION` cleanup on the source + the target's existing session plumbing) is the only thing that needs to update, and it does.

**What "immortal" does not cover:**

- **Host crash before `SnapshotReady`.** If the source dies before it produces a snapshot the orchestrator can forward, there is no state to migrate. `ReplicaGroup` / `StandbyGroup` are the answer for workloads that cannot tolerate this — they keep a warm copy running.
- **Keypair transport.** The target's `DaemonFactoryRegistry` must already carry the daemon's `EntityKeypair` — today that's an out-of-band provisioning step, intentionally out of scope for this subprotocol. Treating the private key as sensitive, and moving it from source to target securely at migration time, is a separate security problem.
- **Byzantine orchestrators.** A malicious orchestrator could instruct targets to drop the daemon (`MigrationFailed`) or redirect to an attacker-controlled node. Orchestrator trust is a deployment concern, not a protocol guarantee. What *is* enforced is which nodes may become the orchestrator in the first place: see "Who may orchestrate" below.

**How this composes with the group types:**

- `ReplicaGroup` scales a *stateless* daemon horizontally; migration is unnecessary because any replica can be re-spawned deterministically from `group_seed + index`.
- `StandbyGroup` keeps a *stateful* daemon fault-tolerant; on failure of the active, a standby promotes and replays buffered events using the **same** `BufferedEvents` machinery migration uses. Migration is what makes standby promotion safe against an active node that's still alive (a drain-and-hand-off), and standby is what makes it safe against an active that just crashed.
- `ForkGroup` creates divergent lineages from a common parent; migration moves a single lineage, but the fork parent's `ContinuityProof` is still verifiable across the move because the pre-fork chain head rides inside `StateSnapshot.chain_link`.

The coverage end-to-end is `tests/migration_integration.rs` (single-chunk and multi-chunk lifecycle via a mock message pump, plus `test_regression_*` cases for no-factory / corrupt-snapshot / retry-idempotency / activate-without-restore) and `tests/three_node_integration.rs::test_migration_full_lifecycle_over_wire` (three nodes, real encrypted UDP, full 6-phase chain).

## Replica Groups

Where migration moves a daemon 1:1, `ReplicaGroup` replicates a daemon 1:N. Each replica is a normal `DaemonHost` registered in the `DaemonRegistry` — the group is a coordination overlay, not a new runtime concept.

**Identity is deterministic.** Replica keypairs derive from `group_seed + index` via BLAKE2s-MAC (keyed with `"net-replica-v1"`), following the same cryptographic KDF pattern as `EntityId` derivation. The same index always produces the same keypair, making replacement idempotent — a failed replica re-spawns with the same origin_hash on a different node, no migration needed.

**Routing is load-balanced.** For stateless or explicitly key-partitioned daemons, each replica is an `Endpoint` in an internal `LoadBalancer`. `route_event()` returns the `origin_hash` of the selected replica for delivery via `DaemonRegistry::deliver()`. Stateful daemons that need consistent state should use `StandbyGroup` (active-passive) instead, or use `ConsistentHash` strategy for sticky routing by key.

**Health is group-level.** The group is alive as long as at least one replica is healthy. `ReplicaGroupHealth::Degraded { healthy, total }` reports partial availability. On node failure, `on_node_failure()` marks affected replicas unhealthy, re-derives the same keypair, places on a new node, and re-spawns. On recovery, `on_node_recovery()` re-marks them healthy.

**Scaling is deterministic.** `scale_to(n)` adds replicas at the next index or removes the highest-index ones. Because keypairs derive from `group_seed + index`, the identity of each replica is fixed by its position — no coordination needed.

```
ReplicaGroup (group_id: 0xABCD, seed: [...])
├── Replica 0: origin_hash=0x1234, node=0xAAAA, healthy
├── Replica 1: origin_hash=0x5678, node=0xBBBB, healthy
└── Replica 2: origin_hash=0x9ABC, node=0xCCCC, healthy
                    │
                    ▼
              LoadBalancer
         (RoundRobin / LeastConn / ...)
                    │
                    ▼
           DaemonRegistry::deliver(selected_origin_hash, event)
```

Both `ReplicaGroup` and `ForkGroup` (below) delegate to a shared `GroupCoordinator` for load balancing, health tracking, member management, and routing. The coordinator is an internal primitive — the two group types own it and expose their own APIs.

`SUBPROTOCOL_REPLICA_GROUP` (0x0900) is reserved for future cross-node group coordination (membership announcements, coordinated scaling). The current implementation operates as a local coordinator — all cross-node communication uses existing primitives.

## Fork Groups

Where replicas are interchangeable copies with deterministic seed-derived identities, forks are independent entities with cryptographically documented lineage. A `ForkGroup` creates N daemons forked from a common parent at a specific point in its causal chain.

**Lineage is verifiable.** Each fork gets a `ForkRecord` with a sentinel hash: `parent_hash = xxh3(original_origin ++ fork_seq ++ "fork")`. Any node on the mesh can verify the fork by recomputing the sentinel. The fork record is created by `fork_entity()` from the continuity layer.

**Identity is stored, not derived.** Unlike replicas (where keypairs derive deterministically from a seed), fork keypairs are generated randomly by `fork_entity()` and then stored for recovery. On node failure, the fork is re-created from the stored keypair secret — same `origin_hash`, same `ForkRecord`, fresh daemon and chain.

**The chain documents the fork.** `DaemonHost::from_fork()` creates a host with a `CausalChainBuilder` whose genesis link carries the fork sentinel as `parent_hash`. Events produced by the fork chain back through this genesis to the parent's chain at the fork point.

**Keypair secrets are stored for recovery.** Unlike replicas (deterministic from seed), fork keypairs are generated randomly by `fork_entity()`. The `ForkGroup` stores each fork's 32-byte secret in `ForkInfo::keypair_secret` so `on_node_failure()` can re-create the same identity on a new node. The secret lives in memory for the lifetime of the `ForkGroup`. It is not persisted to disk, not transmitted over the wire, and not accessible through any public API. If the coordinator process itself dies, the secrets are lost and the forks cannot be identity-recovered — they would need to be re-forked as new entities. Applications that need durable fork identity should persist the secret bytes externally (this is an application concern, not a protocol one).

**Scaling works like replicas.** `scale_to(n)` adds new forks from the same parent at the same `fork_seq`, or removes the highest-index ones. Each new fork gets its own random keypair and `ForkRecord`.

```
ForkGroup (parent: 0xAAAA, fork_seq: 100)
├── Fork 0: origin=0x1234, sentinel=xxh3(0xAAAA||100||"fork"), node=0xBBBB
├── Fork 1: origin=0x5678, sentinel=xxh3(0xAAAA||100||"fork"), node=0xCCCC
└── Fork 2: origin=0x9ABC, sentinel=xxh3(0xAAAA||100||"fork"), node=0xDDDD
                    │
                    ▼
              LoadBalancer
                    │
                    ▼
           DaemonRegistry::deliver(selected_origin_hash, event)
```

**Replicas vs Forks:**

| | Replicas | Forks |
|---|---|---|
| Identity | Deterministic from seed | Random, stored for recovery |
| Lineage | None | `ForkRecord` with verifiable sentinel |
| Members | Interchangeable | Independent, divergent |
| Recovery | Re-derive same keypair | Re-create from stored secret |
| Chain genesis | Normal genesis | Fork genesis with sentinel `parent_hash` |
| Use case | Horizontal scale, LB | Fan-out, A/B, specialization |

**Composability with migration.** Forks are normal daemons in the `DaemonRegistry`. MIKOSHI can migrate a fork to another node — the migration system doesn't know or care that the daemon is a fork. The causal chain and fork lineage travel with the snapshot.

## Standby Groups

For stateful daemons that need fault tolerance without duplicate compute, `StandbyGroup` implements active-passive replication. One member processes events. The others hold readiness to promote. No duplicate event processing — standbys consume memory but zero compute.

**The active processes, standbys wait.** Events route exclusively to the active via `active_origin()`. Standbys are registered in the `DaemonRegistry` with their own identity but receive no events. Who feeds the replay buffer depends on the layer:

- **SDK `StandbyGroup` (`net_sdk::groups`).** Each successful `DaemonRuntime::deliver()` to the active is buffered automatically: the group installs a post-delivery observer on the active origin and re-points it on promote. Do not also call `on_event_delivered()` — the buffer does not dedup, so a manual call replays each event twice.
- **Core `StandbyGroup`.** `DaemonRegistry::deliver()` installs no delivery observer, so a caller using the core group directly must call `on_event_delivered()` after each successful delivery to the active. Omitting it leaves the buffer empty and loses the gap on promotion.

**Sync is snapshot-based.** `sync_standbys()` snapshots the active daemon, records `synced_through` for each standby, and clears the event buffer. The protocol tracks the sequence each standby is synced to. Persistence of snapshot bytes to disk is an application concern — the protocol provides the bytes and the bookkeeping.

**Promotion replays the gap.** On active failure, `promote()` picks the standby with the highest `synced_through` and replays buffered events (same mechanism as MIKOSHI's replay phase). The gap between "last sync" and "failure" is exactly the buffered events.

```
StandbyGroup (group_id: 0xABCD)
├── Member 0 [ACTIVE]:  origin=0x1234, processing events, synced_through=100
├── Member 1 [STANDBY]: origin=0x5678, idle, synced_through=100
└── Member 2 [STANDBY]: origin=0x9ABC, idle, synced_through=100

Active fails → promote Member 1:
├── Member 0 [STANDBY]: marked unhealthy
├── Member 1 [ACTIVE]:  replayed 3 buffered events, now at seq 103
└── Member 2 [STANDBY]: synced_through=100 (will re-sync from new active)
```

**Protocol vs application responsibilities:**

| Protocol (StandbyGroup) | Application |
|---|---|
| Active/standby role tracking | When to call `sync_standbys()` |
| Event buffering for replay | Persisting snapshots to disk |
| Promotion on failure | Consistency verification |
| Standby re-placement | Eventual consistency for durable storage |
| Deterministic identity | Snapshot frequency policy |

## Group Comparison

| | ReplicaGroup | ForkGroup | StandbyGroup |
|---|---|---|---|
| **Members** | Interchangeable | Independent, divergent | 1 active, N-1 passive |
| **Event routing** | LB to any member | LB to any fork | Always to active only |
| **Compute cost** | 1x (per event) | 1x (per event, per fork) | 1x (active only) |
| **State** | Stateless | Stateless | Stateful |
| **Identity** | Deterministic from seed | Random, stored | Deterministic from seed |
| **Lineage** | None | ForkRecord with sentinel | None |
| **Recovery** | Re-derive keypair | Re-create from stored secret | Promote standby + replay |
| **Use case** | Horizontal scale | Fan-out, A/B | Fault-tolerant stateful |

All three group types share `GroupCoordinator` for member management, health tracking, and placement. All three compose with MIKOSHI — any member of any group is a normal daemon that can be individually migrated.

## Capability Discovery

Migration and groups use the capability graph differently.

**Migration** requires capability-level discovery. A node that supports migration announces `subprotocol:0x0500` via `SubprotocolRegistry::enrich_capabilities()`. The `Scheduler` queries the `CapabilityIndex` for this tag when finding migration targets. Without this announcement, target discovery is impossible. This is wired up — see [Capability Advertisement](#capability-advertisement) above.

**Groups** do not require group-level capability discovery. Replica, fork, and standby groups place members using the daemon's own `CapabilityFilter` (GPU, memory, tools, tags) — the same query path any daemon uses for placement. The group coordinator is a local primitive; it doesn't need to ask the mesh "who can run a replica group?" because it places replicas the same way it would place a single daemon.

`SUBPROTOCOL_REPLICA_GROUP` (0x0900) is reserved but **intentionally not registered** in `SubprotocolRegistry::with_defaults()`. The current groups operate as local coordinators — all cross-node communication uses existing primitives (capability queries, failure detection, placement). The day cross-node group coordination is needed (distributed membership announcements, remote `scale_to()`, coordinated failover where the group coordinator itself migrates between nodes), 0x0900 gets registered, nodes start announcing the tag, and the `Scheduler` gains group-aware discovery. Until then, the reservation holds the ID space without polluting the capability graph with tags no one queries.

## Source Files

| File | Purpose |
|------|---------|
| `compute/daemon.rs` | `MeshDaemon` trait, `DaemonError` |
| `compute/host.rs` | `DaemonHost`, lifecycle management, `from_snapshot()` restore, `from_fork()` |
| `compute/migration.rs` | `MigrationState`, `MigrationPhase`, 6-phase state machine |
| `compute/orchestrator.rs` | `MigrationOrchestrator`, `MigrationMessage` wire protocol, snapshot chunking, `SnapshotReassembler` |
| `compute/migration_source.rs` | `MigrationSourceHandler`, source-side snapshot/buffer/cutover/cleanup |
| `compute/migration_target.rs` | `MigrationTargetHandler`, target-side restore/replay/activate |
| `compute/group_coord.rs` | `GroupCoordinator`, shared LB/health/routing for replica and fork groups |
| `compute/replica_group.rs` | `ReplicaGroup`, N-way replication with deterministic identity |
| `compute/fork_group.rs` | `ForkGroup`, N-way forking with verifiable lineage and stored keypairs |
| `compute/standby_group.rs` | `StandbyGroup`, active-passive stateful replication with snapshot sync |
| `compute/registry.rs` | `DaemonRegistry`, local daemon tracking |
| `compute/scheduler.rs` | `Scheduler`, `PlacementDecision`, capability-based placement, `find_migration_targets()`, `place_migration()` |
| `subprotocol/migration_handler.rs` | `MigrationSubprotocolHandler`, message dispatch to orchestrator/source/target |
