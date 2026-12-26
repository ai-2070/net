---
title: Continuity and Migration
description: Daemons that survive node failures are the whole point of the runtime, and continuity is the layer that makes survival meaningful.
---

# Continuity and Migration

Daemons that survive node failures are the whole point of the runtime, and continuity is the layer that makes survival meaningful. A daemon migrating from one node to another isn't just "the same code running somewhere else" — its identity, its causal chain, its observed history, and the events in flight at the moment of cutover all have to travel with it. Continuity is the protocol that gets that right.

This guide covers the three patterns: migrating a single daemon (planned moves and graceful drains), promoting a standby (failure recovery for stateful daemons), and forking off a new lineage (deliberate divergence with a verifiable lineage back to the parent).

## Migration: moving a live daemon

The migration protocol is a strict six-phase state machine: snapshot, transfer, restore, replay, cutover, complete. Each phase has explicit start and end conditions, the events in flight during the move are buffered and replayed in order, and the daemon's identity stays bound to its keypair across the whole process.

```rust
use net::adapter::net::compute::{DaemonRegistry, MigrationOrchestrator};

let orchestrator = MigrationOrchestrator::new(daemon_registry.clone(), local_node_id);

// Synchronous — returns the ordered batch of `MigrationMessage`s to
// hand to the transport. As replies arrive the orchestrator advances
// the state machine.
let messages = orchestrator.start_migration(
    daemon_origin_hash,
    source_node_id,
    target_node_id,
)?;
```

`MigrationOrchestrator` is the core crate's state machine, and only Rust exposes it
directly. Applications in every language, Rust included, normally start a migration
through the daemon runtime, which drives the orchestrator and hands back a handle; see
[Watching it happen](#watching-it-happen).

Once started, the orchestrator drives every step. The source node snapshots the daemon (state plus causal chain head plus observed horizon); the target restores from the snapshot using a local `DaemonFactoryRegistry` that knows how to construct daemons of this kind; the daemon goes on answering its callers on the source, which logs the events it processes and ships them to the target via `BufferedEvents`; the target replays them in the same order and drops the outputs; routing flips at cutover; the source cleans up.

### Watching it happen

The SDK hands back handles rather than making you poll the registry. The target
declares the incoming daemon first, then the driving node starts the move through its
runtime and watches the returned handle:

```rust
// Target node, before the move: accept `origin_hash` for the "counter" kind.
target_runtime.expect_migration("counter", origin_hash, DaemonHostConfig::default())?;

// Driving node: start the move, read the phase, wait with a bound.
let migration = runtime
    .start_migration(origin_hash, source_node_id, target_node_id)
    .await?;
println!("{:?}", migration.phase());
migration.wait_with_timeout(Duration::from_secs(30)).await?;
```

```typescript
// Target node, before the move: accept `originHash` for the "counter" kind.
targetRuntime.expectMigration('counter', originHash);

// Driving node: start the move, read the phase, wait with a bound.
const migration = await runtime.startMigration(
  originHash,
  sourceNodeId,
  targetNodeId,
);
console.log(migration.phase());
await migration.waitWithTimeout(30_000n);
```

```python
# Target node, before the move: accept `origin_hash` for the "counter" kind.
target_runtime.expect_migration("counter", origin_hash)

# Driving node: start the move, read the phase, wait with a bound.
migration = runtime.start_migration(origin_hash, source_node_id, target_node_id)
print(migration.phase())
migration.wait_with_timeout(30_000)
```

```go
// Target node, before the move: accept originHash for the "counter" kind.
if err := targetRt.ExpectMigration("counter", originHash, nil); err != nil {
    return err
}

// Driving node: start the move, read the phase, wait with a bound.
migration, err := rt.StartMigration(originHash, sourceNodeID, targetNodeID)
if err != nil {
    return err
}
defer migration.Close()
fmt.Println(migration.Phase())
if err := migration.WaitWithTimeout(30 * time.Second); err != nil {
    // Timed out (which aborts the orchestrator's record) or failed. After the
    // cutover a timeout does not roll the move back, so the daemon may already
    // run on the target: find where it lives before you retry.
    return err
}
```

| Handle            | What it gives you                                                                                                                    |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `DaemonHandle`    | `stats()` for the live counters, `snapshot()` for the current `StateSnapshot` (or `None` if the daemon doesn't snapshot)             |
| `MigrationHandle` | `phase()` for the current `MigrationPhase`, `wait()` to block until the move completes, `wait_with_timeout(d)` for a bounded version |

The table uses the Rust names. The other SDKs spell the bounded wait
`waitWithTimeout` (TypeScript, a bigint of milliseconds), `wait_with_timeout`
(Python, milliseconds) and `WaitWithTimeout` (Go, a `time.Duration`), and report
the phase as a lowercase string such as `"replay"` rather than a `MigrationPhase`
enum. Their daemon handles are thinner: TypeScript's has `stats()` but no
`snapshot()`, and Python's and Go's carry only the origin hash and entity id. In
those three, take a snapshot through the runtime's `snapshot(originHash)`
(`snapshot(origin_hash)` in Python, `Snapshot(originHash)` in Go).

In Rust, `wait()` consumes the handle — it's the end of that migration's story, so
there's nothing left to ask afterwards. Take `phase()` readings first if you
want progress. TypeScript and Python also offer `phases()`, and Go `Phases()`, which
yield each phase transition for progress display; use `wait()` (`Wait()` in Go), not
the last phase seen, as the success signal.

A migration that makes no progress for 60 seconds fails by itself. A daemon whose
`restore` takes longer than that needs a longer limit: pass `progress_timeout` in
`MigrationOpts` (Rust), `progressTimeoutMs` (TypeScript), `progress_timeout_ms`
(Python) or `ProgressTimeoutMs` (Go) to the call that takes options,
`start_migration_with` in Rust and Python, `startMigrationWith` in TypeScript and
`StartMigrationWith` in Go.

A daemon can move with up to 64 MiB of state. For more, up to 4 GiB, set the
migration limits on both runtimes before `start()`: a larger `max_snapshot_bytes` on
the target, and a `chunk_dir` on both, where encrypted chunks of the snapshot are
kept during the move. The method is `set_migration_limits` in Rust and Python,
`setMigrationLimits` in TypeScript and `SetMigrationLimits` in Go. A daemon that is
too busy for its events to fit in 64 MiB during the move needs a larger
`max_log_bytes` on both nodes too.

Set `chunk_dir` on a target also if it only takes small daemons. It then records there
which snapshots it has restored, and after a restart does not take one of the last ten
minutes again.

#### If the target crashes during the cutover

At the cutover the source stops the daemon, and the target goes live a moment later.
Until the target has said so, the source keeps the stopped daemon in memory, as a frozen
copy. If the target restarts and says that it does not have the daemon, the copy goes on
at the source by itself. It has every event up to the cutover. The migration fails, and
you can start it again.

A target that is silent may still have the daemon live, so the source does not start its
copy then. The migration ends with `OutcomeUnknown`. `frozen_daemons()` on the source
lists such copies, and `bring_back(origin_hash)` has one go on. Call it only if the target
is down and stays down, as it can otherwise start a second copy. A copy that nobody brings
back is dropped after an hour, or when the source's runtime is shut down.

What the target accepted after it went live is not in the frozen copy. It is lost if the
target crashes, as with any other daemon on a node that crashes.

TypeScript has `frozenDaemons()` and `bringBack(originHash)`, Python `frozen_daemons()` and
`bring_back(origin_hash)`, and Go `FrozenDaemons()` and `BringBack(originHash)`. The source,
the target and the orchestrator all need a version later than 0.50. The full
table of what a crash of each node does is in
[COMPUTE.md](https://github.com/ai-2070/net/blob/master/net/crates/net/docs/COMPUTE.md#if-a-node-crashes-in-the-handover).

An operator can also abort a migration in flight: `AdminEvent::KillMigration`
is the Deck-side proposal that cancels one by id (`IceCommands.killMigration` in
TypeScript, `IceCommands.kill_migration` in Python). See
[Deck](/docs/reference/deck).

The orchestrator can pick a target itself. `start_migration_auto` queries the capability index for migration-capable nodes that match the daemon's requirements, and returns the chosen target node id alongside the first batch of migration messages:

```rust
let (target_node_id, messages) = orchestrator.start_migration_auto(
    daemon_origin_hash,
    source_node_id,
    &scheduler,
    &daemon_filter,
)?;
```

Automatic target selection belongs to the core orchestrator, so it is Rust-only; the
daemon runtime in every SDK takes an explicit target node.

What survives a migration:

- **The daemon's identity.** The origin hash and entity id don't change, and by default the ed25519 keypair travels with the snapshot, sealed to the target node. Clients addressing the daemon by origin don't notice the move.
- **The causal chain.** The target resumes at `snapshot.through_seq + 1`. Events from before cutover and after cutover form one contiguous chain.
- **In-flight events.** Events that the source processed during the transfer are logged there, shipped to the target, and replayed in the same order. Nothing is dropped, provided that `process` leads to the same state when it gets the same events again. If the events cannot be handed over, for instance because they are more than 64 MiB and `max_log_bytes` allows no more, or because one is over 7,000 bytes and the target or the orchestrator runs version 0.50 or older, the migration fails and the daemon stays on the source.
- **Routing.** Peers reach the daemon by `origin_hash`, which doesn't change. The routing plane updates as part of cutover.

What doesn't survive a migration:

- **Host crash before snapshot.** If the source dies before producing a snapshot, there's nothing to migrate. The answer for workloads that can't tolerate this is a standby group.
- **An unprepared target, if you opt out of identity transport.** By default the runtime seals the daemon's ed25519 seed to the target node's X25519 key (an `IdentityEnvelope`) and ships it with the snapshot, so the migrated daemon can still sign. Start the migration with identity transport off (`start_migration_with`, `startMigrationWith`, `StartMigrationWith`) and a target that only called `expect_migration` has no keypair to restore with: the migration fails with an identity-transport error; it does not invent an identity. To migrate that way, the target must supply the daemon's keypair itself with `register_migration_target_identity` (`registerMigrationTargetIdentity` in TypeScript, `RegisterMigrationTargetIdentity` in Go). The migrated daemon can then do what that keypair can, and a public-only keypair cannot sign.

For most workloads — planned moves, load rebalancing, draining a node for maintenance — migration is what you want. It preserves the daemon completely and doesn't take it offline during the move.

## Standby groups: surviving an unplanned failure

When a source node crashes before a migration can run, there's no snapshot to ship. The right primitive for that case is a standby group: one daemon active, N − 1 standbys ready to promote.

```rust
use net_sdk::compute::DaemonRuntime;
use net_sdk::groups::{StandbyGroup, StandbyGroupConfig};
use net_sdk::DaemonHostConfig;

// A `kind` is a named daemon factory registered once on the runtime.
runtime.register_factory("stateful", || Box::new(StatefulDaemon::new()))?;

let group = StandbyGroup::spawn(&runtime, "stateful", StandbyGroupConfig {
    member_count: 3,
    group_seed: [0u8; 32],
    host_config: DaemonHostConfig::default(),
})?;
```

```typescript
import { StandbyGroup } from '@net-mesh/sdk';

// A `kind` is a named daemon factory registered once on the runtime.
runtime.registerFactory('stateful', () => new StatefulDaemon());

const group = await StandbyGroup.spawn(runtime, 'stateful', {
  memberCount: 3,
  groupSeed: Buffer.alloc(32),
});
```

```python
from net_sdk.groups import StandbyGroup

# A `kind` is a named daemon factory registered once on the runtime.
runtime.register_factory("stateful", StatefulDaemon)

group = StandbyGroup.spawn(runtime, "stateful", member_count=3, group_seed=bytes(32))
```

```go
// A kind is a named daemon factory registered once on the runtime.
err := rt.RegisterFactoryFunc("stateful", func() net.MeshDaemon {
    return NewStatefulDaemon()
})

group, err := net.NewStandbyGroup(rt, "stateful", net.StandbyGroupConfig{
    MemberCount: 3,
    GroupSeed:   make([]byte, 32),
})
```

How it works: the active daemon processes events normally. Periodically (`sync_standbys()`, which TypeScript spells `sync()` and Go `SyncStandbys()`, called by you or by a policy you wire up), the active produces a snapshot and ships it to each standby. The standbys apply the snapshot but don't run the daemon — they hold readiness. Between syncs, the group buffers the events the active processed; on failure, the standby that's furthest along replays the buffer and promotes.

The trade-off is straightforward. Standbys cost you memory (N − 1 copies of the daemon's state) but no compute (they don't process events). Promotion latency is bounded by the size of the buffered-event replay, which is bounded by the time since the last sync.

Standbys can reduce recovery time when heartbeat, snapshot, buffer, and routing
settings support the target. Measure the complete failure-detection and promotion
path in the deployment. For workloads with a looser recovery objective, migration
on a healthy node plus replay from a snapshot may require fewer reserved resources.

## Replica groups: scaling stateless daemons

Where standby groups are for stateful work, replica groups are for stateless work. A `ReplicaGroup` runs N identical copies of a daemon, each with a deterministic identity derived from the group seed plus an index, with load-balanced routing across them.

```rust
use net_sdk::groups::{ReplicaGroup, ReplicaGroupConfig};
use net_sdk::DaemonHostConfig;
use net::adapter::net::behavior::loadbalance::Strategy;

runtime.register_factory("worker", || Box::new(StatelessWorker::new()))?;

let group = ReplicaGroup::spawn(&runtime, "worker", ReplicaGroupConfig {
    replica_count: 5,
    group_seed: [0u8; 32],
    lb_strategy: Strategy::LeastConnections,
    host_config: DaemonHostConfig::default(),
})?;
```

```typescript
import { ReplicaGroup } from '@net-mesh/sdk';

runtime.registerFactory('worker', () => new StatelessWorker());

const group = await ReplicaGroup.spawn(runtime, 'worker', {
  replicaCount: 5,
  groupSeed: Buffer.alloc(32),
  lbStrategy: 'least-connections',
});
```

```python
from net_sdk.groups import ReplicaGroup

runtime.register_factory("worker", StatelessWorker)

group = ReplicaGroup.spawn(
    runtime, "worker",
    replica_count=5,
    group_seed=bytes(32),
    lb_strategy="least-connections",
)
```

```go
err := rt.RegisterFactoryFunc("worker", func() net.MeshDaemon {
    return &StatelessWorker{}
})

group, err := net.NewReplicaGroup(rt, "worker", net.ReplicaGroupConfig{
    ReplicaCount: 5,
    GroupSeed:    make([]byte, 32),
    LBStrategy:   net.StrategyLeastConns,
})
```

Recovery is automatic and coordination-free. When a node fails, the affected replica is re-spawned on a different node using the same `group_seed + index`, which produces the same keypair — so the replica's origin hash is unchanged, peers routing to it don't notice the move, and the load balancer's view repairs on the next health check.

The model only works for daemons that are _actually_ stateless. If your daemon's behavior depends on its own accumulated state, it isn't stateless, and a replica group will give you the wrong answers under failure. Use standby groups for that case, or — if the state is naturally partitioned by some key — use consistent-hash routing across replicas, where each replica owns a slice of the keyspace and re-derives its slice on recovery.

## Fork groups: deliberate divergence

Forking is the opposite of replication. Instead of N copies of the same daemon doing the same work, you make N independent daemons that share a common parent at a specific causal point and then evolve independently. Each fork has its own keypair, its own causal chain, and a verifiable lineage back to the parent:

```rust
use net_sdk::groups::{ForkGroup, ForkGroupConfig};
use net_sdk::DaemonHostConfig;
use net::adapter::net::behavior::loadbalance::Strategy;

runtime.register_factory("strategy", || Box::new(StrategyDaemon::new()))?;

let group = ForkGroup::fork(&runtime, "strategy", parent_origin, fork_seq,
                            ForkGroupConfig {
    fork_count: 3,
    lb_strategy: Strategy::RoundRobin,
    host_config: DaemonHostConfig::default(),
})?;
```

```typescript
import { ForkGroup } from '@net-mesh/sdk';

runtime.registerFactory('strategy', () => new StrategyDaemon());

const group = await ForkGroup.fork(runtime, 'strategy', parentOrigin, forkSeq, {
  forkCount: 3,
  lbStrategy: 'round-robin',
});
```

```python
from net_sdk.groups import ForkGroup

runtime.register_factory("strategy", StrategyDaemon)

group = ForkGroup.fork(
    runtime, "strategy", parent_origin, fork_seq,
    fork_count=3,
    lb_strategy="round-robin",
)
```

```go
err := rt.RegisterFactoryFunc("strategy", func() net.MeshDaemon {
    return NewStrategyDaemon()
})

group, err := net.NewForkGroup(rt, "strategy", parentOrigin, forkSeq,
    net.ForkGroupConfig{
        ForkCount:  3,
        LBStrategy: net.StrategyRoundRobin,
    })
```

Each fork records its lineage in a `ForkRecord` carrying a verifiable sentinel hash. The fork's chain starts with a genesis link whose `parent_hash` is the sentinel, so events from the fork chain back through the genesis to the parent's chain at the fork point. Any node on the mesh can verify the lineage by recomputing the sentinel. Every SDK's fork group runs that check across all of its forks with `verify_lineage()` (`verifyLineage()` in TypeScript, `VerifyLineage()` in Go).

The use cases for forking are deliberate divergence. A/B testing on the same workload. Multi-strategy execution where each fork tries a different approach. Experiments where you want to run several variants and keep their results separate but related. The fork lineage gives you the auditability ("this output came from this experiment branch from this parent"); the fork independence gives you the freedom to let each branch evolve.

## Continuity proofs

A `ContinuityProof` is a compact 40-byte structure that proves an entity's causal chain is intact over a sequence range without transferring the full log. It's a primitive that lets one node verify another node's chain claim cheaply. The continuity types in this section and the next two live in the core crate and only Rust exposes them; the TypeScript, Python and Go SDKs have no binding for them. In Rust:

```rust
use net::adapter::net::continuity::ContinuityProof;

// Extract a proof over the local chain (or build one field-by-field:
// origin_hash + from_seq + to_seq + from_hash + to_hash).
let proof = ContinuityProof::from_log(&log).expect("non-empty log");

// The receiver verifies it against its own copy of the log.
proof.verify_against(&remote_log)?;
```

`verify_against` walks the chain from `from_seq` to `to_seq`, recomputing each parent-hash link along the way; it returns `Ok(())` when the range is intact and a typed `ProofError` otherwise. Continuity proofs ride on a dedicated subprotocol; they're used in audit flows, in cross-node migration verification, and in any operation that needs a small structural witness without paying for the full log.

The companion type is `ContinuityStatus`, which an observer can use to describe what it sees:

- `Continuous` — chain is intact from genesis to head.
- `Forked` — the chain forked at some sequence; here are the original and the fork hashes.
- `Unverifiable` — there's a gap in observation; here's the last verified sequence and where the gap starts.
- `Migrated` — the entity moved between nodes; here's the migration point.

The four states are the vocabulary the continuity layer uses to talk about an entity's chain. Most application code doesn't reach for them directly — the runtime exposes them in failure logs, in the operator surface, and in tooling that needs to reason about chain health.

## Explicit discontinuity

When a chain breaks because of a node crash without a recent snapshot, data corruption, or conflicting events on different paths, the runtime creates a `ForkRecord`, marks the original chain as discontinued, and starts a new entity with documented lineage:

```rust
pub enum DiscontinuityReason {
    NodeCrash { last_snapshot_seq: u64 },
    ChainBreak(ChainError),
    ConflictingChains { seq: u64, hash_a: u64, hash_b: u64 },
    Corruption,
}
```

The fork record is signed by the entity that detected the discontinuity and broadcast on a dedicated subprotocol. Downstream observers see the new entity, see its lineage, and can decide for themselves whether to treat it as a continuation or as a fresh entity. There's no implicit recovery — the discontinuity is visible.

The discontinuity remains visible to observers. Workloads that cannot tolerate it should reduce its probability by taking snapshots more often, running a standby group, or replicating the underlying log.

## Superposition

There's one wrinkle in the migration model. During the replay and cutover phases, the daemon is in both places — the source is still buffering, the target is replaying, and both have valid claims to being "the daemon." The continuity layer represents this as a `SuperpositionState`:

```rust
pub enum SuperpositionPhase {
    Localized,       // Entity exists only on source (pre-snapshot).
    Spreading,       // Snapshot taken, target restoring; source authoritative.
    Superposed,      // Both nodes may hold the entity.
    ReadyToCollapse, // Target caught up; ready to collapse to one location.
    Collapsed,       // Routing switched to target; source draining.
    Resolved,        // Source cleaned up; back to a single location on target.
}
```

Observers can see the entity at both locations during `Superposed`. The superposition collapses to `Resolved` after cutover completes and the source cleans up. In practice you won't see this state in application code — the runtime handles the routing — but it's the model the protocol uses, and it's the right vocabulary for reasoning about what happens at the cutover instant.

The takeaway: in Net, "an entity exists" is a more nuanced statement than it sounds. During normal operation an entity is at one place. During migration it's at two for a bounded window. After a fork it's at multiple places forever. The continuity layer gives you the tools to ask all three questions precisely.
