---
title: Daemons and Placement
description: A daemon in Net is a long-running stateful event processor.
---

# Daemons and Placement

A daemon in Net is a long-running stateful event processor. You write a small piece of code that consumes events and produces events; the runtime handles where it runs, what it can see, when it gets migrated, and how it survives node failures. The whole point is to let you write the _what_ — the business logic — and leave the _where_ and _when_ to the system.

Daemons are how you turn the event bus from a transport into a substrate for distributed compute. Anything you'd otherwise build as "a service that subscribes to a queue and updates some state" is a daemon. The runtime gives you the placement, the failure handling, and the causal-continuity guarantees on top.

## The `MeshDaemon` trait

The contract for synchronous, WASM-friendly daemons is small. In Rust you implement five methods; in the other bindings a daemon is an object or type with the matching methods:

```rust
use net::adapter::net::compute::{MeshDaemon, DaemonError};
use net::adapter::net::behavior::CapabilityFilter;
use net::adapter::net::state::CausalEvent;
use bytes::Bytes;

struct CounterDaemon {
    count: u64,
}

impl MeshDaemon for CounterDaemon {
    fn name(&self) -> &str { "counter" }

    fn requirements(&self) -> CapabilityFilter {
        CapabilityFilter::default()  // No special placement needs
    }

    fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
        self.count += 1;
        Ok(vec![Bytes::from(format!("count={}", self.count))])
    }

    fn snapshot(&self) -> Option<Bytes> {
        Some(Bytes::from(self.count.to_le_bytes().to_vec()))
    }

    fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
        let bytes: [u8; 8] = state.get(..8)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| DaemonError::RestoreFailed(
                "expected 8-byte counter state".into()))?;
        self.count = u64::from_le_bytes(bytes);
        Ok(())
    }
}
```

```typescript
import type { CausalEvent, MeshDaemon } from '@net-mesh/sdk';

class CounterDaemon implements MeshDaemon {
  readonly name = 'counter';
  private count = 0n;

  process(_event: CausalEvent): Buffer[] {
    this.count += 1n;
    return [Buffer.from(`count=${this.count}`)];
  }

  snapshot(): Buffer {
    const state = Buffer.alloc(8);
    state.writeBigUInt64LE(this.count);
    return state;
  }

  restore(state: Buffer): void {
    if (state.length < 8) throw new Error('expected 8-byte counter state');
    this.count = state.readBigUInt64LE(0);
  }
}
```

```python
class CounterDaemon:
    name = "counter"

    def __init__(self) -> None:
        self.count = 0

    def process(self, event) -> list[bytes]:
        self.count += 1
        return [f"count={self.count}".encode()]

    def snapshot(self) -> bytes:
        return self.count.to_bytes(8, "little")

    def restore(self, state: bytes) -> None:
        if len(state) < 8:
            raise ValueError("expected 8-byte counter state")
        self.count = int.from_bytes(state[:8], "little")
```

```go
import (
    "encoding/binary"
    "errors"
    "fmt"

    net "github.com/ai-2070/net/go"
)

type counterDaemon struct {
    count uint64
}

// Process is the whole net.MeshDaemon interface.
func (d *counterDaemon) Process(_ net.CausalEvent) ([][]byte, error) {
    d.count++
    return [][]byte{[]byte(fmt.Sprintf("count=%d", d.count))}, nil
}

// Snapshot (net.DaemonSnapshotter) and Restore (net.DaemonRestorer) are optional.
func (d *counterDaemon) Snapshot() ([]byte, error) {
    return binary.LittleEndian.AppendUint64(nil, d.count), nil
}

func (d *counterDaemon) Restore(state []byte) error {
    if len(state) < 8 {
        return errors.New("expected 8-byte counter state")
    }
    d.count = binary.LittleEndian.Uint64(state)
    return nil
}
```

Five methods, four concerns:

- **`name()`** identifies the daemon in logs and metrics. Convention is module-style: `inference.scorer`, `audit.collector`.
- **`requirements()`** declares what kind of node the daemon needs. Capability filters here ("must have a GPU," "must be on tier=production") drive placement.
- **`process()`** is the hot path. Each event in, zero or more output payloads out. The runtime wraps your outputs in causal links automatically and publishes them on the daemon's output channel.
- **`snapshot()` and `restore()`** are the migration primitives. The runtime calls `snapshot` to capture state before a migration; `restore` rehydrates the state on the destination node. If your daemon is stateless, return `None` from `snapshot` and the migration becomes a re-spawn instead of a state transfer.

The bindings ask for less. TypeScript requires `name` and `process`; Python requires only `process`, with `snapshot` and `restore` optional in both. In Go, `MeshDaemon` is `Process` alone, and `Snapshot` and `Restore` come from the optional `DaemonSnapshotter` and `DaemonRestorer` interfaces. None of the three has a `requirements()` filter: TypeScript and Python declare placement needs as capability tag sets (see [Capability-aware daemons](#capability-aware-daemons)), and Go daemons declare none.

Go has a second daemon interface for the MeshOS SDK described under Spawning. `MeshOsDaemon` adds `Name`, `OnControl`, `Health` and `Saturation`, and its `Snapshot` returns `([]byte, bool)`, so one Go type cannot satisfy both interfaces. Embed `MeshOsDefaultDaemon` to get no-op defaults for everything except `Name` and `Process`.

A few constraints worth honoring:

- **`process()` must be fast.** Tens of microseconds, ideally. Heavy work should be deferred to a background task that publishes back into the bus. A Python `process` runs under the GIL and will not meet that budget, so use Python daemons for control-plane work.
- **All methods are synchronous.** This is for WASM compatibility — `MeshDaemon` is designed to be runnable both in-process and as WASM modules, and the WASM ABI doesn't allow async. For daemons that need an async loop, use the `LifecycleDaemon` sibling trait described below.
- **No generics or associated types.** The daemon trait is `dyn`-compatible because the runtime tracks daemons as trait objects.

## Spawning

A daemon runs inside a `DaemonHost` — the wrapper that owns the daemon's keypair, its causal chain, and its host config, and calls `process()` for each event that arrives. You don't build the host by hand; you hand the daemon and its keypair to the MeshOS daemon SDK, which constructs the host and registers it:

```rust
use net::adapter::net::behavior::meshos::MeshOsDaemonSdk;
use net::adapter::net::identity::EntityKeypair;

// `sdk: MeshOsDaemonSdk` was started once for this node.
let handle = sdk.register_daemon(
    Box::new(CounterDaemon { count: 0 }),
    daemon_keypair,
)?;
```

```typescript
import { MeshOsDaemonSdk } from '@net-mesh/sdk';

// `sdk = await MeshOsDaemonSdk.start()` ran once for this node.
// The call takes the native identity, hence `toNapi()`.
const handle = await sdk.registerDaemon(
  new CounterDaemon(),
  daemonIdentity.toNapi(),
);
```

```python
from net_sdk.meshos import MeshOsDaemonSdk

# `sdk = MeshOsDaemonSdk.start()` ran once for this node.
# `daemon_identity` is a net_sdk.Identity.
handle = sdk.register_daemon(CounterDaemon(), daemon_identity)
```

```go
// RegisterDaemonWithCallbacks takes a net.MeshOsDaemon, not the compute
// runtime's net.MeshDaemon above: it needs Name, and Process and Snapshot have
// their own signatures. Embed net.MeshOsDefaultDaemon for the no-op defaults
// and adapt the counter.
type meshOsCounter struct {
    net.MeshOsDefaultDaemon
    counter counterDaemon
}

func (d *meshOsCounter) Name() string { return "counter" }

func (d *meshOsCounter) Process(_ net.MeshOsCausalEvent) ([][]byte, error) {
    return d.counter.Process(net.CausalEvent{}) // the counter ignores the event
}

func (d *meshOsCounter) Snapshot() ([]byte, bool) {
    state, err := d.counter.Snapshot()
    return state, err == nil
}

func (d *meshOsCounter) Restore(state []byte) error { return d.counter.Restore(state) }

// sdk, err := net.StartMeshOsDaemonSdk(net.MeshOsConfig{}) ran once for this node.
// The identity is a 32-byte ed25519 seed.
handle, err := sdk.RegisterDaemonWithCallbacks(&meshOsCounter{}, daemonSeed)
if err != nil {
    return err
}
```

`register_daemon` does three things: it builds a `DaemonHost` from the daemon plus its keypair, inserts the host into the runtime's `DaemonRegistry`, and wires up the daemon's control channel. It's synchronous in Rust, Python and Go, and the TypeScript call returns a Promise. Either way, registration is a local bookkeeping step, not a network round-trip (placement, described next, is a separate concern). The returned `handle` is your reference to the running daemon. Shut it down gracefully to take the daemon down: `graceful_shutdown(grace)` in Rust, `graceful_shutdown(grace_ms)` in Python, `gracefulShutdown(graceMs)` in TypeScript, `GracefulShutdown(graceMs)` in Go. In Rust and Python, dropping the handle also unregisters the daemon.

In Python the MeshOS SDK hands `process` a dict with a `payload` key, where the compute runtime used by the groups below hands it a `CausalEvent`. The counter above ignores the event, so it works with both.

## Placement

Where a daemon ends up running is decided by the placement scheduler. The scheduler reads the daemon's `requirements()`, queries the mesh's capability fold for matching nodes, and scores each candidate. A node that does not satisfy the daemon's required capabilities is removed before any scoring. The reference scorer, `StandardPlacement`, then applies five axes and one penalty:

- **Scope.** The node must carry one of a set of scope labels.
- **Proximity.** A ceiling on the measured round-trip time to the node.
- **Intent.** The node must hold the capabilities registered for the artifact's declared intent.
- **Colocation.** Prefer, or require, a node that already hosts the chain the artifact asks to sit beside.
- **Resource.** Score against one resource pool. This axis is always on, and compute is its default pool.
- **Anti-affinity penalty.** Mark down a node that already leads many chains, so replicas spread out.

Scope, proximity, intent, colocation and anti-affinity are off until you configure them. Resource scoring is not: it defaults to the compute pool, so a node that advertises CPU, memory or VRAM figures can score below 1.0 with no configuration at all, and a node that advertises none of them scores 1.0. The axes are not weighted against each other. Their scores multiply, so an axis that returns nothing vetoes the candidate outright, and the highest product wins.

### Custom placement filters

For requirements the built-in axes don't capture, plug in a custom predicate. In Rust you implement the `PlacementFilter` trait — the runtime calls `placement_score` per candidate node with the artifact being placed, and you return a verdict — then register the filter under a stable id and point a `StandardPlacement` at that id. TypeScript and Python register a boolean predicate over the candidate's tags and metadata instead: `placementFilterFromFn` / `placement_filter_from_fn` pairs it with an id, and the node's `registerPlacementFilter` / `register_placement_filter` installs it:

```rust
use std::sync::Arc;
use net::adapter::net::behavior::placement::{
    Artifact, NodeId, PlacementFilter, StandardPlacement,
};
use net::adapter::net::behavior::placement_registry::global_placement_filter_registry;

/// Keep a candidate only if it advertises enough VRAM.
struct GpuVramFits {
    min_vram_gb: u32,
}

impl PlacementFilter for GpuVramFits {
    fn placement_score(&self, _target: &NodeId, _artifact: &Artifact<'_>) -> Option<f32> {
        let vram_gb: u32 = /* read the candidate's advertised `hardware.vram_gb` */ 0;
        // `None` is a hard veto; `Some(score)` composes into the score.
        (vram_gb >= self.min_vram_gb).then_some(1.0)
    }
}

// Register the filter under an id, then reference it by that id.
global_placement_filter_registry().register(
    "gpu-vram-fits".to_string(),
    Arc::new(GpuVramFits { min_vram_gb: 24 }),
    "rust",
);

let placement = StandardPlacement::new(&fold).with_custom_filter_id("gpu-vram-fits");
```

```typescript
import { placementFilterFromFn, standardPlacement } from '@net-mesh/sdk';

// Keep a candidate only if it advertises enough VRAM.
const filter = placementFilterFromFn((c) => {
  const tag = c.tags.find((t) => t.startsWith('hardware.vram_gb='));
  return Number(tag?.split('=')[1] ?? 0) >= 24;
}, 'gpu-vram-fits');

// Register the filter under its id; `false` means the id is taken.
node.registerPlacementFilter(filter.id, filter.fn);

const placement = standardPlacement().withCustomFilterId(filter.id).build();
```

```python
from net_sdk import placement_filter_from_fn, standard_placement

def gpu_vram_fits(c) -> bool:
    """Keep a candidate only if it advertises enough VRAM."""
    tag = next((t for t in c.tags if t.startswith("hardware.vram_gb=")), "=0")
    return int(tag.split("=", 1)[1]) >= 24

f = placement_filter_from_fn(gpu_vram_fits, "gpu-vram-fits")

# `mesh` is the wheel's net.NetMesh; net_sdk.MeshNode does not wrap this call.
# Register the filter under its id; False means the id is taken.
mesh.register_placement_filter(f.id, f.fn)

placement = standard_placement().with_custom_filter_id(f.id).build()
```

A filter's `Some(score)` composes multiplicatively with the built-in axes; a `None` is a hard veto that removes the candidate entirely. A TypeScript or Python predicate maps onto the same contract: `true` keeps the candidate at score 1.0, and `false` or an exception vetoes it (in TypeScript, so does a predicate that does not answer in time). Without an explicit id, the helpers generate one (`pf-1`, `pf-2`, …). In TypeScript and Python, `StandardPlacement` is a plain configuration value that names the filter id; no SDK call in either consumes it yet. Go has no placement-filter call. Predicates built through the substrate's `Predicate` AST evaluate identically in Rust, TypeScript and Python, pinned by a shared fixture, so a predicate written in TypeScript produces the same verdict as one written in Rust.

## Async daemons — the `LifecycleDaemon` trait

Some daemons need an async loop: they publish on a periodic timer, call out to other services, or pump a long-running operation alongside event processing. The `MeshDaemon` trait is synchronous-by-design for WASM compatibility, so for those cases the runtime provides an async sibling: `LifecycleDaemon`. It is Rust-only; TypeScript, Python and Go expose no lifecycle-daemon surface.

```rust
use std::sync::Arc;
use async_trait::async_trait;
use net::adapter::net::behavior::lifecycle::{
    LifecycleDaemon, LifecycleError, LifecycleHandle, ReplicaHealth,
};
use net::adapter::net::behavior::CapabilityFilter;

#[async_trait]
impl LifecycleDaemon for HealthScraper {
    fn name(&self) -> &str { "health.scraper" }

    fn requirements(&self) -> CapabilityFilter { CapabilityFilter::default() }

    async fn on_start(self: Arc<Self>) -> Result<(), LifecycleError> {
        // Spawn the periodic loop here, moving `self` (an Arc) into the task.
        let daemon = Arc::clone(&self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                ticker.tick().await;
                if daemon.shutting_down() { break; }
                daemon.scrape_once().await;  // publishes back into the bus
            }
        });
        Ok(())
    }

    async fn on_stop(&self) {
        // Signal the spawned loop to wind down (e.g. flip a shutdown flag).
        self.request_shutdown();
    }

    async fn health(&self) -> ReplicaHealth {
        ReplicaHealth::healthy()
    }
}

let handle: LifecycleHandle =
    LifecycleHandle::start(Arc::new(HealthScraper::new(endpoint))).await?;
```

`LifecycleHandle` is an RAII wrapper: `start` runs `on_start` once, and dropping the handle schedules `on_stop` on a detached task (call `handle.stop().await` when you need deterministic shutdown ordering). There is no `tick` hook — the daemon owns its own loop, spawned inside `on_start`, and watches an internal shutdown flag so `on_stop` can wind it down cleanly. Combined with `LifecycleGroup<L>` (an N-replica primitive generic over the lifecycle daemon), the same lifecycle drives both single-daemon and replicated-daemon deployments.

When a `LifecycleGroup` is registered with a `HealthMonitor`, the monitor watches per-replica health and re-spawns failed replicas via the group's factory closure with exponential backoff. `register_with_monitor` is the one-call constructor that wires the registry and the monitor together — operators don't thread them by hand.

## Aggregator daemons

The canonical use of `LifecycleDaemon` is the aggregator: a daemon that sits one tier up from a source subnet, subscribes to that subnet's detail channels through the gateway, summarizes what it sees, and publishes the summary upward. The substrate ships an `AggregatorDaemon` implementation plus an `AggregatorRegistry` that lives on `MeshNode` alongside `DaemonRegistry`. Embedding an aggregator group in your own process, as below, is Rust-only. TypeScript, Python and Go reach a running aggregator through `RegistryClient` and `FoldQueryClient`, the clients for the `aggregator.registry` and `fold.query` RPCs.

```rust
use std::sync::Arc;
use std::time::Duration;
use net::adapter::net::behavior::aggregator::{
    AggregatorConfig, AggregatorDaemon, AggregatorRegistry,
};
use net::adapter::net::behavior::fold::{
    capability::CapabilityFold, reservation::ReservationFold, FoldKind,
};
use net::adapter::net::behavior::lifecycle::LifecycleGroup;
use net::adapter::net::subnet::SubnetId;
use net::adapter::net::Visibility;

let config = AggregatorConfig {
    source_subnet: SubnetId::new(&[3, 7]),         // a fleet subnet
    summary_visibility: Visibility::ParentVisible, // visible at the region tier
    summary_targets: vec![],
    fold_kinds: vec![CapabilityFold::KIND_ID, ReservationFold::KIND_ID],
    summary_interval: Duration::from_secs(30),
    custom_summarizers: Default::default(),
};

// Three replicas, each an `AggregatorDaemon` bound to the live mesh.
// The factory returns an `Arc<AggregatorDaemon>` per replica index.
let group = LifecycleGroup::spawn(3, group_seed, {
    let mesh = mesh.clone();
    move |_index| {
        Arc::new(
            AggregatorDaemon::new(config.clone(), mesh.clone())
                .expect("valid aggregator config"),
        )
    }
}).await?;

// Hand the group to a registry installed on the node via
// `mesh.set_aggregator_registry(...)` (called before `MeshNode::start`).
let registry = Arc::new(AggregatorRegistry::new());
registry.register("fleet-west", group)?;
```

Each replica publishes summaries independently — no election machinery, no leader. A replica republishes only when its summary changes. Each replica's `generation` counts its own ticks, so generations are not comparable across replicas or across a replica's restart; don't use them to choose between publishers. Operators can scale the group down to a single replica through the registry when availability isn't the constraint. State across re-placements rebuilds from incoming channel announcements + TTL refreshes within one TTL cycle.

For operators who don't want to embed the substrate in their own process, the `net-aggregator-daemon` binary boots from a TOML config, registers templates the operator can instantiate by name, defaults to auto-respawn-on-failure, and prints a single JSON bootstrap line on stdout (`{"node_id": …, "bound_addr": …, "public_key_hex": …}`) so tools that orchestrate it can find its address and pubkey without parsing logs.

```toml
# net-aggregator-daemon.toml
listen = "0.0.0.0:7400"
psk_hex = "<64 hex chars: the mesh pre-shared key>"

# One daemon serves one source subnet. Rules classify peers into
# subnets from their signed capability tags (declaration order;
# a later rule wins on a shared level).
subnet = "3.7"
summary_visibility = "parent-visible"   # or "subnet-local", "global"
operators = ["0x1a2b3c4d5e6f7788"]      # who may drive aggregator.registry

[[subnet_rule]]
tag_prefix = "region:"
level = 0
values = { "eu" = 3 }

[[subnet_rule]]
tag_prefix = "fleet:"
level = 1
values = { "west" = 7 }

[[group]]
name = "fleet-west"
fold_kinds = [0x0001]          # capability
replica_count = 1
summary_interval_ms = 30000

[[template]]                   # instantiated by name over aggregator.registry
name = "reservations"
fold_kinds = [0x0003]          # reservation
summary_interval_ms = 30000
```

A daemon serves **one source subnet** (`global` when `subnet` is omitted). Channel visibility is enforced against the publishing node's own subnet, so a daemon's summaries have one publication boundary. Every group and template on it summarizes that subnet, and at most one group runs per fold kind. A non-global `subnet` needs `[[subnet_rule]]` blocks, without which no peer can be classified into it. The rules must also be able to classify a peer into the part of that subnet `summary_visibility` admits: all of it for `subnet-local`, at least its top level for `parent-visible`. On a global daemon, rules need `summary_visibility = "global"`, because a global daemon's narrower summaries reach only peers with no subnet. The daemon refuses at boot a config that breaks any of these rules, including a group that names a different `source_subnet`, and the error names the fix. To aggregate several subnets, run one daemon per subnet.

The `aggregator.registry` RPC service lets any node enumerate, spawn, scale, and unregister aggregator groups on any other node. The CLI exposes `net-mesh aggregator spawn / scale / ls / query --remote --node-addr <ip:port> --node-pubkey <hex>` for operating against a live daemon over the wire — normally a managed node: `up` runs one long-lived node per profile (foreground), `down` drains and stops exactly that node, and `node status` verifies it through its lifetime lock and authenticated control endpoint.

## Replica groups

A `ReplicaGroup` runs N copies of the same daemon across the mesh, with load-balanced routing to whichever replica is closest or least loaded. Replica identities are deterministic — they're derived from a group seed plus an index — so a failed replica re-spawns with the same identity on a different node without coordination:

```rust
use net_sdk::compute::DaemonRuntime;
use net_sdk::groups::{ReplicaGroup, ReplicaGroupConfig};
use net_sdk::DaemonHostConfig;
use net::adapter::net::behavior::loadbalance::Strategy;

// A `kind` is a named daemon factory registered once on the runtime.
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

// A `kind` is a named daemon factory registered once on the runtime.
runtime.registerFactory('worker', () => new StatelessWorker());

const group = await ReplicaGroup.spawn(runtime, 'worker', {
  replicaCount: 5,
  groupSeed: Buffer.alloc(32),
  lbStrategy: 'least-connections',
});
```

```python
from net_sdk.groups import ReplicaGroup

# A `kind` is a named daemon factory registered once on the runtime.
runtime.register_factory("worker", StatelessWorker)

group = ReplicaGroup.spawn(
    runtime,
    "worker",
    replica_count=5,
    group_seed=bytes(32),
    lb_strategy="least-connections",
)
```

```go
// A `kind` is a named daemon factory registered once on the runtime.
err := runtime.RegisterFactoryFunc("worker", func() net.MeshDaemon {
    return &statelessWorker{}
})
if err != nil {
    return err
}

group, err := net.NewReplicaGroup(runtime, "worker", net.ReplicaGroupConfig{
    ReplicaCount: 5,
    GroupSeed:    make([]byte, 32),
    LBStrategy:   net.StrategyLeastConns,
})
if err != nil {
    return err
}
```

The bindings accept five load-balancing strategies: round-robin, consistent-hash, least-load, least-connections and random. Rust's `Strategy` enum has more.

Replica groups are for stateless daemons (or daemons whose state is externally partitioned by key and routed accordingly). They scale horizontally with no consensus and no shared state. Identity is deterministic; recovery is just re-derivation.

## Standby groups

For _stateful_ daemons that need fault tolerance, `StandbyGroup` runs one active and N − 1 passive copies. The active processes events; the standbys hold readiness to promote. Sync is snapshot-based: the active periodically snapshots, the standby applies the snapshot, and on failure the standby that's furthest along replays the gap of buffered events and promotes:

```rust
use net_sdk::groups::{StandbyGroup, StandbyGroupConfig};
use net_sdk::DaemonHostConfig;

runtime.register_factory("stateful", || Box::new(StatefulDaemon::new()))?;

let group = StandbyGroup::spawn(&runtime, "stateful", StandbyGroupConfig {
    member_count: 3,
    group_seed: [0u8; 32],
    host_config: DaemonHostConfig::default(),
})?;
```

```typescript
import { StandbyGroup } from '@net-mesh/sdk';

runtime.registerFactory('stateful', () => new StatefulDaemon());

const group = await StandbyGroup.spawn(runtime, 'stateful', {
  memberCount: 3,
  groupSeed: Buffer.alloc(32),
});
```

```python
from net_sdk.groups import StandbyGroup

runtime.register_factory("stateful", StatefulDaemon)

group = StandbyGroup.spawn(runtime, "stateful", member_count=3, group_seed=bytes(32))
```

```go
err := runtime.RegisterFactoryFunc("stateful", func() net.MeshDaemon {
    return &statefulDaemon{}
})
if err != nil {
    return err
}

group, err := net.NewStandbyGroup(runtime, "stateful", net.StandbyGroupConfig{
    MemberCount: 3,
    GroupSeed:   make([]byte, 32),
})
if err != nil {
    return err
}
```

The protocol supplies active/standby tracking, configured event buffering,
snapshot transfer, and promotion signals. Your daemon supplies state through
`snapshot()` and `restore()`; the application and operator still own durable input,
external-effect reconciliation, capacity, and recovery testing.

A standby group costs you N replicas worth of memory and one replica worth of compute. Use it when the daemon's state is expensive to rebuild and you can't tolerate the time a full re-derivation would take on recovery.

## Fork groups

A `ForkGroup` creates N independent entities from a common parent at a specific causal point. Forks are not replicas — each fork has its own identity and its own chain — but they share a verifiable lineage to the parent. The use case is fan-out where you want each branch to evolve independently: A/B experiments, divergent training runs, multi-strategy execution:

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
    runtime,
    "strategy",
    parent_origin,
    fork_seq,
    fork_count=3,
    lb_strategy="round-robin",
)
```

```go
err := runtime.RegisterFactoryFunc("strategy", func() net.MeshDaemon {
    return &strategyDaemon{}
})
if err != nil {
    return err
}

group, err := net.NewForkGroup(runtime, "strategy", parentOrigin, forkSeq,
    net.ForkGroupConfig{
        ForkCount:  3,
        LBStrategy: net.StrategyRoundRobin,
    })
if err != nil {
    return err
}
```

Each fork records its lineage in a `ForkRecord` carrying a verifiable sentinel hash; any node on the mesh can verify the fork is legitimate. The forks themselves are normal daemons, registered in the daemon registry, addressable by their own identities.

| Pattern         | Identity                             | Routing          | State     | Recovery                                 |
| --------------- | ------------------------------------ | ---------------- | --------- | ---------------------------------------- |
| Single daemon   | One ed25519 key                      | Direct           | Either    | Migration if alive; replay from snapshot |
| Replica group   | Deterministic from seed + index      | Load-balanced    | Stateless | Re-derive on a new node                  |
| Standby group   | Deterministic from seed; active flag | Always to active | Stateful  | Standby promotes + replays buffer        |
| Fork group      | Random per fork, stored for recovery | Per-fork direct  | Either    | Re-spawn from stored secret              |
| Lifecycle group | As per the inner `LifecycleDaemon`   | Per replica      | Either    | `HealthMonitor` respawn via factory      |

## Capability-aware daemons

The capability system extends to daemons. A daemon advertises its required and optional capability sets as part of its identity-bound announcement, and the runtime uses that advertisement to drive placement and discovery:

```rust
use net::adapter::net::behavior::{CapabilityFilter, CapabilitySet};

impl MeshDaemon for InferenceDaemon {
    fn requirements(&self) -> CapabilityFilter {
        CapabilityFilter::new()
            .require_gpu()
            .with_min_vram(16)          // hard floor
    }

    fn required_capabilities(&self) -> CapabilitySet {
        CapabilitySet::new()
            .add_tag("role:inference")
            .add_tag("tier:production")
    }

    fn optional_capabilities(&self) -> CapabilitySet {
        CapabilitySet::new()
            .add_tag("hardware.vram_gb=24") // preferred, not required
    }
    // ... other methods ...
}
```

```typescript
import type { MeshDaemon } from '@net-mesh/sdk';

class InferenceDaemon implements MeshDaemon {
  readonly name = 'inference';
  readonly requiredCapabilities = { tags: ['role:inference', 'tier:production'] };
  readonly optionalCapabilities = { tags: ['hardware.vram_gb=24'] }; // preferred
  // ... process() and the other members ...
}
```

```python
class InferenceDaemon:
    required_capabilities = {"tags": ["role:inference", "tier:production"]}
    optional_capabilities = {"tags": ["hardware.vram_gb=24"]}  # preferred

    # ... process() and the other methods ...
```

TypeScript and Python declare only the two capability sets, which the runtime reads once when the factory returns the daemon; neither has a counterpart to `requirements()`. These are the shapes the compute runtime and the groups read. The MeshOS SDK reads the same two members as a plain list of tag strings. Go's daemon interfaces carry no capability declarations.

Required capabilities are placement-hard: no match, no placement. Optional capabilities are placement-soft: the scheduler prefers nodes that have them but will fall back if it has to. This is the right shape for "I really want a GPU with 24+ GB of VRAM, but I can run on 16 GB if I have to."

## When to use a daemon

Daemons are the right primitive when the work is **long-running**, **stateful in a way that benefits from running on one specific node**, **driven by events**, and **needs to survive failures**. If any of those four are false, simpler primitives apply: a one-shot job for short work, a stateless service for stateless work, a polling consumer for non-event-driven work, a basic bus subscriber for work that doesn't need failure handling.

For work that fits the daemon shape, the runtime is designed so that you stop thinking about placement and failure handling and start thinking about what your daemon actually does. That's the system working as intended.

One shape that is _not_ placement: work that needs an **exclusive** resource
several nodes are competing for — a GPU island, an accelerator slot, a licensed
seat. Placement decides where a daemon runs; it does not arbitrate a contended
resource. That's the [gang-claim scheduler](/docs/guides/gang-scheduler), and
what runs once the claim is held is the
[task lifecycle](/docs/guides/task-lifecycle).
