# Configuring RedEX replication

Operator-facing companion to [`STORAGE_AND_CORTEX.md`](STORAGE_AND_CORTEX.md).
This document covers how to turn on cross-node replication for a
RedEX channel, what each knob does, and what failure modes you'll
see in production.

## When to enable

Replication is opt-in per channel via `RedexFileConfig::replication`.
The default (`None`) keeps every existing channel single-node — no
observable behavior change, no wire traffic on the mesh's
`SUBPROTOCOL_REDEX`.

Turn it on when:

- The channel carries data you can't lose if one node's disk wipes.
- Multiple consumers in different fault domains read the channel
  and you want each to read from the nearest replica rather than
  hairpinning to the publisher.
- The channel's publish rate is bounded (heartbeat traffic + sync
  bandwidth grow linearly with replica count).

Don't turn it on when:

- The channel is local-only telemetry (e.g. per-process metrics).
- Loss of recent events on node-down is acceptable (the heartbeat
  cycle takes ~3 × `heartbeat_ms` to detect leader failure).
- You're not sure how many replicas you want — start single-node,
  measure, then add `ReplicationConfig` later.

## Quick start

```rust
use net::adapter::net::redex::{
    Redex, RedexFileConfig, ReplicationConfig, PlacementStrategy,
};

let mesh: Arc<MeshNode> = build_mesh()?;
let redex = Arc::new(Redex::new());

// Install the replication wiring on every Redex that participates.
// Idempotent — safe to call from multiple call sites.
redex.enable_replication(mesh.clone());

// Open the channel with the SAME config on every node that should be
// a candidate. With the default `Standard` placement every such node
// computes the same `factor` replicas; they join and elect a leader.
// Append on the leader.
let cfg = RedexFileConfig::default()
    .with_replication(Some(
        ReplicationConfig::new()
            .with_factor(3)
            .with_heartbeat_ms(500),
    ));
let file = redex.open_file(&channel_name, cfg)?;

// Or name the replicas yourself:
//   .with_placement(PlacementStrategy::Pinned(vec![node_a, node_b, node_c]))
```

Placement follows capability announcements, which each node
rate-limits (`min_announce_interval`, 10 s by default), so a
`Standard` set can take up to about two windows to form after the
nodes open the channel. A `Pinned` set is known at once.

`enable_replication` installs a per-`Redex` router on the mesh's
`SUBPROTOCOL_REDEX` inbound dispatch; subsequent `open_file` calls
with `replication: Some(_)` spawn one tokio task per channel. The
router auto-registers + unregisters at `open_file` / `close_file`
time.

### Binding-language equivalents

The same surface ships in every language binding. The replication
opt-in is a nested `replication` field on the channel config; the
operator surface (`enable_replication`, `replication_prometheus_text`)
is exposed as methods on the binding's `Redex` handle.

- **Node** (`@net-mesh/core`):
  ```ts
  redex.enableReplication(mesh);
  redex.openFile("my/channel", { replication: { factor: 3, heartbeatMs: 500n } });
  // or { placement: "pinned", pinnedNodes: [a, b, c] }
  ```
- **Python** (`net`):
  ```python
  redex.enable_replication(mesh)
  redex.open_file("my/channel",
                  replication=True, replication_factor=3,
                  replication_heartbeat_ms=500)
  # or replication_placement="pinned", replication_pinned_nodes=[a, b, c]
  ```
- **Go** (`go/redex_dataforts.go`, module `github.com/ai-2070/net/go`):
  ```go
  redex.EnableReplication(mesh) // *net.MeshNode; the binding manages the Arc
  redex.OpenFile("my/channel", &net.RedexFileConfig{
      Replication: &net.RedexReplicationConfig{
          Factor: 3, HeartbeatMs: 500,
      },
  })
  ```
- **C/FFI**: the `libnet` cdylib exports `net_redex_*` symbols
  directly, declared in `include/net_cortex.h`; non-Go consumers
  wire to the same symbols. Config rides as a JSON string through
  `net_redex_open_file` to keep the C surface narrow.

## `ReplicationConfig` fields

### `factor: u8`

Number of replicas (including the leader) the channel maintains.
Range: `[1, 16]` (default `3`). `1` collapses to single-node-with-
coordinator — useful for testing the daemon lifecycle without
spinning peers. The ceiling is conservative (replication overhead
goes superlinear above ~8 replicas due to heartbeat fanout); plumb
your own ceiling if you have a genuine 16+-replica workload.

When `placement = Pinned(nodes)`, the effective factor is
`nodes.len()` — the operator's explicit list wins over the numeric
hint.

### `placement: PlacementStrategy`

Where replicas live and how they're chosen. Three options:

- **`Standard`** (default) — every node that opens the channel is a
  candidate, and every node picks the same `factor` of them (see
  *How `Standard` and `ColocationStrict` choose* below). Production
  default.
- **`Pinned(Vec<NodeId>)`** — manual placement on a fixed `NodeId`
  set. Used for special-case topologies, integration tests, and
  recovery scenarios. The vector's length pins the effective
  replication factor regardless of `factor`.
- **`ColocationStrict`** — like `Standard`, but only candidates
  already holding the chain named by
  `placement_metadata["colocate-with-strict"]` qualify; `validate()`
  rejects the strategy without it.

#### How `Standard` and `ColocationStrict` choose

Nodes agree on the replica set without coordinating, by computing it
from data every node sees the same way:

1. **Candidates.** A node that opens the channel advertises
   `dataforts:replica-candidate:<channel id>` and withdraws it when
   it closes the channel, disables replication, or withdraws under
   disk pressure.
2. **Scoring.** `StandardPlacement` over `Artifact::Replica`, using
   only announced data: colocation (`colocate-with` prefers,
   `colocate-with-strict` requires), `intent` (against the default
   intent registry) and advertised storage. RTT proximity, leadership
   anti-affinity and node-local custom filters differ by viewer, so
   they don't choose replicas; the election still ranks the chosen
   ones by RTT.
3. **Selection.** The top `factor` by score, ties to the lower
   NodeId.

Each node re-resolves every heartbeat. Selected while `Idle` → it
joins as a replica; no longer selected → it leaves (`Idle`, chain
tag withdrawn). A node that resolves *fewer* than `factor` eligible replicas
waits two announce windows before joining that short set: the other
candidates may not have reached it yet, and joining at once would
make it the leader of a set of one beside another such leader,
diverging writes. A full set joins at once.

Views converge rather than agree instantly: until announcements
propagate, nodes can briefly compute different sets, and a peer
drops replication frames from a node outside its own set. A crashed
candidate stays selected until its announcement expires.

### `heartbeat_ms: u64`

Cadence between leader → replica heartbeats. Range:
`[100, u64::MAX]` (default `500`). Lower for faster failure
detection at the cost of more wire traffic; higher for less
overhead at the cost of slower failover.

Failure-detection window = `3 × heartbeat_ms` (three-missed
hysteresis). With the default `500 ms`, a silent leader is
declared dead after ~1.5 s — well under the activation-gate's "5 s
RTO" target.

Don't go below `100 ms` — heartbeat traffic dominates the
channel's effective throughput.

### `leader_pinned: Option<NodeId>`

Pin the leader to a specific node. `None` (default) lets the
deterministic election pick the lowest-RTT healthy replica. When
`Some(node)`, the election picks `node` whenever it's healthy.

Common reasons to pin:
- A specific node has the lowest write-latency to the publisher.
- An operator is running a blue/green deployment and wants to
  force traffic to a known canary.
- Compliance: the channel's writes must originate from a node in
  a specific data center.

If `placement = Pinned(set)` and `leader_pinned = Some(node)`,
`node` must be in `set` — otherwise `validate()` rejects. Under
`Standard` / `ColocationStrict` the pin applies only while `node` is
in the resolved set.

### `placement_metadata: BTreeMap<String, String>`

Placement hints for `Standard` / `ColocationStrict`, read as the
replica artifact's metadata. Ignored by `Pinned`.

- `colocate-with` — a chain's 16-hex origin hash; candidates
  advertising it (`causal:<hex>`) score above those that don't.
- `colocate-with-strict` — the same, but required; mandatory for
  `ColocationStrict`.
- `intent` — an intent from the default intent registry; candidates
  that don't satisfy it are excluded.

Bindings: `placementMetadata` (Node), `replication_placement_metadata`
(Python), `placement_metadata` (C / Go JSON).

### `on_under_capacity: UnderCapacity`

Behavior when a replica's local file rejects an append because of
disk pressure (heap segment at the 3 GB hard cap, or
persistent-tier write fail).

- **`Withdraw`** (default) — drop the replica role; the
  coordinator transitions to `Idle`, the `causal:<hex>` capability
  tag is withdrawn, and peers re-resolve to a healthy replica via
  `find_chain_holders`. Reads re-route as a natural consequence.
- **`EvictOldest`** — call `RedexFile::sweep_retention()` to free
  space, keep the replica role, retry the apply on the next
  chunk. **Requires `retention_max_*` to be configured on the
  same `RedexFileConfig`** — without retention caps the sweep is
  a no-op and the next apply will fail again.

`under_capacity_total` bumps on both branches regardless of
policy, so the operator-facing counter reflects every disk-pressure
event.

### `on_behind_retention: BehindRetention`

What a persistent replica that holds events does when its leader has
trimmed the ones that come next: it was away for longer than the leader
keeps events. There is a gap between its log and all the leader still
has, so it cannot catch up. A replica that is empty or in memory skips
the gap whatever this says.

- **`Hold`** (default) — keep the log as it is and get no further
  events. The replica asks again at growing intervals up to 30 s, and
  counts each refusal in `behind_retention_total`.
- **`Reset`** — start again at the first event the leader still has.
  The old events may be the only copy, as nobody else is asked, so
  they are kept: their directory is renamed to `behind@<first>-<end>`
  inside the channel's directory (`<end>` is the sequence after the
  last). To read them, rename it to `v0000000001` in the directory of
  another, new channel and open that one. One such directory is kept
  per channel; the next reset replaces it, and closing and unlinking
  the channel deletes it. It can take as much disk again as the
  channel's log.

**With a typed store.** A tasks or memories store folds the log into its
state, and the state lacks what the log skips. So with `Reset` the replica
also takes over the leader's state, and goes on from the event after it.
Both the store here and the one on the leader must be open. The old state
is set aside with the old events, as `cortex.snapshot` in the same
directory. A new, empty store on a channel that is trimmed already joins the
same way, and it needs `Reset` too.

Handles to the store stay valid. A reader sees the old state or the new one,
never a mixture. `changes()` jumps to the last event in the new state,
`changes_with_lag()` says `Lagged` with the number of events before that,
and a `watch()` emits its new result. A write that only this replica had is
gone from the state.

To read a store that was set aside, put the directory as `v0000000001` into
the store's channel directory (`cortex/tasks` or `cortex/memories`) under
another data directory, and move its `cortex.snapshot` one level up.

A reset does not happen on any doubt. The replica holds, and is counted:

- while it is quarantined because its log contradicts the leader's, or if
  the leader does not say where its log begins;
- if a store has a checkpoint of the log and is not open;
- if the leader cannot give the state: its store is not open or skipped an
  event it could not decode, its version is older, or the state is over
  512 MiB;
- if something else than a tasks or memories store folds the log.

A typed store whose checkpoint ends before the log begins refuses to open.

On Windows a directory cannot be renamed while a file in it is open. The
old events then stay in `v<number>` until the next open of the channel.

Bindings: `onBehindRetention` (Node), `replication_on_behind_retention`
(Python), `OnBehindRetention` (Go), `on_behind_retention` (C JSON), each
`"hold"` or `"reset"`.

### `replication_budget_fraction: f32`

Fraction of measured NIC peak that replication-sync I/O may
consume. Range: `(0.0, 1.0]` (default `0.5`). The bandwidth
budget is a token bucket; leaders reject `SyncRequest`s with
`SyncNackError::Backpressure` when the bucket is empty.

The denominator is currently a 1 Gbps placeholder; the
proximity-graph throughput probe wires the measured peak in a
follow-up.

The channels of one manager also share two limits. A leader sends one
peer at most `peer_sync_bytes_per_s` in total (below). A replica asks for
at most eight 256 KiB windows at once, which its channels take in turn;
one channel gets up to three of them while no other waits. A thousand
channels that fall behind together therefore catch up at the pace the
socket can take, not all at once.

### `peer_sync_bytes_per_s: u64`

The most catch-up data this node sends one peer, in bytes per second, for
all the channels of its `Redex` with the same value together. Range:
`262_144` (one 256 KiB window) and up; less, zero included, is rejected.
Default `125_000_000` (1 Gbit/s). What is over is refused with
`SyncNackError::Backpressure`, and the replica asks again shortly.

Lower it for a slow link, raise it for one faster than 1 Gbit/s. Give
every channel the same value: channels with different values have separate
allowances, which add up. Each channel's own share
(`replication_budget_fraction`, of 1 Gbit/s) applies as well, so a higher
value lets more channels catch up at once and no single channel faster.

Bindings: `peerSyncBytesPerS` (Node), `replication_peer_sync_bytes_per_s`
(Python), `PeerSyncBytesPerS` (Go), `peer_sync_bytes_per_s` (C JSON).

### `quiet_when_idle: bool`

Let the channel's heartbeats go quiet while nothing changes. Default `false`.

A node goes quiet once every replica reports its tail, nothing is being
synced, and every replica understands quiet heartbeats. It then
heartbeats every 20 intervals instead of every one, and goes back to
every interval at the next heartbeat tick after anything changes, a
write included.

The cost is failure detection: a replica that fails while quiet is
noticed after `20 × 3 × heartbeat_ms` (30 seconds at the default) instead
of `3 × heartbeat_ms`. Use it for channels written once or rarely, and
leave it off where a leader's failure must be noticed promptly. Blob
chunk channels always have it on.

Bindings: `quietWhenIdle` (Node), `replication_quiet_when_idle`
(Python), `QuietWhenIdle` (Go), `quiet_when_idle` (C JSON).

## Lifecycle

```text
open_file(channel, cfg with replication=Some(_))
    │
    ▼
spawn ReplicationRuntime (tokio task per channel)
    │  ── Idle  (initial)
    ▼
this node is selected: in the pinned set (checked at start), or in
the set placement resolves (Standard / ColocationStrict, re-checked
every heartbeat; a short set waits two announce windows first)
    │
    ▼
coordinator.transition_to(Replica, CapabilitySelected)
    │  ── Replica  (advertises causal:<hex> capability tag;
    │               starts waiting for a leader)
    ▼
no leader heard within 3 × heartbeat_ms → Candidate → election
    │  (leader_pinned wins when healthy; otherwise lowest RTT, and
    │   self ranks first, so two may win: a leader that hears a peer
    │   leader with a higher tail, or the same tail and a lower
    │   node id, concedes to Replica)
    ▼
heartbeat loop:
  - Leader emits heartbeats every heartbeat_ms
  - Replica observes leader's tail_seq in each heartbeat
  - If replica's local tail < leader's tail, replica emits SyncRequest
  - Leader's handle_sync_request reads from local file, returns SyncResponse
  - Replica's apply_sync_response advances local tail
    │
    ▼  (leader silent for 3 × heartbeat_ms)
coordinator.transition_to(Candidate, MissedHeartbeats)
    │  ── Candidate  (microseconds-scale; deterministic election)
    ▼
elect(replica_set, self, rtt_lookup, healthy_peers) →
    SelfWins → transition_to(Leader, ElectionWon)
    PeerWins(_) → transition_to(Replica, ElectionLost)
    NoEligibleReplica → stay Candidate, next round
    │
    ▼
close_file(channel)
    │
    ▼
coordinator.transition_to(Idle, ChannelClose) + router unregisters
```

## Turning replication off

`Redex::disable_replication()` undoes `enable_replication`: every
channel's runtime is unregistered and shut down (withdrawing its
replica candidacy and chain advertisement on the way to `Idle`), the
router comes off the mesh, and the `Redex` drops its `Arc<MeshNode>`.
Idempotent. Open files stay open as local logs.

The sync form only *schedules* each runtime's shutdown (on the current
tokio runtime; outside one the tasks are aborted instead). When the
next step needs the mesh released, await
`Redex::disable_replication_and_wait()`, which returns once every
runtime has stopped and dropped its mesh reference.

A later `enable_replication` installs fresh wiring, but `open_file`
honors a channel's config only on its first open: to replicate a
channel that was open across a disable, **close it and open it again**
after re-enabling.

Bindings, all of which wait for the shutdown:
`await redex.disableReplication()` (Node; it returns a promise —
await it before `NetMesh.shutdown()`, which needs the node's only
reference), `redex.disable_replication()` (Python, blocking with the
GIL released), `net_redex_disable_replication` (C, blocking).

## Observability

Per-channel atomic counters (`ChannelMetricsAtomic`) exposed via
the `ReplicationMetricsRegistry`. Prometheus shapes:

| Metric | Type | Meaning |
|--------|------|---------|
| `dataforts_replication_lag_seconds{channel,role}` | gauge | Leader: max-across-replicas of `now - last_heartbeat`. Replica: `now - believed_leader.last_heartbeat`. |
| `dataforts_replication_sync_bytes_total{channel}` | counter | Cumulative bytes shipped via `SyncResponse`. |
| `dataforts_leader_changes_total{channel}` | counter | Transitions into Leader role. Spikes indicate election thrash. |
| `dataforts_replication_under_capacity_total{channel}` | counter | Disk-pressure events (bumps regardless of policy). |
| `dataforts_replication_skip_ahead_total{channel}` | counter | `BadRange` NACKs received (gap exceeded `skip_threshold`). |
| `dataforts_replication_election_thrash_total{channel}` | counter | `MissedHeartbeats` transitions; > 1/30s indicates instability. |
| `dataforts_replication_candidacy_refused_total{channel}` | counter | This node could not advertise itself as a replica, because its capability set is full (8,192 tags). Retried every 30 s. |
| `dataforts_replication_behind_retention_total{channel}` | counter | A replica asked for events its leader has trimmed and could not catch up: its file is persistent and holds events, or the leader trims faster than it gets one. It gets no events while this rises. |
| `dataforts_replication_witness_withdrawals_total{channel}` | counter | Reserved for Phase E witness coordination. |

Render via `ReplicationMetricsRegistry::snapshot().prometheus_text()`.

For per-channel introspection (current role, manual transition for
recovery), `Redex::replication_coordinator_for(channel_name) ->
Option<Arc<ReplicationCoordinator>>` returns the coordinator handle.

## Failure modes

| Symptom | Likely cause | Resolution |
|---------|--------------|------------|
| Replica's `lag_seconds` keeps growing | Leader's bandwidth budget exhausted, or replica's mesh path saturated | Increase `replication_budget_fraction`, or check the proximity-graph throughput probe for path-level loss |
| Frequent `leader_changes_total` bumps | `heartbeat_ms` too aggressive for the link's typical RTT variance | Bump `heartbeat_ms`, or pin leader with `leader_pinned` |
| `under_capacity_total` > 0 + replica disappeared | `UnderCapacity::Withdraw` fired | Free disk on the replica or switch policy to `EvictOldest` (requires retention caps) |
| `skip_ahead_total` > 0 | Replica fell more than `skip_threshold` behind; leader's retained range trimmed past replica's tail | Either accept the data loss or bump leader's retention caps |
| `election_thrash_total` rising | Two replicas oscillating leadership under flaky connectivity | Investigate the proximity graph; partition-detector should fire if pathology is partition-shaped |
| `candidacy_refused_total` rising | The node's capability set is full. Every replicated channel, and so every replicated blob chunk, adds a tag | The channel has no replica here. Spread channels or blobs over more nodes, or serve fewer tools from this one |
| `behind_retention_total` rising | The leader's retention trimmed events a persistent replica still needed. A persistent file that holds events does not skip ahead. (Or the leader trims each event before the replica gets it) | Set `on_behind_retention` to `Reset`, or close the channel on the replica, move its directory away and open it again: either way it starts at what the leader still has. Raise the leader's retention caps so that a replica that was away can still catch up. With a typed store on the channel, the store must be open here and on the leader; the log says what is missing |

## Limits + non-goals

- **One writer per channel** — the leader is the single writer.
  RedEX is append-only and monotonic on `seq`; multi-writer
  topologies are out of scope.
- **Replication is best-effort under pressure** — the leader's
  replication factor is a hard guarantee, but individual replicas
  fall back to `UnderCapacity` policy when local storage saturates.
- **Skip-ahead leaves a gap** — when the leader has trimmed what a
  replica needs next, the replica goes on at the first event the
  leader still has. A replica in memory drops what it holds. A
  persistent one skips only while it holds no event, as a new one
  does; with events, `on_behind_retention` decides. A persistent file with
  a typed store on it moves only together with the store's state, which
  comes from the leader and needs `Reset`.
- **A replica that skipped claims nothing yet** — until its first event
  is durable it reports tail 0, and leaves an election to a peer that
  has events.
- **DST coverage is partial** — pure-logic pieces (state machine,
  election, catch-up helpers, runtime tick) have unit tests; the
  full deterministic-simulation harness for partition + retention-
  drift scenarios is Phase F work.
