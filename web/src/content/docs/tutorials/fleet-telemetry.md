---
title: Fleet Telemetry
description: "A worked fleet-telemetry topology using hierarchical channels, subnet policy, permission tokens, a gateway, and an operations fold."
---

# Fleet Telemetry

This worked example connects edge publishers to an operations fold through a
regional gateway. It uses hierarchical channels, subnet policy, and permission
tokens to show where routing and authority decisions belong.
The snippets describe the three roles and their configuration. A production fleet
also needs provisioning, key rotation, route setup, capacity planning, monitoring,
and a tested failure model.

The tutorial is Rust-only. The TypeScript, Python, and Go bindings can register a
token-gated channel, install a subnet policy, and publish on a channel, and they
have CortEX's built-in adapters, but they cannot run a fold of your own, and the
operations state this tutorial folds into has no equivalent there. If that state
can be one row per key over JSON events, a
[view](/docs/guides/cortex-folds#views-a-read-model-without-writing-a-fold) gives
every binding a dashboard-style read model without a fold.

## The shape

```text title="What you are building"
┌─────────────────────────────────────────────┐
│       Operations cluster (region: ops)      │
│  ┌──────────────────┐ ┌──────────────────┐  │
│  │ Telemetry fold   │ │ Dashboard reader │  │
│  │ (CortEX adapter) │ │ (change stream)  │  │
│  └─────────┬────────┘ └─────────┬────────┘  │
└────────────┼─────────────────────┼──────────┘
             │                     │
        ┌────┴─────────────────────┴────┐
        │  Regional gateway (subnet 3)  │
        │  Channel: telemetry/*         │
        │  Visibility: Exported → ops   │
        └────────────────┬──────────────┘
                         │
         ┌───────────────┼───────────────┐
         ▼               ▼               ▼
    ┌────────┐      ┌────────┐      ┌────────┐
    │ veh-1  │      │ veh-2  │      │ veh-3  │
    │ subnet │      │ subnet │      │ subnet │
    │ 3.7.1  │      │ 3.7.2  │      │ 3.7.3  │
    └────────┘      └────────┘      └────────┘
```

Three concepts do the work. Channels with hierarchical names carry events upward. Subnets keep each vehicle's internal traffic isolated. A CortEX fold materializes the aggregate view the operations cluster queries.

## Setting up the channel hierarchy

Each vehicle publishes to a channel rooted at its identity:

- `vehicles/v-001/telemetry/imu`
- `vehicles/v-001/telemetry/gps`
- `vehicles/v-001/telemetry/battery`

Internal vehicle channels (e.g. `vehicles/v-001/internal/diagnostics`) are configured `SubnetLocal` and never leave the vehicle. The telemetry channels are configured `Exported`, with the operations cluster's subnet (`region: ops`, `SubnetId::new(&[1])`) as the destination. (An all-zero subnet ID such as `SubnetId::new(&[0])` is `SubnetId::GLOBAL`, which means no subnet, so the operations cluster needs a nonzero byte.)

```rust
use net::adapter::net::channel::{ChannelConfig, ChannelId, ChannelName, Visibility};
use net::adapter::net::behavior::capability::CapabilityFilter;

// The fleet's root of trust: the entity whose signature every vehicle's and
// operator's token chain must ultimately root at. In a real deployment this
// is a long-lived offline key, distributed to nodes as a public EntityId.
let fleet_root_entity_id = fleet_root_keypair.entity_id().clone();

let channel = ChannelName::new("vehicles/v-001/telemetry/imu")?;
let telemetry_cfg = ChannelConfig::new(ChannelId::new(channel))
    .with_visibility(Visibility::Exported)
    .with_publish_caps(CapabilityFilter::new().require_tag("role.vehicle"))
    .with_subscribe_caps(
        CapabilityFilter::new()
            .require_tag("role.operator")
            .require_tag("tier.production"),
    )
    // Anchors the root of trust AND turns on token enforcement.
    .with_token_roots(vec![fleet_root_entity_id])
    .with_priority(4)
    .with_reliable(false)
    .with_rate_limit(100);

mesh.register_channel(telemetry_cfg);   // synchronous; no await
```

The capability filters are **routing, not enforcement**. `publish_caps` and `subscribe_caps` match a node's _self-advertised_ capabilities, so a peer that wants past them can just advertise `role.vehicle` — they express which nodes this channel is _for_, not which nodes are _allowed_ ([Channels](/docs/concepts/channels#capability-filters-are-advisory-tokens-are-the-boundary)).

What actually restricts the channel is the token gate. Each vehicle holds a token, rooted at the fleet root, scoped to its own telemetry channels; the operations cluster holds tokens scoped to the export destinations. A presented chain must root at `fleet_root_entity_id`, bind at its leaf to the presenting entity, and authorize the action at every link.

> **Don't call `with_require_token(true)` without also setting `token_roots`.** That combination is a valid fail-closed state — and therefore not an error — but with no root to anchor against, _nothing_ can satisfy the gate and every publish and subscribe is denied. It's almost always a typo for `with_token_roots(...)`, which sets `require_token` for you. The substrate logs a warning at channel registration when it sees this; if telemetry goes silent right after you add auth, check for it.

## Configuring subnets

Each vehicle is its own subnet at the third level of the hierarchy. The four-level subnet ID maps to (region, fleet, vehicle, subsystem):

```rust
use std::collections::HashMap;
use std::sync::Arc;
use net::adapter::net::subnet::{SubnetPolicy, SubnetRule};

// Each rule maps a tag prefix to one hierarchy level and each tag value to
// that level's byte; the rules combine to build (region, fleet, vehicle).
let vehicle_policy = SubnetPolicy::new()
    .add_rule(SubnetRule {
        tag_prefix: "region:".into(),
        level: 0,
        values: HashMap::from([("west".into(), 3u8)]),   // region byte 3
    })
    .add_rule(SubnetRule {
        tag_prefix: "fleet:".into(),
        level: 1,
        values: HashMap::from([("alpha".into(), 7u8)]),  // fleet byte 7
    })
    .add_rule(SubnetRule {
        tag_prefix: "vehicle:".into(),
        level: 2,
        values: HashMap::from([("v-001".into(), 1u8)]),  // vehicle byte 1
    });

// The policy is supplied at mesh construction, not via a runtime setter:
//   Mesh::builder(bind_addr, &psk)?.subnet_policy(Arc::new(vehicle_policy))
```

The fleet's regional gateway sits at `SubnetId::new(&[3, 7])` and handles the export rules — telemetry channels marked `Exported` ride the export table to the operations subnet (`SubnetId::new(&[1])`), and everything else stops at the gateway.

The gateway's enforcement is header-only: it reads `subnet_id` and `channel_hash` from the packet header, looks up the channel's `Visibility`, and forwards or drops accordingly. No payload decryption, no per-flow state, no opportunity for an internal channel to leak.

## The vehicle's publisher

Each vehicle runs a small process that reads its sensors and publishes:

```rust
use std::sync::Arc;
use std::time::Duration;
use bytes::Bytes;
use net::adapter::net::channel::{ChannelName, PublishConfig};
use net_sdk::capabilities::CapabilitySet;
use net_sdk::mesh::Mesh;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // `vehicle_identity` carries the vehicle's keypair and its PUBLISH
    // token; `vehicle_policy` and `telemetry_cfg` are the values from above.
    let mesh = Mesh::builder("0.0.0.0:7777", &psk)?
        .identity(vehicle_identity)
        .subnet_policy(Arc::new(vehicle_policy))
        .build()
        .await?;
    mesh.register_channel(telemetry_cfg);
    mesh.connect("10.3.7.254:7777", &gateway_pubkey, gateway_node_id).await?;
    mesh.start()?;

    // The tags the subnet policy reads, plus the routing tag.
    let caps = CapabilitySet::new()
        .add_tag("role.vehicle")
        .add_tag("region:west")
        .add_tag("fleet:alpha")
        .add_tag("vehicle:v-001");
    mesh.announce_capabilities(caps).await?;

    let channel = ChannelName::new("vehicles/v-001/telemetry/imu")?;
    let mut interval = tokio::time::interval(Duration::from_millis(10));
    let mut sensors = open_sensors();

    loop {
        interval.tick().await;
        let payload = Bytes::from(serde_json::to_vec(&sensors.read())?);
        mesh.publish(&channel, payload, PublishConfig::default()).await?;
    }
}
```

`publish` fans each payload out to the channel's current subscribers. On this token-gated channel the vehicle's own publish passes the gate only if its identity holds a PUBLISH token that roots at the fleet root (installed with `Identity::install_token`); without one, `publish` returns an error. Operations nodes subscribe to the vehicle's channels and present their own SUBSCRIBE tokens. Because the channel is `Exported`, the gateway forwards its traffic only to the subnets its export table lists for that channel.

## The operations fold

The operations cluster materializes a per-vehicle view from the incoming telemetry. A CortEX fold consumes the events and updates an aggregate state:

```rust
use net::adapter::net::cortex::EVENT_META_SIZE;
use net::adapter::net::redex::{RedexError, RedexEvent, RedexFold};
use std::collections::HashMap;

#[derive(Default, Clone, serde::Serialize, serde::Deserialize)]
struct FleetState {
    vehicles: HashMap<String, VehicleSummary>,
}

#[derive(Default, Clone, serde::Serialize, serde::Deserialize)]
struct VehicleSummary {
    last_imu:     ImuReading,
    last_gps:     GpsReading,
    battery_pct:  u8,
    health_score: f32,
    updated_at:   u64,
}

struct FleetFold;

impl RedexFold<FleetState> for FleetFold {
    fn apply(&mut self, ev: &RedexEvent, state: &mut FleetState)
        -> Result<(), RedexError> {
        // The payload is the 24-byte EventMeta header, then the event bytes.
        let tail = ev.payload.get(EVENT_META_SIZE..)
            .ok_or_else(|| RedexError::Decode("payload shorter than EventMeta".into()))?;
        let parsed: VehicleEvent = serde_json::from_slice(tail)
            .map_err(|e| RedexError::Decode(e.to_string()))?;
        let summary = state.vehicles.entry(parsed.vehicle_id).or_default();
        match parsed.kind {
            VehicleEventKind::Imu(r)     => summary.last_imu = r,
            VehicleEventKind::Gps(r)     => summary.last_gps = r,
            VehicleEventKind::Battery(p) => summary.battery_pct = p,
        }
        summary.updated_at = parsed.timestamp_ms;
        summary.health_score = compute_health(summary);
        Ok(())
    }
}
```

A payload that does not decode returns `RedexError::Decode`, which the adapter treats as recoverable: it skips that event instead of stopping the fold.

Open a CortEX adapter on the RedEX log that collects the incoming telemetry:

```rust
use net::adapter::net::channel::ChannelName;
use net::adapter::net::cortex::{CortexAdapter, CortexAdapterConfig};
use net::adapter::net::redex::{Redex, RedexFileConfig};

let redex = Redex::new().with_persistent_dir("/var/lib/fleet/redex");

let fleet_adapter = CortexAdapter::open(
    &redex,
    &ChannelName::new("fleet/telemetry")?,
    RedexFileConfig::default().with_persistent(true),
    CortexAdapterConfig::default(),
    FleetFold,
    FleetState::default(),
)?;
```

A RedEX log does not subscribe to channels by itself. The operations node appends each telemetry payload it receives from its channel subscriptions to the log through the adapter:

```rust
use net::adapter::net::cortex::{EventEnvelope, EventMeta};

// 0x80..=0xFF is the dispatch range reserved for applications.
const TELEMETRY: u8 = 0x80;

// Checksum 0: this fold does not verify one.
let meta = EventMeta::new(TELEMETRY, 0, operator_origin_hash, now_ns, 0);
fleet_adapter.ingest(EventEnvelope::new(meta, payload))?;
```

The fold task follows the RedEX tail, applies events as they arrive, and keeps the resulting state in memory; on restart it rebuilds the state by replaying the persistent log. Any operator-side reader can query the state:

```rust
let state = fleet_adapter.state();
let snapshot = state.read();
for (vehicle_id, summary) in &snapshot.vehicles {
    println!("{}: battery {}%, health {:.2}",
             vehicle_id, summary.battery_pct, summary.health_score);
}
```

## The dashboard

The operator's dashboard wants live updates, not polling. The adapter's change stream yields the RedEX sequence number of each event the fold applies; on each one, the dashboard re-reads the state:

```rust
use futures::StreamExt;

let mut changes = Box::pin(fleet_adapter.changes());  // subscribe first
dashboard.render(&fleet_adapter.state().read());       // then the current state

while changes.next().await.is_some() {
    dashboard.render(&fleet_adapter.state().read());
}
```

The stream emits nothing on subscribe, so the dashboard renders the current state once after subscribing; subscribing first means no update can land between the two. A dashboard that falls more than 64 events behind misses the intermediate notifications, but the state it re-reads already includes those events. The operator sees telemetry update in close to real time without writing a polling loop.

## Putting it together

The deployment has three roles, each with a small responsibility:

- **Vehicles** run a publisher process that reads sensors and publishes events. They're in their own subnet, they hold per-vehicle permission tokens, and their `SubnetLocal` channels never leave the vehicle's mesh.
- **Gateways** are configured with the export table for the fleet — they know which `Exported` channels can travel to which destination subnets, and they enforce the rules at packet-header speed.
- **Operations** runs the fold, the watchers, and the dashboard. It subscribes to telemetry on the export, materializes per-vehicle state through the fold, and exposes live views to operators.

The configured topology routes exported traffic through the gateway. Permission
tokens rooted at `fleet_root_entity_id` enforce publish and subscribe authority;
the capability filters remain advisory routing predicates. The operations fold
receives the events the operations side appends to its log after they survive the
configured transport, authorization, and retention boundaries.

## Adding a new vehicle

Adding a vehicle to the fleet is mostly a provisioning step for the new node: give it an `EntityKeypair`, have it announce `role.vehicle` and the `region:`, `fleet:`, and `vehicle:` tags the subnet policy reads, install a token scoped to its `vehicles/v-NNN/telemetry/*` channels, and register those channels' configs. Two pieces of shared configuration change with it. The policy's `vehicle:` rule needs a byte for the new vehicle ID, and every node must run the same policy. The gateway's export table needs entries for the new channels, because exports are keyed per channel. The operations side subscribes to the new vehicle's channels; the fold itself does not change, because it folds whatever the operations side appends to its log.

The capability advertisement lets matching rules discover the new node. Provisioning
still supplies its identity, token, subnet policy, peer connectivity, and operator
records.

## What this gives you

For this example, each vehicle publishes through a gateway and the operations
cluster maintains the fold. Actual process placement, traffic, isolation, and read
capacity depend on event size, rate limits, gateway topology, retention, and
failure policy.

Larger fleets can partition gateways and folds by region or fleet, but the required
capacity and failure behavior must be measured for that deployment. The hierarchy
organizes the topology; it does not remove the need to size and operate it.
