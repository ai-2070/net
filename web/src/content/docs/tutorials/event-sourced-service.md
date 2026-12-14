---
title: Event-Sourced Service
description: "A worked order-tracking example using a RedEX event log, a custom CortEX fold, change notifications, and snapshots."
---

# An Event-Sourced Service

This worked example builds the storage path for a small order-tracking service:
immutable events in RedEX, a materialized CortEX fold, change notifications, and
snapshots that reduce replay work.

It demonstrates local log, fold, query, and snapshot composition. Replication,
provider failover, and external-effect recovery require additional deployment and
application work.

The tutorial is Rust-only. The TypeScript, Python, and Go bindings can append to
and tail a RedEX file, and they have CortEX's built-in tasks, memories, and
workflow adapters, but they cannot run a fold of your own, and the custom state
this tutorial folds into has no equivalent there. If your state is one row per key
over JSON events, a
[view](/docs/guides/cortex-folds#views-a-read-model-without-writing-a-fold) gives
every binding the reading, watching and snapshot steps without a fold.

## The shape

```text title="What you are building"
┌────────────────────────────────────────────────────────┐
│                                                        │
│  Producer ─►  Event  ─►  Channel  ─►  RedEX file       │
│              (Order command)         (append-only)     │
│                                          │             │
│                                          ▼             │
│                                   ┌────────────┐       │
│                                   │  Fold task │       │
│                                   │ (CortEX)   │       │
│                                   └─────┬──────┘       │
│                                         │              │
│                                  ┌──────▼──────┐       │
│                                  │ Order state │       │
│                                  │ (in-memory) │       │
│                                  └──────┬──────┘       │
│                                         │              │
│                                ┌────────┼────────┐     │
│                                ▼        ▼        ▼     │
│                              Query   Watch    Snapshot │
│                                                        │
└────────────────────────────────────────────────────────┘
```

Every state change in the system is an event. The event lands in a RedEX log. The fold reads the log, applies each event to an in-memory state, and emits change notifications. Queries read the state; watchers subscribe to state changes; snapshots checkpoint the state for fast restart.

## Designing the events

The first decision is what the events look like. In an event-sourced system, every state change is an event — there's no "update this field" primitive, just commands that produce new events:

```rust
use serde::{Serialize, Deserialize};

#[derive(Serialize, Deserialize)]
struct LineItem {
    sku: String,
    qty: u32,
}

#[derive(Serialize, Deserialize)]
enum OrderEvent {
    Placed     { order_id: u64, customer: String, items: Vec<LineItem>,
                 total_cents: u64, placed_at: u64 },
    Confirmed  { order_id: u64, confirmed_at: u64 },
    Shipped    { order_id: u64, carrier: String, tracking: String, shipped_at: u64 },
    Delivered  { order_id: u64, delivered_at: u64 },
    Cancelled  { order_id: u64, reason: String, cancelled_at: u64 },
}
```

A few principles:

- **Events are facts.** Once written, they're never modified. An event-sourced system models change by appending new events, not by editing old ones.
- **Events are self-contained.** The producer puts everything the fold needs into the event payload; the fold doesn't reach for external context.
- **Events are at the level of intent.** `Placed` is what happened, not `INSERT INTO orders`. The fold decides what an order _means_ at any given moment.

## The fold

The fold reads events one at a time and applies them to the state. The state holds the current view — for orders, that means a map of order ID to its current lifecycle state:

```rust
use net::adapter::net::cortex::EVENT_META_SIZE;
use net::adapter::net::redex::{RedexError, RedexEvent, RedexFold};
use std::collections::HashMap;

#[derive(Default, Serialize, Deserialize)]
struct OrderBook {
    orders: HashMap<u64, Order>,
    /// Sequence of the last event this state reflects. Makes the fold
    /// idempotent on replay; see "Snapshots and restart".
    applied_through: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct Order {
    customer:      String,
    items:         Vec<LineItem>,
    total_cents:   u64,
    status:        OrderStatus,
    history:       Vec<HistoryEntry>,
}

#[derive(Serialize, Deserialize, Clone)]
enum OrderStatus {
    Placed,
    Confirmed,
    Shipped { carrier: String, tracking: String },
    Delivered,
    Cancelled { reason: String },
}

#[derive(Serialize, Deserialize)]
enum HistoryEntry {
    Placed    { at: u64 },
    Confirmed { at: u64 },
    Shipped   { at: u64, carrier: String, tracking: String },
    Delivered { at: u64 },
    Cancelled { at: u64, reason: String },
}

struct OrderFold;

impl RedexFold<OrderBook> for OrderFold {
    fn apply(&mut self, ev: &RedexEvent, state: &mut OrderBook)
        -> Result<(), RedexError> {
        // The payload is the 24-byte EventMeta header, then the event bytes.
        let tail = ev.payload.get(EVENT_META_SIZE..)
            .ok_or_else(|| RedexError::Decode("payload shorter than EventMeta".into()))?;
        let parsed: OrderEvent = serde_json::from_slice(tail)
            .map_err(|e| RedexError::Decode(e.to_string()))?;

        // Already reflected in this state (a replay after restore): skip it.
        let seq = ev.entry.seq;
        if state.applied_through.is_some_and(|done| seq <= done) {
            return Ok(());
        }

        match parsed {
            OrderEvent::Placed { order_id, customer, items, total_cents, placed_at } => {
                state.orders.insert(order_id, Order {
                    customer, items, total_cents,
                    status: OrderStatus::Placed,
                    history: vec![HistoryEntry::Placed { at: placed_at }],
                });
            }
            OrderEvent::Confirmed { order_id, confirmed_at } => {
                if let Some(order) = state.orders.get_mut(&order_id) {
                    order.status = OrderStatus::Confirmed;
                    order.history.push(HistoryEntry::Confirmed { at: confirmed_at });
                }
            }
            OrderEvent::Shipped { order_id, carrier, tracking, shipped_at } => {
                if let Some(order) = state.orders.get_mut(&order_id) {
                    order.status = OrderStatus::Shipped {
                        carrier: carrier.clone(), tracking: tracking.clone(),
                    };
                    order.history.push(HistoryEntry::Shipped {
                        at: shipped_at, carrier, tracking,
                    });
                }
            }
            OrderEvent::Delivered { order_id, delivered_at } => {
                if let Some(order) = state.orders.get_mut(&order_id) {
                    order.status = OrderStatus::Delivered;
                    order.history.push(HistoryEntry::Delivered { at: delivered_at });
                }
            }
            OrderEvent::Cancelled { order_id, reason, cancelled_at } => {
                if let Some(order) = state.orders.get_mut(&order_id) {
                    order.status = OrderStatus::Cancelled { reason: reason.clone() };
                    order.history.push(
                        HistoryEntry::Cancelled { at: cancelled_at, reason });
                }
            }
        }
        state.applied_through = Some(seq);
        Ok(())
    }
}
```

Some things to note about how the fold is written:

- **It's pure.** Same sequence of events in, same state out. No randomness, no clock reads, no external lookups. This is what makes replay-from-genesis correct.
- **It's defensive.** If an `OrderEvent::Confirmed` arrives for an order that doesn't exist, the fold ignores it. The discipline is on the producer to emit events in valid sequences; the fold doesn't try to enforce ordering rules. A payload that does not decode returns `RedexError::Decode`, which the adapter treats as recoverable: it skips that event instead of stopping the fold.
- **It's idempotent on replay.** `applied_through` records the sequence of the last event the state reflects, and the fold skips anything at or below it. Normal folding never trips the check; it matters after a restore from a snapshot taken past a skipped event, which re-delivers events the state already holds (see "Snapshots and restart").
- **History is in-band.** The `history` vector inside each order is built by the fold from the events it sees. The log is the source of truth; the state is the derived view.

## Opening the stack

The stack — a RedEX manager, a file configuration, and the CortEX adapter — opens in three statements:

```rust
use net::adapter::net::channel::ChannelName;
use net::adapter::net::cortex::{CortexAdapter, CortexAdapterConfig};
use net::adapter::net::redex::{FsyncPolicy, Redex, RedexFileConfig};

let redex = Redex::new().with_persistent_dir("/var/lib/orders/redex");

let order_cfg = RedexFileConfig::default()
    .with_persistent(true)
    .with_fsync_policy(FsyncPolicy::EveryN(100));

let orders = CortexAdapter::open(
    &redex,
    &ChannelName::new("orders")?,
    order_cfg.clone(),
    CortexAdapterConfig::default(),
    OrderFold,
    OrderBook::default(),
)?;
```

The RedEX manager handles the on-disk layout. The CortEX adapter spawns the fold task, which folds the log from the beginning into the initial `OrderBook`. Once it is open, the adapter exposes the state for query, a change stream for reactive updates, and the snapshot primitive for checkpointing.

## Writing events

A new order is one event:

```rust
use net::adapter::net::cortex::{EventEnvelope, EventMeta};

// 0x80..=0xFF is the dispatch range reserved for applications.
const ORDER_EVENT: u8 = 0x80;

let tail = serde_json::to_vec(&OrderEvent::Placed {
    order_id: 12345,
    customer: "alice@example.com".into(),
    items: vec![LineItem { sku: "WIDGET-1".into(), qty: 2 }],
    total_cents: 4998,
    placed_at: now_ns,
})?;

// Checksum 0: this fold does not verify one.
let meta = EventMeta::new(ORDER_EVENT, 0, origin_hash, now_ns, 0);
let seq = orders.ingest(EventEnvelope::new(meta, tail))?;
```

`ingest()` writes the `EventMeta` header and the event bytes to the RedEX log as one entry and returns its sequence number. The fold task picks up the event from the tail subscription and applies it to the state. If you need read-your-writes — a UI that wants to render the state including the just-appended event — wait for the fold to apply it:

```rust
orders
    .wait_for_applied_seq(seq)
    .await
    .map_err(|_| "fold task stopped before applying the event")?;

let state = orders.state();
let book = state.read();
let order = book.orders.get(&12345);  // Visible: the fold has applied `seq`
```

`wait_for_applied_seq` returns an error instead of hanging if the fold task stops first.

## Reading

The state is in memory, behind an `Arc<RwLock<OrderBook>>`. Queries are read-lock-and-scan:

```rust
let state = orders.state();
let book = state.read();

let count_placed = book.orders.values()
    .filter(|o| matches!(o.status, OrderStatus::Placed))
    .count();

let total_revenue: u64 = book.orders.values()
    .filter(|o| matches!(o.status, OrderStatus::Delivered))
    .map(|o| o.total_cents)
    .sum();
```

For more structured access, define helper methods on the state itself. The fold task only holds the write lock briefly per event, so even under high read load, queries don't block ingestion meaningfully.

## Watching

UIs and dashboards want change notifications. The CortEX adapter exposes a stream that yields the RedEX sequence number of each event the fold processes; on each one, re-read the state. Processed is not the same as applied: an event the fold skipped because it did not decode also produces a notification, so a sequence on this stream does not prove the state changed.

```rust
use futures::StreamExt;

let mut changes = Box::pin(orders.changes());

while let Some(_seq) = changes.next().await {
    dashboard.render(&orders.state().read());
}
```

The stream emits nothing on subscribe; it emits once per processed event after that, applied or skipped. A subscriber that falls more than 64 events behind misses the intermediate notifications, but the state it re-reads already reflects every event the fold applied in the meantime. In this example a skipped event never reaches the state, because `OrderFold` fails on decode, before it touches anything. That is the fold's doing, not CortEX's: a fold that mutates the state and then returns an error leaves the mutation in place. Use `changes_with_lag()` if you need to observe that lag.

For consumers that want the current state plus updates (the common UI pattern), subscribe before the first read, so no change can land between the read and the subscription. (The built-in tasks and memories adapters wrap this in `snapshot_and_watch`; the generic adapter does not have it.)

```rust
let mut changes = Box::pin(orders.changes());  // subscribe first
dashboard.render(&orders.state().read());       // then render the current state
while changes.next().await.is_some() {
    dashboard.render(&orders.state().read());
}
```

## Snapshots and restart

Over time the log grows. A daemon restarting against a million-event log replays a million events; that's fine for some workloads, problematic for others. Snapshots checkpoint the state:

```rust
let (bytes, last_seq) = orders.snapshot()?;

// One file, so the state and its sequence number cannot drift apart.
let blob = postcard::to_allocvec(&(bytes, last_seq))?;
std::fs::write("/var/lib/orders/snapshot.bin", blob)?;
```

The snapshot is the state's serialized form (postcard, compact) plus the sequence number of the last event folded into it. `last_seq` is an `Option<u64>`: `None` means no event had been applied yet. The example stores the pair with postcard (its `alloc` feature provides `to_allocvec`). On restart, the adapter restores from the snapshot and resumes the fold from `last_seq + 1`:

```rust
let blob = std::fs::read("/var/lib/orders/snapshot.bin")?;
let (bytes, last_seq): (Vec<u8>, Option<u64>) = postcard::from_bytes(&blob)?;

let orders = CortexAdapter::<OrderBook>::open_from_snapshot(
    &redex,
    &ChannelName::new("orders")?,
    order_cfg.clone(),
    CortexAdapterConfig::default(),
    OrderFold,
    &bytes,
    last_seq,
)?;
```

`last_seq` marks the end of the unbroken run of applied events, not the last event the state reflects. If the fold skipped an undecodable event, `last_seq` stops just before it, and a restore re-delivers every event after the skip, including the ones the snapshotted state already holds. A fold that is not idempotent breaks here: without its `applied_through` check, the order fold above would re-apply `Confirmed`, `Shipped`, `Delivered` or `Cancelled`, pushing a second `history` entry and, for an order that had moved further on, setting its status back. A guard on the order's current status ("skip when the order is already in that status") does not prevent this: a replayed `Confirmed` meets an order that is now `Delivered`, passes the check, and regresses it. What does work is comparing sequence numbers, which is why the fold keeps `applied_through` in the state it snapshots and skips every event at or below it. A per-order last-applied sequence works the same way. Without such a guard, do not restore from a snapshot taken after a skip; replay from the start of the log instead. When no event was skipped, `last_seq` is the last event folded, nothing at or before it re-folds, and the cost of a restart is bounded by "snapshot size + post-snapshot event count," which is typically a tiny fraction of the full log.

## Composing with NetDB

NetDB is the facade over CortEX's built-in models: `NetDb::builder(redex)` bundles the tasks and memories adapters under one handle with a whole-stack `snapshot()`. It does not accept a custom fold such as `OrderFold`. A service with several custom folds — orders, customers, inventory — opens one `CortexAdapter` per fold, each on its own channel of the same RedEX manager:

```rust
let customers = CortexAdapter::open(
    &redex,
    &ChannelName::new("customers")?,
    order_cfg.clone(),
    CortexAdapterConfig::default(),
    CustomerFold,
    CustomerBook::default(),
)?;

let order_snap = orders.snapshot()?;
let customer_snap = customers.snapshot()?;
```

Each adapter snapshots and restores on its own, from its own `(bytes, last_seq)` pair; the snapshots of different folds are taken one after another, not as one atomic cut. If the service also uses the built-in tasks or memories models, NetDB opens those alongside. Adding a new custom fold is one more adapter; the rest of the system doesn't change.

## What this gives you

The pattern is small, but the properties it gets you are substantial:

- **State can be reconstructed.** Retained events and valid snapshots let a reader
  rebuild the fold and inspect prior transitions.
- **Snapshots reduce replay.** Recovery still depends on snapshot availability,
  retained later events, and the configured durability policy.
- **Readers use derived state.** Multiple consumers can query the fold without
  changing the producer's event model.
- **Change is incremental.** Adding a new event variant is a fold update; the log doesn't need migration. Adding a new fold is one more adapter; the existing folds don't change.

The event-sourcing pattern is not specific to Net. Net supplies identity,
transport, capability-aware access, and optional replication or migration
primitives around it. Adopting those distributed primitives adds topology,
authority, durability, and failure-handling decisions to the application.
