---
title: Folded State (CortEX)
description: CortEX is how you turn a log into queryable state.
---

# Folded State with CortEX

CortEX is how you turn a log into queryable state. You write a fold — a function that consumes events one at a time and updates a piece of state — and CortEX runs it against a RedEX log, persists the state, and exposes it to readers. The pattern is event sourcing, made first-class.

The model has three pieces: a state type that holds the materialized view, a fold
that says how each event updates the state, and an adapter that wires the two
together against a RedEX file. The application still owns event validity,
external effects, and any recovery beyond rebuilding the fold.

## The fold

Writing your own fold is Rust-only. The TypeScript, Python and Go bindings expose
the two built-in adapters described [below](#the-two-domain-models-that-ship), not
the fold trait or the generic adapter, so this section and
[The adapter](#the-adapter) are Rust. In Rust the fold API lives in the core crate
(`net-mesh`, imported as `net`); `net_sdk::cortex` re-exports only the built-in
adapters.

A fold is a Rust trait with one required method. Take an event, take the current state, produce the new state:

```rust
use net::adapter::net::redex::{RedexFold, RedexEvent, RedexError};
use serde::{Deserialize, Serialize};

// Serialize + Deserialize are only needed for snapshots (see below).
#[derive(Default, Clone, Serialize, Deserialize)]
struct TaskCount {
    pending: usize,
    completed: usize,
}

struct TaskCountFold;

impl RedexFold<TaskCount> for TaskCountFold {
    fn apply(&mut self, ev: &RedexEvent, state: &mut TaskCount)
        -> Result<(), RedexError> {
        // Decode `ev.payload` into your domain event and update the state.
        // `DomainEvent`/`decode` here are illustrative — RedEX is agnostic
        // to the payload's shape, so the decode is yours to define.
        match decode(&ev.payload) {
            DomainEvent::TaskCreated  => state.pending += 1,
            DomainEvent::TaskComplete => {
                state.pending = state.pending.saturating_sub(1);
                state.completed += 1;
            }
            _ => {}
        }
        Ok(())
    }
}
```

The fold mutates the state in place. It's pure in spirit — the same sequence of events always produces the same state — but the runtime gives you `&mut State` rather than `(state, event) -> state` for the obvious performance reason. The discipline is on you to keep the fold deterministic.

## The adapter

`CortexAdapter` is what owns the state, drives the fold, and exposes the query surface. You construct it against a RedEX file and a fold:

```rust
use net::adapter::net::cortex::{CortexAdapter, CortexAdapterConfig};
use net::adapter::net::redex::RedexFileConfig;
use net::adapter::net::channel::ChannelName;

let adapter = CortexAdapter::open(
    &redex,
    &ChannelName::new("tasks")?,
    RedexFileConfig::default(),
    CortexAdapterConfig::default(),
    TaskCountFold,
    TaskCount::default(),
)?;
```

Behind the scenes, the adapter opens the RedEX file, spawns a fold task that subscribes to the tail, applies events as they arrive, and persists the resulting state in an `Arc<RwLock<State>>`. Readers take a brief read lock to query; the fold task takes a write lock to mutate.

## Querying

The state is yours to query however makes sense. CortEX gives you the `Arc<RwLock<State>>` directly — there's no separate query API; you just read the state:

```rust
let state = adapter.state();
let s = state.read();
println!("pending: {}, completed: {}", s.pending, s.completed);
```

For more structured state types, the SDK ships a query builder pattern that scans
the state with a fluent surface. The tasks adapter that comes with CortEX uses it.
The other bindings take the same filter as one argument to a list call
(`listTasks`, `list_tasks`, `List`) instead of a builder:

```rust
let pending = db.tasks().state().read()
    .query()
    .where_status(TaskStatus::Pending)
    .order_by(OrderBy::CreatedDesc)
    .limit(20)
    .collect();
```

```typescript
const pending = db.tasks!.listTasks({
  status: TaskStatus.Pending,
  orderBy: TasksOrderBy.CreatedDesc,
  limit: 20,
});
```

```python
pending = db.tasks.list_tasks(
    status="pending", order_by="created_desc", limit=20
)
```

```go
tasks, err := db.Tasks()
if err != nil {
    return err
}
pending, err := tasks.List(&net.TasksFilter{
    Status:  "pending",
    OrderBy: "created_desc",
    Limit:   20,
})
```

Rust can also look a task up by id directly. The other bindings have no lookup by
id; filter a list call instead:

```rust
let found = db.tasks().state().read().find_unique(task_id).cloned();
```

Query performance is whatever your state implementation makes it. The tasks adapter, scanning 10,000 entries with a filter and a sort, runs in the low hundreds of microseconds on a modern laptop — cheap enough to call inside a hot loop.

## Reacting to changes

The adapter's watch emits the current filter result whenever it changes. In Rust,
`watch()` returns a builder you filter and then turn into a stream; TypeScript's
`watch()` and Python's `watch_tasks()` take the filter as arguments. The semantics
are deliberately tuned for UI consumers and reactive workloads:

```rust
use futures::StreamExt;

let mut stream = Box::pin(
    db.tasks()
        .watch()
        .where_status(TaskStatus::Pending)
        .order_by(OrderBy::CreatedDesc)
        .stream(),
);

while let Some(current_pending) = stream.next().await {
    render(&current_pending);
}
```

```typescript
const stream = await db.tasks!.watch({
  status: TaskStatus.Pending,
  orderBy: TasksOrderBy.CreatedDesc,
});

for await (const currentPending of stream) {
  render(currentPending);
}
```

```python
stream = db.tasks.watch_tasks(status="pending", order_by="created_desc")

for current_pending in stream:
    render(current_pending)
```

Go has no standalone watch stream; it gets the same updates from
`SnapshotAndWatch`, shown below.

A few semantics worth knowing about:

- **The first emission is immediate.** No round trip, no wait — you get the current filter result the moment you ask for the next item.
- **Emissions are deduplicated.** An event that doesn't change the filter result doesn't wake the consumer.
- **The channel has a single slot.** If a fast fold produces multiple updates before the consumer reads, intermediate results are dropped in favor of the latest. "Drop intermediate, final state is correct."
- **Cancellation is automatic.** Drop the stream and the watcher's internal task notices and exits. In TypeScript, breaking out of `for await` closes it; in Python, call `close()` on the iterator to stop early.

For the common "render current state then react to deltas" pattern, the SDK gives
you `snapshot_and_watch` (`snapshotAndWatch` in TypeScript, `SnapshotAndWatch` in
Go, `snapshot_and_watch_tasks` in Python), which folds the initial emission and
subsequent updates into a single helper:

```rust
let watcher = db.tasks().watch().where_status(TaskStatus::Pending);
let (snapshot, mut stream) = db.tasks().snapshot_and_watch(watcher);

render(&snapshot);  // current state, no waiting
while let Some(delta) = stream.next().await {
    render(&delta);  // subsequent updates only
}
```

```typescript
const { snapshot, updates } = await db.tasks!.snapshotAndWatch({
  status: TaskStatus.Pending,
});

render(snapshot); // current state, no waiting
for await (const delta of updates) {
  render(delta); // subsequent updates only
}
```

```python
snapshot, updates = db.tasks.snapshot_and_watch_tasks(status="pending")

render(snapshot)  # current state, no waiting
for delta in updates:
    render(delta)  # subsequent updates only
```

```go
snapshot, updates, errs, err := tasks.SnapshotAndWatch(ctx, &net.TasksFilter{
    Status: "pending",
})
if err != nil {
    return err
}

render(snapshot) // current state, no waiting
for delta := range updates {
    render(delta) // subsequent updates only
}
if err := <-errs; err != nil {
    return err
}
```

## Snapshots and restore

A long-lived fold over a long log gets expensive to replay from genesis.
Snapshots let you checkpoint the state and resume from the checkpoint plus the
events that came after. For a custom adapter this is Rust-only, like the adapter
itself:

```rust
let (state_bytes, last_seq) = adapter.snapshot()?;
// Persist (state_bytes, last_seq) wherever fits. `last_seq` is an
// `Option<u64>` — `None` if no events had been folded yet.

let resumed = CortexAdapter::open_from_snapshot(
    &redex,
    &ChannelName::new("tasks")?,
    RedexFileConfig::default(),
    CortexAdapterConfig::default(),
    TaskCountFold,
    &state_bytes,
    last_seq,
)?;
```

The snapshot is the state's serialized bytes plus the sequence number of the last event folded into it. On restore, the adapter deserializes the state, opens the RedEX log, and starts the fold from `last_seq + 1` — so pre-snapshot events never re-fold, and the resumed adapter is byte-identical to where it left off.

For applications that use the higher-level NetDB facade, you get whole-stack
snapshots in one call, in every binding:

```rust
let bundle = db.snapshot()?;
let db2 = NetDb::builder(redex)
    .origin(origin_hash)
    .with_tasks()
    .with_memories()
    .build_from_snapshot(&bundle)
    .await?;
```

```typescript
const bundle = db.snapshot();
const db2 = await NetDb.openFromSnapshot(
  { originHash, withTasks: true, withMemories: true },
  bundle,
);
```

```python
bundle = db.snapshot()
db2 = NetDb.open_from_snapshot(
    bundle, origin_hash=origin_hash, with_tasks=True, with_memories=True
)
```

```go
bundle, err := db.Snapshot()
if err != nil {
    return err
}
db2, err := net.OpenNetDbFromSnapshot(redex, net.NetDbConfig{
    OriginHash: originHash, WithTasks: true, WithMemories: true,
}, bundle)
```

The bundle is a single postcard-serializable structure covering every adapter the
NetDB knows about. In Rust it is a `NetDbSnapshot` value and `bundle.encode()`
flattens it to a blob for persistence; the other bindings hand back that blob
directly (a `NetDbBundle` whose `stateBytes` hold it, in TypeScript). A bundle
captured in one binding restores in any other. Encode and decode run in tens of
microseconds at the 1k-entry scale; the bundle is 60–70% smaller than the
equivalent JSON.

## The two domain models that ship

CortEX comes with two reference folds: tasks and memories. Tasks model long-running workloads with an explicit lifecycle (`Pending`, `Completed`); memories model durable observations a daemon needs across restarts. Both are useful out of the box, and both are worked examples of how to write your own fold.

You don't have to use them. They live alongside any folds you write yourself; CortEX is happy to drive multiple folds against the same RedEX log, or different folds against different logs, and the NetDB facade composes them all under one query surface.

### The adapter types, by binding

Both models ship as adapters you can open standalone against a `Redex`, or
reach through a `NetDb` that composes them.

|                         | Rust                                                  | TypeScript                                  | Python                                      | Go                                           |
| ----------------------- | ----------------------------------------------------- | ------------------------------------------- | ------------------------------------------- | -------------------------------------------- |
| Log manager             | `cortex::Redex::new()`, `.with_persistent_dir(path)`  | `new Redex(opts)`                           | `Redex(persistent_dir=None)`                | `NewRedex(dir)`                              |
| Open tasks              | `cortex::TasksAdapter::open(&redex, origin)`          | `TasksAdapter.open(redex, originHash)`      | `TasksAdapter.open(redex, origin_hash)`     | `OpenTasks(redex, originHash, persistent)`   |
| Open memories           | `cortex::MemoriesAdapter::open(&redex, origin)`       | `MemoriesAdapter.open(redex, originHash)`   | `MemoriesAdapter.open(redex, origin_hash)`  | `OpenMemories(redex, originHash, persistent)` |
| Compose both            | `cortex::NetDb::builder(redex)`                       | `NetDb.open(config)`                        | `NetDb.open(origin_hash=..., ...)`          | `OpenNetDb(redex, cfg)`                      |
| Typed handles           | `db.tasks()` / `db.memories()`                        | `db.tasks` / `db.memories` (getters)        | `db.tasks` / `db.memories` (properties)     | `db.Tasks()` / `db.Memories()`               |
| Initial result + deltas | `adapter.snapshot_and_watch(watcher)`                 | `snapshotAndWatch(filter)`                  | `snapshot_and_watch_tasks` / `..._memories` | `SnapshotAndWatch(ctx, filter)`              |
| Persist                 | `db.snapshot()` → `NetDbSnapshot`                     | `db.snapshot()` → `NetDbBundle`             | `db.snapshot()` → `bytes`                   | `db.Snapshot()` → `[]byte`                   |
| Restore                 | `NetDbBuilder::build_from_snapshot(&bundle)`          | `NetDb.openFromSnapshot(config, bundle)`    | `NetDb.open_from_snapshot(bundle, ...)`     | `OpenNetDbFromSnapshot(redex, cfg, bundle)`  |

In TypeScript and Python, `NetDb.open` builds its own `Redex` from the config
(`persistentDir` / `persistent_dir`) rather than taking one, and the typed handles
are `null` / `None` for a model that wasn't enabled. Go's `db.Tasks()` and
`db.Memories()` return `(adapter, error)`.

Python also exposes context managers (`tasks_cm`, `memories_cm` in
`net_sdk.cortex`) that open an adapter and close it on scope exit, so you don't
leak a handle on an exception path. Go returns `(*TasksAdapter, error)` from
`OpenTasks` and requires an explicit `Close()`; its mutation methods (`Create`,
`Rename`, `Complete`, `Delete`) each return the sequence number of the event they
appended, which is what you pass to `WaitForSeq` for read-your-writes.

The snapshot-and-watch call is the important one: it hands back the current state
_and_ the delta stream as one atomic operation, so nothing lands between your
initial read and the start of watching. Reaching for a separate list-then-subscribe
is the bug it exists to prevent.

## Failure handling

Folds can fail. An event with a bad payload, a logic bug in the fold, an underflow
on a counter — all of these manifest as an `Err` from `apply()`. The runtime's
response is configurable on `CortexAdapterConfig` when you open a custom adapter,
so the choice is Rust-only; the built-in adapters run with `Stop` in every
binding:

| `FoldErrorPolicy` | Behavior on `apply()` error                                                                          |
| ----------------- | ---------------------------------------------------------------------------------------------------- |
| `Stop` (default)  | Fold task exits. A pending wait for a seq it never reached returns an error; it does not hang.        |
| `LogAndContinue`  | Event is skipped; state keeps advancing. Useful for survivable bad-data cases.                       |

`Stop` is the right default for code that should be correct. `LogAndContinue` is for production cases where one bad event shouldn't take down the whole fold; pair it with a metric so you can see how often it fires.

One exception applies under both policies: an `apply()` that returns
`RedexError::Decode` marks a corrupt event, and the fold skips it and carries on,
so a single undecodable event cannot wedge the fold task. Return a different
`RedexError` variant for errors that should stop the fold under `Stop`.

## Read-after-write

CortEX is eventually consistent against its own producer — appending an event to RedEX and immediately reading the state can return a stale view, because the fold task hasn't gotten there yet. For workflows that need read-your-writes, `adapter.wait_for_seq(seq)` is the barrier:

```rust
let seq = adapter.ingest(envelope)?;
let _ = adapter.wait_for_seq(seq).await;

// State now reflects the just-appended event.
let state = adapter.state();
let view = state.read();
```

The typed adapters carry the same barrier in every binding, and their writes
return the seq to wait on:

```rust
let seq = db.tasks().create(7, "ship docs", now_ns)?;
let _ = db.tasks().wait_for_seq(seq).await;
```

```typescript
const seq = db.tasks!.create(7n, 'ship docs', nowNs);
await db.tasks!.waitForSeq(seq);
```

```python
seq = db.tasks.create(7, "ship docs", now_ns)
db.tasks.wait_for_seq(seq)
```

```go
seq, err := tasks.Create(7, "ship docs", nowNs)
if err != nil {
    return err
}
err = tasks.WaitForSeq(seq, 0) // 0 waits with no timeout
```

`wait_for_seq` resolves when the fold task has processed every event up to and
including `seq` (an event skipped as undecodable counts as processed), and fails
if the fold stopped before getting there: `Err` in Rust, a rejected promise or
raised `CortexError` in TypeScript and Python, an error in Go. For most flows you
won't need it — the read-vs-write race is small enough that polling-style
consumers don't notice — but when you do need it, it's the right primitive.

### `WriteToken` — the portable form

A bare `seq` only means something if you already know which channel it's in.
The ingest paths also hand back a **`WriteToken`**, and the typed adapters build
one with `token(seq)`: the address of a write as `(origin_hash, channel_hash,
seq)` — which chain, which channel, and which event in it. Pass it to
`wait_for_token` with a deadline instead. On a custom adapter (Rust only),
`ingest_with_token` returns the token:

```rust
let token = adapter.ingest_with_token(envelope)?;          // WriteToken
adapter.wait_for_token(token, Duration::from_millis(250)).await?;
```

On the typed adapters, which every binding has, build the token from the seq a
write returned:

```rust
let seq = db.tasks().create(7, "ship docs", now_ns)?;
let token = db.tasks().token(seq);
db.tasks().wait_for_token(token, Duration::from_millis(250)).await?;
```

```typescript
const seq = db.tasks!.create(7n, 'ship docs', nowNs);
await db.tasks!.waitForToken(db.tasks!.token(seq), 250); // deadline in ms
```

```python
seq = db.tasks.create(7, "ship docs", now_ns)
db.tasks.wait_for_token(db.tasks.token(seq), deadline_ms=250)
```

```go
seq, err := tasks.Create(7, "ship docs", nowNs)
if err != nil {
    return err
}
err = tasks.WaitForToken(tasks.Token(seq), 250*time.Millisecond)
```

`poll_for_token` is the non-blocking Rust form, on both `TasksAdapter` and
`MemoriesAdapter`; in Python and Go, a zero deadline makes the same check without
waiting. The token round-trips through every binding as a typed value, so a
write's address can travel with a payload to whoever needs to wait on it.

> **Tokens are not capabilities.** A `WriteToken` is plain in-process data with
> public fields — unsigned, and forgeable by anything in the same process. The
> guarantee comes from the _adapter_, not the token: an adapter bound to origin
> X rejects any token whose `origin_hash` isn't X, with `WrongOrigin`, and any
> token issued for another channel, with `WrongChannel` (sequence numbers are
> per channel, so a Tasks token must not pass on Memories). So a
> token arriving over the wire is untrusted input that the receiving side
> validates by virtue of which adapter it hands the token to. Don't synthesise
> tokens in application code — a hand-rolled one that matches no real ingest
> just hangs until the deadline.

Concurrency is bounded. There's a per-channel cap on simultaneous
`wait_for_token` permits (and a process-wide cap you can install), so a flood of
waiters fails fast rather than accumulating.

## When CortEX is the wrong tool

Two cases:

**You don't need queries.** If your application reads events directly from the bus and doesn't materialize state, you're using the bus and RedEX without needing CortEX on top. Adding a fold to a workload that doesn't query state is dead weight.

**Your state doesn't compose with event sourcing.** Folds are powerful, but they aren't free — every read of the state pays the cost of having computed it. If your "state" is a derived view that you'd be better served computing on demand against a database, do that instead. CortEX is for state where the fold makes sense; some state is better materialized differently.

The common case sits in the middle: you have events, you have a question to ask about the cumulative result, and a fold is the cleanest way to keep an answer to that question always available. That's the sweet spot.
