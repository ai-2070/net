---
title: Querying with NetDB
description: "NetDB is the query layer over CortEX folds — how to ask questions of materialized state."
---
# Querying with NetDB

NetDB is the query layer on top of CortEX. Where CortEX gives you one fold over one log with one state, NetDB bundles many folds under one handle, federates queries across them, and gives you a single snapshot/restore surface that covers your whole materialized state in one operation.

You reach for NetDB when "talk to the right CortEX adapter and read the right state" stops scaling — when you have queries that combine data from multiple folds, when you have multiple folds you want to manage as a unit, or when you want a single snapshot that captures everything at once.

## Opening a NetDB

```rust
use net::adapter::net::netdb::NetDb;

let db = NetDb::builder(redex)
    .with_tasks()
    .with_memories()
    .build()
    .await?;
```

```typescript
import { NetDb } from '@net-mesh/sdk';

const db = await NetDb.open({
  originHash: 0xabcdef01n,
  withTasks: true,
  withMemories: true,
});
```

```python
from net_sdk.netdb import NetDb

db = NetDb.open(origin_hash=0xABCDEF01, with_tasks=True, with_memories=True)
```

```go
redex := net.NewRedex("")
defer redex.Free()

db, err := net.OpenNetDb(redex, net.NetDbConfig{
	OriginHash:   0xABCDEF01,
	WithTasks:    true,
	WithMemories: true,
})
if err != nil {
	return err
}
defer db.Free()
```

In Rust, a NetDB is a builder over a `Redex` manager, which it takes by value. `with_tasks()` and `with_memories()` opt in the two shipped models; the async `build` step opens their RedEX files and starts the fold tasks. (An optional `.origin(origin_hash)` stamps the producer identity on every event the bundled adapters append.) The other bindings take the same choices as one config object, with the origin hash as a config field (required in TypeScript and Python). TypeScript and Python open their own `Redex` from that config (for disk-backed files, set `persistentDir` with `persistent: true`, or `persistent_dir` with `persistent=True`); Go's `OpenNetDb` takes a `*Redex` you created, and `Persistent: true` needs one made with `NewRedex(dir)`. From that point on, the NetDB exposes a strongly-typed handle for each enabled model.

The two named models that ship — tasks and memories — get strongly-typed accessors:

```rust
db.tasks().state().read().count_where(&filter);
db.memories().watch().where_tag("important").stream();
```

Rust's `tasks()` and `memories()` panic if the model was not enabled; `try_tasks()` and `try_memories()` are the checked forms. In TypeScript and Python, `tasks` and `memories` are properties that are `null` or `None` for a model you did not enable, and Go's `Tasks()` and `Memories()` return `ErrNetDb`. The bindings have no `count_where` and no builder-style watcher; they query and watch through the filter calls shown in the next two sections.

NetDB ships exactly these two models. A custom fold isn't registered with NetDB — in Rust you drive it with a `CortexAdapter` directly (see the [CortEX guide](/docs/guides/cortex-folds)) and manage its handle alongside the NetDB. The TypeScript, Python and Go bindings do not expose `CortexAdapter`, so custom folds are Rust-only.

## Queries

NetDB doesn't define a query language of its own. Each fold exposes its own query surface, and NetDB is the thing that keeps them composable. In Rust the two shipped folds give you a query builder; TypeScript and Go take the same fields as one filter object, and Python takes them as keyword arguments:

```rust
use net::adapter::net::cortex::tasks::{TaskStatus, OrderBy};
use net::adapter::net::cortex::memories::MemoriesFilter;

// Tasks: filter, order, paginate
let pending = db.tasks().state().read()
    .query()
    .where_status(TaskStatus::Pending)
    .order_by(OrderBy::CreatedDesc)
    .limit(50)
    .collect();

// Memories: filter by tag
let important = db.memories().state().read()
    .find_many(&MemoriesFilter {
        tag: Some("important".to_string()),
        ..Default::default()
    });
```

```typescript
import { TaskStatus, TasksOrderBy } from '@net-mesh/sdk';

// Tasks: filter, order, paginate
const pending = db.tasks!.listTasks({
  status: TaskStatus.Pending,
  orderBy: TasksOrderBy.CreatedDesc,
  limit: 50,
});

// Memories: filter by tag
const important = db.memories!.listMemories({ tag: 'important' });
```

```python
# Tasks: filter, order, paginate
pending = db.tasks.list_tasks(status="pending", order_by="created_desc", limit=50)

# Memories: filter by tag
important = db.memories.list_memories(tag="important")
```

```go
tasks, err := db.Tasks()
if err != nil {
	return err
}
// Tasks: filter, order, paginate
pending, err := tasks.List(&net.TasksFilter{
	Status:  "pending",
	OrderBy: "created_desc",
	Limit:   50,
})

memories, err := db.Memories()
if err != nil {
	return err
}
// Memories: filter by tag
important, err := memories.List(&net.MemoriesFilter{Tag: "important"})
```

The queries take a brief read lock on the state and scan in memory. For the 10,000-entry, multi-field filter case, a typical query runs in tens to hundreds of microseconds — fast enough that "always query on access" is the right pattern for most flows.

## Watchers

`watch()` works the same way it does on a CortEX adapter, but the NetDB-level handles wrap it in a slightly more ergonomic surface:

```rust
let watcher = db.tasks()
    .watch()
    .where_status(TaskStatus::Pending)
    .order_by(OrderBy::CreatedDesc);

let (current, mut stream) = db.tasks().snapshot_and_watch(watcher);
render(&current);

while let Some(update) = stream.next().await {
    render(&update);
}
```

```typescript
const { snapshot, updates } = await db.tasks!.snapshotAndWatch({
  status: TaskStatus.Pending,
  orderBy: TasksOrderBy.CreatedDesc,
});
render(snapshot);

for await (const update of updates) {
  render(update);
}
```

```python
current, updates = db.tasks.snapshot_and_watch_tasks(
    status="pending", order_by="created_desc"
)
render(current)

for update in updates:
    render(update)
```

```go
current, updates, errs, err := tasks.SnapshotAndWatch(ctx, &net.TasksFilter{
	Status:  "pending",
	OrderBy: "created_desc",
})
if err != nil {
	return err
}
render(current)

for update := range updates {
	render(update)
}
if err := <-errs; err != nil {
	return err
}
```

In the other bindings the filter goes straight into the combined call: `snapshotAndWatch` in TypeScript, `snapshot_and_watch_tasks` in Python, `SnapshotAndWatch` in Go. TypeScript and Python also have a plain watch (`watch(filter)`, `watch_tasks(...)`); Go has only `SnapshotAndWatch`, and cancelling its `ctx` ends the stream.

Watchers emit the current filter result on subscribe, then dedupe-emit on every state change that touches the filter. They're the substrate for live UIs, reactive dashboards, and anything else that needs to track state without polling.

## Federated queries (MeshDB)

The single-node query path is the foundation. The layer above it — federated queries that span folds across multiple nodes — ships as **MeshDB**, gated behind the `meshdb` feature, which is on by default in the SDK. It uses the same query AST but compiles it to a tree of fold reads and capability-routed RPCs.

Federated queries are portable structures. They travel to the nodes that have the data, execute there, and return results. There's no central coordinator and no global query plan — federation uses the same capability routing as nRPC, the same channel-roster mechanics as the bus, and the same identity guarantees as everything else.

### The MeshDB surface

The shape is the same in every binding: build a **query**, hand it to a
**runner** backed by a chain reader, and iterate the **stream** of rows.

| | TypeScript | Python | Go |
|---|---|---|---|
| Chain reader | `InMemoryChainReader` | `InMemoryChainReader` | `NewMeshDbReader()`, `Append(origin, seq, payload)` |
| Build a query | `QueryBuilder`, `MeshQuery` | `QueryBuilder`, `MeshQuery` | `QueryAt(origin, seq)`, `QueryBetween(origin, start, end)`, `QueryLatest(origin)` |
| Runner | `MeshQueryRunner` | `MeshQueryRunner` | `NewMeshDbRunner(reader)` |
| Execute | `await runner.execute(query)` → `MeshQueryStream` | `runner.execute(query)` → `list[ResultRow]` | `runner.Execute(query)` → `*MeshDbIter` |
| Consume | `for await` over the stream, or `next()` / `toArray()` | iterate the list | `it.Next()` row-at-a-time, or `it.Drain()` for all |

In Rust the same surface lives in `net_sdk::meshdb`: you implement the `ChainReader`
trait over your own storage, plan a `MeshQuery` with `MeshQueryPlanner`, and run the
plan through `LocalMeshQueryExecutor`, whose `execute` returns a `RunningQuery`
carrying a `ResultStream` of rows.

Result and option types — `ResultRow`, `JoinedRow`, `AggregateResult`,
`GroupKey`, `WindowBoundary`, `LineageEntry`, `CachePolicy`, `ExecuteOptions`,
and a `Predicate` (re-exported as `MeshDbPredicate` in TypeScript, to
disambiguate from the capability-system `Predicate`) — are exported alongside.

Lifetimes can be made explicit. Python provides `runner_cm(reader)` as a context
manager; TypeScript provides `DisposableMeshQueryRunner` for the TC39 `using`
protocol; Go has an idempotent `Free()` on the reader, query, runner and iterator,
with finalizers as a backstop.

C consumers get the same surface through `net_meshdb.h`, linked with `-lnet`
like every other header — see [Headers and Linking](/docs/sdk/c/headers-and-linking).

Errors carry a machine-readable kind. Rust returns `MeshError`, whose `kind()`
names it. Python raises `MeshDbError` with a `kind` attribute. In TypeScript the
error message carries the kind, and `parseMeshDbErrorKind` splits it out. Go wraps
`ErrMeshDb` (test with `errors.Is`); `ErrMeshDbEnd` marks the end of an iterator
and is not a failure. `ErrMeshDbEnd` itself wraps `ErrMeshDb`, so test for the
end first: `errors.Is(err, ErrMeshDb)` is also true at the end of a stream.

## Snapshots

`snapshot()` captures every enabled model's state into one bundle that encodes to a
single postcard blob. Rust returns a `NetDbSnapshot` you `encode()`; TypeScript
returns the blob as the bundle's `stateBytes`; Python and Go return the bytes
directly:

```rust
let bundle = db.snapshot()?;
write_to_disk("checkpoint.bin", &bundle.encode()?).await?;
```

```typescript
import { writeFile } from 'node:fs/promises';

const bundle = db.snapshot();
await writeFile('checkpoint.bin', bundle.stateBytes);
```

```python
bundle = db.snapshot()  # bytes
with open("checkpoint.bin", "wb") as f:
    f.write(bundle)
```

```go
bundle, err := db.Snapshot()
if err != nil {
	return err
}
err = os.WriteFile("checkpoint.bin", bundle, 0o600)
```

The bundle records, per enabled model, its state's serialized bytes and the sequence number it was last folded to. On restore, each enabled model is rehydrated from the bundle and resumes its tail from where it left off; a model you enable that has no entry in the bundle is opened from scratch, as a plain open would:

```rust
use net::adapter::net::netdb::NetDbSnapshot;

let bundle = NetDbSnapshot::decode(&bytes)?;
let db2 = NetDb::builder(redex)
    .with_tasks()
    .with_memories()
    .build_from_snapshot(&bundle)
    .await?;
```

```typescript
const db2 = await NetDb.openFromSnapshot(
  { originHash: 0xabcdef01n, withTasks: true, withMemories: true },
  { stateBytes: bytes },
);
```

```python
db2 = NetDb.open_from_snapshot(
    data, origin_hash=0xABCDEF01, with_tasks=True, with_memories=True
)
```

```go
db2, err := net.OpenNetDbFromSnapshot(redex, net.NetDbConfig{
	OriginHash:   0xABCDEF01,
	WithTasks:    true,
	WithMemories: true,
}, bytes)
```

The blob is the same in every binding, so a bundle captured in one restores in any other.

The whole-DB snapshot is the right primitive for backup, migration, and replication. It's smaller than the equivalent JSON by a healthy margin (60–70% in typical workloads), encodes in tens of microseconds at the 1k-entry scale, and round-trips deterministically.

The one limitation: postcard's encoding is tied to the field layout of your state types. If you change a fold's state struct between snapshot and restore — add a field, remove a field, change a type — the old bundle won't deserialize. The fix is to re-snapshot on upgrade; CortEX can replay from RedEX to rebuild the state, then snapshot again. There's no separate migration step because the log is the source of truth.

## When NetDB is the right level

The mental model: CortEX is the right level when you have one fold to manage. NetDB is the right level when you have many. Most production services start with a single CortEX adapter and grow into a NetDB when the second fold lands and the orchestration starts mattering.

Three signs you're ready for NetDB:

- **You're managing multiple `CortexAdapter` handles by hand.** NetDB is the bundling layer.
- **You want one snapshot for everything.** NetDB's whole-DB snapshot is the right tool.
- **You're about to write a query that crosses folds.** The federation surface is the right shape — even if you only use the single-node path today.

In all three cases, NetDB is additive over CortEX. The tasks and memories adapters are the same typed adapters whether you open them on their own or through NetDB, so moving them under one handle is a single open call. A custom fold stays a separately managed `CortexAdapter`; NetDB does not take it.
