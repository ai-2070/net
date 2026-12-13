# CortEX — folded queryable state on top of RedEX

CortEX takes a RedEX tail and folds each event into an **in-memory state struct**. The state lives in your process; queries are direct memory access (sub-microsecond on M1-class hardware), not a network round-trip. It's what you reach for when "I want SQLite-shaped queries over the event stream" or "I want to subscribe to changes to a derived state" — the substrate's answer to materialized views, but local.

Two adapters ship in-tree: **`TasksAdapter`** (id + title + status + created/updated timestamps) and **`MemoriesAdapter`** (id + content + tags + source + pinned flag). Every binding has both, and every binding has **`ViewAdapter`**, a keyed read model over JSON events that you describe as data instead of writing a fold (see **Views** below). A custom adapter with your own fold code is Rust-only: `CortexAdapter::open(&redex, &channel, redex_config, adapter_config, fold, initial_state)` with your own `State` and a `RedexFold<State>` impl. The TypeScript, Python, Go and C bindings do not expose `CortexAdapter`.

If you want both models under one handle, see **NetDB** at the end.

---

## Mental model

- **A `CortexAdapter<State>` owns one RedEX file** and runs a fold loop over its tail. State is `Arc<RwLock<State>>`; queries read-lock, fold-step writes. The typed adapters use fixed channels: `cortex/tasks` and `cortex/memories`.
- **`State` is yours.** `TasksState` and `MemoriesState` are the shipped examples; your own adapter can hold anything — `HashMap`, `Vec`, a custom indexed structure.
- **The fold runs on a tokio task.** Two watermarks track it: `folded_through_seq()` (every event the fold processed, including skipped ones) and `applied_through_seq()` (a strict prefix of events that actually applied). `wait_for_seq` waits on the first; `wait_for_token` waits on the second. Seqs are per RedEX file.
- **State changes ride `changes()` / `changes_with_lag()`** on `CortexAdapter` (reach it from a typed adapter with `as_cortex()`). Subscribers see one `u64` (or `ChangeEvent::Seq(u64)`) per fold step — pair with `state().read()` to materialize the change.
- **Snapshots are first-class.** `adapter.snapshot()` returns `(state_bytes, last_seq)` (postcard state, `Option<u64>` seq); `CortexAdapter::open_from_snapshot(.., &state_bytes, last_seq)` restores the state and resumes the fold at `last_seq + 1`. Pair with retention to avoid replaying every event on restart.
- **Watchers are cheap.** `tasks.watch()` returns a `TasksWatcher` builder; its `.stream()` yields the current filter result, then the new result each time it changes. Many concurrent watchers fan out from the same fold task.
- **No cross-adapter consistency.** Each adapter folds its own RedEX file; there's no global transaction across adapters. NetDB exposes them under one handle for convenience, not for cross-adapter atomicity.

---

## When to reach for CortEX

| Need | Use |
|---|---|
| "One row per key, built from JSON events" (counters, latest status, totals, recent history) | `ViewAdapter` with a config — every binding, no fold to write |
| "I want SQLite-shaped queries on the event stream" | `CortexAdapter<MyState>` with a custom fold + indexed state (Rust) |
| "I want to react to changes in derived state" | `snapshot_and_watch` on a typed adapter, or `as_cortex().changes()` / `changes_with_lag()` (Rust) |
| "Tasks list / memories list with status filters" | `TasksAdapter` / `MemoriesAdapter` directly |
| "Fast restart with hot state" | `adapter.snapshot()` → persist `(state_bytes, last_seq)`; `open_from_snapshot` on startup |
| "Read my own write deterministically" | Every write (`create`, `complete`, …) returns the RedEX **seq**; take it from the last write you need and `wait_for_token(tasks.token(seq), deadline)`, which waits until it is applied (see `dataforts.md` § Read-your-writes). `wait_for_seq(seq)` only waits until it is folded, which includes a skipped event |

---

## Rust

```rust
use futures::StreamExt;
use net::adapter::net::cortex::tasks::{TaskStatus, TasksAdapter, TasksFilter};
use net::adapter::net::redex::{Redex, RedexFileConfig};

let redex = Redex::new().with_persistent_dir("/var/lib/net/redex");
let tasks = TasksAdapter::open_with_config(
    &redex,
    0xDEAD_BEEF_u64,                 // origin_hash; binds WriteTokens
    RedexFileConfig::new().with_persistent(true),
)
.await?;                             // channel is fixed: "cortex/tasks"

// Ingest — the fold runs asynchronously; `create` returns the RedEX seq.
// `now_ns` is a wall-clock nanosecond stamp you supply.
let now_ns = std::time::SystemTime::now()
    .duration_since(std::time::UNIX_EPOCH)?.as_nanos() as u64;
tasks.create(1, "first", now_ns)?;
let seq = tasks.complete(1, now_ns)?;   // the LAST write you need to see

// Read-your-writes: wait until the fold has APPLIED that write. The token
// watermark is a strict prefix of applied events, so this also covers the
// earlier `create`. Not `wait_for_seq`: it also counts events the fold
// skipped, so it can return while the write never reached state. See
// `dataforts.md` § Read-your-writes.
tasks
    .wait_for_token(tasks.token(seq), std::time::Duration::from_millis(250))
    .await?;

// Read the in-memory state
{
    let state = tasks.state();
    let s = state.read();
    let pending = s.find_many(&TasksFilter {
        status: Some(TaskStatus::Pending),
        ..Default::default()
    });
    println!("{} pending", pending.len());
}

// React to changes: the current result first, then one per change
let mut pending = Box::pin(tasks.watch().where_status(TaskStatus::Pending).stream());
while let Some(current) = pending.next().await {
    // current: Vec<Task>
}

tasks.close()?;
```

**Key facts:**
- `TasksAdapter::open(&redex, origin_hash)` / `open_with_config(&redex, origin_hash, RedexFileConfig)` are **async**: they wait for the fold to catch up on existing events before returning. `MemoriesAdapter` has the same pair. There is no channel argument. A `WriteToken` is `(origin_hash, channel_hash, seq)` — `wait_for_token` rejects a token from a different origin (`WrongOrigin`) or a different channel (`WrongChannel`).
- The fold loop runs on a tokio task; `tasks.is_running()` reports liveness. `tasks.close()` stops it.
- `state()` returns `Arc<RwLock<TasksState>>`. Queries take `state.read()` and use `find_unique(id)` / `find_many(&filter)` / `count_where(&filter)`, or the builder `state.read().query().where_status(..).order_by(..).limit(..).collect()`. Writes go through `create / rename / complete / delete` — never mutate `state.write()` directly (you'd diverge from the RedEX log).
- `changes()` returns a `Stream<Item = u64>`; `changes_with_lag()` returns `Stream<Item = ChangeEvent>`. `ChangeEvent` has exactly two **tuple** variants — `Seq(u64)` per fold step, and `Lagged(u64)` carrying how many notifications were dropped when the broadcast buffer (64) overflowed. Match with parens, not braces. Use the latter when you can't tolerate silently dropped notifications. By the time you see `Lagged`, `state()` already reflects past those events — the value is observability, not a gap you have to replay.
- `applied_through_seq()` vs. `folded_through_seq()`: the former is what `wait_for_token` waits on (events that actually applied to state); the latter is what `wait_for_seq` waits on and includes events the fold skipped (an undecodable event, or any error under `FoldErrorPolicy::LogAndContinue`).
- `snapshot_and_watch(watcher)` is the atomic "give me the current result + a stream of later changes" primitive; it returns `(Vec<Task>, stream)`. Avoid reading the state and then calling `watch()` separately — a mutation between the two is easy to mishandle.

## Python

```python
import time

from net_sdk.cortex import CortexError, TasksAdapter
from net_sdk.redex import Redex

redex = Redex(persistent_dir="/var/lib/net/redex")
tasks = TasksAdapter.open(redex, 0xDEAD_BEEF, persistent=True)  # channel is fixed

tasks.create(1, "first", time.time_ns())
seq = tasks.complete(1, time.time_ns())  # the LAST write you need to see

# RYW — block until the fold has APPLIED that write (and so every earlier
# one). wait_for_seq is weaker: it also counts events the fold skipped.
tasks.wait_for_token(tasks.token(seq), deadline_ms=250)
# (deadline_ms=0 is a non-blocking poll — raises CortexError if not yet applied)

pending = tasks.list_tasks(status="pending", order_by="created_desc")
print(len(pending), "pending")

# Current result plus every later change, captured atomically
snapshot, updates = tasks.snapshot_and_watch_tasks(status="pending")
for batch in updates:  # blocks; each batch is the whole filtered list
    ...                # call updates.close() to stop

tasks.close()
```

**Key facts:**
- `TasksAdapter.open(redex, origin_hash, persistent=False)` takes no other options: the channel is fixed (`cortex/tasks`) and there are no retention arguments. `MemoriesAdapter.open` is the same. `net_sdk.cortex.tasks_cm` / `memories_cm` open an adapter and close it on scope exit.
- There is no `state()` in Python. Query with `list_tasks(...)`, whose keyword-only filters are `status` (`"pending"` / `"completed"`), `title_contains`, `created_after_ns`, `created_before_ns`, `updated_after_ns`, `updated_before_ns`, `order_by` (`"id_asc"` … `"updated_desc"`) and `limit`. It returns `Task` objects (`id`, `title`, `status`, `created_ns`, `updated_ns`). `count()` is the unfiltered total.
- `watch_tasks(...)` takes the same filters and returns a blocking iterator: the current result first, then the new result on each change; `close()` stops it. `snapshot_and_watch_tasks(...)` returns `(snapshot, iterator)` in one call — prefer it to `list_tasks` + `watch_tasks`, which race.
- The iterators are sync only. For asyncio, wrap the adapter in `net.AsyncTasksAdapter(tasks)`, whose `wait_for_seq`, `wait_for_token`, `watch_tasks` and `snapshot_and_watch_tasks` are awaitable and yield async iterators.
- `wait_for_token(token, deadline_ms=1000)`; `deadline_ms=0` is a non-blocking poll (synchronous applied-vs-token check; raises `CortexError` if not applied yet).
- `CortexError` is the catchable for adapter-boundary failures (fold stopped, RedEX I/O, a rejected token).

## Node

```ts
import { Redex, TasksAdapter, TaskStatus, TasksOrderBy } from '@net-mesh/sdk';

const redex = new Redex({ persistentDir: '/var/lib/net/redex' });
const tasks = await TasksAdapter.open(redex, 0xDEAD_BEEFn, { persistent: true });

const nowNs = () => BigInt(Date.now()) * 1_000_000n;
tasks.create(1n, 'first', nowNs());
const seq = tasks.complete(1n, nowNs());  // the LAST write you need to see

// Applied, not just folded: waitForSeq would also count a skipped event.
await tasks.waitForToken(tasks.token(seq), 250);  // deadlineMs

const pending = tasks.listTasks({
  status: TaskStatus.Pending,
  orderBy: TasksOrderBy.CreatedDesc,
});

const { snapshot, updates } = await tasks.snapshotAndWatch({ status: TaskStatus.Pending });
for await (const batch of updates) {
  // batch: Task[] — the whole filtered list after a change
}

tasks.close();
```

**Key facts:**
- `BigInt` everywhere ids / origin hashes / timestamps / seqs live — JS `Number` loses precision past 2^53. `limit` and `deadlineMs` are plain numbers.
- `TasksAdapter.open(redex, originHash, { persistent })` and `MemoriesAdapter.open` are async; `create` / `complete` / `listTasks` / `close` are sync.
- `watch(filter)` and `snapshotAndWatch(filter)` return promises; `await` them, then `for await` the iterable. Breaking out of the loop closes the native iterator.
- `waitForToken(token, deadlineMs)` rejects with `CortexError` on timeout / fold-stopped / a token from another origin or channel; with `deadlineMs` `0` it resolves only if the write is already applied. Tokens come from `tasks.token(seq)` (or `WriteToken.fromString`); `WriteToken` has no public constructor.

## Go

```go
import "github.com/ai-2070/net/go"

redex := net.NewRedex("/var/lib/net/redex") // "" for heap-only
defer redex.Free()

tasks, err := net.OpenTasks(redex, /*originHash*/ uint64(0xDEADBEEF), /*persistent*/ true)
if err != nil { /* … */ }
defer tasks.Close()

seq, _ := tasks.Create(1, "first", uint64(time.Now().UnixNano())) // CRUD returns the seq
tasks.Complete(1, uint64(time.Now().UnixNano()))

// RYW: Token(seq) names the write by this adapter's origin, channel and seq
if err := tasks.WaitForToken(tasks.Token(seq), 250*time.Millisecond); err != nil { /* … */ }
// timeout 0 = non-blocking poll (unlike WaitForSeq, where 0 waits forever)
if err := tasks.WaitForToken(tasks.Token(seq), 0); err != nil { /* net.ErrTokenTimeout if not yet applied */ }
// Context-aware variant
ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
defer cancel()
if err := tasks.WaitForTokenContext(ctx, tasks.Token(seq)); err != nil { /* … */ }

all, _ := tasks.List(nil) // includes task 1 once its token was applied
```

**Key facts:**
- `WaitForToken(token, timeout)` blocks the calling goroutine; a zero timeout is a non-blocking applied-vs-token check (`ErrTokenTimeout` if not yet applied).
- `WaitForTokenContext(ctx, token)` checks `ctx` before every native wait and waits in slices of at most 50 ms, so cancellation is noticed within one slice, and a context that is already done returns its error even for an applied token.
- The origin check is on the **origin hash**, not the adapter object: another adapter opened with the same origin **on the same channel** accepts the token, but only once its own fold has applied that seq. A different origin is `ErrWrongOrigin`.
- **A token is `(origin, channel, seq)`.** Sequence numbers are per channel, so `Token(seq)` stamps the adapter's channel (`ChannelHash()`), and an adapter refuses a token from another channel with `ErrWrongChannel` — a `Tasks` token waited on through a `Memories` adapter with the same origin fails at once instead of comparing against Memories' unrelated numbering.
- Go has no standalone watch stream: `SnapshotAndWatch(ctx, filter)` returns `(snapshot, updates, errs, err)`, and cancelling `ctx` ends it.

## C

```c
#include "net_cortex.h"

net_redex_t* redex = net_redex_new(NULL);  /* NULL = heap-only */
net_tasks_adapter_t* tasks;
net_tasks_adapter_open(redex, /*origin_hash*/ 0xDEADBEEFULL, /*persistent*/ 0, &tasks);

uint64_t seq, channel;
net_tasks_create(tasks, /*id*/ 1, "first", /*now_ns*/ 0, &seq);
net_tasks_channel_hash(tasks, &channel);  // the token's middle field

// RYW: the token is (origin_hash, channel_hash, seq)
int rc = net_tasks_wait_for_token(tasks, 0xDEADBEEFULL, channel, seq, /*timeout_ms*/ 250);
// timeout_ms == 0 is a non-blocking poll; -104 wrong origin, -160 wrong channel

net_tasks_adapter_close(tasks);
net_tasks_adapter_free(tasks);
net_redex_free(redex);
```

**Key facts:**
- `net_tasks_wait_for_token` / `net_memories_wait_for_token` run the wait inside `std::panic::catch_unwind`; a panic there surfaces as `NET_ERR_PANIC` (-108) rather than unwinding across `extern "C"`.
- `timeout_ms == 0` is a non-blocking poll for the token wait; for `net_tasks_wait_for_seq` it waits indefinitely.
- Lists and watch emissions come back as JSON strings (`net_tasks_list`, `net_tasks_snapshot_and_watch`, `net_tasks_watch_next`); free them with `net_free_string`.

---

## Views — a read model described as data

`ViewAdapter` folds a channel of **JSON** events into one row per key. You give it a config; the fold runs in the Rust core and no caller code runs inside it, which is why TypeScript, Python, Go and C all have it.

```json
{
  "key": "/order",
  "fields": {
    "status":  { "op": "last", "path": "/status" },
    "events":  { "op": "count" },
    "total":   { "op": "sum", "path": "/amount" },
    "history": { "op": "append", "path": "/status", "cap": 50 }
  },
  "delete_when": { "path": "/status", "equals": "deleted" }
}
```

| Binding | Open | Write | Read |
|---|---|---|---|
| Rust (`net_sdk::cortex`) | `ViewAdapter::open(&redex, &channel, origin, ViewConfig::from_json(text)?).await` | `ingest(&value)` / `ingest_json(text)` | `get(&["o1"])`, `list(&ViewListOptions { .. })`, `watch(&key)`, `stats()` |
| TypeScript (`@net-mesh/sdk`) | `await ViewAdapter.open(redex, channel, originHash, config)` | `ingest(event)` | `get(key)`, `list({ prefix, after, limit })`, `await watch(key)`, `stats()` |
| Python (`net`) | `ViewAdapter.open(redex, channel, origin_hash, config)`; `net_sdk.cortex.view_cm` closes on exit | `ingest(obj)` / `ingest_json(text)` | `get(key)`, `list(prefix=, after=, limit=)`, `watch(key)`, `stats()` |
| Go | `net.OpenView(redex, channel, originHash, config, persistent)` | `Ingest(v)` / `IngestJSON(text)` | `Get(key...)`, `GetInto(&dst, key...)`, `List(&net.ViewListOptions{..})`, `Watch(ctx, key...)`, `Stats()` |
| C (`net_cortex.h`) | `net_view_adapter_open(redex, channel, origin, config_json, persistent, &view, &err)` | `net_view_ingest(view, json, &seq)` | `net_view_get` / `net_view_list` / `net_view_watch` + `net_view_watch_next` + `net_view_watch_free` / `net_view_stats`; keys are a JSON array of strings, rows are JSON text, a missing row is `null` |

Read-your-writes is the same as the other adapters: every ingest returns a seq, and `wait_for_token(view.token(seq), deadline)` waits until it is visible.

**Config.** `path` is a JSON Pointer (`/status`, `""` for the whole event) or `$seq` / `$origin` / `$dispatch`. `key` is one path or an array (composite key); omit it for a single row. Reducers (`op`): `last`, `first`, `count` (no path), `sum` (integer; `"as": "float"` to accept any number), `min`, `max`, `append` and `set` (both need `cap`). `when` (view-level or per field) and `delete_when` take a predicate: `{path, equals}`, `{path, in: [..]}`, `{path, exists: bool}`, `{not: p}`, `{all: [..]}`, `{any: [..]}`. The config is parsed strictly: an unknown member or `op` fails the open with a message.

**Key facts:**
- **Bad events are skipped and counted, not fatal.** Non-JSON payloads and unresolvable keys skip the event; a wrong-typed or overflowing field skips only that field. `stats()` is the only trace (`payload_errors`, `key_errors`, `type_errors`, `overflow_errors`, `cap_drops`, `last_error_seq`) — monitor it. `"on_error": "stop"` halts on the first one instead.
- **Keys are strings.** `1` and `"1"` are the same row; a float, bool, null, object or array as a key component is a key error.
- **`sum` is integer-only by default** (exact `i64`, overflow is an error). A float is a type error unless `"as": "float"`. There is no decimal type: keep money in minor units.
- **A delete wins.** The deleting event's fields do not run; a later event for that key starts a fresh row. No tombstones.
- **`"envelope": "raw"`** folds a channel written with a plain RedEX `append` of JSON. The default (`"cortex"`) expects events written through the view's own `ingest` (or another CortEX ingest).
- **A snapshot restores only under the config and the origin it was taken with**, and only onto the log it was taken from (it resumes at `last_seq + 1`).
- **Not in NetDB.** A view opens standalone; `NetDb` bundles only tasks and memories.
- **TypeScript rows are plain JS values**, so any integer in a row (from any field) past `Number.MAX_SAFE_INTEGER` loses precision on the way out; carry 64-bit ids as strings. Python has no async variant yet.
- **Predicate numbers compare by value** (`1` matches `1.0`); a `set` compares by JSON text.
- **Watches end when the fold stops** (after `close`, or a halt under `"on_error": "stop"`).
- **What a view cannot say:** arithmetic between fields, joins across keys, computed keys, non-JSON events. Those need a Rust fold.

---

## NetDB — unified query façade

When you want Tasks + Memories under one handle, use NetDB. It bundles the enabled adapters behind per-model accessors and gives one snapshot/restore call for both. It takes only these two models; a custom `CortexAdapter` stays a separate handle.

```rust
use net::adapter::net::cortex::tasks::TaskStatus;
use net::adapter::net::redex::Redex;
use net::adapter::net::{NetDb, NetDbSnapshot, TasksFilter};

let db = NetDb::builder(Redex::new())
    .origin(origin_hash)
    .with_tasks()
    .with_memories()
    .build()
    .await?;

db.tasks().create(1, "write plan", now_ns)?;
let pending = db.tasks().state().read().find_many(&TasksFilter {
    status: Some(TaskStatus::Pending),
    limit: Some(10),
    ..Default::default()
});

// Whole-db snapshot
let bytes = db.snapshot()?.encode()?;
// later …
let bundle = NetDbSnapshot::decode(&bytes)?;
let db = NetDb::builder(Redex::new()).origin(origin_hash).with_tasks().with_memories()
    .build_from_snapshot(&bundle)
    .await?;
```

**Key facts:**
- `NetDbBuilder::build` / `build_from_snapshot` are async. `build` is failure-atomic: if the second adapter open fails after the first succeeded, the first is closed before the error propagates so no orphan fold task outlives the failed build. A build with no model enabled fails with `NoModelsEnabled`.
- `db.tasks()` / `db.memories()` panic for a model that wasn't enabled; `try_tasks()` / `try_memories()` return `Option`.
- `db.snapshot()` walks every enabled model under its own state lock (consistent **per-model**; no cross-model consistency guarantee — each model backs a separate RedEX file).
- `NetDbSnapshot::encode()` produces a single postcard blob (fallible, like `decode()`); `build_from_snapshot(&bundle)` restores every enabled model in one call. Models enabled via `with_*()` whose bundle entry is `None` are opened from scratch.
- Other bindings: TypeScript `await NetDb.open({ originHash, withTasks, withMemories })` and Python `NetDb.open(origin_hash=..., with_tasks=True, ...)` (from `net_sdk.netdb`) build their own `Redex` from `persistentDir` / `persistent_dir`; `db.tasks` / `db.memories` are properties that are `null` / `None` for a model not enabled. Go is `net.OpenNetDb(redex, net.NetDbConfig{...})` with `db.Tasks()` returning `(adapter, error)`. `snapshot()` returns `{ stateBytes }` in TypeScript and `bytes` / `[]byte` in Python and Go; restore with `NetDb.openFromSnapshot(config, bundle)`, `NetDb.open_from_snapshot(bundle, origin_hash=..., ...)` or `net.OpenNetDbFromSnapshot(redex, cfg, bundle)`. The blob is the same in every binding.

---

## Common gotchas

- **Only Rust exposes `state()`.** It returns an `Arc<RwLock<State>>`; don't write through it — writes would diverge from the RedEX log. The other bindings query through `list_tasks` / `listTasks` / `List` and have no state handle. Mutate only through the adapter's methods (`create / rename / complete / delete`), which append to the log.
- **`applied_through_seq` ≠ `folded_through_seq`.** `wait_for_token` waits on applied (events that ran through the fold); `wait_for_seq` waits on folded, which includes events the fold skipped (an undecodable event, or any error under `FoldErrorPolicy::LogAndContinue`).
- **`FoldStopped` is a real error.** The fold task stops on a non-decode error under `FoldErrorPolicy::Stop`; `wait_for_token` surfaces `WaitForTokenError::FoldStopped` and `wait_for_seq` returns `Err(folded)` rather than a silent `Ok(())`.
- **The fold loop runs on a tokio task you don't see.** If you're embedding in a non-tokio runtime, you need a tokio runtime alive in the process — the substrate uses `tokio::spawn` under the hood.
- **Two restore semantics.** `CortexAdapter::open_from_snapshot` resumes the fold at `last_seq + 1`. The typed adapters' `open_from_snapshot` treat the snapshot as another store's: `last_seq` claims nothing about the destination log, so every event in that log folds on top of the restored state.
- **Memory cost is `O(state_size)`, not `O(events)`.** Retention trim on the underlying RedEX file doesn't shrink the in-memory state — that's the fold's job (e.g., deleting a task removes it from state).
- **`TasksAdapter` and `MemoriesAdapter` are concrete examples, not the whole CortEX surface.** For keyed rows over JSON events use `ViewAdapter` (every binding). Custom adapters with your own fold code (Rust only) land via `CortexAdapter::open` with your own `State` struct + `RedexFold<State>` impl. The tasks / memories source is the reference template.

---

## When you need more

- **For the underlying log mechanics** (retention, replication, tail subscription) — see `redex.md`. CortEX sits on top.
- **For read-your-writes details** (WriteToken construction, `applied_through_seq` vs. `folded_through_seq`, FoldStopped semantics, non-blocking poll) — see `dataforts.md` § Read-your-writes.
- **For custom adapter authoring** — point at `net/crates/net/src/adapter/net/cortex/tasks/` and `cortex/memories/` as templates. The `CortexAdapter::open` + `RedexFold<State>` pair is the contract.
- **For NetDB, snapshots and restart behaviour** — see `net/crates/net/docs/STORAGE_AND_CORTEX.md`.

## Further reading

- [Folded State (CortEX)](https://ai2070.net/docs/guides/cortex-folds)
- [Querying with NetDB](https://ai2070.net/docs/guides/netdb-queries)
- [The Storage Stack](https://ai2070.net/docs/concepts/storage-stack)
