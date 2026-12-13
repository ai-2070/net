# Custom folds in TypeScript, Python and Go

**Status: direction agreed (2026-12-13): a declarative fold executed in Rust
first, the pull cursor second as the escape hatch, JSON payloads only for the
declarative form. Step 1 (Rust SDK re-exports) is done. The reducer set below
awaits sign-off before step 2 is written.**

## The gap

A Rust user can fold a RedEX log into any state they like: implement
`RedexFold<State>`, hand it to `CortexAdapter::open`, and get replay, watermarks,
read-your-writes waits, change notifications and snapshots. The other bindings
get the built-in folds only (tasks, memories, workflow, NetDB). Two tutorials and
half of `guides/cortex-folds` are Rust-only for this one reason.

The Rust SDK has the gap too, one level down: `net-mesh-sdk` re-exports neither
`CortexAdapter` nor `RedexFold` (`sdk/src/cortex.rs:70-101`), so an SDK user
writes a custom fold only by depending on the core crate directly.

## What makes this hard

The obvious design is a callback: the user writes `apply(event, state)` in their
language and Rust calls it from the fold task. Four facts about the core make
that the wrong shape.

1. **`apply` runs under the state write lock, on an async worker.** The fold task
   is a `tokio::spawn` (`cortex/adapter.rs:847`) and calls `apply` synchronously
   while holding the `parking_lot` write guard (`:1176-1178`), which neither
   re-enters nor times out. A foreign `apply` would block a runtime worker, under
   that lock, for as long as the foreign code takes.
2. **Each binding has a known way to deadlock or abort there.**
   - Node: the callback needs the JS main thread. The built-in adapters' sync
     reads take `state.read()` on that same thread, so a read issued while a fold
     is in flight waits on the fold, which waits on the main thread. The daemon
     bridge has this shape and survives it only with a 60 s timeout
     (`bindings/node/src/compute.rs:32-48`).
   - Python: the callback needs the GIL. `snapshot()` and the list methods take
     the state lock while holding the GIL (`bindings/python/src/cortex.rs:1489`,
     `:1634`). That is a lock-order inversion with no timeout.
   - Go: a callback reached from inside a runtime context must spawn an OS thread
     per call, because a Go callback that re-enters a blocking binding call
     aborts the process (GOFFI-01, `bindings/go/compute-ffi/src/lib.rs:171-223`).
     The fold task is always inside a runtime context.
3. **Replay is one `apply` per event.** Opening an adapter replays from the start
   of the log, so a callback design pays one main-thread hop, one GIL acquisition
   or one thread spawn per historical event before `open` returns.
4. **Snapshots are postcard over `State`, taken under the same lock**
   (`adapter.rs:1052-1064`). State that lives in JavaScript cannot be serialized
   by Rust, and asking the foreign side for it under the lock is hazard 2 again.

The error path is also sharp: a foreign exception has to be mapped to a
`RedexError`, and the variant chosen decides whether the event is silently
skipped or the fold halts. A stalled main thread and a bad event would look the
same.

## Two answers, in order

Most of what people want a custom fold for is a keyed view over JSON events:
latest status per order, a count per type, a running total. That needs no user
code at all, so it can run entirely in Rust and reach every binding as config
plus queries. **That is Part 1, and it ships first.**

What it cannot express is arbitrary logic. For that, **Part 2** gives the
binding a cursor to pull from, so the user's function runs in its own language
and Rust still never calls it. Part 2 may turn out not to be needed.

## Part 1: a declarative view, executed in Rust

Working name **`ViewAdapter`**. The caller describes the fold as data. Rust
decodes each event's JSON payload, maintains the state, snapshots it and answers
queries. It is a `CortexAdapter<ViewState>` with a built-in fold, bound exactly
the way the tasks and memories adapters already are.

```json
{
  "key": "/order_id",
  "fields": {
    "status":   { "last": "/status" },
    "placed":   { "first": "/at", "when": { "path": "/type", "equals": "placed" } },
    "events":   { "count": true },
    "total":    { "sum": "/amount" },
    "history":  { "append": "/status", "cap": 50 }
  },
  "delete_when": { "path": "/type", "equals": "deleted" }
}
```

- **`key`** is a JSON Pointer into the payload. Each distinct value is one row.
  Omit it for a single global row.
- **`fields`** names the row's columns. Each is one reducer over one pointer.
- **`when`**, on a field or on the whole view, applies the reducer only to events
  that match. It is how one view reads several event types.
- **`delete_when`** removes the row.

### Reducer set proposed for the first version

| Reducer | Row value | Notes |
| --- | --- | --- |
| `last` | The most recent value at the pointer | Any JSON value. |
| `first` | The first value seen | Never overwritten. |
| `count` | Number of matching events | |
| `sum` | Running total | Integers stay exact (`i64`, overflow is an error); any float makes it `f64`. |
| `min`, `max` | Smallest / largest | Numbers, or strings compared bytewise. |
| `append` | List of values, oldest first | `cap` required; the oldest drop off. |
| `set` | Distinct values | `cap` required. |

Deliberately out: arithmetic between fields, joins across keys, and computed
keys. The moment a view needs those it is a program, and Part 2 is for programs.

### Behaviour that needs to be fixed in advance

- **Payloads are JSON.** The bytes after the event header must parse as a JSON
  value. One that does not is a decode error: skipped and counted, as the
  built-in folds do with a bad event.
- **A missing key skips the event** for a keyed view. A missing field pointer
  leaves that field untouched. Neither is an error.
- **A type error is an error** (`sum` over a string): the fold stops under the
  default policy, or skips under `skip`.
- **Snapshots carry the config's hash.** Restoring into a view with a different
  config is refused, since the state would mean something else.
- **Not idempotent, like any counting fold.** `count`, `sum` and `append` double
  up if an event is re-applied after a skip. Same caveat as the Rust tutorial.

### Queries, the same in every binding

`get(key)`, `list({ prefix, limit, after })`, `count()`, `watch(key)`, plus what
every adapter has: `ingest`, `wait_for_seq`, `wait_for_token`, `snapshot`,
`open_from_snapshot`, `close`. Rows come back as JSON objects.

### Why this is the cheap one

One implementation, in Rust. A binding forwards a config string and a handful of
query calls, which is what the tasks and memories bindings already do. State is
Rust's, so snapshots work as they do today and a snapshot taken from Python
opens in Go. Replay runs at Rust speed with no boundary crossings. None of the
hazards in the previous section arise, because nothing foreign is called.

## Part 2: the binding pulls; Rust never calls user code

For logic a view cannot express.

Invert the direction. Rust owns the log, the cursor and the watermarks. The
foreign side owns the state and the loop.

A new core type, working name **`FoldCursor`**, exposes:

| Call | What it does |
| --- | --- |
| `open(redex, channel, file_config, start)` | Opens the file and positions at the start, or at `last_seq + 1` when resuming from a snapshot. |
| `next_batch(max)` | Awaits and returns up to `max` events in sequence order. |
| `commit(seq)` | The caller has applied everything through `seq`. Advances both watermarks and publishes on `changes`. |
| `skip(seq)` | The caller chose not to apply `seq`. Advances the folded watermark only, exactly as a skipped event does today. |
| `fail(reason)` | The fold cannot continue. Waiters get the same "fold stopped" result they get today. |
| `ingest`, `ingest_with_token` | Append, as on `CortexAdapter`. |
| `wait_for_seq`, `wait_for_token`, `changes` | Same contracts as `CortexAdapter`, driven by `commit`. |
| `folded_through`, `applied_through`, `close` | As today. |

It shares `CortexAdapter`'s watermark and waiter machinery; it is the adapter
with the `apply` call and the state lock removed.

On top of that, each SDK ships a small **`Fold`** wrapper in its own language
that is the thing users touch:

```ts
const counts = await Fold.open(redex, 'orders/events', {
  initial: new Map<string, number>(),
  apply(event, state) {
    const order = JSON.parse(event.payload.toString());
    state.set(order.status, (state.get(order.status) ?? 0) + 1);
  },
});

const seq = await counts.ingest(Buffer.from(JSON.stringify({ status: 'placed' })));
await counts.waitForSeq(seq);
counts.state.get('placed');
```

The wrapper runs the loop (`nextBatch` → `apply` each → `commit`) as an async
loop in TypeScript, a thread or an asyncio task in Python, and a goroutine in Go.
`apply` is plain user code on a normal thread of that language. If it throws,
the wrapper applies the error policy: `stop` calls `fail`, `skip` calls `skip`
and continues.

### What this buys

- **No Rust-to-foreign callbacks.** No thread-safe function, no GIL acquired from
  a runtime worker, no cgo trampoline, no panic-across-FFI question. Every
  hazard in the previous section is a hazard of that call and goes with it.
- **Batching for free.** Replay crosses the boundary once per batch.
- **The pieces exist.** Every binding already has a tail iterator over a RedEX
  file; `next_batch` is that plus a size. The Go and C side needs new
  symbols but no callback typedefs.
- **Errors stay in their language.** A JS exception is caught by JS code that
  decides `fail` or `skip`. Nothing is translated into a `RedexError` variant
  whose side effects the user cannot see.

### What it costs

- **State consistency is the wrapper's job.** Rust no longer holds a lock that
  makes "state and watermark" one atomic read. In TypeScript that is free
  (single-threaded: the wrapper commits after `apply` in the same tick). In
  Python and Go the wrapper holds a lock around `apply` + `commit` and around
  reads and snapshots. This is ordinary code, but it is code per language.
- **Snapshots are user bytes.** The user supplies `snapshot(state) -> bytes` and
  `restore(bytes) -> state`; the wrapper pairs the bytes with the applied
  watermark. The wrappers can default to JSON where the state is JSON-shaped.
  A snapshot is not interchangeable with a Rust `CortexAdapter` snapshot of the
  "same" state, and this design does not try to make it so.
- **It is a second type, not `CortexAdapter<State>` exposed.** A Rust fold and a
  TypeScript fold over the same log are two implementations of the same logic.
  That is already true of every binding's built-in adapters.
- **A slow consumer is the user's problem to notice.** If the loop stops pulling,
  the log grows and waiters wait. `fail` on an unhandled wrapper error and a lag
  figure (`head - folded_through`) keep that visible.

### Why not the callback design with mitigations

It can be made to work: run `apply` on a blocking thread, bound it with a
timeout, batch the events, keep state foreign-side. The daemon bindings do
roughly this. But the daemon bridge is driven by a caller-initiated `deliver`
that can be moved off the async workers; the fold driver is a spawned task that
cannot, without restructuring it into the shape proposed here anyway. The
timeout would also be load-bearing in a way it is not for daemons: a timed-out
`apply` under the default policy halts the fold permanently.

## Order of work

Each step lands with its tests; no step is started before the previous one is
green.

1. **Rust SDK re-exports** `CortexAdapter`, `RedexFold`, `CortexAdapterConfig`,
   `FoldErrorPolicy`, `StartPosition`, `ChangeEvent`, `RedexEntry`. **Done**:
   `custom_fold_is_writable_from_the_sdk_alone` in `sdk/tests/cortex_surface.rs`
   writes a fold importing only from `net_sdk::cortex`.
2. **Core `ViewAdapter`** and its SDK re-export: config parsing and validation,
   the reducers, queries, snapshot and restore, with unit tests per reducer and
   for each rule under "Behaviour that needs to be fixed in advance".
3. **TypeScript**, as the tracer binding, with vitest coverage. Judge the config
   shape and the query surface here before writing two more.
4. **Python**, then **Go and C**. The C-ABI step carries headers, the Go mirror,
   both export baselines and an ABI test in one commit.
5. **Docs.** `guides/cortex-folds` gains the view in every language; the
   capability record splits "declarative view" and "custom fold" from "built-in
   folds".
6. **Part 2, if still wanted**: core `FoldCursor`, then a tracer binding.

## Decisions

Made (2026-12-13): declarative view first, pull cursor second; JSON-only
payloads for the view.

Still needed before step 2:

1. **The reducer set and config shape above.** Anything missing that you already
   know you want, or anything in it you would cut.
2. **Names.** `ViewAdapter` and `FoldCursor` are working names.

Deferred to Part 2: the wrappers' default error policy (recommendation: stop)
and snapshot serializer defaults.

## Not in scope

- Making Rust and foreign snapshots of one logical state interchangeable.
- Adding custom folds to the NetDB bundle.
- Changing how the built-in adapters are bound.
