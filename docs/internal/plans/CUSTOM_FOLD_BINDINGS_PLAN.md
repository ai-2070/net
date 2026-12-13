# Custom folds in TypeScript, Python and Go

**Status: design, awaiting sign-off. Nothing here is implemented.**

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

## Proposal: the binding pulls; Rust never calls user code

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
   `FoldErrorPolicy`, `StartPosition`. Small, independent, and required by the
   "new surface lands in the SDK first" rule.
2. **Core `FoldCursor`** with unit tests for the watermark contract (commit,
   skip, fail, resume from a snapshot seq, `wait_for_token` after a skip), plus
   the SDK re-export.
3. **Tracer binding: TypeScript.** The napi class, the `Fold` wrapper in
   `sdk-ts`, vitest coverage including replay, error policy, snapshot/restore
   and a lagging consumer. Judge the ergonomics here before writing two more.
4. **Python**, sync and asyncio forms.
5. **Go and C.** New `net_fold_cursor_*` symbols: headers, the Go mirror, both
   export baselines and an ABI test in one commit, per the C-ABI rule.
6. **Docs.** `guides/cortex-folds` gains the other languages; a capability record
   row splits "custom fold" from "built-in folds"; the two Rust-only tutorials are
   reconsidered.

## Decisions needed

1. **Pull model, as proposed, or the callback model?** Recommendation: pull.
2. **Tracer binding.** Recommendation: TypeScript first, because its
   single-threaded model is where the wrapper is simplest and the ergonomics are
   easiest to judge. Python is the alternative if it is the more requested one.
3. **Default error policy for the wrappers.** Recommendation: `stop`, matching
   Rust. A fold that silently skips events it could not apply is the worse
   default.
4. **Snapshot default.** Recommendation: no default serializer in Go (explicit
   functions), JSON default in TypeScript and Python with an override.
5. **Naming.** `FoldCursor` for the core type and `Fold` for the wrappers are
   working names.

## Not in scope

- Making Rust and foreign snapshots of one logical state interchangeable.
- Adding custom folds to the NetDB bundle.
- Changing how the built-in adapters are bound.
