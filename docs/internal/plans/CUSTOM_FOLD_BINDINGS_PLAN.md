# Custom folds in TypeScript, Python and Go

**Status: Part 1 (the declarative view) is built in the core, the Rust SDK,
TypeScript, Python, Go and C, and documented; two cubic review rounds on
PR #1589 are fixed. Steps 1 to 6 below are done.
Part 2 (the pull cursor, for folds a view cannot express) is designed here and
not started; whether it is still wanted is an open question.**

## The gap

A Rust user can fold a RedEX log into any state they like: implement
`RedexFold<State>`, hand it to `CortexAdapter::open`, and get replay, watermarks,
read-your-writes waits, change notifications and snapshots. The other bindings
get the built-in folds only (tasks, memories, workflow, NetDB). Two tutorials and
half of `guides/cortex-folds` are Rust-only for this one reason.

The Rust SDK has the gap too, one level down: `net-mesh-sdk` re-exports neither
`CortexAdapter` nor `RedexFold` (`sdk/src/cortex.rs:70-101`), so an SDK user
writes a custom fold only by depending on the core crate directly.

## The design

### What makes this hard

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

### Two answers, in order

Most of what people want a custom fold for is a keyed view over JSON events:
latest status per order, a count per type, a running total. That needs no user
code at all, so it can run entirely in Rust and reach every binding as config
plus queries. **That is Part 1, and it ships first.**

What it cannot express is arbitrary logic. For that, **Part 2** gives the
binding a cursor to pull from, so the user's function runs in its own language
and Rust still never calls it. Part 2 may turn out not to be needed.

### Part 1: a declarative view, executed in Rust

Working name **`ViewAdapter`**. The caller describes the fold as data. Rust
decodes each event's JSON payload, maintains the state, snapshots it and answers
queries. It is a `CortexAdapter<ViewState>` with a built-in fold, bound exactly
the way the tasks and memories adapters already are.

The spec below was reviewed and agreed on 2026-12-13.

```json
{
  "key": ["/tenant", "/order_id"],
  "when": { "path": "/type", "in": ["placed", "paid", "shipped", "deleted"] },
  "fields": {
    "status":   { "op": "last", "path": "/status" },
    "placed":   { "op": "first", "path": "/at",
                  "when": { "path": "/type", "equals": "placed" } },
    "events":   { "op": "count" },
    "total":    { "op": "sum", "path": "/amount" },
    "history":  { "op": "append", "path": "/status", "cap": 50 },
    "last_seq": { "op": "last", "path": "$seq" }
  },
  "delete_when": { "path": "/type", "equals": "deleted" },
  "on_error": "skip"
}
```

The config is parsed strictly: an unknown key, an unknown `op`, a missing `cap`
or a malformed pointer fails `open`. Nothing is discovered at fold time.

#### Paths

A path is a JSON Pointer into the payload (`/status`, `/items/0/sku`), or one of
three reserved names for the event itself:

| Path | Value |
| --- | --- |
| `$seq` | The RedEX sequence of the event (integer). |
| `$origin` | The producer's origin hash from the event header, as a decimal string. A `u64` does not survive a JSON number in every language. |
| `$dispatch` | The header's dispatch byte (integer). |

There is no `$timestamp`. The header's `seq_or_ts` field is a per-origin counter
or unix nanos at the producer's choice (`cortex/meta.rs`), so the view cannot
promise a time. A producer that wants one writes it into the payload.

#### Envelope

`"envelope": "cortex"` (the default) expects each log entry to be a 24-byte
CortEX event header followed by the JSON payload, which is what the view's own
`ingest` and every other CortEX ingest writes. A header checksum of zero means
"unchecked"; any other value must match or the event is a payload error.

`"envelope": "raw"` treats the whole entry as the JSON payload, so a view can
fold a log written by a plain RedEX `append`. `$origin` and `$dispatch` are
rejected at open under a raw envelope, since there is no header to read. This
was added during implementation: without it a view could only read events
written through a CortEX ingest, and the other bindings' ordinary logs are raw.

#### Keys

- `key` is one path or an array of paths. Omitted, the view has a single row.
- Each component is canonicalised to a string: a string as is, an integer in
  decimal. So `1` and `"1"` are the same row. A float, boolean, null, object or
  array as a key component is a key error (see errors).
- A composite key is the tuple of its components. `get` takes the same tuple;
  `list` takes a prefix of leading components.

#### Reducers

| `op` | Row value | Notes |
| --- | --- | --- |
| `last` | The most recent value at the path | Any JSON value, including `null`. |
| `first` | The first value seen | Never overwritten. `null` counts as seen. |
| `count` | Number of matching events | Takes no path. |
| `sum` | Running total | Integer (`i64`) by default; a float is a type error. `"as": "float"` opts in to `f64`. Overflow is an error, never a wrap. No decimal type: money goes in minor units. |
| `min`, `max` | Smallest / largest | All numbers or all strings (bytewise); mixing is a type error. |
| `append` | List of values, oldest first | `cap` required; the oldest drop off. |
| `set` | Distinct values | `cap` required; at the cap, new values are dropped and counted. |

For `sum`, `min` and `max` an explicit `null` is treated as absent.

Deliberately out: arithmetic between fields, joins across keys, and computed
keys. The moment a view needs those it is a program, and Part 2 is for programs.

#### Predicates

`when` (on the view or on one field) and `delete_when` share one grammar, all of
it implemented in the first version:

| Form | True when |
| --- | --- |
| `{ "path": P, "equals": V }` | The value at `P` equals `V` (JSON equality). |
| `{ "path": P, "in": [V, ...] }` | The value at `P` equals one of them. |
| `{ "path": P, "exists": true }` | `P` resolves (to anything, `null` included). `false` inverts. |
| `{ "not": X }` | `X` is false. |
| `{ "all": [X, ...] }`, `{ "any": [X, ...] }` | Every / at least one is true. |

A path that does not resolve makes `equals` and `in` false; that is not an
error. Nesting depth is capped at open.

#### Order of evaluation for one event

1. Parse the payload as JSON. Failure is a payload error.
2. Evaluate the view's `when`. False: the event is ignored (not an error).
3. Resolve the key. Failure is a key error.
4. Evaluate `delete_when`. True: **the row is removed and no reducer runs.** A
   later event for the same key starts a fresh row, with counts from zero. No
   tombstone is kept, so state stays bounded by live rows. A view that wants the
   deleted row to stay visible uses `last` on a status field instead.
5. For each field whose `when` holds, run its reducer. A path that does not
   resolve leaves the field untouched (not an error). A type error or overflow
   is a field error.

#### Errors

Default `"on_error": "skip"`:

- A **payload error** or **key error** skips the event.
- A **field error** skips that field's update only; the event's other fields
  still apply.
- Each is counted in the view's stats by reason (payload, key, type, overflow,
  cap), with the sequence of the most recent one. `stats()` exposes them.

`"on_error": "stop"` halts the fold on the first error instead, as a Rust fold
does under `FoldErrorPolicy::Stop`. The failing event writes nothing: not its
other fields, and not the stats.

**A skipped event is reported to the adapter as applied, never as a skip.** This
is a correctness requirement, not a convenience. The adapter's snapshot position
(`applied_through_seq`) only advances while no event has been skipped
(`cortex/adapter.rs`, the strict-prefix watermark); after one adapter-level skip
a restore replays from the gap and re-applies every later event, which doubles
`count` and `sum`. Because the view absorbs its own errors into stats, the
prefix never breaks and a restore is exact.

#### Snapshots

- State and position are captured together under the state lock; the adapter
  already does this.
- The snapshot carries a hash of the **parsed** config (so formatting does not
  matter) plus a reducer-semantics version. Restoring into a view whose config
  or semantics version differs is refused.
- It also records the origin whose event counter it carries; a restore under
  another origin is refused (added in review: that origin's own earlier events
  may sit in the prefix a restore skips, so its counter could not be rebuilt).
- Error stats are part of the state and travel with it.

#### Queries, the same in every binding

`get(key)`, `list({ prefix, limit, after })`, `count()`, `watch(key)` (which
also reports a delete), `stats()`, plus what every adapter has: `ingest`,
`wait_for_seq`, `wait_for_token`, `snapshot`, `open_from_snapshot`, `close`. Rows
come back as JSON objects.

#### Why this is the cheap one

One implementation, in Rust. A binding forwards a config string and a handful of
query calls, which is what the tasks and memories bindings already do. State is
Rust's, so snapshots work as they do today and a snapshot taken from Python
opens in Go. Replay runs at Rust speed with no boundary crossings. None of the
hazards in the previous section arise, because nothing foreign is called.

### Part 2: the binding pulls; Rust never calls user code

For logic a view cannot express.

Invert the direction. Rust owns the log, the cursor and the watermarks. The
foreign side owns the state and the loop.

A new core type, working name **`FoldCursor`**, exposes:

| Call | What it does |
| --- | --- |
| `open(redex, channel, file_config, start)` | Opens the file and positions at the start, or at `last_seq + 1` when resuming from a snapshot. |
| `next_batch(max)` | Awaits and returns up to `max` events in sequence order. |
| `commit(seq)` | The caller has applied everything through `seq`. Advances both watermarks and publishes on `changes`. |
| `skip(seq)` | The caller chose not to apply `seq`. Advances **both** watermarks, like `commit`; see below. |
| `fail(reason)` | The fold cannot continue. Waiters get the same "fold stopped" result they get today. |
| `ingest`, `ingest_with_token` | Append, as on `CortexAdapter`. |
| `wait_for_seq`, `wait_for_token`, `changes` | Same contracts as `CortexAdapter`, driven by `commit`. |
| `folded_through`, `applied_through`, `close` | As today. |

It shares `CortexAdapter`'s watermark and waiter machinery; it is the adapter
with the `apply` call and the state lock removed.

**A skip must move the snapshot position.** In `CortexAdapter` a skipped event
advances only the folded watermark, and a snapshot records the applied one,
which then sticks at the event before the skip. If the cursor copied that, a
snapshot taken later would pair state that reflects every event after the skip
with a position before it, and a restore would apply those events a second time:
the double count Part 1 exists to avoid. So `skip` advances both watermarks, as
`commit` does. In the pull model a skip is the wrapper's deliberate decision
that the event changes nothing, so the state is exactly the state of having
processed it. Only `fail` leaves the applied watermark behind, and `fail` stops
the cursor, so no later state can be snapshotted against it. The wrapper's own
"skip and count" policy therefore needs nothing from the core beyond this, the
same way the view absorbs its skips (Part 1, Errors).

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

#### What this buys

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

#### What it costs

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

#### Why not the callback design with mitigations

It can be made to work: run `apply` on a blocking thread, bound it with a
timeout, batch the events, keep state foreign-side. The daemon bindings do
roughly this. But the daemon bridge is driven by a caller-initiated `deliver`
that can be moved off the async workers; the fold driver is a spawned task that
cannot, without restructuring it into the shape proposed here anyway. The
timeout would also be load-bearing in a way it is not for daemons: a timed-out
`apply` under the default policy halts the fold permanently.

### Decisions

Made (2026-12-13): declarative view first, pull cursor second; JSON-only
payloads for the view.

Made after review of the view spec (2026-12-13):

- Reducers are written `{ "op": ..., "path": ... }`; the config is parsed
  strictly.
- Errors are skipped and counted by default, per field; `"on_error": "stop"` is
  the opt-in. Skips are absorbed by the view and never reach the adapter's skip
  path.
- `sum` is integer-only unless `"as": "float"`; overflow is an error; no decimal
  type.
- A delete wins over the event's reducers, and a later event starts a fresh
  row. No tombstones.
- The full predicate grammar and composite keys ship in the first version.
- Reserved paths expose sequence, origin and dispatch. No timestamp.

Open, not blocking: `ViewAdapter` and `FoldCursor` are still working names.

Deferred to Part 2: the wrappers' default error policy (recommendation: stop)
and snapshot serializer defaults.

## The slices

Each step lands with its tests; no step is started before the previous one is
green.

1. **Rust SDK re-exports** `CortexAdapter`, `RedexFold`, `CortexAdapterConfig`,
   `FoldErrorPolicy`, `StartPosition`, `ChangeEvent`, `RedexEntry`. **Done**:
   `custom_fold_is_writable_from_the_sdk_alone` in `sdk/tests/cortex_surface.rs`
   writes a fold importing only from `net_sdk::cortex`.
2. **Core `ViewAdapter`** and its SDK re-export. **Done**:
   `src/adapter/net/cortex/view/` (config, state, fold, adapter), re-exported
   from `net_sdk::cortex`. 34 unit tests cover config strictness, each reducer,
   the predicate grammar, keys, delete, both envelopes, stop mode, and the
   adapter's queries, watch, and snapshot/restore;
   `a_restore_after_a_skipped_event_does_not_double_count` holds the
   correctness property the error design exists for. The SDK test is
   `a_declarative_view_is_usable_from_the_sdk_alone`. Not built: integration
   with the restore-checkpoint files the tasks and memories adapters use, so a
   view snapshot resumes the log it was taken from and nothing else.
3. **TypeScript** and **Python**. **Done.** Both forward a config and query
   calls; rows cross the boundary as JSON text.
   - TypeScript: `ViewAdapter` in `@net-mesh/sdk` over a napi class, with
     `ViewConfig` / `ViewField` / `ViewPredicate` types. `watch` is an async
     iterable of `row | null`. Tests: `sdk-ts/test/view.test.ts`.
   - Python: `net.ViewAdapter` (config and events as dicts or JSON text, rows as
     dicts through `json.loads`, so an i64 total stays exact), a sync
     `ViewWatchIter`, and `net_sdk.cortex.view_cm`. Tests:
     `bindings/python/tests/test_view.py`. No `AsyncViewAdapter` yet.
   - A JavaScript number cannot hold every i64, so a TypeScript row loses
     precision on any integer beyond `Number.MAX_SAFE_INTEGER`, from any field.
     The view itself stays exact.
4. **Go and C.** **Done**, in one commit as the C-ABI rule requires.
   - C: 19 `net_view_*` symbols in `src/ffi/cortex.rs`, declared in
     `include/net_cortex.h` and its Go mirror, added to both export baselines.
     Keys cross the ABI as a JSON array of strings, rows as JSON text, and a
     missing row is the text `null`. A rejected config returns `-3` and, through
     an optional `char** out_error`, the reason. No new error code.
   - Go: `OpenView`, `OpenViewFromSnapshot` and `ViewAdapter` in `go/view.go`;
     `Watch` is a channel of `json.RawMessage`, `nil` for an absent row.
   - Tests: two Rust tests through the C entry points, `go/view_test.go`, and
     `TestABIStabilityViewSurfaceMatchesRust`, which pins each symbol's arity
     against the header and the Rust definition and its presence in both
     baselines.
   - Added to the core for this step: `ViewAdapter::poll_for_token`, which the
     ABI's "timeout 0 polls" contract needs.
   - No C example program calls the view yet, so the C column of the capability
     record can only say `partial`.
5. **Docs.** **Done.** `guides/cortex-folds` opens with the three ways to get
   folded state and a "Views" section in Rust, TypeScript, Python and Go; its
   Rust snippets now import from `net_sdk::cortex`. The capability record gains
   two rows, "CortEX views" (supported in four bindings, `partial` in C) and
   "CortEX custom folds" (Rust only). The skill's `cortex.md` has a Views
   section, and the two Rust-only tutorials and `guides/durable-logs` point at
   views where they used to say the bindings had only the built-in adapters.
6. **Review fixes** (cubic on PR #1589, 2026-12-13). Defects found and fixed,
   each with a test:
   - The canonical config of a keyless view did not parse back (`"key":[]` is
     rejected); it now omits `key`.
     `the_canonical_form_parses_back_to_the_same_config`.
   - A repeated key inside a config object was silently last-wins; now rejected.
     `a_duplicate_key_is_rejected_at_any_depth`.
   - `equals` / `in` compared numbers by representation (`1` never matched
     `1.0`); now by value. `min` / `max` compared a big integer against a float
     through `f64`; now exactly. `numbers_are_equal_by_value_and_ordered_exactly`,
     `predicates_compare_numbers_by_value`,
     `min_and_max_are_exact_for_big_integers_against_floats`.
   - A watch never ended after `close`: the change stream outlives the fold. It
     now ends when the fold stops. `watch_ends_when_the_view_closes_or_stops`,
     and a test in each binding.
   - A full `set` halted a view under `"on_error": "stop"`; a cap drop is now
     counted, never fatal. `a_full_set_does_not_halt_a_stop_view`.
   - A snapshot restored under a different origin could reuse that origin's
     event numbers; the snapshot now records its origin and refuses another.
     `a_snapshot_is_refused_under_another_origin`.
   - The C open left `out_handle` / `out_error` stale on a NULL input.
     `view_open_clears_outputs_on_a_null_input`.
   - Node and Python watch `close` kept an idle stream alive; it now drops it.
   - The Go ABI pin checked arity only; it now compares parameter and return
     types against the Rust definitions (a planted `u32` to `u64` change and a
     planted return-type change both fail it).
   - Part 2's `skip` left the snapshot position behind (see Part 2).
   - Second round: a `close()` racing an in-flight read could leave the stream
     alive (Node and Python view iterators); every Node iterator (tail, tasks,
     memories, view) and every Python one, sync and async (tail, tasks,
     memories, tools, view), now drops an idle stream on close and clears it
     after a read that saw the shutdown. The Go and Python watch-close tests now fail on
     an early close or error and time out instead of hanging. The C header says
     an append after a `stop` halt succeeds but is never folded. Declined: count
     a queued `set` drop when a later field halts the event, since the halting
     event is not applied (`a_halting_event_records_nothing_even_after_a_queued_cap_drop`).
7. **Part 2, if still wanted**: core `FoldCursor`, then a tracer binding.

## Risks

| Risk | Fallback |
| --- | --- |
| A reducer's meaning has to change after release. | `VIEW_SEMANTICS_VERSION` is part of every snapshot; bumping it makes old snapshots refuse to open, and the view rebuilds from its log. |
| Skip-and-count hides a producer that sends bad events for weeks. | `stats()` in every binding, documented as the thing to monitor; `"on_error": "stop"` for views that must be exact. |
| The config grammar turns out too small. | The grammar is strict, so additions are backward compatible; a Rust fold covers the rest today, and Part 2 is designed for the other bindings. |
| A full rebuild is slow on a long log (a changed config, origin or semantics version refuses the snapshot). | Snapshots make the normal restart cheap; a rebuild replays at Rust speed with no boundary crossings. Integration with the tasks/memories restore checkpoints is the next step if this bites. |
| JavaScript numbers round integers above 2^53. | Documented on the type and in the guide; the view itself is exact, and 64-bit ids belong in strings. |
| The 19 C symbols are permanent. | JSON in and out, so options and new reducers arrive without new symbols; the Go ABI test pins every symbol's types against Rust and both baselines. |

## Not in scope

- Making Rust and foreign snapshots of one logical state interchangeable.
- Adding custom folds to the NetDB bundle.
- Changing how the built-in adapters are bound.
