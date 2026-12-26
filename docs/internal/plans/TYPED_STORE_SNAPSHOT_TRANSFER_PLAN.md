# Moving a typed store past a hole in its log

## Status

**Built 2026-12-26.** The user asked for the gap to be closed. It is the
one that decision 4 of
[`REPLICA_DURABLE_START_PLAN.md`](REPLICA_DURABLE_START_PLAN.md) left open.

| Slice | State |
|---|---|
| 1. The state and the log start flip together on disk | Built |
| 2. A live store can be given another state | Built |
| 3. Messages, the leader's side | Built |
| 4. The replica's side | Built, with 3 |
| 5. Docs | Built, with 3 |

**Choices taken for the owner.** Each is the cautious one, and can be loosened
later without a change to the disk or the wire.

1. Only with `on_behind_retention: Reset`. With `Hold` nothing changes, even for
   a store that is still empty. There is no new setting.
2. Only a leader with the store **open** can give its state. A checkpoint file on
   the leader is not used: nothing in it proves that it belongs to this log.
3. The store must be open on the replica too. If it is closed but has a
   checkpoint, the log is **not reset any more**: before, that made the store
   impossible to open.
4. A state larger than 512 MiB is not transferred. The replica stays stuck and
   says so.
5. The old state is set aside with the old log, whole. That costs disk.
6. Live handles stay valid. They jump to the new state (see "Readers").
7. In-memory stores are left as they are: such a store stops, and can be opened
   again.

**Left open.**

- The log here was already moved without its store: by a version before this one,
  or because the channel was open as a plain log before the store was first
  opened. Then the store has no state for where the log begins. It does not open,
  or stops at the first event. To recover, close the channel, move its directory
  away, and open the store. With `Reset` it gets the leader's state.
- The generic `CortexAdapter` with a fold of one's own is not transferred. It has
  no agreed encoding of its state.
- There is no metric for a transfer that worked. It is logged as a warning, as a
  reset is, and `behind_retention_total` does not rise.

Paths are relative to `net/crates/net/src/adapter/net/`.

## The problem

A tasks or memories store folds the replicated log into its state. When the
leader has trimmed events that the replica still needs, the log can be moved to
the leader's first event `f`. The state cannot: it lacks the events in between.
So a file with a store on it is not reset, and the replica stays stuck. That
holds for a new, empty replica too, as its store misses everything below `f`.

What it needs is the leader's state after some event `S`, with the leader still
having every event from `S + 1` on.

## The cut

The store's fold holds the state's write lock while it applies an event and
moves its position. So a reader of that lock sees a state and the position `S`
that belongs to it. The store's own checkpoints are taken this way
(`CortexAdapter::checkpoint_state`). The leader uses the same cut. It gives none
if the fold skipped an event it could not decode, because the state then does
not equal the log.

With the state go what a checkpoint keeps besides: a number above every number
that writers have given out, and the ids that the log has deleted.

The leader also names its chain digest below `S + 1` (REPL-07). That binds the
state to a history. The replica stores it as the anchor of its new log, so the
first request after the install is checked against the leader's log, whoever leads
by then. A leader that has no digest there gives no state.

## The protocol

Two messages in `SUBPROTOCOL_REDEX`, two refusals, and a feature bit.

| Code | Direction | Contents |
|---|---|---|
| `0x26` `SYNC_STATE_REQUEST` | replica to leader | channel, request id, the replica's tail, kind of store, digest of the snapshot (zero: any), offset, length, bandwidth class |
| `0x27` `SYNC_STATE_PART` | leader to replica | channel, request id, `S`, chain digest below `S + 1`, total length, digest of the snapshot, offset, end of the reply, bytes |

- Feature bit 2 of the heartbeat says that the sender answers `0x26`.
- Refusal 7, `NoState`: the leader cannot give a state now. The text says why.
- Refusal 8, `StateGone`: the snapshot asked for is not served any more. Ask anew.
- `NotLeader` and `Backpressure` mean what they mean for a range of the log.

The snapshot is a byte stream and is pulled like the log is (`RangePull`): windows
of 256 KiB, gaps asked for again, a timer, a turn per window, the leader's
bandwidth budget. The difference is what the bytes mean, and that the whole
stream is needed before any of it is used.

**The leader** makes one snapshot per channel, off the replication task, and
answers `Backpressure` until it is ready. All replicas share it. It is dropped
after 30 s without a request, or as soon as the log does not hold `S + 1` any
more. If there is none to give, it says why for 5 s before it looks again. It first syncs its own log, as for a checkpoint.

**The replica** starts when it is told that its events are gone, by the leader it
follows, in answer to a request, with the start of the leader's log named: the
conditions of a reset. It then checks, in this order:

1. The part comes from the leader it follows, with the id of the pull that is in
   progress, for this channel.
2. Every part names the same snapshot, and lies inside its length. The length is
   at most 512 MiB. Memory grows only with bytes that arrived.
3. The digest (BLAKE2s over channel, kind, `S`, chain digest and bytes) matches.
4. The format, the kind of store, and the number of rows match, and no byte is
   left over.
5. `S + 1` is above the local tail.

Any failure drops the pull, counts in `behind_retention_total`, and backs off.

**Authorization.** Both messages pass the gate that every replication message
passes: the sender must be in the channel's replica set, and must lead (for a
part). Who may replicate the log may get the state, and nobody else.

## On disk

The state lives in `cortex.snapshot` in the channel's directory. The log lives in
a generation `v<N>`, which the manifest names. Two files cannot be replaced at
once, so the new state travels **inside the new generation**, as a sidecar
`state`. The flip of the manifest then switches both. After it the state is
copied to `cortex.snapshot`, and the sidecar is removed.

The steps, with the store's checkpoint lock, its state lock and the file's lock
held:

1. Sync `v<N>`. Write the old state into it as `cortex.snapshot`, and the mark
   `set-aside`.
2. Write `v<N+1>`: empty, `seq` = `S + 1`, `chain`, and `state`. Sync it.
3. Flip the manifest.
4. Move the log and the state in memory.
5. Write `cortex.snapshot` from `state` (temporary file, rename), then remove
   `state`.
6. Rename `v<N>` to `behind@<a>-<n>`.

There is no `start` sidecar, unlike in a plain reset. With the state, the replica
does have everything below `S + 1`. So it reports that tail, and is quarantined
and not started over if a leader contradicts it.

| Crash | On disk | The next open |
|---|---|---|
| During 1 | the old pair; a stray file or mark in `v<N>` | Old state, old log. Removes the stray files |
| During 2, or before 3 | the old pair, and an orphan | The same. Sweeps the orphan, with the new state in it |
| After 3 | the new generation with `state`; the old `cortex.snapshot` | Does step 5 before anything else, then 6. New state, new log |
| During 5, before the rename | the same, and a temporary file | The same |
| During 5, after the rename | the new pair, and `state` once more | Writes the same bytes again |
| After 5, before 6 | the new pair, and `v<N>` with its mark | Renames it |

`state` ends with a checksum. If it does not match, the open fails: the old pair
is still there in `v<N>` or `behind@…`. If step 5 fails while running, the store
goes on. It is tried again before the next generation is written, before the next
checkpoint, and at the next open of the store or the file.

**What is set aside** is the old log together with a checkpoint of the old state.
Nothing is set aside if there was neither an event nor a checkpoint, so that an
earlier `behind@…` stays. To read it, put the directory as `v0000000001` into the store's channel directory
under another data directory, and move the `cortex.snapshot` in it one level up.

**No reset past a checkpoint.** A plain reset, a skip and a start-over now refuse
if the channel has a `cortex.snapshot`. The log would leave that state behind for
good.

## Readers

The new state replaces the old one in place, under the state's lock. A reader
sees the old state or the new one, never a mixture. For what it sees after:

- `changes()` yields `S` next: a jump, not one item for each event.
- `changes_with_lag()` yields `Lagged(n)` first, with the number of events that
  were not folded one by one, and then `S`.
- `watch()` runs its query again, and emits the new result if it differs.
- A wait for a sequence up to `S` resolves: the state reflects it. A write that
  only this replica had is gone from the state, and is in what was set aside.
- Numbers for new writes go on above all that the leader and this store used.

The fold task checks under the state's lock that the event it holds is the next
one. So no event of the old log can be applied to the new state, and none twice.

If a reader holds the state's lock for more than a second, the install gives up
and is tried again later.

## When it does not happen

The replica stays stuck, keeps everything, and is counted, if:

- the channel says `Hold`, or the replica is quarantined;
- the leader is older, has the store closed, has skipped an event, has no chain
  digest, or has a state over the limit;
- on this node, something else folds the log, the store has stopped, it skipped
  an event, or two stores of different kinds are open on it.

## Versions

- An older leader does not set the feature bit. It is never asked.
- An older replica never asks. An older node that gets `0x26` or `0x27` drops it.
- After the install the directory holds nothing new: `cortex.snapshot` has the
  format of a store's own checkpoint, and the generation looks as if retention had
  emptied it.
- Between steps 3 and 5 an older version sees a state that ends before its log.
  Versions since the fold checks for holes refuse that. This needs a crash and a
  downgrade at once.
- The snapshot names its format. It must be raised when the encoding of a store's
  state changes. Another format is refused.

## Tests

End to end with two nodes: a tasks store and a memories store fall behind a
trimmed leader and end with its state, live and over a restart, and go on. In
units: every row of the crash table; an older leader; a leader without the store;
`Hold`; quarantine; damaged, truncated, changed and unsolicited parts; a lossy
link; the fold's race with the install.

| Where | What |
|---|---|
| `tests/redex_replication_e2e.rs`, `typed_stores_…` | both stores, two nodes, a restart |
| `replication_runtime.rs`, `tests::typed_stores` | the protocol between two runtimes, and part by part |
| `store_state.rs`, `tests` | cut and install, crash table, refusals, races |
| `cortex/adapter.rs`, `an_event_of_the_old_log_…` | an event held while the state is replaced |
