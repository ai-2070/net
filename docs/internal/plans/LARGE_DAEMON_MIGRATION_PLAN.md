# Migrating daemons with up to 4 GiB of state

## Status

**Started 2026-12-25.** The owner asked for the old limit back and for the work
to begin. The table is updated with each phase.

| Phase | What | State |
|---|---|---|
| 1 | Settings, the target's announcement of its limit, refusals | Done 2026-12-25 |
| 2 | `SnapshotByRef`: encrypted chunks, fetch, verify, restore | Done 2026-12-25 |
| 3 | Clean-up and retry | Done 2026-12-25 |
| 4 | A larger event log | Done 2026-12-25 |
| 5 | Streaming `snapshot` and `restore`, the bindings, the docs | Done 2026-12-25 |

Paths are relative to `net/crates/net/src/adapter/net/`.

## The problem

A daemon can move only if its encoded snapshot is at most 64 MiB
(`MAX_SNAPSHOT_SIZE`, `compute/orchestrator.rs`). Until `571b63019`
(2026-05-03) the limit was about 4 GiB, what `StateSnapshot` can hold
(`state_len: u32`). The advertised 28 TB was never reached.

The cap was added because a target buffers a snapshot in memory while its parts
arrive, under a total that the sender declares. A hostile peer could make a node
hold about 4 GiB for each snapshot it never finished. Raising the constant would
bring that back, so the large snapshot has to travel differently.

**Goal:** a daemon whose encoded snapshot is up to 4 GiB can migrate, to a target
whose operator allows it.

**Not goals:** more than 4 GiB, a new `StateSnapshot` format, or sending only
what changed since an earlier move.

## Design

Up to 64 MiB nothing changes: the same `SnapshotReady` chunks, the same proof,
and nodes of older versions keep working.

Above 64 MiB:

1. **The target says what it takes.** It announces the largest snapshot it
   accepts, if that is more than 64 MiB. No announcement, as from an older
   version, means 64 MiB, and the source refuses the move with
   `SnapshotTooLarge` as it does today. *Corrected in phase 1:* the size of a
   snapshot is known only once it is taken, so a source can refuse before
   `snapshot()` only if the daemon says how large it is about. It can, with the
   new `MeshDaemon::snapshot_size_hint`. Without a hint the source refuses after
   `snapshot()` and before it encodes anything.
2. **The source cuts the encoded snapshot into 4 MiB chunks** and encrypts each
   for the target. Blob transfer serves whoever has a session and names a hash,
   and a daemon's state must not be readable on those terms. The key is derived
   for this one move, and sealed to the target as the identity envelope already
   seals the daemon's seed (`identity/envelope.rs`). A chunk is bound to its
   index, so chunks cannot be exchanged.
3. **It lists the chunks' hashes and lengths.** At 4 GiB that is 1,024 entries,
   about 50 KB, too much for one migration message, so the list is a chunk too.
4. **It sends `SnapshotByRef`,** a new migration message: the total length, the
   digest of the snapshot, the hash of the list, the sealed key, `seq_through`,
   the source, the date, and the daemon's signature over all of these, the
   orchestrator and the target. The signature has a domain of its own, so that
   it cannot be taken for the proof of a small snapshot, or the other way round.
   A daemon that runs without its private key cannot move this way. *Added in
   phase 2:* the orchestrator passes the message on and the phases are its, so
   it has to know the message too. Every node of a version that does announces
   that (`net.compute.snapshot_by_ref@1`), whatever its own limit is.
   *Changed in phase 5:* the chunks have the daemon's state alone. The rest of
   the encoded snapshot, the chain, the subscriptions and the identity envelope,
   is with the list, and its length is in the message. A target needs that rest
   before it can restore a stream, and a source has the length of the state only
   after it has written one.
5. **The target checks before it spends anything.** It checks the proof, its own
   limit and the budget for all moves on the node, then fetches the list, checks
   that it adds up to the declared length, and only then fetches the chunks, at
   most `MAX_BLOB_CHUNKS_IN_FLIGHT` at a time. Each is verified by its hash as it
   arrives. What a peer that cannot sign for the daemon can cost it is one
   signature check.
6. **It restores** the daemon, checks the digest of the state, and goes on as
   after the last `SnapshotReady`. The phases after that do not change.

The source and the target need a session with each other, since blob transfer
serves only peers it has one with. A small snapshot can go through the
orchestrator. A large one without that session is refused with an error that
says so. The source also has to know the target's key, which it does if it
opened the session: of a peer that connected to it, it does not. Identity
transport has the same condition.

While it writes, and while the target fetches, the orchestrator hears of it once
a second (`SnapshotProgress`, *added in phase 2*). Otherwise its progress
timeout would end every move of more than a minute.

Both nodes need the `dataforts` feature and a directory for the chunks. A node
without either announces 64 MiB.

## Where the chunks are

In a directory of the migration's own, not in the node's blob store. Nothing in
the blob store is reclaimed today (audit issue 127), and its sweep must not learn
about migrations. They are written encrypted, at both ends, and are deleted when
the move completes.

*Corrected in phase 3:* deleting them when a move is aborted, and at every start,
would leave a retry nothing to go on from. After a move that failed they are kept
for ten minutes, on a target also over a restart. A source deletes what an
earlier run has left at once, as the keys are gone with that run, and so are its
daemons. What a target keeps gives way to a new snapshot that needs the room.

A retry takes a new snapshot, and its key would be a new one, so nothing of the
last attempt would match. The source therefore compares the content: if the
daemon's state, chain and subscriptions are as they were, and the target is the
same node, it signs the snapshot it has written already again. A daemon that has
done something since, or that does not encode the same state to the same bytes,
is sent anew.

*Added 2026-12-26:* the target's record of which snapshots it has restored was in
memory alone. A target that restarted and expected the daemon again restored the
same snapshot once more if it was delivered again within ten minutes: an old copy
of a daemon that had moved on or still ran at its source, which the orchestrator
could make live. The record is now in the file `restored` beside the chunks
(`compute/restored.rs`), also for small daemons. It is synced and renamed into
place before the target answers the restore. A record expires when its snapshot
is too old to be taken, and there are at most 10,000. A repeat is refused, and a
retry, which is signed anew, is not. A target without `chunk_dir` forgets as
before.

## A larger event log

*Worked out in phase 4.* What a daemon does after its snapshot is sent to the
target when the source stops. The queues of a peer hold 128 MiB, so more than
that cannot go in messages. A log that outgrows 64 MiB of memory, or 1,000,000
entries, is written like a snapshot instead: encrypted chunks, and after the
cutover a message, `LogByRef`, that names them. The daemon signs it, with another
domain than a snapshot. The target fetches the log and replays it a piece at a
time, so neither node holds it in memory, and a count limit is not needed.

By then the daemon has stopped at its source, so the target must not refuse the
log. It announces how much it takes (`net.compute.max_log@`), and the source only
writes a log for a target that has. Beyond that limit the move breaks off and the
daemon stays, as it does today at 64 MiB. A log does not count for
`max_inflight_bytes`, for the same reason. If it cannot be fetched, the repeated
cutover names it again, and the source keeps it for ten minutes after it was last
asked for a part of it.

The daemon stands still from the cutover until the target has replayed the log. A
very busy daemon with a very large state is away for as long as that takes.

## A state that does not fit in memory twice

`snapshot` returns the whole state and `restore` takes it, so a move needs its
size again in memory at each end. A daemon that cannot afford this implements
`MeshDaemon::write_snapshot` and `restore_from`, which write to a sink and read
from a source. The state then goes to the disk as it is written, and at the
target it comes from there. Only moves that may be large use them.

*Corrected in phase 5:* the default of `write_snapshot` does not call `snapshot`
but says that the daemon does not have it, and the runtime calls `snapshot`. That
saves a copy. A daemon is locked while it writes, for as long as the disk takes,
where `snapshot` takes as long as a copy in memory: that is the price.

A snapshot does not carry the payload of the chain's last event. A small one is
restored with the state in its place, as before. With a large one it is empty, as
the state is not in memory. Neither is right, and the runtime logs a warning in
both cases.

The bindings give and take the state a piece at a time, by offset
(`snapshotChunk(offset)`, `restoreChunk(...)`), rather than with a stream object of
each language. That needs no handle that lives only as long as a call. A daemon
with only these two is asked for its pieces wherever a whole snapshot is needed.

## A target that crashes in the handover

*Added 2026-12-26.* Until then a daemon was lost if its target crashed after the
source had let it go: `cleanup` dropped it at the cutover, and the target had the
only copy, in memory and not live yet. That was true of daemons of any size. The
orchestrator reported `OutcomeUnknown` after its timeout, or nothing if it was the
target.

The source now keeps the stopped `DaemonHost` itself until the target says that
the daemon is live (`compute/handover.rs`). That costs no copy, no encoding and no
disk, and the state is that of the cutover by construction. The table with what a
crash of each node leads to at each step is in `net/crates/net/docs/COMPUTE.md`,
"If a node crashes in the handover".

Considered and left out: having the target write its state and the replayed events
to `chunk_dir` before the source lets go, to go on with after a restart. The daemon
would stand still for that write, it would work only with a directory, and a
target that does not come back would still have the only copy. It would help if both
nodes crash in the same handover. That is not covered.

On the wire:

- `ReplayComplete` and `CutoverNotify` have a fourth bit, `reports`. An older
  orchestrator drops it, and an older target does not set it. Without it the
  source keeps nothing and sends nothing new.
- `CleanupComplete` and `ActivateTarget` have nine more bytes at the end: a random
  number for the handover, and whether the target has to settle with the source
  before it passes the daemon on. Older nodes do not read that far.
- `HandoverStatus`, type 17, is what the source and the target tell each other.

The orchestrator hears of the end when the source has let go, if it is not the
source itself. That is one round trip between the source and the target more. If
the source does not answer, the orchestrator asks again after two seconds and is
told then.

Measured on 2026-12-26 between nodes on one Windows machine over loopback, in an
unoptimised build, next to a target that does not know the frozen copy, as the median
of 150 moves (30 of the larger daemon). "On neither" is the time from the source
letting go to the target being live.

| State | Orchestrator | Whole move, without and with | On neither, without and with |
|---|---|---|---|
| 1 KB | source | 15.3 ms, 10.0 ms | 0.29 ms, 0.29 ms |
| 1 KB | a third node | 15.4 ms, 13.8 ms | 0.46 ms, 0.45 ms |
| 4 MiB | source | 54.7 ms, 44.1 ms | 0.28 ms, 0.27 ms |

Of whole moves the 90th percentiles are alike, 21 ms and 57 ms. Why the medians with
a frozen copy are lower was not looked into. To repeat it:
`a_frozen_copy_does_not_slow_a_move_down`, ignored.

On disk nothing has a new form. A target that gives a daemon back notes the
snapshot in `restored` as if it had restored it.

## Measured

2026-12-25, two nodes on one Windows machine over loopback, optimised build
(`opt-level=2`), a daemon that streams its state. "Stands still" is the time from
the first event that the source refuses to the daemon being live on the target.

| State | Log | Source has written the state | Live on the target | Stands still |
|---|---|---|---|---|
| 200 MiB | 99 MiB, 17,700 events | 0.4 s | 1.3 s | 0.34 s |
| 200 MiB | 309 MiB, 54,100 events | 0.4 s | 2.0 s | 1.0 s |
| 4,095 MiB | 99 MiB, 36,300 events | 8.2 s | 37.4 s | 0.38 s |

A 200 MiB daemon that does not stream, and without a log, moved in 1.0 s. The
time to stand still goes with the size of the log, not of the state: about 3.3 s
for each GiB here, and on a slower link at least as long as it takes to send. The
chunks were gone from the disk afterwards.

To repeat it: `a_large_daemon_stands_still_for_its_log` and
`a_really_large_daemon_moves`, both ignored, with `NET_TEST_LARGE_MOVE_MIB` and
`NET_TEST_LARGE_LOG_MIB`.

## Limits

Set with `MigrationLimits`, on `DaemonRuntime::set_migration_limits`.

- `max_snapshot_bytes`: what a node accepts, 64 MiB by default and at
  most 4 GiB. Large moves are opt-in for the operator of the target.
- `max_inflight_bytes`: for all moves into a node together. One full snapshot
  unless set.
- `max_log_bytes`: the events kept for the target during a move, 64 MiB by
  default. Both nodes have it, and the smaller one counts. See below.
- Timeouts count progress, a chunk that arrived or an event that was replayed,
  and not the time since the start.

One event of more than 7,000 bytes used to break a move off, as it does not fit
in a `BufferedEvents` message. *Fixed 2026-12-26:* it is cut into parts of that
size (`EventPart`), and the target puts it together in its place among the
others. In a log on disk it is an entry like any other. The limit for one event
is 64 MiB, what a target holds of events that wait. A target says with a bit of
its `ReplayComplete` that it takes these, and the orchestrator passes the bit on
to the source in the cutover. If either runs an older version the bit is
missing, and the source refuses the cutover as before: the daemon stays.

## Phases

Each is committed and pushed by itself and leaves the tree working. A large
snapshot is refused until phase 2 is in.

1. **Settings, announcement, refusals.** Tests: a source refuses before it calls
   `snapshot()` for a daemon that says its size; a target refuses what is over its limit without reserving
   anything; an older target gets today's error; the defaults change nothing.
2. **`SnapshotByRef`.** Tests: a 200 MiB daemon moves between two nodes; a chunk,
   a list, a length or a key that was changed is refused; a proof does not pass
   for another target, orchestrator or message; a peer that knows a hash reads
   only ciphertext. 4 GiB once by hand, with the result recorded here.
3. **Clean-up and retry.** Tests: end either node in the middle of the transfer
   and at each later phase; the daemon runs on exactly one node, a retry fetches
   only what is missing, and no chunk is left over.
4. **The event log.** Test: a daemon that is busy throughout a slow move has
   every event, once and in order, on the target.
5. **Streaming.** `MeshDaemon` gets methods that write the state to a sink and
   read it from a source, with defaults that call `snapshot` and `restore`. Then
   Node, Python, Go, the TypeScript SDK and the docs.

In every phase the daemon must never end up on both nodes or on neither. The
tests of issues 180, 181, 202 and 203 of the failure-mode audit stay as they are.

## Assumed, for the owner to correct

- A large daemon that does not stream needs about its own size again in memory
  at each end while it moves: what `snapshot` returns, and what `restore` is given.
- The default stays at 64 MiB.
- Requiring `dataforts` and a directory on both nodes for a large move is fine.
