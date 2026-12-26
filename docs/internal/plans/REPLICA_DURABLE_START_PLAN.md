# A durable start for persistent replicas

## Status

**Built 2026-12-26.** The user asked for the gap to be fixed without
answering the four decisions at the end, so each was **taken as recommended**.

| Slice | State |
|---|---|
| 1. Folds notice a hole | Built |
| 2. `skip_to` for an empty persistent file | Built |
| 3. The runtime uses it | Built |
| 4. The reset of a file with entries | Built |
| 5. Bindings and docs | Built |

It answers issue 177 of
[`PERF_AUDIT_2026_12_23_FAILURE_MODES.md`](../misc/PERF_AUDIT_2026_12_23_FAILURE_MODES.md)
and REPL-10 of [`BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md),
which asks for "an explicitly durable reset/anchor protocol". Before it, such a
replica only backed off, warned, and counted in `behind_retention_total`. Decision 4, typed
stores, has been overtaken by
[`TYPED_STORE_SNAPSHOT_TRANSFER_PLAN.md`](TYPED_STORE_SNAPSHOT_TRANSFER_PLAN.md):
such a replica now takes over its leader's state. Paths
are relative to `net/crates/net/src/adapter/net/`. The plan was first written
from reading the code; where the code turned out to differ, the text has been
corrected and says so.

## The problem

A leader trims its log by retention. When a replica asks for events that are
gone, the leader answers with the chunk that begins at the first event it still
has, `f`; only when it has none left from there on, or for a range request, does
it answer `BadRange` and name `f`. (The plan first said `BadRange` always.) Either
way the replica calls `RedexFile::skip_to(f)`. An in-memory file moves there. A
persistent one refuses, so:

1. **A new, empty persistent replica cannot join** a channel whose leader has
   ever trimmed. The channel can never regain a lost persistent copy.
2. **A persistent replica that was away too long is stuck.** It keeps its old
   events and gets no new ones.

## What the format already has

Audit 177 calls this a storage format question. It turns out not to be one. A
generation directory has held two optional sidecars since v0.48:

| File | Holds | Written by |
|---|---|---|
| `seq` | the lowest sequence the file may resume at, with a checksum | every compaction (PERSIST-01) |
| `chain` | the digest of everything below the first retained entry, and that entry's sequence | compactions, and `adopt_chain_anchor` (REPL-07) |

Retention that evicts every entry already leaves an empty log that resumes at
`N`. That is exactly the state a replica needs, with `N = f`. So **the durable
start is an empty generation whose `seq` is `f`**, written by the existing
`DiskSegment::compact_to` with no surviving entries. The new generation has no
`chain`: the digest below `f` is unknown until the leader's next chunk brings
it, and the replica already adopts it then, on disk first.

**Older versions.** v0.48 and later read such a directory correctly: to them it
is a log that retention emptied. Versions before v0.48 ignore `seq` and would
start again at 0. They already do that to any log that retention emptied, and
downgrading a data directory that far is not supported by this plan. There is no
wire change: `BadRange` carries `f`, and the messages stay as they are.

## Proposal

### A. An empty file starts at `f`

`skip_to` on a persistent file that holds no entry writes the empty generation
and then moves `next_seq` in memory, under the state lock that compaction holds
today. Nothing is lost, because there was nothing. This alone lets a new replica
join, and it needs no decision about data. It is refused while a typed store is
open on the file, or being opened (decision 4).

The new generation gets one sidecar more, `start`, which says that the log was
moved to where it begins. Without it, a file that skipped could not be told from
one that retention emptied, which did hold everything below `N` and may say so in
an election (see "Elections"). It counts only while the log is empty, the next
compaction leaves it out, and versions that do not know it ignore it.

If writing the generation fails, its directory is deleted. It is empty, and an
open that finds no manifest takes the newest complete generation.

### B. A file with entries is reset to `f`

The same generation flip, but the file holds events `[a, n)` with `n < f`. What
to do with them is the question. They are older than anything the leader keeps,
so the leader can neither confirm nor replace them, and this may be the only
copy left. The reset therefore **sets the old generation aside**: it renames
`v<N>` to `behind@<a>-<n>` after the flip, where the compaction deletes it.
Recovery and the orphan sweep look only at `v<number>` directories, so old and
new versions leave it alone. One is kept; a second reset replaces the first, once
its own is in place. (The plan had `behind-`, but the directories of channels are
nested, and `behind-0-3` is a valid name for a child of this one. `@` is not
allowed in a channel name.)

Before the flip, the old generation is synced and gets a `set-aside` sidecar with
`a` and `n`. That is what tells the next open to rename it and not to sweep it.
The plan had the open infer this from a `seq` above the old generation's end. But
events that were never synced can be lost in a power failure, and then an ordinary
compaction leaves such a gap too. In the live generation the sidecar means nothing
and is removed.

A reset runs only if all of these hold. Otherwise the replica stays as it is
today: backed off and counted.

- The channel's config allows it (decision 1).
- The answer comes from the leader this replica follows, to a request that is
  outstanding. Both are checked today. It says where the leader's log begins, and
  that is `f`: a `BadRange` that names `f`, or a chunk whose first event is the
  leader's first. A chunk that starts later, or after events the replica claims to
  have in the leader's range, is not a log that was merely trimmed.
- `f` is above the local tail. Equal or below is no gap.
- The replica is not quarantined.
- Nothing on this node folds the log (see "Typed stores"). Since the transfer
  plan, no store may have a checkpoint of it either.
- The old generation could be synced.

### Crash points

The order is: sync the old directory and mark it (B), write and sync the new one,
flip the manifest, move the handles, then rename the old directory.

| Crash | What is on disk | What the next open does |
|---|---|---|
| Before the flip | the old generation, and an orphan | Resumes as it was, sweeps the orphan, asks again, resets again. A retry in the same process writes to the same directory, so the optional sidecars are removed first |
| After the flip, before the rename (B) | the new generation, and the old one as `v<N>`, marked `set-aside` | Resumes at `f`, and renames the marked directory instead of sweeping it |
| After the rename, before the first chunk | the new generation, empty | Resumes at `f`; the digest is adopted with the first chunk |
| After the digest is written, before the events | `chain` for `f`, no entry | The next chunk is checked against it. If another leader's differs, the replica starts over at 0 |
| After some events | an ordinary short log | An ordinary replica that lags |

An older version that opens the directory in the second state sweeps the old
generation instead of setting it aside. That needs a crash and a downgrade at
once, and is accepted.

On Windows a directory with open handles cannot be renamed. The handles to the
old generation are dropped at the flip, but a scanner or a backup may hold one
still. So may a handle to the channel that was closed and not dropped. (Tail
readers do not: they read from memory.) The rename is then left to the next reset
or open. The mark stays with the directory, so any number of compactions in
between leave it alone.

A `seq` file that fails its checksum reads as 0 today, with a warning. For an
empty log that means starting again at 0 and issuing old sequences if the node
is then elected. A log that only `seq` positions deserves better: **an empty
generation whose `seq` exists and does not validate must fail to open.** That
changes PERSIST-01's leniency for this one case. So must one with a `start` and no
`seq`.

## What it touches

**Typed stores and checkpoints (114).** A tasks or memories store on a
persistent replica folds the replicated log and checkpoints its state. It does
not trim a replicated log, for exactly the reason this plan removes
(`checkpoint_own.rs`: such a replica does not skip what its leader has dropped).

- A live store that sees sequence `f` after `n - 1` folds it as if nothing were
  missing: only the lag path checks for a gap. Its state would be silently wrong
  from then on, and its next checkpoint would make that permanent.
- After a restart, a checkpoint at `n - 1` meets a log that begins at `f`: the
  same hole.

So **a file with a registered reader is not reset**, and an open that finds a
checkpoint below the start of the log must fail and say so. To recover a typed
store, a replica needs the leader's state at `f`, not only its log. That is a
snapshot transfer with a wire change, and a plan of its own. Until then these
replicas stay stuck and reported. (That plan is built:
[`TYPED_STORE_SNAPSHOT_TRANSFER_PLAN.md`](TYPED_STORE_SNAPSHOT_TRANSFER_PLAN.md).
What is said here holds for a plain reset, without the state.) The in-memory `skip_to` has the live half of
this problem today, which slice 1 fixes first.

Once A and B exist, a replicated typed store could trim below its own checkpoint
like any other. That is not part of this: it would make replicas depend on the
snapshot transfer above.

**Quarantine (REPL-07).** A quarantined replica has a log that contradicts the
leader's, and `quarantine` promises that nothing local is discarded. It is never
reset automatically. A replica that is merely behind may have diverged too:
below `f` neither side can tell, because the leader's digests start there. The
reset therefore drops an unproven claim, and the directory that is set aside
keeps the evidence. The operator's rebuild (close, delete the directory, reopen,
`clear_divergence`) stays; after A it works on a trimmed channel, where today it
leads straight into problem 1.

**Elections.** The plan first said that the higher tail wins. That is only so
between two leaders that hear each other. An election itself looks at no tail:
every node ranks itself first, so whoever notices first that the leader is gone
leads, and a node that hears it before its own election follows it, whatever it
holds. A replica that has just started at `f` holds nothing. If it leads, or
claims `f` against another leader, a replica that still holds events up to
`f - 1` is made to give them up. What is lost is older than the old leader's
retention, but the copies may have had longer retention on purpose. So, for a
file that was moved to its start and has had no event since:

- It **reports tail 0 until its first chunk is durable**, in heartbeats, in the
  chain advertisement and between two leaders. Requests use the real position.
  A file that retention emptied is not such a file: it held everything below its
  position, and reports it as before.
- A node that reports 0 **leaves an election to a healthy peer that reports
  more**, three times in a row at most, in case the peer does not take it. A
  pinned leader that reports 0 is passed over in the same case.
- As a leader, it answers any other position with `Backpressure`. `BadRange` or
  `Diverged` would make replicas give up events for a log that has none.
- As a replica, it is not quarantined when its new leader's log is shorter than
  `f`, or another. It holds nothing that could contradict it. It **goes back to
  0**, and the new leader says where to start. Without this the rule above would
  have quarantined it as soon as the replica with events won.

**A replica slower than retention.** The leader may trim past `f` before the
first chunk arrives. Then there is another `BadRange` and another reset, of an
empty or nearly empty file. That is cheap, but it can go on for ever. The
catch-up backoff counts skips without an event between them, and so does
`behind_retention_total`. As built, any event that lands ends the count, durable
or not: the backoff is in memory, as is what it follows.

**Tails and cursors.** A consumer tailing the replica gets a sequence jump, as on
an in-memory replica. One that resumes from an old cursor gets `Lagged`, as after
retention.

## Alternatives

- **Pad the gap with empty events.** It keeps sequences dense, but it forges
  history that the digest chain would then vouch for.
- **A `start` file in place of `seq`.** Older versions would ignore it and start
  again at 0. (There is one now, but beside `seq`.)
- **Copy the leader's directory.** This works today by hand, with the leader's
  file closed. As a protocol it is the snapshot transfer again, for whole logs.
- **The leader keeps what its slowest replica needs.** One dead replica would
  then disable retention.

## Slices

Each is a commit that stands on its own.

1. **Folds notice a hole.** The live path of the fold checks that each event
   follows the last, and stops with an error as the lag path does. An open
   refuses a checkpoint that ends before the log begins.
   As built, the check is in the generic adapter, so it covers every fold, and
   an event that recovery dropped as damaged stops a live fold too, as it did
   the lag path. The refused open is `CortexAdapterError::StateBehindLog`.
   *Tests:* `skip_to` under a live store stops it and does not change its state;
   an open with such a checkpoint fails and names both positions.
2. **`skip_to` for an empty persistent file (A)**, and the stricter reading of
   `seq` on an empty log.
   *Tests:* skip, reopen, append gets `f`; the same at every crash point, by
   failing each step; a damaged `seq` on an empty log fails the open and on a
   log with entries does not; a directory written this way opens with the v0.48
   binary at `f`; the leader's digest is adopted and survives a reopen.
   In place of the v0.48 binary, a test compares the directory with the one that
   retention leaves when it evicts everything: apart from `start` and `chain` they
   are the same, byte for byte.
3. **The runtime uses it.** The empty replica reports tail 0 until its first
   chunk is durable, and the backoff counts resets.
   *Tests:* audit 177's own: trim a persistent leader, add an empty persistent
   replica, and it catches up; the leader dies before the first chunk, and the
   replica with data wins; a leader that trims faster than it serves makes the
   replica back off, not spin. A new replica can join from here on.
4. **The reset of a file with entries (B)**, behind its setting, with the
   directory set aside.
   *Tests:* every row of the crash table; a second reset keeps one directory; no
   reset with a reader registered, while quarantined, or with the setting off;
   on Windows, a reader that holds the old file open.
   The setting is `ReplicationConfig::on_behind_retention`.
5. **Bindings and docs**: the setting in Node, Python, Go and C, and the failure
   table of `CONFIG_REPLICATION.md`.

Slices 1 to 3 need only decision 3. Slice 4 waits for 1 and 2.

## Decisions for the owner

All four were taken as recommended (see "Status").

1. **Is a replica with data reset by itself?** Recommended: only if the channel
   says so, with a setting like `on_behind_retention: Hold | Reset`, and `Hold`
   as the default, which is today's behaviour. The alternative is always, like an
   in-memory replica, which moves data out of the way without being asked.
2. **What happens to the old events?** Recommended: set aside, one directory per
   channel, deleted by the operator or by the next reset. It can cost as much
   disk again as the channel's cap. The alternative is to delete them, as
   retention would have done had the replica kept up.
3. **May an empty log with a damaged `seq` refuse to open?** Recommended: yes.
   Starting again at 0 reuses sequences. The operator can move the directory
   away: its log holds nothing, but events set aside are in there too.
4. **Typed stores on persistent replicas:** leave them stuck and reported until
   there is a snapshot transfer? Recommended: yes, and write that plan only when
   somebody runs such a replica with retention. (The user asked for it the same
   day. It is built, for channels with `Reset`.)
