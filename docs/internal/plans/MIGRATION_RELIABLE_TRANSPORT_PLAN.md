# Daemon migration over a reliable stream: plan

**Status: built (2026-12-20)** on `LZL0/migration-reliable`. The
[decisions](#decisions) were agreed and the build authorized the same day;
[Progress](#progress) says which slices have landed. Closes audit issue 54 of
[`PERF_AUDIT_2026_12_19_REMAINING_SURFACES.md`](../misc/PERF_AUDIT_2026_12_19_REMAINING_SURFACES.md)
and the part of issue 66 that restores a snapshot on the ingress task. Written
on `LZL0/perf-critical` `f2011722c`; line numbers refer to that commit. Paths
are relative to `net/crates/net/`; `net/` stands for `src/adapter/net/`.

## Progress

| Slice | Date | What changed | Proof |
|---|---|---|---|
| 1 | 2026-12-20 | A migration whose peer fails or that makes no progress ends with an error. After the handover the pending message is repeated, and a source answers each repeat with the same final events. A source that gave up refuses a late cutover. New failure kind `outcome-unknown`, and `MigrationOpts::progress_timeout` | `a_migration_that_loses_a_message_still_ends` (every message type, lost once and always, with two and three nodes), `a_repeated_cutover_carries_the_final_events_again`, `a_failed_peer_ends_a_migration_and_never_leaves_two_daemons`, `a_source_that_gave_up_refuses_a_late_cutover`, `wait_returns_when_the_target_stops_answering` |
| 2 | 2026-12-20 | Migration messages are handled on a task for each daemon, in order, and not on the ingress task. What waits is limited to 128 MiB for the node | `a_slow_restore_does_not_stop_the_node_from_receiving`, `a_daemon_has_one_task_while_it_has_messages`, `what_waits_is_bounded` |
| 3 | 2026-12-20 | To a peer that announces the tag, every migration message goes on a reliable stream, with one queue for each peer and daemon. A new attempt drops what waits of the last one. A resent packet carries its subprotocol id | `a_large_snapshot_survives_one_percent_loss` (10 MiB), `a_migration_driven_by_a_third_node_survives_heavy_loss` (every other packet lost on each hop), `a_peer_without_the_tag_gets_datagrams`, `a_new_attempt_drops_what_waits_of_the_last_one` |

Time to move a snapshot between two nodes on one machine, debug build
(`measure_migration` in `net/mesh_migration.rs`):

| Snapshot | Datagrams | Stream | Stream, 1% of packets lost |
|---|---|---|---|
| 1 MiB | 14 ms | 66 ms | 68 ms |
| 10 MiB | 87 ms | 103 ms | 147 ms |
| 60 MiB | never arrives | 542 ms | 571 ms |

The datagrams of the last row met no injected loss: the unpaced burst overruns
the receiver's socket buffer.

**After the merge (2026-12-20):** about one run in 25 of the 1% case stalled.
NACKs used up a packet's retries while its resend was still on its way, and the
stream failed within milliseconds. That was the transport's fault, for every
reliable stream, and is fixed there. The receiver now also opens a migration
stream with the sender's window. The same table's streams after both: 17, 75 and
447 ms without loss, 24, 135 and 502 ms with it.

**Slice 4 was not built.** It was to have the target say that it has begun to
restore, so that a slow `restore()` would not be taken for a stall. Since each
piece of the snapshot that is sent counts as progress, the 60 s already start
when the last piece is sent, which is when the restore begins. The message
would move that by milliseconds. Having the target repeat it would let a
`restore()` that hangs keep `wait` waiting for ever. A daemon that needs longer
sets `progress_timeout`.

**Found on the way, not fixed.** Events delivered to the source after its
snapshot change only the source's copy, which then goes away. Their effect is
lost, though the caller got their outputs. `MigrationSourceHandler::buffer_event`
exists to send them on at the cutover, but nothing outside the tests calls it.
Checked with three events delivered during a slow restore: the target did not
have them.

**Changed from the plan as agreed.** The receive path already does what
slice 2 was to add. It records, acknowledges and orders packets of the
migration subprotocol by their stream, as it does for application streams
(`accounts_inbound_subprotocol`, `net/mesh.rs`). So a migration message only
has to be *sent* reliably, as today's subprotocol packet. No range of stream
ids is reserved, nothing is diverted on receive, and the question of
applications using those ids falls away. The design below says it that way.

## The gap

Every migration message is one best-effort datagram. Nothing acknowledges it,
nothing resends it, and nothing notices that it is missing.

- **Snapshots.** A snapshot goes out as 7,000-byte `SnapshotReady` chunks
  (`net/compute/orchestrator.rs:779`). From the dispatcher each one is its own
  spawned task with `PacketFlags::NONE` (`net/mesh.rs:35543` onwards); from the
  SDK they are sent in a loop with `send_subprotocol`
  (`sdk/src/compute.rs:1684`). One lost chunk loses the snapshot.
- **The steps between.** `TakeSnapshot`, `RestoreComplete`, `ReplayComplete`,
  `CutoverNotify`, `CleanupComplete`, `ActivateTarget` and `ActivateAck` are
  sent the same way. Losing any of them stops the state machine where it is.
- **Events.** `BufferedEvents` carries what the daemon received during the
  move. The target does not activate until it has events through the source's
  final sequence, so one lost message leaves the daemon live nowhere: the
  source has cut over and the target waits.
- **No end.** `MigrationHandle::wait` has no deadline
  (`sdk/src/compute.rs:2236`). Nothing in `net/mesh.rs` fails a migration when
  a peer it depends on does.

Chance that every chunk arrives, as (1 − loss)^chunks:

| Snapshot | Chunks | 0.1% loss | 1% loss |
|---|---|---|---|
| 1 MiB | 150 | 86% | 22% |
| 10 MiB | 1,498 | 22% | ~0 |
| 64 MiB | 9,587 | ~0 | ~0 |

With an orchestrator on a third node the snapshot crosses two links, and the
chances multiply.

Already fixed: a snapshot over 64 MiB, which no target accepts, is refused at
its source.

## Goal

- A migration completes on a link that loses packets, whatever the snapshot's
  size up to 64 MiB.
- When it cannot complete, `wait` returns an error that says why.
- A node with this change still migrates to and from a node without it, as
  well as it does today.
- A daemon is never live in two places, on any failure path.

Not goals: snapshots over 64 MiB, resuming a transfer after a session is lost,
and changing the six phases or who may orchestrate.

## What the code already gives us

- **Reliable streams.** `open_stream` and `send_with_retry` give
  acknowledgement, resends, ordering information and a window. A send half that
  gives up is reported, and after issue 53 a stream adapts to slow paths.
- **A working model.** Blob transfer puts bulk data on a stream whose id says
  what it is, and the receive path hands it to the engine instead of the event
  bus (`is_transfer_stream_id`, `net/mesh.rs`). The engine puts packets in
  order by sequence, because delivery is not ordered.
- **A way to ask what a peer supports.** Stream ack ranges are used only with a
  peer that announces `net.reliable.stream_ack_ranges@1`
  (`net/mesh.rs:175`, `:717`).
- **A node handle in the dispatcher.** The dispatch context holds a weak
  `MeshNode` (`net/mesh.rs:3207`), so a handler's replies can go out on a
  stream.
- **Authorization that does not depend on the transport.** The handler checks
  the sender of every message against the recorded source, target and
  orchestrator (`WrongPeer`), and takes the sender from the session.

## Design

### One stream per migration and direction

All migration messages, not only snapshots, travel on a reliable stream
between the two nodes concerned. The bytes of each message are today's
encoding, one message per event.

- Moving only the snapshot would leave the hang: a lost `RestoreComplete`
  stops a migration as surely as a lost chunk.
- One stream for each (peer, daemon, attempt, direction). One stream per peer
  would let a large snapshot hold up another daemon's cutover, and a stream
  whose send half has failed cannot be reopened in the same session, so one bad
  migration would end all later ones.
- Order within a stream removes the case where `ActivateTarget` overtakes the
  source's final events, when source and orchestrator are one node. With three
  nodes they still arrive on different streams, so the `final_through` barrier
  stays.

### Stream ids

Migration packets keep their subprotocol id, which is what routes them, so the
stream id only has to be unused in the session: the subprotocol id in the top
16 bits and a random 48-bit nonce below. Messages are matched to a migration by
the `daemon_origin` they carry, never by the id.

A resent packet must carry the subprotocol id again, so the descriptor it is
rebuilt from has it too.

### Sending

A send queue per stream, drained by one task with `send_with_retry`. The
dispatcher, the orchestrator's forwarding and the SDK all put messages there,
which replaces one spawned task per chunk and gives the snapshot flow control.

A queue holds at most one snapshot and the source's buffered events, both
bounded already. When the migration ends, its streams close after they drain.

### Receiving

Nothing new is needed for order or acknowledgement. What changes is where the
work runs: a migration's messages are handled on a task of its own, not on the
ingress task. Restoring a 64 MiB snapshot stalls every peer for an estimated
40 ms today.

This changes an assumption. Handlers run one at a time now because ingress is
one task. One queue per daemon keeps that true for each migration; two
migrations then run at once, so the handlers may share no state across daemons
that is not locked.

### Falling back

A node announces `net.compute.migration_stream@1` when it can receive these
streams. A sender uses a stream only to a peer that announces it, and sends
datagrams as today otherwise. The choice is made when a hop's queue starts and
kept until it has been empty for five seconds, so the messages of one hop are
never split.

A node announces when the application calls `announce_capabilities`, and every
150 s otherwise. Until the first announcement arrives its peers send it
datagrams.

The old path stays for as long as such nodes are supported. The receiver
accepts either.

### Ending

| What happens | What the orchestrator does |
|---|---|
| A peer is declared failed, before cutover | Fails the migration. The source keeps the daemon |
| A stream gives up, before cutover | The same, once the time without progress runs out |
| Either, after cutover has been sent | Does not revive the source. Repeats the pending message until it is answered or the time runs out, then reports that the outcome is unknown, with the phase it reached |
| No progress for a set time | The same as a failure in that phase |

After cutover the source may already have stopped, and the target may already
be live. Reviving the source could run the daemon twice, which is worse than
not running it. Today this case is silence; it becomes an error that names both
nodes.

## Slices

Each is one commit or PR, and leaves migration working.

1. **Fail instead of hanging.** The last table, on today's datagrams. Done.
2. **Handle messages off the ingress task**, in order for each daemon. Done.
3. **Send reliably** to peers that announce the tag: the queue, the resend
   descriptor, the SDK's initial messages, and forwarding through an
   orchestrator. A send counts as progress. Done.
4. **Say that a restore has begun.** Not built, see Progress.
5. **Measure**, and record the results here and in the audit. Done.

## Tests

- A two-node migration of a 10 MiB daemon with 1% of packets lost completes,
  and the daemon's state matches. It must fail on today's code. The loss seam
  exists: `stream_deliver_test_verdict` for streams, the partition filter for
  whole peers.
- The same with three nodes.
- Every message type lost once: the migration completes. This is a table test
  over the ten types, so a new type cannot be forgotten.
- New to old, old to new, and an old orchestrator between two new nodes. Old is
  a node that does not announce the tag.
- The peer dies in each phase: `wait` returns, and the daemon is live in at
  most one place. A registry count on both nodes, not a log line.
- While a 64 MiB snapshot is restored, a third peer's round trip stays near its
  usual value.

Measure before and after: the time to migrate 1, 10 and 64 MiB on loopback and
at 50 ms. Streams have a 64 KiB window (audit issue 59), so expect about
1.2 MiB/s at 50 ms: ~50 s for 64 MiB. Today's datagrams are faster than that
when none is lost. If it matters, issue 59 is the fix, not a special case here.

## Alternatives

- **Resend requests for missing chunks.** The target asks for the chunks it
  lacks. No stream, but the handler has no timers, the source must keep the
  snapshot until it is confirmed, and every other message needs its own answer.
  It is a second reliability layer for one feature.
- **Blob transfer.** The source stores the snapshot and the target fetches it
  by hash. The least new code for bulk data, but compute does not depend on
  `dataforts`, any peer that learns a hash may fetch it while a snapshot can
  hold a sealed identity key, the target may have no session with the source,
  and it does nothing for the steps between.
- **Send everything twice.** Raises the odds without changing them in kind, at
  twice the traffic.

## Decisions

Agreed 2026-12-20.

1. **Contact lost after cutover:** repeat the activation until the target
   answers or is given up on, then report "outcome unknown". The source is not
   revived.
2. **No progress for 60 s is a failure**, settable in `MigrationOpts`.
   `restore()` is user code and may be slow, so the target reports that it has
   begun. That is a new message, sent only to peers that announce the tag.
   (The message turned out not to be needed, see [Progress](#progress).)
3. **`wait` keeps having no deadline of its own.** With slice 1 it always
   returns.
4. **Slice 1 may ship alone.** It turns the hang into an error on the current
   wire format.
