# Daemon migration over a reliable stream: plan

**Status: being built (2026-12-20)** on `LZL0/migration-reliable`. The
[decisions](#decisions) were agreed and the build authorized the same day;
[Progress](#progress) says which slices have landed. Closes audit issue 54 of
[`PERF_AUDIT_2026_12_19_REMAINING_SURFACES.md`](../misc/PERF_AUDIT_2026_12_19_REMAINING_SURFACES.md)
and the part of issue 66 that restores a snapshot on the ingress task. Written
on `LZL0/perf-critical` `f2011722c`; line numbers refer to that commit. Paths
are relative to `net/crates/net/`; `net/` stands for `src/adapter/net/`.

## Progress

Nothing has landed yet.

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

A migration stream needs an id the receiver recognises, as transfer streams
have bit 61 set and bit 48 clear. Proposed: bit 60 set, bits 61, 49 and 48
clear, and a 48-bit random nonce. Streams are matched to a migration by the
`daemon_origin` in each message, never by the id.

Application code can open a stream with any id. To check in slice 1: whether
anything reserves these ranges today. If nothing does, such a stream would
reach the migration handler, which must refuse what it cannot decode, and the
range should be refused to callers of `open_stream`.

### Sending

A send queue per stream, drained by one task with `send_with_retry`. The
dispatcher, the orchestrator's forwarding and the SDK all put messages there,
which replaces one spawned task per chunk and gives the snapshot flow control.

A queue holds at most one snapshot and the source's buffered events, both
bounded already. When the migration ends, its streams close after they drain.

### Receiving

Messages from a migration stream are put in order, then handled on a task for
that migration, not on the ingress task. Restoring a 64 MiB snapshot stalls
every peer for an estimated 40 ms today.

This changes an assumption. Handlers run one at a time now because ingress is
one task. With one task per migration, two migrations run at once, and one
migration's messages from two peers can too. Slice 2 has to show that the
orchestrator, source and target each lock per daemon, or serialise by daemon.

### Falling back

A node announces `net.compute.migration_stream@1` when it can receive these
streams. A sender uses a stream only to a peer that announces it, and sends
datagrams as today otherwise. The choice is made once per migration and hop and
kept, so the messages of one hop are never split.

The old path stays for as long as such nodes are supported. The receiver
accepts either.

### Ending

| What happens | What the orchestrator does |
|---|---|
| A stream gives up, before cutover | Fails the migration. The source keeps the daemon |
| A peer is declared failed, before cutover | The same |
| Either, after cutover has been sent | Does not revive the source. Repeats the pending message until it is answered or the time runs out, then reports that the outcome is unknown, with the phase it reached |
| No progress for a set time | The same as a failure in that phase |

After cutover the source may already have stopped, and the target may already
be live. Reviving the source could run the daemon twice, which is worse than
not running it. Today this case is silence; it becomes an error that names both
nodes.

## Slices

Each is one commit or PR, and leaves migration working.

1. **Fail instead of hanging.** The last table, on today's datagrams: peer
   failure and lack of progress end a migration. No wire change, and worth
   having alone. Includes the check on stream ids.
2. **Receive.** Recognise migration streams, order them, and handle each
   migration on its own task. Announce the tag. Nothing sends on them yet.
3. **Send.** The queue, the choice of path, and the SDK's initial messages.
4. **Three nodes.** Forwarding through an orchestrator on its own streams,
   including a path with one old node on either side.
5. **Remove the workarounds that are now dead** on the stream path, and record
   the results in the audit.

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
3. **`wait` keeps having no deadline of its own.** With slice 1 it always
   returns.
4. **Slice 1 may ship alone.** It turns the hang into an error on the current
   wire format.
