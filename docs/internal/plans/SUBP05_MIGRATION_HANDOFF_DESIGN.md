# SUBP-05 and SUBP-09: handing a daemon off without losing what it accepted (design note)

## Status

**Draft for review, 2026-12-13.** Not implemented. SUBP-05 is the last Phase E finding of [`BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md`](BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md) still open, and re-checking it at `7e269fb19` found a larger defect under it (SUBP-09, below). The maintainer chose a design note before code (2026-12-13). The decisions at the end need answers before slice M1.

## The defects

A migration moves a daemon from a source S to a target T, driven by an orchestrator O, which may be S itself. The phases are: snapshot on S, restore on T, replay, cutover, cleanup and activation.

### SUBP-05: the source retires before the target confirms (residual)

`017a25830` closed the race the audit describes. `CleanupComplete` and `ActivateTarget` carry the source's final frontier, and T defers activation until events through it have arrived. The residual is in the `CutoverNotify` arm of `MigrationSubprotocolHandler` (`subprotocol/migration_handler.rs`). S sends its final events to T, then calls `MigrationSourceHandler::cleanup`, which unregisters the daemon, and only then tells O. Nothing waits for T. If T never applies the final events (the batch is lost, or T fails), S's copy is already gone.

### SUBP-09: events delivered to the source after its snapshot are lost (new)

- **Severity / status:** High, state loss; source-confirmed at `7e269fb19`, not runtime-reproduced.
- **Source:**
  - Every delivery goes through the SDK's `DaemonRuntime::deliver` (`sdk/src/compute.rs`). The Node, Python and Go bindings all forward to it. It calls `DaemonRegistry::deliver`, which hands the event straight to the daemon (`compute/registry.rs`). Nothing checks whether a migration is running.
  - `MigrationSourceHandler::buffer_event` (`compute/migration_source.rs`) has no production caller; only tests call it. So the source's migration buffer is always empty, and the final batch at cutover always is too.
  - The orchestrator's comment in `start_migration` (`compute/orchestrator.rs`) says the registry diverts post-snapshot events into the buffer once the source handler holds the migration. It does not.
- **Trigger / consequence:** Deliver an event to the daemon on S between `TakeSnapshot` and `CutoverNotify`. S applies it and returns its outputs to the caller. T restored from the earlier snapshot and never sees it. Cleanup then unregisters S's daemon, and the state change is gone. The window lasts from the snapshot until cutover: a whole restore and replay.
- **Why SUBP-05 looks harmless today:** the final batch is always empty, so S's early retirement loses nothing extra. Any fix for SUBP-09 that carries events across makes SUBP-05 live.

### Why the existing replay path cannot carry real deliveries

The target was built to replay events numbered in the daemon's own sequence space:

- `TargetMigrationState` keys pending events by `event.link.sequence` and drains them only when they are contiguous from `replayed_through + 1`, which starts at the snapshot's `through_seq` (`compute/migration_target.rs`, `drain_pending`).
- A delivered event's `link` is its producer's chain position. Two producers' events can carry the same sequence and collide in the map. Events from one producer are not contiguous with the daemon's `through_seq`, so they wait forever. With SUBP-05's barrier, T would then never activate.
- `drain_pending` discards the outputs replay produces (`Ok(_)`). The caller that delivered on S got nothing back, and nothing on T forwards the outputs, so they would be lost.
- `through_seq` is the daemon's output-chain position, and it moves only when `process` returns outputs (`DaemonHost::deliver`). A daemon that changes state without emitting keeps the same `through_seq`, so it cannot mark "the delta has arrived".

## What a fix needs

1. Every event S accepted before the handoff reaches T's state before T serves.
2. Outputs keep reaching the caller that delivered the event.
3. S keeps a usable copy until T has confirmed that it holds that state.
4. Exactly one owner at a time. S must not resume after T may have activated.
5. Mixed versions fail visibly or behave as today. They must never lose state silently in a case that works today.

## Two shapes

### A. Divert deliveries into the source buffer and replay them on T

`DaemonRuntime::deliver` would buffer while S is migrating. The buffer would assign a migration sequence, a new `BufferedEvents` message type would carry `(migration_seq, event)` pairs, and T would replay by migration sequence.

- It breaks requirement 2. A buffered event's outputs are produced later on T, where nobody is waiting for them. Keeping `deliver`'s synchronous outputs would need an output sink on T and a way to route each output back to its caller.
- Every migration that buffers anything needs the new message, so an older target cannot take part at all.
- Aborting after cutover has to replay the buffer into S's own daemon before S resumes.

### B. Keep processing on the source, seal it at cutover, and ship a final snapshot (recommended)

S keeps applying deliveries normally until cutover, returning outputs as today. At `CutoverNotify` it **seals** the daemon and takes a **final snapshot**, which goes to T. T restores the final state over the one it holds before it activates. S stays sealed, with its copy intact, until T confirms.

- Outputs are untouched (requirement 2). Up to the seal, events are processed where they arrive. After it, `deliver` on S refuses with a typed error, and the caller retries against T once it is active.
- No sequence problem. The delta travels as state, not as events.
- An abort before activation unseals S, which never stopped holding the latest state. Nothing has to be replayed.
- **Cost:** the window from seal to activation now includes one snapshot transfer, and deliveries in that window are refused rather than buffered. The first snapshot still warms T and proves the restore works. What it no longer shortens is the cutover.
- **Compatibility:** when S processed nothing since the first snapshot, which `DaemonHost` counts in `stats.events_processed`, there is no final snapshot and the wire is unchanged. Only a migration with real post-snapshot traffic needs both sides upgraded.

The rest of this note is B.

## Protocol (B)

1. **Seal.** At `CutoverNotify`, S's source handler moves the migration to `Cutover`, as today, and seals the daemon's registry entry. `DaemonRegistry::deliver` refuses a sealed daemon, checking under the host lock that it and `DaemonRegistry::snapshot` both take. So no delivery can land after the final snapshot. A check in `DaemonRuntime::deliver` alone would race: a delivery could pass it, then lock the host after the snapshot.
2. **Final snapshot.** If `events_processed` moved since the first snapshot, S takes a final snapshot and sends it to T as a new `FinalSnapshot` message, chunked like `SnapshotReady`. It carries a **handoff id**: the `xxh3` of the snapshot bytes, so it stays meaningful when `through_seq` did not move.
3. **Barrier.** `CleanupComplete` and `ActivateTarget` gain an optional trailing `handoff_id`, after `final_through`, which older decoders ignore. T defers activation until it has restored the final snapshot with that id. This is SUBP-05's deferral, keyed by id instead of sequence. `MigrationTargetHandler` gains `restore_final`, which replaces the daemon's state in place (`DaemonRegistry::restore_from_snapshot` already does this for standby groups). It refuses a final snapshot whose chain does not extend the one already restored.
4. **No cleanup at cutover.** S sends `CleanupComplete` (its name is now historical) without unregistering.
5. **Retire on confirmation.** O's `on_activate_ack` returns a new `RetireSource` message, sent to S. S unregisters only then. When O is S, the handler retires the local source directly. A `RetireSource` from anyone but the recorded orchestrator is refused, like the other arms.
6. **Abort before activation.** A `MigrationFailed` from T, or from O before O sent `ActivateTarget`, unseals S. The migration record is cleared and the daemon resumes as owner, with all its state.
7. **Ambiguity after `ActivateTarget`.** Once O has sent `ActivateTarget`, T may have gone live, so S must not resume. Today `MigrationHandle::wait_with_timeout` aborts the orchestrator record at any phase. After `ActivateTarget` that abort becomes "indeterminate": no failure goes to S, S stays sealed, and the outcome is reported to the caller. Only `RetireSource`, or an operator, ends it.

## Wire and compatibility

| Change | Older peer |
|---|---|
| `FinalSnapshot` (new type 10), sent only when S processed events after the first snapshot | An older T drops it and activates without it: today's loss, no worse. |
| `handoff_id` trailing on `CleanupComplete` and `ActivateTarget` | Ignored. An older T does not defer, as above. |
| `RetireSource` (new type 11) | An older S ignores it; it already retired at cutover. |
| A newer S under an older O, which never sends `RetireSource` | See decision 2. |

The migration subprotocol has no cross-language golden vectors and no version negotiation. These changes add none.

## Slices

Each slice gets a witness that fails without it.

- **M1, seal and final snapshot.** Steps 1–3. Witness: an event delivered between `TakeSnapshot` and `CutoverNotify` is in T's state after activation, through the three-node pump in `tests/migration_integration.rs`. This fails today (SUBP-09). A second witness: a delivery after the seal is refused, not applied and lost.
- **M2, retire on confirmation.** Steps 4–5. Witness: with `FinalSnapshot` dropped, T stays deferred and S still holds the daemon. Today S has unregistered (SUBP-05).
- **M3, abort and ambiguity.** Steps 6–7. Witnesses: a target failure after the seal leaves S serving, with every accepted event present; a timeout after `ActivateTarget` does not unseal S.
- **M4, cleanup.** Fix the orchestrator's comment. Document `buffer_event`, `take_buffered_events` and the source's final `BufferedEvents` as compatibility-only, or remove them if decision 3 says so. Record SUBP-09 in the audit.

## Decisions for the maintainer

1. **Shape B over A.** Recommendation: B. It keeps `deliver`'s outputs, needs no new wire for migrations without post-snapshot traffic, and makes aborts trivial. Its cost is a longer cutover window, with deliveries refused in it.
2. **An older orchestrator never sends `RetireSource`.** Either (a) S stays sealed until an operator retires it, or (b) S retires after a deadline. Recommendation: (b), with the deadline at 5 minutes and a `warn!` naming the migration. Outcome (b) with a failed target is today's loss, and only with an older orchestrator; (a) wedges every mixed-version migration.
3. **The source buffer path.** `buffer_event` and its kin are public, but nothing in the shipped wiring uses them. Recommendation: keep them, documented as compatibility-only, and remove them in a later breaking release.
4. **The refusal type for a sealed daemon.** Neither `DaemonError` (core or SDK) is `#[non_exhaustive]`, so a new variant breaks the bindings' exhaustive matches. That has happened before; see `#1505`. Recommendation: a new SDK variant `DaemonError::Migrating { origin }`, with the Node, Python and Go mappings updated in the same commit, because callers need to tell "retry against the target" apart from a processing failure. The alternative is `ProcessFailed("migrating")`: no break, but the condition is not typed.

## Not in scope

- Live re-routing of deliveries to T. Callers learn the new placement the way they do today.
- Buffering during the sealed window instead of refusing (shape A's machinery). It could come later, on top of B.
- Moving the bindings onto `net_sdk::Mesh` (`RUST_SDK_GAPS_PLAN.md` R2).
