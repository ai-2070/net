# Group failover: design note (slice E1)

## Status

**Implemented 2026-11-29** on branch `audit-phase-e`, one commit per slice, each with a test that fails without its fix:

| Slice | Commit |
|---|---|
| E1a, CGRP-01 | `e33590ce1` |
| E1b, CGRP-02/03/04 | `31add4638` |
| E1c, CGRP-05 | `a11938855` (decision 1 taken as one logical identity) |
| E1d, CGRP-06 | `50f1f12d1` |
| E1d, CGRP-07 | `dcb156ca7` |
| E1e, CGRP-08 | `495f7bd53` |

This note was written first, for slice E1 of [`BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md`](BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md). The plan asks for it to state the invariants before any code:

- which sequence space replay uses;
- who owns retained history;
- when a promotion counts as successful.

## The gap

`StandbyGroup` (`net/crates/net/src/adapter/net/compute/standby_group.rs`) keeps one active member, which processes inputs, and standbys, which hold snapshots. On failover it promotes the best-synced standby and replays the inputs buffered since the last sync. All seven findings were re-checked at `9968baea5` and are still present.

| Finding | Where | What goes wrong |
|---|---|---|
| CGRP-02 | `standby_group.rs:420-423`, `736-739` | Replay keeps an input when `event.link.sequence > synced_through`. The left side is a producer's input sequence. The right side is the active's *output* chain sequence (`snapshot.through_seq`). The two are unrelated, so accepted inputs are skipped or applied twice. |
| CGRP-03 | `:426`, `:742` | Promotion clears the shared buffer. A second standby, synced at the same point, then has no history to replay when it is promoted next. |
| CGRP-04 | `:423`, `:429` | `registry.deliver` errors during replay are discarded (`let _ =`), the buffer is cleared, and promotion returns `Ok`. The new active can be missing accepted inputs and is still published as healthy. |
| CGRP-05 | `host.rs:299-320` | `restore_from_snapshot` gives a standby the active's chain head. The standby keeps its own keypair, so its registry identity (B) and its emitted chain (origin A) disagree. Its next snapshot carries entity B with chain origin A, and `StateSnapshot::from_bytes` rejects it. |
| CGRP-01 | `group_coord.rs:155-163` | `route_event` calls `LoadBalancer::select`, which reserves a connection. Nothing ever completes it, so a member stops being routable after 10 000 lookups. |
| CGRP-07 | `sdk/src/groups/*.rs` | Group mutations (scale-up, replacement, standby re-placement) register hosts through the core registry directly. That skips the runtime's readiness check and its post-insert shutdown fence (`sdk/src/compute.rs:1050-1055`), so a shut-down runtime gets repopulated. |
| CGRP-08 | `sdk/src/compute.rs:1128-1154`, `groups/standby.rs:97-103` | An input is processed by the active, and only afterwards does a post-delivery observer append it to the buffer, taking the group lock separately. Two problems follow. A promotion between the two steps unbinds the observer, so a processed input goes unrecorded. And two processed inputs can be recorded in the opposite order to the one they were applied in. |
| CGRP-06 (Medium) | `replica_group.rs:133-151` and its siblings | A constructor that fails partway leaves the members it already registered behind. |

## The design

### 1. Replay uses a group-local input ordinal

- **The ordinal.** The group assigns every input it accepts for its active a group-local ordinal, `input_seq`. It starts at 1 and increases by one per accepted input. The replay log holds `(input_seq, event)` pairs.
- **No foreign sequences.** Nothing in replay reads `event.link.sequence` (the producer's sequence) or a snapshot's `through_seq` (the output chain's).
- **Per-member progress.** Each member records `applied_through: input_seq`. This is the last ordinal its state includes, and it replaces `synced_through` for replay decisions. `synced_through` stays as an informational output-chain field.
- **A sync's boundary.** A sync takes the active's snapshot and reads the group's current `input_seq` **in one critical section of the group lock**. Accepting inputs takes the same lock (§6), so the snapshot covers exactly the inputs up to that ordinal. Each standby restored from it gets `applied_through = boundary`.
- **The replay filter.** A member being promoted replays exactly the log entries with `input_seq > applied_through`, in ordinal order. That is CGRP-02. The X-19 partial-sync double execution also disappears, because a member's progress no longer depends on any other member's.

### 2. The group owns retained history

- **Who owns it.** The replay log belongs to the group, not to a sync cycle.
- **Truncation.** Entries are dropped only up to `min(applied_through)` over the **eligible** standbys. Promotion does not truncate at all; a promotion that truncated is what caused CGRP-03. After a promotion, the other standbys keep their `applied_through`, and they stay promotable as long as the log still covers them.
- **Eligible standbys.** A standby is eligible to be promoted if, and only if:
  - it is healthy;
  - it has been synced at least once since it was placed;
  - the log covers it, i.e. `applied_through >= log_floor`, where `log_floor` is the highest ordinal dropped.

  A standby that falls below the floor needs a fresh sync before it can be promoted. Promotion never picks it and replays a partial history over it.
- **Bounding the log.** A standby that is down cannot hold the log forever. The log is capped by entries and bytes (`MAX_REPLAY_LOG_ENTRIES`, `MAX_REPLAY_LOG_BYTES`; constants, so `StandbyGroupConfig` keeps its shape). When the cap is hit, the floor rises past the lagging standbys, which become ineligible until they are re-synced. They are counted and logged.

### 3. A promotion succeeds only if its replay succeeds

`promote` has these steps:

1. **Pick** the eligible standby with the highest `applied_through`.
2. **Replay** its missing ordinals in order. Each `registry.deliver` result is checked. Outputs produced during replay are discarded, as today: they were already emitted once by the old active.
3. **Publish** the candidate if every replayed input succeeds: it becomes the active, the term is bumped, and its `applied_through` becomes the log head. No snapshot is needed for this bookkeeping. A snapshot failure afterwards is reported, not ignored, but does not undo the promotion; the next sync retries it.
4. **On failure**, the candidate is not published:
   - It records `applied_through = last ordinal applied` and is marked ineligible until re-synced, since its state is now ahead of any snapshot.
   - The log is untouched.
   - Promotion moves on to the next eligible candidate.
   - If no candidate succeeds, `promote` returns a new `GroupError::ReplayFailed { ordinal, reason }`. The group then has no healthy active, and `health()` says so. It is never reported as successfully restored. This is CGRP-04.
5. **The old active's state** is changed only once a candidate has been published. That keeps the existing rule that a failed search leaves the group as it was (CORE #103).

### 4. The group is one logical identity (CGRP-05)

**Decision (maintainer, 2026-11-29): one logical identity.**

- **The chain.** A standby restored from the active's snapshot keeps extending that chain, so the group presents one continuous chain across failover. That is the contract `tests/migration_integration.rs` already pins: post-promotion outputs carry the original active's origin.
- **The defect.** A member's *snapshot* named its own keypair's entity (B) beside the adopted chain origin (A). `StateSnapshot::from_bytes` requires the two to agree, so it rejected every snapshot of a restored member.
- **The fix.** `DaemonHost` records the logical identity of the chain it continues (`chain_entity`), set by `restore_from_snapshot` when the snapshot's entity is not its own. `take_snapshot` names that entity. Routing still keys on each member's own origin; only what the chain and its snapshots claim is shared.
- **Alternative not taken.** Per-member chains: each member emits under its own origin after promotion. That drops the continuity contract.
- **Left open.** Migrating a restored member through `from_snapshot` with its own keypair. The snapshot now names the logical entity, and `from_snapshot`'s identity check would refuse it. A standby group member is not a migration source today.

### 5. Group mutations go through the runtime's admission (CGRP-07, CGRP-06)

- **The admission sequence, as implemented.** Every SDK group operation that registers hosts goes through two helpers in `sdk/src/groups/fence.rs`:
  - `require_ready` checks readiness before the core mutation. After a shutdown it reports `ShuttingDown`, otherwise `NotReady`.
  - `fence_after_registration` runs after the mutation, whether or not the mutation succeeded. If the runtime began shutting down meanwhile, it unregisters every member of the group and returns `ShuttingDown`. This is the same fence `spawn` uses.
- **What the fence removes.** It removes the group's whole roster, not only this call's insertions. An earlier draft of this note proposed diffing the roster before and after the mutation, through a helper called `admit_group_registration`. That was not needed: a shutdown drains the whole registry anyway, so removing members it would drain changes nothing.
- **Failed constructors (CGRP-06).** The core constructors track the hosts they registered. On an error partway through, they unregister those hosts and only those, then return the error.

### 6. Accepted inputs are recorded in the same step as processing (CGRP-08)

- **The interceptor.** The post-delivery observer is replaced by a **delivery interceptor** the runtime consults *before* processing. For an origin owned by a standby group, `DaemonRuntime::deliver` calls the group. The group takes its lock, checks that the origin is still its active, delivers through the registry, appends `(input_seq, event)` to the log, and returns the outputs.
- **Refusing a demoted member.** A delivery addressed to a member that is no longer active is refused with `NotActive`. It is never processed by a demoted host, and never accepted without being recorded.
- **What the lock gives.** Processing, recording, sync and promotion all hold the group lock, so:
  - the log order is the order inputs were applied in;
  - a sync's boundary is exact;
  - a promotion cannot fall between processing and recording.
- **Lock order** is group lock → registry (host mutex), on every path. The interceptor runs before the registry is touched, and nothing takes the group lock while holding registry locks.
- **One unsupported case.** A daemon whose `process` delivers into a standby group would either re-enter that group's lock, if it is its own group, or deadlock against a delivery running the other way, if it is another group. A thread-local guard in every build refuses any delivery nested inside a standby-group delivery with `DaemonError::ReentrantDelivery`. That replaces the debug assertion this note first planned.

### 7. Route lookup does not reserve (CGRP-01)

`GroupCoordinator::route_event` returns an origin for the caller to deliver to. It has no completion signal, and the SDK exposes none. It therefore uses a non-reserving lookup: the load balancer's selection with no connection taken. That is a new `LoadBalancer::select_unreserved`, which shares the selection logic and skips the reservation. Callers that want reservation-based balancing use the load balancer directly, with `record_completion`.

## Slices

All of these land in Phase E's PR. Each commit carries a test that fails without its fix.

| Slice | Findings | Proof |
|---|---|---|
| E1a | CGRP-01 | 20 000 `route_event` calls on a healthy two-member group all succeed (today they fail after 10 000 per member). |
| E1b | CGRP-02, CGRP-03, CGRP-04 (§1–§3) | **CGRP-02:** snapshot the active at output sequence 10, accept producer input sequence 1, promote; the input is applied once. **CGRP-03:** A/B/C synced, A accepts E, promote B, then promote C; C has E. **CGRP-04:** the promoted daemon fails E's replay; `promote` does not return `Ok`, and the next candidate is tried. |
| E1c | CGRP-05 (§4) | Sync A into B, promote B, deliver; B's outputs continue A's chain, and B's snapshot names A's entity and round-trips through `StateSnapshot::from_bytes`. |
| E1d | CGRP-07, CGRP-06 (§5) | **CGRP-07:** shut down the runtime, then scale up or replace; refused, and the registry stays empty. **CGRP-06:** request more members than there are placement candidates; no host from the failed attempt stays registered. |
| E1e | CGRP-08 (§6) | **Lost input:** a delivery racing a promotion is either recorded or refused, never processed unrecorded. **Ordering:** two concurrent deliveries are logged in the order they were applied. |

## Decisions for the maintainer

1. **Identity model (§4).** Decided 2026-11-29: one logical identity (chain continuity kept, snapshots made consistent).
2. **Promotion with no successful replay (§3).** Return `ReplayFailed`, leaving the group without an active, as recommended. The alternative is to publish a partial active, which is what happens today and is the defect.
3. **Log cap (§2).** 65 536 entries and 64 MiB, matching the migration buffer's byte cap. These are constants for now; making them per-group config would change `StandbyGroupConfig`, which callers build with struct literals.

## Risks

- **Behaviour change in the SDK.** `DaemonRuntime::deliver` to a standby group's demoted member now fails with `NotActive`; today it succeeds without being recorded.
- **Serialised deliveries.** A group's deliveries to its active are now serialised under the group lock. That matches the host's existing per-host mutex, so throughput is unchanged; it only moves the boundary.
- **Fork and replica groups.** These have no replay log and are affected only by E1a, E1d and CGRP-06.

## Not in scope

- CGRP-09 (placement spread) and CGRP-10 (scale-down subscription teardown). Both are Mediums that share no function with this slice.
- Cross-node fencing via `term` (X-1).
