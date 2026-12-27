# Gang claim guard: one owner for a running exclusive claim (plan)

## Status

**Done, 2026-12-13, on branch `gang-claim-guard`** (stacked on `fixes-3`, PR #1582). Planned the same day; see *As landed* below for the commits and for where the work departed from this plan. It follows GANG-01's second round (PR #1582, branch `fixes-3`), which added `run_claimed_step` and left renewal opt-in: no executor in the crate runs workflow steps, so nothing makes a worker call it (see the audit's 2026-12-13 round, *Left open*). This plan makes the claim handle own its claim, carries one acquisition identity from the handle through the reservation fold to the replicas that vote on it, and wires those votes to a live RPC. Along the way it fixes GANG-04, -05, -06, -07, -08 and -10 of [`BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md).

The maintainer's decisions, 2026-12-13:

1. A breaking replacement of the old step functions, not a deprecation.
2. A guard releases its claim when dropped.
3. GANG-10's repair is part of this plan: an acquisition id in the signed payload, votes bound to one proposal per term, and the live quorum-ack RPC.
4. GANG-08 is folded in.

GANG-07 came in with decision 3, because GANG-10's fix makes a replica validate the proposer's authority before it votes, and that validation is GANG-07's repair. Two smaller decisions remain under *The design*.

### As landed (2026-12-13, branch `gang-claim-guard`)

Every slice was re-checked against the code first, and each witness was checked to fail with its fix reverted or disabled (the RED check, named in each commit).

| Slice | Commit | Witnesses |
|---|---|---|
| G0 | `d38f069bb` | `a_lease_is_retained_until_its_deadline` |
| G1 | `bbd06232d` | `dropping_a_held_guard_frees_the_island_at_once`, `cancelling_a_running_step_frees_the_island` |
| G2 | `1d71525c0` | `a_failed_start_releases_the_claim` (GANG-04), `a_task_deleted_during_the_claim_is_not_started` (GANG-05), `an_unknown_task_takes_no_claim` |
| G3 | `853d2b722` | `a_started_signal_cannot_start_a_parked_task_without_a_claim` (GANG-08) |
| G4 | `b136815c7` | `only_a_release_naming_the_current_acquisition_frees_it`, `a_release_left_over_from_an_earlier_acquisition_cannot_free_a_later_one` (GANG-06), `existing_reservation_states_keep_their_wire_indices` |
| G5 | `af7f3bdd0` | `diverged_views_cannot_both_commit_one_island` (GANG-10), `a_non_holders_proposal_moves_no_fence` (GANG-07), `a_holder_refused_for_a_stale_term_recovers_above_the_reported_one`, loom `diverged_proposers_at_one_epoch_never_both_reach_a_majority` |
| G6 | `2f12193cf` | `an_owner_cut_off_from_its_majority_stops_before_a_successor_starts`, `a_release_opens_the_island_to_a_successor_at_once`, `the_renewal_budget_fits_well_inside_the_lease` |
| G7a | `7c71c4bde` | none new: the seam (`QuorumTransport`, async `ClaimPipeline`), behaviour unchanged |
| G7b | `368cf269c` | `tests/gang_quorum_rpc.rs`: real votes across loopback nodes, brutal test #3 with a real partition, restart abstention, fail-closed mixed set |
| G8 | this commit | docs |

Departures from the plan as written, and why:

- **G3, narrower rule.** The plan said the bridge confirms `Running` only for a task holding a claim. That would have broken tasks that need no exclusive resource, which reach `Running` through their daemon's `Started`. The rule that landed refuses a `Started` only for a task parked `Waiting` or `Blocked` without a claim, which is GANG-08's case. The refusals are counted (`SchedulerBridge::refused_starts`); there is no `started_without_claim` metric.
- **G4, legacy `Active`.** The fold still accepts a legacy `Active`. Only an older node emits one, and from G7 an older node cannot commit anything, because it has no vote to ask with. No node on this version emits it. The wire check is a Rust test of the postcard variant indices, not a `cross_lang` fixture: no other language decodes this payload.
- **G5, when a replica drops a held proposal early.** Only on the holder's own word: an entry the holder signed past that acquisition without running it. A first version also cleared on a view showing the island free or held by someone else. The GANG-10 witness caught it: views diverge, so one proposer's view could release another's acquisition. A failed commit withdraws the acks it did collect, so it blocks nobody for a lease. *Correction to the G5 commit message:* it says the GANG-06 pipeline witness caught the loose rule. In fact that witness caught the opposite gap (a released acquisition still held at the replicas), and the GANG-10 witness caught the loose rule.
- **G6, a seeded generation.** Recovery above a reported term fixes the fence side of review #4, but the fold's per-publisher anti-reorder still refuses a restarted pipeline's low generations, so a node that restarts still needs a seeded counter. *Review follow-up:* `with_generation` (which built an in-process cohort) is gone. `GangClaimPipeline::new` now takes the `QuorumTransport` and seeds from `fresh_start_generation` (the wall clock times a block, and at least a block above the last start in the process), so a new pipeline never reuses an acquisition number and a restarted node starts above its earlier generations. `with_quorum` takes an explicit seed for a durable counter. `GangClaimPipeline` gained a shared cohort and a live `Reachability` handle for the in-process transport.
- **G7, split in two.** G7a introduced `QuorumTransport` and made `ClaimPipeline::claim` and `renew` async (release stays synchronous, so `Drop` still releases). G7b added the subprotocol. `commit_active` takes a `CommitRequest`.
- **Release notes.** Not written here. The behaviour changes are listed in the audit's round for this branch, which feeds the next release notes.

**Changed 2026-12-27: a renewal is repeated.** `run` gave up at the first renewal without a majority, so one lost datagram could stop a step, and a replica that restarted was not taken back in. The guard now renews as `ExclusiveIsland` does (`gang/renewal.rs`): it counts on the island for 20 s from before it asked for the last votes that made a majority, repeats rounds until then, raises its term above that of a replica that refuses, and withdraws nothing before the step has stopped. That replaces the bound under *Renewal is execution fencing* below: the owner stops by `t + 20 s`, a successor starts at `t + 30 s` at the earliest. The step is polled while a renewal is on its way. A guard left idle for 20 s has lost its claim, and `is_held` says so; before, `run` started the step and found out up to 10 s later. For a caller that renews by hand, `renew` says `true` while the claim is held, also when this one round found no majority; `ClaimPipeline::hold` says when to renew and until when it is held, and `ClaimPipeline::lost` tells the replicas once the step has stopped.

Left open:

- **The pipeline does not gossip its reservation.** `GangClaimPipeline` applies its `Reserved` and `Activated` to the proposer's own fold only. A replica's check that its view shows no other live holder is therefore only as good as the gossip that reaches it by other paths (`MeshNode::reserve_island` broadcasts; the pipeline does not). The vote rule does not depend on it: binding and the signed authority hold without it. But broadcasting from the pipeline would make the view check do work. It is a follow-up.
- **The `webrtc` admission-gate line** in the new dispatch branch was not compiled locally: it copies the subnet-admission branch's line, and CI builds that feature.

## The gap

A capability-bearing step goes through three free functions in `cortex/workflow/step.rs`. `drive_capability_step` claims an island and moves the task to `Running`. The worker then runs the step: since #1582 through `run_claimed_step`, or not. Finally `release_step` frees the island. What links them is `ActiveClaim { pub island }`: `Copy`, constructible by anyone, and owned by nobody. Under the claim, the `→ Active` commit asks a quorum of replicas, but every replica's fence (`gang/quorum.rs`, `FenceLedger`) records only an epoch, and all the fences live in one process (`gang/active.rs`, `ReplicaCohort`).

- **GANG-01 (High; residual after #1582).** An `Active` reservation lapses `ReservationFold::DEFAULT_TTL` (30 s) after its last renewal. `run_claimed_step` renews it, but only for a worker that calls it. A worker that runs the step itself, holding the `ActiveClaim` from `StepGate::Running`, loses the exclusion at 30 s while it keeps running, and another claimant can be admitted.
- **GANG-04 (Medium).** `drive_capability_step` commits `Active`, then calls `wf.start(task)`. If that append fails, it returns `StepError::Workflow`. That error carries no claim, so the island stays held, and the caller cannot release it because it never got the handle.
- **GANG-05 (Medium).** `drive_capability_step` returns `Running` when the `start` append succeeds. The workflow fold ignores a transition for an unknown or terminal task (`workflow/fold.rs`, `DISPATCH_TASK_TRANSITIONED`). A task deleted or settled while the claim was being acquired is not moved to `Running`, but the helper still authorizes the step.
- **GANG-06 (Medium).** Release checks only that this node holds the island (`gang/claim.rs`, `release_island`), and `ActiveClaim` is `Copy`. Acquire A, release A, acquire B on the same island through the same pipeline, then run a delayed or duplicate release from a copy of A. It frees B while B's step runs. The fold cannot tell A from B: `Active` stores `holder` and `job_id`, a pipeline re-acquires with the same `job_id`, and the entry's generation moves with every renewal.
- **GANG-07 (Medium).** `commit_active` advances each replica's fence while collecting votes, before the reservation fold checks that the proposer holds the island. A non-holder proposing a very high epoch moves the fences and is then refused by the fold. The rightful holder's next, ordinary epoch is then below every fence and gets `NoQuorum`, with no way to recover.
- **GANG-08 (Medium).** `scheduler_bridge/lifecycle.rs` turns every `Started` signal for a known task into `ConfirmRunning`, without asking whether the task holds a claim. A late or replayed `Started` for a task parked `Waiting` after a failed acquisition makes it `Running`, and the projection then asks for execution with no claim. GANG-02's fix made this reachable through ordinary registry delivery.
- **GANG-10 (known limitation, high level).** A replica votes on `(island, epoch)` alone and accepts an equal epoch from anyone. Two nodes with diverging AP views of the reservation fold can each admit themselves as owner, and both reach `Committed` against the same replicas, at equal or increasing epochs. The quorum-ack RPC was never wired (`MESH_SCHEDULER_GANG_CLAIM_PLAN.md`, *Live quorum-ack RPC*), so in production the "replicas" are fences in the proposer's own process, and the quorum arbitrates nothing across nodes.
- **Same TTL mismatch, in `TaskLease`** (`cortex/workflow/lease.rs`). The audit's CortEX pass traced GANG-01's cause to this second helper and did not number it separately. `TaskLease::apply` signs with `EnvelopeMeta::default()`, so a lease advertised for longer than 30 s is swept at 30 s. `0d4323533` fixed the same thing for gang `Reserved` announcements (`reservation_ttl_secs`), but not here.

## The design

### What a fix needs

1. A running claim is renewed for as long as its holder can run, without the worker having to remember to.
2. When renewal finds the claim lost, the step stops before anything else runs on the resource. `run_claimed_step` already does this.
3. Every exit releases the claim exactly once: completion, failure, cancellation and a failed start. A lost claim releases nothing, because a successor may hold the island.
4. One acquisition has one identity, which the handle, the reservation fold and the replicas all agree on. A release or renewal acts only on its own acquisition.
5. A step runs only if its task actually moved to `Running`, and only a task holding a claim is confirmed `Running` by the bridge.
6. At most one proposal per island per term is accepted by a majority, whatever each proposer's view of the reservation fold. Only the holder of a live reservation can move a replica's fence.
7. An owner cut off from a majority stops before a successor can be admitted.
8. A replica that restarts cannot vote for a stale owner.

### `ClaimGuard`: the owning handle

```rust
#[must_use = "dropping a ClaimGuard releases the claim"]
pub struct ClaimGuard<'p, P: ClaimPipeline> {
    pipeline: &'p mut P,
    claim: ActiveClaim,  // island + acquisition, see below
    state: GuardState,   // Held | Released | Lost
}
```

- **Not `Clone`, not `Copy`,** and only `acquire_step` makes one. There is one guard per acquisition.
- **`claim(&self) -> ActiveClaim`** gives the descriptor to readers, such as `SchedulerBridge::on_running` and its projections. `ActiveClaim` becomes `{ island, acquisition }` with private fields and getters. It is still `Copy`, but it can no longer release anything: with `release_step` gone, release goes only through the guard, and the fold checks the acquisition.
- **`run(&mut self, step).await`** is `run_claimed_step` as a method. It renews every `ACTIVE_RENEW_INTERVAL` through the quorum (see *Renewal is execution fencing*). It drops the step on a lost claim or a renewal error, and on loss marks the guard `Lost`.
- **`release(self) -> Result<(), P::Error>`** releases and consumes the guard. It is a no-op for a `Lost` guard.
- **`Drop` releases a `Held` guard (decision 2).** A release is a local fold apply plus a fire-and-forget `Withdraw` to the replicas, not a quorum round trip, so it stays synchronous even with the live RPC. The pipeline does not gossip the release itself (see *Left open*): the replicas learn of it from the `Withdraw`, and see the `Released` in their own folds only if it reaches them by another path. A failure is logged with `warn!`, because `Drop` cannot return it, and the island then lapses with its TTL. An aborted worker task whose release succeeds therefore gives the island back at once, instead of 30 s later.
- **Holding `&mut P`** means that while a step holds its island, its pipeline does nothing else. `GangClaimPipeline` is already built per job. A worker that wants several claims at once uses several pipelines, as today.

A claim that spans steps (the plan's "rewound past the acquiring step") lives as long as the guard does. The worker keeps the guard across those steps and calls `run` once per step.

### Acquiring: `acquire_step` replaces `drive_capability_step`

```rust
pub async fn acquire_step<'p, P: ClaimPipeline>(
    wf: &WorkflowAdapter,
    pipeline: &'p mut P,
    task: TaskId,
    req: &CapabilityRequirement,
) -> Result<Acquired<'p, P>, StepError<P::Error>>;

pub enum Acquired<'p, P: ClaimPipeline> {
    Running(ClaimGuard<'p, P>),
    Waiting,
    /// The task was gone or settled; nothing is held.
    NotStartable,
}
```

1. **Pre-check.** If `wf.get(task)` is absent or terminal, return `NotStartable` without claiming. This saves a pointless claim; the post-check below is what decides.
2. **Claim.** `Rejected` parks the task `Waiting`, as today. `claim` becomes `async`, because the commit now waits for the replicas' votes.
3. **Start, compensated (GANG-04).** On `Active`, build the guard first, then append `start`. If the append fails, the guard is dropped on the error path and releases the island. The error returned is the workflow error. A release failure is attached to it rather than replacing it.
4. **Confirm (GANG-05).** `wf.wait_for_seq(seq).await` on the `start` append's sequence, then read `wf.get(task)`. Only `Running` returns `Acquired::Running(guard)`. Anything else drops the guard, which releases, and returns `NotStartable`. Reading after the sequence is applied also catches a delete or settle that landed after the append. The wait has a timeout; on expiry the guard is dropped and the error names the lagging materializer.

### One acquisition identity, on the wire (GANG-06, decision 3)

The acquisition id is the epoch at which the claim was committed. Proposal binding (below) makes it unique per island. Renewals carry it unchanged, while the announcement's own generation keeps moving. The reservation payload gains two variants, appended so existing variant indices are unchanged:

- `ReservationState::Activated { holder, job_id, acquisition }` replaces `Active` for gang claims.
- `ReservationState::Released { acquisition }` is a release that names its acquisition. The fold applies it only over an `Activated` entry with the same holder and the same acquisition, and stores the result as `Free`. Anything else is rejected.

`Free` stays for `Reserved → Free`, which `TaskLease` and an unactivated gang reservation use. *As landed,* the fold still accepts a legacy `Active` (from `Free` or the holder's `Reserved`, and as its own heartbeat), so older writers and `release_island` keep working; nothing in the gang claim path writes one any more, and an `Active` entry carries no acquisition, so GANG-06's protection covers `Activated` claims only. An `Active` entry nobody renews lapses within one TTL.

The payload is postcard: there are no field names and no version byte, so an older node cannot decode the new variants. It drops them, and its view of the island stays `Reserved` or `Free`. That older node cannot commit an `Active` of its own, though: every commit now needs votes through the new RPC, and no upgraded replica answers an older proposer, which has no RPC to ask with. A mixed-version replica set fails closed: no quorum, no claim.

### Replica votes bound to one proposal per term (GANG-10, GANG-07)

A proposal is `{ island, epoch, holder, acquisition, authority }`. `authority` is the proposer's own signed `Reserved` announcement for the island. Each replica's fence keeps, per island, the accepted proposal and when it expires on the replica's own monotonic clock. A replica acks only if all of these hold:

1. **Authority (GANG-07).** `authority` verifies under the holder's key, names this island with an unexpired deadline, and was signed at a generation below `epoch`. The replica's own view of the reservation fold does not show a different live holder. The check comes before anything is recorded, so a refused proposal moves no fence.
2. **One proposal per term (GANG-10).** No proposal is accepted for the island, or the accepted one has expired, or the incoming one is the same proposal (`holder` and `acquisition` equal: a retry or a renewal). A different proposal at an equal epoch is refused, which is GANG-10's double commit. A higher epoch from a different holder is refused while the accepted lease is live: only expiry or a matching `Released` clears it.
3. **Monotonic epoch.** `epoch` is not below the highest the replica has witnessed for the island.

A refusal carries the replica's highest witnessed epoch. A proposer with valid authority retries once at `max(highest) + 1`. That is the recovery path GANG-07 asks for, and it replaces the per-pipeline epoch seed (`with_generation`) as the fence's recovery, which never worked across leaders (review #4). The generation seed itself stays, now taken from `fresh_start_generation` by `GangClaimPipeline::new` (G6). A replica that sees a matching `Released` in its fold clears the accepted proposal early, so the next owner need not wait out the lease.

### Renewal is execution fencing

`ClaimGuard::run` renews through the same vote: the same proposal, re-acked. On a majority ack, the owner applies the renewal to its fold, as today. If the majority refuses, or no majority answers within the ack timeout, the result is `Lost`, and the step is dropped. A replica's acceptance expires `ACTIVE_LEASE` after the last ack it gave.

No overlap needs no synchronized clocks, only bounded clock drift. Let `t` be the time the owner sent its last renewal that a majority acked. The owner stops by `t + ACTIVE_RENEW_INTERVAL + ACK_TIMEOUT`: its next renewal is due one interval after `t`, and it gives up on it one ack timeout later. Every acking replica acked after `t`, since the ack answers that send, and holds the lease `ACTIVE_LEASE` from its own ack, so it will not accept a successor before `t + ACTIVE_LEASE`. The plan requires `ACTIVE_RENEW_INTERVAL + ACK_TIMEOUT` well below `ACTIVE_LEASE`: 10 s plus 2 s against 30 s, with the margin covering clock-rate drift. A witness checks the arithmetic (slice G6).

### The live quorum-ack RPC

- **Transport.** A new subprotocol: `Propose`, `Renew`, `Ack`, `Refuse { highest }`. The replicas are the island's `ReplicaSet`, colocated under `ColocationStrict`, so a round trip stays LAN-local, as the gang plan's latency gate assumes. The subprotocol id is assigned in slice G7 in [`net/crates/net/docs/SUBPROTOCOLS.md`](../../../net/crates/net/docs/SUBPROTOCOLS.md), and added to `CONTROL_SUBPROTOCOL_STREAM_IDS` in `mesh.rs`, so vote traffic never makes a session busy.
- **One vote rule, two carriers.** A `QuorumTransport` trait has two implementations: the in-process `ReplicaCohort`, kept for the loom models and the partition tests, and the RPC. The fence logic is written once, in `FenceLedger`, and both carriers call it.
- **Replica restart.** Fences live in memory. A restarted replica abstains from every vote for one `ACTIVE_LEASE` after start. In that time any lease it might have acked has expired at the owners' side by the arithmetic above, so it cannot vote for a stale owner. It needs no durable fence store (decision B).
- **Authentication.** Votes ride the mesh's authenticated sessions. A replica answers only proposals from session peers, and checks `authority` against the proposer's session identity.

### The bridge confirms only claimed tasks (GANG-08)

*As landed* (`SchedulerBridge::lifecycle_transition`): a `Started` for a task parked `Waiting` or `Blocked` is confirmed only while the bridge holds a claim for it, which `on_running` records from `guard.claim()`. Otherwise it is counted (`refused_starts`) and dropped. A `Started` for a task that is not parked (`Submitted`, or already `Running`) is confirmed as before, claim or not: the bridge cannot tell a task that needs an exclusive resource from one that does not. That is a known gap; the step itself is still authorized only by `acquire_step`.

### `TaskLease` retention

`TaskLease::apply` signs with the TTL that covers `until_unix_us`, through the same `reservation_ttl_secs` helper, which lives beside `ReservationFold` in `fold/reservation.rs` so the task lease never imports the gang module. The default still applies to a shorter lease.

### Compatibility (breaking, decision 1)

- **Rust API.** Removed: `drive_capability_step`, `StepGate`, `release_step` and `run_claimed_step`. `ClaimPipeline::claim` and `renew` become `async`. `release` takes the acquisition. `ActiveClaim`'s field becomes private. `GangClaimPipeline::with_generation` is removed and `GangClaimPipeline::new` takes the `QuorumTransport` (a `MeshNode` in production) and seeds its own generation (see G6 above); `with_quorum` takes an explicit seed. New: `ClaimGuard`, `acquire_step`, `Acquired`, `QuorumTransport`. `run_claimed_step` lands in #1582 and is removed here before it ships in a release, so nobody has to migrate off it.
- **Wire.** Two new `ReservationState` variants and a new subprotocol. Mixed versions fail closed, as described above. There are no golden vectors for the reservation payload; slice G4 adds them to `tests/cross_lang_*`, since the payload is signed and other languages may verify it.
- **Bindings.** None expose these functions.
- **Behaviour.** Claims need a reachable majority of live replicas running this version. A dropped guard frees its island at once. A `Started` without a claim no longer starts anything. All three go in the release notes, with the upgrade order: every replica of an island before its proposers.

### Decisions (both taken as recommended)

- **A. GANG-07 inside this plan.** Decided: yes, as above, and landed in G5. The authority check is part of GANG-10's vote rule, and fixing GANG-07 elsewhere would have meant changing the same function twice.
- **B. Replica restart: abstain or persist.** Decided: abstain for one `ACTIVE_LEASE`, landed in G7. A durable fence store would let a restarted replica vote at once, but it is a new store with its own crash-consistency work, and availability matters less here than not starting a second owner.

## The slices

Each slice gets a witness that fails without it. The RED check reverts the slice's fix. G0 is independent. G1–G3 change only the handle and the bridge. G4–G7 change the protocol, in that order.

- **G0, `TaskLease` retention.** Witness: a lease acquired until now + 60 s is still held at 45 s under a sweeping fold. Today it is gone at about 30 s.
- **G1, `ClaimGuard`, and removing the old API.** The guard, `run`, `release` and `Drop`. The old functions are removed and the in-crate callers and tests are moved to the guard. Witnesses:
  - Dropping a held guard frees the island at once.
  - Dropping a `Lost` guard signs nothing.
  - Aborting the task that runs `guard.run` frees the island.
- **G2, `acquire_step`.** Witnesses:
  - A failing `start` append leaves the island free (GANG-04). Today it stays held.
  - A task deleted between the pre-check and the claim returns `NotStartable` with the island free (GANG-05). Today it returns `Running`.
  - The ordinary path returns `Running` with the island held and renewed.
- **G3, claimed-only confirmation (GANG-08).** Witness: a replayed `Started` for a task parked `Waiting` with no claim appends no start, and the counter moves. Today the task becomes `Running`.
- **G4, the acquisition on the wire (GANG-06).** `Activated` and `Released`, the fold rules, and golden vectors. Witnesses:
  - GANG-06's schedule (acquire A, release A, acquire B, then a release naming A) leaves B held, through one pipeline and through two. Today B is freed.
  - A legacy `Active` is refused for a new entry. *Not landed:* the fold still accepts it (see *As landed*, G4).
- **G5, proposal-bound fences (GANG-10, GANG-07), in process.** The new `FenceLedger` and `ReplicaCohort` as the first `QuorumTransport`. Witnesses:
  - Two reservation folds that diverged both hold `Reserved` for one island, against a shared cohort. At most one commits, at equal epochs and at increasing ones. Today both commit (GANG-10).
  - A non-holder's high-epoch proposal is refused and leaves every fence where it was. The holder then commits at its ordinary epoch. Today the holder gets `NoQuorum` (GANG-07).
  - A refused holder with valid authority recovers by retrying above the reported highest epoch.
  - The loom models in `tests/loom_models.rs` are extended to the new vote rule.
- **G6, renewal through the quorum.** Witnesses, under paused tokio time:
  - An owner cut off from the majority gets `Lost` and drops its step within `ACTIVE_RENEW_INTERVAL + ACK_TIMEOUT`.
  - A successor on the majority side commits only after `ACTIVE_LEASE`, and the two never run at once.
  - A matching `Released` lets the successor commit at once.
- **G7, the live RPC.** The subprotocol, the replica side, restart abstention and authentication. Witnesses:
  - Three nodes over the loopback transport commit, renew and release through real votes.
  - The gang plan's brutal test #3 over that transport: split the replica set, both sides attempt `→ Active`, heal. At most one side ever reached `Active`.
  - A restarted replica abstains for one lease.
  - An older-version replica set gives `NoQuorum`.

  New integration test files are pinned in `ci.yml`, as the guard job requires.
- **G8, docs.** The `net-event-bus` skill's `scheduler.md`, which documents the removed functions. `MESH_SCHEDULER_GANG_CLAIM_PLAN.md`'s status, whose *Live quorum-ack RPC* item this closes. The audit record for GANG-01/04/05/06/07/08/10, the Mediums plan's Phase F, and the release notes.

## Risks

- **G7 is the largest slice.** It is the integration the gang plan deferred. If it slips, G1–G6 still land, and with them every finding except GANG-10's cross-node half, which needs real votes. The fallback is to ship G1–G6 and keep GANG-10 open.
- **Claims now need a live majority.** A replica set below quorum, or partly on an older version, refuses every claim. That is the point of a CP edge, but operators will see it as an outage, so the refusal has to name its cause: `NoQuorum { acks, needed }` with the refusing replicas' reasons.
- **The renewal budget.** `ACTIVE_RENEW_INTERVAL + ACK_TIMEOUT` must stay well under `ACTIVE_LEASE`. A slow LAN that pushes acks past the timeout turns into spurious `Lost`. The constants live together, and a test asserts the inequality.
- **`acquire_step` waits for the workflow fold.** A materializer that lags or has stopped (PERSIST-05) makes it time out. The guard is released and the error says why.
- **`mem::forget` defeats the guard.** The lease is the backstop: a 30 s strand, not a double owner.
- **Holding `&mut P` across a step** forbids using the pipeline for anything else meanwhile. A worker that interleaves claims on one pipeline has to split them.

## Not in scope

- GANG-09 (missing topology unpins a claim). It is a placement decision, not a handle or vote defect, and it goes to the Mediums plan's Phase Q.
- GANG-11 (no in-tree crash emitter), and the Lows GANG-12 and GANG-13. They go to the Mediums plan.
- Escrow and sub-island claims, still deferred by the gang plan.
- Exposing claims to the bindings.
