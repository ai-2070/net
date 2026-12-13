# Gang claim guard: one owner for a running exclusive claim (plan)

## Status

**Planned, 2026-12-13: a draft for review, not started.** It follows GANG-01's second round (PR #1582, branch `fixes-3`), which added `run_claimed_step` and left renewal opt-in: no executor in the crate runs workflow steps, so nothing makes a worker call it (see the audit's 2026-12-13 round, *Left open*). This plan makes the claim handle own its claim, and fixes three Mediums of [`BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md) that share that cause. The decisions under *The design* need answers before slice G1.

## The gap

A capability-bearing step goes through three free functions in `cortex/workflow/step.rs`. `drive_capability_step` claims an island and moves the task to `Running`. The worker then runs the step: since #1582 through `run_claimed_step`, or not. Finally `release_step` frees the island. What links them is `ActiveClaim { pub island }`: `Copy`, constructible by anyone, and owned by nobody. Each defect below is a different way that loose handle goes wrong.

- **GANG-01 (High; residual after #1582).** An `Active` reservation lapses `ReservationFold::DEFAULT_TTL` (30 s) after its last renewal. `run_claimed_step` renews it, but only for a worker that calls it. A worker that runs the step itself, holding the `ActiveClaim` from `StepGate::Running`, loses the exclusion at 30 s while it keeps running, and another claimant can be admitted.
- **GANG-04 (Medium).** `drive_capability_step` commits `Active`, then calls `wf.start(task)`. If that append fails, it returns `StepError::Workflow`. That error carries no claim, so the island stays held, and the caller cannot release it because it never got the handle.
- **GANG-05 (Medium).** `drive_capability_step` returns `Running` when the `start` append succeeds. The workflow fold ignores a transition for an unknown or terminal task (`workflow/fold.rs`, `DISPATCH_TASK_TRANSITIONED`). A task deleted or settled while the claim was being acquired is not moved to `Running`, but the helper still authorizes the step.
- **GANG-06 (Medium).** Release checks only that this node holds the island (`gang/claim.rs`, `release_island`), and `ActiveClaim` is `Copy`. Acquire A, release A, acquire B on the same island through the same pipeline, then run a delayed or duplicate release from a copy of A. It frees B while B's step runs.
- **Same TTL mismatch, in `TaskLease`** (`cortex/workflow/lease.rs`). The audit's CortEX pass traced GANG-01's cause to this second helper and did not number it separately. `TaskLease::apply` signs with `EnvelopeMeta::default()`, so a lease advertised for longer than 30 s is swept at 30 s. `0d4323533` fixed the same thing for gang `Reserved` announcements (`reservation_ttl_secs`), but not here.

## The design

### What a fix needs

1. A running claim is renewed for as long as its holder can run, without the worker having to remember to.
2. When renewal finds the claim lost, the step stops before anything else runs on the resource. `run_claimed_step` already does this.
3. Every exit releases the claim exactly once: completion, failure, a lost claim, cancellation and a failed start. A lost claim releases nothing, because a successor may hold the island.
4. A release frees only the acquisition it came from, never a later acquisition of the same island.
5. A step runs only if its task actually moved to `Running`.
6. Existing callers keep compiling. The old functions are deprecated, not removed (decision 1).


### `ClaimGuard`: the owning handle

```rust
#[must_use = "dropping a ClaimGuard releases the claim"]
pub struct ClaimGuard<'p, P: ClaimPipeline> {
    pipeline: &'p mut P,
    claim: ActiveClaim,
    acquisition: Acquisition, // opaque; see below
    state: GuardState,        // Held | Released | Lost
}
```

- **Not `Clone`, not `Copy`.** There is one guard per acquisition, so GANG-06's stale copy cannot exist in Rust code.
- **`claim(&self) -> ActiveClaim`** gives the plain descriptor to readers that only need the island, such as `SchedulerBridge::on_running` and its projections. A descriptor cannot release anything through the guard path (see *Fencing*).
- **`run(&mut self, step).await`** is `run_claimed_step` as a method: it renews every `ACTIVE_RENEW_INTERVAL`, drops the step on a lost claim or a renewal error, and on loss marks the guard `Lost`.
- **`release(self) -> Result<(), P::Error>`** releases and consumes the guard. It is a no-op for a `Lost` guard.
- **`Drop`** releases a `Held` guard synchronously. `ClaimPipeline::release` is synchronous (a fold apply), so this needs no async drop. An error there is logged with `warn!`, because `Drop` cannot return it. This is what makes cancellation safe: an aborted worker task drops the guard, and the island goes back at once instead of 30 s later.
- **Holding `&mut P`** means that while a step holds its island, its pipeline does nothing else. `GangClaimPipeline` is already built per job, so this costs nothing in the shipped wiring. A worker that wants several claims at once uses several pipelines, as today.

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
2. **Claim.** `Rejected` parks the task `Waiting`, as today.
3. **Start, compensated (GANG-04).** On `Active`, build the guard first, then append `start`. If the append fails, the guard is dropped on the error path and releases the island. The error returned is the workflow error. A release failure is attached to it rather than replacing it.
4. **Confirm (GANG-05).** `wf.wait_for_seq(seq).await` on the `start` append's sequence, then read `wf.get(task)`. Only `Running` returns `Acquired::Running(guard)`. Anything else drops the guard, which releases, and returns `NotStartable`. Reading after the sequence is applied also catches a delete or settle that landed after the append.

It has to be `async` for step 4, which is why it is a new function and not a change to `drive_capability_step`.

### Fencing a release to its acquisition (GANG-06)

The reservation fold cannot tell two acquisitions apart on its own. `Active` stores `holder` and `job_id`, one pipeline re-acquires with the same `job_id`, and the entry's `generation` moves with every renewal. So the fence lives in the pipeline:

- `ClaimPipeline` gains two methods with defaults, so existing implementations still compile:
  - `fn acquisition(&self, claim: &ActiveClaim) -> Option<Acquisition>`, the token of the pipeline's current acquisition of that island. The default is `None`: no fencing.
  - `fn release_acquisition(&mut self, claim: &ActiveClaim, acq: Acquisition) -> Result<bool, Self::Error>`, which releases only if `acq` is still current. The default calls `release`.
- `GangClaimPipeline` keeps `live: HashMap<IslandId, Acquisition>`. It sets the token at `Active` commit, taken from the commit's epoch, which is strictly increasing per pipeline. It removes the entry on release and on a renewal that reports `Lost`. A release with a stale token returns `Ok(false)` and signs nothing.
- The guard reads the token right after the claim and releases through `release_acquisition`. A descriptor copied out with `claim()` carries no token, so it cannot release B. The deprecated `release_step(&ActiveClaim)` keeps today's unfenced behaviour, and its deprecation note says so.

The fence covers one pipeline, which is the audit's trigger. Two pipelines for the same job on the same node can still free each other's acquisition, and so can a cross-node replay of the release announcement. Closing those needs an acquisition id in the signed `Active` payload, a wire change (decision 3).

### `TaskLease` retention

`TaskLease::apply` signs with the TTL that covers `until_unix_us`, through the same `reservation_ttl_secs` helper (made `pub(crate)` in `gang/claim.rs`). The default still applies to a shorter lease. No API change.

### Compatibility

- **Rust API, additive.** New: `ClaimGuard`, `acquire_step`, `Acquired`, `Acquisition`, and two defaulted `ClaimPipeline` methods. Deprecated, with notes pointing at the replacements: `drive_capability_step`, `StepGate`, `release_step` and `run_claimed_step`. `ActiveClaim` is unchanged, so `SchedulerBridge` and its tests need no edit.
- **No wire change, no binding change.** No binding exposes these functions; they are Rust-only surface of `cortex::workflow`.
- **One behaviour change.** A worker that moves to the guard and drops it without calling `release` now frees the island at once, where today the claim stranded until the TTL. That is the intent, and the release notes say so.

### Decisions for the maintainer

1. **Additive with deprecation, or a breaking replacement.** Recommendation: additive. The old functions stay for one release, deprecated, and are removed in the next breaking one. Replacing them now saves the deprecation shims, but breaks every worker at once for a fix whose old path keeps working.
2. **Release on `Drop`.** Recommendation: yes, with a `warn!` on failure. The alternative is a guard that only warns and leaves the claim to the TTL. That is simpler, but it leaves cancellation stranding the island for 30 s, the point cubic raised on #1582.
3. **Where the acquisition fence lives.** Recommendation: in the pipeline, as above, with no wire change. It closes GANG-06's trigger. An acquisition id in the signed `Active` payload would also cover several pipelines and cross-node replays, but it changes the reservation wire format, and belongs with GANG-10's live quorum work.
4. **Fold GANG-08 in?** GANG-08 has a replayed `Started` event make a parked task `Running` without a claim. The bridge could confirm only tasks with a live guard. Recommendation: no, keep it out. GANG-02 masks it today, and its fix belongs in the bridge's lifecycle mapping, not the guard. It goes to the Mediums plan.

## The slices

Each slice gets a witness that fails without it. The RED check reverts the slice's fix.

- **G0, `TaskLease` retention.** Witness: a lease acquired until now + 60 s is still held at 45 s under a sweeping fold. Today it is gone at about 30 s. Independent of the rest; it can land first.
- **G1, `ClaimGuard` and the release fence.** The guard, `run`, `release`, `Drop`, the two trait methods and `GangClaimPipeline`'s `live` table. Witnesses:
  - GANG-06's schedule (acquire A, release A, acquire B, release a copy of A) leaves B held. Today B is freed.
  - Dropping a held guard frees the island at once.
  - Dropping a `Lost` guard signs nothing.
  - Aborting the task that runs `guard.run` frees the island.
- **G2, `acquire_step`.** Witnesses:
  - A failing `start` append leaves the island free (GANG-04). Today it stays held.
  - A task deleted between the pre-check and the claim returns `NotStartable` with the island free (GANG-05). Today it returns `Running`.
  - The ordinary path still returns `Running` with the island held and renewed.
- **G3, deprecations and docs.** `#[deprecated]` on the four old items. Move the in-crate tests that exercise them to the new API where they test behaviour rather than the old shape. Update the `net-event-bus` skill's `scheduler.md`, which documents the old functions, the audit record for GANG-01/04/05/06, and the release notes.

## Risks

- **`Drop` releases with a synchronous fold apply.** That is cheap today. If the pipeline's release ever becomes a network round trip (the live quorum protocol GANG-10 defers), `Drop` must hand it to a task instead, and the guard needs a runtime handle for that.
- **`mem::forget` defeats the guard.** The TTL is the backstop, as now. It is a 30 s strand, not a double owner.
- **`acquire_step` waits for the workflow fold.** A materializer that lags or has stopped (PERSIST-05) makes `wait_for_seq` slow or never return. It needs a timeout, after which the guard is dropped, the island is released, and the result is an error naming the lag.
- **Holding `&mut P` across a step** forbids using the pipeline for anything else meanwhile. A worker that today interleaves claims on one pipeline has to split them.

## Not in scope

- GANG-07 (fence poisoning by rejected proposals), GANG-09 (missing topology unpins a claim) and GANG-10 (quorum arbitration across AP views). They concern the commit protocol and placement, not the handle.
- GANG-11 (no in-tree crash emitter), GANG-12 (multi-island rollback on errors) and GANG-13 (deadline after success). They go to the Mediums plan.
- Exposing claims to the bindings.
