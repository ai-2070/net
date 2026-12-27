//! Capability-bearing steps (plan piece 5 / Phase D) — the one
//! cross-plan seam to Thunderdome.
//!
//! A step that requires an *exclusive* capability must obtain it
//! through the Thunderdome match→claim pipeline and **must not run**
//! until an `Active` claim handle is held. The lifecycle layer states
//! the requirement and reacts to the claim result; it never appends to
//! a `ReservationFold` and never reads the capability/topology folds
//! for placement (locked decision 4: `requires_capability` is a
//! *filter*, not a claim — a hint is never a hold).
//!
//! That contract is made **structural** here, not conventional:
//! [`acquire_step`] takes only a [`WorkflowAdapter`] and a
//! [`ClaimPipeline`] — it has no fold to touch, so a step *cannot*
//! bypass Thunderdome by construction. The production pipeline
//! ([`GangClaimPipeline`]) is the only thing wired to the reservation
//! fold, and it is the Thunderdome flow itself (match → reserve →
//! quorum-`Active`).

use crate::adapter::net::behavior::fold::{
    CapabilityFold, Fold, IslandId, IslandTopologyFold, JobId, NodeId, ReservationFold,
};
use crate::adapter::net::behavior::gang::active::commit_reserved;
use crate::adapter::net::behavior::gang::claim::{fresh_start_generation, ACTIVE_RENEW_INTERVAL};
use crate::adapter::net::behavior::gang::renewal::Renewal;
use crate::adapter::net::behavior::gang::{
    match_islands, ActiveCommitOutcome, Ballot, ClaimError, ClaimOutcome, Claimant, MatchCriteria,
    QuorumTransport, ReplicaCohort, ReplicaSet,
};
use crate::adapter::net::current_timestamp_micros;
use crate::adapter::net::identity::EntityKeypair;

use tokio::time::Instant;

use super::adapter::WorkflowAdapter;
use super::types::{TaskId, TaskStatus};

/// A descriptor of a held `Active` claim: the island and the
/// acquisition it was committed under (BUG_AUDIT_2026_11_14 GANG-06).
///
/// A descriptor grants nothing on its own. The claim is owned by its
/// [`ClaimGuard`], the only thing that releases it, and the reservation
/// fold frees an island only for a release naming its current
/// acquisition, so a copy kept past its release cannot free a later
/// acquisition of the same island.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveClaim {
    island: IslandId,
    acquisition: u64,
}

impl ActiveClaim {
    /// A descriptor for `island` under `acquisition` (the epoch the
    /// claim was committed at).
    pub fn new(island: IslandId, acquisition: u64) -> Self {
        Self {
            island,
            acquisition,
        }
    }

    /// The island (exclusive resource) held.
    pub fn island(&self) -> IslandId {
        self.island
    }

    /// The acquisition the claim was committed under.
    pub fn acquisition(&self) -> u64 {
        self.acquisition
    }
}

/// The exclusive-capability requirement of a step. Per locked decision
/// 4 this is a *match* the pipeline consumes — never a hold. The
/// lifecycle states it; it never evaluates placement itself.
pub struct CapabilityRequirement {
    /// The Thunderdome match (capability query + numeric filter +
    /// selection policy).
    pub criteria: MatchCriteria,
    /// How long the resulting `Reserved` lasts before foreign takeover.
    pub reserve_ttl_us: u64,
}

/// Outcome of handing a [`CapabilityRequirement`] to the claim
/// pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimResult {
    /// An exclusive capability is held — the `Active` claim handle. The
    /// step may run.
    Active(ActiveClaim),
    /// No capacity / contention / lost reservation. The step stays
    /// `Waiting` and re-requests later.
    Rejected,
}

/// The one cross-plan seam. The lifecycle hands a
/// [`CapabilityRequirement`] to this and reacts to the
/// [`ClaimResult`]. Implementors encapsulate the *entire* contact with
/// resource arbitration; the lifecycle depends only on this trait.
///
/// The seam is **bidirectional**: `claim` acquires, `release` returns
/// the island to the pool. Every abnormal exit of a step that holds an
/// `Active` claim (failed, cancelled, deleted, rewound-past) must
/// `release` it — an un-released claim is a stranded GPU (the audit's
/// cross-cutting rule). Acquire without release is the one-directional
/// bug the matching `release` closes.
pub trait ClaimPipeline {
    /// Error type for a claim attempt (sign/apply-level failures,
    /// distinct from a clean [`ClaimResult::Rejected`]).
    type Error: Send;

    /// Hand `req` to Thunderdome's match→claim pipeline and report
    /// whether an `Active` handle is now held. Asynchronous: the commit
    /// waits for the island's replicas to vote.
    fn claim(
        &mut self,
        req: &CapabilityRequirement,
    ) -> impl std::future::Future<Output = Result<ClaimResult, Self::Error>> + Send;

    /// Release a previously-held [`ActiveClaim`], returning its island
    /// to the pool. The substrate *can* compensate here — unlike an
    /// external side effect, a held claim is its own to revoke. Should
    /// be idempotent at the resource layer (releasing an island the
    /// caller no longer holds is a no-op).
    fn release(&mut self, claim: &ActiveClaim) -> Result<(), Self::Error>;

    /// Renew a held [`ActiveClaim`] while its step runs, returning
    /// whether it is still held. On `Ok(false)` the exclusion is gone and
    /// the step must stop before anything else runs on the resource
    /// (GANG-01).
    ///
    /// [`ClaimGuard::run`] does both. A caller that renews by hand calls
    /// this when [`hold`](Self::hold) says so, or at least every
    /// [`ACTIVE_RENEW_INTERVAL`],
    /// and [`lost`](Self::lost) once the step of a lost claim has stopped.
    /// The future can be dropped at any point.
    ///
    /// The default holds forever, for pipelines whose claims do not
    /// expire.
    fn renew(
        &mut self,
        claim: &ActiveClaim,
    ) -> impl std::future::Future<Output = Result<bool, Self::Error>> + Send {
        let _ = claim;
        std::future::ready(Ok(true))
    }

    /// Until when `claim` is held if no renewal succeeds, and when to renew
    /// it next. Each [`renew`](Self::renew) moves `renew_at` on.
    ///
    /// `None`, the default, for a claim that is held until `renew` says
    /// otherwise.
    fn hold(&self, claim: &ActiveClaim) -> Option<ClaimHold> {
        let _ = claim;
        None
    }

    /// The step of a claim that was lost has stopped. Whoever still keeps
    /// the resource for it can be told now, and not before.
    fn lost(&mut self, claim: &ActiveClaim) {
        let _ = claim;
    }
}

/// How long a claim is held ([`ClaimPipeline::hold`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimHold {
    /// When to renew it.
    pub renew_at: Instant,
    /// When it is lost, if no renewal succeeds before.
    pub until: Instant,
}

/// What [`acquire_step`] did with the task.
pub enum Acquired<'p, P: ClaimPipeline> {
    /// The capability is held and the task is confirmed `Running`: the
    /// step may execute. Carries the guard that owns the claim.
    Running(ClaimGuard<'p, P>),
    /// The claim was rejected; the task is parked `Waiting` and will
    /// re-request on a later drive.
    Waiting,
    /// The task was unknown or already settled, before or after the
    /// claim. Nothing is held: a claim taken for it was released.
    NotStartable,
}

impl<P: ClaimPipeline> std::fmt::Debug for Acquired<'_, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Acquired::Running(guard) => f.debug_tuple("Running").field(guard).finish(),
            Acquired::Waiting => f.write_str("Waiting"),
            Acquired::NotStartable => f.write_str("NotStartable"),
        }
    }
}

/// How long [`acquire_step`] waits for the workflow fold to apply the
/// task's `start` before it gives up, releases the claim and reports
/// [`StepError::StartUnconfirmed`].
pub const START_CONFIRM_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Error from acquiring a capability-bearing step.
#[derive(Debug)]
pub enum StepError<E> {
    /// The claim pipeline errored.
    Pipeline(E),
    /// Writing the resulting task transition to the workflow chain
    /// failed. Any claim taken for it was released.
    Workflow(super::super::error::CortexAdapterError),
    /// Writing the task's `start` failed, and so did releasing the claim
    /// taken for it. Both failures are kept: the claim lapses with its
    /// reservation TTL.
    Compensation {
        /// Why the `start` append failed.
        workflow: super::super::error::CortexAdapterError,
        /// Why the release failed.
        release: E,
    },
    /// The workflow fold did not apply the task's `start` (sequence
    /// `seq`) within [`START_CONFIRM_TIMEOUT`], or its materializer
    /// stopped. The claim was released.
    ///
    /// The `start` is already in the chain and applies whenever the
    /// materializer catches up, so before the release a `wait` was
    /// appended behind it: the chain applies in order, so the task ends
    /// parked `Waiting`, not `Running` with no claim. `park` is that
    /// append's failure, if it failed: the task may then still reach
    /// `Running`, and the worker must park or fail it.
    StartUnconfirmed {
        /// The `start` append's sequence.
        seq: u64,
        /// Why the compensating `wait` append failed, if it did.
        park: Option<super::super::error::CortexAdapterError>,
    },
}

/// Acquire a capability-bearing step: hand its requirement to
/// `pipeline`, and move `task` to `Running` only once the claim is held
/// and the start has really applied.
///
/// - **Pre-check.** An unknown or settled task is
///   [`Acquired::NotStartable`] without a claim.
/// - **Claim.** `Rejected` parks the task `Waiting`.
/// - **Start, compensated (BUG_AUDIT_2026_11_14 GANG-04).** On `Active`
///   the claim goes into its [`ClaimGuard`] first, then the `start` is
///   appended. If the append fails, the claim is released before the
///   error is returned; a failed release is returned with it
///   ([`StepError::Compensation`]).
/// - **Confirm (GANG-05).** An append that succeeded proves nothing on
///   its own: the workflow fold ignores a transition for an unknown or
///   settled task. The task is read back once the fold has applied the
///   start, and only `Running` returns [`Acquired::Running`]. A task
///   deleted or settled while the claim was taken gets its claim
///   released and is `NotStartable`. A start not applied within
///   [`START_CONFIRM_TIMEOUT`] is followed by a `wait`, so it can never
///   leave the task `Running` once its claim is released
///   ([`StepError::StartUnconfirmed`]).
///
/// The task **never** touches a reservation fold here: this function
/// has none to touch. The only path to an exclusive resource is
/// through `pipeline`, so "a step can't bypass Thunderdome" is a
/// property of the signature, not a discipline.
pub async fn acquire_step<'p, P: ClaimPipeline>(
    wf: &WorkflowAdapter,
    pipeline: &'p mut P,
    task: TaskId,
    req: &CapabilityRequirement,
) -> Result<Acquired<'p, P>, StepError<P::Error>> {
    if !wf.get(task).is_some_and(|t| !t.status.is_terminal()) {
        return Ok(Acquired::NotStartable);
    }
    match pipeline.claim(req).await.map_err(StepError::Pipeline)? {
        ClaimResult::Active(claim) => {
            let guard = ClaimGuard::new(pipeline, claim);
            let seq = match wf.start(task) {
                Ok(seq) => seq,
                Err(workflow) => {
                    return Err(match guard.release() {
                        Ok(()) => StepError::Workflow(workflow),
                        Err(release) => StepError::Compensation { workflow, release },
                    });
                }
            };
            match tokio::time::timeout(START_CONFIRM_TIMEOUT, wf.wait_for_seq(seq)).await {
                Ok(Ok(())) => {}
                // Timed out, or the materializer stopped. The `start` is
                // still queued and would make the task `Running` with no
                // claim once applied, so park the task behind it first:
                // the chain applies in order, and the `wait` lands last.
                // Then the guard is dropped on the way out, which
                // releases the claim.
                Ok(Err(_)) | Err(_) => {
                    let park = wf.wait(task).err();
                    return Err(StepError::StartUnconfirmed { seq, park });
                }
            }
            if wf.get(task).map(|t| t.status) == Some(TaskStatus::Running) {
                Ok(Acquired::Running(guard))
            } else {
                drop(guard);
                Ok(Acquired::NotStartable)
            }
        }
        ClaimResult::Rejected => {
            wf.wait(task).map_err(StepError::Workflow)?;
            Ok(Acquired::Waiting)
        }
    }
}

/// The folds + identity a [`GangClaimPipeline`] reads/writes — the
/// "where I match and reserve, and who I am" context. Bundled so the
/// pipeline constructor doesn't thread five `&_`/`u64` args (two of
/// which, `node_id` and `job`, are bare `u64`s).
pub struct GangClaimContext<'a> {
    /// Capability fold (step 1 of the match).
    pub capability: &'a Fold<CapabilityFold>,
    /// Island-topology fold (step 2 numeric filter).
    pub topology: &'a Fold<IslandTopologyFold>,
    /// Reservation fold the reserve + Active commit land on.
    pub reservations: &'a Fold<ReservationFold>,
    /// Identity signing the reservation announcements.
    pub keypair: &'a EntityKeypair,
    /// This node's id (the claim holder).
    pub node_id: NodeId,
}

/// Production [`ClaimPipeline`] backed by the Thunderdome gang
/// scheduler — the only component here wired to the reservation fold.
///
/// `claim` is the Thunderdome flow itself: match (read capability +
/// topology) → reserve the first available island (AP) → quorum-commit
/// `Active` (the one CP edge). It uses only the public gang surface
/// (`match_islands` / `single_island_claim` / `commit_active`), so it
/// can't reach into the scheduler's internals.
pub struct GangClaimPipeline<'a> {
    ctx: GangClaimContext<'a>,
    /// Single generation owner: every reserve / epoch / release
    /// announcement this pipeline signs takes the next value, so they
    /// stay strictly-monotonic. Replaces a duplicate `generation`
    /// counter plus a throwaway `Claimant` that was rebuilt (and reset
    /// to 1) on every commit (review #11).
    claimant: Claimant<'a>,
    /// How this pipeline reaches the island's replicas: an in-process
    /// cohort, or the live gang-quorum subprotocol on a mesh node.
    quorum: std::sync::Arc<dyn QuorumTransport>,
    replica_set: ReplicaSet,
    reachable: Reachability,
    job: JobId,
    /// Each committed acquisition that was not released yet.
    live: std::collections::HashMap<IslandId, Renewal>,
}

/// An island's in-process replica fences, shared by the pipelines that
/// propose to them. It is a [`QuorumTransport`].
pub type SharedCohort = std::sync::Arc<parking_lot::Mutex<ReplicaCohort>>;

/// The replicas of an island's set this node can reach right now: all of
/// them when healthy, a subset in a partition. A cloneable handle, so
/// whatever observes reachability can update it while a step runs and the
/// next renewal sees the change.
#[derive(Debug, Clone)]
pub struct Reachability(std::sync::Arc<parking_lot::RwLock<Vec<NodeId>>>);

impl Reachability {
    /// Start with `reachable`.
    pub fn new(reachable: Vec<NodeId>) -> Self {
        Self(std::sync::Arc::new(parking_lot::RwLock::new(reachable)))
    }

    /// Replace the reachable set.
    pub fn set(&self, reachable: Vec<NodeId>) {
        *self.0.write() = reachable;
    }

    /// The reachable set now.
    pub fn get(&self) -> Vec<NodeId> {
        self.0.read().clone()
    }
}

impl<'a> GangClaimPipeline<'a> {
    /// Build a pipeline for `job`, claiming over `ctx` and committing
    /// `Active` against the island's `replica_set` through `quorum` (a
    /// mesh node's live gang-quorum subprotocol in production: pass the
    /// `MeshNode`). `reachable` is the live set of replicas this node can
    /// solicit, all of `replica_set` when healthy.
    ///
    /// The starting generation comes from [`fresh_start_generation`]: a
    /// block above every generation an earlier pipeline of this node can
    /// have signed, in this process or a previous one. The acquisition is
    /// a generation, so a new pipeline never reuses an earlier
    /// acquisition number, and a delayed `Withdraw` or `Propose` of an
    /// old claim cannot be mistaken for the new one at the replicas.
    pub fn new(
        ctx: GangClaimContext<'a>,
        replica_set: ReplicaSet,
        reachable: Reachability,
        quorum: std::sync::Arc<dyn QuorumTransport>,
        job: JobId,
    ) -> Self {
        Self::with_quorum(
            ctx,
            replica_set,
            reachable,
            quorum,
            job,
            fresh_start_generation(),
        )
    }

    /// Like [`new`](Self::new) with an explicit starting generation, for
    /// a caller that keeps a durable per-island counter. The seed must be
    /// above every generation this node has signed for the island, or
    /// the fold's per-publisher anti-reorder refuses the pipeline's
    /// reserves and acquisition numbers can repeat (review #4).
    ///
    /// `quorum` may also be a [`SharedCohort`]: in-process fences, which
    /// arbitrate nothing between nodes and are only for tests and
    /// simulation.
    pub fn with_quorum(
        ctx: GangClaimContext<'a>,
        replica_set: ReplicaSet,
        reachable: Reachability,
        quorum: std::sync::Arc<dyn QuorumTransport>,
        job: JobId,
        start_generation: u64,
    ) -> Self {
        let claimant =
            Claimant::with_generation(ctx.reservations, ctx.keypair, ctx.node_id, start_generation);
        Self {
            ctx,
            claimant,
            quorum,
            replica_set,
            reachable,
            job,
            live: std::collections::HashMap::new(),
        }
    }

    /// The live reachability handle this pipeline proposes through.
    pub fn reachability(&self) -> Reachability {
        self.reachable.clone()
    }

    fn next_gen(&mut self) -> u64 {
        self.claimant.next_gen()
    }
}

impl ClaimPipeline for GangClaimPipeline<'_> {
    type Error = ClaimError;

    async fn claim(&mut self, req: &CapabilityRequirement) -> Result<ClaimResult, ClaimError> {
        // [1] Match — read-only over capability + topology. The
        //     lifecycle stated the requirement; Thunderdome evaluates
        //     placement.
        // Liveness pruning (MeshOS ↔ Scheduler Projection 4) is fed on the
        // node claim path via `MeshNode::set_liveness_down`; this seam isn't
        // wired to a liveness source yet, so it passes an empty down-set.
        let islands = match_islands(
            self.ctx.capability,
            self.ctx.topology,
            &req.criteria,
            &std::collections::HashSet::new(),
        );
        if islands.is_empty() {
            return Ok(ClaimResult::Rejected);
        }

        // [2] Reserve the first available island (AP, optimistic).
        let until = current_timestamp_micros().saturating_add(req.reserve_ttl_us);
        let mut reserved = None;
        for island in islands {
            let gen = self.next_gen();
            let (outcome, authority) = crate::adapter::net::behavior::gang::reserve_island_signed(
                self.ctx.reservations,
                self.ctx.keypair,
                self.ctx.node_id,
                gen,
                island,
                until,
            )?;
            if outcome == ClaimOutcome::Won {
                reserved = Some((island, authority));
                break;
            }
        }
        let Some((island, authority)) = reserved else {
            return Ok(ClaimResult::Rejected);
        };

        // [3] Quorum-commit Active (the one CP edge), with the signed
        //     reserve as the authority to propose. The epoch rides the
        //     generation: the next counter value, which is strictly
        //     above the reserve's generation.
        // Without a commit, `commit_reserved` gives the reserve back.
        let (outcome, epoch, committed) = commit_reserved(
            &mut self.claimant,
            self.quorum.as_ref(),
            &self.replica_set,
            || self.reachable.get(),
            island,
            self.job,
            &authority,
        )
        .await?;
        match outcome {
            ActiveCommitOutcome::Committed => {
                let ballot = Ballot::first(island, epoch, self.ctx.node_id);
                let renewal = Renewal::new(self.replica_set.clone(), ballot, authority, committed);
                self.live.insert(island, renewal);
                Ok(ClaimResult::Active(ActiveClaim::new(island, epoch)))
            }
            // No quorum (minority partition) or a takeover stole the
            // reserve: no Active, so the step is rejected and re-requests.
            ActiveCommitOutcome::NoQuorum { .. } | ActiveCommitOutcome::LostReservation => {
                Ok(ClaimResult::Rejected)
            }
        }
    }

    fn release(&mut self, claim: &ActiveClaim) -> Result<(), ClaimError> {
        // Release this acquisition — the matching release for the
        // Active commit. Signed at the next generation so it can't be
        // reordered behind the claim. A no-op if we no longer hold this
        // acquisition (idempotent), and never a release of a later one
        // (GANG-06).
        let gen = self.next_gen();
        crate::adapter::net::behavior::gang::release_acquisition(
            self.ctx.reservations,
            self.ctx.keypair,
            self.ctx.node_id,
            gen,
            claim.island(),
            claim.acquisition,
        )?;
        // And tell the replicas, so the island is open to the next
        // proposer at once instead of after the lease.
        if self
            .live
            .get(&claim.island)
            .is_some_and(|renewal| renewal.ballot().acquisition == claim.acquisition)
        {
            if let Some(renewal) = self.live.remove(&claim.island) {
                self.quorum
                    .withdraw(self.replica_set.members(), renewal.ballot());
            }
        }
        Ok(())
    }

    async fn renew(&mut self, claim: &ActiveClaim) -> Result<bool, ClaimError> {
        // One round of votes, the execution fence. Without a majority the
        // claim goes on for as long as the last votes last, and nothing is
        // withdrawn: the step still runs.
        let Some(renewal) = self
            .live
            .get_mut(&claim.island)
            .filter(|renewal| renewal.ballot().acquisition == claim.acquisition)
        else {
            return Ok(false);
        };
        let round = renewal
            .round(
                self.quorum.as_ref(),
                &self.reachable.get(),
                self.ctx.keypair,
                self.ctx.reservations,
            )
            .await;
        match round {
            Ok(true) => {}
            Ok(false) => return Ok(true),
            Err(_) => return Ok(false),
        }
        // Then heartbeat the Active entry at the next generation (GANG-01).
        let outcome = crate::adapter::net::behavior::gang::claim::renew_active_island(
            self.ctx.reservations,
            self.ctx.keypair,
            self.ctx.node_id,
            self.claimant.next_gen(),
            claim.island(),
            self.job,
            claim.acquisition,
        )?;
        // The fold no longer holds the claim.
        if outcome != ClaimOutcome::Won {
            renewal.end();
        }
        Ok(outcome == ClaimOutcome::Won)
    }

    fn hold(&self, claim: &ActiveClaim) -> Option<ClaimHold> {
        let held = self
            .live
            .get(&claim.island)
            .filter(|renewal| renewal.ballot().acquisition == claim.acquisition);
        Some(match held {
            Some(renewal) => ClaimHold {
                renew_at: renewal.due(),
                until: renewal.until(),
            },
            // Released, or never this pipeline's.
            None => ClaimHold {
                renew_at: Instant::now(),
                until: Instant::now(),
            },
        })
    }

    fn lost(&mut self, claim: &ActiveClaim) {
        // Replicas that voted for it lately would keep the island for up to
        // a lease. The release names the acquisition, so it cannot free
        // another one's.
        let _ = self.release(claim);
    }
}

/// How [`ClaimGuard::run`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimedStep<T> {
    /// The step finished while the claim was still held. The guard
    /// still holds the claim: the worker completes the task and lets the
    /// guard release it.
    Completed(T),
    /// The claim is lost: a renewal found it gone, or none succeeded in
    /// time. The step was dropped then, so it ran no further on the
    /// resource. The worker parks or fails the task, and clears the claim from
    /// whatever recorded it, as it does after a release: for the
    /// scheduler bridge that is `SchedulerBridgeDriver::on_released`. A
    /// claim left in the bridge's registry would let a late `Started`
    /// restart the parked task with no claim (GANG-08).
    Lost,
}

/// Where a [`ClaimGuard`] stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GuardState {
    /// The claim is held; dropping the guard releases it.
    Held,
    /// The claim is lost; there is nothing to release.
    Lost,
    /// [`ClaimGuard::release`] ran.
    Released,
}

/// The one owner of a held exclusive claim (BUG_AUDIT_2026_11_14
/// GANG-01; `GANG_CLAIM_GUARD_PLAN.md`).
///
/// A capability-bearing step used to be held together by a `Copy`
/// [`ActiveClaim`] that nothing owned: renewing it was the worker's
/// job, and so was releasing it on every exit. The guard owns the claim
/// instead:
///
/// - [`run`](Self::run) runs a step while renewing the claim, and drops
///   the step the moment the claim is lost.
/// - [`release`](Self::release) releases it and consumes the guard.
/// - **Dropping a held guard releases the claim.** A cancelled step or
///   an aborted worker task gives the island back at once instead of
///   stranding it until the reservation TTL.
///
/// It is neither `Clone` nor `Copy`, and only the step driver makes
/// one, so there is one guard per acquisition. A claim that spans steps
/// lives as long as its guard: keep the guard and call `run` once per
/// step.
///
/// The guard borrows the pipeline mutably, so the pipeline does nothing
/// else while it holds a claim. [`GangClaimPipeline`] is built per job;
/// several claims at once take several pipelines.
#[must_use = "dropping a ClaimGuard releases the claim"]
pub struct ClaimGuard<'p, P: ClaimPipeline> {
    pipeline: &'p mut P,
    claim: ActiveClaim,
    state: GuardState,
}

impl<P: ClaimPipeline> std::fmt::Debug for ClaimGuard<'_, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaimGuard")
            .field("claim", &self.claim)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl<'p, P: ClaimPipeline> ClaimGuard<'p, P> {
    /// Take ownership of `claim`, just committed through `pipeline`.
    fn new(pipeline: &'p mut P, claim: ActiveClaim) -> Self {
        Self {
            pipeline,
            claim,
            state: GuardState::Held,
        }
    }

    /// The claim this guard holds, as a plain descriptor for readers
    /// that only need the island (the scheduler bridge's registry and
    /// projections). Releasing goes through the guard alone.
    pub fn claim(&self) -> ActiveClaim {
        self.claim
    }

    /// Whether the claim is held, as of now.
    ///
    /// Only [`run`](Self::run) renews. A guard left idle between two steps
    /// for longer than its hold (20 s from the last renewal, for
    /// [`GangClaimPipeline`]) has lost its claim, and the next `run` does
    /// not start its step.
    pub fn is_held(&self) -> bool {
        let over = self
            .pipeline
            .hold(&self.claim)
            .is_some_and(|hold| Instant::now() >= hold.until);
        self.state == GuardState::Held && !over
    }

    /// Run `step` on the held resource, renewing the claim until it
    /// finishes.
    ///
    /// With a [`GangClaimPipeline`] the claim is renewed every 10 s. A
    /// renewal that finds no majority is repeated, while the step goes on,
    /// until 20 s after the last one that did. The claim is lost then, or
    /// as soon as a majority refuses it, at least 10 s before another node
    /// can have the island
    /// ([`renewal`](crate::adapter::net::behavior::gang::renewal)). Any other
    /// pipeline says itself when to renew ([`ClaimPipeline::hold`]), or is
    /// asked every
    /// [`ACTIVE_RENEW_INTERVAL`].
    ///
    /// The step is polled on the caller's task, also while a renewal is on
    /// its way. When the claim is lost, the step future is dropped before
    /// anything else happens, and [`ClaimedStep::Lost`] is returned. The
    /// step is not polled once the time of its claim is over, and its output
    /// is not returned if that happened while its last part ran. A renewal
    /// error drops the step too and is returned: the claim can no longer be
    /// confirmed. The guard still owns the claim after an error, so dropping
    /// it releases the claim if it is still this node's.
    ///
    /// A guard that no longer holds its claim does not run the step.
    ///
    /// The step must yield. A future that blocks its thread keeps the claim
    /// from being renewed and can outlive it; run blocking work on
    /// `spawn_blocking` and await it here.
    pub async fn run<F>(&mut self, step: F) -> Result<ClaimedStep<F::Output>, P::Error>
    where
        F: std::future::Future,
    {
        if self.state != GuardState::Held {
            return Ok(ClaimedStep::Lost);
        }
        if let Some(out) = self.run_while_held(step).await? {
            return Ok(ClaimedStep::Completed(out));
        }
        self.state = GuardState::Lost;
        self.pipeline.lost(&self.claim);
        Ok(ClaimedStep::Lost)
    }

    /// `None`: the claim was lost. The step has been dropped in any case.
    async fn run_while_held<F>(&mut self, step: F) -> Result<Option<F::Output>, P::Error>
    where
        F: std::future::Future,
    {
        let mut step = std::pin::pin!(step);
        let mut renew_at = Instant::now() + ACTIVE_RENEW_INTERVAL;
        loop {
            let hold = self.pipeline.hold(&self.claim);
            let until = hold.map(|hold| hold.until);
            tokio::select! {
                biased;
                out = poll_until(step.as_mut(), until) => return Ok(out),
                () = tokio::time::sleep_until(hold.map_or(renew_at, |hold| hold.renew_at)) => {}
            }
            renew_at = Instant::now() + ACTIVE_RENEW_INTERVAL;
            let held = tokio::select! {
                biased;
                held = self.pipeline.renew(&self.claim) => held?,
                out = poll_until(step.as_mut(), until) => return Ok(out),
            };
            if !held {
                return Ok(None);
            }
        }
    }

    /// Release the claim and consume the guard. A no-op for a claim
    /// already lost.
    pub fn release(mut self) -> Result<(), P::Error> {
        if self.state != GuardState::Held {
            return Ok(());
        }
        self.state = GuardState::Released;
        self.pipeline.release(&self.claim)
    }
}

impl<P: ClaimPipeline> Drop for ClaimGuard<'_, P> {
    fn drop(&mut self) {
        if self.state != GuardState::Held {
            return;
        }
        self.state = GuardState::Released;
        // A release is a local fold apply, so it can run here. `Drop`
        // cannot return its error; the reservation TTL is the backstop.
        if self.pipeline.release(&self.claim).is_err() {
            tracing::warn!(
                island = self.claim.island(),
                "a dropped claim guard could not release its island; it lapses with its reservation TTL"
            );
        }
    }
}

/// Poll `step` for as long as its claim is held. `None` if that ended first.
async fn poll_until<F: std::future::Future>(
    mut step: std::pin::Pin<&mut F>,
    until: Option<Instant>,
) -> Option<F::Output> {
    use std::future::Future;
    let over = || until.is_some_and(|until| Instant::now() >= until);
    let mut ended = std::pin::pin!(async {
        match until {
            Some(until) => tokio::time::sleep_until(until).await,
            None => std::future::pending().await,
        }
    });
    std::future::poll_fn(|cx| {
        // The timer may not have fired yet when its time is over.
        if over() || ended.as_mut().poll(cx).is_ready() {
            return std::task::Poll::Ready(None);
        }
        step.as_mut().poll(cx).map(|out| (!over()).then_some(out))
    })
    .await
}

/// Advisory classification of a step's side-effect profile (corrections
/// #3). The substrate can't *verify* side-effect freedom, so this is
/// convention the worker respects, not enforcement: a `SideEffecting`
/// step that already completed should not be silently re-run on rewind
/// without a registered compensating step, whereas `Pure` / `Idempotent`
/// steps are safe to re-execute. Rewind reconstructs lifecycle metadata
/// deterministically; it does **not** undo external side effects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StepKind {
    /// No external side effects — safe to re-execute freely.
    #[default]
    Pure,
    /// Has side effects but re-execution leaves the world unchanged
    /// (e.g. an idempotent PUT) — safe to re-execute.
    Idempotent,
    /// Produces non-idempotent external effects (an email, a payment, a
    /// non-idempotent API call). Re-execution is unsafe.
    SideEffecting,
}

impl StepKind {
    /// May this step be safely re-executed (e.g. on a rewind/retry)
    /// given whether it `already_completed`? `Pure` / `Idempotent` are
    /// always safe; a completed `SideEffecting` step is not (the worker
    /// should require a compensating step instead). Advisory.
    pub fn may_reexecute(self, already_completed: bool) -> bool {
        match self {
            StepKind::Pure | StepKind::Idempotent => true,
            StepKind::SideEffecting => !already_completed,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use super::*;
    use crate::adapter::net::behavior::fold::{
        CapabilityFilter, CapabilityMembership, CapabilityQuery, EnvelopeMeta, FoldKind,
        IslandRecord, NodeState, ReservationQuery, ReservationState, SignedAnnouncement, UnitSet,
    };
    use crate::adapter::net::behavior::gang::{NumericFilter, SelectionPolicy};
    use crate::adapter::net::cortex::workflow::TaskStatus;
    use crate::adapter::net::redex::Redex;

    /// A test double: returns a forced result and records that it was
    /// consulted. Lets the seam tests prove the driver routes purely
    /// through the pipeline.
    struct ForcedPipeline {
        result: ClaimResult,
        calls: u32,
        releases: u32,
    }
    impl ClaimPipeline for ForcedPipeline {
        type Error = std::convert::Infallible;
        async fn claim(
            &mut self,
            _req: &CapabilityRequirement,
        ) -> Result<ClaimResult, Self::Error> {
            self.calls += 1;
            Ok(self.result)
        }
        fn release(&mut self, _claim: &ActiveClaim) -> Result<(), Self::Error> {
            self.releases += 1;
            Ok(())
        }
    }

    fn requirement() -> CapabilityRequirement {
        CapabilityRequirement {
            criteria: MatchCriteria {
                capability: CapabilityQuery::Composite(CapabilityFilter {
                    tags_all: vec!["gpu:h100".into()],
                    ..Default::default()
                }),
                numeric: NumericFilter {
                    min_units: 8,
                    ..Default::default()
                },
                selection: SelectionPolicy::LeastLoaded,
                prefer_capability: None,
            },
            reserve_ttl_us: 60_000_000,
        }
    }

    async fn submitted_task(wf: &WorkflowAdapter, id: TaskId) {
        let seq = wf.submit(id).unwrap();
        wf.wait_for_seq(seq).await.unwrap();
    }

    #[tokio::test]
    async fn forced_reject_leaves_the_step_waiting_never_running() {
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00D1).await.unwrap();
        submitted_task(&wf, 1).await;

        let mut pipeline = ForcedPipeline {
            result: ClaimResult::Rejected,
            calls: 0,
            releases: 0,
        };
        let gate = acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap();
        let seq = wf.wait(1).unwrap(); // flush + read
        wf.wait_for_seq(seq).await.unwrap();

        assert!(matches!(gate, Acquired::Waiting));
        drop(gate);
        assert_eq!(
            pipeline.calls, 1,
            "the requirement is handed to the pipeline"
        );
        // The step is parked Waiting and never reached Running.
        assert_eq!(wf.get(1).unwrap().status, TaskStatus::Waiting);
    }

    #[tokio::test]
    async fn forced_active_runs_the_step() {
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00D2).await.unwrap();
        submitted_task(&wf, 1).await;

        let mut pipeline = ForcedPipeline {
            result: ClaimResult::Active(ActiveClaim::new(0xA0, 1)),
            calls: 0,
            releases: 0,
        };
        {
            let gate = acquire_step(&wf, &mut pipeline, 1, &requirement())
                .await
                .unwrap();

            assert_eq!(wf.get(1).unwrap().status, TaskStatus::Running);

            // Abnormal exit: the worker fails the step and releases the
            // claim through the guard (corrections cross-cutting rule).
            let Acquired::Running(guard) = gate else {
                panic!("expected the forced claim to run");
            };
            assert_eq!(guard.claim(), ActiveClaim::new(0xA0, 1));
            guard.release().unwrap();
            wf.fail(1).unwrap();
        }
        assert_eq!(
            pipeline.releases, 1,
            "the held claim is released on abnormal exit"
        );
    }

    /// A pipeline that commits `Active` on 0xA0 and, while doing so, runs
    /// `effect` against the workflow: the interleaving a real claim (a
    /// quorum round trip) leaves room for.
    struct InterleavedPipeline<'a> {
        wf: &'a WorkflowAdapter,
        effect: fn(&WorkflowAdapter),
        calls: u32,
        releases: u32,
    }
    impl ClaimPipeline for InterleavedPipeline<'_> {
        type Error = std::convert::Infallible;
        async fn claim(
            &mut self,
            _req: &CapabilityRequirement,
        ) -> Result<ClaimResult, Self::Error> {
            self.calls += 1;
            (self.effect)(self.wf);
            Ok(ClaimResult::Active(ActiveClaim::new(0xA0, 1)))
        }
        fn release(&mut self, _claim: &ActiveClaim) -> Result<(), Self::Error> {
            self.releases += 1;
            Ok(())
        }
    }

    /// BUG_AUDIT_2026_11_14 GANG-04: a `start` append that fails after
    /// the claim committed releases the claim before the error returns.
    /// Before the fix the error carried no claim and the island stayed
    /// held until its TTL.
    #[tokio::test]
    async fn a_failed_start_releases_the_claim() {
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00F1).await.unwrap();
        submitted_task(&wf, 1).await;
        let mut pipeline = InterleavedPipeline {
            wf: &wf,
            effect: |wf| wf.close_for_test().unwrap(),
            calls: 0,
            releases: 0,
        };

        let result = acquire_step(&wf, &mut pipeline, 1, &requirement()).await;

        assert!(
            matches!(result, Err(StepError::Workflow(_))),
            "the start append failed: {result:?}"
        );
        drop(result);
        assert_eq!(pipeline.calls, 1);
        assert_eq!(
            pipeline.releases, 1,
            "the claim taken for the failed start was released"
        );
    }

    /// BUG_AUDIT_2026_11_14 GANG-05: a task deleted while its claim was
    /// being taken is not started, and the claim goes back. Before the
    /// fix the `start` append succeeded, the fold ignored it for the
    /// unknown task, and the step was authorized anyway.
    #[tokio::test]
    async fn a_task_deleted_during_the_claim_is_not_started() {
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00F2).await.unwrap();
        submitted_task(&wf, 1).await;
        let mut pipeline = InterleavedPipeline {
            wf: &wf,
            effect: |wf| {
                wf.delete(1).unwrap();
            },
            calls: 0,
            releases: 0,
        };

        let acquired = acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap();

        assert!(
            matches!(acquired, Acquired::NotStartable),
            "a deleted task must not be authorized: {acquired:?}"
        );
        drop(acquired);
        assert_eq!(pipeline.releases, 1, "its claim was released");
        assert!(wf.get(1).is_none());
    }

    /// A `start` the workflow fold never confirms is parked behind it
    /// before the claim goes back. The `start` stays queued in the chain,
    /// and before the fix releasing the claim left it to apply later and
    /// make the task `Running` with no claim. Now a `wait` follows it, so
    /// the task ends parked whenever the fold catches up.
    ///
    /// The fold is stalled by holding its state lock from another thread
    /// past [`START_CONFIRM_TIMEOUT`] (so this test takes that long),
    /// then let go, and the task's settled state is read once the fold
    /// has applied everything.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unconfirmed_start_is_parked_before_its_claim_is_released() {
        /// Grants the claim after stalling the fold: a thread takes the
        /// workflow state's write lock (after `acquire_step`'s pre-check
        /// has read it) and keeps it until told to resume.
        struct StallingPipeline {
            state: std::sync::Arc<parking_lot::RwLock<super::super::state::WorkflowState>>,
            staller: Option<(std::thread::JoinHandle<()>, std::sync::mpsc::Sender<()>)>,
            releases: u32,
        }
        impl ClaimPipeline for StallingPipeline {
            type Error = std::convert::Infallible;
            async fn claim(
                &mut self,
                _req: &CapabilityRequirement,
            ) -> Result<ClaimResult, Self::Error> {
                let (locked_tx, locked_rx) = std::sync::mpsc::channel();
                let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
                let state = self.state.clone();
                let handle = std::thread::spawn(move || {
                    let _held = state.write();
                    locked_tx.send(()).unwrap();
                    let _ = resume_rx.recv();
                });
                locked_rx.recv().unwrap();
                self.staller = Some((handle, resume_tx));
                Ok(ClaimResult::Active(ActiveClaim::new(0xA0, 1)))
            }
            fn release(&mut self, _claim: &ActiveClaim) -> Result<(), Self::Error> {
                self.releases += 1;
                Ok(())
            }
        }

        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00F4).await.unwrap();
        submitted_task(&wf, 1).await;
        let mut pipeline = StallingPipeline {
            state: wf.state(),
            staller: None,
            releases: 0,
        };

        let outcome = acquire_step(&wf, &mut pipeline, 1, &requirement()).await;
        let seq = match &outcome {
            Err(StepError::StartUnconfirmed { seq, park: None }) => *seq,
            other => panic!("the fold was stalled past the timeout: {other:?}"),
        };
        drop(outcome);
        assert_eq!(pipeline.releases, 1, "the claim was released");

        // Let the fold catch up: the queued start applies, and so does
        // the `wait` appended right behind it.
        let (staller, resume) = pipeline.staller.take().unwrap();
        resume.send(()).unwrap();
        staller.join().unwrap();
        wf.wait_for_seq(seq + 1).await.unwrap();
        assert_eq!(
            wf.get(1).unwrap().status,
            TaskStatus::Waiting,
            "the late start must not leave the task Running without its claim"
        );
    }

    /// An unknown task is not startable, and no claim is taken for it.
    #[tokio::test]
    async fn an_unknown_task_takes_no_claim() {
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00F3).await.unwrap();
        let mut pipeline = InterleavedPipeline {
            wf: &wf,
            effect: |_| {},
            calls: 0,
            releases: 0,
        };

        let acquired = acquire_step(&wf, &mut pipeline, 9, &requirement())
            .await
            .unwrap();

        assert!(matches!(acquired, Acquired::NotStartable));
        drop(acquired);
        assert_eq!(pipeline.calls, 0, "no claim for a task that is not there");
    }

    #[test]
    fn step_kind_reexecute_is_advisory_and_blocks_completed_side_effects() {
        // Pure / Idempotent: always safe to re-run.
        assert!(StepKind::Pure.may_reexecute(true));
        assert!(StepKind::Idempotent.may_reexecute(true));
        // SideEffecting: safe before completion, unsafe after (needs a
        // compensating step instead of a silent re-run).
        assert!(StepKind::SideEffecting.may_reexecute(false));
        assert!(!StepKind::SideEffecting.may_reexecute(true));
        assert_eq!(StepKind::default(), StepKind::Pure);
    }

    // --- production pipeline over real Thunderdome folds ---

    /// A pipeline over a fresh in-process cohort of `set`'s replicas,
    /// starting at generation 1.
    fn in_process<'a>(
        ctx: GangClaimContext<'a>,
        set: ReplicaSet,
        reachable: Vec<NodeId>,
        job: JobId,
    ) -> GangClaimPipeline<'a> {
        in_process_at(ctx, set, reachable, job, 1)
    }

    /// [`in_process`] starting at `start_generation`.
    fn in_process_at<'a>(
        ctx: GangClaimContext<'a>,
        set: ReplicaSet,
        reachable: Vec<NodeId>,
        job: JobId,
        start_generation: u64,
    ) -> GangClaimPipeline<'a> {
        let cohort: SharedCohort =
            std::sync::Arc::new(parking_lot::Mutex::new(ReplicaCohort::new(set.members())));
        GangClaimPipeline::with_quorum(
            ctx,
            set,
            Reachability::new(reachable),
            cohort,
            job,
            start_generation,
        )
    }

    /// Successive starting generations are a block apart, even when the
    /// wall clock has not moved between them.
    #[test]
    fn fresh_start_generations_are_a_block_apart() {
        let first = fresh_start_generation();
        let second = fresh_start_generation();
        assert!(
            second >= first + crate::adapter::net::behavior::gang::claim::GENERATION_BLOCK,
            "{first} then {second}"
        );
    }

    /// A pipeline built after another on the same node never reuses its
    /// acquisition number, so a delayed `Withdraw` of the earlier claim
    /// cannot clear the later one at the replicas. Before the fix every
    /// pipeline built with `new` started at generation 1, so the two
    /// claims could carry the same `(holder, acquisition)` and the stale
    /// withdraw dropped the live lease.
    #[tokio::test]
    async fn a_later_pipeline_never_reuses_an_acquisition() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);
        let cohort: SharedCohort =
            std::sync::Arc::new(parking_lot::Mutex::new(ReplicaCohort::new(&[1, 2, 3])));
        let leader = EntityKeypair::generate();
        let ln = leader.entity_id().node_id();
        let pipeline = || {
            GangClaimPipeline::new(
                GangClaimContext {
                    capability: &caps,
                    topology: &topo,
                    reservations: &res,
                    keypair: &leader,
                    node_id: ln,
                },
                ReplicaSet::new([1, 2, 3]),
                Reachability::new(vec![1, 2, 3]),
                cohort.clone(),
                42,
            )
        };
        async fn claim(p: &mut GangClaimPipeline<'_>) -> ActiveClaim {
            match p.claim(&requirement()).await.unwrap() {
                ClaimResult::Active(c) => c,
                ClaimResult::Rejected => panic!("three replicas commit the claim"),
            }
        }

        let mut earlier = pipeline();
        let first = claim(&mut earlier).await;
        earlier.release(&first).unwrap();
        drop(earlier);
        let mut later = pipeline();
        let second = claim(&mut later).await;
        assert!(
            second.acquisition() > first.acquisition(),
            "acquisitions {} then {}",
            first.acquisition(),
            second.acquisition()
        );

        // A Withdraw of the earlier claim, delayed until now.
        let stale = Ballot {
            island: 0xA0,
            epoch: first.acquisition(),
            holder: ln,
            acquisition: first.acquisition(),
        };
        cohort.lock().withdraw(&[1, 2, 3], &stale);
        for replica in [1, 2, 3] {
            assert_eq!(
                cohort.lock().held(replica, 0xA0),
                Some((ln, second.acquisition())),
                "the later claim's lease survives the stale withdraw"
            );
        }
    }

    fn new_fold<K: FoldKind>() -> Fold<K> {
        Fold::with_sweep_interval(Duration::ZERO)
    }

    fn announce_capability(fold: &Fold<CapabilityFold>, kp: &EntityKeypair, node: u64) {
        let m = CapabilityMembership {
            class_hash: 0x67_70_75,
            tags: vec!["gpu:h100".into()],
            hardware: None,
            state: NodeState::Idle,
            region: None,
            price_quote: None,
            reflex_addr: None,
            noise_pubkey: None,
            rtc_bootstrap: None,
            rtc_addr: None,
            rtc_stun_addr: None,
            allowed_nodes: Vec::new(),
            allowed_subnets: Vec::new(),
            allowed_groups: Vec::new(),
            metadata: BTreeMap::new(),
            owner: None,
            incomplete: false,
        };
        fold.apply(
            SignedAnnouncement::sign(
                kp,
                CapabilityFold::KIND_ID,
                m.class_hash,
                node,
                1,
                EnvelopeMeta::default(),
                m,
            )
            .unwrap(),
        )
        .unwrap();
    }

    fn announce_island(fold: &Fold<IslandTopologyFold>, kp: &EntityKeypair, node: u64, id: u64) {
        let record = IslandRecord {
            id,
            units: UnitSet::new((0..8).collect()),
            host: node,
            capabilities: vec!["model:a1".into()],
            load: 0.2,
            p50_latency_us: 1_000,
        };
        fold.apply(
            SignedAnnouncement::sign(
                kp,
                IslandTopologyFold::KIND_ID,
                0,
                node,
                1,
                EnvelopeMeta::default(),
                record,
            )
            .unwrap(),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn gang_pipeline_claims_active_and_runs_when_capacity_exists() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);

        let leader = EntityKeypair::generate();
        let ln = leader.entity_id().node_id();
        let mut pipeline = in_process(
            GangClaimContext {
                capability: &caps,
                topology: &topo,
                reservations: &res,
                keypair: &leader,
                node_id: ln,
            },
            ReplicaSet::new([1, 2, 3]),
            vec![1, 2, 3], // healthy: full majority reachable
            42,
        );

        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00D3).await.unwrap();
        submitted_task(&wf, 1).await;

        let gate = acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap();

        match &gate {
            Acquired::Running(guard) => assert_eq!(guard.claim().island(), 0xA0),
            _ => panic!("expected the claim to commit Active"),
        }
        assert_eq!(wf.get(1).unwrap().status, TaskStatus::Running);
        // The island is held in Active by the leader — through
        // Thunderdome, the only path that touched the reservation fold.
        assert!(matches!(
            res.query(ReservationQuery::State(0xA0))[0].1,
            ReservationState::Activated { holder, .. } if holder == ln
        ));
    }

    /// Cross-cutting rule, end-to-end over real Thunderdome folds: a
    /// step acquires an island in `Active`, then on an abnormal exit
    /// releasing the guard returns it to `Free` — the held GPU goes back to
    /// the pool (no stranded hardware).
    #[tokio::test]
    async fn gang_pipeline_release_returns_the_island_to_free() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);

        let leader = EntityKeypair::generate();
        let ln = leader.entity_id().node_id();
        let mut pipeline = in_process(
            GangClaimContext {
                capability: &caps,
                topology: &topo,
                reservations: &res,
                keypair: &leader,
                node_id: ln,
            },
            ReplicaSet::new([1, 2, 3]),
            vec![1, 2, 3],
            42,
        );

        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00D6).await.unwrap();
        submitted_task(&wf, 1).await;

        let gate = acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap();
        let guard = match gate {
            Acquired::Running(g) => g,
            _ => panic!("expected the claim to commit Active"),
        };
        // Held in Active.
        assert!(matches!(
            res.query(ReservationQuery::State(0xA0))[0].1,
            ReservationState::Activated { .. }
        ));

        // Abnormal exit → release through the guard → island Free.
        guard.release().unwrap();
        assert!(
            res.query(ReservationQuery::State(0xA0))[0].1.is_free(),
            "released island returns to the pool",
        );
    }

    #[tokio::test]
    async fn gang_pipeline_rejects_and_waits_with_no_capacity_leaving_nothing_reserved() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        // Capability announced but NO island → match is empty.
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);

        let leader = EntityKeypair::generate();
        let ln = leader.entity_id().node_id();
        let mut pipeline = in_process(
            GangClaimContext {
                capability: &caps,
                topology: &topo,
                reservations: &res,
                keypair: &leader,
                node_id: ln,
            },
            ReplicaSet::new([1, 2, 3]),
            vec![1, 2, 3],
            42,
        );

        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00D4).await.unwrap();
        submitted_task(&wf, 1).await;

        let gate = acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap();
        let seq = wf.wait(1).unwrap();
        wf.wait_for_seq(seq).await.unwrap();

        assert!(matches!(gate, Acquired::Waiting));
        assert_eq!(wf.get(1).unwrap().status, TaskStatus::Waiting);
        // A rejected step leaves NOTHING reserved — no leaked hold.
        assert!(res.query(ReservationQuery::State(0xA0)).is_empty());
    }

    /// Minority partition: the leader reaches only 1 of 3 replicas, so
    /// the `Active` commit is quorum-starved → `Rejected`/`Waiting`,
    /// and the step never starts compute (the Thunderdome guarantee,
    /// surfaced at the lifecycle seam).
    #[tokio::test]
    async fn gang_pipeline_minority_partition_cannot_run_the_step() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);

        let leader = EntityKeypair::generate();
        let ln = leader.entity_id().node_id();
        let mut pipeline = in_process(
            GangClaimContext {
                capability: &caps,
                topology: &topo,
                reservations: &res,
                keypair: &leader,
                node_id: ln,
            },
            ReplicaSet::new([1, 2, 3, 4, 5]),
            vec![1, 2], // minority side of a 3|2 split
            42,
        );

        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00D5).await.unwrap();
        submitted_task(&wf, 1).await;

        let gate = acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap();
        assert!(
            matches!(gate, Acquired::Waiting),
            "minority side can't reach Active → step waits"
        );
        // Never Active — no compute starts (the Thunderdome guarantee).
        // And the orphaned reserve is released immediately rather than
        // left Reserved to TTL-expire, so other claimants aren't blocked
        // on this island while the step is parked Waiting (review #14).
        let state = res.query(ReservationQuery::State(0xA0));
        assert!(
            state.is_empty() || state[0].1.is_free(),
            "minority reserve released (Free), never left Reserved or leaked Active: {state:?}",
        );
    }

    /// GANG-01 review follow-up: the gang pipeline's `renew` keeps a held
    /// island, and reports a released one as lost.
    #[tokio::test]
    async fn gang_pipeline_renew_keeps_a_held_claim_and_loses_a_released_one() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);

        let leader = EntityKeypair::generate();
        let ln = leader.entity_id().node_id();
        let mut pipeline = in_process(
            GangClaimContext {
                capability: &caps,
                topology: &topo,
                reservations: &res,
                keypair: &leader,
                node_id: ln,
            },
            ReplicaSet::new([1, 2, 3]),
            vec![1, 2, 3],
            42,
        );
        let claim = match pipeline.claim(&requirement()).await.unwrap() {
            ClaimResult::Active(c) => c,
            ClaimResult::Rejected => panic!("expected the claim to commit Active"),
        };
        assert!(pipeline.renew(&claim).await.unwrap(), "a held claim renews");
        pipeline.release(&claim).unwrap();
        assert!(
            !pipeline.renew(&claim).await.unwrap(),
            "a released claim cannot be renewed"
        );
    }

    // --- GANG-01: the claim guard owns the running claim ---

    /// Renewal double: answers each `renew` from `script` in turn (then
    /// `Ok(true)` forever) and counts renewals and releases.
    struct RenewScript {
        script: std::collections::VecDeque<Result<bool, &'static str>>,
        renewals: u32,
        releases: u32,
    }
    impl RenewScript {
        fn new(script: impl IntoIterator<Item = Result<bool, &'static str>>) -> Self {
            Self {
                script: script.into_iter().collect(),
                renewals: 0,
                releases: 0,
            }
        }
    }
    impl ClaimPipeline for RenewScript {
        type Error = &'static str;
        async fn claim(
            &mut self,
            _req: &CapabilityRequirement,
        ) -> Result<ClaimResult, Self::Error> {
            unreachable!("the step already holds its claim")
        }
        fn release(&mut self, _claim: &ActiveClaim) -> Result<(), Self::Error> {
            self.releases += 1;
            Ok(())
        }
        async fn renew(&mut self, _claim: &ActiveClaim) -> Result<bool, Self::Error> {
            self.renewals += 1;
            self.script.pop_front().unwrap_or(Ok(true))
        }
    }

    /// A step that never finishes: counts its progress once a second and
    /// records when it is dropped.
    async fn endless_step(progress: &std::sync::atomic::AtomicU32, dropped: &DropFlag) {
        let _guard = dropped.guard();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            progress.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct DropFlag(std::sync::atomic::AtomicBool);
    struct DropGuard<'a>(&'a DropFlag);
    impl DropFlag {
        fn guard(&self) -> DropGuard<'_> {
            DropGuard(self)
        }
        fn is_set(&self) -> bool {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
    }
    impl Drop for DropGuard<'_> {
        fn drop(&mut self) {
            (self.0).0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A pipeline over real Thunderdome folds, for `leader`, holding
    /// nothing yet.
    fn gang_pipeline<'a>(
        caps: &'a Fold<CapabilityFold>,
        topo: &'a Fold<IslandTopologyFold>,
        res: &'a Fold<ReservationFold>,
        leader: &'a EntityKeypair,
    ) -> GangClaimPipeline<'a> {
        in_process(
            GangClaimContext {
                capability: caps,
                topology: topo,
                reservations: res,
                keypair: leader,
                node_id: leader.entity_id().node_id(),
            },
            ReplicaSet::new([1, 2, 3]),
            vec![1, 2, 3],
            42,
        )
    }

    /// GANG-01: a step that runs past the reservation TTL is renewed
    /// every interval for as long as it runs. Before the fix nothing in
    /// the shipped code renewed a running claim, so its exclusion lapsed
    /// 30 s in while the step went on.
    #[tokio::test(start_paused = true)]
    async fn a_claimed_step_is_renewed_until_it_finishes() {
        let mut pipeline = RenewScript::new([]);
        let mut guard = ClaimGuard::new(&mut pipeline, ActiveClaim::new(0xA0, 1));
        let started = tokio::time::Instant::now();
        let outcome = guard
            .run(async {
                tokio::time::sleep(Duration::from_secs(35)).await;
                7
            })
            .await
            .unwrap();

        assert_eq!(outcome, ClaimedStep::Completed(7));
        assert!(guard.is_held(), "a completed step keeps its claim");
        assert_eq!(started.elapsed(), Duration::from_secs(35));
        guard.release().unwrap();
        assert_eq!(
            pipeline.renewals,
            (35 / ACTIVE_RENEW_INTERVAL.as_secs()) as u32,
            "one renewal per elapsed interval, none at the start"
        );
        assert_eq!(pipeline.releases, 1);
    }

    /// GANG-01: when a renewal finds the claim gone, the step stops at
    /// that renewal and makes no further progress. The guard then
    /// releases nothing, because a successor may hold the island.
    #[tokio::test(start_paused = true)]
    async fn a_lost_claim_stops_the_step_at_once() {
        let mut pipeline = RenewScript::new([Ok(true), Ok(false)]);
        let progress = std::sync::atomic::AtomicU32::new(0);
        let dropped = DropFlag::default();
        let started = tokio::time::Instant::now();

        let mut guard = ClaimGuard::new(&mut pipeline, ActiveClaim::new(0xA0, 1));
        let outcome = guard.run(endless_step(&progress, &dropped)).await.unwrap();

        assert_eq!(outcome, ClaimedStep::Lost);
        assert!(!guard.is_held());
        assert_eq!(started.elapsed(), Duration::from_secs(20));
        assert!(
            dropped.is_set(),
            "the step is dropped when the claim is lost"
        );
        let at_loss = progress.load(std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(
            progress.load(std::sync::atomic::Ordering::SeqCst),
            at_loss,
            "the step runs no further once its claim is lost"
        );
        assert_eq!(
            guard.run(async { 1 }).await.unwrap(),
            ClaimedStep::Lost,
            "a guard that lost its claim runs nothing"
        );
        drop(guard);
        assert_eq!(pipeline.renewals, 2);
        assert_eq!(
            pipeline.releases, 0,
            "dropping a guard whose claim was lost signs no release"
        );
    }

    /// GANG-01: a renewal that errors cannot confirm the claim, so the
    /// step stops and the error is returned.
    #[tokio::test(start_paused = true)]
    async fn a_renewal_error_stops_the_step() {
        let mut pipeline = RenewScript::new([Err("sign failed")]);
        let progress = std::sync::atomic::AtomicU32::new(0);
        let dropped = DropFlag::default();

        let mut guard = ClaimGuard::new(&mut pipeline, ActiveClaim::new(0xA0, 1));
        let err = guard
            .run(endless_step(&progress, &dropped))
            .await
            .unwrap_err();

        assert_eq!(err, "sign failed");
        assert!(dropped.is_set(), "the step is dropped on a renewal error");
    }

    /// GANG-01 over the real gang pipeline and reservation fold: the
    /// renewal sees a claim released under the running step and stops
    /// the step at the next interval.
    #[tokio::test(start_paused = true)]
    async fn gang_pipeline_stops_a_step_whose_island_was_released() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);

        let leader = EntityKeypair::generate();
        let ln = leader.entity_id().node_id();
        let mut pipeline = gang_pipeline(&caps, &topo, &res, &leader);
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00E2).await.unwrap();
        submitted_task(&wf, 1).await;
        let mut guard = match acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap()
        {
            Acquired::Running(g) => g,
            _ => panic!("expected the claim to commit Active"),
        };
        let island = guard.claim().island();
        let acquisition = guard.claim().acquisition();

        let started = tokio::time::Instant::now();
        let dropped = DropFlag::default();
        let outcome = guard
            .run(async {
                let _guard = dropped.guard();
                // Renewed once while still held (t = 10 s).
                tokio::time::sleep(Duration::from_secs(15)).await;
                // The island leaves this holder (as a lapse would).
                crate::adapter::net::behavior::gang::release_acquisition(
                    &res,
                    &leader,
                    ln,
                    1_000,
                    island,
                    acquisition,
                )
                .unwrap();
                std::future::pending::<()>().await
            })
            .await
            .unwrap();

        assert_eq!(outcome, ClaimedStep::Lost);
        assert_eq!(started.elapsed(), Duration::from_secs(20));
        assert!(dropped.is_set());
    }

    /// Whether `island` is free (or was never claimed) in `res`.
    fn is_free(res: &Fold<ReservationFold>, island: IslandId) -> bool {
        let state = res.query(ReservationQuery::State(island));
        state.is_empty() || state[0].1.is_free()
    }

    /// The guard plan's slice G1: dropping a held guard frees its island
    /// at once. Before the guard, an `ActiveClaim` that went out of scope
    /// released nothing, and the island stayed held until its
    /// reservation TTL.
    #[tokio::test]
    async fn dropping_a_held_guard_frees_the_island_at_once() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);
        let leader = EntityKeypair::generate();
        let mut pipeline = gang_pipeline(&caps, &topo, &res, &leader);
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00E3).await.unwrap();
        submitted_task(&wf, 1).await;

        let guard = match acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap()
        {
            Acquired::Running(g) => g,
            _ => panic!("expected the claim to commit Active"),
        };
        assert!(!is_free(&res, 0xA0), "held while the guard lives");
        drop(guard);
        assert!(is_free(&res, 0xA0), "the dropped guard released the island");
    }

    /// The guard plan's slice G1: cancelling a running step (here, a
    /// deadline dropping the future that owns the guard, as an aborted
    /// worker task would) frees the island at once.
    #[tokio::test(start_paused = true)]
    async fn cancelling_a_running_step_frees_the_island() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);
        let leader = EntityKeypair::generate();
        let mut pipeline = gang_pipeline(&caps, &topo, &res, &leader);
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x0F10_00E4).await.unwrap();
        submitted_task(&wf, 1).await;
        let guard = match acquire_step(&wf, &mut pipeline, 1, &requirement())
            .await
            .unwrap()
        {
            Acquired::Running(g) => g,
            _ => panic!("expected the claim to commit Active"),
        };

        let progress = std::sync::atomic::AtomicU32::new(0);
        let dropped = DropFlag::default();
        let worker = async move {
            let mut guard = guard;
            guard.run(endless_step(&progress, &dropped)).await
        };
        let timed_out = tokio::time::timeout(Duration::from_secs(25), worker).await;

        assert!(timed_out.is_err(), "the step never finishes on its own");
        assert!(
            is_free(&res, 0xA0),
            "the cancelled worker's guard released the island"
        );
    }

    /// BUG_AUDIT_2026_11_14 GANG-06 over the real gang pipeline: acquire
    /// A, release A, acquire B on the same island, then run a delayed or
    /// duplicate release of a copy of A, through the same pipeline and
    /// through a second one on the same node. B stays held. Before the
    /// fix the release named only the island, so it freed B while B's
    /// step ran.
    #[tokio::test]
    async fn a_release_left_over_from_an_earlier_acquisition_cannot_free_a_later_one() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);
        let leader = EntityKeypair::generate();
        let mut pipeline = gang_pipeline(&caps, &topo, &res, &leader);
        async fn claim(p: &mut GangClaimPipeline<'_>) -> ActiveClaim {
            match p.claim(&requirement()).await.unwrap() {
                ClaimResult::Active(c) => c,
                ClaimResult::Rejected => panic!("expected the claim to commit Active"),
            }
        }

        let a = claim(&mut pipeline).await;
        pipeline.release(&a).unwrap();
        assert!(is_free(&res, 0xA0));
        let b = claim(&mut pipeline).await;
        assert_eq!(a.island(), b.island());
        assert_ne!(a.acquisition(), b.acquisition());

        pipeline.release(&a).unwrap();
        assert!(!is_free(&res, 0xA0), "a stale release of A must not free B");

        let mut second = in_process_at(
            GangClaimContext {
                capability: &caps,
                topology: &topo,
                reservations: &res,
                keypair: &leader,
                node_id: leader.entity_id().node_id(),
            },
            ReplicaSet::new([1, 2, 3]),
            vec![1, 2, 3],
            42,
            1_000,
        );
        second.release(&a).unwrap();
        assert!(
            !is_free(&res, 0xA0),
            "nor through a second pipeline on the same node"
        );

        pipeline.release(&b).unwrap();
        assert!(is_free(&res, 0xA0), "B's own release frees it");
    }

    /// GANG-07's recovery path over the real gang pipeline: replicas that
    /// witnessed a later term refuse the holder's ordinary epoch and
    /// report that term; the pipeline, holding the reserve, retries once
    /// above it and commits. Before, the per-pipeline epoch counter was
    /// simply below every fence, and the claim was refused for good.
    #[tokio::test]
    async fn a_holder_refused_for_a_stale_term_recovers_above_the_reported_one() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let res = new_fold::<ReservationFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);
        let leader = EntityKeypair::generate();
        let cohort: SharedCohort =
            std::sync::Arc::new(parking_lot::Mutex::new(ReplicaCohort::new(&[1, 2, 3])));
        for replica in [1, 2, 3] {
            cohort.lock().witness(replica, 0xA0, 50);
        }
        let mut pipeline = pipeline_on(&caps, &topo, &res, &leader, &cohort);

        let claim = match pipeline.claim(&requirement()).await.unwrap() {
            ClaimResult::Active(c) => c,
            ClaimResult::Rejected => panic!("the holder must recover above the reported term"),
        };
        assert!(claim.acquisition() > 50, "{claim:?}");
        assert!(!is_free(&res, 0xA0));
    }

    // --- G6: renewal through the quorum is the execution fence ---

    /// A pipeline for `leader` over its own view `res` of the reservation
    /// fold, proposing to the shared `cohort`.
    fn pipeline_on<'a>(
        caps: &'a Fold<CapabilityFold>,
        topo: &'a Fold<IslandTopologyFold>,
        res: &'a Fold<ReservationFold>,
        leader: &'a EntityKeypair,
        cohort: &SharedCohort,
    ) -> GangClaimPipeline<'a> {
        GangClaimPipeline::with_quorum(
            GangClaimContext {
                capability: caps,
                topology: topo,
                reservations: res,
                keypair: leader,
                node_id: leader.entity_id().node_id(),
            },
            ReplicaSet::new([1, 2, 3]),
            Reachability::new(vec![1, 2, 3]),
            cohort.clone(),
            42,
            1,
        )
    }

    /// Three replicas, and two nodes that see one free island each in its
    /// own view of the reservations: only the replicas arbitrate.
    struct Rivals {
        caps: Fold<CapabilityFold>,
        topo: Fold<IslandTopologyFold>,
        views: [Fold<ReservationFold>; 2],
        keys: [EntityKeypair; 2],
        cohort: SharedCohort,
    }

    impl Rivals {
        fn new() -> Self {
            let (caps, topo) = (
                new_fold::<CapabilityFold>(),
                new_fold::<IslandTopologyFold>(),
            );
            let gpu = EntityKeypair::generate();
            let gn = gpu.entity_id().node_id();
            announce_capability(&caps, &gpu, gn);
            announce_island(&topo, &gpu, gn, 0xA0);
            Self {
                caps,
                topo,
                views: [new_fold(), new_fold()],
                keys: [EntityKeypair::generate(), EntityKeypair::generate()],
                cohort: std::sync::Arc::new(parking_lot::Mutex::new(ReplicaCohort::new(&[
                    1, 2, 3,
                ]))),
            }
        }

        fn pipeline(&self, who: usize) -> GangClaimPipeline<'_> {
            let mut pipeline = pipeline_on(
                &self.caps,
                &self.topo,
                &self.views[who],
                &self.keys[who],
                &self.cohort,
            );
            pipeline.claimant = Claimant::with_generation(
                &self.views[who],
                &self.keys[who],
                pipeline.ctx.node_id,
                fresh_start_generation(),
            );
            pipeline
        }

        fn held(&self, replica: NodeId) -> bool {
            self.cohort.lock().held(replica, 0xA0).is_some()
        }
    }

    async fn try_claim(pipeline: &mut GangClaimPipeline<'_>) -> Option<ActiveClaim> {
        match pipeline.claim(&requirement()).await.unwrap() {
            ClaimResult::Active(claim) => Some(claim),
            ClaimResult::Rejected => None,
        }
    }

    /// The guard plan's slice G6: an owner that loses its majority stops
    /// before the replicas accept a successor, so the two never run at
    /// once. Nobody is told that the island is free while the step runs, and
    /// everybody is once it has stopped.
    #[tokio::test(start_paused = true)]
    async fn an_owner_cut_off_from_its_majority_stops_before_a_successor_starts() {
        use crate::adapter::net::behavior::gang::{ACTIVE_LEASE, EXCLUSIVE_HOLD};
        let rivals = Rivals::new();
        let mut owner = rivals.pipeline(0);
        let mut successor = rivals.pipeline(1);
        let reach = owner.reachability();

        let t0 = Instant::now();
        let claim = try_claim(&mut owner)
            .await
            .expect("the owner commits first");
        let dropped = DropFlag::default();
        let mut guard = ClaimGuard::new(&mut owner, claim);
        let outcome = guard
            .run(async {
                let _guard = dropped.guard();
                tokio::time::sleep(Duration::from_secs(5)).await;
                reach.set(vec![1]);
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    assert!([1, 2, 3].map(|replica| rivals.held(replica)) == [true; 3]);
                    assert!(try_claim(&mut successor).await.is_none());
                }
            })
            .await
            .unwrap();
        assert_eq!(outcome, ClaimedStep::Lost);
        assert!(dropped.is_set() && !guard.is_held());
        assert_eq!(t0.elapsed(), EXCLUSIVE_HOLD);
        assert!(EXCLUSIVE_HOLD + Duration::from_secs(10) <= ACTIVE_LEASE);
        assert!(!rivals.held(1), "it voted again, and is told of the loss");
        drop(guard);
        assert!(try_claim(&mut successor).await.is_some());
    }

    /// Votes are single datagrams. Rounds without a majority do not end the
    /// claim while the last one that had it still counts.
    #[tokio::test(start_paused = true)]
    async fn lost_votes_do_not_stop_a_step() {
        let rivals = Rivals::new();
        let mut owner = rivals.pipeline(0);
        let reach = owner.reachability();
        let claim = try_claim(&mut owner).await.unwrap();
        let mut guard = ClaimGuard::new(&mut owner, claim);
        let outcome = guard
            .run(async {
                for (secs, reachable) in [
                    (9, vec![1]),
                    (9, vec![1, 2, 3]),
                    (9, vec![]),
                    (9, vec![2, 3]),
                    (30, vec![1, 2, 3]),
                ] {
                    tokio::time::sleep(Duration::from_secs(secs)).await;
                    assert!([1, 2, 3].map(|replica| rivals.held(replica)) == [true; 3]);
                    reach.set(reachable);
                }
            })
            .await
            .unwrap();
        assert_eq!(outcome, ClaimedStep::Completed(()));
        assert!(guard.is_held());
        guard.release().unwrap();
        assert!(!rivals.held(1));
    }

    /// A replica restarts and hears a rival first. The claim takes it back
    /// in, and then survives the loss of another replica. The rival never
    /// wins.
    #[tokio::test(start_paused = true)]
    async fn a_restarted_replica_is_taken_back_in() {
        let rivals = Rivals::new();
        let mut owner = rivals.pipeline(0);
        let mut rival = rivals.pipeline(1);
        let (reach, rival_reach) = (owner.reachability(), rival.reachability());
        let claim = try_claim(&mut owner).await.unwrap();
        let mut guard = ClaimGuard::new(&mut owner, claim);
        let outcome = guard
            .run(async {
                rivals.cohort.lock().restart(3);
                for second in 0..60 {
                    if second == 15 {
                        reach.set(vec![1, 3]);
                        rival_reach.set(vec![1, 3]);
                    }
                    assert!(try_claim(&mut rival).await.is_none());
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            })
            .await
            .unwrap();
        assert_eq!(outcome, ClaimedStep::Completed(()));
        assert_eq!(guard.claim(), claim, "the acquisition stays the same");
        assert!(guard.is_held());
    }

    /// A rival keeps one replica just below the highest term that replicas
    /// accept. An owner that went above it would be refused by all of them.
    #[tokio::test(start_paused = true)]
    async fn a_term_near_the_limit_does_not_stop_a_step() {
        use crate::adapter::net::behavior::gang::claim::epoch_limit;
        let rivals = Rivals::new();
        let mut owner = rivals.pipeline(0);
        let claim = try_claim(&mut owner).await.unwrap();
        let mut guard = ClaimGuard::new(&mut owner, claim);
        let outcome = guard
            .run(async {
                rivals.cohort.lock().restart(3);
                for _ in 0..60 {
                    let limit = epoch_limit(current_timestamp_micros());
                    rivals.cohort.lock().witness(3, 0xA0, limit - 1);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            })
            .await
            .unwrap();
        assert_eq!(outcome, ClaimedStep::Completed(()));
        assert!(guard.is_held() && !rivals.held(3));
    }

    /// Between two steps nobody renews. A guard whose time is over says so,
    /// and does not start the next step.
    #[tokio::test(start_paused = true)]
    async fn an_idle_guard_loses_its_claim() {
        let rivals = Rivals::new();
        let mut owner = rivals.pipeline(0);
        let claim = try_claim(&mut owner).await.unwrap();
        let mut guard = ClaimGuard::new(&mut owner, claim);
        tokio::time::sleep(Duration::from_secs(19)).await;
        assert!(guard.is_held());
        let step = async { tokio::time::sleep(Duration::from_secs(1)).await };
        assert_eq!(guard.run(step).await.unwrap(), ClaimedStep::Completed(()));
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert!(!guard.is_held());
        let step = async { panic!("the claim is lost") };
        assert_eq!(guard.run(step).await.unwrap(), ClaimedStep::<()>::Lost);
        assert!(!rivals.held(1));
    }

    /// Replicas whose votes take a while.
    struct SlowVotes(SharedCohort, Duration);
    impl QuorumTransport for SlowVotes {
        fn solicit<'a>(
            &'a self,
            replicas: &'a [NodeId],
            proposal: &'a crate::adapter::net::behavior::gang::Proposal,
            view: &'a Fold<ReservationFold>,
        ) -> crate::adapter::net::behavior::gang::VoteFuture<'a> {
            Box::pin(async move {
                tokio::time::sleep(self.1).await;
                self.0.solicit(replicas, proposal, view).await
            })
        }

        fn withdraw(&self, replicas: &[NodeId], ballot: &Ballot) {
            self.0.withdraw(replicas, ballot);
        }
    }

    /// The step goes on while a renewal is on its way, and can finish then.
    /// The hold counts from before the votes were asked for.
    #[tokio::test(start_paused = true)]
    async fn a_step_runs_on_during_a_renewal() {
        let rivals = Rivals::new();
        let mut owner = rivals.pipeline(0);
        owner.quorum =
            std::sync::Arc::new(SlowVotes(rivals.cohort.clone(), Duration::from_secs(2)));
        let t0 = Instant::now();
        let claim = try_claim(&mut owner).await.unwrap();
        let hold = owner.hold(&claim).unwrap();
        assert_eq!(hold.until, t0 + Duration::from_secs(20));
        let progress = std::sync::atomic::AtomicU32::new(0);
        let mut guard = ClaimGuard::new(&mut owner, claim);
        let step = async {
            tokio::time::sleep_until(t0 + Duration::from_secs(11)).await;
            t0.elapsed()
        };
        assert_eq!(
            guard.run(step).await.unwrap(),
            ClaimedStep::Completed(Duration::from_secs(11))
        );
        let dropped = DropFlag::default();
        let running = guard.run(endless_step(&progress, &dropped));
        assert!(tokio::time::timeout(Duration::from_secs(40), running)
            .await
            .is_err());
        assert_eq!(progress.load(std::sync::atomic::Ordering::SeqCst), 40);
    }

    /// By hand: a renewal that found no majority leaves the claim held, and
    /// withdraws nothing. When it is lost, the replicas are told by `lost`.
    #[tokio::test(start_paused = true)]
    async fn a_claim_renewed_by_hand_ends_with_its_hold() {
        let rivals = Rivals::new();
        let mut owner = rivals.pipeline(0);
        let claim = try_claim(&mut owner).await.unwrap();
        owner.reachability().set(vec![1]);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(owner.renew(&claim).await.unwrap());
        assert!(rivals.held(1), "the step still runs");
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(!owner.renew(&claim).await.unwrap());
        assert!(rivals.held(1), "it may not have stopped yet");
        owner.lost(&claim);
        assert!(!rivals.held(1));
        assert!(!owner.renew(&claim).await.unwrap());
    }

    /// The guard plan's slice G6: a released acquisition is withdrawn at
    /// the replicas, so a successor is accepted at once rather than after
    /// the lease.
    #[tokio::test(start_paused = true)]
    async fn a_release_opens_the_island_to_a_successor_at_once() {
        let caps = new_fold::<CapabilityFold>();
        let topo = new_fold::<IslandTopologyFold>();
        let gpu = EntityKeypair::generate();
        let gn = gpu.entity_id().node_id();
        announce_capability(&caps, &gpu, gn);
        announce_island(&topo, &gpu, gn, 0xA0);
        let cohort: SharedCohort =
            std::sync::Arc::new(parking_lot::Mutex::new(ReplicaCohort::new(&[1, 2, 3])));
        let (view_a, view_b) = (new_fold::<ReservationFold>(), new_fold::<ReservationFold>());
        let (a, b) = (EntityKeypair::generate(), EntityKeypair::generate());
        let mut owner = pipeline_on(&caps, &topo, &view_a, &a, &cohort);
        let mut successor = pipeline_on(&caps, &topo, &view_b, &b, &cohort);

        let claim = match owner.claim(&requirement()).await.unwrap() {
            ClaimResult::Active(c) => c,
            ClaimResult::Rejected => panic!("the owner commits first"),
        };
        ClaimGuard::new(&mut owner, claim).release().unwrap();
        assert!(
            matches!(
                successor.claim(&requirement()).await.unwrap(),
                ClaimResult::Active(_)
            ),
            "the released island is open to the next proposer at once"
        );
    }
}
