//! Gang-claim reservation step (plan §2 step 4): the single
//! `ReservationFold` CAS that grants — or refuses — an island in this
//! node's view. A single-island gang is exactly one of these (plan §3,
//! locked decision 1): the island *is* the `ResourceId`, so the
//! claim is one existing reservation CAS, atomic and deadlock-free
//! with zero new protocol.
//!
//! The lifecycle a single-island job walks is `Reserved` (claim) →
//! `Active` (run) → `Free` (release), each one a local-AP CAS on the
//! reservation fold. Here the `→ Active` edge is a plain optimistic CAS
//! like the others. It excludes other nodes only behind the quorum and the
//! fencing epoch of [`commit_active`](super::commit_active).

use crate::adapter::net::behavior::fold::{
    holder_of, reservation_ttl_secs, ApplyOutcome, EnvelopeMeta, Fold, FoldError, FoldKind,
    IslandId, JobId, NodeId, ReservationAnnouncement, ReservationFold, ReservationState,
    SignedAnnouncement, WireError,
};
use crate::adapter::net::current_timestamp_micros;
use crate::adapter::net::identity::EntityKeypair;

/// Outcome of a single-island claim attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    /// We hold the island in this node's view — the CAS installed our
    /// state (the island was `Free` / unheld / already ours). Another node
    /// that had not heard of us can have won it too, and neither is told:
    /// only a claim through the island's voters excludes that
    /// ([`ExclusiveIsland`](super::ExclusiveIsland)).
    Won,
    /// Someone else holds it — the CAS was rejected. The caller
    /// re-runs the match pipeline and retries elsewhere.
    Lost,
}

impl ClaimOutcome {
    fn from_apply(outcome: ApplyOutcome) -> Self {
        match outcome {
            ApplyOutcome::Inserted | ApplyOutcome::Replaced => ClaimOutcome::Won,
            ApplyOutcome::Rejected => ClaimOutcome::Lost,
        }
    }
}

/// Error from a claim attempt: either the announcement couldn't be
/// signed/encoded, or the fold rejected the apply at the runtime
/// level (distinct from a clean state-machine `Lost`).
#[derive(Debug)]
pub enum ClaimError {
    /// Signing / encoding the reservation announcement failed.
    Sign(WireError),
    /// The fold runtime refused the apply (decode / dispatch level,
    /// not a state-machine rejection — that surfaces as
    /// [`ClaimOutcome::Lost`]).
    Apply(FoldError),
}

impl std::fmt::Display for ClaimError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClaimError::Sign(e) => write!(f, "sign reservation announcement: {e}"),
            ClaimError::Apply(e) => write!(f, "apply reservation announcement: {e}"),
        }
    }
}

impl std::error::Error for ClaimError {}

impl From<WireError> for ClaimError {
    fn from(e: WireError) -> Self {
        ClaimError::Sign(e)
    }
}

impl From<FoldError> for ClaimError {
    fn from(e: FoldError) -> Self {
        ClaimError::Apply(e)
    }
}

/// Build a signed `Reserved` claim for one island. `until_unix_us`
/// is the wall-clock-micros deadline after which a foreign publisher
/// may take the reservation over (the fold's TTL-takeover); size it
/// from the claim-round latency (plan open question 3).
pub fn reserve_announcement(
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
    until_unix_us: u64,
) -> Result<SignedAnnouncement<ReservationAnnouncement>, WireError> {
    sign_state(
        keypair,
        node_id,
        generation,
        island,
        ReservationState::Reserved {
            holder: node_id,
            until_unix_us,
        },
        reservation_ttl_secs(until_unix_us),
    )
}

/// How often a running job's holder should renew its `Active`
/// reservation ([`renew_active_island`]): well inside the fold's
/// [`ReservationFold::DEFAULT_TTL`], so a renewal lost to a slow tick
/// does not let the entry lapse.
pub const ACTIVE_RENEW_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

/// Build a signed `Activated` transition for one island — the holder
/// running `job_id` against it under `acquisition` (GANG-06). Legal
/// from `Reserved{self}` or `Free` to commit an acquisition, and from
/// `Activated{self, acquisition}` to renew it.
pub fn activate_announcement(
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
    job_id: JobId,
    acquisition: u64,
) -> Result<SignedAnnouncement<ReservationAnnouncement>, WireError> {
    sign_state(
        keypair,
        node_id,
        generation,
        island,
        ReservationState::Activated {
            holder: node_id,
            job_id,
            acquisition,
        },
        None,
    )
}

/// Build a signed `Free` transition for one island — the holder
/// releasing it.
pub fn release_announcement(
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
) -> Result<SignedAnnouncement<ReservationAnnouncement>, WireError> {
    sign_state(
        keypair,
        node_id,
        generation,
        island,
        ReservationState::Free,
        None,
    )
}

fn sign_state(
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
    state: ReservationState,
    ttl_secs: Option<u32>,
) -> Result<SignedAnnouncement<ReservationAnnouncement>, WireError> {
    SignedAnnouncement::sign(
        keypair,
        ReservationFold::KIND_ID,
        0, // class (pool) — reserved
        node_id,
        generation,
        EnvelopeMeta {
            ttl_secs,
            ..EnvelopeMeta::default()
        },
        ReservationAnnouncement {
            resource_id: island,
            state,
        },
    )
}

/// Attempt to claim one island: build a `Reserved` CAS and apply it
/// to the reservation fold. [`ClaimOutcome::Won`] if the CAS
/// installed (island was `Free` / unheld), [`ClaimOutcome::Lost`] if
/// rejected (held by someone with a live reservation). A single-
/// island gang in one call.
pub fn single_island_claim(
    reservations: &Fold<ReservationFold>,
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
    until_unix_us: u64,
) -> Result<ClaimOutcome, ClaimError> {
    Ok(reserve_island_signed(
        reservations,
        keypair,
        node_id,
        generation,
        island,
        until_unix_us,
    )?
    .0)
}

/// [`single_island_claim`], also returning the signed `Reserved`
/// announcement it applied: the proposer's authority when it then
/// proposes the island `Active` (GANG-07).
pub fn reserve_island_signed(
    reservations: &Fold<ReservationFold>,
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
    until_unix_us: u64,
) -> Result<(ClaimOutcome, SignedAnnouncement<ReservationAnnouncement>), ClaimError> {
    let ann = reserve_announcement(keypair, node_id, generation, island, until_unix_us)?;
    let outcome = ClaimOutcome::from_apply(reservations.apply(ann.clone())?);
    Ok((outcome, ann))
}

/// Transition a held island `Reserved{self} → Activated{self}` to start
/// `job_id`, as a new acquisition numbered `generation`.
/// [`ClaimOutcome::Lost`] if we no longer hold it (e.g. a TTL takeover
/// landed between reserve and activate).
pub fn activate_island(
    reservations: &Fold<ReservationFold>,
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
    job_id: JobId,
) -> Result<ClaimOutcome, ClaimError> {
    let ann = activate_announcement(keypair, node_id, generation, island, job_id, generation)?;
    Ok(ClaimOutcome::from_apply(reservations.apply(ann)?))
}

/// Renew a running job's `Activated{self, acquisition}` reservation (a heartbeat at
/// `generation`), restarting its fold retention.
///
/// BUG_AUDIT_2026_11_14 GANG-01: an `Active` entry lives
/// [`ReservationFold::DEFAULT_TTL`] (30 s) whatever the job's length,
/// and nothing in the supplied pipeline renewed it, so a running job
/// lost its exclusion after 30 s while its handle stayed live. The holder
/// renews every [`ACTIVE_RENEW_INTERVAL`].
///
/// [`ClaimOutcome::Lost`] when we no longer hold it, including when the
/// entry has already lapsed: the fold installs an announcement for an
/// absent key unconditionally, so renewing without the holder check
/// would silently re-take a lease that expired. On `Lost` the caller
/// must stop the job: exclusion is gone and a successor may hold the
/// island.
pub fn renew_active_island(
    reservations: &Fold<ReservationFold>,
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
    job_id: JobId,
    acquisition: u64,
) -> Result<ClaimOutcome, ClaimError> {
    // Live holder of this very acquisition: an entry past its expiry is
    // gone, whether or not the sweeper has removed it yet, and a later
    // acquisition of the same island is not ours to renew (GANG-06).
    if !holds_live_acquisition(reservations, node_id, island, acquisition) {
        return Ok(ClaimOutcome::Lost);
    }
    let ann = activate_announcement(keypair, node_id, generation, island, job_id, acquisition)?;
    Ok(ClaimOutcome::from_apply(reservations.apply(ann)?))
}

/// Whether `node_id` holds `island` live, under `acquisition`.
fn holds_live_acquisition(
    reservations: &Fold<ReservationFold>,
    node_id: NodeId,
    island: IslandId,
    acquisition: u64,
) -> bool {
    let now = std::time::Instant::now();
    reservations.with_state_query(|state| {
        state
            .entries
            .get(&island)
            .filter(|entry| entry.expires_at > now)
            .is_some_and(|entry| {
                matches!(
                    entry.payload.state,
                    ReservationState::Activated { holder, acquisition: held, .. }
                        if holder == node_id && held == acquisition
                )
            })
    })
}

/// Release one acquisition of a running island: `Activated{self,
/// acquisition}` → `Released{acquisition}` (GANG-06).
/// [`ClaimOutcome::Lost`] if this node does not hold that acquisition:
/// it was released already, it lapsed, or the island now runs a later
/// acquisition, which a release left over from this one must not free.
/// Nothing is signed then.
pub fn release_acquisition(
    reservations: &Fold<ReservationFold>,
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
    acquisition: u64,
) -> Result<ClaimOutcome, ClaimError> {
    // Live, as for a renewal: an entry past its expiry has lapsed even
    // before the sweeper removes it, and its owner releases nothing.
    if !holds_live_acquisition(reservations, node_id, island, acquisition) {
        return Ok(ClaimOutcome::Lost);
    }
    let ann = sign_state(
        keypair,
        node_id,
        generation,
        island,
        ReservationState::Released { acquisition },
        None,
    )?;
    Ok(ClaimOutcome::from_apply(reservations.apply(ann)?))
}

/// Release a held `Reserved` (or legacy `Active`) island back to `Free`.
/// [`ClaimOutcome::Lost`] if we weren't the holder, and also for an
/// `Activated` acquisition we do hold: the fold frees an acquisition
/// only for a `Released` naming it (GANG-06), so release one with
/// [`release_acquisition`] instead.
///
/// We must check the current holder first: the fold installs a *first*
/// announcement for an absent key unconditionally, so a `Free` write to
/// an island we never held would `Insert` and report `Won` (and leave a
/// spurious `Free` entry behind). Gating on holder identity makes the
/// "`Lost` if we weren't the holder" contract hold for an absent /
/// foreign / already-`Free` island, not just a foreign live one
/// (review #5).
pub fn release_island(
    reservations: &Fold<ReservationFold>,
    keypair: &EntityKeypair,
    node_id: NodeId,
    generation: u64,
    island: IslandId,
) -> Result<ClaimOutcome, ClaimError> {
    // Borrowed holder read — same metered query, without the
    // one-row `Vec` `ReservationQuery::State` allocates (§7).
    let held_by_us = holder_of(reservations, island) == Some(node_id);
    if !held_by_us {
        return Ok(ClaimOutcome::Lost);
    }
    let ann = release_announcement(keypair, node_id, generation, island)?;
    Ok(ClaimOutcome::from_apply(reservations.apply(ann)?))
}

/// How many generations each [`fresh_start_generation`] block spans per
/// microsecond of wall clock.
pub(crate) const GENERATION_BLOCK: u64 = 1 << 10;

/// The highest epoch a replica accepts when its clock shows `now_us`: a
/// day ahead of what [`fresh_start_generation`] gives. The proposer picks
/// the epoch and nobody gets below it again, so without a limit one
/// proposal could close an island to everybody else for good.
pub(crate) fn epoch_limit(now_us: u64) -> u64 {
    const DAY_US: u64 = 24 * 60 * 60 * 1_000_000;
    now_us
        .saturating_add(DAY_US)
        .saturating_mul(GENERATION_BLOCK)
}

/// A starting generation for a new claimant: the wall clock
/// in microseconds times a block of 1024 generations, and at least one block
/// above the last start handed out in this process.
///
/// Successive starts are therefore a block or more apart within a
/// process, and a restarted process starts above every earlier one as
/// long as the wall clock has moved forward across the restart. A
/// pipeline signs a handful of generations per claim and one per
/// renewal, far under a block per microsecond, so no pipeline's
/// generations reach a later pipeline's start. Generations are
/// acquisition numbers, so this keeps acquisitions unique per node
/// without a durable counter. The product stays inside `u64` until the
/// wall clock passes the year 2500.
pub fn fresh_start_generation() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static LAST: AtomicU64 = AtomicU64::new(0);
    let clock = current_timestamp_micros().saturating_mul(GENERATION_BLOCK);
    let mut last = LAST.load(Ordering::Relaxed);
    loop {
        let start = clock.max(last.saturating_add(GENERATION_BLOCK));
        match LAST.compare_exchange_weak(last, start, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return start,
            Err(seen) => last = seen,
        }
    }
}

/// A claiming actor and its target reservation fold — the identity
/// (`keypair` / `node_id`) plus the monotonic per-publisher
/// `generation` counter, bundled so the gang/commit calls don't
/// thread them as four separate positional args (which, being three
/// `&_`/`u64`s in a row, are easy to transpose at the call site).
///
/// Construct one per claiming task; the orchestrators
/// ([`acquire_gang`](super::acquire_gang),
/// [`commit_active`](super::commit_active)) advance the generation
/// internally so every announcement this actor emits stays
/// strictly-monotonic (the reservation fold's anti-reorder rule).
pub struct Claimant<'a> {
    pub(super) reservations: &'a Fold<ReservationFold>,
    pub(super) keypair: &'a EntityKeypair,
    pub(super) node_id: NodeId,
    pub(super) generation: u64,
}

impl<'a> Claimant<'a> {
    /// Build a claimant. The generation counter starts at 1 (the
    /// reservation fold treats a first announcement as the baseline
    /// regardless, then requires strict-monotonic growth).
    pub fn new(
        reservations: &'a Fold<ReservationFold>,
        keypair: &'a EntityKeypair,
        node_id: NodeId,
    ) -> Self {
        Self::with_generation(reservations, keypair, node_id, 1)
    }

    /// Build a claimant whose generation counter starts at
    /// `generation` rather than 1. The epoch rides the reservation
    /// generation (locked decision 3), so seeding it from a *durable*
    /// per-island counter is what makes the `→ Active` fence monotonic
    /// across claimant / pipeline lifetimes (a fresh counter restarts at
    /// 1, below what a prior leader already drove the fence to — review
    /// #4). With the default seed of 1 the fence is only self-consistent
    /// within one claimant's lifetime.
    pub fn with_generation(
        reservations: &'a Fold<ReservationFold>,
        keypair: &'a EntityKeypair,
        node_id: NodeId,
        generation: u64,
    ) -> Self {
        Self {
            reservations,
            keypair,
            node_id,
            generation,
        }
    }

    /// Take the next generation, advancing the counter. The gang
    /// orchestrators thread `&mut self.generation` directly into their
    /// inner loops; the cortex `GangClaimPipeline` holds a `Claimant` as
    /// its single generation owner and calls this for every reserve /
    /// epoch / release announcement, so they stay strictly-monotonic
    /// (the reservation fold's anti-reorder rule).
    pub(crate) fn next_gen(&mut self) -> u64 {
        let g = self.generation;
        self.generation = self.generation.saturating_add(1);
        g
    }

    /// Move the counter above `floor`, so the next generation (and
    /// the next epoch) is higher than a term a replica reported
    /// witnessing (GANG-07's recovery path). Never moves it back.
    pub(crate) fn advance_past(&mut self, floor: u64) {
        self.generation = self.generation.max(floor.saturating_add(1));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::adapter::net::behavior::fold::{Fold, ReservationQuery, ReservationState};
    use crate::adapter::net::identity::EntityKeypair;

    fn new_reservations() -> Fold<ReservationFold> {
        Fold::with_sweep_interval(Duration::ZERO)
    }

    fn fresh_deadline() -> u64 {
        current_timestamp_micros() + 60_000_000
    }

    #[test]
    fn single_island_claim_wins_an_unheld_island() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        let got = single_island_claim(&fold, &kp, node, 1, 0x10, fresh_deadline()).unwrap();
        assert_eq!(got, ClaimOutcome::Won);
        let state = fold.query(ReservationQuery::State(0x10));
        assert_eq!(state[0].1.holder(), Some(node));
    }

    #[test]
    fn second_claimant_loses_a_held_island() {
        let fold = new_reservations();
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let (na, nb) = (a.entity_id().node_id(), b.entity_id().node_id());

        assert_eq!(
            single_island_claim(&fold, &a, na, 1, 0x10, fresh_deadline()).unwrap(),
            ClaimOutcome::Won,
        );
        // B tries the same fresh-held island → Lost.
        assert_eq!(
            single_island_claim(&fold, &b, nb, 1, 0x10, fresh_deadline()).unwrap(),
            ClaimOutcome::Lost,
        );
        // A still holds it.
        assert_eq!(
            fold.query(ReservationQuery::State(0x10))[0].1.holder(),
            Some(na),
        );
    }

    #[test]
    fn full_lifecycle_reserve_activate_release() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();

        assert_eq!(
            single_island_claim(&fold, &kp, node, 1, 0x10, fresh_deadline()).unwrap(),
            ClaimOutcome::Won,
        );
        assert_eq!(
            activate_island(&fold, &kp, node, 2, 0x10, 0x7B).unwrap(),
            ClaimOutcome::Won,
        );
        assert!(matches!(
            fold.query(ReservationQuery::State(0x10))[0].1,
            ReservationState::Activated {
                job_id: 0x7B,
                acquisition: 2,
                ..
            }
        ));
        assert_eq!(
            release_acquisition(&fold, &kp, node, 3, 0x10, 2).unwrap(),
            ClaimOutcome::Won,
        );
        assert!(fold.query(ReservationQuery::State(0x10))[0].1.is_free());
    }

    #[test]
    fn foreign_release_is_rejected_as_lost() {
        let fold = new_reservations();
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let (na, nb) = (a.entity_id().node_id(), b.entity_id().node_id());

        single_island_claim(&fold, &a, na, 1, 0x10, fresh_deadline()).unwrap();
        // B tries to release A's island → rejected.
        assert_eq!(
            release_island(&fold, &b, nb, 1, 0x10).unwrap(),
            ClaimOutcome::Lost,
        );
        assert_eq!(
            fold.query(ReservationQuery::State(0x10))[0].1.holder(),
            Some(na),
        );
    }

    /// Releasing an island we never held is `Lost`, not `Won`, and must
    /// not leave a spurious `Free` entry behind (review #5).
    #[test]
    fn release_of_an_unheld_island_is_lost_not_won() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        assert_eq!(
            release_island(&fold, &kp, node, 1, 0x99).unwrap(),
            ClaimOutcome::Lost,
        );
        assert!(
            fold.query(ReservationQuery::State(0x99)).is_empty(),
            "no spurious Free entry for an island we never held",
        );
    }

    /// PERF_AUDIT_2026_07_31_GANG_SCHEDULER §7 — the borrowed holder
    /// read replaces a metered `query(ReservationQuery::State(..))`
    /// call, so it must keep bumping the fold's query counter by
    /// exactly one. Routing it through the unmetered
    /// `Fold::with_state` would drop this traffic out of operational
    /// telemetry — a silent regression, not an optimization.
    ///
    /// Both release paths are covered: the non-holder early return
    /// (holder read only, no apply) and the holder path (holder read
    /// plus apply, and `apply` must not add query counts).
    #[test]
    fn release_holder_read_preserves_the_query_count_it_replaced() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();

        // Non-holder path: exactly one query, no state change.
        let before = fold.metrics().queries();
        assert_eq!(
            release_island(&fold, &kp, node, 1, 0x99).unwrap(),
            ClaimOutcome::Lost,
        );
        assert_eq!(
            fold.metrics().queries() - before,
            1,
            "the non-holder release must cost exactly the one query it replaced",
        );

        // Holder path: still exactly one query (apply is not a query).
        single_island_claim(&fold, &kp, node, 1, 0x10, fresh_deadline()).unwrap();
        let before = fold.metrics().queries();
        assert_eq!(
            release_island(&fold, &kp, node, 2, 0x10).unwrap(),
            ClaimOutcome::Won,
        );
        assert_eq!(
            fold.metrics().queries() - before,
            1,
            "the holder release must cost exactly the one query it replaced",
        );
    }

    /// `with_generation` seeds the monotonic counter — the seam a
    /// durable per-island generation threads through so the epoch stays
    /// monotonic across claimant lifetimes (review #4).
    #[test]
    fn claimant_with_generation_seeds_the_counter() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        let mut c = Claimant::with_generation(&fold, &kp, node, 100);
        assert_eq!(c.next_gen(), 100);
        assert_eq!(c.next_gen(), 101);
    }

    /// BUG_AUDIT_2026_11_14 GANG-01: a reservation's fold retention covers
    /// its own deadline. Before the fix every announcement used the
    /// fold's 30 s default, so a 60 s reservation lapsed at 30 s.
    #[test]
    fn a_reservation_is_retained_until_its_deadline() {
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        let long = reserve_announcement(&kp, node, 1, 0x10, fresh_deadline()).unwrap();
        assert!(
            long.ttl_secs.is_some_and(|t| t >= 60),
            "a 60 s reservation must outlive the 30 s default: {:?}",
            long.ttl_secs
        );
        let short =
            reserve_announcement(&kp, node, 2, 0x11, current_timestamp_micros() + 5_000_000)
                .unwrap();
        assert_eq!(short.ttl_secs, None, "a short one keeps the default");
    }

    /// GANG-01: a running job's holder can renew its Active entry, and a
    /// renewal never re-takes an island it no longer holds.
    #[test]
    fn renewal_keeps_a_held_island_and_refuses_one_it_lost() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        assert_eq!(
            single_island_claim(&fold, &kp, node, 1, 0x10, fresh_deadline()).unwrap(),
            ClaimOutcome::Won
        );
        assert_eq!(
            activate_island(&fold, &kp, node, 2, 0x10, 7).unwrap(),
            ClaimOutcome::Won
        );
        assert_eq!(
            renew_active_island(&fold, &kp, node, 3, 0x10, 7, 2).unwrap(),
            ClaimOutcome::Won,
            "the holder renews"
        );

        // An island nobody holds (lapsed or never claimed) is not re-taken.
        assert_eq!(
            renew_active_island(&fold, &kp, node, 4, 0x99, 7, 2).unwrap(),
            ClaimOutcome::Lost
        );
        assert!(fold.query(ReservationQuery::State(0x99)).is_empty());

        // Nor is one another node holds.
        let other = EntityKeypair::generate();
        let other_node = other.entity_id().node_id();
        assert_eq!(
            single_island_claim(&fold, &other, other_node, 1, 0x20, fresh_deadline()).unwrap(),
            ClaimOutcome::Won
        );
        assert_eq!(
            renew_active_island(&fold, &kp, node, 5, 0x20, 7, 2).unwrap(),
            ClaimOutcome::Lost
        );
    }

    /// GANG-06 follow-up: an acquisition whose entry has lapsed, but that
    /// the sweeper has not removed yet, is not released. Before the fix
    /// the release preflight skipped the expiry check, so a lapsed owner
    /// signed a release and was told `Won`.
    #[test]
    fn a_lapsed_acquisition_is_not_released() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        // Retained for zero seconds: lapsed the moment it lands.
        let lapsed = sign_state(
            &kp,
            node,
            1,
            0x10,
            ReservationState::Activated {
                holder: node,
                job_id: 7,
                acquisition: 1,
            },
            Some(0),
        )
        .unwrap();
        fold.apply(lapsed).unwrap();
        let generation = || fold.with_state_query(|s| s.entries.get(&0x10).map(|e| e.generation));
        assert_eq!(generation(), Some(1), "the lapsed entry is still stored");

        assert_eq!(
            release_acquisition(&fold, &kp, node, 2, 0x10, 1).unwrap(),
            ClaimOutcome::Lost,
            "a lapsed owner releases nothing"
        );
        assert_eq!(generation(), Some(1), "and signs nothing over the entry");
    }
}
