//! Task lease (plan piece 2 / locked decision 1) — ownership of
//! *executing* a task, with failover on owner death.
//!
//! This is the **easy** lease: one task, at most one owner, AP all the
//! way down, no two contenders for the same id. It is a
//! [`ReservationFold`] claim at *task-id* granularity — emphatically
//! **not** Thunderdome's exclusive-capability `Active` (N contenders,
//! one resource, CP on commit). The two are different leases with
//! different consistency; conflating them is the central error the
//! plan is written to prevent, so the task lease lives here, over the
//! plain reservation primitive, and never touches the gang-claim
//! machinery.
//!
//! "At most one" is as far as this node has heard. If two nodes do ask for
//! the same task before they hear of each other, for instance to take over
//! from a dead owner, both acquire it, and neither is told
//! ("Two nodes that claim at the same time" in the docs of the reservation
//! fold). What must not run twice needs the quorum of a gang claim.
//!
//! Failover falls out of the reservation TTL: the owner renews its
//! `Reserved` before `until_unix_us`; if it dies and stops renewing,
//! the deadline lapses and any node may take the lease over with a
//! fresh `Reserved` — no sweeper, no coordination.

use crate::adapter::net::behavior::fold::{
    ApplyOutcome, EnvelopeMeta, Fold, FoldError, FoldKind, NodeId, ReservationAnnouncement,
    ReservationFold, ReservationQuery, ReservationState, SignedAnnouncement, WireError,
};
use crate::adapter::net::identity::EntityKeypair;

use super::types::TaskId;

#[cfg(verus_only)]
use vstd::prelude::*;
// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. See `proofs/reservation/README.md` of this crate.
#[cfg(verus_only)]
include!("../../../../../proofs/reservation/src/lease.rs");

/// Outcome of [`TaskLease::acquire`].
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskLeaseOutcome {
    /// We now hold the lease — it was free, its previous deadline had
    /// lapsed, or it was already ours (a renew).
    Acquired,
    /// A live foreign lease holds it. Back off and retry; on owner
    /// death the deadline lapses and a later `acquire` takes over.
    Contended,
}

/// Error from a lease op: signing/encoding or a fold-runtime apply
/// failure (distinct from a clean [`TaskLeaseOutcome::Contended`]).
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
pub enum TaskLeaseError {
    /// Signing / encoding the reservation announcement failed.
    Sign(WireError),
    /// The fold runtime refused the apply (decode / dispatch level).
    Apply(FoldError),
}

impl std::fmt::Display for TaskLeaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TaskLeaseError::Sign(e) => write!(f, "sign task-lease announcement: {e}"),
            TaskLeaseError::Apply(e) => write!(f, "apply task-lease announcement: {e}"),
        }
    }
}

impl std::error::Error for TaskLeaseError {}

#[cfg_attr(verus_only, verus_verify)]
impl From<WireError> for TaskLeaseError {
    #[cfg_attr(verus_only, verus_spec())]
    fn from(e: WireError) -> Self {
        TaskLeaseError::Sign(e)
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl From<FoldError> for TaskLeaseError {
    #[cfg_attr(verus_only, verus_spec())]
    fn from(e: FoldError) -> Self {
        TaskLeaseError::Apply(e)
    }
}

/// A task-lease holder bound to a reservation fold + identity. The
/// task id is used directly as the
/// [`ResourceId`](crate::adapter::net::behavior::fold::ResourceId).
#[cfg_attr(verus_only, verus_verify)]
pub struct TaskLease<'a> {
    reservations: &'a Fold<ReservationFold>,
    keypair: &'a EntityKeypair,
    node_id: NodeId,
    generation: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl<'a> TaskLease<'a> {
    /// Bind a lease actor to a reservation fold. Generation starts at
    /// 1 (the fold treats a first announcement as the baseline, then
    /// requires strict-monotonic growth — so renew/release stay
    /// anti-reorder-correct).
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures r.fold() == *reservations, r.node() == node_id, r.next_generation() == 1,
    ))]
    pub fn new(
        reservations: &'a Fold<ReservationFold>,
        keypair: &'a EntityKeypair,
        node_id: NodeId,
    ) -> Self {
        Self {
            reservations,
            keypair,
            node_id,
            generation: 1,
        }
    }

    /// This actor's node id.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.node()))]
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Acquire — or renew — the lease for `task` until `until_unix_us`
    /// (wall-clock micros). [`TaskLeaseOutcome::Acquired`] if we hold
    /// it after the CAS; [`TaskLeaseOutcome::Contended`] if a live
    /// foreign lease refused us. Renewing (re-acquiring our own live
    /// lease) returns `Acquired`.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).next_generation() < u64::MAX,
        ensures final(self).went_on(*old(self)),
            r matches Ok(outcome) ==> exists|taken: ApplyOutcome|
                #[trigger] old(self).offered(lease(task, old(self).node(), old(self).next_generation(), until_unix_us), taken)
                && (outcome is Acquired <==> !(taken is Rejected)),
    ))]
    pub fn acquire(
        &mut self,
        task: TaskId,
        until_unix_us: u64,
    ) -> Result<TaskLeaseOutcome, TaskLeaseError> {
        let outcome = self.apply(
            task,
            ReservationState::Reserved {
                holder: self.node_id,
                until_unix_us,
            },
        )?;
        Ok(match outcome {
            ApplyOutcome::Inserted | ApplyOutcome::Replaced => TaskLeaseOutcome::Acquired,
            ApplyOutcome::Rejected => TaskLeaseOutcome::Contended,
        })
    }

    /// Release the lease for `task`. Returns `true` if we were the
    /// holder and freed it; `false` if the fold refused (we weren't
    /// the holder — a foreign release is rejected).
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).next_generation() < u64::MAX,
        ensures final(self).went_on(*old(self)),
            r matches Ok(freed) ==> exists|taken: ApplyOutcome|
                #[trigger] old(self).offered(freeing(task, old(self).node(), old(self).next_generation()), taken)
                && (freed <==> !(taken is Rejected)),
    ))]
    pub fn release(&mut self, task: TaskId) -> Result<bool, TaskLeaseError> {
        let outcome = self.apply(task, ReservationState::Free)?;
        Ok(matches!(
            outcome,
            ApplyOutcome::Inserted | ApplyOutcome::Replaced
        ))
    }

    /// The node currently holding `task`'s lease, if any (a `Reserved`
    /// holder). `None` if free / unheld.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn current_holder(&self, task: TaskId) -> Option<NodeId> {
        self.reservations
            .query(ReservationQuery::State(task))
            .first()
            .and_then(|(_, state)| state.holder())
    }

    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).next_generation() < u64::MAX,
        ensures final(self).went_on(*old(self)),
            r matches Ok(taken) ==> old(self).offered(Claim {
                publisher: old(self).node(), generation: old(self).next_generation(), about: ReservationAnnouncement { resource_id: task, state },
            }, taken),
    ))]
    fn apply(
        &mut self,
        task: TaskId,
        state: ReservationState,
    ) -> Result<ApplyOutcome, TaskLeaseError> {
        let gen = self.generation;
        self.generation += 1;
        // A lease longer than the fold's 30 s default retention must be
        // signed with a TTL that covers its deadline, or the sweeper
        // removes the entry while the lease is still live and a second
        // owner can take it (GANG-01's cause, in this helper).
        let ttl_secs = match state {
            ReservationState::Reserved { until_unix_us, .. } => {
                crate::adapter::net::behavior::fold::reservation_ttl_secs(until_unix_us)
            }
            _ => None,
        };
        let ann = SignedAnnouncement::sign(
            self.keypair,
            ReservationFold::KIND_ID,
            0,
            self.node_id,
            gen,
            EnvelopeMeta {
                ttl_secs,
                ..EnvelopeMeta::default()
            },
            ReservationAnnouncement {
                resource_id: task,
                state,
            },
        )?;
        Ok(self.reservations.apply(ann)?)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::adapter::net::current_timestamp_micros;
    use crate::adapter::net::identity::EntityKeypair;

    fn new_reservations() -> Fold<ReservationFold> {
        Fold::with_sweep_interval(Duration::ZERO)
    }

    fn fresh() -> u64 {
        current_timestamp_micros() + 60_000_000
    }

    /// GANG-01's TTL mismatch, in the task lease: a lease is retained
    /// until its own deadline. Before the fix every lease was signed with
    /// the fold's 30 s default, so a 60 s lease was swept at 30 s and a
    /// second owner could take it while the first still held it.
    #[test]
    fn a_lease_is_retained_until_its_deadline() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        let mut lease = TaskLease::new(&fold, &kp, node);
        assert_eq!(
            lease.acquire(0x1B, fresh()).unwrap(),
            TaskLeaseOutcome::Acquired
        );
        let expires_at = fold
            .with_state_query(|s| s.entries.get(&0x1B).map(|e| e.expires_at))
            .expect("the lease entry");
        let retained = expires_at.saturating_duration_since(std::time::Instant::now());
        assert!(
            retained >= Duration::from_secs(55),
            "a 60 s lease must outlive the 30 s default retention: {retained:?}"
        );

        // A short lease keeps the default.
        assert_eq!(
            lease
                .acquire(0x1C, current_timestamp_micros() + 5_000_000)
                .unwrap(),
            TaskLeaseOutcome::Acquired
        );
        let short_retained = fold
            .with_state_query(|s| s.entries.get(&0x1C).map(|e| e.expires_at))
            .expect("the short lease entry")
            .saturating_duration_since(std::time::Instant::now());
        // Both bounds: a short lease signed with a computed TTL (about 6 s
        // for this one) would pass the upper bound alone.
        assert!(
            short_retained <= ReservationFold::DEFAULT_TTL
                && short_retained >= ReservationFold::DEFAULT_TTL - Duration::from_secs(5),
            "a 5 s lease keeps the 30 s default retention: {short_retained:?}"
        );
    }

    #[test]
    fn acquire_then_renew_then_release() {
        let fold = new_reservations();
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        let mut lease = TaskLease::new(&fold, &kp, node);

        assert_eq!(
            lease.acquire(0x1A, fresh()).unwrap(),
            TaskLeaseOutcome::Acquired
        );
        assert_eq!(lease.current_holder(0x1A), Some(node));
        // Renew (re-acquire our own live lease).
        assert_eq!(
            lease.acquire(0x1A, fresh()).unwrap(),
            TaskLeaseOutcome::Acquired
        );
        // Release.
        assert!(lease.release(0x1A).unwrap());
        assert_eq!(lease.current_holder(0x1A), None);
    }

    #[test]
    fn second_owner_is_contended_while_lease_is_live() {
        let fold = new_reservations();
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let (na, nb) = (a.entity_id().node_id(), b.entity_id().node_id());
        let mut la = TaskLease::new(&fold, &a, na);
        let mut lb = TaskLease::new(&fold, &b, nb);

        assert_eq!(la.acquire(5, fresh()).unwrap(), TaskLeaseOutcome::Acquired);
        // B can't take a live lease.
        assert_eq!(lb.acquire(5, fresh()).unwrap(), TaskLeaseOutcome::Contended);
        // A still holds it; B's release is refused.
        assert_eq!(la.current_holder(5), Some(na));
        assert!(!lb.release(5).unwrap());
    }

    /// Failover: the owner dies (its `Reserved` deadline lapses) and a
    /// new owner takes the lease over — no sweeper, no coordination.
    #[test]
    fn expired_lease_fails_over_to_a_new_owner() {
        let fold = new_reservations();
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let (na, nb) = (a.entity_id().node_id(), b.entity_id().node_id());
        let mut la = TaskLease::new(&fold, &a, na);
        let mut lb = TaskLease::new(&fold, &b, nb);

        // A acquires with an ALREADY-EXPIRED deadline (simulating a
        // dead owner whose lease lapsed) then stops renewing.
        let expired = current_timestamp_micros().saturating_sub(60_000_000);
        assert_eq!(la.acquire(9, expired).unwrap(), TaskLeaseOutcome::Acquired);
        // B takes over the lapsed lease.
        assert_eq!(lb.acquire(9, fresh()).unwrap(), TaskLeaseOutcome::Acquired);
        assert_eq!(lb.current_holder(9), Some(nb));
    }
}
