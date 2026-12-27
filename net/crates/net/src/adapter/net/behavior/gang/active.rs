//! The partition-safe `→ Active` commit driver (plan §6 / Phase D),
//! composing [`QuorumWitness`] + [`FenceLedger`] + the reservation
//! fold into the one CP edge in the whole protocol.
//!
//! A leader holding an island's `Reserved` may transition it to
//! `Active` (start irreversible GPU compute) **only** once a strict
//! majority of the island's replica set acks the commit — and each
//! replica acks only if its [`FenceLedger`] accepts the proposal's
//! epoch. The minority side of a partition reaches only its own
//! replicas, never a majority, so it never starts compute; a stale
//! ex-leader proposing at a superseded epoch is refused by every
//! replica that already witnessed the newer term.
//!
//! Partition is modeled with a `reachable` replica subset: the
//! co-located [`ReplicaCohort`] holds every replica's fence, and a
//! proposer can only solicit acks from the replicas on its side of
//! the split. In production each fence lives on its own node behind
//! `ColocationStrict` (§5) and an ack is a LAN-local RPC; the logic
//! is identical, which is why it is tested in-process here.

use std::collections::HashMap;
use std::time::Instant;

use crate::adapter::net::behavior::fold::{
    ApplyOutcome, Fold, IslandId, JobId, NodeId, ReservationAnnouncement, ReservationFold,
    ReservationState, SignedAnnouncement,
};
use crate::adapter::net::current_timestamp_micros;
use crate::adapter::net::identity::EntityId;

use super::claim::{activate_announcement, epoch_limit, release_island, ClaimError, Claimant};
use super::quorum::{Ballot, Epoch, FenceLedger, QuorumWitness, ReplicaSet, Vote};

/// Outcome of a partition-safe `→ Active` commit attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActiveCommitOutcome {
    /// A strict majority acked and the `Active` was applied to the
    /// reservation fold — the job may start compute.
    Committed,
    /// Not enough replicas acked (minority partition, a stale epoch,
    /// another live proposal, or no authority). The island stays
    /// `Reserved`; NO compute started — the whole point of the gate.
    NoQuorum {
        /// Distinct acks gathered.
        acks: usize,
        /// Acks a strict majority would have needed.
        needed: usize,
        /// Replicas that answered with a refusal. The rest did not
        /// answer.
        refused: usize,
        /// The highest epoch any refusing replica reported for the
        /// island. A proposer that holds the island retries above it
        /// (GANG-07's recovery path).
        highest: Epoch,
    },
    /// Quorum was reached but the reservation fold refused the
    /// `Active` — the proposer no longer holds the island's
    /// `Reserved` (a takeover landed between reserve and commit). No
    /// compute started, and the acked proposal was withdrawn.
    LostReservation,
}

/// A proposal to commit one island `Active`: the [`Ballot`] the
/// replicas vote on, plus the proposer's proof that it may propose.
#[derive(Debug, Clone)]
pub struct Proposal {
    /// What is proposed.
    pub ballot: Ballot,
    /// The proposer's own signed `Reserved` announcement for the
    /// island: its authority to propose (GANG-07).
    pub authority: SignedAnnouncement<ReservationAnnouncement>,
    /// The proposer's identity, which `authority` verifies under. Its
    /// node id must be the ballot's holder.
    pub proposer: EntityId,
}

/// Whether `proposal` carries authority to propose, as `view` (the
/// replica's own reservation fold) sees it at `now_us`
/// (BUG_AUDIT_2026_11_14 GANG-07).
///
/// The authority is the proposer's own signed `Reserved` for the island:
/// it must verify under the proposer's identity, name the ballot's
/// holder and island, still be unexpired, and have been signed at a
/// generation below the proposed epoch. The replica's view must not
/// show a different live holder, nor show the holder past this
/// acquisition (a release or a later reservation of its own makes the
/// old reservation stale). This runs before the fence is
/// consulted, so a proposal without authority moves no fence: a
/// non-holder can no longer push every replica's fence up and lock the
/// rightful holder out.
pub fn proposal_has_authority(
    proposal: &Proposal,
    view: &Fold<ReservationFold>,
    now_us: u64,
) -> bool {
    let ballot = &proposal.ballot;
    let authority = &proposal.authority;
    if proposal.proposer.node_id() != ballot.holder
        || authority.node_id != ballot.holder
        || authority.payload.resource_id != ballot.island
        || authority.generation >= ballot.epoch
        || authority.verify(&proposal.proposer).is_err()
    {
        return false;
    }
    let ReservationState::Reserved {
        holder,
        until_unix_us,
    } = authority.payload.state
    else {
        return false;
    };
    if holder != ballot.holder || until_unix_us <= now_us {
        return false;
    }
    // An unexpired reservation is stale once the holder has moved past
    // this acquisition in the replica's view (released it, freed the
    // island, or reserved it again): a delayed `Propose` must not
    // re-acquire the island on a reservation its holder gave up.
    if acquisition_is_over(view, ballot.island, ballot.holder, ballot.acquisition) {
        return false;
    }
    crate::adapter::net::behavior::fold::reservation::live_holder_of(view, ballot.island)
        .is_none_or(|live| live == ballot.holder)
}

/// Whether the acquisition a replica holds for `island` (`holder`,
/// `acquisition`) is over, as `view` shows it.
///
/// Only the holder's own word counts: an entry the holder signed at a
/// generation past the acquisition that is not that acquisition running
/// (it released it, freed the island, or reserved or committed it
/// again). An island the view shows held by someone else, or does not
/// show at all, proves nothing, because views diverge: clearing on that
/// would let one proposer's view release another's acquisition, which
/// is GANG-10's double commit. The lease covers those cases. Between the
/// votes and the `Active` apply, the view shows the proposer's `Reserved`
/// at a generation below the acquisition, which is not over.
fn acquisition_is_over(
    view: &Fold<ReservationFold>,
    island: IslandId,
    holder: NodeId,
    acquisition: u64,
) -> bool {
    view.with_state_query(|state| {
        let Some(entry) = state.entries.get(&island) else {
            return false;
        };
        if entry.node_id != holder {
            return false;
        }
        let running_it = matches!(
            &entry.payload.state,
            ReservationState::Activated { acquisition: a, .. } if *a == acquisition
        );
        !running_it && entry.generation > acquisition
    })
}

/// The fence ledgers of an island's replica set, co-located for
/// deterministic partition simulation. In production each ledger
/// lives on its own replica node.
#[derive(Debug, Clone)]
pub struct ReplicaCohort {
    fences: HashMap<NodeId, FenceLedger>,
}

impl ReplicaCohort {
    /// A fresh cohort — one empty [`FenceLedger`] per replica.
    pub fn new(members: &[NodeId]) -> Self {
        Self {
            fences: members.iter().map(|&m| (m, FenceLedger::new())).collect(),
        }
    }

    /// One replica's vote on `proposal`, with `view` as the replica's
    /// view of the reservation fold. A replica whose view shows the acquisition it
    /// holds is over (released, lost, or followed by a later one) first
    /// drops it. Then the authority is checked, and only then the
    /// fence. An unknown replica refuses.
    pub fn vote(
        &mut self,
        replica: NodeId,
        proposal: &Proposal,
        view: &Fold<ReservationFold>,
        now: Instant,
    ) -> Vote {
        match self.fences.get_mut(&replica) {
            Some(fence) => replica_vote(fence, proposal, view, now),
            None => Vote::Refuse { highest: 0 },
        }
    }

    /// The proposer withdraws `ballot` at the replicas it reached: its
    /// commit was refused after the votes.
    pub fn withdraw(&mut self, replicas: &[NodeId], ballot: &Ballot) {
        for replica in replicas {
            if let Some(fence) = self.fences.get_mut(replica) {
                fence.withdraw(ballot);
            }
        }
    }

    /// Highest epoch a given replica has witnessed for `island`
    /// (test/diagnostic).
    pub fn highest_witnessed(&self, replica: NodeId, island: IslandId) -> Epoch {
        self.fences
            .get(&replica)
            .map(|f| f.highest_witnessed(island))
            .unwrap_or(0)
    }

    /// The proposal one replica holds for `island`, as `(holder,
    /// acquisition)`, whether or not it has lapsed. Test-only.
    #[cfg(test)]
    pub(crate) fn held(&self, replica: NodeId, island: IslandId) -> Option<(NodeId, u64)> {
        self.fences.get(&replica).and_then(|f| f.held(island))
    }

    /// One replica restarts, and has abstained: it knows of nothing.
    #[cfg(test)]
    pub(crate) fn restart(&mut self, replica: NodeId) {
        self.fences.insert(replica, FenceLedger::new());
    }

    /// Advance one replica's fence for `island` to `epoch`, holding no
    /// proposal. Test-only.
    #[cfg(test)]
    pub(crate) fn witness(&mut self, replica: NodeId, island: IslandId, epoch: Epoch) {
        if let Some(fence) = self.fences.get_mut(&replica) {
            fence.witness(island, epoch);
        }
    }
}

/// One replica's vote on `proposal`, against `fence` (the replica's
/// ledger) and `view` (the replica's view of the reservation fold), as
/// of `now`.
///
/// A replica whose view shows the acquisition it holds is over first
/// drops it (only on the holder's own later entry). A replica already holding this
/// very proposal, unexpired, is renewing it: its authority was checked
/// when it was accepted, and the reservation it rested on may since have
/// passed its deadline. Anyone else proves authority
/// ([`proposal_has_authority`]) before the fence is consulted, so a
/// refused proposal moves nothing (GANG-07). A proposal whose proposer
/// is not the ballot's holder is refused, renewal or not, and so is an
/// epoch more than a day ahead of the clock.
pub fn replica_vote(
    fence: &mut FenceLedger,
    proposal: &Proposal,
    view: &Fold<ReservationFold>,
    now: Instant,
) -> Vote {
    let island = proposal.ballot.island;
    // Only a holder proposes or renews its own ballot. The renewal path
    // below skips the authority check, so without this a peer could
    // re-ack a live ballot it does not hold and keep a dead holder's
    // lease alive.
    let now_us = current_timestamp_micros();
    if proposal.proposer.node_id() != proposal.ballot.holder
        || proposal.ballot.epoch > epoch_limit(now_us)
    {
        return Vote::Refuse {
            highest: fence.highest_witnessed(island),
        };
    }
    if let Some((holder, acquisition)) = fence.held(island) {
        if acquisition_is_over(view, island, holder, acquisition) {
            fence.clear(island);
        }
    }
    let renewing = fence.holds_live(&proposal.ballot, now);
    if !renewing && !proposal_has_authority(proposal, view, now_us) {
        return Vote::Refuse {
            highest: fence.highest_witnessed(island),
        };
    }
    fence.accept(&proposal.ballot, now)
}

/// A mesh node's replica side of the gang quorum: one fence for every
/// island this node replicates, voted on by the gang-quorum
/// subprotocol (`GANG_CLAIM_GUARD_PLAN.md`, slice G7).
///
/// **Restart abstention.** Fences live in memory. A freshly started
/// replica abstains from every vote (sends no answer) for one
/// [`ACTIVE_LEASE`](super::quorum::ACTIVE_LEASE): any lease it might have
/// acked before it restarted has expired by then at the owner's side, so
/// it cannot vote a successor in over a live owner it forgot.
#[derive(Debug)]
pub struct GangReplica {
    fence: parking_lot::Mutex<FenceLedger>,
    abstain_until: parking_lot::Mutex<Instant>,
    enabled: std::sync::atomic::AtomicBool,
}

impl Default for GangReplica {
    fn default() -> Self {
        Self::new()
    }
}

impl GangReplica {
    /// A replica that abstains for one lease from now.
    pub fn new() -> Self {
        let now = tokio::time::Instant::now().into_std();
        Self {
            fence: parking_lot::Mutex::new(FenceLedger::new()),
            abstain_until: parking_lot::Mutex::new(now + super::quorum::ACTIVE_LEASE),
            enabled: std::sync::atomic::AtomicBool::new(true),
        }
    }

    /// This replica's vote on `proposal`, which arrived from
    /// `session_peer` (the authenticated peer of the session that carried
    /// it, or this node itself for a local vote), whose pinned identity
    /// is `pinned` if the node has one. `None` means no answer: the
    /// replica abstains, or does not serve votes.
    ///
    /// The proposer must be the session peer: its identity hashes to the
    /// peer's node id, and matches the peer's pinned identity when one is
    /// pinned. Otherwise the vote is a refusal.
    pub fn vote(
        &self,
        proposal: &Proposal,
        session_peer: NodeId,
        pinned: Option<&EntityId>,
        view: &Fold<ReservationFold>,
        now: Instant,
    ) -> Option<Vote> {
        if !self.enabled.load(std::sync::atomic::Ordering::Acquire)
            || now < *self.abstain_until.lock()
        {
            return None;
        }
        let mut fence = self.fence.lock();
        if proposal.proposer.node_id() != session_peer
            || pinned.is_some_and(|pinned| *pinned != proposal.proposer)
        {
            return Some(Vote::Refuse {
                highest: fence.highest_witnessed(proposal.ballot.island),
            });
        }
        Some(replica_vote(&mut fence, proposal, view, now))
    }

    /// Drop `ballot` if this replica holds it and `session_peer` is its
    /// holder: only the proposer withdraws its own ballot.
    pub fn withdraw(&self, ballot: &Ballot, session_peer: NodeId) {
        if ballot.holder == session_peer {
            self.fence.lock().withdraw(ballot);
        }
    }

    /// Highest epoch this replica has witnessed for `island`.
    pub fn highest_witnessed(&self, island: IslandId) -> Epoch {
        self.fence.lock().highest_witnessed(island)
    }

    /// End the restart abstention now. Test hook: a replica in a fresh
    /// test cluster holds no lease and may vote at once.
    ///
    /// Only compiled for tests and the `fixtures` feature. In production
    /// the abstention is what keeps a restarted replica from voting for a
    /// successor while the previous owner's lease is still live, so
    /// nothing outside a test may end it early.
    #[cfg(any(test, feature = "fixtures"))]
    pub fn end_abstention(&self) {
        *self.abstain_until.lock() = tokio::time::Instant::now().into_std();
    }

    /// Serve votes or not. A replica that does not serve them answers
    /// nothing, as a node without this subprotocol does.
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled
            .store(enabled, std::sync::atomic::Ordering::Release);
    }
}

/// A boxed future of the votes a [`QuorumTransport`] gathered.
pub type VoteFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Vec<(NodeId, Vote)>> + Send + 'a>>;

/// How a proposer reaches an island's replicas.
///
/// Two carriers implement it with one vote rule ([`replica_vote`]): the
/// in-process [`ReplicaCohort`] (behind a mutex), which the partition
/// tests and loom models drive deterministically, and the live
/// gang-quorum subprotocol on a mesh node, where each replica is its own
/// node voting against its own reservation fold.
pub trait QuorumTransport: Send + Sync {
    /// Ask each of `replicas` to vote on `proposal`, and return the
    /// answers that arrived within
    /// [`ACK_TIMEOUT`](super::quorum::ACK_TIMEOUT). A replica that did
    /// not answer is absent from the result. `view` is the proposer's
    /// view of the reservation fold: an in-process cohort votes against
    /// it, a remote replica against its own.
    fn solicit<'a>(
        &'a self,
        replicas: &'a [NodeId],
        proposal: &'a Proposal,
        view: &'a Fold<ReservationFold>,
    ) -> VoteFuture<'a>;

    /// Tell `replicas` the proposer withdrew `ballot`: its commit failed
    /// after some acks, or it released the acquisition. Best effort.
    fn withdraw(&self, replicas: &[NodeId], ballot: &Ballot);
}

impl QuorumTransport for parking_lot::Mutex<ReplicaCohort> {
    fn solicit<'a>(
        &'a self,
        replicas: &'a [NodeId],
        proposal: &'a Proposal,
        view: &'a Fold<ReservationFold>,
    ) -> VoteFuture<'a> {
        // Tokio's clock, so a paused-time test drives the leases.
        let now = tokio::time::Instant::now().into_std();
        let mut cohort = self.lock();
        let votes = replicas
            .iter()
            .map(|&replica| (replica, cohort.vote(replica, proposal, view, now)))
            .collect();
        Box::pin(std::future::ready(votes))
    }

    fn withdraw(&self, replicas: &[NodeId], ballot: &Ballot) {
        self.lock().withdraw(replicas, ballot);
    }
}

/// What a proposer commits: the island and job, the epoch, and the
/// signed reserve that is its authority to propose.
#[derive(Debug, Clone, Copy)]
pub struct CommitRequest<'a> {
    /// The island to commit.
    pub island: IslandId,
    /// The job it will run.
    pub job_id: JobId,
    /// The proposed epoch, which becomes the acquisition.
    pub epoch: Epoch,
    /// The proposer's signed `Reserved` for the island.
    pub authority: &'a SignedAnnouncement<ReservationAnnouncement>,
}

/// The votes of one round on a proposal.
#[derive(Debug, Default)]
pub(crate) struct Round {
    /// The members of the set that acked, each once.
    pub(crate) acked: Vec<NodeId>,
    /// How many members refused.
    pub(crate) refused: usize,
    /// The highest epoch a refusal reported.
    pub(crate) highest: Epoch,
}

/// Ask `reachable` to vote on `proposal` and count the members of `set`.
/// Withdraws nothing.
pub(crate) async fn vote_round(
    quorum: &dyn QuorumTransport,
    set: &ReplicaSet,
    reachable: &[NodeId],
    proposal: &Proposal,
    view: &Fold<ReservationFold>,
) -> Round {
    let mut witness = QuorumWitness::new(set);
    let mut round = Round::default();
    for (replica, vote) in quorum.solicit(reachable, proposal, view).await {
        match vote {
            Vote::Ack => {
                if witness.record_ack(replica) {
                    round.acked.push(replica);
                }
            }
            Vote::Refuse { highest } => {
                round.refused += usize::from(set.contains(replica));
                round.highest = round.highest.max(highest);
            }
        }
    }
    round
}

/// Commit an island the claimant has just reserved, at its next
/// generation, and once more above the highest term a refusing replica
/// reported (GANG-07's recovery path). Returns the outcome with the epoch
/// of the last attempt and the time just before it.
///
/// If nothing was committed, the reservation is given back in the
/// claimant's fold: otherwise it would block the island for its whole
/// life while nobody holds it. `reachable` is read before each attempt.
pub(crate) async fn commit_reserved(
    claimant: &mut Claimant<'_>,
    quorum: &dyn QuorumTransport,
    set: &ReplicaSet,
    reachable: impl Fn() -> Vec<NodeId>,
    island: IslandId,
    job_id: JobId,
    authority: &SignedAnnouncement<ReservationAnnouncement>,
) -> Result<(ActiveCommitOutcome, Epoch, tokio::time::Instant), ClaimError> {
    let mut retried = false;
    loop {
        let epoch = claimant.next_gen();
        let started = tokio::time::Instant::now();
        let outcome = commit_active(
            claimant,
            quorum,
            set,
            &reachable(),
            CommitRequest {
                island,
                job_id,
                epoch,
                authority,
            },
        )
        .await;
        match &outcome {
            Ok(ActiveCommitOutcome::Committed) => {}
            Ok(ActiveCommitOutcome::NoQuorum { highest, .. })
                if (epoch..epoch_limit(current_timestamp_micros())).contains(highest)
                    && !retried =>
            {
                claimant.advance_past(*highest);
                retried = true;
                continue;
            }
            // Best effort: `Lost` if a takeover already has it, and what
            // is not released lapses with the reservation.
            _ => {
                let generation = claimant.next_gen();
                let _ = release_island(
                    claimant.reservations,
                    claimant.keypair,
                    claimant.node_id,
                    generation,
                    island,
                );
            }
        }
        return Ok((outcome?, epoch, started));
    }
}

/// Attempt the partition-safe `→ Active` commit for one island.
///
/// `reachable` is the subset of `set` the proposer can currently
/// solicit (the proposer's side of a partition; pass all of `set`
/// when fully connected). Each reachable replica votes on the proposal
/// ([`replica_vote`]); on a strict-majority quorum the `Active` is
/// applied to the claimant's reservation fold and
/// [`ActiveCommitOutcome::Committed`] is returned. Otherwise nothing is
/// applied, the island stays `Reserved`, and the replicas that did ack
/// are told to drop the proposal.
///
/// The epoch **rides the reservation `generation`** (locked decision
/// 3): the `Active` announcement is signed at `generation = epoch`,
/// so a leadership term and the fold's anti-reorder counter are one
/// and the same number. The proposer must therefore have reserved the
/// island at a generation strictly below `epoch`.
pub async fn commit_active(
    claimant: &Claimant<'_>,
    quorum: &dyn QuorumTransport,
    set: &ReplicaSet,
    reachable: &[NodeId],
    request: CommitRequest<'_>,
) -> Result<ActiveCommitOutcome, ClaimError> {
    let CommitRequest {
        island,
        job_id,
        epoch,
        authority,
    } = request;
    // The acquisition is the epoch it is first committed at.
    let proposal = Proposal {
        ballot: Ballot {
            island,
            epoch,
            holder: claimant.node_id,
            acquisition: epoch,
        },
        authority: authority.clone(),
        proposer: claimant.keypair.entity_id().clone(),
    };
    let Round {
        acked,
        refused,
        highest,
    } = vote_round(quorum, set, reachable, &proposal, claimant.reservations).await;
    if !set.has_quorum(acked.len()) {
        // The replicas that did ack hold this proposal; release them so
        // a failed commit blocks nobody for a lease.
        quorum.withdraw(&acked, &proposal.ballot);
        return Ok(ActiveCommitOutcome::NoQuorum {
            acks: acked.len(),
            needed: set.quorum_threshold(),
            refused,
            highest,
        });
    }

    // Quorum reached → apply the Active (epoch rides the generation).
    let applied = activate_announcement(
        claimant.keypair,
        claimant.node_id,
        epoch,
        island,
        job_id,
        epoch,
    )
    .map_err(ClaimError::from)
    .and_then(|ann| Ok(claimant.reservations.apply(ann)?));
    match applied {
        Ok(ApplyOutcome::Inserted | ApplyOutcome::Replaced) => Ok(ActiveCommitOutcome::Committed),
        // We gathered a quorum but no longer hold the Reserved — a
        // takeover landed first. No compute starts, and the replicas
        // drop the proposal they acked.
        Ok(ApplyOutcome::Rejected) => {
            quorum.withdraw(&acked, &proposal.ballot);
            Ok(ActiveCommitOutcome::LostReservation)
        }
        // Signing or applying the Active failed: nothing was committed,
        // so the replicas that acked must not hold the island for a
        // lease either.
        Err(err) => {
            quorum.withdraw(&acked, &proposal.ballot);
            Err(err)
        }
    }
}

/// Renew a committed acquisition through its replicas: the same proposal,
/// re-acked. Returns whether a strict majority of `set` acked within this
/// round.
///
/// For an owner that stops its work on the first `false`.
/// [`ExclusiveIsland`](super::ExclusiveIsland) and the workflow layer's
/// `ClaimGuard` ask again instead, for as long as the replicas that acked
/// the last good renewal are sure to hold the island for them
/// ([`renewal`](super::renewal)). A replica that still holds the proposal
/// renews it without re-proving authority; one that does not must be shown
/// the original authority again.
///
/// A renewal short of a majority withdraws the ballot from the replicas
/// that acked it: the owner stops on `false`, so those partial leases
/// would otherwise block a successor for a lease on behalf of nobody.
pub async fn renew_through_quorum(
    quorum: &dyn QuorumTransport,
    set: &ReplicaSet,
    reachable: &[NodeId],
    proposal: &Proposal,
    view: &Fold<ReservationFold>,
) -> bool {
    let round = vote_round(quorum, set, reachable, proposal, view).await;
    if set.has_quorum(round.acked.len()) {
        return true;
    }
    quorum.withdraw(&round.acked, &proposal.ballot);
    false
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::adapter::net::behavior::fold::ReservationQuery;
    use crate::adapter::net::behavior::gang::claim::reserve_announcement;
    use crate::adapter::net::behavior::gang::reserve_island_signed;
    use crate::adapter::net::identity::EntityKeypair;

    fn new_reservations() -> Fold<ReservationFold> {
        Fold::with_sweep_interval(Duration::ZERO)
    }

    fn fresh() -> u64 {
        current_timestamp_micros() + 60_000_000
    }

    fn state_of(fold: &Fold<ReservationFold>, island: IslandId) -> ReservationState {
        fold.query(ReservationQuery::State(island))[0].1.clone()
    }

    /// The pre-transport call shape, over an in-process cohort: the votes
    /// of a [`ReplicaCohort`] are ready at once, so the commit completes
    /// on its first poll.
    #[allow(clippy::too_many_arguments)]
    fn commit_active(
        claimant: &Claimant<'_>,
        cohort: &mut ReplicaCohort,
        set: &ReplicaSet,
        reachable: &[NodeId],
        island: IslandId,
        job_id: JobId,
        epoch: Epoch,
        authority: &SignedAnnouncement<ReservationAnnouncement>,
    ) -> Result<ActiveCommitOutcome, ClaimError> {
        use futures::FutureExt;
        let quorum = parking_lot::Mutex::new(std::mem::replace(cohort, ReplicaCohort::new(&[])));
        let outcome = super::commit_active(
            claimant,
            &quorum,
            set,
            reachable,
            CommitRequest {
                island,
                job_id,
                epoch,
                authority,
            },
        )
        .now_or_never()
        .expect("in-process votes are ready at once");
        *cohort = quorum.into_inner();
        outcome
    }

    /// Reserve `island` for `kp` at `generation` in `fold`, returning
    /// the signed reserve: the authority a proposal carries.
    fn reserve(
        fold: &Fold<ReservationFold>,
        kp: &EntityKeypair,
        generation: u64,
        island: IslandId,
    ) -> SignedAnnouncement<ReservationAnnouncement> {
        let node = kp.entity_id().node_id();
        let (outcome, authority) =
            reserve_island_signed(fold, kp, node, generation, island, fresh()).unwrap();
        assert_eq!(outcome, super::super::ClaimOutcome::Won);
        authority
    }

    /// A signed reserve that was never applied anywhere: what a node
    /// that does not hold the island can still sign.
    fn unapplied_reserve(
        kp: &EntityKeypair,
        generation: u64,
        island: IslandId,
    ) -> SignedAnnouncement<ReservationAnnouncement> {
        reserve_announcement(kp, kp.entity_id().node_id(), generation, island, fresh()).unwrap()
    }

    /// Quorum side: a leader holding the Reserved commits Active when
    /// a strict majority is reachable.
    #[test]
    fn quorum_side_commits_and_applies_active() {
        let fold = new_reservations();
        let set = ReplicaSet::new([1, 2, 3, 4, 5]);
        let mut cohort = ReplicaCohort::new(set.members());
        let leader = EntityKeypair::generate();
        let ln = leader.entity_id().node_id();

        // Leader reserves at gen 1, then commits Active at epoch 2.
        let authority = reserve(&fold, &leader, 1, 0xA0);
        let claimant = Claimant::new(&fold, &leader, ln);
        let out = commit_active(
            &claimant,
            &mut cohort,
            &set,
            &[1, 2, 3], // majority reachable
            0xA0,
            7, // job
            2, // epoch (> reserve gen 1)
            &authority,
        )
        .unwrap();
        assert_eq!(out, ActiveCommitOutcome::Committed);
        assert!(matches!(
            state_of(&fold, 0xA0),
            ReservationState::Activated { job_id: 7, holder, acquisition: 2 } if holder == ln
        ));
    }

    /// Brutal test #3 (plan Phase D): split an island's replica set;
    /// both sides attempt `→ Active`; at MOST one side ever reaches
    /// Active; the minority side never starts compute.
    #[test]
    fn partition_split_lets_at_most_one_side_commit_active() {
        let fold = new_reservations();
        let set = ReplicaSet::new([1, 2, 3, 4, 5]);
        let mut cohort = ReplicaCohort::new(set.members());

        // Leader A holds the Reserved (it won the gang claim).
        let a = EntityKeypair::generate();
        let an = a.entity_id().node_id();
        let authority_a = reserve(&fold, &a, 1, 0xA0);
        let claimant_a = Claimant::new(&fold, &a, an);

        // Split 3 | 2. A is on the majority side {1,2,3}.
        let majority = commit_active(
            &claimant_a,
            &mut cohort,
            &set,
            &[1, 2, 3],
            0xA0,
            7,
            2,
            &authority_a,
        )
        .unwrap();
        assert_eq!(majority, ActiveCommitOutcome::Committed);

        // A would-be competing leader B on the minority side {4,5}
        // cannot gather a quorum → never starts compute.
        let b = EntityKeypair::generate();
        let bn = b.entity_id().node_id();
        let claimant_b = Claimant::new(&fold, &b, bn);
        let minority = commit_active(
            &claimant_b,
            &mut cohort,
            &set,
            &[4, 5],
            0xA0,
            9,
            3,
            &unapplied_reserve(&b, 1, 0xA0),
        )
        .unwrap();
        assert!(
            matches!(minority, ActiveCommitOutcome::NoQuorum { needed: 3, .. }),
            "minority side must never reach Active: {minority:?}",
        );

        // After heal: exactly one Active exists, held by A.
        assert!(matches!(
            state_of(&fold, 0xA0),
            ReservationState::Activated { holder, .. } if holder == an
        ));
    }

    /// Brutal test #3, fence half: after a leadership change, a stale
    /// ex-leader's late `Active` (at its old, superseded epoch) is
    /// refused by every replica that already witnessed the newer
    /// term — even with a full majority reachable.
    #[test]
    fn stale_ex_leader_active_is_fenced_even_with_a_majority_reachable() {
        let fold = new_reservations();
        let set = ReplicaSet::new([1, 2, 3]);
        let mut cohort = ReplicaCohort::new(set.members());

        let n = EntityKeypair::generate();
        let nn = n.entity_id().node_id();
        let authority_n = reserve(&fold, &n, 1, 0xA0);
        let claimant_n = Claimant::new(&fold, &n, nn);
        assert_eq!(
            commit_active(
                &claimant_n,
                &mut cohort,
                &set,
                &[1, 2, 3],
                0xA0,
                1,
                5,
                &authority_n
            )
            .unwrap(),
            ActiveCommitOutcome::Committed,
        );
        for r in [1, 2, 3] {
            assert_eq!(cohort.highest_witnessed(r, 0xA0), 5);
        }

        let o = EntityKeypair::generate();
        let on = o.entity_id().node_id();
        let claimant_o = Claimant::new(&fold, &o, on);
        let stale = commit_active(
            &claimant_o,
            &mut cohort,
            &set,
            &[1, 2, 3],
            0xA0,
            2,
            4,
            &unapplied_reserve(&o, 1, 0xA0),
        )
        .unwrap();
        assert_eq!(
            stale,
            ActiveCommitOutcome::NoQuorum {
                acks: 0,
                needed: 2,
                refused: 3,
                highest: 5
            },
            "stale ex-leader's epoch-4 Active refused at every replica",
        );
        assert!(matches!(
            state_of(&fold, 0xA0),
            ReservationState::Activated { holder, .. } if holder == nn
        ));
    }

    /// A proposer picks its epoch, and nobody gets below it again: one near
    /// the top of the range would close the island to everybody else for
    /// good. It is refused, also in a renewal, and moves nothing.
    #[test]
    fn an_epoch_far_ahead_of_the_clock_is_refused() {
        let fold = new_reservations();
        let a = EntityKeypair::generate();
        let mut fence = FenceLedger::new();
        let now = Instant::now();
        let propose = |epoch, acquisition| Proposal {
            ballot: Ballot {
                island: 0xA0,
                epoch,
                holder: a.entity_id().node_id(),
                acquisition,
            },
            authority: unapplied_reserve(&a, 1, 0xA0),
            proposer: a.entity_id().clone(),
        };
        let epoch = crate::adapter::net::behavior::gang::claim::fresh_start_generation();
        let ahead = propose(u64::MAX, u64::MAX);
        assert_eq!(
            replica_vote(&mut fence, &ahead, &fold, now),
            Vote::Refuse { highest: 0 }
        );
        let held = propose(epoch, epoch);
        assert_eq!(replica_vote(&mut fence, &held, &fold, now), Vote::Ack);
        let raised = propose(u64::MAX, epoch);
        assert_eq!(
            replica_vote(&mut fence, &raised, &fold, now),
            Vote::Refuse { highest: epoch }
        );
        assert_eq!(replica_vote(&mut fence, &held, &fold, now), Vote::Ack);
    }

    /// Quorum reached but the fold refuses the `Active` (here, the
    /// holder's reservation moved past the generation the proposal was
    /// signed for) → `LostReservation`, no Active, and the replicas
    /// drop the proposal they acked rather than blocking the island for
    /// a lease.
    #[test]
    fn quorum_but_lost_reservation_withdraws_the_proposal() {
        let fold = new_reservations();
        let set = ReplicaSet::new([1, 2, 3]);
        let mut cohort = ReplicaCohort::new(set.members());
        let a = EntityKeypair::generate();
        let an = a.entity_id().node_id();
        let authority = reserve(&fold, &a, 1, 0xA0);
        // A extends its reservation at generation 5, the proposal's own:
        // not past the acquisition, so the votes still ack, but the
        // `Active` signed at 5 is refused by the fold's anti-reorder. (An
        // extension at a later generation makes the authority stale, and
        // the votes refuse it: see
        // `a_released_acquisitions_reservation_carries_no_authority`.)
        reserve(&fold, &a, 5, 0xA0);

        let claimant_a = Claimant::new(&fold, &a, an);
        let out = commit_active(
            &claimant_a,
            &mut cohort,
            &set,
            &[1, 2, 3],
            0xA0,
            7,
            5,
            &authority,
        )
        .unwrap();
        assert_eq!(out, ActiveCommitOutcome::LostReservation);
        assert!(matches!(
            state_of(&fold, 0xA0),
            ReservationState::Reserved { holder, .. } if holder == an
        ));

        // The withdrawn proposal blocks nobody: A's next proposal, a
        // different acquisition, is acked at once.
        let authority = reserve(&fold, &a, 11, 0xA0);
        assert_eq!(
            commit_active(
                &claimant_a,
                &mut cohort,
                &set,
                &[1, 2, 3],
                0xA0,
                7,
                12,
                &authority
            )
            .unwrap(),
            ActiveCommitOutcome::Committed
        );
    }

    /// BUG_AUDIT_2026_11_14 GANG-10: two nodes whose views of the
    /// reservation fold diverged each hold `Reserved` for one island and
    /// propose it to the same replicas. At most one commits, at an
    /// equal epoch and at a higher one. Before the fix the replicas
    /// voted on `(island, epoch)` alone, and both committed.
    #[test]
    fn diverged_views_cannot_both_commit_one_island() {
        let view_a = new_reservations();
        let view_b = new_reservations();
        let set = ReplicaSet::new([1, 2, 3]);
        let mut cohort = ReplicaCohort::new(set.members());
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let authority_a = reserve(&view_a, &a, 1, 0xA0);
        let authority_b = reserve(&view_b, &b, 1, 0xA0);
        let claimant_a = Claimant::new(&view_a, &a, a.entity_id().node_id());
        let claimant_b = Claimant::new(&view_b, &b, b.entity_id().node_id());

        assert_eq!(
            commit_active(
                &claimant_a,
                &mut cohort,
                &set,
                &[1, 2, 3],
                0xA0,
                7,
                2,
                &authority_a
            )
            .unwrap(),
            ActiveCommitOutcome::Committed
        );
        for epoch in [2, 3] {
            let out = commit_active(
                &claimant_b,
                &mut cohort,
                &set,
                &[1, 2, 3],
                0xA0,
                9,
                epoch,
                &authority_b,
            )
            .unwrap();
            assert!(
                matches!(out, ActiveCommitOutcome::NoQuorum { acks: 0, .. }),
                "a second proposal at epoch {epoch} must not commit: {out:?}"
            );
        }
        assert!(view_b
            .query(ReservationQuery::State(0xA0))
            .first()
            .is_some_and(|(_, s)| matches!(s, ReservationState::Reserved { .. })));
    }

    /// BUG_AUDIT_2026_11_14 GANG-07: a non-holder's very high proposal
    /// is refused before any fence moves, so the rightful holder then
    /// commits at its ordinary epoch. Before the fix the non-holder's
    /// votes advanced every fence to its epoch before the fold refused
    /// it, and the holder's next commit got `NoQuorum`.
    #[test]
    fn a_non_holders_proposal_moves_no_fence() {
        let fold = new_reservations();
        let set = ReplicaSet::new([1, 2, 3]);
        let mut cohort = ReplicaCohort::new(set.members());
        let a = EntityKeypair::generate();
        let b = EntityKeypair::generate();
        let authority_a = reserve(&fold, &a, 1, 0xA0);

        let claimant_b = Claimant::new(&fold, &b, b.entity_id().node_id());
        let out = commit_active(
            &claimant_b,
            &mut cohort,
            &set,
            &[1, 2, 3],
            0xA0,
            9,
            1_000_000,
            &unapplied_reserve(&b, 1, 0xA0),
        )
        .unwrap();
        assert!(matches!(out, ActiveCommitOutcome::NoQuorum { acks: 0, .. }));
        for r in [1, 2, 3] {
            assert_eq!(cohort.highest_witnessed(r, 0xA0), 0, "no fence moved");
        }

        let claimant_a = Claimant::new(&fold, &a, a.entity_id().node_id());
        assert_eq!(
            commit_active(
                &claimant_a,
                &mut cohort,
                &set,
                &[1, 2, 3],
                0xA0,
                7,
                2,
                &authority_a
            )
            .unwrap(),
            ActiveCommitOutcome::Committed,
            "the holder commits at its ordinary epoch"
        );
    }

    /// A proposal whose authority is forged (signed by someone other
    /// than its claimed holder), expired, or signed at the proposed
    /// epoch or later carries no authority.
    #[test]
    fn a_proposal_without_valid_authority_is_refused() {
        let fold = new_reservations();
        let a = EntityKeypair::generate();
        let an = a.entity_id().node_id();
        let authority = reserve(&fold, &a, 1, 0xA0);
        let proposal = |authority: SignedAnnouncement<ReservationAnnouncement>,
                        proposer: &EntityKeypair,
                        epoch: Epoch| Proposal {
            ballot: Ballot {
                island: 0xA0,
                epoch,
                holder: an,
                acquisition: epoch,
            },
            authority,
            proposer: proposer.entity_id().clone(),
        };
        let now = current_timestamp_micros();
        assert!(proposal_has_authority(
            &proposal(authority.clone(), &a, 2),
            &fold,
            now
        ));
        let other = EntityKeypair::generate();
        assert!(
            !proposal_has_authority(&proposal(authority.clone(), &other, 2), &fold, now),
            "another identity cannot propose for the holder"
        );
        assert!(
            !proposal_has_authority(&proposal(authority.clone(), &a, 1), &fold, now),
            "the epoch must be above the authority's generation"
        );
        assert!(
            !proposal_has_authority(&proposal(authority, &a, 2), &fold, fresh() + 1),
            "an expired reserve is no authority"
        );
    }

    /// A reservation its holder has moved past is no authority, however
    /// long it has left. Before the fix a delayed `Propose` for a released
    /// acquisition still carried an unexpired reserve, the view showed
    /// no live holder, and the island was re-acquired with no reservation
    /// behind it.
    #[test]
    fn a_released_acquisitions_reservation_carries_no_authority() {
        use super::super::{activate_island, release_acquisition, ClaimOutcome};
        let fold = new_reservations();
        let a = EntityKeypair::generate();
        let an = a.entity_id().node_id();
        let authority = reserve(&fold, &a, 1, 0xA0);
        let proposal = Proposal {
            ballot: Ballot {
                island: 0xA0,
                epoch: 2,
                holder: an,
                acquisition: 2,
            },
            authority,
            proposer: a.entity_id().clone(),
        };
        let now = current_timestamp_micros();

        assert_eq!(
            activate_island(&fold, &a, an, 2, 0xA0, 7).unwrap(),
            ClaimOutcome::Won
        );
        assert!(
            proposal_has_authority(&proposal, &fold, now),
            "while the acquisition runs, its reservation still proves it"
        );
        assert_eq!(
            release_acquisition(&fold, &a, an, 3, 0xA0, 2).unwrap(),
            ClaimOutcome::Won
        );
        assert!(
            !proposal_has_authority(&proposal, &fold, now),
            "once released, the old reservation is stale"
        );
    }

    /// Only the holder renews its ballot. Before the fix the renewal path
    /// skipped every identity check, so any session peer could re-ack a
    /// live ballot it did not hold and keep a dead holder's lease alive.
    #[test]
    fn a_peer_cannot_renew_a_ballot_it_does_not_hold() {
        let fold = new_reservations();
        let a = EntityKeypair::generate();
        let an = a.entity_id().node_id();
        let ballot = Ballot {
            island: 0xA0,
            epoch: 2,
            holder: an,
            acquisition: 2,
        };
        let mut fence = FenceLedger::new();
        let now = Instant::now();
        let by = |proposer: &EntityKeypair| Proposal {
            ballot,
            authority: reserve_announcement(&a, an, 1, 0xA0, fresh()).unwrap(),
            proposer: proposer.entity_id().clone(),
        };
        assert_eq!(replica_vote(&mut fence, &by(&a), &fold, now), Vote::Ack);
        assert_eq!(
            replica_vote(&mut fence, &by(&a), &fold, now),
            Vote::Ack,
            "the holder renews"
        );
        let other = EntityKeypair::generate();
        assert!(
            matches!(
                replica_vote(&mut fence, &by(&other), &fold, now),
                Vote::Refuse { .. }
            ),
            "another peer cannot renew the holder's ballot"
        );
    }
}
