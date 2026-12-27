//! An island held by one node at a time, for a caller that has no
//! workflow (`docs/internal/plans/EXCLUSIVE_ISLAND_CLAIM_PLAN.md`).
//!
//! [`MeshNode::claim_island_exclusive`] reserves an island, commits it
//! through its voters (`commit_reserved`) and returns an
//! [`ExclusiveIsland`]. A task of its own renews the claim, so the caller
//! never does. The votes, the fences and the frames are those of
//! [`active`](super::active) and [`quorum_wire`](super::quorum_wire).
//!
//! # The clock of a claim
//!
//! A voter that acked holds the island for its holder for
//! [`ACTIVE_LEASE`] (30 s) from then. The holder counts from *before* it
//! asked, and only [`EXCLUSIVE_HOLD`] (20 s). So it stops counting on the
//! island at least 10 s before a majority can give it to another, as long
//! as its clock and the voters' run at the same speed. Those 10 s are for
//! the job to stop in.
//!
//! A renewal is due every 10 s. Votes are single datagrams, so a round
//! without a majority is no proof of anything, and is repeated until the
//! 20 s are over. Nothing is withdrawn meanwhile, unlike in
//! [`renew_through_quorum`](super::renew_through_quorum): a voter that has
//! dropped the ballot could vote for another while the job still runs. A
//! majority of refusals does end the claim at once: those voters no longer
//! hold the island for this node.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::sync::{oneshot, watch};
use tokio::time::Instant;

use crate::adapter::net::behavior::fold::{
    IslandId, NodeId, ReservationAnnouncement, SignedAnnouncement,
};
use crate::adapter::net::{current_timestamp_micros, MeshNode};

use super::active::{commit_reserved, vote_round, ActiveCommitOutcome, Proposal, Round};
use super::claim::{
    epoch_limit, fresh_start_generation, release_acquisition, renew_active_island,
    reserve_announcement, reserve_island_signed, ClaimError, ClaimOutcome, Claimant,
    ACTIVE_RENEW_INTERVAL, GENERATION_BLOCK,
};
use super::quorum::{Ballot, Epoch, ReplicaSet, ACTIVE_LEASE};
use super::MatchCriteria;

/// How long a holder counts on an island after it asked for the votes that
/// a majority gave: 10 s less than the voters hold it for
/// ([`ACTIVE_LEASE`]). A holder that is cut off knows within this time.
pub const EXCLUSIVE_HOLD: Duration = Duration::from_secs(20);
const _: () = assert!(EXCLUSIVE_HOLD.as_secs() + 10 <= ACTIVE_LEASE.as_secs());

/// The pause before a renewal round without a majority is repeated.
const RETRY_PAUSE: Duration = Duration::from_millis(500);

/// How many rounds in a row a voter that refuses is asked soon again, before
/// the next regular renewal.
const ASK_AGAIN: u32 = 10;

/// How far ahead of the others a holder goes on after a voter refused, in
/// terms: a second of the clock that they take theirs from.
const LEAD: Epoch = 1_000_000 * GENERATION_BLOCK;

/// How far a holder stays below the highest term that voters accept. The
/// voters measure that by their own clocks, which may be behind by this much.
const TERM_MARGIN: Epoch = 60 * 60 * 1_000_000 * GENERATION_BLOCK;

/// The term to ask at after a voter refused `term` and reported `highest`:
/// above both and above the clock, as others take their terms from the clock
/// or go one above the highest they know. `None`: keep `term`. Above the limit
/// all voters would refuse, also those that hold the claim, and anyone can
/// bring a restarted voter close to it.
fn raised_term(term: Epoch, highest: Epoch, now_us: u64) -> Option<Epoch> {
    let clock = now_us.saturating_mul(GENERATION_BLOCK);
    let raised = term.max(highest).max(clock).saturating_add(LEAD);
    let limit = epoch_limit(now_us).saturating_sub(TERM_MARGIN);
    (raised <= limit).then_some(raised)
}

/// How far ahead the deadline of the signed reservation is that a proposal
/// carries. It is signed anew for every round, so it has to cover one trip
/// and the difference between two wall clocks.
const AUTHORITY_US: u64 = 60_000_000;

/// The job id in the `Activated` entry. The entry serves this node's own
/// readers, and a claim of this kind has no job.
const NO_JOB: u64 = 0;

/// Why an exclusive claim could not be decided.
#[derive(Debug)]
pub enum ExclusiveClaimError {
    /// Too few voters of `island` answered. Whether another node holds it
    /// is not known. A voter that has just started answers nobody for 30 s.
    TooFewVoters {
        /// The first island for which that was so.
        island: IslandId,
        /// The voters that answered.
        answered: usize,
        /// The votes that a majority needs.
        needed: usize,
    },
    /// The node was shut down.
    Shutdown,
    /// The claim could not be signed or applied on this node.
    Claim(ClaimError),
}

impl std::fmt::Display for ExclusiveClaimError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooFewVoters {
                island,
                answered,
                needed,
            } => write!(
                f,
                "island {island:#x}: {answered} voters answered, a majority needs {needed}"
            ),
            Self::Shutdown => f.write_str("the node was shut down"),
            Self::Claim(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for ExclusiveClaimError {}

impl From<ClaimError> for ExclusiveClaimError {
    fn from(e: ClaimError) -> Self {
        Self::Claim(e)
    }
}

/// The island is no longer held by this node alone. Whatever runs on it has
/// to stop now: another node may get it in 10 s.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "work on the island has to stop"]
pub struct ClaimLost {
    /// The island that was held.
    pub island: IslandId,
    /// What ended the claim.
    pub reason: LossReason,
}

/// What ended an exclusive claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LossReason {
    /// No majority of the voters answered for [`EXCLUSIVE_HOLD`], or this
    /// process did not run for that long.
    NoMajority,
    /// A majority of the voters answered that they do not hold the island
    /// for this node any more.
    Refused,
    /// The node was shut down.
    Shutdown,
    /// The claim was released or dropped. Only a [`ClaimWatch`] that
    /// outlives its claim reports this.
    Released,
}

impl std::fmt::Display for ClaimLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let why = match self.reason {
            LossReason::NoMajority => "no majority of its voters answered in time",
            LossReason::Refused => "a majority of its voters refused to renew it",
            LossReason::Shutdown => "the node was shut down",
            LossReason::Released => "it was released",
        };
        write!(
            f,
            "exclusive claim of island {:#x} lost: {why}",
            self.island
        )
    }
}

impl std::error::Error for ClaimLost {}

/// What the renewing task tells the guard.
#[derive(Debug, Clone, Copy)]
enum Hold {
    Until(Instant),
    Lost(LossReason),
}

/// An island that this node holds and no other does, until the claim is
/// released, dropped or lost.
///
/// It renews itself. Run the work with [`run`](Self::run), which stops it
/// when the claim is lost, or watch [`lost`](Self::lost), or ask
/// [`check`](Self::check) before each step of blocking work.
///
/// # What is not guaranteed
///
/// The claim keeps others from *holding* the island. It cannot take back
/// what this node has already set going:
///
/// - A process that is paused, or a thread that blocks, learns of a loss
///   only when it runs again. `run` never polls the job after that, but a
///   request sent before the pause can arrive after it.
/// - On a machine that was suspended the clock may have stood still
///   (Linux), and up to 20 s pass before the loss is noticed.
/// - Work that the job spawned elsewhere (a task, a thread, a process) has
///   to be stopped by the job, when it is dropped.
/// - Every node has to name the same voters. Two nodes with different ones
///   can both win.
///
/// Where that matters, hand [`fencing_token`](Self::fencing_token) to the
/// resource with every request, and let it refuse a token lower than the
/// highest it has seen.
#[must_use = "dropping an ExclusiveIsland releases the island"]
#[derive(Debug)]
pub struct ExclusiveIsland {
    token: u64,
    watch: ClaimWatch,
    /// Dropping it ends the renewing task, which releases the island.
    stop: oneshot::Sender<()>,
    released: oneshot::Receiver<Result<(), ClaimLost>>,
}

/// Watches an [`ExclusiveIsland`] from elsewhere, for instance from a thread
/// that does blocking work. It does not hold the claim.
#[derive(Debug, Clone)]
pub struct ClaimWatch {
    island: IslandId,
    state: watch::Receiver<Hold>,
}

impl ClaimWatch {
    /// See [`ExclusiveIsland::check`]. A released claim is lost as well.
    pub fn check(&self) -> Result<(), ClaimLost> {
        let reason = match *self.state.borrow() {
            Hold::Until(until) if Instant::now() < until => return Ok(()),
            Hold::Until(_) => LossReason::NoMajority,
            Hold::Lost(reason) => reason,
        };
        Err(ClaimLost {
            island: self.island,
            reason,
        })
    }

    /// Wait until the claim is lost or released.
    pub async fn lost(&self) -> ClaimLost {
        let mut state = self.state.clone();
        loop {
            if let Err(lost) = self.check() {
                return lost;
            }
            let Hold::Until(until) = *state.borrow_and_update() else {
                continue;
            };
            tokio::select! {
                changed = state.changed() => if changed.is_err() {
                    tokio::time::sleep_until(until).await;
                },
                () = tokio::time::sleep_until(until) => {}
            }
        }
    }
}

impl ExclusiveIsland {
    /// The island held.
    pub fn island(&self) -> IslandId {
        self.watch.island
    }

    /// A [`check`](Self::check) and [`lost`](Self::lost) for other threads and
    /// tasks. It does not keep the claim.
    pub fn watch(&self) -> ClaimWatch {
        self.watch.clone()
    }

    /// A number that is higher for every later holder of the island, on
    /// whatever node, and stays the same for this claim.
    ///
    /// The voters see to that while they run. A voter that restarts
    /// forgets, and then the wall clocks of the claimants do, which have to
    /// agree within 20 s.
    pub fn fencing_token(&self) -> u64 {
        self.token
    }

    /// Whether the island is still held, as of now. Needs no runtime: for
    /// blocking work, between its steps.
    pub fn check(&self) -> Result<(), ClaimLost> {
        self.watch.check()
    }

    /// Wait until the claim is lost.
    pub async fn lost(&self) -> ClaimLost {
        self.watch.lost().await
    }

    /// Run `job` while the island is held.
    ///
    /// `Ok` says that the island was held until the job was done. When the
    /// claim is lost, `job` is dropped before this returns [`ClaimLost`],
    /// and it is not polled once its time is over. Its output is not
    /// returned if the claim was lost while the job's last step ran.
    ///
    /// The claim is still held after `Ok`: run the next job, or release it.
    pub async fn run<F: Future>(&self, job: F) -> Result<F::Output, ClaimLost> {
        let mut lost = std::pin::pin!(self.lost());
        let mut job = std::pin::pin!(job);
        std::future::poll_fn(|cx| {
            // `lost` asks `check` first, whether or not its timer has fired.
            if let Err(lost) = self.check() {
                return Poll::Ready(Err(lost));
            }
            if let Poll::Ready(lost) = lost.as_mut().poll(cx) {
                return Poll::Ready(Err(lost));
            }
            job.as_mut()
                .poll(cx)
                .map(|output| self.check().map(|()| output))
        })
        .await
    }

    /// Give the island back, so that another node can have it at once.
    ///
    /// The voters are told once, by a datagram each. One that misses it
    /// frees the island within 30 s. Dropping the claim does the same in the
    /// background, on the runtime that claimed it.
    ///
    /// `Err` says that the claim had been lost before.
    pub async fn release(self) -> Result<(), ClaimLost> {
        let island = self.island();
        let Self { stop, released, .. } = self;
        drop(stop);
        released.await.unwrap_or(Err(ClaimLost {
            island,
            reason: LossReason::Shutdown,
        }))
    }
}

/// See [`MeshNode::claim_island_exclusive`].
///
/// The claim is taken by the task that will renew it, so a caller that is
/// cancelled at any point leaves nothing behind: the task finds nobody to
/// hand the island to and releases it.
pub(crate) async fn claim(
    node: Arc<MeshNode>,
    criteria: MatchCriteria,
) -> Result<Option<ExclusiveIsland>, ExclusiveClaimError> {
    let (answer, answered) = oneshot::channel();
    tokio::spawn(async move {
        let holding = match first_free(node, &criteria, &answer).await {
            Ok(Some(holding)) => holding,
            other => {
                let _ = answer.send(other.map(|_| None));
                return;
            }
        };
        let (tell, state) = watch::channel(Hold::Until(holding.committed + EXCLUSIVE_HOLD));
        let (stop, stopped) = oneshot::channel();
        let (done, released) = oneshot::channel();
        let guard = ExclusiveIsland {
            token: holding.ballot.acquisition,
            watch: ClaimWatch {
                island: holding.ballot.island,
                state,
            },
            stop,
            released,
        };
        // Nobody waits any more: the guard is dropped here, which stops
        // `keep` before its first renewal.
        let _ = answer.send(Ok(Some(guard)));
        let _ = done.send(holding.keep(tell, stopped).await);
    });
    answered.await.unwrap_or(Err(ExclusiveClaimError::Shutdown))
}

type Answer = oneshot::Sender<Result<Option<ExclusiveIsland>, ExclusiveClaimError>>;

/// Take the first of the matching islands that this node can get.
async fn first_free(
    node: Arc<MeshNode>,
    criteria: &MatchCriteria,
    answer: &Answer,
) -> Result<Option<Holding>, ExclusiveClaimError> {
    let mut undecided = None;
    for island in node.match_islands(criteria) {
        if node.is_shutdown() {
            return Err(ExclusiveClaimError::Shutdown);
        }
        if answer.is_closed() {
            return Ok(None);
        }
        // The record has expired since the match.
        let Some(voters) = node.voters_of(island) else {
            continue;
        };
        match Holding::take(&node, island, voters).await? {
            Attempt::Taken(holding) => return Ok(Some(holding)),
            Attempt::Busy => {}
            Attempt::Undecided { answered, needed } => {
                undecided.get_or_insert(ExclusiveClaimError::TooFewVoters {
                    island,
                    answered,
                    needed,
                });
                // The other islands have the same voters.
                if node.has_configured_voters() {
                    break;
                }
            }
        }
    }
    undecided.map_or(Ok(None), Err)
}

/// What came of the attempt to take one island.
enum Attempt {
    Taken(Holding),
    /// Another node, or another claim of this one, has it or is about to.
    Busy,
    Undecided {
        answered: usize,
        needed: usize,
    },
}

/// The island as this node's renewing task has it.
struct Holding {
    slot: Slot,
    voters: ReplicaSet,
    ballot: Ballot,
    /// The generation that every authority is signed at, below the epoch.
    authority_generation: u64,
    authority: SignedAnnouncement<ReservationAnnouncement>,
    /// Just before the votes of the commit were asked for.
    committed: Instant,
}

/// One claim of an island on this node at a time. Two of them would share
/// one publisher, and each could undo the other's reservation.
struct Slot {
    node: Arc<MeshNode>,
    island: IslandId,
    /// The next generation to sign at.
    generation: u64,
}

impl Slot {
    fn take(node: &Arc<MeshNode>, island: IslandId) -> Option<Self> {
        node.exclusive_islands().lock().insert(island).then(|| {
            Self {
                node: node.clone(),
                island,
                // Above what this node signed for the island before, also
                // before it was restarted.
                generation: node.reservation_generation_above(island, fresh_start_generation()),
            }
        })
    }

    fn next_generation(&mut self) -> u64 {
        let generation = self.generation;
        self.generation = generation.saturating_add(1);
        generation
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        // What `reserve_island` signs next has to be later than this claim.
        self.node
            .reservation_generation_above(self.island, self.generation);
        self.node.exclusive_islands().lock().remove(&self.island);
    }
}

impl Holding {
    async fn take(
        node: &Arc<MeshNode>,
        island: IslandId,
        voters: ReplicaSet,
    ) -> Result<Attempt, ClaimError> {
        let Some(mut slot) = Slot::take(node, island) else {
            return Ok(Attempt::Busy);
        };
        let authority_generation = slot.next_generation();
        let (outcome, authority) = reserve_island_signed(
            node.reservation_fold(),
            node.entity_keypair(),
            node.node_id(),
            authority_generation,
            island,
            current_timestamp_micros().saturating_add(AUTHORITY_US),
        )?;
        if outcome == ClaimOutcome::Lost {
            return Ok(Attempt::Busy);
        }
        let mut claimant = Claimant::with_generation(
            node.reservation_fold(),
            node.entity_keypair(),
            node.node_id(),
            slot.generation,
        );
        let committed = commit_reserved(
            &mut claimant,
            node.as_ref(),
            &voters,
            || voters.members().to_vec(),
            island,
            NO_JOB,
            &authority,
        )
        .await;
        slot.generation = claimant.generation;
        let (outcome, epoch, committed) = committed?;
        Ok(match outcome {
            ActiveCommitOutcome::Committed => Attempt::Taken(Self {
                slot,
                ballot: ballot(island, epoch, node.node_id()),
                voters,
                authority_generation,
                authority,
                committed,
            }),
            ActiveCommitOutcome::LostReservation => Attempt::Busy,
            ActiveCommitOutcome::NoQuorum {
                acks,
                needed,
                refused,
                ..
            } => {
                let answered = acks + refused;
                if answered >= needed || refused > voters.len() - needed {
                    Attempt::Busy
                } else {
                    Attempt::Undecided { answered, needed }
                }
            }
        })
    }

    /// Renew until the guard is gone, then release. After a loss, tell the
    /// guard and wait for it: only then has the work on the island ended, so
    /// the voters hear of it no earlier.
    async fn keep(
        mut self,
        tell: watch::Sender<Hold>,
        mut stopped: oneshot::Receiver<()>,
    ) -> Result<(), ClaimLost> {
        let mut guard_gone = false;
        let lost = tokio::select! {
            biased;
            _ = &mut stopped => {
                guard_gone = true;
                None
            }
            reason = self.renew_until_lost(&tell) => Some(reason),
        };
        let held_until = match *tell.borrow() {
            Hold::Until(until) => until,
            Hold::Lost(_) => Instant::now(),
        };
        let lost =
            lost.or_else(|| (Instant::now() >= held_until).then_some(LossReason::NoMajority));
        if let Some(reason) = lost {
            tell.send_replace(Hold::Lost(reason));
            if !guard_gone {
                let _ = stopped.await;
            }
        } else {
            tell.send_replace(Hold::Lost(LossReason::Released));
        }
        self.release().await;
        lost.map_or(Ok(()), |reason| {
            Err(ClaimLost {
                island: self.ballot.island,
                reason,
            })
        })
    }

    async fn renew_until_lost(&mut self, tell: &watch::Sender<Hold>) -> LossReason {
        let mut until = self.committed + EXCLUSIVE_HOLD;
        let mut next = self.committed + ACTIVE_RENEW_INTERVAL;
        // When the last vote that each voter gave was asked for.
        let mut asked: HashMap<NodeId, Instant> = HashMap::new();
        let mut asked_again = 0;
        // The highest term that a voter reported when it refused last time.
        let mut reported = None;
        loop {
            tokio::time::sleep_until(next.min(until)).await;
            if self.slot.node.is_shutdown() {
                return LossReason::Shutdown;
            }
            // A voter that has restarted forgot this claim, and may ack others
            // that ask before this one does. They get no majority, but leave
            // the voter's term above ours, and it would refuse us for good. So
            // the claim goes on at a higher term, which is the same proposal
            // to the voters that hold it.
            if let Some(term) = reported.and_then(|highest| {
                raised_term(self.ballot.epoch, highest, current_timestamp_micros())
            }) {
                self.ballot.epoch = term;
            }
            let started = Instant::now();
            // Late answers do not count, as `check` has said that the island
            // is lost.
            let round = tokio::time::timeout_at(until, self.ask()).await;
            if Instant::now() >= until {
                return LossReason::NoMajority;
            }
            let Ok(Round {
                acked,
                refused,
                highest,
            }) = round
            else {
                return LossReason::NoMajority;
            };
            if refused > self.voters.len() - self.voters.quorum_threshold() {
                return LossReason::Refused;
            }
            let majority = self.voters.has_quorum(acked.len());
            asked.extend(acked.into_iter().map(|voter| (voter, started)));
            // A majority holds the island from the oldest of its newest votes.
            let mut votes: Vec<Instant> = asked.values().copied().collect();
            votes.sort_unstable_by(|a, b| b.cmp(a));
            if let Some(&oldest) = votes.get(self.voters.quorum_threshold() - 1) {
                until = until.max(oldest + EXCLUSIVE_HOLD);
                tell.send_replace(Hold::Until(until));
            }
            if majority {
                self.refresh_entry();
            }
            reported = (refused > 0).then_some(highest);
            // The voter may hold another's ballot right now, for the moment
            // until that is withdrawn. Ask again soon, but not for ever: it can
            // have a lasting reason, such as a reservation it knows of.
            asked_again = if refused == 0 { 0 } else { asked_again + 1 };
            next = if majority && asked_again % ASK_AGAIN == 0 {
                started + ACTIVE_RENEW_INTERVAL
            } else {
                Instant::now() + RETRY_PAUSE
            };
        }
    }

    /// One round of votes, with a newly signed reservation: a voter that no
    /// longer has the ballot, after a restart for instance, asks for one
    /// that has not expired.
    async fn ask(&mut self) -> Round {
        let node = &self.slot.node;
        if let Ok(authority) = reserve_announcement(
            node.entity_keypair(),
            node.node_id(),
            self.authority_generation,
            self.ballot.island,
            current_timestamp_micros().saturating_add(AUTHORITY_US),
        ) {
            self.authority = authority;
        }
        let proposal = Proposal {
            ballot: self.ballot,
            authority: self.authority.clone(),
            proposer: node.entity_keypair().entity_id().clone(),
        };
        vote_round(
            node.as_ref(),
            &self.voters,
            self.voters.members(),
            &proposal,
            node.reservation_fold(),
        )
        .await
    }

    /// Keep the entry in this node's fold, by which its own `reserve_island`
    /// sees that the island is taken. The votes decide, not the entry.
    fn refresh_entry(&mut self) {
        let generation = self.slot.next_generation();
        let node = &self.slot.node;
        let kept = renew_active_island(
            node.reservation_fold(),
            node.entity_keypair(),
            node.node_id(),
            generation,
            self.ballot.island,
            NO_JOB,
            self.ballot.acquisition,
        );
        if !matches!(kept, Ok(ClaimOutcome::Won)) {
            tracing::debug!(
                island = self.ballot.island,
                ?kept,
                "exclusive claim: no entry"
            );
        }
    }

    async fn release(&mut self) {
        let generation = self.slot.next_generation();
        let node = &self.slot.node;
        let _ = release_acquisition(
            node.reservation_fold(),
            node.entity_keypair(),
            node.node_id(),
            generation,
            self.ballot.island,
            self.ballot.acquisition,
        );
        node.send_gang_withdraw(self.voters.members(), &self.ballot)
            .await;
    }
}

fn ballot(island: IslandId, epoch: Epoch, holder: NodeId) -> Ballot {
    Ballot {
        island,
        epoch,
        holder,
        acquisition: epoch,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A guard with nobody who renews it.
    fn guard(hold: Hold) -> (ExclusiveIsland, watch::Sender<Hold>) {
        let (tell, state) = watch::channel(hold);
        let guard = ExclusiveIsland {
            token: 1,
            watch: ClaimWatch { island: 7, state },
            stop: oneshot::channel().0,
            released: oneshot::channel().1,
        };
        (guard, tell)
    }

    fn lost(reason: LossReason) -> ClaimLost {
        ClaimLost { island: 7, reason }
    }

    /// A rival that goes one above the holder every time cannot lead it to a
    /// term that a voter refuses, not even one whose clock is an hour behind.
    #[test]
    fn a_rival_cannot_walk_a_holder_to_the_limit() {
        const HOUR_US: u64 = 60 * 60 * 1_000_000;
        let pause = RETRY_PAUSE.as_micros() as u64;
        let mut now = 1_800_000_000_000_000;
        let mut term = now * GENERATION_BLOCK;
        let (mut raised, mut kept) = (0, 0);
        for _ in 0..3 * 24 * HOUR_US / pause {
            now += pause;
            match raised_term(term, term + 1, now) {
                Some(higher) => {
                    assert!(higher > term + 1);
                    term = higher;
                    raised += 1;
                }
                None => kept += 1,
            }
            assert!(term <= epoch_limit(now - HOUR_US));
        }
        assert!(raised > 0 && kept > 0, "{raised} {kept}");
    }

    /// The hold ends by the clock, whether or not the renewing task runs.
    #[tokio::test(start_paused = true)]
    async fn a_hold_ends_by_itself() {
        let (guard, tell) = guard(Hold::Until(Instant::now() + EXCLUSIVE_HOLD));
        let started = Instant::now();
        guard.check().unwrap();
        tokio::join!(
            async { assert_eq!(guard.lost().await, lost(LossReason::NoMajority)) },
            async {
                tokio::time::sleep(Duration::from_secs(15)).await;
                tell.send_replace(Hold::Until(Instant::now() + EXCLUSIVE_HOLD));
            }
        );
        assert_eq!(started.elapsed().as_secs(), 35, "the renewal counted");
        assert_eq!(guard.check(), Err(lost(LossReason::NoMajority)));
    }

    /// The task may also be gone.
    #[tokio::test(start_paused = true)]
    async fn a_hold_ends_without_its_task() {
        let (guard, tell) = guard(Hold::Until(Instant::now() + EXCLUSIVE_HOLD));
        drop(tell);
        let started = Instant::now();
        assert_eq!(guard.lost().await, lost(LossReason::NoMajority));
        assert_eq!(started.elapsed().as_secs(), 20);
        assert_eq!(guard.release().await, Err(lost(LossReason::Shutdown)));
    }

    /// After a pause that outlasts the hold, the job is not polled again,
    /// though it was ready, and its output of a last step that took too long
    /// is not given out as done under the claim.
    #[tokio::test(start_paused = true)]
    async fn a_job_does_not_go_on_after_a_pause() {
        let until = || Hold::Until(Instant::now() + EXCLUSIVE_HOLD);
        let (held, _tell) = guard(until());
        let mut steps = 0;
        let outcome = held
            .run(async {
                steps += 1;
                tokio::time::advance(EXCLUSIVE_HOLD).await;
                steps += 1;
            })
            .await;
        assert_eq!(outcome, Err(lost(LossReason::NoMajority)));
        assert_eq!(steps, 1);

        // A blocking step, which nothing can interrupt.
        let (held, _tell) = guard(Hold::Until(Instant::now() + Duration::from_millis(20)));
        tokio::time::resume();
        let outcome = held
            .run(async { std::thread::sleep(Duration::from_millis(60)) })
            .await;
        assert_eq!(outcome, Err(lost(LossReason::NoMajority)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_loss_that_is_told_stops_the_job_at_once() {
        let (guard, tell) = guard(Hold::Until(Instant::now() + EXCLUSIVE_HOLD));
        let started = Instant::now();
        let (outcome, ()) = tokio::join!(guard.run(std::future::pending::<()>()), async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            tell.send_replace(Hold::Lost(LossReason::Refused));
        });
        assert_eq!(outcome, Err(lost(LossReason::Refused)));
        assert_eq!(started.elapsed().as_secs(), 1);
    }
}
