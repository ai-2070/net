//! How the holder of an exclusive claim keeps it: the renewal that
//! [`ExclusiveIsland`](super::ExclusiveIsland) and the workflow layer's
//! `ClaimGuard` share.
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
//! 20 s are over. Nothing is withdrawn meanwhile: a voter that has
//! dropped the ballot could vote for another while the job still runs. A
//! majority of refusals does end the claim at once: those voters no longer
//! hold the island for this node.

use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;

use crate::adapter::net::behavior::fold::{
    Fold, NodeId, ReservationAnnouncement, ReservationFold, SignedAnnouncement,
};
use crate::adapter::net::current_timestamp_micros;
use crate::adapter::net::identity::EntityKeypair;

use super::active::{vote_round, Proposal, QuorumTransport, Round};
use super::claim::{epoch_limit, reserve_announcement, ACTIVE_RENEW_INTERVAL, GENERATION_BLOCK};
use super::exclusive::LossReason;
use super::quorum::{Ballot, Epoch, ReplicaSet, ACTIVE_LEASE};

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
pub(super) const AUTHORITY_US: u64 = 60_000_000;

/// A committed claim and what is known of its votes. The caller asks for a
/// [`round`](Self::round) whenever one is [`due`](Self::due), and stops its
/// work at [`until`](Self::until).
pub(crate) struct Renewal {
    voters: ReplicaSet,
    ballot: Ballot,
    /// Signed anew for every round, at the same generation, which is below
    /// the epoch.
    authority: SignedAnnouncement<ReservationAnnouncement>,
    until: Instant,
    next: Instant,
    /// When the last vote that each voter gave was asked for.
    asked: HashMap<NodeId, Instant>,
    asked_again: u32,
    /// The highest term that a voter reported when it refused last time.
    reported: Option<Epoch>,
}

impl Renewal {
    /// `committed` is just before the votes of the commit were asked for.
    pub(crate) fn new(
        voters: ReplicaSet,
        ballot: Ballot,
        authority: SignedAnnouncement<ReservationAnnouncement>,
        committed: Instant,
    ) -> Self {
        Self {
            voters,
            ballot,
            authority,
            until: committed + EXCLUSIVE_HOLD,
            next: committed + ACTIVE_RENEW_INTERVAL,
            asked: HashMap::new(),
            asked_again: 0,
            reported: None,
        }
    }

    pub(crate) fn voters(&self) -> &ReplicaSet {
        &self.voters
    }

    /// At the term that was asked for last.
    pub(crate) fn ballot(&self) -> &Ballot {
        &self.ballot
    }

    /// Until when the island is held if no round succeeds.
    pub(crate) fn until(&self) -> Instant {
        self.until
    }

    /// When to ask for the next round.
    pub(crate) fn due(&self) -> Instant {
        self.next.min(self.until)
    }

    /// The claim is over, whatever the voters say.
    pub(crate) fn end(&mut self) {
        self.until = self.until.min(Instant::now());
    }

    /// Ask the voters among `reachable` once. `Ok` says that the island is
    /// still held, and whether for longer than before; an error is final.
    ///
    /// Can be dropped at any point: what the voters answered then does not
    /// count.
    pub(crate) async fn round(
        &mut self,
        quorum: &dyn QuorumTransport,
        reachable: &[NodeId],
        keypair: &EntityKeypair,
        view: &Fold<ReservationFold>,
    ) -> Result<bool, LossReason> {
        if Instant::now() >= self.until {
            return Err(LossReason::NoMajority);
        }
        // A voter that has restarted forgot this claim, and may ack others
        // that ask before this one does. They get no majority, but leave
        // the voter's term above ours, and it would refuse us for good. So
        // the claim goes on at a higher term, which is the same proposal
        // to the voters that hold it.
        if let Some(term) = self
            .reported
            .and_then(|highest| raised_term(self.ballot.epoch, highest, current_timestamp_micros()))
        {
            self.ballot.epoch = term;
        }
        // A voter that no longer has the ballot, after a restart for
        // instance, asks for a reservation that has not expired.
        if let Ok(authority) = reserve_announcement(
            keypair,
            self.ballot.holder,
            self.authority.generation,
            self.ballot.island,
            current_timestamp_micros().saturating_add(AUTHORITY_US),
        ) {
            self.authority = authority;
        }
        let proposal = Proposal {
            ballot: self.ballot,
            authority: self.authority.clone(),
            proposer: keypair.entity_id().clone(),
        };
        let started = Instant::now();
        // Late answers do not count, as the holder has stopped by then.
        let round = tokio::time::timeout_at(
            self.until,
            vote_round(quorum, &self.voters, reachable, &proposal, view),
        )
        .await;
        if Instant::now() >= self.until {
            return Err(LossReason::NoMajority);
        }
        let Ok(Round {
            acked,
            refused,
            highest,
        }) = round
        else {
            return Err(LossReason::NoMajority);
        };
        if refused > self.voters.len() - self.voters.quorum_threshold() {
            self.end();
            return Err(LossReason::Refused);
        }
        let majority = self.voters.has_quorum(acked.len());
        self.asked
            .extend(acked.into_iter().map(|voter| (voter, started)));
        // A majority holds the island from the oldest of its newest votes.
        let mut votes: Vec<Instant> = self.asked.values().copied().collect();
        votes.sort_unstable_by(|a, b| b.cmp(a));
        let before = self.until;
        if let Some(&oldest) = votes.get(self.voters.quorum_threshold() - 1) {
            self.until = before.max(oldest + EXCLUSIVE_HOLD);
        }
        self.reported = (refused > 0).then_some(highest);
        // The voter may hold another's ballot right now, for the moment
        // until that is withdrawn. Ask again soon, but not for ever: it can
        // have a lasting reason, such as a reservation it knows of.
        self.asked_again = if refused == 0 {
            0
        } else {
            self.asked_again + 1
        };
        self.next = if majority && self.asked_again.is_multiple_of(ASK_AGAIN) {
            started + ACTIVE_RENEW_INTERVAL
        } else {
            Instant::now() + RETRY_PAUSE
        };
        Ok(self.until > before)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
