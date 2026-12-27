//! Partition-safe `→ Active` commit (plan §6 / Phase D) — the
//! correctness bar.
//!
//! `Reserved` stays AP/optimistic: two nodes can each hold it in their
//! own view until one gives it up, with nothing spent. Only the `→ Active` edge — the one
//! that starts irreversible GPU compute — is made CP:
//!
//! ```text
//! leader may emit Active(island, job, epoch) iff
//!     majority(island.replica_set) ack the commit      // quorum witness
//! replica accepts Active iff
//!     epoch > highest epoch it has witnessed             // fence stale ex-leader
//!     (or == it, for the same proposal again)
//! ```
//!
//! The minority side of a split can't reach a majority → no `Active`
//! → no double-run; its job stays `Reserved` and the caller
//! re-queries. The epoch **rides the existing causal-chain /
//! `generation` machinery** (locked decision 3) — there is no
//! parallel Raft term; this module models the two pure predicates the
//! gate is built from (quorum + fence), which the plan's test
//! strategy pins as "pure fns, pure tests". Wiring these onto the live
//! single-leader RedEX replication + `ColocationStrict` island
//! placement is the remaining Phase D integration.
//!
//! Both predicates are deliberately leaderless and side-effect-free:
//! a quorum is a count over a known replica set, a fence is a
//! monotonic per-island epoch comparison.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use crate::adapter::net::behavior::fold::{IslandId, NodeId};

/// Leadership epoch for an island — a monotonic term number that
/// rides the causal chain / reservation `generation` (locked
/// decision 3). A higher epoch means a later leadership term; the
/// fence rejects any `Active` carrying an epoch below what a replica
/// has already witnessed.
pub type Epoch = u64;

/// The replica set backing one island's reservation chain. Pinned to
/// a single fault domain by `ColocationStrict` (plan §5) so a
/// cross-DC partition leaves the whole set — and therefore the
/// quorum — on one side, LAN-local.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaSet {
    members: Vec<NodeId>,
}

impl ReplicaSet {
    /// Build a replica set, deduping members. An empty set can never
    /// reach quorum (and a one-node set needs that one node).
    pub fn new(members: impl IntoIterator<Item = NodeId>) -> Self {
        let mut members: Vec<NodeId> = members.into_iter().collect();
        members.sort_unstable();
        members.dedup();
        Self { members }
    }

    /// Number of replicas.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Is the set empty? An empty set never reaches quorum.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// The replica node ids.
    pub fn members(&self) -> &[NodeId] {
        &self.members
    }

    /// Is `node` a member of this replica set?
    pub fn contains(&self, node: NodeId) -> bool {
        self.members.binary_search(&node).is_ok()
    }

    /// Strict-majority threshold: the minimum acks that constitute a
    /// quorum. `floor(n/2) + 1`. Undefined (and unreachable) for an
    /// empty set.
    pub fn quorum_threshold(&self) -> usize {
        self.members.len() / 2 + 1
    }

    /// Does `ack_count` distinct acks constitute a strict majority of
    /// this set? `ack_count >= quorum_threshold()`, false for an empty
    /// set. Defers to [`Self::quorum_threshold`] so "majority" has a
    /// single definition the CP gate can't drift from. The minority
    /// side of a split can never satisfy this — the whole point.
    pub fn has_quorum(&self, ack_count: usize) -> bool {
        !self.members.is_empty() && ack_count >= self.quorum_threshold()
    }
}

/// Collects the distinct replica acks for one `(island, epoch)`
/// `→ Active` commit and reports when a strict majority has been
/// witnessed. Acks from non-members and duplicate acks are ignored,
/// so a single replica can't inflate the count.
#[derive(Debug, Clone)]
pub struct QuorumWitness<'a> {
    set: &'a ReplicaSet,
    acked: HashSet<NodeId>,
}

impl<'a> QuorumWitness<'a> {
    /// Start collecting acks for a commit against `set`.
    pub fn new(set: &'a ReplicaSet) -> Self {
        Self {
            set,
            acked: HashSet::new(),
        }
    }

    /// Record an ack from `node`. Returns `true` if it counted (a
    /// member acking for the first time), `false` if it was a non-
    /// member or a duplicate.
    pub fn record_ack(&mut self, node: NodeId) -> bool {
        if !self.set.contains(node) {
            return false;
        }
        self.acked.insert(node)
    }

    /// Distinct member acks recorded so far.
    pub fn ack_count(&self) -> usize {
        self.acked.len()
    }

    /// Has a strict majority of the replica set acked? The leader may
    /// emit the `Active` only once this is `true`.
    pub fn has_quorum(&self) -> bool {
        self.set.has_quorum(self.acked.len())
    }
}

/// How long a replica holds a proposal it acked. A renewal re-acks the
/// same proposal and restarts it; once it lapses, a different proposal
/// for the island can be accepted. Equal to the reservation fold's
/// retention for an `Active` entry, so a replica never gives the island
/// to a successor while the owner's entry can still be live.
pub const ACTIVE_LEASE: std::time::Duration = std::time::Duration::from_secs(30);

/// How long a proposer waits for a replica's vote before counting it
/// absent. Several rounds have to fit between the time a renewal is due and
/// the end of the hold ([`EXCLUSIVE_HOLD`](super::EXCLUSIVE_HOLD)).
pub const ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// One proposal's identity for one island: the term it proposes, and
/// the acquisition and holder it would commit (BUG_AUDIT_2026_11_14
/// GANG-10). Two ballots are the *same proposal* when holder and
/// acquisition match: a retry or a renewal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Ballot {
    /// The island proposed.
    pub island: IslandId,
    /// The proposed term.
    pub epoch: Epoch,
    /// The node that would hold the island.
    pub holder: NodeId,
    /// The acquisition it would commit (the epoch it was first
    /// proposed at).
    pub acquisition: u64,
}

impl Ballot {
    /// The first proposal of an acquisition, which is numbered by its epoch.
    pub(crate) fn first(island: IslandId, epoch: Epoch, holder: NodeId) -> Self {
        Self {
            island,
            epoch,
            holder,
            acquisition: epoch,
        }
    }
}

/// A replica's answer to a ballot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Vote {
    /// Accepted: the replica now holds this proposal for
    /// [`ACTIVE_LEASE`].
    Ack,
    /// Refused. `highest` is the highest term the replica has witnessed
    /// for the island, so a proposer with authority can retry above it.
    Refuse {
        /// Highest epoch witnessed for the island.
        highest: Epoch,
    },
}

/// The proposal a replica accepted for one island, and until when.
#[derive(Debug, Clone, Copy)]
struct Accepted {
    holder: NodeId,
    acquisition: u64,
    expires_at: Instant,
}

/// The highest term a replica acked for one island, and the proposal it
/// acked at it: `None` once that proposal was withdrawn or is over.
#[derive(Debug, Clone, Copy)]
struct Witnessed {
    epoch: Epoch,
    proposal: Option<(NodeId, u64)>,
}

/// Per-island fence: the highest term each island has witnessed, and
/// the one proposal the replica currently holds for it.
///
/// A replica consults this before acking an `Active` commit
/// ([`Self::accept`]). It refuses an epoch below the highest it has
/// seen, which is how a stale ex-leader's late `Active` is refused. And
/// it holds **one proposal per term** (BUG_AUDIT_2026_11_14 GANG-10):
/// it used to vote on `(island, epoch)` alone, accepting an equal epoch
/// from anyone, so two proposers with diverged views of the reservation
/// fold could each be acked by a majority. A different proposal is
/// accepted only once the held one has lapsed or been released.
///
/// The ledger checks no authority: whether the proposer holds the island
/// is checked before the ledger is consulted, so a refused proposal moves
/// nothing here (GANG-07).
#[derive(Debug, Clone, Default)]
pub struct FenceLedger {
    highest: HashMap<IslandId, Witnessed>,
    accepted: HashMap<IslandId, Accepted>,
}

impl FenceLedger {
    /// A fresh ledger that has witnessed nothing (every island at
    /// epoch 0).
    pub fn new() -> Self {
        Self::default()
    }

    /// Highest epoch witnessed for `island` (0 if never seen).
    pub fn highest_witnessed(&self, island: IslandId) -> Epoch {
        self.highest.get(&island).map_or(0, |w| w.epoch)
    }

    /// Replica-side accept, as of `now`. Acks `ballot` iff its epoch is
    /// above the highest witnessed for the island, or is that epoch and
    /// this very proposal again, and the replica
    /// holds no live proposal for the island other than this one. On
    /// an ack the epoch is witnessed and the proposal held for
    /// [`ACTIVE_LEASE`] from `now`; a refusal changes nothing.
    ///
    /// So a later holder's epoch is above an earlier one's, which makes it
    /// a fencing number, and a proposal that was withdrawn does not come
    /// back with a `Propose` that arrives after the `Withdraw`.
    pub fn accept(&mut self, ballot: &Ballot, now: Instant) -> Vote {
        let highest = self.highest_witnessed(ballot.island);
        let proposal = Some((ballot.holder, ballot.acquisition));
        if let Some(seen) = self.highest.get(&ballot.island) {
            if ballot.epoch < seen.epoch
                || (ballot.epoch == seen.epoch && proposal != seen.proposal)
            {
                return Vote::Refuse { highest };
            }
        }
        if let Some(held) = self.accepted.get(&ballot.island) {
            let live = now < held.expires_at;
            let same = held.holder == ballot.holder && held.acquisition == ballot.acquisition;
            if live && !same {
                return Vote::Refuse { highest };
            }
        }
        self.highest.insert(
            ballot.island,
            Witnessed {
                epoch: ballot.epoch,
                proposal,
            },
        );
        self.accepted.insert(
            ballot.island,
            Accepted {
                holder: ballot.holder,
                acquisition: ballot.acquisition,
                expires_at: now + ACTIVE_LEASE,
            },
        );
        Vote::Ack
    }

    /// Drop the held proposal for `ballot`'s island if it is this
    /// ballot's: the proposer withdrew it (its commit was refused after
    /// the votes), or the replica saw the acquisition released. The
    /// witnessed epoch stays.
    pub fn withdraw(&mut self, ballot: &Ballot) {
        if let Some(held) = self.accepted.get(&ballot.island) {
            if held.holder == ballot.holder && held.acquisition == ballot.acquisition {
                self.clear(ballot.island);
            }
        }
    }

    /// Whether this ledger holds `ballot`'s proposal, unexpired at `now`:
    /// a renewal of a live claim.
    pub fn holds_live(&self, ballot: &Ballot, now: Instant) -> bool {
        self.accepted.get(&ballot.island).is_some_and(|held| {
            now < held.expires_at
                && held.holder == ballot.holder
                && held.acquisition == ballot.acquisition
        })
    }

    /// The proposal held for `island`, as `(holder, acquisition)`,
    /// whether or not it has lapsed.
    pub fn held(&self, island: IslandId) -> Option<(NodeId, u64)> {
        self.accepted
            .get(&island)
            .map(|held| (held.holder, held.acquisition))
    }

    /// Drop whatever proposal is held for `island`. The caller has seen
    /// the held acquisition end in the replica's own view: its holder
    /// released it, freed the island, or reserved or committed it again
    /// (`replica_vote`). An island merely shown free or held by another
    /// node is not enough, because views diverge.
    pub fn clear(&mut self, island: IslandId) {
        self.accepted.remove(&island);
        if let Some(seen) = self.highest.get_mut(&island) {
            seen.proposal = None;
        }
    }

    /// Advance the fence for `island` to at least `epoch` without
    /// holding any proposal. Test-only: sets up a replica that saw an
    /// earlier term.
    #[cfg(test)]
    pub(crate) fn witness(&mut self, island: IslandId, epoch: Epoch) {
        let epoch = epoch.max(self.highest_witnessed(island));
        self.highest.insert(
            island,
            Witnessed {
                epoch,
                proposal: None,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_majority_threshold() {
        assert_eq!(ReplicaSet::new([1, 2, 3]).quorum_threshold(), 2);
        assert_eq!(ReplicaSet::new([1, 2, 3, 4, 5]).quorum_threshold(), 3);
        assert_eq!(ReplicaSet::new([1]).quorum_threshold(), 1);
        // Even sets need a strict majority (n/2 + 1).
        assert_eq!(ReplicaSet::new([1, 2, 3, 4]).quorum_threshold(), 3);
    }

    #[test]
    fn has_quorum_is_strict_majority() {
        let set = ReplicaSet::new([1, 2, 3]);
        assert!(!set.has_quorum(1));
        assert!(set.has_quorum(2));
        assert!(set.has_quorum(3));
        // Empty set never reaches quorum.
        assert!(!ReplicaSet::new([]).has_quorum(0));
        assert!(!ReplicaSet::new([]).has_quorum(5));
    }

    #[test]
    fn witness_counts_only_distinct_members() {
        let set = ReplicaSet::new([1, 2, 3]);
        let mut w = QuorumWitness::new(&set);
        assert!(w.record_ack(1));
        assert!(!w.record_ack(1), "duplicate ack does not count");
        assert!(!w.record_ack(99), "non-member ack does not count");
        assert_eq!(w.ack_count(), 1);
        assert!(!w.has_quorum());
        assert!(w.record_ack(2));
        assert!(w.has_quorum(), "2/3 distinct members is a majority");
    }

    #[test]
    fn minority_side_of_a_split_never_reaches_quorum() {
        // 5-replica island split 2 | 3. The minority (2) side can
        // collect at most its 2 acks → no quorum → no Active → no
        // double-run. The majority (3) side reaches quorum.
        let set = ReplicaSet::new([1, 2, 3, 4, 5]);

        let mut minority = QuorumWitness::new(&set);
        minority.record_ack(1);
        minority.record_ack(2);
        assert_eq!(minority.ack_count(), 2);
        assert!(
            !minority.has_quorum(),
            "minority side must NOT be able to commit Active",
        );

        let mut majority = QuorumWitness::new(&set);
        majority.record_ack(3);
        majority.record_ack(4);
        majority.record_ack(5);
        assert!(majority.has_quorum(), "majority side commits");
    }

    fn ballot(island: IslandId, epoch: Epoch, holder: NodeId, acquisition: u64) -> Ballot {
        Ballot {
            island,
            epoch,
            holder,
            acquisition,
        }
    }

    #[test]
    fn fence_rejects_a_stale_ex_leaders_active() {
        // Replicas hold leader X's proposal at epoch 5. A stale
        // ex-leader at epoch 4 is fenced; X's own retry passes; once
        // X's lease lapses a newer term (6) from Y is accepted and
        // advances the fence, after which epoch 5 is stale.
        let mut ledger = FenceLedger::new();
        let island: IslandId = 0xA0;
        let t0 = Instant::now();

        assert_eq!(ledger.accept(&ballot(island, 5, 0x51, 5), t0), Vote::Ack);
        assert_eq!(ledger.highest_witnessed(island), 5);

        assert_eq!(
            ledger.accept(&ballot(island, 4, 0x41, 4), t0),
            Vote::Refuse { highest: 5 },
            "stale ex-leader (lower epoch) must be fenced",
        );
        assert_eq!(ledger.highest_witnessed(island), 5, "fence unchanged");
        assert_eq!(
            ledger.accept(&ballot(island, 5, 0x51, 5), t0),
            Vote::Ack,
            "the same proposal's retry passes",
        );

        let later = t0 + ACTIVE_LEASE;
        assert_eq!(
            ledger.accept(&ballot(island, 6, 0x61, 6), later),
            Vote::Ack,
            "a newer term is accepted once the held proposal lapsed"
        );
        assert_eq!(ledger.highest_witnessed(island), 6);
        assert_eq!(
            ledger.accept(&ballot(island, 5, 0x51, 5), later),
            Vote::Refuse { highest: 6 },
            "now epoch 5 is stale too"
        );
    }

    /// BUG_AUDIT_2026_11_14 GANG-10: one proposal per term. A replica
    /// holding one proposal refuses a different one at an equal epoch,
    /// and at a higher one while the held proposal is live. Before the
    /// fix the fence compared epochs only and acked both.
    #[test]
    fn a_replica_holds_one_proposal_per_island() {
        let mut ledger = FenceLedger::new();
        let island: IslandId = 0xA0;
        let t0 = Instant::now();
        assert_eq!(ledger.accept(&ballot(island, 3, 0xA, 3), t0), Vote::Ack);
        assert_eq!(
            ledger.accept(&ballot(island, 3, 0xB, 3), t0),
            Vote::Refuse { highest: 3 },
            "a different proposal at an equal epoch"
        );
        assert_eq!(
            ledger.accept(&ballot(island, 9, 0xB, 9), t0),
            Vote::Refuse { highest: 3 },
            "a different proposal at a higher epoch, while the first is live"
        );
        assert_eq!(
            ledger.accept(&ballot(island, 3, 0xA, 4), t0),
            Vote::Refuse { highest: 3 },
            "the same holder under another acquisition is another proposal"
        );

        // Withdrawn (or seen released), the island is open again.
        ledger.withdraw(&ballot(island, 3, 0xA, 3));
        assert_eq!(ledger.accept(&ballot(island, 9, 0xB, 9), t0), Vote::Ack);
        ledger.clear(island);
        assert_eq!(ledger.accept(&ballot(island, 10, 0xC, 10), t0), Vote::Ack);
    }

    /// The epoch of a later holder is above that of an earlier one, so it
    /// can fence the resource, and a withdrawn proposal stays withdrawn
    /// when its renewal arrives late.
    #[test]
    fn a_later_holder_has_a_higher_epoch() {
        let mut ledger = FenceLedger::new();
        let island: IslandId = 0xA0;
        let t0 = Instant::now();
        let first = ballot(island, 5, 0xA, 5);
        assert_eq!(ledger.accept(&first, t0), Vote::Ack);

        // Lapsed: the holder itself may come back, another needs more.
        let later = t0 + ACTIVE_LEASE;
        assert_eq!(
            ledger.accept(&ballot(island, 5, 0xB, 5), later),
            Vote::Refuse { highest: 5 },
        );
        assert_eq!(ledger.accept(&first, later), Vote::Ack);

        ledger.withdraw(&first);
        assert_eq!(ledger.accept(&first, later), Vote::Refuse { highest: 5 });
        assert_eq!(ledger.accept(&ballot(island, 6, 0xB, 6), later), Vote::Ack);
    }

    #[test]
    fn fence_is_per_island() {
        let mut ledger = FenceLedger::new();
        let t0 = Instant::now();
        ledger.accept(&ballot(0xA0, 7, 0xA, 7), t0);
        // A different island starts fresh — epoch 1 is fine there.
        assert_eq!(ledger.accept(&ballot(0xB0, 1, 0xB, 1), t0), Vote::Ack);
        assert_eq!(
            ledger.accept(&ballot(0xA0, 6, 0xC, 6), t0 + ACTIVE_LEASE),
            Vote::Refuse { highest: 7 },
            "island A0 still fenced at 7"
        );
    }

    /// The two predicates composed: a leadership change. Old leader
    /// L1 (epoch 5) is partitioned to the minority; new leader L2
    /// (epoch 6) commits on the majority; L1's late epoch-5 Active is
    /// both quorum-starved AND fenced — belt and suspenders.
    #[test]
    fn leadership_change_minority_leader_cannot_commit() {
        let set = ReplicaSet::new([1, 2, 3, 4, 5]);
        let island: IslandId = 0xC0;
        let mut ledger = FenceLedger::new();
        let t0 = Instant::now();

        // L2 commits epoch 6 on the majority {3,4,5}.
        let mut l2 = QuorumWitness::new(&set);
        for r in [3, 4, 5] {
            l2.record_ack(r);
        }
        assert!(l2.has_quorum());
        assert_eq!(ledger.accept(&ballot(island, 6, 0x12, 6), t0), Vote::Ack);

        // L1, stranded with {1,2}, tries epoch 5: no quorum...
        let mut l1 = QuorumWitness::new(&set);
        for r in [1, 2] {
            l1.record_ack(r);
        }
        assert!(!l1.has_quorum(), "minority leader can't reach quorum");
        // ...and even if it somehow reached a replica, the fence
        // rejects its stale epoch.
        assert_eq!(
            ledger.accept(&ballot(island, 5, 0x11, 5), t0),
            Vote::Refuse { highest: 6 }
        );
    }
}
