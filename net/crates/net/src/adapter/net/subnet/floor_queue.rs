//! The accepted facts of the floor store that are not on disk yet, and in
//! what order they go there. No disk and no lock: [`SubnetFloorStore`]
//! holds the queue under its own.
//!
//! `net/crates/net/proofs/revocation` compiles this file and proves what
//! its README lists. The contracts, `cfg_attr(verus_only, ..)`, are for
//! Verus alone: no other build sees them.
//!
//! [`SubnetFloorStore`]: super::floor_store::SubnetFloorStore

#[cfg(verus_only)]
use crate::log::*;
#[cfg(verus_only)]
use vstd::prelude::*;

use super::floor_rules::FloorAcceptance;

/// Upper bound on logged floor facts. Floors are rare operator actions;
/// a full log refuses further persistence rather than growing unbounded.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_LOGGED_FLOORS: usize = 65_536;
/// Largest single logged fact (tag + the larger floor artifact).
#[cfg_attr(verus_only, verus_verify)]
pub(super) const MAX_FACT_BYTES: usize = 1 + 190;

#[cfg_attr(verus_only, verus_verify)]
pub(super) struct Queue {
    /// How many facts are durably logged: the length of `Log::facts`.
    pub(super) logged: usize,
    /// Accepted facts whose write has not landed yet, in acceptance
    /// order after the logged ones, each with whether it changed
    /// enforceable state.
    pub(super) pending: Vec<PendingFact>,
    /// An accepted fact could not even be queued (the log is at
    /// [`MAX_LOGGED_FLOORS`], or the fact is oversized), so the registry
    /// holds state no replay of this log reproduces. Sticky: the store
    /// never again claims to be durable.
    pub(super) lost: bool,
    /// `SubnetFloorStore::commit_in_background` owes a write that has
    /// not started. The next write clears it, whoever runs it.
    pub(super) write_owed: bool,
}

#[cfg_attr(verus_only, verus_verify)]
pub(super) struct PendingFact {
    pub(super) bytes: Vec<u8>,
    pub(super) enforceable: bool,
}

/// One acceptance under the queue lock.
#[cfg_attr(verus_only, verus_verify)]
pub(super) struct Accepted {
    pub(super) acceptance: FloorAcceptance,
    pub(super) was_pending: bool,
    pub(super) was_pending_enforceable: bool,
    /// The log length at which this fact and all before it are durable.
    pub(super) through: usize,
}

#[cfg_attr(verus_only, verus_verify)]
impl Queue {
    /// Whether one more fact as long as `fact` can be logged.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.wf(),
        ensures r == self.takes(fact@),
    ))]
    pub(super) fn has_room_for(&self, fact: &[u8]) -> bool {
        self.logged + self.pending.len() < MAX_LOGGED_FLOORS && fact.len() <= MAX_FACT_BYTES
    }

    /// Whether this exact fact is pending, and whether it changed
    /// enforceable state.
    // For Verus: not checked, and nothing is claimed of the answer but that there is one. It only
    // tells the caller what to report and to invalidate again.
    #[cfg_attr(verus_only, verifier::external_body)]
    #[cfg_attr(verus_only, verus_verify)]
    fn prior(&self, fact: &[u8]) -> (bool, bool) {
        let prior = self.pending.iter().find(|p| p.bytes == fact);
        (prior.is_some(), prior.is_some_and(|p| p.enforceable))
    }

    /// Run `accept` for `fact` and queue the fact if it was accepted.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).wf(), accept.requires(()),
        ensures
            final(self).wf(), final(self).logged == old(self).logged,
            r matches Err(e) ==> accept.ensures((), Err(e)) && *final(self) == *old(self),
            r matches Ok(a) ==> {
                &&& accept.ensures((), Ok(a.acceptance))
                &&& final(self).waiting() == if a.acceptance.accepted && old(self).takes(fact@) { old(self).waiting().push(fact@) } else { old(self).waiting() }
                &&& final(self).lost == (old(self).lost || a.acceptance.accepted && !old(self).takes(fact@))
                &&& a.through == final(self).logged + final(self).pending@.len()
            },
    ))]
    pub(super) fn accept<E, F: FnOnce() -> Result<FloorAcceptance, E>>(
        &mut self,
        fact: &[u8],
        accept: F,
    ) -> Result<Accepted, E> {
        let acceptance = accept()?;
        let (was_pending, was_pending_enforceable) = self.prior(fact);
        if acceptance.accepted {
            if self.has_room_for(fact) {
                self.pending.push(PendingFact {
                    bytes: fact.to_vec(),
                    enforceable: acceptance.changed,
                });
                #[cfg(verus_only)]
                proof! { pushed(*old(self), *self, fact@); }
            } else {
                self.lost = true;
            }
        }
        Ok(Accepted {
            acceptance,
            was_pending,
            was_pending_enforceable,
            through: self.logged + self.pending.len(),
        })
    }

    /// The pending facts, in order: what the next write adds to the log.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures r@.map_values(|b: Vec<u8>| b@) =~= self.waiting(),
    ))]
    pub(super) fn pending_facts(&self) -> Vec<Vec<u8>> {
        let mut facts = Vec::with_capacity(self.pending.len());
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                it.seq().unref() =~= self.pending@, facts@.len() == it.index(),
                forall|i: int| 0 <= i < it.index() ==> (#[trigger] facts@[i])@ == self.pending@[i].bytes@,
        ))]
        for fact in &self.pending {
            facts.push(fact.bytes.clone());
        }
        facts
    }

    /// The first `written` pending facts landed, and the log now holds
    /// `logged` facts.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), written <= old(self).pending@.len(), logged == old(self).logged + written,
        ensures
            final(self).wf(), final(self).logged == logged, final(self).lost == old(self).lost,
            final(self).waiting() =~= old(self).waiting().skip(written as int),
    ))]
    pub(super) fn landed(&mut self, written: usize, logged: usize) {
        self.pending = self.pending.split_off(written);
        self.logged = logged;
    }

    /// Every accepted fact is in the log.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == (self.waiting().len() == 0 && !self.lost)))]
    pub(super) fn all_logged(&self) -> bool {
        self.pending.is_empty() && !self.lost
    }
}
