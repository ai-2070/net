// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who has used how much. Every credential has a meter, and a meter knows its
//! parent's, so a request is charged to the credential that made it and to every
//! one above it, or to none of them.
//!
//! No clock, no lock, no storage. `net/crates/net/proofs/bearer` compiles this
//! file and proves what its README lists. The contracts, `cfg_attr(verus_only,
//! ..)`, are for Verus alone: no other build sees them.

#[cfg(verus_only)]
use crate::quota::*;
#[cfg(verus_only)]
use vstd::prelude::*;

/// One credential's use.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Meter {
    /// The meter above it. A root has none.
    pub(crate) parent: Option<usize>,
    /// How many meters are above it. It falls on the way up, so the way ends.
    pub(crate) depth: usize,
    /// Whether a credential has it.
    pub(crate) in_use: bool,
    pub(crate) calls_per_minute: u32,
    pub(crate) max_active: u32,
    /// The last minute in which it was charged, and how often in that minute.
    pub(crate) minute: u64,
    pub(crate) calls: u32,
    /// How many requests are running.
    pub(crate) active: u32,
}

/// Which limit is full.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Full {
    /// The requests of this minute.
    Calls,
    /// The requests at once.
    Active,
}

/// The meters of every credential.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Debug)]
pub(crate) struct Meters {
    pub(crate) meters: Vec<Meter>,
    /// The latest minute that a request named. Time does not go back.
    pub(crate) minute: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl Meters {
    /// No meters.
    #[cfg_attr(verus_only, verus_spec(r => ensures r.well_formed(), r.meters@.len() == 0))]
    pub(crate) fn new() -> Self {
        Self {
            meters: Vec::new(),
            minute: 0,
        }
    }

    /// A meter for a new credential under `parent`, with nothing used. `None` if
    /// `parent` is not in use, or if the chain would be longer than can be counted.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).well_formed(),
        ensures
            final(self).well_formed(),
            final(self).minute == old(self).minute,
            match r {
                Some(slot) => added(*old(self), *final(self), slot as int, parent, calls_per_minute, max_active),
                None => final(self).meters@ == old(self).meters@,
            },
    ))]
    #[cfg_attr(verus_only, verifier::loop_isolation(false))]
    pub(crate) fn add(
        &mut self,
        parent: Option<usize>,
        calls_per_minute: u32,
        max_active: u32,
    ) -> Option<usize> {
        let depth = match parent {
            None => 0,
            Some(p) => {
                if p >= self.meters.len()
                    || !self.meters[p].in_use
                    || self.meters[p].depth == usize::MAX
                {
                    return None;
                }
                self.meters[p].depth + 1
            }
        };
        let meter = Meter {
            parent,
            depth,
            in_use: true,
            calls_per_minute,
            max_active,
            minute: 0,
            calls: 0,
            active: 0,
        };
        let mut slot = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                slot <= self.meters@.len(),
                *self == *old(self),
            decreases self.meters@.len() - slot,
        ))]
        while slot < self.meters.len() {
            if !self.meters[slot].in_use {
                self.meters[slot] = meter;
                #[cfg(verus_only)]
                proof! { added_is_well_formed(*old(self), *self, slot as int, parent, calls_per_minute, max_active); }
                return Some(slot);
            }
            slot += 1;
        }
        self.meters.push(meter);
        #[cfg(verus_only)]
        proof! { added_is_well_formed(*old(self), *self, slot as int, parent, calls_per_minute, max_active); }
        Some(slot)
    }

    /// Give up a meter whose credential is gone. Refused while a request runs on
    /// it, or another meter is below it.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).well_formed(),
        ensures
            final(self).well_formed(),
            final(self).minute == old(self).minute,
            r ==> removed(*old(self), *final(self), slot as int),
            !r ==> final(self).meters@ == old(self).meters@,
    ))]
    #[cfg_attr(verus_only, verifier::loop_isolation(false))]
    pub(crate) fn remove(&mut self, slot: usize) -> bool {
        if slot >= self.meters.len() || !self.meters[slot].in_use || self.meters[slot].active != 0 {
            return false;
        }
        let mut i = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                i <= self.meters@.len(),
                *self == *old(self),
                forall|k: int| 0 <= k < i && (#[trigger] self.meters@[k]).in_use ==> self.meters@[k].parent != Some(slot),
            decreases self.meters@.len() - i,
        ))]
        while i < self.meters.len() {
            if self.meters[i].in_use {
                if let Some(p) = self.meters[i].parent {
                    if p == slot {
                        return false;
                    }
                }
            }
            i += 1;
        }
        let mut meter = self.meters[slot];
        meter.in_use = false;
        self.meters[slot] = meter;
        true
    }

    /// Charge a request in `minute` to the credential at `slot` and to every one
    /// above it. If any of them is full, charge nobody.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires
            old(self).well_formed(),
            slot < old(self).meters@.len(),
            old(self).meters@[slot as int].in_use,
        ensures
            final(self).well_formed(),
            final(self).minute == later(old(self).minute, minute),
            match r {
                Ok(()) => charged(old(self).meters@, final(self).meters@, slot as int, final(self).minute),
                Err(why) => {
                    &&& final(self).meters@ == old(self).meters@
                    &&& exists|k: int| on_path(old(self).meters@, slot as int, k)
                        && full(#[trigger] old(self).meters@[k], final(self).minute, why)
                },
            },
    ))]
    pub(crate) fn admit(&mut self, slot: usize, minute: u64) -> Result<(), Full> {
        if minute > self.minute {
            self.minute = minute;
        }
        let now = self.minute;
        let mut at = slot;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                self.well_formed(),
                self.meters@ == old(self).meters@,
                self.minute == now,
                now == later(old(self).minute, minute),
                slot < self.meters@.len(),
                at < self.meters@.len(),
                self.meters@[at as int].in_use,
                on_path(self.meters@, slot as int, at as int),
                forall|k: int| on_path(self.meters@, slot as int, k) && !on_path(self.meters@, at as int, k)
                    ==> has_room(#[trigger] self.meters@[k], now),
            ensures
                forall|k: int| on_path(self.meters@, slot as int, k) ==> has_room(#[trigger] self.meters@[k], now),
            decreases self.meters@[at as int].depth,
        ))]
        loop {
            #[cfg(verus_only)]
            proof! { path_step(self.meters@, slot as int, at as int); }
            let meter = self.meters[at];
            if meter.active >= meter.max_active {
                return Err(Full::Active);
            }
            let calls = if meter.minute == now { meter.calls } else { 0 };
            if calls >= meter.calls_per_minute {
                return Err(Full::Calls);
            }
            match meter.parent {
                Some(p) => at = p,
                None => break,
            }
        }
        let mut at = slot;
        #[cfg(verus_only)]
        proof_decl! { let ghost before = self.meters@; }
        #[cfg_attr(verus_only, verus_spec(
            invariant
                self.minute == now,
                now == later(old(self).minute, minute),
                before == old(self).meters@,
                old(self).well_formed(),
                old(self).minute <= now,
                slot < before.len(),
                at < before.len(),
                before[at as int].in_use,
                on_path(before, slot as int, at as int),
                forall|k: int| on_path(before, slot as int, k) ==> has_room(#[trigger] before[k], now),
            invariant_except_break
                partly_charged(before, self.meters@, slot as int, at as int, now),
            ensures
                charged(before, self.meters@, slot as int, now),
            decreases before[at as int].depth,
        ))]
        loop {
            #[cfg(verus_only)]
            proof! { charge_next(before, self.meters@, slot as int, at as int, now); }
            let mut meter = self.meters[at];
            if meter.minute != now {
                meter.minute = now;
                meter.calls = 0;
            }
            meter.calls += 1;
            meter.active += 1;
            self.meters[at] = meter;
            match meter.parent {
                Some(p) => at = p,
                None => break,
            }
        }
        #[cfg(verus_only)]
        proof! { charged_is_well_formed(*old(self), *self, slot as int); }
        Ok(())
    }

    /// A request that was charged at `slot` is over: take it from everybody it
    /// was charged to. To be called once for each.
    #[cfg_attr(verus_only, verus_spec(
        requires
            old(self).well_formed(),
            slot < old(self).meters@.len(),
            old(self).meters@[slot as int].in_use,
            forall|k: int| on_path(old(self).meters@, slot as int, k) ==> (#[trigger] old(self).meters@[k]).active > 0,
        ensures
            final(self).well_formed(),
            final(self).minute == old(self).minute,
            released(old(self).meters@, final(self).meters@, slot as int),
    ))]
    pub(crate) fn release(&mut self, slot: usize) {
        let mut at = slot;
        #[cfg(verus_only)]
        proof_decl! { let ghost before = self.meters@; }
        #[cfg_attr(verus_only, verus_spec(
            invariant
                self.minute == old(self).minute,
                before == old(self).meters@,
                old(self).well_formed(),
                slot < before.len(),
                at < before.len(),
                before[at as int].in_use,
                on_path(before, slot as int, at as int),
                forall|k: int| on_path(before, slot as int, k) ==> (#[trigger] before[k]).active > 0,
            invariant_except_break
                partly_released(before, self.meters@, slot as int, at as int),
            ensures
                released(before, self.meters@, slot as int),
            decreases before[at as int].depth,
        ))]
        loop {
            #[cfg(verus_only)]
            proof! { release_next(before, self.meters@, slot as int, at as int); }
            let mut meter = self.meters[at];
            meter.active -= 1;
            self.meters[at] = meter;
            match meter.parent {
                Some(p) => at = p,
                None => break,
            }
        }
        #[cfg(verus_only)]
        proof! { released_is_well_formed(*old(self), *self, slot as int); }
    }
}
