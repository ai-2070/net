//! What accepting one floor fact does to the entry it names, and nothing
//! else: no lock, no signature, no map. [`SubnetFloorRegistry`] calls
//! these under the entry's own lock, after it has verified the fact.
//!
//! `net/crates/net/proofs/revocation` compiles this file and proves what
//! its README lists. The contracts, `cfg_attr(verus_only, ..)`, are for
//! Verus alone: no other build sees them.
//!
//! [`SubnetFloorRegistry`]: super::auth::SubnetFloorRegistry

#[cfg(verus_only)]
use vstd::prelude::*;

/// What accepting one floor fact did to the registry (SUBNET-07).
///
/// Two different facts, deliberately not one boolean: a fact can
/// advance its key's revision WATERMARK without raising any
/// enforceable generation. That watermark is still state — it is what
/// makes an older signed fact stale — so it must be durably retained
/// even though it revokes nothing and costs no invalidation.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FloorAcceptance {
    /// The fact changed what the registry holds: it created its key,
    /// advanced the key's revision watermark, or raised a generation (an
    /// older subject floor can do that alone). Everything accepted must be
    /// durably logged for a restart to reproduce the registry.
    pub accepted: bool,
    /// Enforceable state changed (some generation rose), so live
    /// authority it covers must be invalidated. Implies `accepted`.
    pub changed: bool,
}

/// The subtree floor held for one `(authority, topology_epoch, path)`.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Debug, Clone, Copy)]
pub(super) struct FloorEntry {
    pub(super) minimum_generation: u32,
    pub(super) revision: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl FloorEntry {
    /// The entry of a never-seen key. It is a revocation only if it
    /// kills some credential; at generation 0 it kills none, so it must
    /// not cost the authority-wide invalidation an epoch advance
    /// triggers. The entry is stored either way.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r.0 == (FloorEntry { minimum_generation, revision }),
            r.1 == (FloorAcceptance { accepted: true, changed: minimum_generation > 0 }),
    ))]
    pub(super) fn first(minimum_generation: u32, revision: u64) -> (Self, FloorAcceptance) {
        (
            Self {
                minimum_generation,
                revision,
            },
            FloorAcceptance {
                accepted: true,
                changed: minimum_generation > 0,
            },
        )
    }

    /// The watermark advances on every newer revision; the generation
    /// only ever rises. A stale or equal revision changes nothing.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r.accepted == (revision > old(self).revision),
            r.changed == (r.accepted && minimum_generation > old(self).minimum_generation),
            final(self).revision == if r.accepted { revision } else { old(self).revision },
            final(self).minimum_generation == if r.changed { minimum_generation } else { old(self).minimum_generation },
    ))]
    pub(super) fn advance(&mut self, minimum_generation: u32, revision: u64) -> FloorAcceptance {
        let mut accepted = false;
        let mut changed = false;
        if revision > self.revision {
            self.revision = revision;
            accepted = true;
            if minimum_generation > self.minimum_generation {
                self.minimum_generation = minimum_generation;
                changed = true;
            }
        }
        FloorAcceptance { accepted, changed }
    }
}

/// The subject floor held for one
/// `(authority, topology_epoch, path, subject)`.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Debug, Clone, Copy)]
pub(super) struct SubjectFloorEntry {
    pub(super) revision: u64,
    /// Per-right minimum generation, indexed like `RIGHT_BITS`.
    pub(super) generations: [u32; 3],
}

/// Raise the generation of every right `named`. Returns whether any rose.
#[cfg_attr(verus_only, verus_spec(changed =>
    ensures
        forall|i: int| 0 <= i < 3 ==> #[trigger] final(generations)[i]
            == if named[i] && minimum_generation > old(generations)[i] { minimum_generation } else { old(generations)[i] },
        changed == exists|i: int| 0 <= i < 3 && #[trigger] named[i] && minimum_generation > old(generations)[i],
))]
fn raise(generations: &mut [u32; 3], named: [bool; 3], minimum_generation: u32) -> bool {
    let mut changed = false;
    let mut i = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= 3,
            forall|j: int| 0 <= j < 3 ==> #[trigger] generations[j]
                == if j < i && named[j] && minimum_generation > old(generations)[j] { minimum_generation } else { old(generations)[j] },
            changed == exists|j: int| 0 <= j < i && #[trigger] named[j] && minimum_generation > old(generations)[j],
        decreases 3 - i,
    ))]
    while i < 3 {
        if named[i] && minimum_generation > generations[i] {
            generations[i] = minimum_generation;
            changed = true;
        }
        i += 1;
    }
    changed
}

#[cfg_attr(verus_only, verus_verify)]
impl SubjectFloorEntry {
    /// The entry of a never-seen key: only the rights `named` get a floor.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r.0.revision == revision,
            forall|i: int| 0 <= i < 3 ==> #[trigger] r.0.generations[i] == if named[i] { minimum_generation } else { 0 },
            r.1.accepted,
            r.1.changed == exists|i: int| 0 <= i < 3 && #[trigger] named[i] && minimum_generation > 0,
    ))]
    pub(super) fn first(
        named: [bool; 3],
        minimum_generation: u32,
        revision: u64,
    ) -> (Self, FloorAcceptance) {
        let mut generations = [0u32; 3];
        let changed = raise(&mut generations, named, minimum_generation);
        (
            Self {
                revision,
                generations,
            },
            FloorAcceptance {
                accepted: true,
                changed,
            },
        )
    }

    /// Raise each right `named`, whatever the revision. A fact names only
    /// the rights it removes and says nothing of the others, so a newer
    /// one never stands for an older one that it overtook: that one still
    /// applies when it arrives. The entry is the highest generation asked
    /// for each right and the highest revision seen, in any order. A fact
    /// that raises neither is a repeat, or has nothing to add.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r.accepted == (r.changed || revision > old(self).revision),
            r.changed == exists|i: int| 0 <= i < 3 && #[trigger] named[i] && minimum_generation > old(self).generations[i],
            final(self).revision == if revision > old(self).revision { revision } else { old(self).revision },
            forall|i: int| 0 <= i < 3 ==> #[trigger] final(self).generations[i]
                == if named[i] && minimum_generation > old(self).generations[i] { minimum_generation } else { old(self).generations[i] },
    ))]
    pub(super) fn advance(
        &mut self,
        named: [bool; 3],
        minimum_generation: u32,
        revision: u64,
    ) -> FloorAcceptance {
        let changed = raise(&mut self.generations, named, minimum_generation);
        let mut accepted = changed;
        if revision > self.revision {
            self.revision = revision;
            accepted = true;
        }
        FloorAcceptance { accepted, changed }
    }

    /// Whether this floor refuses a leaf one of the rights `requested`: a
    /// non-zero generation that the leaf does not meet, or that a
    /// delegated leaf (`one_hop`) never meets.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures r == exists|i: int| 0 <= i < 3 && #[trigger] requested[i] && self.generations[i] > 0
            && (one_hop || leaf_generation < self.generations[i]),
    ))]
    pub(super) fn refuses(
        &self,
        requested: [bool; 3],
        leaf_generation: u32,
        one_hop: bool,
    ) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                i <= 3,
                forall|j: int| 0 <= j < i ==> !(#[trigger] requested[j] && self.generations[j] > 0
                    && (one_hop || leaf_generation < self.generations[j])),
            decreases 3 - i,
        ))]
        while i < 3 {
            let floor = self.generations[i];
            if requested[i] && floor > 0 && (one_hop || leaf_generation < floor) {
                return true;
            }
            i += 1;
        }
        false
    }
}
