//! What a merge and a prune do to the revocations an org node holds: no
//! file, no lock, no signature. [`OrgRevocationState`] calls these for
//! bundles its callers have verified, with the clock they read.
//!
//! `net/crates/net/proofs/revocation` compiles this file and proves what
//! its README lists. The contracts, `cfg_attr(verus_only, ..)`, are for
//! Verus alone: no other build sees them.
//!
//! [`OrgRevocationState`]: super::org_revocation::OrgRevocationState

use std::collections::BTreeMap;

#[cfg(verus_only)]
use crate::grants::*;
#[cfg(verus_only)]
use vstd::prelude::*;

// The three durations as numbers, so that Verus knows them. A build that
// ships does not compile if one differs from the constant it repeats.
#[cfg_attr(verus_only, verus_verify)]
pub(super) const SKEW_SECS: u64 = 5 * 60;
#[cfg_attr(verus_only, verus_verify)]
pub(super) const GRANT_TTL_SECS: u64 = 30 * 24 * 60 * 60;
#[cfg_attr(verus_only, verus_verify)]
pub(super) const GRACE_SECS: u64 = 7 * 24 * 60 * 60;
#[cfg(not(verus_only))]
const _: () = {
    assert!(SKEW_SECS == crate::adapter::net::identity::MAX_TOKEN_CLOCK_SKEW_SECS);
    assert!(GRANT_TTL_SECS == super::org_grant::MAX_ORG_GRANT_TTL_SECS);
    assert!(GRACE_SECS == super::org_revocation::GRANT_REVOCATION_CLOCK_GRACE_SECS);
};

/// `true` once an entry with this `not_after` can no longer matter:
/// the grant it names fails its own validity check at every skew a
/// verifier may apply.
#[cfg_attr(verus_only, verus_spec(r => ensures r == (now_secs > sat(not_after + SKEW_SECS))))]
pub(crate) fn revocation_entry_expired(not_after: u64, now_secs: u64) -> bool {
    now_secs > not_after.saturating_add(SKEW_SECS)
}

/// Whether a grant's window has closed for a verifier that tolerates
/// `skew_secs`: the grant verifies no more.
#[cfg_attr(verus_only, verus_spec(r => ensures r == !within_window(not_after, now_secs, skew_secs)))]
pub(super) fn grant_window_closed(not_after: u64, now_secs: u64, skew_secs: u64) -> bool {
    now_secs >= not_after.saturating_add(skew_secs)
}

/// Raise the floor `held` to `asserted` if that is higher. Returns
/// whether it rose.
#[cfg_attr(verus_only, verus_spec(rose =>
    ensures
        rose == (asserted > *old(held)),
        *final(held) == if rose { asserted } else { *old(held) },
))]
pub(super) fn raise_floor(held: &mut u32, asserted: u32) -> bool {
    if asserted > *held {
        *held = asserted;
        return true;
    }
    false
}

/// Merge one asserted grant revocation into the entries `revoked` and
/// their expiry marks `seen`, unless it is already expired at `now_secs`.
/// Of two `not_after` for one grant the later stays. Returns whether
/// anything changed.
#[cfg_attr(verus_only, verus_spec(changed =>
    requires
        key_is_ordered::<K>(),
        denylist_wf(old(revoked), old(seen)),
    ensures
        denylist_wf(final(revoked), final(seen)),
        forall|k: K| #[trigger] held(final(revoked)@, final(seen)@, k)
            == if k == key { asserted(held(old(revoked)@, old(seen)@, k), not_after, now_secs) } else { held(old(revoked)@, old(seen)@, k) },
        !changed ==> final(revoked)@ == old(revoked)@ && final(seen)@ == old(seen)@,
))]
pub(super) fn merge_grant_entry<K: Ord + Copy>(
    revoked: &mut BTreeMap<K, u64>,
    seen: &mut BTreeMap<K, u64>,
    key: K,
    not_after: u64,
    now_secs: u64,
) -> bool {
    if revocation_entry_expired(not_after, now_secs) {
        return false;
    }
    // No genuine grant can be valid past now + the grant TTL ceiling
    // (plus skew), so an entry claiming a later `not_after` is clamped:
    // it revokes exactly as much, but cannot pin state indefinitely.
    let horizon = now_secs
        .saturating_add(GRANT_TTL_SECS)
        .saturating_add(SKEW_SECS);
    let not_after = not_after.min(horizon);
    #[cfg(verus_only)]
    proof! { broadcast use btree_facts; }
    match revoked.get_mut(&key) {
        Some(held) => {
            if *held >= not_after {
                return false;
            }
            *held = not_after;
            // A later horizon restarts the entry's life: an expiry
            // observed for the old horizon says nothing about the new.
            seen.remove(&key);
        }
        None => {
            revoked.insert(key, not_after);
        }
    }
    true
}

/// The two steps of ORG-05 for every entry of `revoked`: mark in `seen`
/// an entry first found expired, and drop one marked more than the grace
/// ago. Returns how many entries were marked or dropped.
#[cfg_attr(verus_only, verus_spec(changed =>
    requires
        key_is_ordered::<K>(),
        denylist_wf(old(revoked), old(seen)),
    ensures
        denylist_wf(final(revoked), final(seen)),
        forall|k: K| #[trigger] held(final(revoked)@, final(seen)@, k) == pruned(held(old(revoked)@, old(seen)@, k), now_secs),
        changed == 0 ==> final(revoked)@ == old(revoked)@ && final(seen)@ == old(seen)@,
))]
pub(super) fn retire_expired_grants<K: Ord + Copy>(
    revoked: &mut BTreeMap<K, u64>,
    seen: &mut BTreeMap<K, u64>,
    now_secs: u64,
) -> usize {
    let mut changed = 0;
    let mut dropped: Vec<K> = Vec::new();
    #[cfg_attr(verus_only, verus_spec(it =>
        invariant
            key_is_ordered::<K>(), denylist_wf(revoked, seen), *revoked == *old(revoked),
            it.seq().len() <= usize::MAX, items_of(it.seq(), revoked@),
            marked_so_far(it.seq(), it.index() as int, revoked@, old(seen)@, seen@, dropped@, now_secs),
            changed + dropped@.len() <= it.index(), changed == 0 ==> seen@ == old(seen)@,
    ))]
    for (key, not_after) in revoked.iter() {
        #[cfg(verus_only)]
        proof! {
            broadcast use btree_facts;
            mark_next(it.seq(), it.index() as int, revoked@, old(seen)@, seen@, dropped@, now_secs);
        }
        if !revocation_entry_expired(*not_after, now_secs) {
            continue;
        }
        match seen.get(key) {
            None => {
                seen.insert(*key, now_secs);
                changed += 1;
            }
            Some(first) => {
                if now_secs > first.saturating_add(GRACE_SECS) {
                    dropped.push(*key);
                }
            }
        }
    }
    #[cfg(verus_only)]
    proof_decl! { let ghost (r1, s1) = (revoked@, seen@); }
    #[cfg_attr(verus_only, verus_spec(it =>
        invariant
            key_is_ordered::<K>(), denylist_wf(revoked, seen), it.seq().unref() =~= dropped@,
            dropped_so_far(it.index() as int, r1, s1, revoked@, seen@, dropped@),
            changed + dropped@.len() - it.index() <= usize::MAX, changed >= it.index(),
            changed == 0 ==> revoked@ == old(revoked)@ && seen@ == old(seen)@,
    ))]
    for key in &dropped {
        #[cfg(verus_only)]
        proof! {
            broadcast use btree_facts;
            drop_next(it.index() as int, r1, s1, revoked@, seen@, dropped@);
        }
        revoked.remove(key);
        seen.remove(key);
        changed += 1;
    }
    #[cfg(verus_only)]
    proof! { all_pruned(r1, old(seen)@, s1, revoked@, seen@, dropped@, now_secs); }
    changed
}
