//! Stripe-membership index for the v0.3 Phase C6 GC pin.
//!
//! Reed-Solomon-encoded stripes have an inter-chunk lifecycle
//! dependency the v0.2 chunk-refcount model doesn't capture: a
//! parity chunk's presence becomes load-bearing the moment any
//! data chunk of its stripe goes missing. Without coordination,
//! the GC sweep — which only consults the per-chunk refcount +
//! retention floor — can correctly determine that a parity
//! chunk has refcount=0 and unrelated retention has elapsed,
//! and then sweep it… right when that parity chunk was the
//! only thing keeping a degraded stripe recoverable.
//!
//! v0.3 Phase C6 closes the gap with a per-adapter in-memory
//! index: for every RS stripe written, record `(stripe_chunks,
//! k)`. The GC sweep consults the index before deleting any
//! chunk:
//!
//! - If the chunk isn't a member of any registered stripe →
//!   sweep proceeds as in v0.2.
//! - If the chunk is in a stripe and the stripe currently has
//!   `>= k` chunks locally present → sweep proceeds (the stripe
//!   isn't degraded; redundancy is intact).
//! - If the chunk is in a stripe and the stripe has `< k`
//!   chunks present → pin the chunk against GC. The pin lifts
//!   automatically the next sweep tick after a `repair_blob`
//!   restores the stripe to `>= k` chunks.
//!
//! # Scope
//!
//! The index is **per-adapter and in-memory**. It tracks stripes
//! whose store path traversed this adapter; cross-process or
//! cross-restart stripe state is NOT preserved. For v0.3 ship
//! this is the pragmatic minimum — the operator-driven
//! [`MeshBlobAdapter::repair_blob`](super::mesh::MeshBlobAdapter::repair_blob)
//! sweep is the durable recovery mechanism; the GC pin protects
//! against the in-process race window where a degraded-stripe
//! parity chunk's refcount briefly drops to zero between blob
//! dereference and repair.
//!
//! A future commit could persist the index to disk (e.g. an
//! adapter-level `<dir>/stripe_index.bin`) and rebuild on
//! startup by walking known blob roots. That's substantial and
//! out of scope for the initial C6 ship.

use std::collections::HashMap;

/// A single registered stripe — `(all_member_hashes, k)`.
/// `k` is the data-shard count; the stripe is degraded iff fewer
/// than `k` members are locally present.
///
/// `members` includes both data and parity chunks in the order
/// the producer stored them; the index doesn't distinguish at
/// pin-decision time (any missing member counts toward the
/// degradation threshold).
#[derive(Clone, Debug)]
pub struct StripeRecord {
    /// Every member-chunk hash (data + parity), in store order.
    /// Used by the pin check to count locally-present members.
    pub members: Vec<[u8; 32]>,
    /// Minimum data shards needed to reconstruct the stripe.
    /// `< k` present chunks → degraded → pin every member.
    pub k: u8,
}

/// A GC reservation of one chunk ([`StripeMembershipIndex::reserve_guarded`]),
/// released on drop. Dropping it takes the index lock, so it must not be
/// dropped while that lock is held.
pub struct GcReservation<'a> {
    index: &'a parking_lot::Mutex<StripeMembershipIndex>,
    hash: [u8; 32],
}

impl Drop for GcReservation<'_> {
    fn drop(&mut self) {
        self.index.lock().release_gc_reservation(&self.hash);
    }
}

/// In-memory stripe-membership index. Operators wrap in a
/// `parking_lot::Mutex` for shared access; per-call critical
/// sections are short (one HashSet probe on register, one
/// HashMap probe + iteration on pin check).
#[derive(Default, Debug)]
pub struct StripeMembershipIndex {
    /// Maps a chunk hash to every stripe it's a member of. Most
    /// chunks belong to exactly one stripe; cross-blob dedup of
    /// identical data chunks may produce multi-stripe membership.
    by_chunk: HashMap<[u8; 32], Vec<StripeRecord>>,
    /// Set of canonical stripe-fingerprints already registered.
    /// Each entry is BLAKE3 of the concatenated member hashes —
    /// deduplicates repeated registrations of the same stripe
    /// (e.g. when the lazy read-side registration in
    /// `MeshBlobAdapter::walk_tree_range` re-encounters the same
    /// `ErasureLeaf` across many fetches of the same blob).
    /// Without dedup the by_chunk vec would grow per-fetch and
    /// degrade the pin-check cost.
    fingerprints: std::collections::HashSet<[u8; 32]>,
    /// Running count of registered stripes — operator metric +
    /// test assertion handle. Counts unique registrations
    /// (deduplicated calls don't bump the counter).
    registered_count: u64,
    /// Chunks the GC sweep has decided to delete and is deleting
    /// (BUG_AUDIT_2026_11_14 BLOB-04 review follow-up). The pin
    /// decision and the unlink are one step against registration:
    /// the deletion runs outside this index's lock, so a stripe naming
    /// a reserved chunk is deferred until the reservation is released.
    gc_reserved: std::collections::HashSet<[u8; 32]>,
    /// Stripes registered while one of their members was reserved,
    /// replayed by [`Self::release_gc_reservation`].
    deferred: Vec<(Vec<[u8; 32]>, u8)>,
}

impl StripeMembershipIndex {
    /// Construct an empty index. Stripes register via
    /// [`Self::register_stripe`]; the [`StripeMembershipIndex`]
    /// is internally `HashMap` + counter, no I/O on construction.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a stripe. Every chunk hash in `members` gets a
    /// reference back to the supplied record. Idempotent: a
    /// stripe with the same canonical fingerprint (BLAKE3 of
    /// concatenated member hashes) is registered exactly once
    /// regardless of how many times this method is called.
    ///
    /// A stripe naming a chunk the GC sweep is deleting
    /// ([`Self::reserve_for_gc`]) is deferred, not registered: the
    /// sweep decided against a pin it could not see, and registering
    /// now would put a chunk about to vanish into a pinned set. It is
    /// registered once the reservation is released, and the deleted
    /// member then counts as missing: if that leaves fewer than `k`
    /// members present, the stripe pins the rest.
    pub fn register_stripe(&mut self, members: Vec<[u8; 32]>, k: u8) {
        if members.is_empty() || k == 0 {
            return; // degenerate; nothing to pin.
        }
        if members.iter().any(|h| self.gc_reserved.contains(h)) {
            self.deferred.push((members, k));
            return;
        }
        // Canonical fingerprint: BLAKE3 of concatenated member
        // hashes. Order matters — two stripes with the same
        // members but different orders are treated as distinct
        // (the position determines data-vs-parity role in
        // reconstruction; the index doesn't reorder).
        //
        // `m` is NOT folded into the fingerprint because it's
        // structurally implied: `members.len() == k + m`, so given
        // identical `members.len()` and identical `k`, `m` is
        // determined. A bug that produced fingerprint collisions
        // by varying `m` independently would also produce
        // `members.len()` collisions, which the encoder rejects
        // before this method runs.
        let mut hasher = blake3::Hasher::new();
        for h in &members {
            hasher.update(h);
        }
        hasher.update(&[k]);
        let fingerprint: [u8; 32] = hasher.finalize().into();
        if !self.fingerprints.insert(fingerprint) {
            return; // already registered.
        }
        let record = StripeRecord {
            members: members.clone(),
            k,
        };
        for hash in &members {
            self.by_chunk.entry(*hash).or_default().push(record.clone());
        }
        self.registered_count = self.registered_count.saturating_add(1);
    }

    /// Return `true` iff `hash` belongs to any registered stripe
    /// whose locally-present member count is `< k`. `is_present`
    /// is the caller's "do I have this chunk locally" predicate —
    /// typically wraps a check against the chunk-file existence
    /// (`MeshBlobAdapter::chunk_exists`) or a refcount-table
    /// lookup.
    ///
    /// If `hash` is not registered (not a member of any stripe
    /// the adapter knows about), returns `false` — the GC sweep
    /// falls back to its v0.2 refcount-only logic.
    pub fn should_pin_against_gc<F>(&self, hash: &[u8; 32], mut is_present: F) -> bool
    where
        F: FnMut(&[u8; 32]) -> bool,
    {
        let Some(stripes) = self.by_chunk.get(hash) else {
            return false;
        };
        for stripe in stripes {
            let present_count = stripe.members.iter().filter(|h| is_present(h)).count();
            if present_count < stripe.k as usize {
                // Degraded stripe — pin every member, including
                // `hash`. Don't keep scanning the other stripes;
                // one degraded stripe is sufficient grounds.
                return true;
            }
        }
        false
    }

    /// The GC sweep's pin decision for `hash`, and its reservation.
    /// Returns `false` (pinned: keep the chunk) exactly when
    /// [`Self::should_pin_against_gc`] would. Otherwise reserves
    /// `hash` and returns `true`: until
    /// [`Self::release_gc_reservation`], a stripe naming it is
    /// deferred rather than registered, so the decision holds through
    /// the unlink without the sweep holding this index's lock across
    /// disk I/O.
    pub fn reserve_for_gc<F>(&mut self, hash: &[u8; 32], is_present: F) -> bool
    where
        F: FnMut(&[u8; 32]) -> bool,
    {
        if self.should_pin_against_gc(hash, is_present) {
            return false;
        }
        self.gc_reserved.insert(*hash);
        true
    }

    /// [`Self::reserve_for_gc`] as a guard that releases the
    /// reservation when dropped, on every path out of the deletion
    /// (including a panic), so a stripe deferred on it is never
    /// stranded. `None` when the chunk is pinned.
    pub fn reserve_guarded<'a, F>(
        index: &'a parking_lot::Mutex<Self>,
        hash: &[u8; 32],
        is_present: F,
    ) -> Option<GcReservation<'a>>
    where
        F: FnMut(&[u8; 32]) -> bool,
    {
        // The lock is released before a guard exists: a guard dropped while
        // the lock is held would deadlock in its `Drop`. (`then_some` would
        // build, and on a pin drop, one eagerly.)
        let reserved = index.lock().reserve_for_gc(hash, is_present);
        reserved.then(|| GcReservation { index, hash: *hash })
    }

    /// End the sweep's reservation of `hash` (deleted or not), and
    /// register the stripes deferred on it.
    pub fn release_gc_reservation(&mut self, hash: &[u8; 32]) {
        if !self.gc_reserved.remove(hash) {
            return;
        }
        for (members, k) in std::mem::take(&mut self.deferred) {
            // Re-deferred if another member is still reserved.
            self.register_stripe(members, k);
        }
    }

    /// Count of stripes registered over the lifetime of this
    /// index. Operator metric / test assertion handle.
    pub fn registered_count(&self) -> u64 {
        self.registered_count
    }

    /// Count of distinct chunk hashes tracked across all
    /// registered stripes. Test assertion handle.
    pub fn tracked_chunk_count(&self) -> usize {
        self.by_chunk.len()
    }

    /// Wipe all registered stripe state. Test-only handle used by
    /// the sweep/register race regression to re-arm the index
    /// between iterations without standing up a fresh adapter.
    /// Not exposed for production use — the only legitimate
    /// "shrink the index" path is the implicit one where the
    /// member chunks themselves leave the local store.
    #[cfg(test)]
    pub fn clear_for_tests(&mut self) {
        self.by_chunk.clear();
        self.fingerprints.clear();
        // Deliberately leave `registered_count` intact — it's a
        // lifetime-of-process counter, not a state mirror.
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(byte: u8) -> [u8; 32] {
        let mut a = [0u8; 32];
        a[0] = byte;
        a
    }

    /// Unregistered chunk → never pinned.
    #[test]
    fn no_pin_for_unregistered_chunk() {
        let idx = StripeMembershipIndex::new();
        assert!(!idx.should_pin_against_gc(&h(1), |_| true));
    }

    /// Healthy stripe (all members present) → no pin.
    #[test]
    fn no_pin_for_healthy_stripe() {
        let mut idx = StripeMembershipIndex::new();
        let members = vec![h(1), h(2), h(3), h(4)]; // k=2 → 4 members = 2 data + 2 parity
        idx.register_stripe(members.clone(), 2);
        // Every member is present → not degraded → no pin.
        for hash in &members {
            assert!(!idx.should_pin_against_gc(hash, |_| true));
        }
    }

    /// Degraded stripe (< k members present) → pin every member,
    /// including the missing ones (irrelevant since they're
    /// missing) and the present ones (the load-bearing case).
    #[test]
    fn pin_every_member_of_degraded_stripe() {
        let mut idx = StripeMembershipIndex::new();
        let members = vec![h(1), h(2), h(3), h(4)]; // k=2
        idx.register_stripe(members.clone(), 2);
        // Only one member present: 1 < k=2 → degraded.
        let presence = |hash: &[u8; 32]| *hash == h(1);
        for hash in &members {
            assert!(
                idx.should_pin_against_gc(hash, presence),
                "every member of a degraded stripe must pin"
            );
        }
    }

    /// Exactly `k` members present → at the recovery threshold,
    /// not pinned (any further loss would degrade but the
    /// invariant is "< k" not "<= k").
    #[test]
    fn no_pin_when_exactly_k_present() {
        let mut idx = StripeMembershipIndex::new();
        let members = vec![h(1), h(2), h(3), h(4)]; // k=2
        idx.register_stripe(members.clone(), 2);
        // 2 present, 2 missing → at threshold, no pin.
        let presence = |hash: &[u8; 32]| matches!(hash[0], 1 | 2);
        for hash in &members {
            assert!(!idx.should_pin_against_gc(hash, presence));
        }
    }

    /// Chunk in multiple stripes → pinned if ANY stripe is
    /// degraded.
    #[test]
    fn pin_if_any_stripe_member_is_degraded() {
        let mut idx = StripeMembershipIndex::new();
        // Chunk 0xAA is a member of two stripes.
        idx.register_stripe(vec![h(0xAA), h(2), h(3), h(4)], 2);
        idx.register_stripe(vec![h(0xAA), h(5), h(6), h(7)], 2);
        // Stripe 1 is healthy (all 4 present), stripe 2 is
        // degraded (only 0xAA present).
        let presence = |hash: &[u8; 32]| matches!(hash[0], 0xAA | 2 | 3 | 4);
        assert!(
            idx.should_pin_against_gc(&h(0xAA), presence),
            "chunk in any degraded stripe must pin"
        );
    }

    /// `registered_count` increments per call; degenerate inputs
    /// (empty members or k=0) are no-ops and don't bump counter.
    #[test]
    fn register_count_and_degenerate_no_ops() {
        let mut idx = StripeMembershipIndex::new();
        idx.register_stripe(vec![h(1), h(2)], 1);
        assert_eq!(idx.registered_count(), 1);
        idx.register_stripe(vec![], 1);
        idx.register_stripe(vec![h(1)], 0);
        assert_eq!(idx.registered_count(), 1, "degenerate registers are no-ops");
    }

    /// Repeated registration of the same (members, k) tuple is
    /// deduplicated: by_chunk vec stays bounded; registered_count
    /// counts unique stripes, not call count.
    #[test]
    fn dedup_repeated_registration_of_same_stripe() {
        let mut idx = StripeMembershipIndex::new();
        let members = vec![h(1), h(2), h(3), h(4)];
        idx.register_stripe(members.clone(), 2);
        idx.register_stripe(members.clone(), 2);
        idx.register_stripe(members.clone(), 2);
        assert_eq!(idx.registered_count(), 1);
        // by_chunk vec for h(1) should have exactly one
        // StripeRecord, not three.
        let stripes = idx.by_chunk.get(&h(1)).unwrap();
        assert_eq!(stripes.len(), 1);
    }

    /// Different `k` values for the same member set are treated
    /// as distinct stripes (different RS configurations =
    /// different fingerprint).
    #[test]
    fn different_k_for_same_members_are_distinct() {
        let mut idx = StripeMembershipIndex::new();
        let members = vec![h(1), h(2), h(3), h(4)];
        idx.register_stripe(members.clone(), 2);
        idx.register_stripe(members.clone(), 3);
        assert_eq!(idx.registered_count(), 2);
    }

    // BLOB-04 review follow-up: a stripe registered while one of its
    // members is reserved for deletion is deferred, then registered when
    // the reservation is released; a pinned chunk is not reserved.
    #[test]
    fn a_stripe_naming_a_reserved_chunk_waits_for_its_release() {
        let mut idx = StripeMembershipIndex::new();
        assert!(
            idx.reserve_for_gc(&h(1), |_| true),
            "unregistered: deletable"
        );
        idx.register_stripe(vec![h(1), h(2), h(3)], 2);
        assert_eq!(idx.registered_count(), 0, "deferred while reserved");
        idx.release_gc_reservation(&h(1));
        assert_eq!(idx.registered_count(), 1, "registered on release");
        // h(1) is gone and h(2) present: below k, so h(2) is pinned and
        // not reserved.
        assert!(!idx.reserve_for_gc(&h(2), |x| *x == h(2)));
        idx.register_stripe(vec![h(2), h(9)], 1);
        assert_eq!(
            idx.registered_count(),
            2,
            "an unreserved member does not defer"
        );
    }

    // BLOB-04 review follow-up: the reservation guard releases on every
    // path out, a panic included, so no stripe stays deferred; and a pinned
    // chunk yields no guard (and does not deadlock building one).
    #[test]
    fn a_reservation_guard_releases_on_unwind_and_none_when_pinned() {
        let idx = parking_lot::Mutex::new(StripeMembershipIndex::new());
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = StripeMembershipIndex::reserve_guarded(&idx, &h(1), |_| true)
                .expect("unregistered: deletable");
            panic!("the deletion panicked");
        }));
        assert!(unwound.is_err());
        idx.lock().register_stripe(vec![h(1), h(2)], 1);
        assert_eq!(
            idx.lock().registered_count(),
            1,
            "not deferred after the unwind"
        );

        idx.lock().register_stripe(vec![h(3), h(4)], 2);
        let pinned = StripeMembershipIndex::reserve_guarded(&idx, &h(3), |x| *x == h(3));
        assert!(pinned.is_none(), "a degraded stripe's member is pinned");
    }
}
