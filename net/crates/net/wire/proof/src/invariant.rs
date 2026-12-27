// The invariant of the receiver, what each of its methods does, and the lemmas that join them.
// `receiver.rs` includes this file, so that both are one module: the specifications are about
// private fields. Everything here is checked; what is assumed is in `models.rs`.
//
// `wf` is the invariant between calls, `sound` the invariant inside one. The theorems are on
// `CapPartReceiver::receive`, on `Part::decode` and in `fencing.rs`.
use vstd::std_specs::btree::btree_map_inv;
use vstd::std_specs::cmp::{PartialEqSpec, PartialEqSpecImpl};
use vstd::std_specs::hash::*;
use vstd::std_specs::iter::{filter_iter, filter_keep, IteratorSpec};
use crate::lemmas::*;
use crate::models::*;

verus! {
broadcast use {vstd::array::axiom_array_ext_equal, key_eqs, ids::partial_id_eq};

/// `PartialId` is private to the receiver, so what is known of it is here and not in `models.rs`.
/// A module of its own, because a module cannot use its own lemmas throughout.
mod ids {
    use super::*;
    impl PartialEqSpecImpl for PartialId {
        closed spec fn obeys_eq_spec() -> bool { true }
        closed spec fn eq_spec(&self, o: &PartialId) -> bool {
            self.stream == o.stream && self.key.0@ =~= o.key.0@ && self.era == o.era && self.revision == o.revision
        }
    }
    // ASSUMPTION: the derived Hash of `PartialId` is deterministic and agrees with ==.
    pub(super) broadcast axiom fn partial_ids_hash() ensures #[trigger] obeys_key_model::<PartialId>();
    pub(super) broadcast proof fn partial_id_eq(a: &PartialId, b: &PartialId)
        ensures #[trigger] PartialEqSpec::eq_spec(a, b) <==> *a == *b, <PartialId as PartialEqSpec>::obeys_eq_spec(),
    { entry_key_eq(&a.key, &b.key); }
    pub(super) broadcast group all_keys { keys, partial_id_eq, partial_ids_hash }
}
use ids::*;

impl ReceiverProfile {
    /// The budgets leave room to add to them in a `usize`.
    /// An expiry, held to the longest the receiver keeps a part from `now`.
    pub closed spec fn clamped(self, expiry: u32, now: Now) -> u32 {
        let latest = now.secs() + self.max_ttl_secs;
        if expiry <= latest { expiry } else { latest as u32 }
    }
    pub open spec fn fits_usize(self) -> bool {
        &&& 2 * self.max_stream_bytes <= usize::MAX
        &&& self.max_parts_per_stream + u16::MAX <= usize::MAX
    }
}

impl Now {
    pub open spec fn secs(self) -> u64 { self.unix_ms / 1000 }
}

impl KindInterest {
    pub closed spec fn keeps(self, kind: EntryKind) -> bool { self.0@[kind.0 as int / 64] & (1u64 << ((kind.0 % 64) as u64)) != 0 }
}

impl Part<'_> {
    /// What decoding checks and the receiver relies on.
    pub open spec fn in_range(self) -> bool {
        &&& self.header.part_number < self.header.part_count
        &&& self.payload matches PartPayload::Slice { framing, .. } ==> framing.slice_index < framing.slice_count
    }
}

impl Part<'_> {
    /// The revision and number of the part, if it is not a refresh.
    pub open spec fn brings(self) -> Option<(u32, u16)> { if self.payload is Refresh { None } else { Some((self.header.revision, self.header.part_number)) } }
}

impl Partial {
    spec fn wf(self) -> bool {
        &&& self.slices@.len() == self.slice_count
        &&& self.received == count(filled(self.slices@), self.slice_count as nat)
    }
    /// Every slice came in a part of a revision of `part_count` parts.
    spec fn fits(self, part_count: u16) -> bool {
        forall|i: int| 0 <= i < self.slices@.len() && #[trigger] self.slices@[i] is Some ==> (self.slices@[i]->0).0 < part_count
    }
}

spec fn own(lapsed: bool, part_count: u16, bits: Seq<u64>, p: int) -> bool { !lapsed && 0 <= p < part_count && bit(bits, p) }
spec fn owned(m: Map<u32, Bitmap>, r: u32, p: int) -> bool { m.contains_key(r) && m[r].owns(p) }
/// Every revision up to `highest` is tracked and there, and nothing one said has expired.
spec fn whole(m: Map<u32, Bitmap>, highest: u32) -> bool { forall|r: u32| r <= highest ==> #[trigger] m.contains_key(r) && m[r].full() && !m[r].lapsed }
impl Bitmap {
    spec fn wf(self) -> bool {
        &&& self.bits@.len() * 64 >= self.part_count
        &&& self.have == count(bits_of(self.bits@), self.part_count as nat)
    }
    spec fn full(self) -> bool { self.have == self.part_count }
    /// Part `p` was received, and all that the revision said has stood since.
    #[verifier::inline]
    spec fn owns(self, p: int) -> bool { own(self.lapsed, self.part_count, self.bits@, p) }
}

/// The same tombstones, those of `v`'s era up to its revision extended to `expiry`.
spec fn extended(a: Map<EntryKey, Tombstone>, b: Map<EntryKey, Tombstone>, v: (u64, u32), expiry: u32) -> bool {
    a =~= b.map_values(|t: Tombstone| if t.era == v.0 && t.revision <= v.1 && t.expiry < expiry { Tombstone { expiry, ..t } } else { t })
}

impl StreamState {
    pub closed spec fn version_of(self, k: EntryKey) -> (u64, u32) { (self.entries@[k].era, self.entries@[k].revision) }
    pub closed spec fn holds(self, k: EntryKey) -> bool { self.entries@.contains_key(k) }
    spec fn maps_ok(self) -> bool {
        &&& hash_map_inv(&self.entries) &&& hash_map_inv(&self.tombstones) &&& hash_map_inv(&self.refused) &&& hash_map_inv(&self.removed_unheld)
    }
    spec fn wf(self, p: ReceiverProfile) -> bool {
        &&& self.maps_ok()
        &&& self.held_bytes == total(self.entries@)
        &&& self.held_bytes <= p.max_stream_bytes
        &&& self.entries@.len() + self.tombstones@.len() <= p.max_entries_per_stream
        &&& self.refused@.len() + self.removed_unheld@.len() <= p.max_entries_per_stream
        &&& self.revisions_ok(p)
        &&& self.eras_ok()
    }
    /// The bitmaps are consistent, and the count of tracked parts is within its budget.
    spec fn revisions_ok(self, p: ReceiverProfile) -> bool {
        &&& btree_map_inv(&self.revisions)
        &&& forall|r: u32| #[trigger] self.revisions@.contains_key(r) ==> self.revisions@[r].wf()
        &&& self.tracked_parts <= p.max_parts_per_stream
    }
    /// Nothing is known of an era after the stream's own, and an entry held is not also known to be gone at a newer version.
    spec fn eras_ok(self) -> bool {
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) ==> self.entries@[k].era <= self.era
        &&& forall|k: EntryKey| #[trigger] self.tombstones@.contains_key(k) ==> self.tombstones@[k].era <= self.era
        &&& forall|k: EntryKey| #[trigger] self.refused@.contains_key(k) ==> self.refused@[k].era <= self.era
        &&& forall|k: EntryKey| #[trigger] self.removed_unheld@.contains_key(k) ==> self.removed_unheld@[k].era <= self.era
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k)
                ==> !self.tombstones@.contains_key(k) && !self.refused@.contains_key(k)
                    && (self.removed_unheld@.contains_key(k) ==> !newer((self.removed_unheld@[k].era, self.removed_unheld@[k].revision), self.version_of(k)))
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) && self.entries@[k].era == self.era ==> self.entries@[k].revision <= self.highest_revision
        &&& self.up_to_highest(self.tombstones@) &&& self.up_to_highest(self.refused@) &&& self.up_to_highest(self.removed_unheld@)
    }
    spec fn swept_up(self) -> bool { self.swept || !(self.revisions@.contains_key(0) && self.revisions@[0].full()) }
    /// `self` is `m` but for revision `r`, where nothing was received since.
    proof fn one_changed(self, m: Self, b: Self, r: u32)
        requires m.same_revisions(b), self.highest_revision == m.highest_revision,
            forall|x: u32| #[trigger] self.revisions@.contains_key(x) <==> m.revisions@.contains_key(x),
            self.revisions@.contains_key(r) ==> self.revisions@[r].part_count == m.revisions@[r].part_count && forall|p: int| #[trigger] self.owns(r, p) ==> m.owns(r, p),
            forall|x: u32| #[trigger] m.revisions@.contains_key(x) && x != r ==> self.revisions@[x] == m.revisions@[x],
        ensures self.same_revisions(b)
    {
        assert forall|x: u32, p: int| #[trigger] self.owns(x, p) implies b.owns(x, p) by { assert(m.revisions@.contains_key(x)); assert(m.owns(x, p)); }
        assert forall|x: u32| #[trigger] b.revisions@.contains_key(x) implies self.revisions@[x].part_count == b.revisions@[x].part_count by { assert(m.revisions@.contains_key(x)); }
        assert forall|x: u32| #[trigger] self.revisions@.contains_key(x) <==> b.revisions@.contains_key(x) by { assert(self.revisions@.contains_key(x) == m.revisions@.contains_key(x)); }
    }
    spec fn up_to_highest(self, m: Map<EntryKey, Tombstone>) -> bool { forall|k: EntryKey| #[trigger] m.contains_key(k) && m[k].era == self.era ==> m[k].revision <= self.highest_revision }
    #[verifier::inline]
    spec fn whole(self) -> bool { whole(self.revisions@, self.highest_revision) }
    #[verifier::inline]
    spec fn owns(self, r: u32, p: int) -> bool { owned(self.revisions@, r, p) }
    /// Nothing was received since `b` but `got`, a revision and a part of it.
    pub closed spec fn regained(self, b: Self, got: Option<(u32, u16)>) -> bool {
        &&& self.highest_revision >= b.highest_revision
        &&& forall|r: u32, p: int| #[trigger] self.owns(r, p) ==> b.owns(r, p) || (got matches Some(x) && x.0 == r && x.1 == p)
    }
    /// The era sweep has run if it was due.
    /// And a stream that says it is complete is whole, and has forgotten no refusal or removal.
    spec fn settled(self) -> bool {
        &&& self.swept_up()
        &&& self.complete ==> self.refused_overflow is None && self.whole()
    }
    pub closed spec fn stands_until(self) -> u32 { self.era_seen_until }
    /// Everything held of the stream has expired: only then is an older era taken.
    pub closed spec fn has_lapsed(self, secs: u64) -> bool {
        &&& self.era_seen_until <= secs
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) ==> self.entries@[k].expiry <= secs
        &&& forall|k: EntryKey| #[trigger] self.tombstones@.contains_key(k) ==> self.tombstones@[k].expiry <= secs
    }
    pub closed spec fn era_of(self) -> u64 { self.era }
    /// The same entries, tombstones, refusals and removals, in the same era.
    pub closed spec fn same_known(self, b: Self) -> bool {
        &&& self.era == b.era &&& self.era_seen_until == b.era_seen_until
        &&& self.entries@ == b.entries@ &&& self.tombstones@ == b.tombstones@ &&& self.refused@ == b.refused@
        &&& self.removed_unheld@ == b.removed_unheld@ &&& self.refused_overflow == b.refused_overflow &&& self.regained(b, None)
    }
    spec fn same_revisions(self, b: Self) -> bool {
        &&& forall|r: u32| #[trigger] self.revisions@.contains_key(r) <==> b.revisions@.contains_key(r)
        &&& forall|r: u32| #[trigger] b.revisions@.contains_key(r) ==> self.revisions@[r].part_count == b.revisions@[r].part_count
        &&& self.highest_revision == b.highest_revision &&& self.regained(b, None)
    }
    /// What the era sweep may do: entries and refusals of older eras leave, and nothing else changes.
    /// With the last such entry it may drop the note that a refusal or removal of an older era was forgotten.
    spec fn swept_from(self, b: Self) -> bool {
        &&& self.era == b.era &&& self.era_seen_until == b.era_seen_until &&& self.tombstones@ == b.tombstones@ &&& self.same_revisions(b)
        &&& self.removed_unheld@ == b.removed_unheld@
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) ==> b.entries@.contains_key(k) && self.entries@[k] == b.entries@[k]
        &&& forall|k: EntryKey| #[trigger] b.entries@.contains_key(k) ==> self.entries@.contains_key(k) || b.entries@[k].era < b.era
        &&& forall|k: EntryKey| #[trigger] self.refused@.contains_key(k) ==> b.refused@.contains_key(k) && self.refused@[k] == b.refused@[k]
        &&& forall|k: EntryKey| #[trigger] b.refused@.contains_key(k) ==> self.refused@.contains_key(k) || b.refused@[k].era < b.era
        &&& self.refused_overflow == b.refused_overflow || {
            &&& b.refused_overflow matches Some(at) && at < b.era
            &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) ==> self.entries@[k].era >= b.era
        }
    }
    /// Taking in version `v`: an entry held now was held before at the same version, or has version
    /// `v`, newer than all that was known of it. What made `v` old news still does.
    pub closed spec fn advance(self, b: Self, v: (u64, u32)) -> bool {
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k)
            ==> (b.entries@.contains_key(k) && self.version_of(k) == b.version_of(k)) || (self.version_of(k) == v && !b.stale(k, v))
        &&& forall|k: EntryKey| #[trigger] b.stale(k, v) ==> self.stale(k, v)
    }
    proof fn advance_advance(self, m: Self, b: Self, v: (u64, u32))
        requires self.advance(m, v), m.advance(b, v) ensures self.advance(b, v)
    {
        assert forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) implies (b.entries@.contains_key(k) && self.version_of(k) == b.version_of(k))
            || (self.version_of(k) == v && !b.stale(k, v)) by { if m.entries@.contains_key(k) {} if b.stale(k, v) { assert(m.stale(k, v)); } }
        assert forall|k: EntryKey| #[trigger] b.stale(k, v) implies self.stale(k, v) by { assert(m.stale(k, v)); }
    }
    proof fn swept_advance(self, b: Self, v: (u64, u32))
        requires self.swept_from(b), v.0 == b.era ensures self.advance(b, v)
    {
        assert forall|k: EntryKey| #[trigger] b.stale(k, v) implies self.stale(k, v) by { if b.entries@.contains_key(k) {} if b.refused@.contains_key(k) {} }
    }
    /// Era `era` has begun: a newer one keeps the entries and refusals until its sweep, an older one starts empty.
    spec fn started_from(self, b: Self, era: u64) -> bool {
        &&& self.era == era &&& self.era_seen_until == 0 &&& self.settled()
        &&& self.tombstones@ == Map::<EntryKey, Tombstone>::empty() &&& self.revisions@ == Map::<u32, Bitmap>::empty()
        &&& self.removed_unheld@ == Map::<EntryKey, Tombstone>::empty()
        &&& if era > b.era { self.entries@ == b.entries@ && self.refused@ == b.refused@ && self.refused_overflow == b.refused_overflow }
            else { self.refused_overflow is None && self.entries@ == Map::<EntryKey, Entry>::empty() && self.refused@ == Map::<EntryKey, Tombstone>::empty() }
    }
    /// What one part of version `v` does to a stream that was held as `b`, at unix time `secs`.
    pub closed spec fn after_part(self, b: Self, v: (u64, u32), secs: u64, accepted: bool) -> bool {
        // Fencing: an older era is not taken while the stream stands.
        &&& v.0 < b.era && !b.has_lapsed(secs) ==> !accepted && self.same_known(b)
        // Once all of it has lapsed the older era may start, with nothing of the newer one.
        &&& v.0 < b.era && b.has_lapsed(secs) ==> self.same_known(b)
                || self.era == v.0 && forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) ==> self.version_of(k) == v
        // Otherwise the era does not go back, and no entry goes back to a version older than what was known of it.
        // What was removed is remembered, or the stream says that it could not.
        &&& v.0 >= b.era ==> (self.era == b.era || self.era == v.0) && self.advance(b, v) && self.keeps(b)
    }
    /// Nothing new: the same era, and what is held was held.
    pub closed spec fn thinned(self, b: Self) -> bool {
        &&& self.era == b.era
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) ==> b.entries@.contains_key(k) && self.version_of(k) == b.version_of(k)
    }
    /// What a refresh of `(era, revision)` that expires at `expiry` does: it extends every entry,
    /// tombstone, refusal and removal of that era up to that revision, and changes nothing else.
    spec fn refreshed(self, b: Self, v: (u64, u32), expiry: u32) -> bool {
        &&& self == (StreamState { entries: self.entries, tombstones: self.tombstones, refused: self.refused, removed_unheld: self.removed_unheld, ..b })
        &&& self.maps_ok()
        &&& self.entries@ =~= b.entries@.map_values(|e: Entry| if e.era == v.0 && e.revision <= v.1 && e.expiry < expiry { Entry { expiry, ..e } } else { e })
        &&& extended(self.tombstones@, b.tombstones@, v, expiry)
        &&& extended(self.refused@, b.refused@, v, expiry)
        &&& extended(self.removed_unheld@, b.removed_unheld@, v, expiry)
    }
    proof fn refreshed_advance(self, b: Self, r: (u64, u32), expiry: u32, v: (u64, u32), p: ReceiverProfile)
        requires self.refreshed(b, r, expiry), b.wf(p) ensures self.advance(b, v), self.wf(p)
    {
        total_same(self.entries@, b.entries@);
        assert(self.entries@.dom() =~= b.entries@.dom()); assert(self.tombstones@.dom() =~= b.tombstones@.dom());
        assert(self.refused@.dom() =~= b.refused@.dom()); assert(self.removed_unheld@.dom() =~= b.removed_unheld@.dom());
        assert forall|k: EntryKey| #[trigger] b.stale(k, v) implies self.stale(k, v) by {
            if b.entries@.contains_key(k) {} if b.refused@.contains_key(k) {} if b.tombstones@.contains_key(k) {} if b.removed_unheld@.contains_key(k) {}
        }
    }
    /// The same but for entries, tombstones, refusals and removals.
    spec fn same_frame(self, b: Self) -> bool {
        &&& self.era == b.era &&& self.era_seen_until == b.era_seen_until &&& self.revisions == b.revisions &&& self.swept == b.swept
        &&& self.highest_revision == b.highest_revision
    }
    proof fn swept_swept(self, m: Self, b: Self)
        requires self.swept_from(m), m.swept_from(b) ensures self.swept_from(b)
    {
        assert forall|k: EntryKey| #[trigger] b.entries@.contains_key(k) implies self.entries@.contains_key(k) || b.entries@[k].era < b.era by { if m.entries@.contains_key(k) {} }
        assert forall|k: EntryKey| #[trigger] b.refused@.contains_key(k) implies self.refused@.contains_key(k) || b.refused@[k].era < b.era by { if m.refused@.contains_key(k) {} }
        assert forall|r: u32| #[trigger] b.revisions@.contains_key(r) implies self.revisions@[r].part_count == b.revisions@[r].part_count by { assert(m.revisions@.contains_key(r)); }
    }
    spec fn stale(self, k: EntryKey, v: (u64, u32)) -> bool {
        ||| self.tombstones@.contains_key(k) && !newer(v, (self.tombstones@[k].era, self.tombstones@[k].revision))
        ||| self.refused@.contains_key(k) && !newer(v, (self.refused@[k].era, self.refused@[k].revision))
        ||| self.removed_unheld@.contains_key(k) && !newer(v, (self.removed_unheld@[k].era, self.removed_unheld@[k].revision))
        ||| self.entries@.contains_key(k) && !newer(v, (self.entries@[k].era, self.entries@[k].revision))
    }
}

impl CapPartReceiver {
    /// The invariant, but for a sweep that may be due.
    spec fn sound(self) -> bool {
        &&& hash_map_inv(&self.streams) &&& hash_map_inv(&self.partials) &&& hash_map_inv(&self.by_peer)
        &&& forall|s: StreamId| #[trigger] self.streams@.contains_key(s) ==> self.streams@[s].wf(self.profile)
        &&& forall|id: PartialId| #[trigger] self.partials@.contains_key(id) ==> self.partial_ok(id)
        &&& self.profile.fits_usize()
        &&& self.queued()
    }
    /// The queue of a peer has only partials that it opened and that are still there.
    spec fn queued(self) -> bool {
        forall|p: u64, i: int| self.by_peer@.contains_key(p) && 0 <= i < self.by_peer@[p]@.len()
            ==> self.partials@.contains_key(#[trigger] self.by_peer@[p]@[i]) && self.partials@[self.by_peer@[p]@[i]].owner == p
    }
    /// A partial belongs to the standing era of a held stream, and to a revision that is tracked.
    spec fn partial_ok(self, id: PartialId) -> bool {
        &&& self.partials@[id].wf()
        &&& self.streams@.contains_key(id.stream)
        &&& self.streams@[id.stream].era == id.era
        &&& self.streams@[id.stream].revisions@.contains_key(id.revision)
        &&& self.partials@[id].fits(self.streams@[id.stream].revisions@[id.revision].part_count)
    }
    /// The invariant of the receiver between calls.
    pub closed spec fn wf(self) -> bool {
        &&& self.sound()
        &&& forall|s: StreamId| #[trigger] self.streams@.contains_key(s) ==> self.streams@[s].settled()
    }
    /// The same streams; a due sweep may have run, and where none was due nothing known has changed.
    /// Parts may be missing that were there.
    spec fn calm(self, b: Self) -> bool {
        &&& self.loose(b)
        &&& forall|s: StreamId| #[trigger] b.streams@.contains_key(s) && b.streams@[s].settled() ==> self.streams@[s].settled()
    }
    /// The same, but whether streams say that they are complete is not settled.
    spec fn loose(self, b: Self) -> bool {
        &&& self.profile == b.profile &&& self.interest == b.interest
        &&& forall|s: StreamId| #[trigger] self.streams@.contains_key(s) <==> b.streams@.contains_key(s)
        &&& forall|s: StreamId| #[trigger] b.streams@.contains_key(s) ==> self.streams@[s].swept_from(b.streams@[s])
        &&& forall|s: StreamId| #[trigger] b.streams@.contains_key(s) && b.streams@[s].swept_up()
                ==> self.streams@[s].swept_up() && self.streams@[s].same_known(b.streams@[s])
    }
    proof fn loose_loose(self, m: Self, b: Self)
        requires self.loose(m), m.loose(b) ensures self.loose(b)
    {
        assert forall|s: StreamId| #[trigger] b.streams@.contains_key(s) implies self.streams@[s].swept_from(b.streams@[s])
            && (b.streams@[s].swept_up() ==> self.streams@[s].swept_up() && self.streams@[s].same_known(b.streams@[s])) by { assert(m.streams@.contains_key(s)); self.streams@[s].swept_swept(m.streams@[s], b.streams@[s]); }
    }
    proof fn calm_calm(self, m: Self, b: Self)
        requires self.calm(m), m.calm(b) ensures self.calm(b)
    {
        self.loose_loose(m, b);
        assert forall|s: StreamId| #[trigger] b.streams@.contains_key(s) && b.streams@[s].settled() implies self.streams@[s].settled() by { assert(m.streams@.contains_key(s)); }
    }
    /// Only stream `s` may have changed.
    spec fn only(self, b: Self, s: StreamId) -> bool {
        &&& self.profile == b.profile &&& self.interest == b.interest
        &&& forall|x: StreamId| #[trigger] self.streams@.contains_key(x) <==> b.streams@.contains_key(x)
        &&& forall|x: StreamId| #[trigger] b.streams@.contains_key(x) && x != s ==> self.streams@[x] == b.streams@[x]
    }
    /// If the era of `s` still stands, nothing of it was received but `part`, if that is of the era.
    pub closed spec fn regains(self, b: Self, s: StreamId, part: Part<'_>) -> bool {
        self.streams@.contains_key(s) && b.streams@.contains_key(s) && self.streams@[s].era == b.streams@[s].era
            ==> self.streams@[s].regained(b.streams@[s], if part.header.era == self.streams@[s].era { part.brings() } else { None })
    }
    /// What `receive` does with a part of version `v` for stream `s`.
    pub closed spec fn received(self, b: Self, s: StreamId, v: (u64, u32), secs: u64, accepted: bool) -> bool {
        // Another stream may be evicted to make room; if it is still held, nothing known of it has changed.
        &&& forall|x: StreamId| #[trigger] self.streams@.contains_key(x) && x != s ==> b.streams@.contains_key(x) && self.streams@[x].same_known(b.streams@[x])
        &&& b.streams@.contains_key(s) ==> self.streams@.contains_key(s) && self.streams@[s].after_part(b.streams@[s], v, secs, accepted)
        &&& !b.streams@.contains_key(s) && self.streams@.contains_key(s) ==> self.streams@[s].era == v.0
                && forall|k: EntryKey| #[trigger] self.streams@[s].entries@.contains_key(k) ==> self.streams@[s].version_of(k) == v
    }
    /// Since the part's era stood in `m`: other streams are the same, `s` has advanced.
    spec fn grown(self, m: Self, s: StreamId, v: (u64, u32)) -> bool {
        &&& forall|x: StreamId| #[trigger] self.streams@.contains_key(x) <==> m.streams@.contains_key(x)
        &&& forall|x: StreamId| #[trigger] m.streams@.contains_key(x) && x != s ==> self.streams@[x].settled() && self.streams@[x].same_known(m.streams@[x])
        &&& self.streams@[s].era == m.streams@[s].era &&& self.streams@[s].advance(m.streams@[s], v) &&& self.streams@[s].keeps(m.streams@[s])
    }
    proof fn grown_moved(self, n: Self, m: Self, s: StreamId, v: (u64, u32))
        requires self.moved(n, s, v), n.grown(m, s, v), m.streams@.contains_key(s) ensures self.grown(m, s, v)
    {
        assert(n.streams@.contains_key(s));
        assert forall|x: StreamId| #[trigger] m.streams@.contains_key(x) && x != s implies self.streams@[x].settled() && self.streams@[x].same_known(m.streams@[x]) by { assert(n.streams@.contains_key(x)); }
        self.streams@[s].advance_advance(n.streams@[s], m.streams@[s], v);
    }
    proof fn reranked_moved(self, b: Self, s: StreamId, v: (u64, u32))
        requires self.reranked(b), self.profile == b.profile ensures self.moved(b, s, v)
    {
        if b.streams@.contains_key(s) {
            let (x, y) = (self.streams@[s], b.streams@[s]);
            assert forall|k: EntryKey| #[trigger] y.stale(k, v) implies x.stale(k, v) by {}
        }
    }
    proof fn received_grown(self, m: Self, b: Self, s: StreamId, v: (u64, u32), secs: u64)
        requires m.received(b, s, v, secs, true), self.grown(m, s, v), m.streams@.contains_key(s), m.streams@[s].era == v.0
        ensures self.received(b, s, v, secs, true)
    {
        assert(self.streams@.contains_key(s));
        assert forall|x: StreamId| #[trigger] self.streams@.contains_key(x) && x != s implies b.streams@.contains_key(x) && self.streams@[x].same_known(b.streams@[x]) by { assert(m.streams@.contains_key(x)); }
        if b.streams@.contains_key(s) {
            if v.0 >= b.streams@[s].era { self.streams@[s].advance_advance(m.streams@[s], b.streams@[s], v); }
        }
        assert forall|k: EntryKey| #[trigger] self.streams@[s].entries@.contains_key(k) && m.streams@[s].entries@.contains_key(k) implies
            self.streams@[s].version_of(k) == v || self.streams@[s].version_of(k) == m.streams@[s].version_of(k) by {}
    }
    /// The partials that expired first changed nothing that is known.
    proof fn received_calm(self, m: Self, b: Self, s: StreamId, v: (u64, u32), secs: u64, accepted: bool)
        requires self.received(m, s, v, secs, accepted), m.calm(b), b.wf() ensures self.received(b, s, v, secs, accepted)
    {
        assert forall|x: StreamId| #[trigger] self.streams@.contains_key(x) && x != s implies b.streams@.contains_key(x) && self.streams@[x].same_known(b.streams@[x]) by { assert(m.streams@.contains_key(x)); }
        if b.streams@.contains_key(s) {
            assert(m.streams@.contains_key(s));
            let (x, y) = (m.streams@[s], b.streams@[s]);
            assert(x.same_known(y));
            assert(x.has_lapsed(secs) == y.has_lapsed(secs));
            assert forall|k: EntryKey| #[trigger] y.stale(k, v) == x.stale(k, v) by {}
            assert forall|k: EntryKey, w: (u64, u32), t: int| #[trigger] y.recalls(k, w, t) == x.recalls(k, w, t) by {}
            assert(self.streams@[s].after_part(x, v, secs, accepted));
        }
    }
    /// What every call but `receive` does: streams and entries may leave, and nothing else about them changes.
    pub closed spec fn thinner(self, b: Self) -> bool {
        &&& self.profile == b.profile
        &&& forall|x: StreamId| #[trigger] self.streams@.contains_key(x) ==> b.streams@.contains_key(x) && self.streams@[x].thinned(b.streams@[x])
    }
    proof fn thinner_thinner(self, m: Self, b: Self)
        requires self.thinner(m), m.thinner(b) ensures self.thinner(b)
    {
        assert forall|x: StreamId| #[trigger] self.streams@.contains_key(x) implies b.streams@.contains_key(x) && self.streams@[x].thinned(b.streams@[x]) by {
            assert(m.streams@.contains_key(x));
            assert forall|k: EntryKey| #[trigger] self.streams@[x].entries@.contains_key(k) implies b.streams@[x].entries@.contains_key(k)
                && self.streams@[x].version_of(k) == b.streams@[x].version_of(k) by { assert(m.streams@[x].entries@.contains_key(k)); }
        }
    }
    /// Streams may leave, and nothing known of the others has changed.
    pub closed spec fn undisturbed(self, b: Self) -> bool {
        forall|x: StreamId| #[trigger] self.streams@.contains_key(x) ==> b.streams@.contains_key(x) && self.streams@[x].same_known(b.streams@[x])
    }
    pub closed spec fn aged(self, b: Self, secs: u64) -> bool {
        forall|x: StreamId| #[trigger] self.streams@.contains_key(x) ==> b.streams@.contains_key(x) && self.streams@[x].aged(b.streams@[x], secs)
    }
    proof fn aged_aged(self, m: Self, b: Self, secs: u64)
        requires self.aged(m, secs), m.aged(b, secs) ensures self.aged(b, secs)
    {
        assert forall|x: StreamId| #[trigger] self.streams@.contains_key(x) implies b.streams@.contains_key(x) && self.streams@[x].aged(b.streams@[x], secs) by { assert(m.streams@.contains_key(x)); }
    }
    /// Stream `s` recalls each removal in `part` until the part expires, but for a key it held at the version of the part.
    pub closed spec fn buried(self, b: Self, s: StreamId, part: Part<'_>, now: Now) -> bool {
        forall|k: EntryKey| #[trigger] part.removes(k, b.interest)
            && !(b.streams@.contains_key(s) && b.streams@[s].holds_at(k, (part.header.era, part.header.revision)))
            ==> self.streams@.contains_key(s) && self.streams@[s].recalls(k, (part.header.era, part.header.revision), b.profile.clamped(part.header.expiry, now) as int)
    }
    /// Only ranks have changed.
    spec fn reranked(self, b: Self) -> bool {
        &&& forall|x: StreamId| #[trigger] self.streams@.contains_key(x) <==> b.streams@.contains_key(x)
        &&& forall|x: StreamId| #[trigger] b.streams@.contains_key(x) ==> self.streams@[x] == (StreamState { rank: self.streams@[x].rank, ..b.streams@[x] })
    }
    spec fn took(self, b: Self, s: StreamId, v: (u64, u32)) -> bool {
        &&& self.only(b, s)
        &&& b.streams@.contains_key(s) ==> self.streams@[s].same_frame(b.streams@[s]) && self.streams@[s].advance(b.streams@[s], v)
    }
    proof fn took_took(self, m: Self, b: Self, s: StreamId, v: (u64, u32))
        requires self.took(m, s, v), m.took(b, s, v) ensures self.took(b, s, v)
    {
        assert forall|x: StreamId| #[trigger] b.streams@.contains_key(x) && x != s implies self.streams@[x] == b.streams@[x] by { assert(m.streams@.contains_key(x)); }
        if b.streams@.contains_key(s) { assert(m.streams@.contains_key(s)); self.streams@[s].advance_advance(m.streams@[s], b.streams@[s], v); }
    }
    /// Taking in version `v` for stream `s`: other streams are at most settled, `s` advances.
    spec fn moved(self, b: Self, s: StreamId, v: (u64, u32)) -> bool {
        &&& self.profile == b.profile
        &&& forall|x: StreamId| #[trigger] self.streams@.contains_key(x) <==> b.streams@.contains_key(x)
        &&& forall|x: StreamId| #[trigger] b.streams@.contains_key(x) && x != s && b.streams@[x].settled()
                ==> self.streams@[x].settled() && self.streams@[x].same_known(b.streams@[x])
        &&& b.streams@.contains_key(s) ==> self.streams@[s].era == b.streams@[s].era
            && self.streams@[s].same_revisions(b.streams@[s]) && self.streams@[s].advance(b.streams@[s], v) && self.streams@[s].keeps(b.streams@[s])
    }
    proof fn moved_moved(self, m: Self, b: Self, s: StreamId, v: (u64, u32))
        requires self.moved(m, s, v), m.moved(b, s, v) ensures self.moved(b, s, v)
    {
        assert forall|x: StreamId| #[trigger] b.streams@.contains_key(x) && x != s && b.streams@[x].settled()
            implies self.streams@[x].settled() && self.streams@[x].same_known(b.streams@[x]) by { assert(m.streams@.contains_key(x)); }
        if b.streams@.contains_key(s) {
            assert(m.streams@.contains_key(s));
            self.streams@[s].advance_advance(m.streams@[s], b.streams@[s], v);
            assert forall|r: u32| #[trigger] b.streams@[s].revisions@.contains_key(r) implies self.streams@[s].revisions@[r].part_count == b.streams@[s].revisions@[r].part_count by { assert(m.streams@[s].revisions@.contains_key(r)); }
        }
    }
    proof fn took_moved(self, b: Self, s: StreamId, v: (u64, u32))
        requires self.took(b, s, v), b.streams@.contains_key(s) ==> self.streams@[s].keeps(b.streams@[s]) ensures self.moved(b, s, v)
    {}
    proof fn calm_moved(self, b: Self, s: StreamId, v: (u64, u32))
        requires self.calm(b), b.streams@.contains_key(s) ==> b.streams@[s].era == v.0 ensures self.moved(b, s, v)
    { if b.streams@.contains_key(s) { self.streams@[s].swept_advance(b.streams@[s], v); self.streams@[s].swept_keeps(b.streams@[s]); } }
    /// No partial is new or changed.
    spec fn partials_from(self, b: Self) -> bool {
        forall|id: PartialId| #[trigger] self.partials@.contains_key(id) ==> b.partials@.contains_key(id) && self.partials@[id] == b.partials@[id]
    }
}

// Must FAIL to verify: if it passes, the assumptions contradict each other. `cargo nocap check`
// runs it by itself.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use all_keys;
    // What the assumptions are about, unfolded: a contradiction behind an opaque definition would
    // not show otherwise.
    reveal(vstd::laws_eq::obeys_eq_spec_properties); reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord); reveal(vstd::laws_cmp::obeys_cmp_ord);
    assert(obeys_key_model::<EntryKey>()); assert(obeys_key_model::<StreamId>()); assert(obeys_key_model::<PartialId>());
}
}
