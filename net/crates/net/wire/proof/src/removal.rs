//! A removed entry stays removed. A child of the receiver's module, so that it can read the contracts
//! there; nothing in Net calls it.
use super::fencing::*;
use super::*;
verus! {
/// The key of entry `(kind, id)` in `scope`: a hash of the three, of which only that is used.
pub(super) open spec fn key_in(r: EntryRecord<'_>, scope: u16) -> EntryKey { crate::cap_part::record::pack::key_of_entry(scope, r.kind.0, r.id@) }

/// `m` has `k` at version `w` or later, until `t` or later.
pub(super) open spec fn has(m: Map<EntryKey, Tombstone>, k: EntryKey, w: (u64, u32), t: int) -> bool {
    m.contains_key(k) && !newer(w, (m[k].era, m[k].revision)) && m[k].expiry >= t
}
/// Until when `m` has `k`, if at a version of `era`.
pub(super) open spec fn until_in(m: Map<EntryKey, Tombstone>, k: EntryKey, era: u64) -> u32 { if m.contains_key(k) && m[k].era == era { m[k].expiry } else { 0 } }
/// The revision at which `m` has `k`, if of `era`.
pub(super) open spec fn said_in(m: Map<EntryKey, Tombstone>, k: EntryKey, era: u64) -> u32 { if m.contains_key(k) && m[k].era == era { m[k].revision } else { 0 } }
pub(super) open spec fn later(a: u32, b: u32) -> u32 { if a > b { a } else { b } }
/// The stream could not remember some refusal or removal of `w`'s era or a later one.
pub(super) open spec fn lost(overflow: Option<u64>, w: (u64, u32)) -> bool { overflow matches Some(at) && at >= w.0 }
#[verifier::opaque]
pub(super) open spec fn recalled(era: u64, overflow: Option<u64>, entries: Map<EntryKey, Entry>, tombstones: Map<EntryKey, Tombstone>,
    refused: Map<EntryKey, Tombstone>, removed: Map<EntryKey, Tombstone>, k: EntryKey, w: (u64, u32), t: int) -> bool {
    &&& era >= w.0
    &&& lost(overflow, w) || {
        &&& entries.contains_key(k) ==> newer((entries[k].era, entries[k].revision), w)
        &&& era > w.0 || has(tombstones, k, w, t) || has(refused, k, w, t) || has(removed, k, w, t) || entries.contains_key(k) && entries[k].expiry >= t
    }
}

impl StreamState {
    /// The stream holds no entry for `k` of version `w` or older, and takes none in before `t`: until then or
    /// later it knows `k` at `w` or later, or its era is a later one. Or it says that it could not remember.
    pub(super) open spec fn recalls(self, k: EntryKey, w: (u64, u32), t: int) -> bool {
        recalled(self.era, self.refused_overflow, self.entries@, self.tombstones@, self.refused@, self.removed_unheld@, k, w, t)
    }
    /// The stream knows `k` at `w` or later, until `t` or later.
    pub(super) open spec fn knows_at(self, k: EntryKey, w: (u64, u32), t: int) -> bool {
        ||| has(self.tombstones@, k, w, t) ||| has(self.refused@, k, w, t) ||| has(self.removed_unheld@, k, w, t)
        ||| self.entries@.contains_key(k) && !newer(w, self.version_of(k)) && self.entries@[k].expiry >= t
    }
    /// All that `b` recalls is recalled still, until the same time or later.
    pub(super) open spec fn keeps(self, b: Self) -> bool { forall|k: EntryKey, w: (u64, u32), t: int| #[trigger] b.recalls(k, w, t) ==> self.recalls(k, w, t) }
    /// The stream holds `k` at version `w` exactly.
    pub(super) open spec fn holds_at(self, k: EntryKey, w: (u64, u32)) -> bool { self.entries@.contains_key(k) && self.version_of(k) == w }
    /// Until when something is known of `k` in the stream's era.
    pub(super) open spec fn until(self, k: EntryKey) -> u32 {
        let entry = if self.entries@.contains_key(k) && self.entries@[k].era == self.era { self.entries@[k].expiry } else { 0 };
        later(later(later(entry, until_in(self.tombstones@, k, self.era)), until_in(self.refused@, k, self.era)), until_in(self.removed_unheld@, k, self.era))
    }
    /// The latest revision at which something is known of `k` in the stream's era.
    pub(super) open spec fn said(self, k: EntryKey) -> u32 {
        let entry = if self.entries@.contains_key(k) && self.entries@[k].era == self.era { self.entries@[k].revision } else { 0 };
        later(later(later(entry, said_in(self.tombstones@, k, self.era)), said_in(self.refused@, k, self.era)), said_in(self.removed_unheld@, k, self.era))
    }
    /// What is remembered of `k`, once `v` is to be remembered until `expiry`.
    pub(super) open spec fn memory(self, k: EntryKey, v: (u64, u32), expiry: u32) -> Tombstone {
        if self.removed_unheld@.contains_key(k) {
            let held = self.removed_unheld@[k];
            if newer((held.era, held.revision), v) { Tombstone { expiry: later(expiry, held.expiry), ..held } }
            else { Tombstone { era: v.0, revision: v.1, expiry: later(expiry, held.expiry) } }
        } else { Tombstone { era: v.0, revision: v.1, expiry } }
    }
    /// `k` is remembered at `v` until `expiry`, or the stream says that it could not.
    pub(super) open spec fn remembered(self, b: Self, k: EntryKey, v: (u64, u32), expiry: u32) -> bool {
        ||| self.refused_overflow == Some(v.0) && self.removed_unheld@ == b.removed_unheld@
        ||| self.refused_overflow == b.refused_overflow && self.removed_unheld@ == b.removed_unheld@.insert(k, b.memory(k, v, expiry))
    }
    /// Only what is known of `key` may have changed, or that something could not be remembered.
    pub(super) open spec fn but_for(self, b: Self, key: EntryKey) -> bool {
        &&& self.era == b.era
        &&& self.refused_overflow == b.refused_overflow || self.refused_overflow == Some(b.era)
        &&& self.entries@.remove(key) =~= b.entries@.remove(key) &&& self.tombstones@.remove(key) =~= b.tombstones@.remove(key)
        &&& self.refused@.remove(key) =~= b.refused@.remove(key) &&& self.removed_unheld@.remove(key) =~= b.removed_unheld@.remove(key)
    }
    /// The version of a record of `key` was taken in and is known until `until`, or that was not possible and the stream says so.
    pub(super) open spec fn noted(self, key: EntryKey, v: (u64, u32), until: u32) -> bool {
        ||| self.refused_overflow == Some(v.0)
        ||| self.knows_at(key, v, until as int) && (self.entries@.contains_key(key) ==> self.version_of(key) == v)
    }
    pub(super) proof fn record_keeps(self, b: Self, key: EntryKey, v: (u64, u32), until: u32)
        requires self.but_for(b, key), self.noted(key, v, until), b.era == v.0, !b.stale(key, v), until >= b.until(key), b.eras_ok()
        ensures self.keeps(b), !self.entries@.contains_key(key) ==> forall|t: int| t <= until ==> #[trigger] self.recalls(key, v, t),
            forall|k: EntryKey| #[trigger] self.holds_at(k, v) ==> k == key || b.holds_at(k, v),
    {
        reveal(recalled);
        assert forall|k: EntryKey| #[trigger] self.holds_at(k, v) implies k == key || b.holds_at(k, v) by { if k != key { others(self.entries@, b.entries@, key, k); } }
        assert forall|k: EntryKey, w: (u64, u32), t: int| #[trigger] b.recalls(k, w, t) implies self.recalls(k, w, t) by {
            if k != key { others(self.entries@, b.entries@, key, k); others(self.tombstones@, b.tombstones@, key, k);
                others(self.refused@, b.refused@, key, k); others(self.removed_unheld@, b.removed_unheld@, key, k); }
        }
    }
    /// An entry of `key` was taken in at `v`. If something was known of the key for longer than it stands, that is remembered.
    pub(super) proof fn entry_keeps(self, b: Self, key: EntryKey, v: (u64, u32))
        requires self.but_for(b, key), self.holds_at(key, v), b.era == v.0, !b.stale(key, v), b.eras_ok(),
            self.entries@[key].expiry >= b.until(key) || self.refused_overflow == Some(v.0) || has(self.removed_unheld@, key, (b.era, b.said(key)), b.until(key) as int),
        ensures self.keeps(b), forall|k: EntryKey| #[trigger] self.holds_at(k, v) ==> k == key || b.holds_at(k, v),
    {
        reveal(recalled);
        assert forall|k: EntryKey| #[trigger] self.holds_at(k, v) implies k == key || b.holds_at(k, v) by { if k != key { others(self.entries@, b.entries@, key, k); } }
        assert forall|k: EntryKey, w: (u64, u32), t: int| #[trigger] b.recalls(k, w, t) implies self.recalls(k, w, t) by {
            if k != key { others(self.entries@, b.entries@, key, k); others(self.tombstones@, b.tombstones@, key, k);
                others(self.refused@, b.refused@, key, k); others(self.removed_unheld@, b.removed_unheld@, key, k); }
        }
    }
    /// A record that is old news changes nothing that is held, and a removal among them is known until it expires.
    pub(super) proof fn old_news(self, b: Self, k: EntryKey, v: (u64, u32), expiry: u32, removal: bool, p: ReceiverProfile)
        requires b.stale(k, v), b.wf(p), b.era == v.0, self.maps_ok(), self.refused@.len() + self.removed_unheld@.len() <= p.max_entries_per_stream,
            self == b || self == (StreamState { removed_unheld: self.removed_unheld, refused_overflow: self.refused_overflow, ..b }) && self.remembered(b, k, v, expiry),
            removal ==> b.knows_at(k, v, expiry as int) || self.remembered(b, k, v, expiry),
        ensures self.wf(p), self.keeps(b), self.advance(b, v), removal && !b.holds_at(k, v) ==> self.recalls(k, v, expiry as int),
            forall|x: EntryKey| #[trigger] self.holds_at(x, v) ==> b.holds_at(x, v),
    { reveal(recalled); }
    pub(super) proof fn swept_keeps(self, b: Self)
        requires self.swept_from(b) ensures self.keeps(b)
    { reveal(recalled); assert forall|k: EntryKey, w: (u64, u32), t: int| #[trigger] b.recalls(k, w, t) implies self.recalls(k, w, t) by { if b.entries@.contains_key(k) {} if b.refused@.contains_key(k) {} } }
    pub(super) proof fn refreshed_keeps(self, b: Self, r: (u64, u32), expiry: u32)
        requires self.refreshed(b, r, expiry) ensures self.keeps(b), forall|k: EntryKey, w: (u64, u32)| #[trigger] self.holds_at(k, w) ==> b.holds_at(k, w)
    { reveal(recalled); }
    pub(super) proof fn started_keeps(self, b: Self, era: u64)
        requires self.started_from(b, era), era > b.era ensures self.keeps(b)
    { reveal(recalled); }
    /// What is recalled until after a tick is recalled after it.
    pub(super) proof fn aged_recalls(self, b: Self, secs: u64, k: EntryKey, w: (u64, u32), t: int)
        requires self.aged(b, secs), b.recalls(k, w, t), secs < t || b.recalls(k, w, secs + 1) ensures self.recalls(k, w, t)
    { reveal(recalled); }
    /// What a tick at `secs` does: what has expired may leave, and nothing else changes.
    pub(super) open spec fn aged(self, b: Self, secs: u64) -> bool {
        &&& self.era == b.era &&& self.refused_overflow == b.refused_overflow
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) ==> b.entries@.contains_key(k) && self.entries@[k] == b.entries@[k]
        &&& forall|k: EntryKey| #[trigger] b.entries@.contains_key(k) && b.entries@[k].expiry > secs ==> self.entries@.contains_key(k)
        &&& outlived(self.tombstones@, b.tombstones@, secs) &&& outlived(self.refused@, b.refused@, secs) &&& outlived(self.removed_unheld@, b.removed_unheld@, secs)
        &&& self.regained(b, None)
        &&& forall|k: EntryKey| #[trigger] b.entries@.contains_key(k) && !self.entries@.contains_key(k) && b.entries@[k].era == b.era ==> self.lacks_all(b.entries@[k].revision)
        &&& self.lapsed_with(b.tombstones@, self.tombstones@) &&& self.lapsed_with(b.refused@, self.refused@) &&& self.lapsed_with(b.removed_unheld@, self.removed_unheld@)
    }
    /// No part of revision `r` counts as received.
    pub(super) open spec fn lacks_all(self, r: u32) -> bool { forall|p: int| !#[trigger] self.owns(r, p) }
    /// What was in `b` and is not in `a` any more, of the stream's era, takes the revision that said it with it.
    pub(super) open spec fn lapsed_with(self, b: Map<EntryKey, Tombstone>, a: Map<EntryKey, Tombstone>) -> bool {
        forall|k: EntryKey| #[trigger] b.contains_key(k) && !a.contains_key(k) && b[k].era == self.era ==> self.lacks_all(b[k].revision)
    }
    /// `m` had what expired taken out, and then the revisions that `all` names lapsed.
    pub(super) proof fn lapse_aged(self, m: Self, b: Self, secs: u64, named: Seq<u32>, all: Seq<u32>)
        requires
            self.era == b.era, m.era == b.era, self.refused_overflow == b.refused_overflow,
            self.entries@ == m.entries@, self.tombstones@ == m.tombstones@, self.refused@ == m.refused@, self.removed_unheld@ == m.removed_unheld@,
            forall|k: EntryKey| #[trigger] m.entries@.contains_key(k) ==> b.entries@.contains_key(k) && m.entries@[k] == b.entries@[k],
            forall|k: EntryKey| #[trigger] b.entries@.contains_key(k) && !m.entries@.contains_key(k)
                ==> b.entries@[k].expiry <= secs && (b.entries@[k].era == b.era ==> all.contains(b.entries@[k].revision)),
            outlived(m.tombstones@, b.tombstones@, secs), outlived(m.refused@, b.refused@, secs), outlived(m.removed_unheld@, b.removed_unheld@, secs),
            expired_named(b.tombstones@, b.era, secs, named), expired_named(b.refused@, b.era, secs, named), expired_named(b.removed_unheld@, b.era, secs, named),
            named.len() <= all.len(), forall|i: int| 0 <= i < named.len() ==> #[trigger] all[i] == named[i],
            self.regained(b, None), forall|i: int, p: int| 0 <= i < all.len() ==> !#[trigger] self.owns(#[trigger] all[i], p),
        ensures self.aged(b, secs)
    {
        assert forall|r: u32| #[trigger] all.contains(r) implies self.lacks_all(r) by { let i = choose|i: int| 0 <= i < all.len() && all[i] == r; assert(forall|p: int| !#[trigger] self.owns(all[i], p)); }
        assert forall|r: u32| #[trigger] named.contains(r) implies all.contains(r) by { let i = choose|i: int| 0 <= i < named.len() && named[i] == r; assert(all[i] == r); }
        assert forall|k: EntryKey| #[trigger] b.tombstones@.contains_key(k) && !self.tombstones@.contains_key(k) && b.tombstones@[k].era == self.era implies self.lacks_all(b.tombstones@[k].revision) by { assert(named.contains(b.tombstones@[k].revision)); }
        assert forall|k: EntryKey| #[trigger] b.refused@.contains_key(k) && !self.refused@.contains_key(k) && b.refused@[k].era == self.era implies self.lacks_all(b.refused@[k].revision) by { assert(named.contains(b.refused@[k].revision)); }
        assert forall|k: EntryKey| #[trigger] b.removed_unheld@.contains_key(k) && !self.removed_unheld@.contains_key(k) && b.removed_unheld@[k].era == self.era implies self.lacks_all(b.removed_unheld@[k].revision) by { assert(named.contains(b.removed_unheld@[k].revision)); }
    }
    /// After a tick the stream still recalls what it did, or all of a revision that said so, or something newer, counts as missing.
    pub(super) proof fn aged_or_lapsed(self, b: Self, secs: u64, k: EntryKey, w: (u64, u32)) -> (u: u32)
        requires self.aged(b, secs), b.recalls(k, w, 0), b.era == w.0, b.eras_ok()
        ensures self.recalls(k, w, 0) || (w.1 <= u <= self.highest_revision && self.lacks_all(u))
    {
        reveal(recalled);
        if has(b.tombstones@, k, w, 0) { b.tombstones@[k].revision } else if has(b.refused@, k, w, 0) { b.refused@[k].revision }
        else if has(b.removed_unheld@, k, w, 0) { b.removed_unheld@[k].revision } else { b.entries@[k].revision }
    }
}
pub(super) proof fn in_sum(x: Seq<u32>, y: Seq<u32>, z: Seq<u32>)
    ensures forall|r: u32| #[trigger] x.contains(r) ==> (x + y + z).contains(r), forall|r: u32| #[trigger] y.contains(r) ==> (x + y + z).contains(r), forall|r: u32| #[trigger] z.contains(r) ==> (x + y + z).contains(r),
{
    let all = x + y + z;
    assert forall|r: u32| #[trigger] x.contains(r) implies all.contains(r) by { let i = choose|i: int| 0 <= i < x.len() && x[i] == r; assert(all[i] == r); }
    assert forall|r: u32| #[trigger] y.contains(r) implies all.contains(r) by { let i = choose|i: int| 0 <= i < y.len() && y[i] == r; assert(all[x.len() + i] == r); }
    assert forall|r: u32| #[trigger] z.contains(r) implies all.contains(r) by { let i = choose|i: int| 0 <= i < z.len() && z[i] == r; assert(all[x.len() + y.len() + i] == r); }
}
/// `revisions` has the revision of each of `m` that is of `era` and has expired at `secs`.
pub(super) open spec fn expired_named(m: Map<EntryKey, Tombstone>, era: u64, secs: u64, revisions: Seq<u32>) -> bool {
    forall|k: EntryKey| #[trigger] m.contains_key(k) && m[k].era == era && m[k].expiry <= secs ==> revisions.contains(m[k].revision)
}
pub(super) open spec fn outlived(a: Map<EntryKey, Tombstone>, b: Map<EntryKey, Tombstone>, secs: u64) -> bool {
    &&& forall|k: EntryKey| #[trigger] a.contains_key(k) ==> b.contains_key(k) && a[k] == b[k]
    &&& forall|k: EntryKey| #[trigger] b.contains_key(k) && b[k].expiry > secs ==> a.contains_key(k)
}
proof fn others<V>(a: Map<EntryKey, V>, b: Map<EntryKey, V>, key: EntryKey, k: EntryKey)
    requires a.remove(key) == b.remove(key), k != key ensures a.contains_key(k) == b.contains_key(k), a.contains_key(k) ==> a[k] == b[k]
{
    assert(a.remove(key).contains_key(k) == a.contains_key(k)); assert(b.remove(key).contains_key(k) == b.contains_key(k));
    if a.contains_key(k) { assert(a.remove(key)[k] == a[k]); assert(b.remove(key)[k] == b[k]); }
}

impl Part<'_> {
    /// The part has a removal of `k`, of a kind in `interest`, and no upsert of it.
    pub(super) open spec fn removes(self, k: EntryKey, interest: KindInterest) -> bool {
        self.payload matches PartPayload::Records(records) && {
            &&& exists|i: int| 0 <= i < records@.len() && #[trigger] is_removal(records@[i], self.header.scope, k, interest)
            &&& forall|i: int| 0 <= i < records@.len() && key_in(#[trigger] records@[i], self.header.scope) == k ==> records@[i].body is None
        }
    }
}
pub(super) open spec fn is_removal(r: EntryRecord<'_>, scope: u16, k: EntryKey, interest: KindInterest) -> bool {
    r.body is None && key_in(r, scope) == k && interest.keeps(r.kind)
}

/// What applying record `r` at `v` does to a stream: it recalls what it did, and the removal if `r` is one; and it holds nothing
/// new at `v` but `r`. `expiry` is that of the part.
pub(super) open spec fn applied(now: StreamState, was: StreamState, r: EntryRecord<'_>, scope: u16, v: (u64, u32), expiry: u32, interest: KindInterest) -> bool {
    let k = key_in(r, scope);
    &&& now.keeps(was)
    &&& r.body is None && interest.keeps(r.kind) && !was.holds_at(k, v) ==> now.recalls(k, v, expiry as int)
    &&& forall|x: EntryKey| #[trigger] now.holds_at(x, v) ==> was.holds_at(x, v) || (x == k && r.body is Some)
}
/// The same for the first `n` of `records`. Of a key that is both removed and asserted nothing is said. Opaque, because the
/// solver gets lost in it inside a long function.
#[verifier::opaque]
pub(super) open spec fn applied_all(now: StreamState, start: StreamState, records: Seq<EntryRecord<'_>>, n: int, scope: u16, v: (u64, u32), expiry: u32, interest: KindInterest) -> bool {
    &&& forall|x: EntryKey| #[trigger] now.holds_at(x, v) ==> start.holds_at(x, v)
            || exists|i: int| 0 <= i < n && key_in(#[trigger] records[i], scope) == x && records[i].body is Some
    &&& forall|i: int| 0 <= i < n && (#[trigger] records[i]).body is None && interest.keeps(records[i].kind)
            && !start.holds_at(key_in(records[i], scope), v)
            && (forall|j: int| 0 <= j < records.len() && key_in(#[trigger] records[j], scope) == key_in(records[i], scope) ==> records[j].body is None)
            ==> now.recalls(key_in(records[i], scope), v, expiry as int)
}
pub(super) proof fn applied_none(start: StreamState, records: Seq<EntryRecord<'_>>, scope: u16, v: (u64, u32), expiry: u32, interest: KindInterest)
    ensures applied_all(start, start, records, 0, scope, v, expiry, interest)
{ reveal(applied_all); }
pub(super) proof fn applied_next(now: StreamState, was: StreamState, start: StreamState, records: Seq<EntryRecord<'_>>, n: int, scope: u16, v: (u64, u32), expiry: u32, interest: KindInterest)
    requires 0 <= n < records.len(), applied_all(was, start, records, n, scope, v, expiry, interest), applied(now, was, records[n], scope, v, expiry, interest)
    ensures applied_all(now, start, records, n + 1, scope, v, expiry, interest)
{
    reveal(applied_all);
    assert forall|x: EntryKey| #[trigger] now.holds_at(x, v) implies start.holds_at(x, v)
        || exists|i: int| 0 <= i < n + 1 && key_in(#[trigger] records[i], scope) == x && records[i].body is Some by {
        if !was.holds_at(x, v) { assert(key_in(records[n], scope) == x && records[n].body is Some); }
        else if !start.holds_at(x, v) {
            let i = choose|i: int| 0 <= i < n && key_in(#[trigger] records[i], scope) == x && records[i].body is Some;
            assert(key_in(records[i], scope) == x);
        }
    }
    assert forall|i: int| 0 <= i < n + 1 && (#[trigger] records[i]).body is None && interest.keeps(records[i].kind)
        && !start.holds_at(key_in(records[i], scope), v)
        && (forall|j: int| 0 <= j < records.len() && key_in(#[trigger] records[j], scope) == key_in(records[i], scope) ==> records[j].body is None)
        implies now.recalls(key_in(records[i], scope), v, expiry as int) by {
        let k = key_in(records[i], scope);
        if i < n { assert(was.recalls(k, v, expiry as int)); }
        else if was.holds_at(k, v) {
            let j = choose|j: int| 0 <= j < n && key_in(#[trigger] records[j], scope) == k && records[j].body is Some;
            assert(records[j].body is None);
        }
    }
}

/// Every tick comes before `t`, or else before what `s` knows of `k`, at version `w` or later, has expired.
spec fn outlasts(states: Seq<CapPartReceiver>, calls: Seq<Call<'_>>, s: StreamId, k: EntryKey, w: (u64, u32), t: int) -> bool {
    forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i] matches Call::Tick { now } ==> now.secs() < t || states[i].streams@[s].recalls(k, w, now.secs() + 1))
}
/// `s` recalls `k` at `w` until `t` after any calls.
proof fn recalled_throughout(states: Seq<CapPartReceiver>, calls: Seq<Call<'_>>, s: StreamId, k: EntryKey, w: (u64, u32), t: int, n: int)
    requires 0 <= n <= calls.len(), states.len() == calls.len() + 1, stood(states, calls, s), outlasts(states, calls, s, k, w, t),
        states[0].streams@[s].recalls(k, w, t), forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i]).did(states[i], states[i + 1]),
    ensures states[n].streams@[s].recalls(k, w, t)
    decreases n
{
    if n > 0 {
        recalled_throughout(states, calls, s, k, w, t, n - 1);
        let (b, a, call) = (states[n - 1], states[n], calls[n - 1]);
        assert(call.did(b, a)); assert(!call.reopens(b, s)); assert(a.streams@.contains_key(s)); assert(b.streams@.contains_key(s));
        match call {
            Call::Receive { origin, part, now, .. } => {
                let on = StreamId { origin, scope: part.header.scope };
                if s == on { assert(a.streams@[s].era_of() == a.streams@[s].era); } else { assert(a.streams@[s].same_known(b.streams@[s])); }
            }
            Call::Tick { now } => { a.streams@[s].aged_recalls(b.streams@[s], now.secs(), k, w, t); }
            _ => { assert(a.streams@[s].same_known(b.streams@[s])); }
        }
    }
}

/// THEOREM. A removed entry stays removed. Let a receiver accept a part that removes the entry `k`,
/// and then make any calls in any order. If the stream is complete in the end, or at least does not
/// say that it could not remember a refusal or removal, it holds no entry for `k` of that part's
/// version or an older one. This asks that
/// - the stream stood throughout: it stayed held, and no part of an older era came after everything
///   held of it had expired;
/// - no tick came after that part had expired: its signed expiry, or the longest the receiver keeps a
///   part. Or if one did, the stream was in a later era, or something it knew of `k` at that version
///   or later had not expired, as when a refresh had extended it. When a newer record that took the
///   removal's place expired does not matter;
/// - the receiver keeps entries of `k`'s kind, the part has no upsert of `k` as well, and the stream
///   did not hold `k` at that very version before the part.
fn stays_removed(rx: &mut CapPartReceiver, peer: u64, origin: u64, part: Part<'_>, now: Now, calls: Vec<Call<'_>>, Ghost(k): Ghost<EntryKey>)
    -> (r: (PartVerdict, Ghost<Seq<CapPartReceiver>>))
    requires old(rx).wf(), part.in_range(),
        forall|i: int| 0 <= i < calls@.len() ==> (#[trigger] calls@[i] matches Call::Receive { part, .. } ==> part.in_range()),
    ensures ({
        let (s, v, states) = (StreamId { origin, scope: part.header.scope }, (part.header.era, part.header.revision), r.1@);
        &&& final(rx).wf() &&& states.len() == calls@.len() + 1 &&& states[calls@.len() as int] == *final(rx)
        &&& {
            &&& r.0 == PartVerdict::Accepted &&& part.removes(k, old(rx).interest)
            &&& !(old(rx).streams@.contains_key(s) && old(rx).streams@[s].holds_at(k, v))
            &&& stood(states, calls@, s) &&& outlasts(states, calls@, s, k, v, old(rx).profile.clamped(part.header.expiry, now) as int)
            &&& final(rx).streams@[s].complete || final(rx).streams@[s].refused_overflow is None
        } ==> !(final(rx).streams@[s].holds(k) && !newer(final(rx).streams@[s].version_of(k), v))
    }),
{
    let ghost (all, t) = (calls@, old(rx).profile.clamped(part.header.expiry, now) as int);
    let verdict = rx.receive(peer, origin, &part, now);
    let states = any_calls(rx, calls, Ghost(StreamId { origin, scope: part.header.scope }));
    proof {
        let (s, v) = (StreamId { origin, scope: part.header.scope }, (part.header.era, part.header.revision));
        if stood(states@, all, s) {
            assert(states@[all.len() as int].streams@.contains_key(s));
            assert(rx.streams@[s].settled());
            if outlasts(states@, all, s, k, v, t) && states@[0].streams@[s].recalls(k, v, t) {
                recalled_throughout(states@, all, s, k, v, t, all.len() as int);
                reveal(recalled);
            }
        }
    }
    (verdict, states)
}

/// Among `calls` from `from` to before `to`, part `p` of revision `u` of `era` arrives for `s`.
spec fn arrives(calls: Seq<Call<'_>>, s: StreamId, era: u64, u: u32, p: int, from: int, to: int) -> bool {
    exists|j: int| from <= j < to && (#[trigger] calls[j] matches Call::Receive { origin, part, .. }
        && s == (StreamId { origin, scope: part.header.scope }) && part.header.era == era && !(part.payload is Refresh) && part.header.revision == u && part.header.part_number == p)
}
/// Before call `n` a tick made the stream forget what it knew of an entry at revision `w.1` or later, and all it has
/// received since of revision `u`, one that said such a thing, arrived after that tick, the call `from`.
spec fn again(states: Seq<CapPartReceiver>, calls: Seq<Call<'_>>, s: StreamId, w: (u64, u32), n: int, from: int, u: u32) -> bool {
    &&& 0 <= from < n &&& calls[from] is Tick &&& w.1 <= u <= states[n].streams@[s].highest_revision
    &&& forall|p: int| #[trigger] states[n].streams@[s].owns(u, p) ==> arrives(calls, s, w.0, u, p, from, n)
}
proof fn recalled_or_again(states: Seq<CapPartReceiver>, calls: Seq<Call<'_>>, s: StreamId, k: EntryKey, w: (u64, u32), n: int)
    requires 0 <= n <= calls.len(), states.len() == calls.len() + 1, stood(states, calls, s), states[0].streams@[s].recalls(k, w, 0),
        forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i]).did(states[i], states[i + 1]),
        forall|i: int| 0 <= i < states.len() ==> (#[trigger] states[i]).wf(), states[n].streams@[s].era == w.0,
    ensures states[n].streams@[s].recalls(k, w, 0) || exists|from: int, u: u32| #[trigger] again(states, calls, s, w, n, from, u)
    decreases n
{
    if n > 0 {
        let (b, a, call) = (states[n - 1], states[n], calls[n - 1]);
        assert(call.did(b, a)); assert(!call.reopens(b, s)); assert(a.streams@.contains_key(s)); assert(b.streams@.contains_key(s));
        let (x, y) = (a.streams@[s], b.streams@[s]);
        era_from_recall(states, calls, s, k, w, n - 1);
        assert(y.era <= x.era) by {
            match call { Call::Receive { origin, part, .. } => { if s == (StreamId { origin, scope: part.header.scope }) {} else { assert(x.same_known(y)); } }, Call::Tick { .. } => {}, _ => { assert(x.same_known(y)); } }
        }
        recalled_or_again(states, calls, s, k, w, n - 1);
        if y.recalls(k, w, 0) {
            match call {
                Call::Receive { origin, part, .. } => { if s != (StreamId { origin, scope: part.header.scope }) { assert(x.same_known(y)); } }
                Call::Tick { now } => {
                    assert(b.wf());
                    let u = x.aged_or_lapsed(y, now.secs(), k, w);
                    if !x.recalls(k, w, 0) { assert(again(states, calls, s, w, n, n - 1, u)); }
                }
                _ => { assert(x.same_known(y)); }
            }
        } else {
            let (from, u) = choose|from: int, u: u32| #[trigger] again(states, calls, s, w, n - 1, from, u);
            let got = match call { Call::Receive { origin, part, .. } if s == (StreamId { origin, scope: part.header.scope }) && part.header.era == x.era => part.brings(), _ => None::<(u32, u16)> };
            assert(x.regained(y, got)) by { if !(call is Receive) {} }
            assert forall|p: int| #[trigger] x.owns(u, p) implies arrives(calls, s, w.0, u, p, from, n) by {
                if y.owns(u, p) {
                    assert(arrives(calls, s, w.0, u, p, from, n - 1));
                    let j = choose|j: int| from <= j < n - 1 && (#[trigger] calls[j] matches Call::Receive { origin, part, .. }
                        && s == (StreamId { origin, scope: part.header.scope }) && part.header.era == w.0 && !(part.payload is Refresh) && part.header.revision == u && part.header.part_number == p);
                    assert(calls[j] is Receive);
                } else { assert(calls[n - 1] == call); }
            }
            assert(again(states, calls, s, w, n, from, u));
        }
    }
}
/// The era of a stream that stood is not before that of what it recalled at the start.
proof fn era_from_recall(states: Seq<CapPartReceiver>, calls: Seq<Call<'_>>, s: StreamId, k: EntryKey, w: (u64, u32), n: int)
    requires 0 <= n <= calls.len(), states.len() == calls.len() + 1, stood(states, calls, s), states[0].streams@[s].recalls(k, w, 0),
        forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i]).did(states[i], states[i + 1]),
    ensures states[n].streams@[s].era >= w.0
    decreases n
{
    reveal(recalled);
    if n > 0 {
        era_from_recall(states, calls, s, k, w, n - 1);
        let (b, a, call) = (states[n - 1], states[n], calls[n - 1]);
        assert(call.did(b, a)); assert(!call.reopens(b, s)); assert(a.streams@.contains_key(s)); assert(b.streams@.contains_key(s));
        match call { Call::Receive { origin, part, .. } => { if s != (StreamId { origin, scope: part.header.scope }) { assert(a.streams@[s].same_known(b.streams@[s])); } }, Call::Tick { .. } => {}, _ => { assert(a.streams@[s].same_known(b.streams@[s])); } }
    }
}

/// THEOREM. What was removed does not come back unnoticed, also once the removal has expired. Let a
/// receiver accept a part that removes the entry `k`, and then make any calls in any order. If the
/// stream stood throughout, is complete in the end, and is in that part's era, then one of these holds:
/// - it holds no entry for `k` of that part's version or an older one;
/// - at some tick it forgot what it knew of `k`, and every part of a revision that had said it, the one
///   that removed `k` or a later one, has arrived again since. (An origin says the same again, so
///   the removal, or what came after it, is known again: that is not part of this statement.)
///
/// The conditions on the part are those of `stays_removed`; there is none on expiries.
fn removed_until_told_again(rx: &mut CapPartReceiver, peer: u64, origin: u64, part: Part<'_>, now: Now, calls: Vec<Call<'_>>, Ghost(k): Ghost<EntryKey>)
    -> (r: (PartVerdict, Ghost<Seq<CapPartReceiver>>))
    requires old(rx).wf(), part.in_range(),
        forall|i: int| 0 <= i < calls@.len() ==> (#[trigger] calls@[i] matches Call::Receive { part, .. } ==> part.in_range()),
    ensures ({
        let (s, v, states) = (StreamId { origin, scope: part.header.scope }, (part.header.era, part.header.revision), r.1@);
        let end = final(rx).streams@[s];
        &&& states.len() == calls@.len() + 1 &&& states[calls@.len() as int] == *final(rx)
        &&& {
            &&& r.0 == PartVerdict::Accepted &&& part.removes(k, old(rx).interest)
            &&& !(old(rx).streams@.contains_key(s) && old(rx).streams@[s].holds_at(k, v))
            &&& stood(states, calls@, s) &&& end.complete &&& end.era == v.0
        } ==> !(end.holds(k) && !newer(end.version_of(k), v))
            || exists|from: int, u: u32| 0 <= from < calls@.len() && calls@[from] is Tick && u >= v.1 && end.revisions@.contains_key(u)
                && forall|p: int| 0 <= p < end.revisions@[u].part_count ==> #[trigger] arrives(calls@, s, v.0, u, p, from, calls@.len() as int)
    }),
{
    let ghost all = calls@;
    let verdict = rx.receive(peer, origin, &part, now);
    let states = any_calls(rx, calls, Ghost(StreamId { origin, scope: part.header.scope }));
    proof {
        let (s, v, n) = (StreamId { origin, scope: part.header.scope }, (part.header.era, part.header.revision), all.len() as int);
        let t = old(rx).profile.clamped(part.header.expiry, now) as int;
        if stood(states@, all, s) && states@[0].streams@[s].recalls(k, v, t) {
            assert(states@[n].streams@.contains_key(s)); assert(rx.streams@[s].settled());
            assert(states@[0].streams@[s].recalls(k, v, 0)) by { reveal(recalled); }
            if rx.streams@[s].complete && rx.streams@[s].era == v.0 {
                recalled_or_again(states@, all, s, k, v, n);
                if rx.streams@[s].recalls(k, v, 0) { reveal(recalled); } else {
                    let (from, u) = choose|from: int, u: u32| #[trigger] again(states@, all, s, v, n, from, u);
                    let b = rx.streams@[s].revisions@[u];
                    assert(states@[n] == *rx); assert(rx.streams@[s].revisions@.contains_key(u));
                    assert(b.full() && !b.lapsed); full_holds(b.bits@, b.part_count as nat);
                    assert forall|p: int| 0 <= p < b.part_count implies #[trigger] arrives(all, s, v.0, u, p, from, n) by { assert(rx.streams@[s].owns(u, p)); }
                }
            }
        }
    }
    (verdict, states)
}
}
