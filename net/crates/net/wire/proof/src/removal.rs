//! A removed entry stays removed. A child of the receiver's module, so that it can read the contracts
//! there; nothing in Net calls it.
use super::fencing::*;
use super::*;
verus! {
/// The key of entry `(kind, id)` in `scope`: a hash of the three, of which only that is used.
pub(super) open spec fn key_in(r: EntryRecord<'_>, scope: u16) -> EntryKey { crate::cap_part::record::pack::key_of_entry(scope, r.kind.0, r.id@) }

/// `m` has `k` at version `w` or later.
pub(super) open spec fn has(m: Map<EntryKey, Tombstone>, k: EntryKey, w: (u64, u32)) -> bool {
    m.contains_key(k) && !newer(w, (m[k].era, m[k].revision))
}
/// The stream could not remember some refusal or removal of `w`'s era or a later one.
pub(super) open spec fn lost(overflow: Option<u64>, w: (u64, u32)) -> bool { overflow matches Some(at) && at >= w.0 }
#[verifier::opaque]
pub(super) open spec fn recalled(era: u64, overflow: Option<u64>, entries: Map<EntryKey, Entry>, tombstones: Map<EntryKey, Tombstone>,
    refused: Map<EntryKey, Tombstone>, removed: Map<EntryKey, Tombstone>, k: EntryKey, w: (u64, u32)) -> bool {
    &&& era >= w.0
    &&& lost(overflow, w) || {
        &&& entries.contains_key(k) ==> newer((entries[k].era, entries[k].revision), w)
        &&& entries.contains_key(k) || era > w.0 || has(tombstones, k, w) || has(refused, k, w) || has(removed, k, w)
    }
}

impl StreamState {
    /// The stream holds no entry for `k` of version `w` or older, and takes none in: it knows `k` at `w`
    /// or later, or its era is a later one. Or it says that it could not remember.
    pub(super) open spec fn recalls(self, k: EntryKey, w: (u64, u32)) -> bool {
        recalled(self.era, self.refused_overflow, self.entries@, self.tombstones@, self.refused@, self.removed_unheld@, k, w)
    }
    /// All that `b` recalls is recalled still.
    pub(super) open spec fn keeps(self, b: Self) -> bool { forall|k: EntryKey, w: (u64, u32)| #[trigger] b.recalls(k, w) ==> self.recalls(k, w) }
    /// The stream holds `k` at version `w` exactly.
    pub(super) open spec fn holds_at(self, k: EntryKey, w: (u64, u32)) -> bool { self.entries@.contains_key(k) && self.version_of(k) == w }
    /// What makes the stream recall `k` at `w` has not expired at `secs`.
    pub(super) open spec fn lasts(self, k: EntryKey, w: (u64, u32), secs: u64) -> bool {
        ||| self.era > w.0
        ||| self.entries@.contains_key(k) && newer(self.version_of(k), w) && self.entries@[k].expiry > secs
        ||| has(self.tombstones@, k, w) && self.tombstones@[k].expiry > secs
        ||| has(self.refused@, k, w) && self.refused@[k].expiry > secs
        ||| has(self.removed_unheld@, k, w) && self.removed_unheld@[k].expiry > secs
    }
    /// Only what is known of `key` may have changed, or that something could not be remembered.
    pub(super) open spec fn but_for(self, b: Self, key: EntryKey) -> bool {
        &&& self.era == b.era
        &&& self.refused_overflow == b.refused_overflow || self.refused_overflow == Some(b.era)
        &&& self.entries@.remove(key) =~= b.entries@.remove(key) &&& self.tombstones@.remove(key) =~= b.tombstones@.remove(key)
        &&& self.refused@.remove(key) =~= b.refused@.remove(key) &&& self.removed_unheld@.remove(key) =~= b.removed_unheld@.remove(key)
    }
    /// The version of a record of `key` was taken in, or that was not possible and the stream says so.
    pub(super) open spec fn noted(self, key: EntryKey, v: (u64, u32)) -> bool {
        ||| self.refused_overflow == Some(v.0)
        ||| self.stale(key, v) && (self.entries@.contains_key(key) ==> self.version_of(key) == v)
    }
    pub(super) proof fn record_keeps(self, b: Self, key: EntryKey, v: (u64, u32))
        requires self.but_for(b, key), self.noted(key, v), b.era == v.0, !b.stale(key, v)
        ensures self.keeps(b), !self.entries@.contains_key(key) ==> self.recalls(key, v),
            forall|k: EntryKey| #[trigger] self.holds_at(k, v) ==> k == key || b.holds_at(k, v),
    {
        reveal(recalled);
        assert forall|k: EntryKey| #[trigger] self.holds_at(k, v) implies k == key || b.holds_at(k, v) by { if k != key { others(self.entries@, b.entries@, key, k); } }
        assert forall|k: EntryKey, w: (u64, u32)| #[trigger] b.recalls(k, w) implies self.recalls(k, w) by {
            if k != key { others(self.entries@, b.entries@, key, k); others(self.tombstones@, b.tombstones@, key, k);
                others(self.refused@, b.refused@, key, k); others(self.removed_unheld@, b.removed_unheld@, key, k); }
        }
    }
    /// A record that is old news changes nothing, and a removal among them is known already.
    pub(super) proof fn old_news(self, k: EntryKey, v: (u64, u32))
        requires self.stale(k, v), self.eras_ok(), self.era == v.0, !self.holds_at(k, v) ensures self.recalls(k, v)
    { reveal(recalled); }
    pub(super) proof fn swept_keeps(self, b: Self)
        requires self.swept_from(b) ensures self.keeps(b)
    { reveal(recalled); assert forall|k: EntryKey, w: (u64, u32)| #[trigger] b.recalls(k, w) implies self.recalls(k, w) by { if b.entries@.contains_key(k) {} if b.refused@.contains_key(k) {} } }
    pub(super) proof fn refreshed_keeps(self, b: Self, r: (u64, u32), expiry: u32)
        requires self.refreshed(b, r, expiry) ensures self.keeps(b), forall|k: EntryKey, w: (u64, u32)| #[trigger] self.holds_at(k, w) ==> b.holds_at(k, w)
    { reveal(recalled); }
    pub(super) proof fn started_keeps(self, b: Self, era: u64)
        requires self.started_from(b, era), era > b.era ensures self.keeps(b)
    { reveal(recalled); }
    pub(super) proof fn aged_recalls(self, b: Self, secs: u64, k: EntryKey, w: (u64, u32))
        requires self.aged(b, secs), b.recalls(k, w), b.lasts(k, w, secs) ensures self.recalls(k, w)
    { reveal(recalled); }
    /// What a tick at `secs` does: what has expired may leave, and nothing else changes.
    pub(super) open spec fn aged(self, b: Self, secs: u64) -> bool {
        &&& self.era == b.era &&& self.refused_overflow == b.refused_overflow
        &&& forall|k: EntryKey| #[trigger] self.entries@.contains_key(k) ==> b.entries@.contains_key(k) && self.entries@[k] == b.entries@[k]
        &&& forall|k: EntryKey| #[trigger] b.entries@.contains_key(k) && b.entries@[k].expiry > secs ==> self.entries@.contains_key(k)
        &&& outlived(self.tombstones@, b.tombstones@, secs) &&& outlived(self.refused@, b.refused@, secs) &&& outlived(self.removed_unheld@, b.removed_unheld@, secs)
    }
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
/// new at `v` but `r`.
pub(super) open spec fn applied(now: StreamState, was: StreamState, r: EntryRecord<'_>, scope: u16, v: (u64, u32), interest: KindInterest) -> bool {
    let k = key_in(r, scope);
    &&& now.keeps(was)
    &&& r.body is None && interest.keeps(r.kind) && !was.holds_at(k, v) ==> now.recalls(k, v)
    &&& forall|x: EntryKey| #[trigger] now.holds_at(x, v) ==> was.holds_at(x, v) || (x == k && r.body is Some)
}
/// The same for the first `n` of `records`. Of a key that is both removed and asserted nothing is said. Opaque, because the
/// solver gets lost in it inside a long function.
#[verifier::opaque]
pub(super) open spec fn applied_all(now: StreamState, start: StreamState, records: Seq<EntryRecord<'_>>, n: int, scope: u16, v: (u64, u32), interest: KindInterest) -> bool {
    &&& forall|x: EntryKey| #[trigger] now.holds_at(x, v) ==> start.holds_at(x, v)
            || exists|i: int| 0 <= i < n && key_in(#[trigger] records[i], scope) == x && records[i].body is Some
    &&& forall|i: int| 0 <= i < n && (#[trigger] records[i]).body is None && interest.keeps(records[i].kind)
            && !start.holds_at(key_in(records[i], scope), v)
            && (forall|j: int| 0 <= j < records.len() && key_in(#[trigger] records[j], scope) == key_in(records[i], scope) ==> records[j].body is None)
            ==> now.recalls(key_in(records[i], scope), v)
}
pub(super) proof fn applied_none(start: StreamState, records: Seq<EntryRecord<'_>>, scope: u16, v: (u64, u32), interest: KindInterest)
    ensures applied_all(start, start, records, 0, scope, v, interest)
{ reveal(applied_all); }
pub(super) proof fn applied_next(now: StreamState, was: StreamState, start: StreamState, records: Seq<EntryRecord<'_>>, n: int, scope: u16, v: (u64, u32), interest: KindInterest)
    requires 0 <= n < records.len(), applied_all(was, start, records, n, scope, v, interest), applied(now, was, records[n], scope, v, interest)
    ensures applied_all(now, start, records, n + 1, scope, v, interest)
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
        implies now.recalls(key_in(records[i], scope), v) by {
        let k = key_in(records[i], scope);
        if i < n { assert(was.recalls(k, v)); }
        else if was.holds_at(k, v) {
            let j = choose|j: int| 0 <= j < n && key_in(#[trigger] records[j], scope) == k && records[j].body is Some;
            assert(records[j].body is None);
        }
    }
}

/// No tick finds that what `s` knows of `k`, at version `w` or later, has expired.
spec fn outlasts(states: Seq<CapPartReceiver>, calls: Seq<Call<'_>>, s: StreamId, k: EntryKey, w: (u64, u32)) -> bool {
    forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i] matches Call::Tick { now } ==> states[i].streams@[s].lasts(k, w, now.secs()))
}
/// `s` recalls `k` at `w` after any calls.
proof fn recalled_throughout(states: Seq<CapPartReceiver>, calls: Seq<Call<'_>>, s: StreamId, k: EntryKey, w: (u64, u32), n: int)
    requires 0 <= n <= calls.len(), states.len() == calls.len() + 1, stood(states, calls, s), outlasts(states, calls, s, k, w),
        states[0].streams@[s].recalls(k, w), forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i]).did(states[i], states[i + 1]),
    ensures states[n].streams@[s].recalls(k, w)
    decreases n
{
    if n > 0 {
        recalled_throughout(states, calls, s, k, w, n - 1);
        let (b, a, call) = (states[n - 1], states[n], calls[n - 1]);
        assert(call.did(b, a)); assert(!call.reopens(b, s)); assert(a.streams@.contains_key(s)); assert(b.streams@.contains_key(s));
        match call {
            Call::Receive { origin, part, now, .. } => {
                let t = StreamId { origin, scope: part.header.scope };
                if s == t { assert(a.streams@[s].era_of() == a.streams@[s].era); } else { assert(a.streams@[s].same_known(b.streams@[s])); }
            }
            Call::Tick { now } => { a.streams@[s].aged_recalls(b.streams@[s], now.secs(), k, w); }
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
/// - no tick, while the stream was in the part's era, came after all that it knew of `k` at that
///   version or later had expired: the removal, or the newer record that took its place;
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
            &&& stood(states, calls@, s) &&& outlasts(states, calls@, s, k, v)
            &&& final(rx).streams@[s].complete || final(rx).streams@[s].refused_overflow is None
        } ==> !(final(rx).streams@[s].holds(k) && !newer(final(rx).streams@[s].version_of(k), v))
    }),
{
    let ghost all = calls@;
    let verdict = rx.receive(peer, origin, &part, now);
    let states = any_calls(rx, calls, Ghost(StreamId { origin, scope: part.header.scope }));
    proof {
        let (s, v) = (StreamId { origin, scope: part.header.scope }, (part.header.era, part.header.revision));
        if stood(states@, all, s) {
            assert(states@[all.len() as int].streams@.contains_key(s));
            assert(rx.streams@[s].settled());
            if outlasts(states@, all, s, k, v) && states@[0].streams@[s].recalls(k, v) {
                recalled_throughout(states@, all, s, k, v, all.len() as int);
                reveal(recalled);
            }
        }
    }
    (verdict, states)
}
}
