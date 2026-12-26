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
}
