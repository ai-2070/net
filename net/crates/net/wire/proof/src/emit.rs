// The invariant of the emitter, what each of its methods does, and the theorems over sequences of
// calls. `cap_part/emit.rs` includes this file, because the invariant is about private fields.
use vstd::bytes::*;
use vstd::laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq};
use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
use vstd::std_specs::cmp::OrdSpec;
use vstd::std_specs::iter::{filter_keep, IteratorSpec};
use super::PartRange;
use super::header::codec::{header_bytes, Carried, recs, str_fits, Rec};
use super::record::pack::{all_laid, expiry_of, fits, framed, part_framed, packing, renews};
use crate::lemmas::{kept_is_there, refs_index};
use crate::models::*;

verus! {
/// Any function: nothing is known of what a signer returns.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSigner<'a>(Signer<'a>);
/// `b` is `u` but for its last 64 bytes. Of the signature nothing is known.
pub open spec fn signs(b: Seq<u8>, u: Seq<u8>) -> bool { b.len() == u.len() && b.take(b.len() - 64) == u.take(b.len() - 64) }
/// What `sync` needs to compute with lengths: true of all entries that fit in memory together, but for the last few bytes of a
/// 32-bit one.
pub open spec fn room_for(entries: Seq<EmitEntry>) -> bool {
    5 * entries.len() <= usize::MAX && forall|i: int| 0 <= i < entries.len() ==> entry_fits(#[trigger] entries[i])
}
pub open spec fn entry_fits(e: EmitEntry) -> bool { fits(Rec { kind: e.kind.0, id: e.id@, body: Some(e.body@) }) }

// ---- What a part says ----
/// The place of a part: whose it is, and which one.
pub struct Slot { pub entity: Seq<u8>, pub scope: u16, pub era: u64, pub revision: u32, pub number: u16, pub refresh: bool }
pub open spec fn slot(b: Seq<u8>) -> Slot {
    Slot {
        entity: b.subrange(3, 35), scope: spec_u16_from_le_bytes(b.subrange(35, 37)), era: spec_u64_from_le_bytes(b.subrange(37, 45)),
        revision: spec_u32_from_le_bytes(b.subrange(45, 49)), number: spec_u16_from_le_bytes(b.subrange(49, 51)), refresh: b[2] == 2,
    }
}
pub open spec fn count_of(b: Seq<u8>) -> u16 { spec_u16_from_le_bytes(b.subrange(51, 53)) }
pub open spec fn body_of(b: Seq<u8>) -> Seq<u8> { b.subrange(57, b.len() - 64) }
/// Everything a part has signed, but its expiry.
pub open spec fn content(b: Seq<u8>) -> (Seq<u8>, Seq<u8>) { (b.subrange(1, 53), body_of(b)) }
/// No two of `parts` have the same place and say different things.
pub open spec fn consistent(parts: Seq<Seq<u8>>) -> bool {
    forall|i: int, j: int| 0 <= i < parts.len() && 0 <= j < parts.len() && slot(#[trigger] parts[i]) == slot(#[trigger] parts[j])
        ==> content(parts[i]) == content(parts[j])
}

proof fn framed_reads(b: Seq<u8>, h: PartHeader, flags: u8, body: Seq<u8>)
    requires framed(b, h, flags, body)
    ensures b[1] == 1, b[2] == flags, body_of(b) == body, count_of(b) == h.part_count, expiry_of(b) == h.expiry,
        slot(b) == (Slot { entity: h.entity_id@, scope: h.scope, era: h.era, revision: h.revision, number: h.part_number, refresh: flags == 2 }),
{
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
    let t = b.take(57 + body.len() as int);
    let (s, e, r, n, c, x) = (spec_u16_to_le_bytes(h.scope), spec_u64_to_le_bytes(h.era), spec_u32_to_le_bytes(h.revision),
        spec_u16_to_le_bytes(h.part_number), spec_u16_to_le_bytes(h.part_count), spec_u32_to_le_bytes(h.expiry));
    assert(header_bytes(h, flags).len() == 57);
    assert(b[1] == t[1] && b[2] == t[2]);
    assert(b.subrange(3, 35) =~= t.subrange(3, 35)); assert(t.subrange(3, 35) =~= h.entity_id@);
    assert(b.subrange(35, 37) =~= t.subrange(35, 37)); assert(t.subrange(35, 37) =~= s);
    assert(b.subrange(37, 45) =~= t.subrange(37, 45)); assert(t.subrange(37, 45) =~= e);
    assert(b.subrange(45, 49) =~= t.subrange(45, 49)); assert(t.subrange(45, 49) =~= r);
    assert(b.subrange(49, 51) =~= t.subrange(49, 51)); assert(t.subrange(49, 51) =~= n);
    assert(b.subrange(51, 53) =~= t.subrange(51, 53)); assert(t.subrange(51, 53) =~= c);
    assert(b.subrange(53, 57) =~= t.subrange(53, 57)); assert(t.subrange(53, 57) =~= x);
    assert(body_of(b) =~= t.subrange(57, t.len() as int)); assert(t.subrange(57, t.len() as int) =~= body);
}
/// Signing changes nothing a part says.
proof fn signed_reads(b: Seq<u8>, u: Seq<u8>)
    requires signs(b, u), u.len() >= 121
    ensures content(b) == content(u), expiry_of(b) == expiry_of(u), slot(b) == slot(u), count_of(b) == count_of(u), b[1] == u[1], b[2] == u[2]
{
    let (t, n) = (b.take(b.len() - 64), b.len() - 64);
    assert forall|i: int, j: int| 0 <= i <= j <= n implies #[trigger] b.subrange(i, j) == u.subrange(i, j) by {
        assert forall|k: int| 0 <= k < j - i implies b.subrange(i, j)[k] == u.subrange(i, j)[k] by { assert(b.take(n)[i + k] == u.take(n)[i + k]); }
        assert(b.subrange(i, j) =~= u.subrange(i, j));
    }
    assert(b.take(n)[1] == u.take(n)[1]); assert(b.take(n)[2] == u.take(n)[2]);
}
/// Renewing changes the expiry alone.
proof fn renewed_reads(b: Seq<u8>, old: Seq<u8>)
    requires renews(b, old)
    ensures content(b) == content(old)
{ assert(b.subrange(1, 53) =~= b.subrange(0, 53).subrange(1, 53)); assert(old.subrange(1, 53) =~= old.subrange(0, 53).subrange(1, 53)); }
/// The place and the count are part of what a part says.
proof fn same_content(a: Seq<u8>, b: Seq<u8>)
    requires content(a) == content(b), a.len() >= 121, b.len() >= 121
    ensures slot(a) == slot(b), count_of(a) == count_of(b), a[1] == b[1], a[2] == b[2]
{
    let (x, y) = (a.subrange(1, 53), b.subrange(1, 53));
    assert(x[0] == y[0] && x[1] == y[1]);
    assert forall|i: int, j: int| 1 <= i <= j <= 53 implies #[trigger] a.subrange(i, j) == b.subrange(i, j) by {
        assert(a.subrange(i, j) =~= x.subrange(i - 1, j - 1)); assert(b.subrange(i, j) =~= y.subrange(i - 1, j - 1));
    }
}
/// Place, count, format, flags and body are all a part says.
proof fn content_is(a: Seq<u8>, b: Seq<u8>)
    requires a.len() >= 121, b.len() >= 121, slot(a) == slot(b), count_of(a) == count_of(b), a[1] == b[1], a[2] == b[2], body_of(a) == body_of(b)
    ensures content(a) == content(b)
{
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
    assert(a.subrange(35, 37) == b.subrange(35, 37)) by { assert(spec_u16_to_le_bytes(slot(a).scope) == spec_u16_to_le_bytes(slot(b).scope)); }
    assert(a.subrange(37, 45) == b.subrange(37, 45)) by { assert(spec_u64_to_le_bytes(slot(a).era) == spec_u64_to_le_bytes(slot(b).era)); }
    assert(a.subrange(45, 49) == b.subrange(45, 49)) by { assert(spec_u32_to_le_bytes(slot(a).revision) == spec_u32_to_le_bytes(slot(b).revision)); }
    assert(a.subrange(49, 51) == b.subrange(49, 51)) by { assert(spec_u16_to_le_bytes(slot(a).number) == spec_u16_to_le_bytes(slot(b).number)); }
    assert(a.subrange(51, 53) == b.subrange(51, 53)) by { assert(spec_u16_to_le_bytes(count_of(a)) == spec_u16_to_le_bytes(count_of(b))); }
    let whole = |c: Seq<u8>| seq![c[1], c[2]] + c.subrange(3, 35) + c.subrange(35, 37) + c.subrange(37, 45) + c.subrange(45, 49) + c.subrange(49, 51) + c.subrange(51, 53);
    assert(a.subrange(1, 53) =~= whole(a)); assert(b.subrange(1, 53) =~= whole(b));
    assert(a.subrange(3, 35) == slot(a).entity); assert(b.subrange(3, 35) == slot(b).entity);
}

/// `b` is part `number` of `count` of `(era, revision)`, valid until `until` or later. Not a refresh.
spec fn is_part(b: Seq<u8>, scope: u16, era: u64, revision: u32, number: int, count: int, until: u32) -> bool {
    &&& b.len() >= 121 &&& b[1] == 1 &&& count_of(b) == count &&& expiry_of(b) >= until
    &&& slot(b).scope == scope &&& slot(b).era == era &&& slot(b).revision == revision &&& slot(b).number == number &&& !slot(b).refresh
}
spec fn is_revision(parts: Seq<Bytes>, scope: u16, era: u64, revision: u32, until: u32) -> bool {
    &&& parts.len() <= u16::MAX
    &&& forall|n: int| 0 <= n < parts.len() ==> is_part(bytes_view(&#[trigger] parts[n]), scope, era, revision, n, parts.len() as int, until)
}
/// None of `parts` expires after `t`.
spec fn none_after(parts: Seq<Bytes>, t: u32) -> bool { forall|n: int| 0 <= n < parts.len() ==> expiry_of(bytes_view(&#[trigger] parts[n])) <= t }
/// `b` is a refresh of `(era, revision)`, which has `count` parts.
spec fn is_refresh(b: Seq<u8>, scope: u16, era: u64, revision: u32, count: int) -> bool {
    &&& b.len() == 121 &&& b[1] == 1 &&& b[2] == 2 &&& count_of(b) == count
    &&& slot(b).scope == scope &&& slot(b).era == era &&& slot(b).revision == revision &&& slot(b).number == 0
}
/// The parts carry `records`, laid out by `pack_records`, and nothing else.
pub closed spec fn carries(parts: Seq<Bytes>, scope: u16, records: Seq<Rec>) -> bool {
    let laid = packing(scope, records);
    &&& parts.len() == laid.len()
    &&& forall|n: int| 0 <= n < parts.len() ==> body_of(bytes_view(&#[trigger] parts[n])) == laid[n].1 && (bytes_view(&parts[n])[2] == 1) == laid[n].0
}

pub open spec fn views(parts: Seq<Bytes>) -> Seq<Seq<u8>> { parts.map_values(|b: Bytes| bytes_view(&b)) }
/// All parts of `revisions`, in order.
pub open spec fn flat(revisions: Seq<Vec<Bytes>>) -> Seq<Seq<u8>> decreases revisions.len() {
    if revisions.len() == 0 { Seq::empty() } else { flat(revisions.drop_last()) + views(revisions.last()@) }
}
pub open spec fn from_on<T>(s: Seq<T>, from: int) -> Seq<T> { if from <= s.len() { s.skip(from) } else { Seq::empty() } }
spec fn among(revisions: Seq<Vec<Bytes>>, b: Seq<u8>) -> bool { exists|r: int, n: int| 0 <= r < revisions.len() && 0 <= n < revisions[r]@.len() && bytes_view(&#[trigger] revisions[r]@[n]) == b }
proof fn flat_has(revisions: Seq<Vec<Bytes>>)
    ensures
        forall|i: int| 0 <= i < flat(revisions).len() ==> among(revisions, #[trigger] flat(revisions)[i]),
        forall|r: int, n: int| 0 <= r < revisions.len() && 0 <= n < revisions[r]@.len() ==> flat(revisions).contains(bytes_view(&#[trigger] revisions[r]@[n])),
    decreases revisions.len()
{
    if revisions.len() > 0 {
        let (rest, last) = (revisions.drop_last(), revisions.last()@);
        flat_has(rest);
        let all = flat(revisions);
        assert forall|i: int| 0 <= i < all.len() implies among(revisions, #[trigger] all[i]) by {
            if i < flat(rest).len() {
                assert(all[i] == flat(rest)[i]);
                let (r, n) = choose|r: int, n: int| 0 <= r < rest.len() && 0 <= n < rest[r]@.len() && bytes_view(&#[trigger] rest[r]@[n]) == all[i];
                assert(bytes_view(&revisions[r]@[n]) == all[i]);
            } else {
                assert(bytes_view(&revisions[revisions.len() - 1]@[i - flat(rest).len()]) == all[i]);
            }
        }
        assert forall|r: int, n: int| 0 <= r < revisions.len() && 0 <= n < revisions[r]@.len() implies all.contains(bytes_view(&#[trigger] revisions[r]@[n])) by {
            let b = bytes_view(&revisions[r]@[n]);
            if r < rest.len() {
                assert(bytes_view(&rest[r]@[n]) == b);
                let i = choose|i: int| 0 <= i < flat(rest).len() && flat(rest)[i] == b;
                assert(all[i] == b);
            } else { assert(all[flat(rest).len() + n] == b); }
        }
    }
}

// ---- What a set of entries asserts ----
pub open spec fn key_of(e: EmitEntry) -> Key { (e.kind, e.id) }
/// Each key's body: the last one if a key repeats.
pub open spec fn asserted(entries: Seq<EmitEntry>) -> Map<Key, Seq<u8>> decreases entries.len() {
    if entries.len() == 0 { Map::empty() } else { asserted(entries.drop_last()).insert(key_of(entries.last()), entries.last().body@) }
}
pub open spec fn bodies(live: Map<Key, Vec<u8>>) -> Map<Key, Seq<u8>> { live.map_values(|b: Vec<u8>| b@) }
pub open spec fn held_in(live: Map<Key, Seq<u8>>, e: EmitEntry) -> bool { live.contains_key(key_of(e)) && live[key_of(e)] == e.body@ }
pub open spec fn distinct(entries: Seq<EmitEntry>) -> bool {
    forall|i: int, j: int| 0 <= i < j < entries.len() ==> key_of(#[trigger] entries[i]) != key_of(#[trigger] entries[j])
}
/// A change of one key: its new body, or none if it is gone.
pub struct Change { pub key: Key, pub body: Option<Seq<u8>> }
pub open spec fn spelled(changes: Seq<Change>) -> Seq<Rec> { changes.map_values(|c: Change| Rec { kind: c.key.0.0, id: c.key.1@, body: c.body }) }
/// `live` after `changes`, one after the other.
pub open spec fn patched(live: Map<Key, Seq<u8>>, changes: Seq<Change>) -> Map<Key, Seq<u8>> decreases changes.len() {
    if changes.len() == 0 { live } else {
        let c = changes.last();
        match c.body { Some(b) => patched(live, changes.drop_last()).insert(c.key, b), None => patched(live, changes.drop_last()).remove(c.key) }
    }
}
pub open spec fn upserts_of(entries: Seq<EmitEntry>) -> Seq<Change> { entries.map_values(|e: EmitEntry| Change { key: key_of(e), body: Some(e.body@) }) }

spec fn keys_ok() -> bool { obeys_cmp::<Key>() && obeys_cmp_concrete_eq::<Key>() }
proof fn keys_ordered() ensures keys_ok(), vstd::pervasive::obeys_clone_eq::<Key>() {
    keys_clone();
    broadcast use {group_laws_cmp, strings_order};
    entry_kinds_order();
    assert(obeys_cmp::<EntryKind>() && obeys_cmp::<String>());
    assert(obeys_cmp::<Key>());
    assert forall|a: Key, b: Key| a.cmp_spec(&b) is Equal <==> a == b by {}
}

// ---- The state of an era ----
impl EraState {
    /// The revisions held are numbered from 0 to the current one, and no revision has more parts than a header can count.
    spec fn sized(self) -> bool {
        &&& self.revisions@.len() == self.revision + 1 &&& self.signed_until@.len() == self.revision + 1 &&& self.revision <= COMPACT_AFTER_REVISIONS
        &&& forall|r: int| 0 <= r <= self.revision ==> (#[trigger] self.revisions@[r])@.len() <= u16::MAX
    }
    spec fn wf(self, scope: u16) -> bool {
        &&& self.sized()
        &&& forall|r: int| 0 <= r <= self.revision ==> is_revision((#[trigger] self.revisions@[r])@, scope, self.era, r as u32, self.signed_until@[r])
        &&& self.refresh_revision <= self.revision
        &&& self.refresh matches Some((e, b)) ==> is_refresh(bytes_view(&b), scope, self.era, self.refresh_revision, self.revisions@[self.refresh_revision as int]@.len() as int)
                && expiry_of(bytes_view(&b)) == e && e == self.renew_to && e == self.covered_expiry
        &&& self.refresh is None ==> self.renew_to == 0
        &&& self.covered_expiry <= self.latest_expiry &&& self.renew_to <= self.latest_expiry
        &&& forall|r: int| 0 <= r <= self.revision ==> #[trigger] self.signed_until@[r] <= self.latest_expiry
        &&& forall|r: int| 0 <= r <= self.revision
                ==> none_after((#[trigger] self.revisions@[r])@, if self.signed_until@[r] > self.renew_to { self.signed_until@[r] } else { self.renew_to })
        &&& btree_map_inv(&self.live) &&& btree_set_inv(&self.tombstoned)
        &&& self.tombstoned@.len() * 4 <= self.live@.len() &&& self.live@.len() * 5 <= usize::MAX
    }
    /// Every held part from revision `from` on is valid at least as long as the latest refresh.
    spec fn renewed(self, from: int) -> bool { forall|r: int| from <= r < self.signed_until@.len() && 0 <= r ==> #[trigger] self.signed_until@[r] >= self.renew_to }
    /// The same era, later: every revision there was is held, and says the same.
    spec fn grew_from(self, b: Self) -> bool {
        &&& self.era == b.era &&& self.revision >= b.revision
        &&& self.revision == b.revision ==> bodies(self.live@) == bodies(b.live@)
        &&& forall|r: int| 0 <= r <= b.revision ==> says_same((#[trigger] self.revisions@[r])@, b.revisions@[r]@)
        &&& self.lasts_from(b)
    }
    /// What was signed since `b` expires no earlier than anything that was signed before; so no expiry goes back.
    spec fn lasts_from(self, b: Self) -> bool {
        &&& self.latest_expiry >= b.latest_expiry
        &&& forall|r: int, n: int| 0 <= r <= b.revision && 0 <= n < self.revisions@[r]@.len()
                ==> expiry_of(bytes_view(&#[trigger] self.revisions@[r]@[n])) >= expiry_of(bytes_view(&b.revisions@[r]@[n]))
        &&& forall|r: int, n: int| b.revision < r <= self.revision && 0 <= n < self.revisions@[r]@.len()
                ==> expiry_of(bytes_view(&#[trigger] self.revisions@[r]@[n])) >= b.latest_expiry
        &&& self.refresh == b.refresh && self.refresh_revision == b.refresh_revision || {
            &&& self.refresh is Some &&& self.refresh_revision >= b.revision &&& (self.refresh->0).0 >= b.latest_expiry
            &&& b.refresh is Some ==> (self.refresh->0).0 > (b.refresh->0).0
        }
    }
    proof fn grew_on(self, y: Self, z: Self)
        requires self.grew_from(y), y.grew_from(z) ensures self.grew_from(z)
    {
        assert forall|r: int| 0 <= r <= z.revision implies says_same((#[trigger] self.revisions@[r])@, z.revisions@[r]@) by {
            assert(says_same(self.revisions@[r]@, y.revisions@[r]@)); assert(says_same(y.revisions@[r]@, z.revisions@[r]@));
            assert forall|n: int| 0 <= n < z.revisions@[r]@.len() implies content(bytes_view(&#[trigger] self.revisions@[r]@[n])) == content(bytes_view(&z.revisions@[r]@[n])) by {
                assert(content(bytes_view(&y.revisions@[r]@[n])) == content(bytes_view(&z.revisions@[r]@[n])));
            }
        }
        assert forall|r: int, n: int| 0 <= r <= z.revision && 0 <= n < self.revisions@[r]@.len()
            implies expiry_of(bytes_view(&#[trigger] self.revisions@[r]@[n])) >= expiry_of(bytes_view(&z.revisions@[r]@[n])) by {
            assert(says_same(self.revisions@[r]@, y.revisions@[r]@));
            assert(expiry_of(bytes_view(&y.revisions@[r]@[n])) >= expiry_of(bytes_view(&z.revisions@[r]@[n])));
        }
        assert forall|r: int, n: int| z.revision < r <= self.revision && 0 <= n < self.revisions@[r]@.len()
            implies expiry_of(bytes_view(&#[trigger] self.revisions@[r]@[n])) >= z.latest_expiry by {
            if r <= y.revision { assert(says_same(self.revisions@[r]@, y.revisions@[r]@)); assert(expiry_of(bytes_view(&y.revisions@[r]@[n])) >= z.latest_expiry); }
        }
    }
    /// `b` says what a part of this era says that is held now, or is a refresh of a revision held now.
    spec fn vouches(self, b: Seq<u8>, scope: u16) -> bool {
        let r = slot(b).revision as int;
        &&& b.len() >= 121 &&& slot(b).era == self.era &&& r <= self.revision
        &&& if slot(b).refresh { is_refresh(b, scope, self.era, r as u32, self.revisions@[r]@.len() as int) }
            else { slot(b).number < self.revisions@[r]@.len() && content(b) == content(bytes_view(&self.revisions@[r]@[slot(b).number as int])) }
    }
    /// `b` is a part held now, or the refresh.
    spec fn holds(self, b: Seq<u8>) -> bool { among(self.revisions@, b) || (self.refresh matches Some((_, x)) && b == bytes_view(&x)) }
    /// From where on a peer lacks revisions that was sent `mark`.
    spec fn lacks_from(self, mark: Option<SentMark>) -> int { match mark { Some(m) if m.era == self.era => m.revision + 1, _ => 0 } }
    spec fn refresh_expiry(self) -> Option<u32> { match self.refresh { Some((e, _)) => Some(e), None => None } }
    spec fn lacks_refresh(self, mark: Option<SentMark>) -> bool {
        self.refresh is Some && if self.lacks_from(mark) == 0 { self.refresh_revision == self.revision } else { self.refresh_expiry() != mark->0.refresh }
    }
    /// What `catch_up` gives such a peer.
    spec fn lacking(self, mark: Option<SentMark>) -> Seq<Seq<u8>> {
        flat(from_on(self.revisions@, self.lacks_from(mark))) + if self.lacks_refresh(mark) { seq![bytes_view(&(self.refresh->0).1)] } else { Seq::empty() }
    }
}
spec fn says_same(a: Seq<Bytes>, b: Seq<Bytes>) -> bool {
    a.len() == b.len() && forall|n: int| 0 <= n < b.len() ==> content(bytes_view(&#[trigger] a[n])) == content(bytes_view(&b[n]))
}

/// More than any one call adds to a counter: 65 revisions of 65,535 parts, renewed.
pub open spec fn step() -> int { 0x80_0000 }
impl EmitCounters {
    spec fn fit(self) -> bool {
        &&& self.parts_signed + step() <= u64::MAX &&& self.eras_started + step() <= u64::MAX &&& self.revisions_emitted + step() <= u64::MAX
        &&& self.refreshes_emitted + step() <= u64::MAX &&& self.parts_renewed + step() <= u64::MAX
    }
    spec fn within(self, b: Self, n: int) -> bool {
        &&& self.parts_signed <= b.parts_signed + n &&& self.eras_started <= b.eras_started + n &&& self.revisions_emitted <= b.revisions_emitted + n
        &&& self.refreshes_emitted <= b.refreshes_emitted + n &&& self.parts_renewed <= b.parts_renewed + n
    }
}

impl PartEmitter {
    /// The invariant.
    pub closed spec fn wf(self) -> bool {
        &&& self.state matches Some(s) ==> s.wf(self.scope) && s.era == self.era_clock
        &&& self.broadcast matches Some((era, revision)) ==> era <= self.era_clock && (self.state matches Some(s) ==> era == s.era ==> revision <= s.revision)
    }
    pub closed spec fn stream(self) -> u16 { self.scope }
    /// What `current` reports.
    pub closed spec fn at(self) -> Option<(u64, u32)> { match self.state { Some(s) => Some((s.era, s.revision)), None => None } }
    /// The highest era ever used.
    pub closed spec fn clock(self) -> u64 { self.era_clock }
    /// The set the held era asserts.
    pub closed spec fn asserting(self) -> Option<Map<Key, Seq<u8>>> { match self.state { Some(s) => Some(bodies(s.live@)), None => None } }
    pub closed spec fn unused(self, scope: u16) -> bool {
        &&& self.scope == scope &&& self.state is None &&& self.era_clock == 0 &&& self.synced_version is None
        &&& self.counters == EmitCounters { parts_signed: 0, eras_started: 0, revisions_emitted: 0, refreshes_emitted: 0, parts_renewed: 0 }
    }
    /// Whether `sync` takes the announcement `version` up.
    pub closed spec fn takes(self, version: u64) -> bool { self.state is None || (self.synced_version matches Some(v) ==> version > v) }
    /// No counter is within one call of the end of a `u64`.
    pub closed spec fn counts_fit(self) -> bool { self.counters.fit() }
    /// There is an era after the highest one used, too.
    pub closed spec fn has_room(self) -> bool { self.counts_fit() && self.era_clock < u64::MAX }
    /// One call's worth of the counters and of the clock was used.
    pub closed spec fn used(self, b: Self, now: u64) -> bool {
        self.counters.within(b.counters, step()) && self.era_clock <= (if now > b.era_clock { now as int } else { b.era_clock + 1 })
    }
    /// Later in the life of `b`: what is held is of the same era and has grown, or is of an era above every one used.
    pub closed spec fn follows(self, b: Self) -> bool {
        &&& self.scope == b.scope &&& self.era_clock >= b.era_clock
        &&& self.state matches Some(s) ==> s.era > b.era_clock || (b.state is Some && s.grew_from(b.state->0))
    }
    pub closed spec fn same_sent(self, b: Self) -> bool { self.broadcast == b.broadcast && self.refresh_broadcast == b.refresh_broadcast }
    /// At most the refresh changed.
    spec fn only_refreshed(self, b: Self) -> bool {
        &&& self == (PartEmitter { state: self.state, refresh_broadcast: self.refresh_broadcast, counters: self.counters, ..b })
        &&& self.counters.within(b.counters, 1)
        &&& self.state is Some <==> b.state is Some
        &&& self.state matches Some(s) ==> s == (EraState { refresh: s.refresh, refresh_revision: s.refresh_revision, covered_expiry: s.covered_expiry, latest_expiry: s.latest_expiry,
                renew_to: s.renew_to, ..b.state->0 }) && s.grew_from(b.state->0)
    }
    /// The held parts that `mark` lacks are valid as long as the latest refresh. `renew_held` makes it so for every mark.
    pub closed spec fn ready(self, mark: Option<SentMark>) -> bool { self.state matches Some(s) ==> s.renewed(s.lacks_from(mark)) }
    /// Each of `parts` is one the emitter holds of its era, and says what such a part does.
    pub closed spec fn gives(self, parts: Seq<Seq<u8>>) -> bool {
        forall|i: int| 0 <= i < parts.len() ==> self.state is Some && self.state->0.vouches(#[trigger] parts[i], self.scope) && self.state->0.holds(parts[i])
    }
    /// None of `parts` expires before the latest refresh of the era does.
    pub closed spec fn lasting(self, parts: Seq<Seq<u8>>) -> bool {
        forall|i: int| 0 <= i < parts.len() ==> self.state is Some && expiry_of(#[trigger] parts[i]) >= self.state->0.renew_to
    }
    /// The mark of a peer that has everything.
    pub closed spec fn mark(self) -> Option<SentMark> {
        match self.state { Some(s) => Some(SentMark { era: s.era, revision: s.revision, refresh: s.refresh_expiry() }), None => None }
    }
    pub closed spec fn caught_up(self, mark: Option<SentMark>, parts: Seq<Seq<u8>>, new: Option<SentMark>) -> bool {
        &&& new == self.mark()
        &&& parts == (match self.state { Some(s) => s.lacking(mark), None => Seq::empty() })
    }
    /// `parts` are what no broadcast of this era sent yet, and `self` remembers that they are sent now.
    pub closed spec fn broadcasts(self, b: Self, parts: Seq<Seq<u8>>) -> bool {
        match b.state {
            None => parts == Seq::<Seq<u8>>::empty(),
            Some(s) => {
                let from = match b.broadcast { Some((era, revision)) if era == s.era => revision + 1, _ => 0 };
                &&& parts == flat(from_on(s.revisions@, from)) + if !b.refresh_broadcast && s.refresh is Some { seq![bytes_view(&(s.refresh->0).1)] } else { Seq::empty() }
                &&& self.broadcast == Some((s.era, s.revision)) &&& self.refresh_broadcast
            }
        }
    }
    /// What `start_era` does when it succeeds.
    spec fn began(self, b: Self, did: Emitted, entries: Seq<EmitEntry>) -> bool {
        &&& self.state is Some &&& self.state->0.era > b.era_clock &&& self.state->0.revision == 0
        &&& did == (Emitted::Era { era: self.state->0.era, parts: self.state->0.revisions@[0]@.len() as usize })
        &&& bodies(self.state->0.live@) == asserted(entries)
        &&& carries(self.state->0.revisions@[0]@, self.scope, spelled(upserts_of(entries)))
    }
    /// What `sync` reports is what it did.
    pub closed spec fn did(self, b: Self, r: Result<Emitted, PartError>, entries: Seq<EmitEntry>, version: u64) -> bool {
        r matches Ok(did) ==> {
            &&& b.takes(version) ==> self.asserting() == Some(asserted(entries))
            &&& match did {
                Emitted::Nothing | Emitted::Refresh => self.at() == b.at() && self.asserting() == b.asserting(),
                Emitted::Revision { revision, parts } => {
                    &&& b.at() is Some &&& self.at() == Some(((b.at()->0).0, revision)) &&& revision == (b.at()->0).1 + 1
                    &&& self.state->0.revisions@[revision as int]@.len() == parts
                    &&& distinct(entries) ==> exists|changes: Seq<Change>| #[trigger] patched(b.asserting()->0, changes) == asserted(entries)
                            && carries(self.state->0.revisions@[revision as int]@, self.scope, spelled(changes))
                }
                Emitted::Era { .. } => self.began(b, did, entries),
            }
        }
    }
    /// The answer to a `Want`.
    pub closed spec fn answers(self, want: Want, r: Result<Vec<Bytes>, (u64, u32)>) -> bool {
        match r {
            Ok(parts) => {
                &&& self.state is Some &&& parts@.len() > 0
                &&& forall|i: int| 0 <= i < parts@.len() ==> asked(want, slot(bytes_view(&#[trigger] parts@[i])))
                &&& self.finds(want)
                &&& forall|n: int| 0 <= n < self.revision_wanted(want).len() && wanted(want.ranges@, n)
                        ==> views(parts@).contains(bytes_view(&#[trigger] self.revision_wanted(want)[n]))
            }
            Err(held) => held == (match self.at() { Some(at) => at, None => (0u64, 0u32) })
                && !(self.finds(want) && exists|n: int| 0 <= n < self.revision_wanted(want).len() && wanted(want.ranges@, n)),
        }
    }
    spec fn finds(self, want: Want) -> bool {
        self.state is Some && want.target.scope == self.scope && want.target.era == self.state->0.era && want.target.revision <= self.state->0.revision
    }
    spec fn revision_wanted(self, want: Want) -> Seq<Bytes> { self.state->0.revisions@[want.target.revision as int]@ }
}
/// `want` names the part at `s`.
pub open spec fn asked(want: Want, s: Slot) -> bool {
    s.scope == want.target.scope && s.era == want.target.era && s.revision == want.target.revision && !s.refresh && wanted(want.ranges@, s.number as int)
}
pub open spec fn wanted(ranges: Seq<PartRange>, n: int) -> bool { exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).first <= n <= ranges[i].last }

// ---- What the methods need ----
/// A part renewed to `expiry`, or left as it was if not `done`.
spec fn renewed_part(b: Seq<u8>, old: Seq<u8>, expiry: u32, done: bool) -> bool {
    &&& b.len() == old.len() &&& content(b) == content(old)
    &&& done ==> b.len() >= 121 && expiry_of(b) == expiry
    &&& b == old || (b.len() >= 121 && expiry_of(b) == expiry)
}
impl EraState {
    proof fn renewed_wf(self, before: Self, was: Self, scope: u16, at: int, expiry: u32, done: bool)
        requires before.wf(scope), before.grew_from(was), was.wf(scope), before.revision == was.revision, 0 <= at <= before.revision,
            self == (EraState { revisions: self.revisions, ..before }), before.signed_until@[at] < expiry, expiry == before.renew_to,
            self.revisions@ == before.revisions@.update(at, self.revisions@[at]),
            says_same(self.revisions@[at]@, before.revisions@[at]@),
            forall|n: int| 0 <= n < before.revisions@[at]@.len()
                ==> renewed_part(bytes_view(&#[trigger] self.revisions@[at]@[n]), bytes_view(&before.revisions@[at]@[n]), expiry, done),
        ensures self.wf(scope), self.grew_from(was),
            done ==> is_revision(self.revisions@[at]@, scope, self.era, at as u32, expiry),
    {
        let (new, old) = (self.revisions@[at]@, before.revisions@[at]@);
        assert(is_revision(old, scope, self.era, at as u32, self.signed_until@[at]));
        assert forall|n: int| 0 <= n < new.len() implies is_part(bytes_view(&#[trigger] new[n]), scope, self.era, at as u32, n, new.len() as int, self.signed_until@[at])
            && (done ==> expiry_of(bytes_view(&new[n])) == expiry) by {
            assert(is_part(bytes_view(&old[n]), scope, self.era, at as u32, n, old.len() as int, self.signed_until@[at]));
            same_content(bytes_view(&new[n]), bytes_view(&old[n]));
        }
        assert forall|r: int| 0 <= r <= self.revision implies is_revision((#[trigger] self.revisions@[r])@, scope, self.era, r as u32, self.signed_until@[r]) by {
            if r != at { assert(self.revisions@[r] == before.revisions@[r]); }
        }
        assert forall|r: int| 0 <= r <= was.revision implies says_same((#[trigger] self.revisions@[r])@, was.revisions@[r]@) by {
            assert(says_same(before.revisions@[r]@, was.revisions@[r]@));
            if r == at {
                assert forall|n: int| 0 <= n < was.revisions@[r]@.len() implies content(bytes_view(&#[trigger] new[n])) == content(bytes_view(&was.revisions@[r]@[n])) by { assert(content(bytes_view(&old[n])) == content(bytes_view(&was.revisions@[r]@[n]))); }
            } else { assert(self.revisions@[r] == before.revisions@[r]); }
        }
        assert forall|r: int| 0 <= r <= self.revision implies (#[trigger] self.revisions@[r])@.len() <= u16::MAX by { assert(self.revisions@[r]@.len() == before.revisions@[r]@.len()); }
    }
}
/// A copy of `Bytes` holds the same bytes.
proof fn copied() ensures forall|a: Bytes, b: Bytes| #[trigger] cloned(a, b) ==> bytes_view(&a) == bytes_view(&b) {}

proof fn asserted_from(entries: Seq<EmitEntry>)
    ensures
        forall|k: Key| #[trigger] asserted(entries).contains_key(k) ==> exists|j: int| 0 <= j < entries.len() && key_of(#[trigger] entries[j]) == k && asserted(entries)[k] == entries[j].body@,
        forall|j: int| 0 <= j < entries.len() ==> asserted(entries).contains_key(key_of(#[trigger] entries[j])),
        asserted(entries).len() <= entries.len(),
        distinct(entries) ==> forall|j: int| 0 <= j < entries.len() ==> held_in(asserted(entries), #[trigger] entries[j]),
    decreases entries.len()
{
    if entries.len() > 0 {
        let (rest, e, all) = (entries.drop_last(), entries.last(), asserted(entries));
        asserted_from(rest);
        assert forall|k: Key| #[trigger] all.contains_key(k) implies exists|j: int| 0 <= j < entries.len() && key_of(#[trigger] entries[j]) == k && all[k] == entries[j].body@ by {
            if k == key_of(e) { assert(entries[entries.len() - 1] == e); } else {
                assert(asserted(rest).contains_key(k));
                let j = choose|j: int| 0 <= j < rest.len() && key_of(#[trigger] rest[j]) == k && asserted(rest)[k] == rest[j].body@;
                assert(entries[j] == rest[j]);
            }
        }
        assert forall|j: int| 0 <= j < entries.len() implies all.contains_key(key_of(#[trigger] entries[j])) by { if j < rest.len() { assert(rest[j] == entries[j]); } }
        if distinct(entries) {
            assert(distinct(rest)) by { assert forall|i: int, j: int| 0 <= i < j < rest.len() implies key_of(#[trigger] rest[i]) != key_of(#[trigger] rest[j]) by { assert(entries[i] == rest[i] && entries[j] == rest[j]); } }
            assert forall|j: int| 0 <= j < entries.len() implies held_in(all, #[trigger] entries[j]) by {
                if j < rest.len() { assert(held_in(asserted(rest), rest[j])); assert(key_of(entries[j]) != key_of(entries[entries.len() - 1])); }
            }
        }
    }
}
/// Pairs of the keys and bodies of `entries` make the map that `entries` assert.
proof fn pairs_assert<V>(entries: Seq<EmitEntry>, pairs: Seq<(Key, V)>, view: spec_fn(V) -> Seq<u8>)
    requires pairs.len() == entries.len(), forall|i: int| 0 <= i < pairs.len() ==> (#[trigger] pairs[i]).0 == key_of(entries[i]) && view(pairs[i].1) == entries[i].body@,
    ensures from_pairs(pairs).map_values(view) == asserted(entries)
    decreases entries.len()
{
    if entries.len() > 0 {
        pairs_assert(entries.drop_last(), pairs.drop_last(), view);
        assert(pairs.last() == pairs[pairs.len() - 1]);
        assert(from_pairs(pairs).map_values(view) =~= asserted(entries));
    } else { assert(from_pairs(pairs).map_values(view) =~= asserted(entries)); }
}
/// The changes a revision carries: the upserts, then the removals.
spec fn changes_of(upserts: Seq<&EmitEntry>, tombstones: Seq<Key>) -> Seq<Change> {
    upserts.map_values(|e: &EmitEntry| Change { key: key_of(*e), body: Some(e.body@) }) + tombstones.map_values(|k: Key| Change { key: k, body: None })
}
spec fn is_entry(entries: Seq<EmitEntry>, e: EmitEntry) -> bool { exists|j: int| 0 <= j < entries.len() && #[trigger] entries[j] == e }
spec fn upserted(upserts: Seq<&EmitEntry>, e: EmitEntry) -> bool { exists|i: int| 0 <= i < upserts.len() && *#[trigger] upserts[i] == e }
/// What `sync` computes is the difference between what is live and what is wanted.
spec fn is_diff(entries: Seq<EmitEntry>, live: Map<Key, Seq<u8>>, upserts: Seq<&EmitEntry>, tombstones: Seq<Key>) -> bool {
    &&& forall|i: int| 0 <= i < upserts.len() ==> is_entry(entries, *#[trigger] upserts[i])
    &&& forall|j: int| 0 <= j < entries.len() ==> held_in(live, #[trigger] entries[j]) || upserted(upserts, entries[j])
    &&& forall|k: Key| #[trigger] tombstones.contains(k) <==> live.contains_key(k) && !asserted(entries).contains_key(k)
    &&& tombstones.len() <= live.len()
}
/// Every entry that `filter` rejected is held already; the others are the upserts.
proof fn upserts_are(entries: Seq<EmitEntry>, live: Map<Key, Seq<u8>>, keep: Seq<bool>, upserts: Seq<&EmitEntry>)
    requires keep.len() == entries.len(), upserts == entries.as_ref().filter_index(|j: int| keep[j]),
        forall|j: int| 0 <= j < keep.len() && !#[trigger] keep[j] ==> held_in(live, entries[j]),
    ensures
        forall|i: int| 0 <= i < upserts.len() ==> is_entry(entries, *#[trigger] upserts[i]),
        forall|j: int| 0 <= j < entries.len() ==> held_in(live, #[trigger] entries[j]) || upserted(upserts, entries[j]),
{
    let all = entries.as_ref();
    all.lemma_filter_index(|j: int| keep[j]);
    assert forall|i: int| 0 <= i < upserts.len() implies is_entry(entries, *#[trigger] upserts[i]) by {
        let j = choose|j: int| 0 <= j < all.len() && #[trigger] upserts[i] == #[trigger] all[j];
        assert(entries[j] == *upserts[i]);
    }
    assert forall|j: int| 0 <= j < entries.len() implies held_in(live, #[trigger] entries[j]) || upserted(upserts, entries[j]) by {
        if keep[j] {
            kept_is_there(all, keep, upserts, j);
            let i = choose|i: int| 0 <= i < upserts.len() && upserts[i] == all[j];
            assert(*upserts[i] == entries[j]);
        }
    }
}
/// The removals are the live keys that are not wanted.
proof fn removals_are(live: Set<Key>, wanted: Set<Key>, all: Seq<&Key>, keep: Seq<bool>, gone: Seq<&Key>, removals: Seq<Key>)
    requires all.unref().to_set() == live, all.len() == live.len(), keep.len() == all.len(), gone == all.filter_index(|j: int| keep[j]),
        forall|j: int| 0 <= j < keep.len() && !#[trigger] keep[j] ==> wanted.contains(*all[j]),
        gone.len() <= all.len(), forall|i: int| 0 <= i < gone.len() ==> !wanted.contains(*#[trigger] gone[i]),
        removals.len() == gone.len(), forall|i: int| 0 <= i < gone.len() ==> #[trigger] removals[i] == *gone[i],
    ensures forall|k: Key| #[trigger] removals.contains(k) <==> live.contains(k) && !wanted.contains(k), removals.len() <= live.len(),
{
    refs_index(all);
    all.lemma_filter_index(|j: int| keep[j]);
    assert forall|k: Key| #[trigger] removals.contains(k) <==> live.contains(k) && !wanted.contains(k) by {
        if removals.contains(k) {
            let i = choose|i: int| 0 <= i < removals.len() && removals[i] == k;
            assert(*gone[i] == k);
            let j = choose|j: int| 0 <= j < all.len() && #[trigger] gone[i] == #[trigger] all[j];
            assert(*all[j] == k);
            assert(all.unref().to_set().contains(k));
        }
        if live.contains(k) && !wanted.contains(k) {
            let j = choose|j: int| 0 <= j < all.len() && *#[trigger] all[j] == k;
            assert(keep[j]);
            kept_is_there(all, keep, gone, j);
            let i = choose|i: int| 0 <= i < gone.len() && gone[i] == all[j];
            assert(removals[i] == k);
        }
    }
}
proof fn patched_at(live: Map<Key, Seq<u8>>, changes: Seq<Change>, k: Key, b: Option<Seq<u8>>)
    requires forall|i: int| 0 <= i < changes.len() && (#[trigger] changes[i]).key == k ==> changes[i].body == b
    ensures at_key(patched(live, changes), k) == if touches(changes, k) { b } else { at_key(live, k) }
    decreases changes.len()
{
    if changes.len() > 0 {
        let (rest, c) = (changes.drop_last(), changes.last());
        assert(c == changes[changes.len() - 1]);
        assert forall|i: int| 0 <= i < rest.len() && (#[trigger] rest[i]).key == k implies rest[i].body == b by { assert(changes[i].key == k); }
        patched_at(live, rest, k, b);
        if touches(rest, k) { let i = choose|i: int| 0 <= i < rest.len() && (#[trigger] rest[i]).key == k; assert(changes[i].key == k); }
        if touches(changes, k) && c.key != k { let i = choose|i: int| 0 <= i < changes.len() && (#[trigger] changes[i]).key == k; assert(rest[i].key == k); }
    }
}
spec fn touches(changes: Seq<Change>, k: Key) -> bool { exists|i: int| 0 <= i < changes.len() && (#[trigger] changes[i]).key == k }
spec fn at_key(m: Map<Key, Seq<u8>>, k: Key) -> Option<Seq<u8>> { if m.contains_key(k) { Some(m[k]) } else { None } }
/// The difference turns what is live into what is wanted; an empty one means they are the same.
proof fn diff_patches(entries: Seq<EmitEntry>, live: Map<Key, Seq<u8>>, upserts: Seq<&EmitEntry>, tombstones: Seq<Key>)
    requires is_diff(entries, live, upserts, tombstones)
    ensures
        upserts.len() == 0 && tombstones.len() == 0 ==> live == asserted(entries),
        distinct(entries) ==> patched(live, changes_of(upserts, tombstones)) == asserted(entries),
{
    asserted_from(entries);
    let new = asserted(entries);
    if upserts.len() == 0 && tombstones.len() == 0 {
        assert forall|k: Key| live.contains_key(k) implies new.contains_key(k) by { assert(!tombstones.contains(k)); }
        assert forall|k: Key| new.contains_key(k) implies live.contains_key(k) && live[k] == new[k] by {
            let j = choose|j: int| 0 <= j < entries.len() && key_of(#[trigger] entries[j]) == k && new[k] == entries[j].body@;
            assert(held_in(live, entries[j]));
        }
        assert(live =~= new);
    }
    if distinct(entries) {
        let got = patched(live, changes_of(upserts, tombstones));
        assert forall|k: Key| #[trigger] at_key(got, k) == at_key(new, k) by { diff_at(entries, live, upserts, tombstones, k); }
        assert forall|k: Key| #[trigger] got.contains_key(k) == new.contains_key(k) by { assert(at_key(got, k) == at_key(new, k)); }
        assert forall|k: Key| new.contains_key(k) implies #[trigger] got[k] == new[k] by { assert(at_key(got, k) == at_key(new, k)); }
        assert(got =~= new);
    }
}
proof fn diff_at(entries: Seq<EmitEntry>, live: Map<Key, Seq<u8>>, upserts: Seq<&EmitEntry>, tombstones: Seq<Key>, k: Key)
    requires is_diff(entries, live, upserts, tombstones), distinct(entries)
    ensures at_key(patched(live, changes_of(upserts, tombstones)), k) == at_key(asserted(entries), k)
{
    asserted_from(entries);
    let (new, changes) = (asserted(entries), changes_of(upserts, tombstones));
    assert forall|i: int| 0 <= i < changes.len() && (#[trigger] changes[i]).key == k implies changes[i].body == at_key(new, k) by {
        if i < upserts.len() {
            let j = choose|j: int| 0 <= j < entries.len() && #[trigger] entries[j] == *upserts[i];
            assert(held_in(new, entries[j]));
        } else { assert(tombstones[i - upserts.len()] == k); assert(tombstones.contains(k)); }
    }
    patched_at(live, changes, k, at_key(new, k));
    if !touches(changes, k) {
        if new.contains_key(k) {
            let j = choose|j: int| 0 <= j < entries.len() && key_of(#[trigger] entries[j]) == k && new[k] == entries[j].body@;
            if !held_in(live, entries[j]) {
                let i = choose|i: int| 0 <= i < upserts.len() && *#[trigger] upserts[i] == entries[j];
                assert(changes[i].key == k);
            }
        } else if live.contains_key(k) {
            assert(tombstones.contains(k));
            let t = choose|t: int| 0 <= t < tombstones.len() && tombstones[t] == k;
            assert(changes[upserts.len() + t].key == k);
        }
    }
}

spec fn is_one_of(b: Bytes, held: Seq<Bytes>, takes: spec_fn(int) -> bool) -> bool {
    exists|n: int| 0 <= n < held.len() && #[trigger] takes(n) && bytes_view(&b) == bytes_view(&held[n])
}
/// `parts` are the held parts whose number `takes` accepts, some perhaps more than once.
spec fn picked(held: Seq<Bytes>, parts: Seq<Bytes>, takes: spec_fn(int) -> bool) -> bool {
    &&& forall|i: int| 0 <= i < parts.len() ==> is_one_of(#[trigger] parts[i], held, takes)
    &&& forall|n: int| 0 <= n < held.len() && takes(n) ==> views(parts).contains(bytes_view(&#[trigger] held[n]))
}
proof fn picked_same(held: Seq<Bytes>, parts: Seq<Bytes>, a: spec_fn(int) -> bool, b: spec_fn(int) -> bool)
    requires picked(held, parts, a), forall|n: int| 0 <= n < held.len() ==> #[trigger] a(n) == b(n)
    ensures picked(held, parts, b)
{
    assert forall|i: int| 0 <= i < parts.len() implies is_one_of(#[trigger] parts[i], held, b) by {
        assert(is_one_of(parts[i], held, a));
        let n = choose|n: int| 0 <= n < held.len() && #[trigger] a(n) && bytes_view(&parts[i]) == bytes_view(&held[n]);
        assert(b(n));
    }
    assert forall|n: int| 0 <= n < held.len() && b(n) implies views(parts).contains(bytes_view(&#[trigger] held[n])) by { assert(a(n)); }
}
/// One more held part looked at: `at`, which is taken if `takes`.
proof fn picked_next(held: Seq<Bytes>, before: Seq<Bytes>, parts: Seq<Bytes>, a: spec_fn(int) -> bool, b: spec_fn(int) -> bool, at: int, takes: bool)
    requires picked(held, before, a), 0 <= at < held.len(), forall|n: int| 0 <= n < held.len() ==> #[trigger] b(n) == (a(n) || (n == at && takes)),
        if takes { parts.len() == before.len() + 1 && parts.drop_last() == before && bytes_view(&parts.last()) == bytes_view(&held[at]) } else { parts == before },
    ensures picked(held, parts, b)
{
    assert forall|i: int| 0 <= i < parts.len() implies is_one_of(#[trigger] parts[i], held, b) by {
        if i < before.len() {
            assert(parts[i] == before[i]);
            assert(is_one_of(before[i], held, a));
            let n = choose|n: int| 0 <= n < held.len() && #[trigger] a(n) && bytes_view(&before[i]) == bytes_view(&held[n]);
            assert(b(n));
        } else { assert(b(at)); }
    }
    assert forall|n: int| 0 <= n < held.len() && b(n) implies views(parts).contains(bytes_view(&#[trigger] held[n])) by {
        let b = bytes_view(&held[n]);
        if a(n) {
            let i = choose|i: int| 0 <= i < views(before).len() && views(before)[i] == b;
            assert(parts[i] == before[i]); assert(views(parts)[i] == b);
        } else { assert(views(parts)[parts.len() - 1] == b); }
    }
}
proof fn wanted_next(ranges: Seq<PartRange>, i: int)
    requires 0 <= i < ranges.len()
    ensures forall|n: int| #[trigger] wanted(ranges.take(i + 1), n) == (wanted(ranges.take(i), n) || ranges[i].first <= n <= ranges[i].last)
{
    let (a, b) = (ranges.take(i), ranges.take(i + 1));
    assert forall|n: int| #[trigger] wanted(b, n) == (wanted(a, n) || ranges[i].first <= n <= ranges[i].last) by {
        if wanted(a, n) { let j = choose|j: int| 0 <= j < a.len() && (#[trigger] a[j]).first <= n <= a[j].last; assert(b[j] == a[j]); }
        if ranges[i].first <= n <= ranges[i].last { assert(b[i] == ranges[i]); }
        if wanted(b, n) { let j = choose|j: int| 0 <= j < b.len() && (#[trigger] b[j]).first <= n <= b[j].last; if j < i { assert(a[j] == b[j]); } }
    }
}
impl PartEmitter {
    proof fn picked_answers(self, want: Want, parts: Vec<Bytes>)
        requires self.wf(), self.ready(None), self.state is Some, want.target.scope == self.scope, want.target.era == self.state->0.era,
            self.finds(want) ==> picked(self.revision_wanted(want), parts@, |n: int| wanted(want.ranges@, n)),
            !self.finds(want) ==> parts@.len() == 0,
        ensures
            parts@.len() > 0 ==> self.answers(want, Ok(parts)) && self.gives(views(parts@)) && self.lasting(views(parts@)),
            parts@.len() == 0 ==> self.answers(want, Err((self.state->0.era, self.state->0.revision))),
    {
        let (s, held, r) = (self.state->0, self.revision_wanted(want), want.target.revision as int);
        let takes = |n: int| wanted(want.ranges@, n);
        s.vouches_all(self.scope);
        if self.finds(want) {
            assert(is_revision(s.revisions@[r]@, self.scope, s.era, r as u32, s.signed_until@[r]));
            assert forall|i: int| 0 <= i < parts@.len() implies asked(want, slot(bytes_view(&#[trigger] parts@[i]))) && s.vouches(bytes_view(&parts@[i]), self.scope) && s.holds(bytes_view(&parts@[i]))
                && expiry_of(bytes_view(&parts@[i])) >= s.renew_to by {
                assert(is_one_of(parts@[i], held, takes));
                let n = choose|n: int| 0 <= n < held.len() && #[trigger] takes(n) && bytes_view(&parts@[i]) == bytes_view(&held[n]);
                assert(is_part(bytes_view(&held[n]), self.scope, s.era, r as u32, n, held.len() as int, s.signed_until@[r]));
                assert(among(s.revisions@, bytes_view(&s.revisions@[r]@[n])));
                assert(s.signed_until@[r] >= s.renew_to);
            }
            assert forall|n: int| 0 <= n < held.len() && wanted(want.ranges@, n) implies views(parts@).contains(bytes_view(&#[trigger] held[n])) by { assert(takes(n)); }
        }
    }
}
impl EraState {
    /// What the state holds, it vouches for: each part, all of any revision on, and the refresh.
    proof fn vouches_all(self, scope: u16)
        requires self.wf(scope)
        ensures
            forall|b: Seq<u8>| #[trigger] among(self.revisions@, b) ==> self.vouches(b, scope),
            forall|from: int, i: int| 0 <= from && 0 <= i < flat(from_on(self.revisions@, from)).len() ==> self.vouches(#[trigger] flat(from_on(self.revisions@, from))[i], scope)
                    && among(self.revisions@, flat(from_on(self.revisions@, from))[i]),
            forall|from: int, i: int| 0 <= from && self.renewed(from) && 0 <= i < flat(from_on(self.revisions@, from)).len()
                ==> expiry_of(#[trigger] flat(from_on(self.revisions@, from))[i]) >= self.renew_to,
            self.refresh matches Some((_, b)) ==> self.vouches(bytes_view(&b), scope),
    {
        assert forall|b: Seq<u8>| #[trigger] among(self.revisions@, b) implies self.vouches(b, scope) by {
            let (r, n) = choose|r: int, n: int| 0 <= r < self.revisions@.len() && 0 <= n < self.revisions@[r]@.len() && bytes_view(&#[trigger] self.revisions@[r]@[n]) == b;
            assert(is_revision(self.revisions@[r]@, scope, self.era, r as u32, self.signed_until@[r]));
        }
        assert forall|from: int, i: int| 0 <= from && 0 <= i < flat(from_on(self.revisions@, from)).len() implies self.vouches(#[trigger] flat(from_on(self.revisions@, from))[i], scope)
            && among(self.revisions@, flat(from_on(self.revisions@, from))[i])
            && (self.renewed(from) ==> expiry_of(flat(from_on(self.revisions@, from))[i]) >= self.renew_to) by {
            let (some, b) = (from_on(self.revisions@, from), flat(from_on(self.revisions@, from))[i]);
            flat_has(some);
            let (r, n) = choose|r: int, n: int| 0 <= r < some.len() && 0 <= n < some[r]@.len() && bytes_view(&#[trigger] some[r]@[n]) == b;
            assert(bytes_view(&self.revisions@[from + r]@[n]) == b);
            assert(is_revision(self.revisions@[from + r]@, scope, self.era, (from + r) as u32, self.signed_until@[from + r]));
            if self.renewed(from) { assert(self.signed_until@[from + r] >= self.renew_to); }
        }
    }
}

// ---- Any sequence of calls ----
/// Every call there is that changes an emitter or hands out parts. Those that hand out held parts renew them first, as
/// `renew_held` asks: if that fails, nothing is handed out.
enum Request<'a> {
    Sync { entity: [u8; 32], origin: u64, version: u64, entries: Vec<EmitEntry>, fence: Vec<u8>, expiry: u32, ttl_secs: u32, now_unix_ms: u64, sign: Signer<'a> },
    RenewHeld { sign: Signer<'a> },
    Withdraw,
    TakeBroadcast,
    CatchUp { mark: Option<SentMark>, sign: Signer<'a> },
    FullEra { sign: Signer<'a> },
    Beacon,
    Lookup { want: Want, sign: Signer<'a> },
}
/// 2^63 - 1: in milliseconds, 292 million years.
spec fn far() -> int { 0x7fff_ffff_ffff_ffff }
impl Request<'_> {
    /// Inputs that no caller can or does exceed: the clock before `FAR`, entries whose lengths a `usize` holds (`room_for`), and no mark of revision `u32::MAX`.
    spec fn ok(self) -> bool {
        &&& self matches Request::Sync { entries, now_unix_ms, .. } ==> now_unix_ms <= far() && room_for(entries@)
        &&& self matches Request::CatchUp { mark: Some(m), .. } ==> m.revision < u32::MAX
    }
}
spec fn not_after(a: (u64, u32), b: (u64, u32)) -> bool { a.0 < b.0 || (a.0 == b.0 && a.1 <= b.1) }
/// What `current` reports, and the set that is asserted under it.
type Point = (Option<(u64, u32)>, Option<Map<Key, Seq<u8>>>);
/// Versions never go back, and one version stands for one set.
spec fn forward(trail: Seq<Point>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < trail.len() && (#[trigger] trail[i]).0 is Some && (#[trigger] trail[j]).0 is Some
        ==> not_after(trail[i].0->0, trail[j].0->0) && (trail[i].0 == trail[j].0 ==> trail[i].1 == trail[j].1)
}
impl PartEmitter {
    spec fn point(self) -> Point { (self.at(), self.asserting()) }
    /// After `n` calls.
    spec fn aged(self, n: int) -> bool {
        self.counters.within(EmitCounters { parts_signed: 0, eras_started: 0, revisions_emitted: 0, refreshes_emitted: 0, parts_renewed: 0 }, 2 * n * step()) && self.era_clock <= far() + n
    }
    /// `p` is not ahead of the emitter, and if it is where the emitter is, it has its set.
    spec fn past(self, p: Point) -> bool {
        p.0 matches Some(v) ==> v.0 <= self.era_clock && (self.state is Some ==> not_after(v, self.at()->0) && (p.0 == self.at() ==> p.1 == self.asserting()))
    }
    /// `b` was handed out before: of an era that is over, or vouched for.
    spec fn knows(self, b: Seq<u8>) -> bool {
        slot(b).era <= self.era_clock && (self.state matches Some(s) ==> slot(b).era == s.era ==> s.vouches(b, self.scope))
    }
    /// `x` was handed out when `current` said `w`: what was signed since, for a later revision, expires no earlier.
    spec fn outlasts(self, x: Seq<u8>, w: (u64, u32)) -> bool {
        w.0 <= self.era_clock && (self.state matches Some(s) ==> s.era == w.0 ==> {
            &&& s.revision >= w.1 &&& s.latest_expiry >= expiry_of(x)
            &&& forall|r: int, n: int| w.1 < r <= s.revision && 0 <= n < s.revisions@[r]@.len() ==> expiry_of(bytes_view(&#[trigger] s.revisions@[r]@[n])) >= expiry_of(x)
            &&& s.refresh is Some && s.refresh_revision > w.1 ==> (s.refresh->0).0 >= expiry_of(x)
        })
    }
    proof fn still_outlasts(self, b: Self, x: Seq<u8>, w: (u64, u32))
        requires self.follows(b), b.outlasts(x, w), self.wf(), b.wf() ensures self.outlasts(x, w)
    {
        if self.state is Some && self.state->0.era == w.0 {
            let (s, t) = (self.state->0, b.state->0);
            assert(s.grew_from(t));
            assert forall|r: int, n: int| w.1 < r <= s.revision && 0 <= n < s.revisions@[r]@.len() implies expiry_of(bytes_view(&#[trigger] s.revisions@[r]@[n])) >= expiry_of(x) by {
                if r <= t.revision { assert(says_same(s.revisions@[r]@, t.revisions@[r]@)); assert(expiry_of(bytes_view(&t.revisions@[r]@[n])) >= expiry_of(x)); }
            }
        }
    }
    /// What is handed out now expires no earlier than what was handed out before its revision was made.
    proof fn rises(self, out: Seq<Seq<u8>>, when: Seq<(u64, u32)>, parts: Seq<Seq<u8>>)
        requires self.wf(), self.gives(parts), rising(out, when), forall|i: int| 0 <= i < out.len() ==> self.outlasts(out[i], #[trigger] when[i])
        ensures rising(out + parts, when + self.stamps(parts.len())),
            forall|i: int| 0 <= i < out.len() + parts.len() ==> self.outlasts((out + parts)[i], #[trigger] (when + self.stamps(parts.len()))[i])
    {
        let now = self.stamps(parts.len());
        let (all, whens) = (out + parts, when + now);
        assert forall|i: int| 0 <= i < parts.len() implies slot(#[trigger] parts[i]).era == self.state->0.era && slot(parts[i]).revision <= self.state->0.revision
            && expiry_of(parts[i]) <= self.state->0.latest_expiry && (forall|x: Seq<u8>, w: (u64, u32)| #[trigger] self.outlasts(x, w) && slot(parts[i]).era == w.0 && slot(parts[i]).revision > w.1
                ==> expiry_of(parts[i]) >= expiry_of(x)) by {
            let (s, b) = (self.state->0, parts[i]);
            assert(s.vouches(b, self.scope) && s.holds(b));
            if among(s.revisions@, b) {
                let (r, n) = choose|r: int, n: int| 0 <= r < s.revisions@.len() && 0 <= n < s.revisions@[r]@.len() && bytes_view(&#[trigger] s.revisions@[r]@[n]) == b;
                assert(is_revision(s.revisions@[r]@, self.scope, s.era, r as u32, s.signed_until@[r]));
                assert(s.signed_until@[r] <= s.latest_expiry);
            }
        }
        assert forall|i: int| 0 <= i < all.len() implies self.outlasts(all[i], #[trigger] whens[i]) by {
            if i >= out.len() { assert(all[i] == parts[i - out.len()]); assert(whens[i] == self.at()->0); } else { assert(whens[i] == when[i]); }
        }
        assert forall|i: int| 0 <= i < all.len() implies slot(#[trigger] all[i]).era == whens[i].0 && slot(all[i]).revision <= whens[i].1 by {
            if i >= out.len() { assert(all[i] == parts[i - out.len()]); } else { assert(all[i] == out[i]); }
        }
        assert forall|i: int, j: int| 0 <= i < j < all.len() && slot(#[trigger] all[i]).era == slot(#[trigger] all[j]).era && slot(all[j]).revision > whens[i].1
            implies expiry_of(all[j]) >= expiry_of(all[i]) by {
            if j >= out.len() { assert(all[j] == parts[j - out.len()]); assert(self.outlasts(all[i], whens[i])); } else { assert(all[i] == out[i] && all[j] == out[j] && whens[i] == when[i]); }
        }
    }
    /// The time `n` parts are handed out now.
    spec fn stamps(self, n: nat) -> Seq<(u64, u32)> { Seq::new(n, |i: int| self.at()->0) }
    proof fn later(self, b: Self)
        requires self.follows(b), b.wf(), self.wf()
        ensures forall|p: Point| b.past(p) ==> #[trigger] self.past(p), forall|x: Seq<u8>| b.knows(x) ==> #[trigger] self.knows(x)
    {
        assert forall|x: Seq<u8>| b.knows(x) implies #[trigger] self.knows(x) by {
            if self.state is Some && slot(x).era == self.state->0.era {
                let (s, t, r) = (self.state->0, b.state->0, slot(x).revision as int);
                assert(s.grew_from(t));
                assert(t.vouches(x, self.scope));
                assert(says_same(s.revisions@[r]@, t.revisions@[r]@));
            }
        }
    }
    proof fn follows_on(self, b: Self, a: Self)
        requires self.follows(b), b.follows(a), self.wf(), b.wf(), a.wf()
        ensures self.follows(a)
    {
        if self.state is Some && self.state->0.era <= a.era_clock { self.state->0.grew_on(b.state->0, a.state->0); }
    }
    /// Two parts vouched for at once that have one place say the same.
    proof fn no_two(self, a: Seq<u8>, b: Seq<u8>)
        requires self.wf(), self.gives(seq![a]), self.knows(b), slot(a) == slot(b)
        ensures content(a) == content(b)
    {
        let s = self.state->0;
        assert(s.vouches(seq![a][0], self.scope));
        if slot(a).refresh { assert(body_of(a) =~= Seq::empty()); assert(body_of(b) =~= Seq::empty()); content_is(a, b); }
    }
    proof fn given(self, out: Seq<Seq<u8>>, parts: Seq<Seq<u8>>)
        requires self.wf(), self.gives(parts), consistent(out), forall|i: int| 0 <= i < out.len() ==> self.knows(#[trigger] out[i])
        ensures consistent(out + parts), forall|i: int| 0 <= i < out.len() + parts.len() ==> self.knows(#[trigger] (out + parts)[i])
    {
        let all = out + parts;
        assert forall|i: int| 0 <= i < all.len() implies self.knows(#[trigger] all[i]) by { if i >= out.len() { assert(all[i] == parts[i - out.len()]); } else { assert(all[i] == out[i]); } }
        assert forall|i: int, j: int| 0 <= i < all.len() && 0 <= j < all.len() && slot(#[trigger] all[i]) == slot(#[trigger] all[j]) implies content(all[i]) == content(all[j]) by {
            if i >= out.len() { assert(self.state->0.vouches(parts[i - out.len()], self.scope)); self.no_two(all[i], all[j]); }
            else if j >= out.len() { assert(self.state->0.vouches(parts[j - out.len()], self.scope)); self.no_two(all[j], all[i]); }
            else { assert(all[i] == out[i] && all[j] == out[j]); }
        }
    }
}

/// `out[i]` was handed out when `current` said `when[i]`. No part of a later revision than that expires before it if it was handed
/// out later, and no refresh of one does.
spec fn rising(out: Seq<Seq<u8>>, when: Seq<(u64, u32)>) -> bool {
    &&& out.len() == when.len()
    &&& forall|i: int| 0 <= i < out.len() ==> slot(#[trigger] out[i]).era == when[i].0 && slot(out[i]).revision <= when[i].1
    &&& forall|i: int, j: int| 0 <= i < j < out.len() && slot(#[trigger] out[i]).era == slot(#[trigger] out[j]).era && slot(out[j]).revision > when[i].1
            ==> expiry_of(out[j]) >= expiry_of(out[i])
}

/// One call, and the parts it handed out.
fn run(e: &mut PartEmitter, request: Request<'_>, Ghost(n): Ghost<int>) -> (parts: Vec<Bytes>)
    requires old(e).wf(), request.ok(), old(e).aged(n), 0 <= n < 0x1_0000_0000,
    ensures final(e).wf(), final(e).follows(*old(e)), final(e).gives(views(parts@)), final(e).aged(n + 1),
{
    let ghost start = *e;
    let mut parts: Vec<Bytes> = Vec::new();
    assert(views(parts@) =~= Seq::empty());
    match request {
        Request::Sync { entity, origin, version, entries, fence, expiry, ttl_secs, now_unix_ms, sign } => {
            let _ = e.sync(entity, origin, version, entries.as_slice(), fence.as_slice(), expiry, ttl_secs, now_unix_ms, sign);
        }
        Request::RenewHeld { sign } => { let _ = e.renew_held(sign); }
        Request::Withdraw => e.withdraw(),
        Request::TakeBroadcast => { parts = e.take_broadcast(); }
        Request::CatchUp { mark, sign } => { if e.renew_held(sign).is_ok() { proof { e.ready_for(mark); } parts = e.catch_up(mark).0; } }
        Request::FullEra { sign } => { if e.renew_held(sign).is_ok() { parts = e.full_era(); } }
        Request::Beacon => { if let Some(b) = e.beacon() { parts.push(b); assert(views(parts@) =~= seq![bytes_view(&b)]); } }
        Request::Lookup { want, sign } => { if e.renew_held(sign).is_ok() { if let Ok(found) = e.lookup(&want) { parts = found; } } }
    }
    parts
}
impl PartEmitter {
    proof fn ready_for(self, mark: Option<SentMark>) requires self.ready(None) ensures self.ready(mark) {}
    proof fn itself(self) ensures self.follows(self) {}
}

/// THEOREM. Take a new emitter and up to 2^32 calls in any order, with any signers and announcements, and a clock that may
/// step back but is below 2^63. The era and revision it reports never go back, and as long as they are the same, so is the set of entries it
/// asserts. No two parts it ever handed out have the same entity, scope, era, revision and part number, both or neither
/// being a refresh, and differ in anything but hop count, expiry and signature. Whatever expiries the announcements ask for,
/// a part or refresh of a revision made after a part was handed out does not expire before that part, if both are of one era.
fn any_requests(scope: u16, requests: Vec<Request<'_>>) -> (r: (PartEmitter, Ghost<Seq<Point>>, Ghost<Seq<Seq<u8>>>, Ghost<Seq<(u64, u32)>>))
    requires requests@.len() <= 0x1_0000_0000, forall|i: int| 0 <= i < requests@.len() ==> (#[trigger] requests@[i]).ok(),
    ensures r.0.wf(), r.1@.len() == requests@.len() + 1, r.1@.last() == r.0.point(), forward(r.1@), consistent(r.2@), rising(r.2@, r.3@),
{
    let mut e = PartEmitter::for_scope(scope);
    let ghost all = requests@;
    let ghost mut trail = seq![e.point()];
    let ghost mut out = Seq::<Seq<u8>>::empty();
    let ghost mut when = Seq::<(u64, u32)>::empty();
    for request in it: requests
        invariant e.wf(), it.seq() == all, all.len() <= 0x1_0000_0000, forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]).ok(),
            e.aged(it.index() as int), trail.len() == it.index() + 1, trail.last() == e.point(), forward(trail), consistent(out),
            forall|i: int| 0 <= i < trail.len() ==> e.past(#[trigger] trail[i]), forall|i: int| 0 <= i < out.len() ==> e.knows(#[trigger] out[i]),
            rising(out, when), forall|i: int| 0 <= i < out.len() ==> e.outlasts(out[i], #[trigger] when[i]),
    {
        let ghost (before, earlier) = (e, trail);
        assert(all[it.index() as int].ok());
        let parts = run(&mut e, request, Ghost(it.index() as int));
        proof {
            e.later(before);
            e.given(out, views(parts@));
            assert forall|i: int| 0 <= i < out.len() implies e.outlasts(out[i], #[trigger] when[i]) by { e.still_outlasts(before, out[i], when[i]); }
            e.rises(out, when, views(parts@));
            when = when + e.stamps(views(parts@).len());
            out = out + views(parts@);
            trail = trail.push(e.point());
            assert forall|i: int| 0 <= i < trail.len() implies e.past(#[trigger] trail[i]) by { if i < earlier.len() { assert(trail[i] == earlier[i]); assert(before.past(earlier[i])); } }
            assert forall|i: int, j: int| 0 <= i <= j < trail.len() && (#[trigger] trail[i]).0 is Some && (#[trigger] trail[j]).0 is Some
                implies not_after(trail[i].0->0, trail[j].0->0) && (trail[i].0 == trail[j].0 ==> trail[i].1 == trail[j].1) by {
                if j < earlier.len() { assert(trail[i] == earlier[i] && trail[j] == earlier[j]); } else { assert(e.past(trail[i])); }
            }
        }
    }
    (e, Ghost(trail), Ghost(out), Ghost(when))
}

/// Every part held now is in `got`, and lasts there as long as the latest refresh.
spec fn has_era(e: PartEmitter, got: Seq<Seq<u8>>) -> bool {
    e.state matches Some(s) ==> forall|r: int, n: int| 0 <= r <= s.revision && 0 <= n < s.revisions@[r]@.len()
        ==> lasts(got, s.era, r, content(bytes_view(&#[trigger] s.revisions@[r]@[n])), s.renew_to)
}
/// Among `got` is a part of revision `r` that says `c`; and that part with an expiry of `until` or later, or a refresh with such an
/// expiry that extends it: of the same era, and of revision `r` or a later one.
spec fn lasts(got: Seq<Seq<u8>>, era: u64, r: int, c: (Seq<u8>, Seq<u8>), until: u32) -> bool {
    &&& exists|i: int| 0 <= i < got.len() && content(#[trigger] got[i]) == c
    &&& exists|i: int| 0 <= i < got.len() && extends(#[trigger] got[i], era, r, c, until)
}
spec fn extends(b: Seq<u8>, era: u64, r: int, c: (Seq<u8>, Seq<u8>), until: u32) -> bool {
    expiry_of(b) >= until && (content(b) == c || (slot(b).refresh && slot(b).era == era && slot(b).revision >= r))
}
proof fn lasts_on(got: Seq<Seq<u8>>, more: Seq<Seq<u8>>, era: u64, r: int, c: (Seq<u8>, Seq<u8>), until: u32)
    requires lasts(got, era, r, c, until) ensures lasts(got + more, era, r, c, until)
{
    let i = choose|i: int| 0 <= i < got.len() && content(#[trigger] got[i]) == c; assert((got + more)[i] == got[i]);
    let j = choose|j: int| 0 <= j < got.len() && extends(#[trigger] got[j], era, r, c, until); assert((got + more)[j] == got[j]);
}
spec fn until_of(m: SentMark) -> u32 { match m.refresh { Some(e) => e, None => 0 } }
/// The peer has what its mark says: the revisions of the mark's era up to the mark's, until the expiry it names. If that is not
/// the latest refresh's, that refresh is later and extends all of them.
spec fn marked(e: PartEmitter, mark: Option<SentMark>, got: Seq<Seq<u8>>) -> bool {
    mark matches Some(m) ==> m.era <= e.era_clock && (e.state matches Some(s) ==> s.era == m.era ==> {
        &&& m.revision <= s.revision
        &&& forall|r: int, n: int| 0 <= r <= m.revision && 0 <= n < s.revisions@[r]@.len()
                ==> lasts(got, s.era, r, content(bytes_view(&#[trigger] s.revisions@[r]@[n])), until_of(m))
        &&& m.refresh == s.refresh_expiry() || (s.refresh is Some && m.revision <= s.refresh_revision && (m.refresh is Some ==> m.refresh->0 < (s.refresh->0).0))
    })
}
proof fn still_marked(e: PartEmitter, b: PartEmitter, mark: Option<SentMark>, got: Seq<Seq<u8>>)
    requires marked(b, mark, got), e.follows(b), e.wf(), b.wf() ensures marked(e, mark, got)
{
    if mark is Some && e.state is Some && e.state->0.era == mark->0.era {
        let (s, t, m) = (e.state->0, b.state->0, mark->0);
        assert(s.grew_from(t));
        assert forall|r: int, n: int| 0 <= r <= m.revision && 0 <= n < s.revisions@[r]@.len()
            implies lasts(got, s.era, r, content(bytes_view(&#[trigger] s.revisions@[r]@[n])), until_of(m)) by {
            assert(says_same(s.revisions@[r]@, t.revisions@[r]@)); assert(lasts(got, t.era, r, content(bytes_view(&t.revisions@[r]@[n])), until_of(m)));
        }
    }
}
proof fn now_marked(e: PartEmitter, mark: Option<SentMark>, got: Seq<Seq<u8>>, parts: Seq<Seq<u8>>, new: Option<SentMark>)
    requires marked(e, mark, got), e.wf(), e.caught_up(mark, parts, new), e.lasting(parts)
    ensures marked(e, new, got + parts), has_era(e, got + parts), new matches Some(m) ==> m.revision <= COMPACT_AFTER_REVISIONS
{
    if e.state is Some {
        let (s, all) = (e.state->0, got + parts);
        let from = s.lacks_from(mark);
        let some = from_on(s.revisions@, from);
        flat_has(some);
        assert forall|r: int, n: int| 0 <= r <= s.revision && 0 <= n < s.revisions@[r]@.len()
            implies lasts(all, s.era, r, content(bytes_view(&#[trigger] s.revisions@[r]@[n])), s.renew_to) by {
            let b = bytes_view(&s.revisions@[r]@[n]);
            if r < from {
                lasts_on(got, parts, s.era, r, content(b), until_of(mark->0));
                if s.lacks_refresh(mark) {
                    let last = parts.last();
                    assert(last == bytes_view(&(s.refresh->0).1));
                    assert(all[all.len() - 1] == last);
                    assert(extends(all[all.len() - 1], s.era, r, content(b), s.renew_to));
                }
            } else {
                assert(some[r - from]@[n] == s.revisions@[r]@[n]);
                assert(flat(some).contains(b));
                let i = choose|i: int| 0 <= i < flat(some).len() && flat(some)[i] == b;
                assert(parts[i] == b); assert(all[got.len() + i] == b);
                assert(extends(all[got.len() + i], s.era, r, content(b), s.renew_to));
            }
        }
    }
}

/// THEOREM. Take a new emitter, up to 2^30 such calls in any order, and one peer that is given what `catch_up` returns for its last
/// mark, starting with none, whenever `visits` says so. If the last call was followed by such a visit, and the renewing before
/// it did not fail, the peer has been given every part of the era held then, whatever happened between its visits: new revisions,
/// new eras, a withdrawal. And each until the latest refresh expires, or later: with that expiry itself, or by a refresh of its
/// revision or a later one, also if a revision replaced that refresh before the visit.
fn any_visits(scope: u16, requests: Vec<Request<'_>>, visits: Vec<bool>, sign: Signer<'_>) -> (r: (PartEmitter, bool, Ghost<Seq<Seq<u8>>>))
    requires requests@.len() == visits@.len(), requests@.len() <= 0x4000_0000, forall|i: int| 0 <= i < requests@.len() ==> (#[trigger] requests@[i]).ok(),
    ensures r.1 ==> has_era(r.0, r.2@),
{
    let mut e = PartEmitter::for_scope(scope);
    let mut visited = false;
    let mut mark: Option<SentMark> = None;
    let ghost all = requests@;
    let ghost mut got = Seq::<Seq<u8>>::empty();
    let mut at: usize = 0;
    for request in it: requests
        invariant e.wf(), it.seq() == all, all.len() <= 0x4000_0000, forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]).ok(),
            visits@.len() == all.len(), at == it.index(), e.aged(2 * it.index()), marked(e, mark, got),
            mark matches Some(m) ==> m.revision <= COMPACT_AFTER_REVISIONS, visited ==> has_era(e, got),
    {
        let ghost before = e;
        assert(all[it.index() as int].ok());
        run(&mut e, request, Ghost(2 * it.index()));
        proof { still_marked(e, before, mark, got); }
        let ghost middle = e;
        let renewed = e.renew_held(sign).is_ok();
        proof { still_marked(e, middle, mark, got); }
        visited = visits[at] && renewed;
        if visited {
            proof { e.ready_for(mark); }
            let (parts, new) = e.catch_up(mark);
            proof { now_marked(e, mark, got, views(parts@), new); got = got + views(parts@); }
            mark = new;
        }
        at += 1;
    }
    (e, visited, Ghost(got))
}
}
