//! What the repair messages (`cap_part/repair.rs`) and the lists of missing parts say, and the
//! lemmas about them. Everything here is checked but the four contracts for library functions.
use vstd::prelude::*;
use vstd::bytes::*;
use crate::cap_part::{MissingRevision, NotHeld, PartRange, RepairError, RepairMessage, RevisionId, Want, MAX_WANT_PARTS, MAX_WANT_RANGES};
use crate::lemmas::*;
verus! {
// ASSUMPTION: `to_le_bytes` is the inverse of `from_le_bytes`, whose contract vstd has. vstd states
// the same three facts, for functions of its own that return a `Vec` (`u16_to_le_bytes`, ..).
pub assume_specification [<u16>::to_le_bytes] (x: u16) -> (r: [u8; 2]) ensures r@ == spec_u16_to_le_bytes(x);
pub assume_specification [<u32>::to_le_bytes] (x: u32) -> (r: [u8; 4]) ensures r@ == spec_u32_to_le_bytes(x);
pub assume_specification [<u64>::to_le_bytes] (x: u64) -> (r: [u8; 8]) ensures r@ == spec_u64_to_le_bytes(x);
// ASSUMPTION: what the standard library documents of `as_chunks`, which vstd does not cover.
pub assume_specification<T, const N: usize> [<[T]>::as_chunks::<N>] (s: &[T]) -> (r: (&[[T; N]], &[T]))
    requires N != 0
    ensures r.0@.len() == s@.len() / (N as nat), r.1@ == s@.skip(s@.len() / (N as nat) * N),
        forall|i: int| 0 <= i < r.0@.len() ==> (#[trigger] r.0@[i])@ == s@.subrange(i * N, i * N + N);

impl PartRange {
    pub open spec fn has(self, p: int) -> bool { self.first <= p <= self.last }
    pub open spec fn size(self) -> nat { if self.last < self.first { 0 } else { (self.last - self.first + 1) as nat } }
}
/// Part `p` lies in one of the ranges.
pub open spec fn names(rs: Seq<PartRange>, p: int) -> bool { exists|i: int| 0 <= i < rs.len() && (#[trigger] rs[i]).has(p) }
/// No range is inverted, and each ends before the next begins.
pub open spec fn ascending(rs: Seq<PartRange>) -> bool {
    &&& forall|i: int| 0 <= i < rs.len() ==> (#[trigger] rs[i]).first <= rs[i].last
    &&& forall|i: int, j: int| 0 <= i < j < rs.len() ==> (#[trigger] rs[i]).last < (#[trigger] rs[j]).first
}
/// Between two ranges there is a part that neither names.
pub open spec fn apart(rs: Seq<PartRange>) -> bool {
    forall|i: int, j: int| 0 <= i < j < rs.len() ==> (#[trigger] rs[i]).last + 1 < (#[trigger] rs[j]).first
}
/// Every range ends before part `hi`.
pub open spec fn below(rs: Seq<PartRange>, hi: int) -> bool { forall|i: int| 0 <= i < rs.len() ==> (#[trigger] rs[i]).last < hi }
/// Every range of `a` ends before every range of `b` begins.
pub open spec fn before(a: Seq<PartRange>, b: Seq<PartRange>) -> bool {
    forall|i: int, j: int| 0 <= i < a.len() && 0 <= j < b.len() ==> (#[trigger] a[i]).last < (#[trigger] b[j]).first
}
/// The parts in all the ranges, counted range by range.
pub open spec fn parts_in(rs: Seq<PartRange>) -> nat decreases rs.len() {
    if rs.len() == 0 { 0 } else { parts_in(rs.drop_last()) + rs.last().size() }
}
/// The ranges are exactly the parts below `n` that the bitmap does not hold.
pub open spec fn unheld(rs: Seq<PartRange>, bits: Seq<u64>, n: int) -> bool {
    forall|p: int| #[trigger] names(rs, p) <==> 0 <= p < n && !bit(bits, p)
}

impl Want {
    /// The bounds of §7.
    pub open spec fn valid(self) -> bool {
        &&& 1 <= self.ranges@.len() <= MAX_WANT_RANGES
        &&& ascending(self.ranges@)
        &&& parts_in(self.ranges@) <= MAX_WANT_PARTS
    }
}
/// One of the `Want`s names part `p`.
pub open spec fn asks(ws: Seq<Want>, p: int) -> bool { exists|i: int| 0 <= i < ws.len() && names((#[trigger] ws[i]).ranges@, p) }
/// The `Want`s name parts in ascending order, so none twice.
pub open spec fn in_order(ws: Seq<Want>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ws.len() ==> before((#[trigger] ws[i]).ranges@, (#[trigger] ws[j]).ranges@)
}

pub proof fn ascending_push(rs: Seq<PartRange>, k: int)
    requires 0 <= k < rs.len(), ascending(rs.take(k)), rs[k].first <= rs[k].last, k > 0 ==> rs[k - 1].last < rs[k].first
    ensures ascending(rs.take(k + 1))
{
    let (a, b) = (rs.take(k), rs.take(k + 1));
    assert forall|i: int| 0 <= i < k + 1 implies (#[trigger] b[i]).first <= b[i].last by { if i < k { assert(a[i] == b[i]); } }
    assert forall|i: int, j: int| 0 <= i < j < k + 1 implies (#[trigger] b[i]).last < (#[trigger] b[j]).first by {
        assert(a[i] == b[i]);
        if j < k { assert(a[j] == b[j]); } else { assert(a[k - 1] == rs[k - 1]); if i < k - 1 { assert(a[i].last < a[k - 1].first); } }
    }
}
pub proof fn names_push(rs: Seq<PartRange>, r: PartRange)
    ensures forall|p: int| #[trigger] names(rs.push(r), p) <==> names(rs, p) || r.has(p), parts_in(rs.push(r)) == parts_in(rs) + r.size()
{
    let to = rs.push(r);
    assert(to.drop_last() =~= rs);
    assert forall|p: int| #[trigger] names(to, p) <==> names(rs, p) || r.has(p) by {
        if names(rs, p) { let i = choose|i: int| 0 <= i < rs.len() && (#[trigger] rs[i]).has(p); assert(to[i].has(p)); }
        if r.has(p) { assert(to[rs.len() as int].has(p)); }
        if names(to, p) { let i = choose|i: int| 0 <= i < to.len() && (#[trigger] to[i]).has(p); if i < rs.len() { assert(rs[i].has(p)); } }
    }
}
pub proof fn asks_push(ws: Seq<Want>, w: Want)
    ensures forall|p: int| #[trigger] asks(ws.push(w), p) <==> asks(ws, p) || names(w.ranges@, p)
{
    let to = ws.push(w);
    assert forall|p: int| #[trigger] asks(to, p) <==> asks(ws, p) || names(w.ranges@, p) by {
        if asks(ws, p) { let i = choose|i: int| 0 <= i < ws.len() && names((#[trigger] ws[i]).ranges@, p); assert(names(to[i].ranges@, p)); }
        if names(w.ranges@, p) { assert(names(to[ws.len() as int].ranges@, p)); }
        if asks(to, p) { let i = choose|i: int| 0 <= i < to.len() && names((#[trigger] to[i]).ranges@, p); if i < ws.len() { assert(names(ws[i].ranges@, p)); } }
    }
}
pub proof fn parts_bound(rs: Seq<PartRange>) ensures parts_in(rs) <= rs.len() * 0x1_0000 decreases rs.len()
{ if rs.len() > 0 { parts_bound(rs.drop_last()); } }
/// What `Iterator::sum` adds up is `parts_in`, and so is what it adds up on the way.
pub proof fn sum_is_parts(sizes: Seq<usize>, rs: Seq<PartRange>)
    requires sizes.len() == rs.len(), forall|i: int| 0 <= i < rs.len() ==> #[trigger] sizes[i] == rs[i].size()
    ensures vstd::std_specs::iter::usize_sum(sizes) == parts_in(rs), parts_in(rs) <= rs.len() * 0x1_0000
    decreases rs.len()
{
    parts_bound(rs);
    if rs.len() > 0 {
        assert forall|i: int| 0 <= i < rs.len() - 1 implies #[trigger] sizes.drop_last()[i] == rs.drop_last()[i].size() by { assert(sizes[i] == rs[i].size()); }
        assert(sizes.last() == sizes[rs.len() - 1]);
        sum_is_parts(sizes.drop_last(), rs.drop_last());
    }
}

/// The same of what an iterator will give, as far as `done` says that it has.
pub proof fn sizes_add_up(sizes: Seq<usize>, done: Seq<bool>, rs: Seq<PartRange>)
    requires sizes.len() == rs.len(), done.len() == rs.len(), rs.len() * 0x1_0000 <= usize::MAX,
        forall|i: int| 0 <= i < rs.len() && #[trigger] done[i] ==> sizes[i] == rs[i].size(),
    ensures
        forall|n: int| 0 < n <= rs.len() && done.take(n).all(|p: bool| p) ==> #[trigger] vstd::std_specs::iter::usize_sum(sizes.take(n)) <= usize::MAX,
        done.all(|p: bool| p) ==> vstd::std_specs::iter::usize_sum(sizes) == parts_in(rs),
{
    assert forall|n: int| 0 < n <= rs.len() && done.take(n).all(|p: bool| p) implies #[trigger] vstd::std_specs::iter::usize_sum(sizes.take(n)) <= usize::MAX by {
        assert forall|i: int| 0 <= i < n implies #[trigger] sizes.take(n)[i] == rs.take(n)[i].size() by { assert(done.take(n)[i]); assert(done[i]); }
        sum_is_parts(sizes.take(n), rs.take(n));
    }
    if done.all(|p: bool| p) {
        assert forall|i: int| 0 <= i < rs.len() implies #[trigger] sizes[i] == rs[i].size() by { assert(done[i]); }
        sum_is_parts(sizes, rs);
    }
}

/// All 64 bits of a word that is 0, or of one that is `u64::MAX`.
pub proof fn whole_word(j: u64)
    requires j < 64 ensures 0u64 & (1u64 << j) == 0, u64::MAX & (1u64 << j) != 0
{ assert(0u64 & (1u64 << j) == 0 && 0xffff_ffff_ffff_ffffu64 & (1u64 << j) != 0) by (bit_vector) requires j < 64; }
pub proof fn count_all(f: spec_fn(int) -> bool, n: nat)
    requires count(f, n) == n ensures forall|i: int| 0 <= i < n ==> #[trigger] f(i)
    decreases n
{ if n > 0 { count_le(f, (n - 1) as nat); count_all(f, (n - 1) as nat); } }

/// How far `missing_ranges` has got: the ranges, and the run that `start` opened, are the missing
/// parts below `part`.
pub open spec fn scanned(rs: Seq<PartRange>, start: Option<u32>, bits: Seq<u64>, part: int) -> bool {
    let end = match start { Some(first) => first as int, None => part };
    &&& ascending(rs) && apart(rs) && unheld(rs, bits, end)
    &&& forall|i: int| 0 <= i < rs.len() ==> (#[trigger] rs[i]).last + 1 < end
    &&& start is Some ==> end < part && forall|p: int| end <= p < part ==> !#[trigger] bit(bits, p)
}
/// One step of it, over `step` parts that are all held or all missing.
pub proof fn scan(rs: Seq<PartRange>, start: Option<u32>, bits: Seq<u64>, part: int, held: bool, step: int, to: Seq<PartRange>, next: Option<u32>)
    requires scanned(rs, start, bits, part), 0 <= part, step >= 1, part + step <= u16::MAX,
        forall|p: int| part <= p < part + step ==> #[trigger] bit(bits, p) == held,
        to == (if held && start is Some { rs.push(PartRange { first: start->0 as u16, last: (part - 1) as u16 }) } else { rs }),
        next == (if held { None } else if start is None { Some(part as u32) } else { start }),
    ensures scanned(to, next, bits, part + step)
{
    if held && start is Some { names_push(rs, to.last()); }
}

/// How far `revision_wants` has got with `src`: the `Want`s and the ranges of the next one name the
/// parts of `src` below `hi`.
pub open spec fn split_up(ws: Seq<Want>, rs: Seq<PartRange>, src: Seq<PartRange>, hi: int, target: RevisionId) -> bool {
    &&& forall|i: int| 0 <= i < ws.len() ==> (#[trigger] ws[i]).valid() && ws[i].target == target && before(ws[i].ranges@, rs) && below(ws[i].ranges@, hi)
    &&& in_order(ws)
    &&& ascending(rs) && below(rs, hi) && rs.len() <= MAX_WANT_RANGES && parts_in(rs) <= MAX_WANT_PARTS
    &&& forall|p: int| #[trigger] names(src, p) && p < hi <==> asks(ws, p) || names(rs, p)
}
/// The next `Want` is done.
pub proof fn split_flush(ws: Seq<Want>, w: Want, src: Seq<PartRange>, hi: int)
    requires split_up(ws, w.ranges@, src, hi, w.target), w.ranges@.len() > 0
    ensures split_up(ws.push(w), Seq::<PartRange>::empty(), src, hi, w.target)
{
    asks_push(ws, w);
    let to = ws.push(w);
    assert forall|i: int, j: int| 0 <= i < j < to.len() implies before((#[trigger] to[i]).ranges@, (#[trigger] to[j]).ranges@) by {
        assert(to[i] == ws[i]);
        if j < ws.len() { assert(to[j] == ws[j]); }
    }
}
/// No part of `src` lies between the end of one range and the start of the next.
pub proof fn split_skip(ws: Seq<Want>, rs: Seq<PartRange>, src: Seq<PartRange>, hi: int, k: int, target: RevisionId)
    requires split_up(ws, rs, src, hi, target), ascending(src), 0 <= k < src.len(), hi == (if k == 0 { 0 } else { src[k - 1].last + 1 })
    ensures split_up(ws, rs, src, src[k].first as int, target)
{
    if k > 0 { assert(src[k - 1].last < src[k].first); }
    assert forall|p: int| #[trigger] names(src, p) && p < src[k].first <==> names(src, p) && p < hi by {
        if names(src, p) && hi <= p < src[k].first {
            let i = choose|i: int| 0 <= i < src.len() && (#[trigger] src[i]).has(p);
            if i > k { assert(src[k].last < src[i].first); } else if i < k - 1 { assert(src[i].last < src[k - 1].first); }
        }
    }
}
/// The ranges of the next `Want` get one more, a piece of `src[k]`.
pub proof fn split_push(ws: Seq<Want>, rs: Seq<PartRange>, src: Seq<PartRange>, r: PartRange, k: int, target: RevisionId)
    requires split_up(ws, rs, src, r.first as int, target), 0 <= k < src.len(), src[k].first <= r.first <= r.last <= src[k].last,
        rs.len() < MAX_WANT_RANGES, parts_in(rs) + r.size() <= MAX_WANT_PARTS,
    ensures split_up(ws, rs.push(r), src, r.last + 1, target)
{
    names_push(rs, r);
    let to = rs.push(r);
    assert forall|p: int| #[trigger] names(src, p) && p < r.last + 1 <==> asks(ws, p) || names(to, p) by {
        if r.has(p) { assert(src[k].has(p)); }
    }
    assert forall|i: int| 0 <= i < ws.len() implies before((#[trigger] ws[i]).ranges@, to) && below(ws[i].ranges@, r.last + 1) by {}
}

/// All of `src` is done, once what is left over is one more `Want`.
pub proof fn split_done(ws: Seq<Want>, ranges: Vec<PartRange>, src: Seq<PartRange>, hi: int, target: RevisionId)
    requires split_up(ws, ranges@, src, hi, target), below(src, hi)
    ensures
        ranges@.len() == 0 ==> forall|p: int| #[trigger] asks(ws, p) <==> names(src, p),
        ranges@.len() > 0 ==> forall|p: int| #[trigger] asks(ws.push(Want { target, ranges }), p) <==> names(src, p),
        ranges@.len() > 0 ==> split_up(ws.push(Want { target, ranges }), Seq::<PartRange>::empty(), src, hi, target),
{
    let w = Want { target, ranges };
    asks_push(ws, w);
    if ranges@.len() > 0 { split_flush(ws, w, src, hi); }
    let to = if ranges@.len() == 0 { ws } else { ws.push(w) };
    assert forall|p: int| #[trigger] asks(to, p) <==> names(src, p) by { assert(names(src, p) && p < hi <==> asks(ws, p) || names(ranges@, p)); }
}

/// A bitmap that counts all its parts holds them all.
pub proof fn full_holds(bits: Seq<u64>, n: nat)
    requires count(bits_of(bits), n) == n ensures forall|p: int| 0 <= p < n ==> #[trigger] bit(bits, p)
{
    count_all(bits_of(bits), n);
    assert forall|p: int| 0 <= p < n implies #[trigger] bit(bits, p) by { assert(bits_of(bits)(p)); }
}
/// The first window of a revision whose count is not known.
pub proof fn window()
    ensures ({
        let rs = seq![PartRange { first: 0, last: (MAX_WANT_PARTS - 1) as u16 }];
        ascending(rs) && forall|p: int| #[trigger] names(rs, p) <==> 0 <= p < MAX_WANT_PARTS
    })
{
    let r = PartRange { first: 0, last: (MAX_WANT_PARTS - 1) as u16 };
    names_push(Seq::empty(), r);
    assert(Seq::empty().push(r) =~= seq![r]);
}
/// Part `p` of revision `r` is in the list of missing parts, or one of the `Want`s asks for it.
pub open spec fn told(ms: Seq<MissingRevision>, r: u32, p: int) -> bool {
    exists|i: int| 0 <= i < ms.len() && (#[trigger] ms[i]).revision == r && names(ms[i].ranges@, p)
}
pub open spec fn sought(ws: Seq<Want>, r: u32, p: int) -> bool {
    exists|i: int| 0 <= i < ws.len() && (#[trigger] ws[i]).target.revision == r && names(ws[i].ranges@, p)
}
/// By revision, and by part within one: no part is asked for twice.
pub open spec fn all_in_order(ws: Seq<Want>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ws.len() ==> (#[trigger] ws[i]).target.revision < (#[trigger] ws[j]).target.revision
        || ws[i].target.revision == ws[j].target.revision && before(ws[i].ranges@, ws[j].ranges@)
}
pub proof fn told_push(ms: Seq<MissingRevision>, m: MissingRevision)
    ensures forall|r: u32, p: int| #[trigger] told(ms.push(m), r, p) <==> told(ms, r, p) || m.revision == r && names(m.ranges@, p)
{
    let to = ms.push(m);
    assert forall|r: u32, p: int| #[trigger] told(to, r, p) <==> told(ms, r, p) || m.revision == r && names(m.ranges@, p) by {
        if told(ms, r, p) { let i = choose|i: int| 0 <= i < ms.len() && (#[trigger] ms[i]).revision == r && names(ms[i].ranges@, p); assert(to[i] == ms[i]); }
        if m.revision == r && names(m.ranges@, p) { assert(to[ms.len() as int] == m); }
        if told(to, r, p) { let i = choose|i: int| 0 <= i < to.len() && (#[trigger] to[i]).revision == r && names(to[i].ranges@, p); if i < ms.len() { assert(to[i] == ms[i]); } }
    }
}
/// The `Want`s for one more revision.
pub proof fn sought_more(ws: Seq<Want>, more: Seq<Want>, ms: Seq<MissingRevision>, k: int)
    requires 0 <= k < ms.len(), forall|p: int| #[trigger] asks(more, p) <==> names(ms[k].ranges@, p), in_order(more), all_in_order(ws),
        forall|i: int| 0 <= i < more.len() ==> (#[trigger] more[i]).target.revision == ms[k].revision,
        forall|i: int| 0 <= i < ws.len() ==> (#[trigger] ws[i]).target.revision < ms[k].revision,
        forall|r: u32, p: int| #[trigger] sought(ws, r, p) <==> told(ms.take(k), r, p),
    ensures all_in_order(ws + more), forall|r: u32, p: int| #[trigger] sought(ws + more, r, p) <==> told(ms.take(k + 1), r, p)
{
    let (to, m) = (ws + more, ms[k]);
    assert(ms.take(k + 1) =~= ms.take(k).push(m));
    told_push(ms.take(k), m);
    assert forall|r: u32, p: int| #[trigger] sought(to, r, p) <==> sought(ws, r, p) || m.revision == r && names(m.ranges@, p) by {
        if sought(ws, r, p) { let i = choose|i: int| 0 <= i < ws.len() && (#[trigger] ws[i]).target.revision == r && names(ws[i].ranges@, p); assert(to[i] == ws[i]); }
        if m.revision == r && names(m.ranges@, p) {
            assert(asks(more, p));
            let i = choose|i: int| 0 <= i < more.len() && names((#[trigger] more[i]).ranges@, p);
            assert(to[ws.len() + i] == more[i]);
        }
        if sought(to, r, p) {
            let i = choose|i: int| 0 <= i < to.len() && (#[trigger] to[i]).target.revision == r && names(to[i].ranges@, p);
            if i < ws.len() { assert(to[i] == ws[i]); } else { assert(to[i] == more[i - ws.len()]); assert(asks(more, p)); }
        }
    }
    assert forall|i: int, j: int| 0 <= i < j < to.len() implies (#[trigger] to[i]).target.revision < (#[trigger] to[j]).target.revision
        || to[i].target.revision == to[j].target.revision && before(to[i].ranges@, to[j].ranges@) by {
        if j < ws.len() { assert(to[i] == ws[i] && to[j] == ws[j]); }
        else if i < ws.len() { assert(to[i] == ws[i] && to[j] == more[j - ws.len()]); }
        else { assert(to[i] == more[i - ws.len()] && to[j] == more[j - ws.len()]); }
    }
}

impl RevisionId {
    /// `origin ‖ scope ‖ era ‖ revision`, little-endian.
    pub open spec fn wire(self) -> Seq<u8> {
        spec_u64_to_le_bytes(self.origin) + spec_u16_to_le_bytes(self.scope) + spec_u64_to_le_bytes(self.era) + spec_u32_to_le_bytes(self.revision)
    }
}
/// `first ‖ last` of each range, little-endian.
pub open spec fn ranges_wire(rs: Seq<PartRange>) -> Seq<u8> decreases rs.len() {
    if rs.len() == 0 { Seq::empty() }
    else { ranges_wire(rs.drop_last()) + spec_u16_to_le_bytes(rs.last().first) + spec_u16_to_le_bytes(rs.last().last) }
}
impl RepairMessage {
    /// A `Want` within its bounds, or any `NotHeld`.
    pub open spec fn valid(self) -> bool { self matches RepairMessage::Want(w) ==> w.valid() }
    /// The layout at the top of `cap_part/repair.rs`.
    pub open spec fn wire(self) -> Seq<u8> {
        match self {
            RepairMessage::Want(w) => seq![0x01u8] + w.target.wire() + seq![w.ranges@.len() as u8] + ranges_wire(w.ranges@),
            RepairMessage::NotHeld(n) => seq![0x02u8] + n.target.wire() + spec_u64_to_le_bytes(n.held_era) + spec_u32_to_le_bytes(n.held_revision),
        }
    }
    /// The same message. (`==` on a `Vec` says more in Verus than that it holds the same.)
    pub open spec fn same(self, o: Self) -> bool {
        match (self, o) {
            (RepairMessage::Want(a), RepairMessage::Want(b)) => a.target == b.target && a.ranges@ == b.ranges@,
            (RepairMessage::NotHeld(a), RepairMessage::NotHeld(b)) => a == b,
            _ => false,
        }
    }
}
proof fn le16(x: u16) ensures spec_u16_to_le_bytes(x).len() == 2, spec_u16_from_le_bytes(spec_u16_to_le_bytes(x)) == x
{ lemma_auto_spec_u16_to_from_le_bytes(); assert(spec_u16_to_le_bytes(x).len() == 2); }
proof fn le32(x: u32) ensures spec_u32_to_le_bytes(x).len() == 4, spec_u32_from_le_bytes(spec_u32_to_le_bytes(x)) == x
{ lemma_auto_spec_u32_to_from_le_bytes(); assert(spec_u32_to_le_bytes(x).len() == 4); }
proof fn le64(x: u64) ensures spec_u64_to_le_bytes(x).len() == 8, spec_u64_from_le_bytes(spec_u64_to_le_bytes(x)) == x
{ lemma_auto_spec_u64_to_from_le_bytes(); assert(spec_u64_to_le_bytes(x).len() == 8); }
pub proof fn le_facts()
    ensures
        forall|x: u16| (#[trigger] spec_u16_to_le_bytes(x)).len() == 2 && spec_u16_from_le_bytes(spec_u16_to_le_bytes(x)) == x,
        forall|x: u32| (#[trigger] spec_u32_to_le_bytes(x)).len() == 4 && spec_u32_from_le_bytes(spec_u32_to_le_bytes(x)) == x,
        forall|x: u64| (#[trigger] spec_u64_to_le_bytes(x)).len() == 8 && spec_u64_from_le_bytes(spec_u64_to_le_bytes(x)) == x,
        forall|s: Seq<u8>| s.len() == 2 ==> spec_u16_to_le_bytes(#[trigger] spec_u16_from_le_bytes(s)) == s,
        forall|s: Seq<u8>| s.len() == 4 ==> spec_u32_to_le_bytes(#[trigger] spec_u32_from_le_bytes(s)) == s,
        forall|s: Seq<u8>| s.len() == 8 ==> spec_u64_to_le_bytes(#[trigger] spec_u64_from_le_bytes(s)) == s,
{
    assert forall|x: u16| (#[trigger] spec_u16_to_le_bytes(x)).len() == 2 && spec_u16_from_le_bytes(spec_u16_to_le_bytes(x)) == x by { le16(x); }
    assert forall|x: u32| (#[trigger] spec_u32_to_le_bytes(x)).len() == 4 && spec_u32_from_le_bytes(spec_u32_to_le_bytes(x)) == x by { le32(x); }
    assert forall|x: u64| (#[trigger] spec_u64_to_le_bytes(x)).len() == 8 && spec_u64_from_le_bytes(spec_u64_to_le_bytes(x)) == x by { le64(x); }
    assert forall|s: Seq<u8>| s.len() == 2 implies spec_u16_to_le_bytes(#[trigger] spec_u16_from_le_bytes(s)) == s by { lemma_auto_spec_u16_to_from_le_bytes(); }
    assert forall|s: Seq<u8>| s.len() == 4 implies spec_u32_to_le_bytes(#[trigger] spec_u32_from_le_bytes(s)) == s by { lemma_auto_spec_u32_to_from_le_bytes(); }
    assert forall|s: Seq<u8>| s.len() == 8 implies spec_u64_to_le_bytes(#[trigger] spec_u64_from_le_bytes(s)) == s by { lemma_auto_spec_u64_to_from_le_bytes(); }
}

/// The same bytes begin with the same target.
pub proof fn target_once(a: RevisionId, x: Seq<u8>, b: RevisionId, y: Seq<u8>)
    requires a.wire() + x == b.wire() + y ensures a == b, x == y
{
    le_facts();
    let (s, t) = (a.wire() + x, b.wire() + y);
    assert(s.subrange(0, 8) =~= spec_u64_to_le_bytes(a.origin)); assert(t.subrange(0, 8) =~= spec_u64_to_le_bytes(b.origin));
    assert(s.subrange(8, 10) =~= spec_u16_to_le_bytes(a.scope)); assert(t.subrange(8, 10) =~= spec_u16_to_le_bytes(b.scope));
    assert(s.subrange(10, 18) =~= spec_u64_to_le_bytes(a.era)); assert(t.subrange(10, 18) =~= spec_u64_to_le_bytes(b.era));
    assert(s.subrange(18, 22) =~= spec_u32_to_le_bytes(a.revision)); assert(t.subrange(18, 22) =~= spec_u32_to_le_bytes(b.revision));
    assert(s.skip(22) =~= x); assert(t.skip(22) =~= y);
}
pub proof fn ranges_len(rs: Seq<PartRange>) ensures ranges_wire(rs).len() == 4 * rs.len() decreases rs.len()
{ le_facts(); if rs.len() > 0 { ranges_len(rs.drop_last()); } }
/// The same bytes are the same ranges.
pub proof fn ranges_once(a: Seq<PartRange>, b: Seq<PartRange>)
    requires ranges_wire(a) == ranges_wire(b) ensures a == b
    decreases a.len()
{
    ranges_len(a); ranges_len(b); le_facts();
    if a.len() > 0 {
        let (s, t) = (ranges_wire(a), ranges_wire(b));
        let n = 4 * (a.len() - 1);
        ranges_len(a.drop_last()); ranges_len(b.drop_last());
        assert(s.take(n) =~= ranges_wire(a.drop_last())); assert(t.take(n) =~= ranges_wire(b.drop_last()));
        assert(s.subrange(n, n + 2) =~= spec_u16_to_le_bytes(a.last().first)); assert(t.subrange(n, n + 2) =~= spec_u16_to_le_bytes(b.last().first));
        assert(s.subrange(n + 2, n + 4) =~= spec_u16_to_le_bytes(a.last().last)); assert(t.subrange(n + 2, n + 4) =~= spec_u16_to_le_bytes(b.last().last));
        ranges_once(a.drop_last(), b.drop_last());
        assert(a =~= a.drop_last().push(a.last())); assert(b =~= b.drop_last().push(b.last()));
    }
}
/// Ranges read four bytes at a time are written as those bytes.
pub proof fn ranges_read(rs: Seq<PartRange>, s: Seq<u8>)
    requires s.len() == 4 * rs.len(), forall|i: int| 0 <= i < rs.len() ==>
        (#[trigger] rs[i]).first == spec_u16_from_le_bytes(s.subrange(4 * i, 4 * i + 2)) && rs[i].last == spec_u16_from_le_bytes(s.subrange(4 * i + 2, 4 * i + 4))
    ensures ranges_wire(rs) == s
    decreases rs.len()
{
    if rs.len() > 0 {
        le_facts();
        let (to, n) = (rs.drop_last(), 4 * (rs.len() - 1));
        assert forall|i: int| 0 <= i < to.len() implies (#[trigger] to[i]).first == spec_u16_from_le_bytes(s.take(n).subrange(4 * i, 4 * i + 2))
            && to[i].last == spec_u16_from_le_bytes(s.take(n).subrange(4 * i + 2, 4 * i + 4)) by {
            assert(to[i] == rs[i]);
            assert(s.take(n).subrange(4 * i, 4 * i + 2) =~= s.subrange(4 * i, 4 * i + 2));
            assert(s.take(n).subrange(4 * i + 2, 4 * i + 4) =~= s.subrange(4 * i + 2, 4 * i + 4));
        }
        ranges_read(to, s.take(n));
        assert(rs.last() == rs[rs.len() - 1]);
        assert(ranges_wire(rs) =~= s);
    } else { assert(s =~= Seq::empty()); }
}
/// The parts of a message's bytes, as `decode` reads them.
pub open spec fn laid_out(m: RepairMessage, b: Seq<u8>) -> bool {
    &&& m matches RepairMessage::Want(w) ==> b.len() == 24 + 4 * w.ranges@.len() && b[0] == 1 && b[23] == w.ranges@.len()
            && b.skip(1) == w.target.wire() + b.skip(23) && b.skip(24) == ranges_wire(w.ranges@)
    &&& m is NotHeld ==> b.len() == 35 && b[0] == 2
}
pub proof fn wire_facts(m: RepairMessage)
    requires m.valid()
    ensures laid_out(m, m.wire())
{
    le_facts();
    match m {
        RepairMessage::Want(w) => {
            let b = m.wire();
            ranges_len(w.ranges@);
            assert(b.skip(1) =~= w.target.wire() + b.skip(23)); assert(b.skip(24) =~= ranges_wire(w.ranges@));
        }
        RepairMessage::NotHeld(n) => {}
    }
}
/// The same bytes are the same message.
pub proof fn message_once(a: RepairMessage, b: RepairMessage)
    requires a.valid(), b.valid(), a.wire() == b.wire() ensures a.same(b)
{
    wire_facts(a); wire_facts(b); le_facts();
    match (a, b) {
        (RepairMessage::Want(x), RepairMessage::Want(y)) => { target_once(x.target, a.wire().skip(23), y.target, b.wire().skip(23)); ranges_once(x.ranges@, y.ranges@); }
        (RepairMessage::NotHeld(x), RepairMessage::NotHeld(y)) => {
            let (s, t) = (a.wire(), b.wire());
            assert(s.skip(1) =~= x.target.wire() + s.skip(23)); assert(t.skip(1) =~= y.target.wire() + t.skip(23));
            target_once(x.target, s.skip(23), y.target, t.skip(23));
            assert(s.subrange(23, 31) =~= spec_u64_to_le_bytes(x.held_era)); assert(t.subrange(23, 31) =~= spec_u64_to_le_bytes(y.held_era));
            assert(s.subrange(31, 35) =~= spec_u32_to_le_bytes(x.held_revision)); assert(t.subrange(31, 35) =~= spec_u32_to_le_bytes(y.held_revision));
        }
        _ => {}
    }
}

/// What `RevisionId::read` reads is written as the bytes it was read from.
pub proof fn target_read(t: Seq<u8>, rest: Seq<u8>, bytes: Seq<u8>)
    requires t.len() == 22, t == bytes.take(22), rest == bytes.skip(22), bytes.len() >= 22
    ensures ({
        let target = RevisionId {
            origin: spec_u64_from_le_bytes(t.subrange(0, 8)), scope: spec_u16_from_le_bytes(seq![t[8], t[9]]),
            era: spec_u64_from_le_bytes(t.subrange(10, 18)), revision: spec_u32_from_le_bytes(seq![t[18], t[19], t[20], t[21]]),
        };
        bytes == target.wire() + rest
    })
{
    le_facts();
    assert(bytes =~= t.subrange(0, 8) + seq![t[8], t[9]] + t.subrange(10, 18) + seq![t[18], t[19], t[20], t[21]] + rest);
}
/// What is left after the target begins at byte 23.
pub proof fn after_target(target: RevisionId, rest: Seq<u8>, b: Seq<u8>)
    requires b.len() > 0, b.skip(1) == target.wire() + rest
    ensures b.len() == 23 + rest.len(), b.skip(23) == rest, rest.len() > 0 ==> b[23] == rest[0] && b.skip(24) == rest.skip(1)
{
    le_facts();
    let s = target.wire() + rest;
    assert(b.skip(1).len() == s.len());
    assert forall|i: int| 0 <= i < rest.len() implies #[trigger] b[23 + i] == rest[i] by { assert(b.skip(1)[22 + i] == s[22 + i]); }
    assert forall|i: int| 0 <= i < rest.len() implies #[trigger] b.skip(23)[i] == rest[i] by { assert(b[23 + i] == rest[i]); }
    assert(b.skip(23) =~= rest);
    if rest.len() > 0 { assert(b[23] == b.skip(23)[0]); assert(b.skip(24) =~= rest.skip(1)); }
}
/// `decode` has read a `Want` out of `b`: its bytes are `b`, and no other valid message has them.
pub proof fn want_read(target: RevisionId, rs: Seq<PartRange>, b: Seq<u8>)
    requires b.len() == 24 + 4 * rs.len(), b[0] == 1, b[23] == rs.len(), b.skip(1) == target.wire() + b.skip(23),
        forall|i: int| 0 <= i < rs.len() ==> (#[trigger] rs[i]).first == spec_u16_from_le_bytes(seq![b[24 + 4 * i], b[25 + 4 * i]])
            && rs[i].last == spec_u16_from_le_bytes(seq![b[26 + 4 * i], b[27 + 4 * i]]),
    ensures b == seq![0x01u8] + target.wire() + seq![rs.len() as u8] + ranges_wire(rs),
        forall|m: RepairMessage| m.valid() && #[trigger] m.wire() == b ==> (m matches RepairMessage::Want(w) && w.target == target && w.ranges@ == rs),
{
    let s = b.skip(24);
    le_facts();
    assert forall|i: int| 0 <= i < rs.len() implies (#[trigger] rs[i]).first == spec_u16_from_le_bytes(s.subrange(4 * i, 4 * i + 2))
        && rs[i].last == spec_u16_from_le_bytes(s.subrange(4 * i + 2, 4 * i + 4)) by {
        assert(s.subrange(4 * i, 4 * i + 2) =~= seq![b[24 + 4 * i], b[25 + 4 * i]]);
        assert(s.subrange(4 * i + 2, 4 * i + 4) =~= seq![b[26 + 4 * i], b[27 + 4 * i]]);
    }
    ranges_read(rs, s);
    assert(target.wire() =~= b.skip(1).take(22));
    assert(b =~= seq![0x01u8] + target.wire() + seq![rs.len() as u8] + ranges_wire(rs)) by {
        assert forall|i: int| 1 <= i < 23 implies #[trigger] b[i] == target.wire()[i - 1] by { assert(b.skip(1)[i - 1] == b[i]); }
        assert forall|i: int| 24 <= i < b.len() implies #[trigger] b[i] == s[i - 24] by {}
    }
    assert forall|m: RepairMessage| m.valid() && #[trigger] m.wire() == b implies (m matches RepairMessage::Want(w) && w.target == target && w.ranges@ == rs) by {
        wire_facts(m);
        if let RepairMessage::Want(w) = m { target_once(w.target, b.skip(23), target, b.skip(23)); ranges_once(w.ranges@, rs); }
    }
}
/// `decode` has read a `NotHeld` out of `b`: its bytes are `b`.
pub proof fn not_held_read(target: RevisionId, held: Seq<u8>, b: Seq<u8>)
    requires b.len() == 35, b[0] == 2, held == b.skip(23), b.skip(1) == target.wire() + held
    ensures b == RepairMessage::NotHeld(NotHeld {
        target, held_era: spec_u64_from_le_bytes(held.subrange(0, 8)), held_revision: spec_u32_from_le_bytes(seq![held[8], held[9], held[10], held[11]]),
    }).wire()
{
    le_facts();
    assert(b =~= seq![0x02u8] + b.skip(1));
    assert(held =~= held.subrange(0, 8) + seq![held[8], held[9], held[10], held[11]]);
    assert(b =~= seq![0x02u8] + target.wire() + held.subrange(0, 8) + seq![held[8], held[9], held[10], held[11]]);
}

/// THEOREM. Decoding what `RepairMessage::encode` wrote gives the message back, with the same target
/// and the same ranges or held revision. `encode` refuses exactly the `Want`s outside the bounds.
pub fn encode_then_decode(m: &RepairMessage) -> (r: Result<RepairMessage, RepairError>)
    ensures r is Ok <==> m.valid(), r matches Ok(d) ==> d.same(*m)
{
    match m.encode() {
        Ok(bytes) => {
            let r = RepairMessage::decode(&bytes);
            proof { if r is Ok { message_once(r->Ok_0, *m); } }
            r
        }
        Err(e) => Err(e),
    }
}
}
