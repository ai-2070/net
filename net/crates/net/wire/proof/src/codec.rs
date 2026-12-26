//! What the bytes of a part are, and that decoding is the inverse of encoding. A child of the
//! module of `header.rs`, so that it can call the private halves of the codec; nothing in Net
//! calls it.
//!
//! The layout is stated once, as the bytes of a value: `Rec::bytes`, `framing_bytes`,
//! `header_bytes`, `Carried::bytes`. The contracts of the encoders and of the decoders are both
//! about those, so neither is checked against the other's mistakes.
use super::*;
use crate::cap_part::*;
use vstd::bytes::*;
use vstd::string::*;
use vstd::utf8::*;
verus! {
broadcast use {vstd::array::axiom_array_ext_equal, vstd::seq::group_seq_axioms};

/// `b` begins with `p`.
pub open spec fn starts(b: Seq<u8>, p: Seq<u8>) -> bool { p.len() <= b.len() && b.take(p.len() as int) == p }

/// No slice of bytes is larger than Rust lets an allocation be. On a 32-bit target nothing else
/// shows that the length of a record fits a `usize`. Not a `proof fn`: it holds for values that
/// exist when the program runs, and not for every value that a specification can name.
pub fn slice_fits(s: &[u8]) ensures s@.len() <= isize::MAX {
    vstd::layout::layout_for_val_is_valid(s);
    proof { broadcast use {vstd::layout::layout_of_slices, vstd::layout::layout_of_primitives}; }
}
/// The same for a string.
pub fn str_fits(s: &str) ensures encode_utf8(s@).len() <= isize::MAX {
    vstd::layout::layout_for_val_is_valid(s);
    proof { broadcast use {vstd::layout::layout_of_str, vstd::layout::layout_of_primitives}; }
}

/// An entry record, by value.
pub struct Rec { pub kind: u8, pub id: Seq<char>, pub body: Option<Seq<u8>> }
impl Rec {
    /// Can be encoded: the id and the body fit their length fields, and a body is not empty.
    pub open spec fn ok(self) -> bool {
        &&& encode_utf8(self.id).len() <= 255
        &&& self.body matches Some(b) ==> 0 < b.len() <= u32::MAX
    }
    pub open spec fn body_bytes(self) -> Seq<u8> { match self.body { Some(b) => b, None => Seq::empty() } }
    /// kind, flags (1 for a tombstone), id length, id, body length, body.
    pub open spec fn bytes(self) -> Seq<u8> {
        seq![self.kind, if self.body is None { 1u8 } else { 0u8 }, encode_utf8(self.id).len() as u8]
            + encode_utf8(self.id) + spec_u32_to_le_bytes(self.body_bytes().len() as u32) + self.body_bytes()
    }
}
impl<'a> EntryRecord<'a> {
    pub open spec fn rec(self) -> Rec {
        Rec { kind: self.kind.0, id: self.id@, body: match self.body { Some(b) => Some(b@), None => None } }
    }
}
pub open spec fn recs(s: Seq<EntryRecord<'_>>) -> Seq<Rec> { Seq::new(s.len(), |i: int| s[i].rec()) }
pub open spec fn all_ok(s: Seq<Rec>) -> bool { forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i]).ok() }
/// The records back to back.
pub open spec fn recs_bytes(s: Seq<Rec>) -> Seq<u8> decreases s.len() {
    if s.len() == 0 { Seq::empty() } else { recs_bytes(s.drop_last()) + s.last().bytes() }
}

/// Where the fields of a record are in bytes that begin with it.
pub proof fn rec_fields(r: Rec, b: Seq<u8>)
    requires r.ok(), starts(b, r.bytes())
    ensures ({
        let n = encode_utf8(r.id).len() as int;
        let m = r.body_bytes().len() as int;
        &&& r.bytes().len() == 7 + n + m <= b.len()
        &&& b[0] == r.kind && b[1] == (if r.body is None { 1u8 } else { 0u8 }) && b[2] == n
        &&& b.subrange(3, 3 + n) == encode_utf8(r.id) && valid_utf8(encode_utf8(r.id))
        &&& spec_u32_from_le_bytes(b.subrange(3 + n, 7 + n)) == m
        &&& b.subrange(7 + n, 7 + n + m) == r.body_bytes()
    })
{
    lemma_auto_spec_u32_to_from_le_bytes();
    encode_utf8_valid_utf8(r.id);
    let (w, n, m) = (r.bytes(), encode_utf8(r.id).len() as int, r.body_bytes().len() as int);
    let len = spec_u32_to_le_bytes(m as u32);
    assert(w.len() == 7 + n + m);
    assert forall|i: int| 0 <= i < w.len() implies b[i] == w[i] by { assert(b.take(w.len() as int)[i] == b[i]); }
    assert(b.subrange(3, 3 + n) =~= encode_utf8(r.id));
    assert(b.subrange(3 + n, 7 + n) =~= len);
    assert(b.subrange(7 + n, 7 + n + m) =~= r.body_bytes());
}
/// Bytes with the fields of a record in those places begin with it.
pub proof fn rec_from_fields(r: Rec, b: Seq<u8>, m: int)
    requires ({
        let n = encode_utf8(r.id).len() as int;
        &&& 0 <= m && 7 + n + m <= b.len() && n <= 255
        &&& b[0] == r.kind && b[1] == (if r.body is None { 1u8 } else { 0u8 }) && b[2] == n
        &&& b.subrange(3, 3 + n) == encode_utf8(r.id)
        &&& spec_u32_from_le_bytes(b.subrange(3 + n, 7 + n)) == m
        &&& b.subrange(7 + n, 7 + n + m) == r.body_bytes()
        &&& r.body is Some ==> m > 0
    })
    ensures r.ok(), starts(b, r.bytes()), r.bytes().len() == 7 + encode_utf8(r.id).len() + m
{
    lemma_auto_spec_u32_to_from_le_bytes();
    let n = encode_utf8(r.id).len() as int;
    assert(r.body_bytes().len() == m);
    let len = b.subrange(3 + n, 7 + n);
    assert(spec_u32_to_le_bytes(m as u32) == len);
    assert(b.take(7 + n + m) =~= r.bytes());
}
pub proof fn tombstone_bit(f: u8) ensures (f & !1u8 != 0) <==> f > 1, (f & 1u8 != 0) <==> f % 2 == 1
{ assert((f & !1u8 != 0) <==> f > 1) by (bit_vector); assert((f & 1u8 != 0) <==> f % 2 == 1) by (bit_vector); }
/// No bytes begin with two different records.
pub proof fn rec_unique(x: Rec, y: Rec, b: Seq<u8>)
    requires x.ok(), y.ok(), starts(b, x.bytes()), starts(b, y.bytes())
    ensures x == y
{
    rec_fields(x, b); rec_fields(y, b);
    encode_utf8_decode_utf8(x.id); encode_utf8_decode_utf8(y.id);
}
pub proof fn recs_push(s: Seq<Rec>, r: Rec)
    ensures recs_bytes(s.push(r)) == recs_bytes(s) + r.bytes()
{ assert(s.push(r).drop_last() =~= s); }
/// The same bytes from the front: the first record, then the others.
pub proof fn recs_front(s: Seq<Rec>)
    requires s.len() > 0
    ensures recs_bytes(s) == s[0].bytes() + recs_bytes(s.skip(1))
    decreases s.len()
{
    if s.len() == 1 {
        assert(recs_bytes(s.drop_last()) == Seq::<u8>::empty()); assert(recs_bytes(s.skip(1)) == Seq::<u8>::empty());
        assert(recs_bytes(s) =~= s[0].bytes() + recs_bytes(s.skip(1)));
    }
    else {
        recs_front(s.drop_last());
        assert(s.skip(1).drop_last() =~= s.drop_last().skip(1));
        assert(recs_bytes(s) =~= s[0].bytes() + recs_bytes(s.skip(1)));
    }
}
/// If the records `a` and then `tail` are the bytes of `s`, `s` is `a` and then the records of `tail`.
pub proof fn recs_split(a: Seq<Rec>, tail: Seq<u8>, s: Seq<Rec>)
    requires all_ok(a), all_ok(s), recs_bytes(a) + tail == recs_bytes(s)
    ensures a.len() <= s.len(), s.take(a.len() as int) == a, tail == recs_bytes(s.skip(a.len() as int))
    decreases a.len()
{
    if a.len() == 0 {
        assert(s.skip(0) =~= s); assert(s.take(0) =~= a); assert(recs_bytes(a) + tail =~= tail);
    } else {
        let b = recs_bytes(s);
        recs_front(a);
        assert(a[0].ok()); rec_len(a[0]);
        assert(b.take(a[0].bytes().len() as int) =~= a[0].bytes());
        assert(b.len() > 0);
        assert(s.len() > 0);
        recs_front(s);
        assert(s[0].ok());
        assert(b.take(s[0].bytes().len() as int) =~= s[0].bytes());
        rec_unique(a[0], s[0], b);
        let k = a[0].bytes().len() as int;
        assert(b.skip(k) =~= recs_bytes(a.skip(1)) + tail);
        assert(b.skip(k) =~= recs_bytes(s.skip(1)));
        assert forall|i: int| 0 <= i < a.skip(1).len() implies (#[trigger] a.skip(1)[i]).ok() by { assert(a[i + 1].ok()); }
        assert forall|i: int| 0 <= i < s.skip(1).len() implies (#[trigger] s.skip(1)[i]).ok() by { assert(s[i + 1].ok()); }
        recs_split(a.skip(1), tail, s.skip(1));
        assert(s.skip(1).skip(a.len() - 1) =~= s.skip(a.len() as int));
        assert forall|i: int| 0 <= i < a.len() implies s[i] == a[i] by {
            if i > 0 { assert(s.skip(1).take(a.len() - 1)[i - 1] == a.skip(1)[i - 1]); }
        }
        assert(s.take(a.len() as int) =~= a);
    }
}
pub proof fn rec_len(r: Rec) requires r.ok() ensures r.bytes().len() == 7 + encode_utf8(r.id).len() + r.body_bytes().len()
{ assert(r.bytes().take(r.bytes().len() as int) =~= r.bytes()); rec_fields(r, r.bytes()); }
/// What is left of `tail` begins with a record, if all of it is records and it is not empty.
pub proof fn recs_next(a: Seq<Rec>, tail: Seq<u8>, s: Seq<Rec>)
    requires all_ok(a), all_ok(s), recs_bytes(a) + tail == recs_bytes(s), tail.len() > 0
    ensures s.len() > a.len(), s[a.len() as int].ok(), starts(tail, s[a.len() as int].bytes())
{
    recs_split(a, tail, s);
    let rest = s.skip(a.len() as int);
    recs_front(rest);
    assert(rest[0] == s[a.len() as int]);
    assert(tail.take(rest[0].bytes().len() as int) =~= rest[0].bytes());
}

/// The bytes of a slice's framing.
pub open spec fn framing_bytes(f: SliceFraming) -> Seq<u8> {
    f.entry_key.0@ + spec_u16_to_le_bytes(f.slice_index) + spec_u16_to_le_bytes(f.slice_count) + spec_u32_to_le_bytes(f.entry_len)
}
impl SliceFraming {
    /// The index is in range, the record does not fit one part, and the count is the least that carries it.
    pub open spec fn canonical(self) -> bool {
        &&& self.slice_index < self.slice_count
        &&& self.entry_len > MAX_PART_PAYLOAD
        &&& self.slice_count == (self.entry_len + MAX_SLICE_DATA - 1) / MAX_SLICE_DATA as int
    }
    /// The bytes this slice carries: what is left of the record, and at most `MAX_SLICE_DATA`.
    pub open spec fn carries(self) -> int {
        let left = self.entry_len - self.slice_index * MAX_SLICE_DATA;
        if left < 0 { 0 } else if left < MAX_SLICE_DATA { left } else { MAX_SLICE_DATA as int }
    }
}
pub proof fn framing_fields(f: SliceFraming, b: Seq<u8>)
    requires starts(b, framing_bytes(f))
    ensures framing_bytes(f).len() == 16, b.subrange(0, 8) == f.entry_key.0@,
        spec_u16_from_le_bytes(b.subrange(8, 10)) == f.slice_index,
        spec_u16_from_le_bytes(b.subrange(10, 12)) == f.slice_count,
        spec_u32_from_le_bytes(b.subrange(12, 16)) == f.entry_len,
{
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes();
    let w = framing_bytes(f);
    assert(w.len() == 16);
    assert forall|i: int| 0 <= i < 16 implies b[i] == w[i] by { assert(b.take(16)[i] == b[i]); }
    assert(b.subrange(0, 8) =~= f.entry_key.0@);
    assert(b.subrange(8, 10) =~= spec_u16_to_le_bytes(f.slice_index));
    assert(b.subrange(10, 12) =~= spec_u16_to_le_bytes(f.slice_count));
    assert(b.subrange(12, 16) =~= spec_u32_to_le_bytes(f.entry_len));
}
pub proof fn framing_unique(x: SliceFraming, y: SliceFraming, b: Seq<u8>)
    requires starts(b, framing_bytes(x)), starts(b, framing_bytes(y))
    ensures x == y
{ framing_fields(x, b); framing_fields(y, b); crate::models::entry_key_eq(&x.entry_key, &y.entry_key); }

/// The bytes of a header, with the flags it is written with.
pub open spec fn header_bytes(h: PartHeader, flags: u8) -> Seq<u8> {
    seq![h.hop_count, PART_FORMAT_V1, flags] + h.entity_id@ + spec_u16_to_le_bytes(h.scope) + spec_u64_to_le_bytes(h.era)
        + spec_u32_to_le_bytes(h.revision) + spec_u16_to_le_bytes(h.part_number) + spec_u16_to_le_bytes(h.part_count)
        + spec_u32_to_le_bytes(h.expiry)
}
pub proof fn header_fields(h: PartHeader, flags: u8, b: Seq<u8>)
    requires starts(b, header_bytes(h, flags))
    ensures header_bytes(h, flags).len() == 57, b[0] == h.hop_count, b[1] == PART_FORMAT_V1, b[2] == flags,
        b.subrange(3, 35) == h.entity_id@,
        spec_u16_from_le_bytes(b.subrange(35, 37)) == h.scope,
        spec_u64_from_le_bytes(b.subrange(37, 45)) == h.era,
        spec_u32_from_le_bytes(b.subrange(45, 49)) == h.revision,
        spec_u16_from_le_bytes(b.subrange(49, 51)) == h.part_number,
        spec_u16_from_le_bytes(b.subrange(51, 53)) == h.part_count,
        spec_u32_from_le_bytes(b.subrange(53, 57)) == h.expiry,
{
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
    let w = header_bytes(h, flags);
    assert(w.len() == 57);
    assert forall|i: int| 0 <= i < 57 implies b[i] == w[i] by { assert(b.take(57)[i] == b[i]); }
    assert(b.subrange(3, 35) =~= h.entity_id@);
    assert(b.subrange(35, 37) =~= spec_u16_to_le_bytes(h.scope));
    assert(b.subrange(37, 45) =~= spec_u64_to_le_bytes(h.era));
    assert(b.subrange(45, 49) =~= spec_u32_to_le_bytes(h.revision));
    assert(b.subrange(49, 51) =~= spec_u16_to_le_bytes(h.part_number));
    assert(b.subrange(51, 53) =~= spec_u16_to_le_bytes(h.part_count));
    assert(b.subrange(53, 57) =~= spec_u32_to_le_bytes(h.expiry));
}
pub proof fn header_unique(x: PartHeader, f: u8, y: PartHeader, g: u8, b: Seq<u8>)
    requires starts(b, header_bytes(x, f)), starts(b, header_bytes(y, g))
    ensures x == y, f == g
{ header_fields(x, f, b); header_fields(y, g, b); assert(x.entity_id =~= y.entity_id); }

/// What a part carries, by value.
pub enum Carried { Records(Seq<Rec>), Slice(SliceFraming, Seq<u8>), Refresh }
impl Carried {
    pub open spec fn flags(self) -> u8 {
        match self { Carried::Records(_) => 0, Carried::Slice(..) => FLAG_SLICE, Carried::Refresh => FLAG_REFRESH }
    }
    pub open spec fn bytes(self) -> Seq<u8> {
        match self {
            Carried::Records(s) => recs_bytes(s),
            Carried::Slice(f, data) => framing_bytes(f) + data,
            Carried::Refresh => Seq::empty(),
        }
    }
    pub open spec fn ok(self) -> bool {
        match self {
            Carried::Records(s) => s.len() > 0 && all_ok(s),
            Carried::Slice(f, data) => f.canonical() && data.len() == f.carries(),
            Carried::Refresh => true,
        }
    }
}
impl PartPayload<'_> {
    pub open spec fn carried(self) -> Carried {
        match self {
            PartPayload::Records(v) => Carried::Records(recs(v@)),
            PartPayload::Slice { framing, data } => Carried::Slice(framing, data@),
            PartPayload::Refresh => Carried::Refresh,
        }
    }
}
/// The rules for a part: its number is in range, and 0 in a refresh; the payload is well formed;
/// the whole is at most `MAX_PART_BYTES`.
pub open spec fn part_ok(h: PartHeader, c: Carried) -> bool {
    &&& h.part_number < h.part_count
    &&& c is Refresh ==> h.part_number == 0
    &&& c.ok()
    &&& PART_HEADER_SIZE + c.bytes().len() + PART_SIGNATURE_SIZE <= MAX_PART_BYTES
}
/// `b` is header `h`, payload `c`, and a signature, of which nothing is said.
pub open spec fn is_part(b: Seq<u8>, h: PartHeader, c: Carried) -> bool {
    b.len() >= PART_SIGNATURE_SIZE && b.take(b.len() - PART_SIGNATURE_SIZE) == header_bytes(h, c.flags()) + c.bytes()
}
pub proof fn part_fields(b: Seq<u8>, h: PartHeader, c: Carried)
    requires is_part(b, h, c)
    ensures b.len() == PART_HEADER_SIZE + c.bytes().len() + PART_SIGNATURE_SIZE, starts(b, header_bytes(h, c.flags())),
        b[1] == PART_FORMAT_V1, b[2] == c.flags(),
        b.subrange(PART_HEADER_SIZE as int, b.len() - PART_SIGNATURE_SIZE) == c.bytes(),
{
    let w = header_bytes(h, c.flags());
    assert(w.take(w.len() as int) =~= w);
    header_fields(h, c.flags(), w);
    assert(b.take(b.len() - 64).take(57) =~= w);
    assert(b.take(57) =~= b.take(b.len() - 64).take(57));
    header_fields(h, c.flags(), b);
    assert(b.subrange(57, b.len() - 64) =~= b.take(b.len() - 64).skip(57));
    assert((w + c.bytes()).skip(57) =~= c.bytes());
}
pub proof fn part_from_fields(b: Seq<u8>, h: PartHeader, c: Carried)
    requires b.len() >= 121, starts(b, header_bytes(h, c.flags())), b.subrange(57, b.len() - 64) == c.bytes()
    ensures is_part(b, h, c)
{
    header_fields(h, c.flags(), b);
    assert(b.take(b.len() - 64) =~= b.take(57) + b.subrange(57, b.len() - 64));
}
/// Two payloads with the same flags and the same bytes are the same.
pub proof fn carried_unique(x: Carried, y: Carried)
    requires x.flags() == y.flags(), x.bytes() == y.bytes(),
        x matches Carried::Records(s) ==> all_ok(s), y matches Carried::Records(t) ==> all_ok(t),
    ensures x == y
{
    match (x, y) {
        (Carried::Records(s), Carried::Records(t)) => {
            assert(recs_bytes(s) + Seq::<u8>::empty() =~= recs_bytes(t));
            recs_split(s, Seq::empty(), t);
            if t.len() > s.len() {
                let rest = t.skip(s.len() as int);
                recs_front(rest);
                assert(t[s.len() as int].ok());
                rec_len(rest[0]);
            }
            assert(t.take(s.len() as int) =~= t);
        }
        (Carried::Slice(f, d), Carried::Slice(g, e)) => {
            let b = x.bytes();
            framing_len(f); framing_len(g);
            assert(b.take(16) =~= framing_bytes(f)); assert(b.take(16) =~= framing_bytes(g));
            framing_unique(f, g, b);
            assert(b.skip(16) =~= d); assert(b.skip(16) =~= e);
        }
        _ => {}
    }
}
/// The integers at `at`, as the decoder reads them.
pub open spec fn le16(b: Seq<u8>, at: int) -> u16 { spec_u16_from_le_bytes(seq![b[at], b[at + 1]]) }
pub open spec fn le32(b: Seq<u8>, at: int) -> u32 { spec_u32_from_le_bytes(seq![b[at], b[at + 1], b[at + 2], b[at + 3]]) }
pub proof fn le_at(b: Seq<u8>)
    ensures
        forall|at: int| 0 <= at && at + 2 <= b.len() ==> spec_u16_to_le_bytes(#[trigger] le16(b, at)) == b.subrange(at, at + 2),
        forall|at: int| 0 <= at && at + 4 <= b.len() ==> spec_u32_to_le_bytes(#[trigger] le32(b, at)) == b.subrange(at, at + 4),
{
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes();
    assert forall|at: int| 0 <= at && at + 2 <= b.len() implies spec_u16_to_le_bytes(#[trigger] le16(b, at)) == b.subrange(at, at + 2) by {
        assert(b.subrange(at, at + 2) =~= seq![b[at], b[at + 1]]);
    }
    assert forall|at: int| 0 <= at && at + 4 <= b.len() implies spec_u32_to_le_bytes(#[trigger] le32(b, at)) == b.subrange(at, at + 4) by {
        assert(b.subrange(at, at + 4) =~= seq![b[at], b[at + 1], b[at + 2], b[at + 3]]);
    }
}
/// The framing read from these places is written as these bytes.
pub proof fn framing_read(b: Seq<u8>, f: SliceFraming)
    requires b.len() == 16, f.entry_key.0@ == b.subrange(0, 8), f.slice_index == le16(b, 8), f.slice_count == le16(b, 10),
        f.entry_len == le32(b, 12)
    ensures framing_bytes(f) == b
{ le_at(b); assert(framing_bytes(f) =~= b); }
/// The same for a header.
pub proof fn header_read(b: Seq<u8>, h: PartHeader)
    requires b.len() >= 57, b[1] == PART_FORMAT_V1, h.hop_count == b[0], h.entity_id@ == b.subrange(3, 35), h.scope == le16(b, 35),
        h.era == spec_u64_from_le_bytes(b.subrange(37, 45)), h.revision == le32(b, 45), h.part_number == le16(b, 49),
        h.part_count == le16(b, 51), h.expiry == le32(b, 53)
    ensures starts(b, header_bytes(h, b[2]))
{ le_at(b); lemma_auto_spec_u64_to_from_le_bytes(); assert(b.take(57) =~= header_bytes(h, b[2])); }
pub proof fn header_len(h: PartHeader, flags: u8) ensures header_bytes(h, flags).len() == 57
{ let w = header_bytes(h, flags); assert(w.take(w.len() as int) =~= w); header_fields(h, flags, w); }
/// What `finish` decodes is what it encoded.
pub proof fn finished(b: Seq<u8>, h: PartHeader, flags: u8, body: Seq<u8>, g: PartHeader, d: Carried)
    requires b.len() >= 64, b.take(b.len() - 64) == header_bytes(h, flags) + body, is_part(b, g, d)
    ensures g == h, d.flags() == flags, d.bytes() == body
{
    header_len(h, flags);
    part_fields(b, g, d);
    assert(b.take(57) =~= b.take(b.len() - 64).take(57));
    assert(b.take(57) =~= header_bytes(h, flags));
    header_unique(h, flags, g, d.flags(), b);
    assert(b.subrange(57, b.len() - 64) =~= b.take(b.len() - 64).skip(57));
    assert((header_bytes(h, flags) + body).skip(57) =~= body);
}
/// A part with the flags and the bytes of `c` carries `c`.
pub proof fn encoded(h: PartHeader, c: Carried)
    requires c matches Carried::Records(s) ==> all_ok(s)
    ensures forall|d: Carried| #[trigger] part_ok(h, d) && d.flags() == c.flags() && d.bytes() == c.bytes() ==> d == c
{
    assert forall|d: Carried| #[trigger] part_ok(h, d) && d.flags() == c.flags() && d.bytes() == c.bytes() implies d == c by { carried_unique(d, c); }
}
pub proof fn framing_len(f: SliceFraming) ensures framing_bytes(f).len() == 16
{ let w = framing_bytes(f); assert(w.take(w.len() as int) =~= w); framing_fields(f, w); }
pub proof fn flag_bits(f: u8)
    ensures (f & !(FLAG_SLICE | FLAG_REFRESH) != 0) <==> f > 3, FLAG_SLICE | FLAG_REFRESH == 3,
        f <= 3 ==> ((f & FLAG_REFRESH != 0) <==> f >= 2) && ((f & FLAG_SLICE != 0) <==> (f == 1 || f == 3)),
{
    assert((f & !(1u8 | 2u8) != 0) <==> f > 3) by (bit_vector); assert(1u8 | 2u8 == 3) by (bit_vector);
    assert(f <= 3 ==> ((f & 2u8 != 0) <==> f >= 2) && ((f & 1u8 != 0) <==> (f == 1 || f == 3))) by (bit_vector);
}
impl UnsignedPart {
    /// The datagram, with the signature not filled in.
    pub open(super) spec fn bytes(self) -> Seq<u8> { self.0@ }
}

/// THEOREM. For every header and flags byte, `read_header` of what `write_header` appended, with
/// any bytes after it, is that header in every field.
fn header_round_trip(header: &PartHeader, flags: u8, after: &[u8]) -> (read: PartHeader)
    ensures read == *header
{
    let mut out = Vec::new();
    write_header(header, flags, &mut out);
    let ghost w = out@;
    out.extend_from_slice(after);
    proof {
        assert(w =~= header_bytes(*header, flags));
        assert(out@.take(w.len() as int) =~= w);
        header_fields(*header, flags, out@);
    }
    let read = read_header(&out);
    proof { header_unique(read, flags, *header, flags, out@); }
    read
}

/// THEOREM. For every slice framing, canonical or not, `SliceFraming::read` of what
/// `SliceFraming::write` appended is that framing in every field.
fn framing_round_trip(framing: &SliceFraming, after: &[u8]) -> (read: SliceFraming)
    ensures read == *framing
{
    let mut out = Vec::new();
    framing.write(&mut out);
    let ghost w = out@;
    out.extend_from_slice(after);
    proof {
        framing_len(*framing);
        assert(w =~= framing_bytes(*framing));
        assert(out@.take(16) =~= w);
    }
    let first = out.as_slice().split_first_chunk::<SLICE_FRAMING_SIZE>();
    assert(first is Some);
    let (bytes, _) = first.unwrap();
    let read = SliceFraming::read(bytes);
    proof {
        assert(bytes@.take(16) =~= bytes@);
        framing_unique(read, *framing, bytes@);
    }
    read
}

/// THEOREM. `encode_into` accepts a record exactly if its id is at most 255 bytes and its body, if
/// it has one, is not empty and fits a `u32` length. Then `decode_prefix` accepts what it appended
/// to any buffer, with any bytes after it, and gives the same kind, id and body, and the length of
/// the encoding.
fn record_round_trip<'a>(record: &EntryRecord<'_>, out: &'a mut Vec<u8>, after: &[u8]) -> (r: Option<Result<(EntryRecord<'a>, usize), PartError>>)
    ensures r is Some <==> record.rec().ok(),
        r matches Some(d) ==> d is Ok && d->Ok_0.0.kind == record.kind && d->Ok_0.0.id@ == record.id@
            && d->Ok_0.0.rec().body == record.rec().body && d->Ok_0.1 == record.rec().bytes().len(),
{
    let at = out.len();
    if record.encode_into(out).is_err() { return None; }
    out.extend_from_slice(after);
    let bytes = &out[at..];
    let decoded = EntryRecord::decode_prefix(bytes);
    proof {
        let r = record.rec();
        rec_len(r);
        assert(bytes@.take(r.bytes().len() as int) =~= r.bytes());
        assert(starts(bytes@, r.bytes()));
        assert(decoded is Ok);
        rec_unique(r, decoded->Ok_0.0.rec(), bytes@);
    }
    Some(decoded)
}

/// No bytes are two different parts.
pub proof fn same_part(b: Seq<u8>, h: PartHeader, c: Carried, g: PartHeader, d: Carried)
    requires is_part(b, h, c), is_part(b, g, d), c.ok(), d.ok()
    ensures h == g, c == d
{
    part_fields(b, h, c); part_fields(b, g, d);
    header_unique(h, c.flags(), g, d.flags(), b);
    carried_unique(c, d);
}
/// Signed with any 64 bytes, a part decodes to the header and payload it encodes.
fn signed_decodes<'a>(part: UnsignedPart, signature: [u8; PART_SIGNATURE_SIZE], datagram: &'a mut Vec<u8>, Ghost(h): Ghost<PartHeader>, Ghost(c): Ghost<Carried>)
    -> (r: Result<Part<'a>, PartError>)
    requires part_ok(h, c), is_part(part.bytes(), h, c)
    ensures r is Ok, r->Ok_0.header == h, r->Ok_0.payload.carried() == c
{
    let ghost before = part.bytes();
    *datagram = part.with_signature(signature);
    let decoded = Part::decode(datagram);
    proof {
        assert(datagram@.take(datagram@.len() - 64) =~= before.take(before.len() - 64));
        assert(is_part(datagram@, h, c));
        same_part(datagram@, decoded->Ok_0.header, decoded->Ok_0.payload.carried(), h, c);
    }
    decoded
}
/// THEOREM. `encode_records_part` accepts a header and records exactly if they keep the rules for
/// a part. Then, with any 64 bytes as the signature, `Part::decode` accepts the datagram and gives
/// the same header, and records of the same kinds, ids and bodies in the same order.
fn records_part_round_trip<'a>(header: &PartHeader, records: &[EntryRecord<'_>], signature: [u8; PART_SIGNATURE_SIZE], datagram: &'a mut Vec<u8>)
    -> (r: Option<Result<Part<'a>, PartError>>)
    ensures r is Some <==> part_ok(*header, Carried::Records(recs(records@))),
        r matches Some(d) ==> d is Ok && d->Ok_0.header == *header && d->Ok_0.payload.carried() == Carried::Records(recs(records@)),
{
    match encode_records_part(header, records) {
        Ok(part) => Some(signed_decodes(part, signature, datagram, Ghost(*header), Ghost(Carried::Records(recs(records@))))),
        Err(_) => None,
    }
}
/// THEOREM. The same for `encode_slice_part`: `Part::decode` gives the same header, framing and data.
fn slice_part_round_trip<'a>(header: &PartHeader, framing: &SliceFraming, data: &[u8], signature: [u8; PART_SIGNATURE_SIZE], datagram: &'a mut Vec<u8>)
    -> (r: Option<Result<Part<'a>, PartError>>)
    ensures r is Some <==> part_ok(*header, Carried::Slice(*framing, data@)),
        r matches Some(d) ==> d is Ok && d->Ok_0.header == *header && d->Ok_0.payload.carried() == Carried::Slice(*framing, data@),
{
    match encode_slice_part(header, framing, data) {
        Ok(part) => Some(signed_decodes(part, signature, datagram, Ghost(*header), Ghost(Carried::Slice(*framing, data@)))),
        Err(_) => None,
    }
}
/// THEOREM. The same for `encode_refresh_part`: `Part::decode` gives the same header, and a refresh.
fn refresh_part_round_trip<'a>(header: &PartHeader, signature: [u8; PART_SIGNATURE_SIZE], datagram: &'a mut Vec<u8>)
    -> (r: Option<Result<Part<'a>, PartError>>)
    ensures r is Some <==> part_ok(*header, Carried::Refresh),
        r matches Some(d) ==> d is Ok && d->Ok_0.header == *header && d->Ok_0.payload.carried() == Carried::Refresh,
{
    match encode_refresh_part(header) {
        Ok(part) => Some(signed_decodes(part, signature, datagram, Ghost(*header), Ghost(Carried::Refresh))),
        Err(_) => None,
    }
}

/// The rules can be kept: a part of each kind that keeps them.
proof fn examples(h: PartHeader, f: SliceFraming)
    requires h.part_number == 0, h.part_count == 1, f.slice_index == 0, f.slice_count == 2, f.entry_len == 1024
    ensures part_ok(h, Carried::Refresh), part_ok(h, Carried::Slice(f, Seq::new(1007, |i: int| 7u8))),
        part_ok(h, Carried::Records(seq![Rec { kind: 0, id: Seq::empty(), body: Some(seq![7u8]) }, Rec { kind: 5, id: Seq::empty(), body: None }])),
{
    framing_len(f); header_len(h, 0);
    assert(MAX_PART_PAYLOAD == 1023 && MAX_SLICE_DATA == 1007 && MAX_PART_BYTES == 1144) by (compute);
    assert((1024 + 1007 - 1) / 1007 == 2) by (compute);
    let data = Seq::new(1007, |i: int| 7u8);
    assert(f.slice_index * MAX_SLICE_DATA == 0);
    assert(f.canonical()); assert(f.carries() == 1007);
    assert(Carried::Slice(f, data).bytes().len() == 1023);
    let (a, b) = (Rec { kind: 0, id: Seq::empty(), body: Some(seq![7u8]) }, Rec { kind: 5, id: Seq::empty(), body: None });
    assert(encode_utf8(Seq::<char>::empty()).len() == 0);
    rec_len(a); rec_len(b);
    recs_push(Seq::empty(), a); recs_push(seq![a], b);
    assert(Seq::empty().push(a) =~= seq![a]); assert(seq![a].push(b) =~= seq![a, b]);
}
}
