//! What `pack_records` lays out, and what `PackedPart::encode` and `renew_part` write. A child of
//! the module of `record.rs`; nothing in Net calls it.
use super::super::header::codec::*;
use super::*;
use crate::cap_part::*;
use vstd::bytes::*;
use vstd::utf8::encode_utf8;
verus! {
/// The key of an entry: `EntryKey::derive`, a BLAKE2s hash. Nothing is known of it but what it depends on.
pub uninterp spec fn key_of_entry(scope: u16, kind: u8, id: Seq<char>) -> EntryKey;

/// The payload of a part: whether it is a slice, and its bytes.
pub type Laid = (bool, Seq<u8>);
impl PackedPart {
    pub open spec fn laid(self) -> Laid {
        match self { PackedPart::Records(b) => (false, b@), PackedPart::Slice { framing, data } => (true, framing_bytes(framing) + data@) }
    }
}
pub open spec fn all_laid(parts: Seq<PackedPart>) -> Seq<Laid> { parts.map_values(|p: PackedPart| p.laid()) }
/// The encoding of the record has a length that a `usize` holds. An allocation holds less, so this can fail only on a 32-bit
/// target, for an id and a body that take all of its memory.
pub open spec fn fits(r: Rec) -> bool { 7 + encode_utf8(r.id).len() + r.body_bytes().len() <= usize::MAX }

/// How many slices `n` bytes take.
pub open spec fn slices_for(n: int) -> int { (n + MAX_SLICE_DATA - 1) / MAX_SLICE_DATA as int }
pub open spec fn framing_at(scope: u16, r: Rec, i: int) -> SliceFraming {
    let n = r.bytes().len() as int;
    SliceFraming { entry_key: key_of_entry(scope, r.kind, r.id), slice_index: i as u16, slice_count: slices_for(n) as u16, entry_len: n as u32 }
}
pub open spec fn slice_of(scope: u16, r: Rec, i: int) -> Laid {
    let b = r.bytes();
    let end = if (i + 1) * MAX_SLICE_DATA <= b.len() { (i + 1) * MAX_SLICE_DATA } else { b.len() as int };
    (true, framing_bytes(framing_at(scope, r, i)) + b.subrange(i * MAX_SLICE_DATA, end))
}
pub open spec fn slices(scope: u16, r: Rec) -> Seq<Laid> { Seq::new(slices_for(r.bytes().len() as int) as nat, |i: int| slice_of(scope, r, i)) }
/// The parts that are full, and the records of the one that is not.
pub struct Packing { pub done: Seq<Laid>, pub open: Seq<u8> }
impl Packing {
    pub open spec fn closed(self) -> Seq<Laid> { if self.open.len() == 0 { self.done } else { self.done.push((false, self.open)) } }
    pub open spec fn add(self, scope: u16, r: Rec) -> Packing {
        let b = r.bytes();
        if b.len() > MAX_PART_PAYLOAD { Packing { done: self.closed() + slices(scope, r), open: Seq::empty() } }
        else if self.open.len() + b.len() > MAX_PART_PAYLOAD { Packing { done: self.closed(), open: b } }
        else { Packing { done: self.done, open: self.open + b } }
    }
}
pub open spec fn packed(scope: u16, s: Seq<Rec>) -> Packing decreases s.len() {
    if s.len() == 0 { Packing { done: Seq::empty(), open: Seq::empty() } } else { packed(scope, s.drop_last()).add(scope, s.last()) }
}
/// The parts that `s` is laid out in: each record whole in the first part it fits, after the one before it; one that fits no
/// part in slices of its own.
pub open spec fn packing(scope: u16, s: Seq<Rec>) -> Seq<Laid> { packed(scope, s).closed() }
pub proof fn packed_push(scope: u16, s: Seq<Rec>, r: Rec)
    ensures packed(scope, s.push(r)) == packed(scope, s).add(scope, r)
{ assert(s.push(r).drop_last() =~= s); }

/// `b` is header, body and 64 more bytes.
pub open spec fn framed(b: Seq<u8>, h: PartHeader, flags: u8, body: Seq<u8>) -> bool {
    b.len() == 121 + body.len() && b.take(57 + body.len() as int) == header_bytes(h, flags) + body
}
pub proof fn part_framed(b: Seq<u8>, h: PartHeader, c: Carried)
    requires is_part(b, h, c) ensures framed(b, h, c.flags(), c.bytes())
{ part_fields(b, h, c); }
/// The same part but for its expiry and its signature.
pub open spec fn renews(b: Seq<u8>, old: Seq<u8>) -> bool {
    &&& b.len() == old.len() >= 121
    &&& b.subrange(0, 53) == old.subrange(0, 53)
    &&& b.subrange(57, b.len() - 64) == old.subrange(57, b.len() - 64)
}
pub open spec fn expiry_of(b: Seq<u8>) -> u32 { spec_u32_from_le_bytes(b.subrange(53, 57)) }
}
