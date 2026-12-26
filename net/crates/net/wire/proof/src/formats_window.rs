//! The bytes of the stream control messages, and the theorems about them. A child of the module of
//! `stream_window.rs`; nothing in Net calls it.
use super::*;
use crate::formats::*;
use vstd::bytes::*;
verus! {
broadcast use {le_lens, vstd::seq::group_seq_axioms};
// Checked by the compiler. It is why the size of no list of ranges that fits in memory overflows.
type AckRange = (u64, u64);
global size_of AckRange == 16;

/// Three integers, and the two of a reset.
pub open spec fn three(a: u64, b: u64, c: u64) -> Seq<u8> { spec_u64_to_le_bytes(a) + spec_u64_to_le_bytes(b) + spec_u64_to_le_bytes(c) }
pub open spec fn two(a: u64, b: u64) -> Seq<u8> { spec_u64_to_le_bytes(a) + spec_u64_to_le_bytes(b) }
pub proof fn three_unique(a: u64, b: u64, c: u64, x: u64, y: u64, z: u64)
    requires three(a, b, c) == three(x, y, z)
    ensures a == x, b == y, c == z
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let (s, t) = (three(a, b, c), three(x, y, z));
    assert(s.take(8) =~= spec_u64_to_le_bytes(a)); assert(t.take(8) =~= spec_u64_to_le_bytes(x));
    assert(s.subrange(8, 16) =~= spec_u64_to_le_bytes(b)); assert(t.subrange(8, 16) =~= spec_u64_to_le_bytes(y));
    assert(s.skip(16) =~= spec_u64_to_le_bytes(c)); assert(t.skip(16) =~= spec_u64_to_le_bytes(z));
}
pub proof fn two_unique(a: u64, b: u64, x: u64, y: u64)
    requires two(a, b) == two(x, y)
    ensures a == x, b == y
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let (s, t) = (two(a, b), two(x, y));
    assert(s.take(8) =~= spec_u64_to_le_bytes(a)); assert(t.take(8) =~= spec_u64_to_le_bytes(x));
    assert(s.skip(8) =~= spec_u64_to_le_bytes(b)); assert(t.skip(8) =~= spec_u64_to_le_bytes(y));
}
impl StreamWindow { pub open spec fn wire(self) -> Seq<u8> { three(self.stream_id, self.total_consumed, self.ack_seq) } }
impl StreamNack { pub open spec fn wire(self) -> Seq<u8> { three(self.stream_id, self.next_expected, self.missing_bitmap) } }
impl StreamReset { pub open spec fn wire(self) -> Seq<u8> { two(self.stream_id, self.resume_at) } }
impl StreamResetAck { pub open spec fn wire(self) -> Seq<u8> { two(self.stream_id, self.resume_at) } }

/// Ranges one after another.
pub open spec fn ranges_wire(rs: Seq<(u64, u64)>) -> Seq<u8> decreases rs.len() {
    if rs.len() == 0 { Seq::empty() } else { ranges_wire(rs.drop_last()) + two(rs.last().0, rs.last().1) }
}
/// Every range is not empty and lies above `ack`, and between it and the one before it, which is
/// newer, there is a sequence that neither names.
pub open spec fn descending(rs: Seq<(u64, u64)>, ack: u64) -> bool {
    &&& forall|i: int| 0 <= i < rs.len() ==> ack < (#[trigger] rs[i]).0 < rs[i].1
    &&& forall|i: int| 0 < i < rs.len() ==> (#[trigger] rs[i]).1 < rs[i - 1].0
}
impl StreamAckRanges {
    pub open spec fn wire(self) -> Seq<u8> { two(self.stream_id, self.ack_seq) + ranges_wire(self.ranges@) }
    /// What the documentation of the type asks for.
    pub open spec fn valid(self) -> bool { 1 <= self.ranges@.len() <= MAX_ACK_RANGES && descending(self.ranges@, self.ack_seq) }
}
pub proof fn ranges_len(rs: Seq<(u64, u64)>) ensures ranges_wire(rs).len() == 16 * rs.len() decreases rs.len()
{ if rs.len() > 0 { ranges_len(rs.drop_last()); } }
pub proof fn ranges_push(rs: Seq<(u64, u64)>, r: (u64, u64)) ensures ranges_wire(rs.push(r)) == ranges_wire(rs) + two(r.0, r.1)
{ assert(rs.push(r).drop_last() =~= rs); }
/// Range `i` in the bytes, and the ranges before it.
pub proof fn range_at(rs: Seq<(u64, u64)>, i: int)
    requires 0 <= i < rs.len()
    ensures ranges_wire(rs).len() == 16 * rs.len(), ranges_wire(rs).subrange(16 * i, 16 * i + 16) == two(rs[i].0, rs[i].1)
    decreases rs.len()
{
    ranges_len(rs); ranges_len(rs.drop_last());
    let (w, d) = (ranges_wire(rs), ranges_wire(rs.drop_last()));
    if i < rs.len() - 1 { range_at(rs.drop_last(), i); assert(w.subrange(16 * i, 16 * i + 16) =~= d.subrange(16 * i, 16 * i + 16)); }
    else { assert(w.subrange(16 * i, 16 * i + 16) =~= two(rs[i].0, rs[i].1)); }
}
pub proof fn ranges_unique(a: Seq<(u64, u64)>, b: Seq<(u64, u64)>)
    requires ranges_wire(a) == ranges_wire(b)
    ensures a == b
{
    ranges_len(a); ranges_len(b);
    assert forall|i: int| 0 <= i < a.len() implies a[i] == b[i] by { range_at(a, i); range_at(b, i); two_unique(a[i].0, a[i].1, b[i].0, b[i].1); }
    assert(a =~= b);
}
/// While `decode` reads range `i`: the message that the bytes are of, if there is one, has it there.
pub proof fn reads_range(m: StreamAckRanges, data: Seq<u8>, i: int, r: (u64, u64))
    requires m.wire() == data, 0 <= i, 16 + 16 * i + 16 <= data.len(), data.subrange(16 + 16 * i, 32 + 16 * i) == two(r.0, r.1)
    ensures i < m.ranges@.len(), m.ranges@[i] == r
{
    ranges_len(m.ranges@); range_at(m.ranges@, i);
    let w = ranges_wire(m.ranges@);
    assert(data.subrange(16 + 16 * i, 32 + 16 * i) =~= w.subrange(16 * i, 16 * i + 16));
    two_unique(r.0, r.1, m.ranges@[i].0, m.ranges@[i].1);
}
/// The same for its first two integers.
pub proof fn reads_head(m: StreamAckRanges, data: Seq<u8>, stream_id: u64, ack_seq: u64)
    requires m.wire() == data, data.take(16) == two(stream_id, ack_seq)
    ensures m.stream_id == stream_id, m.ack_seq == ack_seq, data.len() == 16 + 16 * m.ranges@.len()
{
    ranges_len(m.ranges@);
    assert(data.take(16) =~= two(m.stream_id, m.ack_seq));
    two_unique(stream_id, ack_seq, m.stream_id, m.ack_seq);
}

/// THEOREM. For every `StreamWindow`, `StreamNack`, `StreamReset` and `StreamResetAck`, `decode` of
/// what `encode` gives is that message.
fn fixed_round_trips(window: &StreamWindow, nack: &StreamNack, reset: &StreamReset, ack: &StreamResetAck)
    -> (r: (Result<StreamWindow, StreamWindowCodecError>, Result<StreamNack, StreamWindowCodecError>, Result<StreamReset, StreamWindowCodecError>, Result<StreamResetAck, StreamWindowCodecError>))
    ensures r.0 == Ok::<_, StreamWindowCodecError>(*window), r.1 == Ok::<_, StreamWindowCodecError>(*nack),
        r.2 == Ok::<_, StreamWindowCodecError>(*reset), r.3 == Ok::<_, StreamWindowCodecError>(*ack)
{
    let r = (StreamWindow::decode(&window.encode()), StreamNack::decode(&nack.encode()), StreamReset::decode(&reset.encode()), StreamResetAck::decode(&ack.encode()));
    proof {
        let (w, n, s, a) = (r.0->Ok_0, r.1->Ok_0, r.2->Ok_0, r.3->Ok_0);
        three_unique(w.stream_id, w.total_consumed, w.ack_seq, window.stream_id, window.total_consumed, window.ack_seq);
        three_unique(n.stream_id, n.next_expected, n.missing_bitmap, nack.stream_id, nack.next_expected, nack.missing_bitmap);
        two_unique(s.stream_id, s.resume_at, reset.stream_id, reset.resume_at);
        two_unique(a.stream_id, a.resume_at, ack.stream_id, ack.resume_at);
    }
    r
}
/// THEOREM. `encode` does not panic for any `StreamAckRanges`, not even one with more ranges than are
/// allowed. `decode` accepts what it gives if and only if the message keeps the rules of the type,
/// and then gives the same stream, acknowledgement and ranges.
fn ack_ranges_round_trip(message: &StreamAckRanges) -> (r: Result<StreamAckRanges, StreamWindowCodecError>)
    ensures r is Ok <==> message.valid(),
        r matches Ok(read) ==> read.stream_id == message.stream_id && read.ack_seq == message.ack_seq && read.ranges@ == message.ranges@
{
    vstd::layout::layout_for_val_is_valid(message.ranges.as_slice());
    proof { broadcast use vstd::layout::layout_of_slices; }
    let bytes = message.encode();
    let read = StreamAckRanges::decode(&bytes);
    proof {
        if read is Ok {
            let m = read->Ok_0;
            assert(bytes@.take(16) =~= two(m.stream_id, m.ack_seq));
            reads_head(*message, bytes@, m.stream_id, m.ack_seq);
            assert(m.wire().skip(16) =~= ranges_wire(m.ranges@)); assert(message.wire().skip(16) =~= ranges_wire(message.ranges@));
            ranges_unique(m.ranges@, message.ranges@);
        }
    }
    read
}
}
