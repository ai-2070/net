//! The bytes of the packet header, of the event frames and of a NACK, and the theorems about them. A
//! child of the module of `protocol.rs`; nothing in Net calls it.
//!
//! Each layout is stated once, as the bytes of a value. The contracts of the encoder and of the
//! decoder are both about it, so neither is checked against the other's mistakes.
use super::*;
use crate::formats::*;
use crate::models::bytes_view;
use vstd::bytes::*;
verus! {
broadcast use {le_lens, vstd::array::axiom_array_ext_equal, vstd::seq::group_seq_axioms};

impl PacketFlags {
    /// The flags byte.
    pub open(super) spec fn byte(self) -> u8 { self.0 }
}
/// The 68 bytes of a header, as the table on `NetHeader` has them.
pub open spec fn header_bytes(h: NetHeader) -> Seq<u8> {
    spec_u16_to_le_bytes(h.magic)
        + seq![h.version, h.flags.byte(), h.priority, h.hop_ttl, h.hop_count, h.frag_flags]
        + spec_u16_to_le_bytes(h.subprotocol_id) + spec_u16_to_le_bytes(h.channel_hash)
        + h.nonce@
        + spec_u64_to_le_bytes(h.session_id) + spec_u64_to_le_bytes(h.stream_id) + spec_u64_to_le_bytes(h.sequence)
        + spec_u64_to_le_bytes(h.origin_hash) + spec_u32_to_le_bytes(h.subnet_id)
        + spec_u16_to_le_bytes(h.fragment_id) + spec_u16_to_le_bytes(h.fragment_offset)
        + spec_u16_to_le_bytes(h.payload_len) + spec_u16_to_le_bytes(h.event_count)
}
/// The 56 bytes that the AEAD authenticates: the header without its nonce, and with 0 for the hop count.
pub open spec fn aad_bytes(h: NetHeader) -> Seq<u8> {
    spec_u16_to_le_bytes(h.magic)
        + seq![h.version, h.flags.byte(), h.priority, h.hop_ttl, 0u8, h.frag_flags]
        + spec_u16_to_le_bytes(h.subprotocol_id) + spec_u16_to_le_bytes(h.channel_hash)
        + spec_u64_to_le_bytes(h.session_id) + spec_u64_to_le_bytes(h.stream_id) + spec_u64_to_le_bytes(h.sequence)
        + spec_u64_to_le_bytes(h.origin_hash) + spec_u32_to_le_bytes(h.subnet_id)
        + spec_u16_to_le_bytes(h.fragment_id) + spec_u16_to_le_bytes(h.fragment_offset)
        + spec_u16_to_le_bytes(h.payload_len) + spec_u16_to_le_bytes(h.event_count)
}
pub proof fn header_len(h: NetHeader) ensures header_bytes(h).len() == 68
{ lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes(); }

/// The fields that both layouts have at these places: everything but the nonce and the hop count.
pub open spec fn same_but_nonce_and_hops(x: NetHeader, y: NetHeader) -> bool {
    x == (NetHeader { nonce: x.nonce, hop_count: x.hop_count, ..y })
}
/// Bytes that begin with two headers begin with one: the layout keeps every field.
pub proof fn header_unique(x: NetHeader, y: NetHeader)
    requires header_bytes(x) == header_bytes(y)
    ensures x == y
{
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
    let (a, b) = (header_bytes(x), header_bytes(y));
    assert(a.subrange(0, 2) =~= spec_u16_to_le_bytes(x.magic)); assert(b.subrange(0, 2) =~= spec_u16_to_le_bytes(y.magic));
    assert(a[2] == x.version && a[3] == x.flags.byte() && a[4] == x.priority && a[5] == x.hop_ttl && a[6] == x.hop_count && a[7] == x.frag_flags);
    assert(b[2] == y.version && b[3] == y.flags.byte() && b[4] == y.priority && b[5] == y.hop_ttl && b[6] == y.hop_count && b[7] == y.frag_flags);
    assert(a.subrange(8, 10) =~= spec_u16_to_le_bytes(x.subprotocol_id)); assert(b.subrange(8, 10) =~= spec_u16_to_le_bytes(y.subprotocol_id));
    assert(a.subrange(10, 12) =~= spec_u16_to_le_bytes(x.channel_hash)); assert(b.subrange(10, 12) =~= spec_u16_to_le_bytes(y.channel_hash));
    assert(a.subrange(12, 24) =~= x.nonce@); assert(b.subrange(12, 24) =~= y.nonce@);
    assert(x.nonce =~= y.nonce);
    assert(a.subrange(24, 32) =~= spec_u64_to_le_bytes(x.session_id)); assert(b.subrange(24, 32) =~= spec_u64_to_le_bytes(y.session_id));
    assert(a.subrange(32, 40) =~= spec_u64_to_le_bytes(x.stream_id)); assert(b.subrange(32, 40) =~= spec_u64_to_le_bytes(y.stream_id));
    assert(a.subrange(40, 48) =~= spec_u64_to_le_bytes(x.sequence)); assert(b.subrange(40, 48) =~= spec_u64_to_le_bytes(y.sequence));
    assert(a.subrange(48, 56) =~= spec_u64_to_le_bytes(x.origin_hash)); assert(b.subrange(48, 56) =~= spec_u64_to_le_bytes(y.origin_hash));
    assert(a.subrange(56, 60) =~= spec_u32_to_le_bytes(x.subnet_id)); assert(b.subrange(56, 60) =~= spec_u32_to_le_bytes(y.subnet_id));
    assert(a.subrange(60, 62) =~= spec_u16_to_le_bytes(x.fragment_id)); assert(b.subrange(60, 62) =~= spec_u16_to_le_bytes(y.fragment_id));
    assert(a.subrange(62, 64) =~= spec_u16_to_le_bytes(x.fragment_offset)); assert(b.subrange(62, 64) =~= spec_u16_to_le_bytes(y.fragment_offset));
    assert(a.subrange(64, 66) =~= spec_u16_to_le_bytes(x.payload_len)); assert(b.subrange(64, 66) =~= spec_u16_to_le_bytes(y.payload_len));
    assert(a.subrange(66, 68) =~= spec_u16_to_le_bytes(x.event_count)); assert(b.subrange(66, 68) =~= spec_u16_to_le_bytes(y.event_count));
}
/// The same bytes in the AAD: the same fields, except the two it leaves out.
pub proof fn aad_unique(x: NetHeader, y: NetHeader)
    requires aad_bytes(x) == aad_bytes(y)
    ensures same_but_nonce_and_hops(x, y)
{
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
    let (a, b) = (aad_bytes(x), aad_bytes(y));
    assert(a.subrange(0, 2) =~= spec_u16_to_le_bytes(x.magic)); assert(b.subrange(0, 2) =~= spec_u16_to_le_bytes(y.magic));
    assert(a[2] == x.version && a[3] == x.flags.byte() && a[4] == x.priority && a[5] == x.hop_ttl && a[7] == x.frag_flags);
    assert(b[2] == y.version && b[3] == y.flags.byte() && b[4] == y.priority && b[5] == y.hop_ttl && b[7] == y.frag_flags);
    assert(a.subrange(8, 10) =~= spec_u16_to_le_bytes(x.subprotocol_id)); assert(b.subrange(8, 10) =~= spec_u16_to_le_bytes(y.subprotocol_id));
    assert(a.subrange(10, 12) =~= spec_u16_to_le_bytes(x.channel_hash)); assert(b.subrange(10, 12) =~= spec_u16_to_le_bytes(y.channel_hash));
    assert(a.subrange(12, 20) =~= spec_u64_to_le_bytes(x.session_id)); assert(b.subrange(12, 20) =~= spec_u64_to_le_bytes(y.session_id));
    assert(a.subrange(20, 28) =~= spec_u64_to_le_bytes(x.stream_id)); assert(b.subrange(20, 28) =~= spec_u64_to_le_bytes(y.stream_id));
    assert(a.subrange(28, 36) =~= spec_u64_to_le_bytes(x.sequence)); assert(b.subrange(28, 36) =~= spec_u64_to_le_bytes(y.sequence));
    assert(a.subrange(36, 44) =~= spec_u64_to_le_bytes(x.origin_hash)); assert(b.subrange(36, 44) =~= spec_u64_to_le_bytes(y.origin_hash));
    assert(a.subrange(44, 48) =~= spec_u32_to_le_bytes(x.subnet_id)); assert(b.subrange(44, 48) =~= spec_u32_to_le_bytes(y.subnet_id));
    assert(a.subrange(48, 50) =~= spec_u16_to_le_bytes(x.fragment_id)); assert(b.subrange(48, 50) =~= spec_u16_to_le_bytes(y.fragment_id));
    assert(a.subrange(50, 52) =~= spec_u16_to_le_bytes(x.fragment_offset)); assert(b.subrange(50, 52) =~= spec_u16_to_le_bytes(y.fragment_offset));
    assert(a.subrange(52, 54) =~= spec_u16_to_le_bytes(x.payload_len)); assert(b.subrange(52, 54) =~= spec_u16_to_le_bytes(y.payload_len));
    assert(a.subrange(54, 56) =~= spec_u16_to_le_bytes(x.event_count)); assert(b.subrange(54, 56) =~= spec_u16_to_le_bytes(y.event_count));
}

/// THEOREM. For every header with the magic of Net, whatever its other fields are, `from_bytes` of
/// what `to_bytes` gives, with any bytes after it, is that header in every field. With any other
/// magic `from_bytes` refuses it.
fn header_round_trip(header: &NetHeader, after: &[u8]) -> (read: Option<NetHeader>)
    ensures read == (if header.magic == MAGIC { Some(*header) } else { None })
{
    let mut packet = Vec::new();
    packet.extend_from_slice(&header.to_bytes());
    packet.extend_from_slice(after);
    proof {
        header_len(*header);
        assert(packet@.take(68) =~= header_bytes(*header));
        assert(packet@.take(68).take(2) =~= spec_u16_to_le_bytes(header.magic));
        assert(packet@.take(2) =~= packet@.take(68).take(2));
        lemma_auto_spec_u16_to_from_le_bytes();
    }
    let read = NetHeader::from_bytes(&packet);
    proof { if header.magic == MAGIC { header_unique(read->0, *header); } }
    read
}

/// THEOREM. Two headers give the same associated data if and only if they agree in every field but
/// the nonce, which the AEAD takes by itself, and the hop count, which relays change. So a change of
/// any other field changes what the tag is computed over.
fn aad_covers(x: &NetHeader, y: &NetHeader) -> (r: ([u8; 56], [u8; 56]))
    ensures r.0@ == r.1@ <==> same_but_nonce_and_hops(*x, *y)
{
    let r = (x.aad(), y.aad());
    proof { if r.0@ == r.1@ { aad_unique(*x, *y); } }
    r
}

/// An event as it is on the wire: its length and its bytes.
pub open spec fn frame(e: Seq<u8>) -> Seq<u8> { spec_u32_to_le_bytes(e.len() as u32) + e }
/// The frames of `events` one after another.
pub open spec fn frames(events: Seq<Seq<u8>>) -> Seq<u8> decreases events.len() {
    if events.len() == 0 { Seq::empty() } else { frames(events.drop_last()) + frame(events.last()) }
}
/// `b` begins with a whole frame.
pub open spec fn has_frame(b: Seq<u8>) -> bool { b.len() >= 4 && spec_u32_from_le_bytes(b.take(4)) <= b.len() - 4 }
pub open spec fn views(s: Seq<Bytes>) -> Seq<Seq<u8>> { Seq::new(s.len(), |i: int| bytes_view(&s[i])) }
/// Every length fits its prefix.
pub open spec fn all_fit(events: Seq<Seq<u8>>) -> bool { forall|i: int| 0 <= i < events.len() ==> (#[trigger] events[i]).len() <= u32::MAX }

pub proof fn frames_push(s: Seq<Seq<u8>>, e: Seq<u8>) ensures frames(s.push(e)) == frames(s) + frame(e)
{ assert(s.push(e).drop_last() =~= s); }
pub proof fn views_push(s: Seq<Bytes>, e: Bytes) ensures views(s.push(e)) == views(s).push(bytes_view(&e))
{ assert(views(s.push(e)) =~= views(s).push(bytes_view(&e))); }
/// `b` begins with one frame only.
pub proof fn frame_unique(x: Seq<u8>, y: Seq<u8>, b: Seq<u8>)
    requires x.len() <= u32::MAX, y.len() <= u32::MAX, starts(b, frame(x)), starts(b, frame(y))
    ensures x == y
{
    frame_there(x, b); frame_there(y, b);
}
/// Where the parts of a frame are.
pub proof fn frame_there(x: Seq<u8>, b: Seq<u8>)
    requires x.len() <= u32::MAX, starts(b, frame(x))
    ensures has_frame(b), spec_u32_from_le_bytes(b.take(4)) == x.len(), b.subrange(4, 4 + x.len() as int) == x
{
    lemma_auto_spec_u32_to_from_le_bytes();
    let w = frame(x);
    assert(w.len() == 4 + x.len());
    assert(b.take(4) =~= b.take(w.len() as int).take(4)); assert(w.take(4) =~= spec_u32_to_le_bytes(x.len() as u32));
    assert(b.subrange(4, 4 + x.len() as int) =~= b.take(w.len() as int).skip(4)); assert(w.skip(4) =~= x);
}
/// Of two lists of events whose frames `b` begins with, the shorter is the front of the longer.
pub proof fn frames_front(a: Seq<Seq<u8>>, c: Seq<Seq<u8>>, b: Seq<u8>)
    requires a.len() <= c.len(), all_fit(a), all_fit(c), starts(b, frames(a)), starts(b, frames(c))
    ensures c.take(a.len() as int) == a
    decreases c.len()
{
    if c.len() > a.len() {
        let d = c.drop_last();
        assert(b.take(frames(d).len() as int) =~= b.take(frames(c).len() as int).take(frames(d).len() as int));
        assert(frames(c).take(frames(d).len() as int) =~= frames(d));
        assert forall|i: int| 0 <= i < d.len() implies (#[trigger] d[i]).len() <= u32::MAX by { assert(c[i].len() <= u32::MAX); }
        frames_front(a, d, b);
        assert(c.take(a.len() as int) =~= d.take(a.len() as int));
    } else if a.len() > 0 {
        let (d, e) = (a.drop_last(), c.drop_last());
        let (n, m) = (frames(d).len() as int, frames(e).len() as int);
        assert(b.take(n) =~= b.take(frames(a).len() as int).take(n)); assert(frames(a).take(n) =~= frames(d));
        assert(b.take(m) =~= b.take(frames(c).len() as int).take(m)); assert(frames(c).take(m) =~= frames(e));
        assert forall|i: int| 0 <= i < d.len() implies (#[trigger] d[i]).len() <= u32::MAX by { assert(a[i].len() <= u32::MAX); }
        assert forall|i: int| 0 <= i < e.len() implies (#[trigger] e[i]).len() <= u32::MAX by { assert(c[i].len() <= u32::MAX); }
        frames_front(d, e, b);
        assert(e.take(d.len() as int) =~= e);
        let rest = b.skip(n);
        assert(a.last().len() <= u32::MAX && c.last().len() <= u32::MAX) by { assert(a[a.len() - 1].len() <= u32::MAX); assert(c[c.len() - 1].len() <= u32::MAX); }
        assert(rest.take(frame(a.last()).len() as int) =~= b.take(frames(a).len() as int).skip(n)); assert(frames(a).skip(n) =~= frame(a.last()));
        assert(rest.take(frame(c.last()).len() as int) =~= b.take(frames(c).len() as int).skip(n)); assert(frames(c).skip(n) =~= frame(c.last()));
        frame_unique(a.last(), c.last(), rest);
        assert(c.take(a.len() as int) =~= c);
        assert(a =~= d.push(a.last())); assert(c =~= e.push(c.last()));
    } else {
        assert(c.take(0) =~= a);
    }
}
/// The frames of more events are longer.
pub proof fn frames_grow(s: Seq<Seq<u8>>, n: int)
    requires 0 <= n <= s.len()
    ensures frames(s.take(n)).len() <= frames(s).len(), frames(s).take(frames(s.take(n)).len() as int) == frames(s.take(n))
    decreases s.len()
{
    if n == s.len() { assert(s.take(n) =~= s); assert(frames(s).take(frames(s).len() as int) =~= frames(s)); }
    else {
        frames_grow(s.drop_last(), n);
        assert(s.drop_last().take(n) =~= s.take(n));
        let k = frames(s.take(n)).len() as int;
        assert(frames(s).take(k) =~= frames(s.drop_last()).take(k));
    }
}
/// What `read_events` says of its result, for the events that the bytes were made of.
pub proof fn frames_read(got: Seq<Seq<u8>>, sent: Seq<Seq<u8>>, after: Seq<u8>)
    requires all_fit(got), all_fit(sent), got.len() <= sent.len(), starts(frames(sent) + after, frames(got)),
        got.len() < sent.len() ==> !has_frame((frames(sent) + after).skip(frames(got).len() as int)),
    ensures got == sent
{
    let b = frames(sent) + after;
    assert(b.take(frames(sent).len() as int) =~= frames(sent));
    frames_front(got, sent, b);
    if got.len() < sent.len() {
        let n = got.len() as int;
        let k = frames(got).len() as int;
        let next = sent.take(n + 1);
        assert(next =~= got.push(sent[n]));
        frames_push(got, sent[n]);
        frames_grow(sent, n + 1);
        let f = frame(sent[n]);
        assert(b.skip(k).take(f.len() as int) =~= b.take(frames(sent).len() as int).take(k + f.len()).skip(k));
        assert((frames(got) + f).skip(k) =~= f);
        frame_there(sent[n], b.skip(k));
    }
    assert(sent.take(sent.len() as int) =~= sent);
}

/// THEOREM. For at most 65535 events of at most `u32::MAX` bytes each, `read_events` of what
/// `write_events` appended to a buffer, with any bytes after it, is the same events in the same
/// order. `write_events` returns how many bytes it appended, which is what `calculate_size` says.
fn events_round_trip(events: &[Bytes], buf: BytesMut, after: &[u8]) -> (r: Vec<Bytes>)
    requires all_fit(views(events@)), events@.len() <= u16::MAX
    ensures views(r@) == views(events@)
{
    let mut buf = buf;
    let start = buf.len();
    let n = EventFrame::write_events(events, &mut buf);
    buf.put_slice(after);
    let size = EventFrame::calculate_size(events);
    assert(size == n);
    let whole = buf.freeze();
    let data = whole.slice(start..);
    let ghost sent = views(events@);
    assert(bytes_view(&data) =~= frames(sent) + after@);
    let got = EventFrame::read_events(data, events.len() as u16);
    proof { frames_read(views(got@), sent, after@); }
    got
}

/// The sizes that `calculate_size` adds up, and what it has on the way, are of the frames.
pub proof fn sizes_add_up(sizes: Seq<usize>, done: Seq<bool>, events: Seq<Seq<u8>>)
    requires sizes.len() == events.len(), done.len() == events.len(), frames(events).len() <= usize::MAX,
        forall|i: int| 0 <= i < events.len() && #[trigger] done[i] ==> sizes[i] == 4 + events[i].len(),
    ensures
        forall|n: int| 0 < n <= events.len() && done.take(n).all(|p: bool| p) ==> #[trigger] vstd::std_specs::iter::usize_sum(sizes.take(n)) <= usize::MAX,
        done.all(|p: bool| p) ==> vstd::std_specs::iter::usize_sum(sizes) == frames(events).len(),
{
    assert forall|n: int| 0 < n <= events.len() && done.take(n).all(|p: bool| p) implies #[trigger] vstd::std_specs::iter::usize_sum(sizes.take(n)) <= usize::MAX by {
        assert forall|i: int| 0 <= i < n implies #[trigger] sizes.take(n)[i] == 4 + events.take(n)[i].len() by { assert(done.take(n)[i]); assert(done[i]); }
        sum_is_frames(sizes.take(n), events.take(n));
        frames_grow(events, n);
    }
    if done.all(|p: bool| p) {
        assert forall|i: int| 0 <= i < events.len() implies #[trigger] sizes[i] == 4 + events[i].len() by { assert(done[i]); }
        sum_is_frames(sizes, events);
    }
}
pub proof fn sum_is_frames(sizes: Seq<usize>, events: Seq<Seq<u8>>)
    requires sizes.len() == events.len(), forall|i: int| 0 <= i < events.len() ==> #[trigger] sizes[i] == 4 + events[i].len()
    ensures vstd::std_specs::iter::usize_sum(sizes) == frames(events).len()
    decreases events.len()
{
    if events.len() > 0 {
        assert forall|i: int| 0 <= i < events.len() - 1 implies #[trigger] sizes.drop_last()[i] == 4 + events.drop_last()[i].len() by { assert(sizes[i] == 4 + events[i].len()); }
        assert(sizes.last() == sizes[events.len() - 1]);
        sum_is_frames(sizes.drop_last(), events.drop_last());
    }
}
/// No frame is longer than all of them.
pub proof fn frame_sizes(events: Seq<Seq<u8>>, i: int)
    requires 0 <= i < events.len()
    ensures 4 + events[i].len() <= frames(events).len()
{ frames_grow(events, i + 1); assert(events.take(i + 1).drop_last() =~= events.take(i)); assert(events.take(i + 1).last() == events[i]); }

impl NackPayload {
    pub open spec fn wire(self) -> Seq<u8> { spec_u64_to_le_bytes(self.next_expected) + spec_u64_to_le_bytes(self.missing_bitmap) }
}
/// THEOREM. For every NACK payload, `from_bytes` of what `to_bytes` gives is that payload.
fn nack_round_trip(nack: &NackPayload) -> (read: Option<NackPayload>) ensures read == Some(*nack)
{
    let read = NackPayload::from_bytes(&nack.to_bytes());
    proof {
        lemma_auto_spec_u64_to_from_le_bytes();
        let (a, b) = (read->0.wire(), nack.wire());
        assert(a.take(8) =~= spec_u64_to_le_bytes(read->0.next_expected)); assert(b.take(8) =~= spec_u64_to_le_bytes(nack.next_expected));
        assert(a.skip(8) =~= spec_u64_to_le_bytes(read->0.missing_bitmap)); assert(b.skip(8) =~= spec_u64_to_le_bytes(nack.missing_bitmap));
    }
    read
}
}
