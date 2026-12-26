//! The bytes of the routing header, and the theorems about it and about a chain of relays. A child of
//! the module of `route_codec.rs`; nothing in Net calls it.
use super::*;
use crate::formats::*;
use vstd::bytes::*;
verus! {
broadcast use {le_lens, vstd::array::axiom_array_ext_equal, vstd::seq::group_seq_axioms};

impl RouteFlags {
    /// The flags byte.
    pub open(super) spec fn byte(self) -> u8 { self.0 }
    /// The flags with this byte.
    pub open(super) spec fn of(byte: u8) -> Self { RouteFlags(byte) }
    /// What every value is, since only this module can build one: no bit of the high nibble is set.
    #[verifier::type_invariant]
    pub open(super) spec fn low_nibble(self) -> bool { self.0 <= 0x0f }
}
pub broadcast proof fn flags_of(byte: u8) ensures (#[trigger] RouteFlags::of(byte)).byte() == byte {}
pub proof fn flags_eq(x: RouteFlags, y: RouteFlags) requires x.byte() == y.byte() ensures x == y {}

/// The 18 bytes of a header, as the table on `RoutingHeader` has them.
pub open spec fn header_bytes(h: RoutingHeader) -> Seq<u8> {
    spec_u16_to_le_bytes(ROUTING_MAGIC) + seq![h.ttl, h.hop_count, h.flags.byte(), h._reserved]
        + spec_u32_to_le_bytes(h.src_id) + spec_u64_to_le_bytes(h.dest_id)
}
/// The header in these bytes, if there is one: the magic, and then the fields in their places. The
/// high nibble of the flags is dropped.
pub open spec fn routing_header(b: Seq<u8>) -> Option<RoutingHeader> {
    if b.len() >= 18 && b.take(2) == spec_u16_to_le_bytes(ROUTING_MAGIC) {
        Some(RoutingHeader {
            dest_id: spec_u64_from_le_bytes(b.subrange(10, 18)),
            src_id: spec_u32_from_le_bytes(b.subrange(6, 10)),
            ttl: b[2],
            hop_count: b[3],
            flags: RouteFlags::of(b[4] & 0x0f),
            _reserved: b[5],
        })
    } else { None }
}
pub proof fn low_bits(v: u8) ensures v & 0x0f <= 0x0f, v <= 0x0f ==> v & 0x0f == v
{ assert(v & 0x0f <= 0x0f) by (bit_vector); assert(v <= 0x0f ==> v & 0x0f == v) by (bit_vector); }
/// Bytes that begin with those of a header are read as that header.
pub proof fn reads_back(h: RoutingHeader, b: Seq<u8>)
    requires starts(b, header_bytes(h)), h.flags.byte() <= 0x0f
    ensures routing_header(b) == Some(h), header_bytes(h).len() == 18
{
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
    let w = header_bytes(h);
    assert(w.len() == 18);
    assert forall|i: int| 0 <= i < 18 implies b[i] == w[i] by { assert(b.take(18)[i] == b[i]); }
    assert(b.take(2) =~= spec_u16_to_le_bytes(ROUTING_MAGIC));
    assert(b.subrange(6, 10) =~= spec_u32_to_le_bytes(h.src_id));
    assert(b.subrange(10, 18) =~= spec_u64_to_le_bytes(h.dest_id));
    low_bits(h.flags.byte());
    flags_eq(RouteFlags::of(b[4] & 0x0f), h.flags);
}

/// THEOREM. For every routing header that can be built, whatever its fields are, `from_bytes` and
/// `read_from` of what `to_bytes` or `write_to` gives, with any bytes after it, are that header in
/// every field, and `write_at` writes the same bytes. `read_from` leaves exactly the bytes after it.
fn header_round_trip(header: &RoutingHeader, after: &[u8]) -> (r: (Option<RoutingHeader>, Option<RoutingHeader>, Bytes))
    ensures r.0 == Some(*header), r.1 == Some(*header), crate::models::bytes_view(&r.2) == after@
{
    let flags = header.flags;
    proof { use_type_invariant(flags); }
    let mut packet = BytesMut::new();
    header.write_to(&mut packet);
    packet.put_slice(after);
    let mut packet = packet.freeze();
    let ghost whole = crate::models::bytes_view(&packet);
    proof {
        lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
        assert(whole =~= header_bytes(*header) + after@);
        assert(whole.take(18) =~= header_bytes(*header));
        reads_back(*header, whole);
        assert(header_bytes(*header).take(18) =~= header_bytes(*header));
        reads_back(*header, header_bytes(*header));
    }
    let bytes = header.to_bytes();
    let first = RoutingHeader::from_bytes(&bytes);
    let mut place = [0u8; ROUTING_HEADER_SIZE];
    header.write_at(&mut place);
    assert(place@ =~= bytes@);
    let second = RoutingHeader::read_from(&mut packet);
    assert(crate::models::bytes_view(&packet) =~= after@);
    (first, second, packet)
}

/// What one relay does with a packet: read the header, `forward` it, and write it back in place.
/// `false` if the packet goes no further.
fn relay(packet: &mut Vec<u8>) -> (sent: bool)
    ensures
        final(packet)@.len() == old(packet)@.len(),
        !sent ==> final(packet)@ == old(packet)@,
        sent <==> routing_header(old(packet)@) is Some && old(packet)@[2] > 0,
        sent ==> routing_header(final(packet)@) is Some && final(packet)@[2] == old(packet)@[2] - 1
            && final(packet)@.skip(5) == old(packet)@.skip(5)
            && final(packet)@[3] == (if old(packet)@[3] == 255 { 255int } else { old(packet)@[3] + 1 }),
{
    let Some(mut header) = RoutingHeader::from_bytes(packet) else { return false; };
    if !header.forward() { return false; }
    let flags = header.flags;
    proof { use_type_invariant(flags); }
    header.write_at(packet.as_mut_slice());
    proof {
        let (b, a) = (old(packet)@, packet@);
        lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
        let w = header_bytes(header);
        assert(w.len() == 18);
        assert(a == w + b.skip(18));
        assert(a.take(18) =~= w);
        reads_back(header, a);
        assert(spec_u32_to_le_bytes(header.src_id) == b.subrange(6, 10));
        assert(spec_u64_to_le_bytes(header.dest_id) == b.subrange(10, 18));
        assert(a.skip(5) =~= b.skip(5)) by {
            assert forall|i: int| 5 <= i < a.len() implies a[i] == b[i] by {
                if i < 6 { assert(w[5] == header._reserved); }
                else if i < 10 { assert(w[i] == spec_u32_to_le_bytes(header.src_id)[i - 6]); }
                else if i < 18 { assert(w[i] == spec_u64_to_le_bytes(header.dest_id)[i - 10]); }
            }
        }
    }
    true
}
/// THEOREM. Hand any packet to `relays` relays in turn, each of which reads the routing header, calls
/// `forward`, and passes the packet on only if that says so. If its header can be read at all, it is
/// passed on `min(relays, TTL)` times, so never more than 255; otherwise never. What arrives has a TTL
/// lower by one for each time, and the same bytes from byte 5 on: the reserved byte, source,
/// destination and the packet inside.
fn at_most_ttl_relays(packet: &mut Vec<u8>, relays: usize) -> (sent: usize)
    ensures
        final(packet)@.len() == old(packet)@.len(),
        routing_header(old(packet)@) is None ==> sent == 0,
        routing_header(old(packet)@) matches Some(h) ==> sent == (if relays <= h.ttl { relays as int } else { h.ttl as int })
            && final(packet)@[2] == h.ttl - sent && final(packet)@.skip(5) == old(packet)@.skip(5),
{
    let mut sent = 0;
    while sent < relays
        invariant
            sent <= relays, packet@.len() == old(packet)@.len(),
            routing_header(old(packet)@) is None ==> sent == 0 && packet@ == old(packet)@,
            routing_header(old(packet)@) matches Some(h) ==> routing_header(packet@) is Some && sent <= h.ttl
                && packet@[2] == h.ttl - sent && packet@.skip(5) == old(packet)@.skip(5),
        decreases relays - sent
    {
        if !relay(packet) { return sent; }
        sent += 1;
    }
    sent
}
}
