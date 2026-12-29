//! Net wire protocol definitions.
//!
//! This module defines the packet format for the Net L0 Transport Protocol (Net).
//! All packets use a fixed 68-byte header (8-byte aligned for natural u64 reads).

use bytes::{Buf, BufMut, Bytes, BytesMut};

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. See `../proof/README.md`.
#[cfg(verus_only)]
use vstd::prelude::*;
#[cfg(verus_only)]
#[path = "../proof/src/formats_protocol.rs"]
pub(crate) mod formats;
#[cfg(verus_only)]
use formats::*;

/// Magic bytes: "NE" (0x4E45)
#[cfg_attr(verus_only, verus_verify)]
pub const MAGIC: u16 = 0x4E45;

/// Current protocol version
#[cfg_attr(verus_only, verus_verify)]
pub const VERSION: u8 = 1;

/// Header size in bytes. The struct is `align(8)` for natural
/// u64 reads; `size_of::<NetHeader>()` rounds up to 72 to honour
/// that alignment, but only `HEADER_SIZE` bytes hit the wire.
#[cfg_attr(verus_only, verus_verify)]
pub const HEADER_SIZE: usize = 68;

/// Wire offset of the `payload_len` field. Exposed so the packet
/// builder can patch the length in-place after AEAD encryption
/// (which mutates `payload.len()`) without re-serialising the
/// whole header. Keep in lockstep with the field's position in
/// `NetHeader::to_bytes` / `from_bytes`.
#[cfg_attr(verus_only, verus_verify)]
pub const PAYLOAD_LEN_OFFSET: usize = 64;

/// Poly1305 authentication tag size
#[cfg_attr(verus_only, verus_verify)]
pub const TAG_SIZE: usize = 16;

/// ChaCha20-Poly1305 nonce size (counter-based)
#[cfg_attr(verus_only, verus_verify)]
pub const NONCE_SIZE: usize = 12;

/// Maximum packet size (fits in jumbo frame with headroom)
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_PACKET_SIZE: usize = 8192;

/// The largest datagram: a packet of the full size in every envelope a relay
/// may put it in. Receive buffers have this size. With only
/// [`MAX_PACKET_SIZE`], a relay cut a full packet short by its routing header.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_DATAGRAM_SIZE: usize = MAX_PACKET_SIZE
    + crate::route_codec::ROUTING_HEADER_SIZE
    + crate::route_hop::ROUTE_HOP_OVERHEAD;

/// Maximum payload size (packet - header - tag)
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_PAYLOAD_SIZE: usize = MAX_PACKET_SIZE - HEADER_SIZE - TAG_SIZE;

/// The largest single event any one packet can carry: the payload
/// cap minus the event frame's own 4-byte length prefix.
///
/// This is the size a producer is actually bounded by, and it is
/// stated here — beside the cap it derives from — because both ends
/// of every transport need the same number. A batch of events is
/// split across packets by the batching layer, and **one event is
/// split only by a fragmenting producer toward a peer that
/// reassembles**: the browser leaf (`net-mesh-leaf`'s `frame`
/// module) always, and the native stream sender for a peer that
/// advertises the reassembly capability. Every other receive path
/// reads into a [`MAX_PACKET_SIZE`] buffer and `NetHeader::validate`
/// refuses an over-cap `payload_len`, so an event above this bound
/// cannot arrive at a peer that does not reassemble — which is why
/// `MeshNode::send_on_stream` refuses it at the sender for such a
/// peer instead of returning `Ok` for bytes that will never be
/// delivered.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_EVENT_SIZE: usize = MAX_PAYLOAD_SIZE - EventFrame::LEN_SIZE;

/// Pieces one fragment group may carry.
///
/// `fragment_offset` is a `u16` **byte** offset, so the last piece
/// of a group can start no later than byte 65 535. Eight pieces of
/// [`MAX_EVENT_SIZE`] is the most whose start offsets are all
/// representable, and the compile-time assertion below pins that
/// rather than leaving it as an implicit truncation.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_FRAGMENTS_PER_GROUP: usize = 8;

/// The largest event a fragmenting producer may emit and a
/// reassembling receiver may rebuild.
///
/// One definition for both roles, for the same reason
/// [`MAX_EVENT_SIZE`] is one definition: the leaf fragments up to
/// exactly this bound and refuses above it, the native sender does
/// the same, and the native RTC ingress refuses a group that claims
/// more. Two derivations of this number could drift apart and turn
/// a refusal on one side into a truncation on the other.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_FRAGMENTED_EVENT_SIZE: usize = MAX_EVENT_SIZE * MAX_FRAGMENTS_PER_GROUP;

// The offsets a conformant producer emits must fit the wire field.
// A property of the two constants above, not of any input, so it is
// checked at compile time rather than asserted at runtime.
const _: () = assert!(MAX_EVENT_SIZE * (MAX_FRAGMENTS_PER_GROUP - 1) <= u16::MAX as usize);

/// `frag_flags` bit 0: this packet carries a piece of a payload
/// that did not fit one packet.
///
/// The field has always been on the wire and authenticated by
/// `aad()`; this is its interpretation, and it lives here — beside
/// the header that carries it — because both ends read it. A leaf
/// that fragments and a native ingress that reassembles must agree
/// on one definition, not two copies of the same bit.
pub const FRAG_FRAGMENTED: u8 = 0b0000_0001;

/// `frag_flags` bit 1: the **final** piece of its group, so
/// `fragment_offset + payload.len()` is the reassembled length.
/// Meaningless without [`FRAG_FRAGMENTED`].
pub const FRAG_LAST: u8 = 0b0000_0010;

/// Packet flags for protocol control.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(transparent)]
pub struct PacketFlags(u8);

#[cfg_attr(verus_only, verus_verify)]
impl PacketFlags {
    /// No flags set
    #[cfg_attr(verus_only, verus_spec(ensures Self::NONE.byte() == 0))]
    pub const NONE: Self = Self(0);
    /// Packet requires acknowledgment
    #[cfg_attr(verus_only, verus_spec(ensures Self::RELIABLE.byte() == 0b0000_0001))]
    pub const RELIABLE: Self = Self(0b0000_0001);
    /// This is a NACK/retransmit request
    #[cfg_attr(verus_only, verus_spec(ensures Self::NACK.byte() == 0b0000_0010))]
    pub const NACK: Self = Self(0b0000_0010);
    /// High priority (bypass normal queuing)
    #[cfg_attr(verus_only, verus_spec(ensures Self::PRIORITY.byte() == 0b0000_0100))]
    pub const PRIORITY: Self = Self(0b0000_0100);
    /// Final packet in batch
    #[cfg_attr(verus_only, verus_spec(ensures Self::FIN.byte() == 0b0000_1000))]
    pub const FIN: Self = Self(0b0000_1000);
    /// Handshake packet
    #[cfg_attr(verus_only, verus_spec(ensures Self::HANDSHAKE.byte() == 0b0001_0000))]
    pub const HANDSHAKE: Self = Self(0b0001_0000);
    /// Heartbeat/keepalive
    #[cfg_attr(verus_only, verus_spec(ensures Self::HEARTBEAT.byte() == 0b0010_0000))]
    pub const HEARTBEAT: Self = Self(0b0010_0000);
    /// **The reliable/fire-and-forget mode boundary.** This
    /// packet's `sequence` is the FIRST reliable sequence its
    /// sender put on this stream: every lower sequence was
    /// fire-and-forget and can never be retransmitted, every
    /// sequence from here on is reliable and must be received or
    /// NACKed.
    ///
    /// A stream's mode is monotonic — a channel's publish stream id
    /// is derived from the channel, so fire-and-forget and reliable
    /// producers share one id and the stronger contract wins — but
    /// *where* it became reliable is not something a receiver can
    /// count its way to. Inferring the boundary from arrivals
    /// ("eight higher sequences arrived, so the hole must have been
    /// fire-and-forget") acknowledges a sequence nobody received;
    /// waiting on it unconditionally strands the reliable suffix
    /// behind a fire-and-forget loss nothing can rebuild. So the
    /// sender states it, on the packet that establishes it.
    ///
    /// The signal cannot be permanently lost: it rides the first
    /// RELIABLE packet, so it is retransmitted until acknowledged.
    /// Until it arrives the receiver assumes the conservative
    /// boundary — its own cursor, so nothing is skipped — and NACKs
    /// the hole; the signal then raises the boundary and concedes
    /// what was actually fire-and-forget.
    #[cfg_attr(verus_only, verus_spec(ensures Self::MODE_BOUNDARY.byte() == 0b0100_0000))]
    pub const MODE_BOUNDARY: Self = Self(0b0100_0000);
    /// **May ride a lossy, unordered carrier.** Set by the sender only
    /// on the fire-and-forget data of a stream opened for it: a browser
    /// session then sends the packet on its unordered, zero-retransmit
    /// DataChannel ([`crate::carrier`]), where a loss never delays
    /// anything else. Ignored by receivers — it changes how a packet
    /// travels, not what it means — and never combined with a flag that
    /// needs delivery.
    #[cfg_attr(verus_only, verus_spec(ensures Self::LOSSY.byte() == 0b1000_0000))]
    pub const LOSSY: Self = Self(0b1000_0000);

    /// Create flags from raw bits
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r.byte() == bits))]
    pub const fn from_bits(bits: u8) -> Self {
        Self(bits)
    }

    /// Get raw bits
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.byte()))]
    pub const fn bits(self) -> u8 {
        self.0
    }

    /// Check if a flag is set
    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    /// Set a flag
    #[inline]
    pub const fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Clear a flag
    #[inline]
    pub const fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    /// Check if this is a handshake packet
    #[inline]
    pub const fn is_handshake(self) -> bool {
        self.contains(Self::HANDSHAKE)
    }

    /// Check if this is a heartbeat packet
    #[inline]
    pub const fn is_heartbeat(self) -> bool {
        self.contains(Self::HEARTBEAT)
    }

    /// Check if reliability is requested
    #[inline]
    pub const fn is_reliable(self) -> bool {
        self.contains(Self::RELIABLE)
    }

    /// Whether this packet declares its sequence to be its stream's
    /// reliable-mode boundary. See [`Self::MODE_BOUNDARY`].
    #[inline]
    pub const fn is_mode_boundary(self) -> bool {
        self.contains(Self::MODE_BOUNDARY)
    }

    /// Check if this is a NACK packet
    #[inline]
    pub const fn is_nack(self) -> bool {
        self.contains(Self::NACK)
    }
}

/// Net packet header - 68 bytes, 8-byte aligned.
///
/// Wire format:
/// ```text
///  0                   1                   2                   3
///  0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |         MAGIC (0x4E45)        |     VER       |     FLAGS     |  4
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |   PRIORITY    |    HOP_TTL    |   HOP_COUNT   |  FRAG_FLAGS   |  8
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |       SUBPROTOCOL_ID          |        CHANNEL_HASH           | 12
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                                                               |
/// +                         NONCE (12 bytes)                      + 24
/// |                                                               |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                       SESSION_ID (8 bytes)                    | 32
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                       STREAM_ID (8 bytes)                     | 40
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                       SEQUENCE (8 bytes)                      | 48
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                                                               |
/// +                      ORIGIN_HASH (8 bytes)                    + 56
/// |                                                               |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                       SUBNET_ID (4 bytes)                     | 60
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |       FRAGMENT_ID             |        FRAGMENT_OFFSET        | 64
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |       PAYLOAD_LEN             |        EVENT_COUNT            | 68
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// ```
///
/// `ORIGIN_HASH` precedes `SUBNET_ID` so the u64 sits at offset
/// 48 (naturally 8-aligned) — putting `SUBNET_ID` first would
/// force a 4-byte padding gap and grow the struct to 72 bytes.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy)]
#[repr(C, align(8))]
pub struct NetHeader {
    // — routing fast-path (0-11) —
    /// Magic: "NE" (0x4E45)
    pub magic: u16,
    /// Protocol version (1)
    pub version: u8,
    /// Flags (reliability, priority, etc.)
    pub flags: PacketFlags,
    /// Priority level (0 = lowest, 255 = highest)
    pub priority: u8,
    /// Maximum hops before packet is dropped
    pub hop_ttl: u8,
    /// Current hop count (incremented by forwarding nodes)
    pub hop_count: u8,
    /// Fragmentation flags
    pub frag_flags: u8,
    /// Subprotocol identifier for capability-aware routing
    pub subprotocol_id: u16,
    /// Truncated channel name hash for wire-speed filtering
    pub channel_hash: u16,

    // — crypto (12-23) —
    /// ChaCha20-Poly1305 nonce (12 bytes) - counter-based
    pub nonce: [u8; NONCE_SIZE],

    // — session (24-47) —
    /// Session identifier (from handshake)
    pub session_id: u64,
    /// Stream identifier (for multiplexing)
    pub stream_id: u64,
    /// Per-stream sequence number (monotonic)
    pub sequence: u64,

    // — mesh topology (48-63) —
    /// Full 64-bit blake2 hash of the origin node identity, matching
    /// `EntityKeypair::origin_hash()`. The reverse index
    /// (`mesh.rs::origin_hash_to_node`) maps this u64 to the
    /// publisher's `NodeId` — unambiguously, even under adversarial
    /// collision-grinding (~2^32 work per target).
    /// Declared before `subnet_id` so the u64 sits at a naturally
    /// 8-aligned offset.
    pub origin_hash: u64,
    /// Subnet identifier for gateway routing
    pub subnet_id: u32,
    /// Fragment group identifier
    pub fragment_id: u16,
    /// Byte offset within original packet
    pub fragment_offset: u16,

    // — payload (64-67) —
    /// Payload length (after encryption, before tag)
    pub payload_len: u16,
    /// Number of events in payload
    pub event_count: u16,
}

// Verify the in-memory size hasn't regressed past 72 bytes — the
// natural u64-aligned size with the current field set. `HEADER_SIZE`
// is the WIRE size (68 bytes, what to_bytes / from_bytes serialize);
// `align(8)` rounds the in-memory `size_of` up to a multiple of 8,
// so the assertion targets 72 directly rather than tying it to
// `HEADER_SIZE`.
const _: () = assert!(std::mem::size_of::<NetHeader>() == 72);

#[cfg_attr(verus_only, verus_verify)]
impl NetHeader {
    /// Create a new header with default values.
    ///
    /// New routing/mesh fields default to zero. Use the `with_*` methods
    /// to set them when needed.
    #[inline]
    pub fn new(
        session_id: u64,
        stream_id: u64,
        sequence: u64,
        nonce: [u8; NONCE_SIZE],
        payload_len: u16,
        event_count: u16,
        flags: PacketFlags,
    ) -> Self {
        Self {
            magic: MAGIC,
            version: VERSION,
            flags,
            priority: 0,
            hop_ttl: 0,
            hop_count: 0,
            frag_flags: 0,
            subprotocol_id: 0,
            channel_hash: 0,
            nonce,
            session_id,
            stream_id,
            sequence,
            subnet_id: 0,
            origin_hash: 0,
            fragment_id: 0,
            fragment_offset: 0,
            payload_len,
            event_count,
        }
    }

    /// Create a handshake header
    #[inline]
    pub fn handshake(payload_len: u16) -> Self {
        Self::new(
            0,
            0,
            0,
            [0u8; NONCE_SIZE],
            payload_len,
            0,
            PacketFlags::HANDSHAKE,
        )
    }

    /// Create a heartbeat header
    #[inline]
    pub fn heartbeat(session_id: u64) -> Self {
        Self::new(
            session_id,
            0,
            0,
            [0u8; NONCE_SIZE],
            0,
            0,
            PacketFlags::HEARTBEAT,
        )
    }

    /// Set priority level
    #[inline]
    pub fn with_priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }

    /// Set hop TTL and initial hop count
    #[inline]
    pub fn with_hops(mut self, ttl: u8) -> Self {
        self.hop_ttl = ttl;
        self.hop_count = 0;
        self
    }

    /// Set subprotocol identifier
    #[inline]
    pub fn with_subprotocol(mut self, id: u16) -> Self {
        self.subprotocol_id = id;
        self
    }

    /// Set channel hash
    #[inline]
    pub fn with_channel_hash(mut self, hash: u16) -> Self {
        self.channel_hash = hash;
        self
    }

    /// Set subnet identifier
    #[inline]
    pub fn with_subnet(mut self, subnet_id: u32) -> Self {
        self.subnet_id = subnet_id;
        self
    }

    /// Set origin node hash. Carries the full u64 from
    /// `EntityKeypair::origin_hash()`; the per-packet wire field
    /// matches the application-layer width.
    #[inline]
    pub fn with_origin(mut self, origin_hash: u64) -> Self {
        self.origin_hash = origin_hash;
        self
    }

    /// Set fragmentation fields
    #[inline]
    pub fn with_fragment(mut self, id: u16, offset: u16, flags: u8) -> Self {
        self.fragment_id = id;
        self.fragment_offset = offset;
        self.frag_flags = flags;
        self
    }

    /// Get AAD (Additional Authenticated Data) for AEAD construction.
    ///
    /// Authenticates all header fields except:
    /// - nonce (used as the AEAD IV)
    /// - hop_count (mutable in transit — incremented by forwarding nodes)
    ///
    /// This binds the encrypted payload to the immutable header fields, preventing
    /// an attacker from modifying any field without breaking AEAD verification.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == aad_bytes(*self)))]
    pub fn aad(&self) -> [u8; 56] {
        #[cfg(verus_only)]
        proof! { broadcast use crate::formats::le_lens; }
        let mut aad = [0u8; 56];
        // routing fast-path (hop_count excluded: mutable in transit)
        aad[0..2].copy_from_slice(&self.magic.to_le_bytes());
        aad[2] = self.version;
        aad[3] = self.flags.bits();
        aad[4] = self.priority;
        aad[5] = self.hop_ttl;
        // aad[6] = 0: hop_count excluded from AAD
        aad[7] = self.frag_flags;
        aad[8..10].copy_from_slice(&self.subprotocol_id.to_le_bytes());
        aad[10..12].copy_from_slice(&self.channel_hash.to_le_bytes());
        // session
        aad[12..20].copy_from_slice(&self.session_id.to_le_bytes());
        aad[20..28].copy_from_slice(&self.stream_id.to_le_bytes());
        aad[28..36].copy_from_slice(&self.sequence.to_le_bytes());
        // mesh topology — origin_hash before subnet_id to mirror
        // the in-memory layout (origin_hash sits at 8-aligned
        // offset 48; subnet_id follows at 56).
        aad[36..44].copy_from_slice(&self.origin_hash.to_le_bytes());
        aad[44..48].copy_from_slice(&self.subnet_id.to_le_bytes());
        aad[48..50].copy_from_slice(&self.fragment_id.to_le_bytes());
        aad[50..52].copy_from_slice(&self.fragment_offset.to_le_bytes());
        // payload metadata
        aad[52..54].copy_from_slice(&self.payload_len.to_le_bytes());
        aad[54..56].copy_from_slice(&self.event_count.to_le_bytes());
        #[cfg(verus_only)]
        proof! { assert(aad@ =~= aad_bytes(*self)); }
        aad
    }

    /// Serialize header to bytes
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == header_bytes(*self)))]
    pub fn to_bytes(&self) -> [u8; HEADER_SIZE] {
        let mut buf = [0u8; HEADER_SIZE];
        #[cfg(verus_only)]
        proof! { broadcast use crate::formats::le_lens; }
        let mut cursor = &mut buf[..];

        // routing fast-path
        cursor.put_u16_le(self.magic);
        cursor.put_u8(self.version);
        cursor.put_u8(self.flags.bits());
        cursor.put_u8(self.priority);
        cursor.put_u8(self.hop_ttl);
        cursor.put_u8(self.hop_count);
        cursor.put_u8(self.frag_flags);
        cursor.put_u16_le(self.subprotocol_id);
        cursor.put_u16_le(self.channel_hash);
        // crypto
        cursor.put_slice(&self.nonce);
        // session
        cursor.put_u64_le(self.session_id);
        cursor.put_u64_le(self.stream_id);
        cursor.put_u64_le(self.sequence);
        // mesh topology — origin_hash before subnet_id to match
        // the in-memory layout post-`WIRE_ORIGIN_HASH_64BIT`.
        cursor.put_u64_le(self.origin_hash);
        cursor.put_u32_le(self.subnet_id);
        cursor.put_u16_le(self.fragment_id);
        cursor.put_u16_le(self.fragment_offset);
        // payload
        cursor.put_u16_le(self.payload_len);
        cursor.put_u16_le(self.event_count);

        #[cfg(verus_only)]
        proof! { assert(buf@ =~= header_bytes(*self)); }
        buf
    }

    /// Parse header from bytes
    ///
    /// THEOREM. This reads a header from any bytes that are at least 68 and begin
    /// with the magic, and from no others. The header it gives is the one whose
    /// layout above those 68 bytes are. It does not panic. It does not look at the
    /// version, the lengths or the flags: that is for `validate`.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Some <==> data@.len() >= HEADER_SIZE && data@.take(2) == vstd::bytes::spec_u16_to_le_bytes(MAGIC),
        r matches Some(header) ==> header.magic == MAGIC && header_bytes(header) == data@.take(HEADER_SIZE as int),
    ))]
    pub fn from_bytes(data: &[u8]) -> Option<Self> {
        if data.len() < HEADER_SIZE {
            return None;
        }

        #[cfg(verus_only)]
        proof! { broadcast use crate::formats::le_lens; }
        let mut cursor = &data[..HEADER_SIZE];

        let magic = cursor.get_u16_le();
        #[cfg(verus_only)]
        proof! {
            vstd::bytes::lemma_auto_spec_u16_to_from_le_bytes();
            assert(data@.take(2) =~= vstd::bytes::spec_u16_to_le_bytes(magic));
        }
        if magic != MAGIC {
            return None;
        }

        let version = cursor.get_u8();
        let flags = PacketFlags::from_bits(cursor.get_u8());
        let priority = cursor.get_u8();
        let hop_ttl = cursor.get_u8();
        let hop_count = cursor.get_u8();
        let frag_flags = cursor.get_u8();
        let subprotocol_id = cursor.get_u16_le();
        let channel_hash = cursor.get_u16_le();

        let mut nonce = [0u8; NONCE_SIZE];
        cursor.copy_to_slice(&mut nonce);

        let session_id = cursor.get_u64_le();
        let stream_id = cursor.get_u64_le();
        let sequence = cursor.get_u64_le();

        let origin_hash = cursor.get_u64_le();
        let subnet_id = cursor.get_u32_le();
        let fragment_id = cursor.get_u16_le();
        let fragment_offset = cursor.get_u16_le();

        let payload_len = cursor.get_u16_le();
        let event_count = cursor.get_u16_le();

        let header = Self {
            magic,
            version,
            flags,
            priority,
            hop_ttl,
            hop_count,
            frag_flags,
            subprotocol_id,
            channel_hash,
            nonce,
            session_id,
            stream_id,
            sequence,
            subnet_id,
            origin_hash,
            fragment_id,
            fragment_offset,
            payload_len,
            event_count,
        };
        #[cfg(verus_only)]
        proof! { assert(header_bytes(header) =~= data@.take(68)); }
        Some(header)
    }

    /// Maximum events per packet. Each event needs at least a 4-byte length
    /// prefix, so this is bounded by MAX_PAYLOAD_SIZE / LEN_SIZE.
    pub const MAX_EVENTS_PER_PACKET: u16 = (MAX_PAYLOAD_SIZE / EventFrame::LEN_SIZE) as u16;

    /// Validate the header
    ///
    /// THEOREM. This accepts a header if and only if it has the magic and version 1,
    /// its payload with the tag and the header fits a packet, and it has no more
    /// events than such a payload has room for length prefixes.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r <==> self.magic == MAGIC && self.version == VERSION
            && HEADER_SIZE + self.payload_len + TAG_SIZE <= MAX_PACKET_SIZE
            && self.event_count <= (MAX_PACKET_SIZE - HEADER_SIZE - TAG_SIZE) / 4,
    ))]
    pub fn validate(&self) -> bool {
        self.magic == MAGIC
            && self.version == VERSION
            && (self.payload_len as usize) <= MAX_PAYLOAD_SIZE
            && self.event_count <= Self::MAX_EVENTS_PER_PACKET
    }
}

/// Event frame format for packing multiple events in a single packet.
///
/// Format: `[len: u32][data: [u8; len]]...`
///
/// Events are concatenated with 4-byte length prefixes. No additional framing.
#[cfg_attr(verus_only, verus_verify)]
pub struct EventFrame;

#[cfg_attr(verus_only, verus_verify)]
impl EventFrame {
    /// Size of the length prefix
    pub const LEN_SIZE: usize = 4;

    /// Write events to a buffer, returning the total bytes written.
    ///
    /// Panics if any event exceeds `u32::MAX` bytes. Under normal
    /// production paths every event is well below `MAX_PAYLOAD_SIZE`
    /// (~8 KiB), but without the assertion an event larger than 4 GiB
    /// would silently truncate the length prefix and corrupt the
    /// framed stream — a panic is far preferable to silent data
    /// corruption on a framing boundary.
    #[inline]
    #[expect(
        clippy::expect_used,
        reason = "events larger than u32::MAX (~4 GiB) are an invariant violation upstream — a panic on encode is better than a silent length-prefix truncation that would corrupt the framed stream"
    )]
    #[cfg_attr(verus_only, verus_spec(n =>
        requires all_fit(views(events@)),
        ensures
            crate::formats::bytes_mut_view(final(buf)) == crate::formats::bytes_mut_view(old(buf)) + frames(views(events@)),
            n == frames(views(events@)).len(),
    ))]
    pub fn write_events(events: &[Bytes], buf: &mut BytesMut) -> usize {
        #[cfg(verus_only)]
        proof! { broadcast use crate::formats::le_lens; }
        let start = buf.len();
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                all_fit(views(events@)), start == crate::formats::bytes_mut_view(old(buf)).len(),
                it.seq().len() == events@.len(), forall|i: int| 0 <= i < it.seq().len() ==> *#[trigger] it.seq()[i] == events@[i],
                crate::formats::bytes_mut_view(buf) == crate::formats::bytes_mut_view(old(buf)) + frames(views(events@.take(it.index()))),
        ))]
        for event in events {
            #[cfg(verus_only)]
            proof! { assert(views(events@)[it.index()].len() <= u32::MAX); }
            let len = u32::try_from(event.len())
                .expect("event length exceeds u32::MAX — cannot encode in 4-byte length prefix");
            buf.put_u32_le(len);
            buf.put_slice(event);
            #[cfg(verus_only)]
            proof! {
                let done = events@.take(it.index());
                assert(events@.take(it.index() + 1) =~= done.push(*event));
                views_push(done, *event);
                frames_push(views(done), crate::models::bytes_view(event));
                assert(crate::formats::bytes_mut_view(buf) =~= crate::formats::bytes_mut_view(old(buf)) + frames(views(events@.take(it.index() + 1))));
            }
        }
        #[cfg(verus_only)]
        proof! { assert(events@.take(events@.len() as int) =~= events@); }
        buf.len() - start
    }

    /// Read events from a buffer
    ///
    /// THEOREM. This gives the events whose frames `data` begins with, in order: `count`
    /// of them, or fewer if what follows them does not begin with a whole frame. It does
    /// not panic, for any bytes and any count.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r@.len() <= count, all_fit(views(r@)),
        crate::formats::starts(crate::models::bytes_view(&data), frames(views(r@))),
        r@.len() < count ==> !has_frame(crate::models::bytes_view(&data).skip(frames(views(r@)).len() as int)),
    ))]
    pub fn read_events(mut data: Bytes, count: u16) -> Vec<Bytes> {
        #[cfg(verus_only)]
        proof! { broadcast use crate::formats::le_lens; }
        // Cap pre-allocation to what the data can actually hold
        let max_events = data.remaining() / Self::LEN_SIZE;
        let mut events = Vec::with_capacity((count as usize).min(max_events));

        #[cfg(verus_only)]
        proof_decl! {
            let ghost whole = crate::models::bytes_view(&data);
            assert(whole.take(0) =~= Seq::<u8>::empty());
            assert(whole =~= Seq::<u8>::empty() + whole);
        }
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                all_fit(views(events@)), crate::formats::starts(whole, frames(views(events@))),
            invariant_except_break
                events@.len() == it.index(), it.index() <= count,
                whole == frames(views(events@)) + crate::models::bytes_view(&data),
            ensures
                events@.len() <= count,
                events@.len() < count ==> !has_frame(whole.skip(frames(views(events@)).len() as int)),
        ))]
        for _ in 0..count {
            #[cfg(verus_only)]
            proof_decl! {
                let ghost left = crate::models::bytes_view(&data);
                let ghost done = events@;
                assert(whole.skip(frames(views(done)).len() as int) =~= left);
            }
            if data.remaining() < Self::LEN_SIZE {
                break;
            }

            let len = data.get_u32_le() as usize;
            #[cfg(verus_only)]
            proof! {
                vstd::bytes::lemma_auto_spec_u32_to_from_le_bytes();
                assert(left.take(4) =~= vstd::bytes::spec_u32_to_le_bytes(len as u32));
            }
            if data.remaining() < len {
                break;
            }

            events.push(data.split_to(len));
            #[cfg(verus_only)]
            proof! {
                let e = events@.last();
                assert(events@ =~= done.push(e));
                views_push(done, e);
                frames_push(views(done), crate::models::bytes_view(&e));
                assert(whole =~= frames(views(events@)) + crate::models::bytes_view(&data));
                assert(whole.take(frames(views(events@)).len() as int) =~= frames(views(events@)));
            }
        }

        events
    }

    /// Calculate total size for events
    #[inline]
    #[cfg_attr(verus_only, verus_spec(n =>
        requires frames(views(events@)).len() <= usize::MAX,
        ensures n == frames(views(events@)).len(),
    ))]
    pub fn calculate_size(events: &[Bytes]) -> usize {
        #[cfg(verus_only)]
        proof! {
            assert forall|i: int| #![trigger events@[i]] 0 <= i < events@.len() implies 4 + crate::models::bytes_view(&events@[i]).len() <= usize::MAX by {
                frame_sizes(views(events@), i);
            }
        }
        let sizes = events.iter().map(
            #[cfg_attr(verus_only, verus_spec(n: usize =>
                requires 4 + crate::models::bytes_view(e).len() <= usize::MAX,
                ensures n == 4 + crate::models::bytes_view(e).len(),
            ))]
            |e: &Bytes| Self::LEN_SIZE + e.len(),
        );
        #[cfg(verus_only)]
        proof! {
            sizes_add_up(
                vstd::std_specs::iter::IteratorSpec::remaining(&sizes),
                vstd::std_specs::iter::IteratorSpec::produces(&sizes),
                views(events@),
            );
        }
        sizes.sum()
    }
}

/// NACK payload for reliable streams.
///
/// A NACK is sent by the receiver when there is at least one gap in the
/// received-sequence range. It tells the sender:
///
/// - `next_expected`: the next sequence the receiver is waiting for.
///   By construction, this sequence is missing (otherwise the receiver
///   would have advanced past it).
/// - `missing_bitmap`: bit `i` set iff sequence `next_expected + 1 + i`
///   is missing (up to 64 future sequences).
#[cfg_attr(verus_only, verus_verify)]
pub struct NackPayload {
    /// Next sequence the receiver expects. All seqs `< next_expected`
    /// have been received contiguously.
    pub next_expected: u64,
    /// Bitmap of missing sequences after `next_expected`.
    pub missing_bitmap: u64,
}

impl std::fmt::Debug for NackPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NackPayload")
            .field("next_expected", &self.next_expected)
            .field(
                "missing_bitmap",
                &format_args!("{:#b}", self.missing_bitmap),
            )
            .finish()
    }
}

impl Clone for NackPayload {
    fn clone(&self) -> Self {
        *self
    }
}

impl Copy for NackPayload {}

#[cfg_attr(verus_only, verus_verify)]
impl NackPayload {
    /// Size of NACK payload
    pub const SIZE: usize = 16;

    /// Serialize to bytes
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == self.wire()))]
    pub fn to_bytes(&self) -> [u8; Self::SIZE] {
        #[cfg(verus_only)]
        proof! { broadcast use crate::formats::le_lens; }
        let mut buf = [0u8; Self::SIZE];
        buf[0..8].copy_from_slice(&self.next_expected.to_le_bytes());
        buf[8..16].copy_from_slice(&self.missing_bitmap.to_le_bytes());
        #[cfg(verus_only)]
        proof! { assert(buf@ =~= self.wire()); }
        buf
    }

    /// Parse from bytes. Rejects buffers whose length is anything other
    /// than exactly [`Self::SIZE`] so trailing garbage isn't silently
    /// accepted.
    ///
    /// THEOREM. This accepts any 16 bytes and no others, and gives the payload whose
    /// two little-endian integers they are. It does not panic.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Some <==> data@.len() == 16,
        r matches Some(nack) ==> nack.wire() == data@,
    ))]
    pub fn from_bytes(data: &[u8]) -> Option<Self> {
        if data.len() != Self::SIZE {
            return None;
        }

        #[cfg(verus_only)]
        proof! { crate::formats::slice_to_array::<8>(); }
        let next_expected = u64::from_le_bytes(data[0..8].try_into().ok()?);
        let missing_bitmap = u64::from_le_bytes(data[8..16].try_into().ok()?);
        #[cfg(verus_only)]
        proof! {
            vstd::bytes::lemma_auto_spec_u64_to_from_le_bytes();
            assert((NackPayload { next_expected, missing_bitmap }).wire() =~= data@);
        }

        Some(Self {
            next_expected,
            missing_bitmap,
        })
    }

    /// Get missing sequence numbers.
    ///
    /// Emits `next_expected` (always missing by construction when a NACK
    /// is sent), followed by every future seq whose bit is set in the
    /// missing bitmap.
    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub fn missing_sequences(&self) -> impl Iterator<Item = u64> + '_ {
        crate::reliability::nack::Missing::new(self.next_expected, self.missing_bitmap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_header_size() {
        // Wire size — what `to_bytes` serializes and `from_bytes`
        // expects on the input slice.
        assert_eq!(HEADER_SIZE, 68);
        // In-memory size — `align(8)` rounds the natural 68-byte
        // field layout up to a multiple of 8.
        assert_eq!(std::mem::size_of::<NetHeader>(), 72);
    }

    #[test]
    fn test_header_roundtrip() {
        let nonce = [0x42u8; NONCE_SIZE];
        let header = NetHeader::new(
            0x1234567890ABCDEF,
            0xFEDCBA0987654321,
            42,
            nonce,
            1024,
            10,
            PacketFlags::RELIABLE,
        )
        .with_priority(7)
        .with_hops(32)
        .with_subprotocol(0x0100)
        .with_channel_hash(0xABCD)
        .with_subnet(0x12345678)
        .with_origin(0xDEADBEEF)
        .with_fragment(1, 512, 0x01);

        let bytes = header.to_bytes();
        let parsed = NetHeader::from_bytes(&bytes).unwrap();

        assert_eq!(parsed.magic, MAGIC);
        assert_eq!(parsed.version, VERSION);
        assert_eq!(parsed.flags, PacketFlags::RELIABLE);
        assert_eq!(parsed.priority, 7);
        assert_eq!(parsed.hop_ttl, 32);
        assert_eq!(parsed.hop_count, 0);
        assert_eq!(parsed.frag_flags, 0x01);
        assert_eq!(parsed.subprotocol_id, 0x0100);
        assert_eq!(parsed.channel_hash, 0xABCD);
        assert_eq!(parsed.nonce, nonce);
        assert_eq!(parsed.session_id, 0x1234567890ABCDEF);
        assert_eq!(parsed.stream_id, 0xFEDCBA0987654321);
        assert_eq!(parsed.sequence, 42);
        assert_eq!(parsed.subnet_id, 0x12345678);
        assert_eq!(parsed.origin_hash, 0xDEADBEEF);
        assert_eq!(parsed.fragment_id, 1);
        assert_eq!(parsed.fragment_offset, 512);
        assert_eq!(parsed.payload_len, 1024);
        assert_eq!(parsed.event_count, 10);
    }

    #[test]
    fn origin_hash_preserves_high_bits_across_wire_roundtrip() {
        // Regression for the `WIRE_ORIGIN_HASH_64BIT` cutover.
        // The pre-cutover wire field was u32, so the high 32 bits
        // of `EntityId::origin_hash()` were silently truncated on
        // every packet. Pin that a hash with bits set above 2^32
        // survives serialize → deserialize intact.
        const HIGH_BITS_HASH: u64 = 0xCAFEBABE_DEADBEEF;
        debug_assert!(
            HIGH_BITS_HASH > u32::MAX as u64,
            "test hash must exercise the high 32 bits"
        );

        let header = NetHeader::new(
            0xAAAA_BBBB_CCCC_DDDD,
            0,
            1,
            [0u8; NONCE_SIZE],
            64,
            1,
            PacketFlags::NONE,
        )
        .with_origin(HIGH_BITS_HASH);
        assert_eq!(header.origin_hash, HIGH_BITS_HASH);

        let bytes = header.to_bytes();
        let parsed = NetHeader::from_bytes(&bytes).expect("parse");
        assert_eq!(parsed.origin_hash, HIGH_BITS_HASH);

        // The AAD covers origin_hash (offsets 36..44 post-cutover); a
        // single bit flipped anywhere in the 8-byte slice must change
        // the AAD output — proves the field is fully authenticated,
        // not just the low 32 bits.
        let aad_full = header.aad();
        let mut tampered = header;
        tampered.origin_hash ^= 1u64 << 33; // bit only present in the high half
        let aad_tampered = tampered.aad();
        assert_ne!(
            aad_full, aad_tampered,
            "AAD must authenticate all 64 bits of origin_hash"
        );
    }

    #[test]
    fn header_validation_field_isolation() {
        // Adversarial pair: two `origin_hash` values whose low 32
        // bits collide (`u32::MAX & both = 0xDEADBEEF`) but whose
        // full u64 values differ. Pre-cutover the wire would have
        // collapsed both to the same routing key; post-cutover the
        // distinct high bits survive and the receiver sees the
        // correct full value.
        const LOW_COMMON: u32 = 0xDEAD_BEEF;
        let a: u64 = LOW_COMMON as u64;
        let b: u64 = (0x4242_4242u64 << 32) | (LOW_COMMON as u64);
        assert_eq!(a as u32, b as u32);
        assert_ne!(a, b);

        let mk = |h: u64| -> NetHeader {
            NetHeader::new(1, 0, 1, [0u8; NONCE_SIZE], 0, 0, PacketFlags::NONE).with_origin(h)
        };
        let ha = NetHeader::from_bytes(&mk(a).to_bytes()).unwrap();
        let hb = NetHeader::from_bytes(&mk(b).to_bytes()).unwrap();
        assert_ne!(
            ha.origin_hash, hb.origin_hash,
            "low-32-bit collision must not collapse on the wire"
        );
    }

    #[test]
    fn test_header_validation() {
        let header = NetHeader::new(0, 0, 0, [0u8; NONCE_SIZE], 1024, 0, PacketFlags::NONE);
        assert!(header.validate());

        // Invalid magic
        let mut bytes = header.to_bytes();
        bytes[0] = 0xFF;
        let invalid = NetHeader::from_bytes(&bytes);
        assert!(invalid.is_none());
    }

    #[test]
    fn test_packet_flags() {
        let flags = PacketFlags::NONE
            .with(PacketFlags::RELIABLE)
            .with(PacketFlags::PRIORITY);

        assert!(flags.is_reliable());
        assert!(flags.contains(PacketFlags::PRIORITY));
        assert!(!flags.is_handshake());

        let cleared = flags.without(PacketFlags::RELIABLE);
        assert!(!cleared.is_reliable());
        assert!(cleared.contains(PacketFlags::PRIORITY));
    }

    #[test]
    fn test_aad() {
        let header = NetHeader::new(
            0x1234567890ABCDEF,
            0xFEDCBA0987654321,
            42,
            [0u8; NONCE_SIZE],
            1024,
            10,
            PacketFlags::RELIABLE,
        )
        .with_priority(5)
        .with_subnet(0x42);

        let aad = header.aad();
        assert_eq!(aad.len(), 56);

        // Verify magic
        assert_eq!(u16::from_le_bytes([aad[0], aad[1]]), MAGIC);
        // Verify version
        assert_eq!(aad[2], VERSION);
        // Verify flags
        assert_eq!(aad[3], PacketFlags::RELIABLE.bits());
        // Verify priority
        assert_eq!(aad[4], 5);
    }

    #[test]
    fn test_event_frame_roundtrip() {
        let events = vec![
            Bytes::from_static(b"event1"),
            Bytes::from_static(b"event2"),
            Bytes::from_static(b"event3"),
        ];

        let mut buf = BytesMut::with_capacity(256);
        let size = EventFrame::write_events(&events, &mut buf);

        assert_eq!(size, 3 * 4 + 6 + 6 + 6); // 3 length prefixes + event data

        let parsed = EventFrame::read_events(buf.freeze(), 3);
        assert_eq!(parsed.len(), 3);
        assert_eq!(&parsed[0][..], b"event1");
        assert_eq!(&parsed[1][..], b"event2");
        assert_eq!(&parsed[2][..], b"event3");
    }

    /// Regression: `write_events` used to write the length prefix as
    /// `event.len() as u32`, which silently truncates for events
    /// larger than `u32::MAX`. On 64-bit platforms this could corrupt
    /// the framed stream. The write site now panics rather than
    /// writing a truncated length, so a bug anywhere upstream that
    /// bypasses the payload-size cap surfaces loudly instead of as
    /// silent data corruption.
    ///
    /// We cannot actually allocate a 4GiB event in a unit test, but
    /// we can verify the guard path compiles and is wired up by
    /// asserting the normal path still succeeds — the oversize branch
    /// is exercised by the `expect` in `write_events`.
    #[test]
    fn test_event_frame_length_prefix_fits_u32() {
        // A 64KB event is well under u32::MAX and must write fine.
        let big = Bytes::from(vec![0xABu8; 64 * 1024]);
        let events = vec![big.clone()];
        let mut buf = BytesMut::with_capacity(64 * 1024 + 8);
        let size = EventFrame::write_events(&events, &mut buf);
        assert_eq!(size, EventFrame::LEN_SIZE + big.len());
        // Verify the length prefix actually encodes the full length —
        // catches any future accidental re-truncation.
        let prefix = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        assert_eq!(prefix as usize, big.len());
    }

    #[test]
    fn test_nack_payload_roundtrip() {
        // With `next_expected = 100` and bits 0,2,5,7 set, the missing
        // sequences are: 100 (always, implicit) plus 101, 103, 106, 108.
        let nack = NackPayload {
            next_expected: 100,
            missing_bitmap: 0b1010_0101,
        };

        let bytes = nack.to_bytes();
        let parsed = NackPayload::from_bytes(&bytes).unwrap();

        assert_eq!(parsed.next_expected, 100);
        assert_eq!(parsed.missing_bitmap, 0b1010_0101);

        let missing: Vec<_> = parsed.missing_sequences().collect();
        assert_eq!(missing, vec![100, 101, 103, 106, 108]);
    }

    #[test]
    fn test_nack_payload_rejects_trailing_bytes() {
        // Regression: from_bytes used `< SIZE` so trailing garbage was
        // silently accepted. Now we require exactly SIZE bytes.
        let nack = NackPayload {
            next_expected: 1,
            missing_bitmap: 0b10,
        };
        let mut bytes = nack.to_bytes().to_vec();
        bytes.push(0xFF); // one byte of trailing garbage

        assert!(
            NackPayload::from_bytes(&bytes).is_none(),
            "NackPayload::from_bytes must reject buffers longer than SIZE"
        );
    }

    #[test]
    fn test_validate_rejects_excessive_event_count() {
        let header = NetHeader::new(0, 0, 0, [0u8; NONCE_SIZE], 100, 10, PacketFlags::NONE);
        assert!(header.validate());

        // event_count exceeding MAX_EVENTS_PER_PACKET must be rejected
        let header = NetHeader::new(
            0,
            0,
            0,
            [0u8; NONCE_SIZE],
            100,
            NetHeader::MAX_EVENTS_PER_PACKET + 1,
            PacketFlags::NONE,
        );
        assert!(!header.validate());
    }

    #[test]
    fn test_read_events_caps_allocation() {
        // Attacker-controlled count=65535 with tiny payload should not
        // allocate 65535 slots
        let data = Bytes::from_static(b"");
        let events = EventFrame::read_events(data, u16::MAX);
        assert!(events.is_empty());
        assert!(events.capacity() <= 1);
    }

    // ---- Regression tests for Cubic AI findings ----

    #[test]
    fn test_regression_hop_count_excluded_from_aad() {
        // Regression: hop_count was included in AAD, but forwarding nodes
        // increment it in transit. Including it would break AEAD verification
        // on multi-hop paths.
        let header1 = NetHeader::new(
            0x1234,
            0x5678,
            42,
            [0u8; NONCE_SIZE],
            100,
            5,
            PacketFlags::NONE,
        );
        let mut header2 = header1;
        header2.hop_count = 99; // forwarding node incremented hop_count

        assert_eq!(
            header1.aad(),
            header2.aad(),
            "AAD must be identical regardless of hop_count (mutable in transit)"
        );
    }
}
