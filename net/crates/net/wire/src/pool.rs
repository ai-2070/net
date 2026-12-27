//! Zero-allocation packet pool and builder.
//!
//! This module provides pre-allocated buffers for packet construction
//! to avoid heap allocations on the hot path.

use crate::atomic64::AtomicU64;
use bytes::{Bytes, BytesMut};
use crossbeam_queue::ArrayQueue;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::crypto::{session_prefix_from_id, PacketCipher};
use crate::protocol::{
    EventFrame, NetHeader, PacketFlags, HEADER_SIZE, MAX_PAYLOAD_SIZE, NONCE_SIZE,
    PAYLOAD_LEN_OFFSET,
};

/// Initial capacity of a builder's packet buffer.
///
/// Built packets are split off this buffer (`split().freeze()`), so one
/// allocation serves several packets, and a packet a retransmit queue
/// holds keeps that allocation alive. A full packet (`crate::protocol::MAX_PACKET_SIZE`)
/// by default; under `compact-buffers` (firmware) one Ethernet MTU, so
/// a device pins 1.5 KiB per held packet instead of 8 KiB. Either way
/// the buffer grows when a packet needs more.
#[cfg(not(feature = "compact-buffers"))]
const PACKET_BUFFER_CAPACITY: usize = crate::protocol::MAX_PACKET_SIZE;
#[cfg(feature = "compact-buffers")]
const PACKET_BUFFER_CAPACITY: usize = 1_536;

/// Pre-allocated packet builder using counter-based nonces for zero-allocation
/// packet construction.
pub struct PacketBuilder {
    /// Scratch for the heartbeat's detached tag, the only builder
    /// path that uses it; it grows on first use rather than reserving
    /// a full payload per builder.
    payload: BytesMut,
    /// Fast cipher with counter-based nonces
    cipher: PacketCipher,
    /// Scratch buffer for packet assembly
    packet: BytesMut,
    /// Session ID for this builder
    session_id: u64,
    /// Origin hash from entity identity (0 if no identity configured)
    origin_hash: u64,
    /// Channel hash stamped on every packet this builder builds (0 when
    /// the packet belongs to no channel).
    ///
    /// Sticky across `build*` calls while one producer holds the builder,
    /// but **reset whenever the builder enters or leaves a pool**
    /// ([`Self::reset_routing`]). BUG_AUDIT_2026_11_14 WIRE-09: it used
    /// to survive release/acquire, so a builder that last served a
    /// channel publish stamped that channel's hash on the next, unrelated
    /// `send_on_stream` packet, and the receiver's channel dispatcher
    /// took the packet instead of the stream sink.
    channel_hash: u16,
    /// **One-shot** fragment stamp for the next `build*` call:
    /// `(fragment_id, fragment_offset, frag_flags)`.
    ///
    /// Unlike `origin_hash` / `channel_hash`, which stay set while one
    /// producer holds the builder, this is cleared by every `build*`
    /// call. A fragment stamp describes ONE packet's position in ONE
    /// group; leaving it sticky on a pooled builder would silently
    /// mark the next unrelated packet as a fragment of a group that
    /// no longer exists, and `aad()` authenticates the field, so the
    /// receiver could not tell the difference from a legitimate one.
    ///
    /// Added in Stage 5 for the browser leaf's fragmentation path
    /// (`net-mesh-leaf`'s `frame` module is the only reader of
    /// `frag_flags` in the tree). Default `(0, 0, 0)` reproduces the
    /// pre-Stage-5 header byte for byte.
    fragment: (u16, u16, u8),
}

impl PacketBuilder {
    /// Create a new packet builder.
    ///
    /// Formerly `pub(crate)`: the crate split makes the visibility
    /// ceiling unrepresentable, so the `heartbeat_api_drift_check`
    /// tripwire in the core (which enumerates the approved call
    /// sites in `mesh.rs` / `mod.rs`) is now the whole enforcement.
    /// Every legitimate caller is inside
    /// `adapter/net/` or in this crate. Demoted as part of the
    /// heartbeat-unification pass — see
    /// `docs/internal/plans/HEARTBEAT_UNIFICATION_PLAN.md` — to
    /// prevent a caller from substituting `&[0u8; 32]` for the
    /// session's real TX key, which would produce AEAD-tagged
    /// heartbeats whose tag the receiver could never verify against
    /// the session's actual key. Heartbeats now go through
    /// [`NetSession::build_heartbeat`](crate::session::NetSession::build_heartbeat);
    /// data-path packets go
    /// through the pool. No external caller should be constructing
    /// raw-key builders.
    pub fn new(key: &[u8; 32], session_id: u64) -> Self {
        Self {
            payload: BytesMut::new(),
            cipher: PacketCipher::new(key, session_id),
            packet: BytesMut::with_capacity(PACKET_BUFFER_CAPACITY),
            session_id,
            origin_hash: 0,
            channel_hash: 0,
            fragment: (0, 0, 0),
        }
    }

    /// Create a new packet builder with origin identity
    pub fn with_origin(key: &[u8; 32], session_id: u64, origin_hash: u64) -> Self {
        Self {
            payload: BytesMut::new(),
            cipher: PacketCipher::new(key, session_id),
            packet: BytesMut::with_capacity(PACKET_BUFFER_CAPACITY),
            session_id,
            origin_hash,
            channel_hash: 0,
            fragment: (0, 0, 0),
        }
    }

    /// Create a packet builder that shares a TX counter with other builders.
    ///
    /// All builders sharing the same counter atomically increment it,
    /// preventing nonce reuse when multiple builders encrypt with the
    /// same key (e.g., in a `PacketPool` or `ThreadLocalPool`).
    pub fn with_shared_counter(
        key: &[u8; 32],
        session_id: u64,
        origin_hash: u64,
        tx_counter: Arc<AtomicU64>,
    ) -> Self {
        Self {
            payload: BytesMut::new(),
            cipher: PacketCipher::with_shared_tx_counter(key, session_id, tx_counter),
            packet: BytesMut::with_capacity(PACKET_BUFFER_CAPACITY),
            session_id,
            origin_hash,
            channel_hash: 0,
            fragment: (0, 0, 0),
        }
    }

    /// Update the encryption key and session ID
    pub fn set_key(&mut self, key: &[u8; 32], session_id: u64) {
        self.cipher = PacketCipher::new(key, session_id);
        self.session_id = session_id;
    }

    /// Update the encryption key, session ID, and shared counter
    pub fn set_key_shared(&mut self, key: &[u8; 32], session_id: u64, tx_counter: Arc<AtomicU64>) {
        self.cipher = PacketCipher::with_shared_tx_counter(key, session_id, tx_counter);
        self.session_id = session_id;
    }

    /// Set the origin hash
    pub fn set_origin_hash(&mut self, origin_hash: u64) {
        self.origin_hash = origin_hash;
    }

    /// Set the channel hash for outgoing packets
    pub fn set_channel_hash(&mut self, channel_hash: u16) {
        self.channel_hash = channel_hash;
    }

    /// Clear the per-packet routing stamps (channel hash and any pending
    /// fragment stamp), so the next producer starts from a builder that
    /// routes like a fresh one (BUG_AUDIT_2026_11_14 WIRE-09). Called when
    /// a builder goes back to [`PacketPool`] (`PooledBuilder`'s drop; its
    /// `get` hands out only builders that came back that way, or new ones)
    /// and on both `ThreadLocalPool::acquire` and
    /// `ThreadLocalPool::release`.
    #[inline]
    pub fn reset_routing(&mut self) {
        self.channel_hash = 0;
        self.fragment = (0, 0, 0);
    }

    /// Stamp the fragment fields on the **next** `build` /
    /// `build_subprotocol` call, which then clears them.
    ///
    /// `flags` is `frag_flags`; `net-mesh-leaf`'s `frame` module
    /// defines the bits. One-shot by design — see the `fragment`
    /// field's comment for why sticky would be a correctness bug
    /// rather than a convenience.
    pub fn set_fragment(&mut self, fragment_id: u16, fragment_offset: u16, flags: u8) {
        self.fragment = (fragment_id, fragment_offset, flags);
    }

    /// Consume the one-shot fragment stamp.
    #[inline]
    fn take_fragment(&mut self) -> (u16, u16, u8) {
        core::mem::take(&mut self.fragment)
    }

    /// Build a packet from events using counter-based encryption.
    ///
    /// This method:
    /// 1. Writes events to the payload buffer with length prefixes
    /// 2. Serializes the header once, derives AAD from the serialized bytes
    /// 3. Encrypts the payload in-place using counter-based nonce
    /// 4. Patches nonce and payload_len into the serialized header
    /// 5. Assembles the final packet
    ///
    /// Returns the complete packet as `Bytes`.
    ///
    /// # Panics
    ///
    /// Panics if `events.len() > NetHeader::MAX_EVENTS_PER_PACKET`.
    /// Pre-fix this performed `events.len() as u16` and
    /// silently wrapped on overflow. A caller passing `>65 535`
    /// events stored `len % 65 536` in the wire `event_count`
    /// field; the receiver mis-parsed the payload because the
    /// stored count no longer matched the encoded frames. Worse,
    /// a wrapped value below the receiver's `MAX_EVENTS_PER_PACKET`
    /// cap (e.g. caller passed 67 562 → wrapped 32 026, which is
    /// `> 2027` → noisy reject; but caller passed 65 537 → wrapped
    /// 1, which is `<= 2027` → silent corruption). The batching
    /// layer above must already enforce the cap; this is a
    /// defense-in-depth `panic!` so a missed cap surfaces
    /// immediately instead of silently corrupting frames.
    #[inline]
    pub fn build(
        &mut self,
        stream_id: u64,
        sequence: u64,
        events: &[Bytes],
        flags: PacketFlags,
    ) -> Bytes {
        assert!(
            events.len() <= NetHeader::MAX_EVENTS_PER_PACKET as usize,
            "PacketBuilder::build called with {} events; \
             MAX_EVENTS_PER_PACKET is {}. The batching layer must \
             split before calling build().",
            events.len(),
            NetHeader::MAX_EVENTS_PER_PACKET,
        );

        // PERF_AUDIT §2.6 — frame events directly into the packet
        // buffer at `HEADER_SIZE` offset (rather than into a
        // separate `payload` scratch, then memcpy the full
        // encrypted payload across after the header). Reserves
        // HEADER_SIZE placeholder bytes up front so events land at
        // their final wire offset; the header is patched into the
        // placeholder after encryption supplies the nonce counter
        // and final payload length. Eliminates one ~payload-sized
        // memcpy per TX.
        self.packet.clear();
        self.packet.resize(HEADER_SIZE, 0);
        let fragment = self.take_fragment();

        // Append event frames after the header placeholder. The
        // payload-region length tracked below excludes HEADER_SIZE.
        EventFrame::write_events(events, &mut self.packet);
        let plaintext_len = self.packet.len() - HEADER_SIZE;

        // Build and serialize header once (nonce is placeholder,
        // will be patched). The wire payload_len field stores the
        // ciphertext-only length, which equals `plaintext_len` —
        // the 16-byte tag isn't counted (see comment below). For
        // the AAD-providing call, the plaintext length is the
        // value used by both ends of the channel.
        let header = NetHeader::new(
            self.session_id,
            stream_id,
            sequence,
            [0u8; NONCE_SIZE],
            plaintext_len as u16,
            events.len() as u16,
            flags,
        )
        .with_origin(self.origin_hash)
        .with_channel_hash(self.channel_hash)
        .with_fragment(fragment.0, fragment.1, fragment.2);
        let aad = header.aad();
        let mut header_bytes = header.to_bytes();

        // Encrypt the in-place payload region. ChaCha20-Poly1305
        // encryption cannot fail with valid inputs — an error
        // here indicates memory corruption or a cipher library bug,
        // or a session that has used up its packet counters (nearly
        // 2^64), which must not go out under a counter used before.
        let (counter, tag) = match self
            .cipher
            .encrypt_in_place_detached(&aad, &mut self.packet[HEADER_SIZE..])
        {
            Ok(out) => out,
            Err(e) => panic!(
                "BUG: ChaCha20-Poly1305 encryption failed (session={:016x}, payload_len={}): {}",
                self.session_id, plaintext_len, e
            ),
        };
        // Append the detached 16-byte auth tag in place — same
        // wire shape as the prior path, just without the
        // intermediate scratch buffer.
        self.packet.extend_from_slice(&tag);

        // Patch nonce into the in-buffer header (bytes 12..24).
        // The 4-byte prefix must be derived the same way the
        // cipher does (`session_prefix_from_id`); a divergence
        // would make the receiver reconstruct a different nonce
        // and AEAD verification would fail.
        header_bytes[12..16].copy_from_slice(&session_prefix_from_id(self.session_id));
        header_bytes[16..24].copy_from_slice(&counter.to_le_bytes());

        // Wire payload_len reflects ciphertext-without-tag (the
        // tag is appended separately and the receiver computes
        // `total - HEADER_SIZE - TAG_SIZE`). The `as u16` cast is
        // safe under current MAX_PAYLOAD_SIZE (8112 << u16::MAX);
        // a future config raising the cap past u16::MAX would
        // silently truncate this field.
        debug_assert!(
            plaintext_len <= u16::MAX as usize,
            "payload length {} would truncate the u16 wire field; \
             revisit MAX_PAYLOAD_SIZE before raising the cap past u16::MAX",
            plaintext_len,
        );
        let payload_len = plaintext_len as u16;
        header_bytes[PAYLOAD_LEN_OFFSET..PAYLOAD_LEN_OFFSET + 2]
            .copy_from_slice(&payload_len.to_le_bytes());

        // Splice the final header bytes into the placeholder.
        self.packet[..HEADER_SIZE].copy_from_slice(&header_bytes);

        // split() transfers ownership without atomic ref-count bump.
        self.packet.split().freeze()
    }

    /// Build a packet with a subprotocol identifier.
    ///
    /// Same as `build()` but sets `subprotocol_id` in the Net header,
    /// which is included in the AEAD authenticated data.
    ///
    /// # Panics
    ///
    /// Panics on `events.len() > NetHeader::MAX_EVENTS_PER_PACKET` —
    /// see [`Self::build`] for the rationale.
    #[inline]
    pub fn build_subprotocol(
        &mut self,
        stream_id: u64,
        sequence: u64,
        events: &[Bytes],
        flags: PacketFlags,
        subprotocol_id: u16,
    ) -> Bytes {
        assert!(
            events.len() <= NetHeader::MAX_EVENTS_PER_PACKET as usize,
            "PacketBuilder::build_subprotocol called with {} events; \
             MAX_EVENTS_PER_PACKET is {}",
            events.len(),
            NetHeader::MAX_EVENTS_PER_PACKET,
        );

        // PERF_AUDIT §2.6 — same in-place framing pattern as
        // `build()`. See that method for the full rationale.
        self.packet.clear();
        self.packet.resize(HEADER_SIZE, 0);
        let fragment = self.take_fragment();

        EventFrame::write_events(events, &mut self.packet);
        let plaintext_len = self.packet.len() - HEADER_SIZE;

        let header = NetHeader::new(
            self.session_id,
            stream_id,
            sequence,
            [0u8; NONCE_SIZE],
            plaintext_len as u16,
            events.len() as u16,
            flags,
        )
        .with_origin(self.origin_hash)
        .with_channel_hash(self.channel_hash)
        .with_subprotocol(subprotocol_id)
        .with_fragment(fragment.0, fragment.1, fragment.2);
        let aad = header.aad();
        let mut header_bytes = header.to_bytes();

        let (counter, tag) = match self
            .cipher
            .encrypt_in_place_detached(&aad, &mut self.packet[HEADER_SIZE..])
        {
            Ok(out) => out,
            Err(e) => panic!(
                "BUG: ChaCha20-Poly1305 encryption failed (session={:016x}): {}",
                self.session_id, e
            ),
        };
        self.packet.extend_from_slice(&tag);

        header_bytes[12..16].copy_from_slice(&session_prefix_from_id(self.session_id));
        header_bytes[16..24].copy_from_slice(&counter.to_le_bytes());
        debug_assert!(
            plaintext_len <= u16::MAX as usize,
            "payload length {} would truncate the u16 wire field; \
             revisit MAX_PAYLOAD_SIZE before raising the cap past u16::MAX",
            plaintext_len,
        );
        let payload_len = plaintext_len as u16;
        header_bytes[PAYLOAD_LEN_OFFSET..PAYLOAD_LEN_OFFSET + 2]
            .copy_from_slice(&payload_len.to_le_bytes());

        self.packet[..HEADER_SIZE].copy_from_slice(&header_bytes);
        self.packet.split().freeze()
    }

    /// Build a handshake packet (unencrypted)
    #[inline]
    pub fn build_handshake(&mut self, payload: &[u8]) -> Bytes {
        self.packet.clear();

        let header = NetHeader::handshake(payload.len() as u16);

        self.packet.extend_from_slice(&header.to_bytes());
        self.packet.extend_from_slice(payload);

        self.packet.split().freeze()
    }

    /// Build an AEAD-authenticated heartbeat packet.
    ///
    /// Heartbeats used to be cleartext (header only, no auth tag) —
    /// the receiver only checked `source == peer_addr` (UDP source,
    /// spoofable) and `session_id` match (64-bit, observable in
    /// flight). An off-path attacker who guessed or observed the
    /// session_id could call `session.touch()` indefinitely,
    /// defeating both the idle timeout and the failure detector.
    ///
    /// Now: encrypt an empty payload with the session's TX cipher
    /// so the heartbeat carries a 16-byte Poly1305 tag over the
    /// header's AAD. An off-path attacker without the session key
    /// cannot forge a tag that decrypts.
    #[inline]
    pub fn build_heartbeat(&mut self) -> Bytes {
        self.payload.clear();
        self.packet.clear();

        // No payload bytes — encryption produces just the tag.
        let header = NetHeader::heartbeat(self.session_id);
        let aad = header.aad();
        let mut header_bytes = header.to_bytes();

        let counter = match self.cipher.encrypt_in_place(&aad, &mut self.payload) {
            Ok(c) => c,
            Err(e) => panic!(
                "BUG: heartbeat AEAD encryption failed (session={:016x}): {}",
                self.session_id, e
            ),
        };

        // Patch nonce + counter into the header bytes, same as
        // `build` does for data packets.
        header_bytes[12..16].copy_from_slice(&session_prefix_from_id(self.session_id));
        header_bytes[16..24].copy_from_slice(&counter.to_le_bytes());

        // payload_len is 0 (the tag rides outside the declared
        // payload length, like every other AEAD-tagged packet).
        let payload_len = 0u16;
        header_bytes[PAYLOAD_LEN_OFFSET..PAYLOAD_LEN_OFFSET + 2]
            .copy_from_slice(&payload_len.to_le_bytes());

        self.packet.extend_from_slice(&header_bytes);
        self.packet.extend_from_slice(&self.payload); // just the 16-byte tag
        self.packet.split().freeze()
    }

    /// Get the maximum number of events that can fit in a single packet
    #[inline]
    pub fn max_events_for_size(&self, avg_event_size: usize) -> usize {
        let frame_overhead = EventFrame::LEN_SIZE;
        MAX_PAYLOAD_SIZE / (avg_event_size + frame_overhead)
    }

    /// Check if events would fit in a single packet
    #[inline]
    pub fn would_fit(&self, events: &[Bytes]) -> bool {
        EventFrame::calculate_size(events) <= MAX_PAYLOAD_SIZE
    }

    /// Get the session ID
    #[inline]
    pub fn session_id(&self) -> u64 {
        self.session_id
    }
}

impl std::fmt::Debug for PacketBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PacketBuilder")
            .field("session_id", &format!("{:016x}", self.session_id))
            .field("payload_capacity", &self.payload.capacity())
            .field("packet_capacity", &self.packet.capacity())
            .finish()
    }
}

/// Pool of packet builders for amortized allocation.
///
/// Uses counter-based nonces for zero-allocation packet construction.
/// All builders in the pool share a single TX counter to prevent nonce reuse.
pub struct PacketPool {
    /// Queue of available builders
    builders: ArrayQueue<PacketBuilder>,
    /// Encryption key for new builders
    key: [u8; 32],
    /// Session ID for builders
    session_id: u64,
    /// Origin hash for L1 identity
    origin_hash: u64,
    /// Pool capacity
    capacity: usize,
    /// Shared TX counter — all builders atomically increment this to prevent
    /// nonce reuse when multiple builders encrypt with the same key.
    tx_counter: Arc<AtomicU64>,
}

impl PacketPool {
    /// Create a new packet pool
    pub fn new(size: usize, key: &[u8; 32], session_id: u64) -> Self {
        Self::with_origin(size, key, session_id, 0)
    }

    /// Create a new packet pool with origin identity
    pub fn with_origin(size: usize, key: &[u8; 32], session_id: u64, origin_hash: u64) -> Self {
        let tx_counter = Arc::new(AtomicU64::new(0));
        // Empty: builders are made as they are first needed, and come back.
        let builders = ArrayQueue::new(size);

        Self {
            builders,
            key: *key,
            session_id,
            origin_hash,
            capacity: size,
            tx_counter,
        }
    }

    /// Update the encryption key and session ID.
    ///
    /// Drains all pooled builders so that no stale builder can encrypt
    /// with the old key while sharing a counter that restarted at zero
    /// (which would cause nonce reuse and break ChaCha20-Poly1305).
    /// Builders are lazily re-created with the new key on the next `get()`.
    pub fn set_key(&mut self, key: &[u8; 32], session_id: u64) {
        self.key = *key;
        self.session_id = session_id;
        // Reset the shared counter for the new session
        self.tx_counter = Arc::new(AtomicU64::new(0));
        // Drain all existing builders — they hold the old key and old
        // counter Arc, so using them risks nonce reuse during the
        // transition window.
        while self.builders.pop().is_some() {}
    }

    /// Get a builder from the pool
    #[inline]
    pub fn get(&self) -> PooledBuilder<'_> {
        let builder = self.builders.pop().unwrap_or_else(|| {
            PacketBuilder::with_shared_counter(
                &self.key,
                self.session_id,
                self.origin_hash,
                self.tx_counter.clone(),
            )
        });

        PooledBuilder {
            pool: self,
            builder: Some(builder),
        }
    }

    /// Get the pool capacity
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Get the number of available builders
    #[inline]
    pub fn available(&self) -> usize {
        self.builders.len()
    }

    /// Get the session ID
    #[inline]
    pub fn session_id(&self) -> u64 {
        self.session_id
    }
}

impl std::fmt::Debug for PacketPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PacketPool")
            .field("capacity", &self.capacity)
            .field("available", &self.builders.len())
            .field("session_id", &format!("{:016x}", self.session_id))
            .finish()
    }
}

/// RAII guard for a fast pooled builder.
pub struct PooledBuilder<'a> {
    pool: &'a PacketPool,
    builder: Option<PacketBuilder>,
}

#[expect(
    clippy::expect_used,
    reason = "self.builder is Some between construction and Drop::drop; calling these methods after drop is a caller-side use-after-free invariant violation, not a recoverable runtime condition"
)]
impl<'a> PooledBuilder<'a> {
    /// Build a packet from events
    #[inline]
    pub fn build(
        &mut self,
        stream_id: u64,
        sequence: u64,
        events: &[Bytes],
        flags: PacketFlags,
    ) -> Bytes {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .build(stream_id, sequence, events, flags)
    }

    /// Build a handshake packet
    #[inline]
    pub fn build_handshake(&mut self, payload: &[u8]) -> Bytes {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .build_handshake(payload)
    }

    /// Build a heartbeat packet
    #[inline]
    pub fn build_heartbeat(&mut self) -> Bytes {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .build_heartbeat()
    }

    /// Check if events would fit in a single packet
    #[inline]
    pub fn would_fit(&self, events: &[Bytes]) -> bool {
        self.builder
            .as_ref()
            .expect("BUG: PooledBuilder used after drop")
            .would_fit(events)
    }
}

impl Drop for PooledBuilder<'_> {
    fn drop(&mut self) {
        if let Some(mut builder) = self.builder.take() {
            // Update key/session if pool values have changed
            if builder.session_id() != self.pool.session_id {
                builder.set_key_shared(
                    &self.pool.key,
                    self.pool.session_id,
                    self.pool.tx_counter.clone(),
                );
            }
            // Sync origin_hash in case it changed
            builder.set_origin_hash(self.pool.origin_hash);
            // WIRE-09: never hand routing stamps to the next holder.
            builder.reset_routing();
            // Return to pool (ignore if full)
            let _ = self.pool.builders.push(builder);
        }
    }
}

impl std::fmt::Debug for PooledBuilder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PooledBuilder")
            .field("has_builder", &self.builder.is_some())
            .finish()
    }
}

// `SharedPacketPool` and `shared_pool` are intentionally absent:
// they were the wrappers around `PacketPool`, and dropping the
// unused `NetSession::packet_pool` getter removed their only
// consumer. `PacketPool` itself is still the underlying type used
// by the thread-local pool internally. Keeping those wrappers with
// no caller would re-invite a cross-pool nonce-reuse hazard.

// ============================================================================
// Thread-Local Pool (Zero-Contention Hot Path)
// ============================================================================

use std::cell::RefCell;
use std::sync::Weak;

/// One pool's builders on one thread. The `Weak<()>` is a liveness witness for
/// the owning `ThreadLocalPool` instance: when the pool is
/// dropped, its `Arc<()>` reaches strong-count 0, the weak fails
/// to upgrade, and the TLS slot is reaped on the next access by
/// any pool. Without this, a long-lived daemon that churns
/// `ThreadLocalPool` instances (NAT rebind, peer reconnect,
/// mesh rebuild) would leak `local_capacity × num_threads`
/// `PacketBuilder` slots — ~16 KB each — for every dropped
/// pool, OOMing in proportion to lifetime peer-churn count.
struct LocalBuilders {
    owner: Weak<()>,
    builders: Vec<PacketBuilder>,
    /// Whether the pool was used since the last reap.
    used: bool,
}

/// How many pools keep builders on one thread. The others keep theirs in
/// their shared queue, which all threads take from: a node has a pool for each
/// session, and with thousands of them, every worker thread that ever built a
/// packet for one, a heartbeat for instance, would keep a buffer of
/// [`PACKET_BUFFER_CAPACITY`] for it.
const MAX_LOCAL_POOLS: usize = 64;

thread_local! {
    /// Thread-local cache of fast packet builders, keyed by a unique pool ID
    /// to prevent cross-pool contamination when multiple `ThreadLocalPool`
    /// instances exist (which may use different encryption keys).
    static LOCAL_BUILDERS: RefCell<std::collections::HashMap<u64, LocalBuilders>> =
        RefCell::new(std::collections::HashMap::new());

    /// Per-thread counter that gates the dead-entry reap walk on
    /// `acquire`/`release`. Pre-fix [perf #17/#32 in
    /// `docs/internal/performance/net-perf-analysis.md`] every call ran a
    /// `HashMap::retain` that called `Weak::strong_count()` (an
    /// atomic load) on every entry — at packet rates this dominated
    /// the TLS path's cost (82ns vs 38ns for the shared pool in
    /// published benches). The reap is now amortized: we only walk
    /// once every [`REAP_INTERVAL`] calls.
    ///
    /// `Cell<u32>` rather than `AtomicU32` because this is thread-
    /// local — single-owner, no atomicity required.
    static LOCAL_REAP_COUNTER: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Reap dead `LOCAL_BUILDERS` entries every Nth call. 4096 is a
/// trade-off: small enough that a churned-out pool's TLS slot is
/// reclaimed quickly (~ms at packet rates), large enough that the
/// atomic walk vanishes from the hot path. A bursty workload may
/// briefly hold a few dead entries; each is one `Weak<()>` +
/// `Vec<PacketBuilder>` slot capped at `local_capacity * 2`, and there
/// are at most [`MAX_LOCAL_POOLS`] of them.
///
/// The walk also drops the entries of pools not used since the last one, so
/// the places on a thread go to the sessions that it sends for now.
const REAP_INTERVAL: u32 = 4096;

/// Increment the per-thread reap counter and, on every Nth call,
/// walk the TLS pool map dropping entries whose owning
/// `ThreadLocalPool` has been deallocated (the `Weak<()>` fails
/// to upgrade). The walk is O(live_pools + dead_pools); typical
/// thread holds 1–2 entries so the work is small even when it
/// fires — the win is moving it off the hot per-call path.
#[inline]
fn maybe_reap_dead_pools(pools: &mut std::collections::HashMap<u64, LocalBuilders>) {
    let should_reap = LOCAL_REAP_COUNTER.with(|c| {
        let next = c.get().wrapping_add(1);
        c.set(next);
        next.is_multiple_of(REAP_INTERVAL)
    });
    if should_reap {
        pools.retain(|_, local| std::mem::take(&mut local.used) && local.owner.strong_count() > 0);
    }
}

/// Global counter for assigning unique IDs to each ThreadLocalPool instance.
static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(0);

/// Thread-local fast packet pool for zero-contention packet building.
///
/// This pool uses thread-local storage to cache packet builders, falling back
/// to a shared `ArrayQueue` when the local cache is empty. This design:
///
/// - Eliminates atomic operations on the hot path (when local cache is warm)
/// - Maintains fairness through periodic returns to shared pool
/// - Auto-refills from shared pool in batches to amortize atomic costs
///
/// # Performance
///
/// When the local cache is warm, `acquire()` and `release()` have zero atomic
/// operations, making them ~10-15% faster than the shared pool under contention.
///
/// # Nonce Safety
///
/// All builders in the pool (including those in thread-local caches) share a
/// single TX counter. This prevents nonce reuse when different threads
/// encrypt with the same key.
pub struct ThreadLocalPool {
    /// Unique ID for this pool instance — used as key in thread-local storage
    /// to prevent cross-pool builder contamination.
    pool_id: u64,
    /// Liveness witness for thread-local entries. Cloned on
    /// `acquire`/`release` and stored alongside each TLS entry
    /// as a `Weak<()>`; when this `Arc<()>` is dropped (the pool
    /// itself drops), every thread's stale entry's `Weak` fails
    /// to upgrade and the entry is reaped on the next TLS
    /// access. See `LocalBuilders` for the full rationale.
    alive: Arc<()>,
    /// Shared fallback pool
    shared: ArrayQueue<PacketBuilder>,
    /// Encryption key for new builders
    key: [u8; 32],
    /// Session ID for builders
    session_id: u64,
    /// Origin hash for L1 identity
    origin_hash: u64,
    /// Maximum builders per thread-local cache
    local_capacity: usize,
    /// Total pool capacity
    capacity: usize,
    /// Shared TX counter — all builders atomically increment this to prevent
    /// nonce reuse across threads.
    tx_counter: Arc<AtomicU64>,
}

impl ThreadLocalPool {
    /// Default number of builders to cache per thread
    pub const DEFAULT_LOCAL_CAPACITY: usize = 8;

    /// Create a new thread-local pool
    pub fn new(size: usize, key: &[u8; 32], session_id: u64) -> Self {
        Self::with_local_capacity(size, key, session_id, 0, Self::DEFAULT_LOCAL_CAPACITY)
    }

    /// Create a new thread-local pool with origin identity
    pub fn with_origin(size: usize, key: &[u8; 32], session_id: u64, origin_hash: u64) -> Self {
        Self::with_local_capacity(
            size,
            key,
            session_id,
            origin_hash,
            Self::DEFAULT_LOCAL_CAPACITY,
        )
    }

    /// Create a new thread-local pool with custom local capacity
    pub fn with_local_capacity(
        size: usize,
        key: &[u8; 32],
        session_id: u64,
        origin_hash: u64,
        local_capacity: usize,
    ) -> Self {
        let tx_counter = Arc::new(AtomicU64::new(0));
        // Empty, not filled with `size` builders: each holds a packet buffer
        // of `PACKET_BUFFER_CAPACITY`, so filling it reserved half a megabyte
        // for every peer session, most of which never have more than one or
        // two packets being built at once. `acquire` makes one when there is
        // none, and `release` keeps it.
        let shared = ArrayQueue::new(size);

        Self {
            pool_id: NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed),
            alive: Arc::new(()),
            shared,
            key: *key,
            session_id,
            origin_hash,
            local_capacity,
            capacity: size,
            tx_counter,
        }
    }

    /// Acquire a builder from the pool.
    ///
    /// First tries the thread-local cache (zero atomics), then falls back
    /// to the shared pool, refilling the local cache in batches.
    #[inline]
    pub fn acquire(&self) -> PacketBuilder {
        LOCAL_BUILDERS.with(|pools| {
            let mut pools = pools.borrow_mut();
            // Amortized reap: walk every `REAP_INTERVAL`-th call
            // rather than every call. Pre-fix every acquire ran a
            // `HashMap::retain` + `Weak::strong_count` on every
            // entry — at packet rates that was the dominant cost
            // on the TLS path (perf #17/#32). The reap stays in the
            // same module-level invariant: dropped pools' slots get
            // reaped on the next access by any pool, just not
            // necessarily *this* one.
            maybe_reap_dead_pools(&mut pools);
            // A pool without a place on this thread takes from the shared
            // queue directly.
            let mut none = Vec::new();
            let (pool, local_capacity) = match self.local_builders(&mut pools) {
                Some(local) => (&mut local.builders, self.local_capacity),
                None => (&mut none, 1),
            };

            // Fast path: pop from local cache (no atomics)
            if let Some(mut builder) = pool.pop() {
                // Update key/session if changed
                if builder.session_id() != self.session_id {
                    builder.set_key_shared(&self.key, self.session_id, self.tx_counter.clone());
                }
                // Sync origin_hash in case it changed
                builder.set_origin_hash(self.origin_hash);
                // WIRE-09: start from clean routing stamps.
                builder.reset_routing();
                return builder;
            }

            // Slow path: refill from shared pool
            let refill_count = local_capacity.min(self.shared.len());
            for _ in 0..refill_count {
                if let Some(b) = self.shared.pop() {
                    pool.push(b);
                } else {
                    break;
                }
            }

            // Try local again after refill
            pool.pop()
                .map(|mut b| {
                    if b.session_id() != self.session_id {
                        b.set_key_shared(&self.key, self.session_id, self.tx_counter.clone());
                    }
                    b.set_origin_hash(self.origin_hash);
                    b.reset_routing();
                    b
                })
                .unwrap_or_else(|| {
                    PacketBuilder::with_shared_counter(
                        &self.key,
                        self.session_id,
                        self.origin_hash,
                        self.tx_counter.clone(),
                    )
                })
        })
    }

    /// This pool's builders on this thread, unless [`MAX_LOCAL_POOLS`]
    /// others have the places.
    #[inline]
    fn local_builders<'a>(
        &self,
        pools: &'a mut std::collections::HashMap<u64, LocalBuilders>,
    ) -> Option<&'a mut LocalBuilders> {
        use std::collections::hash_map::Entry;
        let full = pools.len() >= MAX_LOCAL_POOLS;
        let local = match pools.entry(self.pool_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(_) if full => return None,
            Entry::Vacant(entry) => entry.insert(LocalBuilders {
                owner: Arc::downgrade(&self.alive),
                builders: Vec::new(),
                used: true,
            }),
        };
        local.used = true;
        Some(local)
    }

    /// Release a builder back to the pool.
    ///
    /// Keeps builders in the thread-local cache up to `local_capacity * 2`,
    /// if the pool has a place on this thread, then returns excess to the
    /// shared pool.
    #[inline]
    pub fn release(&self, mut builder: PacketBuilder) {
        // Update key/session if changed
        if builder.session_id() != self.session_id {
            builder.set_key_shared(&self.key, self.session_id, self.tx_counter.clone());
        }
        // Sync origin_hash
        builder.set_origin_hash(self.origin_hash);
        // WIRE-09: never hand routing stamps to the next holder.
        builder.reset_routing();

        LOCAL_BUILDERS.with(|pools| {
            let mut pools = pools.borrow_mut();
            // Amortized reap: same gate as the acquire path. Pre-
            // fix every release ran a `HashMap::retain` —
            // perf #32.
            maybe_reap_dead_pools(&mut pools);
            match self.local_builders(&mut pools) {
                Some(local) if local.builders.len() < self.local_capacity * 2 => {
                    local.builders.push(builder);
                }
                // Dropped if the shared pool is full as well.
                _ => drop(self.shared.push(builder)),
            }
        })
    }

    /// Get the pool capacity
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Get the number of builders in the shared pool
    #[inline]
    pub fn shared_available(&self) -> usize {
        self.shared.len()
    }

    /// Get the session ID
    #[inline]
    pub fn session_id(&self) -> u64 {
        self.session_id
    }

    /// Get the local capacity per thread
    #[inline]
    pub fn local_capacity(&self) -> usize {
        self.local_capacity
    }
}

impl std::fmt::Debug for ThreadLocalPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThreadLocalPool")
            .field("capacity", &self.capacity)
            .field("shared_available", &self.shared.len())
            .field("local_capacity", &self.local_capacity)
            .field("session_id", &format!("{:016x}", self.session_id))
            .finish()
    }
}

/// RAII guard for a thread-local pooled builder.
pub struct ThreadLocalPooledBuilder<'a> {
    pool: &'a ThreadLocalPool,
    builder: Option<PacketBuilder>,
}

#[expect(
    clippy::expect_used,
    reason = "self.builder is Some between construction and Drop::drop; calling these methods after drop is a caller-side use-after-free invariant violation, not a recoverable runtime condition"
)]
impl<'a> ThreadLocalPooledBuilder<'a> {
    /// Build a packet from events
    #[inline]
    pub fn build(
        &mut self,
        stream_id: u64,
        sequence: u64,
        events: &[Bytes],
        flags: PacketFlags,
    ) -> Bytes {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .build(stream_id, sequence, events, flags)
    }

    /// Build a handshake packet
    #[inline]
    pub fn build_handshake(&mut self, payload: &[u8]) -> Bytes {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .build_handshake(payload)
    }

    /// Build a heartbeat packet
    #[inline]
    pub fn build_heartbeat(&mut self) -> Bytes {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .build_heartbeat()
    }

    /// Build a packet with a subprotocol identifier
    #[inline]
    pub fn build_subprotocol(
        &mut self,
        stream_id: u64,
        sequence: u64,
        events: &[Bytes],
        flags: PacketFlags,
        subprotocol_id: u16,
    ) -> Bytes {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .build_subprotocol(stream_id, sequence, events, flags, subprotocol_id)
    }

    /// Set the channel hash on the underlying builder so the next
    /// `build*` call stamps it on the outgoing packet header.
    /// Used by the publish path to thread the channel identity onto
    /// the wire (so receiver-side per-channel dispatchers like
    /// nRPC's `register_rpc_inbound` can route).
    #[inline]
    pub fn set_channel_hash(&mut self, channel_hash: u16) {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .set_channel_hash(channel_hash);
    }

    /// Stamp the fragment fields on the next `build*` call. One-shot
    /// — see [`PacketBuilder::set_fragment`].
    #[inline]
    pub fn set_fragment(&mut self, fragment_id: u16, fragment_offset: u16, flags: u8) {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .set_fragment(fragment_id, fragment_offset, flags);
    }

    /// Set the origin hash on the underlying builder so the next
    /// `build*` call stamps it on the outgoing packet header.
    /// Used by the publish path to thread the publisher's chain
    /// identity onto the wire — receivers route per-chain logic
    /// (greedy cache, gravity heat counters) against this value
    /// rather than the protocol-default zero.
    #[inline]
    pub fn set_origin_hash(&mut self, origin_hash: u64) {
        self.builder
            .as_mut()
            .expect("BUG: PooledBuilder used after drop")
            .set_origin_hash(origin_hash);
    }

    /// Check if events would fit in a single packet
    #[inline]
    pub fn would_fit(&self, events: &[Bytes]) -> bool {
        self.builder
            .as_ref()
            .expect("BUG: PooledBuilder used after drop")
            .would_fit(events)
    }
}

impl Drop for ThreadLocalPooledBuilder<'_> {
    fn drop(&mut self) {
        if let Some(builder) = self.builder.take() {
            self.pool.release(builder);
        }
    }
}

impl std::fmt::Debug for ThreadLocalPooledBuilder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThreadLocalPooledBuilder")
            .field("has_builder", &self.builder.is_some())
            .finish()
    }
}

/// Shared thread-local pool (thread-safe)
pub type SharedLocalPool = Arc<ThreadLocalPool>;

/// Create a shared thread-local pool
pub fn shared_local_pool(size: usize, key: &[u8; 32], session_id: u64) -> SharedLocalPool {
    Arc::new(ThreadLocalPool::new(size, key, session_id))
}

impl ThreadLocalPool {
    /// Get a builder with RAII guard
    #[inline]
    pub fn get(&self) -> ThreadLocalPooledBuilder<'_> {
        ThreadLocalPooledBuilder {
            pool: self,
            builder: Some(self.acquire()),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::disallowed_methods,
        reason = "test code legitimately uses std::sync::{Mutex,RwLock} for SUT setup; tests have no real poison concern"
    )]
    use super::*;

    /// A session that never sends reserves no packet buffers, and one that
    /// does keeps the builders it needed, up to the pool's bounds.
    #[test]
    fn builders_are_made_when_needed_and_kept() {
        let pool = ThreadLocalPool::with_local_capacity(4, &[7; 32], 1, 0, 2);
        assert_eq!(pool.shared_available(), 0);
        let many: Vec<_> = (0..20).map(|_| pool.acquire()).collect();
        assert_eq!(pool.shared_available(), 0);
        for builder in many {
            pool.release(builder);
        }
        // Four stay on this thread (twice the local capacity), four in the
        // shared pool, and the rest are dropped.
        assert_eq!(pool.shared_available(), 4);
        let again: Vec<_> = (0..8).map(|_| pool.acquire()).collect();
        assert_eq!((again.len(), pool.shared_available()), (8, 0));

        let shared = PacketPool::new(2, &[7; 32], 1);
        assert_eq!(shared.available(), 0);
        drop((shared.get(), shared.get(), shared.get()));
        assert_eq!(shared.available(), 2);
    }

    /// Many sessions do not each keep builders on every thread, and a session
    /// that goes quiet makes room for another.
    #[test]
    fn a_thread_keeps_builders_for_so_many_sessions_only() {
        let pools: Vec<_> = (0..200)
            .map(|id| ThreadLocalPool::new(8, &[7; 32], id))
            .collect();
        let kept_here = || {
            LOCAL_BUILDERS.with(|local| {
                let local = local.borrow();
                local.values().map(|l| l.builders.len()).sum::<usize>()
            })
        };
        for _ in 0..3 {
            pools.iter().for_each(|pool| drop(pool.get()));
        }
        assert_eq!(kept_here(), MAX_LOCAL_POOLS);
        let shared: usize = pools.iter().map(ThreadLocalPool::shared_available).sum();
        assert_eq!(shared, 200 - MAX_LOCAL_POOLS, "one each, used again");

        // Only the last one sends now, and gets a place.
        for _ in 0..2 * REAP_INTERVAL {
            drop(pools[199].get());
        }
        assert_eq!((kept_here(), pools[199].shared_available()), (1, 0));
    }

    #[test]
    fn test_thread_local_pool_basic() {
        let key = [0x42u8; 32];
        let session_id = 0x1234567890ABCDEF;
        let pool = ThreadLocalPool::new(8, &key, session_id);

        assert_eq!(pool.capacity(), 8);
        assert_eq!(pool.session_id(), session_id);
        assert_eq!(
            pool.local_capacity(),
            ThreadLocalPool::DEFAULT_LOCAL_CAPACITY
        );
    }

    /// **The pre-Stage-5 byte-for-byte guarantee.** `set_fragment`
    /// was added for the browser leaf; a builder that never calls it
    /// must emit the header it emitted before the field existed —
    /// `aad()` authenticates all three fragment fields, so a
    /// non-zero default would break every native peer's tag.
    #[test]
    fn an_unstamped_builder_emits_zero_fragment_fields() {
        let key = [0x42u8; 32];
        let mut builder = PacketBuilder::new(&key, 0x1234);
        let events = [Bytes::from_static(b"payload")];

        for packet in [
            builder.build(7, 1, &events, PacketFlags::NONE),
            builder.build_subprotocol(7, 2, &events, PacketFlags::NONE, 0x0A00),
        ] {
            let header = NetHeader::from_bytes(&packet).expect("header decodes");
            assert_eq!(header.fragment_id, 0);
            assert_eq!(header.fragment_offset, 0);
            assert_eq!(
                header.frag_flags, 0,
                "an unstamped packet must be byte-identical to the \
                 pre-Stage-5 form"
            );
        }
    }

    /// The stamp lands on the next build and is consumed by it.
    ///
    /// One-shot is the correctness property, not a convenience: a
    /// sticky stamp on a pooled builder would silently mark the next
    /// unrelated packet as a fragment of a group that no longer
    /// exists, and the receiver could not tell it from a real one
    /// because `aad()` covers the field.
    #[test]
    fn a_fragment_stamp_applies_once_and_then_clears() {
        let key = [0x42u8; 32];
        let mut builder = PacketBuilder::new(&key, 0x1234);
        let events = [Bytes::from_static(b"piece")];

        builder.set_fragment(0x0A0B, 0x0C0D, 0b11);
        let stamped = builder.build_subprotocol(7, 1, &events, PacketFlags::NONE, 0);
        let header = NetHeader::from_bytes(&stamped).expect("decodes");
        assert_eq!(header.fragment_id, 0x0A0B);
        assert_eq!(header.fragment_offset, 0x0C0D);
        assert_eq!(header.frag_flags, 0b11);

        let next = builder.build_subprotocol(7, 2, &events, PacketFlags::NONE, 0);
        let header = NetHeader::from_bytes(&next).expect("decodes");
        assert_eq!(
            (
                header.fragment_id,
                header.fragment_offset,
                header.frag_flags
            ),
            (0, 0, 0),
            "the stamp must not leak into the next packet"
        );

        // And through the pooled guard, which is what the leaf uses.
        let pool = ThreadLocalPool::new(2, &key, 0x1234);
        let mut guard = pool.get();
        guard.set_fragment(1, 2, 3);
        let packet = guard.build_subprotocol(7, 3, &events, PacketFlags::NONE, 0);
        let header = NetHeader::from_bytes(&packet).expect("decodes");
        assert_eq!(
            (
                header.fragment_id,
                header.fragment_offset,
                header.frag_flags
            ),
            (1, 2, 3)
        );
    }

    /// BUG_AUDIT_2026_11_14 WIRE-09: a channel hash stamped by one
    /// producer must not survive the builder's trip back through the
    /// pool. Before the fix, a builder that last served a channel publish
    /// stamped that channel's hash on the next unrelated packet built
    /// from it on the same thread, and the receiver's per-channel
    /// dispatcher took the packet.
    #[test]
    fn channel_hash_does_not_survive_the_pool() {
        let key = [0x42u8; 32];
        let events = vec![Bytes::from_static(b"payload")];
        let pool = ThreadLocalPool::new(2, &key, 0x5151);

        // The RAII guard path, which the mesh's publish and send paths use.
        {
            let mut publish = pool.get();
            publish.set_channel_hash(0xBEEF);
            let packet = publish.build(9, 0, &events, PacketFlags::NONE);
            let header = NetHeader::from_bytes(&packet).expect("decodes");
            assert_eq!(header.channel_hash, 0xBEEF, "the stamp applies while held");
        }
        {
            let mut ordinary = pool.get();
            let packet = ordinary.build(10, 0, &events, PacketFlags::NONE);
            let header = NetHeader::from_bytes(&packet).expect("decodes");
            assert_eq!(
                header.channel_hash, 0,
                "a reused builder must not carry the previous channel's hash"
            );
        }

        // The explicit acquire/release path.
        let mut builder = pool.acquire();
        builder.set_channel_hash(0xCAFE);
        builder.set_fragment(4, 5, 0b01);
        pool.release(builder);
        let mut builder = pool.acquire();
        let packet = builder.build(11, 0, &events, PacketFlags::NONE);
        let header = NetHeader::from_bytes(&packet).expect("decodes");
        assert_eq!(header.channel_hash, 0);
        assert_eq!(
            (
                header.fragment_id,
                header.fragment_offset,
                header.frag_flags
            ),
            (0, 0, 0),
            "an unconsumed fragment stamp must not survive release either"
        );
        pool.release(builder);
    }

    /// WIRE-09: while one producer holds a builder, its channel stamp is
    /// sticky across builds (a multi-packet publish relies on that).
    #[test]
    fn channel_hash_is_sticky_while_held() {
        let key = [0x42u8; 32];
        let events = vec![Bytes::from_static(b"payload")];
        let mut builder = PacketBuilder::new(&key, 0x77);
        builder.set_channel_hash(0x1234);
        for seq in 0..3 {
            let packet = builder.build(1, seq, &events, PacketFlags::NONE);
            let header = NetHeader::from_bytes(&packet).expect("decodes");
            assert_eq!(header.channel_hash, 0x1234);
        }
        builder.reset_routing();
        let packet = builder.build(1, 3, &events, PacketFlags::NONE);
        assert_eq!(
            NetHeader::from_bytes(&packet)
                .expect("decodes")
                .channel_hash,
            0
        );
    }

    // ---------- Constructor coverage ----------

    #[test]
    fn packet_builder_with_origin_records_session_and_origin() {
        let key = [0x42u8; 32];
        let session_id = 0xAA_BBCC_DDEE_FF11;
        let origin_hash = 0xCAFEBABE_DEADBEEF;
        let builder = PacketBuilder::with_origin(&key, session_id, origin_hash);
        assert_eq!(builder.session_id, session_id);
        assert_eq!(builder.origin_hash, origin_hash);
    }

    #[test]
    fn packet_pool_new_and_get_round_trip() {
        let key = [0x33u8; 32];
        let session_id = 0xDEAD_FACE;
        let pool = PacketPool::new(4, &key, session_id);
        assert_eq!(pool.session_id, session_id);
        // `get` makes a builder; dropping the guard puts it in the pool,
        // where the next `get` finds it.
        drop(pool.get());
        assert_eq!(pool.builders.len(), 1);
        drop(pool.get());
        assert_eq!(pool.builders.len(), 1);
    }

    #[test]
    fn thread_local_pool_with_origin_constructs_with_default_local_capacity() {
        let key = [0x55u8; 32];
        let session_id = 0xFEED_FACE;
        let origin_hash = 0x1234_5678;
        let pool = ThreadLocalPool::with_origin(8, &key, session_id, origin_hash);
        assert_eq!(pool.capacity(), 8);
        assert_eq!(pool.session_id(), session_id);
        assert_eq!(
            pool.local_capacity(),
            ThreadLocalPool::DEFAULT_LOCAL_CAPACITY
        );
    }

    // ---------- Debug impl coverage ----------
    //
    // Each Debug impl formats a few load-bearing fields. Pin
    // them so a future refactor that silently drops a field
    // (and breaks operator dashboards reading the debug output)
    // gets caught.

    #[test]
    fn packet_builder_debug_includes_session_id() {
        let key = [0x42u8; 32];
        let builder = PacketBuilder::new(&key, 0xAB_CDEF);
        let s = format!("{:?}", builder);
        assert!(s.contains("PacketBuilder"));
        assert!(s.contains("0000000000abcdef"), "got: {s}");
    }

    #[test]
    fn packet_pool_debug_includes_capacity_available_and_session() {
        let key = [0x42u8; 32];
        // 16-hex-digit session_id avoids the `{:016x}` padding
        // mismatch (a 7-hex value would zero-pad to 9 leading
        // zeros, not 10).
        let pool = PacketPool::new(4, &key, 0x1234_5678_9ABC_DEF0);
        let s = format!("{:?}", pool);
        assert!(s.contains("PacketPool"));
        assert!(s.contains("capacity: 4"));
        assert!(s.contains("available"));
        assert!(s.contains("123456789abcdef0"), "got: {s}");
    }

    #[test]
    fn thread_local_pool_debug_includes_capacities_and_session() {
        let key = [0x42u8; 32];
        let pool = ThreadLocalPool::new(8, &key, 0xC0FFEE);
        let s = format!("{:?}", pool);
        assert!(s.contains("ThreadLocalPool"));
        assert!(s.contains("capacity: 8"));
        assert!(s.contains("shared_available"));
        assert!(s.contains("local_capacity"));
        assert!(s.contains("0000000000c0ffee"), "got: {s}");
    }

    // ---------- PooledBuilder delegation methods ----------

    #[test]
    fn pooled_builder_delegates_handshake_heartbeat_and_would_fit() {
        let key = [0x42u8; 32];
        let pool = PacketPool::new(2, &key, 0xABCD_1234);
        let mut b = pool.get();

        // build_handshake: returns a non-empty packet.
        let hs = b.build_handshake(b"hello");
        assert!(!hs.is_empty(), "handshake packet should not be empty");

        // build_heartbeat: returns a non-empty AEAD-encrypted packet.
        let hb = b.build_heartbeat();
        assert!(!hb.is_empty(), "heartbeat packet should not be empty");

        // would_fit: a single tiny event always fits.
        assert!(b.would_fit(&[Bytes::from_static(b"x")]));

        // would_fit returns false for an oversized event.
        let big = Bytes::from(vec![0u8; MAX_PAYLOAD_SIZE + 1]);
        assert!(!b.would_fit(&[big]));
    }

    #[test]
    fn test_thread_local_pool_acquire_release() {
        let key = [0x42u8; 32];
        let session_id = 0xDEADBEEF;
        let pool = ThreadLocalPool::new(4, &key, session_id);

        // Acquire a builder
        let builder = pool.acquire();
        assert_eq!(builder.session_id(), session_id);

        // Release it back
        pool.release(builder);

        // Acquire again - should get from local cache (no atomics)
        let builder2 = pool.acquire();
        assert_eq!(builder2.session_id(), session_id);
        pool.release(builder2);
    }

    #[test]
    fn test_thread_local_pool_raii_guard() {
        let key = [0x42u8; 32];
        let session_id = 0xCAFEBABE;
        let pool = ThreadLocalPool::new(4, &key, session_id);

        {
            let mut builder = pool.get();
            let events = vec![Bytes::from_static(b"test event")];
            let packet = builder.build(1, 42, &events, PacketFlags::NONE);

            // Verify packet was built correctly
            let header = NetHeader::from_bytes(&packet).unwrap();
            assert_eq!(header.stream_id, 1);
            assert_eq!(header.sequence, 42);
            assert_eq!(header.event_count, 1);
        }
        // Builder automatically returned to pool on drop
    }

    #[test]
    fn test_thread_local_pool_batch_refill() {
        let key = [0x42u8; 32];
        let session_id = 0x1111;
        let pool = ThreadLocalPool::with_local_capacity(16, &key, session_id, 0, 4);

        // Acquire multiple builders to trigger batch refill
        let mut builders = Vec::new();
        for _ in 0..8 {
            builders.push(pool.acquire());
        }

        // All should have correct session ID
        for b in &builders {
            assert_eq!(b.session_id(), session_id);
        }

        // Release all back
        for b in builders {
            pool.release(b);
        }
    }

    #[test]
    fn test_thread_local_pool_overflow_to_shared() {
        let key = [0x42u8; 32];
        let session_id = 0x2222;
        // local_capacity = 2, so local cache holds up to 4 (2 * 2)
        let pool = ThreadLocalPool::with_local_capacity(8, &key, session_id, 0, 2);

        // Acquire and release many builders
        for _ in 0..10 {
            let b = pool.acquire();
            pool.release(b);
        }

        // Pool should still function correctly
        let builder = pool.acquire();
        assert_eq!(builder.session_id(), session_id);
    }

    #[test]
    fn test_shared_local_pool() {
        let key = [0x42u8; 32];
        let session_id = 0x3333;
        let pool = shared_local_pool(8, &key, session_id);

        let pool_clone = pool.clone();

        // Both references work
        let _b1 = pool.get();
        let _b2 = pool_clone.get();
    }

    // ---- Regression tests ----

    #[test]
    fn test_regression_pool_builders_share_tx_counter() {
        // Regression: each PacketBuilder in the pool had an independent
        // PacketCipher with its own counter starting at 0. Two builders
        // from the same pool would produce overlapping nonces with the
        // same key, catastrophically breaking ChaCha20-Poly1305 security
        // (nonce reuse enables plaintext recovery via XOR).
        //
        // Fix: all builders in a pool share a single AtomicU64 TX counter.
        let key = [0x42u8; 32];
        let session_id = 0xAAAA;
        let pool = PacketPool::new(4, &key, session_id);

        let events = vec![Bytes::from_static(b"test")];

        // Get two different builders from the pool
        let mut b1 = pool.get();
        let pkt1 = b1.build(0, 0, &events, PacketFlags::NONE);
        drop(b1);

        let mut b2 = pool.get();
        let pkt2 = b2.build(0, 1, &events, PacketFlags::NONE);
        drop(b2);

        // Extract nonces from the two packets (bytes 12..24 of the header)
        let nonce1 = &pkt1[12..24];
        let nonce2 = &pkt2[12..24];

        assert_ne!(
            nonce1, nonce2,
            "two builders from the same pool must produce different nonces"
        );

        // Verify counters are sequential (both share the same AtomicU64)
        let counter1 = u64::from_le_bytes(nonce1[4..12].try_into().unwrap());
        let counter2 = u64::from_le_bytes(nonce2[4..12].try_into().unwrap());
        assert_eq!(counter1, 0, "first builder should use counter 0");
        assert_eq!(counter2, 1, "second builder should use counter 1");
    }

    #[test]
    fn test_regression_thread_local_pool_builders_share_tx_counter() {
        // Same nonce-reuse regression as PacketPool, but for ThreadLocalPool.
        // Different threads get different builders from the shared pool;
        // without a shared counter they'd produce overlapping nonces.
        let key = [0x42u8; 32];
        let session_id = 0xBBBB;
        let pool = Arc::new(ThreadLocalPool::new(4, &key, session_id));

        // Build packets from two different threads to ensure they get
        // different builders (each thread has its own local cache).
        let pool1 = pool.clone();
        let pkt1 = std::thread::spawn(move || {
            let mut b = pool1.get();
            b.build(0, 0, &[Bytes::from_static(b"test")], PacketFlags::NONE)
        })
        .join()
        .unwrap();

        let pool2 = pool.clone();
        let pkt2 = std::thread::spawn(move || {
            let mut b = pool2.get();
            b.build(0, 1, &[Bytes::from_static(b"test")], PacketFlags::NONE)
        })
        .join()
        .unwrap();

        let nonce1 = &pkt1[12..24];
        let nonce2 = &pkt2[12..24];

        assert_ne!(
            nonce1, nonce2,
            "builders from different threads must produce different nonces"
        );

        let counter1 = u64::from_le_bytes(nonce1[4..12].try_into().unwrap());
        let counter2 = u64::from_le_bytes(nonce2[4..12].try_into().unwrap());
        // Counters should be 0 and 1 (order depends on thread scheduling)
        assert_ne!(
            counter1, counter2,
            "shared counter must prevent nonce reuse across threads"
        );
    }

    #[test]
    fn test_concurrent_pool_no_nonce_collision() {
        // Stress test: 8 threads each build 100 packets concurrently
        // from the same pool. No two packets should share a nonce.
        use std::collections::HashSet;
        use std::sync::Mutex;
        use std::thread;

        let key = [0x42u8; 32];
        let session_id = 0xCCCC;
        let pool = Arc::new(ThreadLocalPool::new(16, &key, session_id));
        let nonces = Arc::new(Mutex::new(Vec::new()));

        let num_threads = 8;
        let packets_per_thread = 100;

        let mut handles = Vec::new();
        for _ in 0..num_threads {
            let pool = pool.clone();
            let nonces = nonces.clone();
            handles.push(thread::spawn(move || {
                let mut local_nonces = Vec::with_capacity(packets_per_thread);
                for seq in 0..packets_per_thread {
                    let mut b = pool.get();
                    let pkt = b.build(
                        0,
                        seq as u64,
                        &[Bytes::from_static(b"x")],
                        PacketFlags::NONE,
                    );
                    // Extract nonce (bytes 12..24 of header)
                    let mut nonce = [0u8; 12];
                    nonce.copy_from_slice(&pkt[12..24]);
                    local_nonces.push(nonce);
                }
                nonces.lock().unwrap().extend(local_nonces);
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let all_nonces = nonces.lock().unwrap();
        assert_eq!(all_nonces.len(), num_threads * packets_per_thread);

        let unique: HashSet<_> = all_nonces.iter().collect();
        assert_eq!(
            unique.len(),
            all_nonces.len(),
            "all {} nonces must be unique — found {} duplicates",
            all_nonces.len(),
            all_nonces.len() - unique.len()
        );
    }

    #[test]
    fn test_regression_thread_local_pool_isolation() {
        // Regression: ThreadLocalPool used a single global Vec in thread-local
        // storage without keying by pool instance. Two pools with DIFFERENT
        // encryption keys would share the same builder cache, so a builder
        // released to pool A could be acquired from pool B — silently
        // encrypting with the wrong key.
        //
        // Fix: the thread-local cache is a HashMap<u64, Vec<PacketBuilder>>
        // keyed by a unique pool_id assigned at construction time.
        let key_a = [0xAAu8; 32];
        let key_b = [0xBBu8; 32];
        let session_a = 0x1111;
        let session_b = 0x2222;

        let pool_a = ThreadLocalPool::new(4, &key_a, session_a);
        let pool_b = ThreadLocalPool::new(4, &key_b, session_b);

        // Acquire from pool A, release back to pool A
        let builder_a = pool_a.acquire();
        assert_eq!(builder_a.session_id(), session_a);
        pool_a.release(builder_a);

        // Acquire from pool B — must get a builder with session_b,
        // NOT the builder we just released to pool A.
        let builder_b = pool_b.acquire();
        assert_eq!(
            builder_b.session_id(),
            session_b,
            "builder acquired from pool B must have pool B's session_id, \
             not pool A's — thread-local cache must be keyed by pool_id"
        );
        pool_b.release(builder_b);

        // Acquire from pool A again — should still get session_a
        let builder_a2 = pool_a.acquire();
        assert_eq!(
            builder_a2.session_id(),
            session_a,
            "builder acquired from pool A after pool B activity must still \
             have pool A's session_id"
        );
    }

    /// Pin: TLS entries for dropped `ThreadLocalPool` instances
    /// are reaped eventually. Pre-fix `LOCAL_BUILDERS`
    /// kept the entry forever, leaking ~16 KB × `local_capacity`
    /// per dropped pool per thread that ever touched it. The
    /// bug surfaced as production OOM in proportion to
    /// peer-churn count on long-lived daemons.
    ///
    /// Perf #17/#32 moved the reap off the per-call hot path —
    /// it now fires every [`REAP_INTERVAL`] calls. The leak-free
    /// invariant is unchanged; only its timing is bounded by the
    /// reap cadence instead of immediate.
    #[test]
    fn dropped_thread_local_pool_evicts_tls_entry_within_reap_interval() {
        let key = [0x33u8; 32];

        let pool_a = ThreadLocalPool::new(4, &key, 0xA);
        // Touch acquire to populate the TLS slot.
        let b = pool_a.acquire();
        pool_a.release(b);
        let pool_a_id = pool_a.pool_id;
        let with_a = LOCAL_BUILDERS.with(|m| m.borrow().contains_key(&pool_a_id));
        assert!(
            with_a,
            "pool A's TLS slot must be populated after acquire/release"
        );

        // Drop the pool.
        drop(pool_a);

        // The reap fires once every REAP_INTERVAL calls. After
        // that many cycles on a fresh pool, the dead entry MUST
        // be gone — anything more permissive lets a production
        // OOM leak through.
        let pool_b = ThreadLocalPool::new(4, &key, 0xB);
        for _ in 0..REAP_INTERVAL {
            let b = pool_b.acquire();
            pool_b.release(b);
        }

        let still_has_a = LOCAL_BUILDERS.with(|m| m.borrow().contains_key(&pool_a_id));
        assert!(
            !still_has_a,
            "pool A's dead TLS entry must be reaped within REAP_INTERVAL \
             accesses — pre-fix this leaked forever (production OOM under \
             peer churn)"
        );
    }

    /// Pin perf #17/#32: `acquire`/`release` no longer walk the
    /// TLS pool map on every call. We pin the contract
    /// observationally — the reap is gated by [`LOCAL_REAP_COUNTER`]
    /// so a fresh pool whose owning `ThreadLocalPool` was dropped
    /// is NOT reaped on the very next access; it lingers until the
    /// counter rolls over.
    ///
    /// A regression that re-introduces the per-call walk would
    /// surface here as the dead entry vanishing on the first
    /// post-drop access.
    #[test]
    fn dead_tls_entry_lingers_until_amortized_reap() {
        let key = [0x44u8; 32];

        // Reset the per-thread counter so this test doesn't ride
        // off whatever the previous test left in TLS. Counter is
        // pre-incremented inside `maybe_reap_dead_pools`, so
        // setting it to 0 means the next ~REAP_INTERVAL calls
        // skip the reap.
        LOCAL_REAP_COUNTER.with(|c| c.set(0));

        let pool_a = ThreadLocalPool::new(4, &key, 0xA);
        let b = pool_a.acquire();
        pool_a.release(b);
        let pool_a_id = pool_a.pool_id;
        drop(pool_a);

        // Single access on a fresh pool: pre-fix the dead entry
        // got reaped immediately. Post-fix the reap is amortized,
        // so the entry is still present (the reap has not fired
        // since we just reset the counter).
        let pool_b = ThreadLocalPool::new(4, &key, 0xB);
        let b = pool_b.acquire();
        pool_b.release(b);

        let still_has_a = LOCAL_BUILDERS.with(|m| m.borrow().contains_key(&pool_a_id));
        assert!(
            still_has_a,
            "dead entry must linger until amortized reap fires; \
             a regression here is the perf-degrading per-call retain returning"
        );
    }

    #[test]
    fn test_regression_set_key_drains_stale_builders() {
        // Regression: PacketPool::set_key created a new tx_counter starting
        // at 0 but did not drain existing builders from the queue. Those
        // stale builders still held the old counter (also starting at 0),
        // so nonces from before and after the key rotation could collide
        // — a catastrophic nonce-reuse vulnerability for ChaCha20-Poly1305.
        //
        // Fix: set_key now drains the queue so stale builders are never
        // reused. New builders are lazily created with the correct key and
        // counter on the next get().
        use std::collections::HashSet;

        let key1 = [0x11u8; 32];
        let key2 = [0x22u8; 32];
        let session1 = 0xAAAA;
        let session2 = 0xBBBB;

        let mut pool = PacketPool::new(4, &key1, session1);
        let events = vec![Bytes::from_static(b"test")];

        // Build packets with the first key
        let mut nonces_before = Vec::new();
        for seq in 0..3u64 {
            let mut b = pool.get();
            let pkt = b.build(0, seq, &events, PacketFlags::NONE);
            let mut nonce = [0u8; 12];
            nonce.copy_from_slice(&pkt[12..24]);
            nonces_before.push(nonce);
        }

        // Rotate key
        pool.set_key(&key2, session2);

        // All pooled builders should have been drained
        assert_eq!(
            pool.available(),
            0,
            "set_key must drain stale builders from the pool"
        );

        // Build packets with the new key — counters restart at 0
        let mut nonces_after = Vec::new();
        for seq in 0..3u64 {
            let mut b = pool.get();
            let pkt = b.build(0, seq, &events, PacketFlags::NONE);
            let mut nonce = [0u8; 12];
            nonce.copy_from_slice(&pkt[12..24]);
            nonces_after.push(nonce);
        }

        // Even though counters restarted at 0, the session_id prefix
        // in the nonce changed, so all nonces must still be unique.
        let all_nonces: Vec<_> = nonces_before.iter().chain(&nonces_after).collect();
        let unique: HashSet<_> = all_nonces.iter().collect();
        assert_eq!(
            unique.len(),
            all_nonces.len(),
            "nonces must not collide across key rotations"
        );
    }

    /// Passing more than `MAX_EVENTS_PER_PACKET` events to
    /// `build` must panic, not silently wrap on the `events.len()
    /// as u16` cast. A wrapped value below the receiver's cap
    /// would otherwise pass `validate()` and corrupt frame parsing.
    #[test]
    #[should_panic(expected = "PacketBuilder::build called with")]
    fn build_panics_on_event_count_exceeding_cap() {
        let key = [0x42u8; 32];
        let session_id = 0xCAFEu64;
        let pool = ThreadLocalPool::new(2, &key, session_id);
        let mut builder = pool.get();
        // Fabricate `MAX_EVENTS_PER_PACKET + 1` empty events. The
        // payload bytes don't matter for the cap check — `build`
        // must reject before any frame writing.
        let too_many: Vec<Bytes> = (0..=NetHeader::MAX_EVENTS_PER_PACKET as usize)
            .map(|_| Bytes::new())
            .collect();
        let _ = builder.build(0, 0, &too_many, PacketFlags::NONE);
    }

    /// `build_subprotocol` shares the same cap.
    #[test]
    #[should_panic(expected = "PacketBuilder::build_subprotocol called with")]
    fn build_subprotocol_panics_on_event_count_exceeding_cap() {
        let key = [0x42u8; 32];
        let session_id = 0xBABEu64;
        let pool = ThreadLocalPool::new(2, &key, session_id);
        let mut builder = pool.get();
        let too_many: Vec<Bytes> = (0..=NetHeader::MAX_EVENTS_PER_PACKET as usize)
            .map(|_| Bytes::new())
            .collect();
        let _ = builder.build_subprotocol(0, 0, &too_many, PacketFlags::NONE, 1);
    }

    /// Boundary: exactly `MAX_EVENTS_PER_PACKET` events
    /// must be accepted without panic (and without silent
    /// truncation since 2027 fits in `u16`).
    #[test]
    fn build_accepts_exactly_max_events_per_packet() {
        let key = [0x42u8; 32];
        let session_id = 0x4242u64;
        let pool = ThreadLocalPool::new(2, &key, session_id);
        let mut builder = pool.get();
        // The actual event payload size matters because
        // `EventFrame::write_events` will run; use empty events
        // to keep the test cheap. The receiver's `validate()`
        // would reject an event count above `MAX_EVENTS_PER_PACKET`,
        // but the boundary value is inclusive in both the cap
        // and the validator.
        //
        // We test with 1 event (well under the cap, sanity) and
        // also confirm the boundary value would not panic by
        // constructing a vector of zero-byte events at the cap.
        let one_event = vec![Bytes::from_static(b"hi")];
        let _ = builder.build(0, 0, &one_event, PacketFlags::NONE);

        let cap_events: Vec<Bytes> = (0..NetHeader::MAX_EVENTS_PER_PACKET as usize)
            .map(|_| Bytes::new())
            .collect();
        // No panic — boundary inclusive.
        let _ = builder.build(0, 1, &cap_events, PacketFlags::NONE);
    }

    /// PERF_AUDIT §2.6 regression: the in-place framing rewrite
    /// must preserve the wire shape and AEAD seal exactly. We
    /// build a packet via the new path, parse the header out, then
    /// decrypt the in-place payload region with the matching
    /// receiver-side cipher. Any drift between encryption AAD,
    /// nonce derivation, or wire-format byte layout would surface
    /// as a failed decrypt or a length mismatch.
    #[test]
    fn build_roundtrips_through_decrypt_with_in_place_framing() {
        let key = [0x42u8; 32];
        let session_id = 0xDEAD_BEEF_F00D_CAFE_u64;
        let pool = ThreadLocalPool::new(2, &key, session_id);
        let mut builder = pool.get();

        let events: Vec<Bytes> = vec![
            Bytes::from_static(b"first-event-AAAAA"),
            Bytes::from_static(b"second-event-BBBBBBBBB"),
            Bytes::from_static(b"third-CCC"),
        ];
        let stream_id = 0x1234u64;
        let sequence = 0x5678u64;
        let pkt = builder.build(stream_id, sequence, &events, PacketFlags::NONE);

        let header = NetHeader::from_bytes(&pkt[..HEADER_SIZE])
            .expect("header must parse from the in-place-framed packet");
        assert_eq!(header.stream_id, stream_id, "stream_id survives framing");
        assert_eq!(header.sequence, sequence, "sequence survives framing");
        assert_eq!(header.session_id, session_id, "session_id survives framing");
        assert_eq!(
            header.event_count as usize,
            events.len(),
            "event_count must match"
        );

        let payload_len = header.payload_len as usize;
        let total_expected = HEADER_SIZE + payload_len + 16;
        assert_eq!(
            pkt.len(),
            total_expected,
            "wire layout must be [HEADER {HEADER_SIZE}][CIPHERTEXT {payload_len}][TAG 16] — \
             a stray copy or off-by-one would change the total length"
        );

        // The receiver verifies the tag against the same AAD the
        // sender used. `decrypt_in_place` consumes (ciphertext +
        // tag) as one buffer and returns the plaintext length.
        let rx_cipher = PacketCipher::new(&key, session_id);
        let nonce_counter = u64::from_le_bytes(pkt[16..24].try_into().unwrap());
        let aad = header.aad();
        let mut buf = bytes::BytesMut::from(&pkt[HEADER_SIZE..]);
        let plaintext_len = rx_cipher
            .decrypt_in_place(nonce_counter, &aad, &mut buf[..])
            .expect(
                "AEAD decrypt must succeed — any AAD drift between sender and \
                     receiver would surface here",
            );
        assert_eq!(
            plaintext_len, payload_len,
            "decrypted plaintext length must match the wire payload_len"
        );

        // Frames round-trip — same events in same order.
        let recovered =
            EventFrame::read_events(buf.split_to(plaintext_len).freeze(), header.event_count);
        assert_eq!(recovered.len(), events.len());
        for (i, (got, expected)) in recovered.iter().zip(events.iter()).enumerate() {
            assert_eq!(got, expected, "event {i} must round-trip exactly");
        }
    }

    /// PERF_AUDIT §2.6 regression: same property for
    /// `build_subprotocol`. The subprotocol_id rides in the
    /// header's AAD, so any drift there fails AEAD verification
    /// rather than silently passing through.
    #[test]
    fn build_subprotocol_roundtrips_through_decrypt_with_in_place_framing() {
        let key = [0x99u8; 32];
        let session_id = 0x00C0_FFEE_BABE_u64;
        let pool = ThreadLocalPool::new(2, &key, session_id);
        let mut builder = pool.get();

        let events: Vec<Bytes> = vec![
            Bytes::from_static(b"sub-event-1"),
            Bytes::from_static(b"sub-event-2-longer"),
        ];
        let pkt = builder.build_subprotocol(0xAAAA, 0xBBBB, &events, PacketFlags::NONE, 0x33);
        let header = NetHeader::from_bytes(&pkt[..HEADER_SIZE]).expect("subprotocol header parses");
        assert_eq!(header.subprotocol_id, 0x33, "subprotocol_id must survive");

        let rx_cipher = PacketCipher::new(&key, session_id);
        let nonce_counter = u64::from_le_bytes(pkt[16..24].try_into().unwrap());
        let aad = header.aad();
        let mut buf = bytes::BytesMut::from(&pkt[HEADER_SIZE..]);
        let plaintext_len = rx_cipher
            .decrypt_in_place(nonce_counter, &aad, &mut buf[..])
            .expect("subprotocol decrypt must succeed");
        let recovered =
            EventFrame::read_events(buf.split_to(plaintext_len).freeze(), header.event_count);
        assert_eq!(recovered, events, "subprotocol events round-trip");
    }

    /// PERF_AUDIT §2.6 regression: `build()` hands the packet
    /// allocation away via `split().freeze()`, so the next build
    /// reuses (or re-grows) `self.packet` while the previous
    /// packet's `Bytes` is still alive — the path where BytesMut
    /// cannot reclaim and must reallocate. An offset bug in the
    /// in-place framing (header placeholder, payload sub-slice,
    /// tag append) would corrupt the second or third packet, not
    /// the first. Build three back-to-back, keep all alive,
    /// decrypt all three.
    #[test]
    fn build_reuses_buffer_across_packets_while_previous_alive() {
        let key = [0x07u8; 32];
        let session_id = 0x0123_4567_89AB_CDEF_u64;
        let pool = ThreadLocalPool::new(2, &key, session_id);
        let mut builder = pool.get();
        let rx_cipher = PacketCipher::new(&key, session_id);

        let payloads: [&[u8]; 3] = [
            b"packet-one-payload",
            b"packet-two-payload-which-is-a-bit-longer",
            b"p3",
        ];
        // Keep every packet alive across subsequent builds.
        let packets: Vec<Bytes> = payloads
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let events = vec![Bytes::copy_from_slice(p)];
                builder.build(7, i as u64, &events, PacketFlags::NONE)
            })
            .collect();

        let mut prev_counter: Option<u64> = None;
        for (i, pkt) in packets.iter().enumerate() {
            let header = NetHeader::from_bytes(&pkt[..HEADER_SIZE])
                .unwrap_or_else(|| panic!("packet {i} header must parse"));
            assert_eq!(header.sequence, i as u64, "packet {i} sequence");
            assert_eq!(
                pkt.len(),
                HEADER_SIZE + header.payload_len as usize + 16,
                "packet {i} wire layout"
            );

            let nonce_counter = u64::from_le_bytes(pkt[16..24].try_into().unwrap());
            if let Some(prev) = prev_counter {
                assert!(
                    nonce_counter > prev,
                    "nonce counter must be strictly increasing across reused builds \
                     (packet {i}: {nonce_counter} <= {prev})"
                );
            }
            prev_counter = Some(nonce_counter);

            let aad = header.aad();
            let mut buf = bytes::BytesMut::from(&pkt[HEADER_SIZE..]);
            let plaintext_len = rx_cipher
                .decrypt_in_place(nonce_counter, &aad, &mut buf[..])
                .unwrap_or_else(|e| panic!("packet {i} must decrypt after buffer reuse: {e}"));
            let recovered =
                EventFrame::read_events(buf.split_to(plaintext_len).freeze(), header.event_count);
            assert_eq!(recovered.len(), 1, "packet {i} event count");
            assert_eq!(
                recovered[0].as_ref(),
                payloads[i],
                "packet {i} payload must round-trip despite the handed-off allocation"
            );
        }
    }
}
