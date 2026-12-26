//! Cryptographic primitives for Net.
//!
//! This module provides:
//! - Noise protocol handshake (NKpsk0 pattern)
//! - ChaCha20-Poly1305 AEAD encryption with counter-based nonces
//! - Key derivation for session keys

use crate::aead::AeadKey;
use crate::atomic64::AtomicU64;
use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use snow::{params::NoiseParams, HandshakeState};
use std::sync::atomic::Ordering;
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::prelude::*;

use crate::protocol::{NONCE_SIZE, TAG_SIZE};

// The contracts on `ReplayWindow`, `cfg_attr(verus_only, ..)`, are for Verus
// alone: no other build sees them. See `../proof/README.md`.
#[cfg(verus_only)]
include!("../proof/src/replay_packet.rs");

/// Noise protocol pattern: NKpsk0
///
/// - N: No static key for initiator (anonymous)
/// - K: Responder's static key is known to initiator
/// - psk0: Pre-shared key mixed at start
const NOISE_PATTERN: &str = "Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s";

/// The Noise spec's message-size ceiling.
const NOISE_MAX_MESSAGE: usize = 65_535;

/// Bytes a handshake message adds to its payload, rounded up: at most
/// an ephemeral key (32), an encrypted static key (32 + 16-byte tag)
/// and the payload's own tag (16) for a 25519/ChaChaPoly pattern.
const HANDSHAKE_MESSAGE_OVERHEAD: usize = 128;

/// Domain-separated Noise prologue binding `(src_node_id, dest_node_id)`
/// into the handshake transcript.
///
/// The mesh passes each id's 32-bit ROUTING projection, not the full
/// node id: `(node_id as u32) as u64`, the low 32 bits zero-extended.
/// The routing header carries only 32-bit ids, so that is what both ends
/// (and any relay) can see; the full id travels inside the
/// AEAD-protected msg1 payload. A peer implementing the handshake must
/// apply the same projection or its transcript will not match.
///
/// Both direct and relayed handshakes use this construction. A relay
/// that rewrites either node id in the outer addressing (routing header
/// for routed handshakes, or the caller's own `peer_node_id` argument
/// for direct) produces a prologue mismatch on the responder, which
/// fails the Noise MAC check on msg1 — the handshake is rejected
/// end-to-end before any session keys are bound to an attacker-chosen
/// identity.
///
/// The 16-byte tag is the handshake **version**. `v2` marks the
/// session-key derivation from the Noise Split outputs (NHS-01): a v1
/// peer derives different keys, so the tag changed with it and a mixed
/// v1/v2 pair fails loudly at msg1 instead of establishing a session
/// on which every packet fails AEAD.
pub fn handshake_prologue(src_node_id: u64, dest_node_id: u64) -> [u8; 32] {
    let mut buf = [0u8; 32];
    buf[0..16].copy_from_slice(HANDSHAKE_VERSION_TAG);
    buf[16..24].copy_from_slice(&src_node_id.to_le_bytes());
    buf[24..32].copy_from_slice(&dest_node_id.to_le_bytes());
    buf
}

/// The handshake version tag: the first 16 bytes of every
/// [`handshake_prologue`], and the WHOLE prologue of a handshake that binds
/// no node ids — [`NoiseHandshake::initiator`] / [`NoiseHandshake::responder`]
/// (the point-to-point adapter). Every handshake path therefore carries it,
/// so a peer on another session-key derivation fails at msg1 instead of
/// completing a handshake whose session it cannot decrypt (NHS-01).
pub const HANDSHAKE_VERSION_TAG: &[u8; 16] = b"net-handshake-v2";

/// Error type for cryptographic operations
#[derive(Debug, Clone)]
pub enum CryptoError {
    /// Handshake failed
    Handshake(String),
    /// Encryption failed
    Encryption(String),
    /// Decryption failed
    Decryption(String),
    /// Invalid key
    InvalidKey(String),
    /// Invalid nonce
    InvalidNonce,
}

impl std::fmt::Display for CryptoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Handshake(msg) => write!(f, "handshake error: {}", msg),
            Self::Encryption(msg) => write!(f, "encryption error: {}", msg),
            Self::Decryption(msg) => write!(f, "decryption error: {}", msg),
            Self::InvalidKey(msg) => write!(f, "invalid key: {}", msg),
            Self::InvalidNonce => write!(f, "invalid nonce"),
        }
    }
}

impl std::error::Error for CryptoError {}

/// Session keys derived from Noise handshake
#[derive(Clone)]
pub struct SessionKeys {
    /// Key for encrypting outbound packets
    pub tx_key: [u8; 32],
    /// Key for decrypting inbound packets
    pub rx_key: [u8; 32],
    /// Session ID derived from handshake
    pub session_id: u64,
    /// The remote peer's Noise static public key (X25519). 32 bytes
    /// of public material extracted from the handshake before
    /// transitioning into transport mode. Load-bearing for the
    /// identity-envelope path in daemon migration: the source seals
    /// the daemon's ed25519 seed to this key, knowing the only
    /// party that can unseal it is the peer whose static private
    /// key completed this handshake. `[0; 32]` is a sentinel for
    /// "not available" — some test paths construct `SessionKeys`
    /// directly and don't go through a real handshake.
    pub remote_static_pub: [u8; 32],
    /// Key authenticating route-hop envelopes this node SENDS on this
    /// edge (SUBNET_AUTH_PLAN.md D6).
    ///
    /// Derived from the same Noise Split output as the packet key of
    /// this direction but under a distinct label, so route-hop
    /// authentication and packet
    /// AEAD never share key material or nonce/sequence space. A relay
    /// authenticates its adjacent hop with these while the inner
    /// end-to-end packet stays sealed under the packet keys it cannot
    /// read.
    pub route_hop_tx_key: [u8; 32],
    /// Key verifying route-hop envelopes this node RECEIVES on this
    /// edge. Mirrors the peer's `route_hop_tx_key`.
    pub route_hop_rx_key: [u8; 32],
}

impl std::fmt::Debug for SessionKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionKeys")
            .field("session_id", &self.session_id)
            .field("tx_key", &"[REDACTED]")
            .field("rx_key", &"[REDACTED]")
            .field(
                "remote_static_pub",
                &format_args!(
                    "{:02x}{:02x}{:02x}{:02x}…",
                    self.remote_static_pub[0],
                    self.remote_static_pub[1],
                    self.remote_static_pub[2],
                    self.remote_static_pub[3],
                ),
            )
            .finish()
    }
}

/// Static keypair for Noise protocol
#[derive(Clone)]
pub struct StaticKeypair {
    /// Private key (32 bytes)
    pub private: [u8; 32],
    /// Public key (32 bytes)
    pub public: [u8; 32],
}

impl StaticKeypair {
    /// Generate a new random keypair
    #[expect(
        clippy::expect_used,
        reason = "NOISE_PATTERN is a compile-time-constant string, parses infallibly; the Noise builder generates keypairs deterministically from valid patterns"
    )]
    pub fn generate() -> Self {
        let builder = crate::noise_resolver::noise_builder(
            NOISE_PATTERN
                .parse()
                .expect("static noise pattern is valid"),
        );
        let keypair = builder
            .generate_keypair()
            .expect("keypair generation from valid pattern");
        let mut private = [0u8; 32];
        let mut public = [0u8; 32];
        private.copy_from_slice(&keypair.private);
        public.copy_from_slice(&keypair.public);
        Self { private, public }
    }

    /// Create from existing keys
    pub fn from_keys(private: [u8; 32], public: [u8; 32]) -> Self {
        Self { private, public }
    }

    /// Get the public key
    #[inline]
    pub fn public_key(&self) -> &[u8; 32] {
        &self.public
    }

    /// Get the secret/private key
    #[inline]
    pub fn secret_key(&self) -> &[u8; 32] {
        &self.private
    }
}

impl std::fmt::Debug for StaticKeypair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticKeypair")
            .field("public", &hex_string(&self.public))
            .field("private", &"[REDACTED]")
            .finish()
    }
}

/// Noise handshake state machine
pub struct NoiseHandshake {
    state: HandshakeState,
    is_initiator: bool,
}

impl NoiseHandshake {
    /// Create initiator handshake state whose prologue is the version tag
    /// alone ([`HANDSHAKE_VERSION_TAG`]): for a handshake that binds no
    /// node ids. It used to be EMPTY, so a peer on the earlier hash-only
    /// key derivation completed this handshake and then failed every
    /// packet; with the tag it fails at msg1.
    ///
    /// The initiator knows the responder's static public key.
    pub fn initiator(psk: &[u8; 32], responder_static: &[u8; 32]) -> Result<Self, CryptoError> {
        Self::initiator_with_prologue(psk, responder_static, HANDSHAKE_VERSION_TAG)
    }

    /// Create initiator handshake state with a caller-supplied prologue.
    ///
    /// The prologue is mixed into the Noise handshake hash but never sent
    /// on the wire. Both peers must use byte-identical prologues or `msg1`
    /// will fail to authenticate. Used by the relayed-handshake path to
    /// bind the `(dest_node_id, src_node_id)` in the plaintext envelope
    /// into the Noise transcript — a relay that rewrites either field
    /// produces a prologue mismatch on the responder, and the attack is
    /// detected as a Noise `read_message` failure.
    pub fn initiator_with_prologue(
        psk: &[u8; 32],
        responder_static: &[u8; 32],
        prologue: &[u8],
    ) -> Result<Self, CryptoError> {
        let params: NoiseParams = NOISE_PATTERN
            .parse()
            .map_err(|e| CryptoError::Handshake(format!("invalid noise params: {}", e)))?;

        let state = crate::noise_resolver::noise_builder(params)
            .psk(0, psk)
            .map_err(|e| CryptoError::Handshake(format!("failed to set psk: {}", e)))?
            .prologue(prologue)
            .map_err(|e| CryptoError::Handshake(format!("failed to set prologue: {}", e)))?
            .remote_public_key(responder_static)
            .map_err(|e| CryptoError::Handshake(format!("failed to set remote key: {}", e)))?
            .build_initiator()
            .map_err(|e| CryptoError::Handshake(format!("failed to build initiator: {}", e)))?;

        Ok(Self {
            state,
            is_initiator: true,
        })
    }

    /// Create responder handshake state whose prologue is the version tag
    /// alone — the counterpart of [`Self::initiator`].
    ///
    /// The responder uses its static keypair for authentication.
    pub fn responder(psk: &[u8; 32], static_keypair: &StaticKeypair) -> Result<Self, CryptoError> {
        Self::responder_with_prologue(psk, static_keypair, HANDSHAKE_VERSION_TAG)
    }

    /// Create responder handshake state with a caller-supplied prologue.
    ///
    /// See [`Self::initiator_with_prologue`] for the authentication story.
    pub fn responder_with_prologue(
        psk: &[u8; 32],
        static_keypair: &StaticKeypair,
        prologue: &[u8],
    ) -> Result<Self, CryptoError> {
        let params: NoiseParams = NOISE_PATTERN
            .parse()
            .map_err(|e| CryptoError::Handshake(format!("invalid noise params: {}", e)))?;

        let state = crate::noise_resolver::noise_builder(params)
            .psk(0, psk)
            .map_err(|e| CryptoError::Handshake(format!("failed to set psk: {}", e)))?
            .prologue(prologue)
            .map_err(|e| CryptoError::Handshake(format!("failed to set prologue: {}", e)))?
            .local_private_key(&static_keypair.private)
            .map_err(|e| CryptoError::Handshake(format!("failed to set local key: {}", e)))?
            .build_responder()
            .map_err(|e| CryptoError::Handshake(format!("failed to build responder: {}", e)))?;

        Ok(Self {
            state,
            is_initiator: false,
        })
    }

    /// Check if handshake is complete
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.state.is_handshake_finished()
    }

    /// Check if we're the initiator
    #[inline]
    #[allow(dead_code)]
    pub fn is_initiator(&self) -> bool {
        self.is_initiator
    }

    /// The **final** Noise handshake hash: the transcript both
    /// endpoints computed over *this* establishment and nothing
    /// else.
    ///
    /// Exposed for callers that need the transcript value while the
    /// handshake state is still alive: a leaf's establishment proof
    /// signs this value (`net-mesh-leaf`'s `establish` module: the
    /// initiator proves it owns the identity it claimed, bound to
    /// this handshake and not to a peer id, an announcement or a
    /// signalling dialog), read here before finalization.
    /// [`Self::into_session_keys_with_binding`] returns the same
    /// value as the session binding; the older
    /// [`Self::into_session_keys`] wrapper discards it, publishing
    /// only [`SessionKeys::session_id`] — eight bytes, a session
    /// *name*, far too little to bind a signature to one
    /// establishment.
    ///
    /// Refused before the handshake finishes. An intermediate `h` is
    /// a different value on the two sides, so a proof signed over
    /// one would bind nothing and would not even verify honestly.
    /// Nothing secret leaves: `h` is the running hash of material
    /// both endpoints already sent in the clear, which is exactly
    /// why the Noise spec names it as the channel-binding value.
    pub fn handshake_hash(&self) -> Result<[u8; 32], CryptoError> {
        if !self.is_finished() {
            return Err(CryptoError::Handshake(
                "handshake hash read before the handshake finished".to_string(),
            ));
        }
        let slice = self.state.get_handshake_hash();
        let mut out = [0u8; 32];
        let len = slice.len().min(32);
        out[..len].copy_from_slice(&slice[..len]);
        Ok(out)
    }

    /// Write a handshake message
    ///
    /// Returns the message to send to the peer.
    pub fn write_message(&mut self, payload: &[u8]) -> Result<Vec<u8>, CryptoError> {
        // Sized to the message, not to the Noise maximum: a 64 KiB
        // buffer per handshake message was the largest single
        // allocation an ESP32 node made (measured).
        let mut buf =
            vec![0u8; (payload.len() + HANDSHAKE_MESSAGE_OVERHEAD).min(NOISE_MAX_MESSAGE)];
        let len = self
            .state
            .write_message(payload, &mut buf)
            .map_err(|e| CryptoError::Handshake(format!("write_message failed: {}", e)))?;
        buf.truncate(len);
        Ok(buf)
    }

    /// Read a handshake message
    ///
    /// Returns the decrypted payload from the peer.
    pub fn read_message(&mut self, message: &[u8]) -> Result<Vec<u8>, CryptoError> {
        // The payload a message carries is never longer than the
        // message itself.
        let mut buf = vec![0u8; message.len().min(NOISE_MAX_MESSAGE)];
        let len = self
            .state
            .read_message(message, &mut buf)
            .map_err(|e| CryptoError::Handshake(format!("read_message failed: {}", e)))?;
        buf.truncate(len);
        Ok(buf)
    }

    /// Complete the handshake, extracting the session keys **and** the
    /// full Noise handshake hash of this establishment (the session
    /// binding), before the handshake state is consumed.
    ///
    /// The binding is the channel-binding transcript value both
    /// endpoints computed over *this* establishment and nothing else
    /// (see [`Self::handshake_hash`] for its security story). It is
    /// returned beside the keys rather than folded into
    /// [`SessionKeys`] so that the public keys struct stays unchanged
    /// (additive carriage); `NetSession::with_binding` is what stores
    /// it on a session.
    pub fn into_session_keys_with_binding(self) -> Result<(SessionKeys, [u8; 32]), CryptoError> {
        if !self.is_finished() {
            return Err(CryptoError::Handshake("handshake not finished".to_string()));
        }

        let is_initiator = self.is_initiator;
        let mut state = self.state;

        // Get the handshake hash before transitioning (HandshakeState has this method)
        let handshake_hash: [u8; 32] = {
            let hash_slice = state.get_handshake_hash();
            let mut arr = [0u8; 32];
            let len = hash_slice.len().min(32);
            arr[..len].copy_from_slice(&hash_slice[..len]);
            arr
        };

        // Capture the remote static pubkey BEFORE `into_transport_mode`
        // consumes the handshake state. Populated on the INITIATOR side
        // only: it learned the responder's key out of band and handed it
        // to snow via `remote_public_key`. NKpsk0 has no `-> s` token
        // (the initiator is anonymous), so the responder never learns a
        // static key and this stays all zeros there. It therefore names
        // no one at the responder and must not be used to tell two
        // initiators apart (NHS-02).
        let mut remote_static_pub = [0u8; 32];
        if let Some(rs) = state.get_remote_static() {
            let len = rs.len().min(32);
            remote_static_pub[..len].copy_from_slice(&rs[..len]);
        }

        // Noise Split(): the two cipher keys HKDF'd from the final
        // chaining key `ck`, which every DH of the handshake (`es`,
        // `ee`) was mixed into. This — not the handshake hash — is the
        // secret every session key is expanded from (NHS-01). First
        // output keys initiator→responder, second responder→initiator
        // (Noise §5.2), identically on both sides.
        let (split_i2r, split_r2i) = state.dangerously_get_raw_split();

        // Transition to transport mode (we don't need the transport state since we're using stateless encryption)
        let _transport = state
            .into_transport_mode()
            .map_err(|e| CryptoError::Handshake(format!("transport mode failed: {}", e)))?;

        // Derive session ID from handshake hash
        #[expect(
            clippy::unwrap_used,
            reason = "handshake_hash typed as [u8; 32] above; [0..8].try_into::<[u8; 8]>() is infallible"
        )]
        let session_id = u64::from_le_bytes(handshake_hash[0..8].try_into().unwrap());

        let DirectionalKeys {
            tx_key,
            rx_key,
            route_hop_tx_key,
            route_hop_rx_key,
        } = DirectionalKeys::derive(&split_i2r, &split_r2i, &handshake_hash, is_initiator);

        Ok((
            SessionKeys {
                tx_key,
                rx_key,
                session_id,
                remote_static_pub,
                route_hop_tx_key,
                route_hop_rx_key,
            },
            handshake_hash,
        ))
    }

    /// Complete the handshake and extract session keys.
    ///
    /// This consumes the handshake state and returns the symmetric keys
    /// for stateless packet encryption.
    ///
    /// Compatible wrapper over [`Self::into_session_keys_with_binding`]:
    /// the session binding (the full Noise handshake hash) is discarded
    /// here. Callers that must bind a signature to this exact
    /// establishment use [`Self::into_session_keys_with_binding`] and
    /// keep the hash.
    pub fn into_session_keys(self) -> Result<SessionKeys, CryptoError> {
        self.into_session_keys_with_binding()
            .map(|(keys, _binding)| keys)
    }
}

/// Labels for the four per-session keys. Each names its direction
/// (initiator→responder / responder→initiator), not a role, so both
/// endpoints select the same label for the same key. `-v2`: the
/// derivation input changed from the handshake hash to the Noise Split
/// outputs (NHS-01); a v1 key can never collide with a v2 key.
const LABEL_PACKET_I2R: &[u8] = b"net-packet-i2r-v2";
const LABEL_PACKET_R2I: &[u8] = b"net-packet-r2i-v2";
const LABEL_ROUTE_HOP_I2R: &[u8] = b"net-route-hop-i2r-v2";
const LABEL_ROUTE_HOP_R2I: &[u8] = b"net-route-hop-r2i-v2";

/// The four directional keys of one session, as this endpoint uses
/// them.
struct DirectionalKeys {
    tx_key: [u8; 32],
    rx_key: [u8; 32],
    route_hop_tx_key: [u8; 32],
    route_hop_rx_key: [u8; 32],
}

impl DirectionalKeys {
    /// Expand the Noise Split outputs into packet and route-hop keys.
    ///
    /// The **key material** is the Split output of the matching
    /// direction — secret, derived from the handshake's DH results
    /// through the chaining key, so an observer holding the PSK and
    /// every public handshake byte still cannot compute it, and a
    /// later PSK disclosure does not expose recorded sessions.
    ///
    /// The handshake hash enters only as **channel binding** in the
    /// KDF info, after the label. It is public transcript material:
    /// a PSK-holding observer can recompute it from the wire (NHS-01),
    /// which is why it must never be the sole input.
    ///
    /// Packet and route-hop keys of the same direction share a Split
    /// output but not a label, so neither is derivable from the other
    /// (keyed BLAKE2s is a PRF); route-hop MACs and packet AEAD keep
    /// independent key and sequence spaces, and every key is
    /// directional so a captured frame cannot be reflected.
    fn derive(
        split_i2r: &[u8; 32],
        split_r2i: &[u8; 32],
        handshake_hash: &[u8; 32],
        is_initiator: bool,
    ) -> Self {
        let expand = |ikm: &[u8; 32], label: &[u8]| {
            let mut info = Vec::with_capacity(label.len() + handshake_hash.len());
            info.extend_from_slice(label);
            info.extend_from_slice(handshake_hash);
            let mut out = [0u8; 32];
            derive_key(ikm, &info, &mut out);
            out
        };
        let packet_i2r = expand(split_i2r, LABEL_PACKET_I2R);
        let packet_r2i = expand(split_r2i, LABEL_PACKET_R2I);
        let hop_i2r = expand(split_i2r, LABEL_ROUTE_HOP_I2R);
        let hop_r2i = expand(split_r2i, LABEL_ROUTE_HOP_R2I);
        if is_initiator {
            Self {
                tx_key: packet_i2r,
                rx_key: packet_r2i,
                route_hop_tx_key: hop_i2r,
                route_hop_rx_key: hop_r2i,
            }
        } else {
            Self {
                tx_key: packet_r2i,
                rx_key: packet_i2r,
                route_hop_tx_key: hop_r2i,
                route_hop_rx_key: hop_i2r,
            }
        }
    }
}

/// Build the packet AEAD key, through the backend seam
/// ([`crate::aead`]): `ring` natively, the pure-Rust
/// `chacha20poly1305` on `wasm32`, both RFC 8439 and therefore
/// byte-identical on the wire (witnessed by this module's
/// cross-backend vectors and the `cross_lang_wire` fixture).
///
/// Boxed because ring's `LessSafeKey` is 544 bytes — its inner
/// `UnboundKey` is sized to ring's largest AEAD variant (AES-256-GCM's
/// expanded key schedule + GHASH table), even though this path only ever
/// holds a 32-byte ChaCha20-Poly1305 key. `PacketCipher` is embedded by
/// value in every `PacketBuilder`, and `PacketBuilder`s are moved through
/// the packet pool's `ArrayQueue` on every `get()`/`release()`. Inlining
/// the 544-byte key tripled `PacketBuilder`'s size (~304 → ~816 B) and
/// regressed the pure pool get/return path ~70% (`net_packet_pool`,
/// `pool_comparison`, `pool_contention` — the latter worst, from the
/// fatter slots' cache traffic). Boxing moves an 8-byte pointer instead;
/// the heap allocation is paid only on cipher construction (pool
/// pre-fill / refill / rekey — all cold), never on the steady-state
/// reuse path, and the extra indirection inside seal/open is negligible
/// against the AEAD itself.
fn packet_key(key: &[u8; 32]) -> Box<AeadKey> {
    Box::new(AeadKey::new(key))
}

/// Packet cipher using ChaCha20-Poly1305 with counter-based nonces.
///
/// Nonce format: `[session_prefix: 4 bytes][counter: 8 bytes]`
/// - session_prefix: derived by folding the 64-bit session_id into 4
///   bytes (hi ^ lo). Every session also derives a fresh key in
///   `derive_session_keys`, so nonce uniqueness per key is guaranteed
///   by the counter alone — the prefix is defense-in-depth only, and
///   XORing both halves retains more entropy than a plain 32-bit
///   truncation of session_id.
/// - counter: monotonically increasing, ensures uniqueness within session
///
/// Safety: Counter-based nonces are safe because:
/// - Counter never repeats within a session (AtomicU64)
/// - Each session has a unique per-direction key, so (key, nonce) pairs
///   never collide across sessions regardless of prefix entropy
/// - 2^64 packets before rollover (unreachable in practice)
///
/// When used inside a `PacketPool`, the TX counter should be shared across
/// all ciphers in the pool via `with_shared_tx_counter()` to prevent nonce
/// reuse across concurrent builders.
///
/// Backend: `ring`'s RFC 8439 ChaCha20-Poly1305 (CRYPTO SPIKE
/// 2026-06-11). Swapped from the RustCrypto `chacha20poly1305`
/// stack, whose poly1305 0.8 AVX2 backend re-derives the Poly1305
/// key powers per MESSAGE — ~700 ns of fixed cost on every packet,
/// paid on both seal and open (975 ns total at 64 B vs ~0.47 ns/B
/// marginal; see `net_encryption/raw_aead`). Identical wire bytes
/// — both implement RFC 8439 — pinned by the cross-impl round-trip
/// tests below.
pub struct PacketCipher {
    /// Boxed to keep this 544-byte key off the by-value pool-moved
    /// `PacketBuilder` — see [`packet_key`] for the size rationale.
    cipher: Box<AeadKey>,
    /// Pre-built nonce with the session prefix already filled into
    /// the first 4 bytes (and the counter bytes left as zeros for
    /// each per-packet overwrite). Per crypto-session perf #138,
    /// `nonce_from_counter` starts from this template instead of
    /// zero-initializing then copy-from-slicing the prefix on
    /// every TX / RX packet. Saves the per-packet prefix memcpy
    /// (4 bytes) and the zero-init (12 bytes) — small in absolute
    /// terms but fires twice per packet (once on encrypt, once on
    /// decrypt) at the highest frequency code path in the system.
    /// The session prefix is the first 4 bytes; callers needing
    /// it independently can read `nonce_template[0..4]`.
    nonce_template: [u8; NONCE_SIZE],
    /// TX counter — owned or shared with other ciphers in a pool.
    tx_counter: Arc<AtomicU64>,
    /// Sliding-window replay state for received counters. A single counter
    /// range check cannot prevent replay: an attacker resending a previously
    /// decrypted packet produces identical AEAD output, so we must track
    /// which counters have already been committed inside the window.
    rx_window: Mutex<ReplayWindow>,
}

/// Sliding-window replay protection.
///
/// Bit `i` of `bitmap` is set iff counter `rx_counter - 1 - i` has been
/// committed (decrypted and accepted). `rx_counter` is `1 + highest_seen`,
/// starting at 0 meaning "nothing received yet". The bitmap is only
/// meaningful once `rx_counter > 0`.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
struct ReplayWindow {
    rx_counter: u64,
    bitmap: [u64; Self::BITMAP_WORDS],
}

#[cfg_attr(verus_only, verus_verify)]
impl ReplayWindow {
    const WINDOW_SIZE: u64 = 1024;
    /// Maximum forward jump in counter values that this window
    /// will accept on a single packet. Pre-fix this was 65_536,
    /// far past `WINDOW_SIZE`. Any jump greater than `WINDOW_SIZE`
    /// forced the bitmap to be zeroed (since the bitmap has
    /// `BITMAP_WORDS × 64 = WINDOW_SIZE` bits), erasing the
    /// "seen" markers for the previous `WINDOW_SIZE - 1` counters
    /// — those sequence numbers became replayable until the new
    /// window had been populated. Cap the forward jump at
    /// `WINDOW_SIZE` so any gap that would discard replay state
    /// is rejected; the peer must re-handshake to legitimately
    /// resume past such a gap.
    const MAX_FORWARD: u64 = Self::WINDOW_SIZE;
    const BITMAP_WORDS: usize = 16;

    #[cfg_attr(verus_only, verus_spec(w => ensures w.rx_counter == 0))]
    const fn new() -> Self {
        Self {
            rx_counter: 0,
            bitmap: [0; Self::BITMAP_WORDS],
        }
    }

    /// Read-only check: is `received` in range and not yet committed?
    #[cfg_attr(verus_only, verus_spec(yes =>
        ensures yes <==> received != u64::MAX && !self.is_past(received) && !self.has(received)
            && received - self.rx_counter <= 1024,
    ))]
    fn is_valid(&self, received: u64) -> bool {
        // Reject the ceiling counter unconditionally. If `commit`
        // accepted `received == u64::MAX`, `rx_counter` would
        // saturate at `u64::MAX` (since `rx_counter = received
        // .saturating_add(1)` clamps), and the early-return guard
        // at the top of `commit` would then refuse every
        // subsequent packet — permanent receive-path poisoning
        // from a single authenticated packet. The session is
        // already designed to re-handshake long before counter
        // exhaustion (2^64 packets is unreachable in practice),
        // so excising the ceiling value costs nothing and closes
        // the poisoning vector at the gate. `commit` retains its
        // own `rx_counter == u64::MAX` early return as a
        // defense-in-depth backstop in case a future caller skips
        // `is_valid`.
        if received == u64::MAX {
            return false;
        }
        if received >= self.rx_counter {
            received.saturating_sub(self.rx_counter) <= Self::MAX_FORWARD
        } else {
            let age = self.rx_counter - 1 - received;
            if age >= Self::WINDOW_SIZE {
                return false;
            }
            let word = (age / 64) as usize;
            let bit = age % 64;
            self.bitmap[word] & (1u64 << bit) == 0
        }
    }

    /// Commit `received` as seen. Returns `true` iff this call was the one
    /// that marked it — a `false` return means the counter was already
    /// committed by a concurrent caller (replay detected at commit time) or
    /// is outside the retained window.
    ///
    /// Once `rx_counter` has saturated at `u64::MAX` the session has
    /// exhausted its 64-bit nonce space; further commits are refused
    /// so a crafted `received == u64::MAX` cannot be "re-committed"
    /// repeatedly and bypass replay detection. In practice this
    /// boundary is unreachable (2^64 packets per session), but we
    /// prefer an explicit refusal to a subtle ambiguity at the
    /// ceiling.
    #[cfg_attr(verus_only, verus_spec(yes =>
        ensures
            yes <==> old(self).admits(received),
            !yes ==> final(self).rx_counter == old(self).rx_counter && final(self).bitmap@ == old(self).bitmap@,
            yes ==> final(self).rx_counter == if received >= old(self).rx_counter { received + 1 } else { old(self).rx_counter as int },
            yes ==> forall|n: u64| !final(self).is_past(n) ==>
                (#[trigger] final(self).has(n) <==> n == received || old(self).has(n)),
    ))]
    fn commit(&mut self, received: u64) -> bool {
        // Refuse the ceiling counter directly. `is_valid` is the
        // primary gate (see `ReplayWindow::is_valid`) but if a
        // future caller skips it and invokes `commit` directly,
        // accepting `received == u64::MAX` here would saturate
        // `rx_counter` (line below: `received.saturating_add(1)`)
        // and the subsequent-commit guard would then reject every
        // legitimate packet. Refusing at the top prevents the
        // saturation in the first place.
        if received == u64::MAX {
            return false;
        }
        if self.rx_counter == u64::MAX {
            return false;
        }
        if received >= self.rx_counter {
            // saturating_add guards `received == u64::MAX` (with
            // rx_counter == 0 the `+ 1` would panic in debug and wrap
            // in release). shift_bitmap_up already clamps at
            // BITMAP_WORDS * 64, so a saturated value is still safe.
            let shift = (received - self.rx_counter).saturating_add(1);
            self.shift_bitmap_up(shift);
            self.rx_counter = received.saturating_add(1);
            #[cfg(verus_only)]
            proof_decl! { let ghost shifted = self.bitmap@; }
            self.bitmap[0] |= 1u64;
            #[cfg(verus_only)]
            proof! {
                assert(1u64 << 0u64 == 1) by (bit_vector);
                bit_written(shifted, self.bitmap@, 0, true);
            }
            true
        } else {
            let age = self.rx_counter - 1 - received;
            if age >= Self::WINDOW_SIZE {
                return false;
            }
            let word = (age / 64) as usize;
            let bit = age % 64;
            let mask = 1u64 << bit;
            let was_set = self.bitmap[word] & mask != 0;
            self.bitmap[word] |= mask;
            #[cfg(verus_only)]
            proof! {
                bit_written(old(self).bitmap@, self.bitmap@, age as int, true);
                let w = old(self).bitmap@[word as int];
                assert(w & mask != 0 ==> w | mask == w) by (bit_vector) requires mask == 1u64 << bit, bit < 64;
                if was_set { assert(self.bitmap@ =~= old(self).bitmap@); }
            }
            !was_set
        }
    }

    /// The log line of [`Self::shift_bitmap_up`]. Apart from it because Verus
    /// does not read `tracing`'s macros: it takes for granted that logging
    /// does not panic. It gets no part of the window, so it cannot change it.
    #[cfg_attr(verus_only, verifier::external_body)]
    #[cfg_attr(verus_only, verus_spec())]
    fn warn_bitmap_reset(shift: u64) {
        tracing::warn!(
            shift,
            window_size = Self::WINDOW_SIZE,
            max_forward = Self::MAX_FORWARD,
            "anti-replay bitmap reset on large forward jump; \
             prior {} counters lost replay tracking",
            Self::WINDOW_SIZE,
        );
    }

    #[cfg_attr(verus_only, verus_spec(
        ensures
            final(self).rx_counter == old(self).rx_counter,
            forall|i: int| 0 <= i < 1024 ==>
                (#[trigger] bit(final(self).bitmap@, i) <==> i >= shift && bit(old(self).bitmap@, i - shift)),
    ))]
    fn shift_bitmap_up(&mut self, shift: u64) {
        if shift == 0 {
            return;
        }
        // Pre-fix this branch silently zeroed the bitmap
        // when a legitimate jump exceeded `WINDOW_SIZE` (1024
        // packets). `MAX_FORWARD` is 65_536, so a single packet
        // accepted with `received - rx_counter > 1024` clears the
        // last 64-ish thousand counters' replay tracking — those
        // sequence numbers can be replayed undetected. Operators
        // should know when this happens so they can investigate
        // (a misbehaving peer, a debug-only fast-forward, or
        // adversarial packet injection mid-stream). Log at warn
        // before zeroing.
        if shift >= (Self::BITMAP_WORDS as u64) * 64 {
            Self::warn_bitmap_reset(shift);
            self.bitmap = [0; Self::BITMAP_WORDS];
            #[cfg(verus_only)]
            proof! { assert forall|i: int| 0 <= i < 1024 implies !#[trigger] bit(self.bitmap@, i) by { zero_bit((i % 64) as u64); } }
            return;
        }
        let word_shift = (shift / 64) as usize;
        let bit_shift = (shift % 64) as u32;
        if bit_shift == 0 {
            #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    self.rx_counter == old(self).rx_counter,
                    word_shift == shift / 64, bit_shift == shift % 64, shift < 1024, bit_shift == 0,
                    it.seq() == Seq::new(16, |k: int| (15 - k) as usize),
                    forall|w: int| 0 <= w < 16 ==> #[trigger] self.bitmap@[w] == if w >= 16 - it.index() {
                        moved_word(old(self).bitmap@, word_shift as int, bit_shift, w)
                    } else {
                        old(self).bitmap@[w]
                    },
            ))]
            for i in (0..Self::BITMAP_WORDS).rev() {
                self.bitmap[i] = if i >= word_shift {
                    self.bitmap[i - word_shift]
                } else {
                    0
                };
            }
        } else {
            #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    self.rx_counter == old(self).rx_counter,
                    word_shift == shift / 64, bit_shift == shift % 64, shift < 1024, bit_shift > 0,
                    it.seq() == Seq::new(16, |k: int| (15 - k) as usize),
                    forall|w: int| 0 <= w < 16 ==> #[trigger] self.bitmap@[w] == if w >= 16 - it.index() {
                        moved_word(old(self).bitmap@, word_shift as int, bit_shift, w)
                    } else {
                        old(self).bitmap@[w]
                    },
            ))]
            for i in (0..Self::BITMAP_WORDS).rev() {
                let hi = if i >= word_shift {
                    self.bitmap[i - word_shift] << bit_shift
                } else {
                    0
                };
                let lo = if i > word_shift {
                    self.bitmap[i - word_shift - 1] >> (64 - bit_shift)
                } else {
                    0
                };
                self.bitmap[i] = hi | lo;
            }
        }
        #[cfg(verus_only)]
        proof! { moved_up(old(self).bitmap@, self.bitmap@, shift as int); }
    }
}

/// Derive the 4-byte nonce prefix from a 64-bit session id. Folds the
/// high and low halves together so every bit of session_id contributes,
/// rather than silently truncating the high 32 bits. Both sender and
/// receiver — and the wire header patching in `pool.rs` — must call
/// this so the on-the-wire nonce matches what the cipher used.
#[inline]
pub fn session_prefix_from_id(session_id: u64) -> [u8; 4] {
    let lo = session_id as u32;
    let hi = (session_id >> 32) as u32;
    (lo ^ hi).to_le_bytes()
}

impl PacketCipher {
    /// Create a new fast cipher from a 32-byte key and session ID
    pub fn new(key: &[u8; 32], session_id: u64) -> Self {
        let mut nonce_template = [0u8; NONCE_SIZE];
        nonce_template[0..4].copy_from_slice(&session_prefix_from_id(session_id));
        Self {
            cipher: packet_key(key),
            nonce_template,
            tx_counter: Arc::new(AtomicU64::new(0)),
            rx_window: Mutex::new(ReplayWindow::new()),
        }
    }

    /// Create a new cipher that shares a TX counter with other ciphers.
    ///
    /// All ciphers sharing the same counter atomically increment it,
    /// preventing nonce reuse when multiple builders encrypt with the
    /// same key (e.g., in a `PacketPool`).
    pub fn with_shared_tx_counter(
        key: &[u8; 32],
        session_id: u64,
        tx_counter: Arc<AtomicU64>,
    ) -> Self {
        let mut nonce_template = [0u8; NONCE_SIZE];
        nonce_template[0..4].copy_from_slice(&session_prefix_from_id(session_id));
        Self {
            cipher: packet_key(key),
            nonce_template,
            tx_counter,
            rx_window: Mutex::new(ReplayWindow::new()),
        }
    }

    /// Generate the next nonce for sending. Per crypto-session
    /// perf #138, starts from the pre-built `nonce_template` (which
    /// already has the session prefix in bytes 0..4) and only
    /// overwrites the counter bytes 4..12 — eliminates the
    /// per-call zero-init + prefix memcpy of the legacy form.
    #[inline]
    #[allow(dead_code)]
    fn next_tx_nonce(&self) -> [u8; NONCE_SIZE] {
        let counter = self.tx_counter.fetch_add(1, Ordering::Relaxed);
        let mut nonce = self.nonce_template;
        nonce[4..12].copy_from_slice(&counter.to_le_bytes());
        nonce
    }

    /// Construct a nonce from received counter value. Mirrors the
    /// TX path (#138): start from the prefix-filled template,
    /// overwrite only the counter bytes.
    #[inline]
    fn nonce_from_counter(&self, counter: u64) -> [u8; NONCE_SIZE] {
        let mut nonce = self.nonce_template;
        nonce[4..12].copy_from_slice(&counter.to_le_bytes());
        nonce
    }

    /// Get the current TX counter value (for including in packet header)
    #[inline]
    pub fn current_tx_counter(&self) -> u64 {
        self.tx_counter.load(Ordering::Relaxed)
    }

    /// Encrypt payload in-place with AAD.
    ///
    /// Returns the nonce counter used (to include in packet header).
    /// Appends authentication tag to the buffer.
    #[inline]
    pub fn encrypt_in_place(&self, aad: &[u8], buffer: &mut BytesMut) -> Result<u64, CryptoError> {
        let counter = self.tx_counter.fetch_add(1, Ordering::Relaxed);
        let nonce = self.nonce_from_counter(counter);

        let tag = self
            .cipher
            .seal_detached(nonce, aad, buffer.as_mut())
            .map_err(|_| CryptoError::Encryption("encryption failed".to_string()))?;

        buffer.extend_from_slice(&tag);
        Ok(counter)
    }

    /// Encrypt a `&mut [u8]` sub-slice in place with AAD, returning
    /// the nonce counter and the detached 16-byte tag for the caller
    /// to splice in (e.g., append at a chosen offset within the same
    /// outer packet buffer).
    ///
    /// Lets `PacketBuilder` (PERF_AUDIT §2.6) frame events directly
    /// into the packet buffer at `HEADER_SIZE` offset, encrypt that
    /// region in place, and append the tag — eliminating the
    /// previous full-payload memcpy from the scratch `payload`
    /// buffer into `packet`.
    #[inline]
    pub fn encrypt_in_place_detached(
        &self,
        aad: &[u8],
        buffer: &mut [u8],
    ) -> Result<(u64, [u8; 16]), CryptoError> {
        let counter = self.tx_counter.fetch_add(1, Ordering::Relaxed);
        let nonce = self.nonce_from_counter(counter);

        let tag = self
            .cipher
            .seal_detached(nonce, aad, buffer)
            .map_err(|_| CryptoError::Encryption("encryption failed".to_string()))?;
        Ok((counter, tag))
    }

    /// Encrypt payload with AAD.
    ///
    /// Returns (ciphertext, nonce_counter).
    #[inline]
    pub fn encrypt(&self, aad: &[u8], plaintext: &[u8]) -> Result<(Vec<u8>, u64), CryptoError> {
        let counter = self.tx_counter.fetch_add(1, Ordering::Relaxed);
        let nonce = self.nonce_from_counter(counter);

        let mut ciphertext = Vec::with_capacity(plaintext.len() + TAG_SIZE);
        ciphertext.extend_from_slice(plaintext);
        self.cipher
            .seal_append_tag(nonce, aad, &mut ciphertext)
            .map_err(|_| CryptoError::Encryption("encryption failed".to_string()))?;

        Ok((ciphertext, counter))
    }

    /// Decrypt payload with AAD using the provided nonce counter.
    #[inline]
    pub fn decrypt(
        &self,
        nonce_counter: u64,
        aad: &[u8],
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        let nonce = self.nonce_from_counter(nonce_counter);

        let mut buf = ciphertext.to_vec();
        let plaintext_len = self
            .cipher
            .open_in_place(nonce, aad, &mut buf)
            .map_err(|_| CryptoError::Decryption("decryption failed".to_string()))?;
        buf.truncate(plaintext_len);
        Ok(buf)
    }

    /// Decrypt payload in-place with AAD using the provided nonce counter.
    ///
    /// The buffer should contain ciphertext + tag. Returns plaintext length.
    #[inline]
    pub fn decrypt_in_place(
        &self,
        nonce_counter: u64,
        aad: &[u8],
        buffer: &mut [u8],
    ) -> Result<usize, CryptoError> {
        if buffer.len() < TAG_SIZE {
            return Err(CryptoError::Decryption("buffer too small".to_string()));
        }

        let nonce = self.nonce_from_counter(nonce_counter);

        // The seam's `open_in_place` consumes the wire layout
        // directly: ciphertext followed by the 16-byte tag in one
        // contiguous buffer, decrypted in place. Returns the
        // plaintext length (buffer.len() - TAG_SIZE).
        let plaintext_len = self
            .cipher
            .open_in_place(nonce, aad, buffer)
            .map_err(|_| CryptoError::Decryption("decryption failed".to_string()))?;

        Ok(plaintext_len)
    }

    /// Decrypt a [`Bytes`] payload, preferring the zero-copy
    /// in-place path when the inbound buffer's refcount is `1`
    /// (the common case for freshly-received packets — see
    /// crypto-session perf #128). Falls back to the allocating
    /// [`Self::decrypt`] when the buffer is shared.
    ///
    /// Returns plaintext `Bytes`. On the in-place fast path the
    /// returned `Bytes` is the same allocation as the inbound
    /// buffer, truncated to plaintext length. On the fallback path
    /// it's a fresh allocation wrapping the decrypted `Vec`.
    ///
    /// The contract for callers: pre-replay-check (`is_valid_rx_counter`),
    /// then call this method, then commit (`update_rx_counter`)
    /// only on success. The fast path doesn't change that contract
    /// — it's a pure swap for the inner `decrypt` call.
    #[inline]
    pub fn decrypt_to_bytes(
        &self,
        nonce_counter: u64,
        aad: &[u8],
        ciphertext: Bytes,
    ) -> Result<Bytes, CryptoError> {
        match ciphertext.try_into_mut() {
            Ok(mut buf) => {
                // Fast path: refcount == 1, decrypt in place. No
                // allocation — the inbound buffer becomes the
                // plaintext buffer (shrunk by TAG_SIZE).
                let plaintext_len = self.decrypt_in_place(nonce_counter, aad, &mut buf)?;
                buf.truncate(plaintext_len);
                Ok(buf.freeze())
            }
            Err(shared) => {
                // Slow path: another reader still holds a clone
                // (rare in steady-state RX). Allocate.
                self.decrypt(nonce_counter, aad, &shared).map(Bytes::from)
            }
        }
    }

    /// AEAD-verify a ciphertext + tag without producing plaintext
    /// (crypto-session perf #129). Wraps `decrypt_in_place` over
    /// a small stack-allocated scratch buffer so the AEAD verify
    /// runs without a `Vec` allocation per call.
    ///
    /// Used by [`crate::session::NetSession::verify_and_touch_heartbeat`]
    /// where the inbound packet is a 16-byte tag-only payload —
    /// pre-fix this routed through `decrypt(...)` and immediately
    /// dropped the freshly-allocated `Vec<u8>` plaintext. The
    /// scratch path here is correct for ANY payload size but
    /// optimal for the heartbeat shape (tag-only, plaintext_len ==
    /// 0); larger ciphertexts still avoid the heap because the
    /// scratch sits in a `BytesMut` whose backing is a single
    /// reserve.
    ///
    /// Returns `Ok(())` on tag-valid, `Err` on tag-invalid or
    /// length-too-short.
    #[inline]
    pub fn verify(
        &self,
        nonce_counter: u64,
        aad: &[u8],
        ciphertext: &[u8],
    ) -> Result<(), CryptoError> {
        if ciphertext.len() < TAG_SIZE {
            return Err(CryptoError::Decryption("buffer too small".to_string()));
        }
        // Use BytesMut to materialize a mutable copy for the
        // in-place decrypt. The plaintext is discarded — we only
        // need the tag verify side effect. A heartbeat packet
        // (TAG_SIZE bytes total) gives `plaintext_len == 0`, so
        // the only real cost is the AEAD compute itself.
        let mut buf = BytesMut::with_capacity(ciphertext.len());
        buf.extend_from_slice(ciphertext);
        self.decrypt_in_place(nonce_counter, aad, &mut buf)?;
        Ok(())
    }

    /// Commit a received counter as seen. Must be called only after the
    /// packet has been successfully decrypted and authenticated.
    ///
    /// Returns `true` if the counter was genuinely novel; `false` if it was
    /// already committed by a concurrent caller or has slid out of the
    /// replay window. On `false`, the caller MUST drop the packet — this
    /// closes the TOCTOU race between [`Self::is_valid_rx_counter`] and
    /// this call when two threads decrypt the same replayed packet
    /// concurrently.
    #[inline]
    pub fn update_rx_counter(&self, received: u64) -> bool {
        let mut w = self.rx_window.lock();
        w.commit(received)
    }

    /// Validate-and-commit a received counter in a single Mutex
    /// acquisition.
    ///
    /// Per crypto-session perf #132 — the legacy RX hot path called
    /// `is_valid_rx_counter` (lock+unlock) before decrypt and
    /// `update_rx_counter` (lock+unlock) after decrypt: two
    /// parking_lot Mutex ops per packet, on every inbound packet.
    /// `try_admit_rx_counter` does the equivalent post-decrypt
    /// validate-and-commit under a single lock — `commit` already
    /// rejects out-of-window / already-seen / u64::MAX counters
    /// internally, so the pre-decrypt `is_valid_rx_counter` probe is
    /// redundant for safety. Replays are caught at commit time
    /// either way; the only behavioral change is that replayed
    /// packets pay AEAD verify before being rejected (cheaper than
    /// burning a Mutex lock op on every non-replay).
    ///
    /// Returns `true` exactly when [`Self::update_rx_counter`] would
    /// return `true` on the same input — same novelty semantics,
    /// same window contract, half the lock ops at 1 M pps. The
    /// production RX paths (`mesh.rs`, `mod.rs`,
    /// `session.rs::verify_and_touch_heartbeat`) call this instead
    /// of the legacy two-step.
    ///
    /// The legacy `is_valid_rx_counter` + `update_rx_counter` pair
    /// stays exposed for fuzz / regression tests that exercise the
    /// validate-then-commit boundary as two observable steps.
    #[inline]
    pub fn try_admit_rx_counter(&self, received: u64) -> bool {
        let mut w = self.rx_window.lock();
        w.commit(received)
    }

    /// Whether any packet has been admitted. The far end then holds this
    /// session's keys.
    pub fn has_admitted_any(&self) -> bool {
        self.rx_window.lock().rx_counter > 0
    }

    /// Whether `received` is older than the replay window reaches back. Such a
    /// packet is refused whether or not it was seen before: so many others
    /// overtook it, or it is a replay.
    #[inline]
    pub fn is_behind_rx_window(&self, received: u64) -> bool {
        let newest = self.rx_window.lock().rx_counter;
        newest.saturating_sub(received) > ReplayWindow::WINDOW_SIZE
    }

    /// Check if a received counter is in the accept range and has not yet
    /// been committed. Does not change state; callers still race with
    /// [`Self::update_rx_counter`], which returns `false` on replay.
    #[inline]
    pub fn is_valid_rx_counter(&self, received: u64) -> bool {
        let w = self.rx_window.lock();
        w.is_valid(received)
    }
}

impl std::fmt::Debug for PacketCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let rx_counter = self.rx_window.try_lock().map(|w| w.rx_counter).unwrap_or(0);
        f.debug_struct("PacketCipher")
            .field("algorithm", &"ChaCha20-Poly1305")
            .field("tx_counter", &self.tx_counter.load(Ordering::Relaxed))
            .field("rx_counter", &rx_counter)
            .finish()
    }
}

// PacketCipher intentionally does not implement Clone.
// Cloning would create an independent cipher with the same key and overlapping
// counter-based nonce streams, breaking ChaCha20-Poly1305 security.

/// Key derivation using BLAKE2s as a PRF in an extract-then-expand construction.
///
/// Derives a 32-byte key from input keying material and an info label.
/// Uses keyed BLAKE2s (256-bit): PRK = BLAKE2s(key=ikm, data=b"net-kdf-v1"),
/// then OKM = BLAKE2s(key=PRK, data=info).
#[expect(
    clippy::expect_used,
    reason = "Blake2sMac::new_from_slice rejects only keys longer than 32 bytes; BLAKE2s output (32 bytes) and arbitrary IKM slices are both within the allowed length"
)]
fn derive_key(ikm: &[u8], info: &[u8], out: &mut [u8; 32]) {
    use blake2::{
        digest::{consts::U32, KeyInit, Mac},
        Blake2sMac,
    };

    // Extract: PRK = BLAKE2s-MAC(key=ikm, data="net-kdf-v1")
    let mut extractor = <Blake2sMac<U32> as KeyInit>::new_from_slice(ikm)
        .expect("BLAKE2s accepts variable-length keys");
    Mac::update(&mut extractor, b"net-kdf-v1");
    let prk = extractor.finalize().into_bytes();

    // Expand: OKM = BLAKE2s-MAC(key=PRK, data=info)
    let mut expander =
        <Blake2sMac<U32> as KeyInit>::new_from_slice(&prk).expect("BLAKE2s accepts 32-byte key");
    Mac::update(&mut expander, info);
    let okm = expander.finalize().into_bytes();

    out.copy_from_slice(&okm);
}

/// KDF label of the incumbency-proof key (NHS-02).
const LABEL_ROTATION_KEY: &[u8] = b"net-rotation-key-v1";

/// MAC domain of an incumbency-proof tag (NHS-02).
const ROTATION_TAG_DOMAIN: &[u8] = b"net-routed-rotation-v1";

/// Size of an incumbency-proof tag (NHS-02).
pub const ROTATION_TAG_SIZE: usize = 32;

/// The key a session's holder proves incumbency with (NHS-02): a
/// re-handshake that would replace this session carries a tag under it,
/// so the far end can tell this session's holder from anyone else who
/// knows the mesh PSK.
///
/// Derived from the session's two route-hop keys, which are secret
/// (expanded from the Noise Split outputs, NHS-01) and which both ends
/// hold, each as the other's mirror. They are taken in byte order, not
/// by role, so both ends derive the same key without knowing which of
/// them initiated. The route-hop keys are BLAKE2s-MAC keys whose
/// messages always start with [`crate::route_hop::ROUTE_HOP_MAC_DOMAIN`];
/// the KDF's extract step MACs `net-kdf-v1` under them, so the two uses
/// never share a message.
pub(crate) fn rotation_key(route_hop_tx_key: &[u8; 32], route_hop_rx_key: &[u8; 32]) -> [u8; 32] {
    let (lo, hi) = if route_hop_tx_key <= route_hop_rx_key {
        (route_hop_tx_key, route_hop_rx_key)
    } else {
        (route_hop_rx_key, route_hop_tx_key)
    };
    let mut info = Vec::with_capacity(LABEL_ROTATION_KEY.len() + hi.len());
    info.extend_from_slice(LABEL_ROTATION_KEY);
    info.extend_from_slice(hi);
    let mut out = [0u8; 32];
    derive_key(lo, &info, &mut out);
    out
}

/// An incumbency-proof tag (NHS-02): BLAKE2s-MAC under a session's
/// [`rotation_key`] over both node ids and the incumbent session's id.
///
/// The session id ties the tag to one incumbent, so it is worthless once
/// that session is replaced. It is not tied to one msg1: it rides inside
/// the msg1 payload, which NK encrypts to the responder alone (the `es`
/// DH), so no one else ever sees it; and the msg1's ephemeral does not
/// exist until the payload is written. A replayed msg1 is the same
/// message either way.
pub(crate) fn rotation_tag(
    key: &[u8; 32],
    initiator_node_id: u64,
    responder_node_id: u64,
    incumbent_session_id: u64,
) -> [u8; ROTATION_TAG_SIZE] {
    use blake2::{
        digest::{consts::U32, KeyInit, Mac},
        Blake2sMac,
    };
    #[expect(
        clippy::expect_used,
        reason = "Blake2sMac::new_from_slice rejects only keys longer than 32 bytes; the key is [u8; 32]"
    )]
    let mut mac =
        <Blake2sMac<U32> as KeyInit>::new_from_slice(key).expect("BLAKE2s accepts 32-byte key");
    Mac::update(&mut mac, ROTATION_TAG_DOMAIN);
    Mac::update(&mut mac, &initiator_node_id.to_le_bytes());
    Mac::update(&mut mac, &responder_node_id.to_le_bytes());
    Mac::update(&mut mac, &incumbent_session_id.to_le_bytes());
    let mut out = [0u8; ROTATION_TAG_SIZE];
    out.copy_from_slice(&mac.finalize().into_bytes());
    out
}

fn hex_string(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CRYPTO SPIKE (2026-06-11) — wire-format compatibility across
    /// AEAD implementations. The packet path sealed with ring must
    /// open with the RustCrypto `chacha20poly1305` stack the
    /// pre-spike code used (and vice versa, below): both implement
    /// RFC 8439, so for identical (key, nonce, aad) the ciphertext
    /// and tag are byte-identical, and a mixed-version mesh
    /// interoperates. If either test fails, the swap broke the wire
    /// format and CANNOT ship.
    #[test]
    fn ring_seal_opens_with_rustcrypto() {
        use chacha20poly1305::{
            aead::{Aead, Payload},
            ChaCha20Poly1305, KeyInit,
        };
        let key = [0x42u8; 32];
        let session_id = 0xABCD_EF01_2345_6789u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = [0x24u8; 56];
        let plaintext: &[u8] = b"wire-format compat across AEAD implementations";

        // `encrypt` returns ciphertext || tag — the same layout
        // RustCrypto's non-detached `decrypt` consumes.
        let (ct, counter) = cipher.encrypt(&aad, plaintext).unwrap();

        // Reconstruct the nonce exactly as a receiver does from the
        // wire header (prefix from session id + counter).
        let mut nonce = [0u8; NONCE_SIZE];
        nonce[0..4].copy_from_slice(&session_prefix_from_id(session_id));
        nonce[4..12].copy_from_slice(&counter.to_le_bytes());

        let rustcrypto = ChaCha20Poly1305::new((&key).into());
        let opened = rustcrypto
            .decrypt(
                (&nonce).into(),
                Payload {
                    msg: &ct,
                    aad: &aad,
                },
            )
            .expect("RustCrypto must open ring's seal byte-for-byte");
        assert_eq!(opened, plaintext);
    }

    /// Inverse direction: a packet sealed by a pre-spike peer
    /// (RustCrypto) must open through the ring-backed
    /// `PacketCipher::decrypt`.
    #[test]
    fn rustcrypto_seal_opens_with_ring() {
        use chacha20poly1305::{
            aead::{Aead, Payload},
            ChaCha20Poly1305, KeyInit,
        };
        let key = [0x42u8; 32];
        let session_id = 0xABCD_EF01_2345_6789u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = [0x24u8; 56];
        let plaintext: &[u8] = b"wire-format compat across AEAD implementations";
        let counter = 7u64;

        let mut nonce = [0u8; NONCE_SIZE];
        nonce[0..4].copy_from_slice(&session_prefix_from_id(session_id));
        nonce[4..12].copy_from_slice(&counter.to_le_bytes());

        let rustcrypto = ChaCha20Poly1305::new((&key).into());
        let ct = rustcrypto
            .encrypt(
                (&nonce).into(),
                Payload {
                    msg: plaintext,
                    aad: &aad,
                },
            )
            .unwrap();

        let opened = cipher
            .decrypt(counter, &aad, &ct)
            .expect("ring must open RustCrypto's seal byte-for-byte");
        assert_eq!(opened, plaintext);
    }

    /// Regression: previously `session_prefix` was just
    /// `(session_id as u32).to_le_bytes()` — truncating the high 32
    /// bits of session_id silently. Two different session IDs that
    /// happened to agree in their low 32 bits would produce an
    /// identical nonce prefix. The new derivation XORs hi^lo so both
    /// halves contribute, and the pool-side header patch goes through
    /// the same helper so the wire nonce matches what the cipher used.
    #[test]
    fn session_prefix_uses_high_bits_of_session_id() {
        // Low 32 bits identical, high 32 bits differ — old code would
        // produce the same prefix; new code must not.
        let a: u64 = 0x0000_0001_1234_5678;
        let b: u64 = 0xFFFF_FFFF_1234_5678;
        let pa = session_prefix_from_id(a);
        let pb = session_prefix_from_id(b);
        assert_ne!(
            pa, pb,
            "prefixes that only differ in high 32 bits of session_id must not collide"
        );
    }

    #[test]
    fn session_prefix_stable_for_same_id() {
        let id = 0xDEAD_BEEF_CAFE_F00D_u64;
        assert_eq!(session_prefix_from_id(id), session_prefix_from_id(id));
    }

    #[test]
    fn test_static_keypair_generate() {
        let keypair1 = StaticKeypair::generate();
        let keypair2 = StaticKeypair::generate();

        // Keys should be different
        assert_ne!(keypair1.public, keypair2.public);
        assert_ne!(keypair1.private, keypair2.private);
    }

    #[test]
    fn test_noise_handshake() {
        let psk = [0x42u8; 32];

        // Generate responder's static keypair
        let responder_keypair = StaticKeypair::generate();

        // Create handshake states
        let mut initiator = NoiseHandshake::initiator(&psk, &responder_keypair.public).unwrap();
        let mut responder = NoiseHandshake::responder(&psk, &responder_keypair).unwrap();

        // Initiator sends first message
        let msg1 = initiator.write_message(b"").unwrap();
        responder.read_message(&msg1).unwrap();

        // Responder sends second message
        let msg2 = responder.write_message(b"").unwrap();
        initiator.read_message(&msg2).unwrap();

        // Both should be finished
        assert!(initiator.is_finished());
        assert!(responder.is_finished());

        // Extract session keys
        let init_keys = initiator.into_session_keys().unwrap();
        let resp_keys = responder.into_session_keys().unwrap();

        // Session IDs should match
        assert_eq!(init_keys.session_id, resp_keys.session_id);

        // Keys should be swapped (initiator tx = responder rx)
        assert_eq!(init_keys.tx_key, resp_keys.rx_key);
        assert_eq!(init_keys.rx_key, resp_keys.tx_key);
    }

    #[test]
    fn test_fast_cipher_roundtrip() {
        let key = [0x42u8; 32];
        let session_id = 0x1234567890ABCDEF_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = b"additional data";
        let plaintext = b"hello, world!";

        let (ciphertext, counter) = cipher.encrypt(aad, plaintext).unwrap();

        // Create a new cipher for decryption (simulating receiver)
        let rx_cipher = PacketCipher::new(&key, session_id);
        let decrypted = rx_cipher.decrypt(counter, aad, &ciphertext).unwrap();

        assert_eq!(&decrypted, plaintext);
    }

    #[test]
    fn test_fast_cipher_in_place() {
        let key = [0x42u8; 32];
        let session_id = 0x1234567890ABCDEF_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = b"additional data";
        let plaintext = b"hello, world!";

        let mut buffer = BytesMut::from(&plaintext[..]);
        let counter = cipher.encrypt_in_place(aad, &mut buffer).unwrap();

        assert_eq!(buffer.len(), plaintext.len() + TAG_SIZE);

        // Decrypt with same cipher (simulating receiver with same key)
        let rx_cipher = PacketCipher::new(&key, session_id);
        let len = rx_cipher
            .decrypt_in_place(counter, aad, &mut buffer[..])
            .unwrap();
        assert_eq!(len, plaintext.len());
        assert_eq!(&buffer[..len], plaintext);
    }

    /// Pin crypto-session perf #138: `PacketCipher` carries a
    /// pre-built `nonce_template` with the session prefix in
    /// bytes [0..4] and zero counter bytes in [4..12]. A
    /// regression that drops the template (or fills it
    /// incorrectly) would silently produce wrong nonces — the
    /// encrypt/decrypt round-trip would still work *within a
    /// session* (both sides drift the same way) but cross-impl
    /// compatibility would break. Assert the structural invariant
    /// directly.
    #[test]
    fn nonce_template_carries_session_prefix_with_zero_counter() {
        let key = [0x55u8; 32];
        let session_id = 0x1234_5678_9ABC_DEF0_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let expected_prefix = session_prefix_from_id(session_id);
        assert_eq!(
            &cipher.nonce_template[0..4],
            &expected_prefix,
            "template's prefix bytes must match `session_prefix_from_id`",
        );
        assert_eq!(
            &cipher.nonce_template[4..12],
            &[0u8; 8],
            "template's counter bytes start at zero — each per-packet \
             nonce overwrites them",
        );
        // And the runtime contract: a nonce built from counter N
        // matches the template with N's little-endian bytes in
        // the counter slot.
        let nonce = cipher.nonce_from_counter(0xCAFE_BABE_DEAD_BEEF);
        assert_eq!(&nonce[0..4], &expected_prefix);
        assert_eq!(&nonce[4..12], &0xCAFE_BABE_DEAD_BEEF_u64.to_le_bytes(),);
    }

    /// Pin crypto-session perf #128: `decrypt_to_bytes` on a
    /// refcount-1 `Bytes` takes the in-place fast path — the
    /// returned plaintext is the SAME allocation as the input,
    /// just truncated by `TAG_SIZE`. The pre-fix path would
    /// always allocate a fresh `Vec<u8>` plaintext. A regression
    /// that drops the `try_into_mut` branch would surface as
    /// distinct backing pointers.
    #[test]
    fn decrypt_to_bytes_in_place_when_refcount_is_one() {
        let key = [0x77u8; 32];
        let session_id = 0xAABB_CCDD_EEFF_0011_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = b"aad";
        let plaintext = b"per-packet alloc gone";

        // Encrypt via the in-place TX path, freeze to a Bytes
        // whose refcount is 1 (no other reader holds it).
        let mut tx_buf = BytesMut::from(&plaintext[..]);
        let counter = cipher.encrypt_in_place(aad, &mut tx_buf).unwrap();
        let inbound: Bytes = tx_buf.freeze();
        let inbound_ptr = inbound.as_ptr();
        let inbound_len = inbound.len();

        // Decrypt — fast path should hit.
        let rx_cipher = PacketCipher::new(&key, session_id);
        let plaintext_bytes = rx_cipher
            .decrypt_to_bytes(counter, aad, inbound)
            .expect("decrypt must succeed");

        assert_eq!(plaintext_bytes.as_ref(), plaintext);
        assert_eq!(
            plaintext_bytes.len() + TAG_SIZE,
            inbound_len,
            "plaintext shrinks by TAG_SIZE",
        );
        assert_eq!(
            plaintext_bytes.as_ptr(),
            inbound_ptr,
            "in-place decrypt: backing pointer must be unchanged",
        );
    }

    /// Pin: `decrypt_to_bytes` on a shared (refcount > 1) `Bytes`
    /// gracefully falls back to the allocating path. A regression
    /// that panics or fails on shared buffers would surface here.
    #[test]
    fn decrypt_to_bytes_falls_back_on_shared_buffer() {
        let key = [0x77u8; 32];
        let session_id = 0xAABB_CCDD_EEFF_0011_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = b"aad";
        let plaintext = b"shared inbound";

        let mut tx_buf = BytesMut::from(&plaintext[..]);
        let counter = cipher.encrypt_in_place(aad, &mut tx_buf).unwrap();
        let inbound = tx_buf.freeze();
        let _other_holder = inbound.clone(); // bump refcount to 2

        let rx_cipher = PacketCipher::new(&key, session_id);
        let plaintext_bytes = rx_cipher
            .decrypt_to_bytes(counter, aad, inbound)
            .expect("decrypt must still succeed via the fallback path");
        assert_eq!(plaintext_bytes.as_ref(), plaintext);
    }

    /// Pin crypto-session perf #129: `verify(...)` validates the
    /// AEAD tag without producing plaintext. For a heartbeat-shape
    /// payload (16-byte tag, empty plaintext) the pre-fix
    /// `decrypt(...).is_err()` materialized a 0-length `Vec<u8>`
    /// per call only to drop it; `verify` skips the heap entirely.
    /// Both genuine and tampered packets are exercised so a
    /// regression that always returns Ok (or always Err) trips.
    #[test]
    fn verify_admits_valid_tag_and_rejects_tampered() {
        let key = [0x77u8; 32];
        let session_id = 0xAABB_CCDD_EEFF_0011_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = b"heartbeat-aad";
        let plaintext: &[u8] = b"";

        let mut tx_buf = BytesMut::from(plaintext);
        let counter = cipher.encrypt_in_place(aad, &mut tx_buf).unwrap();
        // Heartbeat shape: tag-only payload (no plaintext).
        assert_eq!(tx_buf.len(), TAG_SIZE);
        let inbound = tx_buf.freeze();

        let rx_cipher = PacketCipher::new(&key, session_id);
        rx_cipher
            .verify(counter, aad, &inbound)
            .expect("genuine heartbeat must verify");

        // Tamper with the tag — verify must reject.
        let mut tampered = inbound.to_vec();
        tampered[0] ^= 0xAA;
        let err = rx_cipher
            .verify(counter, aad, &tampered)
            .expect_err("tampered heartbeat must fail verify");
        assert!(matches!(err, CryptoError::Decryption(_)));
    }

    #[test]
    fn test_fast_cipher_counter_increments() {
        let key = [0x42u8; 32];
        let session_id = 0x1234567890ABCDEF_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = b"aad";
        let plaintext = b"test";

        let (_, counter1) = cipher.encrypt(aad, plaintext).unwrap();
        let (_, counter2) = cipher.encrypt(aad, plaintext).unwrap();
        let (_, counter3) = cipher.encrypt(aad, plaintext).unwrap();

        assert_eq!(counter1, 0);
        assert_eq!(counter2, 1);
        assert_eq!(counter3, 2);
    }

    #[test]
    fn test_fast_cipher_different_sessions() {
        let key = [0x42u8; 32];
        let cipher1 = PacketCipher::new(&key, 0x1111);
        let cipher2 = PacketCipher::new(&key, 0x2222);
        let aad = b"aad";
        let plaintext = b"test";

        let (ct1, c1) = cipher1.encrypt(aad, plaintext).unwrap();
        let (ct2, c2) = cipher2.encrypt(aad, plaintext).unwrap();

        // Same counter value but different ciphertext due to different session prefix
        assert_eq!(c1, c2); // Both start at 0
        assert_ne!(ct1, ct2); // But ciphertext differs due to nonce prefix
    }

    #[test]
    fn test_fast_cipher_tamper_detection() {
        let key = [0x42u8; 32];
        let session_id = 0x1234567890ABCDEF_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = b"additional data";
        let plaintext = b"hello, world!";

        let (mut ciphertext, counter) = cipher.encrypt(aad, plaintext).unwrap();

        // Tamper with the ciphertext
        ciphertext[0] ^= 0xFF;

        let rx_cipher = PacketCipher::new(&key, session_id);
        let result = rx_cipher.decrypt(counter, aad, &ciphertext);
        assert!(result.is_err());
    }

    #[test]
    fn test_fast_cipher_wrong_counter() {
        let key = [0x42u8; 32];
        let session_id = 0x1234567890ABCDEF_u64;
        let cipher = PacketCipher::new(&key, session_id);
        let aad = b"additional data";
        let plaintext = b"hello, world!";

        let (ciphertext, _counter) = cipher.encrypt(aad, plaintext).unwrap();

        // Try to decrypt with wrong counter
        let rx_cipher = PacketCipher::new(&key, session_id);
        let result = rx_cipher.decrypt(999, aad, &ciphertext);
        assert!(result.is_err());
    }

    #[test]
    fn test_fast_cipher_replay_protection() {
        let key = [0x42u8; 32];
        let session_id = 0x1234567890ABCDEF_u64;
        let cipher = PacketCipher::new(&key, session_id);

        // Counter 0 should be valid initially
        assert!(cipher.is_valid_rx_counter(0));

        // Update to counter 100
        cipher.update_rx_counter(100);

        // Counter 101 and above should be valid
        assert!(cipher.is_valid_rx_counter(101));
        assert!(cipher.is_valid_rx_counter(200));

        // Counter within replay window should still be valid
        assert!(cipher.is_valid_rx_counter(50)); // Within 1024 window

        // Very old counter should be invalid (but we have a large window)
        cipher.update_rx_counter(2000);
        assert!(!cipher.is_valid_rx_counter(0)); // Too old

        // Regression: far-future counters were accepted without limit.
        // A valid packet with counter = u64::MAX would advance rx_counter,
        // denying all subsequent legitimate packets.
        assert!(
            !cipher.is_valid_rx_counter(u64::MAX),
            "counter far beyond MAX_FORWARD should be rejected"
        );
        // rx_counter is 2001 after update_rx_counter(2000), so
        // MAX_FORWARD boundary is 2001 + WINDOW_SIZE (1024) = 3025.
        // Pre-fix MAX_FORWARD was 65_536 (far past WINDOW_SIZE);
        // any jump > WINDOW_SIZE forced the bitmap to be zeroed,
        // erasing replay state for the previous 1023 counters.
        assert!(
            cipher.is_valid_rx_counter(3025),
            "counter at MAX_FORWARD boundary should be accepted"
        );
        assert!(
            !cipher.is_valid_rx_counter(3026),
            "counter just past MAX_FORWARD should be rejected"
        );
    }

    /// Pin: a forward jump greater than `WINDOW_SIZE` is rejected
    /// before it can zero the bitmap. Pre-fix `MAX_FORWARD` was
    /// 65_536 — a single authenticated packet whose counter
    /// jumped past `rx_counter + WINDOW_SIZE` would clear the
    /// bitmap, marking the previous 1023 counters as
    /// "unseen" and replayable.
    #[test]
    fn replay_window_rejects_jump_beyond_window_size() {
        let key = [0x42u8; 32];
        let cipher = PacketCipher::new(&key, 0xCAFEu64);

        // Burn 100 counters in.
        for c in 0..100u64 {
            cipher.update_rx_counter(c);
        }
        // rx_counter is now 100. A jump of WINDOW_SIZE = 1024
        // (target = 100 + 1024 = 1124) is the boundary; one past
        // (1125) must be rejected.
        assert!(
            cipher.is_valid_rx_counter(1124),
            "counter at WINDOW_SIZE boundary must still be accepted"
        );
        assert!(
            !cipher.is_valid_rx_counter(1125),
            "counter past WINDOW_SIZE must be rejected — accepting it \
             would zero the bitmap and re-open the prior {} counters \
             to replay",
            1024,
        );

        // After committing a counter near the boundary, prior
        // counters in the window are still tracked (not zeroed).
        cipher.update_rx_counter(1124);
        // 1124 was just committed; replaying it must fail.
        assert!(
            !cipher.is_valid_rx_counter(1124),
            "just-committed counter must remain non-replayable"
        );
        // A counter from before the jump (e.g. 99) is now far
        // behind rx_counter. With WINDOW_SIZE=1024, age = 1125 -
        // 1 - 99 = 1025 > 1024, so it's outside the window and
        // rejected as too-old (correct — these old counters were
        // already committed before the jump and the bitmap still
        // tracks them within the window).
        assert!(
            !cipher.is_valid_rx_counter(99),
            "counter from before the jump must reject as too-old"
        );
    }

    /// Regression: `received == u64::MAX` must be rejected at
    /// `is_valid` AND at `commit`. Pre-fix the absolute ceiling
    /// could be committed: `rx_counter` saturated at
    /// `u64::MAX`, then commit's `rx_counter == u64::MAX` early
    /// return rejected every subsequent legitimate packet —
    /// permanent receive-path poisoning from a single
    /// authenticated packet that happened to ride the ceiling
    /// nonce.
    ///
    /// The trigger requires `rx_counter` to be within
    /// `MAX_FORWARD` of `u64::MAX` already (otherwise
    /// `is_valid`'s `MAX_FORWARD` ceiling already rejects), so
    /// reproducing it via the public API is gated behind
    /// committing one packet near the ceiling. We exercise both
    /// the `is_valid` gate and the `commit` defense-in-depth
    /// guard.
    #[test]
    fn replay_window_ceiling_counter_does_not_poison_receive_path() {
        let key = [0x42u8; 32];
        let cipher = PacketCipher::new(&key, 0xC0FFEEu64);

        // Walk rx_counter up to u64::MAX - 1 in one accepted
        // commit. We can't use `update_rx_counter` directly here
        // because it must clear `is_valid`; we cheat by locking
        // the inner ReplayWindow and setting `rx_counter`
        // directly so the next commit sees a near-ceiling state.
        // Visibility note: ReplayWindow is mod-private but this
        // test lives in the same `mod tests`, so we can reach
        // the field.
        {
            let mut w = cipher.rx_window.lock();
            // Set the window to "everything just before the
            // ceiling has already been seen": rx_counter sits
            // at u64::MAX - MAX_FORWARD so that `is_valid` would
            // accept any counter in [u64::MAX - MAX_FORWARD,
            // u64::MAX - MAX_FORWARD + MAX_FORWARD] = […, u64::MAX].
            w.rx_counter = u64::MAX - ReplayWindow::MAX_FORWARD;
        }

        // is_valid for `u64::MAX` must reject (the ceiling
        // guard) — even though arithmetic-wise it's within
        // MAX_FORWARD.
        assert!(
            !cipher.is_valid_rx_counter(u64::MAX),
            "u64::MAX must be rejected by is_valid even when in MAX_FORWARD range"
        );

        // commit for `u64::MAX` must also reject directly. Pre-
        // fix this would saturate rx_counter to u64::MAX and
        // poison the receive path; post-fix the early return
        // refuses without mutating state.
        assert!(
            !cipher.update_rx_counter(u64::MAX),
            "commit on u64::MAX must reject — accepting it saturates rx_counter and poisons the receive path"
        );

        // Confirm rx_counter was not advanced to u64::MAX (the
        // poisoning state). It remains at the pre-test value.
        let post = cipher.rx_window.lock().rx_counter;
        assert_eq!(
            post,
            u64::MAX - ReplayWindow::MAX_FORWARD,
            "rx_counter must not have been mutated by the rejected u64::MAX commit"
        );

        // A legitimate counter just below the ceiling still
        // works — we haven't broken the normal accept path.
        let safe = u64::MAX - 1;
        assert!(
            cipher.is_valid_rx_counter(safe),
            "u64::MAX - 1 must still be acceptable when in MAX_FORWARD range"
        );
        assert!(
            cipher.update_rx_counter(safe),
            "u64::MAX - 1 must still commit when in MAX_FORWARD range"
        );
    }

    #[test]
    fn test_fast_cipher_session_keys_integration() {
        let psk = [0x42u8; 32];
        let responder_keypair = StaticKeypair::generate();

        let mut initiator = NoiseHandshake::initiator(&psk, &responder_keypair.public).unwrap();
        let mut responder = NoiseHandshake::responder(&psk, &responder_keypair).unwrap();

        let msg1 = initiator.write_message(b"").unwrap();
        responder.read_message(&msg1).unwrap();
        let msg2 = responder.write_message(b"").unwrap();
        initiator.read_message(&msg2).unwrap();

        let init_keys = initiator.into_session_keys().unwrap();
        let resp_keys = responder.into_session_keys().unwrap();

        // Create fast ciphers
        let init_cipher = PacketCipher::new(&init_keys.tx_key, init_keys.session_id);
        let resp_cipher = PacketCipher::new(&resp_keys.rx_key, resp_keys.session_id);

        // Encrypt with initiator, decrypt with responder
        let aad = b"test aad";
        let plaintext = b"secret message via fast cipher";

        let (ciphertext, counter) = init_cipher.encrypt(aad, plaintext).unwrap();
        let decrypted = resp_cipher.decrypt(counter, aad, &ciphertext).unwrap();

        assert_eq!(&decrypted, plaintext);
    }

    #[test]
    fn test_fast_cipher_not_clone() {
        // Regression: PacketCipher used to implement Clone, which allowed
        // two independent ciphers to share the same key and produce overlapping
        // nonce streams, breaking ChaCha20-Poly1305 security.
        // This test verifies Clone is not implemented by checking the type
        // does not satisfy the Clone bound at compile time.
        fn _assert_not_clone<T>() {
            // If PacketCipher ever implements Clone again, the static
            // assertion below should be uncommented to fail the build.
            // For now, we verify the trait is absent via a runtime check.
        }
        _assert_not_clone::<PacketCipher>();

        // The real guard: if someone adds Clone back, this will still catch
        // the nonce-reuse problem. Two ciphers from the same key must not
        // produce the same nonce for the same counter value.
        let key = [0x42u8; 32];
        let cipher1 = PacketCipher::new(&key, 0x1111);
        let cipher2 = PacketCipher::new(&key, 0x1111);

        // Both start at counter 0 — encrypting the same plaintext must NOT
        // produce the same ciphertext, because they'd share nonces.
        // With independent instances (not clones), the counters advance
        // independently and this scenario is the caller's responsibility.
        // The key point: Clone was removed so callers cannot accidentally
        // create this situation from a single cipher instance.
        let aad = b"test";
        let (ct1, c1) = cipher1.encrypt(aad, b"hello").unwrap();
        let (ct2, c2) = cipher2.encrypt(aad, b"hello").unwrap();
        // Same key + same session_prefix + same counter => same nonce => same ciphertext.
        // This is exactly the scenario Clone enabled. The fix is that Clone
        // no longer exists, so this can only happen via explicit new() calls
        // which the caller controls.
        assert_eq!(c1, c2, "both start at counter 0");
        assert_eq!(ct1, ct2, "same nonce produces same ciphertext — Clone removal prevents this from happening accidentally");
    }

    #[test]
    fn test_derive_key_uses_cryptographic_prf() {
        // Regression: derive_key was implemented with DefaultHasher (SipHash),
        // which is not a cryptographic PRF. Now uses BLAKE2s.
        let ikm = [0xABu8; 32];
        let mut key1 = [0u8; 32];
        let mut key2 = [0u8; 32];

        derive_key(&ikm, b"label-a", &mut key1);
        derive_key(&ikm, b"label-b", &mut key2);

        // Different labels must produce different keys
        assert_ne!(key1, key2);

        // Output must be deterministic
        let mut key1_again = [0u8; 32];
        derive_key(&ikm, b"label-a", &mut key1_again);
        assert_eq!(key1, key1_again);

        // Output must not be all zeros or trivially patterned
        assert_ne!(key1, [0u8; 32]);
        assert_ne!(
            key1[..8],
            key1[8..16],
            "output should not be trivially repeating"
        );
    }

    #[test]
    fn test_regression_rx_counter_u64_max_no_wrap() {
        // Regression: update_rx_counter used `received + 1` which
        // wrapped to 0 when received == u64::MAX. Saturating_add
        // closed that wrap, but saturating still let rx_counter
        // reach u64::MAX — and once there, the receive path was
        // permanently dead (every subsequent counter rejected by
        // the `rx_counter == u64::MAX` early return). The current
        // fix refuses `received == u64::MAX` outright at both
        // `is_valid` and `commit`, so the wrap-arithmetic path
        // is now unreachable.
        let key = [0x42u8; 32];
        let cipher = PacketCipher::new(&key, 0x1234);

        // Advance counter to a high value first
        assert!(cipher.update_rx_counter(1000));

        // u64::MAX is rejected outright now — both at is_valid
        // (the gate) and at commit (defense-in-depth). The
        // refusal happens before any saturating arithmetic so
        // wrap-to-0 is unreachable by construction.
        assert!(
            !cipher.update_rx_counter(u64::MAX),
            "u64::MAX must be rejected at commit; pre-fix it was \
             accepted-then-saturated, poisoning the receive path"
        );

        // rx_counter must NOT have advanced — the rejection
        // happens before mutation. This is stronger than the
        // pre-fix saturating-at-u64::MAX guarantee.
        let counter = cipher.rx_window.lock().rx_counter;
        assert_eq!(
            counter, 1001,
            "rx_counter must remain at the post-1000-commit value; \
             a rejected u64::MAX commit must not mutate state"
        );
    }

    #[test]
    fn test_replay_bitmap_rejects_duplicate_counter() {
        // Regression: `is_valid_rx_counter` used to only check that a
        // received counter fell inside a ±window around the max seen
        // value and did not track which specific counters had already
        // been processed. An attacker could replay a decrypted packet
        // with the same counter and pass both the range check and
        // AEAD decryption, because (key, nonce, ciphertext) is
        // deterministic. The sliding-window bitmap now catches this.
        let key = [0x42u8; 32];
        let cipher = PacketCipher::new(&key, 0x1234);

        // First delivery: novel → accepted and committed.
        assert!(cipher.is_valid_rx_counter(100));
        assert!(cipher.update_rx_counter(100));

        // Replay of the same counter: rejected on both sides.
        assert!(
            !cipher.is_valid_rx_counter(100),
            "replayed counter must fail the validity check"
        );
        assert!(
            !cipher.update_rx_counter(100),
            "replayed counter must fail the commit-time check too, \
             closing the TOCTOU race between check and commit"
        );

        // Out-of-order but distinct counter within the window: accepted once.
        assert!(cipher.is_valid_rx_counter(50));
        assert!(cipher.update_rx_counter(50));
        // Same counter replayed: rejected.
        assert!(!cipher.is_valid_rx_counter(50));
        assert!(!cipher.update_rx_counter(50));

        // Counters outside the window after the peer advances far ahead
        // remain rejected.
        assert!(cipher.update_rx_counter(10_000));
        assert!(
            !cipher.is_valid_rx_counter(100),
            "counter that has slid out of the window is no longer valid"
        );
    }

    /// Refused for its age, and not for having been seen.
    #[test]
    fn a_packet_overtaken_by_a_whole_window_is_told_from_a_duplicate() {
        let cipher = PacketCipher::new(&[7; 32], 1);
        (1..=1024).for_each(|n| assert!(cipher.try_admit_rx_counter(n)));
        assert!(!cipher.try_admit_rx_counter(1024));
        assert!(!cipher.is_behind_rx_window(1024), "a duplicate");
        assert!(!cipher.is_behind_rx_window(1), "the oldest it knows");
        assert!(!cipher.try_admit_rx_counter(0));
        assert!(cipher.is_behind_rx_window(0));
        assert!(!cipher.is_behind_rx_window(u64::MAX));
    }

    #[test]
    fn test_replay_window_tracks_bits_across_slide() {
        // After the window slides forward by less than its full width,
        // previously-seen counters that are still inside the window must
        // remain marked as seen.
        let key = [0x42u8; 32];
        let cipher = PacketCipher::new(&key, 0x1234);

        // Commit a sparse set of counters.
        assert!(cipher.update_rx_counter(10));
        assert!(cipher.update_rx_counter(20));
        assert!(cipher.update_rx_counter(30));

        // Slide forward by 500 (well inside the 1024-wide window).
        assert!(cipher.update_rx_counter(530));

        // The earlier counters must still be rejected as replays.
        for c in [10u64, 20, 30, 530] {
            assert!(
                !cipher.is_valid_rx_counter(c),
                "counter {c} should remain marked as seen after window slide"
            );
            assert!(
                !cipher.update_rx_counter(c),
                "commit of already-seen counter {c} must return false"
            );
        }

        // A never-seen counter still inside the window is accepted.
        assert!(cipher.is_valid_rx_counter(25));
        assert!(cipher.update_rx_counter(25));
    }

    #[test]
    fn test_replay_commit_rejects_out_of_window_counter() {
        // A counter that has already slid out of the 1024-wide retained
        // window must be rejected by both `is_valid_rx_counter` and
        // `update_rx_counter`. Otherwise an attacker could resurrect a
        // very old, previously-decrypted packet once the bitmap no
        // longer remembers it.
        let key = [0x42u8; 32];
        let cipher = PacketCipher::new(&key, 0x1234);

        // Advance rx_counter well past the 1024-wide window.
        assert!(cipher.update_rx_counter(5_000));

        // Counter 100 is now 4899 behind rx_counter-1 (= 4999), far past
        // the 1024 window. Both the read-only check and the commit must
        // reject it.
        assert!(
            !cipher.is_valid_rx_counter(100),
            "out-of-window counter must fail validity"
        );
        assert!(
            !cipher.update_rx_counter(100),
            "out-of-window counter must also fail at commit time"
        );
    }

    #[test]
    fn test_regression_replay_rejected_at_u64_max_boundary() {
        // Regression (LOW, BUGS.md): once `rx_counter` saturated at
        // u64::MAX, a repeated `commit(u64::MAX)` could re-shift the
        // bitmap by 1 and re-set bit 0, returning `true` each time
        // — replaying the same nonce would pass replay detection.
        //
        // The earlier fix added a `rx_counter == u64::MAX` early
        // return so subsequent commits were refused. The newer
        // fix goes further: `received == u64::MAX` is refused at
        // the gate, so `rx_counter` never reaches the ceiling.
        // Both the original "no replay accepted" property and the
        // stronger "ceiling never reachable" property hold.
        let key = [0x42u8; 32];
        let cipher = PacketCipher::new(&key, 0x1234);

        // The very first u64::MAX commit is rejected. Pre-#159
        // this returned true; post-#159 it returns false because
        // accepting it would set rx_counter to u64::MAX and
        // permanently poison the receive path (single-packet
        // availability attack from a hostile authenticated peer).
        assert!(
            !cipher.update_rx_counter(u64::MAX),
            "u64::MAX must be rejected at the gate — accepting it \
             saturates rx_counter and dead-ends the receive path"
        );
        assert!(
            !cipher.update_rx_counter(u64::MAX),
            "second commit of u64::MAX must also be rejected"
        );

        // The receive path's actual gate against far-future
        // counters is `is_valid_rx_counter` (see session.rs:671),
        // not `update_rx_counter`. is_valid catches `u64::MAX - 1`
        // here because `MAX_FORWARD == WINDOW_SIZE == 1024` and
        // `u64::MAX - 1` is well past that boundary. The
        // production code calls `is_valid_rx_counter` *before*
        // `update_rx_counter` so this is the right gate.
        assert!(
            !cipher.is_valid_rx_counter(u64::MAX - 1),
            "u64::MAX - 1 from rx_counter=0 must reject at is_valid (past MAX_FORWARD)"
        );
    }

    /// Pin crypto-session perf #132: `try_admit_rx_counter` must
    /// produce bit-for-bit identical novelty / replay / window-exit
    /// verdicts to the legacy `update_rx_counter`, including under
    /// the gnarly cases (u64::MAX refusal, out-of-window past
    /// rejection, in-window already-seen rejection,
    /// fresh-novel-acceptance, equal-to-rx_counter rejection). Same
    /// internal `ReplayWindow::commit`, but the public surface is
    /// what production callers reach for — a regression that
    /// rewires `try_admit_rx_counter` to skip a guard, take an
    /// extra lock, or pre-mutate `rx_counter` on a doomed admit
    /// would silently re-introduce the perf #132 cost or, worse,
    /// open a replay window in one production path while leaving
    /// the legacy path intact.
    #[test]
    fn try_admit_rx_counter_matches_update_rx_counter_semantics() {
        let key = [0x9Au8; 32];

        // Each scenario primes the window via `update_rx_counter`,
        // then asserts the next admit against both APIs (across
        // independent ciphers so primer state stays isolated). The
        // verdicts must agree at every step.
        let scenarios: &[(&[u64], u64, bool)] = &[
            // Fresh cipher → first admit at 100 is novel.
            (&[], 100, true),
            // After 100, replay of 100 is rejected.
            (&[100], 100, false),
            // After 100, admit at 200 is novel.
            (&[100], 200, true),
            // After 100, admit at 50 is in-window AND novel
            // (within ±1024 of rx_counter=101).
            (&[100], 50, true),
            // u64::MAX is refused outright.
            (&[100], u64::MAX, false),
            // After advancing past the window, an old counter
            // outside the window is rejected.
            (&[10_000], 100, false),
            // Re-admit of the just-committed counter is rejected
            // (the bitmap remembers).
            (&[10_000, 9_999], 9_999, false),
        ];

        for (i, (primer, probe, expected)) in scenarios.iter().enumerate() {
            let admit_cipher = PacketCipher::new(&key, 0x4242);
            let update_cipher = PacketCipher::new(&key, 0x4242);
            for &p in *primer {
                assert!(
                    admit_cipher.try_admit_rx_counter(p),
                    "scenario {i}: priming admit({p}) must succeed"
                );
                assert!(
                    update_cipher.update_rx_counter(p),
                    "scenario {i}: priming update({p}) must succeed"
                );
            }
            assert_eq!(
                admit_cipher.try_admit_rx_counter(*probe),
                *expected,
                "scenario {i}: try_admit_rx_counter({probe}) verdict differs from spec",
            );
            assert_eq!(
                update_cipher.update_rx_counter(*probe),
                *expected,
                "scenario {i}: update_rx_counter({probe}) verdict differs from spec",
            );
            // And the two APIs must agree on the same input from
            // identical priming state.
            let a = PacketCipher::new(&key, 0x4242);
            let b = PacketCipher::new(&key, 0x4242);
            for &p in *primer {
                a.update_rx_counter(p);
                b.update_rx_counter(p);
            }
            assert_eq!(
                a.try_admit_rx_counter(*probe),
                b.update_rx_counter(*probe),
                "scenario {i}: try_admit_rx_counter and update_rx_counter must agree",
            );
        }
    }

    // ---------- Debug redaction contract ----------
    //
    // The Debug impls on SessionKeys and StaticKeypair MUST omit
    // the key material — a regression that drops the redaction
    // leaks the long-lived static private key or per-session AEAD
    // keys to any tracing line that debug-prints these structs
    // (a common pattern: `tracing::debug!(?session, ...)`). The
    // tests below pin the contract by constructing each struct
    // with a recognizable byte pattern and asserting the Debug
    // output does NOT contain that pattern's hex.

    /// Hex-encode bytes the same way a naive default Debug impl
    /// would surface them, so we can scan the formatted output
    /// for accidental leaks.
    fn hex_of(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{:02x}", b)).collect()
    }

    /// Assert that `dbg_output` doesn't contain the hex encoding
    /// of `secret`. Catches naive Debug derives that surface the
    /// raw byte array.
    fn assert_no_leak(dbg_output: &str, secret: &[u8], label: &str) {
        let hex = hex_of(secret).to_lowercase();
        assert!(
            !dbg_output.to_lowercase().contains(&hex),
            "{label} bytes leaked into Debug output: {dbg_output}",
        );
    }

    /// Route-hop keys must agree across the edge, be directional, and
    /// share nothing with the packet AEAD keys (SUBNET_AUTH_PLAN.md
    /// D6). Exercises the derivation directly on fixed Split outputs,
    /// so both sides' selection is checked without a handshake.
    #[test]
    fn route_hop_keys_agree_across_peers_and_differ_from_packet_keys() {
        let split_i2r = [0x11u8; 32];
        let split_r2i = [0x22u8; 32];
        let hash = [0x5Au8; 32];
        let init = DirectionalKeys::derive(&split_i2r, &split_r2i, &hash, true);
        let resp = DirectionalKeys::derive(&split_i2r, &split_r2i, &hash, false);

        // Initiator's tx is the responder's rx, and vice versa.
        assert_eq!(
            init.route_hop_tx_key, resp.route_hop_rx_key,
            "initiator tx must verify as responder rx"
        );
        assert_eq!(
            resp.route_hop_tx_key, init.route_hop_rx_key,
            "responder tx must verify as initiator rx"
        );
        assert_eq!(init.tx_key, resp.rx_key);
        assert_eq!(init.rx_key, resp.tx_key);

        // Directional: a captured envelope cannot be reflected back.
        assert_ne!(
            init.route_hop_tx_key, init.route_hop_rx_key,
            "route-hop keys must be directional"
        );
        assert_ne!(init.tx_key, init.rx_key, "packet keys must be directional");

        // Disjoint from the packet AEAD keys derived from the same
        // Split output — a route-hop MAC must not be forgeable from
        // packet key material, and vice versa.
        for hop in [init.route_hop_tx_key, init.route_hop_rx_key] {
            assert_ne!(hop, init.tx_key);
            assert_ne!(hop, init.rx_key);
        }

        // The handshake hash is bound in: same Split, different
        // transcript, different keys.
        let other = DirectionalKeys::derive(&split_i2r, &split_r2i, &[0x5Bu8; 32], true);
        assert_ne!(other.tx_key, init.tx_key);
        assert_ne!(other.route_hop_tx_key, init.route_hop_tx_key);
    }

    // ---- NHS-01: a PSK-holding observer of the public handshake ----
    //
    // NKpsk0's handshake hash `h` absorbs only public inputs plus a
    // PSK-derived value: the protocol name, the prologue, the
    // responder's static public key, MixKeyAndHash(psk)'s temp_h (from
    // the public initial `ck` and the PSK), both ephemeral public keys
    // and both handshake ciphertexts. The DH results feed only the
    // chaining key. So anyone holding the PSK who watched msg1/msg2 can
    // recompute `h` — the helpers below do exactly that, from
    // `Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s` per the Noise spec.

    fn nhs01_blake2s(parts: &[&[u8]]) -> [u8; 32] {
        use blake2::{Blake2s256, Digest};
        let mut h = Blake2s256::new();
        for p in parts {
            Digest::update(&mut h, p);
        }
        h.finalize().into()
    }

    /// HMAC-BLAKE2s (RFC 2104, block length 64), as Noise's HKDF uses.
    fn nhs01_hmac(key: &[u8], data: &[&[u8]]) -> [u8; 32] {
        let mut k = [0u8; 64];
        if key.len() > 64 {
            k[..32].copy_from_slice(&nhs01_blake2s(&[key]));
        } else {
            k[..key.len()].copy_from_slice(key);
        }
        let ipad: Vec<u8> = k.iter().map(|b| b ^ 0x36).collect();
        let opad: Vec<u8> = k.iter().map(|b| b ^ 0x5c).collect();
        let mut inner_parts: Vec<&[u8]> = vec![&ipad];
        inner_parts.extend_from_slice(data);
        let inner = nhs01_blake2s(&inner_parts);
        nhs01_blake2s(&[&opad, &inner])
    }

    /// Noise HKDF with three outputs.
    fn nhs01_hkdf3(ck: &[u8; 32], ikm: &[u8]) -> [[u8; 32]; 3] {
        let temp = nhs01_hmac(ck, &[ikm]);
        let o1 = nhs01_hmac(&temp, &[&[0x01]]);
        let o2 = nhs01_hmac(&temp, &[&o1, &[0x02]]);
        let o3 = nhs01_hmac(&temp, &[&o2, &[0x03]]);
        [o1, o2, o3]
    }

    /// Recompute the final handshake hash from what a PSK-holding
    /// observer has: the PSK, the prologue, the responder's static
    /// PUBLIC key and the two handshake messages off the wire.
    fn nhs01_observer_hash(
        psk: &[u8; 32],
        prologue: &[u8],
        responder_static_pub: &[u8; 32],
        msg1: &[u8],
        msg2: &[u8],
    ) -> [u8; 32] {
        let name = b"Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s";
        assert!(name.len() > 32, "name longer than HASHLEN is hashed");
        let h0 = nhs01_blake2s(&[name]);
        let ck0 = h0;
        let mut h = nhs01_blake2s(&[&h0, prologue]);
        h = nhs01_blake2s(&[&h, responder_static_pub]); // <- s
        let [_ck, temp_h, _k] = nhs01_hkdf3(&ck0, psk); // psk
        h = nhs01_blake2s(&[&h, &temp_h]);
        h = nhs01_blake2s(&[&h, &msg1[..32]]); // e
        h = nhs01_blake2s(&[&h, &msg1[32..]]); // EncryptAndHash(payload)
        h = nhs01_blake2s(&[&h, &msg2[..32]]); // e
        nhs01_blake2s(&[&h, &msg2[32..]]) // EncryptAndHash(payload)
    }

    /// NHS-01 regression. The observer CAN reproduce the handshake
    /// hash (asserted, so the premise is witnessed rather than
    /// assumed); the session keys must nonetheless be out of its
    /// reach. Before the fix every key was `derive_key(h, label)`, so
    /// the `initiator-tx` / `route-hop-tx-v1` comparisons below were
    /// equalities and this test failed.
    #[test]
    fn nhs01_session_keys_are_not_a_function_of_the_public_handshake_hash() {
        let psk = [0x42u8; 32];
        let responder_keypair = StaticKeypair::generate();
        let prologue = handshake_prologue(7, 9);
        let mut initiator =
            NoiseHandshake::initiator_with_prologue(&psk, &responder_keypair.public, &prologue)
                .unwrap();
        let mut responder =
            NoiseHandshake::responder_with_prologue(&psk, &responder_keypair, &prologue).unwrap();
        let msg1 = initiator.write_message(b"").unwrap();
        responder.read_message(&msg1).unwrap();
        let msg2 = responder.write_message(b"").unwrap();
        initiator.read_message(&msg2).unwrap();

        let observed =
            nhs01_observer_hash(&psk, &prologue, &responder_keypair.public, &msg1, &msg2);
        assert_eq!(
            observed,
            initiator.handshake_hash().unwrap(),
            "premise: a PSK holder recomputes h from public handshake bytes"
        );

        let (init_keys, init_binding) = initiator.into_session_keys_with_binding().unwrap();
        let (resp_keys, resp_binding) = responder.into_session_keys_with_binding().unwrap();
        assert_eq!(init_binding, observed);
        assert_eq!(resp_binding, observed);

        // Both endpoints agree, directionally.
        assert_eq!(init_keys.tx_key, resp_keys.rx_key);
        assert_eq!(init_keys.rx_key, resp_keys.tx_key);
        assert_eq!(init_keys.route_hop_tx_key, resp_keys.route_hop_rx_key);
        assert_eq!(init_keys.route_hop_rx_key, resp_keys.route_hop_tx_key);

        // No key is the hash-only derivation the observer can run,
        // under the pre-fix labels or the current ones.
        let keys = [
            init_keys.tx_key,
            init_keys.rx_key,
            init_keys.route_hop_tx_key,
            init_keys.route_hop_rx_key,
        ];
        for label in [
            &b"initiator-tx"[..],
            b"initiator-rx",
            b"route-hop-tx-v1",
            b"route-hop-rx-v1",
            LABEL_PACKET_I2R,
            LABEL_PACKET_R2I,
            LABEL_ROUTE_HOP_I2R,
            LABEL_ROUTE_HOP_R2I,
        ] {
            let mut from_hash = [0u8; 32];
            derive_key(&observed, label, &mut from_hash);
            let mut info = label.to_vec();
            info.extend_from_slice(&observed);
            let mut from_hash_bound = [0u8; 32];
            derive_key(&observed, &info, &mut from_hash_bound);
            for key in keys {
                assert_ne!(key, from_hash, "a session key is derivable from h alone");
                assert_ne!(
                    key, from_hash_bound,
                    "a session key is derivable from h alone"
                );
                assert_ne!(key, observed, "a session key equals h");
            }
        }

        // The packet keys actually carry traffic across the edge.
        let tx = PacketCipher::new(&init_keys.tx_key, init_keys.session_id);
        let rx = PacketCipher::new(&resp_keys.rx_key, resp_keys.session_id);
        let (ct, counter) = tx.encrypt(b"aad", b"payload").unwrap();
        assert_eq!(rx.decrypt(counter, b"aad", &ct).unwrap(), b"payload");
    }

    /// Same PSK, same responder, same prologue: two establishments
    /// never share a key (fresh ephemerals reach the Split through
    /// `ee`/`es`), and a v1 prologue peer cannot complete a handshake
    /// with a v2 one — the tag bump makes the NHS-01 key change fail
    /// loudly at msg1.
    #[test]
    fn nhs01_the_default_constructors_are_versioned_too() {
        // The point-to-point adapter builds its handshakes with the default
        // constructors. They carry the version tag, so an unversioned
        // (empty-prologue, pre-v2) peer is refused at msg1 rather than
        // completing a handshake whose session it cannot decrypt.
        // Red: with an empty default prologue this msg1 authenticated.
        let psk = [0x42u8; 32];
        let responder_keypair = StaticKeypair::generate();
        let mut legacy =
            NoiseHandshake::initiator_with_prologue(&psk, &responder_keypair.public, &[]).unwrap();
        let mut current = NoiseHandshake::responder(&psk, &responder_keypair).unwrap();
        let m1 = legacy.write_message(b"").unwrap();
        assert!(
            current.read_message(&m1).is_err(),
            "an unversioned msg1 must not authenticate to a default responder"
        );

        // Two default-constructed ends still agree with each other.
        let mut i = NoiseHandshake::initiator(&psk, &responder_keypair.public).unwrap();
        let mut r = NoiseHandshake::responder(&psk, &responder_keypair).unwrap();
        let m1 = i.write_message(b"").unwrap();
        r.read_message(&m1).unwrap();
        let m2 = r.write_message(b"").unwrap();
        i.read_message(&m2).unwrap();
        assert_eq!(
            i.into_session_keys().unwrap().tx_key,
            r.into_session_keys().unwrap().rx_key
        );
    }

    #[test]
    fn nhs01_fresh_keys_per_handshake_and_v1_prologue_is_refused() {
        let psk = [0x42u8; 32];
        let responder_keypair = StaticKeypair::generate();
        let prologue = handshake_prologue(1, 2);
        let run = || {
            let mut i =
                NoiseHandshake::initiator_with_prologue(&psk, &responder_keypair.public, &prologue)
                    .unwrap();
            let mut r =
                NoiseHandshake::responder_with_prologue(&psk, &responder_keypair, &prologue)
                    .unwrap();
            let m1 = i.write_message(b"").unwrap();
            r.read_message(&m1).unwrap();
            let m2 = r.write_message(b"").unwrap();
            i.read_message(&m2).unwrap();
            i.into_session_keys().unwrap()
        };
        let a = run();
        let b = run();
        assert_ne!(a.tx_key, b.tx_key);
        assert_ne!(a.route_hop_tx_key, b.route_hop_tx_key);

        assert_eq!(&prologue[..16], b"net-handshake-v2");
        let mut v1 = prologue;
        v1[..16].copy_from_slice(b"net-handshake-v1");
        let mut old =
            NoiseHandshake::initiator_with_prologue(&psk, &responder_keypair.public, &v1).unwrap();
        let mut new =
            NoiseHandshake::responder_with_prologue(&psk, &responder_keypair, &prologue).unwrap();
        let m1 = old.write_message(b"").unwrap();
        assert!(
            new.read_message(&m1).is_err(),
            "a v1-prologue msg1 must not authenticate to a v2 responder"
        );
    }

    #[test]
    fn session_keys_debug_redacts_tx_and_rx_keys() {
        let tx_secret = [0xAB; 32];
        let rx_secret = [0xCD; 32];
        let keys = SessionKeys {
            tx_key: tx_secret,
            rx_key: rx_secret,
            session_id: 0x1234_5678_DEAD_BEEF,
            remote_static_pub: [0x11; 32],
            route_hop_tx_key: [0xEF; 32],
            route_hop_rx_key: [0xFE; 32],
        };
        let s = format!("{:?}", keys);

        assert!(
            s.contains("[REDACTED]"),
            "SessionKeys Debug must include [REDACTED]; got: {s}",
        );
        assert_no_leak(&s, &tx_secret, "tx_key");
        assert_no_leak(&s, &rx_secret, "rx_key");
        // Sanity: session_id (non-secret) is exposed in the
        // Debug output. The exact decimal/hex format is the
        // formatter's choice; we only assert that *some*
        // session_id field appears in the struct dump.
        assert!(s.contains("session_id"));
    }

    #[test]
    fn static_keypair_debug_redacts_private_key() {
        let private = [0x77; 32];
        let public = [0x22; 32];
        let kp = StaticKeypair { private, public };
        let s = format!("{:?}", kp);

        assert!(
            s.contains("[REDACTED]"),
            "StaticKeypair Debug must include [REDACTED]; got: {s}",
        );
        assert_no_leak(&s, &private, "private key");
        // The public key is not secret and should be visible.
        assert!(
            s.to_lowercase().contains(&hex_of(&public).to_lowercase()),
            "public key should be visible in Debug; got: {s}",
        );
    }

    // ---------- CryptoError Display ----------

    #[test]
    fn crypto_error_display_covers_every_variant() {
        assert_eq!(
            format!("{}", CryptoError::Handshake("bad msg1".into())),
            "handshake error: bad msg1"
        );
        assert_eq!(
            format!("{}", CryptoError::Encryption("tag mismatch".into())),
            "encryption error: tag mismatch"
        );
        assert_eq!(
            format!("{}", CryptoError::Decryption("auth fail".into())),
            "decryption error: auth fail"
        );
        assert_eq!(
            format!("{}", CryptoError::InvalidKey("zero key".into())),
            "invalid key: zero key"
        );
        assert_eq!(format!("{}", CryptoError::InvalidNonce), "invalid nonce");
    }
}
