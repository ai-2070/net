---
title: Wire Format
description: "This page is the byte-level reference for Net's packet wire format."
---
# Wire Format

This page is the byte-level reference for Net's packet wire format. You won't need it for application code — the SDK does the framing — but you'll want it for debugging packet captures, writing a custom adapter, or building a relay or proxy that needs to read the routing fields without decrypting payloads.

The header is 68 bytes on the wire, 8-byte aligned, and contains every field a forwarding node needs to make a routing decision without decrypting anything. In memory the struct is 72 bytes (aligned to 8); only the first 68 hit the wire.

## Header layout

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         MAGIC (0x4E45)        |     VER       |     FLAGS     |  4
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   PRIORITY    |    HOP_TTL    |   HOP_COUNT   |  FRAG_FLAGS   |  8
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       SUBPROTOCOL_ID          |        CHANNEL_HASH           | 12
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                         NONCE (12 bytes)                      + 24
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       SESSION_ID (8 bytes)                    | 32
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       STREAM_ID (8 bytes)                     | 40
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       SEQUENCE (8 bytes)                      | 48
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                      ORIGIN_HASH (8 bytes)                    + 56
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       SUBNET_ID (4 bytes)                     | 60
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       FRAGMENT_ID             |        FRAGMENT_OFFSET        | 64
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       PAYLOAD_LEN             |        EVENT_COUNT            | 68
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

All multi-byte integers are little-endian. The total header is 68 bytes; the payload follows, capped at 8,108 bytes; the Poly1305 authentication tag follows the payload, 16 bytes. `ORIGIN_HASH` is placed before `SUBNET_ID` so the u64 sits at a naturally 8-aligned offset — putting `SUBNET_ID` first would force a 4-byte padding gap and grow the in-memory struct to 76 bytes.

## Fields

| Field             | Bytes | Type    | Purpose                                                                       |
|-------------------|-------|---------|-------------------------------------------------------------------------------|
| `MAGIC`           | 2     | u16     | `0x4E45` (ASCII "NE"). Identifies Net packets.                                |
| `VERSION`         | 1     | u8      | Wire version. Current: `1`.                                                   |
| `FLAGS`           | 1     | u8      | Packet flags (see below).                                                     |
| `PRIORITY`        | 1     | u8      | Routing priority (`0`–`255`). Higher is more urgent.                          |
| `HOP_TTL`         | 1     | u8      | Time-to-live in hops. Forwarders decrement; zero = drop.                      |
| `HOP_COUNT`       | 1     | u8      | Hops traversed. Forwarders increment.                                         |
| `FRAG_FLAGS`      | 1     | u8      | Fragmentation flags (more-fragments bit, etc.).                               |
| `SUBPROTOCOL_ID`  | 2     | u16     | Identifies how the payload is interpreted. See [subprotocol-ids](/docs/reference/subprotocol-ids). |
| `CHANNEL_HASH`    | 2     | u16     | xxh3-truncated hash of the channel name. Used for wire-speed authz.           |
| `NONCE`           | 12    | bytes   | AEAD nonce (counter-based).                                                   |
| `SESSION_ID`      | 8     | u64     | The session *name* — the first eight bytes of the Noise handshake hash.       |
| `STREAM_ID`       | 8     | u64     | Identifies the stream within the session.                                     |
| `SEQUENCE`        | 8     | u64     | Per-stream sequence number.                                                   |
| `ORIGIN_HASH`     | 8     | u64     | Full 64-bit BLAKE2s-MAC of sender's ed25519 pubkey (`EntityKeypair::origin_hash()`). Maps unambiguously to the publisher's `NodeId` via `origin_hash_to_node` — even under adversarial collision-grinding (~2^32 work per target). |
| `SUBNET_ID`       | 4     | u32     | Packed 4-level subnet hierarchy. See [subnets](/docs/concepts/subnets).         |
| `FRAGMENT_ID`     | 2     | u16     | Identifies a fragment group for reassembly.                                   |
| `FRAGMENT_OFFSET` | 2     | u16     | Byte offset of this fragment in the original payload.                         |
| `PAYLOAD_LEN`     | 2     | u16     | Length of the encrypted payload (excluding tag).                              |
| `EVENT_COUNT`     | 2     | u16     | Number of events packed into the payload.                                     |

## Flags

The `FLAGS` byte is a bitfield:

| Bit | Name        | Meaning                                                              |
|-----|-------------|----------------------------------------------------------------------|
| 0   | `RELIABLE`  | Sender expects acknowledgement; receiver must send back `NACK` or implicit ack. |
| 1   | `NACK`      | This packet is a negative acknowledgement.                           |
| 2   | `PRIORITY`  | High-priority path; bypasses fair queueing.                          |
| 3   | `FIN`       | Closes the stream after this packet.                                 |
| 4   | `HANDSHAKE` | Carries Noise handshake material (not yet encrypted).                |
| 5   | `HEARTBEAT` | Liveness probe; no payload semantics.                                |
| 6–7 | reserved    | Future use.                                                          |

## Constants

| Constant                  | Value      |
|---------------------------|------------|
| Magic                     | `0x4E45`   |
| Version                   | `1`        |
| Header wire size          | 68 bytes   |
| Header in-memory size     | 72 bytes (aligned to 8) |
| Max packet                | 8,192 bytes |
| Max datagram              | 8,244 bytes (a full packet in a relay's envelopes) |
| Max payload (excl. tag)   | 8,108 bytes |
| Nonce size                | 12 bytes   |
| AEAD tag size             | 16 bytes (Poly1305) |

## Encryption

The header is sent in the clear; the payload is encrypted with ChaCha20-Poly1305 AEAD. The 12-byte `NONCE` field is a per-session counter (not random), keyed independently for transmit and receive directions, ruling out nonce reuse without depending on randomness.

The handshake is Noise NKpsk0:

- **Initiator** is anonymous.
- **Responder's static public key** is known in advance (out-of-band exchange, certificate, or capability advertisement).
- **Pre-shared key** adds symmetric authentication on top of the asymmetric exchange.

When two peers can't talk directly, `MeshNode::connect_via(relay_addr, dest_pubkey, dest_node_id)` embeds the initiator's node id inside the Noise `msg1` payload and routes the handshake through the relay's dispatch loop — a HANDSHAKE-flagged packet with a routing header, not a dedicated subprotocol id. The relay sees authenticated Noise bytes but can't forge them or derive the post-handshake session keys.

## Session keys

After a successful handshake, each direction has its own key, plus the session's
name and the material for the route-hop keys:

```rust
pub struct SessionKeys {
    pub tx_key: [u8; 32],
    pub rx_key: [u8; 32],
    pub session_id: u64,
    pub remote_static_pub: [u8; 32],
    pub route_hop_tx_key: [u8; 32],
    pub route_hop_rx_key: [u8; 32],
}
```

`session_id` is the first eight bytes of the Noise handshake hash — a session
*name*, not a binding, and it is what the header's `SESSION_ID` field carries. The
**full** 32-byte handshake hash is the session binding: it is security-relevant,
and it is kept beside the keys rather than discarded. `into_session_keys_with_binding`
returns it before the handshake state is consumed (the older `into_session_keys` is
a compatible wrapper that drops it), `NetSession::with_binding(keys, hash)` stores
it on the session, and `NetSession::handshake_binding()` /
`MeshNode::peer_session_binding(node_id)` read it back per peer. Hand-built sessions
(`NetSession::new`) carry no binding and read as `None`, so anything that requires
an established-session binding must fail closed on them. A re-handshake always
produces a different binding, so state signed for one establishment cannot ride the
next — which is what lets a protected streaming opening bind its proof to the exact
session it arrived on.

The four keys are expanded from the Noise `Split()` outputs — the secret the
handshake's DH results feed through the chaining key — one output per direction,
each under its own direction-named label, with the handshake hash appended to the
KDF info purely as channel binding. Exactly, with `(k_i2r, k_r2i) = Split()` (Noise
§5.2: the first output keys initiator→responder) and `h` the 32-byte handshake
hash:

```text
KDF(ikm, info) = BLAKE2s-MAC(key = BLAKE2s-MAC(key = ikm, data = "net-kdf-v1"),
                             data = info)            -- 32-byte keyed BLAKE2s

packet  initiator→responder = KDF(k_i2r, "net-packet-i2r-v2"    ‖ h)
packet  responder→initiator = KDF(k_r2i, "net-packet-r2i-v2"    ‖ h)
route-hop initiator→responder = KDF(k_i2r, "net-route-hop-i2r-v2" ‖ h)
route-hop responder→initiator = KDF(k_r2i, "net-route-hop-r2i-v2" ‖ h)
```

The initiator transmits on the `i2r` keys and receives on the `r2i` keys; the
responder the reverse. The handshake hash is never key material on its own: a PSK
holder with the negotiated prologue, the responder's static public key and the
handshake messages can recompute it, so keys derived from it alone would be
readable by every PSK holder and would lose forward secrecy. The prologue tag
`net-handshake-v2` versions this derivation on every handshake path: mesh
handshakes use `"net-handshake-v2" ‖ routing_id(src_node_id) (u64 LE) ‖ routing_id(dest_node_id) (u64 LE)`,
where `routing_id(x) = (x as u32) as u64` (the low 32 bits, zero-extended: the
routing header carries only 32-bit ids, so the prologue binds what both ends and
any relay can see; the full node id travels inside the AEAD-protected msg1
payload), and the point-to-point adapter's handshake the 16-byte tag alone. A peer on the
earlier hash-only derivation (`net-handshake-v1`, or no prologue) fails the
handshake at msg1 rather than establishing a session it cannot decrypt.

`PacketCipher` wraps the AEAD primitive with the per-session monotonic counter for
nonce generation.

## Fragmentation

The wire MTU is 8,192 bytes. Payloads larger than `8,192 − 68 − 16 = 8,108` bytes are fragmented into multiple packets sharing a `FRAGMENT_ID`, with each fragment's `FRAGMENT_OFFSET` indicating its position in the reassembled payload.

The receiving session reassembles fragments by `(SESSION_ID, FRAGMENT_ID)`. Out-of-order fragments are buffered until the group is complete; incomplete groups time out after a configurable interval.

## What a forwarder needs

A pure forwarding node (no subprotocol handlers, no application logic) needs to read exactly these fields:

- `MAGIC` and `VERSION` — to confirm it's a Net packet.
- `HOP_TTL` and `HOP_COUNT` — to decrement and drop if zero.
- `SUBPROTOCOL_ID` — to apply opaque-forwarding fallback for unknown protocols.
- `CHANNEL_HASH` and `ORIGIN_HASH` — to consult the AuthGuard for wire-speed authorization.
- `SUBNET_ID` — to apply gateway visibility rules at subnet boundaries.

None of these require decrypting the payload. The forwarder's decision is a header-only read plus a small number of in-memory lookups (channel registry, auth guard, subnet routing table) — typically under 10 nanoseconds per packet on modern hardware.

## Performance characteristics

- **Header read:** one cache line. Modern CPUs prefetch and decode in a few cycles.
- **AuthGuard probe:** 4 KB bloom filter fits in L1; two atomic reads. ~10 ns on x86-64.
- **AEAD verify** (when the packet is for the local node): ChaCha20-Poly1305 of a 1 KB payload, ~250 ns on a modern core.
- **Forwarding latency:** dominated by the network path, not by Net's per-packet work. Net contributes single-digit microseconds end-to-end on the same LAN.

The wire format is designed around these properties. If you're writing a packet sniffer, a relay, or a custom adapter, the rule is: do as little as the protocol allows. The header is enough for almost every routing decision.
