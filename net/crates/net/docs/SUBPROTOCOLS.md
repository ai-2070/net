# Subprotocol Registry

Formalizes the 16-bit `subprotocol_id` field in every Net header. Provides a registry for protocol handlers, version negotiation between peers, and an opaque forwarding guarantee for unknown protocols.

## Subprotocol IDs

Every Net packet carries a `subprotocol_id: u16` identifying how the payload should be interpreted. The ID space is partitioned:

| Range | Purpose |
|-------|---------|
| `0x0000` | Plain events (no subprotocol) |
| `0x0001..0x03FF` | Reserved for core |
| `0x0400` | Causal events |
| `0x0401` | State snapshots |
| `0x0500` | Daemon migration |
| `0x0600` | Subprotocol negotiation |
| `0x0601` | *Unallocated* — was handshake relay; see the note below |
| `0x0700` | Continuity proofs |
| `0x0701` | Fork announcements |
| `0x0702` | Continuity proof transfer |
| `0x0800` | Partition detection |
| `0x0801` | Log reconciliation |
| `0x0900` | Replica group coordination (reserved) |
| `0x0A00` | Channel membership |
| `0x0A01` | Identity proof (`SUBPROTOCOL_IDENTITY_PROOF`) |
| `0x0A02` | Subnet admission (`SUBPROTOCOL_SUBNET_ADMISSION`): ChallengeRequest / Challenge / Present / Verdict / Withdraw / Withdrawn. A Verdict with nonce 0 answers nothing: the verifier says that it holds no attachment of the peer, after a failure verdict that the session outlived |
| `0x0A03` | Session incumbency probe (`SUBPROTOCOL_SESSION_PROBE`, NHS-02): Probe / Ack / Ended, 9 bytes (kind, nonce), on the session it is about. A Probe may have any bytes behind that, which the receiver ignores: with them a node asks how large a datagram the path takes. Ended says that the sender dropped the session, because its peer's membership no longer holds or because the sender shuts down: the receiver takes the peer for failed at once. A node with sensing on also times it, to measure the round trip to its direct peers |
| `0x0B00` | Stream-window flow control; may share a datagram with the packet behind it (see [`TRANSPORT.md`](TRANSPORT.md)) |
| `0x0B01` | Stream retransmit request (NACK) |
| `0x0B02` | Stream reset, 16 bytes (stream id, sequence to resume at): the sender gave up on what came before. Repeated until acknowledged. **Changed form:** 8 bytes, without the sequence, up to v0.50 |
| `0x0B03` | Stream acknowledgement ranges (SACK) |
| `0x0B04` | Stream reset acknowledgement, the reset's own 16 bytes |
| `0x0B05` | Stream skip, in the form of a reset: what is missing below the sequence will not come, and nothing has failed |
| `0x0C00` | Capability announcement of a node older than 0.48, the whole set in one packet: received and forwarded, no longer sent |
| `0x0C04` | Scoped (org-private) capability announcement (`SUBPROTOCOL_SCOPED_CAPABILITY_ANN`): an encrypted, provider-signed envelope for one audience, flooded opaque — a descriptor envelope (version 1), or since slice 11 one sealed capability part of the owner stream (version 2); see the note below |
| `0x0C05` | Capability announcement part (`SUBPROTOCOL_CAPABILITY_PART`): one signed datagram of whole entry records, one slice of a multi-part entry, or a refresh — sent and handled by default since v0.48 (see the note below; codec in `net_wire::cap_part`) |
| `0x0C06` | Capability part repair (`SUBPROTOCOL_CAPABILITY_REPAIR`): `Want` / `NotHeld` — sent and handled since v0.48 (see the note below) |
| `0x0C07` | Direct links (`SUBPROTOCOL_DIRECT_LINKS`): the nodes the sender has a direct session with, told to its peers only. Version byte, 8-byte sequence, then up to 128 node ids of 8 bytes, little-endian. Relays use it to leave out peers that hear an origin themselves (see "Announcements take the direct path" in `TRANSPORT.md`) |
| `0x0D00` | NAT-traversal reflex |
| `0x0D01` | NAT-traversal rendezvous |
| `0x0D02` | RTC signalling (`RtcSignalMsg`: Offer / Answer / Candidate / Reject) — `webrtc` feature |
| `0x0D03` | *Reserved* — port-mapping metadata (not allocated) |
| `0x0E00` | RedEX Distributed replication |
| `0x0F00` | MeshDB federated query |
| `0x1000` | Fold announcements (capability, island topology, reservation) |
| `0x1100` | Blob transfer |
| `0x1200` | Gang quorum votes (`SUBPROTOCOL_GANG_QUORUM`): Propose / Withdraw / Answer on an island's `→ Active` commit and its renewals |
| `0x1300..0xEFFF` | Vendor / third-party (starts above the last assigned id; `0x1000`–`0x12FF` above are core) |
| `0xF000..0xFFFF` | Experimental / ephemeral |

> **`0x0D02` is RTC signalling** (`BROWSER_NATIVE_WEBRTC_TRANSPORT_PLAN.md`
> §5 Layer 3). It carries postcard-encoded `RtcSignalMsg` frames on an
> already-authenticated session: origin and target are the session
> endpoints, never wire fields, and the SDP is opaque to every relay that
> forwards it. Dispatched only when the `webrtc` feature is compiled in.
> `traversal/mod.rs` previously carried a comment-only reservation of
> `0x0D02` for port-mapping metadata that was never allocated and never
> appeared in this table; port-mapping now reserves **`0x0D03`** instead.

> **`0x0C05` / `0x0C06` are capability announcement parts**
> (`docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
> A part is one event of at most 1,144 bytes (a 1,232-byte datagram), one
> per packet, on the stream of the same id. Every part is independently
> Ed25519-signed by its origin over `"net.cap.part.v1" ‖ part[1 .. end−64]`
> — every byte but the first (`hop_count`, which forwarders bump) and the
> signature — and the origin's node id is derived from the `entity_id` it
> carries. A receiver drops a part it has already verified, and a part over
> its session's budget of 2,000 verifications a second, **before**
> verifying; a direct part (`hop_count == 0`) must come from its origin's
> own session. A verified part is forwarded at once and verbatim but for
> `hop_count` (split horizon, hop limit 16, partition and tenant filters, as
> for `0x0C00`), kept in a 64 MiB relay cache of each origin's current era,
> and replayed from it to a newly attached peer. `0x0C06` carries `Want`
> (`origin, scope, era, revision` and at most 16 part ranges / 64 parts) and
> `NotHeld` (what the holder holds instead): any holder answers a `Want`
> from its cache, at most 256 parts a second per peer, because the parts
> are signed. A receiver asks 500 ms after a revision's last part arrived,
> from the peers that delivered it first, then the origin, asking each for
> no more than that 256/s answers, and after its rounds give up it retries
> slowly (5 s, doubling to 30 s). A node does not send `0x0C00`, the
> whole set in one packet, any more. It still reads and forwards that of a
> node older than 0.48, but not from an origin whose parts it has verified.
> A `Want` of era 0 to the origin itself is for beacons of its sets: a node
> sends it to a peer that it had taken for failed, when it hears from it again.

> **`0x0C04` carries org-scoped announcements**
> (`ScopedCapabilityAnnouncement`, `behavior/org_scoped_ann.rs`; slice 11 of
> `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md` for version 2).
>
> - **Frame.** Each event is a frame. Relay-frame version 1 is
>   `0x01 ‖ hop_count ‖ envelope`; every node outer-verifies it, deduplicates
>   it on `(provider, grant_id, audience_handle, generation)`, and forwards it
>   opaque up to 16 hops. Version 2 is a **repair answer**, `0x02 ‖ envelope`:
>   unicast, never forwarded, and not deduplicated by the relay gate. It
>   carries the answer to a sealed `Want`; an unexpired copy a member's cache
>   fetched and passes on to the members that asked for it; and the
>   provider's re-sealed copies of parts its keep-alives renewed, sent to a
>   session peer that lacks its era (decision 1A: they never enter a relay
>   gate as new flooded identities).
> - **Relay gate.** A provider's parts envelopes share one gate slot; its
>   share holds 256 identities and admits at most 1,024 per 600 s horizon. A
>   full share evicts its own oldest identity for a newer one; the per-peer
>   and global bounds are fail-closed and never evict.
> - **Envelope.** The envelope (at most 6,144 bytes) is
>   `version ‖ provider ‖ owner_org ‖ owner_cert ‖ audience_handle ‖
>   grant_id ‖ generation ‖ expires_at ‖ nonce ‖ ct_len ‖ ciphertext ‖
>   signature`. The provider signs every byte before the signature under
>   `net-org-scoped-ann-v1`. The ciphertext is XChaCha20-Poly1305 under the
>   audience key, with the framing as associated data and the plaintext
>   padded inside the AEAD to 256-byte buckets.
> - **Envelope version 1** seals a descriptor (`nrpc:` tags): one envelope
>   per owner audience or per grant.
> - **Envelope version 2** (a parts envelope, owner audience only) seals ONE
>   signed capability part of scope 1, the owner stream.
>   - Its associated data is prefixed with `net.cap.org-part.v1`, so neither
>     version's ciphertext opens as the other's.
>   - Its `generation` is a per-envelope relay identity.
>   - The origin pads every parts envelope of a stream to one size (1,280
>     plaintext bytes for format-`0x01` parts); a receiver accepts any
>     whole-bucket size up to the cap.
>   - A receiver takes the part only if its scope is 1 and its `entity_id` is
>     the envelope's provider.
>   - Pre-slice-11 nodes refuse version 2 at decode and do not forward it.
>   - During the transition a provider still sends the version-1 owner
>     envelope beside its parts while it fits the cap. A node whose org
>     parts from that provider have verified does not apply it.
> - **`0x0C06` message type `0x03`** is a sealed org repair:
>   `0x03 ‖ 0x01 ‖ asker ‖ issued_at ‖ nonce ‖ ct_len ‖ ciphertext ‖
>   signature`.
>   - It carries the asker's membership certificate and a `Want` or `NotHeld`
>     for the owner stream, sealed under the owner audience key with
>     associated data `net.cap.org-repair.v1 ‖ asker ‖ issued_at`, and signed
>     by the asker.
>   - It is accepted only from the asker's own session, within ±60 s or the
>     authority's `verification_skew_secs` if that is more, from a member whose certificate is valid and at or above its floor. Anything
>     else gets no answer.
> - **Cleartext `Want` / `NotHeld`** never name a scope but 0. A cleartext
>   `Want` for another scope is answered with nothing at all.

> **`0x0601` was reclaimed.** Handshake relay originally consumed a
> subprotocol ID. It no longer does: a relayed Noise NKpsk0 handshake rides as
> an ordinary routed Net packet with the `HANDSHAKE` bit set in the **Net
> header's** `PacketFlags`, wrapped in the 18-byte routing header, sharing the
> forwarding path with data packets. Nothing in the substrate allocates
> `0x0601` today. Treat it as free, but prefer a fresh ID over reuse — old
> peers may still recognise it.

### `SUBPROTOCOL_REDEX` dispatch codes (`0x0E00`)

The replication subprotocol partitions its payload via a single `dispatch_code: u8` byte immediately after the 2-byte `subprotocol_id`. All multi-byte integers are **little-endian fixed-width** (no varints). `channel_id` is the 32-byte BLAKE2s hash of the channel name with the domain-separation label `"redex-channel-id-v1"`. See `docs/internal/plans/REDEX_DISTRIBUTED_PLAN.md` §2 for full byte layouts.

| Code | Direction | Purpose | Size |
|------|-----------|---------|------|
| `0x20` `SYNC_REQUEST` | replica → leader | Replica asks for events `[since_seq, since_seq + chunk_max)` | 55 B (v0.2), 56 B (with class byte), 64 B (with prefix digest, REPL-07) |
| `0x21` `SYNC_RESPONSE` | leader → replica | Bounded chunk of in-order events, optionally followed by an 8-byte prev digest (REPL-07) | variable |
| `0x22` `SYNC_HEARTBEAT` | bidirectional | Liveness + tail-seq exchange | 52 B, or 53 B with a feature byte (bit 0: answers `0x24`; bit 1: understands bit 7; bit 2: answers `0x26`; bit 7: the sender is quiet, its next heartbeat up to `QUIET_HEARTBEAT_FACTOR` = 20 intervals away) |
| `0x23` `SYNC_NACK` | leader → replica | Structured rejection (typed `error_code`) | variable |
| `0x24` `SYNC_RANGE_REQUEST` | replica → leader | Replica asks for a byte range of the log from `since_seq`. Sent only to a leader whose heartbeat has feature bit 0 | 73 B |
| `0x25` `SYNC_RANGE_PART` | leader → replica | One packet of that range. Carries events larger than a packet, and several packets per round trip | variable |
| `0x26` `SYNC_STATE_REQUEST` | replica → leader | Replica asks for a byte range of the state of the tasks or memories store that folds the log, because the leader has trimmed events its own store needs. Names the snapshot by its digest, or zero for any. Sent only to a leader whose heartbeat has feature bit 2 | 97 B |
| `0x27` `SYNC_STATE_PART` | leader → replica | One packet of that range, with the last event the state reflects, the chain digest up to there, and the length and digest of the whole | variable |
| `0x28..0x2F` | reserved | Future variants | — |

**Quiet heartbeats.** A channel opened with `ReplicationConfig::quiet_when_idle` (blob chunk channels always are) heartbeats every 20 intervals while nothing changes: every peer reports this node's tail, nothing is being synced, and every peer sets bit 1. Its heartbeats then carry bit 7, and a receiver allows that sender 20 times the usual silence before it counts it as failed. The next heartbeat without bit 7 ends that, and one goes out on the first tick that is not calm. A peer that does not set bit 1 keeps the channel at every interval, since it would take a quiet sender for a failed one.

**No `LEADER_ELECTION` code** — election is a pure deterministic function over each node's locally-known state (proximity-graph RTT + replica-set membership + NodeId ordering). The per-channel `ReplicationCoordinator` runtime task runs `elect()` directly when entering `Candidate`; the result drives a `transition_to(Leader | Replica)` call that emits the capability tag via `Mesh::announce_chain` / withdraws via `Mesh::withdraw_chain`. The capability-tag layer is what peers observe; no RedEX-specific election message rides on the wire.

**`SyncNack` error codes** (replica retry-policy key):
- `1` `NotLeader` → re-resolve leader via `Mesh::find_chain_holders`.
- `2` `BadRange` → trim local tail; retry from leader's first available `seq`.
- `3` `Backpressure` → exponential backoff; same `SYNC_REQUEST`.
- `4` `ChannelClosed` → withdraw replica role; emit metric.
- `5` `EventTooLarge` → the event at `since_seq` exceeds what one `SYNC_RESPONSE` can carry; hold position and back off (REPL-01).
- `6` `Diverged` → the replica's log disagrees with the leader's below `since_seq` (its prefix digest differs, or it reaches past the leader's tail); quarantine the replica (REPL-07).
- `7` `NoState` → the leader cannot give the state that a `SYNC_STATE_REQUEST` asks for; the detail says why. Hold position and back off. Only ever an answer to that request.
- `8` `StateGone` → the snapshot that a `SYNC_STATE_REQUEST` names is not served any more; start over with another. Only ever an answer to that request.

Silent stream close is reserved for transport-level failure only; every application-level rejection MUST surface as `SyncNack`.

## Descriptors

Each registered subprotocol has a `SubprotocolDescriptor`:

```rust
pub struct SubprotocolDescriptor {
    pub id: u16,                              // Header field value
    pub name: String,                         // Human-readable (e.g., "causal")
    pub version: SubprotocolVersion,          // This handler's version
    pub min_compatible: SubprotocolVersion,   // Minimum peer version accepted
    pub handler_present: bool,                // false = opaque forwarding only
}

pub struct SubprotocolVersion {
    pub major: u8,   // Breaking changes
    pub minor: u8,   // Backward-compatible changes
}
```

Versions use 2-byte wire format (`[major, minor]`). Compatibility check: both peers' version must satisfy the other's `min_compatible`.

## Registry

`SubprotocolRegistry` maps IDs to descriptors and handlers.

```rust
impl SubprotocolRegistry {
    fn register(&self, descriptor: SubprotocolDescriptor) -> Result<(), RegistryError>
    fn lookup(&self, id: u16) -> Option<SubprotocolDescriptor>
    fn is_handled(&self, id: u16) -> bool
    fn all_descriptors(&self) -> Vec<SubprotocolDescriptor>
}
```

**Opaque forwarding guarantee:** Packets with unregistered `subprotocol_id` values are forwarded to the next hop without modification. This allows new protocols to be deployed incrementally -- intermediate nodes don't need to understand a protocol to forward it.

## Version Negotiation

When two peers establish a session, they exchange `SubprotocolManifest`s listing their supported subprotocols and versions.

```rust
pub struct SubprotocolManifest {
    pub entries: Vec<ManifestEntry>,
}

pub struct ManifestEntry {
    pub id: u16,
    pub version: SubprotocolVersion,
    pub min_compatible: SubprotocolVersion,
}
```

`NegotiatedSet` is the result of negotiation -- the subset of subprotocols both peers support at compatible versions. Packets using non-negotiated subprotocols fall back to opaque forwarding.

**Subprotocol ID for negotiation itself:** `0x0600`.

## Capability Advertisement

Nodes announce supported subprotocols through the capability graph. `SubprotocolRegistry::enrich_capabilities()` adds a tag `subprotocol:0x{id:04x}` for each handled subprotocol to the node's `CapabilitySet`. This enables capability-driven routing -- a migration request routes to the nearest node advertising `subprotocol:0x0500`.

```rust
// On node startup: enrich capabilities with subprotocol tags
let caps = subprotocol_registry.enrich_capabilities(CapabilitySet::new());
// caps now has tags: "subprotocol:0x0400", "subprotocol:0x0500", etc.

// Other nodes discover migration-capable targets via the index
let filter = SubprotocolRegistry::capability_filter_for(0x0500);
let targets = capability_index.query(&filter);
```

## Migration Handler

`MigrationSubprotocolHandler` dispatches inbound migration messages (0x0500) to the `MigrationOrchestrator`, `MigrationSourceHandler`, or `MigrationTargetHandler` as appropriate. It produces outbound messages with correct destination routing. See [COMPUTE.md](COMPUTE.md) for the full migration protocol.

## Source Files

| File | Purpose |
|------|---------|
| `subprotocol/descriptor.rs` | `SubprotocolDescriptor`, `SubprotocolVersion` |
| `subprotocol/registry.rs` | `SubprotocolRegistry`, ID-to-handler mapping, `enrich_capabilities()` |
| `subprotocol/negotiation.rs` | `SubprotocolManifest`, `NegotiatedSet`, version negotiation |
| `subprotocol/migration_handler.rs` | `MigrationSubprotocolHandler`, migration message dispatch |
| `redex/replication.rs` | `SUBPROTOCOL_REDEX` wire codec — `SyncRequest` / `SyncResponse` / `SyncHeartbeat` / `SyncNack` |
