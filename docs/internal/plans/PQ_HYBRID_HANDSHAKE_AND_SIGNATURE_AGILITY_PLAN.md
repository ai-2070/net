# Post-Quantum Hybrid Handshake and Signature Algorithm Agility — Plan

**Status: DRAFT FOR REVIEW (2026-12-02; cross-links updated 2026-12-04).**
Nothing here is authorized for build. Each phase opens only on its own
sign-off. Read at `master` `05c59f127`.

This plan is part of the set sequenced by
[`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md).

This plan covers two independent tracks:

- **Part A — a hybrid X25519 + ML-KEM-768 session handshake** (`net-handshake-v3`).
  It closes the one quantum exposure that matters *today*: session traffic
  recorded now and decrypted once a large quantum computer exists.
- **Part B — signature algorithm agility.** Make it possible to introduce a new
  signature algorithm (ML-DSA, or an Ed25519 + ML-DSA composite) later as a
  version bump, not a redesign. Part B ships **no** post-quantum signatures.

Neither track changes the per-packet data path: payload AEAD stays
ChaCha20-Poly1305 via `ring`, with the same keys and code path once a session
exists.

---

## 0. Where things stand

- **Handshake.** `Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s` (`wire/src/crypto.rs:22`),
  prologue tag `net-handshake-v2` (`wire/src/crypto.rs:61`). Classical only.
- **Signatures.** Ed25519 everywhere (28 signed object families, inventory in
  B.1). No object carries an algorithm identifier. Identities (`EntityId`,
  `OrgId`) *are* raw 32-byte Ed25519 public keys.
- **Post-quantum code.** None. No `ml-kem`, `ml-dsa`, `pqcrypto` or Kyber crate
  in any manifest or lockfile. `snow`'s `hfs` feature is not enabled, and it
  would not help: snow 0.10 offers only pre-standard `Kyber1024`, not FIPS 203
  ML-KEM.
- **Symmetric primitives** (ChaCha20-Poly1305, BLAKE2s, BLAKE3) need no change:
  quantum attacks don't meaningfully weaken them at these key sizes.

### Threat model this plan addresses

| Threat | Needs a quantum computer… | Addressed by |
|---|---|---|
| Record session traffic now, decrypt later | later (any time in the future) | **Part A** |
| Forge a signature / credential | at the time of the attack | Part B prepares; [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) + [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md) deliver |
| Impersonate a responder in a live handshake | at the time of the attack | Not in this plan (see "Not in this plan") |

The pre-shared key already helps against the first row: an outsider who breaks
X25519 still lacks the PSK, which is mixed into the session keys. But the PSK is
mesh-wide, so any PSK holder with a future quantum computer could decrypt
recorded traffic. Part A removes that.

**The PSK itself is delivered over a classical-only channel.** The enrollment
redeem session hands new devices the mesh PSK (`sdk/src/enrollment/bundle.rs`).
Anyone who records a redeem today and breaks X25519 later becomes a PSK holder.
So the PSK is not a reliable outsider defence until
[`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md) ships. That
plan targets no later than A4's release N+1.

---

# Part A — Hybrid handshake (`net-handshake-v3`)

## A.1 Findings

**Message sizes today** (UDP payload, before IP/UDP headers; header is 68 B,
routing header 18 B):

| Path | msg1 | msg2 |
|---|---|---|
| Direct, `NetAdapter`, RTC direct | 116 B | 116 B |
| Routed (`connect_via`; msg1 carries the 8-byte node id) | 142 B | 134 B |
| Leaf-relayed | 134 B | 134 B |

Both Noise payloads are empty on every path except routed msg1
(`mesh.rs:54627-54629`).

**Key derivation** (`wire/src/crypto.rs`):

- Raw Split outputs via snow's `dangerously_get_raw_split()` (`:415`, needs the
  `risky-raw-split` feature, already on).
- `DirectionalKeys::derive` (`:503-536`) expands each Split output with
  `derive_key` (`:1130-1149`): keyed BLAKE2s-MAC extract (`"net-kdf-v1"`) then
  expand over `label ‖ handshake_hash`. Labels `net-packet-{i2r,r2i}-v2`,
  `net-route-hop-{i2r,r2i}-v2` (`:470-473`).
- BLAKE2s-MAC keys are capped at 32 bytes, so a concatenated 64-byte secret
  can't be fed in as the MAC key directly. A.2 hashes first.

**Where handshakes are driven:**

- **Direct, initiator:** `handshake_initiator` (`mesh.rs:55576`) →
  `try_handshake_initiator` (`:55627`). The initiator state is reused across
  retries, and retransmitted msg1s are byte-identical on purpose
  (`:55572-55575`).
- **Direct, responder:** `handshake_responder` (`mesh.rs:55833`) →
  `try_handshake_responder` (`:55945`), paced by `handshake_pacer` (`:56034`).
- **RTC:** `connect_rtc` / `accept_rtc` (`mesh.rs:27006`, `:27081`).
- **Routed:** `try_connect_via_once` (`mesh.rs:54609`, fresh Noise state per
  attempt) and `handle_routed_handshake` (`:32625`).
- **Point-to-point:** `NetAdapter::perform_handshake` (`src/adapter/net/mod.rs:825`).
- **Browser leaf:** `leaf/src/session.rs:176/224/291`. The leaf links
  `net-mesh-wire` and runs **the same `NoiseHandshake` compiled to wasm32**
  over a WebRTC DataChannel (DTLS underneath, NKpsk0 inside).

**Non-Rust code:** none implements Noise or the session KDF. TS, Python and Go
go through napi / pyo3 / the C ABI. The only change outside Rust is new API
surface (A3).

**wasm32 constraint:** CI compiles and *runs* the wire crate on wasm32
(`wasm-wire`, `ci.yml:6834`). `wasm-wire-no-native-deps` (`ci.yml:6954-6995`)
rejects native-only crates. **This rules out `aws-lc-rs` for the wire crate**,
even though it is already in the tree via `str0m`. The ML-KEM implementation
must be pure Rust and wasm32-clean.

**Packet size:** `MAX_PACKET_SIZE = 8192` (`wire/src/protocol.rs:33`). Data
datagrams already reach 8192 B on UDP. There is no PMTU discovery and no
Net-level fragmentation on UDP. So a ~1.3 KB handshake creates no new class of
problem.

**Version negotiation:** none exists. A v2 node fails a v1 peer at msg1
because the prologue differs. The initiator learns the responder's static key
out of band:

- `connect(addr, pubkey, node_id)` in every SDK and binding
- the CLI `--node-pubkey`
- invites: `Rendezvous` `addr|hex|id` (`sdk/src/mesh_enroll.rs:55-97`) and
  `MeshContact.noise_pubkey`
- the browser credential (`anchor_noise_pubkey`, `CREDENTIAL_VERSION = 2`,
  `sdk/src/bootstrap_credential.rs:82`)
- signed `CapabilityAnnouncement.noise_pubkey`

Capability tags of the form `net.<subsystem>.<feature>@<n>`, such as
`net.stream.fragment_reassembly@1` (`capability.rs:682`), are the existing way
to advertise optional features.

**Replay guard (routed path):** keyed on the clear initiator ephemeral (first
32 bytes of msg1, `mesh.rs:32691-32699`). v3 keeps the ephemeral in the same
position, so this is unchanged.

**Benchmarks:** no dedicated handshake benchmark. `benches/cold_start.rs`
reports a "handshake (connect + accept)" stage.

## A.2 Design

**Pattern unchanged; payloads carry the KEM.** v3 keeps
`Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s` and the existing prologue layout, with
the tag changed to `net-handshake-v3`:

- **msg1 payload** = ML-KEM-768 encapsulation key `ek` (1184 B) ‖ existing
  payload (empty, or the 8-byte node id on the routed path).
- **msg2 payload** = ML-KEM-768 ciphertext `ct` (1088 B).

Both travel inside Noise's AEAD, so:

- they are mixed into the handshake hash, and the session binding
  (`handshake_binding`) covers them with no extra work;
- the responder only touches `ek` after msg1 has decrypted, which means after
  the PSK has been verified. **Parties without the PSK cannot make a responder
  do KEM work.** Their cost on the responder is the same X25519 work as today.

The KEM is ephemeral only. The initiator generates a fresh ML-KEM keypair per
handshake. No static ML-KEM key needs distributing, and nothing about how peers
learn each other's keys changes.

**Key combiner.** For each direction:

```text
ikm_dir  = BLAKE2s-256("net-hybrid-ikm-v3" ‖ split_dir ‖ ss_kem)
key      = derive_key(ikm_dir, label_v3 ‖ handshake_hash)
labels   = net-packet-{i2r,r2i}-v3, net-route-hop-{i2r,r2i}-v3
```

- This is a concatenation combiner. The output stays secret if **either**
  `split_dir` (classical) or `ss_kem` (post-quantum) stays secret.
- New `-v3` labels mean a v3 key can never equal a v2 key.
- `session_id` (first 8 bytes of the handshake hash) is derived as today.
- **The exact construction needs sign-off from a cryptography reviewer before
  A1 merges** (decision D2).

**Alternative to put to the D2 reviewer: `NKpsk0+psk2`.** This comes from
[`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md), where it
is the recommended design.

- The responder sends `ct` in the clear, ahead of the Noise msg2 bytes.
- Both sides set `ss_kem` as the `psk2` value, so Noise mixes it into the
  chaining key itself. No custom combiner sits outside Noise.
- A tampered `ct` yields a different `ss_kem` under ML-KEM's implicit
  rejection, and msg2's AEAD then fails.
- Costs:
  - `ct` is bound implicitly through the key rather than through the
    handshake hash;
  - snow's multi-PSK support must be confirmed by the enrollment plan's EQ0
    spike;
  - sizes are unchanged.

Choosing the same construction for both protocols means one review instead of
two.

**Retries:**

- On the direct path, msg1 retransmits must stay byte-identical. The ML-KEM
  keypair is therefore generated once per `NoiseHandshake` and reused across
  retransmits, exactly like the X25519 ephemeral.
- On the routed path, each attempt already builds fresh state, so each attempt
  gets a fresh keypair.
- The decapsulation key and `ss_kem` are zeroized on drop.

**Responder version dispatch.** A v2 msg1 is exactly 48 B of Noise (56 B
routed), and a v3 msg1 is at least 1232 B. The responder picks the prologue by
length before `read_message`, then applies policy. Versions aren't secret, so
dispatching on length leaks nothing. This means the responder state must be
built after seeing msg1, not before. Today it is built before on the direct
path (`mesh.rs:55956-55979`), so that path needs reordering.

**Input validation.** The responder rejects a v3 msg1 whose decrypted payload
is not exactly 1184 B (or 1192 B routed), and performs the FIPS 203
encapsulation-key check before encapsulating.

**Sizes after the change:**

| Path | msg1 v2 → v3 | msg2 v2 → v3 |
|---|---|---|
| Direct / `NetAdapter` / RTC | 116 → **1300 B** | 116 → **1204 B** |
| Routed | 142 → **1326 B** | 134 → **1222 B** |
| Leaf-relayed | 134 → **1318 B** | 134 → **1222 B** |

With IP and UDP headers the largest is 1374 B on IPv6, under a 1500-byte MTU.
It is above the IPv6 minimum of 1280, so tunnels with a small MTU would
fragment it. Data packets already exceed that today. This corrects an earlier
estimate (+2.3 KB on msg1), which assumed a static KEM as well.

**Policy and negotiation.** No blind try-and-fall-back: a timeout-driven
fallback would add a handshake timeout to every first contact with an old
peer, and an active attacker could force it.

```rust
pub enum HandshakePolicy {
    /// Send v2. Accept v2 and v3.
    Classical,
    /// Send v3 when the peer is known to support it, else v2. Accept v2 and v3.
    HybridWhenSupported,
    /// Send v3 only; refuse v2 in both directions.
    HybridRequired,
}
```

A peer is "known to support v3" through any of these signals (decision D3):

1. **Capability tag** `net.handshake.hybrid_mlkem768@1` in its signed
   announcement. Ed25519-signed, so it can't be stripped without a forgery.
2. **Out-of-band key material** that carries the responder's static key gains a
   v3 flag:
   - `Rendezvous` string (format change)
   - `MeshContact`
   - browser credential (`CREDENTIAL_VERSION` 3)

   These are exactly as trusted as the static key they carry.
3. **Sticky upgrade.** Once a session with a peer completed v3, later handshakes
   to that peer within the process lifetime never go back to v2.

**Optional, decision D3b — upgrade on announcement.** When a v2 session's peer
starts advertising the tag, re-handshake once to v3. This is guarded by the
existing busy-rotation logic, so live streams aren't dropped.

**Visibility:**

- `MeshNode::peer_handshake_version(node_id)`
- per-version session counters, so operators can tell when `HybridRequired` is
  safe to turn on

## A.3 Phases

**A0 — prework (no behaviour change)**

1. **The privately tracked A0.1 item.** Investigate and resolve this
   separately, through the private security process. A0 is not complete until
   it is resolved, because A2 edits code it touches.
2. **Baseline benchmark.** Add `benches/handshake.rs`: an in-memory
   initiator/responder round-trip for v2, plus message sizes. That replaces the
   estimates in this plan with measurements.
3. **Choose the ML-KEM crate** (decision D1). It must be pure Rust, pass
   `wasm-wire-no-native-deps`, be constant-time, and pass the NIST FIPS 203
   known-answer tests. Candidates: RustCrypto `ml-kem` and `libcrux-ml-kem`.
   Check each one's current audit and verification status at decision time.

**A1 — wire crate (`net-mesh-wire`)**

- `HandshakeVersion { V2, V3Hybrid }`, `HANDSHAKE_VERSION_TAG_V3`,
  `handshake_prologue_v3`.
- `NoiseHandshake::{initiator,responder}_v3[_with_prologue]`. The existing
  constructors stay v2.
- `into_session_keys_with_binding` branches on version and applies the
  combiner.
- Unit tests in `wire/src/crypto.rs`:
  - v3 round trip;
  - v3 keys ≠ v2 keys for identical Noise inputs;
  - a v2 responder refuses v3 msg1, and a v3 responder refuses v2 msg1;
  - tampered `ek` / `ct` fails;
  - wrong-length payload is rejected;
  - **keys depend on `ss_kem`**: same Split output, different `ss_kem`, so
    different keys. This is the hybrid analogue of
    `nhs01_session_keys_are_not_a_function_of_the_public_handshake_hash`;
  - msg1 ≤ 1400 B assertion;
  - a deterministic fixed-seed vector pinning the v3 KDF output.
- wasm: add `hybrid_handshake_round_trip_runs_on_wasm` to `wire/tests/wasm_wire.rs`
  and to the `wasm-wire` REQUIRED list (`ci.yml:6945-6947`).

**A2 — mesh integration**

- `MeshNodeConfig::handshake_policy` and `NetAdapter` config. Default
  `Classical` for the first release (see A.4).
- All entry points:
  - direct
  - RTC
  - routed (`connect_via`, `handle_routed_handshake`)
  - `connect_direct*`
  - `ensure_session`
  - `blind_relay`
- Responder reorder on the direct path (build the responder after reading
  msg1).
- Capability tag emission, the support lookup, and the sticky upgrade on
  `PeerInfo`.
- **Recommended, not required:** apply `handshake_pacer` to the routed responder
  too. Today it paces only the direct responder (`mesh.rs:56034`). A PSK holder
  can now trigger X25519 + encapsulation per routed msg1.
- New integration test file `tests/handshake_hybrid.rs`. Per repo rules it must
  be pinned in `ci.yml` (`integration-net-core`, next to
  `handshake_retry_resync`). Scenarios:
  - v3↔v3;
  - new node to old node under `HybridWhenSupported` (uses v2, no timeout);
  - `HybridRequired` refuses v2 in both directions;
  - a v3 handshake routed through an old relay (relays forward the bytes
    without decrypting, so this must pass);
  - sticky upgrade survives a re-handshake;
  - a replayed v3 msg1 on the routed path is dropped.

**A3 — leaf, SDKs and bindings**

- **Leaf / browser:**
  - The leaf gets v3 by linking A1.
  - Wire the policy through `leaf/src/session.rs`.
  - The browser credential becomes v3 with the support flag.
  - Confirm DataChannel framing (`rtc/fragment.rs`, leaf `frame`) carries a
    1.3 KB handshake.
- **Add the RTC handshake to the existing `webrtc-browser` REQUIRED tests:**
  - `stage5_*`
  - `mitm_anchor_fails_the_handshake_and_installs_nothing` must still hold
    under v3.
- **SDK first, per AGENTS.md:** `net-mesh-sdk` gains the policy option and
  `peer_handshake_version`. Then the Node, Python and Go/C bindings forward to
  it.
- **C ABI:** a new `NET_HANDSHAKE_*` constant set. Changing the ABI touches the
  Rust code, `include/*.h`, `go/net.h` and Go's `abi_stability_*_test.go` in
  the same commit.

**A4 — rollout and docs**

| Release | Responder | Initiator default |
|---|---|---|
| N | accepts v2 + v3 | `Classical` |
| N+1 | accepts v2 + v3 | `HybridWhenSupported` |
| later, per deployment | — | `HybridRequired` available; operators enable it when counters show no v2 sessions |

**Docs:**

- `docs/TRANSPORT.md`: the Encryption section, the sizes, and the v3
  derivation.
- `docs/SECURITY_DEFAULTS_*.md`
- Release notes in `net/crates/net/docs/releases/`, mirrored with
  `bun run sync:releases`.
- The public claim, once N+1 ships: "Net session traffic is protected against
  record-now-decrypt-later attacks with a hybrid X25519 + ML-KEM-768 key
  exchange."

---

# Part B — Signature algorithm agility

## B.1 Findings

28 signed object families. None are in the wire crate, and all use plain
Ed25519.

**Most already sign a domain tag or version.** That means "the tag names the
algorithm" is already possible: a `-v1` tag means Ed25519, and a new algorithm
arrives under a new tag.

| Group | Members (file) | Already signs a domain/version? |
|---|---|---|
| Org credentials | `OrgMembershipCert` (156 B), `OrgRevocationBundle`, `OrgDispatcherGrant` (185 B), `OrgCapabilityGrant` (318 B), `OrgGrantRevocationBundle`, `OrgCallProof` / `OrgStreamCallProof`, `ScopedCapabilityAnnouncement` (`behavior/org*.rs`) | yes (`net-org-*-v1`) |
| Subnet | grants, issuer grants, floors, presentations, descriptors, gateway ads, export policy, floor status (`subnet/*.rs`) | yes (version byte + `net.subnet.*.v1`) |
| Sensing | `ReadinessAttestation` (`behavior/sensing/wire.rs`) | yes (`net.sensing.attestation.sig.v1`) |
| Session / transport | identity proof, blind-relay REGISTER, leaf `EstablishmentProof`, leaf `SignalEnvelope` | yes |
| Enrollment | join/renewal, invite/receipt, redeem, members, org floor/grant-revocation attestations, browser bootstrap credential (`sdk/src/enrollment*`, `bootstrap_credential.rs`) | yes |
| MeshOS / MCP / payments | `OperatorSignature`, MCP delegated invoke, payments `SignedEnvelope` objects | yes (domain or `object@1` tag) |
| **Gaps** | **`PermissionToken` / `TokenChain`** (`identity/token.rs:141`), **`CapabilityAnnouncement`** (`behavior/capability.rs:2388`), **fold `SignedAnnouncement`** (`behavior/fold/wire.rs:78`), **`IdentityEnvelope`** (`identity/envelope.rs:191`; its version byte is outside the signature) | **no** |

**Structural findings:**

1. **No shared signing layer.**
   - 13 core files build `ed25519_dalek::Signature` directly.
   - `IdentityEnvelope` bypasses even `EntityId::verify`.
   - The browser leaf duplicates the helpers (`leaf/src/identity.rs:191,203`,
     `leaf/src/org/*`).
   - Only payments has a trait (`SignedEnvelope`).
2. **Fixed-64-byte assumptions at boundaries:**
   - `include/net_deck.h:602-609` ("len MUST be 64");
   - the raw sign/verify FFI;
   - Node, Python and Go org-vector tests that assert a fixed signature offset
     and a 65-byte postcard field;
   - `grant_signature: [u8; 64]` used as a routing-currentness key
     (`org_routing_registry.rs:229`, pinned by the CI witness
     `the_signed_grant_identity_is_part_of_scope_currentness`).
3. **Signature bytes feed identifiers:**
   - org-call credential digests (`org_call.rs:161`)
   - `OrgDispatcherGrant::revocation_id`

   Any byte change to those formats changes those identifiers.
4. **Identity = Ed25519 key.** Six sites turn a raw 32-byte id into a
   `VerifyingKey`. `node_id` / `origin_hash` and the Noise static key are
   derived from it. **This, not the signature field, is the real blocker for
   ML-DSA.** It is out of scope here (see "Not in this plan").
5. **Hot paths:**
   - sensing attestations (signed every 50 ms per stream);
   - org-gated RPC calls (4 uncached `verify_strict` same-org, 5 cross-org,
     counting the provider's re-check of its own owner certificate; see
     [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md));
   - capability announcements (per received announcement).

   Any refactor here gets a before/after benchmark.

## B.2 Design

**Rule: the signed domain tag names the algorithm.** Every signed format signs
a versioned domain tag. Every existing `-v1` tag is defined as Ed25519. A
future algorithm ships as a new tag version that also carries an explicit
`sig_alg` byte inside the signed bytes. Verifiers dispatch on the tag and reject
unknown versions.

**Recommendation: do not add an explicit algorithm byte to all 28 formats
now** (decision D6). It would change the bytes of every format, including:

- cross-language fixtures;
- persisted stores (NMDJ, NMSM, NMSF, NMEL, org authority files);
- CI-pinned digests and identifiers derived from signature bytes.

None of that would improve security today. The tag rule gets the same agility.
The work is in the gaps:

- **A shared signing layer.** One `SigAlg` registry, one place where
  `verify_strict` is called, one place to add ML-DSA later.
- **The four formats that sign no version or domain.**
- **Length-agnostic boundaries**, where that is cheap.

```rust
#[non_exhaustive]
pub enum SigAlg {
    Ed25519 = 0x01,
    // Reserved, not implemented: 0x02 ML-DSA-65, 0x03 Ed25519+ML-DSA-65 composite.
}

pub struct SignatureBytes { alg: SigAlg, bytes: SmallVec<[u8; 64]> }

pub fn sign(key: &SigningKey, domain: &'static [u8], msg: &[u8]) -> SignatureBytes;
pub fn verify(key: &PublicKey, domain: &'static [u8], msg: &[u8], sig: &SignatureBytes)
    -> Result<(), SigError>;   // verify_strict for Ed25519
```

Where it lives is decision D5. The recommendation is a `sig` module in
`net-mesh-wire` behind a feature, so core and leaf share one implementation
instead of two. `ed25519-dalek` is pure Rust, but this must be confirmed
against `wasm-wire-no-native-deps`.

## B.3 Phases

**B0 — shared signing layer (no wire change)**

- Add the module, `SigAlg`, `SignatureBytes`, `sign` / `verify`, and a test
  registry of every domain tag in use. The test asserts each tag is unique and
  ends in a version.
- Add before/after benchmarks to the existing `org_signature` and
  `sensing_signature` benches.

**B1 — migrate every call site (no wire change)**

Order by blast radius:

1. subnet (no cross-language parsers);
2. enrollment / SDK;
3. MeshOS / MCP;
4. org family (cross-language fixtures);
5. sensing and org-call (hot paths);
6. leaf mirrors;
7. `IdentityEnvelope`.

**The proof of "no wire change"** is that every existing golden vector,
cross-language fixture, persisted-store test and CI count floor passes
**unmodified**:

- `cross_lang_wire`, `cross_lang_org`, the payments golden vectors
- Go / Node / Python vector rosters
- leaf floors
- org routing / gate / mesh floors

No fixture may be regenerated in B1. Benchmarks must show no regression on the
two hot paths.

**B2 — close the four gaps**

Each gets a v2 that signs `domain ‖ version ‖ sig_alg ‖ body`. Rollout:

- Verifiers accept v1 and v2 for one release.
- Emitters switch to v2 in the next release.
- v1 acceptance is removed after the deprecation window (decision D7).

| Format | Notes / hazards to resolve in review |
|---|---|
| `CapabilityAnnouncement` (JSON) | **Resolved: needs a new frame, not a new field.** Core verifiers and forwarders re-encode the parsed struct. An added field would break old nodes, and an old forwarder would strip it and break the signature for everyone downstream. Delivered by [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md): binary v2 on subprotocol `0x0C05`, domain `net-capability-announcement-v2`. That plan's CA phases replace this row. |
| fold `SignedAnnouncement<P>` (postcard) | Postcard isn't self-describing, so an added field breaks old parsers. Version it at the envelope level (or via `kind` space). |
| `PermissionToken` / `TokenChain` (169 B fixed) | Largest change. `subnet/auth.rs:25-28` requires the layout to stay byte-identical, so read why first. The C ABI `net_parse_token` / `net_verify_token` and Go/TS/Python wrappers, the `enroll_exchange.json` fixture, and SDK stores (NMDJ/NMSM/NMCM) all carry it. |
| `IdentityEnvelope` (209 B) | Sign the version byte and add a domain. Bump to version 2. Old snapshots (`SNAPSHOT_VERSION = 2`) must still open. |

**B3 — length-agnostic boundaries**

- **C ABI:** signature lengths are validated per algorithm instead of being
  documented as "MUST be 64" (`net_deck.h`, raw sign/verify). Add an
  `alg`-aware sign call that reports the length. ABI changes land with the
  headers, `go/net.h` and `abi_stability_*_test.go` in one commit.
- **Go/TS/Python vector tests:** derive signature offsets from the encoded
  length instead of constants.
- **`grant_signature: [u8; 64]` routing key:** leave it, and document it. It
  changes only when a non-Ed25519 grant format exists. Changing it now would
  touch a CI-pinned security witness for no benefit.

**B4 — convention**

- Add the rule ("sign a versioned domain tag; a new algorithm is a new tag
  version with a signed `sig_alg`") to `docs/IDENTITY.md` and `AGENTS.md`.
- The B0 domain-tag registry test makes a new signed format without a tag fail
  CI.

---

## Sequence

```text
A0 ──► A1 ──► A2 ──► A3 ──► A4 (release N: accept; N+1: prefer)
B0 ──► B1 ──► B2 ──► B3 ──► B4        (independent of A; can run in parallel)
```

**Part A is the priority.** It is the only part that changes the security
posture today. B0/B1 are mechanical and can run alongside it. B2 is the only
part of B that changes wire formats.

## Done means

- **Part A:**
  - v3 is negotiated between upgraded nodes on every handshake path
    (direct, routed, RTC, leaf, `NetAdapter`);
  - `HybridRequired` refuses v2 both ways;
  - an old relay forwards v3 unchanged;
  - the per-packet data path is unchanged;
  - handshake benchmark numbers for v2 and v3 are recorded;
  - all new tests are pinned in `ci.yml`, including the wasm REQUIRED list;
  - TRANSPORT.md and the release notes describe it.
- **Part B:**
  - every signature in core, SDK and leaf goes through one layer;
  - every signed format signs a versioned domain tag;
  - no fixture was regenerated in B0/B1;
  - the four gap formats have v2 shipped and v1 deprecated;
  - ABI boundaries no longer hard-code 64 bytes;
  - adding ML-DSA later requires a new tag version per format plus the identity
    redesign, and nothing else.

## Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| D1 | ML-KEM crate | Pure Rust, wasm32-clean, FIPS 203 KAT-passing. Choose between RustCrypto `ml-kem` and `libcrux-ml-kem` on current audit/verification status. `aws-lc-rs` is excluded from the wire crate. |
| D2 | Key combiner | The A.2 construction, signed off by a cryptography reviewer (external if possible) before A1 merges. |
| D3 | Support signals | Capability tag + v3 flag on Rendezvous / `MeshContact` / browser credential + sticky upgrade. No blind fallback. |
| D3b | Upgrade on announcement | Yes, guarded by busy-rotation. |
| D4 | Default policy per release | Table in A4. |
| D5 | Signing-layer location | `sig` module in `net-mesh-wire`, shared by core and leaf. |
| D6 | Explicit `sig_alg` in all formats now vs. tag rule | Tag rule now; explicit byte only in new tag versions. |
| D7 | v1 deprecation window for the B2 formats | One minor release of dual acceptance. |
| D8 | Enrollment protocol | **Answered:** [`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md), shipping no later than A4's N+1. |

## Not in this plan

The items below were out of scope when this plan was first written. Each now
has its own plan; [`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md)
sequences them.

- **ML-DSA or composite signatures themselves.** Part B only prepares for them.
  See [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md).
- **Identity redesign.** `EntityId` / `OrgId` as raw Ed25519 keys; `node_id`,
  `origin_hash` and the Noise static key derived from them. See
  [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md).
- **Size limits that composite signatures would break:**
  - org-call proofs: [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md)
  - sensing attestations: [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md)
  - capability announcements: [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md)
- **Post-quantum responder authentication** (a static ML-KEM key,
  KEMTLS-style). It defends only against an attacker who has a quantum
  computer at handshake time.
- **The enrollment redeem protocol.** See
  [`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md).
- **Payments chain signatures** (EIP-3009, SVM, XRPL). These are set by the
  chains, not by Net.
