# Post-Quantum Hybrid Handshake and Signature Algorithm Agility — Plan

**Status: DRAFT FOR REVIEW (2026-12-02; cross-links updated 2026-12-04).**
Nothing here is authorized for build. Each phase opens only on its own
sign-off. Written at `master` `05c59f127` (2026-12-04); re-read and updated at
`b26285528` (v0.48.0) on 2026-12-16; code references
refreshed at `a49b58e3a` on 2026-12-17.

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
ChaCha20-Poly1305 (`ring` natively, the pure-Rust `chacha20poly1305` on wasm32
and ESP-IDF, behind the `wire/src/aead.rs` seam), with the same code path once
a session exists.

---

## 0. Where things stand

- **Handshake.** `Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s` (`wire/src/crypto.rs:23`),
  prologue tag `net-handshake-v2` (`HANDSHAKE_VERSION_TAG`, `wire/src/crypto.rs:70`).
  Classical only. Since v0.48 (NHS-02) every handshake message carries a
  flags byte, and a routed msg1 can carry a proof of incumbency (A.1).
- **Signatures.** Ed25519 everywhere (30 signed object families: the 28 of
  the first draft, capability parts, which landed in v0.48, and the sealed
  org repair of capability-parts slice 11, merged after it; inventory in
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

**Updated 2026-12-16: NHS-02 and what v3 does not change.** Under NKpsk0 the
initiator is anonymous, so any PSK holder can claim a node id. v0.48's NHS-02
(`docs/internal/plans/NHS02_ROUTED_REPLACEMENT_DESIGN.md`) lets a routed msg1
replace a *live* session only with a proof of incumbency (a BLAKE2s-MAC under a
key derived from the incumbent session's route-hop keys) or after the
incumbent fails a probe on subprotocol `0x0A03`. The release notes list its
remainder as not fixed: a PSK holder can still claim a node id that has no
session, and a replayed msg1 is admitted once its incumbent is silent or fails
a probe. v3 keeps NKpsk0, so:

- **v3 changes none of that remainder.** The initiator stays anonymous. A
  replayed v3 msg1 still displaces without yielding keys, just as a v2 one
  does: the replayer holds neither the X25519 ephemeral nor the ML-KEM
  decapsulation key. Closing the remainder means binding node ids to
  identities, which is
  [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md) and identity-proof work, not
  this plan.
- **The proof stays classically protected inside v3.** It rides in msg1,
  which Noise encrypts under `es` and the PSK. `ss_kem` exists only from msg2
  on. By design the tag does not bind the msg1 ephemeral. So a PSK holder
  with a quantum computer *at the time of the attack* could read a live tag
  and reuse it in a fresh msg1 to replace a live incumbent. That falls under
  the third row of the table above, alongside breaking the responder's static
  key, and stays out of scope. Recorded traffic gives nothing later: a tag is
  worthless once its incumbent session is replaced.

---

# Part A — Hybrid handshake (`net-handshake-v3`)

## A.1 Findings

**Message sizes today** (UDP payload, before IP/UDP headers; header is 68 B
(`wire/src/protocol.rs:17`), routing header 18 B (`wire/src/route_codec.rs:25`);
a Noise message is the 32-byte ephemeral, the payload and a 16-byte tag):

| Path | msg1 | msg2 |
|---|---|---|
| Direct `MeshNode` (`connect` / `accept`) and native RTC | 117 B | 117 B |
| `NetAdapter` (point-to-point) | 116 B | 116 B |
| Browser leaf to anchor (RTC; leaf msg1, anchor `accept_rtc` msg2) | 116 B | 117 B |
| Routed (`connect_via`) | 143 B; **183 B with an incumbency proof** | 135 B |
| Leaf-relayed (leaf to leaf through an anchor) | 134 B | 134 B |

**Updated 2026-12-16 (NHS-02, v0.48).** Noise payloads are no longer empty
(`src/adapter/net/handshake_payload.rs`):

```text
routed msg1        = node_id (u64 LE) ‖ flags (u8) ‖ [ session_id (u64 LE) ‖ tag (32) ]
direct msg1, msg2  = flags (u8)          // MeshNode direct, routed msg2, RTC
```

- `flags`: `0x01` answers incumbency probes, `0x02` a proof follows (routed
  msg1 only).
- The proof is `IncumbencyProof { session_id, tag }`. Its tag is
  `rotation_tag` (`wire/src/crypto.rs:1212`) under `rotation_key`
  (`:1189`), which is derived from the incumbent's route-hop keys
  (labels `net-rotation-key-v1` and `net-routed-rotation-v1`). The
  initiator attaches it when it already holds a session with the
  destination (`try_connect_via_once`, `mesh.rs:56516-56527`).
- `NetAdapter` (`src/adapter/net/mod.rs:891`, `:1153`) and the leaf
  (`leaf/src/session.rs:199`, `:324`) still send empty payloads.
- Every decoder ignores bytes past what it reads, and a message with no flags
  byte comes from an older peer. **The v2 payloads are therefore open-ended:**
  later fields can be appended.

**Key derivation** (`wire/src/crypto.rs`):

- Raw Split outputs via snow's `dangerously_get_raw_split()` (`:431`, needs the
  `risky-raw-split` feature, already on for every target in `wire/Cargo.toml`).
- `DirectionalKeys::derive` (`:519-552`) expands each Split output with
  `derive_key` (`:1146-1165`): keyed BLAKE2s-MAC extract (`"net-kdf-v1"`) then
  expand over `label ‖ handshake_hash`. Labels `net-packet-{i2r,r2i}-v2`,
  `net-route-hop-{i2r,r2i}-v2` (`:486-489`).
- The NHS-02 `rotation_key` (`:1189`) is derived from a session's route-hop
  keys. A v3 session's rotation key therefore inherits the hybrid derivation
  with no change.
- BLAKE2s-MAC keys are capped at 32 bytes, so a concatenated 64-byte secret
  can't be fed in as the MAC key directly. A.2 hashes first.

**Where handshakes are driven:**

- **Direct, initiator:** `handshake_initiator` (`mesh.rs:57520`) →
  `try_handshake_initiator` (`:57572`). The initiator state is reused across
  retries, and retransmitted msg1s are byte-identical on purpose (the doc at
  `:57494-57519`).
- **Direct, responder:** `handshake_responder` (`mesh.rs:57782`) →
  `try_handshake_responder` (`:57894`), paced by `handshake_pacer`
  (`check_and_record` at `:57983`).
- **RTC:** `connect_rtc` (`mesh.rs:27764`, which drives `handshake_initiator`)
  and `accept_rtc` (`:27842`).
- **Routed:** `try_connect_via_once` (`mesh.rs:56495`, fresh Noise state per
  attempt) and `handle_routed_handshake` (`:33609`). Since NHS-02 the routed
  responder verifies msg1 there and then runs the rotation gate and install in
  `install_routed_msg1`. That step may hold msg2 through a probe round
  (`hold_for_probe`, `:34284`; at most `MAX_PENDING_PROBE_REPLACEMENTS` = 64
  held, `:4884`).
- **Point-to-point:** `NetAdapter::perform_handshake` (`src/adapter/net/mod.rs:831`).
- **Browser leaf:** `LeafSession` `initiate` / `read_msg2` / `respond`
  (`leaf/src/session.rs:187/236/297`). The leaf links
  `net-mesh-wire` and runs **the same `NoiseHandshake` compiled to wasm32**
  over a WebRTC DataChannel (DTLS underneath, NKpsk0 inside). The leaf does
  not do routed handshakes.
- **Install:** since NHS-05, no path installs a session after shutdown. The
  direct and RTC paths go through `install_peer_transition` /
  `install_peer_locked` (`mesh.rs:28430`, `:28507`), and the routed path
  through `install_routed_msg1`. v3 changes the keys these receive and adds no
  install path.

**Non-Rust code:** none implements Noise or the session KDF. TS, Python and Go
go through napi / pyo3 / the C ABI. The only change outside Rust is new API
surface (A3).

**wasm32 and ESP32 constraint:** CI compiles and *runs* the wire crate on
wasm32 (`wasm-wire`, `ci.yml:7130`).

- **Corrected 2026-12-16:** `wasm-wire-no-native-deps` (`ci.yml:7250-7296`)
  does not reject native crypto. It asserts only that the wire crate's host
  and wasm32 graphs contain no `tokio`, `mio`, `socket2` or `net-mesh`.
- What rules out C-built crypto is the per-target dependency split in
  `wire/Cargo.toml`. On wasm32 and ESP-IDF the wire crate swaps `ring` for the
  pure-Rust `snow` resolver and `chacha20poly1305`, because `ring` needs a C
  toolchain for those targets. `wasm-wire` then has to build and run.
- Since v0.48 the wire crate and the leaf also build for ESP32 (ESP-IDF;
  `fff392d02`, `4afccd1b8`, `031c95ad6`). That port trimmed flash and
  per-session heap. No CI job builds ESP-IDF.

**So `aws-lc-rs` stays ruled out for the wire crate**, even though it is
already in the tree via `str0m`. The ML-KEM implementation must be pure Rust,
build for wasm32 and ESP-IDF, and pass `wasm-wire`. Its flash and heap cost on
ESP32 should be measured in A0 (D1).

**Packet size:** `MAX_PACKET_SIZE = 8192` (`wire/src/protocol.rs:33`). Data
datagrams already reach 8192 B on UDP. There is no PMTU discovery and no
Net-level fragmentation on UDP. So a ~1.3 KB handshake creates no new class of
problem for data-path reachability.

**Updated 2026-12-16:** capability parts (v0.48) did adopt a no-IP-fragmentation
ceiling for one control message: `MAX_PART_DATAGRAM = 1,232`
(`wire/src/cap_part/mod.rs:80`), the IPv6 minimum MTU less 48 B of headers.
Every v3 msg1 (1,300–1,367 B UDP payload, A.2) is over that ceiling; every
v3 msg2 (1,204–1,223 B) is under it. Whether the handshake should meet the
same ceiling is decision D9.

**Version negotiation:** none exists. A v2 node fails a v1 peer at msg1
because the prologue differs. The initiator learns the responder's static key
out of band:

- `connect(addr, pubkey, node_id)` in every SDK and binding
- the CLI `--node-pubkey`
- invites: `Rendezvous` `addr|hex|id` (`sdk/src/mesh_enroll.rs:56-91`; `decode`
  refuses a fourth field, so adding one is a format change) and
  `MeshContact.noise_pubkey` (`sdk/src/enrollment/bundle.rs:206`)
- the browser credential (`anchor_noise_pubkey`, `CREDENTIAL_VERSION = 2`,
  `sdk/src/bootstrap_credential.rs:82`)
- signed `noise_pubkey` in the capability announcement: the legacy
  `CapabilityAnnouncement` field on `0x0C00`, and in capability parts
  (`0x0C05`, v0.48) the `node` entry's `NodeBody::noise_pubkey`
  (`behavior/capability_entry.rs:139`)

Capability tags of the form `net.<subsystem>.<feature>@<n>`, such as
`net.stream.fragment_reassembly@1` (`capability.rs:682`), are the existing way
to advertise optional features. In capability parts the `net` namespace rides
the signed `node` entry (`NODE_NAMESPACES`, `capability_entry.rs:82`).

**Replay guard (routed path):** keyed on the clear initiator ephemeral (first
32 bytes of msg1, captured in `handle_routed_handshake` at `mesh.rs:33670-33685`).
The check itself is rule 0 of the NHS-02 gate, `routed_rotation_outcome`
(`mesh.rs:2208`): a msg1 whose ephemeral installed the current incumbent is
dropped, proven or not. Any other replayed msg1 counts as unproven and is
admitted once the incumbent is silent or fails a probe (NHS-02's remainder,
section 0). v3 keeps the ephemeral
in the same position, so this is unchanged.

**Benchmarks:** no dedicated handshake benchmark. `benches/cold_start.rs`
reports a "handshake (connect + accept)" stage.

## A.2 Design

**Pattern unchanged; payloads carry the KEM.** v3 keeps
`Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s` and the existing prologue layout, with
the tag changed to `net-handshake-v3`:

- **msg1 payload** = ML-KEM-768 encapsulation key `ek` (1184 B) ‖ the v2 msg1
  payload. That payload is empty (`NetAdapter`, leaf), the flags byte (direct
  `MeshNode`, RTC), or on the routed path `node_id ‖ flags ‖ [incumbency
  proof]`.
- **msg2 payload** = ML-KEM-768 ciphertext `ct` (1088 B) ‖ the v2 msg2 payload
  (empty, or the flags byte).

**How v3 carries the NHS-02 proof (updated 2026-12-16).** It carries it
unchanged, after `ek`.

- `ek` goes first because the NHS-02 payload is open-ended: decoders ignore
  trailing bytes, for later fields. A fixed-length prefix keeps that true
  under v3. The responder splits off the first 1184 bytes and hands the rest
  to the existing `handshake_payload` decoders.
- The proof is keyed by the *incumbent* session's route-hop keys, whatever
  version made that session. So a v3 msg1 can prove incumbency over a v2
  incumbent (the upgrade case D3b relies on), and a v2 msg1 over a v3
  incumbent.
- The proof stays in msg1, protected by `es` and the PSK but not by ML-KEM
  (section 0).
- The `0x0A03` probe and the rotation gate are unchanged.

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

**Responder version dispatch.** A v3 msg1 is at least 1232 B of Noise
(32 + 1184 + 16). The responder picks the prologue by length before
`read_message`, then applies policy. Versions aren't secret, so dispatching on
length leaks nothing.

- **Updated 2026-12-16:** a v2 msg1 no longer has one fixed length. It is
  48 B of Noise from `NetAdapter`, the leaf or a pre-0.48 peer, and 49 B from a
  0.48 `MeshNode`. Routed it is 56 B (pre-0.48), 57 B, or 97 B with a proof.
  Because NHS-02 leaves the payload open to later fields, the rule is a
  threshold (below 1232 B means v2), not an exact match.
- That threshold binds every future v2 extension: **a v2 msg1 payload must
  stay under 1184 B.** A1 pins this with a test.
- The responder state must be built after seeing msg1, not before. Today the
  direct responder builds ONE responder before the wait and reuses it for
  every candidate datagram (`mesh.rs:57907-57928`, to avoid re-parsing the
  pattern per junk datagram), and `accept_rtc` builds before reading too
  (`:27857`). Both need reordering: keep one reusable responder per version
  and pick by length. The routed responder already builds per msg1
  (`:33662`), so it only needs the length check first.

**Input validation.** The responder rejects a v3 msg1 whose decrypted payload
is shorter than 1184 B (1192 B routed: `ek` plus the 8-byte node id). It
decodes the remainder with the existing `handshake_payload` decoders. Before
encapsulating, it performs the FIPS 203 encapsulation-key check on `ek`. The
initiator likewise rejects a v3 msg2 payload shorter than 1088 B.

**Sizes after the change:**

Updated 2026-12-16 for the NHS-02 payloads (v2 column as in A.1; v3 adds
1184 B to msg1 and 1088 B to msg2):

| Path | msg1 v2 → v3 | msg2 v2 → v3 |
|---|---|---|
| Direct `MeshNode` / native RTC | 117 → **1301 B** | 117 → **1205 B** |
| `NetAdapter` | 116 → **1300 B** | 116 → **1204 B** |
| Leaf to anchor (RTC) | 116 → **1300 B** | 117 → **1205 B** |
| Routed, no proof | 143 → **1327 B** | 135 → **1223 B** |
| Routed, with incumbency proof | 183 → **1367 B** | 135 → **1223 B** |
| Leaf-relayed | 134 → **1318 B** | 134 → **1222 B** |

With IP and UDP headers, the largest is a routed msg1 that carries a proof:
**1,415 B on IPv6** (1,367 + 48). The first draft said 1,374 B, before the
NHS-02 proof added 41 B to the routed msg1. That is still under a 1500-byte
MTU. It is above the IPv6 minimum of 1280, so tunnels with a small MTU would
fragment it. Data packets already exceed that today; see D9 for the
capability-part ceiling. This corrects an earlier estimate (+2.3 KB on msg1),
which assumed a static KEM as well.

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
   announcement. Since v0.48 that means the `node` entry of its capability
   parts (`0x0C05`, `net` namespace), and the legacy `0x0C00` announcement
   while it is still sent. Ed25519-signed, so it can't be stripped without a
   forgery.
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
existing busy-rotation logic, so live streams aren't dropped. On the routed
path the upgrade carries an NHS-02 proof over the v2 incumbent. Without one,
the responder's gate refuses it while the incumbent is live: gate rules 3 and
4 probe the incumbent or wait for it to fall silent.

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
3. **Choose the ML-KEM crate** (decision D1). It must be pure Rust, build for
   wasm32 (`wasm-wire`) and ESP-IDF, keep `wasm-wire-no-native-deps` green, be
   constant-time, and pass the NIST FIPS 203 known-answer tests. Record its
   ESP32 flash and per-handshake heap cost. Candidates: RustCrypto `ml-kem` and `libcrux-ml-kem`.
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
  - a short payload is rejected, and the v2 payload after `ek` (flags,
    routed node id, incumbency proof) round-trips through the
    `handshake_payload` decoders;
  - the dispatch threshold: the largest v2 msg1 this version can send (a
    routed msg1 with a proof) is under 1232 B of Noise;
  - **keys depend on `ss_kem`**: same Split output, different `ss_kem`, so
    different keys. This is the hybrid analogue of
    `nhs01_session_keys_are_not_a_function_of_the_public_handshake_hash`;
  - msg1 ≤ 1400 B assertion (UDP payload, measured on the routed msg1 with a
    proof: 1,367 B);
  - a deterministic fixed-seed vector pinning the v3 KDF output.
- wasm: add `hybrid_handshake_round_trip_runs_on_wasm` to `wire/tests/wasm_wire.rs`
  and to the `wasm-wire` required-test loop (`ci.yml:7241-7243`, beside
  `routed_round_trip_runs_on_wasm`).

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
- Responder reorder on the direct and `accept_rtc` paths: pick the version by
  msg1 length, with one reusable responder per version.
- The v3 payload split (`ek` ‖ NHS-02 payload) on every path. The routed
  initiator keeps attaching the incumbency proof, and the routed responder
  keeps running the NHS-02 gate (`install_routed_msg1`) unchanged.
- Capability tag emission, the support lookup, and the sticky upgrade. The
  first draft put these on `PeerInfo`. NHS-02 put its per-handshake probe bit
  on `NetSession` (`set_peer_answers_probe`, `wire/src/session.rs:735`), so
  the handshake version probably belongs there too, beside it (D10).
- A handshake over a 1280-MTU path (the D9 measurement).
- **Recommended, not required:** apply `handshake_pacer` to the routed responder
  too. It still paces only the direct responder (`mesh.rs:57983`). A PSK
  holder can now trigger X25519 + encapsulation per routed msg1. Each
  unproven msg1 against a probe-answering incumbent also holds its msg2 (now
  carrying `ct`) through a probe round, bounded by
  `MAX_PENDING_PROBE_REPLACEMENTS` (64).
- New integration test file `tests/handshake_hybrid.rs`. Per repo rules it must
  be pinned in `ci.yml` (`integration-net-core`, next to
  `handshake_retry_resync`). Scenarios:
  - v3↔v3;
  - new node to old node under `HybridWhenSupported` (uses v2, no timeout);
  - `HybridRequired` refuses v2 in both directions;
  - a v3 handshake routed through an old relay (relays forward the bytes
    without decrypting, so this must pass);
  - sticky upgrade survives a re-handshake;
  - a replayed v3 msg1 whose ephemeral installed the incumbent is dropped
    (NHS-02 gate rule 0). Other replays are NHS-02's open remainder, not a
    v3 property;
  - a proven routed v3 msg1 replaces a live v2 incumbent (the D3b upgrade),
    and an unproven one is refused while the incumbent answers its `0x0A03`
    probe;
  - shutdown during a v3 handshake installs nothing (the NHS-05 witnesses
    hold under v3).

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

30 signed object families: the 28 of the first draft, plus capability parts,
which landed in v0.48, plus the sealed org repair of capability-parts slice 11
(#1619, merged 2026-12-17, after v0.48). All use plain Ed25519.

The wire crate (`net-mesh-wire`) has no Ed25519 dependency, and nothing in it
signs or verifies. Since v0.48 it does own one signed *format*: the
capability-part codec and its signed-bytes function (`wire/src/cap_part/`).
Each caller signs and verifies.

**Re-checked 2026-12-16.** Since `05c59f127`, the set of non-test files that
sign or verify gained only capability parts. Those are
`src/adapter/net/capability_parts.rs` (core emitter, signing at `:2720`, and
verifier at `:2301`), `leaf/src/cap_parts.rs:196` (leaf verifier) and
`leaf/src/node.rs:3465` (leaf emitter). The candidates the review was asked
to check are not new signed formats:

- The gang quorum frames (`0x1200`, `behavior/gang/quorum_wire.rs`) are
  unsigned and ride the session. A `Propose` carries the proposer's existing
  fold `SignedAnnouncement<ReservationAnnouncement>` as its authority, so the
  fold gap below now also travels inside `0x1200`.
- `net-mcp-invoke-v2` (`adapters/mcp/src/wrap/delegation.rs:49`) was already
  v2 at `05c59f127`; it is the "MCP delegated invoke" row.
- SENSE grants reuse `OrgCapabilityGrant` (the `SENSE` right bit,
  `org_grant.rs:142`). The org and granted sensing audiences
  (`net.sensing.org-audience.v1`, `net.sensing.granted-audience.v1`) are
  BLAKE3 commitments, not signatures.
- The org sensing leader and coalesced watch add no signature.
- REPL-07 chain digests are unsigned xxh3 (`redex/chain.rs`).
- DECK-01 signs ICE commits with the existing `OperatorSignature`.
- Capability-part repair messages (`Want` / `NotHeld` on `0x0C06`,
  `wire/src/cap_part/repair.rs`) are unsigned and ride the session.

**Re-checked 2026-12-17 at `a49b58e3a`.**

- **Slice 11 (#1619) adds one signed format, the sealed org repair**
  (`SealedOrgRepair`, `0x0C06` message type `0x03`): sealed with
  `seal_org_repair` (`behavior/org_scoped_parts.rs:169`, signed at `:195`),
  verified at `:277`. The asker signs under `net.cap.org-repair.v1`, over a
  signed version byte, with a fixed 64-byte signature (`SIGNATURE_LEN`,
  `:59`).
- **Not new families:**
  - the slice-11 parts envelope is version 2 of `ScopedCapabilityAnnouncement`
    under the same `net-org-scoped-ann-v1` signature, and its version byte is
    signed;
  - the part sealed inside is an ordinary `net.cap.part.v1` part, signed at
    `capability_parts_org.rs:1049` and verified at `org_scoped_parts.rs:107`;
  - #1622 adds a signing site for the existing part format,
    `PartEmitter::renew` (`wire/src/cap_part/emit.rs:418`), which re-signs
    held parts at each keep-alive.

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
| MeshOS / MCP / payments | `OperatorSignature` (`net.meshos.ice.v1`, `net.meshos.admin.v1`), MCP delegated invoke (`net-mcp-invoke-v2`), payments `SignedEnvelope` objects | yes (domain or `object@1` tag) |
| Capability parts (new in v0.48) | part signature over `"net.cap.part.v1" ‖ part[1..end−64]` (`wire/src/cap_part/header.rs`, `PART_SIGNING_DOMAIN` at `mod.rs:119`); signed by the core and leaf emitters, verified as listed above | yes (domain + a signed `format` byte, `0x01`); no `sig_alg`, fixed 64-byte signature |
| Sealed org repair (slice 11, #1619; added 2026-12-17) | `SealedOrgRepair` (`behavior/org_scoped_parts.rs`), `0x0C06` type `0x03`, signed by the asker | yes (`net.cap.org-repair.v1` + a signed version byte, `0x01`); fixed 64-byte signature |
| **Gaps** | **`PermissionToken` / `TokenChain`** (`identity/token.rs:141`), **legacy `CapabilityAnnouncement`** (JSON on `0x0C00`, `behavior/capability.rs:2394`), **fold `SignedAnnouncement`** (`behavior/fold/wire.rs:78`), **`IdentityEnvelope`** (`identity/envelope.rs:191`; its version byte is outside the signature) | **no** |

**Structural findings:**

1. **No shared signing layer.**
   - 13 core files build `ed25519_dalek::Signature` directly.
   - `IdentityEnvelope` bypasses even `EntityId::verify`.
   - The browser leaf duplicates the helpers (`leaf/src/identity.rs:191,203`,
     `leaf/src/org/*`).
   - Only payments has a trait (`SignedEnvelope`).
2. **Fixed-64-byte assumptions at boundaries:**
   - `include/net_deck.h:602-609` ("len MUST be 64"), and
     `net_deck_operator_identity_sign_proposal` (`net_deck.h:780-789`), which
     writes a 64-byte signature into a caller buffer with no length;
   - the raw sign/verify FFI: `net_identity_sign` writes into `out_sig[64]`
     with no length parameter, and `net_verify_signature` requires
     `signature_len` to be exactly 64 (`include/net.go.h:728-749`, mirrored in
     `go/net.h:714-734`; `src/ffi/mesh.rs:3288`, `:3338`);
   - capability parts: `PART_SIGNATURE_SIZE = 64`, the emitter's
     `Signer = &dyn Fn(&[u8]) -> [u8; 64]` (`wire/src/cap_part/emit.rs:183`),
     and the `cross_lang_wire/capability_part_single.json` golden vector;
     since slice 11 also the sealed org repair's `SIGNATURE_LEN = 64`
     (`behavior/org_scoped_parts.rs:59`) and the `0x0C04` envelope's fixed
     156-byte certificate offset, which both envelope versions share;
   - Node, Python and Go org-vector tests that assert a fixed signature offset
     and a 65-byte postcard field;
   - `grant_signature: [u8; 64]` used as a routing-currentness key
     (`org_routing_registry.rs:229`, pinned by the CI witness
     `the_signed_grant_identity_is_part_of_scope_currentness`).
3. **Signature bytes feed identifiers:**
   - org-call credential digests (`credential_digest`, `org_call.rs:162`)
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
   - capability announcements: one verify per received part (after a
     per-peer admit gate, `capability_parts.rs:2296-2302`), plus one per legacy
     `0x0C00` announcement while that is still sent.

   Any refactor here gets a before/after benchmark.

## B.2 Design

**Rule: the signed domain tag names the algorithm.** Every signed format signs
a versioned domain tag. Every existing `-v1` tag is defined as Ed25519. A
future algorithm ships as a new tag version that also carries an explicit
`sig_alg` byte inside the signed bytes. Verifiers dispatch on the tag and reject
unknown versions.

**Recommendation: do not add an explicit algorithm byte to all 30 formats
now** (decision D6). It would change the bytes of every format, including:

- cross-language fixtures;
- persisted stores (NMDJ, NMSM, NMSF, NMEL, org authority files);
- CI-pinned digests and identifiers derived from signature bytes.

None of that would improve security today. The tag rule gets the same agility.
The work is in the gaps:

- **A shared signing layer.** One `SigAlg` registry, one place where
  `verify_strict` is called, one place to add ML-DSA later.
- **The four formats that sign no version or domain.** One of them, the
  legacy `0x0C00` announcement, is now closed by retiring it (B2).
- **Length-agnostic boundaries**, where that is cheap.

Capability parts (v0.48) are the first format built to this rule from the
start. They have a versioned domain (`net.cap.part.v1`) and a signed `format`
byte. Their post-quantum successor, format `0x02` on `0x0C05`, adds a signed
`sig_alg` and the domain `net.cap.part.v2`, and draws its codes from the
`SigAlg` registry below
([`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md),
CA-D2).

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
instead of two.

**Corrected 2026-12-16.** The first draft said `ed25519-dalek` "must be
confirmed against `wasm-wire-no-native-deps`". That guard checks only for
runtime crates (A.1), so it passes trivially. The real evidence is already
in: the leaf builds `ed25519-dalek` 3 for wasm32 in the `leaf-wasm` job and
for ESP32.

What D5 does change is a property v0.48 relied on. The wire crate has no
Ed25519 dependency today, and the capability-part codec was written to keep
it that way: callers sign and verify, and the emitter takes a
`Signer = &dyn Fn(&[u8]) -> [u8; 64]`. With the feature on, format-`0x02`
parts (CA1) could verify inside the wire crate. With it off, CA1 keeps the
callback shape and widens it to variable-length signatures.

## B.3 Phases

**B0 — shared signing layer (no wire change)**

- Add the module, `SigAlg`, `SignatureBytes`, `sign` / `verify`, and a test
  registry of every domain tag in use (`net.cap.part.v1` included). The test
  asserts each tag is unique and carries a version. The tags in use spell it
  several ways, which the test must accept rather than rename:
  - `-v1`, as in `net-org-cert-v1`;
  - `.v1`, as in `net.subnet.grant.v1`;
  - ` v1`, as in `net-mesh blind relay register v1` and the SDK enrollment
    domains;
  - `.v1\0`, as in `net.meshos.ice.v1\0`;
  - `@1`, the payments object tags.
- Add before/after benchmarks to the existing `org_signature` and
  `sensing_signature` benches.

**B1 — migrate every call site (no wire change)**

Order by blast radius:

1. subnet (no cross-language parsers);
2. enrollment / SDK;
3. MeshOS / MCP;
4. org family (cross-language fixtures);
5. sensing and org-call (hot paths);
6. capability parts (core emitter and verifier in `capability_parts.rs`; a
   hot path, one verify per part);
7. leaf mirrors (including `leaf/src/cap_parts.rs` and the leaf part
   emitter);
8. `IdentityEnvelope`.

**The proof of "no wire change"** is that every existing golden vector,
cross-language fixture, persisted-store test and CI count floor passes
**unmodified**:

- `cross_lang_wire` (now including the capability-part vector
  `capability_part_single.json`), `cross_lang_org`, the payments golden
  vectors
- Go / Node / Python vector rosters
- leaf floors
- org routing / gate / mesh floors

No fixture may be regenerated in B1. Benchmarks must show no regression on the
hot paths.

**B2 — close the four gaps**

**Updated 2026-12-16:** three of the gaps get a v2 here: the fold envelope,
the token and `IdentityEnvelope`. The fourth, the legacy `0x0C00`
announcement, gets no v2. It is retired by capability-parts slice 10 (the next
breaking release), and the parts that replace it already follow the tag rule.
Each of the three signs `domain ‖ version ‖ sig_alg ‖ body`. Rollout:

- Verifiers accept v1 and v2 for one release.
- Emitters switch to v2 in the next release.
- v1 acceptance is removed after the deprecation window (decision D7).

| Format | Notes / hazards to resolve in review |
|---|---|
| Capability announcement | **Rewritten 2026-12-16.** v0.48 (PR #1615, on by default) made the announcement two formats. (1) **Legacy `CapabilityAnnouncement` JSON on `0x0C00`**, still sent while a set fits one packet. This is the gap, and it is never versioned: no v2 field can survive old forwarders, which re-encode the parsed struct. Capability-parts slice 10 removes `0x0C00` in the next breaking release. That removal is a prerequisite of the post-quantum milestone, because `0x0C00` can never carry a PQ signature. (2) **Capability parts on `0x0C05`** (`SUBPROTOCOL_CAPABILITY_PART`, `wire/src/cap_part/mod.rs:72`). Each part is at most 1,144 B and independently Ed25519-signed over `"net.cap.part.v1" ‖ part[1..end−64]`, with a signed `format` byte (`0x01`) and no `sig_alg`. Forwarders bump only the unsigned `hop_count` byte, so the re-encode hazard is gone. Cleartext repair on `0x0C06` is unsigned; slice 11's sealed org repair (type `0x03`, #1619) is signed by the asker and is its own family (B.1, added 2026-12-17). Agility for parts is delivered by [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md): format-`0x02` parts on `0x0C05` with a signed `sig_alg`, domain `net.cap.part.v2` and a signature whose length follows `sig_alg`. Its codec is CA1, and core verification is CA2, which needs B0. A composite signature (about 3,373 B) does not fit a 1,144-byte part, which is that plan's CA-D1. The support tag is `net.capability.parts_v2@1`. That plan's CA phases replace this row; the subprotocol `0x0C05` and domain `net-capability-announcement-v2` that this row first named are superseded. |
| fold `SignedAnnouncement<P>` (postcard) | Postcard isn't self-describing, so an added field breaks old parsers. Version it at the envelope level (or via `kind` space). Since v0.48 the envelope also rides inside gang-quorum `Propose` frames (`0x1200`, postcard behind `QUORUM_WIRE_VERSION = 1`), as the proposer's authority. A v2 envelope therefore needs a quorum wire version bump, or a decoder that accepts both, in the same release. |
| `PermissionToken` / `TokenChain` (169 B fixed) | Largest change. `subnet/auth.rs:25-31` requires the layout to stay byte-identical, so read why first. The C ABI `net_parse_token` / `net_verify_token` and Go/TS/Python wrappers, the `enroll_exchange.json` fixture, and SDK stores (NMDJ/NMSM/NMCM) all carry it. |
| `IdentityEnvelope` (209 B) | Sign the version byte and add a domain. Bump to version 2. Old snapshots (`SNAPSHOT_VERSION = 2`) must still open. |

**B3 — length-agnostic boundaries**

- **C ABI:** signature lengths are validated per algorithm instead of being
  documented as "MUST be 64" (`net_deck.h`, raw sign/verify). Add an
  `alg`-aware sign call that reports the length, for `net_identity_sign` and
  `net_deck_operator_identity_sign_proposal`, which today write 64 bytes into
  a caller buffer with no length. ABI changes land with the headers,
  `go/net.h` and `abi_stability_*_test.go` in one commit.
- **Capability parts:** the variable signature length (the 64-byte `Signer`
  and `Part::signature()`) is CA1's work in the binary-encoding plan, not B3's.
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
part of B that changes wire formats. B0 also gates CA2 (format-`0x02`
capability parts) in the binary-encoding plan.

## Done means

- **Part A:**
  - v3 is negotiated between upgraded nodes on every handshake path
    (direct, routed, RTC, leaf, `NetAdapter`), and carries the NHS-02 flags
    and incumbency proof unchanged;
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
  - the three remaining gap formats (fold envelope, token, `IdentityEnvelope`)
    have v2 shipped and v1 deprecated, and `0x0C00` is retired (slice 10);
  - ABI boundaries no longer hard-code 64 bytes;
  - adding ML-DSA later requires a new tag version per format plus the identity
    redesign, and nothing else.

## Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| D1 | ML-KEM crate | Pure Rust, builds for wasm32 and ESP-IDF, FIPS 203 KAT-passing; ESP32 flash/heap cost measured. Choose between RustCrypto `ml-kem` and `libcrux-ml-kem` on current audit/verification status. `aws-lc-rs` is excluded from the wire crate. |
| D2 | Key combiner | The A.2 construction, signed off by a cryptography reviewer (external if possible) before A1 merges. |
| D3 | Support signals | Capability tag + v3 flag on Rendezvous / `MeshContact` / browser credential + sticky upgrade. No blind fallback. |
| D3b | Upgrade on announcement | Yes, guarded by busy-rotation. |
| D4 | Default policy per release | Table in A4. |
| D5 | Signing-layer location | `sig` module in `net-mesh-wire`, shared by core and leaf, behind a feature. The wire crate's v0.48 capability-part codec stays usable without the feature (callers keep signing through a callback). |
| D6 | Explicit `sig_alg` in all formats now vs. tag rule | Tag rule now; explicit byte only in new tag versions. |
| D7 | v1 deprecation window for the B2 formats | One minor release of dual acceptance. |
| D8 | Enrollment protocol | **Answered:** [`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md), shipping no later than A4's N+1. |
| D9 | **New 2026-12-16.** Must the v3 handshake fit the 1,232-byte no-IP-fragmentation ceiling that capability parts adopted (`MAX_PART_DATAGRAM`)? Every v3 msg1 is over it, at 1,300–1,367 B UDP payload. | Accept it, as data packets already do. Fitting would mean carrying `ek` across two messages, which NKpsk0's two-message pattern has no room for. Measure handshake success over a 1280-MTU path in A2. Revisit only if that fails or field reports show it. |
| D10 | **New 2026-12-16.** v3's handshake-version field and support state: on `NetSession`, beside NHS-02's probe bit, or on `PeerInfo` as first drafted. | `NetSession`: it describes the handshake that made that session, as NHS-02 decided for its flag. |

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
  computer at handshake time. The same class covers lifting a live NHS-02
  incumbency tag out of a v3 msg1 (section 0).
- **NHS-02's remainder** (an unproven claim on a node id with no session; a
  replayed msg1 admitted once its incumbent is silent or fails a probe). v3
  neither fixes nor worsens it. Binding node ids to identities is
  [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md) and identity-proof work.
- **The enrollment redeem protocol.** See
  [`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md).
- **Payments chain signatures** (EIP-3009, SVM, XRPL). These are set by the
  chains, not by Net.
