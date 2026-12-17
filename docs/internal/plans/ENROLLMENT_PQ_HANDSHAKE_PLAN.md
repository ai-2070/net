# Enrollment Redeem Session — Hybrid Post-Quantum Handshake Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Written at `master` `05c59f127`
(2026-12-04); re-read and updated at `b26285528` (v0.48.0) on 2026-12-16; code references
refreshed at `a49b58e3a` on 2026-12-17.

Part of the post-quantum plan set; see [`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md).
This plan resolves decision **D8** of
[`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md)
(the Part A plan below): the enrollment redeem protocol gets its own hybrid
X25519 + ML-KEM-768 handshake.

**Why it matters more than its size suggests.** The redeem session delivers
the mesh trust-domain PSK. Someone who records enrollment sessions today and
breaks X25519 later learns the PSK, and so becomes a "PSK holder" for every
mesh session that PSK protects. That is the exact class of attacker Part A
defends against. If enrollment stays classical, recorded enrollment traffic
undermines the PSK half of the mesh's protection. This plan should land no
later than Part A's default switch (A4, release N+1).

**Updated 2026-12-16 (v0.48, NHS-02).** A PSK holder is also an *active*
attacker, not only a future decryptor. Under `Noise_NKpsk0` the responder never
learns the initiator's static key, so the PSK is the only thing a handshake
checks. v0.48 closed half of that: a routed handshake must now prove it holds
the incumbent session (a MAC under a key derived from that session's
keys, `rotation_key`, `wire/src/crypto.rs:1189`) before it can replace a live one, and the
old session is probed on the new `0x0A03` control subprotocol
(`handshake_payload::SUBPROTOCOL_SESSION_PROBE`). The release notes list what is
still open: "a PSK holder can still claim a node id that has no session, and a
replayed msg1 is admitted once its incumbent is silent or fails a probe"
(`RELEASE_v0.48_COMIN_UNDER_FIRE.md`, "Not in this release"). So a PSK recovered
from a recorded enrollment buys passive decryption of recorded mesh traffic
(Part A v3 removes that) **and** the classical NHS-02 remainder, which no part
of the PQ plan set removes. The incumbency key is itself derived from
NKpsk0 session keys, so until Part A v3 ships the same attacker who breaks a
recorded mesh handshake can also forge that session's incumbency proof. This
strengthens the case for §2.7's PSK rotation once v1 is off.

---

## 1. Findings

All references verified at `05c59f127` and re-verified at `b26285528`
(2026-12-16). Since `05c59f127` the redeem protocol itself (`redeem.rs`,
`service.rs`, `invite.rs`, `bundle.rs`, `device.rs`) is unchanged; the only
enrollment changes are ENR-02 (`LedgerError::ClockBehind` in `store.rs`, no
layout change) and NAT-14 (the TCP mapping's renewal, `portmap.rs`; §1.3).
Paths are relative to `net/crates/net/sdk/src/enrollment/` unless shown
otherwise.

### 1.1 The protocol

**Constants:**

- `NOISE_PROTOCOL = "Noise_NK_25519_ChaChaPoly_BLAKE2s"` (`redeem.rs:41`)
- prologue `b"net-mesh enrollment session v1"` (`:49`)
- responder key context `"net-mesh enrollment responder x25519 v1"` (`:50`)
- transcript domain `b"net-mesh enrollment redeem v1"` (`:51`)

**Transport:** TCP. Each frame is a big-endian `u16` length followed by the body
(`write_frame` / `read_frame`, `redeem.rs:580`, `:593`).

**Exchange** (module doc, `redeem.rs:11-22`):

1. device → service: `-> e, es`, empty payload (48 B)
2. service → device: `<- e, ee`, empty payload (48 B)
3. device → service: sealed `NMRQ` request = signed invite ‖ `RedemptionIntent`
   ‖ the device's Ed25519 signature over
   `domain ‖ handshake_hash ‖ invite_digest ‖ subject ‖ intent_digest`
   (`transcript`, `:445`)
4. service → device: sealed `NMRS` response, then close

**No PSK.** A clean device doesn't hold the mesh PSK yet, which is why this is
NK, not the mesh's NKpsk0 (`redeem.rs:3-9`). The initiator is anonymous. The
responder is authenticated by the `EnrollmentKey` (X25519, 32 B) signed into the
invite (`invite.rs:530`).

**Responder static key:** `ResponderKey::derive` (`redeem.rs:86`) computes
`blake3::derive_key(RESPONDER_KEY_CONTEXT, issuer_seed)`. It is stable across
restarts and never stored.

**Session keys come from snow's own transport mode.**
`hs.into_transport_mode()` (`redeem.rs:414`; service side `service.rs:292`).
There is no raw split and no custom KDF; the SDK's snow dependency doesn't
enable `risky-raw-split` (`sdk/Cargo.toml:73`). **This is the main structural
difference from the mesh handshake.** Part A's key combiner works on the raw
Split outputs and Net's own `derive_key`, neither of which exists here (§2.2).

**Handshake hash use.** The handshake hash is used only as the signed session
challenge, not as key material.

**Size limits:**

| Limit | Value | Where |
|---|---|---|
| Handshake frame | `MAX_HANDSHAKE_FRAME = 128` | `redeem.rs:56` |
| Request | `MAX_REQUEST_BYTES = 4096` | `redeem.rs:43` |
| Bundle | `MAX_BUNDLE_BYTES = 32 KiB` | `redeem.rs:45` |

### 1.2 What a recorder learns after breaking X25519

The `NMRS` response carries a `MembershipBundle` (`bundle.rs:219-234`):

| Field | Sensitivity |
|---|---|
| `psk: Psk` (`:221`) | **Secret, standing.** "A standing PSK, once delivered, cannot be reclaimed by expiring or revoking the invitation" (`bundle.rs:12`). |
| `org_audience` (`:230`) | **Secret.** "It opens the org's private announcements" (`:227-229`). |
| `contact: MeshContact` (`:206-216`) | Not secret: mesh address, Noise static key, node id. |
| `subnet` credential set (`:224`), `org` membership cert, `channel` `TokenChain` (`:233`) | Signed credentials. Believed subject-bound, so disclosure would leak metadata, not authority. EQ0 confirms this per type. |

The `NMRQ` request also leaks the signed invite. Invites are **bearer material**
unless subject-bound (`invite.rs` `encode` doc). A recorder could replay an
unredeemed bearer invite. The ledger binds each invitation to its first claim,
which limits this to invites that were never redeemed.

### 1.3 Clients and servers

**Server:** `EnrollmentService::bind` (`service.rs:118`) derives the key
(`:131`).

- Accepted connections go through `spawn_session` (`:264`) to `session` (`:278`).
- Relay splices enter through `serve_stream` (`:173`) / `session_sink` (`:179`).
- The CLI binds it in `EnrollOwner::start` at
  `cli/src/commands/enrollment.rs:345` and feeds relay splices through
  `RelayLink` (`:385`, struct `:429`).

**Reachability (checked 2026-12-16).** The listener is TCP on the mesh's port
number. Unless port mapping is disabled, `EnrollOwner::start` asks the gateway
for a TCP mapping (`TcpMapping::establish`, `cli/src/commands/enrollment.rs:312`;
`portmap.rs`) alongside the mesh's UDP one, and `select_endpoint` (`:269`) puts
the mapped TCP address in invites only when both mappings were granted
(`--public-addr` takes precedence over both; with neither, a specified,
non-wildcard bind address is used). v0.48's
NAT-14 (`a1dd1ee56`) makes the keeper renew within half the lease the gateway
actually granted (`renewal_wait`, `portmap.rs:111`; witness
`a_short_granted_lease_is_renewed_before_it_lapses`) instead of only every
`TCP_MAPPING_RENEWAL` (30 min) against a requested 2 h lease. None of this
depends on the handshake version: v2 uses the same listener, port, mapping and
splice.

**Client:** `redeem` / `redeem_with_path` / `redeem_over` (`redeem.rs`).

- `connect` (`:322`) tries the invite's direct endpoint first, then the blind
  relay splice (`open_splice`, `nat-traversal` feature).
- `DeviceJoin::redeem` (`device.rs:143`, calling `redeem_with_path` at `:151`)
  is the only production caller. The CLI reaches it through `DeviceJoin`
  (`cli/src/commands/enrollment.rs:1984`, `:2002`;
  `cli/src/commands/joined.rs:90`; `lifecycle.rs:172`).

**Not part of this protocol** (they ride an existing mesh session, so Part A
covers them):

- standalone subnet/org redeem `NMSJ` (`standalone.rs:6-9`: "over its existing
  session … no transport is set up");
- subnet renewal `NMSR` (`renew.rs:178`, `serve_rpc`);
- the mesh-based `Mesh::join` / `serve_enrollment` path, which dials with
  `Mesh::connect_via` (`sdk/src/mesh_enroll.rs:1-23`). That is a routed
  NKpsk0 handshake, so v0.48's NHS-02 rules apply to it, but a joining device
  has a fresh node id and no incumbent session, so no incumbency proof or
  `0x0A03` probe is involved; `connect_via` to a silent operator now gives up
  after about 20 s instead of 15 s;
- RTC enrollment (`sdk/tests/enrollment_over_rtc.rs`).

### 1.4 Cross-language exposure: none

- The redeem protocol is Rust SDK + CLI only.
- The Node and Python `enrollment` bindings wrap the mesh-based
  `InviteToken` / `JoinRequest` path, not `MembershipInvite` / `DeviceJoin`
  (`bindings/node/src/enrollment.rs:105-233`, `InviteToken` and `JoinRequest`).
- No Go, C, TS, Python or browser code references `MembershipInvite`,
  `DeviceJoin`, `EnrollmentService` or `netmesh-join`.
- `tests/cross_lang_wire/enroll_exchange.json` pins the mesh-based
  `InviteToken` / `JoinRequest` objects, so this plan leaves it unchanged.
- Re-checked 2026-12-16: still true at `b26285528`. v0.48 brought sensing to
  every binding and grew the Python binding, but neither the Node nor the
  Python `enrollment.rs` changed, and the only non-Rust mentions of
  `netmesh-join_` are docs (`web/src/content/docs/reference/cli.md`, a
  v0.37 release note).

### 1.5 Invite format and persisted stores

**Invite (`NMM1`):**

- Fixed magic `b"NMM1"` (`invite.rs:51`).
- The parser rejects any other magic ("bad magic or version", `:696`) and any
  trailing bytes (`:733`).
- Body is Ed25519-signed under `b"net-mesh membership invite v1"`.
- `MAX_INVITE_BYTES = 1024` (`:43`).
- There is no flags field. Signalling v2 support therefore needs a new invite
  version.

**Persisted stores:**

- `NMDJ` device join store (`device.rs:37`) holds the signed invite bytes and
  re-parses them through `MembershipInvite::from_bytes` (`:330`). Its layout
  doesn't change; it only needs to accept the new invite version.
- `NMEL` issuer ledger (`store.rs:43`, snapshot `VERSION = 1`).
  **Corrected 2026-12-16:** the draft said this ledger also re-parses invite
  bytes. It doesn't, and didn't at `05c59f127` either. A ledger `Record`
  (`store.rs:357`) holds the `InvitationId`, the `invite_digest` (digest of the
  complete signed invite), a `scope_digest`, the intended subject, the policy
  and the state. It never stores, parses or encodes an invite ("It never signs,
  encodes an invite, or delivers credentials by itself", `store.rs:15-16`). So
  the ledger needs no change to accept `NMM2` invites, but it also **cannot
  tell an `NMM1` offer from an `NMM2` one**, which §2.4's safety rail needs
  (decision EQ-D7).

**Rollback hazard:** an older binary that opens an `NMDJ` store containing an
`NMM2` invite reports it as corrupt. (An older issuer reading the ledger is
unaffected unless EQ-D7 adds a field to the ledger record.)

The core `adapter::net::behavior::enrollment_storage` module stores opaque bytes
and is unaffected. Its `retries = 0` nextest override
(`.config/nextest.toml:34-37`) stays as it is.

### 1.6 DoS surface today

- Concurrency is capped by a semaphore: `max_sessions = 256`, 10 s session
  timeout (`service.rs:74-75`).
- At capacity the service closes new connections instead of queueing them
  (`spawn_session`).
- There is no per-source rate limit.
- The `EnrollmentKey` is inside every invite, so treat it as public. Anyone who
  can open a TCP connection can make the responder do X25519 work (`es`, then
  ephemeral generation and `ee`).
- An attacker holding any invite can also push it to signature verification and
  ledger I/O by sending a well-formed msg3. That is already more expensive than
  the handshake.

### 1.7 Tests and CI

- `sdk/tests/enrollment_redeem.rs` has 15 tests over loopback TCP (the
  draft's "14" was a miscount; the file is unchanged since `05c59f127`). They
  include:
  - `a_responder_without_the_pinned_key_fails_the_handshake_and_claims_nothing` (`:251`)
  - `a_proof_signed_for_another_session_is_refused_without_claiming` (`:551`)
  - `garbage_oversized_and_truncated_input_closes_the_session_only` (`:577`)
  - `session_capacity_and_deadline_are_enforced` (`:608`)
- A hand-rolled snow client (`handshake`, `:495-505`) builds NK directly from
  the exported `NOISE_PROTOCOL` and a test-local copy of the private `PROLOGUE`
  (`:478`). A v2 variant needs its own copy of the v2 prologue.
- `sdk/tests/enrollment_relay.rs` covers the splice path.
- SDK tests are auto-discovered by the "Rust SDK tests" job (`ci.yml:2680`, run
  step `:2790`, nextest invocation `:2803-2806`). **None of the redeem tests is
  pinned by name** (still true at `b26285528`).
- CLI crash test: `cargo test -p net-cli --features fixtures --test
  enrollment_crash` (`ci.yml:6722`, step `:6719`; three witnesses pinned by
  name by `grep`).

---

## 2. Design

### 2.1 Shape

v2 keeps NK's trust model: anonymous initiator, responder authenticated by the
invite-pinned `EnrollmentKey`. It adds an **ephemeral** ML-KEM-768 exchange:

- The device generates a fresh ML-KEM keypair per session.
- Its encapsulation key `ek` (1184 B) travels in the msg1 payload, encrypted
  under the `es` key.
- The service encapsulates to `ek`. The resulting ciphertext `ct` (1088 B) and
  32-byte shared secret `ss` feed into the session keys (§2.2).

This adds no static KEM key and changes nothing about the `EnrollmentKey` or
`ResponderKey::derive`. It uses the same ML-KEM crate as Part A (decision D1
there). The SDK is native-only, so the wasm32 constraint doesn't apply here, but
sharing one implementation keeps one audit surface.

### 2.2 Combining the two secrets

Part A combines secrets in Net's own KDF over the raw Split outputs. This
protocol uses snow's transport mode, so there are two options:

**E-1 (recommended): `Noise_NKpsk2_25519_ChaChaPoly_BLAKE2s` with `ss` as the
PSK.**

```text
msg1  -> e, es            payload = ek                      (Noise-encrypted)
msg2  <- e, ee, psk       frame   = ct ‖ noise_msg2          (ct in the clear)
```

**How it works:**

- **Service:** reads msg1 to get `ek`, validates it, encapsulates to get
  `(ct, ss)`, calls `hs.set_psk(2, &ss)`, then writes msg2 and prefixes the
  frame with `ct`.
- **Device:** splits `ct` off the frame, decapsulates to get `ss`, calls
  `hs.set_psk(2, &ss)`, then reads msg2.

**Why this is the recommendation:**

- **The combination happens in Noise's own key schedule.** The psk token runs
  `MixKeyAndHash`, so the chaining key — and with it the transport keys and the
  handshake hash — depends on `es`, `ee` and `ss` together. The keys stay
  secret if either X25519 or ML-KEM holds. This is Noise's standard,
  well-analysed PSK mixing, not a Net-specific combiner.
- **`ct` doesn't need to be inside an AEAD.** A modified `ct` yields a
  different `ss`, so msg2's AEAD tag fails and the handshake aborts. That is
  implicit authentication.
- **The handshake hash already covers the KEM.** It depends on `ss`, and on
  `ek` via the msg1 payload. The device's signed transcript therefore binds the
  hybrid session with no format change.
- **Snow transport mode stays.** No `risky-raw-split` and no custom transport.

**Feasibility, checked in the snow 0.10.0 source:**

- psk modifiers are parsed generically (`params/patterns.rs:180-181`);
- `psk2` is appended to the end of msg2 (`apply_psk_modifier`, `:533-543`);
- `HandshakeState::set_psk(location, key)` is public and can be called at any
  point before the token is processed (`handshakestate.rs:457`);
- an unset psk fails with `MissingPsk` (`:262-267`, `:396-401`).

EQ0 confirms all of this with a spike test before anything else is built.

**E-2 (fallback): Part A's shape.**

- `ek` in the msg1 payload and `ct` in the msg2 payload.
- Enable `risky-raw-split` on the SDK's snow dependency.
- Derive the keys from `split_dir ‖ ss` with Part A's combiner.
- Install them with `TransportState::rekey_manually` (snow 0.10.0
  `transportstate.rs:117`).

This works, but adds a custom combiner to a second code path, and the signed
handshake hash would not depend on `ss`.

**Either way, the cryptography reviewer for Part A's D2 signs off this
construction too.** E-1 is not automatically right because it's "standard
Noise": the reviewer must confirm that using an ML-KEM output as a Noise PSK
gives the hybrid property intended here.

### 2.3 Constants and sizes

| | v1 (today) | v2 |
|---|---|---|
| Protocol | `Noise_NK_25519_ChaChaPoly_BLAKE2s` | `Noise_NKpsk2_25519_ChaChaPoly_BLAKE2s` (E-1) |
| Prologue | `net-mesh enrollment session v1` | `net-mesh enrollment session v2` |
| Transcript domain | `net-mesh enrollment redeem v1` | `net-mesh enrollment redeem v2` |
| msg1 (Noise bytes) | 48 B | 32 + 1184 + 16 = **1232 B** |
| msg2 frame | 48 B | 1088 + 32 + 16 = **1136 B** |
| `MAX_HANDSHAKE_FRAME` | 128 | **2048** |

- The new transcript domain means a v1 proof can never verify as a v2 proof,
  even though the handshake hashes already differ.
- `RESPONDER_KEY_CONTEXT` is unchanged: the X25519 responder key stays the
  same.
- TCP framing (`u16` length) absorbs the larger messages with no other change.
  So does the blind-relay splice: it is a plain TCP pipe cut at
  `splice_max_bytes` (1 MiB per direction, `src/adapter/net/traversal/blind_relay.rs:496`),
  far above v2's extra ~2.3 KB.
- The request and response limits are unchanged.
- **Cost (estimate, to be measured in EQ1):** one ML-KEM keygen and one
  decapsulation on the device, one encapsulation on the service. That is
  tens of µs each, against a TCP round trip and the ledger I/O that already run
  in `spawn_blocking`.

### 2.4 Version dispatch, signalling and mixed versions

**Service dispatch by msg1 length.** A v1 msg1 is exactly 48 B and a v2 msg1 is
exactly 1232 B. The service reads msg1 with the new 2048-byte cap, then:

- 48 B → v1, if v1 is enabled;
- 1232 B → v2;
- anything else → close without a response, as today.

The responder state must be built **after** reading msg1, because the protocol
name differs. Today it is built before (`service.rs:280`), so the order changes.

**Device choice: from the invite, never by fallback.**

- **New `NMM2` invite version.** It adds one signed byte, `features`. Bit 0
  means "the enrollment responder speaks v2; redeem with v2 only".
- An `NMM2` + bit 0 invite makes the device use v2 and **never** retry with v1.
- An `NMM1` invite means v1.
- Because the byte is inside the issuer's Ed25519 signature, it can't be
  stripped to force a downgrade.
- No blind fallback, for the same reason as Part A: an active attacker could
  force it.

**Mixed-version matrix:**

| Device | Issuer | Invite | Result |
|---|---|---|---|
| old | new | `NMM1` | v1, works |
| old | new | `NMM2` | device can't parse the invite: clear "bad magic or version" error, upgrade required |
| new | old | `NMM1` (old issuers can't mint `NMM2`) | v1, works |
| new | new | `NMM2` + bit 0 | v2 |
| any | new, v1 disabled | `NMM1` | refused at msg1, nothing claimed |

**Issuer side:**

- `InviteSpec` gains `hybrid_handshake: bool`, defaulting to true once the
  service supports v2.
- The CLI's invite-minting command exposes a flag to mint `NMM1` for devices
  that can't upgrade. `net-mesh invite create` (`run_invite`,
  `cli/src/commands/enrollment.rs:1586`) asks the running node over a control
  call, and the node builds the `InviteSpec` (`:1006`), so the flag has to
  travel in that control request.
- `ServiceConfig` gains `accept_classical: bool`, default true.
- Neither `InviteSpec` nor `ServiceConfig` is `#[non_exhaustive]` and both have
  public fields (the CLI builds `InviteSpec` as a struct literal), so each new
  field is a `net-mesh-sdk` API break. Add them in a breaking release, or add a
  constructor or builder and `#[non_exhaustive]` in the same change.
- **Safety rail:** the service refuses `accept_classical = false` while
  unredeemed `NMM1` invitations exist, unless the operator overrides
  explicitly. Turning v1 off must not silently strand invites already handed
  out. **Updated 2026-12-16:** the draft assumed the ledger knows each
  outstanding invitation's version. It knows every outstanding *offer*
  (`EnrollmentLedger::statuses`, `store.rs:778`), but a `Record` keeps only the
  invite's digest, not its bytes or version (§1.5). The service holds the
  ledger (`bind` takes a `SharedLedger`), so the rail is easy to place, but it
  needs the version from somewhere. That is decision EQ-D7.

### 2.5 DoS

v2 adds one ML-KEM encapsulation, plus the FIPS 203 encapsulation-key check, to
the work any TCP client can trigger with a public `EnrollmentKey`.

- **Estimate:** at most about 2× today's per-connection handshake CPU (keygen +
  2 DH).
- **Attacker bandwidth:** about 1.2 KB uploaded per connection.

Unlike Part A, no PSK gates this work: NK has no PSK by design, because the
device doesn't have one yet. But the service's existing bounds still apply:

- a TCP handshake (no address spoofing);
- 256 concurrent sessions;
- 10 s deadline;
- close at capacity.

The heavier work (invite signature verification and ledger I/O) is already
reachable by anyone holding an invite.

**Recommendation:** no new mechanism is required for v2. An optional per-source
token bucket in front of `spawn_session` is listed as EQ3's stretch item. It
would help v1 equally.

### 2.6 Input validation and secret hygiene

- The service rejects a msg1 payload that isn't exactly 1184 B and runs the FIPS
  203 encapsulation-key check before encapsulating.
- The device rejects a msg2 frame shorter than 1088 + 48 B.
- The ML-KEM decapsulation key and `ss` are zeroized after `set_psk`. snow
  copies the psk into its state.
- No error variant carries key bytes. This follows the existing `RedeemError`
  rule (`redeem.rs`).

### 2.7 Recorded v1 sessions

v2 can't protect sessions already recorded. An issuer who cares about
already-recorded enrollments should **rotate the trust-domain PSK once v2 is the
only accepted version.** The bundle code already handles transport-secret
rotation: a committed bundle with a stale PSK is refused, not re-delivered
(`bundle.rs:953-956`).

Rotation limits a recorded PSK to mesh traffic sent before the rotation. Part A
v3 protects mesh traffic after the rotation independently of the PSK. Rotation
also ends the active capability a recovered PSK gives (the NHS-02 remainder: a
PSK holder can still complete a handshake as any node id with no live session;
see the v0.48 note at the top). Part A v3 does not remove that, because its
initiator stays anonymous as under NKpsk0, so after a recorded-enrollment
exposure, rotating the PSK is the only remedy. The same
reasoning applies to `org_audience`. Its rotation is an org-plan question, noted
under "Not in this plan".

---

## 3. Phases

**EQ0 — prework (no behaviour change)**

1. **Spike test** in `sdk/tests/` (throwaway, not merged) confirming snow
   0.10.0 runs `NKpsk2` with `set_psk(2, …)` called between msg1 and msg2 on
   both sides. It must check that a wrong psk fails at msg2 and an unset psk
   fails with `MissingPsk`. If the spike fails, switch to E-2 (decision EQ-D1).
2. **Confirm the ML-KEM crate** from Part A's D1 builds in `net-mesh-sdk`
   under its CI feature set (`ci.yml:2804`).
3. **Bundle audit.** For each credential type in the bundle (subnet credential
   set, org membership cert, `TokenChain`), confirm it is subject-bound, so
   disclosure leaks metadata, not authority. Record the result in this plan.
4. **Baseline timing** of today's redeem session over loopback, extending
   `enrollment_redeem.rs`'s harness. This turns the cost estimate in §2.3 into a
   measurement.

**EQ1 — protocol v2 (`redeem.rs`, `service.rs`)**

- v2 constants (§2.3) and a `HandshakeVersion { V1, V2 }` type, private to the
  enrollment module.
- Client: `redeem_session` branches on the invite's version; the ML-KEM
  keypair is created per session.
- Service: read msg1, dispatch on length (§2.4), and build the responder after
  the read.
- `MAX_HANDSHAKE_FRAME` 128 → 2048. Validation and zeroization (§2.6).
- Tests in `sdk/tests/enrollment_redeem.rs`, using a v2 variant of the
  hand-rolled client at `:495`:
  - v2 issue + retry-recovers-same-bytes;
  - `NMM1` invite still redeems against an upgraded service;
  - tampered `ct` fails the handshake and claims nothing;
  - wrong-length or invalid `ek` closes the session with nothing claimed;
  - a v1-domain proof is refused on a v2 session;
  - a 48-byte msg1 still dispatches to v1;
  - oversized and garbage frames close the session (extend `:577`);
  - capacity and deadline under v2 (extend `:608`);
  - a responder without the pinned key fails a v2 handshake (extend `:251`).
- `sdk/tests/enrollment_relay.rs`: one v2 redeem through the splice.

**EQ2 — invite `NMM2` and stores**

- `invite.rs`: `NMM2` magic, signed `features: u8`, and
  `InviteSpec::hybrid_handshake`. `NMM1` stays parseable indefinitely.
  `MAX_INVITE_BYTES` is unchanged (+1 B).
- The `NMDJ` store accepts `NMM2` (no layout change). Add a test that a
  store written with an `NMM2` invite round-trips. The `NMEL` ledger holds no
  invite bytes (§1.5); it changes only if EQ-D7 picks option (a).
- Document the rollback hazard (§1.5) in the release notes.
- CLI: the invite-minting flag for `NMM1`; the device path needs no flag
  because it follows the invite.
- Tests:
  - `NMM2` + bit 0 never sends a v1 msg1: a v1-only test responder sees no v1
    attempt, and the device fails with `RedeemError::Handshake`, claiming
    nothing;
  - `features` tampering breaks the invite signature;
  - an `NMM2` token round-trips through `encode` / `decode`.

**EQ3 — service policy and visibility**

- `ServiceConfig::accept_classical` and the safety rail (§2.4), sourced as EQ-D7 decides.
- Per-version session counters on the service, plus the version reported in
  `RedeemPath`-style client output so the CLI can show it.
- Test: a service with `accept_classical = false` refuses a v1 msg1 and claims
  nothing.
- **Pin by name in the "Rust SDK tests" job**, using the existing
  JUnit-artifact pattern: the SDK sweep preserves its result set as
  `$RUNNER_TEMP/sdk-suite-junit.xml` (`ci.yml:2790-2817`), and each witness
  step runs `.github/scripts/check-witness-results.py --junit … --suite …
  --min …` with the names (e.g. "Witness floor — org_streaming",
  `ci.yml:2829-2850`). Add an `enrollment_redeem` step with a floor. There
  are no redeem pins today:
  - the tampered-`ct` test;
  - the `accept_classical = false` test;
  - the "`NMM2` never sends v1" test.
- Stretch: optional per-source rate limit (§2.5).

**EQ4 — rollout and docs**

| Release | Service | Invites minted by default |
|---|---|---|
| Same release as Part A's N (or earlier) | accepts v1 + v2 | `NMM1` |
| Same release as Part A's N+1 | accepts v1 + v2 | `NMM2` + bit 0 |
| Operator's choice | `accept_classical = false`, then PSK rotation (§2.7) | `NMM2` |

**Docs:** enrollment docs (the CLI's `cli/README.md` and the web CLI reference
`web/src/content/docs/reference/cli.md`, which describes `netmesh-join_`
links; `net/crates/net/docs/cli/` holds only `TRANSFER.md` and `TYPEGEN.md`, so
the draft's pointer there was wrong), release notes mirrored with
`bun run sync:releases`, and the operator guidance on PSK rotation.

---

## 4. Done means

- An upgraded device redeeming an `NMM2` invite always runs the hybrid handshake
  and cannot be pushed to v1.
- `NMM1` invites keep working until the operator disables v1. The service
  refuses to strand outstanding `NMM1` invites without an explicit override.
- The `ct`-tamper, `ek`-validation, v1-refusal and no-downgrade tests exist, and
  three of them are pinned by name in CI.
- Redeem-session timing is recorded for v1 and v2.
- Operator docs say when and how to rotate the PSK after disabling v1.
- No change to the Node, Python, Go or C surfaces, or to `enroll_exchange.json`.

## 5. Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| EQ-D1 | Combiner: E-1 (`NKpsk2`, ML-KEM secret as Noise PSK) or E-2 (Part A combiner + `rekey_manually`) | E-1, subject to the EQ0 spike and the Part A D2 reviewer's sign-off |
| EQ-D2 | Signalling | `NMM2` invite with a signed `features` byte; device follows the invite, never falls back |
| EQ-D3 | Default invite version once the service supports v2 | `NMM2` from Part A's N+1; `NMM1` minting stays available behind a CLI flag |
| EQ-D4 | Disabling v1 | Operator opt-in, blocked while unredeemed `NMM1` invites exist unless overridden |
| EQ-D5 | PSK rotation after disabling v1 | Recommend it in operator docs; don't automate it |
| EQ-D6 | Per-source rate limit on the enrollment listener | Optional stretch in EQ3; not required by v2 |
| EQ-D7 | **New 2026-12-16.** Where EQ-D4's safety rail learns an offer's invite version, given the `NMEL` ledger records only the invite digest (§1.5, §2.4) | Options: (a) add a version or `features` field to the ledger `Record` (snapshot `VERSION` 1 → 2, a second rollback hazard, on the issuer side); (b) treat every unredeemed offer created before the node started minting `NMM2` as `NMM1`, keyed on the policy's `created_at` (`policy.rs:31`), with no layout change, though it misses `NMM1` invites minted later with the CLI flag; (c) a separate service-side record. Leaning (a) for exactness, but it is the owner's call because of the rollback cost |

## 6. Not in this plan

- **Post-quantum signatures on the `NMRQ` proof, the invite and the receipt.**
  These are Ed25519 and move with
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) and the Part B
  tag rule. The `-v2` transcript domain introduced here still means Ed25519.
- **Post-quantum authentication of the responder** (a static ML-KEM enrollment
  key in the invite). It defends only against an attacker who has a quantum
  computer during the redemption itself.
- **The `EnrollmentKey` and responder-key derivation.** Unchanged. Rotation is
  existing future work (`redeem.rs` `ResponderKey` doc).
- **Enrollment paths that ride a mesh session:** `NMSJ`, `NMSR`, `Mesh::join`,
  RTC enrollment. These are covered by the Part A plan.
- **Rotating `org_audience` after disabling v1.** That belongs to the org
  plans.
- **Identity changes:** [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md).
