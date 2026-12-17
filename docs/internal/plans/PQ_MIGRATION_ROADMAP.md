# Post-Quantum Migration — Roadmap

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Written at `master` `05c59f127` (2026-12-04); re-read and updated at
`b26285528` (v0.48.0) on 2026-12-16. The update is summarized in §9, and
the 2026-12-17 follow-up after #1619 and #1622 in §10.

This is the index for seven plans. It sequences them and lists shared
allocations and decisions. Each plan opens on its own sign-off. Where this
roadmap and a plan disagree, the plan wins and the roadmap is out of date.

---

## 1. Why now

Net uses only classical public-key cryptography today:

- X25519 in the Noise handshakes (mesh and enrollment);
- Ed25519 for every identity and every signed format (30 families: the first
  draft's 28, v0.48's capability parts, and the sealed org repair of
  capability-parts slice 11, #1619);
- no post-quantum code anywhere.

Two developments made this a near-term problem:

- **2026-12-01 to 12-03.** Published research showed AI models speeding up
  attacks on lattice math. The NSA, CISA and ONCD then issued a joint
  statement saying new discoveries affect "some cryptography currently in use"
  but are not an immediate, widespread threat.
- **Cloudflare moved its fully-post-quantum target from 2029 to the end of
  2027.** That target includes **authentication**, not just encryption, and
  Cloudflare will require it of critical vendors. This is an external
  reference point, not a commitment for Net. It does mean customers will start
  asking.

| Threat | Needs the break… | Delivered by |
|---|---|---|
| Record traffic now, decrypt later | any time in the future | Mesh handshake v3 + enrollment v2 |
| Forge signatures and credentials | at the time of the attack | Hybrid signatures + identity redesign |

The symmetric primitives (ChaCha20-Poly1305, BLAKE2s, BLAKE3) need no change.

## 2. The plans

| Plan | Delivers | Phases | Worth doing before PQ? |
|---|---|---|---|
| [`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md) | **Part A:** X25519 + ML-KEM-768 mesh handshake (`net-handshake-v3`). **Part B:** shared signing layer, versioned domain tags, length-agnostic ABI | A0–A4, B0–B4 | B0/B1 yes: one place for all signature code |
| [`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md) | Hybrid KEM for the enrollment redeem session, which **delivers the mesh PSK** | EQ0–EQ4 | — (it *is* PQ) |
| [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md) | Verified-credential memo, then by-reference proofs per session | CC0–CC3 | **Yes.** CC1 cuts per-call verifies from 4–5 to 1 with no wire change |
| [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md) | Reworked 2026-12-16 to build on v0.48's capability parts: part format `0x02` with a signed `sig_alg`, and how a composite signature fits a part (CA-D1) | CA0–CA5 | Partly: CA1–CA3 close the announcement agility row without PQ. The urgent CA0 of the first draft was done on master (§3) |
| [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md) | One signature per origin wake over a Merkle tree of attestations | SB0–SB6 | **No.** It was measured and rejected under Ed25519. Required only for hybrid |
| [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md) | 32-byte fingerprint ids for composite keys; key distribution and cache; succession | I0–I5 | — |
| [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) | Composite Ed25519 + ML-DSA-65 across signed formats; end of dual-accept | HS0–HS6 | — |

## 3. Issues found while planning that matter independently of PQ

1. **The privately tracked A0.1 item.** Handled through the private security
   process and not described here. It gates handshake phase A2.
2. **Large capability announcements were silently dropped. Resolved on
   master; no longer a PQ-plan item.** When this roadmap was written, an
   announcement over one packet was refused at send and logged only at trace
   level. Since then:
   - DISC-01 (bug audit 2026-11-14) refuses such an announcement at announce
     time, and v0.48 makes the refusal typed (`AnnounceRefusal`; Go/C -138).
   - v0.48 announces capabilities as signed entry parts, on by default
     (`0x0C05` parts, `0x0C06` repair; PR #1615,
     [`CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`](CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md)),
     so a set larger than one packet is delivered.
   - What this changes for PQ: each part carries its own Ed25519 signature
     and is at most 1,144 bytes, so a composite signature (~3,373 B) does not
     fit one. The reworked announcement plan carries that as owner decision
     CA-D1. And the legacy `0x0C00` form, which can never carry a PQ
     signature, must be removed (the parts design's slice 10) before HS6.
3. **The mesh PSK travels over a classical-only channel.** It is delivered by
   the enrollment redeem session. The PSK therefore isn't a reliable defence
   against an outsider with a future quantum computer until the enrollment plan
   ships.
4. **Documentation drift**, minor:
   - `net/crates/net/docs/SUBPROTOCOLS.md` (there is no root
     `docs/SUBPROTOCOLS.md`) now lists `0x0C00` and `0x0C04`–`0x0C06`
     (`0x0C04` since capability-parts slice 11, #1619), but still not
     `0x0C01`–`0x0C03`. It also omits `0x0B01`–`0x0B03` (stream
     NACK / reset / ACK, `wire/src/stream_window.rs:32-44`), which the leaf
     dispatches (`leaf/src/dispatch.rs:73-77`) and which are not in
     `CONTROL_SUBPROTOCOL_STREAM_IDS` either. Whether that last absence matters
     depends on the stream those frames ride; not checked here.
   - `identity/proof.rs` / IDENTITY.md say the Noise key and the identity have
     "no derivation", but the Noise key is derived one-way from the identity
     seed.
   - A leaf module doc names a test file that doesn't exist.

## 4. Sequence

```text
WAVE 0 — now; no PQ dependency; independent value
  CA0 (measure composite parts) CC0 → CC1 → CC2   B0   A0 (incl. A0.1, handshake bench)
  SB0 (measure only)            CA1 (part format 0x02 codec)   decisions: crates + crypto review (§6), CA-D1

WAVE 1 — PQ key exchange                                         ► Milestone K
  A1 → A2 → A3 → A4 (release N: accept v3; N+1: prefer v3)
  EQ0 → EQ1 → EQ2 → EQ3 → EQ4 (NMM2 invites default at N+1)

WAVE 2 — foundations for PQ signatures (can overlap Wave 1)
  B1 → B2 → B3          CA2 → CA3 → CA4 (accept 0x02 → emit 0x02/Ed25519 → composite after HS2)
  SB1 → SB2 → SB5       HS0 → HS1 (composite primitive)
  I0 → I1 (resolver behind the sig layer)

WAVE 3 — PQ authentication
  I2 (all nodes can verify composite; CA2/CA3 ship in the same release) → HS2 gate → HS3 (formats with headroom)
  CC3 + CA4 deployed + SB5 + B2 token v2 + HD10 → HS4 (size-blocked formats)
  parts slice 10 (0x0C00 removed; a breaking release, owned by the parts design)
  HS5 (ABI, bindings, payments, fixtures)   I3 (composite identities, opt-in)
  I4 (composite org roots)   B4 (convention)

WAVE 4 — cutover                                                 ► Milestone S
  HS6 (authority min_sig_alg floors end dual-accept; needs parts slice 10)   I5 (CompositeRequired)
```

**Critical path to Milestone S:**

```text
B0 → B1 → HS1 → I2 → HS3 → {CC3, CA4, SB5} → HS4 → I3/I4 → {parts slice 10} → HS6 + I5
```

The longest items on it are I2 (key distribution), HS4 (it waits on three size
plans), and the dual-accept window before HS6. Parts slice 10 is on the path
because `0x0C00` accepts only Ed25519; it is a breaking release the parts
design schedules, so R3's dates must allow for it. That window must outlast the
longest-lived v1 credential; the 30-day subnet grant cap is the floor.

**Milestones and what can honestly be claimed:**

- **K — after A4 (N+1) and EQ4:**
  - Claim: "Net session traffic and enrollment are protected against
    record-now-decrypt-later attacks with hybrid X25519 + ML-KEM-768."
  - Not claimable: post-quantum authentication.
- **S — after HS6 and I5:**
  - Claim: "Net is post-quantum for both key exchange and authentication."
  - Until HS6, an attacker who can forge Ed25519 can still present v1
    credentials. Post-quantum authentication starts when v1 acceptance ends,
    not when v2 ships.

## 5. Shared allocations (keep these in sync across plans)

| Kind | Value | Owner plan |
|---|---|---|
| Handshake prologue tag | `net-handshake-v3`; KDF labels `net-packet-*-v3`, `net-route-hop-*-v3`; combiner domain `net-hybrid-ikm-v3` (or `NKpsk0+psk2`, per D2) | Handshake A |
| Capability tag | `net.handshake.hybrid_mlkem768@1` | Handshake A |
| Enrollment | v2 prologue; `NMM2` invite with a signed `features` byte | Enrollment |
| `SigAlg` codes | `0x01` Ed25519; `0x02` ML-DSA-65 (reserved, not accepted); `0x03` Ed25519 + ML-DSA-65 composite | Agility B / Signatures |
| Seed derivation | ML-DSA ξ = `blake3::derive_key("net-ml-dsa-65-seed-v1", seed)`; Noise key unchanged (`net-noise-static-key-v1`) | Identity / Signatures |
| Domain tags | `-v1` means Ed25519. New algorithm = new `-v2` tag with signed `sig_alg` (e.g. `net-org-cert-v2`; for capability parts `net.cap.part.v1` → `net.cap.part.v2`); `net-org-succession-v1` | Agility B, all |
| Part format | Capability part format `0x02` on `0x0C05` (signed `sig_alg`; signature length by `sig_alg`). **No new subprotocol**: `0x0C05` / `0x0C06` are v0.48's capability parts / repair | Announcement |
| Subprotocol | `0x0C07`: sensing batch frame (provisional stream `0x0001_0C07`). Re-allocated 2026-12-16 from `0x0C06`, which parts took | Sensing batching |
| Subprotocol | key-fetch: **to allocate**. `0x0A02` (subnet admission) and `0x0A03` (NHS-02 session probe, v0.48) are taken; `0x0A04` is the next free id in the family (proposed, not decided) | Identity |
| Capability tags | `net.capability.parts_v2@1` (was `net.capability.announcement_v2@1`), `net.sensing.batched_attestation@1`, `net.org.call_proof_ref@1` | respective plans |
| RPC header | `net-org-admission-ref` (by-reference proof) | Credential cache |

Every new subprotocol also goes into `net/crates/net/docs/SUBPROTOCOLS.md`
and, where applicable, `CONTROL_SUBPROTOCOL_STREAM_IDS` (`mesh.rs:2174`) and
the leaf dispatch table (`leaf/src/dispatch.rs`: `Subprotocol::from_wire`, and
the list of ids that must not have a leaf arm). On `b26285528` the two agree
on the `0x0C0x` family: `CONTROL_SUBPROTOCOL_STREAM_IDS` holds `0x0C00`–`0x0C06`
(and `0x0A03`), and the leaf dispatches `0x0C00`, `0x0C05` and `0x0C06` and
lists `0x0C01`–`0x0C04` as no-arm. `0x0C07` and `0x0A04` appear in neither, nor
anywhere else in the tree. (They disagree elsewhere: see §3 item 4.)

## 6. Decisions

**Decide first — these gate several plans at once:**

| # | Decision | Gates | Recommendation |
|---|---|---|---|
| R1 | ML-KEM **and** ML-DSA crates (handshake D1 + signatures HD1) | A1, EQ1, HS1, I0 | One vendor for both. Pure Rust, wasm32-clean (the wire crate runs in the browser leaf; `aws-lc-rs` is excluded), and since v0.48 buildable for ESP32 (ESP-IDF), where its flash and heap cost must be measured; constant-time, FIPS 203/204 KATs. RustCrypto vs libcrux, judged on current audit/verification status. |
| R2 | One cryptography review engagement | A1, EQ1, HS1, I3 | External if possible. Covers: the handshake combiner vs `NKpsk0+psk2` (D2); the enrollment `NKpsk2` (EQ-D1); the composite signature construction and deterministic ML-DSA (HD2/HD5); fingerprint grinding for composite ids (ID1); seed derivation (HD4/ID3); the credential-cache invariants (CC D8). |
| R3 | Target dates for Milestones K and S | rollout defaults in A4, EQ4, CA4, HS6, I5 | Owner to set. K is reachable in the next few releases. S is bounded by the dual-accept window, I2/HS4, and the breaking release that carries parts slice 10. |
| R4 | How a composite signature fits a capability part (CA-D1) | CA1, HS4 | Per-part composite signatures with the part size set by `sig_alg` (keeps the parts design's rules 1–3), unless CA0 measures that as unacceptable. The alternative, a signed root per revision, needs the owner to amend rules 2 and 3, and could share the sensing plan's tree construction (SB-D9). *New input 2026-12-17 (#1622):* origins now re-sign every held part at each 150 s keep-alive. That is one composite signature per held part per keep-alive under per-part signatures (~0.22–0.58 s for an 8 MiB set), against one per held revision under a signed root; see the announcement plan's "New input to CA-D1". |
| R5 | Size-blocked carriers no other plan covers (HD10) | HS4 | Raised 2026-12-16: the `0x0C02` sensing interest credentials (~10.6 KB composite against a 4 KiB cap), subnet admission `Present` with a `OneHop` set, and the enrollment invite / receipt / request caps. See the signatures plan's HD10 for the proposed handling. *Added 2026-12-17 (#1619):* the `0x0C04` scoped-announcement envelope, both versions. Slice 11 kept its 156 B certificate and 64 B outer signature, so a composite envelope has ~7,000 B of fixed overhead against a 6,144 B cap, and no composite part fits in it. CA-D9's 5,630 B bound holds only for an Ed25519 envelope. Options are listed under HD10, none chosen. |
| R6 | Datagram size above the IPv6 minimum MTU (handshake D9, CA-D1, SB-D10) | A2, CA1, SB2 | v0.48's capability parts chose 1,232-byte datagrams to avoid IP fragmentation. Every v3 msg1, a composite part under CA-D1 (a), and a hybrid sensing root all exceed it. Decide once, for all three: accept IP fragmentation for these, measured over a 1,280-MTU path and on Linux batched ingress (`IP_PMTUDISC_DO`, `linux.rs:537-538`). |

**Per-plan decisions** are in each plan's own table: handshake D1–D10,
enrollment EQ-D1–EQ-D7, credential cache D1–D10, announcements CA-D1–CA-D9
(CA-D9 decided 2026-12-16 by slice 11's S11-6; the first draft's D1–D8
are withdrawn), sensing D1–D10, identity ID1–ID8,
signatures HD1–HD10. Three plans use `D1…` numbering,
so cite them as e.g. "CA-D2" or "SB-D7".

## 7. Numbers that changed during planning

Earlier estimates, superseded by findings in the plans:

- **Handshake growth:**
  - msg1 grows by about 1.2 KB, not 2.3 KB (ephemeral KEM only);
  - the largest v3 message is 1,415 B with IPv6 headers (1,367 B of UDP
    payload). It was 1,374 B before v0.48's NHS-02 incumbency proof added
    41 B to a routed msg1. Every v3 msg1 is over the 1,232-byte datagram that
    capability parts adopted (R6).
- **Org-call verifies:** 4 per call same-org, 5 cross-org on a native provider,
  not 3–4 (re-counted at `b26285528`). A leaf provider does 3 / 4, because it
  has no per-call self-verify.
- **Org-call caps:**
  - the proof itself is capped at 1,024 B;
  - the RPC header value is capped separately at 4,096 B;
  - the revocation relay header is capped at 4 KiB / 16 items, which fits only
    about one composite bundle.
- **Sensing:**
  - about 5 KB/s per stream on the wire today (the 1.3 KB/s figure was
    signature bytes only);
  - 50 ms is the cadence floor, not the typical rate;
  - batching *increases* bandwidth under Ed25519.
- **Token chains:** up to 8 links, about 28 KB with composite signatures.
- **Capability parts:** a composite signature (~3,373 B) is about three times
  a whole part (1,144 B), so announcements are size-blocked at the part level
  (CA-D1, R4).
- **Capability-part signing rate (2026-12-17, #1622):** not only per change.
  Every held part is re-signed at each 150 s keep-alive, so the composite
  signing rate under CA-D1 (a) scales with the set size (R4).
- **ML-DSA public keys:** about 2 KB on the wire but about 30 KB expanded in
  memory, so the cache keeps raw records (estimate).
- **ML-DSA signing is randomized by default.** The code uses signature bytes as
  identifiers in places, hence the deterministic-signing decision HD5.

## 8. Not in this roadmap

- **Post-quantum responder authentication in the handshake** (a static ML-KEM
  key, KEMTLS-style). It only defends against an attacker with a quantum
  computer at handshake time; revisit after Milestone S.
- **ML-DSA-87 / CNSA 2.0 profiles.** Only on a customer requirement.
- **Payments chain signatures** (EIP-3009, SVM, XRPL). These are set by the
  chains. Net's own payments envelopes are covered by HS5.
- **Benchmarks of record.** Every plan has a measure-first phase (A0, CC0, CA0,
  SB0, HS0, I0). The estimates in these documents are replaced as those land.

## 9. Updated for v0.48 (2026-12-16)

Re-read at `b26285528`, the v0.48.0 "Comin' Under Fire" release merge, 639
commits after the first draft's base. What changed across the plan set:

- **Capability parts own `0x0C05` / `0x0C06`.** PR #1615 shipped multi-packet
  capability announcements, on by default. The announcement plan is reworked
  to build on them (part format `0x02`, signed `sig_alg`, `net.cap.part.v2`,
  CA-D1 for the composite size). Its first draft's silent-oversize finding was
  fixed on master by DISC-01 and parts. Parts slice 10 (removing `0x0C00`) is
  now on the critical path to Milestone S.
- **Re-allocations:** the sensing batch frame moves to `0x0C07` (provisional
  stream `0x0001_0C07`). Key fetch stays to allocate, with `0x0A04` proposed
  now that NHS-02 took `0x0A03`. The tag `net.capability.announcement_v2@1` is
  now `net.capability.parts_v2@1`.
- **Handshake:** NHS-02's incumbency proof and the `0x0A03` probe change the
  msg1 size budget and how v3 carries the proof; its open remainder is
  recorded in the threat model.
- **Signed formats:** 29 families (capability parts added). New size-blocked
  carriers without an owner plan are HD10 (R5).
- **Org calls:** the 4 / 5 verify count holds on native providers; v0.48's
  load spreading, live-session requirement and SENSE grants add no
  per-call verification.
- **Enrollment:** unchanged protocol. NHS-02's remainder makes a leaked PSK an
  active capability as well as a decryption key. EQ-D7 is new: where the issuer
  ledger learns an invite's version.
- **Identity:** the shared TOFU pin (`pin_announced_entity`) and part-header
  `entity_id`. A composite identity can announce only through format-`0x02`
  parts, so CA2/CA3 ship with I2.
- **Line numbers, CI floors and paths** were refreshed in every plan.
  `SUBPROTOCOLS.md` is at `net/crates/net/docs/`.

## 10. Updated 2026-12-17 (after #1619 and #1621–#1624)

Re-read at `a49b58e3a`; code references were refreshed wherever they moved.

- **#1622, capability parts after their TTL.** Origins re-sign every held part
  at each keep-alive, and relay caches pull unexpired copies instead of
  serving expired ones. There is no wire change. This is new input to CA-D1
  (R4): composite signing per held part per keep-alive under (a), per held
  revision under (b).
- **#1619, slice 11 (org-scoped parts).**
  - It is as CA-D9 recorded it: 1,687-byte version-2 `0x0C04` envelopes, one
    part each, and parts of at most 5,630 bytes.
  - Two new findings. (1) The envelope keeps an Ed25519 outer signature and a
    156-byte certificate, so a composite envelope leaves no room for a
    composite part, and no plan covers it (R5, HD10). (2) The sealed org repair (`0x0C06` type
    `0x03`) is a 30th signed family. It fits one event as a composite
    version.
  - Its org-plane follow-up is still pending and is not merged: org re-seal
    on renewal, an `OrgCache` expiry rule, and evict-oldest in the relay
    gate.
- **#1621:** v0.48.0 shipped on 2026-12-16; the C ABI baseline is `v0.48.0`.
  No plan text depended on the release state.
- **#1623, #1624:** a unary nRPC timeout's `elapsed_ms`, a `LowestLatency`
  test, the blind relay's tunnel count and the parts-soak harness. No effect
  on these plans beyond line numbers.
