# Post-Quantum Migration — Roadmap

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Read at `master` `05c59f127`.

This is the index for seven plans. It sequences them and lists shared
allocations and decisions. Each plan opens on its own sign-off. Where this
roadmap and a plan disagree, the plan wins and the roadmap is out of date.

---

## 1. Why now

Net uses only classical public-key cryptography today:

- X25519 in the Noise handshakes (mesh and enrollment);
- Ed25519 for every identity and every signed format (28 families);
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
| [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md) | Binary v2 announcements: signed head plus content-addressed chunks | CA0–CA5 | **Yes, urgently for CA0.** See §3 |
| [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md) | One signature per origin wake over a Merkle tree of attestations | SB0–SB6 | **No.** It was measured and rejected under Ed25519. Required only for hybrid |
| [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md) | 32-byte fingerprint ids for composite keys; key distribution and cache; succession | I0–I5 | — |
| [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) | Composite Ed25519 + ML-DSA-65 across signed formats; end of dual-accept | HS0–HS6 | — |

## 3. Issues found while planning that matter independently of PQ

1. **The privately tracked A0.1 item.** Handled through the private security
   process and not described here. It gates handshake phase A2.
2. **Large capability announcements are already silently dropped.** Today an
   announcement over 8,104 bytes is refused at send, logged only at trace
   level (`mesh.rs:50375`), and the node still believes it announced.
   - Tool JSON schemas travel inside announcement metadata.
   - So a node with roughly 15–40 tools may already be invisible to its peers.
     That range is an estimate.
   - CA0 makes the failure loud and adds a reproducing test. **This should go
     first**, independent of everything else.
3. **The mesh PSK travels over a classical-only channel.** It is delivered by
   the enrollment redeem session. The PSK therefore isn't a reliable defence
   against an outsider with a future quantum computer until the enrollment plan
   ships.
4. **Documentation drift**, minor:
   - `docs/SUBPROTOCOLS.md` lists only `0x0C00` of the `0x0C0x` family.
   - `identity/proof.rs` / IDENTITY.md say the Noise key and the identity have
     "no derivation", but the Noise key is derived one-way from the identity
     seed.
   - A leaf module doc names a test file that doesn't exist.

## 4. Sequence

```text
WAVE 0 — now; no PQ dependency; independent value
  CA0 (loud oversize failure)   CC0 → CC1 → CC2   B0   A0 (incl. A0.1, handshake bench)
  SB0 (measure only)            CA1 (codec)       decisions: crates + crypto review (§6)

WAVE 1 — PQ key exchange                                         ► Milestone K
  A1 → A2 → A3 → A4 (release N: accept v3; N+1: prefer v3)
  EQ0 → EQ1 → EQ2 → EQ3 → EQ4 (NMM2 invites default at N+1)

WAVE 2 — foundations for PQ signatures (can overlap Wave 1)
  B1 → B2 → B3          CA2 → CA3 → CA4 (V1 → Dual → V2)
  SB1 → SB2 → SB5       HS0 → HS1 (composite primitive)
  I0 → I1 (resolver behind the sig layer)

WAVE 3 — PQ authentication
  I2 (all nodes can verify composite) → HS2 gate → HS3 (formats with headroom)
  CC3 + CA4 deployed + SB5 + B2 token v2 → HS4 (size-blocked formats)
  HS5 (ABI, bindings, payments, fixtures)   I3 (composite identities, opt-in)
  I4 (composite org roots)   B4 (convention)

WAVE 4 — cutover                                                 ► Milestone S
  HS6 (authority min_sig_alg floors end dual-accept)   I5 (CompositeRequired)
```

**Critical path to Milestone S:**

```text
B0 → B1 → HS1 → I2 → HS3 → {CC3, CA4, SB5} → HS4 → I3/I4 → HS6 + I5
```

The longest items on it are I2 (key distribution), HS4 (it waits on three size
plans), and the dual-accept window before HS6. That window must outlast the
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
| Domain tags | `-v1` means Ed25519. New algorithm = new `-v2` tag with signed `sig_alg` (e.g. `net-org-cert-v2`, `net-capability-announcement-v2`); `net-org-succession-v1` | Agility B, all |
| Subprotocol | `0x0C05`: capability announcement v2 | Announcement |
| Subprotocol | `0x0C06`: sensing batch frame (provisional stream `0x0001_0C06`) | Sensing batching |
| Subprotocol | key-fetch: **to allocate** (`0x0A02` is taken by subnet admission) | Identity |
| Capability tags | `net.capability.announcement_v2@1`, `net.sensing.batched_attestation@1`, `net.org.call_proof_ref@1` | respective plans |
| RPC header | `net-org-admission-ref` (by-reference proof) | Credential cache |

Every new subprotocol also goes into `docs/SUBPROTOCOLS.md` and, where
applicable, `CONTROL_SUBPROTOCOL_STREAM_IDS` (`mesh.rs:1981`) and the leaf
dispatch table.

## 6. Decisions

**Decide first — these gate several plans at once:**

| # | Decision | Gates | Recommendation |
|---|---|---|---|
| R1 | ML-KEM **and** ML-DSA crates (handshake D1 + signatures HD1) | A1, EQ1, HS1, I0 | One vendor for both. Pure Rust, wasm32-clean (the wire crate runs in the browser leaf; `aws-lc-rs` is excluded), constant-time, FIPS 203/204 KATs. RustCrypto vs libcrux, judged on current audit/verification status. |
| R2 | One cryptography review engagement | A1, EQ1, HS1, I3 | External if possible. Covers: the handshake combiner vs `NKpsk0+psk2` (D2); the enrollment `NKpsk2` (EQ-D1); the composite signature construction and deterministic ML-DSA (HD2/HD5); fingerprint grinding for composite ids (ID1); seed derivation (HD4/ID3); the credential-cache invariants (CC D8). |
| R3 | Target dates for Milestones K and S | rollout defaults in A4, EQ4, CA4, HS6, I5 | Owner to set. K is reachable in the next few releases. S is bounded by the dual-accept window and I2/HS4. |

**Per-plan decisions** are in each plan's own table: handshake D1–D8,
enrollment EQ-D1–EQ-D6, credential cache D1–D8, announcements D1–D8, sensing
D1–D8, identity ID1–ID8, signatures HD1–HD9. Three plans use `D1…` numbering,
so cite them as e.g. "CA-D2" or "SB-D7".

## 7. Numbers that changed during planning

Earlier estimates, superseded by findings in the plans:

- **Handshake growth:**
  - msg1 grows by about 1.2 KB, not 2.3 KB (ephemeral KEM only);
  - all v3 messages are ≤ 1,374 B with IP headers.
- **Org-call verifies:** 4 per call same-org, 5 cross-org, not 3–4.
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
