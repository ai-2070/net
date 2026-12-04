# Hybrid Ed25519 + ML-DSA-65 Signatures — Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Read at `master` `05c59f127`.

This plan moves Net's signed formats from Ed25519 alone to a **composite**
signature: Ed25519 plus ML-DSA-65, where both must verify.

It builds on Part B of
[`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md).
Part B provides three things this plan relies on:

- the shared `sig` module and `SigAlg` registry;
- versioned domain tags on every signed format;
- length-agnostic ABI boundaries.

The umbrella sequencing lives in [`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md).

**External reference point, not a commitment.** Cloudflare and others have
announced fully post-quantum operation, authentication included, by the end of
2027. Customers who adopt that bar will ask the same of Net.

**The one fact to keep in view.** A composite signature protects nothing while
verifiers still accept the old Ed25519-only form. An attacker who can forge
Ed25519 simply presents a v1 object. Post-quantum authentication starts **on
the date v1 acceptance ends** for a format, not on the date v2 ships. Phase HS6
exists for that reason.

---

## 0. Findings

### Keys and seeds today

- **Entities.** `EntityKeypair` (`src/adapter/net/identity/entity.rs:190`)
  wraps an `ed25519_dalek::SigningKey` built from 32 random bytes (`:214-229`).
  - `EntityId` *is* the 32-byte verifying key (`:23`).
  - `node_id` and `origin_hash` are BLAKE2s derivations of it (`:47`, `:61`).
  - Verification uses `verify_strict` (`:79-81`).
- **SDK persistence.** The SDK persists an identity as its **32-byte seed**
  (`sdk/src/identity.rs:97` `from_seed`; `to_bytes` per the doc comment at
  `:101-108`).
- **Org roots.** `OrgKeypair` (`src/adapter/net/behavior/org.rs:195`) is the
  same shape. `OrgId` is the raw verifying key (`:106`, `:121`).
  - Org authority state lives in files such as `owner-membership.json` and
    `owner-audience.key` (`behavior/org_authority.rs:79`, `:82`).
- **File protection.** `secret_file.rs` (`src/adapter/net/secret_file.rs:1-24`)
  is the fail-closed opener for every secret-bearing file. Its module doc lists
  identity, organization and subnet key files holding Ed25519 seeds, plus
  device-enrollment seeds.
- **Precedent for derived keys.** The Noise static key is already derived from
  the identity seed with a versioned BLAKE3 context:
  `NOISE_STATIC_KEY_CONTEXT = "net-noise-static-key-v1"` (`mesh.rs:3138`),
  `NoiseStaticKey::derive_from_identity` (`mesh.rs:3170-3173`), pinned by a
  golden vector. "No second secret to store" is an established pattern here.
- **Browser leaf.** The leaf has its own Ed25519 helpers
  (`leaf/src/identity.rs:191` `sign -> [u8; 64]`, `:203`
  `verify_entity_signature`) and its own `ed25519-dalek` dependency
  (`leaf/Cargo.toml:70`). Anything added here must also build for wasm32.

### Fixed sizes and caps that a ~3.4 KB composite signature hits

Composite size, as an estimate: 64 B Ed25519 + 3309 B ML-DSA-65 + 1 B
`SigAlg` ≈ **3.37 KB**, against 64 B today.

| Carrier | Cap (verified) | Today | With composite signatures (estimate) | Blocked until |
|---|---|---|---|---|
| `OrgCallProof` header | `MAX_ORG_CALL_PROOF_BYTES = 1024` (`behavior/org_call.rs:156`) | cert 156 B + grant 185 B (+ grant 318 B) + call signature | ~10 KB same-org, ~14 KB cross-org | [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md) |
| Sensing frame (0x0C03) | `MAX_SENSING_FRAME_BYTES = 4096` (`behavior/sensing/wire.rs:107`) | one 64 B signature per attestation | 3.4 KB signature alone, per attestation | [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md) |
| `CapabilityAnnouncement` (JSON, hex) + `owner_cert` | one packet, `MAX_PACKET_SIZE = 8192` (`wire/src/protocol.rs:33`) | ~0.2 KB of signatures | ~13 KB as hex (2 signatures) | [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md) |
| `ScopedCapabilityAnnouncement` | `MAX_SCOPED_ANN_ENCODED_BYTES = MAX_PACKET_SIZE − reserve` (`behavior/org_scoped_ann.rs:79`) | embedded cert 156 B + own signature | ~6.9 KB of signature material before the ciphertext | same as above |
| Revocation relay header | `MAX_RELAY_HEADER_BYTES = 4 KiB`, ≤16 items (`behavior/org_revocation_relay.rs:46`, `:49`) | 16 bundles fit | about one bundle fits | the credential-cache plan (reference by digest) |
| `TokenChain` | `MAX_CHAIN_DEPTH = 8` (`identity/token.rs:777`) | 8 × 169 B ≈ 1.4 KB | 8 × ~3.5 KB ≈ 28 KB | Part B B2 (token v2), then reference by digest (HS0 audit decides) |

**Fixed-size codecs** assert their sizes at compile time, and each needs a new
format version, not a resized field:

- `OrgMembershipCert::WIRE_SIZE = 156` (`org.rs:471`)
- `OrgDispatcherGrant` 185 B and `OrgCapabilityGrant` 318 B (`org_grant.rs:564`,
  `:834`; compile-time asserts at `:1272-1273`)
- `PermissionToken` 169 B (`token.rs:174`)
- five subnet credential codecs at `WIRE_SIZE = SIGNED_PAYLOAD_SIZE + 64`
  (`subnet/auth.rs:357`, `:578`, `:764`, `:923`, `:1830`)

### Hot paths (per-operation cost matters)

- **Org-gated RPC.** `verify_org_admission` (`behavior/org_admission.rs:507`)
  runs on every call (3 checks same-org, 4 cross-org, uncached). Call-binding
  checks are at `:770`, `:782`.
- **Sensing.** `sign_attestation` at `mesh.rs:29746` runs once per beat (50 ms
  floor per stream). `verify_attestation` at `mesh.rs:41668` runs per received
  attestation.

### ABI and other languages

- **C ABI.** Three functions hard-code 64-byte Ed25519 signatures:
  - `net_identity_sign` writes exactly 64 bytes into `out_sig[64]`
    (`include/net.go.h:723`);
  - `net_verify_signature` requires `signature_len == 64` and
    `entity_id_len == 32` (`include/net.go.h:724-740`);
  - `NetDeckOperatorSignature` says `signature_len` "MUST be 64"
    (`include/net_deck.h:602-609`).
- **Payments golden vectors verify Ed25519 natively** in each language:
  - Go: `ed25519.Verify` (`go/payments_golden_vectors_test.go:248`)
  - Node: KeyObject SPKI (`bindings/node/test/payments_golden_vectors.test.ts:174`)
  - Python: `cryptography` (`bindings/python/tests/test_payments_golden_vectors.py:89-90`)

  These either gain a native ML-DSA verifier or switch to verifying through the
  binding.
- **Cross-language org vectors** pin `"signature_wire_len": 65`
  (`tests/cross_lang_org/streaming_opening_vectors.json:434`).
- **Signature bytes used as identity.** The routing registry keys
  currentness on `grant_signature: [u8; 64]`
  (`behavior/org_routing_registry.rs:229`). The CI witness
  `the_signed_grant_identity_is_part_of_scope_currentness` pins this
  (`.github/workflows/ci.yml:283`).

---

## 1. Design

### 1.1 Composite construction

- **Registry.** `SigAlg::Ed25519MlDsa65 = 0x03` in the Part B `sig` registry.
  - `0x02` (ML-DSA-65 alone) stays **reserved and not accepted** (decision HD2).
  - `0x01` (Ed25519) remains the v1 meaning of every existing domain tag.
- **Message.** Both components sign one domain-separated message:

  ```text
  M' = "net-composite-sig-v1" ‖ sig_alg (0x03) ‖ len(domain) ‖ domain ‖ body
  sig = ed25519_sig(M') ‖ mldsa65_sig(M', ctx = "net")
  ```

  - `domain` is the format's **v2** tag (for example `net-org-cert-v2`).
  - Including `sig_alg` and the v2 tag in `M'` gives the **anti-stripping
    property**: the Ed25519 half of a composite signature never verifies as a
    v1 signature, because no v1 transcript starts with the composite prefix or
    a v2 tag.
- **Verify.** Accept only if **both** halves verify:
  - Ed25519 with `verify_strict`, as today;
  - ML-DSA-65 per FIPS 204.

  There is no "either one" mode.
- **Public key.** `ed25519_pk (32 B) ‖ mldsa65_pk (1952 B)` = 1984 B.
  - Identifiers become a hash of the algorithm-tagged composite key, and the
    key itself travels and is cached separately. Both are specified in
    [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md).
  - That keeps embedded ids at 32 B, so a composite cert is ~3.5 KB, not
    ~7.5 KB.
- **Review.** Align with the IETF LAMPS composite-signature draft where it fits
  (same "both sign a prefixed, labelled message" shape). The exact `M'` layout
  needs cryptography review before HS1 merges.

### 1.2 Parameter set

**ML-DSA-65** (NIST category 3) everywhere, matching ML-KEM-768 in the
handshake. One parameter set keeps the registry, fixtures and ABI simple.

**ML-DSA-44** (category 2) is the documented smaller alternative:

| | Signature | Public key | Composite signature |
|---|---|---|---|
| ML-DSA-44 | 2420 B | 1312 B | ~2.5 KB |
| ML-DSA-65 | 3309 B | 1952 B | ~3.4 KB |

Choose ML-DSA-44 only if, after the three size plans land, a specific carrier
still cannot fit ML-DSA-65. The most likely candidate is sensing attestations,
if batching is not adopted. It would get its own `SigAlg` code, never a silent
swap.

**CNSA 2.0** (NSA guidance for national-security systems) specifies ML-DSA-87.
It is out of scope unless a customer requires it, and the registry has room.

### 1.3 Keys: derive, don't store

The ML-DSA key is derived from the **existing 32-byte Ed25519 seed**:

```text
xi = BLAKE3-derive_key("net-ml-dsa-65-seed-v1", ed25519_seed)   // 32 B
(mldsa_pk, mldsa_sk) = ML-DSA-65.KeyGen_internal(xi)          // FIPS 204 seeded keygen
```

This mirrors `NoiseStaticKey::derive_from_identity` (`mesh.rs:3170`).

**Consequences:**

- **No new secret file.** Every persisted seed format is unchanged:
  - SDK `to_bytes` (32 B)
  - FFI identity export
  - org authority key files
  - subnet key files
  - device-enrollment seeds
  - everything opened through `secret_file.rs`
- **The daemon-migration `IdentityEnvelope` still seals 32 bytes.**
- **A quantum attacker who recovers the Ed25519 scalar does not learn the
  seed.** The scalar is derived from SHA-512 of the seed, so the ML-DSA half
  stays secure.
- **Trade-off:** the two halves rotate together, and theft of the seed
  compromises both. The composite defends against *algorithm* breaks, not key
  theft, so this is acceptable. A separate ML-DSA seed would double
  key-management surface for no gain against the threat being addressed.
- **Requirement on the crate:** expose seeded keygen (`KeyGen_internal(ξ)`).
- **Memory.** The expanded ML-DSA-65 secret key (~4 KB) is cached per loaded
  identity for signing speed and zeroized on drop.
  `EntityKeypair::zeroize` and public-only keypairs extend to the composite.

### 1.4 Deterministic signing

Ed25519 is deterministic: re-signing identical bytes yields identical
signatures. FIPS 204 ML-DSA is *hedged* (randomized) by default, and permits a
deterministic variant.

The code uses signature bytes as identity in at least these places:

- `grant_signature` currentness;
- `OrgDispatcherGrant::revocation_id` over wire bytes including the signature;
- org-call credential digests over wire bytes.

Hedged signing could make a re-issued identical credential look like a
different one. **HS0 audits every place that assumes re-signing is
byte-stable.** Default: deterministic ML-DSA everywhere, for parity with
Ed25519 (decision HD5).

### 1.5 Rollout model: dual-accept, then require

**Per format:**

1. Verifiers accept v1 (Ed25519) and v2 (composite).
2. Emitters switch to v2 once their audience is known to accept it, through a
   capability tag `net.sig.composite_mldsa65@1` and authority policy.
3. v1 acceptance is removed (HS6).

**Long-lived credentials** (certs, grants, subnet grants) are **dual-issued**
during the window: the issuer mints both v1 and v2, and the holder presents
whichever the verifier accepts (decision HD8).

**Ending the window is an authority decision, enforced by verifiers:**

- Org and subnet authorities publish a signed **minimum signature algorithm**
  floor, alongside the existing revocation floors. A verifier holding a
  `min_sig_alg = composite` floor for an org rejects v1 objects from it.
- A mesh-wide `signature_policy` default
  (`Classical | CompositeWhenSupported | CompositeRequired`) covers objects with
  no authority.

**The window must exceed the longest-lived v1 credential in the deployment**,
so v1 credentials expire instead of being cut off. Subnet grants are capped at
30 days (`MAX_SUBNET_GRANT_LIFETIME_SECS`, `subnet/auth.rs:61`). HS0 lists the
other lifetimes.

### 1.6 Performance (estimates; HS0 replaces them with measurements)

| | Ed25519 | Composite Ed25519 + ML-DSA-65 |
|---|---|---|
| Sign | ~15–20 µs | ~120–320 µs (ML-DSA sign time varies per signature — watch p99) |
| Verify | ~40–50 µs | ~90–150 µs |

| Path | Today | Composite, before size plans | Composite, after size plans |
|---|---|---|---|
| Org-gated RPC (server) | 3–4 verifies per call | +~150–400 µs per call, and doesn't fit in the 1 KB header | credentials verified once per session/cache; per call ≈ one composite verify, +~50–100 µs |
| Sensing origin | ~2,500–3,300 streams per core at 20 signatures/s | ~150–400 streams per core; ~68 KB/s of signatures per stream | one composite signature per tick per origin, independent of stream count |
| Capability announcements | per-ingest verify of announcement + cert | ~2–3× verify CPU per ingest; doesn't fit in a packet | binary encoding; certs verified once and cached by digest |
| Connection setup, data path | — | unchanged by this plan | unchanged |

The three size plans pay off today on CPU and bandwidth with Ed25519 alone, and
they are hard prerequisites here.

---

## 2. Phases

Prefix **HS** (hybrid signatures). HS0–HS1 can start once Part B B0/B1 has
merged. Each later wave also requires the relevant sibling plan.

**HS0 — prework (no behaviour change)**

1. **ML-DSA crate decision** (HD1). Requirements:
   - pure Rust and wasm32-clean: it must pass `wasm-wire-no-native-deps`,
     because the `sig` module lives in `net-mesh-wire` and the leaf links it;
   - constant-time;
   - FIPS 204 known-answer tests pass;
   - seeded keygen and a deterministic signing mode.

   Candidates: RustCrypto `ml-dsa`, `libcrux-ml-dsa`. Prefer the same vendor as
   the ML-KEM choice (handshake plan, decision D1). Check current audit and
   verification status at decision time.
2. **Benchmarks.** Add composite sign/verify cases to the existing
   `benches/org_signature.rs` and `benches/sensing_signature.rs`, behind a
   prototype feature. Record p50 and p99. Repeat on wasm32 for the leaf.
3. **Byte-stability audit** (§1.4). List every place that keys on, digests or
   dedups signature bytes, and whether it assumes deterministic re-signing.
4. **Per-format size and lifetime audit.** Complete the §0 table for all 28
   signed families. For each, record:
   - carrier and cap;
   - signatures per message;
   - credential lifetime;
   - whether it is persisted (floor store, enrollment stores, org authority
     files);
   - non-Rust parsers.

   Cases to confirm explicitly:
   - MCP `net-delegation-sig` header limits;
   - subnet admission (presentation + leaf grant + optional issuer grant in one
     message);
   - fold `SignedAnnouncement` payload sizes;
   - the browser bootstrap credential's string form (URL or QR length, ~4.6 KB
     of base64 for the signature alone).

**HS1 — composite primitive (no format change)**

- Implement `SigAlg::Ed25519MlDsa65` in the shared `sig` module:
  - `CompositeSigningKey` / `CompositePublicKey`;
  - derivation from the seed (§1.3) with a golden vector, like
    `a_derived_noise_key_follows_the_identity_seed`;
  - sign and verify (§1.1);
  - zeroization.
- `EntityKeypair` and `OrgKeypair` expose the composite public key and signer.
  Existing Ed25519 methods are unchanged.
- Tests:
  - FIPS 204 KATs;
  - composite round trip;
  - each half alone is rejected;
  - a stripped Ed25519 half does not verify as v1 over any v1 transcript;
  - malleated ML-DSA is rejected;
  - a wrong `SigAlg` is rejected.
- wasm: add `composite_signature_round_trip_runs_on_wasm` to the `wasm-wire`
  REQUIRED list and the leaf suite.

**HS2 — keys reach verifiers** *(work owned by [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md))*

Gate only. HS3+ cannot verify a composite signature without the signer's
composite public key. Ids as hashes of tagged keys, key carriage and the key
cache must have landed.

**HS3 — wave 1: formats with headroom, low frequency**

Single signature per message, not packet-bound or with room to spare:

- identity proof (once per session)
- blind-relay REGISTER
- leaf `EstablishmentProof` and `SignalEnvelope`
- subnet control facts and floors. The floor store persists exact signed bytes
  and re-verifies them on load, so both versions must load.
- subnet credentials, if the HS0 audit shows admission fits
- `IdentityEnvelope`
- MeshOS `OperatorSignature`. This is a C ABI change; see HS5.
- the enrollment family (TCP channel; confirmed per format in HS0)
- the browser bootstrap credential, if the HS0 string-length audit passes

Each format gets:

- its v2 domain tag;
- dual-accept verification;
- v2 vectors added **beside** the v1 vectors, which are kept until HS6;
- an emitter switch behind the capability tag.

**HS4 — wave 2: formats gated on the size plans**

| Format(s) | Requires |
|---|---|
| `OrgMembershipCert`, `OrgDispatcherGrant`, `OrgCapabilityGrant`, `OrgCallProof` / `OrgStreamCallProof` | [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md) (credentials once per session, reference by digest) |
| `OrgRevocationBundle`, `OrgGrantRevocationBundle` in the relay header | same plan (reference by digest), or a raised relay-header cap |
| `CapabilityAnnouncement` + `owner_cert`, `ScopedCapabilityAnnouncement`, fold `SignedAnnouncement` | [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md) |
| `ReadinessAttestation` | [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md) |
| `PermissionToken` / `TokenChain` | Part B B2 (token v2), then a digest-reference carrier for chains (HS0 decides) |

**Routing registry.** Change `grant_signature: [u8; 64]` to a 32-byte digest
of the signature bytes, which works for both algorithms. Update the
`the_signed_grant_identity_is_part_of_scope_currentness` witness in the same
commit, with its semantics unchanged.

**HS5 — ABI, bindings, payments, other languages**

- **SDK first** (AGENTS.md rule). `net-mesh-sdk` gains algorithm-aware
  sign/verify and composite public-key accessors. Then Node, Python, Go and C
  forward to it.
- **C ABI: additive.**
  - New `net_identity_sign_alg(handle, alg, msg, len, out, out_cap, *out_len)`
    and a verify call that takes an algorithm-tagged public key.
  - `net_identity_sign` and `net_verify_signature` stay Ed25519-only and are
    documented as such.
  - `NetDeckOperatorSignature` lengths are validated per algorithm.
  - ABI changes land with `include/*.h`, `go/net.h` and
    `abi_stability_*_test.go` in one commit.
- **Payments `SignedEnvelope` objects:**
  - quotes, quote requests, billing, verification, settlement refs, asset
    registry;
  - v2 `object@2` tags;
  - the Go/Node/Python golden-vector tests either use a native ML-DSA verifier
    where the language has a vetted one, or verify through the binding.
- **Cross-language fixtures.** New v2 vectors in `cross_lang_org`,
  `cross_lang_wire` (enrollment) and `cross_lang_payments`. Bump the
  per-language roster counts in `ci.yml` in the same commit as the vectors.

**HS6 — end dual-accept (the actual security milestone)**

- Org and subnet authorities can publish `min_sig_alg` floors (§1.5).
- Mesh `signature_policy` defaults move from `CompositeWhenSupported` to
  `CompositeRequired` on the roadmap's schedule.
- v1 acceptance is removed per format after its window.
- v1 vectors are retired with explicit roster-count reductions in `ci.yml`.
- Tests:
  - a v1 object is refused once a floor requires composite;
  - a floor can't be lowered by a v1-signed object;
  - mixed-version meshes behave correctly at each policy setting.

**CI throughout**

- New integration test files are pinned in `ci.yml` (the guard job fails
  otherwise).
- New REQUIRED names go in for the HS1 primitive tests and each wave's
  dual-accept tests.
- Count floors (org routing, gate/mesh, leaf) only rise. No witness is removed
  except the HS4 `grant_signature` change, which is updated in place.
- The security binaries keep `retries = 0` (`.config/nextest.toml`).

---

## 3. Done means

- Every signed format in the inventory has a v2 composite form (Ed25519 +
  ML-DSA-65), or a recorded decision to retire it.
- Composite keys are derived from existing seeds, with no new secret files.
- Composite sign/verify runs on native and wasm32, with measured p50/p99 in the
  two signature benchmarks.
- The three size plans have landed, and no carrier exceeds its cap with
  composite signatures.
- Authorities can require composite via signed floors. With that floor set,
  verifiers refuse v1 objects.
- The ABI and every binding expose algorithm-aware sign/verify. v1 entry points
  are documented as Ed25519-only.
- At least one deployment profile runs `CompositeRequired`. "Net
  authentication is post-quantum" is true for that profile.

## 4. Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| HD1 | ML-DSA crate | Pure Rust, wasm32-clean, constant-time, FIPS 204 KATs, seeded keygen and deterministic mode. RustCrypto `ml-dsa` vs `libcrux-ml-dsa`; prefer the ML-KEM vendor. |
| HD2 | Composite only, or also standalone ML-DSA | Composite only (`0x03`). `0x02` reserved, not accepted. |
| HD3 | Parameter set | ML-DSA-65 everywhere. ML-DSA-44 only for a carrier that still can't fit after the size plans. ML-DSA-87 only for a CNSA 2.0 customer. |
| HD4 | ML-DSA key source | Derive from the existing Ed25519 seed (`net-ml-dsa-65-seed-v1`). No new secret files. |
| HD5 | Hedged vs deterministic ML-DSA | Deterministic everywhere, for parity with Ed25519's byte-stable re-signing. Revisit if the HS0 audit finds no dependence on it. |
| HD6 | How the window ends | Authority-signed `min_sig_alg` floors, plus a mesh-wide `signature_policy` default. |
| HD7 | Dual-accept window length | Longer than the longest-lived v1 credential in the deployment. At least the 30-day subnet grant cap; set per format in HS0. |
| HD8 | Long-lived credentials during the window | Dual-issue v1 + v2. |
| HD9 | Payments signed objects | Include in HS5 (they are Net-signed, unlike chain signatures). |

## 5. Not in this plan

- **The identity redesign** (ids as hashes of tagged keys, key carriage,
  org-root continuity across the re-key). See
  [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md).
- **The three size fixes:**
  [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md),
  [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md),
  [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md).
- **Session handshake and enrollment handshake key exchange.** See
  [`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md)
  Part A and [`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md).
- **Post-quantum authentication of the Noise responder static key.**
- **CNSA 2.0 parameter sets** (ML-DSA-87 / ML-KEM-1024).
- **Payments chain signatures** (EIP-3009, SVM, XRPL), which the chains define.
