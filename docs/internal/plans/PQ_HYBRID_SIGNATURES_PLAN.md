# Hybrid Ed25519 + ML-DSA-65 Signatures — Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Written at `master` `05c59f127`
(2026-12-04); re-read and updated at `b26285528` (v0.48.0) on 2026-12-16; code references
refreshed at `a49b58e3a` on 2026-12-17.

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
  wraps an `ed25519_dalek::SigningKey` built from 32 random bytes (`:214-232`).
  - `EntityId` *is* the 32-byte verifying key (`:23`).
  - `node_id` and `origin_hash` are BLAKE2s derivations of it (`:47`, `:61`).
  - Verification uses `verify_strict` (`:79-81`).
- **SDK persistence.** The SDK persists an identity as its **32-byte seed**
  (`sdk/src/identity.rs:97` `from_seed`; `to_bytes` at `:113`, doc comment
  `:101-112`).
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
  `NOISE_STATIC_KEY_CONTEXT = "net-noise-static-key-v1"` (`mesh.rs:3493`),
  `NoiseStaticKey::derive_from_identity` (`mesh.rs:3525-3527`), pinned by a
  golden vector (`a_derived_noise_key_follows_the_identity_seed`,
  `mesh.rs:63525`). "No second secret to store" is an established pattern here.
- **Browser leaf.** The leaf has its own Ed25519 helpers
  (`leaf/src/identity.rs:191` `sign -> [u8; 64]`, `:203`
  `verify_entity_signature`) and its own `ed25519-dalek` dependency
  (`leaf/Cargo.toml:88`). Anything added here must also build for wasm32.
  Since 0.48 the leaf also signs and verifies capability parts, through the
  shared sans-IO emitter/receiver in `net-mesh-wire` (`wire/src/cap_part/`),
  which takes the Ed25519 signer from the caller and has no signature
  implementation of its own.

### Fixed sizes and caps that a ~3.4 KB composite signature hits

Composite size, as an estimate: 64 B Ed25519 + 3309 B ML-DSA-65 + 1 B
`SigAlg` ≈ **3.37 KB**, against 64 B today.

| Carrier | Cap (verified) | Today | With composite signatures (estimate) | Blocked until |
|---|---|---|---|---|
| `OrgCallProof` header | `MAX_ORG_CALL_PROOF_BYTES = 1024` (`behavior/org_call.rs:156`) | cert 156 B + grant 185 B (+ grant 318 B) + call signature | ~10 KB same-org, ~14 KB cross-org | [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md) |
| Sensing frame (0x0C03) | `MAX_SENSING_FRAME_BYTES = 4096` (`behavior/sensing/wire.rs:107`) | one 64 B signature per attestation | 3.4 KB signature alone, per attestation | [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md) |
| Capability **part** (`0x0C05`, format `0x01`; new in 0.48, on by default) | one part ≤ `MAX_PART_BYTES` = 1,144 B (1,232-byte datagram; `wire/src/cap_part/mod.rs:80-84`); fixed overhead 121 B = 57 B header + 64 B signature (`:96-106`) | one 64 B Ed25519 signature per part over `"net.cap.part.v1" ‖ part[1..end−64]` (`:117-119`); the `owner_cert` travels inside the `NODE` entry | a ~3,373 B composite signature is larger than a whole part: **size-blocked at the part level**, however the entries are packed | [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md) (format-`0x02` parts, CA1–CA4; part size vs signed per-revision root is its decision CA-D1) |
| Legacy `CapabilityAnnouncement` (JSON, hex) + `owner_cert` on `0x0C00` | one packet, `MAX_PACKET_SIZE = 8192` (`wire/src/protocol.rs:33`); still sent while a set fits one packet; an oversize set is refused with a typed `AnnounceRefusal` (`src/error.rs:93`) with parts off, sent as parts with parts on | ~0.2 KB of signatures | ~13 KB as hex (2 signatures): **can never carry a composite signature** | not migrated: slice 10 removes `0x0C00` (next breaking release), and that removal is a prerequisite of HS6 for announcements (see HS6) |
| `ScopedCapabilityAnnouncement` (`0x0C04`), both envelope versions: a descriptor (version 1) and, since slice 11 (#1619), one sealed capability part (version 2) | `MAX_SCOPED_ANN_ENCODED_BYTES = MAX_PACKET_SIZE − reserve` = 6,144 B (`behavior/org_scoped_ann.rs:79`); fixed overhead 391 B (`:86`); a sealed part ≤ `MAX_ORG_PART_BYTES` = 5,630 B (`:509`) | embedded cert 156 B + own 64 B signature, at fixed offsets | ~6.9 KB of signature material before the ciphertext: over the 6,144 B cap with nothing sealed, and with a whole 8,104 B event a part of ~1 KB at most, so no composite part fits | **no sibling plan covers it** (decision HD10, added 2026-12-17). Slice 11 landed and kept the cert and outer signature in both versions; the announcement plan covers only the sealed part (its CA-D9 bound of 5,630 B assumes an Ed25519 envelope) |
| Sealed org repair (`0x0C06` type `0x03`, slice 11, #1619; `behavior/org_scoped_parts.rs:169`) | sealed plaintext ≤ 5,630 B (the same seal as `0x0C04`); the message is one event, ≤ `MAX_EVENT_SIZE` = 8,104 B | the asker's cert 156 B sealed inside + the asker's 64 B signature (`SIGNATURE_LEN`, `:59`); cert and signature at fixed offsets under `SEALED_ORG_REPAIR_VERSION` = `0x01` | ~7.0 KB: fits one event with ~1 KB to spare, as a new message version | nothing size-wise (HS3 candidate); needs a version-`0x02` message |
| Sensing interest frame (`0x0C02`): `OrgCapabilityRegistration`, `OrgProviderRegistration`, `GrantedProviderRegistration` (`behavior/sensing/frames.rs:165`, `:205`, `:247`) | `MAX_SENSING_FRAME_BYTES = 4096`, both sensing subprotocols (`behavior/sensing/wire.rs:107`); inline constraints up to 1 KiB of it | org variants embed the registering hop's `OrgMembershipCert` (156 B); the granted (SENSE) variant adds the `OrgDispatcherGrant` and `OrgCapabilityGrant`: 659 B of credentials | ~3.5 KB per org variant; ~10.6 KB for the granted variant | **no sibling plan covers it** (decision HD10). Missed at `05c59f127`, where the variants already existed; 0.48 made them user-facing (org sensing leader, SENSE grants) |
| Subnet admission `Present` (`0x0A02`, `subnet/admission_wire.rs:36`) | credential set ≤ `MAX_SET_BYTES = 4096` (`:38`); the 238 B presentation rides beside it, and the whole message is one unfragmented event, ≤ `MAX_EVENT_SIZE` = 8,104 B (`wire/src/protocol.rs:55`, enforced in `send_subprotocol_to_node`) | presentation 238 B + leaf grant 198 B (+ issuer grant 158 B for `OneHop`) | `Direct`: set ~3.5 KB, message ~7.2 KB, fits, barely; `OneHop`: set ~7 KB, message ~10.7 KB, over both caps | **no sibling plan covers it** (decision HD10) |
| Revocation relay header | `MAX_RELAY_HEADER_BYTES = 4 KiB`, ≤16 items (`behavior/org_revocation_relay.rs:46`, `:49`) | 16 bundles fit | about one bundle fits | the credential-cache plan (reference by digest) |
| `TokenChain` (also carried raw in the MCP `net-delegation` nRPC header, values ≤ `MAX_RPC_HEADER_VALUE_LEN = 4096`, `cortex/rpc.rs:429`, leaf `rpc_wire.rs:114`) | `MAX_CHAIN_DEPTH = 8` (`identity/token.rs:777`) | 8 × 169 B ≈ 1.4 KB; the MCP gateway chain is 3 links, 507 B | 8 × ~3.5 KB ≈ 28 KB; the 3-link MCP chain ~10.5 KB, over the header cap | Part B B2 (token v2), then reference by digest (HS0 audit decides) |

**Updated 2026-12-16 — checked and not signed, so out of scope:** the gang
quorum frames on `0x1200` (`behavior/gang/quorum_wire.rs:27`) ride the
authenticated session unsigned, but a `Propose` embeds the proposer's fold
`SignedAnnouncement<ReservationAnnouncement>` (`:45`), a new carrier of an
existing family (HS4). Cleartext capability-part repair (`Want` / `NotHeld`
on `0x0C06`) is session-authenticated and unsigned
(`wire/src/cap_part/repair.rs:10-11`); slice 11's sealed org repair, type
`0x03`, is signed (table above, added 2026-12-17).
The NHS-02 incumbency proof is a BLAKE2s MAC (`net-routed-rotation-v1`,
`wire/src/crypto.rs:1171`), and its `0x0A03` session probe carries no
signature. The REPL-07 chain digest is non-cryptographic `xxh3_64`
(`redex/chain.rs`). The org sensing leader relays providers' own
`ReadinessAttestation`s and signs nothing new; the SENSE right is a bit in
the existing `OrgCapabilityGrant` rights (`org_grant.rs:142`), which stays
318 B.

**Fixed-size codecs** assert their sizes at compile time, and each needs a new
format version, not a resized field:

- `OrgMembershipCert::WIRE_SIZE = 156` (`org.rs:471`)
- `OrgDispatcherGrant` 185 B and `OrgCapabilityGrant` 318 B (`org_grant.rs:564`,
  `:834`; compile-time asserts at `:1272-1273`)
- `PermissionToken` 169 B (`token.rs:174`)
- five subnet credential codecs at `WIRE_SIZE = SIGNED_PAYLOAD_SIZE + 64`
  (`subnet/auth.rs:357`, `:578`, `:764`, `:923`, `:1830`)
- capability part format `0x01`: `PART_SIGNATURE_SIZE = 64`, the last 64
  bytes of every part (`wire/src/cap_part/mod.rs:102`). The part carries a
  signed `format` byte, so format `0x02` is the new version (CA plan).
- blind-relay `REGISTER_LEN = 1 + 32 + 16 + 64`
  (`traversal/blind_relay.rs:126`)
- the MCP delegated-invoke envelope `ENVELOPE_LEN = 8 + 8 + 64`
  (`adapters/mcp/src/wrap/delegation.rs:52`)

**Bounded variable-size formats** whose caps are local constants rather than
a transport limit (the enrollment family rides its own TCP/Noise channel with
`u16`-length frames). A composite signature does not fit several of them, so
their v2 forms need new caps:

| Format | Cap | Fits a composite signature? |
|---|---|---|
| `MembershipInvite` (`sdk/src/enrollment/invite.rs:43`, domain `net-mesh membership invite v1`) | `MAX_INVITE_BYTES = 1024` | no; and the `netmesh-join_` token string grows by ~4.6 KB of base64 |
| membership receipt (`sdk/src/enrollment/bundle.rs:27-28`) | `MAX_RECEIPT_BYTES = 512` | no |
| redemption request: signed invite + intent + subject signature (`sdk/src/enrollment/redeem.rs:43`) | `MAX_REQUEST_BYTES = 4096` | no (~7 KB with two composite signatures) |
| enrollment bundle (`redeem.rs:45`) | `MAX_BUNDLE_BYTES = 32 KiB` | yes |
| browser bootstrap credential (`sdk/src/bootstrap_credential.rs:98`, domain `net-mesh browser bootstrap credential v2`) | `MAX_CREDENTIAL_BYTES = 8 KiB` | yes, one signature; the string form is the open question (HS0) |

### Hot paths (per-operation cost matters)

- **Org-gated RPC.** `verify_org_admission` (`behavior/org_admission.rs:507`)
  runs on every call (3 checks same-org, 4 cross-org, uncached). Call-binding
  checks are at `:770`, `:782`.
- **Sensing.** `sign_attestation` (`behavior/sensing/wire.rs:456`, called at
  `mesh.rs:30623`) runs once per beat (50 ms floor per stream); refusal beats
  sign at `mesh.rs:43668`. `verify_attestation` (`sensing/wire.rs:505`,
  called at `mesh.rs:43058`) runs per received attestation.
- **Capability parts.** Every part is verified on arrival, one Ed25519 verify
  per part, and an origin re-signs the parts of each new revision. *Since
  #1622 (2026-12-17):* the origin also re-signs every held part at each
  keep-alive (150 s; `PartEmitter::renew`, `wire/src/cap_part/emit.rs:408`),
  and a relay verifies each unexpired copy it pulls once its cached copies
  have expired. Under the announcement plan's CA-D1 (a) that is one
  composite signature per held part per keep-alive; under (b), one per held
  revision.

### ABI and other languages

- **C ABI.** Three functions hard-code 64-byte Ed25519 signatures:
  - `net_identity_sign` writes exactly 64 bytes into `out_sig[64]`
    (comment `include/net.go.h:729`, declaration `:747-749`; mirrored in
    `go/net.h:732`);
  - `net_verify_signature` requires `signature_len == 64` and
    `entity_id_len == 32` (`include/net.go.h:730-745`);
  - `NetDeckOperatorSignature` says `signature_len` "MUST be 64"
    (`include/net_deck.h:602-610`).

  The headers added since (`net_sensing.h`, `net_subnet.h`,
  `net_transport.h`) carry no signature-length assumption.
- **Payments golden vectors verify Ed25519 natively** in each language:
  - Go: `ed25519.Verify` (`go/payments_golden_vectors_test.go:248`)
  - Node: KeyObject SPKI (`bindings/node/test/payments_golden_vectors.test.ts:174-180`)
  - Python: `cryptography` (`bindings/python/tests/test_payments_golden_vectors.py:94-95`)

  The six `SignedEnvelope` implementors are unchanged: quote, quote request,
  billing event, verification event, settlement ref and asset registry
  (`payments/src/core/*.rs`).

  These either gain a native ML-DSA verifier or switch to verifying through the
  binding.
- **Cross-language org vectors** pin `"signature_wire_len": 65`
  (`tests/cross_lang_org/streaming_opening_vectors.json:434`).
- **Signature bytes used as identity.** The routing registry keys
  currentness on `grant_signature: [u8; 64]`
  (`behavior/org_routing_registry.rs:229`). The CI witness
  `the_signed_grant_identity_is_part_of_scope_currentness`
  (`org_routing_wiring_tests.rs:4764`) pins this
  (`.github/workflows/ci.yml:295`).
- **Capability-part vectors** pin the 64-byte signature too:
  `tests/cross_lang_wire/capability_part_*.json` (`signature_hex`,
  `signing_message_hex`), replayed by `tests/cross_lang_wire.rs`.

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

This mirrors `NoiseStaticKey::derive_from_identity` (`mesh.rs:3525`).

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

*Checked 2026-12-17, input to the audit:* capability-part renewal (#1622)
re-signs held parts at each keep-alive with a new expiry, so the signed
bytes change and determinism does not matter there. Holders dedup on
`(origin, scope, era, revision, part_number)` before verifying, a relay cache
keeps the copy with the later signed expiry, and the org origin keys its
sealed envelopes on `(era, revision, part_number, refresh expiry)`
(`SealKey`, `capability_parts_org.rs:145`). None of them keys on signature
bytes.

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
| Capability announcements | one verify per part on arrival (0.48 parts), plus announcement + cert on legacy `0x0C00`; since #1622 the origin re-signs every held part each keep-alive | ~2–3× verify CPU per part; a composite signature doesn't fit in a part | format-`0x02` parts (CA plan); the signing rate depends on CA-D1: one composite signature per held part per 150 s keep-alive under (a) (~0.22–0.58 s per keep-alive for an 8 MiB set), one per held revision under (b); certs verified once and cached by digest |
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
4. **Per-format size and lifetime audit.** Complete the §0 table for all
   signed families: the 28 counted at `05c59f127` (Part B §B.1), plus
   capability parts (`net.cap.part.v1`), which landed since, so 29; plus,
   since 2026-12-17, slice 11's sealed org repair (`net.cap.org-repair.v1`,
   #1619), so 30. Part B's
   "none are in the wire crate" no longer holds: the part codec and its
   signing message live in `net-mesh-wire`, though the signer is the
   caller's. For each, record:
   - carrier and cap;
   - signatures per message;
   - credential lifetime;
   - whether it is persisted (floor store, enrollment stores, org authority
     files);
   - non-Rust parsers.

   Cases to confirm explicitly:
   - MCP `net-delegation-sig` header limits. **Updated 2026-12-16:** the
     envelope is a fixed 80 B (`ENVELOPE_LEN`) signed under
     `net-mcp-invoke-v2` (DELEGATION-01, which binds the provider's node id);
     nRPC header values are capped at 4,096 B, so the ~3.4 KB composite
     envelope fits alone but the `net-delegation` chain beside it does not
     (§0 table). DELEGATION-01 cut v1 off with **no** compatibility window;
     that is a precedent this plan does not follow (HD8 dual-issue, §1.5
     dual-accept);
   - subnet admission (presentation + leaf grant + optional issuer grant in one
     message). **Updated 2026-12-16:** read from the code, the `OneHop` set
     does not fit `MAX_SET_BYTES = 4096` with composite signatures (§0 table);
     HS0 measures and HD10 decides;
   - fold `SignedAnnouncement` payload sizes, including its new carrier, the
     gang-quorum `Propose` on `0x1200`;
   - the sensing interest frame's embedded credentials (`0x0C02`, §0 table);
   - the enrollment family's local caps (§0 bounded-format table);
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
  job's executed-test list (the `for t in …` loop, `ci.yml:7241`) and the
  leaf suite.

**HS2 — keys reach verifiers** *(work owned by [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md))*

Gate only. HS3+ cannot verify a composite signature without the signer's
composite public key. Ids as hashes of tagged keys, key carriage and the key
cache must have landed.

**HS3 — wave 1: formats with headroom, low frequency**

Single signature per message, not packet-bound or with room to spare:

- identity proof (once per session; `0x0A01`, `identity/proof.rs:76`)
- blind-relay REGISTER (`traversal/blind_relay.rs`; a fixed 113 B today, so
  v2 is a new length)
- leaf `EstablishmentProof` and `SignalEnvelope` (`leaf/src/establish.rs:186`,
  `leaf/src/control_plane.rs:162`)
- subnet control facts and floors. The floor store persists exact signed bytes
  and re-verifies them on load, so both versions must load.
- subnet credentials, if the HS0 audit shows admission fits. **Updated
  2026-12-16:** read from the code, it fits only for the `Direct` set; a
  `OneHop` set (issuer grant + leaf) exceeds the 4,096 B `MAX_SET_BYTES` on
  `0x0A02`, and the whole message exceeds one packet (§0 table). Unless HD10
  resolves the v2 `Present` here, the subnet grant formats move to HS4.
- `IdentityEnvelope` (`identity/envelope.rs:191`)
- MeshOS `OperatorSignature` (`behavior/meshos/ice.rs:166`; its `signature`
  is already a `Vec<u8>`). This is a C ABI change; see HS5.
- the enrollment family (TCP channel; confirmed per format in HS0).
  **Updated 2026-12-16:** the invite (1,024 B), receipt (512 B) and
  redemption request (4,096 B) caps do not admit a composite signature (§0
  bounded-format table). These are local constants on a channel with
  `u16`-length frames, so each v2 format takes a new cap; the invite's join
  token string length is the real constraint, as for the bootstrap
  credential.
- the browser bootstrap credential, if the HS0 string-length audit passes

Each format gets:

- its v2 domain tag;
- dual-accept verification;
- v2 vectors added **beside** the v1 vectors, which are kept until HS6;
- an emitter switch behind the capability tag.

**HS4 — wave 2: formats gated on the size plans**

HS4 opens when CC3, CA4 (with CA-D1 decided), SB5 and Part B B2 (token v2)
have landed, matching the roadmap's wave 3, plus the HD10 carriers below.

| Format(s) | Requires |
|---|---|
| `OrgMembershipCert`, `OrgDispatcherGrant`, `OrgCapabilityGrant`, `OrgCallProof` / `OrgStreamCallProof` | [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md) (credentials once per session, reference by digest; CC3) |
| `OrgRevocationBundle`, `OrgGrantRevocationBundle` in the relay header | same plan (reference by digest), or a raised relay-header cap |
| Capability parts (format `0x01` → format-`0x02` parts on `0x0C05`, signed `sig_alg`, domain `net.cap.part.v2`, capability tag `net.capability.parts_v2@1`), including the parts sealed in `0x0C04` envelopes (slice 11); fold `SignedAnnouncement` (fold wire and the gang `0x1200` `Propose`) | [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md) CA1–CA4. A composite signature does not fit a 1,144 B part, so CA4 cannot ship before CA-D1 (larger PQ parts vs a signed per-revision root) is decided |
| `ScopedCapabilityAnnouncement` (`0x0C04`) envelope, both versions | HD10 (added 2026-12-17): no sibling plan covers it, and a composite envelope leaves no room for a composite part (§0 table) |
| Legacy `CapabilityAnnouncement` + `owner_cert` on `0x0C00` | never migrated: removed by fragmentation slice 10, a prerequisite of HS6 (below) |
| `ReadinessAttestation` | [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md) (SB5; the batch frame is provisionally `0x0C07`) |
| Credentials embedded in the sensing interest frame (`0x0C02`) | HD10 (no sibling plan covers it) |
| Subnet admission `Present` with a `OneHop` set (`0x0A02`) | HD10, if not handled in HS3 |
| `PermissionToken` / `TokenChain`, including the MCP `net-delegation` header, and the MCP `net-mcp-invoke-v2` per-invoke signature presented with it | Part B B2 (token v2), then a digest-reference carrier for chains (HS0 decides) |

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
  - ABI changes land with `include/*.h`, `go/net.h` and the Go guards in
    one commit: `go/header_parity_test.go` keeps `go/net.h` and
    `include/net.go.h` functionally identical, and `go/abi_stability_test.go`
    plus the `abi_stability_*_test.go` files pin constants and selected
    declarations. None of them pins `net_identity_sign` /
    `net_verify_signature` specifically today, so HS5 adds a guard for the
    new entry points.
- **Payments `SignedEnvelope` objects:**
  - quotes, quote requests, billing, verification, settlement refs, asset
    registry;
  - v2 `object@2` tags;
  - the Go/Node/Python golden-vector tests either use a native ML-DSA verifier
    where the language has a vetted one, or verify through the binding.
- **Cross-language fixtures.** New v2 vectors in `tests/cross_lang_org`,
  `tests/cross_lang_wire` (enrollment) and `tests/cross_lang_payments`. The
  format-`0x02` capability-part vectors beside
  `tests/cross_lang_wire/capability_part_*.json` belong to the CA plan (CA1).
  Bump the per-language roster counts in `ci.yml` in the same commit as the
  vectors (for example the streaming-opening authority's `== 130 rows` pin,
  `ci.yml:3415`).

**HS6 — end dual-accept (the actual security milestone)**

- **Prerequisite for announcements: fragmentation slice 10 has shipped.**
  Legacy `0x0C00` can never carry a composite signature, and 0.48 still sends
  it for every set that fits one packet (and, alone, for a set that cannot be
  entries). While a verifier accepts `0x0C00`, an Ed25519 forger presents
  announcements there, so v1 acceptance cannot end for capability
  announcements, and Milestone S cannot be claimed, until slice 10 removes
  `0x0C00` in a breaking release.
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
- The three size plans have landed, the HD10 carriers are resolved, and no
  carrier exceeds its cap with composite signatures.
- Legacy `0x0C00` announcements are gone (fragmentation slice 10).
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
| HD10 | *(new 2026-12-16)* Size-blocked carriers no sibling plan covers: credentials embedded in the sensing interest frame (`0x0C02`, 4 KiB cap; ~10.6 KB for a granted registration), the subnet admission `Present` (`0x0A02`, 4 KiB set cap inside one ≤ 8,104 B event; `OneHop` ~10.7 KB), and the enrollment family's local caps (invite 1 KiB, receipt 512 B, redemption request 4 KiB). *Added 2026-12-17 (#1619, slice 11):* the `ScopedCapabilityAnnouncement` (`0x0C04`) envelope, both versions. Its 156 B cert and 64 B outer signature give a composite envelope ~7,000 B of fixed overhead against a 6,144 B cap, so no composite part fits inside it (the announcement plan, "Interaction with slice 11"). | Owner to decide. Suggested: carry org credentials in `0x0C02` by digest, reusing the credential-cache plan's CC2/CC3 install, rather than raising the 4 KiB sensing cap; for `Present`, either the same by-reference install for the issuer grant or a multi-message exchange, since a `OneHop` message exceeds one packet; give the v2 enrollment formats new caps sized from HS0, since their caps are local constants, not a transport limit. *Options for `0x0C04` (2026-12-17, none recommended yet):* (i) a new envelope version with the certificate by digest (CC2/CC3-style install) and a larger envelope cap, which S11-6 declined for now as a coordinated wire change; (ii) no outer signature on parts envelopes, since the sealed part is signed by the same provider, at the cost of relays that can no longer authenticate an envelope before forwarding it (`decide_scoped_relay` verifies it today); (iii) CA-D1 (b) for scoped streams, whose unsigned data parts fit a composite-signed envelope with the cert by digest (part cap ~2,302 B) while the root unit does not. The sealed org repair (`0x0C06` type `0x03`) fits one event as a version-2 message (~7.0 KB) and is not blocked. |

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
