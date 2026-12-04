# Post-Quantum Identity — Fingerprint Ids and Key Distribution Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Read at `master` `05c59f127`.

Part of the post-quantum plan set; the umbrella is
[`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md). Siblings:

- [`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md):
  hybrid handshake (A0–A4); signature agility, including the shared `sig`
  module and `SigAlg` registry (B0–B4)
- [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md): composite
  Ed25519 + ML-DSA-65 signatures
- [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md),
  [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md),
  [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md)
- [`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md)

**What this plan does.** Today an identity *is* its 32-byte Ed25519 public key.
A composite Ed25519 + ML-DSA-65 key is about 1985 bytes, so it can't be the id.
This plan:

- keeps ids at 32 bytes, so every fixed layout, persisted store and C ABI
  shape that holds an id is unchanged;
- turns new ids into a **fingerprint** of an algorithm-tagged public key;
- carries the full key separately, cached by fingerprint.

**The headline compatibility property: every existing Ed25519 identity keeps
its id, `node_id`, `origin_hash` and Noise key unchanged.** A mesh that never
creates a composite identity sees no difference.

---

## 0. Findings

### 0.1 What an id is today

- **`EntityId`:** `pub struct EntityId(pub [u8; 32])`
  (`src/adapter/net/identity/entity.rs:23`). The doc comment says "a 32-byte
  ed25519 public key … All other identifiers (node_id, origin_hash) are derived
  from this".
- **The field is public.** About 250 `EntityId(...)` / `EntityId::from_bytes(...)`
  constructions exist in non-test code across core, SDK and leaf (grep count).
- **Usage scale** (grep counts): `EntityId` appears roughly 758 times in core,
  230 in the SDK, 96 in the leaf, 83 in payments, 59 in bindings and 28 in the
  CLI.
- **`OrgId`:** `pub struct OrgId(pub [u8; 32])` (`behavior/org.rs:106`). It is
  "Self-certifying: the id IS the key; there is no registry" (`org.rs:97-98`).
  It appears roughly 281 times in core and 93 in the leaf.
- **Ordering is load-bearing.** Both derive `Ord` as byte order. That order is
  the canonical ordering for persisted revocation floors
  (`BTreeMap<(OrgId, EntityId), u32>`, `org.rs:102-104`) and for canonical
  member-list encodings.

### 0.2 Where ids are used as keys, not opaque ids

There are exactly six places where raw id bytes become an Ed25519 `VerifyingKey`
(grep, verified):

| Site | What it backs |
|---|---|
| `src/adapter/net/identity/entity.rs:68` | `EntityId::verifying_key` → `verify` (`:79`) / `verify_bytes` (`:92`) |
| `src/adapter/net/behavior/org.rs:122` | `OrgId::verifying_key` → `verify` (`:132`) |
| `src/adapter/net/identity/envelope.rs:353` | `IdentityEnvelope` `signer_pub`, bypassing `EntityId` |
| `leaf/src/identity.rs:208` | `verify_entity_signature` (11 non-test callers in the leaf) |
| `leaf/src/org/entity.rs:87` | the leaf's `EntityId` mirror |
| `leaf/src/org/cert.rs:90` | the leaf's `OrgId` mirror |

Everything else uses an id as an **opaque 32-byte name**: map keys, sort order,
transcript bytes, credential fields, C ABI out-buffers. That is why keeping
ids at 32 bytes contains the blast radius.

The verifiers funnel through those six sites:

- Roughly 86 non-test core/SDK/CLI/MCP/payments call sites call `.verify` /
  `.verify_bytes` on an identity (grep, approximate).
- Payments `SignedEnvelope` verifies through `EntityId::verify_bytes`
  (`payments/src/core/canonical.rs:195`).
- The MCP delegated-invoke check does the same
  (`adapters/mcp/src/wrap/delegation.rs:303`).

There are no Ed25519→X25519 conversions anywhere (`to_montgomery` has no hits).

### 0.3 Derived identifiers

- **Two values derived from the id bytes:**
  - `node_id` = first 8 bytes of BLAKE2s-MAC(key = `"net-node-id-v1"`, data =
    id bytes), little-endian (`entity.rs:60-63`, `blake2s_hash` `:100-111`);
  - `origin_hash` uses `"net-origin-v1"` the same way (`entity.rs:44-47`).
- **The leaf duplicates both derivations** (`leaf/src/identity.rs:41`, `:105`,
  `:160`).
- **The routing id** in packet headers is the low 32 bits of `node_id`.
- **`node_id` is security-relevant, not just a routing hint:**
  - The identity proof rejects a subject whose derived `node_id` isn't the
    session's (`identity/proof.rs:283`).
  - The announcement intake rejects `ann.entity_id.node_id() != ann.node_id`
    because "a signed announcement could claim any `node_id`, poisoning the
    capability index" (`mesh.rs:45660-45666`).
  - It pins `node_id → EntityId` in `peer_entity_ids` (`mesh.rs:1201`,
    insert at `:45723`).
- **The Noise static key is derived from the identity *seed***, not from the
  public key: `blake3::derive_key("net-noise-static-key-v1", seed)`
  (`NOISE_STATIC_KEY_CONTEXT` `mesh.rs:3138`; `derive_from_identity`
  `:3170-3173`). This applies only when `configured_identity` is set.

### 0.4 Secrets and persisted identity

- **Every secret form is one 32-byte Ed25519 seed:**
  - `EntityKeypair::from_bytes` (`entity.rs:242-245`)
  - SDK `Identity::from_seed` / `to_bytes` / `from_bytes` (`sdk/src/identity.rs:96-129`;
    `from_bytes` rejects any length ≠ 32)
  - TS `Identity.fromSeed` (`sdk-ts/src/identity.ts:337`)
  - Go `IdentityFromSeed` / `ToSeed` (`go/identity.go:114`, `:148`)
  - Python and Node binding `from_seed` / `to_bytes`
  - the leaf `from_secret` (`leaf/src/identity.rs:154`)
- **On-disk formats:**
  - the CLI identity file is TOML with the seed (`cli/src/commands/identity.rs:213-260`,
    reader `cli/src/context.rs:525`);
  - the org key file is TOML `{ org_id_hex, seed_hex, created_at, note }`
    (`cli/src/commands/org.rs:1438-1443`);
  - org authority state lives in `owner-membership.json` and
    `revocation-state.json` (`behavior/org_authority.rs:79`, `:85`).
- **`IdentityEnvelope`** (daemon migration) seals the 32-byte seed
  (`envelope.rs:227`).
- **`EntityKeypair::public_only(entity_id)`** (`entity.rs:258`) lets a migrated
  daemon keep its id with no secret.

### 0.5 Language and ABI surfaces that expose ids

- **C ABI:**
  - `net_identity_entity_id(…, out[32])` (`include/net.go.h:717-718`)
  - `net_mesh_entity_id` (`:799-800`)
  - `net_compute_daemon_handle_entity_id` (`:1509-1510`)
  - `net_verify_signature(entity_id, entity_id_len /* exactly 32 */, …,
    signature_len /* exactly 64 */)` (`:727-736`). This verifies by treating
    the id as the key.
  - `net_org.h:217` `uint8_t caller[32]`.
- **TS:** `Identity.entityId: Buffer` (`sdk-ts/src/identity.ts:362`).
- **Python:** `entity_id -> bytes` (`sdk-py/src/net_sdk/mesh.py:461`, `:1092`).
- **Go:** `EntityID() []byte` (`go/identity.go:321`).
- **Browser:** `entityId: string | null`, hex (`browser-ts/src/node.ts:103`).
- **Fixtures:** cross-language fixtures carry entity ids as hex, e.g.
  `tests/cross_lang_wire/capability_announcement{,_leaf,_rtc}.json`.

### 0.6 Key-distribution channels that exist today

- **Identity proof** (subprotocol `0x0A01`, `identity/proof.rs:76`): a
  per-session challenge/response that pins `node_id → EntityId`. It carries
  only the 32-byte subject.
- **Signed hop-0 capability announcements** (pin at `mesh.rs:45723`).
- **Enrollment bundles, invites, org certs and grants.** These carry 32-byte
  ids only.
- **Subprotocol space:** `0x0A02` is taken (subnet admission,
  `subnet/admission_wire.rs:36`). A key-fetch protocol needs a new id from
  `docs/SUBPROTOCOLS.md`.

---

## 1. Design

### 1.1 Public keys and fingerprints

```rust
#[non_exhaustive]
pub enum PublicKey {
    Ed25519([u8; 32]),
    CompositeEd25519MlDsa65 { ed25519: [u8; 32], ml_dsa: Box<[u8; 1952]> },
}

/// Wire form, self-authenticating: alg tag (1 B, from the SigAlg registry) ‖ key bytes.
pub struct KeyRecord(Vec<u8>);   // 33 B (Ed25519) or 1985 B (composite)
```

The id is a 32-byte fingerprint, computed as follows:

- **Ed25519 (legacy kind):** the id *is* the 32-byte public key, exactly as
  today. Nothing changes for existing identities.
- **Composite (and any future kind):**
  `id = BLAKE2s-256(key = "net-id-v2", data = tag ‖ key ‖ ctr)` for the smallest
  `ctr` (u8, starting at 0) whose output **does not parse as an Ed25519
  verifying key**. "Does not parse" means `VerifyingKey::from_bytes` fails;
  roughly half of 32-byte strings do, so the expected cost is about 2 hashes.

Why the "not a valid Ed25519 key" rule (decision ID1):

- **The kind is self-describing.** Any 32 bytes that parse as a key are a
  legacy id; anything else is a fingerprint. No 33rd byte, no layout change.
- **No legacy-rule forgery.** A composite id's bytes can never be treated as an
  Ed25519 key. Without this rule, an attacker with a quantum computer could
  take a composite id that happens to be a valid curve point, compute its
  discrete log, and sign "as" that id under the legacy rule.
- **Old nodes fail closed.** They call `VerifyingKey::from_bytes` on the id,
  get `InvalidPublicKey`, and reject anything signed by a composite identity
  instead of misverifying it.

Second preimage against BLAKE2s-256 (about 2^128 even with Grover) is what
stops anyone minting a key whose fingerprint equals someone else's id. The
construction needs cryptographic review together with the combiner in the
agility plan's A.2.

### 1.2 Derived identifiers stay derived from the id

`node_id` and `origin_hash` keep their formulas, applied to the 32 id bytes. So:

- legacy values don't change;
- a composite identity's `node_id` is bound to its full composite key through
  the fingerprint;
- the two security checks in 0.3 (proof subject, announcement `node_id`) keep
  their meaning with no edits.

The alternative was deriving `node_id` from the Ed25519 component so it
survives an upgrade (decision ID2). That would let a quantum attacker who
recovers a victim's Ed25519 secret build a *different* composite key with the
victim's `node_id`. It is rejected.

### 1.3 Composite secrets come from the existing 32-byte seed

For a composite identity the stored secret is still one 32-byte seed:

```text
ed25519 seed  = seed                                              (unchanged)
ml-dsa ξ      = blake3::derive_key("net-ml-dsa-65-seed-v1", seed)  (FIPS 204 KeyGen from ξ)
noise static  = blake3::derive_key("net-noise-static-key-v1", seed) (unchanged)
```

Consequences (decision ID3):

- **Upgrading in place keeps the seed file, the Ed25519 half and the Noise key.**
  The Noise public key in rendezvous strings and contacts stays valid. The id
  and `node_id` change, because the fingerprint does.
- **The ML-DSA secret is independent of anything a quantum attacker can
  recover.** Breaking Ed25519 yields the scalar (clamped SHA-512 of the seed),
  not the seed, and the ML-DSA seed is a separate BLAKE3 derivation of the
  seed.
- **The seed alone no longer says which identity it is.** The kind must be
  stored beside it (1.6).

### 1.4 Verification takes a resolved key

The six sites in 0.2 become one function in the shared `sig` module (agility
plan B0):

```rust
pub trait KeyResolver {
    /// Legacy ids resolve without a lookup (the id is the key).
    fn resolve(&self, id: &[u8; 32]) -> Option<PublicKey>;
}

pub enum VerifyError { KeyUnavailable, InvalidKey, InvalidSignature, AlgNotAllowed }
```

- **`KeyUnavailable` is distinct from `InvalidSignature`.** A caller can queue
  the object and fetch the key instead of rejecting it, while every other
  outcome still fails closed.
- **`AlgNotAllowed` is the cutover hook (I5).** Once policy requires composite
  signatures, Ed25519-only signatures fail. That includes signatures from
  legacy ids.
- **Self-contained verifiers gain a resolver argument.** Objects such as
  `OrgMembershipCert::verify` that verify themselves today get a `&dyn
  KeyResolver` parameter, threaded from the mesh.

### 1.5 Key distribution and cache

**`KeyStore`** (core; shared with the leaf through the `sig` module):

- **Entries:** fingerprint → `KeyRecord`.
- **Insert rule:** recompute the fingerprint and store only on a match. Keys
  are self-authenticating, so **any node may serve any key with no trust
  involved**, and the cache cannot be poisoned.
- **Bounded LRU with a pinned set.** Pinned entries are never evicted:
  - this node's own key;
  - configured org roots and trust anchors;
  - keys of peers with a live session;
  - keys referenced by installed credentials.
- **Default cap: 4096 unpinned records** (estimate: about 8 MB at about 2 KB per
  composite record).
- **Cache raw bytes, not expanded keys.** An expanded ML-DSA-65 public matrix is
  roughly 30 KB per key (6×5 polynomials × 256 × 4 B, an estimate). Expanding
  per verify costs tens of µs (estimate). At most a small hot set (about 64) is
  kept expanded.

**Carriage** (decision ID5):

| Channel | Change | When the key travels |
|---|---|---|
| Identity proof `0x0A01` | v2 `Proof` carries the subject `KeyRecord` | once per session per peer |
| New key-fetch subprotocol (id to allocate) | `Fetch(fingerprint)` → `KeyRecord`; any node answers from its cache | first time a verifier meets a non-adjacent originator |
| Enrollment invites/bundles, `MembershipBundle`, browser bootstrap credential | carry issuer/org `KeyRecord`s | one-time; size irrelevant |
| Org key files, org trust-anchor config | store/pin the `KeyRecord` beside the fingerprint | operator setup |
| Capability announcements | **id only, no key** | never inline (see the announcement encoding plan) |

**Sizes for the identity proof v2 message** (estimate, composite subject): about
133 B of transcript material, plus a 1985 B `KeyRecord`, plus a 3373 B composite
signature. About 5.5 KB in total, inside `MAX_PAYLOAD_SIZE` (8108 B).

**Pending verification:**

- An object whose key is missing waits in a bounded per-peer queue while the
  key is fetched.
- The wait is capped at a short timeout. On timeout or overflow the object is
  dropped (fail closed).
- Fetches are rate-limited per peer and cached negatively for a short TTL.

### 1.6 Persisted secrets carry their kind

- **CLI identity TOML and org key TOML.** Composite files store the seed under
  a **different field name** (`composite_seed_hex`, not `seed_hex`), plus
  `kind`. An old binary that ignores unknown fields then finds no seed and
  refuses to load, instead of silently running as the legacy identity with a
  different id. Legacy files are unchanged.
- **SDK and bindings.** `to_bytes()` stays 32 bytes for legacy identities and
  becomes 33 bytes (`kind ‖ seed`) for composite ones. `from_bytes` accepts
  both lengths. Old SDKs reject 33 bytes (`InvalidFormat`), which fails closed.
  New explicit constructors: `from_seed_with_kind` / `generate_composite`.
- **`IdentityEnvelope`.** Must carry the kind. This rides on the envelope v2
  already planned in agility plan B2; there is no separate bump.
- **`public_only`.** Unchanged (id only). Peers verify the daemon's past
  signatures from their key cache.

### 1.7 Upgrading an existing identity: new id plus succession

There is no way to keep a legacy id and make it post-quantum. The id *is* the
Ed25519 key, so a quantum attacker who recovers that key can forge anything
that relies on it — including any Ed25519-signed statement binding it to an
ML-DSA key — for every verifier that hadn't pinned the binding beforehand.
That rejected alternative is decision ID4. So an upgrade produces a new
fingerprint id, and continuity comes from a cross-signed succession record:

```text
IdentitySuccession v1 = domain "net-identity-succession-v1"
                      ‖ legacy_id ‖ successor KeyRecord ‖ issued_at
                      ‖ sig_legacy(Ed25519) ‖ sig_successor(composite)
```

- **Accepted only while legacy ids are accepted.** After cutover it proves
  nothing, because its Ed25519 half is forgeable post-quantum.
- **Consumers use it to move state from the old id to the new one during the
  transition:**
  - token re-issue;
  - org membership re-issue;
  - revocation-floor carry-over;
  - `peer_entity_ids` pins.
- **Org roots** (decision ID8): the same record at the org level
  (`net-org-succession-v1`), plus tooling that re-issues every membership cert,
  dispatcher/capability grant and floor bundle under the new root. Verifiers
  treat both org ids as one org for a configured overlap window. Operators
  re-pin trust anchors to the new fingerprint.

### 1.8 What breaks, and for whom

| Change | Breaks | Who notices |
|---|---|---|
| `EntityId::verify` / `verify_bytes` / `verifying_key`, `OrgId::verify` / `verifying_key` need a resolver and return `KeyUnavailable` | Rust public API of `net-mesh` and `net-mesh-sdk` (pre-1.0 minor bump) | Rust callers |
| `net_verify_signature` can verify only legacy ids | nothing (it keeps working for legacy); a new `net_verify_signature_with_key` is added | Go/C callers wanting composite |
| Composite identity files and 33-byte seeds | old binaries and SDKs refuse them (by design) | operators downgrading |
| Identity proof v2, key-fetch subprotocol, `KeyRecord` in enrollment/credential formats | versioned additions; old peers ignore or refuse them | mixed meshes (below) |
| Upgrading an identity changes its id and `node_id` | rendezvous strings, configured node ids, org memberships, tokens | the upgrading deployment (succession automates most of it) |

**Unchanged:**

- every legacy id, `node_id`, `origin_hash` and Noise key;
- every persisted store keyed by ids;
- every fixed-layout credential's id fields;
- every C ABI id buffer;
- every cross-language fixture.

### 1.9 Mixed-version mesh

| Signer identity | Verifier on an old release | Verifier on release I2+ |
|---|---|---|
| Legacy Ed25519 | works | works |
| Composite | **routes fine** (same `node_id` formula) but **every signature check fails closed** (`InvalidPublicKey`): no announcement pin, no token admission, no org admission | works once the key is resolved |

So the rollout is two-phase:

1. Every node learns to verify composite identities and distribute keys (I2).
2. Only then may any identity become composite (I3).

The cutover that stops accepting legacy ids (I5) is a separate, later policy
switch.

---

## 2. Phases

**I0 — spike and decisions (no product code)**

- Fix the fingerprint rule and the seed derivation with published test vectors.
  Run them on native and wasm32 (the leaf).
- Measure (estimates in this plan are to be replaced):
  - composite keygen from a seed;
  - fingerprint cost;
  - ML-DSA-65 public-key expansion and verify;
  - `KeyStore` memory at the 4096 cap.
- Take the ML-DSA crate decision from
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md). It must
  support FIPS 204 KeyGen from ξ and be wasm32-clean.

**I1 — key resolution behind the shared layer (no wire change)**

- **New types in the agility plan's `sig` module:** `PublicKey`, `KeyRecord`,
  `fingerprint()`, `KeyResolver`, `VerifyError`. Only the Ed25519 kind is
  constructible.
- **Shared derivations.** Move the `node_id` / `origin_hash` derivations there,
  so the core and leaf copies (0.3) become one.
- **Route all six sites from 0.2 through `sig::verify` with a resolver**, along
  with their roughly 97 callers. Self-contained `verify(&self)` methods gain the
  resolver parameter.
- **Proof of "no change":**
  - every existing golden vector, fixture, CI count floor and persisted-store
    test passes unmodified;
  - `a_derived_noise_key_follows_the_identity_seed` and the `node_id` /
    `origin_hash` vectors are untouched.

**I2 — key store and distribution (release N: every node can verify composite)**

- `KeyStore` with pinned set, LRU cap, negative cache and metrics.
- Identity proof v2 (`KeyRecord` in `Proof`). v1 stays accepted.
- Key-fetch subprotocol: allocate an id in `docs/SUBPROTOCOLS.md`; rate limits;
  a ~2.1 KB response cap.
- Pending-verification queue with timeout.
- `KeyRecord` carriage in enrollment bundles, the browser bootstrap credential
  and org key/anchor config.
- Composite signature **verification** from the signatures plan wired in.
  Composite identities exist only in tests.

**I3 — composite identities (release N+1: opt-in)**

- Generation and in-place upgrade from a seed (1.3).
- Persisted kind (1.6), envelope v2 kind (agility B2).
- `IdentitySuccession` and its consumers (1.7).
- **SDK first, then bindings (AGENTS.md rule):**
  - Rust SDK `Identity::generate_composite` / `upgrade()`;
  - TS / Python / Go / C forwarding;
  - `net_verify_signature_with_key`, landing with the header, `go/net.h` and
    `abi_stability_*_test.go` in one commit;
  - browser-ts exposure through the leaf.
- **CLI:**
  - `net-mesh identity generate --kind composite`;
  - `net-mesh identity upgrade`, which writes the succession record;
  - `net-mesh identity show` reports the kind.

**I4 — composite org roots**

- Composite org keygen.
- `net-org-succession-v1`.
- `net-mesh org rotate-root` re-issue tooling.
- Overlap window in verifiers.
- Trust-anchor pinning by fingerprint plus `KeyRecord`.
- Org floors and grants carried over.

**I5 — cutover policy**

- `identity_policy: LegacyAllowed | CompositeRequired`, per node, with an
  org-level override carried in org config.
- `CompositeRequired` rejects Ed25519-only signatures, legacy ids and
  succession records.
- Counters of legacy ids seen, so operators know when to switch.
- The default stays `LegacyAllowed` until the roadmap sets a date. End of 2027
  is the external reference point, not a commitment.

**Tests and CI, across phases:**

- **New unit tests in `identity/`:**
  - fingerprint vectors;
  - the "composite id never parses as Ed25519" property;
  - `KeyStore` poisoning refused;
  - `KeyUnavailable` vs `InvalidSignature`.
- **Leaf mirrors** under the leaf floors.
- **New integration file `tests/identity_composite.rs`,** pinned in `ci.yml`
  (the guard job requires it). Scenarios:
  - composite ↔ composite;
  - legacy ↔ composite;
  - an old-format verifier fails closed;
  - key fetch across a relay;
  - succession moves a token and an org membership;
  - `CompositeRequired` refuses legacy.
- **wasm REQUIRED test:** fingerprint vector parity.
- **Native Ed25519 verifiers in the payments golden-vector tests**
  (Go/TS/Python) stay legacy-only. Their vectors are legacy and remain valid.

---

## 3. Done means

- Legacy identities are byte-for-byte unchanged everywhere: ids, `node_id`,
  `origin_hash`, Noise keys, fixtures, stores.
- A composite identity can be generated, or upgraded in place from an existing
  seed, and is verified by every I2+ node after at most one key fetch.
- Old nodes route composite identities' traffic and refuse their signatures;
  none misverify.
- Org roots can rotate to composite keys, and existing members, grants and
  floors carry over through tooling.
- `CompositeRequired` exists and is tested.
- `docs/IDENTITY.md` and the release notes describe fingerprints, `KeyRecord`,
  succession and the policy.

## 4. Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| ID1 | How a composite id is told apart from a legacy one | Fingerprint ground until it is not a valid Ed25519 key (1.1), after cryptographic review. Fallback: policy-only (no marker; legacy rule disabled at cutover). Rejected: 33-byte ids, which break every fixed layout and ABI buffer. |
| ID2 | What `node_id` derives from for composite ids | The fingerprint (PQ-bound; changes on upgrade). Not the Ed25519 component. |
| ID3 | Composite secret material | Derive ML-DSA ξ from the existing 32-byte seed (one secret; upgrade in place keeps the Noise key and seed file). |
| ID4 | Upgrade model | New fingerprint id plus a cross-signed `IdentitySuccession`, valid only before cutover. Rejected: keeping the legacy id with an Ed25519-signed key binding. |
| ID5 | Key distribution | Identity proof v2 plus a key-fetch subprotocol plus inline `KeyRecord` in one-time credentials. Never inline in capability announcements. |
| ID6 | Cache sizing | 4096 unpinned raw records plus the pinned set; small expanded-key hot set; revisit after I0 measurements. |
| ID7 | Cutover default and owner | Per-node policy with org override; default `LegacyAllowed` until the roadmap fixes a date. |
| ID8 | Org root rotation | Tooling-driven re-issue with a configured overlap window. |

## 5. Not in this plan

- The composite signature scheme, its encoding, and the ML-DSA crate choice
  ([`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md)).
- Signature-size consequences for org calls, sensing and announcements:
  - [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md)
  - [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md)
  - [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md)

  Ids stay 32 bytes, so this plan adds no size to those objects.
- Noise static keys and the handshake
  ([`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md)
  Part A). This plan only keeps the existing seed derivation intact.
- Payments chain keys (secp256k1 etc.).
- Persisting `KeyStore` to disk. The pinned set is rebuilt from config,
  credentials and sessions at start. Revisit if I0 shows cold-start key fetches
  matter.
