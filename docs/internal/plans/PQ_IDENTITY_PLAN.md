# Post-Quantum Identity — Fingerprint Ids and Key Distribution Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Written at `master` `05c59f127`
(2026-12-04); re-read and updated at `b26285528` (v0.48.0) on 2026-12-16; code references
refreshed at `a49b58e3a` on 2026-12-17.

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
- **Usage scale** (grep counts of `.rs` lines, re-counted at `b26285528`):
  `EntityId` appears roughly 775 times in core, 231 in the SDK, 96 in the
  leaf, 83 in payments, 52 in the Rust bindings and 28 in the CLI.
- **`OrgId`:** `pub struct OrgId(pub [u8; 32])` (`behavior/org.rs:106`). It is
  "Self-certifying: the id IS the key; there is no registry" (`org.rs:98`).
  It appears roughly 283 times in core and 93 in the leaf.
- **Ordering is load-bearing.** Both derive `Ord` as byte order. That order is
  the canonical ordering for persisted revocation floors
  (`BTreeMap<(OrgId, EntityId), u32>`, `org.rs:102-104`) and for canonical
  member-list encodings.

### 0.2 Where ids are used as keys, not opaque ids

There are exactly six places in the Rust tree where raw id bytes become an
Ed25519 `VerifyingKey` (grep, re-verified at `b26285528`: still six, no new
ones):

| Site | What it backs |
|---|---|
| `src/adapter/net/identity/entity.rs:68` | `EntityId::verifying_key` → `verify` (`:79`) / `verify_bytes` (`:92`) |
| `src/adapter/net/behavior/org.rs:122` | `OrgId::verifying_key` → `verify` (`:132`) |
| `src/adapter/net/identity/envelope.rs:353` | `IdentityEnvelope` `signer_pub`, bypassing `EntityId` |
| `leaf/src/identity.rs:208` | `verify_entity_signature` (6 direct non-test callers in the leaf: `announce.rs:472`, `cap_parts.rs:196`, `establish.rs:312`, `signal.rs:170` and the two mirrors below) |
| `leaf/src/org/entity.rs:87` | the leaf's `EntityId` mirror (then delegates to `verify_entity_signature`, `:88`) |
| `leaf/src/org/cert.rs:90` | the leaf's `OrgId` mirror (then delegates to `verify_entity_signature`, `:91`) |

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
- **Capability parts** (new since this plan was written; v0.48, #1615) verify
  through the same funnel: the core checks each part with
  `EntityId::verify_bytes` (`capability_parts.rs:2300-2302`), the leaf with
  `verify_entity_signature` (`leaf/src/cap_parts.rs:196`). The whole-set
  `0x0C00` announcement still verifies through `CapabilityAnnouncement::verify`
  → `EntityId::verify` (`behavior/capability.rs:2956`). *Added 2026-12-17:*
  slice 11's org parts (#1619) use the same funnel. A member checks each
  sealed part against the envelope's provider with `EntityId::verify_bytes`
  (`check_org_part`, `behavior/org_scoped_parts.rs:107`), and the sealed org
  repair verifies its asker the same way (`:277`). The asker must be the
  session peer, so its key is a pinned live-session key.

There are no Ed25519→X25519 conversions anywhere (`to_montgomery` has no hits).

### 0.3 Derived identifiers

- **Two values derived from the id bytes:**
  - `node_id` = first 8 bytes of BLAKE2s-MAC(key = `"net-node-id-v1"`, data =
    id bytes), little-endian (`entity.rs:61-63`, `blake2s_hash` `:101-110`);
  - `origin_hash` uses `"net-origin-v1"` the same way (`entity.rs:47-49`).
- **The leaf duplicates both derivations** (`leaf/src/identity.rs:41`, `:44`,
  `:105`, `:159-160`).
- **The routing id** in packet headers is the low 32 bits of `node_id`.
- **`node_id` is security-relevant, not just a routing hint:**
  - The identity proof rejects a subject whose derived `node_id` isn't the
    session's (`identity/proof.rs:283`).
  - The whole-set announcement intake rejects
    `ann.entity_id.node_id() != ann.node_id` because "a signed announcement
    could claim any `node_id`, poisoning the capability index"
    (`mesh.rs:47124-47139`).
  - **Capability parts carry no `node_id` at all** (v0.48). The part header's
    signed 32-byte `entity_id` (offset 3, `wire/src/cap_part/header.rs:8`,
    `:44`) is the only identity on the wire; the receiver derives the origin
    as `EntityId::from_bytes(header.entity_id).node_id()`
    (`capability_parts.rs:2264-2267`) and refuses a direct part
    (`hop_count == 0`) whose derived origin is not the session peer
    (`:2275`). The leaf does the same through `node_id_for_entity`
    (`leaf/src/identity.rs:119`).
  - ANCHOR-03 (`enrollment_grant_device`, `mesh.rs:45919`) refuses an
    enrollment grant whose subject's `node_id()` is not the session's
    (`:45931`), and a direct part from a grant-admitted session must name
    the granted device's 32-byte id (`capability_parts.rs:2287`).
  - Both announcement forms take the same TOFU pin, `from_node → EntityId` in
    `peer_entity_ids` (field `mesh.rs:15387`), through one function,
    `pin_announced_entity` (`mesh.rs:47234`, insert `:47262`), called from the
    whole-set path (`:47168`) and the part path (`capability_parts.rs:2313`).
    A forwarded statement of either form instead installs a route through
    `install_announced_route` (`mesh.rs:47322`; called at `:47216` and
    `capability_parts.rs:2317`). The pin deliberately does **not** establish
    identity readiness for token admission; only the identity proof and
    verified subnet admission do (comment in `pin_announced_entity`;
    `net/crates/net/docs/IDENTITY.md` "Readiness versus pinning").
- **The Noise static key is derived from the identity *seed***, not from the
  public key: `blake3::derive_key("net-noise-static-key-v1", seed)`
  (`NOISE_STATIC_KEY_CONTEXT` `mesh.rs:3493`; `derive_from_identity`
  `:3525-3528`). `MeshNode::new` applies it only when `configured_identity`
  is set and no explicit `static_key` is given (`mesh.rs:15685-15702`).
- **The leaf's Noise static is not derived.** The leaf holds an independent
  random X25519 scalar beside the entity scalar (`IdentitySecrets`,
  `leaf/src/identity.rs:308-311`; `from_hex` draws a fresh one when the host
  injects only the entity key, `:354-366`). The seed derivation above is the
  native node's only.

### 0.4 Secrets and persisted identity

- **Every secret form is one 32-byte Ed25519 seed:**
  - `EntityKeypair::from_bytes` (`entity.rs:247-251`)
  - SDK `Identity::from_seed` / `to_bytes` / `from_bytes` (`sdk/src/identity.rs:97-129`;
    `from_bytes` rejects any length ≠ 32)
  - TS `Identity.fromSeed` (`sdk-ts/src/identity.ts:337`)
  - Go `IdentityFromSeed` / `ToSeed` (`go/identity.go:114`, `:148`)
  - Python and Node binding `from_seed` / `to_bytes`
  - the leaf `from_secret` (`leaf/src/identity.rs:155`)
  - the C sensing header's JSON config takes the seed as `identity_seed_hex`
    (`include/net_sensing.h:32`, new in v0.48)
- **On-disk formats:**
  - the CLI identity file is TOML `{ operator_id_hex, seed_hex,
    public_key_hex, created_at, note }` (`IdentityFile`,
    `cli/src/commands/identity.rs:469-476`; written at `:291-306`; seed reader
    `load_identity_seed`, `cli/src/context.rs:525`, which deserializes only
    `seed_hex`, `:609-612`);
  - the org key file is TOML `{ org_id_hex, seed_hex, created_at, note }`
    (`OrgKeyFile`, `cli/src/commands/org.rs:1819-1825`; written at
    `:1438-1443`);
  - org authority state lives in `owner-membership.json` and
    `revocation-state.json` (`behavior/org_authority.rs:79`, `:85`);
  - the leaf's at-rest identity is the `IdentitySecrets` blob
    `"net-leaf-identity-v1" ‖ entity scalar ‖ Noise scalar`
    (`leaf/src/identity.rs:75-78`, `encode` `:369-374`; `decode` refuses any
    other version or length, `:395-429`), which `IdentityVault`
    (`leaf/src/storage.rs:134`) keeps in IndexedDB under the key `"v1"`,
    AES-GCM-sealed with the magic as additional data (`:489`). v0.48's
    `IdentityVault` change (#1582: the generation methods take a lock scope)
    concerns the leader-election generation counter, not the identity record,
    and does not affect this plan.
- **`IdentityEnvelope`** (daemon migration) seals the 32-byte seed
  (`envelope.rs:226`).
- **`EntityKeypair::public_only(entity_id)`** (`entity.rs:262`) lets a migrated
  daemon keep its id with no secret.

### 0.5 Language and ABI surfaces that expose ids

- **C ABI:**
  - `net_identity_entity_id(…, out[32])` (`include/net.go.h:723-724`)
  - `net_mesh_entity_id` (`:805-806`)
  - `net_compute_daemon_handle_entity_id` (`:1534-1537`)
  - `net_verify_signature(entity_id, entity_id_len /* exactly 32 */, …,
    signature_len /* exactly 64 */)` (`:730-745`). This verifies by treating
    the id as the key.
  - `net_org.h:217` `uint8_t caller[32]`.
- **TS:** `Identity.entityId: Buffer` (`sdk-ts/src/identity.ts:362`).
- **Python:** `entity_id -> bytes` (`sdk-py/src/net_sdk/mesh.py:469`, `:1118`).
- **Go:** `EntityID() []byte` (`go/identity.go:321`).
- **Browser:** `entityId: string | null`, hex (`browser-ts/src/node.ts:103`).
- **Fixtures:** cross-language fixtures carry entity ids as hex, e.g.
  `tests/cross_lang_wire/capability_announcement{,_leaf,_rtc}.json`, and,
  since v0.48, the part header's 32-byte `entity_id` in
  `tests/cross_lang_wire/capability_part_{single,packed,slices,refresh,tombstone}.json`
  (the repair messages name the origin by its derived u64 `node_id`,
  `wire/src/cap_part/repair.rs:4-6`).

### 0.6 Key-distribution channels that exist today

- **Identity proof** (subprotocol `0x0A01`, `identity/proof.rs:76`): a
  per-session challenge/response that pins `node_id → EntityId`. It carries
  only the 32-byte subject. **It runs lazily**, not at session setup: a
  subject proves itself to a publisher before presenting a credential
  (`prepare_identity_for_credential`, `mesh.rs:39884`;
  `prove_identity_to`, `:39736`). **The leaf has no `0x0A01` arm** at all
  (`leaf/src/dispatch.rs`, `Subprotocol::from_wire` `:95`).
- **Signed direct capability statements:** whole-set `0x0C00` announcements
  and, since v0.48, `0x0C05` parts with `hop_count == 0`, both pinned through
  `pin_announced_entity` (`mesh.rs:47234`; see 0.3). These normally arrive
  before any identity proof runs.
- **Enrollment bundles, invites, org certs and grants.** These carry 32-byte
  ids only (the ANCHOR-03 grant binding in 0.3 compares 32-byte ids).
- **Subprotocol space:** `0x0A02` (subnet admission,
  `subnet/admission_wire.rs:36`) and, since v0.48, `0x0A03` (the NHS-02
  session incumbency probe, `SUBPROTOCOL_SESSION_PROBE`,
  `handshake_payload.rs:35`) are taken. `0x0A04` is the next free id in the
  family and is **proposed** for key fetch (ID5; not yet allocated). It would
  be registered in `net/crates/net/docs/SUBPROTOCOLS.md`, added to
  `CONTROL_SUBPROTOCOL_STREAM_IDS` (`mesh.rs:2174`, which already lists
  `0x0A03`, `0x0C05`, `0x0C06`), and given a leaf arm in
  `leaf/src/dispatch.rs`. The NHS-02 probe is a MAC under a session-derived
  key and uses no identity key, so this plan does not touch it.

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
- the security checks in 0.3 (proof subject, whole-set announcement
  `node_id`, the part origin derived from the header's `entity_id`, the
  ANCHOR-03 grant binding) keep their meaning with no edits. The part header
  keeps its 32-byte `entity_id` field; for a composite identity it holds the
  fingerprint, and the origin derivation is unchanged.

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
- **The Noise line applies to the native node only.** The leaf stores an
  independent Noise scalar (0.3), which an in-place upgrade also keeps.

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
- **Self-contained verifiers gain a resolver argument.** Objects that verify
  themselves today get a `&dyn KeyResolver` parameter, threaded from the
  mesh: `OrgMembershipCert::verify` (`behavior/org.rs:586`),
  `OrgRevocationBundle::verify` (`:855`), `OrgDispatcherGrant::verify` and
  `OrgCapabilityGrant::verify` (`behavior/org_grant.rs:659`, `:1019`; the
  latter now also carries v0.48's `SENSE` right), and
  `OrgGrantRevocationBundle::verify` (`behavior/org_grant_revocation.rs:238`),
  among others.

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
  composite record). That is a native figure. **Updated 2026-12-16:** v0.48
  builds the leaf for ESP32 (ESP-IDF, `riscv32imac-esp-espidf`), where the
  parts receiver already runs on a much smaller profile (4 origins held, 64
  part verifications per second per session, against 2^20 and 2,000 native;
  release notes "Budgets"). The leaf's `KeyStore` cap therefore needs a
  per-profile value (native / browser / ESP32), like the parts receiver's
  `ReceiverProfile` (`wire/src/cap_part/receiver.rs:62`, compile-time
  constants per profile), not one default (ID6).
- **Cache raw bytes, not expanded keys.** An expanded ML-DSA-65 public matrix is
  roughly 30 KB per key (6×5 polynomials × 256 × 4 B, an estimate). Expanding
  per verify costs tens of µs (estimate). At most a small hot set (about 64) is
  kept expanded.

**Carriage** (decision ID5):

| Channel | Change | When the key travels |
|---|---|---|
| Identity proof `0x0A01` | v2 `Proof` carries the subject `KeyRecord` | once per session per peer, when a proof runs (lazily, before a credential is presented; 0.6) |
| New key-fetch subprotocol (proposed `0x0A04`, to allocate; ID5) | `Fetch(fingerprint)` → `KeyRecord`; any node answers from its cache | first time a verifier meets an originator whose key it lacks, adjacent or not: a direct part or announcement usually arrives before any proof, and the leaf has no proof arm at all |
| Enrollment invites/bundles, `MembershipBundle`, browser bootstrap credential | carry issuer/org `KeyRecord`s | one-time; size irrelevant |
| Org key files, org trust-anchor config | store/pin the `KeyRecord` beside the fingerprint | operator setup |
| Capability announcements: whole-set `0x0C00` and parts `0x0C05` (format `0x01` today; format `0x02` under the announcement plan) | **id only, no key**: the part header's 32-byte `entity_id` holds the fingerprint | never inline (see the announcement encoding plan) |

**Where the key comes from for a capability part.** Every hop verifies a part
when it arrives, before forwarding it, so the peer that forwarded a part to us
held the origin's key when it did so. A receiver missing the key therefore
asks `from_node` first (the direct peer for a direct part, the forwarder
otherwise), and falls back to any peer. When a direct statement takes the TOFU
pin (`pin_announced_entity`), the resolved `KeyRecord` joins the pinned set
("keys of peers with a live session").

**Sizes for the identity proof v2 message** (estimate, composite subject): about
133 B of transcript material, plus a 1985 B `KeyRecord`, plus a 3373 B composite
signature. About 5.5 KB in total, inside `MAX_PAYLOAD_SIZE` (8108 B,
`wire/src/protocol.rs:36`). (133 B is the current v1 `TRANSCRIPT_LEN`,
`identity/proof.rs:97`.)

**Pending verification:**

- An object whose key is missing waits in a bounded per-peer queue while the
  key is fetched.
- The wait is capped at a short timeout. On timeout or overflow the object is
  dropped (fail closed).
- Fetches are rate-limited per peer and cached negatively for a short TTL.
- **Capability parts do not use this queue.** v0.48 verifies every part at
  arrival and holds nothing unverified; parts already have their own repair
  (`Want`, `0x0C06`). So, as the announcement plan's "Identity" note states, a
  part whose origin key is not held is dropped without being charged to the
  per-session verification budget (today `parts.admit` charges the budget
  before verification, `capability_parts.rs:2297`, so the key check must come
  first), the key is fetched, and the part is recovered by `Want` once the
  key arrives. The queue above is for objects with no repair path (tokens,
  org certs and grants, signed envelopes). *Added 2026-12-17:* org-scoped
  parts (slice 11, #1619) follow the same rule. Their key can come from the
  forwarder, which verified the envelope's outer signature under the same
  provider key before forwarding. Their repair is the sealed `Want`, which
  only a member can answer, or failing that the origin's re-flood every
  fourth keep-alive (about 10 minutes).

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
- **Leaf at-rest blob.** A composite leaf identity needs a new blob version
  (`net-leaf-identity-v2`, carrying the kind beside the entity and Noise
  scalars). A v1-only leaf refuses it with "the stored identity is v2; this
  build speaks v1" (`IdentitySecrets::decode`, 0.4), which fails closed.
  Because the magic is also the AES-GCM additional data in `IdentityVault`,
  the version bump changes the AAD too; the v1 record key `"v1"`
  (`leaf/src/storage.rs:115`) and the custodial `from_hex` shape need the same
  treatment. Legacy blobs are unchanged.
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
| Composite | **routes fine** (same `node_id` formula) but **every signature check fails closed** (`InvalidPublicKey`): no announcement pin, no token admission, no org admission; and it does not even see the composite node's announcements (next paragraph) | works once the key is resolved |

**Updated 2026-12-16 — how a composite identity announces.** A composite
identity cannot sign either announcement form that exists on master: the
whole-set `0x0C00` carries a fixed 64-byte `Signature64`
(`behavior/capability.rs:2418`), and a format-`0x01` part ends in a 64-byte
Ed25519 signature (`PART_SIGNATURE_SIZE`, `wire/src/cap_part/mod.rs:102`). It
can announce only through **format-`0x02` parts** on `0x0C05` (signed
`sig_alg`, domain `net.cap.part.v2`, variable-length signature;
[`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md)
CA1–CA3). A v0.48 node refuses a format it does not read at decode
(`PartError::UnknownFormat`, `wire/src/cap_part/header.rs:194-195`) and so
neither indexes nor forwards it; a v0.47 node has no part path at all. So an
old verifier never sees a composite node's capabilities, and no TOFU pin forms
from them. The two-phase rollout below therefore also needs the announcement
plan's format-`0x02` receive (CA2 core, CA3 leaf) in I2's release, before any
identity becomes composite in I3.

So the rollout is two-phase:

1. Every node learns to verify composite identities, distribute keys, and
   receive format-`0x02` parts (I2, with CA2/CA3).
2. Only then may any identity become composite (I3).

The cutover that stops accepting legacy ids (I5) is a separate, later policy
switch.

---

## 2. Phases

**I0 — spike and decisions (no product code)**

- Fix the fingerprint rule and the seed derivation with published test vectors.
  Run them on native and wasm32 (the leaf), and build them for ESP-IDF
  (`riscv32imac-esp-espidf`, `-Zbuild-std`), which the leaf targets since
  v0.48. Nothing has run on ESP32 hardware yet (release notes "ESP32"), so the
  ESP32 numbers may stay compile-and-size only.
- Measure (estimates in this plan are to be replaced):
  - composite keygen from a seed;
  - fingerprint cost;
  - ML-DSA-65 public-key expansion and verify;
  - `KeyStore` memory at the 4096 cap, and at the browser and ESP32 profile
    caps (ID6);
  - the ML-DSA code's flash cost in the leaf's `embedded` build (for scale:
    the curve25519 tables alone are ~38 KiB, `leaf/Cargo.toml`
    `precomputed-tables`).
- Take the ML-DSA crate decision from
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md). It must
  support FIPS 204 KeyGen from ξ and be wasm32-clean (and should build for
  ESP-IDF).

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
- Key-fetch subprotocol: allocate an id (proposed `0x0A04`, ID5) in
  `net/crates/net/docs/SUBPROTOCOLS.md`; add it to
  `CONTROL_SUBPROTOCOL_STREAM_IDS` (`mesh.rs:2174`) and give it a leaf arm in
  `leaf/src/dispatch.rs` (`Subprotocol::from_wire` `:95`, plus its bijection
  test), because the leaf has no identity-proof arm and key fetch is its only
  channel; rate limits; a ~2.1 KB response cap.
- Pending-verification queue with timeout, for objects with no repair path.
  Capability parts instead drop-and-`Want` on `KeyUnavailable` (1.5), with
  the key check moved ahead of the verification-budget charge in
  `handle_capability_part` (`capability_parts.rs:2230`) and the same split in
  the leaf (`verify_decoded`, `leaf/src/cap_parts.rs:194`, called from
  `leaf/src/node.rs:3623` behind the leaf's own token-bucket budget).
- Format-`0x02` part receive and verify (announcement plan CA2 core, CA3 leaf)
  ships in this release too (1.9).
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
- **Leaf mirrors** under the leaf floors (`leaf-wasm` job: the native-surface
  floor of 534, `ci.yml:7850`; the per-suite wasm floors, `wasm_leaf` 16,
  `ci.yml:7994`; the wasm lib floor of 13, `ci.yml:8035`). Raise them in the
  same commit as the new tests.
- **New integration file `tests/identity_composite.rs`,** pinned in `ci.yml`
  (the `integration-guard` job, `ci.yml:1111`, requires it). Scenarios:
  - composite ↔ composite;
  - legacy ↔ composite;
  - an old-format verifier fails closed;
  - key fetch across a relay;
  - a forwarded composite part whose key is missing is dropped, the key is
    fetched from the forwarder, and the part is recovered by `Want`;
  - succession moves a token and an org membership;
  - `CompositeRequired` refuses legacy.
- **wasm pinned witness:** fingerprint vector parity, named in the
  `wasm_leaf` witness check (`python3 "$CHECK" --label wasm_leaf --mode fn`,
  `ci.yml:7979-7980`).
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
- `net/crates/net/docs/IDENTITY.md` and the release notes describe fingerprints, `KeyRecord`,
  succession and the policy.

## 4. Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| ID1 | How a composite id is told apart from a legacy one | Fingerprint ground until it is not a valid Ed25519 key (1.1), after cryptographic review. Fallback: policy-only (no marker; legacy rule disabled at cutover). Rejected: 33-byte ids, which break every fixed layout and ABI buffer. |
| ID2 | What `node_id` derives from for composite ids | The fingerprint (PQ-bound; changes on upgrade). Not the Ed25519 component. |
| ID3 | Composite secret material | Derive ML-DSA ξ from the existing 32-byte seed (one secret; upgrade in place keeps the Noise key and seed file). |
| ID4 | Upgrade model | New fingerprint id plus a cross-signed `IdentitySuccession`, valid only before cutover. Rejected: keeping the legacy id with an Ed25519-signed key binding. |
| ID5 | Key distribution | Identity proof v2 plus a key-fetch subprotocol plus inline `KeyRecord` in one-time credentials. Never inline in capability announcements or parts. **Updated 2026-12-16 (owner to confirm):** key fetch on subprotocol `0x0A04`, the next free id now that `0x0A02` and `0x0A03` (NHS-02) are taken (proposed, not allocated); a part whose key is missing is dropped uncharged and recovered by `Want`, fetching the key from the forwarding peer first (1.5). |
| ID6 | Cache sizing | 4096 unpinned raw records plus the pinned set; small expanded-key hot set; revisit after I0 measurements. **Updated 2026-12-16 (owner to confirm):** per-profile caps for the leaf (browser, ESP32), sized like the parts receiver's profiles, since 4096 × ~2 KB cannot fit an ESP32 heap. |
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
