# Org-Call Credential Cache — Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Read at `master` `05c59f127`.

Part of the post-quantum plan set; see [`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md).
Siblings:

- [`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md)
- [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md)
- [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md)
- [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md)
- [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md)
- [`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md)

Governing plan for the admission path:
[`ORG_CAPABILITY_AUTH_PLAN.md`](ORG_CAPABILITY_AUTH_PLAN.md) (OA-2). Where this
plan and OA-2 disagree, OA-2 wins until it is amended. OA-2 explicitly listed
"caches before benchmarks" as out of scope (`ORG_CAPABILITY_AUTH_PLAN.md:886`),
so this plan measures first (CC0) and caches second.

**What this plan does.** Every org-gated RPC call today carries its caller's
full credentials and re-verifies every signature on them. This plan stops
doing both, in two separable steps:

1. **CC1 — verified-signature memo.** Provider-local, no wire change.
2. **CC2 — credentials sent once per session**, then referenced by digest. A
   wire change, additive and mixed-version safe.

Both are worth doing today on CPU and bandwidth alone. Both are also
**prerequisites for post-quantum signatures**: with composite Ed25519 +
ML-DSA-65 credentials, the proof as carried today would not fit in an RPC
header or in a packet.

---

## 1. Findings

### 1.1 What a call carries

`OrgCallProof` (`behavior/org_call.rs:259`) is postcard-encoded into exactly
one `net-org-admission` RPC header. It carries:

| Field | Size |
|---|---|
| `caller_membership: OrgMembershipCert` | 156 B fixed codec |
| `dispatcher_grant: OrgDispatcherGrant` | 185 B |
| `capability_grant: Option<OrgCapabilityGrant>` | 318 B, cross-org only |
| `proof_expires_at_unix_ns: u64` | 8 B |
| `call_binding_sig: [u8; 64]` | 64 B |

- `MAX_ORG_CALL_PROOF_BYTES = 1024` (`org_call.rs:156`). The comment there sums
  731 B raw for the cross-org case.
- The cap sits under `MAX_RPC_HEADER_VALUE_LEN = 4096` (`cortex/rpc.rs:429`).
- Same-org calls carry about 415 B; cross-org calls about 735 B (postcard adds
  a few bytes of tags).
- `OrgStreamCallProof` (`org_call.rs:532`) is the same five fields plus
  `kind: u8` and `session_binding: [u8; 32]`. It is wire-prefix-compatible with
  the unary proof.

### 1.2 What the per-call signature binds

`CallBinding::transcript_hash` (`org_call.rs:219`) is
`blake3::derive_key("net-org-call-v1", …)` over a fixed 304-byte transcript:

```text
acting_org ‖ caller ‖ provider_org ‖ callee ‖ call_id ‖ capability ‖ proof_expiry_ns
  ‖ blake3(membership bytes) ‖ blake3(dispatcher grant bytes)
  ‖ blake3(capability grant bytes, or 32×0) ‖ request_digest
```

- The credential digests are `blake3::hash` of each credential's full
  canonical wire bytes, **signatures included** (`credential_digest`,
  `org_call.rs:162`).
- The streaming transcript (`org_call.rs:487`, context
  `net-org-stream-call-v1`, 337 B) appends `kind` and the full Noise handshake
  hash of the one session the opening rides.

**Key observation:** the transcript already names each credential by digest,
not by content. Sending credentials by reference therefore needs **no
transcript change**. The caller's signature is identical whether the
credentials travel inline or were installed earlier. The provider only needs
the bytes behind each digest.

### 1.3 Verification per call (provider side)

**Core gate.** `admit_protected_opening` path in `mesh_rpc.rs`. In order:

1. Decode, and compute `org_request_digest` (`org_admission_gate.rs:61`).
2. Provider self-verify: `verify_provider_authority`
   (`org_admission_gate.rs:228`) → `NodeAuthorityConfig::self_verify_at`
   (`behavior/org_authority.rs:207`). This calls the provider's **own owner
   cert's** `is_valid_at_with_skew`, which runs `verify()`. **One Ed25519
   verify per call.**
3. Rate limiter "before the signature work" (`mesh_rpc.rs:1520`).
4. `verify_org_admission` (`behavior/org_admission.rs:507`, called at
   `mesh_rpc.rs:1526`).

**Inside the engine, step 8** (`org_admission.rs:661-749`):

- `membership.is_valid_at_with_skew` → **verify**
- the floor check, `floor_for(acting_org, member)` (`:700`)
- the optional revocation-freshness predicate
- `dispatcher.is_valid_at_with_skew` → **verify**
- `capability_grant.is_valid_at_with_skew` (cross-org) → **verify**
- grant-revocation lookups for both grants (`:729`, `:737`)
- proof expiry

Each `is_valid_at_with_skew` is `self.verify()?` followed by a time-window
check (`org.rs:617`; `org_grant.rs:679`, `:1048`).

**Steps 9–10:**

- the call-binding verify — **one more verify** (`:751`);
- a stability recheck (`:799`);
- the replay guard, keyed on `(caller, call_id)` with
  `blake3(call_binding_sig)` as the discriminator (`:862`, `:877`).

**Total: 4 Ed25519 verifies per same-org call and 5 per cross-org call, all
uncached.** That corrects the "3–4" stated earlier in this plan set: provider
self-verify adds one.

**Leaf (browser).** `leaf/src/org/admission.rs:421` is a byte-for-byte mirror
of the engine, called from `leaf/src/rpc_serve.rs:718`. Leaf callers mint
proofs at `leaf/src/rpc_stream.rs:1236` and `:1258`. Core callers mint them in
`sign_admission_proof` (`mesh_rpc.rs`, the `OrgCallProof::sign_for_call` call
at `:9627`).

### 1.4 What is and isn't cacheable

- **Signature validity of an exact byte string is a pure function of those
  bytes.** Each credential embeds its issuer key (`org_id` / `issuer_org`), so
  `verify()` reads nothing but the bytes. Caching "these exact bytes verified"
  can never become stale.
- **Everything else is time- or state-dependent and must stay per call:**
  - validity windows with skew;
  - membership floors;
  - grant revocation;
  - revocation freshness;
  - provider authority and store health;
  - the §9.5 stability stamp;
  - proof expiry and the TTL ceiling;
  - the replay guard;
  - provider policy.

  All of these are table lookups or integer compares, cheap relative to a
  signature verify.
- **Revocation reach today.** Floors and grant revocations are consulted on
  every call from the provider's current snapshot. The cross-org floor
  limitation (`org_admission.rs:674-699`, the §14 boundary) is unchanged by
  this plan.

### 1.5 Session facts already available

- **Streaming calls** already bind the full Noise handshake hash
  (`AdmissionContext::session_binding`), resolved from the receiving session.
- **Unary calls** carry no session binding today.
- **Protected calls must arrive on a direct session**
  (`resolve_direct_caller`, `behavior/caller_identity.rs:71`).
- **The channel peer's entity is authenticated per session** by the identity
  proof, whose transcript includes the 8-byte session id
  (`identity/proof.rs:230-260`).

### 1.6 Every place that names the admission header

A new header name must be added at every one of these sites, or it would leak
to handlers or break the digest:

| Site | Location |
|---|---|
| `is_org_credential_header` | `org_call.rs:137` |
| `org_request_digest` strip | `org_admission_gate.rs:61-77` |
| raw-needle strip | `mesh_rpc.rs:1136-1146` |
| provider extraction | `mesh_rpc.rs:1450` |
| caller-side guards | `mesh_rpc.rs:9421`, `:9446` |
| leaf equivalents | leaf |

### 1.7 Tests and CI that cover this path

- **Integration binaries:**
  - `org_ownership`, `org_admission_wire` (`ci.yml:1430-1431`)
  - `integration_nrpc_protected` (`:1612`)
  - `org_admission_gate`, `org_rpc_streaming` (`:1631-1632`)
  - `org_rpc_streaming` floor 51 (`:1863`)
- **Unit filter:** `test(/^adapter::net::org_admission_gate/)` (`:6642`).
- **Security binaries** run with `retries = 0` (`.config/nextest.toml:112`).
- **Cross-language streaming opening vectors**
  (`tests/cross_lang_org/streaming_opening_vectors.json`). Rosters for Node
  (`ci.yml:3906`), Python (`:4453`) and Go (`:5157`); the Go test is
  `go/org_streaming_opening_vectors_test.go`. These pin the inline proof bytes
  and must stay **unchanged**: the inline form is retained.
- **Error vocabulary fixture:** `gen_org_error_fixtures --check` (`ci.yml:3172`).
  The wire carries only `CoarseAdmissionReason`
  (`Denied` / `NotSupported` / `Unavailable`, `org_admission.rs:269-289`).
- **Benchmark:** `benches/org_signature.rs` measures one isolated cert verify,
  issue, bundle verify and codec round trip. It does not measure a whole
  admission.

---

## 2. Design

### 2.1 Invariants (the security review checks these, one by one)

- **I1 — The memo stores signature validity of exact bytes, never an
  admission decision.**
  - Key: `blake3(full canonical wire bytes)`, signature included.
  - Value: "verified".
  - Failures are never cached.
  - Every time-, floor-, revocation-, freshness-, stability-, expiry-, replay-
    and policy-check runs on every call, from the same single `ClockSample`, in
    the same order as today.
- **I2 — A credential referenced by digest resolves only within the session
  that installed it.**
  - The session table is keyed by the receiving session's full handshake
    binding and the authenticated caller.
  - A hand-built session (binding `None`) cannot use references.
  - A re-handshake yields a new binding and therefore an empty table.
- **I3 — The signed transcript is unchanged.** The digests in the transcript
  are recomputed by the provider from the exact resolved bytes. A reference to
  bytes the caller did not sign fails the binding, as a tampered inline
  credential does today.
- **I4 — A cache miss or eviction can only cause a deny-and-retry, never an
  admit.**
- **I5 — The admission engine's step order and denial reasons are unchanged**
  for the inline form. References change only *where the credential bytes come
  from* (step 3) and *whether `verify()` is recomputed* (step 8).
- **I6 — The replay guard is unchanged.** It is still keyed on
  `(caller, call_id)` with `blake3(call_binding_sig)` as discriminator, and the
  signature is identical in both forms.
- **I7 — Installing credentials grants nothing by itself.**
  - Admission still requires `membership.member == authenticated_caller`
    (step 5) and a fresh call-binding signature by that caller for this exact
    call (step 9).
  - So installing someone else's valid credentials into your own session
    admits nothing.

### 2.2 CC1 — verified-signature memo (no wire change)

- **Split verify from the time check.** Separate `is_valid_at_with_skew` into
  `verify()` and a per-call `check_time_bounds_at`, for `OrgMembershipCert`,
  `OrgDispatcherGrant` and `OrgCapabilityGrant`. The org-cert one is private
  today (`org.rs:629`); the grants share a free function
  (`org_grant.rs:1255`).
- **The memo.** `VerifiedSigMemo`, a bounded node-wide LRU of 32-byte digests.
  Admission calls `memo.verify_or_insert(bytes, || cred.verify())`.
- **Provider self-verify** memoizes the same way, keyed on the owner cert's
  bytes. Floor and time checks still run every call.
- **Leaf** gets the same change in its mirror: `leaf/src/org/admission.rs` and
  `org/cert.rs` / `org/grant.rs`.

**Effect:** per call, one Ed25519 verify (the call binding) instead of four or
five. The extra work is three or four 32-byte hash lookups. The credential
digests are already computed for the transcript, so the memo key costs nothing
extra.

### 2.3 CC2 — credentials by reference (additive wire change)

**Install.** After a call **admitted in the inline form**, the provider records
the call's verified credential bytes in a per-session table, keyed by digest.

- The table lives on the session's peer state and is dropped with it.
- Bounds:
  - a few entries per session: one membership, one dispatcher grant, a few
    capability grants;
  - a node-wide cap;
  - each entry dropped at its credential's `not_after` + `MAX_TOKEN_CLOCK_SKEW_SECS`.

There is no new message type in CC2. The first call of a session pays the
inline cost once.

**Reference form.** A new header `net-org-admission-ref` carries:

| Proof | Fields | Size |
|---|---|---|
| `OrgCallProofRef` | `membership_digest`, `dispatcher_grant_digest`, `capability_grant_digest: Option`, `proof_expires_at_unix_ns`, `call_binding_sig` | about 175 B |
| `OrgStreamCallProofRef` | the above plus `kind` and `session_binding` | about 210 B |

- **Exactly-one rule:** exactly one admission header of *either* name, or
  deny. Both names present is denied `MultipleHeaders`.
- **Every site in §1.6** treats the new name as a credential header: stripped
  before handlers, and excluded from `org_request_digest`.
- **Provider resolution:** look up each digest in this session's table, then
  run the unchanged engine on the resolved credentials, with step-8
  signatures served by the CC1 memo.

**Negotiation.** The provider advertises a capability tag
`net.org.call_proof_ref@1`. Callers send the reference form only to providers
that advertise it. Old providers never see the new header.

**Miss handling.** An unknown digest is denied before the replay insert, so no
replay slot is consumed and the reservation rolls back.

- On the wire it maps to the existing coarse `Unavailable`. No vocabulary
  change (decision D5).
- On a by-reference call, the caller retries once with the inline form,
  **reusing the same signature and call id**. This works because the
  transcript is identical (§1.2).
- The caller marks the session "not installed" and keeps sending the inline
  form until the next successful inline call.

**Caller state.** Per `(provider node, session binding)`: which credential
digests were installed. It is invalidated on re-handshake, on credential
renewal (new bytes mean a new digest), and on any `Unavailable` from a
by-reference call.

### 2.4 CC3 — explicit install exchange (post-quantum prerequisite; designed now, built with PQ signatures)

"Install on first inline call" stops working once the inline form no longer
fits. CC3 defines a dedicated, size-agnostic install exchange:

- the caller sends its credential set on the session;
- the provider verifies the signatures (memo), checks
  `member == authenticated_caller`, and stores them under I2;
- the provider acknowledges with the installed digests.

The transport must carry more than 8 KB. That means a client-streaming install
call or fragment reassembly; choose in CC3 (decision D6).

The per-call by-reference form is unchanged by CC3.

### 2.5 What it saves

All figures are **estimates** until CC0 measures them. Ed25519 verify is taken
at about 40–50 µs.

| Per call | Today | After CC1 | After CC2 |
|---|---|---|---|
| Ed25519 verifies (same-org / cross-org) | 4 / 5 | 1 / 1 | 1 / 1 |
| Provider verify CPU (same / cross) | ~160–200 / ~200–250 µs | ~40–50 µs | ~40–50 µs |
| Proof bytes on the wire (same / cross) | ~415 / ~735 B | unchanged | ~175 B (both) |

Under **composite Ed25519 + ML-DSA-65** (estimates; sizes depend on whether
[`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md) embeds issuer keys in
credentials):

| Per call | Without this plan | With CC1 + CC2/CC3 |
|---|---|---|
| Composite verifies | 4 / 5 (~0.4–0.75 ms) | 1 (~0.1–0.15 ms) |
| Inline proof size | ~10–17 KB | n/a after install |
| Per-call by-reference proof | — | ~3.5 KB (3 digests + composite signature) |

- **Without this plan:** the inline proof is over the 1024-byte proof cap, the
  4096-byte header cap, and the 8192-byte packet limit (`MAX_PACKET_SIZE`,
  `wire/src/protocol.rs:33`). **Calls would not fit.**
- **With this plan:** the ~3.5 KB per-call proof is under the 4096-byte header
  cap, but over the 1024-byte proof cap. The cap rises for the composite form
  in [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md).
- **What remains per call under PQ:** one composite **signature** on the caller
  (~120–320 µs) and one composite verify on the provider. That cost is the call
  binding, which this plan keeps by design (see "Not in this plan").

---

## 3. Phases

**CC0 — measure (no behaviour change)**

- Add an end-to-end admission benchmark: extend `benches/org_signature.rs` or
  add `benches/org_admission.rs` (decision D1).
  - Cases:
    - `verify_org_admission` same-org and cross-org, unary and streaming,
      in-memory, using the existing test builders;
    - provider self-verify;
    - proof encode/decode.
  - Output: the share of admission time spent in signature verification, and
    proof sizes.
- **Gate:** CC1 opens if signature verification is the majority of admission
  time (expected: four or five verifies against a handful of lookups).

**CC1 — verified-signature memo (core + leaf, no wire change)**

- Split verify from the time check. Add `VerifiedSigMemo` (bounded, no
  negative entries) and wire it into step 8 and provider self-verify, in core
  and leaf.
- New witnesses: unit tests in `org_admission.rs` tests and the
  `org_admission_gate` unit module, so they fall under the existing CI filters.
  1. Cached cert, then the floor rises → `MembershipRevoked` on the next call.
  2. Cached cert past `not_after` → `MembershipInvalid`.
  3. Cached grant, then a grant-revocation bundle arrives →
     `DispatcherGrantRevoked` / `CapabilityGrantRevoked`.
  4. Cached cert with freshness required and material stale →
     `RevocationsStale`.
  5. A one-bit flip in a cached credential misses the memo and fails verify.
  6. Memo full under a flood of distinct valid credentials → bounded; the
     oldest entry evicted; admissions correct.
  7. A failed verify is never inserted.
  8. Memo hit and memo miss give identical `Admitted` / `AdmissionDenied`
     across a table of proofs.
- **Proof of no behaviour change:** every security binary in §1.7 passes
  unmodified, with `retries = 0`. Count floors are unchanged or raised. CC0's
  bench re-run is recorded in the PR.

**CC2 — credentials by reference (core + leaf, additive wire change)**

- **Provider:**
  - per-session credential table, with install on inline admission;
  - the `net-org-admission-ref` header and the two `…Ref` proof types;
  - resolution, then the unchanged engine;
  - the capability tag;
  - the §1.6 sites;
  - leaf mirror on both sides.
- **Caller:** install tracking, reference emission toward advertising
  providers, and the miss → one inline retry with the same signature.
- **New integration test file** `tests/org_call_credential_ref.rs`, pinned in
  `ci.yml` next to `org_admission_wire` and added to the nextest `retries = 0`
  security filter. Scenarios:
  - first call inline, then by reference;
  - re-handshake empties the table, and the next call falls back to inline and
    re-installs;
  - a reference used on a different session to the same provider is denied;
  - a reference from a different authenticated caller is denied (I7);
  - a floor raise or grant revocation after install denies the next
    by-reference call;
  - eviction mid-flow gives one retry and then success;
  - an old provider never receives the new header;
  - both headers present → `MultipleHeaders`;
  - a handler never sees `net-org-admission-ref`;
  - `org_request_digest` is identical with and without the new header;
  - a streaming opening by reference still requires `session_binding` to
    match.
- **Cross-language:** add reference-form rows to
  `streaming_opening_vectors.json` only if the bindings decode or emit the
  opening envelope themselves. Then bump the Node/Python/Go rosters in the
  same commit. The existing inline rows must stay byte-identical.
- **Error fixture:** if a new fine-grained `AdmissionDenied` variant (for
  example `CredentialNotInstalled`) changes the `gen_org_error_fixtures`
  output, regenerate it and update the `ci.yml:3172` expectation in the same
  commit.
- **Metrics:** memo hit rate, by-reference vs inline ratio, misses per reason.

**CC3 — explicit install exchange (designed here, built with PQ signatures)**

- An install exchange carrying credential sets larger than 8 KB, under I2 and
  I7, with an acknowledgement listing installed digests.
- Built when [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md)
  introduces composite credentials. Not needed before.

**CC4 — docs and rollout**

- `net/crates/net/docs/ORGANIZATIONS.md`: admission cost and the
  by-reference form.
- Release notes, mirrored with `bun run sync:releases`.

| Release | Behaviour |
|---|---|
| N | CC1 |
| N+1 | Providers accept references and advertise the tag; callers emit them by default |

The inline form stays supported indefinitely for old peers.

---

## 4. Security review

This is an authorization path. Before CC1 and before CC2 merge:

- **A review against I1–I7**, done by someone other than the author, with each
  invariant mapped to a named test.
- **CC2 additionally:**
  - A threat walk-through: replay of a by-reference proof on another session;
    cross-caller reference; a stale table after revocation; eviction races
    against the §9.5 stability recheck; header-stripping completeness (§1.6);
    and a by-reference proof replayed after a successful inline call. The
    replay guard is the same, so it must still be denied.
  - The new integration binary is added to the `retries = 0` security filter.
- **No change to the §14 cross-org floor boundary,** and no claim that this
  plan improves it.

---

## Done means

- **CC0:** admission benchmark numbers (same / cross-org, unary / streaming)
  recorded before CC1 and after CC1 and CC2.
- **CC1:**
  - one signature verify per admitted call;
  - every existing security suite and cross-language vector passes
    unmodified;
  - the eight memo witnesses are green.
- **CC2:**
  - repeat calls on a session carry about 175 B of proof;
  - every scenario in the new integration binary passes under `retries = 0`;
  - old providers and old callers interoperate;
  - inline vectors are unchanged.
- **CC3:** designed and specified; built under the PQ signatures plan.

## Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| D1 | Benchmark location | New `benches/org_admission.rs`; `org_signature.rs` stays the per-object bench |
| D2 | Memo scope | Node-wide bounded LRU keyed by `blake3(wire bytes)`; no negative caching |
| D3 | Reference carriage | Separate header `net-org-admission-ref`, plus a §1.6 audit test; not a versioned value under the old header name (the unary decoder is prefix-tolerant) |
| D4 | Reference identifier | Full 32-byte digests (already in the transcript, self-verifying); no session-local handle protocol |
| D5 | Miss signalling | Existing coarse `Unavailable` plus one inline retry reusing the signature; no `org:` vocabulary change |
| D6 | Install mechanism | Implicit on first inline admission (CC2); explicit size-agnostic exchange only with PQ credentials (CC3) |
| D7 | Bounds | Provisional: 16 entries per session, node-wide cap sized after CC0; entries expire at credential `not_after` + skew ceiling |
| D8 | Review | Independent review against I1–I7 before CC1 and CC2 merge |

## Not in this plan

- **Removing the per-call signature.** Replacing the call-binding signature
  with session-authenticated authorization would remove the remaining per-call
  composite signature under PQ, but it changes what the proof attests. It is
  evaluated, if at all, in
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md).
- **Caching admission decisions or floor results.**
- **Any change to the transcript, the inline proof format, or the replay
  guard.**
- **Cross-org floor distribution** (the §14 boundary).
- **Composite credential formats and the proof-cap increase.** Those belong to
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) and
  [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md).
