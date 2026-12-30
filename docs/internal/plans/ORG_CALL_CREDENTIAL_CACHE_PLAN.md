# Org-Call Credential Cache — Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Written at `master` `05c59f127`
(2026-12-04); re-read and updated at `b26285528` (v0.48.0) on 2026-12-16; code references
refreshed at `a49b58e3a` on 2026-12-17.

**2026-12-28: the core half of CC1 exists on a branch, ahead of its sign-off.**
The vehicle testbed ([`VEHICLE_TESTBED_PLAN.md`](VEHICLE_TESTBED_PLAN.md)) found
the same cost, and `db267400e` on `LZL0/car-subsytems` built the memo before this
plan was read. It is `behavior/org_verified.rs`. What a reviewer needs to know:

- **It differs from §2.2.** The key covers a caller's whole credential set, as one
  blake3 over each credential's signing input and signature, not one key per
  credential. A new combination of known credentials is therefore verified again.
  Bounded as two generations of 4,096 keys, not as an LRU.
- **The count in §1.3 was one short:** `self_verify_at` verified the owner
  certificate twice, so it was 5 same-org and 6 cross-org. It is now 1.
- **Measured** on the testbed's G90 (M1 Max, loopback, same-org): the median
  protected call went from about 320 us to 120 us, and a public one takes 45.
- **All eight witnesses have a test**, in `org_admission.rs`, `org_authority.rs` and
  `org_verified.rs`. Since 2026-12-30 they are pinned by name in `ci.yml`.
- **It merged with #1839 before the review that D8 asks for.** The leaf's half and
  CC0's benchmark are still missing. The leaf verifies everything, so that is safe.

**2026-12-30: reviewed after the merge, at `10be7a9b2`, by an AI agent that had not
written it.** Whether that is the review D8 asks for is the owner's decision. It
found no call that is admitted now and was refused before. I1, I3, I4, I5 and I6
hold; I2 and I7 are about CC2 and CC3, which do not exist. What it found missing:

| Finding | Answer |
|---|---|
| The window of either grant, the start of the membership's and the end of the proof could each go unchecked for known credentials, and every test passed. | `each_window_holds_for_known_credentials` |
| No test revoked a caller that a running provider had already admitted. | `a_caller_that_was_admitted_is_refused_once_it_is_revoked` |
| Nothing was pinned. | Two steps in `ci.yml` |
| A higher clock tolerance keeps a provider listed for longer, and raising it at runtime can list withdrawn services again. No access follows from either. | Documented in `ORGANIZATIONS.md` |

**Updated 2026-12-16 (what moved).** Between the two heads, none of the files
holding the admission engine, the proof codec or the credential types changed
(`behavior/org_call.rs`, `behavior/org_admission.rs`, `org_admission_gate.rs`,
`behavior/org.rs`, `behavior/org_grant.rs`, `behavior/org_authority.rs`,
`behavior/caller_identity.rs`, `leaf/src/org/admission.rs`). Their line
numbers below still hold. `mesh_rpc.rs`, `cortex/rpc.rs`, `ci.yml` and the leaf
RPC files moved, and their numbers are updated. The verify count was traced
again end to end and holds: 4 same-org, 5 cross-org on core, plus two items the
first draft left out (§1.3). The v0.48 org changes (load spreading under
`org.call`, the live-session requirement, granted SENSE, delegated MCP invokes
`net-mcp-invoke-v2`) add no verification to the provider's per-call path. §1.8
says where each one touches this plan.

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

**Core gate.** `admit_protected_opening` (`mesh_rpc.rs:1407`), called from the
unary bridge `admit_and_dispatch_protected` (`mesh_rpc.rs:1637`, call at
`:1755`) and the streaming bridge `admit_and_dispatch_protected_stream`
(`:1970`, call at `:2085`). Before it, each bridge runs
`resolve_direct_caller` (`:1678` / `:2008`) and then
`ingest_relayed_org_revocations` (`:1737` / `:2054`; see "Relayed revocation
material" below). In order:

0. Reserve on `(caller, call_id)` before decode and before any signature work
   (`mesh_rpc.rs:1430`).
1. Decode, and compute `org_request_digest` (`org_admission_gate.rs:61`;
   `mesh_rpc.rs:1443-1449`). For a subnet-exported registration,
   `verify_subnet_export` (`org_admission_gate.rs:358`, called at
   `mesh_rpc.rs:1470`) checks a pre-verified gateway set. It does **no**
   signature work.
2. Provider self-verify: `verify_provider_authority`
   (`org_admission_gate.rs:228`, called at `mesh_rpc.rs:1476`) →
   `NodeAuthorityConfig::self_verify_at`
   (`behavior/org_authority.rs:207`). This calls the provider's **own owner
   cert's** `is_valid_at_with_skew`, which runs `verify()`. **One Ed25519
   verify per call.** It runs *before* the throttle, so a throttled peer still
   costs this verify.
3. Rate limiter "throttle BEFORE the signature work" (`mesh_rpc.rs:1521-1527`).
4. `verify_org_admission` (`behavior/org_admission.rs:507`, called at
   `mesh_rpc.rs:1529`).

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
self-verify adds one. Re-counted at `b26285528`: unchanged, and the same for
unary and streaming openings (both go through `admit_protected_opening`).

**Relayed revocation material (not in the 4 / 5).** A protected REQUEST may
carry a second credential header, `net-org-revocations`
(`ORG_REVOCATIONS_HEADER`, `behavior/org_revocation_relay.rs:42`; at most
`MAX_RELAY_HEADER_BYTES` = 4 KiB and `MAX_RELAY_ITEMS` = 16 bundles,
`:46`, `:49`). `ingest_relayed_org_revocations` (`mesh_rpc.rs:1187`) verifies
each relayed bundle once per digest (`first_sighting`, `:548` in the relay
module): at most `MAX_INLINE_RELAY_APPLIES` = 2 inline (`mesh_rpc.rs:1166`),
and only when this node has a freshness policy for the bundle's org and its
material is stale; the rest go to a background task. So a call can cost up to
two extra bundle verifies, but only on a first sighting, never in the steady
state. That digest-keyed "already seen" set is the existing precedent for the
CC1 memo. This plan does not change it.

**Leaf (browser).** `leaf/src/org/admission.rs:421` is a byte-for-byte mirror
of the engine, called from `leaf/src/rpc_serve.rs:722`. The leaf has **no
per-call provider self-verify**: the host hands it `provider` and
`RevocationFacts` (`ServeAdmission`, `leaf/src/rpc_serve.rs:177`). So a leaf
provider runs 3 verifies same-org and 4 cross-org, and does not handle the
relay header. Leaf callers mint proofs at `leaf/src/rpc_stream.rs:1237` and
`:1259`. Core callers mint them in `sign_admission_proof`
(`mesh_rpc.rs:10154`; the `OrgCallProof::sign_for_call` call at `:10177`,
`OrgStreamCallProof::sign_for_stream_call` at `:10206`).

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
- **Unary calls** carry no session binding in the proof today. The gate
  already has one, though: both bridges take one atomic
  `peer_session_snapshot` (`mesh.rs:23313`, returning
  `(session_id, handshake_binding)`) of the session that carried the frame,
  and pass it as `SessionIdentity::establishment` (`mesh_rpc.rs:1746-1753`,
  WIRE-1). The leaf's `ServePeer::session_binding` is set for unary calls too
  (`leaf/src/rpc_serve.rs:165`). CC2's per-session table (I2) can key on that
  without any wire change.
- **Protected calls must arrive on a direct session**
  (`resolve_direct_caller`, `behavior/caller_identity.rs:71`). "Direct" means
  an end-to-end session with the caller, whatever path its packets take: a
  routed session that `connect_via` installed counts. A call another node
  forwards on its own session does not.
- **Session replacement (v0.48, NHS-02).** An unproven routed handshake can no
  longer replace a live session (the `0x0A03` session probe). A proven
  replacement is still a new handshake, so it still yields a new binding and
  an empty CC2 table (I2).
- **The channel peer's entity is authenticated per session** by the identity
  proof, whose transcript includes the 8-byte session id
  (`identity/proof.rs:230-260`).

### 1.6 Every place that names the admission header

A new header name must be added at every one of these sites, or it would leak
to handlers or break the digest:

| Site | Location |
|---|---|
| `is_org_credential_header` (handler strip; its callers are `cortex/rpc.rs:2058`, `:6906`, `:8097`, `:8818`) | `org_call.rs:137` |
| `org_request_digest` strip | `org_admission_gate.rs:61-77` |
| raw-needle strip (public services) | `mesh_rpc.rs:1139-1149` |
| provider extraction | `mesh_rpc.rs:1450-1455` |
| caller-side guards | `mesh_rpc.rs:9971`, `:9996` |
| leaf: digest strip | `leaf/src/org/digest.rs:59` |
| leaf: provider extraction | `leaf/src/rpc_serve.rs:677-682` |
| leaf: caller guard and header push | `leaf/src/rpc_stream.rs:1215`, `:1280` |

**Note (2026-12-16): two credential headers, two treatments.**
`is_org_credential_header` already names two headers: `net-org-admission` and
the revocation relay header `net-org-revocations`. Both are stripped before a
protected handler. Only `net-org-admission` is removed from
`org_request_digest`. The relay header is bound into the request digest, so the
caller signs it. `net-org-admission-ref` must be treated like
`net-org-admission` at every site above: stripped from the handler **and** from
the digest. The caller-side retry at `mesh_rpc.rs:9996`, which drops the relay
when the request no longer fits one packet, must drop the new name too.

### 1.7 Tests and CI that cover this path

- **Integration binaries:**
  - `org_ownership`, `org_admission_wire` (`ci.yml:1483-1484`)
  - `integration_nrpc_protected` (`:1724`)
  - `org_admission_gate`, `org_rpc_streaming` (`:1743-1744`)
  - `org_rpc_streaming` floor 51, name-pinned (`run_binary org_rpc_streaming 51`,
    `:2032`)
- **Unit filters:** the "Org + authority unit tests" step (`ci.yml:6930`) runs
  `test(/^adapter::net::behavior::org/)` and
  `test(/^adapter::net::org_admission_gate/)` as two separate
  `--no-tests=fail` invocations (`:6936`, `:6938`). That step has **no count
  floor**.
- **Count floors that do *not* cover this path.** The routing/org floors in
  `ci.yml` pin other modules: `MIN=275` (`:152`, the moved wire suite),
  `MIN=93` (`:271`, `org_routing_wiring_tests`), `MIN=24` (`:392`,
  `behavior::org_routing::`), `REG_MIN=62` / `STATE_MIN=41` (`:455-456`),
  `GATE_MIN=61` / `MESH_MIN=75` (`:700-701`, the **sensing** org gate
  `behavior::sensing::org_gate::tests` and
  `mesh::sensing_authority_witness_tests`), `MIN=21` (`:1011`,
  `behavior::capability_entry::`). None counts RPC admission witnesses. So
  "count floors unchanged or raised" (CC1) is a statement about
  `org_rpc_streaming` 51 and, if D10 brings the sensing gate in, about
  `GATE_MIN` / `MESH_MIN`.
- **Security binaries** run with `retries = 0` (`.config/nextest.toml:112-113`;
  the filter now also lists the sensing and `sensed_nrpc` binaries).
- **Cross-language streaming opening vectors**
  (`tests/cross_lang_org/streaming_opening_vectors.json`). Rosters for Node
  (`ci.yml:4149`), Python (`:4722`) and Go (`:5453`); the Go test is
  `go/org_streaming_opening_vectors_test.go`. These pin the inline proof bytes
  and must stay **unchanged**: the inline form is retained.
- **Fixture generator:** `sdk/examples/gen_org_error_fixtures.rs` writes both
  `error_vectors.json` (the `org:` error vocabulary) and
  `streaming_opening_vectors.json`. **Corrected 2026-12-16:** its CI
  `--check` step (`ci.yml:3404-3416`) is the *streaming-opening fixture
  authority*. It pins `== 130 rows, 0 failed` (`:3415`). The error-vocabulary
  drift guard is the `cargo test` in `sdk/src/org/tests_fixture.rs`.
  The wire carries only `CoarseAdmissionReason`
  (`Denied` / `NotSupported` / `Unavailable`, `org_admission.rs:269-289`).
- **Benchmark:** `benches/org_signature.rs` measures one isolated cert verify,
  issue, bundle verify and codec round trip. It does not measure a whole
  admission. `benches/org_admission.rs` still does not exist.

### 1.8 v0.48 org changes and where they touch this plan (added 2026-12-16)

None of these adds or removes a verification on the provider's per-call path.

- **Load spreading under `org.call`** (`OrgClient::select_spread`,
  `sdk/src/org/call.rs:1527`). For an unsensed call, the caller picks among
  the authorized, directly reachable providers by power of two choices
  (`p2c_spread_choice`, `:2165`) over its own outstanding org calls per
  provider (`MeshNode::org_call_in_flight`, `mesh.rs:20470`). This is
  caller-side selection, before the mint. **Effect on CC2:** a caller's calls to
  one capability now spread over several providers, so it pays the inline
  first call once per *(provider, session)*, not once per capability. CC2's
  caller state is already keyed that way (§2.3). Spreading reads only the
  outstanding-call signal and does not consider install state (decision D9).
- **An org-call provider needs a live session** (OLB-01, #1590, #1608;
  `sdk/src/org/call.rs:1845-1865`). A candidate is "direct" only when this node
  has a live session with it whose pin is that provider. A retained pin alone
  no longer selects it. This is also caller-side. It matches CC2: the caller
  only sends a by-reference proof on a live session it can name by binding.
- **Granted cross-org sensing (the `SENSE` right,
  `GrantRights::SENSE`, `behavior/org_grant.rs:142`).** This is a separate
  admission surface: `verify_granted_admission` in
  `behavior/sensing/org_gate.rs` admits a sensing *registration*, not an RPC
  call. It runs `is_valid_at_with_skew` (so `verify()`) on the same three
  credential types (membership `:824`, dispatcher `:837`, capability grant
  `:840`; same-org registrations verify the membership only, `:699`). It is not
  on the call path, but a node-wide memo keyed on exact bytes could serve it
  too (decision D10).
- **Delegated MCP invokes, `net-mcp-invoke-v2`** (DELEGATION-01, #1506;
  `adapters/mcp/src/wrap/delegation.rs:49`). This is a separate gate with its
  own headers (`net-delegation`, `net-delegation-sig`) that verifies a
  delegation chain and a per-invoke envelope signature. It is not the org
  admission path, does not touch `OrgCallProof`, and is out of scope here
  ("Not in this plan").
- **Org-scoped capability parts, slice 11** (#1619, merged after v0.48;
  added 2026-12-17). It is off the call path, but it adds two places that
  verify `OrgMembershipCert`s.
  - A member verifies the provider's inline owner certificate in every
    parts envelope it ingests (`verify_provider_membership`,
    `behavior/org_scoped_ingest.rs:718`, via `is_valid_at_with_skew`). The
    bytes are the same across all of one provider's envelopes, tens per era.
  - A provider verifies the asker's certificate sealed in every sealed
    repair (`SealedOrgRepair::open`, `behavior/org_scoped_parts.rs:265`).

  A node-wide memo keyed on exact bytes would cut the first to one verify
  per certificate (decision D10). Both carriers embed the 156-byte
  certificate at a fixed offset. Under composite signatures the `0x0C04`
  envelope cannot hold it; that is the signatures plan's HD10, which may
  reuse CC2/CC3-style carriage by digest.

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
    binding and the authenticated caller. On core that binding is the
    `SessionIdentity::establishment` the bridge already snapshots (§1.5). On
    the leaf it is `ServePeer::session_binding`.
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
  `org/cert.rs` / `org/grant.rs`. The leaf has no per-call self-verify (§1.3),
  so there the memo saves two or three verifies, not three or four.

**Effect:** per call, one Ed25519 verify (the call binding) instead of four or
five on core (three or four on the leaf). The extra work is three or four 32-byte hash lookups. The credential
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
- **The relay header shares the packet.** `net-org-revocations` (up to 4 KiB,
  16 bundles) rides the same single packet as the request and its proof. If the
  request no longer fits, the caller drops the relay and finalizes again
  without it (`mesh_rpc.rs:9987-10000`). Relayed bundles are signed too, so
  under PQ they grow along with the proof, and the relay will be dropped more
  often. This plan does not change that; it is noted so CC3 and the PQ
  signatures plan count both headers against the packet.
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
  `org_admission_gate` unit module, so they fall under the existing CI filters
  (`ci.yml:6936`, `:6938`). Those filters have no count floor (§1.7), so CC1
  should name-pin its eight witnesses in that step, as `org_rpc_streaming`
  does at `:2032`. Otherwise a renamed witness drops out without anyone
  noticing.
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
- **Fixtures:** if a new fine-grained `AdmissionDenied` variant (for
  example `CredentialNotInstalled`) changes the `gen_org_error_fixtures`
  output, regenerate it in the same commit. That means updating the
  error-vocabulary guard (`sdk/src/org/tests_fixture.rs`) and, if
  reference-form opening rows are added, the `== 130 rows` pin at
  `ci.yml:3415`.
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
| D9 | *(new 2026-12-16)* Should `org.call` load spreading (§1.8) prefer providers whose session already holds the caller's credentials? | No. Spreading stays credential-blind and keeps its outstanding-call signal. The cost is one inline call per (provider, session), paid once. Revisit only if CC0/CC2 metrics show the inline share stays high |
| D10 | *(new 2026-12-16)* Does the CC1 memo also serve the sensing org gate (`behavior/sensing/org_gate.rs`, same-org and granted `SENSE` registrations), which verifies the same credential types? *Input 2026-12-17 (#1619):* slice 11's parts-envelope ingest and sealed repair are two more such verifiers (§1.8). | Not in CC1. The memo's API is shared, so the gate can adopt it in a later slice under its own witnesses and the `GATE_MIN` / `MESH_MIN` floors (`ci.yml:700-701`). CC1 stays scoped to RPC admission |

## Not in this plan

- **Removing the per-call signature.** Replacing the call-binding signature
  with session-authenticated authorization would remove the remaining per-call
  composite signature under PQ, but it changes what the proof attests. It is
  evaluated, if at all, in
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md).
- **Caching admission decisions or floor results.**
- **Other signature gates.** The delegated MCP invoke gate
  (`net-mcp-invoke-v2`, `adapters/mcp/src/wrap/delegation.rs`) and the
  relayed-revocation ingest (§1.3) keep their own verification. The sensing
  org gate is D10.
- **Any change to the transcript, the inline proof format, or the replay
  guard.**
- **Cross-org floor distribution** (the §14 boundary).
- **Composite credential formats and the proof-cap increase.** Those belong to
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) and
  [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md).
