# Sensing Attestation Batching — Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Read at `master` `05c59f127`.

Part of the post-quantum plan set — umbrella:
[`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md). Siblings:
[`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md),
[`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md),
[`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md),
[`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md),
[`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md),
[`ENROLLMENT_PQ_HANDSHAKE_PLAN.md`](ENROLLMENT_PQ_HANDSHAKE_PLAN.md).

**Governing plan:** [`SENSING_INTEREST_COALESCING_PLAN.md`](SENSING_INTEREST_COALESCING_PLAN.md)
(SI). Where this plan and SI disagree, SI wins until the SI owner signs the
amendment in SB1. This plan changes no SI semantics (continuity, ordering,
relay rules); it changes only *how a beat's authorship is proven on the wire*.

---

## 0. The question, and the honest answer

Every readiness attestation (0x0C03) carries its own Ed25519 signature. An
origin signs one per (interest × branch) stream per beat, at a cadence of
≈ strictest-D/2 floored at 50 ms, and every hop verifies it once.

SI already asked whether to batch, measured it, and said no (SI lines 68-69,
1023-1031; non-goal at line 2207, "Signed-batch / hash-chain attestation
optimizations"). **This plan does not overturn that verdict for Ed25519.**
What changes the answer is the composite Ed25519 + ML-DSA-65 signature:

- With Ed25519, batching saves CPU only at origins carrying hundreds of
  streams. A Merkle inclusion path is *larger* than a 64-byte signature, so
  bandwidth gets worse. Not justified by default.
- With the hybrid signature, the per-beat signature is about 50× larger and
  roughly 15× slower to produce (estimates). An origin at the stream cap
  can't keep up on one core, and each attestation nearly fills its 4 KiB
  frame. Batching becomes **a prerequisite for PQ sensing attestations**.

So the recommendation is to build the mechanism behind a flag, leave it off
under Ed25519, and make it the gate for turning on hybrid attestations in
[`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md).

---

## 1. Findings (verified in this session)

**Wire object** (`src/adapter/net/behavior/sensing/wire.rs`)

- `ReadinessAttestation` (`:208`): eleven signed fields plus `signature:
  Signature64`, postcard-encoded, strict decode.
- `MAX_SENSING_FRAME_BYTES = 4096` (`:107`). Payloads over it are rejected
  before parsing (`:157`, `:164`).
- **What is signed:** Ed25519 over the 32-byte
  `blake3::derive_key("net.sensing.attestation.sig.v1", transcript)`
  (`:115`, `:355`). The transcript is hand-rolled and codec-independent
  (`:328`).
- **That digest doubles as the semantic fingerprint** (`semantic_attestation`,
  `:561`, `:578`). Seq-gate equivocation detection keys on exactly what the
  origin signed. Batching must keep the per-attestation digest unchanged so
  this keeps working.
- `sign_attestation` (`:456`) and `verify_attestation` (`:505`) are the only
  sign and verify entry points.
- `CapabilityId` has no explicit length cap. It is bounded only by the frame.

**Origin emission** (`src/adapter/net/mesh.rs`)

- `spawn_sensing_emitter_loop` (`:29564` doc). Each wake calls
  `collect_due(now, generation)` once (`:29648`). That returns **every** due
  beat, which is a natural batch boundary that costs no extra delay.
- **Today the beats are processed one by one.** Each is evaluated (user
  code, outside any lock), then enters its own commit section (`:29736`),
  then is signed (`:29746`), published locally, and fanned out (`:29855`).
- **The commit section is one registry-wide mutex.** `begin_commit`
  (`evaluator.rs:710`) takes `acquire_commit()` (`evaluator.rs:499`), then
  checks that the capability's registration is still the one evaluated
  under.
- **A CI-relevant witness pins that signing happens under that guard:**
  `the_production_commit_section_is_held_across_signing_and_publication`
  (`sdk/tests/sensing_provider.rs:641`, seam at `mesh.rs:29797-29811`).
  Because the mutex is registry-wide, one guard can cover a whole batch
  without any lock-ordering problem.
- **Schedules drift by stream.** `due_at = schedule_after(now, cadence)`
  (`emitter.rs:514`, `:150`). Streams registered at different moments stay
  out of phase, so how many beats fall due together is unmeasured.
- **Live streams are capped at 1024 per origin** (`MAX_LIVE_SENSING_STREAMS`,
  `emitter.rs:128`).
- **Refusal beats are signed inline on the dispatch path**
  (`send_sensing_refusal_beat`, `mesh.rs:42271-42278`). They are rare by
  construction.

**Delivery and intake**

- **One datagram and one spawned task per (frame, target):**
  `spawn_sensing_frame_send` (`mesh.rs:9954`).
- **The continuity flag rides the hop-authored stream id:** 0x0C03 means
  bearing, `SENSING_PROVISIONAL_STREAM = 0x0001_0C03` means provisional
  (`mesh.rs:34150-34176`). Every event in a packet shares that stream id.
- **Intake path:** `handle_sensing_attestation_frame` (`mesh.rs:41610`)
  decodes the frame, drops unsolicited ones *before* verifying, looks up the
  origin's pinned `EntityId`, verifies (`:41668`), then runs the audience and
  org-watch admission checks and the seq gate.
- **Verification happens at every hop**, relays included.
- **Relays never alter bytes.** They keep a latest-per-key cache, down-sample
  per downstream, and re-send the cached latest on every registration as
  anti-entropy (SI §4.4, lines 672-710). **So a relay must be able to re-send
  one cached attestation on its own, later, without any re-signing.**
- **The browser leaf has no sensing arm.** 0x0C03 is in its "must NOT have a
  leaf arm" list (`leaf/src/dispatch.rs:336`).

**Subprotocol ids:** 0x0C00–0x0C04 are allocated (0x0C04 is the scoped
announcement, `behavior/broadcast.rs:44`). **0x0C05 and 0x0C06 are free; 0x0C05 is claimed by [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md), so this plan takes 0x0C06.** New ids must
also join `CONTROL_SUBPROTOCOL_STREAM_IDS` (`mesh.rs:1981`) and
`docs/SUBPROTOCOLS.md`.

**Measured baseline** (SI line 1023, criterion medians, Apple Silicon):

| Operation | Time |
|---|---|
| sign | 13.3 µs |
| verify | 41.2 µs |
| encode + decode | 0.94 µs |

**CI gates that touch this code**

- Org intake gate floors at `ci.yml:688-689`:
  - `GATE_MIN=61` (`sensing::org_gate::tests`)
  - `MESH_MIN=75` (`mesh::sensing_authority_witness_tests`)
- The `Sensing` step pins 16 integration binaries (`ci.yml:1650-1669`).
- These run with `retries = 0` (`.config/nextest.toml:107-112`):
  - `sensing_org_coalesced`, `sensing_coalesced`
  - `sensing_provider`, `sensing_consumer`
  - the org sensing suites

## 2. Cost model (estimates unless marked measured)

Assumptions:

- **Hybrid sign** ≈ 215 µs (13.3 measured + ~200 for ML-DSA-65, range
  115–315). **Hybrid verify** ≈ 115 µs (range 90–140).
- **Attestation size:** about 173 B under postcard with a 14-byte capability
  id. That is my hand count from the codec; SB0 measures it. The hybrid
  signature field is 3,373 B plus a length prefix.
- **Per-packet overhead:** 84 B (68 B header + 16 B tag).

**Origin signing at the floor (20 beats/s per stream)**

| | Ed25519 (measured) | Hybrid (est.) | Batched, hybrid (est.) |
|---|---|---|---|
| Per stream | 0.27 ms/s | 4.3 ms/s | ≈ 4.3 ms/s ÷ beats per batch |
| Streams per core | ≈ 3,750 | ≈ 230 | bounded by evaluators, not signing |
| Origin at the 1024 cap | **≈ 27% of a core** | **≈ 4.4 cores** (2.4–6.5) | ≈ 4.3 ms/s per co-due group |

**Verification per hop**

| | Ed25519 (measured) | Hybrid (est.) | Batched |
|---|---|---|---|
| Per stream | 0.82 ms/s | 2.3 ms/s | one verify per root per hop, plus ≈ log₂n BLAKE3 compressions per leaf |
| Streams per core | ≈ 1,215 | ≈ 435 | — |

**Bandwidth per stream per hop at 20/s**

| Form | Bytes per beat on the wire | Per stream |
|---|---|---|
| Ed25519 single (today) | ≈ 257 | **≈ 5.1 KB/s** (signature share 1.3 KB/s) |
| Hybrid single | ≈ 3,560 | **≈ 71 KB/s** |
| Hybrid batched (n = 64, k = 16 leaves per packet) | ≈ 570 | **≈ 11 KB/s** |
| Ed25519 batched (n = 64, k = 16) | ≈ 360 | ≈ 7.2 KB/s (**worse** than today) |

**Inclusion path size** (32 B × ⌈log₂n⌉):

| n | path size |
|---|---|
| 2 | 32 B |
| 8 | 96 B |
| 64 | 192 B |
| 1024 | 320 B |

Compare 64 B for an Ed25519 signature and 3,373 B for the hybrid one.

**Frame cap.** A hybrid single attestation is about 3.5 KB. It fits the 4 KiB
frame only while the capability id stays under about 600 B. Since ids have no
explicit cap today, some legal ids would become unencodable. The batch *root*
(≈ 3.45 KB) fits. Leaves are small.

**What would justify batching**

- **Ed25519:** origins that actually run hundreds of co-due streams. SB0's
  beats-per-wake histogram answers whether any do. Without that evidence,
  SI's verdict stands.
- **Hybrid:** always. One origin at the cap needs several cores without
  batching. The batching gate is a precondition for flipping hybrid
  attestations on.

## 3. Design

### 3.1 Shape

**One signature per origin per emitter wake**, over a Merkle tree of the
beats committed in that wake. Each stream's attestation travels as a *leaf*
with its own inclusion path. Each path refers to a signed *root*.

- **Leaves are the existing transcript digests.** The 32-byte value the
  single form signs today becomes the leaf input. Semantic fingerprints,
  seq-gate equivocation detection and `semantic_attestation` are unchanged.
- **Leaves are salted.**
  `leaf = BLAKE3-derive_key("net.sensing.batch.leaf.v1", salt₁₆ ‖ transcript_digest)`.
  The salt is fresh per leaf and carried in the leaf frame.
  - Without it, a downstream sees sibling hashes for streams it didn't
    subscribe to.
  - For low-entropy transcripts (a NotReady beat with no `estimated_start`),
    anyone who could guess the interest digest could confirm a guess.
  - The salt costs 16 B per leaf (decision D3).
- **Interior nodes are domain-separated:**
  `node = derive_key("net.sensing.batch.node.v1", left ‖ right)`. Separate
  leaf and node contexts close the second-preimage confusion between them.
  An odd node is promoted, not duplicated, so two leaf sets can't produce the
  same root.
- **The root header is what gets signed:**
  - signed message: `derive_key("net.sensing.attestation.batch.sig.v1",
    origin ‖ origin_incarnation ‖ leaf_count ‖ root)`
  - the signature is produced through the shared `sig` layer from agility
    phase B0, so the same code path serves Ed25519 now and the composite
    later.
  - The context differs from the single form's, so a batch signature can
    never verify as a single attestation or the reverse.
- **n = 1 uses the existing single 0x0C03 form, unchanged.** That covers
  refusals, status-edge pokes and lone due beats. A batch frame with
  `leaf_count < 2` is malformed.

### 3.2 Wire

**One new subprotocol, 0x0C06** (`SensingBatchFrame`), with two variants:

```text
Root { origin u64, origin_incarnation, leaf_count u16, root [32], signature }
Leaf { body: UnsignedAttestation fields, salt [16], leaf_index u16,
       path: Vec<[32]>, root_ref [32] }   // root_ref = BLAKE3 of the Root frame bytes
```

**Why one subprotocol and not two:** every event in a packet shares the
header's subprotocol id, and the self-contained-packet rule below needs roots
and leaves in the same packet.

**Self-contained packets.** Every datagram that carries `Leaf` events also
carries the `Root` events they reference.

- No receiver state is needed to verify a packet.
- There is no ordering hazard.
- Loss stays per packet: soft state, same as today.

**Packing.**

- A packet holds as many leaves for one downstream as fit in
  `MAX_PAYLOAD_SIZE` (8108 B). Overflow goes into another packet that repeats
  the root.
- Under the hybrid signature that is about 25 leaves per packet (estimate).
- Bearing and provisional leaves go in separate packets, because the
  continuity flag is the packet's stream id (bearing 0x0C06, provisional
  `0x0001_0C06`).

**Caps.** New `MAX_SENSING_BATCH_FRAME_BYTES`, separate from the 0x0C03 cap.
Strict postcard, trailing bytes rejected, `leaf_count ≤
MAX_LIVE_SENSING_STREAMS`, path length equal to ⌈log₂ leaf_count⌉.

### 3.3 Origin

- After evaluating every beat from one `collect_due`, take
  **`acquire_commit()` once** through a new `begin_batch_commit`.
  - Under that single guard: drop each member whose registration is no
    longer current (exactly today's per-beat test), build the tree, sign the
    root once, and do every member's local publication (`latest` + consumer
    cell).
  - Then release, and fan out.
- Signing therefore stays inside the commit section. The witness at
  `sensing_provider.rs:641` stays green **unmodified**, and SB3 adds a batch
  twin.
- **Evaluation deadline.** Today beat 1 goes out before beat 2's evaluator
  runs. Batched, beat 1 waits for the batch. Evaluators may block, so the
  batch closes at a deadline: a fraction of the smallest promised cadence in
  the wake, 25 ms by default against the 50 ms floor (decision D4).
  - Beats whose evaluator hasn't finished by then go out in the next batch,
    or as singles.
  - No beat may leave later than its due time plus the deadline. Continuity
    (k = 3 × cadence) absorbs that comfortably.
- **Optional phase alignment** (decision D5). Snap `due_at` *earlier* (never
  later) to a grid such as floor/5 = 10 ms, so streams fall due together.
  - It only ever emits sooner than promised, so the signed
    `promised_cadence` still holds.
  - Cost: up to about 25% more beats on 50 ms streams.
  - Off unless SB0 shows batches are too small without it.

### 3.4 Intake and relay

- **Split `handle_sensing_attestation_frame` into two parts:**
  - *authenticate:* the single or batch verify;
  - *admit:* everything after line 41668 — audience and org-watch checks,
    tagged-field validation, epoch, refusal reaction, seq gate, store.
- **Both wire forms feed the same admit step.** No org or authority check is
  duplicated or skipped.
- **The unsolicited-drop check runs before any verification, as today.** A
  packet whose leaves are all unsolicited costs no signature check.
- **Verified-root cache.** A bounded LRU keyed by (origin, root_ref).
  - Entries are inserted **only after** the signature verifies.
  - Entries expire after one continuity window.
  - A cache hit costs only the path check.
- **Failure isolation:**
  - A bad leaf (wrong path, wrong index, tampered body) fails that leaf
    alone and counts as `protocol_invalid`.
  - A bad root signature fails that root's leaves in that packet. That is
    the same blast radius as one bad signature today: an origin-authored
    object failing to verify means forgery or corruption.
  - A valid root never vouches for a leaf that doesn't hash to it.
- **The relay latest-cache stores leaf + root together** (roots shared by
  reference), so a down-sampled or anti-entropy re-send is a self-contained
  packet with the same bytes the origin produced. SI §4.4 ("suppress or
  delay, never alter") holds.

### 3.5 Mixed versions

**New capability tag** `net.sensing.batched_attestation@1`, the same pattern
as `net.stream.fragment_reassembly@1`.

- Origins and relays send 0x0C06 only to peers advertising it.
- **A relay holding a batched leaf for a downstream without the tag can't
  convert it.** Re-signing would break "never alter". So that downstream
  receives nothing for that beat. Its continuity expires to Unknown, never to
  a false Ready. This is counted as `batched_undeliverable`.
- **This is why the feature is config-gated and off by default**
  (`sensing_batched_attestations = false`). Operators enable it once the
  sensing audience runs the new version, the same way the plane itself
  shipped dark (`enable_sensing_coalescing`).
- **An alternative to weigh in review (decision D6):** downstreams declare
  support in their interest registration, so origins batch only toward
  capable paths. 0x0C02 is a strict frozen codec, so that is a wire change of
  its own.

## 4. Phases

**SB0 — measure first (no behaviour change)**

- `benches/sensing_signature.rs`:
  - report the encoded attestation size;
  - add an origin-at-cap scenario (1024 streams) and a relay-verify
    scenario;
  - add tree build and path verify for n ∈ {2, 8, 64, 1024}.
- Production diagnostics: a `beats_per_wake` histogram on the emitter, and
  per-hop verify counts. That shows real co-due batch sizes and whether any
  deployment is near the Ed25519 justification line.
- Re-run with the composite signer once
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) has a
  prototype, replacing the hybrid estimates above.

**SB1 — governing-plan amendment (SI owner sign-off)**

- Lift SI's non-goal for signed batches *conditionally*: "required before
  hybrid attestations; optional under Ed25519".
- Freeze:
  - the leaf, node and root constructions;
  - the salt decision;
  - the 0x0C06 allocation;
  - the deadline and alignment defaults.
- Add the 0x0C06 row to `docs/SUBPROTOCOLS.md`.

**SB2 — wire layer (`sensing::batch`, pure, no I/O)**

- Tree build, `sign_batch`, `verify_root`, `verify_inclusion`, and the
  frame codecs with caps.
- Unit tests:
  - per-field tamper of body, salt, index, count, path and root_ref;
  - odd-sized trees; leaf/node domain confusion;
  - `leaf_count < 2` rejected; oversize rejected;
  - a batch signature never verifies as a single attestation, and the
    reverse;
  - fingerprint equality between the batched and single forms of the same
    transcript.
- Rust-only golden vectors under `tests/cross_lang_sensing/` that pin the
  encodings.

**SB3 — origin emission (behind the flag)**

- `begin_batch_commit`, the deadline, per-downstream packing, and optional
  alignment.
- The existing witness stays unmodified. Add
  `the_batch_commit_section_is_held_across_signing_and_publication`.
- Refusal and status-edge single beats stay on 0x0C03.

**SB4 — intake and relay**

- Split authenticate/admit, the 0x0C06 dispatch arm, the verified-root
  cache, leaf+root relay cache, tag-gated forwarding and counters.
- New witnesses in `mesh::sensing_authority_witness_tests`:
  - an unsolicited batch is dropped before verify;
  - a bad root drops only its own leaves;
  - a bad leaf is isolated;
  - the audience check applies to batched leaves;
  - org-watch admission is identical for both forms.
- **Raise `MESH_MIN` by the number added. Never lower `GATE_MIN` /
  `MESH_MIN`.**
- Add 0x0C06 to `CONTROL_SUBPROTOCOL_STREAM_IDS` and to the leaf's
  "no leaf arm" list (`leaf/src/dispatch.rs:336`).

**SB5 — integration and CI**

- New `tests/sensing_batched_attestation.rs`, pinned in the `ci.yml`
  `Sensing` step under the feature set its `#![cfg]` needs, and added to the
  nextest `retries = 0` override (real loopback UDP, security-relevant).
- Scenarios:
  - origin → relay → two consumers with disjoint stream subsets, each
    verifying only its own leaves;
  - anti-entropy re-send after registration;
  - provisional vs bearing packing;
  - an old (tagless) downstream expires to Unknown;
  - the flag off means byte-identical behaviour to today.
- The existing 16 sensing binaries and the `retries = 0` suites pass
  unmodified.

**SB6 — decide the default**

- Before/after benchmarks with Ed25519, and with the composite once it
  exists.
- Ed25519 default stays off unless SB0 data shows origins near the line.
- The hybrid enablement in
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) requires
  this flag to be on.

## 5. Done means

- **Flag off:** behaviour and bytes are identical to today, and every
  existing sensing test, witness and floor passes unmodified.
- **Flag on (Ed25519):**
  - one signature per origin wake;
  - each consumer verifies only its own leaves;
  - relays re-send cached leaves as self-contained packets without
    altering bytes;
  - one bad leaf or root affects only what it covers;
  - an old downstream degrades to Unknown, never a false Ready.
- **Measured:** encoded sizes, the beats-per-wake distribution, and origin
  and relay CPU, before and after, recorded in SI's as-built notes.
- **Hybrid enablement is blocked on this flag,** and the hybrid numbers
  have been re-measured.

## 6. Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| D1 | Amend SI's non-goal for signed batches | Yes, conditionally: required for hybrid attestations, optional under Ed25519. |
| D2 | Default under Ed25519 | Off, unless SB0 shows origins with hundreds of co-due streams. |
| D3 | Salted leaves (+16 B/leaf) | Yes. It hides sibling streams' transcripts from downstreams that didn't subscribe to them. |
| D4 | Batch evaluation deadline | 25 ms against the 50 ms floor (half the smallest cadence in the wake). Late beats go in the next batch or as singles. |
| D5 | Phase alignment of due times | Off by default. Enable (snap earlier to floor/5) only if SB0 shows batches too small. |
| D6 | Mixed-version model | Config flag + per-peer capability tag + fail-safe drop. Interest-frame negotiation deferred, since it changes the frozen 0x0C02 codec. |
| D7 | Subprotocol id | 0x0C06 for both variants. Provisional stream `0x0001_0C06`. |
| D8 | Hybrid single-form frame cap | Raise the 0x0C03 cap with the hybrid single form, or cap `CapabilityId` explicitly, decided with [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md). Recommend an explicit id cap (≤ 256 B). |

## 7. Not in this plan

- **Hash chains, or signing across origins.** Batches are one origin's beats
  from one wake.
- **Aggregate signatures (BLS etc.).** They are not post-quantum, and they
  add a new primitive.
- **Relay re-signing or re-packing that changes bytes.** It is forbidden by
  SI §4.4.
- **Evidence-age / freshness guarantees.** SI keeps these as a named
  follow-up. Batching neither adds nor removes them.
- **The composite signature itself, and how origin keys are resolved under
  PQ identities.** Those are
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) and
  [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md).
- **Language bindings.** No binding parses attestations today.
