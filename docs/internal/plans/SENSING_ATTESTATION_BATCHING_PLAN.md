# Sensing Attestation Batching — Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.

**Update, 2026-12-25:** a simpler form shipped for Ed25519 with
[`GPU_FEDERATION_LIVE_LOAD_PLAN.md`](GPU_FEDERATION_LIVE_LOAD_PLAN.md). Beats
for the same downstreams share one 0x0C03 frame of up to 16 entries and one
signature over the list of their digests. A hop that forwards one alone sends
the other digests with it. There is no tree, salt or new subprotocol, and §1's
frame layout is out of date. What is left here is the post-quantum case.

Written at `master` `05c59f127` (2026-12-04); re-read and updated at `b26285528` (v0.48.0) on 2026-12-16; code references
refreshed at `a49b58e3a` on 2026-12-17.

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

## 1. Findings (verified 2026-12-04; re-verified at `b26285528` on 2026-12-16)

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
- `CapabilityId` (`identity.rs:160`) has no explicit length cap. It is
  bounded only by the frame.
- **There are exactly two signers and one verifier.**
  `sign_attestation` is called from the emitter (`mesh.rs:30623`) and the
  refusal path (`mesh.rs:43668`); `verify_attestation` only from intake
  (`mesh.rs:43058`). The v0.48 additions below (org sensing leader,
  coalesced watch, granted SENSE) added none.

**Origin emission** (`src/adapter/net/mesh.rs`)

- `spawn_sensing_emitter_loop` (`:30418` doc, `:30441` fn). Each wake calls
  `collect_due(now, generation)` once (`:30502`). That returns **every** due
  beat, which is a natural batch boundary that costs no extra delay.
- **Today the beats are processed one by one.** Each is evaluated (user
  code, outside any lock), then enters its own commit section (`:30569`
  comment, `:30588`), then is signed (`:30599`), published locally, and
  fanned out (`:30711-30724`).
- **Local publication also feeds the org sensing leader** (released in
  v0.48; the code was already in the tree at `05c59f127`, but this draft did
  not cover it). When
  the node holds a `Leader` downstream row for the branch (a co-located
  sensing leader that resolved this node as a provider), the signed beat is
  inserted into the `latest` cache inside the commit section (`:30616`)
  and, after the section, handed to the leader relay
  (`:30677-30703`), whose fan-out re-sends those identical signed bytes
  (`dispatch_sensing_leader_deliveries`, `mesh.rs:7467`). That is a relay
  re-send, not a new signer (see "Delivery and intake").
- **The commit section is one registry-wide mutex.** `begin_commit`
  (`evaluator.rs:710`) takes `acquire_commit()` (`evaluator.rs:499`), then
  checks that the capability's registration is still the one evaluated
  under.
- **A CI-relevant witness pins that signing happens under that guard:**
  `the_production_commit_section_is_held_across_signing_and_publication`
  (`sdk/tests/sensing_provider.rs:641`, seam at `mesh.rs:30676-30693`).
  Because the mutex is registry-wide, one guard can cover a whole batch
  without any lock-ordering problem. The frozen lock order inside the
  section is `commit_mu → sensing_local_projection_mu →
  sensing_interest_table → sensing_observations` (comment at `:30657`),
  which a batch commit keeps by taking `commit_mu` once, outermost.
- **Schedules drift by stream.** `due_at = schedule_after(now, cadence)`
  (`emitter.rs:524`, `:154`). Streams registered at different moments stay
  out of phase, so how many beats fall due together is unmeasured.
- **Live streams are capped at 1024 per origin** (`MAX_LIVE_SENSING_STREAMS`,
  `emitter.rs:132`).
- **Refusal beats are signed inline on the dispatch path**
  (`send_sensing_refusal_beat`, `mesh.rs:43663-43670`). They are rare by
  construction. The function returns the signed bytes so a co-located
  leader can forward the same refusal verbatim
  (`apply_sensing_leader_refusal`).

**Delivery and intake**

- **One datagram and one spawned task per (frame, target):**
  `spawn_sensing_frame_send` (`mesh.rs:10476`), which builds the packet
  (`build_sensing_frame_datagram`, `mesh.rs:8497`, one event per packet)
  and spawns the send.
- **The continuity flag rides the hop-authored stream id:** 0x0C03 means
  bearing, `SENSING_PROVISIONAL_STREAM = 0x0001_0C03` (`wire.rs:101`) means
  provisional (`mesh.rs:35473-35494`); any other stream id is dropped as
  protocol-invalid. Every event in a packet shares that stream id.
- **Intake path:** `handle_sensing_attestation_frame` (`mesh.rs:43000`,
  pipeline doc at `:42955`) decodes the frame, drops unsolicited ones
  *before* verifying, looks up the origin's pinned `EntityId`, verifies
  (`:43058`), then runs the audience and org-watch admission checks
  (`org_watch_admits_signer`, `mesh.rs:44706`) and the seq gate.
- **Verification happens at every hop**, relays included.
- **Relays never alter bytes.** They keep a latest-per-key cache
  (`latest: HashMap<ProviderInterestKey, ReadinessAttestation>`,
  `mesh.rs:7683`), down-sample per downstream, and re-send the cached latest
  on every registration as anti-entropy (SI §4.4, lines 672-710). **So a
  relay must be able to re-send one cached attestation on its own, later,
  without any re-signing.** Three sites re-encode from that cache today:
  the per-downstream due flush in the sweep (`mesh.rs:37779`), the
  warm-start re-send to a newly created downstream row
  (`mesh.rs:42707`, on the provisional stream), and the leader fan-out
  (`dispatch_sensing_leader_deliveries`, `mesh.rs:7467`, encode at `:7504`).
- **The v0.48 org sensing leader is a relay, not a signer.**
  `MeshNode::register_org_capability_interest` (`mesh.rs:21064`) registers a
  provider-free org interest with the scope's elected leader, which resolves
  providers against its own discovery, senses them and "fans the signed
  proofs back" (release notes). The leader role (`SensingLeader`,
  `behavior/sensing/rendezvous.rs`) is a `SensingRelay` plus candidate
  resolution: the provider remains the only signer, the leader verifies on
  intake like any hop, and its fan-out resolves the identical signed bytes
  from `latest`, matched on (incarnation, seq) (doc at `mesh.rs:7459-7464`, match at
  `:7483-7493`). The
  coalesced watch (`SensingQuery::coalesced`, `sdk/src/sensing/consumer.rs:306`)
  rides that same leader. Granted cross-org sensing (the `SENSE` right) is
  an admission rule on the 0x0C02 registration (variant 5,
  `frames.rs:239`, direct-only, never relayed), not a new attestation
  frame. **So the leader path adds no new signer and no new
  attestation-carrying frame; it adds a fourth relay re-send site, which
  §3.4 must cover.**
- **The browser leaf has no sensing arm.** Still true at v0.48: 0x0C03 is in
  its "must NOT have a leaf arm" list (`leaf/src/dispatch.rs:361`; the
  dispatch table is `Subprotocol::from_wire`, `:95`, whose only `0x0C`
  arms are `0x0C00`, `0x0C05` and `0x0C06`).

**Subprotocol ids:** **Updated 2026-12-16.** `0x0C00`–`0x0C06` are all
allocated now. `0x0C04` is the scoped announcement
(`behavior/broadcast.rs:44`); `0x0C05` and `0x0C06` are capability
announcement *parts* and part *repair* (`SUBPROTOCOL_CAPABILITY_PART` /
`SUBPROTOCOL_CAPABILITY_REPAIR`, `wire/src/cap_part/mod.rs:72`, `:75`),
shipped on by default in v0.48 (PR #1615). This draft originally took
`0x0C06`; that id is gone. **`0x0C07` is the next free id in the `0x0C`
family, so this plan now takes `0x0C07`** (provisional stream
`0x0001_0C07`). Verified free: it is absent from
`CONTROL_SUBPROTOCOL_STREAM_IDS` (`mesh.rs:2174`, which already lists
`0x0C00`–`0x0C06`), from `net/crates/net/docs/SUBPROTOCOLS.md` (which lists
`0x0C00` and `0x0C04`–`0x0C06`, and still not `0x0C01`–`0x0C03`), from the leaf
dispatch table, and from the tree. A new id must also join
`CONTROL_SUBPROTOCOL_STREAM_IDS`, `SUBPROTOCOLS.md`, and the leaf's "must NOT
have a leaf arm" list.

**Precedent: the capability parts plane** (`0x0C05`,
[`CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`](CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md)).
It is the tree's first plane where one emission becomes many independently
signed datagrams: every part (≤ 1,144 B, in a ≤ 1,232-byte datagram so no IP
fragmentation is needed) carries its own Ed25519 signature over
`"net.cap.part.v1" ‖ part[1..end−64]`, is verified on arrival, and is never
trusted on the strength of another part. It is deliberately Merkle-free: the
design rejected a signed head over a content-addressed body (its
alternative B) as deferred trust. Under Ed25519 that is the same trade this
plan's §0 accepts for sensing (one signature per object is cheap). Under
the composite signature it is not: a ~3,373-byte signature does not fit a
1,144-byte part, and the reworked
[`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md)
carries owner decision CA-D1 between larger PQ parts (its option (a)) and a
signed per-revision root with an inclusion path in each part (option (b)).
If CA-D1 picks (b), it should reuse this plan's leaf/node/root construction
(§3.1) rather than define a second Merkle tree (decision D9). Only the
construction transfers: this plan's self-contained-packet rule (§3.2) works
because a sensing root fits beside its leaves in one ≤ 8108-byte packet,
whereas a composite root cannot fit a 1,144-byte part, which is why (b)
relaxes "verified on arrival" there. This plan does not redesign parts.

**Measured baseline** (SI line 1023, criterion medians, Apple Silicon):

| Operation | Time |
|---|---|
| sign | 13.3 µs |
| verify | 41.2 µs |
| encode + decode | 0.94 µs |

**CI gates that touch this code**

- Org intake gate floors in the "Selector-target org intake witnesses" step
  (`ci.yml:694`), at `ci.yml:700-701` (values unchanged since 2026-12-04):
  - `GATE_MIN=61` (`sensing::org_gate::tests`)
  - `MESH_MIN=75` (`mesh::sensing_authority_witness_tests`)
- The `Sensing` step pins 16 integration binaries (`ci.yml:1819-1838`;
  header comment from `:1806`; same 16 as at `05c59f127`). Many further `Sensing — …` steps
  (org lease wire, exact projection/composition, coalesced consumer watch,
  …) exist beside it.
- These run with `retries = 0` (`.config/nextest.toml:111-113`, rationale
  comments above it):
  - `sensing_org_coalesced`, `sensing_coalesced`
  - `sensing_provider`, `sensing_consumer`, `sensed_nrpc`
  - the org sensing suites (`sensing_org_lease_wire`,
    `sensing_org_exact_projection`, `sensing_org_exact_seam`,
    `sensing_org_three_node`, `org_exact_sensing`)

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

**One new subprotocol, 0x0C07** (`SensingBatchFrame`), with two variants
(this draft said 0x0C06, which v0.48 gave to capability part repair):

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
  `MAX_PAYLOAD_SIZE` (8108 B, `wire/src/protocol.rs:36`). Overflow goes into
  another packet that repeats the root.
- Under the hybrid signature that is about 25 leaves per packet (estimate).
- Bearing and provisional leaves go in separate packets, because the
  continuity flag is the packet's stream id (bearing 0x0C07, provisional
  `0x0001_0C07`).
- **Datagram size (added 2026-12-16, decision D10).** A 0x0C03 frame may
  already be up to 4 KiB in one datagram (typically ≈ 257 B), so sensing
  already permits datagrams that need IP fragmentation above the path MTU;
  the 8108-byte packing above leans on that harder. The capability parts
  plane chose the opposite: datagrams of at most 1,232 B so announcements
  never need IP fragmentation. Under Ed25519 a
  1,232-byte budget still fits a root and a few leaves; under the hybrid
  signature the root alone (≈ 3.45 KB) cannot fit, so a PQ batch needs
  fragmentation-tolerant datagrams whatever this plan picks. Note that the
  Linux batched-ingress socket sets `IP_PMTUDISC_DO`
  (`src/adapter/net/linux.rs:537-538`), so a datagram over the path MTU may
  fail to send rather than fragment; today's large sensing frames share
  that exposure, and the capability plan's CA0 is set to test it.
  Recommendation:
  keep `MAX_PAYLOAD_SIZE` packing (sensing's existing behaviour), and record
  the trade so the owner can choose the parts precedent instead.

**Caps.** New `MAX_SENSING_BATCH_FRAME_BYTES`, separate from the 0x0C03 cap.
Strict postcard, trailing bytes rejected, `leaf_count ≤
MAX_LIVE_SENSING_STREAMS`, path length equal to ⌈log₂ leaf_count⌉.

### 3.3 Origin

- After evaluating every beat from one `collect_due`, take
  **`acquire_commit()` once** through a new `begin_batch_commit`.
  - Under that single guard: drop each member whose registration is no
    longer current (exactly today's per-beat test), build the tree, sign the
    root once, and do every member's local publication (`latest` + consumer
    cell, including the `latest` insert that a `Leader` row needs today).
  - Then release, and fan out, including the hand-off of `Leader`-row
    members to the co-located leader relay.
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
  - *admit:* everything after the verify at `mesh.rs:43058` — audience and
    org-watch checks, tagged-field validation, seq gate, epoch, refusal
    reaction, store.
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
  - All four re-send sites from §1 change together: the sweep's due flush,
    the warm-start re-send, the leader fan-out
    (`dispatch_sensing_leader_deliveries`), and the origin's own `Leader`-row
    hand-off. Each must send leaf + root as one packet on 0x0C07, or nothing
    to a tagless downstream (§3.5). The leader fan-out's (incarnation, seq)
    match against `latest` keeps working, because the leaf carries the full
    unsigned body.
  - **The org sensing leader is the case that makes this matter** (added
    2026-12-16). It fans one provider's beats to many consumers, and a
    coalesced `Top(k)` watch receives several providers' beats through it,
    so one leader-to-consumer packet can carry leaves under several roots
    from different origins. The self-contained-packet rule already allows
    that (every referenced root rides in the packet); SB5 must exercise it.
  - Refusal bytes forwarded verbatim by a co-located leader
    (`apply_sensing_leader_refusal`) stay single-form 0x0C03, since refusals
    are never batched.

### 3.5 Mixed versions

**New capability tag** `net.sensing.batched_attestation@1`, the same pattern
as `net.stream.fragment_reassembly@1`.

- Origins and relays send 0x0C07 only to peers advertising it.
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
  - the 0x0C07 allocation (0x0C06 went to capability part repair in
    v0.48);
  - the deadline and alignment defaults.
- Add the 0x0C07 row to `net/crates/net/docs/SUBPROTOCOLS.md` (there is no
  root `docs/SUBPROTOCOLS.md`). That table still lacks `0x0C01`–`0x0C03`;
  adding them in the same edit is cheap and keeps the `0x0C` block readable.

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
  encodings. **Updated 2026-12-16:** that directory now exists and holds
  `error_vectors.json`, rendered by the Rust SDK (`sdk/src/sensing/class.rs`)
  and read by the Node and Python sensing tests and the Go/C shim
  (`bindings/go/org-ffi/src/sensing.rs`) for v0.48 cross-language error
  parity. Put the batch vectors in a separate
  file that only Rust reads, since no binding encodes attestations (§7).

**SB3 — origin emission (behind the flag)**

- `begin_batch_commit`, the deadline, per-downstream packing, and optional
  alignment.
- The existing witness stays unmodified. Add
  `the_batch_commit_section_is_held_across_signing_and_publication`.
- Refusal and status-edge single beats stay on 0x0C03.

**SB4 — intake and relay**

- Split authenticate/admit, the 0x0C07 dispatch arm (beside the 0x0C03 arm,
  `mesh.rs:35462`, with the same dark-plane and bearing/provisional
  stream-id handling), the verified-root cache, leaf+root relay cache across
  all four re-send sites (§3.4), tag-gated forwarding and counters.
- New witnesses in `mesh::sensing_authority_witness_tests`:
  - an unsolicited batch is dropped before verify;
  - a bad root drops only its own leaves;
  - a bad leaf is isolated;
  - the audience check applies to batched leaves;
  - org-watch admission is identical for both forms;
  - the leader fan-out re-sends leaf + root byte-identically, and sends
    nothing to a tagless consumer row.
- **Raise `MESH_MIN` (now 75, `ci.yml:701`) by the number added. Never lower
  `GATE_MIN` / `MESH_MIN`.**
- Add 0x0C07 to `CONTROL_SUBPROTOCOL_STREAM_IDS` (`mesh.rs:2174`) and to the
  leaf's "must NOT have a leaf arm" list (`leaf/src/dispatch.rs:361`). Like
  0x0C02/0x0C03, it stays out of the receive-side accounting list
  (`accounts_inbound_subprotocol`, `mesh.rs:36734`): sensing frames are
  unacked soft state.

**SB5 — integration and CI**

- New `tests/sensing_batched_attestation.rs`, pinned in the `ci.yml`
  `Sensing` step under the feature set its `#![cfg]` needs, and added to the
  nextest `retries = 0` override (real loopback UDP, security-relevant).
- Scenarios:
  - origin → relay → two consumers with disjoint stream subsets, each
    verifying only its own leaves;
  - anti-entropy re-send after registration;
  - provisional vs bearing packing;
  - through an elected org sensing leader (the `sensing_org_coalesced`
    shape): a coalesced `Top(k)` consumer receives leaves under several
    providers' roots in one packet, each verifying;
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
| D6 | Mixed-version model | Config flag + per-peer capability tag + fail-safe drop. Interest-frame negotiation deferred, since it changes the 0x0C02 codec (strict decode, frozen variant indices; v0.48's org and granted registrations were appended as variants 3 and 5, so the path exists, but it is still a wire change). |
| D7 | Subprotocol id | **0x0C07** for both variants, provisional stream `0x0001_0C07` (updated 2026-12-16: the draft's 0x0C06 is now capability part repair, shipped in v0.48). |
| D8 | Hybrid single-form frame cap | Raise the 0x0C03 cap with the hybrid single form, or cap `CapabilityId` explicitly, decided with [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md). Recommend an explicit id cap (≤ 256 B). |
| D9 | One Merkle construction for sensing batches and PQ capability parts (new, 2026-12-16) | If the capability plan's CA-D1 picks option (b), a signed per-revision root, reuse this plan's leaf/node/root construction (not its self-contained-packet rule, which a composite root cannot meet in a 1,144-byte part) instead of a second tree. The core depends on `net-mesh-wire`, not the reverse, so a shared construction would live in `net-mesh-wire`, not in core `sensing::batch`. Decide jointly with CA-D1; no change if CA-D1 picks larger PQ parts. |
| D10 | Batch datagram budget (new, 2026-12-16) | `MAX_PAYLOAD_SIZE` (8108 B), as sensing frames may already exceed the path MTU today (with the `IP_PMTUDISC_DO` caveat in §3.2). Alternative: the parts plane's 1,232-byte, no-IP-fragmentation budget, workable under Ed25519 but not for a hybrid root (≈ 3.45 KB). |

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
- **Language bindings.** Still no binding parses attestations. v0.48
  brought sensing to every binding (Node, Python, the pure TS and Python
  SDKs, Go/C via `include/net_sensing.h`), but all of them are value-backed
  wrappers over the Rust core: the provider sets a value and Rust signs it
  on each beat, and the watch reads Rust-verified snapshots
  (`bindings/node/src/sensing.rs`, `bindings/python/src/sensing.rs`,
  `bindings/go/org-ffi/src/sensing.rs`, `sdk-ts/src/sensing.ts`). Batching
  is invisible to them. The browser leaf has no sensing arm (§1).
