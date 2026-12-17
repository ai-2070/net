# Capability Announcement Parts — Signature Agility and Post-Quantum Size Budget (was: Binary Encoding) — Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Written at `master` `05c59f127`
(2026-12-04); re-read and **reworked** at `b26285528` (v0.48.0) on 2026-12-16; code references
refreshed at `a49b58e3a` on 2026-12-17.

Part of the post-quantum plan set; the umbrella is
[`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md). This plan implements the
capability-announcement row of Part B phase B2 in
[`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md),
and it is what lets
[`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) sign
announcements.

**Updated 2026-12-16 — why this plan was reworked.** The 2026-12-04 draft
designed a binary "v2" announcement on a new subprotocol `0x0C05`: a signed
head plus content-addressed chunks, so that an announcement could exceed one
packet. Master has since shipped a different answer to the same problem.
PR #1615, released in v0.48 and **on by default**, announces capabilities as
independently signed **entry parts**
([`CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`](CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md),
"refined option C", slices 0–9). Parts own `0x0C05` (parts) and `0x0C06`
(repair). The owner chose per-part signatures over a signed head with a
content-addressed body (that design's alternative B, which is what this plan's
draft was), and wrote that choice into the parts design's rules 1–3. So:

- the draft's v2 frame, its `0x0C05` allocation, its chunk scheme and its
  `V1 → Dual → V2` rollout are **withdrawn**;
- what the draft wanted that parts already deliver is recorded in F2 below, and
  is not redesigned;
- what remains is narrower and is this plan: give the part format a signed
  algorithm and a versioned domain (agility), and decide how a post-quantum
  signature fits a part at all, because a composite Ed25519 + ML-DSA-65
  signature (~3,373 B) is three times the size of a whole part (1,144 B).

The filename is kept so the cross-references in the other seven plans stay
valid.

**Updated 2026-12-17 — two merges since the rework.**

- **#1622 (`e117db6cf`): parts stay obtainable after their TTL.** The origin
  now re-signs every held part at each keep-alive, so under CA-D1 (a) the
  composite signing rate is per held part per keep-alive, not per change. See
  "New input to CA-D1 (2026-12-17)" below. The wire format is unchanged.
- **#1619 (`a49b58e3a`): slice 11, org-scoped parts.** The 5,630-byte bound
  recorded under CA-D9 is as merged, but it holds only while the `0x0C04`
  envelope itself stays Ed25519. See "Interaction with slice 11".

---

## Findings

Paths are relative to `net/crates/net/`. `mesh.rs` is
`src/adapter/net/mesh.rs`; `capability.rs` is
`src/adapter/net/behavior/capability.rs`.

**F1 — Two announcement formats are live today.**

- **Legacy whole-set `0x0C00`.** `CapabilityAnnouncement` (`capability.rs:2394`)
  is serde JSON (`to_bytes` / `from_bytes`, `:2976` / `:2990`), signed by
  re-serializing the parsed struct (`signed_payload`, `:2922`), with no domain
  string and no algorithm field. A forwarder re-serializes it. It is capped at
  `MAX_ANNOUNCEMENT_WIRE_BYTES` = `MAX_EVENT_SIZE − 16` = 8,088 B
  (`capability.rs:2617-2629`). In v0.48 a node still sends it beside the parts
  while the set fits one packet (`check_announcement_fits`, `mesh.rs:51563`),
  and still accepts it, except from an origin whose parts it has verified
  (decision 11 of the parts design). **Slice 10** of the parts design removes
  `0x0C00` emission and ingest in the next breaking release.
- **Capability parts `0x0C05` / repair `0x0C06`.** The codec is
  `net_wire::cap_part` (`wire/src/cap_part/`), shared by the core and the leaf.
  A part is at most `MAX_PART_BYTES` = 1,144 B, in a datagram of at most
  `MAX_PART_DATAGRAM` = 1,232 B (`wire/src/cap_part/mod.rs:80-84`), with a
  57-byte header and a 64-byte Ed25519 signature (`PART_OVERHEAD` = 121 B,
  `:96-106`). The signature is over
  `"net.cap.part.v1" ‖ part[1 .. end−64]` (`PART_SIGNING_DOMAIN`, `:119`):
  every byte but `hop_count` (offset 0, bumped by forwarders) and the
  signature. The header's `format` byte (offset 1) is signed and is
  `PART_FORMAT_V1` = `0x01` (`:87`); a decoder refuses any other format
  (`PartError::UnknownFormat`) and any part over 1,144 B
  (`PartError::PartTooLarge`). The 32-byte `entity_id` in the header is the
  origin's Ed25519 key, and the origin's node id is derived from it. Repair
  messages (`Want` / `NotHeld`) are unsigned; they ride an authenticated
  session, and the parts they draw are the origin's signed parts, resent
  verbatim. Slice 11's sealed org repair (`0x0C06` type `0x03`, #1619) is
  the exception: the asker signs it under `net.cap.org-repair.v1`
  (`src/adapter/net/behavior/org_scoped_parts.rs:169`).
- **Renewal at each keep-alive (#1622, added 2026-12-17).** A part carries
  the expiry it was signed with, and a receiver refuses an expired part
  before it looks at anything else. So at every keep-alive
  (`capability_reannounce_interval`, 150 s by default, `mesh.rs:4182`; the
  parts are signed for twice that, 300 s) the origin's `make_refresh`
  re-signs every held part of every held revision with the refresh's expiry
  (`PartEmitter::renew`, `wire/src/cap_part/emit.rs:379`, `:408`, through
  `renew_part`, `wire/src/cap_part/header.rs:435`). Only the expiry (offset
  53) and the signature change. Holders drop a renewed copy as a duplicate
  before verifying it, and nothing renewed is broadcast. A relay cache never
  serves a part past its own expiry: it answers `NotHeld` and pulls an
  unexpired copy from its own source, verifying it, because the dedup keys
  of the parts it asks for are forgotten first. A peer that delivered only a
  refresh now counts as a repair source.

**F2 — What the 2026-12-04 draft wanted, and what master now does.**

| Draft goal | Status on `b26285528` |
|---|---|
| CA0: make an oversize announcement loud instead of silently dropped (the draft's F4) | **Done.** DISC-01 refuses an over-one-packet announcement at announce time and at service registration; v0.48 makes the refusal typed (`AdapterError::AnnounceRefused(AnnounceRefusal::OverOnePacket { .. })`, `src/error.rs:93`) and Go/C `NET_ERR_CAPABILITY_REFUSED` (-138). With parts on (the default) such a set is announced as parts. Slice 0 also stopped the leaf and `net-mesh cap announce` from producing what no peer could receive. |
| Announcements larger than one packet | **Done, as parts.** No size limit on the set beyond the receivers' budgets (1 MiB per entry, 8 MiB per origin, natively). |
| Verify over the received bytes; forward them verbatim with `hop_count` patched | **Done for parts** (`hop_count` is outside the signature). `0x0C00` still re-serializes until slice 10. |
| Replay to late joiners from stored bytes | **Done for parts**: a 64 MiB relay cache of each origin's current era, replayed paced. Since #1622 the cache withholds expired parts and pulls unexpired copies (F1). |
| A refresh with unchanged content costs one small packet (the draft's CA5) | **Done on the wire**: a refresh part is 121 B (decision 4 of the parts design). Since #1622 the origin also re-signs every held part at each keep-alive, locally (F1, F4). |
| Don't re-verify an unchanged owner certificate on every refresh | **Done in effect**: the cert rides in the origin's `node` entry, and a refresh part carries no entries, so a keep-alive neither resends nor re-verifies it. |
| A binary codec in `net-mesh-wire`, shared by core and leaf | **Done for the envelope**: the part header and entry-record framing are binary (`wire/src/cap_part/{header,record}.rs`); the leaf decodes and verifies with the same code (`leaf/src/cap_parts.rs:186-199`). **Entry bodies stay canonical JSON** by the parts design's choice ("Not in scope: a compact codec for entry bodies"). |
| A versioned domain tag and a signed `sig_alg` | **Half done.** Parts have a domain string (`net.cap.part.v1`) and a signed `format` byte, but no algorithm field, and the signature is a fixed 64 bytes everywhere: `PART_SIGNATURE_SIZE` (`mod.rs:102`), the emitter's `Signer = &dyn Fn(&[u8]) -> [u8; 64]` (`wire/src/cap_part/emit.rs:183`), `Part::signature() -> [u8; 64]` (`header.rs:264`), and the verifiers `EntityId::verify_bytes(&[u8], &[u8; 64])` (core, `capability_parts.rs:2300-2302`, in `handle_capability_part` at `:2230`) and `verify_entity_signature` (leaf, `leaf/src/cap_parts.rs:196`). **This is CA1–CA3.** |
| Fit a post-quantum signature | **Not possible in today's part size.** See F3. **This is CA-D1.** |

**F3 — A composite signature does not fit a part.**

- A composite Ed25519 + ML-DSA-65 signature is 64 + 3,309 = 3,373 B. A whole
  part is 1,144 B, and the part size was chosen (decision 8 of the parts
  design) so that no part depends on IP fragmentation.
- Rule 3 of the parts design, the owner's verbatim requirement, is "each part
  signed individually; verified at arrival; no root signature, no deferred
  trust". Rule 2 is "no part depends on another to be parseable or
  verifiable".
- So under composite signatures, either the part datagram grows past the
  IPv6 minimum MTU (keeping rules 2 and 3), or one signature covers several
  datagrams (relaxing them). There is no third choice inside 1,232 bytes.
  CA-D1 below is that choice, and it is the owner's.

**F4 — Signing and verification costs (measured for Ed25519, estimated for
ML-DSA).** The parts soak
([`../performance/CAPABILITY_ENTRY_PARTS_SOAK.md`](../performance/CAPABILITY_ENTRY_PARTS_SOAK.md),
"Signing, verification and the union rebuild") measured 26–69 µs per part to
build and sign and ~35 µs per part to verify, so the 2,000 verifications per
second per session budget (`PART_VERIFY_BUDGET_PER_SEC`,
`capability_parts.rs:87`) costs at most ~7 % of a core. The embedded leaf's
budget is 64 verifications per second, unmeasured on hardware. ML-DSA-65
verification is several times Ed25519's and signing more so (estimates; the
signatures plan's HS0 measures them), so a per-part composite signature
changes both budgets. *Added 2026-12-17:* since #1622 the origin also signs
every held part once per keep-alive. The parts design puts that at about 200
signatures, a few ms, every 150 s for the 200-tool set, and about 8,300, or
0.1–0.2 s under the emitter's lock, for an 8 MiB set ("Review after v0.48:
part expiry on catch-up and repair").

**F5 — Producers and consumers of parts.**

- **Producers:** the shared emitter `PartEmitter` (`wire/src/cap_part/emit.rs`),
  driven by the core at the send boundary and by the leaf's
  `LeafNode::announce_capabilities`; and `net-mesh cap announce --parts-dir`
  (`cli/src/commands/cap.rs:179-180`, via `capability_entry::era_parts`,
  `src/adapter/net/behavior/capability_entry.rs:897`), which writes one file
  per signed part.
- **Consumers:** the core's `handle_capability_part` / `handle_capability_repair`
  (`capability_parts.rs:2230`, `:2367`), the leaf's `cap_parts` module, and
  the shared sans-IO receiver `CapPartReceiver`.
- **No SDK or binding parses part bytes.** They receive capability snapshots
  (with v0.48's `complete` flag) and fold query results, so the external APIs
  are untouched by anything here.

**F6 — Fixtures and gates.**

- Part vectors: `tests/cross_lang_wire/capability_part_{single,packed,slices,tombstone,refresh,repair}.json`,
  with copies in `leaf/src/test_vectors/` and `wire/src/test_vectors/`,
  regenerated from the codec and a fixed key by `tests/cross_lang_wire.rs`.
  They are replayed natively by `leaf/tests/fixture_parity.rs` and in wasm by
  `leaf/tests/wasm_leaf.rs`.
- Nightly fuzz targets `capability_part_decode` and `capability_repair_decode`.
- CI: the `Capability announcement parts` step in `integration-net-core`
  (`tests/capability_entry_parts.rs`, `--retries 0`, REQUIRED names
  `a_spliced_or_replayed_part_is_refused` and
  `the_verification_budget_drops_before_verifying`), the
  `Capability entry witnesses` floor (`behavior::capability_entry::`), the
  wire-suite roster, and the `Capability parts soak (smoke)` step. Since
  #1622 the parts step's `--min` is 23 (four witnesses for parts past their
  TTL). Since #1619 an `Org-scoped capability parts` step in
  `integration-cortex` runs `tests/capability_org_parts.rs` (`--retries 0`,
  `--min 7`, four REQUIRED names, among them
  `a_spliced_or_replayed_org_part_is_refused`).
- The legacy vectors `tests/cross_lang_wire/capability_announcement{,_leaf,_rtc}.json`
  are removed by slice 10.

**F7 — The fold path is separate.** `SignedAnnouncement<P>`
(`src/adapter/net/behavior/fold/wire.rs:78`, postcard, subprotocol `0x1000`)
carries reservation, island and routing folds. Its agility gap is its own B2
row and is not solved here.

---

## Design

### Format `0x02`: a signed algorithm and a versioned domain

A new part format, alongside `0x01`, on the same subprotocol `0x0C05`. No new
subprotocol id is needed: the `format` byte is already signed and already
refused when unknown (F1).

```text
offset size  field          signed
0      1     hop_count      no   (as format 0x01)
1      1     format = 0x02  yes
2      1     sig_alg        yes  SigAlg registry (Part B B0): 0x01 Ed25519, 0x03 composite
3      1     flags          yes  as format 0x01
4      32    entity_id      yes  (see "Identity" below)
36     …     scope, era, revision, part_number, part_count, expiry, [slice framing], payload
                            yes  as format 0x01, shifted by one byte
end−L  L     signature      —    L is fixed by sig_alg (64 for 0x01, 3,373 for 0x03)
```

- **Transcript:** `"net.cap.part.v2" ‖ part[1 .. end−L]`. The new domain plus
  the signed `sig_alg` follow the Part B rule ("a new algorithm is a new tag
  version with a signed `sig_alg`").
- **The signature length is implied by `sig_alg`**, not carried, so a part
  cannot be re-framed to move bytes between payload and signature (CA-D2).
- **Everything else is unchanged:** entry records, slicing, eras, revisions,
  refreshes, tombstones, the receiver, repair, the relay cache and forwarding.
  The changes are the header offsets, the signature length, and the size
  budget (CA-D1).
- **Agility only (sig_alg `0x01`):** a format-`0x02` part signed with Ed25519
  is the same size as a format-`0x01` part plus one byte. It closes the B2 row
  on its own, before any post-quantum code exists.
- **Identity.** Under [`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md) a composite
  identity's `entity_id` becomes a 32-byte fingerprint of an algorithm-tagged
  key, so the header field keeps its size. A receiver then needs the key
  before it can verify a part: from its key cache, or through the identity
  plan's key distribution. Until the key is held, a part from that origin is
  unverifiable and is dropped, uncounted against the verification budget, and
  repaired by `Want` once the key arrives. That keeps "verified at arrival":
  nothing is held unverified.

### The post-quantum size budget (CA-D1)

Three ways to carry a composite signature. All numbers are estimates from the
field layouts and the parts design's entry-record sizes ("The same sets as
entry parts"); CA0 replaces them.

**(a) Per-part composite signature, with the part size set by `sig_alg`.**
Format-`0x02` parts signed with `0x03` may be up to `MAX_EVENT_SIZE` = 8,104 B
(datagram up to `MAX_PACKET_SIZE` = 8,192 B). An Ed25519 part keeps the
1,144-byte bound.

- **Keeps rules 1–3** exactly: every part is signed on its own, verified at
  arrival, forwarded cut-through.
- **Costs:** about 42 % of each part is header and signature (3,431 of 8,104
  B), and a part is IP-fragmented into about six fragments at a 1,500-byte MTU,
  so one lost fragment loses the part, which repair then re-requests. That
  reverses decision 8 for composite parts. On Linux batched ingress the socket
  sets `IP_PMTUDISC_DO` (`src/adapter/net/linux.rs:537-538`), so a datagram
  over the path MTU may fail to send; the parts design recorded that as
  untested, and today's 8 KB packets carry the same exposure. CA0 tests it.
- A refresh becomes ~3.4 KB instead of 121 B: about 0.8 MB mesh-wide per
  keep-alive per origin in the soak's 50-node mesh, against 28 KB today
  (scaled from the soak's measured 28 KB).

**(b) A signed root per revision, with a Merkle inclusion proof in each
part.** Data parts stay at 1,144 B and carry no signature, but a path of
32 × ⌈log₂ part_count⌉ bytes (256 B for a 201-part revision). One composite
signature per `(era, revision)` covers the root over the revision's parts; it
rides either one ~3.5 KB root datagram (IP-fragmented) or four slices of an
atomic root unit. A refresh is a newly signed root.

- **Fewer bytes and far fewer signatures** than (a) for large sets, and no IP
  fragmentation for data parts.
- **Relaxes rules 2 and 3:** a data part cannot be verified until its root
  has arrived and verified. A data part that arrives first is either held
  unverified in a bounded buffer (deferred trust) or dropped and re-requested
  once the root verifies (an extra round trip). Relays cannot forward a data
  part before its root, or unverified bytes become an amplification vector, so
  cut-through holds only after the root.
- [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md)
  designs the same construction (salted leaves, domain-separated interior
  nodes, a signed root) for sensing beats; (b) would share its tree code.

**(c) Slice the signature across 1,232-byte datagrams.** Every option of this
shape makes a part unverifiable on its own. Listed only to rule it out.

| Set (entry records) | Today, Ed25519, format `0x01` | (a) composite per part | (b) signed root per revision |
|---|---|---|---|
| Bare node (283 B) | 1 part, 404 B | 1 part, ~3.7 KB | 1 part + root, ~3.8 KB |
| 40 MCP-bridge tools (17.2 KB) | 21 parts, 19.7 KB | ~4–5 parts, ~31 KB | ~19 parts + root, ~25 KB |
| 1,600 tools, no schema (130 KB) | 133 parts, 146 KB | ~28 parts, ~226 KB | ~157 parts + root, ~183 KB |
| 200 tools with schemas (160 KB) | 201 parts, 184 KB | ~35 parts, ~280 KB | ~193 parts + root, ~224 KB |
| Signatures per full era | one per part | one per part (4–35 here) | one per revision |
| Refresh (keep-alive) | 121 B | ~3.4 KB | ~3.5 KB |

**Recommendation, pending CA0:** (a). It is the only option that keeps the
owner's rules 2 and 3 as written; its costs are bytes and IP fragmentation,
which CA0 can measure, not a change to the trust model. (b) is worth choosing
only if CA0 shows (a)'s fragmentation loss or bandwidth to be unacceptable, and
it needs the owner to amend rules 2 and 3 first.

**New input to CA-D1 (2026-12-17, #1622 `e117db6cf`).** Renewal (F1) makes
the origin sign every held part at every keep-alive (150 s). Under (a) that
is one composite signature per held part per keep-alive; under (b) it is one
per held revision per keep-alive, a re-signed root, whatever the set size.
Estimated with this plan set's figures: composite signing 120–320 µs and
verifying 90–150 µs per signature (signatures plan §1.6), part counts from
the table above, one held revision:

| Set | Today: Ed25519 signatures per keep-alive | (a): composite signatures, CPU per keep-alive | (b): composite signatures, CPU per keep-alive |
|---|---|---|---|
| Bare node | 2 (part + refresh) | 2, ~0.2–0.6 ms | 1, ~0.1–0.3 ms |
| 40 MCP-bridge tools | 22 | ~5–6, ~0.6–1.9 ms | 1 |
| 1,600 tools, no schema | 134 | ~29, ~3.5–9.3 ms | 1 |
| 200 tools with schemas | 202 | ~36, ~4.3–11.5 ms | 1 |
| 8 MiB (the native per-origin budget) | ~8,300, 0.1–0.2 s (parts design) | ~1,800 (an 8,104-byte part carries ~4,670 B of records), ~0.22–0.58 s | 1 |

- **CPU.** Under (a) the worst case is about 0.15–0.4 % of a core per
  origin on average, but it comes as a burst under the emitter's lock every
  150 s, and ML-DSA's variable signing time makes p99, not p50, the figure
  to measure. A composite part carries about 4.5 times the records of an
  Ed25519 part, so (a) signs about a fifth as many parts as today, and its
  renewal costs roughly 1–6 times today's (0.22–0.58 s against 0.1–0.2 s
  at 8 MiB). Each further held revision adds its parts under (a) and one
  signature under (b). An era holds at most 65 revisions before compaction
  (`COMPACT_AFTER_REVISIONS` = 64, `wire/src/cap_part/emit.rs:57`).
- **Bytes in steady state: unchanged.** Renewal broadcasts nothing, so a
  keep-alive is still one refresh per link: ~3.4 KB under (a), ~3.5 KB under
  (b) (the table above).
- **Bytes and verifies on demand, after a relay's copies expire (new).**
  Under (a) a relay that is asked pulls every expired part of the revision
  from its source and verifies each one: for 200 tools with schemas about
  280 KB and ~35 composite verifies per relay hop, and for 8 MiB about
  14.5 MB and ~1,800 verifies (0.16–0.27 s). Under (b), if the expiry lives
  only in the signed root, data parts never expire in a cache and a relay
  pulls only the renewed root: ~3.5 KB and one verify per revision.
- **A design consequence for (b), not a decision.** The data parts must not
  carry their own expiry. Otherwise each renewal changes every leaf and
  rebuilds the tree (hashing only, still one signature), and relays must
  pull data parts as under (a). With several held revisions, (b) also needs
  either one renewed root per revision or a root that covers the held
  revisions' roots.
- **The org plane adds to (a).** Scoped emitters share the renewal
  (`PartEmitter::for_scope`). In addition the S11-3 re-flood starts a new era
  every fourth keep-alive (`ORG_REFLOOD_EVERY_REFRESHES` = 4,
  `src/adapter/net/capability_parts_org.rs:68`; the fresh-era deviation of
  `803c96304`). It signs every part afresh and seals each into a new
  envelope with its own outer signature. The org-plane follow-up of #1622 is
  still pending and **not merged**: re-sealing renewed parts at each
  keep-alive, an expiry rule for `OrgCache`, and evict-oldest in the relay
  gate. Once re-sealing lands, every renewal also signs one envelope per
  part. If that outer signature becomes composite (see "Interaction with
  slice 11"), (a) doubles its composite signatures per scoped part.

This changes neither option's trust model (rules 2 and 3), only the cost of
(a) relative to (b). The recommendation above stands until CA0 measures it,
and CA-D1 stays the owner's.

### Coexistence of formats `0x01` and `0x02`

- **Receivers** accept both formats from release N (CA2/CA3), with a stream
  key extended by the format: `(origin, scope, format)`. Without that, the two
  formats' parts of one era would collide on the per-part dedup key
  `(origin, scope, era, revision, part_number)` while carrying different
  packings. Repair `Want`s need the same extension (CA-D3).
- **One level down from decision 11:** once a receiver has verified a
  format-`0x02` part from an origin, it ignores that origin's format-`0x01`
  parts until the `0x02` parts expire. That limits downgrade after first
  contact. It does not help on first contact; only HS6's `min_sig_alg` floor
  ends Ed25519 acceptance.
- **Origins** emit format `0x02` alongside `0x01` during a window, then `0x02`
  only. A v0.48 relay refuses a format-`0x02` part at decode and does not
  forward it, so, as in v0.48's own transition, **relays upgrade first**.
- **Support tag** `net.capability.parts_v2@1` on the origin's `node` entry
  tells an origin whether its direct peers read `0x02` (CA-D4).

### Interaction with slice 10 (removing `0x0C00`)

- `0x0C00` never gets a post-quantum signature. A composite signature in its
  JSON would be ~6.8 KB of hex against the 8,088-byte cap, and adding any
  field to its signed JSON breaks every older core verifier and forwarder
  (the draft's F2, still true: `signed_payload` re-serializes the parsed
  struct).
- So while `0x0C00` is accepted, an attacker who can forge Ed25519 can forge
  whole-set announcements, and the TOFU pin a direct `0x0C00` announcement
  sets. **Slice 10 is therefore a prerequisite of HS6 and Milestone S.**
- **Recommended order:** CA1–CA3 (accept format `0x02`) can land before
  slice 10. Composite emission (CA4 step 2) is best after slice 10, so the
  transition carries two part formats and not three announcement forms
  (CA-D5).
- Slice 10's own open question, what becomes of a set that cannot be split
  into entries but fits one packet (the parts design, "Review of PR #1615"),
  must be settled before slice 10 lands. Nothing here depends on its answer.

### Interaction with slice 11 (org-scoped parts in `0x0C04`)

Slice 11 carries scope ≠ 0 parts inside the encrypted `0x0C04` envelope,
bounded by `MAX_SCOPED_ANN_ENCODED_BYTES` / `MAX_SCOPED_ANN_CIPHERTEXT_BYTES`
(`src/adapter/net/behavior/org_scoped_ann.rs:79-93`). Under CA-D1 (a), an
8 KB composite part does not fit inside an envelope of that size, so slice 11
would need the part size for scoped streams to leave room for the envelope.
Under (b) the data parts fit, and the root unit is the problem. Whichever
option is chosen, slice 11's design must take it as an input (CA-D9).

**Settled 2026-12-16 by slice 11's decision S11-6** (PR #1619, branch
`announce-parts-org`; "Slice 11: org-scoped announcements on parts" in
`CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`). Slice 11 seals one part
per version-2 `0x0C04` envelope, padded inside the AEAD to a size the origin
chooses per stream; receivers accept any padded size, so format `0x02` needs
no envelope change. A scoped part is bounded by the envelope at 5,630 bytes.
The owner accepted that bound for scoped streams, which are small by nature.
Under CA-D1 (a), scoped composite parts are therefore capped at 5,630 bytes,
not the 8,104 bytes public ones get, leaving about 2,200 bytes of payload
each. Not chosen: shrinking `SCOPED_ANN_TRANSPORT_RESERVE` to admit parts of
about 7,400 bytes, a coordinated wire change. A composite signature on the
envelope itself would be a new envelope version, outside this plan and
slice 11.

**Checked against the merged code, 2026-12-17 (#1619, `a49b58e3a`).**

- **The numbers hold.** All are in `src/adapter/net/behavior/org_scoped_ann.rs`:
  - the envelope cap `MAX_SCOPED_ANN_ENCODED_BYTES` is 8,192 − 2,048 =
    6,144 B (`:79`);
  - the fixed overhead is 391 B (`SCOPED_ANN_FIXED_OVERHEAD`, `:86`),
    including the 156-byte owner certificate and the 64-byte outer signature;
  - the plaintext cap is 5,737 B (`:93`);
  - `MAX_ORG_PART_BYTES` is 22 buckets of 256 B less the 2-byte length
    prefix, so 5,630 B (`:509`);
  - `ORG_PART_PADDED_BYTES` is 1,280 B (`:505`), so a parts envelope is
    1,687 B.

  A version-2 envelope is opened without the exact-bucket check
  (`unpad_descriptor_with(.., false)`), so any whole-bucket size up to the
  cap is accepted, as S11-6 says.
- **But the 5,630-byte bound assumes an Ed25519 envelope.** Both envelope
  versions keep, at fixed offsets, the provider's 64-byte outer signature
  (`net-org-scoped-ann-v1`) and the 156-byte `OrgMembershipCert`. Relays
  verify that outer signature before forwarding
  (`decide_scoped_relay`, `org_scoped_relay.rs:650`).
  - With both composite (3,373 B for the signature, ~3.5 KB for the
    certificate), the fixed overhead is about 7,000 B. That is over the
    6,144-byte cap before any ciphertext. Even an envelope that took a whole
    8,104-byte event would leave room for a part of about 1,000 B, less than a
    composite part's ~3,431 B of header and signature.
  - With a composite outer signature and the certificate kept at 156 B, or
    carried by digest, the part cap falls to 2,302 B. That is still too small
    for a composite part under (a). Under (b) it holds a data part with its
    proof, but not the ~3.5 KB root unit.

  So under either CA-D1 option, a post-quantum scoped stream needs a new
  `0x0C04` envelope version as well as format `0x02`. Until it has one, the
  envelope's membership claim stays Ed25519-only even when its part is
  composite-signed. S11-6 left the envelope out of both plans, so no plan
  covers it. It is raised as new input to HD10 in
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) (2026-12-17).
  CA-D9 stays decided: its bound is what the code does today.
- **The sealed org repair** (`0x0C06` type `0x03`) also carries the asker's
  156-byte certificate and a 64-byte signature at fixed offsets, under its
  own version byte (`SEALED_ORG_REPAIR_VERSION`). A composite version would
  be about 7.0 KB, inside one 8,104-byte event, so it fits, with about 1 KB
  to spare. It wraps a `0x0C06` `Want`, so CA-D3's format key applies to
  sealed `Want`s too.

---

## Phases

**CA0 — measure (no wire change).** *Old CA0, "make the oversize failure
loud", is done on master (F2).*

- Composite-signed part sizes and part counts for the soak's sets under (a)
  and (b), from a prototype codec off the build graph.
- Composite sign and verify per part, natively, in wasm, and on the ESP32
  harness, once [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md)
  HS0 has a prototype signer. What the 2,000/s and 64/s verification budgets
  become in CPU.
- An 8 KB datagram over native UDP on Linux batched ingress with
  `IP_PMTUDISC_DO`, and over RTC: does it send, and what loss does
  fragmentation add at 1 % and 5 % packet loss.
- The share of part bytes that is entry-body JSON, by set kind (input to CA5).
- *Added 2026-12-17 (#1622):* renewal under (a) and (b). Measure composite
  signatures per keep-alive for the soak's sets and an 8 MiB set, p50 and p99
  of the emitter's lock hold, and the bytes and verifies of a relay's pull
  after its copies expire.

**CA1 — format `0x02` codec in `net-mesh-wire` (no behaviour change).**

- Header with `sig_alg`, `net.cap.part.v2`, signature length by `sig_alg`, the
  part-size bound by `sig_alg` per CA-D1, and (if (b)) the root unit and
  inclusion proofs.
- The fixed 64-byte signature leaves the codec's API: `Signer` returns a
  variable-length signature, and `Part::signature()` a slice.
- Golden vectors `tests/cross_lang_wire/capability_part_v2_*.json`, with leaf
  and `wire/src/test_vectors/` copies, generated and drift-checked like the
  format-`0x01` set; fuzz targets extended.

**CA2 — core receive, verify and forward of format `0x02` (needs B0).**

- Verification through the Part B B0 `sig` layer for both formats.
- The `(origin, scope, format)` stream key, dedup and `Want` (CA-D3).
- Forwarding, caching and repair unchanged in behaviour.
- Emission of format `0x02` behind a config (`capability_part_format`,
  default `0x01`).
- Witnesses in `tests/capability_entry_parts.rs`: a format-`0x02` era
  converges; a part whose `sig_alg` is changed fails; a `0x02` part re-framed
  as `0x01` fails; `0x01` is ignored after `0x02` from the same origin; a
  v0.48-style receiver (`0x01` only) refuses `0x02` and counts it. Floors and
  REQUIRED names raised in the same commit.

**CA3 — leaf.**

- Decode, verify and store format `0x02`; emit it under the same config.
- Leaf fixture parity and the wasm replay extended.
- ESP32: a composite verify per part within the embedded profile, or a
  recorded decision that an ESP32 leaf reads only Ed25519 parts until it can
  (with HS6 not claimable for such deployments).

**CA4 — rollout.**

| Release | Default |
|---|---|
| N | Receivers accept format `0x02`; origins emit `0x01` |
| N+1 | Origins emit `0x02` with `sig_alg = 0x01` beside `0x01` (agility exercised, no PQ) |
| After HS2 and slice 10 | Origins emit `0x02` with `sig_alg = 0x03` (composite); `0x01` only to peers without the support tag |
| HS6 | The authority floors refuse `sig_alg = 0x01` parts |

- CLI: `cap announce --parts-dir` gains `--part-format` (CA-D8).
- Per-format counters in `CapabilityPartStats`.
- A note in `docs/BEHAVIOR.md` and `docs/SUBPROTOCOLS.md` (`0x0C05` gains
  format `0x02`); release notes mirrored with `bun run sync:releases`.

**CA5 — optional: binary entry bodies or per-entry compression.**

Entry bodies are canonical JSON by design, and the parts design keeps
per-entry body compression as an unscheduled follow-up. Under (a), fewer and
larger parts make body bytes matter less than signature bytes. Do this only if
CA0 shows bodies dominate. Compression (no new body schema) is preferred over a
binary body codec, which every SDK would have to read.

---

## Done means

- Parts sign a versioned domain and a signed `sig_alg`, which closes the
  announcement row of Part B B2.
- A composite-signed announcement of any set the native budgets allow
  reaches every upgraded peer, with the per-part trust model the owner chose
  (or the amended one, if CA-D1 (b) is chosen).
- Core and leaf share the format-`0x02` codec, with golden vectors verified
  natively and in wasm.
- `0x0C00` is gone (slice 10) before HS6, so no Ed25519-only announcement form
  is accepted after Milestone S.
- External APIs are unchanged: capability snapshots, fold queries, bindings,
  and the leaf's query output.

## Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| CA-D1 | How a composite signature fits a part | (a) a per-part composite signature with the part size set by `sig_alg` (up to `MAX_EVENT_SIZE`), keeping rules 1–3. (b), a signed root per revision with inclusion proofs, only if CA0 rules out (a), and only after amending rules 2 and 3. *New input 2026-12-17 (#1622):* the origin re-signs every held part at each 150 s keep-alive. That is one composite signature per held part per keep-alive under (a) (~1,800, 0.22–0.58 s, at 8 MiB), against one per held revision under (b), and under (a) an expired relay re-pulls and re-verifies whole eras. See "New input to CA-D1". Still open. |
| CA-D2 | Format `0x02` layout | A signed `sig_alg` byte after `format`; the signature length implied by `sig_alg`; domain `net.cap.part.v2`; same subprotocol `0x0C05`. |
| CA-D3 | Two formats from one origin | Receivers key streams, dedup and `Want` by `(origin, scope, format)`; once `0x02` verifies from an origin, its `0x01` parts are ignored until the `0x02` parts expire. |
| CA-D4 | Support signalling | `net.capability.parts_v2@1` on the `node` entry; origins dual-emit until the floor. |
| CA-D5 | Order against slice 10 | Slice 10 before HS6 (required). Composite emission after slice 10 (recommended). |
| CA-D6 | Verification budgets under composite signatures | Re-set from CA0: the native 2,000/s and the embedded 64/s per session. Under (a), consider a budget in bytes as well as parts. |
| CA-D7 | CA5 | No, unless CA0 shows body bytes dominate; if yes, per-entry compression before a binary body codec. |
| CA-D8 | CLI | `cap announce --parts-dir` gains `--part-format`; the legacy JSON document goes with slice 10. |
| CA-D9 | Slice 11 | **Decided 2026-12-16** (slice 11's S11-6, taken as recommended): scoped parts are bounded at 5,630 bytes by the `0x0C04` envelope, whichever CA-D1 option is chosen; format `0x02` needs no envelope change. See "Interaction with slice 11". *Note 2026-12-17:* checked as merged (#1619). The bound holds only while the envelope's outer signature and embedded certificate stay Ed25519; a composite envelope leaves no room for a composite part, which is raised as input to HD10. |

The 2026-12-04 draft's D1–D8 (chunks under a signed head, the `0x0C05` v2
frame, the chunk digest and body cap, the `V1 → Dual → V2` defaults, the
oversize warn-and-count, the CLI `--format v2`) are withdrawn: master's parts
design decided those questions differently (F2).

## Not in this plan

- **The fold envelope `SignedAnnouncement<P>`** (`0x1000`). It is a separate
  Part B B2 row.
- **`ScopedCapabilityAnnouncement` (`0x0C04`)**, which has its own version
  byte and signed domain, and slice 11, which the parts design owns (CA-D9 is
  only the size constraint). Its own migration to composite signatures has
  no owner plan; it is raised as input to the signatures plan's HD10
  (2026-12-17).
- **The composite signature itself, and the identity change.** This plan only
  leaves room for them (`sig_alg`; a fingerprint `entity_id` and the key
  cache).
- **Changing what is announced**, or the parts design's semantics: entries,
  eras, completeness, three-valued evaluation, the TOFU pin, routing from
  announcements.
- **Slice 10 itself.** It is the parts design's; this plan only records that
  Milestone S depends on it.
