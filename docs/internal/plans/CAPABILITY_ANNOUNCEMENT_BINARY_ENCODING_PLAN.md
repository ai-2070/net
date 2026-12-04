# Capability Announcement Binary Encoding — Plan

**Status: DRAFT FOR REVIEW (2026-12-04).** Nothing here is authorized for build.
Each phase opens only on its own sign-off. Read at `master` `05c59f127`.

Part of the post-quantum plan set; the umbrella is
[`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md). This plan is item 3 of
the performance discussion: `CapabilityAnnouncement` is JSON, rides one
datagram, and will not fit a post-quantum signature. It also **implements the
`CapabilityAnnouncement` row of Part B phase B2** in
[`PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md`](PQ_HYBRID_HANDSHAKE_AND_SIGNATURE_AGILITY_PLAN.md)
(the format signs no domain or version today). B2 should point here instead of
designing that row separately.

**Worth doing without post-quantum.** Announcements over ~8 KB are already
silently undelivered today (F4), and every hop pays two JSON serializations it
does not need (F6). The post-quantum signature plan
([`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md)) cannot sign
announcements until this lands.

---

## Findings

**F1 — Shape.** `CapabilityAnnouncement` (`src/adapter/net/behavior/capability.rs:2388`)
is serde JSON (`to_bytes` / `from_bytes`, `:2954` / `:2968`). Optional fields are
omitted when empty via `skip_serializing_if`, which is how every field added
since v0.1 kept old signatures valid: `hop_count` (`:2429-2430`), `reflex_addr`,
the three `allowed_*` lists (capped at 64, `MAX_ALLOW_LIST_LEN`, `:2607`),
`owner_cert` (`:2531`), `noise_pubkey` (`:2552`) and the three RTC fields
(through `rtc_stun_addr`, `:2600`). Binary values encode badly:

- `signature` and `entity_id` are hex strings (`Signature64`, `:2720-2758`;
  `EntityId`, `identity/entity.rs:127-137`).
- `owner_cert` is hex: 156 B becomes 312 characters (`behavior/org.rs:707-726`).
- `noise_pubkey` is `[u8; 32]` with no custom serde, so it is a JSON array of
  decimal integers: 32 B becomes ~100–130 characters (visible in
  `tests/cross_lang_wire/capability_announcement_rtc.json`).

**F2 — How the signature is computed (decides mixed-version behaviour).**

- **Core:** `signed_payload` (`capability.rs:2900`) re-serializes the **parsed
  struct** through `SignedPayloadCanonical` (`:2623`), omitting `signature` and
  `hop_count`. The receiver never signs or verifies the bytes it received.
- **Core forwarding:** the relay clones the parsed struct, bumps `hop_count` and
  re-encodes it (`mesh.rs:45869-45873`). Replay to late joiners re-encodes too
  (`mesh.rs:46293`).
- **Leaf:** `signed_transcript` (`leaf/src/announce.rs:344`) works on the raw
  JSON `Value` with `preserve_order` (`leaf/Cargo.toml:85`), dropping only the
  two unsigned fields. It tolerates unknown fields.
- **Consequence:** adding any field to the JSON breaks every *core* node that
  predates it, twice. As a verifier, serde ignores the unknown field and the
  re-serialized transcript no longer matches. As a forwarder, it strips the
  field, so the signature fails at **every downstream node, including upgraded
  ones**. The leaf is unaffected. This is why `owner_cert` emission is gated
  until the whole fleet is upgraded (field docs above `:2531`). It answers the
  "confirm before choosing" note in the B2 table: a new JSON field is a hard
  break, so the format change has to be a new frame, not a new field.

**F3 — Transport.**

- Subprotocol `0x0C00` (`behavior/broadcast.rs:14`). One announcement is one
  event in one packet.
- `send_subprotocol_to_node` refuses payloads over `MAX_EVENT_SIZE` (8,104 B,
  `wire/src/protocol.rs:55`) with `AdapterError::Fatal` (`mesh.rs:49223-49230`),
  pinned by `an_oversized_subprotocol_payload_is_refused_before_sending`
  (`org_routing_wiring_tests.rs`).
- No fragmentation on this path. Fragment reassembly exists only for **streams
  to RTC peers** that advertise `net.stream.fragment_reassembly@1`
  (`peer_reassembles_fragments`, `mesh.rs:594-611`; ceiling
  `MAX_FRAGMENTED_EVENT_SIZE`, `wire/src/protocol.rs:75`). UDP peers never
  reassemble.

**F4 — Announcements over 8,104 B are already silently lost.**

- Announce-time validation (`check_augmented_announceable`, `mesh.rs:49857`)
  checks only tag count and length: up to 8,192 tags of 256 B
  (`fold/tag_dictionary.rs:37-40`), i.e. 2 MiB of tag data by design
  (CAPABILITY_FOLD_SCALE_PLAN "Tag cap raised"). Nothing checks the encoded
  size.
- Tool schemas travel in `metadata` (`tool::<id>::input_schema`,
  `capability.rs:508`, written at `:1624`). They are broadcast, and their JSON
  is escaped again inside the announcement's JSON.
- When the encoded announcement exceeds 8,104 B, the per-peer send fails and is
  logged **at trace level only** (`send_emission_to`, `mesh.rs:50375`). The
  local self-fold accepts the announcement, so the node believes it announced.
  Peers never learn its capabilities.
- **Estimate:** a node with roughly 15–40 tools carrying real JSON schemas, or
  about 200+ plain tags, is past the limit. MCP-bridge-style nodes are the
  likely victims.
- Not yet reproduced with a test; CA0 does that first.

**F5 — Cadence and dedup.**

- Re-announce defaults to every 150 s (`capability_reannounce_interval`,
  `mesh.rs:3809`). TTL is twice the effective cadence (`mesh.rs:4727-4747`).
- Every announce bumps `capability_version` (`mesh.rs:49998`), so a periodic
  refresh with unchanged content is a new version. Dedup on
  `(origin, version, is_direct)` (`mesh.rs:45615-45619`) does not save the
  re-verification.
- The embedded `owner_cert` is identical on every refresh and is re-verified on
  every one (`ingest_announcement_with_owner_projection`, `mesh.rs:14919`).
- Signature-verified announcements are held for replay to new peers as parsed
  structs (`HeldAnnouncement`, `mesh.rs:11800`) and re-encoded on replay.

**F6 — Per-hop CPU today** (estimate). Each received announcement costs:

- one JSON parse;
- one JSON serialize for `signed_payload`;
- one more JSON serialize to forward;
- an Ed25519 verify;
- an owner-cert verify when a cert is present.

The 2026-05-28 audit measured `CapabilitySet` JSON serialize at ~54 µs and
parse at ~6 µs on the ~31-tag bench fixture
(`docs/internal/misc/PERF_AUDIT_2026_05_28_CAPABILITY.md`). That audit predates
later sort changes, so CA0 re-measures. On those numbers, JSON is over half of
the ~200 µs per-hop cost. The audit already proposed a compact announcement
codec as "fix #3 follow-up" and deferred it because postcard cannot reproduce
`skip_serializing_if` omissions (comment at `capability.rs:2945-2953`).

**F7 — The fold path is separate.**

- `SignedAnnouncement<P>` (`fold/wire.rs:78`, postcard, subprotocol `0x1000`)
  carries reservation, island and routing folds.
- `publish_capability_membership` (`mesh.rs:49086`) can publish capability state
  that way, but its only caller is a unit test (`mesh.rs:58431`).
- Production capability state enters the capability fold **only** through
  `0x0C00` JSON → `handle_capability_announcement` (`mesh.rs:45532`) → fold
  ingest.
- The fold envelope's own agility gap is a separate B2 row and is not solved
  here.

**F8 — Producers and consumers.**

- **Producers:**
  - core `announce_loop` (`mesh.rs:49990-50052`, signs at the end);
  - the browser leaf's `build_announcement` (`leaf/src/announce.rs:234`);
  - CLI `net-mesh cap announce`, which writes signed JSON to stdout or a file
    for offline pipelines (`cli/src/commands/cap.rs:438-453`).
- **Wire consumers:** core `handle_capability_announcement` and leaf
  `verify_announcement` (`leaf/src/announce.rs:365`).
- **No SDK or binding exposes announcement wire bytes.**
  - Go, Node and Python reference `CapabilityAnnouncement` only to build
    structs for `test_inject_capability_announcement`
    (`bindings/node/src/lib.rs:3434`, `bindings/python/src/lib.rs:3018`,
    `bindings/go/compute-ffi/src/lib.rs:2330`).
  - Applications read capabilities through fold queries and `CapabilitySet`.
  - The leaf's `query_json` (`leaf/src/announce.rs:602`) renders its own JSON
    view for `@net-mesh/browser`.
  - **So the external JSON APIs can stay exactly as they are while the wire
    changes.** The only external *document* format is the CLI's signed JSON.

**F9 — Fixtures and gates.**

- `tests/cross_lang_wire/capability_announcement{,_leaf,_rtc}.json` (wire bytes
  214, 561 and 439 B).
- The leaf parity test `leaf/tests/fixture_parity.rs` (the leaf module docs still name a `tests/announcement_parity.rs` that does not exist), with fixtures mirrored in `leaf/src/test_vectors/`.
- The wasm replay of `cross_lang_wire` in headless Chromium (`ci.yml:7590`).
- `integration-net-core` pins `capability_broadcast`, `capability_multihop`,
  `capability_scope`, `capability_auth_*`, `cross_lang_capability_fixtures` and
  `cross_lang_wire` (`ci.yml:1423-1437`).
- Benches: `capability_announcement` in `benches/net.rs:2176`,
  `capability_propagation` and `capability_burst` (`Cargo.toml:609`, `:622`).
- Subprotocol ids `0x0C05` and up are free. This plan takes `0x0C05`, and
  [`SENSING_ATTESTATION_BATCHING_PLAN.md`](SENSING_ATTESTATION_BATCHING_PLAN.md)
  takes `0x0C06`. `docs/SUBPROTOCOLS.md:28` lists
  only `0x0C00` of the family (0x0C01–0x0C04 are missing there, which is
  documentation drift).

---

## Design

### Size estimates (JSON v1 vs. binary v2)

| Component | JSON v1 | Binary v2 |
|---|---|---|
| Fixed fields (ids, version, timestamp, TTL, empty caps) | 214 B (measured fixture) | ~66 B |
| Ed25519 signature | ~142 B | 65 B |
| `noise_pubkey` | ~110–140 B | 32 B |
| `owner_cert` | ~329 B | 156 B (or a 32 B reference, below) |
| Per tag of length *n* | *n* + 3 | *n* + 1 |
| Tool-schema metadata | +10–20% escaping | raw |
| **Typical core node** (cert + 30 tags of ~30 chars) | **~1.7 KB** | **~1.2 KB** |
| **Composite Ed25519 + ML-DSA-65 signature** | ~6.8 KB (hex) | ~3.4 KB |
| **ML-DSA-signed owner cert** | ~7 KB (hex) | ~3.5 KB |
| **Composite signature + PQ cert, zero tags** | **~14 KB: does not fit** | **~3.5 KB head + ~3.5 KB cert chunk** |

All rows except the fixture are estimates from the field layouts. Binary
saves ~30% on a typical announcement: the savings come from the fixed fields,
and tag text dominates large announcements. The decisive gains are structural:

- announcements bigger than one packet become possible;
- re-broadcasts stop re-verifying certificates they have already verified;
- relays forward the bytes they received instead of re-encoding them.

### v2 frame

**A new subprotocol, `SUBPROTOCOL_CAPABILITY_ANN_V2 = 0x0C05`** (decision D2),
rather than sniffing the first byte on `0x0C00`.

- Old nodes drop it at the unknown-subprotocol guard, the same degradation
  `0x0C01` and `0x0C04` already document (`broadcast.rs:16-28`, `:35-44`).
- The `0x0C00` handler is untouched until v1 is retired.

Two frame types share the id.

**Head** (always one packet):

```text
type=0x01 ‖ format=0x02 ‖ hop_count:u8                    ← NOT signed; relays patch this byte
── signed region ──────────────────────────────────────────
sig_alg:u8                                                  (SigAlg registry, Part B B0)
node_id:u64 ‖ entity_id:[32] ‖ version:u64 ‖ timestamp_ns:u64 ‖ ttl_secs:u32
present:u16                                                 bitmap of optional fields
[noise_pubkey:[32]] [reflex_addr] [rtc_addr] [rtc_bootstrap:str] [rtc_stun_addr:str]
[allowed_nodes] [allowed_subnets] [allowed_groups]          varint count ≤ 64 each
body: inline(len:varint ‖ bytes) | manifest(count ‖ (kind:u8 ‖ digest:[32] ‖ len:u32)*)
── end signed ──────────────────────────────────────────────
sig_len:varint ‖ signature
```

**Transcript** = `b"net-capability-announcement-v2" ‖ signed region`. That
domain tag, plus the signed `sig_alg`, follows the Part B rule ("a new
algorithm is a new tag version with a signed `sig_alg`"). Today `sig_alg` is
always Ed25519 and `entity_id` is the raw key. Under
[`PQ_IDENTITY_PLAN.md`](PQ_IDENTITY_PLAN.md) a composite `sig_alg` reinterprets
`entity_id` as the hash of an algorithm-tagged key, and the key itself rides a
`key` chunk. So the identity change needs no v3 of this frame.

**Chunk** frame: `type=0x02 ‖ origin:u64 ‖ version:u64 ‖ digest:[32] ‖ bytes`.

- A chunk is accepted only if a **verified** head for `(origin, version)` lists
  that digest. Chunks carry no signature of their own; the head's signature
  covers their digests.
- Chunk kinds: `caps` (canonical `CapabilitySet` bytes, possibly split),
  `owner_cert`, and later `key`.
- When everything fits in one packet, the body is inline and there is no chunk
  frame. That is the common case today.
- When it doesn't, the origin sends the head and then the chunks.

**Canonical body encoding.** A hand-written codec: tags sorted exactly as the
JSON path sorts them today, as varint-length strings; `metadata` as a sorted
`BTreeMap` of varint-length pairs. Not derived postcard. This is the explicit
wire struct the 2026-05-28 audit called for, so omitted-field semantics are
explicit rather than inherited from serde attributes.

**The certificate by reference, for free.** `owner_cert` becomes a chunk. A
receiver that already holds a verified cert with that digest skips both
download and verification. That is the same verified-cert cache
[`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md) builds
for org calls (one cache, keyed by digest of the cert's wire bytes). Until that
cache exists, CA2 verifies the cert as today.

**Codec home** (decision D3). A module in `net-mesh-wire`: bytes-only, no
serde, no new dependencies. The digest is BLAKE2s-256, which the wire crate
already has. Core and leaf share it, so the leaf stops being "a deliberate,
named second writer" (`leaf/src/announce.rs` module docs) for v2. Signing and
verification go through the shared `sig` layer from Part B B0, so the codec
itself holds no crypto.

### Receive, forward, replay

- **Verify over the received bytes.** No re-serialization. Then the same
  checks as today, in the same order: provisional-peer gate, blob-heat cap,
  direct-peer `node_id`, origin self-check, dedup, signed-mode, signature,
  `node_id == entity_id.node_id()`, TOFU pin on hop 0 only, subnet binding,
  route install, forward, reserved-metadata strip, heat filter, owner-cert
  projection.
- **Dedup is shared across formats.** v1 and v2 of the same `(origin, version)`
  hit the same `seen_announcements` key, so a node receiving both processes
  only the first.
- **Forward the received bytes** with `hop_count` patched. Same split-horizon,
  tenant and partition rules (`mesh.rs:46131` onward).
- **Replay to late joiners from stored bytes.** `HeldAnnouncement` stores the
  raw v2 head and chunks.
- **Reassembly bounds:**
  - a per-origin pending budget;
  - a cap on chunks per announcement (D5);
  - a pending head expires after a few seconds;
  - chunks without a verified head are dropped. The next 150 s refresh heals
    any loss, as it does today.

### Mixed-version rollout

| Config `capability_wire` | Emits | Accepts |
|---|---|---|
| `V1` | JSON on `0x0C00` to all peers (today) | v1 + v2 |
| `Dual` | v1 to all peers **and** v2 to peers advertising `net.capability.announcement_v2@1` | v1 + v2 |
| `V2` | v2 only | v1 + v2 (until v1 retirement) |

- The support tag rides the v1 announcement, so the first exchange is always v1.
- **Relays forward each format independently, as received.** A relay cannot
  transcode v2 to v1 (it would need the origin's key), so a v1-only node behind
  a v2-only path misses that origin. That is why `Dual` keeps v1 flooding to
  everyone until `V2` is chosen.
- **An announcement that does not fit v1** (F4 today, or any post-quantum
  signature) is sent as v2 only, even under `Dual`, and is counted. v1-only
  peers do not see it, which is what happens today except that it becomes
  visible.

**Leaf:**

- dispatches `0x0C05`;
- verifies with the shared codec;
- advertises the tag;
- emits v2 to anchors that advertise it;
- keeps `query_json` output unchanged.

**CLI:** `net-mesh cap announce` keeps emitting the v1 JSON document while v1
is accepted, and gains `--format v2` (D8).

---

## Phases

**CA0 — make the existing limit loud; measure (no wire change)**

- **Size check at announce time.** If the encoded public announcement exceeds
  `MAX_EVENT_SIZE`, log at warn with the size and limit, bump an
  `capability_announce_oversize_total` counter, and record it in the
  announce result (D6).
- **Two-node integration tests:**
  - an announcement just under the limit is delivered;
  - one just over is reported, not silently dropped.

  This reproduces F4.
- **A histogram of emitted announcement sizes**, so the rollout can see the
  real distribution.
- **Re-run benches** `capability_announcement` (`benches/net.rs:2176`) and
  `capability_propagation` to replace the F6 estimates.

**CA1 — codec in `net-mesh-wire` (no behaviour change)**

- Head and chunk encode/decode, transcript builder, canonical body codec,
  digest, bounds. Fuzz target for the decoder (`net/crates/net/fuzz/`).
- **Golden vectors:**
  - `tests/cross_lang_wire/capability_announcement_v2.json` (inline),
  - `capability_announcement_v2_chunked.json`,
  - a leaf-generated `capability_announcement_v2_leaf.json`, pinned from both
    directions as the v1 leaf fixture is.
- **wasm:** a round-trip test in `wire/tests/wasm_wire.rs`, added to the
  `wasm-wire` REQUIRED list.

**CA2 — core integration behind `capability_wire` (default `V1`)**

- Receive and dedup on `0x0C05`.
- Verification through the Part B B0 `sig` layer (**needs B0**).
- Byte-forwarding, raw-byte replay storage, reassembly with budgets.
- Owner-cert chunk, with a hook for the shared verified-cert cache.
- Emit under `Dual` / `V2`. Advertise the tag.
- Allocate `0x0C05` in `broadcast.rs` and in `docs/SUBPROTOCOLS.md`, and
  backfill 0x0C01–0x0C04 there.
- **New integration test file `tests/capability_announcement_v2.rs`, pinned in
  `integration-net-core`.** Scenarios:
  - v2↔v2 inline;
  - v2 chunked over UDP;
  - `Dual` through a v1-only relay (v1 still arrives; v2 does not cross it);
  - an oversized announcement reaches v2 peers;
  - an orphan chunk is refused;
  - a tampered chunk is refused;
  - an unchanged cert is not re-verified on refresh;
  - TOFU still pins on hop 0 only.
- **Existing gates unchanged:** `capability_broadcast`, `capability_multihop`,
  the auth suites and `cross_lang_wire` pass unmodified under `V1` and `Dual`.

**CA3 — leaf**

- Decoder, verify, dispatch, tag, emit.
- `leaf/tests/fixture_parity.rs` extended to v2, with the v2 fixtures mirrored into `leaf/src/test_vectors/`.
- Fixtures replayed in the `leaf-wasm` headless-Chromium job.

**CA4 — rollout and v1 retirement**

| Release | Default |
|---|---|
| N | `V1` (receivers accept v2) |
| N+1 | `Dual` |
| N+2 | `V2` |

- v1 acceptance is removed on the Part B B2 deprecation window (decision D7
  there).
- CLI `--format`.
- Per-format counters.
- A note in `docs/BEHAVIOR.md` / `CAPABILITIES_SCHEMA.md`.
- Release notes, mirrored with `bun run sync:releases`.

**CA5 — optional: skip unchanged chunks**

- **Push side:** an origin skips chunks whose digest it has already sent to
  that peer this session.
- **Pull side:** a receiver missing a chunk asks the sender for it.

This turns a refresh with unchanged capabilities into a single head packet. Do
it only if CA0's numbers show refresh bandwidth matters.

---

## Done means

- Oversized announcements are reported (CA0), and with v2 they are delivered
  over UDP, up to the D5 cap.
- Core and leaf share one v2 codec with golden vectors from both directions,
  verified natively and in wasm.
- v2 signs a versioned domain tag and `sig_alg`, which closes this row of
  Part B B2.
- Per-hop JSON re-serialization is gone on v2. Certificate re-verification on
  unchanged refreshes is gone once the shared cache exists. Bench numbers before
  and after are recorded.
- A composite post-quantum signature plus a post-quantum owner cert fits
  (head ≤ 1 packet, cert as a chunk). So
  [`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md) can sign
  announcements with no further format work.
- External JSON APIs are unchanged: fold queries, bindings, the leaf's
  `query_json`, and the CLI document while v1 lives.

## Decisions needed from the owner

| # | Decision | Recommendation |
|---|---|---|
| D1 | How announcements exceed one packet | Content-addressed chunks under a signed head. Extending UDP fragmentation to subprotocol packets is the alternative: more general, but a transport change, and it gives no cert or refresh caching. |
| D2 | Frame id | New `0x0C05`; leave `0x0C00` untouched until v1 is retired. |
| D3 | Codec home | Hand-written codec in `net-mesh-wire`, shared by core and leaf; crypto via the B0 `sig` layer. |
| D4 | Chunk digest | BLAKE2s-256 (already in the wire crate). |
| D5 | Body cap | 64 chunks per announcement (~512 KiB), plus a per-origin pending budget. This bounds the wire well below the fold's 2 MiB tag-data cap. |
| D6 | CA0 behaviour for an oversized v1 | Warn + counter + flag in the announce result now. Becomes a typed error only once v2 offers a remedy. |
| D7 | Rollout defaults | `V1` → `Dual` → `V2` over three releases. |
| D8 | CLI document format | Keep v1 JSON while v1 is accepted; add `--format v2`. |

## Not in this plan

- **The fold envelope `SignedAnnouncement<P>`** (`0x1000`, postcard, no domain).
  It is a separate Part B B2 row. Merging capability state onto the fold path
  is possible later, but not required.
- **Tag compression or a shared tag dictionary on the wire.** Tag text
  dominates large announcements, but a dictionary needs shared state between
  peers.
- **Post-quantum signatures themselves** and the identity change. This plan
  only leaves room for them (`sig_alg`, the `key` chunk).
- **`ScopedCapabilityAnnouncement` (`0x0C04`)**, which already has a version
  byte and a signed domain.
- **Changing what is announced:** tags, the metadata strip, allow-list
  semantics, TOFU, routing from announcements.
