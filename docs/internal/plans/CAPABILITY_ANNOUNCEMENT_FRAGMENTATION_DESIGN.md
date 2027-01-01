# Capability announcements as signed entry parts (design note)

## Status

**Design: refined option C, per owner direction 2026-12-14. Decisions taken 2026-12-14 (all as recommended). Slices 0–9 implemented 2026-12-14 (the transition release: parts on by default); slices 10 and 11 are later releases. Slice 11 designed and implemented 2026-12-16 (section "Slice 11: org-scoped announcements on parts"); the owner took decisions S11-1..S11-6 as recommended the same day. Decision 1A (parts renewed at each keep-alive) landed for the public plane in #1622 and for the org plane, with the relay gate's in-share eviction, on `parts-org-renewal` 2026-12-17 (section "Decision 1A on the org plane, and eviction inside a full share").** Written 2026-12-14 against `ba881b936` (master). No code has changed yet. Implementation follows "The slices", in order, and each slice is marked done there as it lands.

- **The problem.** DISC-01 of [`../misc/BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md) was resolved the same day by refusing an announcement that does not fit one packet (`83e995dc7`, `a66f3b887`). The audit's repair direction offered "implement end-to-end announcement fragmentation" as the alternative. This note designs that alternative.
- **History.** The first draft of this note (`1e08ff586`) compared three designs and recommended B, a signed head with a content-addressed body. The owner chose C, independently signed partitions, with the ten refinements below. They are requirements. This revision designs refined C. It keeps A and B as alternatives considered, with the reason each was not taken.
- **Paths.** Paths are relative to `net/crates/net/` unless they start with `docs/` or `.github/`. `mesh.rs` is `src/adapter/net/mesh.rs`; `capability.rs` is `src/adapter/net/behavior/capability.rs`. Line numbers are at `ba881b936`.

## The owner's rules (verbatim)

1. **Unit of fragmentation is the entry, not the byte.** An announcement is a set of complete capability entries; each part is a well-formed datagram carrying whole entries only. No entry is ever split across parts — an entry larger than one part's payload spans its own sequence of parts, but remains one self-contained JSON when reassembled. No entry size cap; self-containment of the typed context is preserved (no schema-by-reference).
2. **Header per part, no manifest packet.** Every part carries a small fixed header. Any part arriving first establishes the frame; no part depends on another to be parseable or verifiable. No part-0, no head-of-line blocking.
3. **Per-part authenticity.** Each part signed individually. Verified at arrival. No root signature, no deferred trust.
4. **Incremental materialization.** Entries land in the capability fold as their parts arrive and verify — each entry usable immediately. No atomic set commit, no buffering-for-completeness. A partially known node is a legitimate state (identical in kind to diffs arriving over time). The only reassembly buffering is for multi-part entries, never for the set.
5. **Generation fencing.** Any part with generation g+1 from an origin invalidates all buffered partials of generation g from that origin. No interleaving of two eras of the same node.
6. **Selective re-request.** Missing parts are re-requested by (announce_id, generation, part number). Never resend the whole announcement for one lost datagram.
7. **Leaf protection is local budget, not protocol law.** Per-peer cap on concurrent partial entries (compile-time constant, oldest-dropped). A consumer may skip any entry whose declared size exceeds what it can or wants to buffer — skipping is silent and legal, same as ignoring capabilities outside its interest.
8. **The announcement set: never atomic.** Entries land one by one as their datagrams arrive; a half-arrived set is just a node with fewer known capabilities.
9. **A single multi-part entry: necessarily atomic.** Half a JSON isn't a smaller fact — there's no valid partial state of one capability's typed context. So an entry that spans parts buffers until its parts are all present, then folds in as one event, or expires by rule 10 and never existed.
10. **Timeout discipline.** Incomplete multi-part entries expire after a bounded window and are dropped without side effects; a later re-announce or diff supersedes cleanly via generation.

Below, "rule N" means this list.

## The gap

The fold accepts far larger capability sets than the wire can carry. [`CAPABILITY_FOLD_SCALE_PLAN.md`](CAPABILITY_FOLD_SCALE_PLAN.md) ("Tag cap raised: 256 → 8,192 (2026-10-08)") raised `MAX_CAPABILITY_TAGS` to 8,192 (`src/adapter/net/behavior/fold/tag_dictionary.rs:37`) because real nodes need it: 320 public services each add an `nrpc:` tag, and an MCP bridge with 1,600 tools carries about 6,400 tags. With `MAX_CAPABILITY_TAG_LEN = 256` (`:40`), that bounds one advertisement's tag data at 2 MiB.

One announcement still rides one unfragmented packet:

- `MAX_PACKET_SIZE` is 8,192 (`wire/src/protocol.rs:33`). Taking away the 68-byte header, the 16-byte AEAD tag and the 4-byte event length leaves `MAX_EVENT_SIZE` = 8,104 (`:55`).
- `MAX_ANNOUNCEMENT_WIRE_BYTES` = `MAX_EVENT_SIZE − ANNOUNCEMENT_FORWARD_HEADROOM` = 8,088 (`mesh.rs:6001-6005`). The 16 bytes of headroom are for the `"hop_count":N,` a forwarder adds.
- `check_announcement_fits` (`mesh.rs:51189-51200`) refuses an oversized signed announcement before anything is committed: "capability announcements are not fragmented; shrink its tags or metadata". It runs at announce time (`:51401`), and since `a66f3b887` also at service registration (`check_announceable`, `:51156-51184`).

So a node that outgrows one packet now gets a clear refusal, but it still cannot publish its set. The tests that motivated the 8,192 cap only work because they bypass the wire. `tool_watch_overflow_drops_deltas_and_emits_resync` (`sdk/tests/nrpc_tool_watch.rs:226`) builds its 1,600-tool announcement with `test_inject_capability_announcement`, and no peer could send it that announcement.

Other code already works around the same limit:

- Blob-heat tags are trimmed to the hottest that fit 4 KiB (`MAX_BLOB_HEAT_TAG_BYTES`, `mesh.rs:5997`).
- Dataforts directories publish no per-chunk `causal:` tags, because "capability announcements are a single datagram" (`src/adapter/net/dataforts/dir.rs:20-24`). Blob discovery probes peers one by one instead (`mesh.rs:52958-53024`).
- The MCP bridge keeps schemas out of the announcement. It carries a `tool::<id>::schema_hash` (`adapters/mcp/src/wrap/descriptor.rs:89-114`) and serves the bodies through `mcp.bridge.describe` (`adapters/mcp/src/bridge.rs:25-37`).
- Org-scoped announcements have their own 6,144-byte envelope cap (`src/adapter/net/behavior/org_scoped_ann.rs:73-93`).

## How announcements work today

### The message

`CapabilityAnnouncement` (`capability.rs:2394-2600`) has these fields: `node_id`, `entity_id` (ed25519 public key), `version`, `timestamp_ns`, `ttl_secs` and `capabilities` (a `CapabilitySet`, `:1069-1120`: a `HashSet<Tag>` serialized as a sorted vector, plus a `BTreeMap<String, String>` of metadata). The optional fields are `signature`, `hop_count`, `reflex_addr`, the three `allowed_*` lists (at most 64 entries each, `MAX_ALLOW_LIST_LEN`, `:2613`), `owner_cert`, `noise_pubkey`, `rtc_bootstrap`, `rtc_addr` and `rtc_stun_addr`.

- **Codec:** JSON only (`to_bytes`/`from_bytes`, `:2960-2983`). Every optional field is `skip_serializing_if` empty. That is how each addition kept the signed bytes of older announcements identical. A compact codec is noted as a TODO (`:2949-2959`).
- **Signing:** `signed_payload` (`:2906`) serializes a borrowed canonical view (`SignedPayloadCanonical`, `:2629-2708`) with `signature` and `hop_count` always omitted, and `sign`/`verify` (`:2929-2947`) run Ed25519 over it. The signature covers every other field. A populated new field therefore enters the transcript, and an older native node, which re-serializes through its own struct and drops fields it does not know, fails verification. `owner_cert` accepted exactly that ("fail-closed by design", `:2529-2535`).
- **Version:** `capability_version` is an in-memory `AtomicU64` that starts at 0 on each process start (`mesh.rs:16922`). Every emission, keep-alive included, bumps it (`mesh.rs:27373`). Receivers have no explicit version check: the fold replaces an origin's entry only for a higher generation (`src/adapter/net/behavior/fold/mod.rs:169-178`, generation = `version.max(1)`). The relay cache replaces a held announcement on a higher version, or when the held one has expired and the new one has a newer signed timestamp (DISC-03, `mesh.rs:47084-47107`).
- **TTL:** an emission carries `ttl_secs = 2 × max(capability_reannounce_interval, min_announce_interval)` (`mesh.rs:5127-5134`), 300 s with the defaults (150 s and 10 s, `mesh.rs:4152`, `:4165`). Forwarded announcements live for what remains of the origin-signed lifetime, with 30 s of skew allowed (`src/adapter/net/behavior/fold/capability_bridge.rs:1450-1474`).

### Emission

- `announce_capabilities` / `_with` (`mesh.rs:50757`, `:50773`), the keep-alive and change-driven re-announces (`reannounce_current_capabilities`, `:50796`) and the rate-limit bypass for authorization (`reannounce_for_authorization`, `:50823`) all go through `announce_loop`, which coalesces sends inside `min_announce_interval`.
- `augment_public_caps` (`mesh.rs:50890-51100`) adds what the node announces automatically: an `nrpc:` tag per public service; per tool `software.tool.<i>.{tool_id,name,version,stateless}` tags (`src/adapter/net/behavior/tag_codec.rs:730-763`; `<i>` is the tool's position), an `ai-tool:` tag, and `tool::<id>::*` metadata (description, input and output schemas, streaming, tags, pricing); and the transport, ack-range, fragment-reassembly and NAT tags. Blob heat is added and trimmed elsewhere (`trim_blob_heat_tags`, `mesh.rs:52035`).
- `send_emission_to` (`mesh.rs:51715`) sends the public announcement on `0x0C00`, then each owner-scoped envelope on `0x0C04`, one packet apiece. Every path uses it: broadcast, late join and unicast to relayed peers.
- Announcements are fire-and-forget datagrams. A lost one is repaired by the next keep-alive, 150 s later.

### Receive, forward, replay

- **Dispatch:** `0x0C00` frames are split into events and each goes to `handle_capability_announcement` (`mesh.rs:35088-35099`, handler `:46710`). The handler runs these steps in order:
  1. the webrtc admission gate;
  2. `from_bytes`;
  3. the blob-heat cap (`:46747`);
  4. direct-sender binding (`:46760`);
  5. dedup on `(origin, version, Option<session>)` (`:46814-46821`; the session half is DISC-04's fix, `77b39f8aa`);
  6. signature verification (`:46837`);
  7. the `entity_id → node_id` binding (`:46857`);
  8. the TOFU pin and subnet assignment, both direct and verified only (`:46891-46996`);
  9. route install, forward, reserved-metadata strip, heat filter and fold apply.

  There is no receive-side rate limit or per-origin budget.
- **Forwarding:** if `hop_count < MAX_CAPABILITY_HOPS − 1` (16, `capability.rs:2722`; `mesh.rs:47051`), the forwarder clones the announcement, bumps `hop_count` and **re-serializes** it (`:47052-47064`). The signature survives because the JSON is deterministic and `hop_count` is outside it. `forward_capability_announcement` (`mesh.rs:47336-47446`) sends to every direct peer except the sender and the next hop toward the origin (split horizon), and skips partitioned and cross-tenant peers. It builds the packet without a size check (`wire/src/pool.rs:334-365` asserts only the event count).
- **Replay:** verified announcements of other origins are held in `relay_announcements` (`mesh.rs:3214`). `replay_relay_announcements` (`:47453-47542`) re-sends them to a newly attached peer, 250 ms and 2 s after the attach.
- **Fold:** `translate_announcement` (`capability_bridge.rs:1549-1609`) makes one fold entry per origin, and every announcement **replaces the origin's whole set** (`fold/mod.rs:409-538`). The tag dictionary admits all or nothing against a budget of 1,000,000 distinct tags / 64 MiB (`tag_dictionary.rs:72-93`).
- **Watchers:** `watch_tools` (`mesh.rs:38818-38960`) and the remote `tool.watch` service (`sdk/src/tool.rs:818-864`) re-query the fold on each change signal and diff. They depend on whole-set replacement: a half-applied set would read as a burst of `Removed`.

### Other receivers and producers

- **The leaf** (`leaf/`, the browser and ESP32 node) is a second writer and verifier of the format.
  - `build_announcement` is at `leaf/src/announce.rs:234`.
  - `verify_announcement` (`:365`) parses to an order-preserving `Value`, drops `signature` and `hop_count` and re-serializes (`signed_transcript`, `:344`), so a field it does not know still verifies.
  - It never forwards (`:49`). It keeps the newest announcement per origin in an `AnnouncementStore` with no origin cap (`:459`).
  - It sends its own announcement as a *reliable* `0x0C00` subprotocol frame (`leaf/src/node.rs:3202`). That path fragments transparently up to 64,832 bytes and has no size check.
- **Golden vectors:** `tests/cross_lang_wire/capability_announcement{,_rtc,_leaf}.json` pin the one-document JSON form. Identical copies are in `leaf/src/test_vectors/`. They are checked by `tests/cross_lang_wire.rs`, `leaf/tests/fixture_parity.rs` and `leaf/tests/wasm_leaf.rs`. No binding parses announcement bytes: Node, Python and Go pass a `CapabilitySet` to the core.
- **Third producer:** `net-mesh cap announce` (`cli/src/commands/cap.rs:436-452`) signs and writes `to_bytes()` with no wire-size check.
- **Unaffected:** pingwave summaries carry only a hash, version and 8 bytes (`src/adapter/net/behavior/proximity.rs:21-80`). Sensing frames have their own 4 KiB cap (`src/adapter/net/behavior/sensing/wire.rs:80-107`). Subnet gateways never look at `0x0C00` (`src/adapter/net/subnet/gateway.rs:319-393`).
- **CI:** no `ci.yml` floor or REQUIRED name covers the announcement receive path. `capability_broadcast` and `capability_multihop` run in the capability step (`.github/workflows/ci.yml:1428-1429`). `capability_announcement_from_bytes` is a nightly fuzz target (`.github/workflows/nightly-fuzz.yml:52`).

### Gaps found on the way

These exist today. Each needs closing whatever is decided below.

1. **A leaf can get an oversized announcement into the native mesh.** A browser leader tab announces the union of its followers' capabilities (`leaf/src/leader.rs:1866-1870`), and the leaf fragments a large announcement instead of refusing it. The anchor's RTC ingress reassembles any subprotocol (`src/adapter/net/rtc/fragment.rs`), verifies it, folds it, then forwards it re-serialized with no size check. Every UDP receiver refuses a packet whose `payload_len` is over `MAX_PAYLOAD_SIZE`, so the forward is lost silently. This was established by reading the code, not by a test.
   - **Measured at slice 0 (the code wins):** the anchor does not get that far. The `0x0C00` arm of `process_local_packet` (`mesh.rs:35088`) returns before the RTC reassembly (`reassemble_rtc_fragments`, called further down the same function), so each fragment of the group is handed to `handle_capability_announcement` on its own and fails to decode. The oversized leaf announcement is neither folded nor forwarded: it is lost silently at the first hop (`rtc_repairs::an_anchor_neither_folds_nor_forwards_a_fragmented_leaf_announcement`). The leaf-side refusal is therefore the fix that matters; the forwarder guard stays as the bound for any ingress that ever does deliver such an event.
2. **`cap announce` emits files no peer could receive** (no size check).
3. **Org-scoped envelopes that are too large are dropped silently.** A seal failure (`DescriptorTooLarge`) only logs and drops the envelope for that round (`mesh.rs:25943-25948`, `26075-26080`), and the caller is not told.
4. Unrelated, noticed in passing: the leaf emits `{"type":"announcement","announcement":{…}}` (`leaf/src/node.rs:272-273`), but the browser TS decoder reads `node_id`, `capabilities` and `verified` from the top level (`browser-ts/src/events.ts:256-263`), and its test uses a flat fixture.
   - **Closed in slice 7:** the decoder reads the nested object, and its test runs on the leaf's own strings (a Rust-generated fixture).

## The numbers

Measured with the script in the appendix (`node ann_size.mjs`). It reproduces `serde_json`'s output for an announcement: sorted tag array, sorted metadata, hex entity id and signature, no owner cert. It packs synthetic sets of each kind.

There are two vocabularies:

- **Templated** names come from a 20-word list. They repeat a lot, so they flatter compression.
- **High-entropy** names come from 4,000 random pseudo-words. They understate compression, because real English compresses better.

A real set sits between the two. "Packets" is `⌈bytes / 8,088⌉`.

| Capability set | Signed JSON | Packets | deflate (templated / high-entropy) | brotli-11 (templated / high-entropy) |
|---|---|---|---|---|
| Bare node: 11 hardware/NAT/transport tags | 630 B | 1 | 1.6× | 1.8× |
| 150 public services | 6,599 B | 1 | 6.1× / 2.3× | 7.1× / 2.5× |
| 320 public services | 13,480 B | 2 | 9.3× / 2.5× | 11.0× / 2.6× |
| 1,000 public services | 41,020 B | 6 | 14.1× / 2.8× | 18.9× / 2.9× |
| 50 tools, tags only | 10,716 B | 2 | 6.8× / 5.1× | 8.9× / 6.2× |
| 1,600 tools, tags only | 343,110 B | 43 | 11.5× / 5.1× | 29.9× / 9.2× |
| 40 MCP-bridge tools (7 metadata keys, schema hash inline) | 31,504 B | 4 | 5.0× | 6.1× |
| 20 tools with description + 5-property input schema | 19,990 B | 3 | 7.5× / 2.9× | 9.6× / 3.1× |
| 200 tools with description + 5-property input schema | 196,139 B | 25 | 24.4× / 3.4× | 42.9× / 4.1× |
| 8,192 shortest distinct tags | 48,450 B | 6 | 2.7× | 12.6× |

Per item on the wire:

| Item | Bytes on the wire |
|---|---|
| Public service (37-byte `nrpc:` name, plus quotes and a comma) | ~40 |
| Tool, tags only (six tags) | ~200 |
| MCP-bridge tool | ~770 |
| Tool with an inline schema | ~980 |

**What fits in 8,088 bytes today** (next to a bare node's fields):

| Kind | Fits |
|---|---|
| Public services | 186 |
| Tools, tags only | 36 |
| MCP-bridge tools | 9 |
| Tools with an inline 5-property schema | 7 |

**Who hits the limit:**

- MCP bridges: a GitHub-style MCP server exposes 40+ tools, which is about four packets.
- Tool hosts that serve schemas inline through `serve_tool`.
- Service gateways and aggregators with more than ~190 public services.
- Browser leader tabs with many followers (gap 1).

The fold's limits are 8,192 tags and 2 MiB of tag data. That is 6 to 260 packets, depending on tag length.

**The same sets as entry parts.** This is an estimate, not a measurement of an implementation. `node parts.mjs` (appendix) encodes each item as the entry record of §2 below, packs whole records into parts, gives an oversized record its own run of slices, and adds the per-part header and signature (121 bytes; 137 on a slice). The entry form is smaller than today's JSON, because the receiver derives the `nrpc:`, `ai-tool:` and positional tool tags from the entry (§1) instead of receiving them, and the entity id and signature move into the binary header.

| Capability set | Entry records | Parts of ≤ 1,144 B | Parts of ≤ 8,104 B |
|---|---|---|---|
| Bare node | 283 B | 1 (404 B) | 1 (404 B) |
| 320 public services | 13.2 KB | 14 (14.9 KB) | 2 (13.4 KB) |
| 1,000 public services | 40.7 KB | 41 (45.6 KB) | 6 (41.4 KB) |
| 1,600 tools, no schema | 130 KB | 133 (146 KB) | 17 (132 KB) |
| 40 MCP-bridge tools | 17.2 KB | 21 (19.7 KB) | 3 (17.5 KB) |
| 200 tools with description + 5-property schema | 160 KB | 201 (184 KB) | 21 (162 KB) |
| One tool with a ~9 KB schema | 8.9 KB | 10 (10.2 KB) | 3 (9.3 KB) |

## Precedents in the tree

- **Transport fragmentation.** `MAX_FRAGMENTS_PER_GROUP` = 8 pieces gives `MAX_FRAGMENTED_EVENT_SIZE` = 64,832 bytes. The limit is structural: `fragment_offset` is a `u16` byte offset (`wire/src/protocol.rs:57-80`).
  - The native sender fragments only toward a peer that advertises `net.stream.fragment_reassembly@1` **and** is reached over RTC (`mesh.rs:729-772`). Native UDP never reassembles.
  - Receivers hold at most 8 groups per session (about 507 KiB) with a 2 s group TTL (`src/adapter/net/rtc/fragment.rs:128-164`; the leaf mirrors this in `leaf/src/frame.rs:75-126`).
  - It is hop-by-hop and RTC-only, and it tops out at 64 KiB.
- **Large nRPC responses** (`src/adapter/net/cortex/rpc_large_response.rs:10-14`): 4 KiB chunks, a 1 MiB maximum and an 8 MiB aggregate per caller, sent reliably on the request's own session. It requires `cortex`.
- **Dataforts blob transfer** (`src/adapter/net/dataforts/blob/transfer.rs:158-206`): content addressed by BLAKE3. Any connected holder serves a chunk. Data rides a reliable stream and the hash is checked at the end. It requires `dataforts`.
- **The MCP describe pattern** is "announce a hash, fetch the body from the announcer", cached by hash. It is the shape of alternative B, and what rule 1 rules out ("no schema-by-reference").
- **Migration snapshot chunking** (`src/adapter/net/compute/orchestrator.rs:779-1006`): 7,000-byte chunks as unreliable subprotocol packets, one reassembly per daemon with a 64 MiB budget. A lost chunk stalls the reassembly until the 300 s age sweep. It is the failure mode rules 6 and 10 exist to avoid: one lost datagram must cost one re-request, and an incomplete entry must expire, not stall.
- **Org-scoped envelopes** (`0x0C04`): several independently sealed packets per emission, one per audience (`mesh.rs:25921-26080`). This is the existing precedent for several independently protected packets per emission, which refined C generalizes.


## Requirements beyond the rules

The rules settle the shape. These carry over from the first draft, and the design is checked against them:

- **Authentication does not weaken.** Everything a receiver applies is covered by the origin's Ed25519 signature. The TOFU pin is still taken only from a direct, verified message.
- **Receiver memory is bounded** per peer, per origin and in total. Rule 7 makes the partial-entry bound local, and the fold's own budgets still apply.
- **No new amplification.** A small inbound message cannot make a node send an unbounded amount.
- **Multi-hop works:** 16 hops, split horizon, replay to late attachers, and repair for receivers with no session to the origin.
- **Keep-alives are cheap.** Refreshing an unchanged large set every 150 s must not move the set.
- **Mixed-version behaviour is stated**, whether or not compatibility is kept (decision 11).
- **The leaf, browser and ESP32 participate within their memory.** The ESP32 profile has 200–300 KiB of free heap and ~11 KiB per session ([`ESP32_LEAF_PROFILE_PLAN.md`](ESP32_LEAF_PROFILE_PLAN.md):5, :158).

## The design

### 1. Entries

An **entry** is one self-contained fact about the origin, identified by `(scope, kind, id)`:

- **`scope`** is the announce stream. It is 0 for the public announcement (§2).
- **`kind`** is a small enumeration.
- **`id`** is a stable name chosen by the origin: a tool id or service name, never a position. It is at most 255 bytes, which every current id fits (tags are already capped at 256, `tag_dictionary.rs:40`).

The entry's body is one JSON object that needs nothing else to be understood (rule 1).

| Kind | `id` | Body | Projects to (receiver side, §9) |
|---|---|---|---|
| `node` | `""` (one per scope) | Hardware, software and model-free system tags (transport, ack ranges, fragment reassembly, NAT, `subnet:`, `group:`, `scope:`, region); `reflex_addr`; `noise_pubkey`; `rtc_bootstrap`, `rtc_addr`, `rtc_stun_addr`; the three allow-lists; `owner_cert` | The tags and typed fields `translate_announcement` fills today (`capability_bridge.rs:1549-1609`) |
| `service` | service name | `{}` (room for per-service fields later) | `nrpc:<name>` |
| `tool` | `tool_id` | The whole typed `ToolCapability` plus its descriptor: name, version, requires, estimated time, stateless, description, input and output schemas, streaming, tool tags, pricing terms, bridge fields (`compat_tier` … `schema_hash`) | `ai-tool:<id>`, `nrpc:<id>` if served, the `software.tool.<i>.*` tags, and the `tool::<id>::*` metadata keys |
| `model` | model id | The typed `ModelCapability` | The `software.model.<i>.*` tags |
| `tags` | a namespace (`heat`, `causal`, `user`, …) | `{"tags": [...]}` | Those tags |
| `meta` | metadata key | `{"value": "..."}` | That metadata key |

**Today's `CapabilitySet` maps onto entries as follows:**

- **Tags with a typed owner** go into that owner's entry: the hardware/software axes and system tags into `node`, and `nrpc:<svc>` into `service`. The tool and model tags go into `tool`/`model`.
- **Everything else** goes into a `tags` entry keyed by namespace, the text before the first `:` or `.`. Untyped user tags go into `tags`/`user`. Blob heat gets its own entry, `tags`/`heat`, so heat churn changes one small entry (§6). Its 4 KiB trim (`MAX_BLOB_HEAT_TAG_BYTES`) is no longer needed and can go.
- **Tool metadata** (`tool::<id>::*`) moves into the tool's entry. No schema-by-reference: the schema travels inside the entry, however large (rule 1). Other metadata keys become `meta` entries.
- **Positional tags** (`software.tool.<i>.*`, `tag_codec.rs:730-763`; models alike) are *not* sent. Positions are not identities: inserting a tool renumbers every later one, which would rewrite many entries for a one-tool change. The receiver derives them for its compatibility views (§9, decision 6).

**Announcement-level fields.** With no part 0 (rule 2), each field must either repeat in every header or ride in an entry.

- **Every header carries** only what per-part verification needs (rule 3): the 32-byte `entity_id`. `node_id` is derived from it, the same binding `mesh.rs:46857` checks today.
- **The `node` entry carries the rest.** Repeating it all would cost every part:

  | Field | Bytes |
  |---|---|
  | `noise_pubkey` | 32 |
  | `reflex_addr` | ~18 |
  | The RTC fields | ~60–80 |
  | `owner_cert` | ~156 binary (~400 as JSON) |
  | The allow-lists | up to 3 × 64 × 8 = 1,536 |

  That is 300 to 2,000 bytes per part. On a 1,144-byte part, that is up to the whole payload.
- **`ttl_secs` and `timestamp_ns`** become one header field, the part's absolute `expiry`.
- **`version`** becomes the `(era, revision)` pair (§4).
- **`hop_count`** stays outside the signature (§3).

**Which receive-side effects fire on what.** Today all of these fire together, on one verified announcement (`mesh.rs:46891-47043`).

| Effect | Fires on |
|---|---|
| TOFU entity pin and `origin_hash` index | Any part that verifies, with `hop_count == 0` and a derived `node_id` equal to the session peer. Every part is signed, so the first one to arrive pins (rule 2). |
| Route to the origin (metric `hop_count + 2`) | Any verified forwarded part |
| Noise key, RTC fields, reflex address (session setup, hole punching) | The `node` entry landing |
| `peer_subnets` sidecar (`mesh.rs:46993`) | The `node` entry landing (subnet tags are in it) |
| Ack-range and fragment-reassembly transport capabilities | The `node` entry landing |
| Allow-lists (`may_execute`, caller-side narrowing) | The `node` entry landing |
| Ownership projection (OA-1) | The `node` entry landing, with a cert that verifies (`capability_bridge.rs:385-481`) |
| Discovery of a tool, service or model | Its entry landing |

**Semantic dependencies remain** even though parsing and verification are independent.

- **Ownership.** An origin's tool entries are org-owned only once its `node` entry, carrying the cert, is present. The fold computes ownership per origin, at query time, over the union (§9), so "applied when both are present" falls out of the data model. Until the `node` entry lands, the origin reads as unowned, which is safe: owner filters are positive.
- **Allow-lists.** Until the `node` entry lands, allow-lists read as empty, which is the permissive default (`capability_bridge.rs:1160-1170`, `:1206-1212`).
  - This is harmless for admission: `may_admit` reads the callee's own entry, which is always complete locally (`capability_bridge.rs:1222-1240`).
  - It is a false positive for caller-side narrowing, which "admits nothing" but wastes a call. The eligibility floor under "Risks" removes it.

The `node` entry is emitted first in every era, which helps without creating a dependency: nothing needs it to parse or verify.

The owner suggested an owner-cert entry. Keeping the cert inside `node` is the default here, because every effect that needs the cert also needs the node's identity fields. A separate entry would save resending ~400 bytes when only the cert rotates (decision 5).

### 2. Parts

A part is one datagram. Parts ride a new subprotocol, `0x0C05` (`SUBPROTOCOL_CAPABILITY_PART`, the next free id in the `0x0C` family, `src/adapter/net/behavior/broadcast.rs:14-44`). Repair messages ride `0x0C06` (§7). Layout:

```
offset size  field                       signed
0      1     hop_count                   no   (bumped by forwarders; outside the signature, as today)
1      1     format = 0x01               yes
2      1     flags                       yes  0x01 SLICE (carries one slice of a multi-part entry)
                                              0x02 REFRESH (no entries; §5)
3      32    entity_id                   yes  origin's Ed25519 key; node_id is derived from it
35     2     scope                       yes  announce stream within the origin; 0 = public
37     8     era                         yes  the generation of rule 5 (§4)
45     4     revision                    yes  0 = the era's full emission; ≥ 1 = a diff (§6)
49     2     part_number                 yes
51     2     part_count                  yes  parts in this (era, revision); every part carries it
53     4     expiry                      yes  unix seconds; replaces ttl_secs/timestamp_ns
57     16    slice framing (SLICE only)  yes  entry_key (8) ‖ slice_index (u16) ‖ slice_count (u16) ‖ entry_len (u32)
57|73  …     payload                     yes  whole entry records, or one slice
end−64 64    signature                   —    Ed25519, §3
```

- **`announce_id`** in rule 6 is the pair `(origin, scope)`. The origin is the node id derived from `entity_id`, so it needs no field of its own.
  - **Scope 0** is the public announcement.
  - **A nonzero scope** is reserved for an org-scoped audience, carried later inside the encrypted `0x0C04` envelope (decision 10).
  - **Subnets get no scope:** they are derived from the `node` entry's tags, as today.
- **Fixed cost:** 57 header bytes (including `hop_count`) plus 64 signature bytes, 121 bytes per part. A slice adds 16, for 137.
  - **Today:** about 300 bytes of envelope per announcement (hex entity id and signature, ids, timestamps), paid once.
  - **At 1,144-byte parts:** 10.6% per part.
  - **A refresh part:** 121 bytes in total.

**Entry records.** An unsliced part's payload is a sequence of whole records:

```
record = kind (u8) ‖ rflags (u8: 0x01 TOMBSTONE) ‖ id_len (u8) ‖ id ‖ body_len (u32) ‖ body (JSON, absent for a tombstone)
```

A part never carries part of a record (rule 1). A record larger than one part's payload goes alone into `slice_count` consecutive SLICE parts:

- **`entry_len`** is the record's total length, the declared size rule 7 lets a receiver skip on.
- **`entry_key`** is the first 8 bytes of BLAKE2s-256(`"net.cap.entry.v1" ‖ scope ‖ kind ‖ id`). BLAKE2s rather than BLAKE3 because `net-mesh-wire`, the leaf and the core all already depend on `blake2`, while BLAKE3 is optional in the core (`dataforts`, `Cargo.toml:339`). After reassembly, the receiver recomputes it from the record and drops the entry on a mismatch.
- **The slices** together are one self-contained record (rule 1).

**Part size.** Decided (decision 8): a part datagram of at most 1,232 bytes, the IPv6 minimum MTU of 1,280 less 48 bytes of IP and UDP headers. That leaves a part of at most 1,144 bytes after the 68-byte Net header, the 16-byte AEAD tag and the 4-byte event length.

- **Native UDP today relies on IP fragmentation** for its 8 KB packets, and nothing in the code says so. One lost IP fragment loses the whole datagram.
- **On Linux batched ingress, sending over the MTU may fail outright:** the socket sets `IP_PMTUDISC_DO` ("Disable fragmentation", `src/adapter/net/linux.rs:537-545`). That is untested.
- **Entry-granular framing makes MTU-sized parts natural,** and selective re-request (rule 6) makes small parts cheap to repair.
- **The cost is header overhead:**

  | | Overhead | Parts for the 200-tool set |
  |---|---|---|
  | 1,144-byte parts | 10.6% | 201 |
  | `MAX_EVENT_SIZE` parts | 1.5% | 21 |

  Mostly it shows up as more signatures.

### 3. Signing

Each part is signed on its own. It is verified on arrival (rule 3), and nothing is ever trusted later on the strength of another part.

```
signature = Ed25519(entity_key, "net.cap.part.v1" ‖ part[1 .. end−64])
```

The signature covers every byte except `hop_count` and itself:

- the format and flags;
- the origin (`entity_id`);
- `scope`, `era`, `revision`, `part_number`, `part_count` and `expiry`;
- the slice framing;
- the payload.

So a part cannot be moved into another era, revision, part position, stream or origin. A slice cannot be spliced into another entry, because `entry_key`, `slice_index`, `slice_count` and `entry_len` are all signed, and the reassembled record must hash to `entry_key`. The domain string keeps these signatures disjoint from the entity key's other uses: announcements today, org certificates and grants.

**Replay.**

- **Duplicates** of a part are dropped by the per-part dedup key `(origin, scope, era, revision, part_number)`, before verification.
- **An old era** is refused once a newer era is held (§4).
- **A replayed part of the current era and revision** is a duplicate.
- **A replayed refresh** cannot extend anything past its own signed `expiry`.

**Cost.** One signature per part, where today there is one per announcement.

- **Signing:** a full 200-entry emission at 1,144 bytes is about 200 Ed25519 signatures, a few milliseconds native.
- **Verification:** each receiver verifies every part it accepts, as today per announcement. ed25519-dalek's batch verification is available if profiling asks for it.
- **The ESP32 leaf** signs only its own small announcement.

### 4. Generations

The *generation* of rule 5 is the **era**. An era is one full emission of the origin's entries under one stream. Within an era, the origin publishes changes as numbered **revisions** (diffs, §6). Rule 5 then reads: a part of era g+1 drops every buffered partial of era g from that origin. Decision 1 asks whether diffs should bump the generation themselves instead; §6 shows what that costs.

**Monotonic across restarts.** Today `capability_version` starts at 0 in every process (`mesh.rs:16922`, bumped at `:27373`). That is why DISC-03 and DISC-04 needed special handling: a restarted origin's honest low version looks stale. The options:

1. **Wall-clock era (decided, decision 13):** `era = max(previous_era + 1, unix_time_ms)` when the node starts and whenever it starts a new era. No state is persisted. The core `MeshNode` has no data directory (`MeshNodeConfig` carries none), so a persisted counter would need one. A restart produces a higher era unless the clock has stepped back further than the restart took.
2. **A persisted counter:** exact, but it needs a state directory and a write before every new era. Bindings and the browser would each need a store.
3. **A random boot id plus a counter:** no ordering between boots, so it cannot fence anything.

A receiver applies two guards to the wall-clock era:

- **An era from the future** (more than the 30 s skew already allowed, `capability_bridge.rs:1450-1474`, ahead of the receiver's clock) is accepted but not extended by refreshes past its own `expiry`. A fast clock costs the origin, not the mesh.
- **A *lower* era** is accepted only when every held entry from that origin has expired. This is DISC-03's rule ("an expired held announcement yields to a lower version", `mesh.rs:47084-47107`), moved from versions to eras. With wall-clock eras it is needed only after a clock step-back.

DISC-04's direct dedup, keyed by session, stops being needed for restarts, because a restart is a new era. Per-part dedup needs no session component.

**What the fence touches.** Rule 5 invalidates *buffered partials*, meaning multi-part entries in flight. **Materialized entries of era g are not dropped when era g+1 starts** (decision 3):

- Each materialized entry records the era and revision in which it was last asserted.
- Entries re-asserted in g+1 are updated in place as their parts land.
- Entries of g that g+1 does not re-assert are removed when g+1 is complete, or when their own expiry passes (§5).

"No interleaving of two eras" therefore holds for every entry and every partial: no entry is ever built from parts of two eras, and every visible entry is exactly one era's assertion. What does briefly coexist is complete era-g entries beside complete era-g+1 entries of the same origin, during the switch. That is a node in the middle of an update, the kind of state rules 4 and 8 call legitimate.

The alternative is to drop every era-g entry when the first g+1 part arrives. That makes the origin flicker to empty, and every watcher sees `Removed` for all of it, on every new era (restart, compaction).

### 5. Removal, keep-alive and completeness

This is the central tension. There is no manifest and no atomic commit, so a receiver cannot learn from any single packet that an entry is gone, or that it now knows everything.

**The resolution has three parts.**

1. **Completeness from the header.** Every part carries `part_count` for its `(era, revision)`. A receiver that keeps a bitmap per `(origin, scope, era, revision)` knows when it has every part of that emission, and which part numbers are missing. This is knowledge, not dependency: no part needs it to parse, verify or materialize. It is what selective re-request (§7) and the predicate mitigation under "Risks" run on.
2. **Removal is explicit in a diff and implicit across an era.**
   - Within an era, a revision removes an entry with a **tombstone** record (§6).
   - Across eras, an entry of era g that era g+1 does not re-assert is removed **when g+1 is complete at revision 0**, because only then does the receiver know the entry is absent and not merely late.
   - If g+1 never completes, the stale g entries leave at their own expiry, which era-g+1 refreshes do not extend.
3. **Keep-alive is a refresh part.** It is a REFRESH-flagged part with no entries. It is signed, carries the origin's current `(era, revision)` and `part_count`, and has a new `expiry`. Receiving it:
   - extends the expiry of every entry the receiver holds that was asserted in that era at or below that revision;
   - reveals any missing revision or part, which triggers a re-request (§7).

**Does a refresh part respect rule 2?** It is not a manifest. It lists nothing, and no part depends on it to be parsed, verified or materialized:

- An entry part that arrives before any refresh materializes normally, with its own signed expiry.
- A refresh that arrives before any entry part extends nothing, because there is nothing to extend.
- It is a part, with the same header, carrying zero entries.

It does give an origin a way to say "I am still here, at this state" without resending state, which is what a keep-alive is.

**The cost of each option.** Same example as the first draft: one origin with the 200-tool set, in a 50-node mesh of average degree 6, which has about 150 links, each carrying a flood once. Every 150 s:

| Keep-alive | Bytes per refresh, mesh-wide | Removals |
|---|---|---|
| (i) Re-emit the full era (new era each time) | 184 KB × 150 ≈ **27.6 MB** (≈ 23 Mbit/min) | By era completion |
| (ii) Tombstones only, no refresh | 0, but entries expire unless re-sent, so this is (i) | Explicit |
| (iii) Refresh part, plus tombstones in diffs, plus a sweep on era completion | 121 B × 150 ≈ **18 KB** | Explicit within an era; on completion across eras |

**Decided: (iii)** (decision 4). A changed tool costs one diff of one or two parts: about 1.2–2.4 KB × 150 ≈ 180–360 KB mesh-wide, once.

| | Full refetch on a one-tool change | Steady-state keep-alive |
|---|---|---|
| Alternative B | ~9 MB (each of 50 nodes refetches the 184 KB body) | ~100 KB |
| Alternative A | Re-floods the whole set | ~29 MB |

### 6. Diffs

A **revision** r ≥ 1 of era g is a diff. Its parts carry upserted entries (whole records) and tombstones, numbered 0 to `part_count − 1` for that revision. The origin produces one revision per coalesced change, at most one per `min_announce_interval` (10 s, `mesh.rs:4165`), which is today's announce coalescing.

**Merge rule: last writer wins, per entry, by `(era, revision)`.**

- An incoming record replaces the held entry only if its `(era, revision)` is higher.
- A tombstone at `(g, r)` removes the entry and is remembered until the era ends or expires, so a late record of `(g, r′ < r)` cannot bring the entry back. It is remembered for as long as it was signed for, also if a record with an earlier expiry replaces it. If it expires while the stream stands (the refreshes were missed), its revision counts as never received: the stream is not complete, and the next part or refresh of the era makes the repair client ask for that revision.
- Records within one revision never conflict: the origin emits each entry at most once per revision.

This makes parts **order-independent within an era**. A diff part may arrive before parts of revision 0, and a revision-0 part may arrive (or be re-requested) after a diff, and the result is the same set. Diffs do not need the receiver to be complete at their base. Every record is a whole fact, so applying an upsert or a tombstone to an incomplete view is valid. The view is still incomplete afterwards, and the bitmap says so.

**A receiver that is incomplete at the base** asks for exactly the missing `(g, r, part)` triples (§7). Under the era reading of rule 5, a missing multi-part entry from revision 0 can still be re-requested and re-buffered after diffs have arrived, because diffs are not a new generation. A partial is fenced only by:

- a new era (rule 5);
- a newer revision of *the same entry* starting to arrive, which supersedes it (rule 10's "supersedes cleanly");
- its own timeout (rule 10).

**If every diff bumped the generation** (decision 1, option b), rule 5 taken literally drops every in-flight multi-part partial whenever any diff arrives:

- A large entry being repaired across a stream of small heat diffs could starve.
- A multi-part entry lost before a diff could not be repaired at all until the next full emission. The receiver would have to ask for a full era, which costs much more than one re-request.

The era/revision split keeps rule 5's guarantee, that no entry ever mixes two eras, without that cost.

**Compaction.** Tombstones are held per origin until the era ends, so the origin starts a new era (a full emission) when its diff chain grows long. The default threshold is 64 revisions, or tombstones above a quarter of live entries. It also starts one on restart. An era change costs one full emission per link. That is the only time the whole set moves.

### 7. Selective re-request

Repair messages ride subprotocol `0x0C06`, on an authenticated session:

```
Want    = 0x01 ‖ origin (u64) ‖ scope (u16) ‖ era (u64) ‖ revision (u32) ‖ n (u8, ≤ 16) ‖ n × (first u16 ‖ last u16)
NotHeld = 0x02 ‖ origin ‖ scope ‖ era ‖ revision ‖ held_era (u64) ‖ held_revision (u32)
```

- **Who serves.** Any holder can answer, because parts are signed and verbatim. A receiver asks, in order:
  1. the peer that delivered other parts of that `(era, revision)`;
  2. other peers that delivered parts of it;
  3. the origin, if it has a direct session.

  A holder answers by resending the stored parts as they are. `NotHeld` tells the asker what the holder has, so an asker behind on eras learns that its request is stale.
- **How a receiver knows what is missing.**
  - The bitmap from `part_count` gives the missing parts of each revision.
  - Missing revisions show up as gaps below the revision named by any later part or refresh. For a whole missing revision, the receiver asks for the range `[0, 0xFFFF]`.
  - A receiver waits 500 ms after the last part of an `(era, revision)` arrives, then asks for what is missing, backing off up to the multi-part window (rule 10) and then until the next refresh.
- **Bounds.**
  - A `Want` names at most 16 ranges and 64 parts in total.
  - A holder serves each peer from a token bucket. The default is 256 parts per second, which bounds what a session peer can draw.
  - `Want` rides an authenticated session, so it is not an off-path reflector.
- **Cost of loss.** At 1% loss, the 201-part set loses about two parts, which costs one `Want` and two parts, not a resend (rule 6).

**Relay cache.** To answer re-requests and to replay to late attachers, a node keeps the parts it verified for each origin's *current* era and that era's revisions, verbatim. A new era evicts the old one.

- **Budget:** 64 MiB in total by default, LRU by origin. A relay over budget still forwards (§8); it just cannot serve repairs for the evicted origin.
- **This replaces `relay_announcements`** (`mesh.rs:3214`) and its expiry and DISC-03 replacement rule. Parts carry their own expiry, and §4's era rule replaces the version rule.

### 8. Forwarding

**Verify, then forward each part.** This is cut-through: a relay forwards each part as soon as it verifies, without waiting for other parts or for multi-part entries to complete. The bytes go out verbatim, with only `hop_count` bumped. Today's re-serialization (`mesh.rs:47052-47064`) and its 16-byte headroom both go away.

This is a latency advantage over alternative B, which had to hold the whole body at every hop before forwarding (store-and-forward). Here a set crosses 16 hops in 16 datagram latencies, and each entry becomes usable at each hop as soon as its parts arrive.

- **Dedup:** forwarding is deduplicated per part, on the same key as receiving: `(origin, scope, era, revision, part_number)`.
- **Split horizon, hop limit and filters:** the split horizon (the next hop toward the origin), the hop limit (`hop_count < MAX_CAPABILITY_HOPS − 1`, `mesh.rs:47051`) and the partition and tenant filters (`mesh.rs:47336-47446`) apply to every part unchanged.
- **Forward even if not kept:** a relay forwards a part whether or not it keeps the entry (rule 7 skip) and whether or not it caches the part (budget). Skipping is local; forwarding is not.
- **Late attachers:** replay to a late attacher (today `replay_relay_announcements`, `mesh.rs:47453`) sends the cached parts of each origin's current era and revisions, then the latest refresh.

### 9. Receiver state and the fold

**Per origin and scope, the receiver keeps:**

- the current era;
- per revision, a part bitmap with its `part_count`;
- the materialized entries, each with its last `(era, revision)` and expiry;
- tombstones, each with its `(era, revision)`;
- the in-flight multi-part partials, bounded per peer (§10).

**The fold changes from one whole-set entry per origin to entries per origin, with a union view.**

- **Storage:** entries are keyed by `(entry_key, origin)`. The fold's key is already `(class_hash, publisher_node_id)`, with `class_hash` "publisher-chosen" and hashed with a keyed hasher (`src/adapter/net/behavior/fold/capability.rs:1-24`, `:1013-1030`). Announcements use only `class_hash = 0` today (`capability_bridge.rs:1580-1590`). The entry key fits that slot without a key-type change.
- **Matching works on the union.** Today's query path matches per fold entry (`find_nodes_matching`, `capability_bridge.rs:1617-1660`). A filter needing tags `a` and `b` would miss an origin whose `a` is in one entry and `b` in another. The options (decision 7):
  - **(a) Decided for v1:** keep a per-origin **union payload**, today's `CapabilityMembership`, rebuilt from the origin's entries when they change. Rebuilds are coalesced to at most one per origin per 50 ms. Queries, `may_execute`, scoped queries, sensing and the tag dictionary see one entry per origin, as today, and are unchanged. A rebuild costs O(entries of that origin); at 8,192 tags, coalescing keeps a full era from turning that into O(n²).
  - **(b)** Make the index node-level, with tag → node bitmaps refcounted per (node, tag). It has no rebuild cost, but it rewrites the index and every query path.
- **Positional tags.** The union view derives `software.tool.<i>.*` and `software.model.<i>.*` by sorting entries by id. `views()`, the typed projections, and the TS and Python predicate evaluators that read a `CapabilitySet` therefore see today's shape. The positions are stable for a given set, and are not wire identities (decision 6).
- **Budgets.**
  - `MAX_CAPABILITY_TAGS` (8,192) and the tag dictionary's budget (1,000,000 tags / 64 MiB, `tag_dictionary.rs:72-93`) apply to the union.
  - An entry that would push its origin over is refused on its own and counted. The rest of the origin stays (rule 8 makes that legitimate). Today the whole announcement is refused.
  - "No entry size cap" (rule 1) is protocol-level only. The per-origin fold budget still bounds what one origin can make a receiver hold, and a single entry over a receiver's local maximum is skipped silently (rule 7).
- **Receive-side filters** run per entry as it lands: reserved-metadata stripping (`capability.rs:3008-3024`) on `meta` and tool entries, and the blob-heat authorization filter on `tags`/`heat`.
- **Watchers** get per-entry events: an entry landing, changing or being removed produces `Added`, `Changed` or `Removed` for that tool. `watch_tools` (`mesh.rs:38818-38960`) already diffs `list_tools` on `(tool_id, version)` at each fold change, so it works unchanged on the union. An implementation can feed it the changed entry keys directly to avoid the re-list. `tool.watch`'s `Resync` on overflow is unchanged.
- **The pingwave summary's `capability_version`** (`src/adapter/net/behavior/proximity.rs:21-80`) becomes a hash of `(era, revision)`.

### 10. Leaf, browser and ESP32 (rule 7)

The leaf becomes a full participant under local budgets:

- **Verify each part** (§3). This is simpler than today's JSON transcript re-serialization (`leaf/src/announce.rs:344-406`): a domain string and the signed bytes, already in hand.
- **Materialize entries** into its `AnnouncementStore` (`leaf/src/announce.rs:459`), which becomes per-entry. It gets a per-origin entry cap and an origin cap, which it lacks today.
- **Buffer multi-part entries** in at most `MAX_PARTIAL_ENTRIES_PER_PEER` (a compile-time constant), dropping the oldest. Skip silently any entry whose declared `entry_len` is over `LEAF_MAX_ENTRY_BYTES`, or that is outside its interest. A browser that only needs anchors can skip every `tool` entry by kind.
- **Never forward** (unchanged, `leaf/src/announce.rs:49`).
- **Answer `Want` for its own parts only.** It keeps its current era's parts, which are small.
- **Emit its own announcement as parts.** During the transition release it also sends the legacy `0x0C00` copy when that fits one packet. The next breaking release retires the reliable, transport-fragmented `0x0C00` path (`leaf/src/node.rs:3202`). Gap 1 is closed earlier, by slice 0. A browser leader tab announces each follower's declared capabilities as entries. A follower joining or leaving is a diff, not a re-flood of the union (`leaf/src/leader.rs:1866-1870`).

Constants (decided, decision 9):

| Profile | `MAX_PARTIAL_ENTRIES_PER_PEER` | Maximum buffered entry | Multi-part window |
|---|---|---|---|
| Native | 16 | 1 MiB | 5 s |
| Browser leaf | 8 | 256 KiB | 5 s |
| ESP32 (`embedded`) | 4 | 16 KiB | 3 s |

The multi-part window is sized to cover one re-request round trip plus backoff, against the 2 s of the transport reassembler (`leaf/src/frame.rs:102`), which repairs by retransmit rather than by request. On ESP32 that bounds partial-entry memory at 4 × 16 KiB = 64 KiB per peer in the worst case. A device would typically skip `tool` entries entirely.

### 11. How the first draft's critique of C is answered, and what is still open

| The first draft's objection | Answered by | Still open |
|---|---|---|
| The fold must merge partitions into one entry per origin; a tool moving between partitions flickers `Removed`/`Added` | Entries are keyed by stable id, not by partition. A tool is one entry for its whole life, so there is nothing to move between partitions. The fold keeps per-entry storage and a per-origin union view (§9). | The union rebuild's cost on very large origins (decision 7; measured in slice 8). |
| A half-updated set is visible | Rules 4 and 8 make it legitimate by definition. Rule 9 keeps each entry whole, and §4 keeps each entry to one era. | Absence checks on a partly known node: see "Risks". |
| Positional tool tags need a per-partition index space | Positional tags are no longer sent. The receiver derives them for compatibility views (§1, §9). | Whether to keep deriving them, or move SDKs to id-keyed tags (decision 6). |
| One item must fit one packet | Rule 1's multi-part entries: a 9 KB schema is 10 slices at 1,144 bytes, atomic by rule 9. | Very large entries cost local buffer memory; rule 7 lets receivers skip them silently. |
| P signatures per change | Accepted by rule 3. A diff signs only its own parts. | Throughput of a full era on slow signers (the ESP32 signs only its own small set). |

## Risks the rules create

- **Absence checks on a partly known node.** `Predicate` has `Not` (`src/adapter/net/behavior/predicate.rs:217`, evaluated at `:1365`). So `Not(MetadataEquals("decommissioning", "true"))` is true of an origin whose `meta`/`decommissioning` entry has not landed yet. The same applies to placement filters built on predicates, to the empty allow-list default (§1), and to scope tags in the `node` entry. Positive matching is safe: a missing entry can only make a positive predicate false. The options (decision 2):
  - **(a) Decided: Kleene (three-valued) evaluation, plus an eligibility floor.**
    - An origin is **complete at `(g, r)`** when its bitmaps show every part of era g, revisions 0..r, where r is the highest revision seen in any part or refresh.
    - For an incomplete origin, a leaf predicate that evaluates false becomes `Unknown`. `Not(Unknown)` is `Unknown`, `And` and `Or` follow Kleene logic, and a query returns only origins that evaluate `True`.
    - A positive query still matches the moment the entries it needs land (rule 4 preserved). A query with negation waits for completeness.
    - Separately, an origin is not a query candidate at all until its `node` entry has landed. That entry carries hardware, allow-lists, scope and subnet tags, so it gives no false positives through the permissive defaults.
    - The Rust `Predicate` evaluator gets the three-valued path. The TS and Python SDK evaluators (`sdk-ts/src/capability-enhancements.ts`, `sdk-py/src/net_sdk/capability.py:1268`) and the `tests/cross_lang_capability/predicate_eval.json` vectors gain the same cases. Capability snapshots handed to SDKs carry a `complete` flag.
  - **(b)** Exclude incomplete origins from any query containing `Not`. Simpler, but stricter: an origin that lost one part of an unrelated tool is invisible to every negated query until it is repaired.
  - **(c)** Accept the false positives and document them. Not recommended: `decommissioning`-style negations exist to keep traffic away from a node.
- **Replay and splicing.** These are covered by signing every header field (§3) and by era monotonicity (§4). The residual risk is a captured part replayed after the origin's clock steps back far enough. It is bounded by the lower-era rule, which accepts a lower era only once everything held has expired.
- **Verification cost as a DoS.**
  - Each part costs one Ed25519 verification before it can be rejected, as each announcement does today. There is still no receive-side rate limit (`mesh.rs:46710` onwards).
  - A peer sending signed-looking garbage at line rate costs a verification per ~1 KB instead of per ~8 KB.
  - Decided (decision 12): a per-session budget of 2,000 part verifications per second. Parts over the budget are dropped before verification and counted.
- **An origin declaring huge entries.** It costs a receiver at most its local budget: `MAX_PARTIAL_ENTRIES_PER_PEER` × maximum buffered entry, oldest dropped (rule 7). Entries over the local maximum are skipped silently. Fold budgets bound what materializes.
- **Era churn.** An origin starting eras rapidly makes receivers drop partials and re-sweep. That costs the origin's own visibility, not others'. Relays cache one era per origin, so churn does not grow their caches.
- **Part size and IP fragmentation.** Decided: 1,232-byte datagrams (§2), which removes the dependency on IP fragmentation and the `IP_PMTUDISC_DO` question for announcements.
- **Mixed-version meshes.** See Compatibility. An announcement format change touches identity: today the TOFU pin that channel auth relies on (the H3 origin binding, `mesh.rs:50806-50812`) comes from a verified direct announcement. A hard break therefore breaks more than discovery between old and new nodes.
- **SDK predicate evaluators.** Three implementations (Rust, TS, Python) must agree on the three-valued semantics. The cross-language predicate vectors are the guard.

## Compatibility

Three options (decision 11):

- **(a) Hard break.** Every announcement becomes parts; `0x0C00` is no longer sent or accepted. It is one model and one code path, and the owner has accepted hard breaks before (MDB-09, `../misc/BUG_AUDIT_2026_11_14.md:4846-4848`). But an old node and a new node would neither discover nor *pin* each other, so channel-auth origin binding between them fails, not just discovery. A mesh must upgrade at once.
- **(b) Transition release (decided).** New nodes accept both forms. A legacy `0x0C00` announcement is split into entries locally and materialized as one era: era = its `version`, revision 0, complete by definition. New nodes emit parts always, and also emit the legacy `0x0C00` announcement when the set still fits one packet (`check_announcement_fits` as today).
  - Old nodes keep seeing small sets, and pins keep working.
  - Large sets are visible only to new nodes, which is no regression.
  - A new receiver that has verified any part from an origin ignores that origin's `0x0C00` thereafter.
  - The next breaking release removes `0x0C00` emission and acceptance, and the three legacy golden vectors.
- **(c) Permanent dual stack.** Small sets on `0x0C00` forever, large on parts. Every receiver would have to reconcile whole-set replacement against per-entry state for an origin whose set crosses the threshold in either direction. Not recommended.

## Alternatives considered

- **A. Byte-fragmented announcement (push).** The first draft's A: cut the signed JSON into pieces, with one signature over the whole set or one per piece.
  - **Why not:** it fragments by byte, so no piece is a fact on its own and nothing can be applied before the whole set arrives. That contradicts rules 1, 4 and 8. With one signature it buffers unauthenticated bytes (rule 3). Every keep-alive refloods the whole set (~29 MB in the example).
- **B. Signed head with a content-addressed body (pull).** The first draft's recommendation: one signature on a head carrying a body digest, with the body fetched hop by hop.
  - **Why not:**
    - It is atomic for the whole set (contradicts rules 4 and 8).
    - It trusts the body through the head's digest, deferred trust (rule 3).
    - It moves entries by reference (rule 1's "no schema-by-reference" in spirit).
    - It stores and forwards at every hop, so a changed set crosses 16 hops at 16 fetch latencies.
    - A one-tool change refetches the whole body at every node (~9 MB in the example, against ~0.2–0.4 MB for a refined-C diff).
  - Its cheap keep-alive survives here as the refresh part (§5).
- **B2. Unsigned inventory plus pulling the whole signed announcement.**
  - **Why not:** everything that rules out B, plus fetches triggered by an unauthenticated message, and a full refetch on every keep-alive.

**Dismissed outright** (unchanged from the first draft):

- **Raising `MAX_PACKET_SIZE`.**
  - It is already above Ethernet MTU.
  - The fold's bound is far past the 64 KiB UDP maximum.
  - It is a lockstep break of every receive buffer.
- **Compression alone.**
  - It gives 2.5–4× on realistic prose-heavy sets against a gap of up to 260×. Measured above.
  - It is still worth applying per entry body later, if parts carry many prose-heavy entries.
- **A compact binary codec.** It helps by a constant factor. Refined C's binary header already takes the envelope out of the JSON.
- **Transport fragmentation over native UDP.** It is byte-level and hop-by-hop, has a 64 KiB ceiling, and puts a reassembly buffer on the hot path (`mesh.rs:729-772`).
- **Dataforts blobs or nRPC large responses as carriers.** They are feature-gated (`dataforts`, `cortex`), while discovery is core.
- **Schemas by hash, the MCP way.** Rule 1 rules it out.

## The slices

These slices are the implementation plan, in landing order. Every slice leaves master releasable:

- **Slices 1–3** add code that nothing on the wire uses yet.
- **Slice 4** adds receive handlers for subprotocols that nothing sends yet.
- **Slice 5** adds emission behind `MeshNodeConfig::capability_parts`, default **off**.
- **Slice 9** turns it on and cuts the transition release (decision 11).

**Where the code lives.** The part codec and the sans-IO receiver state go in `net-mesh-wire` (`wire/src/cap_part/`), which both the core and the leaf already depend on (`leaf/Cargo.toml:72`). The leaf therefore stops being a second, hand-written implementation of the announcement format (`leaf/src/announce.rs:15-36`). That module parses no JSON: entry bodies are opaque bytes to it. The core and the leaf each decode the bodies they use.

**Every slice exits with:**

- its witnesses green, each confirmed RED with the change reverted;
- the AGENTS.md pre-push checklist. That includes `cargo doc -p net-mesh-wire --no-deps --features json` from slice 1 on, and `(cd leaf && cargo fmt -- --check)` for slices that touch the leaf;
- this plan amended in place: mark the slice done, with the date and commit.

### Slice 0: today's gaps (independent; may land first and on its own)

- **Scope:** close gaps 1 and 2, whatever happens to the rest of the plan.
  - The native forwarder never emits a `0x0C00` datagram over `MAX_EVENT_SIZE`: it drops and counts.
  - The leaf refuses to build or send an announcement over `MAX_ANNOUNCEMENT_WIRE_BYTES`, with a typed `LeafError`.
  - `net-mesh cap announce` refuses the same.
- **Files:**
  - `mesh.rs` (`forward_capability_announcement`, `:47336-47446`; `replay_relay_announcements_once`, `:47476`);
  - `leaf/src/announce.rs` (`build_announcement`, `:234`) and `leaf/src/node.rs` (`announce_to_peer`, `:3202`);
  - `cli/src/commands/cap.rs:436-452`.
- **Witnesses:**
  - An anchor that reassembled a 20 KB announcement over RTC folds it, does not forward it, and the drop counter moves.
  - A leaf leader whose union exceeds one packet gets the typed refusal, and nothing is sent.
  - `cap announce` with 9 KB of metadata exits non-zero with the limit in the message.
- **CI and vectors:** none changed.
- **Exit:** the three witnesses are green.
- **Done 2026-12-14:** `70af4ac9b` `fix(discovery): capability parts slice 0 — no announcement over one packet is built, written or forwarded`. As landed, with the deviations:
  - `MAX_ANNOUNCEMENT_WIRE_BYTES` (and `ANNOUNCEMENT_FORWARD_HEADROOM`) moved from private consts in `mesh.rs` to `pub` in `capability.rs`, re-exported by `net_sdk::capabilities`, so the CLI refuses at the bound the node announces under. The leaf mirrors it as `announce::MAX_ANNOUNCEMENT_WIRE_BYTES` (`net_wire::protocol::MAX_EVENT_SIZE − 16`).
  - Native: `handle_capability_announcement` folds an over-packet event but neither forwards nor holds it for replay, and counts it (`MeshNode::oversized_announcement_drops`); `replay_relay_announcements_once` also filters by size.
  - The anchor witness was adapted to the code (gap 1, "Measured at slice 0"): `rtc_repairs::an_anchor_neither_folds_nor_forwards_a_fragmented_leaf_announcement` pins what really happens to a fragmented 20 KB leaf announcement (lost at the anchor, nothing reaches the anchor's UDP peer), and the forwarder guard is pinned by `mesh::fold_publisher_helpers_tests::an_announcement_over_one_packet_is_folded_but_never_forwarded`, which hands the handler the event directly (RED with the guard removed: counter, replay hold and a `0x0C00` send to the UDP peer).
  - Leaf: `LeafError::AnnouncementTooLarge { bytes, limit }` (proxy-encoded as `announcement_too_large`) from `announce::build_announcement` and `LeafNode::announce_to_peer`; a refusal consumes no version. Witness `node::tests::a_leader_union_over_one_packet_is_refused_and_nothing_is_sent` (RED for each of the two checks removed).
  - CLI: `cap announce` has no metadata flag, so its witness (`cli/tests/cap_announce.rs::cap_announce_refuses_an_announcement_over_one_packet`) fills the 9 KB with tags; it exits 2 naming the limit and writes nothing.

### Slice 1: the part codec (`net-mesh-wire`)

- **Scope:**
  - the part header of §2: encode, decode, and the signed-bytes function. Callers sign; wire has no Ed25519 dependency and gets none;
  - entry records with the tombstone flag;
  - slice framing;
  - `entry_key` (BLAKE2s);
  - the refresh part;
  - `Want` and `NotHeld` on `0x0C06`;
  - the constants: `SUBPROTOCOL_CAPABILITY_PART = 0x0C05`, `SUBPROTOCOL_CAPABILITY_REPAIR = 0x0C06`, `MAX_PART_DATAGRAM = 1,232`, `MAX_PART_BYTES = 1,144`, and the header and signature sizes.

  The core re-exports the subprotocol ids beside `SUBPROTOCOL_CAPABILITY_ANN` (`src/adapter/net/behavior/broadcast.rs:14-44`). The JSON body schemas of the `node`, `service`, `tool`, `model`, `tags` and `meta` kinds (§1) are fixed here as golden vectors, though wire does not parse them.
- **Files:** `wire/src/cap_part/{mod,header,record,repair}.rs`, `wire/src/lib.rs`, `broadcast.rs`.
- **Witnesses:**
  - Encoding and decoding round-trip for every message type.
  - A one-byte change in any signed field (format, flags, entity, scope, era, revision, part number, part count, expiry, any slice-framing field, payload) changes the signed bytes.
  - Changing `hop_count` does not.
  - A record that straddles the end of a part is refused.
  - A slice whose framing is inconsistent (`slice_index ≥ slice_count`, or `entry_len` against the slice sizes) is refused.
  - `Want` with more than 16 ranges or more than 64 parts is refused.
- **CI and vectors:**
  - New `tests/cross_lang_wire/capability_part_*.json` vectors: a single-entry part, a packed part, a three-slice entry, a tombstone, a refresh, a `Want`, a `NotHeld`, and one body per entry kind. Each carries a real Ed25519 signature from a fixed test key.
  - Copies go in `leaf/src/test_vectors/`.
  - They are checked by a wire unit test, `tests/cross_lang_wire.rs`, `leaf/tests/fixture_parity.rs` and `leaf/tests/wasm_leaf.rs`.
  - `tests/cross_lang_wire/README.md` lists them.
  - New nightly fuzz targets `capability_part_decode` and `capability_repair_decode` (`fuzz/`, `.github/workflows/nightly-fuzz.yml`).
- **Exit:**
  - The vectors verify in the core, the leaf (native) and the leaf (wasm).
  - The fuzz targets build.
  - `docs/SUBPROTOCOLS.md` and `web/src/content/docs/reference/subprotocol-ids.md` reserve `0x0C05` and `0x0C06`.
- **Done 2026-12-14:** `2c65d4e7d` `feat(discovery): capability parts slice 1 — the part codec in net-mesh-wire`. As landed, with the decisions the plan left open and the deviations:
  - **Module:** `wire/src/cap_part/{mod,header,record,repair,tests}.rs`; the core re-exports the two ids from `broadcast.rs` (`pub use net_wire::cap_part::{SUBPROTOCOL_CAPABILITY_PART, SUBPROTOCOL_CAPABILITY_REPAIR}`). No new dependency (BLAKE2s from `blake2`, errors via `thiserror`).
  - **Integers are little-endian**, as in every other `net-mesh-wire` codec (§2 and §7 do not say).
  - **Slicing is canonical**, so each slice is checkable on its own: a record is sliced only when it is over one part's payload (`MAX_PART_PAYLOAD` = 1,023), every slice but the last carries exactly `MAX_SLICE_DATA` = 1,007 bytes, and `slice_count` must be `⌈entry_len / 1,007⌉`. A slice whose index, count or data length disagrees with `entry_len` is refused.
  - **Records:** the id is at most 255 bytes of UTF-8; an upsert's body is non-empty; a tombstone keeps its `body_len` field, which must be 0. An unknown `kind` byte decodes (`EntryKind` is a `u8` newtype) so a new kind is not a hard break; unknown format, flag or record-flag bits are refused. An unsliced part carries at least one record.
  - **Refresh:** `part_number` is 0 and means nothing; `part_count` is the refreshed revision's. A refresh therefore must not be deduplicated on the per-part key `(origin, scope, era, revision, part_number)` of §3 — slice 4 keys it apart.
  - **`Want` (deviation from §7):** a revision none of whose parts has arrived is asked for as `[0, 63]`, the first `Want`-sized window, not `[0, 0xFFFF]`, which would break the 64-part bound the same section sets; the answer carries `part_count` and the asker continues from there. Ranges must be ascending and disjoint, at least one.
  - **Vectors:** six files rather than eight — `capability_part_{single,packed,slices,tombstone,refresh,repair}.json`; the packed part carries one record of every kind and so is also "one body per entry kind", and `repair` holds both `Want` and `NotHeld`. They are generated by `tests/cross_lang_wire.rs` from the codec and a fixed Ed25519 key, which also asserts on every run that the committed bytes reproduce and verify (`capability_part_vectors_reproduce_from_the_codec_and_the_fixed_key`); written only by the ignored `write_capability_part_vectors`. A third, package copy lives in `wire/src/test_vectors/` (the AEAD vector's precedent: `include_str!` may not leave the package), replayed by `cap_part::tests::the_capability_part_vectors_decode_and_re_encode_byte_for_byte` in the suite CI runs (`--features json`). The leaf verifies them natively (`fixture_parity::the_capability_part_vectors_verify_on_the_leaf`) and in wasm (`wasm_leaf::the_capability_part_vectors_replay_inside_wasm`, added to CI's `REPLAYS` roster).
  - **Entry bodies (pinned bytes, semantics owned by slice 3):** canonical JSON, compact with every object's keys sorted. `node` uses `CapabilityAnnouncement`'s own field names and serde shapes (`tags`, `noise_pubkey` as a byte array, `reflex_addr`, `allowed_nodes`, …); `tool` is `ToolCapability`'s serde form plus `"metadata"`, the `tool::<id>::<suffix>` keys by suffix; `model` is `ModelCapability`'s serde form; `service` is `{}`; `tags` is `{"tags": [...]}`; `meta` is `{"value": "..."}`. Slice 3 may regenerate them if its entry model needs another shape.
  - **Docs:** the subprotocol table lives at `net/crates/net/docs/SUBPROTOCOLS.md` (there is no root `docs/SUBPROTOCOLS.md`); both it and the web reference reserve `0x0C05`/`0x0C06`. `tests/cross_lang_wire/README.md` lists the vectors.
  - **Fuzz:** `capability_part_decode` and `capability_repair_decode` (`fuzz/` now depends on `net-mesh-wire` directly), in the nightly matrix; both assert that whatever decodes re-encodes to the same bytes. Checked with `cargo check` on stable here; the nightly job builds them under `cargo fuzz`.
  - **CI:** the wire-suite roster pins `cap_part::tests::the_capability_part_vectors_decode_and_re_encode_byte_for_byte` and `cap_part::tests::want_bounds_are_enforced`.

### Slice 2: the sans-IO receiver (`net-mesh-wire`)

- **Scope:** `CapPartReceiver`, one per `(origin, scope)` set, with no clock or IO of its own; time is passed in. It holds:
  - the current era, with the future-skew and lower-era rules of §4;
  - per-revision part bitmaps;
  - last-writer-wins by `(era, revision)` with tombstones (§6);
  - the multi-part buffer, capped per peer and dropping the oldest;
  - skip-by-declared-size;
  - the multi-part window (rule 10);
  - era fencing (rule 5);
  - the sweep when an era completes (§5);
  - refresh handling;
  - the `complete` state;
  - the list of missing parts, which drives `Want`.

  The budgets are const parameters per profile (decision 9): native 16 partials per peer, 1 MiB, 5 s. Emitted events are `EntryUpserted`, `EntryRemoved` and `CompletenessChanged`.
- **Files:** `wire/src/cap_part/receiver.rs`.
- **Witnesses** (named; the security ones go to the `retries = 0` overrides in `.config/nextest.toml`):
  - `a_multi_part_entry_never_folds_half`: two of three slices, then the window passes; no event, no stored entry, only the expiry counter moves.
  - `the_next_era_fences_partials`: era g+1's first part drops era g's partials, and a late era-g slice is refused.
  - `a_newer_revision_supersedes_an_entrys_partial`.
  - `last_writer_wins_is_order_independent`: revision-0 parts arriving after a tombstoning diff do not bring the entry back.
  - `skip_by_declared_size_is_silent`: an oversized entry is never buffered and emits no event, and the rest of the origin materializes.
  - `an_era_sweeps_only_when_complete`: absent entries leave once g+1 is complete, and stay until expiry while one part is missing.
  - `a_refresh_extends_only_its_era`.
  - `a_lower_era_waits_for_expiry`.
  - `missing_parts_name_exact_ranges`.
- **CI and vectors:** none beyond slice 1.
- **Exit:** the witnesses are green. A property test (random part order, loss and duplication over a random entry set) always converges to the origin's set once every part is delivered.
- **Done 2026-12-14:** `084e34ab3` `feat(discovery): capability parts slice 2 — the sans-IO part receiver in net-mesh-wire`. As landed:
  - **Shape:** `wire/src/cap_part/receiver.rs`, one `CapPartReceiver` for every `(origin, scope)` stream a node hears (`StreamId`), because the partial-entry cap is per delivering *peer* and has to see all of them. The caller verifies each part and derives the origin's node id; `receive(peer, origin, &Part, Now) -> PartVerdict`, events drained with `take_events()`, housekeeping with `tick(Now)`. `Now` carries a monotonic and a wall-clock millisecond: windows run on the first, expiries and era skew on the second.
  - **Profiles:** `ReceiverProfile::{NATIVE, BROWSER, EMBEDDED}` carry decision 9's numbers, plus two local bounds the plan did not name: `max_revisions` (256 per era; a part naming a higher revision is refused as `OverBudget`, which bounds bitmap memory against a misbehaving origin — origins compact at 64) and `future_skew_ms` (30 s, §4). A `KindInterest` mask lets a leaf skip kinds; a multi-part entry's kind is its first slice's first byte, so it is skipped from that slice on, before it can take a partial slot.
  - **Era (§4):** a newer era fences every partial of the older; a lower era is accepted only when everything held of the stream — entries, tombstones and the latest part expiry of its era — has expired (a stream that held only partials would otherwise let a replayed old-era slice reopen the old era). Tombstones and bitmaps end with their era; materialized entries stay until the new era's revision 0 is complete (the sweep) or their own expiry.
  - **Rule 10 and repair:** an expired or evicted partial leaves no event and no entry, and the parts it held are marked missing again, so `missing()`/`wants()` ask for them and a re-request can complete the entry (otherwise their bits would read as received and the entry could never be repaired within the era). A partial superseded by a newer revision of its entry, or fenced by an era, is dropped without that.
  - **Missing parts:** `missing()` per revision `0 ..= highest`; a revision known only from a later part or refresh is asked for as `[0, 63]` (slice 1's `Want` deviation). `wants()` splits into `Want`s within the 16-range / 64-part bounds.
  - **Witnesses** (`cap_part::receiver_tests`): the nine the plan names, plus `out_of_order_parts_converge`, `one_lost_part_is_repaired_by_one_re_request`, `the_per_peer_partial_cap_drops_the_oldest`, `kinds_outside_the_interest_are_skipped`, `refusals_change_nothing`, `a_reassembled_entry_must_hash_to_its_key`, `a_contradicting_slice_is_refused_and_the_consistent_one_still_lands`, `forgetting_a_peer_releases_its_partials`, and the exit property test `any_order_loss_and_duplication_converges_to_the_origins_set` (200 seeded cases: whole and multi-part entries, three revisions with tombstones, two peers, 15 % loss and 15 % duplication, repair rounds driven by `wants()` after the origin's refresh). The `.config/nextest.toml` `retries = 0` override the plan asks for does not apply: these are `net-mesh-wire` unit tests, which CI runs with `cargo test` (no retries); the security witnesses `a_multi_part_entry_never_folds_half`, `the_next_era_fences_partials` and `last_writer_wins_is_order_independent` are pinned by name in the wire-suite roster instead. Every witness was confirmed RED by mutation: fencing, the window, the tombstone check, skip-by-size, the sweep, the refresh era filter, the lower-era rule, re-marking released parts missing, supersession, the per-peer cap and the entry-key check each fail their witness (the property test also catches three of them).
  - **Targets:** `net-mesh-wire` with the codec and the receiver stays runtime-free (the CI dependency guard: no `tokio`, `mio`, `socket2` or `net-mesh` on the host or wasm32 graph), checks and lints for `wasm32-unknown-unknown`, and builds for `riscv32imac-esp-espidf` (`cargo +1.100.1 build --release -Zbuild-std=std,panic_abort`). No new dependency.

### Slice 3: entries, the fold and three-valued evaluation (core)

- **Scope:**
  - **The entry model.** `CapabilityEntry` and the conversion `CapabilitySet → entries` (§1). Then `entries → union CapabilitySet`, with `software.tool.<i>.*` and `software.model.<i>.*` derived by sorting on id (decision 6).
  - **The fold.** A per-entry store keyed by `(entry_key, origin)` in the `class_hash` slot (§9). The per-origin union `CapabilityMembership` is rebuilt at most once per origin per 50 ms (decision 7). Budgets are refused per entry (§9).
  - **Ownership.** The ownership projection comes from the `node` entry's cert (decision 5).
  - **Evaluation.** Three-valued evaluation in the Rust `Predicate` evaluator (`src/adapter/net/behavior/predicate.rs:1361-1460`). The `node`-entry eligibility floor applies on every fold query path (`find_nodes_matching`, `_scoped`, `may_execute`, `CapabilityQuery`) (decision 2).
  - **The `complete` flag** on core capability snapshots.
- **Files:**
  - new `src/adapter/net/behavior/capability_entry.rs`;
  - `capability_bridge.rs` (translate, queries, `may_execute`);
  - `fold/capability.rs`;
  - `predicate.rs`;
  - `capability.rs` (the `views()` path).
- **Witnesses:**
  - `CapabilitySet → entries → union` is the identity on today's three golden vectors and on the scale fixtures (1,600 tools, 320 services), positional tags included.
  - A conjunction over tags in two different entries of one origin matches.
  - `a_half_arrived_node_never_satisfies_a_negated_predicate`: with `meta`/`decommissioning` absent and the origin incomplete, `Not(MetadataEquals(...))` is `Unknown` and does not match. Once the origin is complete with the key absent, it matches.
  - An origin without its `node` entry is not a candidate for any query.
  - An entry over the tag budget is refused alone; the origin's other entries stay.
  - Tool ownership appears once the `node` entry with a valid cert lands, and not before.
  - The 50 ms coalescing holds under a 200-entry burst: at most one rebuild per window.
- **CI and vectors:**
  - Add a `MIN` floor step for `capability_entry::` in `ci.yml`, in the style of the routing floors, set to the count landed.
  - The two security witnesses are REQUIRED names with `retries = 0`.
- **Exit:**
  - The witnesses are green.
  - The existing capability, nRPC, tool-watch and sensing suites pass unchanged against the union view, which is the proof that one entry per origin was preserved for consumers.
- **Done 2026-12-14:** `7601ab709` `feat(discovery): capability parts slice 3 — entries, the per-entry store and three-valued evaluation`. As landed, with the decisions the plan left open and the deviations:
  - **Module:** `src/adapter/net/behavior/capability_entry.rs` (+ `capability_entry_tests.rs`). `CapabilityEntry { kind, id, body: EntryBody }` with one typed body per kind (`NodeBody`, `ServiceBody`, `ToolBody`, `ModelCapability`, `TagsBody`, `MetaBody`); `encode_body` (canonical JSON: compact, keys sorted, absent optionals omitted), `decode(kind, id, body)` and `validate`; `entries_from_set` / `entries_from_announcement` and `union_of`.
  - **Bodies:** slice 1's shapes are the canonical forms (`the_slice_1_vector_bodies_are_canonical_entry_bodies` decodes and re-encodes every body of `capability_part_packed.json` byte for byte), so the vectors are **not** regenerated. One field is added: a tool body's `ai_tool` flag (omitted when false), from which the receiver derives `ai-tool:<id>`.
  - **Where a tag lives** is part of the format and is checked on decode: the `node` entry takes only the namespaces in `NODE_NAMESPACES` (`hardware`, `software`, `scope`, `nat`, `transport`, `subnet`, `group`, `net`, `subprotocol`) and the whole tags `relay-capable`, `rtc-anchor`, `leaf`; a `tags` entry takes only its own namespace. So scope, subnet and group tags can arrive only in `node` (which the eligibility floor rests on), and heat tags only in `tags`/`heat` (where slice 4's heat filter runs). A positional group that does not decode to exactly one tool or model and re-encode to the same tags rides `tags`/`software` verbatim; an `ai-tool:` tag with no tool rides `tags`/`ai-tool`.
  - **Deviation (§1 table): `nrpc:<id>` always rides a `service` entry**, including a served tool's: the service registry is what puts it in the set, and a tool entry that also projected it would make two entries own one tag. A tool entry projects `ai-tool:<id>` only when its flag is set — a tool added with `CapabilitySet::add_tool` and not served carries none today, and projecting it unconditionally would change discovery.
  - **Identity:** `entries → union` is the identity on the three legacy golden vectors, a 1,600-tool set (with schemas, `requires`, descriptions and two models) and a 320-service set, positional tags included — for a set numbered in id order, which is the order slice 5 emits. A set numbered otherwise comes back with the same tools renumbered by id (`a_set_numbered_out_of_id_order_comes_back_renumbered_by_id`; decision 6).
  - **Deviation (§9 storage): the per-entry store is a sidecar, `EntryStore`, keyed by origin and `(kind, id)`** (one-to-one with `entry_key` in scope 0), not fold entries in the `class_hash` slot. A fold entry per class would be visible to every `by_node` walk — `may_execute` and `may_admit` union allow-lists across all of a publisher's keys, and per-entry index matching is exactly what breaks a conjunction across entries. The union is the origin's only fold entry, at `(class 0, origin)` — the key a whole-set announcement uses — applied with `Fold::apply` at the held generation + 1, TTL = the latest entry expiry. Every fold consumer is therefore unchanged.
  - **Eligibility floor (decision 2), structural:** the union is installed only while the `node` entry is held, and evicted when it goes. An origin without it is in no fold path at all (`an_origin_without_its_node_entry_is_not_a_candidate_for_any_query` checks `find_nodes_matching` incl. the permissive fast path and the tool axis, `_scoped`, `may_execute`, `may_admit`, `has_local_capability`, `CapabilityQuery`, `filter_by_predicate`, synthesis).
  - **Coalescing (decision 7):** `flush(&fold, Now)` rebuilds a changed origin at most once per `REBUILD_WINDOW_MS` = 50; the first rebuild is immediate; `next_flush_at()` tells the driver when work is due.
  - **Budgets (§9), per entry:** `MAX_CAPABILITY_TAGS` per origin, charged by `CapabilityEntry::tag_count` (derived positional tags included, each checked against `MAX_CAPABILITY_TAG_LEN` with room for a four-digit index). **Addition:** a per-origin body budget of 8 MiB (`EntryStoreLimits`), since `meta` entries cost no tags; slice 8 confirms it. A refused upsert also drops the entry's previous assertion, which the origin has superseded. The fold's tag-dictionary refusal of a whole union is counted (`union_refusals`) and leaves the previous union.
  - **Receive-side filter (§9):** the store refuses a `meta` entry for a reserved key (`intent`, `colocate-with`, `priority`, `owner`) and drops reserved `tool::<id>::*` keys — the per-entry `strip_reserved_metadata`. The blob-heat authorization filter needs node state and is slice 4's, on `tags`/`heat`.
  - **Ownership (decision 5):** `capability_bridge::verify_owner_cert` is `verify_announced_owner_cert`'s body on its parts; `capability_entry::verify_node_entry_owner` (pub(crate)) applies it to a `node` entry and the verification of its part. The store takes the result as `Option<VerifiedOwner>` (constructible only in the crate). **Trap for slice 4:** a floor raise must call `EntryStore::retract_floored_ownership` beside `capability_bridge::retract_floored_ownership`, or the next rebuild reinstalls the projection (witnessed).
  - **Completeness:** `CapabilityMembership::incomplete` (`#[serde(skip)]`; false for every whole-set announcement and every decoded payload), `CapabilityMembership::is_complete`, `capability_bridge::capability_set_completeness` (the snapshot flag) and `synthesize_capability_set_with_completeness`. The 38 struct-literal sites gained `incomplete: false`.
  - **Three-valued evaluation (decision 2):** `Predicate::evaluate_partial(ctx, complete) -> Truth` (Kleene; equal to `evaluate` on a complete set, pinned by `kleene_on_a_complete_set_is_two_valued`) and `RequiredCapability::evaluate_partial`. Applied to `filter_by_predicate` (MeshDB's capability scans), the placement intent axis and — a hard-coded negation — the placement blob check: an incomplete target cannot prove `dataforts:blob-storage-unhealthy` absent, so it is not a blob candidate until complete.
  - **Watchers:** `EntryChange { origin, kind, id, change: Added | Changed | Removed }`, drained with `take_changes()`, produced when a rebuilt union lands (a diff of body fingerprints), so a re-asserted unchanged entry is no event. `watch_tools` is unchanged: it re-lists on the fold's change signal.
  - **Witnesses** (`capability_entry::tests`, 17): the seven the plan names plus identity on 320 services and on out-of-order numbering, the slice-1 bodies, misplaced tags, watcher events, last-writer-wins, completeness, refresh/forget and the reserved-metadata filter; `predicate::tests::kleene_*` (2); `placement::tests::{a_negated_intent_requirement_waits_for_a_complete_target, an_incomplete_target_is_not_a_blob_candidate}`. RED by mutation, each confirmed failing: the floor (install without `node`), `filter_by_predicate` two-valued, `Truth::of_leaf` ignoring completeness, the union's `incomplete` flag dropped, the tag budget, the rebuild window, the node owner dropped from the union, the store-side retraction, `union_of` dropping `tags` entries, the `Changed` diff, last-writer-wins, the namespace check, placement's two-valued path, placement's blob completeness veto, and the reserved-metadata refusal.
  - **CI:** a `Capability entry witnesses` step in `unit-tests` floors `behavior::capability_entry::` at `MIN=17` and pins `a_half_arrived_node_never_satisfies_a_negated_predicate` and `an_origin_without_its_node_entry_is_not_a_candidate_for_any_query` by run record; `.config/nextest.toml` gives the module `retries = 0`.

### Slice 4: native receive, forwarding and repair

- **Scope:**
  - **Handlers:** `0x0C05` and `0x0C06` in the dispatcher, beside `mesh.rs:35088`.
  - **Before verification:** the per-session verification budget, 2,000 parts per second, with drops counted (decision 12), and the per-part dedup.
  - **After verification:** the session effects of §1. The TOFU pin and route install come from any verified part. The Noise key, RTC, reflex, `peer_subnets`, transport tags and allow-lists come from the `node` entry.
  - **Forwarding:** cut-through and verbatim, with `hop_count` bumped, split horizon and the existing tenant and partition filters (§8).
  - **Relay part cache:** 64 MiB, current era only, LRU by origin.
  - **Late-attacher replay** from that cache.
  - **The repair client:** the source order of §7, 500 ms quiet then `Want`, backoff to the window, then to the next refresh.
  - **The repair server:** a token bucket of 256 parts per second per peer.
  - **Legacy ingest:** a `0x0C00` announcement is split into entries and materialized as one era, `era = version`, complete. Once any part from an origin has verified, its `0x0C00` is ignored (decision 11).
  - **`docs/SUBPROTOCOLS.md`** documents both subprotocols.
- **Files:**
  - `mesh.rs` (dispatch, the handler, forwarding and replay, which take over from `relay_announcements` for parts);
  - new `src/adapter/net/capability_parts.rs` for the mesh glue;
  - `docs/SUBPROTOCOLS.md`.
- **Witnesses:** a new integration binary, `tests/capability_entry_parts.rs`. Emission is not on yet, so it drives the origin with the slice-1 codec and a test signer. Over real UDP:
  - `one_lost_part_costs_one_want`: part k of 201 is dropped by a seam; exactly one `Want` names k, and no other part is resent (counted).
  - `parts_cut_through_three_hops`: the far node materializes the first tool before the origin has sent its last part.
  - `a_node_without_a_session_to_the_origin_repairs_from_a_relay`.
  - `a_late_attacher_receives_the_current_era`.
  - `a_spliced_or_replayed_part_is_refused`.
  - `the_verification_budget_drops_before_verifying`.
  - `a_legacy_announcement_materializes_as_one_complete_era`.
  - `legacy_is_ignored_after_parts`.
- **CI and vectors:**
  - Pin `--test capability_entry_parts` in the capability step (`ci.yml:1428`).
  - Add a nextest override with `retries = 0` for that binary.
  - The REQUIRED names are the splice/replay and budget witnesses.
  - The `capability_entry` floor rises.
- **Exit:**
  - The binary is green with `--retries 0` and pinned.
  - `capability_broadcast` and `capability_multihop` are unchanged and green, since the legacy path is untouched.
- **Done 2026-12-14:** `c017df4dd` `feat(discovery): capability parts slice 4 — native receive, cut-through forwarding and repair`. As landed, with the decisions the plan left open and the deviations:
  - **Module:** `src/adapter/net/capability_parts.rs` is a child module of `mesh` (included with `#[path]`, like `org_routing_wiring_tests.rs`), because the glue needs the dispatch context and the forwarding primitives, which are private to `mesh.rs`. It holds `CapabilityParts` — the slice-2 receiver (`ReceiverProfile::NATIVE`), the slice-3 `EntryStore`, the per-part dedup, the per-session verification buckets, the relay part cache, the repair client — behind one lock, plus the `0x0C05`/`0x0C06` handlers and a housekeeping loop (every 50 ms, and woken at once when the store has work; union rebuilds run only there, so the first rebuild of a changed origin is immediate and later ones coalesce per `REBUILD_WINDOW_MS`). Unit witnesses in `capability_parts_tests.rs` (`mesh::capability_parts::tests`, 13). Both ids are in `CONTROL_SUBPROTOCOL_STREAM_IDS` and the dispatched-subprotocol table. Diagnostics: `MeshNode::capability_part_stats() -> CapabilityPartStats` and `MeshNode::capability_entry_count(origin)`.
  - **Order of checks per part:** session required (`from_node == 0` refused); the RTC admission gate (§12 gate 4) as for `0x0C00`; decode; the origin is derived from `entity_id`; a direct part (`hop_count == 0`) must come from its origin's own session (and on RTC from the enrolled device, ANCHOR-03); then the dedup and the verification budget, **before** the signature; then verification; then the TOFU pin (direct) or the route to the origin (forwarded) — the whole-set path's pin and route code is now shared (`pin_announced_entity`, `install_announced_route`); then the receiver.
  - **Dedup (§3):** keyed `(origin, scope, era, revision, part_number)`, a refresh additionally by its signed expiry (its `part_number` is always 0, so it would collide with the real part 0; a new keep-alive is a new key). It holds only VERIFIED parts — inserted after verification, so a forged copy cannot poison it, and a repeated forgery costs a verification each time, which is what the budget bounds. Bounded at 131,072 keys, oldest out. The repair client removes the keys of the parts it asks for, because the receiver marks a released partial's parts missing again and the answer must not be dropped as a duplicate.
  - **Budgets:** 2,000 verifications per second per session peer, a burst of one second's worth (decision 12); 256 served parts per second per asking peer, a `NotHeld` costing one token too; a 64 MiB relay cache. Constants (`PART_VERIFY_BUDGET_PER_SEC`, `REPAIR_SERVE_BUDGET_PER_SEC`, `RELAY_PART_CACHE_BYTES`), not config; slice 8 confirms them.
  - **Forwarding (§8):** a part is forwarded when the receiver takes it in (`Accepted`) or skips it over a local budget (`OverBudget`) — "forward even if not kept" — and not when it is a stale era, expired, inconsistent or already held. `forward_capability_announcement` became a wrapper over `forward_announcement_frame(subprotocol, …)`, so parts share the split horizon, hop limit, partition filter, RTC admission gate and tenant confinement byte for byte; the per-recipient send is `send_subprotocol_event`, shared with replay and repair.
  - **Relay cache and serving (§7):** each stream's parts of the receiver's CURRENT era only, verbatim, plus its latest refresh; a new era replaces the stream; least recently used stream out over budget. A `Want` is answered with the held parts among those named (hop count + 1, held below the forwarding limit), or with `NotHeld { held_era, held_revision }` when none of them is held (`(0, 0)` for an unknown stream); a partly held range is answered with what is held and no `NotHeld`. On RTC the tenant recorded when the part was cached confines serving and replay.
  - **Late attachers:** the first replay pass (250 ms after the session) sends every cached part of other origins; the second (2 s) only one beacon per stream — its latest refresh, else the first part of its highest revision — from which the attacher learns what it misses and repairs with `Want`s, instead of the whole cache going out twice.
  - **Repair client (§7):** a revision with parts missing is asked for 500 ms after the later of its last part and the stream's last part or refresh. Sources in §7's order: the peers that delivered parts of the revision (first delivery first), then those that delivered parts of other revisions of the era, then the origin if it is a session peer; each round goes to the least-asked source, a `NotHeld` excludes its sender and moves to the next at once. Rounds back off 1 s, 2 s, 4 s … and stop once 5 s (the multi-part window) have passed since the first; the revision is asked for again only after the stream's next part or refresh (this answers the open question on how long `Want` keeps trying). Forgetting a peer's partials when its session closes is not wired; they expire within the window.
  - **Entries and the fold:** receiver events of scope 0 only feed the store (org-scoped streams are received and forwarded but are slice 11's); unknown kinds are skipped; a refresh part calls `EntryStore::refresh` (the receiver emits no event for it). The `node` entry's owner is verified with `verify_node_entry_owner` against the current floors; a floor raise now retracts the store's projection beside the fold's (the raise callback and the store-install sweep), and after every flush that rebuilt a union each held owner is rechecked against the current floors (review-9).
  - **Heat (§9):** the blob-heat cap is per `tags`/`heat` entry — over `MAX_BLOB_HEAT_TAGS_PER_ANNOUNCE` the entry is refused whole and the version it supersedes removed. The chain-heat claim rule (`heat:<hex>` needs `causal:<hex>`) moved into one shared function, `capability_entry::strip_unclaimed_chain_heat`, used by the whole-set path and applied by `EntryStore` on every union rebuild, because the claim and the heat are different entries and a per-entry check would depend on which landed first.
  - **`peer_subnets`:** bound from the origin's whole union after each flush, for an origin that delivered a verified direct part — not from the `node` entry alone, because subnet rules key on tags such as `region:` that live in `tags` entries.
  - **Deviation (legacy ingest):** a `0x0C00` announcement is NOT split into entries; it keeps its whole-set fold write, which already is "one era, complete" (whole-set replacement, `incomplete = false`). Routing it through the store would put the 50 ms rebuild window under every legacy consumer, against the exit criterion that the legacy path is untouched. Decision 11's rule is implemented on the fold write: once any scope-0 part of an origin has verified, and until the latest expiry its parts carried, that origin's `0x0C00` is not applied (counted, `legacy_ignored`) — but it is still forwarded and held for replay, so a node downstream that reads only `0x0C00` keeps discovering the origin, and its pin, route and subnet binding still apply.
  - **Witnesses** (`tests/capability_entry_parts.rs`, real loopback UDP, origins signing with their own node keys): the eight the plan names. `one_lost_part_costs_one_want` runs A — R — B with part 100 of 201 (a `node` part and 200 one-part `meta` entries) lost on R → B through a fixtures seam (`MeshNode::drop_capability_part_forward_for_test`), because before slice 5 an origin keeps no parts to answer with; it asserts one `Want`, one part named, one part resent, no `NotHeld` and nothing replayed. `a_node_without_a_session_to_the_origin_repairs_from_a_relay` repairs a middle slice of a ~9 KB-schema tool. `a_spliced_or_replayed_part_is_refused` covers a moved part number, another key's signature, another origin's part sent as direct, and a validly signed older era; none is forwarded. `the_verification_budget_drops_before_verifying` floods 8,000 signed-looking refresh parts and checks that every verification failed, that their number is within the budget for the elapsed time, and that the rest were dropped unverified. Unit witnesses: the budget's exact numbers, dedup, the refresh key, the store refresh, the heat cap, serving and its budget, the cache's era and LRU rules, replay and beacons, the repair client's quiet period, source order, `NotHeld`, back-off and resumption, and a released partial's parts admitted when asked for; `capability_entry::tests::chain_heat_needs_a_causal_claim_anywhere_in_the_union`. RED by mutation, each confirmed failing: the repair client off, the quiet period removed (9 `Want`s instead of 1), store-and-forward instead of cut-through, the serve path never holding, replay off, signature verification skipped, the direct binding removed, the verification budget off, the serve budget off, LRU eviction off, the dedup off, the dedup's forget off, the refresh key folded onto part 0, the store refresh dropped, the heat cap off, the shared chain-heat strip off, the source order reversed, and the legacy gate off.
  - **CI:** a `Capability announcement parts` step in `integration-net-core` (the capability step's own `default + fixtures` graph) runs the binary with `--retries 0` and checks the JUnit result with `check-witness-results.py`: at least 8 cases, `a_spliced_or_replayed_part_is_refused` and `the_verification_budget_drops_before_verifying` by name. `.config/nextest.toml` gives the binary and `mesh::capability_parts::` `retries = 0`. The `Capability entry witnesses` floor rises to `MIN=18`. `docs/SUBPROTOCOLS.md` documents both subprotocols.

### Slice 5: native emission (behind `capability_parts`, default off)

- **Scope:**
  - Split the output of `augment_public_caps` (`mesh.rs:50890`) into entries.
  - The era clock: wall-clock ms, monotonic in memory (decision 13), which replaces the `capability_version` counter for parts.
  - A full era at start.
  - Coalesced diffs with tombstones, one per `min_announce_interval`.
  - Refresh parts on `capability_reannounce_interval`, with expiry 2× as today.
  - Compaction into a new era at 64 revisions, or when tombstones exceed a quarter of live entries.
  - The origin keeps its current era's parts to answer `Want`.
  - The `node` entry is emitted first.
  - The transition dual emission: the legacy `0x0C00` copy goes out only when it fits one packet, checked by the existing `check_announcement_fits`.
  - The announce-time check becomes the fold budget, not packet size.
  - `cap announce` gains a parts output mode (one file per part).
- **Files:** `mesh.rs` (`announce_loop`, `augment_public_caps`, `check_announceable`, `send_emission_to`), `capability_parts.rs`, `cli/src/commands/cap.rs`.
- **Witnesses:**
  - The DISC-01 witness `an_announcement_over_the_packet_limit_is_refused` is split.
    - With parts on, a 9 KB metadata value and a tool with a ~9 KB schema both reach a peer, the tool as one atomic multi-part entry.
    - With parts off, the old refusal still holds.
  - A 1,600-tool node and a 320-service node are discovered over the wire.
  - An over-the-wire twin of `tool_watch_overflow_drops_deltas_and_emits_resync`.
  - `a_one_tool_change_is_one_diff`: one part, and watchers see exactly one `Added`.
  - `a_keep_alive_is_one_refresh_part`: 121 bytes per link, and expiry is extended.
  - `a_restart_starts_a_higher_era`.
  - `compaction_starts_a_new_era_without_flicker`: no `Removed` for re-asserted entries.
  - Dual emission: an old-format-only receiver still discovers a small-set node.
- **CI and vectors:**
  - New witnesses go into `capability_entry_parts`.
  - `serve_rpc_reannounce_baseline` and `integration_tool_announce` (`ci.yml:1627-1629`) also run with parts on, as a second matrix arm.
- **Exit:** green with the flag both on and off.
- **Done 2026-12-14:** `c45636c8d` `feat(discovery): capability parts slice 5 — native emission behind capability_parts`. As landed, with the decisions the plan left open and the deviations:
  - **Flag:** `MeshNodeConfig::capability_parts` (`with_capability_parts`), off by default. Under the `fixtures` feature the environment variable `NET_TEST_CAPABILITY_PARTS=1` turns the default on — that is how CI runs the second matrix arm without editing those binaries. The SDK gets `MeshBuilder::capability_parts(bool)` now (the AGENTS.md rule: a binding surface lands in `net-mesh-sdk` first); the rest of the SDK and binding work stays slice 6's.
  - **The emitter** is sans-IO, `src/adapter/net/capability_parts_emit.rs` (`PartEmitter`, a child of the `capability_parts` module, unit witnesses in `capability_parts_emit_tests.rs`), held by `CapabilityParts`. It takes the entries of an announcement (`entries_from_announcement`, the `node` entry first), a wall clock and a signer, and keeps every revision of the current era (at most 65) to answer `Want`s.
  - **Deviation (where it runs):** the emitter is synced at the SEND boundary — in `announcement_bytes_for_send_probed`, on the announcement the send seqlock has just validated — not in `announce_attempt`. The parts therefore follow exactly the announcement every security re-validation approved (exposure generation, authority and grant snapshots, a cert-invalidating rebuild, which bumps the version and becomes a revision), and announces coalesced inside `min_announce_interval` cost no revisions of their own: only what is sent becomes one. An announcement not newer than the last synced changes nothing, so concurrent sends cannot regress it.
  - **Eras (decision 13):** `max(previous + 1, unix_ms)`, in memory. A new era at the first send, at compaction (the next change after 64 revisions, or tombstones over a quarter of the live entries after the change), and — an addition — when the era fence changes: the `node` entry's owner certificate. A changed or withdrawn certificate therefore never stays servable in an older revision of the current era; relays drop the old era's parts as the new one arrives.
  - **Revisions (§6):** whole upserted records (any entry whose canonical body changed) and tombstones, the `node` entry first if it changed. An unchanged set is a refresh. **Addition:** a revision also carries a refresh when the last extension (the era's full emission or the latest refresh) is more than half a TTL old — otherwise a change landing on a keep-alive tick would leave the unchanged entries unextended. An unchanged set with no newer expiry emits nothing. **Since 2026-12-26:** within an era the signed expiry never goes back; an announcement with a shorter TTL is signed with the latest expiry already signed (`PartEmitter::sync`), so nothing announced expires and no part is sent for it. The last refresh stays held when a revision follows it, and `catch_up` gives it to each peer that was not sent it (one 121-byte part, once).
  - **Keep-alive (decision 4):** the existing re-announce loop; its announcement becomes one 121-byte refresh part of the current revision, with that revision's `part_count` and the new expiry (`2 × the effective cadence`, as today).
  - **What each send path carries:** a broadcast sends every revision no broadcast has carried yet (the whole era after an era change) and the refresh if new; the session push (`push_local_announcement`) sends the whole current era; the two late-attacher replay passes add one beacon of this node's own era (the latest refresh, else the first part of the current revision), from which a peer that lost the push repairs with `Want`s. Parts go out BEFORE the whole-set copy, so a receiver that speaks parts ignores the copy (decision 11) instead of folding it first.
  - **The origin answers repairs (§7):** `CapabilityParts::serve` answers a `Want` for this node's own stream from the emitter, verbatim at hop 0 (the asker is a session peer), under the same per-peer serve budget (`own_parts_served`).
  - **Pacing:** own parts go out 16 at a time with a 2 ms pause, and past the first 1,000 to a peer at most 1,500 a second — under the receiver's 2,000/s verification budget (decision 12), with room for forwarded parts on the same session. Peers are served one after another in the sending task; slice 8 measures a large era to many peers.
  - **The transition's dual emission (decision 11):** the whole-set `0x0C00` copy goes out only while its signed form fits one packet (`legacy_suppressed` counts the rest); the owner-scoped `0x0C04` envelopes are unchanged.
  - **The announce-time check** with the flag on (`check_emission_fits` → `check_parts_announceable`): the tag caps as before, plus the set must split into entries (a metadata key over 255 bytes is refused), no entry record may exceed what a native receiver buffers (`ReceiverProfile::NATIVE`, 1 MiB — such an entry would be skipped by every native peer), and the bodies together must fit a receiver's per-origin store budget (8 MiB, `EntryStoreLimits::DEFAULT`). Packet size no longer matters. Off, the DISC-01 refusal stands. Parts are always signed, whatever the announce's `sign` argument (rule 3).
  - **Numbering (decision 6):** with the flag on, the published set numbers its tools and models by id (`number_tools_and_models_by_id` at the end of `augment_public_caps`), so the whole-set copy, this node's own fold and every receiver of parts agree; the tool registry is a `HashMap`, so its order was arbitrary. Off, unchanged.
  - **`cap announce --parts-dir DIR`:** one file per signed part (`part-00000.bin` …) of one full era at the current wall-clock millisecond, built by a new public `capability_entry::era_parts`; it conflicts with `--out`, refuses the `--key` path, and lifts the one-packet refusal.
  - **Diagnostics:** `CapabilityPartStats` gains `parts_signed`, `eras_started`, `revisions_emitted`, `refreshes_emitted`, `parts_sent`, `part_bytes_sent`, `own_parts_served`, `legacy_suppressed`. Fixtures seams: `MeshNode::ignore_capability_parts_for_test` (a node that predates parts) and the forward-drop seam now also drops this node's own next send of a part.
  - **Witnesses.** DISC-01 split: `mesh::…::an_announcement_over_the_packet_limit_is_refused_with_parts_off` and `…_is_announced_as_parts_with_parts_on` (unit), and over the wire `capability_entry_parts::an_over_one_packet_set_reaches_a_peer_two_hops_away` (a 9 KB metadata value and a ~9 KB-schema tool, two hops, the tool one multi-part entry). In `tests/capability_entry_parts.rs`: `large_sets_are_discovered_two_hops_away` (1,600 tools and 320 services), `a_one_tool_change_is_one_diff` (one part on the link, one `Added`), `compaction_starts_a_new_era_without_flicker` (a tombstone, then an era whose sweep removes twelve tools and produces exactly twelve changes), `a_keep_alive_is_one_refresh_part` (121 bytes per keep-alive per link, entries held past their original expiry), `a_restart_starts_a_higher_era`, `the_origin_answers_wants_for_its_own_parts`, `a_direct_late_attacher_gets_the_origins_whole_era`, `dual_emission_reaches_an_old_format_only_receiver` (and one numbering for both formats), `with_parts_off_nothing_but_the_whole_set_goes_out`. The over-the-wire twin of `tool_watch_overflow_drops_deltas_and_emits_resync` is `sdk/tests/nrpc_tool_watch.rs::tool_watch_overflow_over_the_wire_drops_deltas_and_emits_resync` (a third node announces the 1,600-tool flood as parts). Emitter units (12, `mesh::capability_parts::emit::tests`) incl. a 100-step convergence run through diffs and compactions into a `CapPartReceiver`; `cli/tests/cap_announce.rs::cap_announce_writes_an_over_one_packet_set_as_parts`. RED by mutation, each confirmed failing its witness: the packet check back at announce time, the whole-set copy always sent, every change a new era, tombstone compaction off, the keep-alive refresh off, a non-wall-clock era, the origin not serving its own parts, the session push without the era, and id numbering off. "Flag off ⇒ byte-identical" is witnessed as nothing signed or sent on `0x0C05` plus every pre-existing suite unchanged; there is no byte-level oracle of "today" beyond the golden vectors, which did not move.
  - **CI:** the `Capability announcement parts` step's `--min` rises from 8 to 18; a new `CortEX tool announce + re-announce baseline (capability parts on)` step runs `integration_tool_announce` and `serve_rpc_reannounce_baseline` with `NET_TEST_CAPABILITY_PARTS=1` on the CortEX step's feature graph. `.config/nextest.toml`'s `mesh::capability_parts::` override already covers the emitter units.
  - **Not done here:** the pingwave summary's `capability_version` is still the announce counter, not a hash of `(era, revision)` (§9; nothing reads it as a version of parts yet).

### Slice 6: SDKs and bindings

- **Scope:**
  - **`net-mesh-sdk` first** (AGENTS.md rule): the `complete` flag on capability snapshots and query results, and a typed refusal for an announce over the fold budget. The refusal is classified once in the SDK, with a shared fixture (the binding error-parity pattern).
  - **The TS and Python predicate evaluators** get three-valued evaluation and the eligibility floor: `sdk-ts/src/capability-enhancements.ts`, `sdk-py/src/net_sdk/capability.py:1268`.
  - **The Node, Python and Go bindings** forward the flag and the typed refusal. Go gets a distinct error code in place of the catch-all `NET_ERR_CAPABILITY` (`src/ffi/mesh.rs:4185`), which changes `include/*.h`, `go/net.h` and the `abi_stability_*_test.go` contract in the same commit.
- **Files:** `sdk/src/`, `sdk-ts/src/`, `sdk-py/src/net_sdk/`, `bindings/node/src/lib.rs`, `bindings/python/src/lib.rs`, `src/ffi/mesh.rs`, `include/`, `go/`.
- **Witnesses:**
  - A new `tests/cross_lang_capability/predicate_eval_partial.json` passes in Rust, TS and Python, including the negated-predicate cases from slice 3.
  - Each binding surfaces `complete` and the typed refusal.
- **CI and vectors:**
  - The new cross-language vector file.
  - The Go ABI test is updated.
  - The `ffi-clippy`, `python-tests` and Node jobs build the new surface.
- **Exit:** every language job is green, and the new vector file passes in all three languages.
- **Done 2026-12-14:** `940825bd3` `feat(discovery): capability parts slice 6 — complete flag, typed announce refusal, three-valued SDK evaluators`. As landed, with the decisions the plan left open and the deviations:
  - **Typed refusal at the source:** `AdapterError::AnnounceRefused(AnnounceRefusal)` (core, `src/error.rs`), raised by every announce-time refusal — not only the fold-budget ones of slice 5, but the tag caps (`TooManyTags`, `TagTooLong`, per published or self-indexed set), the blob-heat cap and, with parts off, the one-packet bound (`OverOnePacket`): all are "the set is refused, nothing was changed, not retryable as is". Parts on: `NotEntries`, `EntryTooLarge`, `OverOriginBudget`. Display: `announce: capability set refused, nothing was changed: …` (was `connection error: announce: published capability set refused, …`). `#[non_exhaustive]`.
  - **Deviation (where the classifier lives):** `AnnounceRefusal::kind` / `to_wire` (`announce_refused:<kind>: <message>`), `parse_announce_refused_wire` and `classify_announce_refused_wire` are in the **core**, not the SDK: the enum is defined there (it has to be, `AdapterError` carries it), and the Node and Python bindings wrap the core `MeshNode` directly (`net-mesh-sdk` is optional in the Node binding), so the exhaustive classification sits in the defining crate and the bindings call it — the error-parity rule. The SDK owns the typed surface: `SdkError::AnnounceRefused(AnnounceRefusal)` (was `SdkError::Adapter(String)`), `SdkError::announce_refusal()`, and the re-exports in `net_sdk::capabilities`. The shared fixture `tests/cross_lang_capability/announce_refusal_vectors.json` is generated from the core classifier and drift-guarded by `error::tests::the_announce_refusal_fixture_matches_the_classifier` (unit suite); `the_canonical_announce_refusals_cover_every_variant` checks the population against the enum's source.
  - **Bindings:** Node throws `Error(refusal.to_wire())` and exports `announceRefusalKind(wire)`; the TS SDK `announceRefusalKind(err)`. Python raises `CapabilityAnnounceRefused` (a `RuntimeError` subclass, so `except RuntimeError` still catches it) and exports `announce_refusal_kind(wire)`. Go: `net_mesh_announce_capabilities` returns the new `NET_ERR_CAPABILITY_REFUSED` (-138) for a refused set and keeps `NET_ERR_CAPABILITY` (-128) for every other failure; `ErrCapabilityRefused` sentinel bound to the header constant. Go gets the code only, not the kind (no detail string crosses the C ABI for announce).
  - **The `complete` flag:** core `capability_bridge::CapabilitySnapshot { node_id, capabilities, complete }` (+ `tag_strings()`), `MeshNode::capability_snapshot(node_id)` and `MeshNode::find_capability_snapshots(filter)` (the query results); SDK `Mesh::capabilities_of` / `Mesh::find_capabilities`; Node `capabilitiesOf` / `findCapabilities` (TS SDK `MeshNode.capabilitiesOf` / `findCapabilities`, type `CapabilitySnapshot { nodeId, tags, metadata, complete }`); Python `capabilities_of` / `find_capabilities` on `NetMesh` and `AsyncNetMesh` (dicts; the SDK wraps them as `net_sdk.capability.CapabilitySnapshot`); C/Go `net_mesh_capabilities_of` / `net_mesh_find_capabilities` (JSON; Go `CapabilitiesOf` / `FindCapabilities`). The snapshot is the `(tags, metadata)` context the SDK evaluators take, with `complete` as their flag. No existing result type changed: `find_nodes` still returns ids.
  - **The `capability_parts` setting:** forwarded by every binding — Node `MeshOptions.capabilityParts` (TS `MeshNodeConfig.capabilityParts`), Python `NetMesh(..., capability_parts=)` (and `net_sdk.MeshNode`), C/Go config key `capability_parts` (`MeshConfig.CapabilityParts *bool`).
  - **Three-valued SDK evaluators:** TS `evaluatePredicatePartial(pred, tags, metadata, complete): Truth` and Python `evaluate_predicate_partial(...) -> Truth` mirror `Predicate::evaluate_partial` exactly (`Truth` = `'true' | 'false' | 'unknown'`). The eligibility floor in SDK form: `snapshotMatches` / `filterSnapshots` (TS) and `snapshot_matches` / `filter_snapshots` (Python) admit only `'true'` and never a peer with no snapshot — in the core an origin without its `node` entry has no snapshot (slice 3's structural floor), so a negated predicate over an empty context cannot admit it. The Rust SDK re-exports `Truth`.
  - **Vectors:** `tests/cross_lang_capability/predicate_eval_partial.json` (22 cases: leaf hit/miss on complete and incomplete sets, a present tag failing a value test, metadata mismatch, the slice-3 `Not(decommissioning)` pair, double negation, And/Or dominance in both orders, empty And/Or, and the real-world placement predicate waiting, matching and refuted by a landed entry) — consumed by `tests/cross_lang_capability_fixtures.rs::predicate_eval_partial_fixture_matches_substrate` (also asserting three-valued = two-valued on complete sets), `sdk-ts/test/capability_enhancements.test.ts` and `sdk-py/tests/test_capability_enhancements.py`. Go has no host-language evaluator to check (it calls `net_predicate_evaluate`), so the file is consumed in the three languages the plan names.
  - **Witnesses:** core `mesh::fold_publisher_helpers_tests::announce_refusals_are_typed` (+ typed asserts in the two DISC-01 witnesses), `error::tests::*` (fixture drift, population), `ffi::mesh::tests::capability_parts_c_abi::*` (header parity of -138, the code and the forwarded `capability_parts` key, snapshot JSON); SDK `sdk/tests/capability_snapshots.rs` (a hand-driven parts origin whose last part is held back: `capabilities_of` / `find_capabilities` report `complete: false` and a negated predicate is `Unknown`, then `true` once the part arrives; the typed refusal by kind and wire); Node/TS `sdk-ts/test/capability_parts.test.ts` (+ `capabilityParts` in `mesh_config_forwarding.test.ts`); Python `bindings/python/tests/test_capability_parts.py`; Go `go/capability_parts_test.go` (header parity, `ErrCapabilityRefused` live, the config key, snapshots).
  - **RED by mutation**, each confirmed failing its witness: the one-packet refusal back to a `Connection` string (core parts-off witness, the FFI code test), the parts-on entry refusal back to a string (`announce_refusals_are_typed`), the FFI mapping back to `NET_ERR_CAPABILITY`, the SDK `From` mapping back to `SdkError::Adapter`, the snapshot's `complete` forced true (SDK witness), the Node binding's error back to the `capability: ` string (TS live test), and in TS and Python the leaf rule two-valued (10 fixture cases each) and the eligibility floor removed.
  - **Not done here:** Go has no host-language predicate evaluator, so `predicate_eval_partial.json` has no Go consumer; the C1 header/export audit (`check-c-abi.py --bundle`) needs the Linux staged bundles and runs in CI only (the export baselines and `SURFACE.md` were updated by hand / regenerated).

### Slice 7: the leaf, browser and ESP32

- **Scope:**
  - **Reuse slice 1 and slice 2** in the leaf, with the browser profile (8 partials, 256 KiB, 5 s) and the `embedded` profile (4, 16 KiB, 3 s) selected by feature.
  - **Store:** `AnnouncementStore` (`leaf/src/announce.rs:459`) becomes per-entry, with a per-origin entry cap and an origin cap.
  - **Parsing:** the leaf decodes `node` entry bodies (tags, Noise key, RTC fields) and skips kinds outside its interest.
  - **Own announcement:** the leaf emits it as parts, plus the legacy `0x0C00` copy when it fits, during the transition. A leader tab's follower join or leave is a diff (`leaf/src/leader.rs:1866-1870`).
  - **Repair:** the leaf answers `Want` for its own parts.
  - **Events:** the announcement event becomes per-entry, and the browser TS decoder is fixed to the actual event shape (gap 4, `browser-ts/src/events.ts:256-263`).
- **Files:** `leaf/src/announce.rs`, `leaf/src/node.rs`, `leaf/src/leader.rs`, `leaf/src/wasm.rs`, `browser-ts/src/events.ts`, `browser-ts/src/node.ts`.
- **Witnesses:**
  - On a leaf, a `tool` entry over 16 KiB (`embedded`) is skipped silently, and the anchor's `node` entry still lands and yields its Noise key.
  - A follower join is one diff.
  - A browser `query` sees a large-set anchor's tools.
  - The TS decoder test uses the real nested event.
  - The ESP32 heap is re-measured with the E5 harness and stays within the E5 numbers plus 4 × 16 KiB per peer in the worst case.
- **CI and vectors:**
  - `leaf/tests/fixture_parity.rs` and `wasm_leaf.rs` already cover the slice-1 vectors.
  - The browser-ts tests.
- **Exit:**
  - The leaf is green natively and in wasm.
  - The heap numbers are recorded in [`ESP32_LEAF_PROFILE_PLAN.md`](ESP32_LEAF_PROFILE_PLAN.md).
- **Done 2026-12-14:** `d5d3860cc` `feat(discovery): capability parts slice 7 — the leaf, browser and ESP32 announce and receive as parts`. As landed, with the decisions the plan left open and the deviations:
  - **One emitter (deviation: it moved).** `PartEmitter` moved from the core into `net-mesh-wire` (`net_wire::cap_part::{PartEmitter, EmitEntry, Emitted, EmitCounters, Signer, COMPACT_AFTER_REVISIONS, COMPACT_TOMBSTONE_DIVISOR}`), byte for byte, so the leaf emits with the native implementation; its only dependencies were the codec and `bytes`, and the caller still supplies the signer (wire keeps no Ed25519). The core's `capability_parts_emit.rs` is a re-export plus the emitter's unit witnesses (still `mesh::capability_parts::emit::tests`, signing with real entity keys). The leaf reuses the slice-2 receiver unchanged in behaviour.
  - **New leaf module `leaf/src/cap_parts.rs`** (the plan named only `announce.rs`): the budgets, per-part verification (`verify_part` / `verify_decoded`: the domain-separated signature under the header's `entity_id`, origin = its derived node id), the leaf's own entries (`entries_for_tags` — the core's placement rule, `classify`, mirrored exactly, with canonical bodies byte for byte; empty tags skipped), and the per-entry `PartsStore` (the wire receiver plus one view per origin). `AnnouncementStore` holds both forms and answers one record per origin: the parts view once its `node` entry landed, else the whole-set record.
  - **Budgets (decision 9), compile-time, by the `embedded` feature:** `PART_PROFILE` = `ReceiverProfile::BROWSER` or `EMBEDDED`, read as `MAX_PARTIAL_ENTRIES_PER_PEER` (8 / 4), `LEAF_MAX_ENTRY_BYTES` (256 KiB / 16 KiB), `MULTIPART_WINDOW_MS` (5 s / 3 s).
  - **The store caps §10 asks for (addition to the wire receiver):** `ReceiverProfile` gains `max_entries_per_stream` and `max_stream_bytes` — browser 8,192 entries and 8 MiB per origin (the native tag cap and per-origin body budget), ESP32 32 entries and 16 KiB; native `usize::MAX`, so the core is unchanged (its `EntryStore` keeps its own budgets). An upsert past either is skipped silently (rule 7) and the version it supersedes leaves (new `RemovalReason::OverBudget`, counter `records_over_stream_budget`). The origin cap is the leaf's: `MAX_ORIGINS` = 1,024 (browser) / 4 (ESP32, sized from the heap measurement), whole-set and parts origins together; a new origin past it is refused until an expired whole-set record makes room. The receiver also gains `holds_part` (the pre-verification dedup of §3) and `stream_bytes`.
  - **Receive order per part:** decode; origin from the key (own parts are never stored); a direct part (hop 0) must come from its origin's own session; a part already held is dropped before verifying; the per-peer verification budget (decision 12 — 2,000/s in a browser, 64/s on an ESP32, unmeasured on hardware) before the signature; the signature; the store. The leaf never forwards. Refusals move the new `DropReason::CapabilityPartRefused` (with a `dropped` event) and `CapabilityPartOverBudget` (counted only: a flood is not an event flood).
  - **Decision 11 on the leaf:** once an origin speaks parts here its `0x0C00` copies are not applied; its last whole-set record still answers until the `node` entry lands.
  - **What the leaf reads from entries:** `node` (tags, Noise key, `rtc_addr`, `rtc_bootstrap`; a non-node tag refuses the entry, as natively), `service` (`nrpc:<id>`), `tool` (its id; `ai-tool:<id>` when the body's `ai_tool` is set), `tags` (namespace-checked), `meta`. **Deviation (§9, decision 6):** the leaf does not derive positional `software.tool.<i>.*` / `software.model.<i>.*` tags; a parts origin's tools are listed by id instead (`tools`). `model` entries are held but contribute nothing a leaf reads.
  - **`VerifiedAnnouncement` gains `complete`, `tools` and `metadata`** (whole-set: `true`, `[]`, `capabilities.metadata`), so `query` JSON and the `announcement` event carry them. A parts origin's record is synthesized from its entries; its freshness is the `node` entry's signed, refresh-extended expiry, spelled in the existing fields (`ttl_secs` = 300, `timestamp_ns` = expiry − ttl) so the one freshness rule judges both forms.
  - **Events (per entry):** `capability_entry` (`node_id`, `kind`, `id`, `change`: added / changed / removed) and `capability_complete` (`node_id`, `complete`, `era`, `revision`); the whole-set `announcement` event is unchanged in shape apart from the three new fields.
  - **Emission:** `LeafNode::announce_capabilities(peer, caps)` (the wasm `announce`, and so a leader tab's union, go through it) — parts first, then the whole-set `0x0C00` copy only when it fits one packet (decision 11's transition rule). The first call is the era; each later one a diff (a follower joining is one `tags` entry: one part) or one refresh. A set over one packet is no longer refused: it goes out as parts alone (the slice-0 leaf witness now pins the whole-set API only). Still refused, with `LeafError::AnnouncementTooLarge` (message generalized): an entry over what a native receiver buffers (1 MiB), an id over 255 bytes, bodies over the native per-origin budget (8 MiB). **Deviation:** the refusal keeps the leaf's own typed error rather than the core's `announce_refused:<kind>` vocabulary — the leaf's errors cross its own proxy/TS boundary, and a new fixture kind would break every binding suite for a refusal no binding can raise.
  - **Addition — own parts wait for stream credit.** The leaf's `0x0C05` stream is credit-gated like any non-feedback stream (64 KiB of window), so an era over one window cannot go out in one synchronous call: what does not fit waits in order and is sent from `tick` as the peer's grants return (`AnnounceReport::parts_pending`); a new era drops the unsent rest of the old one.
  - **Repair (§7):** the leaf answers `Want`s for its own parts from the emitter, verbatim at hop 0, or `NotHeld`, under a per-peer serve budget of 256 parts/s; a `Want` for another origin is not answered (the leaf holds none). **Addition — a minimal repair client:** a stream quiet for 500 ms with parts missing asks the peer that delivered its latest part (`MAX_WANTS_PER_ROUND` = 4 `Want`s per round), backing off 1 s, 2 s, 4 s … until the multi-part window, then waits for the stream's next part or refresh. Without it a leaf that lost one datagram stayed incomplete until the origin's next era.
  - **Not done:** a full own-era push on a new session (the native session push); the leaf's era goes to the peer `announce` addresses, and a peer that missed it repairs from the leaf by `Want`. A browser leader still announces the union as one origin's tags (a follower join is one `tags` diff), not one entry per follower.
  - **Browser (`browser-ts`), gap 4 closed:** the `announcement` decoder reads the nested object the leaf emits (it read every field from the top level, where none is) and carries `entityId`, `noisePubkey`, `version`, `complete`, `tools`, `metadata`; new `capability_entry` / `capability_complete` events (`era` added to `U64_EVENT_KEYS`); `NodeDescriptor` gains `complete`, `tools`, `metadata`. The decoder's test now runs on the leaf's real strings: `leaf/tests/ts_abi_fixture.rs` generates a `capabilityEvents` section of `browser-ts/test/fixtures/leaf-abi.json` (each vector's exact `to_json` and what TypeScript must decode it to), and `events.test.ts` checks every one.
  - **Witnesses.** Leaf units (`cap_parts::tests`, 11): placement and canonical bodies, the core's slice-1 bodies reaching the leaf's view, **the ESP32 witness** `on_embedded_a_tool_entry_over_16_kib_is_skipped_and_the_node_entry_lands` (EMBEDDED profile pinned, so it runs in every build), the profile constants, the view following diffs and completeness, decision 11, `MAX_ORIGINS`, the repair client's timing, the token bucket, the byte cap, a refresh extending freshness. Through two real `LeafNode`s (`node::parts_tests`, 11): announce and materialize (parts before the copy, one event per entry, the copy not applied), **`a_follower_join_is_one_diff`** (and a leave), a union over one packet as parts alone, a lost part costing one `Want` answered by the leaf, **`a_browser_query_sees_a_large_set_anchors_tools`** (300 tools through a relay; browser profile only — an ESP32 holds 32 entries per origin), the local-maximum skip through the node under the build's profile, forged / misbound parts, the verification budget (exactly one second's verifications spent), the pre-verification dedup, an announce over the send window draining as credit returns, the event JSON. Wire (`cap_part::receiver_tests`): `a_stream_holds_at_most_its_entry_and_byte_caps`, `holds_part_names_exactly_what_arrived`. wasm: `wasm_leaf::the_leafs_capability_parts_round_trip_inside_wasm` (compile- and clippy-checked here; the headless-Chromium runner is not available on this host). TypeScript: the four fixture vectors, the nested-object read, the parts descriptor. RED by mutation, each confirmed failing its witness: placement, the whole-set copy sent whatever its size, the `Want` answer, the verification budget, decision 11 (store and node), the origin cap, the repair quiet period (store and node), the signature check, the direct binding, the `complete` flag, the dedup, the credit queue, the refresh expiry re-read, the receiver's declared-size skip (store and node), every change a new era (the follower diff), and the receiver's entry and byte caps and `holds_part`.
  - **ESP32 heap** re-measured with the E5 harness: see [`ESP32_LEAF_PROFILE_PLAN.md`](ESP32_LEAF_PROFILE_PLAN.md), "Capability parts (slice 7)".
  - **CI:** the leaf job's native floor rises from 498 to 527 (the measured inventory: the 22 parts witnesses and the leaf tests added since 498 was set). The `@net-mesh/browser` floor (728) already sits well under the suite's 1,200 and is not moved.

### Slice 8: soak and defaults

- **Scope:** natsim scenarios (`natsim.yml`):
  - 50 and 200 nodes;
  - large-set origins (1,600 tools; 200 schema tools);
  - 1% and 5% loss;
  - era churn at the compaction threshold;
  - relay cache pressure below the 64 MiB budget;
  - an origin with 8,192 single-tag entries.

  Measure:
  - time to complete at 16 hops;
  - repair traffic;
  - keep-alive bytes against §5's estimate;
  - the union rebuild CPU;
  - the signing time of a full era.
- **Files:** `docs/internal/performance/CAPABILITY_ENTRY_PARTS_SOAK.md`, and the natsim scenarios.
- **Exit:**
  - Numbers recorded with the commands that produced them.
  - Every default confirmed, or changed in this plan with the reason. If the union rebuild is the bottleneck, decision 7(b) is reopened here, not later.
- **Done 2026-12-14:** `fc71ba0c5` `feat(discovery): capability parts slice 8 — the soak, and the repair, replay and fan-out defaults it changed`. The numbers, the commands and every default's verdict are in [`../performance/CAPABILITY_ENTRY_PARTS_SOAK.md`](../performance/CAPABILITY_ENTRY_PARTS_SOAK.md). As landed, with the deviations:
  - **Deviation (where it ran): not natsim.** natsim provisions Linux network namespaces under `sudo` and models two to four hosts behind NAT gateways; it cannot run on the Windows host this slice was measured on, and has no shape for a 50- or 200-node mesh. The scenarios are `tests/capability_parts_soak.rs` instead: real `MeshNode`s on loopback UDP in one process, link loss from a new fixtures seam (`MeshNode::set_capability_part_loss_for_test`, uniform inbound loss of parts and repair messages). Every number is from local loopback (and the ESP32 numbers from a virtual-time model of the anchor link driving the leaf's real receive code). The scenarios run nightly as natsim.yml's new `capability-parts-soak` job (loopback, no netns) — **not yet run in CI** — and the CI-sized smoke `soak_smoke_a_lossy_mesh_converges` is pinned in ci.yml (`Capability parts soak (smoke)`).
  - **Scenarios:** 50 nodes at 0, 1 and 5 % loss and 200 nodes at 1 %, with 1,600-tool, 200-schema-tool and 320-service origins (era, one-tool change, keep-alive); a 16-hop chain at 0, 1 and 5 %; 70 changes through a compaction; a late attacher of a relay caching 20 large eras; a 2,201-part era to 30 peers; signing and verification of each large set; an 8,192-entry origin's union rebuild and its era over two hops; an ESP32 receiving a 201- and a 1,001-part anchor era.
  - **Defaults confirmed:** the part size, the 2,000/s verification and 256/s serve budgets, the 64 MiB relay cache, the 8 MiB per-origin budget, the native pacing, the native partial budgets, the compaction thresholds, the refresh keep-alive (28 KB per keep-alive over 50 nodes / 150 links, against §5's 18 KB estimate, which counted one transmission per link where a flood makes about 2E − N), and the 50 ms rebuild coalescing — an 8,192-entry rebuild is 7–9 ms and an era costs a receiver 3 rebuilds, so **decision 7(b) is not reopened**.
  - **Defaults changed, each because a scenario failed or stalled without it:** (1) late-attacher replay is paced like a node's own parts (a 20-era cache replay dropped 1,728 parts over the attacher's budget and it never completed); (2) the repair client asks each source for no more than its 256/s serve budget answers, and continues where a split round stopped (one round named 3,772 parts; the rest were dropped silently and their revisions gave up for a keep-alive); (3) after its 5 s window a revision is retried slowly — 5 s, doubling to 30 s — instead of only after the stream's next part or refresh, and any part or refresh during rounds restarts them (200 nodes at 1 % loss had stragglers for 142 s; a 16-hop chain at 5 % never completed; after: 4.1 s and 3.4 s); (4) a broadcast of paced parts sends to up to 16 peers at once (a 2,201-part era to 30 peers held `announce_capabilities` 49.9 s; after: 1.7 s); (5) the leaf's repair rounds ask a peer for no more parts than its verification bucket holds (an ESP32 repairing a 1,001-part anchor era drew 4,453 parts from the anchor; after: 1,931, at the same 15.7 s).
  - **Not changed:** the anchor does not pace its push to RTC leaf sessions at an ESP32's 64/s (it cannot tell an ESP32 from a browser, and a browser would pay 30 s for a 2,000-part era); an ESP32 drops one push's excess once. The per-entry store has no budget across origins (each origin ≤ 8 MiB; 20 large origins held 4.0 MB) — recorded in the soak report, not changed.
  - **Witnesses:** `mesh::capability_parts::tests::a_round_asks_a_source_for_no_more_than_its_serve_budget` (new), `…::the_repair_client_backs_off_to_the_window_then_retries_slowly` (renamed from `…_then_waits_for_the_next_refresh`, rounds rewritten for the slow retry), `…::the_repair_client_waits_for_quiet_then_asks_each_source_in_order` (the slow retry and the mid-round refresh), leaf `cap_parts::tests::an_embedded_leaf_repairs_a_large_anchor_era_within_its_verification_budget`, and the soak smoke. RED by mutation, each confirmed failing: the ask budget off, the split-round continuation off, the slow retry off, the round reset off, the leaf's round cap off; the soak scenarios are the RED for the replay pacing and the fan-out (recorded before/after).
  - **Diagnostics:** `CapabilityPartStats` gains `part_bytes_received` and the gauges `store_bytes` and `union_rebuilds` (`EntryStore::total_bytes` is new).

### Slice 9: the transition release

- **Scope:**
  - Turn `capability_parts` on by default.
  - Release note in `net/crates/net/docs/releases/`, mirrored with `bun run sync:releases`. It covers:
    - the new subprotocols;
    - large sets visible to upgraded nodes only;
    - the dual emission;
    - the `complete` flag and three-valued predicates;
    - the typed refusal;
    - the removal of `0x0C00` scheduled for the next breaking release.
  - `TRANSPORT.md` and `BEHAVIOR.md` updated.
- **Exit:**
  - The full CI suite is green with the default on.
  - `bun run check` passes.
- **Done 2026-12-14 (`c1a137178`):** `feat(discovery): capability parts slice 9 — the transition release: capability parts on by default`. As landed, with the deviations:
  - **The default:** `capability_parts_default()` is `true`. The `fixtures` override is inverted: `NET_TEST_CAPABILITY_PARTS=0` turns the default OFF, so the slice-5 CI arm (`CortEX tool announce + re-announce baseline`) now runs the two announce-contract binaries with parts **off** — the main step runs them on — and keeps the one-packet path covered while it is still a supported configuration. Every surface that mirrors the default says so: `MeshNodeConfig::capability_parts`, `MeshBuilder::capability_parts`, Node `capabilityParts` (`bindings/node/src/lib.rs`, the TS SDK), Python (`NetMesh`, `net_sdk.MeshNode`), C/Go (`capability_parts` key, `MeshConfig.CapabilityParts`, the Go README and `ErrCapabilityRefused`'s doc), `SUBPROTOCOLS.md`. The transition behaviour is unchanged: both formats accepted, the `0x0C00` copy still sent while the set fits one packet.
  - **Tests that relied on the old default, pinned off with the reason in place:** core `an_announcement_over_the_packet_limit_is_refused_with_parts_off` and `serve_rpc_rolls_back_a_service_whose_tag_cannot_be_announced` (it walks the one-packet boundary), SDK `capability_snapshots::an_announce_over_a_budget_is_the_typed_refusal`. No assertion was weakened; every other suite run (below) passed with the default on, unchanged.
  - **Release note:** `net/crates/net/docs/releases/RELEASE_v0.48_COMIN_UNDER_FIRE.md`, mirrored to `web/` (`bun run sync:releases`; `check:releases` passes), with its curated title in `web/scripts/sync-releases.mjs`. **Deviation:** the version (0.48) is this slice's proposal — `RELEASE_STEPS.md` sets it at release time (steps 1–2); the codename, "Comin' Under Fire" (Def Leppard, 1983), was chosen by the owner on 2026-12-15, and nothing was version-bumped; the note says it is not released yet. It covers the new subprotocols, large sets announceable, the typed refusal and its kinds, the Go code -128 → -138, the changed refusal messages, `complete` and three-valued evaluation, the browser package, the transition rule and the removal of `0x0C00` in the next breaking release, "upgrade relays first", and what changes for operators.
  - **Docs:** `TRANSPORT.md` (capability announcements on the wire: MTU-sized parts, budgets, pacing), `BEHAVIOR.md` (entries, parts, the union, completeness, the transition, refusals); the `@net-mesh/sdk` and `net-cli` CHANGELOGs.
  - **Not done here:** slice 10 (removing `0x0C00`) and slice 11 (org-scoped parts), as planned.

### Review of PR #1615 (2026-12-15)

Fixes to slices 0–9 from the code review, one commit each (`fix(discovery): capability parts review — …`). Each records a deviation from the slices above:

- **What junk parts may cost a receiver.** Decision 9's budgets bounded partials, not streams: any verified part opened a stream, a refresh could name 65,535 parts at revision 255 with an expiry that never comes, and the repair client rebuilt every `Want` of every incomplete stream each tick. Added local budgets to `ReceiverProfile` (rule 7): `max_streams` (native 2^20, the fold's operating point of a million publishers; browser 1,024 and ESP32 4, the leaf's `MAX_ORIGINS`), past which the least useful stream goes (one holding no entry first, then the least recently touched; `RemovalReason::Evicted`); `max_parts_per_stream` (32,768: four full eras at the 8 MiB per-origin body budget, 4 KiB of bitmap); `max_ttl_secs` (a day; a later signed expiry is clamped on arrival). The native profile now also caps a stream at the store's budgets (16,384 entries and tombstones, 8 MiB), so the receiver itself is bounded per origin. The native handler refuses a part of another scope, or one past these bounds, BEFORE verifying it, and does not forward it (`parts_out_of_bounds`): slice 11's org-scoped parts ride inside `0x0C04`, never bare. The repair client skips a stream still in its quiet period and builds `Want`s only for a revision that is due and whose source has room.
- **Tenant confinement across an era.** The relay cache reset a stream on a new era with the tenant resolved now, which is none once the origin is no longer a session peer, so a leaf's new era reached every tenant. A new era now keeps the stream's recorded tenant unless a new one resolves (fail closed, as the whole-set `HeldAnnouncement` does). The cache is generic over the tenant (`CacheTenant`) so the rule is witnessed without `webrtc`.
- **Withdrawing the union withdraws only the union.** Slice 3's eligibility floor evicted the union with `Fold::evict_node`, which drops every fold key of the origin, including class memberships it published through the fold subprotocol. The store now removes only `(class 0, origin)`, and only at the generation it installed (`Fold::evict_key_if`), so a whole-set entry written over it since is not its to remove either.
- **A set that cannot be entries but fits one packet is not refused.** Slice 5's announce-time check (above) refused every `NotEntries` with parts on, so a set 0.47 announced (a metadata key over 255 bytes, a tool whose derived positional tag leaves no room for the position) was refused by the transition release. Now such a set goes out as the whole-set copy alone, as on 0.47, and the emitter withdraws any earlier era (`PartEmitter::withdraw`): nothing stale is pushed to new sessions or served to `Want`s; peers that heard the earlier parts ignore the copy until those parts expire (decision 11). `not_entries` remains for such a set over one packet. **Slice 10 must decide** what such a set becomes once `0x0C00` is gone (refused, or the entry id limit raised).
- **The leaf sends each peer the era it lacks.** Slice 7's leaf announced to one peer at a time through the emitter's shared broadcast cursor (`take_broadcast`), so only the first peer got the era; a second anchor, or a new session after a reconnect, got a diff, a refresh or nothing (and a set over one packet has no whole-set copy), with no era to repair from until the next keep-alive. The emitter gained `catch_up(mark) -> (parts, mark)` with one `SentMark` per peer: the whole era to a peer sent nothing of it, else the revisions and refresh since. The leaf keeps a mark per session peer and drops it with the session.
- **An entry refused here drops what it supersedes, and keeps its origin incomplete.** Slice 4 removed the superseded version only for blob-heat and budget refusals, so an entry the store refused as invalid or reserved, or whose body did not decode here (version skew), left the replaced version served; and `complete` came only from the part bitmaps, so a negated predicate matched on an entry this node had dropped (decision 2). One mechanism now: `EntryStore::refuse(origin, kind, id, (era, revision))`, which every non-stale refusal goes through (the store's own and the glue's undecodable and blob-heat ones), removes the superseded version and records the refused version; an origin with any refusal standing reads incomplete in the union, and an older assertion of the key is stale. A refusal stands until the entry is accepted, removed (a tombstone, the era sweep or its expiry — the receiver's `EntryRemoved`) or the origin is forgotten. The receiver does the same for what IT skips over its local budgets (stream caps, an entry over `max_entry_bytes` inside its interest), so the leaf's caps count too; an interest skip still does not. The ESP32 model test of slice 8 now measures "every part held", since with 200 tools past the embedded entry cap the anchor is never complete there.
- **A split round whose rest arrived ends (after merge, master CI).** Slice 8's split-round continuation (change (2) above) asked only past the highest part asked so far, and counted no attempt until the whole revision had been asked. When the rest of the revision arrived meanwhile while a part asked for earlier was still missing (its answer lost, or its slice's partial evicted and the part marked missing again), the continuation asked for nothing on every pass: no attempt, so no back-off, no window and no give-up, and the node stayed incomplete until the origin's next revision. The soak smoke failed on it in CI and in 3 of 12 local runs (one of nine nodes stuck holding all but parts 109–112 of a 301-part revision, its only round split at 256 of 283 parts). The round now ends when nothing is missing past its split point, and the next round asks again. Witness: `mesh::capability_parts::tests::a_split_round_whose_rest_arrived_meanwhile_asks_again_for_what_is_missing`. The leaf's repair client counts every trimmed round as an attempt and has no such state.
- **A repair round asks for what is overdue, not for a flood still on its way (PR #1617, release CI).** §7's repair client asked for every missing part of a revision 500 ms after its last arrival. When forwarding stalls (in the soak smoke, cut-through forward tasks waited 0.5–2.2 s for a runtime busy verifying), a node 500 ms into a pause asked for the whole tail of the revision (holding parts 0–15 of 301, it asked for 16–300), and the flood then delivered most of it anyway. CI run 49664310431 asked for 2,715 parts and served 1,993 against 367 lost (served 28 % of the parts on the links; the smoke's bound is 20 %). Missing parts are now overdue once the stream has been quiet as long as they would take at the pace the revision has flowed at (`MissingRevision::overdue` in the wire receiver: gaps of `FLOW_PAUSE_MS` = 500 ms or more are pauses, not the pace), held between the 500 ms quiet period and the multipart window. Holes below the highest part that arrived are timed on their own count, so they go first, and the tail goes with them later. Parts no round has asked for that become overdue start a fresh round, so a lost tail is asked for at the window and not after the hole's back-off. The core and the leaf use the same rule. The selective re-request, the budgets and the split-round ending above are unchanged. Smoke, 10 runs: served 1.4–5.7 % of the parts on the links (5 runs before: 14.7–18.8 %), 81–365 parts asked for against 279–342 lost. Witnesses: `mesh::capability_parts::tests::a_revision_whose_flood_paused_is_asked_for_its_holes_not_its_tail` and `…::the_tail_of_a_revision_whose_flow_stopped_is_asked_for_by_the_window`, the same two in the leaf's `cap_parts::tests`, and `cap_part::receiver_tests::a_missing_revision_is_overdue_at_the_pace_it_flowed_holes_first`.

### Review after v0.48: part expiry on catch-up and repair (2026-12-16)

A reviewer of PR #1619 (slice 11) found that a part keeps the expiry it was first signed with, and asked whether the public plane shipped in v0.48 (#1615) has the same problem. It does. Fixed on `parts-expiry-catchup`, against `524f99349` (v0.48.0 is `b26285528`).

**The bug.** Every part of an era carries the expiry it was signed with, one TTL (300 s) after the era started. A diff's parts carry one TTL after the diff. A keep-alive signs only its refresh part. Three paths re-send the held parts as they were signed:

- **The origin's whole era to a new session peer.** `PartEmitter::catch_up` / `full_era`, called from `own_parts_for` in `push_local_announcement` and `broadcast_emission`, and from the leaf's `announce_capabilities`.
- **The origin's `Want` answers.** `PartEmitter::lookup`, called from `CapabilityParts::serve` and the leaf's `handle_capability_repair`.
- **Relays.** The relay part cache (`PartCache`) keeps the first copy of each part verbatim. A refresh raises the stream's expiry, so `prune` keeps the stream, and `lookup` and `replay` send the expired copies.

A receiver checks a part's own expiry before anything else. `CapPartReceiver::receive_inner` returns `PartVerdict::Expired` when `header.expiry <= now`, before the era, the bitmap or any refresh is consulted. A refresh only extends entries the receiver already holds (§5). So the keep-alive rescues nothing.

In the core, a refused part is also not forwarded or cached, and its dedup key is recorded, so a later unexpired copy is dropped unverified unless the node asks for it.

One more gap made it worse. The repair client's sources were the peers that delivered *data* parts of the revision or era, plus the origin if it is a session peer. A late attacher behind a relay hears only the refresh usefully, so it had no peer to ask at all.

Result: from one TTL into an era until the origin's next era (compaction, a new owner certificate, a restart), these are dead:

- a node attaching to the origin, or to a relay;
- a node that missed parts;
- every repair.

A set that fits one packet is still carried by the whole-set `0x0C00` copy. A set over one packet, the case parts exist for, is not. The leaf has the same emitter, so it has the same bug as an origin.

**Evidence.** Four real-UDP witnesses in `tests/capability_entry_parts.rs`, RED at `524f99349` with only the tests added (`32c4d836d`). The origin has 200 tools (no whole-set copy), a 4 s TTL and a 2 s keep-alive, and the witness acts 6 s into the era:

| Scenario | What happened at `524f99349` |
|---|---|
| A peer attaching to the origin | Received 382 parts and verified 380. Took 6 (the refreshes), refused 374 as expired. Sent 10 `Want`s; the origin answered them with the same expired parts. |
| A part the push loses, repaired from the origin | The same counts. |
| A late attacher behind a relay | Took the 5 refreshes and refused the 34 replayed data parts. Sent no `Want`: it had no source. |
| A `Want` to a relay | The node heard only refreshes (8 taken), had no source, and sent no `Want`. |

**The fix.** Three parts, none on the wire.

1. **The origin renews its held parts at each keep-alive** (the owner's decision for #1619 open item 1).
   - `PartEmitter::make_refresh` now also re-signs every held part whose signed expiry is before the refresh's, with the refresh's expiry (`PartEmitter::renew`).
   - Re-signing uses a new codec helper, `renew_part`. It sets the expiry and zeroes the signature, keeping every other byte, `hop_count` and `scope` included.
   - What `catch_up`, `full_era` and `lookup` hand out is therefore unexpired while the origin keeps announcing.
   - Nothing renewed is broadcast, and no peer's `SentMark` moves.
   - New counters: `EmitCounters::parts_renewed`, and `CapabilityPartStats::parts_renewed` in the core.
   - *Since perf audit 106 (2026-12-22):* the re-signing is no longer part of `make_refresh`. `PartEmitter::renew_held` does it, once per keep-alive at most, when the node is about to hand parts out: a peer that lacks some of the era, or a `Want` for it. The org plane still renews at each keep-alive, since it re-seals every held part then.
2. **A relay never sends a cached part past its own expiry, and fetches an unexpired copy instead** (pull-through).
   - **What it holds.** `PartCache` keeps each part's signed expiry. `lookup` returns the unexpired parts and the numbers of the expired ones. `replay` withholds expired parts, an expired refresh included, and names their revisions.
   - **The answer.** A `Want` that finds no unexpired copy is answered `NotHeld`, so the asker moves to its next source.
   - **The fetch.** For an expired revision, the relay asks its own source for every expired part of that revision (`Inner::pull`).
     - The source is chosen as the repair client chooses one: the revision's deliverers, then the era's, then the origin if it is a session peer. The asker is never chosen.
     - At most one fetch per revision per second, under the per-source ask budget.
     - The dedup keys of the parts asked for are forgotten first, as the repair client does.
   - **The answer to the fetch.** The relay's receiver calls the unexpired copy a `Duplicate`. The cache replaces its copy when the new signed expiry is later (`PartCache::insert` now returns whether it took the part). The copy is passed on to the peers that wanted that revision: each waiter for 5 s (`PULL_WAIT_MS`), at most 16 per revision, under each one's serve budget. It is not forwarded.
   - **A chain of expired relays.** Each relay does the same in turn, so the copies come down hop by hop.
   - **A late attacher.** The replay starts the same fetch, with the attacher as waiter, so the attacher is sent the copies without asking. A v0.48 attacher never asks a peer that delivered only a refresh, so this is the path that reaches it.
   - **New counters:** `cache_parts_expired`, `cache_pulls_sent`, `cache_parts_renewed` and `renewed_parts_passed_on`.
3. **A refresh's deliverer is a repair source.** `ingest` records the delivering peer for refreshes too. A node that heard only a refresh now asks the peer it came from.

**Against the design's rules.**

- **Dedup (§3, §8).** A renewed part has the same `(origin, scope, era, revision, part_number)`. A holder drops it before verifying, so renewal costs holders nothing. Refreshes are still keyed by their expiry as well.
- **Signing and replay (§3).**
  - Each part is still verified on its own (rule 3). A renewed part has a fresh origin signature; no receiver trusts a part on the strength of another.
  - A renewed part carries the refresh's expiry, so it asserts nothing longer than the refresh already does. An origin that stops announcing stops renewing, and its parts lapse as before.
  - A replayed old copy is still refused by its own expiry.
- **Generations (§4).** The era does not change: no sweep, no re-flood. Diffs and tombstones keep their order (last writer wins by `(era, revision)`), because a renewed part keeps its revision.
- **Keep-alive (§5, decision 4).** The wire cost of a keep-alive is unchanged, 121 B per link. The origin's CPU is not: each keep-alive re-signs the era. That is about 200 signatures, a few ms, for the 200-tool set. The worst case is about 8,300 for an 8 MiB set, roughly 0.1–0.2 s every 150 s, under the emitter's lock.
- **Selective re-request (§7).** No new message. `NotHeld` keeps its meaning ("not from me now"). The relay cache still holds and serves verbatim origin-signed parts; it just prefers the later-expiring copy.
- **Verification budgets (decision 12).** Unchanged. A node is sent only parts it lacks: renewed parts go only to new sessions and askers, and a pass-on is charged to the waiter's serve budget. A relay no longer spends an attacher's verifications on parts it must refuse.
- **Forwarding (§8).** A renewal (`Duplicate`) is not forwarded. Cut-through, split horizon and the hop limit are unchanged.

**Not chosen.**

- **(b) A new era before the TTL.** This is decision 4's option (i): the whole set re-flooded every keep-alive, about 27.6 MB per refresh mesh-wide in §5's example against 18 KB. Every receiver would also run an era sweep each time. The owner rejected the same option for the org plane.
- **Re-signing on demand, at serve time.** It puts the signing key on the serve path, with CPU proportional to askers: a `Want` flood becomes a signing flood. It also does nothing for relays. Renewal at the keep-alive costs a fixed amount, whoever asks.
- **A receiver that accepts an expired part when a later refresh covers it.**
  - v0.48 receivers and every deployed leaf would still refuse, so it fixes nothing for them.
  - It contradicts §3's "nothing is ever trusted later on the strength of another part".
  - The replay sends the refresh last, so it would cost a repair round anyway.
- **A long signed expiry on data parts.** It breaks liveness: a dead origin's entries would be held until that expiry, up to the receiver's one-day clamp.
- **Relays that keep their caches fresh on their own,** by periodic fetch or re-flood. That is (b) again, per relay.

**Wire compatibility.**

- **Formats.** No new format, flag, subprotocol id or message.
- **v0.48 receivers.** Renewed parts are well-formed parts with valid signatures, so v0.48 receivers and deployed leaves accept them.
- **v0.48 askers.** A v0.48 asker of an upgraded relay gets `NotHeld`, then the passed-on copies. Their dedup keys are forgotten, because it asked for them. A v0.48 late attacher of an upgraded relay gets the copies from the replay's fetch.
- **What stays broken.** A v0.48 relay in the path keeps serving expired copies, and a v0.48 origin, native or leaf, keeps handing them out, until upgraded. That warrants a 0.48.1.

**How slice 11 (#1619) adopts it.** This closes its open item 1 once adopted.

- **Renewal.** It lives in the shared emitter and is scope-agnostic. `renew_part` keeps `scope`, and `PartEmitter::for_scope` emitters renew at their keep-alives once #1619 rebases.
- **Sealing.** The org origin seals at sync time and keys its sealed envelopes without the data parts' expiry (`OrgEmitter::sealed`, `SealKey`). It must therefore re-seal the renewed parts whenever `parts_renewed` moves; otherwise `own_for` and sealed `Want` answers keep the old envelopes.
- **The member cache.** `OrgCache` needs the same rule: keep each part's signed expiry, never serve or replay an expired copy, fetch an unexpired one over the sealed repair, and pass it on. `Inner::pull`'s source order and once-a-second bound carry over.
- **The re-flood.** S11-3's re-flood can then re-flood the current, renewed era, or keep the fresh-era deviation of `803c96304`. Either is correct; the renewed era moves less.
- **Done 2026-12-17** on `parts-org-renewal`: see "Decision 1A on the org plane, and eviction inside a full share" at the end of slice 11.

**Witnesses.** Each was RED before its fix part and GREEN after. Every RED was confirmed by the mutation named, then reverted. All were run in this worktree's own target directory.

| Witness | Covers | RED by |
|---|---|---|
| `capability_entry_parts::a_peer_attaching_past_the_part_ttl_gets_the_origins_era` | the reproduction; the session-open push | `524f99349`; M1 |
| `…::a_part_lost_past_the_part_ttl_is_repaired_from_the_origin` | the origin's `Want` answer | `524f99349`; M1; M6 |
| `…::a_late_attacher_through_a_relay_past_the_part_ttl_gets_the_era` | the relay's replay and fetch | `524f99349`; M1; M3; M4 |
| `…::a_want_to_a_relay_past_the_part_ttl_is_answered_unexpired` | a `Want` answered by a relay | `524f99349`; M1; M2; M4; M5 |
| `mesh::capability_parts::emit::tests::a_keep_alive_renews_the_held_parts_so_the_era_is_obtainable_past_the_ttl` | renewal: `catch_up`, `lookup`, holders' dedup | M1 |
| `mesh::capability_parts::tests::a_relay_withholds_an_expired_cached_part_and_passes_on_an_unexpired_copy` | the cache rule, fetch, renewal, pass-on | M2; M4 |
| `mesh::capability_parts::tests::the_peer_that_delivered_only_a_refresh_is_asked_for_the_era` | refresh deliverers as sources | M5 |
| leaf `node::parts_tests::a_peer_announced_to_past_the_part_ttl_gets_the_era_unexpired` | the leaf's `catch_up` | M1 |
| leaf `node::parts_tests::a_want_past_the_part_ttl_is_answered_with_unexpired_parts` | the leaf's `Want` answer | M1 |
| `net-mesh-wire` `cap_part::tests::a_renewed_part_differs_only_in_its_expiry_and_signature` | the codec helper | (new function) |

The mutations:

- **M1:** `make_refresh` does not call `renew`.
- **M2:** `PartCache::lookup` treats every cached part as unexpired, which also means no fetch.
- **M3:** `PartCache::replay` sends expired parts and names nothing to fetch.
- **M4:** `PartCache::insert` keeps the first copy.
- **M5:** deliverers are recorded for data parts only.
- **M6:** `serve` answers `NotHeld` for this node's own parts.

`the_repair_client_builds_wants_only_for_revisions_that_are_due` changed with part 3. Its junk refreshes now have a source, the peer that delivered them, and the witness now checks that they cost that peer's serve budget (256 parts) and no more.

### Later, not in this release

- **Slice 10, sending: done 2027-01-01**, as the owner decided. Nodes and leaves send parts only, an
  owner-scoped set only as org parts, and `capability_parts` is gone everywhere. A set that cannot be
  entries is refused. Granted envelopes stay (S11-4). `0x0C00` is still received and forwarded, so a
  node older than 0.48 is discovered but does not discover others. What is left is its ingest, below.
- **Slice 10, the rest (a later breaking release):**
  - remove `0x0C00` ingest;
  - remove the three legacy golden vectors;
  - remove the `MAX_BLOB_HEAT_TAG_BYTES` trim and `relay_announcements`.
- **Slice 11 (decision 10):** org-scoped entries as scope ≠ 0 parts inside `0x0C04` envelopes, removing the 6,144-byte `DescriptorTooLarge` drop (gap 3). Designed 2026-12-16: see "Slice 11: org-scoped announcements on parts" below.
- **Unscheduled:** per-entry body compression, if slice 8 shows prose-heavy sets dominating.

### Slice 11: org-scoped announcements on parts (decision 10)

**Status: designed 2026-12-16 against `b26285528` (master, v0.48.0); implemented the same day on `announce-parts-org` (see "Done 2026-12-16" at the end of this section). The owner took decisions S11-1 to S11-6 as recommended on 2026-12-16, and the code implements them.** This section answers the questions slice 11 was left with: scope ids, packing, forwarding and caches, repair, the fold and ownership, the transition, the leaf, and the SDK surface. "Decisions taken (S11)" at the end records each choice and the alternatives not chosen. Line numbers below are at `d13b0ec3b` (the branch after the review of PR #1619).

#### What is org-scoped today

- **Two audiences, one subprotocol.** `0x0C04` (`SUBPROTOCOL_SCOPED_CAPABILITY_ANN`) carries `ScopedCapabilityAnnouncement` envelopes (`behavior/org_scoped_ann.rs`) inside an unsigned relay frame, `version = 1 ‖ hop_count ‖ envelope` (`behavior/org_scoped_relay.rs:54-103`).
  - The envelope's cleartext framing is signed by the provider: provider, owner org, the provider's 156-byte membership certificate, audience handle, grant id, generation, expiry and nonce.
  - The descriptor is sealed with XChaCha20-Poly1305 under the audience's discovery key, padded to 256-byte buckets, with the framing as associated data.
  - **Owner audience:** ONE envelope per emission carries every owner-scoped service as an `nrpc:<svc>` tag (`owner_scoped_envelopes`, `mesh.rs:26064-26109`). It is sealed under the org-wide owner audience key that every adopted node of the org holds, and its grant id is the all-zero sentinel.
  - **Granted audiences:** one envelope per active provider grant (`granted_envelopes`, `mesh.rs:26135-26237`). Ingest refuses any descriptor that is not exactly one tag naming the grant's capability (`descriptor_binds_grant_capability`, `org_scoped_ingest.rs:691-713`). A granted envelope never grows.
- **Members store; every node forwards.**
  - Every node runs `decide_scoped_relay` (`org_scoped_relay.rs:407-459`): the outer signature, the hop-0 binding, a coarse expiry check, and a dedup gate on `(provider, grant_id, handle, generation)`. It then forwards the frame opaque.
  - A node holding the audience also opens the envelope (`ingest_scoped_announcement`, `mesh.rs:44891-45189`). It checks its own standing, the org, the handle, the provider's certificate and revocation floor, and the expiry clamped to the certificate, then opens the AEAD.
  - It stores ONE record per `(audience scope, provider)` in the `ScopedDiscoveryState` (`org_scoped_store.rs`), which is structurally separate from the public fold. Owner-plane discovery (`owner_private_capability_providers`, the OLB routing registry) reads only that store.
- **Gap 3, measured.**
  - The envelope is capped at 6,144 bytes (`MAX_SCOPED_ANN_ENCODED_BYTES`). The fixed framing (391 bytes) and the AEAD tag (16) leave 5,737 bytes of plaintext, and 5,632 after bucket padding.
  - A service costs its name plus about six bytes in the postcard descriptor, so the owner envelope stops at roughly 150 services with 30-character names.
  - Over that, `owner_scoped_envelopes` logs `DescriptorTooLarge` and returns nothing. The whole owner set goes dark at every member, and the provider is not told.
- **Gap 3b, found while designing, and worse than gap 3.**
  - `ScopedDiscoveryState::ingest` refuses any record that declares more than `MAX_DECLARATIONS_PER_RECORD` = 64 capabilities (`org_scoped_store.rs:123`, `:1056`). The refusal is counted as `too_many_declarations` and nothing else.
  - So an owner set of 65 services fits the envelope today. It is sent, forwarded and opened, and then refused by every member. The owner plane's real limit is 64 services, not 150.
  - Removing gap 3 alone would change nothing observable, so slice 11 has to raise this bound for owner records (decision S11-2).

Slice 11 is therefore about the **owner audience**. Granted envelopes stay as they are: one tag each, never near the cap.

#### 1. Scope ids

- **`scope = 1` is the owner audience** (`SCOPE_ORG_OWNER`, beside `SCOPE_PUBLIC = 0`, in `net_wire::cap_part`). It means the provider's owner audience, in the org its membership certificate names.
  - It is a constant, so it is stable.
  - A provider has one owner audience at a time: its certificate names exactly one org, and an org has one owner audience key. So within an origin it cannot collide.
  - Scopes `2..=0xFFFF` stay reserved. A granted audience would need a scope per grant and a rule mapping grant ids onto scopes; nothing needs that while a granted descriptor is one tag (decision S11-4).
- **Relays never see the scope.** The whole part is the envelope's sealed plaintext: header, scope, era, revision, part number, records and signature. A relay sees the same envelope framing it sees today, and nothing of the part.
- **No splicing, and no replay into another scope.** These checks make a scope-1 part usable only as what it was signed for:
  - **Signed scope:** the part's scope is in its signed bytes (§3: everything but `hop_count`), so it cannot be relabelled 0 or anything else.
  - **Never bare:** on `0x0C05` a scope ≠ 0 part is refused before verification and never forwarded (native `CapabilityParts::in_bounds`, review of #1615). The leaf moves its own check before verification in this slice. A member that extracts a part it decrypted therefore cannot get it materialized in anyone's public view.
  - **Bound to its envelope:** inside `0x0C04`, a part is taken only from an envelope that passed the full owner ingest authority above, only if its scope is exactly 1, and only if its `entity_id` is the envelope's provider. A public part wrapped into an envelope is refused by its scope. Another member's part re-wrapped by a provider is refused by its key.
  - **Immovable:** a part cannot move between envelopes. The provider's outer signature covers the ciphertext, and the AEAD binds the ciphertext to the framing (provider, org, handle, grant id, generation, expiry).
  - **Two forms that cannot be confused:** the envelope's version byte (2 for parts) is under the outer signature, and a parts envelope's associated data starts with the domain `net.cap.org-part.v1`. One form's ciphertext therefore does not open as the other. Legacy ingest refuses version 2, and the parts path refuses version 1.
  - **Replays within the scope** are the receiver's business, exactly as for scope 0: per-part duplicates, the era fence and lower-era rule (§4), last-writer-wins by `(era, revision)` (§6), and the part's signed expiry.

#### 2. Packing

- **One part per envelope.**
  - A parts envelope has the v1 layout with version byte 2. Its plaintext is one signed part, padded to a FIXED 1,280 bytes: five 256-byte buckets, since a part is at most 1,144 bytes (1,146 with the length prefix).
  - Every parts envelope is therefore 391 + 1,280 + 16 = **1,687 bytes**, or 1,689 with the relay frame. That is well inside the 6,144-byte cap.
  - The cap no longer limits the set: an owner set is as many envelopes as it has parts.
- **Why a fixed size.** With bucket padding alone, every relay could tell a refresh (121 bytes, one bucket) from a full part (five buckets). With a fixed size a relay learns only the envelope COUNT, which is about what the legacy bucket count told it, and the timing, which re-announces already showed.
- **Why not several parts per envelope.** The 5,632-byte plaintext budget holds four 1,146-byte parts, which would save three quarters of the envelope framing and outer signatures. But:
  - a lost IP fragment would lose four parts;
  - repair would resend four, because a member can resend only the provider's verbatim envelope and can never re-seal one;
  - the envelope would still be far over one MTU.

  This is decision S11-1.
- **Not MTU-sized.**
  - A 1,689-byte envelope rides IP fragmentation, as every `0x0C04` envelope already does (they reach 6 KB today).
  - An MTU-sized parts envelope would need inner parts of about 735 bytes. That means an emitter part-size parameter and a second part-size profile.
  - It is recorded as a later refinement under decision S11-1.
- **The fixed size is the emitter's policy, not a wire rule.**
  - On the wire, a parts envelope's plaintext is one part, length-prefixed and padded inside the AEAD to whole 256-byte buckets, up to the envelope's existing plaintext cap (5,632 padded bytes, so a part of at most 5,630 bytes).
  - A receiver accepts any such size. The origin pads every envelope of a stream to one size: 1,280 bytes for today's format-`0x01` parts.
  - This keeps a larger part format possible without a new envelope version (next bullet).
- **Post-quantum part formats (the signature-agility plan, PR #1613, `CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`, CA-D1 and CA-D9).** That plan proposes a part format `0x02` with a signed `sig_alg`. A composite Ed25519 + ML-DSA-65 signature is about 3,373 bytes, and under its recommended CA-D1 (a) a public part grows to `MAX_EVENT_SIZE` (8,104 bytes).
  - **Such a part cannot ride one envelope.** 8,104 bytes is over the 5,630-byte part cap, and over the whole 8,192-byte packet once the 391-byte framing is added. So a scoped stream's parts must stay at or under 5,630 bytes. A composite part of that size still carries about 2,200 bytes of payload after its ~3,431 bytes of header and signature.
  - **What slice 11 commits to.** Nothing in its packing or scope binding assumes format `0x01`:
    - the plaintext size is the emitter's choice within the cap;
    - the binding checks read `scope` and `entity_id`, which format `0x02` keeps (shifted by one byte);
    - the envelope's version byte and AAD domain name the envelope kind, not the part format.
  - **What would change with format `0x02`:**
    - the scoped emitter takes a part-size bound (5,630 bytes, not 8,104);
    - the origin pads composite-part envelopes to the full 5,632 bytes;
    - the receiver's `Part::decode` learns format `0x02`;
    - the org stream key gains the format, as that plan does for public streams (CA-D3).
  - **The envelope itself** carries its own Ed25519 outer signature and the provider's 156-byte certificate. Moving it to a composite signature is a new envelope version, which that plan leaves out of its scope.
  - **Under CA-D1 (b)** (a signed root per revision), data parts stay at 1,144 bytes and fit as they do now. The ~3.5 KB root unit fits one envelope's 5,630-byte part budget.
  - This is decision S11-6.

#### 3. Forwarding, identities and caches

- **Relays forward exactly as today.** `decide_scoped_relay` is unchanged: a parts envelope is outer-verified, hop-0 bound, expiry-filtered and deduplicated like any other, and forwarded opaque.
- **Each parts envelope has its own relay identity.**
  - The relay gate keys on `(provider, grant_id, handle, generation)`. For a parts envelope, `generation` is therefore a per-envelope identity: `max(previous + 1, unix_ms × 1,024)`, monotonic across restarts as long as the wall clock is.
  - An envelope is sealed ONCE per part, and the same bytes go to every peer. Copies of one part then dedup at every relay, as copies of one legacy envelope do.
  - Sealing once per peer instead would make each copy a fresh identity and multiply the flood by the fan-out.
- **Old relays do not forward parts envelopes:** their decoder refuses envelope version 2.
  - Parts cross upgraded relays only, so the v0.48 note's "upgrade relays first" applies.
  - The legacy envelope still goes out while it fits (§6).
- **What a non-member holds: nothing it can read, and nothing it can index.**
  - It holds the relay gate's identities, as today.
  - It cannot read part numbers, so it cannot cache envelopes by part or answer for them. It never holds plaintext.
  - The public relay part cache never holds org parts: the org plane has its own receiver and its own cache.
- **What a member holds:**
  - the verbatim sealed envelopes it opened, indexed by `(origin, era, revision, part)` for the current era. This is the **org part cache**: 16 MiB, least recently used origin out. Sealed `Want`s are answered from it.
  - the decrypted entries in its org receiver, which it is entitled to.

  The origin keeps the sealed envelopes of its own current era.
- **Late attachers.**
  - The origin sends its whole org era, as verbatim sealed envelopes, to a session peer that has none of it. It keeps one mark per peer, exactly as for its public era (the `catch_up` fix in the review of #1615).
  - Nodes do not replay other origins' org envelopes. A late member that hears a refresh repairs by sealed `Want`.
- **Anti-entropy.**
  - Consider a member whose every path to the origin runs through non-members, and which has no session to the origin. It has no one to repair from, because non-members cannot answer.
  - The origin therefore re-floods its whole current org era every fourth keep-alive (about 10 minutes with the defaults). The re-flood is freshly sealed, so its new identities pass the relay gates. As landed after the review of PR #1619, the re-flood was a new era of the same set, freshly signed: the current era's parts expired one TTL after it started, before the re-flood was due. Since decision 1A (2026-12-17) the re-flood is the current era as the keep-alive that brings it renewed it, re-sealed under fresh identities (see "Decision 1A on the org plane").
  - An owner set of 300 services is about 11 parts, so a re-flood costs about 19 KB per link.
  - This is decision S11-3.

#### 4. Repair for scope ≠ 0

- **Cleartext repair never touches an org scope.** A node never sends a `0x0C06` `Want` or `NotHeld` that names scope ≠ 0. The public serve path answers one with nothing at all — no parts and no `NotHeld` — so the answer is the same whether or not the stream exists.
- **Sealed repair.** A new `0x0C06` message, type `0x03`:

  ```
  SealedOrgRepair = 0x03 ‖ version 0x01 ‖ asker entity_id (32) ‖ issued_at (u64, unix s) ‖ nonce (24)
                    ‖ ct_len (u16) ‖ ciphertext ‖ signature (64)
  plaintext       = the asker's owner_cert (156) ‖ a Want or NotHeld in the 0x0C06 codec, padded to 256-byte buckets
  AAD             = "net.cap.org-repair.v1" ‖ asker ‖ issued_at
  signature       = Ed25519(asker, "net.cap.org-repair.v1" ‖ every byte before the signature)
  ```

  - It is sealed under the owner audience key.
  - A non-member sees an opaque message of about 400 bytes from a session peer. It cannot open it, and drops it without answering, which looks the same as a member that holds nothing.
  - The certificate rides inside the ciphertext, so a non-member cannot read the asker's certificate. It does learn that the asker holds the owner audience key, since only members send this message type (review of PR #1619, open item 3). The owner accepted this on 2026-12-16 as S11-5-class metadata (see S11-5 below).
- **Who may ask:** a current member — a node holding the owner audience key AND a membership certificate of this org that is valid and not below its revocation floor. The server checks, in order:
  1. the asker is the session peer (`from_node`): a sealed request is never relayed;
  2. `issued_at` is within ±60 s;
  3. the asker's serve budget;
  4. the signature;
  5. the AEAD, under the server's owner key;
  6. the certificate: member = asker, org = the server's own, valid, at or above the floor;
  7. the server's own standing (§9 of the ingest authority);
  8. the inner message is a `Want` for scope 1, or a `NotHeld`.
- **Who may answer:** the origin, from its own sealed era, and any member holding the envelopes, from its org part cache.
  - The answer is the provider's verbatim sealed envelopes. They are already sealed to the audience and signed by the provider.
  - They ride a **repair-answer frame** on `0x0C04`: relay frame version 2, `0x02 ‖ envelope`. It is unicast to the asker and never forwarded.
  - The relay gate does not deduplicate it, because the asker's gate may still hold the identity of a copy whose part was lost afterwards.
  - A member that holds none of what is asked answers a sealed `NotHeld`, under its own certificate.
- **Budgets.**
  - Serving: the public rate, 256 parts a second per asking peer, on a separate bucket. A refused or unanswerable request costs a token too.
  - Opening answers: the asker opens them under a per-session budget of 2,000 parts a second (decision 12's rate), also on a separate bucket, charged before the outer signature is checked.
  - At a member each parts envelope costs four checks: the outer signature (which every node, member or not, already checks for every envelope), the certificate's signature, the AEAD open, and the inner part's signature.
- **The client** is §7's, with the same timing (quiet period, overdue pacing, back-off to the window, slow retry), over the org receiver. Its sources, in order:
  1. the peers that delivered envelopes of the revision;
  2. the peers that delivered envelopes of the era;
  3. **session peers known to be members**: any provider whose owner envelope, legacy or parts, this node verified;
  4. the origin, if it is a session peer.

  A non-member deliverer stays silent, and the round times out and moves on.

#### 5. The fold, ownership and retraction

- **Org entries never meet the public fold.**
  - They are received by a second `CapPartReceiver` (native profile, interest limited to `service`).
  - They never reach the public receiver, `EntryStore`, union or fold, so no unscoped query can reach them. This keeps the scoped store's own design rule (`org_scoped_store.rs:4-26`).
- **One record per provider, as today.**
  - When a provider's org entries change, the member writes ONE owner record into the `ScopedDiscoveryState`: the same record a legacy envelope produces.
  - The record carries scope `Owner { org, handle }`, the provider, the owner org, and the certificate generation of the latest verified envelope.
  - Its descriptor names `nrpc:<id>` for every `service` entry held.
  - Its expiry is the latest entry expiry, clamped to the certificate's `not_after`.
  - It goes through the same publication gate, the same recheck and the same `state.ingest` as legacy ingest. The recheck covers the authority, the floors, and the provider's certificate generation against the current floor. The index, the change streams, the exact-expiry timer and OLB routing therefore see no difference.
  - A refresh republishes the record with its extended expiry.
- **Entry shape.**
  - An org entry is kind `service`, with id = the service name and body exactly `{}`. That is all the owner descriptor carries today.
  - Any other kind is outside the receiver's interest and skipped. A `service` entry with another body is refused, and drops what it supersedes.
  - So a provider cannot smuggle other discovery state under the owner audience. This applies the granted plane's canonical-shape rule to owner records.
- **Generation.**
  - The record's generation is `2^63 | n`, where `n` is a counter kept by each member.
  - It is above every legacy generation (an announce counter), so a legacy envelope can never supersede a parts record.
  - After a provider's parts expire, its tombstone keeps legacy out until the tombstone horizon. Decision 11's rule, ignore the whole-set form while parts are live, falls out of the store's own rollback protection. It is also checked explicitly (§6).
- **No `node` entry, and no completeness gate.**
  - The public stream's eligibility floor exists because negated predicates read absent entries as false.
  - Owner-plane discovery is positive only ("who serves capability X"). A provider whose set is half arrived is a provider with fewer known private services (rule 8), so a record is published as soon as one entry lands.
  - Membership is proven per envelope by the inline certificate, as today. The public `node` entry and its ownership projection play no part.
- **Revocation and membership change:**
  - **A provider floored below its certificate:**
    - Its new envelopes fail ingest (`MembershipRevoked`).
    - Its record is hidden at once by the store's query-time currentness and invalidated by `note_floors_raised` (existing).
    - At the next housekeeping the org plane forgets its stream, entries and cached envelopes (counted `org_streams_retracted`), so nothing is republished.
  - **This node floored:** ingest refuses everything (`LocalMembershipRevoked`), servers refuse its sealed `Want`s, and it stops answering others'.
  - **An expired certificate:** every record already expires with it.
  - **A provider moving orgs:** its new envelopes name another org and are refused (`NotForThisOwner`). The old record expires, or goes at once if the org floors the provider.
  - **An owner-audience rotation** (a new authority): the origin starts a new org era, because the era fence is owner org ‖ audience handle ‖ certificate. Members without the new key cannot open it, and their entries expire.
  - **A provider that stops serving every owner-scoped service:** its org emitter withdraws and members' records expire, as with legacy today. (An empty era would have a part count of 0, which the codec allows but nothing has exercised.)

#### 6. Transition (decision 11)

- **Emission.**
  - Parts on (the default): an owner set goes out as org parts, AND as the legacy v1 envelope while that still seals within the 6,144-byte cap.
  - Parts go first, so an upgraded member ignores the legacy copy behind them.
  - Over the cap, no legacy envelope is sent and `org_legacy_suppressed` counts it. The set is carried by parts, so this is no longer a silent drop.
  - Parts off: legacy only, unchanged.
- **An upgraded member** does not apply a legacy envelope from a provider whose org parts it has verified, until the latest expiry those parts carried (counted `org_legacy_ignored`). It still forwards it. With the generation rule of §5, the two forms share one record slot and can never both count.
- **An old member** reads only the legacy envelope:
  - small sets are seen as today;
  - sets over the cap stay invisible, as today, so this is no regression;
  - sets of 65–150 services were already refused by gap 3b.

#### 7. Leaf, browser and ESP32

- Leaves hold no org credentials (no adoption, no owner audience key) and do not implement `0x0C04`; the leaf's dispatch lists it as known and unhandled. They skip org-scoped parts entirely.
- The one change: a bare scope ≠ 0 part on `0x0C05` is now refused before its signature is checked. Today it is verified, then ignored.

#### 8. SDK, bindings and diagnostics

- **No API change.** Owner-private discovery returns the same rows, now for sets past 64 services. That covers `MeshNode::owner_private_capability_providers`, the SDK and binding surfaces over it, and OLB routing.
- **`CapabilityPartStats` gains org counters.** No binding exposes the struct, so this is Rust only.
  - Emission and suppression: `org_parts_signed`, `org_eras_started`, `org_envelopes_sent`, `org_legacy_suppressed`.
  - Receive: `org_envelopes_received`, `org_parts_accepted`, `org_parts_refused`, `org_open_refused`, `org_over_verify_budget`, `org_legacy_ignored`.
  - Records and retraction: `org_records_published`, `org_streams_retracted`.
  - Repair: `org_wants_sent`, `org_wants_received`, `org_wants_refused`, `org_parts_served`, `org_not_held_sent`, `org_not_held_received`.
  - The cache gauge: `org_cache_bytes`.
- **`docs/SUBPROTOCOLS.md`** documents `0x0C04` (both envelope versions and both frame versions) and the sealed `0x0C06` message.

#### The steps

1. **Wire** (`net-mesh-wire`): `PartEmitter` takes a scope. The default stays 0, so the core's public emitter and the leaf are unchanged. Add `SCOPE_PUBLIC` and `SCOPE_ORG_OWNER`.
2. **Envelope and sealed repair** (`org_scoped_ann.rs`, new `org_scoped_parts.rs`): the version-2 parts envelope (fixed padding, domain-separated AAD), the repair-answer frame, and `SealedOrgRepair`.
3. **Store:** the owner-record declaration bound (decision S11-2), and a crate-only constructor for an owner record derived from parts.
4. **The org plane** (`capability_parts_org.rs`, a child of `capability_parts`):
   - the origin's org emitter: sealing at the send boundary under the authority the send seqlock validated, per-peer marks, dual emission and re-flood;
   - member ingest: the org view, record publication, legacy ignore and retraction;
   - the sealed repair client and server.
5. **Leaf:** the bare scope ≠ 0 refusal, before verification.
6. **Integration binary** `tests/capability_org_parts.rs`: real UDP, P — R — C with a shared owner audience. It is pinned in `ci.yml` with named witnesses and `retries = 0`. `SUBPROTOCOLS.md` is updated in the same step.

#### Witnesses

Named, each confirmed RED by mutation and recorded here when it lands:

- `a_non_member_relay_forwards_but_never_learns_entries`: R forwards every envelope but stores nothing. It holds no org stream, part or cache entry, and no service name appears anywhere in its state.
- `a_non_member_cannot_obtain_an_org_part_by_want`: a non-member session peer of a member asks twice, once with a cleartext `Want` and once with a sealed one under a foreign key and certificate. It receives nothing at all: no part, no envelope, no `NotHeld`.
- `a_spliced_or_replayed_org_part_is_refused`: each of these is refused, and nothing is stored:
  - a public part sealed into an envelope;
  - another provider's part re-wrapped;
  - a parts envelope relabelled as legacy, and a legacy one relabelled as parts;
  - an older era replayed.
- `an_org_set_over_one_envelope_lands_complete_at_a_member`: 300 owner-scoped services, about twice the legacy cap, reach a member two hops away, and every one is discoverable. The provider counts the legacy copy as suppressed.
- `a_lost_org_part_is_repaired_by_one_sealed_want`: one envelope is lost on the link. Exactly one sealed `Want` names it, one envelope is served, and the set completes.
- `legacy_and_parts_forms_of_one_set_do_not_double_count`: a small set is sent both ways. There is one record, the parts one, and the legacy copy is counted as ignored.
- `revocation_retracts_an_org_set`: a floor is raised for the provider. Discovery returns nothing for it at once, and its org stream is forgotten.
- **Units:**
  - the scoped emitter;
  - the envelope versions and the fixed size;
  - sealed repair: a non-member, a foreign org, a floored certificate, a relayed request, a stale `issued_at`, tampering;
  - the declaration bounds;
  - the public serve path staying silent on scope ≠ 0;
  - the leaf's refusal.

#### Decisions taken (S11)

The owner took each decision as recommended on 2026-12-16. The implementation on `announce-parts-org` follows them.

- **S11-1. Parts per envelope, and envelope size.**
  - *Chosen:* one part per envelope. Every envelope of a stream is padded to one size: 1,687 bytes for format-`0x01` parts, IP-fragmented like every `0x0C04` envelope today. The size is the origin's policy within the envelope cap, not a wire rule (see S11-6).
  - *Not chosen:* four parts per envelope: fewer signatures, but coarser loss and repair.
  - *Not chosen:* MTU-sized envelopes with inner parts of about 735 bytes. This needs an emitter part-size parameter, and is worth doing if org sets grow large.
- **S11-2. The owner record's declaration bound.** Today it is 64 for every record (gap 3b).
  - *Chosen:* 1,024 for owner records, keeping 64 for granted ones (whose descriptor is one tag).
  - The owner partition holds at most 1,024 rows. The node-wide worst case therefore rises from 524,288 index associations (8,192 rows × 64) to about 1.5 million (1,024 × 1,024 + 7,168 × 64). Only an org insider minting a thousand providers can reach it.
  - Members refuse a provider with more than 1,024 owner-scoped services whole, as they refuse one with more than 64 today. The provider logs it and counts `org_set_over_record_cap`.
  - *Not chosen:* a node-wide association budget instead of a per-record bound.
- **S11-3. Anti-entropy for members behind non-member relays.**
  - *Chosen:* the origin re-floods its org era every fourth keep-alive (about 10 minutes).
  - *Not chosen:* nothing. Such a member then stays incomplete until the origin's next era (a compaction or a restart).
  - *Not chosen:* non-member relays serve envelopes by a deterministic `(era, revision, part)` identity. That exposes the numbering in clear, and puts an org-envelope cache on every relay.
- **S11-4. Granted audiences stay on legacy envelopes.**
  - *Chosen:* yes. A granted descriptor is one tag by rule, and scopes `2..` stay reserved.
  - Revisit only if granted descriptors grow.
- **S11-5. The metadata relays keep seeing.** Parts envelopes keep the legacy cleartext framing (provider, owner org, certificate, handle, the zero grant sentinel) and add an envelope count per change.
  - *Chosen:* accept it, as already documented for legacy envelopes (`org_scoped_relay.rs:13-38`).
  - Hiding the count would need constant-rate cover traffic.
  - **Also accepted (2026-12-16, open item 3 of the review of PR #1619): a sealed repair shows that its sender is a member.** Only members send `0x0C06` type `0x03`, so a session peer that cannot open one still learns from its type and size that the sender holds the owner audience key. That is metadata of the same class as the framing above: it reveals standing, never content (the certificate, the `Want` and the stream it names stay sealed). It reaches only a direct session peer, because a sealed repair is never relayed. Hiding it would need cover traffic of the same type and size.
  - *Not chosen:* cover traffic for the sealed repair.
- **S11-6. Scoped part size under a post-quantum part format** (this is CA-D9 of `CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`, PR #1613).
  - Slice 11 bounds a scoped part by the envelope: at most 5,630 bytes, padded inside the AEAD to a size the origin chooses per stream.
  - If CA-D1 (a) is chosen in the post-quantum plans, composite scoped parts are capped at 5,630 bytes rather than the 8,104 bytes public composite parts get, leaving about 2,200 bytes of payload each.
  - *Chosen:* accept that bound for scoped streams, which are small by nature (gap 3 was about 150 services).
  - *Not chosen:* shrink `SCOPED_ANN_TRANSPORT_RESERVE` (2,048 bytes today, against about 90 bytes of real header, tag and framing) to admit parts of about 7,400 bytes. That changes the cap old nodes enforce, so it is a coordinated wire change.
  - Either way, a composite signature on the envelope itself is a new envelope version, outside both plans.
  - Slice 11 allocates no new subprotocol id. It reuses `0x0C04` and `0x0C06`, and leaves `0x0C07` and `0x0A04` to the plans that propose them.

#### Reconciling the earlier notes with the code

- **Bare scope ≠ 0 parts.** Slice 4 says they are "received and forwarded but are slice 11's". The review of #1615 changed that, and the code agrees with the review:
  - `CapabilityParts::in_bounds` refuses a part of any scope but 0 before verification and does not forward it (`parts_out_of_bounds`);
  - so `apply_events`'s scope-0 filter can never see another scope.

  Slice 11 keeps that rule: org parts never travel bare.
- **The leaf** ignores a scope ≠ 0 part after verifying it (`cap_parts.rs:814`, `scopes_ignored`). Slice 11 moves the check before verification.

#### Done 2026-12-16 (as landed)

Commits on `announce-parts-org`, after the design (`3ae0386dd`, amended for the post-quantum interaction in `07e131f73`):

- `dedb818f8` `feat(discovery): capability parts slice 11 — a part emitter for any scope`
- `e4ff4f8e0` `feat(discovery): capability parts slice 11 — the parts envelope and sealed org repair`
- `0bb879970` `feat(discovery): capability parts slice 11 — an owner record may declare up to 1,024 capabilities`
- `234a5f371` `feat(discovery): capability parts slice 11 — the org plane: owner sets on sealed parts`
- `fb40354f1` `test(discovery): capability parts slice 11 — org-scoped parts over real UDP, pinned in CI`
- `1bea1f971` `feat(leaf): capability parts slice 11 — a bare org-scope part is ignored before verification`
- `7e8fc48c5` `docs(plans): capability parts slice 11 — as landed, with the witnesses' mutations` (this record)
- `e943632fe` `fix(discovery): capability parts slice 11 — pre-push: a Sealer alias and a resolvable doc link`

As landed, with decisions S11-1 to S11-6 as the owner took them (as recommended, 2026-12-16) and the deviations:

- **Wire.** `PartEmitter::for_scope` signs its scope into every header and derives entry keys under it. `PartEmitter::new` is still the public emitter, so the core's public stream and the leaf are unchanged. `net_wire::cap_part` gains `SCOPE_PUBLIC` and `SCOPE_ORG_OWNER`.
- **Envelope** (`org_scoped_ann.rs`).
  - Version 2, `build_owner_part`, `is_parts()`, and `scoped_ann_associated_data_for(version, …)`.
  - The fixed size is the origin's policy (`ORG_PART_PADDED_BYTES` = 1,280). A receiver accepts any whole-bucket size up to `MAX_ORG_PART_BYTES` (5,630). The bucket-count check of `unpad` is waived for version 2 only; the all-zero tail check stays.
  - Version-1 encoding and both golden vectors are unchanged.
  - The one pre-existing witness that used version 2 as its "unknown version" now uses 3.
- **`behavior::org_scoped_parts`** holds `check_org_part`, the repair-answer frame and `SealedOrgRepair` (parse → `check_binding` → `open`). It is pure, and is unit-witnessed on its own.
- **Store.** `MAX_OWNER_DECLARATIONS_PER_RECORD` = 1,024 for owner records; grant records keep 64. `VerifiedScopedCapability::owner_record_from_parts` is crate-only.
- **The org plane** (`src/adapter/net/capability_parts_org.rs`, `mesh::capability_parts::org`).
  - **Separate state.** `OrgParts` holds its own `CapPartReceiver` (native profile, interest `service` only), `RepairClient`, views, org part cache (16 MiB), verify and serve buckets, `speaks` map and known members. It also holds the origin's `OrgEmitter`, which keeps one sealed envelope per part of the current era, keyed `(era, revision, part, refresh expiry)`, and one mark per peer.
  - **Repair client reuse.** The public repair client was extracted into `RepairClient` (`note_taken`, `note_not_held`, `prune`, `plan(receiver, now, has_session, extra_sources, forget)`) and is reused unchanged in timing. The public plane passes no extra sources and its dedup's `forget`. The org plane passes the session peers known to be members, and no `forget`: its part numbers are sealed, so there is no pre-open dedup to forget.
  - **Sealing at the send boundary.** `sync_org_parts` runs beside `sync_own_parts` in `announcement_bytes_for_send_probed`'s validated branch. It seals under `cached.scoped_authority` and `cached.public.owner_cert`, which that seqlock just validated. It withdraws the org era when the emission has no owner-scoped service, authority or certificate; a certificate-invalidating rebuild clears `owner_scoped`.
  - **What the emission records.** `LocalCapabilityEmission` gains `owner_scoped`, and `scoped_authority` is now set whenever an owner-scoped service is registered under an authority, not only when the legacy envelope sealed. The send-time authority check therefore also covers parts.
  - **Relay identity:** `max(previous + 1, unix_ms × 1,024)` per sealed envelope.
- **Send order.** `send_emission_to` sends public parts, then org envelopes, then the whole-set copy, then legacy scoped envelopes.
  - Broadcast and the session push compute each peer's org envelopes with `OrgParts::own_for` (per-peer marks).
  - The re-flood (S11-3) drops the seals and the marks every fourth refresh, so the next broadcast re-seals and resends the whole era. (Superseded by the review of PR #1619: the re-flood starts a new era.)
- **Receive** (`0x0C04` arm).
  - A repair-answer frame goes to `handle_org_part_answer`: open budget, then `from_bytes`, then ingest, never forwarded.
  - A relay frame goes through `decide_scoped_relay` as before, then:
    - a parts envelope goes to `ingest_org_part_envelope`: the owner ingest authority, `check_org_part`, then the org receiver;
    - a legacy owner envelope from a provider whose org parts verified is counted `org_legacy_ignored` and not applied;
    - anything else is legacy ingest.
  - `ingest_scoped_announcement` itself refuses a parts envelope (defence in depth for its test seams; no witness drives it).
- **Records.** Records are built in the org housekeeping pass (run at the start of every capability-parts tick) from the receiver's held entries: `service` kind, body exactly `{}`. A record with no such entry is published empty, expiring a second later, which retracts its declarations. Each record goes through `publication.commit` after rechecking the authority's org and handle, the provider's floor and this node's own standing.
- **Repair** (`0x0C06` type `0x03`, `handle_org_repair`). Binding, freshness, then the serve budget, then authority and own standing, then `open`, then serve. Answers are repair-answer frames, or a sealed `NotHeld`. Every refusal is silent.
- **Deviation: known members come from parts envelopes only.** The design (§4) also named legacy envelopes as a source. The legacy ingest path is a static function shared with its test seams, and adding a side effect there was left out; a member that publishes only legacy envelopes is still reached as a deliverer or as the origin.
- **Leaf.** A bare scope ≠ 0 part is ignored before the dedup, the budget and the signature (`PartsStore::note_scope_ignored`).
- **Diagnostics.** `CapabilityPartStats` gains:
  - emission: `org_parts_signed`, `org_eras_started`, `org_envelopes_sent`, `org_legacy_suppressed`, `org_set_over_record_cap`, `org_refloods`;
  - receive: `org_envelopes_received`, `org_parts_accepted`, `org_parts_refused`, `org_open_refused`, `org_over_verify_budget`, `org_legacy_ignored`;
  - records: `org_records_published`, `org_streams_retracted`;
  - repair: `org_wants_sent`, `org_wants_received`, `org_wants_refused`, `org_parts_served`, `org_not_held_sent`, `org_not_held_received`, `org_repair_answers_received`;
  - the cache gauge: `org_cache_bytes`.

  `MeshNode` gains `org_capability_entry_count(origin)` and the fixtures seams `holds_org_capability_stream_for_test`, `org_capability_stream_era_for_test`, `drop_org_part_send_for_test(index)` and `ignore_org_capability_parts_for_test`.
- **Docs.** `SUBPROTOCOLS.md` gains a `0x0C04` row and note: both envelope versions, both frame versions, and the sealed `0x0C06` message.
- **CI.**
  - A new step, `Org-scoped capability parts`, on the `cortex tool fixtures` graph: `--retries 0`, `--min 7`, four witnesses pinned by name.
  - `.config/nextest.toml` gives `retries = 0` to the binary, `behavior::org_scoped_parts::` and `behavior::org_scoped_ann::`.
  - The leaf native floor rises 531 → 532.
  - The org plane's units live under `mesh::capability_parts::`, which already has its `retries = 0` override.
  - No `ci.yml` minimum-count floor covers the modules that gained witnesses here (`capability_entry::` is untouched).
- **Witnesses, and the mutations that turn them RED.** Each mutation was applied, the named witness failed, and the change was reverted.
  - **Wire:** `mesh::capability_parts::emit::tests::an_org_scoped_emitter_signs_its_scope_into_every_part` — the signed header's scope back to 0.
  - **Envelope:** `org_scoped_ann::tests::a_parts_envelope_and_a_descriptor_envelope_cannot_be_confused` — the AAD domain removed; the strict bucket-count unpad applied to parts. `…::every_parts_envelope_of_a_stream_is_the_same_size` — the fixed padding ignored.
  - **Binding and sealed repair:**
    - `org_scoped_parts::tests::a_decrypted_part_must_be_its_providers_owner_stream_part` — the scope check removed; the provider check removed.
    - `…::a_sealed_repair_opens_only_for_a_current_member_asking_directly` — the session binding removed; the floor check removed; the certificate-member check removed.
  - **Store:** `org_scoped_store::tests::an_owner_record_may_declare_up_to_the_owner_bound_and_a_grant_record_stays_at_64` — the owner bound back to 64.
  - **Org plane:**
    - `mesh::capability_parts::tests::a_cleartext_want_for_an_org_scope_is_never_answered` — the public serve path's scope check removed.
    - `mesh::capability_parts::org::tests::the_org_emitter_seals_each_part_once_and_refloods_every_fourth_keep_alive` — the re-flood off.
    - `…::a_floored_provider_is_forgotten_at_the_next_housekeeping` — retraction off.
    - `…::a_member_serves_the_envelopes_it_opened_and_nothing_for_another_scope` — the org serve path's scope check removed.
  - **Leaf:** `node::parts_tests::a_bare_org_scope_part_is_ignored_before_verifying` — the early refusal removed (the part is then verified and refused instead).
  - **Integration** (`tests/capability_org_parts.rs`, real UDP):
    - `legacy_and_parts_forms_of_one_set_do_not_double_count` — legacy-ignore off.
    - `a_spliced_or_replayed_org_part_is_refused` — the part-to-envelope binding bypassed (the decrypted bytes taken as a part unchecked).
    - `a_lost_org_part_is_repaired_by_one_sealed_want` — the org repair client off.
    - `a_non_member_cannot_obtain_an_org_part_by_want` — the public serve path's scope check removed (C then answers the cleartext org `Want` with `NotHeld`).
    - `revocation_retracts_an_org_set` — retraction off (the record is still hidden by query-time currentness, but the stream is kept).
    - `an_org_set_over_one_envelope_lands_complete_at_a_member` and `a_non_member_relay_forwards_but_never_learns_entries` — org emission off (with the legacy envelope over its cap, nothing reaches C).
  - **Not mutated separately:** the relay witness's absence assertions (no entry, view, cached envelope or record at R). No code path writes org state before the owner ingest authority opens an envelope, so no single-line mutation produces such state; the witness guards against one being added. The review of PR #1619 re-checked every writer and found none either (the verify and serve buckets written before an open are keyed by session peer, not origin); the seam now also covers the legacy-ignore mark and the known members.
- **Not run on this host:** `#[cfg(unix)]` code, the leaf's headless-Chromium wasm runner (the wasm target was clippy-checked), the binding jobs (no binding surface changed), and the full workspace test suite. Run instead: the affected unit families on CI's unit feature set, the integration binary on CI's `cortex tool fixtures` graph, the leaf native suite (532), and the AGENTS.md pre-push checklist.

#### Review of PR #1619 (2026-12-16)

An independent review of the branch at `05c5a37be`. Fixes, one commit each (`fix(discovery): capability parts slice 11 review — …`), each with a witness confirmed RED before the fix:

- **The re-flood carried expired parts** (`803c96304`). S11-3's re-flood re-sealed the current era's parts. A part carries the expiry it was signed with, one TTL (300 s) after the era started, and the fourth keep-alive comes about 600 s in. So every re-flooded data part was already expired: relays dropped the envelopes at their coarse expiry check (`decide_scoped_relay`), and members refused the parts (`CapPartReceiver`'s expiry check, before anything else). A member that missed parts and had no one to repair from, the case S11-3 exists for, never completed. **Deviation:** the fourth keep-alive now starts a new era of the same set, signed and sealed afresh (`OrgParts::sync_own`). A member holding the era keeps its entries in place as the new era's parts land (decision 3); one that missed parts takes them. The cadence and the bytes on the links are unchanged; the origin signs the era's parts again, and `org_eras_started` counts each re-flood. Witness: `mesh::capability_parts::org::tests::a_reflood_carries_parts_a_member_that_missed_the_era_can_still_take`. Mutation: the re-flood re-seals the current era (the code as reviewed); the member then takes 0 of 200 services. The existing re-flood witness now expects an era.
- **A retracted provider stayed a repair source** (`d13b0ec3b`). Retraction forgot a floored or lapsed provider's stream, view, cache and legacy-ignore mark, but kept it in `known_members`. For up to ten minutes it was still asked sealed `Want`s for other origins whenever it was a session peer. It still holds the audience key until it rotates, so it learned what this member lacked, and it answers nothing (its own standing check), so each round stalled on it until the timeout. Retraction now removes it from the known members. The `holds_origin` seam also covers the legacy-ignore mark and the known members. Witness: `mesh::capability_parts::org::tests::a_floored_provider_is_forgotten_at_the_next_housekeeping`. Mutation: the `known_members` removal dropped.
- **Docs.** The line references in this section moved to `d13b0ec3b`. `SUBPROTOCOLS.md` says "at or above its floor", as the code checks. §4 no longer claims that a non-member does not learn the asker is a member (open item 3).

Checked and found sound:
- **No org state before an open.** Every writer runs after `verify_scoped_ingest` and `check_org_part`.
- **Binding and domains.** The part-to-envelope binding covers scope, provider and origin. The two envelope AAD forms and the repair AAD cannot collide: the v1 and v2 forms differ in length, and the two domain strings are prefix-free.
- **Sealed repair.** The repair checks match §4.
- **Public repair client.** It is unchanged. The diff only extracts it; the public plane passes no extra sources and its own `dedup.forget`.
- **Leaf.** The only change is the check's order and its counter. A bare org part at hop 0 from a peer that is not its origin now counts `scopes_ignored`, not `CapabilityPartRefused`.

Mutations run by the review, each turning its witness RED and then reverted:
- the sealed repair's `issued_at` window off fails `org_scoped_parts::tests::a_sealed_repair_opens_only_for_a_current_member_asking_directly`;
- the public serve path's scope check off fails `mesh::capability_parts::tests::a_cleartext_want_for_an_org_scope_is_never_answered`.

**Open items, decided by the owner on 2026-12-16:**

1. **Late attachers and repair between one TTL and the next new era** (Medium; shared with the public plane). **Decided A: re-sign the era's parts with a fresh expiry at each keep-alive.** Public plane: #1622. Org plane: `parts-org-renewal`, 2026-12-17 ("Decision 1A on the org plane, and eviction inside a full share"). The rejected alternative was a re-flood once per TTL. The same expiry applies outside the re-flood. From 300 s after an era starts, nothing sent from that era can be used:
   - the origin's session push to a new peer (`own_for`);
   - a sealed `Want` answered by the origin or from a member's cache;
   - in the public plane (slice 5), a late attacher's catch-up and relay-cache replay.

   Every receiver refuses those parts as expired. This lasts until a new era: in the org plane the next re-flood, at most about 5 minutes later with the fix above; in the public plane the next compaction or restart. Public sets that fit one packet are covered by the whole-set copy. The options both change a decided design:
   - re-sign the era's parts at each refresh (a wire emitter change, plus re-sealing at the origin);
   - a re-flood cadence no longer than the TTL (twice S11-3's cost).

   Not fixed: it is pre-existing in the public plane, and each fix changes S11-3 or the wire emitter.

   **Status.** The same expiry bug is being fixed in the public plane on master (branch `parts-expiry-catchup`), which builds the re-sign mechanism in the shared emitter and serve code so that the org plane can adopt it. PR #1619 adopts that mechanism in a later round, after it lands; until then the org plane keeps the behaviour above (the re-flood at most about 5 minutes later is the bound).
2. **Relay-gate capacity** (Medium). **Decided B: a per-provider share for parts envelopes, implemented in `e9b667928`** (witnesses `f5e1051a2`; see "Parts envelopes in the relay gate: a share per provider" below). The rejected alternative was raising the gate's caps. Every parts envelope is its own identity in `ScopedAnnRelayGate`. The gate holds 8,192 identities, 1,024 per ingress peer, for 600 s, and it is fail-closed: a refused identity is neither forwarded nor ingested locally. A provider costs about N + 4 identities per 600 s, where N is its parts per era (re-flooded every ~600 s) and 4 is its refreshes. Before slice 11 it cost about 4 legacy envelopes.
   - With 300 services (11 parts) that is about 15 identities; with 1,024 services (about 41 parts), about 45.
   - So about 68 providers of 300 services, or about 22 of 1,024, behind one ingress link fill that link's share. The same share held about 250 providers before.
   - Past that, every scoped envelope from that peer is dropped until the horizon: parts, legacy and granted, of any provider.

   Options: raise the gate's caps (about 100 bytes per identity), or give parts envelopes a per-provider share. This is outside S11-1 to S11-6, so it is the owner's call.
3. **The sealed repair shows that its sender is a member** (Low). **Decided A: accept it**, documented beside S11-5 in "Decisions taken (S11)". Documentation only; no code change. Only members send `0x0C06` type `0x03`. A session peer that cannot open the message still learns from its type and size that the sender holds the owner audience key. Whether to accept this as S11-5-class metadata, or to add cover traffic, was the owner's call.

**Low, noted, not fixed:**
- `views` is never pruned. It is bounded by the org's membership.
- A dirty origin is consumed even when `publish_org_record` returns early (a poisoned revocation store). Its record is republished at the next refresh, within one keep-alive.
- The org server charges one serve token per request plus one per envelope; the client's mirror charges one per part. A round asking for 256 parts therefore gets 255. An owner set never reaches that: it is at most about 41 parts.
- `org_set_over_record_cap` counts every sync, not every set.
- Two checks have no witness that fails when they are removed: the server's own-standing check in `handle_org_repair`, and the open budget charged before the outer signature in `handle_org_part_answer`.

#### Parts envelopes in the relay gate: a share per provider (decision 2B, as landed)

The owner's decision on open item 2 of the review of PR #1619 (2026-12-16): give parts envelopes a per-provider share, not larger gate caps. Implemented in `e9b667928` (`behavior::org_scoped_relay`, and the mesh's release dispatch), with a rustdoc fix in `2e35e3981`; witnesses in `f5e1051a2`. No wire change.

- **What stays.** Every parts envelope is still its own relay identity, `(provider, grant_id, handle, generation)`, deduplicated globally across ingress peers, with the §8 shorter-path rule, the local 600 s horizon and the §24 release. Old relays charge it as before.
- **What changes is the cost.** `decide_scoped_relay` reads the envelope version from the cleartext framing. A version-2 envelope goes to `ScopedAnnRelayGate::admit_part`:
  - **One gate slot per provider.** A provider's parts identities share one slot of the gate, keyed by `(provider, grant_id, audience_handle)`. The slot is charged like a legacy identity: to the ingress peer that delivered the share's first identity (1,024 per peer) and to the global cap (8,192). It returns when the share's last identity passes its horizon or is released.
  - **A per-provider bound.** A share holds at most `MAX_PART_IDENTITIES_PER_PROVIDER` = 256 identities. Sizing (S11-2 and S11-1): the largest owner set a record may declare, 1,024 services, is 52 parts at one part per envelope (with the 43-byte names the witnesses use). Within one horizon a provider sends at most about two eras of it (the re-flood comes every ~600 s) and a keep-alive refresh per 150 s: 107 identities, measured from the real emitter by the first witness below. 256 leaves room for revisions. A provider past its bound is refused alone; its members repair by sealed `Want`, or take the next re-flood.
  - **A memory bound for the parts side.** At most `MAX_PART_IDENTITIES` = 131,072 parts identities in all and `MAX_PART_IDENTITIES_PER_PEER` = 16,384 per delivering peer (an eighth, as for slots). About 8 MiB at the cap by generous per-entry accounting, against about 1 MiB for the slot side.
- **Only cleartext S11-5 already exposes.** The share key is three fields of the relay identity, and "is parts" is the version byte. A non-member relay needs nothing it could not read before, and nothing new goes on the wire.
- **Capacity.** One ingress link now carries about 150 providers of 1,024 services (16,384 / 107, the parts budget binding), or up to its 1,024 slots of providers with smaller sets. Before: about 22 and 68. Heavy parts traffic takes one slot per provider, so legacy and granted envelopes keep the rest of the link's share.
- **What an attacker gets.** The outer signature binds each envelope to its provider, so no one can spend another provider's share. Minting providers, as an outsider or an org insider, costs one slot per provider, so it hits the same per-peer and global caps as minting legacy identities, fail-closed as before. Flooding parts through minted providers fills that peer's parts budget (64 providers of 256) and leaves its legacy slots and every other peer alone. At most 131,072 parts identities are held in all.
- **The sweep** now runs at most once per second. Deadlines are whole seconds, so a second sweep in the same second removes nothing; this keeps the per-admission cost flat with the larger parts side.
- **Release.** A retryable refusal of a parts envelope (a poisoned revocation store) releases it from its share (`release_part`); the mesh dispatches on the envelope version.

Witnesses. Each was run against each mutation below, and the named witness failed; each mutation was then reverted.

- `mesh::capability_parts::org::tests::a_link_carrying_a_hundred_full_owner_sets_forwards_every_parts_envelope` — the real emitter's identities for 1,024 services across one horizon (an era, three keep-alives, the re-flood's era: 107), for 100 providers on one link: all 10,700 forwarded. Its control runs the same traffic through `admit` (a slot per identity) and forwards fewer. Mutations: `admit_part` delegating to `admit` (the gate before 2B); every parts identity also charged to `per_peer`.
- `behavior::org_scoped_relay::tests::legacy_and_granted_envelopes_pass_while_parts_traffic_is_heavy` — 153 full sets fill one link's parts budget; the link's other 871 slots still take legacy and granted envelopes. Mutations: the same two.
- `…::one_provider_over_its_share_is_bounded_without_affecting_others` — a provider offering 32,768 identities holds 256; 100 full sets on the same link pass whole. Mutation: the per-provider bound removed.
- `…::an_insider_minting_providers_still_hits_the_gates_overall_caps` — one peer minting 2,048 providers holds 1,024 and its legacy envelopes are then refused, as before; eight such peers fill the global 8,192 and a ninth's new provider and legacy envelope are refused, with nothing evicted. Mutation: a new share opened without charging a slot.
- `…::parts_identities_are_bounded_per_peer_and_in_total` — 64 providers × 256 fill a peer's parts budget (its legacy slots untouched); eight peers fill the total, after which a fresh peer's part is refused and its legacy envelope passes. Mutations: the per-peer parts bound removed; the total parts bound removed.
- `…::a_shares_slot_and_identities_return_at_the_horizon_and_on_release` — release returns a share's slot with its last identity; at the horizon the link gets its whole slot share back. Mutations: the sweep keeping an emptied share's slot; `release_part` keeping it.
- `…::decide_relay_charges_a_parts_envelope_to_its_providers_share` — three real version-2 envelopes of one provider take one share; a descriptor envelope takes a slot. Mutation: `decide_scoped_relay` sending every envelope to `admit`.
- `…::a_parts_identity_dedups_globally_and_keeps_the_shorter_path_rule` — §8 and global dedup for parts identities (not mutated separately: the code path is `SeenEntry::redelivered`, shared with `admit` and covered by the existing §8 witnesses).

The mutations also turned other witnesses RED (for example the gate-before-2B mutation failed six of them); the list names the witness each one was aimed at.

CI: `.config/nextest.toml` adds `behavior::org_scoped_relay::` to the slice-11 `retries = 0` override. No `ci.yml` floor or named pin covers that module or `mesh::capability_parts::org::`, so `ci.yml` is unchanged.

Run on this host: the `behavior::org_scoped*`, `mesh::capability_parts::` and `mesh::scoped*` unit families (179) on CI's unit feature set, `tests/capability_org_parts.rs` (7) on `cortex tool fixtures`, and the AGENTS.md pre-push checklist.

Limits:
- A provider whose set churns fast can exceed 256 identities in a horizon; relays then drop its excess and members repair (sealed `Want`) or wait for the re-flood. The bound is per relay, local, and can be raised without a wire change.
- A session peer can still fill its own link's parts budget with minted providers (64 × 256). That stops parts from other providers arriving over that link only; legacy and granted envelopes on it, and every other link, are unaffected. This is the per-link fail-closed property the gate already had, now confined to the parts side.
- Relays that predate 2B still charge one slot per parts envelope, so the capacity gain needs upgraded relays on the path, like slice 11 itself.
- The parts side's worst-case memory is about 8 MiB per relay (from about 1 MiB), and reaching it needs eight session peers each flooding their full budget.

#### Decision 1A on the org plane, and eviction inside a full share (2026-12-17)

**Status: implemented on `parts-org-renewal` against `a49b58e3a` (master, after #1622 and #1619).** The owner's decision 1A (2026-12-16) — parts are re-signed with a fresh expiry at each keep-alive, so they stay obtainable past their 300 s TTL — landed for the public plane in #1622 ("Review after v0.48" above). This round adopts it on the org plane, as that review's "How slice 11 adopts it" asked, and fixes the relay gate's refusal of a full share's newest identities, which the owner approved fixing.

**What the org plane lacked.** The shared emitter already renewed an org era's parts at each keep-alive (`renew_part` keeps `scope`). But:

- **The origin never re-sealed.** `OrgEmitter::sealed` was keyed `(era, revision, part, refresh expiry)`, without a data part's expiry, and a part was sealed once. A renewed part found its old seal and kept it, so `own_for` (a new session's catch-up) and the origin's sealed `Want` answers handed out envelopes whose parts expired one TTL into the era. Every member refuses such a part before anything else.
- **The org part cache served whatever it held.** `OrgCache` kept the first copy of each envelope and answered sealed `Want`s with it, expired or not, and never fetched a renewed copy.

So from one TTL into an era until the re-flood (about 10 minutes later), a member attaching to the origin, a member asking a member relay, and every org repair, got nothing usable.

**The fix, origin side.**

1. **Re-seal what a keep-alive renews.** The seals are keyed by part, and each records the signed expiry of the part it seals (`Sealed { expiry, envelope, flood }`). `sync_own` re-seals a part whose held expiry moved; an envelope whose part expiry is not the held part's is never handed out. Counters: `org_parts_renewed` (the emitter's), `org_envelopes_resealed`.
2. **A re-seal is unicast, not a new flooded identity.** Each seal is a new envelope with a new relay identity. A re-seal exists to give a peer that lacks the era an unexpired copy; every other node already holds the part. So `own_for` returns `OrgSend::Flood` for a copy sealed when its part was signed (an era, a revision, a keep-alive's refresh) or re-flooded, sent in a hop-0 relay frame as before, and `OrgSend::Unicast` for a renewed re-seal, sent in a repair-answer frame (`0x0C04` frame version 2): taken by the peer it is sent to, never forwarded, never charged to a relay gate. `org_envelopes_unicast` counts them. A sealed `Want` is answered from the current seals, in repair-answer frames, as before.

**The fix, member side** (the public relay cache's rule, review after v0.48, on the org plane).

1. **The cache keeps each part's signed expiry** (`CachedOrgStream::parts` holds `(expiry, envelope)`). `OrgCache::insert` replaces a held copy with one whose part expires later and says whether it took the part.
2. **Never serve an expired copy.** `OrgCache::lookup` returns the unexpired envelopes and the numbers of the expired ones. A sealed `Want` that finds none unexpired is answered `NotHeld`, so the asker moves to its next source. `org_cache_parts_expired` counts what was withheld.
3. **Fetch an unexpired copy over the sealed repair** (`OrgInner::pull`). The cache asks its own source for every expired part of the revision with a sealed `Want` (`0x0C06` type `0x03`), sealed under its own certificate, at most once per second per revision, under the per-source ask budget (`org_cache_pulls_sent`). Sources are the repair client's: the revision's deliverers, then the era's, then session peers known to be members, then the origin if it is a session peer, never the asker. Unlike the public plane, a deliverer may be a non-member relay, which can never answer a sealed `Want`, so each fetch of a revision asks the next source in turn (`RepairClient::pull_sources` and `take_ask_room`, split out of `pull_source`; the public plane's choice is unchanged).
4. **Pass it on.** The renewed copy arrives as a repair answer; the org receiver calls it a duplicate, the cache takes it (`org_cache_parts_renewed`), and it is passed on to each member that wanted the revision in the last 5 s (at most 16), in a repair-answer frame, under that member's serve budget (`org_renewed_parts_passed_on`). The waiters are members whose sealed `Want` this node opened and checked; nothing goes to anyone else.
5. **No replay.** S11 §3 has no org replay ("nodes do not replay other origins' org envelopes"), and this round adds none: a member attaching to a member relay hears the provider's next keep-alive through it and asks it, as before.

**The re-flood (S11-3): the current, renewed era.** Decision taken (the owner left the choice open): the fourth keep-alive re-floods the current era as that keep-alive just renewed it, re-sealed as flooding copies under fresh relay identities, and drops the peer marks so the next broadcast sends it whole. It no longer starts a new era (the deviation of `803c96304`). Reasons:

- **It is correct now.** `803c96304` had to start a new era because the era's parts carried the expiry they were first signed with, long past by the fourth keep-alive. A renewed era carries the keep-alive's own expiry, so a member that missed parts can take them (the existing witness `a_reflood_carries_parts_a_member_that_missed_the_era_can_still_take` still checks exactly that).
- **It moves less.** On the links it is the same: one envelope per part, under fresh identities. At members it is not: a member holding the era sees duplicates, so there is no era change, no era sweep and no reset of its org cache or repair state; the new era instead fenced every member's partials, reset every member's cache to empty and re-signed every part once more at the origin.
- **It refreshes member caches.** Every member that opens a re-flooded envelope takes the renewed copy into its cache (a later expiry), so members fetch less afterwards.

**The relay gate: a full share evicts its own oldest identity.** `ScopedAnnRelayGate::admit_part` refused every new identity of a provider whose share held 256, so the newest envelopes (the latest revision, the keep-alive refreshes) were lost and superseded ones kept, and members behind that relay saw stale state for up to the 600 s horizon. Now:

- **A full share admits a newer identity by evicting its own oldest generation.** An identity no newer than everything the full share holds is refused.
- **Why eviction is safe inside one share,** when the gate's global rule forbids it ("an evicted key's duplicates would be re-admitted and re-flooded"). The argument is in the code comment on `admit_part`:
  1. *Only the provider can evict from its share.* The share key is the provider, grant and handle under its outer signature; minting providers opens new shares, each paying a gate slot, and never evicts another provider's identity.
  2. *An evicted identity is not re-admitted while the share is full.* It was the share's oldest, and while the share stays full each admission replaces the oldest with something newer, so the share's oldest only moves forward: a late duplicate is no newer than everything held and is refused, not re-forwarded. Once the share drains, re-admitting it is the same as re-admitting any identity past its horizon, which the gate always allowed.
  3. *The flood budget is unchanged.* An evicted identity stays charged to its deliverer's parts budget (16,384 per peer) and to the parts total (131,072) until its own horizon. Eviction frees room in the share, never admission budget, so a link still forwards at most its parts budget per horizon, fail-closed past it.
  4. *One provider cannot spend its link's budget alone.* A share admits at most `MAX_PART_ADMISSIONS_PER_PROVIDER` = 1,024 identities per horizon (held and evicted together), fail-closed past it. Without this, a provider evicting its own share could spend its ingress peer's whole parts budget and starve every other provider on that link, undoing the property decision 2B gave each share ("a provider past its bound is refused alone"). 1,024 is about nine times the busiest honest emitter measured below, so it binds only a provider flooding several times faster than any emitter does.
- **The global and per-peer caps stay fail-closed and never evict**, for slots and for parts identities alike.
- **Stats.** `ScopedAnnRelayGate::counters()` (`RelayGateCounters`: `parts_evicted`, `parts_refused`, `refused` for legacy slots), surfaced as `CapabilityPartStats::org_relay_parts_evicted` and `org_relay_parts_refused`, so a provider over its share is visible.

**Re-measured identities per provider per 600 s** (the real emitter, 1,024 services of 43-byte names, 52 parts):

| Scenario | Flooded identities | Source |
|---|---|---|
| Steady set: the era, four keep-alives 150 s apart, the fourth re-flooding the renewed era, a new peer attaching after every keep-alive | **108** (2 × 52 + 4) | `a_link_carrying_a_hundred_full_owner_sets_forwards_every_parts_envelope` |
| The same, had the renewed re-seals new peers get been flooded | 264 (108 + 3 × 52): over the 256 share | the same witness |
| The busiest honest set: changing at every announce of the default 10 s interval (60 one-part revisions, no pure keep-alive and so no re-flood) | **115** | `the_busiest_honest_owner_set_floods_well_inside_a_shares_admissions` |

The 107 of decision 2B was the fresh-era re-flood (two eras and three keep-alives; the fourth keep-alive's refresh was replaced by the new era). Renewal itself adds nothing to the gates, because re-seals are unicast; the cap stays 256 and is not re-sized.

**Against the design's rules.**

- **Wire.** No new format, frame, flag or message. Repair-answer frames already existed; the origin now also sends them unasked to a new session (a pre-change member takes them: `handle_org_part_answer` never required a request), and a member relay passes on fetched copies in them.
- **Signing and sealing (§3, S11 §1).** A re-sealed envelope is a fresh provider seal of a freshly signed part, under a random nonce; the part-to-envelope binding is unchanged. No member ever re-seals.
- **Generations (§4).** The re-flood keeps the era; diffs and tombstones keep their order.
- **Confidentiality (S11-5).** Non-members see no new traffic: re-seals and pass-ons are unicast between members and never relayed; a non-member that is a new session peer of the provider receives the re-seals and opens none (it counts them `org_open_refused`), as it received the era's flooding copies before.
- **Budgets.** A pass-on is charged to the waiter's serve budget; a fetch to the source's ask budget; the provider's re-seals cost N AEAD seals and outer signatures per keep-alive (52 for the largest set) on top of the N part signatures renewal already costs.

**Limits.**

- A member behind a non-member relay that attaches after the era's first renewal is not reached by the origin's catch-up (a re-seal is unicast to the session peer, which cannot forward it). It hears the next keep-alive and has no member to ask, so it waits for the re-flood, as before this round: past the TTL that path was dead anyway, and within the TTL the flooding copies still go out whole.
- A provider flooding more than 1,024 identities per horizon is refused its newest at each relay past that, as every provider past 256 was before. No emitter does.
- The pass-on window is 5 s, and a member floored within it can still be passed an envelope it asked for; it holds the audience key until the owner audience rotates anyway.

**Witnesses and mutations.** Each mutation was applied, the named witnesses failed, and it was reverted. All were run in this worktree's own target directory, unit witnesses on CI's unit feature set, integration witnesses on the `cargo t` graph.

| Mutation | Witnesses RED |
|---|---|
| **O1** The origin does not re-seal on renewal (a held seal is kept whatever its part's expiry; an envelope of a stale expiry may be handed out: the code before this round) | unit `mesh::capability_parts::org::tests::a_late_peer_gets_the_renewed_parts_unexpired` (then `a_keep_alive_reseals_the_renewed_parts_so_a_late_peer_gets_them_unexpired`), `…::the_org_emitter_seals_each_part_once_and_refloods_every_fourth_keep_alive`, `…::a_link_carrying_a_hundred_full_owner_sets_forwards_every_parts_envelope`; integration `capability_org_parts::a_member_attaching_to_the_provider_past_the_part_ttl_gets_the_org_set` (C holds 0 of 300: its ingest refused 84 expired envelopes) and `…::a_member_attaching_through_a_member_relay_past_the_part_ttl_gets_the_org_set` (R's fetch returns expired envelopes; C holds 0) |
| **O2** `OrgCache::lookup` serves an expired copy (every cached part treated as unexpired) | unit `…::the_org_cache_withholds_an_expired_part_fetches_an_unexpired_one_and_passes_it_on`, `…::an_org_fetch_moves_to_the_next_source_and_never_asks_the_waiter`; integration `…::a_member_attaching_through_a_member_relay_past_the_part_ttl_gets_the_org_set` (C holds 0 of 300) |
| **O3** "`OrgCache` replays an expired copy": the org cache has no replay path (S11 §3, kept), so the mutation was applied to its other resend path — the cache keeps its first copy instead of the later-expiring one, so it neither passes the renewal on nor serves it | unit `…::the_org_cache_withholds_an_expired_part_fetches_an_unexpired_one_and_passes_it_on` |
| **O4** No fetch (`serve` never calls `pull`) | unit `…::the_org_cache_withholds_…`, `…::an_org_fetch_moves_to_the_next_source_…`; integration `…::a_member_attaching_through_a_member_relay_…` (C holds 0 of 300) |
| **O5** No pass-on (`pass_on` hands nobody anything) | unit `…::the_org_cache_withholds_…`; integration `…::a_member_attaching_through_a_member_relay_…` (R passed nothing on; C completed only at its next round, 10.9 s in) |
| **G1** The gate refuses the newest identity of a full share (the gate before this round) | `behavior::org_scoped_relay::tests::a_full_share_evicts_its_oldest_identity_for_a_newer_one`, `…::an_eviction_stays_inside_the_full_share`, `…::one_provider_over_its_share_is_bounded_without_affecting_others`, `…::an_evicted_identity_stays_charged_to_its_deliverer_until_its_horizon` |
| **G2** Eviction across shares: a full share evicts the gate's oldest parts identity, whichever share holds it | `…::an_eviction_stays_inside_the_full_share` (B's generation 1 evicted, then re-admitted), `…::a_full_share_evicts_its_oldest_identity_for_a_newer_one` |
| **G2'** Eviction globally when the parts total is full | not applied separately: the total and per-peer checks run before any eviction, and `…::parts_identities_are_bounded_per_peer_and_in_total` (unchanged) fails if a fresh peer's part is admitted at the full total |
| **G3** An evicted identity's charge returned to its deliverer at eviction | `…::an_evicted_identity_stays_charged_to_its_deliverer_until_its_horizon`, `…::one_provider_over_its_share_is_bounded_without_affecting_others` |
| **G4** The per-provider admission bound removed | `…::one_provider_over_its_share_is_bounded_without_affecting_others` |

The new `the_busiest_honest_owner_set_floods_well_inside_a_shares_admissions` is a measurement, not a mutation witness.

**CI.** The `Org-scoped capability parts` step's `--min` rises 7 → 9, and the two new integration witnesses are pinned by name. The new unit witnesses live under `mesh::capability_parts::org::` and `behavior::org_scoped_relay::`, which already have `retries = 0` overrides in `.config/nextest.toml` (`mesh::capability_parts::` and the slice-11 override); no `ci.yml` floor covers those modules.

Run on this host, in this worktree's own target directory:

- unit families on CI's unit feature set (`cargo tl`): `mesh::capability_parts::` (including `org::`), `behavior::org_scoped*` and `mesh::scoped*` — 189 tests;
- integration on the `cargo t` graph: `tests/capability_org_parts.rs` (9), `tests/capability_entry_parts.rs` (23) and the soak smoke;
- the AGENTS.md pre-push checklist. The leaf and `net-mesh-wire` are untouched (no shared emitter code changed), so the leaf suite and leaf clippy were not needed.

## Decisions taken

The owner took every decision as recommended on 2026-12-14; slice 11's own decisions (S11-1 to S11-6) were likewise taken as recommended on 2026-12-16 and are recorded in that slice's section. Before that, on the same day, the owner chose C over B, with entry granularity, per-part signatures, no manifest or part 0, incremental materialization, atomic multi-part entries with timeouts, selective re-request and local leaf budgets (the ten rules).

1. **What "generation" means in rule 5.** **Chosen: the era, with diffs as revisions within it** (§4, §6). Rule 5 fences partials across eras, and a newer revision of an entry supersedes that entry's partial. *Not chosen:* every diff as a new generation. Any diff would then drop every in-flight partial, and a lost multi-part entry could be recovered only by a full emission.
2. **Negated predicates on partly known nodes.** **Chosen:**
   - Kleene (three-valued) evaluation;
   - completeness derived from part counts;
   - a `node`-entry eligibility floor.

   *Not chosen:* excluding incomplete origins from every query with `Not` (too strict), or accepting the false positives.
3. **Era g's entries when g+1 starts.** **Chosen: keep them until g+1 is complete** (then sweep the absent ones) **or until they expire.** *Not chosen:* dropping them at the fence, which makes the node flicker to empty on every new era.
4. **Keep-alive.** **Chosen: a signed refresh part**, with tombstones in diffs and a sweep when an era completes. That is about 18 KB mesh-wide per refresh in the example. *Not chosen:* full re-emission, about 27.6 MB.
5. **Announcement-level fields.** **Chosen: a `node` entry with the owner cert inside.** *Not chosen:* a separate `owner` entry, or repeating the fields in every header (300–2,000 bytes per part).
6. **Positional tool and model tags.** **Chosen: the receiver derives them, sorted by id**, so SDK readers are unchanged. *Not chosen for now:* id-keyed tags, which would break the SDKs. They can be reconsidered at the next breaking release.
7. **Fold integration.** **Chosen: a per-entry store plus a per-origin union view, rebuilt at most every 50 ms.** *Not chosen:* a node-level index refactor. It is the fallback if slice 8 measures the rebuild as a bottleneck.
8. **Part size.** **Chosen: datagrams of at most 1,232 bytes** (parts of at most 1,144): 10.6% overhead and no IP fragmentation. *Not chosen:* `MAX_EVENT_SIZE` parts.
9. **Local budgets** (rule 7). **Chosen:**

   | Profile | Partial entries per peer | Maximum buffered entry | Multi-part window |
   |---|---|---|---|
   | Native | 16 | 1 MiB | 5 s |
   | Browser | 8 | 256 KiB | 5 s |
   | ESP32 | 4 | 16 KiB | 3 s |

   Relay part cache: 64 MiB.
10. **Org-scoped announcements.** **Chosen: onto parts later** (slice 11), not in v1. Gap 3 stays a known gap until then.
11. **Compatibility.** **Chosen: one transition release.** It accepts both formats, still sends `0x0C00` for sets that fit one packet, and drops `0x0C00` in the next breaking release (slice 10). *Not chosen:* a hard break, which would also break TOFU pinning and channel auth between old and new nodes; or a permanent dual stack.
12. **Verification budget.** **Chosen: about 2,000 parts per second per session**, with the excess dropped before verification and counted.
13. **Era source.** **Chosen: wall-clock milliseconds, kept monotonic in memory**, with the future-skew and lower-era rules of §4. *Not chosen:* a persisted counter, because the core has no data directory.

## Open questions

- **Union rebuild cost at the extremes.** An origin with 8,192 single-tag entries rebuilds its union up to 20 times a second under coalescing. Slice 8 measures it. Decision 7(b) is the fallback. *Slice 8 measured:* 7–9 ms per rebuild, 3 rebuilds per receiver for that origin's whole era over the wire; 7(b) is not needed.
- **Signature throughput for a full era on constrained senders.** An ESP32 announces little, but a browser leader with many followers signs one part per follower entry batch.
- **How long `Want` should keep trying for a missing part** when every source answers `NotHeld`. The proposal is to stop at the next refresh and try again on the refresh after. *Slice 4 implemented:* rounds stop when every source has answered `NotHeld` or 5 s after the first round, and resume after the stream's next part or refresh. *Slice 8 changed it, with measurements:* they also resume by a slow retry, 5 s after giving up and doubling to 30 s while the stream stays quiet.
- **Whether `tags`/`user` should be split further** for nodes with thousands of free-form tags, so one change is not a large multi-part entry. The namespace rule handles the common case.
- **The incidental findings.** Gap 3 is handled by slice 11; gap 4 and the leaf's uncapped store, by slice 7 (done: the decoder is fixed, and the store has `MAX_ORIGINS` and per-origin entry and byte caps).

## Not in scope

- Raising `MAX_PACKET_SIZE`, `MAX_CAPABILITY_TAGS` or the per-tag length.
- A compact codec for entry bodies. They stay JSON, which keeps them self-contained and readable by every SDK.
- Moving the bindings onto `net_sdk::Mesh`. The new `complete` flag lands in `net-mesh-sdk` first and the bindings forward it, per the AGENTS.md rule.

## Appendix: the measurement scripts

Run with `node` 24 or later (`zlib.zstdCompressSync` is used where present). Signatures, entity ids and the high-entropy vocabulary are random, so those rows move by a few bytes between runs.

<details>
<summary><code>ann_size.mjs</code>: today's announcement sizes and compressibility</summary>

```js
// Synthetic capability-announcement size + compressibility measurement.
// Emulates CapabilityAnnouncement::to_bytes (serde_json, compact): sorted
// tag strings, BTreeMap metadata, hex entity_id + signature.
import zlib from 'node:zlib';
import crypto from 'node:crypto';
const LIMIT = 8088; // MAX_ANNOUNCEMENT_WIRE_BYTES = 8104 - 16
const rnd = (n) => crypto.randomBytes(n).toString('hex');
function base(tags, metadata) {
  const caps = { tags: [...tags].sort(), metadata: Object.fromEntries(Object.entries(metadata).sort(([a],[b]) => a < b ? -1 : 1)) };
  return { node_id: 11651590505119483656n, entity_id: rnd(32), version: 1734100000123, timestamp_ns: 1765700000000000000n, ttl_secs: 300, capabilities: caps, signature: rnd(64) };
}
function ser(a) {
  return JSON.stringify(a, (k, v) => typeof v === 'bigint' ? `@@${v}@@` : v).replace(/"@@(\d+)@@"/g, '$1');
}
const hw = ['hardware.cpu_cores=16','hardware.memory_gb=64','hardware.gpu','hardware.gpu.0.vendor=nvidia','hardware.gpu.0.model=rtx-4090','hardware.gpu.0.vram_gb=24','software.os=linux','software.runtime.0=rust','nat:full-cone','transport:ack-ranges','transport:reassembly'];
const words = ['inventory','billing','orders','search','users','auth','catalog','pricing','shipping','analytics','notifications','payments','reports','media','storage','scheduler','geo','ledger','risk','audit'];
const verbs = ['get','list','create','update','delete','search','sync','export','import','resolve'];
function svc(i) { return `acme.${words[i%20]}.v${1+(i>>5)%3}.${words[(i*7)%20][0].toUpperCase()+words[(i*7)%20].slice(1)}Service${i}`; }
function schema(i, props) {
  const p = {};
  for (let j = 0; j < props; j++) p[`${words[(i+j)%20]}_${verbs[j%10]}`] = { type: j%3 ? 'string' : 'integer', description: `The ${words[(i+j)%20]} ${verbs[j%10]} parameter for this call.` };
  return JSON.stringify({ type: 'object', properties: p, required: Object.keys(p).slice(0, 2) });
}
function tools(n, {schemas=true, props=5, desc=true}={}) {
  const tags = [], md = {};
  for (let i = 0; i < n; i++) {
    const id = `${words[i%20]}_${verbs[(i>>1)%10]}_${i}`;
    tags.push(`software.tool.${i}.tool_id=${id}`, `software.tool.${i}.name=${id}`, `software.tool.${i}.version=1.0.0`, `software.tool.${i}.stateless=true`, `ai-tool:${id}`, `nrpc:${id}`);
    if (desc) md[`tool::${id}::description`] = `${verbs[(i>>1)%10][0].toUpperCase()+verbs[(i>>1)%10].slice(1)} ${words[i%20]} records matching the given criteria and return them as a paginated list.`;
    if (schemas) md[`tool::${id}::input_schema`] = schema(i, props);
  }
  return { tags, md };
}
function measure(name, tags, md) {
  const b = Buffer.from(ser(base([...hw, ...tags], md)));
  const def = zlib.deflateRawSync(b, { level: 9 }).length;
  const br = zlib.brotliCompressSync(b, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11 } }).length;
  let zs = '-'; try { zs = zlib.zstdCompressSync(b, { params: { [zlib.constants.ZSTD_c_compressionLevel]: 19 } }).length; } catch {}
  console.log(`${name.padEnd(44)} json=${String(b.length).padStart(8)}  deflate=${String(def).padStart(7)} (${(b.length/def).toFixed(1)}x)  brotli=${String(br).padStart(7)} (${(b.length/br).toFixed(1)}x)  zstd=${String(zs).padStart(7)}  packets=${Math.ceil(b.length/LIMIT)}`);
  return b.length;
}
function maxFit(label, gen) {
  let lo = 0, hi = 20000;
  while (lo < hi) { const m = (lo+hi+1)>>1; const {tags, md} = gen(m); const len = Buffer.from(ser(base([...hw, ...tags], md))).length; if (len <= LIMIT) lo = m; else hi = m-1; }
  console.log(`max that fit in ${LIMIT} B: ${label}: ${lo}`);
}
measure('baseline (hw/nat/transport tags only)', [], {});
const svcGen = (n) => ({ tags: Array.from({length:n}, (_, i) => `nrpc:${svc(i)}`), md: {} });
console.log('avg nrpc tag len', (svcGen(320).tags.join('').length/320).toFixed(1));
for (const n of [50, 150, 320, 1000]) { const {tags, md} = svcGen(n); measure(`${n} public nrpc services`, tags, md); }
maxFit('public nrpc services', svcGen);
for (const n of [10, 50, 200, 1600]) { const {tags, md} = tools(n, {schemas:false, desc:false}); measure(`${n} tools, tags only (6 tags/tool)`, tags, md); }
maxFit('tools, tags only', (n) => tools(n, {schemas:false, desc:false}));
for (const n of [5, 20, 50, 200]) { const {tags, md} = tools(n); measure(`${n} MCP-style tools (desc + 5-prop schema)`, tags, md); }
maxFit('MCP-style tools (desc + 5-prop schema)', (n) => tools(n));
{ const {md} = tools(1); console.log('one tool metadata bytes (desc+schema):', JSON.stringify(md).length); }
const tiny = Array.from({length: 8192}, (_, i) => i.toString(36));
measure('8192 shortest distinct tags', tiny, {});
// heat-tag style: heat:blob:<64hex>=<n>
measure('51 blob-heat tags (~80 B each)', Array.from({length:51}, () => `heat:blob:${rnd(32)}:${Math.floor(Math.random()*1000)}`), {});
// Conservative variant: identifiers and prose drawn from a large pseudo-word
// vocabulary (4,000 random 4-9 letter words), so cross-entry repetition is
// limited to the structural prefixes real sets also have.
console.log('--- high-entropy vocabulary (conservative) ---');
const vocab = Array.from({length: 4000}, () => { const l = 4 + crypto.randomInt(6); let s=''; for (let i=0;i<l;i++) s += 'abcdefghijklmnopqrstuvwxyz'[crypto.randomInt(26)]; return s; });
const W = () => vocab[crypto.randomInt(vocab.length)];
const sentence = (n) => Array.from({length:n}, W).join(' ');
function svcE(n) { return { tags: Array.from({length:n}, () => `nrpc:${W()}.${W()}.v${1+crypto.randomInt(3)}.${W()}Service`), md: {} }; }
function toolsE(n, schemas=true) {
  const tags = [], md = {};
  for (let i = 0; i < n; i++) {
    const id = `${W()}_${W()}`;
    tags.push(`software.tool.${i}.tool_id=${id}`, `software.tool.${i}.name=${id}`, `software.tool.${i}.version=1.${crypto.randomInt(9)}.0`, `software.tool.${i}.stateless=true`, `ai-tool:${id}`, `nrpc:${id}`);
    if (schemas) {
      md[`tool::${id}::description`] = sentence(14);
      const p = {}; const np = 3 + crypto.randomInt(5);
      for (let j = 0; j < np; j++) p[`${W()}_${W()}`] = { type: ['string','integer','boolean','array'][crypto.randomInt(4)], description: sentence(7) };
      md[`tool::${id}::input_schema`] = JSON.stringify({ type: 'object', properties: p, required: Object.keys(p).slice(0, 1) });
    }
  }
  return { tags, md };
}
for (const n of [150, 320, 1000]) { const {tags, md} = svcE(n); measure(`${n} services (hi-entropy)`, tags, md); }
for (const n of [50, 200, 1600]) { const {tags, md} = toolsE(n, false); measure(`${n} tools tags-only (hi-entropy)`, tags, md); }
for (const n of [5, 20, 50, 200]) { const {tags, md} = toolsE(n); measure(`${n} MCP tools (hi-entropy)`, tags, md); }
{ const {md} = toolsE(200); console.log('avg metadata bytes/tool (hi-entropy):', (JSON.stringify(md).length/200).toFixed(0)); }
console.log('--- MCP bridge shape (schemas served by mcp.bridge.describe; schema_hash inline) ---');
function bridge(n) {
  const tags = [], md = {};
  for (let i = 0; i < n; i++) {
    const id = `github__${words[i%20]}_${verbs[(i>>1)%10]}_${i}`;
    tags.push(`software.tool.${i}.tool_id=${id}`, `software.tool.${i}.name=${id}`, `software.tool.${i}.version=1.0.0`, `software.tool.${i}.stateless=true`, `ai-tool:${id}`, `nrpc:${id}`);
    md[`tool::${id}::compat_tier`] = 'mcp-bridge';
    md[`tool::${id}::credential_status`] = 'none';
    md[`tool::${id}::substitutability`] = 'provider_local';
    md[`tool::${id}::visibility`] = 'owner_only';
    md[`tool::${id}::invocation_scope`] = 'same_root';
    md[`tool::${id}::schema_hash`] = rnd(16);
    md[`tool::${id}::description`] = sentence(14);
  }
  return { tags, md };
}
for (const n of [10, 40, 100]) { const {tags, md} = bridge(n); measure(`${n} MCP-bridge tools`, tags, md); }
maxFit('MCP-bridge tools', bridge);
```

</details>

<details>
<summary><code>parts.mjs</code>: the same sets as entry parts (an estimate of §2's framing)</summary>

```js
// Estimate refined-C part counts: entry records packed whole into parts.
// Part overhead: 1 hop + 56 fixed header + 64 signature = 121 B; a slice of a
// multi-part entry adds 16 B of entry framing. Entry record: kind(1) flags(1)
// id_len(1) id body_len(4) body.
import crypto from 'node:crypto';
const words = ['inventory','billing','orders','search','users','auth','catalog','pricing','shipping','analytics','notifications','payments','reports','media','storage','scheduler','geo','ledger','risk','audit'];
const verbs = ['get','list','create','update','delete','search','sync','export','import','resolve'];
const vocab = Array.from({length: 4000}, () => { const l = 4 + crypto.randomInt(6); let s=''; for (let i=0;i<l;i++) s += 'abcdefghijklmnopqrstuvwxyz'[crypto.randomInt(26)]; return s; });
const W = () => vocab[crypto.randomInt(vocab.length)];
const sentence = (n) => Array.from({length:n}, W).join(' ');
const rec = (id, body) => 3 + Buffer.byteLength(id) + 4 + Buffer.byteLength(JSON.stringify(body));
const FIXED = 121, MULTI = 16;
function pack(records, partBytes) {
  const room = partBytes - FIXED; let parts = 0, bytes = 0, cur = 0;
  for (const r of records) {
    if (r > room) { const sl = room - MULTI; const n = Math.ceil(r / sl); if (cur) { parts++; bytes += FIXED + cur; cur = 0; } parts += n; bytes += r + n * (FIXED + MULTI); continue; }
    if (cur + r > room) { parts++; bytes += FIXED + cur; cur = 0; }
    cur += r;
  }
  if (cur) { parts++; bytes += FIXED + cur; }
  return { parts, bytes };
}
const node = rec('node', { tags: ['hardware.cpu_cores=16','hardware.memory_gb=64','hardware.gpu','hardware.gpu.0.vendor=nvidia','hardware.gpu.0.model=rtx-4090','hardware.gpu.0.vram_gb=24','software.os=linux','software.runtime.0=rust','nat:full-cone','transport:ack-ranges','transport:reassembly'] });
const svc = (n) => Array.from({length:n}, () => { const s = `${W()}.${W()}.v1.${W()}Service`; return rec(s, {}); });
const toolTags = (n) => Array.from({length:n}, () => { const id = `${W()}_${W()}`; return rec(id, { name: id, version: '1.0.0', stateless: true }); });
const toolSchema = (n) => Array.from({length:n}, () => { const id = `${W()}_${W()}`; const p = {}; for (let j = 0; j < 5; j++) p[`${W()}_${W()}`] = { type: 'string', description: sentence(7) }; return rec(id, { name: id, version: '1.0.0', stateless: true, description: sentence(14), input_schema: { type: 'object', properties: p, required: Object.keys(p).slice(0,1) } }); });
const bridge = (n) => Array.from({length:n}, () => { const id = `github__${W()}_${W()}`; return rec(id, { name: id, version: '1.0.0', stateless: true, description: sentence(14), extra: { compat_tier: 'mcp-bridge', credential_status: 'none', substitutability: 'provider_local', visibility: 'owner_only', invocation_scope: 'same_root', schema_hash: crypto.randomBytes(16).toString('hex') } }); });
const bigSchemaTool = () => { const p = {}; for (let j = 0; j < 60; j++) p[`${W()}_${W()}`] = { type: 'string', description: sentence(12) }; return rec('huge_tool', { name: 'huge_tool', version: '1.0.0', input_schema: { type: 'object', properties: p } }); };
const rows = [
  ['bare node', []], ['320 public services', svc(320)], ['1,000 public services', svc(1000)],
  ['1,600 tools, no schema', toolTags(1600)], ['40 MCP-bridge tools', bridge(40)],
  ['200 tools with description + 5-property schema', toolSchema(200)], ['1 tool with a ~9 KB schema', [bigSchemaTool()]],
];
for (const [name, rs] of rows) {
  const all = [node, ...rs];
  const raw = all.reduce((a, b) => a + b, 0);
  const a = pack(all, 1144), b = pack(all, 8104);
  console.log(`${name.padEnd(48)} records=${String(raw).padStart(7)}  1,144-B parts: ${String(a.parts).padStart(4)} (${String(a.bytes).padStart(7)} B)  8,104-B parts: ${String(b.parts).padStart(3)} (${String(b.bytes).padStart(7)} B)`);
}
console.log('one refresh part:', FIXED, 'B');
```

</details>
