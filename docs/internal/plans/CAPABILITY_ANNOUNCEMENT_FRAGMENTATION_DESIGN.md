# Multi-packet capability announcements (design note)

## Status

**Design note, awaiting owner decisions.** Written 2026-12-14 against `ba881b936` (master). No code has changed. DISC-01 of [`../misc/BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md) was resolved the same day by refusing an announcement that does not fit one packet (`83e995dc7`, `a66f3b887`). The audit's repair direction offered "implement end-to-end announcement fragmentation" as the alternative. This note designs that alternative.

Paths are relative to `net/crates/net/` unless they start with `docs/` or `.github/`. `mesh.rs` is `src/adapter/net/mesh.rs`; `capability.rs` is `src/adapter/net/behavior/capability.rs`. Line numbers are at `ba881b936`.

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
2. **`cap announce` emits files no peer could receive** (no size check).
3. **Org-scoped envelopes that are too large are dropped silently.** A seal failure (`DescriptorTooLarge`) only logs and drops the envelope for that round (`mesh.rs:25943-25948`, `26075-26080`), and the caller is not told.
4. Unrelated, noticed in passing: the leaf emits `{"type":"announcement","announcement":{…}}` (`leaf/src/node.rs:272-273`), but the browser TS decoder reads `node_id`, `capabilities` and `verified` from the top level (`browser-ts/src/events.ts:256-263`), and its test uses a flat fixture.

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

## Requirements

1. **The common case does not change.** An announcement that fits today goes out byte-identical, on `0x0C00`, in one packet, with no extra round trip, signature or state. The three existing golden vectors do not change.
2. **Consumers still see whole sets.** The fold sees one atomic replacement per origin. A half-received set is never applied, so the watchers never see a false `Removed`.
3. **Authentication does not weaken.** The origin's Ed25519 signature covers everything applied, including the entity binding, the owner cert and the TOFU pin. The pin is still taken only from a direct, verified announcement.
4. **Receiver memory is bounded**, per origin, per sending peer and in total. Bytes nobody has authenticated are never buffered in amounts an unauthenticated party chooses.
5. **No new amplification.** A small inbound message cannot make a node send or fetch an unbounded amount. Origin churn is rate-bounded at the receiver, because no sender-side limit can be enforced.
6. **Multi-hop works**: 16 hops, split horizon, and replay to late attachers, including for receivers with no session to the origin.
7. **Loss tolerance is no worse than today.** One lost datagram costs today's 150 s wait at worst, and a large set should not be much worse.
8. **Keep-alives stay cheap.** Re-announcing an unchanged large set every 150 s should not move the whole set across the mesh.
9. **Mixed-version meshes keep working.** Nothing that works today breaks. A large-set origin may stay invisible to nodes that have not upgraded, because it is invisible today.
10. **Leaf, browser and ESP32 receivers stay within their memory.** The ESP32 profile has 200–300 KiB of free heap and ~11 KiB per session ([`ESP32_LEAF_PROFILE_PLAN.md`](ESP32_LEAF_PROFILE_PLAN.md):5, :158). It cannot buffer a megabyte set, and it must still be able to read an anchor's Noise key and RTC fields.

## Non-goals

- Raising `MAX_CAPABILITY_TAGS` or `MAX_CAPABILITY_TAG_LEN`.
- A compact announcement codec. It is tracked separately and helps by a constant factor (see "Dismissed").
- Making announcements reliable in general.
- Org-scoped (`0x0C04`) descriptors over 6,144 bytes. The same mechanism can carry them later (see the slices).
- Per-tag scope ([`SCOPED_CAPABILITIES_PLAN.md`](SCOPED_CAPABILITIES_PLAN.md):649-653 keeps one announcement per node).

## Precedents in the tree

- **Transport fragmentation.** `MAX_FRAGMENTS_PER_GROUP` = 8 pieces gives `MAX_FRAGMENTED_EVENT_SIZE` = 64,832 bytes. The limit is structural: `fragment_offset` is a `u16` byte offset (`wire/src/protocol.rs:57-80`).
  - The native sender fragments only toward a peer that advertises `net.stream.fragment_reassembly@1` **and** is reached over RTC (`mesh.rs:729-772`). Native UDP never reassembles.
  - Receivers hold at most 8 groups per session (about 507 KiB) with a 2 s group TTL (`src/adapter/net/rtc/fragment.rs:128-164`; the leaf mirrors this in `leaf/src/frame.rs:75-126`).
  - It is hop-by-hop and RTC-only, and it tops out at 64 KiB.
- **Large nRPC responses** (`src/adapter/net/cortex/rpc_large_response.rs:10-14`): 4 KiB chunks, a 1 MiB maximum and an 8 MiB aggregate per caller, sent reliably on the request's own session. It requires `cortex`.
- **Dataforts blob transfer** (`src/adapter/net/dataforts/blob/transfer.rs:158-206`): content addressed by BLAKE3. Any connected holder serves a chunk. Data rides a reliable stream and the hash is checked at the end. It requires `dataforts`.
- **The MCP describe pattern** is "announce a hash, fetch the body from the announcer", cached by hash. It is the closest existing shape to design B.
- **Migration snapshot chunking** (`src/adapter/net/compute/orchestrator.rs:779-1006`): 7,000-byte chunks as unreliable subprotocol packets, one reassembly per daemon with a 64 MiB budget. A lost chunk stalls the reassembly until the 300 s age sweep. This is the failure mode a push design inherits.
- **Org-scoped envelopes** (`0x0C04`): several independently sealed packets per emission, one per audience (`mesh.rs:25921-26080`). This is the shape design C generalizes.

## Candidate designs

Each design keeps requirement 1 the same way. Only an announcement that would fail `check_announcement_fits` takes the new path. Everything else is unchanged.

### A. Fragmented announcement (push)

The origin signs the full announcement as today and cuts the signed bytes into pieces. The pieces go on a new subprotocol, `0x0C05` (the next free id in the `0x0C` family, `src/adapter/net/behavior/broadcast.rs:14-44`), as one datagram each:

```
piece = origin node_id (u64) ‖ version (u64) ‖ set_digest (32, BLAKE3 of the signed bytes)
      ‖ index (u16) ‖ count (u16) ‖ hop_count (u8) ‖ bytes (≤ 8,048)
```

`hop_count` moves to the piece header, so forwarders no longer re-serialize. A 1 MiB set is 131 pieces.

**A1: one signature over the whole set.** The receiver has to reassemble the whole set before it can verify anything.

- **Receiver state.** One reassembly per `(sending peer, origin, version, set_digest)`, each holding up to `count × 8 KB` of bytes nobody has authenticated yet.
  - The sending peer must be part of the key. Otherwise a session peer could inject a wrong piece into another peer's reassembly of the same origin and spoil it.
  - The memory bound has to be a per-*session* budget, not a per-origin one: anyone can claim any origin, and a per-origin cap is exactly what a forger would fill. For example, at most two reassemblies and 2 MiB per peer, and 64 MiB in total.
  - That is safe enough between authenticated sessions, but it is a buffer an unauthenticated claim gets to size.
- **Forwarding.** Store-and-forward only. Cut-through would relay bytes nobody has authenticated across 16 hops.

**A2: a signature on every piece.** Each piece carries `entity_id`, `version`, `timestamp`, `ttl`, `set_digest`, `index`, `count` and a 64-byte signature. That adds about 170 bytes per piece (2%) and N signatures per emission.

- Forged pieces are dropped on arrival, so the memory is held only for genuine, incomplete sets, and only the origin can waste it. Cut-through forwarding becomes safe.
- **But a piece is a byte range of one JSON document, so it cannot be applied on its own.** The receiver still has to reassemble before it can apply anything. Per-piece signatures buy early rejection, not partial updates.
- A cheaper equivalent of A2 is one signed manifest with a hash for each piece. For a 1 MiB set that is 131 × 32 bytes, which no longer fits one packet unless the hashes are truncated or replaced by a Merkle root with proofs. That manifest is design B's head, pushed rather than pulled.

**What A2 costs (A1 is similar):**

- **Loss.** Datagrams are best-effort. The chance that a whole set arrives is `(1 − p)^N`:

  | Loss rate p | 10 pieces | 25 pieces | 43 pieces |
  |---|---|---|---|
  | 1% | 90% | 78% | 65% |
  | 5% | — | 28% | — |

  Store-and-forward compounds this at every hop. Waiting 150 s for the next keep-alive to resend all N pieces is not acceptable, so A needs a repair path:
  - a NACK: "missing indices i, j", answered by the peer that sent the pieces, from the set it holds;
  - or reliable sends per piece, which means a stream to every neighbour.

  Both add receiver-driven requests, which is most of design B anyway.
- **Keep-alives.** Every keep-alive bumps `version` and `timestamp`. The signed bytes, the digest and every piece change, so the whole set floods again every 150 s.
  - Take one origin with a 200 KB set in a 50-node mesh of average degree 6, with about 150 links and each link carrying the flood once. That is about 29 MB of traffic every 150 s, for one origin.
  - A receiver that already holds the set cannot stop the push.
- **Partial updates.** None. Any change resends the whole set.
- **Small case.** Unchanged.
- **Blast radius.** It is moderate:
  - a `0x0C05` codec and reassembler, with per-peer budgets and a TTL;
  - a handler that feeds the reassembled bytes into the existing `handle_capability_announcement`, which then needs no change;
  - forwarders that replay pieces from `relay_announcements`;
  - a NACK path;
  - a golden vector for the piece header.

  The announcement format is untouched. The leaf needs a reassembler for `0x0C05` or has to opt out.

### B. Signed head and content-addressed body (pull)

The origin splits its effective set in two:

- **The head** is an ordinary `CapabilityAnnouncement`. It carries all the scalar fields, the owner cert, the RTC fields, the allow-lists and a small `capabilities` set:
  - the substrate tags a peer needs before anything else (transport, ack ranges, fragment reassembly, NAT, subnet);
  - the volatile blob-heat tags, which are already capped at 4 KiB.

  It also has one new optional signed field, declared last so that `SignedPayloadCanonical` emits it last:

  ```
  "body": { "digest": "<64 hex: BLAKE3-256 of the body bytes>", "len": 196139 }
  ```

  The head fits one packet, is signed as today, and is sent, forwarded and replayed exactly like today's announcement.
- **The body** is the `serde_json` encoding of a `CapabilitySet` holding everything else: the `nrpc:` and tool tags and all metadata. It is identified only by its digest. The signature covers the digest, so the body needs no signature of its own: a body whose BLAKE3 matches is authenticated.
- **The effective set** is `head.capabilities ∪ body`. A tag or metadata key that appears in both is refused when the set is announced and dropped when it is received.

A receiver that verifies a head whose `body.digest` it does not hold fetches the body over a new subprotocol, `0x0C05`. The fetch is chunked and receiver-driven:

```
Want    = 0x01 ‖ digest (32) ‖ first (u16) ‖ count (u16)      // ask for pieces [first, first + count)
Piece   = 0x02 ‖ digest (32) ‖ index (u16) ‖ total (u16) ‖ bytes (≤ 8,064)
NotHeld = 0x03 ‖ digest (32)
```

- **Sources.** The receiver asks the peer that delivered the head first. That peer always holds the body, because of the forwarding rule below. Then it asks other peers that delivered the same head, then the origin if it has a direct session with it.
- **Repair.** The receiver keeps a window of pieces outstanding (16), re-asks for missing indices after a retransmit timeout, and abandons a source that makes no progress for 10 s.
- **Checking.** It hashes the assembled bytes, decodes them with the same caps as today (`deserialize_tags_capped`, metadata stripping, heat filters), rebuilds `head` with the effective set, and hands it to the existing post-verification tail of the handler.
- **The fold is unchanged.** It sees one whole-set replacement, generated from the head's version.

**Forwarding rule: forward a head only after holding its body.** A node forwards a head, and replays it to a late attacher, only once it holds and has verified the body. That is how a receiver with no session to the origin always has a source: the neighbour that told it about the set. It makes forwarding store-and-forward, at one fetch per hop.

**Keep-alives are a head and nothing else.** A re-announce of an unchanged set bumps `version` and `timestamp` but keeps the same digest. A receiver that holds that digest rebuilds the set immediately. The fold sees an equal payload and takes its no-op index path (`fold/mod.rs:493-499`), and nothing is fetched.

- Take the same one-origin, 200 KB example as in A: a keep-alive costs ~150 links × ~700 bytes, about 100 KB mesh-wide, against A's 29 MB.
- A change costs one body fetch per node, each from a neighbour.

**Signing.** One signature per emission, as today. The head commits to the body by digest and `version` binds the pair, so an old head cannot be paired with a new body. A whole-body digest means the receiver buffers up to `len` bytes before it can check them.

- The receiver chose the source, an authenticated session peer.
- `len` comes from the signed head and is capped.

A source that sends junk wastes one fetch, gets a strike, and is not asked again for that digest. Per-piece hashes are a later refinement, not a need.

**Receiver state and memory.**

- **Bodies held:** the current body per origin it applies, plus one in flight. Relays also hold the bodies of heads they forward, the large-set counterpart of `relay_announcements`.
- **Proposed bounds:**

  | Bound | Value |
  |---|---|
  | `MAX_CAPABILITY_BODY_BYTES` | 1 MiB (the same cap as large nRPC responses) |
  | Body cache | 64 MiB in total (the same as the tag dictionary's byte budget), LRU |
  | Concurrent fetches | 8 per node, 2 per source |
  | New-digest fetches per origin | at most one per 30 s; the newest head wins, and the held body stays applied meanwhile |

- **Leaf receivers** never fetch (decision 7).

**Failure and partial behaviour.**

- **No body yet.** Until the body arrives, the origin's previous fold entry stays as it was. On first contact there is no entry to keep: the head's session-level effects (TOFU pin, entity map, route, Noise key) apply, but nothing reaches the fold until the body does (decision 6).
- **Every fetch fails.** The receiver keeps the last good body until its TTL runs out, and the next head triggers a new fetch.
- **No delta in v1.** A change refetches the whole body. Content-defined chunking of the body, with chunks cached by hash, would give partial updates later (slice 7). Positional tool tags (`software.tool.<i>.*`) make naïve fixed-size chunking churn: inserting a tool renumbers every later tool.

**DoS analysis.**

- **Fetches only follow verified heads.** Nothing is fetched for an unverified head, so only a real origin can make others fetch, and only its own body, up to the cap.
- **Churn amplification is real.** A 700-byte head can cause every node to move up to 1 MiB. The per-origin rate limit bounds this to one body per origin per 30 s per node. Today any node can already flood 8 KB announcements at line rate with no receive-side limit, so this is a new path rather than a new class.
- **Serving bodies.** A `Want` is about 40 bytes, and a window answers with up to 128 KB.
  - It rides an authenticated session, so it cannot be used as an off-path reflector.
  - A per-peer serve budget bounds what a session peer can draw.
  - The server answers only for digests it holds.

**Cost of the small case.** None. No `body` field means the head is today's announcement, byte for byte.

**Blast radius.**

- **`capability.rs`:** the `body` field and its canonical-view entry, and a `CapabilityBodyRef` type.
- **A new `behavior/capability_body.rs`:** the codec, the assembler and the cache.
- **`mesh.rs`:**
  - emission: split, sign the head, and replace `check_announcement_fits` with "the head fits and the body is within the cap";
  - the handler split at the post-verification tail, and the `0x0C05` handler, client and server;
  - forward-after-hold, replay with bodies, budgets and stats.
- **`broadcast.rs`:** `SUBPROTOCOL_CAPABILITY_BODY = 0x0C05`.
- **Leaf:** no change to verification (the generic transcript already covers unknown fields; a new fixture proves it). It refuses to build an announcement over one packet (gap 1).
- **Golden vectors:** one new fixture, `capability_announcement_body.json`, in `tests/cross_lang_wire/` and `leaf/src/test_vectors/`. The three existing ones stay unchanged.
- **Fuzzing:** a nightly target for the body-fetch codec.
- **Docs:** `docs/SUBPROTOCOLS.md` and `web/src/content/docs/reference/subprotocol-ids.md`.
- **Unchanged:** the fold, the watchers and the bindings.

**Variant B2: unsigned inventory instead of a signed head.** Leave the announcement format untouched. For a large announcement, send `Inv { origin, version, digest of the full signed bytes, len }` on `0x0C05`. Receivers fetch the whole signed announcement by digest and run today's handler on it unchanged.

- **It buys** no format change and no new golden vector. It also carries a leaf's oversized announcement through an anchor with no help from the leaf.
- **It costs:**
  - The `Inv` is unauthenticated, so any session peer can trigger fetches. They are bounded per peer and fail on verification, but they waste up to the cap.
  - Every keep-alive changes the signed bytes, so **the whole set is refetched every 150 s**, which is A's flood turned into a pull.
- Fixing the keep-alive cost needs a signed head, which is B.

### C. Partitioned announcements

Split the effective set into P partitions, each an independently signed announcement-like packet of up to 8 KB carrying `(origin, partition id, partition version)`, plus a small signed manifest listing each partition's id and digest. Partitions are assigned by a stable key, for example a hash of the tool id or service name.

- **Signing.** P signatures per change. Each partition repeats the envelope: entity id, signature, ids, timestamps and TTL, about 400 bytes or 5%.
- **Partial updates.** Real and cheap: a changed tool resends one partition. Keep-alives can be the manifest alone, if the manifest's signed TTL extends partitions whose digests match. That makes C's keep-alive B's keep-alive.
- **Loss.** It is per partition, and the manifest shows what is missing, so repair is "ask for partition k". That is B's fetch again, at partition granularity.
- **Receiver state and the fold.** This is C's real cost.
  - The fold keeps one entry per origin, and queries match one origin's whole set: `require_tags [a, b]`, with `a` and `b` in different partitions, must still match. The receiver therefore merges partitions into one entry per origin. A tool that moves between partitions can then show up as `Removed` and then `Added`, unless the merge waits for the manifest's whole generation, which brings back whole-set atomicity at the cost of buffering every partition.
  - Tool tags are positional (`software.tool.<i>.*`, `tag_codec.rs:730`), so each partition needs its own index space. The typed `views()` projection then rebuilds `Vec<ToolCapability>` across partitions.
  - **One item still has to fit one packet.** A single tool with a 9 KB schema cannot be carried at all.
- **Mixed versions.** The same as B: old natives cannot verify partitions and see nothing.
- **Blast radius.** The largest of the three: the fold merge, tag-codec indexing, the typed projections, P signatures and verifications, and a manifest format. Every consumer of whole-origin sets, including the watchers, sensing and the capability-auth gate, has to be re-proven against merged state.

### Dismissed

- **Raising `MAX_PACKET_SIZE`.**
  - 8,192 is already above Ethernet MTU. Native UDP already depends on IP fragmentation, and the code says nothing about it. Worse, `linux.rs:537-545` sets `IP_PMTUDISC_DO` ("Disable fragmentation") on the batched-ingress socket, so over-MTU sends may simply fail there. That is untested and is an open question below.
  - The 2 MiB bound is far past the 64 KiB UDP maximum anyway.
  - Every receive buffer would change, with a lockstep break across the native node, the leaf, the browser and the golden vectors.
- **Compression alone.** Measured above:
  - Prose-heavy sets like tools with descriptions and schemas compress 2.5–4× with high-entropy names and up to 24× when templated. Tag-only sets compress 5–30×, because the `software.tool.<i>.` prefixes repeat.
  - It is a constant factor against a gap of up to 260×. Even optimistically, a 1,600-tool set brotli'd to 11.5 KB still needs two packets, and the high-entropy version needs five.
  - It also needs a new wire form (the signed bytes are JSON) and a decompression bound.
  - It is worth applying to B's body later (slice 7): the body is content-addressed, so compression there touches no signature.
- **A compact binary codec** for the announcement. It is a TODO already (`capability.rs:2949-2959`). It helps by a constant factor too, and it breaks the byte-identity property the format relies on.
- **Extending transport fragmentation to native UDP.**
  - Its ceiling is 64,832 bytes, set by the `u16` offset: 8× today's limit, short of the fold's.
  - It is hop-by-hop, so every forwarder must reassemble.
  - It puts a reassembly buffer on the UDP hot path, which was kept RTC-only on purpose (`mesh.rs:729-772`).
- **Carrying the body as a dataforts blob, or as an nRPC large response.** Both are feature-gated (`dataforts`, `cortex`), and discovery is core: a node built without them must still discover large-set peers. B's fetch is deliberately smaller than either. The nRPC one is also capped at 1 MiB per call.
- **Moving every large descriptor out, the MCP way** (announce a hash per tool, serve descriptors by RPC). That fixes tool schemas but not tag counts: 1,600 tools are still 43 packets of tags. B generalizes the pattern to the whole set.

### Side by side

| | A (push pieces) | B (signed head + pull) | C (partitions) |
|---|---|---|---|
| Small case | unchanged | unchanged | unchanged |
| Signatures per change | 1 (A1) or N (A2) | 1 | P + 1 |
| Bytes no one has verified, buffered | A1: up to the cap per sending peer; A2: none | none (the body is checked against a signed digest; the receiver chose the source) | none |
| Keep-alive cost | the whole set, every 150 s | one head | one manifest (if it extends partition TTLs) |
| Loss repair | needs a NACK path | built in (re-ask for pieces) | ask for partition k |
| Partial update | no | no in v1; content-defined chunks later | yes |
| One item over 8 KB | yes | yes | no |
| Fold and watchers | unchanged | unchanged | merge and re-prove |
| Multi-hop without a session to the origin | store-and-forward | forward-after-hold | forward partitions |
| Old native receivers | see nothing (new subprotocol) | see nothing (head fails verification) | see nothing |

## Recommendation

**B: a signed head with a content-addressed body, pulled hop by hop from the neighbour that delivered the head.**

- **It keeps one signature and whole-set semantics,** so the fold, the watchers and every consumer of whole origin sets are untouched. It authenticates the body by a digest the signature already covers.
- **Its keep-alive is one small packet,** the cost that dominates in steady state. A large set moves only when it changes, and then once per link, pulled by a receiver that controls its own memory.
- **It needs no new transport machinery:** a request/response pair on one new subprotocol, with repair that is "ask again".
- **It degrades well.** Old natives see what they see today, which for a large-set origin is nothing. Leaves read the head without a code change and keep the fields they need (the Noise key, the RTC fields and the transport tags).

The parts of A and C worth keeping fit inside B:

- C's partial updates become content-defined body chunks (slice 7), if measurements show tool sets churning.
- B2's leaf-forwarding benefit is not needed once the leaf refuses oversized announcements (slice 0).

## Compatibility

- **Small sets:** byte-identical, on the same subprotocol, as one packet. The three golden vectors are unchanged, and a witness pins that.
- **Large sets, new origin, old native receiver:** the head carries `body`, so the old node's re-serialization drops it and verification fails. The old node drops the head, as it would drop an `owner_cert` it cannot verify. Today the same origin cannot announce at all, so nothing regresses. An unknown `0x0C05` frame is dropped and counted (`mesh.rs:35741-35747`). One exception: an *unsigned* head (`announce_capabilities_with(.., sign = false)`) reaching an old node that does not require signatures is not verified (`mesh.rs:46825-46848`). It is folded with only its inline set, which an old receiver takes for the whole set. Slice 4 makes unsigned emission refuse a set that needs a body, unless the owner wants unsigned large sets.
- **Old relays split the mesh for large sets.** A new node behind an old relay never learns about a large-set origin on the far side. This is the price of choosing not to hard-break. A mesh upgrades relays first.
- **Leaves:** a head verifies on the leaf as it is, and the leaf stores only `head.capabilities`. A leaf's `query` therefore misses a large-set node's body tags. That is documented, and decision 7 decides whether it changes.
- **No protocol `VERSION` bump** and no hard break. The release note lists the new optional signed field and subprotocol `0x0C05`, and says that large-set origins are visible only to upgraded nodes along upgraded paths.

## The slices

| Slice | Change | Proof (fails without the change) |
|---|---|---|
| 0 | **The gaps that exist today** (independent of the choice of design): a forwarder never emits an announcement datagram over `MAX_EVENT_SIZE` (drop and count); the leaf refuses to build or send an announcement over `MAX_ANNOUNCEMENT_WIRE_BYTES` (a typed `LeafError`); `cap announce` checks the size. | An RTC-ingested announcement of 20 KB is folded by the anchor and *not* forwarded, and a counter moves. A leaf leader with a large union gets a typed refusal. The CLI refuses a 9 KB metadata set. |
| 1 | **Wire types, no behaviour.** `CapabilityBodyRef` and the `body` field (canonical-view entry; `from_bytes` refuses `len > MAX_CAPABILITY_BODY_BYTES`); the body codec and the inline/body split rule; the new golden vector `capability_announcement_body.json` in `tests/cross_lang_wire/` and `leaf/src/test_vectors/`. | The three existing fixtures are byte-identical (`tests/cross_lang_wire.rs`). The new fixture verifies on native and on the leaf, both natively and in wasm (`leaf/tests/fixture_parity.rs`, `leaf/tests/wasm_leaf.rs`), with no leaf code change. Changing the digest or `len` fails verification. |
| 2 | **The `0x0C05` fetch protocol:** codec, server (serve held digests only; per-peer serve budget), client assembler (window, retransmit timeout, source rotation, strikes, cache and budgets). | Unit tests: reordering and a dropped piece complete with a re-ask; a wrong digest is discarded and the source struck; `NotHeld` moves to the next source; a head declaring `len` over the cap is never fetched; the cache, per-source and per-origin rate bounds hold. A nightly fuzz target is added. |
| 3 | **Receive integration:** a verified head with an unknown digest leaves the fold alone and starts a fetch; completion rebuilds the announcement and runs the existing post-verification tail with `signature_verified` carried through; forward-after-hold; `replay_relay_announcements` serves heads whose bodies are held; a same-digest head rebuilds without fetching. | A new integration binary, `tests/capability_large_set.rs` (pinned in `ci.yml`), over real UDP:<br>• 2 nodes: a 200-tool set arrives whole, then a keep-alive moves only the head (counted).<br>• 3 nodes in a line: the far node, with no session to the origin, gets the set from the middle node.<br>• Piece loss through a drop seam still completes.<br>• A late attacher gets head and body.<br>• Restart under a retained identity (DISC-03/04 interplay): the lower-version set is fetched and applied. |
| 4 | **Emission switch:** `augment_public_caps` output split at announce time; `check_announcement_fits` becomes "the head fits one packet with headroom, and the body is within `MAX_CAPABILITY_BODY_BYTES`"; `check_announceable` does the same at registration; the origin serves its current body; an unsigned announce of a set that needs a body is refused (see Compatibility). | The DISC-01 witness `an_announcement_over_the_packet_limit_is_refused` is reworked: 9 KB of metadata is now published and received; a body over the cap is refused and nothing is committed. `tool_watch_overflow_drops_deltas_and_emits_resync` gets an over-the-wire twin with 1,600 tools. 320 public services are discovered by a peer. |
| 5 | **Surface:** a typed refusal (`AnnouncementTooLarge { head, body, limit }`) classified once in the SDK and carried by the Node, Python and Go bindings (Go today collapses every failure to `NET_ERR_CAPABILITY`, `src/ffi/mesh.rs:4185`); body fetch and serve stats; `docs/SUBPROTOCOLS.md`, the web subprotocol table, `TRANSPORT.md`; a release note. | Each binding test that triggers a refusal sees the typed kind. `bun run check` passes. |
| 6 | **Large-set soak in natsim:** relay cache pressure, propagation latency per hop, churn at the rate limit. | Numbers recorded in `docs/internal/performance/`; decide whether the defaults stand. |
| 7 (optional) | Body compression (bounded by the signed `len`); content-defined body chunks for partial refetch; leaf opt-in fetch with a small budget; carrying `0x0C04` descriptors over 6,144 bytes as encrypted bodies. | Each its own witness when taken up. |

Slice 0 can land on its own now. Slices 1–4 are one PR series. Slice 4 is the first that changes behaviour, and it depends on 1–3.

**CI floors:** none exists for the announcement path today. Slice 3 adds `tests/capability_large_set.rs`, and the guard job requires it to be pinned in `ci.yml`. The witnesses that carry the security properties go to the nextest `retries = 0` overrides: the body digest check, the refusal of a head with `len` over the cap, and forward-after-hold. **Golden vectors:** one is added (slice 1) and none changes.

## Decisions for the owner

1. **Design.**
   - **B**, a signed head with a pulled body.
   - **A**, pushed pieces: simplest on paper, but it floods the whole set on every keep-alive and needs a NACK path to survive loss.
   - **C**, partitions: real partial updates, but the fold, the tag codec and every whole-set consumer change, and no single item may exceed a packet.
   - **Recommended: B.**
2. **Compatibility.**
   - **Additive:** small sets byte-identical; large-set origins visible only to upgraded nodes along upgraded paths.
   - **Hard break:** a protocol `VERSION` bump. It buys nothing here, because the small case needs no change.
   - **Recommended: additive.**
3. **Where the body reference lives.**
   - **(a) A typed signed field, `body`.** Old natives drop the head (fail-closed, like `owner_cert`).
   - **(b) A reserved metadata key** such as `net.capability.body`. Old natives would verify the head and fold its inline subset, which is strictly more than they see today. But it smuggles a protocol field into the metadata namespace, and an old consumer takes a partial set for the whole one: an old `watch_tools` would see the tools drop out of the set when it crosses the threshold.
   - **Recommended: (a).**
4. **Size limits.**
   - **Body cap:** 256 KiB, **1 MiB**, or 2 MiB. 1 MiB covers 1,600 tools as tags (343 KB), about 1,000 tools with inline schemas, and any realistic 8,192-tag set. It refuses only sets made of near-256-byte tags.
   - **Receiver cache:** 64 MiB, configurable.
   - **Fold caps:** `MAX_CAPABILITY_TAGS` stays at 8,192.
   - **Recommended: 1 MiB and 64 MiB.**
5. **Signature model.**
   - **A whole-body digest in the signed head.**
   - **Per-piece signatures.**
   - **A Merkle root with per-piece proofs.** It allows verifying as pieces arrive, at about 32 bytes × log₂(N) per piece.
   - **Recommended: the whole-body digest.** The receiver chooses its source and `len` is capped and signed, so verifying at the end costs at most one wasted fetch. Revisit with the Merkle root if slice 6 shows junk-serving sources.
6. **What a receiver applies before the body arrives.**
   - **(a) Nothing new reaches the fold until the body is verified.** The previous entry stays, and session-level effects (pin, route, Noise key) happen at the head.
   - **(b) Apply the head's inline set on first contact, then upgrade to the full set at the same generation.** That needs a new fold rule, because today the same generation is rejected.
   - **Recommended: (a).** First contact waits one fetch.
7. **Leaf, browser and ESP32.**
   - **Recommended for v1:** leaves verify heads and keep the inline set, and never fetch bodies. A leaf's own announcement stays within one packet, refused above that (slice 0).
   - **Alternative:** a browser opt-in fetch with a small budget, for example 256 KiB; ESP32 never.
8. **Pull sources.**
   - **(a)** The delivering peer, then other peers that delivered the same head, then the origin if it has a direct session; plus forward-after-hold.
   - **(b)** Also fetch from the origin over a routed path.
   - **(c)** Probe any connected holder, as blob discovery does.
   - **Recommended: (a).** It needs no routing or probing, and forward-after-hold guarantees the first source.
9. **What rides inline.**
   - **A fixed prefix list:** the substrate tags (transport, ack ranges, fragment reassembly, NAT, subnet) and blob heat.
   - **Fill to fit.**
   - **Recommended: the fixed list.** Fill-to-fit moves items between head and body as the volatile part changes, which changes the digest and costs a refetch everywhere. A body that is stable while only heat changes is what keeps keep-alives cheap.
10. **Fetch transport.**
    - **A bespoke `0x0C05` request/response.**
    - **nRPC large responses** (needs `cortex`).
    - **Dataforts blob transfer** (needs `dataforts`).
    - **Recommended: `0x0C05`.** Discovery is core and must work in every build.

## Open questions and risks

- **Relay memory and discovery holes.** Under forward-after-hold, relays hold the body of every large-set origin they forward. A relay over its cache budget evicts the least-recently-used body, and a downstream receiver may then find no source until the next head arrives over another path. Slice 6 measures how often this happens. The alternative is decision 8(b).
- **Propagation latency.** A changed large set moves one fetch per hop instead of one datagram per hop. Over a LAN this does not matter; over 16 WAN hops it adds up. Keep-alives are not affected.
- **Churn amplification.** This is bounded by the per-origin fetch rate limit at the receiver, not by any sender-side rule. 30 s is a guess, and slice 6 checks it.
- **IP fragmentation.** Every body piece is a near-8 KB datagram. Native UDP already relies on IP fragmentation for packets this size, but B multiplies how many it sends. On Linux with batched ingress, `IP_PMTUDISC_DO` (`linux.rs:537-545`) may make over-MTU sends fail. Before slice 2 fixes the piece size, check whether pieces should be MTU-sized (about 1,200 bytes) instead.
- **`signature_verified` has to travel with the rebuilt announcement.** The rebuilt announcement does not verify, because the effective set replaced the signed inline set. Anything that calls `ann.verify()` on it would take it as forged. The OA-1 path re-verifies in `test_inject_capability_announcement` (`mesh.rs:54719`) and in `apply_legacy_announcement` (`capability_bridge.rs:337`). Slice 3 keeps the head alongside the rebuilt announcement and passes the flag through, and has a witness that a large set from an origin with an owner cert still gets its ownership projection.
- **Restart, version reset and bodies.** `capability_version` resets to 0 on restart. A restarted origin's lower-version head must still lead to a fetch, under the DISC-03 and DISC-04 rules as they stand. A witness for this is in slice 3.
- **Mixed-version islands.** An old relay splits the mesh for large sets. Operators need the release note to say "upgrade relays first".
- **Scope.** Gaps 3 and 4 above, and the leaf's uncapped `AnnouncementStore`, are real but separate from this design.

## Not in scope

- A compact announcement codec, and any change to the JSON signed form of small announcements.
- Raising `MAX_PACKET_SIZE`, `MAX_CAPABILITY_TAGS` or the per-tag length.
- Org-scoped (`0x0C04`) descriptors over their cap (slice 7 notes the route).
- Partial-update encoding beyond whole-body refetch (slice 7).
- Leaf body fetching (decision 7).

## Appendix: the measurement script

Run with `node` 24 or later (`zlib.zstdCompressSync` is used where present). Signatures, entity ids and the high-entropy vocabulary are random, so those rows move by a few bytes between runs. The templated rows are deterministic apart from that.

<details>
<summary><code>ann_size.mjs</code></summary>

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
