---
title: "v0.48.0 — Piece of My Heart"
description: "Release notes for Net v0.48.0 — Piece of My Heart — what shipped, what changed, and what it means for compatibility."
---
# Net v0.48 — "Piece of My Heart"

*Big Brother and the Holding Company, 1968. A node used to publish its capabilities in one packet, and a node with more to say than one packet holds — an MCP bridge with forty tools, a tool host with inline schemas, a gateway with a few hundred services — could not publish at all. v0.48 announces capabilities as signed parts, one self-contained entry at a time, and turns that on by default. It is the transition release: it still speaks the old one-packet form beside the new one, and the next breaking release removes the old form.*

## What's in it

- **Capability announcements as signed entry parts**, on two new subprotocols, `0x0C05` (parts) and `0x0C06` (repair). **On by default.** A set larger than one packet is announced instead of refused.
- **A transition release.** Nodes accept both forms, and still send the old whole-set announcement (`0x0C00`) beside the parts while the set fits one packet, so 0.47 nodes keep discovering — and pinning — 0.48 nodes with small sets. The next breaking release removes `0x0C00`.
- **A typed announce refusal** in every language, with a stable kind (`too_many_tags`, `entry_too_large`, …). The Go error code for a refused set changes from -128 to **-138**.
- **Discovery knows what it does not know yet.** A capability snapshot carries `complete`, and predicates evaluate three-valued: a negated predicate does not match a peer whose entries are still arriving.
- **`@net-mesh/browser`**: the `announcement` event decodes (it was always empty), two new events, `complete` / `tools` / `metadata` on node descriptors, and `announce` sends parts.

The design, the decisions and every deviation are in `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`; the soak behind the defaults in `docs/internal/performance/CAPABILITY_ENTRY_PARTS_SOAK.md`.

---

## Capability announcements as parts

Until now a node's capability announcement was one signed JSON document in one packet, at most 8,088 bytes. v0.47 refused a set that did not fit (DISC-01) instead of losing it on the wire. That bound fits about 186 public services, 36 tools, nine MCP-bridge tools or seven tools with an inline schema.

A capability set is now announced as **entries**: one per tool, service, model, metadata key and tag namespace, plus a `node` entry with the node's own fields (hardware, transport and NAT tags, the Noise key, RTC addresses, allow-lists, the owner certificate). Entries travel in **parts** of at most 1,232 bytes on `0x0C05`:

- **Every part is signed on its own** (Ed25519 over `"net.cap.part.v1"` and every byte but the hop count) and verified when it arrives. No part depends on another to be read or trusted.
- **Entries land as their parts arrive.** A half-arrived set is a node with fewer known capabilities, never a half-applied one. An entry larger than one part (a tool with a large schema) spans several and lands whole or not at all.
- **Changes are diffs.** A change of one tool is one part on each link. Removals are tombstones. After 64 diffs, or when tombstones pass a quarter of the live entries, the node starts a new era (a full emission).
- **A keep-alive is one 121-byte refresh part**, not the whole set.
- **A lost part costs one re-request** (`Want` on `0x0C06`), answered by any node that holds it. A node keeps the parts it relays (64 MiB) to answer them and to bring a newly attached peer up to date.
- **Forwarding is cut-through**: a relay forwards a part the moment it verifies.
- Tags derived from positions (`software.tool.<i>.*`) are not sent; receivers derive them, numbering tools and models by id.

The wire format is in `net/crates/net/docs/SUBPROTOCOLS.md`, and pinned by golden vectors in `tests/cross_lang_wire/capability_part_*.json` (and the leaf's copies).

**`net-mesh cap announce --parts-dir DIR`** writes a set as one file per signed part, which lifts the one-packet refusal of `--out`.

### Budgets

What a receiver holds is bounded locally:

| | Native | Browser | ESP32 |
|---|---|---|---|
| Part verifications per second per session | 2,000 | 2,000 | 64 |
| Multi-part entries in flight per peer | 16 | 8 | 4 |
| Largest entry buffered | 1 MiB | 256 KiB | 16 KiB |
| Multi-part window | 5 s | 5 s | 3 s |
| Per origin | 8,192 tags, 16,384 entries, 8 MiB of entries | 8,192 entries, 8 MiB | 32 entries, 16 KiB |
| Origins held | 2^20 | 1,024 | 4 |
| Parts tracked per origin's era | 32,768 | 32,768 | 32,768 |
| Longest a part is held without a refresh | 1 day | 1 day | 1 day |

Parts over the verification budget are dropped before their signature is checked, and repaired later. Repairs are answered at 256 parts a second per peer. An entry over a receiver's local maximum is skipped silently. Past the origin cap, a receiver drops the origin it holds least use for: one whose entries have not arrived before one whose have, then the one heard from least recently. A part of another scope than the public one (org-scoped parts are a later release), or naming more parts or revisions than a receiver tracks, is refused before its signature is checked, and not forwarded.

---

## The transition

This release speaks both forms:

- **Receiving:** a 0.48 node accepts `0x0C00` and parts. Once it has verified a part from an origin, it ignores that origin's `0x0C00` announcements (but still forwards them, for older nodes downstream).
- **Sending (the default):** parts first, then the whole-set `0x0C00` copy **only while the set fits one packet**. A set that does not fit goes out as parts alone (`capability_part_stats().legacy_suppressed` counts it).
- **What a 0.47 node sees** of a 0.48 node: its small sets, as today, and the identity pin that channel authorization depends on. It does not see a set that needs more than one packet; no 0.47 node could before either.
- **The whole-set copy numbers tools and models by id** (`software.tool.<i>.*` in tool-id order), so it agrees with what parts receivers derive. The order used to follow the tool registry's, which was arbitrary.
- **`MeshNodeConfig::capability_parts(false)`** (and its mirrors below) turns emission back to v0.47's: one `0x0C00` packet, refused when it does not fit. Receiving parts does not depend on it.

**The next breaking release (slice 10 of the plan) removes `0x0C00`**: its emission, its ingest, the three legacy golden vectors, the one-packet check, and `capability_parts` itself, which will then have no "off".

---

## The typed announce refusal

Every announce-time refusal is now one typed error, with a stable kind the bindings surface. Nothing is changed by a refused announce: no version is drawn, nothing is sent.

| Kind | When |
|---|---|
| `too_many_tags` | more than 8,192 tags in the published (or self-indexed) set |
| `tag_too_long` | a tag over 256 bytes |
| `too_many_blob_heat_tags` | more blob-heat tags than a peer accepts |
| `over_one_packet` | parts off, and the signed announcement does not fit one packet |
| `not_entries` | parts on, and the set cannot be split into entries (a metadata key over 255 bytes) and does not fit one packet; a set that fits goes out as the whole-set copy alone, as on 0.47 |
| `entry_too_large` | parts on, and one entry is larger than a native receiver buffers (1 MiB) |
| `over_origin_budget` | parts on, and the entries carry more than a receiver holds per origin (8 MiB) |

- **Rust:** `AdapterError::AnnounceRefused(AnnounceRefusal)` in the core, `SdkError::AnnounceRefused` in `net-mesh-sdk` (was `SdkError::Adapter(String)`); `AnnounceRefusal::kind()` and `to_wire()`; `net_sdk::capabilities::{AnnounceRefusal, classify_announce_refused_wire, parse_announce_refused_wire}`.
- **Node / TypeScript:** the thrown error's message is the wire form `announce_refused:<kind>: <message>`; `announceRefusalKind(err)` classifies it.
- **Python:** `CapabilityAnnounceRefused`, a subclass of `RuntimeError` (so `except RuntimeError` still catches it); `announce_refusal_kind(...)`.
- **Go / C:** `net_mesh_announce_capabilities` returns **`NET_ERR_CAPABILITY_REFUSED` (-138)** for a refused set, where it returned `NET_ERR_CAPABILITY` (-128); `ErrCapabilityRefused` in Go. -128 remains for every other failure.

**The messages changed.** The core's Display is now `announce: capability set refused, nothing was changed: …` (was `connection error: announce: published capability set refused, …`), `SdkError` displays the wire form, and Node and Python errors carry the wire form. A caller that matched on the old text must match the kind instead.

The fixture `tests/cross_lang_capability/announce_refusal_vectors.json` pins the vocabulary across languages.

---

## `complete` and three-valued predicates

A node announcing as parts is visible entry by entry, so a receiver can know part of a peer. Positive queries are safe — a missing entry can only make a match fail — but a negated one is not: `Not(MetadataEquals("decommissioning", "true"))` would match a peer whose `decommissioning` entry simply has not arrived.

- **`complete`** on capability snapshots: `false` while a peer that announces as parts has parts missing, or has entries this node refused (over a local budget, unreadable here, a reserved key): what it asserts for them is not known here. New snapshot APIs carry it: core `MeshNode::capability_snapshot` / `find_capability_snapshots`; SDK `Mesh::capabilities_of` / `find_capabilities`; Node `capabilitiesOf` / `findCapabilities`; Python `capabilities_of` / `find_capabilities`; C/Go `net_mesh_capabilities_of` / `net_mesh_find_capabilities` (`CapabilitiesOf` / `FindCapabilities`). No existing result type changed.
- **Three-valued evaluation** (`Truth`: true / false / unknown) in Rust (`Predicate::evaluate_partial`), TypeScript (`evaluatePredicatePartial`) and Python (`evaluate_predicate_partial`), pinned by `tests/cross_lang_capability/predicate_eval_partial.json`. On an incomplete peer a miss is `unknown`, and only `true` matches. MeshDB capability scans and placement apply it.
- **A peer is not a query candidate until its `node` entry has landed**, so the permissive defaults of a missing allow-list or scope tag never admit it.

---

## The browser package and the leaf

- **The `announcement` event decodes.** The leaf emits it nested (`{"type":"announcement","announcement":{…}}`) and the decoder read every field from the top level, so every field was empty. It now carries `entityId`, `noisePubkey`, `version`, `complete`, `tools` and `metadata`.
- **Two new events**: `capability_entry` (one entry of a node added, changed or removed) and `capability_complete`.
- **`NodeDescriptor`** gains `complete`, `tools` and `metadata`.
- **`announce` sends parts** (and the whole-set copy while it fits one packet), so a leader tab's union is no longer refused over one packet; a follower joining is one diff. It is still refused, with `AnnouncementTooLarge` (message changed), past the native entry and per-origin budgets.
- The leaf receives parts with its own budgets (table above), answers re-requests for its own parts, and repairs what it misses.

---

## Bindings and configuration

The setting mirrors the core default everywhere; leave it unset to take it:

- Rust: `MeshNodeConfig::with_capability_parts(bool)`, `MeshBuilder::capability_parts(bool)`.
- Node / TypeScript: `capabilityParts?: boolean`.
- Python: `NetMesh(..., capability_parts=...)`, `net_sdk.MeshNode(..., capability_parts=...)`.
- Go / C: `MeshConfig.CapabilityParts *bool` / config key `capability_parts`.

New diagnostics: `MeshNode::capability_part_stats()` (parts received, verified, forwarded, repaired, budget drops, cache and store size, …) and `capability_entry_count(origin)`.

---

## Breaking changes

**Behaviour (the default changed)**

- Nodes announce as parts. A set over one packet is announced instead of refused, and goes out as parts only.
- The whole-set copy renumbers tools and models by id.
- An announce is refused only past the tag caps or the parts budgets (above), unless parts are turned off.

**Errors**

- Go/C: a refused capability set returns -138, not -128.
- The text of a refused announce changed in Rust, Node and Python (above). Rust code matching `SdkError::Adapter` for it must match `SdkError::AnnounceRefused`.
- Python raises `CapabilityAnnounceRefused` (still a `RuntimeError`).
- The leaf's `AnnouncementTooLarge` message changed.

**Browser**

- The `announcement` event now carries real values, and `NodeDescriptor` has three new fields.

The wire stays compatible with 0.47 (see "The transition").

---

## How to upgrade

- **Upgrade relays first.** A 0.47 node does not forward parts. A large set reaches only the 0.48 nodes connected to its origin through other 0.48 nodes, and a small set still reaches everyone through `0x0C00`. Relays and anchors upgraded first carry large sets across the mesh as soon as the first origin announces them.
- **Mixed meshes need nothing.** 0.47 and 0.48 nodes discover and pin each other for every set that fits one packet.
- **Go:** handle `ErrCapabilityRefused` (-138) where you handled `ErrCapability` for a refused announce.
- **Code that matched refusal text:** match the kind (`announce_refusal_kind`, `announceRefusalKind`, `AnnounceRefusal::kind`).
- **Operators:** expect a few more packets per announcement during the transition (parts, plus the whole-set copy for small sets), and much less on every keep-alive of a large set. `capability_part_stats()` shows what the parts plane does. A relay holds at most 64 MiB of others' parts. To stay on v0.47's emission, set `capability_parts` to `false`.

---

## Not in this release

- Removing `0x0C00` (the next breaking release).
- Org-scoped announcements as parts: an org-scoped envelope that does not fit its 6,144-byte cap is still dropped for that round.
- The pingwave summary's `capability_version` is still the announce counter, not a hash of the era and revision.

---

Not released yet: the version, the codename and the date are set at release (`RELEASE_STEPS.md`, steps 1–2).

## License

See [LICENSE](https://github.com/ai-2070/net/blob/master/net/crates/net/LICENSE-APACHE).
