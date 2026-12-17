---
title: "v0.48.0 — Comin' Under Fire"
description: "Release notes for Net v0.48.0 — Comin' Under Fire — what shipped, what changed, and what it means for compatibility."
---
# Net v0.48 — "Comin' Under Fire"

*Def Leppard, 1983. v0.48 fixes all but two of the 2026-11-14 bug audit's remaining High findings, and many of its Mediums: reliable stream sends, gang claims, MeshDB, replication, the event bus, MeshOS and the browser game stores. It also lets a node announce more capabilities than fit in one packet, turned on by default, brings capability sensing to every binding, adds declarative CortEX views, and builds the wire layer and the leaf for ESP32. Most of the mesh keeps working across 0.47 and 0.48. MeshDB queries and delegated MCP invokes do not, and gang claims need their replicas upgraded first.*

## What's in it

- **Capability announcements as signed entry parts**, on two new subprotocols, `0x0C05` (parts) and `0x0C06` (repair). **On by default.** A set larger than one packet is now announced. This is a transition release: it still sends the old one-packet announcement (`0x0C00`) beside the parts while the set fits, so 0.47 nodes keep discovering small sets.
- **A typed announce refusal** in every language. The Go/C code for a refused set changes from -128 to **-138**.
- **Discovery knows what it does not know yet.** Capability snapshots carry `complete`, and predicates evaluate three-valued.
- **Reliable sends and nRPC stream credit.** Seventeen Highs: one admission decision per send, credit on duplex calls, terminal latches, and stream ids that keep their sequence numbers across a reopen.
- **MeshDB.** Federated queries carry the caller's options, reads are bounded, and a silent peer times out. **This is a wire break**: 0.47 and 0.48 nodes cannot run MeshDB queries against each other.
- **Gang claims.** One owner per exclusive claim, and votes over a live quorum on a new subprotocol, `0x1200`.
- **Sensing** in Node, Python, Go and C, organization-wide sensing through a leader, granted sensing across organizations, and a coalesced watch.
- **Declarative CortEX views**: a custom read model described as data, in every binding. RedEX retention can now be swept from every binding.
- **Sessions.** A routed handshake needs a proof to replace a live session (NHS-02), and nothing installs a session after shutdown.
- **Replication.** A replica whose log diverged from its leader's is detected and quarantined.
- **Browser games.** Store, netcode, world and lobby fixes in `@net-mesh/browser`.
- **ESP32.** `net-mesh-wire` and the leaf build for ESP-IDF, with a smaller flash and heap footprint.
- **Rust 1.100.1** builds every release artifact.

The findings are recorded, one entry each, in `docs/internal/misc/BUG_AUDIT_2026_11_14.md`. The IDs below (MDB-09, NHS-02, …) are its entries. Every fix has a regression test.

---

## Capability announcements as parts

Until now a node's capability announcement was one signed JSON document in one packet, at most 8,088 bytes. On 0.47 a larger set was accepted locally and then dropped by every receiver. In 0.48 the one-packet form refuses it at announce time (DISC-01), and parts make it announceable. That bound fits about 186 public services, 36 tools, nine MCP-bridge tools or seven tools with an inline schema.

A capability set is now announced as **entries**: one per tool, service, model, metadata key and tag namespace, plus a `node` entry with the node's own fields (hardware, transport and NAT tags, the Noise key, RTC addresses, allow-lists, the owner certificate). Entries travel in **parts** of at most 1,232 bytes on `0x0C05`:

- **Every part is signed on its own** (Ed25519 over `"net.cap.part.v1"` and every byte but the hop count) and verified when it arrives. No part depends on another to be read or trusted.
- **Entries land as their parts arrive.** A half-arrived set is a node with fewer known capabilities, never a half-applied one. An entry larger than one part (a tool with a large schema) spans several and lands whole or not at all.
- **Changes are diffs.** A change of one tool is one part on each link. Removals are tombstones. After 64 diffs, or when tombstones pass a quarter of the live entries, the node starts a new era (a full emission).
- **Each peer gets what it lacks** of the node's own era, tracked per peer and per session. A peer that connects after the first broadcast, or reconnects on a new session, gets the whole era with the next change.
- **A keep-alive is one 121-byte refresh part**, not the whole set.
- **A lost part costs one re-request** (`Want` on `0x0C06`), answered by any node that holds it. A node keeps the parts it relays (64 MiB) to answer them and to bring a newly attached peer up to date.
- **Forwarding is cut-through**: a relay forwards a part the moment it verifies.
- **Tenants stay apart.** On an anchor, an origin's cached parts stay confined to the tenant it was seen under, across a new era.
- **Announcements do not use up a provisional session's streams.** A provisional session may open two receive streams; announcement streams (`0x0C00`, `0x0C05`, `0x0C06`) no longer count toward them, so an announce cannot crowd out the Subscribe or enrollment request that follows it. They are still refused at their gate, and the session's frame and byte limits still apply.
- Tags derived from positions (`software.tool.<i>.*`) are not sent; receivers derive them, numbering tools and models by id.

The wire format is in `net/crates/net/docs/SUBPROTOCOLS.md`, and pinned by golden vectors in `tests/cross_lang_wire/capability_part_*.json` (and the leaf's copies). The design and every deviation are in `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`, and the soak behind the defaults in `docs/internal/performance/CAPABILITY_ENTRY_PARTS_SOAK.md`.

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

### The transition

This release speaks both forms:

- **Receiving:** a 0.48 node accepts `0x0C00` and parts. Once it has verified a part from an origin, it ignores that origin's `0x0C00` announcements (but still forwards them, for older nodes downstream).
- **Sending (the default):** parts first, then the whole-set `0x0C00` copy **only while the set fits one packet**. A set that does not fit goes out as parts alone (`capability_part_stats().legacy_suppressed` counts it).
- **What a 0.47 node sees** of a 0.48 node: its small sets, as today, and the identity pin that channel authorization depends on. It does not see a set that needs more than one packet; no 0.47 node could before either.
- **The whole-set copy numbers tools and models by id** (`software.tool.<i>.*` in tool-id order), so it agrees with what parts receivers derive. The order used to follow the tool registry's, which was arbitrary.
- **`MeshNodeConfig::with_capability_parts(false)`** (and its mirrors below) turns emission back to the one-packet form: one `0x0C00` packet, refused when it does not fit. Receiving parts does not depend on it.

**The next breaking release (slice 10 of the plan) removes `0x0C00`**: its emission, its ingest, the three legacy golden vectors, the one-packet check, and `capability_parts` itself, which will then have no "off".

### The typed announce refusal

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

### `complete` and three-valued predicates

A node announcing as parts is visible entry by entry, so a receiver can know part of a peer. Positive queries are safe, since a missing entry can only make a match fail. A negated one is not: `Not(MetadataEquals("decommissioning", "true"))` would match a peer whose `decommissioning` entry simply has not arrived.

- **`complete`** on capability snapshots: `false` while a peer that announces as parts has parts missing, or has entries this node refused (over a local budget, unreadable here, a reserved key): what it asserts for them is not known here. New snapshot APIs carry it: core `MeshNode::capability_snapshot` / `find_capability_snapshots`; SDK `Mesh::capabilities_of` / `find_capabilities`; Node `capabilitiesOf` / `findCapabilities`; Python `capabilities_of` / `find_capabilities`; C/Go `net_mesh_capabilities_of` / `net_mesh_find_capabilities` (`CapabilitiesOf` / `FindCapabilities`). No existing result type changed.
- **Three-valued evaluation** (`Truth`: true / false / unknown) in Rust (`Predicate::evaluate_partial`), TypeScript (`evaluatePredicatePartial`) and Python (`evaluate_predicate_partial`), pinned by `tests/cross_lang_capability/predicate_eval_partial.json`. On an incomplete peer a miss is `unknown`, and only `true` matches. MeshDB capability scans and placement apply it.
- **A peer is not a query candidate until its `node` entry has landed**, so the permissive defaults of a missing allow-list or scope tag never admit it.

### In the browser package and the leaf

- **The `announcement` event decodes.** The leaf emits it nested (`{"type":"announcement","announcement":{…}}`) and the decoder read every field from the top level, so every field was empty. It now carries `entityId`, `noisePubkey`, `version`, `complete`, `tools` and `metadata`.
- **Two new events**: `capability_entry` (one entry of a node added, changed or removed) and `capability_complete`.
- **`NodeDescriptor`** gains `complete`, `tools` and `metadata`.
- **`announce` sends parts** (and the whole-set copy while it fits one packet), so a leader tab's union is no longer refused over one packet; a follower joining is one diff. It is still refused, with `AnnouncementTooLarge` (message changed), past the native entry and per-origin budgets.
- The leaf receives parts with its own budgets (table above), answers re-requests for its own parts, and repairs what it misses.

### Configuring parts

The setting mirrors the core default everywhere; leave it unset to take it:

- Rust: `MeshNodeConfig::with_capability_parts(bool)`, `MeshBuilder::capability_parts(bool)`.
- Node / TypeScript: `capabilityParts?: boolean`.
- Python: `NetMesh(..., capability_parts=...)`, `net_sdk.MeshNode(..., capability_parts=...)`.
- Go / C: `MeshConfig.CapabilityParts *bool` / config key `capability_parts`.

New diagnostics: `MeshNode::capability_part_stats()` (parts received, verified, forwarded, repaired, budget drops, cache and store size, …) and `capability_entry_count(origin)`.

### Other discovery fixes

- **Blob heat advertises at most 4 KiB of heat tags** (DISC-01): the hottest that fit, instead of up to 256 (about 20 KB, which no peer could receive).
- **Fold discovery honours `with_min_context` and `require_modality`** (DISC-02), as the direct matcher always did. Fold-backed queries that set them now return fewer nodes.
- **Held announcements.** An expired held announcement yields to a lower version whose signed timestamp is newer, and expired ones are pruned (DISC-03). Direct announcement dedup is per session, so an origin restarted on a new session is processed again (DISC-04).
- **Tool dependency strings with commas round-trip** (SCODE-01). Lists without `\` or `,` keep the old wire form.
- **Hardware filters match the decoded projection** (SCODE-02/03): duplicate scalars resolve as the projection does, and `with_gpu_vendor(Unknown)` and colon-separated vendor tags now match.

---

## Sensing

Capability sensing (`docs/SENSING.md`) ranks the providers of a capability by live readiness. It stays off by default (`MeshBuilder::enable_sensing`).

- **Every binding.** Node and Python get a value-backed provider, the watch, the error classes and sensed nRPC, and so do the pure TypeScript and Python SDKs. Go and C get sensing through a new header, `include/net_sensing.h`. Rust owns the error classification (`SensingError::kind` / `is_terminal` / `to_wire`), pinned across languages by the `cross_lang_sensing` fixture.
- **Sensed calls and placement.** `call_service_sensed` (typed and streaming) in the core and the SDK, and sensed compute placement. Sensing orders candidates that are already authorized: viable providers first, not-ready ones last, none removed.
- **Organizations.** A member can register interest in "any authorized member serving capability C" with the scope's sensing leader, which resolves it against its own discovery, senses the providers and fans the signed proofs back (`MeshNode::register_org_capability_interest`). The provider leg now also admits the `AnyAuthorized` selector and `Nodes(ids)` that contains the target.
- **A coalesced watch.** `SensingQuery::coalesced(Coalesced::Best | Coalesced::Top(k))` observes through the organization's elected sensing leader instead of sensing every provider directly. `Top(0)`, `Top(>32)` and a missing leader are refused (`unsatisfiable_coalescing`, `no_sensing_leader`), never silently turned into an exact watch. In C it is `net_sensing_watch_coalesced`.
- **Granted sensing across organizations.** A new grant right, `SENSE`, which requires INVOKE and DISCOVER (`net-mesh org grant-capability --sense`). An `OrgClient` holding such a grant senses the other organization's providers. Refusals are counted in `org_granted_refused`.
- **Load spreading under `org.call`.** A call now spreads across the authorized, directly reachable providers by power of two choices, using a signal that needs no sensing: this node's outstanding org calls per provider. A flat signal keeps the previous choice exactly.
- A watch on a capability name longer than 1,024 bytes is refused with `CapabilityTooLong`.

Also fixed: an elapsed sensing deadline is applied before a beat (SENSE-01); sequences never restart at zero after counter eviction (SENSE-02); a rendezvous replacement keeps a consumer's remaining lifetime, and the leader's own row lives as long as its longest-lived consumer (SENSE-03, SENSE-05).

---

## CortEX views and RedEX retention

- **Declarative views.** A view is a keyed read model over a channel of JSON events, described as data instead of written as a fold. The fold runs in the Rust core, so TypeScript, Python, Go and C get the same thing Rust does; before, a custom read model meant implementing `RedexFold` in Rust. A view has eight reducers (`last`, `first`, `count`, `sum`, `min`, `max`, `append`, `set`), a predicate grammar for `delete_when`, composite keys, `get` / `list` / `watch` / `stats`, and snapshot and restore. Bad events are skipped and counted. In C it is 19 `net_view_*` functions. Design: `docs/internal/plans/CUSTOM_FOLD_BINDINGS_PLAN.md`.
- **The Rust SDK re-exports `CortexAdapter` and `RedexFold`** from `net_sdk::cortex`, so a custom fold no longer needs the core crate.
- **Retention sweeps in every binding.** Node, Python, Go and C could set retention caps on a RedEX file but had no call to apply them, and retention does not run on append, so on an unreplicated channel the caps were never enforced. `sweep_retention` on the file and the manager now applies them (C: `net_redex_file_sweep_retention`, `net_redex_sweep_retention`). The core's new `try_sweep_retention` reports a failed disk compaction and evicts nothing, so the next sweep retries.
- **Python `netdb_cm`** passes `NetDb.open`'s real arguments; every call used to raise `TypeError`.

**Durability fixes** (PERSIST-01 to 08, CTX-01 to 04, WFLOW-01, STATE-01/03):

- RedEX recovery publishes what it recovered before any append, a lost `ts` sidecar no longer deletes a generation, and compaction keeps the sequence watermark. Opening a committed generation whose index is missing while its data holds events fails instead of starting empty.
- An append re-checks `closed` under the lock, and closing a file makes a reopen wait.
- CortEX catch-up is checked for continuity.
- **Dropping the last handle of a CortEX adapter closes it** and ends its watch streams. `WorkflowAdapter::close` is new.
- A trigger armed after a task that fails waits for the retry instead of being dropped. A workflow snapshot restored into a fresh log no longer skips that log's first writes. A Tasks or Memories restore of a corrupt snapshot leaves the store as it was.

---

## Streams and nRPC

**Reliable send admission** (WIRE-01 to 12, RPC-01 to 08; design in `docs/internal/plans/RELIABLE_SEND_ADMISSION_DESIGN.md`). Each send's sequences, byte credit, retransmit slots and reliability are decided under one lock, and a dropped send settles every position it held. Publish and the batch producers go through the same admission. What changes for a caller:

- **A reliable publish is refused as backpressure when the retransmit window is full.** It used to evict the oldest unacknowledged packet.
- **Client-streaming and duplex uploads wait out that refusal**, as streamed replies already did. The opening request, each chunk and the end-of-upload frame are retried until the window refills. The wait ends when the call's deadline passes (`RpcError::Timeout`) or the call gets its terminal, and after 30 seconds at most. A `send` dropped while it waits sends nothing and gives back its flow-control credit. Flow-control grants wait out the refusal the same way, in both directions: the caller's response-credit grants for server-streaming and duplex replies, and the server's upload grants. A refused grant used to be dropped, and the call stalled until its deadline. A grant still waiting when its call ends is not sent.
- **A reliable stream send counts its reservation against the congestion window.** A call larger than the remaining room is refused as `Backpressure` until acknowledgements free it.
- **A fire-and-forget send on a promoted stream is sent reliable.**
- **A failed send half stays failed.** A send half that is exhausted, abandoned or closed undrained refuses sends with `StreamError::Failed`, and `open_stream` fails, until the session is replaced. The new terminal sink, `Mesh::on_stream_terminal` in the SDK (`MeshNode::register_stream_terminal` in the core), reports it.
- **A reopened stream id continues its sequence numbers** instead of restarting at 0.
- **Duplex calls.** The receive half grants response credit as chunks are consumed. Upload sends are refused once the call has its terminal, and a credit wait is bounded by the call's deadline. Public duplex calls run under one deadline and cancellation lifetime.
- A reliable stream with a zero byte window still acknowledges.

**Cancellation** (CANCEL-01 to 03). A unary call whose cancel token is already cancelled returns `Cancelled` without publishing its request, and a cancel during setup ends the call at once. Registered tokens are released on every exit. A hedged call treats the caller's token as a cancel for the whole hedge (new `MeshNode::cancelled`).

**Size limits.** The mesh refuses any subprotocol payload above the single-packet limit with an error. A routed send of an event too large for a routed packet returns `AdapterError::Fatal`; it used to be sent and lost (RENV-01). MeshDB result batches, replication sync responses (new `EventTooLarge` NACK) and migration cutover events are bounded by their encoded size.

Also fixed: a stream's fairness weight survives idle queue cleanup (WIRE-13); nRPC `LowestLatency` and `filter_unhealthy` read real proximity data (SEL-01); path selection falls back to a worse path that keeps delivering (SEL-02); a full pingwave dedup cache reclaims expired entries (SEL-03); a circuit breaker ignores a probe from before a `reset()` (RESIL-01); the Rust SDK refuses a blob manifest chunk whose length differs from its declared size (SDKX-01); reinstalling the blob-transfer engine keeps fetches in flight (FABI-01).

---

## Sessions, handshakes and NAT

**NHS-02.** Under Noise NKpsk0 the responder never learns the initiator's static key, so anyone holding the mesh PSK who claimed a peer's node id could replace that peer's session once it went quiet. A routed handshake now proves it holds the incumbent session (a MAC under a key derived from that session) to replace it. An unproven one cannot replace a live session:

- **If the old session's peer runs 0.48**, the old session is probed on a new control subprotocol, `0x0A03`. If anything authenticated arrives within 1.5 s, the new handshake is refused; otherwise it is installed, so a restarted peer gets back in on its first attempt.
- **If it runs an older version**, the new handshake waits until the old session has been silent for the liveness window (15 s by default). An older node's own direct-path upgrade waits the same way.
- `connect_via` to a destination that never answers fails after about 20 s instead of 15 s.
- msg2 follows the route its own handshake installed, so a peer that restarted on a new port gets in on its first attempt.

Older nodes ignore every new byte.

**Shutdown (NHS-05, FABI-02).** No session is installed after shutdown on any path. `connect`, `accept` and `connect_via` return `AdapterError::Connection` instead, and the direct-path upgrade returns that error instead of `Ok(false)`. `try_start` on a node that is shut down, or shutting down, returns the new `StartRefused::ShutDown` (C: `NET_ERR_MESH_START_REFUSED`).

**Sessions** (NHS-04, NHS-06, PART-02 to 08). A failed routed attempt no longer removes a successor's pending handshake. Builds without `webrtc` retire a displaced session's receive lifetime. A delayed heartbeat from an old session can no longer re-stamp the failure detector, and RTC eviction removes the evicted incarnation's record. Mass-failure mode clears on an empty verdict, and the recovery queue holds one entry per node.

**NAT and relays** (NAT-01 to 14):

- UPnP renewal keeps its external port, NAT-PMP renewal reports the current WAN IP, and a sub-second NAT-PMP TTL is refused instead of being sent as a delete.
- Port mapping maps the socket's bound port and bound interface. **A loopback, link-local or IPv6 bind no longer maps anything.**
- Relay registration recovers over the TCP tunnel when UDP loses REGISTER, and cancelling a relay ends its tunnels.
- `probe_reflex` on a peer that is not a direct UDP adjacency returns `PeerNotReachable` at once, instead of timing out.
- The enrollment TCP mapping renews within half its granted lease.

**RTC** (NRTC-01 to 05). An Offer that never reached the engine releases its reservation, idle signalling rows are pruned, and the busy gate ignores control streams. `offer_direct_path` returns an error when the peer's dialog budget is full, before anything is allocated or sent.

**Anchors** (ANCHOR-02, ANCHOR-05). A peer introduced through a tenanted RTC session inherits that tenant. A rate-limited request creates no open game.

---

## MeshDB

**MDB-09: federated options on the wire.** A federated query dropped the caller's `ExecuteOptions`, so a `bypass_cache` read still hit, and filled, a remote server's cache. `MeshDbRequest::Execute` now carries them (`Execute { call_id, plan, options }`), and the server runs the plan with them. The caller's `cache_policy` governs what the server caches for that call.

MeshDB had no wire version, and postcard ignores trailing bytes, so an older server would have dropped the new field without notice. **Every MeshDB frame now starts with `MESHDB_WIRE_VERSION` (2)**, and decode refuses another version and trailing bytes. A 0.48 server answers a version-1 request with an error. A 0.47 node drops version-2 frames, so a 0.48 caller waits out the response timeout. **0.47 and 0.48 nodes cannot run federated MeshDB queries against each other.**

**MDB-10: bounded reads.** A local query reads through a visitor (`ChainReader::for_each_in_range`, replacing `read_range`) and charges every row it keeps against a per-query 256 MiB budget (`executor::READ_MEMORY_BYTES`). A query over it fails with `QueryBudgetExceeded { MaxBytesScanned }` instead of materializing the range. Aggregates fold straight from the reader. Grouped count, sum and average charge each group's state against `AGGREGATE_MEMORY_BYTES` (256 MiB), as the exact aggregates do. Min/max, percentile and distinct no longer fail on input size alone.

Other MeshDB changes:

- **Federated timeouts.** A federated query waits at most 30 s (`DEFAULT_RESPONSE_TIMEOUT`, `with_response_timeout`) for a node's first response, then tries the next target. A stream that goes silent that long ends with `ExecutorError`. Before, a silent node held the query forever.
- **Cache.** `cache_policy` is also the request's freshness bound: a `TimeBound { ttl }` call is not served a result older than `ttl`. A cache insert over a live entry keeps the newer rows and the later expiry, and an already expired entry is not stored, so a stream of zero-TTL requests can no longer keep a plan uncached.
- **Joins.** A row with a missing or `null` join field never matches; under an outer join it appears unmatched on its preserved side. Before, outer joins dropped some of these rows, and `null` keys matched each other.
- **Filters.** Payload fields named `origin` or `seq` are no longer exposed to Filter predicates; those names always mean the envelope's.
- **Plans from the wire** are checked (`ExecutionPlan::check_executable`). A plan grouped by a payload field used to panic the server.
- Each atomic remote request gets its own call id (MDB-01), and a full response inbox fails the call instead of returning a truncated result (MDB-03).
- **Bindings.** An oversized cache TTL is an argument error (Python `ValueError`, Node error, Go `invalid_arg`) instead of a panic.

---

## Gang scheduling

**One owner per exclusive claim** (GANG-01, 04 to 08, 10; plan in `docs/internal/plans/GANG_CLAIM_GUARD_PLAN.md`). A `ClaimGuard` owns a held claim. `run(step)` renews it while the step runs and drops the step the moment the claim is lost. `release()` frees it, and so does dropping the guard, so a cancelled step no longer strands the island until the TTL. `acquire_step` releases the claim when the start cannot be recorded, and returns `Running` only once the task reads `Running`.

**Votes over a live quorum.** Each `MeshNode` is a replica voting against its own fold, over a new subprotocol, `0x1200`. Before, the "replicas" were fences inside the proposer's own process. A replica holds one proposal per island per term and checks the proposer's signed reservation before it votes. Renewal goes through the majority too: an owner cut off from it stops within 12 s, inside the 30 s lease. **A claim needs a live majority of the island's replicas running 0.48.** A partly older set refuses every claim (`NoQuorum`), and a freshly started replica abstains for one lease (30 s).

Also: an error claiming a later island releases the islands already won (GANG-12). A deadline bounds retries, not success: a past deadline still gets one attempt (GANG-13). `DaemonRegistry::report_crashed` emits `DaemonLifecycleEvent::Crashed` for a supervisor that decides a daemon is dead; a process error alone is still not a crash (GANG-11). A reservation lasts until its deadline (GANG-01), lifecycle events reach the task (GANG-02), and a crashed exclusive task keeps its claim until its failure is recorded (GANG-03).

---

## Replication

**REPL-07: divergent logs are detected and quarantined.** Every `RedexFile` keeps a rolling chain digest over its entries. Sync requests and responses carry it, and a mismatch, or a replica holding entries past the leader's tail, is answered with a new `SyncNack` code, `Diverged` (6). **The diverged replica goes `Idle` and stays out** (`CoordinatorError::Quarantined`) until an operator rebuilds the log and calls `ReplicationCoordinator::clear_divergence`. It is visible as `dataforts_replication_divergence_detected_total` and `ReplicationChannelStatus::diverged`. Each replica sends one extra `SyncRequest` per leader or role change. The new fields are optional trailers that older peers ignore. A persistent file whose prefix was evicted before this release has no anchor, so it cannot be checked until it is rebuilt.

Also fixed:

- A replica whose sync failed advertises only the tail that is durable (REPL-08).
- A single event larger than its class can ever grant ships at Foreground cost instead of being refused forever (REPL-02).
- The mesh holds a set of replication routers, and a frame goes to the one that owns its channel (REPL-04): new `add_replication_inbound_router` / `remove_replication_inbound_router`; `set_replication_inbound_router` replaces them all.
- Observer events owed by a failed advertisement are delivered by the next one (REPL-03). A fresh replica recovers from a leader with nothing retained (REPL-05), and a replica times out into discovery after a NotLeader NACK (REPL-09).
- Partition cleanup checks that its verdict still applies (PART-01).

---

## Event bus, adapters and ingest

- **Shutdown is owned** (BUS-01 to 05). `EventBus` shutdown runs as its own task: cancelling a caller no longer stops it, and every caller gets the same outcome. A failed or timed-out adapter flush during shutdown is now returned as an error. `is_shutdown_completed()` means the teardown finished, whatever its outcome. A push that lands on a removed shard is re-routed, or reports `Unrouted`.
- `flush` counts only accepted events; new stat `events_lost_after_ingest` (ING-01).
- **Ordered polls.** Timestamp-ordered paging merges shards without reordering one, and an ordered poll can return fewer than `limit` events with `has_more` set (POLL-01, POLL-02). Over a consume-once adapter (`NetAdapter`, `MeshNode`) a poll no longer drops events it fetched, and its page can exceed `limit` by up to one less than the number of shards.
- **JetStream.** Publishes are windowed, a stored `r: null` event is delivered (it was Fatal), and a corrupt record at the head of a poll is an error. **An existing stream that contradicts the configuration** (memory storage, other subjects, direct get off, other retention, a shorter duplicate window, fewer replicas, a tighter limit) **is refused (Fatal)** instead of used. Transient lookup and create failures are retried, and `request_timeout` reaches publish acks.
- **Redis.** `pool_size` opens that many connections (default one, as it always behaved; above 256 is refused), and `connect_timeout` and `command_timeout` apply to each connection. A batch stays one atomic MULTI/EXEC, so `pipeline_size` now defaults to `BatchConfig::MAX_BATCH_SIZE_LIMIT`, and a bus whose `batch.max_size` exceeds it is refused at configuration.
- **Ingest auto-scaling** honours `ScalingPolicy::scale_down_delay` (default 10 s). Flush latency is now measured (`avg_flush_latency_us`, `flush_busy_ratio`), and only a shard whose worker is busy flushing at least half the time counts as overloaded by it.
- `ChannelConfig::max_rate_pps` is enforced on publish: over the limit is `AdapterError::Backpressure`, and `Some(0)` refuses every publish (CPOL-03).

---

## MeshOS, compute groups and the aggregator

- **Maintenance.** `enter_maintenance(node, None)` is bounded by `MaintenanceConfig::default_drain_deadline` (10 minutes); a drain that cannot finish in time moves to `DrainFailed`. No daemon is started while the node is entering maintenance, in maintenance or in a failed drain.
- **The executor.** Deferred actions still waiting at shutdown are recorded as cancelled, and one whose desired intent has flipped is dropped as superseded. Avoid, backoff and rebalance suppression is committed only when the executor takes the action. Backpressure edges reach daemons. A timed-out MeshOS shutdown aborts its tasks instead of detaching them, and a freeze keeps accepted ICE force operations for the thaw.
- `MeshOsSnapshot::peers` no longer contains the local node.
- **Compute groups** (CGRP-01 to 08). Standbys replay from a group-local log of inputs, and a promotion whose replay fails is never published (new `GroupError::ReplayFailed`, `replay-failed` in the bindings). A restored standby continues one logical identity. A replacement goes to a spare node when there is one. Shrinking a group unsubscribes the node from channels only the removed members held, from Go and Python too.
- **Migration.** A target activates only after the source's final events arrive, a refused `TakeSnapshot` gets a `MigrationFailed` reply, and one participant's failure reaches the other. The new `final_through` field is an optional trailer older peers ignore. Retries are owned across clones of a migration handle (MIG-02 to 04).
- **The aggregator.** A publish error no longer loses earlier summaries, and a partly delivered summary is republished until every subscriber has it. `AggregatorDaemon::new` refuses `Visibility::Exported` with the new `AggregatorError::ExportedVisibilityUnsupported`. The `net-aggregator-daemon` config refuses at load a group with empty or duplicate `fold_kinds`, two templates with one name, and an audience reachable only through an overridden rule.

---

## Policy, payments, A2A, MCP and the deck

- **Safety envelope** (POL-02 to 07). An expired kill no longer deadlocks its own thread. `update_envelope` now sets the kill switch (`enabled: false` resets a kill, including one made with `kill()`), and audit settings follow it. A claim over `max_time_ms` is refused.
- **Placement.** The default `inference` intent matches indexed `software.model.<i>.*` tags, through the new `RequiredCapability::AxisKeyFamily` (POL-11). A predicate wire table that would expand past its budget is refused (POL-01). Greedy holds its manager weakly and releases its blob references when disabled or dropped, and colocation under `StrictRequired` requires every declared target (PLMT-01, 03, 04, 07).
- **Org calls** (OLB-01). A provider counts as directly reachable only with a live session, a routed end-to-end session included. A retained pin alone no longer selects it.
- **Payments.** A payment-store transaction holds its lock until its save lands. An ambiguous settlement keeps the provider's record. An HTTP approval is claimed by one attempt. A superseded settlement attempt can no longer release or complete its successor's claim. The billing log repairs a torn last record before appending, and on Windows it is append-only.
- **A2A.** An acknowledged cancel wins over a late result and ends a configured admission. A decision's capacity hold is released on every exit. A journal read failure is an error, not "no such task".
- **Delegated MCP invokes (DELEGATION-01).** The per-invoke challenge is now `net-mcp-invoke-v2`, which binds the intended provider's node id, so a signature made for one provider does not verify at another. **A v1 envelope is refused (`BadSignature`)**; callers and providers must run the same version.
- **MCP.** An at-most-once invoke never fails over when its outcome is unknown (MCP-01). Withdrawing or dropping a `PublicationHandle` shuts down the wrapped stdio server, and a request after the server's output ended fails at once. An `integer` property accepts any whole JSON number (`1.0`, `1e3`). `InMemorySecretBackend` refuses control characters and oversized values.
- **Deck.** ICE commits are signed and audited with the operator, and a confirmation commits the exact proposal it previewed; a stale one is refused. After the MeshOS loop exits, deck streams run on their ceiling instead of continuously.
- **Enrollment.** Durable state is checked for integrity, not current validity (`TokenChain::verify_integrity`), and an issuance stamped before its claim is refused (`LedgerError::ClockBehind`).

---

## Blobs, CLI and TLS

- **Blobs** (BLOB-01 to 11). The two peers of a pair draw transfer ids from separate halves of the id space. GC keeps a chunk locked until it is deleted. Cache eviction closes only the files it created. A dropped fetch releases its pending transfer. `fetch_dir` refuses a directory manifest over 64 MiB, and so does `net_dir_manifest_read` (`NET_ERR_DIR_INVALID_MANIFEST`).
- **The CLI.** Concurrent updates to `channels.json` are serialised (CLI-01). `--no-color` also strips ANSI from diagnostics on stderr. `anchor serve --acme-directory` orders its certificate for the `--url` host alone, and refuses (exit 2) a `--url` that is not `https://` or whose host is empty, an IP literal or ends in a dot. Channel links: a leave waits for an in-flight subscribe, and expiry refreshes while the publisher is unreachable.
- **ACME.** An order fails after 10 minutes (TLS-03). A dropped `serve_bootstrap` stops its challenge listeners and renewal task.
- **`net-mesh typegen`.** `diff` counts a removed tool as BREAKING (`--exit-code` exits 14), and reports `additionalProperties` changes. Generated TypeScript and Python now mean what the schema says: array-of-enum and composed types, colliding `$def` names (now `{Prefix}Input{Name}` / `{Prefix}Output{Name}`), Python field names that Pydantic rejected (`_id` is now `id`, `3d` is `field_3d`, `json` is `json_`), and an explicit `None` sent as `null`. Regenerate, and check the names your code uses.

---

## The browser package

The `@net-mesh/browser` changes are listed in full in its `CHANGELOG.md`.

**Stores** (STORE-03 to 14):

- **A closed host refuses writes.** From `close()` on, `setState`, `setEntities` and `setEntity` throw `StoreError` `closed`. Code that writes during teardown (a world region's `storeRegion` commit, a lease-renewal timer) has to stop before it closes the host.
- **A replica whose sends fail reports it.** It keeps its last state but reports `{ phase: 'reconnecting', stale: true }`, drops inputs as `not-ready`, and asks for a fresh view after 10 seconds. Before, a host that vanished left the replica `ready` for good.
- **Inputs coalesce per name.** A burst of a hundred `input()` calls costs two sends. `replaced` now means an unsent value was dropped.
- An action refused for `capacity` is no longer sent. An `async` handler is refused. One dead replica no longer silences the others. A host closes a peer's reply stream with its last handle. A failed `hostStore` frees its name.

**Netcode, worlds and lobbies:**

- **`joinWorld` announces the player**, which replaces the node's tags: pass the others in `tags`, or `announce: false` if the page manages its own announcement.
- `reoffer` is bounded by the destination's decision retention, `actionTiming` is validated (`RangeError`), and a `giveUpMs` above `MAX_ACTION_HORIZON_MS` is refused.
- Link frames name their destination region (`t`), forwarded actions carry the sender's retry horizon (`g`), JSON snapshots carry the host instance (`h`), and ghost frames state their cadence (`e`). Frames from older hosts are handled as before.
- A world region follows its host's restart, and two regions on one node can hand off to each other.
- A reloaded client renumbers its inputs and interest above what the host kept. A removed entity is no longer predicted. A `float32()` value past the float32 range goes as JSON instead of an infinity.
- Every `lobby.close()` waits for the teardown.
- The sharded-arena recipe re-sends path NPCs every `paths.refreshMs`, so a late player draws them. A game that copied the recipe should copy this too.

**The leaf:**

- `close()` fails every pending call, calls to directly connected peers included (`RpcError` of kind `session-lost`, `OrgSessionLostError`).
- Two identities on one origin keep their own leaders (LEAF-01).
- The last follower's Detach releases its channel memberships (LEAF-04).

---

## Bindings and SDKs

**TypeScript** (`@net-mesh/sdk`; full list in its `CHANGELOG.md`):

- **`RedexFile.sync()` and `close()` return `Promise<void>`**, and `persistStore`'s **`flush()` returns `Promise<boolean>`** and `close()` `Promise<void>`. They used to drop the promise, so awaiting them waited for nothing.
- **`EventStream.stop()` takes effect at once**, and `cursor` never moves past an event not yet yielded.
- **Predicates match Rust.** Value leaves match when any value under the key satisfies them. Numeric leaves refuse `0x`, `0o` and `0b` literals. Semver components compare exactly up to `u64::MAX`. `tagFromString` keeps an empty axis key or value as an axis tag.

**Python** (`net_sdk` and the `net` binding):

- `open_file_cm` raises a failed close.
- Async stream and call handles: `close()` wakes a pending operation, and `AsyncRpcStream.grant` works from the asyncio thread. Async handles keep their mesh's runtime alive.
- `ReplicaGroup.on_node_failure` and `ForkGroup.on_node_failure` return `list[int]`, not `bytes`.
- A custom `parse=` on a `TypedChannel` receives the published payload, without the `_value` envelope. Slotted event classes serialize their private slots and skip `__weakref__` / `__dict__`.
- `evaluate_predicate` and `tag_from_string` change as in TypeScript, and numeric values refuse non-ASCII digits. `validate_capabilities` refuses a number with a trailing newline.
- Closing an idle watch iterator releases its core watch, in Node too.

**Go:**

- `Stats.BatchesDispatched` is spelled correctly. The old field, `BatchesDispathed`, is kept as a deprecated alias.
- Streaming and duplex handlers keep `AppError` statuses, and typed streaming decode failures are `NrpcTypedBadRequest`.
- `ServeOptions.HandlerTimeout` rounds up to whole milliseconds; a sub-millisecond timeout used to select the 60 s default.
- A split duplex call keeps context cancellation. Streams can still be woken after their `MeshRpc` or `OrgClient` closes, and org streams wake a parked `Recv` on close.
- `RpcStream.Recv` reports the caller's context error only when the context ended the call. `WatchTools` no longer aborts the host process.
- Daemon callbacks may call back into the library instead of aborting the process (GOFFI-01).

---

## Hermes

- Local-tool publication now actually publishes the host's tools, through Hermes's registry API (HERMES-03). Local tools run on a bounded set of daemon threads, so a hung tool cannot hold up the host's exit.
- A failed promotion of an approved pin is retried, stopping a service removes the tools it registered, and a stop before the worker starts still stops it (HERMES-05, 06, 07).
- The plugin's services live for the Hermes process (HERMES-01): `plugin.yaml` hooks `on_session_start` instead of `on_session_end`.

---

## ESP32

`net-mesh-wire` and the leaf now build for ESP-IDF (`riscv32imac-esp-espidf`, with `-Zbuild-std`). Native and wasm builds behave as before.

- On ESP-IDF the wire layer uses pure-Rust `snow` and `chacha20poly1305`, as the browser does.
- The chips have only 32-bit atomics, so `AtomicU64` there is a `std::sync::Mutex<u64>`: a FreeRTOS mutex that blocks and inherits priority, instead of a spinning fallback. The application provides nothing.
- New leaf features: `embedded` bundles `compact-collections` (tables that a remote peer cannot grow cheaply become `Vec`-backed; peer-growable tables stay hashed) and `compact-buffers` (smaller packet buffers, one pre-warmed builder per session). `precomputed-tables` is on by default; turning it off drops the curve25519 tables. Measured: about 60 KiB less flash and about 8× less heap per session.

Nothing has run on hardware yet, and Xtensa targets need a non-stock compiler.

---

## Smaller changes

- **Rust 1.100.1.** `rust-toolchain.toml` and CI move from 1.100.0.
- `async-nats` 0.53, behind the `jetstream` feature, fixes how the client decides to use TLS and which discovered servers it trusts.
- `rustls` 0.23.48 deprecates the `ring` provider; Net keeps using it, and switching to `aws-lc-rs` is a separate decision.
- Dependency updates: `windows-sys` 0.101, `notify` 9, `napi` 3.17, `napi-derive` 3.8, `socket2` 0.6.7, and the website's packages.
- The docs site shows guide snippets in every language that has the API, as tabs that follow the language picked in the dock. Several Rust, TypeScript and Go snippets that called functions that do not exist were corrected.

---

## Version bump

Everything published moves to **0.48.0**: every manifest and pin, the `net-mesh` Python bound (now `>=0.48.0,<0.49.0`), the skills' `net-version`, the Hermes integration pin and the lockfiles.

---

## Breaking changes

**Wire: upgrade these together**

- **MeshDB** (#1609): frames carry `MESHDB_WIRE_VERSION = 2` and `Execute { call_id, plan, options }`. 0.47 and 0.48 nodes refuse each other's frames, so mixed-version meshes cannot run MeshDB queries across versions.
- **Delegated MCP invokes** (#1506): the `net-mcp-invoke-v2` challenge; a v1 envelope is refused.
- **Gang claims** (#1586): votes travel on `0x1200`, and a claim needs a live majority of replicas on 0.48. `ReservationState` gains `Activated` and `Released` (appended, so older nodes still decode the states they know).
- **Subprotocol ids** (#1586): `0x1000`–`0x12FF` are core. Vendor and third-party ids start at `0x1300`.

Capability parts (#1615), the NHS-02 proof and probe (#1588), the REPL-07 digests (#1512), the migration `final_through` trailer (#1503) and the browser link-frame fields (#1503, #1602) are compatible with 0.47.

**Behaviour**

- Nodes announce as capability parts, and the whole-set copy renumbers tools and models by id (#1615). An announce is refused past the tag caps or the parts budgets (#1615), or over one packet with parts off (#1596).
- Blob heat advertises at most 4 KiB of tags; fold discovery applies `with_min_context` and `require_modality` (#1596).
- Reliable streams (#1511): a full retransmit window refuses a reliable publish; reservations count against the congestion window; a fire-and-forget send on a promoted stream goes reliable; a failed send half stays refused until the session is replaced; a reopened stream id keeps its sequence numbers; upload sends after the call's terminal are refused.
- A subprotocol payload above the single-packet limit is refused (#1503), and an event too large for a routed packet returns `AdapterError::Fatal` (#1597).
- An unproven routed handshake cannot replace a live session, and `connect_via` gives up after about 20 s (#1588). Nothing connects after shutdown (#1604), and `try_start` after shutdown is refused (#1599).
- A loopback, link-local or IPv6 bind no longer maps a port; `probe_reflex` on a routed peer fails at once (#1595). `offer_direct_path` fails on a full dialog budget (#1597).
- MeshDB (#1606, #1609): the 256 MiB read budget and grouped-aggregate charge, the 30 s federated response timeout, the cache insert rule and freshness bound, `null` join keys never matching, and envelope-only `origin` / `seq` in filters.
- A diverged replica is quarantined until `clear_divergence` (#1512).
- `EventBus` shutdown can return a flush error, and `is_shutdown_completed()` no longer means success (#1499).
- An existing JetStream stream that contradicts the configuration is refused; a Redis bus whose `batch.max_size` exceeds `pipeline_size` is refused (#1591).
- Dropping the last CortEX adapter handle closes the adapter (#1591).
- `ChannelConfig::max_rate_pps` is enforced; `update_envelope` sets the kill switch; `MeshOsSnapshot::peers` excludes the local node; an org-call provider needs a live session (#1590, #1608).
- `enter_maintenance` without a deadline is bounded by 10 minutes, and maintenance holds daemon starts (#1594).
- Ingest scale-down waits `scale_down_delay` (#1598).
- Opening a RedEX generation whose index is missing fails; an over-budget predicate table is refused (#1488).
- An ACME order fails after 10 minutes (#1503). `anchor serve --acme-directory` refuses a `--url` that is not `https://` with a DNS host (#1604).
- `joinWorld` announces the player and replaces the node's tags (#1503). A closed store host throws on writes, and a replica with failed sends goes `reconnecting` (#1603). The leaf's `close()` fails every pending call (#1582).
- Hermes publishes local tools, and its `plugin.yaml` hook moves to `on_session_start` (#1488, #1506).
- `net-mesh typegen` output and `diff` verdicts change (#1607).

**Errors**

- Go/C: a refused capability set returns -138, not -128 (#1615).
- The text of a refused announce changed in Rust, Node and Python. Python raises `CapabilityAnnounceRefused` (still a `RuntimeError`). The leaf's `AnnouncementTooLarge` message changed (#1615).
- An oversized MeshDB cache TTL is an argument error: Python `ValueError`, Go `invalid_arg` (#1599).
- `net_dir_manifest_read` refuses a manifest over 64 MiB (#1596).

**TypeScript and the browser**

- `RedexFile.sync()` / `close()` return `Promise<void>`; `persistStore`'s `flush()` returns `Promise<boolean>` and `close()` `Promise<void>` (#1488). In JavaScript, `if (saving.flush())` now tests a Promise, which is always truthy.
- `EventStream.stop()` is immediate, and a stream resumed from a mid-batch `cursor` re-delivers that batch (#1599).
- `evaluatePredicate` and `tagFromString` results change (#1605).
- Store `input()` dispositions, `send-failed` counting and async-handler refusals change (#1603). `reoffer`, `actionTiming` and `giveUpMs` are validated (#1503).
- The `announcement` event carries real values, and `NodeDescriptor` has three new fields (#1615).

**Python**

- `on_node_failure` returns `list[int]`; `TypedChannel` `parse=` callables receive the bare payload; slotted-class serialization changes (#1599).
- `open_file_cm` raises a failed close (#1488).
- `evaluate_predicate`, `tag_from_string` and `validate_capabilities` follow Rust (#1596, #1605).

**Go**

- `Stats.BatchesDispathed` is deprecated in favour of `BatchesDispatched` (#1585).

**Rust API**

- `SdkError::AnnounceRefused` replaces `SdkError::Adapter(String)` for a refused announce (#1615).
- MeshDB: `ChainReader::read_range` is replaced by `for_each_in_range`; `MeshDbRequest::Execute` has an `options` field; `MeshDbFrame::decode` returns `MeshDbFrameError`; `ResultCache` implementations must keep the new insert rule (#1609).
- Gang: `drive_capability_step`, `StepGate` and `release_step` are removed. `ClaimPipeline::claim` and `renew` are async; `ActiveClaim`'s fields are private; `GangClaimPipeline::new` takes a `QuorumTransport` and a `Reachability`; `commit_active` takes a `CommitRequest`; `SchedulerBridge::on_released` takes the released claim (#1586).
- `DelegationGate::new` takes the provider's node id, and `DelegationSigner::headers` the target node (#1506).
- `InMemorySecretBackend::set` and `with` return `Result`; `Shim::serve` takes `self` (#1604).
- `SignalBudget::note_outbound_dialog` returns `bool` (#1597).
- New fields break struct literals: `SyncRequest::prefix_digest`, `SyncResponse::prev_digest`, `TickInputs`, `ReplicationChannelStatus::diverged`, `ChannelMetrics::divergence_detected_total` (#1512).
- New variants break exhaustive matches: `SyncNackError::Diverged`, `ApplyError::Diverged`, `TransitionSignal::DivergenceDetected`, `CoordinatorError::Quarantined` (#1512); `ApplyError::SyncFailed` (#1503); `ReservationState::Activated` / `Released` and `ActiveCommitOutcome::NoQuorum`'s new field (#1586); `AggregatorError::ExportedVisibilityUnsupported` (#1598); `RequiredCapability::AxisKeyFamily` (#1590); `OrgSensingRejection::SelectorTargetMismatch` (#1456); `GroupError::ReplayFailed` (#1503).
- In the unpublished leaf crate, `IdentityVault`'s generation methods take a lock scope (#1582), and the curve25519 tables are behind the default `precomputed-tables` feature (#1610).

The C ABI only grows (`net_sensing.h`, `net_sensing_watch_coalesced`, the `net_view_*` functions, the retention sweeps, the capability snapshot calls), apart from the -138 return and the manifest bound above.

---

## How to upgrade

Bump to 0.48.0 and rebuild. Unlike 0.47, most of a mesh keeps working while it upgrades node by node. The exceptions:

- **MeshDB:** upgrade every node that runs or answers MeshDB queries at once. A 0.48 caller of a 0.47 node waits 30 s and moves on; a 0.47 caller of a 0.48 node gets an error.
- **Delegated MCP invokes:** upgrade callers and providers together.
- **Gang claims:** upgrade every replica of an island before its proposers, and expect a restarted replica to abstain for 30 s.
- **Capability parts: upgrade relays first.** A 0.47 node does not forward parts. A large set reaches only the 0.48 nodes connected to its origin through other 0.48 nodes, and a small set still reaches everyone through `0x0C00`. To stay on the one-packet form, set `capability_parts` to `false`.

Then, where it applies:

- **TypeScript:** `await` `RedexFile.sync()` / `close()` and `persistStore`'s `flush()` / `close()`. Write `if (await saving.flush())`, and a world handoff hook as `persist: async () => { await saving.flush(); }`.
- **Browser games:** stop writes before you close a store host. If a page manages its own announcement, pass `announce: false` to `joinWorld`, or pass its other tags in `tags`.
- **Go:** handle `ErrCapabilityRefused` (-138) where you handled `ErrCapability` for a refused announce, and read `BatchesDispatched`.
- **Code that matched refusal text:** match the kind (`announce_refusal_kind`, `announceRefusalKind`, `AnnounceRefusal::kind`).
- **Python:** treat `on_node_failure`'s result as a list of indices, and have custom `parse=` functions expect the bare payload.
- **Rust:** implement `ChainReader::for_each_in_range` for a custom chain reader; move gang workers to `acquire_step` and `ClaimGuard`; pass the provider's node id to `DelegationGate::new`; add arms for the new enum variants.
- **Vendor subprotocols** on `0x1000`–`0x12FF`: move to `0x1300` or above.
- **JetStream:** if the adapter refuses an existing stream, update the stream or the configuration to agree.
- **Redis:** keep `batch.max_size` at or below `pipeline_size`, and set `pool_size` if you relied on more than one connection.
- **CortEX:** keep an adapter handle for as long as you use the adapter.
- **MeshOS:** pass an explicit drain deadline to `enter_maintenance` if a drain may take longer than 10 minutes.
- **Channels:** check `max_rate_pps` on channels that publish faster than it allows.
- **Replication:** a replica quarantined for divergence needs its log rebuilt and `clear_divergence` called.
- **`net-mesh typegen`:** regenerate, and check renamed Python fields and `$def` types.
- **Operators:** expect a few more packets per announcement during the transition, and much less on every keep-alive of a large set. `capability_part_stats()` shows what the parts plane does. A relay holds at most 64 MiB of others' parts.

---

## Not in this release

- **Capability parts:** removing `0x0C00` (the next breaking release), org-scoped announcements as parts (an org-scoped envelope over its 6,144-byte cap is still dropped for that round), and a pingwave `capability_version` derived from the era and revision.
- **SUBP-05 and SUBP-09:** events delivered to a migration source after its snapshot can be lost at cutover. A design note is merged (`docs/internal/plans/SUBP05_MIGRATION_HANDOFF_DESIGN.md`); the code is not.
- **NHS-02's remainder:** a PSK holder can still claim a node id that has no session, and a replayed msg1 is admitted once its incumbent is silent or fails a probe.
- **REPL-07's automatic rebuild:** a quarantined replica is rebuilt by an operator.
- **The stream terminal sink in the bindings:** Node, Python and Go do not forward `on_stream_terminal` yet.
- **Audit findings still open:** the root cause of ANCHOR-01, NAT-06, RBUD-01, LEAF-03, 05, 06, 07 and 08 (browser-only), LBAT-02 and 03 (Linux-only), and the rest of the audit's Mediums and Lows. ORG-04, CONSENT-04 and MCP-11 are now documented policy rather than open questions.

---

Released 2026-12-16.

## License

See [LICENSE](https://github.com/ai-2070/net/blob/master/net/crates/net/LICENSE-APACHE).
