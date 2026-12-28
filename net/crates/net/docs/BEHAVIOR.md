# Behavior Plane

The semantic layer on top of transport. Nodes declare what they are, what they can do, and what they offer. Nine submodules provide capability discovery, API schemas, device autonomy rules, distributed tracing, load balancing, proximity-aware routing, and safety enforcement.

## Capability Announcements (CAP-ANN)

Nodes announce capabilities. Storage shape:

```rust
pub struct CapabilitySet {
    pub tags: HashSet<Tag>,
    pub metadata: BTreeMap<String, String>,
}
```

`Tag` is a typed enum over the four-axis ontology (`Hardware` / `Software` / `Devices` / `Dataforts`):

```rust
pub enum Tag {
    AxisPresent { axis: TaxonomyAxis, key: String },
    AxisValue   { axis: TaxonomyAxis, key: String, value: String, separator: AxisSeparator },
    Reserved    { prefix: String, body: String },   // scope:* / causal:* / fork-of:* / heat:*
    Legacy(String),                                  // pre-A.5 untyped strings
}
```

`HardwareCapabilities` / `SoftwareCapabilities` / `Vec<ModelCapability>` / `Vec<ToolCapability>` / `ResourceLimits` are *projections* of the tag set, lazily decoded via `caps.views()`. Encoding scheme: `hardware.cpu_cores=N` / `hardware.gpu` / `hardware.gpu.vram_gb=N` / `software.os=linux` / `software.model.0.id=...` / `hardware.limits.max_concurrent_requests=N`. Tool JSON-Schema strings (which can't safely round-trip through the tag wire format) live in `metadata` under `tool::<id>::input_schema` / `tool::<id>::output_schema`.

Wire format emits tags in sorted `Tag::to_string()` order — the `HashSet` keeps O(1) membership for in-memory lookups; the `serialize_with` hook flattens to a sorted `Vec` on the way out. Without this, two ends of a signed announcement round-trip would produce different bytes (HashSet iteration is process-local random) and the verifier would reject as `InvalidSignature`.

`CapabilityFilter` matches against a `CapabilitySet` — used by channel authorization, daemon placement, and API routing.

`CapabilityIndex` stores all known nodes' capabilities in a `DashMap` with secondary indexes for fast GPU/tool/tag queries.

**Benchmark:** Single tag filter in 10.5 ns, GPU check in 0.33 ns.

### On the wire: signed entry parts

A node's announcement is no longer one signed document in one packet. Since the transition release (`MeshNodeConfig::capability_parts`, **on by default**) the published set is split into **entries**, each one self-contained fact identified by `(kind, id)`:

| Kind | Id | Carries |
|---|---|---|
| `node` | `""` | the node's own fields: hardware, software, transport, NAT, `scope:` / `subnet:` / `group:` tags, `reflex_addr`, the Noise key, RTC addresses, allow-lists, the owner certificate |
| `service` | service name | `nrpc:<name>`, and for a described service its `contract` and schema `fingerprint` (see below) |
| `tool` | tool id | the whole `ToolCapability` and its `tool::<id>::*` metadata (schemas included, however large) |
| `model` | model id | the `ModelCapability` |
| `tags` | namespace | the tags of that namespace (`heat`, `causal`, `user`, …) |
| `meta` | metadata key | that metadata value |

Entries travel in **parts** on `0x0C05`, each at most 1,232 bytes and **signed on its own**, so it is verified as it arrives and no part depends on another; an entry larger than one part spans several and lands whole or not at all. An emission is an **era** (a full set, at start and at compaction); a change is a **revision** of the era, a diff of whole entries and tombstones; a keep-alive is one 121-byte **refresh** part. A lost part is re-requested by number on `0x0C06` from any node that holds it. A peer that was given something new gets a **beacon** of it 150 ms and 2 s later (one part of the latest revision), so a change that was lost whole is noticed and asked for within seconds, not at the next keep-alive. The format is in `SUBPROTOCOLS.md`, the design in `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`.

A receiver keeps the entries per origin (`behavior::capability_entry::EntryStore`) and installs their **union** as the origin's one fold entry, rebuilt at most every 50 ms, so every fold consumer — `find_nodes_by_filter`, `may_execute`, scoped queries, sensing, watchers — sees one `CapabilitySet` per origin, as before. Positional tags (`software.tool.<i>.*`, `software.model.<i>.*`) are not sent; the union derives them, numbering tools and models by id. An origin is not a query candidate until its `node` entry has landed.

**Described services.** A service announces its name alone unless it is described (`MeshNode::describe_service`, `behavior::service_descriptor`). A description declares up to four things: the JSON Schema of the request, the JSON Schema of the response, the codec, and a contract version. The two a caller selects on ride the `service` entry's body, `{"contract": …, "fingerprint": …}`, and a receiver derives the tags `nrpc-contract:<name>=<contract>` and `nrpc-schema:<name>=<fingerprint>` from them. The schemas and the codec are ordinary `meta` entries (`nrpc::<name>::input_schema`, `::output_schema`, `::codec`), so a receiver too small to hold a schema still holds the service entry. An undescribed service's body is `{}`, exactly as before, and a receiver that predates the fields ignores them and still sees the service. In the whole-set format the same tags and metadata keys are carried verbatim. The fingerprint is BLAKE3 over the canonical JSON of the codec and both schemas, truncated to 16 bytes; the contract is not part of it. A description is the origin's claim: receivers check its shape and limits (a schema is at most 64 KiB), nothing checks a call against it. Only publicly served services announce one; an organization-scoped `service` entry is accepted only with the body `{}`.

**Completeness.** Entries land as their parts arrive, so a receiver can know part of an origin. `capability_bridge::capability_set_completeness` (and the `complete` flag of the capability snapshots every SDK exposes: `capabilities_of` / `find_capabilities`) is `false` while an origin's era is not whole, or while this node has refused one of its entries (over a local budget, a body it cannot read, a reserved key): what the origin asserts for that entry is not known here. Such a refusal also drops the version the refused one supersedes; it stands until the entry is accepted, removed (tombstone, era sweep, expiry) or superseded. Predicates evaluate three-valued on such an origin (`Predicate::evaluate_partial` → `Truth`): a leaf that fails is `Unknown`, `Not(Unknown)` is `Unknown`, and only `True` matches, so `Not(MetadataEquals("decommissioning", "true"))` cannot match a peer whose `decommissioning` entry has not arrived. MeshDB capability scans and placement apply it.

**The transition.** A node still accepts the whole-set `0x0C00` announcement, and still sends it beside the parts while the set fits one packet, so nodes that predate parts keep discovering — and pinning — it. Once a node has verified a part from an origin it ignores that origin's `0x0C00`. With `capability_parts` off, a node announces only `0x0C00`, refused when it does not fit one packet (`AnnounceRefusal::OverOnePacket`). The next breaking release removes `0x0C00`.

**Refusals.** An announce is refused, with nothing changed, as `AdapterError::AnnounceRefused(AnnounceRefusal)`: over the tag caps (`too_many_tags`, `tag_too_long`), the blob-heat cap, and with parts on, a set that cannot be split into entries and does not fit one packet either (`not_entries`, a metadata key over 255 bytes; a set that fits one packet goes out as the whole-set copy alone, during the transition), one entry larger than a native receiver buffers (`entry_too_large`, 1 MiB), or entries over a receiver's per-origin budget (`over_origin_budget`, 8 MiB).

### Predicate AST + evaluator

For arbitrary boolean queries beyond `CapabilityFilter`, the substrate ships a typed `Predicate` AST in `behavior::predicate`. Variants: `Exists` / `Equals` / `NumericAtLeast` / `NumericAtMost` / `NumericInRange` / `SemverAtLeast` / `SemverAtMost` / `SemverCompatible` / `StringPrefix` / `StringMatches` / `MetadataExists` / `MetadataEquals` / `MetadataMatches` / `MetadataNumericAtLeast` / `And` / `Or` / `Not`. Authored via the `pred!` macro or builder helpers; evaluated against `EvalContext::new(&tags, &metadata)`.

```rust
let p = pred!(and [
    pred!(exists "hardware.gpu"),
    pred!(num_at_least "hardware.memory_gb", 64.0),
    pred!(semver_compatible "software.runtime.python", "3.11.0"),
    pred!(metadata_equals "intent", "ml-training"),
]);
let ok = p.evaluate(&EvalContext::new(&tags, &metadata));
```

Predicates encode losslessly to a `net-where:` nRPC header pair (`predicate_to_rpc_header` / `predicate_from_rpc_headers`) so server-side filtering picks the right candidate without re-running the predicate per hop. Trace and per-corpus debug-report variants (`evaluate_with_trace`, `predicate_debug_report`) record each clause's verdict count and short-circuit decisions; `redact_metadata_keys` scrubs metadata-equality / -matches values before persisting the report.

### Capability validation

`validate_capabilities(caps)` returns a `ValidationReport` of `errors` (operator-must-fix: `UnknownAxis`, `TypeMismatch`, `IndexMalformed`) + `warnings` (forward-compat / hygiene: `UnknownKey`, `MetadataOversize`, `LegacyTag`). The validator runs against a canonical `AXIS_SCHEMA` baked in at substrate build time. Both lists are sorted by JSON-stringified entry so cross-binding fixture comparisons stay order-independent. Soft cap on metadata is 4 KB.

### Bloom-filter primitive

`behavior::bloom::BloomFilter` (`{ len_bits, k, bits: Vec<u64> }`) backs compact chain-tag membership probes via xxh3-128 double-hashing. ~1% FPR at 10 K items in ≤ 500 KB. Probe pattern: callers that match the bloom run a follow-up precise lookup (existing `causal:<hex>` tag membership) before issuing real reads — false positives become recoverable misses, false negatives are impossible by construction.

### CapabilityQuery trait

`behavior::query::CapabilityQuery` lifts five composable ops over `CapabilityIndex`: `filter` (predicate-driven candidate set), `match_axis` (axis-shaped tag scan), `aggregate` (per-key cardinality / numeric reductions), `traverse` (graph-style join over peer capability links), `nearest` (combine with proximity to score the top-K best matches). Implementations on `CapabilityIndex` are O(log n) for indexed predicates and O(n) for the residual scan.

### Scoped discovery (`scope:*` reserved tags)

Capability announcements gossip permissively across the mesh. To narrow *who sees what* at query time, providers tag their `CapabilitySet` with reserved `scope:*` tags. The `scope:*` namespace is owned by the discovery layer; user tags must not start with `scope:`.

| Tag                       | Meaning                                                                                          |
| ------------------------- | ------------------------------------------------------------------------------------------------ |
| _(no `scope:*` tag)_      | Global (default) — discoverable to every query that doesn't explicitly opt out.                  |
| `scope:global`            | Global (explicit form) — same effect as no tag.                                                  |
| `scope:subnet-local`      | Visible only to peers in the same subnet as the announcer.                                       |
| `scope:tenant:<id>`       | Visible to queries with `ScopeFilter::Tenant(<id>)` (and to global queries that aren't tenant-scoped). |
| `scope:region:<name>`     | Visible to queries with `ScopeFilter::Region(<name>)` (and to global queries that aren't region-scoped). |

A node may carry multiple `scope:tenant:*` / `scope:region:*` tags simultaneously. **Precedence:** `scope:subnet-local` dominates — when present, tenant/region tags are ignored by the resolver. Strictest scope wins.

Enforcement is **query-side only**. The wire format, forwarder logic, and gateway rules stay untouched — `find_nodes_by_filter_scoped(filter, scope)` evaluates `scope:*` tags as a post-filter on the index. Cross-tenant *routing* still flows freely; what changes is which peers a tenant-scoped query *returns*. See `docs/SCOPED_CAPABILITIES_PLAN.md` for the full design and the v3 deferred work (path-level enforcement, signed-scope, audience ACLs).

```rust
// Provider tags itself for tenant `oem-123`.
let caps = CapabilitySet::new()
    .add_tag("model:llama3-70b")
    .with_tenant_scope("oem-123");
mesh.announce_capabilities(caps).await?;

// Query that filters to only that tenant + globally-tagged peers.
let peers = mesh.find_nodes_by_filter_scoped(
    &CapabilityFilter::new().require_tag("model:llama3-70b"),
    &ScopeFilter::Tenant("oem-123"),
);
```

The `Visibility` enum on `ChannelConfig` is a separate concept — channel visibility is a *routing* concern enforced by `SubnetGateway::should_forward`. Capability scope is a *discovery* concern. They can be combined (a `SubnetLocal` channel that publishes only to subnet-local capability matches) but neither implies the other.

### Real-time propagation: push + anti-entropy (RT-1..RT-5)

Discovery is **push-driven with timer-based repair**, never timer-driven with push as an afterthought (`docs/internal/plans/REALTIME_ROUTING_AND_DISCOVERY_PLAN.md`):

- **Change-driven announcements.** Local capability mutations (serve/stop-serve a tool, capability set changes) fire a dedicated local-changes signal (`local_caps_changed`, a `watch` generation counter — deliberately separate from the fold-wide signal so inbound peer announcements can never echo into a local re-announce). A debounced announcer loop (`announce_debounce`, default 100 ms) coalesces bursts and broadcasts once; `min_announce_interval` (10 s) stays as the rate ceiling but is **trailing-edge-safe** — an announce absorbed inside the window re-broadcasts at window end (`AnnounceGate`), so the last change always propagates. `capability_reannounce_interval` (150 s) is thereby demoted from "the propagation latency" to a pure anti-entropy/TTL keep-alive. The end-to-end latency and coalescing behaviour of this path are measured by the CPB benchmark suite (`benches/capability_*`; see `plans/CAPABILITY_PROPAGATION_BENCHMARK_PLAN.md`): a rapid registry burst collapses to one announcement, an in-window explicit-announce burst to one leading + one trailing publication (observed as ~2 remote updates applied at the consumer), and default-policy convergence is rate-limit-dominated (not the 100 ms debounce).
- **Event pingwaves + route withdrawal** make route birth and death event-driven at the transport layer — see `TRANSPORT.md` §Routing for RT-4/RT-5 details and knobs (`event_pingwave_min_gap`, `enable_route_withdraw`).
- **Watching instead of polling.** `MeshNode::watch_tools` (and every binding's `watchTools` / `watch_tools` / `WatchTools`) parks on the fold change signal and pushes `ToolListChange` deltas the moment the fold mutates; the optional interval is a staleness-ceiling re-diff, not a poll rate. An idle mesh does zero periodic discovery work beyond the anti-entropy floor.

The invariant: timers (heartbeat pingwave tick, reannounce keep-alive, sweeps) guarantee *eventual* convergence even under loss; pushes only ever make it *faster*. A mesh with every RT knob disabled behaves exactly as the pre-RT design.

| Knob | Default | Meaning |
|---|---|---|
| `announce_debounce` | 100 ms | coalescing window for change-driven announcements |
| `event_pingwave_min_gap` | 250 ms | per-node floor between event-triggered pingwaves (`Duration::MAX` disables) |
| `enable_route_withdraw` | `true` | emit + honor `SUBPROTOCOL_ROUTE_WITHDRAW` |
| `min_announce_interval` | 10 s | unchanged ceiling; trailing-edge-safe |
| `capability_reannounce_interval` | 150 s | unchanged; anti-entropy/TTL keep-alive only |

## Capability Diffs (CAP-DIFF)

`DiffEngine` computes minimal diffs when capabilities change, avoiding full re-announcement.

```rust
pub enum DiffOp {
    Added { key: String, value: String },
    Removed { key: String },
    Modified { key: String, old: String, new: String },
}

pub struct CapabilityDiff {
    pub node_id: u64,
    pub ops: Vec<DiffOp>,
    pub seq: u64,
}
```

Diffs are sequenced for ordering. The receiver applies ops incrementally to its local `CapabilityIndex`.

## Node Metadata (NODE-META)

`MetadataStore` tracks per-node metadata beyond capabilities: location, network tier, NAT type, topology hints.

```rust
pub struct NodeMetadata {
    pub node_id: NodeId,
    pub status: NodeStatus,           // Online, Degraded, Offline, Unknown
    pub location: Option<LocationInfo>,
    pub network_tier: NetworkTier,    // EdgeDevice, EdgeGateway, Cloud, Unknown
    pub nat_type: NatType,
    pub topology_hints: TopologyHints,
    pub last_seen: u64,
}
```

`MetadataQuery` supports filtering by status, region, network tier, and custom predicates.

## API Schema Registry (API-SCHEMA)

Nodes register API endpoints with typed schemas. Other nodes discover and validate calls against the schema.

```rust
pub struct ApiSchema {
    pub endpoints: Vec<ApiEndpoint>,
    pub version: ApiVersion,
}

pub struct ApiEndpoint {
    pub path: String,
    pub method: ApiMethod,
    pub parameters: Vec<ApiParameter>,
    pub response_type: Option<SchemaType>,
    pub description: String,
}
```

`ApiRegistry` indexes schemas by node, path, and capability. `ApiAnnouncement` broadcasts schema availability. `ApiQuery` discovers endpoints matching a path pattern or capability requirement.

## Device Autonomy Rules (DEVICE-RULES)

`RuleEngine` enforces local policies on a node. Rules are condition-action pairs evaluated against a `RuleContext`.

```rust
pub struct Rule {
    pub name: String,
    pub priority: Priority,
    pub condition: ConditionExpr,
    pub action: Action,
    pub rate_limit: Option<RateLimit>,
}

pub enum Action {
    Allow,
    Deny,
    Log { level: LogLevel, message: String },
    Alert { severity: AlertSeverity, message: String },
    Scale { direction: ScaleDirection, target: String },
    Custom(String),
}
```

`ConditionExpr` supports boolean logic (`And`, `Or`, `Not`) over `Condition` predicates with `CompareOp` comparisons (Eq, Ne, Gt, Lt, Gte, Lte, Contains, Matches).

`RuleSet` groups rules for batch evaluation. `RuleEngine` evaluates rules in priority order, returning the first matching `RuleResult`.

## Context Fabric (CTXT-FABRIC)

Distributed context propagation for cross-node tracing and correlation.

```rust
pub struct Context {
    pub trace_id: TraceId,
    pub span_id: SpanId,
    pub trace_flags: TraceFlags,
    pub baggage: Baggage,
}

pub struct Span {
    pub span_id: SpanId,
    pub parent_id: Option<SpanId>,
    pub name: String,
    pub kind: SpanKind,       // Client, Server, Producer, Consumer, Internal
    pub status: SpanStatus,
    pub events: Vec<SpanEvent>,
    pub links: Vec<SpanLink>,
    pub start_time: u64,
    pub end_time: Option<u64>,
}
```

`ContextStore` manages active contexts with `ContextScope` for automatic cleanup. `PropagationContext` carries trace state across network boundaries. `Sampler` controls trace volume via `SamplingStrategy` (AlwaysOn, AlwaysOff, Ratio, RateLimited).

## Load Balancing (LOAD-BALANCE)

`LoadBalancer` distributes requests across endpoints using pluggable strategies.

```rust
pub enum Strategy {
    RoundRobin,
    LeastConnections,
    WeightedRoundRobin,
    Random,
    ConsistentHash,
}

pub struct Endpoint {
    pub id: u64,
    pub address: String,
    pub weight: u32,
    pub health: HealthStatus,
    pub metrics: LoadMetrics,
}
```

`Selection` returns the chosen endpoint with a `SelectionReason`. Health checks integrate with `FailureDetector` -- unhealthy endpoints are automatically excluded.

## Proximity Graph (PINGWAVE++)

`ProximityGraph` enhances the base `Pingwave` discovery with measured latency edges and capability-weighted routing.

```rust
pub struct ProximityNode {
    pub node_id: u64,
    pub capabilities: PrimaryCapabilities,
    pub subnet: SubnetId,
}

pub struct ProximityEdge {
    pub latency_us: u32,
    pub jitter_us: u16,
    pub loss_ratio: f32,
}
```

`EnhancedPingwave` extends base Pingwave with latency measurement. `ProximityConfig` tunes TTL, measurement intervals, and cleanup thresholds. The graph provides nearest-neighbor queries weighted by both latency and capability match.

## Safety Envelope Enforcement

`SafetyEnforcer` enforces resource limits, rate limits, content policies, and kill switches.

```rust
pub struct SafetyEnvelope {
    pub resource_envelope: ResourceEnvelope,
    pub rate_envelope: RateEnvelope,
    pub content_policy: ContentPolicy,
    pub kill_switch: Option<KillSwitchConfig>,
}
```

**Resource limits:** `ResourceEnvelope` caps CPU, memory, network, and storage per-node or per-daemon. `ResourceGuard` tracks claims and rejects requests that would exceed the envelope.

**Rate limits:** `RateEnvelope` enforces per-entity, per-channel, and global rate limits with configurable burst allowances.

**Content policy:** `ContentPolicy` with `ContentCheck` rules for payload validation.

**Kill switch:** `KillSwitchConfig` for emergency shutdown of specific daemons, channels, or entire nodes. Audit trail via `AuditEntry` with `AuditEventType` and `AuditOutcome`.

**Enforcement modes:** `EnforcementMode::Enforce` (reject violations), `EnforcementMode::Monitor` (log only), `EnforcementMode::Disabled`.

## Source Files

| File | Purpose |
|------|---------|
| `behavior/capability.rs` | `CapabilitySet`, `HardwareCapabilities`, `CapabilityIndex`, `CapabilityFilter`, `CapabilityViews` |
| `behavior/tag.rs` | `Tag`, `TagKey`, `TaxonomyAxis`, `AxisSeparator`, `RESERVED_PREFIXES` |
| `behavior/tag_codec.rs` | Round-trip codecs `*_to_tags` / `*_from_tags` for each axis projection |
| `behavior/predicate.rs` | `Predicate` AST, `EvalContext`, `pred!` macro, trace + debug-report aggregator |
| `behavior/required_capability.rs` | `RequiredCapability` + the `require!` / `require_axis!` / `require_axis_value!` macros |
| `behavior/schema.rs` | `validate_capabilities`, `ValidationReport`, `AXIS_SCHEMA`, `SchemaError`, `ValidationWarning` |
| `behavior/bloom.rs` | `BloomFilter` primitive (xxh3-128 double-hashing, serde-canonical wire) |
| `behavior/query.rs` | `CapabilityQuery` trait — `filter` / `match_axis` / `aggregate` / `traverse` / `nearest` |
| `behavior/diff.rs` | `CapabilityDiff`, `DiffEngine`, `DiffOp` |
| `behavior/metadata.rs` | `NodeMetadata`, `MetadataStore`, `MetadataQuery` |
| `behavior/api.rs` | `ApiRegistry`, `ApiSchema`, `ApiEndpoint`, validation |
| `behavior/rules.rs` | `RuleEngine`, `RuleSet`, `ConditionExpr`, `Action` |
| `behavior/context.rs` | `Context`, `ContextStore`, `Span`, `Sampler` |
| `behavior/loadbalance.rs` | `LoadBalancer`, `Strategy`, `Endpoint`, health |
| `behavior/placement.rs` | `StandardPlacement` scorer, custom-filter callback dispatcher |
| `behavior/proximity.rs` | `ProximityGraph`, `EnhancedPingwave`, latency edges |
| `behavior/safety.rs` | `SafetyEnforcer`, `ResourceEnvelope`, `KillSwitchConfig` |
| `behavior/sensing/` | Capability sensing — provider-free readiness interests, leader rendezvous, coalescing. See [`SENSING.md`](SENSING.md) |

## The rest of the plane

Everything above is the behavior plane as originally scoped: announcements,
diffs, metadata, schema, rules, context, load balancing, proximity, safety.
The module has since grown several subsystems that are larger than that
original core and are **not** described above. This table is the honest map.

| Subsystem | What it is | Documented in |
|---|---|---|
| `behavior/org_*.rs` | Org identity, admission, private discovery, revocation | [`ORGANIZATIONS.md`](ORGANIZATIONS.md) |
| `behavior/meshos/` | Cluster-behavior engine, daemon supervision, reconcile arm, drift scorer | **Nowhere** |
| `behavior/sensing/` | Provider-free readiness interests, leader rendezvous, coalescing | [`SENSING.md`](SENSING.md) |
| `behavior/fold/` | Multifold state aggregation | Partly — [`STATE.md`](STATE.md), [`STORAGE_AND_CORTEX.md`](STORAGE_AND_CORTEX.md) |
| `behavior/meshdb/` | Federated query AST, planner, executor | **Nowhere** |
| `behavior/aggregator/` | Aggregator registry and spawn RPC | Partly — [`CAPABILITY_ENHANCEMENTS_USAGE.md`](CAPABILITY_ENHANCEMENTS_USAGE.md) |
| `behavior/gang/` | Atomic gang-claim of contended resources | Partly — [`SENSING.md`](SENSING.md); the claim protocol is on the docs site |
| `behavior/lifecycle/` | Task lifecycle states and transitions | **Nowhere** |
| `behavior/scheduler_bridge/` | Bridge between the scheduler and the reconcile arm | **Nowhere** |
| `behavior/deck.rs` | Operator command surface | Deck reference on the docs site |
| `behavior/placement.rs` | `StandardPlacement` scorer and custom filters | [`COMPUTE.md`](COMPUTE.md) |

MeshOS, MeshDB, lifecycle and the scheduler bridge have no protocol-level doc
at all — collectively a large fraction of the plane. That is a gap, not a
statement that those subsystems are unfinished; they ship, and the user-facing
docs cover MeshDB and the Deck. It is recorded here so the next person doesn't
have to rediscover it by reading the module tree.
