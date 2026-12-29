//! Node.js bindings for Net event bus.
//!
//! Provides high-performance event ingestion and consumption for Node.js/TypeScript.

// Identity / capabilities / subnets ride the `net` feature as a
// single security unit — they share `adapter::net`'s subprotocol
// dispatch and operate together at runtime, so gating each module
// separately would only enable combinations that aren't meaningful.
// Agent-to-agent task handoff (Hermes V2 Phase 3): `NetMesh.serveA2a` backed
// by a JS async task executor + submit/status/cancel by node id. Thin wrappers
// over `net_sdk::{a2a, mesh_a2a}`; gated on `a2a` (delegation + cortex).
#[cfg(feature = "a2a")]
mod a2a;
// Abandoned-vs-rejected classification for every JS-Promise bridge.
// Ungated: its callers span many features, so builds that use none of
// them would otherwise warn about dead code.
#[allow(dead_code)]
mod js_promise;
// Paid A2A, provider half (NODE_A2A_PAID_ADMISSION_PLAN.md WS-B):
// `PaymentProvider.serveA2aConfigured` + the operator queue, over the
// shared `net_payments::flow::a2a::json` boundary.
#[cfg(all(feature = "a2a", feature = "payments", feature = "publish"))]
mod a2a_paid;
#[cfg(feature = "dataforts")]
mod blob;
#[cfg(feature = "net")]
mod capabilities;
mod capability_aggregation;
// `net` is in the list because the mesh surface itself (`open_stream`,
// `on_stream_data`, …) converts its BigInt ids here: a `--features net`
// build without it did not compile.
#[cfg(any(
    feature = "net",
    feature = "meshdb",
    feature = "cortex",
    feature = "compute",
    feature = "groups",
    feature = "aggregator",
    feature = "publish",
    feature = "delegation",
))]
mod common;
#[cfg(feature = "compute")]
mod compute;
// Local consent surface — CapabilityId, ConsentPolicy, and the
// lock-protocol PinStore, graduated to net-mesh-sdk by the MCP
// bridge SDK plan's P0 and bound here in P2. Pure local-state
// primitives (no mesh dependency), so the feature pulls only the
// net-sdk dep itself.
#[cfg(feature = "consent")]
mod consent;
#[cfg(feature = "cortex")]
mod cortex;
// Delegated agent identity (Hermes Phase 3): `DelegationChain` +
// `RevocationRegistry` + child-identity derivation. Thin wrappers over
// `net_sdk::delegation`; needs the SDK's `net` feature.
#[cfg(feature = "delegation")]
mod delegation;
// napi-rs emits its registration shims under `#[cfg(not(test))]`, so in
// the lib-test target every `#[napi]`-rooted chain in this module reads
// as dead (41 dead-code errors with the ffi-clippy row's `org` on). The
// LIB target's own dead-code pass is the load-bearing gate — it shares
// this build's reachability except for registration, and it is clean —
// so every item here is rooted by a real `#[napi]` export. The TS
// surface is witnessed by `test/org_live.test.ts` (Node bindings job).
// Scoped to this one module: the ffi-clippy dead-code check stays armed
// for every other.
#[cfg(feature = "org")]
#[cfg_attr(test, allow(dead_code))]
mod org;
// Device enrollment (Hermes V2 Phase 1): the invite → join → approve handshake
// + the operator device-lifecycle facade. Thin wrappers over
// `net_sdk::{enrollment,operator,devices}`; shares the `delegation` gate (same
// SDK surface, mirroring the Python binding).
#[cfg(feature = "delegation")]
mod enrollment;
// The gang surface is ONE `#[napi] impl NetMesh` gated on these
// features; under `net` alone every item in the module was dead.
#[cfg(all(
    feature = "net",
    any(feature = "compute", feature = "cortex", feature = "aggregator")
))]
mod gang;
#[cfg(feature = "groups")]
mod groups;
#[cfg(all(
    feature = "net",
    any(feature = "compute", feature = "cortex", feature = "aggregator")
))]
mod island_claim;
// Same test-target exemption as `org`: napi registration is not a Rust use,
// so the lib-test build sees `#[napi]` free functions as dead.
#[cfg(feature = "org")]
#[cfg_attr(test, allow(dead_code))]
mod sensing;
#[cfg(feature = "dataforts")]
mod transport;
// nRPC binding (B1: raw-bytes serve_rpc / call / call_streaming).
// Reuses the cortex feature gate because nRPC is part of the
// cortex / netdb feature unit.
#[cfg(feature = "net")]
mod identity;
// Node-owned serve registrations: a serve handle's GC no longer stops
// the service (APP_INTEGRATION_BLOCKERS_PLAN.md Phase 4). `shutdown`
// always releases; only the serve surfaces (nRPC, enrollment, org, A2A)
// hold, so a `net`-only build uses part of the module.
#[cfg(feature = "net")]
#[cfg_attr(not(feature = "cortex"), allow(dead_code))]
mod keepalive;
#[cfg(feature = "cortex")]
mod mesh_rpc;
// MeshDB query layer (Node SDK slice 1: factory AST + in-memory
// ChainReader + async runner + Phase F cache options). Gated
// behind the binding's `meshdb` Cargo feature.
#[cfg(feature = "meshdb")]
mod meshdb;
// MeshOS daemon-author SDK (Phase 3 slice 1). Builds on `compute`
// for the `MeshDaemon` trait + `Identity` wrapper.
#[cfg(feature = "meshos")]
mod meshos;
// MCP bridge pure helpers — classify + lower_tool only (the bridge's
// forwarding/keychain internals are never bound).
#[cfg(feature = "mcp")]
mod mcp_helpers;
// The consent-gated capability gateway (search/describe/invoke over an
// embedded NetMesh node) + the caller payment flow. Behind `payments`.
#[cfg(feature = "payments")]
mod capability_gateway;
// JS signer callbacks bridged into the payments SchemeSigner seam (real-network
// settlement). Behind `payments`.
#[cfg(feature = "payments")]
mod payment_signer;
// The outbound HTTP-402 client (pay an external x402 HTTP API). Behind the
// opt-in `payments-http` (pulls reqwest via net-payments/http-facilitator).
#[cfg(feature = "payments-http")]
mod payment_http;
// Publish a node's OWN local tools as mesh capabilities (the inverse of `net
// wrap`), backed by a JS async tool handler. The free publish path + the
// prerequisite for a Node payment provider. Behind `publish`.
#[cfg(feature = "publish")]
mod publish;
// The provider-side payment surface: author `net.pricing.terms@1`
// (`buildPricingTerms`) + the `PaymentProvider` class (price + charge over one
// shared PaymentEngine). Behind `payments`; the provider class additionally
// needs `publish` (the tool-publish building blocks).
#[cfg(feature = "payments")]
mod payment_provider;
// Deck SDK — operator-side bindings (Phase 5 slice 1). Builds on
// `meshos` for the supervisor runtime accessors.
#[cfg(feature = "aggregator")]
mod aggregator;
#[cfg(feature = "deck")]
mod deck;
#[cfg(feature = "net")]
mod placement;
#[cfg(feature = "redis")]
mod redis_dedup;
// The subnet AUTHORITY surface (SSDK S4a): DTO structs are plain data
// (any build); the conversions, admin verbs, and the named-export serve
// self-gate on `org` inside, since they ride the SDK dependency.
#[cfg(feature = "net")]
mod subnet;
#[cfg(feature = "net")]
mod subnets;
#[cfg(feature = "tool")]
mod tool;

use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::sync::Arc;

use arc_swap::ArcSwapOption;

use net::{
    config::{AdapterConfig, BackpressureMode, EventBusConfig},
    consumer::Ordering,
    event::RawEvent,
    ConsumeRequest, EventBus, Filter,
};

/// Pre-computed hash for events that will be reused.
/// Store on JS side and pass back to avoid recomputing xxhash.
///
/// Hash is exposed as BigInt to preserve full 64-bit xxh3 precision.
#[napi(object)]
pub struct HashedEvent {
    pub data: Buffer,
    pub hash: BigInt,
}

#[cfg(feature = "redis")]
use net::config::RedisAdapterConfig;

#[cfg(feature = "jetstream")]
use net::config::JetStreamAdapterConfig;

#[cfg(feature = "net")]
use net::adapter::net::{NetAdapterConfig, NoiseStaticKey, ReliabilityConfig, StaticKeypair};

/// Redis adapter configuration.
#[napi(object)]
pub struct RedisOptions {
    /// Redis connection URL (e.g., "redis://localhost:6379")
    pub url: String,
    /// Stream key prefix (default: "net")
    pub prefix: Option<String>,
    /// Maximum commands per pipeline. A batch is one atomic pipeline and is
    /// never split: a batch max size above this is refused at configuration.
    /// Default: 1,000,000, the largest batch size allowed, so no tighter
    /// than any valid batch.
    pub pipeline_size: Option<u32>,
    /// Number of Redis connections, at most 256; each shard keeps to one
    /// (default: 1)
    pub pool_size: Option<u32>,
    /// Connection timeout in milliseconds (default: 5000)
    pub connect_timeout_ms: Option<u32>,
    /// Command timeout in milliseconds (default: 1000)
    pub command_timeout_ms: Option<u32>,
    /// Maximum stream length, unlimited if not set
    pub max_stream_len: Option<u32>,
}

/// NATS JetStream adapter configuration.
#[napi(object)]
pub struct JetStreamOptions {
    /// NATS server URL (e.g., "nats://localhost:4222")
    pub url: String,
    /// Stream name prefix (default: "net")
    pub prefix: Option<String>,
    /// Connection timeout in milliseconds (default: 5000)
    pub connect_timeout_ms: Option<u32>,
    /// Request timeout in milliseconds (default: 5000)
    pub request_timeout_ms: Option<u32>,
    /// Maximum messages per stream, unlimited if not set
    pub max_messages: Option<i64>,
    /// Maximum bytes per stream, unlimited if not set
    pub max_bytes: Option<i64>,
    /// Maximum age for messages in milliseconds, unlimited if not set
    pub max_age_ms: Option<u32>,
    /// Number of stream replicas (default: 1)
    pub replicas: Option<u32>,
}

/// Net keypair for encrypted UDP transport.
#[napi(object)]
pub struct NetKeypair {
    /// Hex-encoded 32-byte public key
    pub public_key: String,
    /// Hex-encoded 32-byte secret key
    pub secret_key: String,
}

/// Net adapter configuration for encrypted UDP transport.
#[napi(object)]
pub struct NetOptions {
    /// Local bind address (e.g., "127.0.0.1:9000")
    pub bind_addr: String,
    /// Remote peer address (e.g., "127.0.0.1:9001")
    pub peer_addr: String,
    /// Hex-encoded 32-byte pre-shared key
    pub psk: String,
    /// Connection role: "initiator" or "responder"
    pub role: String,
    /// Hex-encoded peer's static public key (required for initiator)
    pub peer_public_key: Option<String>,
    /// Hex-encoded secret key (required for responder)
    pub secret_key: Option<String>,
    /// Hex-encoded public key (required for responder)
    pub public_key: Option<String>,
    /// Reliability mode: "none" (default), "light", or "full"
    pub reliability: Option<String>,
    /// Heartbeat interval in milliseconds (default: 5000)
    pub heartbeat_interval_ms: Option<u32>,
    /// Session timeout in milliseconds (default: 30000)
    pub session_timeout_ms: Option<u32>,
    /// Enable batched I/O for Linux (default: false)
    pub batched_io: Option<bool>,
    /// Packet pool size (default: 64)
    pub packet_pool_size: Option<u32>,
}

/// Configuration options for creating an EventBus.
#[napi(object)]
pub struct EventBusOptions {
    /// Number of shards (defaults to CPU core count)
    pub num_shards: Option<u32>,
    /// Ring buffer capacity per shard (must be power of 2)
    pub ring_buffer_capacity: Option<u32>,
    /// Backpressure mode: "drop_newest", "drop_oldest", "fail_producer"
    pub backpressure_mode: Option<String>,
    /// Redis adapter configuration (if not set, uses in-memory noop adapter)
    pub redis: Option<RedisOptions>,
    /// NATS JetStream adapter configuration (alternative to Redis)
    pub jetstream: Option<JetStreamOptions>,
    /// Net adapter configuration for encrypted UDP transport
    pub net: Option<NetOptions>,
}

/// Options for polling events.
#[napi(object)]
pub struct PollOptions {
    /// Maximum number of events to return
    pub limit: u32,
    /// Optional cursor to resume from
    pub cursor: Option<String>,
    /// Optional JSON filter expression
    pub filter: Option<String>,
    /// Event ordering: "none" (default, fastest) or "insertion_ts" (cross-shard ordering)
    pub ordering: Option<String>,
}

/// Cumulative NAT-traversal counters surfaced via
/// `NetMesh.traversalStats()`. Base counters are monotonic u64s
/// and never reset — subtract snapshots for deltas — with two
/// exemptions: `punchesFailed` is derived at snapshot time
/// (`attempted - succeeded`) and can decrease when an in-flight
/// punch lands, and `portMappingRenewals` resets to zero on each
/// fresh mapping install. Difference only the base counters for
/// rates. Exposed as BigInt because JavaScript numbers can't
/// round-trip full u64.
///
/// Framing reminder (plan §5): NAT traversal is an optimization,
/// not a connectivity requirement. `relay_fallbacks` isn't a
/// failure counter — it counts `connect_direct` resolutions that
/// stayed on the routed-handshake path, which is always
/// available regardless of NAT shape.
#[cfg(feature = "nat-traversal")]
#[napi(object)]
pub struct TraversalStats {
    /// Number of hole-punch attempts whose coordinator mediation
    /// succeeded. Bumps once per mediated attempt, whether the
    /// punch eventually succeeds or falls back.
    pub punches_attempted: BigInt,
    /// Subset of attempts that produced a direct session.
    /// Always `<= punchesAttempted`; the difference is the
    /// punch-failure rate.
    pub punches_succeeded: BigInt,
    /// **Derived** at snapshot time: `punchesAttempted -
    /// punchesSucceeded` (a punch in flight counts as failed
    /// until it resolves).
    pub punches_failed: BigInt,
    /// Number of `connect_direct` resolutions that stayed on
    /// the routed-handshake path — matrix-skipped pairs plus
    /// punch-failed attempts. Every `connect_direct` that
    /// doesn't establish a directly-punched session increments
    /// this counter.
    pub relay_fallbacks: BigInt,
    /// Punch flows that gave up on a deadline. Failure *cause*
    /// counter — includes pre-mediation introduce-wait timeouts,
    /// so not a partition of `punchesFailed`.
    pub punch_timeouts: BigInt,
    /// Punch flows refused by a typed coordinator reject
    /// (rate-limited / unknown target reflex / no session with
    /// target / reflex mismatch). Cause counter.
    pub punch_rejections: BigInt,
    /// Punch-needing pairs skipped because no rendezvous
    /// coordinator candidate existed. Cause counter; the caller
    /// stayed on the routed path.
    pub rendezvous_no_relay: BigInt,
    /// Background direct-path upgrades started.
    pub upgrades_attempted: BigInt,
    /// Upgrades that replaced a relay-routed session with a
    /// punched direct session.
    pub upgrades_succeeded: BigInt,
    /// Upgrades deferred because the session was busy (open
    /// streams / unacked data). Retried later; not failures.
    pub upgrades_deferred_busy: BigInt,
    /// `true` while a UPnP / NAT-PMP / PCP port mapping is
    /// installed on the operator's router.
    pub port_mapping_active: bool,
    /// Mapped external `"ip:port"`, or `null` when no mapping is
    /// active.
    pub port_mapping_external: Option<String>,
    /// Successful renewal ticks since the current mapping was
    /// installed. Resets on a fresh install.
    pub port_mapping_renewals: BigInt,
}

/// Convert the core `NatClass` enum to the stable string form
/// used on the binding boundary. Stable vocabulary per plan §5:
/// `"open" | "cone" | "symmetric" | "unknown"`. Keep this in
/// sync with the Python / Go bindings — callers do
/// `mesh.natType() === "open"` branching against these strings.
#[cfg(feature = "nat-traversal")]
fn nat_class_to_string(class: net::adapter::net::traversal::classify::NatClass) -> String {
    use net::adapter::net::traversal::classify::NatClass;
    match class {
        NatClass::Open => "open",
        NatClass::Cone => "cone",
        NatClass::Symmetric => "symmetric",
        NatClass::Unknown => "unknown",
    }
    .to_string()
}

/// Format a core `TraversalError` into a NAPI `Error` whose
/// message follows the `traversal: <kind>[: <detail>]`
/// convention — mirrors the `migration: <kind>[: <detail>]`
/// pattern used by the compute module. The kind string is the
/// stable discriminator callers parse in `catch (e) { ... }`.
#[cfg(feature = "nat-traversal")]
fn traversal_err(e: net::adapter::net::traversal::TraversalError) -> Error {
    use net::adapter::net::traversal::TraversalError;
    let body = match &e {
        TraversalError::Transport(msg) => format!("transport: {msg}"),
        TraversalError::RendezvousRejected(msg) => format!("rendezvous-rejected: {msg}"),
        _ => e.kind().to_string(),
    };
    Error::from_reason(format!("traversal: {body}"))
}

/// A stored event returned from polling.
#[napi(object)]
pub struct StoredEvent {
    /// Backend-specific event ID
    pub id: String,
    /// Raw payload as UTF-8. When the payload is not valid UTF-8
    /// (binary payloads), this is the empty string and the original
    /// bytes are in `raw_bytes` instead.
    pub raw: String,
    /// Raw payload bytes. Always populated — consumers that need binary
    /// fidelity should prefer this over `raw`. For UTF-8 payloads the
    /// two fields carry the same content in different representations.
    pub raw_bytes: Buffer,
    /// Insertion timestamp (nanoseconds).
    ///
    /// `BigInt`, not `number`. Unix-epoch nanoseconds crossed
    /// JavaScript's exact-integer ceiling (`2^53 - 1`) around 104 days
    /// past 1970, so *every* realistic value on this field was already
    /// losing its low-order digits — `9007199254740993` came back as
    /// `9007199254740992`. The cast also went through `i64`, which is
    /// a second narrowing of a `u64`. Node already uses `BigInt` for
    /// large counters and stream timestamps; this field was the
    /// inconsistency.
    pub insertion_ts: BigInt,
    /// Shard ID
    pub shard_id: u32,
}

/// Poll response containing events and cursor.
#[napi(object)]
pub struct PollResponse {
    /// List of events
    pub events: Vec<StoredEvent>,
    /// Cursor for pagination (pass to next poll)
    pub next_id: Option<String>,
    /// Whether there are more events available
    pub has_more: bool,
}

/// Ingestion result.
#[napi(object)]
pub struct IngestResult {
    /// Shard the event was assigned to
    pub shard_id: u32,
    /// Insertion timestamp (nanoseconds).
    ///
    /// `BigInt`, not `number`. Unix-epoch nanoseconds crossed
    /// JavaScript's exact-integer ceiling (`2^53 - 1`) around 104 days
    /// past 1970, so *every* realistic value on this field was already
    /// losing its low-order digits — `9007199254740993` came back as
    /// `9007199254740992`. The cast also went through `i64`, which is
    /// a second narrowing of a `u64`. Node already uses `BigInt` for
    /// large counters and stream timestamps; this field was the
    /// inconsistency.
    pub timestamp: BigInt,
}

/// Ingestion statistics.
///
/// Counters are surfaced as `BigInt` rather than `number` so that
/// long-running nodes report exact totals past 2^53. The previous
/// surface clamped `u64` values into `i64` and silently capped at
/// `i64::MAX`; production busses ingesting millions of events per
/// second hit that cap inside a few months and the metric started
/// lying.
#[napi(object)]
pub struct Stats {
    /// Total events ingested
    pub events_ingested: BigInt,
    /// Events refused due to backpressure; the producer was told
    pub events_dropped: BigInt,
    /// Events accepted and then evicted from a full buffer to make room
    /// for newer ones. This is the loss under `drop_oldest`, the default
    /// mode, where the producer is told nothing.
    pub events_evicted: BigInt,
    /// Batches handed to the adapter: the only counter of dispatch
    /// progress. `eventsIngested` counts what the bus accepted, not
    /// what reached the adapter.
    pub batches_dispatched: BigInt,
}

/// High-performance event bus for Node.js.
///
/// Example usage:
/// ```typescript
/// import { Net } from '@net-mesh/core';
///
/// const bus = await Net.create({ numShards: 4 });
///
/// // Fast sync ingestion (no async overhead)
/// bus.ingestRawSync('{"token": "hello", "index": 0}');
///
/// // Or batch for maximum throughput
/// bus.ingestRawBatchSync(['{"a":1}', '{"a":2}']);
///
/// // Poll events (async)
/// const response = await bus.poll({ limit: 100 });
///
/// await bus.shutdown();
/// ```
#[napi]
pub struct Net {
    /// Lock-free bus handle using ArcSwap for maximum performance.
    /// ArcSwapOption allows atomic load/store without mutex overhead.
    bus: Arc<ArcSwapOption<EventBus>>,
}

#[napi]
impl Net {
    /// Create a new Net event bus.
    #[napi(factory)]
    pub async fn create(options: Option<EventBusOptions>) -> Result<Net> {
        let config = build_config(options)?;

        let bus = EventBus::new(config)
            .await
            .map_err(|e| Error::from_reason(format!("Failed to create EventBus: {}", e)))?;

        Ok(Net {
            bus: Arc::new(ArcSwapOption::from_pointee(bus)),
        })
    }

    // =========================================================================
    // ULTRA FAST PATH - Minimal overhead methods
    // =========================================================================

    /// Pre-compute hash for an event buffer.
    ///
    /// Use this for events that will be ingested multiple times (e.g., templates).
    /// The returned HashedEvent can be passed to pushHashed() to skip hash computation.
    #[napi]
    pub fn prehash(&self, data: Buffer) -> HashedEvent {
        let hash = xxhash_rust::xxh3::xxh3_64(data.as_ref());
        HashedEvent {
            data,
            hash: BigInt::from(hash),
        }
    }

    /// Ingest with a pre-computed hash (fastest single-event path).
    ///
    /// Pass the buffer and its pre-computed xxhash (as BigInt) to skip hash
    /// computation. BigInt preserves full 64-bit precision.
    #[napi]
    pub fn push_with_hash(&self, data: Buffer, hash: BigInt) -> bool {
        let guard = self.bus.load();
        let bus = match guard.as_ref() {
            Some(b) => b,
            None => return false,
        };

        let (sign, value, lossless) = hash.get_u64();
        // Reject negative or out-of-range BigInts to avoid silent wrong-shard routing
        if sign || !lossless {
            return false;
        }
        let raw =
            RawEvent::from_bytes_with_hash(bytes::Bytes::copy_from_slice(data.as_ref()), value);
        bus.ingest_raw(raw).is_ok()
    }

    /// Ingest raw bytes (fastest single-event path).
    ///
    /// Accepts a Buffer directly from JS - no string conversion overhead.
    /// Returns true on success, false on failure.
    #[napi]
    pub fn push(&self, data: Buffer) -> bool {
        let guard = self.bus.load();
        let bus = match guard.as_ref() {
            Some(b) => b,
            None => return false,
        };

        let raw = RawEvent::from_bytes(bytes::Bytes::copy_from_slice(data.as_ref()));
        bus.ingest_raw(raw).is_ok()
    }

    /// Batch push raw buffers (fastest batch path).
    ///
    /// Each buffer is one event. Returns count of successfully ingested.
    #[napi]
    pub fn push_batch(&self, events: Vec<Buffer>) -> u32 {
        let guard = self.bus.load();
        let bus = match guard.as_ref() {
            Some(b) => b,
            None => return 0,
        };

        let raw_events: Vec<RawEvent> = events
            .iter()
            .map(|b| RawEvent::from_bytes(bytes::Bytes::copy_from_slice(b.as_ref())))
            .collect();
        bus.ingest_raw_batch(raw_events) as u32
    }

    // =========================================================================
    // SYNC FAST PATH - Use these for maximum throughput
    // =========================================================================

    /// Ingest a raw JSON string synchronously (fastest path).
    ///
    /// This is the recommended method for high-throughput ingestion.
    /// No async overhead - directly calls into Rust core.
    #[napi]
    pub fn ingest_raw_sync(&self, json: String) -> Result<IngestResult> {
        let guard = self.bus.load();
        let bus = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("EventBus has been shut down"))?;

        let raw = RawEvent::from_str(&json);
        let (shard_id, ts) = bus
            .ingest_raw(raw)
            .map_err(|e| Error::from_reason(format!("Ingestion failed: {}", e)))?;

        Ok(IngestResult {
            shard_id: shard_id as u32,
            timestamp: BigInt::from(ts),
        })
    }

    /// Ingest multiple raw JSON strings in a batch synchronously.
    ///
    /// Most efficient method for bulk ingestion - single FFI boundary crossing.
    #[napi]
    pub fn ingest_raw_batch_sync(&self, events: Vec<String>) -> Result<u32> {
        let guard = self.bus.load();
        let bus = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("EventBus has been shut down"))?;

        let raw_events: Vec<RawEvent> = events.iter().map(|s| RawEvent::from_str(s)).collect();
        let count = bus.ingest_raw_batch(raw_events);

        Ok(count as u32)
    }

    /// Fire-and-forget ingestion - returns immediately, no result.
    ///
    /// Fastest possible path when you don't need confirmation.
    #[napi]
    pub fn ingest_fire(&self, json: String) -> bool {
        let guard = self.bus.load();
        let bus = match guard.as_ref() {
            Some(b) => b,
            None => return false,
        };

        let raw = RawEvent::from_str(&json);
        bus.ingest_raw(raw).is_ok()
    }

    /// Fire-and-forget batch ingestion - returns count only.
    #[napi]
    pub fn ingest_batch_fire(&self, events: Vec<String>) -> u32 {
        let guard = self.bus.load();
        let bus = match guard.as_ref() {
            Some(b) => b,
            None => return 0,
        };

        let raw_events: Vec<RawEvent> = events.iter().map(|s| RawEvent::from_str(s)).collect();
        bus.ingest_raw_batch(raw_events) as u32
    }

    // =========================================================================
    // ASYNC METHODS - For compatibility, use sync methods for perf
    // =========================================================================

    /// Ingest a raw JSON string (async version).
    ///
    /// For maximum performance, use `ingestRawSync` instead.
    #[napi]
    pub async fn ingest_raw(&self, json: String) -> Result<IngestResult> {
        self.ingest_raw_sync(json)
    }

    /// Ingest a JavaScript object (convenience method).
    ///
    /// The object is serialized to JSON before ingestion.
    /// For maximum performance, use `ingestRawSync` with pre-serialized JSON.
    #[napi]
    pub async fn ingest(&self, event: String) -> Result<IngestResult> {
        // Accept JSON string, parse to validate, then use raw path
        let _: serde_json::Value = serde_json::from_str(&event)
            .map_err(|e| Error::from_reason(format!("Invalid JSON: {}", e)))?;
        self.ingest_raw_sync(event)
    }

    /// Ingest multiple raw JSON strings in a batch (async version).
    ///
    /// For maximum performance, use `ingestRawBatchSync` instead.
    #[napi]
    pub async fn ingest_raw_batch(&self, events: Vec<String>) -> Result<u32> {
        self.ingest_raw_batch_sync(events)
    }

    /// Poll events from the bus.
    #[napi]
    pub async fn poll(&self, options: PollOptions) -> Result<PollResponse> {
        // Load the Arc - this is lock-free with ArcSwap
        let bus_arc = self
            .bus
            .load_full()
            .ok_or_else(|| Error::from_reason("EventBus has been shut down"))?;

        let mut request = ConsumeRequest::new(options.limit as usize);

        if let Some(cursor) = options.cursor {
            request = request.from(cursor);
        }

        if let Some(filter_json) = options.filter {
            let filter: Filter = serde_json::from_str(&filter_json)
                .map_err(|e| Error::from_reason(format!("Invalid filter: {}", e)))?;
            request = request.filter(filter);
        }

        if let Some(ordering) = options.ordering {
            let ord = match ordering.as_str() {
                "none" => Ordering::None,
                "insertion_ts" => Ordering::InsertionTs,
                _ => {
                    return Err(Error::from_reason(format!(
                        "Invalid ordering: {}. Use 'none' or 'insertion_ts'",
                        ordering
                    )));
                }
            };
            request = request.ordering(ord);
        }

        let response = bus_arc
            .poll(request)
            .await
            .map_err(|e| Error::from_reason(format!("Poll failed: {}", e)))?;

        let events: Vec<StoredEvent> = response
            .events
            .into_iter()
            .map(|e| {
                let raw = e.raw_str().unwrap_or("").to_string();
                // Moves the payload when this event is its only holder.
                let raw_bytes = Buffer::from(Vec::from(e.raw));
                StoredEvent {
                    id: e.id,
                    raw,
                    raw_bytes,
                    insertion_ts: BigInt::from(e.insertion_ts),
                    shard_id: e.shard_id as u32,
                }
            })
            .collect();

        Ok(PollResponse {
            events,
            next_id: response.next_id,
            has_more: response.has_more,
        })
    }

    /// Where the bus's arrivals stand now, as an opaque token: take it
    /// before a `poll` that may come back empty, then pass it to
    /// `waitForArrivals` (perf audit 86).
    #[napi]
    pub fn arrival_mark(&self) -> Result<String> {
        let guard = self.bus.load();
        let bus = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("EventBus has been shut down"))?;
        Ok(bus.arrival_mark().to_token())
    }

    /// Wait up to `timeoutMs` for events to arrive since `mark` (from
    /// `arrivalMark`). Resolves `true` as soon as the bus dispatches a
    /// batch or its adapter receives events, and `false` when the timeout
    /// passes first. A subscriber uses it in place of its idle sleep.
    ///
    /// An adapter that cannot see other writers (Redis, JetStream) only
    /// ends the wait for batches this bus dispatched, so keep the timeout
    /// to the poll interval you would have slept.
    #[napi]
    pub async fn wait_for_arrivals(&self, mark: String, timeout_ms: u32) -> Result<bool> {
        let bus = self
            .bus
            .load_full()
            .ok_or_else(|| Error::from_reason("EventBus has been shut down"))?;
        let mark = net::ArrivalMark::from_token(&mark)
            .ok_or_else(|| Error::from_reason("waitForArrivals: not a mark from arrivalMark"))?;
        let wait = std::time::Duration::from_millis(u64::from(timeout_ms));
        Ok(tokio::time::timeout(wait, bus.arrived_since(mark))
            .await
            .is_ok())
    }

    /// Get the number of active shards.
    #[napi]
    pub fn num_shards(&self) -> Result<u32> {
        let guard = self.bus.load();
        let bus = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("EventBus has been shut down"))?;

        Ok(bus.num_shards() as u32)
    }

    /// Get ingestion statistics.
    #[napi]
    pub fn stats(&self) -> Result<Stats> {
        let guard = self.bus.load();
        let bus = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("EventBus has been shut down"))?;

        let stats = bus.stats();
        Ok(Stats {
            events_ingested: BigInt::from(
                stats
                    .events_ingested
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
            events_dropped: BigInt::from(
                stats
                    .events_dropped
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
            events_evicted: BigInt::from(
                stats
                    .events_evicted
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
            batches_dispatched: BigInt::from(
                stats
                    .batches_dispatched
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
        })
    }

    /// Flush all pending batches to the backend.
    ///
    /// Call this after ingesting events to ensure they are persisted
    /// before polling.
    #[napi]
    pub async fn flush(&self) -> Result<()> {
        let bus_arc = self
            .bus
            .load_full()
            .ok_or_else(|| Error::from_reason("EventBus has been shut down"))?;

        bus_arc
            .flush()
            .await
            .map_err(|e| Error::from_reason(format!("Flush failed: {}", e)))?;
        Ok(())
    }

    /// Gracefully shutdown the event bus.
    ///
    /// Returns an error if there are outstanding references to the bus
    /// (e.g., from concurrent async operations).
    #[napi]
    pub async fn shutdown(&self) -> Result<()> {
        // Swap out the bus atomically - no lock needed
        let bus_arc = self.bus.swap(None);

        if let Some(bus) = bus_arc {
            // Try to unwrap the Arc - if we're the only holder, we can shutdown
            match Arc::try_unwrap(bus) {
                Ok(bus) => {
                    bus.shutdown()
                        .await
                        .map_err(|e| Error::from_reason(format!("Shutdown failed: {}", e)))?;
                }
                Err(arc) => {
                    // Put the bus back so it isn't permanently lost.
                    // The caller can retry after outstanding operations complete.
                    self.bus.store(Some(arc));
                    return Err(Error::from_reason(
                        "Cannot shutdown: outstanding references to EventBus exist. \
                         Ensure all async operations have completed before calling shutdown()."
                            .to_string(),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Generate a new Net keypair for encrypted UDP transport.
///
/// Returns a keypair with hex-encoded public and secret keys.
/// Use this to generate keys for a responder, then share the public key
/// with the initiator.
#[cfg(feature = "net")]
#[napi]
pub fn generate_net_keypair() -> NetKeypair {
    let keypair = StaticKeypair::generate();
    NetKeypair {
        public_key: hex::encode(keypair.public_key()),
        secret_key: hex::encode(keypair.secret_key()),
    }
}

fn build_config(options: Option<EventBusOptions>) -> Result<EventBusConfig> {
    let mut builder = EventBusConfig::builder();

    if let Some(opts) = options {
        if let Some(num_shards) = opts.num_shards {
            let shards: u16 = num_shards.try_into().map_err(|_| {
                Error::from_reason(format!(
                    "num_shards must be <= {}, got {}",
                    u16::MAX,
                    num_shards
                ))
            })?;
            builder = builder.num_shards(shards);
        }
        if let Some(capacity) = opts.ring_buffer_capacity {
            builder = builder.ring_buffer_capacity(capacity as usize);
        }
        if let Some(mode) = opts.backpressure_mode {
            let bp_mode = match mode.as_str() {
                "drop_newest" => BackpressureMode::DropNewest,
                "drop_oldest" => BackpressureMode::DropOldest,
                "fail_producer" => BackpressureMode::FailProducer,
                _ => {
                    return Err(Error::from_reason(format!(
                        "Invalid backpressure mode: {}",
                        mode
                    )));
                }
            };
            builder = builder.backpressure_mode(bp_mode);
        }

        // Configure adapter
        if let Some(redis) = opts.redis {
            #[cfg(feature = "redis")]
            {
                use std::time::Duration;
                let mut redis_config = RedisAdapterConfig::new(&redis.url);
                if let Some(prefix) = redis.prefix {
                    redis_config = redis_config.with_prefix(&prefix);
                }
                if let Some(pipeline_size) = redis.pipeline_size {
                    redis_config = redis_config.with_pipeline_size(pipeline_size as usize);
                }
                if let Some(pool_size) = redis.pool_size {
                    redis_config = redis_config.with_pool_size(pool_size as usize);
                }
                if let Some(connect_timeout_ms) = redis.connect_timeout_ms {
                    redis_config = redis_config
                        .with_connect_timeout(Duration::from_millis(connect_timeout_ms as u64));
                }
                if let Some(command_timeout_ms) = redis.command_timeout_ms {
                    redis_config = redis_config
                        .with_command_timeout(Duration::from_millis(command_timeout_ms as u64));
                }
                if let Some(max_stream_len) = redis.max_stream_len {
                    redis_config = redis_config.with_max_stream_len(max_stream_len as usize);
                }
                builder = builder.adapter(AdapterConfig::Redis(redis_config));
            }
            #[cfg(not(feature = "redis"))]
            {
                let _ = redis;
                return Err(Error::from_reason(
                    "Redis support not enabled. Rebuild with --features redis".to_string(),
                ));
            }
        } else if let Some(jetstream) = opts.jetstream {
            #[cfg(feature = "jetstream")]
            {
                use std::time::Duration;
                let mut js_config = JetStreamAdapterConfig::new(&jetstream.url);
                if let Some(prefix) = jetstream.prefix {
                    js_config = js_config.with_prefix(&prefix);
                }
                if let Some(connect_timeout_ms) = jetstream.connect_timeout_ms {
                    js_config = js_config
                        .with_connect_timeout(Duration::from_millis(connect_timeout_ms as u64));
                }
                if let Some(request_timeout_ms) = jetstream.request_timeout_ms {
                    js_config = js_config
                        .with_request_timeout(Duration::from_millis(request_timeout_ms as u64));
                }
                if let Some(max_messages) = jetstream.max_messages {
                    js_config = js_config.with_max_messages(max_messages);
                }
                if let Some(max_bytes) = jetstream.max_bytes {
                    js_config = js_config.with_max_bytes(max_bytes);
                }
                if let Some(max_age_ms) = jetstream.max_age_ms {
                    js_config = js_config.with_max_age(Duration::from_millis(max_age_ms as u64));
                }
                if let Some(replicas) = jetstream.replicas {
                    js_config = js_config.with_replicas(replicas as usize);
                }
                builder = builder.adapter(AdapterConfig::JetStream(js_config));
            }
            #[cfg(not(feature = "jetstream"))]
            {
                let _ = jetstream;
                return Err(Error::from_reason(
                    "JetStream support not enabled. Rebuild with --features jetstream".to_string(),
                ));
            }
        } else if let Some(net) = opts.net {
            #[cfg(feature = "net")]
            {
                use std::time::Duration;

                let bind_addr: std::net::SocketAddr = net
                    .bind_addr
                    .parse()
                    .map_err(|e| Error::from_reason(format!("Invalid bind_addr: {}", e)))?;

                let peer_addr: std::net::SocketAddr = net
                    .peer_addr
                    .parse()
                    .map_err(|e| Error::from_reason(format!("Invalid peer_addr: {}", e)))?;

                let psk: [u8; 32] = hex::decode(&net.psk)
                    .map_err(|e| Error::from_reason(format!("Invalid psk hex: {}", e)))?
                    .try_into()
                    .map_err(|_| Error::from_reason("psk must be exactly 32 bytes".to_string()))?;

                let mut net_config = match net.role.as_str() {
                    "initiator" => {
                        let peer_pubkey_hex = net.peer_public_key.ok_or_else(|| {
                            Error::from_reason(
                                "peer_public_key is required for initiator".to_string(),
                            )
                        })?;
                        let peer_pubkey: [u8; 32] = hex::decode(&peer_pubkey_hex)
                            .map_err(|e| {
                                Error::from_reason(format!("Invalid peer_public_key hex: {}", e))
                            })?
                            .try_into()
                            .map_err(|_| {
                                Error::from_reason(
                                    "peer_public_key must be exactly 32 bytes".to_string(),
                                )
                            })?;
                        NetAdapterConfig::initiator(bind_addr, peer_addr, psk, peer_pubkey)
                    }
                    "responder" => {
                        let secret_key_hex = net.secret_key.ok_or_else(|| {
                            Error::from_reason("secret_key is required for responder".to_string())
                        })?;
                        let public_key_hex = net.public_key.ok_or_else(|| {
                            Error::from_reason("public_key is required for responder".to_string())
                        })?;
                        let secret_key: [u8; 32] = hex::decode(&secret_key_hex)
                            .map_err(|e| {
                                Error::from_reason(format!("Invalid secret_key hex: {}", e))
                            })?
                            .try_into()
                            .map_err(|_| {
                                Error::from_reason(
                                    "secret_key must be exactly 32 bytes".to_string(),
                                )
                            })?;
                        let public_key: [u8; 32] = hex::decode(&public_key_hex)
                            .map_err(|e| {
                                Error::from_reason(format!("Invalid public_key hex: {}", e))
                            })?
                            .try_into()
                            .map_err(|_| {
                                Error::from_reason(
                                    "public_key must be exactly 32 bytes".to_string(),
                                )
                            })?;
                        let keypair = StaticKeypair::from_keys(secret_key, public_key);
                        NetAdapterConfig::responder(bind_addr, peer_addr, psk, keypair)
                    }
                    _ => {
                        return Err(Error::from_reason(format!(
                            "Invalid role: {}. Use 'initiator' or 'responder'",
                            net.role
                        )));
                    }
                };

                // Apply optional settings
                if let Some(reliability) = net.reliability {
                    // Fail closed, like `role` above. Mapping an
                    // unrecognized value to `None` silently downgraded
                    // delivery from acknowledged/retransmitted to
                    // fire-and-forget, so a typo like "ful" or "FULL"
                    // constructed successfully and lost data quietly.
                    net_config = net_config.with_reliability(match reliability.as_str() {
                        "none" => ReliabilityConfig::None,
                        "light" => ReliabilityConfig::Light,
                        "full" => ReliabilityConfig::Full,
                        other => {
                            return Err(Error::from_reason(format!(
                                "Invalid reliability: {}. Use 'none', 'light', or 'full'",
                                other
                            )));
                        }
                    });
                }
                if let Some(interval_ms) = net.heartbeat_interval_ms {
                    net_config = net_config
                        .with_heartbeat_interval(Duration::from_millis(interval_ms as u64));
                }
                if let Some(timeout_ms) = net.session_timeout_ms {
                    net_config =
                        net_config.with_session_timeout(Duration::from_millis(timeout_ms as u64));
                }
                if let Some(batched) = net.batched_io {
                    net_config = net_config.with_batched_io(batched);
                }
                if let Some(pool_size) = net.packet_pool_size {
                    net_config = net_config.with_pool_size(pool_size as usize);
                }

                builder = builder.adapter(AdapterConfig::Net(Box::new(net_config)));
            }
            #[cfg(not(feature = "net"))]
            {
                let _ = net;
                return Err(Error::from_reason(
                    "Net support not enabled. Rebuild with --features net".to_string(),
                ));
            }
        }
    }

    builder
        .build()
        .map_err(|e| Error::from_reason(format!("Invalid configuration: {}", e)))
}

// ============================================================================
// MeshNode bindings
// ============================================================================

#[cfg(feature = "net")]
mod mesh_bindings {
    use super::*;
    use net::adapter::net::{
        EntityKeypair, MeshNode, MeshNodeConfig, Reliability, Stream as CoreStream, StreamConfig,
        StreamError, DEFAULT_STREAM_WINDOW_BYTES,
    };
    use net::adapter::Adapter;
    use std::time::Duration;

    // ─── Stream API type bridges ─────────────────────────────────────

    /// Reliability mode for a stream. Wire value is a plain tag string:
    /// `"fire_and_forget"` (default) or `"reliable"`. Anything else
    /// errors at stream-open time.
    #[napi(object)]
    pub struct StreamOptions {
        /// Caller-chosen `u64` stream id. Stream IDs are opaque; no
        /// range has transport-level meaning. Crosses the boundary
        /// as `BigInt` so full u64 precision is preserved.
        pub stream_id: BigInt,
        /// `"fire_and_forget"` | `"reliable"`. Default: `"fire_and_forget"`.
        pub reliability: Option<String>,
        /// Initial send-credit window in bytes. Defaults to
        /// `DEFAULT_STREAM_WINDOW_BYTES` (64 KB) when unset — v2
        /// backpressure is ON out of the box. Pass `0` to restore the
        /// v1 unbounded-queue behavior for a specific stream.
        pub window_bytes: Option<u32>,
        /// Fair-scheduler weight (1 = equal share). Default: 1.
        pub fairness_weight: Option<u8>,
        /// Ride the lossy carrier: this fire-and-forget stream's packets
        /// travel on a browser session's unordered, zero-retransmit
        /// DataChannel. Refused with `reliability: "reliable"`.
        pub lossy: Option<bool>,
    }

    /// One event on a stream registered with `onStreamData`, with the
    /// peer whose SESSION decrypted it — the authenticated sender, never
    /// a value the packet carries. `poll` / `pollShard` cannot offer this:
    /// their events have no sender.
    #[napi(object)]
    pub struct StreamDataEvent {
        /// The authenticated sender's node id.
        pub peer_node_id: BigInt,
        /// The stream it arrived on.
        pub stream_id: BigInt,
        /// One event's payload.
        pub payload: Buffer,
    }

    /// Returned by `onStreamData`. `close()` stops delivery; the stream's
    /// events go back to the shard queue.
    #[napi]
    pub struct StreamDataSubscription {
        // Weak: a live subscription must not keep the node alive past
        // `shutdown()` (an outstanding strong reference makes shutdown
        // fail).
        node: std::sync::Weak<MeshNode>,
        stream_id: u64,
        registration_id: u64,
        closed: std::sync::atomic::AtomicBool,
        dropped: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    /// A subscription garbage-collected without `close()` used to keep its
    /// registration (and the stream id) for the node's lifetime, and its
    /// referenced callback kept the process alive (SDK audit 2026-10-11).
    impl Drop for StreamDataSubscription {
        fn drop(&mut self) {
            let _ = self.close();
        }
    }

    #[napi]
    impl StreamDataSubscription {
        /// The stream this subscription receives.
        #[napi(getter)]
        pub fn stream_id(&self) -> BigInt {
            BigInt::from(self.stream_id)
        }

        /// Events dropped because the JS callback fell
        /// [`STREAM_DATA_QUEUE`] events behind the peers feeding it.
        #[napi(getter)]
        pub fn dropped_events(&self) -> BigInt {
            BigInt::from(self.dropped.load(std::sync::atomic::Ordering::Relaxed))
        }

        /// Stop delivering. Idempotent; `true` only for the call that
        /// removed the registration.
        #[napi]
        pub fn close(&self) -> bool {
            if self.closed.swap(true, std::sync::atomic::Ordering::AcqRel) {
                return false;
            }
            match self.node.upgrade() {
                Some(node) => node.unregister_stream_inbound(self.stream_id, self.registration_id),
                None => false,
            }
        }
    }

    /// Most events an `onStreamData` callback may have queued. The sink
    /// runs on the mesh receive path, fed by remote peers; an unbounded
    /// queue let a peer flooding a subscribed stream grow the process
    /// without limit while the JS thread was busy (SDK audit 2026-10-11).
    /// Past the bound, events are dropped and counted (`droppedEvents`) —
    /// the same disposition the core's bounded `open_stream_inbox` takes.
    const STREAM_DATA_QUEUE: usize = 1024;

    type StreamDataTsfn = napi::threadsafe_function::ThreadsafeFunction<
        StreamDataEvent,
        (),
        StreamDataEvent,
        napi::Status,
        false,
        false,
        STREAM_DATA_QUEUE,
    >;

    /// The end of a stream with one peer, from `onStreamTerminal`.
    #[napi(object)]
    pub struct StreamTerminalEvent {
        /// The peer the stream was shared with.
        pub peer_node_id: BigInt,
        /// The stream.
        pub stream_id: BigInt,
        /// `"send_failed"`, `"receive_abandoned"`, or `"ended"` for a cause
        /// that this version does not know.
        pub cause: String,
    }

    /// Returned by `onStreamTerminal`.
    #[napi]
    pub struct StreamTerminalSubscription {
        // Weak, as in `StreamDataSubscription`.
        node: std::sync::Weak<MeshNode>,
        stream_id: u64,
        registration_id: u64,
        closed: std::sync::atomic::AtomicBool,
    }

    impl Drop for StreamTerminalSubscription {
        fn drop(&mut self) {
            let _ = self.close();
        }
    }

    #[napi]
    impl StreamTerminalSubscription {
        /// The stream this watches.
        #[napi(getter)]
        pub fn stream_id(&self) -> BigInt {
            BigInt::from(self.stream_id)
        }

        /// Stop watching. Idempotent; `true` only for the call that removed
        /// the registration.
        #[napi]
        pub fn close(&self) -> bool {
            if self.closed.swap(true, std::sync::atomic::Ordering::AcqRel) {
                return false;
            }
            self.node.upgrade().is_some_and(|node| {
                node.unregister_stream_terminal(self.stream_id, self.registration_id)
            })
        }
    }

    type StreamTerminalTsfn = napi::threadsafe_function::ThreadsafeFunction<
        StreamTerminalEvent,
        (),
        StreamTerminalEvent,
        napi::Status,
        false,
        false,
        STREAM_DATA_QUEUE,
    >;

    /// Handle to an open stream. Opaque to JS callers; pass back to
    /// `sendOnStream` / `sendWithRetry` / `sendBlocking` / `closeStream`.
    #[napi]
    pub struct NetStream {
        peer_node_id: u64,
        stream_id: u64,
        core: CoreStream,
    }

    #[napi]
    impl NetStream {
        /// The peer this stream terminates at.
        #[napi(getter)]
        pub fn peer_node_id(&self) -> BigInt {
            BigInt::from(self.peer_node_id)
        }
        /// The caller-chosen stream id.
        #[napi(getter)]
        pub fn stream_id(&self) -> BigInt {
            BigInt::from(self.stream_id)
        }
    }

    /// Snapshot of per-stream stats.
    ///
    /// u64 fields are exposed as `BigInt` so values outside the JS
    /// safe-integer range (notably `last_activity_ns`, which is
    /// Unix-epoch nanoseconds and always well above `2^53`) don't
    /// lose precision or trip the TS SDK's safe-integer guard. The
    /// u32 fields are safe as regular numbers.
    #[napi(object)]
    pub struct NetStreamStats {
        pub tx_seq: BigInt,
        pub rx_seq: BigInt,
        pub inbound_pending: BigInt,
        pub last_activity_ns: BigInt,
        pub active: bool,
        pub backpressure_events: BigInt,
        pub tx_credit_remaining: u32,
        pub tx_window: u32,
        pub credit_grants_received: BigInt,
        pub credit_grants_sent: BigInt,
    }

    /// Prefix convention for JS SDK error-class routing. The TS wrapper
    /// matches on the message prefix to re-throw a `BackpressureError`
    /// or `NotConnectedError` subclass. The rest of the message is
    /// human-readable detail. Keep these strings stable — they are part
    /// of the SDK contract.
    pub(crate) const ERR_BACKPRESSURE_PREFIX: &str = "stream would block";
    pub(crate) const ERR_NOT_CONNECTED_PREFIX: &str = "stream not connected";
    pub(crate) const ERR_SESSION_SUPERSEDED_PREFIX: &str = "stream session superseded";

    pub(crate) fn stream_error_to_napi(e: StreamError) -> Error {
        // Map each variant to a stable, prefix-sniffable message. The
        // TS `sendOnStream` wrapper (`sdk-ts`) inspects this prefix to
        // re-throw `BackpressureError` or `NotConnectedError`.
        match e {
            StreamError::Backpressure => {
                Error::from_reason(format!("{}: stream queue full", ERR_BACKPRESSURE_PREFIX))
            }
            StreamError::NotConnected => {
                Error::from_reason(format!("{}: peer session gone", ERR_NOT_CONNECTED_PREFIX))
            }
            StreamError::SessionSuperseded => Error::from_reason(format!(
                "{}: the peer's session was replaced since this stream was opened",
                ERR_SESSION_SUPERSEDED_PREFIX
            )),
            StreamError::Transport(msg) => {
                Error::from_reason(format!("stream transport error: {}", msg))
            }
            // Not prefix-sniffable on purpose: there is no retry or
            // reconnect for this, so `sdk-ts` lets it through as a
            // plain `Error` whose message carries the limit.
            StreamError::EventTooLarge { size, limit } => Error::from_reason(format!(
                "stream event too large: {} bytes exceeds the {}-byte per-event limit; \
                 nothing was sent",
                size, limit
            )),
            // `StreamError` is `#[non_exhaustive]`: a variant this
            // binding predates surfaces as a plain failure carrying
            // whatever the core said. Deliberately NOT given one of
            // the sniffable prefixes — `sdk-ts` turns those into
            // `BackpressureError` / `NotConnectedError`, i.e. into a
            // retry or a reconnect, and neither is a safe guess about
            // a condition this build cannot name.
            other => Error::from_reason(other.to_string()),
        }
    }

    pub(crate) fn stream_config_from_opts(opts: &StreamOptions) -> Result<StreamConfig> {
        let reliability = match opts.reliability.as_deref() {
            None | Some("fire_and_forget") => Reliability::FireAndForget,
            Some("reliable") => Reliability::Reliable,
            Some(other) => {
                return Err(Error::from_reason(format!(
                    "unknown reliability mode {:?}; expected \"fire_and_forget\" or \"reliable\"",
                    other
                )));
            }
        };
        let lossy = opts.lossy.unwrap_or(false);
        if lossy && reliability == Reliability::Reliable {
            return Err(Error::from_reason(
                "lossy: true needs reliability \"fire_and_forget\"; a reliable stream cannot                  ride the lossy carrier",
            ));
        }
        Ok(StreamConfig::new()
            .with_reliability(reliability)
            .with_window_bytes(opts.window_bytes.unwrap_or(DEFAULT_STREAM_WINDOW_BYTES))
            .with_fairness_weight(opts.fairness_weight.unwrap_or(1))
            .with_lossy(lossy))
    }

    /// `MeshOptions.protectedCallLimits`. An unset field keeps its default.
    #[napi(object)]
    pub struct ProtectedCallLimitsJs {
        /// Active calls in all. Default 4096.
        pub max_active_node: Option<u32>,
        /// Active calls per caller. Default 256.
        pub max_active_per_caller: Option<u32>,
        /// Active calls per external organization. Default 512.
        pub max_active_per_org: Option<u32>,
    }

    /// `MeshOptions.admissionReplay`. An unset field keeps its default; an
    /// inconsistent set is refused when the node is created.
    #[napi(object)]
    pub struct AdmissionReplayJs {
        /// Calls remembered in all.
        pub max_entries: Option<u32>,
        /// Calls remembered per caller. Must be below `maxEntries`.
        pub max_entries_per_caller: Option<u32>,
        /// Room only this node's own organization may use.
        pub owner_reserved_entries: Option<u32>,
        /// Calls remembered per external organization.
        pub max_entries_per_external_org: Option<u32>,
        /// How full the guard must be, in percent, before the per-caller
        /// and per-organization limits apply. 0 applies them always.
        pub fair_share_from_percent: Option<u32>,
    }

    /// Configuration for creating a MeshNode.
    #[napi(object)]
    pub struct MeshOptions {
        /// Local bind address (e.g., "127.0.0.1:9000")
        pub bind_addr: String,
        /// Hex-encoded 32-byte pre-shared key
        pub psk: String,
        /// Heartbeat interval in milliseconds (default: 5000)
        pub heartbeat_interval_ms: Option<u32>,
        /// Session timeout in milliseconds (default: 30000)
        pub session_timeout_ms: Option<u32>,
        /// Number of inbound shards (default: 4)
        pub num_shards: Option<u32>,
        /// Capability-index GC sweep interval in milliseconds.
        /// Default: 60_000. Shorter values make TTL-driven eviction
        /// more responsive at the cost of extra CPU.
        pub capability_gc_interval_ms: Option<u32>,
        /// Record the peers this node dials in this file, keep them
        /// attached, and redial them when a node starts on the same file
        /// again (reconnection after a restart). Holds node ids, Noise
        /// public keys and addresses only. Register handlers before
        /// `start()` so a restarted node never advertises itself before it
        /// can serve.
        pub peer_store: Option<String>,
        /// Drop inbound `CapabilityAnnouncement` packets without a
        /// signature. Default: false. Signature *validity* is not
        /// yet enforced; this is presence-only policy today.
        pub require_signed_capabilities: Option<bool>,
        /// Announce this node's capabilities as signed entry parts
        /// (capability parts), so a set larger than one packet can be
        /// published. Unset = the core default (on since the transition
        /// release; `false` restores the one-packet announcement).
        pub capability_parts: Option<bool>,
        /// The most event bytes held for the receive calls. Past it, a
        /// reliable event waits with its sender, which sends it again, and
        /// a fire-and-forget one is dropped. Default 64 MiB; must be
        /// greater than 0.
        pub inbound_queue_bytes: Option<i64>,
        /// The ids of the nodes that vote on exclusive island claims, the
        /// same on every node of the mesh. Unset: the host of an island
        /// decides alone.
        pub island_voters: Option<Vec<BigInt>>,
        /// How many protected (org-admitted) calls to this node may be
        /// active at once. A call holds its slot until its handler returns.
        pub protected_call_limits: Option<ProtectedCallLimitsJs>,
        /// The size of the replay guard protected calls pass through. It
        /// remembers each call for about 330 s, so a cap of N admits about
        /// N / 330 calls a second, sustained.
        pub admission_replay: Option<AdmissionReplayJs>,
        /// Pin this node to a specific subnet. Defaults to
        /// `SubnetId::GLOBAL` (no restriction). Visibility checks on
        /// publish + subscribe compare against this value.
        pub subnet: Option<crate::subnets::SubnetIdJs>,
        /// Policy applied to inbound `CapabilityAnnouncement`s to
        /// derive each peer's subnet. `None` disables per-peer
        /// subnet tracking.
        pub subnet_policy: Option<crate::subnets::SubnetPolicyJs>,
        /// 32-byte ed25519 seed. When set, the mesh derives its
        /// keypair (and therefore its `entity_id` + stable
        /// `node_id`) from these bytes instead of generating
        /// ephemeral ones. Treat as secret material.
        ///
        /// A seeded node also derives its Noise static key (its
        /// `publicKey()`, the key in its rendezvous string) from this
        /// seed unless `noiseStaticKey` is set, so peers that paired
        /// with it can still reach it after a restart.
        pub identity_seed: Option<Buffer>,
        /// 32-byte Noise (X25519) static private key — any 32 random
        /// bytes, stored by the caller. Keeps `publicKey()` stable
        /// across restarts independently of the identity. Leave unset
        /// to derive it from `identitySeed` (or, with no seed, to get a
        /// fresh key per process). Treat as secret material.
        pub noise_static_key: Option<Buffer>,
        /// Pin this mesh's publicly-advertised reflex to the
        /// supplied external `"ip:port"`. Classification is
        /// skipped; the node starts in `nat:open` and advertises
        /// this address on capability announcements.
        ///
        /// Use for port-forwarded servers (operator knows the
        /// external address) and stage-4 UPnP / NAT-PMP
        /// integration. **Optimization, not correctness** —
        /// nodes without an override still reach every peer via
        /// the routed-handshake path.
        ///
        /// Silently ignored when the Rust cdylib was built
        /// without `--features nat-traversal`.
        pub reflex_override: Option<String>,
        /// Opt into opportunistic UPnP-IGD / NAT-PMP / PCP port
        /// mapping at `start()` time. When `true`, the mesh
        /// spawns a port-mapping task that probes NAT-PMP + UPnP,
        /// installs a mapping against the operator's router on
        /// success, pins the reflex to the mapped external, and
        /// renews every 30 min.
        ///
        /// **Optimization, not correctness.** Safe to set
        /// `true` on any network — the task degrades cleanly
        /// when no router responds.
        ///
        /// Silently ignored when the Rust cdylib was built
        /// without `--features port-mapping`.
        pub try_port_mapping: Option<bool>,
        /// Enable the background direct-path upgrade: once a
        /// session to a peer is established via a relay, the mesh
        /// opportunistically re-handshakes over a direct path and
        /// migrates the session, cutting relay hops out of the
        /// data plane. The swap is guarded by a migration
        /// contract (lower-id initiator, compare-and-swap
        /// install, busy-session deferral) so in-flight work is
        /// never dropped.
        ///
        /// **Optimization, not correctness** — traffic rides the
        /// relay until (and unless) a direct path lands. Default
        /// `true`; pass `false` to pin traffic to the relay path.
        /// Silently ignored when the binding was built without
        /// `--features nat-traversal`.
        pub auto_direct_upgrade: Option<bool>,
        /// Opt out of channel authorization: when `true`, no
        /// `ChannelConfigRegistry` is installed on the node, so
        /// membership/subscribe requests aren't gated against
        /// per-channel config (any channel is reachable). Default
        /// `false` — the registry is installed and unconfigured
        /// channels are rejected with `UnknownChannel`.
        ///
        /// Required for dynamic-channel surfaces whose channels
        /// aren't pre-registered — notably `publishTools` (the
        /// served tools + describe service ride dynamically-named
        /// channels). Mirrors the Python binding's
        /// `permissive_channels`. Leave `false` for
        /// production nodes that pre-register their channels.
        pub permissive_channels: Option<bool>,
        /// Subnet AUTHORITY trust anchors (SSDK §3.3) — one per
        /// authority; empty root sets, duplicates, and zero lifetimes
        /// fail before the node exists. An empty overall list means
        /// every protected subnet assertion fails closed. Requires an
        /// `org`-feature build.
        /// Turn the capability-sensing plane on (it ships dark). Required
        /// for `sensingWatch` and `sensingProvide`.
        pub enable_sensing: Option<bool>,
        /// Path of the file holding this node's sensing boot counter. Each
        /// mesh start reads, increments and durably rewrites it before the
        /// node exists, so a provider never signs two boots under one
        /// incarnation. Required for `sensingProvide`, which also needs a
        /// durable `identitySeed`. Keep it beside the identity material.
        /// Requires an `org`-feature build.
        pub sensing_incarnation_path: Option<String>,
        pub subnet_authorities: Option<Vec<crate::subnet::SubnetAuthorityConfigJs>>,
        /// This node's own SECURITY attachment point — the local
        /// topology coordinate credentials are checked against.
        /// Distinct from `subnet` above (unauthenticated routing
        /// state); omitting it preserves the core compatibility
        /// fallback, which protected deployments should not rely on.
        pub subnet_attachment: Option<crate::subnet::SubnetPathJs>,
        /// Treat an ordinary configured channel as a subnet
        /// control-fact ARRIVAL path. Confers no authority — facts
        /// verify by signature regardless of how they arrive.
        pub subnet_control_channel: Option<String>,
        /// NAMED subnet exports (SSDK §3.3): provider-local labels
        /// resolved ONCE here into checked bindings and retained
        /// beside this handle; `serveSubnetExported` registers against
        /// a name and constructs no authority objects. Empty or
        /// duplicate names fail before the node exists.
        pub subnet_exports: Option<Vec<crate::subnet::SubnetNamedExportJs>>,
    }

    /// JS-facing channel config, mirroring the core `ChannelConfig`
    /// field-for-field. v1 does not expose `publishCaps` /
    /// Channel registration config. `publishCaps` / `subscribeCaps`
    /// are capability filters enforced at subscribe time + before
    /// the publish fan-out; `requireToken` gates on a valid
    /// `PermissionToken`. See `docs/internal/plans/CHANNEL_AUTH_PLAN.md`.
    #[napi(object)]
    pub struct ChannelConfigJs {
        /// Canonical channel name. Crosses the boundary as a string
        /// (not the u16 hash) to avoid ACL bypass via collision.
        pub name: String,
        /// `"subnet-local" | "parent-visible" | "exported" | "global"`.
        /// Default `"global"`.
        pub visibility: Option<String>,
        /// Default reliability for streams on this channel.
        pub reliable: Option<bool>,
        /// When true, subscribers must present a valid
        /// `PermissionToken` whose subject matches their entity id.
        pub require_token: Option<bool>,
        /// Priority (0 = lowest).
        pub priority: Option<u8>,
        /// Rate cap in packets per second.
        pub max_rate_pps: Option<u32>,
        /// Capability filter the publisher itself must satisfy
        /// before fan-out. Rejected with a `channel:` error on
        /// mismatch.
        pub publish_caps: Option<crate::capabilities::CapabilityFilterJs>,
        /// Capability filter each subscriber must satisfy. Rejected
        /// as `Unauthorized` on mismatch.
        pub subscribe_caps: Option<crate::capabilities::CapabilityFilterJs>,
        /// Root(s) of trust for token authorization: 32-byte entity ids
        /// whose signature may root a presented token chain. Setting
        /// this turns on `requireToken` and anchors the channel — a
        /// chain is only honored if its root link was issued by one of
        /// these entities. `requireToken: true` with no `tokenRoots`
        /// fails every authorization closed (no authority to anchor
        /// to), so prefer this to `requireToken` alone.
        pub token_roots: Option<Vec<Buffer>>,
    }

    impl ChannelConfigJs {
        fn into_core(self) -> Result<net::adapter::net::ChannelConfig> {
            let name = net::adapter::net::ChannelName::new(&self.name)
                .map_err(|e| Error::from_reason(format!("channel: invalid name: {}", e)))?;
            let mut cfg =
                net::adapter::net::ChannelConfig::new(net::adapter::net::ChannelId::new(name));
            if let Some(v) = self.visibility {
                cfg = cfg.with_visibility(parse_visibility(&v)?);
            }
            if let Some(r) = self.reliable {
                cfg = cfg.with_reliable(r);
            }
            if let Some(req) = self.require_token {
                cfg = cfg.with_require_token(req);
            }
            if let Some(roots) = self.token_roots {
                let mut parsed = Vec::with_capacity(roots.len());
                for buf in roots {
                    let arr: [u8; 32] = buf.as_ref().try_into().map_err(|_| {
                        Error::from_reason(format!(
                            "channel: token_roots entry must be 32 bytes, got {}",
                            buf.len()
                        ))
                    })?;
                    parsed.push(net::adapter::net::identity::EntityId::from_bytes(arr));
                }
                cfg = cfg.with_token_roots(parsed);
            }
            if let Some(p) = self.priority {
                cfg = cfg.with_priority(p);
            }
            if let Some(pps) = self.max_rate_pps {
                cfg = cfg.with_rate_limit(pps);
            }
            if let Some(filter) = self.publish_caps {
                cfg =
                    cfg.with_publish_caps(crate::capabilities::capability_filter_from_js(filter)?);
            }
            if let Some(filter) = self.subscribe_caps {
                cfg = cfg
                    .with_subscribe_caps(crate::capabilities::capability_filter_from_js(filter)?);
            }
            Ok(cfg)
        }
    }

    fn parse_visibility(s: &str) -> Result<net::adapter::net::Visibility> {
        use net::adapter::net::Visibility;
        match s {
            "subnet-local" => Ok(Visibility::SubnetLocal),
            "parent-visible" => Ok(Visibility::ParentVisible),
            "exported" => Ok(Visibility::Exported),
            "global" => Ok(Visibility::Global),
            _ => Err(Error::from_reason(format!(
                "channel: invalid visibility {:?} (expected subnet-local | parent-visible | exported | global)",
                s
            ))),
        }
    }

    /// Publish-fanout config, mirror of the core `PublishConfig`.
    #[napi(object, object_from_js = true)]
    #[derive(Default)]
    pub struct PublishConfigJs {
        /// `"reliable" | "fire_and_forget"`. Default `"fire_and_forget"`.
        pub reliability: Option<String>,
        /// `"best_effort" | "fail_fast" | "collect"`. Default
        /// `"best_effort"`.
        pub on_failure: Option<String>,
        /// Max concurrent per-peer sends. Default 32.
        pub max_inflight: Option<u32>,
        /// How long to wait for a subscriber whose send window is full,
        /// before it counts as failed; 0 never waits. Default: 5000 when
        /// reliable, 0 when fire-and-forget.
        pub max_wait_ms: Option<u32>,
    }

    impl PublishConfigJs {
        fn into_core(self) -> Result<net::adapter::net::PublishConfig> {
            use net::adapter::net::{OnFailure, PublishConfig, Reliability};
            let mut cfg = PublishConfig {
                reliability: Reliability::FireAndForget,
                on_failure: OnFailure::BestEffort,
                max_inflight: 32,
                max_wait: self
                    .max_wait_ms
                    .map(|ms| std::time::Duration::from_millis(ms.into())),
            };
            if let Some(r) = self.reliability {
                cfg.reliability = match r.as_str() {
                    "reliable" => Reliability::Reliable,
                    "fire_and_forget" => Reliability::FireAndForget,
                    other => {
                        return Err(Error::from_reason(format!(
                            "channel: invalid reliability {:?}",
                            other
                        )));
                    }
                };
            }
            if let Some(f) = self.on_failure {
                cfg.on_failure = match f.as_str() {
                    "best_effort" => OnFailure::BestEffort,
                    "fail_fast" => OnFailure::FailFast,
                    "collect" => OnFailure::Collect,
                    other => {
                        return Err(Error::from_reason(format!(
                            "channel: invalid on_failure {:?}",
                            other
                        )));
                    }
                };
            }
            if let Some(n) = self.max_inflight {
                cfg.max_inflight = n as usize;
            }
            Ok(cfg)
        }
    }

    /// Per-peer report returned by `publish`.
    #[napi(object)]
    pub struct PublishReportJs {
        /// Total subscribers the publisher attempted to reach.
        pub attempted: u32,
        /// Subscribers that received the payload.
        pub delivered: u32,
        /// Per-peer errors. Each entry is `{ nodeId, message }`.
        pub errors: Vec<PublishFailureJs>,
    }

    #[napi(object)]
    pub struct PublishFailureJs {
        pub node_id: BigInt,
        pub message: String,
    }

    impl PublishReportJs {
        fn from_core(report: net::adapter::net::PublishReport) -> Self {
            PublishReportJs {
                attempted: report.attempted as u32,
                delivered: report.delivered as u32,
                errors: report
                    .errors
                    .into_iter()
                    .map(|(id, e)| PublishFailureJs {
                        node_id: BigInt::from(id),
                        message: format!("{}", e),
                    })
                    .collect(),
            }
        }
    }

    use crate::common::bigint_u64 as bigint_u64_lossless;

    /// Translate an `AdapterError` from a channel operation into a
    /// napi `Error`, tagging `"channel:"` prefixed messages so the
    /// SDK-ts layer can classify them into `ChannelError` /
    /// `ChannelAuthError`.
    fn map_channel_adapter_error(err: net::error::AdapterError) -> Error {
        use net::error::AdapterError;
        if let AdapterError::Connection(ref msg) = err {
            let prefix = "membership request rejected: ";
            if let Some(tail) = msg.strip_prefix(prefix) {
                // Classify rejection reasons for typed SDK errors.
                let reason = tail.trim();
                if reason == "Some(Unauthorized)" {
                    return Error::from_reason("channel: unauthorized".to_string());
                }
                if reason == "Some(UnknownChannel)" {
                    return Error::from_reason("channel: unknown channel".to_string());
                }
                if reason == "Some(RateLimited)" {
                    return Error::from_reason("channel: rate limited".to_string());
                }
                if reason == "Some(TooManyChannels)" {
                    return Error::from_reason("channel: too many channels".to_string());
                }
                if reason == "Some(IdentityNotEstablished)" {
                    // Distinct from `unauthorized`: the credential was
                    // never evaluated. The publisher has no
                    // authenticated entity for this session's peer to
                    // bind the chain's leaf to.
                    return Error::from_reason(
                        "channel: identity not established for this session".to_string(),
                    );
                }
                return Error::from_reason(format!("channel: rejected ({})", reason));
            }
        }
        Error::from_reason(format!("channel: {}", err))
    }

    /// A multi-peer mesh node for Node.js.
    ///
    /// Manages encrypted connections to multiple peers over a single
    /// UDP socket with automatic failure detection and rerouting.
    ///
    /// ```typescript
    /// import { NetMesh } from '@net-mesh/core';
    ///
    /// const node = await NetMesh.create({
    ///   bindAddr: '127.0.0.1:9000',
    ///   psk: '0'.repeat(64), // 32-byte hex
    /// });
    ///
    /// console.log('public key:', node.publicKey());
    ///
    /// await node.connect('127.0.0.1:9001', peerPubkey, 0x2222);
    /// node.start();
    ///
    /// node.pushTo('127.0.0.1:9001', Buffer.from('{"token":"hi"}'));
    ///
    /// const events = await node.poll(100);
    ///
    /// await node.shutdown();
    /// ```
    #[napi]
    pub struct NetMesh {
        node: Arc<ArcSwapOption<MeshNode>>,
        /// The Tokio runtime this mesh was created on, captured in
        /// `create()`.
        ///
        /// `create()` is `async`, so napi-rs invokes it *inside* the
        /// napi runtime and `Handle::current()` there is exactly the
        /// runtime the mesh's background tasks live on. Synchronous
        /// `#[napi]` methods run on the JS thread instead, which is
        /// not a Tokio worker — `Handle::current()` panics there
        /// ("there is no reactor running"). So sync methods that
        /// register work spawning tasks (nRPC serve) clone this
        /// handle and `.enter()` it rather than asking for a current
        /// one. Runtime ownership stays with the binding; nothing
        /// downstream constructs a private runtime or guesses.
        #[cfg_attr(not(feature = "cortex"), allow(dead_code))]
        runtime: tokio::runtime::Handle,
        /// Channel config registry shared with the underlying MeshNode.
        /// `register_channel` inserts here; the node's membership ACL
        /// path reads from this same registry.
        channel_configs: Arc<net::adapter::net::ChannelConfigRegistry>,
        /// Rotating start shard for [`Self::poll`]. Without it the
        /// sweep restarts at shard 0 on every call and stops once
        /// `limit` is filled, so a continuously-fed shard 0 starves
        /// every later shard — the same invisibility the shard-0-only
        /// poll had, in a thinner disguise. Mirrors the Rust SDK's
        /// `Mesh::recv` cursor.
        recv_cursor: Arc<std::sync::atomic::AtomicU16>,
        /// The immutable named-export map resolved at `create()`
        /// (SSDK §3.3) — the checked map this binding retains beside
        /// its `Arc<MeshNode>`, exactly as the plan orders. Empty when
        /// no `subnetExports` were configured.
        #[cfg(feature = "org")]
        #[cfg_attr(test, allow(dead_code))]
        subnet_exports: Arc<net_sdk::subnet::NamedSubnetExports>,
        /// The organization identity the A2A requester verbs present to a
        /// PROTECTED provider (`setA2aOrgCaller`). A slot on the native mesh,
        /// not on an SDK `Mesh`, because every requester verb builds a fresh
        /// SDK `Mesh` over the live node — sharing the node is not sharing
        /// this slot (NODE_A2A_PAID_ADMISSION_PLAN.md WS-C, review R6).
        #[cfg(all(feature = "a2a", feature = "org"))]
        #[cfg_attr(test, allow(dead_code))]
        a2a_org_caller: Arc<parking_lot::Mutex<A2aOrgCallerSlot>>,
        /// What keeps a `joinOpen` node on its mesh, until `shutdown`.
        #[cfg(feature = "delegation")]
        open_mesh: parking_lot::Mutex<Option<net_sdk::enrollment::local::OpenMeshLink>>,
    }

    /// The `setA2aOrgCaller` slot: the installed org client, and a
    /// generation every install (including a clear) advances.
    ///
    /// The generation is what lets a refused `shutdown()` put back the
    /// identity it released without overriding a newer intent: an empty
    /// slot cannot say whether `shutdown()` emptied it or a concurrent
    /// `setA2aOrgCaller(null)` did, and restoring over the latter would
    /// leave the mesh identified after an explicit clear.
    #[cfg(all(feature = "a2a", feature = "org"))]
    #[derive(Default)]
    pub(crate) struct A2aOrgCallerSlot {
        client: Option<Arc<net_sdk::org::OrgClient>>,
        generation: u64,
    }

    #[cfg(all(feature = "a2a", feature = "org"))]
    impl A2aOrgCallerSlot {
        /// The installed client, for a requester verb.
        pub(crate) fn client(&self) -> Option<Arc<net_sdk::org::OrgClient>> {
            self.client.clone()
        }

        /// Install (or clear, with `None`) — the user's intent, so it
        /// advances the generation.
        pub(crate) fn install(&mut self, client: Option<Arc<net_sdk::org::OrgClient>>) {
            self.client = client;
            self.generation = self.generation.wrapping_add(1);
        }
    }

    #[napi]
    impl NetMesh {
        /// Create a new mesh node.
        #[napi(factory)]
        pub async fn create(options: MeshOptions) -> Result<NetMesh> {
            let bind_addr: std::net::SocketAddr = options
                .bind_addr
                .parse()
                .map_err(|e| Error::from_reason(format!("invalid bind address: {}", e)))?;

            let psk_bytes = hex::decode(&options.psk)
                .map_err(|e| Error::from_reason(format!("invalid PSK hex: {}", e)))?;
            if psk_bytes.len() != 32 {
                return Err(Error::from_reason("PSK must be 32 bytes (64 hex chars)"));
            }
            let mut psk = [0u8; 32];
            psk.copy_from_slice(&psk_bytes);

            let mut config = MeshNodeConfig::new(bind_addr, psk);
            if let Some(ms) = options.heartbeat_interval_ms {
                config = config.with_heartbeat_interval(Duration::from_millis(ms as u64));
            }
            if let Some(ms) = options.session_timeout_ms {
                config = config.with_session_timeout(Duration::from_millis(ms as u64));
            }
            if let Some(path) = options.peer_store.as_ref() {
                config = config.with_peer_store(path);
            }
            if let Some(n) = options.num_shards {
                let n = u16::try_from(n).map_err(|_| {
                    Error::from_reason(format!("num_shards must be in [0, 65535]; got {}", n))
                })?;
                config = config.with_num_shards(n);
            }
            if let Some(ms) = options.capability_gc_interval_ms {
                config = config.with_capability_gc_interval(Duration::from_millis(ms as u64));
            }
            if let Some(b) = options.require_signed_capabilities {
                config = config.with_require_signed_capabilities(b);
            }
            if let Some(b) = options.capability_parts {
                config = config.with_capability_parts(b);
            }
            if let Some(bytes) = options.inbound_queue_bytes {
                // With 0 the node would drop everything sent to it.
                let bytes = usize::try_from(bytes)
                    .ok()
                    .filter(|bytes| *bytes > 0)
                    .ok_or_else(|| {
                        Error::from_reason("inboundQueueBytes must be greater than zero")
                    })?;
                config = config.with_inbound_queue_bytes(bytes);
            }
            if let Some(voters) = options.island_voters {
                let voters = voters
                    .into_iter()
                    .map(crate::common::bigint_u64)
                    .collect::<Result<Vec<u64>>>()?;
                config = config.with_island_voters(voters);
            }
            // `MeshNode::new` validates both sets of limits.
            #[cfg(feature = "cortex")]
            if let Some(set) = options.protected_call_limits {
                let mut limits = config.protected_call_limits;
                if let Some(n) = set.max_active_node {
                    limits.max_active_node = n as usize;
                }
                if let Some(n) = set.max_active_per_caller {
                    limits.max_active_per_caller = n as usize;
                }
                if let Some(n) = set.max_active_per_org {
                    limits.max_active_per_org = n as usize;
                }
                config = config.with_protected_call_limits(limits);
            }
            #[cfg(not(feature = "cortex"))]
            if options.protected_call_limits.is_some() {
                return Err(Error::from_reason(
                    "protectedCallLimits requires a `cortex`-feature build",
                ));
            }
            if let Some(set) = options.admission_replay {
                let mut replay = config.admission_replay;
                if let Some(n) = set.max_entries {
                    replay.max_entries = n as usize;
                }
                if let Some(n) = set.max_entries_per_caller {
                    replay.max_entries_per_caller = n as usize;
                }
                if let Some(n) = set.owner_reserved_entries {
                    replay.owner_reserved_entries = n as usize;
                }
                if let Some(n) = set.max_entries_per_external_org {
                    replay.max_entries_per_external_org = n as usize;
                }
                if let Some(n) = set.fair_share_from_percent {
                    replay.fair_share_from_percent = u8::try_from(n).map_err(|_| {
                        Error::from_reason("fairShareFromPercent must be below 100")
                    })?;
                }
                config = config.with_admission_replay_config(replay);
            }
            if let Some(id_js) = options.subnet {
                let id = crate::subnets::subnet_id_from_js(id_js)?;
                config = config.with_subnet(id);
            }
            if let Some(policy_js) = options.subnet_policy {
                let policy = std::sync::Arc::new(crate::subnets::subnet_policy_from_js(policy_js)?);
                config = config.with_subnet_policy(policy);
            }
            #[cfg(feature = "nat-traversal")]
            if let Some(external_str) = options.reflex_override.as_deref() {
                let external: std::net::SocketAddr = external_str
                    .parse()
                    .map_err(|e| Error::from_reason(format!("invalid reflex_override: {e}")))?;
                config = config.with_reflex_override(external);
            }
            #[cfg(feature = "port-mapping")]
            if options.try_port_mapping == Some(true) {
                config = config.with_try_port_mapping(true);
            }
            // `if let`, not `== Some(true)`: the flag defaults on, so
            // `autoDirectUpgrade: false` must reach the core config
            // rather than being swallowed as "not opted in".
            #[cfg(feature = "nat-traversal")]
            if let Some(enabled) = options.auto_direct_upgrade {
                config = config.with_auto_direct_upgrade(enabled);
            }

            // SSDK S4a — the subnet AUTHORITY plane. Conversion + validation
            // happen through the frozen Rust DTOs BEFORE the node exists; the
            // checked named-export map is retained beside this handle below.
            // A build without the SDK dependency refuses loudly rather than
            // silently ignoring authority configuration (plan §6.5).
            #[cfg(not(feature = "org"))]
            if options.subnet_authorities.is_some()
                || options.subnet_attachment.is_some()
                || options.subnet_control_channel.is_some()
                || options.subnet_exports.is_some()
            {
                return Err(Error::from_reason(
                    "subnet authority configuration requires an `org`-feature build of \
                     @net-mesh/core",
                ));
            }
            #[cfg(feature = "org")]
            let subnet_exports = {
                let construction = crate::subnet::convert_subnet_construction(
                    options.subnet_authorities.as_deref().unwrap_or(&[]),
                    options.subnet_attachment.as_ref(),
                    options.subnet_control_channel.as_deref(),
                    options.subnet_exports.as_deref().unwrap_or(&[]),
                )?;
                for authority in construction.authorities {
                    config = config.with_subnet_authority(authority);
                }
                if let Some(attachment) = construction.attachment {
                    // Direct field write — the core deliberately has no
                    // `with_subnet_attachment` (the `configured_identity`
                    // precedent).
                    config.subnet_attachment = Some(attachment);
                }
                if let Some(channel) = construction.control_channel {
                    config = config.with_subnet_control_channel(channel);
                }
                Arc::new(construction.exports)
            };

            // Capability sensing (completion plan B1). The boot counter is
            // persisted BEFORE the node exists, exactly as the Rust SDK's
            // `MeshBuilder::sensing_incarnation` contract requires.
            if options.enable_sensing == Some(true) {
                config = config.with_sensing_coalescing(true);
            }
            #[cfg(not(feature = "org"))]
            if options.sensing_incarnation_path.is_some() {
                return Err(Error::from_reason(
                    "sensing_incarnation_path requires an `org`-feature build of @net-mesh/core",
                ));
            }
            #[cfg(feature = "org")]
            if let Some(path) = options.sensing_incarnation_path.clone() {
                // The durable counter transaction does blocking file I/O
                // (read, write, fsync, rename): off the async worker.
                let worker_path = path.clone();
                let incarnation = tokio::task::spawn_blocking(move || {
                    net_sdk::sensing::next_incarnation(&mut net_sdk::sensing::FileIncarnation::new(
                        worker_path,
                    ))
                })
                .await
                .map_err(|e| Error::from_reason(format!("sensing incarnation worker failed: {e}")))?
                .map_err(|e| {
                    Error::from_reason(format!(
                        "sensing incarnation at {path:?} is unavailable: {e}"
                    ))
                })?;
                config = config.with_sensing_incarnation(incarnation);
            }
            // OSDK-L N: an explicitly supplied seed IS a configured identity.
            // The org facade refuses to bind credentials to a generated
            // fallback, so this provenance must be recorded here exactly as
            // `MeshBuilder::identity` records it on the Rust side — otherwise a
            // Node caller who supplied a seed would be refused as ephemeral.
            config.configured_identity = options.identity_seed.is_some();

            let identity = match options.identity_seed {
                Some(seed) => {
                    let bytes: &[u8] = seed.as_ref();
                    if bytes.len() != 32 {
                        return Err(Error::from_reason(format!(
                            "identity_seed must be 32 bytes, got {}",
                            bytes.len()
                        )));
                    }
                    let mut arr = [0u8; 32];
                    arr.copy_from_slice(bytes);
                    EntityKeypair::from_bytes(arr)
                }
                None => EntityKeypair::generate(),
            };

            // Noise static key: an explicit one wins. Without it,
            // `MeshNode::new` derives one from a seeded (configured)
            // identity, so the node's rendezvous address survives a
            // restart, and otherwise generates a fresh key.
            if let Some(key) = options.noise_static_key {
                let bytes: &[u8] = key.as_ref();
                let arr: [u8; 32] = bytes.try_into().map_err(|_| {
                    Error::from_reason(format!(
                        "noise_static_key must be 32 bytes, got {}",
                        bytes.len()
                    ))
                })?;
                config = config.with_static_key(NoiseStaticKey::from_private(arr));
            }

            let mut node = MeshNode::new(identity, config)
                .await
                .map_err(|e| Error::from_reason(format!("MeshNode creation failed: {}", e)))?;

            // Install a shared ChannelConfigRegistry so `register_channel`
            // can insert without needing `&mut NetMesh`. `permissiveChannels`
            // opts out: no registry on the node → no membership ACL (matching
            // the Rust integration-test default), which dynamic-channel
            // surfaces like `publishTools` need. The `NetMesh` keeps the
            // registry either way — `register_channel` / `channelConfigsArc`
            // read it; in permissive mode it's just detached from the node.
            let channel_configs = Arc::new(net::adapter::net::ChannelConfigRegistry::new());
            if !options.permissive_channels.unwrap_or(false) {
                node.set_channel_configs(channel_configs.clone());
            }
            // Always install a TokenCache — channel auth needs one to
            // supply the RevocationRegistry and clock-skew tolerance,
            // and `require_token` channels reject outright without it.
            //
            // It is NOT where subscriber-presented tokens land: those
            // ride the wire, are verified inline against the channel's
            // `token_roots`, and are retained as chains. What this
            // cache holds is the local node's own credentials — e.g.
            // the PUBLISH token the publish path looks up. Callers that
            // want to pre-seed those use `installToken` on a
            // caller-side `Identity` built from the same
            // `identity_seed`.
            node.set_token_cache(Arc::new(net::adapter::net::identity::TokenCache::new()));

            Ok(NetMesh {
                node: Arc::new(ArcSwapOption::from_pointee(node)),
                // Captured here, and only here: this `async fn` is the
                // one place in the binding guaranteed to be running on
                // the napi runtime.
                runtime: tokio::runtime::Handle::current(),
                channel_configs,
                recv_cursor: Arc::new(std::sync::atomic::AtomicU16::new(0)),
                #[cfg(feature = "org")]
                subnet_exports,
                #[cfg(all(feature = "a2a", feature = "org"))]
                a2a_org_caller: Arc::new(parking_lot::Mutex::new(A2aOrgCallerSlot::default())),
                #[cfg(feature = "delegation")]
                open_mesh: parking_lot::Mutex::new(None),
            })
        }

        /// The node of `NetMesh.joinOpen`, inside the napi runtime.
        #[cfg(feature = "delegation")]
        #[cfg_attr(test, allow(dead_code))]
        pub(crate) fn from_open(joined: net_sdk::enrollment::local::OpenMeshNode) -> Self {
            Self {
                node: Arc::new(ArcSwapOption::new(Some(joined.mesh.node_arc()))),
                runtime: tokio::runtime::Handle::current(),
                channel_configs: joined.mesh.channel_configs_arc(),
                recv_cursor: Arc::new(std::sync::atomic::AtomicU16::new(0)),
                #[cfg(feature = "org")]
                subnet_exports: Default::default(),
                #[cfg(all(feature = "a2a", feature = "org"))]
                a2a_org_caller: Arc::new(parking_lot::Mutex::new(A2aOrgCallerSlot::default())),
                open_mesh: parking_lot::Mutex::new(Some(joined.link)),
            }
        }

        /// What keeps a `joinOpen` node on its mesh.
        #[cfg(feature = "delegation")]
        #[cfg_attr(test, allow(dead_code))]
        pub(crate) fn open_mesh_link(
            &self,
        ) -> &parking_lot::Mutex<Option<net_sdk::enrollment::local::OpenMeshLink>> {
            &self.open_mesh
        }

        /// Get this node's Noise public key (hex-encoded).
        #[napi]
        pub fn public_key(&self) -> Result<String> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(hex::encode(node.public_key()))
        }

        /// This node's actual bound socket address (`"ip:port"`). With
        /// `bindAddr: "127.0.0.1:0"` the OS assigns the port; read it here to
        /// hand to a peer's `connect(...)`. Mirrors the Python `local_addr`.
        #[napi]
        pub fn local_addr(&self) -> Result<String> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node.local_addr().to_string())
        }

        /// Get this node's ID. Returned as `BigInt` so full u64
        /// precision is preserved — keypair-derived node_ids
        /// routinely exceed `Number.MAX_SAFE_INTEGER`.
        #[napi]
        pub fn node_id(&self) -> Result<BigInt> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(BigInt::from(node.node_id()))
        }

        /// Get this node's ed25519 entity id (32 bytes — the same
        /// value as `new Identity(seed).entityId` when the mesh was
        /// constructed with `identitySeed = seed`).
        #[napi]
        pub fn entity_id(&self) -> Result<Buffer> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(Buffer::from(node.entity_id().as_bytes().to_vec()))
        }

        /// Connect to a peer (initiator side).
        #[napi]
        pub async fn connect(
            &self,
            peer_addr: String,
            peer_public_key: String,
            peer_node_id: BigInt,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let addr: std::net::SocketAddr = peer_addr
                .parse()
                .map_err(|e| Error::from_reason(format!("invalid peer address: {}", e)))?;

            let pubkey_bytes = hex::decode(&peer_public_key)
                .map_err(|e| Error::from_reason(format!("invalid public key hex: {}", e)))?;
            if pubkey_bytes.len() != 32 {
                return Err(Error::from_reason("public key must be 32 bytes"));
            }
            let mut pubkey = [0u8; 32];
            pubkey.copy_from_slice(&pubkey_bytes);

            let peer_node_id = crate::common::bigint_u64(peer_node_id)?;
            node.connect(addr, &pubkey, peer_node_id)
                .await
                .map_err(|e| Error::from_reason(format!("connect failed: {}", e)))?;
            Ok(())
        }

        /// Accept an incoming connection (responder side).
        #[napi]
        pub async fn accept(&self, peer_node_id: BigInt) -> Result<String> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let peer_node_id = crate::common::bigint_u64(peer_node_id)?;
            let (addr, _) = node
                .accept(peer_node_id)
                .await
                .map_err(|e| Error::from_reason(format!("accept failed: {}", e)))?;
            Ok(addr.to_string())
        }

        /// Start the receive loop, heartbeats, and router.
        ///
        /// Declared `async` so napi-rs invokes it with an active
        /// tokio runtime — `MeshNode::start()` spawns background
        /// tasks via `tokio::spawn` and panics outside a reactor.
        ///
        /// Uses `start` (like the C FFI and the Rust SDK) so
        /// the Arc-scoped lifecycle loops run too: periodic
        /// capability re-announce (with the reflex-diff
        /// re-classify trigger) and — when `autoDirectUpgrade`
        /// is set — the background direct-path upgrade.
        #[napi]
        pub async fn start(&self) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            // `try_start`, not `start`: a start refused against an
            // in-flight `accept()` used to resolve while starting
            // nothing, leaving a node that sends but never receives.
            node.try_start()
                .map_err(|e| Error::from_reason(e.to_string()))
        }

        /// Send raw bytes to a direct peer.
        #[napi]
        pub async fn push_to(
            &self,
            peer_addr: String,
            #[napi(ts_arg_type = "Buffer")] data: crate::common::JsBytes,
        ) -> Result<bool> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let addr: std::net::SocketAddr = peer_addr
                .parse()
                .map_err(|e| Error::from_reason(format!("invalid address: {}", e)))?;

            let batch = net::event::Batch {
                shard_id: 0,
                events: vec![net::event::InternalEvent::new(data.into_bytes(), 0, 0)],
                sequence_start: 0,
                process_nonce: net::event::batch_process_nonce(),
            };

            node.send_to_peer(addr, &batch)
                .await
                .map_err(|e| Error::from_reason(format!("send failed: {}", e)))?;
            Ok(true)
        }

        /// Number of shards inbound stream traffic is spread across.
        ///
        /// Inbound events land on `stream_id % numShards`, so this is
        /// what makes a targeted `pollShard` possible.
        #[napi]
        pub fn num_shards(&self) -> Result<u32> {
            let guard = self.load_node()?;
            Ok(guard.as_ref().unwrap().num_shards() as u32)
        }

        /// The inbound shard a given stream's events land on.
        #[napi]
        pub fn shard_for_stream(&self, stream_id: BigInt) -> Result<u32> {
            let guard = self.load_node()?;
            // via bigint_u64: a raw get_u64() reinterprets -5n as 5 and 2n**64n+3n as 3 (SDK audit 2026-10-11).
            let id = crate::common::bigint_u64(stream_id)?;
            Ok(guard.as_ref().unwrap().shard_for_stream(id) as u32)
        }

        /// Poll a specific inbound shard.
        ///
        /// Pair with `shardForStream` when you want one stream rather
        /// than a merge across all of them.
        #[napi]
        pub async fn poll_shard(&self, shard_id: u32, limit: u32) -> Result<Vec<StoredEvent>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let shard = u16::try_from(shard_id)
                .map_err(|_| Error::from_reason(format!("shard id {shard_id} exceeds u16")))?;
            let result = node
                .poll_shard(shard, None, limit as usize)
                .await
                .map_err(|e| Error::from_reason(format!("poll failed: {}", e)))?;
            Ok(Self::map_events(result.events))
        }

        /// Poll for received events across **every** shard, starting
        /// from a rotating one.
        ///
        /// This polled shard 0 only. Inbound traffic is placed on
        /// `stream_id % numShards`, so at the default of four shards
        /// a caller silently saw only the stream ids congruent to 0 —
        /// three quarters of ordinary stream ids were unreadable
        /// through this binding.
        ///
        /// Sweeping ascending from 0 and stopping at `limit` is that
        /// same invisibility in a thinner disguise: a shard 0 that can
        /// fill the limit by itself means shards 1..n are never
        /// reached, so a quiet stream stays unread for as long as the
        /// busy one keeps up. The start shard advances once per call,
        /// which bounds that wait at `numShards` calls. Consequence
        /// worth knowing: events are not returned in shard order, and
        /// the starting shard differs between calls — pair
        /// `pollShard` with `shardForStream` when you want one stream
        /// rather than a merge.
        #[napi]
        pub async fn poll(&self, limit: u32) -> Result<Vec<StoredEvent>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let shards = node.num_shards().max(1);
            // `fetch_add` wraps at u16::MAX; `start` is reduced modulo
            // `shards` at use, so a wrap costs at most one round of
            // fairness.
            let start = self
                .recv_cursor
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                % shards;
            let mut events = Vec::new();
            for offset in 0..shards {
                if events.len() >= limit as usize {
                    break;
                }
                // One definition of the arithmetic, shared with the
                // Rust SDK's `Mesh::recv` — see `rotating_shard` for
                // why the obvious `(start + offset) % shards` is wrong
                // in `u16`.
                let shard = net::shard::rotating_shard(start, offset, shards);
                let remaining = limit as usize - events.len();
                let result = node
                    .poll_shard(shard, None, remaining)
                    .await
                    .map_err(|e| Error::from_reason(format!("poll failed: {}", e)))?;
                events.extend(result.events);
            }
            Ok(Self::map_events(events))
        }

        /// Shared projection for both poll paths.
        fn map_events(events: Vec<net::event::StoredEvent>) -> Vec<StoredEvent> {
            events
                .into_iter()
                .map(|e| {
                    // Preserve binary payloads in `raw_bytes`. `raw` is
                    // kept for back-compat with UTF-8 consumers but is
                    // deliberately empty (not a silent UTF-8-lossy
                    // substitution) when the payload isn't valid UTF-8 —
                    // callers that need fidelity must use `raw_bytes`.
                    let raw = e.raw_str().unwrap_or("").to_string();
                    // Moves the payload when this event is its only holder.
                    let raw_bytes = Buffer::from(Vec::from(e.raw));
                    StoredEvent {
                        id: e.id,
                        raw,
                        raw_bytes,
                        insertion_ts: BigInt::from(e.insertion_ts),
                        shard_id: e.shard_id as u32,
                    }
                })
                .collect()
        }

        /// Add a route to a destination node.
        #[napi]
        pub fn add_route(&self, dest_node_id: BigInt, next_hop_addr: String) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let addr: std::net::SocketAddr = next_hop_addr
                .parse()
                .map_err(|e| Error::from_reason(format!("invalid address: {}", e)))?;
            let dest_node_id = crate::common::bigint_u64(dest_node_id)?;
            node.router()
                .add_route(dest_node_id, net::adapter::net::PeerAddr::Udp(addr));
            Ok(())
        }

        /// Keep `peerNodeId` attached: redial it whenever its session is
        /// missing, goes quiet, is suspected, its process was replaced, or
        /// its address moved. Uses the session this node last opened to it;
        /// `false` when this node never dialed it (see `keepAttachedVia`).
        #[napi]
        pub fn keep_attached(&self, peer_node_id: BigInt) -> Result<bool> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node.keep_attached(crate::common::bigint_u64(peer_node_id)?))
        }

        /// `keepAttached`, dialing the peer at `via` (the peer itself or a
        /// relay toward it) with its hex-encoded Noise public key.
        #[napi]
        pub fn keep_attached_via(
            &self,
            peer_node_id: BigInt,
            via: String,
            peer_public_key: String,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let addr: std::net::SocketAddr = via
                .parse()
                .map_err(|e| Error::from_reason(format!("invalid address: {}", e)))?;
            let bytes = hex::decode(&peer_public_key)
                .map_err(|e| Error::from_reason(format!("invalid public key hex: {}", e)))?;
            let pubkey: [u8; 32] = bytes
                .try_into()
                .map_err(|_| Error::from_reason("public key must be 32 bytes"))?;
            node.keep_attached_via(crate::common::bigint_u64(peer_node_id)?, addr, pubkey);
            Ok(())
        }

        /// Stop keeping `peerNodeId` attached; its session stays. Returns
        /// whether it was kept.
        #[napi]
        pub fn release_attached(&self, peer_node_id: BigInt) -> Result<bool> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node.release_attached(crate::common::bigint_u64(peer_node_id)?))
        }

        /// The peers this node keeps attached, ascending.
        #[napi]
        pub fn attached_peers(&self) -> Result<Vec<BigInt>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node
                .attached_peers()
                .into_iter()
                .map(BigInt::from)
                .collect())
        }

        /// Number of connected peers.
        #[napi]
        pub fn peer_count(&self) -> Result<u32> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node.peer_count() as u32)
        }

        /// Number of nodes discovered via pingwave.
        #[napi]
        pub fn discovered_nodes(&self) -> Result<u32> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node.proximity_graph().node_count() as u32)
        }

        // ─── Stream API ────────────────────────────────────────────

        /// Open (or look up) a stream to a connected peer. Repeated
        /// calls for the same `(peer, streamId)` return handles to the
        /// same underlying state (first-open wins; differing configs
        /// are logged and ignored).
        #[napi]
        pub fn open_stream(&self, peer_node_id: BigInt, opts: StreamOptions) -> Result<NetStream> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let peer_u64 = crate::common::bigint_u64(peer_node_id)?;
            let stream_u64 = crate::common::bigint_u64(opts.stream_id.clone())?;
            let config = stream_config_from_opts(&opts)?;
            let core = node
                .open_stream(peer_u64, stream_u64, config)
                .map_err(|e| Error::from_reason(format!("open_stream failed: {}", e)))?;
            Ok(NetStream {
                peer_node_id: peer_u64,
                stream_id: stream_u64,
                core,
            })
        }

        /// Close whatever stream is open under `(peerNodeId, streamId)`.
        /// Idempotent, and id-addressed: it closes the current
        /// session's stream of that id, not a particular handle's
        /// lifetime. `sendOnStream` is the handle-addressed operation
        /// and it *is* fenced — it throws `stream session superseded`
        /// once the peer's session has been replaced (R12).
        ///
        /// **This close is deliberately NOT lifetime-fenced.** The
        /// N-API surface hands JavaScript a `(peerNodeId, streamId)`
        /// pair rather than an opaque core handle, so there is no
        /// lifetime to fence against and nothing here can distinguish
        /// a displaced caller from a current one. Receiving the
        /// `SessionSupersededError` class from `sendOnStream` does not
        /// make this method fenced. C and Go own an opaque handle and
        /// therefore call the fenced core operation
        /// (`net_mesh_close_stream`).
        #[napi]
        pub fn close_stream(&self, peer_node_id: BigInt, stream_id: BigInt) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let peer_u64 = crate::common::bigint_u64(peer_node_id)?;
            let stream_u64 = crate::common::bigint_u64(stream_id)?;
            node.close_stream(peer_u64, stream_u64);
            Ok(())
        }

        /// Receive every event arriving on `streamId`, from any peer,
        /// WITH the authenticated sender — instead of the shard queue
        /// (`poll`), whose events carry none.
        ///
        /// This is what a consumer that authorizes by peer needs: a
        /// native host serving the browser store, for one. `handler` is
        /// called on the JS thread, once per event, in delivery order.
        /// One subscription per stream id: a second one throws until the
        /// first is closed.
        ///
        /// Hold the returned subscription: when it is garbage-collected it
        /// unregisters, exactly as `close()` does. The `@net-mesh/sdk`
        /// `MeshNode` holds it for you until `close()`.
        #[napi]
        pub fn on_stream_data(
            &self,
            stream_id: BigInt,
            handler: Function<'_, StreamDataEvent, ()>,
        ) -> Result<StreamDataSubscription> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let stream_u64 = crate::common::bigint_u64(stream_id)?;
            let tsfn: StreamDataTsfn = handler
                .build_threadsafe_function()
                .max_queue_size::<STREAM_DATA_QUEUE>()
                .build()?;
            let dropped = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let sink_dropped = std::sync::Arc::clone(&dropped);
            let sink: ::net::adapter::net::StreamInboundSink = std::sync::Arc::new(move |event| {
                let status = tsfn.call(
                    StreamDataEvent {
                        peer_node_id: BigInt::from(event.from_node),
                        stream_id: BigInt::from(event.stream_id),
                        payload: event.payload.to_vec().into(),
                    },
                    napi::threadsafe_function::ThreadsafeFunctionCallMode::NonBlocking,
                );
                if status == napi::Status::QueueFull {
                    sink_dropped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
            let registration_id =
                node.register_stream_inbound(stream_u64, sink)
                    .ok_or_else(|| {
                        Error::from_reason(format!(
                            "onStreamData: stream {stream_u64:#x} already has a subscription"
                        ))
                    })?;
            Ok(StreamDataSubscription {
                node: std::sync::Arc::downgrade(node),
                stream_id: stream_u64,
                registration_id,
                closed: std::sync::atomic::AtomicBool::new(false),
                dropped,
            })
        }

        /// Call `handler` when `streamId` ends for good on this node, with
        /// any peer: its send half failed, or its receive half was
        /// abandoned. The first shows otherwise only as the refusal of the
        /// next send, and the second not at all.
        ///
        /// One subscription per stream id: a second one throws until the
        /// first is closed. Hold the returned subscription, as for
        /// `onStreamData`.
        #[napi]
        pub fn on_stream_terminal(
            &self,
            stream_id: BigInt,
            handler: Function<'_, StreamTerminalEvent, ()>,
        ) -> Result<StreamTerminalSubscription> {
            use ::net::adapter::net::StreamTerminalCause;
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let stream_u64 = crate::common::bigint_u64(stream_id)?;
            let tsfn: StreamTerminalTsfn = handler
                .build_threadsafe_function()
                .max_queue_size::<STREAM_DATA_QUEUE>()
                .build()?;
            let sink: ::net::adapter::net::StreamTerminalSink = std::sync::Arc::new(move |end| {
                let cause = match end.cause {
                    StreamTerminalCause::SendFailed => "send_failed",
                    StreamTerminalCause::ReceiveAbandoned => "receive_abandoned",
                    _ => "ended",
                };
                let _ = tsfn.call(
                    StreamTerminalEvent {
                        peer_node_id: BigInt::from(end.from_node),
                        stream_id: BigInt::from(end.stream_id),
                        cause: cause.into(),
                    },
                    napi::threadsafe_function::ThreadsafeFunctionCallMode::NonBlocking,
                );
            });
            let registration_id =
                node.register_stream_terminal(stream_u64, sink)
                    .ok_or_else(|| {
                        Error::from_reason(format!(
                            "onStreamTerminal: stream {stream_u64:#x} already has a subscription"
                        ))
                    })?;
            Ok(StreamTerminalSubscription {
                node: std::sync::Arc::downgrade(node),
                stream_id: stream_u64,
                registration_id,
                closed: std::sync::atomic::AtomicBool::new(false),
            })
        }

        /// Send a batch of events on an explicit stream.
        ///
        /// **Error contract for SDK wrappers:** message prefixes are
        /// stable. `"stream would block"` = `BackpressureError`;
        /// `"stream not connected"` = `NotConnectedError`; anything
        /// else is a real transport failure. See `sdk-ts` for the
        /// class-based re-throw layer.
        ///
        /// **Oversize events** reject with a plain `Error` whose
        /// message names BOTH numbers — the refused event's size and
        /// the limit that applied to it, which is 8 104
        /// (`MAX_PAYLOAD_SIZE` minus the event frame's 4-byte length
        /// prefix) for a peer that does not reassemble fragments and
        /// the eight-packet fragmentation ceiling for one that does.
        /// Deliberately NOT given a sniffable prefix: those route to
        /// `BackpressureError` / `NotConnectedError`, i.e. to a retry
        /// or a reconnect, and neither is a sane response to a
        /// payload that no receive path will ever accept. The message
        /// carries the limit because it is the only place a JS caller
        /// can read it — a caller that cannot see the bound can only
        /// discover it by being refused. Nothing in the batch is
        /// sent; the check runs before the peer is resolved.
        #[napi]
        pub async fn send_on_stream(
            &self,
            stream: &NetStream,
            #[napi(ts_arg_type = "Array<Buffer>")] events: Vec<crate::common::JsBytes>,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let payloads: Vec<bytes::Bytes> = events.into_iter().map(|b| b.into_bytes()).collect();
            node.send_on_stream(&stream.core, &payloads)
                .await
                .map_err(stream_error_to_napi)
        }

        /// Send events, retrying on `Backpressure` for up to
        /// `maxRetries` exponential backoff steps (5 ms → 200 ms).
        /// Credit from the receiver retries at once and does not use
        /// up a step. Transport
        /// errors are returned immediately (not retried), and so is
        /// an oversize-event rejection — it is the payload, not the
        /// window, so retrying cannot clear it.
        #[napi]
        pub async fn send_with_retry(
            &self,
            stream: &NetStream,
            #[napi(ts_arg_type = "Array<Buffer>")] events: Vec<crate::common::JsBytes>,
            max_retries: u32,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let payloads: Vec<bytes::Bytes> = events.into_iter().map(|b| b.into_bytes()).collect();
            node.send_with_retry(&stream.core, &payloads, max_retries as usize)
                .await
                .map_err(stream_error_to_napi)
        }

        /// Block the calling JS task until the send succeeds or a
        /// transport error occurs. Retries `Backpressure` as soon as
        /// the receiver grants credit, and otherwise with 5 ms → 200 ms exponential backoff up to 4096 times (~13 min worst
        /// case) — effectively "block until the network lets up" for
        /// practical workloads, but with a hard upper bound so runaway
        /// pressure can't hang a caller forever. Use `sendWithRetry`
        /// directly if you need a tighter bound. Only `Backpressure`
        /// is absorbed; an oversize-event rejection propagates at
        /// once.
        #[napi]
        pub async fn send_blocking(
            &self,
            stream: &NetStream,
            #[napi(ts_arg_type = "Array<Buffer>")] events: Vec<crate::common::JsBytes>,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let payloads: Vec<bytes::Bytes> = events.into_iter().map(|b| b.into_bytes()).collect();
            node.send_blocking(&stream.core, &payloads)
                .await
                .map_err(stream_error_to_napi)
        }

        /// Snapshot of per-stream stats. Returns `null` if the peer or
        /// stream isn't registered.
        #[napi]
        pub fn stream_stats(
            &self,
            peer_node_id: BigInt,
            stream_id: BigInt,
        ) -> Result<Option<NetStreamStats>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let peer_u64 = crate::common::bigint_u64(peer_node_id)?;
            let stream_u64 = crate::common::bigint_u64(stream_id)?;
            Ok(node
                .stream_stats(peer_u64, stream_u64)
                .map(|s| NetStreamStats {
                    tx_seq: BigInt::from(s.tx_seq),
                    rx_seq: BigInt::from(s.rx_seq),
                    inbound_pending: BigInt::from(s.inbound_pending),
                    last_activity_ns: BigInt::from(s.last_activity_ns),
                    active: s.active,
                    backpressure_events: BigInt::from(s.backpressure_events),
                    tx_credit_remaining: s.tx_credit_remaining,
                    tx_window: s.tx_window,
                    credit_grants_received: BigInt::from(s.credit_grants_received),
                    credit_grants_sent: BigInt::from(s.credit_grants_sent),
                }))
        }

        // =====================================================
        // Channels (distributed pub/sub)
        // =====================================================

        /// Register a channel on this (publisher) node. Subscribers
        /// who ask to join are validated against this config before
        /// being added to the roster.
        ///
        /// `config` is a JSON object mirroring the core `ChannelConfig`:
        ///
        /// ```json
        /// {
        ///   "name": "sensors/temp",
        ///   "visibility": "global",   // "subnet-local" | "parent-visible" | "exported" | "global"
        ///   "reliable": true,
        ///   "requireToken": false,
        ///   "priority": 0,
        ///   "maxRatePps": 1000
        /// }
        /// ```
        ///
        /// (The v1 binding does not expose `publishCaps` /
        /// `subscribeCaps` — those require a capability surface that
        /// lands with the security plan.)
        #[napi]
        pub fn register_channel(&self, config: ChannelConfigJs) -> Result<()> {
            let cfg = config.into_core()?;
            self.load_node()?;
            self.channel_configs.insert(cfg);
            Ok(())
        }

        /// Ask `publisher_node_id` to add this node to `channel`'s
        /// subscriber set. Blocks until the publisher's `Ack` arrives
        /// or the membership-ack timeout elapses.
        ///
        /// Optional `token` is the serialized `PermissionToken` bytes
        /// (169 bytes) — attach it when the publisher set
        /// `requireToken = true` on the channel, or when the caller's
        /// caps don't satisfy `subscribeCaps` on their own.
        #[napi]
        pub async fn subscribe_channel(
            &self,
            publisher_node_id: BigInt,
            channel: String,
            #[napi(ts_arg_type = "Buffer | undefined | null")] token: Option<
                crate::common::JsBytes,
            >,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let pub_id = bigint_u64_lossless(publisher_node_id)?;
            let name = net::adapter::net::ChannelName::new(&channel)
                .map_err(|e| Error::from_reason(format!("channel: invalid name: {}", e)))?;
            match token {
                Some(bytes) => {
                    let parsed =
                        net::adapter::net::identity::PermissionToken::from_bytes(bytes.as_ref())
                            .map_err(crate::identity::token_err_for)?;
                    node.subscribe_channel_with_token(pub_id, name, parsed)
                        .await
                        .map_err(map_channel_adapter_error)
                }
                None => node
                    .subscribe_channel(pub_id, name)
                    .await
                    .map_err(map_channel_adapter_error),
            }
        }

        /// Mirror of [`Self::subscribe_channel`]. Idempotent on the
        /// publisher side.
        #[napi]
        pub async fn unsubscribe_channel(
            &self,
            publisher_node_id: BigInt,
            channel: String,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let pub_id = bigint_u64_lossless(publisher_node_id)?;
            let name = net::adapter::net::ChannelName::new(&channel)
                .map_err(|e| Error::from_reason(format!("channel: invalid name: {}", e)))?;
            node.unsubscribe_channel(pub_id, name)
                .await
                .map_err(map_channel_adapter_error)
        }

        /// Publish one payload to every subscriber of `channel`.
        /// Returns a `PublishReport` describing per-peer outcomes.
        ///
        /// `config` maps to the core `PublishConfig`:
        ///
        /// ```json
        /// {
        ///   "reliability": "reliable",          // or "fire_and_forget"
        ///   "onFailure":   "best_effort",       // or "fail_fast" | "collect"
        ///   "maxInflight": 32,
        ///   "maxWaitMs":   5000                 // 0 never waits
        /// }
        /// ```
        #[napi]
        pub async fn publish(
            &self,
            channel: String,
            #[napi(ts_arg_type = "Buffer")] payload: crate::common::JsBytes,
            config: Option<PublishConfigJs>,
        ) -> Result<PublishReportJs> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let name = net::adapter::net::ChannelName::new(&channel)
                .map_err(|e| Error::from_reason(format!("channel: invalid name: {}", e)))?;
            let pub_cfg = config.unwrap_or_default().into_core()?;
            let publisher = net::adapter::net::ChannelPublisher::new(name, pub_cfg);
            let payload_bytes = payload.into_bytes();
            let report = node
                .publish(&publisher, payload_bytes)
                .await
                .map_err(map_channel_adapter_error)?;
            Ok(PublishReportJs::from_core(report))
        }

        /// Make sure there is a session with `nodeId` before talking to it: a
        /// node learned of through a hub is reachable even though none was
        /// ever opened. Tries it directly, then through the hub, within
        /// `timeoutMs` (default: 10000). Resolves to `existing`, `direct` or
        /// `relayed`. The node has to have announced its Noise key, as every
        /// node on an open mesh does.
        #[napi(ts_return_type = "Promise<'existing' | 'direct' | 'relayed'>")]
        pub async fn ensure_session(
            &self,
            node_id: BigInt,
            timeout_ms: Option<u32>,
        ) -> Result<String> {
            let node_id = crate::common::bigint_u64(node_id)?;
            let budget = std::time::Duration::from_millis(timeout_ms.unwrap_or(10_000).into());
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            node.ensure_session(node_id, budget)
                .await
                .map(|path| path.as_str().to_string())
                .map_err(|e| Error::from_reason(format!("ensure session: {e}")))
        }

        /// Prove to `peerNodeId`, on the current session, that this node
        /// holds its identity's key. A provider that lets in only the
        /// callers it lists needs it before a direct call; the capability
        /// gateway does it by itself. A new session needs it again.
        #[napi]
        pub async fn prove_identity_to(&self, peer_node_id: BigInt) -> Result<()> {
            let peer_node_id = crate::common::bigint_u64(peer_node_id)?;
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            node.prove_identity_to(peer_node_id)
                .await
                .map_err(|e| Error::from_reason(format!("prove identity: {e}")))
        }

        /// Announce this node's capabilities to every directly-
        /// connected peer. Also self-indexes, so `findNodes` on the
        /// same node matches on the announcement.
        ///
        /// Multi-hop propagation is deferred — peers more than one
        /// hop away will not see the announcement.
        #[napi]
        pub async fn announce_capabilities(
            &self,
            caps: crate::capabilities::CapabilitySetJs,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let core = crate::capabilities::capability_set_from_js(caps)?;
            node.announce_capabilities(core)
                .await
                .map_err(crate::capabilities::announce_error)
        }

        /// `nodeId`'s capability set as this node has discovered it,
        /// with its `complete` flag, or `null` when nothing is known of
        /// the node. `complete` is false only for a peer announcing as
        /// capability parts whose current era has not fully arrived.
        #[napi]
        pub fn capabilities_of(
            &self,
            node_id: BigInt,
        ) -> Result<Option<crate::capabilities::CapabilitySnapshotJs>> {
            let node_id = crate::common::bigint_u64(node_id)?;
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node
                .capability_snapshot(node_id)
                .map(crate::capabilities::capability_snapshot_to_js))
        }

        /// [`Self::find_nodes`] with each match's capability snapshot
        /// and `complete` flag.
        #[napi]
        pub fn find_capabilities(
            &self,
            filter: crate::capabilities::CapabilityFilterJs,
        ) -> Result<Vec<crate::capabilities::CapabilitySnapshotJs>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let core = crate::capabilities::capability_filter_from_js(filter)?;
            Ok(node
                .find_capability_snapshots(&core)
                .into_iter()
                .map(crate::capabilities::capability_snapshot_to_js)
                .collect())
        }

        /// Query the local capability index. Returns node ids
        /// (including our own if we self-match) whose latest
        /// announcement matches `filter`.
        #[napi]
        pub fn find_nodes(
            &self,
            filter: crate::capabilities::CapabilityFilterJs,
        ) -> Result<Vec<BigInt>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let core = crate::capabilities::capability_filter_from_js(filter)?;
            Ok(node
                .find_nodes_by_filter(&core)
                .into_iter()
                .map(BigInt::from)
                .collect())
        }

        /// Scoped variant of [`Self::find_nodes`]. Filters candidates
        /// through a `ScopeFilterJs` (derived from each node's
        /// `scope:*` reserved tags). Untagged nodes stay visible
        /// under most filters by design; nodes tagged
        /// `scope:subnet-local` only show up under `sameSubnet`.
        #[napi]
        pub fn find_nodes_scoped(
            &self,
            filter: crate::capabilities::CapabilityFilterJs,
            scope: crate::capabilities::ScopeFilterJs,
        ) -> Result<Vec<BigInt>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let core = crate::capabilities::capability_filter_from_js(filter)?;
            let owned = crate::capabilities::scope_filter_from_js(scope)?;
            let ids = crate::capabilities::with_scope_filter(&owned, |f| {
                node.find_nodes_by_filter_scoped(&core, f)
            });
            Ok(ids.into_iter().map(BigInt::from).collect())
        }

        /// Pick the single highest-scoring node for a placement
        /// requirement, or `null` when nothing matches.
        ///
        /// Where [`Self::find_nodes`] returns every match and leaves
        /// the choice to the caller, this applies the requirement's
        /// weights and returns one winner. Weights must be finite
        /// numbers; the core clamps them to `[0, 1]`. Ties — including
        /// the all-weights-zero case — resolve to the lowest matching
        /// node id.
        ///
        /// `null` means no match. `0n` is a REAL node id, not a
        /// sentinel, which is why this returns `null` rather than
        /// signalling absence with a zero.
        ///
        /// Local and synchronous: reads this node's capability fold,
        /// sends nothing on the wire.
        #[napi]
        pub fn find_best_node(
            &self,
            requirement: crate::capabilities::CapabilityRequirementJs,
        ) -> Result<Option<BigInt>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let core = crate::capabilities::capability_requirement_from_js(requirement)?;
            Ok(node.find_best_node(&core).map(BigInt::from))
        }

        /// Scoped variant of [`Self::find_best_node`], with the scope
        /// semantics of [`Self::find_nodes_scoped`].
        ///
        /// Scope narrows the candidate set BEFORE scoring, so a node
        /// outside the scope cannot win on capacity.
        #[napi]
        pub fn find_best_node_scoped(
            &self,
            requirement: crate::capabilities::CapabilityRequirementJs,
            scope: crate::capabilities::ScopeFilterJs,
        ) -> Result<Option<BigInt>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let core = crate::capabilities::capability_requirement_from_js(requirement)?;
            let owned = crate::capabilities::scope_filter_from_js(scope)?;
            let winner = crate::capabilities::with_scope_filter(&owned, |f| {
                node.find_best_node_scoped(&core, f)
            });
            Ok(winner.map(BigInt::from))
        }

        /// Bucketed aggregation over the local capability fold —
        /// `Fold::aggregate(matcher, groupBy, agg)`. Arguments are
        /// JSON-encoded tagged unions; the TS SDK ships ergonomic
        /// constructors. Returns
        /// `[{ bucket: string, value: bigint }]` sorted lex by bucket.
        ///
        /// `matcherJson = null` walks every entry. Phase 6c-A of
        /// `MULTIFOLD_PHASE_6C_CAPACITY_AGGREGATION.md`.
        #[napi]
        pub fn capability_aggregate(
            &self,
            matcher_json: Option<String>,
            group_by_json: String,
            aggregation_json: String,
        ) -> Result<Vec<crate::capability_aggregation::AggregateRowJs>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            crate::capability_aggregation::aggregate(
                node.capability_fold(),
                matcher_json,
                group_by_json,
                aggregation_json,
            )
        }

        /// Capacity-ranked materialized view over the local
        /// capability fold — `Fold::capacity_ranking(query,
        /// rttLookup)`. `queryJson` is a JSON-encoded
        /// `CapacityQuery`; `rttEntries` is the materialized RTT map
        /// (`null`/empty disables the RTT filter regardless of
        /// `query.maxRttMs`). Faulty entries are always excluded;
        /// rows return sorted by `available` desc, ties broken by
        /// bucket asc, truncated to `query.limit`.
        ///
        /// Phase 6c-B of `MULTIFOLD_PHASE_6C_CAPACITY_AGGREGATION.md`.
        /// The plan flags a `ThreadsafeFunction` closure variant as
        /// the natural shape for TS; that ships as a follow-up.
        #[napi]
        pub fn capability_capacity_ranking(
            &self,
            query_json: String,
            rtt_entries: Option<Vec<crate::capability_aggregation::RttEntryJs>>,
        ) -> Result<Vec<crate::capability_aggregation::CapacityRowJs>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            crate::capability_aggregation::capacity_ranking(
                node.capability_fold(),
                query_json,
                rtt_entries,
            )
        }

        /// Shutdown the mesh node.
        ///
        /// Requires sole ownership of the `Arc<MeshNode>` (via
        /// `try_unwrap`). SDK serve handles — nRPC `serve_rpc`, the
        /// `PaymentProvider` quote/pay wire — release their node clone
        /// via ASYNC task teardown: dropping a `ServeHandle` closes its
        /// dispatcher channel, and the bridge / response-drain tasks then
        /// exit and drop their `Arc<MeshNode>` clones on the next
        /// scheduler tick (Drop deliberately never aborts them, so
        /// in-flight responses aren't killed). A `shutdown()` invoked
        /// right after such a handle is dropped (e.g. `provider.close()`
        /// then `mesh.shutdown()`) can momentarily still observe those
        /// clones, so we retry `try_unwrap` across a bounded grace window
        /// to let the teardown drain. A GENUINE outstanding reference
        /// still fails — just after the window, never hanging.
        #[napi]
        pub async fn shutdown(&self) -> Result<()> {
            // The A2A org caller installed by `setA2aOrgCaller` is an SDK
            // org client, which holds a node reference of its own; release
            // it here so an installed identity never blocks shutdown.
            //
            // Only a `Weak` is kept: a shutdown that fails on a genuine
            // outstanding reference leaves the mesh usable, and must leave
            // its identity installed with it. The client is still alive then
            // whenever anything else holds it (the JS `OrgClient` it came
            // from, a gateway slot) — and an open JS `OrgClient` is itself an
            // outstanding node reference, so that is the usual failure. Only
            // a client the slot alone kept alive (its JS handle already
            // closed) is gone for good, exactly as `close()` intended.
            //
            // Released without advancing the generation (this is not the
            // user's intent), and the generation it was released at is
            // recorded: the restore below happens only if no
            // `setA2aOrgCaller` landed in between.
            #[cfg(all(feature = "a2a", feature = "org"))]
            let (org_caller, org_caller_generation) = {
                let mut slot = self.a2a_org_caller.lock();
                let released = slot.client.take().map(|client| Arc::downgrade(&client));
                (released, slot.generation)
            };
            // ~250 ms total (50 × 5 ms) — imperceptible in the common
            // path (first `try_unwrap` succeeds), ample for a handful of
            // serve-task teardown ticks in the race path.
            const DRAIN_ATTEMPTS: u32 = 50;
            const DRAIN_STEP: std::time::Duration = std::time::Duration::from_millis(5);

            // Stop every service registered on this node first. They are
            // node-owned (a dropped JS handle no longer stops one), and each
            // holds a node reference that would otherwise fail the
            // sole-ownership wait below.
            if let Some(node) = self.node.load_full() {
                crate::keepalive::release_all(&node);
            }

            let mut node_arc = self
                .node
                .swap(None)
                .ok_or_else(|| Error::from_reason("already shut down"))?;
            // It holds a node reference while it looks after the hub.
            #[cfg(feature = "delegation")]
            if let Some(link) = self.open_mesh.lock().as_ref() {
                link.pause();
            }

            let mut attempt = 0u32;
            let node = loop {
                match Arc::try_unwrap(node_arc) {
                    Ok(node) => break node,
                    Err(arc) => {
                        if attempt >= DRAIN_ATTEMPTS {
                            // Genuine outstanding reference — put it back
                            // so a later shutdown (after the caller
                            // releases it) can still succeed.
                            #[cfg(feature = "delegation")]
                            if let Some(link) = self.open_mesh.lock().as_ref() {
                                link.resume(arc.clone());
                            }
                            self.node.store(Some(arc));
                            // Restore the identity too — unless a concurrent
                            // `setA2aOrgCaller` (an install OR a clear) landed
                            // meanwhile, which is the newer intent and wins.
                            #[cfg(all(feature = "a2a", feature = "org"))]
                            {
                                let mut slot = self.a2a_org_caller.lock();
                                if slot.generation == org_caller_generation {
                                    slot.client =
                                        org_caller.as_ref().and_then(std::sync::Weak::upgrade);
                                }
                            }
                            return Err(Error::from_reason(
                                "cannot shutdown: outstanding references exist",
                            ));
                        }
                        node_arc = arc;
                        attempt += 1;
                        tokio::time::sleep(DRAIN_STEP).await;
                    }
                }
            };
            node.shutdown()
                .await
                .map_err(|e| Error::from_reason(format!("shutdown failed: {}", e)))?;
            // Lets another process use the identity.
            #[cfg(feature = "delegation")]
            drop(self.open_mesh.lock().take());
            Ok(())
        }

        fn load_node(&self) -> Result<arc_swap::Guard<Option<Arc<MeshNode>>>> {
            let guard = self.node.load();
            if guard.is_none() {
                return Err(Error::from_reason("MeshNode has been shut down"));
            }
            Ok(guard)
        }

        /// Clone an `Arc<MeshNode>` out of the `ArcSwapOption`
        /// slot. Used by sibling modules (`compute`, `mesh_rpc`)
        /// that build their own SDK-level wrappers against the
        /// same live node — no second UDP socket, no second
        /// handshake table. Returns an error if the node has
        /// been shut down.
        ///
        /// Read the slot once and inspect the snapshot — a
        /// concurrent shutdown can swap to None between the
        /// `load` inside `load_node` and a subsequent re-check,
        /// so the previous "load_node + as_ref + expect" pattern
        /// could panic on a real shutdown race. Surface as a
        /// typed error instead.
        #[cfg(any(
            feature = "compute",
            feature = "cortex",
            feature = "aggregator",
            feature = "payments",
            feature = "publish",
            feature = "delegation"
        ))]
        pub(crate) fn node_arc_clone(&self) -> Result<Arc<MeshNode>> {
            let guard = self.node.load();
            match guard.as_ref() {
                Some(arc) => Ok(arc.clone()),
                None => Err(Error::from_reason("MeshNode has been shut down")),
            }
        }

        /// The A2A organization-identity slot (`setA2aOrgCaller`).
        #[cfg(all(feature = "a2a", feature = "org"))]
        pub(crate) fn a2a_org_caller_slot(&self) -> &Arc<parking_lot::Mutex<A2aOrgCallerSlot>> {
            &self.a2a_org_caller
        }

        /// The runtime `create()` ran on, for sibling modules whose
        /// synchronous `#[napi]` methods spawn tasks.
        ///
        /// Cloning a `Handle` is cheap and does not keep the runtime
        /// alive by itself; napi's runtime lives for the process. The
        /// point is to name *which* runtime, deterministically,
        /// instead of asking the JS thread for a current one it does
        /// not have.
        #[cfg(feature = "cortex")]
        pub(crate) fn runtime_handle(&self) -> tokio::runtime::Handle {
            self.runtime.clone()
        }

        /// The checked named-export map this mesh was created with
        /// (SSDK §3.3) — consumed by `serve_subnet_exported` in
        /// `subnet.rs`. Immutable after construction.
        #[cfg(feature = "org")]
        #[cfg_attr(test, allow(dead_code))]
        pub(crate) fn subnet_exports_arc(&self) -> Arc<net_sdk::subnet::NamedSubnetExports> {
            self.subnet_exports.clone()
        }

        /// Share the `ChannelConfigRegistry` for sibling-module
        /// access. Same rationale as [`Self::node_arc_clone`].
        /// Currently consumed by `compute` only; nRPC's serve_rpc
        /// auto-registers via the SDK glue without needing
        /// per-binding access. Kept gated on either feature so the
        /// accessor is available if `mesh_rpc` ever needs it.
        #[cfg(any(feature = "compute", feature = "cortex", feature = "payments"))]
        #[cfg_attr(
            all(
                any(feature = "cortex", feature = "payments"),
                not(feature = "compute")
            ),
            allow(dead_code)
        )]
        pub(crate) fn channel_configs_arc(&self) -> Arc<net::adapter::net::ChannelConfigRegistry> {
            self.channel_configs.clone()
        }
    }

    /// Joining an open mesh. A block of its own, like the other surfaces that
    /// ride a feature; it is here and not in `enrollment.rs` because napi
    /// takes a factory only after the class.
    #[cfg(feature = "delegation")]
    #[napi]
    impl NetMesh {
        /// Put this program on an open mesh: find or make its identity there,
        /// start its node and attach it to a hub. The node it returns is
        /// started. Fails when no hub answers.
        ///
        /// The mesh key is public, so anyone may be on the other end: whatever
        /// the node serves, strangers can call. (Requires the `delegation`
        /// feature.)
        #[napi(factory)]
        pub async fn join_open(options: crate::enrollment::JoinOpenOptions) -> Result<NetMesh> {
            Ok(Self::from_open(
                crate::enrollment::join_open(options).await?,
            ))
        }
    }

    // =====================================================================
    // SDK Phase 7 slice 2 — custom `PlacementFilter` callback registry.
    //
    // Bindings expose `registerPlacementFilter(id, fn)` and
    // `unregisterPlacementFilter(id)` so JS code can plug a
    // `(candidate) => boolean` predicate into the substrate's
    // `select_*` machinery. The wrapper bridges TSFN ↔ trait
    // (lives in `placement.rs`); registration goes through the
    // process-wide singleton `global_placement_filter_registry`.
    //
    // Sits in its own `#[napi] impl NetMesh` block — same
    // expansion-time concern as the NAT traversal block below.
    // =====================================================================

    #[cfg(feature = "net")]
    #[napi]
    impl NetMesh {
        /// Register a JS placement-filter predicate under `id`.
        ///
        /// JS contract: `fn(candidate: PlacementCandidate) =>
        /// boolean`. Returning `true` keeps the candidate
        /// (placement-score 1.0); returning `false` (or throwing)
        /// vetoes it. The predicate runs per candidate per
        /// placement decision — keep it tight and avoid I/O.
        ///
        /// Returns `false` if `id` is already registered (the SDK's
        /// `placementFilterFromFn` generates unique IDs by counter,
        /// so collisions are an SDK-side concern). Use
        /// `unregisterPlacementFilter` first if you intend to swap
        /// the predicate behind a stable id.
        #[napi]
        pub fn register_placement_filter(
            &self,
            id: String,
            predicate: napi::bindgen_prelude::Function<
                'static,
                crate::placement::PlacementCandidateJs,
                bool,
            >,
        ) -> Result<bool> {
            use net::adapter::net::behavior::placement::PlacementFilter;
            use net::adapter::net::behavior::placement_registry::global_placement_filter_registry;

            let guard = self.load_node()?;
            let node = guard
                .as_ref()
                .ok_or_else(|| Error::from_reason("MeshNode has been shut down"))?;
            let capability_fold = node.capability_fold().clone();

            // Build the TSFN inside the Node main thread; the
            // resulting handle is `Send + Sync + Clone` and can
            // cross threads as part of the wrapper.
            let tsfn: crate::placement::PlacementFilterTsfn =
                predicate.build_threadsafe_function().build()?;
            let wrapper =
                crate::placement::TsfnPlacementFilter::new(id.clone(), tsfn, capability_fold);
            let arc: std::sync::Arc<dyn PlacementFilter> = std::sync::Arc::new(wrapper);

            // SDK Phase 7 polish: `"node"` binding label drives the
            // `dataforts_placement_callback_invocations_total{binding="node"}`
            // counter on the substrate registry.
            Ok(global_placement_filter_registry().register(id, arc, "node"))
        }

        /// Drop the placement-filter registration under `id`.
        ///
        /// Returns `true` if `id` was registered. Existing
        /// `Arc<dyn PlacementFilter>` clones held by in-flight
        /// scheduler calls keep the predicate alive until those
        /// calls finish — see the registry docs.
        #[napi]
        pub fn unregister_placement_filter(&self, id: String) -> bool {
            use net::adapter::net::behavior::placement_registry::global_placement_filter_registry;
            global_placement_filter_registry().unregister(&id)
        }

        /// Whether `id` is currently registered. Mainly for tests.
        #[napi]
        pub fn has_placement_filter(&self, id: String) -> bool {
            use net::adapter::net::behavior::placement_registry::global_placement_filter_registry;
            global_placement_filter_registry().contains(&id)
        }
    }

    // =====================================================================
    // Local tool publishing — a node announces its OWN tools as mesh
    // capabilities backed by a JS async handler (the inverse of `net wrap`).
    // Its own `#[napi] impl` block gated on `publish`, for the same
    // expansion-time reason the AI-tool block below calls out.
    // =====================================================================

    #[cfg(feature = "publish")]
    #[napi]
    impl NetMesh {
        /// Publish this node's OWN local `tools` as mesh capabilities, backed by
        /// a JS **async** `handler`. Each tool is
        /// `{ name, description?, inputSchema }` (`inputSchema` a JSON-object
        /// string); the `handler` is
        /// `(args: { toolName, argumentsJson }) => Promise<{ text, isError? }>`,
        /// called when a consumer invokes a tool — its resolved `text` is the
        /// tool's output (`isError: true` flags a tool-level failure). A
        /// consumer discovers + invokes these through the ordinary
        /// `CapabilityGateway`; no consume-side change.
        ///
        /// `options.ownerOrigin` scopes admission: an `originHash` (BigInt)
        /// admits only that caller; omit it to admit **only this node itself**
        /// (fail-closed default — the tools are backed by an arbitrary local
        /// callback). Set `options.allowAnyCaller = true` to explicitly admit
        /// every mesh peer (overrides `ownerOrigin`; gate invocations yourself).
        ///
        /// Resolves to a [`LocalPublicationHandle`](crate::publish::LocalPublicationHandle)
        /// that must be held to keep the tools published. This node must be
        /// `start()`ed. (Requires the `publish` feature.)
        #[napi]
        pub fn publish_tools<'env>(
            &self,
            env: &'env Env,
            tools: Vec<crate::publish::PublishToolJs>,
            handler: Function<
                '_,
                crate::publish::ToolInvokeArgs,
                Promise<crate::publish::ToolCallResultJs>,
            >,
            options: Option<crate::publish::PublishOptions>,
        ) -> Result<PromiseRaw<'env, crate::publish::LocalPublicationHandle>> {
            let node = self.node_arc_clone()?;
            // Free path: no pricing, no payment gate.
            crate::publish::spawn_publish_tools(
                env,
                node,
                tools,
                handler,
                options,
                std::collections::BTreeMap::new(),
                None,
            )
        }
    }

    // =====================================================================
    // AI tool calling surface — separate `#[napi] impl` block for the
    // same expansion-time reason the NAT traversal block below calls
    // out: napi-derive collects method names regardless of inner
    // `#[cfg]` attributes, so a `#[cfg(feature = "tool")]` on the
    // method alone leaves a dangling `list_tools_c_callback` reference
    // when the feature is off. Gating the impl block itself sidesteps
    // that.
    // =====================================================================

    #[cfg(feature = "tool")]
    #[napi]
    impl NetMesh {
        /// Walk the local capability fold for every AI tool
        /// published in the mesh and return one
        /// [`ToolDescriptorJs`] per `(toolId, version)` slot, with
        /// `nodeCount` filled in by the aggregating walk.
        ///
        /// One in-memory pass; no network. Schemas live as
        /// JSON-encoded strings on `descriptor.inputSchema` /
        /// `descriptor.outputSchema` — call `JSON.parse(...)` if
        /// you need the parsed shape for a provider's
        /// tool-definition lowering.
        ///
        /// Mirror of the Rust SDK's `Mesh::list_tools(None)`. v1
        /// always walks unfiltered; matcher-pushdown lands in a
        /// follow-up that adds `TagMatcherJs` to the napi surface.
        #[napi]
        pub fn list_tools(&self) -> Result<Vec<crate::tool::ToolDescriptorJs>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node
                .list_tools(None)
                .into_iter()
                .map(crate::tool::descriptor_to_js)
                .collect())
        }

        /// Event-driven watch over the local capability fold's tool
        /// view. Returns a [`ToolWatchIter`](crate::tool::ToolWatchIter)
        /// whose `next()` yields one JSON-encoded `ToolListChange` per
        /// addition / removal / publisher-count change — delivered the
        /// moment the fold mutates, not on a timer. The `watchTools`
        /// TS wrapper `JSON.parse`s each change into the discriminated
        /// union.
        ///
        /// `intervalMs` is a debounce ceiling, NOT a poll cadence:
        /// `null`/`0` is pure event-driven (idle fold = zero periodic
        /// work); a positive value additionally guarantees a re-diff at
        /// least every `intervalMs` as a safety net.
        ///
        /// `async` so the substrate diff task is spawned inside the
        /// napi tokio runtime (the body has no `await` of its own — the
        /// substrate `watch_tools` is sync but `tokio::spawn`s).
        #[napi]
        pub async fn watch_tools(
            &self,
            interval_ms: Option<u32>,
        ) -> Result<crate::tool::ToolWatchIter> {
            let node = self.node_arc_clone()?;
            let interval = match interval_ms {
                Some(ms) if ms > 0 => Some(std::time::Duration::from_millis(ms as u64)),
                _ => None,
            };
            let watch = node.watch_tools(None, interval);
            Ok(crate::tool::new_tool_watch_iter(watch))
        }
    }

    // =====================================================================
    // NAT traversal surface — separate `#[napi] impl` block so the outer
    // `#[napi]` on the main `impl NetMesh` doesn't try to register the
    // `*_c_callback` symbols that don't exist without the `nat-traversal`
    // feature. napi-derive collects method names at expansion time
    // regardless of inner `#[cfg]` attributes, so the feature gate has
    // to live on the *impl block* itself. Same structural rationale as
    // the `test-helpers` block below.
    //
    // Framing (plan §5, load-bearing): every user-visible docstring
    // positions NAT traversal as **optimization, not correctness**.
    // Nodes behind NAT can always reach each other via the routed-
    // handshake path; these APIs let the mesh upgrade to a direct
    // path when the NATs allow it. A `nat_type` of `symmetric` or a
    // `traversal: punch-failed` error is not a connectivity failure.
    // =====================================================================

    #[cfg(feature = "nat-traversal")]
    #[napi]
    impl NetMesh {
        /// NAT classification for this mesh, as a stable string:
        /// `"open" | "cone" | "symmetric" | "unknown"`. `unknown`
        /// is the pre-classification state; classification runs
        /// in the background after `start()` once ≥2 peers are
        /// connected.
        #[napi]
        pub fn nat_type(&self) -> Result<String> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(nat_class_to_string(node.nat_class()))
        }

        /// This mesh's public-facing `ip:port` as observed by a
        /// remote peer, or `null` before classification has
        /// produced an observation. Rides on outbound capability
        /// announcements so peers can attempt direct connects
        /// without a separate discovery round-trip.
        #[napi]
        pub fn reflex_addr(&self) -> Result<Option<String>> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            Ok(node.reflex_addr().map(|addr| addr.to_string()))
        }

        /// NAT classification most recently advertised by
        /// `peer_node_id` (parsed from the `nat:*` tag on their
        /// capability announcement). Returns `"unknown"` when
        /// the peer hasn't announced. The pair-type matrix
        /// treats Unknown as "attempt direct, fall back on
        /// failure," never "don't attempt."
        #[napi]
        pub fn peer_nat_type(&self, peer_node_id: BigInt) -> Result<String> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            // Validate sign + losslessness — raw `get_u64()`
            // silently reinterprets negatives + truncates oversize
            // BigInts, which could target the wrong peer on a
            // malformed caller input. See `crate::common::bigint_u64`
            // for the check.
            let peer_id = crate::common::bigint_u64(peer_node_id)?;
            Ok(nat_class_to_string(node.peer_nat_class(peer_id)))
        }

        /// Send one reflex probe to `peer_node_id` and resolve
        /// with the public `ip:port` the peer observed on the
        /// probe's UDP envelope. Useful for tests and for
        /// diagnosing misclassifications.
        ///
        /// Rejects with an `Error` whose `message` follows the
        /// `traversal: <kind>[: <detail>]` convention (kinds:
        /// `reflex-timeout`, `peer-not-reachable`, `transport`).
        #[napi]
        pub async fn probe_reflex(&self, peer_node_id: BigInt) -> Result<String> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let peer_id = crate::common::bigint_u64(peer_node_id)?;
            node.probe_reflex(peer_id)
                .await
                .map(|addr| addr.to_string())
                .map_err(traversal_err)
        }

        /// Explicitly re-run the classification sweep. Normally
        /// the background loop handles this; call this after a
        /// suspected NAT rebind (e.g. gateway reboot) to
        /// accelerate re-classification. No-op when fewer than
        /// 2 peers are connected. Never rejects.
        #[napi]
        pub async fn reclassify_nat(&self) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            node.reclassify_nat().await;
            Ok(())
        }

        /// Cumulative NAT-traversal counters for this mesh — the
        /// full stage-5 snapshot: punch attempt/success/derived-
        /// failure counts, the three failure-cause counters
        /// (timeouts / rejections / no-relay), background-upgrade
        /// activity, and port-mapping state. Base counters are
        /// monotonic and never reset (`punchesFailed` is derived
        /// and can decrease while a punch is in flight;
        /// `portMappingRenewals` resets on a fresh install —
        /// difference only the base counters). Useful for
        /// telemetry on punch success rate and relay load.
        #[napi]
        pub fn traversal_stats(&self) -> Result<TraversalStats> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let snap = node.traversal_stats();
            Ok(TraversalStats {
                punches_attempted: BigInt::from(snap.punches_attempted),
                punches_succeeded: BigInt::from(snap.punches_succeeded),
                punches_failed: BigInt::from(snap.punches_failed),
                relay_fallbacks: BigInt::from(snap.relay_fallbacks),
                punch_timeouts: BigInt::from(snap.punch_timeouts),
                punch_rejections: BigInt::from(snap.punch_rejections),
                rendezvous_no_relay: BigInt::from(snap.rendezvous_no_relay),
                upgrades_attempted: BigInt::from(snap.upgrades_attempted),
                upgrades_succeeded: BigInt::from(snap.upgrades_succeeded),
                upgrades_deferred_busy: BigInt::from(snap.upgrades_deferred_busy),
                port_mapping_active: snap.port_mapping_active,
                port_mapping_external: snap.port_mapping_external.map(|a| a.to_string()),
                port_mapping_renewals: BigInt::from(snap.port_mapping_renewals),
            })
        }

        /// Establish a session to `peer_node_id` via the
        /// rendezvous path. The pair-type matrix decides between
        /// a direct handshake and a relay-coordinated punch;
        /// either way the returned session is equivalent in
        /// correctness to `connect()`.
        ///
        /// **Optimization, not correctness.** `connect_direct`
        /// always resolves (on punch-failed, the session is
        /// established via the routed-handshake fallback).
        /// Inspect `traversal_stats()` afterward to distinguish
        /// a successful punch from a relay fallback.
        ///
        /// Rejects with `traversal: peer-not-reachable` when we
        /// have no cached reflex for `peer_node_id`, or
        /// `traversal: transport: ...` on a socket-level
        /// handshake error.
        #[napi]
        pub async fn connect_direct(
            &self,
            peer_node_id: BigInt,
            #[napi(ts_arg_type = "Buffer")] peer_public_key: crate::common::JsBytes,
            coordinator: BigInt,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let pubkey_bytes: &[u8] = peer_public_key.as_ref();
            if pubkey_bytes.len() != 32 {
                return Err(Error::from_reason(format!(
                    "peer_public_key must be 32 bytes, got {}",
                    pubkey_bytes.len()
                )));
            }
            let mut pubkey = [0u8; 32];
            pubkey.copy_from_slice(pubkey_bytes);
            // Validate both ids before the async work — raw
            // `get_u64()` would silently reinterpret negatives
            // or truncate oversize values, picking the wrong
            // peer or coordinator for the rendezvous.
            let peer_id = crate::common::bigint_u64(peer_node_id)?;
            let coord_id = crate::common::bigint_u64(coordinator)?;
            node.connect_direct(peer_id, &pubkey, coord_id)
                .await
                .map_err(traversal_err)?;
            Ok(())
        }

        /// Like `connectDirect`, but auto-selects the rendezvous
        /// coordinator: the relay currently forwarding to the
        /// peer, then a `relay-capable` mutual peer, then any
        /// mutual peer.
        ///
        /// **Optimization, not correctness.** Punch-needing pairs
        /// with no coordinator candidate reject with
        /// `traversal: rendezvous-no-relay` — the caller simply
        /// stays on the routed path, which is always available.
        #[napi]
        pub async fn connect_direct_auto(
            &self,
            peer_node_id: BigInt,
            #[napi(ts_arg_type = "Buffer")] peer_public_key: crate::common::JsBytes,
        ) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let pubkey_bytes: &[u8] = peer_public_key.as_ref();
            if pubkey_bytes.len() != 32 {
                return Err(Error::from_reason(format!(
                    "peer_public_key must be 32 bytes, got {}",
                    pubkey_bytes.len()
                )));
            }
            let mut pubkey = [0u8; 32];
            pubkey.copy_from_slice(pubkey_bytes);
            let peer_id = crate::common::bigint_u64(peer_node_id)?;
            node.connect_direct_auto(peer_id, &pubkey)
                .await
                .map_err(traversal_err)?;
            Ok(())
        }

        /// Install a runtime reflex override. Forces `natType()`
        /// to `"open"` and `reflexAddr()` to `external`
        /// immediately, short-circuiting any further classifier
        /// sweeps. Runtime counterpart of the `reflexOverride`
        /// option passed at `create()` time — useful when a
        /// port-forward goes live mid-session or when a stage-4
        /// port-mapping task has just installed a mapping.
        ///
        /// **Optimization, not correctness.** Nodes without an
        /// override still reach every peer via the routed-
        /// handshake path.
        ///
        /// `external` is an `"ip:port"` string — rejects with
        /// `invalid reflex override` if it fails to parse.
        #[napi]
        pub fn set_reflex_override(&self, external: String) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let addr: std::net::SocketAddr = external
                .parse()
                .map_err(|e| Error::from_reason(format!("invalid reflex override: {e}")))?;
            node.set_reflex_override(addr);
            Ok(())
        }

        /// Drop a previously-installed reflex override. The
        /// classifier resumes on its normal cadence;
        /// `reflexAddr()` clears to `null` immediately so a
        /// between-sweep read doesn't return a stale override.
        ///
        /// No-op when no override is active — safe to call
        /// unconditionally on shutdown or revoke paths.
        #[napi]
        pub fn clear_reflex_override(&self) -> Result<()> {
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            node.clear_reflex_override();
            Ok(())
        }
    }

    // =====================================================================
    // Test-only helpers — separate `#[napi] impl` block so the outer
    // `#[napi]` on the main `impl NetMesh` doesn't try to register the
    // `test_inject_synthetic_peer_c_callback` symbol that doesn't exist
    // without the `test-helpers` feature. napi-derive collects method
    // names at expansion time regardless of inner `#[cfg]` attributes,
    // so the feature gate has to live on the *impl block* itself.
    // =====================================================================

    #[cfg(feature = "test-helpers")]
    #[napi]
    impl NetMesh {
        /// **Test-only** helper for the vitest groups suite.
        /// Injects a synthetic capability announcement directly
        /// into the local capability index, simulating a peer
        /// announcement without going through a real handshake.
        ///
        /// Gated behind the `test-helpers` feature so it is
        /// **not** exported to production JS consumers. Enabling
        /// `groups` alone does not pull this in; vitest builds with
        /// `--features groups,test-helpers` explicitly. Production
        /// code uses the normal `announce_capabilities` path.
        #[napi]
        pub fn test_inject_synthetic_peer(&self, node_id: BigInt) -> Result<()> {
            use net::adapter::net::behavior::capability::{CapabilityAnnouncement, CapabilitySet};
            use net::adapter::net::identity::EntityId;
            // Validate sign/lossless — a negative or >u64::MAX
            // BigInt would otherwise silently wrap into a garbage
            // node id and corrupt the capability index the test
            // is trying to stage.
            let nid = crate::common::bigint_u64(node_id).map_err(|e| {
                Error::from_reason(format!("test_inject_synthetic_peer: {}", e.reason))
            })?;
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let eid = EntityId::from_bytes([0u8; 32]);
            node.test_inject_capability_announcement(CapabilityAnnouncement::new(
                nid,
                eid,
                1,
                CapabilitySet::new(),
            ));
            Ok(())
        }

        /// Test-only — same shape as
        /// [`Self::test_inject_synthetic_peer`] but takes an array of
        /// canonical tag strings to install on the synthetic peer.
        /// Used by the Phase 6c capability-aggregation smoke tests
        /// to stage multi-bucket fixtures without spinning up
        /// multiple meshes.
        #[napi]
        pub fn test_inject_synthetic_peer_with_tags(
            &self,
            node_id: BigInt,
            tags: Vec<String>,
        ) -> Result<()> {
            use net::adapter::net::behavior::capability::{CapabilityAnnouncement, CapabilitySet};
            use net::adapter::net::behavior::Tag;
            use net::adapter::net::identity::EntityId;
            let nid = crate::common::bigint_u64(node_id).map_err(|e| {
                Error::from_reason(format!(
                    "test_inject_synthetic_peer_with_tags: {}",
                    e.reason
                ))
            })?;
            let guard = self.load_node()?;
            let node = guard.as_ref().unwrap();
            let mut caps = CapabilitySet::new();
            // Insert directly via the permissive `Tag::parse` so
            // reserved-prefix tags (`scope:region:us-east`, etc.)
            // make it into the synthesized cap set; `add_tag` rejects
            // reserved prefixes by design.
            for s in tags {
                if let Ok(t) = Tag::parse(&s) {
                    caps.tags.insert(t);
                }
            }
            let eid = EntityId::from_bytes([0u8; 32]);
            node.test_inject_capability_announcement(CapabilityAnnouncement::new(
                nid, eid, 1, caps,
            ));
            Ok(())
        }
    }
}

#[cfg(feature = "net")]
pub use mesh_bindings::*;
