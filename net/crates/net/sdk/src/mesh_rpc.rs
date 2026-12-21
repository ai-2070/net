//! nRPC SDK surface — typed `serve_rpc_typed` / `call_typed` over
//! the underlying `MeshNode::serve_rpc` / `call` raw-bytes API.
//!
//! See `docs/internal/misc/NRPC_DESIGN.md` for the architectural framing.
//! This module is the user-facing wrapper that:
//!
//! - Hides the `Bytes`-in / `Bytes`-out shape behind serde
//!   codecs (JSON by default; the codec is per-call selectable
//!   via [`Codec`]).
//! - Provides typed handlers — `Fn(Req) -> Future<Output =
//!   Result<Resp, _>>` instead of the trait-based
//!   [`net::adapter::net::cortex::RpcHandler`].
//! - Re-exports the supporting types so users don't have to dig
//!   through `net::adapter::net::*` paths.
//!
//! Raw `Bytes`-typed APIs are also exposed (`serve_rpc`, `call`,
//! `call_service`) for users who manage their own serialization
//! (e.g. protobuf via prost, postcard, or hand-rolled formats).

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use serde::{de::DeserializeOwned, Serialize};

pub use net::adapter::net::cortex::{
    RequestStream, RpcCallEvent, RpcCallStatus, RpcClientStreamingHandler, RpcContext,
    RpcDirection, RpcDuplexHandler, RpcHandler, RpcHandlerError, RpcObserver, RpcObserverHandle,
    RpcResponsePayload, RpcResponseSink, RpcStatus, RpcStreamingContext, RpcStreamingHandler,
    StreamItem,
};
pub use net::adapter::net::mesh_rpc::{
    CallOptions, ClientStreamCallRaw, CodecDirection, DuplexCallRaw, DuplexSink, DuplexStream,
    OrgProofIntent, RoutingPolicy, RpcError, RpcReply, RpcStream, ServeError, ServeHandle,
    DEFAULT_STREAM_WINDOW_CHUNKS,
};
pub use net::adapter::net::mesh_rpc_metrics::{
    RpcMetricsSnapshot, ServiceMetrics, DEFAULT_LATENCY_BUCKETS_SECS,
};

pub use net::adapter::net::behavior::service_descriptor::{
    BadServiceSelector, ServiceSelector, RPC_CONTRACT_HEADER, RPC_SCHEMA_HEADER,
    SELECTOR_MISMATCH_REASON,
};

use crate::error::{Result, SdkError};
use crate::mesh::Mesh;

/// A handler whose bodies are already bytes (R6): nothing is
/// encoded on the way in or out.
struct RawBytesRpcHandler<F> {
    inner: Arc<F>,
}

#[async_trait::async_trait]
impl<F, Fut> RpcHandler for RawBytesRpcHandler<F>
where
    F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = std::result::Result<Vec<u8>, String>> + Send + 'static,
{
    async fn call(
        &self,
        ctx: RpcContext,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        let body = (self.inner)(ctx.payload.body.to_vec())
            .await
            .map_err(|message| RpcHandlerError::Application {
                code: NRPC_TYPED_HANDLER_ERROR,
                message,
            })?;
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: body.into(),
        })
    }
}

// ============================================================================
// Application-status code reservations for the typed wrappers.
//
// These sit in the application-defined band (0x8000..=0xFFFF) per
// the wire-format spec — callers can pattern-match on them via
// `RpcError::ServerError { status, .. }` to distinguish a typed-
// handler reject from an arbitrary application error.
//
// Pre-fix the typed wrappers used 0x4000 / 0x4001, which sit in
// the reserved-for-future-canonical-status band (0x0008..=0x7FFF).
// Moved to the application range so a future canonical status can
// safely take 0x4000+ without colliding with the typed-wrapper
// SDK contract.
// ============================================================================

/// Surfaced when the typed handler's `Codec::decode(request_body)`
/// fails — the request reached the server but its body couldn't
/// be deserialized into the handler's `Req` type. The caller's
/// typed `RpcError::ServerError` carries this status and a UTF-8
/// diagnostic in the `message` field.
pub const NRPC_TYPED_BAD_REQUEST: u16 = 0x8000;

/// Surfaced when the typed handler's user closure returns
/// `Err(String)`. The string is round-tripped as the
/// `RpcError::ServerError::message`. Distinguishable from
/// `NRPC_TYPED_BAD_REQUEST` so callers can route validation
/// errors vs. handler errors to different fall-back paths.
pub const NRPC_TYPED_HANDLER_ERROR: u16 = 0x8001;

// ============================================================================
// Codec selection.
// ============================================================================

/// Application-payload encoding for typed RPC. Per-call selectable
/// via [`CallOptionsTyped::codec`]; per-handler via
/// [`Mesh::serve_rpc_typed`]'s closure choice. Caller and server
/// must agree on the codec out of band.
#[derive(Debug, Clone, Copy, Default)]
pub enum Codec {
    /// `serde_json`. The default — human-readable, ubiquitous,
    /// works across every binding language.
    #[default]
    Json,
    /// `serde_json::to_vec_pretty`. Same wire format as `Json`,
    /// just emitted with indentation. Useful for debugging /
    /// human inspection of recorded RPC traffic.
    JsonPretty,
}

impl Codec {
    /// The codec's name as a service description announces it
    /// ([`crate::service_descriptor`]). Both JSON variants are `json`: a
    /// reader sees the same values either way.
    pub fn name(self) -> &'static str {
        match self {
            Codec::Json | Codec::JsonPretty => "json",
        }
    }

    /// Encode a value to bytes.
    pub fn encode<T: Serialize>(self, value: &T) -> Result<Vec<u8>> {
        let bytes = match self {
            Codec::Json => serde_json::to_vec(value),
            Codec::JsonPretty => serde_json::to_vec_pretty(value),
        };
        bytes.map_err(|e| SdkError::Config(format!("rpc codec encode: {e}")))
    }
    /// Decode bytes into a value.
    pub fn decode<T: DeserializeOwned>(self, bytes: &[u8]) -> Result<T> {
        match self {
            Codec::Json | Codec::JsonPretty => serde_json::from_slice(bytes)
                .map_err(|e| SdkError::Config(format!("rpc codec decode: {e}"))),
        }
    }
}

/// Options for the typed-call APIs ([`Mesh::call_typed`],
/// [`Mesh::call_service_typed`]). Wraps [`CallOptions`] plus the
/// per-call [`Codec`].
#[derive(Debug, Clone, Default)]
pub struct CallOptionsTyped {
    /// Underlying `CallOptions` (deadline, routing policy, etc.).
    pub raw: CallOptions,
    /// Codec used to (en/de)code request and response bodies.
    pub codec: Codec,
}

// ============================================================================
// Phase 9b — predicate-pushdown convenience.
//
// `with_where(p)` encodes a `Predicate` to JSON via the substrate's
// `predicate_to_rpc_header` and pushes it into `CallOptions::request_headers`
// under the `net-where` header name. Servers that opt in read
// it back via `RpcContextExt::where_predicate()`.
// ============================================================================

/// Extension methods for [`CallOptions`] adding caller-side
/// predicate-pushdown helpers (Phase 9b of
/// `CAPABILITY_SYSTEM_SDK_PLAN.md`).
pub trait CallOptionsExt: Sized {
    /// Append a raw `(name, value_bytes)` request header. Names
    /// follow the lowercase `cyberdeck-*` / `nrpc-*` convention.
    fn with_request_header(self, name: impl Into<String>, value: impl Into<Vec<u8>>) -> Self;

    /// Attach a [`net::adapter::net::behavior::Predicate`] as the
    /// `net-where` request header. The predicate rides as
    /// JSON-encoded `PredicateWire` bytes per the substrate's
    /// `predicate_to_rpc_header` contract;
    /// services opting into predicate-pushdown decode via
    /// [`RpcContextExt::where_predicate`].
    ///
    /// Returns `Err` if either:
    ///
    ///   - the predicate's JSON encoding fails
    ///     (`PredicateRpcEncodeError::Encode`) — should not happen
    ///     for predicates built via the `pred!` macro / `Predicate`
    ///     constructors, but is exposed defensively for forward-
    ///     compat in case a future variant carries non-finite
    ///     numerics or other serde-incompatible fields, OR
    ///   - the encoded payload exceeds
    ///     `MAX_PREDICATE_RPC_HEADER_VALUE_LEN` (currently
    ///     **4 KiB**) — `PredicateRpcEncodeError::TooLarge`.
    ///
    /// Don't blindly `.unwrap()` the result; even predicates built
    /// from typical `pred!` macro use can exceed 4 KiB once they
    /// fan out (e.g. an Or-of-many StringPrefix clauses, an
    /// And of large StringMatches patterns).
    fn with_where(
        self,
        pred: &net::adapter::net::behavior::Predicate,
    ) -> std::result::Result<Self, net::adapter::net::behavior::PredicateRpcEncodeError>;

    /// Route a service-name call only to providers that announce
    /// `contract` for the service: an exact match on the contract version
    /// a provider declared when it described the service
    /// (`net_sdk::service_descriptor`). Use it when providers are being
    /// upgraded and a caller must not reach one on another contract.
    ///
    /// When providers exist and none is on `contract`, the call fails with
    /// `RpcError::NoRoute` whose reason begins with
    /// `SELECTOR_MISMATCH_REASON`, which is not what a service nobody
    /// serves reports. A provider that serves the service without
    /// describing it is on no contract and is not selected.
    ///
    /// Returns `Err` when no provider could declare `contract` (1 to 64 of
    /// `a-z`, `0-9`, `.`, `_`, `-`).
    fn with_contract(
        self,
        contract: impl Into<String>,
    ) -> std::result::Result<Self, BadServiceSelector>;

    /// Route a service-name call only to providers that announce
    /// `fingerprint` as the service's schema fingerprint: an exact match,
    /// never a structural comparison. See [`Self::with_contract`]. Schemas
    /// derived in different languages have different fingerprints, so
    /// across languages select on the contract instead.
    fn with_schema_fingerprint(
        self,
        fingerprint: impl Into<String>,
    ) -> std::result::Result<Self, BadServiceSelector>;
}

impl CallOptionsExt for CallOptions {
    fn with_request_header(mut self, name: impl Into<String>, value: impl Into<Vec<u8>>) -> Self {
        self.request_headers.push((name.into(), value.into()));
        self
    }

    fn with_where(
        mut self,
        pred: &net::adapter::net::behavior::Predicate,
    ) -> std::result::Result<Self, net::adapter::net::behavior::PredicateRpcEncodeError> {
        let (name, bytes) = net::adapter::net::behavior::predicate_to_rpc_header(pred)?;
        self.request_headers.push((name, bytes));
        Ok(self)
    }

    fn with_contract(
        mut self,
        contract: impl Into<String>,
    ) -> std::result::Result<Self, BadServiceSelector> {
        self.request_headers
            .push(ServiceSelector::contract(contract)?.header());
        Ok(self)
    }

    fn with_schema_fingerprint(
        mut self,
        fingerprint: impl Into<String>,
    ) -> std::result::Result<Self, BadServiceSelector> {
        self.request_headers
            .push(ServiceSelector::schema_fingerprint(fingerprint)?.header());
        Ok(self)
    }
}

impl CallOptionsExt for CallOptionsTyped {
    fn with_request_header(mut self, name: impl Into<String>, value: impl Into<Vec<u8>>) -> Self {
        self.raw = self.raw.with_request_header(name, value);
        self
    }

    fn with_where(
        mut self,
        pred: &net::adapter::net::behavior::Predicate,
    ) -> std::result::Result<Self, net::adapter::net::behavior::PredicateRpcEncodeError> {
        self.raw = self.raw.with_where(pred)?;
        Ok(self)
    }

    fn with_contract(
        mut self,
        contract: impl Into<String>,
    ) -> std::result::Result<Self, BadServiceSelector> {
        self.raw = self.raw.with_contract(contract)?;
        Ok(self)
    }

    fn with_schema_fingerprint(
        mut self,
        fingerprint: impl Into<String>,
    ) -> std::result::Result<Self, BadServiceSelector> {
        self.raw = self.raw.with_schema_fingerprint(fingerprint)?;
        Ok(self)
    }
}

/// Extension methods for [`RpcContext`] adding server-side
/// predicate-pushdown helpers (Phase 9b of
/// `CAPABILITY_SYSTEM_SDK_PLAN.md`).
pub trait RpcContextExt {
    /// Decode the caller's [`net::adapter::net::behavior::Predicate`]
    /// from the `net-where` request header, if present.
    /// Returns `None` when the header is absent (the common case
    /// for callers that don't issue predicate-pushdown queries)
    /// or `Some(Err(_))` if the header is malformed.
    fn where_predicate(
        &self,
    ) -> Option<
        std::result::Result<
            net::adapter::net::behavior::Predicate,
            net::adapter::net::behavior::PredicateRpcDecodeError,
        >,
    >;
}

impl RpcContextExt for RpcContext {
    fn where_predicate(
        &self,
    ) -> Option<
        std::result::Result<
            net::adapter::net::behavior::Predicate,
            net::adapter::net::behavior::PredicateRpcDecodeError,
        >,
    > {
        net::adapter::net::behavior::predicate_from_rpc_headers(&self.payload.headers)
    }
}

// ============================================================================
// Mesh SDK extensions — raw + typed nRPC surface.
// ============================================================================

impl Mesh {
    // ---- Raw (Bytes-in / Bytes-out) ----

    /// Register a raw-bytes RPC handler on `service`. The user
    /// handler receives the request body as `Bytes` and returns
    /// the response body as `Bytes`. Wire codec is the user's
    /// concern.
    ///
    /// **Auto-registers two `ChannelConfig` entries** so the
    /// per-caller subscribe + per-call publish work under the
    /// SDK's default `ChannelConfigRegistry` (which fail-closes
    /// on unknown channels):
    ///
    ///   1. Exact-match `<service>.requests` — the channel
    ///      callers publish REQUESTs onto.
    ///   2. Prefix-match `<service>.replies.` — admits every
    ///      `<service>.replies.<caller_origin>` subscribe that
    ///      arrives, no per-caller pre-registration needed.
    ///
    /// Both entries default to permissive (no `publish_caps`,
    /// no `require_token`) — channel-level ACLs on RPC traffic
    /// are a Phase 3 concern (alongside the per-service token
    /// allowlist). Operators who need RPC ACLs today can call
    /// [`Mesh::register_channel`](crate::Mesh::register_channel) /
    /// [`Mesh::register_channel_prefix`](crate::Mesh::register_channel_prefix)
    /// themselves before `serve_rpc` to override: auto-registration
    /// installs a default only where the operator expressed no
    /// opinion, so a pre-installed config is never replaced.
    ///
    /// For typed handlers (auto serde), use
    /// [`Self::serve_rpc_typed`].
    pub fn serve_rpc<H: RpcHandler>(
        &self,
        service: &str,
        handler: Arc<H>,
    ) -> std::result::Result<ServeHandle, ServeError> {
        self.auto_register_rpc_channels(service);
        self.node().serve_rpc(service, handler)
    }

    /// Internal helper used by every `serve_rpc*` variant to
    /// auto-register the request channel + reply prefix in the
    /// SDK's `ChannelConfigRegistry`.
    ///
    /// **Install-if-absent, never replace.** Both entries go in via
    /// `insert_if_absent` / `insert_prefix_if_absent`, so an ACL the
    /// operator registered before serving survives untouched. Pre-fix
    /// these were plain replacing inserts, which meant the documented
    /// hardening sequence — register a strict config, then
    /// `serve_rpc` — silently discarded that config and left the
    /// service wide open, with no error and no log. Every `serve_rpc*`
    /// entry point calls this helper independently, so the guarantee
    /// has to live here rather than at any one call site.
    ///
    /// Idempotent for the ordinary path too: repeated calls for the
    /// same service find their own prior default and leave it alone.
    pub(crate) fn auto_register_rpc_channels(&self, _service: &str) {
        // Deliberately empty.
        //
        // Core installs this policy now, from the common `MeshNode` serve
        // seams that every serve shape passes through, so the SDK no longer
        // pre-registers it. The wrapper-owned version was the reason Node,
        // Python and Go/C had none: they call `MeshNode::serve_rpc*` directly
        // and never reached this hop, so a protocol prerequisite depended on
        // which wrapper you happened to use. One owner, and it is the layer
        // that requires it.
        //
        // Kept as a no-op rather than deleted so the call sites read
        // the same and a future serve path that bypasses core has an
        // obvious place to reintroduce it.
    }

    /// Direct-addressed call. Caller specifies `target_node_id`;
    /// the SDK does NOT consult the capability index.
    pub async fn call(
        &self,
        target_node_id: u64,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
    ) -> std::result::Result<RpcReply, RpcError> {
        self.node()
            .call(target_node_id, service, payload, opts)
            .await
    }

    /// Service-name call. Consults the capability index for nodes
    /// advertising `nrpc:<service>`, picks one per
    /// `opts.routing_policy`, calls.
    pub async fn call_service(
        &self,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
    ) -> std::result::Result<RpcReply, RpcError> {
        self.node().call_service(service, payload, opts).await
    }

    /// All node ids currently advertising `nrpc:<service>` in the
    /// local capability index. Useful for diagnostics + custom
    /// caller-side routing logic.
    pub fn find_service_nodes(&self, service: &str) -> Vec<u64> {
        self.node().find_service_nodes(service)
    }

    /// The providers of `service` that match every one of `selectors`: on
    /// the contract version, or with the schema fingerprint, each names.
    /// This is the lookup a service-name call applies when its options
    /// carry [`CallOptionsExt::with_contract`] or
    /// [`CallOptionsExt::with_schema_fingerprint`].
    pub fn find_service_nodes_matching(
        &self,
        service: &str,
        selectors: &[ServiceSelector],
    ) -> Vec<u64> {
        self.node().find_service_nodes_matching(service, selectors)
    }

    /// Snapshot of caller-side nRPC metrics for this Mesh. Cheap
    /// (one DashMap iteration); call on every Prometheus scrape.
    /// Use [`RpcMetricsSnapshot::prometheus_text`] to format as
    /// `text/plain; version=0.0.4` for a `/metrics` endpoint.
    pub fn rpc_metrics_snapshot(&self) -> RpcMetricsSnapshot {
        self.node().rpc_metrics_snapshot()
    }

    // ---- Typed (serde) ----

    /// Register a typed RPC handler on `service`. The handler
    /// receives a deserialized `Req` and returns either an `Ok(Resp)`
    /// (encoded as the response body) or an `Err(message)`
    /// (surfaced as `RpcStatus::Application(NRPC_TYPED_HANDLER_ERROR)`
    /// — `0x8001` — with the message as the body).
    ///
    /// Codec is the [`Codec`] passed to the handler factory; the
    /// same codec must be used by the caller.
    pub fn serve_rpc_typed<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        handler: F,
    ) -> std::result::Result<ServeHandle, ServeError>
    where
        Req: DeserializeOwned + Send + Sync + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(Req) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = std::result::Result<Resp, String>> + Send + 'static,
    {
        let typed = TypedRpcHandler {
            codec,
            inner: Arc::new(handler),
            _req: std::marker::PhantomData::<Req>,
            _resp: std::marker::PhantomData::<Resp>,
        };
        self.auto_register_rpc_channels(service);
        self.node().serve_rpc(service, Arc::new(typed))
    }

    /// Register a service whose request and response bodies travel
    /// **raw** (R6).
    ///
    /// `serve_rpc_typed` with `Codec::Json` encodes the handler's
    /// return value, so a `Vec<u8>` reaches the caller as a JSON
    /// array of numbers. For enrollment that is fatal: the core's
    /// promotion gate reads the response body itself and expects it
    /// to begin with the raw `NMO1` magic, so a legitimate
    /// `JoinOutcome::Admitted` could never promote an RTC session.
    /// Bodies that are already a serialized protocol — enrollment,
    /// renewal — use this instead of a codec that would re-encode
    /// them.
    pub fn serve_rpc_raw_bytes<F, Fut>(
        &self,
        service: &str,
        handler: F,
    ) -> std::result::Result<ServeHandle, ServeError>
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = std::result::Result<Vec<u8>, String>> + Send + 'static,
    {
        let raw = RawBytesRpcHandler {
            inner: Arc::new(handler),
        };
        self.auto_register_rpc_channels(service);
        self.node().serve_rpc(service, Arc::new(raw))
    }

    /// Direct-addressed call whose request and response bodies are
    /// **raw bytes** (R6) — the caller half of
    /// [`Self::serve_rpc_raw_bytes`].
    pub async fn call_raw_bytes(
        &self,
        target_node_id: u64,
        service: &str,
        request: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let reply = self
            .node()
            .call(
                target_node_id,
                service,
                bytes::Bytes::from(request),
                Default::default(),
            )
            .await
            .map_err(SdkError::Rpc)?;
        Ok(reply.body.to_vec())
    }

    /// Direct-addressed typed call. Encodes `request` via
    /// `opts.codec`, calls the underlying raw `call`, decodes the
    /// reply body into `Resp`.
    pub async fn call_typed<Req, Resp>(
        &self,
        target_node_id: u64,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
    ) -> std::result::Result<Resp, RpcError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = opts.codec.encode(request).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!("client encode: {e}"),
        })?;
        let reply = self
            .call(target_node_id, service, Bytes::from(body), opts.raw)
            .await?;
        opts.codec.decode(&reply.body).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Decode,
            message: format!("client decode: {e}"),
        })
    }

    /// Service-name typed call. Same as [`Self::call_typed`] but
    /// uses the capability index to pick the target.
    pub async fn call_service_typed<Req, Resp>(
        &self,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
    ) -> std::result::Result<Resp, RpcError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = opts.codec.encode(request).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!("client encode: {e}"),
        })?;
        let reply = self
            .call_service(service, Bytes::from(body), opts.raw)
            .await?;
        opts.codec.decode(&reply.body).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Decode,
            message: format!("client decode: {e}"),
        })
    }

    // ---- Sensed (S2) ----

    /// [`Self::call_service`] with the target chosen using an exact-provider
    /// readiness capture (sensing plan S2).
    ///
    /// `readiness` must be a snapshot of `nrpc:<service>`: take it from a
    /// [`SensingWatch`](crate::sensing::SensingWatch) opened with
    /// `SensingQuery::new(format!("nrpc:{service}"))`. A snapshot of any other
    /// capability is treated as **no evidence**, and the call routes exactly
    /// like [`Self::call_service`]. Readiness for one interest never steers a
    /// call to another.
    ///
    /// The candidates are [`Self::call_service`]'s, authorized the same way
    /// and before sensing is consulted. Among them:
    /// - the best-ranked viable provider is called;
    /// - with none viable, the routing policy chooses among the providers the
    ///   snapshot has no verdict for;
    /// - with every candidate not-ready, the policy chooses among all of them.
    ///
    /// Nothing is pruned, and sensing never adds a provider.
    ///
    /// **One target, one invocation.** A provider admission denial, a timeout
    /// or any other post-dispatch failure is returned as-is. It is never
    /// retried against the next candidate, because the request may already
    /// have executed.
    ///
    /// Which providers can appear in a snapshot: today, only providers this
    /// node discovers through its own organization's owner-private plane
    /// (`serve_org`). A provider that serves `service` only publicly is never
    /// sensed, so it routes exactly as it would unsensed.
    pub async fn call_service_sensed(
        &self,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
        readiness: &crate::sensing::SensingSnapshot,
    ) -> std::result::Result<RpcReply, RpcError> {
        call_service_sensed_on_node(self.node(), service, payload, opts, readiness).await
    }

    /// The typed form of [`Self::call_service_sensed`]. The request is encoded
    /// with `opts.codec` and the reply decoded with it.
    pub async fn call_service_typed_sensed<Req, Resp>(
        &self,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
        readiness: &crate::sensing::SensingSnapshot,
    ) -> std::result::Result<Resp, RpcError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = opts.codec.encode(request).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!("client encode: {e}"),
        })?;
        let reply = self
            .call_service_sensed(service, Bytes::from(body), opts.raw, readiness)
            .await?;
        opts.codec.decode(&reply.body).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Decode,
            message: format!("client decode: {e}"),
        })
    }

    /// The streaming form of [`Self::call_service_sensed`], with the same
    /// target choice and the same unary-only refusal of an org proof intent
    /// as [`Self::call_service_streaming`].
    pub async fn call_service_streaming_sensed(
        &self,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
        readiness: &crate::sensing::SensingSnapshot,
    ) -> std::result::Result<RpcStream, RpcError> {
        call_service_streaming_sensed_on_node(self.node(), service, payload, opts, readiness).await
    }

    // ---- Streaming (raw) ----

    /// Register a raw-bytes streaming RPC handler on `service`. The
    /// handler receives the request body plus an [`RpcResponseSink`]
    /// it writes raw chunks to via `sink.send(body)`. Wire codec is
    /// the user's concern.
    ///
    /// Same auto-registration as [`Self::serve_rpc`] (request channel
    /// plus reply prefix). For typed handlers (auto serde), use
    /// [`Self::serve_rpc_streaming_typed`] instead.
    pub fn serve_rpc_streaming<H: RpcStreamingHandler>(
        &self,
        service: &str,
        handler: Arc<H>,
    ) -> std::result::Result<ServeHandle, ServeError> {
        self.auto_register_rpc_channels(service);
        self.node().serve_rpc_streaming(service, handler)
    }

    /// Direct-addressed streaming call. Returns an [`RpcStream`] that
    /// yields raw chunks as `Result<Bytes, RpcError>`. Dropping the
    /// stream emits CANCEL to the server.
    pub async fn call_streaming(
        &self,
        target_node_id: u64,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
    ) -> std::result::Result<RpcStream, RpcError> {
        self.node()
            .call_streaming(target_node_id, service, payload, opts)
            .await
    }

    /// Service-name streaming call. Consults the capability index
    /// for nodes advertising `nrpc:<service>`, picks one per
    /// `opts.routing_policy`, opens a streaming call. Mirror of
    /// [`Self::call_service`] for the streaming response shape.
    pub async fn call_service_streaming(
        &self,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
    ) -> std::result::Result<RpcStream, RpcError> {
        self.node()
            .call_service_streaming(service, payload, opts)
            .await
    }

    // ---- Streaming (typed) ----

    /// Register a typed streaming RPC handler. The handler receives
    /// a deserialized `Req` plus a [`ResponseSinkTyped<Resp>`] that
    /// auto-encodes each `send(&value)` per the codec. Returning
    /// `Ok(())` closes the stream cleanly; `Err(message)` closes it
    /// with `RpcStatus::Application(NRPC_TYPED_HANDLER_ERROR)` and
    /// the message in the terminal frame's body.
    pub fn serve_rpc_streaming_typed<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        handler: F,
    ) -> std::result::Result<ServeHandle, ServeError>
    where
        Req: DeserializeOwned + Send + Sync + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(Req, ResponseSinkTyped<Resp>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = std::result::Result<(), String>> + Send + 'static,
    {
        let typed = TypedStreamingRpcHandler {
            codec,
            inner: Arc::new(handler),
            _req: std::marker::PhantomData::<Req>,
            _resp: std::marker::PhantomData::<Resp>,
        };
        self.auto_register_rpc_channels(service);
        self.node().serve_rpc_streaming(service, Arc::new(typed))
    }

    /// Direct-addressed typed streaming call. Encodes `request` via
    /// `opts.codec`, opens the streaming call, returns an
    /// [`RpcStreamTyped<Resp>`] that decodes each chunk on the fly.
    /// Decode failures terminate the stream with a single
    /// `RpcError::Codec` (decode direction) carrying the diagnostic.
    pub async fn call_streaming_typed<Req, Resp>(
        &self,
        target_node_id: u64,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
    ) -> std::result::Result<RpcStreamTyped<Resp>, RpcError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = opts.codec.encode(request).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!("client encode: {e}"),
        })?;
        let inner = self
            .call_streaming(target_node_id, service, Bytes::from(body), opts.raw)
            .await?;
        Ok(RpcStreamTyped {
            inner,
            codec: opts.codec,
            done: false,
            _resp: std::marker::PhantomData,
        })
    }

    /// Service-name typed streaming call. Mirror of
    /// [`Self::call_streaming_typed`] but routes via the capability
    /// index. Riding [`Self::call_service_streaming`] underneath.
    pub async fn call_service_streaming_typed<Req, Resp>(
        &self,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
    ) -> std::result::Result<RpcStreamTyped<Resp>, RpcError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = opts.codec.encode(request).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!("client encode: {e}"),
        })?;
        let inner = self
            .call_service_streaming(service, Bytes::from(body), opts.raw)
            .await?;
        Ok(RpcStreamTyped {
            inner,
            codec: opts.codec,
            done: false,
            _resp: std::marker::PhantomData,
        })
    }

    // ---- Client-streaming (raw + typed) — Phase C / E ----

    /// Register a raw-bytes client-streaming RPC handler on
    /// `service`. The handler receives the request stream (raw
    /// chunk bodies) and returns one terminal response payload.
    /// Wire codec is the user's concern; for typed handlers use
    /// [`Self::serve_rpc_client_stream_typed`].
    pub fn serve_rpc_client_stream<H: RpcClientStreamingHandler>(
        &self,
        service: &str,
        handler: Arc<H>,
    ) -> std::result::Result<ServeHandle, ServeError> {
        self.auto_register_rpc_channels(service);
        self.node().serve_rpc_client_stream(service, handler)
    }

    /// Direct-addressed raw client-streaming call. Returns a
    /// [`ClientStreamCallRaw`] handle. Push chunks via `send`,
    /// then `finish` to await the terminal RESPONSE.
    pub async fn call_client_stream(
        &self,
        target_node_id: u64,
        service: &str,
        opts: CallOptions,
    ) -> std::result::Result<ClientStreamCallRaw, RpcError> {
        self.node()
            .call_client_stream(target_node_id, service, opts)
            .await
    }

    /// Register a typed client-streaming handler. Mirror of
    /// [`Self::serve_rpc_typed`] for the multi-request shape.
    /// Receives a [`RequestStreamTyped<Req>`] (auto-decodes each
    /// inbound chunk via `codec`), returns one terminal `Resp`
    /// (auto-encoded). `Err(String)` surfaces as
    /// `RpcError::ServerError(Application(NRPC_TYPED_HANDLER_ERROR))`.
    pub fn serve_rpc_client_stream_typed<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        handler: F,
    ) -> std::result::Result<ServeHandle, ServeError>
    where
        Req: DeserializeOwned + Send + Sync + Unpin + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(RequestStreamTyped<Req>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = std::result::Result<Resp, String>> + Send + 'static,
    {
        let typed = TypedClientStreamingRpcHandler {
            codec,
            inner: Arc::new(handler),
            _req: std::marker::PhantomData::<Req>,
            _resp: std::marker::PhantomData::<Resp>,
        };
        self.auto_register_rpc_channels(service);
        self.node()
            .serve_rpc_client_stream(service, Arc::new(typed))
    }

    /// Direct-addressed typed client-streaming call. Returns a
    /// [`ClientStreamCallTyped<Req, Resp>`] handle.
    pub async fn call_client_stream_typed<Req, Resp>(
        &self,
        target_node_id: u64,
        service: &str,
        opts: CallOptionsTyped,
    ) -> std::result::Result<ClientStreamCallTyped<Req, Resp>, RpcError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let inner = self
            .call_client_stream(target_node_id, service, opts.raw)
            .await?;
        Ok(ClientStreamCallTyped {
            inner,
            codec: opts.codec,
            _req: std::marker::PhantomData,
            _resp: std::marker::PhantomData,
        })
    }

    // ---- Duplex (raw + typed) — Phase D / E ----

    /// Register a raw-bytes duplex RPC handler on `service`. The
    /// handler receives both a request stream AND a response sink
    /// for emitting multi-fire response chunks. Returns `Ok(())`
    /// to close cleanly; `Err(RpcHandlerError)` for failure
    /// mapping. For typed handlers use [`Self::serve_rpc_duplex_typed`].
    pub fn serve_rpc_duplex<H: RpcDuplexHandler>(
        &self,
        service: &str,
        handler: Arc<H>,
    ) -> std::result::Result<ServeHandle, ServeError> {
        self.auto_register_rpc_channels(service);
        self.node().serve_rpc_duplex(service, handler)
    }

    /// Direct-addressed raw duplex call. Returns a
    /// [`DuplexCallRaw`] handle with both send and receive
    /// surfaces. Use `into_split` to peel off the two halves.
    pub async fn call_duplex(
        &self,
        target_node_id: u64,
        service: &str,
        opts: CallOptions,
    ) -> std::result::Result<DuplexCallRaw, RpcError> {
        self.node().call_duplex(target_node_id, service, opts).await
    }

    /// Register a typed duplex handler. Receives a
    /// [`RequestStreamTyped<Req>`] (auto-decodes inbound chunks)
    /// and a [`ResponseSinkTyped<Resp>`] (auto-encodes outbound
    /// chunks). Returns `Ok(())` for clean close.
    pub fn serve_rpc_duplex_typed<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        handler: F,
    ) -> std::result::Result<ServeHandle, ServeError>
    where
        Req: DeserializeOwned + Send + Sync + Unpin + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(RequestStreamTyped<Req>, ResponseSinkTyped<Resp>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = std::result::Result<(), String>> + Send + 'static,
    {
        let typed = TypedDuplexRpcHandler {
            codec,
            inner: Arc::new(handler),
            _req: std::marker::PhantomData::<Req>,
            _resp: std::marker::PhantomData::<Resp>,
        };
        self.auto_register_rpc_channels(service);
        self.node().serve_rpc_duplex(service, Arc::new(typed))
    }

    /// Direct-addressed typed duplex call. Returns a
    /// [`DuplexCallTyped<Req, Resp>`] handle.
    pub async fn call_duplex_typed<Req, Resp>(
        &self,
        target_node_id: u64,
        service: &str,
        opts: CallOptionsTyped,
    ) -> std::result::Result<DuplexCallTyped<Req, Resp>, RpcError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let inner = self.call_duplex(target_node_id, service, opts.raw).await?;
        Ok(DuplexCallTyped {
            inner,
            codec: opts.codec,
            done: false,
            _req: std::marker::PhantomData,
            _resp: std::marker::PhantomData,
        })
    }
}

// ============================================================================
// Typed streaming sink + stream wrappers.
// ============================================================================

/// Typed counterpart of [`RpcResponseSink`]. Each `send(&value)`
/// encodes via the codec captured at handler registration, then
/// hands the bytes to the underlying raw sink.
///
/// Encode failures are surfaced as a `String` `Err` so the handler
/// can decide whether to abort the stream (return `Err`) or
/// continue. The raw sink itself never blocks and never errors
/// from a back-pressure standpoint — it discards if the caller has
/// already dropped the stream.
pub struct ResponseSinkTyped<Resp> {
    inner: RpcResponseSink,
    codec: Codec,
    _resp: std::marker::PhantomData<fn(Resp)>,
}

impl<Resp> ResponseSinkTyped<Resp> {
    /// Crate-internal construction seam (F-S3.2-1, Main's ruling): wrap an
    /// already-opened raw sink in the typed veneer. `pub(crate)`.
    pub(crate) fn from_raw(inner: RpcResponseSink, codec: Codec) -> Self {
        Self {
            inner,
            codec,
            _resp: std::marker::PhantomData,
        }
    }
}

impl<Resp: Serialize> ResponseSinkTyped<Resp> {
    /// Encode `value` with the captured codec and emit it as one
    /// non-terminal chunk. Returns `Err(message)` if encoding fails;
    /// the chunk is NOT sent in that case.
    ///
    /// **Lossy, and silent about it.** Never waits: when the per-call
    /// queue is full (the handler out-produces the caller) or the call
    /// has ended, the chunk is dropped and this still returns `Ok(())`.
    /// Use [`Self::try_send`] to see the drop, or [`Self::send_wait`]
    /// when every chunk must arrive.
    pub fn send(&self, value: &Resp) -> std::result::Result<(), String> {
        let bytes = self
            .codec
            .encode(value)
            .map_err(|e| format!("typed streaming sink encode: {e}"))?;
        self.inner.send(bytes);
        Ok(())
    }

    /// [`Self::send`], reporting a dropped chunk: `Ok(true)` when it was
    /// queued, `Ok(false)` when it was dropped (queue full, or the call
    /// has ended), `Err` when encoding failed (nothing was sent). Never
    /// waits. The Node and Python sinks' `send` return the same
    /// queued/dropped flag.
    pub fn try_send(&self, value: &Resp) -> std::result::Result<bool, String> {
        let bytes = self
            .codec
            .encode(value)
            .map_err(|e| format!("typed streaming sink encode: {e}"))?;
        Ok(self.inner.try_send(bytes))
    }

    /// Backpressured [`Self::send`]: encode `value` and park until the
    /// stream's pump has room, instead of dropping the chunk when the
    /// queue is full (the caller withholds credit, or the handler outruns
    /// the pump). Returns `Err` if encoding fails or the call has been torn
    /// down (the chunk was not sent; stop producing).
    ///
    /// Use it for chunks that must not be lost silently — e.g. a stream's
    /// terminal envelope.
    pub async fn send_wait(&self, value: &Resp) -> std::result::Result<(), String> {
        let bytes = self
            .codec
            .encode(value)
            .map_err(|e| format!("typed streaming sink encode: {e}"))?;
        self.inner
            .send_wait(bytes)
            .await
            .map_err(|_| "typed streaming sink closed".to_string())
    }
}

/// Typed counterpart of [`RpcStream`]. Auto-decodes each chunk to
/// `Resp` per the codec captured at call time. Implements
/// `futures::Stream<Item = Result<Resp, RpcError>>`.
///
/// **Decode failure terminates the stream** — once a chunk fails to
/// decode, the next poll yields the decode-error `Err` and
/// subsequent polls return `None`. The underlying [`RpcStream`]'s
/// CANCEL-on-Drop semantics still apply.
pub struct RpcStreamTyped<Resp> {
    inner: RpcStream,
    codec: Codec,
    done: bool,
    _resp: std::marker::PhantomData<fn() -> Resp>,
}

impl<Resp> RpcStreamTyped<Resp> {
    /// Crate-internal construction seam (F-S3.2-1, Main's ruling): wrap an
    /// already-opened raw stream in the typed veneer. `pub(crate)` — the org
    /// facade's typed verbs construct the typed handles over their byte
    /// seams; zero public-API change.
    pub(crate) fn from_raw(inner: RpcStream, codec: Codec) -> Self {
        Self {
            inner,
            codec,
            done: false,
            _resp: std::marker::PhantomData,
        }
    }

    /// Server-assigned `call_id` of the underlying stream — useful
    /// for trace correlation / custom logging.
    pub fn call_id(&self) -> u64 {
        self.inner.call_id()
    }
}

impl<Resp: DeserializeOwned + Unpin> futures::Stream for RpcStreamTyped<Resp> {
    type Item = std::result::Result<Resp, RpcError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        let codec = self.codec;
        match std::pin::Pin::new(&mut self.inner).poll_next(cx) {
            std::task::Poll::Ready(Some(Ok(bytes))) => match codec.decode::<Resp>(&bytes) {
                Ok(value) => std::task::Poll::Ready(Some(Ok(value))),
                Err(e) => {
                    self.done = true;
                    std::task::Poll::Ready(Some(Err(RpcError::Codec {
                        direction: CodecDirection::Decode,
                        message: format!("client decode: {e}"),
                    })))
                }
            },
            std::task::Poll::Ready(Some(Err(e))) => {
                self.done = true;
                std::task::Poll::Ready(Some(Err(e)))
            }
            std::task::Poll::Ready(None) => {
                self.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

// ============================================================================
// Internal: typed-handler adapter.
//
// Bridges the user's typed `Fn(Req) -> Future<Result<Resp, _>>`
// closure to the raw `RpcHandler` trait the underlying mesh layer
// expects.
// ============================================================================

struct TypedRpcHandler<Req, Resp, F> {
    codec: Codec,
    inner: Arc<F>,
    _req: std::marker::PhantomData<Req>,
    _resp: std::marker::PhantomData<Resp>,
}

/// A typed unary handler as the raw handler `serve_rpc` takes, for the
/// modules that wrap one (`service_validation`).
#[cfg(feature = "validate")]
pub(crate) fn typed_rpc_handler<Req, Resp, F, Fut>(codec: Codec, handler: F) -> Arc<dyn RpcHandler>
where
    Req: DeserializeOwned + Send + Sync + 'static,
    Resp: Serialize + Send + Sync + 'static,
    F: Fn(Req) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = std::result::Result<Resp, String>> + Send + 'static,
{
    Arc::new(TypedRpcHandler {
        codec,
        inner: Arc::new(handler),
        _req: std::marker::PhantomData::<Req>,
        _resp: std::marker::PhantomData::<Resp>,
    })
}

#[async_trait]
impl<Req, Resp, F, Fut> RpcHandler for TypedRpcHandler<Req, Resp, F>
where
    Req: DeserializeOwned + Send + Sync + 'static,
    Resp: Serialize + Send + Sync + 'static,
    F: Fn(Req) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = std::result::Result<Resp, String>> + Send + 'static,
{
    async fn call(
        &self,
        ctx: RpcContext,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        // Decode the request body. A bad body is a caller error
        // — surface as `Application(0x4000)` with the decode
        // diagnostic so the caller can distinguish "I sent
        // nonsense" from a server-internal failure.
        let req: Req = match self.codec.decode(&ctx.payload.body) {
            Ok(r) => r,
            Err(e) => {
                return Err(RpcHandlerError::Application {
                    code: NRPC_TYPED_BAD_REQUEST,
                    message: format!("typed handler: bad request body: {e}"),
                })
            }
        };
        // Run the user's closure.
        let resp = (self.inner)(req)
            .await
            .map_err(|message| RpcHandlerError::Application {
                code: NRPC_TYPED_HANDLER_ERROR,
                message,
            })?;
        // Encode the response body.
        let body = self
            .codec
            .encode(&resp)
            .map_err(|e| RpcHandlerError::Internal(format!("typed handler encode: {e}")))?;
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: body.into(),
        })
    }
}

// ============================================================================
// Internal: typed streaming-handler adapter.
//
// Bridges `Fn(Req, ResponseSinkTyped<Resp>) -> Future<Result<(),
// String>>` to the raw `RpcStreamingHandler` trait.
// ============================================================================

struct TypedStreamingRpcHandler<Req, Resp, F> {
    codec: Codec,
    inner: Arc<F>,
    _req: std::marker::PhantomData<Req>,
    _resp: std::marker::PhantomData<Resp>,
}

/// A typed server-streaming handler as the raw handler
/// `serve_rpc_streaming` takes, for the modules that wrap one
/// (`service_validation`).
#[cfg(feature = "validate")]
pub(crate) fn typed_streaming_rpc_handler<Req, Resp, F, Fut>(
    codec: Codec,
    handler: F,
) -> Arc<dyn RpcStreamingHandler>
where
    Req: DeserializeOwned + Send + Sync + 'static,
    Resp: Serialize + Send + Sync + 'static,
    F: Fn(Req, ResponseSinkTyped<Resp>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = std::result::Result<(), String>> + Send + 'static,
{
    Arc::new(TypedStreamingRpcHandler {
        codec,
        inner: Arc::new(handler),
        _req: std::marker::PhantomData::<Req>,
        _resp: std::marker::PhantomData::<Resp>,
    })
}

#[async_trait]
impl<Req, Resp, F, Fut> RpcStreamingHandler for TypedStreamingRpcHandler<Req, Resp, F>
where
    Req: DeserializeOwned + Send + Sync + 'static,
    Resp: Serialize + Send + Sync + 'static,
    F: Fn(Req, ResponseSinkTyped<Resp>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = std::result::Result<(), String>> + Send + 'static,
{
    async fn call(
        &self,
        ctx: RpcContext,
        sink: RpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        let req: Req = match self.codec.decode(&ctx.payload.body) {
            Ok(r) => r,
            Err(e) => {
                return Err(RpcHandlerError::Application {
                    code: NRPC_TYPED_BAD_REQUEST,
                    message: format!("typed streaming handler: bad request body: {e}"),
                })
            }
        };
        let typed_sink = ResponseSinkTyped {
            inner: sink,
            codec: self.codec,
            _resp: std::marker::PhantomData,
        };
        (self.inner)(req, typed_sink)
            .await
            .map_err(|message| RpcHandlerError::Application {
                code: NRPC_TYPED_HANDLER_ERROR,
                message,
            })
    }
}

// `Mesh::node()` is a private accessor on `crate::mesh::Mesh` that
// returns the underlying `Arc<MeshNode>`. Add it (or expose the
// existing field) as a small `pub(crate)` shim if it isn't there
// yet.
//
// The `crate::mesh::Mesh` type holds `node: Arc<MeshNode>` (private).
// We expose a `pub(crate) fn node(&self) -> &Arc<MeshNode>` accessor
// on `Mesh` in the same commit so this module can delegate.

// ============================================================================
// Phase E — SDK veneer for client-streaming / duplex.
//
// Substrate types (RequestStream, ClientStreamCallRaw,
// DuplexCallRaw, etc.) yield raw `Bytes`. The veneer wraps them in
// typed primitives that auto-encode on send and auto-decode on
// poll via a captured `Codec`. Adds zero new wire bits — every
// frame on the wire is exactly what the substrate emits.
//
// `Chunk<T>` is the SDK-internal classification of inbound
// request frames: `Init` for the first item (whose body came
// from the initial REQUEST), `Data` for subsequent items (whose
// bodies came from REQUEST_CHUNKs). Pure SDK abstraction — the
// wire only knows flag bits.
// ============================================================================

/// SDK-internal classification of an inbound typed request frame.
/// NOT a wire encoding — the wire stays flag-bit-tagged. The
/// veneer constructs `Chunk<T>` values by tracking "have I seen
/// the first item yet" on the substrate's `RequestStream`.
///
/// Users typically don't see this type — [`RequestStreamTyped<Req>`]
/// yields the bare `Req` flattened. The opt-in
/// [`ChunkedRequestStream<Req>`] (via
/// [`RequestStreamTyped::into_chunked`]) exposes the
/// distinction for callers that need it.
///
/// Bidi streaming plan (Phase E).
#[derive(Debug, Clone)]
pub enum Chunk<T> {
    /// First decoded item on the request stream — corresponds to
    /// the initial REQUEST's body.
    Init(T),
    /// Subsequent decoded item — corresponds to a REQUEST_CHUNK
    /// body.
    Data(T),
}

/// Typed counterpart of [`RequestStream`] for the **flattened**
/// API. Yields `Req` (both `Init` and `Data` collapse to a bare
/// `Req`); EOF when the substrate stream closes (REQUEST_END or
/// CANCEL).
///
/// Decode failure terminates the stream with a single
/// `Err(RpcError::Codec)` then closes — mirror of
/// [`RpcStreamTyped`]'s contract on the response side.
///
/// For callers that need to distinguish "first request from this
/// upload session" from "subsequent chunks" (sessions with
/// explicit init handshake, rolling-window aggregation, etc.),
/// call [`Self::into_chunked`] to get a [`ChunkedRequestStream<Req>`]
/// instead.
///
/// Bidi streaming plan (Phase E).
pub struct RequestStreamTyped<Req> {
    inner: RequestStream,
    codec: Codec,
    done: bool,
    /// Tracks whether at least one decoded request has already been
    /// yielded from this handle. Carried into `ChunkedRequestStream`
    /// by [`Self::into_chunked`] so a conversion AFTER partial
    /// consumption does not misclassify the next chunk as
    /// [`Chunk::Init`].
    seen_first: bool,
    _req: std::marker::PhantomData<fn() -> Req>,
}

impl<Req> RequestStreamTyped<Req> {
    /// Crate-internal construction seam (F-S3.2-1, Main's ruling): wrap an
    /// already-opened raw request stream in the typed veneer. `pub(crate)`.
    pub(crate) fn from_raw(inner: RequestStream, codec: Codec) -> Self {
        Self {
            inner,
            codec,
            done: false,
            seen_first: false,
            _req: std::marker::PhantomData,
        }
    }

    /// Convert this flattened stream into a [`ChunkedRequestStream<Req>`]
    /// that distinguishes [`Chunk::Init`] from [`Chunk::Data`].
    /// Same underlying substrate stream — no extra wire traffic,
    /// no replay.
    ///
    /// `seen_first` is carried over from the source: if this handle
    /// has already yielded at least one item, the next chunk from
    /// the converted stream is [`Chunk::Data`], not [`Chunk::Init`].
    pub fn into_chunked(self) -> ChunkedRequestStream<Req> {
        ChunkedRequestStream {
            inner: self.inner,
            codec: self.codec,
            done: self.done,
            seen_first: self.seen_first,
            _req: std::marker::PhantomData,
        }
    }
}

impl<Req: DeserializeOwned + Unpin> futures::Stream for RequestStreamTyped<Req> {
    type Item = std::result::Result<Req, RpcError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        let codec = self.codec;
        match std::pin::Pin::new(&mut self.inner).poll_next(cx) {
            std::task::Poll::Ready(Some(bytes)) => match codec.decode::<Req>(&bytes) {
                Ok(value) => {
                    self.seen_first = true;
                    std::task::Poll::Ready(Some(Ok(value)))
                }
                Err(e) => {
                    self.done = true;
                    std::task::Poll::Ready(Some(Err(RpcError::Codec {
                        direction: CodecDirection::Decode,
                        message: format!("typed request stream decode: {e}"),
                    })))
                }
            },
            std::task::Poll::Ready(None) => {
                self.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Opt-in variant of [`RequestStreamTyped`] that yields
/// [`Chunk<Req>`] values, distinguishing the first request item
/// ([`Chunk::Init`]) from subsequent items ([`Chunk::Data`]).
/// EOF is signaled by the stream returning `None`, same as the
/// flattened variant.
///
/// Bidi streaming plan (Phase E).
pub struct ChunkedRequestStream<Req> {
    inner: RequestStream,
    codec: Codec,
    done: bool,
    seen_first: bool,
    _req: std::marker::PhantomData<fn() -> Req>,
}

impl<Req: DeserializeOwned + Unpin> futures::Stream for ChunkedRequestStream<Req> {
    type Item = std::result::Result<Chunk<Req>, RpcError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        let codec = self.codec;
        match std::pin::Pin::new(&mut self.inner).poll_next(cx) {
            std::task::Poll::Ready(Some(bytes)) => match codec.decode::<Req>(&bytes) {
                Ok(value) => {
                    let chunk = if self.seen_first {
                        Chunk::Data(value)
                    } else {
                        self.seen_first = true;
                        Chunk::Init(value)
                    };
                    std::task::Poll::Ready(Some(Ok(chunk)))
                }
                Err(e) => {
                    self.done = true;
                    std::task::Poll::Ready(Some(Err(RpcError::Codec {
                        direction: CodecDirection::Decode,
                        message: format!("typed request stream decode: {e}"),
                    })))
                }
            },
            std::task::Poll::Ready(None) => {
                self.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Typed caller-side handle for a client-streaming call. Encodes
/// each `send(&Req)` via the captured `Codec`; decodes the
/// terminal RESPONSE body into `Resp` on `finish`.
///
/// Bidi streaming plan (Phase E).
pub struct ClientStreamCallTyped<Req, Resp> {
    inner: ClientStreamCallRaw,
    codec: Codec,
    _req: std::marker::PhantomData<fn(Req)>,
    _resp: std::marker::PhantomData<fn() -> Resp>,
}

impl<Req, Resp> ClientStreamCallTyped<Req, Resp> {
    /// Crate-internal construction seam (F-S3.2-1, Main's ruling): wrap an
    /// already-opened raw call in the typed veneer. `pub(crate)`.
    pub(crate) fn from_raw(inner: ClientStreamCallRaw, codec: Codec) -> Self {
        Self {
            inner,
            codec,
            _req: std::marker::PhantomData,
            _resp: std::marker::PhantomData,
        }
    }
}

impl<Req: Serialize, Resp: DeserializeOwned> ClientStreamCallTyped<Req, Resp> {
    /// Encode `value` via the captured codec and publish it as
    /// the next REQUEST / REQUEST_CHUNK frame.
    pub async fn send(&mut self, value: &Req) -> std::result::Result<(), RpcError> {
        let bytes = self.codec.encode(value).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!("client stream typed encode: {e}"),
        })?;
        self.inner.send(Bytes::from(bytes)).await
    }

    /// Close the upload and await the typed terminal response.
    pub async fn finish(self) -> std::result::Result<Resp, RpcError> {
        let reply = self.inner.finish().await?;
        self.codec.decode(&reply.body).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Decode,
            message: format!("client stream typed decode: {e}"),
        })
    }

    /// Server-assigned `call_id` of the underlying call.
    pub fn call_id(&self) -> u64 {
        self.inner.call_id()
    }

    /// Whether the upload side is flow-controlled.
    pub fn flow_controlled(&self) -> bool {
        self.inner.flow_controlled()
    }
}

/// Typed caller-side handle for a duplex call. Combines a
/// [`DuplexSinkTyped<Req>`] (upload) and [`DuplexStreamTyped<Resp>`]
/// (download). For the "encoder task + decoder task" use case,
/// call [`Self::into_split`] to peel off the two halves.
///
/// Bidi streaming plan (Phase E).
pub struct DuplexCallTyped<Req, Resp> {
    inner: DuplexCallRaw,
    codec: Codec,
    /// Latched true after the response stream surfaces a terminal
    /// state (decode error, raw error, EOF). Subsequent `poll_next`
    /// calls return `Ready(None)` — matches the contract that
    /// [`DuplexStreamTyped`] enforces.
    done: bool,
    _req: std::marker::PhantomData<fn(Req)>,
    _resp: std::marker::PhantomData<fn() -> Resp>,
}

impl<Req, Resp> DuplexCallTyped<Req, Resp> {
    /// Crate-internal construction seam (F-S3.2-1, Main's ruling): wrap an
    /// already-opened raw duplex call in the typed veneer. `pub(crate)`.
    pub(crate) fn from_raw(inner: DuplexCallRaw, codec: Codec) -> Self {
        Self {
            inner,
            codec,
            done: false,
            _req: std::marker::PhantomData,
            _resp: std::marker::PhantomData,
        }
    }
}

impl<Req: Serialize, Resp: DeserializeOwned + Unpin> DuplexCallTyped<Req, Resp> {
    /// Encode and publish one request frame.
    pub async fn send(&mut self, value: &Req) -> std::result::Result<(), RpcError> {
        let bytes = self.codec.encode(value).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!("duplex typed encode: {e}"),
        })?;
        self.inner.send(Bytes::from(bytes)).await
    }

    /// Close the upload direction. Response stream stays open.
    pub async fn finish_sending(&mut self) -> std::result::Result<(), RpcError> {
        self.inner.finish_sending().await
    }

    /// Server-assigned `call_id`.
    pub fn call_id(&self) -> u64 {
        self.inner.call_id()
    }

    /// Whether the upload side is flow-controlled.
    pub fn flow_controlled(&self) -> bool {
        self.inner.flow_controlled()
    }

    /// Split into independent typed halves. Both halves hold an
    /// `Arc<DuplexInner>` (via the substrate types); CANCEL fires
    /// only when BOTH halves drop without a clean close.
    pub fn into_split(self) -> (DuplexSinkTyped<Req>, DuplexStreamTyped<Resp>) {
        let (sink, stream) = self.inner.into_split();
        (
            DuplexSinkTyped {
                inner: sink,
                codec: self.codec,
                _req: std::marker::PhantomData,
            },
            DuplexStreamTyped {
                inner: stream,
                codec: self.codec,
                done: false,
                _resp: std::marker::PhantomData,
            },
        )
    }
}

impl<Req, Resp: DeserializeOwned + Unpin> futures::Stream for DuplexCallTyped<Req, Resp> {
    type Item = std::result::Result<Resp, RpcError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        let codec = self.codec;
        match std::pin::Pin::new(&mut self.inner).poll_next(cx) {
            std::task::Poll::Ready(Some(Ok(bytes))) => match codec.decode::<Resp>(&bytes) {
                Ok(value) => std::task::Poll::Ready(Some(Ok(value))),
                Err(e) => {
                    self.done = true;
                    std::task::Poll::Ready(Some(Err(RpcError::Codec {
                        direction: CodecDirection::Decode,
                        message: format!("duplex typed decode: {e}"),
                    })))
                }
            },
            std::task::Poll::Ready(Some(Err(e))) => {
                self.done = true;
                std::task::Poll::Ready(Some(Err(e)))
            }
            std::task::Poll::Ready(None) => {
                self.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Typed send-half of a split duplex call.
pub struct DuplexSinkTyped<Req> {
    inner: DuplexSink,
    codec: Codec,
    _req: std::marker::PhantomData<fn(Req)>,
}

impl<Req: Serialize> DuplexSinkTyped<Req> {
    /// Encode + send one request frame.
    pub async fn send(&mut self, value: &Req) -> std::result::Result<(), RpcError> {
        let bytes = self.codec.encode(value).map_err(|e| RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!("duplex typed encode: {e}"),
        })?;
        self.inner.send(Bytes::from(bytes)).await
    }

    /// Close the upload direction.
    pub async fn finish_sending(self) -> std::result::Result<(), RpcError> {
        self.inner.finish_sending().await
    }

    /// Server-assigned `call_id`.
    pub fn call_id(&self) -> u64 {
        self.inner.call_id()
    }
}

/// Typed receive-half of a split duplex call. Implements
/// `futures::Stream<Item = Result<Resp, RpcError>>`. Decode
/// failure surfaces one `Err(RpcError::Codec)` then closes.
pub struct DuplexStreamTyped<Resp> {
    inner: DuplexStream,
    codec: Codec,
    done: bool,
    _resp: std::marker::PhantomData<fn() -> Resp>,
}

impl<Resp> DuplexStreamTyped<Resp> {
    /// Server-assigned `call_id`.
    pub fn call_id(&self) -> u64 {
        self.inner.call_id()
    }
}

impl<Resp: DeserializeOwned + Unpin> futures::Stream for DuplexStreamTyped<Resp> {
    type Item = std::result::Result<Resp, RpcError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        let codec = self.codec;
        match std::pin::Pin::new(&mut self.inner).poll_next(cx) {
            std::task::Poll::Ready(Some(Ok(bytes))) => match codec.decode::<Resp>(&bytes) {
                Ok(value) => std::task::Poll::Ready(Some(Ok(value))),
                Err(e) => {
                    self.done = true;
                    std::task::Poll::Ready(Some(Err(RpcError::Codec {
                        direction: CodecDirection::Decode,
                        message: format!("duplex typed decode: {e}"),
                    })))
                }
            },
            std::task::Poll::Ready(Some(Err(e))) => {
                self.done = true;
                std::task::Poll::Ready(Some(Err(e)))
            }
            std::task::Poll::Ready(None) => {
                self.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

// ============================================================================
// Internal: typed client-streaming-handler adapter.
//
// Bridges `Fn(RequestStreamTyped<Req>) -> Future<Result<Resp, String>>`
// to the raw `RpcClientStreamingHandler` trait.
// ============================================================================

struct TypedClientStreamingRpcHandler<Req, Resp, F> {
    codec: Codec,
    inner: Arc<F>,
    _req: std::marker::PhantomData<Req>,
    _resp: std::marker::PhantomData<Resp>,
}

#[async_trait]
impl<Req, Resp, F, Fut> RpcClientStreamingHandler for TypedClientStreamingRpcHandler<Req, Resp, F>
where
    Req: DeserializeOwned + Send + Sync + Unpin + 'static,
    Resp: Serialize + Send + Sync + 'static,
    F: Fn(RequestStreamTyped<Req>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = std::result::Result<Resp, String>> + Send + 'static,
{
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        requests: RequestStream,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        let typed_requests = RequestStreamTyped {
            inner: requests,
            codec: self.codec,
            done: false,
            seen_first: false,
            _req: std::marker::PhantomData,
        };
        let resp =
            (self.inner)(typed_requests)
                .await
                .map_err(|message| RpcHandlerError::Application {
                    code: NRPC_TYPED_HANDLER_ERROR,
                    message,
                })?;
        let body = self
            .codec
            .encode(&resp)
            .map_err(|e| RpcHandlerError::Internal(format!("typed handler encode: {e}")))?;
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: body.into(),
        })
    }
}

// ============================================================================
// Internal: typed duplex-handler adapter.
//
// Bridges `Fn(RequestStreamTyped<Req>, ResponseSinkTyped<Resp>) ->
// Future<Result<(), String>>` to the raw `RpcDuplexHandler` trait.
// ============================================================================

struct TypedDuplexRpcHandler<Req, Resp, F> {
    codec: Codec,
    inner: Arc<F>,
    _req: std::marker::PhantomData<Req>,
    _resp: std::marker::PhantomData<Resp>,
}

#[async_trait]
impl<Req, Resp, F, Fut> RpcDuplexHandler for TypedDuplexRpcHandler<Req, Resp, F>
where
    Req: DeserializeOwned + Send + Sync + Unpin + 'static,
    Resp: Serialize + Send + Sync + 'static,
    F: Fn(RequestStreamTyped<Req>, ResponseSinkTyped<Resp>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = std::result::Result<(), String>> + Send + 'static,
{
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        requests: RequestStream,
        responses: RpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        let typed_requests = RequestStreamTyped {
            inner: requests,
            codec: self.codec,
            done: false,
            seen_first: false,
            _req: std::marker::PhantomData,
        };
        let typed_sink = ResponseSinkTyped {
            inner: responses,
            codec: self.codec,
            _resp: std::marker::PhantomData,
        };
        (self.inner)(typed_requests, typed_sink)
            .await
            .map_err(|message| RpcHandlerError::Application {
                code: NRPC_TYPED_HANDLER_ERROR,
                message,
            })
    }
}

/// Unstable binding bridge; not supported API. Use
/// [`Mesh::call_service_sensed`] from Rust.
///
/// The SDK's sensed service call on a bare node, for the language bindings,
/// which wrap `MeshNode` directly rather than `Mesh`. This IS the
/// implementation `Mesh::call_service_sensed` runs, so a binding forwards
/// here and inherits the same snapshot join (including the capability
/// match) instead of re-deriving it.
#[doc(hidden)]
pub async fn call_service_sensed_on_node(
    node: &Arc<net::adapter::net::MeshNode>,
    service: &str,
    payload: Bytes,
    opts: CallOptions,
    readiness: &crate::sensing::SensingSnapshot,
) -> std::result::Result<RpcReply, RpcError> {
    let (viable, not_ready) = sensed_inputs_for(service, readiness);
    node.call_service_sensed(service, payload, opts, &viable, &not_ready)
        .await
}

/// Unstable binding bridge; not supported API. The streaming counterpart of
/// [`call_service_sensed_on_node`]; use [`Mesh::call_service_streaming_sensed`]
/// from Rust.
#[doc(hidden)]
pub async fn call_service_streaming_sensed_on_node(
    node: &Arc<net::adapter::net::MeshNode>,
    service: &str,
    payload: Bytes,
    opts: CallOptions,
    readiness: &crate::sensing::SensingSnapshot,
) -> std::result::Result<RpcStream, RpcError> {
    let (viable, not_ready) = sensed_inputs_for(service, readiness);
    node.call_service_streaming_sensed(service, payload, opts, &viable, &not_ready)
        .await
}

/// The sensed-selection inputs `readiness` contributes to a call of
/// `service`: its viable rank order and its not-ready set, or nothing at all
/// when the capture is of a different capability than `nrpc:<service>`.
///
/// A mismatched capture is treated as absent evidence rather than refused:
/// the call still has its full authorized candidate set and routes as
/// unsensed. What must never happen is a readiness verdict about one interest
/// steering a call to another (sensing plan §6 #21).
fn sensed_inputs_for(
    service: &str,
    readiness: &crate::sensing::SensingSnapshot,
) -> (Vec<u64>, std::collections::HashSet<u64>) {
    let wanted = readiness
        .capability()
        .strip_prefix("nrpc:")
        .is_some_and(|named| named == service);
    if !wanted {
        return (Vec::new(), std::collections::HashSet::new());
    }
    let (viable, not_ready) = readiness.exact_order_inputs();
    (viable.to_vec(), not_ready)
}

#[cfg(test)]
mod sensed_inputs_tests {
    use super::sensed_inputs_for;
    use crate::sensing::{SensedViability, SensingSnapshot};

    fn snapshot(capability: &str) -> SensingSnapshot {
        SensingSnapshot::for_test(
            capability,
            &[
                (1, SensedViability::Viable),
                (2, SensedViability::NotViable),
            ],
            &[1],
        )
    }

    /// A snapshot of `nrpc:<service>` contributes its own classes.
    #[test]
    fn the_matching_capture_contributes_its_classes() {
        let (viable, not_ready) = sensed_inputs_for("infer", &snapshot("nrpc:infer"));
        assert_eq!(viable, vec![1]);
        assert_eq!(not_ready, [2].into_iter().collect());
    }

    /// §6 #21: a capture of any other interest (a different service, a bare
    /// capability name, a prefix collision) contributes nothing. RED against a
    /// join that ignores the capability, or matches by prefix.
    #[test]
    fn an_unrelated_capture_contributes_nothing() {
        for other in [
            "nrpc:other",
            "infer",
            "nrpc:infer.v2",
            "nrpc:inf",
            "nrpc:",
            "",
        ] {
            let (viable, not_ready) = sensed_inputs_for("infer", &snapshot(other));
            assert!(viable.is_empty() && not_ready.is_empty(), "{other:?}");
        }
    }
}

#[cfg(test)]
mod auto_register_covers_every_serve_variant {
    //! H2 (2026-07-31 channel-auth audit): the "operator ACLs survive
    //! `serve_rpc*`" guarantee lives in `auto_register_rpc_channels`,
    //! which every serving entry point calls **independently**. A
    //! behavioural test of one variant (see
    //! `sdk/tests/mesh_rpc_acl_preserved.rs`) proves the helper is
    //! correct; it cannot prove a *new* variant remembered to call it.
    //!
    //! This is that second half: a source-level witness that every
    //! `pub fn serve_rpc*` routes through the helper. Adding a ninth
    //! variant without the call fails here rather than silently
    //! shipping a path that clobbers operator configuration. The
    //! codebase uses the same technique for
    //! `authorize_subscribe_only_suppresses_cap_for_already_subscribed`.

    /// Every `pub fn serve_rpc…` in this file must call
    /// `auto_register_rpc_channels` in its body.
    #[test]
    fn every_serve_rpc_variant_calls_auto_register() {
        let full = include_str!("mesh_rpc.rs");
        // Scan production code only. Two reasons, both learned the hard
        // way when this test first ran and reported nine variants:
        //
        // 1. This module's own search literals appear verbatim in the
        //    file, so an unanchored scan matches itself.
        // 2. The final real variant's body window would otherwise run
        //    to EOF and swallow the `body.contains(...)` assertion
        //    below — making that variant pass on the strength of this
        //    test's own source text rather than its implementation.
        let src = match full.find("\n#[cfg(test)]") {
            Some(i) => &full[..i],
            None => full,
        };
        let mut checked = 0usize;
        let mut offset = 0usize;

        // Anchored at a line start so a literal inside a string (which
        // is preceded by `"`, not a newline) can never match.
        while let Some(rel) = src[offset..].find("\n    pub fn serve_rpc") {
            let start = offset + rel + 1; // skip the newline
                                          // Name runs to the first `<` (generics) or `(` (args).
            let name_start = start + "    pub fn ".len();
            let name_end = src[name_start..]
                .find(['<', '('])
                .map(|i| name_start + i)
                .expect("a fn signature must have generics or an arg list");
            let name = &src[name_start..name_end];

            // Scan to the next top-level `pub fn` so the window is this
            // variant's body and nothing else.
            let body_end = src[name_end..]
                .find("\n    pub fn ")
                .map(|i| name_end + i)
                .unwrap_or(src.len());
            let body = &src[name_end..body_end];

            assert!(
                body.contains("self.auto_register_rpc_channels(service)"),
                "regression (H2): `{name}` does not call \
                 `auto_register_rpc_channels`. Every serving entry point \
                 must, or it will register nothing (breaking dynamic reply \
                 subscriptions) or — if reinstated as a replacing insert — \
                 silently discard an operator's pre-installed channel ACL."
            );
            checked += 1;
            offset = body_end;
        }

        assert_eq!(
            checked, 9,
            "expected 9 `serve_rpc*` variants; found {checked}. If a variant \
             was added or removed, update this count deliberately — the point \
             is that the set is enumerated, not discovered."
        );
    }

    /// Core owns the nRPC channel policy, and every SDK hop stays out
    /// of it.
    ///
    /// Only ownership is scanned here. The H2/H3 content of the
    /// implementation is pinned by
    /// `rpc_service_defaults_are_install_if_absent_and_origin_bound`
    /// next to it in `net`'s `channel/config.rs`.
    ///
    /// Why the policy is on the registry at all: the serve paths do not
    /// share a receiver. `serve_rpc*` and the aggregator go through
    /// `Mesh`; the org facade's `serve_org_bytes_node` holds an
    /// `Arc<MeshNode>` for the language bindings. Every copy written per
    /// receiver has drifted — the aggregator's, then the org path's,
    /// each missing H2 and H3 after they were fixed for `serve_rpc`. The
    /// registry is the object all of them already hold.
    #[test]
    fn core_owns_the_nrpc_channel_policy() {
        let rpc_src = include_str!("mesh_rpc.rs");
        let hop_start = rpc_src
            .find("pub(crate) fn auto_register_rpc_channels(")
            .expect("auto_register_rpc_channels must exist");
        let hop = &rpc_src[hop_start..(hop_start + 1_000).min(rpc_src.len())];
        assert!(
            !hop.contains("install_rpc_service_defaults("),
            "regression: the SDK is pre-registering nRPC channel policy \
             again. Core installs it from its own serve seams now, and \
             this hop must stay empty — the wrapper-owned version is why \
             Node, Python and Go/C had no policy at all."
        );

        // `Mesh` used to carry a hop into the registry for these paths
        // to share. Core taking ownership left it with no caller, and a
        // security-policy entry point nothing calls is a trap: the next
        // person who needs one reaches for it, and a second owner is
        // exactly how this drifted before. It is gone.
        let mesh_src = include_str!("mesh.rs");
        assert!(
            !mesh_src.contains("fn register_rpc_service_channels("),
            "regression: the `Mesh`-shaped registration hop is back. A \
             path that installs policy WITHOUT serving may well deserve \
             one — but it must have a caller, and core must still own \
             the serving case."
        );

        // ---- Core owns the install; the SDK paths must not ----
        //
        // The invariant flipped. It used to be "every SDK serve path
        // delegates to the shared registration", which was satisfiable
        // while Node, Python and Go/C — which call
        // `MeshNode::serve_rpc*` directly and never touch these hops —
        // had no policy at all. Now the requirement lives with the
        // protocol, in the four common `MeshNode` serve seams, and the
        // SDK hops must stay empty so there is exactly one owner.
        let core_src = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../src/adapter/net/mesh_rpc.rs"
        ));
        let installs = core_src
            .matches("install_rpc_service_defaults(service)?")
            .count();
        assert_eq!(
            installs, 4,
            "each of the four core serve seams (unary, server-streaming, \
             client-streaming, duplex) must install the nRPC channel \
             policy; found {installs}"
        );

        for (path, src) in [
            ("aggregator.rs", include_str!("aggregator.rs")),
            ("org/serve.rs", include_str!("org/serve.rs")),
        ] {
            let start = src
                .find("fn auto_register")
                .unwrap_or_else(|| panic!("{path}: the registration hop must exist"));
            let hop = &src[start..(start + 700).min(src.len())];
            assert!(
                !hop.contains("install_rpc_service_defaults(")
                    && !hop.contains("register_rpc_service_channels("),
                "regression: {path} is pre-registering nRPC channel policy \
                 again. Both of its serve paths reach a core seam, which \
                 installs it — a second owner is how this drifted before."
            );
            assert!(
                !hop.contains("registry.insert(") && !hop.contains("registry.insert_prefix("),
                "regression: {path} is registering channels directly."
            );
        }
    }
}

#[cfg(test)]
mod org_proof_intent_sdk_reexport {
    //! Kyra #47 tail: `OrgProofIntent` is reachable through the SDK facade
    //! (`net_mesh_sdk::mesh_rpc::OrgProofIntent`) — being `pub` in the lower
    //! `net::adapter::net::mesh_rpc` module does NOT expose it here without the
    //! explicit `pub use`. This is a compile-time proof of the re-export plus a
    //! real construction that installs the intent on the SDK-facing
    //! [`CallOptions::org_proof_intent`] field.

    // Named through the SDK facade (`crate::mesh_rpc`), NOT the lower `net::`
    // path — this line only compiles if the re-export exists.
    use super::{CallOptions, OrgProofIntent};
    use net::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
    use net::adapter::net::behavior::org_grant::{
        CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
    };
    use net::adapter::net::identity::{EntityId, EntityKeypair};
    use std::sync::Arc;

    #[test]
    fn org_proof_intent_constructs_through_sdk_facade() {
        let org = OrgKeypair::from_bytes([0x42u8; 32]);
        let caller = EntityKeypair::generate();
        let caller_entity = caller.entity_id().clone();
        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let membership =
            OrgMembershipCert::try_issue(&org, caller_entity.clone(), 1, 3600).expect("cert");
        let dispatcher =
            OrgDispatcherGrant::try_issue(&org, caller_entity, DispatcherScope::Exact(cap), 3600)
                .expect("dispatcher");
        let intent = OrgProofIntent {
            caller: Arc::new(caller),
            membership,
            dispatcher,
            capability_grant: None,
            acting_org: org.org_id(),
            provider_owner_org: org.org_id(),
            provider: EntityId::from_bytes([0x99u8; 32]),
            capability: cap,
            proof_ttl_secs: 30,
        };
        // Install it on the SDK-facing CallOptions field — the whole point of
        // the re-export is that an SDK consumer can do exactly this.
        let opts = CallOptions {
            org_proof_intent: Some(intent),
            ..Default::default()
        };
        assert!(opts.org_proof_intent.is_some());
    }
}
