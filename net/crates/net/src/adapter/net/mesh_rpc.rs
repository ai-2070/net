//! `Mesh::serve_rpc` / `Mesh::call` glue — the wire-up between
//! `MeshNode`'s pub/sub + per-channel-hash dispatch hook and the
//! `cortex::rpc` server / client folds.
//!
//! See `docs/internal/misc/NRPC_DESIGN.md` for the full architectural framing.
//! In short:
//!
//! - `serve_rpc(service, handler)` registers an inbound dispatcher
//!   for `<service>.requests`'s channel hash. The dispatcher pushes
//!   inbound REQUEST/CANCEL events through the
//!   [`crate::adapter::net::cortex::RpcServerFold`], which spawns
//!   the user handler. The fold's emit closure publishes RESPONSE
//!   events on `<service>.replies.<caller_origin>` via
//!   [`MeshNode::publish`].
//!
//! - `call(target, service, payload, opts)` allocates a `call_id`,
//!   registers a oneshot in the per-Mesh `RpcClientPending`,
//!   subscribes to its own reply channel from `target` (lazy,
//!   cached), publishes the REQUEST envelope on `<service>.requests`,
//!   awaits the oneshot. Drop sends a CANCEL.
//!
//! Phase 1 surface — direct entity-to-entity addressing
//! (`call(target_node_id, ...)`), no service discovery layer yet.
//! Phase 2 will add `call_service(name, ...)` over the existing
//! capability-announcement registry.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::behavior::service_descriptor::{
    AnnouncedService, ServiceSelector, SELECTOR_MISMATCH_REASON,
};
use super::channel::{ChannelHash, ChannelId, ChannelName, ChannelPublisher, PublishConfig};
use super::mesh_rpc_metrics::{CallMetricsGuard, CallOutcome, ServiceMetricsAtomic};
use super::single_flight::Turn;
use super::tx_progress::RetryPacer;
use crate::adapter::net::cancel_registry::CancelLease;
use crate::adapter::net::cortex::rpc::{
    ProtectedStreamOwners, PublicStreamOwner, RequestCallLiveness, StreamSendTerminal,
    StreamTerminalReason,
};
use crate::adapter::net::cortex::{
    build_trace_headers, encode_request_grant, encode_rpc_route, encode_stream_grant,
    parse_request_window_initial, peek_request_service, request_wire_size, EventMeta,
    RpcAsyncResponseEmitter, RpcCancellationToken, RpcClientFold, RpcClientStreamingHandler,
    RpcContext, RpcDuplexFold, RpcDuplexHandler, RpcHandler, RpcHandlerError, RpcInboundDispatcher,
    RpcInboundEvent, RpcRequestChunkPayload, RpcRequestGrantEmitter, RpcRequestPayload,
    RpcResponseEmitter, RpcResponsePayload, RpcServerFold, RpcServerStreamingFold, RpcStatus,
    RpcStreamingHandler, RpcStreamingRequestFold, StreamItem, TraceContext, DISPATCH_RPC_CANCEL,
    DISPATCH_RPC_FRAGMENT, DISPATCH_RPC_REQUEST, DISPATCH_RPC_REQUEST_CHUNK,
    DISPATCH_RPC_REQUEST_GRANT, DISPATCH_RPC_STREAM_GRANT, EVENT_META_SIZE,
    FLAG_RPC_CLIENT_STREAMING_REQUEST, FLAG_RPC_PROPAGATE_TRACE, FLAG_RPC_REQUEST_END,
    FLAG_RPC_STREAMING_RESPONSE, HEADER_NRPC_REQUEST_WINDOW_INITIAL,
    HEADER_NRPC_STREAM_WINDOW_INITIAL, MAX_RPC_BODY_LEN, RPC_FRAME_BODY_OFFSET, RPC_ROUTE_V1_SIZE,
};
use crate::error::AdapterError;

use super::behavior::org::{OrgId, OrgMembershipCert};
use super::behavior::org_admission::OrgAdmission;
use super::behavior::org_call::{
    OrgCallProof, OrgStreamCallProof, RpcCallShape, MAX_ORG_PROOF_TTL_SECS, ORG_ADMISSION_HEADER,
};
use super::behavior::org_grant::{CapabilityAuthorityId, OrgCapabilityGrant, OrgDispatcherGrant};
#[cfg(feature = "webrtc")]
use super::mesh::Promotion;
use super::mesh::{MeshNode, PeerPublishOutcome, ReplySubscription};
use super::org_admission_gate::{
    org_request_digest, CapabilityVisibility, OrgProviderPolicy, RegisteredRpcService,
};
use super::subnet::SubnetExportBinding;

// ============================================================================
// Public types.
// ============================================================================

/// How `Mesh::call_service` picks a target from the set of nodes
/// advertising the requested service.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum RoutingPolicy {
    /// Naive round-robin via the per-Mesh `call_id` counter.
    /// Distributes calls evenly across candidates regardless of
    /// load. The default.
    #[default]
    RoundRobin,
    /// Pick a candidate at random per call. Stateless, cheap, and
    /// gives even distribution under independent calls.
    Random,
    /// Consistent-hash to a target by `key`. Same `key` always
    /// hits the same target as long as the candidate set is
    /// stable. Useful for session affinity (route a given
    /// conversation / shard / user to the same backend).
    Sticky {
        /// Caller-supplied identifier — hash maps this to the
        /// target. Use a session id, shard key, or conversation
        /// id depending on the application.
        key: u64,
    },
    /// Pick the candidate with the smallest measured `latency_us`
    /// per the local `ProximityGraph`. Candidates the proximity
    /// graph hasn't observed yet (no entity ↔ node_id mapping or
    /// no pingwave received) sort to the bottom — better to pick
    /// a known-fast node than gamble on an unknown one.
    ///
    /// Falls back deterministically to the first sorted candidate
    /// when no candidates have proximity data, so a freshly-
    /// discovered service still routes consistently.
    LowestLatency,
}

/// Options for [`MeshNode::call`] and [`MeshNode::call_service`].
#[derive(Debug, Clone)]
pub struct CallOptions {
    /// Hard deadline for the call. The future returned by `call`
    /// races a `tokio::time::sleep_until`; whichever fires first
    /// wins. On timeout the caller emits a CANCEL event for
    /// `call_id` so the server can drop the in-flight handler.
    /// `None` means no deadline; the caller waits indefinitely
    /// (or until the future is dropped).
    pub deadline: Option<Instant>,
    /// How `call_service` picks a target. Ignored by `call`
    /// (which takes an explicit `target_node_id`). Default:
    /// `RoundRobin`.
    pub routing_policy: RoutingPolicy,
    /// Skip candidates whose `ProximityGraph` entry reports
    /// `!is_available()` (i.e. `Unhealthy` or `Unknown`).
    /// Default `true`. Candidates with no proximity entry at all
    /// are KEPT — absence of evidence is not evidence of
    /// unhealth, and a freshly-announced service shouldn't be
    /// filtered just because pingwaves haven't propagated yet.
    pub filter_unhealthy: bool,
    /// W3C Trace Context to propagate to the server. When `Some`,
    /// the call sets `FLAG_RPC_PROPAGATE_TRACE` on the request and
    /// emits `traceparent` / `tracestate` headers; the server's
    /// `RpcContext::trace_context` will be populated with the same
    /// values. nRPC is transport-only — application code on both
    /// sides reads / writes this via whatever tracing backend it
    /// has wired up (tracing-opentelemetry, Datadog, etc.).
    pub trace_context: Option<TraceContext>,
    /// Per-call concurrency cap. Future Phase 2 work; v1 ignores
    /// this and the per-Mesh `RpcClientPending` doesn't bound
    /// in-flight count.
    pub max_in_flight_per_target: u32,
    /// **Streaming responses only.** Initial credit window for
    /// per-streaming-response flow control: the server may send `n`
    /// chunks the caller has not consumed yet. The caller emits
    /// `nrpc-stream-window-initial: n` on the REQUEST and the server's
    /// pump task awaits one credit per emitted chunk. The returned
    /// [`RpcStream`] auto-grants 1 credit per consumed chunk so the
    /// in-flight credit holds near `n` (or use [`RpcStream::grant`] for
    /// batched / custom cadence).
    ///
    /// `None` (the default) is [`DEFAULT_STREAM_WINDOW_CHUNKS`]. It used
    /// to mean no limit, so a caller that read slowly buffered whatever
    /// the server sent. `Some(u32::MAX)` is as good as no limit. A server
    /// from before flow control ignores the window. Ignored by
    /// non-streaming `call` / `call_service`.
    pub stream_window_initial: Option<u32>,
    /// **Client-streaming / duplex only.** Initial credit window
    /// for per-call request-direction flow control. Mirror of
    /// [`Self::stream_window_initial`] for the upload direction. When
    /// `Some(n)`, the caller emits `nrpc-request-window-initial: n`
    /// on the REQUEST and its `send().await` sink awaits one
    /// credit per pushed chunk; the server refills via
    /// [`DISPATCH_RPC_REQUEST_GRANT`] events. `None` → unbounded:
    /// caller's send sink doesn't block (legacy / fast-path).
    /// Ignored by unary `call` / `call_streaming`.
    ///
    /// Bidi streaming plan (Phase C).
    pub request_window_initial: Option<u32>,
    /// Caller-supplied request headers. Appended to the wire
    /// `RpcRequestPayload::headers` after any auto-generated
    /// headers (trace context, stream-window). Useful for
    /// application-level metadata the server needs at
    /// dispatch-time — e.g., the `net-where` predicate
    /// header (Phase 9b of `CAPABILITY_SYSTEM_SDK_PLAN.md`) that
    /// services consult for predicate-pushdown filtering.
    ///
    /// Each entry is `(name, value_bytes)`. Names use the lowercase
    /// `cyberdeck-*` / `nrpc-*` convention; the substrate doesn't
    /// validate names beyond the `MAX_RPC_HEADER_NAME_LEN` cap
    /// enforced at encode time.
    ///
    /// Default: empty.
    pub request_headers: Vec<(String, Vec<u8>)>,
    /// Caller-side cancel token. Mint via
    /// [`MeshNode::reserve_cancel_token`]; pair with
    /// [`MeshNode::cancel`] from any thread to abort the in-flight
    /// call. `None` (or `Some(0)` — the "no token" sentinel) → no
    /// cancel slot is reserved and the call has no external abort
    /// path beyond Drop-on-future-cancellation.
    ///
    /// Honored uniformly by every call shape: `call`, `call_service`,
    /// `call_streaming`, `call_client_stream`, `call_duplex`. The
    /// substrate registers the token in a per-mesh cancel registry
    /// at call construction and removes it on resolution (success,
    /// error, or Drop). A cancel that fires mid-flight surfaces to
    /// the caller as [`RpcError::Cancelled`] and emits CANCEL on
    /// the wire via the existing per-call-shape guards (UnaryCallGuard,
    /// ClientStreamCallRaw::Drop, DuplexCallRaw::Drop).
    ///
    /// Cancel-before-register is race-safe: a cancel that arrives
    /// in the gap between `reserve_cancel_token` and the call's
    /// internal register step latches a pre-cancel flag on the
    /// registry's orphan entry; the subsequent register observes
    /// it and the call short-circuits to [`RpcError::Cancelled`]
    /// without ever publishing the REQUEST.
    pub cancel_token: Option<u64>,
    /// E2.1: when set, the unary [`MeshNode::call`] mints an org-admission proof
    /// over the finalized request and appends the `net-org-admission` header, so
    /// a PROTECTED provider's admission gate can verify the call. `None` (the
    /// default) → an ordinary public call. Protected admission is unary-only
    /// (E1.8): the streaming / duplex call shapes do NOT silently ignore an
    /// intent set here — they REJECT it with a local [`RpcError::Codec`] error
    /// (fail-loud), so a credential can never be dropped on the floor.
    pub org_proof_intent: Option<OrgProofIntent>,
}

/// The response window of a streaming call that sets none
/// ([`CallOptions::stream_window_initial`]), in chunks. It bounds what an
/// unread stream holds; a chunk is at most one packet unless it is
/// fragmented. 64 chunks of 8 KiB are 10 MB/s at a 50 ms round trip.
pub const DEFAULT_STREAM_WINDOW_CHUNKS: u32 = 64;

impl CallOptions {
    /// The response window to use ([`Self::stream_window_initial`]).
    fn stream_window(&self) -> u32 {
        self.stream_window_initial
            .unwrap_or(DEFAULT_STREAM_WINDOW_CHUNKS)
    }
}

impl Default for CallOptions {
    fn default() -> Self {
        Self {
            deadline: None,
            routing_policy: RoutingPolicy::default(),
            filter_unhealthy: true,
            trace_context: None,
            max_in_flight_per_target: 64,
            stream_window_initial: None,
            request_window_initial: None,
            request_headers: Vec::new(),
            cancel_token: None,
            org_proof_intent: None,
        }
    }
}

/// Caller credentials for minting an org-admission proof inside the unary
/// [`MeshNode::call`] (E2.1) — the minimal honest caller seam, not the full
/// grant-management CLI (OA2-F). Set it on [`CallOptions::org_proof_intent`] to
/// call a PROTECTED service: `call` mints the `call_id`, finalizes the request,
/// computes the shared
/// [`org_request_digest`],
/// signs an [`OrgCallProof`] binding THIS call, and appends the
/// `net-org-admission` header. Protected admission is unary-only (E1.8).
#[derive(Clone)]
pub struct OrgProofIntent {
    /// The caller's signing keypair (actor S). `Arc`-held so `CallOptions`
    /// stays `Clone` without cloning key material.
    pub caller: Arc<crate::adapter::net::identity::EntityKeypair>,
    /// The caller's org membership certificate.
    pub membership: OrgMembershipCert,
    /// The dispatcher grant empowering the caller to act for its org over the
    /// invoked capability.
    pub dispatcher: OrgDispatcherGrant,
    /// The cross-org capability grant (for [`OrgAdmission::CrossOrgGranted`]);
    /// `None` for [`OrgAdmission::OwnerDelegated`].
    pub capability_grant: Option<OrgCapabilityGrant>,
    /// The org the caller acts for (A).
    pub acting_org: OrgId,
    /// The provider's owner org (B) the proof is addressed to.
    pub provider_owner_org: OrgId,
    /// The exact provider (P) this call targets.
    pub provider: crate::adapter::net::identity::EntityId,
    /// The invoked capability (`nrpc:<service>`).
    pub capability: CapabilityAuthorityId,
    /// Proof lifetime in seconds from `call` time.
    pub proof_ttl_secs: u64,
}

impl std::fmt::Debug for OrgProofIntent {
    /// Redacts the keypair + credentials — an intent must never print key or
    /// certificate material into a log line.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrgProofIntent")
            .field("acting_org", &self.acting_org)
            .field("provider_owner_org", &self.provider_owner_org)
            .field("provider", &self.provider)
            .field("capability", &self.capability)
            .field("proof_ttl_secs", &self.proof_ttl_secs)
            .field("credentials", &"<redacted>")
            .finish()
    }
}

/// What [`MeshNode::call`] returns on success.
#[derive(Debug, Clone)]
pub struct RpcReply {
    /// Response payload from the server's handler. Caller decodes
    /// according to its application protocol.
    pub body: Bytes,
    /// Headers attached by the server's response.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Wall-clock latency from `call(...)` to RESPONSE arrival.
    pub latency_ns: u64,
}

/// What [`MeshNode::call`] returns on failure.
#[derive(Debug, thiserror::Error)]
pub enum RpcError {
    /// No subscription / no route to the target. Either
    /// `target_node_id` is unknown to the local mesh, or the
    /// caller's reply-channel subscription couldn't be set up.
    #[error("no route to target {target:#x}: {reason}")]
    NoRoute {
        /// Target node id the call was directed at.
        target: u64,
        /// Diagnostic — typically the underlying transport error.
        reason: String,
    },
    /// Caller's deadline elapsed before a RESPONSE arrived. The
    /// caller emits a CANCEL on timeout so the server can drop
    /// the in-flight handler; this variant is returned to the
    /// awaiting caller.
    #[error("timeout after {elapsed_ms}ms")]
    Timeout {
        /// Wall-clock milliseconds elapsed before timeout fired.
        elapsed_ms: u64,
    },
    /// Server returned a non-`Ok` status. Body carries the
    /// server's diagnostic (UTF-8) when available.
    #[error("server returned status {status:#06x}: {message}")]
    ServerError {
        /// Wire-level `RpcStatus` value the server returned.
        status: u16,
        /// UTF-8 diagnostic from the response body, when the body
        /// decodes as valid UTF-8; otherwise hex-truncated.
        message: String,
        /// Reply headers from the error response — the wire has always
        /// carried them (same frame field as success replies); the
        /// caller used to discard them here. Empty when the server
        /// attached none. The message stays the human diagnostic;
        /// headers are the structured sidecar channel (e.g. a
        /// `net-failure-schematic` verdict).
        headers: Vec<(String, Vec<u8>)>,
    },
    /// Underlying transport error (publish failure, encryption,
    /// etc.).
    #[error("transport: {0}")]
    Transport(#[from] AdapterError),
    /// Client-local serialization or deserialization failure.
    /// `direction = Encode` means the typed wrapper failed to
    /// encode the request before it ever hit the wire;
    /// `direction = Decode` means the response landed but the
    /// typed wrapper failed to decode it. Either way this is a
    /// caller-fixable bug (wrong codec, schema drift, malformed
    /// `Serialize` impl) — NOT a transient infra failure — so
    /// retry / circuit-breaker predicates skip it by default.
    #[error("codec ({direction:?}): {message}")]
    Codec {
        /// Which side of the call the codec failure happened on.
        direction: CodecDirection,
        /// Decode/encode diagnostic from the underlying serde impl.
        message: String,
    },
    /// v0.4 capability-auth gate denied the call. Either the
    /// target's latest `CapabilityAnnouncement` does not list
    /// the requested `nrpc:<service>` tag, or it lists the tag
    /// with allow-lists the caller does not match. See
    /// `docs/internal/plans/CAPABILITY_AUTH_PLAN.md` §3 for the model.
    ///
    /// Raised by the caller-side gate inside
    /// [`MeshNode::call_service`] BEFORE the request hits the
    /// wire, and surfaced by the caller on receipt of a
    /// `RpcStatus::CapabilityDenied` response (the callee-side
    /// defense-in-depth path).
    #[error("capability denied: target {target:#x} does not authorize nrpc:{capability}")]
    CapabilityDenied {
        /// Target node id the gate denied.
        target: u64,
        /// Service / capability tag (without the `nrpc:` prefix)
        /// the gate denied.
        capability: String,
    },
    /// Caller-side cancellation fired via
    /// [`MeshNode::cancel`] with the call's `cancel_token`.
    /// Triggers a Drop-on-cancel CANCEL frame on the wire so the
    /// server's in-flight handler observes the cancel; the
    /// awaiting caller returns this variant. NOT retried by the
    /// default retry policy — cancellation is caller-driven and
    /// re-issuing the call defeats the point.
    #[error("call cancelled by caller")]
    Cancelled,
}

impl RpcError {
    /// Whether the handler already ran and only its reply was lost
    /// ([`HEADER_NRPC_HANDLER_RAN`]), so that calling again runs it again.
    ///
    /// [`HEADER_NRPC_HANDLER_RAN`]: crate::adapter::net::cortex::HEADER_NRPC_HANDLER_RAN
    pub fn handler_ran(&self) -> bool {
        matches!(self, Self::ServerError { headers, .. }
            if headers.iter().any(|(name, _)| name == crate::adapter::net::cortex::HEADER_NRPC_HANDLER_RAN))
    }
}

/// Which side of the call surfaced a [`RpcError::Codec`] failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecDirection {
    /// Encoding the outbound request failed before the call was issued.
    Encode,
    /// Decoding the inbound response failed after the call returned Ok.
    Decode,
}

/// RAII handle returned by [`MeshNode::serve_rpc`]. Dropping it
/// unregisters the inbound dispatcher and removes the service
/// from the local-services registry (so subsequent
/// `announce_capabilities` calls stop emitting the
/// `nrpc:<service>` tag).
///
/// **Bridge task lifecycle.** The bridge task that drains the
/// inbound mpsc into the fold is NOT aborted on Drop. The
/// `register_rpc_inbound` dispatcher closure owns the only
/// `mpsc::Sender` clone, so `unregister_rpc_inbound` (which drops
/// the dispatcher) closes the channel; the bridge's `rx.recv()`
/// then yields `None` and the task exits cleanly after draining
/// any queued events. Aborting would race events that are
/// mid-`fold.lock().apply()` — those events would be killed
/// without their RESPONSE being emitted, so the corresponding
/// callers would just time out.
///
/// Outstanding handler executions (already-spawned tokio tasks)
/// continue to completion regardless.
#[must_use = "dropping a ServeHandle unregisters the service at once; \
              bind it (`let _serve = ...`) for as long as the service should run"]
pub struct ServeHandle {
    /// Channel hash to unregister on Drop.
    channel_hash: ChannelHash,
    /// OA2-E0.1: the registration id this handle owns. Drop passes
    /// it to `unregister_rpc_inbound`, which removes the dispatcher
    /// ONLY if the id still matches — so a stale handle whose
    /// registration was already torn down and replaced cannot evict
    /// the newer registration.
    registration_id: u64,
    /// Service name to remove from `rpc_local_services` on Drop.
    service: String,
    /// The bridge task. Held only so callers can introspect /
    /// detach it; Drop does NOT abort it (see struct doc-comment).
    /// Detaches naturally when the handle is dropped — the bridge
    /// exits on its own once the dispatcher's `mpsc::Sender` is
    /// dropped via `unregister_rpc_inbound`.
    _bridge: JoinHandle<()>,
    /// The per-service response drainer task (unary `serve_rpc` only;
    /// `None` for the streaming/duplex variants, which still spawn per
    /// emit). Like `_bridge`, held only to detach — it exits on its own
    /// once the emit closure (the sole `Sender` owner, dropped when the
    /// bridge task ends and the fold drops) is gone. See §8a.
    _response_drain: Option<JoinHandle<()>>,
    /// Hold an Arc back to the mesh so we can unregister on Drop
    /// without the mesh having to track us.
    mesh: Arc<MeshNode>,
    /// The registration's live PROTECTED stream calls (§2.2 of the
    /// org-streaming plan). Drop retires exactly these records
    /// (`ServeHandleDropped` — the terminal they emit is `Internal`, so the
    /// caller may retry elsewhere). Q3/C9: protected-only on handle
    /// drop — PUBLIC calls are not in this set and keep their
    /// documented outstanding-call behavior). `None` only for the unary
    /// registration (E1.8: unary owns no streaming records); every
    /// streaming shape carries its set since Stage 2 slice 2.2.
    protected_streams: Option<ProtectedStreamOwners>,
    /// Test-only handle to this bridge's streaming fold (the
    /// `origin_node_cache` precedent), so a witness can drive the
    /// fold's protected admitted seam through a REAL registration and
    /// observe key/record shape deterministically.
    #[cfg(any(test, feature = "fixtures"))]
    test_streaming_fold: Option<Arc<Mutex<RpcServerStreamingFold>>>,
    /// Test-only handle to this bridge's client-streaming fold, so a
    /// witness can observe its `in_flight_keys` / `sender_keys`
    /// (input-delivery) maps for a driven frame. `None` on the folds
    /// that do not drive one.
    #[cfg(any(test, feature = "fixtures"))]
    test_request_fold: Option<Arc<Mutex<RpcStreamingRequestFold>>>,
    /// Test-only handle to this bridge's duplex fold (same rationale as
    /// `test_request_fold`).
    #[cfg(any(test, feature = "fixtures"))]
    test_duplex_fold: Option<Arc<Mutex<RpcDuplexFold>>>,
    /// Test-only second handle on the bridge's exact hand-off point (the
    /// dispatcher's bounded mpsc), so a witness can drive the REAL bridge
    /// loop — preflight/admission/fold drive, in the bridge's own
    /// iteration order — without a live caller transport.
    #[cfg(any(test, feature = "fixtures"))]
    test_inbound: Option<mpsc::Sender<RpcInboundEvent>>,
    /// Test-only handle to this bridge's authenticated response-route cache
    /// (the per-serve `origin_node_cache`), so a witness can DETERMINISTICALLY
    /// assert that a rejected frame (origin mismatch / relayed) left no cached
    /// route — the one preflight-side state a drop could otherwise touch.
    #[cfg(test)]
    origin_node_cache: RpcOriginNodeCache,
}

impl Drop for ServeHandle {
    fn drop(&mut self) {
        // Order matters: unregister the dispatcher FIRST so no new
        // events can land in the bridge's mpsc, THEN drop the
        // service-tag entry. The bridge task drains any in-flight
        // events naturally and exits when its `rx.recv()` yields
        // `None` (which happens as soon as the dispatcher closure
        // — the sole `tx` owner — is dropped above).
        self.mesh
            .unregister_rpc_inbound(self.channel_hash, self.registration_id);
        // OA2-E0.2 P1: token-owned retirement. Remove the service tag
        // ONLY if it still belongs to THIS registration. A handle
        // preempted between the dispatcher-unregister above and here,
        // while a replacement `serve_rpc` re-registered the freed slot
        // and reinstalled the tag under a new id, must NOT evict the
        // replacement's live tag by name.
        self.mesh
            .rpc_local_services_arc()
            .remove_if(&self.service, self.registration_id);
        // Q3/C9 (org-streaming §2.2): retire every live PROTECTED
        // stream of THIS registration — cancellation signalled,
        // semaphores closed, pump aborted + joined, one terminal
        // (`Cancelled`) after pump stop, all by each call's own
        // supervisor. Synchronous here: the signals fire now; async
        // cleanup completes after (§2.2: "async cleanup is not
        // guaranteed to finish before the synchronous revocation
        // callback returns"). Public calls are untouched.
        if let Some(owners) = self.protected_streams.take() {
            let retired = owners.retire_all(StreamTerminalReason::ServeHandleDropped);
            if retired > 0 {
                tracing::debug!(
                    service = %self.service,
                    retired,
                    "serve handle dropped: retired the registration's protected streams",
                );
            }
        }
        // §2.3/§2.4 (slice 1.4): the registry's `retire_registration` is
        // the model's entry point for handle drop — it settles the
        // registry records' terminals and queued byte permits for THIS
        // registration (protected unary records included), synchronously,
        // before this returns. Idempotent with the `retire_all` above
        // (first writer wins on each record).
        crate::adapter::net::cortex::rpc::protected_call_registry_for(
            self.mesh.protected_call_registry_key(),
        )
        .retire_registration(
            self.registration_id,
            StreamTerminalReason::ServeHandleDropped,
        );
    }
}

impl ServeHandle {
    /// Test-only: this bridge's streaming fold, when the registration
    /// drives one. Lets a witness feed `apply_inbound_admitted` through
    /// a REAL handle and observe the fold's maps + protected records.
    #[cfg(any(test, feature = "fixtures"))]
    pub fn streaming_fold_for_test(&self) -> Option<Arc<Mutex<RpcServerStreamingFold>>> {
        self.test_streaming_fold.clone()
    }

    /// Test-only: this bridge's client-streaming fold, when the
    /// registration drives one (observe `in_flight_keys` / `sender_keys`).
    #[cfg(any(test, feature = "fixtures"))]
    pub fn request_fold_for_test(&self) -> Option<Arc<Mutex<RpcStreamingRequestFold>>> {
        self.test_request_fold.clone()
    }

    /// Test-only: this bridge's duplex fold, when the registration
    /// drives one (observe `in_flight_keys` / `sender_keys`).
    #[cfg(any(test, feature = "fixtures"))]
    pub fn duplex_fold_for_test(&self) -> Option<Arc<Mutex<RpcDuplexFold>>> {
        self.test_duplex_fold.clone()
    }

    /// Test-only: hand one inbound event to THIS bridge's dispatcher —
    /// the exact production hand-off (the bounded mpsc the bridge loop
    /// drains), so preflight, admission and the fold drive run in their
    /// production order and synchronously within one bridge iteration.
    /// Returns `false` when the bridge's receiver is gone or at
    /// capacity (the dispatcher's own `try_send` semantics).
    #[cfg(any(test, feature = "fixtures"))]
    pub fn inject_inbound_for_test(&self, ev: RpcInboundEvent) -> bool {
        self.test_inbound
            .as_ref()
            .map(|tx| tx.try_send(ev).is_ok())
            .unwrap_or(false)
    }
}

/// The dispatcher every serve shape registers: hand a frame to the bridge's
/// queue without waiting, since this runs on the task that receives every
/// packet.
///
/// A frame that meets a full queue is dropped, though the transport has
/// acknowledged it. It is counted
/// ([`ServiceMetricsAtomic::inbound_queue_full_total`]), and a REQUEST is
/// answered `Backpressure`, so its caller does not wait out its deadline, or
/// forever without one. Answers in flight are bounded with the `NotFound` ones.
pub(super) fn inbound_dispatcher(
    mesh: &Arc<MeshNode>,
    service: &str,
    metrics: &Arc<ServiceMetricsAtomic>,
    tx: mpsc::Sender<RpcInboundEvent>,
) -> RpcInboundDispatcher {
    // Weak: the mesh owns the dispatcher.
    let mesh = Arc::downgrade(mesh);
    let service: Arc<str> = Arc::from(service);
    let metrics = Arc::clone(metrics);
    Arc::new(move |ev| {
        let Some(ev) = reassemble(&mesh, &service, &tx, ev) else {
            return;
        };
        let Err(mpsc::error::TrySendError::Full(ev)) = tx.try_send(ev) else {
            return;
        };
        let dropped = metrics
            .inbound_queue_full_total
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if dropped.is_power_of_two() {
            tracing::warn!(
                service = %service,
                dropped,
                "nrpc: the service's queue is full; dropping frames"
            );
        }
        let Some(meta) = ev
            .payload
            .get(..EVENT_META_SIZE)
            .and_then(EventMeta::from_bytes)
        else {
            return;
        };
        // The checks of `bridge_origin_check`, for the frames worth answering.
        if meta.dispatch != DISPATCH_RPC_REQUEST
            || ev.from_node == 0
            || meta.origin_hash != ev.origin_hash
            || is_cross_service_request(&ev.payload, &service)
        {
            return;
        }
        let Some(mesh) = mesh.upgrade() else { return };
        let Ok(permit) = mesh.rpc_not_found_permits().try_acquire_owned() else {
            return;
        };
        let service = Arc::clone(&service);
        tokio::spawn(async move {
            let _permit = permit;
            emit_terminal_refusal(
                &mesh,
                &service,
                RpcStatus::Backpressure,
                Bytes::from_static(
                    b"the service's request queue is full; the call was not started",
                ),
                meta.origin_hash,
                meta.seq_or_ts,
                ev.from_node,
            )
            .await;
        });
    })
}

/// Put the frames of a large request or item together before the bridge sees
/// them. Returns the event to queue: `ev` itself for an ordinary frame, the
/// whole frame once its last fragment is here, or a large request's headers
/// ([`Step::Head`]), so that the bridge can refuse the call before its body
/// arrives.
///
/// A fragment that cannot be used ends its call: the caller is told why, and
/// the bridge is given a CANCEL, since a handler would wait for the item.
///
/// [`Step::Head`]: crate::adapter::net::cortex::rpc::fragments::Step::Head
fn reassemble(
    mesh: &std::sync::Weak<MeshNode>,
    service: &Arc<str>,
    tx: &mpsc::Sender<RpcInboundEvent>,
    ev: RpcInboundEvent,
) -> Option<RpcInboundEvent> {
    use crate::adapter::net::cortex::rpc::fragments::Step;
    let dispatch = ev.payload.first().copied();
    if !matches!(
        dispatch,
        Some(DISPATCH_RPC_FRAGMENT) | Some(DISPATCH_RPC_CANCEL)
    ) {
        return Some(ev);
    }
    let Some(meta) = ev
        .payload
        .get(..EVENT_META_SIZE)
        .and_then(EventMeta::from_bytes)
    else {
        return Some(ev);
    };
    let node = mesh.upgrade()?;
    // The bridge refuses a frame that names another origin than its packet.
    let call = (ev.from_node, ev.origin_hash, meta.seq_or_ts);
    if dispatch == Some(DISPATCH_RPC_CANCEL) {
        if meta.origin_hash == ev.origin_hash {
            node.rpc_fragments().forget(call);
        }
        return Some(ev);
    }
    if meta.origin_hash != ev.origin_hash || !node.may_send_large_rpc(ev.from_node) {
        return None;
    }
    let (busy, why) =
        match node
            .rpc_fragments()
            .accept(call, ev.session_id, &ev.payload, Instant::now())
        {
            Step::Wait => return None,
            Step::Head(payload, held) | Step::Whole(payload, held) => {
                return Some(RpcInboundEvent {
                    payload,
                    held: Some(held),
                    ..ev
                })
            }
            Step::Refused { busy, why } => (busy, why),
        };
    tracing::warn!(
        service = %service,
        from_node = format!("{:#x}", ev.from_node),
        call_id = meta.seq_or_ts,
        why,
        "nrpc: a large request or item was refused"
    );
    let mut cancel = ev.payload[..RPC_FRAME_BODY_OFFSET].to_vec();
    cancel[0] = DISPATCH_RPC_CANCEL;
    let cancel = RpcInboundEvent {
        payload: Bytes::from(cancel),
        ..ev
    };
    let Ok(permit) = node.rpc_not_found_permits().try_acquire_owned() else {
        let _ = tx.try_send(cancel);
        return None;
    };
    let (service, tx) = (Arc::clone(service), tx.clone());
    tokio::spawn(async move {
        let _permit = permit;
        // First, so that the caller learns this and not that the call was
        // cancelled.
        emit_terminal_refusal(
            &node,
            &service,
            if busy {
                RpcStatus::Backpressure
            } else {
                RpcStatus::Internal
            },
            Bytes::from(why),
            meta.origin_hash,
            meta.seq_or_ts,
            cancel.from_node,
        )
        .await;
        let _ = tx.send(cancel).await;
    });
    None
}

/// OA2-E0.2 P0 — cross-service confused-deputy guard for the serve
/// bridges.
///
/// The route discriminator (E0.2) already selected THIS service's
/// dispatcher by canonical channel hash. But the initial REQUEST
/// payload carries its own self-declared `service` field, and the
/// server folds route to their handler without re-checking it. A
/// frame physically delivered to `admin.requests` whose payload
/// names `echo` would otherwise run the admin handler under an
/// `echo` request — a cross-service confused deputy.
///
/// Returns `true` when `frame` is an initial `DISPATCH_RPC_REQUEST`
/// whose payload names a service OTHER than `expected` and must be
/// dropped BEFORE the capability gate or any fold/handler state.
/// Returns `false` for:
///   * control frames (CANCEL / CHUNK / GRANT) — they carry no
///     service and inherit the route-selected active call;
///   * a REQUEST whose payload names exactly `expected`;
///   * a REQUEST whose service field is unreadable — the fold's own
///     full decode then rejects it (`UnknownVersion`), so no handler
///     runs and the caller still gets a diagnostic (rather than a
///     silent drop here that mimics a timeout);
///   * a frame too short to even carry the `EventMeta` — the fold
///     drops those too.
fn is_cross_service_request(frame: &[u8], expected: &str) -> bool {
    let Some(meta) = (if frame.len() >= EVENT_META_SIZE {
        EventMeta::from_bytes(&frame[..EVENT_META_SIZE])
    } else {
        None
    }) else {
        return false;
    };
    // A fragment here is the head of a large REQUEST; see `reassemble`.
    if !matches!(meta.dispatch, DISPATCH_RPC_REQUEST | DISPATCH_RPC_FRAGMENT) {
        return false;
    }
    match peek_request_service(frame) {
        Some(svc) => svc != expected,
        None => false,
    }
}

/// OA2-E1 (Kyra E1 audit) — cache the direct-send response
/// destination for a call ONLY when it is trustworthy.
///
/// The origin→node cache is an optimization the response emit closure
/// consults to skip the subscriber-roster fan-out. Populating it from
/// EVERY inbound frame BEFORE the equality/capability gate let a
/// forged frame poison it: an attacker whose frame claims a victim's
/// `origin_hash` (but arrives on the attacker's own session) could
/// overwrite `victim_origin → attacker_node` and redirect the
/// victim's in-flight response. This closes that:
///
/// - only the initial `DISPATCH_RPC_REQUEST` establishes routing
///   (CANCEL / CHUNK / GRANT never rewrite it);
/// - the wire-claimed `origin_hash` is cached ONLY when it equals the
///   AEAD-authenticated last-hop peer's OWN origin (`from_node`'s
///   TOFU-pinned entity) — a forged or relayed origin is refused, so
///   the cache only ever maps a real caller to its own node;
/// - callers reach this ONLY on the accept path (after the
///   service-equality check and the capability/admission gate), so a
///   denied frame never mutates routing.
///
/// An unauthenticated / loopback / relayed call simply is not cached;
/// the response falls back to the signed subscriber roster, preserving
/// public behavior without the direct-send shortcut.
fn cache_authenticated_response_destination(
    mesh: &MeshNode,
    cache: &RpcOriginNodeCache,
    inbound: &RpcInboundEvent,
) {
    let meta = if inbound.payload.len() >= EVENT_META_SIZE {
        EventMeta::from_bytes(&inbound.payload[..EVENT_META_SIZE])
    } else {
        None
    };
    // Direct-session binding (E0.3): the wire-claimed `origin_hash` is
    // trusted only when it matches the AEAD-authenticated `from_node`
    // peer's OWN origin. A malicious node that stamps a victim's origin
    // on the wire header is refused here.
    let authenticated_peer_origin = mesh
        .peer_entity_id(inbound.from_node)
        .map(|e| e.origin_hash());
    if response_route_is_trustworthy(
        inbound.from_node,
        meta.as_ref().map(|m| m.dispatch),
        inbound.origin_hash,
        authenticated_peer_origin,
    ) {
        // Trustworthiness requires `dispatch == DISPATCH_RPC_REQUEST`,
        // so `meta` is always `Some` here. Key the route by the call
        // `(origin, call_id)` (AV-4 item 4) so two authenticated
        // sessions sharing one entity/origin route each response to the
        // node that issued THAT call, rather than clobbering each other.
        if let Some(m) = meta {
            // The value pairs the AEAD-verified target node with the
            // RECEIVING session incarnation (`RpcInboundEvent.session_id`)
            // the request arrived on — the exact `(node, session, call)`
            // reservation R2-A names. Protected emitters carry that real
            // `session_id` in their `RpcResponseJob` (contract 5, NC2)
            // instead of the pre-1.5 `0`.
            cache.insert(
                (inbound.from_node, inbound.origin_hash, m.seq_or_ts),
                (inbound.from_node, inbound.session_id),
            );
        }
    }
}

/// The pure decision behind [`cache_authenticated_response_destination`]
/// (Kyra E1 audit) — factored out so it is deterministically testable
/// without a live session. A response destination is trustworthy iff:
///
/// - `from_node` is a real session (never the `0` loopback sentinel);
/// - the frame is an initial `DISPATCH_RPC_REQUEST` (control frames
///   carry no new routing and must not rewrite it);
/// - the wire-claimed `claimed_origin` equals the AEAD-authenticated
///   peer's OWN origin (`authenticated_peer_origin`) — a forged or
///   relayed origin, or an unpinned peer (`None`), is refused.
fn response_route_is_trustworthy(
    from_node: u64,
    dispatch: Option<u8>,
    claimed_origin: u64,
    authenticated_peer_origin: Option<u64>,
) -> bool {
    from_node != 0
        && dispatch == Some(DISPATCH_RPC_REQUEST)
        && authenticated_peer_origin == Some(claimed_origin)
}

/// Where an upload REQUEST_GRANT for a flow-controlled call may be routed,
/// classified ONCE at request admission from the SAME authenticated-origin
/// equality response routing uses (Kyra Gate-3). A secure upload grant must
/// reach the caller's directly-authenticated session; deriving "direct" from
/// `from_node != 0` alone would hand a relay's grant to the relay, or
/// roster-fan it to a same-origin bystander.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RequestGrantRoute {
    /// `from_node` is the caller's own AEAD-authenticated session: its pinned
    /// peer origin equals the wire-claimed origin. Grants are
    /// `DirectOnly(node)`.
    TrustedDirect(u64),
    /// The loopback / test sentinel (`from_node == 0`): local delivery, the
    /// roster path is preserved.
    Loopback,
    /// A nonzero `from_node` whose pinned origin does NOT match the claimed
    /// caller origin — a relayed frame (the last hop is a relay) or a forged
    /// origin. No end-to-end recipient correlation exists to deliver a grant
    /// to the true caller, so a flow-controlled call on this route is
    /// rejected before the fold rather than admitted and silently stalled.
    RelayedOrUntrusted,
}

/// Classify the grant route of an inbound flow-controlled REQUEST using the
/// same equality as [`response_route_is_trustworthy`]: `from_node == 0` is
/// loopback; a nonzero `from_node` whose pinned peer origin equals the
/// wire-claimed origin is a trusted direct session; anything else is relayed
/// or untrusted. Pure and deterministically testable. Captured at admission
/// (never recomputed later from an evictable route cache).
fn classify_request_grant_route(
    from_node: u64,
    claimed_origin: u64,
    authenticated_peer_origin: Option<u64>,
) -> RequestGrantRoute {
    if from_node == 0 {
        RequestGrantRoute::Loopback
    } else if authenticated_peer_origin == Some(claimed_origin) {
        RequestGrantRoute::TrustedDirect(from_node)
    } else {
        RequestGrantRoute::RelayedOrUntrusted
    }
}

/// Whether a server-streaming / duplex RESPONSE frame terminates its
/// call — a non-`Ok` status (error / cancel / deadline) or the explicit
/// `nrpc-streaming: end` marker. The multi-fire emit closures use this
/// to retire the call's cached response route on the terminal frame
/// only (AV-4 item 4). Unary and client-streaming emit exactly one,
/// always-terminal RESPONSE, so they retire unconditionally instead.
fn streaming_response_is_terminal(resp: &RpcResponsePayload) -> bool {
    resp.status != RpcStatus::Ok
        || resp.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case(crate::adapter::net::cortex::HEADER_NRPC_STREAMING)
                && value.as_slice() == crate::adapter::net::cortex::HEADER_NRPC_STREAMING_END
        })
}

/// The verdict of the shared callee-side preflight
/// ([`bridge_preflight`]) — what a serve bridge must do with one
/// inbound frame BEFORE it reaches the fold.
enum BridgePreflight {
    /// Passed equality + the capability gate; the response route was
    /// cached if authenticated. Hand THIS frame to the fold.
    ///
    /// The frame is carried by value rather than the caller reusing its own
    /// `inbound` (§8). A public/legacy handler must never receive
    /// org-admission credential material (E1.6), and the strip that enforces
    /// that lives inside [`bridge_preflight`] — so a bridge physically cannot
    /// fold an unstripped frame, because the only frame it is handed is the
    /// stripped one. Cloning is cheap: `payload` is a refcounted `Bytes` and
    /// the rest is three `u64`s.
    Proceed(RpcInboundEvent),
    /// Cross-service confused deputy, malformed, or a denial with no
    /// authenticated reply identity — drop silently.
    Drop,
    /// The capability gate denied this caller. Emit the terminal
    /// denial ONLY to the AEAD-authenticated session peer the frame came from
    /// (never fanned out to the claimed origin's roster — NC2), on the
    /// reply channel for `claimed_origin`, tagged with `call_id`.
    Deny { claimed_origin: u64, call_id: u64 },
}

/// The ONE callee-side preflight shared by all four serve bridges
/// (Kyra E1 audit — singular seam). Runs, in order:
///
/// 1. captured-service equality (E0.2 P0) — a cross-service REQUEST
///    drops;
/// 2. the public capability admission gate
///    ([`capability_bridge::may_admit`] — `allowed_nodes` or the
///    permissive all-empty default; the self-declared subnet/group
///    axes never admit, per SUBNET_AUTH_PLAN.md S1) — skipped only
///    for the `from_node == 0` loopback/test sentinel;
/// 3. on accept, the authenticated response-route cache
///    ([`cache_authenticated_response_destination`]).
///
/// On denial the reply is delivered ONLY to the AEAD-authenticated
/// session peer `from_node` (NC2, via [`emit_capability_denial`]): a
/// malicious peer that stamps a victim's origin on the wire header
/// cannot reflect a forged `CapabilityDenied` into the victim's reply
/// channel — the denial is unicast to the ATTACKER's own node, where
/// the victim's reply channel has no subscriber, and is dropped.
/// The origin-and-service portion of the callee preflight, shared by the public
/// [`bridge_preflight`] and the protected admission bridge (E1.2): captured-
/// service equality (E0.2), a request already refused on its headers, EventMeta
/// decode, and the Gate-3 packet↔payload
/// origin binding. Returns the decoded `EventMeta` to proceed, or `None` to DROP
/// (a cross-service confused deputy, a too-short frame, or an origin mismatch —
/// the last bumps `packet_origin_mismatch_dropped_total`). The CAPABILITY gate
/// diverges after this: the public path runs `may_execute`; the protected path
/// runs `has_local_capability` + org admission. The response-route cache
/// mutation is likewise the caller's, so the two paths share exactly this origin
/// check and nothing else.
fn bridge_origin_check(
    inbound: &RpcInboundEvent,
    expected_service: &str,
    tag: &str,
    metrics: &ServiceMetricsAtomic,
) -> Option<EventMeta> {
    if is_cross_service_request(&inbound.payload, expected_service) {
        return None;
    }
    // Its headers were refused while the rest was already queued. The caller
    // has its answer and may have gone elsewhere.
    if inbound.held.as_ref().is_some_and(|held| held.is_refused()) {
        return None;
    }
    let meta = (if inbound.payload.len() >= EVENT_META_SIZE {
        EventMeta::from_bytes(&inbound.payload[..EVENT_META_SIZE])
    } else {
        None
    })?;
    let from_node = inbound.from_node;
    // Gate-3: bind the packet (transport) origin to the payload (EventMeta)
    // origin. The response-route cache keys on the packet origin
    // (`inbound.origin_hash`), while every fold keys calls, continuations, and
    // grant emitters on the payload origin (`meta.origin_hash`). A direct peer
    // that stamps a DIFFERENT payload origin than its authenticated packet
    // origin would pass the packet-origin trust check yet run the fold under a
    // forged origin (and split response routing between the two keys). Drop
    // such a frame BEFORE capability admission, cache mutation, or fold
    // execution. Loopback (`from_node == 0`) is exempt — its test/local
    // metadata need not mirror production wire traffic.
    if from_node != 0 && inbound.origin_hash != meta.origin_hash {
        metrics
            .packet_origin_mismatch_dropped_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::warn!(
            service = expected_service,
            tag = tag,
            from_node = format!("{from_node:#x}"),
            packet_origin = format!("{:#x}", inbound.origin_hash),
            payload_origin = format!("{:#x}", meta.origin_hash),
            call_id = meta.seq_or_ts,
            "nrpc: dropping frame whose packet origin != payload (EventMeta) origin \
             before admission — a direct peer must not run the fold under a forged \
             payload origin",
        );
        return None;
    }
    Some(meta)
}

fn bridge_preflight(
    mesh: &MeshNode,
    cache: &RpcOriginNodeCache,
    inbound: &RpcInboundEvent,
    expected_service: &str,
    tag: &str,
    metrics: &ServiceMetricsAtomic,
) -> BridgePreflight {
    let Some(meta) = bridge_origin_check(inbound, expected_service, tag, metrics) else {
        return BridgePreflight::Drop;
    };
    let from_node = inbound.from_node;
    if from_node != 0
        && !crate::adapter::net::behavior::fold::capability_bridge::may_admit(
            mesh.capability_fold(),
            mesh.node_id(),
            tag,
            from_node,
        )
    {
        return BridgePreflight::Deny {
            claimed_origin: inbound.origin_hash,
            call_id: meta.seq_or_ts,
        };
    }
    cache_authenticated_response_destination(mesh, cache, inbound);
    // E1.6 (§8): a public / legacy handler must NEVER see org-admission
    // credential material. This used to be the unary bridge's job, applied at
    // its single fold call site — so `serve_rpc_streaming`,
    // `serve_rpc_client_stream` and `serve_rpc_duplex`, which call this
    // preflight and then fold directly, never stripped at all. Doing it here,
    // and handing the caller the stripped frame rather than letting it reuse
    // its own, makes the omission unrepresentable.
    //
    // Cheap: `strip_public_admission_header` short-circuits on non-REQUEST
    // frames and on a byte-scan miss, so only genuinely admission-bearing
    // frames pay the decode/re-encode.
    let frame = strip_public_admission_header(inbound).unwrap_or_else(|| inbound.clone());
    BridgePreflight::Proceed(frame)
}

/// Drop what is still to come of a large request that is being refused, which
/// may be on its headers: the pieces that have not arrived, and the whole of it
/// if that is already queued. A refusal can be for a passing reason, and the
/// request would otherwise run after its caller was told that it did not.
fn refuse_large_request(
    mesh: &MeshNode,
    inbound: &RpcInboundEvent,
    claimed_origin: u64,
    call_id: u64,
) {
    if let Some(held) = &inbound.held {
        held.refuse();
    }
    mesh.rpc_fragments()
        .forget((inbound.from_node, claimed_origin, call_id));
}

/// Emit a terminal `CapabilityDenied` for a gate-denied call, routed
/// ONLY to the AEAD-authenticated session peer `from_node` (NC2 —
/// Kyra E1 audit). The reply origin is derived from the peer's PINNED
/// session entity when known (AV-3 nit — Kyra item 3), so the reply
/// channel is `<service>.replies.<authenticated_origin>`, never the
/// wire-claimed one: a malicious peer that forged a victim's
/// `claimed_origin` gets the denial addressed to ITS OWN origin channel
/// and unicast to ITS OWN node, so a forged denial can never terminate
/// a victim's pending call. When the peer has no pinned entity (a
/// caller that connected but never announced), the reply falls back to
/// the claimed origin — still harmless, because it is unicast to
/// `from_node` and never fanned out to the claimed origin's roster.
async fn emit_capability_denial(
    mesh: &MeshNode,
    service: &str,
    claimed_origin: u64,
    call_id: u64,
    inbound: &RpcInboundEvent,
) {
    let from_node = inbound.from_node;
    refuse_large_request(mesh, inbound, claimed_origin, call_id);
    emit_terminal_refusal(
        mesh,
        service,
        RpcStatus::CapabilityDenied,
        Bytes::from(format!(
            "callee-side capability-auth gate denied nrpc:{service}"
        )),
        claimed_origin,
        call_id,
        from_node,
    )
    .await;
}

/// Emit a terminal `NotFound` for a REQUEST naming a service this node
/// does not serve, so the caller fails at once instead of waiting out
/// its deadline.
///
/// Routed exactly like [`emit_capability_denial`]: unicast ONLY to the
/// AEAD-authenticated session peer `from_node`, on the reply channel
/// for that peer's PINNED origin when known, so a request carrying a
/// forged origin cannot aim the refusal at a victim's reply channel.
/// The mesh's dispatch path decides a frame is unserved (see
/// `MeshNode::answer_unserved_rpc_requests`); this only answers.
pub(crate) async fn emit_rpc_not_found(
    mesh: &MeshNode,
    service: &str,
    claimed_origin: u64,
    call_id: u64,
    from_node: u64,
) {
    emit_terminal_refusal(
        mesh,
        service,
        RpcStatus::NotFound,
        Bytes::from(format!(
            "no nRPC service {service:?} is served on this node"
        )),
        claimed_origin,
        call_id,
        from_node,
    )
    .await;
}

/// The shared body of [`emit_capability_denial`] and
/// [`emit_rpc_not_found`]: a terminal response with `status` and
/// `body`, sent before any handler ran, to the authenticated session
/// peer only.
async fn emit_terminal_refusal(
    mesh: &MeshNode,
    service: &str,
    status: RpcStatus,
    body: Bytes,
    claimed_origin: u64,
    call_id: u64,
    from_node: u64,
) {
    let resp = crate::adapter::net::cortex::RpcResponsePayload {
        status,
        headers: vec![],
        body,
    };
    let meta = EventMeta::new(
        crate::adapter::net::cortex::DISPATCH_RPC_RESPONSE,
        0,
        mesh.identity_origin_hash(),
        call_id,
        0,
    );
    let mut buf = Vec::with_capacity(EVENT_META_SIZE + 64);
    buf.extend_from_slice(&meta.to_bytes());
    resp.encode_into(&mut buf);

    // AV-3 nit (Kyra item 3): address the reply to the peer's PINNED
    // authenticated origin when known, never the wire-claimed one, so a
    // forger's denial can't be aimed at a victim's reply channel. Falls
    // back to the claimed origin only for an unpinned (non-announced)
    // peer — safe because the send is unicast to `from_node` below.
    let reply_origin = mesh
        .peer_entity_id(from_node)
        .map(|e| e.origin_hash())
        .unwrap_or(claimed_origin);
    let reply_channel_name = format!("{service}.replies.{reply_origin:016x}");
    let Ok(reply_channel) = ChannelName::new(&reply_channel_name) else {
        return;
    };
    let reply_channel_id = ChannelId::new(reply_channel.clone());
    let reply_channel_hash = reply_channel_id.hash();
    let reply_stream_id = MeshNode::publish_stream_id(&reply_channel_id);
    // `target_hint = Some(from_node)` + `DirectOnly` force a direct
    // unicast to the AEAD-authenticated session peer and NOTHING else:
    // if that session is gone the refusal is dropped, never reflected
    // onto the (possibly forged) claimed origin's roster channel (NC2 /
    // R2-7).
    let _ = publish_response_to_caller(
        mesh,
        reply_origin,
        call_id,
        // A refusal is emitted before any handler ran; it answers no
        // reservation, so it carries no receiving incarnation.
        0,
        Some(from_node),
        &reply_channel,
        reply_channel_hash,
        reply_stream_id,
        Bytes::from(buf),
        ResponseRouteFallback::DirectOnly,
    )
    .await;
}

/// Emit a terminal `AdmissionDenied` (0x0009) for an org-protected call the
/// admission gate rejected (E1.2 / E2.2). Like [`emit_capability_denial`] it is
/// unicast ONLY to the AEAD-authenticated session peer `from_node`, on the reply
/// channel for the peer's PINNED origin (never the wire-claimed one, NC2), so a
/// forged proof cannot aim a denial at a victim's reply channel. The response
/// body carries ONLY the single COARSE reason byte — the detailed
/// `AdmissionDenied` variant stays provider-side audit (a caller must not learn
/// which check failed).
fn emit_admission_denial(
    mesh: &MeshNode,
    resp_tx: &mpsc::Sender<RpcResponseJob>,
    service: &str,
    claimed_origin: u64,
    call_id: u64,
    inbound: &RpcInboundEvent,
    coarse: crate::adapter::net::behavior::org_admission::CoarseAdmissionReason,
) {
    let from_node = inbound.from_node;
    refuse_large_request(mesh, inbound, claimed_origin, call_id);
    let resp = crate::adapter::net::cortex::RpcResponsePayload {
        status: RpcStatus::AdmissionDenied,
        headers: vec![],
        body: Bytes::copy_from_slice(&[coarse.to_wire()]),
    };
    let meta = EventMeta::new(
        crate::adapter::net::cortex::DISPATCH_RPC_RESPONSE,
        0,
        mesh.identity_origin_hash(),
        call_id,
        0,
    );
    let mut buf = Vec::with_capacity(EVENT_META_SIZE + 16);
    buf.extend_from_slice(&meta.to_bytes());
    resp.encode_into(&mut buf);
    let reply_origin = mesh
        .peer_entity_id(from_node)
        .map(|e| e.origin_hash())
        .unwrap_or(claimed_origin);
    let Ok(reply_channel) = ChannelName::new(&format!("{service}.replies.{reply_origin:016x}"))
    else {
        return;
    };
    let reply_channel_id = ChannelId::new(reply_channel.clone());
    let reply_channel_hash = reply_channel_id.hash();
    let reply_stream_id = MeshNode::publish_stream_id(&reply_channel_id);
    // §7 — hand the denial to the response DRAINER instead of awaiting the
    // publish here.
    //
    // Every serve bridge is a single task draining a bounded mpsc, so an
    // awaited network write inside the loop serializes behind itself: one
    // session-holding peer (no org credentials required — it stamps its own
    // origin, so the origin check and caller resolution both pass) could send
    // junk proofs and impose a full AEAD-encrypt + socket write of
    // head-of-line blocking per packet on every legitimate protected call.
    // `master` emitted denials through the sync `RpcResponseEmitter`; making
    // this path `.await` was a regression, not a design change.
    //
    // The routing guarantees are unchanged and must stay that way:
    // `target_hint = Some(from_node)` is set EXPLICITLY here rather than
    // resolved from the origin-node cache — a denied call was never dispatched
    // so it has no cache entry, and the drainer publishes protected responses
    // with `ResponseRouteFallback::DirectOnly`, under which a `None` hint
    // means DROP. Getting this wrong would silently swallow every denial
    // rather than misroute one, which is why the live witnesses assert the
    // 0x0009 actually arrives.
    if resp_tx
        .try_send(RpcResponseJob {
            caller_origin: reply_origin,
            call_id,
            // A denial answers no reservation.
            session_id: 0,
            target_hint: Some(from_node),
            reply_channel,
            reply_channel_hash,
            reply_stream_id,
            payload: Bytes::from(buf),
        })
        .is_err()
    {
        tracing::debug!(
            from_node = format!("{:#x}", from_node),
            call_id,
            "rpc admission: response drainer at capacity; dropping denial"
        );
    }
}

/// Strip a stray `net-org-admission` proof header from a PUBLIC-service inbound
/// before it reaches the handler (Kyra #47 mixed-version tail): a public (or
/// legacy) handler must NEVER receive org-admission credential material a caller
/// attached — e.g. a caller that believed the service was protected, or a
/// protected→public downgrade. Returns `Some(rewritten)` ONLY when a header was
/// actually removed; `None` (the overwhelming common case) means "dispatch the
/// original inbound" with zero decode or re-encode.
///
/// The prefilter keeps this off the hot path: it walks the header names in
/// place and never looks at the body, so it costs the same for an 8 KB request
/// as for an empty one. Only genuinely admission-bearing frames pay the
/// decode/re-encode, and the removal is header-name scoped.
fn strip_public_admission_header(inbound: &RpcInboundEvent) -> Option<RpcInboundEvent> {
    // REQUEST-only (Kyra #47 final): only the initial REQUEST carries request
    // headers. A CANCEL / control frame for an already-dispatched call has no
    // header to strip, so short-circuit before the scan and never rewrite a
    // non-REQUEST frame.
    if inbound.payload.len() < EVENT_META_SIZE {
        return None;
    }
    match EventMeta::from_bytes(&inbound.payload[..EVENT_META_SIZE]) {
        Some(meta) if meta.dispatch == DISPATCH_RPC_REQUEST => {}
        _ => return None,
    }
    let request = inbound.payload.get(RPC_FRAME_BODY_OFFSET..)?;
    if !crate::adapter::net::cortex::rpc::request_names_header(request, ORG_ADMISSION_HEADER) {
        return None;
    }
    let mut req = RpcRequestPayload::decode(inbound.payload.slice(RPC_FRAME_BODY_OFFSET..)).ok()?;
    if !req.headers.iter().any(|(n, _)| n == ORG_ADMISSION_HEADER) {
        return None;
    }
    req.headers.retain(|(n, _)| n != ORG_ADMISSION_HEADER);
    // Preserve the frame prefix (EventMeta + route) verbatim; only the request
    // body is re-encoded without the proof header.
    let mut buf = inbound.payload[..RPC_FRAME_BODY_OFFSET].to_vec();
    req.encode_into(&mut buf);
    Some(RpcInboundEvent {
        held: inbound.held.clone(),
        session_id: inbound.session_id,
        channel_hash: inbound.channel_hash,
        origin_hash: inbound.origin_hash,
        from_node: inbound.from_node,
        payload: Bytes::from(buf),
    })
}

/// Most relayed bundles one protected REQUEST may have verified (and
/// persisted) on the service's bridge path, before its admission. Everything
/// else a relay header carries is applied in the background.
const MAX_INLINE_RELAY_APPLIES: usize = 2;

/// Ingest revocation material a cross-org caller relayed in the
/// `net-org-revocations` header of a protected REQUEST. Best-effort and
/// never a reason to refuse the call: a malformed header is ignored, each
/// bundle is verified and accepted or refused on its own
/// ([`MeshNode::apply_org_revocation_material`]), and bundles already
/// handled are skipped by digest.
///
/// The bridge serves one frame at a time, so this must not make every other
/// caller of the service wait on signature checks and fsyncs. Only material
/// THIS call's admission needs is applied before it returns: a bundle whose
/// signer is in this node's freshness policy while the material held for
/// that org is stale (without it the call would be refused
/// `RevocationsStale`), at most [`MAX_INLINE_RELAY_APPLIES`] of them.
/// Everything else is applied in the background, at most
/// [`MAX_BACKGROUND_INGESTS`] ingests at a time; a relay that finds no free
/// slot is dropped and forgotten, so a later relay of it is tried again.
///
/// [`MAX_BACKGROUND_INGESTS`]:
///     crate::adapter::net::behavior::org_revocation_relay::MAX_BACKGROUND_INGESTS
async fn ingest_relayed_org_revocations(mesh: &Arc<MeshNode>, inbound: &RpcInboundEvent) {
    use crate::adapter::net::behavior::org_revocation_relay::{
        decode_relay_header, ORG_REVOCATIONS_HEADER,
    };
    let Some(request) = inbound.payload.get(RPC_FRAME_BODY_OFFSET..) else {
        return;
    };
    if !crate::adapter::net::cortex::rpc::request_names_header(request, ORG_REVOCATIONS_HEADER) {
        return;
    }
    let Ok(req) = RpcRequestPayload::decode(inbound.payload.slice(RPC_FRAME_BODY_OFFSET..)) else {
        return;
    };
    let fresh: Vec<_> = req
        .headers
        .iter()
        .filter(|(name, _)| name == ORG_REVOCATIONS_HEADER)
        .filter_map(|(_, value)| decode_relay_header(value))
        .flatten()
        .filter(|item| mesh.org_relay().first_sighting(item.digest()))
        .collect();
    if fresh.is_empty() {
        return;
    }
    let now = crate::adapter::net::behavior::org::current_timestamp();
    let (mut inline, mut background) = (Vec::new(), Vec::new());
    for item in fresh {
        let needed_now = inline.len() < MAX_INLINE_RELAY_APPLIES
            && item.claimed_org().is_some_and(|org| {
                mesh.org_relay().has_freshness_policy(&org)
                    && !mesh.org_revocations_fresh(&org, now)
            });
        if needed_now {
            inline.push(item);
        } else {
            background.push(item);
        }
    }
    if !background.is_empty() {
        if mesh.org_relay().begin_ingest() {
            let node = Arc::clone(mesh);
            tokio::spawn(async move {
                let worker = Arc::clone(&node);
                // The slot is released whether the apply finishes or panics.
                let _ = tokio::task::spawn_blocking(move || {
                    apply_relayed_org_revocations(&worker, background)
                })
                .await;
                node.org_relay().end_ingest();
            });
        } else {
            for item in &background {
                mesh.org_relay().forget(&item.digest());
            }
        }
    }
    if !inline.is_empty() {
        let node = Arc::clone(mesh);
        let _ =
            tokio::task::spawn_blocking(move || apply_relayed_org_revocations(&node, inline)).await;
    }
}

/// Apply relayed bundles one by one (blocking: an apply persists). Only a
/// bundle that is itself bad stays seen. Every other refusal depends on this
/// node's state at that moment (its authority, its grants, its freshness
/// policy, a foreign org's entry count, the store), so the same bundle
/// relayed again later is tried again once that state has changed.
fn apply_relayed_org_revocations(
    node: &MeshNode,
    items: Vec<crate::adapter::net::behavior::org_revocation_relay::RevocationMaterial>,
) {
    use crate::adapter::net::behavior::org_revocation_relay::MaterialRefusal;
    for item in items {
        if let Err(refusal) = node.apply_org_revocation_material(&item) {
            if !matches!(refusal, MaterialRefusal::Invalid(_)) {
                node.org_relay().forget(&item.digest());
            }
            node.org_relay().note_refused();
            tracing::debug!(%refusal, "relayed org revocation material refused");
        }
    }
}

/// §2.4a v0.4 compatibility: a legacy fire-and-forget publish carries
/// `flags: 0` — an OMITTED shape. The streaming folds' contract-4 check
/// (`ss_request_flags_ok` and the CS/DX twins) refuses a flag-less REQUEST on
/// a streaming registration, so the legacy bridge normalizes an omitted shape
/// to the REGISTRATION's own shape before the fold drive. An explicit
/// non-zero `flags` is left untouched (the fold's own shape refusal is then
/// the correct answer), and a unary registration never rewrites.
/// Re-encodes exactly like [`strip_public_admission_header`]: the frame
/// prefix (EventMeta + route) verbatim, only the request body re-encoded.
fn normalize_omitted_stream_flags(
    inbound: RpcInboundEvent,
    shape: crate::adapter::net::behavior::org_call::RpcCallShape,
) -> RpcInboundEvent {
    use crate::adapter::net::behavior::org_call::RpcCallShape;
    use crate::adapter::net::cortex::rpc::{
        FLAG_RPC_CLIENT_STREAMING_REQUEST, FLAG_RPC_STREAMING_RESPONSE,
    };
    if matches!(shape, RpcCallShape::Unary) || inbound.payload.len() < RPC_FRAME_BODY_OFFSET {
        return inbound;
    }
    if EventMeta::from_bytes(&inbound.payload[..EVENT_META_SIZE])
        .is_none_or(|m| m.dispatch != DISPATCH_RPC_REQUEST)
    {
        return inbound;
    }
    let Ok(mut req) = RpcRequestPayload::decode(inbound.payload.slice(RPC_FRAME_BODY_OFFSET..))
    else {
        return inbound;
    };
    if req.flags != 0 {
        return inbound;
    }
    req.flags = match shape {
        RpcCallShape::ServerStreaming => FLAG_RPC_STREAMING_RESPONSE,
        RpcCallShape::ClientStreaming => FLAG_RPC_CLIENT_STREAMING_REQUEST,
        RpcCallShape::Duplex => FLAG_RPC_CLIENT_STREAMING_REQUEST | FLAG_RPC_STREAMING_RESPONSE,
        RpcCallShape::Unary => 0,
    };
    let mut buf = inbound.payload[..RPC_FRAME_BODY_OFFSET].to_vec();
    req.encode_into(&mut buf);
    RpcInboundEvent {
        held: inbound.held.clone(),
        session_id: inbound.session_id,
        channel_hash: inbound.channel_hash,
        origin_hash: inbound.origin_hash,
        from_node: inbound.from_node,
        payload: Bytes::from(buf),
    }
}

/// The E1.2 protected admission gate for ONE inbound frame on a protected unary
/// service, run on the captured immutable [`RegisteredRpcService`]. On the
/// initial REQUEST it runs, in order: the shared origin check, direct-session
/// caller identity (E0.3), local capability (E1.2 — `has_local_capability`, not
/// `may_execute`), provider self-verify (E1.3), and `verify_org_admission`
/// (E1.4/E1.5 stability recheck plus the captured provider policy, one clock
/// sample), then `apply_inbound_admitted`. Any denial is unicast as an
/// `AdmissionDenied` (0x0009 with a coarse reason) to the authenticated peer and
/// the handler NEVER runs. A non-REQUEST frame (a CANCEL for an already-admitted
/// call) passes to the fold unchanged — no re-admission.
/// §3's admission transaction (slice 1.4) — the SHARED helper the unary
/// protected bridge (`admit_and_dispatch_protected`) consumes now and
/// `admit_and_dispatch_protected_stream` (slice 1.5) consumes next (the
/// F-S1.3-7 shared-helper preference). One exact-incarnation transaction
/// around the shape-aware verifier, replay/policy ordering UNCHANGED
/// (the §9.5 stability recheck, the replay insert at step 10, the
/// provider policy at step 11 — guard and policy untouched):
///
/// 1. **Reserve** on `(caller, call_id)` before decode and before any
///    signature work (both key halves come from `resolve_direct_caller` +
///    `EventMeta`). A duplicate while the key is LIVE is refused here as
///    `ActiveCallOwned` — §3's replay classification: the guard's
///    `Replay`/`CallIdCollision` remain observed only for a not-live key
///    inside the retained window.
/// 2. Decode → digest → provider self-verify → `verify_org_admission`.
/// 3. **Rollback on every `Err`** — the reservation guard releases
///    (§2.4's bridge-side cleanup owner); the Q4 policy-veto guard slot
///    stays consumed (verify's own semantics, untouched).
/// 4. **Install** under the registry lock with the §2.3 requalification
///    on authority movement — a generation-only move requalifies against
///    `floor_for(acting_org, member)` and REFRESHES the captured
///    generation (a sibling's raise never retires the wrong call); a
///    raise past this member denies `Revoked`; an unusable view denies
///    fail-closed. Returns contract 5's lease for the fold's transfer.
pub enum ProtectedOpeningOutcome {
    /// The full §3 transaction succeeded: verified facts + the installed
    /// lease (contract 5's seam input).
    Admitted {
        /// The verified four-party attribution.
        admitted: crate::adapter::net::behavior::org_admission::Admitted,
        /// The installed lease (the fold's transfer target).
        lease: crate::adapter::net::cortex::rpc::ProtectedCallLease,
        /// §2.1's clamp inputs: every applicable validity end in unix
        /// NANoseconds — the proof's membership / dispatcher / (optional)
        /// capability-grant `not_after` values plus the installed provider
        /// authority's owner-cert end ("include the provider's required
        /// authority validity, not only caller credentials"), each a
        /// checked seconds→nanoseconds normalization (`None` = no
        /// additional bound). The streaming fold's
        /// [`StreamCallLifetime`](crate::adapter::net::cortex::rpc::StreamCallLifetime)
        /// clamps the resolved deadline with these.
        credential_ends_ns: Vec<Option<u64>>,
    },
    /// Review-7 RED negative-control seam ONLY: dispatched WITHOUT the
    /// org-admission engine, with synthetic attribution and no registry
    /// record.
    #[cfg(test)]
    EngineBypassed {
        /// Synthetic attribution (not a verified `Admitted`).
        admitted: crate::adapter::net::behavior::org_admission::Admitted,
    },
}

/// Why an opening was refused before the fold.
#[derive(Debug)]
pub enum OpeningRefusal {
    /// A caller-facing admission denial. The bridge charges the §6
    /// failure budget for these where
    /// `AdmissionDenied::counts_as_failed_admission` says so.
    Denied(crate::adapter::net::behavior::org_admission::AdmissionDenied),
    /// The §6 failed-admission throttle refused this peer — already
    /// charged by the limiter itself, so the bridge emits `Unavailable`
    /// WITHOUT a second `on_failure` charge (preserving the unary path's
    /// exact disposition).
    Throttled,
}

impl From<crate::adapter::net::behavior::org_admission::AdmissionDenied> for OpeningRefusal {
    fn from(denied: crate::adapter::net::behavior::org_admission::AdmissionDenied) -> Self {
        OpeningRefusal::Denied(denied)
    }
}

/// Run one §3 admission transaction for a protected opening — the shared
/// helper the unary protected bridge consumes now and the streaming bridge
/// (slice 1.5) consumes next. See [`ProtectedOpeningOutcome`] and
/// [`OpeningRefusal`] for the two refusal classes.
#[allow(clippy::too_many_arguments)]
pub fn admit_protected_opening(
    mesh: &Arc<MeshNode>,
    inbound: &RpcInboundEvent,
    call_id: u64,
    caller: &crate::adapter::net::identity::EntityId,
    tag: &str,
    reg: &crate::adapter::net::org_admission_gate::RegisteredRpcService,
    replay: &crate::adapter::net::behavior::org_admission_replay::AdmissionReplayGuard,
    clock: crate::adapter::net::behavior::admission_clock::ClockSample,
    registered_shape: crate::adapter::net::behavior::org_call::RpcCallShape,
    session_binding: Option<[u8; 32]>,
    session: crate::adapter::net::cortex::rpc::SessionIdentity,
    session_generation: Option<u64>,
) -> Result<ProtectedOpeningOutcome, OpeningRefusal> {
    use crate::adapter::net::behavior::org_admission::{AdmissionContext, AdmissionDenied};
    use crate::adapter::net::behavior::org_call::RpcCallShape;
    use crate::adapter::net::cortex::rpc as fold;
    use crate::adapter::net::org_admission_gate as gate;

    // §3 step 1 — RESERVE. The reservation guard owns the rollback for
    // every early return below (§2.4: pre-transfer, the bridge's guard is
    // the ONE cleanup owner).
    let registry = fold::protected_call_registry_for(mesh.protected_call_registry_key());
    let mut reservation = registry.reserve(fold::OpeningRequest {
        key: fold::ProtectedCallKey {
            caller: caller.clone(),
            call_id,
        },
        session,
        session_generation,
        registration: reg.registration_id(),
        shape: registered_shape,
        now_ns: clock.wall_ns,
    })?;

    // Decode the finalized request for the digest + admission header(s).
    let Ok(payload) = RpcRequestPayload::decode(inbound.payload.slice(RPC_FRAME_BODY_OFFSET..))
    else {
        return Err(AdmissionDenied::MalformedProof.into());
    };
    let Ok(request_digest) = gate::org_request_digest(&payload) else {
        return Err(AdmissionDenied::MalformedProof.into());
    };
    let admission_headers: Vec<&[u8]> = payload
        .headers
        .iter()
        .filter(|(n, _)| n == crate::adapter::net::behavior::org_call::ORG_ADMISSION_HEADER)
        .map(|(_, v)| v.as_slice())
        .collect();
    // Shape term (C3, §1.5 step 4): derived from (registration shape,
    // payload flags).
    let shape = RpcCallShape::from_streaming_flags(
        payload.flags & FLAG_RPC_CLIENT_STREAMING_REQUEST != 0,
        payload.flags & FLAG_RPC_STREAMING_RESPONSE != 0,
    );

    // D7 — the subnet-export binding, revalidated against LIVE state on
    // every call, for a subnet-exported registration only. Runs BEFORE
    // the expensive org-admission signature work … (the unary path's
    // order, preserved verbatim). The coarse reason deliberately does
    // not disclose WHICH term failed.
    let subnet_export_facts = match reg.subnet_export() {
        Some(binding) => {
            let facts = gate::verify_subnet_export(mesh, binding, &clock)?;
            Some(facts)
        }
        None => None,
    };

    let facts = gate::verify_provider_authority(mesh, &clock)?;
    let invoked_capability =
        crate::adapter::net::behavior::org_grant::CapabilityAuthorityId::for_tag(tag);
    let ctx = AdmissionContext {
        mode: reg.admission(),
        authenticated_caller: caller,
        provider: &facts.provider,
        provider_owner_org: facts.provider_owner_org,
        invoked_capability,
        call_id,
        request_digest,
        shape,
        registered_shape,
        // Unary wire semantics are unchanged: the unary proof carries no
        // session binding and none is checked (§1.3 is streaming-only).
        session_binding,
        floors: facts.floors.as_ref(),
        skew_secs: facts.skew_secs,
        revocation_freshness: None,
    };
    // Revocation freshness (opt-in): an acting org named in this node's
    // policy must have signed material here no older than its max age.
    let freshness = |org: &crate::adapter::net::behavior::org::OrgId, now: u64| -> bool {
        mesh.org_revocations_fresh(org, now)
    };
    let ctx = ctx.with_revocation_freshness(&freshness);
    let captured_stamp = facts.stamp;

    // Review-7 RED negative-control seam — registration-local,
    // #[cfg(test)] ONLY, compiled out of production: bypass ONLY the
    // org-admission engine and dispatch with synthetic attribution (no
    // registry record — the point is execution WITHOUT a verified
    // `Admitted`). Every provider/transport precondition above is still
    // enforced.
    #[cfg(test)]
    if reg.red_witness_admission_disabled() {
        let admitted = crate::adapter::net::behavior::org_admission::Admitted {
            caller: caller.clone(),
            acting_org: facts.provider_owner_org,
            provider_org: facts.provider_owner_org,
            provider: facts.provider.clone(),
            capability: invoked_capability,
        };
        return Ok(ProtectedOpeningOutcome::EngineBypassed { admitted });
    }
    // §6 — throttle BEFORE the signature work, not after.
    if !mesh
        .admission_rate_limiter()
        .may_attempt(inbound.from_node, clock.monotonic)
    {
        return Err(OpeningRefusal::Throttled);
    }

    let outcome = crate::adapter::net::behavior::org_admission::verify_org_admission(
        &ctx,
        &admission_headers,
        replay,
        clock,
        // §9.5 stability: the view captured before verification must
        // still be live at the replay insert, or the stale decision is
        // denied without consuming a slot. For a subnet-exported
        // registration BOTH stamps must hold.
        || {
            captured_stamp.is_current(&gate::capture_admission_stamp(mesh))
                && subnet_export_facts
                    .as_ref()
                    .is_none_or(|facts| facts.is_current(mesh))
        },
        |proof| (reg.provider_policy())(proof),
    );
    let admitted = outcome?;
    // Default-permissive is not silent: a cross-org call admitted while this
    // node holds no revocation material at all from the acting org (and no
    // freshness requirement applied) is counted and, once per org, logged.
    if admitted.acting_org != admitted.provider_org
        && !mesh.org_relay().has_freshness_policy(&admitted.acting_org)
        && mesh
            .org_revocation_store()
            .and_then(|store| store.latest_issued_at(&admitted.acting_org, clock.wall_secs()))
            .is_none()
    {
        mesh.org_relay()
            .note_unverified_admission(&admitted.acting_org);
    }

    // §3 step 4 — INSTALL under the registry lock with the §2.3
    // requalification. The member generation comes from the decoded
    // proof's membership certificate (the floor comparison term).
    let (member_generation, mut deadline_inputs, grants) = match registered_shape {
        RpcCallShape::Unary => crate::adapter::net::behavior::org_call::OrgCallProof::decode(
            admission_headers.first().copied().unwrap_or(&[]),
        )
        .map(|proof| {
            (
                proof.caller_membership.generation,
                vec![
                    Some(proof.caller_membership.not_after),
                    Some(proof.dispatcher_grant.not_after),
                    proof.capability_grant.as_ref().map(|g| g.not_after),
                ],
                fold::CallGrantKeys::of(&proof.dispatcher_grant, proof.capability_grant.as_ref()),
            )
        }),
        _ => crate::adapter::net::behavior::org_call::OrgStreamCallProof::decode(
            admission_headers.first().copied().unwrap_or(&[]),
        )
        .map(|proof| {
            (
                proof.caller_membership.generation,
                vec![
                    Some(proof.caller_membership.not_after),
                    Some(proof.dispatcher_grant.not_after),
                    proof.capability_grant.as_ref().map(|g| g.not_after),
                ],
                fold::CallGrantKeys::of(&proof.dispatcher_grant, proof.capability_grant.as_ref()),
            )
        }),
    }
    .map_err(|_| AdmissionDenied::MalformedProof)?;
    // §2.1 ("include the provider's required authority validity, not only
    // caller credentials"): the installed owner cert's end joins the
    // caller's credential ends as a clamp term.
    if let Some(authority) = mesh.node_authority() {
        deadline_inputs.push(Some(authority.config.owner_cert.not_after));
    }
    // §2.1 — normalize credential timestamps to the deadline's
    // nanosecond unit with CHECKED conversion (an unrepresentable end
    // contributes no bound rather than a wrapped one).
    let credential_ends_ns: Vec<Option<u64>> = deadline_inputs
        .into_iter()
        .map(|end| end.and_then(|secs| secs.checked_mul(1_000_000_000)))
        .collect();
    let lease = registry.install(
        &mut reservation,
        fold::VerifiedCallFacts {
            acting_org: admitted.acting_org,
            member: admitted.caller.clone(),
            member_generation,
            grants,
            // The §2.1 deadline lives at the fold (`StreamCallLifetime`);
            // unary records carry none (enforcing §2.1 on unary would
            // change unary behavior).
            deadline: None,
        },
        clock.wall_ns,
    )?;
    Ok(ProtectedOpeningOutcome::Admitted {
        admitted,
        lease,
        credential_ends_ns,
    })
}

/// §3's exact-incarnation admission/retirement transaction around the
/// shape-aware verifier (slice 1.4) — reserve → verify → rollback →
/// install → fold-apply, preserving unary behavior and the replay/policy
/// ordering (guard step 10, policy step 11 untouched). The registry's
/// transfer happens at the fold's effect boundary
/// (`RpcServerFold::apply_inbound_admitted`), and its single removal at
/// the spawned task's end.
#[allow(clippy::too_many_arguments)]
async fn admit_and_dispatch_protected(
    mesh: &Arc<MeshNode>,
    cache: &RpcOriginNodeCache,
    inbound: &RpcInboundEvent,
    service: &str,
    tag: &str,
    metrics: &ServiceMetricsAtomic,
    reg: &crate::adapter::net::org_admission_gate::RegisteredRpcService,
    replay: &crate::adapter::net::behavior::org_admission_replay::AdmissionReplayGuard,
    fold: &Arc<Mutex<RpcServerFold>>,
    // §7 — the bounded response drainer. Denials are ENQUEUED here rather than
    // published inline, so the single bridge task never awaits a socket write.
    resp_tx: &mpsc::Sender<RpcResponseJob>,
) {
    use crate::adapter::net::behavior::org_admission::CoarseAdmissionReason;

    let Some(meta) = bridge_origin_check(inbound, service, tag, metrics) else {
        return;
    };
    let from_node = inbound.from_node;
    let claimed_origin = meta.origin_hash;
    let call_id = meta.seq_or_ts;

    // Only the initial REQUEST is admitted; a CANCEL (or any control frame) for
    // an already-admitted call reaches the fold WITHOUT re-admission — the fold
    // keys it on the authenticated session peer + call id.
    // The head of a large one is only checked, to refuse it early.
    let head = meta.dispatch == DISPATCH_RPC_FRAGMENT;
    if meta.dispatch != DISPATCH_RPC_REQUEST && !head {
        if let Err(e) = fold.lock().apply_inbound(inbound) {
            tracing::warn!(error = %e, "rpc serve_rpc_protected: fold apply error");
        }
        return;
    }

    // E0.3 (Kyra #47 B1): resolve the DIRECT-session caller AND bind the
    // authenticated session entity's origin to the wire-claimed origin. Loopback
    // (`from_node == 0`), an unpinned peer, and — critically — a pinned peer
    // whose origin != the claimed origin are all refused. Without this binding a
    // peer could admit under its OWN proof while stamping a victim's origin into
    // both packet and payload, splitting `org_admission.caller` (authenticated
    // peer) from `RpcContext::caller_origin` (attacker-selected) and aiming the
    // response at the victim.
    let caller = match mesh.resolve_direct_caller(from_node, claimed_origin) {
        Ok(caller) => caller,
        Err(_) => {
            emit_admission_denial(
                mesh,
                resp_tx,
                service,
                claimed_origin,
                call_id,
                inbound,
                CoarseAdmissionReason::Denied,
            );
            return;
        }
    };

    // E1.2: the PROVIDER must itself hold the capability. `has_local_capability`
    // (not `may_execute`) — the caller's authorization is the org proof, never
    // the announcement allow-list.
    // `Unavailable`, not `Denied`: the service was withdrawn while this request
    // was on its way, which says nothing of the caller, and another provider
    // may serve it.
    if !crate::adapter::net::behavior::fold::capability_bridge::has_local_capability(
        mesh.capability_fold(),
        mesh.node_id(),
        tag,
    ) {
        emit_admission_denial(
            mesh,
            resp_tx,
            service,
            claimed_origin,
            call_id,
            inbound,
            CoarseAdmissionReason::Unavailable,
        );
        return;
    }

    // §32 — length guard, matching the two sibling helpers
    // (`strip_public_admission_header`, `reject_relayed_flow_controlled_request`).
    // `Bytes::slice` PANICS on an out-of-range start, and this was the one of
    // the three that lacked the check. Currently unreachable — mesh ingress
    // requires `decode_rpc_route` to succeed, which needs
    // `len >= RPC_FRAME_BODY_OFFSET` — but that safety rests on a constant
    // relationship two modules away, and a panic HERE kills the bridge task
    // permanently (`ServeHandle._bridge` is never joined or restarted),
    // silently retiring the service rather than failing one call.
    if inbound.payload.len() < RPC_FRAME_BODY_OFFSET {
        return;
    }

    // §3 (slice 1.4) — ONE exact-incarnation admission transaction
    // around the shape-aware verifier: reserve (before decode, before any
    // signature work) → decode/verify with the replay insert at step 10
    // and the provider policy at step 11 UNCHANGED → rollback-on-Err
    // (the reservation guard; the Q4 policy-veto guard slot stays
    // consumed) → install under the registry lock (§2.3 requalification).
    // The fold seam then TRANSFERS the lease at its effect boundary.
    //
    // Relayed revocation material lands FIRST, so the snapshot this
    // admission verifies against already holds it.
    ingest_relayed_org_revocations(mesh, inbound).await;
    if head {
        precheck_protected_opening(
            mesh,
            inbound,
            call_id,
            &caller,
            tag,
            service,
            metrics,
            reg,
            crate::adapter::net::behavior::org_call::RpcCallShape::Unary,
            resp_tx,
        );
        return;
    }
    let clock = crate::adapter::net::behavior::admission_clock::ClockSample::now();
    // WIRE-1: ONE atomic snapshot of the peer's live session (the streaming
    // twin's verbatim clause): the record's `(session_id, establishment)`
    // must BOTH come from the exact incarnation that carried the frame, and
    // admission must refuse while that incarnation is no longer live — a
    // record created after its own retire already ran matches no future
    // retire and leaks its quota charge. `session_generation: None` (stale)
    // arms the reserve seam's refusal, which fires BEFORE any record exists.
    let carrying = mesh
        .peer_session_snapshot(from_node)
        .filter(|(live_session_id, _)| *live_session_id == inbound.session_id);
    let session = crate::adapter::net::cortex::rpc::SessionIdentity {
        peer: from_node,
        session_id: inbound.session_id,
        establishment: carrying.and_then(|(_, binding)| binding),
    };
    let session_generation = carrying.map(|_| 0);
    let opening = admit_protected_opening(
        mesh,
        inbound,
        call_id,
        &caller,
        tag,
        reg,
        replay,
        clock,
        crate::adapter::net::behavior::org_call::RpcCallShape::Unary,
        None,
        session,
        session_generation,
    );
    match opening {
        Ok(ProtectedOpeningOutcome::Admitted {
            admitted,
            lease,
            credential_ends_ns: _,
        }) => {
            // Cache the authenticated response route (as the public accept path
            // does), then hand the fold the admitted REQUEST — the handler runs
            // with `RpcContext::org_admission = Some(admitted)` and the raw proof
            // header stripped.
            cache_authenticated_response_destination(mesh, cache, inbound);
            if let Err(denied) = fold
                .lock()
                .apply_inbound_admitted(inbound, admitted, Some(lease))
            {
                tracing::warn!(
                    service = service,
                    reason = ?denied,
                    "rpc serve_rpc_protected: fold refused the admitted opening",
                );
                // §3 step 5: the bridge owns exactly one bounded opening
                // refusal when routable (the fold emitted nothing).
                emit_admission_denial(
                    mesh,
                    resp_tx,
                    service,
                    claimed_origin,
                    call_id,
                    inbound,
                    denied.coarse(),
                );
            }
        }
        #[cfg(test)]
        Ok(ProtectedOpeningOutcome::EngineBypassed { admitted }) => {
            cache_authenticated_response_destination(mesh, cache, inbound);
            if let Err(e) = fold.lock().apply_inbound_admitted(inbound, admitted, None) {
                tracing::warn!(reason = ?e, "rpc serve_rpc_protected: fold apply error");
            }
        }
        Err(OpeningRefusal::Throttled) => {
            tracing::warn!(
                service = service,
                from_node = format!("{:#x}", from_node),
                "nrpc: org admission throttled — peer exhausted its failed-admission budget",
            );
            metrics
                .capability_denied_total
                .fetch_add(1, Ordering::Relaxed);
            emit_admission_denial(
                mesh,
                resp_tx,
                service,
                claimed_origin,
                call_id,
                inbound,
                CoarseAdmissionReason::Unavailable,
            );
        }
        Err(OpeningRefusal::Denied(denied)) => {
            // §6 — charge the failure. A denial is what an attacker produces;
            // a legitimate caller's admissions succeed and cost nothing.
            //
            // EXCEPT where the refusal is no fault of the caller's; see
            // `counts_as_failed_admission`.
            if denied.counts_as_failed_admission() {
                mesh.admission_rate_limiter()
                    .on_failure(from_node, clock.monotonic);
            }
            tracing::warn!(service = service, reason = ?denied, "nrpc: org admission denied");
            emit_admission_denial(
                mesh,
                resp_tx,
                service,
                claimed_origin,
                call_id,
                inbound,
                denied.coarse(),
            );
        }
    }
}

/// Refuse a protected call on the headers of its request, before a body larger
/// than one packet has arrived. Until a caller is admitted it holds memory
/// here, and one whose credentials are gone should not.
///
/// This only ever refuses. A call it lets pass is admitted, or not, by
/// [`admit_protected_opening`] over the whole request, against the authority
/// and the floors of that time.
#[allow(clippy::too_many_arguments)]
fn precheck_protected_opening(
    mesh: &Arc<MeshNode>,
    head: &RpcInboundEvent,
    call_id: u64,
    caller: &crate::adapter::net::identity::EntityId,
    tag: &str,
    service: &str,
    metrics: &ServiceMetricsAtomic,
    reg: &crate::adapter::net::org_admission_gate::RegisteredRpcService,
    registered_shape: crate::adapter::net::behavior::org_call::RpcCallShape,
    resp_tx: &mpsc::Sender<RpcResponseJob>,
) {
    use crate::adapter::net::behavior::org_admission::{
        precheck_org_admission, AdmissionContext, AdmissionDenied, CoarseAdmissionReason,
    };
    use crate::adapter::net::org_admission_gate as gate;
    let clock = crate::adapter::net::behavior::admission_clock::ClockSample::now();
    let check = || -> Result<(), OpeningRefusal> {
        let payload = RpcRequestPayload::decode(head.payload.slice(RPC_FRAME_BODY_OFFSET..))
            .map_err(|_| AdmissionDenied::MalformedProof)?;
        let headers: Vec<&[u8]> = payload
            .headers
            .iter()
            .filter(|(name, _)| name == ORG_ADMISSION_HEADER)
            .map(|(_, value)| value.as_slice())
            .collect();
        if let Some(binding) = reg.subnet_export() {
            gate::verify_subnet_export(mesh, binding, &clock)?;
        }
        let facts = gate::verify_provider_authority(mesh, &clock)?;
        #[cfg(test)]
        if reg.red_witness_admission_disabled() {
            return Ok(());
        }
        if !mesh
            .admission_rate_limiter()
            .may_attempt(head.from_node, clock.monotonic)
        {
            return Err(OpeningRefusal::Throttled);
        }
        let freshness = |org: &crate::adapter::net::behavior::org::OrgId, now: u64| -> bool {
            mesh.org_revocations_fresh(org, now)
        };
        let ctx = AdmissionContext {
            mode: reg.admission(),
            authenticated_caller: caller,
            provider: &facts.provider,
            provider_owner_org: facts.provider_owner_org,
            invoked_capability:
                crate::adapter::net::behavior::org_grant::CapabilityAuthorityId::for_tag(tag),
            call_id,
            // Not known yet, and not looked at.
            request_digest: [0; 32],
            shape: RpcCallShape::from_streaming_flags(
                payload.flags & FLAG_RPC_CLIENT_STREAMING_REQUEST != 0,
                payload.flags & FLAG_RPC_STREAMING_RESPONSE != 0,
            ),
            registered_shape,
            session_binding: None,
            floors: facts.floors.as_ref(),
            skew_secs: facts.skew_secs,
            revocation_freshness: None,
        }
        .with_revocation_freshness(&freshness);
        precheck_org_admission(&ctx, &headers, clock)?;
        Ok(())
    };
    let reason = match check() {
        Ok(()) => return,
        Err(OpeningRefusal::Throttled) => {
            metrics
                .capability_denied_total
                .fetch_add(1, Ordering::Relaxed);
            CoarseAdmissionReason::Unavailable
        }
        Err(OpeningRefusal::Denied(denied)) => {
            if denied.counts_as_failed_admission() {
                mesh.admission_rate_limiter()
                    .on_failure(head.from_node, clock.monotonic);
            }
            tracing::warn!(
                service = service,
                reason = ?denied,
                "nrpc: org admission denied before the request's body arrived"
            );
            denied.coarse()
        }
    };
    emit_admission_denial(
        mesh,
        resp_tx,
        service,
        head.origin_hash,
        call_id,
        head,
        reason,
    );
}

/// The fold seam the bridge's protected arm drives (contracts 4/5) — the
/// SS/CS/DX folds' shared shape, so ONE
/// [`admit_and_dispatch_protected_stream`] serves every streaming
/// registration (Stage 2 slice 2.2). Control frames for an admitted call
/// ride `drive_control_frame` without re-admission; an admitted opening
/// takes `admit_opening` — §3 step-5's ownership TRANSFER at the fold's
/// effect boundary.
trait ProtectedStreamFold: Send + 'static {
    /// Drive a control frame (CHUNK/END/CANCEL/GRANT) for an admitted
    /// call — or any frame the bridge chose not to admit.
    fn drive_control_frame(
        &mut self,
        ev: &RpcInboundEvent,
    ) -> Result<(), crate::adapter::net::RedexError>;
    /// The §3 step-5 seam: take the admitted opening through the fold's
    /// effect boundary under the exact-incarnation lease.
    fn admit_opening(
        &mut self,
        ev: &RpcInboundEvent,
        admitted: crate::adapter::net::behavior::org_admission::Admitted,
        lifetime: &crate::adapter::net::cortex::rpc::StreamCallLifetime<'_>,
        lease: Option<crate::adapter::net::cortex::rpc::ProtectedCallLease>,
    ) -> Result<
        std::sync::Arc<crate::adapter::net::cortex::rpc::ProtectedStreamCall>,
        crate::adapter::net::behavior::org_admission::AdmissionDenied,
    >;
}

impl ProtectedStreamFold for crate::adapter::net::cortex::rpc::RpcServerStreamingFold {
    fn drive_control_frame(
        &mut self,
        ev: &RpcInboundEvent,
    ) -> Result<(), crate::adapter::net::RedexError> {
        self.apply_inbound(ev)
    }
    fn admit_opening(
        &mut self,
        ev: &RpcInboundEvent,
        admitted: crate::adapter::net::behavior::org_admission::Admitted,
        lifetime: &crate::adapter::net::cortex::rpc::StreamCallLifetime<'_>,
        lease: Option<crate::adapter::net::cortex::rpc::ProtectedCallLease>,
    ) -> Result<
        std::sync::Arc<crate::adapter::net::cortex::rpc::ProtectedStreamCall>,
        crate::adapter::net::behavior::org_admission::AdmissionDenied,
    > {
        self.apply_inbound_admitted(ev, admitted, lifetime, lease)
    }
}

impl ProtectedStreamFold for crate::adapter::net::cortex::rpc::RpcStreamingRequestFold {
    fn drive_control_frame(
        &mut self,
        ev: &RpcInboundEvent,
    ) -> Result<(), crate::adapter::net::RedexError> {
        self.apply_inbound(ev)
    }
    fn admit_opening(
        &mut self,
        ev: &RpcInboundEvent,
        admitted: crate::adapter::net::behavior::org_admission::Admitted,
        lifetime: &crate::adapter::net::cortex::rpc::StreamCallLifetime<'_>,
        lease: Option<crate::adapter::net::cortex::rpc::ProtectedCallLease>,
    ) -> Result<
        std::sync::Arc<crate::adapter::net::cortex::rpc::ProtectedStreamCall>,
        crate::adapter::net::behavior::org_admission::AdmissionDenied,
    > {
        self.apply_inbound_admitted(ev, admitted, lifetime, lease)
    }
}

impl ProtectedStreamFold for crate::adapter::net::cortex::rpc::RpcDuplexFold {
    fn drive_control_frame(
        &mut self,
        ev: &RpcInboundEvent,
    ) -> Result<(), crate::adapter::net::RedexError> {
        self.apply_inbound(ev)
    }
    fn admit_opening(
        &mut self,
        ev: &RpcInboundEvent,
        admitted: crate::adapter::net::behavior::org_admission::Admitted,
        lifetime: &crate::adapter::net::cortex::rpc::StreamCallLifetime<'_>,
        lease: Option<crate::adapter::net::cortex::rpc::ProtectedCallLease>,
    ) -> Result<
        std::sync::Arc<crate::adapter::net::cortex::rpc::ProtectedStreamCall>,
        crate::adapter::net::behavior::org_admission::AdmissionDenied,
    > {
        self.apply_inbound_admitted(ev, admitted, lifetime, lease)
    }
}

/// §3's exact-incarnation admission/retirement transaction at the streaming
/// bridge's fold-drive seam (contract 5, slice 1.5) — the streaming sibling of
/// [`admit_and_dispatch_protected`], consuming the SAME shared helper
/// ([`admit_protected_opening`]): reserve (before decode, before any signature
/// work) → decode/digest → provider self-verify → `verify_org_admission` with
/// its UNCHANGED step order (the §9.5 stability recheck, the replay insert at
/// step 10, the provider policy at step 11) → rollback-on-`Err` (the
/// reservation guard; the Q4 policy-veto guard slot stays consumed) → install
/// under the registry lock with the §2.3 requalification. Admission runs
/// SYNCHRONOUSLY in the same bridge iteration as the fold drive: an admitted
/// opening reaches `apply_inbound_admitted` — the §3 step-5 ownership
/// TRANSFER — before this bridge dequeues the next frame.
///
/// Refusals are exactly one bounded denial through the UNCHANGED
/// [`emit_admission_denial`] (`DirectOnly`, NC2 — never fanned out to the
/// claimed origin's roster), and the fold emits nothing on refusal: a
/// forbidden opening has zero handler effects (no handler, no in-flight entry,
/// no sender, no flow semaphore, no grant emission).
#[allow(clippy::too_many_arguments)]
async fn admit_and_dispatch_protected_stream<F: ProtectedStreamFold>(
    mesh: &Arc<MeshNode>,
    cache: &RpcOriginNodeCache,
    inbound: &RpcInboundEvent,
    service: &str,
    tag: &str,
    metrics: &ServiceMetricsAtomic,
    reg: &crate::adapter::net::org_admission_gate::RegisteredRpcService,
    replay: &crate::adapter::net::behavior::org_admission_replay::AdmissionReplayGuard,
    registered_shape: crate::adapter::net::behavior::org_call::RpcCallShape,
    fold: &Arc<Mutex<F>>,
    // §7 — the bounded response drainer (the streaming impl's, §8a): denials
    // are ENQUEUED here rather than published inline, exactly as unary.
    resp_tx: &mpsc::Sender<RpcResponseJob>,
) {
    use crate::adapter::net::behavior::org_admission::CoarseAdmissionReason;

    let Some(meta) = bridge_origin_check(inbound, service, tag, metrics) else {
        return;
    };
    let from_node = inbound.from_node;
    let claimed_origin = meta.origin_hash;
    let call_id = meta.seq_or_ts;

    // Only the initial REQUEST is admitted; a CANCEL (or any control frame)
    // for an already-admitted call reaches the fold WITHOUT re-admission —
    // the fold keys it on the authenticated session peer + call id.
    // The head of a large one is only checked, to refuse it early.
    let head = meta.dispatch == DISPATCH_RPC_FRAGMENT;
    if meta.dispatch != DISPATCH_RPC_REQUEST && !head {
        if let Err(e) = fold.lock().drive_control_frame(inbound) {
            tracing::warn!(error = %e, "rpc serve_rpc_streaming: fold apply error");
        }
        return;
    }

    // E0.3 (the unary bridge's verbatim clause): resolve the DIRECT-session
    // caller AND bind the authenticated session entity's origin to the
    // wire-claimed origin. Loopback, an unpinned peer, and a pinned peer
    // whose origin != the claimed origin are all refused.
    let caller = match mesh.resolve_direct_caller(from_node, claimed_origin) {
        Ok(caller) => caller,
        Err(_) => {
            emit_admission_denial(
                mesh,
                resp_tx,
                service,
                claimed_origin,
                call_id,
                inbound,
                CoarseAdmissionReason::Denied,
            );
            return;
        }
    };

    // E1.2: the PROVIDER must itself hold the capability (`has_local_capability`
    // — the caller's authorization is the org proof, never the announcement
    // allow-list).
    if !crate::adapter::net::behavior::fold::capability_bridge::has_local_capability(
        mesh.capability_fold(),
        mesh.node_id(),
        tag,
    ) {
        emit_admission_denial(
            mesh,
            resp_tx,
            service,
            claimed_origin,
            call_id,
            inbound,
            CoarseAdmissionReason::Unavailable,
        );
        return;
    }

    // §32 — length guard (the unary bridge's verbatim clause).
    if inbound.payload.len() < RPC_FRAME_BODY_OFFSET {
        return;
    }

    // §3 (slices 1.4 + 1.5) — ONE exact-incarnation admission transaction
    // around the shape-aware verifier. §1.3: the streaming proof binds the
    // RECEIVING session's full Noise handshake hash — resolved here and
    // required to equal `proof.session_binding` at step 9b (a hand-built
    // session with `None` can never admit a protected stream).
    ingest_relayed_org_revocations(mesh, inbound).await;
    if head {
        precheck_protected_opening(
            mesh,
            inbound,
            call_id,
            &caller,
            tag,
            service,
            metrics,
            reg,
            registered_shape,
            resp_tx,
        );
        return;
    }
    let clock = crate::adapter::net::behavior::admission_clock::ClockSample::now();
    // WIRE-1: ONE atomic snapshot of the peer's live session. The record's
    // `(session_id, establishment)` must BOTH come from the exact
    // incarnation that carried the frame (`inbound.session_id` is that
    // incarnation — the mesh.rs ingress semantic), never one incarnation's
    // id fused with the live one's binding. And the opening must be
    // REFUSED while its carrying incarnation is no longer the peer's live
    // session: `org_registry_retire_session` runs at displacement time —
    // before a bridge-queued opening reaches this seam — so a record
    // created for a displaced incarnation matches no past or future retire
    // and leaks its quota charge. The staleness gate rides
    // `session_generation`: `None` arms the reserve seam's refusal, which
    // fires BEFORE any record exists (fixing only the binding source is
    // insufficient — a correct record created after its retire already ran
    // leaks identically).
    let carrying = mesh
        .peer_session_snapshot(from_node)
        .filter(|(live_session_id, _)| *live_session_id == inbound.session_id);
    let session = crate::adapter::net::cortex::rpc::SessionIdentity {
        peer: from_node,
        session_id: inbound.session_id,
        establishment: carrying.and_then(|(_, binding)| binding),
    };
    let session_binding = carrying.and_then(|(_, binding)| binding);
    // `Some(_)` = the carrying incarnation is the live one ("a live,
    // non-exhausted generation" — `SessionCurrentness`'s own generation is
    // not reachable from this module, finding F-S1.4-2, so `0` stands in
    // for it). `None` = stale carrying incarnation: the reserve seam's
    // stale-incarnation refusal must fire instead of admitting.
    let session_generation = carrying.map(|_| 0);
    let opening = admit_protected_opening(
        mesh,
        inbound,
        call_id,
        &caller,
        tag,
        reg,
        replay,
        clock,
        registered_shape,
        session_binding,
        session,
        session_generation,
    );
    match opening {
        Ok(ProtectedOpeningOutcome::Admitted {
            admitted,
            lease,
            credential_ends_ns,
        }) => {
            // Cache the authenticated response route (as the public accept
            // path does — the cached pair carries the record's receiving
            // `session_id` for the protected emitters), then hand the fold
            // the admitted REQUEST: the handler runs with
            // `RpcStreamingContext::org_admission = Some(..)` and the raw
            // proof header stripped (E1.6), under the §2.2 supervisor.
            cache_authenticated_response_destination(mesh, cache, inbound);
            // §2.1 — the admission's ONE `ClockSample` (freshness and
            // deadline translation read the same instant), the verified
            // credential ends (caller credentials + the provider authority
            // validity), and the Q1 defaults (`300 s` / `3600 s`). The
            // provider-configurable knob Q1 names is startup configuration;
            // a per-registration lifetime policy would be API-addition
            // territory (stated in the report, not added).
            let lifetime = crate::adapter::net::cortex::rpc::StreamCallLifetime {
                policy: crate::adapter::net::cortex::rpc::StreamLifetimePolicy::q1_defaults(),
                credential_ends_ns: &credential_ends_ns,
                clock,
            };
            if let Err(denied) =
                fold.lock()
                    .admit_opening(inbound, admitted, &lifetime, Some(lease))
            {
                tracing::warn!(
                    service = service,
                    reason = ?denied,
                    "rpc serve_rpc_streaming: fold refused the admitted opening",
                );
                // §3 step 5: the bridge owns exactly one bounded opening
                // refusal when routable (the fold emitted nothing).
                emit_admission_denial(
                    mesh,
                    resp_tx,
                    service,
                    claimed_origin,
                    call_id,
                    inbound,
                    denied.coarse(),
                );
            }
        }
        #[cfg(test)]
        Ok(ProtectedOpeningOutcome::EngineBypassed { admitted }) => {
            cache_authenticated_response_destination(mesh, cache, inbound);
            let lifetime = crate::adapter::net::cortex::rpc::StreamCallLifetime {
                policy: crate::adapter::net::cortex::rpc::StreamLifetimePolicy::q1_defaults(),
                credential_ends_ns: &[],
                clock,
            };
            if let Err(e) = fold
                .lock()
                .admit_opening(inbound, admitted, &lifetime, None)
            {
                tracing::warn!(reason = ?e, "rpc serve_rpc_streaming: fold apply error");
            }
        }
        Err(OpeningRefusal::Throttled) => {
            tracing::warn!(
                service = service,
                from_node = format!("{:#x}", from_node),
                "nrpc: org admission throttled — peer exhausted its failed-admission budget",
            );
            metrics
                .capability_denied_total
                .fetch_add(1, Ordering::Relaxed);
            emit_admission_denial(
                mesh,
                resp_tx,
                service,
                claimed_origin,
                call_id,
                inbound,
                CoarseAdmissionReason::Unavailable,
            );
        }
        Err(OpeningRefusal::Denied(denied)) => {
            // §6 — charge the failure, as the unary bridge does.
            if denied.counts_as_failed_admission() {
                mesh.admission_rate_limiter()
                    .on_failure(from_node, clock.monotonic);
            }
            tracing::warn!(service = service, reason = ?denied, "nrpc: org admission denied");
            emit_admission_denial(
                mesh,
                resp_tx,
                service,
                claimed_origin,
                call_id,
                inbound,
                denied.coarse(),
            );
        }
    }
}

/// Reject a relayed/untrusted flow-controlled upload REQUEST at admission —
/// BEFORE the fold, handler, or grant emitter runs (Kyra Gate-3). Only the
/// two flow-controlled serve bridges (client-streaming, duplex) call this;
/// unary and server-streaming public calls are unaffected.
///
/// A relayed frame arrives with a nonzero `from_node` (the relay's own
/// authenticated session) whose pinned origin does NOT equal the claimed
/// caller origin. A secure upload grant can only reach a directly
/// authenticated caller session — there is no end-to-end recipient
/// correlation to deliver it to the true caller through a relay — so rather
/// than admit the call and then silently lose its grants (partial execution
/// followed by an unexplained stall), the initial REQUEST is DROPPED: the
/// fold is not fed, a dedicated counter is bumped, and a structured warning
/// is logged. Nothing is reflected onto the untrusted claimed origin's
/// roster (contrast [`emit_capability_denial`], which unicasts a denial to
/// the authenticated peer — here there is no trusted peer to answer).
///
/// Returns `true` if the frame was rejected and the bridge must `continue`.
/// Only the initial REQUEST is classified/rejected; later frames for a call
/// that was never admitted are harmlessly ignored by the fold, so metering
/// stays per-call rather than per-frame.
fn reject_relayed_flow_controlled_request(
    mesh: &MeshNode,
    metrics: &ServiceMetricsAtomic,
    inbound: &RpcInboundEvent,
    service: &str,
    tag: &str,
) -> bool {
    let Some(meta) = (if inbound.payload.len() >= EVENT_META_SIZE {
        EventMeta::from_bytes(&inbound.payload[..EVENT_META_SIZE])
    } else {
        None
    }) else {
        return false;
    };
    // Classify (and reject) only the initial REQUEST; CHUNK / CANCEL / GRANT
    // control frames inherit the call the REQUEST already admitted-or-dropped.
    if meta.dispatch != DISPATCH_RPC_REQUEST {
        return false;
    }
    // Reject ONLY a REQUEST that actually enables upload flow control: without
    // a valid request-window header the fold creates no grant emitter (the
    // unbounded-upload fast path), so a relayed/unpinned caller needs no secure
    // grant and is admitted. Decode with the canonical decoder and use the SAME
    // predicate the fold uses (`parse_request_window_initial`) — no second
    // parser, identical "malformed header == absent" semantics. A too-short or
    // undecodable frame is left to the fold, which rejects it.
    if inbound.payload.len() < RPC_FRAME_BODY_OFFSET {
        return false;
    }
    let flow_controlled = matches!(
        RpcRequestPayload::decode(inbound.payload.slice(RPC_FRAME_BODY_OFFSET..)),
        Ok(request) if parse_request_window_initial(&request.headers).is_some()
    );
    if !flow_controlled {
        return false;
    }
    let authenticated_peer_origin = mesh
        .peer_entity_id(inbound.from_node)
        .map(|e| e.origin_hash());
    if RequestGrantRoute::RelayedOrUntrusted
        == classify_request_grant_route(
            inbound.from_node,
            inbound.origin_hash,
            authenticated_peer_origin,
        )
    {
        metrics
            .relayed_flow_controlled_rejected_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::warn!(
            service = service,
            tag = tag,
            from_node = format!("{:#x}", inbound.from_node),
            claimed_origin = format!("{:#x}", inbound.origin_hash),
            call_id = meta.seq_or_ts,
            "nrpc: rejecting relayed/untrusted flow-controlled upload before fold — \
             secure upload grants require a directly authenticated caller session; \
             relayed flow-controlled nRPC is unsupported until end-to-end recipient \
             correlation exists",
        );
        return true;
    }
    false
}

/// A response ready to publish, handed from a (synchronous) `serve_rpc`
/// emit closure to the per-service response drainer task. Replaces the
/// pre-§8a `tokio::spawn`-per-response: the emit closure builds the wire
/// payload (cheap, sync) and `try_send`s this job; one drain task does the
/// `.await` publish. The reply `ChannelName` is `Arc<str>` and `payload` is
/// `Bytes`, so the hand-off is a couple of moves — no copy, no per-response
/// task allocation/scheduling.
struct RpcResponseJob {
    caller_origin: u64,
    call_id: u64,
    /// R2-A: the incarnation that received the request this
    /// response answers. Enrollment promotion consumes the exact
    /// `(node, session, call)` reservation or nothing.
    session_id: u64,
    target_hint: Option<u64>,
    reply_channel: ChannelName,
    /// PERF_AUDIT §3.10 — cached
    /// `ChannelId::new(reply_channel).hash()`, populated by the
    /// emit closure's `reply_channel_cache` lookup. Pre-fix the
    /// drainer re-ran xxh3 over the channel name per response;
    /// the same `BoundedLru` now caches the triple so a
    /// cache hit is one Arc bump + two `u64` copies.
    reply_channel_hash: ChannelHash,
    /// PERF_AUDIT §3.10 — cached
    /// `MeshNode::publish_stream_id(&reply_channel_id)`.
    reply_stream_id: u64,
    payload: Bytes,
}

/// Cached triple `(ChannelName, ChannelHash, stream_id)` for the
/// per-caller reply channel. Stored in the per-`serve_rpc`
/// `BoundedLru` so each subsequent response to the same
/// caller is one Arc bump on the name + two `u64` copies — no
/// xxh3, no `publish_stream_id`.
///
/// Per PERF_AUDIT §3.10.
#[derive(Clone)]
struct CachedReplyChannel {
    name: ChannelName,
    hash: ChannelHash,
    stream_id: u64,
}

/// The reply channel of each caller of one served service: a response, or
/// each chunk of one, looks it up instead of formatting, validating and
/// hashing the name again.
struct ReplyChannels {
    service: String,
    /// The serve verb, for the log.
    verb: &'static str,
    /// Keyed by the wire-claimed `caller_origin`, so bounded: a flood of
    /// crafted origins must not grow memory, and a miss only rebuilds.
    by_caller: BoundedLru<u64, CachedReplyChannel>,
}

impl ReplyChannels {
    fn new(service: &str, verb: &'static str) -> Self {
        Self {
            service: service.to_string(),
            verb,
            by_caller: BoundedLru::new(),
        }
    }

    /// `None`, and a warning, when the service's name makes no valid channel.
    fn get(&self, caller_origin: u64) -> Option<CachedReplyChannel> {
        if let Some(cached) = self.by_caller.get(caller_origin) {
            return Some(cached);
        }
        let name = format!("{}.replies.{caller_origin:016x}", self.service);
        let name = match ChannelName::new(&name) {
            Ok(name) => name,
            Err(e) => {
                tracing::warn!(error = %e, channel = %name, verb = self.verb,
                    "rpc: invalid reply channel name");
                return None;
            }
        };
        let id = ChannelId::new(name.clone());
        let reply = CachedReplyChannel {
            hash: id.hash(),
            stream_id: MeshNode::publish_stream_id(&id),
            name,
        };
        self.by_caller.insert(caller_origin, reply.clone());
        Some(reply)
    }
}

/// `EventMeta ‖ response`, with room for [`prepare_response_to_caller`] to
/// insert the route without allocating again.
fn response_frame(server_origin: u64, call_id: u64, response: &RpcResponsePayload) -> Bytes {
    // Told to the caller here: nothing further down could send it.
    let too_large;
    let response = if response.body.len() > MAX_RPC_BODY_LEN {
        too_large = crate::adapter::net::cortex::rpc::large_response::error(
            "the response exceeds the 4 MiB limit",
        );
        &too_large
    } else {
        response
    };
    let meta = EventMeta::new(
        crate::adapter::net::cortex::DISPATCH_RPC_RESPONSE,
        0,
        server_origin,
        call_id,
        0,
    );
    let len = EVENT_META_SIZE + response.encoded_len();
    let mut frame = Vec::with_capacity(len + RPC_ROUTE_V1_SIZE);
    frame.extend_from_slice(&meta.to_bytes());
    response.encode_into(&mut frame);
    Bytes::from(frame)
}

// ============================================================================
// Streaming caller-side: RpcStream.
// ============================================================================

/// An open streaming RPC call. Implements `Stream<Item =
/// Result<Bytes, RpcError>>` — yields chunks as the server emits
/// them, terminates on a clean stream-end frame OR a non-`Ok`
/// status (which is yielded as the last `Err` item before the
/// stream closes).
///
/// Dropping the stream emits a CANCEL to the server (best-effort)
/// and discards the pending entry — any chunks the server emits
/// after the drop are silently discarded by the client fold.
pub struct RpcStream {
    mesh: Arc<MeshNode>,
    target_node_id: u64,
    request_channel: ChannelName,
    /// Cached `ChannelId::new(request_channel).hash()`. Pre-fix
    /// `spawn_grant_publish` re-ran xxh3 over the channel name on
    /// every auto/explicit grant — per PERF_AUDIT §3.10 the value
    /// is invariant for the stream's lifetime, so we cache it once
    /// at construction.
    request_channel_hash: ChannelHash,
    /// Cached `MeshNode::publish_stream_id(&request_channel_id)`.
    /// Same reasoning as `request_channel_hash`.
    request_stream_id: u64,
    self_origin: u64,
    call_id: u64,
    /// The call's deadline in Unix nanoseconds; 0 when it has none. Bounds
    /// a grant's wait for a full request-stream window.
    deadline_ns: u64,
    /// Ends the stream at the call's deadline on this side: the provider
    /// enforces it too, but may be unable to say so.
    expiry: Option<StreamExpiry>,
    inner: tokio::sync::mpsc::UnboundedReceiver<StreamItem>,
    /// Set true once we've yielded the terminal item (or an
    /// error). Subsequent polls return `None`.
    done: bool,
    /// `Some(_)` if this stream uses flow control (caller set
    /// `CallOptions::stream_window_initial`). Auto-grant
    /// accumulates 1 credit per delivered chunk and fires one
    /// batched `spawn_grant_publish` once the accumulator reaches
    /// `window / 2` (or 1 for tiny windows). Keeps the server's
    /// pump fed at roughly the configured rate without the per-
    /// chunk spawn-storm + AEAD-storm the pre-fix path produced.
    /// `None` → no flow control; `poll_next` does not emit grants.
    /// Per PERF_AUDIT_2026_06_10_FULL_CRATE.md §3.3.
    stream_window: Option<u32>,
    /// Auto-grant accumulator: chunks delivered since the last
    /// emitted grant. Flushed at the `window / 2` threshold (see
    /// the doc on [`Self::stream_window`]).
    grant_pending: u32,
    /// Observer-fire bookkeeping. Latched on terminal observation
    /// in `poll_next`; fired once from `Drop` so the Deck NRPC
    /// tab + every other `RpcObserver` consumer sees one event
    /// per streaming-response call.
    observer: StreamingObserverState,
    /// v3 cancel-watcher keep-alive (C-S1). Dropping this field
    /// (on stream Drop) resolves the matching watcher task's
    /// oneshot receiver with `Err`, telling the watcher to exit
    /// cleanly + release the registry entry. When the call was
    /// opened without `cancel_token`, this is a placeholder sender
    /// with no watcher behind it — drop has no observable effect.
    _cancel_keep_alive: StreamCancelKeepAlive,
}

impl RpcStream {
    /// Server-assigned `call_id`. Useful for trace correlation /
    /// custom logging at the call site.
    pub fn call_id(&self) -> u64 {
        self.call_id
    }

    /// Whether this stream is flow-controlled (caller set
    /// `CallOptions::stream_window_initial`). Useful for tests +
    /// diagnostics; user code typically doesn't need to inspect
    /// this.
    pub fn flow_controlled(&self) -> bool {
        self.stream_window.is_some()
    }

    /// Explicitly grant `amount` more credits to the server's
    /// pump. Spawns a fire-and-forget publish; doesn't await
    /// acknowledgement. **No-op when flow control was not enabled
    /// for this stream** — the server would silently drop the
    /// grant anyway, and emitting wire traffic with no purpose
    /// would just burn bandwidth.
    ///
    /// Auto-grant (1 credit per delivered chunk) covers the
    /// common case; use this for batched cadence (e.g. grant
    /// `window/2` after every `window/2` chunks consumed) when
    /// `auto_grant`-style amortization isn't enough.
    pub fn grant(&self, amount: u32) {
        self.grant_handle().grant(amount);
    }

    /// A cloneable handle that grants credits to this stream's server
    /// pump without borrowing the stream.
    ///
    /// For bindings that park a consumer inside the stream's `next()` while
    /// another thread grants: with the stream taken out for the await, a
    /// grant routed through the stream was dropped, and on a
    /// flow-controlled stream whose window was exhausted that stalled the
    /// call for good (SDK audit 2026-10-11).
    pub fn grant_handle(&self) -> RpcStreamGrant {
        RpcStreamGrant {
            mesh: Arc::clone(&self.mesh),
            target_node_id: self.target_node_id,
            request_channel_hash: self.request_channel_hash,
            request_stream_id: self.request_stream_id,
            self_origin: self.self_origin,
            call_id: self.call_id,
            deadline_ns: self.deadline_ns,
            flow_controlled: self.flow_controlled(),
        }
    }
}

/// Grants credits to one [`RpcStream`]'s server pump — see
/// [`RpcStream::grant_handle`]. Must be used inside a tokio runtime context
/// (the grant is a spawned fire-and-forget publish).
#[derive(Clone)]
pub struct RpcStreamGrant {
    mesh: Arc<MeshNode>,
    target_node_id: u64,
    request_channel_hash: ChannelHash,
    request_stream_id: u64,
    self_origin: u64,
    call_id: u64,
    /// The call's deadline in Unix nanoseconds; 0 when it has none. Bounds
    /// a grant's wait for a full request-stream window.
    deadline_ns: u64,
    flow_controlled: bool,
}

impl RpcStreamGrant {
    /// Grant `amount` more credits; a no-op when the stream is not flow
    /// controlled or `amount == 0` — exactly [`RpcStream::grant`].
    pub fn grant(&self, amount: u32) {
        if !self.flow_controlled || amount == 0 {
            return;
        }
        spawn_grant_publish(self.clone(), amount);
    }
}

/// PERF_AUDIT §3.3 — auto-grant coalescing decision for
/// [`RpcStream::poll_next`]. Accumulates one credit (the chunk
/// that was just delivered to the consumer) into `pending` and
/// returns `Some(amount)` when the accumulator reaches the flush
/// threshold of `window / 2` (clamped to ≥ 1 so a window of 1
/// degenerates to the pre-fix per-chunk cadence).
///
/// Liveness invariant (why no flush-on-drop / timer backstop is
/// needed): the credits left pending never exceed
/// `threshold - 1 < window`. The server starts with `window`
/// credits and `credits = window - (sent - delivered) - pending`,
/// so whenever the consumer has polled everything that was sent
/// (the only state in which it could block waiting on the server),
/// `credits = window - pending >= window - threshold + 1 >= 1` —
/// the server can always make progress. A consumer that stops
/// polling stalls the pump by design (that's flow control), and
/// the chunks already buffered in the stream's mpsc are enough to
/// carry `pending` across the threshold as soon as it resumes.
fn accumulate_auto_grant(pending: &mut u32, window: u32) -> Option<u32> {
    *pending = pending.saturating_add(1);
    let threshold = (window / 2).max(1);
    if *pending >= threshold {
        let amount = *pending;
        *pending = 0;
        Some(amount)
    } else {
        None
    }
}

/// Shared fire-and-forget GRANT-publish helper. Used by
/// [`RpcStream::grant`] (explicit) and the auto-grant in
/// [`RpcStream::poll_next`]. Same direct-unicast publish path as
/// [`spawn_cancel_publish`], just with a different dispatch byte
/// + a 4-byte u32 payload.
///
/// PERF_AUDIT §3.10 — takes `request_channel_hash` and
/// `request_stream_id` as pre-computed inputs (cached on
/// `RpcStream`) so the per-chunk grant path doesn't re-run
/// `ChannelId::new` + xxh3 on every call.
///
/// A grant refused as backpressure by a full request-stream window
/// (#1511) waits for the window and is sent again, with the upload path's
/// backoff ([`publish_upload_frame`]). Before, the refusal dropped it, and a
/// flow-controlled reply whose credit rode that grant stalled until its
/// deadline. A refusal sends nothing, so the retried grant credits once;
/// grants are additive, so their order does not matter. The wait ends when
/// the call ends (its pending entry is gone: terminal, cancel or handle
/// drop), at its deadline, or after [`RESPONSE_WINDOW_WAIT`] — and
/// nothing is sent after it ends.
fn spawn_grant_publish(grant: RpcStreamGrant, amount: u32) {
    tokio::spawn(async move {
        const BACKOFF_CAP: std::time::Duration = std::time::Duration::from_millis(32);
        let meta = EventMeta::new(
            DISPATCH_RPC_STREAM_GRANT,
            0,
            grant.self_origin,
            grant.call_id,
            0,
        );
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + RPC_ROUTE_V1_SIZE + 4);
        buf.extend_from_slice(&meta.to_bytes());
        encode_rpc_route(&mut buf, grant.request_channel_hash);
        buf.extend_from_slice(&encode_stream_grant(amount));
        let payload = Bytes::from(buf);
        let pending = grant.mesh.rpc_client_pending_arc();
        let give_up = tokio::time::Instant::now() + RESPONSE_WINDOW_WAIT;
        let mut pacer = RetryPacer::new(std::time::Duration::from_millis(1), BACKOFF_CAP);
        loop {
            match grant
                .mesh
                .publish_to_peer(
                    grant.target_node_id,
                    grant.request_channel_hash,
                    grant.request_stream_id,
                    /* reliable */ true,
                    std::slice::from_ref(&payload),
                )
                .await
            {
                Err(e) if super::mesh::is_publish_backpressure(&e) => {}
                // Sent, or a failure no wait can fix: best-effort as ever.
                _ => return,
            }
            let mut limit = BACKOFF_CAP;
            if let Some(left) = time_to_unix_deadline(grant.deadline_ns) {
                if left.is_zero() {
                    return;
                }
                limit = limit.min(left);
            }
            let now = tokio::time::Instant::now();
            if now >= give_up {
                tracing::debug!(
                    call_id = grant.call_id,
                    target_node = format!("{:#x}", grant.target_node_id),
                    "rpc STREAM_GRANT: request-stream window still full; grant dropped",
                );
                return;
            }
            pacer
                .pause(
                    || {
                        grant
                            .mesh
                            .watch_peer_stream(grant.target_node_id, grant.request_stream_id)
                    },
                    limit.min(give_up - now),
                )
                .await;
            // The call ended while the grant waited: it has no one to
            // credit, so nothing is sent.
            if !pending.is_pending(grant.call_id) {
                return;
            }
        }
    });
}

/// The error for a call the connection lost, `None` for any other terminal.
/// Not a `ServerError`: no server said this.
fn connection_lost(resp: &RpcResponsePayload) -> Option<RpcError> {
    crate::adapter::net::cortex::rpc::is_connection_lost(resp).then(|| {
        RpcError::Transport(AdapterError::Connection(
            String::from_utf8_lossy(&resp.body).into_owned(),
        ))
    })
}

/// SDK-1 — ONE deterministic classification per retirement cause at the
/// caller's terminal seams (the [`RpcStream`] / [`DuplexStream`] terminal
/// arms and client-streaming `finish`): a terminal carrying the core's
/// retirement codes classifies by CAUSE — `Timeout` (0x0003, the deadline)
/// → [`RpcError::Timeout`], `Cancelled` (0x0005: the caller's CANCEL) →
/// [`RpcError::Cancelled`] — and every other non-`Ok` status stays
/// [`RpcError::ServerError`] with its wire status and diagnostic verbatim
/// (a genuine remote error). Those codes are produced by
/// `stream_terminal_payload` and the deadline guards FROM the retirement
/// cause, so the mapping is total and deterministic on it, and the facade's
/// `map_rpc_error` surfaces the documented `Rpc(Timeout)` / `Rpc(Cancelled)`
/// without ever rewriting a `ServerError`.
fn classify_stream_terminal(resp: RpcResponsePayload, elapsed_ms: u64) -> RpcError {
    if let Some(lost) = connection_lost(&resp) {
        return lost;
    }
    match resp.status {
        RpcStatus::Timeout => RpcError::Timeout { elapsed_ms },
        RpcStatus::Cancelled => RpcError::Cancelled,
        status => {
            let message = String::from_utf8(resp.body.to_vec())
                .unwrap_or_else(|e| format!("<{} bytes of non-utf8 body>", e.into_bytes().len()));
            RpcError::ServerError {
                status: status.to_wire(),
                message,
                headers: resp.headers,
            }
        }
    }
}

/// A streaming call's own deadline timer.
type StreamExpiry = std::pin::Pin<Box<tokio::time::Sleep>>;

fn stream_expiry(deadline: Option<Instant>) -> Option<StreamExpiry> {
    deadline.map(|at| Box::pin(tokio::time::sleep_until(at.into())))
}

/// Ready once the deadline has passed; pending forever without one.
fn poll_expiry(
    expiry: &mut Option<StreamExpiry>,
    cx: &mut std::task::Context<'_>,
) -> std::task::Poll<()> {
    match expiry {
        Some(timer) => std::future::Future::poll(timer.as_mut(), cx),
        None => std::task::Poll::Pending,
    }
}

impl futures::Stream for RpcStream {
    type Item = Result<Bytes, RpcError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        match self.inner.poll_recv(cx) {
            std::task::Poll::Ready(Some(StreamItem::Chunk(body))) => {
                // Auto-grant: accumulate 1 credit per delivered
                // chunk and fire a batched `spawn_grant_publish`
                // only when the accumulator reaches `window / 2`
                // (or 1 for tiny windows). Per PERF_AUDIT §3.3 —
                // pre-fix this spawned one task + one reliable
                // AEAD packet per chunk, a spawn-storm + AEAD-
                // storm under bursting; the server side already
                // fixed the identical shape via
                // `build_request_grant_emitter` (§3.3 audit text).
                // Callers needing finer cadence still have
                // `RpcStream::grant` for explicit batches.
                if let Some(window) = self.stream_window {
                    let mut pending = self.grant_pending;
                    if let Some(amount) = accumulate_auto_grant(&mut pending, window) {
                        spawn_grant_publish(self.grant_handle(), amount);
                    }
                    self.grant_pending = pending;
                }
                self.observer.add_response_bytes(body.len() as u32);
                std::task::Poll::Ready(Some(Ok(body)))
            }
            std::task::Poll::Ready(Some(StreamItem::End)) => {
                self.done = true;
                self.observer.latch_ok();
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Ready(Some(StreamItem::Error(resp))) => {
                self.done = true;
                // SDK-1 — classify the terminal per retirement cause (the
                // one mapping shared with `DuplexStream` and CS `finish`):
                // a `Timeout`/`Cancelled` terminal is the documented
                // `RpcError::Timeout`/`Cancelled`, never a `ServerError`
                // dressed in the retirement code.
                let err = classify_stream_terminal(resp, self.observer.elapsed_ms());
                match &err {
                    RpcError::Timeout { .. } => self.observer.latch_timeout(),
                    // Unlatched fires the observer's `Canceled` class.
                    RpcError::Cancelled => {}
                    _ => self.observer.latch_error(err.to_string()),
                }
                std::task::Poll::Ready(Some(Err(err)))
            }
            std::task::Poll::Ready(None) => {
                self.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => {
                std::task::ready!(poll_expiry(&mut self.expiry, cx));
                self.done = true;
                self.observer.latch_timeout();
                std::task::Poll::Ready(Some(Err(RpcError::Timeout {
                    elapsed_ms: self.observer.elapsed_ms(),
                })))
            }
        }
    }
}

impl Drop for RpcStream {
    fn drop(&mut self) {
        // Best-effort CANCEL to the server. Spawn a task because
        // Drop can't be async; the publish happens off-thread.
        // Also clear our pending entry so any in-flight chunks
        // are dropped on arrival.
        self.mesh.rpc_client_pending_arc().cancel(self.call_id);
        spawn_cancel_publish(
            Arc::clone(&self.mesh),
            self.target_node_id,
            self.request_channel.clone(),
            self.self_origin,
            self.call_id,
        );
        // Fire the observer with the latched status (Ok / Error /
        // Canceled). Idempotent — only the first fire emits.
        self.observer.fire();
    }
}

// ============================================================================
// Phase C — caller-side client-streaming / duplex primitive.
// ============================================================================

/// Shared REQUEST_CHUNK-publish helper. Builds the wire frame and
/// fires through `publish_to_peer` direct-unicast (same routing
/// pattern as the initial REQUEST — caller knows the target).
/// PERF_AUDIT §3.10 — accepts pre-computed
/// `request_channel_hash` and `request_stream_id` (cached on
/// `ClientStreamCallRaw`) so the per-chunk client-stream send path
/// doesn't re-run `ChannelId::new` + xxh3 on every chunk.
///
/// A full request-stream window is waited out (see
/// [`publish_upload_frame`]).
#[allow(clippy::too_many_arguments)]
async fn publish_request_chunk(
    mesh: &Arc<MeshNode>,
    target: u64,
    request_channel_hash: ChannelHash,
    request_stream_id: u64,
    self_origin: u64,
    chunk: &RpcRequestChunkPayload,
    call: UploadCall<'_>,
) -> Result<UploadPublish, RpcError> {
    if chunk.body.len() > MAX_RPC_BODY_LEN {
        return Err(RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!(
                "a stream item of {} bytes exceeds the {MAX_RPC_BODY_LEN}-byte limit",
                chunk.body.len()
            ),
        });
    }
    let meta = EventMeta::new(DISPATCH_RPC_REQUEST_CHUNK, 0, self_origin, chunk.call_id, 0);
    let mut buf = Vec::with_capacity(EVENT_META_SIZE + RPC_ROUTE_V1_SIZE + chunk.encoded_len());
    buf.extend_from_slice(&meta.to_bytes());
    encode_rpc_route(&mut buf, request_channel_hash);
    chunk.encode_into(&mut buf);
    let payload = Bytes::from(buf);
    publish_upload_frame(
        mesh,
        target,
        request_channel_hash,
        request_stream_id,
        &payload,
        call,
    )
    .await
}

/// The call an upload frame belongs to, as far as waiting out a full
/// request-stream window needs it: what ends the wait.
#[derive(Clone, Copy)]
struct UploadCall<'a> {
    /// The call's terminal, as the upload half sees it. `None` for a call
    /// whose REQUEST is all it sends: it has none before that is sent.
    terminal: Option<&'a StreamSendTerminal>,
    /// The call's deadline in Unix nanoseconds; 0 when it has none.
    deadline_ns: u64,
    /// When the call started, for `RpcError::Timeout::elapsed_ms`.
    started: Instant,
}

/// How an upload frame's publish ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadPublish {
    /// The frame is on the wire.
    Sent,
    /// The call got its terminal while the frame waited for the window, so
    /// nothing was sent: the server's call is gone and the frame has no one
    /// to go to.
    CallEnded,
}

/// How long until `deadline_ns` (Unix nanoseconds) passes: `None` when the
/// call has no deadline, zero once it has passed.
fn time_to_unix_deadline(deadline_ns: u64) -> Option<std::time::Duration> {
    if deadline_ns == 0 {
        return None;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    Some(std::time::Duration::from_nanos(
        deadline_ns.saturating_sub(now),
    ))
}

/// Refuse a request that the codec cannot carry, before it is encoded: past a
/// limit the encoder truncates lengths, or panics in a debug build.
fn check_wire_bounds(req: &RpcRequestPayload) -> Result<(), RpcError> {
    req.validate_wire_bounds().map_err(|e| RpcError::Codec {
        direction: CodecDirection::Encode,
        message: e.to_string(),
    })
}

/// Publish one caller-to-server frame — the REQUEST of any call, or a
/// REQUEST_CHUNK or the REQUEST_END of a client-streaming or duplex one —
/// waiting out a full request-stream window instead of failing on it.
///
/// A reliable publish is refused as backpressure when the stream's
/// retransmit window or send credit is full (RPC-06, #1511): it used to
/// evict the oldest unacknowledged packet instead. The refusal sends
/// nothing, and the window refills as the server acknowledges, so the frame
/// is retried with the reply path's backoff
/// ([`publish_response_waiting`]) rather than handed to the caller as
/// a transport error mid-upload. Without the wait, an upload that outran the
/// server's acknowledgements — a thousand chunks on a loaded host — failed
/// on a window that was about to refill.
///
/// A frame larger than one packet is cut (`net_wire::rpc_fragment`), and each
/// packet waits like this on its own.
///
/// The wait ends when the frame is sent; when the call gets its terminal
/// ([`UploadPublish::CallEnded`], nothing sent); at the call's deadline
/// (`RpcError::Timeout`); or after [`RESPONSE_WINDOW_WAIT`], when the
/// backpressure is returned as it was. Any other failure is returned at
/// once. Nothing is held across the wait but the frame itself, so dropping
/// the future mid-wait sends nothing — the caller's credit permit, if any,
/// drops with it and is given back (RPC-03).
async fn publish_upload_frame(
    mesh: &MeshNode,
    target: u64,
    request_channel_hash: ChannelHash,
    request_stream_id: u64,
    payload: &Bytes,
    call: UploadCall<'_>,
) -> Result<UploadPublish, RpcError> {
    use net_wire::rpc_fragment;
    if !rpc_fragment::needs_split(payload) {
        return publish_upload_packet(
            mesh,
            target,
            request_channel_hash,
            request_stream_id,
            payload,
            None,
            call,
        )
        .await;
    }
    let pieces = rpc_fragment::split(payload.clone(), mesh.next_rpc_item()).map_err(|e| {
        RpcError::Codec {
            direction: CodecDirection::Encode,
            message: e.to_string(),
        }
    })?;
    // A successor session's provider never saw the start of this frame.
    let session = mesh
        .peer_session_id(target)
        .ok_or_else(|| RpcError::NoRoute {
            target,
            reason: "no session".into(),
        })?;
    for piece in &pieces {
        // Refused on its headers, for one.
        if call.terminal.is_some_and(|t| t.get().is_some()) {
            return Ok(UploadPublish::CallEnded);
        }
        let sent = publish_upload_packet(
            mesh,
            target,
            request_channel_hash,
            request_stream_id,
            piece,
            Some(session),
            call,
        )
        .await?;
        if sent == UploadPublish::CallEnded {
            return Ok(sent);
        }
    }
    Ok(UploadPublish::Sent)
}

/// One packet of [`publish_upload_frame`]. `session` binds a fragment to the
/// session that its frame began on.
async fn publish_upload_packet(
    mesh: &MeshNode,
    target: u64,
    request_channel_hash: ChannelHash,
    request_stream_id: u64,
    payload: &Bytes,
    session: Option<u64>,
    call: UploadCall<'_>,
) -> Result<UploadPublish, RpcError> {
    const BACKOFF_CAP: std::time::Duration = std::time::Duration::from_millis(32);
    let give_up = tokio::time::Instant::now() + RESPONSE_WINDOW_WAIT;
    let mut pacer = RetryPacer::new(std::time::Duration::from_millis(1), BACKOFF_CAP);
    loop {
        let events = std::slice::from_ref(payload);
        let published = match session {
            None => {
                mesh.publish_to_peer(
                    target,
                    request_channel_hash,
                    request_stream_id,
                    /* reliable */ true,
                    events,
                )
                .await
            }
            Some(session) => {
                match mesh
                    .try_publish_to_peer_bound(
                        target,
                        request_channel_hash,
                        request_stream_id,
                        /* reliable */ true,
                        events,
                        Some(session),
                    )
                    .await
                {
                    PeerPublishOutcome::Sent => Ok(()),
                    PeerPublishOutcome::SendFailed(e) => Err(e),
                    PeerPublishOutcome::NoSession => Err(AdapterError::Connection(
                        "the session ended while a large frame was being sent".into(),
                    )),
                }
            }
        };
        let refused = match published {
            Ok(()) => return Ok(UploadPublish::Sent),
            Err(e) if super::mesh::is_publish_backpressure(&e) => e,
            Err(e) => return Err(RpcError::Transport(e)),
        };
        if call.terminal.is_some_and(|t| t.get().is_some()) {
            return Ok(UploadPublish::CallEnded);
        }
        let mut limit = BACKOFF_CAP;
        if let Some(left) = time_to_unix_deadline(call.deadline_ns) {
            if left.is_zero() {
                return Err(RpcError::Timeout {
                    elapsed_ms: call.started.elapsed().as_millis() as u64,
                });
            }
            limit = limit.min(left);
        }
        let now = tokio::time::Instant::now();
        if now >= give_up {
            return Err(RpcError::Transport(refused));
        }
        pacer
            .pause(
                || mesh.watch_peer_stream(target, request_stream_id),
                limit.min(give_up - now),
            )
            .await;
    }
}

/// Why an upload `send` is refused once its call has a terminal (RPC-02).
/// A failure terminal is the call's own error, classified exactly as the
/// receive half classifies it; a SUCCESS terminal means the server finished
/// without reading the rest of the upload, so there is no call error to
/// return and retrying the send is a caller bug.
fn send_after_terminal_error(resp: &RpcResponsePayload, elapsed_ms: u64) -> RpcError {
    if resp.status.is_ok() {
        return RpcError::Codec {
            direction: CodecDirection::Encode,
            message: "send() called after the server completed the call".to_string(),
        };
    }
    classify_stream_terminal(resp.clone(), elapsed_ms)
}

/// A `send` whose frame waited for the window while the call got its
/// terminal ([`UploadPublish::CallEnded`]): refused with that terminal, as
/// [`acquire_send_credit`] refuses a send that arrives after it.
fn upload_call_ended(call: UploadCall<'_>) -> RpcError {
    let elapsed_ms = call.started.elapsed().as_millis() as u64;
    match call.terminal.and_then(|t| t.get()) {
        Some(resp) => send_after_terminal_error(resp, elapsed_ms),
        // `CallEnded` is reported only once the terminal is latched, and a
        // latch is never cleared.
        None => RpcError::Cancelled,
    }
}

/// The upload gate in front of every client-streaming / duplex `send`:
/// refuse a call that already has a terminal, then await one credit when the
/// call is flow-controlled — bounded by the call's terminal and its deadline
/// (RPC-02).
///
/// The returned permit is the caller's until its publish commits (RPC-03):
/// forget it then. Dropping it — a failed admission mint, a failed publish,
/// or the `send` future itself dropped mid-publish — gives the credit back,
/// because a credit the server never saw spent is one it never re-grants.
async fn acquire_send_credit(
    credit_sem: Option<&Arc<tokio::sync::Semaphore>>,
    terminal: &StreamSendTerminal,
    deadline_ns: u64,
    started: Instant,
) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, RpcError> {
    let elapsed_ms = || started.elapsed().as_millis() as u64;
    if let Some(resp) = terminal.get() {
        return Err(send_after_terminal_error(resp, elapsed_ms()));
    }
    let Some(sem) = credit_sem else {
        return Ok(None);
    };
    let acquire = Arc::clone(sem).acquire_owned();
    let acquired = if let Some(remaining) = time_to_unix_deadline(deadline_ns) {
        match tokio::time::timeout(remaining, acquire).await {
            Ok(acquired) => acquired,
            Err(_elapsed) => {
                return Err(RpcError::Timeout {
                    elapsed_ms: elapsed_ms(),
                })
            }
        }
    } else {
        acquire.await
    };
    // Closed by the grant pump once the call has its terminal, or by the
    // cancel watcher.
    let permit = acquired.map_err(|_| match terminal.get() {
        Some(resp) => send_after_terminal_error(resp, elapsed_ms()),
        None => RpcError::Cancelled,
    })?;
    // A grant may have landed just before the terminal: the call is over
    // all the same, and its credit is not this send's to spend.
    if let Some(resp) = terminal.get() {
        return Err(send_after_terminal_error(resp, elapsed_ms()));
    }
    Ok(Some(permit))
}

/// Pump REQUEST_GRANT credits into the upload semaphore until the call's
/// pending entry is gone — terminal, cancel or handle drop — then CLOSE it, so
/// a `send` parked on credit that can no longer arrive wakes (RPC-02).
fn spawn_request_grant_pump(
    sem: &Arc<tokio::sync::Semaphore>,
    mut grant_rx: tokio::sync::mpsc::UnboundedReceiver<u32>,
) -> JoinHandle<()> {
    let sem = Arc::clone(sem);
    tokio::spawn(async move {
        while let Some(credits) = grant_rx.recv().await {
            add_request_grant_credits(&sem, credits);
        }
        sem.close();
    })
}

/// Internal state of a [`ClientStreamCallRaw`]. The state machine
/// is small: open the call (initial REQUEST not yet sent), then
/// send N items (the first becomes the initial REQUEST, subsequent
/// become REQUEST_CHUNKs), then finish (terminal REQUEST_END
/// frame). After finish, no further sends are accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientStreamState {
    /// Pending entry registered, reply subscription ensured, but
    /// the initial REQUEST has NOT been published to the wire yet.
    /// First `send` flips this to `Sending`.
    JustOpened,
    /// Initial REQUEST has been published; subsequent sends ride
    /// as REQUEST_CHUNKs.
    Sending,
    /// `finish` has been called; the terminal REQUEST_END frame
    /// (or the initial REQUEST with FLAG_END for the degenerate
    /// zero-send path) has been published. The terminal RESPONSE
    /// has not necessarily arrived yet — that's awaited on the
    /// caller's terminal_rx.
    Finishing,
    /// Terminal RESPONSE has been delivered. Drop is a no-op.
    Done,
}

/// Caller-side handle for a client-streaming (or duplex Phase D)
/// RPC. Push N items via [`ClientStreamCallRaw::send`], then
/// [`ClientStreamCallRaw::finish`] to await the terminal RESPONSE.
///
/// **Lazy initial REQUEST.** The initial REQUEST is published on
/// the FIRST `send()` (or on `finish()` if the caller sends nothing
/// — that's the "zero-item upload" degenerate path that opens and
/// closes the call in one frame). Constructing the handle does
/// NOT yet emit any wire traffic beyond the reply-channel
/// subscription setup.
///
/// **Flow control.** When the caller set
/// [`CallOptions::request_window_initial`] to `Some(n)`, the
/// handle holds an `n`-permit `Semaphore` that gates `send`. The
/// server's [`DISPATCH_RPC_REQUEST_GRANT`] events refill the
/// semaphore. When `None`, `send` doesn't block (caller is on the
/// unbounded-credit fast path).
///
/// **Cancellation.** Dropping the handle BEFORE `finish` returns
/// `Ok` fires a best-effort CANCEL to the server and clears the
/// pending entry. Dropping after a successful `finish` is a no-op
/// (terminal RESPONSE already delivered + entry removed).
///
/// Bidi streaming plan (Phase C).
pub struct ClientStreamCallRaw {
    mesh: Arc<MeshNode>,
    target_node_id: u64,
    request_channel: ChannelName,
    /// PERF_AUDIT §3.10 — cached `ChannelId::new(request_channel).hash()`
    /// so per-chunk REQUEST_CHUNK publishes don't re-run xxh3.
    request_channel_hash: ChannelHash,
    /// PERF_AUDIT §3.10 — cached
    /// `MeshNode::publish_stream_id(&request_channel_id)`.
    request_stream_id: u64,
    self_origin: u64,
    call_id: u64,
    service: String,
    /// Header set queued for the initial REQUEST. Drained on the
    /// first publish (either `send` or `finish`).
    initial_headers: Vec<(String, Vec<u8>)>,
    /// Flag bits queued for the initial REQUEST. Always carries
    /// `FLAG_RPC_CLIENT_STREAMING_REQUEST`; may also carry
    /// `FLAG_RPC_PROPAGATE_TRACE` when the caller supplied a
    /// trace context.
    initial_flags: u16,
    /// C11 (slice 2.1): the LAZY-OPENING mint's intent. `Some` on a
    /// protected call: the client-streaming proof (kind 2) is signed over
    /// the FINALIZED initial REQUEST at the first `send`/`finish` — its
    /// body is the first chunk and the signed opening binds it (contract 2).
    /// `None` on a public call (no proof is minted). A `JustOpened` drop
    /// signs and sends nothing.
    org_proof_intent: Option<OrgProofIntent>,
    /// `deadline_ns` from `CallOptions::deadline`. Embedded in the
    /// initial REQUEST.
    deadline_ns: u64,
    /// Per-call semaphore for upload credits. `None` when the
    /// caller didn't opt into flow control (`request_window_initial`
    /// was `None` on the `CallOptions`).
    credit_sem: Option<Arc<tokio::sync::Semaphore>>,
    /// Background task that drains REQUEST_GRANT credits from the
    /// pending entry's grant mpsc into `credit_sem`. Aborted on
    /// Drop. `None` when flow control is off.
    grant_pump: Option<JoinHandle<()>>,
    /// The terminal as the upload half sees it — see [`StreamSendTerminal`].
    send_terminal: Arc<StreamSendTerminal>,
    /// Single-shot terminal-RESPONSE receiver. Taken by `finish`;
    /// after that `Drop` doesn't attempt to await again.
    terminal_rx: Option<tokio::sync::oneshot::Receiver<RpcResponsePayload>>,
    /// State machine. See [`ClientStreamState`].
    state: ClientStreamState,
    /// Wall-clock start (for `RpcReply::latency_ns` reporting).
    started: Instant,
    /// Observer-fire bookkeeping. Latched on terminal observation
    /// in `finish`; fired once from `Drop` so the Deck NRPC tab +
    /// every `RpcObserver` consumer sees one event per
    /// client-streaming call.
    observer: StreamingObserverState,
    /// v3 cancel-watcher keep-alive (C-S1). Dropping this field
    /// (on call Drop) tells the watcher task to exit cleanly and
    /// release the registry entry. See
    /// [`spawn_stream_cancel_watcher`] for the lifecycle.
    _cancel_keep_alive: StreamCancelKeepAlive,
}

impl ClientStreamCallRaw {
    /// Server-assigned `call_id`. Useful for trace correlation /
    /// custom logging.
    pub fn call_id(&self) -> u64 {
        self.call_id
    }

    /// Whether this call is flow-controlled (caller set
    /// `CallOptions::request_window_initial`).
    pub fn flow_controlled(&self) -> bool {
        self.credit_sem.is_some()
    }

    /// Push one body chunk to the server. Encodes as the initial
    /// REQUEST (first call) or as a REQUEST_CHUNK (subsequent
    /// calls). When flow control is opted into, awaits one credit
    /// before publishing.
    ///
    /// Returns `Err(RpcError::Codec)` if called after [`Self::finish`].
    ///
    /// Once the call has its terminal, `send` is refused with it — the
    /// server's error, or `RpcError::Codec` if the server completed the call
    /// successfully without reading further — and a `send` parked on credit
    /// wakes with it. The wait is also bounded by [`CallOptions::deadline`]
    /// (`RpcError::Timeout`). [`Self::finish`] still returns the terminal.
    ///
    /// A `send` that meets a full request-stream window — the transport's
    /// backpressure, separate from flow-control credit — waits for it to
    /// refill, under the same bounds, for at most 30 seconds.
    ///
    /// A failed `send` spends no credit, so it can be retried.
    pub async fn send(&mut self, body: Bytes) -> Result<(), RpcError> {
        match self.state {
            ClientStreamState::Finishing | ClientStreamState::Done => {
                return Err(RpcError::Codec {
                    direction: CodecDirection::Encode,
                    message: "send() called after finish()".to_string(),
                });
            }
            _ => {}
        }
        // Refused once the call has a terminal; gated on credit when flow
        // control is opted into.
        let permit = acquire_send_credit(
            self.credit_sem.as_ref(),
            &self.send_terminal,
            self.deadline_ns,
            self.started,
        )
        .await?;
        let body_len = body.len() as u32;
        match self.state {
            ClientStreamState::JustOpened => {
                // First send → initial REQUEST. C11 (slice 2.1): the LAZY
                // mint runs HERE, over the FINALIZED initial REQUEST — its
                // body IS this first chunk, so the signed opening binds the
                // first chunk (contract 2). The headers are cloned (not
                // taken) so a refused mint leaves the handle intact.
                let mut req = RpcRequestPayload {
                    service: self.service.clone(),
                    deadline_ns: self.deadline_ns,
                    flags: self.initial_flags,
                    headers: self.initial_headers.clone(),
                    body: body.clone(),
                };
                let relay = match self.org_proof_intent.as_ref() {
                    Some(intent) => attach_signed_admission(
                        &self.mesh,
                        self.target_node_id,
                        self.call_id,
                        intent,
                        &mut req,
                        RpcCallShape::ClientStreaming,
                    )?,
                    None => PendingRelay(None),
                };
                if self.publish_initial_request(&req).await? == UploadPublish::CallEnded {
                    return Err(upload_call_ended(self.upload_call()));
                }
                relay.sent(&self.mesh);
                self.initial_headers.clear();
                self.state = ClientStreamState::Sending;
            }
            ClientStreamState::Sending => {
                let chunk = RpcRequestChunkPayload {
                    call_id: self.call_id,
                    flags: 0,
                    headers: vec![],
                    body: body.clone(),
                };
                let published = publish_request_chunk(
                    &self.mesh,
                    self.target_node_id,
                    self.request_channel_hash,
                    self.request_stream_id,
                    self.self_origin,
                    &chunk,
                    self.upload_call(),
                )
                .await?;
                if published == UploadPublish::CallEnded {
                    return Err(upload_call_ended(self.upload_call()));
                }
            }
            ClientStreamState::Finishing | ClientStreamState::Done => unreachable!(),
        }
        // The publish committed: the credit is spent.
        if let Some(permit) = permit {
            permit.forget();
        }
        self.observer.add_request_bytes(body_len);
        Ok(())
    }

    /// Close the upload direction and await the server's terminal
    /// RESPONSE. Emits a REQUEST_CHUNK with `FLAG_RPC_REQUEST_END`
    /// (empty body) if the call has already published its initial
    /// REQUEST, or an initial REQUEST with both
    /// `FLAG_RPC_CLIENT_STREAMING_REQUEST` and
    /// `FLAG_RPC_REQUEST_END` set (the degenerate "zero-item
    /// upload" path) if nothing was sent.
    ///
    /// Consumes the handle — Drop after `finish` is a no-op.
    pub async fn finish(mut self) -> Result<RpcReply, RpcError> {
        match self.state {
            // Cancelled (or otherwise ended) before anything was sent: the
            // terminal is already here, so the call is never opened. Read
            // it below.
            ClientStreamState::JustOpened if self.send_terminal.get().is_some() => {}
            ClientStreamState::JustOpened => {
                // Zero-item degenerate path + C11 (slice 2.1): the LAZY mint
                // over the FINALIZED initial REQUEST (contract 2 — the signed
                // opening binds this opening request, empty body and all).
                let mut req = RpcRequestPayload {
                    service: self.service.clone(),
                    deadline_ns: self.deadline_ns,
                    flags: self.initial_flags | FLAG_RPC_REQUEST_END,
                    headers: std::mem::take(&mut self.initial_headers),
                    body: Bytes::new(),
                };
                let relay = match self.org_proof_intent.as_ref() {
                    Some(intent) => attach_signed_admission(
                        &self.mesh,
                        self.target_node_id,
                        self.call_id,
                        intent,
                        &mut req,
                        RpcCallShape::ClientStreaming,
                    )?,
                    None => PendingRelay(None),
                };
                // A terminal that lands while the opening waits for the
                // window ends the call unopened: read it below.
                let published = self
                    .publish_initial_request(&req)
                    .await
                    .inspect_err(|e| self.latch_upload_timeout(e))?;
                if published == UploadPublish::Sent {
                    relay.sent(&self.mesh);
                }
            }
            // The terminal is already here: the server's call is gone, so
            // there is no upload left to end. Read it below.
            ClientStreamState::Sending if self.send_terminal.get().is_some() => {}
            ClientStreamState::Sending => {
                let chunk = RpcRequestChunkPayload {
                    call_id: self.call_id,
                    flags: FLAG_RPC_REQUEST_END,
                    headers: vec![],
                    body: Bytes::new(),
                };
                // `CallEnded`: the terminal landed while the END waited for
                // the window. Read it below, as above.
                publish_request_chunk(
                    &self.mesh,
                    self.target_node_id,
                    self.request_channel_hash,
                    self.request_stream_id,
                    self.self_origin,
                    &chunk,
                    self.upload_call(),
                )
                .await
                .inspect_err(|e| self.latch_upload_timeout(e))?;
            }
            ClientStreamState::Finishing | ClientStreamState::Done => {
                return Err(RpcError::Codec {
                    direction: CodecDirection::Encode,
                    message: "finish() called twice".to_string(),
                });
            }
        }
        self.state = ClientStreamState::Finishing;
        let terminal_rx = self.terminal_rx.take().ok_or_else(|| {
            RpcError::Transport(AdapterError::Connection(
                "terminal receiver already consumed".into(),
            ))
        })?;
        // SDK-1 / SDK-2 — both `finish` shapes (deadline-armed and not)
        // resolve the terminal through ONE deterministic mapping per
        // retirement cause: a delivered terminal classifies below
        // (`Timeout` status → `RpcError::Timeout`, the typed local
        // cancellation or a remote `Cancelled` → `RpcError::Cancelled`,
        // anything else `ServerError` verbatim), a deadline expiry is
        // `RpcError::Timeout`, and a sender that dropped WITHOUT
        // delivering a terminal is the same genuine truncation in both
        // shapes. Pre-fix a token cancellation dropped the terminal
        // sender and raced these two shapes into the
        // `Transport("terminal sender dropped...")` misfile.
        const TERMINAL_TRUNCATED: &str = "terminal sender dropped before response arrived";
        let resp = if self.deadline_ns > 0 {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0);
            let remaining = self.deadline_ns.saturating_sub(now);
            match tokio::time::timeout(std::time::Duration::from_nanos(remaining), terminal_rx)
                .await
            {
                Ok(Ok(r)) => r,
                Ok(Err(_)) => {
                    self.observer.latch_error(TERMINAL_TRUNCATED);
                    return Err(RpcError::Transport(AdapterError::Connection(
                        TERMINAL_TRUNCATED.into(),
                    )));
                }
                Err(_elapsed) => {
                    let elapsed_ms = self.started.elapsed().as_millis() as u64;
                    self.observer.latch_timeout();
                    return Err(RpcError::Timeout { elapsed_ms });
                }
            }
        } else {
            match terminal_rx.await {
                Ok(r) => r,
                Err(_) => {
                    self.observer.latch_error(TERMINAL_TRUNCATED);
                    return Err(RpcError::Transport(AdapterError::Connection(
                        TERMINAL_TRUNCATED.into(),
                    )));
                }
            }
        };
        // SDK-2 follow-up: `Done` means "the server's call is done — the
        // Drop's wire CANCEL can be suppressed". A locally-synthesized
        // cancellation terminal (the caller's own `cancel(token)`) is NOT
        // that — consuming it must leave the Drop's CANCEL armed (the §2.2
        // retirement trigger the provider observes). See
        // `LOCAL_CANCEL_MARKER`.
        if !crate::adapter::net::cortex::rpc::is_local_cancellation(&resp) {
            self.state = ClientStreamState::Done;
        }
        self.observer.add_response_bytes(resp.body.len() as u32);
        if !resp.status.is_ok() {
            // SDK-1 — the per-cause classification, the same mapping the
            // SS/DX folds run on their terminal arms (one retirement
            // cause, one result, every shape). `Bytes::to_vec()` matches
            // the prior `resp.body.clone()` semantics (full copy of the
            // body for the error-formatting path); bulk-throughput
            // improvement lives on the decode side, not here.
            let err = classify_stream_terminal(resp, self.started.elapsed().as_millis() as u64);
            match &err {
                RpcError::Timeout { .. } => self.observer.latch_timeout(),
                // Unlatched fires the observer's `Canceled` class.
                RpcError::Cancelled => {}
                _ => self.observer.latch_error(err.to_string()),
            }
            return Err(err);
        }
        self.observer.latch_ok();
        let latency_ns = self.started.elapsed().as_nanos() as u64;
        Ok(RpcReply {
            body: resp.body,
            headers: resp.headers,
            latency_ns,
        })
    }

    /// What ends this call's upload-frame window wait.
    fn upload_call(&self) -> UploadCall<'_> {
        UploadCall {
            terminal: Some(&self.send_terminal),
            deadline_ns: self.deadline_ns,
            started: self.started,
        }
    }

    /// `finish`'s own deadline expiry latches the observer's timeout class;
    /// one met while its upload frame waited for the window does too.
    fn latch_upload_timeout(&self, err: &RpcError) {
        if matches!(err, RpcError::Timeout { .. }) {
            self.observer.latch_timeout();
        }
    }

    /// The initial REQUEST, waiting out a full window
    /// ([`publish_upload_frame`]).
    async fn publish_initial_request(
        &self,
        req: &RpcRequestPayload,
    ) -> Result<UploadPublish, RpcError> {
        check_wire_bounds(req)?;
        let meta = EventMeta::new(DISPATCH_RPC_REQUEST, 0, self.self_origin, self.call_id, 0);
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + RPC_ROUTE_V1_SIZE + req.encoded_len());
        buf.extend_from_slice(&meta.to_bytes());
        encode_rpc_route(&mut buf, self.request_channel_hash);
        req.encode_into(&mut buf);
        let payload = Bytes::from(buf);
        // PERF_AUDIT §3.10 — use the cached hash + stream_id from
        // construction; no per-publish `ChannelId::new` + xxh3.
        publish_upload_frame(
            &self.mesh,
            self.target_node_id,
            self.request_channel_hash,
            self.request_stream_id,
            &payload,
            self.upload_call(),
        )
        .await
    }
}

impl Drop for ClientStreamCallRaw {
    fn drop(&mut self) {
        if let Some(task) = self.grant_pump.take() {
            task.abort();
        }
        // Fire the observer with whatever status was latched
        // (Ok / Error / Timeout / Canceled). Idempotent — only
        // the first call emits.
        self.observer.fire();
        if matches!(self.state, ClientStreamState::Done) {
            // A server-issued terminal was observed (success or error) —
            // pending entry already gone, no CANCEL needed. A
            // locally-synthesized cancellation terminal leaves the state
            // non-`Done` so the CANCEL below still fires (SDK-2
            // follow-up).
            return;
        }
        self.mesh.rpc_client_pending_arc().cancel(self.call_id);
        // Only fire CANCEL on the wire if the server has actually
        // seen the initial REQUEST. A `JustOpened` Drop means we
        // never published anything; no need to CANCEL a call the
        // server doesn't know about.
        if !matches!(self.state, ClientStreamState::JustOpened) {
            spawn_cancel_publish(
                Arc::clone(&self.mesh),
                self.target_node_id,
                self.request_channel.clone(),
                self.self_origin,
                self.call_id,
            );
        }
    }
}

// ============================================================================
// Phase D — caller-side duplex primitive.
// ============================================================================

/// Shared state between a `DuplexSink` and its sibling
/// `DuplexStream`. Both halves hold an `Arc<DuplexInner>`; when
/// the refcount hits zero (i.e. both halves dropped) the Drop
/// fires CANCEL to the server unless the call was cleanly closed
/// (`clean_close = true`).
struct DuplexInner {
    mesh: Arc<MeshNode>,
    target_node_id: u64,
    request_channel: ChannelName,
    /// PERF_AUDIT §3.10 — cached channel-id hash + stream id so
    /// per-chunk publishes from the upload side don't re-run
    /// `ChannelId::new` + xxh3.
    request_channel_hash: ChannelHash,
    request_stream_id: u64,
    self_origin: u64,
    call_id: u64,
    /// The call's deadline in Unix nanoseconds; 0 when it has none. Bounds
    /// a response-credit grant's wait for a full request-stream window.
    deadline_ns: u64,
    /// Whether the initial REQUEST was successfully published.
    /// `false` means we never reached the wire — no CANCEL needed
    /// (server doesn't know about the call).
    initial_sent: std::sync::atomic::AtomicBool,
    /// Set true when the call closed on a SERVER-issued terminal —
    /// terminal RESPONSE (or terminal Error) was observed on the
    /// response stream. Suppresses CANCEL-on-drop. A locally-synthesized
    /// cancellation terminal does NOT set it (SDK-2 follow-up): the
    /// server's call is still live and the Drop's wire CANCEL is the
    /// §2.2 retirement trigger.
    clean_close: std::sync::atomic::AtomicBool,
    /// The terminal as the upload half sees it — see [`StreamSendTerminal`].
    send_terminal: Arc<StreamSendTerminal>,
    /// Observer-fire bookkeeping. Latched from the various
    /// terminal-observation sites (DuplexCall::next /
    /// DuplexStream::poll_next yielding End or Error); fired
    /// once on Drop. The DuplexCall / DuplexSink / DuplexStream
    /// each share access via the surrounding Arc<DuplexInner>.
    observer: StreamingObserverState,
    /// v3 cancel-watcher keep-alive (C-S1). Lives on
    /// `Arc<DuplexInner>` so it survives `into_split` — both
    /// halves of the duplex hold the same Arc, so the watcher
    /// task exits only when BOTH halves drop (matching the
    /// Drop-fires-CANCEL semantics above). Wrapped in `Option`
    /// for `mem::take`-style construction patterns; populated
    /// once at `call_duplex` time and never cleared.
    _cancel_keep_alive: Option<StreamCancelKeepAlive>,
}

impl Drop for DuplexInner {
    fn drop(&mut self) {
        self.mesh.rpc_client_pending_arc().cancel(self.call_id);
        // Fire the observer with the latched status (Ok / Error /
        // Canceled). Idempotent — only the first call emits.
        self.observer.fire();
        if self.clean_close.load(Ordering::SeqCst) {
            return;
        }
        if !self.initial_sent.load(Ordering::SeqCst) {
            return;
        }
        spawn_cancel_publish(
            Arc::clone(&self.mesh),
            self.target_node_id,
            self.request_channel.clone(),
            self.self_origin,
            self.call_id,
        );
    }
}

/// Send half of a duplex call. Push items via `send`; emit the
/// terminal REQUEST_END frame via `finish_sending`. After
/// `finish_sending` the upload side is closed but the sibling
/// `DuplexStream` continues yielding response chunks until the
/// server's terminal frame arrives.
///
/// Bidi streaming plan (Phase D).
pub struct DuplexSink {
    inner: Arc<DuplexInner>,
    service: String,
    initial_headers: Vec<(String, Vec<u8>)>,
    initial_flags: u16,
    /// C11 (slice 2.1): the LAZY-OPENING mint's intent — see
    /// [`ClientStreamCallRaw::org_proof_intent`]. The duplex proof (kind 3)
    /// is signed over the finalized initial REQUEST at the first
    /// `send`/`finish_sending`; `None` on a public call.
    org_proof_intent: Option<OrgProofIntent>,
    deadline_ns: u64,
    credit_sem: Option<Arc<tokio::sync::Semaphore>>,
    grant_pump: Option<JoinHandle<()>>,
    state: ClientStreamState,
}

impl DuplexSink {
    /// Push one body chunk to the server. Same semantics as
    /// [`ClientStreamCallRaw::send`].
    pub async fn send(&mut self, body: Bytes) -> Result<(), RpcError> {
        match self.state {
            ClientStreamState::Finishing | ClientStreamState::Done => {
                return Err(RpcError::Codec {
                    direction: CodecDirection::Encode,
                    message: "send() called after finish_sending()".to_string(),
                });
            }
            _ => {}
        }
        let permit = acquire_send_credit(
            self.credit_sem.as_ref(),
            &self.inner.send_terminal,
            self.deadline_ns,
            self.inner.observer.started,
        )
        .await?;
        let body_len = body.len() as u32;
        match self.state {
            ClientStreamState::JustOpened => {
                // First send → initial REQUEST. C11 (slice 2.1): the LAZY
                // mint runs HERE, over the FINALIZED initial REQUEST — its
                // body IS this first chunk, so the signed opening binds the
                // first chunk (contract 2). The headers are cloned (not
                // taken) so a refused mint leaves the handle intact.
                let mut req = RpcRequestPayload {
                    service: self.service.clone(),
                    deadline_ns: self.deadline_ns,
                    flags: self.initial_flags,
                    headers: self.initial_headers.clone(),
                    body: body.clone(),
                };
                let relay = match self.org_proof_intent.as_ref() {
                    Some(intent) => attach_signed_admission(
                        &self.inner.mesh,
                        self.inner.target_node_id,
                        self.inner.call_id,
                        intent,
                        &mut req,
                        RpcCallShape::Duplex,
                    )?,
                    None => PendingRelay(None),
                };
                if self.publish_initial_request(&req).await? == UploadPublish::CallEnded {
                    return Err(upload_call_ended(self.upload_call()));
                }
                relay.sent(&self.inner.mesh);
                self.initial_headers.clear();
                self.inner.initial_sent.store(true, Ordering::SeqCst);
                self.state = ClientStreamState::Sending;
            }
            ClientStreamState::Sending => {
                let chunk = RpcRequestChunkPayload {
                    call_id: self.inner.call_id,
                    flags: 0,
                    headers: vec![],
                    body: body.clone(),
                };
                let published = publish_request_chunk(
                    &self.inner.mesh,
                    self.inner.target_node_id,
                    self.inner.request_channel_hash,
                    self.inner.request_stream_id,
                    self.inner.self_origin,
                    &chunk,
                    self.upload_call(),
                )
                .await?;
                if published == UploadPublish::CallEnded {
                    return Err(upload_call_ended(self.upload_call()));
                }
            }
            ClientStreamState::Finishing | ClientStreamState::Done => unreachable!(),
        }
        // The publish committed: the credit is spent.
        if let Some(permit) = permit {
            permit.forget();
        }
        self.inner.observer.add_request_bytes(body_len);
        Ok(())
    }

    /// Close the upload direction. Emits the terminal REQUEST_END
    /// frame. The response stream continues until the server's
    /// terminal RESPONSE arrives (use the sibling `DuplexStream`).
    pub async fn finish_sending(mut self) -> Result<(), RpcError> {
        // The call already has its terminal: there is no upload left to end,
        // and a call that never opened must not be opened now. The receive
        // half reports the terminal.
        if self.inner.send_terminal.get().is_some()
            && !matches!(
                self.state,
                ClientStreamState::Finishing | ClientStreamState::Done
            )
        {
            self.state = ClientStreamState::Finishing;
            return Ok(());
        }
        match self.state {
            ClientStreamState::JustOpened => {
                // Zero-item degenerate path + C11 (slice 2.1): the LAZY mint
                // over the FINALIZED initial REQUEST (contract 2 — the signed
                // opening binds this opening request, empty body and all).
                let mut req = RpcRequestPayload {
                    service: self.service.clone(),
                    deadline_ns: self.deadline_ns,
                    flags: self.initial_flags | FLAG_RPC_REQUEST_END,
                    headers: std::mem::take(&mut self.initial_headers),
                    body: Bytes::new(),
                };
                let relay = match self.org_proof_intent.as_ref() {
                    Some(intent) => attach_signed_admission(
                        &self.inner.mesh,
                        self.inner.target_node_id,
                        self.inner.call_id,
                        intent,
                        &mut req,
                        RpcCallShape::Duplex,
                    )?,
                    None => PendingRelay(None),
                };
                // A terminal that lands while the opening waits for the
                // window ends the call unopened, as the check above does.
                if self.publish_initial_request(&req).await? == UploadPublish::Sent {
                    relay.sent(&self.inner.mesh);
                    self.inner.initial_sent.store(true, Ordering::SeqCst);
                }
            }
            ClientStreamState::Sending => {
                let chunk = RpcRequestChunkPayload {
                    call_id: self.inner.call_id,
                    flags: FLAG_RPC_REQUEST_END,
                    headers: vec![],
                    body: Bytes::new(),
                };
                // `CallEnded`: the terminal landed while the END waited for
                // the window, so there is no upload left to end — as above.
                publish_request_chunk(
                    &self.inner.mesh,
                    self.inner.target_node_id,
                    self.inner.request_channel_hash,
                    self.inner.request_stream_id,
                    self.inner.self_origin,
                    &chunk,
                    self.upload_call(),
                )
                .await?;
            }
            ClientStreamState::Finishing | ClientStreamState::Done => {
                return Err(RpcError::Codec {
                    direction: CodecDirection::Encode,
                    message: "finish_sending() called twice".to_string(),
                });
            }
        }
        self.state = ClientStreamState::Finishing;
        Ok(())
    }

    /// Server-assigned `call_id`. Same value on the sibling
    /// `DuplexStream`.
    pub fn call_id(&self) -> u64 {
        self.inner.call_id
    }

    /// Whether this call is flow-controlled on the upload side.
    pub fn flow_controlled(&self) -> bool {
        self.credit_sem.is_some()
    }

    /// What ends this call's upload-frame window wait.
    fn upload_call(&self) -> UploadCall<'_> {
        UploadCall {
            terminal: Some(&self.inner.send_terminal),
            deadline_ns: self.deadline_ns,
            started: self.inner.observer.started,
        }
    }

    /// The initial REQUEST, waiting out a full window
    /// ([`publish_upload_frame`]).
    async fn publish_initial_request(
        &self,
        req: &RpcRequestPayload,
    ) -> Result<UploadPublish, RpcError> {
        check_wire_bounds(req)?;
        let meta = EventMeta::new(
            DISPATCH_RPC_REQUEST,
            0,
            self.inner.self_origin,
            self.inner.call_id,
            0,
        );
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + RPC_ROUTE_V1_SIZE + req.encoded_len());
        buf.extend_from_slice(&meta.to_bytes());
        encode_rpc_route(&mut buf, self.inner.request_channel_hash);
        req.encode_into(&mut buf);
        let payload = Bytes::from(buf);
        // PERF_AUDIT §3.10 — cached hash + stream_id from the
        // inner `ClientStreamCallRaw`.
        publish_upload_frame(
            &self.inner.mesh,
            self.inner.target_node_id,
            self.inner.request_channel_hash,
            self.inner.request_stream_id,
            &payload,
            self.upload_call(),
        )
        .await
    }
}

impl Drop for DuplexSink {
    fn drop(&mut self) {
        if let Some(task) = self.grant_pump.take() {
            task.abort();
        }
        // The shared DuplexInner's Drop (when refcount hits 0)
        // does the CANCEL — nothing to do here beyond aborting
        // the grant pump.
    }
}

/// Receive half of a duplex call. Implements `futures::Stream`
/// yielding `Result<Bytes, RpcError>` per inbound RESPONSE chunk.
/// EOF on terminal Ok; one final `Err(RpcError::ServerError)` on
/// terminal non-Ok.
///
/// Bidi streaming plan (Phase D).
pub struct DuplexStream {
    inner: Arc<DuplexInner>,
    chunks_rx: tokio::sync::mpsc::UnboundedReceiver<StreamItem>,
    /// See [`RpcStream::expiry`].
    expiry: Option<StreamExpiry>,
    done: bool,
    /// The response window (`CallOptions::stream_window_initial`), or
    /// `None` when the response side is not flow-controlled. This half
    /// replenishes it as chunks are consumed, split or not.
    stream_window: Option<u32>,
    /// Consumed chunks not yet granted back — see [`accumulate_auto_grant`].
    grant_pending: u32,
}

impl DuplexStream {
    /// Server-assigned `call_id`. Same value on the sibling
    /// `DuplexSink`.
    pub fn call_id(&self) -> u64 {
        self.inner.call_id
    }
}

impl futures::Stream for DuplexStream {
    type Item = Result<Bytes, RpcError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        match self.chunks_rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(StreamItem::Chunk(body))) => {
                // Auto-grant, the same batched cadence as `RpcStream`:
                // pre-fix the duplex receive half never granted, so a
                // finite response window ran dry and stayed dry (RPC-01).
                if let Some(window) = self.stream_window {
                    if let Some(amount) = accumulate_auto_grant(&mut self.grant_pending, window) {
                        let inner = &self.inner;
                        spawn_grant_publish(
                            RpcStreamGrant {
                                mesh: Arc::clone(&inner.mesh),
                                target_node_id: inner.target_node_id,
                                request_channel_hash: inner.request_channel_hash,
                                request_stream_id: inner.request_stream_id,
                                self_origin: inner.self_origin,
                                call_id: inner.call_id,
                                deadline_ns: inner.deadline_ns,
                                flow_controlled: true,
                            },
                            amount,
                        );
                    }
                }
                self.inner.observer.add_response_bytes(body.len() as u32);
                std::task::Poll::Ready(Some(Ok(body)))
            }
            std::task::Poll::Ready(Some(StreamItem::End)) => {
                self.done = true;
                self.inner.clean_close.store(true, Ordering::SeqCst);
                self.inner.observer.latch_ok();
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Ready(Some(StreamItem::Error(resp))) => {
                self.done = true;
                // SDK-2 follow-up: only a SERVER-issued terminal means the
                // server's call is done and the Drop's wire CANCEL can be
                // suppressed. The locally-synthesized cancellation terminal
                // (the caller's own `cancel(token)`) leaves the server call
                // live — consuming it must NOT disarm the Drop's CANCEL (the
                // §2.2 retirement trigger the provider's request-input
                // fence rides).
                if !crate::adapter::net::cortex::rpc::is_local_cancellation(&resp) {
                    self.inner.clean_close.store(true, Ordering::SeqCst);
                }
                // SDK-1 — the one per-cause classification (shared with
                // `RpcStream` and CS `finish`): a `Timeout`/`Cancelled`
                // terminal is the documented `RpcError::Timeout`/
                // `Cancelled`, never a `ServerError` dressed in the
                // retirement code.
                let err = classify_stream_terminal(resp, self.inner.observer.elapsed_ms());
                match &err {
                    RpcError::Timeout { .. } => self.inner.observer.latch_timeout(),
                    // Unlatched fires the observer's `Canceled` class.
                    RpcError::Cancelled => {}
                    _ => self.inner.observer.latch_error(err.to_string()),
                }
                std::task::Poll::Ready(Some(Err(err)))
            }
            std::task::Poll::Ready(None) => {
                self.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => {
                std::task::ready!(poll_expiry(&mut self.expiry, cx));
                // `clean_close` stays false: the provider's call may be
                // running, and is owed the CANCEL that Drop sends.
                self.done = true;
                self.inner.observer.latch_timeout();
                std::task::Poll::Ready(Some(Err(RpcError::Timeout {
                    elapsed_ms: self.inner.observer.elapsed_ms(),
                })))
            }
        }
    }
}

/// Caller-side handle for a duplex RPC. Combines a `DuplexSink`
/// (upload) and `DuplexStream` (download). For application code
/// that wants to encode requests in one task and decode responses
/// in another, use [`Self::into_split`] to peel off the two halves.
///
/// Bidi streaming plan (Phase D).
pub struct DuplexCallRaw {
    sink: DuplexSink,
    stream: DuplexStream,
}

impl DuplexCallRaw {
    /// Server-assigned `call_id`.
    pub fn call_id(&self) -> u64 {
        self.sink.call_id()
    }

    /// Whether the upload side is flow-controlled.
    pub fn flow_controlled(&self) -> bool {
        self.sink.flow_controlled()
    }

    /// Push one body chunk to the server. Delegates to the inner
    /// `DuplexSink::send`.
    pub async fn send(&mut self, body: Bytes) -> Result<(), RpcError> {
        self.sink.send(body).await
    }

    /// Close the upload direction. Delegates to the inner
    /// `DuplexSink::finish_sending` but keeps the receive side
    /// alive so the caller can keep polling response chunks.
    ///
    /// NOTE: consumes the sink half but not the stream half.
    /// Internally, we replace `self.sink` with a no-op
    /// placeholder so subsequent send() / finish_sending()
    /// surface a clear error (`send() after finish_sending()`).
    pub async fn finish_sending(&mut self) -> Result<(), RpcError> {
        // Take the sink out by swapping in a placeholder whose
        // state is `Done` so subsequent sends error cleanly.
        let placeholder = DuplexSink {
            inner: Arc::clone(&self.sink.inner),
            service: String::new(),
            initial_headers: Vec::new(),
            initial_flags: 0,
            org_proof_intent: None,
            deadline_ns: 0,
            credit_sem: None,
            grant_pump: None,
            state: ClientStreamState::Done,
        };
        let sink = std::mem::replace(&mut self.sink, placeholder);
        sink.finish_sending().await
    }

    /// Pull the next response chunk. `None` on terminal Ok;
    /// `Some(Err)` then `None` on terminal non-Ok. Same shape as
    /// `futures::StreamExt::next`.
    pub async fn next(&mut self) -> Option<Result<Bytes, RpcError>> {
        use futures::StreamExt;
        self.stream.next().await
    }

    /// Split into independent send / receive halves. Both halves
    /// hold an `Arc<DuplexInner>`; CANCEL fires only when BOTH
    /// halves drop without a clean close.
    pub fn into_split(self) -> (DuplexSink, DuplexStream) {
        (self.sink, self.stream)
    }
}

impl futures::Stream for DuplexCallRaw {
    type Item = Result<Bytes, RpcError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::pin::Pin::new(&mut self.stream).poll_next(cx)
    }
}

// ============================================================================
// Unary call: CANCEL-on-drop guard.
// ============================================================================

/// RAII guard that fires CANCEL to the server if the unary call
/// future is dropped before a response arrives. Without this, a
/// `select!`-loser future (e.g. hedge runner-up) would leave the
/// server-side handler running to completion — wasting CPU on a
/// reply nobody will read.
///
/// The guard is built *after* the REQUEST has been successfully
/// published — if the publish fails, no guard is constructed and
/// no CANCEL is sent. On the success path the call function flips
/// `completed = true` so Drop becomes a no-op (the server already
/// finished and removed its in-flight entry).
struct UnaryCallGuard {
    pending: Arc<crate::adapter::net::cortex::RpcClientPending>,
    mesh: Arc<MeshNode>,
    target_node_id: u64,
    request_channel: ChannelName,
    self_origin: u64,
    call_id: u64,
    /// True after the call resolved Ok or got a definitive
    /// non-cancellable Err. Drop checks this — `false` fires
    /// CANCEL, `true` is a no-op (still removes the pending
    /// entry).
    completed: bool,
}

impl Drop for UnaryCallGuard {
    fn drop(&mut self) {
        self.pending.cancel(self.call_id);
        if !self.completed {
            spawn_cancel_publish(
                Arc::clone(&self.mesh),
                self.target_node_id,
                self.request_channel.clone(),
                self.self_origin,
                self.call_id,
            );
        }
    }
}

// ============================================================================
// Streaming/duplex observer-fire bookkeeping.
//
// The unary `MeshNode::call` fires `RpcObserver::on_call` at each
// terminal return path (see line ~2306). The streaming /
// client-streaming / duplex paths have multiple terminal points
// (poll_next sees End / Error; finish() returns; Drop without
// terminal observation). To avoid sprinkling `fire_rpc_observer_outbound`
// at every terminal site, each handle holds a
// `StreamingObserverState` that latches the terminal status on
// observation and fires exactly once on Drop. The Deck NRPC tab
// + every consumer of `RpcObserver` get one event per streaming
// / duplex call, same as for unary today.
// ============================================================================

/// Per-call observer-fire bookkeeping shared between the
/// streaming + client-streaming + duplex caller-side handles.
/// Latches terminal status on observation; `fire()` (called from
/// the handle's Drop) emits one `RpcCallEvent` with the latched
/// status (or `Canceled` if nothing latched — i.e. the handle
/// was dropped before observing its terminator).
///
/// Status discriminator:
///   0 = none latched (Drop → Canceled)
///   1 = Ok
///   2 = Error (message in `observer_msg`)
///   3 = Timeout
pub(crate) struct StreamingObserverState {
    mesh: Arc<MeshNode>,
    target_node_id: u64,
    service: String,
    started: Instant,
    request_bytes: AtomicU32,
    response_bytes: AtomicU32,
    observer_status: AtomicU8,
    observer_msg: parking_lot::Mutex<Option<String>>,
    fired: AtomicBool,
}

impl StreamingObserverState {
    pub(crate) fn new(
        mesh: Arc<MeshNode>,
        target_node_id: u64,
        service: impl Into<String>,
        request_bytes: u32,
    ) -> Self {
        Self {
            mesh,
            target_node_id,
            service: service.into(),
            started: Instant::now(),
            request_bytes: AtomicU32::new(request_bytes),
            response_bytes: AtomicU32::new(0),
            observer_status: AtomicU8::new(0),
            observer_msg: parking_lot::Mutex::new(None),
            fired: AtomicBool::new(false),
        }
    }

    pub(crate) fn add_request_bytes(&self, n: u32) {
        self.request_bytes.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn add_response_bytes(&self, n: u32) {
        self.response_bytes.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn latch_ok(&self) {
        self.observer_status.store(1, Ordering::Relaxed);
    }

    pub(crate) fn latch_error(&self, msg: impl Into<String>) {
        *self.observer_msg.lock() = Some(msg.into());
        self.observer_status.store(2, Ordering::Relaxed);
    }

    pub(crate) fn latch_timeout(&self) {
        self.observer_status.store(3, Ordering::Relaxed);
    }

    /// Wall-clock milliseconds since the call started — the typed
    /// `RpcError::Timeout`'s elapsed term at the terminal seams.
    pub(crate) fn elapsed_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    /// Fire the observer event. Idempotent — only the first call
    /// actually emits; subsequent are no-ops. Called from each
    /// streaming handle's Drop.
    pub(crate) fn fire(&self) {
        if self.fired.swap(true, Ordering::SeqCst) {
            return;
        }
        let status_code = self.observer_status.load(Ordering::Relaxed);
        let status = match status_code {
            1 => crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Ok,
            2 => {
                let msg = self.observer_msg.lock().clone().unwrap_or_default();
                crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Error(msg)
            }
            3 => crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Timeout,
            _ => crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Canceled,
        };
        self.mesh.fire_rpc_observer_outbound(
            self.target_node_id,
            &self.service,
            self.started.elapsed().as_millis() as u32,
            status,
            self.request_bytes.load(Ordering::Relaxed),
            self.response_bytes.load(Ordering::Relaxed),
        );
    }
}

/// Per-call cap on in-flight request-direction credits. Tokio's
/// `Semaphore::MAX_PERMITS` is `usize::MAX >> 3`; we cap the
/// caller-side accumulator at this value so a misbehaving server
/// can't make the caller hold an unbounded outstanding window.
/// 1M credits is already orders of magnitude beyond any sane
/// request burst — a caller sitting on 1M unconsumed credits is
/// either misconfigured or under attack.
const REQUEST_GRANT_PER_CALL_CAP: usize = 1_000_000;

/// Add `credits` to a caller-side request-direction credit
/// semaphore, capped so the accumulator never exceeds
/// [`REQUEST_GRANT_PER_CALL_CAP`]. Per-frame cap of `usize::MAX >> 4`
/// remains as a second line of defense against pathological frame
/// values.
fn add_request_grant_credits(sem: &tokio::sync::Semaphore, credits: u32) {
    if credits == 0 {
        return;
    }
    let current = sem.available_permits();
    let remaining = REQUEST_GRANT_PER_CALL_CAP.saturating_sub(current);
    let safe = (credits as usize).min(usize::MAX >> 4).min(remaining);
    if safe > 0 {
        sem.add_permits(safe);
    }
}

/// Build a coalescing REQUEST_GRANT emitter.
///
/// Naive emitters `tokio::spawn` one publish task per consumed
/// chunk, which becomes a spawn-storm + AEAD-storm under bursting.
/// This helper hands back an emitter that pushes `(caller_origin,
/// call_id, credits)` into an unbounded mpsc; a single dedicated
/// drainer task `try_recv`s the queue to drain whatever is
/// immediately available, coalesces credits per call_id, and
/// publishes ONE batched REQUEST_GRANT per call per drain cycle.
///
/// Lifecycle: the drainer task lives as long as any clone of the
/// returned emitter (mpsc sender count > 0). When the fold and all
/// in-flight handlers release the emitter, `rx.recv` returns `None`
/// and the drainer exits naturally.
/// R3-1 / Gate-3 routing policy for an upload REQUEST_GRANT. A grant is a
/// server→caller frame on the caller's reply channel, so it funnels through
/// the SAME session-scoped router as responses.
///
/// This runs ONLY for admitted flow-controlled calls: a REQUEST whose caller
/// session is relayed/untrusted is rejected at admission, BEFORE the fold or
/// this emitter runs (see [`reject_relayed_flow_controlled_request`] /
/// [`classify_request_grant_route`]). So here a nonzero `from_node` provably
/// names the caller's OWN AEAD-authenticated session
/// ([`RequestGrantRoute::TrustedDirect`]), never a relay — the false "nonzero
/// last hop ⟹ direct" invariant is ENFORCED upstream, not assumed here:
///
/// - a trusted direct route (`from_node != 0`) is `DirectOnly` to that
///   authenticated session — the grant is DROPPED, never roster-fanned to a
///   same-origin sibling, if the session vanished (the server fold binds
///   continuation frames to the original session anyway, so a sibling's
///   request semaphore must never be refilled by it);
/// - the loopback / test sentinel (`from_node == 0`,
///   [`RequestGrantRoute::Loopback`]) keeps the roster path so local/test
///   behavior is preserved.
fn request_grant_route(from_node: u64) -> (Option<u64>, ResponseRouteFallback) {
    if from_node != 0 {
        (Some(from_node), ResponseRouteFallback::DirectOnly)
    } else {
        (None, ResponseRouteFallback::RosterOnStaleDirect)
    }
}

/// One REQUEST_GRANT on its way to the caller's reply channel, as
/// [`build_request_grant_emitter`]'s drainer sends it — and, when a full
/// reply-stream window refuses it, as it waits for the window.
///
/// Before, the refusal (#1511) dropped the grant with a warning, and a
/// flow-controlled upload whose credit rode it stalled until its deadline. A
/// refusal sends nothing, so the retried grant credits once; grants are
/// additive, so their order does not matter.
struct RefusedRequestGrant {
    mesh: Arc<MeshNode>,
    from_node: u64,
    caller_origin: u64,
    call_id: u64,
    target_hint: Option<u64>,
    fallback: ResponseRouteFallback,
    reply_channel: ChannelName,
    reply_channel_hash: ChannelHash,
    reply_stream_id: u64,
    /// Set once the fold exists; see [`RequestCallLiveness`].
    live: Arc<std::sync::OnceLock<RequestCallLiveness>>,
    diag_tag: &'static str,
}

impl RefusedRequestGrant {
    async fn send(&self, prepared: &PreparedResponse) -> Result<(), AdapterError> {
        send_prepared_response(
            &self.mesh,
            self.caller_origin,
            0,
            self.target_hint,
            &self.reply_channel,
            self.reply_channel_hash,
            self.reply_stream_id,
            prepared,
            self.fallback,
        )
        .await
    }

    /// Whether the call is still in flight on the server. Unknown (the
    /// fold not yet wired) counts as live: the wait is bounded anyway.
    fn call_is_live(&self) -> bool {
        self.live
            .get()
            .is_none_or(|live| live(self.from_node, self.caller_origin, self.call_id))
    }

    fn report_unsent(&self, e: &AdapterError) {
        tracing::warn!(
            error = %e,
            caller_origin = format!("{:#x}", self.caller_origin),
            call_id = self.call_id,
            tag = self.diag_tag,
            "rpc grant drainer: REQUEST_GRANT publish failed");
    }

    /// Retry a refused grant with the reply path's backoff until it is
    /// sent, the call ends (nothing is sent after that), or
    /// [`RESPONSE_WINDOW_WAIT`] passes.
    async fn wait_out_window(self, prepared: PreparedResponse) {
        const BACKOFF_CAP: std::time::Duration = std::time::Duration::from_millis(32);
        let give_up = tokio::time::Instant::now() + RESPONSE_WINDOW_WAIT;
        let mut pacer = RetryPacer::new(std::time::Duration::from_millis(1), BACKOFF_CAP);
        loop {
            let now = tokio::time::Instant::now();
            if now >= give_up {
                self.report_unsent(&AdapterError::Connection(format!(
                    "reply-stream window still full after {RESPONSE_WINDOW_WAIT:?}"
                )));
                return;
            }
            pacer
                .pause(
                    || {
                        self.mesh
                            .watch_peer_stream(self.target_hint?, self.reply_stream_id)
                    },
                    give_up - now,
                )
                .await;
            if !self.call_is_live() {
                return;
            }
            match self.send(&prepared).await {
                Err(e) if super::mesh::is_publish_backpressure(&e) => {}
                Ok(()) => return,
                Err(e) => return self.report_unsent(&e),
            }
        }
    }
}

fn build_request_grant_emitter(
    mesh: Arc<MeshNode>,
    service: String,
    server_origin: u64,
    diag_tag: &'static str,
    live: Arc<std::sync::OnceLock<RequestCallLiveness>>,
) -> RpcRequestGrantEmitter {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(u64, u64, u64, u32)>();
    tokio::spawn(async move {
        while let Some(first) = rx.recv().await {
            // R3-1: coalesce by the FULL session-scoped call identity
            // `(from_node, caller_origin, call_id)`, never `(origin,
            // call_id)` alone — two authenticated sessions that share one
            // entity/origin and picked the same caller-chosen call_id no
            // longer collapse into one grant that would refill the wrong
            // call's upload semaphore.
            let mut summed: std::collections::HashMap<(u64, u64, u64), u32> =
                std::collections::HashMap::new();
            let (from_node, caller, call_id, credits) = first;
            summed.insert((from_node, caller, call_id), credits);
            // Coalesce anything immediately queued behind the first
            // wake. Bounded by what the substrate has produced so
            // far; doesn't add latency since `try_recv` returns
            // immediately when the queue is empty.
            while let Ok((from_node, caller, call_id, credits)) = rx.try_recv() {
                let entry = summed.entry((from_node, caller, call_id)).or_insert(0);
                *entry = entry.saturating_add(credits);
            }
            for ((from_node, caller, call_id), credits) in summed {
                let reply_channel_name = format!("{service}.replies.{caller:016x}");
                let reply_channel = match ChannelName::new(&reply_channel_name) {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            channel = %reply_channel_name,
                            tag = diag_tag,
                            "rpc grant drainer: invalid reply channel name");
                        continue;
                    }
                };
                let reply_channel_id = ChannelId::new(reply_channel.clone());
                let reply_channel_hash = reply_channel_id.hash();
                let reply_stream_id = MeshNode::publish_stream_id(&reply_channel_id);
                let meta = EventMeta::new(DISPATCH_RPC_REQUEST_GRANT, 0, server_origin, call_id, 0);
                // `meta ‖ grant`; `publish_response_to_caller` inserts the
                // RpcRouteV1 discriminator centrally (matches the response
                // path), so no manual `encode_rpc_route` here.
                let mut buf = Vec::with_capacity(EVENT_META_SIZE + 12);
                buf.extend_from_slice(&meta.to_bytes());
                buf.extend_from_slice(&encode_request_grant(call_id, credits));
                let (target_hint, fallback) = request_grant_route(from_node);
                let grant = RefusedRequestGrant {
                    mesh: Arc::clone(&mesh),
                    from_node,
                    caller_origin: caller,
                    call_id,
                    target_hint,
                    fallback,
                    reply_channel,
                    reply_channel_hash,
                    reply_stream_id,
                    live: Arc::clone(&live),
                    diag_tag,
                };
                let prepared = match prepare_response_to_caller(
                    &mesh,
                    caller,
                    call_id,
                    0,
                    target_hint,
                    &grant.reply_channel,
                    reply_channel_hash,
                    Bytes::from(buf),
                    fallback,
                ) {
                    Ok(prepared) => prepared,
                    Err(e) => {
                        grant.report_unsent(&e);
                        continue;
                    }
                };
                match grant.send(&prepared).await {
                    Ok(()) => {}
                    // A full reply-stream window: wait it out off the
                    // drainer, so one call's grant does not hold back the
                    // others'.
                    Err(e) if super::mesh::is_publish_backpressure(&e) => {
                        tokio::spawn(grant.wait_out_window(prepared));
                    }
                    Err(e) => grant.report_unsent(&e),
                }
            }
        }
    });
    Arc::new(move |from_node, caller_origin, call_id, credits| {
        // Send failure means the drainer has exited (all sender
        // clones dropped, then we somehow cloned a stale one).
        // Treat as a no-op — the call is tearing down anyway.
        let _ = tx.send((from_node, caller_origin, call_id, credits));
    })
}

/// Per-service map from a call `(caller origin_hash, call_id)` to the
/// AEAD-verified `from_node` of the session that delivered that
/// inbound REQUEST. Populated by the serve_rpc bridge tasks at
/// REQUEST-receipt time; consulted by [`publish_response_to_caller`]
/// to skip the roster fan-out on the response leg.
///
/// **Call-scoped** (AV-4 item 4): keying on `(origin, call_id)` rather
/// than `origin` alone means two authenticated sessions that share one
/// entity/origin (a caller reconnecting under a new NodeId, or the same
/// entity running on two nodes) route each response to the node that
/// actually issued THAT call, instead of clobbering one another's
/// destination. Entries are retired when the call's terminal RESPONSE
/// is emitted (which also covers the cancel / deadline / fold-rejection
/// paths, since each of those emits a terminal frame); bridge teardown
/// drops the whole cache with the registration.
///
/// Lives per `serve_rpc*` registration rather than mesh-wide because
/// the source-of-truth `MeshNode::origin_hash_to_node` is only safe
/// to populate from *signed* capability announcements — populating
/// it from unsigned wire `origin_hash` fields would let any session
/// peer pre-claim arbitrary origins. This map is bridge-local and
/// only used by the matching service's response emit, so a malicious
/// peer can at most misdirect responses for THEIR own request — they
/// already could.
///
/// **Bounded** ([`BoundedLru`]): the LRU caps the footprint under a
/// crafted-origin flood.
///
/// The insert is on the ACCEPT path only — `cache_authenticated_response_destination`
/// runs after the gate on both the public bridge
/// ([`MeshNode::bridge_preflight`]) and the protected one
/// ([`MeshNode::admit_and_dispatch_protected`]) — so a rejected caller
/// never occupies a slot. (This ordering was inverted relative to an
/// earlier revision of this comment, which described the insert as
/// preceding the gate.)
///
/// **What an eviction costs depends on the registration mode.** For a
/// legacy public service it is a response-path cache miss that falls back
/// to the roster — availability-neutral. For an org-protected service it
/// is a DROPPED response and a caller timeout, because those registrations
/// are [`ResponseRouteFallback::DirectOnly`] and must never roster-fan an
/// org-confidential body onto a permissive reply channel (see
/// [`ProtectedAdmission::response_route_fallback`]). Eviction is therefore
/// never a *confidentiality* event in either mode, but it is not free for
/// protected services — size this cap against their concurrency.
type RpcOriginNodeCache = Arc<BoundedLru<(u64, u64, u64), (u64, u64)>>;

/// Capacity bound for the per-`serve_rpc` caller-keyed caches
/// ([`RpcOriginNodeCache`] and the §8b reply-channel cache). Sized for the
/// legitimate active-caller working set of a single service; well past it the
/// LRU evicts cold origins rather than growing without limit under a
/// crafted-origin flood. Each entry is tiny (a `u64` and, for the reply
/// cache, an `Arc<str>` channel name), so the whole bound is a few hundred KB
/// per service.
const RPC_CALLER_CACHE_CAP: usize = 4096;

/// Non-zero form of [`RPC_CALLER_CACHE_CAP`], validated at compile time so
/// `BoundedLru::new` carries no runtime `unwrap`/`expect`. A zero cap
/// would fail the build here rather than panic at startup.
const RPC_CALLER_CACHE_CAP_NZ: std::num::NonZeroUsize =
    match std::num::NonZeroUsize::new(RPC_CALLER_CACHE_CAP) {
        Some(n) => n,
        None => panic!("RPC_CALLER_CACHE_CAP must be non-zero"),
    };

/// Thread-safe, bounded LRU. Backs both the call-scoped
/// [`RpcOriginNodeCache`] (keyed `(origin, call_id)`, AV-4 item 4) and
/// the §8b reply-channel cache (keyed `origin`). Wraps `lru::LruCache`
/// (which needs `&mut` even to read, to bump the entry to
/// most-recently-used) in a `parking_lot::Mutex`. The per-response lock
/// is uncontended in the common case — one fold drives a given service
/// — and is far cheaper than the `format!` + `ChannelName` allocation /
/// roster fan-out the caches exist to avoid.
///
/// Eviction is always *safe*, but not always free: for the reply-channel
/// cache a miss just recomputes the channel name, and for the
/// [`RpcOriginNodeCache`] a miss costs a roster fallback on public
/// services and a dropped response on protected ones. See that type's
/// docs.
struct BoundedLru<K, V>(Mutex<lru::LruCache<K, V>>);

impl<K: std::hash::Hash + Eq, V: Clone> BoundedLru<K, V> {
    fn new() -> Self {
        Self(Mutex::new(lru::LruCache::new(RPC_CALLER_CACHE_CAP_NZ)))
    }

    /// Look up `key`, promoting it to most-recently-used on a hit.
    fn get(&self, key: K) -> Option<V> {
        self.0.lock().get(&key).cloned()
    }

    /// Insert / refresh `key`, evicting the least-recently-used entry
    /// when at capacity.
    fn insert(&self, key: K, value: V) {
        self.0.lock().put(key, value);
    }

    /// Retire `key` (AV-4 item 4 lifecycle retirement). Idempotent —
    /// removing an absent key is a no-op.
    fn remove(&self, key: K) {
        self.0.lock().pop(&key);
    }
}

/// Direct-send a built RESPONSE (or streaming chunk) packet to the
/// caller's reply channel, bypassing the roster fan-out path
/// [`MeshNode::publish`] uses.
///
/// **Fast path:** when the bridge has cached the caller's
/// `from_node` (i.e. the server processed an inbound REQUEST from
/// this caller via an AEAD-authenticated session), or when the
/// caller's capability announcement has reached us, the response
/// rides `publish_to_peer` — one DashMap lookup instead of roster
/// lookup + ACL check + subnet filter + per-recipient `Vec<Bytes>`
/// allocation.
///
/// **Fallback:** when neither lookup resolves — pathological cases
/// like a test harness where the caller never announces and the
/// bridge cache is empty — fall back to [`MeshNode::publish`] via
/// the roster, matching the pre-T1.2 behavior verbatim.
/// PERF_AUDIT §3.10 — accepts pre-computed
/// `reply_channel_hash` and `reply_stream_id` so the per-response
/// path doesn't re-run `ChannelId::new` + xxh3 + `publish_stream_id`
/// on every send. The emit closure's `BoundedLru<u64, CachedReplyChannel>`
/// caches the triple per caller_origin.
/// Routing policy for a server→caller frame when the resolved direct
/// route has no live session at send time (R2-7).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ResponseRouteFallback {
    /// AV-5: a normal RESPONSE frame. An honest caller that reconnected
    /// under a new NodeId (its cached direct route went stale) is still
    /// reachable via its *signed* subscriber roster subscription, so a
    /// pre-send miss falls back to the roster fan-out rather than
    /// dropping the response.
    RosterOnStaleDirect,
    /// NC2 / R2-7: a capability denial (or any authenticated-only frame)
    /// is delivered ONLY to the AEAD-authenticated session peer named by
    /// the explicit `target_hint`. If that session is gone the frame is
    /// DROPPED — never resolved via the origin reverse-index and never
    /// fanned out to a (possibly forged) claimed origin's roster channel,
    /// which is exactly the reflection NC2 forbids.
    DirectOnly,
}

/// Is this RPC RESPONSE frame carrying an **Admitted**
/// `JoinOutcome`?
///
/// `Some(true)` admitted, `Some(false)` rejected, `None` when the
/// frame is not a readable enrollment outcome — which promotes
/// nothing, because an unreadable verdict is not an admission.
///
/// Reads the versioned wire form directly (`b"NMO1"` + tag) rather
/// than depending on the SDK type: the core cannot link the SDK,
/// and the encoding is a pinned, self-describing one.
#[cfg(feature = "webrtc")]
fn enrollment_outcome_is_admitted(frame: &Bytes) -> Option<bool> {
    /// `OUTCOME_MAGIC` from `sdk/src/enrollment.rs`.
    const OUTCOME_MAGIC: [u8; 4] = *b"NMO1";
    if frame.len() < RPC_FRAME_BODY_OFFSET {
        return None;
    }
    let payload = RpcResponsePayload::decode(frame.slice(RPC_FRAME_BODY_OFFSET..)).ok()?;
    let body = payload.body.as_ref();
    // **R6-A: parse structurally, exactly as `JoinOutcome::from_bytes`
    // does — magic, tag, the tag's own fields, and NO trailing bytes.**
    // A prefix test on `b"NMO1"` + one byte accepted a truncated
    // Admitted (magic + tag with no chain), an Admitted whose
    // length prefix overruns the body, and any payload that merely
    // begins with those five bytes. Anything this parser cannot
    // fully account for is not a readable verdict, and an
    // unreadable verdict promotes nothing.
    let mut rest = body.strip_prefix(&OUTCOME_MAGIC[..])?;
    let (&tag, after_tag) = rest.split_first()?;
    rest = after_tag;
    let admitted = match tag {
        // Admitted { chain: length-prefixed bytes }.
        0 => {
            rest = take_lp(rest)?;
            true
        }
        // Rejected { code: u16 LE, message: length-prefixed UTF-8 }.
        1 => {
            if rest.len() < 2 {
                return None;
            }
            rest = take_lp(&rest[2..])?;
            false
        }
        // An unknown tag is a version this anchor does not
        // understand. Refusing to promote is the safe reading.
        _ => return None,
    };
    // Trailing bytes mean this is not the outcome it claims to be.
    rest.is_empty().then_some(admitted)
}

/// The delegation-chain bytes of an Admitted enrollment outcome frame —
/// what [`enrollment_outcome_is_admitted`] skips. `None` for anything
/// else. Only called after that function returned `Some(true)`, so the
/// framing is already known sound.
#[cfg(feature = "webrtc")]
fn admitted_chain(frame: &Bytes) -> Option<Vec<u8>> {
    const OUTCOME_MAGIC: [u8; 4] = *b"NMO1";
    if frame.len() < RPC_FRAME_BODY_OFFSET {
        return None;
    }
    let payload = RpcResponsePayload::decode(frame.slice(RPC_FRAME_BODY_OFFSET..)).ok()?;
    let rest = payload
        .body
        .as_ref()
        .strip_prefix(&OUTCOME_MAGIC[..])?
        .strip_prefix(&[0u8][..])?;
    let (len, chain) = rest.split_at_checked(4)?;
    let len = u32::from_le_bytes(len.try_into().ok()?) as usize;
    chain.get(..len).map(<[u8]>::to_vec)
}

/// `reject::DENIED` from `sdk/src/enrollment.rs` — the code the SDK's
/// enrollment handlers already answer a full game with.
#[cfg(feature = "webrtc")]
const ENROLLMENT_REJECT_DENIED: u16 = 7;

/// `frame` (an RPC RESPONSE frame, route discriminator included) with its
/// body replaced by a `JoinOutcome::Rejected { code, message }` in the
/// pinned `b"NMO1"` wire form, status `Ok` — the shape an enrollment
/// handler's own refusal takes. `None` when `frame` is not a decodable
/// response.
#[cfg(feature = "webrtc")]
fn enrollment_refusal_frame(frame: &Bytes, code: u16, message: &str) -> Option<Bytes> {
    const OUTCOME_MAGIC: [u8; 4] = *b"NMO1";
    let head = frame.get(..RPC_FRAME_BODY_OFFSET)?;
    RpcResponsePayload::decode(frame.slice(RPC_FRAME_BODY_OFFSET..)).ok()?;
    let mut body = Vec::with_capacity(4 + 1 + 2 + 4 + message.len());
    body.extend_from_slice(&OUTCOME_MAGIC);
    body.push(1);
    body.extend_from_slice(&code.to_le_bytes());
    body.extend_from_slice(&u32::try_from(message.len()).ok()?.to_le_bytes());
    body.extend_from_slice(message.as_bytes());
    let response = RpcResponsePayload {
        status: RpcStatus::Ok,
        headers: Vec::new(),
        body: Bytes::from(body),
    };
    let mut out = Vec::with_capacity(head.len() + response.encoded_len());
    out.extend_from_slice(head);
    response.encode_into(&mut out);
    Some(Bytes::from(out))
}

/// Skip one `u32`-LE length-prefixed field, returning the remainder,
/// or `None` when the prefix is truncated or overruns the buffer.
/// Mirrors `Reader::take_lp` in `sdk/src/enrollment.rs`.
#[cfg(feature = "webrtc")]
fn take_lp(bytes: &[u8]) -> Option<&[u8]> {
    let (len, rest) = bytes.split_at_checked(4)?;
    let len = u32::from_le_bytes(len.try_into().ok()?) as usize;
    rest.get(len..)
}

/// How long a response waits for a full reply-stream send window to drain
/// before it is given up on. Generous: a caller that stops reading is
/// already paced by flow-control credit. Giving up on a streamed chunk ends
/// the call: the emitter reports the chunk unsent, the pump stops, and the
/// caller gets a `PumpFailed` terminal instead of a stream with a hole
/// (CODE_REVIEW_2026_10_28 AIB-3).
const RESPONSE_WINDOW_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// [`publish_response_to_caller`] that waits: when the reply stream's send
/// window is full, wait for it to refill and retry, instead of dropping the
/// frame.
///
/// The window is 64 KiB of bytes in flight, and it refills only as the
/// caller receives. A handler that out-produces the caller (or sends
/// chunks large enough that a few fill the window) used to lose every
/// chunk that met a full window — silently, mid-stream, with later
/// chunks still arriving
/// (`docs/internal/plans/APP_INTEGRATION_BLOCKERS_PLAN.md` Phase 3).
/// The pump emits one chunk at a time, so waiting here also keeps order.
///
/// The frame is prepared once ([`prepare_response_to_caller`]: bounding,
/// the route discriminator, enrollment bookkeeping) and only the send is
/// retried.
#[allow(clippy::too_many_arguments)]
async fn publish_response_waiting(
    mesh: &MeshNode,
    caller_origin: u64,
    call_id: u64,
    receiving_session_id: u64,
    target_hint: Option<u64>,
    reply_channel: &ChannelName,
    reply_channel_hash: ChannelHash,
    reply_stream_id: u64,
    payload: Bytes,
    fallback: ResponseRouteFallback,
) -> Result<(), AdapterError> {
    let prepared = prepare_response_to_caller(
        mesh,
        caller_origin,
        call_id,
        receiving_session_id,
        target_hint,
        reply_channel,
        reply_channel_hash,
        payload,
        fallback,
    )?;
    send_prepared_waiting(
        mesh,
        caller_origin,
        receiving_session_id,
        target_hint,
        reply_channel,
        reply_channel_hash,
        reply_stream_id,
        &prepared,
        fallback,
        tokio::time::Instant::now() + RESPONSE_WINDOW_WAIT,
    )
    .await
}

/// [`send_prepared_response`], retried while the reply stream's window is
/// full, until `deadline`. The route is resolved again each time, so a
/// session replaced mid-wait is picked up (CODE_REVIEW_2026_10_28 AIB-10).
#[allow(clippy::too_many_arguments)]
async fn send_prepared_waiting(
    mesh: &MeshNode,
    caller_origin: u64,
    receiving_session_id: u64,
    target_hint: Option<u64>,
    reply_channel: &ChannelName,
    reply_channel_hash: ChannelHash,
    reply_stream_id: u64,
    prepared: &PreparedResponse,
    fallback: ResponseRouteFallback,
    mut deadline: tokio::time::Instant,
) -> Result<(), AdapterError> {
    let mut sent = prepared.sent.load(Ordering::Relaxed);
    const BACKOFF_CAP: std::time::Duration = std::time::Duration::from_millis(32);
    let mut pacer = RetryPacer::new(std::time::Duration::from_millis(1), BACKOFF_CAP);
    loop {
        let result = send_prepared_response(
            mesh,
            caller_origin,
            receiving_session_id,
            target_hint,
            reply_channel,
            reply_channel_hash,
            reply_stream_id,
            prepared,
            fallback,
        )
        .await;
        // The wait is for each packet of a large response, not all of it.
        let now_sent = prepared.sent.load(Ordering::Relaxed);
        if now_sent != sent {
            sent = now_sent;
            deadline = tokio::time::Instant::now() + RESPONSE_WINDOW_WAIT;
        }
        match result {
            Err(e)
                if super::mesh::is_publish_backpressure(&e)
                    && tokio::time::Instant::now() < deadline
                    && !mesh.is_shutdown() =>
            {
                pacer
                    .pause(
                        || mesh.watch_peer_stream(target_hint?, reply_stream_id),
                        BACKOFF_CAP,
                    )
                    .await;
            }
            result => return result,
        }
    }
}

/// The most responses of one service that may wait for a full reply window,
/// in total and for one caller. At one packet each this is up to about 32 MiB
/// and 8 MiB; larger ones are counted by `MeshNode::hold_large_response` too.
const MAX_WAITING_RESPONSES: usize = 4096;
const MAX_WAITING_RESPONSES_PER_CALLER: usize = 1024;

/// Responses waiting for their reply stream's window, oldest first. One per
/// stream is being sent; the rest of that stream waits behind it, since one
/// window serves them all.
struct WaitingResponses<K, T> {
    queues: std::collections::HashMap<K, std::collections::VecDeque<T>>,
    waiting: usize,
}

impl<K: Eq + std::hash::Hash, T> WaitingResponses<K, T> {
    fn new() -> Self {
        Self {
            queues: std::collections::HashMap::new(),
            waiting: 0,
        }
    }

    /// Whether a response on `stream` is being sent, so that another has to
    /// wait its turn.
    fn is_busy(&self, stream: &K) -> bool {
        self.queues.contains_key(stream)
    }

    /// Add a response that met a full window on `stream`. `Ok(Some(_))`
    /// hands it back to be sent: nothing on this stream was. `Err` hands it
    /// back because too many wait already.
    fn push(&mut self, stream: K, response: T) -> Result<Option<T>, T> {
        use std::collections::hash_map::Entry;
        if self.waiting >= MAX_WAITING_RESPONSES {
            return Err(response);
        }
        match self.queues.entry(stream) {
            Entry::Vacant(entry) => {
                entry.insert(std::collections::VecDeque::new());
                self.waiting += 1;
                Ok(Some(response))
            }
            Entry::Occupied(mut entry) => {
                // The one being sent is not in the queue.
                if entry.get().len() + 1 >= MAX_WAITING_RESPONSES_PER_CALLER {
                    return Err(response);
                }
                entry.get_mut().push_back(response);
                self.waiting += 1;
                Ok(None)
            }
        }
    }

    /// The response being sent on `stream` is done with: the next one.
    fn next(&mut self, stream: &K) -> Option<T> {
        self.waiting = self.waiting.saturating_sub(1);
        let next = self.queues.get_mut(stream)?.pop_front();
        if next.is_none() {
            self.queues.remove(stream);
        }
        next
    }
}

/// A response that met a full window.
struct WaitingResponse {
    job: RpcResponseJob,
    prepared: PreparedResponse,
    deadline: tokio::time::Instant,
    /// Room for a large response.
    _held: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// The per-service response drainer (§8a): publish each job of `jobs` to its
/// caller, until every sender is gone and nothing waits. `shape` names the
/// registration in logs.
///
/// A response that meets a full reply window waits for it
/// ([`RESPONSE_WINDOW_WAIT`]) and does not hold up the others: it used to be
/// dropped with a warning, and the caller found out at its deadline. The
/// window is 64 KiB, so nine full-packet replies finishing together were
/// enough.
///
/// Every outcome but `Ok` is logged here and nowhere else. `Ok` is `Sent` at
/// the transport seam, not endpoint receipt; it also covers a `DirectOnly`
/// frame whose peer session was gone, which the route layer logs. A failed
/// send is never retried on the roster.
async fn drain_responses(
    mesh: Arc<MeshNode>,
    mut jobs: mpsc::Receiver<RpcResponseJob>,
    fallback: ResponseRouteFallback,
    shape: &'static str,
) {
    use futures::stream::{FuturesUnordered, StreamExt};
    let failed = |job: &RpcResponseJob, error: &dyn std::fmt::Display| {
        tracing::warn!(
            %error,
            caller_origin = format!("{:#x}", job.caller_origin),
            call_id = job.call_id,
            session_id = job.session_id,
            shape,
            "rpc response drainer: response publish failed"
        );
    };
    let send_waiting = |response: WaitingResponse| {
        let mesh = &mesh;
        async move {
            let WaitingResponse {
                job,
                prepared,
                deadline,
                _held,
            } = &response;
            let result = send_prepared_waiting(
                mesh,
                job.caller_origin,
                job.session_id,
                job.target_hint,
                &job.reply_channel,
                job.reply_channel_hash,
                job.reply_stream_id,
                prepared,
                fallback,
                *deadline,
            )
            .await;
            (response.job, result)
        }
    };
    // The same origin can be on two sessions, each with its own window.
    let stream_of = |job: &RpcResponseJob| (job.target_hint, job.reply_stream_id);

    let mut waiting = WaitingResponses::new();
    let mut sending = FuturesUnordered::new();
    let mut open = true;
    while open || !sending.is_empty() {
        tokio::select! {
            job = jobs.recv(), if open => {
                let Some(mut job) = job else {
                    open = false;
                    continue;
                };
                let mut held = None;
                if net_wire::rpc_fragment::needs_split(&job.payload) {
                    held = mesh.hold_large_response(job.payload.len());
                    if held.is_none() {
                        let mut refusal =
                            crate::adapter::net::cortex::rpc::large_response::error(
                                "sender capacity exhausted; nothing was sent",
                            );
                        refusal.status = RpcStatus::Backpressure;
                        job.payload =
                            response_frame(mesh.identity_origin_hash(), job.call_id, &refusal);
                    }
                }
                let prepared = match prepare_response_to_caller(
                    &mesh,
                    job.caller_origin,
                    job.call_id,
                    job.session_id,
                    job.target_hint,
                    &job.reply_channel,
                    job.reply_channel_hash,
                    std::mem::take(&mut job.payload),
                    fallback,
                ) {
                    Ok(prepared) => prepared,
                    Err(e) => {
                        failed(&job, &e);
                        continue;
                    }
                };
                let stream = stream_of(&job);
                // A large one waits for its window as it goes, so it is not
                // sent from here, where it would hold up the others.
                if !prepared.is_large() && !waiting.is_busy(&stream) {
                    match send_prepared_response(
                        &mesh,
                        job.caller_origin,
                        job.session_id,
                        job.target_hint,
                        &job.reply_channel,
                        job.reply_channel_hash,
                        job.reply_stream_id,
                        &prepared,
                        fallback,
                    )
                    .await
                    {
                        Ok(()) => continue,
                        Err(e) if super::mesh::is_publish_backpressure(&e) => {}
                        Err(e) => {
                            failed(&job, &e);
                            continue;
                        }
                    }
                }
                let response = WaitingResponse {
                    job,
                    prepared,
                    deadline: tokio::time::Instant::now() + RESPONSE_WINDOW_WAIT,
                    _held: held,
                };
                match waiting.push(stream, response) {
                    Ok(Some(response)) => sending.push(send_waiting(response)),
                    Ok(None) => {}
                    Err(response) => failed(
                        &response.job,
                        &"too many responses wait for a full reply window",
                    ),
                }
            }
            Some((job, result)) = sending.next(), if !sending.is_empty() => {
                if let Err(e) = result {
                    failed(&job, &e);
                }
                if let Some(response) = waiting.next(&stream_of(&job)) {
                    sending.push(send_waiting(response));
                }
            }
        }
    }
}

// The reply-channel triple (`reply_channel`, `reply_channel_hash`,
// `reply_stream_id`) is deliberately passed pre-split rather than bundled:
// PERF_AUDIT §3.10 computes and caches the hash + stream_id per caller so
// the emit hot path never re-derives them, and every call site already
// holds the three values separately. Adding the R2-7 `fallback` policy
// pushes this focused internal helper to 8 args — the same accepted
// tradeoff the crate makes in ~24 other places.
#[allow(clippy::too_many_arguments)]
async fn publish_response_to_caller(
    mesh: &MeshNode,
    caller_origin: u64,
    call_id: u64,
    receiving_session_id: u64,
    target_hint: Option<u64>,
    reply_channel: &ChannelName,
    reply_channel_hash: ChannelHash,
    reply_stream_id: u64,
    payload: Bytes,
    fallback: ResponseRouteFallback,
) -> Result<(), AdapterError> {
    let prepared = prepare_response_to_caller(
        mesh,
        caller_origin,
        call_id,
        receiving_session_id,
        target_hint,
        reply_channel,
        reply_channel_hash,
        payload,
        fallback,
    )?;
    send_prepared_response(
        mesh,
        caller_origin,
        receiving_session_id,
        target_hint,
        reply_channel,
        reply_channel_hash,
        reply_stream_id,
        &prepared,
        fallback,
    )
    .await
}

/// A server->caller frame made ready to send: the RpcRouteV1 discriminator
/// inserted, its enrollment side effects applied, and cut if it is larger than
/// one packet. Built once per frame; [`send_prepared_response`] may then be
/// retried without redoing any of that, and goes on where it stopped.
struct PreparedResponse {
    /// The frame, when it fits one packet.
    payload: Bytes,
    /// Its packets, when it does not. These are session-bound and never
    /// roster-routed.
    pieces: Vec<Bytes>,
    /// How many packets have been sent.
    sent: std::sync::atomic::AtomicUsize,
}

impl PreparedResponse {
    fn is_large(&self) -> bool {
        !self.pieces.is_empty()
    }

    /// The next packet to send.
    fn next(&self) -> Option<&Bytes> {
        match self.sent.load(Ordering::Relaxed) {
            0 if self.pieces.is_empty() => Some(&self.payload),
            sent => self.pieces.get(sent),
        }
    }
}

/// Where a response to `caller_origin` goes. A `DirectOnly` frame trusts
/// ONLY the explicit `target_hint` (the AEAD-authenticated session peer):
/// it must never resolve a destination through the origin reverse-index,
/// which could point at a different node claiming this origin (NC2). A
/// normal RESPONSE may resolve the caller's node via the reverse-index
/// when no hint is cached.
fn resolve_response_target(
    mesh: &MeshNode,
    caller_origin: u64,
    target_hint: Option<u64>,
    fallback: ResponseRouteFallback,
) -> Option<u64> {
    match fallback {
        ResponseRouteFallback::DirectOnly => target_hint,
        ResponseRouteFallback::RosterOnStaleDirect => {
            target_hint.or_else(|| mesh.get_node_by_origin_hash(caller_origin))
        }
    }
}

/// The once-per-frame half of [`publish_response_to_caller`]: see
/// [`PreparedResponse`].
///
/// Everything but `reply_channel_hash` and `payload` feeds the `webrtc`
/// enrollment bookkeeping only; the parameters stay so every caller keeps
/// threading those facts rather than re-deriving them later.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(not(feature = "webrtc"), allow(unused_variables))]
fn prepare_response_to_caller(
    mesh: &MeshNode,
    caller_origin: u64,
    // R2: which call this response answers. Enrollment promotion
    // may consume only this call's own reservation.
    call_id: u64,
    // R2-A: the incarnation that received the request this response
    // answers. Enrollment promotion consumes that exact
    // `(node, session, call)` reservation or nothing.
    receiving_session_id: u64,
    target_hint: Option<u64>,
    reply_channel: &ChannelName,
    reply_channel_hash: ChannelHash,
    payload: Bytes,
    fallback: ResponseRouteFallback,
) -> Result<PreparedResponse, AdapterError> {
    // OA2-E0.2: every server→caller frame (RESPONSE / DEADLINE /
    // REQUEST_GRANT / STREAM_GRANT built for the reply channel)
    // funnels through here, so insert the RpcRouteV1 discriminator —
    // the reply channel's canonical hash — once, centrally. The
    // caller's mesh ingress selects exactly this dispatcher.
    #[cfg_attr(not(feature = "webrtc"), allow(unused_mut))]
    let mut payload = crate::adapter::net::cortex::insert_rpc_route(payload, reply_channel_hash);
    // §12 step 4: an enrollment RESPONSE leaving this anchor
    // promotes the session that asked for it — the exact
    // incarnation captured when the REQUEST was decoded, re-checked
    // inside `promote_admission`. Keyed on the reply channel, so no
    // other service's response can promote anything.
    //
    // **Only an ADMITTED outcome promotes.** `JoinOutcome`'s wire
    // form is self-describing — `b"NMO1"` then a tag byte, `0`
    // Admitted, `1` Rejected (`sdk/src/enrollment.rs`) — so the
    // anchor can read the verdict it is about to send without any
    // SDK surface change. Promoting on *any* response was a
    // security defect: a rejected enrollment (wrong nonce, expired
    // invite) would have been admitted to the mesh by the very
    // message that refused it.
    // See `resolve_response_target` for the NC2 routing rule.
    #[cfg(feature = "webrtc")]
    let resolved = resolve_response_target(mesh, caller_origin, target_hint, fallback);
    // §12 step 4: an enrollment RESPONSE leaving this anchor
    // promotes the session that asked for it — the exact
    // incarnation captured when the REQUEST was decoded, re-checked
    // inside `promote_admission`. Keyed on the reply channel, so no
    // other service's response can promote anything.
    //
    // **Only an ADMITTED outcome promotes.** `JoinOutcome`'s wire
    // form is self-describing — `b"NMO1"` then a tag byte, `0`
    // Admitted, `1` Rejected (`sdk/src/enrollment.rs`) — so the
    // anchor reads the verdict it is about to send without any SDK
    // surface change. Promoting on *any* response was a security
    // defect: a rejected enrollment (wrong nonce, expired invite)
    // would have been admitted to the mesh by the very message that
    // refused it.
    //
    // A browser's first call arrives before the anchor has pinned
    // any identity for it, so `target_hint` can be `None` and the
    // origin reverse-index empty; the provisional peer bound to
    // this reply channel's origin is the third resolution. Breadth
    // here is safe: `promote_admission` re-verifies the session id
    // AND the endpoint captured at REQUEST decode.
    // **R6-B: the reservation, not the claim, names the peer being
    // promoted.** The resolutions below answer "where does this
    // frame go" — a routing question, answered from a hint or from
    // a claimed origin. Promotion is an authorization question, and
    // must be answered by the call's own reservation: an
    // unauthenticated provisional peer may bind any origin, and the
    // `bound_origin` scan returns the first match, so a peer
    // claiming a victim's origin could be promoted by the victim's
    // enrollment response. The routing fallbacks remain, but only
    // as a fallback for a call that holds no reservation (which
    // then promotes nothing).
    #[cfg(feature = "webrtc")]
    if let Some(node_id) = mesh
        .enrollment_reservation_owner(receiving_session_id, call_id)
        .or(resolved)
        .or_else(|| mesh.provisional_node_for_reply_channel(reply_channel.as_str()))
    {
        match enrollment_outcome_is_admitted(&payload) {
            Some(true) => {
                // P0 slice 2: the grant says which tenant this session
                // was enrolled for, when the application resolves it.
                let chain = admitted_chain(&payload);
                let tenant = chain
                    .as_deref()
                    .and_then(|chain| mesh.resolve_enrollment_tenant(chain));
                // ANCHOR-03: and which device — which must be the
                // participant this session is, or nothing promotes.
                match mesh.enrollment_grant_device(node_id, chain.as_deref()) {
                    Ok(device) => match mesh.promote_on_enrollment_response(
                        node_id,
                        reply_channel.as_str(),
                        call_id,
                        receiving_session_id,
                        tenant,
                        device,
                    ) {
                        Promotion::Promoted => {
                            tracing::debug!(
                                node_id = format!("{node_id:#x}"),
                                "§12: enrollment admitted; session promoted"
                            );
                        }
                        // ANCHOR-04: the cap refused the promotion this
                        // Admitted verdict announces, so the verdict is
                        // void. Sending it anyway told the visitor it had
                        // joined while its session sat provisional until
                        // its 30 s clock dropped it, with nothing it could
                        // read or retry on. Answer the refusal instead —
                        // the same one the handler's preflight gives.
                        Promotion::TenantFull => {
                            payload = enrollment_refusal_frame(
                                &payload,
                                ENROLLMENT_REJECT_DENIED,
                                "the game holds as many players as this anchor admits for one game; retry shortly",
                            )
                            .ok_or_else(|| {
                                AdapterError::Connection(
                                    "enrollment refused at the player cap; the refusal could not be encoded, nothing was sent"
                                        .into(),
                                )
                            })?;
                        }
                        Promotion::NotPromoted => {}
                    },
                    Err(()) => {
                        mesh.note_enrollment_rejected(
                            node_id,
                            reply_channel.as_str(),
                            call_id,
                            receiving_session_id,
                        );
                        tracing::debug!(
                            node_id = format!("{node_id:#x}"),
                            "§12: enrollment grant names another participant; \
                             session stays provisional"
                        );
                    }
                }
            }
            Some(false) => {
                // A refusal leaves the session Provisional — it
                // expires on its own 30 s clock — and is counted, so
                // an operator sees refusals rather than inferring
                // them from an absence of promotions.
                mesh.note_enrollment_rejected(
                    node_id,
                    reply_channel.as_str(),
                    call_id,
                    receiving_session_id,
                );
                tracing::debug!(
                    node_id = format!("{node_id:#x}"),
                    "§12: enrollment rejected; session stays provisional"
                );
            }
            // R3-A: **a terminal non-outcome is still terminal.**
            // A handler error, a panic, an `UnknownVersion` or any
            // body this anchor cannot read as an outcome used to
            // leave the reservation and the in-flight slot in
            // place, so the peer's next REQUEST was refused at the
            // gate and never reached the handler. Promote nothing —
            // an unreadable verdict is not an admission — but
            // retire the call that produced it.
            None => {
                mesh.retire_enrollment_call(
                    node_id,
                    reply_channel.as_str(),
                    call_id,
                    receiving_session_id,
                );
            }
        }
    }

    let pieces = if net_wire::rpc_fragment::needs_split(&payload) {
        net_wire::rpc_fragment::split(std::mem::take(&mut payload), mesh.next_rpc_item())
            .map_err(|e| AdapterError::Connection(e.to_string()))?
    } else {
        Vec::new()
    };
    Ok(PreparedResponse {
        payload,
        pieces,
        sent: std::sync::atomic::AtomicUsize::new(0),
    })
}

/// The retryable half of [`publish_response_to_caller`]: resolve the
/// route (afresh, each call) and send a [`PreparedResponse`].
#[allow(clippy::too_many_arguments)]
async fn send_prepared_response(
    mesh: &MeshNode,
    caller_origin: u64,
    receiving_session_id: u64,
    target_hint: Option<u64>,
    reply_channel: &ChannelName,
    reply_channel_hash: ChannelHash,
    reply_stream_id: u64,
    prepared: &PreparedResponse,
    fallback: ResponseRouteFallback,
) -> Result<(), AdapterError> {
    let resolved = resolve_response_target(mesh, caller_origin, target_hint, fallback);
    if prepared.is_large() {
        let gone = || AdapterError::Connection("RPC response session retired".into());
        let target = resolved.ok_or_else(gone)?;
        // The route cache may have dropped the call's session. The caller's
        // side takes no fragment of a session the call is not on.
        let session = match receiving_session_id {
            0 => mesh.peer_session_id(target).ok_or_else(gone)?,
            session => session,
        };
        while let Some(piece) = prepared.next() {
            match mesh
                .try_publish_to_peer_bound(
                    target,
                    reply_channel_hash,
                    reply_stream_id,
                    /* reliable */ true,
                    std::slice::from_ref(piece),
                    Some(session),
                )
                .await
            {
                PeerPublishOutcome::Sent => prepared.sent.fetch_add(1, Ordering::Relaxed),
                PeerPublishOutcome::SendFailed(e) => return Err(e),
                PeerPublishOutcome::NoSession => return Err(gone()),
            };
        }
        return Ok(());
    }
    let payload = &prepared.payload;
    // R2-6: attempt the direct send and branch on the ATOMIC typed
    // outcome, eliminating the `has_peer_session`-then-`publish` TOCTOU
    // that AV-5 used. `try_publish_to_peer` makes the session-existence
    // check its single gate:
    //
    // - `Sent`       — the frame reached the socket; done.
    // - `SendFailed` — a failure at/after transmission; MUST NOT be
    //                  retried on the roster (that would duplicate).
    // - `NoSession`  — no session existed at send time, so nothing was
    //                  transmitted. Safe to fall back per `fallback`.
    if let Some(target_node_id) = resolved {
        match mesh
            .try_publish_to_peer_bound(
                target_node_id,
                reply_channel_hash,
                reply_stream_id,
                /* reliable */ true,
                std::slice::from_ref(payload),
                None,
            )
            .await
        {
            PeerPublishOutcome::Sent => return Ok(()),
            PeerPublishOutcome::SendFailed(e) => return Err(e),
            PeerPublishOutcome::NoSession => {
                if fallback == ResponseRouteFallback::DirectOnly {
                    // The authenticated peer's session vanished. Drop the
                    // frame — a denial must never reflect onto a claimed
                    // origin's roster channel (NC2).
                    tracing::debug!(
                        caller_origin = format!("{caller_origin:#x}"),
                        target_node = format!("{target_node_id:#x}"),
                        "rpc direct-only frame: peer session gone at send time; dropping",
                    );
                    return Ok(());
                }
                tracing::debug!(
                    caller_origin = format!("{caller_origin:#x}"),
                    target_node = format!("{target_node_id:#x}"),
                    "rpc response: resolved route has no peer session; roster fallback",
                );
            }
        }
    } else if fallback == ResponseRouteFallback::DirectOnly {
        // No explicit direct target to unicast to — a direct-only frame
        // has nowhere authenticated to go, so drop it rather than
        // roster-fanning it out.
        return Ok(());
    }
    // Fallback: roster fan-out. Reached only for `RosterOnStaleDirect`
    // when the caller's origin is unknown to both the bridge cache AND
    // the global reverse index, OR the resolved node had no live session
    // at send time (nothing was sent).
    // Reliable, like the direct route above: a reply that falls back to
    // the roster is still a reply, and the default fire-and-forget lost
    // any datagram the link dropped — silently, mid-stream, while later
    // chunks still arrived. Both routes use the same reply stream, so
    // they now also agree on its reliability
    // (`docs/internal/plans/APP_INTEGRATION_BLOCKERS_PLAN.md` 3c).
    let publisher = ChannelPublisher::new(
        reply_channel.clone(),
        PublishConfig {
            reliability: crate::adapter::net::Reliability::Reliable,
            // Whoever sends the response waits, where it holds up nobody.
            max_wait: Some(std::time::Duration::ZERO),
            ..PublishConfig::default()
        },
    );
    mesh.publish(&publisher, payload.clone()).await.map(|_| ())
}

/// One handler-owned pump per admitted logical response. No individual fragment
/// enters the shared response queue, and no detached task outlives this future.
async fn deliver_large_response(
    mesh: &MeshNode,
    service: &str,
    transfer: crate::adapter::net::cortex::rpc::large_response::Transfer,
) {
    use crate::adapter::net::cortex::rpc::large_response;
    let deadline = large_response::transfer_deadline(transfer.deadline_ns);
    if transfer.cancellation.is_cancelled()
        || !mesh.rpc_session_is_live(transfer.from_node, transfer.session_id)
    {
        return;
    }
    let Ok(channel) = ChannelName::new(&format!(
        "{service}.replies.{:016x}",
        transfer.caller_origin
    )) else {
        return;
    };
    let channel_id = ChannelId::new(channel.clone());
    let hash = channel_id.hash();
    let stream = MeshNode::publish_stream_id(&channel_id);
    let meta = EventMeta::new(
        crate::adapter::net::cortex::DISPATCH_RPC_RESPONSE,
        0,
        mesh.identity_origin_hash(),
        transfer.call_id,
        0,
    );
    let from_node = transfer.from_node;
    let session_id = transfer.session_id;
    let session_ended = || async {
        let mut check = tokio::time::interval(std::time::Duration::from_millis(100));
        loop {
            check.tick().await;
            if !mesh.rpc_session_is_live(from_node, session_id) {
                break;
            }
        }
    };
    let cancellation = &transfer.cancellation;
    // The error waits for a full window as long as a one-packet reply does:
    // it rides the same stream, and without it a caller with no deadline waits
    // forever. It cannot re-enter a shared queue or reflect via a roster.
    let refuse = |status: RpcStatus, reason: &'static str| async move {
        let mut frame = meta.to_bytes().to_vec();
        encode_rpc_route(&mut frame, hash);
        let mut payload = large_response::error(reason);
        payload.status = status;
        payload.encode_into(&mut frame);
        let frame = [Bytes::from(frame)];
        let send = async {
            while let PeerPublishOutcome::SendFailed(e) = mesh
                .try_publish_to_peer_bound(from_node, hash, stream, true, &frame, Some(session_id))
                .await
            {
                // A full window was already waited on for a second.
                if !super::mesh::is_publish_backpressure(&e) {
                    break;
                }
            }
        };
        tokio::select! {
            () = cancellation.cancelled() => {}
            () = session_ended() => {}
            () = tokio::time::sleep(RESPONSE_WINDOW_WAIT) => {}
            () = send => {}
        }
    };
    // Bounds the memory that waiting responses hold.
    let Some(_held) = mesh.hold_large_response(transfer.response.encoded_len()) else {
        drop(transfer.response);
        // Review finding 9: a capacity refusal, not a handler failure —
        // surface `Backpressure` so the caller can tell the two apart instead
        // of the generic `Internal`.
        refuse(
            RpcStatus::Backpressure,
            "sender capacity exhausted; nothing was sent",
        )
        .await;
        return;
    };
    let frame = response_frame(
        mesh.identity_origin_hash(),
        transfer.call_id,
        &transfer.response,
    );
    drop(transfer.response);
    let prepared = match prepare_response_to_caller(
        mesh,
        transfer.caller_origin,
        transfer.call_id,
        session_id,
        Some(from_node),
        &channel,
        hash,
        frame,
        ResponseRouteFallback::DirectOnly,
    ) {
        Ok(prepared) => prepared,
        Err(_) => {
            refuse(RpcStatus::Internal, "the response cannot be sent").await;
            return;
        }
    };
    let send = async {
        // Never closed.
        let slots = mesh.rpc_large_response_slots();
        let mut slot = slots.acquire().await.ok();
        // Each attempt goes on where the last stopped, and waits up to a
        // second for the window. The deadline and the end of the session or
        // the call stop this from outside.
        while let Err(e) = send_prepared_response(
            mesh,
            transfer.caller_origin,
            session_id,
            Some(from_node),
            &channel,
            hash,
            stream,
            &prepared,
            ResponseRouteFallback::DirectOnly,
        )
        .await
        {
            if !super::mesh::is_publish_backpressure(&e) {
                return Err("fragment send failed");
            }
            // Let another response use the slot meanwhile.
            drop(slot.take());
            slot = slots.acquire().await.ok();
        }
        Ok(())
    };
    let result = tokio::select! {
        biased;
        () = cancellation.cancelled() => Ok(()),
        () = tokio::time::sleep_until(deadline) => {
            // Past the caller's own deadline nobody waits for the error.
            if time_to_unix_deadline(transfer.deadline_ns).is_some_and(|left| left.is_zero()) {
                return;
            }
            Err("transfer deadline exhausted")
        }
        () = session_ended() => Ok(()),
        result = send => result,
    };
    if let Err(reason) = result {
        refuse(RpcStatus::Internal, reason).await;
    }
}

/// The runtime a client call was opened on, for [`spawn_cancel_publish`]
/// to fall back to when Drop runs somewhere else.
///
/// Every client call is *created* inside a runtime, but it is not always
/// *dropped* inside one. The owner can be a Python object freed by
/// CPython's GC on the asyncio thread, a handle released across the C
/// FFI, or a plain `drop()` in sync Rust — none of which have an ambient
/// reactor. `tokio::spawn` panics there, and a panic in a `Drop` reached
/// from `tp_dealloc` surfaces as an unraisable exception nobody can
/// catch.
///
/// One handle for the process, not one per call: these calls all belong
/// to the same `MeshNode`, and storing a `Handle` on four structs to say
/// the same thing costs more than it explains.
static CANCEL_PUBLISH_RT: std::sync::OnceLock<tokio::runtime::Handle> = std::sync::OnceLock::new();

/// Record the current runtime as the one to fire CANCEL frames on.
///
/// Called when a client call is opened — always from an `async fn`, so
/// `try_current` always succeeds there. Idempotent, and first writer
/// wins.
pub(crate) fn remember_cancel_publish_runtime() {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let _ = CANCEL_PUBLISH_RT.set(handle);
    }
}

/// Shared CANCEL-publish helper: spawn a task that fires a
/// CANCEL event for `call_id` to `target` on the request channel.
/// Both [`RpcStream::Drop`] and [`UnaryCallGuard::Drop`] use it.
///
/// Never panics on a foreign thread: prefers the ambient runtime, falls
/// back to the one the call was opened on, and degrades to a log if
/// neither exists (the process is tearing down, and the peer's
/// keep-alive expiry is the backstop).
fn spawn_cancel_publish(
    mesh: Arc<MeshNode>,
    target: u64,
    request_channel: ChannelName,
    self_origin: u64,
    call_id: u64,
) {
    let handle = tokio::runtime::Handle::try_current()
        .ok()
        .or_else(|| CANCEL_PUBLISH_RT.get().cloned());
    let Some(handle) = handle else {
        tracing::debug!(
            call_id,
            target_node = format!("{target:#x}"),
            "rpc CANCEL: no runtime to publish on (dropped during teardown); \
             relying on the peer's keep-alive expiry",
        );
        return;
    };
    handle.spawn(async move {
        let meta = EventMeta::new(DISPATCH_RPC_CANCEL, 0, self_origin, call_id, 0);
        let request_channel_id = ChannelId::new(request_channel);
        let request_channel_hash = request_channel_id.hash();
        let stream_id = MeshNode::publish_stream_id(&request_channel_id);
        // OA2-E0.2: CANCEL is meta-only (no frame payload) — the
        // RpcRouteV1 discriminator still rides so ingress selects the
        // exact request dispatcher, never a bucket-colliding sibling.
        let mut buf = meta.to_bytes().to_vec();
        encode_rpc_route(&mut buf, request_channel_hash);
        let payload = Bytes::from(buf);
        // Best-effort by design (the peer's keep-alive expiry is the
        // backstop), but a swallowed failure is invisible: say so at
        // debug level, so a loser that never got its CANCEL can be
        // told apart from one whose CANCEL was never sent.
        if let Err(e) = mesh
            .publish_to_peer(
                target,
                request_channel_hash,
                stream_id,
                /* reliable */ true,
                std::slice::from_ref(&payload),
            )
            .await
        {
            tracing::debug!(
                call_id,
                target_node = format!("{target:#x}"),
                error = %e,
                "rpc CANCEL: publish failed; relying on the peer's keep-alive expiry",
            );
        }
    });
}

/// Type alias for the keep-alive sender that streaming-call handles
/// store. Its purpose is *only* to signal "stream done" when the
/// handle drops: the cancel-watcher task `select!`s on the matching
/// receiver, and dropping the sender (which happens on handle Drop)
/// resolves the receiver with an `Err` so the watcher exits cleanly.
///
/// `()` payload because the signal IS the resolution; no data is
/// transmitted.
type StreamCancelKeepAlive = tokio::sync::oneshot::Sender<()>;

/// Spawn a cancel-watcher task for a streaming call (call_streaming,
/// call_client_stream, call_duplex). The watcher races
/// `cancel_notify.notified()` against the keep-alive oneshot — first
/// to fire wins. On cancel, the watcher cancels the pending-streaming
/// entry (which delivers the typed cancellation terminal, letting the
/// stream's poll_next observe a cancellation error — never a clean
/// EOF), then releases the registry entry. On handle Drop, the
/// keep-alive sender drops, the oneshot resolves `Err`, and the
/// watcher exits via the done arm with a registry release.
///
/// When `cancel_token == 0` (the "no token" sentinel), this is a
/// no-op: the returned sender is a placeholder whose drop has no
/// observable effect, and no task is spawned. Lets the streaming
/// call shapes always store a keep-alive on the returned handle
/// without branching on whether a token was set.
fn spawn_stream_cancel_watcher(
    cancel_notify: Arc<tokio::sync::Notify>,
    cancel_token: u64,
    cancel_registry: Arc<crate::adapter::net::cancel_registry::CancelRegistry>,
    pending: Arc<crate::adapter::net::cortex::RpcClientPending>,
    call_id: u64,
    credit_sem: Option<Arc<tokio::sync::Semaphore>>,
) -> StreamCancelKeepAlive {
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    if cancel_token == 0 {
        // No-op fast path. The returned sender is held by the
        // handle but never paired with a watcher, so its eventual
        // drop has no effect. Avoids spawning a task per
        // cancel-less stream.
        return done_tx;
    }
    tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = cancel_notify.notified() => {
                // Cancel fired. Deliver the typed cancellation terminal
                // and drop the pending-stream entry (SDK-2: the terminal
                // makes the stream's poll_next observe a cancellation
                // error — never the clean EOF the closed channel alone
                // used to read as). The handle's Drop will then fire
                // CANCEL on the wire via its existing per-shape Drop impl.
                pending.cancel(call_id);
                // A `send` parked on request-side flow-control credit
                // waits on this semaphore, not on the response channel
                // `pending.cancel` signals — close it so that send
                // returns `Cancelled` too. Without this a cancel (a Go
                // `Close()` / ctx-cancel wake) left the send, and the
                // handle it borrows, parked for good (code review
                // 2026-10-11, GO-2).
                if let Some(sem) = credit_sem {
                    sem.close();
                }
                cancel_registry.release(cancel_token);
            }
            _ = done_rx => {
                // Stream completed normally — sender dropped on
                // handle Drop, recv returns Err. Just release the
                // registry entry; no CANCEL emission needed (the
                // handle's Drop handles that path itself if it
                // wasn't a clean close).
                cancel_registry.release(cancel_token);
            }
        }
    });
    done_tx
}

/// Await one of a streaming constructor's setup steps (the reply-channel
/// subscription, the opening publish) against the caller's cancel token.
///
/// The token's watcher is armed only once the stream exists, so a cancel
/// landing while the constructor waited on a silent peer was merely
/// remembered: the constructor still blocked for the full setup budget and
/// returned an already-cancelled stream (cubic review of PR #1228). A cancel
/// now ends the wait with [`RpcError::Cancelled`] and releases the token.
/// When the step completes first, nothing is consumed: a later cancel still
/// pre-arms the stream's watcher.
async fn until_cancelled<T>(
    mesh: &Arc<MeshNode>,
    opts: &CallOptions,
    step: impl std::future::Future<Output = Result<T, RpcError>>,
) -> Result<T, RpcError> {
    let token = opts.cancel_token.unwrap_or(0);
    if token == 0 {
        return step.await;
    }
    let notify = mesh.cancel_registry().register_notify(token);
    tokio::select! {
        biased;
        _ = notify.notified() => {
            mesh.cancel_registry().release(token);
            Err(RpcError::Cancelled)
        }
        r = step => r,
    }
}

/// One-call helper that registers a cancel-notify against the
/// caller's `opts.cancel_token` and spawns the stream cancel
/// watcher. Used by every streaming call shape (`call_streaming`,
/// `call_client_stream`, `call_duplex`) to keep their bodies free
/// of the three-step token/notify/spawn boilerplate.
///
/// When `opts.cancel_token` is `None` (or `Some(0)`), this is the
/// same no-op fast path as [`spawn_stream_cancel_watcher`].
fn arm_stream_cancel(
    mesh: &Arc<MeshNode>,
    opts: &CallOptions,
    pending: &Arc<crate::adapter::net::cortex::RpcClientPending>,
    call_id: u64,
    credit_sem: Option<&Arc<tokio::sync::Semaphore>>,
) -> StreamCancelKeepAlive {
    let cancel_token = opts.cancel_token.unwrap_or(0);
    let cancel_notify = mesh.cancel_registry().register_notify(cancel_token);
    spawn_stream_cancel_watcher(
        cancel_notify,
        cancel_token,
        Arc::clone(mesh.cancel_registry()),
        Arc::clone(pending),
        call_id,
        credit_sem.cloned(),
    )
}

/// Side-effects + return value for the unary `call`'s cancel
/// branch. Releases the registry entry, records the Transport
/// outcome on the metrics guard, fires the Canceled observer
/// event, and returns `RpcError::Cancelled`. Both the
/// no-deadline and with-deadline `select!` arms invoke this so a
/// shape change to the cancel outcome (extra metric, new field
/// on the observer event) lands in exactly one place.
fn fire_unary_cancel_outcome(
    mesh: &Arc<MeshNode>,
    metrics_guard: &mut crate::adapter::net::mesh_rpc_metrics::CallMetricsGuard,
    cancel_token: u64,
    target_node_id: u64,
    service: &str,
    started_total: Instant,
    request_bytes_len: u32,
) -> RpcError {
    mesh.cancel_registry().release(cancel_token);
    metrics_guard.record(crate::adapter::net::mesh_rpc_metrics::CallOutcome::Transport);
    mesh.fire_rpc_observer_outbound(
        target_node_id,
        service,
        started_total.elapsed().as_millis() as u32,
        crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Canceled,
        request_bytes_len,
        0,
    );
    RpcError::Cancelled
}

// ============================================================================
// MeshNode extensions.
// ============================================================================

impl MeshNode {
    /// Publish a just-registered service: insert it into the local-service
    /// registry and refresh the self-index. If the self-index refuses (the
    /// service's tag would make the announcement unacceptable), roll the
    /// registration back, both the registry entry and the inbound
    /// dispatcher, and fail. A handler is never left registered without the
    /// folded tag that protected dispatch requires.
    ///
    /// Insert, self-index and rollback all run under ONE `announce_mu`
    /// hold. Every announce reads the registry under that lock, so none can
    /// observe a service that is about to be rolled back and publish its
    /// `nrpc:` tag (PR #1210 review).
    fn publish_local_service(
        &self,
        service: &str,
        channel_hash: ChannelHash,
        registration_id: u64,
        visibility: crate::adapter::net::org_admission_gate::CapabilityVisibility,
    ) -> Result<(), ServeError> {
        let announce_guard = self.lock_announce_mu();
        let indexed = match &announce_guard {
            Some(guard) => {
                self.rpc_local_services_arc().insert(
                    service.to_string(),
                    registration_id,
                    visibility,
                );
                self.index_self_with_local_services(guard)
            }
            None => Err(AdapterError::Connection(
                "self-index: the announce lock was not obtainable".to_string(),
            )),
        };
        if let Err(e) = indexed {
            self.rpc_local_services_arc()
                .remove_if(service, registration_id);
            let _ = self.unregister_rpc_inbound(channel_hash, registration_id);
            drop(announce_guard);
            return Err(ServeError::CapabilityRefused(e.to_string()));
        }
        Ok(())
    }

    /// Register an nRPC handler for `service` on this node.
    ///
    /// Subscribes this node to `<service>.requests` (so the local
    /// `register_rpc_inbound` dispatcher feeds inbound REQUEST
    /// events into the [`RpcServerFold`]) and wires the fold's
    /// RESPONSE-emit callback to publish on
    /// `<service>.replies.<caller_origin>` via the existing
    /// pub/sub path.
    ///
    /// **Local-only registration** (Phase 1). Multi-instance
    /// services that load-balance via `SubscriptionMode::QueueGroup`
    /// require each replica to call `serve_rpc` on its own node;
    /// the mesh-level subscriber roster + `dispatch_recipients`
    /// then routes one-of-N as designed. Each replica's local
    /// `serve_rpc` must use the same service name (which becomes
    /// the queue-group identifier).
    ///
    /// Returns a [`ServeHandle`] whose Drop tears down the
    /// registration. Concurrent registrations for the same service
    /// on one node return `Err(ServeError::AlreadyServing)`.
    pub fn serve_rpc<H: RpcHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
    ) -> Result<ServeHandle, ServeError> {
        self.serve_rpc_unary_impl(service, handler, ProtectedAdmission::Public)
    }

    /// Register a PROTECTED unary RPC handler (E1.1/E1.2). Every call must carry
    /// a `net-org-admission` proof that [`verify_org_admission`] accepts under
    /// `admission` (owner-delegated or cross-org); the captured `provider_policy`
    /// is the final application veto. REQUIRES an installed node authority (else
    /// [`ServeError::ProtectedAuthorityRequired`]) and an org-protected mode
    /// (never `PublicAuthenticated`). Unary only (E1.8). Denied calls receive
    /// [`RpcStatus::AdmissionDenied`] (0x0009 + a coarse reason); the handler
    /// runs ONLY on an admitted call and reads the four-party attribution via
    /// [`RpcContext::org_admission`](crate::adapter::net::cortex::RpcContext).
    ///
    /// [`verify_org_admission`]: crate::adapter::net::behavior::org_admission::verify_org_admission
    pub fn serve_rpc_protected<H: RpcHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        admission: OrgAdmission,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if matches!(admission, OrgAdmission::PublicAuthenticated) {
            return Err(ServeError::InvalidProtectedRegistration(
                "admission mode must be org-protected (OwnerDelegated / CrossOrgGranted), \
                 not PublicAuthenticated"
                    .to_string(),
            ));
        }
        // E1.1: protected registration requires an installed authority — checked
        // up front so the registration below cannot half-succeed then unwind.
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_unary_impl(
            service,
            handler,
            ProtectedAdmission::Protected {
                admission,
                provider_policy,
            },
        )
    }

    /// Register a SUBNET-EXPORTED unary RPC handler (SUBNET_AUTH_PLAN.md
    /// D7): everything [`Self::serve_rpc_protected`] requires, PLUS an
    /// immutable binding of this service to ONE exact declared subnet
    /// crossing. The call's execution is conditioned on this node
    /// CURRENTLY holding the authority to export through that crossing —
    /// gateway credentials with exact `EXPORT` at the bound path, the
    /// path declared in the live [`SubnetBoundarySet`], matching
    /// topology/auth epochs, unexpired — revalidated on EVERY call
    /// before organization admission. The external caller proves org
    /// admission and never joins this node's subnet.
    ///
    /// Registration fails up front when the shape is impossible NOW
    /// ([`ServeError::SubnetExportUnauthorized`]); passing here is not
    /// standing authority — credentials replace wholesale, boundaries
    /// replace wholesale, floors and epochs move, and any of those
    /// darkens the live service until exact current authority returns.
    ///
    /// [`SubnetBoundarySet`]: crate::adapter::net::subnet::SubnetBoundarySet
    pub fn serve_rpc_subnet_exported<H: RpcHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        admission: OrgAdmission,
        export: SubnetExportBinding,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if matches!(admission, OrgAdmission::PublicAuthenticated) {
            return Err(ServeError::InvalidProtectedRegistration(
                "admission mode must be org-protected (OwnerDelegated / CrossOrgGranted), \
                 not PublicAuthenticated"
                    .to_string(),
            ));
        }
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        // Registration-time shape check: the declared boundary must exist
        // exactly and this node must hold current exact EXPORT authority
        // at it. This prevents a service from STARTING in an impossible
        // shape; the per-call revalidation in the dispatch gate is the
        // authority decision.
        let clock = crate::adapter::net::behavior::admission_clock::ClockSample::now();
        if let Err(denied) =
            crate::adapter::net::org_admission_gate::verify_subnet_export(self, &export, &clock)
        {
            return Err(ServeError::SubnetExportUnauthorized(format!(
                "{service}: {denied:?}"
            )));
        }
        self.serve_rpc_unary_impl(
            service,
            handler,
            ProtectedAdmission::SubnetExported {
                admission,
                export,
                provider_policy,
            },
        )
    }

    /// Test-only (review-7 RED negative control): register a protected service
    /// whose dispatch bypasses ONLY `verify_org_admission`. NOT a production API —
    /// compiled out without `cfg(test)`. Requires an installed authority and an
    /// org-protected mode, exactly like [`Self::serve_rpc_protected`]; the sole
    /// difference is the disabled admission flag on the captured registration.
    #[cfg(test)]
    pub(crate) fn serve_rpc_protected_red_witness_disabled<H: RpcHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        admission: OrgAdmission,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if matches!(admission, OrgAdmission::PublicAuthenticated) {
            return Err(ServeError::InvalidProtectedRegistration(
                "admission mode must be org-protected".to_string(),
            ));
        }
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_unary_impl(
            service,
            handler,
            ProtectedAdmission::ProtectedRedWitnessDisabled {
                admission,
                provider_policy,
            },
        )
    }

    /// Register an OWNER-SCOPED unary RPC handler (OA3-4b1): an internal private
    /// capability of this node's OWN org. Its `nrpc:<service>` tag is NEVER
    /// broadcast in the clear — the capability is emitted only as an encrypted
    /// owner-audience `ScopedCapabilityAnnouncement` — but it enters the local
    /// self-fold so [`OrgAdmission::OwnerDelegated`] admission can dispatch it.
    /// REQUIRES an installed node authority (the owner audience credential; else
    /// [`ServeError::ProtectedAuthorityRequired`]). Unary only (E1.8).
    pub fn serve_rpc_owner_scoped<H: RpcHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        // Owner-scoped registration requires an installed authority — both for
        // the `OwnerDelegated` admission gate and for the owner audience
        // credential the encrypted emission consumes.
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_unary_impl(
            service,
            handler,
            ProtectedAdmission::OwnerScoped { provider_policy },
        )
    }

    /// Register a GRANTED-AUDIENCE unary RPC handler (OA3-4b2): a cross-org private
    /// capability. Its `nrpc:<service>` tag is NEVER broadcast in the clear — the
    /// capability is emitted only as an encrypted grant-audience
    /// `ScopedCapabilityAnnouncement`, one envelope per active provider grant
    /// record — but it enters the local self-fold so
    /// [`OrgAdmission::CrossOrgGranted`] admission can dispatch it. The invoke gate
    /// is identical to [`Self::serve_rpc_protected`] with `CrossOrgGranted`; the two
    /// differ ONLY in discovery visibility (protected = public discovery, granted =
    /// grant-audience-private discovery). REQUIRES an installed node authority.
    /// Registering BEFORE a matching grant is installed is fail-closed: the service
    /// is dispatchable but undiscoverable until a provider grant is installed (which
    /// wakes a coherent reannouncement). Unary only (E1.8).
    pub fn serve_rpc_granted<H: RpcHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        // Granted registration requires an installed authority — both to bind this
        // node's owner org (the grant issuer) and because the granted emission
        // consumes the provider grant/secret store, which is meaningless without one.
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_unary_impl(
            service,
            handler,
            ProtectedAdmission::Granted { provider_policy },
        )
    }

    /// Register a unary RPC handler for this node's own organization AND holders of
    /// a capability grant its owner issued: [`Self::serve_rpc_owner_scoped`]
    /// and [`Self::serve_rpc_granted`] under one name. Announced only in
    /// the encrypted owner and grant audiences, never in the clear. A call that
    /// carries a grant is admitted as [`OrgAdmission::CrossOrgGranted`], one
    /// that does not as [`OrgAdmission::OwnerDelegated`]. REQUIRES an installed
    /// node authority. Until a provider grant is installed, only the own
    /// organization can discover it.
    pub fn serve_rpc_owner_or_granted<H: RpcHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_unary_impl(
            service,
            handler,
            ProtectedAdmission::OwnerOrGranted { provider_policy },
        )
    }

    /// Shared unary serve implementation for the public [`Self::serve_rpc`] and
    /// protected [`Self::serve_rpc_protected`] wrappers. The bridge branches on
    /// the captured [`RegisteredRpcService`]'s admission mode: public runs the
    /// v0.4 `may_execute` gate; protected runs the E1.2 org-admission gate.
    fn serve_rpc_unary_impl<H: RpcHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        mode: ProtectedAdmission,
    ) -> Result<ServeHandle, ServeError> {
        let request_channel = ChannelName::new(&format!("{service}.requests"))
            .map_err(|e| ServeError::InvalidServiceName(e.to_string()))?;
        let channel_hash = request_channel.hash();
        // The channel policy nRPC requires is installed here, by the
        // one seam every serve shape passes through, before anything
        // is registered, advertised, or spawned.
        //
        // It used to be the SDK wrapper's job. Node, Python and Go/C
        // call `MeshNode::serve_rpc*` directly and never did it, so on
        // their strict-by-default registries a successful registration
        // still could not complete a single call: `<service>.requests`
        // and `<service>.replies.*` were unknown channels and every
        // request was refused. A protocol prerequisite belongs to the
        // protocol, not to whichever wrapper remembers.
        //
        // Install-if-absent, so an operator ACL registered before
        // serving survives untouched.
        if let Some(registry) = self.channel_configs() {
            registry.install_rpc_service_defaults(service)?;
        }

        // Captured before `mode` is consumed below. An org-protected
        // registration NEVER roster-fans its responses — see
        // [`ProtectedAdmission::response_route_fallback`].
        let response_fallback = mode.response_route_fallback();

        // Bridge: a tokio mpsc the inbound dispatcher pushes into.
        // The bridge task drains it and runs each event through
        // the fold. Bounded so a runaway publisher can't OOM the
        // server; see `inbound_dispatcher` for what over-cap
        // pushes do.
        let (tx, mut rx) = mpsc::channel::<RpcInboundEvent>(1024);
        #[cfg(any(test, feature = "fixtures"))]
        let test_inbound_tx = tx.clone();

        // T1.2 cache: maps each caller's wire `origin_hash` to the
        // AEAD-verified `from_node` of the session that delivered
        // its REQUEST. Populated by the bridge below; consumed by
        // the emit closure so [`publish_response_to_caller`] can
        // skip the roster fan-out on the response leg.
        let origin_node_cache: RpcOriginNodeCache = Arc::new(BoundedLru::new());

        // Build the emit closure. When the handler completes, the
        // fold calls this (synchronously) with `(caller_origin, call_id,
        // response)`. §8a: instead of `tokio::spawn`ing a task per response,
        // the closure builds the wire payload (cheap, no await) and hands a
        // job to a single per-service response drainer task (below), which
        // does the `.await` publish. A `tokio::spawn` per response cost
        // ~1–2 µs of scheduling on a wake-bound path; a channel send is a
        // fraction of that, and the drainer amortizes the wakeup.
        let server_origin = self.identity_origin_hash();
        let origin_node_cache_for_emit = Arc::clone(&origin_node_cache);
        // §8b reply-channel cache: see [`ReplyChannels`].
        let reply_channels = ReplyChannels::new(service, "serve_rpc");
        // §8a response drainer channel. Bounded like the inbound channel; a
        // full channel means the drainer can't keep up, so we drop (the
        // caller times out) rather than block the fold.
        let (resp_tx, resp_rx) = mpsc::channel::<RpcResponseJob>(1024);
        // §7 — a second handle for the protected bridge's DENIAL path, so a
        // denial is enqueued on the same bounded drainer as any other response
        // instead of being published inline. Mirrors `master`'s
        // `emit_for_bridge`, which existed for exactly this reason on the
        // capability-denial path.
        let resp_tx_for_denials = resp_tx.clone();
        let emit: RpcResponseEmitter =
            Arc::new(move |from_node, session_id, caller_origin, call_id, resp| {
                let target_hint = origin_node_cache_for_emit
                    .get((from_node, caller_origin, call_id))
                    .map(|(node, _session)| node);
                let Some(reply) = reply_channels.get(caller_origin) else {
                    return;
                };
                if resp_tx
                    .try_send(RpcResponseJob {
                        caller_origin,
                        call_id,
                        session_id,
                        target_hint,
                        reply_channel: reply.name,
                        reply_channel_hash: reply.hash,
                        reply_stream_id: reply.stream_id,
                        payload: response_frame(server_origin, call_id, &resp),
                    })
                    .is_err()
                {
                    tracing::debug!(
                        caller_origin = format!("{:#x}", caller_origin),
                        call_id,
                        "rpc serve_rpc: response drainer at capacity; dropping response"
                    );
                }
                // One response per call: retire the cached route.
                origin_node_cache_for_emit.remove((from_node, caller_origin, call_id));
            });

        // Build the server fold and wrap it in an Arc<Mutex<...>>
        // so the bridge task can drive it (the trait takes
        // `&mut self`). Attach the per-service metrics handle so
        // the spawned handler tasks bump server-side counters.
        let metrics_handle = self.rpc_metrics_arc().for_service(service);
        // Clone the per-service metrics handle so the bridge can
        // bump `capability_denied_total` on gate rejection. The
        // fold's own clone (passed via `with_metrics`) handles the
        // handler-side counters; this one covers the path BEFORE
        // the handler runs, which the fold-side metrics never see.
        // (The denial itself is emitted by `emit_capability_denial`,
        // which unicasts to the authenticated session peer — NC2.)
        let metrics_for_bridge = Arc::clone(&metrics_handle);
        let large_emit: crate::adapter::net::cortex::rpc::large_response::Emitter = {
            let mesh = Arc::clone(self);
            let service = service.to_string();
            let cache = Arc::clone(&origin_node_cache);
            Arc::new(move |transfer| {
                let mesh = mesh.clone();
                let service = service.clone();
                let cache = cache.clone();
                Box::pin(async move {
                    let key = (transfer.from_node, transfer.caller_origin, transfer.call_id);
                    cache.remove(key);
                    deliver_large_response(&mesh, &service, transfer).await;
                })
            })
        };
        let fold = Arc::new(Mutex::new(
            RpcServerFold::new(handler as Arc<dyn RpcHandler>, emit)
                .with_proven_callers(self.proven_callers())
                .with_metrics(metrics_handle)
                .with_large_response_emitter(large_emit),
        ));

        // Register the inbound dispatcher. Push into the mpsc;
        // the bridge task does the actual fold work.
        let dispatcher = inbound_dispatcher(self, service, &metrics_for_bridge, tx);
        // Register the service in `rpc_local_services` and refresh
        // the self-indexed announcement BEFORE installing the
        // dispatcher so the callee-side gate (in the bridge below)
        // sees a self-announcement carrying `nrpc:<service>` the
        // moment the first inbound event lands. Without this, the
        // gate was either silently permissive (no self-ann) or
        // silently denying (self-ann from a prior
        // `announce_capabilities` that pre-dated this service's
        // registration). See `docs/internal/misc/CODE_REVIEW_2026_05_19_CAPABILITY_AUTH.md`
        // H1 + H2.
        //
        // OA2-E0.1: register FIRST (vacant-only). A duplicate
        // `serve_rpc` now fails WITHOUT touching the incumbent and
        // WITHOUT leaving a service tag behind. The tag + self-index
        // still land before the bridge task below runs the gate, so
        // the H1/H2 visibility guarantee holds.
        let Some(registration_id) = self.register_rpc_inbound(channel_hash, dispatcher) else {
            return Err(ServeError::AlreadyServing(service.to_string()));
        };
        // OA3-4b1: the visibility rides into the local-service registry so
        // emission projects correctly — an owner-scoped tag is excluded from the
        // plaintext broadcast, a public one is not.
        let visibility = mode.visibility();
        self.publish_local_service(service, channel_hash, registration_id, visibility)?;

        // E1.1: the immutable registration the bridge captures — ONE truth, the
        // provider policy captured WITH the handler (no name→policy side map, no
        // unknown-policy fallback). Public is a trivial allow-all; protected
        // carries the org-protected mode + explicit policy.
        let reg = Arc::new(match mode {
            ProtectedAdmission::Public => {
                RegisteredRpcService::public(registration_id, Arc::from(service))
            }
            ProtectedAdmission::Protected {
                admission,
                provider_policy,
            } => match RegisteredRpcService::protected(
                registration_id,
                Arc::from(service),
                admission,
                provider_policy,
            ) {
                Ok(reg) => reg,
                Err(e) => {
                    // Roll back the just-installed registration so no dispatcher
                    // or tag is left behind (the mode is pre-validated in
                    // `serve_rpc_protected`, so this is a belt-and-suspenders
                    // path).
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
            // OA3-4b1: owner-scoped — internal private capability of this node's
            // own org. `OwnerScoped` visibility (encrypted-only emission) +
            // `OwnerDelegated` invocation authority.
            ProtectedAdmission::OwnerScoped { provider_policy } => {
                RegisteredRpcService::owner_scoped(
                    registration_id,
                    Arc::from(service),
                    provider_policy,
                )
            }
            // OA3-4b2: granted-audience — cross-org private capability.
            // `GrantedAudience` visibility (encrypted-only emission) +
            // `CrossOrgGranted` invocation authority.
            ProtectedAdmission::Granted { provider_policy } => {
                RegisteredRpcService::granted(registration_id, Arc::from(service), provider_policy)
            }
            ProtectedAdmission::OwnerOrGranted { provider_policy } => {
                RegisteredRpcService::owner_or_granted(
                    registration_id,
                    Arc::from(service),
                    provider_policy,
                )
            }
            // D7: subnet-exported — an org-protected registration bound to
            // one exact declared crossing, captured immutably.
            ProtectedAdmission::SubnetExported {
                admission,
                export,
                provider_policy,
            } => match RegisteredRpcService::subnet_exported(
                registration_id,
                Arc::from(service),
                admission,
                export,
                provider_policy,
            ) {
                Ok(reg) => reg,
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
            // Test-only (review-7 RED): a protected registration marked to bypass
            // ONLY the org-admission engine. Same shape validation as a normal
            // protected registration; the disabled flag is the sole difference.
            #[cfg(test)]
            ProtectedAdmission::ProtectedRedWitnessDisabled {
                admission,
                provider_policy,
            } => match RegisteredRpcService::protected(
                registration_id,
                Arc::from(service),
                admission,
                provider_policy,
            ) {
                Ok(reg) => reg.with_red_witness_disabled(),
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
        });
        // E1.5 (Kyra #47 B2): the NODE-owned admission replay guard, shared
        // across every protected registration on this node — so `(caller,
        // call_id)` uniqueness holds provider-wide (across services AND across a
        // teardown / re-registration), not fragmented per registration.
        let admission_replay = self.rpc_admission_replay_arc();

        // Spawn the bridge task. It reads inbound events and runs the
        // registration's callee-side gate: public → the v0.4 `may_execute`
        // preflight; protected → the E1.2 org-admission gate. On accept it feeds
        // the fold; the caller-side gate inside `call_service` covers the
        // well-behaved public client path.
        let mesh_for_bridge = Arc::clone(self);
        let service_for_bridge = service.to_string();
        let origin_node_cache_for_bridge = Arc::clone(&origin_node_cache);
        let reg_for_bridge = Arc::clone(&reg);
        let replay_for_bridge = Arc::clone(&admission_replay);
        let bridge = tokio::spawn(async move {
            let tag = format!("nrpc:{}", service_for_bridge);
            while let Some(inbound) = rx.recv().await {
                // §12 gate 5 — application delivery, and the one
                // gate that cannot be a header test: the service
                // name lives INSIDE the nRPC envelope, behind a
                // channel-hash discriminator. The envelope has been
                // decoded under the bounds the fold already
                // enforces, so the decision is made on decoded
                // facts, before the handler runs (§12 step 3, S0e
                // §6). A provisional caller reaches exactly
                // `net.mesh.enroll` on this node and nothing else.
                #[cfg(feature = "webrtc")]
                if !mesh_for_bridge.rtc_admission_allows_rpc(&inbound, &service_for_bridge) {
                    continue;
                }
                match reg_for_bridge.admission() {
                    OrgAdmission::PublicAuthenticated => {
                        // The ONE shared public callee preflight: captured-
                        // service equality → may_execute → authenticated
                        // response-route cache. On denial it hands back the
                        // AUTHENTICATED reply origin (NC2), never the wire-
                        // claimed one.
                        match bridge_preflight(
                            &mesh_for_bridge,
                            &origin_node_cache_for_bridge,
                            &inbound,
                            &service_for_bridge,
                            &tag,
                            &metrics_for_bridge,
                        ) {
                            BridgePreflight::Proceed(frame) => {
                                // AV-1 item 1: drive the fold with the
                                // AEAD-verified `from_node` so per-call state
                                // binds to the authenticated session peer.
                                // `frame` is the preflight's stripped frame
                                // (E1.6 / §8) — never the raw `inbound`.
                                //
                                // The hand-off itself is where Net's
                                // ordering contract is observable: this
                                // task drains one receiver and disposes of
                                // each frame before the next, so the
                                // sequence a witness sees here is the order
                                // the stream delivered. Fired inline, so an
                                // observation cannot reorder relative to
                                // the dispatch it is observing.
                                #[cfg(any(test, feature = "fixtures"))]
                                if let Some(observe) = mesh_for_bridge.rpc_dispatch_observer() {
                                    observe(&service_for_bridge, frame.from_node, &frame.payload);
                                }
                                if let Err(e) = fold.lock().apply_inbound(&frame) {
                                    tracing::warn!(error = %e, "rpc serve_rpc: fold apply error");
                                }
                            }
                            BridgePreflight::Drop => continue,
                            BridgePreflight::Deny {
                                claimed_origin,
                                call_id,
                            } => {
                                metrics_for_bridge
                                    .capability_denied_total
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                emit_capability_denial(
                                    &mesh_for_bridge,
                                    &service_for_bridge,
                                    claimed_origin,
                                    call_id,
                                    &inbound,
                                )
                                .await;
                                continue;
                            }
                        }
                    }
                    OrgAdmission::OwnerDelegated
                    | OrgAdmission::CrossOrgGranted
                    | OrgAdmission::OwnerOrGranted => {
                        // E1.2: the org-admission gate. Verifies the proof,
                        // hands the fold the admitted REQUEST (handler runs with
                        // `RpcContext::org_admission = Some(..)`), or unicasts an
                        // `AdmissionDenied` (0x0009) to the authenticated peer.
                        admit_and_dispatch_protected(
                            &mesh_for_bridge,
                            &origin_node_cache_for_bridge,
                            &inbound,
                            &service_for_bridge,
                            &tag,
                            &metrics_for_bridge,
                            &reg_for_bridge,
                            &replay_for_bridge,
                            &fold,
                            &resp_tx_for_denials,
                        )
                        .await;
                    }
                }
            }
        });

        // §8a response drainer. Drains `resp_rx` and does the `.await`
        // publish that the emit closure used to `tokio::spawn` per response.
        // Exits on its own when `resp_tx` (held only by the emit closure,
        // which the fold owns) is dropped — i.e. when the bridge task ends
        // and the fold drops, the same teardown that stops `_bridge`.
        let response_drain = tokio::spawn(drain_responses(
            Arc::clone(self),
            resp_rx,
            response_fallback,
            "serve_rpc",
        ));

        // Spawn an async re-announce so peers also learn about
        // the new service without the operator having to call
        // `announce_capabilities` manually. The local self-index
        // already happened above; this is purely for peer
        // visibility (the broadcast path also re-runs the
        // self-index, which is a cheap version bump).
        //
        // Republish the CURRENT baseline (read inside `announce_mu`)
        // rather than snapshotting it here and handing it back as a
        // NEW baseline. This task is spawned, so its snapshot could be
        // taken arbitrarily late — and an explicit
        // `announce_capabilities(X)` landing in between would be
        // reverted to the pre-`X` set, dropping capabilities the
        // operator just announced from both the wire and this node's
        // own self-index until something else announces. Same clobber
        // TOCTOU the RT-3 loop closed by passing `None`.
        let mesh_for_announce = Arc::clone(self);
        let service_for_log = service.to_string();
        tokio::spawn(async move {
            if let Err(e) = mesh_for_announce.reannounce_current_capabilities().await {
                tracing::warn!(
                    error = %e,
                    service = %service_for_log,
                    "serve_rpc: auto re-announce failed",
                );
            }
        });

        Ok(ServeHandle {
            channel_hash,
            registration_id,
            service: service.to_string(),
            _bridge: bridge,
            _response_drain: Some(response_drain),
            mesh: Arc::clone(self),
            // Unary registrations own no streaming records (E1.8): no
            // protected stream retirement on drop.
            protected_streams: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_streaming_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_request_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_duplex_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_inbound: Some(test_inbound_tx),
            #[cfg(test)]
            origin_node_cache: origin_node_cache.clone(),
        })
    }

    /// Streaming variant of [`Self::serve_rpc`]. The handler
    /// receives an [`RpcResponseSink`](crate::adapter::net::cortex::RpcResponseSink)
    /// it writes chunks to via `sink.send(body)`; returning
    /// `Ok(())` closes the stream cleanly, `Err(_)` closes with
    /// an error frame.
    ///
    /// Wire-level identical to the unary path apart from the
    /// per-chunk `nrpc-streaming` header markers
    /// (`continue` / `end`). Same auto-registration of
    /// `<service>.requests` + `<service>.replies.` prefix.
    pub fn serve_rpc_streaming<H: RpcStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
    ) -> Result<ServeHandle, ServeError> {
        self.serve_rpc_streaming_impl(
            service,
            handler,
            RpcCallShape::ServerStreaming,
            ProtectedAdmission::Public,
        )
    }

    /// Register an OWNER-SCOPED server-streaming RPC handler (contract 5,
    /// slice 1.5): an internal private capability of this node's OWN org whose
    /// `nrpc:<service>` tag is never broadcast in the clear (OA3-4b1 emission
    /// rules, shared with [`Self::serve_rpc_owner_scoped`]), whose streaming
    /// openings run the E1.2 org-admission gate
    /// (`verify_org_admission` at `behavior::org_admission`)
    /// under [`OrgAdmission::OwnerDelegated`] with the captured
    /// `provider_policy` as the final application veto. REQUIRES an installed
    /// node authority (else [`ServeError::ProtectedAuthorityRequired`]).
    /// Denied openings receive [`RpcStatus::AdmissionDenied`] (0x0009 + a
    /// coarse reason byte) routed `DirectOnly` to the authenticated session
    /// peer (NC2); the handler runs only on an admitted opening and reads the
    /// four-party attribution via
    /// [`RpcContext::org_admission`](crate::adapter::net::cortex::RpcContext).
    pub fn serve_rpc_owner_scoped_streaming<H: RpcStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_streaming_impl(
            service,
            handler,
            RpcCallShape::ServerStreaming,
            ProtectedAdmission::OwnerScoped { provider_policy },
        )
    }

    /// Register a GRANTED-AUDIENCE server-streaming RPC handler (contract 5,
    /// slice 1.5): a cross-org private capability emitted only as an encrypted
    /// grant-audience `ScopedCapabilityAnnouncement` (OA3-4b2), whose openings
    /// run the E1.2 org-admission gate under
    /// [`OrgAdmission::CrossOrgGranted`] with the captured `provider_policy` as
    /// the final application veto. REQUIRES an installed node authority.
    /// Registering BEFORE a matching grant is installed is fail-closed (the
    /// service is dispatchable but undiscoverable until a provider grant wakes
    /// a coherent reannouncement), exactly as [`Self::serve_rpc_granted`].
    pub fn serve_rpc_granted_streaming<H: RpcStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_streaming_impl(
            service,
            handler,
            RpcCallShape::ServerStreaming,
            ProtectedAdmission::Granted { provider_policy },
        )
    }

    /// Register a server-streaming RPC handler for this node's own organization AND holders of
    /// a capability grant its owner issued: [`Self::serve_rpc_owner_scoped_streaming`]
    /// and [`Self::serve_rpc_granted_streaming`] under one name. Announced only in
    /// the encrypted owner and grant audiences, never in the clear. A call that
    /// carries a grant is admitted as [`OrgAdmission::CrossOrgGranted`], one
    /// that does not as [`OrgAdmission::OwnerDelegated`]. REQUIRES an installed
    /// node authority. Until a provider grant is installed, only the own
    /// organization can discover it.
    pub fn serve_rpc_owner_or_granted_streaming<H: RpcStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_streaming_impl(
            service,
            handler,
            RpcCallShape::ServerStreaming,
            ProtectedAdmission::OwnerOrGranted { provider_policy },
        )
    }

    /// Shared server-streaming serve implementation for the public
    /// [`Self::serve_rpc_streaming`] and the protected
    /// [`Self::serve_rpc_owner_scoped_streaming`] /
    /// [`Self::serve_rpc_granted_streaming`] wrappers — the streaming sibling
    /// of [`Self::serve_rpc_unary_impl`] (contract 5). `shape` is the
    /// REGISTRATION shape §1.5's step-4 coherence checks compare against
    /// (server-streaming today). The bridge branches on the captured
    /// [`RegisteredRpcService`]'s admission mode: public runs the shared
    /// `bridge_preflight` + fold drive; protected runs the E1.2 org-admission
    /// gate (`admit_and_dispatch_protected_stream`, §3's exact-incarnation
    /// transaction) in the same bridge iteration as the fold drive.
    fn serve_rpc_streaming_impl<H: RpcStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        shape: RpcCallShape,
        mode: ProtectedAdmission,
    ) -> Result<ServeHandle, ServeError> {
        let request_channel = ChannelName::new(&format!("{service}.requests"))
            .map_err(|e| ServeError::InvalidServiceName(e.to_string()))?;
        let channel_hash = request_channel.hash();
        // The channel policy nRPC requires is installed here, by the
        // one seam every serve shape passes through, before anything
        // is registered, advertised, or spawned.
        //
        // It used to be the SDK wrapper's job. Node, Python and Go/C
        // call `MeshNode::serve_rpc*` directly and never did it, so on
        // their strict-by-default registries a successful registration
        // still could not complete a single call: `<service>.requests`
        // and `<service>.replies.*` were unknown channels and every
        // request was refused. A protocol prerequisite belongs to the
        // protocol, not to whichever wrapper remembers.
        //
        // Install-if-absent, so an operator ACL registered before
        // serving survives untouched.
        if let Some(registry) = self.channel_configs() {
            registry.install_rpc_service_defaults(service)?;
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel::<RpcInboundEvent>(1024);

        // Captured before `mode` is consumed below. A protected streaming
        // registration NEVER roster-fans its responses (contract 5, NC2) —
        // see [`ProtectedAdmission::response_route_fallback`].
        let response_fallback = mode.response_route_fallback();

        // §8a response drainer (the unary hot path's seam, extended to the
        // protected streaming registration in slice 1.5). It carries the
        // registration's DENIALS (via the unchanged `emit_admission_denial`)
        // and the protected stream TERMINALS — the bounded `RpcResponseJob`
        // drainer / route layer where `Sent` / `Refused` / `Unreachable`
        // become separately distinguishable (§2.8; the disposition recorded
        // on the call record stays `Queued` = "the control path took the
        // job", per the enum's documented boundary). Chunks publish inline
        // through the emit closure as before: the pump awaits each publish,
        // which keeps per-call wire ordering and releases each item's §2.7
        // byte permit at the actual publish (never at a queue handoff).
        let (resp_tx, resp_rx) = mpsc::channel::<RpcResponseJob>(1024);
        // §7 — a second handle for the protected admission's DENIAL path, so
        // a denial is enqueued on the same bounded drainer as any other
        // response instead of being published inline (the §7 head-of-line
        // argument applies to the streaming bridge exactly as to unary).
        let resp_tx_for_denials = resp_tx.clone();
        // Protected registrations hand their terminals to the drainer; public
        // ones keep the pre-1.5 inline publish (public behavior unchanged).
        let terminal_jobs_for_emit: Option<mpsc::Sender<RpcResponseJob>> =
            (response_fallback == ResponseRouteFallback::DirectOnly).then(|| resp_tx.clone());

        // T1.2 cache: bridge populates from inbound.from_node, emit
        // closure consults to skip roster fan-out. See the unary
        // serve_rpc above for the full rationale. The cached value pairs
        // the AEAD-verified target node with the RECEIVING session
        // incarnation — "the record's real `session_id`" (contract 5) the
        // protected emitters carry in their `RpcResponseJob`.
        let origin_node_cache: RpcOriginNodeCache = Arc::new(BoundedLru::new());

        let mesh_for_emit = Arc::clone(self);
        let server_origin = self.identity_origin_hash();
        let origin_node_cache_for_emit = Arc::clone(&origin_node_cache);
        let reply_channels = ReplyChannels::new(service, "serve_rpc_streaming");
        // Async emit so the streaming fold's pump can `.await` each
        // publish — guarantees per-call chunk ordering on the wire.
        let emit: RpcAsyncResponseEmitter =
            Arc::new(move |from_node, caller_origin, call_id, resp| {
                let mesh = Arc::clone(&mesh_for_emit);
                let reply = reply_channels.get(caller_origin);
                let cached = origin_node_cache_for_emit.get((from_node, caller_origin, call_id));
                // The record's real receiving incarnation (R2-A); `0` only
                // when the bounded route cache already evicted the entry
                // (the documented DirectOnly drop trigger below).
                let receiving_session_id = cached.map(|(_node, session)| session).unwrap_or(0);
                // NC2: a protected response names its authenticated session
                // peer EXPLICITLY — never a cache/origin resolution — while a
                // public response keeps the AV-5 cached hint.
                let target_hint = match response_fallback {
                    ResponseRouteFallback::DirectOnly => Some(from_node),
                    ResponseRouteFallback::RosterOnStaleDirect => {
                        cached.map(|(node, _session)| node)
                    }
                };
                // AV-4 item 4: a streaming call fires many RESPONSE frames;
                // retire its cached route only on the terminal frame (the
                // direct hint for THIS frame was already captured above).
                let terminal = streaming_response_is_terminal(&resp);
                if terminal {
                    origin_node_cache_for_emit.remove((from_node, caller_origin, call_id));
                }
                let terminal_jobs = terminal_jobs_for_emit.clone();
                Box::pin(async move {
                    let Some(CachedReplyChannel {
                        name: reply_channel,
                        hash: reply_channel_hash,
                        stream_id: reply_stream_id,
                    }) = reply
                    else {
                        return false;
                    };
                    let frame = response_frame(server_origin, call_id, &resp);
                    // §2.8 / contract 5: a PROTECTED terminal rides the
                    // bounded `RpcResponseJob` drainer (the seam that makes
                    // `Sent` / `Refused` / `Unreachable` separately
                    // distinguishable) with the record's REAL `session_id`
                    // and the `DirectOnly` route. The handoff is the model's
                    // control-path `try_send` (non-blocking — the supervisor
                    // already recorded `Queued` and completed ownership); a
                    // full drainer is the explicit bounded failure
                    // disposition: the terminal is REFUSED here and the peer
                    // observes interruption or its own deadline — never a
                    // synthetic success.
                    if terminal {
                        if let Some(jobs) = terminal_jobs.as_ref() {
                            let job = RpcResponseJob {
                                caller_origin,
                                call_id,
                                session_id: receiving_session_id,
                                target_hint,
                                reply_channel,
                                reply_channel_hash,
                                reply_stream_id,
                                payload: frame,
                            };
                            if jobs.try_send(job).is_err() {
                                tracing::warn!(
                                    caller_origin = format!("{:#x}", caller_origin),
                                    call_id,
                                    session_id = receiving_session_id,
                                    "rpc serve_rpc_streaming: response drainer refused the \
                                     protected terminal; the peer observes interruption or its \
                                     deadline (§2.8)"
                                );
                                return false;
                            }
                            return true;
                        }
                    }
                    if let Err(e) = publish_response_waiting(
                        &mesh,
                        caller_origin,
                        call_id,
                        receiving_session_id,
                        target_hint,
                        &reply_channel,
                        reply_channel_hash,
                        reply_stream_id,
                        frame,
                        response_fallback,
                    )
                    .await
                    {
                        tracing::warn!(error = %e,
                            caller_origin = format!("{:#x}", caller_origin),
                            call_id,
                            "rpc serve_rpc_streaming: chunk publish failed");
                        return false;
                    }
                    true
                })
            });

        // The drainer task (see the §8a note above). Exits when `resp_tx`
        // (held by the emit closure and the bridge's denial path) is gone.
        let response_drain = tokio::spawn(drain_responses(
            Arc::clone(self),
            resp_rx,
            response_fallback,
            "serve_rpc_streaming",
        ));

        // Attach per-service metrics so the spawned handler tasks
        // + pump task bump server-side counters (including the
        // streaming-only `streaming_chunks_emitted_total`).
        let metrics_handle = self.rpc_metrics_arc().for_service(service);
        // The bridge's shared callee gate bumps the per-service
        // `capability_denied_total`; the denial itself is emitted by
        // `emit_capability_denial` (unicast to the authenticated
        // session peer — NC2), so no emit clone is needed here.
        let metrics_for_bridge = Arc::clone(&metrics_handle);
        let fold = Arc::new(Mutex::new(
            RpcServerStreamingFold::new(handler as Arc<dyn RpcStreamingHandler>, emit)
                .with_proven_callers(self.proven_callers())
                .with_public_calls(PublicStreamOwner::new(
                    self.rpc_public_streams(),
                    MeshNode::publish_stream_id(&ChannelId::new(request_channel.clone())),
                ))
                .with_metrics(metrics_handle),
        ));
        // Q3/C9 (org-streaming §2.2): `ServeHandle::drop` retires this
        // registration's live PROTECTED streams. The ownership set is
        // captured here, before the bridge task takes the fold, and is
        // empty until the protected admitted seam is fed (slice 1.5's
        // bridge wiring; the fold-level seam is
        // `RpcServerStreamingFold::apply_inbound_admitted`).
        let protected_streams = fold.lock().protected_owners();
        #[cfg(any(test, feature = "fixtures"))]
        let test_streaming_fold = Arc::clone(&fold);
        // Test-only second handle on the bridge's exact hand-off point
        // (the dispatcher's mpsc), so a witness can drive the REAL bridge
        // loop — admission synchronous in the same iteration as the fold
        // drive — without a live caller transport.
        #[cfg(any(test, feature = "fixtures"))]
        let test_inbound_tx = tx.clone();
        let dispatcher = inbound_dispatcher(self, service, &metrics_for_bridge, tx);
        // Register the service + refresh the self-indexed
        // announcement BEFORE installing the dispatcher, exactly as
        // the unary path does: the callee-side gate reads the local
        // fold, so a self-announcement carrying `nrpc:<service>`
        // must exist the moment the first inbound event lands —
        // otherwise the gate would deny legitimate callers of a
        // just-registered service (see the unary `serve_rpc`
        // comment + `CODE_REVIEW_2026_05_19_CAPABILITY_AUTH.md`
        // H1 / H2).
        //
        // OA2-E0.1: register FIRST (vacant-only); a duplicate leaves
        // no service tag behind. The tag still lands before the
        // bridge task runs the gate.
        let Some(registration_id) = self.register_rpc_inbound(channel_hash, dispatcher) else {
            return Err(ServeError::AlreadyServing(service.to_string()));
        };
        let visibility = mode.visibility();
        self.publish_local_service(service, channel_hash, registration_id, visibility)?;

        // E1.1: the immutable registration the bridge captures — the exact
        // `serve_rpc_unary_impl` construction (one truth for admission mode +
        // provider policy), so the streaming bridge branches on the same
        // `RegisteredRpcService` fact the unary bridge does.
        let reg = Arc::new(match mode {
            ProtectedAdmission::Public => {
                RegisteredRpcService::public(registration_id, Arc::from(service))
            }
            ProtectedAdmission::Protected {
                admission,
                provider_policy,
            } => match RegisteredRpcService::protected(
                registration_id,
                Arc::from(service),
                admission,
                provider_policy,
            ) {
                Ok(reg) => reg,
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
            ProtectedAdmission::OwnerScoped { provider_policy } => {
                RegisteredRpcService::owner_scoped(
                    registration_id,
                    Arc::from(service),
                    provider_policy,
                )
            }
            ProtectedAdmission::Granted { provider_policy } => {
                RegisteredRpcService::granted(registration_id, Arc::from(service), provider_policy)
            }
            ProtectedAdmission::OwnerOrGranted { provider_policy } => {
                RegisteredRpcService::owner_or_granted(
                    registration_id,
                    Arc::from(service),
                    provider_policy,
                )
            }
            ProtectedAdmission::SubnetExported {
                admission,
                export,
                provider_policy,
            } => match RegisteredRpcService::subnet_exported(
                registration_id,
                Arc::from(service),
                admission,
                export,
                provider_policy,
            ) {
                Ok(reg) => reg,
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
            #[cfg(test)]
            ProtectedAdmission::ProtectedRedWitnessDisabled {
                admission,
                provider_policy,
            } => match RegisteredRpcService::protected(
                registration_id,
                Arc::from(service),
                admission,
                provider_policy,
            ) {
                Ok(reg) => reg.with_red_witness_disabled(),
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
        });
        // E1.5: the NODE-owned admission replay guard, shared across every
        // protected registration on this node (same seam as unary).
        let admission_replay = self.rpc_admission_replay_arc();
        let origin_node_cache_for_bridge = Arc::clone(&origin_node_cache);
        let mesh_for_bridge = Arc::clone(self);
        let service_for_bridge = service.to_string();
        let reg_for_bridge = Arc::clone(&reg);
        let replay_for_bridge = Arc::clone(&admission_replay);
        let bridge = tokio::spawn(async move {
            let tag = format!("nrpc:{}", service_for_bridge);
            while let Some(inbound) = rx.recv().await {
                // **R1 gate 5 on this shape too.** The RTC
                // admission decision used to sit on the unary
                // bridge alone, so a provisional caller could
                // invoke a *registered* streaming provider.
                #[cfg(feature = "webrtc")]
                if !mesh_for_bridge.rtc_admission_allows_rpc(&inbound, &service_for_bridge) {
                    continue;
                }
                match reg_for_bridge.admission() {
                    OrgAdmission::PublicAuthenticated => {
                        // The shared callee preflight (see the unary bridge).
                        match bridge_preflight(
                            &mesh_for_bridge,
                            &origin_node_cache_for_bridge,
                            &inbound,
                            &service_for_bridge,
                            &tag,
                            &metrics_for_bridge,
                        ) {
                            BridgePreflight::Proceed(frame) => {
                                // AV-1 item 1: authenticated-peer-bound fold
                                // drive, on the preflight's stripped frame
                                // (E1.6 / §8). §2.4a v0.4 compatibility: a
                                // legacy fire-and-forget publish is flag-less
                                // (`flags: 0`) and the folds' contract-4
                                // shape check refuses a flag-less REQUEST on
                                // a streaming registration — normalize an
                                // OMITTED shape to the registration's own
                                // shape on the legacy path only (an org
                                // call's shape stays strict — C4
                                // `ShapeMismatch`). This is the
                                // `rtc_admission` R1 regression's fix: the
                                // flag-less publish was refused before the
                                // handler spawn.
                                let frame = normalize_omitted_stream_flags(frame, shape);
                                if let Err(e) = fold.lock().apply_inbound(&frame) {
                                    tracing::warn!(
                                        error = %e,
                                        "rpc serve_rpc_streaming: fold apply error"
                                    );
                                }
                            }
                            BridgePreflight::Drop => continue,
                            BridgePreflight::Deny {
                                claimed_origin,
                                call_id,
                            } => {
                                metrics_for_bridge
                                    .capability_denied_total
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                // A non-`Ok` status closes the caller's stream
                                // regardless of streaming headers; NC2 delivers it
                                // only to the authenticated session peer.
                                emit_capability_denial(
                                    &mesh_for_bridge,
                                    &service_for_bridge,
                                    claimed_origin,
                                    call_id,
                                    &inbound,
                                )
                                .await;
                                continue;
                            }
                        }
                    }
                    OrgAdmission::OwnerDelegated
                    | OrgAdmission::CrossOrgGranted
                    | OrgAdmission::OwnerOrGranted => {
                        // E1.2 + contract 5 (slice 1.5): the org-admission
                        // gate at the fold-drive seam — §3's exact-incarnation
                        // transaction runs synchronously in THIS bridge
                        // iteration, and an admitted opening reaches
                        // `apply_inbound_admitted` in the same iteration (the
                        // fold drive every `Proceed` frame used to get).
                        admit_and_dispatch_protected_stream(
                            &mesh_for_bridge,
                            &origin_node_cache_for_bridge,
                            &inbound,
                            &service_for_bridge,
                            &tag,
                            &metrics_for_bridge,
                            &reg_for_bridge,
                            &replay_for_bridge,
                            shape,
                            &fold,
                            &resp_tx_for_denials,
                        )
                        .await;
                    }
                }
            }
        });
        Ok(ServeHandle {
            channel_hash,
            registration_id,
            service: service.to_string(),
            _bridge: bridge,
            _response_drain: Some(response_drain),
            mesh: Arc::clone(self),
            protected_streams: Some(protected_streams),
            #[cfg(any(test, feature = "fixtures"))]
            test_streaming_fold: Some(test_streaming_fold),
            #[cfg(any(test, feature = "fixtures"))]
            test_request_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_duplex_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_inbound: Some(test_inbound_tx),
            #[cfg(test)]
            origin_node_cache: origin_node_cache.clone(),
        })
    }

    /// Register a client-streaming nRPC handler for `service`.
    /// Mirror of [`Self::serve_rpc_streaming`] but using the
    /// request-side fold ([`RpcStreamingRequestFold`]) — the
    /// handler receives one stream of REQUEST_CHUNK bodies and
    /// emits one terminal RESPONSE.
    ///
    /// Wires two emit callbacks:
    /// - A sync [`RpcResponseEmitter`] for the terminal RESPONSE
    ///   (single emit per call, no ordering concern).
    /// - An [`RpcRequestGrantEmitter`] for upload-direction
    ///   credit grants, which publishes [`DISPATCH_RPC_REQUEST_GRANT`]
    ///   events on the caller's reply channel.
    ///
    /// Bidi streaming plan (Phase C).
    pub fn serve_rpc_client_stream<H: RpcClientStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
    ) -> Result<ServeHandle, ServeError> {
        self.serve_rpc_client_stream_impl(service, handler, ProtectedAdmission::Public)
    }

    /// Register an OWNER-SCOPED client-streaming RPC handler (contract 5,
    /// Stage 2 slice 2.2 — [`Self::serve_rpc_owner_scoped_streaming`]'s CS
    /// twin): an internal private capability of this node's OWN org whose
    /// `nrpc:<service>` tag is never broadcast in the clear (OA3-4b1),
    /// whose client-streaming openings run the E1.2 org-admission gate
    /// under [`OrgAdmission::OwnerDelegated`] with the captured
    /// `provider_policy` as the final application veto. REQUIRES an
    /// installed node authority (else
    /// [`ServeError::ProtectedAuthorityRequired`]). Denied openings receive
    /// [`RpcStatus::AdmissionDenied`] (0x0009 + a coarse reason byte)
    /// routed `DirectOnly` to the authenticated session peer (NC2); the
    /// handler runs only on an admitted opening and reads the four-party
    /// attribution via
    /// [`RpcStreamingContext::org_admission`](crate::adapter::net::cortex::RpcStreamingContext::org_admission).
    pub fn serve_rpc_owner_scoped_client_stream<H: RpcClientStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_client_stream_impl(
            service,
            handler,
            ProtectedAdmission::OwnerScoped { provider_policy },
        )
    }

    /// Register a GRANTED-AUDIENCE client-streaming RPC handler (contract
    /// 5, Stage 2 slice 2.2 — [`Self::serve_rpc_granted_streaming`]'s CS
    /// twin): a cross-org private capability (OA3-4b2) whose openings run
    /// the E1.2 org-admission gate under [`OrgAdmission::CrossOrgGranted`]
    /// with the captured `provider_policy` as the final application veto.
    /// REQUIRES an installed node authority. Registering BEFORE a matching
    /// grant is installed is fail-closed (dispatchable but undiscoverable
    /// until a provider grant wakes a coherent reannouncement), exactly as
    /// [`Self::serve_rpc_granted`].
    pub fn serve_rpc_granted_client_stream<H: RpcClientStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_client_stream_impl(
            service,
            handler,
            ProtectedAdmission::Granted { provider_policy },
        )
    }

    /// Register a client-streaming RPC handler for this node's own organization AND holders of
    /// a capability grant its owner issued: [`Self::serve_rpc_owner_scoped_client_stream`]
    /// and [`Self::serve_rpc_granted_client_stream`] under one name. Announced only in
    /// the encrypted owner and grant audiences, never in the clear. A call that
    /// carries a grant is admitted as [`OrgAdmission::CrossOrgGranted`], one
    /// that does not as [`OrgAdmission::OwnerDelegated`]. REQUIRES an installed
    /// node authority. Until a provider grant is installed, only the own
    /// organization can discover it.
    pub fn serve_rpc_owner_or_granted_client_stream<H: RpcClientStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_client_stream_impl(
            service,
            handler,
            ProtectedAdmission::OwnerOrGranted { provider_policy },
        )
    }

    /// Shared client-streaming serve implementation for the public
    /// [`Self::serve_rpc_client_stream`] and the protected
    /// [`Self::serve_rpc_owner_scoped_client_stream`] /
    /// [`Self::serve_rpc_granted_client_stream`] wrappers (contract 5,
    /// Stage 2 slice 2.2 — the CS twin of
    /// [`Self::serve_rpc_streaming_impl`]). The bridge branches on the
    /// captured [`RegisteredRpcService`]'s admission mode: public runs the
    /// shared `bridge_preflight` + fold drive; protected runs the E1.2
    /// org-admission gate (`admit_and_dispatch_protected_stream`, §3's
    /// exact-incarnation transaction) in the same bridge iteration as the
    /// fold drive.
    fn serve_rpc_client_stream_impl<H: RpcClientStreamingHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        mode: ProtectedAdmission,
    ) -> Result<ServeHandle, ServeError> {
        let request_channel = ChannelName::new(&format!("{service}.requests"))
            .map_err(|e| ServeError::InvalidServiceName(e.to_string()))?;
        let channel_hash = request_channel.hash();
        // The channel policy nRPC requires is installed here, by the
        // one seam every serve shape passes through, before anything
        // is registered, advertised, or spawned.
        //
        // It used to be the SDK wrapper's job. Node, Python and Go/C
        // call `MeshNode::serve_rpc*` directly and never did it, so on
        // their strict-by-default registries a successful registration
        // still could not complete a single call: `<service>.requests`
        // and `<service>.replies.*` were unknown channels and every
        // request was refused. A protocol prerequisite belongs to the
        // protocol, not to whichever wrapper remembers.
        //
        // Install-if-absent, so an operator ACL registered before
        // serving survives untouched.
        if let Some(registry) = self.channel_configs() {
            registry.install_rpc_service_defaults(service)?;
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel::<RpcInboundEvent>(1024);

        // Captured before `mode` is consumed below. A protected
        // registration NEVER roster-fans its responses (contract 5, NC2) —
        // see [`ProtectedAdmission::response_route_fallback`].
        let response_fallback = mode.response_route_fallback();

        // §8a response drainer (the SS impl's seam, extended here — Stage 2
        // slice 2.2): it carries the registration's DENIALS (via the
        // unchanged `emit_admission_denial`) and the protected call's
        // TERMINAL (a client-streaming call's single response IS its
        // terminal) — the bounded `RpcResponseJob` drainer / route layer
        // where `Sent` / `Refused` / `Unreachable` become separately
        // distinguishable (§2.8).
        let (resp_tx, resp_rx) = mpsc::channel::<RpcResponseJob>(1024);
        let resp_tx_for_denials = resp_tx.clone();
        let terminal_jobs_for_emit: Option<mpsc::Sender<RpcResponseJob>> =
            (response_fallback == ResponseRouteFallback::DirectOnly).then(|| resp_tx.clone());

        // T1.2 cache — see serve_rpc above for full rationale. The cached
        // value pairs the AEAD-verified target node with the RECEIVING
        // session incarnation — "the record's real `session_id`" the
        // protected emitters carry in their `RpcResponseJob`.
        let origin_node_cache: RpcOriginNodeCache = Arc::new(BoundedLru::new());

        let mesh_for_emit = Arc::clone(self);
        let service_for_emit = service.to_string();
        let server_origin = self.identity_origin_hash();

        // Terminal RESPONSE emitter — sync because there's only
        // one RESPONSE per call (no per-call ordering concern that
        // would require an async-await between chunks).
        let emit_resp_mesh = Arc::clone(&mesh_for_emit);
        let reply_channels = ReplyChannels::new(service, "serve_rpc_client_stream");
        let origin_node_cache_for_emit = Arc::clone(&origin_node_cache);
        let emit_resp: RpcResponseEmitter =
            Arc::new(move |from_node, session_id, caller_origin, call_id, resp| {
                let _ = session_id;
                let mesh = Arc::clone(&emit_resp_mesh);
                let reply = reply_channels.get(caller_origin);
                let cached = origin_node_cache_for_emit.get((from_node, caller_origin, call_id));
                // The record's real receiving incarnation (R2-A); `0` only
                // when the bounded route cache already evicted the entry
                // (the documented DirectOnly drop trigger below).
                let receiving_session_id = cached.map(|(_node, session)| session).unwrap_or(0);
                // NC2: a protected response names its authenticated session
                // peer EXPLICITLY — never a cache/origin resolution — while
                // a public response keeps the AV-5 cached hint.
                let target_hint = match response_fallback {
                    ResponseRouteFallback::DirectOnly => Some(from_node),
                    ResponseRouteFallback::RosterOnStaleDirect => {
                        cached.map(|(node, _session)| node)
                    }
                };
                // AV-4 item 4: a client-streaming call emits exactly one
                // terminal RESPONSE — retire its cached response route now
                // (the direct hint for it was already captured above).
                origin_node_cache_for_emit.remove((from_node, caller_origin, call_id));
                let terminal_jobs = terminal_jobs_for_emit.clone();
                tokio::spawn(async move {
                    let Some(CachedReplyChannel {
                        name: reply_channel,
                        hash: reply_channel_hash,
                        stream_id: reply_stream_id,
                    }) = reply
                    else {
                        return;
                    };
                    let frame = response_frame(server_origin, call_id, &resp);
                    // §2.8 / contract 5: a PROTECTED call's single response
                    // IS its terminal — it rides the bounded `RpcResponseJob`
                    // drainer with the record's REAL `session_id` and the
                    // `DirectOnly` route (the SS terminal path's verbatim
                    // disposition semantics). Public calls keep the inline
                    // publish.
                    if let Some(jobs) = terminal_jobs.as_ref() {
                        let job = RpcResponseJob {
                            caller_origin,
                            call_id,
                            session_id: receiving_session_id,
                            target_hint,
                            reply_channel,
                            reply_channel_hash,
                            reply_stream_id,
                            payload: frame,
                        };
                        if jobs.try_send(job).is_err() {
                            tracing::warn!(
                                caller_origin = format!("{:#x}", caller_origin),
                                call_id,
                                session_id = receiving_session_id,
                                "rpc serve_rpc_client_stream: response drainer refused the \
                                 protected terminal; the peer observes interruption or its \
                                 deadline (§2.8)"
                            );
                        }
                        return;
                    }
                    if let Err(e) = publish_response_waiting(
                        &mesh,
                        caller_origin,
                        call_id,
                        receiving_session_id,
                        target_hint,
                        &reply_channel,
                        reply_channel_hash,
                        reply_stream_id,
                        frame,
                        response_fallback,
                    )
                    .await
                    {
                        tracing::warn!(error = %e,
                            caller_origin = format!("{:#x}", caller_origin),
                            call_id,
                            "rpc serve_rpc_client_stream: terminal RESPONSE publish failed");
                    }
                });
            });

        // REQUEST_GRANT emitter — coalesces per-chunk credits into
        // a single drainer task that batches by call_id. Avoids the
        // tokio::spawn-per-emit storm under bursting.
        let grant_live = Arc::new(std::sync::OnceLock::new());
        let emit_grant = build_request_grant_emitter(
            Arc::clone(&mesh_for_emit),
            service_for_emit.clone(),
            server_origin,
            "serve_rpc_client_stream",
            Arc::clone(&grant_live),
        );

        let metrics_handle = self.rpc_metrics_arc().for_service(service);
        // NC1: the bridge now runs the shared callee gate, so it needs
        // a metrics handle of its own (the denial is emitted by
        // `emit_capability_denial`, not the fold's emitter).
        let metrics_for_bridge = Arc::clone(&metrics_handle);
        let fold = Arc::new(Mutex::new(
            RpcStreamingRequestFold::new(handler as Arc<dyn RpcClientStreamingHandler>, emit_resp)
                .with_grant_emitter(emit_grant)
                .with_public_calls(PublicStreamOwner::new(
                    self.rpc_public_streams(),
                    MeshNode::publish_stream_id(&ChannelId::new(request_channel.clone())),
                ))
                .with_metrics(metrics_handle),
        ));
        let _ = grant_live.set(fold.lock().call_liveness());
        // Q3/C9 (org-streaming §2.2): `ServeHandle::drop` retires this
        // registration's live PROTECTED streams (Stage 2 slice 2.2 — the
        // CS fold's protected set is fed only by the protected bridge arm).
        let protected_streams = fold.lock().protected_owners();
        #[cfg(any(test, feature = "fixtures"))]
        let test_request_fold = Arc::clone(&fold);
        // Test-only second handle on this bridge's dispatcher hand-off
        // (see `ServeHandle::inject_inbound_for_test`).
        #[cfg(any(test, feature = "fixtures"))]
        let test_inbound_tx = tx.clone();
        let dispatcher = inbound_dispatcher(self, service, &metrics_for_bridge, tx);
        // The §8a drainer task (see the note above). Exits when `resp_tx`
        // (held by the emit closure and the bridge's denial path) is gone.
        let response_drain = tokio::spawn(drain_responses(
            Arc::clone(self),
            resp_rx,
            response_fallback,
            "serve_rpc_client_stream",
        ));
        // OA2-E0.1: vacant-only register; a duplicate fails without
        // disturbing the incumbent registration.
        let Some(registration_id) = self.register_rpc_inbound(channel_hash, dispatcher) else {
            return Err(ServeError::AlreadyServing(service.to_string()));
        };
        let visibility = mode.visibility();
        // OA2-E0 (Kyra E0 review): publish the token-owned service
        // registration AND refresh the self-index BEFORE the bridge is
        // exposed, so no inbound event can be processed before the
        // local registration/discovery state exists (the unary and
        // response-streaming paths already do this). The dispatcher
        // above only buffers into the mpsc; the bridge that drains it
        // is spawned LAST.
        self.publish_local_service(service, channel_hash, registration_id, visibility)?;

        // E1.1: the immutable registration the bridge captures — the exact
        // `serve_rpc_unary_impl` construction (one truth for admission mode +
        // provider policy), so every bridge branches on the same
        // `RegisteredRpcService` fact (contract 5, Stage 2 slice 2.2).
        let reg = Arc::new(match mode {
            ProtectedAdmission::Public => {
                RegisteredRpcService::public(registration_id, Arc::from(service))
            }
            ProtectedAdmission::Protected {
                admission,
                provider_policy,
            } => match RegisteredRpcService::protected(
                registration_id,
                Arc::from(service),
                admission,
                provider_policy,
            ) {
                Ok(reg) => reg,
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
            ProtectedAdmission::OwnerScoped { provider_policy } => {
                RegisteredRpcService::owner_scoped(
                    registration_id,
                    Arc::from(service),
                    provider_policy,
                )
            }
            ProtectedAdmission::Granted { provider_policy } => {
                RegisteredRpcService::granted(registration_id, Arc::from(service), provider_policy)
            }
            ProtectedAdmission::OwnerOrGranted { provider_policy } => {
                RegisteredRpcService::owner_or_granted(
                    registration_id,
                    Arc::from(service),
                    provider_policy,
                )
            }
            ProtectedAdmission::SubnetExported {
                admission,
                export,
                provider_policy,
            } => match RegisteredRpcService::subnet_exported(
                registration_id,
                Arc::from(service),
                admission,
                export,
                provider_policy,
            ) {
                Ok(reg) => reg,
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
            #[cfg(test)]
            ProtectedAdmission::ProtectedRedWitnessDisabled {
                admission,
                provider_policy,
            } => match RegisteredRpcService::protected(
                registration_id,
                Arc::from(service),
                admission,
                provider_policy,
            ) {
                Ok(reg) => reg.with_red_witness_disabled(),
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
        });
        // E1.5 (Kyra #47 B2): the NODE-owned admission replay guard, shared
        // across every protected registration on this node — so `(caller,
        // call_id)` uniqueness holds provider-wide (E1.8).
        let admission_replay = self.rpc_admission_replay_arc();
        let origin_node_cache_for_bridge = Arc::clone(&origin_node_cache);
        let service_for_bridge = service.to_string();
        let mesh_for_bridge = Arc::clone(self);
        let reg_for_bridge = Arc::clone(&reg);
        let replay_for_bridge = Arc::clone(&admission_replay);
        let bridge = tokio::spawn(async move {
            let tag = format!("nrpc:{}", service_for_bridge);
            while let Some(inbound) = rx.recv().await {
                // **R1 gate 5 on this shape too.** The RTC
                // admission decision used to sit on the unary
                // bridge alone, so a provisional caller could
                // invoke a *registered* streaming provider.
                #[cfg(feature = "webrtc")]
                if !mesh_for_bridge.rtc_admission_allows_rpc(&inbound, &service_for_bridge) {
                    continue;
                }
                match reg_for_bridge.admission() {
                    OrgAdmission::PublicAuthenticated => {
                        // NC1: the SAME shared callee preflight the unary /
                        // response-streaming bridges run — client-streaming
                        // used to skip may_execute entirely, leaving it
                        // transport-authenticated but not capability-authorized.
                        match bridge_preflight(
                            &mesh_for_bridge,
                            &origin_node_cache_for_bridge,
                            &inbound,
                            &service_for_bridge,
                            &tag,
                            &metrics_for_bridge,
                        ) {
                            BridgePreflight::Proceed(frame) => {
                                // Gate-3: a relayed/untrusted caller cannot be issued
                                // secure upload grants (no e2e recipient correlation),
                                // so reject a flow-controlled REQUEST here — BEFORE the
                                // fold — rather than admit it and silently starve it of
                                // grants (partial execution then an unexplained stall).
                                if reject_relayed_flow_controlled_request(
                                    &mesh_for_bridge,
                                    &metrics_for_bridge,
                                    &inbound,
                                    &service_for_bridge,
                                    &tag,
                                ) {
                                    continue;
                                }
                                // AV-1 item 1: authenticated-peer-bound fold drive, on
                                // the preflight's stripped frame (E1.6 / §8).
                                if let Err(e) = fold.lock().apply_inbound(&frame) {
                                    tracing::warn!(error = %e,
                                        "rpc serve_rpc_client_stream: fold apply error");
                                }
                            }
                            BridgePreflight::Drop => continue,
                            BridgePreflight::Deny {
                                claimed_origin,
                                call_id,
                            } => {
                                metrics_for_bridge
                                    .capability_denied_total
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                emit_capability_denial(
                                    &mesh_for_bridge,
                                    &service_for_bridge,
                                    claimed_origin,
                                    call_id,
                                    &inbound,
                                )
                                .await;
                                continue;
                            }
                        }
                    }
                    OrgAdmission::OwnerDelegated
                    | OrgAdmission::CrossOrgGranted
                    | OrgAdmission::OwnerOrGranted => {
                        // E1.2 + contract 5 (Stage 2 slice 2.2): the
                        // org-admission gate at the fold-drive seam — §3's
                        // exact-incarnation transaction runs synchronously in
                        // THIS bridge iteration, and an admitted opening
                        // reaches `apply_inbound_admitted` in the same
                        // iteration (the fold drive every `Proceed` frame
                        // used to get).
                        admit_and_dispatch_protected_stream(
                            &mesh_for_bridge,
                            &origin_node_cache_for_bridge,
                            &inbound,
                            &service_for_bridge,
                            &tag,
                            &metrics_for_bridge,
                            &reg_for_bridge,
                            &replay_for_bridge,
                            crate::adapter::net::behavior::org_call::RpcCallShape::ClientStreaming,
                            &fold,
                            &resp_tx_for_denials,
                        )
                        .await;
                    }
                }
            }
        });
        Ok(ServeHandle {
            channel_hash,
            registration_id,
            service: service.to_string(),
            _bridge: bridge,
            _response_drain: Some(response_drain),
            mesh: Arc::clone(self),
            protected_streams: Some(protected_streams),
            #[cfg(any(test, feature = "fixtures"))]
            test_streaming_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_request_fold: Some(test_request_fold),
            #[cfg(any(test, feature = "fixtures"))]
            test_duplex_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_inbound: Some(test_inbound_tx),
            #[cfg(test)]
            origin_node_cache: origin_node_cache.clone(),
        })
    }

    /// Client-streaming variant of [`Self::call`]. Returns a
    /// [`ClientStreamCallRaw`] handle the caller pushes N items
    /// into via `send`, then `finish` to await the terminal
    /// RESPONSE.
    ///
    /// **Lazy initial REQUEST.** This method does NOT publish a
    /// REQUEST to the wire. It only ensures the caller's reply
    /// subscription is set up and registers the pending entry; the
    /// initial REQUEST is emitted by the first `send` (or by
    /// `finish` for the zero-item degenerate path).
    ///
    /// Sets `FLAG_RPC_CLIENT_STREAMING_REQUEST` on the initial
    /// REQUEST so the server's request-streaming fold knows to
    /// open a request-side stream. Optional `request_window_initial`
    /// header opts into upload-direction flow control.
    ///
    /// Bidi streaming plan (Phase C).
    pub async fn call_client_stream(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        opts: CallOptions,
    ) -> Result<ClientStreamCallRaw, RpcError> {
        // C11 (slices 2.1 + row 5): `call_client_stream` ACCEPTS an
        // `org_proof_intent` and mints a CLIENT-STREAMING call proof (kind 2)
        // LAZILY — over the finalized initial REQUEST at the first
        // `send`/`finish` (contract 2: the signed opening binds the opening
        // request INCLUDING its body, and the initial REQUEST's body IS the
        // first chunk). The intent's local refusals still fail HERE, at the
        // call — the pinned-provider clause first (it would disclose the
        // credential), then the capability/TTL clauses — exactly as the eager
        // mints' do; `JustOpened` drop still sends (and signs) nothing.
        if let Some(intent) = opts.org_proof_intent.as_ref() {
            check_provider_binding(self, target_node_id, intent)?;
            validate_org_proof_intent(intent, service)?;
        }
        // `request_window_initial = Some(0)` would deadlock the
        // caller: every `send` awaits a credit, but the initial
        // REQUEST is lazy (not emitted until the first send), so
        // the server never sees the call and never publishes a
        // GRANT. Reject up front — `None` means "unbounded credit",
        // any positive value opts into flow control.
        if matches!(opts.request_window_initial, Some(0)) {
            return Err(RpcError::Codec {
                direction: CodecDirection::Encode,
                message: "request_window_initial must be None or >= 1; Some(0) deadlocks send"
                    .to_string(),
            });
        }
        // T1.3: per-service route cache (see PERF_AUDIT
        // 2026-05-19). One DashMap::get + Arc::clone instead of
        // 2 format! + 2 ChannelName::new + xxhash per call.
        let route = self.rpc_route_or_no_route(target_node_id, service)?;
        let self_origin = self.identity_origin_hash();
        // CANCEL-02: own the token's registry entry from the first setup
        // step until the stream's cancel watcher takes it over, so a failed
        // or dropped constructor releases it.
        let cancel_lease = CancelLease::new(self.cancel_registry(), opts.cancel_token.unwrap_or(0));
        until_cancelled(
            self,
            &opts,
            self.ensure_reply_subscription(
                target_node_id,
                service,
                route.reply_channel.clone(),
                route.reply_hash,
            ),
        )
        .await?;

        let call_id = mint_random_call_id();
        let pending = self.rpc_client_pending();
        let (terminal_rx, grant_rx, send_terminal) =
            pending.register_client_streaming_latched(call_id, target_node_id);
        pending.bind_streams(
            call_id,
            route.request_stream_id,
            route.reply_stream_id,
            self.peer_session_id(target_node_id),
        );

        // Build the header set + flags we'll queue for the initial
        // REQUEST (deferred to the first send / finish).
        let mut initial_flags = FLAG_RPC_CLIENT_STREAMING_REQUEST;
        let mut initial_headers: Vec<(String, Vec<u8>)> = Vec::new();
        if let Some(tc) = opts.trace_context.as_ref() {
            initial_flags |= FLAG_RPC_PROPAGATE_TRACE;
            initial_headers.extend(build_trace_headers(tc));
        }
        if let Some(window) = opts.request_window_initial {
            initial_headers.push((
                HEADER_NRPC_REQUEST_WINDOW_INITIAL.to_string(),
                window.to_string().into_bytes(),
            ));
        }
        initial_headers.extend(opts.request_headers.iter().cloned());

        // Per-call credit semaphore when flow control is opted in.
        // Initial permits = the caller's declared window. Refilled
        // by REQUEST_GRANT events arriving on the reply channel,
        // pumped through `grant_rx` by the spawned `grant_pump`.
        let credit_sem = opts
            .request_window_initial
            .map(|n| Arc::new(tokio::sync::Semaphore::new(n as usize)));
        let grant_pump = credit_sem
            .as_ref()
            .map(|sem| spawn_request_grant_pump(sem, grant_rx));

        let deadline_ns = opts.deadline.map(instant_to_unix_nanos).unwrap_or(0);
        let observer = StreamingObserverState::new(Arc::clone(self), target_node_id, service, 0);
        let cancel_keep_alive =
            arm_stream_cancel(self, &opts, &pending, call_id, credit_sem.as_ref());
        cancel_lease.transfer();
        // See `remember_cancel_publish_runtime`.
        remember_cancel_publish_runtime();
        Ok(ClientStreamCallRaw {
            mesh: Arc::clone(self),
            target_node_id,
            request_channel: route.request_channel.clone(),
            request_channel_hash: route.request_channel_hash,
            request_stream_id: route.request_stream_id,
            self_origin,
            call_id,
            service: service.to_string(),
            initial_headers,
            initial_flags,
            org_proof_intent: opts.org_proof_intent,
            deadline_ns,
            credit_sem,
            grant_pump,
            send_terminal,
            terminal_rx: Some(terminal_rx),
            state: ClientStreamState::JustOpened,
            started: Instant::now(),
            observer,
            _cancel_keep_alive: cancel_keep_alive,
        })
    }

    /// Register a duplex nRPC handler for `service`. Composes
    /// [`Self::serve_rpc_client_stream`] (request-side stream)
    /// with [`Self::serve_rpc_streaming`] (response-side multi-
    /// fire emit) via [`RpcDuplexFold`].
    ///
    /// Wires THREE emit callbacks:
    /// - Async [`RpcAsyncResponseEmitter`] for response chunks +
    ///   the terminal frame (per-call ordering required because
    ///   the response side is multi-fire).
    /// - [`RpcRequestGrantEmitter`] for upload-direction credit
    ///   grants (one per consumed request chunk when flow
    ///   control is opted into).
    ///
    /// Bidi streaming plan (Phase D).
    pub fn serve_rpc_duplex<H: RpcDuplexHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
    ) -> Result<ServeHandle, ServeError> {
        self.serve_rpc_duplex_impl(service, handler, ProtectedAdmission::Public)
    }

    /// Register an OWNER-SCOPED duplex RPC handler (contract 5, Stage 2
    /// slice 2.2 — [`Self::serve_rpc_owner_scoped_streaming`]'s DX twin):
    /// an internal private capability of this node's OWN org (OA3-4b1)
    /// whose duplex openings run the E1.2 org-admission gate under
    /// [`OrgAdmission::OwnerDelegated`] with the captured `provider_policy`
    /// as the final application veto. REQUIRES an installed node authority
    /// (else [`ServeError::ProtectedAuthorityRequired`]). Denied openings
    /// receive [`RpcStatus::AdmissionDenied`] (0x0009 + a coarse reason
    /// byte) routed `DirectOnly` to the authenticated session peer (NC2);
    /// the handler runs only on an admitted opening and reads the
    /// four-party attribution via
    /// [`RpcStreamingContext::org_admission`](crate::adapter::net::cortex::RpcStreamingContext::org_admission).
    pub fn serve_rpc_owner_scoped_duplex<H: RpcDuplexHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_duplex_impl(
            service,
            handler,
            ProtectedAdmission::OwnerScoped { provider_policy },
        )
    }

    /// Register a GRANTED-AUDIENCE duplex RPC handler (contract 5, Stage 2
    /// slice 2.2 — [`Self::serve_rpc_granted_streaming`]'s DX twin): a
    /// cross-org private capability (OA3-4b2) whose openings run the E1.2
    /// org-admission gate under [`OrgAdmission::CrossOrgGranted`] with the
    /// captured `provider_policy` as the final application veto. REQUIRES
    /// an installed node authority; registering BEFORE a matching grant is
    /// installed is fail-closed (dispatchable but undiscoverable until a
    /// provider grant wakes a coherent reannouncement), exactly as
    /// [`Self::serve_rpc_granted`].
    pub fn serve_rpc_granted_duplex<H: RpcDuplexHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_duplex_impl(
            service,
            handler,
            ProtectedAdmission::Granted { provider_policy },
        )
    }

    /// Register a duplex RPC handler for this node's own organization AND holders of
    /// a capability grant its owner issued: [`Self::serve_rpc_owner_scoped_duplex`]
    /// and [`Self::serve_rpc_granted_duplex`] under one name. Announced only in
    /// the encrypted owner and grant audiences, never in the clear. A call that
    /// carries a grant is admitted as [`OrgAdmission::CrossOrgGranted`], one
    /// that does not as [`OrgAdmission::OwnerDelegated`]. REQUIRES an installed
    /// node authority. Until a provider grant is installed, only the own
    /// organization can discover it.
    pub fn serve_rpc_owner_or_granted_duplex<H: RpcDuplexHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        provider_policy: OrgProviderPolicy,
    ) -> Result<ServeHandle, ServeError> {
        if self.node_authority().is_none() {
            return Err(ServeError::ProtectedAuthorityRequired(service.to_string()));
        }
        self.serve_rpc_duplex_impl(
            service,
            handler,
            ProtectedAdmission::OwnerOrGranted { provider_policy },
        )
    }

    /// Shared duplex serve implementation for the public
    /// [`Self::serve_rpc_duplex`] and the protected
    /// [`Self::serve_rpc_owner_scoped_duplex`] /
    /// [`Self::serve_rpc_granted_duplex`] wrappers (contract 5, Stage 2
    /// slice 2.2 — the DX twin of [`Self::serve_rpc_streaming_impl`]). The
    /// bridge branches on the captured [`RegisteredRpcService`]'s admission
    /// mode: public runs the shared `bridge_preflight` + fold drive;
    /// protected runs the E1.2 org-admission gate
    /// (`admit_and_dispatch_protected_stream`, §3's exact-incarnation
    /// transaction) in the same bridge iteration as the fold drive.
    fn serve_rpc_duplex_impl<H: RpcDuplexHandler>(
        self: &Arc<Self>,
        service: &str,
        handler: Arc<H>,
        mode: ProtectedAdmission,
    ) -> Result<ServeHandle, ServeError> {
        let request_channel = ChannelName::new(&format!("{service}.requests"))
            .map_err(|e| ServeError::InvalidServiceName(e.to_string()))?;
        let channel_hash = request_channel.hash();
        // The channel policy nRPC requires is installed here, by the
        // one seam every serve shape passes through, before anything
        // is registered, advertised, or spawned.
        //
        // It used to be the SDK wrapper's job. Node, Python and Go/C
        // call `MeshNode::serve_rpc*` directly and never did it, so on
        // their strict-by-default registries a successful registration
        // still could not complete a single call: `<service>.requests`
        // and `<service>.replies.*` were unknown channels and every
        // request was refused. A protocol prerequisite belongs to the
        // protocol, not to whichever wrapper remembers.
        //
        // Install-if-absent, so an operator ACL registered before
        // serving survives untouched.
        if let Some(registry) = self.channel_configs() {
            registry.install_rpc_service_defaults(service)?;
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel::<RpcInboundEvent>(1024);

        // Captured before `mode` is consumed below. A protected
        // registration NEVER roster-fans its responses (contract 5, NC2).
        let response_fallback = mode.response_route_fallback();

        // §8a response drainer (the SS impl's seam, extended here — Stage 2
        // slice 2.2): denials + the protected call's TERMINAL ride the
        // bounded `RpcResponseJob` drainer (§2.8's disposition seam);
        // chunks publish inline as before.
        let (resp_tx, resp_rx) = mpsc::channel::<RpcResponseJob>(1024);
        let resp_tx_for_denials = resp_tx.clone();
        let terminal_jobs_for_emit: Option<mpsc::Sender<RpcResponseJob>> =
            (response_fallback == ResponseRouteFallback::DirectOnly).then(|| resp_tx.clone());

        // T1.2 cache — see serve_rpc above for full rationale. The cached
        // value pairs the AEAD-verified target node with the RECEIVING
        // session incarnation — "the record's real `session_id`" the
        // protected emitters carry in their `RpcResponseJob`.
        let origin_node_cache: RpcOriginNodeCache = Arc::new(BoundedLru::new());

        let mesh_for_emit = Arc::clone(self);
        let service_for_emit = service.to_string();
        let server_origin = self.identity_origin_hash();

        // Async response emitter — per-call ordering matters here
        // because the response side is multi-fire (same rationale
        // as serve_rpc_streaming).
        let emit_resp_mesh = Arc::clone(&mesh_for_emit);
        let reply_channels = ReplyChannels::new(service, "serve_rpc_duplex");
        let origin_node_cache_for_emit = Arc::clone(&origin_node_cache);
        let emit_resp: RpcAsyncResponseEmitter =
            Arc::new(move |from_node, caller_origin, call_id, resp| {
                let mesh = Arc::clone(&emit_resp_mesh);
                let reply = reply_channels.get(caller_origin);
                let cached = origin_node_cache_for_emit.get((from_node, caller_origin, call_id));
                // The record's real receiving incarnation (R2-A); `0` only
                // when the bounded route cache already evicted the entry
                // (the documented DirectOnly drop trigger below).
                let receiving_session_id = cached.map(|(_node, session)| session).unwrap_or(0);
                // NC2: a protected response names its authenticated session
                // peer EXPLICITLY — never a cache/origin resolution — while
                // a public response keeps the AV-5 cached hint.
                let target_hint = match response_fallback {
                    ResponseRouteFallback::DirectOnly => Some(from_node),
                    ResponseRouteFallback::RosterOnStaleDirect => {
                        cached.map(|(node, _session)| node)
                    }
                };
                // AV-4 item 4: retire the cached route only on the duplex
                // call's terminal RESPONSE frame (the direct hint for THIS
                // frame was already captured above).
                let terminal = streaming_response_is_terminal(&resp);
                if terminal {
                    origin_node_cache_for_emit.remove((from_node, caller_origin, call_id));
                }
                let terminal_jobs = terminal_jobs_for_emit.clone();
                Box::pin(async move {
                    let Some(CachedReplyChannel {
                        name: reply_channel,
                        hash: reply_channel_hash,
                        stream_id: reply_stream_id,
                    }) = reply
                    else {
                        return false;
                    };
                    let frame = response_frame(server_origin, call_id, &resp);
                    // §2.8 / contract 5: a PROTECTED terminal rides the
                    // bounded `RpcResponseJob` drainer (the SS terminal
                    // path's verbatim disposition semantics) with the
                    // record's REAL `session_id` and the `DirectOnly` route.
                    if terminal {
                        if let Some(jobs) = terminal_jobs.as_ref() {
                            let job = RpcResponseJob {
                                caller_origin,
                                call_id,
                                session_id: receiving_session_id,
                                target_hint,
                                reply_channel,
                                reply_channel_hash,
                                reply_stream_id,
                                payload: frame,
                            };
                            if jobs.try_send(job).is_err() {
                                tracing::warn!(
                                    caller_origin = format!("{:#x}", caller_origin),
                                    call_id,
                                    session_id = receiving_session_id,
                                    "rpc serve_rpc_duplex: response drainer refused the \
                                     protected terminal; the peer observes interruption or its \
                                     deadline (§2.8)"
                                );
                                return false;
                            }
                            return true;
                        }
                    }
                    if let Err(e) = publish_response_waiting(
                        &mesh,
                        caller_origin,
                        call_id,
                        receiving_session_id,
                        target_hint,
                        &reply_channel,
                        reply_channel_hash,
                        reply_stream_id,
                        frame,
                        response_fallback,
                    )
                    .await
                    {
                        tracing::warn!(error = %e,
                            caller_origin = format!("{:#x}", caller_origin),
                            call_id,
                            "rpc serve_rpc_duplex: chunk publish failed");
                        return false;
                    }
                    true
                })
            });

        // Request-direction grant emitter — same coalescing
        // drainer shape as serve_rpc_client_stream.
        let grant_live = Arc::new(std::sync::OnceLock::new());
        let emit_grant = build_request_grant_emitter(
            Arc::clone(&mesh_for_emit),
            service_for_emit.clone(),
            server_origin,
            "serve_rpc_duplex",
            Arc::clone(&grant_live),
        );

        let metrics_handle = self.rpc_metrics_arc().for_service(service);
        // NC1: clone the metrics handle for the bridge's shared callee
        // gate (the denial is emitted by `emit_capability_denial`).
        let metrics_for_bridge = Arc::clone(&metrics_handle);
        let fold = Arc::new(Mutex::new(
            RpcDuplexFold::new(handler as Arc<dyn RpcDuplexHandler>, emit_resp)
                .with_grant_emitter(emit_grant)
                .with_public_calls(PublicStreamOwner::new(
                    self.rpc_public_streams(),
                    MeshNode::publish_stream_id(&ChannelId::new(request_channel.clone())),
                ))
                .with_metrics(metrics_handle),
        ));
        let _ = grant_live.set(fold.lock().call_liveness());
        // Q3/C9 (org-streaming §2.2): `ServeHandle::drop` retires this
        // registration's live PROTECTED streams (Stage 2 slice 2.2 — the
        // DX fold's protected set is fed only by the protected bridge arm).
        let protected_streams = fold.lock().protected_owners();
        #[cfg(any(test, feature = "fixtures"))]
        let test_duplex_fold = Arc::clone(&fold);
        // Test-only second handle on this bridge's dispatcher hand-off
        // (see `ServeHandle::inject_inbound_for_test`).
        #[cfg(any(test, feature = "fixtures"))]
        let test_inbound_tx = tx.clone();
        let dispatcher = inbound_dispatcher(self, service, &metrics_for_bridge, tx);
        // The §8a drainer task (see the note above). Exits when `resp_tx`
        // (held by the emit closure and the bridge's denial path) is gone.
        let response_drain = tokio::spawn(drain_responses(
            Arc::clone(self),
            resp_rx,
            response_fallback,
            "serve_rpc_duplex",
        ));
        // OA2-E0.1: vacant-only register; a duplicate fails without
        // disturbing the incumbent registration.
        let Some(registration_id) = self.register_rpc_inbound(channel_hash, dispatcher) else {
            return Err(ServeError::AlreadyServing(service.to_string()));
        };
        let visibility = mode.visibility();
        // OA2-E0 (Kyra E0 review): publish + self-index BEFORE the
        // bridge is exposed (see serve_rpc_client_stream). The
        // dispatcher only buffers; the bridge drains it LAST.
        self.publish_local_service(service, channel_hash, registration_id, visibility)?;

        // E1.1: the immutable registration the bridge captures — the exact
        // `serve_rpc_unary_impl` construction (contract 5, Stage 2 slice
        // 2.2).
        let reg = Arc::new(match mode {
            ProtectedAdmission::Public => {
                RegisteredRpcService::public(registration_id, Arc::from(service))
            }
            ProtectedAdmission::Protected {
                admission,
                provider_policy,
            } => match RegisteredRpcService::protected(
                registration_id,
                Arc::from(service),
                admission,
                provider_policy,
            ) {
                Ok(reg) => reg,
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
            ProtectedAdmission::OwnerScoped { provider_policy } => {
                RegisteredRpcService::owner_scoped(
                    registration_id,
                    Arc::from(service),
                    provider_policy,
                )
            }
            ProtectedAdmission::Granted { provider_policy } => {
                RegisteredRpcService::granted(registration_id, Arc::from(service), provider_policy)
            }
            ProtectedAdmission::OwnerOrGranted { provider_policy } => {
                RegisteredRpcService::owner_or_granted(
                    registration_id,
                    Arc::from(service),
                    provider_policy,
                )
            }
            ProtectedAdmission::SubnetExported {
                admission,
                export,
                provider_policy,
            } => match RegisteredRpcService::subnet_exported(
                registration_id,
                Arc::from(service),
                admission,
                export,
                provider_policy,
            ) {
                Ok(reg) => reg,
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
            #[cfg(test)]
            ProtectedAdmission::ProtectedRedWitnessDisabled {
                admission,
                provider_policy,
            } => match RegisteredRpcService::protected(
                registration_id,
                Arc::from(service),
                admission,
                provider_policy,
            ) {
                Ok(reg) => reg.with_red_witness_disabled(),
                Err(e) => {
                    self.unregister_rpc_inbound(channel_hash, registration_id);
                    self.rpc_local_services_arc()
                        .remove_if(service, registration_id);
                    return Err(ServeError::InvalidProtectedRegistration(e.to_string()));
                }
            },
        });
        // E1.5 (Kyra #47 B2): the NODE-owned admission replay guard, shared
        // across every protected registration on this node (E1.8).
        let admission_replay = self.rpc_admission_replay_arc();
        let origin_node_cache_for_bridge = Arc::clone(&origin_node_cache);
        let service_for_bridge = service.to_string();
        let mesh_for_bridge = Arc::clone(self);
        let reg_for_bridge = Arc::clone(&reg);
        let replay_for_bridge = Arc::clone(&admission_replay);
        let bridge = tokio::spawn(async move {
            let tag = format!("nrpc:{}", service_for_bridge);
            while let Some(inbound) = rx.recv().await {
                // **R1 gate 5 on this shape too.** The RTC
                // admission decision used to sit on the unary
                // bridge alone, so a provisional caller could
                // invoke a *registered* streaming provider.
                #[cfg(feature = "webrtc")]
                if !mesh_for_bridge.rtc_admission_allows_rpc(&inbound, &service_for_bridge) {
                    continue;
                }
                match reg_for_bridge.admission() {
                    OrgAdmission::PublicAuthenticated => {
                        // NC1: the shared callee preflight — duplex used to skip
                        // may_execute entirely (transport-authenticated but not
                        // capability-authorized).
                        match bridge_preflight(
                            &mesh_for_bridge,
                            &origin_node_cache_for_bridge,
                            &inbound,
                            &service_for_bridge,
                            &tag,
                            &metrics_for_bridge,
                        ) {
                            BridgePreflight::Proceed(frame) => {
                                // Gate-3: a relayed/untrusted caller cannot be issued
                                // secure upload grants (no e2e recipient correlation),
                                // so reject a flow-controlled REQUEST here — BEFORE the
                                // fold — rather than admit it and silently starve it of
                                // grants (partial execution then an unexplained stall).
                                if reject_relayed_flow_controlled_request(
                                    &mesh_for_bridge,
                                    &metrics_for_bridge,
                                    &inbound,
                                    &service_for_bridge,
                                    &tag,
                                ) {
                                    continue;
                                }
                                // AV-1 item 1: authenticated-peer-bound fold drive, on
                                // the preflight's stripped frame (E1.6 / §8).
                                if let Err(e) = fold.lock().apply_inbound(&frame) {
                                    tracing::warn!(error = %e,
                                        "rpc serve_rpc_duplex: fold apply error");
                                }
                            }
                            BridgePreflight::Drop => continue,
                            BridgePreflight::Deny {
                                claimed_origin,
                                call_id,
                            } => {
                                metrics_for_bridge
                                    .capability_denied_total
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                emit_capability_denial(
                                    &mesh_for_bridge,
                                    &service_for_bridge,
                                    claimed_origin,
                                    call_id,
                                    &inbound,
                                )
                                .await;
                                continue;
                            }
                        }
                    }
                    OrgAdmission::OwnerDelegated
                    | OrgAdmission::CrossOrgGranted
                    | OrgAdmission::OwnerOrGranted => {
                        // E1.2 + contract 5 (Stage 2 slice 2.2): the
                        // org-admission gate at the fold-drive seam — §3's
                        // exact-incarnation transaction runs synchronously in
                        // THIS bridge iteration, and an admitted opening
                        // reaches `apply_inbound_admitted` in the same
                        // iteration.
                        admit_and_dispatch_protected_stream(
                            &mesh_for_bridge,
                            &origin_node_cache_for_bridge,
                            &inbound,
                            &service_for_bridge,
                            &tag,
                            &metrics_for_bridge,
                            &reg_for_bridge,
                            &replay_for_bridge,
                            crate::adapter::net::behavior::org_call::RpcCallShape::Duplex,
                            &fold,
                            &resp_tx_for_denials,
                        )
                        .await;
                    }
                }
            }
        });
        Ok(ServeHandle {
            channel_hash,
            registration_id,
            service: service.to_string(),
            _bridge: bridge,
            _response_drain: Some(response_drain),
            mesh: Arc::clone(self),
            protected_streams: Some(protected_streams),
            #[cfg(any(test, feature = "fixtures"))]
            test_streaming_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_request_fold: None,
            #[cfg(any(test, feature = "fixtures"))]
            test_duplex_fold: Some(test_duplex_fold),
            #[cfg(any(test, feature = "fixtures"))]
            test_inbound: Some(test_inbound_tx),
            #[cfg(test)]
            origin_node_cache: origin_node_cache.clone(),
        })
    }

    /// Duplex variant of [`Self::call`]. Returns a
    /// [`DuplexCallRaw`] handle with both upload (`send`,
    /// `finish_sending`) and download (`next`, or impl
    /// `futures::Stream`) surfaces. Use `into_split` to peel off
    /// the two halves for the "encoder task + decoder task"
    /// shape.
    ///
    /// Initial REQUEST sets BOTH `FLAG_RPC_CLIENT_STREAMING_REQUEST`
    /// AND `FLAG_RPC_STREAMING_RESPONSE`. Lazy publish — the
    /// initial REQUEST flies on the first `send` (or on
    /// `finish_sending` for the zero-item degenerate path).
    ///
    /// Bidi streaming plan (Phase D).
    pub async fn call_duplex(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        opts: CallOptions,
    ) -> Result<DuplexCallRaw, RpcError> {
        // C11 (slices 2.1 + row 5): `call_duplex` ACCEPTS an
        // `org_proof_intent` and mints a DUPLEX call proof (kind 3) LAZILY —
        // over the finalized initial REQUEST at the first `send`/
        // `finish_sending` (contract 2: the signed opening binds the opening
        // request INCLUDING its body, and the initial REQUEST's body IS the
        // first chunk). The intent's local refusals still fail HERE, at the
        // call — the pinned-provider clause first (it would disclose the
        // credential), then the capability/TTL clauses — exactly as the eager
        // mints' do; `JustOpened` drop still sends (and signs) nothing.
        if let Some(intent) = opts.org_proof_intent.as_ref() {
            check_provider_binding(self, target_node_id, intent)?;
            validate_org_proof_intent(intent, service)?;
        }
        // Same deadlock guard as `call_client_stream`: Some(0)
        // means "send must await a credit that can never arrive"
        // because the initial REQUEST is lazy.
        if matches!(opts.request_window_initial, Some(0)) {
            return Err(RpcError::Codec {
                direction: CodecDirection::Encode,
                message: "request_window_initial must be None or >= 1; Some(0) deadlocks send"
                    .to_string(),
            });
        }
        // §31 — the DOWNLOAD direction needs the same guard, and
        // `call_duplex` only had the upload one. `call_streaming` rejects
        // `stream_window_initial == Some(0)` up front; duplex validated the
        // upload window and then emitted `nrpc-stream-window-initial: 0`
        // verbatim. The server's response pump awaits one credit per chunk
        // and the caller's auto-grant only fires on CONSUMED chunks, so the
        // first chunk can never be delivered: a hung call plus a server-side
        // pump and semaphore held until the deadline.
        if matches!(opts.stream_window_initial, Some(0)) {
            return Err(RpcError::Codec {
                direction: CodecDirection::Encode,
                message:
                    "stream_window_initial must be None or >= 1; Some(0) deadlocks the response pump"
                        .to_string(),
            });
        }
        // T1.3: per-service route cache (see PERF_AUDIT
        // 2026-05-19). One DashMap::get + Arc::clone instead of
        // 2 format! + 2 ChannelName::new + xxhash per call.
        let route = self.rpc_route_or_no_route(target_node_id, service)?;
        let self_origin = self.identity_origin_hash();
        // CANCEL-02: own the token's registry entry from the first setup
        // step until the stream's cancel watcher takes it over, so a failed
        // or dropped constructor releases it.
        let cancel_lease = CancelLease::new(self.cancel_registry(), opts.cancel_token.unwrap_or(0));
        until_cancelled(
            self,
            &opts,
            self.ensure_reply_subscription(
                target_node_id,
                service,
                route.reply_channel.clone(),
                route.reply_hash,
            ),
        )
        .await?;

        let call_id = mint_random_call_id();
        let pending = self.rpc_client_pending();
        let (chunks_rx, grant_rx, send_terminal) =
            pending.register_duplex_latched(call_id, target_node_id);
        pending.bind_streams(
            call_id,
            route.request_stream_id,
            route.reply_stream_id,
            self.peer_session_id(target_node_id),
        );

        let mut initial_flags = FLAG_RPC_CLIENT_STREAMING_REQUEST | FLAG_RPC_STREAMING_RESPONSE;
        let mut initial_headers: Vec<(String, Vec<u8>)> = Vec::new();
        if let Some(tc) = opts.trace_context.as_ref() {
            initial_flags |= FLAG_RPC_PROPAGATE_TRACE;
            initial_headers.extend(build_trace_headers(tc));
        }
        if let Some(window) = opts.request_window_initial {
            initial_headers.push((
                HEADER_NRPC_REQUEST_WINDOW_INITIAL.to_string(),
                window.to_string().into_bytes(),
            ));
        }
        let stream_window = opts.stream_window();
        initial_headers.push((
            HEADER_NRPC_STREAM_WINDOW_INITIAL.to_string(),
            stream_window.to_string().into_bytes(),
        ));
        initial_headers.extend(opts.request_headers.iter().cloned());

        let credit_sem = opts
            .request_window_initial
            .map(|n| Arc::new(tokio::sync::Semaphore::new(n as usize)));
        let grant_pump = credit_sem
            .as_ref()
            .map(|sem| spawn_request_grant_pump(sem, grant_rx));

        let deadline_ns = opts.deadline.map(instant_to_unix_nanos).unwrap_or(0);
        let observer = StreamingObserverState::new(Arc::clone(self), target_node_id, service, 0);
        // Cancel keep-alive lives on the shared Arc<DuplexInner>
        // so it survives into_split — the watcher exits only when
        // BOTH the sink AND stream halves drop, matching the
        // existing CANCEL-on-drop semantics.
        let cancel_keep_alive =
            arm_stream_cancel(self, &opts, &pending, call_id, credit_sem.as_ref());
        cancel_lease.transfer();
        // This handle may be dropped by a foreign thread — a Python
        // object freed by GC, an FFI release — so record the runtime now,
        // while we are certainly on one.
        remember_cancel_publish_runtime();
        let inner = Arc::new(DuplexInner {
            mesh: Arc::clone(self),
            target_node_id,
            request_channel: route.request_channel.clone(),
            request_channel_hash: route.request_channel_hash,
            request_stream_id: route.request_stream_id,
            self_origin,
            call_id,
            deadline_ns,
            initial_sent: std::sync::atomic::AtomicBool::new(false),
            clean_close: std::sync::atomic::AtomicBool::new(false),
            send_terminal,
            observer,
            _cancel_keep_alive: Some(cancel_keep_alive),
        });
        let sink = DuplexSink {
            inner: Arc::clone(&inner),
            service: service.to_string(),
            initial_headers,
            initial_flags,
            org_proof_intent: opts.org_proof_intent,
            deadline_ns,
            credit_sem,
            grant_pump,
            state: ClientStreamState::JustOpened,
        };
        let stream = DuplexStream {
            inner,
            chunks_rx,
            expiry: stream_expiry(opts.deadline),
            done: false,
            stream_window: Some(stream_window),
            grant_pending: 0,
        };
        Ok(DuplexCallRaw { sink, stream })
    }

    /// Streaming variant of [`Self::call`]. Returns an
    /// [`RpcStream`] that yields chunks (as `Result<Bytes, RpcError>`)
    /// until the server closes the stream.
    ///
    /// Sets `FLAG_RPC_STREAMING_RESPONSE` on the request so the
    /// server's streaming fold knows to expect multi-fire emits.
    /// Same lazy reply-subscription + direct-unicast REQUEST
    /// as the unary `call` path.
    ///
    /// Cancellation: dropping the returned `RpcStream` emits a
    /// CANCEL to the server (best-effort) and discards any
    /// in-flight chunks.
    pub async fn call_streaming(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
    ) -> Result<RpcStream, RpcError> {
        // `stream_window_initial = Some(0)` would deadlock the
        // RESPONSE direction by default: server's pump awaits one
        // credit per chunk, the caller's auto-grant only fires on
        // consumed chunks, and the first chunk can never be
        // delivered. `None` means "unbounded credit"; any positive
        // value opts into flow control. Reject up front — symmetric
        // with the request-direction guard in `call_client_stream`.
        if matches!(opts.stream_window_initial, Some(0)) {
            return Err(RpcError::Codec {
                direction: CodecDirection::Encode,
                message: "stream_window_initial must be None or >= 1; Some(0) deadlocks the response pump"
                    .to_string(),
            });
        }
        // T1.3: per-service route cache. One DashMap::get + Arc::clone
        // on the hot path instead of 2 format! + 2 ChannelName::new +
        // xxhash per call.
        let route = self.rpc_route_or_no_route(target_node_id, service)?;
        let self_origin = self.identity_origin_hash();
        // CANCEL-02: own the token's registry entry from the first setup
        // step until the stream's cancel watcher takes it over, so a failed
        // or dropped constructor releases it.
        let cancel_lease = CancelLease::new(self.cancel_registry(), opts.cancel_token.unwrap_or(0));
        until_cancelled(
            self,
            &opts,
            self.ensure_reply_subscription(
                target_node_id,
                service,
                route.reply_channel.clone(),
                route.reply_hash,
            ),
        )
        .await?;

        let call_id = mint_random_call_id();
        let pending = self.rpc_client_pending();
        // S-4 part 2: bind the pending entry to the wire-session
        // peer the request is dispatched to. The fold's deliver
        // gate rejects RESPONSE frames whose from_node doesn't
        // match, so a leaked call_id alone can't spoof a reply.
        let rx = pending.register_streaming(call_id, target_node_id);
        pending.bind_streams(
            call_id,
            route.request_stream_id,
            route.reply_stream_id,
            self.peer_session_id(target_node_id),
        );

        // Build the REQUEST: STREAMING_RESPONSE flag plus optional
        // trace-context headers / propagate-trace flag, same as
        // unary `call`. Plus the optional flow-control header
        // (`nrpc-stream-window-initial`), from
        // `CallOptions::stream_window_initial` or the default.
        let mut flags = FLAG_RPC_STREAMING_RESPONSE;
        let mut headers = Vec::new();
        if let Some(tc) = opts.trace_context.as_ref() {
            flags |= FLAG_RPC_PROPAGATE_TRACE;
            headers.extend(build_trace_headers(tc));
        }
        headers.push((
            HEADER_NRPC_STREAM_WINDOW_INITIAL.to_string(),
            opts.stream_window().to_string().into_bytes(),
        ));
        // Append caller-supplied request headers (Phase 9b — same
        // semantics as the unary `call` path).
        headers.extend(opts.request_headers.iter().cloned());
        let mut req = RpcRequestPayload {
            service: service.to_string(),
            deadline_ns: opts.deadline.map(instant_to_unix_nanos).unwrap_or(0),
            flags,
            headers,
            body: payload.clone(),
        };
        if let Err(e) = check_wire_bounds(&req) {
            pending.cancel(call_id);
            return Err(e);
        }
        // C11 (slice 1.6): `call_streaming` accepts an `org_proof_intent` and
        // mints a STREAMING call proof (kind = server-streaming) bound to the
        // exact session this call rides (§1.3) — through the shared
        // finalization helper ([`attach_signed_admission`], the unary `call`'s
        // verbatim block: pinned-entity binding, exactly-one-header
        // discipline, the finalized wire bounds and the one-packet
        // measurement) with the shape and the receiving session's Noise
        // handshake hash threaded through. A streaming mint without a binding
        // (a hand-built session) fails LOCAL, fail-closed.
        let relay = match opts.org_proof_intent.as_ref() {
            Some(intent) => {
                check_provider_binding(self, target_node_id, intent)?;
                attach_signed_admission(
                    self,
                    target_node_id,
                    call_id,
                    intent,
                    &mut req,
                    RpcCallShape::ServerStreaming,
                )?
            }
            None => PendingRelay(None),
        };
        let meta = EventMeta::new(DISPATCH_RPC_REQUEST, 0, self_origin, call_id, 0);
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + RPC_ROUTE_V1_SIZE + req.body.len() + 32);
        buf.extend_from_slice(&meta.to_bytes());
        encode_rpc_route(&mut buf, route.request_channel_hash);
        req.encode_into(&mut buf);

        let payload_bytes = Bytes::from(buf);
        let published = until_cancelled(
            self,
            &opts,
            publish_upload_frame(
                self,
                target_node_id,
                route.request_channel_hash,
                route.request_stream_id,
                &payload_bytes,
                UploadCall {
                    terminal: None,
                    deadline_ns: req.deadline_ns,
                    started: Instant::now(),
                },
            ),
        )
        .await;
        if let Err(e) = published {
            pending.cancel(call_id);
            return Err(e);
        }
        relay.sent(self);

        let request_bytes_len = payload_bytes.len() as u32;
        // Cancel keep-alive lives on the returned RpcStream so the
        // watcher exits cleanly when the stream drops without cancel.
        let cancel_keep_alive = arm_stream_cancel(self, &opts, &pending, call_id, None);
        cancel_lease.transfer();
        // See `remember_cancel_publish_runtime` — a stream handed to a
        // binding can be dropped off-runtime.
        remember_cancel_publish_runtime();
        Ok(RpcStream {
            mesh: Arc::clone(self),
            target_node_id,
            request_channel: route.request_channel.clone(),
            // PERF_AUDIT §3.10 — cache the channel hash + stream
            // id from `route` so per-chunk grants in `poll_next`
            // don't re-run `ChannelId::new` + xxh3.
            request_channel_hash: route.request_channel_hash,
            request_stream_id: route.request_stream_id,
            self_origin,
            call_id,
            deadline_ns: opts.deadline.map(instant_to_unix_nanos).unwrap_or(0),
            expiry: stream_expiry(opts.deadline),
            inner: rx,
            done: false,
            stream_window: Some(opts.stream_window()),
            grant_pending: 0,
            _cancel_keep_alive: cancel_keep_alive,
            observer: StreamingObserverState::new(
                Arc::clone(self),
                target_node_id,
                service,
                request_bytes_len,
            ),
        })
    }

    /// Find every node currently advertising `service` via the
    /// `nrpc:<service>` capability tag. Returns node IDs in
    /// roster order; the caller picks one (or use [`Self::call_service`]
    /// for the round-robin shortcut).
    ///
    /// Pre-Phase 2: requires the target nodes to have called
    /// `serve_rpc` AND `announce_capabilities` so the
    /// `nrpc:<service>` tag has propagated through capability
    /// announcements. The local node's own services are NOT
    /// automatically included (callers don't typically invoke
    /// themselves via the network — for in-process invocation,
    /// the user has the handler directly).
    pub fn find_service_nodes(&self, service: &str) -> Vec<u64> {
        use crate::adapter::net::behavior::capability::CapabilityFilter;
        use crate::adapter::net::behavior::fold::capability_bridge;
        let tag = format!("nrpc:{service}");
        let filter = CapabilityFilter::default().require_tag(tag);
        capability_bridge::find_nodes_matching(self.capability_fold(), &filter)
    }

    /// The providers of `service` that match every one of `selectors`: on
    /// the contract version, or with the schema fingerprint, each names.
    /// With no selector this is [`Self::find_service_nodes`].
    ///
    /// This is the lookup a service-name call applies when its request
    /// carries a selector header ([`ServiceSelector::header`]). A service
    /// served to an organization announces no description, so it matches
    /// no selector.
    pub fn find_service_nodes_matching(
        &self,
        service: &str,
        selectors: &[ServiceSelector],
    ) -> Vec<u64> {
        use crate::adapter::net::behavior::capability::CapabilityFilter;
        use crate::adapter::net::behavior::fold::capability_bridge;
        // One filter: a provider must carry the service's tag and every
        // selector's.
        let filter = selectors.iter().fold(
            CapabilityFilter::default().require_tag(format!("nrpc:{service}")),
            |filter, selector| filter.require_tag(selector.tag(service)),
        );
        capability_bridge::find_nodes_matching(self.capability_fold(), &filter)
    }

    /// What `node_id` announces about its `service`
    /// (`behavior::service_descriptor`): its schemas, its codec, its
    /// contract and its schema fingerprint. `None` when this node holds no
    /// announcement from `node_id`, or the announcement does not carry the
    /// service. A service announced with no description reads back as the
    /// default value.
    ///
    /// **A claim, not a guarantee**: the provider wrote it, and nothing
    /// checked it against the handler. As capability parts a service and
    /// its schemas arrive separately, so a description can be partial for a
    /// moment; [`AnnouncedService::fingerprint_matches`] says whether what
    /// is held is whole.
    pub fn service_descriptor(&self, node_id: u64, service: &str) -> Option<AnnouncedService> {
        use crate::adapter::net::behavior::fold::capability_bridge;
        let caps =
            capability_bridge::synthesize_capability_set_if_known(self.capability_fold(), node_id)?;
        AnnouncedService::read(service, &caps)
    }

    /// What each provider of `service` announces about it, by node id.
    /// Providers are reported as they are and never merged: two that
    /// disagree appear as two different descriptions.
    pub fn service_descriptors(&self, service: &str) -> Vec<(u64, AnnouncedService)> {
        let mut providers = self.find_service_nodes(service);
        providers.sort_unstable();
        providers
            .into_iter()
            .filter_map(|node| Some((node, self.service_descriptor(node, service)?)))
            .collect()
    }

    /// Every service `node_id` announces, by name, with what each declares.
    /// Empty when this node holds no announcement from `node_id`.
    pub fn node_services(&self, node_id: u64) -> Vec<(String, AnnouncedService)> {
        use crate::adapter::net::behavior::fold::capability_bridge;
        capability_bridge::synthesize_capability_set_if_known(self.capability_fold(), node_id)
            .map(|caps| AnnouncedService::read_all(&caps))
            .unwrap_or_default()
    }

    /// Every node publicly advertising `nrpc:<service>` whose announcement
    /// carries a currently valid verified owner projection, with candidate
    /// and owner sampled from ONE capability-fold snapshot
    /// (SUBNET_AUTH_SDK_PLAN.md R1).
    ///
    /// This is the discovery read behind `OrgClient::call_exported`: a
    /// subnet-exported registration announces on the public plane
    /// ([`CapabilityVisibility::Public`]), so the caller derives its
    /// authority relation from the VERIFIED owner org — never from a
    /// caller-claimed or separately-read value. Calling
    /// [`Self::find_service_nodes`] and `owner_org_for` as two reads could
    /// pair a live candidate with a projection a floor retraction or
    /// announcement replacement already killed; the underlying
    /// one-snapshot query makes that tear unrepresentable.
    ///
    /// Unowned public candidates are not returned — they are ordinary
    /// public services, not exported-plane candidates. Neither is a
    /// candidate whose owner certificate has expired since ingest
    /// (DISC-05): the projection carries the cert's deadline and the
    /// query judges it against the current time, so verified ownership
    /// lapses with the cert rather than with the announcement. A candidate node
    /// without a live AEAD entity pin is dropped: without the pin it has
    /// no entity-layer identity to authorize against, and org-protected
    /// RPC is direct-session-only regardless (OA2-E0.3). Results are in
    /// ascending provider-`EntityId` order — deterministic, load-blind;
    /// no sensing or load balancing is consulted.
    ///
    /// **The live pin must equal the entity the projection was verified
    /// for** (review-10 P1-1). The fold query returns the exact
    /// publisher, so this seam does not resolve `NodeId → EntityId` and
    /// trust the answer: it resolves, compares, and drops the candidate
    /// on any mismatch. A node id is the low 8 bytes of an entity id, so
    /// two distinct entities can present the same one; peer death clears
    /// pin and fold record separately, and a fresh direct announcement
    /// installs its pin before applying its fold record. Without this
    /// equality a caller could disclose a request-bound signed
    /// organization proof and its capability grant to an entity that
    /// never published the sampled owned capability.
    ///
    /// [`CapabilityVisibility::Public`]: crate::adapter::net::org_admission_gate::CapabilityVisibility::Public
    pub fn public_owned_service_providers(&self, service: &str) -> Vec<PublicOwnedProvider> {
        use crate::adapter::net::behavior::fold::capability_bridge;
        let tag = format!("nrpc:{service}");
        let mut out: Vec<PublicOwnedProvider> =
            capability_bridge::public_owned_providers(self.capability_fold(), &tag)
                .into_iter()
                .filter_map(|publisher| {
                    let pinned = self.peer_entity_id(publisher.node_id)?;
                    // Fail closed on a pin that names a different entity
                    // than the one whose owner cert was verified. Not a
                    // liveness check — an identity check.
                    if pinned != publisher.member {
                        tracing::debug!(
                            node_id = format!("{:#x}", publisher.node_id),
                            "dropping exported candidate: the live session pin names a \
                             different entity than the verified ownership projection"
                        );
                        return None;
                    }
                    Some(PublicOwnedProvider {
                        provider: pinned,
                        owner_org: publisher.owner_org,
                    })
                })
                .collect();
        out.sort_unstable_by(|a, b| a.provider.as_bytes().cmp(b.provider.as_bytes()));
        out
    }

    /// Issue an RPC call to `service`, picking one node from
    /// those advertising the `nrpc:<service>` tag in the local
    /// capability index according to `opts.routing_policy`.
    ///
    /// Returns `RpcError::NoRoute` if no nodes advertise the
    /// service (or if `opts.filter_unhealthy` is set and every
    /// candidate is unavailable per the local `ProximityGraph`).
    pub async fn call_service(
        self: &Arc<Self>,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
    ) -> Result<RpcReply, RpcError> {
        let candidates = self.routable_service_candidates(service, &opts)?;
        let target = self.select_target(&candidates, &opts.routing_policy);
        self.call(target, service, payload, opts).await
    }

    /// [`Self::call_service`] with ONE exact-provider readiness capture
    /// applied to the choice of target (sensing plan S2;
    /// SENSING_OLB_COMPLETION_PLAN B.2).
    ///
    /// The candidate set is exactly [`Self::call_service`]'s: discovery,
    /// health filtering, and public `may_execute` or protected exact-proof
    /// authorization all run first, so sensing can never select a provider
    /// the caller is not authorized to reach. Sensing then only chooses among
    /// those candidates (the rule is the private `sensed_service_target`):
    ///
    /// 1. the best-ranked `viable_order` provider that is a candidate, if any;
    /// 2. otherwise the routing policy over the candidates NOT in
    ///    `not_ready`;
    /// 3. otherwise (every candidate sensed not-ready) the routing policy over
    ///    all of them. Readiness evidence is about one instant and never
    ///    leaves a call without a target.
    ///
    /// Exactly one target is invoked, exactly once. A provider-side admission
    /// denial or any post-dispatch failure is returned as-is, never retried
    /// against the next candidate: execution may already have happened.
    ///
    /// The capture is the caller's, as plain node ids. This derives no
    /// interest, acquires no lease and reads no sensing state.
    pub async fn call_service_sensed(
        self: &Arc<Self>,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
        viable_order: &[u64],
        not_ready: &std::collections::HashSet<u64>,
    ) -> Result<RpcReply, RpcError> {
        let candidates = self.routable_service_candidates(service, &opts)?;
        let target = sensed_service_target(&candidates, viable_order, not_ready, |pool| {
            self.select_target(pool, &opts.routing_policy)
        });
        self.call(target, service, payload, opts).await
    }

    /// [`Self::call_service_streaming`] with the target chosen as in
    /// [`Self::call_service_sensed`]. Same unary-only refusal of an org proof
    /// intent, raised before any discovery.
    pub async fn call_service_streaming_sensed(
        self: &Arc<Self>,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
        viable_order: &[u64],
        not_ready: &std::collections::HashSet<u64>,
    ) -> Result<RpcStream, RpcError> {
        if opts.org_proof_intent.is_some() {
            return Err(streaming_org_intent_refusal());
        }
        let candidates = self.routable_service_candidates(service, &opts)?;
        let target = sensed_service_target(&candidates, viable_order, not_ready, |pool| {
            self.select_target(pool, &opts.routing_policy)
        });
        self.call_streaming(target, service, payload, opts).await
    }

    /// The providers of `service` a call carrying `request_headers` may be
    /// routed to, before health and authorization: every node advertising
    /// `nrpc:<service>`, narrowed to those matching the selectors the
    /// headers carry ([`ServiceSelector`]), if any. Never empty on `Ok`.
    ///
    /// Anything that picks a target for a service-name call starts here,
    /// so a caller that named a contract cannot reach a provider on
    /// another through a path that resolved providers on its own. The two
    /// ways to find nobody are told apart: nobody serves the service, or
    /// providers exist and none matches (the reason then begins with
    /// [`SELECTOR_MISMATCH_REASON`]).
    pub fn service_nodes_for_call(
        &self,
        service: &str,
        request_headers: &[(String, Vec<u8>)],
    ) -> Result<Vec<u64>, RpcError> {
        let candidates = self.service_candidates(service, request_headers, None)?;
        Ok(candidates.into_iter().map(|(node, _)| node).collect())
    }

    /// [`Self::service_nodes_for_call`], each node with whether its
    /// announcement lets `caller` execute the service, read together.
    fn service_candidates(
        &self,
        service: &str,
        request_headers: &[(String, Vec<u8>)],
        caller: Option<u64>,
    ) -> Result<Vec<(u64, bool)>, RpcError> {
        // A call that names no selector is narrowed by none.
        let selectors = ServiceSelector::from_headers(request_headers);
        let selector_tags: Vec<String> = selectors.iter().map(|s| s.tag(service)).collect();
        let found = crate::adapter::net::behavior::fold::capability_bridge::service_candidates(
            self.capability_fold(),
            &format!("nrpc:{service}"),
            &selector_tags,
            caller,
        );
        if found.serving == 0 {
            return Err(RpcError::NoRoute {
                target: 0,
                reason: format!(
                    "no nodes advertise `nrpc:{service}` (have any servers \
                     for this service called serve_rpc + announce_capabilities?)"
                ),
            });
        }
        if found.nodes.is_empty() {
            let wanted: Vec<String> = selectors.iter().map(ToString::to_string).collect();
            return Err(RpcError::NoRoute {
                target: 0,
                reason: format!(
                    "{SELECTOR_MISMATCH_REASON}: {} node(s) advertise \
                     `nrpc:{service}`, none with {}",
                    found.serving,
                    wanted.join(" and "),
                ),
            });
        }
        Ok(found.nodes)
    }

    /// The candidate set every service-name call routes over (S2a): the
    /// nodes advertising `nrpc:<service>`, health-filtered, sorted, and
    /// authorized for THIS call: protected → the exact pinned provider the
    /// proof binds; public → the caller-side `may_execute` gate. It is never
    /// empty on `Ok`.
    ///
    /// One helper, so the unsensed and sensed verbs, unary and streaming,
    /// cannot disagree about who is a legitimate target.
    fn routable_service_candidates(
        &self,
        service: &str,
        opts: &CallOptions,
    ) -> Result<Vec<u64>, RpcError> {
        // A protected call is not judged by the announcement (see below).
        let caller = opts.org_proof_intent.is_none().then(|| self.node_id());
        let mut candidates = self.service_candidates(service, &opts.request_headers, caller)?;

        // Health filtering. Skip candidates the proximity graph
        // marks unhealthy (`!is_available()`). Candidates with no
        // proximity entry at all are KEPT — absence of evidence
        // is not evidence of unhealth, and a freshly-announced
        // service shouldn't be filtered just because pingwaves
        // haven't propagated yet.
        //
        // The proximity graph is keyed by GRAPH id — the node id,
        // zero-padded little-endian (`node_id_to_graph_id`) — not by
        // the Ed25519 entity id. SEL-01: looking candidates up by
        // entity id missed every populated entry, so unhealthy
        // candidates were kept (and `LowestLatency` below fell back to
        // the smallest id instead of measured latency).
        if opts.filter_unhealthy {
            let proximity = self.proximity_graph();
            candidates.retain(|(node_id, _)| {
                match proximity.get_node(&Self::proximity_key(*node_id)) {
                    Some(node) => node.is_available(),
                    None => true, // no proximity data → keep
                }
            });
            if candidates.is_empty() {
                return Err(RpcError::NoRoute {
                    target: 0,
                    reason: format!(
                        "every node advertising `nrpc:{service}` is marked \
                         unhealthy by the local proximity graph",
                    ),
                });
            }
        }

        // In id order, which `service_candidates` promises: consistent-hash
        // policies (Sticky) and the LowestLatency fallback need an order
        // that does not change from call to call.

        // OA-2 authority split (Kyra #47 final): the caller's authorization for a
        // PROTECTED call is the org proof the PROVIDER's live admission gate
        // verifies — NOT the legacy `may_execute` announcement allow-list. Branch
        // the candidate authorization on the intent so protected routing is
        // semantically consistent with a direct protected `call()`:
        //
        //   * protected (`Some` intent) → do NOT apply `may_execute`. A legacy
        //     allow-list that excludes the caller must not delete a valid
        //     protected provider (the caller's authority is the proof, not the
        //     announcement). Keep ONLY the candidate that IS the exact pinned
        //     provider the proof binds — it already advertises `nrpc:<service>`
        //     (else it wouldn't be a `find_service_nodes` candidate), and its own
        //     org gate is the authority. Fail LOCALLY if the bound provider isn't
        //     advertising, rather than minting a proof for a peer that can't be
        //     selected. `call` re-checks the binding (defense in depth).
        //   * public (`None`) → the existing v0.4 caller-side `may_execute` gate,
        //     unchanged (permissive announcements admit any caller). See
        //     `docs/internal/plans/CAPABILITY_AUTH_PLAN.md` §3.
        //
        // Health filtering has already run above; this filtering precedes
        // `select_target` so routing never picks a peer the call would only
        // reject afterward.
        if let Some(intent) = opts.org_proof_intent.as_ref() {
            candidates
                .retain(|(node, _)| self.peer_entity_id(*node).as_ref() == Some(&intent.provider));
            if candidates.is_empty() {
                return Err(RpcError::Codec {
                    direction: CodecDirection::Encode,
                    message: format!(
                        "org admission: no advertising candidate for `nrpc:{service}` matches \
                         the proof's bound provider"
                    ),
                });
            }
        } else {
            let any_candidate = candidates[0].0;
            candidates.retain(|(_, admitted)| *admitted);
            if candidates.is_empty() {
                return Err(RpcError::CapabilityDenied {
                    // No authorized target; surface one of the originally-
                    // advertised candidates so the caller can correlate the
                    // denial with a real peer.
                    target: any_candidate,
                    capability: service.to_string(),
                });
            }
        }

        Ok(candidates.into_iter().map(|(node, _)| node).collect())
    }

    /// Capability-routed server-streaming call. Same routing as
    /// [`call_service`] — capability-fold lookup, health filter,
    /// routing-policy sort, capability-auth gate, target selection —
    /// but the terminal step is [`call_streaming`] instead of
    /// [`call`]. Returns the substrate's `RpcStream` so callers can
    /// drive an `async for chunk in stream:` loop.
    ///
    /// Use cases: an agent invoking a long-running tool that emits
    /// progress + a terminal result, a fan-out subscriber that wants
    /// streaming chunks from whatever node currently advertises the
    /// service, any consumer that today reaches for
    /// `find_service_nodes` → manual target selection → `call_streaming`
    /// and ends up re-implementing the cap-auth gate `call_service`
    /// already enforces.
    ///
    /// Honors `CallOptions::cancel_token` (v3) and
    /// `CallOptions::deadline` exactly like `call_streaming`.
    ///
    /// [`call_service`]: Self::call_service
    /// [`call_streaming`]: Self::call_streaming
    /// [`call`]: Self::call
    pub async fn call_service_streaming(
        self: &Arc<Self>,
        service: &str,
        payload: Bytes,
        opts: CallOptions,
    ) -> Result<RpcStream, RpcError> {
        // Org admission is unary-only (E1.8): reject a proof intent at the TOP,
        // BEFORE discovery / target selection (Kyra #47 tail). Falling through to
        // `find_service_nodes` + `select_target` would advance round-robin /
        // consistent-hash routing state (or surface an unrelated NoRoute) before
        // the promised unary-only failure — a caller error must not perturb
        // routing.
        if opts.org_proof_intent.is_some() {
            return Err(streaming_org_intent_refusal());
        }
        // Same candidate set as `call_service` (S2a). The org-intent branch
        // inside the helper is unreachable here: refused above.
        let candidates = self.routable_service_candidates(service, &opts)?;
        let target = self.select_target(&candidates, &opts.routing_policy);
        self.call_streaming(target, service, payload, opts).await
    }

    /// Select a single target from `candidates` according to
    /// `policy`. Caller has already ensured `candidates` is
    /// non-empty and sorted (so `Sticky` is consistent across
    /// calls).
    fn select_target(&self, candidates: &[u64], policy: &RoutingPolicy) -> u64 {
        match policy {
            RoutingPolicy::RoundRobin => {
                // `fetch_add(1)` on a dedicated cursor — NOT a
                // `load(call_id)` — so two concurrent
                // `call_service` invocations always observe
                // distinct values and pick distinct targets.
                let n = self
                    .rpc_round_robin_cursor_arc()
                    .fetch_add(1, Ordering::Relaxed);
                candidates[(n as usize) % candidates.len()]
            }
            RoutingPolicy::Random => {
                // Lightweight RNG via a fresh fetch_add (same
                // counter, separate per-call value) mixed through
                // xxh3. Sufficient for load distribution;
                // not cryptographically random.
                let n = self
                    .rpc_round_robin_cursor_arc()
                    .fetch_add(1, Ordering::Relaxed);
                let mixed = xxhash_rust::xxh3::xxh3_64(&n.to_le_bytes());
                candidates[(mixed as usize) % candidates.len()]
            }
            RoutingPolicy::Sticky { key } => {
                // Consistent-hash to a position in the (sorted)
                // candidate list. Same key + same candidate set =
                // same target. A change to the candidate set
                // (server failover) reshuffles roughly 1/N of keys.
                let h = xxhash_rust::xxh3::xxh3_64(&key.to_le_bytes());
                candidates[(h as usize) % candidates.len()]
            }
            RoutingPolicy::LowestLatency => {
                // Walk candidates, look each up in the proximity
                // graph by its graph id (`proximity_key`, SEL-01),
                // pick the smallest `latency_us`. Candidates without
                // a proximity entry (no observed pingwave yet) are
                // treated as `u64::MAX` so they sort to the bottom —
                // a known-fast node beats an unknown one.
                //
                // Determinism on tie / no-data: `best_node` starts
                // at `candidates[0]` (the lexicographically first
                // sorted candidate), so all-ties or all-unknown
                // collapse to that consistent fallback.
                let proximity = self.proximity_graph();
                let mut best_node = candidates[0];
                let mut best_latency = u64::MAX;
                for &node_id in candidates {
                    let lat = proximity
                        .get_node(&Self::proximity_key(node_id))
                        .map(|n| n.latency_us)
                        .unwrap_or(u64::MAX);
                    if lat < best_latency {
                        best_latency = lat;
                        best_node = node_id;
                    }
                }
                best_node
            }
        }
    }

    /// Can this node address `service` on `target` at all? Keeps
    /// the R1 witness from racing service discovery.
    /// Can this node address `service` on `target` at all?
    #[cfg(any(test, feature = "fixtures"))]
    pub fn publish_rpc_request_unsubscribed_is_routable(
        self: &Arc<Self>,
        service: &str,
        target_node_id: u64,
    ) -> bool {
        self.rpc_route_or_no_route(target_node_id, service).is_ok()
    }

    /// [`Self::publish_rpc_request_unsubscribed`] with a
    /// **caller-selected `call_id`** (Kyra's seam).
    ///
    /// Call ids are sender-controlled on the wire, so a witness
    /// must be able to choose one: reusing a call id across a
    /// reconnection is exactly the R2-A schedule.
    #[cfg(any(test, feature = "fixtures"))]
    pub async fn kyra_publish_fixed_request(
        self: &Arc<Self>,
        call_id: u64,
        target_node_id: u64,
        service: &str,
        body: Bytes,
    ) -> Result<(), AdapterError> {
        self.publish_rpc_request_with_call_id(target_node_id, service, body, Some(call_id))
            .await
    }

    /// Publish an nRPC REQUEST **without** subscribing a reply
    /// channel (R1 witness seam).
    ///
    /// This is the hostile sender Kyra describes: the ordinary
    /// client sets up its reply subscription first, and for a
    /// provisional peer that subscription is refused at gate 3 — so
    /// the ordinary API can never show whether the *serve* bridges
    /// gate anything. Publishing the request directly is what a
    /// sender who does not care about the reply does, and handler
    /// invocation is the effect the gate must prevent.
    #[cfg(any(test, feature = "fixtures"))]
    pub async fn publish_rpc_request_unsubscribed(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        body: Bytes,
    ) -> Result<(), AdapterError> {
        self.publish_rpc_request_with_call_id(target_node_id, service, body, None)
            .await
    }

    #[cfg(any(test, feature = "fixtures"))]
    async fn publish_rpc_request_with_call_id(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        body: Bytes,
        call_id: Option<u64>,
    ) -> Result<(), AdapterError> {
        let route = self
            .rpc_route_or_no_route(target_node_id, service)
            .map_err(|e| AdapterError::Connection(format!("{e}")))?;
        let req = RpcRequestPayload {
            service: service.to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: Vec::new(),
            body,
        };
        let meta = EventMeta::new(
            DISPATCH_RPC_REQUEST,
            0,
            self.identity_origin_hash(),
            call_id.unwrap_or_else(mint_random_call_id),
            0,
        );
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + RPC_ROUTE_V1_SIZE + req.encoded_len());
        buf.extend_from_slice(&meta.to_bytes());
        encode_rpc_route(&mut buf, route.request_channel_hash);
        req.encode_into(&mut buf);
        let payload = Bytes::from(buf);
        self.publish_to_peer(
            target_node_id,
            route.request_channel_hash,
            route.request_stream_id,
            true,
            std::slice::from_ref(&payload),
        )
        .await
    }

    /// Issue an RPC call to `target_node_id` for `service`.
    ///
    /// Phase 1 — direct entity-to-entity addressing. The caller
    /// specifies which target to send to; service discovery (the
    /// "find me a healthy instance of X" lookup) is Phase 2.
    ///
    /// Lazily subscribes the local node's `RpcClientFold` to
    /// `<service>.replies.<self_origin>` from `target_node_id` on
    /// the first call to that (target, service) pair. The
    /// subscription is reused across subsequent calls.
    ///
    /// On `opts.deadline` expiring OR the future being dropped,
    /// emits a CANCEL event so the server can drop the in-flight
    /// handler.
    pub async fn call(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        payload: Bytes,
        mut opts: CallOptions,
    ) -> Result<RpcReply, RpcError> {
        // `started_total` brackets the entire call for the
        // `RpcObserver` latency field; the substrate-internal
        // `started` further down (set after the subscription
        // setup) drives the existing `RpcReply::latency_ns`
        // accounting so observers and Prometheus metrics
        // measure slightly different spans but stay consistent
        // within their own surface.
        let started_total = Instant::now();
        let request_bytes_len = payload.len() as u32;
        // Per-service route cache: one `DashMap::get(&str)` +
        // `Arc::clone` on the hot path instead of 2 `format!` +
        // 2 `ChannelName::new` + xxhash per call (T1.3 perf audit
        // — `docs/internal/misc/PERF_AUDIT_2026_05_19_NRPC.md`).
        let route = self.rpc_route_or_no_route(target_node_id, service)?;
        let self_origin = self.identity_origin_hash();

        // Allocate a fresh call_id. Random u64 from getrandom; a
        // sequential counter would let any session peer that
        // observed one of their own call_ids predict the next-
        // allocated ids and ship spoofed RESPONSE frames on the
        // victim's reply channel. Random u64 collides with
        // probability 2^-64 per call and is unguessable from
        // another peer's perspective.
        let call_id = mint_random_call_id();

        // Build the REQUEST envelope. If a trace context is set,
        // emit `traceparent` / `tracestate` headers and signal
        // via `FLAG_RPC_PROPAGATE_TRACE` so the server's fold
        // populates `RpcContext::trace_context`.
        let (flags, mut headers) = match opts.trace_context.as_ref() {
            Some(tc) => (FLAG_RPC_PROPAGATE_TRACE, build_trace_headers(tc)),
            None => (0u16, Vec::new()),
        };
        // Append caller-supplied request headers (e.g. the
        // `net-where` predicate header for Phase 9b
        // predicate-pushdown). Auto-generated headers come first
        // so name collisions resolve to caller-overrides via the
        // server-side `predicate_from_rpc_headers` first-match
        // semantics.
        // PERF_AUDIT §3.11 — `opts` is owned by this function and
        // its `request_headers` are unused after this point;
        // `Vec::append(&mut other)` drains `other` into `headers`
        // with zero allocation, vs the pre-fix
        // `.iter().cloned()` which deep-cloned each
        // `(String, Vec<u8>)` pair into a fresh entry.
        headers.append(&mut opts.request_headers);
        let mut req = RpcRequestPayload {
            service: service.to_string(),
            deadline_ns: opts.deadline.map(instant_to_unix_nanos).unwrap_or(0),
            flags,
            headers,
            body: payload.clone(),
        };
        check_wire_bounds(&req)?;
        // E2.1 / Kyra #47 B3: finalize a protected call ATOMICALLY and validate
        // the FINAL wire before registering the pending oneshot, so a local
        // construction failure cannot leak a pending entry and an over-cap
        // finalized frame cannot panic/truncate at encode. The block is the
        // shared finalization helper verbatim (pinned-entity binding,
        // exactly-one-header discipline, the finalized wire bounds and the
        // one-packet measurement); the unary proof carries no session binding
        // (§1.3 is streaming-only).
        let relay = match opts.org_proof_intent.as_ref() {
            Some(intent) => {
                check_provider_binding(self, target_node_id, intent)?;
                attach_signed_admission(
                    self,
                    target_node_id,
                    call_id,
                    intent,
                    &mut req,
                    RpcCallShape::Unary,
                )?
            }
            None => PendingRelay(None),
        };

        // Caller-side metrics guard, created ONLY after all fallible LOCAL
        // request construction (provider binding, proof signing, final wire
        // bounds) has succeeded (Kyra #47 tail): a call rejected on local caller
        // input never got off the ground, so it must not bump `in_flight` or
        // record any outcome. From here on the guard bumps `in_flight`
        // immediately; each early-return path calls `metrics_guard.record(...)`
        // with the outcome, and Drop records the latency + bumps the matching
        // counter. A future dropped before any `record(...)` call (e.g. a hedge
        // loser) leaves the guard with `outcome = None` so `in_flight`
        // decrements but no outcome is double-counted.
        let metrics_registry = self.rpc_metrics_arc();
        let mut metrics_guard = CallMetricsGuard::new(metrics_registry.for_service(service));

        // Cancellation is owned from HERE, before any setup await (bug audit
        // 2026-11-14 CANCEL-01). It used to be registered only after the
        // REQUEST was published, so a token cancelled before the call — the
        // documented "returns without publishing" case — still reached the
        // provider and ran its handler, and a cancel during a slow
        // subscription or publish waited for both. Every setup await below
        // races `cancelled`; a pre-cancelled token wins the first poll
        // (`biased`), so nothing is published. The lease releases the entry
        // on every exit (CANCEL-02).
        let cancel_token = opts.cancel_token.unwrap_or(0);
        let _cancel_lease = CancelLease::new(self.cancel_registry(), cancel_token);
        let cancelled = {
            let notify =
                (cancel_token != 0).then(|| self.cancel_registry().register_notify(cancel_token));
            async move {
                match notify {
                    Some(notify) => notify.notified().await,
                    None => std::future::pending::<()>().await,
                }
            }
        };
        tokio::pin!(cancelled);

        // Lazy reply-channel subscription — AFTER the request (incl. any proof)
        // is finalized + wire-validated, so a malformed protected call fails
        // before any subscription work. Once per (target, service); the reply
        // channel + hash come from the cached `RpcRoute` (an `Arc<str>` clone).
        let subscribed = tokio::select! {
            biased;
            _ = &mut cancelled => {
                return Err(fire_unary_cancel_outcome(
                    self,
                    &mut metrics_guard,
                    cancel_token,
                    target_node_id,
                    service,
                    started_total,
                    request_bytes_len,
                ));
            }
            r = self.ensure_reply_subscription(
                target_node_id,
                service,
                route.reply_channel.clone(),
                route.reply_hash,
            ) => r,
        };
        if let Err(e) = subscribed {
            metrics_guard.record(CallOutcome::NoRoute);
            self.fire_rpc_observer_outbound(
                target_node_id,
                service,
                started_total.elapsed().as_millis() as u32,
                crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Error(e.to_string()),
                request_bytes_len,
                0,
            );
            return Err(e);
        }

        // Register the oneshot only NOW — after ALL fallible local construction
        // (proof sign + final bounds) — so an error above returns WITHOUT leaking
        // a pending entry. Still before publish, so a very-fast RESPONSE has
        // somewhere to land (S-4 part 2: bound to target_node_id, so the deliver
        // gate rejects a RESPONSE spoofed from any other session peer).
        let pending = self.rpc_client_pending();
        let expected_session =
            self.peer_session_id(target_node_id)
                .ok_or_else(|| RpcError::NoRoute {
                    target: target_node_id,
                    reason: "RPC target session retired before dispatch".into(),
                })?;
        let rx = pending.register_large(call_id, target_node_id, expected_session);
        pending.bind_streams(
            call_id,
            route.request_stream_id,
            route.reply_stream_id,
            Some(expected_session),
        );

        // Install the RAII cleanup IMMEDIATELY after registration and
        // BEFORE the publish await below (review finding 1): a future
        // dropped inside `publish_to_peer(...).await` — hedge loser,
        // `select!`-cancelled call, aborted `JoinHandle` — must still
        // retire the entry. A drop in that gap used to strand
        // `PendingEntry::Unary { session: Some(..) }` for the node's
        // lifetime, letting late fragments charge the node-global
        // reassembly budget with no release path. Drop fires CANCEL
        // while `completed` is false; for a request that never finished
        // publishing that CANCEL may name an id the server never saw —
        // a server-side no-op, strictly safer than leaking.
        remember_cancel_publish_runtime();
        let mut guard = UnaryCallGuard {
            pending: Arc::clone(&pending),
            mesh: Arc::clone(self),
            target_node_id,
            request_channel: route.request_channel.clone(),
            self_origin,
            call_id,
            completed: false,
        };

        let meta = EventMeta::new(DISPATCH_RPC_REQUEST, 0, self_origin, call_id, 0);
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + RPC_ROUTE_V1_SIZE + req.body.len() + 32);
        buf.extend_from_slice(&meta.to_bytes());
        encode_rpc_route(&mut buf, route.request_channel_hash);
        req.encode_into(&mut buf);

        // Send the REQUEST directly to `target_node_id` via
        // `publish_to_peer`, bypassing the local subscriber roster
        // lookup. The roster-based `Mesh::publish` would consult
        // `dispatch_recipients(channel)` against the caller's local
        // roster, which has no knowledge of who serves this service
        // (no Subscribe message ever propagated from the server back
        // to the caller — `serve_rpc` is local-only). For Phase 1
        // direct addressing we know the target, so direct-send is
        // the right primitive.
        //
        // The receiver routes via the per-channel-hash dispatcher
        // hook (channel_hash is stamped on the wire by
        // publish_to_peer).
        let started = Instant::now();
        // Request channel hash + stream_id come from the cached
        // route — no `ChannelId::new` clone + xxhash per call.
        let payload_bytes = Bytes::from(buf);
        // A cancel during the publish ends the call here; `guard.completed`
        // stays false, so Drop sends CANCEL for a REQUEST that may have
        // reached the wire (a no-op for the server if it did not).
        let published = tokio::select! {
            biased;
            _ = &mut cancelled => {
                return Err(fire_unary_cancel_outcome(
                    self,
                    &mut metrics_guard,
                    cancel_token,
                    target_node_id,
                    service,
                    started_total,
                    request_bytes_len,
                ));
            }
            r = publish_upload_frame(
                self,
                target_node_id,
                route.request_channel_hash,
                route.request_stream_id,
                &payload_bytes,
                UploadCall {
                    terminal: None,
                    deadline_ns: req.deadline_ns,
                    started: started_total,
                },
            ) => r,
        };
        if let Err(e) = published {
            // The REQUEST never completed its publish, so a wire CANCEL
            // has nothing to cancel: mark the guard so Drop retires the
            // pending entry only.
            guard.completed = true;
            // Distinguish "I don't know how to reach this peer"
            // from a generic transport blip: when the publish path
            // surfaces a no-session error, that's NoRoute (the
            // routing layer's job, retry won't help). Other
            // transport errors stay as Transport so retry is
            // applicable.
            let err = match e {
                RpcError::Transport(e) if classify_publish_no_session(&e) => {
                    metrics_guard.record(CallOutcome::NoRoute);
                    RpcError::NoRoute {
                        target: target_node_id,
                        reason: e.to_string(),
                    }
                }
                RpcError::Timeout { .. } => {
                    metrics_guard.record(CallOutcome::Timeout);
                    e
                }
                e => {
                    metrics_guard.record(CallOutcome::Transport);
                    e
                }
            };
            self.fire_rpc_observer_outbound(
                target_node_id,
                service,
                started_total.elapsed().as_millis() as u32,
                crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Error(err.to_string()),
                request_bytes_len,
                0,
            );
            return Err(err);
        }
        relay.sent(self);

        // From here on, the REQUEST is in flight on the server. The
        // `UnaryCallGuard` installed right after `register_large` covers
        // every remaining exit: the timeout and cancel_token paths leave
        // `completed = false` so Drop emits CANCEL (no separate
        // `send_rpc_cancel` call needed), and a dropped call future
        // (hedge loser, `select!`-cancel, aborted `JoinHandle`) cleans up
        // from Drop exactly as the resolved paths do.

        // Substrate cancel-token plumbing (v3 / C-S1): the select! arms
        // below race the same `cancelled` the setup awaits raced, and
        // short-circuit to RpcError::Cancelled, leaving
        // guard.completed = false so Drop fires CANCEL on the wire.

        // The pending entry owns all incomplete fragments, and is retired on
        // session turnover even when the caller chose no deadline: by the
        // node's pass over every pending call (`retire_dead_calls`).
        // Checked once here because the last such pass, at shutdown, may
        // have run before this entry existed.
        if !self.rpc_session_is_live(target_node_id, expected_session) {
            pending.cancel(call_id);
        }

        // Race the receiver against the deadline AND the cancel
        // signal. Each branch lifts to the same outcome shape
        // (Result<Result<RpcResponsePayload, _>, Elapsed>) so the
        // existing post-match logic stays unchanged for the ok /
        // timeout paths; the cancel arm returns early via
        // fire_unary_cancel_outcome — leaves guard.completed=false
        // so Drop emits CANCEL on the wire.
        let outcome: Result<Result<RpcResponsePayload, _>, tokio::time::error::Elapsed> =
            match opts.deadline {
                None => {
                    tokio::select! {
                        biased;
                        _ = &mut cancelled => {
                            return Err(fire_unary_cancel_outcome(
                                self,
                                &mut metrics_guard,
                                cancel_token,
                                target_node_id,
                                service,
                                started_total,
                                request_bytes_len,
                            ));
                        }
                        r = rx => Ok(r),
                    }
                }
                Some(deadline) => {
                    let timeout_at = deadline.saturating_duration_since(Instant::now());
                    tokio::select! {
                        biased;
                        _ = &mut cancelled => {
                            return Err(fire_unary_cancel_outcome(
                                self,
                                &mut metrics_guard,
                                cancel_token,
                                target_node_id,
                                service,
                                started_total,
                                request_bytes_len,
                            ));
                        }
                        r = tokio::time::timeout(timeout_at, rx) => r,
                    }
                }
            };

        // Whichever non-cancel path won, release the registry
        // entry. Idempotent if the cancel arm already released.
        self.cancel_registry().release(cancel_token);

        let resp = match outcome {
            Ok(Ok(resp)) => {
                guard.completed = true;
                resp
            }
            Ok(Err(_recv_err)) => {
                // Sender dropped externally — pending entry is
                // already gone (someone else removed it). Mark
                // completed so Drop doesn't fire a useless CANCEL
                // for a server that's no longer tracking this id.
                guard.completed = true;
                metrics_guard.record(CallOutcome::Transport);
                let err = RpcError::Transport(AdapterError::Connection(
                    "rpc client pending sender dropped (no response will arrive)".into(),
                ));
                self.fire_rpc_observer_outbound(
                    target_node_id,
                    service,
                    started_total.elapsed().as_millis() as u32,
                    crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Error(
                        err.to_string(),
                    ),
                    request_bytes_len,
                    0,
                );
                return Err(err);
            }
            Err(_elapsed) => {
                // Timeout: leave `completed=false` so Drop emits
                // CANCEL automatically; surface Timeout to caller.
                //
                // `elapsed_ms` is the whole call, from entry — the span
                // the deadline bounds and the one the observer reports
                // for this same timeout. `started` is taken only after
                // the reply-channel subscription, which on a first call
                // to a target is a round trip to it: measured from
                // there, a 300 ms deadline was reported as "timeout
                // after 234ms" when that subscription took 66 ms.
                let elapsed = started_total.elapsed();
                metrics_guard.record(CallOutcome::Timeout);
                self.fire_rpc_observer_outbound(
                    target_node_id,
                    service,
                    elapsed.as_millis() as u32,
                    crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Timeout,
                    request_bytes_len,
                    0,
                );
                return Err(RpcError::Timeout {
                    elapsed_ms: elapsed.as_millis() as u64,
                });
            }
        };

        // Map the wire status onto the public Result type.
        if resp.status.is_ok() {
            metrics_guard.record(CallOutcome::Ok);
            let response_bytes_len = resp.body.len() as u32;
            self.fire_rpc_observer_outbound(
                target_node_id,
                service,
                started_total.elapsed().as_millis() as u32,
                crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Ok,
                request_bytes_len,
                response_bytes_len,
            );
            Ok(RpcReply {
                body: resp.body,
                headers: resp.headers,
                latency_ns: started.elapsed().as_nanos() as u64,
            })
        } else {
            metrics_guard.record(CallOutcome::ServerError);
            let status = resp.status.to_wire();
            let response_bytes_len = resp.body.len() as u32;
            let message = String::from_utf8(resp.body.to_vec())
                .unwrap_or_else(|e| format!("<{} bytes of non-utf8 body>", e.into_bytes().len()));
            self.fire_rpc_observer_outbound(
                target_node_id,
                service,
                started_total.elapsed().as_millis() as u32,
                crate::adapter::net::cortex::rpc_observer::RpcCallStatus::Error(message.clone()),
                request_bytes_len,
                response_bytes_len,
            );
            // v0.4 capability-auth: callee-side defense-in-depth
            // surfaces as a wire `CapabilityDenied` status. Map it
            // back to the typed `RpcError::CapabilityDenied` so
            // application code sees the same variant regardless of
            // which side of the gate fired.
            if matches!(resp.status, RpcStatus::CapabilityDenied) {
                return Err(RpcError::CapabilityDenied {
                    target: target_node_id,
                    capability: service.to_string(),
                });
            }
            Err(connection_lost(&resp).unwrap_or(RpcError::ServerError {
                status,
                message,
                headers: resp.headers,
            }))
        }
    }

    // ----------------------------------------------------------------
    // Internal helpers.
    // ----------------------------------------------------------------

    /// Lazy-subscribe `reply_channel` from `target_node_id` and
    /// register an inbound dispatcher that drives the per-Mesh
    /// `RpcClientFold`. Idempotent — subsequent calls for the
    /// same (target, service) pair are no-ops.
    ///
    /// **Bounded** at [`MAX_REPLY_SUBSCRIPTIONS`]: a caller talking
    /// to many short-lived (target, service) pairs would otherwise
    /// grow the registry indefinitely. Past the cap a new pair
    /// evicts the least recently used one. That cannot break a reply
    /// already in flight: an entry only records that this caller
    /// subscribed, and removing it unsubscribes nothing (see
    /// `evict_least_recent_reply_subscriptions`).
    ///
    /// **Dispatcher reuse**: the reply-channel name embeds the
    /// CALLER's `self_origin`, NOT the target's, so a single
    /// caller talking to multiple servers for the same service
    /// reuses the same reply channel (same hash). We register the
    /// dispatcher only if the slot is unoccupied; subsequent
    /// (target, service) pairs that hash to the same slot are
    /// allowed to share the existing dispatcher (which routes to
    /// the same per-Mesh `pending` map regardless of target). A
    /// genuine cross-service hash collision is detected at
    /// `serve_rpc` time (the AlreadyServing path) for the server
    /// side; on the caller side here, sharing the dispatcher is
    /// the correct behavior because all RESPONSE events route
    /// through the same `RpcClientPending` keyed by `call_id`.
    ///
    /// **A fenced pass is retried while the target has a session.** The
    /// fence (see [`Self::ensure_reply_subscription_pass`]) trips on any
    /// bump of the target's failure generation, and a session
    /// REPLACEMENT bumps it too (rekey, routed rotation, direct upgrade —
    /// so a restarted peer is never left cached as subscribed). A
    /// replacement mid-subscribe therefore voids the subscribe without
    /// the peer being unreachable: subscribing again on the session it
    /// now has is the recovery, not `NoRoute`. Only when no session
    /// remains does the call fail (CODE_REVIEW_2026_10_28 AIB-5).
    ///
    /// **Concurrent first calls subscribe once** (`ReplySubscribing`):
    /// one caller per `(target, service)` does it and the others take its
    /// outcome, refusal included, and the first subscribe at a target goes
    /// alone. One that stalls is relieved by a waiter.
    async fn ensure_reply_subscription(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        reply_channel: ChannelName,
        reply_hash: ChannelHash,
    ) -> Result<(), RpcError> {
        let registry = self.rpc_reply_subscriptions_arc();
        let service_hash = xxhash_rust::xxh3::xxh3_64(service.as_bytes());
        if reply_subscription_covers(&registry, target_node_id, service_hash, service) {
            return Ok(());
        }
        let subscribing = self.rpc_reply_subscribing();
        let session = self.peer_session_id(target_node_id).unwrap_or(0);
        let leader = match subscribing
            .by_service
            .join((target_node_id, session, service.to_string()))
            .await
        {
            Turn::Lead(leader) => leader,
            Turn::Joined(outcome) => {
                return outcome.map_err(|reason| RpcError::NoRoute {
                    target: target_node_id,
                    reason,
                })
            }
        };
        // A caller cancelled while it led leaves the gate to the next
        // waiter; one that finished, either way, opens it for all of them.
        let subscribed_there = registry.iter().any(|e| e.key().0 == target_node_id);
        let first_contact = if subscribed_there {
            None
        } else {
            match subscribing
                .first_contact
                .join((target_node_id, session))
                .await
            {
                Turn::Lead(first) => Some(first),
                Turn::Joined(()) => None,
            }
        };
        let result = self
            .subscribe_reply_channel(target_node_id, service, reply_channel, reply_hash)
            .await;
        if let Some(first) = first_contact {
            first.finish(());
        }
        leader.finish(match &result {
            Ok(()) => Ok(()),
            Err(RpcError::NoRoute { reason, .. }) => Err(reason.clone()),
            Err(other) => Err(other.to_string()),
        });
        result
    }

    /// Subscribe to `target_node_id`'s replies for `service` before there is a
    /// call to make. The first call would do it, and wait a round trip for it.
    /// Nothing is sent when it is already done on the current session.
    pub async fn prepare_replies(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
    ) -> Result<(), RpcError> {
        let route = self.rpc_route_or_no_route(target_node_id, service)?;
        let (channel, hash) = (route.reply_channel.clone(), route.reply_hash);
        self.ensure_reply_subscription(target_node_id, service, channel, hash)
            .await
    }

    /// The subscribe itself, for the one caller doing it.
    async fn subscribe_reply_channel(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        reply_channel: ChannelName,
        reply_hash: ChannelHash,
    ) -> Result<(), RpcError> {
        for _ in 0..REPLY_SUBSCRIBE_FENCED_PASSES {
            if self
                .ensure_reply_subscription_pass(
                    target_node_id,
                    service,
                    reply_channel.clone(),
                    reply_hash,
                )
                .await?
            {
                return Ok(());
            }
            if !self.has_peer_session(target_node_id) {
                break;
            }
        }
        Err(RpcError::NoRoute {
            target: target_node_id,
            reason: format!(
                "session with {target_node_id:#x} failed or was replaced while subscribing \
                 to the reply channel; the target dropped our roster entry, so the \
                 subscribe did not survive. Retry — the next call re-subscribes."
            ),
        })
    }

    /// One subscribe pass for [`Self::subscribe_reply_channel`].
    /// `Ok(true)`: subscribed and cached. `Ok(false)`: the target's
    /// session failed or was replaced during the pass, so the fence rolled
    /// the entry back and nothing is cached.
    async fn ensure_reply_subscription_pass(
        self: &Arc<Self>,
        target_node_id: u64,
        service: &str,
        reply_channel: ChannelName,
        reply_hash: ChannelHash,
    ) -> Result<bool, RpcError> {
        let registry = self.rpc_reply_subscriptions_arc();
        // PERF_AUDIT §3.5 — DashMap keyed by
        // `(target, xxh3_64(service))`. Pre-fix this was a global
        // `Mutex<Vec<(u64, String)>>` that every concurrent RPC
        // caller took on every call to scan the Vec with a String
        // compare per entry — all callers serialized on it. Now the
        // hot path is one shard-local read with a single String
        // compare against the slot's stored service name (xxh3 is
        // not collision-free; see `reply_subscription_covers`).
        let service_hash = xxhash_rust::xxh3::xxh3_64(service.as_bytes());
        if reply_subscription_covers(&registry, target_node_id, service_hash, service) {
            return Ok(true);
        }
        // The failure-generation snapshot the fence at the bottom
        // compares against, recorded by the attempt that SUCCEEDS.
        //
        // Each attempt snapshots BEFORE its subscribe `await`, because
        // everything from there on can be overtaken by
        // `target_node_id`'s session failing: the failure path evicts
        // this registry, but it can only evict entries that exist when
        // it runs, and ours does not exist yet. See
        // `peer_failure_generation`.
        //
        // Per ATTEMPT, never once for the whole loop. A failure BETWEEN
        // attempts is precisely what the retry recovers from, so fencing
        // a later successful subscribe against a pre-failure snapshot
        // would discard a valid cache entry and report `NoRoute` for a
        // call that had just succeeded — turning the self-healing R5
        // exists to provide back into the permanent failure it replaced.
        // Only the snapshot belonging to the succeeding attempt means
        // anything.
        //
        // Hence `None` here rather than a snapshot taken at this point:
        // every read happens after the loop, so a value taken here could
        // only ever be the wrong one, and seeding a placeholder would
        // fence against a generation no attempt ever observed.
        let mut gen_before: Option<u64> = None;
        // Cap the registry. `len()` on DashMap is approximate under
        // concurrent churn (it sums shard counts under shard reads,
        // not a global lock), which is exactly the semantics we
        // want here — the cap is a soft guard against a runaway
        // caller, not a precise invariant. Past the cap, the least
        // recently used entries make room (perf audit 92).
        if registry.len() >= MAX_REPLY_SUBSCRIPTIONS {
            evict_least_recent_reply_subscriptions(&registry, MAX_REPLY_SUBSCRIPTIONS / 16);
        }

        // Subscribe to our own reply channel from the target so the
        // target's roster has us as a subscriber when the server's
        // emit closure publishes the RESPONSE.
        //
        // H3 ordering rule: the reply prefix is origin-BOUND on the
        // server, and that binding is evaluated against the TOFU pin
        // the server installs from our signature-verified direct
        // capability announcement. If we have never announced to this
        // target — or the pin was dropped when a previous session
        // failed — the subscribe is rejected as `Unauthorized`, which
        // is a *retryable* answer rather than a permanent one.
        //
        // So: on failure, republish our current capability baseline
        // (`reannounce_current_capabilities` is the clobber-safe
        // republish — it re-reads the baseline under the announce lock
        // rather than snapshotting it outside, so it cannot lose a
        // concurrent explicit announce), give the announcement a moment
        // to land and be verified, and retry. The happy path is
        // unchanged: one attempt, no announce, no sleep.
        let mut last_err = None;
        for attempt in 0..REPLY_SUBSCRIBE_ATTEMPTS {
            let gen_this_attempt = self.peer_failure_generation(target_node_id);
            match self
                .subscribe_channel_reporting_reason(target_node_id, reply_channel.clone())
                .await
            {
                Ok(()) => {
                    gen_before = Some(gen_this_attempt);
                    last_err = None;
                    break;
                }
                Err(failure) => {
                    // Two INDEPENDENT decisions, deliberately not fused:
                    //
                    // 1. Is this rejection worth retrying at all? Only an
                    //    `Unauthorized` is. Anything else — the peer is
                    //    gone, throttling us, or does not know the
                    //    channel — returns immediately, because waiting
                    //    and asking again cannot change the answer.
                    //
                    // 2. Should THIS attempt also emit a corrective
                    //    capability announce? Only the first one per
                    //    target, ever.
                    //
                    // Fusing them (the original `retryable = warrants &&
                    // claim`) made the latch silently eat retry budget:
                    // attempt 0 claimed the latch and announced, then
                    // attempt 1's rejection found the latch already
                    // claimed, read that as "not retryable" and broke —
                    // abandoning the announcement it had just sent while
                    // it was still in flight. The retry loop exists
                    // precisely to cover that flight time, so the two
                    // must stay separate.
                    //
                    // The bound on amplification is unaffected: it lives
                    // on the announce, not on the retry.
                    let retryable = failure.warrants_reannounce();
                    last_err = Some(failure.into_adapter_error());
                    if !retryable || attempt + 1 == REPLY_SUBSCRIBE_ATTEMPTS {
                        break;
                    }
                    // `Unauthorized` alone is not a precise signal: the
                    // publisher returns it for cap-filter, token,
                    // visibility, queue-group and missing-TokenCache
                    // rejections as well as the origin pin, and the
                    // membership wire cannot currently carry a more
                    // specific reason (an unknown reason byte is a hard
                    // decode error on existing peers, so a new
                    // `AckReason` needs the versioned cutover the H1
                    // constraint set describes). Since we cannot tell a
                    // missing pin from a policy denial, the corrective
                    // announce is bounded structurally instead: at most
                    // ONE per target, ever — cleared only when that
                    // peer's session fails, which is exactly when a
                    // fresh pin is genuinely needed. Without that bound,
                    // one persistently-denying target would turn every
                    // RPC into extra capability broadcasts, because the
                    // corrective path bypasses the rate limit.
                    //
                    // `reannounce_for_authorization`, NOT the routine
                    // republish: the routine path coalesces inside
                    // `min_announce_interval` (10 s by default) and
                    // returns Ok without sending, so the retry would
                    // wait out the backoff and fail for exactly the
                    // same missing-pin reason. Bypassing coalescing is
                    // the whole point here.
                    //
                    // Announce failures are not fatal — the retry may
                    // still succeed if the pin arrives by another route
                    // — but they must not CONSUME the target's one
                    // claim. The claim has to be taken before the send
                    // (two callers racing on the same target must not
                    // both announce), so a send that failed would
                    // otherwise leave this target unable to ever get a
                    // corrective announce until an unrelated peer
                    // failure cleared the latch. Refund it: nothing was
                    // broadcast, so there is nothing to bound.
                    // S0e §3 row 13 — the sharpest finding: this
                    // corrective announce deliberately BYPASSES the
                    // announce rate limit, so a peer that can make
                    // us keep failing a Subscribe has a mesh-wide
                    // flood trigger, one per refused attempt. A
                    // provisional session's refusal is a POLICY
                    // answer, not a stale-announcement problem, so
                    // it earns no announce at all.
                    #[cfg(feature = "webrtc")]
                    let provisional_rejecter = self.peer_is_provisional(target_node_id);
                    #[cfg(not(feature = "webrtc"))]
                    let provisional_rejecter = false;
                    if !provisional_rejecter && self.claim_corrective_announce(target_node_id) {
                        if let Err(e) = self.reannounce_for_authorization().await {
                            tracing::debug!(
                                target = format!("{target_node_id:#x}"),
                                error = %e,
                                "corrective capability announce failed to send; \
                                 releasing the claim so a later call can retry"
                            );
                            self.release_corrective_announce(target_node_id);
                        }
                    }
                    // Back off whether or not we announced. On the
                    // attempts after the latch is spent we are waiting
                    // out the flight time of the announce attempt 0
                    // sent.
                    tokio::time::sleep(REPLY_SUBSCRIBE_BACKOFF * (attempt as u32 + 1)).await;
                }
            }
        }
        if let Some(e) = last_err {
            return Err(RpcError::NoRoute {
                target: target_node_id,
                reason: format!(
                    "reply-channel subscribe rejected by {target_node_id:#x} ({e}). \
                     The reply channel is bound to this node's announced identity; \
                     if this persists, the target has not pinned our EntityId \
                     (no signature-verified direct capability announcement has \
                     been received from us)."
                ),
            });
        }

        // Register the inbound dispatcher only if the slot is
        // unoccupied. The reply-channel name embeds *self_origin*,
        // not the target, so multiple targets serving the same
        // service share one reply channel + one dispatcher. The
        // existing dispatcher routes to the same per-Mesh
        // `RpcClientPending` keyed by call_id, so reuse is safe.
        if !self.rpc_inbound_dispatcher_registered(reply_hash) {
            let pending = self.rpc_client_pending();
            let fold = Arc::new(Mutex::new(RpcClientFold::new(pending)));
            // S-4 part 2: use `apply_inbound` so the wire-session
            // peer's NodeId (resolved in mesh.rs's dispatch site)
            // flows into the fold's deliver gate. The legacy
            // `RedexFold::apply` shim delivers with from_node=0,
            // which would defeat the binding.
            let dispatcher: RpcInboundDispatcher = Arc::new(move |ev| {
                fold.lock().apply_inbound(&ev);
            });
            // Race-safe via VACANT-ONLY registration (OA2-E0.1): a
            // concurrent caller might have registered between our
            // `registered` check and here. If so, `register_rpc_inbound`
            // returns `None` (occupied) and leaves the incumbent
            // dispatcher UNTOUCHED — our fresh fold is simply dropped.
            // The incumbent routes to the same shared `pending` map, so
            // reuse is correct; no restore dance is needed. We don't
            // retain the returned id — the reply dispatcher is a
            // long-lived caller-side registration with no ServeHandle.
            let _ = self.register_rpc_inbound(reply_hash, dispatcher);
        }

        let _ = reply_hash; // captured into the dispatcher above; surfaced for debug
                            // `insert` is idempotent — a concurrent caller that beat us
                            // to it just overwrote the slot with the identical value.
                            // On a genuine xxh3 collision between two service names on
                            // the same target, the slot flips to whichever service
                            // subscribed last and the other re-subscribes on its next
                            // call (idempotent, correct, merely un-cached). Cap drift
                            // past MAX_REPLY_SUBSCRIPTIONS during a concurrent insert
                            // race is bounded by the number of concurrent callers,
                            // which operators tune separately.
                            // A missing snapshot means no attempt reported success, which the
                            // `last_err` return above already covers — so this is
                            // unreachable. Checked BEFORE the insert so the unreachable case
                            // cannot cache anything: the one thing this block must never do
                            // is leave a cache entry standing that nothing verified.
        let Some(gen_before) = gen_before else {
            return Err(RpcError::NoRoute {
                target: target_node_id,
                reason: format!(
                    "reply-channel subscribe to {target_node_id:#x} completed with \
                     no recorded outcome; refusing to cache an unverified \
                     subscription. Retry — the next call re-subscribes."
                ),
            });
        };

        #[cfg(test)]
        reply_subscribe_seam::fire(self.node_id());

        registry.insert(
            (target_node_id, service_hash),
            ReplySubscription {
                service: Arc::from(service),
                written_at_generation: gen_before,
                last_used: AtomicU64::new(next_reply_subscription_use()),
            },
        );

        // Fence. If the target's session failed since the snapshot taken
        // before the SUCCEEDING subscribe attempt, the eviction that ran
        // for it could not have removed the entry we only just inserted,
        // so remove it ourselves. Failures before that attempt are not
        // our concern — the retry already recovered from them. The
        // subscribe we performed is void either way — the target dropped
        // its whole roster on failure — and leaving the entry behind
        // would make every subsequent call skip the re-subscribe and
        // publish replies into a channel we are not rostered on.
        //
        // Order matters: insert THEN check. Checking first would leave
        // the same gap one step earlier. The eviction bumps the
        // generation BEFORE its retain, which is what makes exactly one
        // of the two removals certain to fire — if the retain ran before
        // our insert then the bump did too and we observe it here; if it
        // runs after, it takes the entry itself.
        //
        // Rolls back OUR entry, not whatever is in the slot. Removing by
        // key alone let a fenced older call delete an entry a NEWER
        // post-recovery call had just established, after which that
        // newer caller believed it was cached and re-subscribed
        // needlessly on its next RPC. Matching the stamp fixes it: any
        // call that ran after the failure we just detected wrote a
        // different generation, so its entry survives. An entry stamped
        // with the same generation is either ours or a concurrent call
        // that started where we did — and that call reaches this same
        // fence and rolls back too, so removing it is right either way.
        if self.peer_failure_generation(target_node_id) != gen_before {
            registry.remove_if(&(target_node_id, service_hash), |_, entry| {
                entry.written_at_generation == gen_before
            });
            return Ok(false);
        }
        Ok(true)
    }
}

/// The refusal every service-name STREAMING verb raises for an org proof
/// intent, before any discovery: org admission is unary-only (E1.8). One
/// definition so the sensed and unsensed streaming verbs cannot drift.
fn streaming_org_intent_refusal() -> RpcError {
    RpcError::Codec {
        direction: CodecDirection::Encode,
        message: "org admission (org_proof_intent) is unary-only; use `call_service` \
                  for a protected service"
            .to_string(),
    }
}

/// The sensed choice of ONE target among already-authorized `candidates`
/// (sensing plan S2b). `select` is the routing policy over a non-empty pool.
///
/// 1. The first `viable_order` provider that is a candidate wins. Rank order
///    is the capture's, and a viable provider outside `candidates` is skipped:
///    sensing never adds a target authorization did not admit.
/// 2. Otherwise the policy chooses among the candidates not in `not_ready`.
/// 3. Otherwise (every candidate sensed not-ready) the policy chooses among
///    all of them. Not-ready is ordered last, never removed (design D7.2).
///
/// With no evidence at all this is exactly `select(candidates)`, so a sensed
/// call with an empty capture routes like an unsensed one.
///
/// `candidates` must be non-empty (the routing helper guarantees it).
pub(crate) fn sensed_service_target(
    candidates: &[u64],
    viable_order: &[u64],
    not_ready: &std::collections::HashSet<u64>,
    select: impl FnOnce(&[u64]) -> u64,
) -> u64 {
    if let Some(best) = viable_order
        .iter()
        .find(|provider| candidates.contains(provider))
    {
        return *best;
    }
    if not_ready.is_empty() {
        return select(candidates);
    }
    let potential: Vec<u64> = candidates
        .iter()
        .copied()
        .filter(|candidate| !not_ready.contains(candidate))
        .collect();
    if potential.is_empty() {
        select(candidates)
    } else {
        select(&potential)
    }
}

#[cfg(test)]
mod sensed_service_target_tests {
    //! S2b, the selection rule as a pure function (sensing plan §6 nRPC
    //! witnesses 18-22, the decision half). The live half, which shows the
    //! call reaching the chosen provider exactly once, is
    //! `sdk/tests/sensed_nrpc.rs`.

    use super::sensed_service_target;
    use std::collections::HashSet;

    fn none() -> HashSet<u64> {
        HashSet::new()
    }

    /// The policy stand-in: always the FIRST of the pool it is given, and
    /// records that pool, so a witness can tell which pool the rule handed it.
    fn first(seen: &mut Vec<Vec<u64>>) -> impl FnOnce(&[u64]) -> u64 + '_ {
        move |pool| {
            seen.push(pool.to_vec());
            pool[0]
        }
    }

    /// §6 #18: P1 viable/preferred, P2 viable/second, P3 not-ready → P1,
    /// without consulting the policy at all.
    #[test]
    fn the_best_ranked_viable_candidate_wins_without_the_policy() {
        let mut seen = Vec::new();
        let not_ready: HashSet<u64> = [3].into_iter().collect();
        let target = sensed_service_target(&[1, 2, 3], &[2, 1], &not_ready, first(&mut seen));
        assert_eq!(target, 2, "rank order, not candidate order");
        assert!(seen.is_empty(), "a viable winner never consults the policy");
    }

    /// §6 #19: once the preferred provider is no longer viable, the next
    /// ranked one is chosen.
    #[test]
    fn the_next_ranked_viable_candidate_follows() {
        let mut seen = Vec::new();
        let not_ready: HashSet<u64> = [2, 3].into_iter().collect();
        assert_eq!(
            sensed_service_target(&[1, 2, 3], &[1], &not_ready, first(&mut seen)),
            1
        );
    }

    /// §6 #20: with no viable provider, Unknown providers stay legitimate and
    /// not-ready ones are skipped by the policy's pool.
    #[test]
    fn with_nothing_viable_the_policy_chooses_among_the_unknown() {
        let mut seen = Vec::new();
        let not_ready: HashSet<u64> = [1].into_iter().collect();
        assert_eq!(
            sensed_service_target(&[1, 2, 3], &[], &not_ready, first(&mut seen)),
            2
        );
        assert_eq!(
            seen,
            vec![vec![2, 3]],
            "the policy saw only the unverdicted pool"
        );
    }

    /// Every candidate not-ready: the call still has a target, and the
    /// policy sees the WHOLE set. Not-ready demotes; it never removes.
    #[test]
    fn every_candidate_not_ready_still_routes_over_all_of_them() {
        let mut seen = Vec::new();
        let all: HashSet<u64> = [1, 2, 3].into_iter().collect();
        assert_eq!(
            sensed_service_target(&[1, 2, 3], &[], &all, first(&mut seen)),
            1
        );
        assert_eq!(seen, vec![vec![1, 2, 3]]);
    }

    /// §6 #22: a provider ranked viable but absent from the AUTHORIZED
    /// candidates is never selected. Sensing orders; it never admits.
    #[test]
    fn a_viable_provider_outside_the_authorized_set_is_never_chosen() {
        let mut seen = Vec::new();
        assert_eq!(
            sensed_service_target(&[1, 2], &[9, 2], &none(), first(&mut seen)),
            2
        );
        let mut seen = Vec::new();
        assert_eq!(
            sensed_service_target(&[1, 2], &[9], &none(), first(&mut seen)),
            1
        );
        assert_eq!(seen, vec![vec![1, 2]], "an unadmitted rank is no evidence");
    }

    /// §6 #21, and the no-evidence identity: an empty capture (which is
    /// also what an unrelated capability's capture reduces to) is exactly
    /// the policy over the full candidate set.
    #[test]
    fn no_evidence_is_exactly_the_unsensed_policy() {
        let mut seen = Vec::new();
        assert_eq!(
            sensed_service_target(&[4, 5, 6], &[], &none(), first(&mut seen)),
            4
        );
        assert_eq!(seen, vec![vec![4, 5, 6]]);
    }
}
/// Test seam for the reply-subscribe fence: run a hook (once) for a given
/// caller node right after its subscribe succeeded and before the cache
/// insert — exactly the window a concurrent session replacement or failure
/// lands in. Keyed by node so parallel tests in one process don't collide.
#[cfg(test)]
pub(super) mod reply_subscribe_seam {
    type Hook = Box<dyn FnOnce() + Send>;
    static HOOKS: parking_lot::Mutex<Vec<(u64, Hook)>> = parking_lot::Mutex::new(Vec::new());

    /// Run `hook` the next time `node_id` reaches the seam.
    pub(crate) fn arm(node_id: u64, hook: impl FnOnce() + Send + 'static) {
        HOOKS.lock().push((node_id, Box::new(hook)));
    }

    pub(super) fn fire(node_id: u64) {
        let hook = {
            let mut hooks = HOOKS.lock();
            hooks
                .iter()
                .position(|(id, _)| *id == node_id)
                .map(|i| hooks.swap_remove(i).1)
        };
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// PERF_AUDIT §3.5 — hot-path membership check for the
/// reply-subscription registry. Returns `true` only when the slot
/// for `(target, xxh3(service))` exists AND the stored service
/// name matches exactly. xxh3_64 is neither collision-free nor
/// cryptographic; a hash-only hit that skipped the subscribe for
/// a *different* service would silently drop that service's
/// replies — the reply channel name embeds the service, so being
/// in the target's roster for the colliding service's channel
/// does nothing for this one. Verifying the stored name turns a
/// collision into a per-call re-subscribe (idempotent, harmless)
/// instead of a correctness bug.
fn reply_subscription_covers(
    registry: &dashmap::DashMap<(u64, u64), ReplySubscription>,
    target_node_id: u64,
    service_hash: u64,
    service: &str,
) -> bool {
    registry
        .get(&(target_node_id, service_hash))
        .is_some_and(|entry| {
            let covers = entry.value().service.as_ref() == service;
            if covers {
                entry
                    .value()
                    .last_used
                    .store(next_reply_subscription_use(), Ordering::Relaxed);
            }
            covers
        })
}

/// The reply-subscription registry's use clock: every write or cache hit
/// takes the next value, so a smaller `last_used` is a less recent use.
fn next_reply_subscription_use() -> u64 {
    static CLOCK: AtomicU64 = AtomicU64::new(1);
    CLOCK.fetch_add(1, Ordering::Relaxed)
}

/// Make room in a full reply-subscription registry by evicting its `count`
/// least recently used entries (perf audit 92). One that a concurrent call
/// uses meanwhile stays. Finding them reads the whole registry, so a caller
/// evicts many at a time and the next ones find room.
///
/// An entry is only this caller's record that it has subscribed to its
/// reply channel at that target. Removing it unsubscribes nothing: the
/// target keeps us on its roster and the reply dispatcher stays, so a reply
/// already on its way still arrives. The next call to that pair subscribes
/// again, which the target takes as a repeat of a membership it holds.
fn evict_least_recent_reply_subscriptions(
    registry: &dashmap::DashMap<(u64, u64), ReplySubscription>,
    count: usize,
) {
    let mut entries: Vec<(u64, (u64, u64))> = registry
        .iter()
        .map(|entry| {
            let used = entry.value().last_used.load(Ordering::Relaxed);
            (used, *entry.key())
        })
        .collect();
    if count < entries.len() {
        entries.select_nth_unstable(count);
        entries.truncate(count);
    }
    for (used, key) in entries {
        registry.remove_if(&key, |_, entry| {
            entry.last_used.load(Ordering::Relaxed) == used
        });
    }
}

/// The number of distinct (target_node_id, service) pairs the caller-side
/// reply-subscription registry holds: about 2 MiB of them. A caller that
/// cycles over more pairs than this subscribes again, a round trip, on most
/// calls. When it is full, a new pair evicts the least recently used ones ([`MeshNode::call`] used to refuse it with
/// [`RpcError::NoRoute`] instead, for the life of the process, since
/// entries leave otherwise only when their peer fails).
pub const MAX_REPLY_SUBSCRIPTIONS: usize = 16 * 1024;

/// How many times `ensure_reply_subscription` attempts the reply-channel
/// subscribe before giving up.
///
/// The reply prefix is origin-bound on the server (H3), and that binding
/// resolves against the TOFU pin installed from our signature-verified
/// direct capability announcement. A caller making its first call — or
/// one whose pin was dropped with a failed session — can legitimately
/// race ahead of its own announcement, so a single rejection is not
/// evidence of a permanent authorization failure. Three attempts covers
/// the announce + verify + pin round trip without turning a genuine
/// denial into a long stall.
const REPLY_SUBSCRIBE_ATTEMPTS: usize = 3;

/// How many fenced subscribe passes `ensure_reply_subscription` makes
/// while the target still has a session. Each extra pass needs another
/// replacement to land inside it, so a few bound a rotation storm without
/// failing a call to a reachable peer.
const REPLY_SUBSCRIBE_FENCED_PASSES: usize = 3;

/// Base backoff between reply-subscribe attempts; multiplied by the
/// attempt number, so waits are ~8 ms then ~16 ms.
///
/// Deliberately small. The corrective announce and the retry travel the
/// same session as the subscribe, so the wait only has to cover the
/// peer's receive-and-verify of an announcement it already has in hand —
/// not a fresh round trip. Sizing it generously would be actively
/// harmful: this cost lands on a caller's FIRST call to a target, and a
/// first call is frequently the one under a latency policy. At 75 ms the
/// hedge suite's 50 ms hedge window elapsed before the primary leg's
/// request was even sent, so the primary never ran and the policy
/// silently degraded to "always use the backup".
const REPLY_SUBSCRIBE_BACKOFF: std::time::Duration = std::time::Duration::from_millis(8);

/// The caller-side [`OrgProofIntent`] checks that do NOT need the finalized
/// request body: the intent's capability must match the invoked service
/// (`nrpc:<service>`), and the requested TTL must be an honest, finite
/// lifetime the provider will accept. Shared by the eager mint
/// ([`sign_admission_proof`]) and the lazy-opening ENTRIES
/// ([`MeshNode::call_client_stream`] / [`MeshNode::call_duplex`], slice 2.1)
/// so a mismatched intent fails LOCAL at the call — never at the first
/// `send`, and never reaching a provider as a `CapabilityMismatch` denial
/// (Kyra #47 tail, verbatim clauses).
fn validate_org_proof_intent(intent: &OrgProofIntent, service: &str) -> Result<(), RpcError> {
    // The intent's capability must match the invoked service (`nrpc:<service>`),
    // else the provider would deny `CapabilityMismatch` — fail the caller locally
    // (Kyra #47 tail).
    let expected = CapabilityAuthorityId::for_tag(&format!("nrpc:{}", service));
    if intent.capability != expected {
        return Err(RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!(
                "org admission: intent capability does not match the invoked service `{}`",
                service
            ),
        });
    }
    // The requested TTL must be an honest, finite lifetime the provider will
    // accept: fail the CALLER locally unless `1..=MAX_ORG_PROOF_TTL_SECS`
    // (Kyra #47 tail). This is the SAME ceiling (`org_call::MAX_ORG_PROOF_TTL_SECS`,
    // 30 s) the provider enforces at verify time (§2.3), so a caller cannot mint a
    // proof the provider is guaranteed to reject as `TtlTooLong`. We do NOT clamp:
    // silently capping would mint a proof with a lifetime the caller did not
    // request. 0 is rejected too — a proof that expires within the same whole
    // second is not a usable credential and only differs from a live one inside
    // the provider's clock-skew tolerance, so it must not be treated as a valid
    // request.
    if intent.proof_ttl_secs == 0 || intent.proof_ttl_secs > MAX_ORG_PROOF_TTL_SECS {
        return Err(RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!(
                "org admission: proof TTL {}s out of range (1..={MAX_ORG_PROOF_TTL_SECS})",
                intent.proof_ttl_secs
            ),
        });
    }
    Ok(())
}

/// The unary `call`'s verbatim provider-binding clause (E2.1), shared by
/// every protected caller: the proof binds EXACTLY ONE provider (P).
/// Refuse to publish it to a transport target that is not P: look up the
/// pinned entity for `target_node_id` and require it to equal
/// `intent.provider`. Publishing an A-bound proof to provider B would
/// DISCLOSE the credential to the wrong peer and can only end in a remote
/// binding denial — fail the caller LOCALLY instead (Kyra #47 tail). An
/// unpinned target (no TOFU binding yet) is refused too: we cannot prove
/// it is P.
fn check_provider_binding(
    mesh: &MeshNode,
    target_node_id: u64,
    intent: &OrgProofIntent,
) -> Result<(), RpcError> {
    match mesh.peer_entity_id(target_node_id) {
        Some(pinned) if pinned == intent.provider => Ok(()),
        Some(_) => Err(RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!(
                "org admission: proof provider does not match the pinned entity \
                 of target {target_node_id:#x}"
            ),
        }),
        None => Err(RpcError::Codec {
            direction: CodecDirection::Encode,
            message: format!(
                "org admission: target {target_node_id:#x} has no pinned entity \
                 to bind the proof to"
            ),
        }),
    }
}

/// The shared FINALIZATION step of every protected call (E2.1 / contract 2):
/// sign the admission proof over the **finalized** `req` (the digest strips
/// the header, so caller + provider agree), append exactly one proof header,
/// then validate the FINAL wire — the finalized wire bounds AND the one-packet
/// measurement. The unary `call`'s verbatim block, shared by the eager
/// streaming mint ([`MeshNode::call_streaming`]) and the lazy-opening mint of
/// client-streaming / duplex (slice 2.1: the initial REQUEST is finalized at
/// the first `send`/`finish`, its body IS the first chunk, and the signed
/// opening binds it — [`org_request_digest`] covers the body).
///
/// The exactly-one-header discipline holds here: only the builder sets the
/// proof header — reject a caller-supplied one rather than appending a second
/// and letting the provider deny `MultipleHeaders`.
fn attach_signed_admission(
    mesh: &MeshNode,
    target_node_id: u64,
    call_id: u64,
    intent: &OrgProofIntent,
    req: &mut RpcRequestPayload,
    call_shape: RpcCallShape,
) -> Result<PendingRelay, RpcError> {
    if req
        .headers
        .iter()
        .any(|(name, _)| name == ORG_ADMISSION_HEADER)
    {
        return Err(RpcError::Codec {
            direction: CodecDirection::Encode,
            message: "org admission: request already carries a net-org-admission header"
                .to_string(),
        });
    }
    // §1.3: a STREAMING proof binds the RECEIVING session's full Noise
    // handshake hash — the exact session this call rides. A streaming mint
    // without one (a hand-built session) fails LOCAL, fail-closed. The unary
    // proof carries no session binding (§1.3 is streaming-only).
    let session_binding = match call_shape {
        RpcCallShape::Unary => None,
        _ => mesh.peer_session_binding(target_node_id),
    };
    // The relay rides the same single packet as the request and its proof.
    // If finalizing with it fails any bound (header count, field size, the
    // packet), drop it and finalize again without it: the call matters more
    // than the relay, which is not marked sent and so stays due.
    if let Some(set_digest) = attach_relayed_org_revocations(mesh, intent, req) {
        if finalize_signed_admission(intent, call_id, req, call_shape, session_binding).is_ok() {
            return Ok(PendingRelay(Some((intent.provider.clone(), set_digest))));
        }
        req.headers.retain(|(name, _)| {
            name != ORG_ADMISSION_HEADER
                && name
                    != crate::adapter::net::behavior::org_revocation_relay::ORG_REVOCATIONS_HEADER
        });
    }
    finalize_signed_admission(intent, call_id, req, call_shape, session_binding)?;
    Ok(PendingRelay(None))
}

/// The relay a protected request carries, recorded as sent (see
/// `NodeRelayState::mark_relayed`) only once the request is published.
/// Dropped unsent, it records nothing and the relay stays due.
#[must_use = "call `sent` once the request is published"]
struct PendingRelay(Option<(crate::adapter::net::identity::EntityId, [u8; 32])>);

impl PendingRelay {
    /// The request was published: the provider has this set.
    fn sent(self, mesh: &MeshNode) {
        if let Some((provider, set_digest)) = self.0 {
            mesh.org_relay().mark_relayed(&provider, set_digest);
        }
    }
}

/// Sign the admission proof over the finalized `req`, append it, and check
/// the final wire's field bounds.
fn finalize_signed_admission(
    intent: &OrgProofIntent,
    call_id: u64,
    req: &mut RpcRequestPayload,
    call_shape: RpcCallShape,
    session_binding: Option<[u8; 32]>,
) -> Result<(), RpcError> {
    let header = sign_admission_proof(intent, call_id, req, call_shape, session_binding)?;
    req.headers.push(header);
    req.validate_wire_bounds().map_err(|e| RpcError::Codec {
        direction: CodecDirection::Encode,
        message: format!("org admission: finalized request exceeds wire bounds: {e}"),
    })?;
    Ok(())
}

/// Caller side of the cross-org revocation relay: on a cross-org protected
/// call, attach this node's retained revocation material for the acting org
/// (newest first, within the relay budget) unless the same set went to this
/// provider recently. Returns the attached set's digest, for the caller to
/// record once the request is sent. A caller-set relay header is left
/// alone, and so is a request with no header slot left for the relay AND
/// the admission proof that follows it.
///
/// The due check runs first, from the cached set digest: in steady state
/// the set is not due, and nothing is copied or encoded.
fn attach_relayed_org_revocations(
    mesh: &MeshNode,
    intent: &OrgProofIntent,
    req: &mut RpcRequestPayload,
) -> Option<[u8; 32]> {
    use crate::adapter::net::behavior::org_revocation_relay::{
        encode_relay_header, MAX_RELAY_HEADER_BYTES, ORG_REVOCATIONS_HEADER,
    };
    if intent.acting_org == intent.provider_owner_org
        || req.headers.len() + 2 > crate::adapter::net::cortex::MAX_RPC_HEADERS
        || req.headers.iter().any(|(n, _)| n == ORG_REVOCATIONS_HEADER)
    {
        return None;
    }
    let store = mesh.org_revocation_store()?;
    let set_digest = store.relay_set_digest(&intent.acting_org)?;
    if !mesh.org_relay().relay_due(&intent.provider, set_digest) {
        return None;
    }
    let material = store.relay_material(&intent.acting_org);
    // Keep a small request to one packet: leave room for the proof (about a
    // kilobyte) and the rest of the frame. A larger one takes more anyway.
    let size = request_wire_size(req) + 2048;
    let packet = crate::adapter::net::protocol::MAX_PAYLOAD_SIZE;
    let room = match packet.checked_sub(size) {
        Some(room) => room.min(MAX_RELAY_HEADER_BYTES),
        None => MAX_RELAY_HEADER_BYTES,
    };
    let value = encode_relay_header(&material, room)?;
    req.headers
        .push((ORG_REVOCATIONS_HEADER.to_string(), value));
    Some(set_digest)
}

/// Mint a random 64-bit call_id. Used as the correlation token
/// for REQUEST/RESPONSE pairing. The fold keys pending oneshots on
/// this value; any session peer with publish access to the reply
/// channel could ship a forged RESPONSE if it could guess the
/// value. Sequential u64s are predictable from any peer that
/// observes a single allocation; random u64s collide with 2^-64
/// probability per call and are unpredictable to observing peers.
///
/// **PERF_AUDIT §3.8** — pre-fix this called `getrandom::fill` for
/// 8 bytes per RPC — one OS entropy syscall per call
/// (BCryptGenRandom on Windows, ~200-400 ns; somewhat cheaper on
/// Linux). Now each thread refills a small pool of raw OS entropy
/// ([`CALL_ID_ENTROPY_POOL_BYTES`]) with a single `getrandom`
/// syscall and hands out 8 bytes per call, amortizing the syscall
/// across [`CALL_ID_ENTROPY_POOL_BYTES`]/8 mints.
///
/// Every minted id is still raw OS entropy — NOT the output of a
/// userspace PRNG — so the unpredictability-to-peers property is
/// byte-for-byte identical to the pre-§3.8 per-call fill. (An
/// earlier draft of this fix streamed ids from a thread-local
/// SplitMix64; that was unsound for this threat model: call_ids
/// are sent to callees by design, and SplitMix64's output
/// finalizer is a public bijection, so a single observed id
/// reveals the generator state and with it every FUTURE call_id
/// minted on that thread — letting one callee forge responses to
/// races on calls addressed to other peers. Raw pooled entropy
/// has no such state to recover.)
///
/// If the pool refill fails, falls back to a process-global
/// monotonic counter rather than returning `0`: two concurrent
/// callers that both minted `0` would `register(0, …)` over each
/// other, so the first caller's oneshot closes with
/// `RecvError::Closed` (a spurious `Transport` error, not the clean
/// timeout the all-distinct path yields). The counter keeps ids
/// distinct (predictable on entropy failure, but the S-4
/// `from_node` gate still blocks cross-peer forgery, and such calls
/// time out anyway). `getrandom::fill` failure is a fatal-
/// environment signal (no `/dev/urandom`, broken syscall) and the
/// broader stack won't be functional anyway; the pool cursor is
/// left exhausted so the next mint retries the refill. `0` is
/// reserved as a sentinel and never returned.
/// Mint the `net-org-admission` proof header for a protected call (E2.1,
/// `ORG_SCOPED_STREAMING_PLAN.md` contract 2) — the mint helper SHARED by
/// the unary [`MeshNode::call`] and the protected streaming caller: sign
/// the call binding over THIS `call_id` and the finalized `req` (via the
/// shared [`org_request_digest`], which strips any admission header, so the
/// caller signing and the provider verifying derive the SAME digest) under
/// the caller's [`OrgProofIntent`].
///
/// `call_shape` selects the proof: [`RpcCallShape::Unary`] mints the
/// unchanged [`OrgCallProof`]; a streaming shape mints an
/// [`OrgStreamCallProof`] whose `kind` is the shape's wire kind and whose
/// `session_binding` MUST be the Noise handshake hash of the exact session
/// the call rides (§1.3 — a streaming proof without one is a caller
/// construction error, refused locally). Returns the single header the
/// caller appends.
fn sign_admission_proof(
    intent: &OrgProofIntent,
    call_id: u64,
    req: &RpcRequestPayload,
    call_shape: RpcCallShape,
    session_binding: Option<[u8; 32]>,
) -> Result<(String, Vec<u8>), RpcError> {
    validate_org_proof_intent(intent, &req.service)?;
    let digest = org_request_digest(req).map_err(|e| RpcError::Codec {
        direction: CodecDirection::Encode,
        message: format!("org admission: request digest failed: {e}"),
    })?;
    // Derive the expiry from a NANOSECOND base (Kyra #47 tail): `current_timestamp()`
    // is whole seconds, so `secs * 1e9` truncates the sub-second remainder and
    // expires a proof up to ~1s early; a nanosecond `now` avoids that.
    let ttl_secs = intent.proof_ttl_secs;
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let expiry = now_ns.saturating_add(ttl_secs.saturating_mul(1_000_000_000));
    let bytes = match call_shape {
        RpcCallShape::Unary => {
            let proof = OrgCallProof::sign_for_call(
                &intent.caller,
                intent.membership.clone(),
                intent.dispatcher.clone(),
                intent.capability_grant.clone(),
                intent.acting_org,
                intent.provider_owner_org,
                intent.provider.clone(),
                call_id,
                intent.capability,
                expiry,
                digest,
            );
            proof.encode().map_err(|e| RpcError::Codec {
                direction: CodecDirection::Encode,
                message: format!("org admission: proof encode failed: {e}"),
            })?
        }
        RpcCallShape::ServerStreaming | RpcCallShape::ClientStreaming | RpcCallShape::Duplex => {
            let kind = call_shape.stream_kind().ok_or_else(|| RpcError::Codec {
                direction: CodecDirection::Encode,
                message: format!("org admission: call shape {call_shape:?} has no streaming kind"),
            })?;
            let session_binding = session_binding.ok_or_else(|| RpcError::Codec {
                direction: CodecDirection::Encode,
                message: "org admission: a streaming proof must bind the Noise handshake hash \
                              of the exact session it rides (§1.3)"
                    .to_string(),
            })?;
            let proof = OrgStreamCallProof::sign_for_stream_call(
                &intent.caller,
                intent.membership.clone(),
                intent.dispatcher.clone(),
                intent.capability_grant.clone(),
                intent.acting_org,
                intent.provider_owner_org,
                intent.provider.clone(),
                call_id,
                intent.capability,
                expiry,
                digest,
                kind,
                session_binding,
            );
            proof.encode().map_err(|e| RpcError::Codec {
                direction: CodecDirection::Encode,
                message: format!("org admission: proof encode failed: {e}"),
            })?
        }
    };
    Ok((ORG_ADMISSION_HEADER.to_string(), bytes))
}

/// Test/fixtures seam over the shared mint helper, so integration
/// witnesses feed the provider "the new caller's bytes" — literally the
/// caller-side mint output, not a hand-rolled proof.
#[cfg(any(test, feature = "fixtures"))]
pub fn test_sign_admission_proof(
    intent: &OrgProofIntent,
    call_id: u64,
    req: &RpcRequestPayload,
    call_shape: RpcCallShape,
    session_binding: Option<[u8; 32]>,
) -> Result<(String, Vec<u8>), RpcError> {
    sign_admission_proof(intent, call_id, req, call_shape, session_binding)
}

fn mint_random_call_id() -> u64 {
    thread_local! {
        // (pool, cursor). Cursor starts exhausted so the first
        // mint on each thread performs the initial refill.
        static CALL_ID_ENTROPY_POOL: std::cell::RefCell<([u8; CALL_ID_ENTROPY_POOL_BYTES], usize)> = const {
            std::cell::RefCell::new(([0u8; CALL_ID_ENTROPY_POOL_BYTES], CALL_ID_ENTROPY_POOL_BYTES))
        };
    }
    CALL_ID_ENTROPY_POOL.with(|cell| {
        let mut pool = cell.borrow_mut();
        let (buf, cursor) = &mut *pool;
        if *cursor >= CALL_ID_ENTROPY_POOL_BYTES {
            if getrandom::fill(buf).is_err() {
                // Entropy unavailable. Do NOT return 0 — concurrent
                // callers would all mint 0 and clobber each other's
                // pending entries. A process-global counter keeps ids
                // distinct (starts at 1, so it is non-zero until it
                // wraps the full u64 range, at which point the 0 is
                // mapped to 1 below).
                static CALL_ID_FALLBACK: std::sync::atomic::AtomicU64 =
                    std::sync::atomic::AtomicU64::new(1);
                let id = CALL_ID_FALLBACK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return if id == 0 { 1 } else { id };
            }
            *cursor = 0;
        }
        let mut id = [0u8; 8];
        id.copy_from_slice(&buf[*cursor..*cursor + 8]);
        *cursor += 8;
        // Reserve 0 as the "no correlation" sentinel: on the ~1-in-2^64
        // chance the pool yields all-zero bytes, remap to a fixed non-zero.
        match u64::from_le_bytes(id) {
            0 => 1,
            id => id,
        }
    })
}

/// Per-thread OS-entropy pool size for [`mint_random_call_id`].
/// 64 ids (512 bytes) per `getrandom` syscall — the syscall cost
/// is dominated by the fixed kernel round-trip, so batching 64
/// mints recovers ~98% of the per-call overhead while keeping the
/// amount of buffered future-id entropy per thread small.
const CALL_ID_ENTROPY_POOL_BYTES: usize = 64 * 8;

// ============================================================================
// Internal: tiny shims so the `serve_rpc` / `call` impls stay
// readable. The underlying state lives on `MeshNode`; these just
// rename the accessor methods locally.
// ============================================================================

impl MeshNode {
    fn rpc_client_pending(&self) -> Arc<crate::adapter::net::cortex::RpcClientPending> {
        self.rpc_client_pending_arc()
    }
    fn identity_origin_hash(&self) -> u64 {
        self.public_key_origin_hash()
    }

    /// Caller-side helper that pairs `rpc_route_for_service` with
    /// the `RpcError::NoRoute { target, reason }` mapping every
    /// `Mesh::call*` entry point needs. Returning `Arc<RpcRoute>`
    /// keeps the hot-path allocation profile of the cache intact
    /// (one refcount bump per caller).
    fn rpc_route_or_no_route(
        &self,
        target_node_id: u64,
        service: &str,
    ) -> Result<Arc<super::mesh::RpcRoute>, RpcError> {
        self.rpc_route_for_service(service)
            .map_err(|reason| RpcError::NoRoute {
                target: target_node_id,
                reason,
            })
    }
}

// `proximity_graph()` is already a public accessor on MeshNode
// (see the existing `pub fn proximity_graph(&self) -> &Arc<...>`).
// `select_target` uses it directly; no shim needed.

// ============================================================================
// Errors.
// ============================================================================

/// Errors returned by [`MeshNode::serve_rpc`].
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    /// The service's `nrpc:` capability tag would make this node's
    /// announcement unacceptable: over the per-advertisement tag caps, or
    /// refused by this node's own capability fold. The registration was
    /// rolled back; protected dispatch requires that folded tag, so the
    /// handler could never have been reached.
    #[error("service capability refused, registration rolled back: {0}")]
    CapabilityRefused(String),
    /// The service name fails channel-name validation.
    #[error("invalid service name: {0}")]
    InvalidServiceName(String),
    /// A handler for this service is already registered on this
    /// node. Drop the prior `ServeHandle` to free the slot.
    #[error("already serving service `{0}` on this node")]
    AlreadyServing(String),
    /// The descriptor announces `pricing_terms`, but this serve path
    /// has no payment-admission gate — an announced price this path
    /// cannot enforce must never reach discovery (callers would see a
    /// priced tool that serves free). Serve paid tools via the SDK's
    /// `Mesh::serve_tool_paid` (native gate), or publish through the
    /// MCP adapter's `ServerPublisher::publish_tools` with a
    /// `payment_admission` gate.
    #[error(
        "tool `{0}` announces pricing_terms but this serve path cannot enforce payment — \
         serve paid tools via Mesh::serve_tool_paid, or publish via \
         ServerPublisher::publish_tools with payment_admission"
    )]
    UnenforceablePricing(String),
    /// The gated serve path (`Mesh::serve_tool_paid`) got a descriptor
    /// with **no** `pricing_terms`: a payment gate on an unannounced
    /// price means every caller is refused with no way to know why.
    /// Announce the price (the gate enforces it), or serve the tool
    /// free via `Mesh::serve_tool`.
    #[error(
        "tool `{0}` is served through the payment gate but announces no pricing_terms — \
         attach terms to the descriptor, or serve it free via Mesh::serve_tool"
    )]
    MissingPricingTerms(String),
    /// A configured A2A service announces an `A2aBounds` this wire
    /// cannot honor: its `max_prompt_bytes` exceeds the largest brief a
    /// request can actually carry.
    ///
    /// An announced bound is a promise a caller sizes its work against,
    /// and an over-large A2A request is not refused on arrival — it
    /// exceeds one packet and is never delivered at all, so the caller
    /// sees a silence indistinguishable from an absent peer. Refusing at
    /// serve time is the same discipline as
    /// [`UnenforceablePricing`](Self::UnenforceablePricing): a term this
    /// path cannot enforce must never reach discovery.
    #[error("a2a service bounds cannot be honored by the wire: {0}")]
    A2aUndeliverableBounds(String),
    /// A configured paid A2A service could not be served as
    /// configured: no admission gate, or an admission journal that is
    /// missing, unreadable, or already owned by another live holder.
    /// Refused at serve time because the alternative is worse — a
    /// service whose catalog announces a price would otherwise come up
    /// serving that work for free, or with two writers over one set of
    /// admissions.
    #[error(
        "paid A2A service is misconfigured and must not degrade to free: {0} — \
         fix the configuration, or publish the service as free"
    )]
    A2aPaidMisconfigured(String),
    /// A protected (`serve_rpc_protected`) registration was attempted with no
    /// installed node authority (E1.1). Org admission needs the provider's
    /// proven owner org + revocation store; without them the handler could
    /// never admit, so registration is refused up front rather than serving a
    /// service that denies every call.
    #[error(
        "protected service `{0}` requires an installed node authority; adopt one before serving"
    )]
    ProtectedAuthorityRequired(String),
    /// A protected registration was given an admission mode that is not
    /// org-protected (`PublicAuthenticated`), or otherwise failed the
    /// [`RegisteredRpcService::protected`] shape check.
    #[error("invalid protected registration: {0}")]
    InvalidProtectedRegistration(String),
    /// A subnet-exported registration whose declared crossing is not
    /// currently authorized (SUBNET_AUTH_PLAN.md D7): no boundary set
    /// or gateway credentials installed, the binding is not an exact
    /// declared boundary, exact `EXPORT` is absent, or the epochs /
    /// expiry / floors have moved past the binding.
    #[error("subnet export not authorized: {0}")]
    SubnetExportUnauthorized(String),
}

/// A publicly announced provider of a service together with its
/// currently verified owner organization, both sampled from one
/// capability-fold snapshot (SUBNET_AUTH_SDK_PLAN.md R1).
///
/// Produced only by [`MeshNode::public_owned_service_providers`]; the
/// projection is the ingest-verified owner cert's org, floor-retractable,
/// never a caller-claimed value. `provider` is the entity the projection
/// itself named AND the live session pin, which that seam requires to be
/// equal — never a node-id resolution the caller has to trust.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicOwnedProvider {
    /// The provider entity: the verified publisher, confirmed against
    /// its live AEAD session pin.
    pub provider: crate::adapter::net::identity::EntityId,
    /// The provider's verified owner organization.
    pub owner_org: crate::adapter::net::behavior::org::OrgId,
}

/// The admission shape for a serve registration (E1.1), threaded from the
/// public/protected serve wrappers into the shared [`Self::serve_rpc_unary_impl`]
/// and [`Self::serve_rpc_streaming_impl`]. E1.8, updated for slice 1.5:
/// server-streaming HAS a protected form (`serve_rpc_owner_scoped_streaming` /
/// `serve_rpc_granted_streaming`, contract 5); client-streaming and duplex still
/// have none (their protected admission is a later stage).
enum ProtectedAdmission {
    /// Legacy v0.4 public: `PublicAuthenticated` + a trivial allow-all policy.
    Public,
    /// Org-protected: an org admission mode + the explicit provider policy.
    Protected {
        admission: OrgAdmission,
        provider_policy: OrgProviderPolicy,
    },
    /// OA3-4b1 owner-scoped: `OwnerScoped` visibility (emitted only as an
    /// encrypted owner-audience announcement, never plaintext),
    /// [`OrgAdmission::OwnerDelegated`] invocation authority, and an explicit
    /// provider policy.
    OwnerScoped { provider_policy: OrgProviderPolicy },
    /// OA3-4b2 granted-audience: `GrantedAudience` visibility (emitted only as an
    /// encrypted grant-audience announcement, never plaintext),
    /// [`OrgAdmission::CrossOrgGranted`] invocation authority, and an explicit
    /// provider policy.
    Granted { provider_policy: OrgProviderPolicy },
    /// Both of the above under one name: `OwnerAndGranted` visibility and
    /// [`OrgAdmission::OwnerOrGranted`] invocation authority.
    OwnerOrGranted { provider_policy: OrgProviderPolicy },
    /// SUBNET_AUTH_PLAN.md D7: an org-protected registration additionally
    /// bound to ONE exact declared subnet crossing. Dispatch revalidates
    /// the binding against live gateway/boundary/epoch state per call,
    /// BEFORE org admission; discovery visibility stays `Public` —
    /// subnet export is an execution boundary, not a discovery mode.
    SubnetExported {
        admission: OrgAdmission,
        export: SubnetExportBinding,
        provider_policy: OrgProviderPolicy,
    },
    /// Test-only (review-7 RED negative control): a protected registration whose
    /// dispatch bypasses ONLY `verify_org_admission`. Not reachable from any
    /// production serve wrapper; compiled out entirely without `cfg(test)`.
    #[cfg(test)]
    ProtectedRedWitnessDisabled {
        admission: OrgAdmission,
        provider_policy: OrgProviderPolicy,
    },
}

impl ProtectedAdmission {
    /// The announcement visibility this registration mode carries — the
    /// discriminator the local-service registry stores so emission can exclude
    /// owner-scoped / granted `nrpc:` tags from the plaintext broadcast
    /// (OA3-4b1 / OA3-4b2).
    fn visibility(&self) -> CapabilityVisibility {
        match self {
            Self::Public | Self::Protected { .. } | Self::SubnetExported { .. } => {
                CapabilityVisibility::Public
            }
            Self::OwnerScoped { .. } => CapabilityVisibility::OwnerScoped,
            Self::Granted { .. } => CapabilityVisibility::GrantedAudience,
            Self::OwnerOrGranted { .. } => CapabilityVisibility::OwnerAndGranted,
            #[cfg(test)]
            Self::ProtectedRedWitnessDisabled { .. } => CapabilityVisibility::Public,
        }
    }

    /// The response-routing policy this registration mode carries.
    ///
    /// A legacy public service keeps the AV-5 roster fallback: an honest
    /// caller that reconnected under a new `NodeId` (its cached direct route
    /// went stale) is still reachable through its signed subscriber roster
    /// subscription, so a pre-send miss fans out rather than dropping.
    ///
    /// Every org-protected mode is [`ResponseRouteFallback::DirectOnly`]. The
    /// roster leg buys them nothing — admission already required a pinned
    /// direct session ([`resolve_direct_caller`] refuses a caller it cannot
    /// bind to the AEAD-authenticated peer), so a protected response always
    /// has an authenticated unicast target or no legitimate destination at
    /// all. And it costs them the confidentiality guarantee the mode exists
    /// to provide: `<service>.replies.<caller_origin>` is auto-registered as
    /// a DEFAULT-PERMISSIVE prefix by the SDK
    /// (`sdk::mesh_rpc::auto_register_rpc_channels`), and `authorize_subscribe`
    /// does not bind a subscriber to the origin named in the channel, so ANY
    /// peer may hold a live subscription to another caller's reply channel.
    /// Roster-fanning a `CrossOrgGranted` response onto that channel
    /// discloses an org-confidential body to every such subscriber.
    ///
    /// The two reachable triggers are both ordinary operation, not attack
    /// preconditions: eviction from the `RPC_CALLER_CACHE_CAP`-bounded route
    /// cache under concurrency, and `PeerPublishOutcome::NoSession` when the
    /// caller's session dropped between admission and send. Dropping the
    /// frame in both cases is correct — the caller times out, which is the
    /// same outcome it already gets from a full response drainer channel.
    fn response_route_fallback(&self) -> ResponseRouteFallback {
        match self {
            Self::Public => ResponseRouteFallback::RosterOnStaleDirect,
            Self::Protected { .. }
            | Self::OwnerScoped { .. }
            | Self::Granted { .. }
            | Self::OwnerOrGranted { .. }
            | Self::SubnetExported { .. } => ResponseRouteFallback::DirectOnly,
            // The RED negative control must route exactly like the protected
            // registration it is the control FOR, or the witness would differ
            // from production on the response leg as well as the gate.
            #[cfg(test)]
            Self::ProtectedRedWitnessDisabled { .. } => ResponseRouteFallback::DirectOnly,
        }
    }
}

// ============================================================================
// Typed-call helper.
// ============================================================================

/// Wire-shape failures from [`typed_call`]. Distinct variants
/// for transport (no route, timeout, etc.) vs codec (serde /
/// postcard) so service-specific client error enums can wrap
/// each independently. Server-level (application) errors are
/// decoded into `Resp` itself — the client matches on the
/// resulting `Resp::Error(...)` variant.
#[derive(Debug, thiserror::Error)]
pub enum TypedCallError {
    /// Transport-level failure surfaced by [`MeshNode::call`].
    #[error("transport: {0}")]
    Transport(#[from] RpcError),
    /// Request serialization or response deserialization failed.
    #[error("codec: {0}")]
    Codec(String),
}

impl From<postcard::Error> for TypedCallError {
    fn from(e: postcard::Error) -> Self {
        Self::Codec(e.to_string())
    }
}

/// Send a postcard-encoded request to a remote RPC service and
/// decode the postcard-encoded reply. The shared shape every
/// substrate-internal RPC client wants:
///
/// 1. `postcard::to_allocvec(request)` → wire body.
/// 2. `MeshNode::call(target, service, body, opts{deadline})`.
/// 3. `postcard::from_bytes::<Resp>(reply.body)`.
///
/// Caller wraps the returned `Resp` in its own typed-error
/// surface (typically a `Server` variant that holds the
/// service-specific error enum decoded from `Resp`). Returning
/// `TypedCallError` here keeps the wrapper code to a one-line
/// `From<TypedCallError>` impl per client.
pub async fn typed_call<Req, Resp>(
    mesh: &std::sync::Arc<crate::adapter::net::MeshNode>,
    target_node_id: u64,
    service: &str,
    request: &Req,
    deadline: std::time::Duration,
) -> Result<Resp, TypedCallError>
where
    Req: serde::Serialize,
    Resp: serde::de::DeserializeOwned,
{
    let body = postcard::to_allocvec(request)?;
    let opts = CallOptions {
        deadline: Some(std::time::Instant::now() + deadline),
        ..Default::default()
    };
    let reply = mesh
        .call(target_node_id, service, Bytes::from(body), opts)
        .await?;
    Ok(postcard::from_bytes(&reply.body)?)
}

// ============================================================================
// Helpers.
// ============================================================================

/// Detect the "no session to the target node id" sub-case of
/// [`AdapterError::Connection`]. The publish path can surface
/// this through one of two messages depending on which inner
/// helper landed it:
///
///   - `"publish: no session for subscriber {hash}"` — emitted
///     by `mesh.rs::publish_to_peer` when the subscriber-roster
///     path can't find an active session.
///   - `"no session to publisher {hash}"` — emitted by the lower
///     mesh.rs send path when there's no active session to the
///     target's publisher record at all.
///
/// Both mean "I can't reach this peer". When we observe either,
/// we surface as [`RpcError::NoRoute`] rather than `Transport`
/// because retrying the same target without a session is
/// pointless and the right behavior for a routing helper is to
/// try a different target.
fn classify_publish_no_session(err: &AdapterError) -> bool {
    match err {
        AdapterError::Connection(msg) => {
            msg.contains("no session for subscriber") || msg.contains("no session to publisher")
        }
        _ => false,
    }
}

fn instant_to_unix_nanos(instant: Instant) -> u64 {
    // `Instant` is monotonic and not wall-clock — convert via the
    // delta from now plus current SystemTime. The result drifts
    // marginally with wall-clock skew but is good enough for
    // server-side deadline-already-passed short-circuits (which are
    // the only consumer of `deadline_ns`).
    let now_instant = Instant::now();
    let now_wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    if instant >= now_instant {
        let delta = instant.duration_since(now_instant);
        now_wall.saturating_add(delta.as_nanos() as u64)
    } else {
        let delta = now_instant.duration_since(instant);
        now_wall.saturating_sub(delta.as_nanos() as u64)
    }
}

#[allow(dead_code)]
fn _ensure_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ServeHandle>();
    assert_send_sync::<RpcCancellationToken>();
    assert_send_sync::<RpcContext>();
    assert_send_sync::<RpcHandlerError>();
    assert_send_sync::<RpcStatus>();
    assert_send_sync::<RpcReply>();
    assert_send_sync::<CallOptions>();
}

#[cfg(test)]
mod reply_subscribe_retry_tests {
    /// The retry condition and the corrective-announce latch are two
    /// separate decisions, and re-fusing them is a silent regression:
    /// the loop still compiles, still retries once, and only misbehaves
    /// on a caller's very first call to a target — precisely the case
    /// the retry exists for.
    ///
    /// The failure it reintroduces: attempt 0 rejected, claims the
    /// latch, announces. Attempt 1 rejected (the announce is still in
    /// flight), finds the latch spent, reads `false` as "not retryable"
    /// and breaks — throwing away the remaining attempt and returning
    /// `NoRoute` for a target that would have accepted a moment later.
    ///
    /// Structural rather than behavioural: exercising the loop needs two
    /// live sessions and a server that rejects exactly twice. So pin the
    /// shape instead — the latch may appear only as a statement guarding
    /// the announce, never inside the expression bound to `retryable`.
    ///
    /// Scans the production function only. `ensure_reply_subscription`
    /// is above every `#[cfg(test)]` module in this file, so truncating
    /// at the first one keeps this test from matching its own prose.
    #[test]
    fn the_announce_latch_does_not_gate_the_retry() {
        let src = include_str!("mesh_rpc.rs");
        let start = src
            .find("    async fn ensure_reply_subscription(")
            .expect("ensure_reply_subscription must exist");
        let end = src
            .find("\n#[cfg(test)]")
            .expect("this file has test modules");
        assert!(
            start < end,
            "ensure_reply_subscription moved below the test modules; this scan \
             would read its own source"
        );
        let body = &src[start..end];

        let retryable = body
            .find("let retryable = ")
            .expect("the retry decision must still be a named binding");
        let stmt_end = body[retryable..]
            .find(';')
            .expect("the retryable binding must terminate");
        let binding = &body[retryable..retryable + stmt_end];
        assert!(
            !binding.contains("claim_corrective_announce"),
            "regression: the once-per-target announce latch is back inside the \
             retry condition ({binding:?}). Attempt 1 would then read a spent \
             latch as a permanent denial and abandon the announcement attempt \
             0 had just sent. The latch bounds ANNOUNCES, not attempts."
        );
        assert!(
            binding.contains("warrants_reannounce"),
            "the retry condition must remain the `Unauthorized` test — \
             retrying anything else cannot change the answer"
        );
        assert!(
            body.contains("self.claim_corrective_announce(target_node_id) {"),
            "regression: the corrective announce must stay behind the \
             once-per-target latch, or one persistently-denying target turns \
             every RPC into extra rate-limit-bypassing capability broadcasts"
        );
        assert!(
            body.contains("provisional_rejecter"),
            "S0e §3 row 13: a provisional rejecter must not reach the latch at \
             all — its Subscribe refusal is a policy answer, and this announce \
             bypasses the rate limit"
        );
    }
}

#[cfg(test)]
mod origin_cache_tests {
    use super::*;

    /// KC7 (Kyra E1 audit) — the response-route cache is populated
    /// ONLY for a trustworthy destination. Because the cache is keyed
    /// on the wire-claimed `origin_hash`, a frame whose claimed origin
    /// does not match the AEAD-authenticated `from_node` peer's OWN
    /// origin (a malicious node stamping a victim's origin), a control
    /// frame, an unpinned peer, or the loopback sentinel must NEVER
    /// establish a destination — so a denied/forged frame can't
    /// redirect a legitimate call's response.
    #[test]
    fn response_route_trust_requires_authenticated_direct_origin() {
        let victim_origin = 0x1111_2222_3333_4444u64;
        let peer_node = 0xABCDu64;

        // Honest: REQUEST, authenticated peer's own origin → trusted.
        assert!(response_route_is_trustworthy(
            peer_node,
            Some(DISPATCH_RPC_REQUEST),
            victim_origin,
            Some(victim_origin),
        ));

        // Forged: the claim (victim_origin) ≠ the authenticated peer's
        // real origin → REFUSED (the poison the fix prevents).
        assert!(!response_route_is_trustworthy(
            peer_node,
            Some(DISPATCH_RPC_REQUEST),
            victim_origin,
            Some(0x9999_9999_9999_9999),
        ));

        // Control frames never establish routing, even authenticated.
        for dispatch in [
            DISPATCH_RPC_CANCEL,
            DISPATCH_RPC_REQUEST_CHUNK,
            DISPATCH_RPC_REQUEST_GRANT,
        ] {
            assert!(!response_route_is_trustworthy(
                peer_node,
                Some(dispatch),
                victim_origin,
                Some(victim_origin),
            ));
        }

        // Unpinned peer (no authenticated entity) → refused.
        assert!(!response_route_is_trustworthy(
            peer_node,
            Some(DISPATCH_RPC_REQUEST),
            victim_origin,
            None,
        ));

        // Loopback/test sentinel (from_node == 0) → refused.
        assert!(!response_route_is_trustworthy(
            0,
            Some(DISPATCH_RPC_REQUEST),
            victim_origin,
            Some(victim_origin),
        ));

        // Non-decodable dispatch → refused.
        assert!(!response_route_is_trustworthy(
            peer_node,
            None,
            victim_origin,
            Some(victim_origin),
        ));
    }

    /// The crafted-origin memory-amplification guard (cubic P2): the reply-
    /// channel / origin-node caches are keyed by the *wire-claimed*
    /// `caller_origin`, which a single authed peer can vary freely. Spraying
    /// far more distinct origins than the capacity must NOT grow the cache —
    /// it stays pinned at `RPC_CALLER_CACHE_CAP`, evicting the coldest.
    #[test]
    fn origin_keyed_lru_bounds_under_crafted_origin_flood() {
        let cache: BoundedLru<(u64, u64), u64> = BoundedLru::new();
        let flood = (RPC_CALLER_CACHE_CAP as u64) * 4;
        for origin in 0..flood {
            // Call-scoped key: a peer sprays distinct `(origin, call_id)`
            // keys just as easily as distinct origins; the LRU still
            // bounds the footprint.
            cache.insert((origin, origin), origin);
        }
        assert_eq!(
            cache.0.lock().len(),
            RPC_CALLER_CACHE_CAP,
            "cache must stay at its capacity bound under a crafted-origin flood"
        );
        // The most-recently-seen window survives; the cold prefix is evicted.
        assert_eq!(cache.get((flood - 1, flood - 1)), Some(flood - 1));
        assert_eq!(cache.get((0, 0)), None);
    }

    /// PERF_AUDIT §3.8 — `mint_random_call_id` mints thousands of
    /// values from the pooled-entropy path, all of which must be
    /// distinct in practice (a duplicate would let two in-flight
    /// calls collide on the per-Mesh pending map). 100k samples is
    /// far below the 2^32 birthday-paradox boundary, so a
    /// regression that recycled pool bytes (cursor mis-advance,
    /// missed refill) would fail loudly. The loop also crosses the
    /// pool-refill boundary thousands of times (pool holds 64 ids),
    /// pinning the refill/cursor arithmetic.
    #[test]
    fn mint_random_call_id_produces_distinct_values_across_thousands_of_calls() {
        let mut seen = std::collections::HashSet::with_capacity(100_000);
        for _ in 0..100_000 {
            let id = super::mint_random_call_id();
            // 0 is the fallback sentinel — should not appear under
            // a working `getrandom` refill.
            assert_ne!(id, 0, "fallback-zero path triggered unexpectedly");
            assert!(seen.insert(id), "duplicate call_id minted: {:#x}", id);
        }
    }

    /// PERF_AUDIT §3.8 — minted ids are raw OS entropy: count
    /// set-bits across 10k mints and assert the fraction is near
    /// 0.5. A pool-management bug that handed out the zeroed
    /// initial buffer (or re-served a stale window) would skew
    /// this hard; properly random 64-bit ids have expected ~0.5
    /// set bits per sample with O(1/sqrt(N)) tolerance.
    #[test]
    fn mint_random_call_id_set_bit_density_is_balanced() {
        let n = 10_000u64;
        let mut total_set: u64 = 0;
        for _ in 0..n {
            total_set += super::mint_random_call_id().count_ones() as u64;
        }
        let bits_total = n * 64;
        let fraction = total_set as f64 / bits_total as f64;
        // Expected 0.5; tolerance generous (~3σ) to keep the test
        // reliable while still catching collapsed-pool regressions.
        assert!(
            (fraction - 0.5).abs() < 0.02,
            "set-bit density {} is too far from 0.5 — pool may be mismanaged",
            fraction
        );
    }

    /// Perf audit 92: a full registry makes room by evicting its least
    /// recently used entry, where a use is a write or a cache hit, instead
    /// of refusing every new pair for the life of the process.
    #[test]
    fn a_full_registry_evicts_its_least_recently_used_entries() {
        use dashmap::DashMap;
        let registry: DashMap<(u64, u64), ReplySubscription> = DashMap::new();
        let h = xxhash_rust::xxh3::xxh3_64(b"svc");
        for target in 0..8u64 {
            registry.insert(
                (target, h),
                ReplySubscription {
                    service: Arc::from("svc"),
                    written_at_generation: 0,
                    last_used: AtomicU64::new(super::next_reply_subscription_use()),
                },
            );
        }
        // Target 0 was written first but is in use; target 1 is now the
        // least recent.
        assert!(super::reply_subscription_covers(&registry, 0, h, "svc"));
        super::evict_least_recent_reply_subscriptions(&registry, 3);
        let mut left: Vec<u64> = registry.iter().map(|e| e.key().0).collect();
        left.sort_unstable();
        assert_eq!(left, [0, 4, 5, 6, 7], "the three least recent go");

        super::evict_least_recent_reply_subscriptions(&registry, 100);
        assert!(registry.is_empty(), "asking for more than there is");
    }

    /// PERF_AUDIT §3.5 — the reply-subscription registry's hot
    /// path must be a `(target, xxh3(service))` lookup, not a
    /// `Mutex<Vec<(u64, String)>>` linear scan. Pin the contract
    /// via `reply_subscription_covers` (the exact hot-path check):
    /// 1. distinct (target, service) pairs are distinct keys —
    ///    same service against two targets, and two services
    ///    against one target, never alias;
    /// 2. repeat insert of the same pair is idempotent and the
    ///    fast path keeps answering `true`;
    /// 3. an xxh3 COLLISION (same hash, different service name)
    ///    must NOT count as covered — a false positive here would
    ///    skip a needed subscribe and silently drop the colliding
    ///    service's replies. The stored-name verification turns it
    ///    into a re-subscribe instead;
    /// 4. the cap is enforced via `len()`, not a separate counter
    ///    that could drift.
    #[test]
    fn reply_subscriptions_keyed_by_target_and_service_hash() {
        use dashmap::DashMap;
        let registry: DashMap<(u64, u64), ReplySubscription> = DashMap::new();
        let h_a = xxhash_rust::xxh3::xxh3_64(b"svc-a");
        let h_b = xxhash_rust::xxh3::xxh3_64(b"svc-b");
        // Same target, different services → distinct entries.
        registry.insert(
            (0xAA, h_a),
            ReplySubscription {
                service: Arc::from("svc-a"),
                written_at_generation: 0,
                last_used: AtomicU64::new(0),
            },
        );
        registry.insert(
            (0xAA, h_b),
            ReplySubscription {
                service: Arc::from("svc-b"),
                written_at_generation: 0,
                last_used: AtomicU64::new(0),
            },
        );
        assert!(super::reply_subscription_covers(
            &registry, 0xAA, h_a, "svc-a"
        ));
        assert!(super::reply_subscription_covers(
            &registry, 0xAA, h_b, "svc-b"
        ));
        // Same service, different targets → distinct entries.
        assert!(!super::reply_subscription_covers(
            &registry, 0xBB, h_a, "svc-a"
        ));
        registry.insert(
            (0xBB, h_a),
            ReplySubscription {
                service: Arc::from("svc-a"),
                written_at_generation: 0,
                last_used: AtomicU64::new(0),
            },
        );
        assert!(super::reply_subscription_covers(
            &registry, 0xBB, h_a, "svc-a"
        ));
        // Idempotent — repeat insert overwrites with the identical
        // value; the fast path keeps answering true.
        registry.insert(
            (0xAA, h_a),
            ReplySubscription {
                service: Arc::from("svc-a"),
                written_at_generation: 0,
                last_used: AtomicU64::new(0),
            },
        );
        assert!(super::reply_subscription_covers(
            &registry, 0xAA, h_a, "svc-a"
        ));
        assert_eq!(registry.len(), 3);
        // xxh3 collision: "svc-evil" hashing to h_a (forced here —
        // xxh3_64 collisions are computable offline since the hash
        // isn't cryptographic) must NOT cover "svc-a"'s slot, and
        // vice versa. The hash-only DashSet shape this replaced
        // answered `true` and silently skipped the subscribe.
        assert!(
            !super::reply_subscription_covers(&registry, 0xAA, h_a, "svc-evil"),
            "hash collision must not satisfy the membership check for a \
             different service name"
        );
        // After the colliding service legitimately subscribes (slot
        // overwritten), the original service degrades to
        // re-subscribe — covered must flip to false for it, never
        // silently true for both.
        registry.insert(
            (0xAA, h_a),
            ReplySubscription {
                service: Arc::from("svc-evil"),
                written_at_generation: 0,
                last_used: AtomicU64::new(0),
            },
        );
        assert!(super::reply_subscription_covers(
            &registry, 0xAA, h_a, "svc-evil"
        ));
        assert!(!super::reply_subscription_covers(
            &registry, 0xAA, h_a, "svc-a"
        ));
    }

    /// The fence rollback must remove the entry ITS OWN call wrote, and
    /// leave a newer one alone.
    ///
    /// The losing sequence, which removing by key alone produced: call A
    /// snapshots generation 0 and inserts; the peer fails and recovers;
    /// call B snapshots generation 1, subscribes successfully on the new
    /// session and inserts; call A finally reaches its fence, sees the
    /// generation moved, and deletes B's entry. B's caller believes it
    /// is subscribed — it is, and correctly so — but the cache no longer
    /// says so, and its next RPC re-subscribes for nothing.
    ///
    /// Not a correctness hole (the redundant subscribe is idempotent),
    /// which is why the stamp is cheap insurance rather than a fix for
    /// data loss. Modelled rather than raced: two RPC calls interleaving
    /// around a session failure is not something the harness schedules
    /// deterministically.
    #[test]
    fn the_fence_rollback_spares_a_newer_calls_entry() {
        use dashmap::DashMap;
        let registry: DashMap<(u64, u64), ReplySubscription> = DashMap::new();
        let key = (0xAAu64, xxhash_rust::xxh3::xxh3_64(b"svc"));

        // Call A, at generation 0.
        registry.insert(
            key,
            ReplySubscription {
                service: Arc::from("svc"),
                written_at_generation: 0,
                last_used: AtomicU64::new(0),
            },
        );
        // Peer fails and recovers; call B re-subscribes at generation 1.
        registry.insert(
            key,
            ReplySubscription {
                service: Arc::from("svc"),
                written_at_generation: 1,
                last_used: AtomicU64::new(0),
            },
        );

        // Call A's fence fires late. Its rollback must be a no-op.
        registry.remove_if(&key, |_, entry| entry.written_at_generation == 0);
        assert!(
            super::reply_subscription_covers(&registry, key.0, key.1, "svc"),
            "the late rollback deleted a newer call's entry; that caller is \
             genuinely subscribed and will now re-subscribe for nothing"
        );

        // …and when the entry IS the one that call wrote, it goes.
        registry.remove_if(&key, |_, entry| entry.written_at_generation == 1);
        assert!(
            !super::reply_subscription_covers(&registry, key.0, key.1, "svc"),
            "a call must still be able to roll back its own entry — leaving it \
             is the stale-cache bug the fence exists to prevent"
        );
    }

    /// PERF_AUDIT §3.3 — grant-stall backstop check for the
    /// window/2 auto-grant coalescing. Simulates the full
    /// credit loop for every window 1..=64: the server starts
    /// with `window` credits and consumes one per chunk; the
    /// client accumulates via `accumulate_auto_grant` and only
    /// flushes at the threshold. Asserts:
    /// 1. liveness — an actively-polling consumer never observes
    ///    the server starved (credits exhausted with nothing left
    ///    to poll), i.e. withholding sub-threshold credits cannot
    ///    deadlock the stream and no timer/drop backstop is needed;
    /// 2. coalescing — grant-packet count stays at
    ///    ~chunks / (window/2), and is strictly fewer than one
    ///    grant per chunk once window ≥ 4 (the integration suite
    ///    only exercises window=2, whose threshold degenerates
    ///    to per-chunk).
    #[test]
    fn auto_grant_coalescing_never_starves_the_server_pump() {
        for window in 1u32..=64 {
            let chunks = 1_000u32;
            let mut server_credits = window as u64;
            let mut pending = 0u32;
            let mut sent = 0u32;
            let mut delivered = 0u32;
            let mut grants = 0u32;
            while delivered < chunks {
                // Server pump: send while credits remain.
                while server_credits > 0 && sent < chunks {
                    server_credits -= 1;
                    sent += 1;
                }
                assert!(
                    sent > delivered,
                    "window {window}: server starved while the consumer is actively \
                     polling (credits {server_credits}, pending {pending}, \
                     sent {sent}, delivered {delivered})"
                );
                // Consumer polls exactly one chunk.
                delivered += 1;
                if let Some(amount) = super::accumulate_auto_grant(&mut pending, window) {
                    grants += 1;
                    server_credits += amount as u64;
                }
            }
            let threshold = (window / 2).max(1);
            assert!(
                grants <= chunks / threshold + 1,
                "window {window}: {grants} grant packets exceeds the \
                 coalesced cadence bound of {}",
                chunks / threshold + 1
            );
            if window >= 4 {
                assert!(
                    grants < chunks,
                    "window {window}: coalescing must emit fewer grants than chunks"
                );
            }
        }
    }

    /// `get` promotes to most-recently-used, so a touched entry outlives an
    /// untouched one when the cache overflows by one — confirming the wrapper
    /// gives true LRU semantics (a hot caller isn't evicted out from under an
    /// in-flight exchange).
    #[test]
    fn origin_keyed_lru_get_promotes_to_mru() {
        let cache: BoundedLru<(u64, u64), u64> = BoundedLru::new();
        for origin in 0..(RPC_CALLER_CACHE_CAP as u64) {
            cache.insert((origin, 0), origin);
        }
        // Touch (0, 0) (otherwise the LRU), then overflow by one entry.
        assert_eq!(cache.get((0, 0)), Some(0));
        cache.insert((u64::MAX, 0), 1);
        assert_eq!(
            cache.get((0, 0)),
            Some(0),
            "touched entry must survive eviction"
        );
        assert_eq!(
            cache.get((1, 0)),
            None,
            "the now-LRU entry (1) must be evicted"
        );
    }

    /// R2-5 (Kyra addendum): the response-route cache is keyed by the
    /// FULL `(from_node, origin, call_id)` — so two authenticated
    /// sessions pinned to the SAME entity/origin that submit the SAME
    /// call_id resolve to their OWN destination and retiring one leaves
    /// the other intact. (With the AV-4 `(origin, call_id)` key the
    /// second session's insert clobbered the first, and either response
    /// could route to the wrong session.)
    #[test]
    fn response_route_cache_is_session_scoped_and_retires_per_call() {
        let cache: BoundedLru<(u64, u64, u64), u64> = BoundedLru::new();
        const ORIGIN: u64 = 0xAA;
        const CALL: u64 = 7; // SAME call_id for both sessions
        const NODE_A: u64 = 0x10;
        const NODE_B: u64 = 0x20;
        // Two sessions, same origin, SAME call_id.
        cache.insert((NODE_A, ORIGIN, CALL), NODE_A);
        cache.insert((NODE_B, ORIGIN, CALL), NODE_B);
        // No clobber — each resolves to its own session.
        assert_eq!(cache.get((NODE_A, ORIGIN, CALL)), Some(NODE_A));
        assert_eq!(cache.get((NODE_B, ORIGIN, CALL)), Some(NODE_B));
        // Retiring session A's route leaves session B's intact.
        cache.remove((NODE_A, ORIGIN, CALL));
        assert_eq!(cache.get((NODE_A, ORIGIN, CALL)), None);
        assert_eq!(cache.get((NODE_B, ORIGIN, CALL)), Some(NODE_B));
    }

    /// AV-4 item 4: the multi-fire (server-streaming / duplex) emit
    /// closures retire the cached route only on the TERMINAL frame.
    /// `streaming_response_is_terminal` treats a non-`Ok` status
    /// (error / cancel / deadline) or the explicit `nrpc-streaming:
    /// end` marker as terminal; an `Ok` `continue` chunk is not.
    #[test]
    fn streaming_terminal_detection_recognizes_end_and_errors() {
        use crate::adapter::net::cortex::{
            HEADER_NRPC_STREAMING, HEADER_NRPC_STREAMING_CONTINUE, HEADER_NRPC_STREAMING_END,
        };
        let continue_chunk = RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![(
                HEADER_NRPC_STREAMING.to_string(),
                HEADER_NRPC_STREAMING_CONTINUE.to_vec(),
            )],
            body: Bytes::from_static(b"chunk"),
        };
        assert!(
            !streaming_response_is_terminal(&continue_chunk),
            "a continue chunk must NOT be treated as terminal",
        );
        let end_chunk = RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![(
                HEADER_NRPC_STREAMING.to_string(),
                HEADER_NRPC_STREAMING_END.to_vec(),
            )],
            body: Bytes::new(),
        };
        assert!(
            streaming_response_is_terminal(&end_chunk),
            "the nrpc-streaming end marker is terminal",
        );
        let error_frame = RpcResponsePayload {
            status: RpcStatus::Internal,
            headers: vec![],
            body: Bytes::from_static(b"boom"),
        };
        assert!(
            streaming_response_is_terminal(&error_frame),
            "a non-Ok status is terminal",
        );
    }
}

#[cfg(test)]
mod roster_fallback_tests {
    use super::*;
    use crate::adapter::net::{EntityKeypair, MeshNodeConfig};
    use std::net::SocketAddr;
    use std::time::Duration;

    /// R3-1: the upload-grant routing policy. A trusted authenticated
    /// session (`from_node != 0`) gets a `DirectOnly` grant aimed at its
    /// OWN node — so a grant can never roster-fan to a same-origin sibling
    /// and refill the wrong call's request semaphore. The loopback /
    /// relayed-public sentinel (`from_node == 0`, no trusted direct route)
    /// keeps the roster path. Composes with
    /// [`direct_only_frame_drops_while_normal_response_rosters_when_peer_gone`],
    /// which proves `DirectOnly` delivers ONLY to the target and drops
    /// otherwise — together: a grant reaches only its initiating session.
    ///
    /// Red-witness: reverting the grant drainer to an unconditional roster
    /// `mesh.publish` (pre-R3-1) makes this return the roster policy for a
    /// real session.
    #[test]
    fn request_grant_route_is_direct_only_for_authenticated_sessions() {
        assert_eq!(
            request_grant_route(0xABCD),
            (Some(0xABCD), ResponseRouteFallback::DirectOnly),
            "a real authenticated session must get a DirectOnly grant to its own node",
        );
        assert_eq!(
            request_grant_route(0),
            (None, ResponseRouteFallback::RosterOnStaleDirect),
            "the loopback/relayed sentinel keeps the roster path",
        );
    }

    /// Gate-3: the upload-grant route is classified ONCE at admission from the
    /// SAME authenticated-origin equality as response-route trust — never from
    /// `from_node != 0` alone. Direct (pinned origin == claimed) →
    /// `TrustedDirect(node)`; the loopback sentinel → `Loopback`; a nonzero
    /// last hop whose pinned origin != the claimed caller origin (a relayed
    /// frame or forged origin), or an unpinned peer, → `RelayedOrUntrusted`.
    /// Two authenticated sessions sharing one origin + call_id but a different
    /// `from_node` each classify to their OWN `TrustedDirect(node)` — distinct
    /// grant targets, no coalescing collision (witness 3).
    ///
    /// Red-witness: reverting to `from_node != 0 ⇒ TrustedDirect` collapses the
    /// forged/relayed and unpinned cases to `TrustedDirect`, failing here.
    #[test]
    fn classify_request_grant_route_matches_authenticated_origin_equality() {
        const ORIGIN: u64 = 0x1111_2222_3333_4444;
        const NODE_A: u64 = 0xABCD;
        const NODE_B: u64 = 0xBEEF;
        // Direct: the pinned last-hop origin equals the claimed caller origin.
        assert_eq!(
            classify_request_grant_route(NODE_A, ORIGIN, Some(ORIGIN)),
            RequestGrantRoute::TrustedDirect(NODE_A),
        );
        // Relayed / forged: the claim differs from the pinned last-hop origin.
        assert_eq!(
            classify_request_grant_route(NODE_A, ORIGIN, Some(0x9999_9999_9999_9999)),
            RequestGrantRoute::RelayedOrUntrusted,
        );
        // Unpinned peer (connected but never announced) → untrusted.
        assert_eq!(
            classify_request_grant_route(NODE_A, ORIGIN, None),
            RequestGrantRoute::RelayedOrUntrusted,
        );
        // Loopback / test sentinel.
        assert_eq!(
            classify_request_grant_route(0, ORIGIN, Some(ORIGIN)),
            RequestGrantRoute::Loopback,
        );
        // Two direct sessions, same origin (+ implicitly same call_id),
        // different authenticated node → distinct TrustedDirect targets.
        assert_eq!(
            classify_request_grant_route(NODE_A, ORIGIN, Some(ORIGIN)),
            RequestGrantRoute::TrustedDirect(NODE_A),
        );
        assert_eq!(
            classify_request_grant_route(NODE_B, ORIGIN, Some(ORIGIN)),
            RequestGrantRoute::TrustedDirect(NODE_B),
        );
    }

    /// Build a canonical REQUEST frame (`EventMeta ‖ RpcRouteV1 ‖
    /// RpcRequestPayload`) with a chosen payload (EventMeta) origin, call_id,
    /// dispatch, flags, and optional upload-window header — the exact shape a
    /// serve fold decodes at `RPC_FRAME_BODY_OFFSET`.
    fn rpc_request_frame(
        payload_origin: u64,
        call_id: u64,
        dispatch: u8,
        service: &str,
        flags: u16,
        window: Option<&[u8]>,
    ) -> Bytes {
        let headers = match window {
            Some(w) => vec![(HEADER_NRPC_REQUEST_WINDOW_INITIAL.to_string(), w.to_vec())],
            None => vec![],
        };
        let payload = RpcRequestPayload {
            service: service.to_string(),
            deadline_ns: 0,
            flags,
            headers,
            body: Bytes::new(),
        };
        let mut buf = EventMeta::new(dispatch, 0, payload_origin, call_id, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut buf, 0);
        buf.extend_from_slice(&payload.encode());
        Bytes::from(buf)
    }

    /// Gate-3: [`reject_relayed_flow_controlled_request`] rejects a REQUEST
    /// ONLY when it is both relayed/untrusted (pinned last-hop origin != the
    /// claimed origin) AND actually flow-controlled (a valid upload-window
    /// header). Without a valid window the upload is the unbounded fast path
    /// with no grant emitter, so even a relayed caller is admitted; a direct
    /// or loopback caller is always admitted; only the initial REQUEST is
    /// classified. Uses the SAME decoder + `parse_request_window_initial`
    /// predicate as the fold (no divergent parser).
    ///
    /// Red-witness: rejecting every initial REQUEST (ignoring the window
    /// header) fails the "relayed + absent/malformed window → admitted" cases;
    /// classifying from `from_node != 0` fails the relayed case.
    #[tokio::test]
    async fn reject_relayed_flow_controlled_request_rejects_only_relayed_flow_controlled_uploads() {
        use std::sync::atomic::Ordering;
        let server = build_server().await;
        let metrics = server.rpc_metrics_arc().for_service("svc.upload");
        const DIRECT_NODE: u64 = 0x51;
        const RELAY_NODE: u64 = 0x52;

        let direct_entity = EntityKeypair::generate().entity_id().clone();
        let relay_entity = EntityKeypair::generate().entity_id().clone();
        let direct_origin = direct_entity.origin_hash();
        let relay_origin = relay_entity.origin_hash();
        server.test_pin_peer_entity(DIRECT_NODE, direct_entity);
        server.test_pin_peer_entity(RELAY_NODE, relay_entity);
        let victim_origin = relay_origin ^ 0xFFFF_FFFF; // guaranteed distinct

        let chan = ChannelId::new(ChannelName::new("svc.upload.requests").unwrap()).hash();
        let frame = |from_node: u64,
                     claimed_origin: u64,
                     call_id: u64,
                     dispatch: u8,
                     window: Option<&[u8]>| {
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash: chan,
                origin_hash: claimed_origin,
                from_node,
                payload: rpc_request_frame(
                    claimed_origin,
                    call_id,
                    dispatch,
                    "svc.upload",
                    FLAG_RPC_CLIENT_STREAMING_REQUEST,
                    window,
                ),
            }
        };
        let reject = |ev: &RpcInboundEvent| {
            reject_relayed_flow_controlled_request(
                &server,
                &metrics,
                ev,
                "svc.upload",
                "nrpc:svc.upload",
            )
        };
        let rejected = || {
            metrics
                .relayed_flow_controlled_rejected_total
                .load(Ordering::Relaxed)
        };

        // Relayed + VALID upload-window header → rejected (metric +1).
        assert!(
            reject(&frame(
                RELAY_NODE,
                victim_origin,
                1,
                DISPATCH_RPC_REQUEST,
                Some(b"32")
            )),
            "a relayed flow-controlled caller must be rejected before the fold",
        );
        assert_eq!(
            rejected(),
            1,
            "the relayed flow-controlled REQUEST metered once"
        );

        // Relayed + ABSENT window → admitted (unbounded upload, no grant path).
        assert!(
            !reject(&frame(
                RELAY_NODE,
                victim_origin,
                2,
                DISPATCH_RPC_REQUEST,
                None
            )),
            "a relayed caller without a window header is unbounded-upload and admitted",
        );
        // Relayed + MALFORMED window → admitted (fold treats it as absent).
        assert!(
            !reject(&frame(
                RELAY_NODE,
                victim_origin,
                3,
                DISPATCH_RPC_REQUEST,
                Some(b"not-a-number")
            )),
            "a malformed window header parses as absent, matching the fold",
        );
        // Direct + valid window → admitted (pinned origin == claimed).
        assert!(
            !reject(&frame(
                DIRECT_NODE,
                direct_origin,
                4,
                DISPATCH_RPC_REQUEST,
                Some(b"32")
            )),
            "a directly authenticated flow-controlled caller is admitted",
        );
        // Loopback + valid window → admitted.
        assert!(
            !reject(&frame(0, 0xDEAD_BEEF, 5, DISPATCH_RPC_REQUEST, Some(b"32"))),
            "the loopback sentinel is admitted",
        );
        // A CHUNK from the relayed session (even with a window) → not classified.
        assert!(
            !reject(&frame(
                RELAY_NODE,
                victim_origin,
                1,
                DISPATCH_RPC_REQUEST_CHUNK,
                Some(b"32")
            )),
            "only the initial REQUEST is classified; control frames pass through",
        );

        assert_eq!(
            rejected(),
            1,
            "only the one relayed flow-controlled REQUEST was metered"
        );
    }

    /// A client-streaming handler that records each invocation.
    struct RanClientStream(std::sync::Arc<std::sync::atomic::AtomicUsize>);
    #[async_trait::async_trait]
    impl crate::adapter::net::cortex::RpcClientStreamingHandler for RanClientStream {
        async fn call(
            &self,
            _ctx: crate::adapter::net::cortex::RpcStreamingContext,
            mut requests: crate::adapter::net::cortex::RequestStream,
        ) -> Result<RpcResponsePayload, RpcHandlerError> {
            use futures::StreamExt;
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            while requests.next().await.is_some() {}
            Ok(RpcResponsePayload {
                status: RpcStatus::Ok,
                headers: vec![],
                body: Bytes::new(),
            })
        }
    }

    /// A duplex handler that records each invocation.
    struct RanDuplex(std::sync::Arc<std::sync::atomic::AtomicUsize>);
    #[async_trait::async_trait]
    impl crate::adapter::net::cortex::RpcDuplexHandler for RanDuplex {
        async fn call(
            &self,
            _ctx: crate::adapter::net::cortex::RpcStreamingContext,
            mut requests: crate::adapter::net::cortex::RequestStream,
            _responses: crate::adapter::net::cortex::RpcResponseSink,
        ) -> Result<(), RpcHandlerError> {
            use futures::StreamExt;
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            while requests.next().await.is_some() {}
            Ok(())
        }
    }

    /// Poll `get` until it reaches at least `want`, bounded (~2s).
    async fn wait_until_at_least(get: impl Fn() -> u64, want: u64) -> bool {
        for _ in 0..200 {
            if get() >= want {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        get() >= want
    }

    /// Gate-3 end-to-end (client-streaming): drive the REAL registered
    /// `serve_rpc_client_stream` bridge with crafted `RpcInboundEvent`s and
    /// assert it rejects BEFORE the fold. A packet/payload origin mismatch and
    /// a relayed flow-controlled REQUEST are dropped (metered; the handler
    /// never runs); a relayed REQUEST without a window header and a directly-
    /// authenticated flow-controlled REQUEST are admitted (the handler runs).
    /// Proves the bridge actually runs the checks BEFORE `apply_inbound` — a
    /// pure helper test could not (it would stay green if a bridge moved the
    /// rejection after the fold or stopped calling it).
    #[tokio::test]
    async fn client_stream_bridge_rejects_before_fold_end_to_end() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let server = build_server().await;
        let ran = std::sync::Arc::new(AtomicUsize::new(0));
        let serve = server
            .serve_rpc_client_stream("cs", std::sync::Arc::new(RanClientStream(ran.clone())))
            .expect("serve client-stream");
        let channel_hash = serve.channel_hash;
        let metrics = server.rpc_metrics_arc().for_service("cs");

        const DIRECT_NODE: u64 = 0x61;
        const RELAY_NODE: u64 = 0x62;
        let direct_entity = EntityKeypair::generate().entity_id().clone();
        let relay_entity = EntityKeypair::generate().entity_id().clone();
        let direct_origin = direct_entity.origin_hash();
        let relay_origin = relay_entity.origin_hash();
        server.test_pin_peer_entity(DIRECT_NODE, direct_entity);
        server.test_pin_peer_entity(RELAY_NODE, relay_entity);
        let victim = relay_origin ^ 0xFFFF_FFFF;

        let event = |from_node: u64,
                     packet_origin: u64,
                     payload_origin: u64,
                     dispatch: u8,
                     call_id: u64,
                     window: Option<&[u8]>| {
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: packet_origin,
                from_node,
                payload: rpc_request_frame(
                    payload_origin,
                    call_id,
                    dispatch,
                    "cs",
                    FLAG_RPC_CLIENT_STREAMING_REQUEST,
                    window,
                ),
            }
        };

        // A. Packet origin != payload origin (direct node) → dropped in preflight
        //    BEFORE the capability gate, the response-route cache, and the fold.
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(
                DIRECT_NODE,
                direct_origin,
                victim,
                DISPATCH_RPC_REQUEST,
                1,
                Some(b"32")
            )
        ));
        assert!(
            wait_until_at_least(
                || metrics
                    .packet_origin_mismatch_dropped_total
                    .load(Ordering::Relaxed),
                1
            )
            .await,
            "an origin-mismatch frame is dropped and metered",
        );
        // Deterministic, no sleep: the metric bump and the cache write live in
        // the SAME synchronous preflight, so once the counter is visible the
        // frame's drop has returned — the response-route cache was never touched.
        assert_eq!(
            serve.origin_node_cache.get((DIRECT_NODE, direct_origin, 1)),
            None,
            "an origin-mismatch frame must not mutate the response-route cache",
        );

        // B. Relayed (packet == payload == victim; pinned relay origin != victim),
        //    flow-controlled → rejected before the fold. Its route is
        //    untrustworthy, so even on the preflight Proceed path nothing caches.
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(
                RELAY_NODE,
                victim,
                victim,
                DISPATCH_RPC_REQUEST,
                2,
                Some(b"32")
            )
        ));
        assert!(
            wait_until_at_least(
                || metrics
                    .relayed_flow_controlled_rejected_total
                    .load(Ordering::Relaxed),
                1
            )
            .await,
            "a relayed flow-controlled frame is rejected and metered",
        );
        assert_eq!(
            serve.origin_node_cache.get((RELAY_NODE, victim, 2)),
            None,
            "a relayed frame must not mutate the response-route cache",
        );

        // C. Continuation after a rejected initial: a CHUNK for the SAME (call 2)
        //    that was just rejected. The initial never entered the fold, so no
        //    request stream exists; the CHUNK reaches the fold and is a silent
        //    no-op — no handler, no grant/response — and, being a control frame
        //    rather than a flow-controlled initial REQUEST, it must NOT re-count
        //    the per-call rejection counter.
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(
                RELAY_NODE,
                victim,
                victim,
                DISPATCH_RPC_REQUEST_CHUNK,
                2,
                None
            )
        ));

        // D. Relayed but NO window header → admitted (unbounded upload); handler
        //    runs. Reaching `ran >= 1` is the FIFO barrier: this bridge is a
        //    single consumer, so frames A–C (all delivered earlier) are fully
        //    processed by the time D's handler runs.
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(RELAY_NODE, victim, victim, DISPATCH_RPC_REQUEST, 3, None)
        ));
        assert!(
            wait_until_at_least(|| ran.load(Ordering::SeqCst) as u64, 1).await,
            "a relayed non-flow-controlled REQUEST is admitted and the handler runs",
        );
        assert_eq!(
            metrics
                .relayed_flow_controlled_rejected_total
                .load(Ordering::Relaxed),
            1,
            "per-call counter: the continuation CHUNK must not re-count the rejection",
        );

        // E. Direct, flow-controlled → admitted; handler runs (2 total). An
        //    accepted, authenticated direct frame is the positive control: it
        //    DOES cache its response route (proving the None assertions above are
        //    meaningful, not vacuous).
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(
                DIRECT_NODE,
                direct_origin,
                direct_origin,
                DISPATCH_RPC_REQUEST,
                4,
                Some(b"32")
            )
        ));
        assert!(
            wait_until_at_least(|| ran.load(Ordering::SeqCst) as u64, 2).await,
            "a direct flow-controlled REQUEST is admitted and the handler runs",
        );
        assert_eq!(
            serve.origin_node_cache.get((DIRECT_NODE, direct_origin, 4)),
            Some((DIRECT_NODE, 0)),
            "an accepted authenticated direct frame DOES cache its response route",
        );

        // Deterministic negatives via the FIFO barrier: `ran == 2` (exactly the
        // two admitted frames) proves the two rejected frames AND the
        // continuation CHUNK never entered the fold — so no active-call state, no
        // grant emission/coalescing, and no direct/roster response publication
        // (all fold-driven) occurred for them.
        assert_eq!(
            ran.load(Ordering::SeqCst),
            2,
            "only the two admitted frames ever ran the handler",
        );
        assert_eq!(
            metrics
                .packet_origin_mismatch_dropped_total
                .load(Ordering::Relaxed),
            1,
        );
        assert_eq!(
            metrics
                .relayed_flow_controlled_rejected_total
                .load(Ordering::Relaxed),
            1,
        );
    }

    /// Gate-3 end-to-end (duplex): the duplex bridge likewise rejects a
    /// packet/payload origin mismatch and a relayed flow-controlled REQUEST
    /// BEFORE the fold, and admits a directly-authenticated flow-controlled
    /// REQUEST.
    #[tokio::test]
    async fn duplex_bridge_rejects_before_fold_end_to_end() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let server = build_server().await;
        let ran = std::sync::Arc::new(AtomicUsize::new(0));
        let serve = server
            .serve_rpc_duplex("dx", std::sync::Arc::new(RanDuplex(ran.clone())))
            .expect("serve duplex");
        let channel_hash = serve.channel_hash;
        let metrics = server.rpc_metrics_arc().for_service("dx");

        const DIRECT_NODE: u64 = 0x71;
        const RELAY_NODE: u64 = 0x72;
        let direct_entity = EntityKeypair::generate().entity_id().clone();
        let relay_entity = EntityKeypair::generate().entity_id().clone();
        let direct_origin = direct_entity.origin_hash();
        let relay_origin = relay_entity.origin_hash();
        server.test_pin_peer_entity(DIRECT_NODE, direct_entity);
        server.test_pin_peer_entity(RELAY_NODE, relay_entity);
        let victim = relay_origin ^ 0xFFFF_FFFF;
        let dx_flags = FLAG_RPC_CLIENT_STREAMING_REQUEST | FLAG_RPC_STREAMING_RESPONSE;

        let event = |from_node: u64,
                     packet_origin: u64,
                     payload_origin: u64,
                     dispatch: u8,
                     call_id: u64,
                     window: Option<&[u8]>| {
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: packet_origin,
                from_node,
                payload: rpc_request_frame(
                    payload_origin,
                    call_id,
                    dispatch,
                    "dx",
                    dx_flags,
                    window,
                ),
            }
        };

        // A. Origin mismatch → dropped in preflight; the response-route cache is
        //    never touched (metric bump + non-write share one synchronous call).
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(
                DIRECT_NODE,
                direct_origin,
                victim,
                DISPATCH_RPC_REQUEST,
                1,
                Some(b"32")
            )
        ));
        assert!(
            wait_until_at_least(
                || metrics
                    .packet_origin_mismatch_dropped_total
                    .load(Ordering::Relaxed),
                1
            )
            .await,
            "an origin-mismatch frame is dropped and metered on the duplex bridge",
        );
        assert_eq!(
            serve.origin_node_cache.get((DIRECT_NODE, direct_origin, 1)),
            None,
            "an origin-mismatch frame must not mutate the response-route cache",
        );

        // B. Relayed flow-controlled → rejected before the fold; nothing caches.
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(
                RELAY_NODE,
                victim,
                victim,
                DISPATCH_RPC_REQUEST,
                2,
                Some(b"32")
            )
        ));
        assert!(
            wait_until_at_least(
                || metrics
                    .relayed_flow_controlled_rejected_total
                    .load(Ordering::Relaxed),
                1
            )
            .await,
            "a relayed flow-controlled frame is rejected and metered on the duplex bridge",
        );
        assert_eq!(
            serve.origin_node_cache.get((RELAY_NODE, victim, 2)),
            None,
            "a relayed frame must not mutate the response-route cache",
        );

        // C. Continuation after the rejected initial: a CHUNK for the SAME call 2.
        //    No stream was opened, so it is a fold no-op; being a control frame it
        //    must not re-count the per-call rejection.
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(
                RELAY_NODE,
                victim,
                victim,
                DISPATCH_RPC_REQUEST_CHUNK,
                2,
                None
            )
        ));

        // D. Direct flow-controlled → admitted; handler runs. `ran >= 1` is the
        //    FIFO barrier proving frames A–C were fully processed. The accepted
        //    frame is the positive cache control.
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            event(
                DIRECT_NODE,
                direct_origin,
                direct_origin,
                DISPATCH_RPC_REQUEST,
                3,
                Some(b"32")
            )
        ));
        assert!(
            wait_until_at_least(|| ran.load(Ordering::SeqCst) as u64, 1).await,
            "a direct flow-controlled duplex REQUEST is admitted and the handler runs",
        );
        assert_eq!(
            serve.origin_node_cache.get((DIRECT_NODE, direct_origin, 3)),
            Some((DIRECT_NODE, 0)),
            "an accepted authenticated direct frame DOES cache its response route",
        );

        // FIFO barrier: exactly the one admitted frame ran the handler — the two
        // rejected frames and the continuation CHUNK never entered the fold, so
        // no state / grant / publication occurred for them; counters stay per-call.
        assert_eq!(
            ran.load(Ordering::SeqCst),
            1,
            "only the one admitted frame ran the duplex handler",
        );
        assert_eq!(
            metrics
                .packet_origin_mismatch_dropped_total
                .load(Ordering::Relaxed),
            1,
        );
        assert_eq!(
            metrics
                .relayed_flow_controlled_rejected_total
                .load(Ordering::Relaxed),
            1,
        );
    }

    async fn build_server() -> Arc<MeshNode> {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = MeshNodeConfig::new(addr, [0x42u8; 32])
            .with_heartbeat_interval(Duration::from_millis(200))
            .with_session_timeout(Duration::from_secs(10))
            .with_handshake(3, Duration::from_secs(2));
        Arc::new(
            MeshNode::new(EntityKeypair::generate(), cfg)
                .await
                .expect("MeshNode::new"),
        )
    }

    /// A provider `MeshNode` owned by org B with an installed authority, for the
    /// protected-admission witnesses. Returns (server, node entity P, org B, a
    /// scratch dir the caller removes at the end).
    async fn protected_provider(
        tag: &str,
    ) -> (
        Arc<MeshNode>,
        crate::adapter::net::identity::EntityId,
        crate::adapter::net::behavior::org::OrgKeypair,
        std::path::PathBuf,
    ) {
        use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        // The directory is deliberately LEFT BEHIND when the test finishes, and
        // that is not an oversight. It holds the authority's revocation
        // `.lock` sidecar, and `OrgRevocationStore` keys its PROCESS-GLOBAL
        // core registry by that sidecar's `(device, inode)` so two path
        // aliases of one sidecar share one live view (AV-9). Deleting it frees
        // the inode while this node's core is still registered; Linux recycles
        // a freed inode immediately, so the NEXT store opened anywhere in this
        // test binary can land on it, derive the same `BackingId`, and join
        // THIS test's core — reading its floors, its poison bit and its
        // generation, and writing to a path that no longer exists.
        //
        // The victims are whichever tests are scheduled next, so it surfaces
        // as unrelated failures in varying combinations rather than as one
        // deterministic break. Only the deletion at the START of the helper
        // remains, and it can free nothing: the path is per-test.
        let dir = std::env::temp_dir().join(format!("net-oa2-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");
        (server, node_entity, org_b, dir)
    }

    /// An owner-delegated proof intent for `caller_kp` acting in org B, targeting
    /// `provider` on `nrpc:svc`.
    fn owner_delegated_intent(
        caller_kp: EntityKeypair,
        org_b: &crate::adapter::net::behavior::org::OrgKeypair,
        provider: crate::adapter::net::identity::EntityId,
    ) -> OrgProofIntent {
        use crate::adapter::net::behavior::org::OrgMembershipCert;
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
        };
        let caller_entity = caller_kp.entity_id().clone();
        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let membership =
            OrgMembershipCert::try_issue(org_b, caller_entity.clone(), 1, 3600).expect("cert");
        let dispatcher =
            OrgDispatcherGrant::try_issue(org_b, caller_entity, DispatcherScope::Exact(cap), 3600)
                .expect("dispatcher");
        OrgProofIntent {
            caller: std::sync::Arc::new(caller_kp),
            membership,
            dispatcher,
            capability_grant: None,
            acting_org: org_b.org_id(),
            provider_owner_org: org_b.org_id(),
            provider,
            capability: cap,
            proof_ttl_secs: 30,
        }
    }

    /// Kyra #47 B2: the admission replay guard is NODE-owned. A proof admitted
    /// under one registration is a REPLAY after that service is torn down and
    /// re-registered — the guard is not per-registration. A fresh proof still
    /// admits (FIFO barrier: exactly one admit on the second registration).
    #[tokio::test]
    async fn admission_replay_guard_is_node_owned_across_reregistration() {
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counter(std::sync::Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl RpcHandler for Counter {
            async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let (server, node_entity, org_b, _dir) = protected_provider("b2").await;
        const CALLER_NODE: u64 = 0x9b;
        let caller_kp = EntityKeypair::generate();
        let caller_origin = caller_kp.entity_id().origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_kp.entity_id().clone());
        // WIRE-1's carrying-incarnation gate reads the LIVE session: the
        // injected frames name session 0, so install it as the caller's
        // live incarnation (exactly as ingress would have delivered them).
        server.test_install_session(CALLER_NODE, 0);
        let intent = owner_delegated_intent(caller_kp, &org_b, node_entity);

        let base = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        // Sign ONE proof (call_id 1) — the exact bytes are replayed later.
        let header1 =
            sign_admission_proof(&intent, 1, &base, RpcCallShape::Unary, None).expect("sign");
        let make = |header: &(String, Vec<u8>), call_id: u64, channel_hash: ChannelHash| {
            let mut req = base.clone();
            req.headers.push(header.clone());
            let mut f = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
                .to_bytes()
                .to_vec();
            encode_rpc_route(&mut f, 0);
            f.extend_from_slice(&req.encode());
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: caller_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(f),
            }
        };

        // Registration #1: admit the proof.
        let admits1 = std::sync::Arc::new(AtomicUsize::new(0));
        let serve1 = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(Counter(admits1.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve #1");
        let channel_hash = serve1.channel_hash;
        assert!(server.deliver_rpc_inbound_for_test(channel_hash, make(&header1, 1, channel_hash)));
        assert!(
            wait_until_at_least(|| admits1.load(Ordering::SeqCst) as u64, 1).await,
            "the first call admits",
        );
        drop(serve1); // unregister

        // Registration #2 (same service): the SAME proof is a replay; a fresh
        // proof still admits.
        let admits2 = std::sync::Arc::new(AtomicUsize::new(0));
        let serve2 = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(Counter(admits2.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve #2");
        let ch2 = serve2.channel_hash;
        assert!(server.deliver_rpc_inbound_for_test(ch2, make(&header1, 1, ch2))); // replay
        let header2 =
            sign_admission_proof(&intent, 2, &base, RpcCallShape::Unary, None).expect("sign fresh");
        assert!(server.deliver_rpc_inbound_for_test(ch2, make(&header2, 2, ch2))); // fresh
        assert!(
            wait_until_at_least(|| admits2.load(Ordering::SeqCst) as u64, 1).await,
            "the fresh call admits on the second registration",
        );
        assert_eq!(
            admits2.load(Ordering::SeqCst),
            1,
            "the replayed proof was DENIED across re-registration (node-owned guard)",
        );
    }

    /// Kyra #47 B2 (cross-service): the node-owned replay guard keys on
    /// `(caller, call_id)` NODE-WIDE, not per service. A `(caller, call_id)`
    /// admitted under protected service A cannot be reused under a DIFFERENT
    /// protected service B — the second presentation (a fresh proof over B's
    /// request, hence a different binding digest) is a `CallIdCollision` and is
    /// DENIED. A fresh `call_id` on B still admits, proving B's path is live and
    /// only the reused id was blocked.
    #[tokio::test]
    async fn admission_replay_guard_collides_across_services() {
        use crate::adapter::net::behavior::org::OrgMembershipCert;
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counter(std::sync::Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl RpcHandler for Counter {
            async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let (server, node_entity, org_b, _dir) = protected_provider("b2-xsvc").await;
        const CALLER_NODE: u64 = 0x9c;
        let caller_kp = std::sync::Arc::new(EntityKeypair::generate());
        let caller_origin = caller_kp.entity_id().origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_kp.entity_id().clone());
        // WIRE-1's carrying-incarnation gate reads the LIVE session: the
        // injected frames name session 0, so install it as the caller's
        // live incarnation (exactly as ingress would have delivered them).
        server.test_install_session(CALLER_NODE, 0);

        // One intent per service for the SAME caller — capability `nrpc:<svc>`.
        let intent_for = |service: &str| -> OrgProofIntent {
            let caller_entity = caller_kp.entity_id().clone();
            let cap = CapabilityAuthorityId::for_tag(&format!("nrpc:{service}"));
            let membership =
                OrgMembershipCert::try_issue(&org_b, caller_entity.clone(), 1, 3600).expect("cert");
            let dispatcher = OrgDispatcherGrant::try_issue(
                &org_b,
                caller_entity,
                DispatcherScope::Exact(cap),
                3600,
            )
            .expect("dispatcher");
            OrgProofIntent {
                caller: caller_kp.clone(),
                membership,
                dispatcher,
                capability_grant: None,
                acting_org: org_b.org_id(),
                provider_owner_org: org_b.org_id(),
                provider: node_entity.clone(),
                capability: cap,
                proof_ttl_secs: 30,
            }
        };
        let req_for = |service: &str| RpcRequestPayload {
            service: service.to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        let make = |base: &RpcRequestPayload,
                    header: &(String, Vec<u8>),
                    call_id: u64,
                    channel_hash: ChannelHash| {
            let mut req = base.clone();
            req.headers.push(header.clone());
            let mut f = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
                .to_bytes()
                .to_vec();
            encode_rpc_route(&mut f, 0);
            f.extend_from_slice(&req.encode());
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: caller_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(f),
            }
        };

        // Two protected services on the SAME node — both self-index their
        // `nrpc:<svc>` capability so the provider self-check (E1.2) passes.
        let admits_a = std::sync::Arc::new(AtomicUsize::new(0));
        let admits_b = std::sync::Arc::new(AtomicUsize::new(0));
        // Count service B's PROVIDER-POLICY invocations. The policy runs
        // SYNCHRONOUSLY in the admission transaction, AFTER the replay insert and
        // BEFORE fold/handler dispatch — so it is a deterministic signal that
        // does NOT depend on handler (`tokio::spawn`) scheduling order (Kyra #47
        // final): a call denied at the replay insert never reaches the policy.
        let policy_calls_b = std::sync::Arc::new(AtomicUsize::new(0));
        let serve_a = server
            .serve_rpc_protected(
                "a",
                std::sync::Arc::new(Counter(admits_a.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve a");
        let serve_b = server
            .serve_rpc_protected(
                "b",
                std::sync::Arc::new(Counter(admits_b.clone())),
                OrgAdmission::OwnerDelegated,
                {
                    let policy_calls_b = policy_calls_b.clone();
                    std::sync::Arc::new(move |_: &_| {
                        policy_calls_b.fetch_add(1, Ordering::SeqCst);
                        true
                    })
                },
            )
            .expect("serve b");
        let ch_a = serve_a.channel_hash;
        let ch_b = serve_b.channel_hash;

        // Admit (caller, call_id=7) under service A; wait so the replay slot is
        // recorded before B is probed.
        let intent_a = intent_for("a");
        let req_a = req_for("a");
        let header_a7 =
            sign_admission_proof(&intent_a, 7, &req_a, RpcCallShape::Unary, None).expect("sign a7");
        assert!(server.deliver_rpc_inbound_for_test(ch_a, make(&req_a, &header_a7, 7, ch_a)));
        assert!(
            wait_until_at_least(|| admits_a.load(Ordering::SeqCst) as u64, 1).await,
            "service A admits (caller, call_id=7)",
        );

        // Reuse call_id 7 under service B (fresh proof over B's request → a
        // DIFFERENT binding digest → `CallIdCollision`), then a FRESH call_id 8
        // under B. Same-channel FIFO: the fresh admit implies the collision was
        // already processed, so `admits_b == 1` proves the reuse was denied.
        let intent_b = intent_for("b");
        let req_b = req_for("b");
        let header_b7 =
            sign_admission_proof(&intent_b, 7, &req_b, RpcCallShape::Unary, None).expect("sign b7");
        let header_b8 =
            sign_admission_proof(&intent_b, 8, &req_b, RpcCallShape::Unary, None).expect("sign b8");
        assert!(server.deliver_rpc_inbound_for_test(ch_b, make(&req_b, &header_b7, 7, ch_b)));
        assert!(server.deliver_rpc_inbound_for_test(ch_b, make(&req_b, &header_b8, 8, ch_b)));
        assert!(
            wait_until_at_least(|| admits_b.load(Ordering::SeqCst) as u64, 1).await,
            "service B admits the fresh call_id 8",
        );
        // DETERMINISTIC check (not handler-count-race dependent): only the fresh
        // call_id 8 reached B's policy. The reused call_id 7 was denied at the
        // replay insert — BEFORE the policy — so it never incremented this
        // counter. Were the collision incorrectly admitted, the count would be 2.
        assert_eq!(
            policy_calls_b.load(Ordering::SeqCst),
            1,
            "only the fresh call reached service B's policy — the reused call_id 7 was denied at \
             the replay insert (node-wide (caller, call_id) collision)",
        );
        assert_eq!(
            admits_b.load(Ordering::SeqCst),
            1,
            "service B's handler ran exactly once (only the fresh call)",
        );

        drop(serve_a);
        drop(serve_b);
    }

    /// Kyra #47 mixed-version: `strip_public_admission_header` removes ONLY the
    /// org-admission proof header (retaining any other header) and is a true
    /// no-op — `None` — for a request that carries none (the hot-path common
    /// case, where the byte prefilter skips without any decode).
    #[test]
    fn public_admission_strip_removes_only_the_proof_header() {
        let frame = |dispatch: u8, headers: Vec<(String, Vec<u8>)>| -> RpcInboundEvent {
            let req = RpcRequestPayload {
                service: "svc".to_string(),
                deadline_ns: 0,
                flags: 0,
                headers,
                body: Bytes::from_static(b"ping"),
            };
            let mut f = EventMeta::new(dispatch, 0, 0, 1, 0).to_bytes().to_vec();
            encode_rpc_route(&mut f, 0);
            f.extend_from_slice(&req.encode());
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash: 0,
                origin_hash: 0,
                from_node: 1,
                payload: Bytes::from(f),
            }
        };

        // No proof header → no rewrite (definitive skip via the byte prefilter).
        assert!(
            strip_public_admission_header(&frame(
                DISPATCH_RPC_REQUEST,
                vec![("keep".to_string(), b"v".to_vec())]
            ))
            .is_none(),
            "a request with no proof header is a no-op",
        );

        // A non-REQUEST (CANCEL) frame is left untouched even if the header
        // bytes appear — the REQUEST-only guard short-circuits first.
        assert!(
            strip_public_admission_header(&frame(
                DISPATCH_RPC_CANCEL,
                vec![(ORG_ADMISSION_HEADER.to_string(), b"proofbytes".to_vec())]
            ))
            .is_none(),
            "a non-REQUEST frame is never rewritten",
        );

        // Proof header present → rewritten without it; unrelated headers kept.
        let with_proof = frame(
            DISPATCH_RPC_REQUEST,
            vec![
                ("keep".to_string(), b"v".to_vec()),
                (ORG_ADMISSION_HEADER.to_string(), b"proofbytes".to_vec()),
            ],
        );
        let stripped = strip_public_admission_header(&with_proof)
            .expect("rewrites when the proof header is present");
        let req = RpcRequestPayload::decode(stripped.payload.slice(RPC_FRAME_BODY_OFFSET..))
            .expect("decode rewritten request");
        assert!(
            !req.headers.iter().any(|(n, _)| n == ORG_ADMISSION_HEADER),
            "the proof header was removed",
        );
        assert!(
            req.headers.iter().any(|(n, _)| n == "keep"),
            "an unrelated header was retained",
        );
    }

    /// §8 — the E1.6 strip is applied by the SHARED preflight, so every serve
    /// bridge gets it.
    ///
    /// It used to run at the unary bridge's single fold call site. The three
    /// streaming bridges (`serve_rpc_streaming`, `serve_rpc_client_stream`,
    /// `serve_rpc_duplex`) call this same preflight and then
    /// `fold.lock().apply_inbound(&inbound)` directly, so they never stripped
    /// at all — a caller who hand-stuffed `net-org-admission` into
    /// `CallOptions.request_headers` and issued a streaming call handed the
    /// public handler org-admission credential material verbatim, which E1.6
    /// states must never happen.
    ///
    /// Asserted on `bridge_preflight` rather than through four live bridges
    /// because the preflight is now the ONLY source of a foldable frame:
    /// `BridgePreflight::Proceed` carries it by value, so a bridge physically
    /// cannot fold anything else. Covering this seam covers all four, and the
    /// compiler enforces the rest.
    ///
    /// Red-witness: returning `inbound.clone()` from the preflight instead of
    /// the strip result fails the first assertion.
    #[tokio::test]
    async fn bridge_preflight_strips_a_stray_proof_header_for_every_bridge() {
        let server = build_server().await;
        let cache: RpcOriginNodeCache = Arc::new(BoundedLru::new());
        let metrics = server.rpc_metrics_arc().for_service("svc");

        let req = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![
                ("keep".to_string(), b"v".to_vec()),
                (ORG_ADMISSION_HEADER.to_string(), b"proofbytes".to_vec()),
            ],
            body: Bytes::from_static(b"ping"),
        };
        let mut payload = EventMeta::new(DISPATCH_RPC_REQUEST, 0, 0, 1, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut payload, 0);
        payload.extend_from_slice(&req.encode());
        // `from_node == 0` is the loopback/local exemption, so the origin bind
        // and the capability gate both pass — this test is about the strip.
        let inbound = RpcInboundEvent {
            held: None,
            session_id: 0,
            channel_hash: 0,
            origin_hash: 0,
            from_node: 0,
            payload: Bytes::from(payload),
        };

        match bridge_preflight(&server, &cache, &inbound, "svc", "nrpc:svc", &metrics) {
            BridgePreflight::Proceed(frame) => {
                let decoded =
                    RpcRequestPayload::decode(frame.payload.slice(RPC_FRAME_BODY_OFFSET..))
                        .expect("decode the frame the bridge would fold");
                assert!(
                    !decoded
                        .headers
                        .iter()
                        .any(|(n, _)| n == ORG_ADMISSION_HEADER),
                    "the frame handed to EVERY bridge must carry no proof header",
                );
                assert!(
                    decoded.headers.iter().any(|(n, _)| n == "keep"),
                    "an unrelated header must survive",
                );
                assert_eq!(decoded.body.as_ref(), b"ping", "the body is untouched");
            }
            _ => panic!("expected Proceed for a loopback frame on the captured service"),
        }

        // A frame with no proof header still proceeds, unmodified.
        let clean = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![("keep".to_string(), b"v".to_vec())],
            body: Bytes::from_static(b"ping"),
        };
        let mut payload = EventMeta::new(DISPATCH_RPC_REQUEST, 0, 0, 2, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut payload, 0);
        payload.extend_from_slice(&clean.encode());
        let inbound = RpcInboundEvent {
            held: None,
            session_id: 0,
            channel_hash: 0,
            origin_hash: 0,
            from_node: 0,
            payload: Bytes::from(payload),
        };
        match bridge_preflight(&server, &cache, &inbound, "svc", "nrpc:svc", &metrics) {
            BridgePreflight::Proceed(frame) => assert_eq!(
                frame.payload, inbound.payload,
                "a frame with no proof header is passed through byte-for-byte",
            ),
            _ => panic!("expected Proceed"),
        }
    }

    /// Kyra #47 B3: a protected `call` finalizes ATOMICALLY and validates the
    /// final wire BEFORE registering the pending oneshot. A caller-supplied
    /// admission header and an over-cap finalized request each fail LOCALLY (no
    /// panic, no send), and NEITHER leaks a pending entry (register happens only
    /// after construction succeeds).
    #[tokio::test]
    async fn protected_call_finalization_is_atomic_bounded_and_leak_free() {
        use crate::adapter::net::behavior::org::OrgKeypair;
        use crate::adapter::net::cortex::MAX_RPC_HEADERS;
        const TARGET: u64 = 0xDEAD_BEEF;

        let server = build_server().await;
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let provider = crate::adapter::net::identity::EntityId::from_bytes([0x99u8; 32]);
        // Pin the target to the proof's bound provider so the binding check
        // passes and the dup-header / over-cap paths below are genuinely reached
        // (Kyra #47 tail — provider binding precedes finalization).
        server.test_pin_peer_entity(TARGET, provider.clone());
        let pending = server.rpc_client_pending();
        assert_eq!(pending.pending_count(), 0);

        // (1) caller-supplied admission header → local error; no pending leak.
        let dup = CallOptions {
            org_proof_intent: Some(owner_delegated_intent(
                EntityKeypair::generate(),
                &org_b,
                provider.clone(),
            )),
            request_headers: vec![("net-org-admission".to_string(), b"forged".to_vec())],
            ..Default::default()
        };
        assert!(
            matches!(
                server
                    .call(TARGET, "svc", Bytes::from_static(b"ping"), dup)
                    .await,
                Err(RpcError::Codec { .. })
            ),
            "a caller-supplied admission header must fail locally",
        );
        assert_eq!(
            pending.pending_count(),
            0,
            "the dup-header failure must not leak a pending entry",
        );

        // (2) MAX_RPC_HEADERS ordinary headers + the proof header = over cap →
        // final-bounds error (no debug panic / release truncation); no leak.
        let over = CallOptions {
            org_proof_intent: Some(owner_delegated_intent(
                EntityKeypair::generate(),
                &org_b,
                provider,
            )),
            request_headers: (0..MAX_RPC_HEADERS)
                .map(|i| (format!("h{i}"), b"v".to_vec()))
                .collect(),
            ..Default::default()
        };
        assert!(
            matches!(
                server
                    .call(TARGET, "svc", Bytes::from_static(b"ping"), over)
                    .await,
                Err(RpcError::Codec { .. })
            ),
            "an over-cap finalized request must fail locally",
        );
        assert_eq!(
            pending.pending_count(),
            0,
            "the over-cap failure must not leak a pending entry",
        );
    }

    /// The 1.6 inversion of `org_proof_intent_rejected_on_streaming_and_capability_mismatch`:
    /// `call_streaming` now ACCEPTS an `org_proof_intent` and MINTS a full
    /// streaming call proof — observed at the provider's request dispatcher
    /// as the decoded `net-org-admission` header: kind = server-streaming and
    /// `session_binding` = the exact live session's Noise handshake hash
    /// (§1.3). The capability-mismatch half is KEPT verbatim (an intent whose
    /// capability does not match the invoked service still fails LOCALLY,
    /// before it can reach a provider as a `CapabilityMismatch` denial), and
    /// the service-routed refusal leg is KEPT (`call_service_streaming` keeps
    /// refusing because capability-index routing cannot pin a provider
    /// entity). The client-streaming / duplex refusal legs this test used to
    /// pin are DELETED here (Stage 2 row 5's pin inversion): their C11
    /// widening landed with slice 2.1's lazy-opening mint — the very code
    /// that mints their kinds at first `send`/`finish` — and their named
    /// replacement witness is `client_stream_and_duplex_mint_their_stream_proofs`
    /// (delete-and-replace).
    #[tokio::test]
    async fn call_streaming_mints_a_stream_proof() {
        use crate::adapter::net::behavior::org::OrgKeypair;
        use crate::adapter::net::behavior::org_call::{
            OrgStreamCallProof, STREAM_CALL_KIND_SERVER_STREAMING,
        };
        const TARGET: u64 = 0xDEAD_BEEF;

        // ---- the inverted positive: a real session (1.1a carries its
        // binding) + an intent ⇒ a full streaming proof on the wire. ----
        let caller = build_server().await;
        let provider_node = build_server().await;
        let provider_entity = provider_node.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        // Direct handshake so BOTH sides hold the session's binding.
        let caller_id = caller.node_id();
        let p_pub = *provider_node.public_key();
        let p_addr = provider_node.local_addr();
        let p_clone = Arc::clone(&provider_node);
        let accept = tokio::spawn(async move { p_clone.accept(caller_id).await });
        caller
            .connect(p_addr, &p_pub, provider_node.node_id())
            .await
            .expect("connect");
        accept
            .await
            .expect("accept task")
            .expect("accept handshake");
        caller.start();
        provider_node.start();
        let binding = caller
            .peer_session_binding(provider_node.node_id())
            .expect("the live session carries its binding (1.1a)");
        caller.test_pin_peer_entity(provider_node.node_id(), provider_entity.clone());

        // The provider's request channel, with a capture dispatcher standing
        // in for a serve (the mint is the property — no admission is run).
        // No channel-config registry is installed on a default node: the
        // defaults are permissive, so the request and reply channels need no
        // `install_rpc_service_defaults` preamble.
        let req_channel = ChannelName::new("svc.requests").expect("channel name");
        let (cap_tx, mut cap_rx) = tokio::sync::mpsc::unbounded_channel::<RpcInboundEvent>();
        let capture: RpcInboundDispatcher = Arc::new(move |ev| {
            let _ = cap_tx.send(ev);
        });
        assert!(
            provider_node
                .register_rpc_inbound(ChannelId::new(req_channel.clone()).hash(), capture)
                .is_some(),
            "the provider captures its request channel",
        );

        let intent =
            owner_delegated_intent(EntityKeypair::generate(), &org_b, provider_entity.clone());
        let _stream = caller
            .call_streaming(
                provider_node.node_id(),
                "svc",
                Bytes::from_static(b"body"),
                CallOptions {
                    org_proof_intent: Some(intent),
                    ..Default::default()
                },
            )
            .await
            .expect("call_streaming accepts the intent and mints");
        let ev = tokio::time::timeout(Duration::from_secs(10), cap_rx.recv())
            .await
            .expect("the minted REQUEST reaches the provider")
            .expect("capture channel open");
        let req = RpcRequestPayload::decode(ev.payload.slice(RPC_FRAME_BODY_OFFSET..))
            .expect("the REQUEST payload decodes");
        let proof_bytes = req
            .headers
            .iter()
            .find(|(name, _)| name == ORG_ADMISSION_HEADER)
            .map(|(_, value)| value.clone())
            .expect("the minted proof rides as the single admission header");
        let proof = OrgStreamCallProof::decode(&proof_bytes)
            .expect("the minted bytes are a FULL streaming proof (strict decode)");
        assert_eq!(
            proof.kind, STREAM_CALL_KIND_SERVER_STREAMING,
            "the minted proof's kind is server-streaming",
        );
        assert_eq!(
            proof.session_binding, binding,
            "the minted proof binds the exact live session's Noise handshake hash (§1.3)",
        );

        // ---- the kept half: local refusals unchanged. ----
        let server = build_server().await;
        // Pin the target to the proof's bound provider so the unary
        // capability-mismatch path is reached (provider binding is checked
        // first, before the capability match).
        server.test_pin_peer_entity(TARGET, provider_entity.clone());
        let intent_opts = || CallOptions {
            org_proof_intent: Some(owner_delegated_intent(
                EntityKeypair::generate(),
                &org_b,
                provider_entity.clone(),
            )),
            ..Default::default()
        };

        // Service-routed streaming rejects the intent at the TOP, before
        // discovery: with NO service advertised, empty discovery would yield
        // `NoRoute` — a `Codec` proves the guard fired first and routing
        // state was never touched.
        assert!(matches!(
            server
                .call_service_streaming("svc", Bytes::new(), intent_opts())
                .await,
            Err(RpcError::Codec { .. })
        ));

        // The intent's capability is `nrpc:svc`; invoking a DIFFERENT service is
        // a local capability mismatch.
        assert!(matches!(
            server
                .call(TARGET, "other", Bytes::from_static(b"x"), intent_opts())
                .await,
            Err(RpcError::Codec { .. })
        ));
    }

    /// Stage 2 row 5 — `client_stream_and_duplex_mint_their_stream_proofs`:
    /// the S2.1 delete-and-replace's REPLACEMENT witness for the CS/DX
    /// intent-refusal legs (F-S1.6-2's inversion). `call_client_stream` AND
    /// `call_duplex` now ACCEPT an `org_proof_intent` and MINT their own
    /// full streaming call proofs — observed at the provider's request
    /// dispatcher as the decoded `net-org-admission` header: kind =
    /// client-streaming (2) / duplex (3) and `session_binding` = the exact
    /// live session's Noise handshake hash (§1.3), each minted LAZILY over
    /// the finalized initial REQUEST at the first `send` (contract 2). The
    /// capability-mismatch half and the service-routed refusal leg are
    /// KEPT — this mirrors `call_streaming_mints_a_stream_proof` exactly.
    #[tokio::test]
    async fn client_stream_and_duplex_mint_their_stream_proofs() {
        use crate::adapter::net::behavior::org::OrgKeypair;
        use crate::adapter::net::behavior::org_call::{
            OrgStreamCallProof, STREAM_CALL_KIND_CLIENT_STREAMING, STREAM_CALL_KIND_DUPLEX,
        };
        const TARGET: u64 = 0xDEAD_BEEF;

        let caller = build_server().await;
        let provider_node = build_server().await;
        let provider_entity = provider_node.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        // Direct handshake so BOTH sides hold the session's binding.
        let caller_id = caller.node_id();
        let p_pub = *provider_node.public_key();
        let p_addr = provider_node.local_addr();
        let p_clone = Arc::clone(&provider_node);
        let accept = tokio::spawn(async move { p_clone.accept(caller_id).await });
        caller
            .connect(p_addr, &p_pub, provider_node.node_id())
            .await
            .expect("connect");
        accept
            .await
            .expect("accept task")
            .expect("accept handshake");
        caller.start();
        provider_node.start();
        let binding = caller
            .peer_session_binding(provider_node.node_id())
            .expect("the live session carries its binding (1.1a)");
        caller.test_pin_peer_entity(provider_node.node_id(), provider_entity.clone());

        // The provider's request channel with a capture dispatcher (the
        // mint is the property — no admission is run).
        let req_channel = ChannelName::new("svc.requests").expect("channel name");
        let (cap_tx, mut cap_rx) = tokio::sync::mpsc::unbounded_channel::<RpcInboundEvent>();
        let capture: RpcInboundDispatcher = Arc::new(move |ev| {
            let _ = cap_tx.send(ev);
        });
        assert!(
            provider_node
                .register_rpc_inbound(ChannelId::new(req_channel.clone()).hash(), capture)
                .is_some(),
            "the provider captures its request channel",
        );

        // ---- the CS positive: the lazy mint's kind 2 rides the first send. ----
        let intent =
            owner_delegated_intent(EntityKeypair::generate(), &org_b, provider_entity.clone());
        let mut cs = caller
            .call_client_stream(
                provider_node.node_id(),
                "svc",
                CallOptions {
                    org_proof_intent: Some(intent.clone()),
                    ..Default::default()
                },
            )
            .await
            .expect("call_client_stream accepts the intent and mints");
        cs.send(Bytes::from_static(b"cs-first"))
            .await
            .expect("the first send publishes the signed opening");
        let ev = tokio::time::timeout(Duration::from_secs(10), cap_rx.recv())
            .await
            .expect("the CS-minted REQUEST reaches the provider")
            .expect("capture channel open");
        let req = RpcRequestPayload::decode(ev.payload.slice(RPC_FRAME_BODY_OFFSET..))
            .expect("the REQUEST payload decodes");
        let proof_bytes = req
            .headers
            .iter()
            .find(|(name, _)| name == ORG_ADMISSION_HEADER)
            .map(|(_, value)| value.clone())
            .expect("the minted proof rides as the single admission header");
        let proof = OrgStreamCallProof::decode(&proof_bytes)
            .expect("the minted bytes are a FULL streaming proof (strict decode)");
        assert_eq!(
            proof.kind, STREAM_CALL_KIND_CLIENT_STREAMING,
            "the CS mint's kind is client-streaming (2)",
        );
        assert_eq!(
            proof.session_binding, binding,
            "the CS mint binds the exact live session's Noise handshake hash (§1.3)",
        );

        // ---- the DX positive: the lazy mint's kind 3 rides the first send. ----
        let dx = caller
            .call_duplex(
                provider_node.node_id(),
                "svc",
                CallOptions {
                    org_proof_intent: Some(intent.clone()),
                    ..Default::default()
                },
            )
            .await
            .expect("call_duplex accepts the intent and mints");
        let (mut dx_sink, _dx_stream) = dx.into_split();
        dx_sink
            .send(Bytes::from_static(b"dx-first"))
            .await
            .expect("the first send publishes the signed opening");
        let ev = tokio::time::timeout(Duration::from_secs(10), cap_rx.recv())
            .await
            .expect("the DX-minted REQUEST reaches the provider")
            .expect("capture channel open");
        let req = RpcRequestPayload::decode(ev.payload.slice(RPC_FRAME_BODY_OFFSET..))
            .expect("the REQUEST payload decodes");
        let proof_bytes = req
            .headers
            .iter()
            .find(|(name, _)| name == ORG_ADMISSION_HEADER)
            .map(|(_, value)| value.clone())
            .expect("the minted proof rides as the single admission header");
        let proof = OrgStreamCallProof::decode(&proof_bytes)
            .expect("the minted bytes are a FULL streaming proof (strict decode)");
        assert_eq!(
            proof.kind, STREAM_CALL_KIND_DUPLEX,
            "the DX mint's kind is duplex (3)",
        );
        assert_eq!(
            proof.session_binding, binding,
            "the DX mint binds the exact live session's Noise handshake hash (§1.3)",
        );

        // ---- the kept halves: local refusals unchanged (the mirror). ----
        let server = build_server().await;
        server.test_pin_peer_entity(TARGET, provider_entity.clone());
        let intent_opts = || CallOptions {
            org_proof_intent: Some(owner_delegated_intent(
                EntityKeypair::generate(),
                &org_b,
                provider_entity.clone(),
            )),
            ..Default::default()
        };

        // Service-routed streaming rejects the intent at the TOP, before
        // discovery (the kept service-routed refusal leg).
        assert!(matches!(
            server
                .call_service_streaming("svc", Bytes::new(), intent_opts())
                .await,
            Err(RpcError::Codec { .. })
        ));

        // The intent's capability is `nrpc:svc`; invoking a DIFFERENT
        // service is a local capability mismatch — for BOTH widened verbs
        // (the kept capability-mismatch half).
        assert!(matches!(
            server
                .call_client_stream(TARGET, "other", intent_opts())
                .await,
            Err(RpcError::Codec { .. })
        ));
        assert!(matches!(
            server.call_duplex(TARGET, "other", intent_opts()).await,
            Err(RpcError::Codec { .. })
        ));
    }

    /// A protected call larger than one packet is signed and sent like any
    /// other: with nothing at the target to answer it, it times out. Past the
    /// field limits it is refused here, before a pending call is registered.
    #[tokio::test]
    async fn a_protected_call_is_bounded_by_the_field_limits_and_not_the_packet() {
        use crate::adapter::net::behavior::org::OrgKeypair;
        const TARGET: u64 = 0xDEAD_BEEF;

        let server = build_server().await;
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let provider = crate::adapter::net::identity::EntityId::from_bytes([0x99u8; 32]);
        server.test_pin_peer_entity(TARGET, provider.clone());
        let call = |size: usize| {
            let options = CallOptions {
                org_proof_intent: Some(owner_delegated_intent(
                    EntityKeypair::generate(),
                    &org_b,
                    provider.clone(),
                )),
                deadline: Some(Instant::now() + std::time::Duration::from_millis(250)),
                ..Default::default()
            };
            server.call(TARGET, "svc", Bytes::from(vec![0x5a; size]), options)
        };
        let sent = call(20_000).await;
        assert!(!matches!(sent, Err(RpcError::Codec { .. })), "{sent:?}");
        let refused = call(MAX_RPC_BODY_LEN + 1).await;
        assert!(
            matches!(refused, Err(RpcError::Codec { .. })),
            "{refused:?}"
        );
        assert_eq!(server.rpc_client_pending().pending_count(), 0);
    }

    /// Kyra #47 tail (caller/API): the requested proof TTL must be an honest,
    /// finite lifetime within the SHARED `org_call::MAX_ORG_PROOF_TTL_SECS`
    /// ceiling (30 s) the provider enforces at verify time — the caller fails
    /// LOCALLY rather than silently clamping. `0` is rejected (a proof that
    /// expires within the same whole second is only admissible inside provider
    /// skew tolerance, not a usable credential); the exact ceiling admits; one
    /// past it is rejected, NOT clamped down to the ceiling.
    #[test]
    fn org_proof_ttl_out_of_range_fails_locally() {
        use crate::adapter::net::behavior::org::OrgKeypair;
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let provider = crate::adapter::net::identity::EntityId::from_bytes([0x99u8; 32]);
        let base = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        let intent_with = |ttl: u64| {
            let mut i = owner_delegated_intent(EntityKeypair::generate(), &org_b, provider.clone());
            i.proof_ttl_secs = ttl;
            i
        };
        // 0 → rejected: only "live" inside the provider's skew tolerance.
        assert!(matches!(
            sign_admission_proof(&intent_with(0), 1, &base, RpcCallShape::Unary, None),
            Err(RpcError::Codec { .. })
        ));
        // Exactly the shared ceiling → admitted.
        assert!(sign_admission_proof(
            &intent_with(MAX_ORG_PROOF_TTL_SECS),
            2,
            &base,
            RpcCallShape::Unary,
            None
        )
        .is_ok());
        // One past the ceiling → rejected, NOT clamped to the ceiling.
        assert!(matches!(
            sign_admission_proof(
                &intent_with(MAX_ORG_PROOF_TTL_SECS + 1),
                3,
                &base,
                RpcCallShape::Unary,
                None
            ),
            Err(RpcError::Codec { .. })
        ));
    }

    /// Kyra #47 tail (caller/API): a protected `call` refuses to publish a proof
    /// to a transport target that is not the EXACT provider the proof binds. An
    /// UNPINNED target (we cannot prove it is P) and a target pinned to a
    /// DIFFERENT entity each fail LOCALLY — no proof leaves the node — and leak
    /// no pending entry (the binding check precedes registration).
    #[tokio::test]
    async fn protected_call_refuses_provider_target_mismatch() {
        use crate::adapter::net::behavior::org::OrgKeypair;
        const TARGET: u64 = 0xDEAD_BEEF;
        let server = build_server().await;
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let provider = crate::adapter::net::identity::EntityId::from_bytes([0x99u8; 32]);
        let other = crate::adapter::net::identity::EntityId::from_bytes([0x11u8; 32]);
        let pending = server.rpc_client_pending();
        let opts = || CallOptions {
            org_proof_intent: Some(owner_delegated_intent(
                EntityKeypair::generate(),
                &org_b,
                provider.clone(),
            )),
            ..Default::default()
        };

        // Unpinned target: cannot prove it is the bound provider → local error.
        assert!(matches!(
            server
                .call(TARGET, "svc", Bytes::from_static(b"x"), opts())
                .await,
            Err(RpcError::Codec { .. })
        ));
        assert_eq!(
            pending.pending_count(),
            0,
            "no pending leak on unpinned target"
        );

        // Target pinned to a DIFFERENT entity → mismatch, local error, no leak.
        server.test_pin_peer_entity(TARGET, other);
        assert!(matches!(
            server
                .call(TARGET, "svc", Bytes::from_static(b"x"), opts())
                .await,
            Err(RpcError::Codec { .. })
        ));
        assert_eq!(
            pending.pending_count(),
            0,
            "no pending leak on provider mismatch"
        );
    }

    /// E1.1: `serve_rpc_protected` refuses up front — a `PublicAuthenticated`
    /// mode is not org-protected, and an org-protected mode with NO installed
    /// node authority could never admit — so both fail cleanly (no dangling
    /// registration) rather than serving a service that denies every call. A
    /// public `serve_rpc` on the same name then still succeeds, proving nothing
    /// was left behind.
    #[tokio::test]
    async fn serve_rpc_protected_refuses_bad_mode_and_missing_authority() {
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        struct H;
        #[async_trait::async_trait]
        impl RpcHandler for H {
            async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }
        let server = build_server().await; // no authority installed
        let policy: OrgProviderPolicy = std::sync::Arc::new(|_| true);

        // PublicAuthenticated is rejected before the authority check.
        assert!(
            matches!(
                server.serve_rpc_protected(
                    "p",
                    std::sync::Arc::new(H),
                    OrgAdmission::PublicAuthenticated,
                    policy.clone(),
                ),
                Err(ServeError::InvalidProtectedRegistration(_))
            ),
            "PublicAuthenticated is not a protected mode",
        );

        // A valid org-protected mode still fails with no installed authority.
        assert!(
            matches!(
                server.serve_rpc_protected(
                    "p",
                    std::sync::Arc::new(H),
                    OrgAdmission::CrossOrgGranted,
                    policy,
                ),
                Err(ServeError::ProtectedAuthorityRequired(_))
            ),
            "protected registration requires an installed authority",
        );

        // Neither refusal left a registration behind — the slot is free.
        assert!(
            server.serve_rpc("p", std::sync::Arc::new(H)).is_ok(),
            "no dangling protected registration blocks the slot",
        );
    }

    /// §1 regression: EVERY org-protected registration mode routes its
    /// responses [`ResponseRouteFallback::DirectOnly`]; only the legacy public
    /// mode keeps the AV-5 roster fallback.
    ///
    /// This is the exact mutation that reintroduces the defect: the unary
    /// response drainer previously passed a hardcoded
    /// `ResponseRouteFallback::RosterOnStaleDirect` for every mode, so a
    /// route-cache eviction (past `RPC_CALLER_CACHE_CAP` concurrent calls) or a
    /// `NoSession` at send time fanned an org-confidential `CrossOrgGranted`
    /// response onto `<service>.replies.<caller_origin>` — a channel the SDK
    /// auto-registers default-permissive and that `authorize_subscribe` lets
    /// ANY peer subscribe to.
    ///
    /// Asserted against the mode enum rather than through a live two-node call
    /// deliberately: the leak triggers only on a cache MISS, and a passing
    /// end-to-end call always populates the cache on the accept path — so an
    /// integration test over the happy path exercises the direct leg and
    /// witnesses nothing, passing identically with the defect present.
    ///
    /// The full property is witnessed in two halves, and this is the first:
    ///
    /// 1. **mode → policy** (here): every protected mode resolves to
    ///    `DirectOnly`.
    /// 2. **policy → behavior**:
    ///    [`direct_only_frame_drops_while_normal_response_rosters_when_peer_gone`]
    ///    proves the divergence on identical input over a gone peer —
    ///    `DirectOnly` drops, `RosterOnStaleDirect` reaches the roster.
    ///
    /// The remaining link — the response drainer passing *this* function's
    /// result rather than a literal — is held by construction rather than by
    /// test: `serve_rpc_unary_impl` derives `response_fallback` once from
    /// `mode` before consuming it, and the drainer has no other
    /// `ResponseRouteFallback` in scope. Re-introducing the defect requires
    /// deliberately replacing that variable with a literal.
    #[test]
    fn protected_registrations_never_roster_fan_responses() {
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        let policy: OrgProviderPolicy = std::sync::Arc::new(|_| true);

        // Legacy public keeps the roster fallback (AV-5): an honest caller that
        // reconnected under a new NodeId is still reachable via its signed
        // roster subscription, and a public response body is not confidential.
        assert_eq!(
            ProtectedAdmission::Public.response_route_fallback(),
            ResponseRouteFallback::RosterOnStaleDirect,
            "public services keep the AV-5 roster fallback",
        );

        // Every protected mode is direct-only.
        for (label, mode) in [
            (
                "Protected/OwnerDelegated",
                ProtectedAdmission::Protected {
                    admission: OrgAdmission::OwnerDelegated,
                    provider_policy: policy.clone(),
                },
            ),
            (
                "Protected/CrossOrgGranted",
                ProtectedAdmission::Protected {
                    admission: OrgAdmission::CrossOrgGranted,
                    provider_policy: policy.clone(),
                },
            ),
            (
                "OwnerScoped",
                ProtectedAdmission::OwnerScoped {
                    provider_policy: policy.clone(),
                },
            ),
            (
                "Granted",
                ProtectedAdmission::Granted {
                    provider_policy: policy.clone(),
                },
            ),
            (
                "ProtectedRedWitnessDisabled",
                ProtectedAdmission::ProtectedRedWitnessDisabled {
                    admission: OrgAdmission::OwnerDelegated,
                    provider_policy: policy.clone(),
                },
            ),
        ] {
            assert_eq!(
                mode.response_route_fallback(),
                ResponseRouteFallback::DirectOnly,
                "{label} must never roster-fan an org-confidential response",
            );
        }
    }

    /// E1 witness 10/11 (owner-delegated), end-to-end through the LIVE gate:
    /// a provider with an installed authority (owner org B) serves a protected
    /// service; a caller ∈ B presents a valid `net-org-admission` proof; the
    /// gate admits and the handler runs with the four-party `Admitted`
    /// attribution in `RpcContext::org_admission` (proof header stripped). This
    /// exercises serve_rpc_protected → admit_and_dispatch_protected →
    /// verify_provider_authority → verify_org_admission → apply_inbound_admitted.
    #[tokio::test]
    async fn protected_owner_delegated_call_admits_end_to_end() {
        use crate::adapter::net::behavior::org::{
            current_timestamp, OrgKeypair, OrgMembershipCert,
        };
        use crate::adapter::net::behavior::org_admission::{Admitted, OrgAdmission};
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_call::{OrgCallProof, ORG_ADMISSION_HEADER};
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
        };
        use crate::adapter::net::org_admission_gate::org_request_digest;

        type Seen = std::sync::Arc<Mutex<Option<Admitted>>>;
        struct SpyHandler(Seen);
        #[async_trait::async_trait]
        impl RpcHandler for SpyHandler {
            async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                *self.0.lock() = Some(ctx.org_admission.clone().expect("admitted call"));
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        // The node is a member of its OWNER org B; adopt + install its authority.
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa2-wire-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        let seen: Seen = std::sync::Arc::new(Mutex::new(None));
        let serve = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(SpyHandler(seen.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve protected");
        let channel_hash = serve.channel_hash;

        // A caller ∈ org B (owner-delegated), pinned to its session node.
        const CALLER_NODE: u64 = 0x91;
        let caller_kp = EntityKeypair::generate();
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let call_id = 7u64;
        // Digest is computed over the request WITHOUT the proof header (the gate
        // strips it before hashing), so sign over the bare request then attach.
        let base = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        let digest = org_request_digest(&base).expect("digest");
        let membership = OrgMembershipCert::try_issue(&org_b, caller_entity.clone(), 1, 3600)
            .expect("caller cert");
        let dispatcher = OrgDispatcherGrant::try_issue(
            &org_b,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher grant");
        let expiry = (current_timestamp() + 20) * 1_000_000_000;
        let proof = OrgCallProof::sign_for_call(
            &caller_kp,
            membership,
            dispatcher,
            None,
            org_b.org_id(),
            org_b.org_id(),
            node_entity.clone(),
            call_id,
            cap,
            expiry,
            digest,
        );
        let proof_bytes = proof.encode().expect("encode proof");

        let mut payload = base.clone();
        payload
            .headers
            .push((ORG_ADMISSION_HEADER.to_string(), proof_bytes));
        let mut frame = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut frame, 0);
        frame.extend_from_slice(&payload.encode());
        let event = RpcInboundEvent {
            held: None,
            session_id: 0,
            channel_hash,
            origin_hash: caller_origin,
            from_node: CALLER_NODE,
            payload: Bytes::from(frame),
        };
        assert!(server.deliver_rpc_inbound_for_test(channel_hash, event));

        assert!(
            wait_until_at_least(|| seen.lock().is_some() as u64, 1).await,
            "the handler must run for an admitted protected call",
        );
        let admitted = seen.lock().clone().expect("admitted");
        assert_eq!(admitted.caller, caller_entity, "caller S");
        assert_eq!(
            admitted.acting_org,
            org_b.org_id(),
            "acting org A == owner B"
        );
        assert_eq!(admitted.provider_org, org_b.org_id(), "provider org B");
        assert_eq!(admitted.provider, node_entity, "exact provider P");
        assert_eq!(admitted.capability, cap, "capability C");
    }

    /// §T1 — a byte-identical REPLAY of an admitted proof frame is denied, and
    /// a wire-TAMPERED proof is denied.
    ///
    /// Neither was covered. Every integration test mints a fresh proof per
    /// `call()`, so no test ever re-sent one frame twice: the mutation
    /// "construct a fresh `AdmissionReplayGuard::with_defaults()` per call"
    /// stayed green across the whole suite. And nothing mutated proof bytes on
    /// the wire, because `call()` refuses a caller-supplied
    /// `net-org-admission` header outright, so there is no way to inject one
    /// through the public API.
    ///
    /// Both are reachable here because `deliver_rpc_inbound_for_test` drives
    /// the REAL bridge with a crafted frame. The frame is built ONCE and the
    /// same `Bytes` delivered twice — a genuine replay, not two equivalent
    /// frames.
    #[tokio::test]
    async fn protected_replayed_and_tampered_proof_frames_are_denied() {
        use crate::adapter::net::behavior::org::{
            current_timestamp, OrgKeypair, OrgMembershipCert,
        };
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_call::{OrgCallProof, ORG_ADMISSION_HEADER};
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
        };
        use crate::adapter::net::org_admission_gate::org_request_digest;

        let admits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        struct CountingHandler(std::sync::Arc<std::sync::atomic::AtomicUsize>);
        #[async_trait::async_trait]
        impl RpcHandler for CountingHandler {
            async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::from_static(b"pong"),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa2-replay-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        let serve = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(CountingHandler(admits.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve protected");
        let channel_hash = serve.channel_hash;

        const CALLER_NODE: u64 = 0x91;
        let caller_kp = EntityKeypair::generate();
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let call_id = 7u64;
        let base = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        let digest = org_request_digest(&base).expect("digest");
        let membership = OrgMembershipCert::try_issue(&org_b, caller_entity.clone(), 1, 3600)
            .expect("caller cert");
        let dispatcher = OrgDispatcherGrant::try_issue(
            &org_b,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher grant");
        let expiry = (current_timestamp() + 20) * 1_000_000_000;
        let proof = OrgCallProof::sign_for_call(
            &caller_kp,
            membership,
            dispatcher,
            None,
            org_b.org_id(),
            org_b.org_id(),
            node_entity.clone(),
            call_id,
            cap,
            expiry,
            digest,
        );
        let proof_bytes = proof.encode().expect("encode proof");

        // Build the frame ONCE — the same bytes are delivered twice below.
        let mut payload = base.clone();
        payload
            .headers
            .push((ORG_ADMISSION_HEADER.to_string(), proof_bytes.clone()));
        let mut frame = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut frame, 0);
        frame.extend_from_slice(&payload.encode());
        let frame = Bytes::from(frame);
        let event = |payload: Bytes| RpcInboundEvent {
            held: None,
            session_id: 0,
            channel_hash,
            origin_hash: caller_origin,
            from_node: CALLER_NODE,
            payload,
        };

        // 1. First delivery: admitted.
        assert!(server.deliver_rpc_inbound_for_test(channel_hash, event(frame.clone())));
        assert!(
            wait_until_at_least(
                || admits.load(std::sync::atomic::Ordering::SeqCst) as u64,
                1
            )
            .await,
            "the first delivery must be admitted",
        );

        // 2. REPLAY — the identical bytes again. The guard is keyed on
        //    (caller, call_id) and the binding digest matches, so this is a
        //    Replay rather than a CallIdCollision.
        assert!(server.deliver_rpc_inbound_for_test(channel_hash, event(frame.clone())));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            admits.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a byte-identical replay must NOT reach the handler a second time",
        );

        // 3. TAMPER — flip one byte inside the signed proof header value. The
        //    call-binding signature covers it, so the gate must refuse. A
        //    DIFFERENT call_id is used so the replay guard cannot be what
        //    refuses it: the refusal must come from proof verification.
        let mut tampered_proof = proof_bytes.clone();
        let last = tampered_proof.len() - 1;
        tampered_proof[last] ^= 0xFF;
        assert_ne!(tampered_proof, proof_bytes, "the tamper must change bytes");
        let mut tampered_payload = base.clone();
        tampered_payload
            .headers
            .push((ORG_ADMISSION_HEADER.to_string(), tampered_proof));
        let tampered_call_id = call_id + 1;
        let mut tampered_frame =
            EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, tampered_call_id, 0)
                .to_bytes()
                .to_vec();
        encode_rpc_route(&mut tampered_frame, 0);
        tampered_frame.extend_from_slice(&tampered_payload.encode());
        assert!(
            server.deliver_rpc_inbound_for_test(channel_hash, event(Bytes::from(tampered_frame)))
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            admits.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a wire-tampered proof must never reach the handler",
        );
    }

    /// E1 fail-closed, end-to-end: a REQUEST whose proof binds a DIFFERENT
    /// call_id than the frame carries is DENIED (`BindingInvalid`) — the handler
    /// NEVER runs — while a valid follow-up on the same single-consumer bridge
    /// IS admitted. `admits == 1` at the FIFO barrier proves the tampered call
    /// was denied, not merely slow.
    #[tokio::test]
    async fn protected_call_with_tampered_binding_is_denied_end_to_end() {
        use crate::adapter::net::behavior::org::{
            current_timestamp, OrgKeypair, OrgMembershipCert,
        };
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_call::{OrgCallProof, ORG_ADMISSION_HEADER};
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
        };
        use crate::adapter::net::org_admission_gate::org_request_digest;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counter(std::sync::Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl RpcHandler for Counter {
            async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                assert!(
                    ctx.org_admission.is_some(),
                    "only admitted calls may reach the handler",
                );
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa2-wire-deny-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        let admits = std::sync::Arc::new(AtomicUsize::new(0));
        let serve = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(Counter(admits.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve protected");
        let channel_hash = serve.channel_hash;

        const CALLER_NODE: u64 = 0x93;
        let caller_kp = EntityKeypair::generate();
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let base = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        let digest = org_request_digest(&base).expect("digest");
        let membership = OrgMembershipCert::try_issue(&org_b, caller_entity.clone(), 1, 3600)
            .expect("caller cert");
        let dispatcher = OrgDispatcherGrant::try_issue(
            &org_b,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher grant");
        let expiry = (current_timestamp() + 20) * 1_000_000_000;

        // Build a frame whose proof binds `signed_call_id`, delivered under
        // `frame_call_id`'s EventMeta. Equal → admits; unequal → BindingInvalid.
        let make_frame = |signed_call_id: u64, frame_call_id: u64| {
            let proof = OrgCallProof::sign_for_call(
                &caller_kp,
                membership.clone(),
                dispatcher.clone(),
                None,
                org_b.org_id(),
                org_b.org_id(),
                node_entity.clone(),
                signed_call_id,
                cap,
                expiry,
                digest,
            );
            let mut payload = base.clone();
            payload.headers.push((
                ORG_ADMISSION_HEADER.to_string(),
                proof.encode().expect("encode"),
            ));
            let mut frame =
                EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, frame_call_id, 0)
                    .to_bytes()
                    .to_vec();
            encode_rpc_route(&mut frame, 0);
            frame.extend_from_slice(&payload.encode());
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: caller_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(frame),
            }
        };

        // Tampered (signed 7, delivered 8) → denied; valid (9/9) → admitted.
        assert!(server.deliver_rpc_inbound_for_test(channel_hash, make_frame(7, 8)));
        assert!(server.deliver_rpc_inbound_for_test(channel_hash, make_frame(9, 9)));

        assert!(
            wait_until_at_least(|| admits.load(Ordering::SeqCst) as u64, 1).await,
            "the valid call must be admitted",
        );
        assert_eq!(
            admits.load(Ordering::SeqCst),
            1,
            "the tampered-binding call was denied (handler never ran for it)",
        );
    }

    /// E2.1 witness 26: the CALLER-side proof builder — `sign_admission_proof`,
    /// the exact minting the unary `call` performs from an `OrgProofIntent` —
    /// produces a proof the LIVE provider gate ADMITS. Proves caller and
    /// provider derive the same request digest (E1.7) and the
    /// `OrgProofIntent → OrgCallProof` mapping is correct end-to-end.
    #[tokio::test]
    async fn caller_proof_intent_produces_an_admissible_proof() {
        use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
        use crate::adapter::net::behavior::org_admission::{Admitted, OrgAdmission};
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
        };

        type Seen = std::sync::Arc<Mutex<Option<Admitted>>>;
        struct SpyHandler(Seen);
        #[async_trait::async_trait]
        impl RpcHandler for SpyHandler {
            async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                *self.0.lock() = Some(ctx.org_admission.clone().expect("admitted call"));
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa2-caller-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        let seen: Seen = std::sync::Arc::new(Mutex::new(None));
        let serve = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(SpyHandler(seen.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve protected");
        let channel_hash = serve.channel_hash;

        const CALLER_NODE: u64 = 0x95;
        let caller_kp = EntityKeypair::generate();
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let membership = OrgMembershipCert::try_issue(&org_b, caller_entity.clone(), 1, 3600)
            .expect("caller cert");
        let dispatcher = OrgDispatcherGrant::try_issue(
            &org_b,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher grant");
        // The production caller intent — exactly what a caller sets on
        // `CallOptions::org_proof_intent`.
        let intent = OrgProofIntent {
            caller: std::sync::Arc::new(caller_kp),
            membership,
            dispatcher,
            capability_grant: None,
            acting_org: org_b.org_id(),
            provider_owner_org: org_b.org_id(),
            provider: node_entity.clone(),
            capability: cap,
            proof_ttl_secs: 30,
        };

        let call_id = 11u64;
        let mut req = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        // The exact header `call` would mint + append.
        req.headers.push(
            sign_admission_proof(&intent, call_id, &req, RpcCallShape::Unary, None)
                .expect("sign proof"),
        );

        let mut frame = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut frame, 0);
        frame.extend_from_slice(&req.encode());
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: caller_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(frame),
            }
        ));

        assert!(
            wait_until_at_least(|| seen.lock().is_some() as u64, 1).await,
            "the caller-built proof must be admitted by the live gate",
        );
        let admitted = seen.lock().clone().expect("admitted");
        assert_eq!(admitted.caller, caller_entity);
        assert_eq!(admitted.provider, node_entity);
        assert_eq!(admitted.capability, cap);
    }

    /// E1 witness 10 (cross-org), end-to-end: a caller in org A holding a
    /// capability grant B→A (INVOKE, covering this provider) is admitted by a
    /// provider owned by org B — exercising the CrossOrgGranted grant checks
    /// (issuer == owner, grantee == acting org, rights ⊇ INVOKE, capability,
    /// target covers P) through the live gate, with A ≠ B in the attribution.
    #[tokio::test]
    async fn protected_cross_org_call_admits_end_to_end() {
        use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
        use crate::adapter::net::behavior::org_admission::{Admitted, OrgAdmission};
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, GrantRights, GrantTargetScope,
            OrgCapabilityGrant, OrgDispatcherGrant,
        };

        type Seen = std::sync::Arc<Mutex<Option<Admitted>>>;
        struct SpyHandler(Seen);
        #[async_trait::async_trait]
        impl RpcHandler for SpyHandler {
            async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                *self.0.lock() = Some(ctx.org_admission.clone().expect("admitted call"));
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]); // provider owner
        let org_a = OrgKeypair::from_bytes([0x77u8; 32]); // caller org
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa2-xorg-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        let seen: Seen = std::sync::Arc::new(Mutex::new(None));
        let serve = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(SpyHandler(seen.clone())),
                OrgAdmission::CrossOrgGranted,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve protected");
        let channel_hash = serve.channel_hash;

        const CALLER_NODE: u64 = 0x97;
        let caller_kp = EntityKeypair::generate();
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let membership = OrgMembershipCert::try_issue(&org_a, caller_entity.clone(), 1, 3600)
            .expect("caller cert");
        let dispatcher = OrgDispatcherGrant::try_issue(
            &org_a,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher grant");
        let (grant, _) = OrgCapabilityGrant::try_issue(
            &org_b,
            org_a.org_id(),
            cap,
            GrantRights::INVOKE,
            GrantTargetScope::ExactNode(node_entity.clone()),
            3600,
        )
        .expect("capability grant");
        let intent = OrgProofIntent {
            caller: std::sync::Arc::new(caller_kp),
            membership,
            dispatcher,
            capability_grant: Some(grant),
            acting_org: org_a.org_id(),
            provider_owner_org: org_b.org_id(),
            provider: node_entity.clone(),
            capability: cap,
            proof_ttl_secs: 30,
        };

        let call_id = 13u64;
        let mut req = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        req.headers.push(
            sign_admission_proof(&intent, call_id, &req, RpcCallShape::Unary, None)
                .expect("sign proof"),
        );
        let mut frame = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut frame, 0);
        frame.extend_from_slice(&req.encode());
        assert!(server.deliver_rpc_inbound_for_test(
            channel_hash,
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: caller_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(frame),
            }
        ));

        assert!(
            wait_until_at_least(|| seen.lock().is_some() as u64, 1).await,
            "a valid cross-org call must be admitted",
        );
        let admitted = seen.lock().clone().expect("admitted");
        assert_eq!(admitted.acting_org, org_a.org_id(), "acting org A");
        assert_eq!(admitted.provider_org, org_b.org_id(), "provider org B");
        assert_ne!(
            admitted.acting_org, admitted.provider_org,
            "cross-org: A and B are distinct",
        );
    }

    /// OA-4 slice 2 (Tier 2) — the cross-org `CrossOrgGranted` DENIAL matrix,
    /// table-driven through the REAL provider bridge (`deliver_rpc_inbound_for_test`
    /// → `admit_and_dispatch_protected` → `verify_org_admission` + the real replay
    /// guard). Each adversarial frame is DENIED — the handler stays dark — while
    /// genuine calls admit and a replay of an admitted call is refused. The exact
    /// typed `AdmissionDenied` reason for each row is pinned by the pure
    /// `org_admission.rs` unit matrix (Tier 3); here we prove COMPOSITION: through
    /// real dispatch, an unauthorized proof never reaches the handler.
    ///
    /// Covers the eleven-denial matrix incl. the OA-4 addition `GranteeMismatch`
    /// (missing-local-tag is a corrupted-provider-state row, witnessed separately
    /// in `protected_cross_org_missing_local_capability_denies`): wrong grantee
    /// org, foreign issuer, insufficient rights (DISCOVER-only), missing
    /// capability grant, wrong target, wrong capability, wrong body/digest,
    /// expired proof, copied proof (TOFU member binding), missing header, multiple
    /// headers, and replay.
    ///
    /// Barrier discipline: `deliver_rpc_inbound_for_test` is a single-consumer
    /// FIFO, so after every denial frame we deliver two genuine calls (and re-send
    /// the first); `admits == 2` at the end proves every prior adversarial frame
    /// was processed-and-denied and the replay of the first genuine call was
    /// refused — no denial merely raced ahead of a slow admit.
    #[tokio::test]
    async fn cross_org_admission_denial_matrix() {
        use crate::adapter::net::behavior::org::{
            current_timestamp, OrgKeypair, OrgMembershipCert,
        };
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_call::{OrgCallProof, ORG_ADMISSION_HEADER};
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, GrantRights, GrantTargetScope,
            OrgCapabilityGrant, OrgDispatcherGrant,
        };
        use crate::adapter::net::org_admission_gate::org_request_digest;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counter(std::sync::Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl RpcHandler for Counter {
            async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                assert!(
                    ctx.org_admission.is_some(),
                    "only admitted calls may reach the handler",
                );
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]); // provider owner
        let org_a = OrgKeypair::from_bytes([0x7au8; 32]); // caller org
        let org_c = OrgKeypair::from_bytes([0x33u8; 32]); // foil org
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa4-xorg-deny-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        let admits = std::sync::Arc::new(AtomicUsize::new(0));
        let serve = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(Counter(admits.clone())),
                OrgAdmission::CrossOrgGranted,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve protected");
        let channel_hash = serve.channel_hash;

        const CALLER_NODE: u64 = 0xA1;
        let caller_kp = EntityKeypair::from_bytes([0x1bu8; 32]);
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let base = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        let digest = org_request_digest(&base).expect("digest");
        let future = (current_timestamp() + 20) * 1_000_000_000;

        // Honest baseline credentials for caller S ∈ org A, and a valid B→A INVOKE
        // grant covering exactly P₂.
        let membership_a = OrgMembershipCert::try_issue(&org_a, caller_entity.clone(), 1, 3600)
            .expect("membership");
        let dispatcher_a = OrgDispatcherGrant::try_issue(
            &org_a,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher");
        let good_grant = OrgCapabilityGrant::try_issue(
            &org_b,
            org_a.org_id(),
            cap,
            GrantRights::INVOKE,
            GrantTargetScope::ExactNode(node_entity.clone()),
            3600,
        )
        .expect("grant")
        .0;

        // A frame from S's pinned session carrying `headers`, `body`, `call_id`.
        let make_event = |headers: Vec<Vec<u8>>, call_id: u64, body: &'static [u8]| {
            let mut payload = base.clone();
            payload.body = Bytes::from_static(body);
            payload.headers = headers
                .into_iter()
                .map(|h| (ORG_ADMISSION_HEADER.to_string(), h))
                .collect();
            let mut frame = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
                .to_bytes()
                .to_vec();
            encode_rpc_route(&mut frame, 0);
            frame.extend_from_slice(&payload.encode());
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: caller_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(frame),
            }
        };
        // Encode a proof header for caller `kp` over the given credentials. The
        // acting org is always A (bound = dispatcher's org), the provider org B.
        let sign = |kp: &EntityKeypair,
                    membership: OrgMembershipCert,
                    dispatcher: OrgDispatcherGrant,
                    grant: Option<OrgCapabilityGrant>,
                    call_id: u64,
                    expiry: u64,
                    dgst: [u8; 32]|
         -> Vec<u8> {
            OrgCallProof::sign_for_call(
                kp,
                membership,
                dispatcher,
                grant,
                org_a.org_id(),
                org_b.org_id(),
                node_entity.clone(),
                call_id,
                cap,
                expiry,
                dgst,
            )
            .encode()
            .expect("encode proof")
        };
        let good = |call_id: u64| {
            sign(
                &caller_kp,
                membership_a.clone(),
                dispatcher_a.clone(),
                Some(good_grant.clone()),
                call_id,
                future,
                digest,
            )
        };

        // ---- The adversarial rows — every one must be DENIED (handler dark). ----

        // 1. Wrong grantee org: grant issued B→C, but the caller is an A member.
        let wrong_grantee = OrgCapabilityGrant::try_issue(
            &org_b,
            org_c.org_id(),
            cap,
            GrantRights::INVOKE,
            GrantTargetScope::ExactNode(node_entity.clone()),
            3600,
        )
        .expect("grant")
        .0;
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_a.clone(),
                    dispatcher_a.clone(),
                    Some(wrong_grantee),
                    101,
                    future,
                    digest,
                )],
                101,
                b"ping",
            ),
        );

        // 2. Foreign issuer: grant issued by org C, not the provider's owner B.
        let foreign_issuer = OrgCapabilityGrant::try_issue(
            &org_c,
            org_a.org_id(),
            cap,
            GrantRights::INVOKE,
            GrantTargetScope::ExactNode(node_entity.clone()),
            3600,
        )
        .expect("grant")
        .0;
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_a.clone(),
                    dispatcher_a.clone(),
                    Some(foreign_issuer),
                    102,
                    future,
                    digest,
                )],
                102,
                b"ping",
            ),
        );

        // 3. Insufficient rights: a DISCOVER-only grant carries no INVOKE.
        let discover_only = OrgCapabilityGrant::try_issue(
            &org_b,
            org_a.org_id(),
            cap,
            GrantRights::DISCOVER,
            GrantTargetScope::ExactNode(node_entity.clone()),
            3600,
        )
        .expect("grant")
        .0;
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_a.clone(),
                    dispatcher_a.clone(),
                    Some(discover_only),
                    103,
                    future,
                    digest,
                )],
                103,
                b"ping",
            ),
        );

        // 4. Missing capability grant: a CrossOrgGranted call with no grant.
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_a.clone(),
                    dispatcher_a.clone(),
                    None,
                    104,
                    future,
                    digest,
                )],
                104,
                b"ping",
            ),
        );

        // 5. Wrong target: the grant names a different provider entity.
        let other_entity = EntityKeypair::from_bytes([0xeeu8; 32]).entity_id().clone();
        let wrong_target = OrgCapabilityGrant::try_issue(
            &org_b,
            org_a.org_id(),
            cap,
            GrantRights::INVOKE,
            GrantTargetScope::ExactNode(other_entity),
            3600,
        )
        .expect("grant")
        .0;
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_a.clone(),
                    dispatcher_a.clone(),
                    Some(wrong_target),
                    105,
                    future,
                    digest,
                )],
                105,
                b"ping",
            ),
        );

        // 6. Wrong capability: the grant authorizes a DIFFERENT capability.
        let wrong_cap = OrgCapabilityGrant::try_issue(
            &org_b,
            org_a.org_id(),
            CapabilityAuthorityId::for_tag("nrpc:other"),
            GrantRights::INVOKE,
            GrantTargetScope::ExactNode(node_entity.clone()),
            3600,
        )
        .expect("grant")
        .0;
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_a.clone(),
                    dispatcher_a.clone(),
                    Some(wrong_cap),
                    106,
                    future,
                    digest,
                )],
                106,
                b"ping",
            ),
        );

        // 7. Wrong body: a proof signed over the "ping" digest, delivered on a
        //    "pong" body → the request digest binding fails.
        server
            .deliver_rpc_inbound_for_test(channel_hash, make_event(vec![good(107)], 107, b"pong"));

        // 8. Expired proof: an expiry 100 s in the past.
        let past = current_timestamp().saturating_sub(100) * 1_000_000_000;
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_a.clone(),
                    dispatcher_a.clone(),
                    Some(good_grant.clone()),
                    108,
                    past,
                    digest,
                )],
                108,
                b"ping",
            ),
        );

        // 9. Copied proof: a valid proof for a DIFFERENT caller X, delivered on
        //    S's authenticated session → TOFU member binding fails.
        let x_kp = EntityKeypair::from_bytes([0x2cu8; 32]);
        let x_entity = x_kp.entity_id().clone();
        let membership_x =
            OrgMembershipCert::try_issue(&org_a, x_entity.clone(), 1, 3600).expect("x membership");
        let dispatcher_x =
            OrgDispatcherGrant::try_issue(&org_a, x_entity, DispatcherScope::Exact(cap), 3600)
                .expect("x dispatcher");
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &x_kp,
                    membership_x,
                    dispatcher_x,
                    Some(good_grant.clone()),
                    109,
                    future,
                    digest,
                )],
                109,
                b"ping",
            ),
        );

        // 10. Missing header: no admission header at all.
        server.deliver_rpc_inbound_for_test(channel_hash, make_event(vec![], 110, b"ping"));

        // 11. Multiple headers: two admission headers on one request.
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(vec![good(111), good(111)], 111, b"ping"),
        );

        // ---- Genuine calls + replay: the FIFO barrier. ----
        let v1 = good(200);
        server
            .deliver_rpc_inbound_for_test(channel_hash, make_event(vec![v1.clone()], 200, b"ping"));
        // Replay: the identical admitted frame again → refused (no second admit).
        server.deliver_rpc_inbound_for_test(channel_hash, make_event(vec![v1], 200, b"ping"));
        // A second genuine call closes the barrier.
        server
            .deliver_rpc_inbound_for_test(channel_hash, make_event(vec![good(201)], 201, b"ping"));

        assert!(
            wait_until_at_least(|| admits.load(Ordering::SeqCst) as u64, 2).await,
            "the two genuine cross-org calls must be admitted",
        );
        assert_eq!(
            admits.load(Ordering::SeqCst),
            2,
            "exactly the two genuine calls admitted — every adversarial frame was denied \
             (handler dark) and the replay of the first genuine call was refused",
        );
    }

    /// OA-4 slice 3 (Tier 2) — the OwnerDelegated DENIAL matrix, table-driven
    /// through the real provider bridge (mirrors the cross-org harness for the
    /// same-org mode). Each adversarial frame is DENIED (handler dark); the exact
    /// typed reason is pinned by the pure `org_admission.rs` unit matrix (Tier 3).
    /// Rows: membership-only (dispatcher grant scoped to another capability),
    /// copied proof (TOFU member binding), wrong callee, wrong capability, wrong
    /// body/digest, expired proof, an UNEXPECTED capability grant (OwnerDelegated
    /// forbids one), grantee mismatch (acting org ≠ the provider's owner), missing
    /// header, multiple headers. A FIFO barrier of two genuine calls (the first
    /// re-sent) gives `admits == 2` — every denial and the replay were refused.
    #[tokio::test]
    async fn owner_delegated_admission_denial_matrix() {
        use crate::adapter::net::behavior::org::{
            current_timestamp, OrgKeypair, OrgMembershipCert,
        };
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_call::{OrgCallProof, ORG_ADMISSION_HEADER};
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, GrantRights, GrantTargetScope,
            OrgCapabilityGrant, OrgDispatcherGrant,
        };
        use crate::adapter::net::org_admission_gate::org_request_digest;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counter(std::sync::Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl RpcHandler for Counter {
            async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                assert!(
                    ctx.org_admission.is_some(),
                    "only admitted calls may reach the handler",
                );
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]); // provider owner == caller org
        let org_a = OrgKeypair::from_bytes([0x7au8; 32]); // a FOREIGN org, for grantee mismatch
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa4-owner-deny-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        let admits = std::sync::Arc::new(AtomicUsize::new(0));
        let serve = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(Counter(admits.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve protected");
        let channel_hash = serve.channel_hash;

        const CALLER_NODE: u64 = 0xB1;
        let caller_kp = EntityKeypair::from_bytes([0x3bu8; 32]);
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let base = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        let digest = org_request_digest(&base).expect("digest");
        let future = (current_timestamp() + 20) * 1_000_000_000;

        // Honest OwnerDelegated baseline: caller S is a member of the provider's
        // OWN owner org B, with a dispatcher grant covering nrpc:svc and no
        // capability grant.
        let membership_b = OrgMembershipCert::try_issue(&org_b, caller_entity.clone(), 1, 3600)
            .expect("membership");
        let dispatcher_b = OrgDispatcherGrant::try_issue(
            &org_b,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher");

        let make_event = |headers: Vec<Vec<u8>>, call_id: u64, body: &'static [u8]| {
            let mut payload = base.clone();
            payload.body = Bytes::from_static(body);
            payload.headers = headers
                .into_iter()
                .map(|h| (ORG_ADMISSION_HEADER.to_string(), h))
                .collect();
            let mut frame = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
                .to_bytes()
                .to_vec();
            encode_rpc_route(&mut frame, 0);
            frame.extend_from_slice(&payload.encode());
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: caller_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(frame),
            }
        };
        // sign_for_call with explicit fields — full proof surgery.
        #[allow(clippy::too_many_arguments)]
        let sign = |kp: &EntityKeypair,
                    membership: OrgMembershipCert,
                    dispatcher: OrgDispatcherGrant,
                    grant: Option<OrgCapabilityGrant>,
                    acting_org: crate::adapter::net::behavior::org::OrgId,
                    callee: crate::adapter::net::identity::EntityId,
                    capability: CapabilityAuthorityId,
                    call_id: u64,
                    expiry: u64,
                    dgst: [u8; 32]|
         -> Vec<u8> {
            OrgCallProof::sign_for_call(
                kp,
                membership,
                dispatcher,
                grant,
                acting_org,
                org_b.org_id(),
                callee,
                call_id,
                capability,
                expiry,
                dgst,
            )
            .encode()
            .expect("encode proof")
        };
        let good = |call_id: u64| {
            sign(
                &caller_kp,
                membership_b.clone(),
                dispatcher_b.clone(),
                None,
                org_b.org_id(),
                node_entity.clone(),
                cap,
                call_id,
                future,
                digest,
            )
        };

        // 1. Membership-only: the dispatcher grant covers a DIFFERENT capability,
        //    so it does not empower this call → DispatcherGrantScope.
        let dispatcher_other = OrgDispatcherGrant::try_issue(
            &org_b,
            caller_entity.clone(),
            DispatcherScope::Exact(CapabilityAuthorityId::for_tag("nrpc:other")),
            3600,
        )
        .expect("dispatcher");
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_b.clone(),
                    dispatcher_other,
                    None,
                    org_b.org_id(),
                    node_entity.clone(),
                    cap,
                    401,
                    future,
                    digest,
                )],
                401,
                b"ping",
            ),
        );

        // 2. Copied proof: a valid proof for a DIFFERENT caller X on S's session.
        let x_kp = EntityKeypair::from_bytes([0x3cu8; 32]);
        let x_entity = x_kp.entity_id().clone();
        let membership_x =
            OrgMembershipCert::try_issue(&org_b, x_entity.clone(), 1, 3600).expect("x membership");
        let dispatcher_x =
            OrgDispatcherGrant::try_issue(&org_b, x_entity, DispatcherScope::Exact(cap), 3600)
                .expect("x dispatcher");
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &x_kp,
                    membership_x,
                    dispatcher_x,
                    None,
                    org_b.org_id(),
                    node_entity.clone(),
                    cap,
                    402,
                    future,
                    digest,
                )],
                402,
                b"ping",
            ),
        );

        // 3. Wrong callee: the binding names a different provider entity.
        let other_entity = EntityKeypair::from_bytes([0xefu8; 32]).entity_id().clone();
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_b.clone(),
                    dispatcher_b.clone(),
                    None,
                    org_b.org_id(),
                    other_entity,
                    cap,
                    403,
                    future,
                    digest,
                )],
                403,
                b"ping",
            ),
        );

        // 4. Wrong capability: the binding is minted for a different capability.
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_b.clone(),
                    dispatcher_b.clone(),
                    None,
                    org_b.org_id(),
                    node_entity.clone(),
                    CapabilityAuthorityId::for_tag("nrpc:other"),
                    404,
                    future,
                    digest,
                )],
                404,
                b"ping",
            ),
        );

        // 5. Wrong body: signed over the "ping" digest, delivered on "pong".
        server
            .deliver_rpc_inbound_for_test(channel_hash, make_event(vec![good(405)], 405, b"pong"));

        // 6. Expired proof.
        let past = current_timestamp().saturating_sub(100) * 1_000_000_000;
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_b.clone(),
                    dispatcher_b.clone(),
                    None,
                    org_b.org_id(),
                    node_entity.clone(),
                    cap,
                    406,
                    past,
                    digest,
                )],
                406,
                b"ping",
            ),
        );

        // 7. Unexpected capability grant: OwnerDelegated forbids carrying one.
        let stray_grant = OrgCapabilityGrant::try_issue(
            &org_b,
            org_b.org_id(),
            cap,
            GrantRights::INVOKE,
            GrantTargetScope::ExactNode(node_entity.clone()),
            3600,
        )
        .expect("grant")
        .0;
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_b.clone(),
                    dispatcher_b.clone(),
                    Some(stray_grant),
                    org_b.org_id(),
                    node_entity.clone(),
                    cap,
                    407,
                    future,
                    digest,
                )],
                407,
                b"ping",
            ),
        );

        // 8. Grantee mismatch: the caller acts for a FOREIGN org A, not the
        //    provider's owner B → OwnerDelegated denies.
        let membership_a = OrgMembershipCert::try_issue(&org_a, caller_entity.clone(), 1, 3600)
            .expect("a membership");
        let dispatcher_a = OrgDispatcherGrant::try_issue(
            &org_a,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("a dispatcher");
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(
                vec![sign(
                    &caller_kp,
                    membership_a,
                    dispatcher_a,
                    None,
                    org_a.org_id(),
                    node_entity.clone(),
                    cap,
                    408,
                    future,
                    digest,
                )],
                408,
                b"ping",
            ),
        );

        // 9. Missing header. 10. Multiple headers.
        server.deliver_rpc_inbound_for_test(channel_hash, make_event(vec![], 409, b"ping"));
        server.deliver_rpc_inbound_for_test(
            channel_hash,
            make_event(vec![good(410), good(410)], 410, b"ping"),
        );

        // Genuine + replay barrier.
        let v1 = good(500);
        server
            .deliver_rpc_inbound_for_test(channel_hash, make_event(vec![v1.clone()], 500, b"ping"));
        server.deliver_rpc_inbound_for_test(channel_hash, make_event(vec![v1], 500, b"ping"));
        server
            .deliver_rpc_inbound_for_test(channel_hash, make_event(vec![good(501)], 501, b"ping"));

        assert!(
            wait_until_at_least(|| admits.load(Ordering::SeqCst) as u64, 2).await,
            "the two genuine owner-delegated calls must be admitted",
        );
        assert_eq!(
            admits.load(Ordering::SeqCst),
            2,
            "exactly the two genuine calls admitted — every adversarial frame was denied \
             (handler dark) and the replay of the first genuine call was refused",
        );
    }

    /// OA-4 slice 5 (review-7 RED) — `OrgAdmission` is load-bearing, independent
    /// of any legacy `may_execute` verdict. On a provider whose target-wide
    /// allow-list aggregation makes `may_execute(P, C, S)` FALSE while
    /// `has_local_capability(P, C)` is TRUE:
    ///   * positive control — a VALID org proof for C is admitted through the
    ///     protected path (the legacy gate cannot block it);
    ///   * negative control — an unauthorized (no-proof) request is denied and the
    ///     handler stays dark;
    ///   * RED — re-registering C with the `#[cfg(test)]`-only disabled mode (which
    ///     bypasses ONLY `verify_org_admission`, after every provider/transport
    ///     precheck) makes the SAME unauthorized request run the handler.
    ///
    /// The RED succeeding proves the org-admission engine is the load-bearing
    /// authority: removing it alone — nothing else — admits an unauthorized call.
    /// The disabled registration does not outlive this test.
    #[tokio::test]
    async fn seam_red_org_admission_is_load_bearing() {
        use crate::adapter::net::behavior::fold::capability::{
            CapabilityFold, CapabilityMembership,
        };
        use crate::adapter::net::behavior::fold::capability_bridge::{
            has_local_capability, may_execute,
        };
        use crate::adapter::net::behavior::fold::{
            EnvelopeMeta, FoldKind, NodeState, SignedAnnouncement,
        };
        use crate::adapter::net::behavior::org::{
            current_timestamp, OrgKeypair, OrgMembershipCert,
        };
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_call::{OrgCallProof, ORG_ADMISSION_HEADER};
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, GrantRights, GrantTargetScope,
            OrgCapabilityGrant, OrgDispatcherGrant,
        };
        use crate::adapter::net::org_admission_gate::org_request_digest;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counter(std::sync::Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl RpcHandler for Counter {
            async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]); // provider owner
        let org_a = OrgKeypair::from_bytes([0x7au8; 32]); // caller org
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa4-seamred-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        const CALLER_NODE: u64 = 0xC1;
        let caller_kp = EntityKeypair::from_bytes([0x4bu8; 32]);
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let base = RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::from_static(b"ping"),
        };
        let digest = org_request_digest(&base).expect("digest");
        let future = (current_timestamp() + 20) * 1_000_000_000;

        // A valid CROSS-ORG proof for C: caller S ∈ org A holds a B→A INVOKE grant
        // covering exactly this provider.
        let membership = OrgMembershipCert::try_issue(&org_a, caller_entity.clone(), 1, 3600)
            .expect("membership");
        let dispatcher = OrgDispatcherGrant::try_issue(
            &org_a,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher");
        let grant = OrgCapabilityGrant::try_issue(
            &org_b,
            org_a.org_id(),
            cap,
            GrantRights::INVOKE,
            GrantTargetScope::ExactNode(node_entity.clone()),
            3600,
        )
        .expect("grant")
        .0;
        let valid_proof = |call_id: u64| {
            OrgCallProof::sign_for_call(
                &caller_kp,
                membership.clone(),
                dispatcher.clone(),
                Some(grant.clone()),
                org_a.org_id(),
                org_b.org_id(),
                node_entity.clone(),
                call_id,
                cap,
                future,
                digest,
            )
            .encode()
            .expect("encode proof")
        };
        let make_event = |ch: u64, headers: Vec<Vec<u8>>, call_id: u64| {
            let mut payload = base.clone();
            payload.headers = headers
                .into_iter()
                .map(|h| (ORG_ADMISSION_HEADER.to_string(), h))
                .collect();
            let mut frame = EventMeta::new(DISPATCH_RPC_REQUEST, 0, caller_origin, call_id, 0)
                .to_bytes()
                .to_vec();
            encode_rpc_route(&mut frame, 0);
            frame.extend_from_slice(&payload.encode());
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash: ch,
                origin_hash: caller_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(frame),
            }
        };
        // An unrelated PUBLIC service D — a real service governed by `may_execute`
        // (Slice-6 exit-map accounting). Its ServeHandle is kept alive so its
        // registration persists across C's teardown/re-registration.
        let _serve_d = server
            .serve_rpc(
                "d",
                std::sync::Arc::new(Counter(std::sync::Arc::new(AtomicUsize::new(0)))),
            )
            .expect("serve public D");

        // ---- Phase A: admission ENFORCED. ----
        let admits = std::sync::Arc::new(AtomicUsize::new(0));
        let serve_enforced = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(Counter(admits.clone())),
                OrgAdmission::CrossOrgGranted,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve enforced");
        let ch = serve_enforced.channel_hash;

        // C's OWN entry is unrestricted: with only the class-0 self entries (C and
        // the public D, both empty allow-lists) the legacy gate PERMITS S.
        assert!(
            may_execute(
                server.capability_fold(),
                server.node_id(),
                "nrpc:svc",
                CALLER_NODE
            ),
            "before the unrelated restricted D entry, C's own class-0 entry permits S \
             (empty allow-lists)",
        );

        // Add a SEPARATE restrictive native-class (0xD00D) entry for the same
        // provider, carrying ONLY `nrpc:d` with a non-S allow-list. A distinct
        // class key keeps it OUT of C's class-0 self entry (so C stays unrestricted)
        // and lets it survive C's re-registration.
        let d_kp = EntityKeypair::generate();
        let d_entry = SignedAnnouncement::sign(
            &d_kp,
            CapabilityFold::KIND_ID,
            0xD00D,
            server.node_id(),
            1,
            EnvelopeMeta::default(),
            CapabilityMembership {
                class_hash: 0xD00D,
                tags: vec!["nrpc:d".into()],
                hardware: None,
                state: NodeState::Idle,
                region: None,
                price_quote: None,
                reflex_addr: None,
                noise_pubkey: None,
                rtc_bootstrap: None,
                rtc_addr: None,
                rtc_stun_addr: None,
                allowed_nodes: vec![0xDEAD],
                allowed_subnets: vec![],
                allowed_groups: vec![],
                metadata: std::collections::BTreeMap::new(),
                owner: None,
                incomplete: false,
            },
        )
        .expect("sign restrictive D");
        server
            .capability_fold()
            .apply(d_entry)
            .expect("apply restrictive D entry");

        // Now the review-7 condition holds via UNRELATED-D target-wide aggregation:
        // C is present locally and its OWN entry is unrestricted, yet may_execute(C,
        // S) is false purely because D's separate restrictive entry contaminates the
        // aggregation — and D's own gate denies S.
        assert!(
            has_local_capability(server.capability_fold(), server.node_id(), "nrpc:svc"),
            "the provider holds C locally",
        );
        assert!(
            !may_execute(
                server.capability_fold(),
                server.node_id(),
                "nrpc:svc",
                CALLER_NODE
            ),
            "may_execute(P, C, S) is now false ONLY via the unrelated D entry's \
             target-wide aggregation — C's own entry is still unrestricted",
        );
        assert!(
            !may_execute(
                server.capability_fold(),
                server.node_id(),
                "nrpc:d",
                CALLER_NODE
            ),
            "the unrelated D is itself governed by may_execute (S excluded)",
        );

        // Positive control: a valid proof is admitted despite may_execute == false.
        server.deliver_rpc_inbound_for_test(ch, make_event(ch, vec![valid_proof(700)], 700));
        // Negative control: an unauthorized (no-proof) request is denied.
        server.deliver_rpc_inbound_for_test(ch, make_event(ch, vec![], 701));
        // A second valid call closes the FIFO barrier.
        server.deliver_rpc_inbound_for_test(ch, make_event(ch, vec![valid_proof(702)], 702));
        assert!(
            wait_until_at_least(|| admits.load(Ordering::SeqCst) as u64, 2).await,
            "both valid proofs are admitted through the protected path",
        );
        assert_eq!(
            admits.load(Ordering::SeqCst),
            2,
            "the two valid proofs admitted (legacy gate cannot block C); the no-proof \
             request was denied under enforced admission",
        );

        // ---- Phase B: RED — admission DISABLED for an equivalent C. ----
        drop(serve_enforced);
        let serve_disabled = server
            .serve_rpc_protected_red_witness_disabled(
                "svc",
                std::sync::Arc::new(Counter(admits.clone())),
                OrgAdmission::CrossOrgGranted,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve red-witness-disabled");
        let ch2 = serve_disabled.channel_hash;
        // The native D entry survived the re-registration (distinct class key), so
        // the review-7 condition still holds — no re-injection needed.
        assert!(
            has_local_capability(server.capability_fold(), server.node_id(), "nrpc:svc"),
            "C is present locally after the re-registration",
        );
        assert!(
            !may_execute(
                server.capability_fold(),
                server.node_id(),
                "nrpc:svc",
                CALLER_NODE
            ),
            "may_execute(P, C, S) stays false via the surviving unrelated D entry",
        );

        // The SAME unauthorized (no-proof) request now RUNS the handler — proving
        // that removing ONLY verify_org_admission is what admitted it.
        server.deliver_rpc_inbound_for_test(ch2, make_event(ch2, vec![], 703));
        assert!(
            wait_until_at_least(|| admits.load(Ordering::SeqCst) as u64, 3).await,
            "RED: with org admission disabled, the unauthorized protected call ran the handler",
        );
        assert_eq!(
            admits.load(Ordering::SeqCst),
            3,
            "disabling ONLY verify_org_admission let the unauthorized protected call execute — \
             OrgAdmission is load-bearing, independent of the legacy may_execute verdict",
        );

        drop(serve_disabled);
    }

    /// Kyra #47 B1: the gate binds the AUTHENTICATED session entity's origin to
    /// the wire-claimed origin. A pinned peer with a VALID proof for itself, but
    /// stamping a DIFFERENT origin (packet == payload == victim) into the frame,
    /// is DENIED — split authenticated/claimed identity cannot reach the handler
    /// (nor aim a response at the victim). A correctly-stamped follow-up admits,
    /// so `admits == 1` at the FIFO barrier proves the mismatched call was denied.
    #[tokio::test]
    async fn protected_gate_binds_authenticated_identity_to_claimed_origin() {
        use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
        use crate::adapter::net::behavior::org_admission::OrgAdmission;
        use crate::adapter::net::behavior::org_authority::NodeAuthority;
        use crate::adapter::net::behavior::org_grant::{
            CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counter(std::sync::Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl RpcHandler for Counter {
            async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(RpcResponsePayload {
                    status: RpcStatus::Ok,
                    headers: vec![],
                    body: Bytes::new(),
                })
            }
        }

        let server = build_server().await;
        let node_entity = server.entity_id().clone();
        let org_b = OrgKeypair::from_bytes([0x42u8; 32]);
        let node_cert =
            OrgMembershipCert::try_issue(&org_b, node_entity.clone(), 1, 3600).expect("node cert");
        let dir = std::env::temp_dir().join(format!("net-oa2-b1-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority =
            NodeAuthority::adopt(&dir, node_cert, &node_entity, 0, None).expect("adopt authority");
        server
            .install_node_authority(std::sync::Arc::new(authority))
            .expect("install authority");

        let admits = std::sync::Arc::new(AtomicUsize::new(0));
        let serve = server
            .serve_rpc_protected(
                "svc",
                std::sync::Arc::new(Counter(admits.clone())),
                OrgAdmission::OwnerDelegated,
                std::sync::Arc::new(|_| true),
            )
            .expect("serve protected");
        let channel_hash = serve.channel_hash;

        const CALLER_NODE: u64 = 0x99;
        let caller_kp = EntityKeypair::generate();
        let caller_entity = caller_kp.entity_id().clone();
        let caller_origin = caller_entity.origin_hash();
        let victim_origin = caller_origin ^ 0xFFFF_FFFF; // a DIFFERENT origin
        server.test_pin_peer_entity(CALLER_NODE, caller_entity.clone());
        // The protected admission's carrying-incarnation gate reads the
        // LIVE session (`peer_session_snapshot`): install the caller's
        // synthetic session so the injected frames name a live incarnation,
        // exactly as ingress delivers them (WIRE-1's contract).
        server.test_install_session(CALLER_NODE, 0);

        let cap = CapabilityAuthorityId::for_tag("nrpc:svc");
        let membership = OrgMembershipCert::try_issue(&org_b, caller_entity.clone(), 1, 3600)
            .expect("caller cert");
        let dispatcher = OrgDispatcherGrant::try_issue(
            &org_b,
            caller_entity.clone(),
            DispatcherScope::Exact(cap),
            3600,
        )
        .expect("dispatcher grant");
        let intent = OrgProofIntent {
            caller: std::sync::Arc::new(caller_kp),
            membership,
            dispatcher,
            capability_grant: None,
            acting_org: org_b.org_id(),
            provider_owner_org: org_b.org_id(),
            provider: node_entity.clone(),
            capability: cap,
            proof_ttl_secs: 30,
        };
        // A valid self-proof for `intent` at `call_id`, stamped with `frame_origin`.
        let frame = |call_id: u64, frame_origin: u64| {
            let mut req = RpcRequestPayload {
                service: "svc".to_string(),
                deadline_ns: 0,
                flags: 0,
                headers: vec![],
                body: Bytes::from_static(b"ping"),
            };
            req.headers.push(
                sign_admission_proof(&intent, call_id, &req, RpcCallShape::Unary, None)
                    .expect("sign"),
            );
            let mut f = EventMeta::new(DISPATCH_RPC_REQUEST, 0, frame_origin, call_id, 0)
                .to_bytes()
                .to_vec();
            encode_rpc_route(&mut f, 0);
            f.extend_from_slice(&req.encode());
            RpcInboundEvent {
                held: None,
                session_id: 0,
                channel_hash,
                origin_hash: frame_origin,
                from_node: CALLER_NODE,
                payload: Bytes::from(f),
            }
        };

        // Split identity (valid self-proof, VICTIM origin stamped) → denied.
        assert!(server.deliver_rpc_inbound_for_test(channel_hash, frame(1, victim_origin)));
        // Honest (matched origin) → admitted; the FIFO barrier for the deny.
        assert!(server.deliver_rpc_inbound_for_test(channel_hash, frame(2, caller_origin)));
        assert!(
            wait_until_at_least(|| admits.load(Ordering::SeqCst) as u64, 1).await,
            "the origin-matched call is admitted",
        );
        assert_eq!(
            admits.load(Ordering::SeqCst),
            1,
            "the origin-mismatched call was denied — the handler stayed dark",
        );
    }

    /// Like [`build_server`], but installs a channel-config registry that
    /// token-gates `reply` on a root the node cannot chain to. The local
    /// node holds no matching token, so any *roster* fan-out on `reply`
    /// is denied publisher-side (`publish` returns
    /// `Connection("channel: publish denied by channel ACL")`) — a clean,
    /// live-session-free, deterministic observable for "did the roster
    /// path run?". A DirectOnly frame that correctly drops never consults
    /// the roster, so it stays `Ok`; a frame that (incorrectly)
    /// roster-fell-back surfaces the ACL `Err`.
    async fn build_server_with_token_gated_reply(reply: &ChannelName) -> Arc<MeshNode> {
        use crate::adapter::net::channel::{ChannelConfig, ChannelConfigRegistry};
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = MeshNodeConfig::new(addr, [0x42u8; 32])
            .with_heartbeat_interval(Duration::from_millis(200))
            .with_session_timeout(Duration::from_secs(10))
            .with_handshake(3, Duration::from_secs(2));
        let mut node = MeshNode::new(EntityKeypair::generate(), cfg)
            .await
            .expect("MeshNode::new");
        let registry = ChannelConfigRegistry::new();
        // A root the local node has no chain to → `can_publish` fails
        // closed (no chain presented), so the roster path errors.
        let foreign_root = EntityKeypair::generate().entity_id().clone();
        registry.insert(
            ChannelConfig::new(ChannelId::new(reply.clone())).with_token_roots(vec![foreign_root]),
        );
        node.set_channel_configs(Arc::new(registry));
        Arc::new(node)
    }

    /// Waiting responses go one at a time per stream, oldest first, and one
    /// caller's backlog leaves room for others.
    #[test]
    fn waiting_responses_take_turns_and_are_bounded() {
        let mut waiting = WaitingResponses::new();
        assert!(!waiting.is_busy(&'a'));
        assert_eq!(waiting.push('a', 1), Ok(Some(1)), "nothing is being sent");
        assert_eq!(waiting.push('a', 2), Ok(None));
        assert_eq!(waiting.push('a', 3), Ok(None));
        assert_eq!(waiting.push('b', 9), Ok(Some(9)), "another stream");
        assert_eq!(waiting.next(&'a'), Some(2));
        assert_eq!(waiting.next(&'a'), Some(3));
        assert!(waiting.is_busy(&'a'), "3 is being sent");
        assert_eq!(waiting.next(&'a'), None);
        assert!(!waiting.is_busy(&'a'));
        assert_eq!(waiting.next(&'b'), None);
        assert_eq!(waiting.waiting, 0);

        let mut stream = 0;
        while waiting.waiting < MAX_WAITING_RESPONSES {
            for n in 0..MAX_WAITING_RESPONSES_PER_CALLER {
                assert!(waiting.push(stream as char, n).is_ok());
            }
            assert_eq!(waiting.push(stream as char, 77), Err(77), "its share");
            stream += 1u8;
        }
        assert_eq!(waiting.push('z', 77), Err(77), "the total");
        waiting.next(&'\0');
        assert_eq!(waiting.push('z', 77), Ok(Some(77)));
    }

    /// The remembered reply channel is the one its name gives, per caller.
    #[test]
    fn reply_channels_are_remembered_per_caller() {
        let replies = ReplyChannels::new("svc", "test");
        for caller in [1u64, u64::MAX, 1] {
            let reply = replies.get(caller).expect("valid");
            let name = ChannelName::new(&format!("svc.replies.{caller:016x}")).unwrap();
            let id = ChannelId::new(name.clone());
            assert_eq!(reply.name.as_str(), name.as_str());
            assert_eq!(reply.hash, id.hash());
            assert_eq!(reply.stream_id, MeshNode::publish_stream_id(&id));
        }
        let (first, again) = (replies.get(1).unwrap(), replies.get(1).unwrap());
        assert!(std::ptr::eq(first.name.as_str(), again.name.as_str()));
        assert!(ReplyChannels::new("not a name\n", "test").get(1).is_none());
    }

    /// R2-6: the atomic pre-send outcome. A never-connected peer must
    /// report [`PeerPublishOutcome::NoSession`] from the production seam
    /// `try_publish_to_peer` — the single session-existence gate that
    /// replaced AV-5's `has_peer_session`-then-`publish` TOCTOU. Nothing
    /// is built or transmitted, so a caller may safely fall back.
    ///
    /// Red-witness: making the `None` arm of `try_publish_to_peer` return
    /// `Sent` (or `SendFailed`) instead of `NoSession` fails the match.
    #[tokio::test]
    async fn try_publish_to_peer_reports_pre_send_no_session() {
        let server = build_server().await;
        let reply = ChannelName::new("svc.replies.0000000000000002").unwrap();
        let cid = ChannelId::new(reply);
        let reply_hash = cid.hash();
        let reply_sid = MeshNode::publish_stream_id(&cid);
        const NEVER_CONNECTED: u64 = 0xDEAD_BEEF_0000_0002;
        assert!(!server.has_peer_session(NEVER_CONNECTED));
        let outcome = server
            .try_publish_to_peer(
                NEVER_CONNECTED,
                reply_hash,
                reply_sid,
                /* reliable */ true,
                std::slice::from_ref(&Bytes::from_static(b"resp")),
            )
            .await;
        assert!(
            matches!(outcome, PeerPublishOutcome::NoSession),
            "a never-connected peer must report the pre-send NoSession outcome",
        );
    }

    /// R2-7: the routing policy — proved by DIVERGENCE on identical input.
    /// The reply channel is token-gated so a roster fan-out errors; the
    /// target peer session is gone. Over the SAME gone peer:
    ///
    /// - `DirectOnly` DROPS (never consults the roster) → `Ok`;
    /// - `RosterOnStaleDirect` reaches the (ACL-denied) roster → `Err`.
    ///
    /// The Ok/Err split — same call, same gone peer, only the policy
    /// differs — is the exactly-once routing decision Kyra's addendum
    /// asked for, not merely "Ok against an empty roster". A denial can
    /// never reflect onto the claimed origin's roster channel (NC2).
    ///
    /// Red-witness: deleting the DirectOnly `return Ok(())` drop (letting
    /// it fall through to the roster) makes the DirectOnly call surface
    /// the ACL `Err`, failing the first assertion.
    #[tokio::test]
    async fn direct_only_frame_drops_while_normal_response_rosters_when_peer_gone() {
        let reply = ChannelName::new("svc.replies.0000000000000003").unwrap();
        let server = build_server_with_token_gated_reply(&reply).await;
        let cid = ChannelId::new(reply.clone());
        let reply_hash = cid.hash();
        let reply_sid = MeshNode::publish_stream_id(&cid);
        const GONE_NODE: u64 = 0xDEAD_BEEF_0000_0003;
        assert!(!server.has_peer_session(GONE_NODE));

        let direct = publish_response_to_caller(
            &server,
            /* caller_origin */ 0x3,
            /* call_id */ 0,
            /* receiving_session_id */ 0,
            Some(GONE_NODE),
            &reply,
            reply_hash,
            reply_sid,
            Bytes::from_static(b"deny"),
            ResponseRouteFallback::DirectOnly,
        )
        .await;
        assert!(
            direct.is_ok(),
            "a direct-only frame to a gone peer must DROP (never roster-fallback): {direct:?}",
        );

        let roster = publish_response_to_caller(
            &server,
            /* caller_origin */ 0x3,
            /* call_id */ 0,
            /* receiving_session_id */ 0,
            Some(GONE_NODE),
            &reply,
            reply_hash,
            reply_sid,
            Bytes::from_static(b"resp"),
            ResponseRouteFallback::RosterOnStaleDirect,
        )
        .await;
        assert!(
            roster.is_err(),
            "a normal response to a gone peer must REACH the (ACL-denied) roster, \
             proving the divergence is the routing policy not an empty roster: {roster:?}",
        );
    }

    /// AV-5 regression (retained): a normal RESPONSE whose resolved route
    /// hint points at a node with no peer session must still fall back to
    /// the subscriber roster rather than erroring out — on a genuinely
    /// open (empty) roster that fan-out is a clean `Ok`, so the response
    /// is never lost. The stronger reachability proof lives in
    /// [`direct_only_frame_drops_while_normal_response_rosters_when_peer_gone`].
    #[tokio::test]
    async fn stale_route_hint_falls_back_to_the_roster() {
        let server = build_server().await;
        let reply = ChannelName::new("svc.replies.0000000000000001").unwrap();
        let cid = ChannelId::new(reply.clone());
        let reply_hash = cid.hash();
        let reply_sid = MeshNode::publish_stream_id(&cid);
        // A NodeId that was never connected: the atomic `try_publish_to_peer`
        // reports NoSession, so nothing is sent and the roster path is taken.
        const STALE_NODE: u64 = 0xDEAD_BEEF_0000_0001;
        assert!(!server.has_peer_session(STALE_NODE));
        let result = publish_response_to_caller(
            &server,
            /* caller_origin */ 0x1,
            /* call_id */ 0,
            /* receiving_session_id */ 0,
            Some(STALE_NODE),
            &reply,
            reply_hash,
            reply_sid,
            Bytes::from_static(b"resp"),
            ResponseRouteFallback::RosterOnStaleDirect,
        )
        .await;
        assert!(
            result.is_ok(),
            "a stale route hint must fall back to the roster, not error out: {result:?}",
        );
    }

    // ---- Cross-org revocation relay: caller and provider sides ----

    use crate::adapter::net::behavior::org::{OrgKeypair, OrgRevocationBundle};
    use crate::adapter::net::behavior::org_revocation_relay::{
        encode_relay_header, RevocationMaterial, MAX_BACKGROUND_INGESTS, MAX_RELAY_HEADER_BYTES,
        ORG_REVOCATIONS_HEADER,
    };

    /// A cross-org intent: the caller acts in org B (the node's own org)
    /// toward a provider owned by a different org.
    fn cross_org_intent(org_b: &OrgKeypair) -> OrgProofIntent {
        let provider = EntityKeypair::generate().entity_id().clone();
        let mut intent = owner_delegated_intent(EntityKeypair::generate(), org_b, provider);
        intent.provider_owner_org = OrgKeypair::from_bytes([0x43u8; 32]).org_id();
        intent
    }

    fn svc_request(app_headers: usize) -> RpcRequestPayload {
        RpcRequestPayload {
            service: "svc".to_string(),
            deadline_ns: 0,
            flags: 0,
            headers: (0..app_headers)
                .map(|i| (format!("x-app-{i}"), b"v".to_vec()))
                .collect(),
            body: Bytes::from_static(b"ping"),
        }
    }

    fn carries_relay(req: &RpcRequestPayload) -> bool {
        req.headers.iter().any(|(n, _)| n == ORG_REVOCATIONS_HEADER)
    }

    /// A provider node of org B whose store holds one heartbeat from B, so
    /// it has B's material to relay.
    async fn relaying_node(tag: &str) -> (Arc<MeshNode>, OrgKeypair, std::path::PathBuf) {
        let (node, _entity, org_b, dir) = protected_provider(tag).await;
        let heartbeat = OrgRevocationBundle::try_issue(&org_b, &std::collections::BTreeMap::new())
            .expect("heartbeat");
        node.org_revocation_store()
            .expect("store")
            .apply_bundle(&heartbeat)
            .expect("apply");
        (node, org_b, dir)
    }

    /// CO-3: attaching the relay records nothing. Only `sent` (after the
    /// publish) marks the set, so a request that was finalized but never
    /// went out leaves the relay due for the next call.
    #[tokio::test]
    async fn a_relay_is_marked_sent_only_once_its_request_is_out() {
        let (node, org_b, _dir) = relaying_node("relay-mark").await;
        let intent = cross_org_intent(&org_b);

        let mut unsent = svc_request(0);
        let pending =
            attach_signed_admission(&node, 0, 1, &intent, &mut unsent, RpcCallShape::Unary)
                .expect("finalize");
        assert!(carries_relay(&unsent));
        drop(pending);

        let mut next = svc_request(0);
        let pending = attach_signed_admission(&node, 0, 2, &intent, &mut next, RpcCallShape::Unary)
            .expect("finalize");
        assert!(
            carries_relay(&next),
            "a relay that never went out stays due"
        );
        pending.sent(&node);

        let mut after = svc_request(0);
        let pending =
            attach_signed_admission(&node, 0, 3, &intent, &mut after, RpcCallShape::Unary)
                .expect("finalize");
        assert!(
            !carries_relay(&after),
            "a set that went out is not resent inside the resend interval"
        );
        pending.sent(&node);
    }

    /// CO-4: the relay never takes the header slot the admission proof
    /// needs. A cross-org call with one slot left finalizes without it (as
    /// it did before the relay existed), and the relay stays due.
    #[tokio::test]
    async fn a_relay_never_takes_the_last_header_slot() {
        use crate::adapter::net::cortex::MAX_RPC_HEADERS;
        let (node, org_b, _dir) = relaying_node("relay-slots").await;
        let intent = cross_org_intent(&org_b);

        let mut full = svc_request(MAX_RPC_HEADERS - 1);
        let pending = attach_signed_admission(&node, 0, 1, &intent, &mut full, RpcCallShape::Unary)
            .expect("a request that fits without the relay still finalizes");
        assert!(!carries_relay(&full));
        assert_eq!(full.headers.len(), MAX_RPC_HEADERS);
        pending.sent(&node);

        let mut roomy = svc_request(0);
        let pending =
            attach_signed_admission(&node, 0, 2, &intent, &mut roomy, RpcCallShape::Unary)
                .expect("finalize");
        assert!(carries_relay(&roomy), "the skipped relay is still due");
        drop(pending);
    }

    /// A protected REQUEST frame carrying `items` in a relay header.
    fn relay_frame(items: &[RevocationMaterial]) -> RpcInboundEvent {
        let mut req = svc_request(0);
        req.headers.push((
            ORG_REVOCATIONS_HEADER.to_string(),
            encode_relay_header(items, MAX_RELAY_HEADER_BYTES).expect("fits"),
        ));
        let mut f = EventMeta::new(DISPATCH_RPC_REQUEST, 0, 0x1, 1, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut f, 0);
        f.extend_from_slice(&req.encode());
        RpcInboundEvent {
            held: None,
            session_id: 0,
            channel_hash: 0,
            origin_hash: 0x1,
            from_node: 0x9b,
            payload: Bytes::from(f),
        }
    }

    /// CO-2 (and CO-1's inline path): a relayed bundle refused because of
    /// this node's state at the time (here: it takes nothing from org A
    /// yet) is not remembered as seen. Once the node requires fresh
    /// material from A, the SAME relay is applied, and because the call's
    /// admission depends on it, it is applied before ingest returns.
    #[tokio::test]
    async fn a_bundle_refused_for_this_nodes_state_is_tried_again() {
        let (node, _entity, _org_b, _dir) = protected_provider("relay-retry").await;
        let org_a = OrgKeypair::from_bytes([0x41u8; 32]);
        let heartbeat = OrgRevocationBundle::try_issue(&org_a, &std::collections::BTreeMap::new())
            .expect("heartbeat");
        let frame = relay_frame(&[RevocationMaterial::floors(&heartbeat)]);
        let store = node.org_revocation_store().expect("store");
        let now = crate::adapter::net::behavior::org::current_timestamp;

        ingest_relayed_org_revocations(&node, &frame).await;
        assert!(
            wait_until_at_least(|| node.refused_org_revocation_material(), 1).await,
            "B takes nothing from A yet: refused"
        );
        assert!(store.latest_issued_at(&org_a.org_id(), now()).is_none());

        node.require_fresh_org_revocations(org_a.org_id(), Some(Duration::from_secs(3600)));
        ingest_relayed_org_revocations(&node, &frame).await;
        assert!(
            store.latest_issued_at(&org_a.org_id(), now()).is_some(),
            "the same relay is applied now, before ingest returns"
        );
    }

    /// CO-1 / CO-2: material the call does not need is applied in the
    /// background, within a bounded number of ingests. With every slot
    /// taken a relay is dropped and forgotten (so a later relay retries
    /// it); a bundle that does not verify stays seen.
    #[tokio::test]
    async fn background_ingest_is_bounded_and_a_bad_bundle_stays_seen() {
        let (node, _entity, org_b, _dir) = protected_provider("relay-bg").await;
        let relay = node.org_relay();
        let good = OrgRevocationBundle::try_issue(&org_b, &std::collections::BTreeMap::new())
            .expect("heartbeat");
        let mut bad = RevocationMaterial::floors(&good);
        let last = bad.bytes.len() - 1;
        bad.bytes[last] ^= 0xff; // the signature's last byte

        ingest_relayed_org_revocations(&node, &relay_frame(std::slice::from_ref(&bad))).await;
        assert!(wait_until_at_least(|| node.refused_org_revocation_material(), 1).await);
        assert!(
            !relay.first_sighting(bad.digest()),
            "a bundle that does not verify stays seen"
        );

        // The background ingest above may still be releasing its slot.
        for _ in 0..MAX_BACKGROUND_INGESTS {
            assert!(wait_until_at_least(|| u64::from(relay.begin_ingest()), 1).await);
        }
        assert!(!relay.begin_ingest(), "the slots are bounded");
        let material = RevocationMaterial::floors(&good);
        ingest_relayed_org_revocations(&node, &relay_frame(std::slice::from_ref(&material))).await;
        assert!(
            relay.first_sighting(material.digest()),
            "with no free slot the relay is dropped and forgotten"
        );
        relay.forget(&material.digest());
        for _ in 0..MAX_BACKGROUND_INGESTS {
            relay.end_ingest();
        }

        ingest_relayed_org_revocations(&node, &relay_frame(&[material])).await;
        let store = node.org_revocation_store().expect("store");
        assert!(
            wait_until_at_least(
                || u64::from(
                    store
                        .latest_issued_at(
                            &org_b.org_id(),
                            crate::adapter::net::behavior::org::current_timestamp()
                        )
                        .is_some()
                ),
                1
            )
            .await,
            "with a slot free the relay lands in the background"
        );
    }
}

/// Live two-node witnesses for CODE_REVIEW_2026_10_28 (AIB-4, AIB-5).
#[cfg(test)]
mod live_pair_review_tests {
    use super::*;
    use crate::adapter::net::{EntityKeypair, MeshNodeConfig};
    use std::time::Duration;

    async fn node() -> Arc<MeshNode> {
        let cfg = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x5Au8; 32])
            .with_heartbeat_interval(Duration::from_millis(200))
            .with_session_timeout(Duration::from_secs(10))
            .with_handshake(3, Duration::from_secs(2));
        Arc::new(
            MeshNode::new(EntityKeypair::generate(), cfg)
                .await
                .expect("MeshNode::new"),
        )
    }

    struct Echo;
    #[async_trait::async_trait]
    impl RpcHandler for Echo {
        async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
            Ok(RpcResponsePayload {
                status: RpcStatus::Ok,
                headers: vec![],
                body: ctx.payload.body.clone(),
            })
        }
    }

    /// Two started nodes with a direct session: `(caller, server)`.
    async fn connected_pair() -> (Arc<MeshNode>, Arc<MeshNode>) {
        let caller = node().await;
        let server = node().await;
        let caller_id = caller.node_id();
        let s_pub = *server.public_key();
        let s_addr = server.local_addr();
        let s = Arc::clone(&server);
        let accept = tokio::spawn(async move { s.accept(caller_id).await });
        caller
            .connect(s_addr, &s_pub, server.node_id())
            .await
            .expect("connect");
        accept.await.expect("accept task").expect("accept");
        caller.start();
        server.start();
        (caller, server)
    }

    /// A streamed reply that rides the ROSTER path (the caller never
    /// announced, so the server holds no pinned direct route to it) must
    /// survive backpressure like a direct one. The caller stops reading
    /// for a second with 64 chunks of credit out; at 4 KiB each that is
    /// four times the 64 KiB transport window, so the reply stream's
    /// window fills and the server's chunk publish meets backpressure. The roster fan-out
    /// wrapped the per-peer "backpressured" error as "all N peers failed
    /// (first: ...)", which the chunk retry did not recognise: the chunk
    /// was given up at once — a silent gap before AIB-3, a `PumpFailed`
    /// call after (the Python `test_send_wait_delivers_every_chunk_in_order`
    /// failure on Linux CI).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_roster_routed_stream_survives_backpressure() {
        let (caller, server) = connected_pair().await;
        const N: u32 = 3000;
        struct Producer;
        #[async_trait::async_trait]
        impl RpcStreamingHandler for Producer {
            async fn call(
                &self,
                _ctx: RpcContext,
                sink: crate::adapter::net::cortex::RpcResponseSink,
            ) -> Result<(), RpcHandlerError> {
                for i in 0..N {
                    let mut chunk = vec![0u8; 1024];
                    chunk[..4].copy_from_slice(&i.to_be_bytes());
                    sink.send_wait(chunk)
                        .await
                        .map_err(|_| RpcHandlerError::Internal("call gone".into()))?;
                }
                Ok(())
            }
        }
        let _serve = server
            .serve_rpc_streaming("bp", Arc::new(Producer))
            .expect("serve");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut stream = caller
            .call_streaming(
                server.node_id(),
                "bp",
                Bytes::from_static(b"go"),
                CallOptions {
                    stream_window_initial: Some(64),
                    ..Default::default()
                },
            )
            .await
            .expect("call_streaming");
        let mut got = Vec::with_capacity(N as usize);
        let collect = async {
            use futures::StreamExt;
            while let Some(item) = stream.next().await {
                let chunk = item.expect("no chunk may be given up under backpressure");
                got.push(u32::from_be_bytes(chunk[..4].try_into().unwrap()));
                if got.len() % 200 == 0 {
                    // A consumer that stalls now and then, as a loaded
                    // Python caller does.
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(60), collect)
            .await
            .expect("the stream completes");
        assert_eq!(got, (0..N).collect::<Vec<_>>(), "every chunk, in order");
    }

    /// AIB-4 (CODE_REVIEW_2026_10_28): a reliable reply's retransmits are
    /// sent to the session's own address (`wire_route`), so its FIRST copy
    /// must go there too. The publish path used to send the first copy to
    /// the routing table's next hop instead: with a stale entry there, the
    /// reply only arrived because the retransmit took the other path — and
    /// had the two been the other way round, it never would have.
    #[tokio::test]
    async fn a_reply_goes_first_where_its_retransmits_go() {
        let (caller, server) = connected_pair().await;
        let (caller_id, server_id) = (caller.node_id(), server.node_id());
        let _serve = server.serve_rpc("echo", Arc::new(Echo)).expect("serve");

        // A stale ordinary route on the server for the caller, pointing
        // at an address nothing listens on.
        let bogus: crate::adapter::net::PeerAddr = "127.0.0.1:9"
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .into();
        let table = server.router().routing_table();
        table.remove_destination_all_candidates(caller_id);
        table.add_route_with_metric(caller_id, bogus, 0);
        assert_eq!(table.lookup(caller_id), Some(bogus));

        let stats = server.control_plane_stats();
        let before = stats.retransmit_packets_sent.load(Ordering::SeqCst);
        let reply = tokio::time::timeout(
            Duration::from_secs(15),
            caller.call(
                server_id,
                "echo",
                Bytes::from_static(b"ping"),
                CallOptions::default(),
            ),
        )
        .await
        .expect("the call finishes")
        .expect("the call succeeds");
        assert_eq!(reply.body.as_ref(), b"ping");
        assert_eq!(
            stats.retransmit_packets_sent.load(Ordering::SeqCst),
            before,
            "the reply needed a retransmit: its first copy did not go where its retransmits go",
        );
    }

    /// AIB-5 (CODE_REVIEW_2026_10_28): a session REPLACEMENT that lands
    /// while a first call is subscribing to the reply channel trips the
    /// fence, exactly as a failure does. The peer is still reachable, so
    /// the call must subscribe again and succeed, not fail `NoRoute`.
    #[tokio::test]
    async fn a_rotation_mid_subscribe_does_not_fail_the_call() {
        let (caller, server) = connected_pair().await;
        let (caller_id, server_id) = (caller.node_id(), server.node_id());
        let _serve = server.serve_rpc("echo", Arc::new(Echo)).expect("serve");

        // The replacement lands after the subscribe succeeded and before
        // the cache insert — the window the fence guards.
        let fired = Arc::new(AtomicBool::new(false));
        let (c, f) = (Arc::clone(&caller), Arc::clone(&fired));
        reply_subscribe_seam::arm(caller_id, move || {
            c.simulate_session_replaced_for_test(server_id);
            f.store(true, Ordering::SeqCst);
        });

        let reply = tokio::time::timeout(
            Duration::from_secs(15),
            caller.call(
                server_id,
                "echo",
                Bytes::from_static(b"ping"),
                CallOptions::default(),
            ),
        )
        .await
        .expect("the call finishes")
        .expect("a rotation of a reachable peer must not fail the call");
        assert!(fired.load(Ordering::SeqCst), "the seam never ran");
        assert_eq!(reply.body.as_ref(), b"ping");
    }
}

/// SEL-01: nRPC's proximity lookups use the graph's own key.
#[cfg(test)]
mod proximity_key_tests {
    use super::*;
    use crate::adapter::net::behavior::proximity::EnhancedPingwave;
    use crate::adapter::net::behavior::HealthStatus;
    use crate::adapter::net::{EntityKeypair, MeshNodeConfig, PeerAddr};
    use std::net::SocketAddr;

    /// Seed the proximity graph the way the mesh does (keyed by graph
    /// id), with a pingwave `age_us` old, so its latency estimate is
    /// about that.
    fn seed(node: &MeshNode, node_id: u64, age_us: u64) {
        let now_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        let mut pw = EnhancedPingwave::new(MeshNode::proximity_key(node_id), 1, 4)
            .with_load(0, HealthStatus::Healthy);
        pw.origin_timestamp_us = now_us - age_us;
        node.proximity_graph()
            .on_pingwave(pw, PeerAddr::Udp("10.5.5.5:9000".parse().unwrap()));
    }

    /// The graph is keyed by `node_id_to_graph_id`, and the lookups used
    /// the Ed25519 entity id, so `LowestLatency` never found a measured
    /// candidate and fell back to the smallest id.
    #[tokio::test]
    async fn lowest_latency_reads_the_measured_proximity_entries() {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let node = MeshNode::new(
            EntityKeypair::generate(),
            MeshNodeConfig::new(addr, [7u8; 32]),
        )
        .await
        .expect("MeshNode::new");
        let (slow, fast) = (0x10u64, 0x20u64);
        seed(&node, slow, 50_000);
        seed(&node, fast, 1_000);
        assert!(
            node.proximity_graph()
                .get_node(&MeshNode::proximity_key(fast))
                .is_some(),
            "the graph holds the seeded entry under its graph id"
        );
        assert_eq!(
            node.select_target(&[slow, fast], &RoutingPolicy::LowestLatency),
            fast,
            "the measurably nearer candidate wins, not the smallest id"
        );
    }

    /// The no-data fallback, pinned without a network. With no measured
    /// candidate `LowestLatency` picks the first one (the smallest id, as
    /// `routable_service_candidates` sorts them), every time; a measured
    /// candidate then beats the unmeasured ones wherever it sorts.
    ///
    /// The integration suite used to pin this over real sessions and could
    /// not: a directly connected peer always has a proximity entry
    /// (`connect` / `accept` seed one, heartbeats refresh it), so once
    /// SEL-01 made the lookups find those entries its "no proximity data"
    /// premise was false, and it failed whenever a heartbeat reordered two
    /// loopback estimates mid-loop.
    #[tokio::test]
    async fn lowest_latency_without_measurements_falls_back_to_the_first_candidate() {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let node = MeshNode::new(
            EntityKeypair::generate(),
            MeshNodeConfig::new(addr, [7u8; 32]),
        )
        .await
        .expect("MeshNode::new");
        let candidates = [0x10u64, 0x20, 0x30];
        for &id in &candidates {
            assert!(
                node.proximity_graph()
                    .get_node(&MeshNode::proximity_key(id))
                    .is_none(),
                "the premise: no candidate is measured",
            );
        }
        for _ in 0..20 {
            assert_eq!(
                node.select_target(&candidates, &RoutingPolicy::LowestLatency),
                candidates[0],
                "with nothing measured, every call falls back to the first candidate",
            );
        }
        seed(&node, candidates[2], 1_000);
        assert_eq!(
            node.select_target(&candidates, &RoutingPolicy::LowestLatency),
            candidates[2],
            "a measured candidate beats unmeasured ones even when it sorts last",
        );
    }
}
