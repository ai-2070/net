//! Node bindings for nRPC — Phase B1 (raw-bytes surface).
//!
//! Exposes [`MeshRpc`], an envelope around a live `NetMesh` that
//! provides the nRPC operations:
//!
//! - [`MeshRpc::serve`] — register a handler `(Buffer) =>
//!   Promise<Buffer>` on a service name.
//! - [`MeshRpc::call`] — direct-addressed call against a known
//!   target node id.
//! - [`MeshRpc::call_service`] — service-discovery call (uses the
//!   underlying capability index + routing policy).
//! - [`MeshRpc::call_streaming`] — open a streaming response call
//!   that yields chunks via [`RpcStream::next`] until EOF.
//!
//! Typed serde wrappers + retry/hedge/breaker are deferred to
//! Phase B2; this file is the load-bearing handler-bridging
//! validation that all later phases build on.
//!
//! ## Handler bridging
//!
//! Each `serveRpc` registration installs a [`ThreadsafeFunction`]
//! that crosses the napi boundary. When a request lands, the
//! Rust-side [`NodeRpcHandler::call`] invokes the TSFN with the
//! raw request body and a callback that pushes the JS result
//! (a `Promise<Buffer>`) into a `tokio::sync::oneshot`. The
//! handler task awaits the oneshot, then awaits the JS promise
//! (napi-rs's `Promise<T>` implements `Future`), and surfaces
//! the resolved buffer as the response payload.
//!
//! Errors get mapped to a stable `nrpc:` prefix string per the
//! NRPC_BINDINGS_PLAN.md — the JS-side wrapper layer matches on
//! the prefix to re-throw typed errors.

use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{
    ThreadsafeFunction, ThreadsafeFunctionCallMode, UnknownReturnValue,
};
use napi_derive::napi;

use ::net::adapter::net::behavior::service_descriptor::{
    AnnouncedService as InnerAnnouncedService, ServiceDescriptor as InnerServiceDescriptor,
};
use ::net::adapter::net::behavior::service_validation::{
    Checks as InnerChecks, Direction as InnerDirection, ServiceValidator as InnerServiceValidator,
    Side as InnerSide,
};
use ::net::adapter::net::cortex::rpc_validation::{ValidatingHandler, ValidatingStreamingHandler};
use ::net::adapter::net::cortex::{
    RequestStream as InnerRequestStream, RpcCallEvent as InnerRpcCallEvent,
    RpcCallStatus as InnerRpcCallStatus, RpcClientStreamingHandler, RpcContext,
    RpcDirection as InnerRpcDirection, RpcDuplexHandler, RpcHandler, RpcHandlerError, RpcObserver,
    RpcResponsePayload, RpcResponseSink as InnerRpcResponseSink, RpcStatus, RpcStreamingContext,
    RpcStreamingHandler,
};
use ::net::adapter::net::mesh_rpc::{
    CallOptions as InnerCallOptions, ClientStreamCallRaw as InnerClientStreamCallRaw,
    DuplexCallRaw as InnerDuplexCallRaw, DuplexSink as InnerDuplexSink,
    DuplexStream as InnerDuplexStream, RoutingPolicy as InnerRoutingPolicy,
    RpcError as InnerRpcError, RpcStream as InnerRpcStream, ServeHandle as InnerServeHandle,
};
use ::net::adapter::net::mesh_rpc_metrics::{
    RpcMetricsSnapshot as InnerRpcMetricsSnapshot, ServiceMetrics as InnerServiceMetrics,
};
use ::net::adapter::net::MeshNode;
use ::net::adapter::net::ServiceDescription as InnerServiceDescription;

// ============================================================================
// Stable error prefix — matches the convention in cortex.rs (cortex:,
// netdb:, redex:). The JS-side wrapper at @net-mesh/core/errors
// inspects this prefix to re-throw typed RpcError instances.
// ============================================================================

pub(crate) const ERR_NRPC_PREFIX: &str = "nrpc:";

#[inline]
fn nrpc_err(kind: &str, detail: impl std::fmt::Display) -> Error {
    Error::from_reason(format!("{ERR_NRPC_PREFIX}{kind}: {detail}"))
}

/// Map an inner [`InnerRpcError`] to a napi `Error` with the stable
/// `nrpc:` prefix discriminator. The JS wrapper layer matches on
/// the kind segment (`no_route`, `timeout`, `server_error`,
/// `transport`, `codec_encode`, `codec_decode`) to throw the
/// appropriate typed error class.
///
/// An error whose handler already ran also carries a `cause` with the message
/// [`HANDLER_RAN_CAUSE`]: the one place for it on a thrown error that leaves
/// the message and `code` as they are.
fn nrpc_err_from_inner(err: InnerRpcError) -> Error {
    let handler_ran = err.handler_ran();
    let mut error = nrpc_err_text(err);
    if handler_ran {
        error.set_cause(Error::from_reason(HANDLER_RAN_CAUSE));
    }
    error
}

/// What `handlerRan` in `errors.ts` looks for on a raw error's `cause`.
const HANDLER_RAN_CAUSE: &str = "nrpc-handler-ran";

fn nrpc_err_text(err: InnerRpcError) -> Error {
    match err {
        InnerRpcError::NoRoute { target, reason } => {
            nrpc_err("no_route", format!("target=0x{target:x} reason={reason}"))
        }
        InnerRpcError::Timeout { elapsed_ms } => {
            nrpc_err("timeout", format!("elapsed_ms={elapsed_ms}"))
        }
        InnerRpcError::ServerError {
            status, message, ..
        } => nrpc_err(
            "server_error",
            format!("status=0x{status:04x} message={message}"),
        ),
        InnerRpcError::Transport(e) => nrpc_err("transport", e.to_string()),
        InnerRpcError::Codec { direction, message } => {
            let dir_str = match direction {
                ::net::adapter::net::mesh_rpc::CodecDirection::Encode => "codec_encode",
                ::net::adapter::net::mesh_rpc::CodecDirection::Decode => "codec_decode",
            };
            nrpc_err(dir_str, message)
        }
        InnerRpcError::CapabilityDenied { target, capability } => nrpc_err(
            "capability_denied",
            format!("target=0x{target:x} capability={capability}"),
        ),
        InnerRpcError::Cancelled => nrpc_err("cancelled", "call cancelled by caller"),
    }
}

/// Map an inner [`InnerRpcError`] to a napi `Error` carrying the **org**
/// wire vocabulary — the error path for handles opened by the org verbs
/// (`OrgClient.callStreamingBytes` etc., §4.4).
///
/// See [`org_sdk_error`] for the classification itself, split out so a
/// cargo unit test can witness it (a napi `Error` cannot be constructed
/// off the Node thread). Local binding-usage refusals (`nrpc:stream_closed`)
/// are not call outcomes and keep the `nrpc:` usage vocabulary even on an
/// org handle.
pub(crate) fn org_err_from_inner(err: InnerRpcError) -> Error {
    Error::from_reason(org_sdk_error(err).to_wire())
}

/// The classification behind [`org_err_from_inner`], in the ONE
/// `OrgSdkError::to_wire()` vocabulary so the strings an org handle throws
/// are exactly what `classifyOrgError` and
/// `tests/cross_lang_org/error_vectors.json` pin.
///
/// The `*_bytes_deadline` seams return the EXISTING raw handles ("no new
/// stream wrapper per binding"), so a midstream error VALUE lands here
/// rather than in the facade's `map_rpc_error`. This mirrors that mapping
/// EXACTLY (NODE-2): an admission denial is status `0x0009` carrying the
/// single coarse reason byte as its body — and a `0x0009` frame is an
/// admission denial in EVERY body shape. An undecodable, missing, or
/// unknown coarse byte falls back to the least-informative `Denied` bucket,
/// never an error about an error and never `rpc:server_error`, so
/// `instanceof OrgAdmissionDeniedError` cannot silently miss a denial.
pub(crate) fn org_sdk_error(err: InnerRpcError) -> net_sdk::org::OrgSdkError {
    /// The wire status a provider's admission denial carries (OA2-E2) —
    /// the same value the facade's private constant names.
    const RPC_STATUS_ADMISSION_DENIED: u16 = 0x0009;
    use net_sdk::org::types::CoarseAdmissionReason;
    use net_sdk::org::OrgSdkError;

    match &err {
        InnerRpcError::ServerError {
            status, message, ..
        } if *status == RPC_STATUS_ADMISSION_DENIED => {
            // The reason rides as a one-byte body, recovered from the
            // rendered `message` exactly the way the facade's
            // `admission_reason_of` recovers it.
            let mut chars = message.chars();
            let coarse = match (chars.next(), chars.next()) {
                (Some(c), None) => u8::try_from(u32::from(c))
                    .ok()
                    .and_then(CoarseAdmissionReason::from_wire),
                _ => None,
            };
            // NODE-2 — mirror the facade's `unwrap_or(Denied)` fallback:
            // the caller still learns it was denied (and a provider that
            // learns a new coarse bucket cannot make old callers
            // misreport the outcome).
            OrgSdkError::AdmissionDenied(coarse.unwrap_or(CoarseAdmissionReason::Denied))
        }
        _ => OrgSdkError::Rpc(err),
    }
}

/// The one error-rendering seam for the caller-side handle classes: org
/// handles render the `org:` vocabulary, everything else the `nrpc:` one.
#[inline]
fn call_err(org_errors: bool, err: InnerRpcError) -> Error {
    if org_errors {
        org_err_from_inner(err)
    } else {
        nrpc_err_from_inner(err)
    }
}

// ============================================================================
// Cancellation surface.
//
// AbortSignal-friendly cancel-token pass-through (v3 / C-A1).
//
// JS users mint a `cancelToken: bigint` via
// `MeshRpc.reserveCancelToken()`, pass it on the call's options,
// then call `MeshRpc.cancelCall(token)` from a parallel context
// (e.g. an AbortSignal listener). Both methods delegate to the
// SDK's `MeshNode::reserve_cancel_token` / `MeshNode::cancel`
// primitives (v3 / C-S1) — the napi binding no longer owns a
// local cancel registry. The CallOptions::cancel_token is
// populated into the inner SDK CallOptions and the substrate
// handles abort + CANCEL emission uniformly across every call
// shape (unary, streaming-response, client-streaming, duplex).
// ============================================================================

// ============================================================================
// CallOptions — JS object surface.
//
// Subset of the inner CallOptions struct that's safe and useful to
// expose at B1. Routing policy / trace context land in B2 once the
// typed wrappers are wired.
// ============================================================================

/// Per-call options. All fields are optional; defaults match the
/// inner [`InnerCallOptions::default()`].
#[napi(object)]
#[derive(Default)]
pub struct CallOptions {
    /// Hard deadline, in milliseconds from now. The call's future
    /// races a `tokio::time::sleep`; whichever fires first wins.
    /// On timeout the caller emits CANCEL to the server so the
    /// in-flight handler observes its `ctx.cancellation` token.
    /// `0` (or omitted) means no deadline, as in the Go / C ABI.
    pub deadline_ms: Option<u32>,
    /// Streaming-only: initial credit window for per-streaming-
    /// response flow control. `Some(n)` means "the server pump
    /// awaits one credit per emitted chunk; refill via
    /// `RpcStream::grant`." `None` (the default) → 64 chunks.
    /// Ignored by non-streaming `call` / `callService`.
    pub stream_window_initial: Option<u32>,
    /// Client-streaming / duplex only: initial credit window for
    /// per-call request-direction flow control. Mirror of
    /// [`stream_window_initial`] for the upload direction. The
    /// SDK's `ClientStreamCallTyped::send` / `DuplexCallTyped::send`
    /// gate on credit when this is set. Server refills via
    /// `REQUEST_GRANT` after each consumed chunk. `None`
    /// (the default) → unbounded.
    pub request_window_initial: Option<u32>,
    /// Caller-side cancel token for AbortSignal integration. Mint
    /// via `MeshRpc.reserveCancelToken()`, pass here, then call
    /// `MeshRpc.cancelCall(token)` from your AbortSignal listener
    /// (or any other cancel trigger) to abort the in-flight call.
    /// On cancel the call rejects with `nrpc:cancelled:` so user
    /// code can match via `classifyError`. Defaults to no cancel
    /// surface (cheaper fast path; no tokio spawn / registry
    /// overhead).
    pub cancel_token: Option<BigInt>,
    /// Caller-supplied request headers, appended to the wire
    /// `RpcRequestPayload.headers` after any auto-generated
    /// headers (trace, stream-window). Used for application-level
    /// metadata the server needs at dispatch-time — most notably
    /// the `net-where` predicate header for Phase 9b
    /// predicate-pushdown filtering.
    ///
    /// JS callers pass `[{ name: "net-where", value: Buffer.from(jsonBytes) }, ...]`.
    /// `undefined` (default) → no extra headers.
    pub request_headers: Option<Vec<RpcRequestHeader>>,
}

/// A single `(name, value)` request-header entry. Names follow the
/// lowercase `cyberdeck-*` / `nrpc-*` convention; the substrate
/// doesn't validate names beyond the `MAX_RPC_HEADER_NAME_LEN` cap.
#[napi(object)]
pub struct RpcRequestHeader {
    /// Header name (e.g. `net-where`).
    pub name: String,
    /// Header value bytes. For text-like headers (predicates,
    /// trace-context), the contents are UTF-8 strings encoded as
    /// `Buffer.from(str)`.
    pub value: Buffer,
}

impl CallOptions {
    /// Convert the user-facing options into the inner SDK
    /// `CallOptions`. With v3 / C-A1 the `cancel_token` rides on
    /// the inner options uniformly across every call shape; the
    /// previous `split` shim that pulled the token out for a
    /// binding-side wrapper is gone now that the SDK owns the
    /// primitive.
    ///
    /// `None` / `Some(0)` cancel-token → the SDK observes the
    /// "no token" sentinel and does no registry work.
    fn into_inner(self) -> Result<InnerCallOptions> {
        let mut opts = InnerCallOptions::default();
        // `0` means "no deadline", as in the Go / C ABI. It used to become
        // `Instant::now()` — a call that failed instantly, which no caller
        // means (SDK audit 2026-10-11).
        if let Some(ms) = self.deadline_ms.filter(|&ms| ms > 0) {
            opts.deadline = Some(Instant::now() + Duration::from_millis(ms as u64));
        }
        opts.stream_window_initial = self.stream_window_initial;
        opts.request_window_initial = self.request_window_initial;
        opts.routing_policy = InnerRoutingPolicy::default();
        if let Some(headers) = self.request_headers {
            opts.request_headers = headers
                .into_iter()
                .map(|h| (h.name, h.value.to_vec()))
                .collect();
        }
        // A malformed token REJECTS the call. It used to be discarded,
        // leaving the call uncancellable while the caller believed its
        // AbortSignal was wired (SDK audit 2026-10-11).
        let token = self
            .cancel_token
            .map(crate::common::bigint_u64)
            .transpose()
            .map_err(|e| Error::from_reason(format!("nrpc:invalid_cancel_token: {e}")))?;
        opts.cancel_token = token.filter(|t| *t != 0);
        Ok(opts)
    }
}

// ============================================================================
// Handler bridging.
//
// `NodeRpcHandler` adapts a TSFN-wrapped JS function to the
// `RpcHandler` async trait the SDK requires. The TSFN's return
// type is `Promise<Buffer>` so the JS-side handler can be either:
//
//   - `async (req: Buffer) => Buffer`      // most common
//   - `(req: Buffer) => Promise<Buffer>`   // explicit
//
// Synchronous JS handlers can wrap their result in
// `Promise.resolve(buf)` (or just declare them `async` — the
// engine handles it).
// ============================================================================

/// Default cap on JS handler latency. Bounds re-entrant deadlocks
/// (handler reaches back into Node and trips the main thread)
/// and Node main-thread starvation; without the cap a wedged JS
/// handler holds the in-flight slot indefinitely. 60s matches the
/// existing `compute` binding's `DEFAULT_CALLBACK_TIMEOUT_MS`.
const DEFAULT_HANDLER_TIMEOUT: Duration = Duration::from_secs(60);

/// Stable `nrpc:app_error:` error-message prefix the JS-side
/// `serve` wrapper uses to signal "I want a typed Application
/// status code surfaced to the caller, not a generic Internal."
/// JS handlers throw `new Error("nrpc:app_error:0x8000:<json
/// body>")` and this side maps it to
/// `RpcHandlerError::Application { code, message }`. Mirrors
/// the Python binding's `RpcAppError(code, body)` mechanism.
const JS_APP_ERROR_PREFIX: &str = "nrpc:app_error:";

/// Snapshot a JS `Buffer`'s bytes into an independent `Bytes`
/// (NCALL-01).
///
/// The copy is load-bearing. A napi `Buffer` taken from JS is NOT an
/// immutable `Arc<Vec<u8>>`: it is a reference to the JS object plus a
/// raw pointer into its live backing store, which JS may rewrite at any
/// time without synchronization (napi's own `Send`/`Sync` impls for it
/// say as much). Every caller hands the result to a queue that outlives
/// the JS call — the response sink's per-call chunk queue (`send` /
/// `sendWait` return once the chunk is ADMITTED, and the chunk may wait
/// for stream credit long after), and the upload paths' credit wait —
/// so aliasing the Buffer (`Bytes::from_owner`, as this once did) put
/// whatever the caller later wrote into the reused Buffer on the wire,
/// and let a native read race a JS write. Compute outputs copy for the
/// same reason (`compute.rs`).
///
/// Callers MUST run this on the JS thread, before the call returns to
/// JS: a copy taken inside a spawned future would itself race a
/// mutation made after the Promise was handed back. That is why the
/// async `send` / `sendWait` methods below are synchronous napi
/// functions that copy first and only then `spawn_future`.
fn copy_js_bytes(buf: &[u8]) -> Bytes {
    Bytes::copy_from_slice(buf)
}

/// Parse a JS-thrown `nrpc:app_error:0x<code>:<body>` message
/// into the (code, body) pair the SDK expects for
/// `RpcHandlerError::Application`. Returns `None` if the prefix
/// is absent or the format is malformed (caller falls through to
/// the generic Internal mapping). Format chosen to be
/// human-readable + grep-friendly; Python's pyo3 path uses an
/// exception class instead because raising a typed exception is
/// the natural pattern there.
fn parse_js_app_error(message: &str) -> Option<(u16, String)> {
    let rest = message.strip_prefix(JS_APP_ERROR_PREFIX)?;
    let (code_str, body) = rest.split_once(':')?;
    let code_hex = code_str
        .strip_prefix("0x")
        .or(code_str.strip_prefix("0X"))?;
    let code = u16::from_str_radix(code_hex, 16).ok()?;
    Some((code, body.to_string()))
}

/// The same parse, applied to the one field that carries the JS
/// message.
///
/// Every caller used to stringify the error first. `napi::Error`'s
/// `Display` is `"{status:?}, {reason}"`, so the rendered string
/// begins `"GenericFailure, nrpc:app_error:…"` and the prefix match
/// never fired — EVERY typed application status thrown by a Node serve
/// handler silently degraded to `Internal`, including the
/// decode-failure `0x8000` that `TypedMeshRpc.serve` documents. The
/// unit tests could not see it: they call `parse_js_app_error` on a
/// hand-written string, never on a real `napi::Error`.
fn js_app_error(error: &napi::Error) -> Option<(u16, String)> {
    parse_js_app_error(&error.reason)
}

/// Map a handler that threw before returning its Promise.
///
/// A handler that validates its input before doing any async work
/// throws synchronously, and that is the most likely place for a typed
/// refusal (`appError(code, body)`) to come from. The Promise-rejection
/// paths always classified the marker; the synchronous paths of the
/// three streaming bridges did not, so the same `appError` thrown one
/// line earlier reached the caller as `Internal` (NCALL-02). Every
/// bridge's synchronous branch now goes through here.
fn synchronous_throw(handler: &str, error: &napi::Error) -> RpcHandlerError {
    match js_app_error(error) {
        Some((code, body)) => RpcHandlerError::Application {
            code,
            message: body,
        },
        None => RpcHandlerError::Internal(format!("{handler} threw synchronously: {error}")),
    }
}

type RpcHandlerTsfn = ThreadsafeFunction<Buffer, Promise<Buffer>, Buffer, napi::Status, false>;

struct NodeRpcHandler {
    tsfn: RpcHandlerTsfn,
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcHandler for NodeRpcHandler {
    async fn call(
        &self,
        ctx: RpcContext,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        // 1. Cross the napi boundary: hand the request body to JS.
        //    The TSFN call is non-blocking — napi-rs queues the JS
        //    invocation and fires our callback when it returns.
        //    Note: `Result` inside `napi::bindgen_prelude::*`
        //    aliases to napi's `Result<T, napi::Status>`; the
        //    trait method must use `std::result::Result` so the
        //    error type stays `RpcHandlerError`.
        let req_buf = Buffer::from(ctx.payload.body.to_vec());
        let (tx, rx) = tokio::sync::oneshot::channel::<napi::Result<Promise<Buffer>>>();
        let status = self.tsfn.call_with_return_value(
            req_buf,
            ThreadsafeFunctionCallMode::NonBlocking,
            move |ret: napi::Result<Promise<Buffer>>, _env| {
                // Receiver dropped means the handler task was
                // cancelled before the JS callback fired — silently
                // discard so napi-rs doesn't escalate to a fatal
                // process exit.
                let _ = tx.send(ret);
                napi::Result::Ok(())
            },
        );
        if status != napi::Status::Ok {
            return Err(RpcHandlerError::Internal(format!(
                "TSFN enqueue failed: {status:?}"
            )));
        }

        // 2. Wait for JS to invoke the handler and return a Promise.
        //    ONE deadline spans this stage AND the promise below, as in
        //    the streaming / duplex / org bridges: an `async` handler
        //    returns its Promise immediately, so a timeout on this stage
        //    alone never bounded anything, and a never-settling handler
        //    held its task and in-flight slot forever (SDK audit
        //    2026-10-11).
        let deadline = crate::common::deadline_after(self.timeout);
        let promise = match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(Ok(p))) => p,
            Ok(Ok(Err(e))) => return Err(synchronous_throw("JS handler", &e)),
            Ok(Err(_)) => {
                return Err(RpcHandlerError::Internal(
                    "JS callback channel disconnected before handler responded".into(),
                ))
            }
            Err(_) => {
                return Err(RpcHandlerError::Internal(format!(
                    "JS handler did not respond within {} ms",
                    self.timeout.as_millis()
                )))
            }
        };

        // 3. Await the JS-returned promise under the SAME deadline.
        //    napi-rs's Promise<T> is `Send + 'static` and implements
        //    Future via an internal "promise resolved" callback that
        //    completes a oneshot — no main-thread polling required.
        let settled = match tokio::time::timeout_at(deadline, promise).await {
            Ok(settled) => settled,
            Err(_) => {
                return Err(RpcHandlerError::Internal(format!(
                    "JS handler promise did not settle within {} ms",
                    self.timeout.as_millis()
                )))
            }
        };
        let resp_buf = match settled {
            Ok(buf) => buf,
            Err(e) => {
                // Inspect the rejection message — a JS handler that
                // wants to signal a typed application status throws
                // `new Error("nrpc:app_error:0x8000:<body>")`. Map
                // that to RpcHandlerError::Application so the fold
                // emits RpcResponsePayload { status: Application(_),
                // body }; otherwise fall through to the generic
                // Internal mapping. Mirrors the Python binding's
                // RpcAppError pathway.
                if let Some((code, body)) = js_app_error(&e) {
                    return Err(RpcHandlerError::Application {
                        code,
                        message: body,
                    });
                }
                return Err(RpcHandlerError::Internal(
                    crate::js_promise::failure_reason("JS handler", &e, |e| {
                        format!("JS handler promise rejected: {e}")
                    }),
                ));
            }
        };

        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: resp_buf.to_vec().into(),
        })
    }
}

// ============================================================================
// Observer + metrics POD shapes (S2-A1).
//
// The JS surface mirrors the substrate's `RpcCallEvent` and
// `RpcMetricsSnapshot` types — the only encoding choices are:
//   - u64 fields → `BigInt` (per the binding convention in
//     aggregator.rs)
//   - `RpcCallStatus` tagged union → flattened to
//     `statusKind: "ok"|"error"|"timeout"|"canceled"` plus an
//     optional `statusMessage` (populated only when statusKind ==
//     "error"). napi-rs's `#[napi(object)]` POD layer doesn't
//     support tagged unions natively; this string-discriminant
//     shape is the same pattern the cortex error mapping uses
//     for its `nrpc:<kind>:<msg>` prefix.
//   - `RpcDirection` enum → flattened to `direction:
//     "outbound"|"inbound"` for the same reason.
// ============================================================================

/// Single observed RPC call boundary. Surfaced to the observer
/// callback installed via [`MeshRpc::set_observer`].
#[napi(object)]
pub struct RpcCallEventJs {
    /// 64-bit node id of the calling node. Equal to the local
    /// node id on outbound events.
    pub caller: BigInt,
    /// 64-bit node id of the responding node.
    pub callee: BigInt,
    /// Service / method name.
    pub method: String,
    /// Elapsed time in milliseconds.
    pub latency_ms: u32,
    /// `"ok"` | `"error"` | `"timeout"` | `"canceled"`. The JS
    /// side should match on this discriminant before reading
    /// `statusMessage`.
    pub status_kind: String,
    /// Populated only when `statusKind === "error"`. Carries an
    /// operator-readable diagnostic from the substrate.
    pub status_message: Option<String>,
    /// Wire payload size of the request body (0 when not
    /// available).
    pub request_bytes: u32,
    /// Wire payload size of the response body (0 when not
    /// available).
    pub response_bytes: u32,
    /// `"outbound"` (this node initiated) or `"inbound"` (this
    /// node received). v1 only emits `"outbound"`.
    pub direction: String,
    /// Unix-ms timestamp captured at fire time (best-effort; 0
    /// on a pre-1970 clock).
    pub ts_unix_ms: BigInt,
}

impl From<&InnerRpcCallEvent> for RpcCallEventJs {
    fn from(evt: &InnerRpcCallEvent) -> Self {
        let (status_kind, status_message) = match &evt.status {
            InnerRpcCallStatus::Ok => ("ok", None),
            InnerRpcCallStatus::Error(msg) => ("error", Some(msg.clone())),
            InnerRpcCallStatus::Timeout => ("timeout", None),
            InnerRpcCallStatus::Canceled => ("canceled", None),
        };
        let direction = match evt.direction {
            InnerRpcDirection::Outbound => "outbound",
            InnerRpcDirection::Inbound => "inbound",
        };
        Self {
            caller: BigInt::from(evt.caller),
            callee: BigInt::from(evt.callee),
            method: evt.method.clone(),
            latency_ms: evt.latency_ms,
            status_kind: status_kind.to_string(),
            status_message,
            request_bytes: evt.request_bytes,
            response_bytes: evt.response_bytes,
            direction: direction.to_string(),
            ts_unix_ms: BigInt::from(evt.ts_unix_ms),
        }
    }
}

/// Per-service caller- + server-side nRPC counters at a point
/// in time. Element of [`RpcMetricsSnapshotJs::services`].
#[napi(object)]
pub struct ServiceMetricsJs {
    pub service: String,
    // ---- caller-side ----
    pub calls_total: BigInt,
    pub errors_no_route: BigInt,
    pub errors_timeout: BigInt,
    pub errors_server: BigInt,
    pub errors_transport: BigInt,
    pub in_flight: i64,
    pub latency_sum_ns: BigInt,
    pub latency_count: BigInt,
    /// Cumulative bucket counts; index `i` corresponds to
    /// `DEFAULT_LATENCY_BUCKETS_SECS[i]` in the substrate. Last
    /// entry is the `+Inf` bucket.
    pub latency_buckets: Vec<BigInt>,
    // ---- server-side ----
    pub handler_invocations_total: BigInt,
    pub handler_panics_total: BigInt,
    pub handler_in_flight: i64,
    pub handler_duration_sum_ns: BigInt,
    pub handler_duration_count: BigInt,
    pub handler_duration_buckets: Vec<BigInt>,
    pub streaming_chunks_emitted_total: BigInt,
    pub streaming_chunks_dropped_total: BigInt,
    pub capability_denied_total: BigInt,
}

impl From<&InnerServiceMetrics> for ServiceMetricsJs {
    fn from(m: &InnerServiceMetrics) -> Self {
        Self {
            service: m.service.clone(),
            calls_total: BigInt::from(m.calls_total),
            errors_no_route: BigInt::from(m.errors_no_route),
            errors_timeout: BigInt::from(m.errors_timeout),
            errors_server: BigInt::from(m.errors_server),
            errors_transport: BigInt::from(m.errors_transport),
            in_flight: m.in_flight,
            latency_sum_ns: BigInt::from(m.latency_sum_ns),
            latency_count: BigInt::from(m.latency_count),
            latency_buckets: m
                .latency_buckets
                .iter()
                .copied()
                .map(BigInt::from)
                .collect(),
            handler_invocations_total: BigInt::from(m.handler_invocations_total),
            handler_panics_total: BigInt::from(m.handler_panics_total),
            handler_in_flight: m.handler_in_flight,
            handler_duration_sum_ns: BigInt::from(m.handler_duration_sum_ns),
            handler_duration_count: BigInt::from(m.handler_duration_count),
            handler_duration_buckets: m
                .handler_duration_buckets
                .iter()
                .copied()
                .map(BigInt::from)
                .collect(),
            streaming_chunks_emitted_total: BigInt::from(m.streaming_chunks_emitted_total),
            streaming_chunks_dropped_total: BigInt::from(m.streaming_chunks_dropped_total),
            capability_denied_total: BigInt::from(m.capability_denied_total),
        }
    }
}

/// Snapshot of the per-service nRPC metrics registry. Returned
/// by [`MeshRpc::metrics_snapshot`].
#[napi(object)]
pub struct RpcMetricsSnapshotJs {
    /// One entry per service that has been called at least once
    /// since the mesh was created. Sorted by service name.
    pub services: Vec<ServiceMetricsJs>,
    /// Cumulative count of observer events dropped because the
    /// observer's bounded buffer was full at the time the
    /// substrate dispatch path fired (v3 / O-A1). A non-zero,
    /// climbing value indicates the installed observer can't
    /// keep up with the dispatch rate — the operator should
    /// either lighten the per-event callback work or push events
    /// into their own queue and drain them off a dedicated thread.
    pub observer_dropped_total: BigInt,
}

impl RpcMetricsSnapshotJs {
    /// Build the napi snapshot. Combines the substrate's per-
    /// service registry with the shared observer drop counter
    /// owned at the substrate layer ([`::net::adapter::net::cortex::observer_dropped_total`]).
    fn build(snapshot: &InnerRpcMetricsSnapshot) -> Self {
        Self {
            services: snapshot
                .services
                .iter()
                .map(ServiceMetricsJs::from)
                .collect(),
            observer_dropped_total: BigInt::from(
                ::net::adapter::net::cortex::observer_dropped_total(),
            ),
        }
    }
}

// ----------------------------------------------------------------------
// Observer trampoline — delegates to the substrate's ObserverChannel
// (N4 consolidation of the prior NodeRpcObserver / PyRpcObserver /
// GoRpcObserver trampolines). This binding builds only the
// TSFN-dispatching closure; the bounded mpsc + drop counter live
// in `::net::adapter::net::cortex::ObserverChannel`.
// ----------------------------------------------------------------------

/// Most observer events queued for the JS thread. The substrate's bounded
/// `ObserverChannel` drained straight into an UNBOUNDED threadsafe function,
/// so its documented drop policy never fired and a wedged event loop grew
/// memory without bound (SDK audit 2026-10-11).
const OBSERVER_QUEUE: usize = 1024;

/// What an observer may return: anything. A native Promise is taken as
/// a napi [`Promise`] so its rejection is consumed (its conversion
/// chains a `catch`); every other value is ignored. Neither arm can fail
/// conversion, so an `Err` reaching the observer's return callback is a
/// JS throw (NCALL-03).
type ObserverReturn = Either<Promise<UnknownReturnValue>, UnknownReturnValue>;

type RpcObserverTsfn = ThreadsafeFunction<
    RpcCallEventJs,
    ObserverReturn,
    RpcCallEventJs,
    napi::Status,
    false,
    false,
    OBSERVER_QUEUE,
>;

// ============================================================================
// ServeHandle — RAII wrapper around the inner ServeHandle.
//
// The inner handle's Drop unregisters the inbound dispatcher and
// stops accepting new request dispatch (in-flight handlers
// continue to completion — see H8's fix). We wrap it in an
// `Arc<Mutex<Option<...>>>` so JS-side `close()` can drop it
// deterministically AND a subsequent V8 GC of the napi class
// (which calls our Rust Drop) is a no-op when already closed.
// ============================================================================

/// Handle returned by [`MeshRpc::serve`]. Calling `close()`
/// unregisters the service and stops accepting new request
/// dispatch — in-flight handlers continue to completion.
///
/// The service is owned by the node: it stays registered until
/// `close()` or the mesh's `shutdown()`, whether or not this handle
/// is kept referenced. (It used to stop whenever V8 finalized the
/// handle.)
#[napi]
pub struct ServeHandle {
    inner: Arc<Mutex<Option<InnerServeHandle>>>,
    /// The runtime registration ran on, carried forward.
    ///
    /// The bridge task `serve_rpc*` spawned must outlive the
    /// registration call and live until this handle closes, so the
    /// registration *owner* — not just the `MeshRpc` that happened
    /// to create it — names the runtime that task belongs to. JS
    /// can drop the `MeshRpc` and keep the `ServeHandle`; the
    /// association has to survive that.
    runtime: tokio::runtime::Handle,
    /// The node's hold on this registration (`keepalive`): the service
    /// lives until `close()` or the node's `shutdown()`, not until V8
    /// finalizes this wrapper.
    registration: crate::keepalive::Registration,
}

impl ServeHandle {
    fn registered(
        node: &Arc<MeshNode>,
        inner: InnerServeHandle,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        let inner = Arc::new(Mutex::new(Some(inner)));
        let registration = crate::keepalive::hold(node, &inner, Some(runtime.clone()));
        ServeHandle {
            inner,
            runtime,
            registration,
        }
    }
}

#[napi]
impl ServeHandle {
    /// Unregister the service. Idempotent — repeated calls are
    /// no-ops. After close, in-flight handlers continue to
    /// completion but no new requests will be dispatched.
    #[napi]
    pub fn close(&self) {
        // `close()` is sync and runs on the JS thread. Dropping the
        // inner handle tears down runtime-bound resources, so enter
        // the same runtime registration used rather than leaving the
        // drop to run with no reactor in context.
        let _enter = self.runtime.enter();
        // Recover from a poisoned mutex (a thread panicked while
        // holding it) — partial state is fine here, we just want
        // to drop the inner ServeHandle if it's still present.
        let taken = self.inner.lock().take();
        drop(taken);
        self.registration.forget();
    }

    /// `true` once `close()` has been called (or the mesh shut down).
    /// Useful for tests / diagnostics.
    #[napi]
    pub fn is_closed(&self) -> bool {
        let guard = self.inner.lock();
        guard.is_none()
    }
}

// ============================================================================
// Service descriptions (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 5).
// ============================================================================

/// What a service declares about itself. Every field is optional.
#[napi(object, js_name = "ServiceDescriptor")]
#[derive(Default)]
pub struct ServiceDescriptorJs {
    /// JSON Schema of the request body, as text.
    pub input_schema: Option<String>,
    /// JSON Schema of the response body, as text. For a streaming
    /// service it describes one item.
    pub output_schema: Option<String>,
    /// The codec the bodies travel in (`json`, `raw`, …).
    pub codec: Option<String>,
    /// A version of the service's contract, chosen by the provider.
    pub contract: Option<String>,
}

impl From<ServiceDescriptorJs> for InnerServiceDescriptor {
    fn from(js: ServiceDescriptorJs) -> Self {
        Self {
            input_schema: js.input_schema,
            output_schema: js.output_schema,
            codec: js.codec,
            contract: js.contract,
        }
    }
}

/// What a provider announced about one of its services. A claim: the
/// fields are as the provider sent them.
#[napi(object, js_name = "AnnouncedService")]
pub struct AnnouncedServiceJs {
    /// The request schema.
    pub input_schema: Option<String>,
    /// The response schema.
    pub output_schema: Option<String>,
    /// The codec name.
    pub codec: Option<String>,
    /// The contract version.
    pub contract: Option<String>,
    /// The schema fingerprint the provider announced.
    pub fingerprint: Option<String>,
    /// Whether the announced fingerprint is the one the announced
    /// schemas and codec produce. `false` means the announcement is
    /// inconsistent, or that part of it has not arrived yet: schemas
    /// travel apart from the service's own entry.
    pub whole: bool,
}

impl From<InnerAnnouncedService> for AnnouncedServiceJs {
    fn from(announced: InnerAnnouncedService) -> Self {
        Self {
            whole: announced.fingerprint_matches(),
            input_schema: announced.input_schema,
            output_schema: announced.output_schema,
            codec: announced.codec,
            contract: announced.contract,
            fingerprint: announced.fingerprint,
        }
    }
}

/// One provider's description of a service.
#[napi(object, js_name = "ProviderService")]
pub struct ProviderServiceJs {
    /// The provider.
    pub node_id: BigInt,
    /// What it announces.
    pub service: AnnouncedServiceJs,
}

/// One of a node's services.
#[napi(object, js_name = "NamedService")]
pub struct NamedServiceJs {
    /// The service name.
    pub name: String,
    /// What the node announces about it.
    pub service: AnnouncedServiceJs,
}

/// The schema fingerprint of `descriptor`: what a provider declaring it
/// announces, and what a caller can select providers on. `null` when it
/// declares neither a schema nor a codec.
// napi exports it to JavaScript; nothing in Rust calls it.
#[allow(dead_code)]
#[napi]
pub fn service_schema_fingerprint(descriptor: ServiceDescriptorJs) -> Option<String> {
    InnerServiceDescriptor::from(descriptor).fingerprint()
}

// ============================================================================
// Optional validation against a described service's schemas. The checks
// themselves are the core's (`behavior::service_validation`,
// `cortex::rpc_validation`); this binding carries no validator of its own.
// ============================================================================

/// A service's schemas, compiled once, ready to check JSON bodies.
///
/// Build one per service and keep it. A caller checks its own request
/// before sending and the reply it gets; the typed wrapper does both when
/// a call passes `validate`.
///
/// A body that does not match throws an `nrpc:codec_encode:` error (a
/// request) or an `nrpc:codec_decode:` error (a reply) whose detail
/// begins `net-schema-violation:`. Those are the kinds a body this side
/// cannot send or accept already has, and neither is retried.
#[napi]
pub struct ServiceValidator {
    inner: Arc<InnerServiceValidator>,
}

#[napi]
impl ServiceValidator {
    /// Compile the schemas `descriptor` declares for `service`. Throws when
    /// it names a codec other than JSON, or a schema is not one the
    /// validator will run: not a JSON Schema, one that refers outside
    /// itself, or one whose pattern needs backtracking.
    #[napi(factory)]
    pub fn compile(service: String, descriptor: ServiceDescriptorJs) -> Result<Self> {
        InnerServiceValidator::compile(&service, &descriptor.into())
            .map(|inner| Self {
                inner: Arc::new(inner),
            })
            .map_err(|e| nrpc_err("validate_failed", e))
    }

    /// The service these schemas belong to.
    #[napi(getter)]
    pub fn service(&self) -> String {
        self.inner.service().to_owned()
    }

    /// Whether a request schema is held.
    #[napi(getter)]
    pub fn checks_requests(&self) -> bool {
        self.inner.checks_requests()
    }

    /// Whether a response schema is held.
    #[napi(getter)]
    pub fn checks_replies(&self) -> bool {
        self.inner.checks_replies()
    }

    /// Check a request body, as JSON text. Throws `nrpc:codec_encode:`
    /// when it does not match. With no request schema held, every body
    /// passes.
    #[napi]
    pub fn check_request(&self, body: Buffer) -> Result<()> {
        self.inner
            .check_json(InnerSide::Caller, InnerDirection::Request, &body)
            .map_err(|violation| nrpc_err("codec_encode", violation.to_reply_body()))
    }

    /// Check a response body, or one item of a stream, as JSON text.
    /// Throws `nrpc:codec_decode:` when it does not match. With no
    /// response schema held, every body passes.
    #[napi]
    pub fn check_reply(&self, body: Buffer) -> Result<()> {
        self.inner
            .check_json(InnerSide::Caller, InnerDirection::Reply, &body)
            .map_err(|violation| nrpc_err("codec_decode", violation.to_reply_body()))
    }
}

/// The validator for a service this node has described, requiring a
/// schema for every direction `checks` asks for.
fn local_validator(
    node: &MeshNode,
    service: &str,
    checks: InnerChecks,
) -> Result<InnerServiceValidator> {
    let descriptor = node.local_service_descriptor(service).ok_or_else(|| {
        nrpc_err(
            "validate_failed",
            format!("`{service}` is not described; describe it before serving it with checks"),
        )
    })?;
    let validator = InnerServiceValidator::compile(service, &descriptor)
        .map_err(|e| nrpc_err("validate_failed", e))?;
    validator
        .require(checks)
        .map_err(|e| nrpc_err("validate_failed", e))?;
    Ok(validator)
}

fn bigint_node_id(node_id: BigInt) -> Result<u64> {
    let (negative, value, lossless) = node_id.get_u64();
    if negative || !lossless {
        return Err(nrpc_err("invalid_node_id", "node id is not a u64"));
    }
    Ok(value)
}

/// A description with the node it is declared on. The node is held so the
/// keepalive entry keeps its key alive, as a serve registration's does.
type HeldDescription = Arc<Mutex<Option<(Arc<MeshNode>, InnerServiceDescription)>>>;

/// A service's description, for as long as it is not closed. The node
/// holds it, as it holds a serve registration (`keepalive`): it lasts
/// until `close()` or the mesh's `shutdown()`, whether or not this
/// handle is kept referenced.
#[napi]
pub struct ServiceDescription {
    inner: HeldDescription,
    registration: crate::keepalive::Registration,
    service: String,
}

impl ServiceDescription {
    fn held(node: &Arc<MeshNode>, inner: InnerServiceDescription) -> Self {
        let service = inner.service().to_owned();
        let inner = Arc::new(Mutex::new(Some((Arc::clone(node), inner))));
        let registration = crate::keepalive::hold(node, &inner, None);
        Self {
            inner,
            registration,
            service,
        }
    }
}

#[napi]
impl ServiceDescription {
    /// The service described.
    #[napi(getter)]
    pub fn service(&self) -> String {
        self.service.clone()
    }

    /// Withdraw the description. The service keeps running, announced
    /// by name alone. Idempotent.
    #[napi]
    pub fn close(&self) {
        let taken = self.inner.lock().take();
        drop(taken);
        self.registration.forget();
    }

    /// `true` once `close()` has been called (or the mesh shut down).
    #[napi]
    pub fn is_closed(&self) -> bool {
        self.inner.lock().is_none()
    }
}

// ============================================================================
// RpcStream — async-iterator wrapper around the inner RpcStream.
//
// JS-side use:
//   ```ts
//   const stream = await rpc.callStreaming(target, 'svc', body);
//   for (let chunk = await stream.next(); chunk !== null; chunk = await stream.next()) {
//     console.log(chunk);  // Buffer
//   }
//   stream.close();  // optional — drop also CANCELs
//   ```
// ============================================================================

/// Open streaming RPC call. Yields chunks via `next()` until EOF
/// (returns `null`). Drop OR explicit `close()` emits CANCEL to
/// the server (best-effort).
#[napi]
pub struct RpcStream {
    /// Wrapped in `Arc<TokioMutex>` so multiple `&self` napi
    /// methods can serialize against the underlying stream's
    /// `&mut Self::poll_next`. Tokio mutex (not parking_lot)
    /// because the lock is held across the await.
    ///
    /// Note on contention: `next()` holds the lock for the
    /// duration of an in-flight chunk wait, which serializes any
    /// `grant`/`close` issued from a separate JS task against
    /// it. `flow_controlled` is short-circuited via a cached
    /// snapshot below so at least *that* method is lock-free.
    /// Improving `grant` requires SDK plumbing to expose a
    /// control handle independent of the polling future — out of
    /// scope for the binding alone.
    pub(crate) inner: Arc<tokio::sync::Mutex<Option<InnerRpcStream>>>,
    /// Cached at construction time so `flow_controlled()` doesn't
    /// take the mutex (and thus doesn't block on an in-flight
    /// `next()`). The underlying flow-control mode is fixed at
    /// stream creation, so the cache never goes stale.
    pub(crate) flow_controlled_cached: bool,
    /// `true` when this handle was opened by an org verb: call-outcome
    /// errors render through [`org_err_from_inner`] (the `org:` wire
    /// vocabulary) instead of the `nrpc:` one. Set only by
    /// `OrgClient::call_streaming_bytes`; the public streaming verbs
    /// construct with `false` and are unchanged.
    pub(crate) org_errors: bool,
}

#[napi]
impl RpcStream {
    /// Pull the next chunk. Returns `null` on clean EOF (the
    /// server emitted its terminal frame). Throws on error
    /// (terminal non-Ok status from the server, or the stream
    /// having been closed).
    #[napi]
    pub async fn next(&self) -> Result<Option<Buffer>> {
        let mut guard = self.inner.lock().await;
        let stream = guard
            .as_mut()
            .ok_or_else(|| nrpc_err("stream_closed", "stream already closed"))?;
        match stream.next().await {
            Some(Ok(bytes)) => Ok(Some(Buffer::from(bytes.as_ref()))),
            Some(Err(e)) => Err(call_err(self.org_errors, e)),
            None => {
                // Clean EOF — release the inner stream so the
                // CANCEL-on-drop guard fires immediately. Without
                // this the stream sits Some(...) until the napi
                // class is GC'd.
                let _ = guard.take();
                Ok(None)
            }
        }
    }

    /// Grant `n` additional flow-control credits to the server's
    /// pump. Every stream has a window: `streamWindowInitial`, or 64
    /// chunks when that is not set. Use this to
    /// implement custom drain cadence (e.g. grant a half-window
    /// every half-window chunks consumed).
    ///
    /// **Contention note:** this currently serializes against an
    /// in-flight `next()` because the SDK's `RpcStream` doesn't
    /// expose a separable control handle. If you need to grant
    /// while a `next()` is parked, either drain `next()` first or
    /// rely on auto-grant (1 credit per delivered chunk) which
    /// keeps the server's credit at roughly the initial window.
    #[napi]
    pub async fn grant(&self, n: u32) -> Result<()> {
        let guard = self.inner.lock().await;
        if let Some(stream) = guard.as_ref() {
            stream.grant(n);
        }
        Ok(())
    }

    /// `true` if the stream was opened with a non-`None`
    /// `streamWindowInitial`. Diagnostic / test helper.
    ///
    /// Lock-free: the underlying flow-control mode is fixed at
    /// stream creation, so the value is captured then and read
    /// without taking the inner mutex.
    #[napi]
    pub async fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    /// Close the stream. Emits CANCEL to the server (best-effort)
    /// so the server-side handler observes `ctx.cancellation`.
    /// Idempotent — repeated calls are no-ops.
    #[napi]
    pub async fn close(&self) {
        let _ = self.inner.lock().await.take();
    }
}

// ============================================================================
// ABI 0x0002 — Client-streaming caller-side (Phase B9-1)
//
// Same Arc<TokioMutex<Option<...>>> pattern as `RpcStream`. send /
// finish hold the lock across the await; finish takes the inner
// permanently (consumes the call). close releases without
// emitting REQUEST_END — used when callers want to cancel
// without finishing.
// ============================================================================

/// Open client-streaming RPC call. Push chunks via `send`, then
/// `finish` to await the terminal response. Drop / `close` fires
/// CANCEL via the SDK's `ClientStreamCallRaw::Drop` if `finish`
/// wasn't reached.
#[napi]
pub struct ClientStreamCall {
    pub(crate) inner: Arc<tokio::sync::Mutex<Option<InnerClientStreamCallRaw>>>,
    /// Captured at construction so `callId()` doesn't take the
    /// mutex (which `send` / `finish` may be holding across an
    /// await).
    pub(crate) call_id_cached: u64,
    /// Cached `flow_controlled` flag for the same reason.
    pub(crate) flow_controlled_cached: bool,
    /// Lets `close()` interrupt a pending `send()` that's
    /// awaiting flow-control credit. send `select!`s on this; a
    /// concurrent close fires it, the select picks the close arm,
    /// the call is dropped (CANCEL fires from Drop), and the
    /// pending send returns `stream_closed` instead of hanging
    /// forever on credit that will never arrive.
    pub(crate) close_notify: Arc<tokio::sync::Notify>,
    /// See [`RpcStream::org_errors`] — same one-bit error-vocabulary seam.
    pub(crate) org_errors: bool,
}

#[napi]
impl ClientStreamCall {
    /// Push one body chunk to the server. Encodes as the initial
    /// REQUEST (first call) or as a REQUEST_CHUNK (subsequent).
    /// Awaits one credit when flow control was opted in.
    ///
    /// Concurrent `close()` interrupts the await: `send`
    /// `select!`s on the close-notify, so the upload doesn't
    /// queue behind credit that never arrives.
    ///
    /// Synchronous with a `PromiseRaw` so `body` is copied on the JS
    /// thread before JS can reuse it (`copy_js_bytes`, NCALL-01).
    #[napi]
    pub fn send<'env>(&self, env: &'env Env, body: Buffer) -> Result<PromiseRaw<'env, ()>> {
        let body = copy_js_bytes(&body);
        let inner = self.inner.clone();
        let notify = self.close_notify.clone();
        let org_errors = self.org_errors;
        env.spawn_future(async move {
            // Take the inner out under a brief lock so the long-lived
            // tokio mutex isn't held across the credit await; a
            // racing `close()` can then acquire the lock cleanly to
            // signal cancellation.
            let mut call = {
                let mut guard = inner.lock().await;
                guard
                    .take()
                    .ok_or_else(|| nrpc_err("stream_closed", "client-stream call already closed"))?
            };
            let result = tokio::select! {
                r = call.send(body) => r,
                _ = notify.notified() => {
                    // close() fired. Drop the call (which drops its
                    // credit semaphore + fires CANCEL via the SDK's
                    // Drop impl) and report stream_closed to JS.
                    drop(call);
                    return Err(nrpc_err("stream_closed", "send aborted by close()"));
                }
            };
            let mut guard = inner.lock().await;
            match result {
                Ok(()) => {
                    *guard = Some(call);
                    Ok(())
                }
                Err(e) => {
                    drop(call);
                    Err(call_err(org_errors, e))
                }
            }
        })
    }

    /// Close the upload direction (emit REQUEST_END) and await
    /// the server's terminal response. Consumes the call —
    /// subsequent `send` / `finish` throw `stream_closed`.
    #[napi]
    pub async fn finish(&self) -> Result<Buffer> {
        let mut guard = self.inner.lock().await;
        let call = guard
            .take()
            .ok_or_else(|| nrpc_err("stream_closed", "client-stream call already closed"))?;
        match call.finish().await {
            Ok(reply) => Ok(Buffer::from(reply.body.as_ref())),
            Err(e) => Err(call_err(self.org_errors, e)),
        }
    }

    /// Server-assigned `call_id` for diagnostics / trace
    /// correlation.
    #[napi]
    pub async fn call_id(&self) -> BigInt {
        BigInt::from(self.call_id_cached)
    }

    /// `true` if the call was opened with a non-`None`
    /// `requestWindowInitial`.
    #[napi]
    pub async fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    /// Close without finishing. Fires CANCEL via the SDK's Drop
    /// if the initial REQUEST has already flown. Idempotent.
    ///
    /// Concurrent in-flight `send()` calls awaiting credit are
    /// interrupted via the close-notify — they observe
    /// `stream_closed` instead of hanging.
    #[napi]
    pub async fn close(&self) {
        // Wake any in-flight `send` waiting on credit. notify_one
        // stores a permit so subsequent `notified()` consumes it
        // immediately — fine even if send hasn't started yet.
        self.close_notify.notify_one();
        let _ = self.inner.lock().await.take();
    }
}

// ============================================================================
// ABI 0x0002 — Duplex caller-side (Phase B9-1)
//
// Three classes:
//   - DuplexCall: combined send + receive surface.
//   - DuplexSink + DuplexStream: independent halves after `intoSplit()`.
//
// All three share the same Arc<TokioMutex<Option<...>>> pattern.
// CANCEL semantics are inherited from the SDK's Arc<DuplexInner>:
// fires only when BOTH halves drop without the response stream's
// terminal frame.
// ============================================================================

/// Open duplex RPC call. Combined send + receive surface. Use
/// `intoSplit()` to get independent `DuplexSink` + `DuplexStream`
/// halves for the encoder-task / decoder-task pattern.
#[napi]
pub struct DuplexCall {
    inner: Arc<tokio::sync::Mutex<Option<InnerDuplexCallRaw>>>,
    call_id_cached: u64,
    flow_controlled_cached: bool,
    /// Same role as `ClientStreamCall::close_notify` — lets
    /// `close()` interrupt a pending `send()` blocked on credit.
    close_notify: Arc<tokio::sync::Notify>,
}

#[napi]
impl DuplexCall {
    /// Push one body chunk to the server.
    ///
    /// Concurrent `close()` interrupts the await via the
    /// close-notify (same shape as `ClientStreamCall::send`),
    /// so a stuck flow-control await doesn't pin the call.
    ///
    /// Synchronous with a `PromiseRaw` so `body` is copied on the JS
    /// thread before JS can reuse it (`copy_js_bytes`, NCALL-01).
    #[napi]
    pub fn send<'env>(&self, env: &'env Env, body: Buffer) -> Result<PromiseRaw<'env, ()>> {
        let body = copy_js_bytes(&body);
        let inner = self.inner.clone();
        let notify = self.close_notify.clone();
        env.spawn_future(async move {
            let mut call = {
                let mut guard = inner.lock().await;
                guard
                    .take()
                    .ok_or_else(|| nrpc_err("stream_closed", "duplex call already closed"))?
            };
            let result = tokio::select! {
                r = call.send(body) => r,
                _ = notify.notified() => {
                    drop(call);
                    return Err(nrpc_err("stream_closed", "send aborted by close()"));
                }
            };
            let mut guard = inner.lock().await;
            match result {
                Ok(()) => {
                    *guard = Some(call);
                    Ok(())
                }
                Err(e) => {
                    drop(call);
                    Err(nrpc_err_from_inner(e))
                }
            }
        })
    }

    /// Close the upload direction (emit REQUEST_END). Does NOT
    /// close the response stream — the caller drains it via
    /// `next()` until terminal End.
    #[napi(js_name = "finishSending")]
    pub async fn finish_sending(&self) -> Result<()> {
        let mut guard = self.inner.lock().await;
        let call = guard
            .as_mut()
            .ok_or_else(|| nrpc_err("stream_closed", "duplex call already closed"))?;
        call.finish_sending().await.map_err(nrpc_err_from_inner)
    }

    /// Pull the next inbound response chunk. Returns `null` on
    /// clean EOF. Throws on terminal non-Ok status.
    #[napi]
    pub async fn next(&self) -> Result<Option<Buffer>> {
        let mut guard = self.inner.lock().await;
        let call = guard
            .as_mut()
            .ok_or_else(|| nrpc_err("stream_closed", "duplex call already closed"))?;
        match call.next().await {
            Some(Ok(bytes)) => Ok(Some(Buffer::from(bytes.as_ref()))),
            Some(Err(e)) => Err(nrpc_err_from_inner(e)),
            None => {
                let _ = guard.take();
                Ok(None)
            }
        }
    }

    /// Split the call into independent send + receive halves.
    /// Returns `[sink, stream]` — JS destructures as
    /// `const [sink, stream] = await call.intoSplit()`.
    ///
    /// After `intoSplit` returns, this `DuplexCall` is "done" —
    /// subsequent `send` / `finishSending` / `next` throw.
    /// CANCEL fires only when BOTH split halves drop without
    /// observing the response stream's terminal frame.
    ///
    /// Returned as a tuple because `#[napi(object)]` (the POD
    /// wrapper) requires `FromNapiValue` fields, and `#[napi]`
    /// classes don't implement it. Tuples surface as JS arrays
    /// directly via napi-rs.
    #[napi(js_name = "intoSplit")]
    pub async fn split(&self) -> Result<(DuplexSink, DuplexStream)> {
        let mut guard = self.inner.lock().await;
        let call = guard
            .take()
            .ok_or_else(|| nrpc_err("stream_closed", "duplex call already closed"))?;
        let call_id = call.call_id();
        let flow_controlled = call.flow_controlled();
        let (sink, stream) = call.into_split();
        Ok((
            DuplexSink {
                inner: Arc::new(tokio::sync::Mutex::new(Some(sink))),
                call_id_cached: call_id,
                flow_controlled_cached: flow_controlled,
                close_notify: Arc::new(tokio::sync::Notify::new()),
                org_errors: false,
            },
            DuplexStream {
                inner: Arc::new(tokio::sync::Mutex::new(Some(stream))),
                call_id_cached: call_id,
                org_errors: false,
            },
        ))
    }

    /// Server-assigned `call_id` for diagnostics.
    #[napi]
    pub async fn call_id(&self) -> BigInt {
        BigInt::from(self.call_id_cached)
    }

    /// `true` if the call was opened with a non-`None`
    /// `requestWindowInitial`. Reports the UPLOAD-direction
    /// flow-control state.
    #[napi]
    pub async fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    /// Close without observing the response terminator. Fires
    /// CANCEL via the SDK's Drop. Idempotent. Concurrent
    /// in-flight `send()` waiting on credit is interrupted via
    /// the close-notify.
    #[napi]
    pub async fn close(&self) {
        self.close_notify.notify_one();
        let _ = self.inner.lock().await.take();
    }
}

/// Send-half of a `DuplexCall` after `intoSplit`.
#[napi]
pub struct DuplexSink {
    pub(crate) inner: Arc<tokio::sync::Mutex<Option<InnerDuplexSink>>>,
    pub(crate) call_id_cached: u64,
    pub(crate) flow_controlled_cached: bool,
    /// Same role as `ClientStreamCall::close_notify` —
    /// interrupts a pending `send()` blocked on credit.
    pub(crate) close_notify: Arc<tokio::sync::Notify>,
    /// See [`RpcStream::org_errors`] — same one-bit error-vocabulary seam.
    pub(crate) org_errors: bool,
}

#[napi]
impl DuplexSink {
    /// Push one body chunk to the server.
    ///
    /// Concurrent `close()` interrupts the await via the
    /// close-notify (same shape as `DuplexCall::send`).
    ///
    /// Synchronous with a `PromiseRaw` so `body` is copied on the JS
    /// thread before JS can reuse it (`copy_js_bytes`, NCALL-01).
    #[napi]
    pub fn send<'env>(&self, env: &'env Env, body: Buffer) -> Result<PromiseRaw<'env, ()>> {
        let body = copy_js_bytes(&body);
        let inner = self.inner.clone();
        let notify = self.close_notify.clone();
        let org_errors = self.org_errors;
        env.spawn_future(async move {
            let mut sink = {
                let mut guard = inner.lock().await;
                guard
                    .take()
                    .ok_or_else(|| nrpc_err("stream_closed", "duplex sink already closed"))?
            };
            let result = tokio::select! {
                r = sink.send(body) => r,
                _ = notify.notified() => {
                    drop(sink);
                    return Err(nrpc_err("stream_closed", "send aborted by close()"));
                }
            };
            let mut guard = inner.lock().await;
            match result {
                Ok(()) => {
                    *guard = Some(sink);
                    Ok(())
                }
                Err(e) => {
                    drop(sink);
                    Err(call_err(org_errors, e))
                }
            }
        })
    }

    /// Close the upload direction (emit REQUEST_END). Consumes
    /// the sink — subsequent `send` throws.
    #[napi]
    pub async fn finish(&self) -> Result<()> {
        let mut guard = self.inner.lock().await;
        let sink = guard
            .take()
            .ok_or_else(|| nrpc_err("stream_closed", "duplex sink already closed"))?;
        sink.finish_sending()
            .await
            .map_err(|e| call_err(self.org_errors, e))
    }

    /// Server-assigned `call_id`.
    #[napi]
    pub async fn call_id(&self) -> BigInt {
        BigInt::from(self.call_id_cached)
    }

    /// `true` if the call was opened with a non-`None`
    /// `requestWindowInitial`.
    #[napi]
    pub async fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    /// Close without emitting REQUEST_END. Idempotent. Concurrent
    /// in-flight `send()` waiting on credit is interrupted via
    /// the close-notify.
    #[napi]
    pub async fn close(&self) {
        self.close_notify.notify_one();
        let _ = self.inner.lock().await.take();
    }
}

/// Receive-half of a `DuplexCall` after `intoSplit`.
#[napi]
pub struct DuplexStream {
    pub(crate) inner: Arc<tokio::sync::Mutex<Option<InnerDuplexStream>>>,
    pub(crate) call_id_cached: u64,
    /// See [`RpcStream::org_errors`] — same one-bit error-vocabulary seam.
    pub(crate) org_errors: bool,
}

#[napi]
impl DuplexStream {
    /// Pull the next response chunk. Returns `null` on clean EOF.
    /// Throws on terminal non-Ok status.
    #[napi]
    pub async fn next(&self) -> Result<Option<Buffer>> {
        let mut guard = self.inner.lock().await;
        let stream = guard
            .as_mut()
            .ok_or_else(|| nrpc_err("stream_closed", "duplex stream already closed"))?;
        use futures::StreamExt;
        match stream.next().await {
            Some(Ok(bytes)) => Ok(Some(Buffer::from(bytes.as_ref()))),
            Some(Err(e)) => Err(call_err(self.org_errors, e)),
            None => {
                let _ = guard.take();
                Ok(None)
            }
        }
    }

    /// Server-assigned `call_id`.
    #[napi]
    pub async fn call_id(&self) -> BigInt {
        BigInt::from(self.call_id_cached)
    }

    /// Close the stream. Idempotent.
    #[napi]
    pub async fn close(&self) {
        let _ = self.inner.lock().await.take();
    }
}

// ============================================================================
// ABI 0x0002 — Server-side handler primitives (Phase B9-2)
//
// JsRequestStream wraps the SDK's RequestStream and is handed
// to JS handlers as the inbound chunk source. JsResponseSink
// wraps RpcResponseSink for duplex handlers' outbound side.
// Both are napi classes whose JS instances live for the
// duration of the handler callback.
//
// JS handler signatures (idiomatic patterns):
//
//   // Client-streaming
//   await mesh.serveClientStream("svc", async (stream) => {
//     let total = 0;
//     while (true) {
//       const chunk = await stream.next();
//       if (chunk === null) break;
//       total += chunk.length;
//     }
//     return Buffer.from([total]);
//   });
//
//   // Duplex
//   await mesh.serveDuplex("svc", async (stream, sink) => {
//     while (true) {
//       const chunk = await stream.next();
//       if (chunk === null) break;
//       sink.send(Buffer.concat([Buffer.from("echo:"), chunk]));
//     }
//   });
//
// A thin .d.ts/JS shim can add Symbol.asyncIterator on top so
// `for await (const c of stream)` works — pure-JS layer, not
// in scope here.
// ============================================================================

/// Inbound request-stream handle for client-streaming + duplex
/// server handlers. Drain via `await stream.next()` until it
/// returns `null` (REQUEST_END or CANCEL closed the stream).
///
/// Lifetime: bounded by the handler callback. The SDK's
/// underlying `RequestStream` is taken into this wrapper at
/// handler dispatch and released by the RUST side the moment the
/// handler bridge's future settles or is dropped (the retire
/// supervisor's forced drop) — the bridge's `JsHandleRelease`
/// guard owns that release (NODE-3), so it is prompt and never
/// V8-GC-quantized. Dropping THIS wrapper (JS releasing its
/// reference) is only the fallback for a handle a bridge never
/// guarded; `next()` then refuses with `nrpc:stream_closed`.
#[napi]
pub struct JsRequestStream {
    pub(crate) inner: Arc<tokio::sync::Mutex<Option<InnerRequestStream>>>,
    /// Caller's identity hash (peer origin). Surfaced to JS
    /// via the `callerOrigin` getter; 0 on the loopback / no-peer
    /// fast path.
    pub(crate) caller_origin: u64,
    /// Per-call id (mints from the substrate). JS handlers may
    /// thread it into per-call logging / tracing.
    pub(crate) call_id: u64,
    /// Caller's declared deadline as a Unix-nanos absolute
    /// timestamp. `0` means "no deadline declared".
    pub(crate) deadline_ns: u64,
    /// Initial-REQUEST headers, name/value pairs. Names are
    /// lowercase per the substrate convention. Empty when the
    /// REQUEST carried no application headers.
    pub(crate) headers: Arc<Vec<(String, Vec<u8>)>>,
}

#[napi]
impl JsRequestStream {
    /// Caller's peer origin hash. Surfaced as a bigint to JS so
    /// the full u64 round-trips. `0n` on the loopback fast path
    /// where there's no remote peer.
    #[napi(getter)]
    pub fn caller_origin(&self) -> BigInt {
        BigInt::from(self.caller_origin)
    }

    /// The call_id minted by the substrate for this call. Stable
    /// across the call's lifetime; useful for handler-side logging
    /// and trace correlation.
    #[napi(getter)]
    pub fn call_id(&self) -> BigInt {
        BigInt::from(self.call_id)
    }

    /// Caller's declared deadline as a Unix-nanoseconds absolute
    /// timestamp. `0n` means no deadline was declared; otherwise
    /// the handler MAY use it to short-circuit slow processing
    /// past the wire deadline.
    #[napi(getter)]
    pub fn deadline_ns(&self) -> BigInt {
        BigInt::from(self.deadline_ns)
    }

    /// Initial-REQUEST headers carried by the caller. Each entry
    /// is `[name, value]` with `name` lowercase and `value` as a
    /// raw Buffer (per the substrate's bytes contract — values
    /// are not required to be UTF-8). Empty array if the REQUEST
    /// carried no headers.
    #[napi(getter)]
    pub fn headers(&self) -> Vec<(String, Buffer)> {
        self.headers
            .iter()
            .map(|(n, v)| (n.clone(), Buffer::from(v.as_slice())))
            .collect()
    }

    /// Pull the next inbound chunk. Returns `null` on EOF
    /// (REQUEST_END / CANCEL). Multiple `next()` calls in
    /// parallel from the same JS task serialize through the
    /// inner mutex.
    ///
    /// **Ordering under `Promise.all`.** Issuing
    /// `Promise.all([s.next(), s.next(), s.next()])` is legal
    /// but the order in which the three promises resolve is
    /// **nondeterministic** — they race on the inner mutex.
    /// Use sequential `await` (e.g. `while ((b = await s.next()))`)
    /// when chunk order matters. The common case (single
    /// consumer awaiting one chunk at a time) is always in
    /// order.
    #[napi]
    pub async fn next(&self) -> Result<Option<Buffer>> {
        let mut guard = self.inner.lock().await;
        let stream = guard
            .as_mut()
            .ok_or_else(|| nrpc_err("stream_closed", "request stream already closed"))?;
        use futures::StreamExt;
        match stream.next().await {
            Some(bytes) => Ok(Some(Buffer::from(bytes.as_ref()))),
            None => {
                let _ = guard.take();
                Ok(None)
            }
        }
    }
}

/// Outbound response sink for duplex server handlers. Emit
/// chunks via `sink.send(buffer)`. Non-blocking (SDK try_send
/// under the hood); drops the chunk on overflow rather than
/// blocking the handler. Same lifetime contract as
/// [`JsRequestStream`].
/// A handler's response sink, shared between the JS wrapper and the
/// bridge's release guard. The inner `Arc` lets an in-flight `sendWait`
/// keep the sink alive for the length of its wait without holding the
/// slot lock across an await; the sink (and with it the stream's
/// terminal frame) goes once the release guard and any such wait are
/// done.
pub(crate) type SinkSlot = Arc<Mutex<Option<Arc<InnerRpcResponseSink>>>>;

#[napi]
pub struct JsResponseSink {
    pub(crate) inner: SinkSlot,
}

#[napi]
impl JsResponseSink {
    /// Emit one response chunk without waiting. Returns `true` if the
    /// chunk was queued, `false` if it was dropped: the sink is closed
    /// (the handler outlived its call), or the per-call queue is full.
    ///
    /// **Streamed calls are lossy under `send`.** The queue holds 1024
    /// chunks; a handler that produces faster than the caller consumes
    /// fills it, and every further `send` drops — now visibly, as
    /// `false` (counted in `streaming_chunks_dropped_total`). Use
    /// [`Self::send_wait`] when every chunk must arrive.
    #[napi]
    pub fn send(&self, body: Buffer) -> bool {
        let guard = self.inner.lock();
        match guard.as_ref() {
            Some(sink) => sink.try_send(copy_js_bytes(&body)),
            None => false,
        }
    }

    /// Emit one response chunk, **waiting** for room in the per-call
    /// queue instead of dropping, so backpressure reaches the handler:
    /// `await sink.sendWait(chunk)` in a loop paces it to the caller.
    /// Resolves `true` once queued, `false` if the call is gone (stop
    /// producing).
    ///
    /// Synchronous with a `PromiseRaw` so `body` is copied on the JS
    /// thread before JS can reuse it: a resolved `true` means the
    /// SNAPSHOT was queued, and the chunk may still wait for stream
    /// credit afterwards (`copy_js_bytes`, NCALL-01).
    #[napi]
    pub fn send_wait<'env>(&self, env: &'env Env, body: Buffer) -> Result<PromiseRaw<'env, bool>> {
        let body = copy_js_bytes(&body);
        // Clone the sink out: the slot lock is synchronous and must not
        // be held across the wait.
        let sink = self.inner.lock().clone();
        env.spawn_future(async move {
            Ok(match sink {
                Some(sink) => sink.send_wait(body).await.is_ok(),
                None => false,
            })
        })
    }
}

/// NODE-3 — the handler-drop contract's RELEASE OWNER: a local guard in
/// every handler bridge (`NodeStreamingRpcHandler::call` and its
/// client-streaming / duplex / org siblings) that releases the inner
/// [`InnerRpcResponseSink`] / [`InnerRequestStream`] the instant the
/// bridge's future completes OR is dropped.
///
/// Without it, a forced drop — the retire supervisor dropping the handler
/// future on cancel / deadline / revocation — left `JsResponseSink`'s
/// clone and `JsRequestStream`'s only owner alive in JS, so release was
/// V8-GC-quantized (measured 7–16 s) exactly where the handler-drop
/// contract matters, and a late `sink.send` returned `true` into the dead
/// call's queue. With it, `send` is `false` and `next` refuses with
/// `nrpc:stream_closed` from the release instant.
///
/// One edge, stated: if a JS `next()` pull holds the request stream's lock
/// across its await at the drop instant, the request release lands the
/// moment that pull completes (the guard hands the take to the ambient
/// runtime instead of blocking a worker here). The sink release is
/// synchronous either way.
pub(crate) struct JsHandleRelease {
    sink: Option<SinkSlot>,
    requests: Option<Arc<tokio::sync::Mutex<Option<InnerRequestStream>>>>,
}

impl JsHandleRelease {
    /// Release owner for the response-sink slot alone (server-streaming).
    pub(crate) fn sink(slot: SinkSlot) -> Self {
        Self {
            sink: Some(slot),
            requests: None,
        }
    }

    /// Release owner for the request-stream slot alone (client-streaming).
    pub(crate) fn requests(slot: Arc<tokio::sync::Mutex<Option<InnerRequestStream>>>) -> Self {
        Self {
            sink: None,
            requests: Some(slot),
        }
    }

    /// Release owner for both handler handles (duplex).
    pub(crate) fn both(
        sink: SinkSlot,
        requests: Arc<tokio::sync::Mutex<Option<InnerRequestStream>>>,
    ) -> Self {
        Self {
            sink: Some(sink),
            requests: Some(requests),
        }
    }
}

impl Drop for JsHandleRelease {
    fn drop(&mut self) {
        if let Some(sink) = self.sink.take() {
            let _ = sink.lock().take();
        }
        if let Some(requests) = self.requests.take() {
            if !try_release_requests_now(&requests) {
                // A live JS pull holds the lock across its await; hand
                // the take to the runtime so it lands the moment the
                // pull completes (never block a runtime worker here —
                // this Drop runs on one).
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        let _ = requests.lock().await.take();
                    });
                }
            }
        }
    }
}

/// Take the request-stream slot now when the lock is free (`true`); `false`
/// when a live JS `next()` pull holds it across its await — the caller then
/// hands the take to the ambient runtime. Split out from
/// [`JsHandleRelease::drop`] so the guard borrow ends before the `Arc` can
/// move into the spawned take.
fn try_release_requests_now(slot: &tokio::sync::Mutex<Option<InnerRequestStream>>) -> bool {
    let locked = slot.try_lock();
    match locked {
        Ok(mut guard) => {
            let _ = guard.take();
            true
        }
        Err(_) => false,
    }
}

// ============================================================================
// Server-side TSFN bridges (Phase B9-2).
//
// Two TSFNs — one per shape. Both pass the napi class instances
// as the arg; napi-rs's ToNapiValue impl (generated by #[napi]
// for the class) constructs the JS wrapper on the JS thread.
// ============================================================================

/// TSFN for client-streaming handlers. JS side:
/// `(stream: JsRequestStream) => Promise<Buffer>`.
type ClientStreamingHandlerTsfn =
    ThreadsafeFunction<JsRequestStream, Promise<Buffer>, JsRequestStream, napi::Status, false>;

/// Internal wrapper struct ferried through the duplex TSFN.
/// napi(object) requires its fields to be FromNapiValue, which
/// #[napi] classes don't directly implement — so we register a
/// pair of helper impls below that construct a JS array
/// `[stream, sink]` on the JS thread and the handler
/// destructures `(stream, sink) => ...`.
pub struct DuplexHandlerArgs {
    stream: JsRequestStream,
    sink: JsResponseSink,
}

impl ToNapiValue for DuplexHandlerArgs {
    unsafe fn to_napi_value(
        env: napi::sys::napi_env,
        val: Self,
    ) -> napi::Result<napi::sys::napi_value> {
        // Build a JS array [stream, sink]. JS handler destructures
        // via `(args) => { const [stream, sink] = args; ... }`.
        // Manual array construction gives us full control over
        // the per-element ToNapiValue invocation for the napi
        // class instances.
        let env_wrapper = napi::Env::from_raw(env);
        let mut arr = env_wrapper.create_array(2)?;
        let stream_val = unsafe { JsRequestStream::to_napi_value(env, val.stream)? };
        let sink_val = unsafe { JsResponseSink::to_napi_value(env, val.sink)? };
        let stream_unknown =
            unsafe { napi::bindgen_prelude::Unknown::from_napi_value(env, stream_val)? };
        let sink_unknown =
            unsafe { napi::bindgen_prelude::Unknown::from_napi_value(env, sink_val)? };
        arr.set(0, stream_unknown)?;
        arr.set(1, sink_unknown)?;
        unsafe { napi::bindgen_prelude::Array::to_napi_value(env, arr) }
    }
}

/// TSFN for duplex handlers. JS side:
/// `(args: [JsRequestStream, JsResponseSink]) => Promise<Buffer>`.
/// JS code unpacks via `(args) => { const [stream, sink] = args; ... }`
/// and returns `Buffer.alloc(0)` (or any Buffer — value is
/// ignored; the Promise resolving is the "handler done" signal).
type DuplexHandlerTsfn =
    ThreadsafeFunction<DuplexHandlerArgs, Promise<Buffer>, DuplexHandlerArgs, napi::Status, false>;

/// Args ferried through the streaming-serve TSFN. Equivalent of
/// `DuplexHandlerArgs` minus the request stream — streaming-serve
/// is unary-in, many-out so the handler just gets the raw request
/// buffer plus a JsResponseSink to push chunks into.
pub struct StreamingHandlerArgs {
    req: Buffer,
    sink: JsResponseSink,
}

impl ToNapiValue for StreamingHandlerArgs {
    unsafe fn to_napi_value(
        env: napi::sys::napi_env,
        val: Self,
    ) -> napi::Result<napi::sys::napi_value> {
        // Build a JS array `[req, sink]` like DuplexHandlerArgs;
        // JS handler destructures via `(args) => { const [req, sink] = args; ... }`.
        let env_wrapper = napi::Env::from_raw(env);
        let mut arr = env_wrapper.create_array(2)?;
        let req_val = unsafe { Buffer::to_napi_value(env, val.req)? };
        let sink_val = unsafe { JsResponseSink::to_napi_value(env, val.sink)? };
        let req_unknown = unsafe { napi::bindgen_prelude::Unknown::from_napi_value(env, req_val)? };
        let sink_unknown =
            unsafe { napi::bindgen_prelude::Unknown::from_napi_value(env, sink_val)? };
        arr.set(0, req_unknown)?;
        arr.set(1, sink_unknown)?;
        unsafe { napi::bindgen_prelude::Array::to_napi_value(env, arr) }
    }
}

/// TSFN for streaming-response handlers. JS side:
/// `(args: [Buffer, JsResponseSink]) => Promise<Buffer>`. The
/// Promise resolving is the "handler done" signal; the Buffer
/// value is ignored (substrate's emit closure provides the
/// terminal frame from the handler's `Ok(())` / `Err(_)` return).
type StreamingHandlerTsfn = ThreadsafeFunction<
    StreamingHandlerArgs,
    Promise<Buffer>,
    StreamingHandlerArgs,
    napi::Status,
    false,
>;

/// `RpcStreamingHandler` impl bridging to JS via TSFN. Near-copy
/// of `NodeDuplexRpcHandler` minus the request-stream half.
struct NodeStreamingRpcHandler {
    tsfn: StreamingHandlerTsfn,
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcStreamingHandler for NodeStreamingRpcHandler {
    async fn call(
        &self,
        ctx: RpcContext,
        sink: InnerRpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        // Keep our own handle on the sink slot.
        //
        // Everything below hands `JsResponseSink` to JS, and JS is the
        // only owner from then on. A `#[napi]` class is released by V8
        // finalization, not by scope, so the inner
        // `RpcResponseSink` — whose drop is what tells the substrate
        // fold the response side is done — survived until a garbage
        // collection happened to run. The handler returned in 0 ms and
        // the caller saw the terminal frame seconds later, quantised to
        // GC cycles: measured at 7.6 s, 7.7 s and 15.8 s on loopback,
        // and unaffected by mesh traffic, because GC is not driven by
        // the mesh. Retaining the slot lets us drop it ourselves the
        // moment the handler's promise settles — and the
        // `JsHandleRelease` guard releases it at a forced drop too (the
        // supervisor dropping this future), so the release is NEVER
        // V8-GC-quantized (NODE-3).
        let sink_slot = Arc::new(Mutex::new(Some(Arc::new(sink))));
        let _release = JsHandleRelease::sink(sink_slot.clone());
        let args = StreamingHandlerArgs {
            req: Buffer::from(ctx.payload.body.to_vec()),
            sink: JsResponseSink {
                inner: sink_slot.clone(),
            },
        };
        let (tx, rx) = tokio::sync::oneshot::channel::<napi::Result<Promise<Buffer>>>();
        let status = self.tsfn.call_with_return_value(
            args,
            ThreadsafeFunctionCallMode::NonBlocking,
            move |ret: napi::Result<Promise<Buffer>>, _env| {
                let _ = tx.send(ret);
                napi::Result::Ok(())
            },
        );
        if status != napi::Status::Ok {
            return Err(RpcHandlerError::Internal(format!(
                "TSFN enqueue failed: {status:?}"
            )));
        }
        // Single deadline spans both TSFN dispatch and Promise
        // resolution — matches the duplex / client-streaming bridges.
        let deadline = crate::common::deadline_after(self.timeout);
        let promise = match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(Ok(p))) => p,
            Ok(Ok(Err(e))) => return Err(synchronous_throw("JS streaming handler", &e)),
            Ok(Err(_)) => {
                return Err(RpcHandlerError::Internal(
                    "JS streaming callback channel disconnected".into(),
                ))
            }
            Err(_) => {
                return Err(RpcHandlerError::Internal(format!(
                    "JS streaming handler did not dispatch within {} ms",
                    self.timeout.as_millis()
                )))
            }
        };
        let settled = tokio::time::timeout_at(deadline, promise).await;
        // The handler is done with the sink the instant its promise
        // settles, whichever way it settled. Drop it here rather than
        // waiting for V8 to collect the JS-side wrapper — and if this
        // future is dropped BEFORE the promise settles (the retire
        // supervisor's forced drop on cancel / deadline / revocation),
        // the `JsHandleRelease` guard releases the slot at the drop
        // instead (NODE-3). Either way the release is Rust-side and
        // prompt: a late `sink.send` is `false` from that instant,
        // never `true` into the dead call's queue.
        drop(sink_slot.lock().take());
        match settled {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => {
                if let Some((code, body)) = js_app_error(&e) {
                    return Err(RpcHandlerError::Application {
                        code,
                        message: body,
                    });
                }
                Err(RpcHandlerError::Internal(
                    crate::js_promise::failure_reason("JS streaming handler", &e, |e| {
                        format!("JS streaming handler promise rejected: {e}")
                    }),
                ))
            }
            Err(_) => Err(RpcHandlerError::Internal(format!(
                "JS streaming handler promise did not resolve within {} ms",
                self.timeout.as_millis()
            ))),
        }
    }
}

/// `RpcClientStreamingHandler` impl bridging to JS via TSFN.
struct NodeClientStreamingRpcHandler {
    tsfn: ClientStreamingHandlerTsfn,
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcClientStreamingHandler for NodeClientStreamingRpcHandler {
    async fn call(
        &self,
        ctx: RpcStreamingContext,
        requests: InnerRequestStream,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        let stream_handle = JsRequestStream {
            inner: Arc::new(tokio::sync::Mutex::new(Some(requests))),
            caller_origin: ctx.caller_origin,
            call_id: ctx.call_id,
            deadline_ns: ctx.deadline_ns,
            headers: Arc::new(ctx.headers),
        };
        // NODE-3 — release the request stream the moment this future
        // completes OR is dropped (the retire supervisor's forced drop),
        // never on a V8 GC of the JS wrapper.
        let _release = JsHandleRelease::requests(stream_handle.inner.clone());
        let (tx, rx) = tokio::sync::oneshot::channel::<napi::Result<Promise<Buffer>>>();
        let status = self.tsfn.call_with_return_value(
            stream_handle,
            ThreadsafeFunctionCallMode::NonBlocking,
            move |ret: napi::Result<Promise<Buffer>>, _env| {
                let _ = tx.send(ret);
                napi::Result::Ok(())
            },
        );
        if status != napi::Status::Ok {
            return Err(RpcHandlerError::Internal(format!(
                "TSFN enqueue failed: {status:?}"
            )));
        }
        // Single deadline spanning both phases: TSFN dispatch
        // (rx.await yields the JS Promise object) AND promise
        // resolution (`promise.await` yields the response buffer).
        // Previously only the first phase was bounded — a hung JS
        // handler that returned a Promise that never resolved
        // would pin the Rust task for the full call lifetime.
        let deadline = crate::common::deadline_after(self.timeout);
        let promise = match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(Ok(p))) => p,
            Ok(Ok(Err(e))) => return Err(synchronous_throw("JS client-streaming handler", &e)),
            Ok(Err(_)) => {
                return Err(RpcHandlerError::Internal(
                    "JS client-streaming callback channel disconnected".into(),
                ))
            }
            Err(_) => {
                return Err(RpcHandlerError::Internal(format!(
                    "JS client-streaming handler did not dispatch within {} ms",
                    self.timeout.as_millis()
                )))
            }
        };
        let resp_buf = match tokio::time::timeout_at(deadline, promise).await {
            Ok(Ok(buf)) => buf,
            Ok(Err(e)) => {
                if let Some((code, body)) = js_app_error(&e) {
                    return Err(RpcHandlerError::Application {
                        code,
                        message: body,
                    });
                }
                return Err(RpcHandlerError::Internal(
                    crate::js_promise::failure_reason("JS client-streaming handler", &e, |e| {
                        format!("JS client-streaming handler promise rejected: {e}")
                    }),
                ));
            }
            Err(_) => {
                return Err(RpcHandlerError::Internal(format!(
                    "JS client-streaming handler did not resolve within {} ms",
                    self.timeout.as_millis()
                )))
            }
        };
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: resp_buf.to_vec().into(),
        })
    }
}

/// `RpcDuplexHandler` impl bridging to JS via TSFN.
struct NodeDuplexRpcHandler {
    tsfn: DuplexHandlerTsfn,
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcDuplexHandler for NodeDuplexRpcHandler {
    async fn call(
        &self,
        ctx: RpcStreamingContext,
        requests: InnerRequestStream,
        responses: InnerRpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        // Keep our own handle on the sink slot.
        //
        // Everything below hands `JsResponseSink` to JS, and JS is the
        // only owner from then on. A `#[napi]` class is released by V8
        // finalization, not by scope, so the inner
        // `RpcResponseSink` — whose drop is what tells the substrate
        // fold the response side is done — survived until a garbage
        // collection happened to run. The handler returned in 0 ms and
        // the caller saw the terminal frame seconds later, quantised to
        // GC cycles: measured at 7.6 s, 7.7 s and 15.8 s on loopback,
        // and unaffected by mesh traffic, because GC is not driven by
        // the mesh. Retaining the slot lets us drop it ourselves the
        // moment the handler's promise settles — and the
        // `JsHandleRelease` guard releases BOTH handler handles at a
        // forced drop too (the supervisor dropping this future), so the
        // release is NEVER V8-GC-quantized (NODE-3).
        let sink_slot = Arc::new(Mutex::new(Some(Arc::new(responses))));
        let requests_slot = Arc::new(tokio::sync::Mutex::new(Some(requests)));
        let args = DuplexHandlerArgs {
            stream: JsRequestStream {
                inner: requests_slot.clone(),
                caller_origin: ctx.caller_origin,
                call_id: ctx.call_id,
                deadline_ns: ctx.deadline_ns,
                headers: Arc::new(ctx.headers),
            },
            sink: JsResponseSink {
                inner: sink_slot.clone(),
            },
        };
        let _release = JsHandleRelease::both(sink_slot.clone(), requests_slot);
        let (tx, rx) = tokio::sync::oneshot::channel::<napi::Result<Promise<Buffer>>>();
        let status = self.tsfn.call_with_return_value(
            args,
            ThreadsafeFunctionCallMode::NonBlocking,
            move |ret: napi::Result<Promise<Buffer>>, _env| {
                let _ = tx.send(ret);
                napi::Result::Ok(())
            },
        );
        if status != napi::Status::Ok {
            return Err(RpcHandlerError::Internal(format!(
                "TSFN enqueue failed: {status:?}"
            )));
        }
        // Single deadline spans both TSFN dispatch and Promise
        // resolution — see the equivalent comment in the
        // client-streaming bridge.
        let deadline = crate::common::deadline_after(self.timeout);
        let promise = match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(Ok(p))) => p,
            Ok(Ok(Err(e))) => return Err(synchronous_throw("JS duplex handler", &e)),
            Ok(Err(_)) => {
                return Err(RpcHandlerError::Internal(
                    "JS duplex callback channel disconnected".into(),
                ))
            }
            Err(_) => {
                return Err(RpcHandlerError::Internal(format!(
                    "JS duplex handler did not dispatch within {} ms",
                    self.timeout.as_millis()
                )))
            }
        };
        let settled = tokio::time::timeout_at(deadline, promise).await;
        // See the streaming handler: drop the sink as soon as the
        // handler is done with it, so the fold's terminal frame does
        // not wait on a garbage collection.
        drop(sink_slot.lock().take());
        match settled {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => {
                if let Some((code, body)) = js_app_error(&e) {
                    return Err(RpcHandlerError::Application {
                        code,
                        message: body,
                    });
                }
                Err(RpcHandlerError::Internal(
                    crate::js_promise::failure_reason("JS duplex handler", &e, |e| {
                        format!("JS duplex handler promise rejected: {e}")
                    }),
                ))
            }
            Err(_) => Err(RpcHandlerError::Internal(format!(
                "JS duplex handler did not resolve within {} ms",
                self.timeout.as_millis()
            ))),
        }
    }
}

// ============================================================================
// MeshRpc — the public envelope class.
//
// Constructed via `MeshRpc.fromMesh(mesh)` (matches the compute
// binding's `DaemonRuntime.fromMesh` shape). One MeshRpc per live
// NetMesh; calls share the underlying MeshNode's RPC plumbing.
// ============================================================================

/// nRPC envelope around a [`crate::NetMesh`]. One instance per
/// live mesh.
#[napi]
pub struct MeshRpc {
    /// Shared with the parent NetMesh — no second socket, no second
    /// handshake table.
    ///
    /// Behind a lock so `close()` can release it from any thread while
    /// methods clone out. `None` once closed. A `#[napi]` class is
    /// GC-finalized rather than scope-dropped, so without an explicit
    /// release this clone kept `NetMesh.shutdown()` — which needs sole
    /// ownership of the node — failing until V8 got around to it. Same
    /// arrangement, and the same reason, as `CapabilityGateway`.
    node: Mutex<Option<Arc<MeshNode>>>,
    /// The runtime the parent `NetMesh` was created on.
    ///
    /// `serve_rpc*` is synchronous but spawns an inbound-event
    /// bridge with a bare `tokio::spawn`, and every `serve*` below
    /// is a sync `#[napi]` method — so it runs on the JS thread,
    /// which is not a Tokio worker. Asking for `Handle::current()`
    /// there panics "there is no reactor running"; that was the
    /// defect. We carry the mesh's own handle instead and enter it
    /// for the duration of registration, so the bridge task lands
    /// on the same runtime as the rest of the mesh.
    runtime: tokio::runtime::Handle,
}

#[napi]
impl MeshRpc {
    /// Build a MeshRpc against an existing NetMesh. Cheap
    /// (`Arc::clone` on the inner MeshNode) — call once per
    /// mesh and reuse.
    #[napi(factory)]
    pub fn from_mesh(mesh: &crate::NetMesh) -> Result<MeshRpc> {
        let node = mesh.node_arc_clone()?;
        let runtime = mesh.runtime_handle();
        Ok(MeshRpc {
            node: Mutex::new(Some(node)),
            runtime,
        })
    }

    /// Release this envelope's reference to the mesh node so
    /// [`NetMesh.shutdown`] can take sole ownership.
    ///
    /// Call it before `mesh.shutdown()`. Idempotent. Afterwards every
    /// operation on this `MeshRpc` throws `nrpc:closed`; already-issued
    /// `ServeHandle`s keep working until their own `close()`, because
    /// they hold the registration, not this envelope.
    ///
    /// Without this there was no way to release the reference at all —
    /// `shutdown()` failed with "outstanding references exist" until
    /// V8 finalized the class, which is on no schedule the caller
    /// controls.
    #[napi]
    pub fn close(&self) {
        let _ = self.node.lock().take();
    }

    /// `true` once [`Self::close`] has been called.
    #[napi(getter)]
    pub fn is_closed(&self) -> bool {
        self.node.lock().is_none()
    }

    /// The node, or the typed error a closed envelope owes its caller.
    fn node(&self) -> Result<Arc<MeshNode>> {
        self.node
            .lock()
            .clone()
            .ok_or_else(|| nrpc_err("closed", "MeshRpc has been closed"))
    }

    // ---- serve ----------------------------------------------------------

    /// Register `handler` on `service`. Returns a [`ServeHandle`]
    /// whose `close()` unregisters; in-flight handlers continue
    /// to completion after close.
    ///
    /// Handler shape: `(req: Buffer) => Promise<Buffer>`. Sync
    /// handlers can `Promise.resolve(buf)` or simply be declared
    /// `async`.
    ///
    /// `handlerTimeoutMs` caps the per-call wait for the JS
    /// handler — defaults to 60 000 (60s). A wedged handler past
    /// the cap surfaces to the caller as `RpcStatus::Internal`
    /// "JS handler did not respond within N ms" so the in-flight
    /// slot doesn't leak. Pass 0 to disable the cap (not
    /// recommended — a stuck handler holds a runtime worker
    /// indefinitely).
    #[napi]
    pub fn serve(
        &self,
        service: String,
        handler: Function<'_, Buffer, Promise<Buffer>>,
        handler_timeout_ms: Option<u32>,
    ) -> Result<ServeHandle> {
        let tsfn: RpcHandlerTsfn = handler.build_threadsafe_function().build()?;
        let timeout = match handler_timeout_ms {
            Some(0) => crate::common::UNCAPPED_WAIT,
            Some(ms) => Duration::from_millis(ms as u64),
            None => DEFAULT_HANDLER_TIMEOUT,
        };
        let rust_handler = Arc::new(NodeRpcHandler { tsfn, timeout });
        // See `MeshRpc::runtime`: registration spawns, this method
        // does not run on a runtime, so name the mesh's own.
        let _enter = self.runtime.enter();
        let inner = self
            .node()?
            .serve_rpc(&service, rust_handler)
            .map_err(|e| nrpc_err("serve_failed", e))?;
        Ok(ServeHandle::registered(
            &self.node()?,
            inner,
            self.runtime.clone(),
        ))
    }

    // ---- call -----------------------------------------------------------

    /// Reserve a fresh cancel token. Pass on a subsequent call
    /// via `opts.cancelToken`; later, call
    /// [`MeshRpc.cancel_call`] from anywhere to abort the in-
    /// flight call. Tokens are monotonically-increasing,
    /// process-global, never reused — an unused reservation is
    /// harmless (the SDK only allocates a registry entry on the
    /// first paired register or cancel).
    ///
    /// Delegates to the substrate's [`MeshNode::reserve_cancel_token`]
    /// (v3 / C-S1).
    #[napi]
    pub fn reserve_cancel_token(&self) -> Result<BigInt> {
        Ok(BigInt::from(self.node()?.reserve_cancel_token()))
    }

    /// Abort the in-flight call associated with `token`.
    /// Idempotent — no-op if the token was never used, the call
    /// already finished, or `token == 0`. Triggers CANCEL on the
    /// wire via the substrate's per-call-shape Drop guards; the
    /// awaiting `call` / `callService` rejects with
    /// `nrpc:cancelled:`, streaming entries observe EOF on their
    /// next pull.
    ///
    /// Delegates to the substrate's [`MeshNode::cancel`] (v3 /
    /// C-S1) — the napi binding no longer owns a local cancel
    /// registry.
    #[napi]
    pub fn cancel_call(&self, token: BigInt) -> Result<()> {
        let token = crate::common::bigint_u64(token)?;
        self.node()?.cancel(token);
        Ok(())
    }

    /// Direct-addressed unary call. Caller specifies
    /// `targetNodeId`; the SDK does NOT consult the capability
    /// index. Returns the response body as a Buffer; throws
    /// `nrpc:*` on error.
    #[napi]
    pub async fn call(
        &self,
        target_node_id: BigInt,
        service: String,
        #[napi(ts_arg_type = "Buffer")] request: crate::common::JsBytes,
        opts: Option<CallOptions>,
    ) -> Result<Buffer> {
        let target = crate::common::bigint_u64(target_node_id)?;
        let inner_opts = opts.unwrap_or_default().into_inner()?;
        let req_bytes = request.into_bytes();
        // cancel_token lives on inner_opts; substrate handles cancel
        // uniformly across shapes. RpcError::Cancelled maps to
        // `nrpc:cancelled:` via the error-kind table.
        self.node()?
            .call(target, &service, req_bytes, inner_opts)
            .await
            .map(|reply| Buffer::from(reply.body.as_ref()))
            .map_err(nrpc_err_from_inner)
    }

    /// Service-discovery unary call. Resolves `service` against
    /// the local capability index (`nrpc:<service>` tags),
    /// applies the routing policy (default RoundRobin), calls.
    #[napi]
    pub async fn call_service(
        &self,
        service: String,
        #[napi(ts_arg_type = "Buffer")] request: crate::common::JsBytes,
        opts: Option<CallOptions>,
    ) -> Result<Buffer> {
        let inner_opts = opts.unwrap_or_default().into_inner()?;
        let req_bytes = request.into_bytes();
        self.node()?
            .call_service(&service, req_bytes, inner_opts)
            .await
            .map(|reply| Buffer::from(reply.body.as_ref()))
            .map_err(nrpc_err_from_inner)
    }

    // ---- streaming ------------------------------------------------------

    /// Open a streaming-response call. Returns an [`RpcStream`];
    /// drain via `await stream.next()` until it returns `null`.
    /// Drop / `close()` emits CANCEL to the server.
    #[napi]
    pub async fn call_streaming(
        &self,
        target_node_id: BigInt,
        service: String,
        #[napi(ts_arg_type = "Buffer")] request: crate::common::JsBytes,
        opts: Option<CallOptions>,
    ) -> Result<RpcStream> {
        let target = crate::common::bigint_u64(target_node_id)?;
        let opts = opts.unwrap_or_default().into_inner()?;
        let inner = self
            .node()?
            .call_streaming(target, &service, request.into_bytes(), opts)
            .await
            .map_err(nrpc_err_from_inner)?;
        let flow_controlled_cached = inner.flow_controlled();
        Ok(RpcStream {
            inner: Arc::new(tokio::sync::Mutex::new(Some(inner))),
            flow_controlled_cached,
            org_errors: false,
        })
    }

    /// Capability-routed streaming call. Resolves `service`
    /// against the local capability index (`nrpc:<service>` tags),
    /// applies the routing policy + cap-auth gate that
    /// `callService` enforces, then opens the streaming call.
    ///
    /// Use this — not `callStreaming` — for any streaming tool
    /// invocation (`callToolStreaming`) so the cap-auth gate is
    /// honored. Returns an [`RpcStream`] with the same drain /
    /// cancel semantics as `callStreaming`.
    #[napi]
    pub async fn call_service_streaming(
        &self,
        service: String,
        #[napi(ts_arg_type = "Buffer")] request: crate::common::JsBytes,
        opts: Option<CallOptions>,
    ) -> Result<RpcStream> {
        let opts = opts.unwrap_or_default().into_inner()?;
        let inner = self
            .node()?
            .call_service_streaming(&service, request.into_bytes(), opts)
            .await
            .map_err(nrpc_err_from_inner)?;
        let flow_controlled_cached = inner.flow_controlled();
        Ok(RpcStream {
            inner: Arc::new(tokio::sync::Mutex::new(Some(inner))),
            flow_controlled_cached,
            org_errors: false,
        })
    }

    // ---- sensed (S2 / completion plan B1) ------------------------------

    /// `callService`, with the target chosen using an exact-provider readiness
    /// capture of `nrpc:<service>` (from `SensingWatch.snapshot()`). The Rust
    /// SDK's own sensed call runs underneath:
    /// - the candidates are authorized exactly as `callService` authorizes
    ///   them;
    /// - the best-ranked viable one is called, otherwise the routing policy
    ///   chooses among the unverdicted ones;
    /// - nothing is pruned, and the target is invoked once, never retried.
    ///
    /// A snapshot of another capability is no evidence.
    ///
    /// Synchronous with a `PromiseRaw` so the request bytes and the snapshot
    /// are copied on the JS thread before anything awaits.
    #[cfg(feature = "org")]
    #[napi]
    pub fn call_service_sensed<'env>(
        &self,
        env: &'env Env,
        service: String,
        #[napi(ts_arg_type = "Buffer")] request: crate::common::JsBytes,
        readiness: &crate::sensing::SensingSnapshot,
        opts: Option<CallOptions>,
    ) -> Result<PromiseRaw<'env, Buffer>> {
        let inner_opts = opts.unwrap_or_default().into_inner()?;
        let payload = request.into_bytes();
        let readiness = readiness.inner.clone();
        let node = self.node()?;
        env.spawn_future(async move {
            net_sdk::mesh_rpc::call_service_sensed_on_node(
                &node, &service, payload, inner_opts, &readiness,
            )
            .await
            .map(|reply| Buffer::from(reply.body.as_ref()))
            .map_err(nrpc_err_from_inner)
        })
    }

    /// The streaming form of `callServiceSensed`.
    #[cfg(feature = "org")]
    #[napi]
    pub fn call_service_streaming_sensed<'env>(
        &self,
        env: &'env Env,
        service: String,
        #[napi(ts_arg_type = "Buffer")] request: crate::common::JsBytes,
        readiness: &crate::sensing::SensingSnapshot,
        opts: Option<CallOptions>,
    ) -> Result<PromiseRaw<'env, RpcStream>> {
        let opts = opts.unwrap_or_default().into_inner()?;
        let payload = request.into_bytes();
        let readiness = readiness.inner.clone();
        let node = self.node()?;
        env.spawn_future(async move {
            let inner = net_sdk::mesh_rpc::call_service_streaming_sensed_on_node(
                &node, &service, payload, opts, &readiness,
            )
            .await
            .map_err(nrpc_err_from_inner)?;
            let flow_controlled_cached = inner.flow_controlled();
            Ok(RpcStream {
                inner: Arc::new(tokio::sync::Mutex::new(Some(inner))),
                flow_controlled_cached,
                org_errors: false,
            })
        })
    }

    // ---- ABI 0x0002 client-streaming + duplex callers (B9-1) ----

    /// Open a client-streaming call. Push chunks via
    /// `call.send(buf)`, then `call.finish()` to await the
    /// terminal response. The initial REQUEST is published
    /// lazily on the first `send` (or on `finish` for the
    /// degenerate zero-send path).
    #[napi(js_name = "callClientStream")]
    pub async fn call_client_stream(
        &self,
        target_node_id: BigInt,
        service: String,
        opts: Option<CallOptions>,
    ) -> Result<ClientStreamCall> {
        let target = crate::common::bigint_u64(target_node_id)?;
        let opts = opts.unwrap_or_default().into_inner()?;
        let inner = self
            .node()?
            .call_client_stream(target, &service, opts)
            .await
            .map_err(nrpc_err_from_inner)?;
        let call_id_cached = inner.call_id();
        let flow_controlled_cached = inner.flow_controlled();
        Ok(ClientStreamCall {
            inner: Arc::new(tokio::sync::Mutex::new(Some(inner))),
            call_id_cached,
            flow_controlled_cached,
            close_notify: Arc::new(tokio::sync::Notify::new()),
            org_errors: false,
        })
    }

    /// Open a duplex call. Both `requestWindowInitial` (upload
    /// flow control) and `streamWindowInitial` (download flow
    /// control) on `CallOptions` are independently opt-in.
    #[napi(js_name = "callDuplex")]
    pub async fn call_duplex(
        &self,
        target_node_id: BigInt,
        service: String,
        opts: Option<CallOptions>,
    ) -> Result<DuplexCall> {
        let target = crate::common::bigint_u64(target_node_id)?;
        let opts = opts.unwrap_or_default().into_inner()?;
        let inner = self
            .node()?
            .call_duplex(target, &service, opts)
            .await
            .map_err(nrpc_err_from_inner)?;
        let call_id_cached = inner.call_id();
        let flow_controlled_cached = inner.flow_controlled();
        Ok(DuplexCall {
            inner: Arc::new(tokio::sync::Mutex::new(Some(inner))),
            call_id_cached,
            flow_controlled_cached,
            close_notify: Arc::new(tokio::sync::Notify::new()),
        })
    }

    // ---- ABI 0x0002 server-side serves (B9-2) ----

    /// Register a client-streaming handler. JS signature:
    /// `(stream: JsRequestStream) => Promise<Buffer>`.
    ///
    /// Drain inbound chunks via `await stream.next()` (returns
    /// `null` on EOF). Return the terminal response Buffer.
    /// Throw `new Error("nrpc:app_error:0x<code>:<body>")` to
    /// signal a typed Application status (same convention as
    /// `serve`).
    #[napi(js_name = "serveClientStream")]
    pub fn serve_client_stream(
        &self,
        service: String,
        handler: Function<'_, JsRequestStream, Promise<Buffer>>,
    ) -> Result<ServeHandle> {
        let tsfn: ClientStreamingHandlerTsfn = handler.build_threadsafe_function().build()?;
        let inner_handler = Arc::new(NodeClientStreamingRpcHandler {
            tsfn,
            timeout: DEFAULT_HANDLER_TIMEOUT,
        });
        let _enter = self.runtime.enter();
        let inner = self
            .node()?
            .serve_rpc_client_stream(&service, inner_handler)
            .map_err(|e| nrpc_err("serve_failed", format!("{e}")))?;
        Ok(ServeHandle::registered(
            &self.node()?,
            inner,
            self.runtime.clone(),
        ))
    }

    /// Register a duplex handler. JS signature:
    /// `(args: [JsRequestStream, JsResponseSink]) => Promise<void>`.
    /// JS destructures the args:
    ///
    ///   ```js
    ///   mesh.serveDuplex("svc", async ([stream, sink]) => {
    ///     while (true) {
    ///       const chunk = await stream.next();
    ///       if (chunk === null) break;
    ///       sink.send(Buffer.concat([Buffer.from("echo:"), chunk]));
    ///     }
    ///   });
    ///   ```
    // `ts_args_type` because `DuplexHandlerArgs` has hand-written napi impls
    // rather than being a `#[napi(object)]`, so napi-rs emitted its
    // `TypeName` into index.d.ts with no declaration behind it:
    //
    //   index.d.ts(2060,47): error TS2304: Cannot find name 'DuplexHandlerArgs'.
    //
    // The tuple below is what `ToNapiValue` actually builds — a JS array
    // `[stream, sink]` — so this also documents the destructuring the doc
    // example above shows, instead of an opaque name.
    #[napi(
        js_name = "serveDuplex",
        ts_args_type = "service: string, handler: (args: [JsRequestStream, JsResponseSink]) => Promise<Buffer>"
    )]
    pub fn serve_duplex(
        &self,
        service: String,
        handler: Function<'_, DuplexHandlerArgs, Promise<Buffer>>,
    ) -> Result<ServeHandle> {
        let tsfn: DuplexHandlerTsfn = handler.build_threadsafe_function().build()?;
        let inner_handler = Arc::new(NodeDuplexRpcHandler {
            tsfn,
            timeout: DEFAULT_HANDLER_TIMEOUT,
        });
        let _enter = self.runtime.enter();
        let inner = self
            .node()?
            .serve_rpc_duplex(&service, inner_handler)
            .map_err(|e| nrpc_err("serve_failed", format!("{e}")))?;
        Ok(ServeHandle::registered(
            &self.node()?,
            inner,
            self.runtime.clone(),
        ))
    }

    /// Register a server-streaming handler. JS signature:
    /// `(args: [Buffer, JsResponseSink]) => Promise<Buffer>`. The
    /// handler receives the request body + a sink to push chunks
    /// into; the Promise resolving (any Buffer value, ignored) is
    /// the "handler done" signal — substrate emits the terminal
    /// frame at that point.
    ///
    /// JS destructures the args:
    ///
    ///   ```js
    ///   mesh.serveStreaming("svc", async ([req, sink]) => {
    ///     for (const chunk of generateChunks(req)) {
    ///       sink.send(chunk)
    ///     }
    ///     return Buffer.alloc(0)
    ///   });
    ///   ```
    ///
    /// Wired underneath `serveToolStreaming` in the TS layer so AI
    /// tools can emit progress / delta / result envelopes
    /// incrementally.
    // Same as `serveDuplex` above: `StreamingHandlerArgs` has hand-written
    // napi impls, so index.d.ts named a type it never declared —
    //
    //   index.d.ts(2084,50): error TS2304: Cannot find name 'StreamingHandlerArgs'.
    //
    // — and the tuple is the `[req, sink]` array `ToNapiValue` builds.
    #[napi(
        js_name = "serveStreaming",
        ts_args_type = "service: string, handler: (args: [Buffer, JsResponseSink]) => Promise<Buffer>"
    )]
    pub fn serve_streaming(
        &self,
        service: String,
        handler: Function<'_, StreamingHandlerArgs, Promise<Buffer>>,
    ) -> Result<ServeHandle> {
        let tsfn: StreamingHandlerTsfn = handler.build_threadsafe_function().build()?;
        let inner_handler = Arc::new(NodeStreamingRpcHandler {
            tsfn,
            timeout: DEFAULT_HANDLER_TIMEOUT,
        });
        let _enter = self.runtime.enter();
        let inner = self
            .node()?
            .serve_rpc_streaming(&service, inner_handler)
            .map_err(|e| nrpc_err("serve_failed", format!("{e}")))?;
        Ok(ServeHandle::registered(
            &self.node()?,
            inner,
            self.runtime.clone(),
        ))
    }

    // ---- serve with checks ---------------------------------------------

    /// [`Self::serve`] that checks bodies against the description this
    /// node declared for `service`: each request before the handler runs
    /// (`checkRequests`), each reply before it is sent (`checkReplies`).
    ///
    /// A request that fails is answered with status `0x8002` and the
    /// handler does not run. A reply that fails is withheld and answered
    /// with status `0x8003`. Both carry a body that begins
    /// `net-schema-violation:`.
    ///
    /// Throws, registering nothing, when the service is not described, its
    /// description names a codec other than JSON, or it has no schema for
    /// a direction asked for.
    #[napi]
    pub fn serve_validated(
        &self,
        service: String,
        check_requests: bool,
        check_replies: bool,
        handler: Function<'_, Buffer, Promise<Buffer>>,
        handler_timeout_ms: Option<u32>,
    ) -> Result<ServeHandle> {
        let node = self.node()?;
        let checks = InnerChecks {
            requests: check_requests,
            replies: check_replies,
        };
        let validator = local_validator(&node, &service, checks)?;
        let tsfn: RpcHandlerTsfn = handler.build_threadsafe_function().build()?;
        let timeout = match handler_timeout_ms {
            Some(0) => crate::common::UNCAPPED_WAIT,
            Some(ms) => Duration::from_millis(ms as u64),
            None => DEFAULT_HANDLER_TIMEOUT,
        };
        let bridge: Arc<dyn RpcHandler> = Arc::new(NodeRpcHandler { tsfn, timeout });
        let checked = ValidatingHandler::new(bridge, validator, checks)
            .map_err(|e| nrpc_err("validate_failed", e))?;
        let _enter = self.runtime.enter();
        let inner = node
            .serve_rpc(&service, Arc::new(checked))
            .map_err(|e| nrpc_err("serve_failed", e))?;
        Ok(ServeHandle::registered(&node, inner, self.runtime.clone()))
    }

    /// [`Self::serve_streaming`] that checks bodies against the
    /// description this node declared for `service`: the request before
    /// the handler runs, and every item before it is queued. The response
    /// schema describes one item.
    ///
    /// The first item that fails is withheld with every item after it
    /// (`sink.send` reports `false`), and the stream ends with status
    /// `0x8003`. Refused at registration as [`Self::serve_validated`] is.
    #[napi(
        js_name = "serveStreamingValidated",
        ts_args_type = "service: string, checkRequests: boolean, checkReplies: boolean, handler: (args: [Buffer, JsResponseSink]) => Promise<Buffer>"
    )]
    pub fn serve_streaming_validated(
        &self,
        service: String,
        check_requests: bool,
        check_replies: bool,
        handler: Function<'_, StreamingHandlerArgs, Promise<Buffer>>,
    ) -> Result<ServeHandle> {
        let node = self.node()?;
        let checks = InnerChecks {
            requests: check_requests,
            replies: check_replies,
        };
        let validator = local_validator(&node, &service, checks)?;
        let tsfn: StreamingHandlerTsfn = handler.build_threadsafe_function().build()?;
        let bridge: Arc<dyn RpcStreamingHandler> = Arc::new(NodeStreamingRpcHandler {
            tsfn,
            timeout: DEFAULT_HANDLER_TIMEOUT,
        });
        let checked = ValidatingStreamingHandler::new(bridge, validator, checks)
            .map_err(|e| nrpc_err("validate_failed", e))?;
        let _enter = self.runtime.enter();
        let inner = node
            .serve_rpc_streaming(&service, Arc::new(checked))
            .map_err(|e| nrpc_err("serve_failed", format!("{e}")))?;
        Ok(ServeHandle::registered(&node, inner, self.runtime.clone()))
    }

    /// A validator compiled from what `nodeId` announced about its
    /// `service`. Throws when that node is not known to announce the
    /// service, or when what is held of its description is not whole yet:
    /// checking against half a description would pass bodies the whole
    /// one rejects.
    #[napi]
    pub fn service_validator(&self, node_id: BigInt, service: String) -> Result<ServiceValidator> {
        let announced = self
            .node()?
            .service_descriptor(bigint_node_id(node_id)?, &service)
            .ok_or_else(|| {
                nrpc_err(
                    "validate_failed",
                    format!("that node is not known to announce `{service}`"),
                )
            })?;
        InnerServiceValidator::from_announced(&service, &announced)
            .map(|inner| ServiceValidator {
                inner: Arc::new(inner),
            })
            .map_err(|e| nrpc_err("validate_failed", e))
    }

    // ---- discovery ------------------------------------------------------

    /// All node ids currently advertising `nrpc:<service>` in the
    /// local capability index. Useful for diagnostics + custom
    /// caller-side routing logic. Returns BigInt array (each
    /// node id is a 64-bit value).
    #[napi]
    pub fn find_service_nodes(&self, service: String) -> Result<Vec<BigInt>> {
        Ok(self
            .node()?
            .find_service_nodes(&service)
            .into_iter()
            .map(BigInt::from)
            .collect())
    }

    // ---- service descriptions -------------------------------------------

    /// Declare what `service` says about itself: its request and
    /// response schemas (JSON Schema, as text), its codec and a
    /// contract version. Announced with the service for as long as it
    /// is served publicly, until `close()` on the returned handle or
    /// the mesh's `shutdown()`. Describing and serving are independent:
    /// either may come first.
    ///
    /// A description is this provider's claim. Nothing checks a request
    /// or a reply against it.
    ///
    /// Throws `nrpc:describe_failed` when the description is malformed
    /// or over a limit, the service is already described, or this
    /// node's announcement with it would be refused.
    #[napi]
    pub fn describe_service(
        &self,
        service: String,
        descriptor: ServiceDescriptorJs,
    ) -> Result<ServiceDescription> {
        let node = self.node()?;
        let inner = node
            .describe_service(&service, descriptor.into())
            .map_err(|e| nrpc_err("describe_failed", e))?;
        Ok(ServiceDescription::held(&node, inner))
    }

    /// What `nodeId` announces about its `service`, or `null` when it
    /// is not known to announce the service at all. A service announced
    /// with no description has every field unset.
    #[napi]
    pub fn service_descriptor(
        &self,
        node_id: BigInt,
        service: String,
    ) -> Result<Option<AnnouncedServiceJs>> {
        let node_id = bigint_node_id(node_id)?;
        Ok(self
            .node()?
            .service_descriptor(node_id, &service)
            .map(Into::into))
    }

    /// What each provider of `service` announces about it, by node id.
    /// Providers that disagree are reported as they are, never merged.
    #[napi]
    pub fn service_descriptors(&self, service: String) -> Result<Vec<ProviderServiceJs>> {
        Ok(self
            .node()?
            .service_descriptors(&service)
            .into_iter()
            .map(|(node_id, announced)| ProviderServiceJs {
                node_id: BigInt::from(node_id),
                service: announced.into(),
            })
            .collect())
    }

    /// Every service `nodeId` announces, by name, with what each
    /// declares.
    #[napi]
    pub fn node_services(&self, node_id: BigInt) -> Result<Vec<NamedServiceJs>> {
        let node_id = bigint_node_id(node_id)?;
        Ok(self
            .node()?
            .node_services(node_id)
            .into_iter()
            .map(|(name, announced)| NamedServiceJs {
                name,
                service: announced.into(),
            })
            .collect())
    }

    // ---- observer + metrics (S2-A1) ------------------------------------

    /// Install (pass a function) or clear (pass `null` /
    /// `undefined`) the caller-side nRPC observer. Replaces any
    /// previously-installed observer.
    ///
    /// The callback fires synchronously from the substrate's
    /// dispatch task on every completed outbound RPC. The TSFN
    /// crosses the napi boundary in `NonBlocking` mode — if the
    /// JS event loop is wedged and the queue fills, events are
    /// **dropped**, not buffered. Callbacks must therefore be
    /// cheap: push into a queue or ring buffer for slow
    /// consumers, do not do work inline.
    ///
    /// v1 emits only `direction === "outbound"` events; the
    /// substrate's server-side hook is a planned follow-up.
    ///
    /// A throwing observer, or an `async` one whose Promise rejects, is
    /// contained here (reported on stderr) rather than escalated to an
    /// `uncaughtException` / unhandled rejection (NCALL-03). The typed
    /// `TypedMeshRpc.setObserver` wrapper isolates it before this layer
    /// and reports through `process.emitWarning`.
    #[napi(ts_args_type = "observer?: ((arg: RpcCallEventJs) => void) | undefined | null")]
    pub fn set_observer(
        &self,
        observer: Option<Function<'_, RpcCallEventJs, ObserverReturn>>,
    ) -> Result<()> {
        match observer {
            Some(f) => {
                let tsfn: RpcObserverTsfn = f
                    .build_threadsafe_function()
                    .max_queue_size::<OBSERVER_QUEUE>()
                    .build()?;
                // Same defect as the serve seams, one method over:
                // `ObserverChannel::install` spawns a drain task, and
                // this is a sync `#[napi]` method with no current
                // runtime. Use the mesh's handle, not `current()`.
                let handle = &self.runtime;
                let channel =
                    ::net::adapter::net::cortex::ObserverChannel::install(handle, move |evt| {
                        let js_evt = RpcCallEventJs::from(evt.as_ref());
                        // NCALL-03: `call_with_return_value`, not `call`.
                        // A plain `call` leaves a JS throw pending, and
                        // napi-rs then routes it to `napi_fatal_exception`
                        // — an `uncaughtException` that ends the process
                        // by default, for a telemetry callback. The
                        // return-value variant takes the exception out of
                        // the env and hands it to this closure, which
                        // reports it and returns `Ok`. A returned Promise
                        // is converted to a napi `Promise`, which chains
                        // its own `catch` — so an `async` observer's
                        // rejection is consumed instead of surfacing as
                        // an unhandled rejection.
                        let status = tsfn.call_with_return_value(
                            js_evt,
                            ThreadsafeFunctionCallMode::NonBlocking,
                            |ret: napi::Result<ObserverReturn>, _env| {
                                // Same trail as the compute bridge's
                                // contained JS throws (`compute.rs`).
                                if let Err(e) = ret {
                                    eprintln!("nRPC observer callback threw (contained): {e}");
                                }
                                // Dropping a converted Promise is fine: its
                                // `catch` is already attached.
                                Ok(())
                            },
                        );
                        // The bounded TSFN is a second drop point after the
                        // substrate channel; count it in the same counter so
                        // `observerDroppedTotal` reports every lost event
                        // (cubic review of PR #1228).
                        if status == napi::Status::QueueFull {
                            ::net::adapter::net::cortex::rpc_observer::OBSERVER_DROPPED_TOTAL
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    });
                let obs: Arc<dyn RpcObserver> = Arc::new(channel);
                self.node()?.set_rpc_observer(Some(obs));
            }
            None => {
                self.node()?.set_rpc_observer(None);
            }
        }
        Ok(())
    }

    /// Snapshot the per-service nRPC metrics registry. Cheap —
    /// one DashMap iteration plus one atomic-load for the
    /// process-global observer-drop counter. Safe to call on
    /// every Prometheus scrape. The returned object is a plain
    /// JS POD (BigInts for u64 fields); read fields directly or
    /// feed into your own exporter.
    #[napi]
    pub fn metrics_snapshot(&self) -> Result<RpcMetricsSnapshotJs> {
        Ok(RpcMetricsSnapshotJs::build(
            &self.node()?.rpc_metrics_snapshot(),
        ))
    }
}

// ============================================================================
// Tests for the pure-logic helpers — error mapping. Following the
// `bindings/node/src/common.rs` convention: napi `Error::Drop` calls
// Node-provided FFI symbols not available in standalone `cargo
// test`, so we test only the pre-Error logic.
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use ::net::adapter::net::mesh_rpc::CodecDirection;

    /// `nrpc_err_from_inner` produces the documented stable kind
    /// segment for each `RpcError` variant. Pinned because the
    /// JS-side wrapper at `@net-mesh/core/errors` matches on the
    /// kind segment to throw typed exceptions — silently changing
    /// a kind name would break every TS consumer's catch block.
    #[test]
    fn nrpc_err_kind_segments_are_stable() {
        // Build a string the way `Error::from_reason` would — we
        // can't actually construct the napi Error in a cargo test
        // (its Drop calls Node), but the format string is what
        // the JS wrapper sees.
        let format_kind = |err: InnerRpcError| -> String {
            match err {
                InnerRpcError::NoRoute { target, reason } => {
                    format!("{ERR_NRPC_PREFIX}no_route: target=0x{target:x} reason={reason}")
                }
                InnerRpcError::Timeout { elapsed_ms } => {
                    format!("{ERR_NRPC_PREFIX}timeout: elapsed_ms={elapsed_ms}")
                }
                InnerRpcError::ServerError { status, message, .. } => {
                    format!(
                        "{ERR_NRPC_PREFIX}server_error: status=0x{status:04x} message={message}"
                    )
                }
                InnerRpcError::Transport(e) => format!("{ERR_NRPC_PREFIX}transport: {e}"),
                InnerRpcError::Codec { direction, message } => {
                    let dir = match direction {
                        CodecDirection::Encode => "codec_encode",
                        CodecDirection::Decode => "codec_decode",
                    };
                    format!("{ERR_NRPC_PREFIX}{dir}: {message}")
                }
                InnerRpcError::CapabilityDenied { target, capability } => format!(
                    "{ERR_NRPC_PREFIX}capability_denied: target=0x{target:x} capability={capability}"
                ),
                InnerRpcError::Cancelled => format!("{ERR_NRPC_PREFIX}cancelled: call cancelled"),
            }
        };

        assert!(format_kind(InnerRpcError::NoRoute {
            target: 0xABCD,
            reason: "x".into(),
        })
        .starts_with("nrpc:no_route:"));
        assert!(
            format_kind(InnerRpcError::Timeout { elapsed_ms: 100 }).starts_with("nrpc:timeout:")
        );
        assert!(format_kind(InnerRpcError::ServerError {
            status: 0x4001,
            message: "x".into(),
            headers: vec![],
        })
        .starts_with("nrpc:server_error:"));
        assert!(format_kind(InnerRpcError::Codec {
            direction: CodecDirection::Encode,
            message: "x".into(),
        })
        .starts_with("nrpc:codec_encode:"));
        assert!(format_kind(InnerRpcError::Codec {
            direction: CodecDirection::Decode,
            message: "x".into(),
        })
        .starts_with("nrpc:codec_decode:"));
    }

    /// `CallOptions::into_inner` round-trips deadline_ms +
    /// stream_window_initial; missing fields default to None.
    #[test]
    fn call_options_into_inner_round_trips_fields() {
        let opts = CallOptions {
            deadline_ms: Some(500),
            stream_window_initial: Some(8),
            request_window_initial: None,
            cancel_token: None,
            request_headers: None,
        };
        let inner = opts.into_inner().expect("valid options");
        assert!(inner.deadline.is_some(), "deadline must be Some when set");
        assert_eq!(inner.stream_window_initial, Some(8));
        assert!(
            inner.request_headers.is_empty(),
            "no headers expected when None"
        );

        let empty = CallOptions::default().into_inner().expect("valid options");
        assert!(empty.deadline.is_none());
        assert!(empty.stream_window_initial.is_none());
        assert!(empty.request_headers.is_empty());
    }

    /// Phase 9b: `request_headers` plumb through to the substrate's
    /// `InnerCallOptions::request_headers`. The dispatch path (in
    /// substrate) appends these to the `RpcRequestPayload.headers`
    /// vector — pinned by the substrate's mesh_rpc_where end-to-end
    /// test. This unit test pins the binding-side encode contract:
    /// JS `[{ name, value: Buffer }, ...]` → Rust `Vec<(String,
    /// Vec<u8>)>` byte-equal.
    #[test]
    fn call_options_request_headers_plumb_through() {
        let opts = CallOptions {
            deadline_ms: None,
            stream_window_initial: None,
            request_window_initial: None,
            cancel_token: None,
            request_headers: Some(vec![
                RpcRequestHeader {
                    name: "net-where".into(),
                    value: Buffer::from(b"json".as_slice()),
                },
                RpcRequestHeader {
                    name: "cyberdeck-x-tenant".into(),
                    value: Buffer::from(b"acme".as_slice()),
                },
            ]),
        };
        let inner = opts.into_inner().expect("valid options");
        assert_eq!(inner.request_headers.len(), 2);
        assert_eq!(inner.request_headers[0].0, "net-where");
        assert_eq!(inner.request_headers[0].1, b"json");
        assert_eq!(inner.request_headers[1].0, "cyberdeck-x-tenant");
        assert_eq!(inner.request_headers[1].1, b"acme");
    }

    /// `parse_js_app_error` parses canonical
    /// `nrpc:app_error:0x<code>:<body>` and surfaces the
    /// (code, body) pair the SDK expects for
    /// RpcHandlerError::Application. Pinned because the JS-side
    /// `appError(code, body)` helper produces this format and a
    /// drift would silently break typed bad-request mapping.
    #[test]
    fn parse_js_app_error_round_trips_canonical_format() {
        // Canonical form: `nrpc:app_error:0x8000:<json body>`.
        let (code, body) = parse_js_app_error(
            "nrpc:app_error:0x8000:{\"error\":\"invalid_request\",\"detail\":\"bad json\"}",
        )
        .expect("canonical form parses");
        assert_eq!(code, 0x8000);
        assert_eq!(
            body,
            "{\"error\":\"invalid_request\",\"detail\":\"bad json\"}"
        );

        // Body containing colons is preserved verbatim — the
        // parser splits only on the first colon AFTER the code.
        let (code, body) =
            parse_js_app_error("nrpc:app_error:0x8001:status: bad").expect("colon-in-body parses");
        assert_eq!(code, 0x8001);
        assert_eq!(body, "status: bad");

        // Uppercase 0X variant tolerated.
        let (code, body) =
            parse_js_app_error("nrpc:app_error:0X4001:detail").expect("uppercase 0X");
        assert_eq!(code, 0x4001);
        assert_eq!(body, "detail");

        // Empty body permitted.
        let (code, body) = parse_js_app_error("nrpc:app_error:0x0001:").expect("empty body");
        assert_eq!(code, 1);
        assert_eq!(body, "");
    }

    /// The defect the tests above could not see: they feed the parser
    /// a hand-written string, but production feeds it a `napi::Error`.
    ///
    /// `napi::Error`'s `Display` is `"{status:?}, {reason}"`, so every
    /// call site that stringified the error first handed the parser
    /// `"GenericFailure, nrpc:app_error:0x8001:…"` — the prefix never
    /// matched, and EVERY typed application status a Node serve
    /// handler raised arrived as `Internal`. Observed end-to-end
    /// before the fix: a caller saw
    /// `nrpc:server_error: status=0x0006 message=JS handler promise
    /// rejected: GenericFailure, nrpc:app_error:0x8001:worker one
    /// refused job 3` where it should have seen the application
    /// refusal.
    ///
    /// So this asserts on the boundary type, not on a string: the
    /// marker must survive an actual `napi::Error`, and the rendered
    /// `Display` of that same error must NOT parse — which is what
    /// makes the test fail if anyone reintroduces `e.to_string()`.
    #[test]
    fn a_typed_status_survives_a_real_napi_error() {
        let error =
            napi::Error::from_reason("nrpc:app_error:0x8001:{\"error\":\"refused\"}".to_string());

        let (code, body) = js_app_error(&error).expect("the marker must survive a napi::Error");
        assert_eq!(code, 0x8001);
        assert_eq!(body, "{\"error\":\"refused\"}");

        assert!(
            parse_js_app_error(&error.to_string()).is_none(),
            "regression guard: `Display` prefixes the status, so parsing the \
             STRINGIFIED error is exactly the bug — if this starts matching, \
             napi changed its format and `js_app_error` should be revisited, \
             but a call site must still never stringify first",
        );
    }

    /// A rejection that carries no marker is still `Internal`, so the
    /// fix above widens nothing: only the documented prefix maps to a
    /// typed status.
    #[test]
    fn an_unmarked_napi_error_is_not_an_application_status() {
        let error = napi::Error::from_reason("TypeError: x is not a function".to_string());
        assert!(js_app_error(&error).is_none());
    }

    /// Anything not matching the canonical shape is rejected;
    /// the caller falls through to the generic Internal mapping
    /// so user-thrown plain errors keep their existing semantics.
    #[test]
    fn parse_js_app_error_rejects_malformed_messages() {
        // No prefix.
        assert!(parse_js_app_error("plain error").is_none());
        // Missing trailing body / colon.
        assert!(parse_js_app_error("nrpc:app_error:0x8000").is_none());
        // Non-hex code.
        assert!(parse_js_app_error("nrpc:app_error:zz:body").is_none());
        // Code overflows u16.
        assert!(parse_js_app_error("nrpc:app_error:0x10000:body").is_none());
        // Empty (just prefix).
        assert!(parse_js_app_error("nrpc:app_error:").is_none());
    }

    /// Regression: Rust-side codec error messages (the format
    /// surfaced by the typed bad-request handler path,
    /// `RpcError::Codec`'s Display, the various encode/decode
    /// failure strings) MUST NOT accidentally match the
    /// `nrpc:app_error:<code>:<body>` shape. If they did, a
    /// codec failure on the JS side could be misrouted to the
    /// Application-error arm with bogus code/body.
    #[test]
    fn parse_js_app_error_does_not_match_codec_diagnostics() {
        // The diagnostic strings emitted by the typed wrappers
        // and substrate codec on various failure paths. Every
        // one MUST return None — otherwise a codec error would
        // surface as an Application error on the JS side.
        let codec_strings = [
            "typed streaming handler: bad request body: invalid type: integer `1`, expected struct",
            "typed sink encode: missing field `numbers`",
            "rpc codec encode: invalid number",
            "rpc codec decode: trailing data",
            "decode failed: invalid utf-8 sequence",
            "typed handler returned Err(String): something went wrong",
            // Looks vaguely similar but no `nrpc:app_error:` prefix.
            "Error: app_error 0x8000",
            "0x8000:body",
            // Has prefix but is short of the colon-code-colon shape.
            "nrpc:app_error",
            // Whitespace-prefixed variants — parser is strict.
            " nrpc:app_error:0x8000:body",
        ];
        for s in codec_strings {
            assert!(
                parse_js_app_error(s).is_none(),
                "codec/diagnostic string MUST NOT match app-error format: {s:?}",
            );
        }
    }

    // ========================================================================
    // NODE-2 — `org_sdk_error` matches the facade's `map_rpc_error` for the
    // SAME input. The facade's own tests pin its four cases; these pin that
    // this mirror classifies each of them identically, because the two seams
    // render the same `RpcError` value for the same wire frame and a caller
    // that switches between a raw org handle and the typed verb must see ONE
    // outcome.
    // ========================================================================

    /// Exactly how the provider ships a denial: status `0x0009`, and a
    /// one-byte body carrying the coarse reason — rendered lossily into
    /// `message` on the caller side (the facade's `admission_reason_of`
    /// recovers the byte from that single char).
    fn denial_message(coarse: net_sdk::org::types::CoarseAdmissionReason) -> String {
        String::from_utf8(vec![coarse.to_wire()]).expect("coarse wire bytes are utf-8")
    }

    fn server_error(status: u16, message: String) -> InnerRpcError {
        InnerRpcError::ServerError {
            status,
            message,
            headers: vec![],
        }
    }

    /// Every coarse reason round-trips into the facade's own variant — the
    /// same assertion `sdk/src/org/call.rs`'s
    /// `every_coarse_reason_decodes_from_an_admission_denial` pins for
    /// `map_rpc_error`, here at the binding mirror.
    #[test]
    fn org_classification_matches_the_facade_for_every_coarse_reason() {
        use net_sdk::org::types::CoarseAdmissionReason;
        use net_sdk::org::OrgSdkError;

        for coarse in [
            CoarseAdmissionReason::Denied,
            CoarseAdmissionReason::NotSupported,
            CoarseAdmissionReason::Unavailable,
        ] {
            let got = org_sdk_error(server_error(0x0009, denial_message(coarse)));
            let expected = OrgSdkError::AdmissionDenied(coarse);
            assert_eq!(
                got.to_wire(),
                expected.to_wire(),
                "node must classify a decodable 0x0009 exactly as the facade does ({coarse:?})"
            );
            match got {
                OrgSdkError::AdmissionDenied(c) => assert_eq!(c, coarse),
                other => panic!("expected AdmissionDenied({coarse:?}), got {other:?}"),
            }
        }
    }

    /// NODE-2's red-green pin. Pre-fix behavior this catches: an undecodable
    /// `0x0009` body mapped to `OrgSdkError::Rpc(ServerError)` and rendered
    /// `org:rpc:server_error: …`, while the facade's `map_rpc_error` falls
    /// back to `AdmissionDenied(Denied)` (`org:admission_denied:denied`) —
    /// so `instanceof OrgAdmissionDeniedError` silently missed the denial at
    /// the raw-handle seam. The facade's
    /// `an_undecodable_denial_body_falls_back_to_denied` pins its half; this
    /// pins the mirror's.
    #[test]
    fn an_undecodable_denial_body_falls_back_to_denied_exactly_as_the_facade_does() {
        use net_sdk::org::types::CoarseAdmissionReason;
        use net_sdk::org::OrgSdkError;

        for message in [
            // The facade's own input: lossy-rendered non-utf8 body.
            "<3 bytes of non-utf8 body>".to_string(),
            // A wrong-length body (a foreign or buggy provider).
            "xx".to_string(),
            // An empty body.
            String::new(),
        ] {
            let got = org_sdk_error(server_error(0x0009, message.clone()));
            let expected = OrgSdkError::AdmissionDenied(CoarseAdmissionReason::Denied);
            assert_eq!(
                got.to_wire(),
                expected.to_wire(),
                "an undecodable 0x0009 body ({message:?}) must classify as the \
                 facade's AdmissionDenied(Denied), never rpc:server_error"
            );
        }
    }

    /// A reason byte outside the known set is still a denial, not a decode
    /// failure — the facade's `an_unknown_reason_byte_is_still_a_denial`,
    /// mirrored (a provider that learns a new bucket cannot make old callers
    /// misreport the outcome).
    #[test]
    fn an_unknown_reason_byte_is_still_a_denial_exactly_as_the_facade_does() {
        use net_sdk::org::types::CoarseAdmissionReason;
        use net_sdk::org::OrgSdkError;

        let got = org_sdk_error(server_error(
            0x0009,
            String::from_utf8(vec![0x7F]).expect("ascii"),
        ));
        let expected = OrgSdkError::AdmissionDenied(CoarseAdmissionReason::Denied);
        assert_eq!(got.to_wire(), expected.to_wire());
    }

    /// Any other server status stays `OrgSdkError::Rpc(ServerError)` — the
    /// mirror never manufactures an admission denial (the facade's
    /// `other_server_errors_are_not_admission_denials`), and the typed
    /// cancellation terminal keeps its documented `org:rpc:cancelled` kind
    /// (NODE-1's observable).
    #[test]
    fn non_denial_terminals_keep_their_frozen_kinds() {
        use net_sdk::org::OrgSdkError;

        let got = org_sdk_error(server_error(0x8001, "xx".to_string()));
        assert_eq!(
            got.to_wire(),
            OrgSdkError::Rpc(server_error(0x8001, "xx".to_string())).to_wire(),
        );
        assert!(
            got.to_wire().starts_with("org:rpc:server_error"),
            "got {}",
            got.to_wire()
        );

        let cancelled = org_sdk_error(InnerRpcError::Cancelled);
        assert_eq!(
            cancelled.to_wire(),
            OrgSdkError::Rpc(InnerRpcError::Cancelled).to_wire(),
        );
        assert!(
            cancelled.to_wire().starts_with("org:rpc:cancelled"),
            "cancel retirement renders the typed cancelled kind — got {}",
            cancelled.to_wire()
        );
    }

    /// NCALL-01: a chunk handed to a retained queue (the response sink's
    /// per-call queue, an upload's credit wait) must be an independent
    /// snapshot of the JS `Buffer`, not an alias of its backing store —
    /// `send` / `sendWait` report admission while the chunk can still wait
    /// for stream credit, and JS is free to reuse the Buffer from then on.
    ///
    /// Red-witness: the old `Bytes::from_owner(buf)` kept the Buffer's own
    /// pointer, so the queued chunk shared the allocation and a later JS
    /// write reached the wire.
    #[test]
    fn js_bytes_are_snapshotted_not_aliased() {
        let mut buf = Buffer::from(vec![1u8, 2, 3, 4]);
        let queued = copy_js_bytes(&buf);
        assert_ne!(
            queued.as_ptr(),
            buf.as_ptr(),
            "the queued chunk aliases the JS Buffer's storage"
        );
        // JS reuses its Buffer after `send` returned / `sendWait` resolved.
        buf.as_mut()[0] = 0xFF;
        assert_eq!(&queued[..], &[1u8, 2, 3, 4], "the queued chunk changed");
    }
}
