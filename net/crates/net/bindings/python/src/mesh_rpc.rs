//! Python bindings for nRPC — Phase B3 (raw-bytes surface).
//!
//! Exposes:
//!
//! - [`PyMeshRpc`] — envelope around a live `NetMesh` providing
//!   `serve`, `call`, `call_service`, `call_streaming`,
//!   `find_service_nodes`.
//! - [`PyServeHandle`] — context manager (`__enter__`/`__exit__`)
//!   that unregisters on close.
//! - [`PyRpcStream`] — synchronous iterator over streaming-call
//!   responses; iter consumes until EOF or raises on terminal
//!   error / mid-stream codec failure.
//!
//! ## Async model
//!
//! Python users call all RPC operations synchronously — the Rust
//! side bridges via `runtime.block_on(...)` while `py.detach(...)`
//! releases the GIL during the wait. This matches the existing
//! `PyDaemonRuntime` convention and keeps the public Python API
//! free of asyncio complexity. Async-`def` Python handlers are a
//! follow-up: the user wraps an async function with a sync trampoline
//! that runs an asyncio loop, and passes the trampoline to `serve`.
//!
//! ## Handler bridging
//!
//! Each `serve()` call wraps the user's `def handler(req: bytes) ->
//! bytes` in a [`PyRpcHandler`] adapter that implements the Rust
//! `RpcHandler` async trait. When a request lands, the handler task
//! runs the Python callable inside `tokio::task::spawn_blocking` so
//! the GIL acquisition doesn't starve the async runtime.
//!
//! ## Error mapping
//!
//! All errors map to a typed exception class registered with the
//! `_net` module in `lib.rs`:
//!
//! - [`RpcNoRouteError`] — caller can't reach the target
//! - [`RpcTimeoutError`] — caller-side deadline elapsed
//! - [`RpcServerError`] — server returned non-Ok status
//! - [`RpcTransportError`] — underlying publish / encryption failure
//! - [`RpcCodecError`] — local codec failure (typed-wrapper layer)
//! - [`RpcError`] — base class; `except RpcError` catches all of the
//!   above.

use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex as TokioMutex;

use crate::async_bridge::CoroFailure;
use crate::runtime_guard::GuardedRuntime;
use bytes::Bytes;
use futures::StreamExt;
use pyo3::create_exception;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyTuple};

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
    RpcCallStatus as InnerRpcCallStatus, RpcCancellationToken, RpcClientStreamingHandler,
    RpcContext, RpcDirection as InnerRpcDirection, RpcDuplexHandler, RpcHandler, RpcHandlerError,
    RpcObserver, RpcResponsePayload, RpcResponseSink as InnerRpcResponseSink, RpcStatus,
    RpcStreamingContext, RpcStreamingHandler,
};
use ::net::adapter::net::mesh_rpc::{
    CallOptions as InnerCallOptions, ClientStreamCallRaw as InnerClientStreamCallRaw,
    DuplexCallRaw as InnerDuplexCallRaw, DuplexSink as InnerDuplexSink,
    DuplexStream as InnerDuplexStream, RpcError as InnerRpcError, RpcStream as InnerRpcStream,
    ServeHandle as InnerServeHandle,
};
use ::net::adapter::net::mesh_rpc_metrics::ServiceMetrics as InnerServiceMetrics;
use ::net::adapter::net::MeshNode;
use ::net::adapter::net::ServiceDescription as InnerServiceDescription;

// ============================================================================
// Typed exception hierarchy. Registered with the `_net` module in
// lib.rs::_net so user code can `from net import RpcError, ...`.
// All extend RpcError → catch-all with `except RpcError:`.
// ============================================================================

create_exception!(
    _net,
    RpcError,
    pyo3::exceptions::PyException,
    "Base class for all nRPC failures. Catch with `except RpcError:` to handle any \
     nRPC failure; drill down to the concrete subclass for specific handling."
);

create_exception!(
    _net,
    RpcNoRouteError,
    RpcError,
    "Caller can't reach the target — either the target node id is unknown to the \
     local mesh, the reply-channel registry is at its cap, or a dispatcher hash \
     collision precluded a fresh registration. NOT retried by the default retry \
     policy."
);

create_exception!(
    _net,
    RpcTimeoutError,
    RpcError,
    "Caller's deadline elapsed before the server responded. The caller-side has \
     already published a CANCEL to the server."
);

create_exception!(
    _net,
    RpcServerError,
    RpcError,
    "Server returned a non-Ok status. `args` carries ONE formatted diagnostic \
     string, `nrpc:server_error: status=0x… message=…` — not a `(status, \
     message)` pair. `net.mesh_rpc` parses the code back out of that text; if \
     you need it structurally, match on the prefix rather than indexing \
     `args[1]`. (`RpcAppError` is the one that carries two values.) On an \
     error a call raised, `handler_ran` is `True` when the handler already ran \
     and only its reply was lost, so that calling again runs it again."
);

create_exception!(
    _net,
    RpcTransportError,
    RpcError,
    "Underlying transport / publish failure (encryption, congestion, etc.). \
     Distinct from RpcNoRouteError; the default retry policy retries Transport \
     errors because they're typically transient."
);

create_exception!(
    _net,
    RpcCodecError,
    RpcError,
    "Local serialization failure — the typed wrapper couldn't encode the request \
     OR couldn't decode the response. Caller-fixable local bug; NOT retried by \
     the default retry policy."
);

create_exception!(
    _net,
    RpcAppError,
    RpcError,
    "Raised inside a serve handler to signal an application-defined status code \
     (e.g. NRPC_TYPED_BAD_REQUEST = 0x8000). The Rust side translates a raised \
     `RpcAppError(code, body)` into `RpcStatus::Application(code)` with `body` \
     as the response body. Use this from typed wrappers to surface a typed \
     bad-request without going through the generic Internal mapping."
);

create_exception!(
    _net,
    RpcCapabilityDeniedError,
    RpcError,
    "v0.4 capability-auth gate denied the call. The target's signed \
     `CapabilityAnnouncement` either does not list the requested `nrpc:<service>` \
     tag, or it lists the tag with allow-lists the caller does not match. NOT \
     retried by the default retry policy — only a fresh (more permissive) \
     announcement from the target can change the verdict."
);

// ============================================================================
// Helpers — convert inner RpcError to the matching Python exception.
// ============================================================================

/// Stable error-message prefix shared with every other binding.
/// JS / Go / Python all emit `nrpc:<kind>: <detail>` so cross-
/// binding consumers can match on a single regex. See
/// `bindings/node/src/mesh_rpc.rs::ERR_NRPC_PREFIX` and
/// `tests/cross_lang_nrpc/golden_vectors.json` for the contract.
pub(crate) const ERR_NRPC_PREFIX: &str = "nrpc:";

fn rpc_error_to_pyerr(err: InnerRpcError) -> PyErr {
    let handler_ran = err.handler_ran();
    match err {
        InnerRpcError::NoRoute { target, reason } => RpcNoRouteError::new_err(format!(
            "{ERR_NRPC_PREFIX}no_route: target=0x{target:x} reason={reason}"
        )),
        InnerRpcError::Timeout { elapsed_ms } => {
            RpcTimeoutError::new_err(format!("{ERR_NRPC_PREFIX}timeout: elapsed_ms={elapsed_ms}"))
        }
        InnerRpcError::ServerError {
            status, message, ..
        } => {
            let err = RpcServerError::new_err(format!(
                "{ERR_NRPC_PREFIX}server_error: status=0x{status:04x} message={message}"
            ));
            // Best-effort: an error without the attribute reads as "not known
            // to have run".
            Python::attach(|py| {
                let _ = err.value(py).setattr("handler_ran", handler_ran);
            });
            err
        }
        InnerRpcError::Transport(e) => {
            RpcTransportError::new_err(format!("{ERR_NRPC_PREFIX}transport: {e}"))
        }
        InnerRpcError::Codec { direction, message } => {
            let kind = match direction {
                ::net::adapter::net::mesh_rpc::CodecDirection::Encode => "codec_encode",
                ::net::adapter::net::mesh_rpc::CodecDirection::Decode => "codec_decode",
            };
            RpcCodecError::new_err(format!("{ERR_NRPC_PREFIX}{kind}: {message}"))
        }
        InnerRpcError::CapabilityDenied { target, capability } => {
            RpcCapabilityDeniedError::new_err(format!(
                "{ERR_NRPC_PREFIX}capability_denied: target=0x{target:x} capability={capability}"
            ))
        }
        InnerRpcError::Cancelled => RpcCancelledError::new_err(format!(
            "{ERR_NRPC_PREFIX}cancelled: call cancelled by caller"
        )),
    }
}

/// Which error vocabulary a caller-side handle surfaces failures through.
///
/// `false` (every handle the nRPC verbs build): the nRPC exception family via
/// [`rpc_error_to_pyerr`]. `true` (every handle an org verb builds — the
/// `OrgClient` / `AsyncOrgClient` streaming verbs): the `org:` wire vocabulary
/// via `org_err_to_py` (§4.4 — "midstream errors through `org_err_to_py`").
/// Same classes either way (§4.4: "the existing public stream/sink handle
/// types, no new stream wrapper per binding") — only the classification of a
/// terminal/midstream error differs.
fn handle_error(org_errors: bool, err: InnerRpcError) -> PyErr {
    #[cfg(feature = "org")]
    {
        if org_errors {
            return crate::org::org_stream_err_to_py(err);
        }
    }
    #[cfg(not(feature = "org"))]
    let _ = org_errors;
    rpc_error_to_pyerr(err)
}

// ============================================================================
// Cancellable — caller-side cancel token.
//
// A Python-visible class that wraps a tokio AbortHandle. Pass an
// instance via `opts={'cancel': cancel}` to a unary call; from
// another thread, `cancel.cancel()` aborts the in-flight task
// which drops the SDK future and fires CANCEL on the wire.
// Mirrors the Go binding's net_rpc_cancel_call surface.
// ============================================================================

/// Caller-side cancel token. Pass to any call via
/// ``opts={'cancel': cancel}``; ``cancel.cancel()`` from another
/// thread aborts the call mid-flight (CANCEL fires on the wire,
/// the caller observes ``RpcCancelledError`` for unary or stream
/// EOF for streaming).
///
/// Implementation (v3 / C-A2): delegates to the substrate's
/// ``MeshNode::cancel(token)`` primitive. The Cancellable holds an
/// optional ``(mesh, token)`` pair that's populated by the call
/// site when the Cancellable is used. ``cancel()`` called before
/// any call has been issued latches a ``pre_cancelled`` flag —
/// the first arm observes the flag and fires cancel on the
/// substrate immediately.
#[pyclass(name = "Cancellable", module = "_net")]
pub struct PyCancellable {
    /// Mesh + reserved token, populated when the Cancellable is
    /// first used by a call site (via [`Self::arm`]). `None`
    /// until armed; populated for the lifetime of the call.
    armed: Mutex<Option<(Arc<MeshNode>, u64)>>,
    /// Latches `true` when a cancel was requested before the
    /// Cancellable was armed. `arm` observes the flag and fires
    /// cancel on the substrate immediately so the user-visible
    /// behavior is "cancel takes effect at-or-before the call
    /// starts."
    pre_cancelled: std::sync::atomic::AtomicBool,
}

#[pymethods]
impl PyCancellable {
    #[new]
    fn new() -> Self {
        Self {
            armed: Mutex::new(None),
            pre_cancelled: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Request cancellation. Idempotent. If no call is in flight
    /// (or the Cancellable hasn't been used yet), latches the
    /// request — the next call issued with this Cancellable will
    /// short-circuit to cancelled.
    fn cancel(&self) {
        self.pre_cancelled
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some((mesh, token)) = self.armed.lock().take() {
            mesh.cancel(token);
        }
    }

    /// `True` once cancel() has been called.
    fn is_cancelled(&self) -> bool {
        self.pre_cancelled
            .load(std::sync::atomic::Ordering::Acquire)
    }
}

impl PyCancellable {
    /// Internal: arm the Cancellable for an in-flight call.
    /// Reserves a token on the given mesh, stores `(mesh, token)`,
    /// and returns the token so the caller can populate
    /// `opts.cancel_token`. If `cancel()` was called BEFORE arm,
    /// fires cancel on the substrate immediately (the substrate's
    /// CR-13 pre-arm contract ensures the call short-circuits).
    pub(crate) fn arm(&self, mesh: Arc<MeshNode>) -> u64 {
        let token = mesh.reserve_cancel_token();
        if self
            .pre_cancelled
            .load(std::sync::atomic::Ordering::Acquire)
        {
            mesh.cancel(token);
            return token;
        }
        *self.armed.lock() = Some((mesh, token));
        token
    }

    /// Internal: clear the armed state on call completion so a
    /// subsequent reuse of this Cancellable starts fresh. The
    /// `pre_cancelled` flag stays set across reuses; users
    /// typically create a fresh Cancellable per call.
    pub(crate) fn disarm(&self) {
        let _ = self.armed.lock().take();
    }
}

// ============================================================================
// RpcCancelledError — surfaces a user-driven cancel.
// ============================================================================

create_exception!(
    _net,
    RpcCancelledError,
    RpcError,
    "Raised when a unary call was cancelled mid-flight via \
     ``Cancellable.cancel()``. CANCEL has been published to the \
     server; the server-side handler observes its \
     ``ctx.cancellation`` token. Caller-fixable / terminal — NOT \
     retried by the default retry policy."
);

// ============================================================================
// CallOptions — accepted as a Python dict.
//
// Subset of the inner CallOptions that's safe + useful to expose
// at B3. Routing policy + trace context land in a follow-up phase.
// ============================================================================

fn call_options_from_dict(opts: Option<&Bound<'_, PyDict>>) -> PyResult<InnerCallOptions> {
    let mut inner = InnerCallOptions::default();
    let Some(d) = opts else {
        return Ok(inner);
    };
    if let Some(v) = d.get_item("deadline_ms")? {
        let ms: u64 = v.extract().map_err(|e| {
            pyo3::exceptions::PyTypeError::new_err(format!("deadline_ms must be int: {e}"))
        })?;
        // `0` means "no deadline", as in the Go / C ABI. It used to become
        // `Instant::now()` — a call that failed instantly, which no caller
        // means (SDK audit 2026-10-11).
        if ms > 0 {
            inner.deadline = Some(Instant::now() + Duration::from_millis(ms));
        }
    }
    // `stream_window_initial` is the canonical key; `stream_window`
    // is an alias accepted for parity with the README example. We
    // prefer the canonical key when both are present so a user
    // mid-migration doesn't get a surprise from the alias overriding
    // an explicit canonical setting.
    let stream_window = match d.get_item("stream_window_initial")? {
        Some(v) => Some(("stream_window_initial", v)),
        None => d.get_item("stream_window")?.map(|v| ("stream_window", v)),
    };
    if let Some((key, v)) = stream_window {
        let n: u32 = v.extract().map_err(|e| {
            pyo3::exceptions::PyTypeError::new_err(format!("{key} must be int: {e}"))
        })?;
        inner.stream_window_initial = Some(n);
    }
    // ABI 0x0002 — request-direction credit window for client-
    // streaming + duplex. Same canonical / alias treatment as the
    // response-side window key.
    let request_window = match d.get_item("request_window_initial")? {
        Some(v) => Some(("request_window_initial", v)),
        None => d.get_item("request_window")?.map(|v| ("request_window", v)),
    };
    if let Some((key, v)) = request_window {
        let n: u32 = v.extract().map_err(|e| {
            pyo3::exceptions::PyTypeError::new_err(format!("{key} must be int: {e}"))
        })?;
        inner.request_window_initial = Some(n);
    }
    // Phase 9b: caller-supplied request headers. Accepts a
    // `List[Tuple[str, bytes]]` — each entry's name is a
    // lowercase `cyberdeck-*` / `nrpc-*` string; value is raw
    // bytes (UTF-8 for text-like headers). Most notable user is
    // the `net-where:` predicate-pushdown header; build
    // entries via `net_sdk.where_header(pred)`.
    if let Some(v) = d.get_item("request_headers")? {
        let list: Vec<(String, Vec<u8>)> = v.extract().map_err(|e| {
            pyo3::exceptions::PyTypeError::new_err(format!(
                "request_headers must be List[Tuple[str, bytes]]: {e}"
            ))
        })?;
        inner.request_headers = list;
    }
    Ok(inner)
}

/// Extract the optional ``Cancellable`` from the user's opts
/// dict. Returns ``Ok(None)`` when no cancellable was provided
/// or the dict was missing entirely. Raises ``TypeError`` if the
/// `cancel` key holds something other than a ``Cancellable``.
fn extract_cancellable<'py>(
    opts: Option<&Bound<'py, PyDict>>,
) -> PyResult<Option<Py<PyCancellable>>> {
    let Some(d) = opts else {
        return Ok(None);
    };
    let Some(v) = d.get_item("cancel")? else {
        return Ok(None);
    };
    if v.is_none() {
        return Ok(None);
    }
    let cell: Py<PyCancellable> = v.extract().map_err(|e| {
        pyo3::exceptions::PyTypeError::new_err(format!(
            "opts['cancel'] must be a net.Cancellable: {e}"
        ))
    })?;
    Ok(Some(cell))
}

/// Extract the optional raw ``cancel_token`` int from the user's
/// opts dict. Lowest-common-denominator cancel path for power
/// users who want to manage tokens directly (e.g. reuse one
/// token across multiple parallel calls). Mutually exclusive with
/// ``opts['cancel']`` — passing both raises ``ValueError``.
///
/// Returns ``Ok(None)`` when no `cancel_token` was provided or it
/// was explicitly ``None``. Raises ``TypeError`` if the key holds
/// a non-int value or 0 (the sentinel).
fn extract_cancel_token<'py>(opts: Option<&Bound<'py, PyDict>>) -> PyResult<Option<u64>> {
    let Some(d) = opts else {
        return Ok(None);
    };
    let Some(v) = d.get_item("cancel_token")? else {
        return Ok(None);
    };
    if v.is_none() {
        return Ok(None);
    }
    let token: u64 = v.extract().map_err(|e| {
        pyo3::exceptions::PyTypeError::new_err(format!(
            "opts['cancel_token'] must be a non-negative int: {e}"
        ))
    })?;
    if token == 0 {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "opts['cancel_token'] == 0 is the 'no token' sentinel; \
             pass None or omit the key instead",
        ));
    }
    Ok(Some(token))
}

/// `True` iff `handler` is a Python `async def` (coroutine
/// function). Used by `AsyncMeshRpc.serve*` (and the org serve verbs) to
/// route async handlers to the coroutine-driving path and sync handlers to
/// the existing `spawn_blocking` path at register time, so the
/// branch isn't paid per-invocation.
pub(crate) fn is_coroutine_function(py: Python<'_>, handler: &Py<PyAny>) -> bool {
    let Ok(inspect) = py.import("inspect") else {
        return false;
    };
    inspect
        .getattr("iscoroutinefunction")
        .and_then(|f| f.call1((handler.bind(py),)))
        .and_then(|r| r.extract::<bool>())
        .unwrap_or(false)
}

/// Reject the ambiguous case of both `opts['cancel']` and
/// `opts['cancel_token']` being set — they're mutually exclusive
/// and the precedence would be invisible to the caller.
fn check_cancel_keys_exclusive<'py>(opts: Option<&Bound<'py, PyDict>>) -> PyResult<()> {
    let Some(d) = opts else {
        return Ok(());
    };
    let has_cancel = d.get_item("cancel")?.is_some_and(|v| !v.is_none());
    let has_token = d.get_item("cancel_token")?.is_some_and(|v| !v.is_none());
    if has_cancel && has_token {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "opts['cancel'] and opts['cancel_token'] are mutually exclusive; \
             pass one or the other",
        ));
    }
    Ok(())
}

// ============================================================================
// Handler bridging.
//
// `PyRpcHandler` adapts a Python callable to the `RpcHandler` async
// trait. Each handler invocation:
//   1. Wraps the request bytes as a Python `bytes`
//   2. Acquires the GIL via `Python::attach`
//   3. Calls the user's `handler(req)` → expects `bytes` (or
//      bytes-like) back
//   4. Returns the result as the response payload
//
// The Python call runs inside `tokio::task::spawn_blocking` so the
// GIL acquisition doesn't park an async-runtime worker indefinitely.
// ============================================================================

const DEFAULT_HANDLER_TIMEOUT: Duration = Duration::from_secs(60);

/// Resolve a `handler_timeout_ms` kwarg into a `Duration`:
/// - `Some(0)` → near-infinite (`u64::MAX / 1000` seconds) so the
///   handler can run as long as it likes; the substrate's own
///   call-deadline still applies upstream.
/// - `Some(ms)` → `Duration::from_millis(ms)`.
/// - `None` → `DEFAULT_HANDLER_TIMEOUT` (60s).
///
/// Hoisted from the 6 sync/async `serve*` registration sites
/// (P7). Picks up off-by-one bugs at the single source.
fn resolve_handler_timeout(handler_timeout_ms: Option<u64>) -> Duration {
    match handler_timeout_ms {
        Some(0) => Duration::from_secs(u64::MAX / 1000),
        Some(ms) => Duration::from_millis(ms),
        None => DEFAULT_HANDLER_TIMEOUT,
    }
}

struct PyRpcHandler {
    callable: Arc<Py<PyAny>>,
    timeout: Duration,
}

/// Internal handler-return discriminator. Either an Ok body, or
/// an application-status signal that the typed wrapper raised via
/// `RpcAppError(code, body)` so the Rust side can emit
/// `RpcResponsePayload { status: Application(code), body }` instead
/// of squashing it into `RpcStatus::Internal`.
enum HandlerOutcome {
    Ok(Vec<u8>),
    AppError { code: u16, body: Vec<u8> },
}

/// Translate a `HandlerOutcome` result into the substrate's
/// `Result<RpcResponsePayload, RpcHandlerError>`. Hoisted from
/// the 6 handler impls (3 sync + 3 async) where the same 3-arm
/// match was copy-pasted (P6).
fn finalize_handler_outcome(
    outcome: Result<HandlerOutcome, String>,
) -> Result<RpcResponsePayload, RpcHandlerError> {
    match outcome {
        Ok(HandlerOutcome::Ok(body)) => Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: body.into(),
        }),
        Ok(HandlerOutcome::AppError { code, body }) => Err(RpcHandlerError::Application {
            code,
            message: String::from_utf8_lossy(&body).into_owned(),
        }),
        Err(msg) => Err(RpcHandlerError::Internal(msg)),
    }
}

/// Drive one `async def` handler call: start its coroutine, bound the wait by
/// `timeout`, and give up as soon as the caller cancels.
///
/// Falling out of the `select!` on `cancellation` drops the coroutine's
/// future, which cancels the asyncio task and surfaces
/// `asyncio.CancelledError` inside the handler's `await`. Without that race
/// the token fires but the handler keeps being polled to natural completion.
/// The error returned then is benign: the substrate's CANCEL-wins ordering
/// overwrites it with `RpcStatus::Cancelled` (see `cortex::rpc::dispatch`).
///
/// `label` names the shape in error messages. `finish` converts the value the
/// coroutine returned; both closures run under the GIL, off the async workers.
async fn drive_async_handler(
    label: &'static str,
    timeout: Duration,
    cancellation: RpcCancellationToken,
    start: impl FnOnce(Python<'_>) -> PyResult<Py<PyAny>> + Send + 'static,
    finish: impl FnOnce(Python<'_>, Py<PyAny>) -> Result<Vec<u8>, String> + Send + 'static,
) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
    let call = crate::async_bridge::run_handler_coro(start, move |py, result| match result {
        Ok(value) => finish(py, value).map(HandlerOutcome::Ok),
        Err(
            CoroFailure::Start(pyerr) | CoroFailure::Dispatch(pyerr) | CoroFailure::Raised(pyerr),
        ) => match extract_app_error(py, &pyerr) {
            Some((code, body)) => Ok(HandlerOutcome::AppError { code, body }),
            None => Err(format!("Python {label} raised: {pyerr}")),
        },
    });
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            Err(RpcHandlerError::Internal("cancelled by caller".to_string()))
        }
        r = tokio::time::timeout(timeout, call) => match r {
            Ok(outcome) => finalize_handler_outcome(outcome.and_then(|o| o)),
            Err(_) => Err(RpcHandlerError::Internal(format!(
                "Python {label} did not respond within {} ms",
                timeout.as_millis()
            ))),
        },
    }
}

/// The value of a handler whose reply is its return value.
fn returned_bytes(py: Python<'_>, value: Py<PyAny>, label: &str) -> Result<Vec<u8>, String> {
    value
        .into_bound(py)
        .extract()
        .map_err(|e| format!("Python {label} must return bytes: {e}"))
}

/// Inspect a Python exception. If it's an `RpcAppError(code, body)`,
/// extract the (code, body) pair so the handler can surface it as
/// `RpcResponsePayload { status: Application(code) }`. Anything
/// else returns `None` and the caller maps to `Internal`.
fn extract_app_error(py: Python<'_>, pyerr: &PyErr) -> Option<(u16, Vec<u8>)> {
    if !pyerr.is_instance_of::<RpcAppError>(py) {
        return None;
    }
    let value = pyerr.value(py);
    let args = value.getattr("args").ok()?.cast_into::<PyTuple>().ok()?;
    if args.len() < 2 {
        return None;
    }
    let code: u16 = args.get_item(0).ok()?.extract().ok()?;
    // The body field is canonically `bytes`. Accept `str` too — the
    // typed wrapper's JSON encoder always produces utf-8 bytes, but
    // a hand-written user handler that raises `RpcAppError(0x8001,
    // "boom")` with a str shouldn't get a generic "must return
    // bytes" — surface their string as the body.
    let body_obj = args.get_item(1).ok()?;
    let body: Vec<u8> = if let Ok(b) = body_obj.extract::<Vec<u8>>() {
        b
    } else if let Ok(s) = body_obj.extract::<String>() {
        s.into_bytes()
    } else {
        return None;
    };
    Some((code, body))
}

impl PyRpcHandler {
    /// The call, on just the parts of the context it uses (`RpcContext`
    /// cannot be built outside the core crate, so tests enter here).
    async fn reply(
        &self,
        req_body: Bytes,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        // Share the callable through its `Arc`: cloning the `Py` itself
        // needs the GIL, and this runs on an async worker that must never
        // wait for it (see `async_bridge::run_handler_coro`).
        let callable = Arc::clone(&self.callable);
        let result = tokio::time::timeout(
            self.timeout,
            tokio::task::spawn_blocking(move || -> Result<HandlerOutcome, String> {
                Python::attach(|py| -> Result<HandlerOutcome, String> {
                    let req_bytes = PyBytes::new(py, &req_body);
                    let args = PyTuple::new(py, [req_bytes.into_any()])
                        .map_err(|e| format!("failed to build args: {e}"))?;
                    match callable.call1(py, args) {
                        Ok(ret) => {
                            let bound = ret.into_bound(py);
                            let bytes_vec: Vec<u8> = bound
                                .extract()
                                .map_err(|e| format!("Python handler must return bytes: {e}"))?;
                            Ok(HandlerOutcome::Ok(bytes_vec))
                        }
                        Err(pyerr) => {
                            if let Some((code, body)) = extract_app_error(py, &pyerr) {
                                Ok(HandlerOutcome::AppError { code, body })
                            } else {
                                Err(format!("Python handler raised: {pyerr}"))
                            }
                        }
                    }
                })
            }),
        )
        .await;

        match result {
            Ok(Ok(outcome)) => finalize_handler_outcome(outcome),
            Ok(Err(join_err)) => Err(RpcHandlerError::Internal(format!(
                "spawn_blocking task panicked: {join_err}"
            ))),
            Err(_) => Err(RpcHandlerError::Internal(format!(
                "Python handler did not respond within {} ms",
                self.timeout.as_millis()
            ))),
        }
    }
}

#[async_trait::async_trait]
impl RpcHandler for PyRpcHandler {
    async fn call(
        &self,
        ctx: RpcContext,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        self.reply(ctx.payload.body).await
    }
}

// ============================================================================
// PyAsyncRpcHandler — adapts an `async def` Python callable to the
// RpcHandler trait. Each handler invocation:
//   1. Acquires the GIL, calls the user's `handler(req)`, gets back
//      a Python coroutine.
//   2. Converts the coroutine to a Rust future via
//      `pyo3_async_runtimes::tokio::into_future`.
//   3. Awaits the future on the tokio runtime — no spawn_blocking
//      slot needed because the awaits happen cooperatively.
//   4. Extracts the bytes result OR an RpcAppError exception.
//
// Compared to the sync PyRpcHandler, this path doesn't burn a
// blocking-pool slot per request — a server with N concurrent
// in-flight handlers + async handlers uses N tokio tasks, not N
// blocking-pool threads.
// ============================================================================

struct PyAsyncRpcHandler {
    callable: Arc<Py<PyAny>>,
    timeout: Duration,
}

impl PyAsyncRpcHandler {
    /// The call, on just the parts of the context it uses (`RpcContext`
    /// cannot be built outside the core crate, so tests enter here).
    async fn reply(
        &self,
        req_body: Bytes,
        cancellation: RpcCancellationToken,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        let callable = Arc::clone(&self.callable);
        // The substrate's tokio worker has no running asyncio loop of its
        // own; the coroutine runs on the dispatcher loop (see
        // `async_bridge::dispatcher_locals`).
        drive_async_handler(
            "async handler",
            self.timeout,
            cancellation,
            move |py| {
                let req_bytes = PyBytes::new(py, &req_body);
                callable.call1(py, PyTuple::new(py, [req_bytes.into_any()])?)
            },
            |py, value| returned_bytes(py, value, "handler"),
        )
        .await
    }
}

#[async_trait::async_trait]
impl RpcHandler for PyAsyncRpcHandler {
    async fn call(
        &self,
        ctx: RpcContext,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        self.reply(ctx.payload.body, ctx.cancellation).await
    }
}

// ============================================================================
// Async streaming-serve bridges — T1-A7 completion.
//
// PyAsyncRpcClientStreamingHandler / PyAsyncRpcDuplexHandler invoke
// the Python callable to obtain a coroutine, then await it via
// `pyo3_async_runtimes::tokio::into_future`. The stream + sink
// handles passed to the coroutine are the existing sync wrappers
// (PyRequestStreamRecv / PyResponseSinkSend); the async handler can
// iterate them sync via `for chunk in stream:` (sync iter inside
// `async fn` is fine — the chunk pull blocks one bridge worker,
// other tasks keep running). True async iteration on the server
// side would need parallel Async* stream/sink shims; that's a
// follow-up if a real consumer asks.
// ============================================================================

struct PyAsyncRpcClientStreamingHandler {
    callable: Arc<Py<PyAny>>,
    timeout: Duration,
    runtime: Arc<GuardedRuntime>,
}

#[async_trait::async_trait]
impl RpcClientStreamingHandler for PyAsyncRpcClientStreamingHandler {
    async fn call(
        &self,
        ctx: RpcStreamingContext,
        requests: InnerRequestStream,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        let callable = Arc::clone(&self.callable);
        let runtime = self.runtime.clone();
        drive_async_handler(
            "async client-streaming handler",
            self.timeout,
            ctx.cancellation.clone(),
            move |py| {
                let stream_obj = Py::new(
                    py,
                    PyRequestStreamRecv {
                        inner: Arc::new(Mutex::new(Some(requests))),
                        runtime,
                        caller_origin: ctx.caller_origin,
                        call_id: ctx.call_id,
                        deadline_ns: ctx.deadline_ns,
                        headers: Arc::new(ctx.headers),
                    },
                )?;
                callable.call1(py, PyTuple::new(py, [stream_obj.into_any()])?)
            },
            |py, value| returned_bytes(py, value, "async client-streaming handler"),
        )
        .await
    }
}

struct PyAsyncRpcDuplexHandler {
    callable: Arc<Py<PyAny>>,
    timeout: Duration,
    runtime: Arc<GuardedRuntime>,
}

#[async_trait::async_trait]
impl RpcDuplexHandler for PyAsyncRpcDuplexHandler {
    async fn call(
        &self,
        ctx: RpcStreamingContext,
        requests: InnerRequestStream,
        responses: InnerRpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        let callable = Arc::clone(&self.callable);
        let runtime = self.runtime.clone();
        // A duplex handler's return value is ignored: the substrate emits
        // the terminal frame.
        drive_async_handler(
            "async duplex handler",
            self.timeout,
            ctx.cancellation.clone(),
            move |py| {
                let stream_obj = Py::new(
                    py,
                    PyRequestStreamRecv {
                        inner: Arc::new(Mutex::new(Some(requests))),
                        runtime,
                        caller_origin: ctx.caller_origin,
                        call_id: ctx.call_id,
                        deadline_ns: ctx.deadline_ns,
                        headers: Arc::new(ctx.headers),
                    },
                )?;
                let sink_obj = Py::new(
                    py,
                    PyResponseSinkSend {
                        inner: Arc::new(Mutex::new(Some(Arc::new(responses)))),
                    },
                )?;
                let args = PyTuple::new(py, [stream_obj.into_any(), sink_obj.into_any()])?;
                callable.call1(py, args)
            },
            |_py, _value| Ok(Vec::new()),
        )
        .await
        .map(|_| ())
    }
}

// ============================================================================
// PyServeHandle — context manager wrapping the inner ServeHandle.
//
// Supports BOTH `with rpc.serve(...) as h: ...` AND explicit
// `h.close()`. The context-manager exit path drops the inner
// ServeHandle (which unregisters); in-flight handlers continue.
// Dropping the Python object does NOT unregister: the node owns the
// registration until `close()` or the mesh's `shutdown()`.
// ============================================================================

#[pyclass(name = "ServeHandle", module = "_net")]
pub struct PyServeHandle {
    inner: Arc<Mutex<Option<InnerServeHandle>>>,
    /// The node's hold on this registration (`keepalive`): the service
    /// lives until `close()` or the mesh's `shutdown()`, not until the
    /// handle's refcount reaches zero.
    registration: crate::keepalive::Registration,
}

impl PyServeHandle {
    fn registered(
        node: &Arc<MeshNode>,
        inner: InnerServeHandle,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        let inner = Arc::new(Mutex::new(Some(inner)));
        let registration = crate::keepalive::hold(node, &inner, Some(runtime));
        PyServeHandle {
            inner,
            registration,
        }
    }
}

#[pymethods]
impl PyServeHandle {
    /// Unregister the service. Idempotent — repeated calls are
    /// no-ops. After close, in-flight handlers continue to
    /// completion but no new requests will be dispatched.
    fn close(&self) {
        let taken = self.inner.lock().take();
        drop(taken);
        self.registration.forget();
    }

    /// `True` once `close()` has been called (or the mesh shut down).
    fn is_closed(&self) -> bool {
        let guard = self.inner.lock();
        guard.is_none()
    }

    /// Context-manager protocol — returns self for `as h:`.
    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Context-manager exit — unregisters via `close()` regardless
    /// of whether the with-block raised. Returns `False` so any
    /// in-flight exception propagates.
    #[pyo3(signature = (_exc_type, _exc_value, _traceback))]
    fn __exit__(
        &self,
        _exc_type: Option<Bound<'_, PyAny>>,
        _exc_value: Option<Bound<'_, PyAny>>,
        _traceback: Option<Bound<'_, PyAny>>,
    ) -> bool {
        self.close();
        false
    }
}

// ============================================================================
// Service descriptions (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 5). Shared by
// `MeshRpc` and `AsyncMeshRpc`: every operation is a local read or write of
// the node's own state, so none of them is awaitable.
// ============================================================================

/// A description with the node it is declared on. The node is held so the
/// keepalive entry keeps its key alive, as a serve registration's does.
type HeldDescription = Arc<Mutex<Option<(Arc<MeshNode>, InnerServiceDescription)>>>;

/// A service's description. The node holds it, as it holds a serve
/// registration (`keepalive`): it lasts until `close()` or the mesh's
/// `shutdown()`, not until this object's refcount reaches zero.
#[pyclass(name = "ServiceDescription", module = "_net")]
pub struct PyServiceDescription {
    inner: HeldDescription,
    registration: crate::keepalive::Registration,
    service: String,
}

#[pymethods]
impl PyServiceDescription {
    /// The service described.
    #[getter]
    fn service(&self) -> String {
        self.service.clone()
    }

    /// Withdraw the description. The service keeps running, announced by
    /// name alone. Idempotent.
    fn close(&self) {
        let taken = self.inner.lock().take();
        drop(taken);
        self.registration.forget();
    }

    /// `True` once `close()` has been called (or the mesh shut down).
    fn is_closed(&self) -> bool {
        self.inner.lock().is_none()
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type, _exc_value, _traceback))]
    fn __exit__(
        &self,
        _exc_type: Option<Bound<'_, PyAny>>,
        _exc_value: Option<Bound<'_, PyAny>>,
        _traceback: Option<Bound<'_, PyAny>>,
    ) -> bool {
        self.close();
        false
    }
}

// ============================================================================
// Optional validation against a described service's schemas. The checks
// themselves are the core's (`behavior::service_validation`,
// `cortex::rpc_validation`); this binding carries no validator of its own.
// Shared by `MeshRpc` and `AsyncMeshRpc`.
// ============================================================================

/// A service's schemas, compiled once, ready to check JSON bodies.
///
/// Build one per service and keep it. A caller checks its own request
/// before sending and the reply it gets; the typed wrapper does both when
/// a call passes `validate`.
///
/// A body that does not match raises `RpcCodecError` whose message is
/// `nrpc:codec_encode:` (a request) or `nrpc:codec_decode:` (a reply)
/// followed by `net-schema-violation:`. That is the error a body this side
/// cannot send or accept already raises, and it is not retried.
#[pyclass(name = "ServiceValidator", module = "_net", frozen)]
pub struct PyServiceValidator {
    inner: Arc<InnerServiceValidator>,
}

#[pymethods]
impl PyServiceValidator {
    /// Compile the schemas a description declares for `service`. Raises
    /// when it names a codec other than JSON, or a schema is not one the
    /// validator will run: not a JSON Schema, one that refers outside
    /// itself, or one whose pattern needs backtracking.
    #[staticmethod]
    #[pyo3(signature = (service, *, input_schema=None, output_schema=None, codec=None))]
    fn compile(
        service: String,
        input_schema: Option<String>,
        output_schema: Option<String>,
        codec: Option<String>,
    ) -> PyResult<Self> {
        let descriptor = InnerServiceDescriptor {
            input_schema,
            output_schema,
            codec,
            contract: None,
        };
        InnerServiceValidator::compile(&service, &descriptor)
            .map(|inner| Self {
                inner: Arc::new(inner),
            })
            .map_err(|e| RpcError::new_err(format!("validate failed: {e}")))
    }

    /// The service these schemas belong to.
    #[getter]
    fn service(&self) -> String {
        self.inner.service().to_owned()
    }

    /// Whether a request schema is held.
    #[getter]
    fn checks_requests(&self) -> bool {
        self.inner.checks_requests()
    }

    /// Whether a response schema is held.
    #[getter]
    fn checks_replies(&self) -> bool {
        self.inner.checks_replies()
    }

    /// Check a request body, as JSON text. Raises `RpcCodecError` when it
    /// does not match. With no request schema held, every body passes.
    fn check_request(&self, body: &[u8]) -> PyResult<()> {
        self.inner
            .check_json(InnerSide::Caller, InnerDirection::Request, body)
            .map_err(|violation| {
                RpcCodecError::new_err(format!(
                    "{ERR_NRPC_PREFIX}codec_encode: {}",
                    violation.to_reply_body()
                ))
            })
    }

    /// Check a response body, or one item of a stream, as JSON text.
    /// Raises `RpcCodecError` when it does not match. With no response
    /// schema held, every body passes.
    fn check_reply(&self, body: &[u8]) -> PyResult<()> {
        self.inner
            .check_json(InnerSide::Caller, InnerDirection::Reply, body)
            .map_err(|violation| {
                RpcCodecError::new_err(format!(
                    "{ERR_NRPC_PREFIX}codec_decode: {}",
                    violation.to_reply_body()
                ))
            })
    }
}

/// The validator for a service this node has described, requiring a
/// schema for every direction `checks` asks for.
fn local_validator(
    node: &MeshNode,
    service: &str,
    checks: InnerChecks,
) -> PyResult<InnerServiceValidator> {
    let refused = |e: &dyn std::fmt::Display| RpcError::new_err(format!("validate failed: {e}"));
    let descriptor = node.local_service_descriptor(service).ok_or_else(|| {
        refused(&format!(
            "`{service}` is not described; describe it before serving it with checks"
        ))
    })?;
    let validator =
        InnerServiceValidator::compile(service, &descriptor).map_err(|e| refused(&e))?;
    validator.require(checks).map_err(|e| refused(&e))?;
    Ok(validator)
}

/// Serve `bridge` on `service`, checking bodies against the description
/// this node declared for it as `checks` says.
fn serve_checked(
    node: &Arc<MeshNode>,
    service: &str,
    bridge: Arc<dyn RpcHandler>,
    checks: InnerChecks,
) -> PyResult<InnerServeHandle> {
    let validator = local_validator(node, service, checks)?;
    let checked = ValidatingHandler::new(bridge, validator, checks)
        .map_err(|e| RpcError::new_err(format!("validate failed: {e}")))?;
    node.serve_rpc(service, Arc::new(checked))
        .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))
}

/// The streaming form of [`serve_checked`]: the request is checked before
/// the handler runs and every item before it is queued.
fn serve_streaming_checked(
    node: &Arc<MeshNode>,
    service: &str,
    bridge: Arc<dyn RpcStreamingHandler>,
    checks: InnerChecks,
) -> PyResult<InnerServeHandle> {
    let validator = local_validator(node, service, checks)?;
    let checked = ValidatingStreamingHandler::new(bridge, validator, checks)
        .map_err(|e| RpcError::new_err(format!("validate failed: {e}")))?;
    node.serve_rpc_streaming(service, Arc::new(checked))
        .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))
}

/// A validator compiled from what `node_id` announced about its `service`.
fn service_validator(node: &MeshNode, node_id: u64, service: &str) -> PyResult<PyServiceValidator> {
    let refused = |e: &dyn std::fmt::Display| RpcError::new_err(format!("validate failed: {e}"));
    let announced = node
        .service_descriptor(node_id, service)
        .ok_or_else(|| refused(&format!("that node is not known to announce `{service}`")))?;
    InnerServiceValidator::from_announced(service, &announced)
        .map(|inner| PyServiceValidator {
            inner: Arc::new(inner),
        })
        .map_err(|e| refused(&e))
}

fn describe_service(
    node: &Arc<MeshNode>,
    service: String,
    descriptor: InnerServiceDescriptor,
) -> PyResult<PyServiceDescription> {
    let inner = node
        .describe_service(&service, descriptor)
        .map_err(|e| RpcError::new_err(format!("describe failed: {e}")))?;
    let inner = Arc::new(Mutex::new(Some((Arc::clone(node), inner))));
    let registration = crate::keepalive::hold(node, &inner, None);
    Ok(PyServiceDescription {
        inner,
        registration,
        service,
    })
}

/// An announced service as a `dict`: the five fields (`None` when the
/// provider did not declare one) and `whole`.
fn announced_service_dict<'py>(
    py: Python<'py>,
    announced: InnerAnnouncedService,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("whole", announced.fingerprint_matches())?;
    dict.set_item("input_schema", announced.input_schema)?;
    dict.set_item("output_schema", announced.output_schema)?;
    dict.set_item("codec", announced.codec)?;
    dict.set_item("contract", announced.contract)?;
    dict.set_item("fingerprint", announced.fingerprint)?;
    Ok(dict)
}

fn service_descriptor<'py>(
    py: Python<'py>,
    node: &MeshNode,
    node_id: u64,
    service: &str,
) -> PyResult<Option<Bound<'py, PyDict>>> {
    node.service_descriptor(node_id, service)
        .map(|announced| announced_service_dict(py, announced))
        .transpose()
}

fn service_descriptors<'py>(
    py: Python<'py>,
    node: &MeshNode,
    service: &str,
) -> PyResult<Vec<(u64, Bound<'py, PyDict>)>> {
    node.service_descriptors(service)
        .into_iter()
        .map(|(node_id, announced)| Ok((node_id, announced_service_dict(py, announced)?)))
        .collect()
}

fn node_services<'py>(
    py: Python<'py>,
    node: &MeshNode,
    node_id: u64,
) -> PyResult<Vec<(String, Bound<'py, PyDict>)>> {
    node.node_services(node_id)
        .into_iter()
        .map(|(name, announced)| Ok((name, announced_service_dict(py, announced)?)))
        .collect()
}

/// The schema fingerprint of a description: what a provider declaring it
/// announces, and what a caller can select providers on. `None` when it
/// declares neither a schema nor a codec. Whitespace and key order in the
/// schema text do not change it.
#[pyfunction]
#[pyo3(signature = (*, input_schema=None, output_schema=None, codec=None))]
pub fn service_schema_fingerprint(
    input_schema: Option<String>,
    output_schema: Option<String>,
    codec: Option<String>,
) -> Option<String> {
    InnerServiceDescriptor {
        input_schema,
        output_schema,
        codec,
        contract: None,
    }
    .fingerprint()
}

// ============================================================================
// PyRpcStream — synchronous iterator wrapper.
//
// Python iter protocol: `__iter__` returns self, `__next__` blocks
// until the next chunk OR raises StopIteration on EOF. Drop /
// explicit `close()` emits CANCEL to the server.
// ============================================================================

#[pyclass(name = "RpcStream", module = "_net")]
pub struct PyRpcStream {
    inner: Arc<Mutex<Option<InnerRpcStream>>>,
    runtime: Arc<GuardedRuntime>,
    /// Error vocabulary for midstream/terminal failures — see
    /// [`handle_error`]. Set only by the org verbs' factories.
    org_errors: bool,
    /// Set by `close()` — the source of truth for closure. `__next__`
    /// takes the stream out of `inner` for its await, so `close()` used
    /// to find `None`, do nothing, and watch the reader put the call
    /// back (no CANCEL, and iteration resumed). A parked `__next__` is
    /// woken through `close_wake`, and a closed stream is never put
    /// back (SDK audit 2026-10-11).
    closed: Arc<AtomicBool>,
    close_wake: Arc<tokio::sync::Notify>,
    /// Grants without borrowing the stream, so a grant from another
    /// thread reaches a stream parked in `__next__` (it used to be
    /// dropped — a permanent stall on an exhausted window).
    ///
    /// `None` once the stream is closed or terminal: the grant handle holds
    /// an `Arc<MeshNode>`, so a retained finished stream kept the node (and
    /// its `Drop` cleanup) alive after its owner released it (cubic review
    /// of PR #1228).
    grant: Arc<Mutex<Option<::net::adapter::net::mesh_rpc::RpcStreamGrant>>>,
    flow_controlled: bool,
}

impl PyRpcStream {
    /// Wrap a freshly opened stream.
    pub(crate) fn wrap(
        inner: InnerRpcStream,
        runtime: Arc<GuardedRuntime>,
        org_errors: bool,
    ) -> Self {
        let grant = inner.grant_handle();
        let flow_controlled = inner.flow_controlled();
        Self {
            inner: Arc::new(Mutex::new(Some(inner))),
            runtime,
            org_errors,
            closed: Arc::new(AtomicBool::new(false)),
            close_wake: Arc::new(tokio::sync::Notify::new()),
            grant: Arc::new(Mutex::new(Some(grant))),
            flow_controlled,
        }
    }

    /// Wrap a raw stream an org facade seam returned (`org` feature only):
    /// same class as every nRPC stream, but midstream errors classify
    /// through the `org:` vocabulary (§4.4).
    #[cfg(feature = "org")]
    pub(crate) fn from_org_stream(inner: InnerRpcStream, runtime: Arc<GuardedRuntime>) -> Self {
        Self::wrap(inner, runtime, true)
    }
}

#[pymethods]
impl PyRpcStream {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Pull the next chunk. Returns `bytes` for a non-terminal
    /// chunk; raises `StopIteration` on clean EOF; raises an
    /// `RpcError` subclass on terminal non-Ok status.
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let org_errors = self.org_errors;
        let closed = self.closed.clone();
        let close_wake = self.close_wake.clone();
        let grant = self.grant.clone();
        let result = py.detach(|| {
            runtime.block_on(async move {
                if closed.load(Ordering::Acquire) {
                    return Ok(None);
                }
                // Take the inner stream out of the mutex while we
                // await — holding a `std::sync::MutexGuard` across
                // an `.await` is unsound (and clippy-flagged).
                let mut stream = match inner.lock().take() {
                    Some(s) => s,
                    None if closed.load(Ordering::Acquire) => return Ok(None),
                    None => return Err(RpcError::new_err("stream already closed")),
                };
                // Race the next chunk against `close()`. `enable` before
                // the flag re-check, so a close landing in between is
                // never missed.
                let mut woken = std::pin::pin!(close_wake.notified());
                woken.as_mut().enable();
                if closed.load(Ordering::Acquire) {
                    drop(stream); // CANCEL on drop
                    return Ok(None);
                }
                let next = {
                    let pull = std::pin::pin!(stream.next());
                    match futures::future::select(woken, pull).await {
                        futures::future::Either::Left(_) => None,
                        futures::future::Either::Right((item, _)) => Some(item),
                    }
                };
                let Some(next) = next else {
                    // Closed while parked: end iteration; dropping the
                    // stream fires its CANCEL.
                    drop(stream);
                    return Ok(None);
                };
                match next {
                    Some(Ok(bytes)) => {
                        // Put the stream back so subsequent __next__
                        // polls keep going — unless a close landed
                        // meanwhile: a closed call is never revived.
                        let mut slot = inner.lock();
                        if closed.load(Ordering::Acquire) {
                            drop(slot);
                            drop(stream);
                        } else {
                            *slot = Some(stream);
                        }
                        Ok::<Option<Bytes>, PyErr>(Some(bytes))
                    }
                    Some(Err(e)) => {
                        // Mid-stream error — drop the stream (CANCEL
                        // is unnecessary; the server already
                        // terminated us) and surface the error.
                        drop(stream);
                        grant.lock().take();
                        Err(handle_error(org_errors, e))
                    }
                    None => {
                        // Clean EOF — drop the inner stream so the
                        // CANCEL-on-drop guard fires immediately.
                        drop(stream);
                        grant.lock().take();
                        Ok(None)
                    }
                }
            })
        })?;
        match result {
            Some(bytes) => Ok(PyBytes::new(py, &bytes)),
            None => Err(pyo3::exceptions::PyStopIteration::new_err(())),
        }
    }

    /// Grant `n` additional flow-control credits to the server's
    /// pump. The window is `stream_window_initial`, or 64 chunks.
    fn grant(&self, n: u32) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        // The grant spawns its publish, so it needs this mesh's runtime.
        let _entered = self.runtime.enter();
        if let Some(grant) = self.grant.lock().as_ref() {
            grant.grant(n);
        }
    }

    /// `True`: every streaming call has a response window.
    fn flow_controlled(&self) -> bool {
        self.flow_controlled
    }

    /// Close the stream; emits CANCEL to the server (best-effort).
    /// Idempotent, and effective even while another thread is parked
    /// in iteration: that `__next__` wakes and ends the iteration.
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.close_wake.notify_waiters();
        let _ = self.inner.lock().take();
        let _ = self.grant.lock().take();
    }
}

// ============================================================================
// ABI 0x0002 — Client-streaming caller-side (Phase B10-1).
//
// Same Arc<Mutex<Option<InnerClientStreamCallRaw>>> pattern as
// PyRpcStream — take the inner across each block_on so close()
// can race cleanly. finish() takes the inner permanently
// (consumes the call); close() releases without REQUEST_END.
// ============================================================================

/// Close state for the sync streaming classes (`ClientStreamCall`,
/// `DuplexCall` and its split halves).
///
/// Each blocking method takes its call out of the mutex for the await and
/// puts it back after. `close()` used to `take()` only — finding `None`
/// while another thread held the call — and the put-back then revived the
/// call: no CANCEL, and it carried on. `__next__` did not watch the close
/// at all. Now `close()` latches `closed` and wakes every waiter, a
/// put-back after a close drops the call instead (its drop fires CANCEL),
/// and every blocking await races [`Self::closed`] (SDK audit 2026-10-11).
#[derive(Default)]
pub struct CloseSignal {
    closed: AtomicBool,
    wake: tokio::sync::Notify,
}

impl CloseSignal {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.wake.notify_waiters();
    }

    /// Whether `close()` has run.
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Resolves once closed — immediately if it already is.
    async fn closed(&self) {
        let mut woken = std::pin::pin!(self.wake.notified());
        woken.as_mut().enable();
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        woken.await;
    }

    /// Return `value` to `slot`, unless closed meanwhile — then drop it.
    fn put_back<T>(&self, slot: &Mutex<Option<T>>, value: T) {
        let mut guard = slot.lock();
        if self.closed.load(Ordering::Acquire) {
            drop(guard);
            drop(value);
        } else {
            *guard = Some(value);
        }
    }
}

/// Open client-streaming call. Push chunks via ``send(bytes)``,
/// then ``finish()`` to await the terminal response. ``close()``
/// fires CANCEL via the SDK's Drop if finish wasn't reached.
#[pyclass(name = "ClientStreamCall", module = "_net")]
pub struct PyClientStreamCall {
    inner: Arc<Mutex<Option<InnerClientStreamCallRaw>>>,
    runtime: Arc<GuardedRuntime>,
    call_id_cached: u64,
    flow_controlled_cached: bool,
    /// Lets ``close()`` interrupt a pending ``send()`` blocked on
    /// flow-control credit. Same role as the Node binding's
    /// ``close_notify`` — a Notify permit fires the select branch
    /// in send and the call is dropped (CANCEL fires from Drop).
    close_notify: Arc<CloseSignal>,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
}

impl PyClientStreamCall {
    /// Wrap a raw call an org facade seam returned (`org` feature only).
    #[cfg(feature = "org")]
    pub(crate) fn from_org_stream(
        inner: InnerClientStreamCallRaw,
        runtime: Arc<GuardedRuntime>,
    ) -> Self {
        let call_id_cached = inner.call_id();
        let flow_controlled_cached = inner.flow_controlled();
        Self {
            inner: Arc::new(Mutex::new(Some(inner))),
            runtime,
            call_id_cached,
            flow_controlled_cached,
            close_notify: Arc::new(CloseSignal::default()),
            org_errors: true,
        }
    }
}

#[pymethods]
impl PyClientStreamCall {
    /// Push one body chunk. Encodes as the initial REQUEST (first
    /// call) or as a REQUEST_CHUNK (subsequent). Blocks until the
    /// SDK accepts the chunk (under flow control, blocks for one
    /// upload credit).
    ///
    /// Concurrent ``close()`` interrupts the await — send returns
    /// ``RpcError("send aborted by close()")`` instead of hanging
    /// forever on a credit grant that will never arrive.
    fn send<'py>(&self, py: Python<'py>, body: &Bound<'py, PyBytes>) -> PyResult<()> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let closer = self.close_notify.clone();
        let org_errors = self.org_errors;
        let body_bytes = Bytes::copy_from_slice(body.as_bytes());
        py.detach(|| {
            runtime.block_on(async move {
                let mut call = match inner.lock().take() {
                    Some(c) => c,
                    None => return Err(RpcError::new_err("client-stream call already closed")),
                };
                let result = tokio::select! {
                    r = call.send(body_bytes) => r,
                    _ = closer.closed() => {
                        // close() fired. Drop the call (which
                        // fires CANCEL via SDK's Drop).
                        drop(call);
                        return Err(RpcError::new_err("send aborted by close()"));
                    }
                };
                match result {
                    Ok(()) => {
                        closer.put_back(&inner, call);
                        Ok(())
                    }
                    Err(e) => {
                        drop(call);
                        Err(handle_error(org_errors, e))
                    }
                }
            })
        })
    }

    /// Close the upload direction (emit REQUEST_END) and await
    /// the server's terminal response. Consumes the call.
    fn finish<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let closer = self.close_notify.clone();
        let org_errors = self.org_errors;
        let result = py.detach(|| {
            runtime.block_on(async move {
                let call = match inner.lock().take() {
                    Some(c) => c,
                    None => return Err(RpcError::new_err("client-stream call already closed")),
                };
                tokio::select! {
                    r = call.finish() => r.map_err(|e| handle_error(org_errors, e)),
                    _ = closer.closed() => Err(RpcError::new_err("finish aborted by close()")),
                }
            })
        })?;
        Ok(PyBytes::new(py, result.body.as_ref()))
    }

    /// Server-assigned `call_id` for diagnostics / trace
    /// correlation.
    fn call_id(&self) -> u64 {
        self.call_id_cached
    }

    /// ``True`` if the call was opened with a non-``None``
    /// ``request_window_initial``.
    fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    /// Close without finishing. Fires CANCEL via the SDK's Drop
    /// if the initial REQUEST has already flown. Idempotent.
    /// Concurrent in-flight ``send()`` waiting on credit is
    /// interrupted via the close-notify.
    fn close(&self) {
        self.close_notify.close();
        let _ = self.inner.lock().take();
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __exit__(
        &self,
        _exc_type: Option<Bound<'_, PyAny>>,
        _exc_value: Option<Bound<'_, PyAny>>,
        _traceback: Option<Bound<'_, PyAny>>,
    ) -> bool {
        self.close();
        false
    }
}

// ============================================================================
// ABI 0x0002 — Duplex caller-side (Phase B10-1).
// ============================================================================

/// Open duplex call. Combined send + receive surface. Use
/// ``into_split()`` to get independent ``DuplexSink`` +
/// ``DuplexStream`` halves.
#[pyclass(name = "DuplexCall", module = "_net")]
pub struct PyDuplexCall {
    inner: Arc<Mutex<Option<InnerDuplexCallRaw>>>,
    runtime: Arc<GuardedRuntime>,
    call_id_cached: u64,
    flow_controlled_cached: bool,
    /// Same role as ``PyClientStreamCall::close_notify`` — lets
    /// ``close()`` interrupt a pending ``send()`` blocked on
    /// flow-control credit.
    close_notify: Arc<CloseSignal>,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
}

impl PyDuplexCall {
    /// Wrap a raw call an org facade seam returned (`org` feature only).
    #[cfg(feature = "org")]
    pub(crate) fn from_org_stream(inner: InnerDuplexCallRaw, runtime: Arc<GuardedRuntime>) -> Self {
        let call_id_cached = inner.call_id();
        let flow_controlled_cached = inner.flow_controlled();
        Self {
            inner: Arc::new(Mutex::new(Some(inner))),
            runtime,
            call_id_cached,
            flow_controlled_cached,
            close_notify: Arc::new(CloseSignal::default()),
            org_errors: true,
        }
    }
}

#[pymethods]
impl PyDuplexCall {
    /// Push one body chunk to the server.
    ///
    /// Concurrent ``close()`` interrupts the await via the
    /// close-notify (same shape as ``ClientStreamCall.send``).
    fn send<'py>(&self, py: Python<'py>, body: &Bound<'py, PyBytes>) -> PyResult<()> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let closer = self.close_notify.clone();
        let org_errors = self.org_errors;
        let body_bytes = Bytes::copy_from_slice(body.as_bytes());
        py.detach(|| {
            runtime.block_on(async move {
                let mut call = match inner.lock().take() {
                    Some(c) => c,
                    None => return Err(RpcError::new_err("duplex call already closed")),
                };
                let result = tokio::select! {
                    r = call.send(body_bytes) => r,
                    _ = closer.closed() => {
                        drop(call);
                        return Err(RpcError::new_err("send aborted by close()"));
                    }
                };
                match result {
                    Ok(()) => {
                        closer.put_back(&inner, call);
                        Ok(())
                    }
                    Err(e) => {
                        drop(call);
                        Err(handle_error(org_errors, e))
                    }
                }
            })
        })
    }

    /// Close the upload direction (emit REQUEST_END). Response
    /// stream stays open for subsequent ``next()`` calls.
    fn finish_sending(&self, py: Python<'_>) -> PyResult<()> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let closer = self.close_notify.clone();
        let org_errors = self.org_errors;
        py.detach(|| {
            runtime.block_on(async move {
                let mut call = match inner.lock().take() {
                    Some(c) => c,
                    None => return Err(RpcError::new_err("duplex call already closed")),
                };
                // Raced against close(), like `send`: a REQUEST_END publish
                // blocked on a slow peer left the caller parked after
                // close() (cubic review of PR #1228).
                let result = tokio::select! {
                    r = call.finish_sending() => r,
                    _ = closer.closed() => {
                        drop(call);
                        return Err(RpcError::new_err("finish_sending aborted by close()"));
                    }
                };
                closer.put_back(&inner, call);
                result.map_err(|e| handle_error(org_errors, e))
            })
        })
    }

    /// Pull the next response chunk. Returns ``bytes`` on success;
    /// raises ``StopIteration`` on clean EOF; raises an
    /// ``RpcError`` subclass on terminal non-Ok status.
    ///
    /// Python iter protocol — ``DuplexCall`` is iterable. Use it
    /// either as ``for chunk in call:`` or via explicit
    /// ``next(call)``.
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let closer = self.close_notify.clone();
        let org_errors = self.org_errors;
        let result = py.detach(|| {
            runtime.block_on(async move {
                let mut call = match inner.lock().take() {
                    Some(c) => c,
                    None => return Err(RpcError::new_err("duplex call already closed")),
                };
                let next = tokio::select! {
                    n = call.next() => n,
                    _ = closer.closed() => {
                        // close() while parked: end iteration; the drop
                        // fires CANCEL (SDK audit 2026-10-11).
                        drop(call);
                        return Ok(None);
                    }
                };
                match next {
                    Some(Ok(bytes)) => {
                        closer.put_back(&inner, call);
                        Ok::<Option<Bytes>, PyErr>(Some(bytes))
                    }
                    Some(Err(e)) => {
                        drop(call);
                        Err(handle_error(org_errors, e))
                    }
                    None => {
                        drop(call);
                        Ok(None)
                    }
                }
            })
        })?;
        match result {
            Some(bytes) => Ok(PyBytes::new(py, &bytes)),
            None => Err(pyo3::exceptions::PyStopIteration::new_err(())),
        }
    }

    /// Split the call into independent send + receive halves.
    /// Returns ``(sink, stream)``. After ``into_split``, the
    /// original ``DuplexCall`` is "done" — subsequent ``send`` /
    /// ``finish_sending`` / ``__next__`` raise ``RpcError``.
    #[pyo3(name = "into_split")]
    fn split(&self) -> PyResult<(PyDuplexSink, PyDuplexStream)> {
        let call = self
            .inner
            .lock()
            .take()
            .ok_or_else(|| RpcError::new_err("duplex call already closed"))?;
        let call_id = call.call_id();
        let flow_controlled = call.flow_controlled();
        let (sink, stream) = call.into_split();
        Ok((
            PyDuplexSink {
                inner: Arc::new(Mutex::new(Some(sink))),
                runtime: self.runtime.clone(),
                call_id_cached: call_id,
                flow_controlled_cached: flow_controlled,
                close_notify: Arc::new(CloseSignal::default()),
                org_errors: self.org_errors,
            },
            PyDuplexStream {
                inner: Arc::new(Mutex::new(Some(stream))),
                runtime: self.runtime.clone(),
                call_id_cached: call_id,
                close_notify: Arc::new(CloseSignal::default()),
                org_errors: self.org_errors,
            },
        ))
    }

    /// Server-assigned `call_id`.
    fn call_id(&self) -> u64 {
        self.call_id_cached
    }

    /// ``True`` if the call was opened with a non-``None``
    /// ``request_window_initial``.
    fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    /// Close the call. Fires CANCEL via the SDK's Drop.
    /// Idempotent. Concurrent in-flight ``send()`` waiting on
    /// credit is interrupted via the close-notify.
    fn close(&self) {
        self.close_notify.close();
        let _ = self.inner.lock().take();
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __exit__(
        &self,
        _exc_type: Option<Bound<'_, PyAny>>,
        _exc_value: Option<Bound<'_, PyAny>>,
        _traceback: Option<Bound<'_, PyAny>>,
    ) -> bool {
        self.close();
        false
    }
}

/// Send-half of a ``DuplexCall`` after ``into_split``.
#[pyclass(name = "DuplexSink", module = "_net")]
pub struct PyDuplexSink {
    inner: Arc<Mutex<Option<InnerDuplexSink>>>,
    runtime: Arc<GuardedRuntime>,
    call_id_cached: u64,
    flow_controlled_cached: bool,
    /// Same role as ``PyClientStreamCall::close_notify``.
    close_notify: Arc<CloseSignal>,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
}

#[pymethods]
impl PyDuplexSink {
    /// Push one body chunk to the server. Concurrent ``close()``
    /// interrupts the await via the close-notify (same shape as
    /// ``DuplexCall.send``).
    fn send<'py>(&self, py: Python<'py>, body: &Bound<'py, PyBytes>) -> PyResult<()> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let closer = self.close_notify.clone();
        let org_errors = self.org_errors;
        let body_bytes = Bytes::copy_from_slice(body.as_bytes());
        py.detach(|| {
            runtime.block_on(async move {
                let mut sink = match inner.lock().take() {
                    Some(s) => s,
                    None => return Err(RpcError::new_err("duplex sink already closed")),
                };
                let result = tokio::select! {
                    r = sink.send(body_bytes) => r,
                    _ = closer.closed() => {
                        drop(sink);
                        return Err(RpcError::new_err("send aborted by close()"));
                    }
                };
                match result {
                    Ok(()) => {
                        closer.put_back(&inner, sink);
                        Ok(())
                    }
                    Err(e) => {
                        drop(sink);
                        Err(handle_error(org_errors, e))
                    }
                }
            })
        })
    }

    /// Close the upload direction (emit REQUEST_END). Consumes
    /// the sink — subsequent ``send`` raises.
    fn finish(&self, py: Python<'_>) -> PyResult<()> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let closer = self.close_notify.clone();
        let org_errors = self.org_errors;
        py.detach(|| {
            runtime.block_on(async move {
                let sink = match inner.lock().take() {
                    Some(s) => s,
                    None => return Err(RpcError::new_err("duplex sink already closed")),
                };
                tokio::select! {
                    r = sink.finish_sending() => r.map_err(|e| handle_error(org_errors, e)),
                    _ = closer.closed() => Err(RpcError::new_err("finish aborted by close()")),
                }
            })
        })
    }

    fn call_id(&self) -> u64 {
        self.call_id_cached
    }
    fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }
    fn close(&self) {
        self.close_notify.close();
        let _ = self.inner.lock().take();
    }
    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __exit__(
        &self,
        _exc_type: Option<Bound<'_, PyAny>>,
        _exc_value: Option<Bound<'_, PyAny>>,
        _traceback: Option<Bound<'_, PyAny>>,
    ) -> bool {
        self.close();
        false
    }
}

/// Receive-half of a ``DuplexCall`` after ``into_split``.
/// Python iterator over response chunks.
#[pyclass(name = "DuplexStream", module = "_net")]
pub struct PyDuplexStream {
    inner: Arc<Mutex<Option<InnerDuplexStream>>>,
    runtime: Arc<GuardedRuntime>,
    call_id_cached: u64,
    /// See [`CloseSignal`].
    close_notify: Arc<CloseSignal>,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
}

#[pymethods]
impl PyDuplexStream {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let closer = self.close_notify.clone();
        let org_errors = self.org_errors;
        let result = py.detach(|| {
            runtime.block_on(async move {
                let mut stream = match inner.lock().take() {
                    Some(s) => s,
                    None => return Err(RpcError::new_err("duplex stream already closed")),
                };
                use futures::StreamExt;
                let next = tokio::select! {
                    n = stream.next() => n,
                    _ = closer.closed() => {
                        // close() while parked: end iteration; the drop
                        // fires CANCEL (SDK audit 2026-10-11).
                        drop(stream);
                        return Ok(None);
                    }
                };
                match next {
                    Some(Ok(bytes)) => {
                        closer.put_back(&inner, stream);
                        Ok::<Option<Bytes>, PyErr>(Some(bytes))
                    }
                    Some(Err(e)) => {
                        drop(stream);
                        Err(handle_error(org_errors, e))
                    }
                    None => {
                        drop(stream);
                        Ok(None)
                    }
                }
            })
        })?;
        match result {
            Some(bytes) => Ok(PyBytes::new(py, &bytes)),
            None => Err(pyo3::exceptions::PyStopIteration::new_err(())),
        }
    }

    fn call_id(&self) -> u64 {
        self.call_id_cached
    }
    fn close(&self) {
        self.close_notify.close();
        let _ = self.inner.lock().take();
    }
}

// ============================================================================
// ABI 0x0002 — Server-side handler primitives (Phase B10-2).
//
// PyRequestStreamRecv wraps the SDK's RequestStream and is
// handed to Python handlers as a Python iterator over inbound
// chunk bodies. PyResponseSinkSend wraps RpcResponseSink for
// duplex handlers.
//
// Python handler signatures:
//
//   # Client-streaming
//   def handler(stream):
//       total = 0
//       for chunk in stream:
//           total += len(chunk)
//       return total.to_bytes(8, "little")
//
//   # Duplex
//   def handler(stream, sink):
//       for chunk in stream:
//           sink.send(b"echo:" + chunk)
//
// Lifetime: bounded by the handler callback. The SDK's
// underlying RequestStream / RpcResponseSink are taken into
// these wrappers at handler dispatch and dropped when the
// wrappers are dropped (which happens when Python releases its
// references after the handler returns).
// ============================================================================

/// Inbound request-stream iterable for client-streaming + duplex
/// server handlers. Use the Python iter protocol:
/// ``for chunk in stream: ...`` or explicit ``next(stream)``.
/// Raises ``StopIteration`` on EOF (REQUEST_END / CANCEL).
///
/// Carries the per-call streaming context as attributes:
/// ``caller_origin`` (peer identity hash), ``call_id`` (substrate
/// call id), ``deadline_ns`` (Unix-nanos absolute, 0 means
/// "no deadline"), and ``headers`` (list of [name, bytes] tuples).
///
/// **Asyncio adapter.** The class is intentionally a sync
/// iterator — ``__next__`` blocks the calling thread on
/// ``runtime.block_on`` (with the GIL released). Asyncio
/// consumers should bridge via ``asyncio.to_thread``:
///
/// ```python
/// import asyncio
///
/// async def consume_stream(stream):
///     # `asyncio.to_thread(next, stream, None)` runs the
///     # blocking `next()` on the default executor's thread
///     # pool and returns control to the event loop until a
///     # chunk arrives. Once None comes back the stream is done.
///     while (chunk := await asyncio.to_thread(next, stream, None)) is not None:
///         handle(chunk)
/// ```
///
/// This keeps the binding surface minimal (no pyo3-asyncio
/// dependency, no async-method machinery) while still letting
/// asyncio-native handlers drain the stream without blocking
/// their event loop.
#[pyclass(name = "RequestStreamRecv", module = "_net")]
pub struct PyRequestStreamRecv {
    inner: Arc<Mutex<Option<InnerRequestStream>>>,
    runtime: Arc<GuardedRuntime>,
    caller_origin: u64,
    call_id: u64,
    deadline_ns: u64,
    headers: Arc<Vec<(String, Vec<u8>)>>,
}

impl PyRequestStreamRecv {
    /// Wrap a request stream arriving through an ORG serve seam (`org`
    /// feature only).
    ///
    /// The frozen `serve_org_*_bytes_node` seams surface the verified
    /// `OrgCaller` + the stream and drop `RpcStreamingContext`, so the
    /// raw-transport diagnostic getters (`caller_origin`, `call_id`,
    /// `deadline_ns`, `headers`) are UNPOPULATED (0 / empty) on this surface —
    /// attribution rides the handler's `caller` dict, which is verified and
    /// supersedes them. The stream half (chunks + the §2.2 retire signal that
    /// fences iteration to EOF on retirement) is identical to the nRPC
    /// surface's. Documented at the `serve_org_*` verbs.
    #[cfg(feature = "org")]
    pub(crate) fn from_org_request_stream(
        inner: InnerRequestStream,
        runtime: Arc<GuardedRuntime>,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(inner))),
            runtime,
            caller_origin: 0,
            call_id: 0,
            deadline_ns: 0,
            headers: Arc::new(Vec::new()),
        }
    }
}

#[pymethods]
impl PyRequestStreamRecv {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Caller's peer origin hash.
    #[getter]
    fn caller_origin(&self) -> u64 {
        self.caller_origin
    }

    /// Substrate-minted call id (stable for the call lifetime).
    #[getter]
    fn call_id(&self) -> u64 {
        self.call_id
    }

    /// Caller's declared deadline as Unix-nanos absolute; 0 means
    /// no deadline. Handlers MAY observe it to short-circuit
    /// slow work past the wire deadline.
    #[getter]
    fn deadline_ns(&self) -> u64 {
        self.deadline_ns
    }

    /// Initial-REQUEST headers as a list of (name, bytes) tuples.
    /// Names are lowercase per the substrate convention.
    #[getter]
    fn headers<'py>(&self, py: Python<'py>) -> Vec<(String, Bound<'py, PyBytes>)> {
        self.headers
            .iter()
            .map(|(n, v)| (n.clone(), PyBytes::new(py, v)))
            .collect()
    }
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let runtime = self.runtime.clone();
        let inner = self.inner.clone();
        let result: Option<Bytes> = py.detach(|| {
            runtime.block_on(async move {
                let mut stream = match inner.lock().take() {
                    Some(s) => s,
                    None => return None,
                };
                use futures::StreamExt;
                let next = stream.next().await;
                match next {
                    Some(bytes) => {
                        *inner.lock() = Some(stream);
                        Some(bytes)
                    }
                    None => {
                        drop(stream);
                        None
                    }
                }
            })
        });
        match result {
            Some(bytes) => Ok(PyBytes::new(py, &bytes)),
            None => Err(pyo3::exceptions::PyStopIteration::new_err(())),
        }
    }
}

/// A handler's response sink. The inner `Arc` lets a `send_wait` /
/// `asend_wait` in progress keep the sink alive for the length of its
/// wait without holding the slot lock (a sync lock) across it.
pub(crate) type SinkSlot = Arc<Mutex<Option<Arc<InnerRpcResponseSink>>>>;

/// Outbound response sink for streaming and duplex handlers.
/// ``sink.send(bytes)`` never waits: ``True`` if queued, ``False`` if
/// dropped (queue full, or the call is gone). ``sink.send_wait(bytes)``
/// (or ``await sink.asend_wait(bytes)`` in an ``async def`` handler)
/// waits for room instead, so nothing is dropped.
#[pyclass(name = "ResponseSinkSend", module = "_net")]
pub struct PyResponseSinkSend {
    inner: SinkSlot,
}

impl PyResponseSinkSend {
    /// Wrap a response sink arriving through an ORG serve seam (`org`
    /// feature only) — the same wrapper class the nRPC streaming handlers
    /// receive. Returns the wrapper plus its holder — a LIVENESS token the
    /// bridge MUST retain until its handler future resolves: the wrapper
    /// alone drops the sink (and thus the response pump's sender) at
    /// Python's teardown of the arguments, which precedes the handler
    /// result and races the response pump's exit (`0x0006: response pump
    /// failed`).
    #[cfg(feature = "org")]
    pub(crate) fn from_org_response_sink(inner: InnerRpcResponseSink) -> (Self, SinkSlot) {
        let holder = Arc::new(Mutex::new(Some(Arc::new(inner))));
        (
            Self {
                inner: Arc::clone(&holder),
            },
            holder,
        )
    }
}

#[pymethods]
impl PyResponseSinkSend {
    /// Emit one chunk. Returns ``True`` if it was queued, ``False`` if
    /// it was dropped: the call is gone, or the per-call queue is full.
    ///
    /// Non-blocking by design — this is `try_send` into a bounded
    /// 1024-chunk mpsc feeding the response pump. The pump itself
    /// awaits per-call credit (`stream_window_initial` opt-in)
    /// before publishing to the wire; if the pump stalls on
    /// credit, the mpsc fills and excess chunks are dropped (and
    /// counted via `streaming_chunks_dropped_total`) — reported as
    /// ``False``, so a handler can back off and retry rather than
    /// lose the chunk unknowingly.
    fn send<'py>(&self, body: &Bound<'py, PyBytes>) -> bool {
        let guard = self.inner.lock();
        match guard.as_ref() {
            Some(sink) => sink.try_send(Bytes::copy_from_slice(body.as_bytes())),
            None => false,
        }
    }

    /// Emit one chunk, **waiting** for room in the per-call queue instead
    /// of dropping it, so a handler that produces faster than the caller
    /// reads is paced to the caller and loses nothing. Returns ``True``
    /// once queued, ``False`` if the call is gone (stop producing).
    ///
    /// Blocks the calling thread with the GIL released — use it from a
    /// regular (``def``) handler. In an ``async def`` handler, ``await
    /// sink.asend_wait(chunk)`` instead, which does not block the loop.
    fn send_wait<'py>(&self, py: Python<'py>, body: &Bound<'py, PyBytes>) -> bool {
        let body = Bytes::copy_from_slice(body.as_bytes());
        let Some(sink) = self.inner.lock().clone() else {
            return false;
        };
        py.detach(move || match tokio::runtime::Handle::try_current() {
            // A regular handler runs on the runtime's blocking pool,
            // where blocking on the runtime is allowed.
            Ok(handle) => handle.block_on(sink.send_wait(body)).is_ok(),
            // Outside the runtime (a thread of the caller's own): the
            // wait is on a channel and needs no reactor.
            Err(_) => futures::executor::block_on(sink.send_wait(body)).is_ok(),
        })
    }

    /// :meth:`send_wait` for an ``async def`` handler: returns an
    /// awaitable resolving to ``True`` once queued, ``False`` if the call
    /// is gone.
    fn asend_wait<'py>(
        &self,
        py: Python<'py>,
        body: &Bound<'py, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let body = Bytes::copy_from_slice(body.as_bytes());
        let sink = self.inner.lock().clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(match sink {
                Some(sink) => sink.send_wait(body).await.is_ok(),
                None => false,
            })
        })
    }
}

/// `RpcClientStreamingHandler` impl bridging to a Python
/// callable.
struct PyRpcClientStreamingHandler {
    callable: Arc<Py<PyAny>>,
    timeout: Duration,
    runtime: Arc<GuardedRuntime>,
}

#[async_trait::async_trait]
impl RpcClientStreamingHandler for PyRpcClientStreamingHandler {
    async fn call(
        &self,
        ctx: RpcStreamingContext,
        requests: InnerRequestStream,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        let callable = Arc::clone(&self.callable);
        let runtime = self.runtime.clone();
        let stream_inner = Arc::new(Mutex::new(Some(requests)));
        let ctx_caller_origin = ctx.caller_origin;
        let ctx_call_id = ctx.call_id;
        let ctx_deadline_ns = ctx.deadline_ns;
        let ctx_headers = Arc::new(ctx.headers);
        let result = tokio::time::timeout(
            self.timeout,
            tokio::task::spawn_blocking(move || -> Result<HandlerOutcome, String> {
                Python::attach(|py| -> Result<HandlerOutcome, String> {
                    let stream_obj = Py::new(
                        py,
                        PyRequestStreamRecv {
                            inner: stream_inner,
                            runtime,
                            caller_origin: ctx_caller_origin,
                            call_id: ctx_call_id,
                            deadline_ns: ctx_deadline_ns,
                            headers: ctx_headers,
                        },
                    )
                    .map_err(|e| format!("failed to build request stream: {e}"))?;
                    let args = PyTuple::new(py, [stream_obj.into_any()])
                        .map_err(|e| format!("failed to build args: {e}"))?;
                    match callable.call1(py, args) {
                        Ok(ret) => {
                            let bound = ret.into_bound(py);
                            let bytes_vec: Vec<u8> = bound.extract().map_err(|e| {
                                format!("Python client-streaming handler must return bytes: {e}")
                            })?;
                            Ok(HandlerOutcome::Ok(bytes_vec))
                        }
                        Err(pyerr) => {
                            if let Some((code, body)) = extract_app_error(py, &pyerr) {
                                Ok(HandlerOutcome::AppError { code, body })
                            } else {
                                Err(format!("Python client-streaming handler raised: {pyerr}"))
                            }
                        }
                    }
                })
            }),
        )
        .await;
        match result {
            Ok(Ok(outcome)) => finalize_handler_outcome(outcome),
            Ok(Err(join_err)) => Err(RpcHandlerError::Internal(format!(
                "spawn_blocking task panicked: {join_err}"
            ))),
            Err(_) => Err(RpcHandlerError::Internal(format!(
                "Python client-streaming handler did not respond within {} ms",
                self.timeout.as_millis()
            ))),
        }
    }
}

/// `RpcDuplexHandler` impl bridging to a Python callable.
struct PyRpcDuplexHandler {
    callable: Arc<Py<PyAny>>,
    timeout: Duration,
    runtime: Arc<GuardedRuntime>,
}

#[async_trait::async_trait]
impl RpcDuplexHandler for PyRpcDuplexHandler {
    async fn call(
        &self,
        ctx: RpcStreamingContext,
        requests: InnerRequestStream,
        responses: InnerRpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        let callable = Arc::clone(&self.callable);
        let runtime = self.runtime.clone();
        let stream_inner = Arc::new(Mutex::new(Some(requests)));
        let sink_inner = Arc::new(Mutex::new(Some(Arc::new(responses))));
        // PY-2 liveness holder (the org_serve.rs fix's mechanism,
        // 15484b985): the wrapper below drops the sink at Python's
        // argument teardown — BEFORE the spawn_blocking result deposit —
        // and the response pump then exits on an empty queue while the
        // handler result is still undelivered, the exact window that
        // misfiles the handler's completion as `PumpFailed` (wire
        // `0x0006: response pump failed`) under `run_stream_call_supervisor`.
        // Retained until this handler future resolves (dropped in the
        // resolving poll), so the pump's sender outlives the result
        // deposit — the ordering in-process async handlers already have.
        let sink_liveness = Arc::clone(&sink_inner);
        let ctx_caller_origin = ctx.caller_origin;
        let ctx_call_id = ctx.call_id;
        let ctx_deadline_ns = ctx.deadline_ns;
        let ctx_headers = Arc::new(ctx.headers);
        let result = tokio::time::timeout(
            self.timeout,
            tokio::task::spawn_blocking(move || -> Result<HandlerOutcome, String> {
                Python::attach(|py| -> Result<HandlerOutcome, String> {
                    let stream_obj = Py::new(
                        py,
                        PyRequestStreamRecv {
                            inner: stream_inner,
                            runtime,
                            caller_origin: ctx_caller_origin,
                            call_id: ctx_call_id,
                            deadline_ns: ctx_deadline_ns,
                            headers: ctx_headers,
                        },
                    )
                    .map_err(|e| format!("failed to build request stream: {e}"))?;
                    let sink_obj = Py::new(py, PyResponseSinkSend { inner: sink_inner })
                        .map_err(|e| format!("failed to build response sink: {e}"))?;
                    let args = PyTuple::new(py, [stream_obj.into_any(), sink_obj.into_any()])
                        .map_err(|e| format!("failed to build args: {e}"))?;
                    match callable.call1(py, args) {
                        Ok(_) => Ok(HandlerOutcome::Ok(Vec::new())),
                        Err(pyerr) => {
                            // Same Application-error mapping the
                            // client-streaming path uses — a Python
                            // handler raising the typed Application
                            // exception surfaces as
                            // RpcStatus::Application(code) on the
                            // caller side rather than collapsing to
                            // Internal.
                            if let Some((code, body)) = extract_app_error(py, &pyerr) {
                                Ok(HandlerOutcome::AppError { code, body })
                            } else {
                                Err(format!("Python duplex handler raised: {pyerr}"))
                            }
                        }
                    }
                })
            }),
        )
        .await;
        // The liveness holder dies with the resolving poll — the pump's
        // sender lives at least as long as the handler's result is
        // undelivered (see its construction above).
        drop(sink_liveness);
        match result {
            Ok(Ok(outcome)) => match finalize_handler_outcome(outcome) {
                // Duplex returns Result<(), _> — discard the body
                // on Ok (it's always an empty Vec); App/Internal
                // errors pass through.
                Ok(_) => Ok(()),
                Err(e) => Err(e),
            },
            Ok(Err(join_err)) => Err(RpcHandlerError::Internal(format!(
                "spawn_blocking task panicked: {join_err}"
            ))),
            Err(_) => Err(RpcHandlerError::Internal(format!(
                "Python duplex handler did not respond within {} ms",
                self.timeout.as_millis()
            ))),
        }
    }
}

/// Async `RpcStreamingHandler` impl bridging to a Python
/// coroutine. Signature: `async def handler(req: bytes, sink:
/// ResponseSinkSend) -> None`. Mirrors PyAsyncRpcDuplexHandler
/// minus the request-stream half.
struct PyAsyncRpcStreamingHandler {
    callable: Arc<Py<PyAny>>,
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcStreamingHandler for PyAsyncRpcStreamingHandler {
    async fn call(
        &self,
        ctx: RpcContext,
        sink: InnerRpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        let callable = Arc::clone(&self.callable);
        let req_body = ctx.payload.body;
        drive_async_handler(
            "async streaming handler",
            self.timeout,
            ctx.cancellation,
            move |py| {
                let req_obj = PyBytes::new(py, &req_body);
                let sink_obj = Py::new(
                    py,
                    PyResponseSinkSend {
                        inner: Arc::new(Mutex::new(Some(Arc::new(sink)))),
                    },
                )?;
                let args =
                    PyTuple::new(py, [req_obj.into_any(), sink_obj.into_bound(py).into_any()])?;
                callable.call1(py, args)
            },
            |_py, _value| Ok(Vec::new()),
        )
        .await
        .map(|_| ())
    }
}

/// `RpcStreamingHandler` impl bridging to a sync Python callable.
/// Signature: `handler(req: bytes, sink: ResponseSinkSend) -> None`.
/// The handler emits zero-or-more chunks via `sink.send(bytes)`
/// and returns when the stream is complete. Substrate emits the
/// terminal frame at handler-return.
struct PyRpcStreamingHandler {
    callable: Arc<Py<PyAny>>,
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcStreamingHandler for PyRpcStreamingHandler {
    async fn call(
        &self,
        ctx: RpcContext,
        sink: InnerRpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        let callable = Arc::clone(&self.callable);
        let sink_inner = Arc::new(Mutex::new(Some(Arc::new(sink))));
        // PY-2 liveness holder — same mechanism and window as
        // `PyRpcDuplexHandler`'s: the sink wrapper drops at Python's
        // argument teardown, BEFORE the spawn_blocking result deposit,
        // and a pump exit in that window misfiles the handler's
        // completion as `PumpFailed` (wire `0x0006: response pump
        // failed`). Retained until this handler future resolves.
        let sink_liveness = Arc::clone(&sink_inner);
        let payload_bytes: Vec<u8> = ctx.payload.body.to_vec();
        let result = tokio::time::timeout(
            self.timeout,
            tokio::task::spawn_blocking(move || -> Result<HandlerOutcome, String> {
                Python::attach(|py| -> Result<HandlerOutcome, String> {
                    let req_obj = PyBytes::new(py, &payload_bytes);
                    let sink_obj = Py::new(py, PyResponseSinkSend { inner: sink_inner })
                        .map_err(|e| format!("failed to build response sink: {e}"))?;
                    let sink_bound = sink_obj.into_bound(py);
                    let args = PyTuple::new(py, [req_obj.into_any(), sink_bound.into_any()])
                        .map_err(|e| format!("failed to build args: {e}"))?;
                    match callable.call1(py, args) {
                        Ok(_) => Ok(HandlerOutcome::Ok(Vec::new())),
                        Err(pyerr) => {
                            if let Some((code, body)) = extract_app_error(py, &pyerr) {
                                Ok(HandlerOutcome::AppError { code, body })
                            } else {
                                Err(format!("Python streaming handler raised: {pyerr}"))
                            }
                        }
                    }
                })
            }),
        )
        .await;
        // The liveness holder dies with the resolving poll — the pump's
        // sender lives at least as long as the handler's result is
        // undelivered (see its construction above).
        drop(sink_liveness);
        match result {
            Ok(Ok(outcome)) => match finalize_handler_outcome(outcome) {
                Ok(_) => Ok(()),
                Err(e) => Err(e),
            },
            Ok(Err(join_err)) => Err(RpcHandlerError::Internal(format!(
                "spawn_blocking task panicked: {join_err}"
            ))),
            Err(_) => Err(RpcHandlerError::Internal(format!(
                "Python streaming handler did not respond within {} ms",
                self.timeout.as_millis()
            ))),
        }
    }
}

/// Sentinel for the abort path of `block_until_cancellable`. The
/// Apply the optional ``Cancellable`` from the user's opts to the
/// inner ``CallOptions``: reserves a token on the substrate, arms
/// the Cancellable, and populates ``inner_opts.cancel_token``.
///
/// Returns a Py<PyCancellable> reference (cloned under the GIL) so
/// the caller can run [`disarm_cancellable`] on completion.
///
/// v3 / C-A2: delegates entirely to the substrate's
/// ``Mesh::reserve_cancel_token`` / ``Mesh::cancel`` primitives —
/// the pyo3 binding no longer owns a local spawn+abort registry.
fn apply_cancellable(
    mesh: &Arc<MeshNode>,
    cancel: Option<&Py<PyCancellable>>,
    inner_opts: &mut InnerCallOptions,
) -> Option<Py<PyCancellable>> {
    let cancel_py = cancel?;
    let (cloned, token) = Python::attach(|py| {
        let token = cancel_py.bind(py).borrow().arm(Arc::clone(mesh));
        (cancel_py.clone_ref(py), token)
    });
    inner_opts.cancel_token = Some(token);
    Some(cloned)
}

/// Disarm the Cancellable returned by [`apply_cancellable`], so a
/// subsequent `cancel()` on it doesn't try to call
/// `Mesh::cancel(token)` for an already-resolved token. Idempotent.
fn disarm_cancellable(cancel: Option<Py<PyCancellable>>) {
    if let Some(c) = cancel {
        Python::attach(|py| c.bind(py).borrow().disarm());
    }
}

// ============================================================================
// Observer + metrics POD shapes (S2-A2).
//
// Mirrors the napi binding's `RpcCallEventJs` / `ServiceMetricsJs`
// / `RpcMetricsSnapshotJs` shapes. The only Python-specific
// choices are:
//   - u64 fields → plain Python int (PyO3 handles the conversion;
//     no `BigInt` equivalent needed because Python ints are
//     arbitrary precision).
//   - `RpcCallStatus` tagged union → `status_kind: str` +
//     `status_message: Optional[str]`. Same shape as the JS POD.
//   - `RpcDirection` enum → `direction: str` (`"outbound"` /
//     `"inbound"`).
// ============================================================================

/// Single observed RPC call boundary. Surfaced to the observer
/// callback installed via `MeshRpc.set_observer`. Read fields
/// directly — all attributes are plain ints / strs.
#[pyclass(name = "RpcCallEvent", module = "_net", get_all)]
pub struct PyRpcCallEvent {
    /// 64-bit node id of the calling node.
    pub caller: u64,
    /// 64-bit node id of the responding node.
    pub callee: u64,
    /// Service / method name.
    pub method: String,
    /// Elapsed time in milliseconds.
    pub latency_ms: u32,
    /// `"ok"` | `"error"` | `"timeout"` | `"canceled"`. Match on
    /// this discriminant before reading `status_message`.
    pub status_kind: String,
    /// Populated only when `status_kind == "error"`. Carries an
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
    /// Unix-ms timestamp captured at fire time.
    pub ts_unix_ms: u64,
}

impl From<&InnerRpcCallEvent> for PyRpcCallEvent {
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
            caller: evt.caller,
            callee: evt.callee,
            method: evt.method.clone(),
            latency_ms: evt.latency_ms,
            status_kind: status_kind.to_string(),
            status_message,
            request_bytes: evt.request_bytes,
            response_bytes: evt.response_bytes,
            direction: direction.to_string(),
            ts_unix_ms: evt.ts_unix_ms,
        }
    }
}

/// Per-service caller- + server-side nRPC counters at a point
/// in time. Element of `RpcMetricsSnapshot.services`.
#[pyclass(name = "ServiceMetrics", module = "_net", get_all)]
pub struct PyServiceMetrics {
    pub service: String,
    // ---- caller-side ----
    pub calls_total: u64,
    pub errors_no_route: u64,
    pub errors_timeout: u64,
    pub errors_server: u64,
    pub errors_transport: u64,
    pub in_flight: i64,
    pub latency_sum_ns: u64,
    pub latency_count: u64,
    pub latency_buckets: Vec<u64>,
    // ---- server-side ----
    pub handler_invocations_total: u64,
    pub handler_panics_total: u64,
    pub handler_in_flight: i64,
    pub handler_duration_sum_ns: u64,
    pub handler_duration_count: u64,
    pub handler_duration_buckets: Vec<u64>,
    pub streaming_chunks_emitted_total: u64,
    pub streaming_chunks_dropped_total: u64,
    pub capability_denied_total: u64,
}

impl From<&InnerServiceMetrics> for PyServiceMetrics {
    fn from(m: &InnerServiceMetrics) -> Self {
        Self {
            service: m.service.clone(),
            calls_total: m.calls_total,
            errors_no_route: m.errors_no_route,
            errors_timeout: m.errors_timeout,
            errors_server: m.errors_server,
            errors_transport: m.errors_transport,
            in_flight: m.in_flight,
            latency_sum_ns: m.latency_sum_ns,
            latency_count: m.latency_count,
            latency_buckets: m.latency_buckets.clone(),
            handler_invocations_total: m.handler_invocations_total,
            handler_panics_total: m.handler_panics_total,
            handler_in_flight: m.handler_in_flight,
            handler_duration_sum_ns: m.handler_duration_sum_ns,
            handler_duration_count: m.handler_duration_count,
            handler_duration_buckets: m.handler_duration_buckets.clone(),
            streaming_chunks_emitted_total: m.streaming_chunks_emitted_total,
            streaming_chunks_dropped_total: m.streaming_chunks_dropped_total,
            capability_denied_total: m.capability_denied_total,
        }
    }
}

/// Snapshot of the per-service nRPC metrics registry. Returned
/// by `MeshRpc.metrics_snapshot`.
#[pyclass(name = "RpcMetricsSnapshot", module = "_net", get_all)]
pub struct PyRpcMetricsSnapshot {
    /// One entry per service that has been called at least once
    /// since the mesh was created. Sorted by service name.
    pub services: Vec<Py<PyServiceMetrics>>,
    /// Cumulative count of observer events dropped because the
    /// observer's bounded buffer was full (v3 / O-A2). Climbing
    /// values indicate the installed Python callback can't keep
    /// up with the dispatch rate; push events into a
    /// :class:`queue.Queue` and drain off a dedicated thread.
    pub observer_dropped_total: u64,
}

// ----------------------------------------------------------------------
// Observer dispatch — delegates to the substrate's ObserverChannel
// (N4 consolidation). This binding contributes only the
// GIL-acquiring Python-callable invocation closure; the bounded
// mpsc + drop counter live in
// `::net::adapter::net::cortex::ObserverChannel`.
// ----------------------------------------------------------------------

// ============================================================================
// PyMeshRpc — the public envelope class.
//
// Constructed via `MeshRpc(net_mesh)` — takes the existing NetMesh
// and shares its MeshNode + tokio runtime.
//
// Async equivalent: :class:`AsyncMeshRpc` — same `MeshNode`,
// awaitable `call` / `call_streaming` / `serve` (accepts `async def`
// handlers).
// ============================================================================

#[pyclass(name = "MeshRpc", module = "_net")]
pub struct PyMeshRpc {
    node: Arc<MeshNode>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyMeshRpc {
    /// Build a MeshRpc against an existing NetMesh. Cheap
    /// (`Arc::clone`); call once per mesh and reuse.
    #[new]
    fn new(mesh: &crate::mesh_bindings::NetMesh) -> PyResult<Self> {
        let node = mesh.node_arc_clone()?;
        let runtime = mesh.runtime_arc();
        Ok(PyMeshRpc { node, runtime })
    }

    /// Register a synchronous Python handler on `service`.
    /// `handler` must be callable as `handler(req: bytes) -> bytes`.
    ///
    /// Returns a [`PyServeHandle`] context manager whose `close()`
    /// unregisters; in-flight handlers continue to completion
    /// after close.
    ///
    /// `handler_timeout_ms` caps the per-call wait for the Python
    /// handler to respond — defaults to 60 000 (60s). A wedged
    /// handler past the cap surfaces to the caller as
    /// `RpcStatus::Internal` "Python handler did not respond
    /// within N ms" so the in-flight slot doesn't leak. Set to
    /// 0 to disable the cap (not recommended — a stuck handler
    /// will hold a runtime worker indefinitely).
    ///
    /// `check_requests` / `check_replies` check bodies against the
    /// description this node declared for `service` (`describe_service`,
    /// which must come first): each request before the handler runs, each
    /// reply before it is sent. A request that fails is answered with
    /// status `0x8002` and the handler does not run; a reply that fails is
    /// withheld and answered with `0x8003`. Raises, registering nothing,
    /// when the service is not described, its description names a codec
    /// other than JSON, or it has no schema for a direction asked for.
    #[pyo3(signature = (service, handler, handler_timeout_ms=None, *, check_requests=false, check_replies=false))]
    fn serve(
        &self,
        service: String,
        handler: Py<PyAny>,
        handler_timeout_ms: Option<u64>,
        check_requests: bool,
        check_replies: bool,
    ) -> PyResult<PyServeHandle> {
        let timeout = resolve_handler_timeout(handler_timeout_ms);
        let rust_handler = Arc::new(PyRpcHandler {
            callable: Arc::new(handler),
            timeout,
        });
        let checks = InnerChecks {
            requests: check_requests,
            replies: check_replies,
        };
        // serve_rpc spawns the bridge task synchronously at register
        // time (see substrate mesh_rpc.rs build_request_grant_emitter +
        // dispatcher spawn). Enter the runtime so Handle::current()
        // resolves; without this we panic with "no reactor running".
        let _enter = self.runtime.enter();
        let inner = if checks == InnerChecks::NONE {
            self.node
                .serve_rpc(&service, rust_handler)
                .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))?
        } else {
            serve_checked(&self.node, &service, rust_handler, checks)?
        };
        Ok(PyServeHandle::registered(
            &self.node,
            inner,
            self.runtime.handle().clone(),
        ))
    }

    /// Direct-addressed unary call. Caller specifies
    /// `target_node_id`; the SDK does NOT consult the capability
    /// index. Returns the response body as `bytes`; raises an
    /// `RpcError` subclass on failure.
    ///
    /// Pass ``opts={'cancel': cancel}`` with a ``Cancellable`` to
    /// allow another thread to abort the call mid-flight.
    #[pyo3(signature = (target_node_id, service, request, opts=None))]
    fn call<'py>(
        &self,
        py: Python<'py>,
        target_node_id: u64,
        service: String,
        request: &Bound<'py, PyBytes>,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        check_cancel_keys_exclusive(opts)?;
        let cancel = extract_cancellable(opts)?;
        let raw_cancel_token = extract_cancel_token(opts)?;
        let mut inner_opts = call_options_from_dict(opts)?;
        if let Some(t) = raw_cancel_token {
            inner_opts.cancel_token = Some(t);
        }
        let armed_cancel = apply_cancellable(&self.node, cancel.as_ref(), &mut inner_opts);
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let runtime = self.runtime.clone();
        let node = self.node.clone();
        let result = py.detach(|| {
            runtime.block_on(async move {
                node.call(target_node_id, &service, req_bytes, inner_opts)
                    .await
            })
        });
        disarm_cancellable(armed_cancel);
        Ok(PyBytes::new(
            py,
            result.map_err(rpc_error_to_pyerr)?.body.as_ref(),
        ))
    }

    /// Service-discovery unary call. Resolves `service` against
    /// the local capability index (`nrpc:<service>` tags),
    /// applies the routing policy, calls.
    ///
    /// Pass ``opts={'cancel': cancel}`` with a ``Cancellable`` to
    /// allow another thread to abort the call mid-flight.
    #[pyo3(signature = (service, request, opts=None))]
    fn call_service<'py>(
        &self,
        py: Python<'py>,
        service: String,
        request: &Bound<'py, PyBytes>,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        check_cancel_keys_exclusive(opts)?;
        let cancel = extract_cancellable(opts)?;
        let raw_cancel_token = extract_cancel_token(opts)?;
        let mut inner_opts = call_options_from_dict(opts)?;
        if let Some(t) = raw_cancel_token {
            inner_opts.cancel_token = Some(t);
        }
        let armed_cancel = apply_cancellable(&self.node, cancel.as_ref(), &mut inner_opts);
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let runtime = self.runtime.clone();
        let node = self.node.clone();
        let result = py.detach(|| {
            runtime
                .block_on(async move { node.call_service(&service, req_bytes, inner_opts).await })
        });
        disarm_cancellable(armed_cancel);
        Ok(PyBytes::new(
            py,
            result.map_err(rpc_error_to_pyerr)?.body.as_ref(),
        ))
    }

    /// ``call_service``, with the target chosen using an exact-provider
    /// readiness capture of ``nrpc:<service>`` (``SensingWatch.snapshot()``).
    /// The Rust SDK's own sensed call runs underneath:
    ///
    /// - candidates are authorized exactly as ``call_service`` authorizes
    ///   them;
    /// - the best-ranked viable one is called, otherwise the routing policy
    ///   chooses among the unverdicted ones;
    /// - nothing is pruned, and the target is invoked once, never retried.
    ///
    /// A snapshot of another capability is no evidence.
    #[cfg(feature = "org")]
    #[pyo3(signature = (service, request, readiness, opts=None))]
    fn call_service_sensed<'py>(
        &self,
        py: Python<'py>,
        service: String,
        request: &Bound<'py, PyBytes>,
        readiness: &crate::sensing::PySensingSnapshot,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        // The same cancellation setup as `call_service`: a `Cancellable` or a
        // raw `cancel_token` must reach the sensed call too.
        check_cancel_keys_exclusive(opts)?;
        let cancel = extract_cancellable(opts)?;
        let raw_cancel_token = extract_cancel_token(opts)?;
        let mut inner_opts = call_options_from_dict(opts)?;
        if let Some(t) = raw_cancel_token {
            inner_opts.cancel_token = Some(t);
        }
        let armed_cancel = apply_cancellable(&self.node, cancel.as_ref(), &mut inner_opts);
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let readiness = readiness.inner.clone();
        let runtime = self.runtime.clone();
        let node = self.node.clone();
        let result = py.detach(|| {
            runtime.block_on(async move {
                net_sdk::mesh_rpc::call_service_sensed_on_node(
                    &node, &service, req_bytes, inner_opts, &readiness,
                )
                .await
            })
        });
        disarm_cancellable(armed_cancel);
        Ok(PyBytes::new(
            py,
            result.map_err(rpc_error_to_pyerr)?.body.as_ref(),
        ))
    }

    /// Open a streaming-response call. Returns an [`PyRpcStream`];
    /// drain via the iterator protocol. Drop / `close()` emits
    /// CANCEL to the server. Pass ``opts={'cancel': cancel}`` to
    /// allow mid-stream cancel via :class:`Cancellable`.
    #[pyo3(signature = (target_node_id, service, request, opts=None))]
    fn call_streaming<'py>(
        &self,
        py: Python<'py>,
        target_node_id: u64,
        service: String,
        request: &Bound<'py, PyBytes>,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<PyRpcStream> {
        check_cancel_keys_exclusive(opts)?;
        let cancel = extract_cancellable(opts)?;
        let raw_cancel_token = extract_cancel_token(opts)?;
        let mut inner_opts = call_options_from_dict(opts)?;
        if let Some(t) = raw_cancel_token {
            inner_opts.cancel_token = Some(t);
        }
        // armed_cancel is dropped here — the Cancellable's stored
        // (mesh, token) outlives this call via the substrate
        // registry. Cancel mid-stream still works because the
        // substrate's cancel-watcher task closes the pending
        // entry when Mesh::cancel(token) fires.
        let _armed = apply_cancellable(&self.node, cancel.as_ref(), &mut inner_opts);
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let runtime = self.runtime.clone();
        let node = self.node.clone();
        let inner = py.detach(|| {
            runtime.block_on(async move {
                node.call_streaming(target_node_id, &service, req_bytes, inner_opts)
                    .await
                    .map_err(rpc_error_to_pyerr)
            })
        })?;
        Ok(PyRpcStream::wrap(inner, self.runtime.clone(), false))
    }

    /// ``call_service_streaming``, with the target chosen using an
    /// exact-provider readiness capture of ``nrpc:<service>``, exactly as
    /// :meth:`call_service_sensed` chooses it. Same cancellation options as
    /// ``call_service_streaming``. A snapshot of another capability is no
    /// evidence.
    #[cfg(feature = "org")]
    #[pyo3(signature = (service, request, readiness, opts=None))]
    fn call_service_streaming_sensed<'py>(
        &self,
        py: Python<'py>,
        service: String,
        request: &Bound<'py, PyBytes>,
        readiness: &crate::sensing::PySensingSnapshot,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<PyRpcStream> {
        check_cancel_keys_exclusive(opts)?;
        let cancel = extract_cancellable(opts)?;
        let raw_cancel_token = extract_cancel_token(opts)?;
        let mut inner_opts = call_options_from_dict(opts)?;
        if let Some(t) = raw_cancel_token {
            inner_opts.cancel_token = Some(t);
        }
        let _armed = apply_cancellable(&self.node, cancel.as_ref(), &mut inner_opts);
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let readiness = readiness.inner.clone();
        let runtime = self.runtime.clone();
        let node = self.node.clone();
        let inner = py.detach(|| {
            runtime.block_on(async move {
                net_sdk::mesh_rpc::call_service_streaming_sensed_on_node(
                    &node, &service, req_bytes, inner_opts, &readiness,
                )
                .await
                .map_err(rpc_error_to_pyerr)
            })
        })?;
        Ok(PyRpcStream::wrap(inner, self.runtime.clone(), false))
    }

    /// Capability-routed streaming call. Resolves ``service``
    /// against the local capability index, applies routing +
    /// cap-auth gate (mirrors :meth:`call_service`), then opens
    /// the streaming call (mirrors :meth:`call_streaming` for the
    /// returned iterator shape).
    ///
    /// Used by :func:`net.tool.call_tool_streaming` for streaming
    /// tool invocations. Pass ``opts={'cancel': cancel}`` for
    /// mid-stream cancel via :class:`Cancellable`.
    #[pyo3(signature = (service, request, opts=None))]
    fn call_service_streaming<'py>(
        &self,
        py: Python<'py>,
        service: String,
        request: &Bound<'py, PyBytes>,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<PyRpcStream> {
        check_cancel_keys_exclusive(opts)?;
        let cancel = extract_cancellable(opts)?;
        let raw_cancel_token = extract_cancel_token(opts)?;
        let mut inner_opts = call_options_from_dict(opts)?;
        if let Some(t) = raw_cancel_token {
            inner_opts.cancel_token = Some(t);
        }
        let _armed = apply_cancellable(&self.node, cancel.as_ref(), &mut inner_opts);
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let runtime = self.runtime.clone();
        let node = self.node.clone();
        let inner = py.detach(|| {
            runtime.block_on(async move {
                node.call_service_streaming(&service, req_bytes, inner_opts)
                    .await
                    .map_err(rpc_error_to_pyerr)
            })
        })?;
        Ok(PyRpcStream::wrap(inner, self.runtime.clone(), false))
    }

    /// Open a client-streaming call. Returns a
    /// :class:`ClientStreamCall`; push chunks via ``call.send(bytes)``
    /// then ``call.finish()`` to await the terminal response. The
    /// initial REQUEST is published lazily on the first ``send``
    /// (or on ``finish`` for the degenerate zero-send path). Pass
    /// ``opts={'cancel': cancel}`` to allow mid-stream cancel via
    /// :class:`Cancellable`.
    #[pyo3(signature = (target_node_id, service, opts=None))]
    fn call_client_stream(
        &self,
        py: Python<'_>,
        target_node_id: u64,
        service: String,
        opts: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<PyClientStreamCall> {
        check_cancel_keys_exclusive(opts)?;
        let cancel = extract_cancellable(opts)?;
        let raw_cancel_token = extract_cancel_token(opts)?;
        let mut inner_opts = call_options_from_dict(opts)?;
        if let Some(t) = raw_cancel_token {
            inner_opts.cancel_token = Some(t);
        }
        let _armed = apply_cancellable(&self.node, cancel.as_ref(), &mut inner_opts);
        let runtime = self.runtime.clone();
        let node = self.node.clone();
        let inner = py.detach(|| {
            runtime.block_on(async move {
                node.call_client_stream(target_node_id, &service, inner_opts)
                    .await
                    .map_err(rpc_error_to_pyerr)
            })
        })?;
        let call_id = inner.call_id();
        let flow_controlled = inner.flow_controlled();
        Ok(PyClientStreamCall {
            inner: Arc::new(Mutex::new(Some(inner))),
            runtime: self.runtime.clone(),
            call_id_cached: call_id,
            flow_controlled_cached: flow_controlled,
            close_notify: Arc::new(CloseSignal::default()),
            org_errors: false,
        })
    }

    /// Open a duplex call. Returns a :class:`DuplexCall` with both
    /// send + receive surfaces. Pass
    /// ``opts={'request_window_initial': N}`` / ``opts={'stream_window_initial': N}``
    /// to enable per-direction flow control, or
    /// ``opts={'cancel': cancel}`` for mid-stream cancel via
    /// :class:`Cancellable`.
    #[pyo3(signature = (target_node_id, service, opts=None))]
    fn call_duplex(
        &self,
        py: Python<'_>,
        target_node_id: u64,
        service: String,
        opts: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<PyDuplexCall> {
        check_cancel_keys_exclusive(opts)?;
        let cancel = extract_cancellable(opts)?;
        let raw_cancel_token = extract_cancel_token(opts)?;
        let mut inner_opts = call_options_from_dict(opts)?;
        if let Some(t) = raw_cancel_token {
            inner_opts.cancel_token = Some(t);
        }
        let _armed = apply_cancellable(&self.node, cancel.as_ref(), &mut inner_opts);
        let runtime = self.runtime.clone();
        let node = self.node.clone();
        let inner = py.detach(|| {
            runtime.block_on(async move {
                node.call_duplex(target_node_id, &service, inner_opts)
                    .await
                    .map_err(rpc_error_to_pyerr)
            })
        })?;
        let call_id = inner.call_id();
        let flow_controlled = inner.flow_controlled();
        Ok(PyDuplexCall {
            inner: Arc::new(Mutex::new(Some(inner))),
            runtime: self.runtime.clone(),
            call_id_cached: call_id,
            flow_controlled_cached: flow_controlled,
            close_notify: Arc::new(CloseSignal::default()),
            org_errors: false,
        })
    }

    /// Register a Python client-streaming handler on ``service``.
    /// ``handler`` must be callable as
    /// ``handler(stream: RequestStreamRecv) -> bytes``. Iterate
    /// ``stream`` to drain inbound chunks; return ``bytes`` as the
    /// terminal response.
    #[pyo3(signature = (service, handler, handler_timeout_ms=None))]
    fn serve_client_stream(
        &self,
        service: String,
        handler: Py<PyAny>,
        handler_timeout_ms: Option<u64>,
    ) -> PyResult<PyServeHandle> {
        let timeout = resolve_handler_timeout(handler_timeout_ms);
        let rust_handler = Arc::new(PyRpcClientStreamingHandler {
            callable: Arc::new(handler),
            timeout,
            runtime: self.runtime.clone(),
        });
        let _enter = self.runtime.enter();
        let inner = self
            .node
            .serve_rpc_client_stream(&service, rust_handler)
            .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))?;
        Ok(PyServeHandle::registered(
            &self.node,
            inner,
            self.runtime.handle().clone(),
        ))
    }

    /// Register a Python duplex handler on ``service``. ``handler``
    /// must be callable as
    /// ``handler(stream: RequestStreamRecv, sink: ResponseSinkSend) -> None``.
    /// Drain ``stream`` for inbound chunks; emit response chunks
    /// via ``sink.send(bytes)``.
    #[pyo3(signature = (service, handler, handler_timeout_ms=None))]
    fn serve_duplex(
        &self,
        service: String,
        handler: Py<PyAny>,
        handler_timeout_ms: Option<u64>,
    ) -> PyResult<PyServeHandle> {
        let timeout = resolve_handler_timeout(handler_timeout_ms);
        let rust_handler = Arc::new(PyRpcDuplexHandler {
            callable: Arc::new(handler),
            timeout,
            runtime: self.runtime.clone(),
        });
        let _enter = self.runtime.enter();
        let inner = self
            .node
            .serve_rpc_duplex(&service, rust_handler)
            .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))?;
        Ok(PyServeHandle::registered(
            &self.node,
            inner,
            self.runtime.handle().clone(),
        ))
    }

    /// Register a Python server-streaming handler on ``service``.
    /// ``handler`` must be callable as
    /// ``handler(req: bytes, sink: ResponseSinkSend) -> None``.
    /// Emit chunks via ``sink.send(bytes)``; substrate emits the
    /// terminal frame when the handler returns.
    ///
    /// Used under :func:`net.tool.serve_tool_streaming` to expose
    /// ToolEvent-emitting handlers.
    ///
    /// `check_requests` / `check_replies` check bodies against the
    /// description this node declared for ``service``, as on
    /// :meth:`serve`. The response schema describes one item: the first
    /// item that fails is withheld with every item after it
    /// (``sink.send`` reports ``False``), and the stream ends with status
    /// ``0x8003``.
    #[pyo3(signature = (service, handler, handler_timeout_ms=None, *, check_requests=false, check_replies=false))]
    fn serve_streaming(
        &self,
        service: String,
        handler: Py<PyAny>,
        handler_timeout_ms: Option<u64>,
        check_requests: bool,
        check_replies: bool,
    ) -> PyResult<PyServeHandle> {
        let timeout = resolve_handler_timeout(handler_timeout_ms);
        let rust_handler = Arc::new(PyRpcStreamingHandler {
            callable: Arc::new(handler),
            timeout,
        });
        let checks = InnerChecks {
            requests: check_requests,
            replies: check_replies,
        };
        let _enter = self.runtime.enter();
        let inner = if checks == InnerChecks::NONE {
            self.node
                .serve_rpc_streaming(&service, rust_handler)
                .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))?
        } else {
            serve_streaming_checked(&self.node, &service, rust_handler, checks)?
        };
        Ok(PyServeHandle::registered(
            &self.node,
            inner,
            self.runtime.handle().clone(),
        ))
    }

    /// A :class:`ServiceValidator` compiled from what `node_id` announced
    /// about its `service`, to check calls to it against. Compile it once
    /// and keep it.
    ///
    /// Raises when that node is not known to announce the service, or when
    /// what is held of its description is not whole yet: checking against
    /// half a description would pass bodies the whole one rejects.
    fn service_validator(&self, node_id: u64, service: String) -> PyResult<PyServiceValidator> {
        service_validator(&self.node, node_id, &service)
    }

    /// All node ids currently advertising `nrpc:<service>` in the
    /// local capability index. Returns a list of `int`.
    ///
    /// Releases the GIL across the lookup. The capability index
    /// is parking-lot-locked; with the GIL held we'd block other
    /// Python threads on every discovery query — which is the
    /// hot path on a service-discovery-driven caller. Drops to
    /// the same convention as `call` / `call_service` /
    /// `call_streaming`.
    fn find_service_nodes(&self, py: Python<'_>, service: String) -> Vec<u64> {
        let node = self.node.clone();
        py.detach(|| node.find_service_nodes(&service))
    }

    // ---- service descriptions (shared helpers above) ---------------------

    /// Declare what `service` says about itself: its request and
    /// response schemas (JSON Schema, as text), its codec and a contract
    /// version. Announced with the service for as long as it is served
    /// publicly, until `close()` on the returned handle or the mesh's
    /// `shutdown()`. Describing and serving are independent: either may
    /// come first.
    ///
    /// A description is this provider's claim. Nothing checks a request
    /// or a reply against it.
    ///
    /// Raises `RpcError` when the description is malformed or over a
    /// limit, the service is already described, or this node's
    /// announcement with it would be refused.
    #[pyo3(signature = (service, *, input_schema=None, output_schema=None, codec=None, contract=None))]
    fn describe_service(
        &self,
        service: String,
        input_schema: Option<String>,
        output_schema: Option<String>,
        codec: Option<String>,
        contract: Option<String>,
    ) -> PyResult<PyServiceDescription> {
        describe_service(
            &self.node,
            service,
            InnerServiceDescriptor {
                input_schema,
                output_schema,
                codec,
                contract,
            },
        )
    }

    /// What `node_id` announces about its `service`, as a `dict`, or
    /// `None` when it is not known to announce the service at all. A
    /// service announced with no description has every field `None`.
    fn service_descriptor<'py>(
        &self,
        py: Python<'py>,
        node_id: u64,
        service: String,
    ) -> PyResult<Option<Bound<'py, PyDict>>> {
        service_descriptor(py, &self.node, node_id, &service)
    }

    /// What each provider of `service` announces about it: a list of
    /// `(node_id, dict)` by node id. Providers that disagree are
    /// reported as they are, never merged.
    fn service_descriptors<'py>(
        &self,
        py: Python<'py>,
        service: String,
    ) -> PyResult<Vec<(u64, Bound<'py, PyDict>)>> {
        service_descriptors(py, &self.node, &service)
    }

    /// Every service `node_id` announces: a list of `(name, dict)` by
    /// name.
    fn node_services<'py>(
        &self,
        py: Python<'py>,
        node_id: u64,
    ) -> PyResult<Vec<(String, Bound<'py, PyDict>)>> {
        node_services(py, &self.node, node_id)
    }

    // ---- observer + metrics (S2-A2) ------------------------------------

    /// Install (pass a callable) or clear (pass `None`) the
    /// caller-side nRPC observer. Replaces any previously-
    /// installed observer.
    ///
    /// The callable fires once per completed outbound RPC. The
    /// substrate dispatch thread queues the event for one task
    /// that runs the callable, so the dispatch hot path
    /// never blocks on GIL acquisition. Exceptions raised by the
    /// observer are silently swallowed — observers can't
    /// influence the in-flight call.
    ///
    /// Callbacks must be cheap: push events into a queue or ring
    /// buffer for slow consumers; do not do work inline.
    ///
    /// v1 emits only `direction == "outbound"` events.
    #[pyo3(signature = (observer=None))]
    fn set_observer(&self, py: Python<'_>, observer: Option<Py<PyAny>>) -> PyResult<()> {
        let observer = observer.filter(|o| !o.is_none(py));
        match observer {
            Some(callable) => {
                if !callable.bind(py).is_callable() {
                    return Err(pyo3::exceptions::PyTypeError::new_err(
                        "observer must be a callable or None",
                    ));
                }
                let handle = self.runtime.handle().clone();
                let channel =
                    ::net::adapter::net::cortex::ObserverChannel::install(&handle, move |evt| {
                        // This runs in a task on the mesh runtime, one event
                        // at a time. `block_in_place` keeps that order and
                        // hands the worker's other tasks to another thread
                        // while this one waits for the GIL.
                        tokio::task::block_in_place(|| {
                            Python::attach(|py| {
                                let py_evt = match Py::new(py, PyRpcCallEvent::from(evt.as_ref())) {
                                    Ok(o) => o,
                                    Err(_) => return,
                                };
                                // Ignore exceptions — observers can't
                                // influence the in-flight call.
                                let _ = callable.call1(py, (py_evt,));
                            })
                        });
                    });
                let obs: Arc<dyn RpcObserver> = Arc::new(channel);
                self.node.set_rpc_observer(Some(obs));
            }
            None => {
                self.node.set_rpc_observer(None);
            }
        }
        Ok(())
    }

    /// Snapshot the per-service nRPC metrics registry. Cheap —
    /// one DashMap iteration. Safe to call on every Prometheus
    /// scrape. Returns an `RpcMetricsSnapshot` whose `services`
    /// list each carries the caller + server-side counters.
    fn metrics_snapshot(&self, py: Python<'_>) -> PyResult<Py<PyRpcMetricsSnapshot>> {
        let inner = self.node.rpc_metrics_snapshot();
        let services: PyResult<Vec<Py<PyServiceMetrics>>> = inner
            .services
            .iter()
            .map(|m| Py::new(py, PyServiceMetrics::from(m)))
            .collect();
        let observer_dropped_total = ::net::adapter::net::cortex::observer_dropped_total();
        Py::new(
            py,
            PyRpcMetricsSnapshot {
                services: services?,
                observer_dropped_total,
            },
        )
    }
}

// ============================================================================
// PyAsyncMeshRpc — async-`def` envelope class (T1-A3+).
//
// Mirrors `PyMeshRpc`'s constructor + node-sharing model exactly;
// the methods return `Bound<PyAny>` awaitables instead of blocking.
// The asyncio task-cancel path propagates to
// `MeshNode::cancel(token)` via the F-2 `await_with_cancel` adapter.
//
// Constructor accepts the same `NetMesh` instance as `PyMeshRpc`;
// users may construct both classes against one mesh and mix calls.
// ============================================================================

#[pyclass(name = "AsyncMeshRpc", module = "_net")]
pub struct PyAsyncMeshRpc {
    node: Arc<MeshNode>,
    /// The parent NetMesh's `Arc<GuardedRuntime>`. Streaming-serve handler
    /// shims (`PyAsyncRpcClientStreamingHandler` etc.) pass it down
    /// to `PyRequestStreamRecv` so the sync `__next__` block_ons on
    /// the same runtime the substrate stream is bound to.
    ///
    /// Every awaitable this class returns, and every handle one resolves
    /// to, holds a clone too. The bridge drives futures on its own
    /// process-global runtime, so the node alone kept nothing of the mesh's
    /// reactor alive: release the `NetMesh` and this object and the last
    /// runtime owner went with them, stopping the socket tasks a live call
    /// still needed (bug audit 2026-11-14 BIND-01).
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyAsyncMeshRpc {
    /// Build an `AsyncMeshRpc` against an existing `NetMesh`. Cheap
    /// (`Arc::clone`); call once per mesh and reuse. Shares the
    /// `MeshNode` with any sibling `MeshRpc` instance, so a server
    /// registered via `MeshRpc.serve(...)` is reachable from
    /// `AsyncMeshRpc.call(...)` and vice versa.
    #[new]
    fn new(mesh: &crate::mesh_bindings::NetMesh) -> PyResult<Self> {
        let node = mesh.node_arc_clone()?;
        let runtime = mesh.runtime_arc();
        Ok(PyAsyncMeshRpc { node, runtime })
    }

    /// Register a Python handler on `service`. Accepts EITHER a
    /// sync `def handler(req: bytes) -> bytes` OR an
    /// `async def handler(req: bytes) -> bytes` — detected via
    /// `inspect.iscoroutinefunction` at register time. Async
    /// handlers run as coroutines on the substrate's tokio
    /// runtime; sync handlers keep the `spawn_blocking` path
    /// (same semantics as :meth:`MeshRpc.serve`).
    ///
    /// `handler_timeout_ms` works the same as on the sync class.
    ///
    /// `check_requests` / `check_replies` work as on the sync class.
    #[pyo3(signature = (service, handler, handler_timeout_ms=None, *, check_requests=false, check_replies=false))]
    fn serve(
        &self,
        py: Python<'_>,
        service: String,
        handler: Py<PyAny>,
        handler_timeout_ms: Option<u64>,
        check_requests: bool,
        check_replies: bool,
    ) -> PyResult<PyServeHandle> {
        let timeout = resolve_handler_timeout(handler_timeout_ms);
        let checks = InnerChecks {
            requests: check_requests,
            replies: check_replies,
        };
        // `serve_rpc` is monomorphic in the handler type (Arc<H: Sized>),
        // so we can't unify the two arms into Arc<dyn RpcHandler>.
        // Branch the registration itself instead.
        let _enter = self.runtime.enter();
        if checks != InnerChecks::NONE {
            // The checks wrap the handler as a trait object either way.
            let bridge: Arc<dyn RpcHandler> = if is_coroutine_function(py, &handler) {
                Arc::new(PyAsyncRpcHandler {
                    callable: Arc::new(handler),
                    timeout,
                })
            } else {
                Arc::new(PyRpcHandler {
                    callable: Arc::new(handler),
                    timeout,
                })
            };
            let inner = serve_checked(&self.node, &service, bridge, checks)?;
            return Ok(PyServeHandle::registered(
                &self.node,
                inner,
                self.runtime.handle().clone(),
            ));
        }
        let inner = if is_coroutine_function(py, &handler) {
            self.node.serve_rpc(
                &service,
                Arc::new(PyAsyncRpcHandler {
                    callable: Arc::new(handler),
                    timeout,
                }),
            )
        } else {
            self.node.serve_rpc(
                &service,
                Arc::new(PyRpcHandler {
                    callable: Arc::new(handler),
                    timeout,
                }),
            )
        }
        .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))?;
        Ok(PyServeHandle::registered(
            &self.node,
            inner,
            self.runtime.handle().clone(),
        ))
    }

    /// Register a Python client-streaming handler. Accepts EITHER
    /// a sync `def handler(stream) -> bytes` OR an
    /// `async def handler(stream) -> bytes`.
    ///
    /// The `stream` arg is a `RequestStreamRecv` — iterate it via
    /// `for chunk in stream:` to drain inbound chunks. Iteration
    /// is sync regardless of the handler's async-ness; an
    /// `async def` handler can still `await` other work between
    /// chunks, but the per-chunk pull blocks one bridge worker.
    /// (True async-iter on the server side ships if a real
    /// consumer asks.)
    ///
    /// Sync equivalent: :meth:`MeshRpc.serve_client_stream`.
    #[pyo3(signature = (service, handler, handler_timeout_ms=None))]
    fn serve_client_stream(
        &self,
        py: Python<'_>,
        service: String,
        handler: Py<PyAny>,
        handler_timeout_ms: Option<u64>,
    ) -> PyResult<PyServeHandle> {
        let timeout = resolve_handler_timeout(handler_timeout_ms);
        let _enter = self.runtime.enter();
        let inner = if is_coroutine_function(py, &handler) {
            self.node.serve_rpc_client_stream(
                &service,
                Arc::new(PyAsyncRpcClientStreamingHandler {
                    callable: Arc::new(handler),
                    timeout,
                    runtime: self.runtime.clone(),
                }),
            )
        } else {
            self.node.serve_rpc_client_stream(
                &service,
                Arc::new(PyRpcClientStreamingHandler {
                    callable: Arc::new(handler),
                    timeout,
                    runtime: self.runtime.clone(),
                }),
            )
        }
        .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))?;
        Ok(PyServeHandle::registered(
            &self.node,
            inner,
            self.runtime.handle().clone(),
        ))
    }

    /// Register a Python duplex handler. Accepts EITHER a sync
    /// `def handler(stream, sink) -> None` OR an
    /// `async def handler(stream, sink) -> None`.
    ///
    /// Same sync-stream / async-handler combination as
    /// :meth:`serve_client_stream`. Emit response chunks via
    /// `sink.send(bytes)`.
    ///
    /// Sync equivalent: :meth:`MeshRpc.serve_duplex`.
    #[pyo3(signature = (service, handler, handler_timeout_ms=None))]
    fn serve_duplex(
        &self,
        py: Python<'_>,
        service: String,
        handler: Py<PyAny>,
        handler_timeout_ms: Option<u64>,
    ) -> PyResult<PyServeHandle> {
        let timeout = resolve_handler_timeout(handler_timeout_ms);
        let _enter = self.runtime.enter();
        let inner = if is_coroutine_function(py, &handler) {
            self.node.serve_rpc_duplex(
                &service,
                Arc::new(PyAsyncRpcDuplexHandler {
                    callable: Arc::new(handler),
                    timeout,
                    runtime: self.runtime.clone(),
                }),
            )
        } else {
            self.node.serve_rpc_duplex(
                &service,
                Arc::new(PyRpcDuplexHandler {
                    callable: Arc::new(handler),
                    timeout,
                    runtime: self.runtime.clone(),
                }),
            )
        }
        .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))?;
        Ok(PyServeHandle::registered(
            &self.node,
            inner,
            self.runtime.handle().clone(),
        ))
    }

    /// Register a Python server-streaming handler. Accepts EITHER
    /// a sync `def handler(req, sink) -> None` OR an
    /// `async def handler(req, sink) -> None`.
    ///
    /// Emit chunks via `sink.send(bytes)`; substrate emits the
    /// terminal frame when the handler returns / coroutine
    /// resolves.
    ///
    /// Sync equivalent: :meth:`MeshRpc.serve_streaming`.
    ///
    /// `check_requests` / `check_replies` work as on the sync class.
    #[pyo3(signature = (service, handler, handler_timeout_ms=None, *, check_requests=false, check_replies=false))]
    fn serve_streaming(
        &self,
        py: Python<'_>,
        service: String,
        handler: Py<PyAny>,
        handler_timeout_ms: Option<u64>,
        check_requests: bool,
        check_replies: bool,
    ) -> PyResult<PyServeHandle> {
        let timeout = resolve_handler_timeout(handler_timeout_ms);
        let checks = InnerChecks {
            requests: check_requests,
            replies: check_replies,
        };
        let _enter = self.runtime.enter();
        if checks != InnerChecks::NONE {
            let bridge: Arc<dyn RpcStreamingHandler> = if is_coroutine_function(py, &handler) {
                Arc::new(PyAsyncRpcStreamingHandler {
                    callable: Arc::new(handler),
                    timeout,
                })
            } else {
                Arc::new(PyRpcStreamingHandler {
                    callable: Arc::new(handler),
                    timeout,
                })
            };
            let inner = serve_streaming_checked(&self.node, &service, bridge, checks)?;
            return Ok(PyServeHandle::registered(
                &self.node,
                inner,
                self.runtime.handle().clone(),
            ));
        }
        let inner = if is_coroutine_function(py, &handler) {
            self.node.serve_rpc_streaming(
                &service,
                Arc::new(PyAsyncRpcStreamingHandler {
                    callable: Arc::new(handler),
                    timeout,
                }),
            )
        } else {
            self.node.serve_rpc_streaming(
                &service,
                Arc::new(PyRpcStreamingHandler {
                    callable: Arc::new(handler),
                    timeout,
                }),
            )
        }
        .map_err(|e| RpcError::new_err(format!("serve failed: {e}")))?;
        Ok(PyServeHandle::registered(
            &self.node,
            inner,
            self.runtime.handle().clone(),
        ))
    }

    /// Direct-addressed unary call. Returns an awaitable resolving
    /// to the response body as `bytes`. Asyncio task cancellation
    /// (e.g. `asyncio.wait_for(..., timeout=...)` expiry) fires
    /// `MeshNode::cancel(token)` mid-flight; the awaitable then
    /// raises `RpcCancelledError`.
    ///
    /// Sync equivalent: :meth:`MeshRpc.call`.
    #[pyo3(signature = (target_node_id, service, request, opts=None))]
    fn call<'py>(
        &self,
        py: Python<'py>,
        target_node_id: u64,
        service: String,
        request: &Bound<'py, PyBytes>,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut inner_opts = call_options_from_dict(opts)?;
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let node = self.node.clone();
        let runtime = self.runtime.clone();
        crate::async_bridge::await_with_cancel(py, &self.node, move |token| {
            inner_opts.cancel_token = Some(token);
            async move {
                let _runtime = runtime; // BIND-01: the mesh reactor outlives the call
                node.call(target_node_id, &service, req_bytes, inner_opts)
                    .await
                    .map(|reply| crate::async_bridge::BytesReply(reply.body))
                    .map_err(rpc_error_to_pyerr)
            }
        })
    }

    /// Service-discovery unary call. Resolves `service` via the
    /// local capability index + routing policy, calls, awaits.
    ///
    /// Sync equivalent: :meth:`MeshRpc.call_service`.
    #[pyo3(signature = (service, request, opts=None))]
    fn call_service<'py>(
        &self,
        py: Python<'py>,
        service: String,
        request: &Bound<'py, PyBytes>,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut inner_opts = call_options_from_dict(opts)?;
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let node = self.node.clone();
        let runtime = self.runtime.clone();
        crate::async_bridge::await_with_cancel(py, &self.node, move |token| {
            inner_opts.cancel_token = Some(token);
            async move {
                let _runtime = runtime; // BIND-01: the mesh reactor outlives the call
                node.call_service(&service, req_bytes, inner_opts)
                    .await
                    .map(|reply| crate::async_bridge::BytesReply(reply.body))
                    .map_err(rpc_error_to_pyerr)
            }
        })
    }

    /// A :class:`ServiceValidator` compiled from what `node_id` announced
    /// about its `service`, to check calls to it against. Compile it once
    /// and keep it.
    ///
    /// Raises when that node is not known to announce the service, or when
    /// what is held of its description is not whole yet: checking against
    /// half a description would pass bodies the whole one rejects.
    fn service_validator(&self, node_id: u64, service: String) -> PyResult<PyServiceValidator> {
        service_validator(&self.node, node_id, &service)
    }

    /// All node ids advertising `nrpc:<service>` in the local
    /// capability index. Local read — synchronous (no I/O, no
    /// `await` needed). Identical to :meth:`MeshRpc.find_service_nodes`.
    fn find_service_nodes(&self, _py: Python<'_>, service: String) -> Vec<u64> {
        self.node.find_service_nodes(&service)
    }

    // ---- service descriptions (shared helpers above) ---------------------

    /// Declare what `service` says about itself: its request and
    /// response schemas (JSON Schema, as text), its codec and a contract
    /// version. Announced with the service for as long as it is served
    /// publicly, until `close()` on the returned handle or the mesh's
    /// `shutdown()`. Describing and serving are independent: either may
    /// come first.
    ///
    /// A description is this provider's claim. Nothing checks a request
    /// or a reply against it.
    ///
    /// Raises `RpcError` when the description is malformed or over a
    /// limit, the service is already described, or this node's
    /// announcement with it would be refused.
    #[pyo3(signature = (service, *, input_schema=None, output_schema=None, codec=None, contract=None))]
    fn describe_service(
        &self,
        service: String,
        input_schema: Option<String>,
        output_schema: Option<String>,
        codec: Option<String>,
        contract: Option<String>,
    ) -> PyResult<PyServiceDescription> {
        describe_service(
            &self.node,
            service,
            InnerServiceDescriptor {
                input_schema,
                output_schema,
                codec,
                contract,
            },
        )
    }

    /// What `node_id` announces about its `service`, as a `dict`, or
    /// `None` when it is not known to announce the service at all. A
    /// service announced with no description has every field `None`.
    fn service_descriptor<'py>(
        &self,
        py: Python<'py>,
        node_id: u64,
        service: String,
    ) -> PyResult<Option<Bound<'py, PyDict>>> {
        service_descriptor(py, &self.node, node_id, &service)
    }

    /// What each provider of `service` announces about it: a list of
    /// `(node_id, dict)` by node id. Providers that disagree are
    /// reported as they are, never merged.
    fn service_descriptors<'py>(
        &self,
        py: Python<'py>,
        service: String,
    ) -> PyResult<Vec<(u64, Bound<'py, PyDict>)>> {
        service_descriptors(py, &self.node, &service)
    }

    /// Every service `node_id` announces: a list of `(name, dict)` by
    /// name.
    fn node_services<'py>(
        &self,
        py: Python<'py>,
        node_id: u64,
    ) -> PyResult<Vec<(String, Bound<'py, PyDict>)>> {
        node_services(py, &self.node, node_id)
    }

    /// Open a client-streaming call. Returns an awaitable that
    /// resolves to an :class:`AsyncClientStreamCall`. Push chunks
    /// with `await call.send(body)`, then `await call.finish()`
    /// to drain the terminal response.
    ///
    /// Sync equivalent: :meth:`MeshRpc.call_client_stream`.
    #[pyo3(signature = (target_node_id, service, opts=None))]
    fn call_client_stream<'py>(
        &self,
        py: Python<'py>,
        target_node_id: u64,
        service: String,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut inner_opts = call_options_from_dict(opts)?;
        let node = self.node.clone();
        let mesh_for_call = self.node.clone();
        let runtime = self.runtime.clone();
        crate::async_bridge::await_with_cancel(py, &self.node, move |token| {
            inner_opts.cancel_token = Some(token);
            async move {
                let inner = node
                    .call_client_stream(target_node_id, &service, inner_opts)
                    .await
                    .map_err(rpc_error_to_pyerr)?;
                let call_id_cached = inner.call_id();
                let flow_controlled_cached = inner.flow_controlled();
                Ok::<_, PyErr>(PyAsyncClientStreamCall {
                    inner: Arc::new(TokioMutex::new(Some(inner))),
                    closed: Arc::new(CloseSignal::default()),
                    mesh: mesh_for_call,
                    runtime,
                    cancel_token: token,
                    call_id_cached,
                    flow_controlled_cached,
                    org_errors: false,
                })
            }
        })
    }

    /// Open a duplex call. Returns an awaitable resolving to an
    /// :class:`AsyncDuplexCall` with both upload + download
    /// surfaces. Use ``into_split`` to peel into independent
    /// :class:`AsyncDuplexSink` + :class:`AsyncDuplexStream` halves.
    ///
    /// Sync equivalent: :meth:`MeshRpc.call_duplex`.
    #[pyo3(signature = (target_node_id, service, opts=None))]
    fn call_duplex<'py>(
        &self,
        py: Python<'py>,
        target_node_id: u64,
        service: String,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut inner_opts = call_options_from_dict(opts)?;
        let node = self.node.clone();
        let mesh_for_call = self.node.clone();
        let runtime = self.runtime.clone();
        crate::async_bridge::await_with_cancel(py, &self.node, move |token| {
            inner_opts.cancel_token = Some(token);
            async move {
                let inner = node
                    .call_duplex(target_node_id, &service, inner_opts)
                    .await
                    .map_err(rpc_error_to_pyerr)?;
                let call_id_cached = inner.call_id();
                let flow_controlled_cached = inner.flow_controlled();
                Ok::<_, PyErr>(PyAsyncDuplexCall {
                    inner: Arc::new(TokioMutex::new(Some(inner))),
                    closed: Arc::new(CloseSignal::default()),
                    mesh: mesh_for_call,
                    runtime,
                    cancel_token: token,
                    call_id_cached,
                    flow_controlled_cached,
                    org_errors: false,
                })
            }
        })
    }

    /// Open a streaming-response call. Returns an awaitable that
    /// resolves to an :class:`AsyncRpcStream`; iterate the stream
    /// with `async for chunk in stream:` or pull chunks one at a
    /// time with `await stream.__anext__()`.
    ///
    /// Cancellation: the construction await participates in the
    /// asyncio task-cancel bridge (`asyncio.wait_for(...)` aborts
    /// the open). Once open, each `__anext__` uses the same
    /// substrate cancel-token so a mid-stream cancel terminates
    /// the WHOLE stream cleanly.
    ///
    /// Sync equivalent: :meth:`MeshRpc.call_streaming`.
    #[pyo3(signature = (target_node_id, service, request, opts=None))]
    fn call_streaming<'py>(
        &self,
        py: Python<'py>,
        target_node_id: u64,
        service: String,
        request: &Bound<'py, PyBytes>,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut inner_opts = call_options_from_dict(opts)?;
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let node = self.node.clone();
        let mesh_for_stream = self.node.clone();
        let runtime = self.runtime.clone();
        crate::async_bridge::await_with_cancel(py, &self.node, move |token| {
            inner_opts.cancel_token = Some(token);
            async move {
                let stream = node
                    .call_streaming(target_node_id, &service, req_bytes, inner_opts)
                    .await
                    .map_err(rpc_error_to_pyerr)?;
                Ok::<_, PyErr>(PyAsyncRpcStream::new(
                    stream,
                    mesh_for_stream,
                    runtime,
                    token,
                    false,
                ))
            }
        })
    }

    /// Capability-routed streaming call. Mirrors
    /// :meth:`call_service` for target resolution + cap-auth gate;
    /// mirrors :meth:`call_streaming` for the chunk-iterator
    /// return shape.
    ///
    /// Used by :func:`net.tool.call_tool_streaming_async` for
    /// streaming tool invocations.
    ///
    /// Sync equivalent: :meth:`MeshRpc.call_service_streaming`.
    #[pyo3(signature = (service, request, opts=None))]
    fn call_service_streaming<'py>(
        &self,
        py: Python<'py>,
        service: String,
        request: &Bound<'py, PyBytes>,
        opts: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut inner_opts = call_options_from_dict(opts)?;
        let req_bytes = Bytes::copy_from_slice(request.as_bytes());
        let node = self.node.clone();
        let mesh_for_stream = self.node.clone();
        let runtime = self.runtime.clone();
        crate::async_bridge::await_with_cancel(py, &self.node, move |token| {
            inner_opts.cancel_token = Some(token);
            async move {
                let stream = node
                    .call_service_streaming(&service, req_bytes, inner_opts)
                    .await
                    .map_err(rpc_error_to_pyerr)?;
                Ok::<_, PyErr>(PyAsyncRpcStream::new(
                    stream,
                    mesh_for_stream,
                    runtime,
                    token,
                    false,
                ))
            }
        })
    }
}

// ============================================================================
// PyAsyncRpcStream — async iterator over streaming-call chunks.
//
// `__aiter__` + `__anext__` (PEP 525). Each `__anext__` reuses the
// construction-time cancel-token via `await_with_existing_token`
// so a mid-stream `asyncio.wait_for(...).cancel()` propagates to
// the substrate's cancel-watcher and terminates the WHOLE stream
// (not just the current pull) via the existing
// `arm_stream_cancel` machinery on the substrate side.
// ============================================================================

#[pyclass(name = "AsyncRpcStream", module = "_net")]
pub struct PyAsyncRpcStream {
    /// Tokio mutex (not parking_lot) so `__anext__` can hold the
    /// guard across `stream.next().await` directly — one acquire
    /// per pull instead of the take/put pattern that races with
    /// `close()` (a parking_lot put-back resurrects an inner the
    /// close had just cleared).
    inner: Arc<TokioMutex<Option<InnerRpcStream>>>,
    /// Latched by `close()`, which also wakes a pull parked on the
    /// stream: that pull drops the inner and ends with
    /// `StopAsyncIteration`. Source of truth for closure — `inner: None`
    /// is just storage cleanup.
    closed: Arc<CloseSignal>,
    mesh: Arc<MeshNode>,
    /// The source mesh's runtime (see `PyAsyncMeshRpc::runtime`, BIND-01).
    /// Held for ownership; some shapes never read it.
    #[allow(dead_code)]
    runtime: Arc<GuardedRuntime>,
    cancel_token: u64,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
    /// Grants without borrowing the stream, so `grant` never waits on (or
    /// is dropped behind) a pull holding `inner`; as on the sync
    /// `RpcStream`.
    grant: ::net::adapter::net::mesh_rpc::RpcStreamGrant,
    flow_controlled: bool,
}

impl PyAsyncRpcStream {
    fn new(
        inner: InnerRpcStream,
        mesh: Arc<MeshNode>,
        runtime: Arc<GuardedRuntime>,
        cancel_token: u64,
        org_errors: bool,
    ) -> Self {
        let grant = inner.grant_handle();
        let flow_controlled = inner.flow_controlled();
        Self {
            inner: Arc::new(TokioMutex::new(Some(inner))),
            closed: Arc::new(CloseSignal::default()),
            mesh,
            runtime,
            cancel_token,
            org_errors,
            grant,
            flow_controlled,
        }
    }

    /// Wrap a raw stream an org facade seam returned (`org` feature only).
    #[cfg(feature = "org")]
    pub(crate) fn from_org_stream(
        inner: InnerRpcStream,
        mesh: Arc<MeshNode>,
        runtime: Arc<GuardedRuntime>,
        cancel_token: u64,
    ) -> Self {
        Self::new(inner, mesh, runtime, cancel_token, true)
    }
}

#[pymethods]
impl PyAsyncRpcStream {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Awaitable that resolves to the next chunk as ``bytes``, or
    /// raises ``StopAsyncIteration`` on clean EOF. Mid-stream
    /// errors raise an :class:`RpcError` subclass (or the
    /// ``org:`` family on handles an org verb opened).
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let Some(stream) = guard.as_mut() else {
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            };
            // Raced against close(): a pull parked on a quiet server used to
            // stay parked through close(), and could hand back a chunk that
            // arrived after it (bug audit 2026-11-14 BIND-02). Dropping the
            // inner on close fires the wire CANCEL.
            let next = tokio::select! {
                biased;
                _ = closed.closed() => None,
                r = stream.next() => Some(r),
            };
            let Some(next) = next.filter(|_| !closed.is_closed()) else {
                *guard = None;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            };
            match next {
                Some(Ok(bytes)) => Ok::<crate::async_bridge::BytesReply, PyErr>(
                    crate::async_bridge::BytesReply(bytes),
                ),
                Some(Err(e)) => {
                    *guard = None;
                    Err(handle_error(org_errors, e))
                }
                None => {
                    *guard = None;
                    Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()))
                }
            }
        })
    }

    /// Grant `n` additional flow-control credits to the server's
    /// pump. The window is `stream_window_initial`, or 64 chunks.
    /// No-op once the stream is closed. Sync, and never waits on a pull.
    ///
    /// The grant's publish is spawned, so it runs inside this mesh's
    /// runtime: called from the asyncio thread with no runtime entered it
    /// panicked instead of publishing credit (bug audit 2026-11-14
    /// BIND-03). It goes through the stream's grant handle, so a pull
    /// holding the stream no longer makes it a silent no-op.
    fn grant(&self, n: u32) {
        if self.closed.is_closed() {
            return;
        }
        let _entered = self.runtime.enter();
        self.grant.grant(n);
    }

    /// `True`: every streaming call has a response window.
    fn flow_controlled(&self) -> bool {
        self.flow_controlled
    }

    /// Close the stream; emits CANCEL to the server (best-effort).
    /// Idempotent. Sync — latches the close and wakes an in-flight
    /// pull, which drops the inner stream and ends with
    /// `StopAsyncIteration`; an idle stream is dropped here.
    fn close(&self) {
        // Latch and wake: an op parked on this handle observes the close
        // and drops the inner itself (BIND-02).
        self.closed.close();
        if let Ok(mut guard) = self.inner.try_lock() {
            *guard = None;
        }
    }

    /// Async alias for :meth:`close` so users can write
    /// ``await stream.aclose()`` for consistency with other
    /// async iterator types.
    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

// ============================================================================
// PyAsyncClientStreamCall — async client-streaming call handle.
//
// Mirror of PyClientStreamCall's Arc<Mutex<Option<...>>> shape with
// `async def send` / `async def finish` instead of blocking
// methods. send() uses await_with_existing_token so a mid-send
// task.cancel() fires mesh.cancel(token), terminating the call.
// ============================================================================

#[pyclass(name = "AsyncClientStreamCall", module = "_net")]
pub struct PyAsyncClientStreamCall {
    inner: Arc<TokioMutex<Option<InnerClientStreamCallRaw>>>,
    closed: Arc<CloseSignal>,
    mesh: Arc<MeshNode>,
    /// The source mesh's runtime (see `PyAsyncMeshRpc::runtime`, BIND-01).
    /// Held for ownership; some shapes never read it.
    #[allow(dead_code)]
    runtime: Arc<GuardedRuntime>,
    cancel_token: u64,
    call_id_cached: u64,
    flow_controlled_cached: bool,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
}

impl PyAsyncClientStreamCall {
    /// Wrap a raw call an org facade seam returned (`org` feature only).
    #[cfg(feature = "org")]
    pub(crate) fn from_org_stream(
        inner: InnerClientStreamCallRaw,
        mesh: Arc<MeshNode>,
        runtime: Arc<GuardedRuntime>,
        cancel_token: u64,
    ) -> Self {
        let call_id_cached = inner.call_id();
        let flow_controlled_cached = inner.flow_controlled();
        Self {
            inner: Arc::new(TokioMutex::new(Some(inner))),
            closed: Arc::new(CloseSignal::default()),
            mesh,
            runtime,
            cancel_token,
            call_id_cached,
            flow_controlled_cached,
            org_errors: true,
        }
    }
}

#[pymethods]
impl PyAsyncClientStreamCall {
    /// Async push of one body chunk. Awaits the initial REQUEST
    /// publish (first call) or one upload credit (subsequent
    /// calls under flow control). Asyncio task-cancel mid-await
    /// fires the substrate cancel-token, terminating the call.
    fn send<'py>(
        &self,
        py: Python<'py>,
        body: &Bound<'py, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        let body_bytes = Bytes::copy_from_slice(body.as_bytes());
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(RpcError::new_err("client-stream call already closed"));
            }
            let Some(call) = guard.as_mut() else {
                return Err(RpcError::new_err("client-stream call already closed"));
            };
            // Raced against close(), so a send parked on flow-control
            // credit is woken by it (BIND-02).
            let sent = tokio::select! {
                biased;
                _ = closed.closed() => {
                    *guard = None;
                    return Err(RpcError::new_err("send aborted by close()"));
                }
                r = call.send(body_bytes) => r,
            };
            match sent {
                Ok(()) => Ok::<(), PyErr>(()),
                Err(e) => {
                    *guard = None;
                    Err(handle_error(org_errors, e))
                }
            }
        })
    }

    /// Async REQUEST_END + terminal-response drain. Consumes the
    /// call — subsequent send/finish raise ``RpcError``.
    fn finish<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(RpcError::new_err("client-stream call already closed"));
            }
            let call = match guard.take() {
                Some(c) => c,
                None => return Err(RpcError::new_err("client-stream call already closed")),
            };
            // A close() during the drain wakes it, as for every other op.
            let reply = tokio::select! {
                biased;
                // Dropping the losing future drops the call (CANCEL).
                _ = closed.closed() => {
                    return Err(RpcError::new_err("finish aborted by close()"));
                }
                r = call.finish() => r.map_err(|e| handle_error(org_errors, e))?,
            };
            Ok::<crate::async_bridge::BytesReply, PyErr>(crate::async_bridge::BytesReply(
                reply.body,
            ))
        })
    }

    /// Server-assigned `call_id` for diagnostics / trace correlation.
    fn call_id(&self) -> u64 {
        self.call_id_cached
    }

    /// ``True`` if the call was opened with a non-``None``
    /// ``request_window_initial``.
    fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    /// Close without finishing. Fires CANCEL via the SDK's Drop
    /// if the initial REQUEST has already flown. Idempotent.
    fn close(&self) {
        // Latch and wake: an op parked on this handle observes the close
        // and drops the inner itself (BIND-02).
        self.closed.close();
        if let Ok(mut guard) = self.inner.try_lock() {
            *guard = None;
        }
    }

    /// Async alias for :meth:`close`.
    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

// ============================================================================
// PyAsyncDuplexCall + PyAsyncDuplexSink + PyAsyncDuplexStream (T1-A6).
//
// Async duplex shape: `async def send` + `async def finish_sending`
// for the upload side, `__aiter__`/`__anext__` (PEP 525) for the
// download side, `into_split` to peel into independent halves.
//
// Every awaitable threads the construction-time cancel-token via
// await_with_existing_token, so a mid-call task.cancel() (or
// asyncio.wait_for timeout) tears down both halves cleanly.
// ============================================================================

#[pyclass(name = "AsyncDuplexCall", module = "_net")]
pub struct PyAsyncDuplexCall {
    inner: Arc<TokioMutex<Option<InnerDuplexCallRaw>>>,
    closed: Arc<CloseSignal>,
    mesh: Arc<MeshNode>,
    /// The source mesh's runtime (see `PyAsyncMeshRpc::runtime`, BIND-01).
    /// Held for ownership; some shapes never read it.
    #[allow(dead_code)]
    runtime: Arc<GuardedRuntime>,
    cancel_token: u64,
    call_id_cached: u64,
    flow_controlled_cached: bool,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
}

impl PyAsyncDuplexCall {
    /// Wrap a raw call an org facade seam returned (`org` feature only).
    #[cfg(feature = "org")]
    pub(crate) fn from_org_stream(
        inner: InnerDuplexCallRaw,
        mesh: Arc<MeshNode>,
        runtime: Arc<GuardedRuntime>,
        cancel_token: u64,
    ) -> Self {
        let call_id_cached = inner.call_id();
        let flow_controlled_cached = inner.flow_controlled();
        Self {
            inner: Arc::new(TokioMutex::new(Some(inner))),
            closed: Arc::new(CloseSignal::default()),
            mesh,
            runtime,
            cancel_token,
            call_id_cached,
            flow_controlled_cached,
            org_errors: true,
        }
    }
}

#[pymethods]
impl PyAsyncDuplexCall {
    /// Async push of one body chunk to the server.
    fn send<'py>(
        &self,
        py: Python<'py>,
        body: &Bound<'py, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        let body_bytes = Bytes::copy_from_slice(body.as_bytes());
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(RpcError::new_err("duplex call already closed"));
            }
            let Some(call) = guard.as_mut() else {
                return Err(RpcError::new_err("duplex call already closed"));
            };
            // Raced against close(), so a send parked on flow-control
            // credit is woken by it (BIND-02).
            let sent = tokio::select! {
                biased;
                _ = closed.closed() => {
                    *guard = None;
                    return Err(RpcError::new_err("send aborted by close()"));
                }
                r = call.send(body_bytes) => r,
            };
            match sent {
                Ok(()) => Ok::<(), PyErr>(()),
                Err(e) => {
                    *guard = None;
                    Err(handle_error(org_errors, e))
                }
            }
        })
    }

    /// Async upload-direction REQUEST_END. The response side stays
    /// open for subsequent `__anext__` pulls.
    fn finish_sending<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(RpcError::new_err("duplex call already closed"));
            }
            let Some(call) = guard.as_mut() else {
                return Err(RpcError::new_err("duplex call already closed"));
            };
            tokio::select! {
                biased;
                _ = closed.closed() => {
                    *guard = None;
                    Err(RpcError::new_err("finish_sending aborted by close()"))
                }
                r = call.finish_sending() => r.map_err(|e| handle_error(org_errors, e)),
            }
        })
    }

    /// PEP 525 async iterator over the response side.
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Awaitable yielding the next response chunk; raises
    /// ``StopAsyncIteration`` on clean EOF.
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let Some(call) = guard.as_mut() else {
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            };
            // Raced against close(): a pull parked on a quiet server used to
            // stay parked through close(), and could hand back a chunk that
            // arrived after it (bug audit 2026-11-14 BIND-02). Dropping the
            // inner on close fires the wire CANCEL.
            let next = tokio::select! {
                biased;
                _ = closed.closed() => None,
                r = call.next() => Some(r),
            };
            let Some(next) = next.filter(|_| !closed.is_closed()) else {
                *guard = None;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            };
            match next {
                Some(Ok(bytes)) => Ok::<crate::async_bridge::BytesReply, PyErr>(
                    crate::async_bridge::BytesReply(bytes),
                ),
                Some(Err(e)) => {
                    *guard = None;
                    Err(handle_error(org_errors, e))
                }
                None => {
                    *guard = None;
                    Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()))
                }
            }
        })
    }

    /// Split into independent send + receive halves. After split,
    /// the original ``AsyncDuplexCall`` is consumed — subsequent
    /// send / finish_sending / __anext__ raise ``RpcError``.
    #[pyo3(name = "into_split")]
    fn split(&self) -> PyResult<(PyAsyncDuplexSink, PyAsyncDuplexStream)> {
        // try_lock + flag flip: an in-flight pull holds the lock,
        // and we don't want to wait from sync context. If the lock
        // is busy, the caller can retry; in practice users only
        // split before the first pull.
        let mut guard = self
            .inner
            .try_lock()
            .map_err(|_| RpcError::new_err("duplex call busy — split during in-flight call"))?;
        let call = guard
            .take()
            .ok_or_else(|| RpcError::new_err("duplex call already closed"))?;
        // Consumed: the halves own the call now. Nothing is parked on this
        // handle (we hold its lock), so the close wakes no one.
        self.closed.close();
        let call_id = call.call_id();
        let flow_controlled = call.flow_controlled();
        let (sink, stream) = call.into_split();
        Ok((
            PyAsyncDuplexSink {
                inner: Arc::new(TokioMutex::new(Some(sink))),
                closed: Arc::new(CloseSignal::default()),
                mesh: self.mesh.clone(),
                runtime: self.runtime.clone(),
                cancel_token: self.cancel_token,
                call_id_cached: call_id,
                flow_controlled_cached: flow_controlled,
                org_errors: self.org_errors,
            },
            PyAsyncDuplexStream {
                inner: Arc::new(TokioMutex::new(Some(stream))),
                closed: Arc::new(CloseSignal::default()),
                mesh: self.mesh.clone(),
                runtime: self.runtime.clone(),
                cancel_token: self.cancel_token,
                call_id_cached: call_id,
                org_errors: self.org_errors,
            },
        ))
    }

    /// Server-assigned `call_id`.
    fn call_id(&self) -> u64 {
        self.call_id_cached
    }

    /// ``True`` if the call was opened with a non-``None``
    /// ``request_window_initial``.
    fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    /// Close the call. Fires CANCEL via the SDK's Drop. Idempotent.
    fn close(&self) {
        // Latch and wake: an op parked on this handle observes the close
        // and drops the inner itself (BIND-02).
        self.closed.close();
        if let Ok(mut guard) = self.inner.try_lock() {
            *guard = None;
        }
    }

    /// Async alias for :meth:`close`.
    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

#[pyclass(name = "AsyncDuplexSink", module = "_net")]
pub struct PyAsyncDuplexSink {
    inner: Arc<TokioMutex<Option<InnerDuplexSink>>>,
    closed: Arc<CloseSignal>,
    mesh: Arc<MeshNode>,
    /// The source mesh's runtime (see `PyAsyncMeshRpc::runtime`, BIND-01).
    /// Held for ownership; some shapes never read it.
    #[allow(dead_code)]
    runtime: Arc<GuardedRuntime>,
    cancel_token: u64,
    call_id_cached: u64,
    flow_controlled_cached: bool,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
}

#[pymethods]
impl PyAsyncDuplexSink {
    fn send<'py>(
        &self,
        py: Python<'py>,
        body: &Bound<'py, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        let body_bytes = Bytes::copy_from_slice(body.as_bytes());
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(RpcError::new_err("duplex sink already closed"));
            }
            let Some(sink) = guard.as_mut() else {
                return Err(RpcError::new_err("duplex sink already closed"));
            };
            // Raced against close(), so a send parked on flow-control
            // credit is woken by it (BIND-02).
            let sent = tokio::select! {
                biased;
                _ = closed.closed() => {
                    *guard = None;
                    return Err(RpcError::new_err("send aborted by close()"));
                }
                r = sink.send(body_bytes) => r,
            };
            match sent {
                Ok(()) => Ok::<(), PyErr>(()),
                Err(e) => {
                    *guard = None;
                    Err(handle_error(org_errors, e))
                }
            }
        })
    }

    /// Close the upload direction (emit REQUEST_END). Consumes
    /// the sink — subsequent ``send`` raises ``RpcError``.
    fn finish<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(RpcError::new_err("duplex sink already closed"));
            }
            let sink = match guard.take() {
                Some(s) => s,
                None => return Err(RpcError::new_err("duplex sink already closed")),
            };
            tokio::select! {
                biased;
                // Dropping the losing future drops the sink (CANCEL).
                _ = closed.closed() => {
                    Err(RpcError::new_err("finish aborted by close()"))
                }
                r = sink.finish_sending() => r.map_err(|e| handle_error(org_errors, e)),
            }
        })
    }

    fn call_id(&self) -> u64 {
        self.call_id_cached
    }

    fn flow_controlled(&self) -> bool {
        self.flow_controlled_cached
    }

    fn close(&self) {
        // Latch and wake: an op parked on this handle observes the close
        // and drops the inner itself (BIND-02).
        self.closed.close();
        if let Ok(mut guard) = self.inner.try_lock() {
            *guard = None;
        }
    }

    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

#[pyclass(name = "AsyncDuplexStream", module = "_net")]
pub struct PyAsyncDuplexStream {
    inner: Arc<TokioMutex<Option<InnerDuplexStream>>>,
    closed: Arc<CloseSignal>,
    mesh: Arc<MeshNode>,
    /// The source mesh's runtime (see `PyAsyncMeshRpc::runtime`, BIND-01).
    /// Held for ownership; some shapes never read it.
    #[allow(dead_code)]
    runtime: Arc<GuardedRuntime>,
    cancel_token: u64,
    call_id_cached: u64,
    /// Error vocabulary — see [`handle_error`].
    org_errors: bool,
}

#[pymethods]
impl PyAsyncDuplexStream {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let closed = self.closed.clone();
        let mesh = self.mesh.clone();
        let token = self.cancel_token;
        let org_errors = self.org_errors;
        crate::async_bridge::await_with_existing_token(py, &mesh, token, async move {
            let mut guard = inner.lock().await;
            if closed.is_closed() {
                *guard = None;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let Some(stream) = guard.as_mut() else {
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            };
            // Raced against close(): a pull parked on a quiet server used to
            // stay parked through close(), and could hand back a chunk that
            // arrived after it (bug audit 2026-11-14 BIND-02). Dropping the
            // inner on close fires the wire CANCEL.
            let next = tokio::select! {
                biased;
                _ = closed.closed() => None,
                r = stream.next() => Some(r),
            };
            let Some(next) = next.filter(|_| !closed.is_closed()) else {
                *guard = None;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            };
            match next {
                Some(Ok(bytes)) => Ok::<crate::async_bridge::BytesReply, PyErr>(
                    crate::async_bridge::BytesReply(bytes),
                ),
                Some(Err(e)) => {
                    *guard = None;
                    Err(handle_error(org_errors, e))
                }
                None => {
                    *guard = None;
                    Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()))
                }
            }
        })
    }

    fn call_id(&self) -> u64 {
        self.call_id_cached
    }

    fn close(&self) {
        // Latch and wake: an op parked on this handle observes the close
        // and drops the inner itself (BIND-02).
        self.closed.close();
        if let Ok(mut guard) = self.inner.try_lock() {
            *guard = None;
        }
    }

    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

// ============================================================================
// Tests for the pure-logic helpers — error mapping. Following the
// existing python binding convention: pyo3's `PyErr::Drop` calls
// Python-runtime symbols not available in standalone `cargo
// test`, so we test only string-format helpers (no PyErr
// instantiation).
// ============================================================================

#[cfg(test)]
mod tests {
    use ::net::adapter::net::mesh_rpc::CodecDirection;
    use ::net::adapter::net::mesh_rpc::RpcError as InnerRpcError;
    use ::net::error::AdapterError;

    /// `rpc_error_to_pyerr` produces the documented stable kind /
    /// message format for each `RpcError` variant. We can't
    /// actually construct the `PyErr` outside the Python runtime
    /// (its Drop calls Python-extension symbols), so we test the
    /// pre-PyErr message-format helper inline.
    ///
    /// Format MUST match the Node binding's `nrpc_err_from_inner`
    /// (`bindings/node/src/mesh_rpc.rs`) so the cross-language
    /// `classify_error` parsers stay symmetrical.
    #[test]
    fn rpc_error_message_formats_are_stable() {
        let format = |err: InnerRpcError| -> String {
            match err {
                InnerRpcError::NoRoute { target, reason } => {
                    format!("nrpc:no_route: target=0x{target:x} reason={reason}")
                }
                InnerRpcError::Timeout { elapsed_ms } => {
                    format!("nrpc:timeout: elapsed_ms={elapsed_ms}")
                }
                InnerRpcError::ServerError {
                    status, message, ..
                } => {
                    format!("nrpc:server_error: status=0x{status:04x} message={message}")
                }
                InnerRpcError::Transport(e) => format!("nrpc:transport: {e}"),
                InnerRpcError::Codec { direction, message } => {
                    let kind = match direction {
                        CodecDirection::Encode => "codec_encode",
                        CodecDirection::Decode => "codec_decode",
                    };
                    format!("nrpc:{kind}: {message}")
                }
                InnerRpcError::CapabilityDenied { target, capability } => {
                    format!("nrpc:capability_denied: target=0x{target:x} capability={capability}")
                }
                InnerRpcError::Cancelled => "nrpc:cancelled: call cancelled by caller".to_string(),
            }
        };

        assert_eq!(
            format(InnerRpcError::NoRoute {
                target: 0xDEAD_BEEF,
                reason: "no session".into(),
            }),
            "nrpc:no_route: target=0xdeadbeef reason=no session"
        );
        assert_eq!(
            format(InnerRpcError::Timeout { elapsed_ms: 200 }),
            "nrpc:timeout: elapsed_ms=200"
        );
        assert_eq!(
            format(InnerRpcError::ServerError {
                status: 0x8001,
                message: "app error".into(),
                headers: vec![],
            }),
            "nrpc:server_error: status=0x8001 message=app error"
        );
        assert_eq!(
            format(InnerRpcError::Transport(AdapterError::Connection(
                "boom".into()
            ))),
            "nrpc:transport: connection error: boom"
        );
        assert_eq!(
            format(InnerRpcError::Codec {
                direction: CodecDirection::Encode,
                message: "bad json".into(),
            }),
            "nrpc:codec_encode: bad json"
        );
        assert_eq!(
            format(InnerRpcError::Codec {
                direction: CodecDirection::Decode,
                message: "trailing".into(),
            }),
            "nrpc:codec_decode: trailing"
        );
        assert_eq!(
            format(InnerRpcError::CapabilityDenied {
                target: 0xCAFE_F00D,
                capability: "echo".into(),
            }),
            "nrpc:capability_denied: target=0xcafef00d capability=echo"
        );

        // Every kind starts with the canonical prefix so the JS
        // and Python `classify_error` parsers can match a single
        // anchor. A regression to the legacy "no route to ..."
        // format would silently fail every cross-binding compat
        // test that asserts `nrpc:` is present.
        for variant in [
            InnerRpcError::NoRoute {
                target: 1,
                reason: "x".into(),
            },
            InnerRpcError::Timeout { elapsed_ms: 1 },
            InnerRpcError::ServerError {
                status: 0,
                message: "x".into(),
                headers: vec![],
            },
            InnerRpcError::Transport(AdapterError::Connection("x".into())),
            InnerRpcError::Codec {
                direction: CodecDirection::Encode,
                message: "x".into(),
            },
            InnerRpcError::CapabilityDenied {
                target: 1,
                capability: "x".into(),
            },
        ] {
            assert!(
                format(variant).starts_with("nrpc:"),
                "every variant must carry the canonical nrpc: prefix"
            );
        }
    }

    // ------------------------------------------------------------------
    // Handler bridges never wait for the GIL on an async worker.
    //
    // Each test drives a bridge on a runtime with ONE worker while this
    // thread holds the GIL and never releases it. A second task then has to
    // run: it stands for the ingress, heartbeat and retransmit work those
    // workers carry. A bridge that attaches on the worker blocks it, and the
    // task never runs.
    // ------------------------------------------------------------------

    use super::*;
    use std::sync::mpsc;

    fn one_worker() -> GuardedRuntime {
        GuardedRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("runtime"),
        )
    }

    /// `name` out of a Python module made of `code`.
    fn python_fn(code: &std::ffi::CStr, name: &str) -> Arc<Py<PyAny>> {
        Python::initialize();
        Python::attach(|py| {
            // `threading` takes the thread that first imports it for the main
            // one. In a real process that is Python's own; here it must not
            // be the blocking thread that boots the dispatcher loop, where
            // asyncio would then try to install a signal handler.
            py.import("threading").expect("threading");
            let module = PyModule::from_code(py, code, c"gil_test.py", c"gil_test").expect("code");
            Arc::new(module.getattr(name).expect("handler").unbind())
        })
    }

    const PING: Bytes = Bytes::from_static(b"ping");

    /// Whether the runtime's only worker gets to a new task within 5 s.
    fn worker_is_free(rt: &GuardedRuntime) -> bool {
        let (tx, rx) = mpsc::channel();
        rt.spawn(async move {
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(5)).is_ok()
    }

    fn assert_call_leaves_the_worker_free(
        call: impl std::future::Future<Output = Result<RpcResponsePayload, RpcHandlerError>>
            + Send
            + 'static,
    ) {
        let rt = one_worker();
        // The GIL is held from before the call is spawned until after the
        // probe ran.
        let (free, call) = Python::attach(|_py| {
            let call = rt.spawn(call);
            (worker_is_free(&rt), call)
        });
        let reply = rt.block_on(call).expect("join").expect("reply");
        assert_eq!(&reply.body[..], b"ping");
        assert!(free, "the async worker waited for the GIL");
    }

    #[test]
    fn a_sync_handler_call_does_not_wait_for_the_gil_on_the_worker() {
        let handler = PyRpcHandler {
            callable: python_fn(c"def echo(req):\n    return req\n", "echo"),
            timeout: Duration::from_secs(30),
        };
        assert_call_leaves_the_worker_free(async move { handler.reply(PING).await });
    }

    #[test]
    fn an_async_handler_call_does_not_wait_for_the_gil_on_the_worker() {
        let handler = PyAsyncRpcHandler {
            callable: python_fn(c"async def echo(req):\n    return req\n", "echo"),
            timeout: Duration::from_secs(30),
        };
        assert_call_leaves_the_worker_free(async move {
            handler.reply(PING, RpcCancellationToken::new()).await
        });
    }

    /// Cancelling drops the coroutine's future on the worker. That must not
    /// wait for the GIL either, and the handler must still see the cancel.
    #[test]
    fn cancelling_an_async_handler_does_not_wait_for_the_gil_on_the_worker() {
        let module = c"
import asyncio, threading
started = threading.Event()
cancelled = threading.Event()
async def handler(req):
    started.set()
    try:
        await asyncio.sleep(60)
    except asyncio.CancelledError:
        cancelled.set()
        raise
handler.started = started
handler.cancelled = cancelled
";
        let callable = python_fn(module, "handler");
        let wait = |event: &str| {
            Python::attach(|py| {
                callable
                    .bind(py)
                    .getattr(event)
                    .and_then(|e| e.call_method1("wait", (10,)))
                    .and_then(|set| set.extract::<bool>())
                    .expect("wait")
            })
        };
        let rt = one_worker();
        let token = RpcCancellationToken::new();
        let handler = PyAsyncRpcHandler {
            callable: Arc::clone(&callable),
            timeout: Duration::from_secs(60),
        };
        let cancellation = token.clone();
        let call = rt.spawn(async move { handler.reply(PING, cancellation).await });
        assert!(wait("started"), "the handler never started");

        let free = Python::attach(|_py| {
            token.cancel();
            // The call ends on the worker, dropping the coroutine's future.
            let ended =
                rt.block_on(async { tokio::time::timeout(Duration::from_secs(5), call).await });
            ended.is_ok() && worker_is_free(&rt)
        });
        assert!(free, "the async worker waited for the GIL");
        assert!(wait("cancelled"), "the handler never saw the cancel");
    }

    /// An `RpcAppError` keeps its code whether the handler raises before
    /// returning a coroutine or inside it.
    #[test]
    fn an_async_handler_error_keeps_its_application_code() {
        let code = c"
def early(req):
    raise req_error(0x8001, b'early')
async def late(req):
    raise req_error(0x8002, b'late')
";
        let rt = one_worker();
        for (name, want) in [("early", 0x8001), ("late", 0x8002)] {
            let callable = python_fn(code, name);
            Python::attach(|py| {
                let globals = callable.bind(py).getattr("__globals__").expect("globals");
                globals
                    .set_item("req_error", py.get_type::<RpcAppError>())
                    .expect("set");
            });
            let handler = PyAsyncRpcHandler {
                callable,
                timeout: Duration::from_secs(30),
            };
            match rt.block_on(handler.reply(PING, RpcCancellationToken::new())) {
                Err(RpcHandlerError::Application { code, message }) => {
                    assert_eq!((code, message.as_str()), (want, name));
                }
                other => panic!("{name}: {other:?}"),
            }
        }
    }
}
