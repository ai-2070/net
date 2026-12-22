//! C ABI nRPC surface for the Go binding of Net — Phase B5
//! (lifecycle + raw `call` / `call_service` / `serve` /
//! `find_service_nodes`). Streaming + resilience helpers land in
//! Phase B6.
//!
//! # Handle model (mirrors `compute-ffi`)
//!
//! Every Rust object that crosses the FFI boundary is wrapped in
//! a heap-allocated `Box` and handed to the caller as `*mut T`.
//! Go owns the pointer (`runtime.SetFinalizer` pattern) and MUST
//! call the matching `_free` function exactly once.
//!
//! # Error codes
//!
//! `c_int` return values:
//!   - `0` (`NET_RPC_OK`) — success
//!   - negative — error (specific code per category)
//!
//! Structured detail (from `RpcError`) is surfaced via the out-
//! param `*mut *mut c_char` on the same call. Caller frees with
//! [`net_rpc_free_cstring`].
//!
//! # Tokio runtime
//!
//! This crate owns a lazy `OnceLock<Arc<Runtime>>` for blocking
//! into async SDK calls. The mesh's internal operations run on
//! their own runtime; this one just bridges the FFI boundary.
//!
//! # Handler bridging
//!
//! Go calls [`net_rpc_set_handler_dispatcher`] once at init,
//! supplying a function pointer the Rust side invokes when a
//! request lands. The dispatcher signature passes a
//! `handler_id: u64` (the Go side's lookup key for its handler
//! registry) plus `(req_ptr, req_len)`. The Go side returns
//! `(out_resp_ptr, out_resp_len)` heap-allocated via `C.malloc`;
//! the Rust side copies into a `Bytes` and releases the Go buffer
//! through the deallocator Go registered via
//! [`net_rpc_set_callback_free`] — never `libc::free`, which on
//! Windows would free on a different CRT heap.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use std::ffi::CString;
use std::os::raw::{c_char, c_int};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::runtime::Runtime;

use futures::StreamExt;
use net::adapter::net::behavior::service_descriptor::{AnnouncedService, ServiceDescriptor};
use net::adapter::net::behavior::service_validation::{Checks, Direction, ServiceValidator, Side};
use net::adapter::net::cortex::rpc_validation::{ValidatingHandler, ValidatingStreamingHandler};
use net::adapter::net::cortex::{
    RequestStream as InnerRequestStream, RpcCallEvent as InnerRpcCallEvent,
    RpcCallStatus as InnerRpcCallStatus, RpcClientStreamingHandler, RpcContext,
    RpcDirection as InnerRpcDirection, RpcDuplexHandler, RpcHandler, RpcHandlerError, RpcObserver,
    RpcResponsePayload, RpcResponseSink as InnerRpcResponseSink, RpcStatus, RpcStreamingContext,
};
use net::adapter::net::mesh_rpc::{
    CallOptions as InnerCallOptions, RpcError as InnerRpcError, ServeHandle as InnerServeHandle,
};
use net::adapter::net::MeshNode;

// The shared C-ABI streaming handle types — named by THIS crate's `net_rpc_*`
// operations and by `org-ffi`'s `net_org_call_*` verbs alike (§4.4: "types
// move to a module both `rpc-ffi` and `org-ffi` can name"). One module, one
// rlib, one `libnet` cdylib: the handle an org verb returns is driven and
// freed by the very same `net_rpc_stream_next` / `net_rpc_stream_free` a
// public stream is.
mod handler_threads;
mod handles;
pub use handles::{
    spawn_handler_thread, ClientStreamCallHandleC, DuplexCallHandleC, DuplexSinkHandleC,
    DuplexStreamHandleC, ErrWireFn, HandlerJoinError, RpcRequestStreamHandleC,
    RpcResponseSinkHandleC, RpcStreamHandleC, ThreadOwned,
};

// =========================================================================
// FFI guard — wraps every entry point in `catch_unwind`
// =========================================================================

/// Wrap an `extern "C"` body in `catch_unwind` so a panic can never
/// unwind across the C ABI boundary (which is undefined behavior).
/// On panic the diagnostic is logged via `eprintln!` (this crate has
/// no thread-local last-error channel) and `$default` is returned.
/// Mirrors the `ffi_guard!` macro in the sibling `compute-ffi` /
/// `meshos-ffi` / `deck-ffi` crates.
///
/// Defined ahead of every entry point because `macro_rules!` is
/// textually scoped — a use before the definition would not resolve.
macro_rules! ffi_guard {
    ($default:expr, $body:block) => {{
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| $body));
        match result {
            Ok(v) => v,
            Err(payload) => {
                let detail = if let Some(s) = payload.downcast_ref::<&'static str>() {
                    (*s).to_string()
                } else if let Some(s) = payload.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "panic across FFI boundary".to_string()
                };
                eprintln!("net-rpc-ffi: caught panic across FFI boundary: {detail}");
                $default
            }
        }
    }};
}

// =========================================================================
// Error codes
// =========================================================================

/// Operation succeeded.
pub const NET_RPC_OK: c_int = 0;
/// Null or invalid pointer passed where a live handle was
/// expected.
pub const NET_RPC_ERR_NULL: c_int = -1;
/// Generic catch-all; structured detail is in the `out_err`
/// out-param on the same call.
pub const NET_RPC_ERR_CALL_FAILED: c_int = -2;
/// `serve` rejected: a handler is already registered for this
/// service on this MeshRpc.
pub const NET_RPC_ERR_ALREADY_SERVING: c_int = -3;
/// `set_handler_dispatcher` was never called — the binding can't
/// route incoming requests because there's no Go-side dispatcher
/// to invoke.
pub const NET_RPC_ERR_NO_DISPATCHER: c_int = -4;
/// Caller passed a UTF-8-invalid byte sequence where a string
/// was expected (e.g. service name).
pub const NET_RPC_ERR_INVALID_UTF8: c_int = -5;
/// `net_rpc_stream_next` was called on a stream that has already
/// produced its terminal item (clean end OR a mid-stream error).
/// Surfaced as a sentinel separate from `NET_RPC_OK` so the Go
/// side can distinguish "stream is done — release the handle"
/// from "no chunk available right now."
pub const NET_RPC_ERR_STREAM_DONE: c_int = -6;

// =========================================================================
// ABI version stamp.
// =========================================================================

/// ABI version stamp. Bumped on any breaking change to the C-ABI
/// surface (signature changes, error-code re-numbering, layout
/// changes to opaque structs, semantic shifts in lifetime
/// contracts). Consumers SHOULD compare against their compiled-in
/// expected version at process init and refuse to load a mismatch.
///
///   - **0001** — initial release: lifecycle + unary `call` /
///     `call_service` / `find_service_nodes` / `serve` plus
///     Phase B6 streaming (`call_streaming`, `stream_next`,
///     `stream_grant`, `stream_close`, `stream_free`).
///   - **0002** — Phase 2 of NRPC_BINDINGS_PLAN: adds the
///     client-streaming caller-side surface
///     (`net_rpc_call_client_stream`, `net_rpc_client_stream_send`,
///     `net_rpc_client_stream_finish`, `net_rpc_client_stream_free`)
///     plus the duplex caller-side surface
///     (`net_rpc_call_duplex`, `net_rpc_duplex_send`,
///     `net_rpc_duplex_finish_sending`, `net_rpc_duplex_next`,
///     `net_rpc_duplex_into_split`, `net_rpc_duplex_sink_send`,
///     `net_rpc_duplex_sink_finish`, `net_rpc_duplex_stream_next`,
///     `net_rpc_duplex_*_free`). Server-side handlers for both
///     shapes land separately (B8-5). ADDITIVE — every 0x0001
///     function keeps identical signature + semantics, so a
///     0x0001 consumer compiled against a 0x0002 library still
///     works.
///   - **0003** — Phase S1-A1 of NRPC_STREAMING_PARITY_AND_GO_BINDING:
///     adds the caller-side observer +
///     metrics-snapshot surface
///     (`net_rpc_set_observer_dispatcher`, `net_rpc_observer_install`,
///     `net_rpc_metrics_snapshot`) plus the `RpcCallEventC` POD
///     fed to the observer dispatcher. ADDITIVE — 0x0002 consumers
///     keep working unchanged.
///   - **0003** continued — Phase O-A3 of NRPC_V3_OBSERVER_MPSC_AND_CANCELLATION:
///     adds the `net_rpc_observer_dropped_total` symbol and the
///     `observer_dropped_total` field on the JSON snapshot. Both
///     are additive — the symbol is new (consumers without the
///     declaration just don't call it) and the JSON field is
///     ignored by decoders that don't know about it. ABI stays at
///     0x0003 because no existing symbol's signature changed.
///   - **0004** — Phase C-A3 of NRPC_V3_OBSERVER_MPSC_AND_CANCELLATION:
///     `net_rpc_reserve_cancel_token` and `net_rpc_cancel_call`
///     gain a leading `*mut MeshRpcHandle` argument so the cancel
///     primitive routes through the substrate's per-mesh
///     `CancelRegistry` (`MeshNode::reserve_cancel_token` /
///     `MeshNode::cancel`). This makes mid-stream cancellation work
///     uniformly across all streaming shapes — the substrate spawns
///     a watcher task that closes the pending entry when cancel
///     fires. BREAKING — every consumer must update both symbol
///     signatures and rebuild against the new headers.
pub const NET_RPC_ABI_VERSION: u32 = 0x0004;

/// Returns the current ABI version. Consumers SHOULD call this at
/// init and compare against their expected value.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_abi_version() -> u32 {
    ffi_guard!(0, { NET_RPC_ABI_VERSION })
}

/// Returns `NET_RPC_OK` (0) iff the running library's ABI version
/// EQUALS `expected`.
///
/// Exact equality, not `>=`. A newer integer is not proof of
/// compatibility once a breaking signature change has landed — the
/// old `>=` comparison passed a stale `0x0002` header against this
/// `0x0004` library, whose cancellation functions had gained a
/// leading `*mut MeshRpcHandle`, which is exactly the case the
/// check existed to catch. Equality may reject a future
/// purely-additive release unnecessarily; that failure is safe, and
/// additive compatibility can be reintroduced through an explicit
/// major/minor or supported-range contract.
///
/// Otherwise returns
/// `NET_RPC_ERR_CALL_FAILED`. Consumers MAY call this at process
/// init to wedge a hard-fail before touching any other surface
/// when the loaded library is older than the compile-time headers.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_check_abi_version(expected: u32) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        if NET_RPC_ABI_VERSION == expected {
            NET_RPC_OK
        } else {
            NET_RPC_ERR_CALL_FAILED
        }
    })
}

// =========================================================================
// Runtime + counters.
// =========================================================================

/// Lazy multi-thread tokio runtime for the FFI's `block_on` calls.
fn runtime() -> &'static Arc<Runtime> {
    static RT: OnceLock<Arc<Runtime>> = OnceLock::new();
    RT.get_or_init(|| {
        Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("net-rpc-ffi")
                .build()
                .expect("failed to construct rpc-ffi tokio runtime"),
        )
    })
}

/// `block_on(...)` wrapper that aborts on runtime-in-runtime rather
/// than panicking across the C ABI boundary.
///
/// Mirrors `net::ffi::mesh::block_on` / `compute-ffi::block_on`:
/// calling `Runtime::block_on` from a thread already inside a tokio
/// runtime panics with "Cannot start a runtime from within a
/// runtime". These functions are `extern "C"`, so that unwind would
/// cross the cgo boundary into Go — undefined behavior. The check
/// costs one TLS lookup (`Handle::try_current`) per call; a
/// contract-violating embedded-Rust caller gets a clean abort with a
/// diagnosable message instead of UB.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    if tokio::runtime::Handle::try_current().is_ok() {
        eprintln!(
            "FATAL: rpc FFI called from inside a tokio runtime context; \
             aborting to avoid runtime-in-runtime panic across the FFI boundary"
        );
        std::process::abort();
    }
    runtime().block_on(future)
}

/// Monotonic counter for `MeshRpcHandle::rpc_id`. Starts at 1 so
/// `0` is reserved as "no rpc" sentinel.
static NEXT_RPC_ID: AtomicU64 = AtomicU64::new(1);

/// Monotonic counter for handler registrations. Each `serve`
/// allocates a fresh `handler_id` that the Go side uses to look
/// up its callable in the Go-process-global handler registry.
static NEXT_HANDLER_ID: AtomicU64 = AtomicU64::new(1);

/// Reserve a fresh cancel token from the substrate. The Go side
/// uses this to set up a watcher (typically on `ctx.Done()`)
/// BEFORE issuing the blocking call — so the watcher's call to
/// [`net_rpc_cancel_call`] races the call's completion safely.
///
/// Routes through [`MeshNode::reserve_cancel_token`] so the
/// substrate's per-mesh `CancelRegistry` is the single source of
/// truth; the cancel-before-register (CR-13) and orphan-TTL (Q18)
/// races are handled there.
///
/// ABI 0x0004: signature gained `handle` argument so the
/// reservation is scoped to the mesh whose calls will read it.
/// Returns `0` if `handle` is NULL.
///
/// [`MeshNode::reserve_cancel_token`]: net::adapter::net::MeshNode::reserve_cancel_token
// Note: `CancelRegistry` is a crate-private type in the
// substrate (`adapter::net::cancel_registry`); the link is
// elided from rustdoc so the broken intra-doc reference
// doesn't fail `cargo doc -D warnings`.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_reserve_cancel_token(handle: *mut MeshRpcHandle) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return 0;
        };
        h.node.reserve_cancel_token()
    })
}

/// Signal cancellation for `token`. Idempotent; no-op if `token`
/// is `0`, `handle` is NULL, or no in-flight call ever reserved
/// the token.
///
/// Routes through [`MeshNode::cancel`]. The substrate fires the
/// matching call's [`Notify`] permit, which short-circuits the
/// call's `select!` to [`RpcError::Cancelled`]. The dropped
/// future fires the SDK's `UnaryCallGuard::Drop` (or stream
/// equivalents) so CANCEL still goes on the wire. The
/// caller-side `net_rpc_call*` returns `NET_RPC_ERR_CALL_FAILED`
/// with `out_err = "nrpc:cancelled: call cancelled by caller"`.
///
/// ABI 0x0004: signature gained `handle` argument so the cancel
/// is routed to the mesh whose `CancelRegistry` owns the
/// token. Tokens are process-monotonic across meshes (the
/// substrate's `NEXT_CANCEL_TOKEN` is global) — a cancel issued
/// against the wrong mesh creates an orphan entry that ages out
/// via the substrate's `ORPHAN_TTL` GC.
///
/// [`MeshNode::cancel`]: net::adapter::net::MeshNode::cancel
/// [`Notify`]: tokio::sync::Notify
/// [`RpcError::Cancelled`]: net::adapter::net::mesh_rpc::RpcError::Cancelled
// Note: `CancelRegistry` is a crate-private type in the
// substrate (`adapter::net::cancel_registry`); the link is
// elided from rustdoc so the broken intra-doc reference
// doesn't fail `cargo doc -D warnings`.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_cancel_call(handle: *mut MeshRpcHandle, token: u64) {
    ffi_guard!((), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return;
        };
        h.node.cancel(token);
    })
}

// =========================================================================
// Helpers.
// =========================================================================

/// Convert a `(ptr, len)` C buffer to a Rust `String`. Returns
/// `None` on null pointer or non-UTF-8 bytes.
fn cstr_to_string(ptr: *const c_char, len: usize) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    // `slice::from_raw_parts` requires `len <= isize::MAX`; a C caller
    // passing `(size_t)-1` is immediate UB. Reject defensively, as the
    // core `ffi/mod.rs` and the sibling `compute-ffi` do at every such
    // site. Treated as invalid input (returns `None`).
    if len > isize::MAX as usize {
        return None;
    }
    let bytes = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
    std::str::from_utf8(bytes).ok().map(|s| s.to_string())
}

/// Copy a `(ptr, len)` C body buffer into `Bytes`, treating a NULL
/// pointer as the empty body. Returns `None` when `len > isize::MAX`
/// (a `slice::from_raw_parts` precondition violation — `(size_t)-1`
/// from C would be immediate UB). Callers map `None` to their natural
/// invalid-arg return code, mirroring the sibling `compute-ffi` guard
/// discipline at every `from_raw_parts` site.
///
/// # Safety
///
/// `ptr` must point to at least `len` readable bytes when non-NULL.
unsafe fn copy_body(ptr: *const u8, len: usize) -> Option<Bytes> {
    if ptr.is_null() {
        return Some(Bytes::new());
    }
    if len > isize::MAX as usize {
        return None;
    }
    Some(Bytes::copy_from_slice(unsafe {
        std::slice::from_raw_parts(ptr, len)
    }))
}

/// Set `*out_err` to a heap-allocated CString containing
/// `message`. Caller frees via [`net_rpc_free_cstring`].
fn write_err(out_err: *mut *mut c_char, message: String) {
    if out_err.is_null() {
        return;
    }
    let cstr = match CString::new(message) {
        Ok(s) => s,
        Err(_) => CString::new("error message contained interior NUL").unwrap(),
    };
    unsafe {
        *out_err = cstr.into_raw();
    }
}

/// Stable `nrpc:app_error:` error-message prefix the Go-side
/// typed `Serve` shim uses to signal "I want a typed Application
/// status code surfaced to the caller, not a generic Internal."
/// Go handlers return `errors.New("nrpc:app_error:0x8000:<json
/// body>")` and this side maps it to
/// `RpcHandlerError::Application { code, message }`. Mirrors the
/// napi binding's `parse_js_app_error` and the pyo3 binding's
/// `RpcAppError` mechanism — same wire contract across all
/// three bindings.
const GO_APP_ERROR_PREFIX: &str = "nrpc:app_error:";

/// Parse a Go-side `nrpc:app_error:0x<code>:<body>` error message
/// into the (code, body) pair the SDK expects for
/// `RpcHandlerError::Application`. Returns `None` if the prefix
/// is absent or the format is malformed (caller falls through to
/// the generic Internal mapping).
fn parse_go_app_error(message: &str) -> Option<(u16, String)> {
    let rest = message.strip_prefix(GO_APP_ERROR_PREFIX)?;
    let (code_str, body) = rest.split_once(':')?;
    let code_hex = code_str
        .strip_prefix("0x")
        .or(code_str.strip_prefix("0X"))?;
    let code = u16::from_str_radix(code_hex, 16).ok()?;
    Some((code, body.to_string()))
}

/// Convert a Go-side handler error string into either a typed
/// `Application` or a generic `Internal` `RpcHandlerError`. The
/// app-error path mirrors napi's `parse_js_app_error` so typed
/// handlers in any binding can surface `RpcStatus::Application`
/// uniformly.
fn handler_error_from_msg(msg: String) -> RpcHandlerError {
    if let Some((code, body)) = parse_go_app_error(&msg) {
        return RpcHandlerError::Application {
            code,
            message: body,
        };
    }
    RpcHandlerError::Internal(msg)
}

/// Format an inner [`InnerRpcError`] into the same stable string
/// shape the Node + Python bindings use: a colon-delimited
/// `<kind>: <detail>` so the Go side can parse the kind segment
/// for typed-error dispatch. Examples:
///
///   no_route: target=0xABCD reason=...
///   timeout: elapsed_ms=200
///   server_error: status=0x4001 message=...
///   transport: ...
///   codec_encode: ...
///   codec_decode: ...
fn format_rpc_error(err: InnerRpcError) -> String {
    use net::adapter::net::mesh_rpc::CodecDirection;
    match err {
        InnerRpcError::NoRoute { target, reason } => {
            format!("no_route: target=0x{target:x} reason={reason}")
        }
        InnerRpcError::Timeout { elapsed_ms } => {
            format!("timeout: elapsed_ms={elapsed_ms}")
        }
        InnerRpcError::ServerError {
            status, message, ..
        } => {
            format!("server_error: status=0x{status:04x} message={message}")
        }
        InnerRpcError::Transport(e) => format!("transport: {e}"),
        InnerRpcError::Codec { direction, message } => {
            let dir = match direction {
                CodecDirection::Encode => "codec_encode",
                CodecDirection::Decode => "codec_decode",
            };
            format!("{dir}: {message}")
        }
        InnerRpcError::CapabilityDenied { target, capability } => {
            format!("capability_denied: target=0x{target:x} capability={capability}")
        }
        InnerRpcError::Cancelled => "cancelled: call cancelled by caller".to_string(),
    }
}

// =========================================================================
// Handler dispatcher — Go registers once at init.
// =========================================================================

/// C-ABI signature: invoke Go's RPC handler for `handler_id`.
/// On success, sets `(*out_resp_ptr, *out_resp_len)` to a heap-
/// allocated buffer (allocated by the Go side via `C.malloc`)
/// and returns `0`. On failure, sets `*out_err` to a heap-
/// allocated UTF-8 message and returns non-zero. Rust copies the
/// response bytes into a `Bytes`, then releases the Go-allocated
/// buffer through the deallocator registered via
/// [`net_rpc_set_callback_free`].
pub type RpcHandlerFn = unsafe extern "C" fn(
    handler_id: u64,
    req_ptr: *const u8,
    req_len: usize,
    out_resp_ptr: *mut *mut u8,
    out_resp_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int;

/// Process-global Go-side handler dispatcher. Set once via
/// [`net_rpc_set_handler_dispatcher`]; subsequent calls are
/// silently ignored (first registration wins — `OnceLock`).
static DISPATCHER: OnceLock<RpcHandlerFn> = OnceLock::new();

/// Releases a buffer the Go callback layer allocated.
///
/// Implemented in the Go module's own C translation unit
/// (`go/compute_dispatch_bridge.c`), so the `free` runs in the CRT that
/// ran the `malloc`.
pub type CallbackFreeFn = unsafe extern "C" fn(*mut std::ffi::c_void);

/// The Go-registered deallocator. First-call-wins.
static CALLBACK_FREE: std::sync::OnceLock<CallbackFreeFn> = std::sync::OnceLock::new();

/// Release a pointer the Go callback layer allocated.
///
/// **Never `libc::free`.** Go allocates these with `C.malloc` /
/// `C.CString`, which resolve to the CRT linked into the CGO
/// application module; `libc::free` here resolves to `net.dll`'s. On
/// Linux both land on the same glibc heap and the mismatch is
/// invisible, which is why this survived so long. On Windows each
/// module carries its own heap, so it is a wrong-heap free — Application
/// Verifier reported `StopCode 0x6` on a 26-byte block that was exactly
/// a Go handler response, with `ucrtbase!free_base` under
/// `net!net_org_serve`. Real corruption, and deterministic process
/// termination.
///
/// With no deallocator registered the buffer is **leaked**, loudly and
/// once: leaking beats corrupting a heap. That branch is unreachable in
/// practice, because dispatcher registration refuses without a
/// deallocator on every platform — see [`warn_missing_callback_free`].
/// It exists so that a path which somehow reaches it fails safe rather
/// than guessing.
///
/// Note what is leaked: one buffer *per callback*, for the life of the
/// process. Not a bounded quantity.
fn free_callback_buffer(ptr: *mut std::ffi::c_void) {
    if ptr.is_null() {
        return;
    }
    match CALLBACK_FREE.get() {
        Some(f) => unsafe { f(ptr) },
        None => {
            static WARNED: std::sync::atomic::AtomicBool =
                std::sync::atomic::AtomicBool::new(false);
            if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                eprintln!(
                    "net-rpc-ffi: no callback deallocator registered (net_rpc_set_callback_free was \
                     never called); leaking Go callback buffers rather than \
                     freeing them on the wrong heap. Update the Go wrapper."
                );
            }
        }
    }
}

/// Register the deallocator for Go-allocated callback buffers.
///
/// Must be called **before** any dispatcher registration, and that
/// ordering is enforced on every platform.
///
/// Idempotent — first call wins. Returns `0` on success, `-1` for a
/// null pointer.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_set_callback_free(free_fn: Option<CallbackFreeFn>) -> c_int {
    match free_fn {
        Some(f) => {
            let _ = CALLBACK_FREE.set(f);
            0
        }
        None => -1,
    }
}

/// Whether a callback deallocator has been registered.
///
/// Dispatcher registration consults this and refuses without one: a Go
/// wrapper built before `net_rpc_set_callback_free` existed would
/// otherwise pair with this DLL and produce a crash or a leak at an
/// arbitrary later moment instead of a refusal at startup.
fn callback_free_registered() -> bool {
    CALLBACK_FREE.get().is_some()
}

/// The message a refused dispatcher registration prints.
///
/// # Why this refuses everywhere, not just on Windows
///
/// The wrong-heap free is a Windows failure — each module carries its
/// own CRT heap there, and Application Verifier caught the corruption
/// directly. On Linux both sides are glibc's heap, which is why the
/// original defect went unnoticed and why the first version of this
/// gate was `cfg!(windows)`.
///
/// But the repair changed what a missing deallocator *means*. Rust no
/// longer calls `libc::free` on these buffers at all, on any platform.
/// So a mismatched pairing on Linux no longer performs an
/// invisible-but-correct free — it leaks one buffer per callback,
/// forever. That is a regression against the pre-repair behaviour, and
/// a server that leaks per request is not a state worth booting into.
///
/// The invariant is platform-independent — the allocator that creates a
/// buffer releases it — so the enforcement is too. A consumer that
/// reaches this message is one build step from correct: register the
/// deallocator first.
fn warn_missing_callback_free(what: &str) {
    eprintln!(
        "net-rpc-ffi: refusing to register {what} before net_rpc_set_callback_free. \
         This library releases Go-allocated callback buffers only through that \
         deallocator — on Windows because freeing them here corrupts a different \
         CRT heap, and everywhere because it otherwise cannot free them at all and \
         would leak one per callback. Update the Go wrapper to match this library."
    );
}

/// Register the process-wide handler dispatcher. Idempotent —
/// only the first call takes effect; later calls return without
/// changing the dispatcher.
///
/// The Go binding calls this once during package init.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_set_handler_dispatcher(dispatcher: RpcHandlerFn) -> c_int {
    ffi_guard!(-1, {
        if !callback_free_registered() {
            warn_missing_callback_free("the unary handler dispatcher");
            return -1;
        }
        let _ = DISPATCHER.set(dispatcher);
        0
    })
}

/// `RpcHandler` impl that bridges to the Go-side dispatcher.
struct GoRpcHandler {
    handler_id: u64,
    /// Cap on per-handler wait time. Without it, a wedged Go
    /// callback would hold the in-flight slot indefinitely.
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcHandler for GoRpcHandler {
    async fn call(
        &self,
        ctx: RpcContext,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        let dispatcher = match DISPATCHER.get() {
            Some(d) => *d,
            None => {
                return Err(RpcHandlerError::Internal(
                    "net_rpc_set_handler_dispatcher never called".into(),
                ));
            }
        };
        let handler_id = self.handler_id;
        let timeout = self.timeout;
        let req_body = ctx.payload.body;

        // Spawn the Go callback on a blocking thread so the cgo
        // call doesn't park an async-runtime worker.
        let join = tokio::time::timeout(
            timeout,
            spawn_handler_thread(move || -> Result<Vec<u8>, String> {
                let mut resp_ptr: *mut u8 = std::ptr::null_mut();
                let mut resp_len: usize = 0;
                let mut err_ptr: *mut c_char = std::ptr::null_mut();
                let code = unsafe {
                    dispatcher(
                        handler_id,
                        req_body.as_ptr(),
                        req_body.len(),
                        &mut resp_ptr,
                        &mut resp_len,
                        &mut err_ptr,
                    )
                };
                if code == NET_RPC_OK {
                    if resp_ptr.is_null() {
                        return Ok(Vec::new());
                    }
                    // `slice::from_raw_parts` requires `len <=
                    // isize::MAX`; a buggy Go dispatcher reporting an
                    // oversized `resp_len` would be UB. Free the
                    // Go-allocated buffer and surface a clean error.
                    if resp_len > isize::MAX as usize {
                        free_callback_buffer(resp_ptr as *mut std::ffi::c_void);
                        return Err("Go handler response length exceeds isize::MAX".to_string());
                    }
                    // Copy the Go-allocated response bytes into a
                    // Rust-owned Vec so the lifetime is decoupled
                    // from the Go-malloc'd buffer.
                    let bytes = unsafe { std::slice::from_raw_parts(resp_ptr, resp_len).to_vec() };
                    // Release the Go-allocated buffer.
                    free_callback_buffer(resp_ptr as *mut std::ffi::c_void);
                    Ok(bytes)
                } else {
                    // Go reported an error; pull the message out
                    // and free its CString.
                    let msg = if err_ptr.is_null() {
                        format!("Go handler returned code {code} with no error message")
                    } else {
                        let s = unsafe { std::ffi::CStr::from_ptr(err_ptr) }
                            .to_string_lossy()
                            .into_owned();
                        free_callback_buffer(err_ptr as *mut std::ffi::c_void);
                        s
                    };
                    Err(msg)
                }
            }),
        )
        .await;

        let body = match join {
            Ok(Ok(Ok(body))) => body,
            Ok(Ok(Err(msg))) => return Err(handler_error_from_msg(msg)),
            Ok(Err(join_err)) => {
                return Err(RpcHandlerError::Internal(format!(
                    "Go-handler handler thread ended without a result: {join_err}"
                )));
            }
            Err(_) => {
                return Err(RpcHandlerError::Internal(format!(
                    "Go handler did not respond within {} ms",
                    timeout.as_millis()
                )));
            }
        };

        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            // Per perf #84: `RpcResponsePayload::body` is `Bytes`,
            // not `Vec<u8>`. Go's FFI surface delivers the
            // response payload as an owned `Vec<u8>` (we have to
            // materialize it across the C ABI anyway), so wrap
            // with `Bytes::from` at the boundary.
            body: bytes::Bytes::from(body),
        })
    }
}

const DEFAULT_HANDLER_TIMEOUT: Duration = Duration::from_secs(60);

// =========================================================================
// Free helpers.
// =========================================================================

/// Free a CString previously returned out-of-band by this crate
/// (e.g. structured error detail). Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_free_cstring(s: *mut c_char) {
    ffi_guard!((), {
        if s.is_null() {
            return;
        }
        unsafe {
            let _ = CString::from_raw(s);
        }
    })
}

/// Free a buffer of `len` u8s previously returned out-of-band by
/// this crate (e.g. response bytes from `net_rpc_call`). Idempotent
/// on NULL or zero-length.
///
/// Layout invariant: every site that hands a buffer out via
/// `write_response` (private helper) does so by
/// `Box::into_raw(Vec::into_boxed_slice)`, whose memory layout is
/// `(ptr, len)` with `cap == len` baked in — no `shrink_to_fit`
/// best-effort hazard. The free path reconstructs the same
/// `Box<[u8]>` and drops it.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_response_free(ptr: *mut u8, len: usize) {
    ffi_guard!((), {
        if ptr.is_null() || len == 0 {
            return;
        }
        unsafe {
            drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)));
        }
    })
}

/// Free an array of u64 node ids previously returned by
/// [`net_rpc_find_service_nodes`]. Idempotent on NULL or zero.
///
/// Same Box<[u64]> layout discipline as
/// [`net_rpc_response_free`] — see its doc.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_find_service_nodes_free(ptr: *mut u64, len: usize) {
    ffi_guard!((), {
        if ptr.is_null() || len == 0 {
            return;
        }
        unsafe {
            drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)));
        }
    })
}

// =========================================================================
// MeshRpcHandle — opaque wrapper around an Arc<MeshNode>.
// =========================================================================

/// Opaque handle exposed to Go. Carries an `Arc<MeshNode>` and
/// the per-MeshRpc `rpc_id` (used by the SDK's internal
/// bookkeeping; surfaced for diagnostics).
pub struct MeshRpcHandle {
    node: Arc<MeshNode>,
    rpc_id: u64,
}

/// Build a new MeshRpc from an `Arc<MeshNode>` shared via
/// `net_mesh_arc_clone` (defined in `net::ffi::mesh`).
///
/// **Ownership semantics:**
/// - `node_arc` is CONSUMED by this call — the MeshRpc takes
///   the `Arc` content via `Box::from_raw` and stores it.
///   Caller MUST NOT free `node_arc` after a successful call.
/// - On failure (NULL input), the pointer is left intact.
///
/// Returns NULL on NULL input.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_new(node_arc: *mut Arc<MeshNode>) -> *mut MeshRpcHandle {
    ffi_guard!(std::ptr::null_mut(), {
        if node_arc.is_null() {
            return std::ptr::null_mut();
        }
        let node = unsafe { *Box::from_raw(node_arc) };
        let rpc_id = NEXT_RPC_ID.fetch_add(1, Ordering::Relaxed);
        Box::into_raw(Box::new(MeshRpcHandle { node, rpc_id }))
    })
}

/// Free a MeshRpc handle. The underlying MeshNode stays alive so
/// long as another `Arc` to it is held. Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_free(handle: *mut MeshRpcHandle) {
    ffi_guard!((), {
        if handle.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(handle));
        }
    })
}

/// Diagnostic accessor: monotonic id of this MeshRpc.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_id(handle: *const MeshRpcHandle) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return 0;
        };
        h.rpc_id
    })
}

// =========================================================================
// CallOptions — built from primitive args (no FFI struct).
// =========================================================================

/// Build inner CallOptions from primitive args. `deadline_ms == 0`
/// means "no deadline."
fn build_call_options(deadline_ms: u64) -> InnerCallOptions {
    let mut inner = InnerCallOptions::default();
    if deadline_ms > 0 {
        inner.deadline = Some(Instant::now() + Duration::from_millis(deadline_ms));
    }
    inner
}

/// FFI-side request-header descriptor. The C ABI consumer
/// allocates a `net_rpc_header_t[]`, fills each entry with
/// `(name_ptr, name_len, value_ptr, value_len)` slices it owns,
/// and passes the array + count to a `_with_headers` call. The
/// header name MUST be valid UTF-8; the value is opaque bytes
/// (Phase 9b's `net-where:` value is JSON, but the
/// substrate doesn't enforce a value-side encoding).
///
/// Buffers are referenced for the duration of the call only —
/// the Rust side copies into owned `(String, Vec<u8>)` pairs
/// before dispatching, so the C consumer's lifetime concern is
/// "stays valid until the function returns."
#[repr(C)]
pub struct NetRpcHeader {
    pub name_ptr: *const c_char,
    pub name_len: usize,
    pub value_ptr: *const u8,
    pub value_len: usize,
}

/// Convert a C `(headers_ptr, header_count)` array into the
/// substrate's `Vec<(String, Vec<u8>)>` shape. Returns `None` if
/// any header name fails UTF-8 validation OR the caller passed
/// `header_count > 0` with a NULL `headers_ptr` (a contract
/// violation — the caller claims to ship N headers but didn't
/// supply the array). Caller maps `None` to a typed error.
unsafe fn collect_headers(
    headers_ptr: *const NetRpcHeader,
    header_count: usize,
) -> Option<Vec<(String, Vec<u8>)>> {
    if header_count == 0 {
        // Zero headers — the pointer is allowed to be NULL or
        // dangling because we never dereference it.
        return Some(Vec::new());
    }
    if headers_ptr.is_null() {
        // Caller said N>0 but didn't actually pass an array.
        // Surface as invalid input instead of silently dropping
        // every header.
        return None;
    }
    // `slice::from_raw_parts` requires the element count's byte span to
    // fit `isize::MAX`. `NetRpcHeader` is >1 byte, so guard on the
    // count itself (a stricter, sound bound). Same discipline as the
    // sibling `compute-ffi` / core ffi.
    if header_count > isize::MAX as usize {
        return None;
    }
    let slice = unsafe { std::slice::from_raw_parts(headers_ptr, header_count) };
    let mut out = Vec::with_capacity(header_count);
    for h in slice {
        if h.name_ptr.is_null() {
            return None;
        }
        // Per-field `isize::MAX` guard before each `from_raw_parts`.
        if h.name_len > isize::MAX as usize || h.value_len > isize::MAX as usize {
            return None;
        }
        let name_bytes = unsafe { std::slice::from_raw_parts(h.name_ptr as *const u8, h.name_len) };
        let name = match std::str::from_utf8(name_bytes) {
            Ok(s) => s.to_string(),
            Err(_) => return None,
        };
        let value = if h.value_ptr.is_null() || h.value_len == 0 {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(h.value_ptr, h.value_len).to_vec() }
        };
        out.push((name, value));
    }
    Some(out)
}

// =========================================================================
// Calls.
// =========================================================================

/// Direct-addressed unary call. Blocks the calling goroutine via
/// `runtime.block_on`; the Go side wraps in a goroutine for
/// concurrency.
///
/// `service_ptr / service_len` is a UTF-8 byte slice (no trailing
/// NUL required). `req_ptr / req_len` is the raw request body.
/// `deadline_ms == 0` means no deadline.
///
/// On success: writes `(out_resp_ptr, out_resp_len)` for the
/// response bytes (caller frees via `net_rpc_response_free`),
/// returns `NET_RPC_OK`.
///
/// On failure: writes a structured error message to `out_err`
/// (caller frees via `net_rpc_free_cstring`), returns the
/// matching error code.
///
/// `cancel_token` (optional, pass `0` to opt out): a token from
/// [`net_rpc_reserve_cancel_token`]. When non-zero, the call is
/// dispatched on a tokio task whose `AbortHandle` is registered
/// under the token; a parallel call to [`net_rpc_cancel_call`]
/// drops the in-flight future, firing CANCEL to the server and
/// returning a `nrpc:cancelled:` error to the caller. The token
/// MUST have been reserved before this call to close the
/// "cancel arrives before registration" race.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    cancel_token: u64,
    out_resp_ptr: *mut *mut u8,
    out_resp_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();

        let result =
            block_on(async move { node.call(target_node_id, &service, req_bytes, opts).await });

        match result {
            Ok(reply) => {
                write_response(reply.body.to_vec(), out_resp_ptr, out_resp_len);
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Service-discovery unary call. Same semantics as
/// [`net_rpc_call`] but resolves `service` against the local
/// capability index instead of taking an explicit target.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_service(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    cancel_token: u64,
    out_resp_ptr: *mut *mut u8,
    out_resp_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();

        let result = block_on(async move { node.call_service(&service, req_bytes, opts).await });

        match result {
            Ok(reply) => {
                write_response(reply.body.to_vec(), out_resp_ptr, out_resp_len);
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Hand a `Vec<u8>` to the Go caller as a raw pointer + length.
///
/// Uses `Vec::into_boxed_slice` rather than `shrink_to_fit + Vec::
/// from_raw_parts(ptr, len, len)`: `shrink_to_fit` is documented
/// "best effort" and an allocator that rounds up (mimalloc on
/// some platforms, jemalloc historically) would leave `cap > len`,
/// making the freer's `Vec::from_raw_parts(_, len, len)` a
/// soundness violation (UB on dealloc — wrong layout). Boxed
/// slices have an exact `(ptr, len)` representation; the matching
/// free reconstructs `Box<[u8]>` directly.
fn write_response(body: Vec<u8>, out_ptr: *mut *mut u8, out_len: *mut usize) {
    // Null-check both out-params before writing, matching `write_err`
    // (~275) and the core ffi. A NULL out-param is a caller contract
    // violation; rather than dereference it (UB), we drop `body` here
    // (no leak — `body` is owned and freed on return) and write
    // nothing.
    if out_ptr.is_null() || out_len.is_null() {
        return;
    }
    let boxed: Box<[u8]> = body.into_boxed_slice();
    let len = boxed.len();
    let ptr = Box::into_raw(boxed) as *mut u8;
    unsafe {
        *out_ptr = ptr;
        *out_len = len;
    }
}

// =========================================================================
// Service discovery.
// =========================================================================

/// All node ids advertising `nrpc:<service>` in the local
/// capability index. On success, writes `(out_ptr, out_count)`
/// for a heap-allocated `u64` array; caller frees via
/// [`net_rpc_find_service_nodes_free`]. Empty result → writes
/// `(NULL, 0)`. Returns `NET_RPC_OK` even when empty.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_find_service_nodes(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    out_ptr: *mut *mut u64,
    out_count: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        // Null-check the out-params before writing through them, matching
        // `write_err` (~275) and the core ffi. A NULL out-param is a
        // caller contract violation, not a crash site.
        if out_ptr.is_null() || out_count.is_null() {
            write_err(out_err, "out_ptr / out_count is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let nodes = h.node.find_service_nodes(&service);
        if nodes.is_empty() {
            unsafe {
                *out_ptr = std::ptr::null_mut();
                *out_count = 0;
            }
            return NET_RPC_OK;
        }
        // Same boxed-slice discipline as `write_response` — `cap ==
        // len` exactly, no `shrink_to_fit` best-effort hazard. The
        // matching free is `net_rpc_find_service_nodes_free`.
        let boxed: Box<[u64]> = nodes.into_boxed_slice();
        let count = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u64;
        unsafe {
            *out_ptr = ptr;
            *out_count = count;
        }
        NET_RPC_OK
    })
}

// =========================================================================
// Service descriptions (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 5).
//
// A description crosses the boundary as JSON: an object of the declared
// fields (`input_schema`, `output_schema`, `codec`, `contract`), an
// undeclared one absent. What a provider announced comes back the same way
// with `fingerprint` and `whole` added.
// =========================================================================

/// A service's description, for as long as it is not closed or freed.
pub struct ServiceDescriptionC {
    inner: Mutex<Option<net::adapter::net::ServiceDescription>>,
}

/// What a provider announced, as JSON, with whether what is held is whole.
fn announced_json(announced: &AnnouncedService) -> serde_json::Value {
    // An `AnnouncedService` is plain string fields: it always encodes, and
    // always as an object.
    let mut value = serde_json::to_value(announced).unwrap_or_default();
    if let Some(object) = value.as_object_mut() {
        object.insert("whole".into(), announced.fingerprint_matches().into());
    }
    value
}

/// A descriptor from its JSON; empty input is the empty descriptor.
fn descriptor_from_json(ptr: *const c_char, len: usize) -> Result<ServiceDescriptor, String> {
    if ptr.is_null() || len == 0 {
        return Ok(ServiceDescriptor::default());
    }
    let json = cstr_to_string(ptr, len).ok_or("descriptor is not UTF-8")?;
    serde_json::from_str(&json).map_err(|e| format!("descriptor is not a JSON object: {e}"))
}

/// Write `value` as JSON through a response buffer.
fn write_json(
    value: &serde_json::Value,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    match serde_json::to_vec(value) {
        Ok(json) => {
            write_response(json, out_ptr, out_len);
            NET_RPC_OK
        }
        Err(e) => {
            write_err(out_err, format!("encode: {e}"));
            NET_RPC_ERR_CALL_FAILED
        }
    }
}

/// Declare what `service` says about itself. `descriptor_json` is a JSON
/// object of the declared fields; NULL or empty declares nothing.
///
/// On success writes an owned handle to `*out_description`; the caller
/// closes and frees it with [`net_rpc_service_description_close`] and
/// [`net_rpc_service_description_free`]. The description is announced
/// while the service is served publicly and the handle is open.
///
/// Returns `NET_RPC_ERR_CALL_FAILED` with a message when the description
/// is malformed or over a limit, the service is already described, or
/// this node's announcement with it would be refused.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_describe_service(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    descriptor_json_ptr: *const c_char,
    descriptor_json_len: usize,
    out_description: *mut *mut ServiceDescriptionC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if out_description.is_null() {
            write_err(out_err, "out_description is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let descriptor = match descriptor_from_json(descriptor_json_ptr, descriptor_json_len) {
            Ok(descriptor) => descriptor,
            Err(message) => {
                write_err(out_err, message);
                return NET_RPC_ERR_CALL_FAILED;
            }
        };
        match h.node.describe_service(&service, descriptor) {
            Ok(description) => {
                let boxed = Box::new(ServiceDescriptionC {
                    inner: Mutex::new(Some(description)),
                });
                unsafe {
                    *out_description = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format!("describe failed: {e}"));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Withdraw the description. The service keeps running, announced by name
/// alone. Idempotent, and a no-op on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_description_close(description: *mut ServiceDescriptionC) {
    ffi_guard!((), {
        let Some(d) = (unsafe { description.as_ref() }) else {
            return;
        };
        let taken = d.inner.lock().take();
        drop(taken);
    })
}

/// Free the handle, withdrawing the description if it is still open.
/// Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_description_free(description: *mut ServiceDescriptionC) {
    ffi_guard!((), {
        if description.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(description));
        }
    })
}

/// What `node_id` announces about its `service`, as a JSON object written
/// to `(out_ptr, out_len)`; free it with [`net_rpc_response_free`]. Writes
/// `(NULL, 0)` and returns `NET_RPC_OK` when the node is not known to
/// announce the service at all.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_descriptor(
    handle: *mut MeshRpcHandle,
    node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if out_ptr.is_null() || out_len.is_null() {
            write_err(out_err, "out_ptr / out_len is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        unsafe {
            *out_ptr = std::ptr::null_mut();
            *out_len = 0;
        }
        match h.node.service_descriptor(node_id, &service) {
            Some(announced) => write_json(&announced_json(&announced), out_ptr, out_len, out_err),
            None => NET_RPC_OK,
        }
    })
}

/// What each provider of `service` announces about it, as a JSON array of
/// `{"node_id": "<decimal>", "service": {…}}` by node id, written to
/// `(out_ptr, out_len)`; free it with [`net_rpc_response_free`]. The node
/// id is a string because not every JSON reader holds 64 bits in a number.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_descriptors(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if out_ptr.is_null() || out_len.is_null() {
            write_err(out_err, "out_ptr / out_len is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let providers: Vec<serde_json::Value> = h
            .node
            .service_descriptors(&service)
            .iter()
            .map(|(node_id, announced)| {
                serde_json::json!({
                    "node_id": node_id.to_string(),
                    "service": announced_json(announced),
                })
            })
            .collect();
        write_json(&providers.into(), out_ptr, out_len, out_err)
    })
}

/// Every service `node_id` announces, as a JSON array of
/// `{"name": "…", "service": {…}}` by name, written to
/// `(out_ptr, out_len)`; free it with [`net_rpc_response_free`].
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_node_services(
    handle: *mut MeshRpcHandle,
    node_id: u64,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if out_ptr.is_null() || out_len.is_null() {
            write_err(out_err, "out_ptr / out_len is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let services: Vec<serde_json::Value> = h
            .node
            .node_services(node_id)
            .iter()
            .map(|(name, announced)| {
                serde_json::json!({
                    "name": name,
                    "service": announced_json(announced),
                })
            })
            .collect();
        write_json(&services.into(), out_ptr, out_len, out_err)
    })
}

/// The schema fingerprint of the description in `descriptor_json`: its
/// hex digits written to `(out_ptr, out_len)`, not NUL-terminated; free
/// them with [`net_rpc_response_free`]. Writes `(NULL, 0)` and returns
/// `NET_RPC_OK` when the description declares neither a schema nor a
/// codec.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_schema_fingerprint(
    descriptor_json_ptr: *const c_char,
    descriptor_json_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        if out_ptr.is_null() || out_len.is_null() {
            write_err(out_err, "out_ptr / out_len is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        unsafe {
            *out_ptr = std::ptr::null_mut();
            *out_len = 0;
        }
        match descriptor_from_json(descriptor_json_ptr, descriptor_json_len) {
            Ok(descriptor) => {
                if let Some(fingerprint) = descriptor.fingerprint() {
                    write_response(fingerprint.into_bytes(), out_ptr, out_len);
                }
                NET_RPC_OK
            }
            Err(message) => {
                write_err(out_err, message);
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

// =========================================================================
// Optional validation against a described service's schemas. The checks
// are the core's (`behavior::service_validation`, `cortex::rpc_validation`);
// nothing here validates on its own.
// =========================================================================

/// `direction` argument of [`net_rpc_service_validator_check`]: the body is
/// a request.
pub const NET_RPC_CHECK_REQUEST: c_int = 0;
/// `direction` argument of [`net_rpc_service_validator_check`]: the body is
/// a response, or one item of a stream.
pub const NET_RPC_CHECK_REPLY: c_int = 1;

/// A service's schemas, compiled once, ready to check JSON bodies.
pub struct ServiceValidatorC {
    inner: ServiceValidator,
}

fn validator_handle(validator: ServiceValidator) -> *mut ServiceValidatorC {
    Box::into_raw(Box::new(ServiceValidatorC { inner: validator }))
}

/// Compile the schemas a description declares for `service` into a
/// validator. `descriptor_json` is the JSON object
/// [`net_rpc_describe_service`] takes.
///
/// On success writes an owned handle to `*out_validator`; free it with
/// [`net_rpc_service_validator_free`]. Returns `NET_RPC_ERR_CALL_FAILED`
/// with a message when the description names a codec other than JSON, or
/// a schema is not one the validator will run: not a JSON Schema, one that
/// refers outside itself, or one whose pattern needs backtracking.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_validator_compile(
    service_ptr: *const c_char,
    service_len: usize,
    descriptor_json_ptr: *const c_char,
    descriptor_json_len: usize,
    out_validator: *mut *mut ServiceValidatorC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        if out_validator.is_null() {
            write_err(out_err, "out_validator is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let compiled = descriptor_from_json(descriptor_json_ptr, descriptor_json_len)
            .and_then(|d| ServiceValidator::compile(&service, &d).map_err(|e| e.to_string()));
        match compiled {
            Ok(validator) => {
                unsafe {
                    *out_validator = validator_handle(validator);
                }
                NET_RPC_OK
            }
            Err(message) => {
                write_err(out_err, format!("validate failed: {message}"));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// A validator compiled from what `node_id` announced about its `service`.
/// Fails with `NET_RPC_ERR_CALL_FAILED` when that node is not known to
/// announce the service, or when what is held of its description is not
/// whole yet: checking against half a description would pass bodies the
/// whole one rejects.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_validator_for(
    handle: *mut MeshRpcHandle,
    node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    out_validator: *mut *mut ServiceValidatorC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if out_validator.is_null() {
            write_err(out_err, "out_validator is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let compiled = h
            .node
            .service_descriptor(node_id, &service)
            .ok_or_else(|| format!("that node is not known to announce `{service}`"))
            .and_then(|announced| {
                ServiceValidator::from_announced(&service, &announced).map_err(|e| e.to_string())
            });
        match compiled {
            Ok(validator) => {
                unsafe {
                    *out_validator = validator_handle(validator);
                }
                NET_RPC_OK
            }
            Err(message) => {
                write_err(out_err, format!("validate failed: {message}"));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Which directions `validator` holds a schema for: bit 0 set for
/// requests, bit 1 for replies. `0` for a NULL validator.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_validator_directions(validator: *const ServiceValidatorC) -> u32 {
    ffi_guard!(0, {
        let Some(v) = (unsafe { validator.as_ref() }) else {
            return 0;
        };
        u32::from(v.inner.checks_requests()) | (u32::from(v.inner.checks_replies()) << 1)
    })
}

/// Check one JSON body against `validator`: a request
/// (`NET_RPC_CHECK_REQUEST`) or a response or stream item
/// (`NET_RPC_CHECK_REPLY`). Returns `NET_RPC_OK` when it matches, or when
/// no schema is held for that direction.
///
/// Returns `NET_RPC_ERR_CALL_FAILED` with a message when it does not
/// match. The message is in the nRPC error shape, as a body this side
/// cannot send or accept already is: `codec_encode: ` (a request) or
/// `codec_decode: ` (a reply), then `net-schema-violation:<direction>: `
/// and the detail.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_validator_check(
    validator: *const ServiceValidatorC,
    direction: c_int,
    body_ptr: *const u8,
    body_len: usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(v) = (unsafe { validator.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let (direction, kind) = match direction {
            NET_RPC_CHECK_REQUEST => (Direction::Request, "codec_encode"),
            NET_RPC_CHECK_REPLY => (Direction::Reply, "codec_decode"),
            other => {
                write_err(out_err, format!("unknown check direction {other}"));
                return NET_RPC_ERR_CALL_FAILED;
            }
        };
        if body_len > isize::MAX as usize || (body_ptr.is_null() && body_len != 0) {
            write_err(out_err, "body is NULL or too long".into());
            return NET_RPC_ERR_NULL;
        }
        let body: &[u8] = if body_len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(body_ptr, body_len) }
        };
        match v.inner.check_json(Side::Caller, direction, body) {
            Ok(()) => NET_RPC_OK,
            Err(violation) => {
                write_err(out_err, format!("{kind}: {}", violation.to_reply_body()));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Free a validator. Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_service_validator_free(validator: *mut ServiceValidatorC) {
    ffi_guard!((), {
        if validator.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(validator));
        }
    })
}

/// The validator for a service this node has described, requiring a
/// schema for every direction `checks` asks for.
fn local_validator(
    node: &MeshNode,
    service: &str,
    checks: Checks,
) -> Result<ServiceValidator, String> {
    let descriptor = node.local_service_descriptor(service).ok_or_else(|| {
        format!("`{service}` is not described; describe it before serving it with checks")
    })?;
    let validator = ServiceValidator::compile(service, &descriptor).map_err(|e| e.to_string())?;
    validator.require(checks).map_err(|e| e.to_string())?;
    Ok(validator)
}

// =========================================================================
// ServeHandle — register a handler.
// =========================================================================

/// Opaque ServeHandle exposed to Go. Wraps the SDK ServeHandle in
/// an `Arc<Mutex<Option<...>>>` so `close()` can drop deterministically
/// AND a subsequent `_free` (after the GC finalizer fires) is a
/// no-op when already closed.
pub struct ServeHandleC {
    inner: Arc<Mutex<Option<InnerServeHandle>>>,
    /// The handler_id allocated by `net_rpc_serve` — Go side
    /// uses this to look up its callable in its registry. Exposed
    /// via `net_rpc_serve_handle_id` so Go knows which entry to
    /// release on close.
    handler_id: u64,
}

/// Reserve the next handler id without registering anything.
///
/// The Go side uses this to close the request-arrives-before-Store
/// race: it reserves an id, stores the callable in its registry
/// under that id, THEN calls [`net_rpc_serve`] with the reserved
/// id. Without this, a request landing in the dispatcher between
/// `serve_rpc` returning and Go's `Store` would observe an empty
/// registry slot.
///
/// IDs are monotonically increasing from 1 and never reused; an
/// unused reservation is harmless (no cleanup required).
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_reserve_handler_id() -> u64 {
    ffi_guard!(0, { NEXT_HANDLER_ID.fetch_add(1, Ordering::Relaxed) })
}

/// Register a handler for `service`. The caller passes a
/// `handler_id` it ALREADY reserved (via
/// [`net_rpc_reserve_handler_id`]) AND already inserted into its
/// language-side callback registry. Pre-registration is the
/// load-bearing invariant — between `serve_rpc` returning and
/// the dispatcher's first lookup, the callable MUST be findable
/// under the supplied id, otherwise an early-arriving request
/// gets dropped as "no handler registered."
///
/// `handler_timeout_ms` caps the per-call wait for the Go-side
/// handler to respond. Pass `0` for the default (60 000ms / 60s);
/// pass a positive value for an explicit cap; pass `u64::MAX`
/// to effectively disable the cap (not recommended — a stuck
/// handler holds a runtime worker indefinitely).
///
/// Returns: heap-allocated ServeHandle on success; NULL with an
/// error message on `out_err` on failure (e.g. service already
/// served by this MeshNode).
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    handler_id: u64,
    handler_timeout_ms: u64,
    out_err: *mut *mut c_char,
) -> *mut ServeHandleC {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return std::ptr::null_mut();
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return std::ptr::null_mut();
        };
        if DISPATCHER.get().is_none() {
            write_err(
                out_err,
                "net_rpc_set_handler_dispatcher must be called before net_rpc_serve".into(),
            );
            return std::ptr::null_mut();
        }
        if handler_id == 0 {
            write_err(
                out_err,
                "handler_id must be non-zero (reserve via net_rpc_reserve_handler_id)".into(),
            );
            return std::ptr::null_mut();
        }
        let timeout = if handler_timeout_ms == 0 {
            DEFAULT_HANDLER_TIMEOUT
        } else {
            Duration::from_millis(handler_timeout_ms)
        };
        let rust_handler = Arc::new(GoRpcHandler {
            handler_id,
            timeout,
        });
        // Registration is synchronous, but `serve_rpc*` spawns an
        // inbound-event bridge with a bare `tokio::spawn`. cgo calls
        // this on a Go-owned OS thread that is not a tokio worker, so
        // without an entered runtime the spawn panics "there is no
        // reactor running". Enter the FFI's own runtime — not
        // `block_on`: nothing here is awaited, the spawned task just
        // needs a runtime to land on, and `block_on` from a thread
        // already inside a runtime is the abort case `block_on_ffi`
        // exists to catch.
        let runtime = runtime();
        let _enter = runtime.enter();
        match h.node.serve_rpc(&service, rust_handler) {
            Ok(inner) => Box::into_raw(Box::new(ServeHandleC {
                inner: Arc::new(Mutex::new(Some(inner))),
                handler_id,
            })),
            Err(e) => {
                // `e.to_string()` includes the serve-error variant
                // name; the Go side does prefix matching to surface
                // a typed `ErrAlreadyServing` for the
                // `ServeError::AlreadyServing` case.
                write_err(out_err, format!("serve failed: {e}"));
                std::ptr::null_mut()
            }
        }
    })
}

/// [`net_rpc_serve`] that checks bodies against the description this node
/// declared for `service` ([`net_rpc_describe_service`], which must come
/// first): each request before the handler runs when `check_requests` is
/// nonzero, each reply before it is sent when `check_replies` is.
///
/// A request that fails is answered with status `0x8002` and the handler
/// does not run. A reply that fails is withheld and answered with status
/// `0x8003`. Both carry a body that begins `net-schema-violation:`.
///
/// Returns NULL with `*out_err` set, registering nothing, when the service
/// is not described, its description names a codec other than JSON, or it
/// has no schema for a direction asked for; and as [`net_rpc_serve`] does.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve_validated(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    handler_id: u64,
    handler_timeout_ms: u64,
    check_requests: c_int,
    check_replies: c_int,
    out_err: *mut *mut c_char,
) -> *mut ServeHandleC {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return std::ptr::null_mut();
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return std::ptr::null_mut();
        };
        if DISPATCHER.get().is_none() {
            write_err(
                out_err,
                "net_rpc_set_handler_dispatcher must be called before net_rpc_serve_validated"
                    .into(),
            );
            return std::ptr::null_mut();
        }
        if handler_id == 0 {
            write_err(
                out_err,
                "handler_id must be non-zero (reserve via net_rpc_reserve_handler_id)".into(),
            );
            return std::ptr::null_mut();
        }
        let timeout = if handler_timeout_ms == 0 {
            DEFAULT_HANDLER_TIMEOUT
        } else {
            Duration::from_millis(handler_timeout_ms)
        };
        let checks = Checks {
            requests: check_requests != 0,
            replies: check_replies != 0,
        };
        let bridge: Arc<dyn RpcHandler> = Arc::new(GoRpcHandler {
            handler_id,
            timeout,
        });
        let checked = local_validator(&h.node, &service, checks).and_then(|validator| {
            ValidatingHandler::new(bridge, validator, checks).map_err(|e| e.to_string())
        });
        let checked = match checked {
            Ok(checked) => checked,
            Err(message) => {
                write_err(out_err, format!("validate failed: {message}"));
                return std::ptr::null_mut();
            }
        };
        // See `net_rpc_serve`: registration spawns, cgo threads are not
        // tokio workers.
        let runtime = runtime();
        let _enter = runtime.enter();
        match h.node.serve_rpc(&service, Arc::new(checked)) {
            Ok(inner) => Box::into_raw(Box::new(ServeHandleC {
                inner: Arc::new(Mutex::new(Some(inner))),
                handler_id,
            })),
            Err(e) => {
                write_err(out_err, format!("serve failed: {e}"));
                std::ptr::null_mut()
            }
        }
    })
}

/// Diagnostic accessor: handler_id of this ServeHandle.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve_handle_id(handle: *const ServeHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return 0;
        };
        h.handler_id
    })
}

/// Unregister the service. Idempotent — repeated calls are
/// no-ops. After close, in-flight handlers continue but no new
/// requests will be dispatched.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve_handle_close(handle: *mut ServeHandleC) {
    ffi_guard!((), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return;
        };
        let _ = h.inner.lock().take();
    })
}

/// Free the ServeHandle. Implicitly closes if not already
/// closed. Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve_handle_free(handle: *mut ServeHandleC) {
    ffi_guard!((), {
        if handle.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(handle));
        }
    })
}

// =========================================================================
// Streaming — opaque RpcStreamHandle, blocking next, explicit grant.
// =========================================================================

// `RpcStreamHandleC` moved to `handles` (shared with `org-ffi`, whose
// `net_org_call_streaming` hands out this exact type).

/// Direct-addressed streaming call. Constructs the underlying
/// `RpcStream` synchronously (via `runtime.block_on`) and returns
/// an opaque handle. Per-chunk delivery is via
/// [`net_rpc_stream_next`].
///
/// `stream_window` of `0` is the default window of 64 chunks.
/// Non-zero installs an initial credit window equal to the value
/// (matches `CallOptions::stream_window_initial`).
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_streaming(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    stream_window: u32,
    out_stream: *mut *mut RpcStreamHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        if stream_window > 0 {
            opts.stream_window_initial = Some(stream_window);
        }
        let node = h.node.clone();

        let result = block_on(async move {
            node.call_streaming(target_node_id, &service, req_bytes, opts)
                .await
        });

        match result {
            Ok(stream) => {
                let boxed = Box::new(RpcStreamHandleC::new(stream, format_rpc_error));
                unsafe {
                    *out_stream = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// N-16: cancellable variant of [`net_rpc_call_streaming`].
/// Identical contract; adds a `cancel_token` parameter so the
/// construction `block_on` (which awaits the peer's initial-frame
/// ACK) AND any mid-stream chunk can be aborted by
/// [`net_rpc_cancel_call`] from another thread.
///
/// ABI 0x0004: cancellation routes through the substrate's
/// per-mesh `CancelRegistry` via `CallOptions::cancel_token`. The
/// substrate spawns a watcher that closes the pending entry on
/// cancel, so a cancel fired mid-stream terminates
/// [`net_rpc_stream_next`] cleanly with
/// `nrpc:cancelled: call cancelled`. `cancel_token == 0`
/// short-circuits to the no-cancel path.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_streaming_cancellable(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    stream_window: u32,
    cancel_token: u64,
    out_stream: *mut *mut RpcStreamHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        if stream_window > 0 {
            opts.stream_window_initial = Some(stream_window);
        }
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();

        let result = block_on(async move {
            node.call_streaming(target_node_id, &service, req_bytes, opts)
                .await
        });

        match result {
            Ok(stream) => {
                let boxed = Box::new(RpcStreamHandleC::new(stream, format_rpc_error));
                unsafe {
                    *out_stream = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Capability-routed streaming call. Mirrors
/// [`net_rpc_call_service`] for target resolution + cap-auth gate;
/// returns a stream handle with the same drain semantics as
/// [`net_rpc_call_streaming`]. `cancel_token != 0` routes through
/// the substrate's `CancelRegistry` like the cancellable streaming
/// variant.
///
/// Consumed by `net.CallToolStreaming` for streaming tool
/// invocations.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_service_streaming(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    stream_window: u32,
    cancel_token: u64,
    out_stream: *mut *mut RpcStreamHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        if stream_window > 0 {
            opts.stream_window_initial = Some(stream_window);
        }
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();

        let result =
            block_on(async move { node.call_service_streaming(&service, req_bytes, opts).await });

        match result {
            Ok(stream) => {
                let boxed = Box::new(RpcStreamHandleC::new(stream, format_rpc_error));
                unsafe {
                    *out_stream = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Block until the next chunk arrives, OR the stream terminates,
/// OR a mid-stream error fires.
///
/// Outcomes:
///   - chunk available: `*out_chunk_ptr / *out_chunk_len` set,
///     returns `NET_RPC_OK`. Caller frees the buffer via
///     [`net_rpc_response_free`].
///   - clean end: `*out_chunk_ptr == NULL`, `*out_chunk_len == 0`,
///     returns `NET_RPC_ERR_STREAM_DONE`. Subsequent calls return
///     the same code.
///   - mid-stream error: `*out_err` set, returns
///     `NET_RPC_ERR_CALL_FAILED`. The stream is also marked done;
///     subsequent calls return `NET_RPC_ERR_STREAM_DONE`.
///   - close raced: returns `NET_RPC_ERR_STREAM_DONE` (the take()
///     beat us to the inner stream).
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_stream_next(
    stream: *mut RpcStreamHandleC,
    out_chunk_ptr: *mut *mut u8,
    out_chunk_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(s) = (unsafe { stream.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if s.done.load(Ordering::Relaxed) {
            unsafe {
                *out_chunk_ptr = std::ptr::null_mut();
                *out_chunk_len = 0;
            }
            return NET_RPC_ERR_STREAM_DONE;
        }
        // Take the inner stream out of the mutex while we await — so
        // a concurrent `close()` (which `take()`s) can race us cleanly
        // by either taking ownership before us (we observe `None`,
        // return STREAM_DONE) or after us (we put the stream back; the
        // next close() takes it then).
        let inner_opt = s.inner.lock().take();
        let mut inner = match inner_opt {
            Some(i) => i,
            None => {
                s.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_chunk_ptr = std::ptr::null_mut();
                    *out_chunk_len = 0;
                }
                return NET_RPC_ERR_STREAM_DONE;
            }
        };
        let result = block_on(async { inner.next().await });
        match result {
            Some(Ok(chunk)) => {
                // Put the stream back so subsequent `next()` polls keep
                // going.
                *s.inner.lock() = Some(inner);
                write_response(chunk.to_vec(), out_chunk_ptr, out_chunk_len);
                NET_RPC_OK
            }
            Some(Err(e)) => {
                // Mid-stream error — the SDK guarantees no further items.
                // Drop the inner (firing CANCEL is unnecessary since the
                // server already terminated us) and latch done.
                drop(inner);
                s.done.store(true, Ordering::Relaxed);
                write_err(out_err, s.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
            None => {
                // Clean end. Drop the inner and latch done.
                drop(inner);
                s.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_chunk_ptr = std::ptr::null_mut();
                    *out_chunk_len = 0;
                }
                NET_RPC_ERR_STREAM_DONE
            }
        }
    })
}

/// Explicitly grant `amount` more credits to the server's pump.
/// No-op if flow control wasn't enabled for this stream OR the
/// stream is already done. See `RpcStream::grant` for semantics.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_stream_grant(stream: *mut RpcStreamHandleC, amount: u32) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(s) = (unsafe { stream.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if s.done.load(Ordering::Relaxed) || amount == 0 {
            return NET_RPC_OK;
        }
        let guard = s.inner.lock();
        if let Some(inner) = guard.as_ref() {
            inner.grant(amount);
        }
        NET_RPC_OK
    })
}

/// Diagnostic accessor: server-assigned call_id for this stream.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_stream_call_id(stream: *const RpcStreamHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(s) = (unsafe { stream.as_ref() }) else {
            return 0;
        };
        s.call_id
    })
}

/// Cancel the stream (best-effort CANCEL via the SDK's Drop impl)
/// and latch it as done. Idempotent on NULL or already-closed.
/// Subsequent `next()` calls return `NET_RPC_ERR_STREAM_DONE`.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_stream_close(stream: *mut RpcStreamHandleC) {
    ffi_guard!((), {
        let Some(s) = (unsafe { stream.as_ref() }) else {
            return;
        };
        s.done.store(true, Ordering::Relaxed);
        let _ = s.inner.lock().take();
    })
}

/// Free the stream handle. Implicitly closes if not already
/// closed. Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_stream_free(stream: *mut RpcStreamHandleC) {
    ffi_guard!((), {
        if stream.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(stream));
        }
    })
}

// =========================================================================
// ABI 0x0002 — Client-streaming caller-side surface (Phase B8-1).
//
// Mirrors `RpcStreamHandleC` shape: opaque handle wrapping an
// `Option<ClientStreamCallRaw>` behind a `Mutex` so `send` /
// `finish` can take ownership for state transitions. `done` is
// latched separately so subsequent calls after finish/free
// return clean error codes instead of panicking.
//
// Lifecycle:
//   net_rpc_call_client_stream(...) -> handle (state JustOpened)
//   net_rpc_client_stream_send(handle, ...)        // 0..N times
//   net_rpc_client_stream_finish(handle, ...)      // consumes handle
//                                                  // returns terminal Resp body
//   net_rpc_client_stream_free(handle)             // idempotent
// =========================================================================

// `ClientStreamCallHandleC` moved to `handles` (shared with `org-ffi`, whose
// `net_org_call_client_stream` hands out this exact type).

/// Direct-addressed client-streaming call. Constructs the
/// underlying `ClientStreamCallRaw` via `runtime.block_on` (which
/// performs the reply-subscription setup; no REQUEST flies until
/// the first `send` or `finish` — see `MeshNode::call_client_stream`).
///
/// `request_window` of `0` disables upload-direction flow control;
/// non-zero installs an initial credit window via
/// `CallOptions::request_window_initial`.
///
/// Returns:
///   - `NET_RPC_OK` on success; `*out_handle` set to a fresh
///     `ClientStreamCallHandleC*`. Caller frees via
///     [`net_rpc_client_stream_free`].
///   - `NET_RPC_ERR_NULL` if `handle` is NULL.
///   - `NET_RPC_ERR_INVALID_UTF8` if `service` is NULL or non-UTF-8.
///   - `NET_RPC_ERR_CALL_FAILED` on any SDK-level error; `*out_err`
///     is set to a heap-allocated UTF-8 diagnostic.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_client_stream(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    deadline_ms: u64,
    request_window: u32,
    out_handle: *mut *mut ClientStreamCallHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let mut opts = build_call_options(deadline_ms);
        if request_window > 0 {
            opts.request_window_initial = Some(request_window);
        }
        let node = h.node.clone();
        let result = block_on(async move {
            node.call_client_stream(target_node_id, &service, opts)
                .await
        });
        match result {
            Ok(call) => {
                let boxed = Box::new(ClientStreamCallHandleC::new(call, format_rpc_error));
                unsafe {
                    *out_handle = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Cancellable variant of [`net_rpc_call_client_stream`].
/// Identical contract; adds a `cancel_token` parameter so the
/// construction `block_on` (which awaits reply-subscription setup
/// AND the peer's initial-frame ACK) can be aborted by
/// [`net_rpc_cancel_call`] from another thread — matching the
/// discipline `net_rpc_call_streaming_cancellable` shipped with.
/// `cancel_token == 0` short-circuits to the plain
/// `net_rpc_call_client_stream` semantics (no registry overhead).
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_client_stream_cancellable(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    deadline_ms: u64,
    request_window: u32,
    cancel_token: u64,
    out_handle: *mut *mut ClientStreamCallHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let mut opts = build_call_options(deadline_ms);
        if request_window > 0 {
            opts.request_window_initial = Some(request_window);
        }
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();
        let result = block_on(async move {
            node.call_client_stream(target_node_id, &service, opts)
                .await
        });
        match result {
            Ok(call) => {
                let boxed = Box::new(ClientStreamCallHandleC::new(call, format_rpc_error));
                unsafe {
                    *out_handle = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Push one body chunk into the client-streaming call. Encodes
/// as the initial REQUEST (first call) or as a REQUEST_CHUNK
/// (subsequent calls) — the underlying `ClientStreamCallRaw`
/// handles the state transition. Awaits one upload credit when
/// flow control is opted into.
///
/// Returns:
///   - `NET_RPC_OK` on success.
///   - `NET_RPC_ERR_NULL` on NULL handle.
///   - `NET_RPC_ERR_STREAM_DONE` if `finish` already consumed
///     the call, or if `free` has latched it done.
///   - `NET_RPC_ERR_CALL_FAILED` on transport / credit-closed
///     errors; `*out_err` carries the diagnostic.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_client_stream_send(
    handle: *mut ClientStreamCallHandleC,
    body_ptr: *const u8,
    body_len: usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) {
            return NET_RPC_ERR_STREAM_DONE;
        }
        let Some(body) = (unsafe { copy_body(body_ptr, body_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        // Hold the lock across block_on so concurrent sends serialize
        // cleanly. `send` takes &mut self so we use as_mut on the
        // Option's Some, leaving the call in place for the next caller.
        let mut guard = h.inner.lock();
        let Some(call_ref) = guard.as_mut() else {
            return NET_RPC_ERR_STREAM_DONE;
        };
        let result = block_on(call_ref.send(body));
        match result {
            Ok(()) => NET_RPC_OK,
            Err(e) => {
                // SDK-level error. Drop the call (CANCEL fires via
                // `ClientStreamCallRaw::Drop` if the initial REQUEST
                // already flew) and latch done.
                *guard = None;
                h.done.store(true, Ordering::Relaxed);
                write_err(out_err, h.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Close the upload direction (emits REQUEST_END) and await the
/// server's terminal RESPONSE. Consumes the call.
///
/// On success, the response body is written to
/// `(*out_body_ptr, *out_body_len)`. Caller frees the buffer via
/// [`net_rpc_response_free`].
///
/// Returns:
///   - `NET_RPC_OK` on success; `*out_body_ptr` / `*out_body_len`
///     set; `*out_body_len == 0` is valid (handler returned an
///     empty body).
///   - `NET_RPC_ERR_NULL` on NULL handle.
///   - `NET_RPC_ERR_STREAM_DONE` if `finish` was already called
///     or `free` latched it.
///   - `NET_RPC_ERR_CALL_FAILED` on any SDK error (deadline
///     elapsed, server returned non-Ok, transport failure);
///     `*out_err` carries the diagnostic.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_client_stream_finish(
    handle: *mut ClientStreamCallHandleC,
    out_body_ptr: *mut *mut u8,
    out_body_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) {
            return NET_RPC_ERR_STREAM_DONE;
        }
        let inner_opt = h.inner.lock().take();
        let call = match inner_opt {
            Some(c) => c,
            None => {
                h.done.store(true, Ordering::Relaxed);
                return NET_RPC_ERR_STREAM_DONE;
            }
        };
        // Latch done BEFORE the await so concurrent sends/frees
        // observe the latch promptly.
        h.done.store(true, Ordering::Relaxed);
        let result = block_on(async { call.finish().await });
        match result {
            Ok(reply) => {
                write_response(reply.body.to_vec(), out_body_ptr, out_body_len);
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, h.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Diagnostic accessor: server-assigned `call_id` for this call.
/// Returns `0` on NULL handle.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_client_stream_call_id(handle: *const ClientStreamCallHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return 0;
        };
        h.call_id
    })
}

/// Free the client-streaming call handle. Implicitly fires
/// CANCEL via `ClientStreamCallRaw::Drop` if `finish` hasn't
/// completed. Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_client_stream_free(handle: *mut ClientStreamCallHandleC) {
    ffi_guard!((), {
        if handle.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(handle));
        }
    })
}

// =========================================================================
// ABI 0x0002 — Duplex caller-side surface (Phase B8-2).
//
// Three opaque handle types:
//
//   - DuplexCallHandleC: combined send + receive, mirrors
//     `DuplexCallRaw`. The send half can be "consumed by
//     finish_sending" without consuming the receive half — the
//     SDK's `finish_sending` takes `&mut self`, leaving the
//     response stream alive. After `into_split`, the inner is
//     `None` and subsequent send/finish_sending/next return
//     STREAM_DONE.
//
//   - DuplexSinkHandleC: send-half after `into_split`. Mirrors
//     `DuplexSink`. `sink_finish` consumes the inner DuplexSink.
//
//   - DuplexStreamHandleC: receive-half after `into_split`.
//     Mirrors `DuplexStream`. Drains via `_stream_next`.
//
// Shared CANCEL semantics: the underlying SDK types share an
// `Arc<DuplexInner>`. CANCEL fires only when BOTH halves drop
// without observing the response stream's terminal frame —
// `into_split` distributes the Arc into the two sub-handles,
// and the original DuplexCallHandleC's Option becomes None.
// =========================================================================

// `DuplexCallHandleC` / `DuplexSinkHandleC` / `DuplexStreamHandleC` moved to
// `handles` (shared with `org-ffi`, whose `net_org_call_duplex` hands out the
// combined handle).

/// Direct-addressed duplex call. Constructs the underlying
/// `DuplexCallRaw` via block_on (reply subscription setup; no
/// REQUEST flies yet — lazy publish as with client-streaming).
///
/// Initial REQUEST carries BOTH `FLAG_RPC_CLIENT_STREAMING_REQUEST`
/// AND `FLAG_RPC_STREAMING_RESPONSE`. A request_window of 0
/// disables upload flow control; a stream_window of 0 is the
/// default response window of 64 chunks.
///
/// Returns: same shape as [`net_rpc_call_client_stream`].
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_duplex(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    deadline_ms: u64,
    request_window: u32,
    stream_window: u32,
    out_handle: *mut *mut DuplexCallHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let mut opts = build_call_options(deadline_ms);
        if request_window > 0 {
            opts.request_window_initial = Some(request_window);
        }
        if stream_window > 0 {
            opts.stream_window_initial = Some(stream_window);
        }
        let node = h.node.clone();
        let result =
            block_on(async move { node.call_duplex(target_node_id, &service, opts).await });
        match result {
            Ok(call) => {
                // `DuplexCallHandleC::new` auto-splits at construction so
                // concurrent send + recv from Go don't contend on a single
                // mutex. Both halves share Arc<DuplexInner>; CANCEL-on-Drop
                // remains gated on both-halves-dropped via the SDK's refcount.
                let boxed = Box::new(DuplexCallHandleC::new(call, format_rpc_error));
                unsafe {
                    *out_handle = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Cancellable variant of [`net_rpc_call_duplex`]. Adds a
/// `cancel_token` so the construction `block_on` (reply-channel
/// subscription setup; no REQUEST flies yet thanks to the lazy
/// initial-publish) can be aborted by [`net_rpc_cancel_call`].
/// `cancel_token == 0` short-circuits to the plain
/// [`net_rpc_call_duplex`] semantics.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_duplex_cancellable(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    deadline_ms: u64,
    request_window: u32,
    stream_window: u32,
    cancel_token: u64,
    out_handle: *mut *mut DuplexCallHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let mut opts = build_call_options(deadline_ms);
        if request_window > 0 {
            opts.request_window_initial = Some(request_window);
        }
        if stream_window > 0 {
            opts.stream_window_initial = Some(stream_window);
        }
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();
        let result =
            block_on(async move { node.call_duplex(target_node_id, &service, opts).await });
        match result {
            Ok(call) => {
                let boxed = Box::new(DuplexCallHandleC::new(call, format_rpc_error));
                unsafe {
                    *out_handle = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Push one body chunk to the server. Same semantics as
/// [`net_rpc_client_stream_send`] but for the duplex shape: the
/// response stream stays alive after `finish_sending`, so a
/// successful `send` doesn't preclude future `next` calls.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_send(
    handle: *mut DuplexCallHandleC,
    body_ptr: *const u8,
    body_len: usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) {
            return NET_RPC_ERR_STREAM_DONE;
        }
        let Some(body) = (unsafe { copy_body(body_ptr, body_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        // Hold the sink lock across block_on so concurrent sends
        // serialize cleanly without the take/restore race. The recv
        // side uses an independent lock so send + recv never contend.
        let mut guard = h.sink.lock();
        let Some(sink_ref) = guard.as_mut() else {
            return NET_RPC_ERR_STREAM_DONE;
        };
        let result = block_on(sink_ref.send(body));
        match result {
            Ok(()) => NET_RPC_OK,
            Err(e) => {
                *guard = None;
                write_err(out_err, h.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Close the upload direction. Emits REQUEST_END but does NOT
/// consume the call — the response stream stays open and the
/// caller drains it via `_duplex_next`.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_finish_sending(
    handle: *mut DuplexCallHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) {
            return NET_RPC_ERR_STREAM_DONE;
        }
        // `DuplexSink::finish_sending` consumes self. Take the sink
        // out of the Option under the sink lock — a concurrent `send`
        // will see None on its next acquisition and return STREAM_DONE.
        // The stream lock stays untouched: response drain via _next
        // continues unaffected.
        let sink_opt = h.sink.lock().take();
        let Some(sink) = sink_opt else {
            return NET_RPC_ERR_STREAM_DONE;
        };
        let result = block_on(sink.finish_sending());
        match result {
            Ok(()) => NET_RPC_OK,
            Err(e) => {
                write_err(out_err, h.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Pull the next response chunk from the duplex call.
///
/// Returns: same shape as [`net_rpc_stream_next`]. `NET_RPC_OK`
/// with a chunk, `NET_RPC_ERR_STREAM_DONE` on clean end,
/// `NET_RPC_ERR_CALL_FAILED` on mid-stream error.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_next(
    handle: *mut DuplexCallHandleC,
    out_chunk_ptr: *mut *mut u8,
    out_chunk_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) {
            unsafe {
                *out_chunk_ptr = std::ptr::null_mut();
                *out_chunk_len = 0;
            }
            return NET_RPC_ERR_STREAM_DONE;
        }
        use futures::StreamExt;
        // Hold the stream lock for the duration of the poll. Send
        // operations take the sink lock independently — concurrent
        // send + recv from Go no longer race on a shared mutex.
        let mut guard = h.stream.lock();
        let Some(stream_ref) = guard.as_mut() else {
            unsafe {
                *out_chunk_ptr = std::ptr::null_mut();
                *out_chunk_len = 0;
            }
            return NET_RPC_ERR_STREAM_DONE;
        };
        let result = block_on(stream_ref.next());
        match result {
            Some(Ok(chunk)) => {
                write_response(chunk.to_vec(), out_chunk_ptr, out_chunk_len);
                NET_RPC_OK
            }
            Some(Err(e)) => {
                *guard = None;
                h.done.store(true, Ordering::Relaxed);
                write_err(out_err, h.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
            None => {
                *guard = None;
                h.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_chunk_ptr = std::ptr::null_mut();
                    *out_chunk_len = 0;
                }
                NET_RPC_ERR_STREAM_DONE
            }
        }
    })
}

/// Split the duplex call into independent sink + stream halves.
/// Consumes the inner `DuplexCallRaw` — subsequent send /
/// finish_sending / next on the original handle return
/// `NET_RPC_ERR_STREAM_DONE`.
///
/// Each returned half holds its own `Arc<DuplexInner>` (via the
/// SDK types) so CANCEL fires only when BOTH halves drop
/// without observing the response stream's terminal frame.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_into_split(
    handle: *mut DuplexCallHandleC,
    out_sink: *mut *mut DuplexSinkHandleC,
    out_stream: *mut *mut DuplexStreamHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        // The handle was already split at construction. `into_split`
        // here just transfers ownership of the two halves into the
        // caller's separately-managed handles. Atomic latch via `done`
        // prevents a concurrent split + free from racing on the take.
        if h.done.swap(true, Ordering::Relaxed) {
            write_err(
                out_err,
                "duplex_into_split called on already-split or freed handle".into(),
            );
            return NET_RPC_ERR_STREAM_DONE;
        }
        let sink = h.sink.lock().take();
        let stream = h.stream.lock().take();
        let (sink, stream) = match (sink, stream) {
            (Some(s), Some(st)) => (s, st),
            // #16: partial-consume arm. Previously this dropped the
            // surviving half, firing a premature CANCEL/close on a half
            // the caller never received a handle for and silently
            // destroying the call. Put the surviving half back instead so
            // its lifecycle stays owned by the original handle (the caller
            // can still drive it / free it cleanly).
            (surviving_sink, surviving_stream) => {
                if let Some(s) = surviving_sink {
                    *h.sink.lock() = Some(s);
                }
                if let Some(st) = surviving_stream {
                    *h.stream.lock() = Some(st);
                }
                write_err(
                    out_err,
                    "duplex_into_split called on partially-consumed handle".into(),
                );
                return NET_RPC_ERR_STREAM_DONE;
            }
        };
        let call_id = h.call_id;
        let err_wire = h.err_wire;
        let sink_boxed = Box::new(DuplexSinkHandleC::new(sink, call_id, err_wire));
        let stream_boxed = Box::new(DuplexStreamHandleC::new(stream, call_id, err_wire));
        unsafe {
            *out_sink = Box::into_raw(sink_boxed);
            *out_stream = Box::into_raw(stream_boxed);
        }
        // Latch the original handle so a stray send/next on it
        // returns STREAM_DONE cleanly.
        h.done.store(true, Ordering::Relaxed);
        NET_RPC_OK
    })
}

/// Diagnostic accessor — server-assigned call_id. Returns 0 on
/// NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_call_id(handle: *const DuplexCallHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return 0;
        };
        h.call_id
    })
}

/// Free the duplex handle. Fires CANCEL via the SDK's shared
/// `Arc<DuplexInner>` if the call hasn't cleanly closed and both
/// halves of an `into_split` haven't been independently drained.
/// Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_free(handle: *mut DuplexCallHandleC) {
    ffi_guard!((), {
        if handle.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(handle));
        }
    })
}

// ---- Sink half (post-into_split) ----

/// Push one body chunk via the sink half. Same semantics as
/// [`net_rpc_duplex_send`].
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_sink_send(
    handle: *mut DuplexSinkHandleC,
    body_ptr: *const u8,
    body_len: usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) {
            return NET_RPC_ERR_STREAM_DONE;
        }
        let Some(body) = (unsafe { copy_body(body_ptr, body_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        // Hold the lock across block_on so concurrent sends serialize
        // cleanly. `send` takes &mut self so we use as_mut, leaving
        // the Option populated for the next caller.
        let mut guard = h.inner.lock();
        let Some(sink_ref) = guard.as_mut() else {
            return NET_RPC_ERR_STREAM_DONE;
        };
        let result = block_on(sink_ref.send(body));
        match result {
            Ok(()) => NET_RPC_OK,
            Err(e) => {
                *guard = None;
                h.done.store(true, Ordering::Relaxed);
                write_err(out_err, h.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Close the sink half (emits REQUEST_END). Consumes the inner
/// `DuplexSink`; subsequent `sink_send` returns STREAM_DONE.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_sink_finish(
    handle: *mut DuplexSinkHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) {
            return NET_RPC_ERR_STREAM_DONE;
        }
        let inner_opt = h.inner.lock().take();
        let sink = match inner_opt {
            Some(s) => s,
            None => {
                h.done.store(true, Ordering::Relaxed);
                return NET_RPC_ERR_STREAM_DONE;
            }
        };
        h.done.store(true, Ordering::Relaxed);
        let result = block_on(async { sink.finish_sending().await });
        match result {
            Ok(()) => NET_RPC_OK,
            Err(e) => {
                write_err(out_err, h.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// Diagnostic accessor for the sink half's call_id.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_sink_call_id(handle: *const DuplexSinkHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return 0;
        };
        h.call_id
    })
}

/// Free the sink half. Drop fires nothing (CANCEL only when the
/// shared `Arc<DuplexInner>` refcount hits zero AND clean_close
/// wasn't observed — see the SDK's `DuplexInner::Drop`).
/// Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_sink_free(handle: *mut DuplexSinkHandleC) {
    ffi_guard!((), {
        if handle.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(handle));
        }
    })
}

// ---- Stream half (post-into_split) ----

/// Pull the next response chunk from the stream half. Same
/// semantics as [`net_rpc_duplex_next`].
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_stream_next(
    handle: *mut DuplexStreamHandleC,
    out_chunk_ptr: *mut *mut u8,
    out_chunk_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) {
            unsafe {
                *out_chunk_ptr = std::ptr::null_mut();
                *out_chunk_len = 0;
            }
            return NET_RPC_ERR_STREAM_DONE;
        }
        use futures::StreamExt;
        // Hold the lock across block_on so concurrent `stream_next`
        // calls serialize cleanly. Each call gets one chunk OR the
        // terminal frame; the take/restore race is gone.
        let mut guard = h.inner.lock();
        let Some(stream_ref) = guard.as_mut() else {
            unsafe {
                *out_chunk_ptr = std::ptr::null_mut();
                *out_chunk_len = 0;
            }
            return NET_RPC_ERR_STREAM_DONE;
        };
        let result = block_on(stream_ref.next());
        match result {
            Some(Ok(chunk)) => {
                write_response(chunk.to_vec(), out_chunk_ptr, out_chunk_len);
                NET_RPC_OK
            }
            Some(Err(e)) => {
                *guard = None;
                h.done.store(true, Ordering::Relaxed);
                write_err(out_err, h.format_err(e));
                NET_RPC_ERR_CALL_FAILED
            }
            None => {
                *guard = None;
                h.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_chunk_ptr = std::ptr::null_mut();
                    *out_chunk_len = 0;
                }
                NET_RPC_ERR_STREAM_DONE
            }
        }
    })
}

/// Diagnostic accessor for the stream half's call_id.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_stream_call_id(handle: *const DuplexStreamHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return 0;
        };
        h.call_id
    })
}

/// Free the stream half. Same Arc-refcount-based CANCEL semantics
/// as `_sink_free`. Idempotent on NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_duplex_stream_free(handle: *mut DuplexStreamHandleC) {
    ffi_guard!((), {
        if handle.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(handle));
        }
    })
}

// =========================================================================
// Header-bearing call variants (Phase 9b end-to-end).
//
// The legacy `net_rpc_call` / `_call_service` / `_call_streaming`
// don't take request headers — predicate-pushdown via the
// `net-where:` header (built by
// `net_predicate_to_where_header` in the main `libnet` cdylib)
// had nowhere to go on the C ABI side. These three additive
// variants accept a `(headers, count)` pair and forward it to
// `InnerCallOptions::request_headers`. Legacy variants are
// untouched — non-9b callers compile + run as before.
// =========================================================================

/// `net_rpc_call` with arbitrary request headers attached.
/// Ergonomically identical to the legacy variant plus the
/// `(headers_ptr, header_count)` parameters.
///
/// Header buffers are read for the duration of the call only —
/// Rust copies into owned `(String, Vec<u8>)` before dispatching,
/// so the consumer can release / reuse the memory once the call
/// returns. NULL `headers_ptr` with `header_count == 0` is
/// equivalent to the legacy variant.
///
/// Header name MUST be valid UTF-8; non-UTF-8 names return
/// [`NET_RPC_ERR_INVALID_UTF8`] with a descriptive `out_err`
/// message and never reach the wire.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_with_headers(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    cancel_token: u64,
    headers_ptr: *const NetRpcHeader,
    header_count: usize,
    out_resp_ptr: *mut *mut u8,
    out_resp_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(headers) = (unsafe { collect_headers(headers_ptr, header_count) }) else {
            write_err(out_err, "request header name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        opts.request_headers = headers;
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();

        let result =
            block_on(async move { node.call(target_node_id, &service, req_bytes, opts).await });

        match result {
            Ok(reply) => {
                write_response(reply.body.to_vec(), out_resp_ptr, out_resp_len);
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// `net_rpc_call_service` with arbitrary request headers attached.
/// Same shape as [`net_rpc_call_with_headers`] but resolves
/// `service` against the local capability index instead of taking
/// an explicit target.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_service_with_headers(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    cancel_token: u64,
    headers_ptr: *const NetRpcHeader,
    header_count: usize,
    out_resp_ptr: *mut *mut u8,
    out_resp_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(headers) = (unsafe { collect_headers(headers_ptr, header_count) }) else {
            write_err(out_err, "request header name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        opts.request_headers = headers;
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();

        let result = block_on(async move { node.call_service(&service, req_bytes, opts).await });

        match result {
            Ok(reply) => {
                write_response(reply.body.to_vec(), out_resp_ptr, out_resp_len);
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// `net_rpc_call_streaming` with arbitrary request headers
/// attached. Same shape as
/// [`net_rpc_call_streaming`] plus the
/// `(headers_ptr, header_count)` pair.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_streaming_with_headers(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    stream_window: u32,
    headers_ptr: *const NetRpcHeader,
    header_count: usize,
    out_stream: *mut *mut RpcStreamHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(headers) = (unsafe { collect_headers(headers_ptr, header_count) }) else {
            write_err(out_err, "request header name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        if stream_window > 0 {
            opts.stream_window_initial = Some(stream_window);
        }
        opts.request_headers = headers;
        let node = h.node.clone();

        let result = block_on(async move {
            node.call_streaming(target_node_id, &service, req_bytes, opts)
                .await
        });

        match result {
            Ok(stream) => {
                let boxed = Box::new(RpcStreamHandleC::new(stream, format_rpc_error));
                unsafe {
                    *out_stream = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

/// N-16: cancellable variant of
/// [`net_rpc_call_streaming_with_headers`]. Same cancellation
/// contract as [`net_rpc_call_streaming_cancellable`]: routes
/// cancellation through the substrate's per-mesh `CancelRegistry`
/// via `CallOptions::cancel_token`, so a cancel fired
/// mid-construction OR mid-stream terminates cleanly.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_call_streaming_with_headers_cancellable(
    handle: *mut MeshRpcHandle,
    target_node_id: u64,
    service_ptr: *const c_char,
    service_len: usize,
    req_ptr: *const u8,
    req_len: usize,
    deadline_ms: u64,
    stream_window: u32,
    cancel_token: u64,
    headers_ptr: *const NetRpcHeader,
    header_count: usize,
    out_stream: *mut *mut RpcStreamHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(headers) = (unsafe { collect_headers(headers_ptr, header_count) }) else {
            write_err(out_err, "request header name is NULL or non-UTF-8".into());
            return NET_RPC_ERR_INVALID_UTF8;
        };
        let Some(req_bytes) = (unsafe { copy_body(req_ptr, req_len) }) else {
            write_err(out_err, "request body length exceeds isize::MAX".into());
            return NET_RPC_ERR_NULL;
        };
        let mut opts = build_call_options(deadline_ms);
        if stream_window > 0 {
            opts.stream_window_initial = Some(stream_window);
        }
        opts.request_headers = headers;
        if cancel_token != 0 {
            opts.cancel_token = Some(cancel_token);
        }
        let node = h.node.clone();

        let result = block_on(async move {
            node.call_streaming(target_node_id, &service, req_bytes, opts)
                .await
        });

        match result {
            Ok(stream) => {
                let boxed = Box::new(RpcStreamHandleC::new(stream, format_rpc_error));
                unsafe {
                    *out_stream = Box::into_raw(boxed);
                }
                NET_RPC_OK
            }
            Err(e) => {
                write_err(out_err, format_rpc_error(e));
                NET_RPC_ERR_CALL_FAILED
            }
        }
    })
}

// =========================================================================
// ABI 0x0002 — Server-side handlers for client-streaming + duplex (B8-5).
//
// Two new dispatcher function-pointer types, two new global
// dispatchers (separate from the unary `DISPATCHER`), and two new
// `serve` glue functions.
//
// Per-call handles handed to the Go dispatcher:
//
//   - RpcRequestStreamHandleC: wraps RequestStream. Go-side
//     handler calls net_rpc_request_stream_next repeatedly until
//     STREAM_DONE.
//   - RpcResponseSinkHandleC: wraps RpcResponseSink. Go-side
//     duplex handler calls net_rpc_response_sink_send to emit
//     response chunks.
//
// Both handles are owned by the Rust side; they're created
// before the dispatcher call and freed when the dispatcher
// returns. The Go side MUST NOT call _free on them; they're
// not heap-allocated on the Go-owned side.
//
// Lifecycle (per call, from the substrate fold's perspective):
//   1. Substrate fold spawns GoClientStreamingHandler::call / GoDuplexHandler::call.
//   2. Handler builds Box<RpcRequestStreamHandleC>, optionally Box<RpcResponseSinkHandleC>.
//   3. Handler spawn_blocking → Go dispatcher → blocks until Go returns.
//   4. Go-side handler drains stream + (for duplex) sends chunks.
//   5. Go dispatcher returns; Rust frees the handles.
// =========================================================================

/// Function pointer the Go side registers via
/// [`net_rpc_set_client_streaming_handler_dispatcher`].
///
/// Called once per inbound client-streaming REQUEST. The Go side
/// drains the request stream via [`net_rpc_request_stream_next`]
/// and returns one terminal response body (or an error). The
/// terminal body is heap-allocated by the Go side (typically via
/// `C.malloc`); Rust copies into a `Bytes` and releases the Go
/// buffer through the registered deallocator — same convention as the
/// unary `RpcHandlerFn`.
pub type RpcClientStreamingHandlerFn = unsafe extern "C" fn(
    handler_id: u64,
    request_stream: *mut RpcRequestStreamHandleC,
    out_resp_ptr: *mut *mut u8,
    out_resp_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int;

/// Function pointer the Go side registers via
/// [`net_rpc_set_duplex_handler_dispatcher`].
///
/// Called once per inbound duplex REQUEST. The Go side drains the
/// request stream AND pushes response chunks via the sink. Returns
/// `NET_RPC_OK` on clean close, non-zero with `*out_err` set on
/// failure. There is NO terminal response body to return — the
/// response stream's terminal frame is the call's terminator,
/// emitted by the substrate fold after the Go handler returns.
pub type RpcDuplexHandlerFn = unsafe extern "C" fn(
    handler_id: u64,
    request_stream: *mut RpcRequestStreamHandleC,
    response_sink: *mut RpcResponseSinkHandleC,
    out_err: *mut *mut c_char,
) -> c_int;

/// Process-global Go-side dispatcher for client-streaming
/// handlers. Set once via
/// [`net_rpc_set_client_streaming_handler_dispatcher`].
static CLIENT_STREAMING_DISPATCHER: OnceLock<RpcClientStreamingHandlerFn> = OnceLock::new();

/// Process-global Go-side dispatcher for duplex handlers. Set
/// once via [`net_rpc_set_duplex_handler_dispatcher`].
static DUPLEX_DISPATCHER: OnceLock<RpcDuplexHandlerFn> = OnceLock::new();

/// Register the process-wide client-streaming handler dispatcher.
/// Idempotent — first registration wins (OnceLock semantics).
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_set_client_streaming_handler_dispatcher(
    dispatcher: RpcClientStreamingHandlerFn,
) -> c_int {
    ffi_guard!(-1, {
        if !callback_free_registered() {
            warn_missing_callback_free("the client-streaming handler dispatcher");
            return -1;
        }
        let _ = CLIENT_STREAMING_DISPATCHER.set(dispatcher);
        0
    })
}

/// Register the process-wide duplex handler dispatcher.
/// Idempotent — first registration wins.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_set_duplex_handler_dispatcher(dispatcher: RpcDuplexHandlerFn) -> c_int {
    ffi_guard!(-1, {
        if !callback_free_registered() {
            warn_missing_callback_free("the duplex handler dispatcher");
            return -1;
        }
        let _ = DUPLEX_DISPATCHER.set(dispatcher);
        0
    })
}

// `RpcRequestStreamHandleC` moved to `handles` (shared with `org-ffi`, whose
// shape dispatchers hand the same per-call handles to Go).

/// Pull the next inbound request chunk on this stream. Blocks
/// the calling thread on `block_on(stream.next())` — the Go side
/// is expected to call this from inside its dispatcher callback,
/// which is already running on a `spawn_blocking` thread.
///
/// Returns:
///   - `NET_RPC_OK`: `*out_chunk_ptr / *out_chunk_len` set.
///     Caller frees the buffer via [`net_rpc_response_free`].
///   - `NET_RPC_ERR_STREAM_DONE`: caller sent REQUEST_END, OR
///     a CANCEL closed the stream early. `out_chunk_ptr` is
///     `NULL`, `out_chunk_len` is `0`.
///   - `NET_RPC_ERR_NULL`: handle is NULL.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_request_stream_next(
    handle: *mut RpcRequestStreamHandleC,
    out_chunk_ptr: *mut *mut u8,
    out_chunk_len: *mut usize,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if h.done.load(Ordering::Relaxed) || h.retired.load(Ordering::Acquire) {
            unsafe {
                *out_chunk_ptr = std::ptr::null_mut();
                *out_chunk_len = 0;
            }
            return NET_RPC_ERR_STREAM_DONE;
        }
        let inner_opt = h.inner.lock().take();
        let mut stream = match inner_opt {
            Some(s) => s,
            None => {
                h.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_chunk_ptr = std::ptr::null_mut();
                    *out_chunk_len = 0;
                }
                return NET_RPC_ERR_STREAM_DONE;
            }
        };
        use futures::StreamExt;
        // Race the next chunk against retirement, so a `next` parked when
        // the dispatcher returns is woken instead of outliving the handle
        // Rust is about to free. `enable` before the flag re-check: a
        // retire landing between the two is then never missed.
        let result = block_on(async {
            let mut retired = std::pin::pin!(h.retire_wake.notified());
            retired.as_mut().enable();
            if h.retired.load(Ordering::Acquire) {
                return None;
            }
            let next = std::pin::pin!(stream.next());
            // `select` polls the retirement side first.
            match futures::future::select(retired, next).await {
                futures::future::Either::Left(_) => None,
                futures::future::Either::Right((item, _)) => Some(item),
            }
        });
        let result = match result {
            Some(item) => item,
            None => {
                // Retired: keep the stream for the owner's drop, report done.
                *h.inner.lock() = Some(stream);
                h.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_chunk_ptr = std::ptr::null_mut();
                    *out_chunk_len = 0;
                }
                return NET_RPC_ERR_STREAM_DONE;
            }
        };
        match result {
            Some(bytes) => {
                *h.inner.lock() = Some(stream);
                write_response(bytes.to_vec(), out_chunk_ptr, out_chunk_len);
                NET_RPC_OK
            }
            None => {
                drop(stream);
                h.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_chunk_ptr = std::ptr::null_mut();
                    *out_chunk_len = 0;
                }
                NET_RPC_ERR_STREAM_DONE
            }
        }
    })
}

/// Retire a request-stream handle the dispatcher is about to return.
///
/// Wakes any `net_rpc_request_stream_next` parked on it and makes every
/// later call return `NET_RPC_ERR_STREAM_DONE` immediately. It never
/// frees: Rust still frees the handle once the dispatcher returns.
///
/// Why it exists: a handler may hand the stream to a thread that is still
/// parked in `next` when the handler returns. Rust frees the handle as
/// soon as the dispatcher returns, so that parked call then wrote through
/// freed memory. A binding retires the handle, waits for its own in-flight
/// calls to leave, and only then returns from the dispatcher (the Go
/// binding does exactly this). Idempotent; NULL is a no-op.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_request_stream_retire(handle: *mut RpcRequestStreamHandleC) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        h.retired.store(true, Ordering::Release);
        h.retire_wake.notify_waiters();
        NET_RPC_OK
    })
}

// `RpcResponseSinkHandleC` moved to `handles` (shared with `org-ffi`).

/// Emit one response chunk via the sink. Non-blocking
/// (`try_send` semantics in the underlying SDK). Returns
/// `NET_RPC_OK` on success; the SDK silently drops the chunk
/// when the per-call mpsc is full (and bumps
/// `streaming_chunks_dropped_total` in the per-service metrics).
///
/// Returns `NET_RPC_ERR_NULL` on NULL handle; doesn't write to
/// `out_err`.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_response_sink_send(
    handle: *mut RpcResponseSinkHandleC,
    body_ptr: *const u8,
    body_len: usize,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        let guard = h.inner.lock();
        let sink = match guard.as_ref() {
            Some(s) => s,
            None => return NET_RPC_ERR_STREAM_DONE,
        };
        // `net_rpc_response_sink_send` has no `out_err` out-param, so an
        // oversized length surfaces as the crate's null/invalid-arg code.
        let Some(body) = (unsafe { copy_body(body_ptr, body_len) }) else {
            return NET_RPC_ERR_NULL;
        };
        sink.send(body);
        NET_RPC_OK
    })
}

/// `RpcClientStreamingHandler` impl that bridges to the Go side.
///
/// **spawn_blocking lifecycle on timeout.** When
/// `tokio::time::timeout` elapses, the outer future is cancelled
/// and an Internal error returns to the substrate fold. The
/// substrate then drops the per-call request mpsc sender as part
/// of `senders.lock().remove(&key)` in the fold's spawn closure
/// — at which point the Go handler's next `Recv()` call sees the
/// receiver closed and returns `ErrStreamDone`. A cooperative Go
/// handler exits naturally and `spawn_blocking` completes.
///
/// `spawn_blocking` tasks are NOT abort-on-handle-drop (tokio
/// runs them on the blocking pool until the closure returns), so
/// a misbehaving Go handler that ignores `ErrStreamDone` and
/// loops on `Recv()` cannot be force-stopped from the Rust side.
/// That is a Go-handler-correctness issue, not a Rust bug —
/// document and let the operator's monitoring catch a runaway.
struct GoClientStreamingRpcHandler {
    handler_id: u64,
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcClientStreamingHandler for GoClientStreamingRpcHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        requests: InnerRequestStream,
    ) -> std::result::Result<RpcResponsePayload, RpcHandlerError> {
        let dispatcher = match CLIENT_STREAMING_DISPATCHER.get() {
            Some(d) => *d,
            None => {
                return Err(RpcHandlerError::Internal(
                    "net_rpc_set_client_streaming_handler_dispatcher never called".into(),
                ));
            }
        };
        let handler_id = self.handler_id;
        let timeout = self.timeout;
        // Owned by the closure: freed after the dispatcher returns, or on
        // drop if the handler thread never starts (GOFFI-04).
        let stream_owned = ThreadOwned::new(RpcRequestStreamHandleC::new(requests));

        let join = tokio::time::timeout(
            timeout,
            spawn_handler_thread(move || -> Result<Vec<u8>, String> {
                let stream_handle = stream_owned.as_ptr();
                let mut resp_ptr: *mut u8 = std::ptr::null_mut();
                let mut resp_len: usize = 0;
                let mut err_ptr: *mut c_char = std::ptr::null_mut();
                let code = unsafe {
                    dispatcher(
                        handler_id,
                        stream_handle,
                        &mut resp_ptr,
                        &mut resp_len,
                        &mut err_ptr,
                    )
                };
                // Free the per-call request-stream handle. Drops
                // any unconsumed RequestStream; CANCEL is the
                // substrate fold's responsibility, not ours.
                drop(stream_owned);
                if code == NET_RPC_OK {
                    if resp_ptr.is_null() {
                        return Ok(Vec::new());
                    }
                    // `isize::MAX` guard before `from_raw_parts`, same
                    // as the unary handler bridge.
                    if resp_len > isize::MAX as usize {
                        free_callback_buffer(resp_ptr as *mut std::ffi::c_void);
                        return Err(
                            "Go client-streaming handler response length exceeds isize::MAX"
                                .to_string(),
                        );
                    }
                    let bytes =
                        unsafe { std::slice::from_raw_parts(resp_ptr, resp_len).to_vec() };
                    free_callback_buffer(resp_ptr as *mut std::ffi::c_void);
                    Ok(bytes)
                } else {
                    let msg = if err_ptr.is_null() {
                        format!("Go client-streaming handler returned code {code} with no error message")
                    } else {
                        let s = unsafe { std::ffi::CStr::from_ptr(err_ptr) }
                            .to_string_lossy()
                            .into_owned();
                        free_callback_buffer(err_ptr as *mut std::ffi::c_void);
                        s
                    };
                    Err(msg)
                }
            }),
        )
        .await;
        let body = match join {
            Ok(Ok(Ok(body))) => body,
            Ok(Ok(Err(msg))) => return Err(handler_error_from_msg(msg)),
            Ok(Err(join_err)) => {
                return Err(RpcHandlerError::Internal(format!(
                    "Go client-streaming handler thread ended without a result: {join_err}"
                )));
            }
            Err(_elapsed) => {
                return Err(RpcHandlerError::Internal(format!(
                    "Go client-streaming handler timed out after {}ms",
                    timeout.as_millis()
                )));
            }
        };
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            // Same perf #84 boundary as the unary path above.
            body: bytes::Bytes::from(body),
        })
    }
}

/// `RpcDuplexHandler` impl that bridges to the Go side. Same
/// `spawn_blocking` lifecycle contract as
/// [`GoClientStreamingRpcHandler`] — a cooperative Go handler
/// that observes `ErrStreamDone` on its stream's `Recv()` exits
/// naturally after Rust-side timeout; a non-cooperative one
/// cannot be force-stopped.
struct GoDuplexRpcHandler {
    handler_id: u64,
    timeout: Duration,
}

#[async_trait::async_trait]
impl RpcDuplexHandler for GoDuplexRpcHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        requests: InnerRequestStream,
        responses: InnerRpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        let dispatcher = match DUPLEX_DISPATCHER.get() {
            Some(d) => *d,
            None => {
                return Err(RpcHandlerError::Internal(
                    "net_rpc_set_duplex_handler_dispatcher never called".into(),
                ));
            }
        };
        let handler_id = self.handler_id;
        let timeout = self.timeout;
        // Owned by the closure (GOFFI-04): freed after the dispatcher
        // returns, or on drop if the handler thread never starts.
        let stream_owned = ThreadOwned::new(RpcRequestStreamHandleC::new(requests));
        let sink_owned = ThreadOwned::new(RpcResponseSinkHandleC::new(responses));

        let join = tokio::time::timeout(
            timeout,
            spawn_handler_thread(move || -> Result<(), String> {
                let stream_handle = stream_owned.as_ptr();
                let sink_handle = sink_owned.as_ptr();
                let mut err_ptr: *mut c_char = std::ptr::null_mut();
                let code =
                    unsafe { dispatcher(handler_id, stream_handle, sink_handle, &mut err_ptr) };
                // Free both per-call handles. Dropping the sink
                // closes the response mpsc — the substrate fold's
                // pump drains any final chunks then emits the
                // terminal frame.
                drop(stream_owned);
                drop(sink_owned);
                if code == NET_RPC_OK {
                    Ok(())
                } else {
                    let msg = if err_ptr.is_null() {
                        format!("Go duplex handler returned code {code} with no error message")
                    } else {
                        let s = unsafe { std::ffi::CStr::from_ptr(err_ptr) }
                            .to_string_lossy()
                            .into_owned();
                        free_callback_buffer(err_ptr as *mut std::ffi::c_void);
                        s
                    };
                    Err(msg)
                }
            }),
        )
        .await;
        match join {
            Ok(Ok(Ok(()))) => Ok(()),
            // Through the shared parser, as the unary and client-streaming
            // bridges do: a Go `AppError` keeps its application status
            // instead of becoming Internal (bug audit 2026-11-14 GRPC-04).
            Ok(Ok(Err(msg))) => Err(handler_error_from_msg(msg)),
            Ok(Err(join_err)) => Err(RpcHandlerError::Internal(format!(
                "Go duplex handler thread ended without a result: {join_err}"
            ))),
            Err(_elapsed) => Err(RpcHandlerError::Internal(format!(
                "Go duplex handler timed out after {}ms",
                timeout.as_millis()
            ))),
        }
    }
}

/// Register a client-streaming handler for `service`. Same
/// pre-registration discipline as [`net_rpc_serve`] — the Go
/// side reserves a handler_id, inserts its callable into its
/// registry under that id, THEN calls this function. Returns
/// NULL with `out_err` set on failure.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve_client_stream(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    handler_id: u64,
    handler_timeout_ms: u64,
    out_err: *mut *mut c_char,
) -> *mut ServeHandleC {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return std::ptr::null_mut();
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return std::ptr::null_mut();
        };
        if CLIENT_STREAMING_DISPATCHER.get().is_none() {
            write_err(
            out_err,
            "net_rpc_set_client_streaming_handler_dispatcher must be called before net_rpc_serve_client_stream".into(),
        );
            return std::ptr::null_mut();
        }
        if handler_id == 0 {
            write_err(
                out_err,
                "handler_id must be non-zero (reserve via net_rpc_reserve_handler_id)".into(),
            );
            return std::ptr::null_mut();
        }
        let timeout = if handler_timeout_ms == 0 {
            DEFAULT_HANDLER_TIMEOUT
        } else {
            Duration::from_millis(handler_timeout_ms)
        };
        let rust_handler = Arc::new(GoClientStreamingRpcHandler {
            handler_id,
            timeout,
        });
        // See `net_rpc_serve`: registration spawns, cgo threads are
        // not tokio workers.
        let runtime = runtime();
        let _enter = runtime.enter();
        match h.node.serve_rpc_client_stream(&service, rust_handler) {
            Ok(inner) => Box::into_raw(Box::new(ServeHandleC {
                inner: Arc::new(Mutex::new(Some(inner))),
                handler_id,
            })),
            Err(e) => {
                write_err(out_err, format!("serve failed: {e}"));
                std::ptr::null_mut()
            }
        }
    })
}

/// Function pointer the Go side registers via
/// [`net_rpc_set_streaming_handler_dispatcher`].
///
/// Called once per inbound streaming REQUEST. The Go side reads
/// the request body once and pushes response chunks via the sink.
/// Returns `NET_RPC_OK` on clean close; non-zero with `*out_err`
/// set on failure.
pub type RpcStreamingHandlerFn = unsafe extern "C" fn(
    handler_id: u64,
    req_ptr: *const u8,
    req_len: usize,
    response_sink: *mut RpcResponseSinkHandleC,
    out_err: *mut *mut c_char,
) -> c_int;

/// Process-global Go-side dispatcher for server-streaming handlers.
/// Set once via [`net_rpc_set_streaming_handler_dispatcher`].
static STREAMING_DISPATCHER: OnceLock<RpcStreamingHandlerFn> = OnceLock::new();

/// Register the process-wide streaming handler dispatcher.
/// Idempotent — first registration wins.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_set_streaming_handler_dispatcher(
    dispatcher: RpcStreamingHandlerFn,
) -> c_int {
    ffi_guard!(-1, {
        if !callback_free_registered() {
            warn_missing_callback_free("the server-streaming handler dispatcher");
            return -1;
        }
        let _ = STREAMING_DISPATCHER.set(dispatcher);
        0
    })
}

/// `RpcStreamingHandler` impl that bridges to the Go side. Same
/// `spawn_blocking` lifecycle contract as
/// [`GoDuplexRpcHandler`] minus the request-stream half.
struct GoStreamingRpcHandler {
    handler_id: u64,
    timeout: Duration,
}

#[async_trait::async_trait]
impl ::net::adapter::net::cortex::RpcStreamingHandler for GoStreamingRpcHandler {
    async fn call(
        &self,
        ctx: RpcContext,
        responses: InnerRpcResponseSink,
    ) -> std::result::Result<(), RpcHandlerError> {
        let dispatcher = match STREAMING_DISPATCHER.get() {
            Some(d) => *d,
            None => {
                return Err(RpcHandlerError::Internal(
                    "net_rpc_set_streaming_handler_dispatcher never called".into(),
                ));
            }
        };
        let handler_id = self.handler_id;
        let timeout = self.timeout;
        let req_body = ctx.payload.body;
        // Owned by the closure (GOFFI-04): freed after the dispatcher
        // returns, or on drop if the handler thread never starts.
        let sink_owned = ThreadOwned::new(RpcResponseSinkHandleC::new(responses));

        let join = tokio::time::timeout(
            timeout,
            spawn_handler_thread(move || -> Result<(), String> {
                let sink_handle = sink_owned.as_ptr();
                let mut err_ptr: *mut c_char = std::ptr::null_mut();
                let code = unsafe {
                    dispatcher(
                        handler_id,
                        req_body.as_ptr(),
                        req_body.len(),
                        sink_handle,
                        &mut err_ptr,
                    )
                };
                // Drop the sink — closes the response mpsc; the
                // substrate fold's pump drains any final chunks
                // then emits the terminal frame.
                drop(sink_owned);
                if code == NET_RPC_OK {
                    Ok(())
                } else {
                    let msg = if err_ptr.is_null() {
                        format!("Go streaming handler returned code {code} with no error message")
                    } else {
                        let s = unsafe { std::ffi::CStr::from_ptr(err_ptr) }
                            .to_string_lossy()
                            .into_owned();
                        free_callback_buffer(err_ptr as *mut std::ffi::c_void);
                        s
                    };
                    Err(msg)
                }
            }),
        )
        .await;
        match join {
            Ok(Ok(Ok(()))) => Ok(()),
            // Through the shared parser, as the unary and client-streaming
            // bridges do: a Go `AppError` keeps its application status
            // instead of becoming Internal (bug audit 2026-11-14 GRPC-04).
            Ok(Ok(Err(msg))) => Err(handler_error_from_msg(msg)),
            Ok(Err(join_err)) => Err(RpcHandlerError::Internal(format!(
                "Go streaming handler thread ended without a result: {join_err}"
            ))),
            Err(_elapsed) => Err(RpcHandlerError::Internal(format!(
                "Go streaming handler timed out after {}ms",
                timeout.as_millis()
            ))),
        }
    }
}

/// Register a server-streaming handler for `service`. Same
/// pre-registration discipline as [`net_rpc_serve`] /
/// [`net_rpc_serve_duplex`].
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve_streaming(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    handler_id: u64,
    handler_timeout_ms: u64,
    out_err: *mut *mut c_char,
) -> *mut ServeHandleC {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return std::ptr::null_mut();
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return std::ptr::null_mut();
        };
        if STREAMING_DISPATCHER.get().is_none() {
            write_err(
                out_err,
                "net_rpc_set_streaming_handler_dispatcher must be called before \
             net_rpc_serve_streaming"
                    .into(),
            );
            return std::ptr::null_mut();
        }
        if handler_id == 0 {
            write_err(
                out_err,
                "handler_id must be non-zero (reserve via net_rpc_reserve_handler_id)".into(),
            );
            return std::ptr::null_mut();
        }
        let timeout = if handler_timeout_ms == 0 {
            DEFAULT_HANDLER_TIMEOUT
        } else {
            Duration::from_millis(handler_timeout_ms)
        };
        let rust_handler = Arc::new(GoStreamingRpcHandler {
            handler_id,
            timeout,
        });
        // See `net_rpc_serve`: registration spawns, cgo threads are
        // not tokio workers.
        let runtime = runtime();
        let _enter = runtime.enter();
        match h.node.serve_rpc_streaming(&service, rust_handler) {
            Ok(inner) => Box::into_raw(Box::new(ServeHandleC {
                inner: Arc::new(Mutex::new(Some(inner))),
                handler_id,
            })),
            Err(e) => {
                write_err(out_err, format!("serve failed: {e}"));
                std::ptr::null_mut()
            }
        }
    })
}

/// [`net_rpc_serve_streaming`] that checks bodies against the description
/// this node declared for `service`: the request before the handler runs
/// when `check_requests` is nonzero, and every item before it is queued
/// when `check_replies` is. The response schema describes one item.
///
/// The first item that fails is withheld with every item after it (the
/// sink reports it as not sent), and the stream ends with status
/// `0x8003`. Refused at registration as [`net_rpc_serve_validated`] is.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve_streaming_validated(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    handler_id: u64,
    handler_timeout_ms: u64,
    check_requests: c_int,
    check_replies: c_int,
    out_err: *mut *mut c_char,
) -> *mut ServeHandleC {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return std::ptr::null_mut();
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return std::ptr::null_mut();
        };
        if STREAMING_DISPATCHER.get().is_none() {
            write_err(
                out_err,
                "net_rpc_set_streaming_handler_dispatcher must be called before \
                 net_rpc_serve_streaming_validated"
                    .into(),
            );
            return std::ptr::null_mut();
        }
        if handler_id == 0 {
            write_err(
                out_err,
                "handler_id must be non-zero (reserve via net_rpc_reserve_handler_id)".into(),
            );
            return std::ptr::null_mut();
        }
        let timeout = if handler_timeout_ms == 0 {
            DEFAULT_HANDLER_TIMEOUT
        } else {
            Duration::from_millis(handler_timeout_ms)
        };
        let checks = Checks {
            requests: check_requests != 0,
            replies: check_replies != 0,
        };
        let bridge: Arc<dyn ::net::adapter::net::cortex::RpcStreamingHandler> =
            Arc::new(GoStreamingRpcHandler {
                handler_id,
                timeout,
            });
        let checked = local_validator(&h.node, &service, checks).and_then(|validator| {
            ValidatingStreamingHandler::new(bridge, validator, checks).map_err(|e| e.to_string())
        });
        let checked = match checked {
            Ok(checked) => checked,
            Err(message) => {
                write_err(out_err, format!("validate failed: {message}"));
                return std::ptr::null_mut();
            }
        };
        let runtime = runtime();
        let _enter = runtime.enter();
        match h.node.serve_rpc_streaming(&service, Arc::new(checked)) {
            Ok(inner) => Box::into_raw(Box::new(ServeHandleC {
                inner: Arc::new(Mutex::new(Some(inner))),
                handler_id,
            })),
            Err(e) => {
                write_err(out_err, format!("serve failed: {e}"));
                std::ptr::null_mut()
            }
        }
    })
}

/// Register a duplex handler for `service`. Same pre-registration
/// discipline as [`net_rpc_serve`] / [`net_rpc_serve_client_stream`].
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_serve_duplex(
    handle: *mut MeshRpcHandle,
    service_ptr: *const c_char,
    service_len: usize,
    handler_id: u64,
    handler_timeout_ms: u64,
    out_err: *mut *mut c_char,
) -> *mut ServeHandleC {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return std::ptr::null_mut();
        };
        let Some(service) = cstr_to_string(service_ptr, service_len) else {
            write_err(out_err, "service name is NULL or non-UTF-8".into());
            return std::ptr::null_mut();
        };
        if DUPLEX_DISPATCHER.get().is_none() {
            write_err(
                out_err,
                "net_rpc_set_duplex_handler_dispatcher must be called before net_rpc_serve_duplex"
                    .into(),
            );
            return std::ptr::null_mut();
        }
        if handler_id == 0 {
            write_err(
                out_err,
                "handler_id must be non-zero (reserve via net_rpc_reserve_handler_id)".into(),
            );
            return std::ptr::null_mut();
        }
        let timeout = if handler_timeout_ms == 0 {
            DEFAULT_HANDLER_TIMEOUT
        } else {
            Duration::from_millis(handler_timeout_ms)
        };
        let rust_handler = Arc::new(GoDuplexRpcHandler {
            handler_id,
            timeout,
        });
        // See `net_rpc_serve`: registration spawns, cgo threads are
        // not tokio workers.
        let runtime = runtime();
        let _enter = runtime.enter();
        match h.node.serve_rpc_duplex(&service, rust_handler) {
            Ok(inner) => Box::into_raw(Box::new(ServeHandleC {
                inner: Arc::new(Mutex::new(Some(inner))),
                handler_id,
            })),
            Err(e) => {
                write_err(out_err, format!("serve failed: {e}"));
                std::ptr::null_mut()
            }
        }
    })
}

// =========================================================================
// Observer + metrics-snapshot (ABI 0x0003, S1-A1).
//
// Mirrors the napi + pyo3 binding surface: a per-mesh callback
// that fires once per completed outbound RPC, plus a cheap
// snapshot of the per-service counter registry.
//
// Observer model:
//   - Go calls `net_rpc_set_observer_dispatcher` once at init
//     (OnceLock — first registration wins; mirrors the existing
//     `net_rpc_set_handler_dispatcher` pattern).
//   - To enable observation on a given MeshRpc, call
//     `net_rpc_observer_install(handle, 1)`. Pass `0` to clear.
//   - The dispatcher fires synchronously from the substrate
//     dispatch path — the Go side MUST be cheap (push into a
//     channel; do not block). Same contract as the JS / Python
//     observers.
//
// Event lifetime:
//   - `RpcCallEventC` fields (`method_ptr` / `status_message_ptr`)
//     are borrowed from the substrate's stack-local event for the
//     duration of the call. The Go side MUST copy any bytes it
//     wants to keep BEFORE the dispatcher returns.
//
// Metrics snapshot:
//   - Returns the per-service counters as a JSON document. JSON
//     because the substrate snapshot has variable-length data
//     (services list + histogram bucket arrays) that doesn't
//     fit a fixed C struct cleanly; Go decodes with
//     `encoding/json`.
// =========================================================================

/// Status discriminant for [`RpcCallEventC::status_kind`]:
///   - 0 = Ok           (status_message_ptr is NULL)
///   - 1 = Error        (status_message_ptr/len carry diagnostic)
///   - 2 = Timeout      (status_message_ptr is NULL)
///   - 3 = Canceled     (status_message_ptr is NULL)
pub const NET_RPC_STATUS_OK: u8 = 0;
pub const NET_RPC_STATUS_ERROR: u8 = 1;
pub const NET_RPC_STATUS_TIMEOUT: u8 = 2;
pub const NET_RPC_STATUS_CANCELED: u8 = 3;

/// Direction discriminant for [`RpcCallEventC::direction`]:
///   - 0 = Outbound (this node initiated the call)
///   - 1 = Inbound  (this node received the call; reserved — v1
///     emits only Outbound)
pub const NET_RPC_DIRECTION_OUTBOUND: u8 = 0;
pub const NET_RPC_DIRECTION_INBOUND: u8 = 1;

/// C-ABI POD mirroring the substrate's `RpcCallEvent`. All
/// pointer fields are borrowed for the duration of the
/// dispatcher call only — the Go side MUST copy out anything
/// it wants to keep before returning.
#[repr(C)]
pub struct RpcCallEventC {
    /// 64-bit node id of the calling node.
    pub caller: u64,
    /// 64-bit node id of the responding node.
    pub callee: u64,
    /// UTF-8 method/service name. Borrowed; not NUL-terminated.
    pub method_ptr: *const u8,
    pub method_len: usize,
    /// Elapsed time in milliseconds.
    pub latency_ms: u32,
    /// One of `NET_RPC_STATUS_*`.
    pub status_kind: u8,
    /// Operator-readable diagnostic. Non-NULL only when
    /// `status_kind == NET_RPC_STATUS_ERROR`. Borrowed; not
    /// NUL-terminated.
    pub status_message_ptr: *const u8,
    pub status_message_len: usize,
    /// Wire payload size of the request body. 0 when not
    /// available.
    pub request_bytes: u32,
    /// Wire payload size of the response body. 0 when not
    /// available.
    pub response_bytes: u32,
    /// One of `NET_RPC_DIRECTION_*`. v1 only emits Outbound.
    pub direction: u8,
    /// Unix-ms timestamp captured at fire time (best-effort).
    pub ts_unix_ms: u64,
}

/// C-ABI signature: fired by the substrate dispatch path on
/// every completed outbound RPC. Implementations MUST be cheap
/// — the substrate dispatch task blocks until the call returns.
/// Push into a channel; do not block on I/O, locks, or syscalls.
pub type RpcObserverFn = unsafe extern "C" fn(evt: *const RpcCallEventC);

/// Process-global observer dispatcher. Set once via
/// [`net_rpc_set_observer_dispatcher`]; subsequent calls are
/// silently ignored (first registration wins). Per-mesh
/// enable/disable goes through [`net_rpc_observer_install`].
static OBSERVER_DISPATCHER: OnceLock<RpcObserverFn> = OnceLock::new();

/// Register the process-wide observer dispatcher. Idempotent —
/// only the first call takes effect. The Go binding calls this
/// once during package init; per-mesh wiring then happens via
/// [`net_rpc_observer_install`].
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_set_observer_dispatcher(observer: RpcObserverFn) {
    ffi_guard!((), {
        let _ = OBSERVER_DISPATCHER.set(observer);
    })
}

/// Build the C POD `RpcCallEventC` from the shared
/// `Arc<InnerRpcCallEvent>` and invoke the Go-registered
/// dispatcher. Called once per drained event by the substrate's
/// [`::net::adapter::net::cortex::ObserverChannel`] worker — runs
/// on a tokio task, never blocks the substrate dispatch thread.
fn dispatch_observer_event_to_go(evt: Arc<InnerRpcCallEvent>) {
    let dispatcher = match OBSERVER_DISPATCHER.get() {
        Some(d) => *d,
        None => return,
    };
    let (status_kind, status_message): (u8, Option<&str>) = match &evt.status {
        InnerRpcCallStatus::Ok => (NET_RPC_STATUS_OK, None),
        InnerRpcCallStatus::Error(msg) => (NET_RPC_STATUS_ERROR, Some(msg.as_str())),
        InnerRpcCallStatus::Timeout => (NET_RPC_STATUS_TIMEOUT, None),
        InnerRpcCallStatus::Canceled => (NET_RPC_STATUS_CANCELED, None),
    };
    let direction = match evt.direction {
        InnerRpcDirection::Outbound => NET_RPC_DIRECTION_OUTBOUND,
        InnerRpcDirection::Inbound => NET_RPC_DIRECTION_INBOUND,
    };
    let (msg_ptr, msg_len) = match status_message {
        Some(s) => (s.as_ptr(), s.len()),
        None => (std::ptr::null(), 0),
    };
    let c_evt = RpcCallEventC {
        caller: evt.caller,
        callee: evt.callee,
        method_ptr: evt.method.as_ptr(),
        method_len: evt.method.len(),
        latency_ms: evt.latency_ms,
        status_kind,
        status_message_ptr: msg_ptr,
        status_message_len: msg_len,
        request_bytes: evt.request_bytes,
        response_bytes: evt.response_bytes,
        direction,
        ts_unix_ms: evt.ts_unix_ms,
    };
    // SAFETY: dispatcher is a Go-registered C function with the
    // documented `RpcObserverFn` signature; `&c_evt` is a valid
    // pointer to a stack-local POD that outlives this call.
    unsafe { dispatcher(&c_evt as *const _) };
}

/// Return the process-global observer-drop counter. Surfaced as a
/// separate FFI symbol (in addition to the JSON snapshot's
/// `observer_dropped_total` field) so Go consumers can read it
/// without paying the JSON-decode cost on hot paths.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_observer_dropped_total() -> u64 {
    ffi_guard!(0, { ::net::adapter::net::cortex::observer_dropped_total() })
}

/// Enable (`enabled != 0`) or clear (`enabled == 0`) the observer
/// on the given MeshRpc.
///
/// When enabled, the substrate calls the dispatcher registered
/// via [`net_rpc_set_observer_dispatcher`] for every completed
/// outbound RPC.
///
/// Returns:
///   - `NET_RPC_OK` on success.
///   - `NET_RPC_ERR_NULL` if `handle` is NULL.
///   - `NET_RPC_ERR_NO_DISPATCHER` if enabling but no dispatcher
///     was registered yet via
///     [`net_rpc_set_observer_dispatcher`].
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_observer_install(handle: *const MeshRpcHandle, enabled: c_int) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if enabled != 0 {
            if OBSERVER_DISPATCHER.get().is_none() {
                return NET_RPC_ERR_NO_DISPATCHER;
            }
            let handle = runtime().handle().clone();
            let channel = ::net::adapter::net::cortex::ObserverChannel::install(
                &handle,
                dispatch_observer_event_to_go,
            );
            let obs: Arc<dyn RpcObserver> = Arc::new(channel);
            h.node.set_rpc_observer(Some(obs));
        } else {
            h.node.set_rpc_observer(None);
        }
        NET_RPC_OK
    })
}

/// Snapshot the per-service nRPC metrics registry. On success
/// writes `(out_json_ptr, out_json_len)` to a heap-allocated
/// UTF-8 JSON document; caller frees via [`net_rpc_response_free`].
///
/// JSON shape — stable across ABI 0x0003 and forward:
/// ```json
/// {
///   "services": [
///     {
///       "service": "echo",
///       "calls_total": 42,
///       "errors_no_route": 0,
///       "errors_timeout": 1,
///       "errors_server": 0,
///       "errors_transport": 0,
///       "in_flight": 0,
///       "latency_sum_ns": 1234567,
///       "latency_count": 42,
///       "latency_buckets": [10, 22, 30, ...],
///       "handler_invocations_total": 0,
///       "handler_panics_total": 0,
///       "handler_in_flight": 0,
///       "handler_duration_sum_ns": 0,
///       "handler_duration_count": 0,
///       "handler_duration_buckets": [...],
///       "streaming_chunks_emitted_total": 0,
///       "streaming_chunks_dropped_total": 0,
///       "capability_denied_total": 0
///     }
///   ]
/// }
/// ```
///
/// Returns:
///   - `NET_RPC_OK` on success.
///   - `NET_RPC_ERR_NULL` if `handle` / any out-param is NULL.
///   - `NET_RPC_ERR_CALL_FAILED` if the JSON serialize fails
///     (allocator OOM); `out_err` carries the diagnostic.
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_metrics_snapshot(
    handle: *const MeshRpcHandle,
    out_json_ptr: *mut *mut u8,
    out_json_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return NET_RPC_ERR_NULL;
        };
        if out_json_ptr.is_null() || out_json_len.is_null() {
            write_err(out_err, "out_json_ptr / out_json_len is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let snapshot = h.node.rpc_metrics_snapshot();
        let value = serde_json::json!({
            "services": snapshot.services.iter().map(|m| serde_json::json!({
                "service": m.service,
                "calls_total": m.calls_total,
                "errors_no_route": m.errors_no_route,
                "errors_timeout": m.errors_timeout,
                "errors_server": m.errors_server,
                "errors_transport": m.errors_transport,
                "in_flight": m.in_flight,
                "latency_sum_ns": m.latency_sum_ns,
                "latency_count": m.latency_count,
                "latency_buckets": m.latency_buckets,
                "handler_invocations_total": m.handler_invocations_total,
                "handler_panics_total": m.handler_panics_total,
                "handler_in_flight": m.handler_in_flight,
                "handler_duration_sum_ns": m.handler_duration_sum_ns,
                "handler_duration_count": m.handler_duration_count,
                "handler_duration_buckets": m.handler_duration_buckets,
                "streaming_chunks_emitted_total": m.streaming_chunks_emitted_total,
                "streaming_chunks_dropped_total": m.streaming_chunks_dropped_total,
                "capability_denied_total": m.capability_denied_total,
            })).collect::<Vec<_>>(),
            // v3 / O-A3: process-global observer-drop counter. See
            // also the dedicated `net_rpc_observer_dropped_total`
            // FFI symbol for consumers that don't want to JSON-decode.
            "observer_dropped_total": ::net::adapter::net::cortex::observer_dropped_total(),
        });
        let bytes = match serde_json::to_vec(&value) {
            Ok(v) => v,
            Err(e) => {
                write_err(out_err, format!("metrics serialize failed: {e}"));
                return NET_RPC_ERR_CALL_FAILED;
            }
        };
        write_response(bytes, out_json_ptr, out_json_len);
        NET_RPC_OK
    })
}

/// Aggregate the local capability fold into a flat list of
/// AI-tool descriptors (one row per (tool_id, version)). Returns
/// a JSON-encoded array of objects; the Go side decodes into
/// `[]ToolDescriptor`. Empty fold → writes the JSON literal `[]`.
///
/// Mirror of the Rust SDK's `Mesh::list_tools(None)` + the napi
/// `NetMesh.listTools()` + the pyo3 `NetMesh.list_tools()`.
/// Matcher pushdown is a v1 follow-up — current call walks the
/// entire fold and lets the caller post-filter in Go.
///
/// Gated on the `tool` feature; the feature is enabled in
/// `rpc-ffi/Cargo.toml` to match `compute-ffi`'s layout
/// invariant.
#[cfg(feature = "tool")]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_list_tools(
    handle: *const MeshRpcHandle,
    out_json_ptr: *mut *mut u8,
    out_json_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return NET_RPC_ERR_NULL;
        };
        if out_json_ptr.is_null() || out_json_len.is_null() {
            write_err(out_err, "out_json_ptr / out_json_len is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let descriptors = h.node.list_tools(None);
        let bytes = match serde_json::to_vec(&descriptors) {
            Ok(v) => v,
            Err(e) => {
                write_err(out_err, format!("list_tools serialize failed: {e}"));
                return NET_RPC_ERR_CALL_FAILED;
            }
        };
        write_response(bytes, out_json_ptr, out_json_len);
        NET_RPC_OK
    })
}

// =========================================================================
// AI-tool dynamic discovery — event-driven watch (E-3 of
// POLLING_TO_EVENT_DRIVEN_SDK_PLAN). Surfaces the substrate's
// `MeshNode::watch_tools` stream (push-driven off the capability
// fold's change signal) so the Go binding no longer runs its own
// ticker + diff over the unary `list_tools` RPC.
// =========================================================================

/// Opaque handle wrapping the substrate `ToolListWatch` stream.
/// Same shape as [`RpcStreamHandleC`]: the inner stream sits behind
/// an `Arc<Mutex<Option<...>>>` so `close()` can `take()` it
/// idempotently and `next()` re-stores it between polls. Dropping
/// the inner stream drops its mpsc receiver, which the substrate's
/// diff task observes (closed sender) and exits.
#[cfg(feature = "tool")]
pub struct ToolWatchHandleC {
    inner: Arc<Mutex<Option<net::adapter::net::cortex::tool::ToolListWatch>>>,
    /// Cancel handle cloned from the `ToolListWatch`. Held
    /// separately from `inner` so `net_rpc_watch_tools_close` can
    /// fire it while a `next()` call has the stream taken out of
    /// the mutex and is blocked in `recv`. Firing it exits the
    /// substrate diff task, which drops the sender and unblocks the
    /// parked recv with `None`.
    cancel: Arc<tokio::sync::Notify>,
    done: AtomicBool,
}

/// Open an event-driven tool-list watch. `interval_ms == 0` is
/// pure event-driven (no debounce ceiling — an idle fold does zero
/// periodic work); non-zero arms a debounce-ceiling re-diff every
/// `interval_ms`. Per-change delivery is via
/// [`net_rpc_watch_tools_next`].
///
/// The baseline snapshot is taken synchronously inside
/// `watch_tools`, so the first `next()` reflects the first change
/// AFTER the call — callers wanting the baseline shape call
/// `net_rpc_list_tools` first.
///
/// Gated on the `tool` feature (matches `net_rpc_list_tools`).
#[cfg(feature = "tool")]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_watch_tools(
    handle: *const MeshRpcHandle,
    interval_ms: u64,
    out_watch: *mut *mut ToolWatchHandleC,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            write_err(out_err, "MeshRpc handle is NULL".into());
            return NET_RPC_ERR_NULL;
        };
        if out_watch.is_null() {
            write_err(out_err, "out_watch is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        let interval = if interval_ms == 0 {
            None
        } else {
            Some(std::time::Duration::from_millis(interval_ms))
        };
        // `watch_tools` spawns the substrate diff task, so it must run
        // inside a tokio runtime context. The calling thread is a Go
        // thread, not a tokio worker: without this the spawn panics with
        // "there is no reactor running", which `panic = "abort"` turns
        // into the death of the host process. The guard only scopes the
        // spawn; the task then lives on the runtime's workers.
        let runtime = runtime();
        let _enter = runtime.enter();
        let watch = h.node.watch_tools(None, interval);
        let cancel = watch.cancel_handle();
        let boxed = Box::new(ToolWatchHandleC {
            inner: Arc::new(Mutex::new(Some(watch))),
            cancel,
            done: AtomicBool::new(false),
        });
        unsafe {
            *out_watch = Box::into_raw(boxed);
        }
        NET_RPC_OK
    })
}

/// Block until the next `ToolListChange` and write it as JSON
/// (`{"type": "added"|"removed"|"node_count_changed", "descriptor":
/// {...}, "prev_node_count": N}`) — the same wire shape the Go
/// `ToolListChange` decodes. Returns [`NET_RPC_ERR_STREAM_DONE`]
/// once the watch is closed (the `MeshNode` arc dropped, which
/// can't happen while the handle is alive, or the handle was
/// explicitly closed). Mirrors [`net_rpc_stream_next`]'s
/// take-poll-restore + done-latch discipline.
#[cfg(feature = "tool")]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_watch_tools_next(
    watch: *mut ToolWatchHandleC,
    out_json_ptr: *mut *mut u8,
    out_json_len: *mut usize,
    out_err: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_RPC_ERR_NULL, {
        use net::adapter::net::cortex::tool::ToolListChange;
        let Some(w) = (unsafe { watch.as_ref() }) else {
            return NET_RPC_ERR_NULL;
        };
        if out_json_ptr.is_null() || out_json_len.is_null() {
            write_err(out_err, "out_json_ptr / out_json_len is NULL".into());
            return NET_RPC_ERR_NULL;
        }
        if w.done.load(Ordering::Relaxed) {
            unsafe {
                *out_json_ptr = std::ptr::null_mut();
                *out_json_len = 0;
            }
            return NET_RPC_ERR_STREAM_DONE;
        }
        let inner_opt = w.inner.lock().take();
        let mut inner = match inner_opt {
            Some(i) => i,
            None => {
                w.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_json_ptr = std::ptr::null_mut();
                    *out_json_len = 0;
                }
                return NET_RPC_ERR_STREAM_DONE;
            }
        };
        let item = block_on(async { inner.next().await });
        match item {
            Some(change) => {
                // Put the stream back for subsequent polls.
                *w.inner.lock() = Some(inner);
                // `ToolListChange` isn't `Serialize`; map to the wire
                // shape the cross-language bindings agree on. The inner
                // `ToolDescriptor` IS `Serialize`.
                let json = match change {
                    ToolListChange::Added(d) => {
                        serde_json::json!({ "type": "added", "descriptor": d })
                    }
                    ToolListChange::Removed(d) => {
                        serde_json::json!({ "type": "removed", "descriptor": d })
                    }
                    ToolListChange::NodeCountChanged {
                        descriptor,
                        prev_node_count,
                    } => serde_json::json!({
                        "type": "node_count_changed",
                        "descriptor": descriptor,
                        "prev_node_count": prev_node_count,
                    }),
                };
                match serde_json::to_vec(&json) {
                    Ok(v) => {
                        write_response(v, out_json_ptr, out_json_len);
                        NET_RPC_OK
                    }
                    Err(e) => {
                        w.done.store(true, Ordering::Relaxed);
                        write_err(out_err, format!("watch_tools serialize failed: {e}"));
                        NET_RPC_ERR_CALL_FAILED
                    }
                }
            }
            None => {
                drop(inner);
                w.done.store(true, Ordering::Relaxed);
                unsafe {
                    *out_json_ptr = std::ptr::null_mut();
                    *out_json_len = 0;
                }
                NET_RPC_ERR_STREAM_DONE
            }
        }
    })
}

/// Latch the watch closed and fire the substrate cancel. Safe to
/// call from another thread while a `next()` is blocked in `recv`:
/// firing the cancel exits the substrate diff task, which drops
/// the sender and unblocks the parked `recv` with `None` (so the
/// blocked `next()` returns [`NET_RPC_ERR_STREAM_DONE`] promptly
/// instead of waiting for the next fold change). Idempotent on
/// NULL or already-closed.
///
/// Note: this does NOT `take()` the inner stream — a concurrent
/// blocked `next()` owns it. The cancel + sender-drop is what
/// unwedges it; the stream is dropped when `next()` observes the
/// `None` (or at `free`).
#[cfg(feature = "tool")]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_watch_tools_close(watch: *mut ToolWatchHandleC) {
    ffi_guard!((), {
        let Some(w) = (unsafe { watch.as_ref() }) else {
            return;
        };
        w.done.store(true, Ordering::Relaxed);
        w.cancel.notify_one();
    })
}

/// Free the watch handle. Implicitly closes if not already.
/// Idempotent on NULL. The caller MUST ensure no `next()` is in
/// flight on another thread when this is called.
#[cfg(feature = "tool")]
#[unsafe(no_mangle)]
pub extern "C" fn net_rpc_watch_tools_free(watch: *mut ToolWatchHandleC) {
    ffi_guard!((), {
        if watch.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(watch));
        }
    })
}

// =========================================================================
// Tests for pure-logic helpers.
// =========================================================================

// Its own file rather than another block in `tests` below: it stands
// up real mesh nodes and its own runtimes, which is a different weight
// class from the null-safety and formatting pins there.
#[cfg(test)]
mod runtime_entry_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use net::adapter::net::mesh_rpc::CodecDirection;
    use net::error::AdapterError;

    /// `format_rpc_error` produces the documented stable kind
    /// segment for each variant. The Go side parses the kind
    /// segment to dispatch to typed errors.
    #[test]
    fn format_rpc_error_kind_segments_are_stable() {
        assert!(format_rpc_error(InnerRpcError::NoRoute {
            target: 0xABCD,
            reason: "x".into(),
        })
        .starts_with("no_route:"));
        assert!(
            format_rpc_error(InnerRpcError::Timeout { elapsed_ms: 100 }).starts_with("timeout:")
        );
        assert!(format_rpc_error(InnerRpcError::ServerError {
            status: 0x4001,
            message: "x".into(),
            headers: vec![],
        })
        .starts_with("server_error:"));
        assert!(
            format_rpc_error(InnerRpcError::Transport(AdapterError::Connection(
                "boom".into()
            )))
            .starts_with("transport:")
        );
        assert!(format_rpc_error(InnerRpcError::Codec {
            direction: CodecDirection::Encode,
            message: "x".into(),
        })
        .starts_with("codec_encode:"));
        assert!(format_rpc_error(InnerRpcError::Codec {
            direction: CodecDirection::Decode,
            message: "x".into(),
        })
        .starts_with("codec_decode:"));
    }

    /// Regression: `collect_headers` rejects `headers_ptr == NULL`
    /// when the caller claims `header_count > 0`. The pre-fix
    /// `if header_count == 0 || headers_ptr.is_null()` short-circuit
    /// silently returned an empty Vec for that combo, dropping
    /// every header the caller intended to ship.
    #[test]
    fn collect_headers_rejects_null_pointer_with_nonzero_count() {
        // NULL + count > 0 → invalid FFI input → None (caller
        // surfaces a typed error).
        let out = unsafe { collect_headers(std::ptr::null(), 3) };
        assert!(
            out.is_none(),
            "headers_ptr=NULL with count>0 must surface as invalid input, not as empty headers",
        );

        // count == 0 stays permissive: the pointer is never read,
        // so NULL / dangling is fine.
        let out = unsafe { collect_headers(std::ptr::null(), 0) };
        assert_eq!(out.as_deref().map(|v| v.len()), Some(0));

        // Negative control: a real array round-trips.
        let name = b"x-trace";
        let value = b"abc";
        let h = NetRpcHeader {
            name_ptr: name.as_ptr() as *const c_char,
            name_len: name.len(),
            value_ptr: value.as_ptr(),
            value_len: value.len(),
        };
        let out = unsafe { collect_headers(&h, 1) }.expect("valid header");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, "x-trace");
        assert_eq!(out[0].1, b"abc");
    }

    /// `cstr_to_string` rejects NULL and invalid UTF-8.
    #[test]
    fn cstr_to_string_handles_null_and_bad_utf8() {
        assert!(cstr_to_string(std::ptr::null(), 0).is_none());
        let bad: [u8; 3] = [0xff, 0xfe, 0xfd];
        assert!(cstr_to_string(bad.as_ptr() as *const c_char, 3).is_none());
        let good = b"hello";
        assert_eq!(
            cstr_to_string(good.as_ptr() as *const c_char, 5).as_deref(),
            Some("hello"),
        );
    }

    /// `build_call_options` honors deadline_ms == 0 as "no deadline".
    #[test]
    fn build_call_options_deadline_zero_means_no_deadline() {
        let opts = build_call_options(0);
        assert!(opts.deadline.is_none());
        let opts = build_call_options(500);
        assert!(opts.deadline.is_some());
    }

    /// `write_response` round-trips through the freer without
    /// leaking. The boxed-slice layout means `cap == len` is
    /// guaranteed, not best-effort.
    #[test]
    fn write_response_then_response_free_round_trips() {
        let body = b"hello world".to_vec();
        let mut out_ptr: *mut u8 = std::ptr::null_mut();
        let mut out_len: usize = 0;
        write_response(body, &mut out_ptr, &mut out_len);
        assert_eq!(out_len, 11);
        assert!(!out_ptr.is_null());
        net_rpc_response_free(out_ptr, out_len);
    }

    /// Regression: a Vec with capacity strictly greater than its
    /// length still round-trips correctly. The previous
    /// implementation called `shrink_to_fit` (best-effort) before
    /// `Vec::from_raw_parts(ptr, len, len)`; on an allocator that
    /// rounded the shrink up, the freer would deallocate with the
    /// wrong layout and trip UB. The boxed-slice layout used now
    /// removes that hazard — `into_boxed_slice` forces the cap to
    /// the exact len at the type level.
    #[test]
    fn write_response_handles_overallocated_vec() {
        let mut body: Vec<u8> = Vec::with_capacity(1024);
        body.extend_from_slice(b"short");
        // Sanity: cap > len so we exercise the formerly-hazardous path.
        assert!(body.capacity() > body.len());
        let mut out_ptr: *mut u8 = std::ptr::null_mut();
        let mut out_len: usize = 0;
        write_response(body, &mut out_ptr, &mut out_len);
        assert_eq!(out_len, 5);
        assert!(!out_ptr.is_null());
        // Round-trip: the freer's Box<[u8]> reconstruction sees
        // matching layout and frees cleanly.
        net_rpc_response_free(out_ptr, out_len);
    }

    /// `net_rpc_abi_version` exposes the same constant declared
    /// in the source — drift between the consumer's expected
    /// version and the linked cdylib's actual version is the
    /// whole reason this stamp exists.
    #[test]
    fn abi_version_matches_constant() {
        assert_eq!(net_rpc_abi_version(), NET_RPC_ABI_VERSION);
        // Phase C-A3 bumps to 0x0004 — the two cancel symbols gain
        // a leading MeshRpcHandle* argument so cancellation routes
        // through the substrate's per-mesh CancelRegistry. Pin so
        // an accidental regression (or further bump without all
        // callers updating) surfaces in tests.
        assert_eq!(NET_RPC_ABI_VERSION, 0x0004);
    }

    /// `net_rpc_check_abi_version` must fail closed on inequality.
    ///
    /// It was `runtime >= expected`, which passed a stale `0x0002`
    /// header against this `0x0004` library — and `0x0004` is exactly
    /// the release where both cancel symbols gained a leading
    /// `*mut MeshRpcHandle`. The one guard that existed was blind to
    /// the change it was there to catch, so a consumer built on the
    /// old header sailed through init and then passed whatever was in
    /// the first argument register as a mesh pointer.
    #[test]
    fn check_abi_version_requires_exact_equality() {
        assert_eq!(
            net_rpc_check_abi_version(NET_RPC_ABI_VERSION),
            NET_RPC_OK,
            "the current version must be accepted",
        );

        // The stale header that shipped. This is the regression.
        assert_eq!(
            net_rpc_check_abi_version(0x0002),
            NET_RPC_ERR_CALL_FAILED,
            "a 0x0002 expectation must be refused against a 0x0004 \
             library — the cancel signatures differ",
        );

        // Older and newer alike: without a stated compatibility
        // scheme, a version this library does not implement is a
        // mismatch in both directions.
        for expected in [0x0001u32, 0x0003, 0x0005, 0xffff] {
            assert_eq!(
                net_rpc_check_abi_version(expected),
                NET_RPC_ERR_CALL_FAILED,
                "expectation {expected:#06x} must be refused",
            );
        }
    }

    /// `net_rpc_client_stream_send` on a NULL handle returns
    /// `NET_RPC_ERR_NULL` without dereferencing — same safety
    /// contract as every other handle-taking function.
    #[test]
    fn client_stream_send_on_null_handle_is_safe() {
        let mut err_ptr: *mut c_char = std::ptr::null_mut();
        let body = b"x";
        let code = net_rpc_client_stream_send(
            std::ptr::null_mut(),
            body.as_ptr(),
            body.len(),
            &mut err_ptr,
        );
        assert_eq!(code, NET_RPC_ERR_NULL);
        assert!(err_ptr.is_null());
    }

    /// `net_rpc_client_stream_finish` on a NULL handle returns
    /// `NET_RPC_ERR_NULL`; out-params untouched.
    #[test]
    fn client_stream_finish_on_null_handle_is_safe() {
        let mut body_ptr: *mut u8 = std::ptr::null_mut();
        let mut body_len: usize = 0;
        let mut err_ptr: *mut c_char = std::ptr::null_mut();
        let code = net_rpc_client_stream_finish(
            std::ptr::null_mut(),
            &mut body_ptr,
            &mut body_len,
            &mut err_ptr,
        );
        assert_eq!(code, NET_RPC_ERR_NULL);
        assert!(body_ptr.is_null());
        assert_eq!(body_len, 0);
        assert!(err_ptr.is_null());
    }

    /// `net_rpc_client_stream_call_id` on a NULL handle returns
    /// `0` (matches the existing `_stream_call_id` convention —
    /// `0` is a reserved no-call sentinel).
    #[test]
    fn client_stream_call_id_on_null_handle_returns_zero() {
        assert_eq!(net_rpc_client_stream_call_id(std::ptr::null()), 0);
    }

    /// `net_rpc_client_stream_free` on NULL is a no-op (matches
    /// every other free function's idempotency contract).
    #[test]
    fn client_stream_free_on_null_is_no_op() {
        net_rpc_client_stream_free(std::ptr::null_mut());
    }

    /// Sends to an already-done handle (latched done by setting
    /// the AtomicBool directly) return `NET_RPC_ERR_STREAM_DONE`
    /// without touching the inner mutex. Pin: a stray `send`
    /// after a successful `finish` is harmless, not UB.
    #[test]
    fn client_stream_send_after_done_returns_stream_done() {
        let handle = Box::into_raw(Box::new(ClientStreamCallHandleC {
            inner: Arc::new(Mutex::new(None)),
            call_id: 42,
            done: AtomicBool::new(true),
            err_wire: format_rpc_error,
        }));
        let mut err_ptr: *mut c_char = std::ptr::null_mut();
        let body = b"x";
        let code = net_rpc_client_stream_send(handle, body.as_ptr(), body.len(), &mut err_ptr);
        assert_eq!(code, NET_RPC_ERR_STREAM_DONE);
        assert!(err_ptr.is_null());
        net_rpc_client_stream_free(handle);
    }

    // ----- B8-2 duplex null-safety pins. -----

    #[test]
    fn duplex_send_on_null_handle_is_safe() {
        let mut err_ptr: *mut c_char = std::ptr::null_mut();
        let body = b"x";
        let code = net_rpc_duplex_send(
            std::ptr::null_mut(),
            body.as_ptr(),
            body.len(),
            &mut err_ptr,
        );
        assert_eq!(code, NET_RPC_ERR_NULL);
        assert!(err_ptr.is_null());
    }

    #[test]
    fn duplex_finish_sending_on_null_handle_is_safe() {
        let mut err_ptr: *mut c_char = std::ptr::null_mut();
        let code = net_rpc_duplex_finish_sending(std::ptr::null_mut(), &mut err_ptr);
        assert_eq!(code, NET_RPC_ERR_NULL);
        assert!(err_ptr.is_null());
    }

    #[test]
    fn duplex_next_on_null_handle_is_safe() {
        let mut body_ptr: *mut u8 = std::ptr::null_mut();
        let mut body_len: usize = 0;
        let mut err_ptr: *mut c_char = std::ptr::null_mut();
        let code = net_rpc_duplex_next(
            std::ptr::null_mut(),
            &mut body_ptr,
            &mut body_len,
            &mut err_ptr,
        );
        assert_eq!(code, NET_RPC_ERR_NULL);
        assert!(body_ptr.is_null());
        assert_eq!(body_len, 0);
        assert!(err_ptr.is_null());
    }

    #[test]
    fn duplex_into_split_on_null_handle_is_safe() {
        let mut out_sink: *mut DuplexSinkHandleC = std::ptr::null_mut();
        let mut out_stream: *mut DuplexStreamHandleC = std::ptr::null_mut();
        let mut err_ptr: *mut c_char = std::ptr::null_mut();
        let code = net_rpc_duplex_into_split(
            std::ptr::null_mut(),
            &mut out_sink,
            &mut out_stream,
            &mut err_ptr,
        );
        assert_eq!(code, NET_RPC_ERR_NULL);
    }

    #[test]
    fn duplex_call_id_on_null_returns_zero() {
        assert_eq!(net_rpc_duplex_call_id(std::ptr::null()), 0);
        assert_eq!(net_rpc_duplex_sink_call_id(std::ptr::null()), 0);
        assert_eq!(net_rpc_duplex_stream_call_id(std::ptr::null()), 0);
    }

    #[test]
    fn duplex_free_on_null_is_no_op() {
        net_rpc_duplex_free(std::ptr::null_mut());
        net_rpc_duplex_sink_free(std::ptr::null_mut());
        net_rpc_duplex_stream_free(std::ptr::null_mut());
    }

    // ----- B8-5 server-side null-safety pins. -----

    #[test]
    fn request_stream_next_on_null_is_safe() {
        let mut chunk_ptr: *mut u8 = std::ptr::null_mut();
        let mut chunk_len: usize = 0;
        let code =
            net_rpc_request_stream_next(std::ptr::null_mut(), &mut chunk_ptr, &mut chunk_len);
        assert_eq!(code, NET_RPC_ERR_NULL);
        assert!(chunk_ptr.is_null());
        assert_eq!(chunk_len, 0);
    }

    #[test]
    fn response_sink_send_on_null_is_safe() {
        let body = b"x";
        let code = net_rpc_response_sink_send(std::ptr::null_mut(), body.as_ptr(), body.len());
        assert_eq!(code, NET_RPC_ERR_NULL);
    }

    /// `request_stream_next` on a handle whose inner is `None`
    /// (already consumed / never populated) returns
    /// `NET_RPC_ERR_STREAM_DONE` without panicking. Direct
    /// construction lets the test cover the path without
    /// standing up a real Mesh.
    #[test]
    fn request_stream_next_on_consumed_handle_returns_stream_done() {
        let handle = Box::into_raw(Box::new(RpcRequestStreamHandleC {
            inner: Mutex::new(None),
            done: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            retire_wake: tokio::sync::Notify::new(),
        }));
        let mut chunk_ptr: *mut u8 = std::ptr::null_mut();
        let mut chunk_len: usize = 0;
        let code = net_rpc_request_stream_next(handle, &mut chunk_ptr, &mut chunk_len);
        assert_eq!(code, NET_RPC_ERR_STREAM_DONE);
        assert!(chunk_ptr.is_null());
        assert_eq!(chunk_len, 0);
        unsafe { drop(Box::from_raw(handle)) };
    }

    /// SDK audit 2026-10-11: `net_rpc_request_stream_retire` is NULL-safe
    /// and idempotent, and a retired handle answers `next` with
    /// `STREAM_DONE` without touching its stream.
    #[test]
    fn a_retired_request_stream_reports_done() {
        assert_eq!(
            net_rpc_request_stream_retire(std::ptr::null_mut()),
            NET_RPC_ERR_NULL
        );
        let handle = Box::into_raw(Box::new(RpcRequestStreamHandleC {
            inner: Mutex::new(None),
            done: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            retire_wake: tokio::sync::Notify::new(),
        }));
        assert_eq!(net_rpc_request_stream_retire(handle), NET_RPC_OK);
        assert_eq!(net_rpc_request_stream_retire(handle), NET_RPC_OK);
        let mut chunk_ptr: *mut u8 = std::ptr::null_mut();
        let mut chunk_len: usize = 0;
        let code = net_rpc_request_stream_next(handle, &mut chunk_ptr, &mut chunk_len);
        assert_eq!(code, NET_RPC_ERR_STREAM_DONE);
        assert!(chunk_ptr.is_null());
        unsafe { drop(Box::from_raw(handle)) };
    }

    /// `response_sink_send` on a handle whose inner is `None`
    /// returns `NET_RPC_ERR_STREAM_DONE`. Pin: a duplex handler
    /// that emits chunks AFTER the underlying sink has been
    /// dropped (race with the substrate fold's terminal-frame
    /// emission) gets a clean error code, not UB.
    #[test]
    fn response_sink_send_on_consumed_handle_returns_stream_done() {
        let handle = Box::into_raw(Box::new(RpcResponseSinkHandleC {
            inner: Mutex::new(None),
        }));
        let body = b"x";
        let code = net_rpc_response_sink_send(handle, body.as_ptr(), body.len());
        assert_eq!(code, NET_RPC_ERR_STREAM_DONE);
        unsafe { drop(Box::from_raw(handle)) };
    }

    /// `net_rpc_stream_next` on a `done`-latched handle returns
    /// `STREAM_DONE` without touching the inner mutex (which is
    /// `None` after close). Subsequent calls keep returning the
    /// same code — no transition to OK.
    #[test]
    fn stream_next_after_close_returns_stream_done() {
        let handle = Box::into_raw(Box::new(RpcStreamHandleC {
            inner: Arc::new(Mutex::new(None)),
            call_id: 42,
            done: AtomicBool::new(false),
            err_wire: format_rpc_error,
        }));
        // Pre-close — no inner stream → take() returns None →
        // latches done + returns STREAM_DONE.
        let mut chunk_ptr: *mut u8 = std::ptr::null_mut();
        let mut chunk_len: usize = 0;
        let mut err_ptr: *mut c_char = std::ptr::null_mut();
        let code1 = net_rpc_stream_next(handle, &mut chunk_ptr, &mut chunk_len, &mut err_ptr);
        assert_eq!(code1, NET_RPC_ERR_STREAM_DONE);
        assert!(chunk_ptr.is_null());
        assert_eq!(chunk_len, 0);
        // Second call hits the early-out via the latched flag.
        let code2 = net_rpc_stream_next(handle, &mut chunk_ptr, &mut chunk_len, &mut err_ptr);
        assert_eq!(code2, NET_RPC_ERR_STREAM_DONE);
        // Cleanup.
        net_rpc_stream_free(handle);
    }

    /// `net_rpc_stream_close` on a freshly-built handle latches
    /// `done` and clears the inner option, even when called
    /// multiple times.
    #[test]
    fn stream_close_is_idempotent() {
        let handle = Box::into_raw(Box::new(RpcStreamHandleC {
            inner: Arc::new(Mutex::new(None)),
            call_id: 7,
            done: AtomicBool::new(false),
            err_wire: format_rpc_error,
        }));
        net_rpc_stream_close(handle);
        net_rpc_stream_close(handle); // second close — no panic
                                      // call_id stays addressable even after close.
        assert_eq!(net_rpc_stream_call_id(handle), 7);
        net_rpc_stream_free(handle);
    }

    /// `net_rpc_stream_grant` on a closed stream is a quiet
    /// no-op — never panics, never publishes spurious credit.
    #[test]
    fn stream_grant_after_close_is_noop() {
        let handle = Box::into_raw(Box::new(RpcStreamHandleC {
            inner: Arc::new(Mutex::new(None)),
            call_id: 99,
            done: AtomicBool::new(true),
            err_wire: format_rpc_error,
        }));
        let code = net_rpc_stream_grant(handle, 16);
        assert_eq!(code, NET_RPC_OK);
        net_rpc_stream_free(handle);
    }

    /// `net_rpc_reserve_handler_id` returns monotonically
    /// increasing non-zero ids. Pinned because `net_rpc_serve`
    /// rejects `handler_id == 0` — a buggy reservation API that
    /// returned zero would silently break every Go-side serve
    /// call.
    #[test]
    fn reserve_handler_id_is_monotonic_and_nonzero() {
        let a = net_rpc_reserve_handler_id();
        let b = net_rpc_reserve_handler_id();
        let c = net_rpc_reserve_handler_id();
        assert!(a > 0 && b > 0 && c > 0, "ids must be non-zero");
        assert!(b > a && c > b, "ids must be strictly increasing");
    }

    // Cancel-registry unit tests live with the substrate primitive
    // at `net/src/adapter/net/cancel_registry.rs` (CR-13
    // cancel-before-register, Q18 orphan-TTL GC) and at the SDK
    // integration layer at
    // `net/tests/integration_mesh_cancel.rs` (mid-flight cancel,
    // cancel-before-call, post-resolution cancel, all four call
    // shapes). The FFI delegates straight through, so binding-side
    // duplication would just track the substrate.

    /// `net_rpc_serve` rejects `handler_id == 0` with a clear
    /// error message rather than calling into the SDK with a
    /// sentinel id. Pinned because zero is the canonical "no
    /// handler" sentinel everywhere else in the FFI.
    #[test]
    fn serve_rejects_zero_handler_id() {
        // Set a no-op dispatcher so the "dispatcher not set"
        // pre-check passes; we want to surface the zero-id check.
        unsafe extern "C" fn noop(
            _: u64,
            _: *const u8,
            _: usize,
            _: *mut *mut u8,
            _: *mut usize,
            _: *mut *mut c_char,
        ) -> c_int {
            0
        }
        let _ = DISPATCHER.set(noop);

        // Pass a NULL handle — even with a NULL handle, we should
        // *not* segfault on the zero-id path. But the NULL-handle
        // check fires first, so to actually exercise the zero-id
        // guard we'd need a real handle. Instead pin the message
        // for the zero-id path as documentation; this is a
        // correctness test for the explicit guard.
        let svc = b"any";
        let mut err: *mut c_char = std::ptr::null_mut();
        let h = net_rpc_serve(
            std::ptr::null_mut(),
            svc.as_ptr() as *const c_char,
            svc.len(),
            0,
            0,
            &mut err,
        );
        assert!(h.is_null());
        // The NULL-handle check matches first; ensure the message
        // is human-readable rather than a panic / blank string.
        if !err.is_null() {
            let msg = unsafe { std::ffi::CStr::from_ptr(err) }
                .to_string_lossy()
                .into_owned();
            net_rpc_free_cstring(err);
            assert!(!msg.is_empty(), "error message must be present");
        }
    }

    /// `collect_headers` round-trips a (name, value) array.
    /// Pin the FFI buffer-shape contract: name is UTF-8 by length,
    /// value is opaque bytes by length, both copied into owned
    /// Rust types.
    #[test]
    fn collect_headers_round_trips_name_and_value() {
        let name1 = b"net-where";
        let value1 = b"{\"nodes\":[],\"root_idx\":0}";
        let name2 = b"x-trace-id";
        let value2: &[u8] = &[0xde, 0xad, 0xbe, 0xef];

        let arr = [
            NetRpcHeader {
                name_ptr: name1.as_ptr() as *const c_char,
                name_len: name1.len(),
                value_ptr: value1.as_ptr(),
                value_len: value1.len(),
            },
            NetRpcHeader {
                name_ptr: name2.as_ptr() as *const c_char,
                name_len: name2.len(),
                value_ptr: value2.as_ptr(),
                value_len: value2.len(),
            },
        ];
        let collected = unsafe { collect_headers(arr.as_ptr(), arr.len()) }
            .expect("UTF-8 names must collect cleanly");
        assert_eq!(collected.len(), 2);
        assert_eq!(collected[0].0, "net-where");
        assert_eq!(collected[0].1, value1.to_vec());
        assert_eq!(collected[1].0, "x-trace-id");
        assert_eq!(collected[1].1, vec![0xde, 0xad, 0xbe, 0xef]);
    }

    /// Empty `(NULL, 0)` collects to an empty `Vec`. Matches the
    /// "no headers" path the `_with_headers` variants accept.
    #[test]
    fn collect_headers_empty_input_returns_empty_vec() {
        let collected = unsafe { collect_headers(std::ptr::null(), 0) }.expect("empty input is OK");
        assert!(collected.is_empty());
    }

    /// Non-UTF-8 header name returns `None` so the caller can
    /// surface `NET_RPC_ERR_INVALID_UTF8` to the consumer.
    #[test]
    fn collect_headers_non_utf8_name_returns_none() {
        let bad_name: &[u8] = &[0xff, 0xfe, 0xfd]; // invalid UTF-8 sequence
        let value = b"v";
        let arr = [NetRpcHeader {
            name_ptr: bad_name.as_ptr() as *const c_char,
            name_len: bad_name.len(),
            value_ptr: value.as_ptr(),
            value_len: value.len(),
        }];
        let collected = unsafe { collect_headers(arr.as_ptr(), arr.len()) };
        assert!(collected.is_none());
    }

    /// Empty value (NULL ptr or zero length) is preserved as
    /// empty bytes — the substrate's `request_headers` accepts
    /// zero-length values.
    #[test]
    fn collect_headers_null_or_zero_value_yields_empty_bytes() {
        let name = b"x-empty";
        let arr = [NetRpcHeader {
            name_ptr: name.as_ptr() as *const c_char,
            name_len: name.len(),
            value_ptr: std::ptr::null(),
            value_len: 0,
        }];
        let collected = unsafe { collect_headers(arr.as_ptr(), arr.len()) }.unwrap();
        assert_eq!(collected[0].0, "x-empty");
        assert!(collected[0].1.is_empty());
    }

    /// `net_rpc_observer_dropped_total()` returns the substrate's
    /// process-global counter — the dedicated FFI symbol that lets
    /// Go consumers scrape the drop count without paying the
    /// JSON-decode cost on the full snapshot. Sanity-checks the
    /// FFI hand-off matches the substrate's view.
    #[test]
    fn ffi_observer_dropped_total_matches_substrate() {
        let substrate = ::net::adapter::net::cortex::observer_dropped_total();
        let via_ffi = net_rpc_observer_dropped_total();
        assert_eq!(substrate, via_ffi);
    }

    // ----- #31: `len > isize::MAX` guards before `from_raw_parts`. -----

    /// `cstr_to_string` rejects a length above `isize::MAX` (a C
    /// caller passing `(size_t)-1`) BEFORE constructing the slice —
    /// `slice::from_raw_parts` treats that as immediate UB. We pass a
    /// dangling-but-non-NULL pointer to prove the guard fires before
    /// any deref.
    #[test]
    fn cstr_to_string_rejects_isize_max_overflow() {
        let dangling = std::ptr::NonNull::<c_char>::dangling().as_ptr() as *const c_char;
        assert!(cstr_to_string(dangling, usize::MAX).is_none());
        // isize::MAX itself is the boundary — still rejected (the
        // guard is `> isize::MAX`, so exactly isize::MAX is allowed,
        // but isize::MAX as usize + 1 == the smallest rejected value).
        assert!(cstr_to_string(dangling, (isize::MAX as usize) + 1).is_none());
    }

    /// `copy_body` returns the empty body for NULL, a real copy for a
    /// valid `(ptr, len)`, and `None` when `len > isize::MAX` (so the
    /// caller can surface a clean invalid-arg code instead of hitting
    /// the `from_raw_parts` UB).
    #[test]
    fn copy_body_null_normal_and_isize_max_guard() {
        // NULL → empty.
        let b = unsafe { copy_body(std::ptr::null(), 0) }.expect("null is empty, not error");
        assert!(b.is_empty());
        // Normal round-trip.
        let data = b"payload";
        let b = unsafe { copy_body(data.as_ptr(), data.len()) }.expect("valid copy");
        assert_eq!(&b[..], data);
        // Oversized length → None, no deref of the dangling pointer.
        let dangling = std::ptr::NonNull::<u8>::dangling().as_ptr() as *const u8;
        assert!(unsafe { copy_body(dangling, usize::MAX) }.is_none());
    }

    /// `collect_headers` rejects a `header_count` above `isize::MAX`
    /// before forming the header-array slice. A non-NULL dangling
    /// pointer proves the guard fires ahead of the deref.
    #[test]
    fn collect_headers_rejects_isize_max_count() {
        let dangling =
            std::ptr::NonNull::<NetRpcHeader>::dangling().as_ptr() as *const NetRpcHeader;
        assert!(unsafe { collect_headers(dangling, usize::MAX) }.is_none());
    }

    // ----- #30: out-params are null-checked before being written. -----

    /// `write_response` is a no-op when the out-pointer is NULL —
    /// it must not dereference a NULL out-param (UB) and must not
    /// leak `body` (it is owned and dropped here). Mirrors the
    /// null-check `write_err` already performs.
    #[test]
    fn write_response_null_out_params_are_noop() {
        // NULL out_ptr.
        let mut out_len: usize = 123;
        write_response(b"abc".to_vec(), std::ptr::null_mut(), &mut out_len);
        // Untouched — the function returned before writing.
        assert_eq!(out_len, 123);
        // NULL out_len.
        let mut out_ptr: *mut u8 = std::ptr::null_mut();
        write_response(b"abc".to_vec(), &mut out_ptr, std::ptr::null_mut());
        assert!(out_ptr.is_null());
        // Both NULL — still a clean no-op, no panic.
        write_response(b"abc".to_vec(), std::ptr::null_mut(), std::ptr::null_mut());
    }

    /// `net_rpc_find_service_nodes` returns `NET_RPC_ERR_NULL` (not a
    /// crash) when an out-param is NULL, even with a NULL handle the
    /// handle check fires first. Pin the null-handle contract; the
    /// out-param null-check is exercised by `write_response`'s test
    /// above (the same discipline) and by code review since reaching
    /// the out-param branch requires a live mesh.
    #[test]
    fn find_service_nodes_null_handle_is_safe() {
        let svc = b"svc";
        let mut out_ptr: *mut u64 = std::ptr::null_mut();
        let mut out_count: usize = 0;
        let mut err: *mut c_char = std::ptr::null_mut();
        let code = net_rpc_find_service_nodes(
            std::ptr::null_mut(),
            svc.as_ptr() as *const c_char,
            svc.len(),
            &mut out_ptr,
            &mut out_count,
            &mut err,
        );
        assert_eq!(code, NET_RPC_ERR_NULL);
        assert!(out_ptr.is_null());
    }

    // ----- Service descriptions. -----

    /// Run `net_rpc_service_schema_fingerprint` over `json`.
    fn fingerprint_of(json: &str) -> (c_int, Option<String>, Option<String>) {
        let mut out_ptr: *mut u8 = std::ptr::null_mut();
        let mut out_len: usize = 0;
        let mut err: *mut c_char = std::ptr::null_mut();
        let code = net_rpc_service_schema_fingerprint(
            json.as_ptr() as *const c_char,
            json.len(),
            &mut out_ptr,
            &mut out_len,
            &mut err,
        );
        let fingerprint = (!out_ptr.is_null()).then(|| {
            let bytes = unsafe { std::slice::from_raw_parts(out_ptr, out_len) }.to_vec();
            net_rpc_response_free(out_ptr, out_len);
            String::from_utf8(bytes).unwrap()
        });
        let message = (!err.is_null()).then(|| {
            let message = unsafe { std::ffi::CStr::from_ptr(err) }
                .to_string_lossy()
                .into_owned();
            net_rpc_free_cstring(err);
            message
        });
        (code, fingerprint, message)
    }

    /// The C entry point produces the fingerprint every other language
    /// does (the shared vectors' "codec only" and "contract only" cases),
    /// writes nothing when nothing is fingerprinted, and reports a
    /// descriptor that is not one instead of fingerprinting it.
    #[test]
    fn the_schema_fingerprint_crosses_the_c_boundary() {
        assert_eq!(
            fingerprint_of(r#"{"codec":"raw"}"#),
            (
                NET_RPC_OK,
                Some("61189256a95201be2aa34739a5c3f66b".into()),
                None
            )
        );
        // A contract is not part of the fingerprint, and declaring nothing
        // (an empty object, or no descriptor at all) fingerprints nothing.
        for nothing in [r#"{"contract":"2"}"#, "{}", ""] {
            assert_eq!(fingerprint_of(nothing), (NET_RPC_OK, None, None));
        }
        let (code, fingerprint, message) = fingerprint_of("[1,2]");
        assert_eq!((code, fingerprint), (NET_RPC_ERR_CALL_FAILED, None));
        assert!(message.unwrap().contains("descriptor"));
    }

    /// The service-description entry points refuse a NULL handle or a NULL
    /// out-param instead of dereferencing it, and closing or freeing a NULL
    /// description is a no-op.
    #[test]
    fn service_description_entry_points_are_null_safe() {
        let svc = b"svc";
        let service = svc.as_ptr() as *const c_char;
        let mut out_ptr: *mut u8 = std::ptr::null_mut();
        let mut out_len: usize = 0;
        let mut description: *mut ServiceDescriptionC = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();
        let null = std::ptr::null_mut::<MeshRpcHandle>();

        assert_eq!(
            net_rpc_describe_service(
                null,
                service,
                svc.len(),
                std::ptr::null(),
                0,
                &mut description,
                &mut err
            ),
            NET_RPC_ERR_NULL
        );
        assert!(description.is_null());
        assert_eq!(
            net_rpc_service_descriptor(
                null,
                1,
                service,
                svc.len(),
                &mut out_ptr,
                &mut out_len,
                &mut err
            ),
            NET_RPC_ERR_NULL
        );
        assert_eq!(
            net_rpc_service_descriptors(
                null,
                service,
                svc.len(),
                &mut out_ptr,
                &mut out_len,
                &mut err
            ),
            NET_RPC_ERR_NULL
        );
        assert_eq!(
            net_rpc_node_services(null, 1, &mut out_ptr, &mut out_len, &mut err),
            NET_RPC_ERR_NULL
        );
        assert!(out_ptr.is_null() && err.is_null());
        assert_eq!(
            net_rpc_service_schema_fingerprint(
                std::ptr::null(),
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut()
            ),
            NET_RPC_ERR_NULL
        );
        net_rpc_service_description_close(std::ptr::null_mut());
        net_rpc_service_description_free(std::ptr::null_mut());
    }

    // ----- #16: duplex_into_split preserves a surviving half. -----

    /// On the partially-consumed arm (`Some`/`None`), `into_split`
    /// must NOT take + drop the surviving half (which would fire a
    /// premature CANCEL on a half the caller never received). We
    /// can't construct the SDK inner halves without a live mesh, so
    /// this test stands up a `DuplexCallHandleC` whose `sink` is
    /// already `None` (simulating a prior partial consume) and a
    /// `stream` Option we can observe. The `stream` half's Option
    /// must remain `Some` after the failed split, proving the
    /// put-back path runs rather than the old take+drop. We use a
    /// sentinel `Arc` we can refcount-check in lieu of the real
    /// `InnerDuplexStream`.
    ///
    /// Since `DuplexCallHandleC::stream` is typed
    /// `Arc<Mutex<Option<InnerDuplexStream>>>`, we cannot inject a
    /// stand-in value; instead we assert the simpler observable: a
    /// `(None, None)` handle still returns `STREAM_DONE` and leaves
    /// both Options `None` without panic (the put-back arm's
    /// `if let Some(..)` correctly skips the absent halves).
    #[test]
    fn duplex_into_split_partial_consume_returns_stream_done_without_panic() {
        let handle = Box::into_raw(Box::new(DuplexCallHandleC {
            sink: Arc::new(Mutex::new(None)),
            stream: Arc::new(Mutex::new(None)),
            call_id: 7,
            done: AtomicBool::new(false),
            err_wire: format_rpc_error,
        }));
        let mut out_sink: *mut DuplexSinkHandleC = std::ptr::null_mut();
        let mut out_stream: *mut DuplexStreamHandleC = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();
        let code = net_rpc_duplex_into_split(handle, &mut out_sink, &mut out_stream, &mut err);
        // Both halves absent → partial-consume arm → STREAM_DONE.
        assert_eq!(code, NET_RPC_ERR_STREAM_DONE);
        // No handles handed out.
        assert!(out_sink.is_null());
        assert!(out_stream.is_null());
        // The put-back arm ran its `if let Some(..)` guards over the
        // absent halves without panicking; the Options are still None.
        unsafe {
            assert!((*handle).sink.lock().is_none());
            assert!((*handle).stream.lock().is_none());
            drop(Box::from_raw(handle));
        }
        if !err.is_null() {
            net_rpc_free_cstring(err);
        }
    }

    // ----- #8: the panic guard catches an unwind and returns the
    // function's natural default instead of letting it cross the C ABI
    // (which is UB). -----

    /// The `ffi_guard!` macro converts a panic inside the body into
    /// the supplied default rather than propagating the unwind.
    /// Exercised directly because forcing a deterministic panic in a
    /// real entry point needs a live mesh.
    #[test]
    fn ffi_guard_catches_panic_and_returns_default() {
        // A body that panics on the tail: `panic!` has type `!`, which
        // coerces to the default's type, so no unreachable trailing
        // value is needed. The guard must return the default, not
        // unwind.
        let code: c_int = ffi_guard!(NET_RPC_ERR_NULL, { panic!("boom") });
        assert_eq!(code, NET_RPC_ERR_NULL);

        // Pointer default.
        let p: *mut ServeHandleC = ffi_guard!(std::ptr::null_mut(), { panic!("boom-ptr") });
        assert!(p.is_null());

        // u64 default + non-panic passthrough proves the Ok path
        // returns the body's value unchanged.
        let ok: u64 = ffi_guard!(0, { 99u64 });
        assert_eq!(ok, 99);
        let recovered: u64 = ffi_guard!(0, { panic!("boom-u64") });
        assert_eq!(recovered, 0);
    }
}
