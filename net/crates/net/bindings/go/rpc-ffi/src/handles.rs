//! The shared C-ABI streaming handle types (§4.4 — "types move to a module
//! both `rpc-ffi` and `org-ffi` can name").
//!
//! Both surfaces hand out the SAME opaque handle types: `net_rpc_call_*` and
//! `net_org_call_streaming/_client_stream/_duplex` return
//! [`RpcStreamHandleC`] / [`ClientStreamCallHandleC`] / [`DuplexCallHandleC`],
//! and every consumer drives them through the one `net_rpc_*` operation set
//! (`net_rpc_stream_next`, `net_rpc_client_stream_send`, …). This works
//! because both rlibs are linked into the single `libnet` cdylib
//! (`bindings/go/net-ffi`) — one type, one copy, one set of `static`s. It
//! would NOT work across two cdylibs; that arrangement is exactly what the
//! single-cdylib rule exists to make unrepresentable.
//!
//! The Go wrappers mirror the same sharing: `net_org_call_streaming` returns
//! a `*RpcStream` the public `MeshRpc.CallStreaming` surface also produces,
//! so `streamHandleGuard` and the ctx-cancel watcher are reused verbatim.
//!
//! # Error-wire style ([`ErrWireFn`])
//!
//! The operations that report a midstream failure write ONE message string
//! through `out_err`, and the two surfaces' vocabularies differ on purpose:
//!
//!   - `rpc-ffi` writes the nRPC shape `<kind>: <detail>` (`timeout: …`),
//!     which the Go `parseRpcError` lifts into a typed `*RpcError`.
//!   - `org-ffi` writes the canonical `org:<domain>:<kind>[: <detail>]` wire
//!     (`OrgSdkError::to_wire` — the single source of that vocabulary), which
//!     the Go `parseOrgError` lifts into a typed `*OrgError` with the right
//!     domain. An org stream whose midstream error arrived in the nRPC shape
//!     would classify as `unknown`, silently destroying the rpc-domain
//!     distinction the org error model documents (`include/net_org.h`).
//!
//! So each caller-side handle carries the formatter of the surface that
//! constructed it — set at construction, consulted only on the error path,
//! and impossible to observe on success.

use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use parking_lot::Mutex;

use net::adapter::net::cortex::{RequestStream, RpcResponseSink};
use net::adapter::net::mesh_rpc::{
    ClientStreamCallRaw, DuplexCallRaw, DuplexSink, DuplexStream, RpcError, RpcStream,
};

use crate::handler_threads::HANDLER_THREADS;

/// Formats one midstream [`RpcError`] for the `out_err` out-param of the
/// streaming operations. Supplied by the constructing surface: `rpc-ffi`
/// passes its `format_rpc_error` (the nRPC shape), `org-ffi` passes a
/// formatter over `OrgSdkError::to_wire` (the `org:` shape).
pub type ErrWireFn = fn(RpcError) -> String;

/// Opaque caller-side handle for a streaming-response call. The inner SDK
/// stream sits behind an `Arc<Mutex<Option<..>>>` so:
///   - `close()` can `take()` the stream (which fires CANCEL via the SDK's
///     `Drop` impl) and remain idempotent.
///   - `next()` locks, polls, and re-stores `Some(stream)` until the stream
///     terminates.
///
/// Once `close()` runs OR the stream has yielded its terminal item,
/// subsequent `next()` calls return `NET_RPC_ERR_STREAM_DONE`.
pub struct RpcStreamHandleC {
    pub inner: Arc<Mutex<Option<RpcStream>>>,
    /// Mirrors the SDK's `RpcStream::call_id`. Captured at construction so
    /// the diagnostic accessor doesn't need to re-acquire the mutex.
    pub call_id: u64,
    /// `true` once a terminal item (clean end OR error) has been observed.
    /// Latched separately from the `Option` so we don't re-take the inner
    /// stream just to check this state.
    pub done: AtomicBool,
    /// This surface's error-wire vocabulary. See the module doc.
    pub err_wire: ErrWireFn,
}

impl RpcStreamHandleC {
    /// Wrap a freshly opened stream. `call_id` is captured here.
    pub fn new(stream: RpcStream, err_wire: ErrWireFn) -> Self {
        let call_id = stream.call_id();
        Self {
            inner: Arc::new(Mutex::new(Some(stream))),
            call_id,
            done: AtomicBool::new(false),
            err_wire,
        }
    }

    /// Render one midstream error in this handle's wire vocabulary.
    pub fn format_err(&self, e: RpcError) -> String {
        (self.err_wire)(e)
    }
}

/// Opaque caller-side handle for a client-streaming call.
///
/// The inner `ClientStreamCallRaw` is held inside an `Option` behind a
/// `Mutex` so the state machine (`JustOpened` → `Sending` → `Finishing` →
/// `Done`) can be driven across multiple FFI calls without re-entry hazards.
/// `finish` `take()`s the inner value permanently; subsequent `send` /
/// `finish` calls observe `None` and return `NET_RPC_ERR_STREAM_DONE`.
///
/// `call_id` is captured at construction so `net_rpc_client_stream_call_id`
/// doesn't need to lock the mutex. `done` is the same latch as
/// [`RpcStreamHandleC`].
pub struct ClientStreamCallHandleC {
    pub inner: Arc<Mutex<Option<ClientStreamCallRaw>>>,
    pub call_id: u64,
    pub done: AtomicBool,
    /// This surface's error-wire vocabulary. See the module doc.
    pub err_wire: ErrWireFn,
}

impl ClientStreamCallHandleC {
    /// Wrap a freshly opened call. `call_id` is captured here.
    pub fn new(call: ClientStreamCallRaw, err_wire: ErrWireFn) -> Self {
        let call_id = call.call_id();
        Self {
            inner: Arc::new(Mutex::new(Some(call))),
            call_id,
            done: AtomicBool::new(false),
            err_wire,
        }
    }

    /// Render one midstream error in this handle's wire vocabulary.
    pub fn format_err(&self, e: RpcError) -> String {
        (self.err_wire)(e)
    }
}

/// Opaque caller-side handle for a duplex call (combined send + receive).
/// Mirrors [`RpcStreamHandleC`]` shape: the two halves behind mutexes, with a
/// captured `call_id` and a `done` latch.
///
/// **Auto-split.** The combined `DuplexCallRaw` is split at construction into
/// a `DuplexSink` and a `DuplexStream`, so concurrent send + recv from Go (the
/// primary duplex use case) do NOT contend on the same mutex. Both halves
/// share the underlying `Arc<DuplexInner>`, so CANCEL-on-Drop semantics are
/// preserved: the wire CANCEL fires only after both halves have been dropped
/// without a clean close.
pub struct DuplexCallHandleC {
    pub sink: Arc<Mutex<Option<DuplexSink>>>,
    pub stream: Arc<Mutex<Option<DuplexStream>>>,
    pub call_id: u64,
    pub done: AtomicBool,
    /// This surface's error-wire vocabulary. See the module doc.
    pub err_wire: ErrWireFn,
}

impl DuplexCallHandleC {
    /// Wrap a freshly opened call, auto-splitting it into the two halves.
    pub fn new(call: DuplexCallRaw, err_wire: ErrWireFn) -> Self {
        let call_id = call.call_id();
        let (sink, stream) = call.into_split();
        Self {
            sink: Arc::new(Mutex::new(Some(sink))),
            stream: Arc::new(Mutex::new(Some(stream))),
            call_id,
            done: AtomicBool::new(false),
            err_wire,
        }
    }

    /// Render one midstream error in this handle's wire vocabulary.
    pub fn format_err(&self, e: RpcError) -> String {
        (self.err_wire)(e)
    }
}

/// Opaque caller-side handle for the send-half of a split duplex call.
/// Constructed by `net_rpc_duplex_into_split`. `sink_finish` consumes the
/// inner sink.
pub struct DuplexSinkHandleC {
    pub inner: Arc<Mutex<Option<DuplexSink>>>,
    pub call_id: u64,
    pub done: AtomicBool,
    /// This surface's error-wire vocabulary. See the module doc.
    pub err_wire: ErrWireFn,
}

impl DuplexSinkHandleC {
    /// Wrap one half of a split duplex call. Used by `net_rpc_duplex_into_split`.
    pub fn new(sink: DuplexSink, call_id: u64, err_wire: ErrWireFn) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(sink))),
            call_id,
            done: AtomicBool::new(false),
            err_wire,
        }
    }

    /// Render one midstream error in this handle's wire vocabulary.
    pub fn format_err(&self, e: RpcError) -> String {
        (self.err_wire)(e)
    }
}

/// Opaque caller-side handle for the receive-half of a split duplex call.
/// Constructed by `net_rpc_duplex_into_split`. Drains chunks via
/// `_stream_next` until terminal End / Error.
pub struct DuplexStreamHandleC {
    pub inner: Arc<Mutex<Option<DuplexStream>>>,
    pub call_id: u64,
    pub done: AtomicBool,
    /// This surface's error-wire vocabulary. See the module doc.
    pub err_wire: ErrWireFn,
}

impl DuplexStreamHandleC {
    /// Wrap one half of a split duplex call. Used by `net_rpc_duplex_into_split`.
    pub fn new(stream: DuplexStream, call_id: u64, err_wire: ErrWireFn) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(stream))),
            call_id,
            done: AtomicBool::new(false),
            err_wire,
        }
    }

    /// Render one midstream error in this handle's wire vocabulary.
    pub fn format_err(&self, e: RpcError) -> String {
        (self.err_wire)(e)
    }
}

/// The join-failure stand-in for [`spawn_handler_thread`]: displays like the
/// `JoinError` it replaces. A handler thread that dies without delivering a
/// result (a panic past Go's recover, or an OS-level thread failure) is one
/// class at this boundary.
pub struct HandlerJoinError(());

impl std::fmt::Display for HandlerJoinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the handler could not run, or ended without a result")
    }
}

/// Run one Go handler callback on an OS thread it has TO ITSELF while it runs
/// — deliberately NOT `tokio::task::spawn_blocking` — and expose exactly the
/// `Result<T, HandlerJoinError>` join shape the handler bridges match on.
///
/// Why not the blocking pool: Go stream handlers RE-ENTER this library from
/// inside the callback (`net_rpc_request_stream_next` /
/// `net_rpc_response_sink_send` — the documented drain pattern), and the
/// blocking entry points drive their futures with `block_on`, which ABORTS
/// the process when called from inside a tokio runtime context (the
/// deliberate fail-loud at every FFI `block_on`). A blocking-pool thread HAS
/// that context entered; these threads do not, so the exact `block_on`
/// that works from the caller's goroutine works here. A unary handler that
/// merely calls back into another call verb needs the same property.
///
/// Threads are reused between calls and limited in number; see
/// `handler_threads`. A call past the limit gets the join failure.
///
/// A handler that outlives the caller's timeout keeps running to completion
/// (as `spawn_blocking` did — neither can be aborted mid-callback); the
/// bridge reports the timeout and the operator's monitoring catches a
/// runaway.
pub fn spawn_handler_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> impl Future<Output = Result<T, HandlerJoinError>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let started = HANDLER_THREADS.run(Box::new(move || {
        let _ = tx.send(work());
    }));
    async move {
        if !started {
            // At the limit, or the OS refused a thread — surface the same
            // join failure rather than half-registering a call.
            return Err(HandlerJoinError(()));
        }
        rx.await.map_err(|_| HandlerJoinError(()))
    }
}

/// A per-call handle owned by the closure a handler thread runs.
///
/// The bridges build the request-stream / response-sink handles, then hand
/// the dispatcher their raw pointers on a fresh thread
/// ([`spawn_handler_thread`]). They used to carry only the address (a
/// `usize`) into the closure and free the box at the end of the closure's
/// body, so when the OS refused the thread the never-run closure dropped an
/// integer and leaked both handles, with their request/response channels
/// (bug audit 2026-11-14 GOFFI-04). This owns the box instead: the worker
/// frees it where it always did (by dropping it), and a closure that never
/// runs frees it on drop.
pub struct ThreadOwned<T>(*mut T);

// SAFETY: a `ThreadOwned` is created by its bridge, moved once into the
// handler thread's closure, and only touched there (or dropped unrun with
// the closure). Nothing else holds the pointer while it is live, so moving
// it to the handler thread is a plain ownership transfer; the address was
// already crossing the same boundary as a `usize`.
unsafe impl<T> Send for ThreadOwned<T> {}

impl<T> ThreadOwned<T> {
    /// Box `value` and own it.
    pub fn new(value: T) -> Self {
        Self(Box::into_raw(Box::new(value)))
    }

    /// The raw pointer the dispatcher borrows. Valid until `self` drops.
    pub fn as_ptr(&self) -> *mut T {
        self.0
    }
}

impl<T> Drop for ThreadOwned<T> {
    fn drop(&mut self) {
        // SAFETY: `self.0` came from `Box::into_raw` in `new` and is freed
        // only here, once.
        unsafe { drop(Box::from_raw(self.0)) };
    }
}

/// Per-call opaque handle wrapping the SDK's `RequestStream`. The handler
/// pulls request chunks via `net_rpc_request_stream_next` until it sees
/// `STREAM_DONE`.
///
/// Lifetime is bounded by the dispatcher call — Rust constructs the handle,
/// passes it to the Go dispatcher, and frees it after the dispatcher
/// returns. The Go side MUST NOT call any `_free` on this handle.
///
/// Shared by the unary nRPC shape dispatchers and the org shape dispatchers
/// (`net_org_set_*_handler_dispatcher`): the fn types differ only in the
/// leading `*const NetOrgCaller`, never in the handle types.
pub struct RpcRequestStreamHandleC {
    pub inner: Mutex<Option<RequestStream>>,
    pub done: AtomicBool,
    /// Set by `net_rpc_request_stream_retire`: the dispatcher is about to
    /// return, so every `next` — parked or future — must end now.
    pub retired: AtomicBool,
    /// Wakes a `next` parked on the stream when the handle is retired.
    pub retire_wake: tokio::sync::Notify,
}

impl RpcRequestStreamHandleC {
    /// Wrap one per-call request stream for the dispatcher's lifetime.
    pub fn new(requests: RequestStream) -> Self {
        Self {
            inner: Mutex::new(Some(requests)),
            done: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            retire_wake: tokio::sync::Notify::new(),
        }
    }
}

/// Per-call opaque handle wrapping the SDK's `RpcResponseSink`. Used by
/// streaming and duplex handlers to emit response chunks. Same lifetime
/// contract as [`RpcRequestStreamHandleC`] — Rust owns, Go borrows for the
/// dispatcher call.
pub struct RpcResponseSinkHandleC {
    pub inner: Mutex<Option<RpcResponseSink>>,
}

impl RpcResponseSinkHandleC {
    /// Wrap one per-call response sink for the dispatcher's lifetime.
    pub fn new(responses: RpcResponseSink) -> Self {
        Self {
            inner: Mutex::new(Some(responses)),
        }
    }
}

#[cfg(test)]
mod thread_owned_tests {
    use super::ThreadOwned;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct Counted(Arc<AtomicUsize>);

    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Bug audit 2026-11-14 GOFFI-04: when the OS refused the handler
    /// thread, the never-run closure dropped only an address and leaked the
    /// per-call handles. A closure owning a `ThreadOwned` frees it whether
    /// it runs or not, exactly once.
    #[test]
    fn a_handle_owned_by_a_handler_closure_is_freed_whether_or_not_it_runs() {
        let drops = Arc::new(AtomicUsize::new(0));
        let owned = ThreadOwned::new(Counted(drops.clone()));
        let work = move || {
            let _borrowed = owned.as_ptr();
            drop(owned);
        };
        drop(work); // the thread was refused: the closure never ran
        assert_eq!(drops.load(Ordering::SeqCst), 1, "an unrun closure frees");

        let owned = ThreadOwned::new(Counted(drops.clone()));
        let work = move || {
            let _borrowed = owned.as_ptr();
            drop(owned);
        };
        std::thread::spawn(work).join().unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 2, "a run closure frees once");
    }
}
