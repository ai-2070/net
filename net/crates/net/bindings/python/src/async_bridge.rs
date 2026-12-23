//! Bridge between Rust async (tokio) and Python asyncio coroutines.
//!
//! Public surface:
//! - [`init`] sets up `pyo3_async_runtimes::tokio` with a
//!   process-static multi-thread runtime; called once from the
//!   `_net` pymodule init.
//! - [`runtime`] returns a handle to that runtime so other binding
//!   sites that need to spawn / `block_on` can share it instead of
//!   constructing their own.
//! - [`await_with_cancel`] wraps a substrate call's future in a
//!   Python awaitable whose asyncio cancellation propagates to
//!   `MeshNode::cancel(token)` via the v3 substrate primitive.
//!
//! T1+ slices ([`AsyncMeshRpc`](..)) build atop this with the
//! per-shape Async classes.

// `Arc` and the pyo3 prelude are unconditional: `await_substrate` /
// `await_with_notify` (and their guards) compile in every feature
// combination — a no-`net` build (e.g. `consent`-only) still needs them.
use std::sync::Arc;
use std::sync::OnceLock;
use tokio::runtime::Runtime;

use pyo3::prelude::*;

#[cfg(feature = "net")]
use ::net::adapter::net::MeshNode;
#[cfg(feature = "net")]
use pyo3::types::PyBytes;

/// Process-global tokio runtime shared between sync `block_on`
/// call sites (the existing pyo3 bindings) and async
/// `future_into_py` call sites (the new `Async*` classes landing
/// in waves T1+).
///
/// Held by value (not `Arc<GuardedRuntime>`) because
/// `pyo3_async_runtimes::tokio::init_with_runtime` takes a
/// `&Runtime` reference whose lifetime must outlive every
/// awaitable the bridge ever returns — process-static is the
/// simplest correct lifetime.
static RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// `Python::attach` for a callback that Rust calls synchronously, possibly on
/// an async worker: a daemon's `process` runs in whatever task delivered the
/// event. The worker's other tasks (ingress, heartbeats, resends) move to
/// another thread while this one waits for the GIL and runs Python code.
///
/// `block_in_place` does that, and panics on a current-thread runtime, where
/// there is no other thread to move them to.
#[cfg(any(feature = "compute", feature = "meshos"))]
pub fn attach_off_worker<R>(f: impl for<'py> FnOnce(Python<'py>) -> R) -> R {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|rt| rt.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(|| Python::attach(f)),
        _ => Python::attach(f),
    }
}

/// Initialize the async bridge. Called once from the `_net`
/// pymodule init; subsequent calls are no-ops (the `OnceLock`
/// guard short-circuits).
///
/// Builds a multi-thread tokio runtime with `net-py-async` worker
/// names and hands the reference to `pyo3_async_runtimes` so
/// `future_into_py(py, fut)` from any later site spawns onto this
/// runtime. The same runtime is also surfaced via [`runtime`] for
/// bindings that previously constructed their own per-instance
/// runtime; T1+ slices will migrate those to share this one.
pub fn init() -> Result<(), std::io::Error> {
    if RUNTIME.get().is_some() {
        return Ok(());
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("net-py-async")
        .build()?;
    // OnceLock::set is fallible on race; if a sibling thread won,
    // discard ours and use theirs. Either way the bridge sees a
    // valid runtime.
    let _ = RUNTIME.set(rt);
    let rt_ref = RUNTIME.get().expect("just set");
    pyo3_async_runtimes::tokio::init_with_runtime(rt_ref)
        .expect("init_with_runtime guarded by OnceLock");
    Ok(())
}

/// Handle to the process-static async runtime. `None` if [`init`]
/// has not been called — should never happen in practice because
/// the pymodule init calls [`init`] before any user code runs.
#[allow(dead_code)] // T1+ slices consume this.
pub fn runtime() -> Option<tokio::runtime::Handle> {
    RUNTIME.get().map(|rt| rt.handle().clone())
}

// ============================================================================
// Server-side dispatcher event loop.
//
// `pyo3_async_runtimes::tokio::into_future(coro)` calls
// `asyncio.ensure_future` via the bridge's *current* TaskLocals — the
// event loop that drives Rust→Python coroutine bridging. Locals are
// installed by `future_into_py` for the Python→Rust direction (a
// Python caller awaiting a Rust future), but server-handler dispatch
// runs in the reverse direction: a substrate tokio worker calls into
// Python and needs to drive an `async def` handler to completion.
// There's no Python loop running on the tokio worker — calling
// `into_future` from there raises `RuntimeError: no running event loop`.
//
// Fix: spin a single daemon Python thread that runs an asyncio event
// loop forever, and surface it as `TaskLocals` via
// `dispatcher_locals(py)`. `PyAsyncRpcHandler` then dispatches the
// handler coroutine through `into_future_with_locals(&locals, coro)`,
// which `call_soon_threadsafe`s onto the dispatcher loop. The
// dispatcher thread runs the coroutine; the Rust future resolves when
// the coroutine returns or raises.
//
// **Single-loop footgun.** All dispatched handler coroutines share
// one event loop. A handler that calls blocking Python code
// (`time.sleep`, `requests.get`, raw `socket.recv`, etc.) stalls
// every other in-flight handler. Handlers MUST stay cooperative —
// `await asyncio.sleep(...)`, `await aiohttp_session.get(...)`,
// etc. Sync I/O belongs in a `loop.run_in_executor(None, blocking_fn)`
// call so the dispatcher thread keeps draining its task queue.
// ============================================================================

#[cfg(feature = "net")]
static DISPATCHER_LOOP: OnceLock<pyo3::Py<pyo3::PyAny>> = OnceLock::new();

/// Lazily spawn the daemon dispatcher thread and return its
/// `TaskLocals`. Idempotent — subsequent calls return the same
/// loop. First call boots a Python `threading.Thread` whose target
/// runs `asyncio.run_forever()` on a fresh event loop.
#[cfg(feature = "net")]
#[allow(dead_code)] // Consumed by mesh_rpc.rs async-handler bridges.
pub fn dispatcher_locals(py: Python<'_>) -> PyResult<pyo3_async_runtimes::TaskLocals> {
    if let Some(loop_) = DISPATCHER_LOOP.get() {
        return Ok(pyo3_async_runtimes::TaskLocals::new(loop_.bind(py).clone()));
    }
    // First call — boot the dispatcher thread. The script creates
    // a fresh event loop, schedules `run_forever` on a daemon
    // thread, and exposes the loop on the script's globals so we
    // can fish it back out into Rust.
    let globals = pyo3::types::PyDict::new(py);
    py.run(
        c"\
import asyncio
import threading
_loop = asyncio.new_event_loop()
def _runner():
    asyncio.set_event_loop(_loop)
    _loop.run_forever()
threading.Thread(
    target=_runner,
    daemon=True,
    name='net-py-async-dispatcher',
).start()
",
        Some(&globals),
        None,
    )?;
    let loop_bound = globals.get_item("_loop")?.ok_or_else(|| {
        pyo3::exceptions::PyRuntimeError::new_err(
            "dispatcher_locals: _loop not captured by bootstrap script",
        )
    })?;
    let loop_obj: pyo3::Py<pyo3::PyAny> = loop_bound.clone().unbind();
    // OnceLock::set is fallible on race; if a sibling thread won,
    // discard ours (its loop is fine too — both run forever and
    // dispatch coroutines the same way).
    let _ = DISPATCHER_LOOP.set(loop_obj);
    let stored = DISPATCHER_LOOP.get().expect("just set");
    Ok(pyo3_async_runtimes::TaskLocals::new(
        stored.bind(py).clone(),
    ))
}

// ============================================================================
// run_handler_coro — cancel-propagating coroutine dispatch.
//
// Two properties the `async def` handler bridges need:
//
// **Dropping the Rust future cancels the coroutine.** A substrate CANCEL
// frame on the caller side drops our handler future; with
// `pyo3_async_runtimes::into_future_with_locals` the dispatched coroutine
// would keep running to natural completion, a zombie that never sees
// `asyncio.CancelledError`. So the coroutine is submitted through
// `asyncio.run_coroutine_threadsafe`, which returns a
// `concurrent.futures.Future` whose `.cancel()` is thread-safe, and a RAII
// guard fires it if the Rust future goes away first.
//
// **No async worker ever waits for the GIL.** The workers that poll handler
// futures also run ingress, heartbeats and retransmits, and any Python code
// that holds the GIL (a pure-Python loop, a C extension that never releases
// it) would stall all of those with it. Starting the coroutine therefore
// happens on a blocking thread, and its result is converted inside the
// done-callback, on the dispatcher thread, which holds the GIL already.
// ============================================================================

/// Why a handler coroutine produced no value.
#[cfg(feature = "net")]
pub enum CoroFailure<E> {
    /// `start` failed (or declined), so no coroutine exists.
    Start(E),
    /// The coroutine could not be put on the dispatcher loop: the loop
    /// failed to boot, or `start` returned something else than a coroutine.
    Dispatch(PyErr),
    /// The coroutine raised, or was cancelled.
    Raised(PyErr),
}

/// Start a Python handler coroutine and await its converted result, without
/// taking the GIL on the calling async worker.
///
/// `start` runs on a blocking thread and returns the coroutine. `finish` runs
/// exactly where the outcome is known, under the GIL, and turns it into a
/// plain Rust value. It must be cheap: for a coroutine that ran, it executes
/// on the dispatcher thread every handler coroutine shares.
///
/// `Err` means the outcome was lost (a panic, or a dispatcher loop that went
/// away). Dropping the returned future cancels the coroutine, including one
/// still being started.
#[cfg(feature = "net")]
pub async fn run_handler_coro<T, E, S, F>(start: S, finish: F) -> Result<T, String>
where
    T: Send + 'static,
    E: 'static,
    S: FnOnce(Python<'_>) -> Result<Py<PyAny>, E> + Send + 'static,
    F: FnOnce(Python<'_>, Result<Py<PyAny>, CoroFailure<E>>) -> T + Send + 'static,
{
    let (tx, rx) = tokio::sync::oneshot::channel::<T>();
    // If this future is dropped while the blocking task still runs, tokio
    // drops the task's output when it ends, and that output is the guard.
    let mut guard = tokio::task::spawn_blocking(move || {
        Python::attach(|py| {
            let coro = match start(py) {
                Ok(coro) => coro,
                Err(e) => {
                    let _ = tx.send(finish(py, Err(CoroFailure::Start(e))));
                    return None;
                }
            };
            // Whoever learns the outcome first takes the slot.
            let slot = Arc::new(parking_lot::Mutex::new(Some((tx, finish))));
            let slot_cb = slot.clone();
            let done = move |py: Python<'_>, result: PyResult<Py<PyAny>>| {
                // Release the lock before `finish` runs Python code.
                let taken = slot_cb.lock().take();
                if let Some((tx, finish)) = taken {
                    let _ = tx.send(finish(py, result.map_err(CoroFailure::Raised)));
                }
            };
            match submit_coro(py, coro, done) {
                Ok(guard) => Some(guard),
                Err(e) => {
                    let taken = slot.lock().take();
                    if let Some((tx, finish)) = taken {
                        let _ = tx.send(finish(py, Err(CoroFailure::Dispatch(e))));
                    }
                    None
                }
            }
        })
    })
    .await
    .map_err(|e| format!("starting the handler panicked: {e}"))?;

    let result = rx
        .await
        .map_err(|_| "async handler dispatcher channel closed before result".to_string());
    // Resolved: disarm the guard so its Drop doesn't fire a redundant
    // `.cancel()` on a finished future.
    if let Some(guard) = guard.as_mut() {
        guard.cf_future.take();
    }
    result
}

/// Put `coro` on the dispatcher loop and have `done` called once with its
/// outcome. The returned guard cancels the coroutine when dropped.
#[cfg(feature = "net")]
fn submit_coro(
    py: Python<'_>,
    coro: Py<PyAny>,
    done: impl Fn(Python<'_>, PyResult<Py<PyAny>>) + Send + Sync + 'static,
) -> PyResult<CoroCancelGuard> {
    let locals = dispatcher_locals(py)?;
    let asyncio = py.import("asyncio")?;
    let cf_future = asyncio
        .getattr("run_coroutine_threadsafe")?
        .call1((coro, locals.event_loop(py)))?;
    // The coroutine is running from here on, so the guard is armed before
    // anything else can fail.
    let guard = CoroCancelGuard {
        cf_future: Some(cf_future.clone().unbind()),
    };
    let callback = pyo3::types::PyCFunction::new_closure(
        py,
        None,
        None,
        move |args: &Bound<'_, pyo3::types::PyTuple>, _kwargs| -> PyResult<()> {
            let fut = args.get_item(0)?;
            done(args.py(), drain_cf_future(&fut));
            Ok(())
        },
    )?;
    cf_future.call_method1("add_done_callback", (callback,))?;
    Ok(guard)
}

/// Drain a `concurrent.futures.Future` into a Rust `PyResult`.
/// - `cancelled()` → `RuntimeError("…cancelled")`
/// - `exception()` returns a non-None exception → `PyErr::from_value(exc)`
/// - `result()` is the success value.
#[cfg(feature = "net")]
fn drain_cf_future(fut: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
    if fut.call_method0("cancelled")?.is_truthy()? {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "async handler coroutine was cancelled",
        ));
    }
    let exc = fut.call_method0("exception")?;
    if !exc.is_none() {
        return Err(PyErr::from_value(exc));
    }
    let value = fut.call_method0("result")?;
    Ok(value.unbind())
}

/// RAII guard that schedules `cf_future.cancel()` if the dispatched
/// future is dropped before the done-callback populates the oneshot.
/// `concurrent.futures.Future.cancel()` is thread-safe and routes
/// through `call_soon_threadsafe(task.cancel)` on the dispatcher loop.
#[cfg(feature = "net")]
struct CoroCancelGuard {
    cf_future: Option<Py<PyAny>>,
}

#[cfg(feature = "net")]
impl Drop for CoroCancelGuard {
    fn drop(&mut self) {
        let Some(fut) = self.cf_future.take() else {
            return;
        };
        let cancel = CancelOnDrop(fut);
        // Usually dropped by an async worker, which must not wait for the
        // GIL. The cancel is itself a drop, so a runtime that is shutting
        // down and refuses the task still runs it, here.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(move || drop(cancel));
        }
    }
}

/// Cancels the `concurrent.futures.Future` it holds when dropped.
#[cfg(feature = "net")]
struct CancelOnDrop(Py<PyAny>);

#[cfg(feature = "net")]
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        Python::attach(|py| {
            // Best-effort: if cancel() raises (e.g. interpreter shutdown
            // mid-drop), there's nothing useful to do.
            let _ = self.0.bind(py).call_method0("cancel");
        });
    }
}

// ============================================================================
// await_with_cancel — substrate-cancel-aware future_into_py
// ============================================================================

/// Wrap a substrate call's future in a Python awaitable whose
/// `asyncio.Task.cancel()` propagates to
/// [`MeshNode::cancel(token)`][cancel] via the v3 substrate
/// primitive. The closure receives the freshly-minted cancel
/// token; populate `opts.cancel_token = Some(token)` on the
/// call's `CallOptions` before kicking off the underlying
/// `node.call(...)` / `node.call_streaming(...)` etc.
///
/// Semantics:
/// - Future resolves normally → cancel guard disarms; the
///   substrate's internal `release(token)` already cleared the
///   registry entry, so the guard's drop is a no-op.
/// - Python `task.cancel()` mid-await → `pyo3_async_runtimes`
///   drops the spawned tokio task → our wrapper future is
///   dropped → [`CancelGuard::drop`] fires `node.cancel(token)`,
///   which triggers `RpcError::Cancelled` on the in-flight
///   substrate call via the cancel-registry `Notify` permit.
///
/// Returns a `Bound<'_, PyAny>` representing the Python
/// awaitable; the user awaits with `await rpc.call(...)`.
///
/// [cancel]: ::net::adapter::net::MeshNode::cancel
#[cfg(feature = "net")]
#[allow(dead_code)] // T1+ slices consume this.
pub fn await_with_cancel<'py, F, T, E, B>(
    py: Python<'py>,
    mesh: &Arc<MeshNode>,
    build_fut: B,
) -> PyResult<Bound<'py, PyAny>>
where
    B: FnOnce(u64) -> F,
    F: std::future::Future<Output = Result<T, E>> + Send + 'static,
    T: for<'p> pyo3::IntoPyObject<'p> + Send + 'static,
    E: Into<PyErr> + Send + 'static,
{
    let token = mesh.reserve_cancel_token();
    let mesh_for_guard = Arc::clone(mesh);
    let fut = build_fut(token);
    let py_fut = pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let mut guard = CancelGuard {
            mesh: mesh_for_guard,
            token,
            armed: true,
        };
        let result = fut.await;
        // Resolved normally — the substrate's per-shape release
        // already cleared the registry entry, so disarming here
        // just suppresses the redundant cancel call from Drop.
        guard.armed = false;
        result.map_err(Into::into)
    })?;
    cancel_when_python_cancels(&py_fut, mesh, token)?;
    Ok(py_fut)
}

/// Variant of [`await_with_cancel`] that reuses an existing
/// cancel-token (already reserved by the call's construction
/// path) instead of minting a fresh one. Used by per-chunk pulls
/// on streaming iterators: every `__anext__` shares the
/// construction-time token, so a mid-stream
/// `asyncio.wait_for(..., timeout).cancel()` propagates to the
/// substrate's stream cancel-watcher and terminates the WHOLE
/// stream rather than just dropping one pull.
#[cfg(feature = "net")]
#[allow(dead_code)] // T1-A4+ streaming classes consume this.
pub fn await_with_existing_token<'py, F, T, E>(
    py: Python<'py>,
    mesh: &Arc<MeshNode>,
    token: u64,
    fut: F,
) -> PyResult<Bound<'py, PyAny>>
where
    F: std::future::Future<Output = Result<T, E>> + Send + 'static,
    T: for<'p> pyo3::IntoPyObject<'p> + Send + 'static,
    E: Into<PyErr> + Send + 'static,
{
    let mesh_for_guard = Arc::clone(mesh);
    let py_fut = pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let mut guard = CancelGuard {
            mesh: mesh_for_guard,
            token,
            armed: true,
        };
        let result = fut.await;
        guard.armed = false;
        result.map_err(Into::into)
    })?;
    cancel_when_python_cancels(&py_fut, mesh, token)?;
    Ok(py_fut)
}

/// Make a cancelled Python awaitable cancel its substrate call, however
/// the cancellation lines up with the Rust side (PYBR-02).
///
/// [`CancelGuard`] alone fires only when the Rust future is dropped
/// while still pending. `pyo3_async_runtimes` polls the wrapped future
/// BEFORE its cancellation receiver, and then discards the result if
/// the Python future was cancelled in the meantime (both when it hands
/// the result over and again on the event loop). So a pull whose data
/// was already buffered resolved in Rust, disarmed the guard, and had
/// its chunk thrown away: no `mesh.cancel` fired, a chunk was lost, and
/// the stream stayed usable — instead of the whole-stream termination a
/// cancelled pull promises.
///
/// A done-callback on the Python future itself sees the final
/// disposition. A future that ends cancelled never delivered its
/// result, so the substrate call is cancelled; one that completed
/// cannot be cancelled afterwards. `MeshNode::cancel` is idempotent,
/// so the overlap with the guard's own cancel is harmless.
#[cfg(feature = "net")]
fn cancel_when_python_cancels(
    py_fut: &Bound<'_, PyAny>,
    mesh: &Arc<MeshNode>,
    token: u64,
) -> PyResult<()> {
    py_fut.call_method1(
        pyo3::intern!(py_fut.py(), "add_done_callback"),
        (CancelOnPythonCancel {
            mesh: Arc::clone(mesh),
            token,
        },),
    )?;
    Ok(())
}

/// The done-callback [`cancel_when_python_cancels`] installs.
#[cfg(feature = "net")]
#[pyclass(frozen)]
struct CancelOnPythonCancel {
    mesh: Arc<MeshNode>,
    token: u64,
}

#[cfg(feature = "net")]
#[pymethods]
impl CancelOnPythonCancel {
    fn __call__(&self, fut: &Bound<'_, PyAny>) -> PyResult<()> {
        if fut
            .call_method0(pyo3::intern!(fut.py(), "cancelled"))?
            .is_truthy()?
        {
            self.mesh.cancel(self.token);
        }
        Ok(())
    }
}

/// RAII guard whose Drop fires `mesh.cancel(token)` iff still
/// armed when the wrapper future is dropped (the asyncio
/// task-cancel path). Successful resolution disarms before Drop
/// runs, so cancel() is a no-op in the happy case.
#[cfg(feature = "net")]
#[allow(dead_code)] // Constructed by await_with_cancel — used by T1+ slices.
struct CancelGuard {
    mesh: Arc<MeshNode>,
    token: u64,
    armed: bool,
}

#[cfg(feature = "net")]
impl Drop for CancelGuard {
    fn drop(&mut self) {
        if self.armed {
            self.mesh.cancel(self.token);
        }
    }
}

// ============================================================================
// await_substrate — marker wrapper for substrate calls that don't yet
// thread a cancel-token through.
//
// `mesh_rpc.rs` routes through `await_with_cancel` because
// `MeshNode::call(..., CallOptions { cancel_token, .. })` accepts the
// token. Other SDK surfaces (`SdkRegistryClient::list`,
// `FoldQueryClient::query_latest`, deck admin commits, blob
// store/fetch, etc.) don't currently accept a cancel-token parameter
// at the SDK boundary — adding one is a substrate-side surface
// change, out of scope for this binding.
//
// In the meantime, asyncio task-cancel still works: the wrapper
// tokio task is dropped, which drops the inner future. Rust's
// drop semantics cancel the in-flight `.await` cooperatively. The
// difference vs `await_with_cancel` is purely on the substrate
// side — no CANCEL frame fires to the server, so a server-side
// long-running handler keeps running until natural completion.
// Client-side observers see the call as cancelled either way.
//
// Routing through this named helper instead of raw
// `future_into_py` documents the intent at every call site and
// gives a single upgrade point once the SDK exposes
// cancel-token surfaces.
// ============================================================================

#[allow(dead_code)] // Consumed by aggregator / blob / cortex / deck / meshos.
pub fn await_substrate<'py, F, T, E>(py: Python<'py>, fut: F) -> PyResult<Bound<'py, PyAny>>
where
    F: std::future::Future<Output = Result<T, E>> + Send + 'static,
    T: for<'p> pyo3::IntoPyObject<'p> + Send + 'static,
    E: Into<PyErr> + Send + 'static,
{
    pyo3_async_runtimes::tokio::future_into_py(py, async move { fut.await.map_err(Into::into) })
}

// ============================================================================
// BytesReply — zero-extra-copy reply value for awaitables.
//
// Async substrate calls return `bytes::Bytes` payloads. The naive path
// `.map(|reply| reply.body.to_vec())` heap-allocates a `Vec<u8>`,
// memcpys into it, then `IntoPyObject` allocates a `PyBytes` and
// memcpys again — 2× the work of the sync path's single
// `PyBytes::new(py, body.as_ref())`.
//
// `BytesReply` wraps the substrate `Bytes` directly. Its
// `IntoPyObject` impl runs on the awaitable's resume step (GIL is
// held there) and produces a `PyBytes` with one memcpy from the
// `Bytes`'s underlying slice — same cost as the sync path.
// ============================================================================

#[cfg(feature = "net")]
#[allow(dead_code)] // Consumed by mesh_rpc.rs async call paths.
pub struct BytesReply(pub bytes::Bytes);

#[cfg(feature = "net")]
impl<'py> pyo3::IntoPyObject<'py> for BytesReply {
    type Target = PyBytes;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Ok(PyBytes::new(py, self.0.as_ref()))
    }
}

// ============================================================================
// await_with_notify — cancel-bridge for non-mesh subsystems.
//
// Mesh-substrate calls go through `await_with_cancel` /
// `await_with_existing_token`, which use the v3 `Mesh::cancel(token)`
// path. Subsystems that don't reach the mesh (raw `Redex` tail,
// `MemoriesAdapter` fold watch, etc.) still benefit from
// asyncio-task-cancel propagation — but they need a generic
// `Arc<Notify>` instead of a substrate cancel-token, because dropping
// the awaitable should trip a notify the inner future watches.
//
// Pattern: caller passes a `shutdown: Arc<Notify>` that the inner
// future selects against. Asyncio task-cancel → tokio task drop →
// our wrapper future drops → `NotifyGuard::drop` fires
// `shutdown.notify_waiters()`, letting the inner future exit cleanly.
// ============================================================================

#[allow(dead_code)] // Watch-iter async siblings consume this.
pub fn await_with_notify<'py, F, T, E>(
    py: Python<'py>,
    shutdown: std::sync::Arc<tokio::sync::Notify>,
    fut: F,
) -> PyResult<pyo3::Bound<'py, pyo3::PyAny>>
where
    F: std::future::Future<Output = Result<T, E>> + Send + 'static,
    T: for<'p> pyo3::IntoPyObject<'p> + Send + 'static,
    E: Into<pyo3::PyErr> + Send + 'static,
{
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let mut guard = NotifyGuard {
            notify: shutdown,
            armed: true,
        };
        let result = fut.await;
        guard.armed = false;
        result.map_err(Into::into)
    })
}

/// RAII sibling of [`CancelGuard`] that trips a `tokio::sync::Notify`
/// on drop when armed. Awaitables that resolve normally disarm the
/// guard; asyncio-task-cancel drops the wrapper future with the
/// guard still armed, firing `notify_waiters()` so the inner
/// `select!` exits.
#[allow(dead_code)] // Constructed by await_with_notify.
struct NotifyGuard {
    notify: std::sync::Arc<tokio::sync::Notify>,
    armed: bool,
}

impl Drop for NotifyGuard {
    fn drop(&mut self) {
        if self.armed {
            self.notify.notify_waiters();
        }
    }
}

/// Whether a daemon callback leaves an async worker to its other tasks.
#[cfg(all(test, any(feature = "compute", feature = "meshos")))]
pub(crate) mod gil_probe {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    /// Run `call(0)`, `call(1)`, ... until one returns `false`, each in a task
    /// on a runtime with ONE worker while this thread holds the GIL. A second
    /// task then has to run: it stands for the ingress, heartbeat and resend
    /// work of that worker, which a callback that waits for the GIL on it
    /// would hold up.
    pub(crate) fn calls_leave_the_worker_free(
        mut call: impl FnMut(usize) -> bool + Send + 'static,
    ) {
        Python::initialize();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        for step in 0.. {
            let (started_tx, started_rx) = mpsc::channel();
            let (free, task) = Python::attach(|_py| {
                let task = rt.spawn(async move {
                    let _ = started_tx.send(());
                    let more = call(step);
                    (more, call)
                });
                started_rx.recv().expect("the call started");
                let (tx, rx) = mpsc::channel();
                rt.spawn(async move {
                    let _ = tx.send(());
                });
                (rx.recv_timeout(Duration::from_secs(5)).is_ok(), task)
            });
            let more;
            (more, call) = rt.block_on(task).expect("the call");
            if !more {
                assert!(step > 0, "nothing was called");
                return;
            }
            assert!(free, "call {step} waited for the GIL on the async worker");
        }
    }
}
