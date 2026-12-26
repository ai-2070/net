//! C ABI for the compute (MeshDaemon + migration) surface — Stage 6 of
//! `SDK_COMPUTE_SURFACE_PLAN.md`. Consumed by the Go binding at
//! `go/compute.go`.
//!
//! **Sub-step 1** (this file): lifecycle skeleton. A Go caller can
//! build a `DaemonRuntime` bound to an existing `MeshNodeHandle`
//! (from `net::ffi::mesh`), transition it to ready, register a
//! placeholder kind, and shut it down. Event delivery, spawn,
//! migration, and snapshot/restore land in sub-steps 2-4.
//!
//! # Handle model
//!
//! Every Rust object that crosses the FFI boundary is wrapped in a
//! heap-allocated box and handed to the caller as `*mut T`. Go owns
//! the pointer (runtime-finalizer pattern in `compute.go`) and MUST
//! call the matching `_free` function exactly once.
//!
//! # Error codes
//!
//! `c_int` return values (0 = success, < 0 = error) follow the
//! convention established by `net::ffi::mesh` +
//! `net::ffi::cortex`. Structured error information is surfaced via
//! an out-param `*mut *mut c_char` that the caller frees with
//! [`net_compute_free_cstring`].
//!
//! # Tokio runtime
//!
//! This crate owns a lazy `OnceLock<Arc<Runtime>>` for the async
//! SDK calls, mirroring the pattern used by `net::ffi::mesh`. The
//! mesh's internal operations run on their own global runtime; the
//! compute runtime needs its own tokio context for `block_on`
//! because we cross the FFI boundary inside it.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use std::ffi::CString;
use std::os::raw::{c_char, c_int};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use dashmap::DashMap;
use net::adapter::net::behavior::capability::CapabilityFilter;
use net::adapter::net::channel::ChannelConfigRegistry;
use net::adapter::net::compute::{
    read_state, restore_pieces, write_pieces, DaemonError as CoreDaemonError, DaemonHostConfig,
    MeshDaemon, MigrationLimits,
};
use net::adapter::net::state::causal::CausalEvent;
use net::adapter::net::MeshNode;
use net_sdk::compute::{
    DaemonError as SdkDaemonError, DaemonHandle as SdkDaemonHandle,
    DaemonRuntime as SdkDaemonRuntime, MigrationError as SdkMigrationError, MigrationFailureReason,
    MigrationHandle as SdkMigrationHandle, MigrationOpts, MigrationPhase as CoreMigrationPhase,
    StateSnapshot,
};
use net_sdk::mesh::Mesh as SdkMesh;
use net_sdk::Identity as SdkIdentity;
use tokio::runtime::Runtime;

// =========================================================================
// Error codes
// =========================================================================

/// Operation succeeded.
pub const NET_COMPUTE_OK: c_int = 0;
/// Null or invalid pointer passed where a live handle was expected.
pub const NET_COMPUTE_ERR_NULL: c_int = -1;
/// Generic catch-all for errors whose detail is returned via the
/// out-param `*mut *mut c_char` on the same call.
pub const NET_COMPUTE_ERR_CALL_FAILED: c_int = -2;
/// Kind already registered on `net_compute_register_factory`.
pub const NET_COMPUTE_ERR_DUPLICATE_KIND: c_int = -3;
/// A string argument is not valid UTF-8.
pub const NET_COMPUTE_ERR_INVALID_UTF8: c_int = -5;

// =========================================================================
// Structured error formatter (mirrors NAPI / PyO3)
// =========================================================================

/// Format an SDK `DaemonError` into a stable machine-readable
/// string for the Go side to parse. Migration failures get the
/// `migration: <kind>[: detail]` prefix so `MigrationErrorKind`
/// on the Go side can dispatch on the kind without regex parsing.
/// Everything else falls through to the SDK's Display.
///
/// Matches the format used by `format_migration_failure_reason` /
/// `format_migration_error` in the NAPI / Python bindings.
fn format_sdk_error(e: &SdkDaemonError) -> String {
    match e {
        SdkDaemonError::MigrationFailed(reason) => {
            format!("migration: {}", format_migration_failure_reason(reason))
        }
        SdkDaemonError::Migration(mig_err) => {
            format!("migration: {}", format_migration_error(mig_err))
        }
        other => other.to_string(),
    }
}

fn format_migration_failure_reason(reason: &MigrationFailureReason) -> String {
    match reason {
        MigrationFailureReason::NotReady => "not-ready".to_string(),
        MigrationFailureReason::FactoryNotFound => "factory-not-found".to_string(),
        MigrationFailureReason::ComputeNotSupported => "compute-not-supported".to_string(),
        MigrationFailureReason::StateFailed(msg) => format!("state-failed: {msg}"),
        MigrationFailureReason::AlreadyMigrating => "already-migrating".to_string(),
        MigrationFailureReason::IdentityTransportFailed(msg) => {
            format!("identity-transport-failed: {msg}")
        }
        MigrationFailureReason::NotReadyTimeout { attempts } => {
            format!("not-ready-timeout: {attempts}")
        }
        MigrationFailureReason::OutcomeUnknown(msg) => format!("outcome-unknown: {msg}"),
    }
}

fn format_migration_error(err: &SdkMigrationError) -> String {
    match err {
        SdkMigrationError::DaemonNotFound(origin) => format!("daemon-not-found: {origin:#x}"),
        SdkMigrationError::TargetUnavailable(node) => format!("target-unavailable: {node:#x}"),
        SdkMigrationError::NoTargetAvailable => "no-target-available".to_string(),
        SdkMigrationError::StateFailed(msg) => format!("state-failed: {msg}"),
        SdkMigrationError::AlreadyMigrating(origin) => format!("already-migrating: {origin:#x}"),
        SdkMigrationError::WrongPhase { expected, got } => {
            format!("wrong-phase: {expected:?}: {got:?}")
        }
        SdkMigrationError::SnapshotTooLarge { size, max } => {
            format!("snapshot-too-large: {size}: {max}")
        }
        SdkMigrationError::BufferFull { events, bytes } => {
            format!("buffer-full: {events} events / {bytes} bytes")
        }
        SdkMigrationError::WrongPeer {
            daemon_origin,
            from,
            expected,
        } => {
            format!("wrong-peer: {daemon_origin:#x}: from={from:#x} expected={expected:#x}")
        }
    }
}

fn migration_phase_str(phase: CoreMigrationPhase) -> &'static str {
    match phase {
        CoreMigrationPhase::Snapshot => "snapshot",
        CoreMigrationPhase::Transfer => "transfer",
        CoreMigrationPhase::Restore => "restore",
        CoreMigrationPhase::Replay => "replay",
        CoreMigrationPhase::Cutover => "cutover",
        CoreMigrationPhase::Complete => "complete",
    }
}

// =========================================================================
// Shared tokio runtime
// =========================================================================

/// Lazy global runtime. Matches the pattern in `net::ffi::mesh` /
/// `net::ffi::cortex`. Panics on initial construction failure —
/// the process is unusable without a runtime, so failing fast is
/// preferable to silently returning errors on every subsequent
/// call.
fn runtime() -> &'static Arc<Runtime> {
    static RT: OnceLock<Arc<Runtime>> = OnceLock::new();
    RT.get_or_init(|| {
        Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("net-compute-ffi")
                .build()
                .expect("failed to construct compute-ffi tokio runtime"),
        )
    })
}

/// `block_on(...)` wrapper that aborts on runtime-in-runtime rather
/// than panicking across the C ABI boundary.
///
/// Mirrors `net::ffi::mesh::block_on` / `net::ffi::cortex::block_on`:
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
            "FATAL: compute FFI called from inside a tokio runtime context; \
             aborting to avoid runtime-in-runtime panic across the FFI boundary"
        );
        std::process::abort();
    }
    runtime().block_on(future)
}

/// Run one Go dispatcher callback on a thread where it may call back into
/// this library (BUG_AUDIT_2026_11_14 GOFFI-01).
///
/// A Go `Process` / `Snapshot` / `Restore` / factory callback is ordinary
/// Go code and may use any blocking Go API, such as `Snapshot` of another
/// daemon or a call on another runtime. Each of those enters [`block_on`],
/// which aborts the process if the calling thread is inside a tokio runtime
/// context. Callbacks reached from inside a context (the migration, stop and
/// snapshot paths, and the groups' routing) used to run on that very thread,
/// so a safe Go API aborted the whole process.
///
/// Outside a runtime context, the callback runs inline. That is the
/// `deliver` hot path, which enters no context, so it costs nothing.
/// Inside one, the callback runs on a scoped thread with no runtime context
/// and this thread waits for it, so completion stays synchronous and the
/// borrowed arguments stay valid. This is the same property `rpc-ffi`'s
/// `spawn_handler_thread` gives Go RPC handlers. `None` means the callback
/// could not run: the OS refused a thread, or the callback panicked.
fn run_go_callback<T: Send>(callback: impl FnOnce() -> T + Send) -> Option<T> {
    if tokio::runtime::Handle::try_current().is_err() {
        return Some(callback());
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("net-go-compute-callback".into())
            .spawn_scoped(scope, callback)
            .ok()?
            .join()
            .ok()
    })
}

// =========================================================================
// FFI guard — wraps every entry point in `catch_unwind`
// =========================================================================

/// Wrap an `extern "C"` body in `catch_unwind` so a panic can never
/// unwind across the C ABI boundary (which is undefined behavior).
/// On panic the diagnostic is logged via `eprintln!` (this crate has
/// no thread-local last-error channel like `meshos-ffi`/`deck-ffi`)
/// and `$default` is returned. Mirrors the `ffi_guard!` macro in the
/// sibling `meshos-ffi` / `deck-ffi` crates.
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
                eprintln!("net-compute-ffi: caught panic across FFI boundary: {detail}");
                $default
            }
        }
    }};
}

// =========================================================================
// Handle types
// =========================================================================

/// Opaque pointer exposed to Go. Wraps the SDK's `DaemonRuntime`
/// plus the shared `factories` set the compute-ffi crate uses to
/// dedupe `register_factory` calls on this side of the FFI.
pub struct DaemonRuntimeHandle {
    inner: Arc<SdkDaemonRuntime>,
    /// Tracks registered kinds (same role as the `factories`
    /// DashMap on NAPI / PyO3). Sub-step 2 will swap the value
    /// type to a Go-callback trampoline table.
    factories: Arc<DashMap<String, ()>>,
    /// Monotonic, process-unique identifier used to scope the
    /// Go-side factory map to *this* runtime. Without it, two
    /// `DaemonRuntime`s in the same process that register the
    /// same `kind` would collide on the process-global Go map
    /// and the second registration would overwrite the first —
    /// a migrated-in daemon could then reconstruct using the
    /// wrong implementation. We pass `runtime_id` through the
    /// factory trampoline so Go looks up `(runtime_id, kind)`
    /// instead of `kind` alone.
    runtime_id: u64,
}

/// Monotonic counter for `DaemonRuntimeHandle::runtime_id`. Starts
/// at 1 so `0` is reserved as a sentinel for "no runtime" (defensive
/// against uninitialized trampoline calls).
static NEXT_RUNTIME_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

// =========================================================================
// Free helpers — misc out-of-band allocations
// =========================================================================

/// Free a CString previously returned out-of-band by this crate
/// (e.g., structured error detail). Idempotent on NULL.
#[no_mangle]
pub extern "C" fn net_compute_free_cstring(s: *mut c_char) {
    ffi_guard!((), {
        if s.is_null() {
            return;
        }
        unsafe {
            let _ = CString::from_raw(s);
        }
    })
}

// =========================================================================
// DaemonRuntime lifecycle
// =========================================================================

/// Build a new `DaemonRuntime` from Arc-cloned handles to the
/// source `MeshNode` and its shared `ChannelConfigRegistry`. The
/// pointers MUST come from `net_mesh_arc_clone` /
/// `net_mesh_channel_configs_arc_clone` (defined in
/// `net::ffi::mesh`).
///
/// Ownership semantics:
/// - `node_arc` and `channel_configs_arc` are CONSUMED by this
///   call — the compute runtime takes their `Arc` content via
///   `Box::from_raw` and re-boxes it into its own fields. Callers
///   MUST NOT free them after a successful call.
/// - On failure (either input NULL, or a panic caught during
///   construction in an unwind build), the pointers are left intact so
///   the caller's `_free` on the NULL path stays correct.
///
/// Returns a boxed `DaemonRuntimeHandle` — caller owns it and
/// frees with [`net_compute_runtime_free`]. Returns NULL if any
/// input is NULL.
#[no_mangle]
pub extern "C" fn net_compute_runtime_new(
    node_arc: *mut Arc<MeshNode>,
    channel_configs_arc: *mut Arc<ChannelConfigRegistry>,
) -> *mut DaemonRuntimeHandle {
    ffi_guard!(std::ptr::null_mut(), {
        if node_arc.is_null() || channel_configs_arc.is_null() {
            return std::ptr::null_mut();
        }
        // Clone the Arcs OUT of the boxes and consume the boxes only once
        // construction has succeeded. Consuming them first meant a panic
        // in construction (caught by `ffi_guard` in an unwind build)
        // returned NULL with both inputs already freed — and Go's
        // documented NULL path frees them again (SDK audit 2026-10-11).
        // SAFETY: both pointers are non-null (checked above) and, per the
        // contract, live boxed Arcs owned by the caller until we consume
        // them below.
        let node = unsafe { Arc::clone(&*node_arc) };
        let cc = unsafe { Arc::clone(&*channel_configs_arc) };

        let sdk_mesh = SdkMesh::from_node_arc(node, cc, None);
        let sdk_rt = SdkDaemonRuntime::new(Arc::new(sdk_mesh));

        let runtime_id = NEXT_RUNTIME_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let handle = Box::into_raw(Box::new(DaemonRuntimeHandle {
            inner: Arc::new(sdk_rt),
            factories: Arc::new(DashMap::new()),
            runtime_id,
        }));
        // Success: the caller's boxes are consumed, as documented.
        // SAFETY: same pointers as above, not yet freed; ownership passes
        // to us on success.
        unsafe {
            drop(Box::from_raw(node_arc));
            drop(Box::from_raw(channel_configs_arc));
        }
        handle
    })
}

/// Return the monotonic runtime identifier assigned at
/// `net_compute_runtime_new`. Go uses this to scope its factory
/// map to this runtime so two runtimes in the same process can
/// register the same kind with different factories without
/// collision.
///
/// Returns `0` on NULL input.
#[no_mangle]
pub extern "C" fn net_compute_runtime_id(handle: *const DaemonRuntimeHandle) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return 0;
        };
        h.runtime_id
    })
}

/// Free a runtime handle. The underlying `MeshNode` stays alive
/// so long as the caller holds another `Arc` to it (typically via
/// its own `MeshNodeHandle`). Idempotent on NULL.
#[no_mangle]
pub extern "C" fn net_compute_runtime_free(handle: *mut DaemonRuntimeHandle) {
    ffi_guard!((), {
        if handle.is_null() {
            return;
        }
        unsafe {
            let _ = Box::from_raw(handle);
        }
    })
}

/// Transition the runtime to `Ready`. Installs the migration
/// subprotocol handler on the underlying mesh. Idempotent on an
/// already-ready runtime.
///
/// On failure, writes a heap-allocated `char*` error detail to
/// `*err_out` (caller frees with [`net_compute_free_cstring`]).
/// Returns [`NET_COMPUTE_OK`] on success or one of the
/// `NET_COMPUTE_ERR_*` constants on failure.
#[no_mangle]
pub extern "C" fn net_compute_runtime_start(
    handle: *mut DaemonRuntimeHandle,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let inner = h.inner.clone();
        let res = block_on(async move { inner.start().await });
        match res {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => {
                write_err(err_out, &e.to_string());
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Let daemons with more than 64 MiB of state move to or from this node. To be
/// called before [`net_compute_runtime_start`], which announces the limits.
///
/// Sizes are in bytes, and 0 is the default. `chunk_dir` is `chunk_dir_len`
/// bytes of UTF-8, or NULL for none. On failure, writes a heap-allocated
/// `char*` detail to `*err_out` (caller frees with
/// [`net_compute_free_cstring`]) and returns [`NET_COMPUTE_ERR_CALL_FAILED`].
#[no_mangle]
pub extern "C" fn net_compute_runtime_set_migration_limits(
    handle: *mut DaemonRuntimeHandle,
    max_snapshot_bytes: u64,
    max_inflight_bytes: u64,
    max_log_bytes: u64,
    chunk_dir: *const c_char,
    chunk_dir_len: usize,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        // SAFETY: the caller passes a live handle or NULL.
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let mut limits = MigrationLimits::new();
        if max_snapshot_bytes != 0 {
            limits = limits.with_max_snapshot_bytes(max_snapshot_bytes);
        }
        if max_inflight_bytes != 0 {
            limits = limits.with_max_inflight_bytes(max_inflight_bytes);
        }
        if max_log_bytes != 0 {
            limits = limits.with_max_log_bytes(max_log_bytes);
        }
        if !chunk_dir.is_null() {
            // `slice::from_raw_parts` requires `len <= isize::MAX`.
            if chunk_dir_len > isize::MAX as usize {
                return NET_COMPUTE_ERR_NULL;
            }
            // SAFETY: the caller passes `chunk_dir_len` readable bytes.
            let dir = unsafe { std::slice::from_raw_parts(chunk_dir as *const u8, chunk_dir_len) };
            let Ok(dir) = std::str::from_utf8(dir) else {
                return NET_COMPUTE_ERR_INVALID_UTF8;
            };
            limits = limits.with_chunk_dir(dir);
        }
        match h.inner.set_migration_limits(limits) {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => {
                write_err(err_out, &e.to_string());
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Tear down the runtime. Drains daemons + factory registrations +
/// uninstalls the migration handler. The underlying `MeshNode` is
/// untouched.
#[no_mangle]
pub extern "C" fn net_compute_runtime_shutdown(
    handle: *mut DaemonRuntimeHandle,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let inner = h.inner.clone();
        let factories = h.factories.clone();
        let res = block_on(async move { inner.shutdown().await });
        match res {
            Ok(()) => {
                factories.clear();
                NET_COMPUTE_OK
            }
            Err(e) => {
                write_err(err_out, &e.to_string());
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Return `1` if the runtime has transitioned to `Ready` and not
/// yet begun shutting down, else `0`. Returns [`NET_COMPUTE_ERR_NULL`]
/// on a NULL handle.
#[no_mangle]
pub extern "C" fn net_compute_runtime_is_ready(handle: *mut DaemonRuntimeHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if h.inner.is_ready() {
            1
        } else {
            0
        }
    })
}

/// Return the number of daemons currently registered on this
/// runtime. Returns `-1` on NULL handle (cast of
/// [`NET_COMPUTE_ERR_NULL`]) or on a caught panic — `0` is a valid
/// count and must not double as the error sentinel.
#[no_mangle]
pub extern "C" fn net_compute_runtime_daemon_count(handle: *mut DaemonRuntimeHandle) -> i64 {
    ffi_guard!(NET_COMPUTE_ERR_NULL as i64, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL as i64;
        };
        h.inner.daemon_count() as i64
    })
}

/// Register a factory kind on the runtime. Enables `spawn` and
/// migration-target setup (`expect_migration` /
/// `register_migration_target_identity`) for that kind.
///
/// **Migration-target reconstruction caveat:** the SDK-side
/// factory closure mirrored here returns a
/// `ReconstructionErrorBridge` fallback — a placeholder
/// `MeshDaemon` whose `restore` / `process` return a typed error
/// identifying the root cause (e.g. "register via
/// RegisterFactoryFunc to enable reconstruction"). A daemon
/// migrated INTO a Go target today therefore fails visibly on
/// first event rather than silently accepting and dropping them.
/// Use [`net_compute_register_factory_with_func`] instead for the
/// full migration-capable path.
///
/// Returns [`NET_COMPUTE_OK`] on success,
/// [`NET_COMPUTE_ERR_DUPLICATE_KIND`] if the kind was already
/// registered, or [`NET_COMPUTE_ERR_NULL`] for invalid arguments.
///
/// # Safety
///
/// `kind_ptr` must point to `kind_len` bytes of valid UTF-8. NUL
/// termination is NOT required — `kind_len` is the exact byte
/// count.
#[no_mangle]
pub extern "C" fn net_compute_register_factory(
    handle: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if kind_ptr.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let kind = match cstr_to_string(kind_ptr, kind_len) {
            Some(s) => s,
            None => return NET_COMPUTE_ERR_NULL,
        };
        use dashmap::mapref::entry::Entry;
        match h.factories.entry(kind.clone()) {
            Entry::Occupied(_) => return NET_COMPUTE_ERR_DUPLICATE_KIND,
            Entry::Vacant(slot) => {
                slot.insert(());
            }
        }

        // Mirror into the SDK factory registry with a loud-failure
        // fallback bridge. Without this, `expect_migration` /
        // `register_migration_target_identity` reject with
        // `FactoryNotFound`. The bridge fails on first `restore` /
        // `process` with a typed error so a migration that lands on
        // a kind registered via `RegisterFactory` (without Func) is
        // visibly rejected rather than silently accepting events.
        let kind_for_bridge = kind.clone();
        if let Err(e) = h.inner.register_factory(&kind, move || {
        Box::new(ReconstructionErrorBridge::new(
            kind_for_bridge.clone(),
            "kind registered via RegisterFactory (without Func); use RegisterFactoryFunc to enable migration-target reconstruction",
        )) as Box<dyn MeshDaemon>
    }) {
        // SDK rejected the mirror — roll back our kind-set entry
        // so the two registries stay in sync.
        h.factories.remove(&kind);
        // Discriminate between the two realistic failure modes.
        // A concurrent `Shutdown()` is just as likely as a
        // duplicate-kind collision (the mirror+FFI-side entry
        // would have been caught already by the `Entry::Occupied`
        // arm above), so `ShuttingDown` must not masquerade as
        // a duplicate — callers need to tell "already registered"
        // apart from "runtime is gone."
        return match e {
            SdkDaemonError::FactoryAlreadyRegistered(_) => NET_COMPUTE_ERR_DUPLICATE_KIND,
            SdkDaemonError::ShuttingDown | SdkDaemonError::NotReady => NET_COMPUTE_ERR_CALL_FAILED,
            _ => NET_COMPUTE_ERR_CALL_FAILED,
        };
    }
        NET_COMPUTE_OK
    })
}

/// Register a factory kind with a real Go-side factory function
/// so migration-target reconstruction builds a fresh user daemon
/// instead of falling back to `ReconstructionErrorBridge`. The Go
/// caller supplied the factory via
/// [`RegisterFactoryFunc`](../../../net/net/migration.go);
/// we look it up via the dispatcher's `factory` trampoline on
/// every reconstruction. The trampoline receives the runtime id
/// (from `net_compute_runtime_id`) so the Go side can scope its
/// factory map per-runtime — two runtimes in the same process
/// can register the same `kind` without colliding.
///
/// Use this instead of [`net_compute_register_factory`] when you
/// want migrated-in daemons on this target to actually run user
/// code. Same duplicate-kind semantics as the plain variant.
#[no_mangle]
pub extern "C" fn net_compute_register_factory_with_func(
    handle: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if kind_ptr.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let kind = match cstr_to_string(kind_ptr, kind_len) {
            Some(s) => s,
            None => return NET_COMPUTE_ERR_NULL,
        };
        use dashmap::mapref::entry::Entry;
        match h.factories.entry(kind.clone()) {
            Entry::Occupied(_) => return NET_COMPUTE_ERR_DUPLICATE_KIND,
            Entry::Vacant(slot) => {
                slot.insert(());
            }
        }

        // SDK closure reaches back into Go via the factory trampoline
        // to build a fresh daemon per invocation. Captures the runtime
        // id so Go can scope its factory map to this runtime and avoid
        // the process-global overwrite bug (two runtimes registering
        // the same kind would otherwise collide).
        let kind_for_closure = kind.clone();
        let runtime_id = h.runtime_id;
        let closure = move || -> Box<dyn MeshDaemon> {
            let Some(d) = DISPATCHER.get() else {
                // Failing loudly beats silent-noop: a reconstructed
                // daemon that processes zero events is harder to spot
                // than a typed error. See `ReconstructionErrorBridge`.
                let reason =
                    "Go dispatcher not registered (net_compute_set_dispatcher never called)";
                eprintln!("net-compute-ffi: kind '{kind_for_closure}': {reason}");
                return Box::new(ReconstructionErrorBridge::new(
                    kind_for_closure.clone(),
                    reason,
                ));
            };
            let mut daemon_id: u64 = 0;
            // GOFFI-01: a Go factory may itself call back into this library.
            let code = run_go_callback(|| unsafe {
                (d.factory)(
                    runtime_id,
                    kind_for_closure.as_ptr() as *const c_char,
                    kind_for_closure.len(),
                    &mut daemon_id,
                )
            })
            .unwrap_or(NET_COMPUTE_ERR_CALL_FAILED);
            if code != NET_COMPUTE_OK {
                let reason = format!("Go factory returned error code {code}");
                eprintln!("net-compute-ffi: kind '{kind_for_closure}': {reason}");
                return Box::new(ReconstructionErrorBridge::new(
                    kind_for_closure.clone(),
                    reason,
                ));
            }
            Box::new(GoBridge::build(kind_for_closure.clone(), daemon_id))
        };

        if let Err(e) = h.inner.register_factory(&kind, closure) {
            h.factories.remove(&kind);
            // Same discrimination as `net_compute_register_factory`
            // above — `ShuttingDown` / `NotReady` must not masquerade
            // as duplicate-kind so the Go layer can surface
            // `ErrRuntimeShutDown` to the caller.
            return match e {
                SdkDaemonError::FactoryAlreadyRegistered(_) => NET_COMPUTE_ERR_DUPLICATE_KIND,
                SdkDaemonError::ShuttingDown | SdkDaemonError::NotReady => {
                    NET_COMPUTE_ERR_CALL_FAILED
                }
                _ => NET_COMPUTE_ERR_CALL_FAILED,
            };
        }
        NET_COMPUTE_OK
    })
}

// =========================================================================
// Callback dispatcher — Go side registers these once
// =========================================================================

/// C-ABI type: invoke Go's `Process` for the daemon identified by
/// `daemon_id`. Outputs push into the `OutputsVec` handed in;
/// return code `0` on success, non-zero if the Go side failed.
pub type ProcessFn = unsafe extern "C" fn(
    daemon_id: u64,
    origin_hash: u64,
    sequence: u64,
    payload_ptr: *const u8,
    payload_len: usize,
    outputs: *mut OutputsVec,
) -> c_int;

/// C-ABI type: invoke Go's `Snapshot` for `daemon_id`. On success,
/// writes either `(NULL, 0)` (stateless) or a heap-allocated
/// `(ptr, len)` pair that the Rust side frees with
/// [`net_compute_snapshot_bytes_free`]. Return `0` on success;
/// non-zero if Snapshot threw.
pub type SnapshotFn =
    unsafe extern "C" fn(daemon_id: u64, out_ptr: *mut *mut u8, out_len: *mut usize) -> c_int;

/// C-ABI type: invoke Go's `Restore` for `daemon_id`. Returns `0`
/// on success, non-zero if Restore threw.
pub type RestoreFn =
    unsafe extern "C" fn(daemon_id: u64, state_ptr: *const u8, state_len: usize) -> c_int;

/// C-ABI type: Go releases its registry entry for `daemon_id`.
/// Called when the Rust side drops the last reference to the
/// bridge (e.g., daemon stopped, migration source cutover).
pub type FreeFn = unsafe extern "C" fn(daemon_id: u64);

/// C-ABI type: migration-target factory trampoline. Rust invokes
/// it on every migration-target reconstruction via the factory
/// closure mirrored into the SDK by
/// [`net_compute_register_factory_with_func`]; the Go side looks
/// up the registered factory by `(runtime_id, kind)`, invokes it
/// to build a fresh `MeshDaemon`, inserts it into the daemon
/// registry, and writes the new `daemon_id` into `*out_daemon_id`.
/// The `runtime_id` argument scopes the lookup so two runtimes in
/// the same process that registered the same kind don't collide
/// (see `net_compute_runtime_id`).
///
/// Returns `NET_COMPUTE_OK` on success; non-zero means the Go
/// side couldn't build a daemon (no factory registered, factory
/// panicked, etc.). The Rust bridge installs a
/// `ReconstructionErrorBridge` on failure — the migration's next
/// `restore` / `process` returns a typed error carrying the
/// failure reason.
pub type FactoryFn = unsafe extern "C" fn(
    runtime_id: u64,
    kind_ptr: *const c_char,
    kind_len: usize,
    out_daemon_id: *mut u64,
) -> c_int;

/// The five trampolines registered once from Go's `init()`. Stored
/// in a `OnceLock` so invocation is lock-free.
struct DispatcherFns {
    process: ProcessFn,
    snapshot: SnapshotFn,
    restore: RestoreFn,
    free: FreeFn,
    factory: FactoryFn,
}

static DISPATCHER: OnceLock<DispatcherFns> = OnceLock::new();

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
/// It exists so a path that somehow reaches it fails safe rather than
/// guessing.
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
                    "net-compute-ffi: no callback deallocator registered \
                     (net_compute_set_callback_free was never called); leaking Go \
                     callback buffers rather than freeing them on the wrong heap. \
                     Update the Go wrapper."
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
pub extern "C" fn net_compute_set_callback_free(free_fn: Option<CallbackFreeFn>) -> c_int {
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
/// wrapper built before `net_compute_set_callback_free` existed would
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
/// own CRT heap there. On Linux both sides are glibc's heap, which is
/// why the original defect went unnoticed and why the first version of
/// this gate was `cfg!(windows)`.
///
/// The repair changed what a missing deallocator means. Rust no longer
/// calls `libc::free` on these buffers on any platform, so a mismatched
/// pairing on Linux no longer performs an invisible-but-correct free —
/// it leaks one buffer per callback, forever. That is a regression
/// against the pre-repair behaviour, and a process that leaks per call
/// is not a state worth booting into. The invariant is
/// platform-independent, so the enforcement is too.
fn warn_missing_callback_free(what: &str) {
    eprintln!(
        "net-compute-ffi: refusing to register {what} before \
         net_compute_set_callback_free. This library releases Go-allocated \
         callback buffers only through that deallocator — on Windows because \
         freeing them here corrupts a different CRT heap, and everywhere because \
         it otherwise cannot free them at all and would leak one per callback. \
         Update the Go wrapper to match this library."
    );
}

/// Register the Go-side dispatcher trampolines. MUST be called
/// exactly once before any `net_compute_spawn` or
/// `net_compute_deliver`. A second call is ignored (the first
/// registration wins — `OnceLock` semantics).
///
/// # Safety
///
/// The five function pointers MUST have C linkage, must be valid
/// for the remaining lifetime of the process, and must follow the
/// contracts of [`ProcessFn`] / [`SnapshotFn`] / [`RestoreFn`] /
/// [`FreeFn`] / [`FactoryFn`]. Passing NULL is a hard error.
#[no_mangle]
pub extern "C" fn net_compute_set_dispatcher(
    process: Option<ProcessFn>,
    snapshot: Option<SnapshotFn>,
    restore: Option<RestoreFn>,
    free: Option<FreeFn>,
    factory: Option<FactoryFn>,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        if !callback_free_registered() {
            warn_missing_callback_free("the compute dispatcher set");
            return NET_COMPUTE_ERR_NULL;
        }
        let Some(process) = process else {
            return NET_COMPUTE_ERR_NULL;
        };
        let Some(snapshot) = snapshot else {
            return NET_COMPUTE_ERR_NULL;
        };
        let Some(restore) = restore else {
            return NET_COMPUTE_ERR_NULL;
        };
        let Some(free) = free else {
            return NET_COMPUTE_ERR_NULL;
        };
        let Some(factory) = factory else {
            return NET_COMPUTE_ERR_NULL;
        };
        let _ = DISPATCHER.set(DispatcherFns {
            process,
            snapshot,
            restore,
            free,
            factory,
        });
        NET_COMPUTE_OK
    })
}

// =========================================================================
// SDK Phase 6 — daemon capability authoring (optional dispatcher)
//
// Wires the substrate's `MeshDaemon::required_capabilities` /
// `optional_capabilities` (Phase G slice 2) through the C ABI.
// Optional — if the consumer never installs this dispatcher,
// daemons get the trait's default empty `CapabilitySet`s and
// `StandardPlacement` treats them as "runs anywhere" (current
// behavior). Consumers that DO install it can declare per-
// daemon capabilities for capability-driven placement.
//
// Wire shape: substrate calls back per `GoBridge` construction
// (both initial spawn AND migration-target reconstruction),
// passing the `daemon_id`. Consumer writes JSON-encoded
// `CapabilitySet`s ({tags: [...], metadata: {k:v}}) to the out-
// params. NULL out-pointer / zero len means "no caps declared
// for this side"; either side may be omitted independently.
// Buffers MUST be allocated via `C.malloc` / `libc::malloc` so
// Rust releases them through the Go-registered deallocator after
// parsing — never `libc::free`; see `free_callback_buffer`.
//
// Idempotent: the dispatcher is invoked once per bridge
// construction, parsed once into a `CapabilitySet`, stored on
// the bridge for the daemon's lifetime. No re-call on event
// processing.
// =========================================================================

/// C-ABI: the piece of the daemon's state that begins at `offset`, of any
/// length, in a buffer that the consumer allocates as for [`SnapshotFn`]. NULL
/// at the end. Called until then, for a move that may be larger than 64 MiB. A
/// daemon that does not have its state in pieces returns NULL at once, and is
/// asked for a [`SnapshotFn`] snapshot.
pub type SnapshotChunkFn = unsafe extern "C" fn(
    daemon_id: u64,
    offset: u64,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> c_int;

/// C-ABI: take the next piece of the daemon's state, which has `total` bytes.
/// The first call has no piece, and asks whether the daemon takes any: it
/// returns [`NET_COMPUTE_CHUNKS_UNSUPPORTED`] if not, and [`RestoreFn`] gets the
/// whole state.
pub type RestoreChunkFn = unsafe extern "C" fn(
    daemon_id: u64,
    chunk_ptr: *const u8,
    chunk_len: usize,
    offset: u64,
    total: u64,
) -> c_int;

/// What a [`RestoreChunkFn`] returns for a daemon that only restores its state
/// as a whole.
pub const NET_COMPUTE_CHUNKS_UNSUPPORTED: c_int = 1;

static CHUNK_DISPATCHER: OnceLock<(SnapshotChunkFn, RestoreChunkFn)> = OnceLock::new();

/// Install the optional dispatcher for daemons that give and take their state in
/// pieces. Without it every daemon does so as a whole. The first call wins.
///
/// # Safety
///
/// Both MUST have C linkage, MUST live for the remaining lifetime of the
/// process, and MUST follow the contracts of [`SnapshotChunkFn`] and
/// [`RestoreChunkFn`]. Passing NULL returns `NET_COMPUTE_ERR_NULL`.
#[no_mangle]
pub extern "C" fn net_compute_set_chunk_dispatcher(
    snapshot_chunk: Option<SnapshotChunkFn>,
    restore_chunk: Option<RestoreChunkFn>,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        if !callback_free_registered() {
            warn_missing_callback_free("the chunk dispatcher");
            return NET_COMPUTE_ERR_NULL;
        }
        let (Some(snapshot_chunk), Some(restore_chunk)) = (snapshot_chunk, restore_chunk) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let _ = CHUNK_DISPATCHER.set((snapshot_chunk, restore_chunk));
        NET_COMPUTE_OK
    })
}

/// C-ABI: the consumer side declares the per-daemon capability
/// sets. Called once per `GoBridge` construction; the bridge
/// stores the parsed sets and uses them to override
/// `MeshDaemon::required_capabilities` /
/// `optional_capabilities` for the daemon's lifetime.
///
/// Out-params:
///
///   - `out_required_json` / `out_required_len`: `*out_required_json`
///     points at a heap-allocated UTF-8 buffer of length
///     `*out_required_len` carrying the JSON-encoded `CapabilitySet`,
///     OR is left NULL with `*out_required_len == 0` for "no
///     required caps declared".
///   - `out_optional_json` / `out_optional_len`: same shape for
///     the optional cap set.
///
/// Allocation contract: the consumer allocates via `C.malloc` /
/// `libc::malloc`; Rust releases it through the registered
/// deallocator after parsing. Returning
/// stack-allocated or static buffers is undefined behavior.
///
/// Return code: `0` on success, non-zero is logged and treated as
/// "no caps declared" (back-compat with consumers that don't yet
/// implement the dispatcher).
pub type DaemonCapsFn = unsafe extern "C" fn(
    daemon_id: u64,
    out_required_json: *mut *mut c_char,
    out_required_len: *mut usize,
    out_optional_json: *mut *mut c_char,
    out_optional_len: *mut usize,
) -> c_int;

static DAEMON_CAPS_DISPATCHER: OnceLock<DaemonCapsFn> = OnceLock::new();

/// Install the optional daemon-caps dispatcher. If unset, all
/// `GoBridge` daemons advertise empty cap sets (back-compat with
/// pre-Phase-6 consumers).
///
/// First-call-wins (`OnceLock` semantics) — same idiom as
/// `net_compute_set_dispatcher` and
/// `net_compute_set_placement_filter_dispatcher`.
///
/// # Safety
///
/// `f` MUST have C linkage, MUST live for the remaining lifetime
/// of the process, and MUST follow the [`DaemonCapsFn`] contract.
/// Passing NULL returns `NET_COMPUTE_ERR_NULL`.
#[no_mangle]
pub extern "C" fn net_compute_set_daemon_caps_dispatcher(f: Option<DaemonCapsFn>) -> c_int {
    if !callback_free_registered() {
        warn_missing_callback_free("the daemon-capabilities dispatcher");
        return NET_COMPUTE_ERR_NULL;
    }
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(f) = f else {
            return NET_COMPUTE_ERR_NULL;
        };
        let _ = DAEMON_CAPS_DISPATCHER.set(f);
        NET_COMPUTE_OK
    })
}

/// Internal helper: fetch the per-daemon cap sets via the
/// installed dispatcher. Returns `(required, optional)` — both
/// default-empty when no dispatcher is installed, when the
/// dispatcher returns a non-zero code, or when either side
/// returns a NULL pointer / zero length.
///
/// Parses the consumer's JSON via `serde_json` against the
/// substrate's `CapabilitySet` wire shape (`{tags, metadata}`).
/// Parse failures log + fall back to empty.
fn fetch_daemon_caps(
    daemon_id: u64,
) -> (
    ::net::adapter::net::behavior::capability::CapabilitySet,
    ::net::adapter::net::behavior::capability::CapabilitySet,
) {
    use ::net::adapter::net::behavior::capability::CapabilitySet;
    let empty_pair = || (CapabilitySet::default(), CapabilitySet::default());

    let Some(dispatcher) = DAEMON_CAPS_DISPATCHER.get() else {
        return empty_pair();
    };

    let mut req_ptr: *mut c_char = std::ptr::null_mut();
    let mut req_len: usize = 0;
    let mut opt_ptr: *mut c_char = std::ptr::null_mut();
    let mut opt_len: usize = 0;
    let code = unsafe {
        (dispatcher)(
            daemon_id,
            &mut req_ptr,
            &mut req_len,
            &mut opt_ptr,
            &mut opt_len,
        )
    };
    if code != NET_COMPUTE_OK {
        // P2-E: a dispatcher that fails partway through the
        // (required, optional) write may still have allocated and
        // populated one or both buffers before bailing. The
        // contract docs the consumer's `_free` only on the success
        // path, so we'd leak whatever the dispatcher already wrote.
        // Free both sides defensively before returning the empty
        // fallback.
        if !req_ptr.is_null() {
            free_callback_buffer(req_ptr as *mut std::ffi::c_void);
        }
        if !opt_ptr.is_null() {
            free_callback_buffer(opt_ptr as *mut std::ffi::c_void);
        }
        eprintln!(
            "net-compute-ffi: daemon-caps dispatcher returned {code} for daemon_id {daemon_id:#x}; using empty caps"
        );
        return empty_pair();
    }

    // Parse a single side. NULL pointer / zero length → empty
    // (no caps declared). On parse failure, log + fall back.
    let parse_side = |label: &str, ptr: *mut c_char, len: usize| -> CapabilitySet {
        if ptr.is_null() {
            return CapabilitySet::default();
        }
        if len == 0 {
            // Non-NULL pointer but zero-length: caller still
            // owes us a free. Releasing here closes the leak that
            // the previous combined `is_null() || len == 0` guard
            // produced — the early return above only fires when
            // there's nothing to free. Same deallocator path the
            // success branch below takes.
            free_callback_buffer(ptr as *mut std::ffi::c_void);
            return CapabilitySet::default();
        }
        // `slice::from_raw_parts` requires `len <= isize::MAX`; a
        // dispatcher returning a bogus oversized length would be UB.
        // Free the buffer (caller still owes us the free) and fall
        // back to empty, mirroring the core ffi guard discipline.
        if len > isize::MAX as usize {
            free_callback_buffer(ptr as *mut std::ffi::c_void);
            return CapabilitySet::default();
        }
        // SAFETY: the consumer's contract says `ptr` points at
        // `len` bytes of UTF-8 JSON it allocated via
        // `C.malloc` / `libc::malloc`. We release via the deallocator
        // after parsing.
        let bytes = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
        let parsed = match std::str::from_utf8(bytes)
            .map_err(|e| e.to_string())
            .and_then(|s| serde_json::from_str::<CapabilitySet>(s).map_err(|e| e.to_string()))
        {
            Ok(c) => c,
            Err(e) => {
                eprintln!(
                    "net-compute-ffi: daemon-caps {label} JSON parse failed for daemon_id {daemon_id:#x}: {e}; using empty",
                );
                CapabilitySet::default()
            }
        };
        // Free the consumer's malloc'd buffer.
        free_callback_buffer(ptr as *mut std::ffi::c_void);
        parsed
    };

    let required = parse_side("required", req_ptr, req_len);
    let optional = parse_side("optional", opt_ptr, opt_len);
    (required, optional)
}

// =========================================================================
// OutputsVec — growable container for `Vec<Bytes>` populated by Go
// =========================================================================

/// Opaque buffer the Rust bridge hands to Go during a `process`
/// callback. Go calls [`net_compute_outputs_push`] once per output
/// payload.
///
/// Exposed as `*mut OutputsVec` to C for pass-through only — fields
/// stay private so the Rust side controls the memory lifecycle.
#[repr(C)]
pub struct OutputsVec {
    inner: Vec<Bytes>,
}

/// Push a single output payload into the vec. Copies `len` bytes
/// from `data` into a freshly-allocated `Bytes`. Returns
/// [`NET_COMPUTE_OK`] on success or [`NET_COMPUTE_ERR_NULL`] on bad
/// input.
///
/// # Safety
///
/// `vec` must point to an `OutputsVec` owned by the Rust bridge
/// (lifetime bound to the caller's `net_compute_deliver` /
/// `process` callback frame). `data` must be a valid read-only
/// pointer to at least `len` bytes.
#[no_mangle]
pub extern "C" fn net_compute_outputs_push(
    vec: *mut OutputsVec,
    data: *const u8,
    len: usize,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        if vec.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        if len > 0 && data.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        // `slice::from_raw_parts` requires `len <= isize::MAX`; a C caller
        // passing `(size_t)-1` is immediate UB. Reject defensively, as the
        // core `ffi/mod.rs` does at every such site.
        if len > isize::MAX as usize {
            return NET_COMPUTE_ERR_NULL;
        }
        let v = unsafe { &mut *vec };
        let slice = if len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(data, len) }
        };
        v.inner.push(Bytes::copy_from_slice(slice));
        NET_COMPUTE_OK
    })
}

/// Free a `(ptr, len)` snapshot payload heap-allocated by Go
/// inside [`SnapshotFn`]. Called by the Rust bridge once the
/// `Bytes` copy is taken.
///
/// # Safety
///
/// Pairs with Go-side `C.malloc`-equivalent allocations. Go
/// snapshot trampolines must allocate via `C.malloc` and hand us
/// the pointer; we release it through the registered deallocator.
/// NULL is a no-op.
#[no_mangle]
pub extern "C" fn net_compute_snapshot_bytes_free(ptr: *mut u8, _len: usize) {
    ffi_guard!((), {
        // N-8: pre-fix the combined `ptr.is_null() || len == 0` early-
        // return leaked any allocation a Go trampoline allocated via
        // `C.malloc(0)` (which on glibc returns a valid free-able
        // pointer with a zero requested size). CR-11 split the same
        // guard on the inbound paths (`GoBridge::snapshot` and
        // `parse_side`); this outbound free helper — declared in
        // `net.go.h` and callable directly by Go — kept the old
        // shape. The deallocator reads its metadata from the malloc
        // header so the `len` parameter is informational only.
        if ptr.is_null() {
            return;
        }
        // The Go side allocated via `C.malloc`; the Go-registered
        // deallocator is the matching release. No `unsafe` block: the
        // helper is safe to call, and the pointer's provenance is the
        // caller's contract, documented above.
        free_callback_buffer(ptr as *mut std::ffi::c_void);
    })
}

// =========================================================================
// GoBridge — `MeshDaemon` impl driven by the registered dispatcher
// =========================================================================

/// The out-pointer a Go snapshot callback writes, carried across the
/// [`run_go_callback`] thread hop.
struct CallbackPtr(*mut u8);

// SAFETY: the pointer is only an out-parameter slot. The callback thread
// writes it, the waiting thread reads it after `join`, and nothing
// dereferences it on the callback thread. The buffer it names is
// Go-allocated and freed only through `free_callback_buffer`, which is
// thread-agnostic.
unsafe impl Send for CallbackPtr {}

impl CallbackPtr {
    /// The out-parameter slot. A method, so a closure that uses it
    /// captures the whole (`Send`) wrapper rather than the bare pointer
    /// field, which edition-2021 disjoint capture would otherwise take.
    fn slot(&mut self) -> *mut *mut u8 {
        &mut self.0
    }
}

/// Daemon bridge holding a `daemon_id` (the Go-side registry key)
/// and the kind name for debug. `MeshDaemon` impls invoke the
/// registered dispatcher trampolines with this ID.
///
/// Phase 6 of `CAPABILITY_SYSTEM_SDK_PLAN.md`: holds the
/// `required_capabilities` / `optional_capabilities`
/// `CapabilitySet`s declared by the consumer at bridge
/// construction (via [`DaemonCapsFn`]). Empty defaults when no
/// dispatcher is installed; back-compat with pre-Phase-6
/// consumers.
///
/// Drop triggers [`FreeFn`] so the Go side can release its entry.
struct GoBridge {
    name: String,
    daemon_id: u64,
    required_capabilities: ::net::adapter::net::behavior::capability::CapabilitySet,
    optional_capabilities: ::net::adapter::net::behavior::capability::CapabilitySet,
}

impl GoBridge {
    /// Construct a bridge by querying the optional Phase 6 caps
    /// dispatcher. Used at both the spawn path and the
    /// migration-target factory closure so the same caps shape
    /// applies on reconstruction.
    fn build(name: String, daemon_id: u64) -> Self {
        let (required, optional) = fetch_daemon_caps(daemon_id);
        Self {
            name,
            daemon_id,
            required_capabilities: required,
            optional_capabilities: optional,
        }
    }
}

impl Drop for GoBridge {
    fn drop(&mut self) {
        if let Some(d) = DISPATCHER.get() {
            unsafe { (d.free)(self.daemon_id) };
        }
    }
}

impl MeshDaemon for GoBridge {
    fn name(&self) -> &str {
        &self.name
    }

    fn requirements(&self) -> CapabilityFilter {
        CapabilityFilter::default()
    }

    /// Phase 6 — declared via the optional caps dispatcher; empty
    /// default when no dispatcher is installed.
    fn required_capabilities(&self) -> ::net::adapter::net::behavior::capability::CapabilitySet {
        self.required_capabilities.clone()
    }

    /// Phase 6 — same shape as `required_capabilities`.
    fn optional_capabilities(&self) -> ::net::adapter::net::behavior::capability::CapabilitySet {
        self.optional_capabilities.clone()
    }

    fn process(&mut self, event: &CausalEvent) -> std::result::Result<Vec<Bytes>, CoreDaemonError> {
        let Some(d) = DISPATCHER.get() else {
            return Err(CoreDaemonError::ProcessFailed(
                "Go dispatcher not registered — call net_compute_set_dispatcher at init"
                    .to_string(),
            ));
        };
        let mut outputs = OutputsVec { inner: Vec::new() };
        let daemon_id = self.daemon_id;
        // GOFFI-01: Go's Process may call any blocking Go API.
        let Some(code) = run_go_callback(|| unsafe {
            (d.process)(
                daemon_id,
                event.link.origin_hash,
                event.link.sequence,
                event.payload.as_ptr(),
                event.payload.len(),
                &mut outputs,
            )
        }) else {
            return Err(CoreDaemonError::ProcessFailed(
                "the Go process callback could not run".to_string(),
            ));
        };
        if code != NET_COMPUTE_OK {
            return Err(CoreDaemonError::ProcessFailed(format!(
                "Go process callback returned {code}"
            )));
        }
        Ok(outputs.inner)
    }

    fn snapshot(&self) -> Option<Bytes> {
        let d = DISPATCHER.get()?;
        let mut ptr = CallbackPtr(std::ptr::null_mut());
        let mut len: usize = 0;
        let daemon_id = self.daemon_id;
        // GOFFI-01: Go's Snapshot may call any blocking Go API.
        let Some(code) =
            run_go_callback(|| unsafe { (d.snapshot)(daemon_id, ptr.slot(), &mut len) })
        else {
            eprintln!(
                "GoBridge::snapshot: the Go snapshot callback could not run; treating as None"
            );
            return None;
        };
        let ptr = ptr.0;
        if code != NET_COMPUTE_OK {
            eprintln!("GoBridge::snapshot: dispatcher returned {code}; treating as None");
            return None;
        }
        // CR-11: same shape as the cubic-ai fix in `parse_side`
        // (commit 38612b61). The previous combined
        // `ptr.is_null() || len == 0` early-return leaked the
        // non-NULL/zero-length case where the Go callback handed
        // back a valid `C.malloc` pointer with len=0. Split the
        // guards: NULL → return without freeing; zero-length
        // non-NULL → free first, then return.
        if ptr.is_null() {
            return None;
        }
        if len == 0 {
            free_callback_buffer(ptr as *mut std::ffi::c_void);
            return None;
        }
        // `slice::from_raw_parts` requires `len <= isize::MAX`; a Go
        // snapshot trampoline returning a bogus oversized length would
        // be UB. Free and treat as None, mirroring the core ffi guard.
        if len > isize::MAX as usize {
            free_callback_buffer(ptr as *mut std::ffi::c_void);
            return None;
        }
        // Copy the Go-allocated buffer into a Rust `Bytes` and
        // free the original so Go's malloc pool stays tidy.
        let slice = unsafe { std::slice::from_raw_parts(ptr, len) };
        let out = Bytes::copy_from_slice(slice);
        free_callback_buffer(ptr as *mut std::ffi::c_void);
        Some(out)
    }

    fn restore(&mut self, state: Bytes) -> std::result::Result<(), CoreDaemonError> {
        let Some(d) = DISPATCHER.get() else {
            return Err(CoreDaemonError::RestoreFailed(
                "Go dispatcher not registered".to_string(),
            ));
        };
        let daemon_id = self.daemon_id;
        // GOFFI-01: Go's Restore may call any blocking Go API.
        let Some(code) =
            run_go_callback(|| unsafe { (d.restore)(daemon_id, state.as_ptr(), state.len()) })
        else {
            return Err(CoreDaemonError::RestoreFailed(
                "the Go restore callback could not run".to_string(),
            ));
        };
        if code != NET_COMPUTE_OK {
            return Err(CoreDaemonError::RestoreFailed(format!(
                "Go restore callback returned {code}"
            )));
        }
        Ok(())
    }

    fn write_snapshot(&self, out: &mut dyn std::io::Write) -> std::io::Result<bool> {
        let Some((snapshot_chunk, _)) = CHUNK_DISPATCHER.get().copied() else {
            return Ok(false);
        };
        let daemon_id = self.daemon_id;
        write_pieces(out, |offset| {
            let mut ptr = CallbackPtr(std::ptr::null_mut());
            let mut len: usize = 0;
            // SAFETY: the dispatcher follows the contract of `SnapshotChunkFn`,
            // and both out-parameters outlive the call.
            let code = run_go_callback(|| unsafe {
                snapshot_chunk(daemon_id, offset, ptr.slot(), &mut len)
            });
            let ptr = ptr.0;
            // `slice::from_raw_parts` requires `len <= isize::MAX`.
            let usable = code == Some(NET_COMPUTE_OK) && len <= isize::MAX as usize;
            let piece = (!ptr.is_null() && usable).then(|| {
                // SAFETY: the callback says that there are `len` bytes there.
                Bytes::copy_from_slice(unsafe { std::slice::from_raw_parts(ptr, len) })
            });
            if !ptr.is_null() {
                free_callback_buffer(ptr as *mut std::ffi::c_void);
            }
            if usable {
                Ok(piece)
            } else {
                Err(std::io::Error::other(format!(
                    "Go snapshot-chunk callback failed: {code:?}"
                )))
            }
        })
    }

    fn restore_from(
        &mut self,
        state: &mut dyn std::io::Read,
        len: u64,
    ) -> std::result::Result<(), CoreDaemonError> {
        let daemon_id = self.daemon_id;
        let put = |chunk: &[u8], offset: u64| {
            let (_, restore_chunk) = CHUNK_DISPATCHER.get().copied()?;
            // SAFETY: the dispatcher follows the contract of `RestoreChunkFn`,
            // and the piece outlives the call.
            run_go_callback(|| unsafe {
                restore_chunk(daemon_id, chunk.as_ptr(), chunk.len(), offset, len)
            })
        };
        let failed = |code: Option<c_int>| {
            CoreDaemonError::RestoreFailed(format!("Go restore-chunk callback failed: {code:?}"))
        };
        if CHUNK_DISPATCHER.get().is_some() {
            match put(&[], 0) {
                Some(NET_COMPUTE_OK) => {
                    return restore_pieces(state, |chunk, offset| match put(chunk, offset) {
                        Some(NET_COMPUTE_OK) => Ok(()),
                        code => Err(failed(code)),
                    });
                }
                Some(NET_COMPUTE_CHUNKS_UNSUPPORTED) => {}
                code => return Err(failed(code)),
            }
        }
        let state = read_state(state, len)?;
        self.restore(state)
    }
}

// =========================================================================
// DaemonHandle — thin C-ABI wrapper around the SDK handle
// =========================================================================

/// Opaque handle returned by `net_compute_spawn`. Holds the SDK
/// handle plus the `origin_hash` / `entity_id` accessors the Go
/// side surfaces as methods.
pub struct DaemonHandleC {
    origin_hash: u64,
    entity_id: [u8; 32],
    #[allow(dead_code)]
    inner: SdkDaemonHandle,
}

/// Read the daemon's `origin_hash`. Returns 0 on NULL handle
/// (callers can't hit this normally — a spawned daemon always
/// has a non-zero origin_hash).
#[no_mangle]
pub extern "C" fn net_compute_daemon_handle_origin_hash(h: *const DaemonHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.origin_hash
    })
}

/// Copy the 32-byte `entity_id` into `out[0..32]`. Returns
/// [`NET_COMPUTE_OK`] / [`NET_COMPUTE_ERR_NULL`].
#[no_mangle]
pub extern "C" fn net_compute_daemon_handle_entity_id(
    h: *const DaemonHandleC,
    out: *mut u8,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        unsafe {
            std::ptr::copy_nonoverlapping(h.entity_id.as_ptr(), out, 32);
        }
        NET_COMPUTE_OK
    })
}

/// Free the handle. The daemon itself keeps running — call
/// [`net_compute_runtime_stop`] first to tear it down.
#[no_mangle]
pub extern "C" fn net_compute_daemon_handle_free(h: *mut DaemonHandleC) {
    ffi_guard!((), {
        if h.is_null() {
            return;
        }
        unsafe {
            let _ = Box::from_raw(h);
        }
    })
}

// =========================================================================
// Spawn / stop / deliver
// =========================================================================

/// Spawn a Go daemon. `daemon_id` is the Go-side registry key that
/// the dispatcher trampolines will use to look up the daemon
/// instance on every `process` / `snapshot` / `restore` callback.
///
/// `identity_seed` must point to 32 bytes of ed25519 seed.
/// `kind_ptr` + `kind_len`: UTF-8 name the caller registered via
/// [`net_compute_register_factory`] (sub-step 2 doesn't actually
/// require prior registration; the lookup happens on the SDK side
/// via `spawn_with_daemon`, which takes the bridge directly).
///
/// On success, writes the `DaemonHandleC*` to `*out_handle` and
/// returns [`NET_COMPUTE_OK`]. On failure, leaves `*out_handle =
/// NULL` and populates `*err_out` with a structured detail.
///
/// # Safety
///
/// See field docs. `daemon_id` must match a live Go-side entry;
/// we don't validate but the dispatcher trampolines will treat an
/// unknown ID as a daemon-side error.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_spawn(
    handle: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
    identity_seed: *const u8,
    daemon_id: u64,
    auto_snapshot_interval: u64,
    max_log_entries: u32,
    out_handle: *mut *mut DaemonHandleC,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if kind_ptr.is_null() || identity_seed.is_null() || out_handle.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let Some(kind) = cstr_to_string(kind_ptr, kind_len) else {
            return NET_COMPUTE_ERR_NULL;
        };
        // Copy the 32-byte seed — the SDK `Identity::from_seed` takes
        // `[u8; 32]` by value and we don't want to hold onto Go's
        // backing memory past the call.
        let mut seed = [0u8; 32];
        unsafe {
            std::ptr::copy_nonoverlapping(identity_seed, seed.as_mut_ptr(), 32);
        }
        let sdk_identity = SdkIdentity::from_seed(seed);

        let mut cfg = DaemonHostConfig {
            auto_snapshot_interval,
            ..DaemonHostConfig::default()
        };
        if max_log_entries > 0 {
            cfg.max_log_entries = max_log_entries;
        }

        let bridge = Box::new(GoBridge::build(kind.clone(), daemon_id));
        // kind_factory for migration-target reconstruction. Uses a
        // loud-failure bridge: if a migration lands here before the
        // caller has also installed `RegisterFactoryFunc` for this
        // kind, the migration fails visibly on first `restore` /
        // `process` rather than silently accepting events into a
        // noop.
        let kind_for_fallback = kind.clone();
        let kind_factory = move || -> Box<dyn MeshDaemon> {
            Box::new(ReconstructionErrorBridge::new(
            kind_for_fallback.clone(),
            "spawn-side kind registration does not route to a Go factory; call DaemonRuntime.RegisterFactoryFunc before the migration lands",
        ))
        };

        let inner = h.inner.clone();
        let result = block_on(async move {
            inner
                .spawn_with_daemon(sdk_identity, cfg, bridge, kind_factory)
                .await
        });
        match result {
            Ok(sdk_handle) => {
                let origin_hash = sdk_handle.origin_hash;
                let entity_id = *sdk_handle.entity_id.as_bytes();
                let boxed = Box::new(DaemonHandleC {
                    origin_hash,
                    entity_id,
                    inner: sdk_handle,
                });
                unsafe {
                    *out_handle = Box::into_raw(boxed);
                }
                NET_COMPUTE_OK
            }
            Err(e) => {
                unsafe {
                    *out_handle = std::ptr::null_mut();
                }
                write_err(err_out, &e.to_string());
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Stop a daemon by `origin_hash`. Idempotent during shutdown.
/// Returns [`NET_COMPUTE_OK`] on success or one of the
/// `NET_COMPUTE_ERR_*` constants on failure.
#[no_mangle]
pub extern "C" fn net_compute_runtime_stop(
    handle: *mut DaemonRuntimeHandle,
    origin_hash: u64,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let inner = h.inner.clone();
        match block_on(async move { inner.stop(origin_hash).await }) {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => {
                write_err(err_out, &e.to_string());
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Take a snapshot of the daemon identified by `origin_hash`.
/// Returns the daemon's serialized state bytes in a one-element
/// `OutputsVec`, or an empty `OutputsVec` if the daemon is
/// stateless (no `snapshot` method, or snapshot returned nil).
///
/// The wire format is the core's `StateSnapshot::to_bytes`
/// encoding — round-trip via [`net_compute_spawn_from_snapshot`].
///
/// Caller reads via `net_compute_outputs_len` / `_at` and frees
/// via `net_compute_outputs_free`, same as `deliver`.
#[no_mangle]
pub extern "C" fn net_compute_runtime_snapshot(
    handle: *mut DaemonRuntimeHandle,
    origin_hash: u64,
    out_outputs: *mut *mut OutputsVec,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_outputs.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let inner = h.inner.clone();
        let result = block_on(async move { inner.snapshot(origin_hash).await });
        match result {
            Ok(opt) => {
                let vec = match opt {
                    Some(snap) => OutputsVec {
                        inner: vec![Bytes::from(snap.to_bytes())],
                    },
                    None => OutputsVec { inner: Vec::new() },
                };
                unsafe {
                    *out_outputs = Box::into_raw(Box::new(vec));
                }
                NET_COMPUTE_OK
            }
            Err(e) => {
                unsafe {
                    *out_outputs = std::ptr::null_mut();
                }
                write_err(err_out, &e.to_string());
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Spawn a daemon from a previously-taken snapshot. Parallels
/// [`net_compute_spawn`] but seeds the daemon's initial state
/// from `snapshot_bytes` by calling its `restore` method before
/// any events land.
///
/// `snapshot_bytes` MUST be the exact buffer returned by a prior
/// [`net_compute_runtime_snapshot`] call; corrupted bytes surface
/// as `snapshot decode failed`.
///
/// Identity check: the snapshot's `entity_id` must match the
/// caller's identity — mismatch surfaces as
/// `daemon: snapshot identity mismatch`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_spawn_from_snapshot(
    handle: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
    identity_seed: *const u8,
    snapshot_ptr: *const u8,
    snapshot_len: usize,
    daemon_id: u64,
    auto_snapshot_interval: u64,
    max_log_entries: u32,
    out_handle: *mut *mut DaemonHandleC,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if kind_ptr.is_null() || identity_seed.is_null() || out_handle.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        if snapshot_len > 0 && snapshot_ptr.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        // `slice::from_raw_parts` requires `len <= isize::MAX` (core ffi guard).
        if snapshot_len > isize::MAX as usize {
            return NET_COMPUTE_ERR_NULL;
        }
        let Some(kind) = cstr_to_string(kind_ptr, kind_len) else {
            return NET_COMPUTE_ERR_NULL;
        };

        // Decode the snapshot up front so a corrupted buffer surfaces
        // with a clean message before we build a bridge / register a
        // daemon_id.
        let snap_bytes = if snapshot_len == 0 {
            &[] as &[u8]
        } else {
            unsafe { std::slice::from_raw_parts(snapshot_ptr, snapshot_len) }
        };
        let Some(snapshot_decoded) = StateSnapshot::from_bytes(snap_bytes) else {
            write_err(err_out, "snapshot decode failed");
            return NET_COMPUTE_ERR_CALL_FAILED;
        };

        let mut seed = [0u8; 32];
        unsafe {
            std::ptr::copy_nonoverlapping(identity_seed, seed.as_mut_ptr(), 32);
        }
        let sdk_identity = SdkIdentity::from_seed(seed);

        let mut cfg = DaemonHostConfig {
            auto_snapshot_interval,
            ..DaemonHostConfig::default()
        };
        if max_log_entries > 0 {
            cfg.max_log_entries = max_log_entries;
        }

        let bridge = Box::new(GoBridge::build(kind.clone(), daemon_id));
        // Same loud-failure fallback rationale as the plain-spawn
        // path above — see the comment there.
        let kind_for_fallback = kind.clone();
        let kind_factory = move || -> Box<dyn MeshDaemon> {
            Box::new(ReconstructionErrorBridge::new(
            kind_for_fallback.clone(),
            "spawn-from-snapshot kind registration does not route to a Go factory; call DaemonRuntime.RegisterFactoryFunc before the migration lands",
        ))
        };

        let inner = h.inner.clone();
        let result = block_on(async move {
            inner
                .spawn_from_snapshot_with_daemon(
                    sdk_identity,
                    snapshot_decoded,
                    cfg,
                    bridge,
                    kind_factory,
                )
                .await
        });
        match result {
            Ok(sdk_handle) => {
                let origin_hash = sdk_handle.origin_hash;
                let entity_id = *sdk_handle.entity_id.as_bytes();
                let boxed = Box::new(DaemonHandleC {
                    origin_hash,
                    entity_id,
                    inner: sdk_handle,
                });
                unsafe {
                    *out_handle = Box::into_raw(boxed);
                }
                NET_COMPUTE_OK
            }
            Err(e) => {
                unsafe {
                    *out_handle = std::ptr::null_mut();
                }
                write_err(err_out, &e.to_string());
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

// =========================================================================
// Migration — start / expect / register_target_identity / phase
// =========================================================================

/// Opaque handle returned by `net_compute_start_migration*`. Wraps
/// the SDK `MigrationHandle` plus cached `origin_hash` /
/// `source_node` / `target_node` for zero-cost accessors from Go.
pub struct MigrationHandleC {
    origin_hash: u64,
    source_node: u64,
    target_node: u64,
    inner: SdkMigrationHandle,
}

/// Free a migration handle. Dropping the Go-side handle does NOT
/// cancel the migration — the orchestrator keeps driving it in
/// the background. Idempotent on NULL.
#[no_mangle]
pub extern "C" fn net_compute_migration_handle_free(h: *mut MigrationHandleC) {
    ffi_guard!((), {
        if h.is_null() {
            return;
        }
        unsafe {
            let _ = Box::from_raw(h);
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_migration_handle_origin_hash(h: *const MigrationHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.origin_hash
    })
}

#[no_mangle]
pub extern "C" fn net_compute_migration_handle_source_node(h: *const MigrationHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.source_node
    })
}

#[no_mangle]
pub extern "C" fn net_compute_migration_handle_target_node(h: *const MigrationHandleC) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.target_node
    })
}

/// Return the current migration phase as a CString, or NULL if
/// the migration has left the orchestrator's records (terminal
/// success or abort). Caller frees via
/// [`net_compute_free_cstring`].
#[no_mangle]
pub extern "C" fn net_compute_migration_handle_phase(h: *const MigrationHandleC) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return std::ptr::null_mut();
        };
        match h.inner.phase() {
            Some(p) => CString::new(migration_phase_str(p))
                .map(|c| c.into_raw())
                .unwrap_or(std::ptr::null_mut()),
            None => std::ptr::null_mut(),
        }
    })
}

/// Block until the migration reaches a terminal state. Returns
/// [`NET_COMPUTE_OK`] on `Complete`; on abort/failure writes a
/// structured `migration: <kind>[: detail]` body to `*err_out`.
#[no_mangle]
pub extern "C" fn net_compute_migration_handle_wait(
    h: *mut MigrationHandleC,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let handle = h.inner.clone();
        match block_on(async move { handle.wait().await }) {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => {
                write_err(err_out, &format_sdk_error(&e));
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Like `wait` with a caller-controlled timeout in milliseconds.
#[no_mangle]
pub extern "C" fn net_compute_migration_handle_wait_with_timeout(
    h: *mut MigrationHandleC,
    timeout_ms: u64,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let handle = h.inner.clone();
        match block_on(async move {
            handle
                .wait_with_timeout(std::time::Duration::from_millis(timeout_ms))
                .await
        }) {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => {
                write_err(err_out, &format_sdk_error(&e));
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Request cancellation. Best-effort; past `cutover` the routing
/// flip cannot be cleanly undone.
#[no_mangle]
pub extern "C" fn net_compute_migration_handle_cancel(
    h: *mut MigrationHandleC,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let handle = &h.inner;
        match block_on(async move { handle.cancel().await }) {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => {
                write_err(err_out, &format_sdk_error(&e));
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Start a migration with default options. Returns a boxed
/// `MigrationHandleC*` via `*out_handle` on success. On failure,
/// `*out_handle` is NULL and `*err_out` carries the structured
/// `migration: <kind>[: detail]` body.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_start_migration(
    handle: *mut DaemonRuntimeHandle,
    origin_hash: u64,
    source_node: u64,
    target_node: u64,
    transport_identity: u8,  // 0 = false, non-zero = true
    retry_not_ready_ms: u64, // 0 = disabled
    out_handle: *mut *mut MigrationHandleC,
    err_out: *mut *mut c_char,
) -> c_int {
    net_compute_start_migration_with_progress_timeout(
        handle,
        origin_hash,
        source_node,
        target_node,
        transport_identity,
        retry_not_ready_ms,
        0,
        out_handle,
        err_out,
    )
}

/// `net_compute_start_migration` with a limit on how long the migration may
/// go without progress before it fails. `progress_timeout_ms` = 0 keeps the
/// default (60 s).
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_start_migration_with_progress_timeout(
    handle: *mut DaemonRuntimeHandle,
    origin_hash: u64,
    source_node: u64,
    target_node: u64,
    transport_identity: u8,   // 0 = false, non-zero = true
    retry_not_ready_ms: u64,  // 0 = disabled
    progress_timeout_ms: u64, // 0 = the default
    out_handle: *mut *mut MigrationHandleC,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_handle.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let mut opts = MigrationOpts {
            transport_identity: transport_identity != 0,
            retry_not_ready: if retry_not_ready_ms == 0 {
                None
            } else {
                Some(std::time::Duration::from_millis(retry_not_ready_ms))
            },
            ..Default::default()
        };
        if progress_timeout_ms != 0 {
            opts.progress_timeout = std::time::Duration::from_millis(progress_timeout_ms);
        }

        let inner = h.inner.clone();
        let result = block_on(async move {
            inner
                .start_migration_with(origin_hash, source_node, target_node, opts)
                .await
        });
        match result {
            Ok(mig) => {
                let boxed = Box::new(MigrationHandleC {
                    origin_hash: mig.origin_hash,
                    source_node: mig.source_node,
                    target_node: mig.target_node,
                    inner: mig,
                });
                unsafe {
                    *out_handle = Box::into_raw(boxed);
                }
                NET_COMPUTE_OK
            }
            Err(e) => {
                unsafe {
                    *out_handle = std::ptr::null_mut();
                }
                write_err(err_out, &format_sdk_error(&e));
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Declare on the target side that a migration will land here for
/// `origin_hash` of `kind`. Registers a placeholder factory —
/// identity comes from the migration snapshot's envelope.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_expect_migration(
    handle: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
    origin_hash: u64,
    auto_snapshot_interval: u64,
    max_log_entries: u32,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let Some(kind) = cstr_to_string(kind_ptr, kind_len) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let mut cfg = DaemonHostConfig {
            auto_snapshot_interval,
            ..DaemonHostConfig::default()
        };
        if max_log_entries > 0 {
            cfg.max_log_entries = max_log_entries;
        }
        match h.inner.expect_migration(&kind, origin_hash, cfg) {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => {
                write_err(err_out, &format_sdk_error(&e));
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Pre-register a target-side identity for a migration that will
/// NOT carry an identity envelope (source used
/// `transport_identity=false`). `identity_seed` = 32 bytes.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_register_migration_target_identity(
    handle: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
    identity_seed: *const u8,
    auto_snapshot_interval: u64,
    max_log_entries: u32,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if identity_seed.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let Some(kind) = cstr_to_string(kind_ptr, kind_len) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let mut seed = [0u8; 32];
        unsafe {
            std::ptr::copy_nonoverlapping(identity_seed, seed.as_mut_ptr(), 32);
        }
        let sdk_identity = SdkIdentity::from_seed(seed);
        let mut cfg = DaemonHostConfig {
            auto_snapshot_interval,
            ..DaemonHostConfig::default()
        };
        if max_log_entries > 0 {
            cfg.max_log_entries = max_log_entries;
        }
        match h
            .inner
            .register_migration_target_identity(&kind, sdk_identity, cfg)
        {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => {
                write_err(err_out, &format_sdk_error(&e));
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Query the orchestrator's migration phase for `origin_hash`.
/// Returns NULL if no migration is in flight for that origin
/// (either never started or already cleaned up). Caller frees via
/// [`net_compute_free_cstring`] on a non-NULL return.
#[no_mangle]
pub extern "C" fn net_compute_migration_phase(
    handle: *mut DaemonRuntimeHandle,
    origin_hash: u64,
) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return std::ptr::null_mut();
        };
        match h.inner.migration_phase(origin_hash) {
            Some(p) => CString::new(migration_phase_str(p))
                .map(|c| c.into_raw())
                .unwrap_or(std::ptr::null_mut()),
            None => std::ptr::null_mut(),
        }
    })
}

/// The daemons that this node keeps frozen: handed over, and not known to be
/// live on their target. A JSON array of objects with `origin_hash`,
/// `other_node`, `reason` (`target-silent`, `target-waiting`, `target-lost-it` or
/// `taken-back`) and `age_ms`. NULL on a NULL handle. Caller frees via
/// [`net_compute_free_cstring`].
#[no_mangle]
pub extern "C" fn net_compute_frozen_daemons_json(handle: *mut DaemonRuntimeHandle) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        // SAFETY: the caller passes a live handle or NULL.
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return std::ptr::null_mut();
        };
        let frozen = h.inner.frozen_daemons().into_iter();
        let entries: Vec<String> = frozen
            .map(|it| {
                format!(
                    r#"{{"origin_hash":{},"other_node":{},"reason":"{}","age_ms":{}}}"#,
                    it.origin_hash,
                    it.other_node,
                    it.reason.as_str(),
                    it.age.as_millis(),
                )
            })
            .collect();
        CString::new(format!("[{}]", entries.join(",")))
            .map(|c| c.into_raw())
            .unwrap_or(std::ptr::null_mut())
    })
}

/// Have a frozen daemon go on here, because its target is gone for good. Sets
/// `*out_goes_on` to 1 if it does, and to 0 if the target still answers: it then
/// has to drop its copy first, and the daemon goes on by itself. Only to be
/// called if the target is down and stays down, as it can start a second copy.
///
/// On failure, writes a heap-allocated `char*` detail to `*err_out` (caller
/// frees with [`net_compute_free_cstring`]) and returns
/// [`NET_COMPUTE_ERR_CALL_FAILED`].
#[no_mangle]
pub extern "C" fn net_compute_bring_back(
    handle: *mut DaemonRuntimeHandle,
    origin_hash: u64,
    out_goes_on: *mut u8,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        // SAFETY: the caller passes a live handle or NULL.
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_goes_on.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let inner = h.inner.clone();
        match block_on(async move { inner.bring_back(origin_hash).await }) {
            Ok(goes_on) => {
                // SAFETY: not NULL, and the caller passes a writable byte.
                unsafe { *out_goes_on = u8::from(goes_on) };
                NET_COMPUTE_OK
            }
            Err(e) => {
                write_err(err_out, &format_sdk_error(&e));
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Deliver one event to the daemon at `origin_hash`. The Go
/// dispatcher's `process` callback fires with the same event
/// fields; the daemon's outputs push into a fresh `OutputsVec`
/// and the caller receives them via `outputs` (must be non-NULL).
///
/// The caller is responsible for reading the outputs before the
/// next deliver — [`net_compute_outputs_len`] /
/// [`net_compute_outputs_at`] / [`net_compute_outputs_free`] drain them.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_runtime_deliver(
    handle: *mut DaemonRuntimeHandle,
    origin_hash: u64,
    event_origin_hash: u64,
    event_sequence: u64,
    event_payload: *const u8,
    event_payload_len: usize,
    out_outputs: *mut *mut OutputsVec,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { handle.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_outputs.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        if event_payload_len > 0 && event_payload.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        // `slice::from_raw_parts` requires `len <= isize::MAX`; reject a
        // `(size_t)-1` from cgo before it reaches the read (core ffi guard).
        if event_payload_len > isize::MAX as usize {
            return NET_COMPUTE_ERR_NULL;
        }
        let payload = if event_payload_len == 0 {
            Bytes::new()
        } else {
            let slice = unsafe { std::slice::from_raw_parts(event_payload, event_payload_len) };
            Bytes::copy_from_slice(slice)
        };
        let event = CausalEvent {
            link: net::adapter::net::state::causal::CausalLink {
                origin_hash: event_origin_hash,
                horizon_encoded: 0,
                sequence: event_sequence,
                parent_hash: 0,
            },
            payload,
            received_at: 0,
        };

        // `deliver` is synchronous. It used to run inside `block_on`,
        // which entered the runtime context only to call it, so the Go
        // `Process` callback ran inside that context, and any blocking Go
        // API it used (`Snapshot` of another daemon, a call on another
        // runtime) aborted the process (BUG_AUDIT_2026_11_14 GOFFI-01).
        // Called directly, it enters no context and the callback runs
        // inline (`run_go_callback`).
        let result = h.inner.deliver(origin_hash, &event);
        match result {
            Ok(outputs) => {
                let vec = OutputsVec {
                    inner: outputs.into_iter().map(|ev| ev.payload.clone()).collect(),
                };
                unsafe {
                    *out_outputs = Box::into_raw(Box::new(vec));
                }
                NET_COMPUTE_OK
            }
            Err(e) => {
                unsafe {
                    *out_outputs = std::ptr::null_mut();
                }
                write_err(err_out, &e.to_string());
                NET_COMPUTE_ERR_CALL_FAILED
            }
        }
    })
}

/// Return the number of outputs stored in `vec`. Returns `0` on
/// NULL.
#[no_mangle]
pub extern "C" fn net_compute_outputs_len(vec: *const OutputsVec) -> usize {
    ffi_guard!(0, {
        let Some(v) = (unsafe { vec.as_ref() }) else {
            return 0;
        };
        v.inner.len()
    })
}

/// Copy the `idx`-th output payload's `(ptr, len)` into
/// `*out_ptr` / `*out_len`. The pointer is borrowed from the vec —
/// caller must copy before the next [`net_compute_outputs_free`].
#[no_mangle]
pub extern "C" fn net_compute_outputs_at(
    vec: *const OutputsVec,
    idx: usize,
    out_ptr: *mut *const u8,
    out_len: *mut usize,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(v) = (unsafe { vec.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_ptr.is_null() || out_len.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let Some(b) = v.inner.get(idx) else {
            return NET_COMPUTE_ERR_NULL;
        };
        unsafe {
            *out_ptr = b.as_ptr();
            *out_len = b.len();
        }
        NET_COMPUTE_OK
    })
}

/// Free the outputs vec produced by
/// [`net_compute_runtime_deliver`]. Idempotent on NULL.
#[no_mangle]
pub extern "C" fn net_compute_outputs_free(vec: *mut OutputsVec) {
    ffi_guard!((), {
        if vec.is_null() {
            return;
        }
        unsafe {
            let _ = Box::from_raw(vec);
        }
    })
}

// =========================================================================
// ReconstructionErrorBridge — loud-failure fallback for factory errors
// =========================================================================

/// Fallback `MeshDaemon` used when a migration-target factory
/// reconstruction fails (Go dispatcher missing, Go factory returned
/// non-OK, register-factory-without-func placeholder, etc.).
///
/// **Why loud, not silent.** The previous implementation
/// (`NoopBridge`) returned `Ok(vec![])` from `process`, which made
/// migrations appear to succeed on the target even though every
/// event the daemon received was silently dropped. Operators saw
/// "migration completed" alongside vanishing event throughput and
/// no diagnostic. This bridge instead:
///
/// - Returns `CoreDaemonError::RestoreFailed` from `restore`, so
///   the migration's restore phase fails visibly with a typed
///   error carrying the underlying reason.
/// - Returns `CoreDaemonError::ProcessFailed` from every `process`
///   call, so stateless migrations (where `restore` isn't
///   exercised) still surface a failure on the first event.
///
/// Mirrors the same fix applied to the NAPI and PyO3 bindings —
/// see `bindings/node/src/compute.rs` and
/// `bindings/python/src/compute.rs` for the peer implementations.
struct ReconstructionErrorBridge {
    name: String,
    reason: String,
}

impl ReconstructionErrorBridge {
    fn new(name: String, reason: impl Into<String>) -> Self {
        Self {
            name,
            reason: reason.into(),
        }
    }

    fn err_msg(&self, op: &str) -> String {
        format!(
            "reconstruction failed for daemon kind '{}' on {}: {}",
            self.name, op, self.reason,
        )
    }
}

impl MeshDaemon for ReconstructionErrorBridge {
    fn name(&self) -> &str {
        &self.name
    }

    fn requirements(&self) -> CapabilityFilter {
        CapabilityFilter::default()
    }

    fn process(
        &mut self,
        _event: &CausalEvent,
    ) -> std::result::Result<Vec<Bytes>, CoreDaemonError> {
        Err(CoreDaemonError::ProcessFailed(self.err_msg("process")))
    }

    fn restore(&mut self, _state: Bytes) -> std::result::Result<(), CoreDaemonError> {
        Err(CoreDaemonError::RestoreFailed(self.err_msg("restore")))
    }
}

// =========================================================================
// Helpers
// =========================================================================

fn write_err(out: *mut *mut c_char, msg: &str) {
    if out.is_null() {
        return;
    }
    match CString::new(msg) {
        Ok(c) => unsafe {
            *out = c.into_raw();
        },
        Err(_) => unsafe {
            // Message contained an interior NUL — shouldn't happen
            // with our own errors; null-out rather than panic.
            *out = std::ptr::null_mut();
        },
    }
}

/// # Safety
///
/// Caller guarantees `ptr` is a valid read-only pointer to a UTF-8
/// byte sequence of `len` bytes (no trailing NUL required).
fn cstr_to_string(ptr: *const c_char, len: usize) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    // `slice::from_raw_parts` requires `len <= isize::MAX`. A C caller
    // passing a sign-extended `-1` (or any `len > isize::MAX as usize`)
    // is immediate UB before any other validation runs. Reject — the
    // core `ffi/mod.rs` guards every such site. Mirrors that contract.
    if len > isize::MAX as usize {
        return None;
    }
    let bytes = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
    std::str::from_utf8(bytes).ok().map(|s| s.to_string())
}

// =========================================================================
// Test-only helpers — compiled only under `--features test-helpers`.
//
// These symbols exist for the `go test` suite's group-placement
// fixtures. Production builds of the cdylib ship without this
// feature, so `libnet_compute.{dylib,so}` does not export the
// helpers and the Go production wrapper (which elides its
// `TestInjectSyntheticPeer` under the same build tag) never
// references them. A consumer bypassing the Go wrapper with
// `dlsym` would find the symbol missing in a shipped binary.
// =========================================================================

/// **Test-only** helper for `groups_test.go`. Injects a synthetic
/// capability announcement directly into the caller-provided
/// mesh's capability index so `place_with_spread` has enough
/// candidates for `ReplicaGroup` / `ForkGroup` / `StandbyGroup`
/// tests without a real handshake.
///
/// Production code should NOT use this — the mesh's normal
/// `announce_capabilities` is what peers broadcast through at
/// runtime. Gated behind the `test-helpers` feature so the symbol
/// is absent from release binaries.
///
/// # Safety
///
/// `mesh_arc` must be a pointer returned by `net_mesh_arc_clone`
/// (from `net::ffi::mesh`); it is NOT consumed by this call.
#[cfg(feature = "test-helpers")]
#[no_mangle]
pub extern "C" fn net_compute_test_inject_synthetic_peer(
    mesh_arc: *mut std::sync::Arc<MeshNode>,
    node_id: u64,
) {
    ffi_guard!((), {
        use net::adapter::net::behavior::capability::{CapabilityAnnouncement, CapabilitySet};
        use net::adapter::net::identity::EntityId;
        if mesh_arc.is_null() {
            return;
        }
        let arc = unsafe { &*mesh_arc };
        let eid = EntityId::from_bytes([0u8; 32]);
        arc.test_inject_capability_announcement(CapabilityAnnouncement::new(
            node_id,
            eid,
            1,
            CapabilitySet::new(),
        ));
    })
}

/// Test-only — same shape as
/// [`net_compute_test_inject_synthetic_peer`] but takes a
/// JSON-encoded `[string, ...]` list of canonical tag strings to
/// install on the synthetic peer. Used by the Phase 6c
/// capability-aggregation smoke tests to stage multi-bucket
/// fixtures without spinning up multiple meshes.
///
/// `tags_json` may be NULL — equivalent to an empty list.
///
/// # Safety
///
/// `mesh_arc` must be a pointer returned by `net_mesh_arc_clone`.
/// `tags_json`, if non-NULL, must point at a NUL-terminated UTF-8
/// string valid for the duration of the call.
#[cfg(feature = "test-helpers")]
#[no_mangle]
pub extern "C" fn net_compute_test_inject_synthetic_peer_with_tags(
    mesh_arc: *mut std::sync::Arc<MeshNode>,
    node_id: u64,
    tags_json: *const c_char,
) {
    ffi_guard!((), {
        use net::adapter::net::behavior::capability::{CapabilityAnnouncement, CapabilitySet};
        use net::adapter::net::behavior::Tag;
        use net::adapter::net::identity::EntityId;
        use std::ffi::CStr;
        if mesh_arc.is_null() {
            return;
        }
        let arc = unsafe { &*mesh_arc };
        let tags: Vec<String> = if tags_json.is_null() {
            Vec::new()
        } else {
            let s = match unsafe { CStr::from_ptr(tags_json) }.to_str() {
                Ok(s) => s,
                Err(_) => return,
            };
            match serde_json::from_str(s) {
                Ok(v) => v,
                Err(_) => return,
            }
        };
        let mut caps = CapabilitySet::new();
        for s in tags {
            if let Ok(t) = Tag::parse(&s) {
                caps.tags.insert(t);
            }
        }
        let eid = EntityId::from_bytes([0u8; 32]);
        arc.test_inject_capability_announcement(CapabilityAnnouncement::new(node_id, eid, 1, caps));
    })
}

// =========================================================================
// Groups — Stage 4 of SDK_GROUPS_SURFACE_PLAN.md
// =========================================================================

use net_sdk::groups::{
    ForkGroup as SdkForkGroup, ForkGroupConfig as SdkForkGroupConfig, ForkRecord as SdkForkRecord,
    GroupError as SdkGroupError, GroupHealth as SdkGroupHealth, MemberInfo as SdkMemberInfo,
    MemberRole as SdkMemberRole, ReplicaGroup as SdkReplicaGroup,
    ReplicaGroupConfig as SdkReplicaGroupConfig, RequestContext as SdkRequestContext,
    StandbyGroup as SdkStandbyGroup, StandbyGroupConfig as SdkStandbyGroupConfig,
};

/// Format an SDK `GroupError` into the stable
/// `group: <kind>[: detail]` body the Go side parses via
/// `migrationErr`-style helpers.
fn format_group_error(e: &SdkGroupError) -> String {
    match e {
        SdkGroupError::NotReady => "group: not-ready".to_string(),
        SdkGroupError::FactoryNotFound(kind) => {
            format!("group: factory-not-found: {kind}")
        }
        SdkGroupError::Daemon(d) => format!("group: daemon: {d}"),
        SdkGroupError::Core(core) => format_core_group_error(core),
    }
}

fn format_core_group_error(e: &net::adapter::net::compute::GroupError) -> String {
    use net::adapter::net::compute::GroupError as C;
    match e {
        C::NoHealthyMember => "group: no-healthy-member".to_string(),
        C::PlacementFailed(msg) => format!("group: placement-failed: {msg}"),
        C::RegistryFailed(msg) => format!("group: registry-failed: {msg}"),
        C::InvalidConfig(msg) => format!("group: invalid-config: {msg}"),
        C::ReplayFailed { ordinal, reason } => {
            format!("group: replay-failed: input {ordinal}: {reason}")
        }
    }
}

fn group_err_out(err_out: *mut *mut c_char, e: &SdkGroupError) -> c_int {
    write_err(err_out, &format_group_error(e));
    NET_COMPUTE_ERR_CALL_FAILED
}

/// Same wire format as [`group_err_out`] but takes a raw reason
/// string — used on the FFI-side validation paths (e.g. u32→u8
/// overflow) that detect the error before it reaches the SDK.
/// The reason is expected to already include the `group: <kind>`
/// prefix (e.g. `"invalid-config: replica count 300 exceeds 255"`).
fn group_err_out_reason(err_out: *mut *mut c_char, reason: String) -> c_int {
    write_err(err_out, &format!("group: {reason}"));
    NET_COMPUTE_ERR_CALL_FAILED
}

fn parse_seed(ptr: *const u8) -> Option<[u8; 32]> {
    if ptr.is_null() {
        return None;
    }
    let mut seed = [0u8; 32];
    unsafe {
        std::ptr::copy_nonoverlapping(ptr, seed.as_mut_ptr(), 32);
    }
    Some(seed)
}

fn parse_strategy(
    ptr: *const c_char,
    len: usize,
) -> Option<net::adapter::net::behavior::loadbalance::Strategy> {
    use net::adapter::net::behavior::loadbalance::Strategy;
    match cstr_to_string(ptr, len)?.as_str() {
        "round-robin" => Some(Strategy::RoundRobin),
        "consistent-hash" => Some(Strategy::ConsistentHash),
        "least-load" => Some(Strategy::LeastLoad),
        "least-connections" => Some(Strategy::LeastConnections),
        "random" => Some(Strategy::Random),
        _ => None,
    }
}

fn health_status(h: SdkGroupHealth) -> (c_int, u32, u32) {
    // Encode GroupHealth as three ints:
    //   status: 0 = healthy, 1 = degraded, 2 = dead
    //   healthy: number of healthy members (0 if status != degraded)
    //   total: total member count (0 if status != degraded)
    match h {
        SdkGroupHealth::Healthy => (0, 0, 0),
        SdkGroupHealth::Degraded { healthy, total } => (1, healthy as u32, total as u32),
        SdkGroupHealth::Dead => (2, 0, 0),
    }
}

/// Simple JSON encoder for member arrays. Avoids pulling `serde`
/// into `compute-ffi` just for one function.
fn members_to_json(members: &[SdkMemberInfo]) -> String {
    let mut out = String::from("[");
    for (i, m) in members.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            r#"{{"index":{},"origin_hash":{},"node_id":{},"entity_id":"{}","healthy":{}}}"#,
            m.index,
            m.origin_hash,
            m.node_id,
            hex_encode(&m.entity_id_bytes),
            m.healthy,
        ));
    }
    out.push(']');
    out
}

fn fork_records_to_json(records: &[SdkForkRecord]) -> String {
    let mut out = String::from("[");
    for (i, r) in records.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let snap = match r.from_snapshot_seq {
            Some(s) => format!("{s}"),
            None => "null".to_string(),
        };
        out.push_str(&format!(
            r#"{{"original_origin":{},"forked_origin":{},"fork_seq":{},"from_snapshot_seq":{}}}"#,
            r.original_origin, r.forked_origin, r.fork_seq, snap,
        ));
    }
    out.push(']');
    out
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

// ---------------------------------------------------------------
// ReplicaGroup
// ---------------------------------------------------------------

pub struct ReplicaGroupHandle {
    inner: std::sync::Arc<SdkReplicaGroup>,
}

/// Spawn a replica group bound to an existing `DaemonRuntime`.
/// `kind_ptr` + `kind_len` name the factory (must be registered
/// via `net_compute_register_factory_with_func`).
///
/// On success, writes the handle to `*out_handle` and returns
/// `NET_COMPUTE_OK`. On failure, writes a
/// `group: <kind>[: detail]` body to `*err_out` and returns
/// `NET_COMPUTE_ERR_CALL_FAILED`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_replica_group_spawn(
    runtime: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
    replica_count: u32,
    group_seed: *const u8,
    lb_strategy_ptr: *const c_char,
    lb_strategy_len: usize,
    auto_snapshot_interval: u64,
    max_log_entries: u32,
    out_handle: *mut *mut ReplicaGroupHandle,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(rt) = (unsafe { runtime.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_handle.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let Some(kind) = cstr_to_string(kind_ptr, kind_len) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let Some(seed) = parse_seed(group_seed) else {
            write_err(
                err_out,
                "group: invalid-config: group_seed must be 32 bytes",
            );
            return NET_COMPUTE_ERR_CALL_FAILED;
        };
        let Some(lb) = parse_strategy(lb_strategy_ptr, lb_strategy_len) else {
            write_err(err_out, "group: invalid-config: unknown lb strategy");
            return NET_COMPUTE_ERR_CALL_FAILED;
        };

        let mut host = DaemonHostConfig {
            auto_snapshot_interval,
            ..DaemonHostConfig::default()
        };
        if max_log_entries > 0 {
            host.max_log_entries = max_log_entries;
        }
        let Ok(replica_count_u8) = u8::try_from(replica_count) else {
            return group_err_out_reason(
                err_out,
                format!("invalid-config: replica count {replica_count} exceeds 255"),
            );
        };
        let cfg = SdkReplicaGroupConfig {
            replica_count: replica_count_u8,
            group_seed: seed,
            lb_strategy: lb,
            host_config: host,
        };

        match SdkReplicaGroup::spawn(&rt.inner, &kind, cfg) {
            Ok(g) => {
                let h = ReplicaGroupHandle {
                    inner: std::sync::Arc::new(g),
                };
                unsafe { *out_handle = Box::into_raw(Box::new(h)) };
                NET_COMPUTE_OK
            }
            Err(e) => group_err_out(err_out, &e),
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_replica_group_free(h: *mut ReplicaGroupHandle) {
    ffi_guard!((), {
        if h.is_null() {
            return;
        }
        unsafe {
            let _ = Box::from_raw(h);
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_replica_group_replica_count(h: *const ReplicaGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        h.inner.replica_count() as c_int
    })
}

#[no_mangle]
pub extern "C" fn net_compute_replica_group_healthy_count(h: *const ReplicaGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        h.inner.healthy_count() as c_int
    })
}

#[no_mangle]
pub extern "C" fn net_compute_replica_group_group_id(h: *const ReplicaGroupHandle) -> u32 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.inner.group_id()
    })
}

/// Fill `(out_status, out_healthy, out_total)` with the group's
/// current health. `out_status`: 0 = healthy, 1 = degraded,
/// 2 = dead. On non-degraded `healthy` and `total` are 0.
#[no_mangle]
pub extern "C" fn net_compute_replica_group_health(
    h: *const ReplicaGroupHandle,
    out_status: *mut c_int,
    out_healthy: *mut u32,
    out_total: *mut u32,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_status.is_null() || out_healthy.is_null() || out_total.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let (s, hc, t) = health_status(h.inner.health());
        unsafe {
            *out_status = s;
            *out_healthy = hc;
            *out_total = t;
        }
        NET_COMPUTE_OK
    })
}

/// Route a request to the best healthy replica. `routing_key_ptr`
/// (may be NULL if len=0) is consistent-hashed for sticky routing.
#[no_mangle]
pub extern "C" fn net_compute_replica_group_route_event(
    h: *const ReplicaGroupHandle,
    routing_key_ptr: *const c_char,
    routing_key_len: usize,
    out_origin: *mut u64,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_origin.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let mut rc = SdkRequestContext::new();
        if routing_key_len > 0 {
            if let Some(k) = cstr_to_string(routing_key_ptr, routing_key_len) {
                rc = rc.with_routing_key(k);
            }
        }
        match h.inner.route_event(&rc) {
            Ok(origin) => {
                unsafe { *out_origin = origin };
                NET_COMPUTE_OK
            }
            Err(e) => group_err_out(err_out, &e),
        }
    })
}

/// Resize the group to `n` members. Reuses the kind the group was
/// spawned with.
#[no_mangle]
pub extern "C" fn net_compute_replica_group_scale_to(
    h: *const ReplicaGroupHandle,
    n: u32,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let n_u8 = match u8::try_from(n) {
            Ok(v) => v,
            Err(_) => {
                return group_err_out_reason(
                    err_out,
                    format!("invalid-config: replica count {n} exceeds {}", u8::MAX),
                );
            }
        };
        match h.inner.scale_to(n_u8) {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => group_err_out(err_out, &e),
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_replica_group_on_node_recovery(
    h: *const ReplicaGroupHandle,
    node_id: u64,
) {
    ffi_guard!((), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return;
        };
        h.inner.on_node_recovery(node_id);
    })
}

/// Return the members roster as a heap-allocated JSON string.
/// Caller frees via `net_compute_free_cstring`.
#[no_mangle]
pub extern "C" fn net_compute_replica_group_members_json(
    h: *const ReplicaGroupHandle,
) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return std::ptr::null_mut();
        };
        let json = members_to_json(&h.inner.replicas());
        CString::new(json)
            .map(|c| c.into_raw())
            .unwrap_or(std::ptr::null_mut())
    })
}

// ---------------------------------------------------------------
// ForkGroup
// ---------------------------------------------------------------

pub struct ForkGroupHandle {
    inner: std::sync::Arc<SdkForkGroup>,
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_fork_group_spawn(
    runtime: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
    parent_origin: u64,
    fork_seq: u64,
    fork_count: u32,
    lb_strategy_ptr: *const c_char,
    lb_strategy_len: usize,
    auto_snapshot_interval: u64,
    max_log_entries: u32,
    out_handle: *mut *mut ForkGroupHandle,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(rt) = (unsafe { runtime.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_handle.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let Some(kind) = cstr_to_string(kind_ptr, kind_len) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let Some(lb) = parse_strategy(lb_strategy_ptr, lb_strategy_len) else {
            write_err(err_out, "group: invalid-config: unknown lb strategy");
            return NET_COMPUTE_ERR_CALL_FAILED;
        };
        let mut host = DaemonHostConfig {
            auto_snapshot_interval,
            ..DaemonHostConfig::default()
        };
        if max_log_entries > 0 {
            host.max_log_entries = max_log_entries;
        }
        let Ok(fork_count_u8) = u8::try_from(fork_count) else {
            return group_err_out_reason(
                err_out,
                format!("invalid-config: fork count {fork_count} exceeds 255"),
            );
        };
        let cfg = SdkForkGroupConfig {
            fork_count: fork_count_u8,
            lb_strategy: lb,
            host_config: host,
        };
        match SdkForkGroup::fork(&rt.inner, &kind, parent_origin, fork_seq, cfg) {
            Ok(g) => {
                let h = ForkGroupHandle {
                    inner: std::sync::Arc::new(g),
                };
                unsafe { *out_handle = Box::into_raw(Box::new(h)) };
                NET_COMPUTE_OK
            }
            Err(e) => group_err_out(err_out, &e),
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_free(h: *mut ForkGroupHandle) {
    ffi_guard!((), {
        if h.is_null() {
            return;
        }
        unsafe {
            let _ = Box::from_raw(h);
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_fork_count(h: *const ForkGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        h.inner.fork_count() as c_int
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_healthy_count(h: *const ForkGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        h.inner.healthy_count() as c_int
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_parent_origin(h: *const ForkGroupHandle) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.inner.parent_origin()
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_fork_seq(h: *const ForkGroupHandle) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.inner.fork_seq()
    })
}

/// Verify every fork's lineage record. Returns 1 on verified, 0
/// otherwise. Caller sees NULL handle as 0.
#[no_mangle]
pub extern "C" fn net_compute_fork_group_verify_lineage(h: *const ForkGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        if h.inner.verify_lineage() {
            1
        } else {
            0
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_scale_to(
    h: *const ForkGroupHandle,
    n: u32,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let n_u8 = match u8::try_from(n) {
            Ok(v) => v,
            Err(_) => {
                return group_err_out_reason(
                    err_out,
                    format!("invalid-config: fork count {n} exceeds {}", u8::MAX),
                );
            }
        };
        match h.inner.scale_to(n_u8) {
            Ok(()) => NET_COMPUTE_OK,
            Err(e) => group_err_out(err_out, &e),
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_on_node_recovery(h: *const ForkGroupHandle, node_id: u64) {
    ffi_guard!((), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return;
        };
        h.inner.on_node_recovery(node_id);
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_members_json(h: *const ForkGroupHandle) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return std::ptr::null_mut();
        };
        let json = members_to_json(&h.inner.members());
        CString::new(json)
            .map(|c| c.into_raw())
            .unwrap_or(std::ptr::null_mut())
    })
}

#[no_mangle]
pub extern "C" fn net_compute_fork_group_fork_records_json(
    h: *const ForkGroupHandle,
) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return std::ptr::null_mut();
        };
        let json = fork_records_to_json(&h.inner.fork_records());
        CString::new(json)
            .map(|c| c.into_raw())
            .unwrap_or(std::ptr::null_mut())
    })
}

// ---------------------------------------------------------------
// StandbyGroup
// ---------------------------------------------------------------

pub struct StandbyGroupHandle {
    inner: std::sync::Arc<SdkStandbyGroup>,
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn net_compute_standby_group_spawn(
    runtime: *mut DaemonRuntimeHandle,
    kind_ptr: *const c_char,
    kind_len: usize,
    member_count: u32,
    group_seed: *const u8,
    auto_snapshot_interval: u64,
    max_log_entries: u32,
    out_handle: *mut *mut StandbyGroupHandle,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(rt) = (unsafe { runtime.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_handle.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        let Some(kind) = cstr_to_string(kind_ptr, kind_len) else {
            return NET_COMPUTE_ERR_NULL;
        };
        let Some(seed) = parse_seed(group_seed) else {
            write_err(
                err_out,
                "group: invalid-config: group_seed must be 32 bytes",
            );
            return NET_COMPUTE_ERR_CALL_FAILED;
        };
        let mut host = DaemonHostConfig {
            auto_snapshot_interval,
            ..DaemonHostConfig::default()
        };
        if max_log_entries > 0 {
            host.max_log_entries = max_log_entries;
        }
        let Ok(member_count_u8) = u8::try_from(member_count) else {
            return group_err_out_reason(
                err_out,
                format!("invalid-config: member count {member_count} exceeds 255"),
            );
        };
        let cfg = SdkStandbyGroupConfig {
            member_count: member_count_u8,
            group_seed: seed,
            host_config: host,
        };
        match SdkStandbyGroup::spawn(&rt.inner, &kind, cfg) {
            Ok(g) => {
                let h = StandbyGroupHandle {
                    inner: std::sync::Arc::new(g),
                };
                unsafe { *out_handle = Box::into_raw(Box::new(h)) };
                NET_COMPUTE_OK
            }
            Err(e) => group_err_out(err_out, &e),
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_free(h: *mut StandbyGroupHandle) {
    ffi_guard!((), {
        if h.is_null() {
            return;
        }
        unsafe {
            let _ = Box::from_raw(h);
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_member_count(h: *const StandbyGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        h.inner.member_count() as c_int
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_standby_count(h: *const StandbyGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        h.inner.standby_count() as c_int
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_active_index(h: *const StandbyGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        h.inner.active_index() as c_int
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_active_origin(h: *const StandbyGroupHandle) -> u64 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.inner.active_origin()
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_active_healthy(h: *const StandbyGroupHandle) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        if h.inner.active_healthy() {
            1
        } else {
            0
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_group_id(h: *const StandbyGroupHandle) -> u32 {
    ffi_guard!(0, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return 0;
        };
        h.inner.group_id()
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_buffered_event_count(
    h: *const StandbyGroupHandle,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        h.inner.buffered_event_count() as c_int
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_sync_standbys(
    h: *const StandbyGroupHandle,
    out_through: *mut u64,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_through.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        match h.inner.sync_standbys() {
            Ok(seq) => {
                unsafe { *out_through = seq };
                NET_COMPUTE_OK
            }
            Err(e) => group_err_out(err_out, &e),
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_promote(
    h: *const StandbyGroupHandle,
    out_origin: *mut u64,
    err_out: *mut *mut c_char,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return NET_COMPUTE_ERR_NULL;
        };
        if out_origin.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        match h.inner.promote() {
            Ok(origin) => {
                unsafe { *out_origin = origin };
                NET_COMPUTE_OK
            }
            Err(e) => group_err_out(err_out, &e),
        }
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_on_node_recovery(
    h: *const StandbyGroupHandle,
    node_id: u64,
) {
    ffi_guard!((), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return;
        };
        h.inner.on_node_recovery(node_id);
    })
}

#[no_mangle]
pub extern "C" fn net_compute_standby_group_members_json(
    h: *const StandbyGroupHandle,
) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return std::ptr::null_mut();
        };
        let json = members_to_json(&h.inner.members());
        CString::new(json)
            .map(|c| c.into_raw())
            .unwrap_or(std::ptr::null_mut())
    })
}

/// Returns `"active"` / `"standby"` (caller frees via
/// `net_compute_free_cstring`) or NULL for an out-of-range index.
#[no_mangle]
pub extern "C" fn net_compute_standby_group_member_role(
    h: *const StandbyGroupHandle,
    index: u32,
) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        let Some(h) = (unsafe { h.as_ref() }) else {
            return std::ptr::null_mut();
        };
        match h.inner.member_role(index as u8) {
            Some(SdkMemberRole::Active) => CString::new("active")
                .map(|c| c.into_raw())
                .unwrap_or(std::ptr::null_mut()),
            Some(SdkMemberRole::Standby) => CString::new("standby")
                .map(|c| c.into_raw())
                .unwrap_or(std::ptr::null_mut()),
            None => std::ptr::null_mut(),
        }
    })
}

// =========================================================================
// SDK Phase 7 slice 4 — custom PlacementFilter callback bridge.
//
// Bridges Go closures to the substrate's `PlacementFilter` trait via
// a JSON candidate payload + cgo trampoline. Mirror of the Node TSFN
// (slice 2) and Python `Py<PyAny>` (slice 3) bridges.
//
// Wire shape: Rust marshals the candidate as a single JSON string;
// Go decodes it inside the trampoline before invoking the user's
// `PlacementFilterFn`. JSON keeps the C ABI tight (one byte buffer
// per call) at the cost of a per-call serde round-trip — bounded
// by per-node metadata cardinality, so acceptable for the
// placement hot path. The Node + Python bridges marshal natively
// because their FFIs already speak structured types; cgo doesn't.
// =========================================================================

/// C-ABI: invoke Go's placement-filter trampoline. The Go side
/// looks up the registered closure by `filter_id`, decodes the
/// candidate JSON, calls the user predicate, and returns:
///
///   - `1` — keep candidate (placement-score 1.0 in Rust trait).
///   - `0` — drop candidate (returns `None` from `placement_score`).
///   - any negative value — Go-side error (decode failure, panic
///     recovery, etc.); treated as `None` (veto) on the Rust side.
///
/// `filter_id` and `candidate_json` are non-NUL-terminated byte
/// buffers; the `_len` parameters give their lengths. Both buffers
/// live for the duration of the call only — Go MUST copy if it
/// needs to keep them.
pub type PlacementFilterFn = unsafe extern "C" fn(
    filter_id_ptr: *const c_char,
    filter_id_len: usize,
    node_id: u64,
    candidate_json_ptr: *const c_char,
    candidate_json_len: usize,
) -> c_int;

static PLACEMENT_FILTER_DISPATCHER: OnceLock<PlacementFilterFn> = OnceLock::new();

/// Register the Go-side placement-filter trampoline. MUST be called
/// before any [`net_compute_register_placement_filter`].
///
/// First-call-wins (`OnceLock` semantics) — same idiom as
/// [`net_compute_set_dispatcher`]. A second call from any
/// goroutine is a no-op; the Go binding's `init()` is guarded by
/// `sync.Once` so this is the expected fast path.
///
/// # Safety
///
/// `f` MUST have C linkage, MUST live for the remaining lifetime of
/// the process, and MUST follow the [`PlacementFilterFn`] contract.
/// Passing NULL is a hard error.
#[no_mangle]
pub extern "C" fn net_compute_set_placement_filter_dispatcher(
    f: Option<PlacementFilterFn>,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        let Some(f) = f else {
            return NET_COMPUTE_ERR_NULL;
        };
        let _ = PLACEMENT_FILTER_DISPATCHER.set(f);
        NET_COMPUTE_OK
    })
}

/// Bridge wrapper that implements `PlacementFilter` by calling the
/// Go-side trampoline. Stored in the substrate's
/// `global_placement_filter_registry` as `Arc<dyn PlacementFilter>`.
struct CgoPlacementFilter {
    id: String,
    capability_fold: Arc<
        ::net::adapter::net::behavior::fold::Fold<
            ::net::adapter::net::behavior::fold::CapabilityFold,
        >,
    >,
}

impl ::net::adapter::net::behavior::placement::PlacementFilter for CgoPlacementFilter {
    fn placement_score(
        &self,
        target: &::net::adapter::net::behavior::placement::NodeId,
        _artifact: &::net::adapter::net::behavior::placement::Artifact<'_>,
    ) -> Option<f32> {
        // No dispatcher → no Go callback installed → veto. Operators
        // who never set the dispatcher but call the register fn
        // would otherwise hit an immediate UB.
        let dispatcher = *PLACEMENT_FILTER_DISPATCHER.get()?;

        // Look up candidate caps. Same semantics as Node / Python:
        // a candidate not in the fold is invisible to the Go
        // predicate (which expects tags + metadata); veto rather
        // than feed an empty candidate.
        if !self
            .capability_fold
            .with_state(|state| state.by_node.contains_key(target))
        {
            return None;
        }
        let caps =
            ::net::adapter::net::behavior::fold::capability_bridge::synthesize_capability_set(
                &self.capability_fold,
                *target,
            );

        // Build the candidate JSON. `Tag::Display` produces the
        // on-wire string form; `metadata` is BTreeMap<String,String>
        // which serde_json renders as a stable-keyed object.
        let tags: Vec<String> = caps.tags.iter().map(|t| t.to_string()).collect();
        let candidate = serde_json::json!({
            "node_id": *target,
            "tags": tags,
            "metadata": caps.metadata,
        });
        let json = match serde_json::to_string(&candidate) {
            Ok(s) => s,
            Err(e) => {
                eprintln!(
                    "CgoPlacementFilter[{id}]: candidate JSON encode failed for {target:#x}: {e}; vetoing",
                    id = self.id,
                );
                return None;
            }
        };

        let id_bytes = self.id.as_bytes();
        let json_bytes = json.as_bytes();
        // SAFETY: dispatcher pointer was vetted by
        // `net_compute_set_placement_filter_dispatcher`; both
        // buffers are valid &[u8] slices owned by this stack frame
        // for the duration of the call, matching the Go-side
        // contract that buffers live only for the trampoline's
        // duration (Go copies via `C.GoStringN` / `C.GoBytes`).
        let result = unsafe {
            dispatcher(
                id_bytes.as_ptr() as *const c_char,
                id_bytes.len(),
                *target,
                json_bytes.as_ptr() as *const c_char,
                json_bytes.len(),
            )
        };
        match result {
            1 => Some(1.0),
            0 => None,
            other => {
                eprintln!(
                    "CgoPlacementFilter[{id}]: trampoline returned error code {other} for {target:#x}; vetoing",
                    id = self.id,
                );
                None
            }
        }
    }
}

/// Register a Go placement-filter under `id`. Wraps the per-call
/// trampoline (registered once via
/// [`net_compute_set_placement_filter_dispatcher`]) in a
/// `CgoPlacementFilter` (private bridge type) and inserts it into
/// the substrate's `global_placement_filter_registry` as
/// `Arc<dyn PlacementFilter>`.
///
/// `mesh_arc` is a non-consuming pointer — the registry holds an
/// `Arc<Fold<CapabilityFold>>` clone, not the mesh handle. Caller's
/// existing `_free` for the mesh handle stays correct.
///
/// Returns:
///
///   - `0` — registered successfully.
///   - [`NET_COMPUTE_ERR_NULL`] — `mesh_arc` or `id_ptr` is NULL.
///   - [`NET_COMPUTE_ERR_DUPLICATE_KIND`] — `id` is already
///     registered (no-overwrite contract; the Go SDK's
///     `PlacementFilterFromFn` generates unique IDs by counter).
///     Reuses the existing duplicate-kind error code so Go callers
///     don't need a new constant.
///   - `-4` — the Go-side dispatcher hasn't been installed yet.
///     Call [`net_compute_set_placement_filter_dispatcher`] from
///     the Go binding's `init()` first.
///   - `-5` — `id_ptr` did not decode as valid UTF-8.
///
/// # Safety
///
/// `mesh_arc` MUST be a pointer returned by `net_mesh_arc_clone`;
/// it is NOT consumed. `id_ptr` MUST point to `id_len` bytes of
/// valid UTF-8. Both buffers must live for the duration of the
/// call.
#[no_mangle]
pub extern "C" fn net_compute_register_placement_filter(
    mesh_arc: *mut Arc<MeshNode>,
    id_ptr: *const c_char,
    id_len: usize,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        use ::net::adapter::net::behavior::placement::PlacementFilter;
        use ::net::adapter::net::behavior::placement_registry::global_placement_filter_registry;

        if mesh_arc.is_null() || id_ptr.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        if PLACEMENT_FILTER_DISPATCHER.get().is_none() {
            return -4;
        }
        // `slice::from_raw_parts` requires `len <= isize::MAX` (core ffi guard).
        if id_len > isize::MAX as usize {
            return NET_COMPUTE_ERR_NULL;
        }

        let id = unsafe {
            let bytes = std::slice::from_raw_parts(id_ptr as *const u8, id_len);
            match std::str::from_utf8(bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return NET_COMPUTE_ERR_INVALID_UTF8,
            }
        };

        let arc = unsafe { &*mesh_arc };
        let capability_fold = arc.capability_fold().clone();
        let wrapper = CgoPlacementFilter {
            id: id.clone(),
            capability_fold,
        };
        let arc_filter: Arc<dyn PlacementFilter> = Arc::new(wrapper);

        // SDK Phase 7 polish: `"go"` binding label drives the
        // `dataforts_placement_callback_invocations_total{binding="go"}`
        // counter on the substrate registry.
        if global_placement_filter_registry().register(id, arc_filter, "go") {
            NET_COMPUTE_OK
        } else {
            NET_COMPUTE_ERR_DUPLICATE_KIND
        }
    })
}

/// Drop the placement-filter registration under `id`.
///
/// Returns `1` if `id` was registered, `0` otherwise.
/// [`NET_COMPUTE_ERR_NULL`] if `id_ptr` is NULL or the bytes don't
/// decode as UTF-8.
///
/// # Safety
///
/// Same buffer-lifetime contract as
/// [`net_compute_register_placement_filter`].
#[no_mangle]
pub extern "C" fn net_compute_unregister_placement_filter(
    id_ptr: *const c_char,
    id_len: usize,
) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        use ::net::adapter::net::behavior::placement_registry::global_placement_filter_registry;
        if id_ptr.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        // `slice::from_raw_parts` requires `len <= isize::MAX` (core ffi guard).
        if id_len > isize::MAX as usize {
            return NET_COMPUTE_ERR_NULL;
        }
        let id = unsafe {
            let bytes = std::slice::from_raw_parts(id_ptr as *const u8, id_len);
            match std::str::from_utf8(bytes) {
                Ok(s) => s,
                Err(_) => return NET_COMPUTE_ERR_NULL,
            }
        };
        if global_placement_filter_registry().unregister(id) {
            1
        } else {
            0
        }
    })
}

/// Whether `id` is currently registered. Diagnostic helper.
/// Returns `1` if registered, `0` otherwise; [`NET_COMPUTE_ERR_NULL`]
/// on bad input.
///
/// # Safety
///
/// Same buffer-lifetime contract as
/// [`net_compute_register_placement_filter`].
#[no_mangle]
pub extern "C" fn net_compute_has_placement_filter(id_ptr: *const c_char, id_len: usize) -> c_int {
    ffi_guard!(NET_COMPUTE_ERR_NULL, {
        use ::net::adapter::net::behavior::placement_registry::global_placement_filter_registry;
        if id_ptr.is_null() {
            return NET_COMPUTE_ERR_NULL;
        }
        // `slice::from_raw_parts` requires `len <= isize::MAX` (core ffi guard).
        if id_len > isize::MAX as usize {
            return NET_COMPUTE_ERR_NULL;
        }
        let id = unsafe {
            let bytes = std::slice::from_raw_parts(id_ptr as *const u8, id_len);
            match std::str::from_utf8(bytes) {
                Ok(s) => s,
                Err(_) => return NET_COMPUTE_ERR_NULL,
            }
        };
        if global_placement_filter_registry().contains(id) {
            1
        } else {
            0
        }
    })
}

// =========================================================================
// Capability aggregation — Phase 6c
// (`MULTIFOLD_PHASE_6C_CAPACITY_AGGREGATION.md`).
//
// JSON-in / JSON-out shape across the C ABI. The Rust core already
// derives serde Serialize/Deserialize on every aggregation type with
// the cross-binding-pinned wire format, so the FFI just hands the
// bytes through. Go callers marshal Go types to JSON, call into
// Rust, and unmarshal the result.
// =========================================================================

/// Run `Fold::aggregate` against the publisher's capability fold and
/// return a JSON-encoded `[{"bucket": <str>, "value": <u64>}, ...]`
/// list (heap-allocated; caller frees with
/// [`net_compute_free_cstring`]).
///
/// `matcher_json` may be NULL — disables the pre-filter and walks
/// every entry. `group_by_json` and `aggregation_json` are required.
/// Returns NULL when `mesh_arc` is NULL or any non-NULL JSON arg
/// fails to parse.
///
/// # Safety
///
/// `mesh_arc` must be a pointer returned by `net_mesh_arc_clone`
/// (it is NOT consumed). JSON pointers, if non-NULL, must point at
/// NUL-terminated UTF-8 strings valid for the duration of the call.
#[no_mangle]
pub extern "C" fn net_capability_aggregate(
    mesh_arc: *const std::sync::Arc<MeshNode>,
    matcher_json: *const c_char,
    group_by_json: *const c_char,
    aggregation_json: *const c_char,
) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        use net::adapter::net::behavior::fold::{Aggregation, GroupBy, TagMatcher};
        use std::ffi::CStr;

        if mesh_arc.is_null() || group_by_json.is_null() || aggregation_json.is_null() {
            return std::ptr::null_mut();
        }
        let arc = unsafe { &*mesh_arc };

        let matcher: Option<TagMatcher> = if matcher_json.is_null() {
            None
        } else {
            let s = match unsafe { CStr::from_ptr(matcher_json) }.to_str() {
                Ok(s) => s,
                Err(_) => return std::ptr::null_mut(),
            };
            match serde_json::from_str(s) {
                Ok(m) => Some(m),
                Err(_) => return std::ptr::null_mut(),
            }
        };
        let group_by_str = match unsafe { CStr::from_ptr(group_by_json) }.to_str() {
            Ok(s) => s,
            Err(_) => return std::ptr::null_mut(),
        };
        let group_by: GroupBy = match serde_json::from_str(group_by_str) {
            Ok(g) => g,
            Err(_) => return std::ptr::null_mut(),
        };
        let agg_str = match unsafe { CStr::from_ptr(aggregation_json) }.to_str() {
            Ok(s) => s,
            Err(_) => return std::ptr::null_mut(),
        };
        let agg: Aggregation = match serde_json::from_str(agg_str) {
            Ok(a) => a,
            Err(_) => return std::ptr::null_mut(),
        };

        let rows = arc.capability_fold().aggregate(matcher, group_by, agg);
        // Project to the row shape Go expects.
        let rows_out: Vec<serde_json::Value> = rows
            .into_iter()
            .map(|(bucket, value)| serde_json::json!({"bucket": bucket, "value": value}))
            .collect();
        let s = match serde_json::to_string(&rows_out) {
            Ok(s) => s,
            Err(_) => return std::ptr::null_mut(),
        };
        match CString::new(s) {
            Ok(c) => c.into_raw(),
            Err(_) => std::ptr::null_mut(),
        }
    })
}

/// Run `Fold::capacity_ranking` against the publisher's capability
/// fold and return a JSON-encoded list of capacity rows. Free with
/// [`net_compute_free_cstring`].
///
/// `query_json` is a JSON-encoded `CapacityQuery`. `rtt_map_json`
/// is the materialized RTT map, JSON-encoded as
/// `[{"node_id": <u64>, "rtt_ms": <u32>}, ...]`. `rtt_map_json` may
/// be NULL or `"[]"`; either disables the RTT filter regardless of
/// `query.max_rtt_ms`.
///
/// # Safety
///
/// Same as `net_capability_aggregate`.
#[no_mangle]
pub extern "C" fn net_capability_capacity_ranking(
    mesh_arc: *const std::sync::Arc<MeshNode>,
    query_json: *const c_char,
    rtt_map_json: *const c_char,
) -> *mut c_char {
    ffi_guard!(std::ptr::null_mut(), {
        use net::adapter::net::behavior::fold::CapacityQuery;
        use std::collections::HashMap;
        use std::ffi::CStr;

        #[derive(serde::Deserialize)]
        struct RttEntry {
            node_id: u64,
            rtt_ms: u32,
        }

        if mesh_arc.is_null() || query_json.is_null() {
            return std::ptr::null_mut();
        }
        let arc = unsafe { &*mesh_arc };

        let query_str = match unsafe { CStr::from_ptr(query_json) }.to_str() {
            Ok(s) => s,
            Err(_) => return std::ptr::null_mut(),
        };
        let query: CapacityQuery = match serde_json::from_str(query_str) {
            Ok(q) => q,
            Err(_) => return std::ptr::null_mut(),
        };

        let rtt_map: HashMap<u64, u32> = if rtt_map_json.is_null() {
            HashMap::new()
        } else {
            let s = match unsafe { CStr::from_ptr(rtt_map_json) }.to_str() {
                Ok(s) => s,
                Err(_) => return std::ptr::null_mut(),
            };
            let entries: Vec<RttEntry> = match serde_json::from_str(s) {
                Ok(v) => v,
                Err(_) => return std::ptr::null_mut(),
            };
            entries.into_iter().map(|e| (e.node_id, e.rtt_ms)).collect()
        };

        let rows = arc
            .capability_fold()
            .capacity_ranking(query, |node_id| rtt_map.get(&node_id).copied());
        let rows_out: Vec<serde_json::Value> = rows
            .into_iter()
            .map(|r| {
                serde_json::json!({
                    "bucket": r.bucket,
                    "idle": r.idle,
                    "busy": r.busy,
                    "reserved": r.reserved,
                    "available": r.available,
                    "summed_capacity": r.summed_capacity,
                })
            })
            .collect();
        let s = match serde_json::to_string(&rows_out) {
            Ok(s) => s,
            Err(_) => return std::ptr::null_mut(),
        };
        match CString::new(s) {
            Ok(c) => c.into_raw(),
            Err(_) => std::ptr::null_mut(),
        }
    })
}

// =========================================================================
// Tests
// =========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    // Regression: migration-target reconstruction fallback must
    // fail loudly, never silently. Before this fix the compute-ffi
    // layer installed a `NoopBridge` whose `process` returned
    // `Ok(vec![])`, so a migration could "succeed" on a Go target
    // where the dispatcher wasn't installed / the Go factory
    // returned an error — the daemon would then silently swallow
    // every event with no diagnostic. The replacement
    // `ReconstructionErrorBridge` returns typed `RestoreFailed`
    // from `restore` and typed `ProcessFailed` from `process`
    // carrying the underlying reason, mirroring the same fix in
    // the NAPI and PyO3 bindings.

    #[test]
    fn reconstruction_error_bridge_process_returns_typed_error() {
        let mut bridge = ReconstructionErrorBridge::new(
            "counter".to_string(),
            "Go factory returned error code 2",
        );
        let event = CausalEvent {
            link: ::net::adapter::net::state::causal::CausalLink {
                origin_hash: 0xdead_beef,
                horizon_encoded: 0,
                sequence: 1,
                parent_hash: 0,
            },
            payload: bytes::Bytes::from_static(b"x"),
            received_at: 0,
        };

        let result = bridge.process(&event);
        match result {
            Err(CoreDaemonError::ProcessFailed(msg)) => {
                assert!(msg.contains("counter"), "missing kind: {msg}");
                assert!(
                    msg.contains("Go factory returned error code 2"),
                    "missing underlying reason: {msg}",
                );
                assert!(msg.contains("process"), "missing op label: {msg}");
            }
            Err(other) => panic!("expected ProcessFailed, got {other:?}"),
            Ok(outputs) => panic!(
                "silent-noop regression: ReconstructionErrorBridge must never return Ok; got {} outputs",
                outputs.len(),
            ),
        }
    }

    #[test]
    fn reconstruction_error_bridge_restore_returns_typed_error() {
        let mut bridge =
            ReconstructionErrorBridge::new("echo".to_string(), "Go dispatcher not registered");
        let state = bytes::Bytes::from_static(&[0u8; 16]);

        let result = bridge.restore(state);
        match result {
            Err(CoreDaemonError::RestoreFailed(msg)) => {
                assert!(msg.contains("echo"), "missing kind: {msg}");
                assert!(
                    msg.contains("dispatcher not registered"),
                    "missing underlying reason: {msg}",
                );
                assert!(msg.contains("restore"), "missing op label: {msg}");
            }
            Err(other) => panic!("expected RestoreFailed, got {other:?}"),
            Ok(()) => panic!(
                "silent-noop regression: ReconstructionErrorBridge::restore must never return Ok",
            ),
        }
    }

    /// N-8 regression: `net_compute_snapshot_bytes_free` must free
    /// a non-NULL pointer even when `len == 0`. CR-11 fixed the
    /// inbound paths; pre-fix this outbound helper kept the
    /// combined `ptr.is_null() || len == 0` guard, leaking the
    /// allocation a Go trampoline made via `C.malloc(0)`.
    ///
    /// We allocate a small buffer via `libc::malloc`, hand it to
    /// the free helper with `len = 0`, and rely on the OS / sanitizer
    /// (or a leak checker, when run under one) to flag a regression.
    /// At minimum the call must not panic, and a NULL pointer must
    /// remain a safe no-op.
    #[test]
    fn snapshot_bytes_free_non_null_len_zero_does_not_leak() {
        // NULL is always a safe no-op.
        net_compute_snapshot_bytes_free(std::ptr::null_mut(), 0);
        net_compute_snapshot_bytes_free(std::ptr::null_mut(), 16);

        // Non-NULL pointer with len=0 must still free (Go-side
        // trampoline contract). We use libc::malloc(16) to mirror
        // the Go-side `C.malloc` allocator; freeing with len=0
        // exercises the post-fix code path. Running under valgrind
        // / ASan would surface a regression as a leak; the test
        // itself just pins the no-panic contract.
        let p = unsafe { libc::malloc(16) } as *mut u8;
        assert!(!p.is_null(), "libc::malloc(16) must succeed");
        net_compute_snapshot_bytes_free(p, 0);

        // Non-NULL pointer with len>0 path — the original case the
        // function was designed for. Same allocator.
        let q = unsafe { libc::malloc(16) } as *mut u8;
        assert!(!q.is_null(), "libc::malloc(16) must succeed");
        net_compute_snapshot_bytes_free(q, 16);
    }

    // ---- BUG_AUDIT_2026_11_14 GOFFI-01: Go callbacks may re-enter ----

    use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};

    static REENTERED: AtomicU32 = AtomicU32::new(0);

    /// Held by every test that runs the re-entrant dispatcher, so one test's
    /// callbacks cannot move `REENTERED` while another measures its delta
    /// (test threads run in parallel under `cargo test`).
    static REENTRANT_DISPATCH: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

    fn reentrant_dispatch_serial() -> parking_lot::MutexGuard<'static, ()> {
        REENTRANT_DISPATCH.lock()
    }

    /// Stands in for a Go `Process` that calls a blocking Go API (such as
    /// `Snapshot` of another daemon): every such API drives `block_on`.
    unsafe extern "C" fn reentrant_process(
        _daemon_id: u64,
        _origin_hash: u64,
        _sequence: u64,
        _payload_ptr: *const u8,
        _payload_len: usize,
        _outputs: *mut OutputsVec,
    ) -> c_int {
        let v = block_on(async { 1u32 });
        REENTERED.fetch_add(v, AtomicOrdering::SeqCst);
        NET_COMPUTE_OK
    }

    unsafe extern "C" fn reentrant_snapshot(
        _daemon_id: u64,
        out_ptr: *mut *mut u8,
        out_len: *mut usize,
    ) -> c_int {
        block_on(async {});
        REENTERED.fetch_add(1, AtomicOrdering::SeqCst);
        unsafe {
            *out_ptr = std::ptr::null_mut();
            *out_len = 0;
        }
        NET_COMPUTE_OK
    }

    unsafe extern "C" fn reentrant_restore(
        _daemon_id: u64,
        _state_ptr: *const u8,
        _state_len: usize,
    ) -> c_int {
        block_on(async {});
        REENTERED.fetch_add(1, AtomicOrdering::SeqCst);
        NET_COMPUTE_OK
    }

    unsafe extern "C" fn noop_free(_daemon_id: u64) {}

    unsafe extern "C" fn refusing_factory(
        _runtime_id: u64,
        _kind_ptr: *const c_char,
        _kind_len: usize,
        _out_daemon_id: *mut u64,
    ) -> c_int {
        NET_COMPUTE_ERR_CALL_FAILED
    }

    /// The re-entrant callbacks never hand back a buffer (the snapshot
    /// returns null), so there is nothing to release. Not `libc::free`:
    /// a Go FFI crate must never call it (check-callback-buffer-ownership).
    unsafe extern "C" fn noop_callback_free(_ptr: *mut std::ffi::c_void) {}

    /// The dispatcher is process-global and first-registration-wins; every
    /// test that needs it installs the same functions, so order is moot.
    fn install_reentrant_dispatcher() {
        assert_eq!(
            net_compute_set_callback_free(Some(noop_callback_free)),
            NET_COMPUTE_OK
        );
        assert_eq!(
            net_compute_set_dispatcher(
                Some(reentrant_process),
                Some(reentrant_snapshot),
                Some(reentrant_restore),
                Some(noop_free),
                Some(refusing_factory),
            ),
            NET_COMPUTE_OK
        );
    }

    fn event() -> CausalEvent {
        CausalEvent {
            link: ::net::adapter::net::state::causal::CausalLink {
                origin_hash: 1,
                horizon_encoded: 0,
                sequence: 1,
                parent_hash: 0,
            },
            payload: bytes::Bytes::from_static(b"e"),
            received_at: 0,
        }
    }

    /// GOFFI-01: a bridge callback reached from inside a tokio runtime
    /// context (the migration, stop, snapshot and group paths) may call a
    /// blocking FFI operation. Before the fix the callback ran on the
    /// entered thread, so its `block_on` aborted the whole test process.
    #[test]
    fn bridge_callbacks_inside_a_runtime_may_reenter_blocking_ffi() {
        let _serial = reentrant_dispatch_serial();
        install_reentrant_dispatcher();
        let before = REENTERED.load(AtomicOrdering::SeqCst);
        let (processed, snapshot, restored) = runtime().block_on(async {
            let mut bridge = GoBridge::build("reentrant".to_string(), 0xA1);
            (
                bridge.process(&event()),
                bridge.snapshot(),
                bridge.restore(bytes::Bytes::from_static(b"state")),
            )
        });
        assert!(processed.is_ok(), "process: {processed:?}");
        assert!(snapshot.is_none(), "the stand-in snapshot is stateless");
        assert!(restored.is_ok(), "restore: {restored:?}");
        assert_eq!(REENTERED.load(AtomicOrdering::SeqCst) - before, 3);
    }

    /// GOFFI-01: outside a runtime context (the `deliver` hot path, which
    /// no longer enters one) a callback runs inline, on the caller's thread.
    #[test]
    fn callbacks_outside_a_runtime_run_inline() {
        let caller = std::thread::current().id();
        assert_eq!(
            run_go_callback(|| std::thread::current().id()),
            Some(caller)
        );
        let inside = runtime().block_on(async { run_go_callback(|| std::thread::current().id()) });
        assert!(inside.is_some());
        assert_ne!(inside, Some(caller), "inside a context it hops threads");

        let _serial = reentrant_dispatch_serial();
        install_reentrant_dispatcher();
        let mut bridge = GoBridge::build("inline".to_string(), 0xA2);
        assert!(bridge.process(&event()).is_ok());
    }

    /// GOFFI-01: a callback that panics is reported as "could not run",
    /// not propagated across the hop.
    #[test]
    fn a_panicking_callback_inside_a_runtime_reports_none() {
        let out =
            runtime().block_on(async { run_go_callback(|| -> u8 { panic!("callback panicked") }) });
        assert_eq!(out, None);
    }
}
