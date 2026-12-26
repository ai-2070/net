//! Python bindings for the CortEX adapter slice — tasks + memories.
//!
//! Sync surface: every method blocks on the underlying tokio runtime
//! and releases the GIL via `py.detach()` around async waits. Watch
//! iterators use Python's native sync iterator protocol (`__iter__` /
//! `__next__` — `StopIteration` on end).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::runtime_guard::GuardedRuntime;
use futures::stream::BoxStream;
use futures::StreamExt;
use pyo3::exceptions::{PyRuntimeError, PyStopIteration, PyValueError};
use pyo3::prelude::*;
use tokio::runtime::Runtime;
use tokio::sync::{Mutex as TokioMutex, Notify};

use ::net::adapter::net::channel::ChannelName;
use ::net::adapter::net::cortex::memories::{
    MemoriesAdapter as InnerMemoriesAdapter, Memory as InnerMemory, OrderBy as InnerMemoriesOrderBy,
};
use ::net::adapter::net::cortex::tasks::{
    OrderBy as InnerTasksOrderBy, Task as InnerTask, TaskStatus as InnerTaskStatus,
    TasksAdapter as InnerTasksAdapter,
};
use ::net::adapter::net::cortex::view::{
    ViewAdapter as InnerViewAdapter, ViewConfig as InnerViewConfig,
    ViewListOptions as InnerViewListOptions,
};
use ::net::adapter::net::cortex::workflow::{
    fan_out, try_join, Action as InnerWfAction, Join as InnerJoin, ShardGroup as InnerShardGroup,
    StatusCounts as InnerStatusCounts, TaskState as InnerWfTaskState,
    TaskStatus as InnerWfTaskStatus, Trigger as InnerWfTrigger,
    TriggerEngine as InnerTriggerEngine, TriggerWorld as InnerTriggerWorld,
    WorkflowAdapter as InnerWorkflowAdapter,
};
use ::net::adapter::net::cortex::WaitForTokenError as InnerWaitForTokenError;
use ::net::adapter::net::redex::{
    BehindRetention as InnerBehindRetention, FsyncPolicy as InnerFsyncPolicy,
    PlacementStrategy as InnerPlacementStrategy, Redex as InnerRedex,
    RedexError as InnerRedexError, RedexEvent as InnerRedexEvent, RedexFile as InnerRedexFile,
    RedexFileConfig, ReplicationConfig as InnerReplicationConfig,
    UnderCapacity as InnerUnderCapacity, WriteToken as InnerWriteToken,
};
use bytes::Bytes;

pyo3::create_exception!(
    _net,
    CortexError,
    pyo3::exceptions::PyException,
    "Raised when a CortEX adapter operation fails. Covers `adapter \
     closed`, `fold stopped at seq N`, and underlying RedEX storage \
     errors. Catch with `except CortexError:`."
);

pyo3::create_exception!(
    _net,
    NetDbError,
    pyo3::exceptions::PyException,
    "Raised when a NetDB operation fails. Covers snapshot encode / \
     decode errors and missing-model accesses (tasks / memories not \
     enabled on this handle). Per-adapter operations raise \
     `CortexError`; this class is reserved for errors that span the \
     NetDB handle itself."
);

pyo3::create_exception!(
    _net,
    RedexError,
    pyo3::exceptions::PyException,
    "Raised when a raw RedEX file operation fails: append / tail / \
     read / sync / close, invalid channel names, mutually-exclusive \
     config options, or `persistent=True` without a `persistent_dir` \
     on the owning `Redex`."
);

// =========================================================================
// Shared helpers
// =========================================================================

/// One shared tokio runtime for every CortEX / RedEX handle. Opening
/// N adapters / files used to spawn N runtimes (one per handle),
/// each with its own worker thread pool — wasteful at memory and CPU.
/// A single multi-threaded runtime drives every handle; construction
/// is lazy so Python tests that never touch cortex pay nothing.
fn make_runtime() -> PyResult<Arc<GuardedRuntime>> {
    use std::sync::OnceLock;
    static RT: OnceLock<Arc<GuardedRuntime>> = OnceLock::new();
    // Can't use `get_or_init` with a fallible init, so do the check
    // manually. Runtime::new() returns an io::Error that's normally
    // surfaced to the caller on first-touch; if it fails once it'll
    // keep failing, so caching the error (or panicking) would leave
    // subsequent callers without a recovery path. Instead, try fresh
    // each time the slot is empty.
    if let Some(existing) = RT.get() {
        return Ok(existing.clone());
    }
    let rt = Runtime::new()
        .map(|rt| Arc::new(GuardedRuntime::new(rt)))
        .map_err(|e| PyRuntimeError::new_err(format!("failed to create tokio runtime: {}", e)))?;
    // If another thread raced and populated the slot, reuse theirs.
    Ok(RT.get_or_init(|| rt).clone())
}

fn parse_task_status(s: &str) -> PyResult<InnerTaskStatus> {
    match s.to_lowercase().as_str() {
        "pending" => Ok(InnerTaskStatus::Pending),
        "completed" => Ok(InnerTaskStatus::Completed),
        other => Err(PyValueError::new_err(format!(
            "invalid status {:?} (expected 'pending' or 'completed')",
            other
        ))),
    }
}

fn task_status_str(s: InnerTaskStatus) -> &'static str {
    match s {
        InnerTaskStatus::Pending => "pending",
        InnerTaskStatus::Completed => "completed",
    }
}

fn parse_tasks_order_by(s: &str) -> PyResult<InnerTasksOrderBy> {
    match s.to_lowercase().as_str() {
        "id_asc" => Ok(InnerTasksOrderBy::IdAsc),
        "id_desc" => Ok(InnerTasksOrderBy::IdDesc),
        "created_asc" => Ok(InnerTasksOrderBy::CreatedAsc),
        "created_desc" => Ok(InnerTasksOrderBy::CreatedDesc),
        "updated_asc" => Ok(InnerTasksOrderBy::UpdatedAsc),
        "updated_desc" => Ok(InnerTasksOrderBy::UpdatedDesc),
        other => Err(PyValueError::new_err(format!(
            "invalid order_by {:?} (expected one of id_asc|id_desc|created_asc|created_desc|updated_asc|updated_desc)",
            other
        ))),
    }
}

fn cfg_from_persistent(persistent: bool) -> RedexFileConfig {
    if persistent {
        RedexFileConfig::default().with_persistent(true)
    } else {
        RedexFileConfig::default()
    }
}

fn parse_memories_order_by(s: &str) -> PyResult<InnerMemoriesOrderBy> {
    match s.to_lowercase().as_str() {
        "id_asc" => Ok(InnerMemoriesOrderBy::IdAsc),
        "id_desc" => Ok(InnerMemoriesOrderBy::IdDesc),
        "created_asc" => Ok(InnerMemoriesOrderBy::CreatedAsc),
        "created_desc" => Ok(InnerMemoriesOrderBy::CreatedDesc),
        "updated_asc" => Ok(InnerMemoriesOrderBy::UpdatedAsc),
        "updated_desc" => Ok(InnerMemoriesOrderBy::UpdatedDesc),
        other => Err(PyValueError::new_err(format!(
            "invalid order_by {:?}",
            other
        ))),
    }
}

// =========================================================================
// WriteToken — typed handle to a specific write, returned by ingest
// paths and consumed by read-your-writes wait primitives.
// =========================================================================

/// Address of a single write: its origin, the channel it was written
/// to, and its sequence number there. Get one from the adapter that made
/// the write (`tasks.token(seq)`) and pair it with that adapter's
/// `wait_for_token(token, deadline_ms=...)` to make sure the fold has
/// caught up before reading state. There is no public constructor:
/// sequence numbers are per channel, so a token is only meaningful with
/// the channel its adapter stamps on it.
#[pyclass(name = "WriteToken", frozen, eq, hash, from_py_object)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PyWriteToken {
    inner: InnerWriteToken,
}

#[pymethods]
impl PyWriteToken {
    #[getter]
    fn origin_hash(&self) -> u64 {
        self.inner.origin_hash
    }

    #[getter]
    fn channel_hash(&self) -> u64 {
        self.inner.channel_hash
    }

    #[getter]
    fn seq(&self) -> u64 {
        self.inner.seq
    }

    /// Parse a token from its `<16-hex-origin>:<16-hex-channel>:<seq>`
    /// string form (what `str(token)` produces).
    #[staticmethod]
    fn from_string(s: &str) -> PyResult<Self> {
        s.parse::<InnerWriteToken>()
            .map(|inner| Self { inner })
            .map_err(|e| PyValueError::new_err(format!("invalid WriteToken: {}", e)))
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __repr__(&self) -> String {
        format!(
            "WriteToken(origin_hash=0x{:x}, channel_hash=0x{:x}, seq={})",
            self.inner.origin_hash, self.inner.channel_hash, self.inner.seq
        )
    }
}

impl PyWriteToken {
    fn as_inner(&self) -> InnerWriteToken {
        self.inner
    }
}

/// Lift a substrate `WaitForTokenError` to a `CortexError`. The
/// Python surface intentionally collapses all three variants into
/// one exception class — distinguishing them in app code requires
/// inspecting the message — because the failure responses are
/// usually the same (retry with fresh deadline / shed load /
/// fix the token).
fn map_wait_for_token_err(e: InnerWaitForTokenError) -> PyErr {
    CortexError::new_err(format!("wait_for_token: {}", e))
}

// =========================================================================
// Redex manager
// =========================================================================

/// Local RedEX manager. One handle shared across all adapters on
/// this node.
///
/// `persistent_dir`: if provided, files opened through adapters with
/// `persistent=True` write to `<persistent_dir>/<channel_path>/{idx,dat}`
/// and replay from those files on reopen. Heap-only when `None`.
#[pyclass(name = "Redex")]
pub struct PyRedex {
    inner: Arc<InnerRedex>,
    persistent_dir: Option<String>,
    /// The runtime of the mesh passed to `enable_replication` /
    /// `enable_greedy_dataforts` / `enable_gravity_for_greedy`.
    ///
    /// Those calls, and `open_file` on a replicated channel, spawn tokio
    /// tasks, but they run on the Python thread, which has no reactor:
    /// the first replicated `open_file` raised `PanicException: there is
    /// no reactor running`. Entering the mesh's runtime makes the spawns
    /// land on it. Replaced on every enable (it follows the mesh most
    /// recently passed in) and cleared by `disable_replication`.
    #[cfg(feature = "net")]
    mesh_runtime: parking_lot::Mutex<Option<Arc<crate::runtime_guard::GuardedRuntime>>>,
}

impl PyRedex {
    /// Record `mesh`'s runtime (the latest call wins) and return it, for
    /// a call that may spawn tasks.
    #[cfg(feature = "net")]
    fn adopt_runtime(
        &self,
        mesh: &crate::mesh_bindings::NetMesh,
    ) -> Arc<crate::runtime_guard::GuardedRuntime> {
        let rt = mesh.runtime_arc();
        *self.mesh_runtime.lock() = Some(rt.clone());
        rt
    }

    /// The runtime a spawning call should run on: the mesh's once
    /// replication or greedy is enabled, else the shared binding runtime.
    fn spawn_runtime(&self) -> PyResult<Arc<crate::runtime_guard::GuardedRuntime>> {
        #[cfg(feature = "net")]
        if let Some(rt) = self.mesh_runtime.lock().clone() {
            return Ok(rt);
        }
        make_runtime()
    }

    /// Crate-internal accessor for the underlying `Redex` Arc.
    /// Lets sibling binding modules (e.g. `blob::PyMeshBlobAdapter`)
    /// wire a substrate-owned blob adapter against the same handle
    /// without forcing the operator to manage two parallel Redex
    /// instances. Not exposed to Python.
    ///
    /// Gated on `dataforts` because the only caller — the Python
    /// `MeshBlobAdapter` binding — lives behind that feature.
    /// Without the gate, a no-feature build trips
    /// `-D dead-code` (the method has no consumer).
    #[cfg(feature = "dataforts")]
    pub(crate) fn inner_arc(&self) -> Arc<InnerRedex> {
        self.inner.clone()
    }
}

#[pymethods]
impl PyRedex {
    /// Apply retention to every file this manager currently has open.
    /// See `RedexFile.sweep_retention` for what one sweep does. Every
    /// file is swept even when one fails; the first failure raises.
    fn sweep_retention(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || inner.try_sweep_retention())
            .map_err(|e| RedexError::new_err(format!("sweep_retention: {}", e)))
    }

    #[new]
    #[pyo3(signature = (persistent_dir = None))]
    fn new(persistent_dir: Option<String>) -> Self {
        let inner = match &persistent_dir {
            Some(dir) => InnerRedex::new().with_persistent_dir(dir),
            None => InnerRedex::new(),
        };
        Self {
            inner: Arc::new(inner),
            persistent_dir,
            #[cfg(feature = "net")]
            mesh_runtime: parking_lot::Mutex::new(None),
        }
    }

    fn __repr__(&self) -> String {
        match &self.persistent_dir {
            Some(dir) => format!("Redex(persistent_dir={:?})", dir),
            None => "Redex(local)".into(),
        }
    }

    /// Open (or get) a raw RedEX file for domain-agnostic persistent
    /// logging. Returns the same handle across repeat calls with the
    /// same `name`; config is honored only on first open.
    ///
    /// Use this when you want an append-only event log without the
    /// CortEX fold / typed-adapter layer. With `persistent=True`, this
    /// `Redex` must have been constructed with a `persistent_dir`.
    ///
    /// `fsync_every_n` and `fsync_interval_ms` are mutually exclusive;
    /// leave both unset for the default "never fsync on append"
    /// policy (`close()` and explicit `sync()` still fsync).
    ///
    /// Cross-node replication: pass `replication=True` to opt the
    /// channel in. The remaining `replication_*` kwargs tune the
    /// replication policy (factor, heartbeat cadence, placement,
    /// disk-pressure policy, bandwidth budget). The owning `Redex`
    /// must have called `enable_replication(mesh)` first; otherwise
    /// the call raises `RedexError`. See `CONFIG_REPLICATION.md`
    /// for the full operator surface.
    ///
    /// Opening a persistent file reads and checks what is on disk; the
    /// GIL is released meanwhile.
    #[pyo3(signature = (
        name,
        *,
        persistent = false,
        fsync_every_n = None,
        fsync_interval_ms = None,
        retention_max_events = None,
        retention_max_bytes = None,
        retention_max_age_ms = None,
        retention_slack = false,
        replication = false,
        replication_factor = None,
        replication_heartbeat_ms = None,
        replication_placement = None,
        replication_pinned_nodes = None,
        replication_leader_pinned = None,
        replication_on_under_capacity = None,
        replication_budget_fraction = None,
        replication_placement_metadata = None,
        replication_quiet_when_idle = None,
        replication_peer_sync_bytes_per_s = None,
        replication_on_behind_retention = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn open_file(
        &self,
        py: Python<'_>,
        name: &str,
        persistent: bool,
        fsync_every_n: Option<u64>,
        fsync_interval_ms: Option<u64>,
        retention_max_events: Option<u64>,
        retention_max_bytes: Option<u64>,
        retention_max_age_ms: Option<u64>,
        retention_slack: bool,
        replication: bool,
        replication_factor: Option<u32>,
        replication_heartbeat_ms: Option<u64>,
        replication_placement: Option<String>,
        replication_pinned_nodes: Option<Vec<u64>>,
        replication_leader_pinned: Option<u64>,
        replication_on_under_capacity: Option<String>,
        replication_budget_fraction: Option<f64>,
        replication_placement_metadata: Option<std::collections::HashMap<String, String>>,
        replication_quiet_when_idle: Option<bool>,
        replication_peer_sync_bytes_per_s: Option<u64>,
        replication_on_behind_retention: Option<String>,
    ) -> PyResult<PyRedexFile> {
        let channel = ChannelName::new(name).map_err(|e| RedexError::new_err(format!("{}", e)))?;
        let mut cfg = RedexFileConfig {
            persistent,
            ..RedexFileConfig::default()
        };
        match (fsync_every_n, fsync_interval_ms) {
            (Some(_), Some(_)) => {
                return Err(RedexError::new_err(
                    "fsync_every_n and fsync_interval_ms are mutually exclusive",
                ));
            }
            (Some(0), _) => {
                return Err(RedexError::new_err("fsync_every_n must be > 0"));
            }
            (Some(n), None) => {
                cfg.fsync_policy = InnerFsyncPolicy::EveryN(n);
            }
            (None, Some(0)) => {
                return Err(RedexError::new_err("fsync_interval_ms must be > 0"));
            }
            (None, Some(ms)) => {
                cfg.fsync_policy = InnerFsyncPolicy::Interval(std::time::Duration::from_millis(ms));
            }
            (None, None) => {}
        }
        cfg.retention_max_events = retention_max_events;
        cfg.retention_max_bytes = retention_max_bytes;
        if let Some(ms) = retention_max_age_ms {
            cfg.retention_max_age_ns = Some(ms.saturating_mul(1_000_000));
        }
        cfg.retention_slack = retention_slack;
        // R-6: if `replication=False` but any other replication
        // kwarg is set, fail loud rather than silently opening
        // a single-node file. Operators who typo'd the boolean
        // (or forgot it entirely) get a clear error instead of
        // their carefully-tuned settings being silently ignored.
        if !replication {
            let stray = [
                ("replication_factor", replication_factor.is_some()),
                (
                    "replication_heartbeat_ms",
                    replication_heartbeat_ms.is_some(),
                ),
                ("replication_placement", replication_placement.is_some()),
                (
                    "replication_pinned_nodes",
                    replication_pinned_nodes.is_some(),
                ),
                (
                    "replication_leader_pinned",
                    replication_leader_pinned.is_some(),
                ),
                (
                    "replication_on_under_capacity",
                    replication_on_under_capacity.is_some(),
                ),
                (
                    "replication_budget_fraction",
                    replication_budget_fraction.is_some(),
                ),
                (
                    "replication_placement_metadata",
                    replication_placement_metadata.is_some(),
                ),
                (
                    "replication_quiet_when_idle",
                    replication_quiet_when_idle.is_some(),
                ),
                (
                    "replication_peer_sync_bytes_per_s",
                    replication_peer_sync_bytes_per_s.is_some(),
                ),
                (
                    "replication_on_behind_retention",
                    replication_on_behind_retention.is_some(),
                ),
            ];
            let first_set = stray.iter().find(|(_, set)| *set).map(|(n, _)| *n);
            if let Some(name) = first_set {
                return Err(RedexError::new_err(format!(
                    "replication: {name} specified without replication=True; \
                     set replication=True to opt the channel in, or remove the kwarg"
                )));
            }
        }
        if replication {
            cfg.replication = Some(build_replication_config(
                replication_factor,
                replication_heartbeat_ms,
                replication_placement,
                replication_pinned_nodes,
                replication_leader_pinned,
                replication_on_under_capacity,
                replication_budget_fraction,
                replication_placement_metadata,
                replication_quiet_when_idle,
                replication_peer_sync_bytes_per_s,
                replication_on_behind_retention,
            )?);
        }
        // Opening can spawn: a replicated channel's runtime, or an
        // interval fsync task. The Python thread has no reactor.
        let runtime = self.spawn_runtime()?;
        let file = py
            .detach(|| {
                let _enter = runtime.enter();
                self.inner.open_file(&channel, cfg)
            })
            .map_err(|e| RedexError::new_err(format!("open_file: {}", e)))?;
        Ok(PyRedexFile {
            inner: Arc::new(file),
            runtime,
            cache_view: false,
        })
    }

    /// Install cross-node replication wiring rooted at `mesh`. After
    /// this returns, `open_file` calls with `replication=True` spawn
    /// per-channel replication runtimes. Idempotent — repeated calls
    /// leave the existing wiring in place.
    ///
    /// Gated on the `net` feature: replication requires a `NetMesh`,
    /// which only ships when `net` is enabled.
    ///
    /// See `CONFIG_REPLICATION.md` for the full operator surface.
    #[cfg(feature = "net")]
    fn enable_replication(&self, mesh: &crate::mesh_bindings::NetMesh) -> PyResult<()> {
        // Clone the node first: a shut-down mesh fails here, before its
        // runtime is recorded for this Redex.
        let arc = mesh.node_arc_clone()?;
        let rt = self.adopt_runtime(mesh);
        let _enter = rt.enter();
        self.inner.enable_replication(arc);
        Ok(())
    }

    /// R-7: when this wheel is built without the `net` feature
    /// (cortex-only build), surface a typed RedexError naming the
    /// missing feature instead of an `AttributeError` from PyO3.
    /// Pyo3 takes the first matching `#[pymethods]` arm; the
    /// `cfg(not(feature = "net"))` variant only exists in the
    /// degraded build and accepts a `PyObject` so the call site
    /// (`r.enable_replication(some_mesh)`) doesn't fail with a
    /// type error before the typed error fires.
    #[cfg(not(feature = "net"))]
    #[pyo3(signature = (_mesh = None))]
    fn enable_replication(&self, _mesh: Option<Py<PyAny>>) -> PyResult<()> {
        Err(RedexError::new_err(
            "redex: enable_replication requires the `net` feature; \
             rebuild with --features net",
        ))
    }

    /// Undo `enable_replication`: shut down every channel's replication
    /// (gracefully, withdrawing its chain advertisement) and release the
    /// mesh. Idempotent. Open files stay open as local logs. Returns once
    /// every channel's runtime has stopped; the GIL is released while
    /// it waits.
    #[cfg(feature = "net")]
    fn disable_replication(&self, py: Python<'_>) -> PyResult<()> {
        let rt = self.spawn_runtime()?;
        let inner = self.inner.clone();
        py.detach(move || rt.block_on(inner.disable_replication_and_wait()));
        // A later enable follows its own mesh's runtime.
        *self.mesh_runtime.lock() = None;
        Ok(())
    }

    /// No-op without the `net` feature: replication can't be enabled.
    #[cfg(not(feature = "net"))]
    fn disable_replication(&self) {}

    /// Count of per-channel replication runtimes currently registered
    /// on this manager. `0` when replication isn't enabled. Useful
    /// for tests and operator observability.
    fn replication_runtime_count(&self) -> u32 {
        self.inner.replication_runtime_count() as u32
    }

    /// Render the replication metrics as Prometheus text. Returns
    /// the empty string when replication isn't enabled — convenient
    /// for piping into an HTTP scrape endpoint without branching.
    ///
    /// Covers the seven per-channel shapes from
    /// `CONFIG_REPLICATION.md`: `*_lag_seconds{role}`,
    /// `*_sync_bytes_total`, `*_leader_changes_total`,
    /// `*_under_capacity_total`, `*_skip_ahead_total`,
    /// `*_election_thrash_total`, `*_witness_withdrawals_total`.
    fn replication_prometheus_text(&self) -> String {
        self.inner.replication_prometheus_text()
    }

    /// Install greedy-LRU dataforts wiring rooted at `mesh`. The
    /// runtime opens per-channel cache files against this Redex
    /// and announces chains via the mesh's `ChainTagSink` impl.
    ///
    /// Locked defaults from `DATAFORTS_PLAN.md` § Phase 1: 100 MiB
    /// per channel, 10 GiB total, 0.25 NIC fraction,
    /// `AnyOfLocalCapabilities` intent, `SoftPreference`
    /// colocation, 200 ms proximity. Override via the kwargs.
    ///
    /// Idempotent — a second call with greedy already enabled is
    /// a no-op (use `disable_greedy_dataforts` + re-enable to
    /// reconfigure).
    ///
    /// Raises `RedexError` on invalid config (range violations on
    /// caps, bandwidth fraction, proximity).
    #[cfg(all(feature = "net", feature = "dataforts"))]
    #[pyo3(signature = (
        mesh,
        *,
        scopes = None,
        proximity_max_rtt_ms = None,
        per_channel_cap_bytes = None,
        total_cap_bytes = None,
        bandwidth_budget_fraction = None,
        nic_peak_bytes_per_s = None,
        observer_inflight_cap = None,
        intent_match = None,
        colocation_policy = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn enable_greedy_dataforts(
        &self,
        mesh: &crate::mesh_bindings::NetMesh,
        scopes: Option<Vec<String>>,
        proximity_max_rtt_ms: Option<u64>,
        per_channel_cap_bytes: Option<u64>,
        total_cap_bytes: Option<u64>,
        bandwidth_budget_fraction: Option<f64>,
        nic_peak_bytes_per_s: Option<u64>,
        observer_inflight_cap: Option<usize>,
        intent_match: Option<String>,
        colocation_policy: Option<String>,
    ) -> PyResult<()> {
        use net::adapter::net::dataforts::{
            ColocationPolicy, GreedyConfig, IntentMatchPolicy, ScopeLabel,
        };
        let mut cfg = GreedyConfig::new();
        if let Some(s) = scopes {
            cfg = cfg.with_scopes(s.into_iter().map(ScopeLabel::new).collect());
        }
        if let Some(ms) = proximity_max_rtt_ms {
            cfg = cfg.with_proximity_max_rtt(std::time::Duration::from_millis(ms));
        }
        if let Some(bytes) = per_channel_cap_bytes {
            cfg = cfg.with_per_channel_cap_bytes(bytes);
        }
        if let Some(bytes) = total_cap_bytes {
            cfg = cfg.with_total_cap_bytes(bytes);
        }
        if let Some(f) = bandwidth_budget_fraction {
            cfg = cfg.with_bandwidth_budget_fraction(f as f32);
        }
        if let Some(peak) = nic_peak_bytes_per_s {
            cfg = cfg.with_nic_peak_bytes_per_s(Some(peak));
        }
        if let Some(cap) = observer_inflight_cap {
            cfg = cfg.with_observer_inflight_cap(cap);
        }
        if let Some(policy) = intent_match {
            let parsed = match policy.as_str() {
                "disabled" => IntentMatchPolicy::Disabled,
                "any_of_local_capabilities" => IntentMatchPolicy::AnyOfLocalCapabilities,
                "strict" => IntentMatchPolicy::Strict,
                other => {
                    return Err(RedexError::new_err(format!(
                        "greedy intent_match {other:?} unknown (expected disabled, any_of_local_capabilities, strict)"
                    )))
                }
            };
            cfg = cfg.with_intent_match(parsed);
        }
        if let Some(policy) = colocation_policy {
            let parsed = match policy.as_str() {
                "ignore" => ColocationPolicy::Ignore,
                "soft_preference" => ColocationPolicy::SoftPreference,
                "strict_required" => ColocationPolicy::StrictRequired,
                other => {
                    return Err(RedexError::new_err(format!(
                        "greedy colocation_policy {other:?} unknown (expected ignore, soft_preference, strict_required)"
                    )))
                }
            };
            cfg = cfg.with_colocation_policy(parsed);
        }
        // Clone the node first: a shut-down mesh fails here, before its
        // runtime is recorded for this Redex.
        let arc = mesh.node_arc_clone()?;
        let rt = self.adopt_runtime(mesh);
        let _enter = rt.enter();
        // Local-caps + intent-registry default to empty / substrate
        // defaults respectively. Application code refreshes via
        // `greedy_set_local_caps` and `greedy_register_intent`
        // when fuller surfaces land.
        let local_caps =
            std::sync::Arc::new(net::adapter::net::behavior::capability::CapabilitySet::default());
        let registry = net::adapter::net::behavior::placement::IntentRegistry::defaults();
        self.inner
            .enable_greedy_dataforts(arc, cfg, local_caps, registry)
            .map_err(|e| RedexError::new_err(format!("greedy config invalid: {}", e)))
    }

    /// `cfg(not net)` stub. Mirrors the
    /// `enable_replication` cross-feature surface so the same
    /// call site doesn't TypeError before the feature-required
    /// message surfaces.
    #[cfg(not(all(feature = "net", feature = "dataforts")))]
    #[pyo3(signature = (_mesh = None, **_kwargs))]
    fn enable_greedy_dataforts(
        &self,
        _mesh: Option<Py<PyAny>>,
        _kwargs: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        Err(RedexError::new_err(
            "redex: enable_greedy_dataforts requires the `dataforts` feature; \
             rebuild with --features dataforts",
        ))
    }

    /// Un-install the greedy wiring. Idempotent — no-op when
    /// greedy isn't enabled.
    #[cfg(feature = "dataforts")]
    fn disable_greedy_dataforts(&self) {
        self.inner.disable_greedy_dataforts();
    }

    /// Number of channels currently in the greedy cache. `0` when
    /// greedy isn't enabled.
    #[cfg(feature = "dataforts")]
    fn greedy_cached_channel_count(&self) -> u32 {
        self.inner
            .greedy_runtime()
            .map(|r| r.cached_channel_count() as u32)
            .unwrap_or(0)
    }

    /// Read path into the greedy cache: the cached copy of `channel`
    /// (the real channel name), or `None` when it isn't cached or
    /// greedy isn't enabled. A hit counts as a served read and, under
    /// data gravity, as heat — gravity's announcements are counted in
    /// `dataforts_greedy_gravity_heat_emissions_total`.
    #[cfg(feature = "dataforts")]
    fn greedy_cache_for(&self, channel: &str) -> PyResult<Option<PyRedexFile>> {
        let name = ChannelName::new(channel)
            .map_err(|e| RedexError::new_err(format!("invalid channel name: {}", e)))?;
        let runtime = self.spawn_runtime()?;
        let _enter = runtime.enter();
        Ok(self.inner.greedy_cache_for(&name).map(|file| PyRedexFile {
            inner: Arc::new(file),
            runtime: runtime.clone(),
            cache_view: true,
        }))
    }

    /// Render the greedy metrics as Prometheus text. Returns the
    /// empty string when greedy isn't enabled.
    ///
    /// Covers per-channel `dataforts_greedy_cache_hits_total`,
    /// `_serve_count_total`, `_evictions_total`,
    /// `_bytes_resident`, plus the cluster-wide
    /// `_admit_rejected_total{reason=...}` and
    /// `_io_budget_used_bytes`.
    #[cfg(feature = "dataforts")]
    fn greedy_prometheus_text(&self) -> String {
        self.inner
            .greedy_runtime()
            .map(|r| r.metrics().snapshot().prometheus_text())
            .unwrap_or_default()
    }

    /// Install data-gravity heat-counter emission on the
    /// already-installed greedy runtime. Validates the policy,
    /// installs it on the runtime, and spawns a tokio task that
    /// fires `gravity_tick().await` on `tick_interval_ms` cadence.
    ///
    /// Requires `enable_greedy_dataforts(mesh)` first — raises
    /// `RedexError` if greedy isn't installed.
    ///
    /// Locked Phase-4 defaults: emit_threshold_ratio = 2.0,
    /// decay_half_life = 30 min. Override via kwargs.
    ///
    /// Idempotent — a second call replaces the prior policy and
    /// restarts the tick task. The heat registry resets on each
    /// re-enable.
    #[cfg(all(feature = "net", feature = "dataforts"))]
    #[pyo3(signature = (
        mesh,
        *,
        tick_interval_ms = 500,
        enabled = true,
        emit_threshold_ratio = None,
        decay_half_life_secs = None,
        normalization_reference_rate = None,
    ))]
    fn enable_gravity_for_greedy(
        &self,
        mesh: &crate::mesh_bindings::NetMesh,
        tick_interval_ms: u64,
        enabled: bool,
        emit_threshold_ratio: Option<f64>,
        decay_half_life_secs: Option<u64>,
        normalization_reference_rate: Option<f64>,
    ) -> PyResult<()> {
        use net::adapter::net::dataforts::DataGravityPolicy;
        let mut policy = DataGravityPolicy::new().with_enabled(enabled);
        if let Some(r) = emit_threshold_ratio {
            policy = policy.with_emit_threshold_ratio(r as f32);
        }
        if let Some(secs) = decay_half_life_secs {
            policy = policy.with_decay_half_life(std::time::Duration::from_secs(secs));
        }
        if let Some(reference) = normalization_reference_rate {
            policy = policy.with_normalization_reference_rate(reference as f32);
        }
        // Clone the node first: a shut-down mesh fails here, before its
        // runtime is recorded for this Redex.
        let arc = mesh.node_arc_clone()?;
        let rt = self.adopt_runtime(mesh);
        let _enter = rt.enter();
        self.inner
            .enable_gravity_for_greedy(
                arc,
                policy,
                std::time::Duration::from_millis(tick_interval_ms),
            )
            .map_err(|e| RedexError::new_err(format!("gravity invalid: {}", e)))
    }

    /// Stub when `dataforts` isn't compiled in. Returns a
    /// typed RedexError naming the missing feature.
    #[cfg(not(all(feature = "net", feature = "dataforts")))]
    #[pyo3(signature = (_mesh = None, **_kwargs))]
    fn enable_gravity_for_greedy(
        &self,
        _mesh: Option<Py<PyAny>>,
        _kwargs: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        Err(RedexError::new_err(
            "redex: enable_gravity_for_greedy requires the `dataforts` feature; \
             rebuild with --features dataforts",
        ))
    }

    /// Uninstall the gravity layer. Idempotent — no-op when not
    /// enabled. Greedy itself stays running.
    #[cfg(feature = "dataforts")]
    fn disable_gravity_for_greedy(&self) {
        self.inner.disable_gravity_for_greedy();
    }
    // Fallbacks for builds without `dataforts`, matching the Node
    // binding: the stub (`_net.pyi`) declares these unconditionally, so
    // a call reports "greedy not enabled" instead of an AttributeError.
    // (`enable_greedy_dataforts` / `enable_gravity_for_greedy` have
    // raising fallbacks above.)

    /// No-op without the `dataforts` feature.
    #[cfg(not(feature = "dataforts"))]
    fn disable_greedy_dataforts(&self) {}

    /// `0` without the `dataforts` feature.
    #[cfg(not(feature = "dataforts"))]
    fn greedy_cached_channel_count(&self) -> u32 {
        0
    }

    /// `None` without the `dataforts` feature.
    #[cfg(not(feature = "dataforts"))]
    fn greedy_cache_for(&self, _channel: &str) -> PyResult<Option<PyRedexFile>> {
        Ok(None)
    }

    /// Empty without the `dataforts` feature.
    #[cfg(not(feature = "dataforts"))]
    fn greedy_prometheus_text(&self) -> String {
        String::new()
    }

    /// No-op without the `dataforts` feature.
    #[cfg(not(feature = "dataforts"))]
    fn disable_gravity_for_greedy(&self) {}
}

#[allow(clippy::too_many_arguments)]
fn build_replication_config(
    factor: Option<u32>,
    heartbeat_ms: Option<u64>,
    placement: Option<String>,
    pinned_nodes: Option<Vec<u64>>,
    leader_pinned: Option<u64>,
    on_under_capacity: Option<String>,
    budget_fraction: Option<f64>,
    placement_metadata: Option<std::collections::HashMap<String, String>>,
    quiet_when_idle: Option<bool>,
    peer_sync_bytes_per_s: Option<u64>,
    on_behind_retention: Option<String>,
) -> PyResult<InnerReplicationConfig> {
    let mut out = InnerReplicationConfig::new();
    if let Some(f) = factor {
        if f > u8::MAX as u32 {
            return Err(RedexError::new_err(format!(
                "replication_factor must fit in u8 (got {f})"
            )));
        }
        out = out.with_factor(f as u8);
    }
    if let Some(hb) = heartbeat_ms {
        out = out.with_heartbeat_ms(hb);
    }
    // R-26: accept ONLY the snake-case canonical form (Python
    // convention). The kebab-case form is rejected loudly so
    // error messages stay unambiguous. Operators on the JS side
    // use kebab-case via the Node binding; that's the canonical
    // there.
    out = out.with_placement(match placement.as_deref() {
        None | Some("standard") => InnerPlacementStrategy::Standard,
        Some("colocation_strict") => InnerPlacementStrategy::ColocationStrict,
        Some("pinned") => {
            let nodes = pinned_nodes.ok_or_else(|| {
                RedexError::new_err(
                    "replication_pinned_nodes required when replication_placement = 'pinned'",
                )
            })?;
            // R-27: reject empty pinned_nodes at the binding
            // layer for a clearer error.
            if nodes.is_empty() {
                return Err(RedexError::new_err(
                    "replication_pinned_nodes must be non-empty when replication_placement = 'pinned'",
                ));
            }
            // R-28: cross-check leader_pinned membership.
            if let Some(lp) = leader_pinned {
                if !nodes.contains(&lp) {
                    return Err(RedexError::new_err(format!(
                        "replication_leader_pinned {lp} is not in replication_pinned_nodes"
                    )));
                }
            }
            InnerPlacementStrategy::Pinned(nodes)
        }
        Some(other) => {
            return Err(RedexError::new_err(format!(
                "unknown replication_placement {other:?}; expected 'standard', 'pinned', or 'colocation_strict'"
            )));
        }
    });
    if let Some(leader) = leader_pinned {
        out = out.with_leader_pinned(Some(leader));
    }
    out = out.with_on_under_capacity(match on_under_capacity.as_deref() {
        None | Some("withdraw") => InnerUnderCapacity::Withdraw,
        Some("evict_oldest") => InnerUnderCapacity::EvictOldest,
        Some(other) => {
            return Err(RedexError::new_err(format!(
                "unknown replication_on_under_capacity {other:?}; expected 'withdraw' or 'evict_oldest'"
            )));
        }
    });
    if let Some(fr) = budget_fraction {
        out = out.with_replication_budget_fraction(fr as f32);
    }
    // `colocate-with` / `colocate-with-strict` (each a chain's 16-hex
    // origin hash) and `intent`; `colocation_strict` requires the
    // strict key.
    for (key, value) in placement_metadata.unwrap_or_default() {
        out = out.with_placement_metadata(key, value);
    }
    if let Some(quiet) = quiet_when_idle {
        out = out.with_quiet_when_idle(quiet);
    }
    if let Some(rate) = peer_sync_bytes_per_s {
        out = out.with_peer_sync_bytes_per_s(rate);
    }
    out = out.with_on_behind_retention(match on_behind_retention.as_deref() {
        None | Some("hold") => InnerBehindRetention::Hold,
        Some("reset") => InnerBehindRetention::Reset,
        Some(other) => {
            return Err(RedexError::new_err(format!(
                "unknown replication_on_behind_retention {other:?}; expected 'hold' or 'reset'"
            )));
        }
    });
    out.validate()
        .map_err(|e| RedexError::new_err(format!("replication config invalid: {e}")))?;
    Ok(out)
}

// =========================================================================
// Raw RedEX file — domain-agnostic event log
// =========================================================================

/// A materialized RedEX event: `seq` + `payload` + checksum / inline
/// flag. Clone is O(payload size).
#[pyclass(name = "RedexEvent", from_py_object)]
#[derive(Clone)]
pub struct PyRedexEvent {
    #[pyo3(get)]
    pub seq: u64,
    #[pyo3(get)]
    pub payload: Vec<u8>,
    /// Low-28-bit xxh3 truncation of the payload at append time.
    #[pyo3(get)]
    pub checksum: u32,
    /// True if the payload was stored inline in the 20-byte entry.
    #[pyo3(get)]
    pub is_inline: bool,
}

impl From<InnerRedexEvent> for PyRedexEvent {
    fn from(ev: InnerRedexEvent) -> Self {
        PyRedexEvent {
            seq: ev.entry.seq,
            payload: ev.payload.to_vec(),
            checksum: ev.entry.checksum(),
            is_inline: ev.entry.is_inline(),
        }
    }
}

#[pymethods]
impl PyRedexEvent {
    fn __repr__(&self) -> String {
        format!(
            "RedexEvent(seq={}, payload=<{} bytes>, checksum={:#010x}, is_inline={})",
            self.seq,
            self.payload.len(),
            self.checksum,
            self.is_inline
        )
    }
}

/// Raw RedEX file handle. Cheap to share — methods take `&self`.
///
/// Async equivalent: :class:`AsyncRedexFile` — awaitable `tail()`
/// returning an `AsyncRedexTailIter`.
#[pyclass(name = "RedexFile")]
pub struct PyRedexFile {
    inner: Arc<InnerRedexFile>,
    runtime: Arc<GuardedRuntime>,
    /// From `Redex.greedy_cache_for`: the greedy runtime owns the file, so
    /// `close` must not close it (that would stop the cache admitting).
    cache_view: bool,
}

#[pymethods]
impl PyRedexFile {
    /// Append one payload. Returns the assigned sequence number.
    fn append(&self, payload: &[u8]) -> PyResult<u64> {
        self.inner
            .append(payload)
            .map_err(|e| RedexError::new_err(format!("append: {}", e)))
    }

    /// Append a batch atomically. Returns the seq of the FIRST event,
    /// or `None` if `payloads` was empty (no events appended).
    /// Subsequent events are `first + 0, first + 1, ...`.
    ///
    /// The underlying `RedexFile::append_batch`
    /// returns `Result<Option<u64>>` so callers can distinguish
    /// "wrote zero" from "wrote one with seq N". The Python
    /// signature mirrors that — `int | None`.
    fn append_batch(&self, payloads: Vec<Vec<u8>>) -> PyResult<Option<u64>> {
        let bytes: Vec<Bytes> = payloads.into_iter().map(Bytes::from).collect();
        self.inner
            .append_batch(&bytes)
            .map_err(|e| RedexError::new_err(format!("append_batch: {}", e)))
    }

    /// Read the half-open range `[start, end)` from the in-memory
    /// index. Only retained entries are returned; evicted seqs are
    /// silently skipped.
    fn read_range(&self, start: u64, end: u64) -> Vec<PyRedexEvent> {
        self.inner
            .read_range(start, end)
            .into_iter()
            .map(PyRedexEvent::from)
            .collect()
    }

    /// Number of retained events (post-retention eviction).
    fn __len__(&self) -> usize {
        self.inner.len()
    }

    /// Open a live tail. Returns a sync Python iterator that yields
    /// events with `seq >= from_seq` (default `0`) — backfills the
    /// retained range atomically, then streams live appends. Stop
    /// early with `iter.close()` or let the iterator run to
    /// `StopIteration` when the file closes.
    #[pyo3(signature = (from_seq = 0))]
    fn tail(&self, py: Python<'_>, from_seq: u64) -> PyRedexTailIter {
        use futures::StreamExt;
        let adapter = self.inner.clone();
        let runtime = self.runtime.clone();
        let stream =
            py.detach(move || runtime.block_on(async move { adapter.tail(from_seq).boxed() }));
        PyRedexTailIter {
            inner: Arc::new(RedexTailIterInner {
                stream: TokioMutex::new(Some(stream)),
                shutdown: Notify::new(),
                is_shutdown: AtomicBool::new(false),
            }),
            runtime: self.runtime.clone(),
        }
    }

    /// Explicit fsync. Always fsyncs regardless of configured policy;
    /// no-op on heap-only files.
    fn sync(&self, py: Python<'_>) -> PyResult<()> {
        // Without the GIL: this waits for the disk.
        py.detach(|| self.inner.sync())
            .map_err(|e| RedexError::new_err(format!("sync: {}", e)))
    }

    /// Apply this file's retention caps now: evict the events past the
    /// configured count, byte and age limits and, for a persistent file,
    /// compact its on-disk segments in the same step. A file with no cap
    /// configured is left untouched.
    ///
    /// Retention does not run on append, so a cap is not enforced until
    /// a sweep runs. That holds for a replicated channel too, which is
    /// swept only under disk pressure with the evict-oldest policy.
    /// Releases the GIL: compacting a persistent file is disk I/O.
    ///
    /// Raises `RedexError` when a persistent file's on-disk compaction
    /// fails; nothing is evicted in that case, so the cap is still
    /// unapplied.
    fn sweep_retention(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || inner.try_sweep_retention())
            .map_err(|e| RedexError::new_err(format!("sweep_retention: {}", e)))
    }

    /// Close the file. Outstanding tail iterators terminate on their
    /// next `__next__` call with `StopIteration`. On a file from
    /// `Redex.greedy_cache_for` this is a no-op: the cached file belongs
    /// to the greedy runtime and stays open.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        if self.cache_view {
            return Ok(());
        }
        py.detach(|| self.inner.close())
            .map_err(|e| RedexError::new_err(format!("close: {}", e)))
    }
}

struct RedexTailIterInner {
    stream: TokioMutex<
        Option<BoxStream<'static, std::result::Result<InnerRedexEvent, InnerRedexError>>>,
    >,
    shutdown: Notify,
    is_shutdown: AtomicBool,
}

/// Sync Python iterator over a live `RedexFile.tail()`.
///
/// Async equivalent: :class:`AsyncRedexTailIter` — PEP 525 async
/// iterator with the same yield shape.
#[pyclass(name = "RedexTailIter")]
pub struct PyRedexTailIter {
    inner: Arc<RedexTailIterInner>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyRedexTailIter {
    fn __iter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<PyRedexEvent> {
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        let outcome = py.detach(move || {
            runtime.block_on(async move {
                if inner.is_shutdown.load(Ordering::Acquire) {
                    return TailNext::End;
                }
                let mut guard = inner.stream.lock().await;
                let stream = match guard.as_mut() {
                    Some(s) => s,
                    None => return TailNext::End,
                };

                let shutdown_fut = inner.shutdown.notified();
                tokio::pin!(shutdown_fut);
                shutdown_fut.as_mut().enable();

                if inner.is_shutdown.load(Ordering::Acquire) {
                    *guard = None;
                    return TailNext::End;
                }

                let out = tokio::select! {
                    biased;
                    _ = shutdown_fut => {
                        *guard = None;
                        TailNext::End
                    }
                    msg = stream.next() => match msg {
                        Some(Ok(ev)) => TailNext::Event(ev),
                        Some(Err(InnerRedexError::Closed)) => {
                            *guard = None;
                            TailNext::End
                        }
                        Some(Err(e)) => {
                            *guard = None;
                            TailNext::Error(format!("{}", e))
                        }
                        None => {
                            *guard = None;
                            TailNext::End
                        }
                    }
                };
                // A `close()` that raced this read could not take the lock to
                // drop the stream; do it here, or a retained iterator keeps it.
                if inner.is_shutdown.load(Ordering::Acquire) {
                    *guard = None;
                }
                out
            })
        });
        match outcome {
            TailNext::Event(ev) => Ok(PyRedexEvent::from(ev)),
            TailNext::Error(msg) => Err(RedexError::new_err(format!("tail: {}", msg))),
            TailNext::End => Err(PyStopIteration::new_err(())),
        }
    }

    /// Terminate the iterator. Idempotent; subsequent `__next__`
    /// raises `StopIteration`.
    fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        release_idle_stream(&self.inner.stream);
    }
}

enum TailNext {
    Event(InnerRedexEvent),
    Error(String),
    End,
}

// =========================================================================
// AsyncRedexFile + AsyncRedexTailIter — T2-C2.
//
// PyRedex itself has no block_on'd I/O — every method is local /
// synchronous, so there's no AsyncRedex wrapper. PyRedexFile's only
// blocking surface is `tail()` (constructs a BoxStream inside a
// tokio runtime context); per-chunk pulls drive the BoxStream
// forward and that's where the async iterator shape pays off.
//
// AsyncRedexFile: constructor from sync PyRedexFile (cheap
// Arc::clone). Pass-through append / append_batch / read_range /
// len / sync / close stay sync. `tail` returns an awaitable
// resolving to AsyncRedexTailIter; `sweep_retention` returns an
// awaitable that runs the (possibly long) persistent compaction on
// tokio's blocking pool, off the event-loop thread.
// =========================================================================

/// Async sibling of [`PyRedexFile`]. Wraps the same `Arc<RedexFile>`
/// as the sync sibling; appends are visible across both. Pass-
/// through writes / reads stay sync (no awaiting needed on the
/// in-process write path); `tail` returns an awaitable yielding an
/// `AsyncRedexTailIter`, and `sweep_retention` returns an awaitable.
///
/// Sync equivalent: :class:`RedexFile`.
#[pyclass(name = "AsyncRedexFile", module = "_net")]
pub struct PyAsyncRedexFile {
    inner: Arc<InnerRedexFile>,
}

#[pymethods]
impl PyAsyncRedexFile {
    /// Build against an existing sync `RedexFile`. Cheap
    /// (`Arc::clone`); both shapes see the same retained-event
    /// index and live appends.
    #[new]
    fn new(file: &PyRedexFile) -> Self {
        Self {
            inner: file.inner.clone(),
        }
    }

    fn append(&self, payload: &[u8]) -> PyResult<u64> {
        self.inner
            .append(payload)
            .map_err(|e| RedexError::new_err(format!("append: {}", e)))
    }

    fn append_batch(&self, payloads: Vec<Vec<u8>>) -> PyResult<Option<u64>> {
        let bytes: Vec<Bytes> = payloads.into_iter().map(Bytes::from).collect();
        self.inner
            .append_batch(&bytes)
            .map_err(|e| RedexError::new_err(format!("append_batch: {}", e)))
    }

    fn read_range(&self, start: u64, end: u64) -> Vec<PyRedexEvent> {
        self.inner
            .read_range(start, end)
            .into_iter()
            .map(PyRedexEvent::from)
            .collect()
    }

    fn __len__(&self) -> usize {
        self.inner.len()
    }

    fn sync(&self, py: Python<'_>) -> PyResult<()> {
        // Without the GIL: this waits for the disk.
        py.detach(|| self.inner.sync())
            .map_err(|e| RedexError::new_err(format!("sync: {}", e)))
    }

    /// See `RedexFile.sweep_retention` for what one sweep does. Returns an
    /// awaitable: compacting a persistent file is disk I/O, so the sweep
    /// runs on tokio's blocking pool instead of the event-loop thread.
    /// The awaitable raises `RedexError` when the compaction failed.
    fn sweep_retention<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            tokio::task::spawn_blocking(move || inner.try_sweep_retention())
                .await
                .map_err(|e| RedexError::new_err(format!("sweep_retention join: {}", e)))?
                .map_err(|e| RedexError::new_err(format!("sweep_retention: {}", e)))?;
            // `Option<()>`, not `()`: a bare `()` resolves the awaitable
            // to an empty tuple, where `-> None` promises `None`.
            Ok(None::<()>)
        })
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.inner.close())
            .map_err(|e| RedexError::new_err(format!("close: {}", e)))
    }

    /// Open a live tail. Returns an awaitable resolving to an
    /// `AsyncRedexTailIter` that yields events with
    /// `seq >= from_seq` (default `0`) — backfills the retained
    /// range, then streams live appends. Stop with
    /// `iter.close()` / `await iter.aclose()`.
    #[pyo3(signature = (from_seq = 0))]
    fn tail<'py>(&self, py: Python<'py>, from_seq: u64) -> PyResult<Bound<'py, PyAny>> {
        let adapter = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let stream = adapter.tail(from_seq).boxed();
            Ok::<PyAsyncRedexTailIter, PyErr>(PyAsyncRedexTailIter {
                inner: Arc::new(RedexTailIterInner {
                    stream: TokioMutex::new(Some(stream)),
                    shutdown: Notify::new(),
                    is_shutdown: AtomicBool::new(false),
                }),
            })
        })
    }
}

/// Async sibling of [`PyRedexTailIter`]. PEP 525 async iterator —
/// ``async for ev in file.tail(seq):``. End-of-stream raises
/// `StopAsyncIteration`; transport errors raise `RedexError`.
///
/// Sync equivalent: :class:`RedexTailIter`.
#[pyclass(name = "AsyncRedexTailIter", module = "_net")]
pub struct PyAsyncRedexTailIter {
    inner: Arc<RedexTailIterInner>,
}

#[pymethods]
impl PyAsyncRedexTailIter {
    fn __aiter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            // P1: when the wrapper future is dropped (asyncio
            // task-cancel mid-await), trip shutdown so any sibling
            // pull on the same iterator exits cleanly. Disarmed on
            // normal resolution.
            struct AnextCancelGuard {
                inner: Arc<RedexTailIterInner>,
                armed: bool,
            }
            impl Drop for AnextCancelGuard {
                fn drop(&mut self) {
                    if self.armed {
                        self.inner.is_shutdown.store(true, Ordering::Release);
                        self.inner.shutdown.notify_waiters();
                    }
                }
            }
            let mut anext_guard = AnextCancelGuard {
                inner: inner.clone(),
                armed: true,
            };

            if inner.is_shutdown.load(Ordering::Acquire) {
                anext_guard.armed = false;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let mut guard = inner.stream.lock().await;
            let stream = match guard.as_mut() {
                Some(s) => s,
                None => {
                    anext_guard.armed = false;
                    return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
                }
            };

            let shutdown_fut = inner.shutdown.notified();
            tokio::pin!(shutdown_fut);
            shutdown_fut.as_mut().enable();

            if inner.is_shutdown.load(Ordering::Acquire) {
                *guard = None;
                anext_guard.armed = false;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }

            let outcome = tokio::select! {
                biased;
                _ = shutdown_fut => {
                    *guard = None;
                    TailNext::End
                }
                msg = stream.next() => match msg {
                    Some(Ok(ev)) => TailNext::Event(ev),
                    Some(Err(InnerRedexError::Closed)) => {
                        *guard = None;
                        TailNext::End
                    }
                    Some(Err(e)) => {
                        *guard = None;
                        TailNext::Error(format!("{}", e))
                    }
                    None => {
                        *guard = None;
                        TailNext::End
                    }
                }
            };
            // A `close()` that raced this read could not take the lock to
            // drop the stream; do it here, or a retained iterator keeps it.
            if inner.is_shutdown.load(Ordering::Acquire) {
                *guard = None;
            }
            drop(guard);
            anext_guard.armed = false;
            match outcome {
                TailNext::Event(ev) => Ok(PyRedexEvent::from(ev)),
                TailNext::Error(msg) => Err(RedexError::new_err(format!("tail: {}", msg))),
                TailNext::End => Err(pyo3::exceptions::PyStopAsyncIteration::new_err(())),
            }
        })
    }

    fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        release_idle_stream(&self.inner.stream);
    }

    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

// =========================================================================
// Tasks
// =========================================================================

/// A materialized task record.
#[pyclass(name = "Task", from_py_object)]
#[derive(Clone)]
pub struct PyTask {
    #[pyo3(get)]
    pub id: u64,
    #[pyo3(get)]
    pub title: String,
    #[pyo3(get)]
    pub status: String,
    #[pyo3(get)]
    pub created_ns: u64,
    #[pyo3(get)]
    pub updated_ns: u64,
}

impl From<InnerTask> for PyTask {
    fn from(t: InnerTask) -> Self {
        PyTask {
            id: t.id,
            title: t.title,
            status: task_status_str(t.status).into(),
            created_ns: t.created_ns,
            updated_ns: t.updated_ns,
        }
    }
}

#[pymethods]
impl PyTask {
    fn __repr__(&self) -> String {
        format!(
            "Task(id={}, title={:?}, status={:?}, created_ns={}, updated_ns={})",
            self.id, self.title, self.status, self.created_ns, self.updated_ns
        )
    }
}

/// Typed tasks adapter handle.
///
/// Async equivalent: :class:`AsyncTasksAdapter` — same inner
/// adapter; awaitable `wait_for_seq` / `wait_for_token` /
/// `watch_tasks` / `snapshot_and_watch_tasks`.
#[pyclass(name = "TasksAdapter", from_py_object)]
#[derive(Clone)]
pub struct PyTasksAdapter {
    inner: Arc<InnerTasksAdapter>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyTasksAdapter {
    /// Open the tasks adapter against a Redex manager.
    ///
    /// `persistent`: if `True`, the file writes to disk under the
    /// Redex's configured `persistent_dir` and replays from disk on
    /// reopen. Requires the Redex to have been constructed with
    /// `persistent_dir`; otherwise raises `RuntimeError`.
    #[staticmethod]
    #[pyo3(signature = (redex, origin_hash, persistent = false))]
    fn open(py: Python<'_>, redex: &PyRedex, origin_hash: u64, persistent: bool) -> PyResult<Self> {
        let runtime = make_runtime()?;
        let redex_inner = redex.inner.clone();
        let cfg = cfg_from_persistent(persistent);
        let runtime_for_block = runtime.clone();
        let inner = py
            .detach(move || {
                runtime_for_block.block_on(async move {
                    InnerTasksAdapter::open_with_config(&redex_inner, origin_hash, cfg).await
                })
            })
            .map_err(|e| CortexError::new_err(format!("TasksAdapter open failed: {}", e)))?;
        Ok(Self {
            inner: Arc::new(inner),
            runtime,
        })
    }

    /// Open from a snapshot captured via `snapshot()`. Skips replay
    /// of events `[0, last_seq]` on the underlying file.
    #[staticmethod]
    #[pyo3(signature = (redex, origin_hash, state_bytes, last_seq = None, persistent = false))]
    fn open_from_snapshot(
        py: Python<'_>,
        redex: &PyRedex,
        origin_hash: u64,
        state_bytes: &[u8],
        last_seq: Option<u64>,
        persistent: bool,
    ) -> PyResult<Self> {
        let runtime = make_runtime()?;
        let redex_inner = redex.inner.clone();
        let cfg = cfg_from_persistent(persistent);
        let bytes = state_bytes.to_vec();
        let runtime_for_block = runtime.clone();
        let inner = py
            .detach(move || {
                runtime_for_block.block_on(async move {
                    InnerTasksAdapter::open_from_snapshot_with_config(
                        &redex_inner,
                        origin_hash,
                        cfg,
                        &bytes,
                        last_seq,
                    )
                    .await
                })
            })
            .map_err(|e| {
                CortexError::new_err(format!("TasksAdapter open_from_snapshot failed: {}", e))
            })?;
        Ok(Self {
            inner: Arc::new(inner),
            runtime,
        })
    }

    /// Capture a state snapshot. Returns `(state_bytes, last_seq)`.
    /// Persist both together; restore via `open_from_snapshot`.
    fn snapshot(&self) -> PyResult<(Vec<u8>, Option<u64>)> {
        self.inner
            .snapshot()
            .map_err(|e| CortexError::new_err(format!("snapshot failed: {}", e)))
    }

    /// Create a new task. Returns the RedEX sequence.
    fn create(&self, id: u64, title: String, now_ns: u64) -> PyResult<u64> {
        self.inner
            .create(id, title, now_ns)
            .map_err(|e| CortexError::new_err(format!("create failed: {}", e)))
    }

    /// Rename an existing task. No-op at fold time if `id` is unknown.
    fn rename(&self, id: u64, new_title: String, now_ns: u64) -> PyResult<u64> {
        self.inner
            .rename(id, new_title, now_ns)
            .map_err(|e| CortexError::new_err(format!("rename failed: {}", e)))
    }

    /// Mark a task completed.
    fn complete(&self, id: u64, now_ns: u64) -> PyResult<u64> {
        self.inner
            .complete(id, now_ns)
            .map_err(|e| CortexError::new_err(format!("complete failed: {}", e)))
    }

    /// Delete a task.
    fn delete(&self, id: u64) -> PyResult<u64> {
        self.inner
            .delete(id)
            .map_err(|e| CortexError::new_err(format!("delete failed: {}", e)))
    }

    /// Block until every event up through `seq` has been folded.
    /// Releases the GIL for the duration of the wait. Raises
    /// `CortexError` if the fold task stopped before reaching `seq`
    /// (close, Stop-policy halt, retention-evicted tail lag).
    fn wait_for_seq(&self, py: Python<'_>, seq: u64) -> PyResult<()> {
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime
                .block_on(async move { inner.wait_for_seq(seq).await })
                .map_err(|folded| {
                    CortexError::new_err(format!(
                        "wait_for_seq: fold task stopped; folded_through={folded:?}"
                    ))
                })
        })
    }

    /// Hash of this adapter's channel: the ``channel_hash`` of every
    /// token it issues. A token for another channel is refused.
    fn channel_hash(&self) -> u64 {
        self.inner.channel_hash()
    }

    /// The ``WriteToken`` naming the write that returned ``seq`` on this
    /// adapter: its origin, its channel and ``seq``. Pass it to
    /// ``wait_for_token``.
    fn token(&self, seq: u64) -> PyWriteToken {
        PyWriteToken {
            inner: self.inner.token(seq),
        }
    }

    /// Read-your-writes wait. Blocks until this adapter's fold has
    /// applied through `token.seq`, or `deadline_ms` elapses.
    /// Raises `CortexError` on timeout, on a wrong-origin or
    /// wrong-channel token, or
    /// when the per-channel wait queue is saturated. GIL is released
    /// for the wait.
    ///
    /// `deadline_ms == 0` is a non-blocking poll: returns
    /// immediately with success when the watermark already covers
    /// `token.seq`, or a typed `CortexError` (timeout / wrong-origin
    /// / fold-stopped) otherwise. Mirrors the FFI / Node / Go
    /// `timeout_ms == 0` contract so all four bindings agree.
    #[pyo3(signature = (token, deadline_ms = 1000))]
    fn wait_for_token(
        &self,
        py: Python<'_>,
        token: &PyWriteToken,
        deadline_ms: u64,
    ) -> PyResult<()> {
        let inner = self.inner.clone();
        let inner_token = token.as_inner();
        if deadline_ms == 0 {
            return inner
                .poll_for_token(inner_token)
                .map_err(map_wait_for_token_err);
        }
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime.block_on(async move {
                inner
                    .wait_for_token(inner_token, std::time::Duration::from_millis(deadline_ms))
                    .await
            })
        })
        .map_err(map_wait_for_token_err)
    }

    /// Close the adapter. Idempotent.
    fn close(&self) -> PyResult<()> {
        self.inner
            .close()
            .map_err(|e| CortexError::new_err(format!("close failed: {}", e)))
    }

    /// True if the fold task is currently running.
    fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    /// Total task count (ignores filters).
    fn count(&self) -> u32 {
        self.inner.state().read().len() as u32
    }

    /// Snapshot query. All filter args are keyword-only.
    #[pyo3(signature = (
        *,
        status=None,
        title_contains=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn list_tasks(
        &self,
        status: Option<&str>,
        title_contains: Option<String>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<Vec<PyTask>> {
        let state_handle = self.inner.state();
        let state = state_handle.read();
        let mut q = state.query();
        if let Some(s) = status {
            q = q.where_status(parse_task_status(s)?);
        }
        if let Some(s) = title_contains {
            q = q.title_contains(s);
        }
        if let Some(ns) = created_after_ns {
            q = q.created_after(ns);
        }
        if let Some(ns) = created_before_ns {
            q = q.created_before(ns);
        }
        if let Some(ns) = updated_after_ns {
            q = q.updated_after(ns);
        }
        if let Some(ns) = updated_before_ns {
            q = q.updated_before(ns);
        }
        if let Some(o) = order_by {
            q = q.order_by(parse_tasks_order_by(o)?);
        }
        if let Some(l) = limit {
            q = q.limit(l as usize);
        }
        Ok(q.collect().into_iter().map(PyTask::from).collect())
    }

    /// Open a reactive watcher. Returns a Python iterator — use with
    /// `for tasks in adapter.watch_tasks(status='pending'):`. Cancel
    /// iteration early with `iter.close()`.
    #[pyo3(signature = (
        *,
        status=None,
        title_contains=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn watch_tasks(
        &self,
        py: Python<'_>,
        status: Option<&str>,
        title_contains: Option<String>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<PyTaskWatchIter> {
        let w = build_task_watcher(
            &self.inner,
            status,
            title_contains,
            created_after_ns,
            created_before_ns,
            updated_after_ns,
            updated_before_ns,
            order_by,
            limit,
        )?;
        // `stream()` requires an active tokio runtime (it spawns a
        // forwarding task); run via block_on to install the context.
        let runtime = self.runtime.clone();
        let stream: BoxStream<'static, Vec<InnerTask>> =
            py.detach(move || runtime.block_on(async move { w.stream().boxed() }));
        Ok(new_task_watch_iter(stream, self.runtime.clone()))
    }

    /// Atomic "paint what's here now, then react to changes" primitive.
    /// Returns `(snapshot, iter)` in one call; the iterator drops only
    /// leading emissions equal to `snapshot`, so a mutation racing
    /// construction is forwarded through instead of being silently
    /// dropped. Prefer this to `list_tasks` + `watch_tasks` called
    /// separately — those race each other.
    ///
    /// Python usage:
    ///
    /// ```python
    /// snap, it = adapter.snapshot_and_watch_tasks(status='pending')
    /// render(snap)
    /// for batch in it:
    ///     render(batch)
    /// ```
    #[pyo3(signature = (
        *,
        status=None,
        title_contains=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn snapshot_and_watch_tasks(
        &self,
        py: Python<'_>,
        status: Option<&str>,
        title_contains: Option<String>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<(Vec<PyTask>, PyTaskWatchIter)> {
        let w = build_task_watcher(
            &self.inner,
            status,
            title_contains,
            created_after_ns,
            created_before_ns,
            updated_after_ns,
            updated_before_ns,
            order_by,
            limit,
        )?;
        let adapter = self.inner.clone();
        let runtime = self.runtime.clone();
        let (snapshot, stream) =
            py.detach(move || runtime.block_on(async move { adapter.snapshot_and_watch(w) }));
        Ok((
            snapshot.into_iter().map(PyTask::from).collect(),
            new_task_watch_iter(stream, self.runtime.clone()),
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn build_task_watcher(
    adapter: &InnerTasksAdapter,
    status: Option<&str>,
    title_contains: Option<String>,
    created_after_ns: Option<u64>,
    created_before_ns: Option<u64>,
    updated_after_ns: Option<u64>,
    updated_before_ns: Option<u64>,
    order_by: Option<&str>,
    limit: Option<u32>,
) -> PyResult<::net::adapter::net::cortex::tasks::TasksWatcher> {
    let mut w = adapter.watch();
    if let Some(s) = status {
        w = w.where_status(parse_task_status(s)?);
    }
    if let Some(s) = title_contains {
        w = w.title_contains(s);
    }
    if let Some(ns) = created_after_ns {
        w = w.created_after(ns);
    }
    if let Some(ns) = created_before_ns {
        w = w.created_before(ns);
    }
    if let Some(ns) = updated_after_ns {
        w = w.updated_after(ns);
    }
    if let Some(ns) = updated_before_ns {
        w = w.updated_before(ns);
    }
    if let Some(o) = order_by {
        w = w.order_by(parse_tasks_order_by(o)?);
    }
    if let Some(l) = limit {
        w = w.limit(l as usize);
    }
    Ok(w)
}

fn new_task_watch_iter(
    stream: BoxStream<'static, Vec<InnerTask>>,
    runtime: Arc<GuardedRuntime>,
) -> PyTaskWatchIter {
    PyTaskWatchIter {
        inner: Arc::new(TaskWatchIterInner {
            stream: TokioMutex::new(Some(stream)),
            shutdown: Notify::new(),
            is_shutdown: AtomicBool::new(false),
        }),
        runtime,
    }
}

struct TaskWatchIterInner {
    stream: TokioMutex<Option<BoxStream<'static, Vec<InnerTask>>>>,
    shutdown: Notify,
    is_shutdown: AtomicBool,
}

/// Sync Python iterator over a live task filter. `__next__` blocks
/// on the underlying stream and raises `StopIteration` when the
/// iterator is closed or the stream ends.
///
/// Async equivalent: :class:`AsyncTaskWatchIter` — PEP 525 async
/// iterator with the same yield shape.
#[pyclass(name = "TaskWatchIter")]
pub struct PyTaskWatchIter {
    inner: Arc<TaskWatchIterInner>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyTaskWatchIter {
    fn __iter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Vec<PyTask>> {
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        let result = py.detach(move || {
            runtime.block_on(async move {
                if inner.is_shutdown.load(Ordering::Acquire) {
                    return None;
                }
                let mut guard = inner.stream.lock().await;
                let stream = guard.as_mut()?;

                let shutdown_fut = inner.shutdown.notified();
                tokio::pin!(shutdown_fut);
                shutdown_fut.as_mut().enable();

                if inner.is_shutdown.load(Ordering::Acquire) {
                    *guard = None;
                    return None;
                }

                let out = tokio::select! {
                    biased;
                    _ = shutdown_fut => {
                        *guard = None;
                        None
                    }
                    msg = stream.next() => match msg {
                        Some(items) => Some(items),
                        None => {
                            *guard = None;
                            None
                        }
                    }
                };
                // A `close()` that raced this read could not take the lock to
                // drop the stream; do it here, or a retained iterator keeps it.
                if inner.is_shutdown.load(Ordering::Acquire) {
                    *guard = None;
                }
                out
            })
        });
        match result {
            Some(items) => Ok(items.into_iter().map(PyTask::from).collect()),
            None => Err(PyStopIteration::new_err(())),
        }
    }

    /// Terminate the iterator. Subsequent `__next__` raises
    /// `StopIteration`. Idempotent.
    fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        release_idle_stream(&self.inner.stream);
    }
}

/// Drop a watch iterator's stored stream on `close()` when no read holds it
/// (TVIEW-02). `close()` only flagged and notified: a pending read clears the
/// stream itself when woken, but an idle iterator kept it, and with it the
/// core watch's receiver, its worker and its materialized results, which went
/// on filtering and queueing until the object was destroyed. A read in flight
/// holds the lock, sees the flag and clears the stream itself.
fn release_idle_stream<T>(stream: &TokioMutex<Option<T>>) {
    if let Ok(mut held) = stream.try_lock() {
        *held = None;
    }
}

// =========================================================================
// Memories
// =========================================================================

/// A materialized memory record.
#[pyclass(name = "Memory", from_py_object)]
#[derive(Clone)]
pub struct PyMemory {
    #[pyo3(get)]
    pub id: u64,
    #[pyo3(get)]
    pub content: String,
    #[pyo3(get)]
    pub tags: Vec<String>,
    #[pyo3(get)]
    pub source: String,
    #[pyo3(get)]
    pub created_ns: u64,
    #[pyo3(get)]
    pub updated_ns: u64,
    #[pyo3(get)]
    pub pinned: bool,
}

impl From<InnerMemory> for PyMemory {
    fn from(m: InnerMemory) -> Self {
        PyMemory {
            id: m.id,
            content: m.content,
            tags: m.tags,
            source: m.source,
            created_ns: m.created_ns,
            updated_ns: m.updated_ns,
            pinned: m.pinned,
        }
    }
}

impl From<std::sync::Arc<InnerMemory>> for PyMemory {
    fn from(m: std::sync::Arc<InnerMemory>) -> Self {
        // Per perf #96: post-Arc-query refactor, the watcher /
        // list paths hand back `Vec<Arc<InnerMemory>>`. The
        // Python FFI surface needs owned `String` / `Vec` bytes,
        // so try to unwrap the Arc (zero-cost when refcount is
        // 1 — the common case after a query finishes and we own
        // the only handle) and fall back to a deep clone
        // otherwise. Net per-result cost at the FFI boundary is
        // at most one `InnerMemory` clone — same as pre-fix.
        let owned = std::sync::Arc::try_unwrap(m).unwrap_or_else(|arc| (*arc).clone());
        owned.into()
    }
}

#[pymethods]
impl PyMemory {
    fn __repr__(&self) -> String {
        format!(
            "Memory(id={}, content={:?}, tags={:?}, source={:?}, pinned={}, created_ns={}, updated_ns={})",
            self.id,
            self.content,
            self.tags,
            self.source,
            self.pinned,
            self.created_ns,
            self.updated_ns
        )
    }
}

/// Typed memories adapter handle.
///
/// Async equivalent: :class:`AsyncMemoriesAdapter` — same inner
/// adapter; awaitable `wait_for_seq` / `wait_for_token` /
/// `watch_memories` / `snapshot_and_watch_memories`.
#[pyclass(name = "MemoriesAdapter", from_py_object)]
#[derive(Clone)]
pub struct PyMemoriesAdapter {
    inner: Arc<InnerMemoriesAdapter>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyMemoriesAdapter {
    /// Open the memories adapter against a Redex manager. See
    /// `TasksAdapter.open` for `persistent` semantics.
    #[staticmethod]
    #[pyo3(signature = (redex, origin_hash, persistent = false))]
    fn open(py: Python<'_>, redex: &PyRedex, origin_hash: u64, persistent: bool) -> PyResult<Self> {
        let runtime = make_runtime()?;
        let redex_inner = redex.inner.clone();
        let cfg = cfg_from_persistent(persistent);
        let runtime_for_block = runtime.clone();
        let inner = py
            .detach(move || {
                runtime_for_block.block_on(async move {
                    InnerMemoriesAdapter::open_with_config(&redex_inner, origin_hash, cfg).await
                })
            })
            .map_err(|e| CortexError::new_err(format!("MemoriesAdapter open failed: {}", e)))?;
        Ok(Self {
            inner: Arc::new(inner),
            runtime,
        })
    }

    /// Open from a snapshot captured via `snapshot()`.
    #[staticmethod]
    #[pyo3(signature = (redex, origin_hash, state_bytes, last_seq = None, persistent = false))]
    fn open_from_snapshot(
        py: Python<'_>,
        redex: &PyRedex,
        origin_hash: u64,
        state_bytes: &[u8],
        last_seq: Option<u64>,
        persistent: bool,
    ) -> PyResult<Self> {
        let runtime = make_runtime()?;
        let redex_inner = redex.inner.clone();
        let cfg = cfg_from_persistent(persistent);
        let bytes = state_bytes.to_vec();
        let runtime_for_block = runtime.clone();
        let inner = py
            .detach(move || {
                runtime_for_block.block_on(async move {
                    InnerMemoriesAdapter::open_from_snapshot_with_config(
                        &redex_inner,
                        origin_hash,
                        cfg,
                        &bytes,
                        last_seq,
                    )
                    .await
                })
            })
            .map_err(|e| {
                CortexError::new_err(format!("MemoriesAdapter open_from_snapshot failed: {}", e))
            })?;
        Ok(Self {
            inner: Arc::new(inner),
            runtime,
        })
    }

    /// Capture a state snapshot for restore via `open_from_snapshot`.
    fn snapshot(&self) -> PyResult<(Vec<u8>, Option<u64>)> {
        self.inner
            .snapshot()
            .map_err(|e| CortexError::new_err(format!("snapshot failed: {}", e)))
    }

    #[pyo3(signature = (id, content, tags, source, now_ns))]
    fn store(
        &self,
        id: u64,
        content: String,
        tags: Vec<String>,
        source: String,
        now_ns: u64,
    ) -> PyResult<u64> {
        self.inner
            .store(id, content, tags, source, now_ns)
            .map_err(|e| CortexError::new_err(format!("store failed: {}", e)))
    }

    fn retag(&self, id: u64, tags: Vec<String>, now_ns: u64) -> PyResult<u64> {
        self.inner
            .retag(id, tags, now_ns)
            .map_err(|e| CortexError::new_err(format!("retag failed: {}", e)))
    }

    fn pin(&self, id: u64, now_ns: u64) -> PyResult<u64> {
        self.inner
            .pin(id, now_ns)
            .map_err(|e| CortexError::new_err(format!("pin failed: {}", e)))
    }

    fn unpin(&self, id: u64, now_ns: u64) -> PyResult<u64> {
        self.inner
            .unpin(id, now_ns)
            .map_err(|e| CortexError::new_err(format!("unpin failed: {}", e)))
    }

    fn delete(&self, id: u64) -> PyResult<u64> {
        self.inner
            .delete(id)
            .map_err(|e| CortexError::new_err(format!("delete failed: {}", e)))
    }

    fn wait_for_seq(&self, py: Python<'_>, seq: u64) -> PyResult<()> {
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime
                .block_on(async move { inner.wait_for_seq(seq).await })
                .map_err(|folded| {
                    CortexError::new_err(format!(
                        "wait_for_seq: fold task stopped; folded_through={folded:?}"
                    ))
                })
        })
    }

    /// Hash of this adapter's channel: the ``channel_hash`` of every
    /// token it issues. A token for another channel is refused.
    fn channel_hash(&self) -> u64 {
        self.inner.channel_hash()
    }

    /// The ``WriteToken`` naming the write that returned ``seq`` on this
    /// adapter: its origin, its channel and ``seq``. Pass it to
    /// ``wait_for_token``.
    fn token(&self, seq: u64) -> PyWriteToken {
        PyWriteToken {
            inner: self.inner.token(seq),
        }
    }

    /// Read-your-writes wait. Mirrors `TasksAdapter.wait_for_token`
    /// — raises `CortexError` on timeout, wrong-origin, wrong-channel, or queue-
    /// full saturation. `deadline_ms == 0` is a non-blocking poll
    /// (same contract as the FFI / Node / Go bindings).
    #[pyo3(signature = (token, deadline_ms = 1000))]
    fn wait_for_token(
        &self,
        py: Python<'_>,
        token: &PyWriteToken,
        deadline_ms: u64,
    ) -> PyResult<()> {
        let inner = self.inner.clone();
        let inner_token = token.as_inner();
        if deadline_ms == 0 {
            return inner
                .poll_for_token(inner_token)
                .map_err(map_wait_for_token_err);
        }
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime.block_on(async move {
                inner
                    .wait_for_token(inner_token, std::time::Duration::from_millis(deadline_ms))
                    .await
            })
        })
        .map_err(map_wait_for_token_err)
    }

    fn close(&self) -> PyResult<()> {
        self.inner
            .close()
            .map_err(|e| CortexError::new_err(format!("close failed: {}", e)))
    }

    fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    fn count(&self) -> u32 {
        self.inner.state().read().len() as u32
    }

    #[pyo3(signature = (
        *,
        source=None,
        content_contains=None,
        tag=None,
        any_tag=None,
        all_tags=None,
        pinned=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn list_memories(
        &self,
        source: Option<String>,
        content_contains: Option<String>,
        tag: Option<String>,
        any_tag: Option<Vec<String>>,
        all_tags: Option<Vec<String>>,
        pinned: Option<bool>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<Vec<PyMemory>> {
        let state_handle = self.inner.state();
        let state = state_handle.read();
        let mut q = state.query();
        if let Some(s) = source {
            q = q.where_source(s);
        }
        if let Some(s) = content_contains {
            q = q.content_contains(s);
        }
        if let Some(t) = tag {
            q = q.where_tag(t);
        }
        if let Some(tags) = any_tag {
            q = q.where_any_tag(tags);
        }
        if let Some(tags) = all_tags {
            q = q.where_all_tags(tags);
        }
        if let Some(p) = pinned {
            q = q.where_pinned(p);
        }
        if let Some(ns) = created_after_ns {
            q = q.created_after(ns);
        }
        if let Some(ns) = created_before_ns {
            q = q.created_before(ns);
        }
        if let Some(ns) = updated_after_ns {
            q = q.updated_after(ns);
        }
        if let Some(ns) = updated_before_ns {
            q = q.updated_before(ns);
        }
        if let Some(o) = order_by {
            q = q.order_by(parse_memories_order_by(o)?);
        }
        if let Some(l) = limit {
            q = q.limit(l as usize);
        }
        Ok(q.collect().into_iter().map(PyMemory::from).collect())
    }

    #[pyo3(signature = (
        *,
        source=None,
        content_contains=None,
        tag=None,
        any_tag=None,
        all_tags=None,
        pinned=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn watch_memories(
        &self,
        py: Python<'_>,
        source: Option<String>,
        content_contains: Option<String>,
        tag: Option<String>,
        any_tag: Option<Vec<String>>,
        all_tags: Option<Vec<String>>,
        pinned: Option<bool>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<PyMemoryWatchIter> {
        let w = build_memory_watcher(
            &self.inner,
            source,
            content_contains,
            tag,
            any_tag,
            all_tags,
            pinned,
            created_after_ns,
            created_before_ns,
            updated_after_ns,
            updated_before_ns,
            order_by,
            limit,
        )?;
        let runtime = self.runtime.clone();
        let stream: BoxStream<'static, Vec<std::sync::Arc<InnerMemory>>> =
            py.detach(move || runtime.block_on(async move { w.stream().boxed() }));
        Ok(new_memory_watch_iter(stream, self.runtime.clone()))
    }

    /// Atomic snapshot + watch. Mirrors
    /// `TasksAdapter.snapshot_and_watch_tasks`.
    #[pyo3(signature = (
        *,
        source=None,
        content_contains=None,
        tag=None,
        any_tag=None,
        all_tags=None,
        pinned=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn snapshot_and_watch_memories(
        &self,
        py: Python<'_>,
        source: Option<String>,
        content_contains: Option<String>,
        tag: Option<String>,
        any_tag: Option<Vec<String>>,
        all_tags: Option<Vec<String>>,
        pinned: Option<bool>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<(Vec<PyMemory>, PyMemoryWatchIter)> {
        let w = build_memory_watcher(
            &self.inner,
            source,
            content_contains,
            tag,
            any_tag,
            all_tags,
            pinned,
            created_after_ns,
            created_before_ns,
            updated_after_ns,
            updated_before_ns,
            order_by,
            limit,
        )?;
        let adapter = self.inner.clone();
        let runtime = self.runtime.clone();
        let (snapshot, stream) =
            py.detach(move || runtime.block_on(async move { adapter.snapshot_and_watch(w) }));
        Ok((
            snapshot.into_iter().map(PyMemory::from).collect(),
            new_memory_watch_iter(stream, self.runtime.clone()),
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn build_memory_watcher(
    adapter: &InnerMemoriesAdapter,
    source: Option<String>,
    content_contains: Option<String>,
    tag: Option<String>,
    any_tag: Option<Vec<String>>,
    all_tags: Option<Vec<String>>,
    pinned: Option<bool>,
    created_after_ns: Option<u64>,
    created_before_ns: Option<u64>,
    updated_after_ns: Option<u64>,
    updated_before_ns: Option<u64>,
    order_by: Option<&str>,
    limit: Option<u32>,
) -> PyResult<::net::adapter::net::cortex::memories::MemoriesWatcher> {
    let mut w = adapter.watch();
    if let Some(s) = source {
        w = w.where_source(s);
    }
    if let Some(s) = content_contains {
        w = w.content_contains(s);
    }
    if let Some(t) = tag {
        w = w.where_tag(t);
    }
    if let Some(tags) = any_tag {
        w = w.where_any_tag(tags);
    }
    if let Some(tags) = all_tags {
        w = w.where_all_tags(tags);
    }
    if let Some(p) = pinned {
        w = w.where_pinned(p);
    }
    if let Some(ns) = created_after_ns {
        w = w.created_after(ns);
    }
    if let Some(ns) = created_before_ns {
        w = w.created_before(ns);
    }
    if let Some(ns) = updated_after_ns {
        w = w.updated_after(ns);
    }
    if let Some(ns) = updated_before_ns {
        w = w.updated_before(ns);
    }
    if let Some(o) = order_by {
        w = w.order_by(parse_memories_order_by(o)?);
    }
    if let Some(l) = limit {
        w = w.limit(l as usize);
    }
    Ok(w)
}

fn new_memory_watch_iter(
    stream: BoxStream<'static, Vec<std::sync::Arc<InnerMemory>>>,
    runtime: Arc<GuardedRuntime>,
) -> PyMemoryWatchIter {
    PyMemoryWatchIter {
        inner: Arc::new(MemoryWatchIterInner {
            stream: TokioMutex::new(Some(stream)),
            shutdown: Notify::new(),
            is_shutdown: AtomicBool::new(false),
        }),
        runtime,
    }
}

struct MemoryWatchIterInner {
    stream: TokioMutex<Option<BoxStream<'static, Vec<std::sync::Arc<InnerMemory>>>>>,
    shutdown: Notify,
    is_shutdown: AtomicBool,
}

/// Sync Python iterator over a live memory filter.
///
/// Async equivalent: :class:`AsyncMemoryWatchIter` — PEP 525 async
/// iterator with the same yield shape.
#[pyclass(name = "MemoryWatchIter")]
pub struct PyMemoryWatchIter {
    inner: Arc<MemoryWatchIterInner>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyMemoryWatchIter {
    fn __iter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Vec<PyMemory>> {
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        let result = py.detach(move || {
            runtime.block_on(async move {
                if inner.is_shutdown.load(Ordering::Acquire) {
                    return None;
                }
                let mut guard = inner.stream.lock().await;
                let stream = guard.as_mut()?;

                let shutdown_fut = inner.shutdown.notified();
                tokio::pin!(shutdown_fut);
                shutdown_fut.as_mut().enable();

                if inner.is_shutdown.load(Ordering::Acquire) {
                    *guard = None;
                    return None;
                }

                let out = tokio::select! {
                    biased;
                    _ = shutdown_fut => {
                        *guard = None;
                        None
                    }
                    msg = stream.next() => match msg {
                        Some(items) => Some(items),
                        None => {
                            *guard = None;
                            None
                        }
                    }
                };
                // A `close()` that raced this read could not take the lock to
                // drop the stream; do it here, or a retained iterator keeps it.
                if inner.is_shutdown.load(Ordering::Acquire) {
                    *guard = None;
                }
                out
            })
        });
        match result {
            Some(items) => Ok(items.into_iter().map(PyMemory::from).collect()),
            None => Err(PyStopIteration::new_err(())),
        }
    }

    fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        release_idle_stream(&self.inner.stream);
    }
}

// =========================================================================
// NetDB — unified query façade over tasks + memories
// =========================================================================

use ::net::adapter::net::netdb::NetDbSnapshot as InnerNetDbSnapshot;

/// Unified NetDB handle bundling `TasksAdapter` + `MemoriesAdapter`.
///
/// Construct via [`PyNetDb::open`] / [`PyNetDb::open_from_snapshot`].
/// Access per-model adapters via the `tasks` / `memories` properties.
///
/// For raw event / stream access, drop down to the underlying
/// adapters (or RedEX directly).
#[pyclass(name = "NetDb")]
pub struct PyNetDb {
    tasks: Option<PyTasksAdapter>,
    memories: Option<PyMemoriesAdapter>,
}

#[pymethods]
impl PyNetDb {
    /// Open a NetDB with the requested models. Each enabled model
    /// spawns its own CortEX fold task on its own tokio runtime.
    #[staticmethod]
    #[pyo3(signature = (
        *,
        origin_hash,
        persistent_dir = None,
        persistent = false,
        with_tasks = false,
        with_memories = false,
    ))]
    fn open(
        py: Python<'_>,
        origin_hash: u64,
        persistent_dir: Option<String>,
        persistent: bool,
        with_tasks: bool,
        with_memories: bool,
    ) -> PyResult<Self> {
        let redex = PyRedex::new(persistent_dir.clone());

        let tasks = if with_tasks {
            Some(PyTasksAdapter::open(py, &redex, origin_hash, persistent)?)
        } else {
            None
        };
        let memories = if with_memories {
            Some(PyMemoriesAdapter::open(
                py,
                &redex,
                origin_hash,
                persistent,
            )?)
        } else {
            None
        };

        Ok(Self { tasks, memories })
    }

    /// Open a NetDB and restore each enabled model's state from the
    /// bundle. Models whose bundle entry is `None` are opened from
    /// scratch (equivalent to `open` for that model).
    #[staticmethod]
    #[pyo3(signature = (
        bundle,
        *,
        origin_hash,
        persistent_dir = None,
        persistent = false,
        with_tasks = false,
        with_memories = false,
    ))]
    fn open_from_snapshot(
        py: Python<'_>,
        bundle: &[u8],
        origin_hash: u64,
        persistent_dir: Option<String>,
        persistent: bool,
        with_tasks: bool,
        with_memories: bool,
    ) -> PyResult<Self> {
        let snapshot = InnerNetDbSnapshot::decode(bundle)
            .map_err(|e| NetDbError::new_err(format!("decode bundle: {}", e)))?;

        let redex = PyRedex::new(persistent_dir.clone());

        let tasks = if with_tasks {
            match snapshot.tasks {
                Some((bytes, last_seq)) => Some(PyTasksAdapter::open_from_snapshot(
                    py,
                    &redex,
                    origin_hash,
                    &bytes,
                    last_seq,
                    persistent,
                )?),
                None => Some(PyTasksAdapter::open(py, &redex, origin_hash, persistent)?),
            }
        } else {
            None
        };

        let memories = if with_memories {
            match snapshot.memories {
                Some((bytes, last_seq)) => Some(PyMemoriesAdapter::open_from_snapshot(
                    py,
                    &redex,
                    origin_hash,
                    &bytes,
                    last_seq,
                    persistent,
                )?),
                None => Some(PyMemoriesAdapter::open(
                    py,
                    &redex,
                    origin_hash,
                    persistent,
                )?),
            }
        } else {
            None
        };

        Ok(Self { tasks, memories })
    }

    /// The tasks adapter, or `None` if tasks weren't enabled.
    #[getter]
    fn tasks(&self) -> Option<PyTasksAdapter> {
        self.tasks.clone()
    }

    /// The memories adapter, or `None` if memories weren't enabled.
    #[getter]
    fn memories(&self) -> Option<PyMemoriesAdapter> {
        self.memories.clone()
    }

    /// Snapshot every enabled model into one opaque postcard blob.
    /// Persist the returned bytes; restore via `open_from_snapshot`.
    fn snapshot(&self) -> PyResult<Vec<u8>> {
        let tasks = match &self.tasks {
            Some(t) => Some(
                t.inner
                    .snapshot()
                    .map_err(|e| CortexError::new_err(format!("snapshot tasks: {}", e)))?,
            ),
            None => None,
        };
        let memories = match &self.memories {
            Some(m) => Some(
                m.inner
                    .snapshot()
                    .map_err(|e| CortexError::new_err(format!("snapshot memories: {}", e)))?,
            ),
            None => None,
        };
        let snap = InnerNetDbSnapshot { tasks, memories };
        snap.encode()
            .map_err(|e| NetDbError::new_err(format!("encode bundle: {}", e)))
    }

    /// Close every enabled adapter. Idempotent.
    fn close(&self) -> PyResult<()> {
        if let Some(t) = &self.tasks {
            t.close()?;
        }
        if let Some(m) = &self.memories {
            m.close()?;
        }
        Ok(())
    }

    fn __repr__(&self) -> String {
        format!(
            "NetDb(tasks={}, memories={})",
            self.tasks.is_some(),
            self.memories.is_some()
        )
    }
}

// =========================================================================
// AsyncMemoriesAdapter + AsyncMemoryWatchIter — T2-C3.
//
// Async sibling of `PyMemoriesAdapter`. Shares the same
// `Arc<InnerMemoriesAdapter>` as the sync sibling, so writes via
// either are visible to the other.
//
// Awaitable methods (run on the pyo3-async-runtimes bridge runtime):
//   wait_for_seq, wait_for_token, watch_memories,
//   snapshot_and_watch_memories.
//
// The store/retag/pin/unpin/delete writes are synchronous on the
// inner adapter (they enqueue into the fold task without awaiting),
// so they keep their sync shape on the async wrapper too. Same for
// `list_memories` (in-memory query), `snapshot`, `count`, `close`,
// `is_running`.
// =========================================================================

/// Async sibling of [`PyMemoriesAdapter`]. Construct from a sync
/// [`PyMemoriesAdapter`]; the underlying `MemoriesAdapter` is
/// shared.
///
/// Sync equivalent: :class:`MemoriesAdapter`.
#[pyclass(name = "AsyncMemoriesAdapter", module = "_net", from_py_object)]
#[derive(Clone)]
pub struct PyAsyncMemoriesAdapter {
    inner: Arc<InnerMemoriesAdapter>,
}

#[pymethods]
impl PyAsyncMemoriesAdapter {
    /// Build against an existing sync `MemoriesAdapter`. Cheap
    /// (`Arc::clone`). The two wrappers share the same inner
    /// adapter / fold task; writes are visible across both.
    #[new]
    fn new(memories: &PyMemoriesAdapter) -> Self {
        Self {
            inner: memories.inner.clone(),
        }
    }

    /// Capture a state snapshot for restore via
    /// `MemoriesAdapter.open_from_snapshot`. Sync — captures from
    /// the in-memory state, no awaiting.
    fn snapshot(&self) -> PyResult<(Vec<u8>, Option<u64>)> {
        self.inner
            .snapshot()
            .map_err(|e| CortexError::new_err(format!("snapshot failed: {}", e)))
    }

    #[pyo3(signature = (id, content, tags, source, now_ns))]
    fn store(
        &self,
        id: u64,
        content: String,
        tags: Vec<String>,
        source: String,
        now_ns: u64,
    ) -> PyResult<u64> {
        self.inner
            .store(id, content, tags, source, now_ns)
            .map_err(|e| CortexError::new_err(format!("store failed: {}", e)))
    }

    fn retag(&self, id: u64, tags: Vec<String>, now_ns: u64) -> PyResult<u64> {
        self.inner
            .retag(id, tags, now_ns)
            .map_err(|e| CortexError::new_err(format!("retag failed: {}", e)))
    }

    fn pin(&self, id: u64, now_ns: u64) -> PyResult<u64> {
        self.inner
            .pin(id, now_ns)
            .map_err(|e| CortexError::new_err(format!("pin failed: {}", e)))
    }

    fn unpin(&self, id: u64, now_ns: u64) -> PyResult<u64> {
        self.inner
            .unpin(id, now_ns)
            .map_err(|e| CortexError::new_err(format!("unpin failed: {}", e)))
    }

    fn delete(&self, id: u64) -> PyResult<u64> {
        self.inner
            .delete(id)
            .map_err(|e| CortexError::new_err(format!("delete failed: {}", e)))
    }

    /// Await the fold task to consume up to `seq`. Returns an
    /// awaitable resolving to ``None`` on success.
    fn wait_for_seq<'py>(&self, py: Python<'py>, seq: u64) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.wait_for_seq(seq).await.map_err(|folded| {
                CortexError::new_err(format!(
                    "wait_for_seq: fold task stopped; folded_through={folded:?}"
                ))
            })?;
            Ok::<(), PyErr>(())
        })
    }

    /// Hash of this adapter's channel: the ``channel_hash`` of every
    /// token it issues. A token for another channel is refused.
    fn channel_hash(&self) -> u64 {
        self.inner.channel_hash()
    }

    /// The ``WriteToken`` naming the write that returned ``seq`` on this
    /// adapter: its origin, its channel and ``seq``. Pass it to
    /// ``wait_for_token``.
    fn token(&self, seq: u64) -> PyWriteToken {
        PyWriteToken {
            inner: self.inner.token(seq),
        }
    }

    /// Read-your-writes wait. `deadline_ms == 0` is a non-blocking
    /// poll (raises immediately if the token isn't ready).
    #[pyo3(signature = (token, deadline_ms = 1000))]
    fn wait_for_token<'py>(
        &self,
        py: Python<'py>,
        token: &PyWriteToken,
        deadline_ms: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let inner_token = token.as_inner();
        if deadline_ms == 0 {
            // Non-blocking poll — still return an awaitable for shape
            // symmetry; resolves immediately.
            let result = inner.poll_for_token(inner_token);
            return pyo3_async_runtimes::tokio::future_into_py(py, async move {
                result.map_err(map_wait_for_token_err)
            });
        }
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner
                .wait_for_token(inner_token, std::time::Duration::from_millis(deadline_ms))
                .await
                .map_err(map_wait_for_token_err)
        })
    }

    fn close(&self) -> PyResult<()> {
        self.inner
            .close()
            .map_err(|e| CortexError::new_err(format!("close failed: {}", e)))
    }

    fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    fn count(&self) -> u32 {
        self.inner.state().read().len() as u32
    }

    /// In-memory query over the fold's current state. Sync — no
    /// awaiting needed.
    #[pyo3(signature = (
        *,
        source=None,
        content_contains=None,
        tag=None,
        any_tag=None,
        all_tags=None,
        pinned=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn list_memories(
        &self,
        source: Option<String>,
        content_contains: Option<String>,
        tag: Option<String>,
        any_tag: Option<Vec<String>>,
        all_tags: Option<Vec<String>>,
        pinned: Option<bool>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<Vec<PyMemory>> {
        let state_handle = self.inner.state();
        let state = state_handle.read();
        let mut q = state.query();
        if let Some(s) = source {
            q = q.where_source(s);
        }
        if let Some(s) = content_contains {
            q = q.content_contains(s);
        }
        if let Some(t) = tag {
            q = q.where_tag(t);
        }
        if let Some(tags) = any_tag {
            q = q.where_any_tag(tags);
        }
        if let Some(tags) = all_tags {
            q = q.where_all_tags(tags);
        }
        if let Some(p) = pinned {
            q = q.where_pinned(p);
        }
        if let Some(ns) = created_after_ns {
            q = q.created_after(ns);
        }
        if let Some(ns) = created_before_ns {
            q = q.created_before(ns);
        }
        if let Some(ns) = updated_after_ns {
            q = q.updated_after(ns);
        }
        if let Some(ns) = updated_before_ns {
            q = q.updated_before(ns);
        }
        if let Some(o) = order_by {
            q = q.order_by(parse_memories_order_by(o)?);
        }
        if let Some(l) = limit {
            q = q.limit(l as usize);
        }
        Ok(q.collect().into_iter().map(PyMemory::from).collect())
    }

    /// Returns an awaitable resolving to an `AsyncMemoryWatchIter`
    /// over the live fold stream. Use ``async for`` on the
    /// returned iterator.
    #[pyo3(signature = (
        *,
        source=None,
        content_contains=None,
        tag=None,
        any_tag=None,
        all_tags=None,
        pinned=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn watch_memories<'py>(
        &self,
        py: Python<'py>,
        source: Option<String>,
        content_contains: Option<String>,
        tag: Option<String>,
        any_tag: Option<Vec<String>>,
        all_tags: Option<Vec<String>>,
        pinned: Option<bool>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let w = build_memory_watcher(
            &self.inner,
            source,
            content_contains,
            tag,
            any_tag,
            all_tags,
            pinned,
            created_after_ns,
            created_before_ns,
            updated_after_ns,
            updated_before_ns,
            order_by,
            limit,
        )?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let stream: BoxStream<'static, Vec<std::sync::Arc<InnerMemory>>> = w.stream().boxed();
            Ok::<PyAsyncMemoryWatchIter, PyErr>(new_async_memory_watch_iter(stream))
        })
    }

    /// Atomic snapshot + watch. Returns an awaitable resolving to
    /// ``(snapshot_list, AsyncMemoryWatchIter)``.
    #[pyo3(signature = (
        *,
        source=None,
        content_contains=None,
        tag=None,
        any_tag=None,
        all_tags=None,
        pinned=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn snapshot_and_watch_memories<'py>(
        &self,
        py: Python<'py>,
        source: Option<String>,
        content_contains: Option<String>,
        tag: Option<String>,
        any_tag: Option<Vec<String>>,
        all_tags: Option<Vec<String>>,
        pinned: Option<bool>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let w = build_memory_watcher(
            &self.inner,
            source,
            content_contains,
            tag,
            any_tag,
            all_tags,
            pinned,
            created_after_ns,
            created_before_ns,
            updated_after_ns,
            updated_before_ns,
            order_by,
            limit,
        )?;
        let adapter = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (snapshot, stream) = adapter.snapshot_and_watch(w);
            let snap_py: Vec<PyMemory> = snapshot.into_iter().map(PyMemory::from).collect();
            let iter = new_async_memory_watch_iter(stream);
            Ok::<(Vec<PyMemory>, PyAsyncMemoryWatchIter), PyErr>((snap_py, iter))
        })
    }
}

fn new_async_memory_watch_iter(
    stream: BoxStream<'static, Vec<std::sync::Arc<InnerMemory>>>,
) -> PyAsyncMemoryWatchIter {
    PyAsyncMemoryWatchIter {
        inner: Arc::new(MemoryWatchIterInner {
            stream: TokioMutex::new(Some(stream)),
            shutdown: Notify::new(),
            is_shutdown: AtomicBool::new(false),
        }),
    }
}

/// Async sibling of [`PyMemoryWatchIter`]. PEP 525 async iterator
/// (``async for batch in iter:``). Each yield is a batch of
/// `Memory` objects matching the watch's filters.
///
/// Sync equivalent: :class:`MemoryWatchIter`.
#[pyclass(name = "AsyncMemoryWatchIter", module = "_net")]
pub struct PyAsyncMemoryWatchIter {
    inner: Arc<MemoryWatchIterInner>,
}

#[pymethods]
impl PyAsyncMemoryWatchIter {
    fn __aiter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            // P1: trip shutdown on wrapper-future drop (asyncio
            // task-cancel mid-await). Disarmed on normal resolution.
            struct AnextCancelGuard {
                inner: Arc<MemoryWatchIterInner>,
                armed: bool,
            }
            impl Drop for AnextCancelGuard {
                fn drop(&mut self) {
                    if self.armed {
                        self.inner.is_shutdown.store(true, Ordering::Release);
                        self.inner.shutdown.notify_waiters();
                    }
                }
            }
            let mut anext_guard = AnextCancelGuard {
                inner: inner.clone(),
                armed: true,
            };

            if inner.is_shutdown.load(Ordering::Acquire) {
                anext_guard.armed = false;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let mut guard = inner.stream.lock().await;
            let stream = match guard.as_mut() {
                Some(s) => s,
                None => {
                    anext_guard.armed = false;
                    return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
                }
            };
            let shutdown_fut = inner.shutdown.notified();
            tokio::pin!(shutdown_fut);
            shutdown_fut.as_mut().enable();

            if inner.is_shutdown.load(Ordering::Acquire) {
                *guard = None;
                anext_guard.armed = false;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let next = tokio::select! {
                biased;
                _ = shutdown_fut => {
                    *guard = None;
                    None
                }
                msg = stream.next() => match msg {
                    Some(items) => Some(items),
                    None => {
                        *guard = None;
                        None
                    }
                }
            };
            // A `close()` that raced this read could not take the lock to
            // drop the stream; do it here, or a retained iterator keeps it.
            if inner.is_shutdown.load(Ordering::Acquire) {
                *guard = None;
            }
            drop(guard);
            anext_guard.armed = false;
            match next {
                Some(items) => {
                    let mapped: Vec<PyMemory> = items.into_iter().map(PyMemory::from).collect();
                    Ok::<Vec<PyMemory>, PyErr>(mapped)
                }
                None => Err(pyo3::exceptions::PyStopAsyncIteration::new_err(())),
            }
        })
    }

    /// Stop the iterator. Idempotent. Subsequent `__anext__` calls
    /// raise `StopAsyncIteration`.
    fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        release_idle_stream(&self.inner.stream);
    }

    /// Async alias for :meth:`close` so users can write
    /// ``await iter.aclose()``.
    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

// =========================================================================
// AsyncTasksAdapter + AsyncTaskWatchIter — T2-C4.
//
// Mirror of T2-C3 for the tasks adapter. Same pattern: async sibling
// shares `Arc<InnerTasksAdapter>` with the sync sibling; only the
// wait_for_*/watch_* methods need awaiting (the write surface enqueues
// without awaiting and stays sync on both shapes).
// =========================================================================

/// Async sibling of [`PyTasksAdapter`]. Construct from a sync
/// [`PyTasksAdapter`]; the underlying `TasksAdapter` is shared.
///
/// Sync equivalent: :class:`TasksAdapter`.
#[pyclass(name = "AsyncTasksAdapter", module = "_net", from_py_object)]
#[derive(Clone)]
pub struct PyAsyncTasksAdapter {
    inner: Arc<InnerTasksAdapter>,
}

#[pymethods]
impl PyAsyncTasksAdapter {
    /// Build against an existing sync `TasksAdapter`. Cheap
    /// (`Arc::clone`); the inner adapter / fold task is shared.
    #[new]
    fn new(tasks: &PyTasksAdapter) -> Self {
        Self {
            inner: tasks.inner.clone(),
        }
    }

    /// Capture a state snapshot. Sync.
    fn snapshot(&self) -> PyResult<(Vec<u8>, Option<u64>)> {
        self.inner
            .snapshot()
            .map_err(|e| CortexError::new_err(format!("snapshot failed: {}", e)))
    }

    fn create(&self, id: u64, title: String, now_ns: u64) -> PyResult<u64> {
        self.inner
            .create(id, title, now_ns)
            .map_err(|e| CortexError::new_err(format!("create failed: {}", e)))
    }

    fn rename(&self, id: u64, new_title: String, now_ns: u64) -> PyResult<u64> {
        self.inner
            .rename(id, new_title, now_ns)
            .map_err(|e| CortexError::new_err(format!("rename failed: {}", e)))
    }

    fn complete(&self, id: u64, now_ns: u64) -> PyResult<u64> {
        self.inner
            .complete(id, now_ns)
            .map_err(|e| CortexError::new_err(format!("complete failed: {}", e)))
    }

    fn delete(&self, id: u64) -> PyResult<u64> {
        self.inner
            .delete(id)
            .map_err(|e| CortexError::new_err(format!("delete failed: {}", e)))
    }

    /// Await the fold task to consume up to `seq`. Returns an
    /// awaitable resolving to ``None`` on success.
    fn wait_for_seq<'py>(&self, py: Python<'py>, seq: u64) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.wait_for_seq(seq).await.map_err(|folded| {
                CortexError::new_err(format!(
                    "wait_for_seq: fold task stopped; folded_through={folded:?}"
                ))
            })?;
            Ok::<(), PyErr>(())
        })
    }

    /// Hash of this adapter's channel: the ``channel_hash`` of every
    /// token it issues. A token for another channel is refused.
    fn channel_hash(&self) -> u64 {
        self.inner.channel_hash()
    }

    /// The ``WriteToken`` naming the write that returned ``seq`` on this
    /// adapter: its origin, its channel and ``seq``. Pass it to
    /// ``wait_for_token``.
    fn token(&self, seq: u64) -> PyWriteToken {
        PyWriteToken {
            inner: self.inner.token(seq),
        }
    }

    /// Read-your-writes wait. `deadline_ms == 0` is non-blocking.
    #[pyo3(signature = (token, deadline_ms = 1000))]
    fn wait_for_token<'py>(
        &self,
        py: Python<'py>,
        token: &PyWriteToken,
        deadline_ms: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let inner_token = token.as_inner();
        if deadline_ms == 0 {
            let result = inner.poll_for_token(inner_token);
            return pyo3_async_runtimes::tokio::future_into_py(py, async move {
                result.map_err(map_wait_for_token_err)
            });
        }
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner
                .wait_for_token(inner_token, std::time::Duration::from_millis(deadline_ms))
                .await
                .map_err(map_wait_for_token_err)
        })
    }

    fn close(&self) -> PyResult<()> {
        self.inner
            .close()
            .map_err(|e| CortexError::new_err(format!("close failed: {}", e)))
    }

    fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    fn count(&self) -> u32 {
        self.inner.state().read().len() as u32
    }

    /// In-memory query over the fold's current state. Sync.
    #[pyo3(signature = (
        *,
        status=None,
        title_contains=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn list_tasks(
        &self,
        status: Option<&str>,
        title_contains: Option<String>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<Vec<PyTask>> {
        let state_handle = self.inner.state();
        let state = state_handle.read();
        let mut q = state.query();
        if let Some(s) = status {
            q = q.where_status(parse_task_status(s)?);
        }
        if let Some(s) = title_contains {
            q = q.title_contains(s);
        }
        if let Some(ns) = created_after_ns {
            q = q.created_after(ns);
        }
        if let Some(ns) = created_before_ns {
            q = q.created_before(ns);
        }
        if let Some(ns) = updated_after_ns {
            q = q.updated_after(ns);
        }
        if let Some(ns) = updated_before_ns {
            q = q.updated_before(ns);
        }
        if let Some(o) = order_by {
            q = q.order_by(parse_tasks_order_by(o)?);
        }
        if let Some(l) = limit {
            q = q.limit(l as usize);
        }
        Ok(q.collect().into_iter().map(PyTask::from).collect())
    }

    /// Returns an awaitable resolving to an `AsyncTaskWatchIter`.
    #[pyo3(signature = (
        *,
        status=None,
        title_contains=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn watch_tasks<'py>(
        &self,
        py: Python<'py>,
        status: Option<&str>,
        title_contains: Option<String>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let w = build_task_watcher(
            &self.inner,
            status,
            title_contains,
            created_after_ns,
            created_before_ns,
            updated_after_ns,
            updated_before_ns,
            order_by,
            limit,
        )?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let stream: BoxStream<'static, Vec<InnerTask>> = w.stream().boxed();
            Ok::<PyAsyncTaskWatchIter, PyErr>(new_async_task_watch_iter(stream))
        })
    }

    /// Atomic snapshot + watch. Returns an awaitable resolving to
    /// ``(snapshot_list, AsyncTaskWatchIter)``.
    #[pyo3(signature = (
        *,
        status=None,
        title_contains=None,
        created_after_ns=None,
        created_before_ns=None,
        updated_after_ns=None,
        updated_before_ns=None,
        order_by=None,
        limit=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn snapshot_and_watch_tasks<'py>(
        &self,
        py: Python<'py>,
        status: Option<&str>,
        title_contains: Option<String>,
        created_after_ns: Option<u64>,
        created_before_ns: Option<u64>,
        updated_after_ns: Option<u64>,
        updated_before_ns: Option<u64>,
        order_by: Option<&str>,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let w = build_task_watcher(
            &self.inner,
            status,
            title_contains,
            created_after_ns,
            created_before_ns,
            updated_after_ns,
            updated_before_ns,
            order_by,
            limit,
        )?;
        let adapter = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (snapshot, stream) = adapter.snapshot_and_watch(w);
            let snap_py: Vec<PyTask> = snapshot.into_iter().map(PyTask::from).collect();
            let iter = new_async_task_watch_iter(stream);
            Ok::<(Vec<PyTask>, PyAsyncTaskWatchIter), PyErr>((snap_py, iter))
        })
    }
}

fn new_async_task_watch_iter(stream: BoxStream<'static, Vec<InnerTask>>) -> PyAsyncTaskWatchIter {
    PyAsyncTaskWatchIter {
        inner: Arc::new(TaskWatchIterInner {
            stream: TokioMutex::new(Some(stream)),
            shutdown: Notify::new(),
            is_shutdown: AtomicBool::new(false),
        }),
    }
}

/// Async sibling of [`PyTaskWatchIter`]. PEP 525 async iterator
/// (``async for batch in iter:``).
///
/// Sync equivalent: :class:`TaskWatchIter`.
#[pyclass(name = "AsyncTaskWatchIter", module = "_net")]
pub struct PyAsyncTaskWatchIter {
    inner: Arc<TaskWatchIterInner>,
}

#[pymethods]
impl PyAsyncTaskWatchIter {
    fn __aiter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            // P1: trip shutdown on wrapper-future drop (asyncio
            // task-cancel mid-await). Disarmed on normal resolution.
            struct AnextCancelGuard {
                inner: Arc<TaskWatchIterInner>,
                armed: bool,
            }
            impl Drop for AnextCancelGuard {
                fn drop(&mut self) {
                    if self.armed {
                        self.inner.is_shutdown.store(true, Ordering::Release);
                        self.inner.shutdown.notify_waiters();
                    }
                }
            }
            let mut anext_guard = AnextCancelGuard {
                inner: inner.clone(),
                armed: true,
            };

            if inner.is_shutdown.load(Ordering::Acquire) {
                anext_guard.armed = false;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let mut guard = inner.stream.lock().await;
            let stream = match guard.as_mut() {
                Some(s) => s,
                None => {
                    anext_guard.armed = false;
                    return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
                }
            };
            let shutdown_fut = inner.shutdown.notified();
            tokio::pin!(shutdown_fut);
            shutdown_fut.as_mut().enable();

            if inner.is_shutdown.load(Ordering::Acquire) {
                *guard = None;
                anext_guard.armed = false;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let next = tokio::select! {
                biased;
                _ = shutdown_fut => {
                    *guard = None;
                    None
                }
                msg = stream.next() => match msg {
                    Some(items) => Some(items),
                    None => {
                        *guard = None;
                        None
                    }
                }
            };
            // A `close()` that raced this read could not take the lock to
            // drop the stream; do it here, or a retained iterator keeps it.
            if inner.is_shutdown.load(Ordering::Acquire) {
                *guard = None;
            }
            drop(guard);
            anext_guard.armed = false;
            match next {
                Some(items) => {
                    let mapped: Vec<PyTask> = items.into_iter().map(PyTask::from).collect();
                    Ok::<Vec<PyTask>, PyErr>(mapped)
                }
                None => Err(pyo3::exceptions::PyStopAsyncIteration::new_err(())),
            }
        })
    }

    fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        release_idle_stream(&self.inner.stream);
    }

    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

// =========================================================================
// AsyncToolWatchIter — E-4 of POLLING_TO_EVENT_DRIVEN_SDK_PLAN.
//
// Wraps the substrate `MeshNode::watch_tools` stream (event-driven off
// the capability fold's change signal) as a PEP 525 async iterator.
// Each yield is a JSON-encoded `ToolListChange` (`{"type", "descriptor",
// "prev_node_count"?}`) — the Python `net.tool.watch_tools` wrapper
// parses it into the matching dataclass, the same JSON-bridge contract
// `NetMesh.list_tools` already uses. Replaces the prior `asyncio.sleep`
// poll loop in the Python wrapper.
//
// Cancellation: same shape as the memory/task watch iters. The
// `AnextCancelGuard` trips `shutdown` on asyncio task-cancel mid-await;
// `close`/`aclose` trip it explicitly. Either way the select's shutdown
// arm wins and the `BoxStream` (the substrate `ToolListWatch`) is
// dropped — dropping its receiver closes the substrate channel
// (`tx.closed()`), so the substrate diff task exits even when it was
// parked on the fold change with no ceiling.
// =========================================================================

#[cfg(feature = "tool")]
struct ToolWatchIterInner {
    stream:
        TokioMutex<Option<BoxStream<'static, ::net::adapter::net::cortex::tool::ToolListChange>>>,
    shutdown: Notify,
    is_shutdown: AtomicBool,
}

/// Async iterator (`async for change in iter:`) over the live
/// `watch_tools` stream. Each yield is a JSON-encoded `ToolListChange`.
#[cfg(feature = "tool")]
#[pyclass(name = "AsyncToolWatchIter", module = "_net")]
pub struct PyAsyncToolWatchIter {
    inner: Arc<ToolWatchIterInner>,
}

#[cfg(feature = "tool")]
pub(crate) fn new_async_tool_watch_iter(
    watch: ::net::adapter::net::cortex::tool::ToolListWatch,
) -> PyAsyncToolWatchIter {
    let stream: BoxStream<'static, ::net::adapter::net::cortex::tool::ToolListChange> =
        watch.boxed();
    PyAsyncToolWatchIter {
        inner: Arc::new(ToolWatchIterInner {
            stream: TokioMutex::new(Some(stream)),
            shutdown: Notify::new(),
            is_shutdown: AtomicBool::new(false),
        }),
    }
}

#[cfg(feature = "tool")]
#[pymethods]
impl PyAsyncToolWatchIter {
    fn __aiter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        use ::net::adapter::net::cortex::tool::ToolListChange;
        let inner = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            struct AnextCancelGuard {
                inner: Arc<ToolWatchIterInner>,
                armed: bool,
            }
            impl Drop for AnextCancelGuard {
                fn drop(&mut self) {
                    if self.armed {
                        self.inner.is_shutdown.store(true, Ordering::Release);
                        self.inner.shutdown.notify_waiters();
                    }
                }
            }
            let mut anext_guard = AnextCancelGuard {
                inner: inner.clone(),
                armed: true,
            };

            if inner.is_shutdown.load(Ordering::Acquire) {
                anext_guard.armed = false;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let mut guard = inner.stream.lock().await;
            let stream = match guard.as_mut() {
                Some(s) => s,
                None => {
                    anext_guard.armed = false;
                    return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
                }
            };
            let shutdown_fut = inner.shutdown.notified();
            tokio::pin!(shutdown_fut);
            shutdown_fut.as_mut().enable();

            if inner.is_shutdown.load(Ordering::Acquire) {
                *guard = None;
                anext_guard.armed = false;
                return Err(pyo3::exceptions::PyStopAsyncIteration::new_err(()));
            }
            let next = tokio::select! {
                biased;
                _ = shutdown_fut => {
                    *guard = None;
                    None
                }
                msg = stream.next() => match msg {
                    Some(change) => Some(change),
                    None => {
                        *guard = None;
                        None
                    }
                }
            };
            // A `close()` that raced this read could not take the lock to
            // drop the stream; do it here, or a retained iterator keeps it.
            if inner.is_shutdown.load(Ordering::Acquire) {
                *guard = None;
            }
            drop(guard);
            anext_guard.armed = false;
            match next {
                Some(change) => {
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
                    serde_json::to_string(&json).map_err(|e| {
                        PyValueError::new_err(format!("watch_tools serialize failed: {e}"))
                    })
                }
                None => Err(pyo3::exceptions::PyStopAsyncIteration::new_err(())),
            }
        })
    }

    /// Stop the iterator. Idempotent. Subsequent `__anext__` calls
    /// raise `StopAsyncIteration`.
    fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        release_idle_stream(&self.inner.stream);
    }

    /// Async alias for :meth:`close` so users can write
    /// ``await iter.aclose()``.
    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok::<(), PyErr>(()) })
    }
}

// =========================================================================
// Task lifecycle (WorkflowAdapter)
// =========================================================================

/// Materialized lifecycle state of one workflow task.
#[pyclass(name = "WorkflowTaskState", from_py_object)]
#[derive(Clone)]
pub struct PyWorkflowTaskState {
    #[pyo3(get)]
    pub step: u32,
    /// `submitted` / `running` / `waiting` / `blocked` / `done` / `failed`.
    #[pyo3(get)]
    pub status: String,
    #[pyo3(get)]
    pub attempts: u32,
}

impl From<InnerWfTaskState> for PyWorkflowTaskState {
    fn from(t: InnerWfTaskState) -> Self {
        Self {
            step: t.step,
            status: wf_status_str(t.status).to_string(),
            attempts: t.attempts,
        }
    }
}

/// Roll-up of workflow task counts per status.
#[pyclass(name = "WorkflowStatusCounts", from_py_object)]
#[derive(Clone)]
pub struct PyWorkflowStatusCounts {
    #[pyo3(get)]
    pub submitted: u64,
    #[pyo3(get)]
    pub running: u64,
    #[pyo3(get)]
    pub waiting: u64,
    #[pyo3(get)]
    pub blocked: u64,
    #[pyo3(get)]
    pub done: u64,
    #[pyo3(get)]
    pub failed: u64,
}

impl From<InnerStatusCounts> for PyWorkflowStatusCounts {
    fn from(c: InnerStatusCounts) -> Self {
        Self {
            submitted: c.submitted as u64,
            running: c.running as u64,
            waiting: c.waiting as u64,
            blocked: c.blocked as u64,
            done: c.done as u64,
            failed: c.failed as u64,
        }
    }
}

fn wf_status_str(s: InnerWfTaskStatus) -> &'static str {
    match s {
        InnerWfTaskStatus::Submitted => "submitted",
        InnerWfTaskStatus::Running => "running",
        InnerWfTaskStatus::Waiting => "waiting",
        InnerWfTaskStatus::Blocked => "blocked",
        InnerWfTaskStatus::Done => "done",
        InnerWfTaskStatus::Failed => "failed",
    }
}

fn parse_wf_status(s: &str) -> PyResult<InnerWfTaskStatus> {
    Ok(match s {
        "submitted" => InnerWfTaskStatus::Submitted,
        "running" => InnerWfTaskStatus::Running,
        "waiting" => InnerWfTaskStatus::Waiting,
        "blocked" => InnerWfTaskStatus::Blocked,
        "done" => InnerWfTaskStatus::Done,
        "failed" => InnerWfTaskStatus::Failed,
        other => {
            return Err(CortexError::new_err(format!(
                "unknown task status {other:?}"
            )))
        }
    })
}

/// Typed task-lifecycle adapter — a single-writer RedEX chain folded
/// into per-task `{ step, status, attempts }`.
#[pyclass(name = "WorkflowAdapter", from_py_object)]
#[derive(Clone)]
pub struct PyWorkflowAdapter {
    inner: Arc<InnerWorkflowAdapter>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyWorkflowAdapter {
    /// Open the workflow adapter against a Redex manager.
    #[staticmethod]
    #[pyo3(signature = (redex, origin_hash, persistent = false))]
    fn open(py: Python<'_>, redex: &PyRedex, origin_hash: u64, persistent: bool) -> PyResult<Self> {
        let runtime = make_runtime()?;
        let redex_inner = redex.inner.clone();
        let cfg = cfg_from_persistent(persistent);
        let runtime_for_block = runtime.clone();
        let inner = py
            .detach(move || {
                runtime_for_block.block_on(async move {
                    InnerWorkflowAdapter::open_with_config(&redex_inner, origin_hash, cfg).await
                })
            })
            .map_err(|e| CortexError::new_err(format!("WorkflowAdapter open failed: {}", e)))?;
        Ok(Self {
            inner: Arc::new(inner),
            runtime,
        })
    }

    /// Open from a snapshot, skipping replay up through `last_seq`.
    #[staticmethod]
    #[pyo3(signature = (redex, origin_hash, state_bytes, last_seq = None, persistent = false))]
    fn open_from_snapshot(
        py: Python<'_>,
        redex: &PyRedex,
        origin_hash: u64,
        state_bytes: &[u8],
        last_seq: Option<u64>,
        persistent: bool,
    ) -> PyResult<Self> {
        let runtime = make_runtime()?;
        let redex_inner = redex.inner.clone();
        let cfg = cfg_from_persistent(persistent);
        let bytes = state_bytes.to_vec();
        let runtime_for_block = runtime.clone();
        let inner = py
            .detach(move || {
                runtime_for_block.block_on(async move {
                    InnerWorkflowAdapter::open_from_snapshot_with_config(
                        &redex_inner,
                        origin_hash,
                        cfg,
                        &bytes,
                        last_seq,
                    )
                    .await
                })
            })
            .map_err(|e| {
                CortexError::new_err(format!("WorkflowAdapter open_from_snapshot failed: {}", e))
            })?;
        Ok(Self {
            inner: Arc::new(inner),
            runtime,
        })
    }

    /// Submit a new task — enters at step 0, `submitted`.
    fn submit(&self, id: u64) -> PyResult<u64> {
        self.inner
            .submit(id)
            .map_err(|e| CortexError::new_err(format!("submit failed: {}", e)))
    }

    /// Set a task's status. A terminal task is never moved.
    fn transition(&self, id: u64, status: &str) -> PyResult<u64> {
        self.inner
            .transition(id, parse_wf_status(status)?)
            .map_err(|e| CortexError::new_err(format!("transition failed: {}", e)))
    }

    /// Mark the task `running`.
    fn start(&self, id: u64) -> PyResult<u64> {
        self.inner
            .start(id)
            .map_err(|e| CortexError::new_err(format!("start failed: {}", e)))
    }

    /// Park the task `waiting`.
    fn wait(&self, id: u64) -> PyResult<u64> {
        self.inner
            .wait(id)
            .map_err(|e| CortexError::new_err(format!("wait failed: {}", e)))
    }

    /// Park the task `blocked`.
    fn block(&self, id: u64) -> PyResult<u64> {
        self.inner
            .block(id)
            .map_err(|e| CortexError::new_err(format!("block failed: {}", e)))
    }

    /// Mark the task `done` (terminal success).
    fn complete(&self, id: u64) -> PyResult<u64> {
        self.inner
            .complete(id)
            .map_err(|e| CortexError::new_err(format!("complete failed: {}", e)))
    }

    /// Mark the task `failed` (terminal failure).
    fn fail(&self, id: u64) -> PyResult<u64> {
        self.inner
            .fail(id)
            .map_err(|e| CortexError::new_err(format!("fail failed: {}", e)))
    }

    /// Advance the step cursor (bumps step, resets attempts).
    fn advance(&self, id: u64) -> PyResult<u64> {
        self.inner
            .advance(id)
            .map_err(|e| CortexError::new_err(format!("advance failed: {}", e)))
    }

    /// Retry the current step. Never resurrects a `done` task.
    fn retry(&self, id: u64) -> PyResult<u64> {
        self.inner
            .retry(id)
            .map_err(|e| CortexError::new_err(format!("retry failed: {}", e)))
    }

    /// Delete a task, reclaiming its whole linked subtree.
    fn delete(&self, id: u64) -> PyResult<u64> {
        self.inner
            .delete(id)
            .map_err(|e| CortexError::new_err(format!("delete failed: {}", e)))
    }

    /// Record a parent->child lineage edge (idempotent).
    fn link(&self, parent: u64, child: u64) -> PyResult<u64> {
        self.inner
            .link(parent, child)
            .map_err(|e| CortexError::new_err(format!("link failed: {}", e)))
    }

    /// Request cancellation — a worker-observed signal.
    fn request_cancel(&self, id: u64) -> PyResult<u64> {
        self.inner
            .request_cancel(id)
            .map_err(|e| CortexError::new_err(format!("request_cancel failed: {}", e)))
    }

    /// Current state for `id`, or `None` if unknown.
    fn get(&self, id: u64) -> Option<PyWorkflowTaskState> {
        self.inner.get(id).map(PyWorkflowTaskState::from)
    }

    /// Has cancellation been requested for `id`?
    fn is_cancel_requested(&self, id: u64) -> bool {
        self.inner.is_cancel_requested(id)
    }

    /// `id` plus all transitive descendants — the delete subtree.
    fn subtree(&self, id: u64) -> Vec<u64> {
        self.inner.subtree(id)
    }

    /// Roll-up of task counts per status.
    fn status_counts(&self) -> PyWorkflowStatusCounts {
        self.inner.status_counts().into()
    }

    /// Capture a state snapshot. Returns `(state_bytes, last_seq)`.
    fn snapshot(&self) -> PyResult<(Vec<u8>, Option<u64>)> {
        self.inner
            .snapshot()
            .map_err(|e| CortexError::new_err(format!("snapshot failed: {}", e)))
    }

    /// Fan out: submit every shard task. Returns the last append seq.
    fn fan_out(&self, group: &PyShardGroup) -> PyResult<u64> {
        fan_out(&self.inner, &group.inner)
            .map_err(|e| CortexError::new_err(format!("fan_out failed: {}", e)))
    }

    /// Try to join: submit the reduce once every shard is done, surface
    /// failed shards, or report pending. Idempotent.
    fn try_join(&self, group: &PyShardGroup) -> PyResult<PyJoinResult> {
        match try_join(&self.inner, &group.inner)
            .map_err(|e| CortexError::new_err(format!("try_join failed: {}", e)))?
        {
            InnerJoin::Submitted(s) => Ok(PyJoinResult {
                kind: "submitted".into(),
                seq: Some(s),
                failed: None,
            }),
            InnerJoin::AlreadySubmitted => Ok(PyJoinResult {
                kind: "already_submitted".into(),
                seq: None,
                failed: None,
            }),
            InnerJoin::Pending => Ok(PyJoinResult {
                kind: "pending".into(),
                seq: None,
                failed: None,
            }),
            InnerJoin::Failed(ids) => Ok(PyJoinResult {
                kind: "failed".into(),
                seq: None,
                failed: Some(ids),
            }),
        }
    }

    /// Block until every event up through `seq` has folded. Releases
    /// the GIL for the wait.
    fn wait_for_seq(&self, py: Python<'_>, seq: u64) -> PyResult<()> {
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime
                .block_on(async move { inner.wait_for_seq(seq).await })
                .map_err(|folded| {
                    CortexError::new_err(format!(
                        "wait_for_seq: fold task stopped; folded_through={folded:?}"
                    ))
                })
        })
    }
}

// =========================================================================
// Tier 2: shards (fan-out / fan-in)
// =========================================================================

/// A map-reduce shard group: the shard task ids + the reduce task id.
#[pyclass(name = "ShardGroup")]
pub struct PyShardGroup {
    inner: InnerShardGroup,
}

#[pymethods]
impl PyShardGroup {
    #[new]
    fn new(shards: Vec<u64>, reduce: u64) -> Self {
        Self {
            inner: InnerShardGroup::new(shards, reduce),
        }
    }
}

/// Result of a `try_join`: `kind` is `submitted` (reduce appended at
/// `seq`), `already_submitted`, `pending`, or `failed` (with `failed`
/// shard ids).
#[pyclass(name = "JoinResult", from_py_object)]
#[derive(Clone)]
pub struct PyJoinResult {
    #[pyo3(get)]
    pub kind: String,
    #[pyo3(get)]
    pub seq: Option<u64>,
    #[pyo3(get)]
    pub failed: Option<Vec<u64>>,
}

// =========================================================================
// Tier 2: triggers (D5 (a): the engine binds the WorkflowAdapter and
// fetches state internally, so the call is just on_task_change(task)).
// =========================================================================

/// A fired trigger's action: `kind` is `submit` or `start`, `id` the task.
#[pyclass(name = "TriggerAction", from_py_object)]
#[derive(Clone)]
pub struct PyTriggerAction {
    #[pyo3(get)]
    pub kind: String,
    #[pyo3(get)]
    pub id: u64,
}

fn wf_action_to_py(a: InnerWfAction) -> PyTriggerAction {
    match a {
        InnerWfAction::Submit(id) => PyTriggerAction {
            kind: "submit".into(),
            id,
        },
        InnerWfAction::Start(id) => PyTriggerAction {
            kind: "start".into(),
            id,
        },
    }
}

fn parse_wf_action(kind: &str, id: u64) -> PyResult<InnerWfAction> {
    match kind {
        "submit" => Ok(InnerWfAction::Submit(id)),
        "start" => Ok(InnerWfAction::Start(id)),
        other => Err(CortexError::new_err(format!(
            "unknown action kind {other:?}"
        ))),
    }
}

/// The pure trigger engine, bound to a `WorkflowAdapter` (it reads the
/// adapter's state internally). `arm_*` a dependency, then drive it with
/// `on_task_change` — it returns the fired actions for the caller to
/// apply (it starts no tasks itself).
#[pyclass(name = "TriggerEngine")]
pub struct PyTriggerEngine {
    engine: parking_lot::Mutex<InnerTriggerEngine>,
    /// Recorded task results (via `record_result`) threaded into the
    /// `TriggerWorld` so `IfResult` branches can evaluate.
    results: parking_lot::Mutex<
        std::collections::HashMap<u64, std::collections::HashMap<String, String>>,
    >,
    adapter: Arc<InnerWorkflowAdapter>,
}

#[pymethods]
impl PyTriggerEngine {
    #[new]
    fn new(wf: &PyWorkflowAdapter) -> Self {
        Self {
            engine: parking_lot::Mutex::new(InnerTriggerEngine::new()),
            results: parking_lot::Mutex::new(std::collections::HashMap::new()),
            adapter: wf.inner.clone(),
        }
    }

    /// Arm `AfterTask(task)` -> action (fires when `task` is done).
    fn arm_after_task(&self, task: u64, action_kind: &str, action_id: u64) -> PyResult<()> {
        let action = parse_wf_action(action_kind, action_id)?;
        self.engine
            .lock()
            .arm(InnerWfTrigger::AfterTask(task), action);
        Ok(())
    }

    /// Arm `IfResult(task, key, value)` -> action: fires when `task` is
    /// done AND its recorded result `key` equals `value` (record it
    /// first via `record_result`).
    fn arm_if_result(
        &self,
        task: u64,
        key: String,
        value: String,
        action_kind: &str,
        action_id: u64,
    ) -> PyResult<()> {
        let action = parse_wf_action(action_kind, action_id)?;
        self.engine
            .lock()
            .arm(InnerWfTrigger::IfResult { task, key, value }, action);
        Ok(())
    }

    /// Record `task`'s result `key = value` for `IfResult` evaluation.
    fn record_result(&self, task: u64, key: String, value: String) {
        self.results
            .lock()
            .entry(task)
            .or_default()
            .insert(key, value);
    }

    /// Arm `AfterTerminal(task)` -> action (fires on done OR failed).
    fn arm_after_terminal(&self, task: u64, action_kind: &str, action_id: u64) -> PyResult<()> {
        let action = parse_wf_action(action_kind, action_id)?;
        self.engine
            .lock()
            .arm(InnerWfTrigger::AfterTerminal(task), action);
        Ok(())
    }

    /// `task` changed: evaluate the triggers waiting on it against the
    /// bound adapter's current state; return the fired actions.
    #[pyo3(signature = (task, tick = 0))]
    fn on_task_change(&self, task: u64, tick: u64) -> Vec<PyTriggerAction> {
        let state = self.adapter.state();
        let guard = state.read();
        let results = self.results.lock();
        let world = InnerTriggerWorld::with_results(&guard, tick, &results);
        let actions = self.engine.lock().on_task_change(task, &world);
        actions.into_iter().map(wf_action_to_py).collect()
    }

    /// Arm `AtTick(tick)` -> action (fires once the clock reaches `tick`).
    fn arm_at_tick(&self, tick: u64, action_kind: &str, action_id: u64) -> PyResult<()> {
        let action = parse_wf_action(action_kind, action_id)?;
        self.engine.lock().arm(InnerWfTrigger::AtTick(tick), action);
        Ok(())
    }

    /// The clock advanced to `now`: fire + disarm every `AtTick` trigger
    /// whose deadline has passed. Returns the fired actions.
    fn on_tick(&self, now: u64) -> Vec<PyTriggerAction> {
        let state = self.adapter.state();
        let guard = state.read();
        let results = self.results.lock();
        let world = InnerTriggerWorld::with_results(&guard, now, &results);
        let actions = self.engine.lock().on_tick(&world);
        actions.into_iter().map(wf_action_to_py).collect()
    }

    /// Total armed (not-yet-fired) triggers.
    fn armed_count(&self) -> usize {
        self.engine.lock().armed_count()
    }
}

// =========================================================================
// Views — a keyed read model described as data
// =========================================================================

type ViewRowStream = BoxStream<'static, Option<serde_json::Value>>;

struct ViewWatchIterInner {
    stream: TokioMutex<Option<ViewRowStream>>,
    shutdown: Notify,
    is_shutdown: AtomicBool,
}

/// JSON text -> Python object, through the standard `json` module so
/// integers keep their full precision.
fn view_json_loads<'py>(py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyAny>> {
    py.import("json")?.call_method1("loads", (text,))
}

/// A row key from Python: `None` (a view without a key), one string,
/// or a sequence of strings.
fn view_key(key: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<String>> {
    match key {
        None => Ok(Vec::new()),
        Some(k) if k.is_none() => Ok(Vec::new()),
        Some(k) => match k.extract::<String>() {
            Ok(one) => Ok(vec![one]),
            Err(_) => k.extract::<Vec<String>>().map_err(|_| {
                PyValueError::new_err("a view key is a string or a sequence of strings")
            }),
        },
    }
}

/// A view config from Python: JSON text, or anything `json.dumps`
/// accepts (normally a dict).
fn view_config(config: &Bound<'_, PyAny>) -> PyResult<InnerViewConfig> {
    let text = match config.extract::<String>() {
        Ok(text) => text,
        Err(_) => config
            .py()
            .import("json")?
            .call_method1("dumps", (config,))?
            .extract::<String>()?,
    };
    InnerViewConfig::from_json(&text)
        .map_err(|e| CortexError::new_err(format!("ViewAdapter config: {e}")))
}

fn view_channel(channel: &str) -> PyResult<ChannelName> {
    ChannelName::new(channel).map_err(|e| CortexError::new_err(format!("ViewAdapter channel: {e}")))
}

/// Sync Python iterator over one row of a view. Yields the row (a
/// ``dict``) or ``None`` when the row is absent or was deleted.
#[pyclass(name = "ViewWatchIter")]
pub struct PyViewWatchIter {
    inner: Arc<ViewWatchIterInner>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyViewWatchIter {
    fn __iter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        let result = py.detach(move || {
            runtime.block_on(async move {
                if inner.is_shutdown.load(Ordering::Acquire) {
                    return None;
                }
                let mut guard = inner.stream.lock().await;
                let stream = guard.as_mut()?;

                let shutdown_fut = inner.shutdown.notified();
                tokio::pin!(shutdown_fut);
                shutdown_fut.as_mut().enable();

                if inner.is_shutdown.load(Ordering::Acquire) {
                    *guard = None;
                    return None;
                }

                let out = tokio::select! {
                    biased;
                    _ = shutdown_fut => {
                        *guard = None;
                        None
                    }
                    msg = stream.next() => {
                        if msg.is_none() {
                            *guard = None;
                        }
                        msg
                    }
                };
                // A `close()` that raced this read could not take the lock to
                // drop the stream; do it here, or a retained iterator keeps it.
                if inner.is_shutdown.load(Ordering::Acquire) {
                    *guard = None;
                }
                out
            })
        });
        match result {
            // `Some(None)` from a `__next__` is the value `None`, not
            // the end of iteration: pyo3 ends it only on the error.
            Some(Some(row)) => Ok(Some(view_json_loads(py, &row.to_string())?)),
            Some(None) => Ok(Some(py.None().into_bound(py))),
            None => Err(PyStopIteration::new_err(())),
        }
    }

    fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        // With no `next` in flight nothing would observe the shutdown,
        // and a retained iterator would keep the stream (and the core
        // task behind it) alive. Drop it now; a pending `next` holds
        // the lock and drops it itself when the shutdown wakes it.
        if let Ok(mut stream) = self.inner.stream.try_lock() {
            *stream = None;
        }
    }
}

/// A keyed view over a channel of JSON events, described by a config
/// and folded in Rust. No Python code runs inside the fold.
///
/// ```python
/// orders = ViewAdapter.open(redex, "app/orders", origin_hash, {
///     "key": "/order",
///     "fields": {
///         "status": {"op": "last", "path": "/status"},
///         "total": {"op": "sum", "path": "/amount"},
///     },
/// })
/// seq = orders.ingest({"order": "o1", "status": "placed", "amount": 40})
/// orders.wait_for_token(orders.token(seq))
/// orders.get("o1")  # {'status': 'placed', 'total': 40}
/// ```
#[pyclass(name = "ViewAdapter", from_py_object)]
#[derive(Clone)]
pub struct PyViewAdapter {
    inner: Arc<InnerViewAdapter>,
    runtime: Arc<GuardedRuntime>,
}

#[pymethods]
impl PyViewAdapter {
    /// Open a view on `channel`, replaying its history. Returns once
    /// the view has caught up. `config` is a dict or JSON text;
    /// raises `CortexError` if it is not a valid view config.
    #[staticmethod]
    #[pyo3(signature = (redex, channel, origin_hash, config, persistent = false))]
    fn open(
        py: Python<'_>,
        redex: &PyRedex,
        channel: &str,
        origin_hash: u64,
        config: &Bound<'_, PyAny>,
        persistent: bool,
    ) -> PyResult<Self> {
        let config = view_config(config)?;
        let channel = view_channel(channel)?;
        let runtime = make_runtime()?;
        let redex_inner = redex.inner.clone();
        let cfg = cfg_from_persistent(persistent);
        let runtime_for_block = runtime.clone();
        let inner = py
            .detach(move || {
                runtime_for_block.block_on(async move {
                    InnerViewAdapter::open_with_config(
                        &redex_inner,
                        &channel,
                        origin_hash,
                        config,
                        cfg,
                    )
                    .await
                })
            })
            .map_err(|e| CortexError::new_err(format!("ViewAdapter open failed: {e}")))?;
        Ok(Self {
            inner: Arc::new(inner),
            runtime,
        })
    }

    /// Open from a `snapshot()` of the same channel, taken under the
    /// same config. A different config raises `CortexError`.
    #[staticmethod]
    #[pyo3(signature = (redex, channel, origin_hash, config, state_bytes, last_seq = None, persistent = false))]
    #[allow(clippy::too_many_arguments)]
    fn open_from_snapshot(
        py: Python<'_>,
        redex: &PyRedex,
        channel: &str,
        origin_hash: u64,
        config: &Bound<'_, PyAny>,
        state_bytes: &[u8],
        last_seq: Option<u64>,
        persistent: bool,
    ) -> PyResult<Self> {
        let config = view_config(config)?;
        let channel = view_channel(channel)?;
        let runtime = make_runtime()?;
        let redex_inner = redex.inner.clone();
        let cfg = cfg_from_persistent(persistent);
        let bytes = state_bytes.to_vec();
        let runtime_for_block = runtime.clone();
        let inner = py
            .detach(move || {
                runtime_for_block.block_on(async move {
                    InnerViewAdapter::open_from_snapshot(
                        &redex_inner,
                        &channel,
                        origin_hash,
                        config,
                        cfg,
                        &bytes,
                        last_seq,
                    )
                    .await
                })
            })
            .map_err(|e| {
                CortexError::new_err(format!("ViewAdapter open_from_snapshot failed: {e}"))
            })?;
        Ok(Self {
            inner: Arc::new(inner),
            runtime,
        })
    }

    /// Append one event: anything `json.dumps` accepts. Returns its
    /// sequence.
    fn ingest(&self, event: &Bound<'_, PyAny>) -> PyResult<u64> {
        let text: String = event
            .py()
            .import("json")?
            .call_method1("dumps", (event,))?
            .extract()?;
        self.inner
            .ingest_json(&text)
            .map_err(|e| CortexError::new_err(format!("ingest failed: {e}")))
    }

    /// Append one event given as JSON text.
    fn ingest_json(&self, payload: &str) -> PyResult<u64> {
        self.inner
            .ingest_json(payload)
            .map_err(|e| CortexError::new_err(format!("ingest failed: {e}")))
    }

    /// The row at `key` as a dict, or `None`. `key` is a string, a
    /// sequence of strings for a composite key, or omitted for a view
    /// without a key.
    #[pyo3(signature = (key = None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        key: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        match self.inner.get(&view_key(key)?) {
            Some(row) => Ok(Some(view_json_loads(py, &row.to_string())?)),
            None => Ok(None),
        }
    }

    /// Rows in key order as `(key, row)` pairs. `prefix` keeps rows
    /// whose key starts with those components; `after` resumes
    /// strictly after a key; `limit` caps the count.
    #[pyo3(signature = (*, prefix = None, after = None, limit = None))]
    fn list<'py>(
        &self,
        py: Python<'py>,
        prefix: Option<&Bound<'py, PyAny>>,
        after: Option<&Bound<'py, PyAny>>,
        limit: Option<usize>,
    ) -> PyResult<Vec<(Vec<String>, Bound<'py, PyAny>)>> {
        let options = InnerViewListOptions {
            prefix: view_key(prefix)?,
            after: match after {
                Some(a) if !a.is_none() => Some(view_key(Some(a))?),
                _ => None,
            },
            limit,
        };
        self.inner
            .list(&options)
            .into_iter()
            .map(|r| Ok((r.key, view_json_loads(py, &r.row.to_string())?)))
            .collect()
    }

    /// Number of rows.
    fn count(&self) -> usize {
        self.inner.count()
    }

    /// The view's error counters, as a dict: `applied` (events that
    /// matched and resolved a key, whether or not they changed a field),
    /// `payload_errors`, `key_errors`, `type_errors`,
    /// `overflow_errors`, `cap_drops`, `last_error_seq`.
    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, pyo3::types::PyDict>> {
        let s = self.inner.stats();
        let d = pyo3::types::PyDict::new(py);
        d.set_item("applied", s.applied)?;
        d.set_item("payload_errors", s.payload_errors)?;
        d.set_item("key_errors", s.key_errors)?;
        d.set_item("type_errors", s.type_errors)?;
        d.set_item("overflow_errors", s.overflow_errors)?;
        d.set_item("cap_drops", s.cap_drops)?;
        d.set_item("last_error_seq", s.last_error_seq)?;
        Ok(d)
    }

    /// The config in canonical form: defaults filled in, keys sorted.
    fn config_json(&self) -> String {
        self.inner.config().canonical_json()
    }

    /// Follow one row. The first item is the row as it is now.
    #[pyo3(signature = (key = None))]
    fn watch(&self, py: Python<'_>, key: Option<&Bound<'_, PyAny>>) -> PyResult<PyViewWatchIter> {
        let key = view_key(key)?;
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        // `watch` spawns a task, so it has to run inside the runtime.
        let stream: ViewRowStream =
            py.detach(move || runtime.block_on(async move { inner.watch(&key).boxed() }));
        Ok(PyViewWatchIter {
            inner: Arc::new(ViewWatchIterInner {
                stream: TokioMutex::new(Some(stream)),
                shutdown: Notify::new(),
                is_shutdown: AtomicBool::new(false),
            }),
            runtime: self.runtime.clone(),
        })
    }

    /// Capture state and log position for `open_from_snapshot`.
    fn snapshot(&self) -> PyResult<(Vec<u8>, Option<u64>)> {
        self.inner
            .snapshot()
            .map_err(|e| CortexError::new_err(format!("snapshot failed: {e}")))
    }

    fn wait_for_seq(&self, py: Python<'_>, seq: u64) -> PyResult<()> {
        let inner = self.inner.clone();
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime
                .block_on(async move { inner.wait_for_seq(seq).await })
                .map_err(|folded| {
                    CortexError::new_err(format!(
                        "wait_for_seq: fold task stopped; folded_through={folded:?}"
                    ))
                })
        })
    }

    /// Hash of this view's channel: the ``channel_hash`` of its tokens.
    fn channel_hash(&self) -> u64 {
        self.inner.channel_hash()
    }

    /// The ``WriteToken`` naming the write that returned ``seq``.
    fn token(&self, seq: u64) -> PyWriteToken {
        PyWriteToken {
            inner: self.inner.token(seq),
        }
    }

    /// Read-your-writes wait: returns once the write `token` names is
    /// visible to `get` / `list`. Raises `CortexError` on timeout or
    /// for a token from another origin or channel.
    #[pyo3(signature = (token, deadline_ms = 1000))]
    fn wait_for_token(
        &self,
        py: Python<'_>,
        token: &PyWriteToken,
        deadline_ms: u64,
    ) -> PyResult<()> {
        let inner = self.inner.clone();
        let inner_token = token.as_inner();
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime.block_on(async move {
                inner
                    .wait_for_token(inner_token, std::time::Duration::from_millis(deadline_ms))
                    .await
            })
        })
        .map_err(map_wait_for_token_err)
    }

    fn close(&self) -> PyResult<()> {
        self.inner
            .close()
            .map_err(|e| CortexError::new_err(format!("close failed: {e}")))
    }

    /// True while the fold is running: False after `close()`, or
    /// after `"on_error": "stop"` halted it.
    fn is_running(&self) -> bool {
        self.inner.is_running()
    }
}
