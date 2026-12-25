//! Compute surface — `MeshDaemon` + `DaemonRuntime`.
//!
//! Users implement [`MeshDaemon`] and hand it to a [`DaemonRuntime`]
//! tied to a [`Mesh`] node. The runtime holds the
//! kind-keyed factory table, the per-daemon host registry, and the
//! lifecycle gate that decides when inbound migrations may land.
//!
//! This file is Stage 1 of
//! [`SDK_COMPUTE_SURFACE_PLAN.md`](../../../../../docs/internal/plans/SDK_COMPUTE_SURFACE_PLAN.md)
//! plus the lifecycle half of
//! [`DAEMON_RUNTIME_READINESS_PLAN.md`](../../../../../docs/internal/plans/DAEMON_RUNTIME_READINESS_PLAN.md):
//! local spawn / snapshot / stop, with an explicit
//! `Registering → Ready → ShuttingDown` fence. Migration is Stage 2;
//! the wire-level half of the readiness plan
//! (`MigrationFailureReason`) ships alongside it.
//!
//! # Example
//!
//! ```no_run
//! use std::sync::Arc;
//! use bytes::Bytes;
//! use net_sdk::{Identity, Mesh};
//! use net_sdk::compute::{
//!     CausalEvent, DaemonHostConfig, DaemonRuntime, MeshDaemon,
//! };
//! use net_sdk::capabilities::CapabilityFilter;
//! use net::adapter::net::compute::DaemonError as CoreDaemonError;
//!
//! struct EchoDaemon;
//! impl MeshDaemon for EchoDaemon {
//!     fn name(&self) -> &str { "echo" }
//!     fn requirements(&self) -> CapabilityFilter { CapabilityFilter::default() }
//!     fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, CoreDaemonError> {
//!         Ok(vec![event.payload.clone()])
//!     }
//! }
//!
//! # async fn example(mesh: Arc<Mesh>) -> Result<(), Box<dyn std::error::Error>> {
//! let rt = DaemonRuntime::new(mesh);
//! rt.register_factory("echo", || Box::new(EchoDaemon))?;
//! rt.start().await?;
//! let handle = rt.spawn("echo", Identity::generate(), DaemonHostConfig::default()).await?;
//! # Ok(())
//! # }
//! ```

use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;

use thiserror::Error;

pub use ::net::adapter::net::compute::{
    DaemonBindings, DaemonError as CoreDaemonError, DaemonHostConfig, DaemonStats, MeshDaemon,
    MigrationError, MigrationFailureReason, MigrationPhase, PlacementDecision, SchedulerError,
    SubscriptionBinding, SUBPROTOCOL_MIGRATION,
};
pub use ::net::adapter::net::state::causal::{CausalEvent, CausalLink};
pub use ::net::adapter::net::state::snapshot::StateSnapshot;

use ::net::adapter::net::channel::ChannelName;
use ::net::adapter::net::identity::PermissionToken;

use ::net::adapter::net::behavior::capability::CapabilitySet;
use ::net::adapter::net::compute::{
    chunk_snapshot, DaemonFactoryRegistry, DaemonHost, DaemonRegistry, MigrationMessage,
    MigrationOrchestrator, MigrationSourceHandler, MigrationTargetHandler, Scheduler,
    SubscriptionChange,
};
use ::net::adapter::net::identity::EntityId;
use ::net::adapter::net::subprotocol::{
    FailureCallback, JoinChannelCallback, MigrationHandlerHooks, MigrationOrchestratorPolicy,
    MigrationSubprotocolHandler, PostRestoreCallback, PreCleanupCallback, ReadinessCallback,
    SubscriptionsChangedCallback,
};

use crate::identity::Identity;
use crate::mesh::Mesh;

/// Arc-wrapped factory closure. Kind-keyed at the SDK layer; cloned
/// into the core `DaemonFactoryRegistry` at `spawn` time so a future
/// migration target can reconstruct the daemon by `origin_hash`.
type FactoryFn = Arc<dyn Fn() -> Box<dyn MeshDaemon> + Send + Sync>;

/// Errors from the SDK daemon runtime.
#[derive(Debug, Error)]
pub enum DaemonError {
    /// `start()` has not been called yet; the runtime is still in
    /// `Registering` and will not accept spawns or migrations.
    #[error("daemon runtime is not ready — call DaemonRuntime::start() first")]
    NotReady,
    /// `shutdown()` has been called; the runtime is permanently
    /// non-functional.
    #[error("daemon runtime has been shut down")]
    ShuttingDown,
    /// A delivery into a standby group was made from inside a
    /// standby-group member's own processing. The group holds its lock
    /// while a member processes, so the nested delivery could re-enter it
    /// or deadlock against another group; it is refused instead.
    #[error("delivery to {0:#x} refused: nested inside a standby group's delivery")]
    ReentrantDelivery(u64),
    /// Two `register_factory` calls used the same `kind` string.
    #[error("factory for kind '{0}' is already registered")]
    FactoryAlreadyRegistered(String),
    /// `spawn` / `spawn_from_snapshot` referenced an unregistered kind.
    #[error("no factory registered for kind '{0}'")]
    FactoryNotFound(String),
    /// The snapshot's `entity_id.origin_hash` does not match the
    /// identity handed to `spawn_from_snapshot`.
    #[error(
        "snapshot/identity mismatch: snapshot origin {snapshot:#x} != identity origin {identity:#x}"
    )]
    SnapshotIdentityMismatch { snapshot: u64, identity: u64 },
    /// Pass-through for errors surfaced by the core compute layer.
    #[error(transparent)]
    Core(#[from] CoreDaemonError),
    /// Pass-through for migration-layer errors.
    #[error("migration failed: {0}")]
    Migration(#[from] MigrationError),
    /// Structured failure reason surfaced by the migration
    /// dispatcher on the source side. Use
    /// [`MigrationFailureReason::is_retriable`] to decide whether
    /// the caller should back off and retry rather than propagating.
    #[error("migration failed: {0}")]
    MigrationFailed(MigrationFailureReason),
    /// The origin belongs to a standby group and is not its active member,
    /// so it does not accept inputs. BUG_AUDIT_2026_11_14 CGRP-08: before,
    /// such a delivery was processed by the demoted (or standby) host and
    /// never recorded for replay. Re-read the group's `active_origin()`.
    #[error("daemon {0:#x} is not its standby group's active member")]
    NotActive(u64),
}

// Runtime state machine. Encoded as `u8` so it rides in an
// `AtomicU8` without an extra layer of indirection. Values are
// stable across the lifetime of a `DaemonRuntime` and must not be
// reordered (release / acquire cmpxchg compares by value).
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum State {
    Registering = 0,
    Ready = 1,
    ShuttingDown = 2,
}

impl State {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => State::Registering,
            1 => State::Ready,
            2 => State::ShuttingDown,
            // `AtomicU8` is only written through `State::*` variants,
            // so any other value means memory corruption. Panic
            // loudly rather than silently misinterpret.
            other => panic!("daemon runtime: corrupt state byte {other}"),
        }
    }
}

/// Per-mesh compute runtime.
///
/// Holds the kind-keyed factory table, the per-daemon host registry,
/// and the `Registering → Ready → ShuttingDown` lifecycle gate. One
/// `DaemonRuntime` per [`Mesh`]; clone the handle freely — the inner
/// state is `Arc`-shared.
#[derive(Clone)]
pub struct DaemonRuntime {
    inner: Arc<Inner>,
}

struct Inner {
    mesh: Arc<Mesh>,
    state: AtomicU8,
    /// SDK-side kind → factory map. The migration target path reaches
    /// into the core `factory_registry` below by `origin_hash`;
    /// `kind` is SDK sugar so the *caller* can spawn without knowing
    /// the underlying keypair.
    factories: RwLock<HashMap<String, FactoryFn>>,
    /// Core registry — shared with the migration target handler so
    /// daemons restored from an inbound snapshot land in the same
    /// map a local `spawn` uses.
    registry: Arc<DaemonRegistry>,
    /// Core scheduler — built once at `new()` from the mesh's
    /// shared `CapabilityIndex`. Used by the `groups` feature's
    /// `ReplicaGroup` / `ForkGroup` / `StandbyGroup` for
    /// capability-based placement.
    ///
    /// `local_caps` is `CapabilitySet::default()` because the mesh
    /// doesn't currently expose the locally-announced caps as a
    /// readable snapshot. The only behavioral impact is that
    /// capability-filtered daemons which could run locally won't
    /// get `LocalPreferred` short-circuit placement — they fall
    /// through to the `CapabilityIndex::query` path, which still
    /// returns the local node (with the right announcements) and
    /// places correctly. Revisit when a `MeshNode::local_caps()`
    /// getter lands.
    #[cfg_attr(not(feature = "groups"), allow(dead_code))]
    scheduler: Arc<Scheduler>,
    /// Core factory registry, keyed by `origin_hash`. `spawn` mirrors
    /// each SDK-side kind registration into this map with the
    /// concrete keypair attached so the migration target restores
    /// through the existing `DaemonFactoryRegistry::construct` path.
    factory_registry: Arc<DaemonFactoryRegistry>,
    /// Migration orchestrator, owned by this node. Orchestrates the
    /// 6-phase state machine when this node initiates a migration.
    orchestrator: Arc<MigrationOrchestrator>,
    /// Migration source handler — drives the source side when THIS
    /// node is the source of a migration.
    source_handler: Arc<MigrationSourceHandler>,
    /// Migration target handler — drives the target side when THIS
    /// node is the target of a migration.
    target_handler: Arc<MigrationTargetHandler>,
    /// Most recent `MigrationFailureReason` observed on the source
    /// side for each migration, keyed by `daemon_origin`. Populated
    /// by the dispatcher's failure callback; consumed by
    /// `MigrationHandle::wait` to surface the reason to the caller.
    /// Mutex because the SDK's dependency set doesn't include
    /// `dashmap` directly, and this map sees low write frequency
    /// (one entry per failed migration).
    recent_failures: Mutex<HashMap<u64, MigrationFailureReason>>,
    /// Channels this node has joined for a daemon that is moving here and
    /// does not have them in its ledger yet, by daemon.
    joined_early: Mutex<HashMap<u64, Vec<SubscriptionBinding>>>,
    /// Serializes node-level channel membership changes against the
    /// daemon ledgers. A subscribe records its ledger entry only after the
    /// wire join, so without this an unsubscribe / stop / migration
    /// teardown running in that window saw no other holder and left the
    /// node — cutting off the daemon whose join had just been acked (code
    /// review 2026-10-11, RUST-3). Held across the wire call; async.
    membership: tokio::sync::Mutex<()>,
    /// The tokio runtime [`DaemonRuntime::start`] ran on, captured there
    /// so work started from a synchronous entry point can still spawn.
    /// A group's `scale_to` is sync and the Go (cgo thread) and Python
    /// (`py.detach`) bindings call it from threads with no current
    /// runtime, where `Handle::try_current()` fails.
    #[cfg_attr(not(feature = "groups"), allow(dead_code))]
    runtime: std::sync::OnceLock<tokio::runtime::Handle>,
    /// Test-only knob: when set to `true`, the readiness callback
    /// reports "not ready" even when the runtime is in `Ready`.
    /// Lets integration tests drive the `NotReady` retry path
    /// without racing against runtime startup. Defaults to `false`;
    /// production code should not touch it.
    simulate_not_ready: AtomicBool,
    /// Test-only stall injected into `spawn` between the
    /// `require_ready` check and the registry inserts. Measured
    /// in milliseconds; `0` = no stall (production default). See
    /// [`DaemonRuntime::set_spawn_stall_ms`].
    spawn_stall_ms: std::sync::atomic::AtomicU32,
    /// Test-only stall injected into `start` between installing
    /// the migration handler and the Registering→Ready CAS.
    /// Measured in milliseconds; `0` = no stall.
    start_stall_ms: std::sync::atomic::AtomicU32,
    /// The one migration handler this runtime installs (SUBP-02). Built
    /// once and shared by every `start` call: the handler owns local state
    /// (the chunk reassembler), so two concurrent `start`s that each built
    /// and installed their own let the later install replace a handler a
    /// transfer had already begun on, losing its partial chunks.
    ///
    /// Held **weakly**. The handler's hooks carry `Arc<Inner>` clones, so
    /// a strong reference here is a cycle (`Inner` → handler → `Inner`)
    /// that `shutdown`'s `clear_migration_handler` cannot break: the
    /// runtime, its mesh and the `MeshNode` under it then outlive every
    /// handle (the C `compute` consumer's LeakSanitizer run caught it).
    /// The mesh owns the installed handler; the starting caller owns it
    /// from build to install. Either keeps this upgradeable for as long
    /// as a concurrent `start` can be looking for it.
    migration_handler: Mutex<std::sync::Weak<MigrationSubprotocolHandler>>,
    /// Per-origin delivery interceptors, consulted BEFORE the registry.
    /// An interceptor performs the delivery itself. BUG_AUDIT_2026_11_14
    /// CGRP-08: a standby group installs one per member so that
    /// processing an input and recording it for replay happen in one
    /// critical section of the group lock, and a demoted member refuses
    /// inputs. One interceptor per origin; the id identifies it on drop.
    #[cfg_attr(not(feature = "groups"), allow(dead_code))]
    interceptors: Mutex<HashMap<u64, (u64, DeliverInterceptor)>>,
    /// Monotonic id minted by `register_deliver_interceptor`, used by
    /// the returned `InterceptorHandle` to identify its entry on drop.
    #[cfg_attr(not(feature = "groups"), allow(dead_code))]
    observer_id_counter: std::sync::atomic::AtomicU64,
    /// Source-side migration authority, baked into the subprotocol
    /// handler at `start()`. Defaults to the fail-closed
    /// `LocalOnly`; see
    /// [`DaemonRuntime::set_migration_orchestrator_policy`].
    orchestrator_policy: Mutex<MigrationOrchestratorPolicy>,
}

/// A delivery interceptor registered against an `origin_hash`. It
/// replaces the registry delivery for that origin and returns its
/// outputs. See the `interceptors` field on [`Inner`].
#[cfg_attr(not(feature = "groups"), allow(dead_code))]
pub(crate) type DeliverInterceptor =
    Arc<dyn Fn(&CausalEvent) -> Result<Vec<CausalEvent>, DaemonError> + Send + Sync>;

/// Handle returned by [`DaemonRuntime::register_deliver_interceptor`];
/// dropping it removes the interceptor (if it is still the one installed).
#[cfg_attr(not(feature = "groups"), allow(dead_code))]
pub(crate) struct InterceptorHandle {
    runtime: std::sync::Weak<Inner>,
    origin: u64,
    id: u64,
}

impl Drop for InterceptorHandle {
    fn drop(&mut self) {
        if let Some(inner) = self.runtime.upgrade() {
            let mut map = inner.interceptors.lock();
            if map.get(&self.origin).is_some_and(|(id, _)| *id == self.id) {
                map.remove(&self.origin);
            }
        }
    }
}

impl DaemonRuntime {
    /// Attach a runtime to an existing [`Mesh`]. Stage 1 does not
    /// consume the `Mesh` — users keep their `Arc<Mesh>` for channel
    /// registration, subscription, and the rest of the non-compute
    /// surface. Stage 2 will install the migration subprotocol
    /// handler when [`Self::start`] runs; until then inbound
    /// migration messages (if any) are silently dropped by the core,
    /// same as today.
    pub fn new(mesh: Arc<Mesh>) -> Self {
        let local_node_id = mesh.inner().node_id();
        let registry = Arc::new(DaemonRegistry::new());
        let factory_registry = Arc::new(DaemonFactoryRegistry::new());
        let source_handler = Arc::new(MigrationSourceHandler::new(registry.clone()));
        // Wire `source_handler` into the orchestrator so
        // local-source migrations register the migration in the
        // source-side handler — without this, post-snapshot events
        // are silently mutated into the source daemon's state and
        // lost at cutover. See
        // `MigrationOrchestrator::with_source_handler`.
        let orchestrator = Arc::new(
            MigrationOrchestrator::new(registry.clone(), local_node_id)
                .with_source_handler(source_handler.clone()),
        );
        let target_handler = Arc::new(MigrationTargetHandler::new_with_factories(
            registry.clone(),
            factory_registry.clone(),
        ));
        // Scheduler shares the mesh's `CapabilityFold`, so
        // announcements the mesh publishes become visible to
        // placement queries immediately. `CapabilitySet::default()`
        // for `local_caps` is a known gap — see the `scheduler`
        // field's docstring on [`Inner`].
        let scheduler = Arc::new(Scheduler::new(
            mesh.inner().capability_fold().clone(),
            local_node_id,
            CapabilitySet::default(),
        ));
        Self {
            inner: Arc::new(Inner {
                mesh,
                state: AtomicU8::new(State::Registering as u8),
                factories: RwLock::new(HashMap::new()),
                registry,
                scheduler,
                factory_registry,
                orchestrator,
                source_handler,
                target_handler,
                recent_failures: Mutex::new(HashMap::new()),
                joined_early: Mutex::new(HashMap::new()),
                membership: tokio::sync::Mutex::new(()),
                runtime: std::sync::OnceLock::new(),
                simulate_not_ready: AtomicBool::new(false),
                spawn_stall_ms: std::sync::atomic::AtomicU32::new(0),
                start_stall_ms: std::sync::atomic::AtomicU32::new(0),
                migration_handler: Mutex::new(std::sync::Weak::new()),
                interceptors: Mutex::new(HashMap::new()),
                observer_id_counter: std::sync::atomic::AtomicU64::new(1),
                orchestrator_policy: Mutex::new(MigrationOrchestratorPolicy::default()),
            }),
        }
    }

    /// Name the nodes allowed to drive a migration against daemons
    /// hosted by this runtime, and to bring this runtime a daemon whose
    /// snapshot is not signed: from an older source, or one that runs the
    /// daemon without its private key. A signed one needs no such permission.
    ///
    /// Defaults to [`MigrationOrchestratorPolicy::LocalOnly`], which
    /// refuses every remote `TakeSnapshot`. A cross-node migration
    /// therefore requires the **source** to name its orchestrator:
    ///
    /// ```no_run
    /// # use net_sdk::compute::DaemonRuntime;
    /// # use net::adapter::net::subprotocol::MigrationOrchestratorPolicy;
    /// # fn f(runtime: &DaemonRuntime, control_plane_node: u64) -> Result<(), Box<dyn std::error::Error>> {
    /// runtime.set_migration_orchestrator_policy(
    ///     MigrationOrchestratorPolicy::allowlist([control_plane_node]),
    /// )?;
    /// # Ok(()) }
    /// ```
    ///
    /// Must be called before [`Self::start`]: the policy is baked into
    /// the subprotocol handler when the handler is installed. Calling
    /// it afterwards returns [`DaemonError::ShuttingDown`] on a
    /// torn-down runtime and a `ProcessFailed` core error on a
    /// started one, rather than silently doing nothing — a security
    /// control that quietly fails to apply is worse than one that
    /// refuses.
    pub fn set_migration_orchestrator_policy(
        &self,
        policy: MigrationOrchestratorPolicy,
    ) -> Result<(), DaemonError> {
        match self.state() {
            State::Registering => {
                *self.inner.orchestrator_policy.lock() = policy;
                Ok(())
            }
            State::Ready => Err(DaemonError::Core(CoreDaemonError::ProcessFailed(
                "migration orchestrator policy must be set before start(); the running \
                 handler already captured the previous policy"
                    .into(),
            ))),
            State::ShuttingDown => Err(DaemonError::ShuttingDown),
        }
    }

    /// Install a delivery interceptor for `origin`, replacing any earlier
    /// one. Every `deliver(origin, event)` calls it instead of the
    /// registry. `pub(crate)`: only the SDK's standby group uses it
    /// (CGRP-08).
    #[cfg_attr(not(feature = "groups"), allow(dead_code))]
    pub(crate) fn register_deliver_interceptor(
        &self,
        origin: u64,
        cb: DeliverInterceptor,
    ) -> InterceptorHandle {
        let id = self
            .inner
            .observer_id_counter
            .fetch_add(1, Ordering::Relaxed);
        self.inner.interceptors.lock().insert(origin, (id, cb));
        InterceptorHandle {
            runtime: Arc::downgrade(&self.inner),
            origin,
            id,
        }
    }

    /// Register a factory for a daemon type. `kind` is a user-chosen
    /// string shared across every node that may host this daemon.
    /// Second registrations of the same `kind` return
    /// [`DaemonError::FactoryAlreadyRegistered`].
    ///
    /// Valid in both `Registering` and `Ready` states; the runtime
    /// permits new kinds to appear at runtime. Only `ShuttingDown`
    /// rejects.
    ///
    /// # Migration targeting
    ///
    /// `register_factory` alone is **not sufficient** to accept
    /// inbound migrations — it registers the kind-to-closure mapping
    /// only on the SDK side. The core migration dispatcher looks up
    /// factories by `origin_hash` (the daemon's identity), not by
    /// `kind`, because the migration wire protocol doesn't carry a
    /// kind string; the target couldn't pick the right factory from
    /// an inbound snapshot without an explicit binding.
    ///
    /// To accept migrations for a specific daemon, the target must
    /// ALSO call one of:
    ///
    /// - [`Self::expect_migration`] `(kind, origin_hash, config)` —
    ///   placeholder factory keyed by `origin_hash`; the envelope
    ///   on the snapshot supplies the keypair at restore time.
    ///   This is the common case.
    /// - [`Self::register_migration_target_identity`] `(kind,
    ///   identity, config)` — pre-provisions the keypair as a
    ///   fallback when the source migrates with
    ///   `transport_identity: false`.
    ///
    /// Or spawn the daemon locally first (via [`Self::spawn`]);
    /// spawn seeds both the SDK map and the core registry, so a
    /// daemon that migrated out and migrates back in on the same
    /// node is covered without extra calls.
    pub fn register_factory<F>(&self, kind: &str, factory: F) -> Result<(), DaemonError>
    where
        F: Fn() -> Box<dyn MeshDaemon> + Send + Sync + 'static,
    {
        if self.state() == State::ShuttingDown {
            return Err(DaemonError::ShuttingDown);
        }
        // `contains_key` + `insert` would be atomic under the
        // single `write` guard, but the `entry` API makes
        // atomicity self-evident in one expression — no opening
        // for a future reviewer to wonder whether the check and
        // the insert can drift across two separately-acquired
        // guards.
        let mut map = self.inner.factories.write();
        match map.entry(kind.to_string()) {
            std::collections::hash_map::Entry::Occupied(_) => {
                Err(DaemonError::FactoryAlreadyRegistered(kind.to_string()))
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(Arc::new(factory));
                Ok(())
            }
        }
    }

    /// Promote to `Ready`. Idempotent — a second call on an already-
    /// `Ready` runtime is a no-op; a call on a `ShuttingDown` runtime
    /// returns [`DaemonError::ShuttingDown`].
    ///
    /// Wires the migration subprotocol (`0x0500`) handler into the
    /// mesh so inbound `TakeSnapshot` / `SnapshotReady` / etc.
    /// messages reach the orchestrator / source / target handlers
    /// owned by this runtime. Installing is idempotent w.r.t.
    /// multiple `start` calls — the `ArcSwapOption` on the mesh
    /// swaps the same handler in on each call.
    pub async fn start(&self) -> Result<(), DaemonError> {
        loop {
            match self.state() {
                State::Registering => {
                    // Install the migration subprotocol handler
                    // **before** publishing `Ready`. Other threads
                    // that observe `Ready` must be able to rely on
                    // the handler being live: the previous ordering
                    // (CAS → install) left a window where a
                    // concurrent caller read `Ready`, began a
                    // migration, and sent `SnapshotReady` onto a
                    // mesh whose handler slot was still empty —
                    // the dispatcher's no-handler fallback would
                    // synthesise `ComputeNotSupported`, aborting
                    // the migration nondeterministically during
                    // startup.
                    //
                    // Double-install is safe because both installs are
                    // the SAME handler: it is built once per runtime
                    // (SUBP-02). Two separately built handlers were not
                    // equivalent: each owns its own chunk reassembler,
                    // so a later install replaced the handler a transfer
                    // had begun on and its partial chunks were lost.
                    let handler = {
                        let mut slot = self.inner.migration_handler.lock();
                        match slot.upgrade() {
                            Some(handler) => handler,
                            None => {
                                let handler = Arc::new(self.build_migration_handler());
                                *slot = Arc::downgrade(&handler);
                                handler
                            }
                        }
                    };
                    self.inner.mesh.inner().set_migration_handler(handler);

                    // Test-only stall between install and CAS so
                    // integration tests can race `shutdown` in. In
                    // production the atomic load is 0 and this is
                    // a no-op.
                    let stall_ms = self.inner.start_stall_ms.load(Ordering::Acquire);
                    if stall_ms > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(stall_ms as u64)).await;
                    }

                    let swap = self.inner.state.compare_exchange(
                        State::Registering as u8,
                        State::Ready as u8,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                    if swap.is_ok() {
                        return Ok(());
                    }
                    // Lost the CAS. State is now either `Ready`
                    // (another `start` caller beat us) or
                    // `ShuttingDown` (a concurrent `shutdown`
                    // raced past our install). Handle the second
                    // case explicitly — otherwise a torn-down
                    // runtime would leave a live handler on the
                    // mesh, accepting migration traffic and firing
                    // callbacks against stale registry state.
                    //
                    // Under the `Ready` case we leave the handler
                    // installed: it is the one instance the winner
                    // installed too (SUBP-02).
                    if self.state() == State::ShuttingDown {
                        self.inner.mesh.inner().clear_migration_handler();
                        return Err(DaemonError::ShuttingDown);
                    }
                    // CAS lost to another `start` that won the
                    // race — loop to re-classify and return Ok on
                    // the `Ready` arm.
                }
                State::Ready => return Ok(()),
                State::ShuttingDown => return Err(DaemonError::ShuttingDown),
            }
        }
    }

    /// Construct the migration subprotocol handler with every
    /// hook wired — identity context, channel-rebind replay,
    /// unsubscribe teardown, readiness predicate, failure
    /// observer. Extracted so [`Self::start`] can install it
    /// before the atomic state flip (race fix) without burying
    /// the construction inline.
    fn build_migration_handler(&self) -> MigrationSubprotocolHandler {
        let local_node_id = self.inner.mesh.inner().node_id();
        // Ask the core crate to build the context. The Noise static
        // private key is captured inside closures the core owns and
        // never crosses this boundary as raw bytes — see
        // `MeshNode::migration_identity_context`.
        let ctx = self.inner.mesh.inner().migration_identity_context();
        // Capture the active tokio Handle so the substrate callbacks
        // can spawn even when fired from a thread that doesn't have a
        // current runtime (e.g. an FFI trampoline driving the
        // migration handler synchronously from a Go test). The
        // substrate explicitly calls these hooks synchronously and
        // expects them to `tokio::spawn` the actual work — without an
        // explicit Handle, `tokio::spawn` panics with "no reactor
        // running" on non-runtime threads.
        //
        // Safe to call `Handle::current()` here: `build_migration_handler`
        // is only invoked from `pub async fn start`, which always
        // runs inside a tokio runtime.
        let rt = tokio::runtime::Handle::current();
        // Kept for sync entry points that spawn later (group shrink
        // teardown, CGRP-10). First `start` wins; a racing second
        // `start` runs on the same runtime in practice.
        let _ = self.inner.runtime.set(rt.clone());
        let inner_for_rebind = self.inner.clone();
        let rt_for_rebind = rt.clone();
        let post_restore: PostRestoreCallback = Arc::new(move |origin_hash: u64| {
            let inner = inner_for_rebind.clone();
            rt_for_rebind.spawn(async move {
                replay_subscriptions(inner, origin_hash).await;
            });
        });
        let inner_for_changes = self.inner.clone();
        let rt_for_changes = rt.clone();
        let subscriptions_changed: SubscriptionsChangedCallback =
            Arc::new(move |origin_hash: u64, changed| {
                let inner = inner_for_changes.clone();
                rt_for_changes.spawn(async move {
                    // The ledger has these now.
                    inner.joined_early.lock().remove(&origin_hash);
                    sync_subscriptions(&inner, origin_hash, changed).await;
                });
            });
        let inner_for_join = self.inner.clone();
        let rt_for_join = rt.clone();
        let join_channel: JoinChannelCallback =
            Arc::new(move |origin_hash: u64, source_node: u64, sub| {
                let inner = inner_for_join.clone();
                rt_for_join.spawn(async move {
                    join_early(&inner, origin_hash, source_node, sub).await;
                });
            });
        let inner_for_teardown = self.inner.clone();
        let rt_for_teardown = rt.clone();
        let pre_cleanup: PreCleanupCallback = Arc::new(move |origin_hash: u64| {
            // Snapshot the ledger BEFORE cleanup drops the host —
            // after that, the ledger is gone. Spawn async
            // unsubscribes so the dispatcher thread returns
            // immediately.
            let bindings = inner_for_teardown
                .registry
                .with_host(origin_hash, |host| host.bindings_snapshot().subscriptions)
                .unwrap_or_default();
            if bindings.is_empty() {
                return;
            }
            let inner = inner_for_teardown.clone();
            rt_for_teardown.spawn(async move {
                teardown_subscriptions(inner, origin_hash, bindings).await;
            });
        });
        let inner_for_readiness = self.inner.clone();
        let readiness: ReadinessCallback = Arc::new(move || {
            // Test-only: `simulate_not_ready` flips the predicate
            // to false regardless of the underlying lifecycle
            // state. Honour it first so integration tests can
            // drive the NotReady retry path.
            if inner_for_readiness
                .simulate_not_ready
                .load(Ordering::Acquire)
            {
                return false;
            }
            inner_for_readiness.state.load(Ordering::Acquire) == State::Ready as u8
        });
        let inner_for_failure = self.inner.clone();
        let rt_for_failure = rt.clone();
        let failure: FailureCallback =
            Arc::new(move |origin_hash: u64, reason: MigrationFailureReason| {
                inner_for_failure
                    .recent_failures
                    .lock()
                    .insert(origin_hash, reason);
                let joined = inner_for_failure.joined_early.lock().remove(&origin_hash);
                if let Some(joined) = joined {
                    // For a daemon that does not come after all.
                    let inner = inner_for_failure.clone();
                    rt_for_failure.spawn(async move {
                        let _membership = inner.membership.lock().await;
                        leave_unheld_channels(&inner, None, joined).await;
                    });
                }
            });
        MigrationSubprotocolHandler::with_hooks(
            self.inner.orchestrator.clone(),
            self.inner.source_handler.clone(),
            self.inner.target_handler.clone(),
            local_node_id,
            MigrationHandlerHooks {
                identity: Some(ctx),
                post_restore: Some(post_restore),
                subscriptions_changed: Some(subscriptions_changed),
                join_channel: Some(join_channel),
                pre_cleanup: Some(pre_cleanup),
                readiness: Some(readiness),
                failure: Some(failure),
                orchestrator_policy: self.inner.orchestrator_policy.lock().clone(),
            },
        )
    }

    /// Tear down the runtime. Unregisters every local daemon host,
    /// clears the factory registry, and transitions state to
    /// `ShuttingDown`. Subsequent calls on this runtime fail with
    /// [`DaemonError::ShuttingDown`]. A second `shutdown` is a no-op.
    pub async fn shutdown(&self) -> Result<(), DaemonError> {
        // Mark ShuttingDown first so new spawns / registrations
        // immediately short-circuit. The store isn't a CAS — a
        // `ShuttingDown → ShuttingDown` re-store is cheap and
        // benign.
        self.inner
            .state
            .store(State::ShuttingDown as u8, Ordering::Release);

        // Drain the registry. `list()` snapshots origin_hashes under
        // its internal read guard; iterating is safe because we own
        // the unregister path.
        let origins: Vec<u64> = self
            .inner
            .registry
            .list()
            .into_iter()
            .map(|(origin, _)| origin)
            .collect();
        for origin in origins {
            let _ = self.inner.registry.unregister(origin);
            self.inner.factory_registry.remove(origin);
        }
        // Drop any leftover migration-failure entries so they
        // don't count against the process's memory footprint after
        // shutdown. The runtime is permanently non-functional at
        // this point, so no one will consume them.
        self.inner.recent_failures.lock().clear();
        // Uninstall the migration subprotocol handler. The
        // handler carries `Arc` clones into our `Inner` — leaving
        // it installed keeps the runtime's internals alive via
        // the mesh even after we've drained every registry, and
        // would accept inbound migration traffic that now
        // unconditionally fails (empty registry). The happy-path
        // teardown should leave the mesh in the same shape it
        // had before `start()`.
        self.inner.mesh.inner().clear_migration_handler();
        Ok(())
    }

    /// **Test-only.** Force the readiness predicate seen by the
    /// migration dispatcher to return `false` regardless of
    /// lifecycle state — simulates a target that's still in
    /// `Registering` even after `start()` has run. Lets
    /// integration tests exercise the `NotReady` retry path
    /// without racing against runtime startup.
    ///
    /// No effect on `is_ready()` or `spawn` / `stop` — those use
    /// the underlying `state` directly. Only the dispatcher's
    /// readiness predicate is affected.
    pub fn simulate_not_ready(&self, flag: bool) {
        self.inner.simulate_not_ready.store(flag, Ordering::Release);
    }

    /// **Test-only.** Inject a sleep inside `spawn` between the
    /// initial `require_ready` check and the registry inserts,
    /// giving integration tests a deterministic window to race
    /// `shutdown` against. Duration is stored as millis; `0`
    /// disables.
    #[doc(hidden)]
    pub fn set_spawn_stall_ms(&self, millis: u32) {
        self.inner.spawn_stall_ms.store(millis, Ordering::Release);
    }

    /// **Test-only.** Inject a sleep inside `start` between the
    /// handler install and the Registering→Ready CAS. Used to
    /// deterministically race `shutdown` against a mid-flight
    /// `start` so tests can verify the handler-cleanup path.
    #[doc(hidden)]
    pub fn set_start_stall_ms(&self, millis: u32) {
        self.inner.start_stall_ms.store(millis, Ordering::Release);
    }

    /// Readiness accessor for tests + operators. `true` iff the
    /// runtime has transitioned to `Ready` and has not yet begun
    /// shutting down.
    pub fn is_ready(&self) -> bool {
        self.state() == State::Ready
    }

    /// Spawn a daemon of `kind` under the caller-provided
    /// [`Identity`]. The identity's keypair seeds the daemon's
    /// `origin_hash` + `entity_id`; the runtime registers both the
    /// live host and a kind-keyed factory in the core registry so a
    /// future migration target can reconstruct the daemon through
    /// the existing `DaemonFactoryRegistry::construct` path.
    ///
    /// The returned [`DaemonHandle`] is clone-safe; dropping it does
    /// not stop the daemon. Call [`Self::stop`] explicitly.
    pub async fn spawn(
        &self,
        kind: &str,
        identity: Identity,
        config: DaemonHostConfig,
    ) -> Result<DaemonHandle, DaemonError> {
        self.require_ready()?;
        // Test-only stall between the readiness check and the
        // registry inserts. In production `spawn_stall_ms` is
        // always 0 and this branch is a no-op.
        let stall_ms = self.inner.spawn_stall_ms.load(Ordering::Acquire);
        if stall_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(stall_ms as u64)).await;
        }
        let factory = self.factory_for_kind(kind)?;
        let daemon = (factory)();
        let keypair = identity.keypair().as_ref().clone();
        let origin_hash = keypair.origin_hash();
        let entity_id = keypair.entity_id().clone();

        // Mirror the factory into the core registry BEFORE registering
        // the host, so a migration-target handler that catches up on
        // this origin mid-spawn always sees a consistent view. Atomic
        // on collision: if another daemon already claims this
        // `origin_hash`, bail without mutating either registry —
        // otherwise the rollback below would strip the factory entry
        // for the *existing* daemon and silently break its future
        // migratability.
        let factory_for_core = factory.clone();
        self.inner
            .factory_registry
            .register(keypair.clone(), config.clone(), move || {
                (factory_for_core)()
            })
            .map_err(DaemonError::Core)?;

        let host = DaemonHost::new(daemon, keypair, config);
        // `DaemonRegistry::register` errors on origin_hash collisions
        // — two daemons can't share the same identity.
        //
        // Rolling back our `factory_registry` insert is safe
        // because `factory_registry::register` is atomic on
        // collision: since our call above *succeeded*, the slot
        // was empty and we exclusively own it. No other code path
        // replaces an occupied slot (`register` /
        // `register_placeholder` both error on collision;
        // `remove` / `take` only remove their caller's own
        // entries), so the entry we're about to remove is still
        // ours. The rollback cannot affect a pre-existing
        // placeholder or another daemon's factory entry.
        if let Err(e) = self.inner.registry.register(host) {
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::Core(e));
        }

        // Post-insert fence: `shutdown` may have raced past our
        // initial `require_ready()` and already swept the
        // registries. In that case our entries are either already
        // gone (shutdown saw them in its sweep) or will outlive
        // shutdown's sweep (we inserted after `list()`). Roll back
        // unconditionally under the ShuttingDown branch so no
        // zombie daemon survives the torn-down runtime; the
        // rollback's `unregister` / `remove` calls are idempotent
        // no-ops if shutdown already drained our slot.
        if self.state() == State::ShuttingDown {
            let _ = self.inner.registry.unregister(origin_hash);
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::ShuttingDown);
        }

        Ok(DaemonHandle {
            origin_hash,
            entity_id,
            inner: self.inner.clone(),
        })
    }

    /// Spawn a daemon with a caller-supplied `MeshDaemon` instance,
    /// bypassing the SDK-side kind-factory lookup.
    ///
    /// Used by language-binding layers (currently: the NAPI `compute`
    /// module) that build daemon instances via cross-FFI dispatch —
    /// the factory closure for such a daemon can't be a plain
    /// `Fn() -> Box<dyn MeshDaemon>` because constructing the
    /// daemon requires an awaitable call into the host language.
    /// The binding does the await itself, hands in the resulting
    /// `Box<dyn MeshDaemon>`, and this method does the rest of
    /// what [`Self::spawn`] does: register the `(origin_hash →
    /// kind-factory)` mirror in the core registry so future
    /// migrations can reconstruct the daemon, insert the host,
    /// and run the same shutdown-race fence.
    ///
    /// `kind_factory` is the closure the core registry stores for
    /// migration-target reconstruction; it must be re-callable
    /// (migration targets call it when they restore the daemon
    /// on another node). Bindings typically build this by cloning
    /// the same TSFN used for the initial spawn.
    pub async fn spawn_with_daemon<F>(
        &self,
        identity: Identity,
        config: DaemonHostConfig,
        daemon: Box<dyn MeshDaemon>,
        kind_factory: F,
    ) -> Result<DaemonHandle, DaemonError>
    where
        F: Fn() -> Box<dyn MeshDaemon> + Send + Sync + 'static,
    {
        self.require_ready()?;
        // Same test-only stall as `spawn` — tests race shutdown
        // against this path too.
        let stall_ms = self.inner.spawn_stall_ms.load(Ordering::Acquire);
        if stall_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(stall_ms as u64)).await;
        }
        let keypair = identity.keypair().as_ref().clone();
        let origin_hash = keypair.origin_hash();
        let entity_id = keypair.entity_id().clone();

        // Mirror the caller-supplied kind_factory into the core
        // registry. Same atomic-register semantics as `spawn` —
        // if another daemon already claims this origin_hash, bail
        // without touching state.
        self.inner
            .factory_registry
            .register(keypair.clone(), config.clone(), kind_factory)
            .map_err(DaemonError::Core)?;

        let host = DaemonHost::new(daemon, keypair, config);
        if let Err(e) = self.inner.registry.register(host) {
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::Core(e));
        }

        // Post-insert shutdown fence, matching `spawn`. Without
        // this, a concurrent `shutdown()` that raced past our
        // `require_ready` check and already swept the registries
        // would leave a zombie daemon live in the torn-down
        // runtime.
        if self.state() == State::ShuttingDown {
            let _ = self.inner.registry.unregister(origin_hash);
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::ShuttingDown);
        }

        Ok(DaemonHandle {
            origin_hash,
            entity_id,
            inner: self.inner.clone(),
        })
    }

    /// Spawn a daemon from a caller-supplied instance and restore its
    /// state from `snapshot`, bypassing the SDK-side kind-factory
    /// lookup. Parallels [`Self::spawn_with_daemon`] for restore.
    ///
    /// Used by language-binding layers whose daemons are built via
    /// cross-FFI dispatch — construction goes through the host
    /// language, then the binding hands the built `Box<dyn MeshDaemon>`
    /// (already wired to its TSFN bridge) plus the `kind_factory`
    /// closure used by the core registry for migration-target
    /// reconstruction.
    pub async fn spawn_from_snapshot_with_daemon<F>(
        &self,
        identity: Identity,
        snapshot: StateSnapshot,
        config: DaemonHostConfig,
        daemon: Box<dyn MeshDaemon>,
        kind_factory: F,
    ) -> Result<DaemonHandle, DaemonError>
    where
        F: Fn() -> Box<dyn MeshDaemon> + Send + Sync + 'static,
    {
        self.require_ready()?;
        let keypair = identity.keypair().as_ref().clone();
        let origin_hash = keypair.origin_hash();
        let entity_id = keypair.entity_id().clone();

        // Full `entity_id` comparison — see `spawn_from_snapshot` for
        // the birthday-collision rationale.
        if snapshot.entity_id != entity_id {
            return Err(DaemonError::SnapshotIdentityMismatch {
                snapshot: snapshot.entity_id.origin_hash(),
                identity: origin_hash,
            });
        }

        self.inner
            .factory_registry
            .register(keypair.clone(), config.clone(), kind_factory)
            .map_err(DaemonError::Core)?;

        let host = match DaemonHost::from_snapshot(daemon, keypair, &snapshot, config) {
            Ok(h) => h,
            Err(e) => {
                self.inner.factory_registry.remove(origin_hash);
                return Err(DaemonError::Core(e));
            }
        };

        if let Err(e) = self.inner.registry.register(host) {
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::Core(e));
        }

        if self.state() == State::ShuttingDown {
            let _ = self.inner.registry.unregister(origin_hash);
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::ShuttingDown);
        }

        Ok(DaemonHandle {
            origin_hash,
            entity_id,
            inner: self.inner.clone(),
        })
    }

    /// Spawn a daemon of `kind` and restore its state from `snapshot`.
    /// The snapshot's `entity_id` must match the caller's
    /// [`Identity`]; mismatch returns
    /// [`DaemonError::SnapshotIdentityMismatch`] before any side
    /// effects land.
    pub async fn spawn_from_snapshot(
        &self,
        kind: &str,
        identity: Identity,
        snapshot: StateSnapshot,
        config: DaemonHostConfig,
    ) -> Result<DaemonHandle, DaemonError> {
        self.require_ready()?;
        let factory = self.factory_for_kind(kind)?;
        let keypair = identity.keypair().as_ref().clone();
        let origin_hash = keypair.origin_hash();
        let entity_id = keypair.entity_id().clone();

        // Compare the **full** 32-byte `entity_id`, not just the
        // 64-bit `origin_hash` projection. `origin_hash` is a
        // birthday-bounded 64-bit hash of the ed25519 public key;
        // two legitimately-different identities can collide on
        // `origin_hash` with probability ~2^-32 after ~4B daemons.
        // A collision would let the *wrong* identity restore the
        // snapshot, producing a daemon signed under one pubkey
        // but claiming to be another — downstream signatures then
        // verify against the wrong key and the daemon silently
        // produces outputs no peer accepts.
        if snapshot.entity_id != entity_id {
            return Err(DaemonError::SnapshotIdentityMismatch {
                snapshot: snapshot.entity_id.origin_hash(),
                identity: origin_hash,
            });
        }

        let daemon = (factory)();
        // Atomic register: collision here means some other daemon
        // (live or a previous spawn_from_snapshot in-flight) already
        // owns this `origin_hash`. Bail without touching the other
        // daemon's state — the later rollback would otherwise remove
        // the victim's factory entry and silently break its future
        // migratability.
        let factory_for_core = factory.clone();
        self.inner
            .factory_registry
            .register(keypair.clone(), config.clone(), move || {
                (factory_for_core)()
            })
            .map_err(DaemonError::Core)?;

        let host = match DaemonHost::from_snapshot(daemon, keypair, &snapshot, config) {
            Ok(h) => h,
            Err(e) => {
                // Same rollback-safety argument as in `spawn`:
                // atomic `factory_registry::register` above means
                // we exclusively own the slot, and nothing else
                // can replace an occupied slot. Removing here
                // cleans up strictly our insert — an adjacent
                // pre-existing placeholder (e.g. from
                // `expect_migration`) would have made our
                // register fail atomically upstream, and we'd
                // never have reached this branch.
                self.inner.factory_registry.remove(origin_hash);
                return Err(DaemonError::Core(e));
            }
        };

        if let Err(e) = self.inner.registry.register(host) {
            // Same ownership argument — the atomic register
            // above means we own this slot exclusively.
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::Core(e));
        }

        // Post-insert fence against a concurrent `shutdown` — see
        // the matching comment in `spawn`.
        if self.state() == State::ShuttingDown {
            let _ = self.inner.registry.unregister(origin_hash);
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::ShuttingDown);
        }

        Ok(DaemonHandle {
            origin_hash,
            entity_id,
            inner: self.inner.clone(),
        })
    }

    /// Stop a daemon, removing it from the runtime's registry. Valid
    /// while `Ready` and (idempotently) during `ShuttingDown` —
    /// `ShuttingDown` paths through here are a no-op because the
    /// shutdown sweep has already drained the registry.
    ///
    /// Stopping leaves every channel in the daemon's subscription ledger
    /// that no other daemon on this runtime still holds. Channel membership
    /// is per NODE on the wire, and the runtime only sees subscriptions made
    /// through [`Self::subscribe_channel`]: a channel the host application
    /// joined directly on the same node (`mesh.inner().subscribe_channel`)
    /// is left too when its last daemon holder stops. Subscribe such
    /// channels through a daemon, or re-subscribe after the stop.
    pub async fn stop(&self, origin_hash: u64) -> Result<(), DaemonError> {
        if self.state() == State::Registering {
            return Err(DaemonError::NotReady);
        }
        // Snapshot the ledger before the host goes: a stopped daemon's
        // subscriptions used to stay on publisher rosters until the session
        // timed out. Under the membership lock, taken BEFORE the snapshot and
        // the unregister: otherwise a subscribe for this daemon could join
        // in between, fail to record (host gone) and leave the node on the
        // roster (cubic review of PR #1228).
        let membership = self.inner.membership.lock().await;
        let bindings = self
            .inner
            .registry
            .with_host(origin_hash, |host| host.bindings_snapshot().subscriptions)
            .unwrap_or_default();
        // Treat a missing daemon as success during ShuttingDown —
        // the shutdown sweep drained it.
        match self.inner.registry.unregister(origin_hash) {
            Ok(_) => {
                self.inner.factory_registry.remove(origin_hash);
                leave_unheld_channels(&self.inner, Some(origin_hash), bindings).await;
                drop(membership);
                Ok(())
            }
            Err(CoreDaemonError::NotFound(_)) if self.state() == State::ShuttingDown => Ok(()),
            Err(e) => Err(DaemonError::Core(e)),
        }
    }

    /// Take a snapshot of a running daemon by `origin_hash`. Returns
    /// `Ok(None)` when the daemon is stateless.
    pub async fn snapshot(&self, origin_hash: u64) -> Result<Option<StateSnapshot>, DaemonError> {
        self.require_ready()?;
        self.inner
            .registry
            .snapshot(origin_hash)
            .map_err(DaemonError::Core)
    }

    /// Deliver one causal event to the daemon identified by
    /// `origin_hash`, returning the daemon's outputs wrapped in the
    /// host's causal chain.
    ///
    /// Stage 1 convenience — Stage 2 adds mesh-dispatched delivery
    /// via the causal subprotocol, and this direct path becomes
    /// testing sugar rather than the primary ingress.
    pub fn deliver(
        &self,
        origin_hash: u64,
        event: &CausalEvent,
    ) -> Result<Vec<CausalEvent>, DaemonError> {
        self.require_ready()?;
        // CGRP-08: an interceptor (a standby group's) performs the
        // delivery itself, under its own lock. Cloned out first so the
        // map's lock is not held across it.
        let interceptor = self
            .inner
            .interceptors
            .lock()
            .get(&origin_hash)
            .map(|(_, cb)| cb.clone());
        let outputs = match interceptor {
            Some(cb) => cb(event)?,
            None => self
                .inner
                .registry
                .deliver(origin_hash, event)
                .map_err(DaemonError::Core)?,
        };

        Ok(outputs)
    }

    /// Number of daemons currently registered.
    pub fn daemon_count(&self) -> usize {
        self.inner.registry.count()
    }

    /// Current orchestrator-side migration phase for `origin_hash`,
    /// or `None` when no migration record exists (either never
    /// started here or already reached its terminal state and was
    /// removed). Useful for tests that assert the migration reached
    /// true completion (record gone via `ActivateAck`) rather than
    /// simply advancing to the `Complete` phase.
    pub fn migration_phase(&self, origin_hash: u64) -> Option<MigrationPhase> {
        self.inner.orchestrator.status(origin_hash)
    }

    /// **Test-only.** Peek at the cached failure reason for
    /// `origin_hash` without consuming it.
    ///
    /// Normal `MigrationHandle::wait` code path pops the entry when
    /// it hits status=None; this accessor exists so regression tests
    /// can observe the cache's lifecycle directly (e.g. assert the
    /// cache is cleared by `start_migration_with`).
    ///
    /// Exposed publicly because SDK integration tests live in a
    /// separate crate; not part of the stable surface.
    #[doc(hidden)]
    pub fn peek_migration_failure(&self, origin_hash: u64) -> Option<MigrationFailureReason> {
        self.inner.recent_failures.lock().get(&origin_hash).cloned()
    }

    /// **Test-only.** Inject a failure reason into the cache for
    /// `origin_hash`. Lets tests stage a "stale entry from a prior
    /// attempt" scenario deterministically, without having to run
    /// a whole losing migration to populate it.
    ///
    /// Same caveat as [`Self::peek_migration_failure`] — visible
    /// because SDK integration tests live out-of-crate; not part of
    /// the stable surface.
    #[doc(hidden)]
    pub fn inject_migration_failure(&self, origin_hash: u64, reason: MigrationFailureReason) {
        self.inner
            .recent_failures
            .lock()
            .insert(origin_hash, reason);
    }

    /// Snapshot the daemon's subscription ledger — a cloned view of
    /// every `(publisher, channel)` pair the daemon has subscribed
    /// to via [`Self::subscribe_channel`]. Used by the migration
    /// target path to drive replay and by tests / operators to
    /// observe what a daemon is subscribed to.
    pub fn subscriptions(&self, origin_hash: u64) -> Result<Vec<SubscriptionBinding>, DaemonError> {
        self.inner
            .registry
            .with_host(origin_hash, |host| host.bindings_snapshot().subscriptions)
            .map_err(DaemonError::Core)
    }

    /// Subscribe a specific daemon to a channel on a remote
    /// publisher. Routes through the mesh's membership subprotocol
    /// and **records the subscription in the daemon's ledger** so
    /// a migration target can replay it after cutover. Users should
    /// use this method (rather than reaching through
    /// `rt.mesh().inner().subscribe_channel_*`) for daemon-owned
    /// subscriptions; otherwise the subscription travels with the
    /// node, not the daemon, and silently drops on migration.
    ///
    /// Flow:
    /// 1. Hit the publisher's membership endpoint via
    ///    `Mesh::subscribe_channel_with_token` (or the
    ///    no-token variant).
    /// 2. On success, record
    ///    `(publisher, channel) → SubscriptionBinding` in the
    ///    host's ledger.
    /// 3. On wire failure, no ledger mutation.
    ///
    /// `token` is the caller-owned [`PermissionToken`] for
    /// token-gated channels; `None` for open channels.
    pub async fn subscribe_channel(
        &self,
        origin_hash: u64,
        publisher: u64,
        channel: ChannelName,
        token: Option<PermissionToken>,
    ) -> Result<(), DaemonError> {
        self.require_ready()?;
        // Join + ledger record as one step against concurrent leaves — and
        // the registration check inside it, so a concurrent `stop()` either
        // finishes first (NotFound here) or waits for the record.
        let _membership = self.inner.membership.lock().await;
        if !self.inner.registry.contains(origin_hash) {
            return Err(DaemonError::Core(CoreDaemonError::NotFound(origin_hash)));
        }
        // Capture serialized token bytes for the ledger BEFORE
        // handing ownership to the mesh. The mesh call consumes the
        // token by value on the token-path.
        let token_bytes = token.as_ref().map(|t| t.to_bytes().to_vec());
        let result = match token {
            Some(tok) => {
                self.inner
                    .mesh
                    .inner()
                    .subscribe_channel_with_token(publisher, channel.clone(), tok)
                    .await
            }
            None => {
                self.inner
                    .mesh
                    .inner()
                    .subscribe_channel(publisher, channel.clone())
                    .await
            }
        };
        result.map_err(|e| {
            DaemonError::Core(CoreDaemonError::ProcessFailed(format!(
                "subscribe_channel failed: {e}"
            )))
        })?;

        // Mesh accepted the subscribe — record in the ledger.
        // `with_host` reaches into the registry's per-daemon mutex;
        // since this is SDK-level code we do the minimum work
        // under the lock (a single DashMap insert).
        let binding = SubscriptionBinding {
            publisher,
            channel,
            token_bytes,
        };
        let recorded = self.inner.registry.with_host(origin_hash, |host| {
            let here = !host.has_moved();
            if here {
                let SubscriptionBinding {
                    publisher,
                    channel,
                    token_bytes,
                } = binding.clone();
                host.record_subscription(publisher, channel, token_bytes);
            }
            here
        });
        let error = match recorded {
            Ok(true) => return Ok(()),
            // Handed over to another node while the publisher answered: the
            // caller has to ask the daemon's runtime there.
            Ok(false) => CoreDaemonError::NotFound(origin_hash),
            Err(e) => e,
        };
        // This node joined for nobody.
        leave_unheld_channels(&self.inner, Some(origin_hash), vec![binding]).await;
        Err(DaemonError::Core(error))
    }

    /// Unsubscribe a specific daemon from a channel. Symmetric to
    /// [`Self::subscribe_channel`]: mesh wire call first, then
    /// ledger update.
    pub async fn unsubscribe_channel(
        &self,
        origin_hash: u64,
        publisher: u64,
        channel: ChannelName,
    ) -> Result<(), DaemonError> {
        self.require_ready()?;
        // Membership is per NODE on the wire. Only leave the publisher's
        // roster when no other daemon on this runtime still holds the
        // same (publisher, channel) — otherwise one daemon's unsubscribe
        // silently cut off its co-located siblings (SDK audit 2026-10-11).
        let _membership = self.inner.membership.lock().await;
        if !self.inner.registry.contains(origin_hash) {
            return Err(DaemonError::Core(CoreDaemonError::NotFound(origin_hash)));
        }
        if !subscription_held_elsewhere(&self.inner, Some(origin_hash), publisher, &channel) {
            self.inner
                .mesh
                .inner()
                .unsubscribe_channel(publisher, channel.clone())
                .await
                .map_err(|e| {
                    DaemonError::Core(CoreDaemonError::ProcessFailed(format!(
                        "unsubscribe_channel failed: {e}"
                    )))
                })?;
        }
        // A daemon handed over to another node meanwhile still has the channel
        // there. `stop` takes the lock too, so it is no other reason.
        let forgotten = self.inner.registry.with_host(origin_hash, |host| {
            let here = !host.has_moved();
            if here {
                host.forget_subscription(publisher, &channel);
            }
            here
        });
        match forgotten {
            Ok(true) => Ok(()),
            _ => Err(DaemonError::Core(CoreDaemonError::NotFound(origin_hash))),
        }
    }

    /// Pre-register a factory on the target node keyed by the
    /// daemon's `origin_hash`, using the caller-supplied `Identity`
    /// as the **fallback** keypair.
    ///
    /// Use this when:
    /// - The caller genuinely has the daemon's keypair on hand
    ///   (typical: test harnesses that share the same
    ///   `Identity` between source and target runtimes).
    /// - Migration runs with `transport_identity = false`, so the
    ///   snapshot carries no envelope and the target needs a
    ///   matching keypair pre-provisioned.
    ///
    /// For the common envelope-transport case where the target
    /// doesn't know the daemon's private key ahead of time,
    /// prefer [`Self::expect_migration`] — it registers a
    /// placeholder factory keyed only on `origin_hash`, and the
    /// envelope in the migration snapshot supplies the real
    /// keypair at restore time.
    pub fn register_migration_target_identity(
        &self,
        kind: &str,
        identity: Identity,
        config: DaemonHostConfig,
    ) -> Result<(), DaemonError> {
        if self.state() == State::ShuttingDown {
            return Err(DaemonError::ShuttingDown);
        }
        let factory = self.factory_for_kind(kind)?;
        let keypair = identity.keypair().as_ref().clone();
        let origin_hash = keypair.origin_hash();
        let factory_clone = factory.clone();
        self.inner
            .factory_registry
            .register(keypair, config, move || (factory_clone)())
            .map_err(DaemonError::Core)?;
        // Post-insert fence — a concurrent `shutdown` may have
        // raced past the initial state check. Roll back so no
        // factory entry outlives the torn-down runtime.
        if self.state() == State::ShuttingDown {
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::ShuttingDown);
        }
        Ok(())
    }

    /// Declare on the target that this node expects a migration
    /// for `origin_hash` of the given `kind`. Registers a
    /// **placeholder** factory in the core registry — no matching
    /// keypair required, because the migration snapshot's
    /// [`IdentityEnvelope`](::net::adapter::net::identity::IdentityEnvelope)
    /// carries the real keypair and the dispatcher overrides the
    /// placeholder at restore time.
    ///
    /// Fails cleanly if the source migrates without an envelope
    /// (e.g., `MigrationOpts { transport_identity: false }`) —
    /// the target's factory has no keypair and the dispatcher
    /// emits `IdentityTransportFailed`. Use
    /// [`Self::register_migration_target_identity`] with a shared
    /// identity for the explicit public-identity-migration case.
    ///
    /// Landing this method closes the seam documented in the
    /// `envelope_overrides_target_placeholder_keypair` test of
    /// Stage 5b of the identity-migration plan — targets can now
    /// pre-register for a migration by `origin_hash` alone.
    pub fn expect_migration(
        &self,
        kind: &str,
        origin_hash: u64,
        config: DaemonHostConfig,
    ) -> Result<(), DaemonError> {
        if self.state() == State::ShuttingDown {
            return Err(DaemonError::ShuttingDown);
        }
        let factory = self.factory_for_kind(kind)?;
        let factory_clone = factory.clone();
        self.inner
            .factory_registry
            .register_placeholder(origin_hash, config, move || (factory_clone)())
            .map_err(DaemonError::Core)?;
        // Post-insert fence against a concurrent `shutdown` — see
        // the matching comment in `register_migration_target_identity`.
        if self.state() == State::ShuttingDown {
            self.inner.factory_registry.remove(origin_hash);
            return Err(DaemonError::ShuttingDown);
        }
        Ok(())
    }

    /// Start migrating a daemon from `source_node` to `target_node`.
    /// The orchestrator runs on this node regardless of who owns
    /// the daemon — call this on whichever node wants to drive the
    /// migration state machine.
    ///
    /// Returns a [`MigrationHandle`] whose [`MigrationHandle::wait`]
    /// resolves when the migration reaches a terminal state
    /// (`Complete` on success, `MigrationError` on abort / failure).
    ///
    /// For the common local-source case (`source_node ==
    /// mesh.node_id()`), the snapshot is taken synchronously inside
    /// this call and `SnapshotReady` is shipped to the target. For
    /// a remote source, the orchestrator sends `TakeSnapshot` to
    /// the source and drives the rest of the state machine from
    /// inbound wire messages.
    pub async fn start_migration(
        &self,
        origin_hash: u64,
        source_node: u64,
        target_node: u64,
    ) -> Result<MigrationHandle, DaemonError> {
        self.start_migration_with(
            origin_hash,
            source_node,
            target_node,
            MigrationOpts::default(),
        )
        .await
    }

    /// `start_migration` with caller-supplied options. Stage 6 of
    /// [`DAEMON_IDENTITY_MIGRATION_PLAN.md`](../../../../../docs/internal/plans/DAEMON_IDENTITY_MIGRATION_PLAN.md):
    /// lets the caller opt out of identity transport when the daemon
    /// doesn't need to sign anything on the target.
    pub async fn start_migration_with(
        &self,
        origin_hash: u64,
        source_node: u64,
        target_node: u64,
        opts: MigrationOpts,
    ) -> Result<MigrationHandle, DaemonError> {
        self.require_ready()?;
        // Clear any stale failure reason from a prior migration
        // attempt for this same `origin_hash`. Without this, if the
        // previous attempt's `MigrationHandle` was dropped before
        // `wait()` ran (or never `wait()`ed at all), the dispatcher's
        // failure callback left an entry in `recent_failures` that
        // would leak into THIS attempt's `wait()` — a successful
        // new migration would incorrectly surface the old reason
        // when `wait_one_attempt` hits its None-status branch and
        // pops `recent_failures`.
        self.inner.recent_failures.lock().remove(&origin_hash);
        let msgs = self
            .inner
            .orchestrator
            .start_migration(origin_hash, source_node, target_node)
            .map_err(DaemonError::Migration)?;
        self.inner
            .orchestrator
            .set_progress_timeout(origin_hash, opts.progress_timeout);

        // Local-source path: `start_migration` builds chunked
        // `SnapshotReady` messages synchronously from the local
        // registry. If the caller asked for identity transport, seal
        // the envelope HERE — the dispatcher's source-side seal only
        // fires on the TakeSnapshot path (remote source). Sealing
        // operates on the whole snapshot, so reassemble the chunks,
        // seal, and rechunk.
        let msgs = if opts.transport_identity {
            self.maybe_seal_chunked_snapshot(origin_hash, target_node, msgs)
                .await?
        } else {
            msgs
        };

        // Determine dest_node from the first message variant and
        // send all messages in order. `start_migration` returns
        // `TakeSnapshot` (single message) when source is remote, or
        // a non-empty run of `SnapshotReady` chunks when source is
        // local.
        let dest_node = match msgs.first() {
            Some(MigrationMessage::TakeSnapshot { .. }) => source_node,
            Some(MigrationMessage::SnapshotReady { .. }) => target_node,
            Some(other) => {
                let _ = self
                    .inner
                    .orchestrator
                    .abort_migration(origin_hash, "unexpected initial message".into());
                return Err(DaemonError::Migration(MigrationError::StateFailed(
                    format!(
                        "orchestrator returned unexpected initial migration message: {:?}",
                        other
                    ),
                )));
            }
            None => {
                let _ = self
                    .inner
                    .orchestrator
                    .abort_migration(origin_hash, "orchestrator returned no messages".into());
                return Err(DaemonError::Migration(MigrationError::StateFailed(
                    "orchestrator returned no migration messages".into(),
                )));
            }
        };

        for msg in &msgs {
            if let Err(e) = self.send_migration_message(dest_node, msg).await {
                let _ = self
                    .inner
                    .orchestrator
                    .abort_migration(origin_hash, format!("initial send failed: {e}"));
                return Err(e);
            }
        }

        Ok(MigrationHandle {
            origin_hash,
            source_node,
            target_node,
            runtime: self.clone(),
            opts,
            retrying: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Decode `snapshot_bytes`, seal an identity envelope using
    /// the local daemon's keypair + target's X25519 static pubkey,
    /// and re-encode.
    ///
    /// Called only when the caller opted into envelope transport
    /// via `MigrationOpts { transport_identity: true }`. The
    /// caller committed to the stronger guarantee at that opt-in
    /// point; this helper must never silently downgrade.
    ///
    /// Resolution:
    /// - `Ok(None)`: the snapshot already carries an envelope
    ///   (e.g. pre-sealed upstream). Caller proceeds with the
    ///   existing bytes — this is not a downgrade, the envelope
    ///   is already there.
    /// - `Ok(Some(new_bytes))`: sealed successfully; caller should
    ///   replace the snapshot payload.
    /// - `Err(_)`: any missing prerequisite (peer X25519 static
    ///   unknown, daemon keypair absent) or seal-crypto failure.
    ///   The caller **must** abort — silently falling back to
    ///   unsealed transport would break the caller's opt-in
    ///   guarantee, and the target would restore under whatever
    ///   pre-provisioned keypair the factory registry carries
    ///   (possibly stale, possibly absent).
    ///
    /// The NKpsk0-responder case (target was the handshake
    /// responder, its peer static is not surfaced by `snow`) is a
    /// concrete prerequisite-missing scenario that now fails
    /// here. Callers in that topology should use `transport_identity:
    /// false` explicitly, which signals "I know identity transport
    /// isn't reachable; proceed unsealed."
    fn maybe_seal_local_snapshot(
        &self,
        daemon_origin: u64,
        target_node: u64,
        snapshot_bytes: &[u8],
    ) -> Result<Option<Vec<u8>>, DaemonError> {
        let snapshot = StateSnapshot::from_bytes(snapshot_bytes).ok_or_else(|| {
            DaemonError::Migration(MigrationError::StateFailed(
                "failed to decode local snapshot for envelope sealing".into(),
            ))
        })?;
        if snapshot.identity_envelope.is_some() {
            // Upstream already sealed — not a downgrade, the
            // envelope is present.
            return Ok(None);
        }
        let Some(target_pub) = self.inner.mesh.inner().peer_static_x25519(target_node) else {
            return Err(DaemonError::Migration(MigrationError::StateFailed(
                format!(
                    "identity transport requested but peer X25519 static for \
                 {target_node:#x} is unknown (e.g. NKpsk0-responder \
                 side) — cannot seal envelope; use \
                 `transport_identity: false` to proceed unsealed"
                ),
            )));
        };
        let Some(kp) = self.inner.registry.daemon_keypair(daemon_origin) else {
            return Err(DaemonError::Migration(MigrationError::StateFailed(
                format!(
                    "identity transport requested but daemon {daemon_origin:#x} has \
                 no local keypair to seal with"
                ),
            )));
        };
        snapshot
            .with_identity_envelope(&kp, target_pub)
            .map(|sealed| Some(sealed.to_bytes()))
            .map_err(|e| {
                DaemonError::Migration(MigrationError::StateFailed(format!(
                    "identity envelope seal failed for daemon {daemon_origin:#x}: {e}"
                )))
            })
    }

    /// Reassemble chunked `SnapshotReady` messages into the full
    /// snapshot, seal the identity envelope, and rechunk.
    ///
    /// `start_migration` returns chunked `SnapshotReady` messages on
    /// the local-source path; sealing operates on the whole snapshot
    /// so chunks must be reassembled first. If `msgs` does not start
    /// with `SnapshotReady` (i.e. remote-source `TakeSnapshot` path)
    /// the messages are returned unchanged — the dispatcher seals
    /// on that path.
    ///
    /// On any seal failure the orchestrator record is aborted so a
    /// retry starts from phase 0.
    async fn maybe_seal_chunked_snapshot(
        &self,
        origin_hash: u64,
        target_node: u64,
        mut msgs: Vec<MigrationMessage>,
    ) -> Result<Vec<MigrationMessage>, DaemonError> {
        if !matches!(msgs.first(), Some(MigrationMessage::SnapshotReady { .. })) {
            return Ok(msgs);
        }

        let seq_through = match msgs.first() {
            Some(MigrationMessage::SnapshotReady { seq_through, .. }) => *seq_through,
            _ => unreachable!("checked by matches! above"),
        };

        // `chunk_snapshot` emits chunks in `chunk_index` order, but
        // sort defensively in case a future caller hands us a
        // pre-mixed Vec.
        msgs.sort_by_key(|m| match m {
            MigrationMessage::SnapshotReady { chunk_index, .. } => *chunk_index,
            _ => 0,
        });
        let mut reassembled: Vec<u8> = Vec::new();
        for m in &msgs {
            if let MigrationMessage::SnapshotReady { snapshot_bytes, .. } = m {
                reassembled.extend_from_slice(snapshot_bytes);
            }
        }

        // `transport_identity: true` is a strict opt-in:
        // prerequisites-missing (e.g. NKpsk0-responder) surfaces as
        // `Err` and aborts the migration, not a silent downgrade to
        // unsealed. `Ok(None)` is reserved for "snapshot already
        // carries an envelope" — return the original chunks.
        match self.maybe_seal_local_snapshot(origin_hash, target_node, &reassembled) {
            // The sealed snapshot is another one, and needs its own signature.
            Ok(Some(sealed)) => chunk_snapshot(origin_hash, sealed, seq_through)
                .and_then(|mut chunks| {
                    let orchestrator = &self.inner.orchestrator;
                    orchestrator.sign_snapshot(origin_hash, target_node, &mut chunks)?;
                    Ok(chunks)
                })
                .map_err(|e| {
                    let _ = self
                        .inner
                        .orchestrator
                        .abort_migration(origin_hash, format!("rechunk after seal failed: {e}"));
                    DaemonError::Migration(e)
                }),
            Ok(None) => Ok(msgs),
            Err(e) => {
                let _ = self
                    .inner
                    .orchestrator
                    .abort_migration(origin_hash, format!("envelope seal failed: {e}"));
                Err(e)
            }
        }
    }

    async fn send_migration_message(
        &self,
        dest_node: u64,
        msg: &MigrationMessage,
    ) -> Result<(), DaemonError> {
        let mesh = self.inner.mesh.inner();
        mesh.send_migration_message(dest_node, msg)
            .await
            .map_err(DaemonError::Migration)
    }

    /// Choose a node for a new daemon with `requirements`, ordered by an
    /// exact-provider readiness capture (sensing plan S3).
    ///
    /// The eligible nodes are the runtime scheduler's capability matches,
    /// exactly as unsensed placement finds them. `readiness` only orders
    /// them:
    /// - its viable providers first, in rank order;
    /// - then nodes it has no verdict for (the local node first among
    ///   equals);
    /// - not-ready nodes last.
    ///
    /// Nothing is removed. The capture is the caller's: take it from a
    /// [`SensingWatch`](crate::sensing::SensingWatch) on the interest the
    /// daemon's readiness is actually evaluated against. No interest is
    /// derived from `requirements`, because a capability filter is not one
    /// capability.
    ///
    /// This decides only; spawn the daemon where it says.
    pub fn place_sensed(
        &self,
        requirements: &::net::adapter::net::behavior::capability::CapabilityFilter,
        readiness: &crate::sensing::SensingSnapshot,
    ) -> Result<PlacementDecision, SchedulerError> {
        let (viable, not_ready) = readiness.exact_order_inputs();
        self.inner.scheduler.place_sensed(
            requirements,
            false,
            ::net::adapter::net::compute::SensedOrder {
                viable_order: viable,
                not_ready: &not_ready,
            },
        )
    }

    /// Choose a migration target for a daemon with `requirements` currently
    /// on `source_node`: migration-capable, filter-matching nodes other than
    /// the source, ordered by `readiness` as in [`Self::place_sensed`].
    pub fn place_migration_sensed(
        &self,
        requirements: &::net::adapter::net::behavior::capability::CapabilityFilter,
        source_node: u64,
        readiness: &crate::sensing::SensingSnapshot,
    ) -> Result<PlacementDecision, SchedulerError> {
        let (viable, not_ready) = readiness.exact_order_inputs();
        self.inner.scheduler.place_migration_sensed(
            requirements,
            source_node,
            ::net::adapter::net::compute::SensedOrder {
                viable_order: viable,
                not_ready: &not_ready,
            },
        )
    }

    /// Underlying mesh. Exposed read-only so the caller can still
    /// reach the channel / subscribe / publish surface without
    /// reaching around the runtime.
    pub fn mesh(&self) -> &Arc<Mesh> {
        &self.inner.mesh
    }

    // ------------ internal helpers ------------

    fn state(&self) -> State {
        State::from_u8(self.inner.state.load(Ordering::Acquire))
    }

    fn require_ready(&self) -> Result<(), DaemonError> {
        match self.state() {
            State::Ready => Ok(()),
            State::Registering => Err(DaemonError::NotReady),
            State::ShuttingDown => Err(DaemonError::ShuttingDown),
        }
    }

    fn factory_for_kind(&self, kind: &str) -> Result<FactoryFn, DaemonError> {
        self.inner
            .factories
            .read()
            .get(kind)
            .cloned()
            .ok_or_else(|| DaemonError::FactoryNotFound(kind.to_string()))
    }

    // ─── `groups` feature accessors ─────────────────────────────────
    //
    // These surface the internal `Scheduler` / `DaemonRegistry` /
    // factory closures that the `groups` module (ReplicaGroup /
    // ForkGroup / StandbyGroup) needs to wire into core group
    // constructors. Kept `pub(crate)` so they don't leak into the
    // SDK's public API — group types wrap them in their own
    // ergonomic surfaces and callers stay on the clean side of the
    // boundary.

    /// Shared scheduler for capability-based placement.
    #[cfg(feature = "groups")]
    pub(crate) fn scheduler_arc(&self) -> Arc<Scheduler> {
        self.inner.scheduler.clone()
    }

    /// Shared migration orchestrator. The
    /// `OrchestratorMigrationSnapshotSource` adapter wraps this
    /// `Arc` to bridge the compute-layer orchestrator's
    /// in-flight state into the MeshOS snapshot's
    /// `in_flight_migrations` field. Exposed `pub(crate)` so
    /// the in-crate `testing` harness builds the source
    /// out-of-band; the adapter type itself lives in
    /// `net::adapter::net::behavior::meshos::migration_snapshot_source`.
    #[cfg(feature = "testing")]
    pub(crate) fn migration_orchestrator_arc(&self) -> Arc<MigrationOrchestrator> {
        self.inner.orchestrator.clone()
    }

    /// Shared daemon registry (group members register/unregister
    /// here alongside direct-spawn daemons).
    #[cfg(feature = "groups")]
    pub(crate) fn registry_arc(&self) -> Arc<DaemonRegistry> {
        self.inner.registry.clone()
    }

    /// Snapshot the subscription ledgers of `origins`, the members a
    /// group shrink is about to remove. Pair with
    /// [`Self::teardown_removed_members`] once the core group has
    /// unregistered them (CGRP-10).
    #[cfg(feature = "groups")]
    pub(crate) fn member_ledgers(&self, origins: &[u64]) -> Vec<(u64, Vec<SubscriptionBinding>)> {
        origins
            .iter()
            .map(|&origin| {
                let bindings = self
                    .inner
                    .registry
                    .with_host(origin, |host| host.bindings_snapshot().subscriptions)
                    .unwrap_or_default();
                (origin, bindings)
            })
            .collect()
    }

    /// Leave the channels the removed group members held, as `stop`
    /// does for a single daemon: each `(publisher, channel)` no other
    /// local daemon still holds is unsubscribed, under the runtime's
    /// membership lock. Members still registered (the shrink did not
    /// remove them) are skipped.
    ///
    /// BUG_AUDIT_2026_11_14 CGRP-10: a group's scale-down unregistered
    /// its trailing members directly in core and discarded their
    /// ledgers, so this node stayed on the publishers' rosters, and
    /// kept receiving the traffic, after the last interested member was
    /// gone.
    ///
    /// The teardown runs on the runtime `start` captured, not on
    /// whatever runtime is current: `scale_to` is sync, and the Go and
    /// Python bindings call it from threads that have none.
    #[cfg(feature = "groups")]
    pub(crate) fn teardown_removed_members(&self, removed: Vec<(u64, Vec<SubscriptionBinding>)>) {
        let removed: Vec<_> = removed
            .into_iter()
            .filter(|(origin, bindings)| {
                !bindings.is_empty() && !self.inner.registry.contains(*origin)
            })
            .collect();
        if removed.is_empty() {
            return;
        }
        let Some(handle) = self
            .inner
            .runtime
            .get()
            .cloned()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            for (origin, _) in removed {
                eprintln!(
                    "group scale-down: no tokio runtime to leave the channels of daemon {origin:#x}; \
                     the publishers' session timeout will drop this node"
                );
            }
            return;
        };
        let inner = self.inner.clone();
        handle.spawn(async move {
            for (origin, bindings) in removed {
                teardown_removed_member(&inner, origin, bindings).await;
            }
        });
    }

    /// Look up a factory closure by kind. Used by group constructors
    /// to build members via the same factory the caller registered
    /// with `register_factory`.
    #[cfg(feature = "groups")]
    pub(crate) fn factory_for_kind_pub(&self, kind: &str) -> Result<FactoryFn, DaemonError> {
        self.factory_for_kind(kind)
    }

    /// `true` iff the runtime is in the `Ready` state. Groups use
    /// this to gate `spawn` (rejecting early-spawn calls with a
    /// typed `GroupError::NotReady`).
    #[cfg(feature = "groups")]
    pub(crate) fn is_ready_pub(&self) -> bool {
        self.state() == State::Ready
    }

    /// True once `shutdown` has begun. Used by the group lifecycle fence
    /// (`groups::fence`, CGRP-07).
    pub(crate) fn is_shutting_down_pub(&self) -> bool {
        self.state() == State::ShuttingDown
    }
}

/// Handle to a running daemon. Clone-safe; dropping does not stop
/// the daemon — call [`DaemonRuntime::stop`] explicitly.
#[derive(Clone)]
pub struct DaemonHandle {
    /// Daemon's 64-bit origin hash. Stable for the daemon's lifetime
    /// and across migrations.
    pub origin_hash: u64,
    /// Daemon's full 32-byte entity id.
    pub entity_id: EntityId,
    inner: Arc<Inner>,
}

impl DaemonHandle {
    /// Read the daemon's current stats.
    pub fn stats(&self) -> Result<DaemonStats, DaemonError> {
        self.inner
            .registry
            .stats(self.origin_hash)
            .map_err(DaemonError::Core)
    }

    /// Take a snapshot of the daemon's current state. `Ok(None)` for
    /// stateless daemons.
    pub async fn snapshot(&self) -> Result<Option<StateSnapshot>, DaemonError> {
        self.inner
            .registry
            .snapshot(self.origin_hash)
            .map_err(DaemonError::Core)
    }
}

impl std::fmt::Debug for DaemonRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let factory_count = self.inner.factories.read().len();
        f.debug_struct("DaemonRuntime")
            .field("state", &self.state())
            .field("factories", &factory_count)
            .field("daemons", &self.inner.registry.count())
            .finish()
    }
}

impl std::fmt::Debug for DaemonHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonHandle")
            .field("origin_hash", &format_args!("{:#x}", self.origin_hash))
            .field("entity_id", &self.entity_id)
            .finish()
    }
}

/// Stage 3 of `DAEMON_CHANNEL_REBIND_PLAN.md` — after a migration
/// target restores a daemon, walk its subscription ledger and
/// re-send each `subscribe_channel` to the matching publisher so
/// messages flow to the target without waiting for the source's
/// entry to age out of the publisher's roster. Errors are
/// per-subscription; one publisher being offline doesn't fail the
/// rest.
///
/// Runs in a tokio task spawned by the post-restore callback
/// installed on `MigrationSubprotocolHandler`.
async fn replay_subscriptions(inner: Arc<Inner>, origin_hash: u64) {
    let bindings = inner
        .registry
        .with_host(origin_hash, |host| host.bindings_snapshot().subscriptions)
        .unwrap_or_default();
    let keys = bindings.into_iter().map(|sub| (sub.publisher, sub.channel));
    sync_subscriptions(&inner, origin_hash, keys.collect()).await;
}

/// Bring this node's membership of `channels` in line with the daemon's
/// ledger: join those it has, and leave those that no daemon here has.
///
/// The ledger is read for each channel in turn, under `Inner::membership`,
/// so that two of these, or one and a call to `unsubscribe_channel`, end with
/// what the ledger says whichever comes last.
async fn sync_subscriptions(inner: &Inner, origin_hash: u64, channels: Vec<(u64, ChannelName)>) {
    for (publisher, channel) in channels {
        let _membership = inner.membership.lock().await;
        let held = inner
            .registry
            .with_host(origin_hash, |host| host.bindings_snapshot().subscriptions)
            .unwrap_or_default()
            .into_iter()
            .find(|sub| sub.publisher == publisher && sub.channel == channel);
        let mesh = inner.mesh.inner();
        let Some(sub) = held else {
            let left = SubscriptionBinding {
                publisher,
                channel,
                token_bytes: None,
            };
            leave_unheld_channels(inner, None, vec![left]).await;
            continue;
        };
        if let Err(e) = join_channel_of(mesh, &sub).await {
            // Non-fatal: one subscription failing (publisher
            // offline, token expired, etc.) must not take down the
            // rest of the ledger's replay. The SDK doesn't depend
            // on `tracing`; drop the failure to stderr via
            // `eprintln!` so operators running `RUST_LOG=warn`
            // still see it. Future work can add a `ReplayPartial`
            // event on the migration phase stream (plan §
            // *Error surface*) to surface failures programmatically.
            eprintln!(
                "channel re-bind replay failed: daemon={origin_hash:#x} channel={channel} \
                 publisher={publisher:#x} error={e}",
            );
        }
    }
}

/// Have this node join the channel of `sub`, with its token if it has one.
async fn join_channel_of(
    mesh: &net::adapter::net::MeshNode,
    sub: &SubscriptionBinding,
) -> Result<(), net::error::AdapterError> {
    let (publisher, channel) = (sub.publisher, sub.channel.clone());
    let token = sub
        .token_bytes
        .as_deref()
        .and_then(|bytes| PermissionToken::from_bytes(bytes).ok());
    match token {
        Some(tok) => {
            mesh.subscribe_channel_with_token(publisher, channel, tok)
                .await
        }
        None => mesh.subscribe_channel(publisher, channel).await,
    }
}

/// Join a channel for a daemon that is about to arrive from `source_node`,
/// which stops it once it hears that this node is done. From then on
/// [`sync_subscriptions`] goes by the daemon's ledger.
async fn join_early(inner: &Inner, origin_hash: u64, source_node: u64, sub: SubscriptionBinding) {
    let mesh = inner.mesh.inner();
    {
        let _membership = inner.membership.lock().await;
        // The migration may have failed while this waited.
        if !inner.target_handler.is_migrating(origin_hash) {
            return;
        }
        inner
            .joined_early
            .lock()
            .entry(origin_hash)
            .or_default()
            .push(sub.clone());
        if let Err(e) = join_channel_of(mesh, &sub).await {
            eprintln!(
                "channel join ahead of a daemon failed: daemon={origin_hash:#x} channel={} \
                 publisher={:#x} error={e}",
                sub.channel, sub.publisher,
            );
        }
    }
    let answer = MigrationMessage::ChannelJoined {
        daemon_origin: origin_hash,
        change: SubscriptionChange {
            binding: SubscriptionBinding {
                token_bytes: None,
                ..sub
            },
            held: true,
        },
    };
    // If it is lost, the source asks again.
    let _ = mesh.send_migration_message(source_node, &answer).await;
}

/// Stage 4 of `DAEMON_CHANNEL_REBIND_PLAN.md` — fires at `Cutover`
/// on the source node (just before daemon cleanup). Walks the
/// daemon's ledger and sends `unsubscribe_channel` to each
/// publisher so rosters drop the source without waiting for
/// session-timeout (~30 s). Fire-and-forget: we don't block the
/// cutover dispatch on acks.
async fn teardown_subscriptions(
    inner: Arc<Inner>,
    leaving: u64,
    bindings: Vec<SubscriptionBinding>,
) {
    // Against a sibling's in-flight subscribe (see `Inner::membership`).
    let _membership = inner.membership.lock().await;
    leave_unheld_channels(&inner, Some(leaving), bindings).await;
}

/// Leave the channels a group member removed by a shrink held
/// (CGRP-10), under `Inner::membership`.
///
/// Whether the member is gone is decided again here, under the lock:
/// replica and fork members derive their origin from their index, so a
/// shrink quickly followed by a grow re-registers the same origin, and
/// its new incarnation may have subscribed before this task ran. Its
/// ledger then counts as a holder like any other daemon's, so a channel
/// it holds is kept.
#[cfg(feature = "groups")]
async fn teardown_removed_member(inner: &Inner, origin: u64, bindings: Vec<SubscriptionBinding>) {
    let _membership = inner.membership.lock().await;
    let except = (!inner.registry.contains(origin)).then_some(origin);
    leave_unheld_channels(inner, except, bindings).await;
}

/// [`teardown_subscriptions`]'s body, for a caller already holding
/// `Inner::membership`. A binding is kept while any daemon other than
/// `except` still holds it.
async fn leave_unheld_channels(
    inner: &Inner,
    except: Option<u64>,
    bindings: Vec<SubscriptionBinding>,
) {
    for sub in bindings {
        // Node-level membership: keep it while a co-located daemon still
        // holds the same subscription.
        if subscription_held_elsewhere(inner, except, sub.publisher, &sub.channel) {
            continue;
        }
        if let Err(e) = inner
            .mesh
            .inner()
            .unsubscribe_channel(sub.publisher, sub.channel.clone())
            .await
        {
            // Non-fatal; the publisher's session timeout will
            // eventually clean up our stale roster entry even
            // without an explicit Unsubscribe.
            eprintln!(
                "channel re-bind teardown failed: channel={} publisher={:#x} error={}",
                sub.channel, sub.publisher, e,
            );
        }
    }
}

/// Whether a daemon OTHER than `except` (any daemon, for `None`) on this
/// runtime still has `(publisher, channel)` in its subscription ledger.
/// Channel membership is per node on the wire, so the node must stay on
/// the publisher's roster while any local daemon still wants it.
fn subscription_held_elsewhere(
    inner: &Inner,
    except: Option<u64>,
    publisher: u64,
    channel: &ChannelName,
) -> bool {
    inner
        .registry
        .list()
        .into_iter()
        .filter(|(origin, _)| Some(*origin) != except)
        .any(|(origin, _)| {
            inner
                .registry
                .with_host(origin, |host| {
                    host.bindings_snapshot()
                        .subscriptions
                        .iter()
                        .any(|b| b.publisher == publisher && b.channel == *channel)
                })
                .unwrap_or(false)
        })
}

/// Options for [`DaemonRuntime::start_migration_with`].
///
/// - Stage 6 of
///   [`DAEMON_IDENTITY_MIGRATION_PLAN.md`](../../../../../docs/internal/plans/DAEMON_IDENTITY_MIGRATION_PLAN.md):
///   the `transport_identity` flag. Default `true`.
/// - Stages 3 + 4 of
///   [`DAEMON_RUNTIME_READINESS_PLAN.md`](../../../../../docs/internal/plans/DAEMON_RUNTIME_READINESS_PLAN.md):
///   the `retry_not_ready` budget. When the migration target
///   responds `NotReady` (runtime still in `Registering`), the
///   source backs off + re-initiates up to this total elapsed
///   time. `None` disables retry; the first `NotReady` surfaces
///   immediately.
#[derive(Debug, Clone)]
pub struct MigrationOpts {
    /// If `true` (default), the source node seals its daemon's
    /// ed25519 seed into the outbound snapshot using the target's
    /// X25519 static pubkey. The target unseals on arrival and the
    /// migrated daemon keeps its full signing capability.
    ///
    /// If `false`, the envelope is omitted and the target
    /// reconstructs the daemon with a `public_only` keypair —
    /// identity queries (`entity_id`, `origin_hash`) work, but
    /// `sign` calls fail with `EntityError::ReadOnly`. Appropriate
    /// for pure compute daemons that only consume events and emit
    /// payloads, and do NOT need to mint capability announcements
    /// or issue permission tokens from the target.
    pub transport_identity: bool,

    /// Retry budget for [`MigrationFailureReason::NotReady`].
    ///
    /// `Some(d)` (default 30 s): on `NotReady`, the source backs
    /// off (500 ms → 1 s → 2 s → 4 s → 8 s, capped at 16 s) and
    /// re-initiates the migration. The total retry clock is
    /// capped at `d`; after that, the caller sees
    /// [`MigrationFailureReason::NotReadyTimeout`].
    ///
    /// `None`: no retry. The first `NotReady` surfaces as a
    /// terminal failure to the caller.
    pub retry_not_ready: Option<std::time::Duration>,

    /// How long the migration may go without progress before it fails
    /// (default 60 s).
    ///
    /// Until the source has been told to hand over, it then keeps its daemon
    /// and the caller sees [`MigrationFailureReason::StateFailed`]. After
    /// that the caller sees [`MigrationFailureReason::OutcomeUnknown`]: the
    /// daemon may be live on the target, or nowhere, and is not started again
    /// on the source. A daemon whose `restore()` takes longer than this needs
    /// a longer limit. Checked once per heartbeat interval.
    pub progress_timeout: std::time::Duration,
}

impl Default for MigrationOpts {
    fn default() -> Self {
        Self {
            transport_identity: true,
            retry_not_ready: Some(std::time::Duration::from_secs(30)),
            progress_timeout: net::adapter::net::compute::DEFAULT_PROGRESS_TIMEOUT,
        }
    }
}

/// Exponential backoff for the i-th `NotReady` retry attempt.
/// First retry waits 500 ms, subsequent retries double up to a
/// 16 s cap — total budget is controlled separately by
/// [`MigrationOpts::retry_not_ready`]. Matching the schedule in
/// `DAEMON_RUNTIME_READINESS_PLAN.md` § *Source-side retry*.
fn not_ready_backoff(attempt: u8) -> std::time::Duration {
    use std::time::Duration;
    let ms = 500u64 << (attempt.saturating_sub(1).min(5));
    Duration::from_millis(ms.min(16_000))
}

/// Handle to an in-flight migration. Drop the handle and the
/// orchestrator continues driving the migration to completion in the
/// background; keep it to observe phase transitions or request abort.
///
/// Cheap to clone — the backing state is shared with the
/// [`DaemonRuntime`] that produced it.
#[derive(Clone)]
pub struct MigrationHandle {
    /// Daemon being migrated.
    pub origin_hash: u64,
    /// Source node that currently hosts the daemon.
    pub source_node: u64,
    /// Target node that will host the daemon after cutover.
    pub target_node: u64,
    /// Runtime the orchestrator lives on. Used by [`Self::phase`]
    /// and [`Self::wait`] to poll migration state.
    runtime: DaemonRuntime,
    /// Options the migration was initiated with. Drives retry
    /// policy on `NotReady` + the identity-transport flag for
    /// re-initiated attempts.
    opts: MigrationOpts,
    /// Shared by every clone of this handle: set while the waiter that
    /// claimed a retriable failure owns its re-initiation (MIG-02).
    /// Written and read only under `recent_failures`' lock, so it is
    /// atomic with the claim; a clone that finds the record gone and this
    /// set keeps waiting instead of reading the absence as success.
    retrying: Arc<AtomicBool>,
}

impl MigrationHandle {
    /// Current migration phase, or `None` once the migration has
    /// left the orchestrator's records (either via `Complete` → auto
    /// cleanup, or via explicit abort). Callers distinguish the two
    /// by remembering the last non-None phase.
    pub fn phase(&self) -> Option<MigrationPhase> {
        self.runtime.inner.orchestrator.status(self.origin_hash)
    }

    /// Block until the migration reaches a terminal state.
    ///
    /// Returns `Ok(())` once the target has confirmed that the daemon is
    /// live there. Phase `Complete` alone does not say so: the target may
    /// still be replaying what the daemon processed during the move. Returns
    /// `Err` if the migration was aborted or failed; with
    /// [`MigrationFailureReason::OutcomeUnknown`] the source has handed the
    /// daemon over and the target never confirmed it.
    ///
    /// This method has no deadline of its own, and returns all the same: a
    /// migration whose peer fails, or that makes no progress for
    /// [`MigrationOpts::progress_timeout`], ends with an error. Use
    /// [`Self::wait_with_timeout`] to bound the whole migration.
    ///
    /// Polls every 50 ms. The implementation is deliberately
    /// simple — Stage 2 of `DAEMON_IDENTITY_MIGRATION_PLAN.md` and
    /// the V2 iteration of this plan will swap this for a
    /// broadcast-channel push, but 50 ms polling is plenty for the
    /// use cases a migration API sees today.
    pub async fn wait(self) -> Result<(), DaemonError> {
        self.wait_until(None).await
    }

    /// Like [`Self::wait`] with a caller-controlled timeout. A
    /// timeout aborts the orchestrator-side record and returns
    /// `Err(MigrationError::StateFailed)`.
    ///
    /// Once the source has been told to hand the daemon over the migration
    /// cannot be undone. A timeout then ends only this wait, with
    /// [`MigrationFailureReason::OutcomeUnknown`]; the migration goes on, and
    /// another [`Self::wait`] on a clone reports how it ends.
    pub async fn wait_with_timeout(self, timeout: std::time::Duration) -> Result<(), DaemonError> {
        let deadline = tokio::time::Instant::now() + timeout;
        self.wait_until(Some(deadline)).await
    }

    /// Inner wait loop with an optional deadline. `None` = block
    /// forever until the migration reaches a terminal state;
    /// `Some(d)` = give up and abort at `d`.
    ///
    /// Centralised here so `wait` and `wait_with_timeout` can't
    /// drift on the retry/backoff semantics, and so the
    /// "hidden 60 s ceiling" cannot reappear under `wait`.
    async fn wait_until(
        self,
        overall_deadline: Option<tokio::time::Instant>,
    ) -> Result<(), DaemonError> {
        let start = tokio::time::Instant::now();
        let retry_deadline = self.opts.retry_not_ready.map(|b| start + b);
        let mut attempts: u8 = 1; // first attempt initiated by start_migration_with
        loop {
            match self.wait_one_attempt(overall_deadline).await {
                Ok(()) => return Ok(()),
                Err(DaemonError::MigrationFailed(reason)) if reason.is_retriable() => {
                    // Retry decision.
                    let Some(retry_d) = retry_deadline else {
                        // Opts explicitly disable retry — surface
                        // the NotReady verbatim.
                        return Err(DaemonError::MigrationFailed(reason));
                    };
                    // This waiter claimed the failure and owns the retry
                    // (MIG-02). The claim is settled on every way out, so
                    // the other clones, which wait while it is held, see
                    // the outcome; dropped unsettled (this future cancelled
                    // mid-backoff), it hands the failure back for another
                    // waiter to claim.
                    let claim = RetryClaim {
                        handle: self.clone(),
                        reason: Some(reason),
                    };
                    let now = tokio::time::Instant::now();
                    let overall_exhausted = overall_deadline.map(|d| now >= d).unwrap_or(false);
                    if now >= retry_d || overall_exhausted {
                        // Budget exhausted. `NotReadyTimeout` carries
                        // the attempt count for operator diagnosis.
                        let reason = MigrationFailureReason::NotReadyTimeout { attempts };
                        claim.settle(Some(reason.clone()));
                        return Err(DaemonError::MigrationFailed(reason));
                    }
                    // Back off and re-initiate, never past either budget
                    // (MIG-04): the full backoff (up to 16 s) used to run
                    // past both deadlines, and the retry then launched
                    // after its budget had expired. Sleep only to the
                    // nearer deadline, and re-check before starting.
                    let mut wake = now + not_ready_backoff(attempts);
                    wake = wake.min(retry_d);
                    if let Some(d) = overall_deadline {
                        wake = wake.min(d);
                    }
                    tokio::time::sleep_until(wake).await;
                    let now = tokio::time::Instant::now();
                    if now >= retry_d || overall_deadline.is_some_and(|d| now >= d) {
                        let reason = MigrationFailureReason::NotReadyTimeout { attempts };
                        claim.settle(Some(reason.clone()));
                        return Err(DaemonError::MigrationFailed(reason));
                    }
                    attempts = attempts.saturating_add(1);
                    // Re-initiate the migration by calling the
                    // orchestrator fresh. The previous record has
                    // been cleaned up by the dispatcher's
                    // MigrationFailed handler, so this starts a new
                    // attempt from phase 0.
                    //
                    // The re-initiation runs as its own task, which owns
                    // the claim and settles it. Run inline, a waiter
                    // cancelled after the orchestrator had created the new
                    // record but before its first message was sent dropped
                    // the claim, which handed the old `NotReady` back: the
                    // record nothing would ever drive stayed, every clone
                    // polled it, and a clone that claimed the reason found
                    // the origin already migrating. Cancelling this waiter
                    // now only stops it waiting.
                    let reinit = tokio::spawn(async move {
                        let result = claim.handle.reinitiate_attempt().await;
                        match &result {
                            // The new attempt's record exists: release the
                            // claim and poll it like everyone else.
                            Ok(()) => claim.settle(None),
                            Err(e) => claim.settle(Some(MigrationFailureReason::StateFailed(
                                format!("NotReady retry failed: {e}"),
                            ))),
                        }
                        result
                    });
                    match reinit.await {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => return Err(e),
                        // The task panicked: its claim's drop handed the
                        // failure back for another waiter.
                        Err(e) => {
                            return Err(DaemonError::Migration(MigrationError::StateFailed(
                                format!("NotReady retry task failed: {e}"),
                            )))
                        }
                    }
                    // Loop; poll this new attempt's outcome.
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Poll a single migration attempt's outcome. Returns:
    /// - `Ok(())` once the target has confirmed that it is live.
    /// - `Err(MigrationFailed(reason))` when the dispatcher
    ///   observed a structured failure.
    /// - `Err(Migration(_))` on overall-timeout or unknown abort.
    ///
    /// `overall_deadline = None` disables the deadline check — the
    /// poll loop only returns via a terminal status transition.
    async fn wait_one_attempt(
        &self,
        overall_deadline: Option<tokio::time::Instant>,
    ) -> Result<(), DaemonError> {
        loop {
            let current_phase = self.runtime.inner.orchestrator.status(self.origin_hash);
            match current_phase {
                // `Complete` included: the source is done then, and the
                // target has yet to go live. Its confirmation removes the
                // record.
                Some(_) => {}
                None => {
                    // A recorded failure is authoritative — the
                    // dispatcher populates `recent_failures` before
                    // the orchestrator removes the record, so
                    // status=None + recorded-reason unambiguously
                    // means abort.
                    // With no recorded failure: the orchestrator removes
                    // records via two paths:
                    //   1. `on_activate_ack` — success.
                    //   2. `abort_migration_with_reason` — failure,
                    //      which rides through the dispatcher's
                    //      `MigrationFailed` handler *before* the
                    //      record is dropped, so `recent_failures`
                    //      is populated first.
                    // Therefore status=None + no-recorded-failure is
                    // unambiguously success, regardless of what
                    // phase we last observed. This matters when the
                    // dispatcher runs the tail of the migration
                    // (Cutover → Complete → ActivateAck) entirely
                    // between two 50 ms polls — we may never observe
                    // `Complete` explicitly.
                    // Unless a clone owns a retry of a retriable
                    // failure it claimed (MIG-02): then the record is
                    // gone only until it re-initiates.
                    //
                    // Synchronous abort paths that bypass the
                    // dispatcher record their failure under the
                    // `recent_failures` lock in the same critical
                    // section as the abort (`cancel()`, and this
                    // loop's own timeout below, MIG-03), so a clone
                    // waiting on the same operation catches it.
                    // `start_migration_with`'s send-failure path
                    // returns `Err` before any handle exists.
                    match self.take_recent_failure() {
                        Gone::Failed(reason) => return Err(DaemonError::MigrationFailed(reason)),
                        Gone::Completed => return Ok(()),
                        // Another clone owns a retry (MIG-02): keep polling.
                        Gone::RetryPending => {}
                    }
                }
            }
            if let Some(d) = overall_deadline {
                if tokio::time::Instant::now() >= d {
                    // Record the timeout in the same critical section that
                    // drops the record, exactly as `cancel` does (MIG-03).
                    // This waiter returns its own `Err`, but a clone's
                    // plain `wait` read "record gone + no recorded failure"
                    // as success for the same aborted operation. A reason
                    // already recorded is kept; a record already gone
                    // (finished or failed meanwhile) is left to the next
                    // poll to report.
                    let aborted = {
                        let mut failures = self.runtime.inner.recent_failures.lock();
                        let aborted = self
                            .runtime
                            .inner
                            .orchestrator
                            .abort_before_handover(self.origin_hash, "timeout".into());
                        if matches!(aborted, Ok(None)) {
                            return Err(DaemonError::MigrationFailed(
                                MigrationFailureReason::OutcomeUnknown(format!(
                                    "timed out waiting in phase {current_phase:?}; the source \
                                     has handed the daemon over, and the migration goes on"
                                )),
                            ));
                        }
                        let aborted = aborted.is_ok();
                        if aborted {
                            failures.entry(self.origin_hash).or_insert_with(|| {
                                MigrationFailureReason::StateFailed("migration timed out".into())
                            });
                        }
                        aborted
                    };
                    if aborted {
                        return Err(DaemonError::Migration(MigrationError::StateFailed(
                            format!("migration timed out in phase {:?}", current_phase),
                        )));
                    }
                    if self.retrying.load(Ordering::Acquire) {
                        // Nothing to abort: a clone owns a retry and this
                        // waiter's own deadline has passed.
                        return Err(DaemonError::Migration(MigrationError::StateFailed(
                            "migration timed out while a retry was pending".into(),
                        )));
                    }
                    // The record is gone: the next poll reports the outcome.
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Re-initiate a migration attempt for the same daemon after a
    /// retriable failure. Calls the orchestrator fresh + sends the
    /// first wire message; mirrors the tail of
    /// [`DaemonRuntime::start_migration_with`] but without building
    /// a new handle (we keep the existing one).
    async fn reinitiate_attempt(&self) -> Result<(), DaemonError> {
        let msgs = self
            .runtime
            .inner
            .orchestrator
            .start_migration(self.origin_hash, self.source_node, self.target_node)
            .map_err(DaemonError::Migration)?;
        self.runtime
            .inner
            .orchestrator
            .set_progress_timeout(self.origin_hash, self.opts.progress_timeout);
        #[cfg(feature = "fixtures")]
        retry_hold::pause(self.origin_hash).await;

        let msgs = if self.opts.transport_identity {
            match self
                .runtime
                .maybe_seal_chunked_snapshot(self.origin_hash, self.target_node, msgs)
                .await
            {
                Ok(msgs) => msgs,
                Err(e) => {
                    self.abort_retry("retry seal failed");
                    return Err(e);
                }
            }
        } else {
            msgs
        };

        let dest_node = match msgs.first() {
            Some(MigrationMessage::TakeSnapshot { .. }) => self.source_node,
            Some(MigrationMessage::SnapshotReady { .. }) => self.target_node,
            Some(other) => {
                let _ = self
                    .runtime
                    .inner
                    .orchestrator
                    .abort_migration(self.origin_hash, "unexpected retry message".into());
                return Err(DaemonError::Migration(MigrationError::StateFailed(
                    format!("unexpected retry initial message: {other:?}"),
                )));
            }
            None => {
                let _ = self.runtime.inner.orchestrator.abort_migration(
                    self.origin_hash,
                    "orchestrator returned no retry messages".into(),
                );
                return Err(DaemonError::Migration(MigrationError::StateFailed(
                    "orchestrator returned no migration messages on retry".into(),
                )));
            }
        };

        for msg in &msgs {
            if let Err(e) = self.runtime.send_migration_message(dest_node, msg).await {
                // Mirror `start_migration_with`: a record the retry created
                // but never got onto the wire is aborted, or every later
                // `start_migration` answered `AlreadyMigrating` until restart
                // (SDK audit 2026-10-11).
                self.abort_retry("retry send failed");
                return Err(e);
            }
        }
        Ok(())
    }

    /// Abort the orchestrator record a failed retry created.
    fn abort_retry(&self, reason: &str) {
        let _ = self
            .runtime
            .inner
            .orchestrator
            .abort_migration(self.origin_hash, reason.into());
    }

    /// What the record's absence means, decided under `recent_failures`'
    /// lock.
    ///
    /// A TERMINAL reason is left in place: every clone of the handle that
    /// waits must see it. Consuming it made only the first waiter observe
    /// the failure — the rest read "record gone + no failure" as success
    /// (cubic review of PR #1228). The next `start_migration_with` for this
    /// origin clears it.
    ///
    /// A RETRIABLE reason, when retry is enabled, is consumed by exactly one
    /// waiter, which then owns the re-initiation: the claim sets `retrying`
    /// in the same critical section, so every other clone reports
    /// [`Gone::RetryPending`] and keeps waiting rather than reading the
    /// absence as success (MIG-02). With retry disabled nobody retries, so
    /// the reason stays for every waiter to report.
    ///
    /// The record is re-read under the lock before reporting completion: an
    /// owner clears `retrying` only after its new attempt's record exists.
    fn take_recent_failure(&self) -> Gone {
        let mut failures = self.runtime.inner.recent_failures.lock();
        match failures.get(&self.origin_hash) {
            Some(reason) if reason.is_retriable() && self.opts.retry_not_ready.is_some() => {
                match failures.remove(&self.origin_hash) {
                    Some(reason) => {
                        self.retrying.store(true, Ordering::Release);
                        Gone::Failed(reason)
                    }
                    None => Gone::RetryPending,
                }
            }
            Some(reason) => Gone::Failed(reason.clone()),
            None if self.retrying.load(Ordering::Acquire) => Gone::RetryPending,
            None if self
                .runtime
                .inner
                .orchestrator
                .status(self.origin_hash)
                .is_some() =>
            {
                // A retry re-created the record since the caller looked.
                Gone::RetryPending
            }
            None => Gone::Completed,
        }
    }

    /// Settle a retry this waiter claimed (MIG-02): publish `terminal`, if
    /// any, for every other clone, and release the claim.
    fn settle_retry(&self, terminal: Option<MigrationFailureReason>) {
        let mut failures = self.runtime.inner.recent_failures.lock();
        if let Some(reason) = terminal {
            failures.entry(self.origin_hash).or_insert(reason);
        }
        self.retrying.store(false, Ordering::Release);
    }

    /// Request abort. The orchestrator emits a `MigrationFailed`
    /// message to involved nodes and clears its record; the target
    /// rolls back via its own handler. Best-effort — a migration
    /// past `Cutover` cannot be undone, because the source has handed
    /// the daemon over. This then returns `Ok` without aborting, and the
    /// migration goes on; [`Self::wait`] reports how it ends.
    pub async fn cancel(&self) -> Result<(), DaemonError> {
        // Record the abort in the same critical section that drops the
        // orchestrator's record. The wait loop reads "record gone + no
        // recorded failure" as success, and a local abort never comes back
        // through the dispatcher's failure callback (the MigrationFailed it
        // emits goes to the source and target, not to this node) — so
        // without a recorded reason a concurrent or later `wait()` on a
        // clone reported an aborted migration as completed (SDK audit
        // 2026-10-11). Holding the map's lock across the (synchronous)
        // abort means a waiter that sees the record gone then blocks on
        // this lock and finds the reason.
        //
        // Never overwrite or delete a reason already recorded: a migration
        // the target already failed has no record left to abort, and the
        // pre-fix error path's `remove` erased that genuine failure, so
        // `wait()` reported the failed migration as completed (code review
        // 2026-10-11, RUST-1).
        let msg = {
            let mut failures = self.runtime.inner.recent_failures.lock();
            let msg = self
                .runtime
                .inner
                .orchestrator
                .abort_before_handover(self.origin_hash, "cancel requested".into())
                .map_err(DaemonError::Migration)?;
            let Some(msg) = msg else {
                return Ok(());
            };
            failures
                .entry(self.origin_hash)
                .or_insert_with(|| MigrationFailureReason::StateFailed("cancel requested".into()));
            msg
        };
        // Best-effort notify — ignore send errors, the orchestrator
        // record is already gone on our side.
        let _ = self
            .runtime
            .send_migration_message(self.source_node, &msg)
            .await;
        let _ = self
            .runtime
            .send_migration_message(self.target_node, &msg)
            .await;
        Ok(())
    }
}

impl std::fmt::Debug for MigrationHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationHandle")
            .field("origin_hash", &format_args!("{:#x}", self.origin_hash))
            .field("source_node", &format_args!("{:#x}", self.source_node))
            .field("target_node", &format_args!("{:#x}", self.target_node))
            .field("phase", &self.phase())
            .finish()
    }
}

/// What a waiter makes of its migration's record being gone.
enum Gone {
    /// A recorded failure: terminal, or a retriable one this waiter just
    /// claimed (and now owns the retry of).
    Failed(MigrationFailureReason),
    /// A clone owns a retry, or one has just re-created the record: keep
    /// waiting (MIG-02).
    RetryPending,
    /// Removed with no failure recorded: the migration completed.
    Completed,
}

/// A retriable failure one waiter claimed, owning its re-initiation
/// (MIG-02). Settle it on every way out; dropped unsettled, it hands the
/// failure back so another waiter can claim it instead of every clone
/// waiting on a retry nobody will make. It owns a clone of the handle so
/// the re-initiation task can carry it.
struct RetryClaim {
    handle: MigrationHandle,
    reason: Option<MigrationFailureReason>,
}

impl RetryClaim {
    fn settle(mut self, terminal: Option<MigrationFailureReason>) {
        self.reason = None;
        self.handle.settle_retry(terminal);
    }
}

impl Drop for RetryClaim {
    fn drop(&mut self) {
        if let Some(reason) = self.reason.take() {
            self.handle.settle_retry(Some(reason));
        }
    }
}

/// Test seam (fixtures only): hold a migration's next NotReady
/// re-initiation just after the orchestrator has created the new attempt's
/// record, before anything is sent, so a test can cancel its waiter there.
#[cfg(feature = "fixtures")]
#[doc(hidden)]
pub mod retry_hold {
    use parking_lot::Mutex;
    use std::collections::HashMap;
    use std::sync::{Arc, OnceLock};
    use tokio::sync::Notify;

    /// One held re-initiation: `paused` fires when it reaches the hold,
    /// and it continues once `release` is notified.
    #[derive(Default)]
    pub struct RetryHold {
        /// Notified when the re-initiation reaches the hold.
        pub paused: Notify,
        /// Notify to let the re-initiation continue.
        pub release: Notify,
    }

    fn holds() -> &'static Mutex<HashMap<u64, Arc<RetryHold>>> {
        static HOLDS: OnceLock<Mutex<HashMap<u64, Arc<RetryHold>>>> = OnceLock::new();
        HOLDS.get_or_init(Default::default)
    }

    /// Hold the next re-initiation of `origin_hash`'s migration.
    pub fn hold_next(origin_hash: u64) -> Arc<RetryHold> {
        let hold = Arc::new(RetryHold::default());
        holds().lock().insert(origin_hash, hold.clone());
        hold
    }

    pub(super) async fn pause(origin_hash: u64) {
        let hold = holds().lock().remove(&origin_hash);
        if let Some(hold) = hold {
            hold.paused.notify_one();
            hold.release.notified().await;
        }
    }
}

#[cfg(test)]
mod sensed_placement_tests {
    //! The SDK end of S3b. The banding itself (rank, unverdicted, not-ready,
    //! vetoes, the local fast path within a band) is witnessed in core,
    //! `compute::scheduler::tests::sensed_*`. These pin the snapshot→order
    //! join on a live runtime.

    use super::*;
    use crate::sensing::{SensedViability, SensingSnapshot};
    use ::net::adapter::net::behavior::capability::CapabilityFilter;

    async fn runtime() -> (DaemonRuntime, u64) {
        let mesh = crate::mesh::MeshBuilder::new("127.0.0.1:0", &[0x7au8; 32])
            .unwrap()
            .build()
            .await
            .unwrap();
        let id = mesh.inner().node_id();
        (DaemonRuntime::new(Arc::new(mesh)), id)
    }

    /// Sensing never ADDS a candidate: a provider ranked viable that is not
    /// an eligible node is ignored, and the only eligible node (this one)
    /// is placed.
    #[tokio::test]
    async fn a_viable_rank_outside_the_eligible_set_is_ignored() {
        let (rt, me) = runtime().await;
        let foreign =
            SensingSnapshot::for_test("gpu.infer", &[(0xDEAD, SensedViability::Viable)], &[0xDEAD]);
        let decision = rt
            .place_sensed(&CapabilityFilter::default(), &foreign)
            .expect("the local node is eligible");
        assert_eq!(decision.node_id, me);
    }

    /// Sensing never REMOVES a candidate: the only eligible node, sensed
    /// not-ready, is still placed rather than refused.
    #[tokio::test]
    async fn a_not_ready_only_candidate_is_demoted_not_refused() {
        let (rt, me) = runtime().await;
        let not_ready =
            SensingSnapshot::for_test("gpu.infer", &[(me, SensedViability::NotViable)], &[]);
        assert_eq!(
            rt.place_sensed(&CapabilityFilter::default(), &not_ready)
                .expect("demoted, not refused")
                .node_id,
            me
        );
        assert!(
            matches!(
                rt.place_migration_sensed(&CapabilityFilter::default(), me, &not_ready),
                Err(SchedulerError::NoCandidate)
            ),
            "migration excludes the source; with no other node there is no target, \
             and sensing does not invent one"
        );
    }
}
