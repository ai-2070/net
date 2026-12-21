//! [`MeshOsRuntime`] — the one-call entry point that bundles
//! the loop, the action executor, and the snapshot reader into
//! a single live object.
//!
//! Today's consumers wire the three pieces by hand:
//!
//! ```ignore
//! let parts = MeshOsLoop::new(config.clone());
//! let dispatcher = Arc::new(LoggingDispatcher::new());
//! let exec = ActionExecutor::new(parts.actions_rx, Arc::new(config), Arc::clone(&dispatcher));
//! let loop_task = tokio::spawn(parts.mesh_loop.run());
//! let exec_task = tokio::spawn(exec.run());
//! // Prefer publish_timeout over publish for long-lived sources
//! // so a wedged loop can't park the caller indefinitely.
//! parts.handle.publish_timeout(event, Duration::from_millis(50)).await?;
//! ```
//!
//! …which is fine for one or two integrations, awkward at
//! scale. `MeshOsRuntime::start(config, dispatcher)` collapses
//! it into one call and hands back a `Runtime` with
//! `handle()`, `snapshot_reader()`, `executor_stats()`, and
//! `shutdown()`. The two source-converter helpers
//! ([`super::sources::attach_to_daemon_registry`],
//! [`super::sources::attach_to_replication_coordinator`])
//! plug into the runtime's handle.

use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;

use super::config::MeshOsConfig;
use super::event::MeshOsEvent;
use super::event_loop::{
    MeshOsHandle, MeshOsHandleError, MeshOsLoop, MeshOsSnapshotReader, ProbeRegistry,
};
use super::executor::{ActionDispatcher, ActionExecutor, ExecutorStats, ExecutorStatsSnapshot};
use super::probes::{HealthProbe, LocalityProbe};
use super::scheduler::{PlacementScorer, SchedulerRegistry};
use super::snapshot::MeshOsSnapshot;
use super::sources::attach_to_daemon_registry;
use crate::adapter::net::compute::DaemonRegistry;

/// One-stop entry point. Spawns the loop + executor as tokio
/// tasks; exposes the publish handle, snapshot reader, and
/// executor stats; drives a clean shutdown via [`Self::shutdown`].
pub struct MeshOsRuntime {
    handle: MeshOsHandle,
    reader: MeshOsSnapshotReader,
    /// Loop + executor tasks. [`shutdown_with_timeout`] joins
    /// each by reference and clears it to `None` only once the
    /// task has finished (MOS-01), so until then the handle stays
    /// here, and the [`Drop`] impl aborts whichever task is still
    /// running: on a drop without shutdown, a join timeout, or a
    /// cancelled shutdown.
    loop_task: Option<JoinHandle<u64>>,
    exec_task: Option<JoinHandle<Arc<ExecutorStats>>>,
    stats: Arc<ExecutorStats>,
    /// Cloned [`ProbeRegistry`] retained so consumers can attach
    /// probes after `start`. The loop reads through the same
    /// shared cell, so additions take effect on the next Tick.
    probes: ProbeRegistry,
    /// Cloned [`SchedulerRegistry`] retained so consumers can
    /// install the placement scorer after `start`. Same
    /// shared-cell pattern as `probes`.
    scheduler: SchedulerRegistry,
    /// Shared counter the loop increments when an emitted action
    /// can't be enqueued (executor queue at
    /// `action_queue_capacity`). Sampled by the runtime for
    /// operator visibility into the silent-loss path.
    dropped_actions: Arc<AtomicU64>,
    /// Per-runtime daemon registry. Constructed on `start`; the
    /// lifecycle observer that fans daemon-lifecycle events into
    /// the loop is auto-attached. SDK consumers register daemons
    /// against this handle; substrate code can also pass a
    /// pre-built registry via [`Self::start_with_daemon_registry`]
    /// to share state with code already managing daemons.
    daemon_registry: Arc<DaemonRegistry>,
    /// `MeshOsConfig::this_node` captured at construction so the
    /// SDK can stamp it on per-daemon metadata views without
    /// re-routing through the loop's private config. Pre-fix the
    /// SDK's `MetadataView::node_id` was always `0`.
    this_node: super::event::NodeId,
    /// X-13 recovery registry — clone of the one the loop owns.
    /// SDK consumers register per-group recovery handlers here;
    /// the loop's tick handler calls `try_run_all` once per tick.
    recovery_registry: crate::adapter::net::compute::RecoveryRegistry,
}

/// Plain-value rollup of the runtime's join statistics. Returned
/// by [`MeshOsRuntime::shutdown`].
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeStats {
    /// Total reconcile passes the loop ran before exiting.
    pub reconcile_passes: u64,
    /// Final executor counters.
    pub executor: ExecutorStatsSnapshot,
    /// Total actions reconcile emitted that the action-queue
    /// rejected because the executor was at
    /// `action_queue_capacity`.
    pub dropped_actions: u64,
}

/// Builder for [`MeshOsRuntime`]. Replaces the stair-step of
/// `start_with_*` constructors with one type whose
/// `with_*` methods toggle individual extensions. The
/// `start_with_*` constructors stay as backward-compat
/// forwarders for v0.17 callers; new code should prefer the
/// builder.
///
/// Sensible defaults: empty probe + scheduler registries,
/// fresh `DaemonRegistry`, no control sink, no admin verifier,
/// no-op appenders, no-op migration aborter / snapshot source.
/// At minimum a caller supplies `config` and `dispatcher`; the
/// rest are opt-in.
pub struct MeshOsRuntimeBuilder<D: ActionDispatcher> {
    config: MeshOsConfig,
    dispatcher: Arc<D>,
    probes: ProbeRegistry,
    scheduler: SchedulerRegistry,
    daemon_registry: Option<Arc<DaemonRegistry>>,
    control_sink: Option<Arc<dyn super::control::ControlSink>>,
    admin_verifier: Option<Arc<super::ice::AdminVerifier>>,
    admin_audit_appender: Option<Arc<dyn super::audit_chain::AdminAuditChainAppender>>,
    log_appender: Option<Arc<dyn super::log_chain::LogChainAppender>>,
    failure_appender: Option<Arc<dyn super::failure_chain::FailureChainAppender>>,
    migration_aborter: Option<Arc<dyn super::migration_aborter::MigrationAborter>>,
    migration_snapshot_source:
        Option<Arc<dyn super::migration_snapshot_source::MigrationSnapshotSource>>,
}

impl<D: ActionDispatcher> MeshOsRuntimeBuilder<D> {
    /// Start a builder with the two mandatory inputs: a config
    /// and a dispatcher. Every other extension is opt-in via
    /// `with_*`.
    pub fn new(config: MeshOsConfig, dispatcher: Arc<D>) -> Self {
        Self {
            config,
            dispatcher,
            probes: ProbeRegistry::new(),
            scheduler: SchedulerRegistry::new(),
            daemon_registry: None,
            control_sink: None,
            admin_verifier: None,
            admin_audit_appender: None,
            log_appender: None,
            failure_appender: None,
            migration_aborter: None,
            migration_snapshot_source: None,
        }
    }

    /// Pre-populate the probe registry. Equivalent to
    /// adding probes one-at-a-time after start, but useful
    /// when the caller already has a fully-populated registry.
    pub fn with_probe_registry(mut self, probes: ProbeRegistry) -> Self {
        self.probes = probes;
        self
    }

    /// Pre-populate the scheduler registry.
    pub fn with_scheduler_registry(mut self, scheduler: SchedulerRegistry) -> Self {
        self.scheduler = scheduler;
        self
    }

    /// Share a `DaemonRegistry` with other subsystems instead
    /// of letting the runtime build its own. Useful when the
    /// host already holds an `Arc<DaemonRegistry>` and wants
    /// the runtime to attach to the same instance.
    pub fn with_daemon_registry(mut self, registry: Arc<DaemonRegistry>) -> Self {
        self.daemon_registry = Some(registry);
        self
    }

    /// Attach a control sink. The SDK installs one that fans
    /// out MeshOsControl events to per-daemon channels.
    pub fn with_control_sink(mut self, sink: Arc<dyn super::control::ControlSink>) -> Self {
        self.control_sink = Some(sink);
        self
    }

    /// Install an admin verifier. Required for production
    /// deployments; absent for in-process tests that don't
    /// gate on identity.
    pub fn with_admin_verifier(mut self, verifier: Arc<super::ice::AdminVerifier>) -> Self {
        self.admin_verifier = Some(verifier);
        self
    }

    /// Install an admin-audit chain appender. Production
    /// deployments wire a `TypedRedexFile<AdminAuditRecord>`
    /// here so the bounded in-memory audit ring extends to
    /// cluster-lifetime replay.
    pub fn with_admin_audit_appender(
        mut self,
        appender: Arc<dyn super::audit_chain::AdminAuditChainAppender>,
    ) -> Self {
        self.admin_audit_appender = Some(appender);
        self
    }

    /// Install a log-chain appender. Production deployments
    /// wire a `TypedRedexFile<LogRecord>` here so the bounded
    /// in-memory log ring extends to cluster-lifetime replay.
    pub fn with_log_appender(
        mut self,
        appender: Arc<dyn super::log_chain::LogChainAppender>,
    ) -> Self {
        self.log_appender = Some(appender);
        self
    }

    /// Install a failure-chain appender. The executor + loop
    /// dual-write FailureRecords here so the failure ring's
    /// bounded history extends to cluster-lifetime replay.
    pub fn with_failure_appender(
        mut self,
        appender: Arc<dyn super::failure_chain::FailureChainAppender>,
    ) -> Self {
        self.failure_appender = Some(appender);
        self
    }

    /// Install a migration-abort dispatcher. Production
    /// deployments wire the orchestrator-backed adapter; tests
    /// and bootstrap can leave this unset (the no-op default
    /// stays in place and a KillMigration commit is
    /// audit-only).
    pub fn with_migration_aborter(
        mut self,
        aborter: Arc<dyn super::migration_aborter::MigrationAborter>,
    ) -> Self {
        self.migration_aborter = Some(aborter);
        self
    }

    /// Install a migration-snapshot source. The loop calls
    /// this on every snapshot publish and embeds the result in
    /// `MeshOsSnapshot::in_flight_migrations`, so the ICE
    /// simulator can enumerate which daemon a KillMigration
    /// target would affect.
    pub fn with_migration_snapshot_source(
        mut self,
        source: Arc<dyn super::migration_snapshot_source::MigrationSnapshotSource>,
    ) -> Self {
        self.migration_snapshot_source = Some(source);
        self
    }

    /// Build the runtime and spawn the loop + executor tasks.
    /// Returns a live [`MeshOsRuntime`].
    pub fn build_and_start(self) -> MeshOsRuntime {
        let daemon_registry = self
            .daemon_registry
            .unwrap_or_else(|| Arc::new(DaemonRegistry::new()));
        MeshOsRuntime::start_with_full_extensions(
            self.config,
            self.dispatcher,
            self.probes,
            self.scheduler,
            daemon_registry,
            self.control_sink,
            self.admin_verifier,
            self.admin_audit_appender,
            self.log_appender,
            self.failure_appender,
            self.migration_aborter,
            self.migration_snapshot_source,
        )
    }
}

impl MeshOsRuntime {
    /// Spawn the loop + executor and return a live runtime.
    /// The dispatcher is whatever wires the action variants to
    /// the substrate-side mechanics (`DaemonRegistry`,
    /// migration orchestrator, admin chain commits). Tests can
    /// pass an [`super::executor::LoggingDispatcher`] for the
    /// log-only path.
    ///
    /// For non-default wiring (admin verifier, chain appenders,
    /// migration aborter, …) use
    /// [`MeshOsRuntimeBuilder`] instead — the `start_with_*`
    /// stair-step constructors below are backward-compat
    /// forwarders that flatten the builder's `with_*` calls
    /// into one positional signature.
    pub fn start<D: ActionDispatcher>(config: MeshOsConfig, dispatcher: Arc<D>) -> Self {
        Self::start_with_probes(config, dispatcher, ProbeRegistry::new())
    }

    /// Like [`Self::start`], but accepts a pre-populated
    /// [`ProbeRegistry`]. The registry is cloned and retained
    /// — consumers can keep adding probes after `start_with_probes`
    /// via [`Self::add_locality_probe`] / [`Self::add_health_probe`]
    /// or by holding their own clone of the registry.
    pub fn start_with_probes<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
    ) -> Self {
        Self::start_full(config, dispatcher, probes, SchedulerRegistry::new())
    }

    /// Like [`Self::start`], but accepts both probe and
    /// scheduler registries.
    pub fn start_full<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
        scheduler: SchedulerRegistry,
    ) -> Self {
        Self::start_with_daemon_registry(
            config,
            dispatcher,
            probes,
            scheduler,
            Arc::new(DaemonRegistry::new()),
        )
    }

    /// Most general entry point. Accepts probe + scheduler
    /// registries AND a pre-built [`DaemonRegistry`] the runtime
    /// will attach its lifecycle sink to. `start`, `start_with_probes`,
    /// and `start_full` build new registries internally; callers
    /// that need to share a registry with other subsystems pass
    /// theirs in here.
    pub fn start_with_daemon_registry<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
        scheduler: SchedulerRegistry,
        daemon_registry: Arc<DaemonRegistry>,
    ) -> Self {
        Self::start_with_options(config, dispatcher, probes, scheduler, daemon_registry, None)
    }

    /// Most-general constructor with an optional [`super::control::ControlSink`]
    /// for fan-out of `MeshOsControl` events. The SDK uses this
    /// path; substrate code that doesn't care about control
    /// fan-out should call one of the simpler `start*`
    /// constructors.
    pub fn start_with_options<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
        scheduler: SchedulerRegistry,
        daemon_registry: Arc<DaemonRegistry>,
        control_sink: Option<Arc<dyn super::control::ControlSink>>,
    ) -> Self {
        Self::start_with_all(
            config,
            dispatcher,
            probes,
            scheduler,
            daemon_registry,
            control_sink,
            None,
        )
    }

    /// Maximum-control constructor — accepts every optional
    /// extension the loop supports, including the ICE admin
    /// verifier that gates `MeshOsEvent::SignedIceCommit`
    /// folding on multi-operator signature verification.
    pub fn start_with_all<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
        scheduler: SchedulerRegistry,
        daemon_registry: Arc<DaemonRegistry>,
        control_sink: Option<Arc<dyn super::control::ControlSink>>,
        admin_verifier: Option<Arc<super::ice::AdminVerifier>>,
    ) -> Self {
        Self::start_with_audit_chain(
            config,
            dispatcher,
            probes,
            scheduler,
            daemon_registry,
            control_sink,
            admin_verifier,
            None,
        )
    }

    /// Like [`Self::start_with_all`] but also accepts an
    /// optional [`super::audit_chain::AdminAuditChainAppender`].
    /// Production deployments wire a chain-backed appender
    /// here so the audit ring's bounded history extends to
    /// cluster-lifetime replay. Test + in-process callers
    /// leave it `None` and read the in-memory ring through
    /// the snapshot.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_audit_chain<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
        scheduler: SchedulerRegistry,
        daemon_registry: Arc<DaemonRegistry>,
        control_sink: Option<Arc<dyn super::control::ControlSink>>,
        admin_verifier: Option<Arc<super::ice::AdminVerifier>>,
        admin_audit_appender: Option<Arc<dyn super::audit_chain::AdminAuditChainAppender>>,
    ) -> Self {
        Self::start_with_chains(
            config,
            dispatcher,
            probes,
            scheduler,
            daemon_registry,
            control_sink,
            admin_verifier,
            admin_audit_appender,
            None,
        )
    }

    /// Like [`Self::start_with_audit_chain`] but also accepts
    /// an optional [`super::log_chain::LogChainAppender`] for
    /// per-node log-chain history.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_chains<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
        scheduler: SchedulerRegistry,
        daemon_registry: Arc<DaemonRegistry>,
        control_sink: Option<Arc<dyn super::control::ControlSink>>,
        admin_verifier: Option<Arc<super::ice::AdminVerifier>>,
        admin_audit_appender: Option<Arc<dyn super::audit_chain::AdminAuditChainAppender>>,
        log_appender: Option<Arc<dyn super::log_chain::LogChainAppender>>,
    ) -> Self {
        Self::start_with_all_chains(
            config,
            dispatcher,
            probes,
            scheduler,
            daemon_registry,
            control_sink,
            admin_verifier,
            admin_audit_appender,
            log_appender,
            None,
        )
    }

    /// Maximal-options constructor — accepts every chain
    /// seam the substrate exposes (admin audit, log,
    /// failure). Production deployments wiring all three
    /// `TypedRedexFile<*>` chains call this directly; the
    /// other `start_with_*` constructors forward with
    /// `None` defaults for the appenders they don't surface.
    /// To also wire the migration-abort dispatcher (so an ICE
    /// `KillMigration` commit actually aborts the in-flight
    /// migration), use
    /// [`Self::start_with_full_extensions`].
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_all_chains<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
        scheduler: SchedulerRegistry,
        daemon_registry: Arc<DaemonRegistry>,
        control_sink: Option<Arc<dyn super::control::ControlSink>>,
        admin_verifier: Option<Arc<super::ice::AdminVerifier>>,
        admin_audit_appender: Option<Arc<dyn super::audit_chain::AdminAuditChainAppender>>,
        log_appender: Option<Arc<dyn super::log_chain::LogChainAppender>>,
        failure_appender: Option<Arc<dyn super::failure_chain::FailureChainAppender>>,
    ) -> Self {
        Self::start_with_full_extensions(
            config,
            dispatcher,
            probes,
            scheduler,
            daemon_registry,
            control_sink,
            admin_verifier,
            admin_audit_appender,
            log_appender,
            failure_appender,
            None,
            None,
        )
    }

    /// Full-extensions constructor — every chain seam plus the
    /// migration-abort dispatcher and the migration-snapshot
    /// source. Production deployments that want a
    /// `KillMigration` chain commit to actually abort the
    /// in-flight migration wire an
    /// [`super::migration_aborter::OrchestratorMigrationAborter`];
    /// to let the ICE blast-radius preview enumerate the
    /// targeted daemon, also wire an
    /// [`super::migration_snapshot_source::OrchestratorMigrationSnapshotSource`].
    /// Both wrap the same `Arc<MigrationOrchestrator>` so a
    /// single orchestrator handle covers both seams.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_full_extensions<D: ActionDispatcher>(
        config: MeshOsConfig,
        dispatcher: Arc<D>,
        probes: ProbeRegistry,
        scheduler: SchedulerRegistry,
        daemon_registry: Arc<DaemonRegistry>,
        control_sink: Option<Arc<dyn super::control::ControlSink>>,
        admin_verifier: Option<Arc<super::ice::AdminVerifier>>,
        admin_audit_appender: Option<Arc<dyn super::audit_chain::AdminAuditChainAppender>>,
        log_appender: Option<Arc<dyn super::log_chain::LogChainAppender>>,
        failure_appender: Option<Arc<dyn super::failure_chain::FailureChainAppender>>,
        migration_aborter: Option<Arc<dyn super::migration_aborter::MigrationAborter>>,
        migration_snapshot_source: Option<
            Arc<dyn super::migration_snapshot_source::MigrationSnapshotSource>,
        >,
    ) -> Self {
        let this_node = config.this_node;
        let super::event_loop::MeshOsLoopParts {
            mesh_loop,
            handle,
            actions_rx,
            reader,
        } = MeshOsLoop::new(config.clone());
        // Wire the daemon-lifecycle source converter so registry
        // events fan into the loop's event stream. Replaces any
        // prior observer on the registry (one observer slot per
        // registry).
        let _prior = attach_to_daemon_registry(&daemon_registry, handle.clone());
        let cfg_arc = Arc::new(config);
        let mut exec = ActionExecutor::new(actions_rx, cfg_arc, dispatcher);
        if let Some(appender) = failure_appender {
            exec = exec.with_failure_appender(appender);
        }
        // Actions the executor ends unapplied flow back to the loop,
        // which rolls back the suppression it committed (MOS-04).
        let unapplied: super::executor::UnappliedActions = Arc::default();
        exec = exec.with_unapplied_feedback(Arc::clone(&unapplied));
        // Deferred actions are revalidated against the loop's desired
        // state before their retry (MOS-10).
        let desired_view: super::executor::DesiredView = Arc::default();
        exec = exec.with_desired_view(Arc::clone(&desired_view), this_node);
        let stats = exec.stats_arc();
        // Share the executor's failures ring with the loop so
        // the snapshot publish path copies executor-side
        // failures into the snapshot's `recent_failures` field —
        // the chain-fold path is not the only surface.
        let mut mesh_loop = mesh_loop
            .with_probe_registry(probes.clone())
            .with_scheduler_registry(scheduler.clone())
            .with_executor_failures(exec.recent_failures_handle())
            .with_executor_unapplied(unapplied)
            .with_desired_view(desired_view)
            .with_executor_failure_writer(exec.failure_seq_handle(), exec.failure_appender_handle())
            .with_executor_failure_order(exec.failure_order_handle());
        if let Some(sink) = control_sink {
            mesh_loop = mesh_loop.with_control_sink(sink);
        }
        // Production-partial config detection: an admin
        // verifier is wired (production identity-layer is
        // installed) but the migration_aborter / snapshot
        // source defaults are still the no-op. A KillMigration
        // commit would land on the chain but never actually
        // abort, and the operator would have no visible
        // signal. Surface once at startup so the operator can
        // tell on first boot.
        let verifier_installed = admin_verifier.is_some();
        if let Some(verifier) = admin_verifier {
            mesh_loop = mesh_loop.with_admin_verifier(verifier);
        }
        if let Some(appender) = admin_audit_appender {
            mesh_loop = mesh_loop.with_admin_audit_appender(appender);
        }
        if let Some(appender) = log_appender {
            mesh_loop = mesh_loop.with_log_appender(appender);
        }
        let aborter_installed = migration_aborter.is_some();
        if let Some(aborter) = migration_aborter {
            mesh_loop = mesh_loop.with_migration_aborter(aborter);
        }
        let snapshot_source_installed = migration_snapshot_source.is_some();
        if let Some(source) = migration_snapshot_source {
            mesh_loop = mesh_loop.with_migration_snapshot_source(source);
        }
        if verifier_installed && (!aborter_installed || !snapshot_source_installed) {
            tracing::warn!(
                target: "meshos",
                aborter_installed,
                snapshot_source_installed,
                "MeshOsRuntime: admin verifier is wired but migration-aborter or migration-snapshot \
                 source is still the no-op default — KillMigration commits will land on the chain \
                 but won't actually abort the migration on this node. Wire the orchestrator-backed \
                 adapter before relying on KillMigration in production.",
            );
        }
        let dropped_actions = mesh_loop.dropped_actions_counter();
        // Clone the recovery registry off the loop BEFORE the
        // tokio::spawn moves the loop. The runtime surface
        // exposes this clone so SDK consumers can register
        // handlers after `start` lands.
        let recovery_registry = mesh_loop.recovery_registry().clone();
        let loop_task = tokio::spawn(mesh_loop.run());
        let exec_task = tokio::spawn(exec.run());
        Self {
            handle,
            reader,
            loop_task: Some(loop_task),
            exec_task: Some(exec_task),
            stats,
            probes,
            scheduler,
            dropped_actions,
            daemon_registry,
            this_node,
            recovery_registry,
        }
    }

    /// Sample the current count of reconcile-emitted actions
    /// the executor's mpsc rejected (queue full). A growing
    /// counter is the signal that reconcile is outpacing the
    /// dispatcher.
    pub fn dropped_actions(&self) -> u64 {
        self.dropped_actions.load(AtomicOrdering::Relaxed)
    }

    /// `MeshOsConfig::this_node` captured at construction. SDK
    /// consumers use this to stamp per-daemon metadata views so
    /// `MetadataView::node_id` reflects the runtime's identity
    /// instead of the previous hard-coded `0`.
    pub fn this_node(&self) -> super::event::NodeId {
        self.this_node
    }

    /// Install / replace the active placement scorer. Subsequent
    /// reconcile passes use the new scorer.
    pub fn install_placement_scorer(
        &self,
        scorer: Arc<dyn PlacementScorer>,
    ) -> Option<Arc<dyn PlacementScorer>> {
        self.scheduler.install(scorer)
    }

    /// Clone the scheduler registry.
    pub fn scheduler_registry(&self) -> SchedulerRegistry {
        self.scheduler.clone()
    }

    /// Install a [`LocalityProbe`] on the live loop. The probe
    /// is polled on the next Tick (and every Tick after).
    pub fn add_locality_probe(&self, probe: Arc<dyn LocalityProbe>) {
        self.probes.add_locality_probe(probe);
    }

    /// Install a [`HealthProbe`] on the live loop. Same cadence
    /// as locality probes.
    pub fn add_health_probe(&self, probe: Arc<dyn HealthProbe>) {
        self.probes.add_health_probe(probe);
    }

    /// Install an [`super::probes::InventoryProbe`] on the live
    /// loop. Polled on every Tick alongside the other probes;
    /// samples populate the per-peer inventory axes
    /// (`PeerSnapshot::cpu_load_1m` / `mem_*` / `disk_*` /
    /// `saturation_trend` / `capability_set` /
    /// `software_version` / `forked_from`).
    pub fn add_inventory_probe(&self, probe: Arc<dyn super::probes::InventoryProbe>) {
        self.probes.add_inventory_probe(probe);
    }

    /// Detach every installed [`LocalityProbe`]. Pair with
    /// [`Self::add_locality_probe`] when a caller swaps probe
    /// sources mid-flight (test harnesses, hot-config reload).
    pub fn clear_locality_probes(&self) {
        self.probes.clear_locality_probes();
    }

    /// Detach every installed [`HealthProbe`]. Same shape as
    /// [`Self::clear_locality_probes`].
    pub fn clear_health_probes(&self) {
        self.probes.clear_health_probes();
    }

    /// Detach every installed
    /// [`super::probes::InventoryProbe`]. Same shape as
    /// [`Self::clear_locality_probes`]; required when swapping
    /// sources because last-writer-wins per peer means a stale
    /// probe left installed can stomp a live replacement.
    pub fn clear_inventory_probes(&self) {
        self.probes.clear_inventory_probes();
    }

    /// Clone the probe registry. Used by tests + advanced
    /// callers that want to install probes outside the runtime's
    /// own lifetime.
    pub fn probe_registry(&self) -> ProbeRegistry {
        self.probes.clone()
    }

    /// Borrow the runtime's [`DaemonRegistry`]. The lifecycle
    /// sink is already attached, so any `register` /
    /// `unregister` call on the returned registry surfaces as a
    /// `DaemonLifecycleSignal` event in the loop's event stream.
    /// SDK consumers (Rust + future language bindings) register
    /// daemons through this handle.
    pub fn daemon_registry(&self) -> &Arc<DaemonRegistry> {
        &self.daemon_registry
    }

    /// Borrow the X-13 recovery registry. SDK consumers register
    /// per-group `RecoveryHandler` closures here; the loop runs
    /// them once per tick from inside the tick handler (after
    /// `poll_probes`, before `run_reconcile`). Cheap to clone the
    /// returned reference — the registry is Arc-wrapped.
    pub fn recovery_registry(&self) -> &crate::adapter::net::compute::RecoveryRegistry {
        &self.recovery_registry
    }

    /// Borrow the publish handle. Source converters
    /// (`attach_to_daemon_registry`, etc.) clone this to push
    /// events into the loop.
    pub fn handle(&self) -> &MeshOsHandle {
        &self.handle
    }

    /// Clone the publish handle. Cheap (one mpsc::Sender clone).
    pub fn handle_clone(&self) -> MeshOsHandle {
        self.handle.clone()
    }

    /// Borrow the snapshot reader. Phase F consumers
    /// (Deck integration, snapshot folds) clone this for
    /// out-of-loop reads.
    pub fn snapshot_reader(&self) -> &MeshOsSnapshotReader {
        &self.reader
    }

    /// Sample the most recent post-reconcile snapshot.
    pub fn snapshot(&self) -> MeshOsSnapshot {
        self.reader.read()
    }

    /// Sample the executor counters. Atomic loads — consistent
    /// per-counter but not as a single snapshot.
    pub fn executor_stats(&self) -> ExecutorStatsSnapshot {
        ExecutorStatsSnapshot {
            dispatched: self
                .stats
                .dispatched
                .load(std::sync::atomic::Ordering::Relaxed),
            failed: self.stats.failed.load(std::sync::atomic::Ordering::Relaxed),
            deferred: self
                .stats
                .deferred
                .load(std::sync::atomic::Ordering::Relaxed),
            gated: self.stats.gated.load(std::sync::atomic::Ordering::Relaxed),
            dispatch_retries: self
                .stats
                .dispatch_retries
                .load(std::sync::atomic::Ordering::Relaxed),
            cluster_backpressure_asserts: self
                .stats
                .cluster_backpressure_asserts
                .load(std::sync::atomic::Ordering::Relaxed),
            cluster_backpressure_releases: self
                .stats
                .cluster_backpressure_releases
                .load(std::sync::atomic::Ordering::Relaxed),
            chain_append_failures: self
                .stats
                .chain_append_failures
                .load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// Drive a clean shutdown. Publishes
    /// [`MeshOsEvent::Shutdown`] to the loop, waits for the
    /// loop task to exit, drops the handle so the executor's
    /// receiver returns `None`, then waits for the executor to
    /// drain. Returns the final stats.
    ///
    /// `timeout` bounds each join — past it, the future
    /// returns `LoopTimeout` / `ExecutorTimeout` once every
    /// task that had not finished is aborted and joined (each
    /// join bounded by `timeout` again). Dropping the shutdown
    /// future aborts them too. Default is 2 s —
    /// generous for the test surface, tight enough for
    /// production.
    pub async fn shutdown(self) -> Result<RuntimeStats, RuntimeShutdownError> {
        self.shutdown_with_timeout(Duration::from_secs(2)).await
    }

    /// Abort every unfinished task and wait, at most `timeout` per
    /// task, for it to stop, so a timed-out shutdown returns with
    /// its tasks gone (MOS-01). An abort takes effect at the task's
    /// next await; a task stuck in synchronous code past the bound
    /// keeps its handle here, and `Drop` repeats the abort.
    async fn abort_and_join(&mut self, timeout: Duration) {
        if let Some(task) = self.loop_task.as_mut() {
            task.abort();
            if tokio::time::timeout(timeout, &mut *task).await.is_ok() {
                self.loop_task = None;
            }
        }
        if let Some(task) = self.exec_task.as_mut() {
            task.abort();
            if tokio::time::timeout(timeout, &mut *task).await.is_ok() {
                self.exec_task = None;
            }
        }
    }

    /// `shutdown` with an explicit timeout.
    #[expect(
        clippy::expect_used,
        reason = "shutdown_with_timeout consumes self; loop_task / exec_task are Some on first call and cannot be taken twice"
    )]
    pub async fn shutdown_with_timeout(
        mut self,
        timeout: Duration,
    ) -> Result<RuntimeStats, RuntimeShutdownError> {
        // Publish the shutdown event. If the loop already
        // exited (no handles left, or panic), `publish` returns
        // an error — we ignore it; the join below will surface
        // the loop's actual status.
        //
        // BUG_AUDIT_2026_11_14 MOS-13: the publish is bounded by the
        // same `timeout`. An unbounded `publish` on a full queue in
        // front of a stalled loop blocked before either join's timeout
        // had started, so shutdown never returned. A loop that cannot
        // take the event within `timeout` will not see `Shutdown` at
        // all, so waiting on its join would only add another
        // `timeout`: it counts as a loop timeout now, and both tasks
        // are aborted and joined.
        if let Err(MeshOsHandleError::QueueFull) = self
            .handle
            .publish_timeout(MeshOsEvent::Shutdown, timeout)
            .await
        {
            self.abort_and_join(timeout).await;
            return Err(RuntimeShutdownError::LoopTimeout);
        }
        // BUG_AUDIT_2026_11_14 MOS-01: each join awaits the handle by
        // reference, so it stays in `self` until the task has finished.
        // A join that times out, or a shutdown future that is dropped
        // mid-join, drops `self` with the handle still in it, and `Drop`
        // aborts the task. A timed-out join also aborts and joins every
        // unfinished task before returning. Before, the handle was moved into `timeout`,
        // so either case detached the task: a dispatcher could keep
        // applying effects after `ExecutorTimeout`, and a loop could
        // keep its observers' event senders alive.
        let loop_task = self
            .loop_task
            .as_mut()
            .expect("loop_task taken twice — shutdown is consume-self");
        let Ok(loop_joined) = tokio::time::timeout(timeout, loop_task).await else {
            self.abort_and_join(timeout).await;
            return Err(RuntimeShutdownError::LoopTimeout);
        };
        self.loop_task = None;
        let reconcile_passes = loop_joined.map_err(RuntimeShutdownError::LoopJoinError)?;
        // The loop just published `MeshOsEvent::Shutdown`, exited
        // its run body, and dropped its `actions_tx`. The executor's
        // `actions_rx.recv()` therefore returns `None` next pop,
        // and `ActionExecutor::run` returns its accumulated stats.
        let exec_task = self
            .exec_task
            .as_mut()
            .expect("exec_task taken twice — shutdown is consume-self");
        let Ok(exec_joined) = tokio::time::timeout(timeout, exec_task).await else {
            self.abort_and_join(timeout).await;
            return Err(RuntimeShutdownError::ExecutorTimeout);
        };
        self.exec_task = None;
        let stats_arc = exec_joined.map_err(RuntimeShutdownError::ExecutorJoinError)?;
        let _ = stats_arc;
        Ok(RuntimeStats {
            reconcile_passes,
            executor: ExecutorStatsSnapshot {
                dispatched: self
                    .stats
                    .dispatched
                    .load(std::sync::atomic::Ordering::Relaxed),
                failed: self.stats.failed.load(std::sync::atomic::Ordering::Relaxed),
                deferred: self
                    .stats
                    .deferred
                    .load(std::sync::atomic::Ordering::Relaxed),
                gated: self.stats.gated.load(std::sync::atomic::Ordering::Relaxed),
                dispatch_retries: self
                    .stats
                    .dispatch_retries
                    .load(std::sync::atomic::Ordering::Relaxed),
                cluster_backpressure_asserts: self
                    .stats
                    .cluster_backpressure_asserts
                    .load(std::sync::atomic::Ordering::Relaxed),
                cluster_backpressure_releases: self
                    .stats
                    .cluster_backpressure_releases
                    .load(std::sync::atomic::Ordering::Relaxed),
                chain_append_failures: self
                    .stats
                    .chain_append_failures
                    .load(std::sync::atomic::Ordering::Relaxed),
            },
            dropped_actions: self.dropped_actions.load(AtomicOrdering::Relaxed),
        })
    }
}

impl Drop for MeshOsRuntime {
    /// If the runtime was dropped without an explicit
    /// [`shutdown`](Self::shutdown), abort whichever tasks are
    /// still in flight rather than detach them. Detaching would
    /// leak the loop + executor task tree along with the
    /// dispatcher `Arc` and the snapshot cell for the remainder
    /// of the process. After a clean `shutdown_with_timeout`
    /// the option fields are `None`, so this is a no-op.
    fn drop(&mut self) {
        let mut aborted = false;
        if let Some(loop_task) = self.loop_task.take() {
            if !loop_task.is_finished() {
                aborted = true;
                loop_task.abort();
            }
        }
        if let Some(exec_task) = self.exec_task.take() {
            if !exec_task.is_finished() {
                aborted = true;
                exec_task.abort();
            }
        }
        if aborted {
            tracing::warn!(
                target: "meshos",
                "MeshOsRuntime dropped without shutdown — aborted in-flight tasks",
            );
        }
    }
}

/// Errors from [`MeshOsRuntime::shutdown`].
#[derive(Debug)]
#[non_exhaustive]
pub enum RuntimeShutdownError {
    /// The loop task didn't exit within the shutdown timeout.
    LoopTimeout,
    /// The loop task panicked or was cancelled.
    LoopJoinError(tokio::task::JoinError),
    /// The executor task didn't exit within the shutdown
    /// timeout (despite the source channel being dropped).
    ExecutorTimeout,
    /// The executor task panicked or was cancelled.
    ExecutorJoinError(tokio::task::JoinError),
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::super::action::MaintenanceTransition;
    use super::super::action::MeshOsAction;
    use super::super::event::AdminEvent;
    use super::super::executor::LoggingDispatcher;
    use super::*;

    fn fast_cfg() -> MeshOsConfig {
        MeshOsConfig {
            this_node: 1,
            tick_interval: Duration::from_millis(10),
            event_queue_capacity: 64,
            action_queue_capacity: 64,
            backpressure: Default::default(),
            locality: Default::default(),
            maintenance: Default::default(),
            scheduler: Default::default(),
            ..Default::default()
        }
    }

    // ---------- MeshOsRuntimeBuilder coverage ----------
    //
    // Existing tests construct the runtime via the bare
    // `MeshOsRuntime::start` API. The fluent builder
    // (`MeshOsRuntimeBuilder`) wraps the same start path and
    // adds opt-in extension points (probe / scheduler registries,
    // shared daemon registry, control sink, admin verifier,
    // audit / log / failure appenders, migration aborter /
    // snapshot source). None of those wiring points were
    // exercised — a regression that, say, dropped a passed-in
    // daemon registry on the floor would slip through.

    #[tokio::test]
    async fn builder_new_and_build_and_start_run_the_loop() {
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntimeBuilder::new(fast_cfg(), Arc::clone(&dispatcher)).build_and_start();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let stats = rt.shutdown().await.expect("clean shutdown");
        assert!(
            stats.reconcile_passes >= 1,
            "builder-started runtime must run the reconcile loop; \
             got {} passes",
            stats.reconcile_passes,
        );
    }

    #[tokio::test]
    async fn builder_with_daemon_registry_shares_the_supplied_instance() {
        // Wire a caller-owned DaemonRegistry through the builder
        // and confirm the runtime didn't construct its own — the
        // `Arc::strong_count` is the simplest observable that
        // captures sharing. The runtime takes a clone (≥ 2 after
        // start); construction of its own private registry would
        // leave our caller-owned Arc at strong_count == 1.
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let registry = Arc::new(DaemonRegistry::new());
        let pre_count = Arc::strong_count(&registry);

        let rt = MeshOsRuntimeBuilder::new(fast_cfg(), Arc::clone(&dispatcher))
            .with_daemon_registry(Arc::clone(&registry))
            .build_and_start();

        assert!(
            Arc::strong_count(&registry) > pre_count,
            "runtime should hold a clone of the supplied registry",
        );

        let _ = rt.shutdown().await;
    }

    #[tokio::test]
    async fn builder_with_probe_and_scheduler_registries_run_the_loop() {
        // Pass non-default registry instances through the builder
        // and confirm the runtime accepts them and starts cleanly.
        // We don't probe-the-probes here (separate tests in
        // event_loop already pin probe behavior) — the test pins
        // that the builder hands the registries to the runtime
        // without panicking or rejecting them.
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntimeBuilder::new(fast_cfg(), Arc::clone(&dispatcher))
            .with_probe_registry(ProbeRegistry::new())
            .with_scheduler_registry(SchedulerRegistry::new())
            .build_and_start();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let stats = rt.shutdown().await.expect("clean shutdown");
        assert!(stats.reconcile_passes >= 1);
    }

    /// A dispatcher whose dispatch never completes. It signals
    /// `entered` when a dispatch starts, so tests wait for that rather
    /// than for a fixed time.
    struct HangingDispatcher {
        entered: tokio::sync::Notify,
    }
    impl HangingDispatcher {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                entered: tokio::sync::Notify::new(),
            })
        }
        async fn wait_entered(&self) {
            tokio::time::timeout(Duration::from_secs(5), self.entered.notified())
                .await
                .expect("the executor reaches the hanging dispatch");
        }
    }
    impl crate::adapter::net::behavior::meshos::executor::ActionDispatcher for HangingDispatcher {
        fn dispatch<'a>(
            &'a self,
            _action: MeshOsAction,
        ) -> futures::future::BoxFuture<
            'a,
            Result<(), crate::adapter::net::behavior::meshos::executor::DispatchError>,
        > {
            Box::pin(async move {
                self.entered.notify_one();
                std::future::pending().await
            })
        }
    }

    /// BUG_AUDIT_2026_11_14 MOS-01: an executor join that times out
    /// aborts the executor instead of detaching it. The dispatcher hangs
    /// inside an action, so the executor cannot finish within the
    /// timeout. Before the fix the handle was moved into `timeout` and
    /// dropped there: the executor kept running (and kept its
    /// dispatcher) after `ExecutorTimeout`.
    #[tokio::test]
    async fn a_timed_out_shutdown_aborts_the_task_it_gave_up_on() {
        let dispatcher = HangingDispatcher::new();
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        rt.handle()
            .publish(MeshOsEvent::AdminEvent(AdminEvent::EnterMaintenance {
                node: 1,
                drain_for: None,
            }))
            .await
            .unwrap();
        dispatcher.wait_entered().await;
        let held = Arc::strong_count(&dispatcher);
        assert!(held > 1, "the executor holds the dispatcher");

        let outcome = rt.shutdown_with_timeout(Duration::from_millis(100)).await;
        assert!(
            matches!(outcome, Err(RuntimeShutdownError::ExecutorTimeout)),
            "{outcome:?}"
        );
        for _ in 0..10 {
            if Arc::strong_count(&dispatcher) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            Arc::strong_count(&dispatcher),
            1,
            "the executor must be aborted, releasing its dispatcher, not left running"
        );
    }

    /// MOS-01, cancellation: dropping the shutdown future mid-join
    /// aborts the tasks too.
    #[tokio::test]
    async fn a_cancelled_shutdown_aborts_the_tasks() {
        let dispatcher = HangingDispatcher::new();
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        rt.handle()
            .publish(MeshOsEvent::AdminEvent(AdminEvent::EnterMaintenance {
                node: 1,
                drain_for: None,
            }))
            .await
            .unwrap();
        dispatcher.wait_entered().await;

        // The caller gives up long before the 10 s join timeout.
        let cancelled = tokio::time::timeout(
            Duration::from_millis(100),
            rt.shutdown_with_timeout(Duration::from_secs(10)),
        )
        .await;
        assert!(cancelled.is_err(), "the shutdown was still waiting");
        for _ in 0..10 {
            if Arc::strong_count(&dispatcher) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(Arc::strong_count(&dispatcher), 1, "no task left running");
    }

    /// A health probe that blocks the loop inside its first tick until
    /// the test releases it.
    struct StallingProbe {
        entered: parking_lot::Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release: parking_lot::Mutex<std::sync::mpsc::Receiver<()>>,
    }
    impl HealthProbe for StallingProbe {
        fn health_samples(
            &self,
        ) -> Vec<(super::super::event::NodeId, super::super::event::NodeHealth)> {
            if let Some(entered) = self.entered.lock().take() {
                let _ = entered.send(());
                // Returns once the test drops the sender. `block_in_place`
                // hands this worker's core (and the timer driver, if it
                // holds it) to another thread first, so the rest of the
                // runtime, the test's timers included, keeps running.
                let _ = tokio::task::block_in_place(|| self.release.lock().recv());
            }
            Vec::new()
        }
    }

    /// BUG_AUDIT_2026_11_14 MOS-13: shutdown is bounded even when the
    /// loop is stalled behind a full event queue. Before the fix the
    /// `Shutdown` publish waited for queue space with no bound, before
    /// either join's timeout had started, so this never returned.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_is_bounded_when_the_loop_is_stalled_behind_a_full_queue() {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let probes = ProbeRegistry::new();
        probes.add_health_probe(Arc::new(StallingProbe {
            entered: parking_lot::Mutex::new(Some(entered_tx)),
            release: parking_lot::Mutex::new(release_rx),
        }));
        let rt = MeshOsRuntimeBuilder::new(fast_cfg(), Arc::new(LoggingDispatcher::new()))
            .with_probe_registry(probes)
            .with_scheduler_registry(SchedulerRegistry::new())
            .build_and_start();

        // Wait for the loop to stall in its first tick, then fill the
        // event queue behind it.
        let deadline = Instant::now() + Duration::from_secs(5);
        while entered_rx.try_recv().is_err() {
            assert!(Instant::now() < deadline, "the loop never ticked");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let handle = rt.handle();
        while handle
            .try_publish(MeshOsEvent::AdminEvent(AdminEvent::EnterMaintenance {
                node: 1,
                drain_for: None,
            }))
            .is_ok()
        {}

        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            rt.shutdown_with_timeout(Duration::from_millis(100)),
        )
        .await;
        drop(release_tx);
        assert!(
            matches!(outcome, Ok(Err(RuntimeShutdownError::LoopTimeout))),
            "shutdown must return LoopTimeout within its bound, got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn dropping_runtime_without_shutdown_aborts_tasks() {
        // Regression for I5: dropping the runtime without
        // calling `shutdown` used to detach both JoinHandles,
        // leaking the loop + executor task tree forever. The
        // `Drop` impl now aborts in-flight tasks.
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        // Capture handles before drop so we can confirm
        // post-drop they're abort()ed.
        // The runtime owns the only JoinHandle, so the test
        // observes via the dispatcher's Arc strong count: when
        // the executor task is aborted, the dispatcher Arc held
        // inside drops, reducing the strong count.
        let initial_count = Arc::strong_count(&dispatcher);
        drop(rt);
        // Yield so the abort takes effect on the runtime tasks.
        for _ in 0..10 {
            tokio::task::yield_now().await;
            if Arc::strong_count(&dispatcher) < initial_count {
                break;
            }
        }
        assert!(
            Arc::strong_count(&dispatcher) < initial_count,
            "executor task should have been aborted, releasing its dispatcher Arc",
        );
    }

    #[tokio::test]
    async fn runtime_start_and_clean_shutdown() {
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        // Let ticks fire.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let stats = rt.shutdown().await.expect("clean shutdown");
        // At least a couple of reconcile passes ran.
        assert!(
            stats.reconcile_passes >= 1,
            "expected reconcile passes, got {}",
            stats.reconcile_passes,
        );
    }

    #[tokio::test]
    async fn runtime_handle_publishes_into_the_loop() {
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        // EnterMaintenance + empty workload → reconcile emits
        // CommitMaintenanceTransition(Maintenance).
        rt.handle()
            .publish(MeshOsEvent::AdminEvent(AdminEvent::EnterMaintenance {
                node: 1,
                drain_for: None,
            }))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = rt.shutdown().await.expect("clean shutdown");
        let log = dispatcher.log();
        assert!(
            log.iter().any(|a| matches!(
                a,
                MeshOsAction::CommitMaintenanceTransition {
                    target: MaintenanceTransition::Maintenance,
                    ..
                }
            )),
            "expected maintenance transition in dispatcher log; got {log:?}",
        );
    }

    #[tokio::test]
    async fn runtime_snapshot_reader_reflects_post_reconcile_state() {
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        rt.handle()
            .publish(MeshOsEvent::ReplicaUpdate(
                super::super::event::ReplicaUpdate::Added {
                    chain: 0xC0FFEE,
                    holder: 7,
                },
            ))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let snap = rt.snapshot();
        let entry = snap.replicas.get(&0xC0FFEE).expect("replica observed");
        assert_eq!(entry.holders, vec![7]);
        let _ = rt.shutdown().await;
    }

    #[tokio::test]
    async fn runtime_executor_stats_increment_on_dispatch() {
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        rt.handle()
            .publish(MeshOsEvent::AdminEvent(AdminEvent::EnterMaintenance {
                node: 1,
                drain_for: None,
            }))
            .await
            .unwrap();
        // Poll until at least one action dispatches, rather than
        // sleeping a fixed window. Bounded deadline so a wedged
        // executor surfaces as a clear timeout rather than a
        // silent stats==0 pass.
        let deadline = Instant::now() + Duration::from_secs(2);
        let stats = loop {
            let stats = rt.executor_stats();
            if stats.dispatched >= 1 {
                break stats;
            }
            if Instant::now() >= deadline {
                panic!("executor did not dispatch within 2s; final stats={stats:?}");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(
            stats.dispatched >= 1,
            "expected at least one dispatch; got {stats:?}",
        );
        let _ = rt.shutdown().await;
    }

    #[tokio::test]
    async fn handle_clone_works_for_multiple_sources() {
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        let h1 = rt.handle_clone();
        let h2 = rt.handle_clone();
        h1.publish(MeshOsEvent::Tick).await.unwrap();
        h2.publish(MeshOsEvent::Tick).await.unwrap();
        let _ = rt.shutdown().await;
        // Just compile + run cleanly — the handle_clone path
        // is what source converters use to plug in.
        let _ = Instant::now();
    }

    #[tokio::test]
    async fn snapshot_recent_failures_surfaces_executor_dispatch_failures() {
        // Without the executor → loop failures ring wiring, every
        // consumer of `runtime.snapshot().recent_failures` saw an
        // empty deque — the executor maintained its own ring but
        // nothing published it. This test seeds a dispatch
        // failure via LoggingDispatcher::fail_next and asserts
        // the snapshot reflects it.
        use super::super::executor::DispatchError;
        let dispatcher = Arc::new(LoggingDispatcher::new());
        dispatcher.fail_next(DispatchError::drop("synthetic failure"));
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        // Drive an EnterMaintenance — reconcile emits a
        // CommitMaintenanceTransition that the dispatcher's
        // queued `fail_next` will reject, recording one failure
        // on the executor's ring.
        rt.handle()
            .publish(MeshOsEvent::AdminEvent(AdminEvent::EnterMaintenance {
                node: 1,
                drain_for: None,
            }))
            .await
            .unwrap();
        // Poll up to a couple of seconds for the executor to
        // record + the loop to publish.
        let deadline = Instant::now() + Duration::from_secs(2);
        let failures = loop {
            let snap = rt.snapshot();
            if !snap.recent_failures.is_empty() {
                break snap.recent_failures;
            }
            if Instant::now() >= deadline {
                panic!(
                    "expected at least one failure in snapshot; executor stats = {:?}",
                    rt.executor_stats()
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(
            failures
                .iter()
                .any(|f| f.reason.contains("synthetic failure")),
            "expected the synthetic-failure record in {failures:?}",
        );
        let _ = rt.shutdown().await;
    }

    #[tokio::test]
    async fn daemon_registry_accessor_attaches_lifecycle_observer_on_start() {
        // The runtime owns a DaemonRegistry and auto-attaches the
        // daemon-lifecycle source converter during `start`. SDK
        // consumers reach the registry via `daemon_registry()` and
        // register daemons through it.
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let rt = MeshOsRuntime::start(fast_cfg(), Arc::clone(&dispatcher));
        assert!(
            rt.daemon_registry().has_lifecycle_observer(),
            "runtime should auto-attach the daemon lifecycle observer",
        );
        // The accessor returns the same Arc each call — same
        // shared registry, not a new one.
        let a = Arc::as_ptr(rt.daemon_registry());
        let b = Arc::as_ptr(rt.daemon_registry());
        assert_eq!(a, b, "daemon_registry() must return the runtime-owned Arc");
        let _ = rt.shutdown().await;
    }

    #[tokio::test]
    async fn start_with_full_extensions_wires_migration_aborter() {
        use super::super::migration_aborter::{BufferingMigrationAborter, MigrationAborter};
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let aborter = Arc::new(BufferingMigrationAborter::default());
        let rt = MeshOsRuntime::start_with_full_extensions(
            fast_cfg(),
            Arc::clone(&dispatcher),
            ProbeRegistry::new(),
            SchedulerRegistry::new(),
            Arc::new(DaemonRegistry::new()),
            None,
            None,
            None,
            None,
            None,
            Some(aborter.clone() as Arc<dyn MigrationAborter>),
            None,
        );
        rt.handle()
            .publish(MeshOsEvent::AdminEvent(AdminEvent::KillMigration {
                migration: 0xDEAD,
            }))
            .await
            .unwrap();
        // Poll for the aborter to see the call.
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if !aborter.captured().is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                panic!(
                    "aborter did not observe KillMigration within 2s; captured={:?}",
                    aborter.captured(),
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(aborter.captured(), vec![0xDEAD]);
        let _ = rt.shutdown().await;
    }

    #[tokio::test]
    async fn start_with_full_extensions_wires_migration_snapshot_source() {
        use super::super::migration_snapshot_source::MigrationSnapshotSource;
        use super::super::snapshot::{MigrationPhaseSnapshot, MigrationSnapshot};

        struct OneMigrationSource;
        impl MigrationSnapshotSource for OneMigrationSource {
            fn list(&self) -> Vec<MigrationSnapshot> {
                vec![MigrationSnapshot {
                    daemon_origin: 0xABCD,
                    phase: MigrationPhaseSnapshot::Cutover,
                    elapsed_ms: 750,
                    ..Default::default()
                }]
            }
        }

        let dispatcher = Arc::new(LoggingDispatcher::new());
        let source: Arc<dyn MigrationSnapshotSource> = Arc::new(OneMigrationSource);
        let rt = MeshOsRuntime::start_with_full_extensions(
            fast_cfg(),
            Arc::clone(&dispatcher),
            ProbeRegistry::new(),
            SchedulerRegistry::new(),
            Arc::new(DaemonRegistry::new()),
            None,
            None,
            None,
            None,
            None,
            None,
            Some(source),
        );
        // Poll until the loop publishes a snapshot reflecting
        // the source's contents.
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let snap = rt.snapshot();
            if !snap.in_flight_migrations.is_empty() {
                assert_eq!(snap.in_flight_migrations.len(), 1);
                assert_eq!(snap.in_flight_migrations[0].daemon_origin, 0xABCD);
                assert_eq!(snap.in_flight_migrations[0].elapsed_ms, 750);
                break;
            }
            if Instant::now() >= deadline {
                panic!("snapshot did not pick up the source's in-flight migrations within 2s",);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = rt.shutdown().await;
    }

    #[tokio::test]
    async fn daemon_registry_can_be_pre_supplied_via_start_with_daemon_registry() {
        // Callers that need to share a registry with other
        // subsystems (the audit log, a metrics surface, etc.)
        // pass theirs in via `start_with_daemon_registry`.
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let registry = Arc::new(DaemonRegistry::new());
        let rt = MeshOsRuntime::start_with_daemon_registry(
            fast_cfg(),
            Arc::clone(&dispatcher),
            ProbeRegistry::new(),
            SchedulerRegistry::new(),
            Arc::clone(&registry),
        );
        assert!(Arc::ptr_eq(rt.daemon_registry(), &registry));
        assert!(registry.has_lifecycle_observer());
        let _ = rt.shutdown().await;
    }
}
