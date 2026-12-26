//! `Redex` — manager owning the `ChannelName -> RedexFile` map.
//!
//! Holds an optional reference to an [`AuthGuard`](super::super::AuthGuard)
//! plus a local origin-hash. When auth is wired up, `open_file` rejects
//! opens unless `(origin, canonical channel name)` has been explicitly
//! authorized via [`AuthGuard::allow_channel`]. The 16-bit wire
//! `channel_hash` alone is not sufficient here — at mesh scale it
//! collides often enough to allow ACL bypass between unrelated names,
//! and even a 64-bit non-cryptographic hash would be crackable by
//! birthday search offline. Keying on the canonical name is the only
//! collision-free answer.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;
use parking_lot::Mutex;

use super::super::channel::{AclPrincipal, AuthGuard, ChannelName};
use super::config::RedexFileConfig;
use super::error::RedexError;
use super::file::RedexFile;
use super::replication::{ChannelId, ReplicaRole};
use super::replication_batch::BatchingDispatcher;
use super::replication_budget::BandwidthBudget;
use super::replication_config::PlacementStrategy;
use super::replication_config::PEER_SYNC_BYTES_PER_S_DEFAULT;
use super::replication_coordinator::{ChannelIdentity, ReplicationCoordinator};
use super::replication_limits::NodeLimits;
use super::replication_metrics::{ReplicationMetricsRegistry, ReplicationMetricsSnapshot};
use super::replication_router::RedexReplicationRouter;
use super::replication_runtime::{spawn_limited_replication_runtime, RuntimeInputs};
use crate::adapter::net::MeshNode;

#[cfg(feature = "redex-disk")]
use std::path::PathBuf;

/// Replication wiring installed by [`Redex::enable_replication`]. Owns
/// the mesh handle (used as both `ChainTagSink` and
/// `ReplicationDispatcher`), the per-`Redex` router shared with the
/// mesh's `SUBPROTOCOL_REDEX` inbound dispatch, and the metrics
/// registry that every per-channel coordinator publishes to.
///
/// The `Drop` impl uninstalls the router from the mesh — otherwise
/// the mesh holds the only remaining `Arc<RedexReplicationRouter>`
/// after `Redex` drops, keeping every per-channel runtime task
/// alive with no Redex driving them. Routing-then-dropping the
/// router lets the runtime handles drop, which closes their
/// inboxes, which lets the tokio tasks exit cleanly.
struct ReplicationWiring {
    mesh: Arc<MeshNode>,
    router: Arc<RedexReplicationRouter>,
    metrics: Arc<ReplicationMetricsRegistry>,
    /// What this manager's channels may do together.
    limits: Arc<NodeLimits>,
    /// How this manager's channels send.
    dispatcher: Arc<BatchingDispatcher>,
}

/// The chain-tag sink a channel's coordinator uses.
///
/// Every channel on a `Redex` advertises the same origin
/// (`causal:<principal>`), so one channel's `withdraw_chain` would remove
/// the tag the others still need: closing channel A made an active
/// channel B undiscoverable, and B's coordinator, unaware, never put it
/// back. This sink claims the tag on the mesh's holder registry
/// ([`MeshNode::announce_chain_held`]), which withdraws only when the last
/// claimant lets go. The registry is mesh-scoped because the tag is: two
/// managers on one mesh, or two wiring generations across a disable /
/// re-enable, would otherwise withdraw each other's claims.
///
/// `holder` is unique per sink (per runtime), not per channel, so a
/// channel closed and reopened at once can't lose its new claim to the
/// old runtime's late withdraw.
struct ChannelChainSink {
    mesh: Arc<MeshNode>,
    holder: u64,
}

/// Source of [`ChannelChainSink::holder`] keys.
static NEXT_CHAIN_HOLDER: AtomicU64 = AtomicU64::new(0);

#[async_trait::async_trait]
impl super::ChainTagSink for ChannelChainSink {
    async fn announce_chain(
        &self,
        origin_hash: u64,
        tip_seq: u64,
    ) -> Result<(), crate::error::AdapterError> {
        self.mesh
            .announce_chain_held(self.holder, origin_hash, tip_seq)
            .await
    }

    async fn withdraw_chain(&self, origin_hash: u64) -> Result<(), crate::error::AdapterError> {
        self.mesh
            .withdraw_chain_held(self.holder, origin_hash)
            .await
    }
}

/// Per-channel replication status entry surfaced by
/// [`Redex::replication_status_snapshot`]. Pairs with the
/// [`ReplicationMetricsSnapshot`] atomic-counter view for the full
/// operator observability picture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationChannelStatus {
    /// Human-readable channel name (matches the
    /// `ChannelMetrics::channel` field in the metrics snapshot).
    pub channel_name: String,
    /// Current replica role per the state machine.
    pub role: ReplicaRole,
    /// Coordinator's view of the local `tail_seq`. The leader's
    /// view is canonical; replica views catch up via the heartbeat
    /// cycle.
    pub tail_seq: u64,
    /// Set when this node's replica log was found diverged from its
    /// leader's and the channel is quarantined (REPL-07): an operator
    /// must rebuild the log, then call
    /// [`ReplicationCoordinator::clear_divergence`].
    pub diverged: Option<super::replication_coordinator::Divergence>,
}

impl Drop for ReplicationWiring {
    fn drop(&mut self) {
        // Remove exactly this manager's router: another replicated
        // `Redex` sharing the mesh keeps its own (REPL-04). Clearing the
        // whole slot used to break the survivor's inbound routing.
        let router = self.router.clone() as Arc<dyn super::ReplicationInboundRouter>;
        self.mesh.remove_replication_inbound_router(&router);
    }
}

/// Wiring kept alive while `Redex::enable_greedy_dataforts` is in
/// effect. `Drop` un-installs the observer from the mesh so the
/// hot path falls back to the lock-read-and-skip pattern.
#[cfg(feature = "dataforts")]
struct GreedyWiring {
    mesh: Arc<MeshNode>,
    runtime: Arc<super::super::dataforts::GreedyRuntime>,
    /// Periodic `gravity_tick` driver, spawned by
    /// `Redex::enable_gravity_for_greedy`. `None` when gravity
    /// is not enabled. Aborted on `Drop` to stop the tick loop.
    #[cfg(feature = "dataforts")]
    gravity_tick_task: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

#[cfg(feature = "dataforts")]
impl Drop for GreedyWiring {
    fn drop(&mut self) {
        // Stop the gravity-tick loop first so the runtime drop
        // path doesn't race a tick mid-flight.
        #[cfg(feature = "dataforts")]
        if let Some(task) = self.gravity_tick_task.lock().take() {
            task.abort();
        }
        self.mesh.set_greedy_observer(None);
        // PLMT-07: balance every blob reference the cache recorded on an
        // operator-installed refcount table before the runtime is let go.
        // Without this the table kept a positive count for every reference
        // the discarded cache had held, and GC could never collect those
        // blobs. With the observer gone no new dispatch starts, and the
        // table is detached under the shadow lock, so a dispatch still in
        // flight records nothing after this (BLOB-07).
        self.runtime.clear_blob_refcount_table();
    }
}

/// Shut replication runtimes down gracefully. `cancel` sends `Shutdown`
/// and awaits the task, which withdraws the channel's replica candidacy
/// and chain advertisement on its way to `Idle`; merely dropping a
/// handle aborts the task and skips all of it, leaving the mesh
/// advertising a channel this node no longer serves (and, for
/// resolver-placed channels, keeping peers from re-selecting). Off a
/// tokio runtime there is nothing to await on, so fall back to the
/// abort.
fn shut_down_runtimes(handles: Vec<Arc<super::replication_runtime::ReplicationRuntimeHandle>>) {
    if handles.is_empty() {
        return;
    }
    match tokio::runtime::Handle::try_current() {
        Ok(rt) => {
            rt.spawn(async move {
                for handle in handles {
                    handle.cancel().await;
                }
            });
        }
        Err(_) => {
            for handle in &handles {
                let _ = handle.try_dispatch(super::replication_runtime::Inbound::Shutdown);
            }
            drop(handles);
        }
    }
}

/// What [`Redex::close_if_unused`] did.
#[cfg(feature = "dataforts")]
pub(crate) enum CloseIfUnused {
    /// The file is closed, by this call or before it.
    Closed,
    /// Someone else holds or tails it. The handle comes back.
    InUse(RedexFile),
    /// It is in memory only, so closing it would lose it.
    OnlyCopy,
}

/// Manager for a set of RedEX files bound to channel names.
pub struct Redex {
    files: DashMap<ChannelName, RedexFile>,
    auth: Option<Arc<AuthGuard>>,
    principal: AclPrincipal,
    #[cfg(feature = "redex-disk")]
    persistent_dir: Option<PathBuf>,
    /// Cumulative count of `build_file` invocations. Sits next to the
    /// `files` map purely so regression tests can assert that
    /// concurrent `open_file` calls for the same name don't both
    /// build — a previous version had two threads race past the
    /// `files.get()` precheck, both run `build_file`, and the loser
    /// of the subsequent `or_insert` was dropped without `close()`,
    /// leaking its `Interval` fsync task and dup file handles for
    /// the lifetime of the runtime.
    build_count: AtomicU64,
    /// One gate per name that a first open or a delete is working on.
    /// A first open builds its file under its name's gate rather than
    /// under `files`' shard lock: building reads and checks the whole
    /// file from disk, and the shard lock would hold up every other
    /// name in the shard, its reopens and `get_file` included. The
    /// gate holds up only the same name. An entry goes when its last
    /// user is done.
    name_gates: DashMap<ChannelName, Arc<Mutex<()>>>,
    /// Replication wiring installed by [`Redex::enable_replication`].
    /// `None` keeps the manager single-node — opens with
    /// `RedexFileConfig::replication == Some(_)` then surface a typed
    /// error.
    replication: parking_lot::RwLock<Option<Arc<ReplicationWiring>>>,
    /// Greedy-LRU wiring installed by
    /// [`Redex::enable_greedy_dataforts`]. `None` keeps greedy
    /// caching disabled — inbound events flow through the mesh's
    /// hot path with a single `RwLock` read and skip.
    #[cfg(feature = "dataforts")]
    greedy: parking_lot::RwLock<Option<Arc<GreedyWiring>>>,
}

impl Redex {
    /// Create a manager without auth enforcement. Suitable for
    /// single-process tests and local workloads.
    pub fn new() -> Self {
        Self {
            files: DashMap::new(),
            auth: None,
            principal: AclPrincipal::Origin(0),
            #[cfg(feature = "redex-disk")]
            persistent_dir: None,
            build_count: AtomicU64::new(0),
            name_gates: DashMap::new(),
            replication: parking_lot::RwLock::new(None),
            #[cfg(feature = "dataforts")]
            greedy: parking_lot::RwLock::new(None),
        }
    }

    /// Create a manager that rejects `open_file` unless the
    /// `(principal, channel)` pair has been authorized by `guard`
    /// via [`AuthGuard::allow_channel`]. Uses the exact 64-bit
    /// channel identity, not the 16-bit wire hash — see the module
    /// docs for rationale.
    ///
    /// Takes an `origin_hash` rather than an [`AclPrincipal`] so a
    /// caller cannot wire this **storage** gate to a subscriber's node
    /// id. It would compile and behave: the subscribe path is the ACL's
    /// only production writer and grants exactly `Node(node_id)`, so a
    /// `Redex` built with a node principal would find those entries and
    /// authorize `open_file` on any channel that peer had merely
    /// subscribed to — the subscription-to-storage escalation this
    /// boundary exists to prevent. The type makes that unrepresentable
    /// rather than merely discouraged.
    pub fn with_auth(guard: Arc<AuthGuard>, origin_hash: u64) -> Self {
        Self::with_auth_principal(guard, AclPrincipal::Origin(origin_hash))
    }

    /// The unconstrained constructor `with_auth` wraps.
    ///
    /// **Private, and it must stay private.** `pub(crate)` was still too
    /// wide: any module in this crate could build the storage gate with
    /// an `AclPrincipal::Node`, and since the subscribe path is the
    /// ACL's only production writer and grants exactly `Node(node_id)`,
    /// such a `Redex` would authorize `open_file` on every channel a
    /// peer had merely subscribed to. That is the
    /// subscription-to-storage escalation the principal type exists to
    /// make unrepresentable — a boundary is not enforced if the crate
    /// can step around it.
    ///
    /// Only this module and its nested tests need it, which is exactly
    /// what private reaches.
    fn with_auth_principal(guard: Arc<AuthGuard>, principal: AclPrincipal) -> Self {
        Self {
            files: DashMap::new(),
            auth: Some(guard),
            principal,
            #[cfg(feature = "redex-disk")]
            persistent_dir: None,
            build_count: AtomicU64::new(0),
            name_gates: DashMap::new(),
            replication: parking_lot::RwLock::new(None),
            #[cfg(feature = "dataforts")]
            greedy: parking_lot::RwLock::new(None),
        }
    }

    /// Set the base directory for disk-backed (`persistent: true`)
    /// files. All files opened with `persistent: true` use
    /// `<dir>/<channel_path>/{idx,dat}` for durability.
    #[cfg(feature = "redex-disk")]
    pub fn with_persistent_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.persistent_dir = Some(dir.into());
        self
    }

    /// Locate a typed adapter checkpoint only after the normal channel
    /// authorization and persistent-file configuration checks have passed.
    #[cfg(all(feature = "cortex", feature = "redex-disk"))]
    pub(crate) fn cortex_checkpoint_path(
        &self,
        name: &ChannelName,
        config: RedexFileConfig,
    ) -> Result<PathBuf, RedexError> {
        self.open_file(name, config)?.settle_state()?;
        let base = self.persistent_dir.as_ref().ok_or_else(|| {
            RedexError::Channel("persistent checkpoint requires a persistent directory".into())
        })?;
        Ok(super::disk::channel_dir(base, name).join(super::disk::CHECKPOINT_FILE))
    }

    /// Install replication wiring rooted at `mesh`. Constructs a
    /// fresh [`RedexReplicationRouter`] + [`ReplicationMetricsRegistry`]
    /// and registers the router on the mesh for `SUBPROTOCOL_REDEX`
    /// inbound dispatch. Idempotent — repeated calls return without
    /// disturbing the existing router (the second installation would
    /// orphan every per-channel runtime registered under the first).
    ///
    /// After this returns, [`Self::open_file`] with a
    /// [`RedexFileConfig::replication`] of `Some(cfg)` spawns a
    /// per-channel runtime instead of producing the typed error.
    pub fn enable_replication(&self, mesh: Arc<MeshNode>) {
        let mut slot = self.replication.write();
        if slot.is_some() {
            return;
        }
        let router = Arc::new(RedexReplicationRouter::new());
        let metrics = Arc::new(ReplicationMetricsRegistry::new());
        // Beside any other manager's router on this mesh, never in place
        // of it (REPL-04).
        mesh.add_replication_inbound_router(
            router.clone() as Arc<dyn super::ReplicationInboundRouter>
        );
        *slot = Some(Arc::new(ReplicationWiring {
            dispatcher: Arc::new(BatchingDispatcher::new(mesh.clone())),
            mesh,
            router,
            metrics,
            limits: Arc::new(NodeLimits::new()),
        }));
    }

    /// Uninstall the wiring [`Self::enable_replication`] installed.
    /// Idempotent; a no-op when replication isn't enabled.
    ///
    /// Every per-channel replication runtime is unregistered and shut
    /// down, the inbound router is removed from the mesh, and the
    /// manager drops its `Arc<MeshNode>`. Called inside a tokio runtime,
    /// each channel shuts down gracefully in a spawned task, withdrawing
    /// its chain advertisement on the way to `Idle`; the runtime tasks'
    /// own mesh references go when they finish, shortly after this
    /// returns. Called outside one, the tasks are aborted instead. Open files stay open as
    /// local logs. A later `enable_replication` installs fresh wiring;
    /// channels opened before it stay unreplicated until reopened.
    ///
    /// Without this, only dropping the `Redex` released the mesh, so a
    /// binding whose node shutdown needs sole ownership of the
    /// `Arc<MeshNode>` (Node's) couldn't shut down while the `Redex`
    /// lived.
    pub fn disable_replication(&self) {
        if let Some((handles, _)) = self.take_replication() {
            shut_down_runtimes(handles);
        }
    }

    /// [`Self::disable_replication`], returning once every channel's
    /// runtime has shut down and dropped its mesh reference.
    ///
    /// `disable_replication` only schedules that shutdown, so a caller
    /// whose next step needs the mesh's only reference (the Node
    /// binding's `NetMesh.shutdown`) should await this instead.
    pub async fn disable_replication_and_wait(&self) {
        let Some((handles, dispatcher)) = self.take_replication() else {
            return;
        };
        for handle in handles {
            handle.cancel().await;
        }
        dispatcher.close().await;
    }

    /// Uninstall the wiring and hand back the runtimes to shut down, and what
    /// they send through.
    #[allow(clippy::type_complexity)]
    fn take_replication(
        &self,
    ) -> Option<(
        Vec<Arc<super::replication_runtime::ReplicationRuntimeHandle>>,
        Arc<BatchingDispatcher>,
    )> {
        let wiring = self.replication.write().take()?;
        let handles: Vec<_> = wiring
            .router
            .snapshot_handles()
            .into_iter()
            .filter_map(|(channel_id, _)| wiring.router.unregister(&channel_id))
            .collect();
        // `ReplicationWiring::drop` uninstalls the router from the mesh.
        let dispatcher = wiring.dispatcher.clone();
        drop(wiring);
        Some((handles, dispatcher))
    }

    /// Install greedy-LRU wiring rooted at `mesh`. Validates the
    /// supplied [`super::super::dataforts::GreedyConfig`], builds
    /// a [`super::super::dataforts::GreedyRuntime`] that opens
    /// per-channel cache files against this manager + announces
    /// chains via the mesh's `ChainTagSink` impl, and installs
    /// the runtime as the mesh's greedy observer.
    ///
    /// Idempotent — a second call with greedy already enabled
    /// returns `Ok` without rebuilding (caller can layer
    /// `disable_greedy_dataforts` + `enable_greedy_dataforts` to
    /// reconfigure).
    ///
    /// Returns `Err(GreedyConfigError)` for invalid configs —
    /// numeric bounds + bandwidth-fraction range. The runtime is
    /// never installed on an invalid config so operators see the
    /// typed error before observing any cache writes.
    ///
    /// `local_caps` snapshots the node's advertised capability
    /// set at install time so the intent / colocation admission
    /// gates have something to evaluate against. Refresh via
    /// [`Self::greedy_runtime`] + `set_local_caps` after each
    /// `MeshNode::announce_capabilities`.
    #[cfg(feature = "dataforts")]
    pub fn enable_greedy_dataforts(
        self: &Arc<Self>,
        mesh: Arc<MeshNode>,
        config: super::super::dataforts::GreedyConfig,
        local_caps: Arc<crate::adapter::net::behavior::capability::CapabilitySet>,
        intent_registry: crate::adapter::net::behavior::placement::IntentRegistry,
    ) -> Result<(), super::super::dataforts::GreedyConfigError> {
        config.validate()?;
        let mut slot = self.greedy.write();
        if slot.is_some() {
            return Ok(());
        }
        // PLMT-03: a claimant on the mesh's holder registry, like every
        // replication coordinator. Greedy withdraws an origin when its
        // own last cached channel for it leaves, but through the bare
        // mesh sink that withdrawal also removed a tag another claimant
        // (a replicated channel with the same origin) still held. Now it
        // drops only greedy's claim.
        let sink = Arc::new(ChannelChainSink {
            mesh: mesh.clone(),
            holder: NEXT_CHAIN_HOLDER.fetch_add(1, Ordering::Relaxed),
        }) as Arc<dyn super::ChainTagSink>;
        // Weakly held (PLMT-01): `self` owns the runtime through `greedy`.
        let runtime = Arc::new(super::super::dataforts::GreedyRuntime::new_for_manager(
            config,
            self,
            sink,
            local_caps,
            intent_registry,
        ));
        mesh.set_greedy_observer(Some(
            runtime.clone() as Arc<dyn super::super::dataforts::GreedyObserver>
        ));
        *slot = Some(Arc::new(GreedyWiring {
            mesh,
            runtime,
            #[cfg(feature = "dataforts")]
            gravity_tick_task: parking_lot::Mutex::new(None),
        }));
        Ok(())
    }

    /// Enable data-gravity heat-counter emission on the already-
    /// installed greedy runtime. Validates the supplied policy,
    /// installs it on the runtime, and spawns a tokio task that
    /// fires `gravity_tick().await` on `tick_interval` cadence.
    ///
    /// Requires `enable_greedy_dataforts` to have been called
    /// first — without an installed greedy runtime the heat
    /// counter has nothing to read from. Returns
    /// `Err(GreedyConfigError::*)` if greedy isn't enabled or
    /// the policy fails validation (range / non-finite checks).
    ///
    /// Idempotent — a second call replaces the prior policy +
    /// restarts the tick task. The heat registry resets on each
    /// re-enable so the new policy starts from a clean slate.
    ///
    /// `mesh` is consumed for its
    /// [`super::super::dataforts::HeatSink`] impl
    /// (`announce_heat` / `withdraw_heat`).
    #[cfg(feature = "dataforts")]
    pub fn enable_gravity_for_greedy(
        &self,
        mesh: Arc<MeshNode>,
        policy: super::super::dataforts::DataGravityPolicy,
        tick_interval: std::time::Duration,
    ) -> Result<(), super::super::dataforts::DataGravityPolicyError> {
        policy.validate()?;
        let wiring = self.greedy.read().clone();
        let Some(wiring) = wiring else {
            return Err(super::super::dataforts::DataGravityPolicyError::GreedyNotEnabled);
        };
        let heat_sink: Arc<dyn super::super::dataforts::HeatSink> = mesh.clone();
        wiring.runtime.set_gravity(policy, heat_sink);

        // Replace any existing tick task with a fresh one.
        let runtime_for_task = wiring.runtime.clone();
        let new_task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(tick_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                runtime_for_task.gravity_tick().await;
            }
        });
        let prev = wiring.gravity_tick_task.lock().replace(new_task);
        if let Some(task) = prev {
            task.abort();
        }
        Ok(())
    }

    /// Disable data-gravity emission. Stops the tick task,
    /// clears the heat registry, and leaves greedy itself
    /// running. Idempotent — no-op when gravity isn't enabled.
    #[cfg(feature = "dataforts")]
    pub fn disable_gravity_for_greedy(&self) {
        let wiring = self.greedy.read().clone();
        let Some(wiring) = wiring else {
            return;
        };
        if let Some(task) = wiring.gravity_tick_task.lock().take() {
            task.abort();
        }
        wiring.runtime.clear_gravity();
    }

    /// Borrow the installed greedy runtime, if any. Cheap clone
    /// of the `Arc` — callers refresh local caps via
    /// `runtime.set_local_caps` after every announce.
    #[cfg(feature = "dataforts")]
    pub fn greedy_runtime(&self) -> Option<Arc<super::super::dataforts::GreedyRuntime>> {
        self.greedy.read().as_ref().map(|w| w.runtime.clone())
    }

    /// Uninstall the greedy wiring. Idempotent — `None` if greedy
    /// wasn't enabled.
    #[cfg(feature = "dataforts")]
    pub fn disable_greedy_dataforts(&self) {
        let _wiring = self.greedy.write().take();
        // Wiring's Drop calls mesh.set_greedy_observer(None).
    }

    /// Operator-facing read-path lookup: if greedy is holding a
    /// cached copy of `channel`, return the cache's `RedexFile`
    /// so the caller can `tail` / `read_range` against it.
    ///
    /// The cache file is keyed under a synthesized name
    /// (`dataforts/greedy/<channel_hash_hex>`) per
    /// [`super::super::dataforts::synthesize_cache_channel_name`];
    /// callers pass the *real* channel name and this method does
    /// the synthesis internally. On a cache hit, this also bumps
    /// the read-recency LRU position and the
    /// `dataforts_greedy_serve_count_total` metric — same shape
    /// as the substrate's "served from cache" accounting.
    ///
    /// Returns `None` when greedy isn't enabled OR the channel
    /// isn't in the cache. Callers fall back to whatever they
    /// were doing before greedy (typically the substrate's own
    /// `find_chain_holders` + network fetch).
    #[cfg(feature = "dataforts")]
    pub fn greedy_cache_for(&self, channel: &ChannelName) -> Option<RedexFile> {
        let runtime = self.greedy_runtime()?;
        // The greedy data-plane cache keys on the wire `u16` hash
        // (that's what the inbound packet path carries); the
        // canonical `u32` hash from `ChannelName::hash()` widens it
        // for ACL / config / RYW elsewhere in the stack but the
        // observe path stays on wire width.
        let synth = super::super::dataforts::synthesize_cache_channel_name(channel.wire_hash());
        let file = runtime.cache_file(&synth)?;
        runtime.note_read(&synth);
        Some(file)
    }

    /// Cumulative count of per-channel replication runtimes currently
    /// registered on this manager. `0` when replication is not
    /// enabled. Exposed for tests + operator observability.
    pub fn replication_runtime_count(&self) -> usize {
        self.replication
            .read()
            .as_ref()
            .map(|w| w.router.len())
            .unwrap_or(0)
    }

    /// The per-channel [`ReplicationCoordinator`] for `name`, if a
    /// replicated runtime was spawned for it. `None` when:
    /// - replication is not enabled on this manager, OR
    /// - no file is open at `name`, OR
    /// - the file at `name` was opened without
    ///   `RedexFileConfig::replication`.
    ///
    /// Exposed for operator inspection (`coordinator.role()`,
    /// `coordinator.metrics()`) and test-driven role transitions
    /// (`coordinator.transition_to(target, signal)`). Production
    /// drives transitions through the placement filter (Phase F) +
    /// election cycle; the surface is here so operators can also
    /// force a transition for recovery / debugging.
    pub fn replication_coordinator_for(
        &self,
        name: &ChannelName,
    ) -> Option<Arc<ReplicationCoordinator>> {
        let wiring = self.replication.read().as_ref().cloned()?;
        let channel_id = ChannelId::from_name(name);
        let handle = wiring.router.get(&channel_id)?;
        Some(handle.coordinator().clone())
    }

    /// Read-only snapshot of the per-channel replication metrics —
    /// the seven counter / gauge shapes from
    /// [`CONFIG_REPLICATION.md`](../../../docs/CONFIG_REPLICATION.md):
    /// `*_lag_seconds`, `*_sync_bytes_total`, `*_leader_changes_total`,
    /// `*_under_capacity_total`, `*_skip_ahead_total`,
    /// `*_election_thrash_total`, `*_witness_withdrawals_total`.
    ///
    /// `None` when replication isn't enabled on this manager.
    ///
    /// Cheap — copies atomic counters into plain data. Suitable for
    /// a per-scrape Prometheus pull. See
    /// [`ReplicationMetricsSnapshot::prometheus_text`] for the
    /// rendered output; [`Self::replication_prometheus_text`] is the
    /// one-call wrapper.
    pub fn replication_metrics_snapshot(&self) -> Option<ReplicationMetricsSnapshot> {
        let wiring = self.replication.read().as_ref().cloned()?;
        Some(wiring.metrics.snapshot())
    }

    /// Convenience wrapper — render the replication metrics snapshot
    /// as Prometheus text. Returns the empty string when replication
    /// isn't enabled (rather than `None`) so the call site can pipe
    /// it straight into an HTTP body without an `unwrap_or_default`.
    pub fn replication_prometheus_text(&self) -> String {
        self.replication_metrics_snapshot()
            .map(|s| s.prometheus_text())
            .unwrap_or_default()
    }

    /// Per-channel replication status snapshot — the richer view
    /// the Phase H `MeshDaemon::snapshot` integration point was
    /// supposed to surface. For every replicated channel registered
    /// on this manager, returns the current `ReplicaRole`,
    /// `tail_seq`, and `channel_name`. Pair with
    /// [`Self::replication_metrics_snapshot`] for the full
    /// observability picture (status here + atomic counters there).
    ///
    /// `None` when replication isn't enabled. Empty vector when
    /// replication is enabled but no channels have been opened.
    pub fn replication_status_snapshot(&self) -> Option<Vec<ReplicationChannelStatus>> {
        let wiring = self.replication.read().as_ref().cloned()?;
        let mut entries: Vec<ReplicationChannelStatus> = wiring
            .router
            .snapshot_handles()
            .into_iter()
            .map(|(_channel_id, handle)| {
                let coordinator = handle.coordinator();
                ReplicationChannelStatus {
                    channel_name: coordinator.channel().channel_name.clone(),
                    role: coordinator.role(),
                    tail_seq: coordinator.tail_seq(),
                    diverged: coordinator.divergence(),
                }
            })
            .collect();
        // Stable order — keyed on channel_name like the metrics
        // snapshot, so the two snapshots line up by channel.
        entries.sort_by(|a, b| a.channel_name.cmp(&b.channel_name));
        Some(entries)
    }

    /// Open (create if absent) a RedEX file bound to `name`.
    ///
    /// Re-opening an existing name returns the existing handle. The
    /// `config` argument is honored only on first open; subsequent
    /// opens ignore it and return the live file.
    ///
    /// With `persistent: true`, the manager must have been configured
    /// via `with_persistent_dir` (feature `redex-disk`) — otherwise
    /// `open_file` returns a [`RedexError::Channel`] that describes
    /// the missing base dir.
    pub fn open_file(
        &self,
        name: &ChannelName,
        config: RedexFileConfig,
    ) -> Result<RedexFile, RedexError> {
        self.open_file_created(name, config).map(|(file, _)| file)
    }

    /// [`Self::open_file`], also saying whether THIS call created the
    /// file (a first open) rather than returning one already open.
    ///
    /// A consumer that shares the manager with others (the greedy cache
    /// shares the application's) owns only the files it created, and may
    /// close only those (BUG_AUDIT_2026_11_14 BLOB-05).
    pub fn open_file_created(
        &self,
        name: &ChannelName,
        config: RedexFileConfig,
    ) -> Result<(RedexFile, bool), RedexError> {
        if let Some(auth) = &self.auth {
            // Use the canonical-name ACL for the storage decision —
            // `is_authorized` (16-bit hash) is reserved for the
            // fast-path packet check where AEAD integrity backstops
            // any bloom-filter false positives. Storage access has
            // no such backstop, and even a 64-bit non-cryptographic
            // hash would be birthday-crackable offline, so the ACL
            // keys on the full canonical name.
            // Disjointness from remote subscribers' grants is now a
            // property of the KEY, not of luck. The previous comment
            // here argued the local entity and remote subscribers stay
            // apart "simply by the natural spread of node_ids" — the
            // local entity in the lower 2^32, remote node_ids across
            // the full range. That was the untyped-key hazard stated
            // out loud: it is an observation about value distribution,
            // not an invariant, and it silently becomes false the
            // moment either side's derivation changes.
            //
            // `AclPrincipal` makes the derivation part of the key, so a
            // subscribe-granted `Node(x)` cannot satisfy this lookup
            // even if `x` equals this manager's principal value (I1).
            if !auth.is_authorized_full(self.principal, name) {
                return Err(RedexError::Unauthorized);
            }
        }

        // Validate the replication config before anything else —
        // surface the typed error to the caller before we either
        // build the file or attempt to spawn a runtime. An invalid
        // config can't escape into the coordinator's hot loop.
        if let Some(rep) = config.replication.as_ref() {
            rep.validate()
                .map_err(|e| RedexError::Channel(format!("replication config invalid: {e}")))?;
            if self.replication.read().is_none() {
                return Err(RedexError::Channel(
                    "RedexFileConfig::replication requires Redex::enable_replication(mesh)".into(),
                ));
            }
        }

        // Lock-free fast path for the common re-open case: avoid taking
        // a shard write entry when the file is already present.
        if let Some(existing) = self.files.get(name) {
            ensure_reopen_replication_matches(self, name, config.replication.as_ref())?;
            return Ok((existing.clone(), false));
        }

        // First-open path. Take the name's gate BEFORE running
        // `build_file`, and look again under it. The gate is what
        // serializes concurrent first-openers for the same name: the
        // loser waits on it and finds the winner's file. An earlier
        // version ran `build_file` outside any lock and resolved with
        // `or_insert(file)`; under `persistent: true` +
        // `FsyncPolicy::Interval` both threads spawned an `Interval`
        // fsync task and held independent file handles, and the loser
        // of `or_insert` was dropped without `close()` — so its Notify
        // never fired and the leaked task plus dup handles outlived
        // the call. The version after it held the shard's vacant entry
        // across the build instead, which held up every name in the
        // shard for as long as recovery read the file.
        let replication_cfg = config.replication.clone();
        let (file, created) = self.with_name_gate(name, || {
            if let Some(existing) = self.files.get(name) {
                ensure_reopen_replication_matches(self, name, replication_cfg.as_ref())?;
                return Ok((existing.clone(), false));
            }
            #[cfg(test)]
            if let Some(hook) = DURING_BUILD.with(|h| h.borrow_mut().take()) {
                hook();
            }
            let file = self.build_file(name, config)?;
            // Register the replication runtime BEFORE the file is
            // published (REPL-06). A concurrent identical first open
            // that saw the file before its runtime used to read the
            // missing registration as "opened without replication" and
            // refuse. Holding the wiring's read lock through the
            // registration keeps a racing `disable_replication` from
            // taking the wiring between the check and the router
            // insert (the runtime would register on a router nobody
            // shuts down).
            if let Some(rep_cfg) = replication_cfg {
                let guard = self.replication.read();
                let Some(wiring) = guard.as_ref() else {
                    let _ = file.close();
                    return Err(RedexError::Channel(
                        "replication wiring removed between precheck and spawn".into(),
                    ));
                };
                self.spawn_replication_for(name, &file, rep_cfg, wiring);
            }
            // Vacant: every insert into `files` is this one, under
            // this name's gate, after the look above.
            let previous = self.files.insert(name.clone(), file.clone());
            debug_assert!(previous.is_none(), "a first open found its name taken");
            Ok((file, true))
        })?;
        if !created {
            return Ok((file, false));
        }

        // The instant the file is visible to every other opener.
        #[cfg(test)]
        if let Some(hook) = AFTER_PUBLISH.with(|h| h.borrow_mut().take()) {
            hook(self, name);
        }

        Ok((file, true))
    }

    /// Spawn the per-channel replication runtime and register it on
    /// the router. Caller already validated `cfg`.
    fn spawn_replication_for(
        &self,
        name: &ChannelName,
        file: &RedexFile,
        cfg: super::replication_config::ReplicationConfig,
        wiring: &ReplicationWiring,
    ) {
        let channel_id = ChannelId::from_name(name);
        let identity = ChannelIdentity {
            channel_name: name.as_str().to_string(),
            // `ChannelIdentity.origin_hash` is a replication-layer
            // identity (what `announce_chain` advertises), NOT an ACL
            // key — so it takes the scalar, deliberately and visibly,
            // via `raw()` rather than an implicit conversion.
            origin_hash: self.principal.raw(),
        };

        // The replica set. Pinned: the literal list, fixed. Standard /
        // ColocationStrict: resolved by the runtime every tick from the
        // replica-candidate tags (REDEX_REPLICA_PLACEMENT_PLAN.md), so it
        // starts empty and follows roster changes.
        let replica_set: Vec<crate::adapter::net::behavior::placement::NodeId> =
            match &cfg.placement {
                PlacementStrategy::Pinned(nodes) => nodes.clone(),
                _ => Vec::new(),
            };
        let replica_resolver: Option<Arc<dyn super::replication_placement::ReplicaSetResolver>> =
            match &cfg.placement {
                PlacementStrategy::Pinned(_) => None,
                strategy => Some(Arc::new(
                    super::replication_placement::MeshReplicaPlacement::new(
                        wiring.mesh.clone(),
                        name.clone(),
                        usize::from(cfg.effective_factor()),
                        *strategy == PlacementStrategy::ColocationStrict,
                        &cfg.placement_metadata,
                    ),
                )),
            };

        let heartbeat_ms = cfg.heartbeat_ms;
        let quiet_when_idle = cfg.quiet_when_idle;
        let leader_pinned = cfg.leader_pinned;
        let budget_fraction = cfg.replication_budget_fraction;
        // v0.3 Phase D2: snapshot the bandwidth-class config
        // before `cfg` moves into the coordinator below.
        let default_bandwidth_class = cfg.default_bandwidth_class;
        let background_fraction = cfg.background_fraction;
        // TODO(plan-§6): wire the measured NIC peak from the
        // proximity-graph throughput probe here. Until that
        // lands, use a 1 Gbps placeholder (`PEER_SYNC_BYTES_PER_S_DEFAULT`).
        // The fraction arm of `BandwidthBudget::new` scales
        // this down. Operators with >1 Gbps links will see
        // under-utilization when budget_fraction approaches
        // 1.0 until this constant is replaced with the
        // measurement.
        let budget = Arc::new(Mutex::new(BandwidthBudget::new(
            budget_fraction,
            PEER_SYNC_BYTES_PER_S_DEFAULT,
            Instant::now(),
        )));

        let coordinator = Arc::new(ReplicationCoordinator::new(
            identity.clone(),
            cfg,
            Arc::new(ChannelChainSink {
                mesh: wiring.mesh.clone(),
                holder: NEXT_CHAIN_HOLDER.fetch_add(1, Ordering::Relaxed),
            }) as Arc<dyn super::ChainTagSink>,
            wiring.metrics.as_ref(),
        ));

        let self_node_id = wiring.mesh.node_id();
        let replica_set_has_self = replica_set.contains(&self_node_id);
        let proximity = wiring.mesh.proximity_graph().clone();
        let rtt_lookup: super::replication_runtime::RttLookup = Arc::new(
            move |node: crate::adapter::net::behavior::placement::NodeId| {
                if node == self_node_id {
                    Some(std::time::Duration::ZERO)
                } else {
                    // Mirror `node_id_to_graph_id` from
                    // `mesh.rs`: zero-pad the u64 into the first 8
                    // bytes of a 32-byte proximity NodeId.
                    let mut graph_id = [0u8; 32];
                    graph_id[0..8].copy_from_slice(&node.to_le_bytes());
                    proximity.rtt_to(&graph_id)
                }
            },
        );

        let file_clone = file.clone();
        let tail_provider: Arc<dyn Fn() -> u64 + Send + Sync> =
            Arc::new(move || file_clone.next_seq());

        let inputs = RuntimeInputs {
            channel: identity,
            channel_id,
            self_node_id,
            replica_set,
            heartbeat_ms,
            wall_clock_provider: Arc::new(|| {
                use std::time::{SystemTime, UNIX_EPOCH};
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0)
            }),
            tail_provider,
            rtt_lookup,
            file: file.clone(),
            // v0.3 Phase D2: per-channel bandwidth-class default
            // + background-fraction admission threshold, sourced
            // from the ReplicationConfig fields (snapshotted
            // above before `cfg` moved into the coordinator).
            default_bandwidth_class,
            background_fraction,
            // Only a pinned set names its members up front; Standard /
            // ColocationStrict members join through the resolver.
            bootstrap_replica: replica_set_has_self,
            leader_pinned,
            replica_resolver,
            quiet_when_idle,
        };

        let handle = Arc::new(spawn_limited_replication_runtime(
            inputs,
            coordinator,
            wiring.dispatcher.clone() as Arc<dyn super::ReplicationDispatcher>,
            budget,
            wiring.limits.clone(),
        ));

        // Register on the router; if a prior handle was registered
        // for the same channel (reopen path), the predecessor is
        // returned. R-21: try_dispatch(Shutdown) is best-effort
        // belt-and-suspenders — `register()`'s swap dropped the
        // router's Arc<RuntimeHandle> on the predecessor, which
        // is the only sender into its inbox; the task observes a
        // closed receiver on its next poll and exits via the
        // `None` arm in the main loop (same shape as Shutdown
        // itself). If the inbox happened to be at cap-1024 the
        // try_dispatch returns Err(_) silently, which is fine
        // because the closed-receiver path will still drive the
        // task out.
        if let Some(prev) = wiring.router.register(channel_id, handle) {
            let _ = prev.try_dispatch(super::replication_runtime::Inbound::Shutdown);
        }
    }

    /// Run `f` holding `name`'s gate (see `name_gates`), and drop the
    /// gate's entry if nobody else is waiting on it.
    fn with_name_gate<R>(&self, name: &ChannelName, f: impl FnOnce() -> R) -> R {
        let gate = Arc::clone(&self.name_gates.entry(name.clone()).or_default());
        let result = {
            let _held = gate.lock();
            f()
        };
        // Clones are taken under the shard lock this also holds, so a
        // count of two (the map's and this one) means nobody else has
        // one or can take one before the entry goes.
        self.name_gates
            .remove_if(name, |_, entry| Arc::strong_count(entry) == 2);
        result
    }

    fn build_file(
        &self,
        name: &ChannelName,
        config: RedexFileConfig,
    ) -> Result<RedexFile, RedexError> {
        self.build_count.fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "redex-disk")]
        if config.persistent {
            let dir = self.persistent_dir.as_ref().ok_or_else(|| {
                RedexError::Channel(
                    "config.persistent=true requires Redex::with_persistent_dir(...)".into(),
                )
            })?;
            return RedexFile::open_persistent(name.clone(), config, dir);
        }
        Ok(RedexFile::new(name.clone(), config))
    }

    /// Cumulative number of times `build_file` has run on this manager.
    /// Increments once per *first* open of a `ChannelName`; re-opens of
    /// an already-built file do not. Tests assert this against the
    /// number of distinct names opened to confirm concurrent
    /// `open_file` calls did not double-build.
    #[cfg(test)]
    pub(crate) fn build_count(&self) -> u64 {
        self.build_count.load(Ordering::Relaxed)
    }

    /// Look up an already-opened file.
    pub fn get_file(&self, name: &ChannelName) -> Option<RedexFile> {
        self.files.get(name).map(|r| r.clone())
    }

    /// Whether opening `name` would find a file rather than create one: it
    /// is open here, or the persistent directory holds it.
    ///
    /// For callers that probe for files they do not own, which
    /// [`Self::open_file`] would create. A directory that cannot be read
    /// counts as present, so that the open reports why.
    pub fn has_file(&self, name: &ChannelName) -> bool {
        self.files.contains_key(name) || self.has_directory(name)
    }

    #[cfg(feature = "redex-disk")]
    fn has_directory(&self, name: &ChannelName) -> bool {
        self.persistent_dir.as_ref().is_some_and(|base| {
            super::disk::channel_dir(base, name)
                .try_exists()
                .unwrap_or(true)
        })
    }

    #[cfg(not(feature = "redex-disk"))]
    fn has_directory(&self, _name: &ChannelName) -> bool {
        false
    }

    /// Close and remove a file. Outstanding tail streams receive
    /// `RedexError::Closed`. No-op if no file is open under `name`.
    /// If the channel had a replication runtime spawned, the runtime
    /// is unregistered from the router and signaled to shut down;
    /// the runtime exits on its next inbox poll after observing
    /// `Inbound::Shutdown`.
    pub fn close_file(&self, name: &ChannelName) -> Result<(), RedexError> {
        if let Some(wiring) = self.replication.read().as_ref().cloned() {
            let channel_id = ChannelId::from_name(name);
            if let Some(handle) = wiring.router.unregister(&channel_id) {
                shut_down_runtimes(vec![handle]);
            }
        }
        // BUG_AUDIT_2026_11_14 PERSIST-07: hold the map entry's guard
        // across `close()`, as `close_and_unlink_file` does, and remove
        // the entry only after close returns. Removing it first let a
        // concurrent `open_file` build a SECOND disk segment for the same
        // directory while the old handle was still closing: its recovery
        // could truncate the payload tail of an in-flight append whose
        // index record then landed and reported success, against bytes
        // the new handle had cut. The entry guard holds the shard lock, so
        // `open_file` (both its fast path and its first-open entry) waits
        // for the close to finish.
        if let dashmap::mapref::entry::Entry::Occupied(occ) = self.files.entry(name.clone()) {
            let result = occ.get().close();
            // `close` marks the file closed before it can fail (a failed
            // final sync), so the entry goes either way and the error is
            // the caller's.
            occ.remove();
            result?;
        }
        Ok(())
    }

    /// Close `name` only if the file open under it is `file`, the same
    /// instance (BLOB-05). Returns whether it closed. A consumer closing
    /// a file it created must not close one that someone else reopened
    /// under the same name since.
    pub fn close_file_if(&self, name: &ChannelName, file: &RedexFile) -> Result<bool, RedexError> {
        if let dashmap::mapref::entry::Entry::Occupied(occ) = self.files.entry(name.clone()) {
            if !occ.get().same_instance(file) {
                return Ok(false);
            }
            // Replication teardown does not touch `files`, so it is safe
            // under the entry guard.
            if let Some(wiring) = self.replication.read().as_ref().cloned() {
                let channel_id = ChannelId::from_name(name);
                if let Some(handle) = wiring.router.unregister(&channel_id) {
                    shut_down_runtimes(vec![handle]);
                }
            }
            let result = occ.get().close();
            occ.remove();
            result?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Close `name` if nothing uses it: `file`, which is given up, was the
    /// last handle besides this manager's, and nobody tails it. For a
    /// consumer with more files than it can keep open. No fsync: what the
    /// appends left unsynced stays so, and [`Self::open_file`] followed by
    /// [`RedexFile::sync`] still makes it durable.
    ///
    /// Every other handle comes from this map's entry or from another
    /// handle, so with the entry held the check cannot go stale. A
    /// replicated file is always in use, by its runtime.
    #[cfg(feature = "dataforts")]
    pub(crate) fn close_if_unused(&self, name: &ChannelName, file: RedexFile) -> CloseIfUnused {
        let dashmap::mapref::entry::Entry::Occupied(occ) = self.files.entry(name.clone()) else {
            return CloseIfUnused::Closed;
        };
        if !occ.get().same_instance(&file) {
            return CloseIfUnused::Closed;
        }
        if !file.is_disk_backed() {
            return CloseIfUnused::OnlyCopy;
        }
        drop(file);
        if !occ.get().is_unused() {
            return CloseIfUnused::InUse(occ.get().clone());
        }
        occ.get().close_without_sync();
        occ.remove();
        CloseIfUnused::Closed
    }

    /// Whether `name` holds an event here, without opening a closed file:
    /// that would read all of it. It is then not checked either, so a
    /// damaged file counts until it is opened. `None` when only an open can
    /// tell.
    #[cfg(feature = "dataforts")]
    pub(crate) fn holds_event(&self, name: &ChannelName) -> Result<Option<bool>, RedexError> {
        if !self.has_file(name) {
            return Ok(Some(false));
        }
        if !self.may_open(name) {
            return Err(RedexError::Unauthorized);
        }
        if let Some(file) = self.get_file(name) {
            return Ok(Some(!file.is_empty()));
        }
        #[cfg(feature = "redex-disk")]
        if let Some(base) = self.persistent_dir.as_ref() {
            return Ok(super::disk::holds_entry(base, name));
        }
        Ok(None)
    }

    /// The payload of the first event of `name`, read from disk without
    /// opening the file, which costs several times the read. **Unchecked**:
    /// the caller has to know what it should be. `None` when the file is
    /// open, or an open is needed to say more.
    #[cfg(feature = "dataforts")]
    pub(crate) fn read_first_of_closed(&self, name: &ChannelName) -> Option<bytes::Bytes> {
        if self.files.contains_key(name) || !self.may_open(name) {
            return None;
        }
        #[cfg(feature = "redex-disk")]
        if let Some(base) = self.persistent_dir.as_ref() {
            return super::disk::read_first_payload(base, name).map(Into::into);
        }
        None
    }

    /// The check [`Self::open_file`] makes, for what stands in for an open.
    #[cfg(feature = "dataforts")]
    fn may_open(&self, name: &ChannelName) -> bool {
        self.auth
            .as_ref()
            .is_none_or(|auth| auth.is_authorized_full(self.principal, name))
    }

    /// Close the file (as [`Self::close_file`]) AND unlink any
    /// persistent on-disk segment for the channel. Idempotent: a
    /// channel that has no persistent dir or is unknown to the
    /// manager returns Ok. Used by the blob GC sweep so a swept
    /// chunk doesn't accumulate as an orphaned segment directory
    /// on `with_persistent(true)` deployments.
    ///
    /// Holds the name's gate, and the dashmap entry write guard for
    /// the channel name, across the close-then-unlink sequence. Pre-fix the entry
    /// was dropped between `close_file` (which removes from the
    /// map) and `remove_dir_all`; a concurrent `open_file` for the
    /// same name landed a fresh entry in the gap, then the unlink
    /// blew away the new segment dir and the next append hit
    /// ENOENT. Holding the gate and the entry guard blocks any
    /// concurrent `open_file` on the same name until both phases
    /// complete.
    pub fn close_and_unlink_file(&self, name: &ChannelName) -> Result<(), RedexError> {
        // Shut the replication runtime down first — same as
        // `close_file`. This call doesn't touch the `files` map so
        // it's safe to run before taking the entry guard.
        if let Some(wiring) = self.replication.read().as_ref().cloned() {
            let channel_id = ChannelId::from_name(name);
            if let Some(handle) = wiring.router.unregister(&channel_id) {
                shut_down_runtimes(vec![handle]);
            }
        }
        // Hold the name's gate and the entry guard across close +
        // unlink so a concurrent `open_file` for the same name blocks
        // until both phases complete. The gate is what holds up a
        // first open, which builds under it and not under the shard
        // lock: without it, the vacant arm below could delete the
        // directory a first open is reading. The Entry holds the per-shard
        // write lock; performing the disk unlink inside the
        // Occupied arm before the final `occ.remove()` keeps the
        // map slot locked across the entire sequence. A vacant
        // slot still acquires the lock (via `entry()`); we drop
        // the guard immediately so the no-op path doesn't block
        // longer than necessary.
        self.with_name_gate(name, || {
            match self.files.entry(name.clone()) {
                dashmap::mapref::entry::Entry::Occupied(occ) => {
                    let file = occ.get().clone();
                    // Not `close()`: that fsyncs the segment, and this runs
                    // under the map lock with the next line deleting it.
                    file.close_for_deletion();
                    #[cfg(feature = "redex-disk")]
                    if let Some(base) = self.persistent_dir.as_ref() {
                        let dir = super::disk::channel_dir(base, name);
                        match std::fs::remove_dir_all(&dir) {
                            Ok(()) => {}
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                            Err(e) => {
                                // It stays after all, so it gets the barrier a
                                // close promises. The deletion's error is the
                                // one to report.
                                if let Err(sync) = file.sync() {
                                    tracing::warn!(
                                        channel = %name.as_str(),
                                        error = %sync,
                                        "redex: a file that could not be deleted \
                                         could not be synced either"
                                    );
                                }
                                return Err(RedexError::io(e));
                            }
                        }
                    }
                    occ.remove();
                    Ok(())
                }
                dashmap::mapref::entry::Entry::Vacant(_) => {
                    // No live heap entry; still attempt the disk
                    // unlink for the persistent-only case (an
                    // operator-restart cycle could have left the
                    // dir behind without an open file).
                    #[cfg(feature = "redex-disk")]
                    if let Some(base) = self.persistent_dir.as_ref() {
                        let dir = super::disk::channel_dir(base, name);
                        match std::fs::remove_dir_all(&dir) {
                            Ok(()) => {}
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                            Err(e) => return Err(RedexError::io(e)),
                        }
                    }
                    Ok(())
                }
            }
        })
    }

    /// Snapshot list of currently open files. Cheap clone.
    pub fn open_files(&self) -> Vec<RedexFile> {
        self.files.iter().map(|r| r.value().clone()).collect()
    }

    /// Run retention on every open file. Typically called on a
    /// heartbeat tick by the owning runtime. A file whose disk
    /// compaction fails is logged and skipped; use
    /// [`Self::try_sweep_retention`] to learn about it.
    pub fn sweep_retention(&self) {
        // Over a snapshot: a sweep may rewrite the file on disk, and doing
        // that inside the map's iterator held up opens and closes.
        for file in self.open_files() {
            file.sweep_retention();
        }
    }

    /// Run retention on every open file and report failure. Every file
    /// is swept even when an earlier one fails; the first error is
    /// returned, and each failure is logged with its channel so a
    /// second one is not lost. See [`RedexFile::try_sweep_retention`].
    pub fn try_sweep_retention(&self) -> Result<(), RedexError> {
        let mut first: Option<RedexError> = None;
        for file in self.open_files() {
            if let Err(e) = file.try_sweep_retention() {
                tracing::warn!(
                    channel = %file.name().as_str(),
                    error = %e,
                    "redex try_sweep_retention: disk compaction failed; \
                     the file's retention cap is still unapplied"
                );
                first.get_or_insert(e);
            }
        }
        first.map_or(Ok(()), Err)
    }
}

/// The REPL-06 test seam's hook.
#[cfg(test)]
type AfterPublishHook = Box<dyn FnOnce(&Redex, &ChannelName)>;

#[cfg(test)]
thread_local! {
    /// Test seam: run once, on this thread, while a first open holds
    /// its name's gate and is about to build the file.
    static DURING_BUILD: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Test seam (REPL-06): run once, on this thread, at the instant a
    /// first open has published its file.
    static AFTER_PUBLISH: std::cell::RefCell<Option<AfterPublishHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Reject reopen calls whose replication config diverges from the
/// original. Same channel name + a different `Some(ReplicationConfig)`
/// would otherwise silently reuse the live coordinator's config — an
/// operator surprise where `replication_factor=5` reopened as
/// `replication_factor=3` keeps replicating at 5.
///
/// Compares against the live coordinator's config (the canonical
/// source for "what is currently in effect"). The pairs accepted as
/// idempotent reopens are:
///
/// - new `None` and original `None`
/// - new `Some(cfg)` and original `Some(cfg)` where the two are
///   structurally `PartialEq`
///
/// Every other shape is rejected with a typed channel error.
fn ensure_reopen_replication_matches(
    redex: &Redex,
    name: &ChannelName,
    requested: Option<&super::replication_config::ReplicationConfig>,
) -> Result<(), RedexError> {
    let channel_id = ChannelId::from_name(name);
    let wiring = redex.replication.read().clone();
    let existing = wiring
        .as_ref()
        .and_then(|w| w.router.get(&channel_id))
        .map(|h| h.coordinator().config().clone());

    match (existing.as_ref(), requested) {
        (None, None) => Ok(()),
        (Some(orig), Some(new)) if orig == new => Ok(()),
        (None, Some(_)) => Err(RedexError::Channel(format!(
            "reopen of '{}' specified a replication config; the original opened without replication",
            name.as_str(),
        ))),
        (Some(_), None) => Err(RedexError::Channel(format!(
            "reopen of '{}' omitted the replication config; the original opened with replication",
            name.as_str(),
        ))),
        (Some(_), Some(_)) => Err(RedexError::Channel(format!(
            "reopen of '{}' supplied a replication config different from the original",
            name.as_str(),
        ))),
    }
}

impl Default for Redex {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Redex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut dbg = f.debug_struct("Redex");
        dbg.field("files", &self.files.len())
            .field("auth", &self.auth.is_some())
            .field("principal", &self.principal);
        #[cfg(feature = "redex-disk")]
        dbg.field("persistent_dir", &self.persistent_dir);
        dbg.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cn(s: &str) -> ChannelName {
        ChannelName::new(s).unwrap()
    }

    #[test]
    fn test_open_and_get() {
        let r = Redex::new();
        let name = cn("sensors/lidar");
        let f = r.open_file(&name, RedexFileConfig::default()).unwrap();
        f.append(b"x").unwrap();

        let g = r.get_file(&name).unwrap();
        assert_eq!(g.len(), 1);
    }

    #[test]
    fn test_reopen_returns_same_file() {
        let r = Redex::new();
        let name = cn("shared");
        let f = r.open_file(&name, RedexFileConfig::default()).unwrap();
        f.append(b"a").unwrap();
        let f2 = r.open_file(&name, RedexFileConfig::default()).unwrap();
        assert_eq!(f2.len(), 1); // sees existing append
        f2.append(b"b").unwrap();
        assert_eq!(f.len(), 2); // original handle also sees it
    }

    #[test]
    fn test_get_file_missing_returns_none() {
        let r = Redex::new();
        assert!(r.get_file(&cn("missing")).is_none());
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn close_and_unlink_file_removes_persistent_segment_dir() {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let base =
            std::env::temp_dir().join(format!("net-redex-unlink-{}-{}", std::process::id(), n));
        let _ = std::fs::create_dir_all(&base);
        let r = Redex::new().with_persistent_dir(&base);
        let name = cn("dataforts/blob/abc");
        let f = r
            .open_file(&name, RedexFileConfig::default().with_persistent(true))
            .unwrap();
        f.append(b"hello").unwrap();
        let dir = super::super::disk::channel_dir(&base, &name);
        assert!(
            dir.exists(),
            "channel dir must exist after persistent append"
        );

        r.close_and_unlink_file(&name).unwrap();
        assert!(
            !dir.exists(),
            "channel dir must be unlinked after close_and_unlink_file"
        );

        // Idempotent on a second call (file already gone, dir gone).
        r.close_and_unlink_file(&name).unwrap();

        let _ = std::fs::remove_dir_all(&base);
    }

    /// Deleting a file does not first make it durable; closing one does.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_deleted_file_is_not_synced_first() {
        let base = std::env::temp_dir().join(format!(
            "net-redex-nosync-{}-{:x}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let r = Redex::new().with_persistent_dir(&base);
        let open = |name: &ChannelName| {
            let config = RedexFileConfig::default().with_persistent(true);
            let file = r.open_file(name, config).unwrap();
            file.append(&[7; 4096]).unwrap();
            file
        };
        let (deleted, closed) = (cn("gone/deleted"), cn("gone/closed"));
        let file = open(&deleted);
        let before = file.sync_count();
        r.close_and_unlink_file(&deleted).unwrap();
        assert!(file.is_closed());
        assert_eq!(file.sync_count(), before);
        assert!(!super::super::disk::channel_dir(&base, &deleted).exists());

        let file = open(&closed);
        let before = file.sync_count().unwrap();
        r.close_file(&closed).unwrap();
        assert_eq!(file.sync_count(), Some(before + 1));
        let _ = std::fs::remove_dir_all(&base);
    }

    /// BUG_AUDIT_2026_11_14 PERSIST-07: a reopen of a channel whose close
    /// is still in progress waits for the close, instead of building a
    /// second disk segment for the same directory beside the closing one.
    ///
    /// The test stalls the old file's `close()` by holding its state lock,
    /// then reopens from another thread. Before the fix `close_file`
    /// removed the map entry first, so the reopen returned at once with an
    /// independent handle (recovering, and possibly truncating, files the
    /// old handle was still writing).
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_reopen_waits_for_an_in_progress_close() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::sync::Arc;
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let base =
            std::env::temp_dir().join(format!("net-redex-reopen-{}-{}", std::process::id(), n));
        let _ = std::fs::create_dir_all(&base);
        let r = Arc::new(Redex::new().with_persistent_dir(&base));
        let name = cn("persist07/reopen");
        let cfg = || RedexFileConfig::default().with_persistent(true);
        let old = r.open_file(&name, cfg()).unwrap();
        old.append(b"before close").unwrap();

        let stall = old.hold_state_lock_for_test();
        let closer = {
            let (r, name) = (Arc::clone(&r), name.clone());
            std::thread::spawn(move || r.close_file(&name))
        };
        // Wait until the closer is inside `close()`: it takes the map
        // entry first, and `close()` sets `closed` before parking on the
        // held state lock, so a closed `old` proves the entry is held.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !old.is_closed() {
            assert!(
                std::time::Instant::now() < deadline,
                "the closer never entered close()"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let reopened = Arc::new(AtomicBool::new(false));
        let opener = {
            let (r, name, reopened) = (Arc::clone(&r), name.clone(), Arc::clone(&reopened));
            std::thread::spawn(move || {
                let f = r.open_file(&name, cfg());
                reopened.store(true, Ordering::SeqCst);
                f
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(
            !reopened.load(Ordering::SeqCst),
            "a reopen must not complete while the old handle is still closing"
        );

        drop(stall);
        closer.join().unwrap().unwrap();
        let new = opener.join().unwrap().unwrap();
        assert!(old.is_closed());
        assert!(!new.is_closed());
        assert!(
            !new.same_instance_for_test(&old),
            "the reopen built a fresh handle"
        );
        assert_eq!(new.len(), 1, "and it recovered the closed file's append");
        new.close().unwrap();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn close_and_unlink_file_noop_when_unknown_or_heap_only() {
        let r = Redex::new();
        // unknown channel — no error
        r.close_and_unlink_file(&cn("never_opened")).unwrap();
        // heap-only channel — closes file, no unlink branch
        let name = cn("heap_only");
        let _f = r.open_file(&name, RedexFileConfig::default()).unwrap();
        r.close_and_unlink_file(&name).unwrap();
        assert!(r.get_file(&name).is_none());
    }

    #[test]
    fn test_auth_denies_unknown_origin() {
        let guard = Arc::new(AuthGuard::new());
        let r = Redex::with_auth(guard, 0xAAAA_BBBB);
        let name = cn("restricted");
        assert!(matches!(
            r.open_file(&name, RedexFileConfig::default()),
            Err(RedexError::Unauthorized)
        ));
    }

    /// A subscriber's grant must not open that channel's storage.
    ///
    /// `Redex::with_auth` takes a raw `origin_hash` precisely so this
    /// cannot be wired by accident, but the internal
    /// `with_auth_principal` can express it — so pin the outcome. The
    /// subscribe handler writes `Node(node_id)`; a storage gate keyed on
    /// `Origin` must not see it, and a storage gate keyed on `Node`
    /// (which the public constructor makes unreachable) is the
    /// escalation itself.
    #[test]
    fn subscriber_node_grant_does_not_open_storage() {
        let guard = Arc::new(AuthGuard::new());
        let name = cn("tenant-private");
        const NODE_ID: u64 = 0x1234_5678;

        // Exactly what an accepted Subscribe writes.
        guard.allow_channel(AclPrincipal::Node(NODE_ID), &name);

        // The public storage constructor takes an origin hash, so even
        // the identical scalar yields a different principal and misses.
        let r = Redex::with_auth(guard.clone(), NODE_ID);
        assert!(
            matches!(
                r.open_file(&name, RedexFileConfig::default()),
                Err(RedexError::Unauthorized)
            ),
            "a subscribe grant (node id) must not authorize open_file, even \
             when the storage principal carries the same scalar"
        );

        // And the origin-keyed grant that *should* work, does — so the
        // rejection above is about the derivation, not a broken gate.
        guard.allow_channel(AclPrincipal::Origin(NODE_ID), &name);
        let r = Redex::with_auth(guard, NODE_ID);
        assert!(r.open_file(&name, RedexFileConfig::default()).is_ok());
    }

    #[test]
    fn test_auth_allows_authorized_origin() {
        let guard = Arc::new(AuthGuard::new());
        let name = cn("allowed");
        // `allow_channel` populates the exact (control-plane) ACL
        // used by `open_file`, plus the fast-path bloom so packet
        // checks on the same channel also pass.
        guard.allow_channel(AclPrincipal::Origin(0x1234_5678), &name);
        let r = Redex::with_auth(guard, 0x1234_5678);
        assert!(r.open_file(&name, RedexFileConfig::default()).is_ok());
    }

    #[test]
    fn test_auth_fast_path_alone_does_not_authorize_open_file() {
        // Regression: `open_file` used to accept any origin that
        // had the (then-truncated) `channel_hash` in its fast-path
        // bloom. A different channel name whose canonical hash
        // collided with an authorized one would then grant
        // unauthorized storage access. The fix requires the canonical
        // channel name in the exact ACL, so a fast-path-only
        // authorization is insufficient — independent of the hash
        // width on the fast path (now `ChannelHash` / u64).
        let guard = Arc::new(AuthGuard::new());
        let name = cn("sensitive");
        // Authorize the fast path ONLY (no allow_channel).
        guard.authorize(AclPrincipal::Origin(0x1234_5678), name.hash());
        let r = Redex::with_auth(guard, 0x1234_5678);
        assert!(matches!(
            r.open_file(&name, RedexFileConfig::default()),
            Err(RedexError::Unauthorized)
        ));
    }

    #[test]
    fn test_close_file_rejects_append_on_existing_handle() {
        let r = Redex::new();
        let name = cn("closable");
        let f = r.open_file(&name, RedexFileConfig::default()).unwrap();
        f.append(b"x").unwrap();
        r.close_file(&name).unwrap();
        assert!(f.append(b"y").is_err());
    }

    #[test]
    fn test_sweep_retention_runs_on_all_open_files() {
        let r = Redex::new();
        let cfg = RedexFileConfig::default().with_retention_max_events(1);
        let f1 = r.open_file(&cn("f1"), cfg.clone()).unwrap();
        let f2 = r.open_file(&cn("f2"), cfg).unwrap();
        for i in 0..3 {
            f1.append(format!("{}", i).as_bytes()).unwrap();
            f2.append(format!("{}", i).as_bytes()).unwrap();
        }
        r.sweep_retention();
        assert_eq!(f1.len(), 1);
        assert_eq!(f2.len(), 1);
    }

    /// A sweep that is slow on one file (it rewrites the file on disk) does
    /// not hold up opening others.
    #[test]
    fn a_slow_sweep_does_not_hold_up_opens() {
        let r = Arc::new(Redex::new());
        let cfg = RedexFileConfig::default().with_retention_max_events(1);
        let slow = r.open_file(&cn("slow"), cfg).unwrap();
        let held = slow.hold_state_lock_for_test();
        let sweeper = std::thread::spawn({
            let r = r.clone();
            move || r.sweep_retention()
        });
        std::thread::sleep(std::time::Duration::from_millis(100));

        // Enough names to reach every shard of the file map.
        let (opened, all_opened) = std::sync::mpsc::channel();
        let opener = std::thread::spawn({
            let r = r.clone();
            move || {
                for i in 0..2_000 {
                    r.open_file(&cn(&format!("other-{i}")), RedexFileConfig::default())
                        .unwrap();
                }
                let _ = opened.send(());
            }
        });
        let outcome = all_opened.recv_timeout(std::time::Duration::from_secs(20));
        assert!(!sweeper.is_finished(), "precondition: still sweeping");
        drop(held);
        sweeper.join().unwrap();
        opener.join().unwrap();
        outcome.expect("opens waited for the sweep");
    }

    #[test]
    fn test_regression_concurrent_first_open_does_not_double_build() {
        // Regression: `open_file` ran `build_file` outside any lock and
        // resolved with `entry().or_insert(file)`. Two threads calling
        // `open_file(name, ...)` for the same brand-new name could both
        // pass the `files.get()` precheck and both run `build_file`.
        // Under `persistent: true` + `FsyncPolicy::Interval`, each
        // build spawned a tokio interval task and opened independent
        // idx/dat handles; the loser of the `or_insert` was dropped
        // without `close()`, so its `Notify` shutdown never fired and
        // the leaked task plus dup file handles outlived the call for
        // the lifetime of the runtime.
        //
        // The fix takes the name's gate BEFORE running `build_file` so
        // the loser blocks on it and finds the winner's file. We don't need a tokio
        // runtime to exercise the race — `build_count` is incremented
        // unconditionally in `build_file`, so any code path that
        // triggers a double-build shows up here.
        let r = Arc::new(Redex::new());
        let name = cn("contended");

        // 32 threads × 1 trial each — release-mode Windows can resolve
        // a 32-way race in microseconds, plenty of opportunity for the
        // buggy path to run `build_file` more than once.
        let threads: Vec<_> = (0..32)
            .map(|_| {
                let r = Arc::clone(&r);
                let name = name.clone();
                std::thread::spawn(move || {
                    r.open_file(&name, RedexFileConfig::default()).unwrap();
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }

        assert_eq!(
            r.build_count(),
            1,
            "concurrent first-open of the same name double-built — \
             each extra build leaks a fsync interval task and a set \
             of file handles under FsyncPolicy::Interval + persistent"
        );
        // And the public surface still resolves to a single file.
        assert!(r.get_file(&name).is_some());
        assert!(
            r.name_gates.is_empty(),
            "every gate goes with its last user"
        );
    }

    /// A first open builds its file without holding a `files` shard
    /// lock, so the rest of the map stays usable while recovery reads
    /// the file. `open_files` read-locks every shard in turn, so it
    /// finishes during the build only if no shard is held.
    ///
    /// Inverse: build under the shard's vacant entry again and the
    /// other thread's calls time out.
    #[test]
    fn a_first_open_builds_without_holding_the_map() {
        let r = Arc::new(Redex::new());
        r.open_file(&cn("already/open"), RedexFileConfig::default())
            .expect("open");
        let (tx, rx) = std::sync::mpsc::channel();
        {
            let r = Arc::clone(&r);
            DURING_BUILD.with(|h| {
                *h.borrow_mut() = Some(Box::new(move || {
                    let other = std::thread::spawn(move || {
                        let listed = r.open_files().len();
                        let opened = r
                            .open_file(&cn("another/name"), RedexFileConfig::default())
                            .is_ok();
                        let _ =
                            tx.send((listed, opened, r.get_file(&cn("already/open")).is_some()));
                    });
                    let result = rx.recv_timeout(std::time::Duration::from_secs(10));
                    assert_eq!(
                        result.expect("the map was held while the file was built"),
                        (1, true, true)
                    );
                    other.join().expect("the other thread");
                }));
            });
        }
        r.open_file(&cn("being/built"), RedexFileConfig::default())
            .expect("open");
        assert_eq!(r.open_files().len(), 3);
        assert!(r.name_gates.is_empty());
    }

    // ---- Replication integration tests ----

    use super::super::replication_config::ReplicationConfig;
    use crate::adapter::net::{EntityKeypair, MeshNodeConfig};
    use std::net::SocketAddr;

    async fn build_mesh_for_test() -> Arc<crate::adapter::net::MeshNode> {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = MeshNodeConfig::new(addr, [0x42u8; 32]);
        Arc::new(
            crate::adapter::net::MeshNode::new(EntityKeypair::generate(), cfg)
                .await
                .expect("MeshNode::new"),
        )
    }

    /// Two resolvers claiming one channel's candidate tag (a close and an
    /// immediate reopen): the first one's release, graceful or by drop,
    /// leaves the tag to the second; the last release removes it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn candidate_tag_outlives_all_but_the_last_resolver() {
        use super::super::replication_placement::{MeshReplicaPlacement, ReplicaSetResolver};
        let mesh = build_mesh_for_test().await;
        let name = cn("repl/holders");
        let id = *ChannelId::from_name(&name).as_bytes();
        let none = std::collections::BTreeMap::new();
        let old = MeshReplicaPlacement::new(mesh.clone(), name.clone(), 1, false, &none);
        old.ensure_candidate().await;
        assert!(mesh.advertises_replica_candidate(&id));
        // The reopened channel's resolver exists before its first tick.
        let new = MeshReplicaPlacement::new(mesh.clone(), name.clone(), 1, false, &none);

        old.withdraw_candidate().await;
        assert!(
            mesh.advertises_replica_candidate(&id),
            "graceful release kept the tag"
        );

        let newer = MeshReplicaPlacement::new(mesh.clone(), name, 1, false, &none);
        drop(new);
        assert!(
            mesh.advertises_replica_candidate(&id),
            "a dropped resolver kept the tag"
        );

        drop(newer);
        assert!(
            !mesh.advertises_replica_candidate(&id),
            "the last release removed it"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_with_replication_without_enable_returns_error() {
        let r = Redex::new();
        let cfg = RedexFileConfig::default().with_replication(Some(ReplicationConfig::new()));
        let err = r.open_file(&cn("repl/test"), cfg).unwrap_err();
        assert!(matches!(err, RedexError::Channel(_)));
        assert_eq!(r.replication_runtime_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_with_replication_spawns_runtime_and_close_unregisters() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh);
        let name = cn("repl/spawn");
        let cfg = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
        let _file = r.open_file(&name, cfg).expect("open_file with replication");
        assert_eq!(r.replication_runtime_count(), 1);
        r.close_file(&name).unwrap();
        assert_eq!(r.replication_runtime_count(), 0);
    }

    /// REPL-04: each replicated `Redex` installed its router in the mesh's
    /// single slot, so a second manager on the same mesh replaced the
    /// first's (whose channels were then refused inbound), and dropping
    /// either cleared the slot under the survivor. Each manager's router
    /// now sits beside the others and leaves alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replicated_managers_sharing_a_mesh_keep_their_own_routes() {
        use super::super::replication::{SyncNack, SyncNackError};
        use super::super::Inbound;
        let mesh = build_mesh_for_test().await;
        let cfg = || {
            RedexFileConfig::default()
                .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)))
        };
        let nack = |channel_id| Inbound::SyncNack {
            from: 7,
            msg: SyncNack {
                channel_id,
                since_seq: 0,
                error_code: SyncNackError::NotLeader,
                leader_first_retained_seq: 0,
                detail: String::new(),
                request_id: 0,
            },
        };
        let a = Redex::new();
        a.enable_replication(mesh.clone());
        let a_name = cn("repl/manager-a");
        let _a_file = a.open_file(&a_name, cfg()).unwrap();
        let a_id = ChannelId::from_name(&a_name);

        let b = Redex::new();
        b.enable_replication(mesh.clone());
        let b_name = cn("repl/manager-b");
        let _b_file = b.open_file(&b_name, cfg()).unwrap();
        let b_id = ChannelId::from_name(&b_name);

        assert!(
            mesh.test_route_replication(a_id, nack(a_id)).is_ok(),
            "A still routes"
        );
        assert!(
            mesh.test_route_replication(b_id, nack(b_id)).is_ok(),
            "B routes"
        );

        b.disable_replication();
        assert!(
            mesh.test_route_replication(a_id, nack(a_id)).is_ok(),
            "A survives B leaving"
        );
        assert!(mesh.test_route_replication(b_id, nack(b_id)).is_err());
    }

    /// A frame goes to its channel's owner and no further. The router set
    /// used to offer it to each router in turn until one accepted, so a
    /// full inbox on the owning runtime sent the frame to another runtime
    /// opened on the same channel: one channel's stream split across two
    /// runtimes, and its backpressure slipped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_owner_inbox_does_not_spill_to_another_router() {
        use super::super::replication::{SyncNack, SyncNackError};
        use super::super::{Inbound, ReplicationInboundRouter};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Router {
            owned: ChannelId,
            full: bool,
            /// Every frame offered, accepted or not.
            attempts: AtomicUsize,
        }
        impl ReplicationInboundRouter for Router {
            fn try_route(&self, _: ChannelId, inbound: Inbound) -> Result<(), Inbound> {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                if self.full {
                    return Err(inbound);
                }
                Ok(())
            }
            fn owns(&self, channel_id: ChannelId) -> bool {
                channel_id == self.owned
            }
        }

        let mesh = build_mesh_for_test().await;
        let channel = ChannelId::from_name(&cn("repl/shared"));
        let other = ChannelId::from_name(&cn("repl/other"));
        let router = |owned, full| {
            Arc::new(Router {
                owned,
                full,
                attempts: AtomicUsize::new(0),
            })
        };
        let bystander = router(other, false);
        let owner = router(channel, true);
        let second = router(channel, false);
        mesh.add_replication_inbound_router(bystander.clone());
        mesh.add_replication_inbound_router(owner.clone());
        mesh.add_replication_inbound_router(second.clone());

        let nack = Inbound::SyncNack {
            from: 7,
            msg: SyncNack {
                channel_id: channel,
                since_seq: 0,
                error_code: SyncNackError::NotLeader,
                leader_first_retained_seq: 0,
                detail: String::new(),
                request_id: 0,
            },
        };
        assert!(
            mesh.test_route_replication(channel, nack).is_err(),
            "the owner's full inbox is the answer"
        );
        assert_eq!(
            owner.attempts.load(Ordering::SeqCst),
            1,
            "the frame was offered to its channel's owner, once"
        );
        assert_eq!(
            second.attempts.load(Ordering::SeqCst),
            0,
            "the frame did not spill to a second runtime on the channel"
        );
        assert_eq!(bystander.attempts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn enable_replication_is_idempotent() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh.clone());
        let count_after_first = r.replication_runtime_count();
        r.enable_replication(mesh);
        assert_eq!(
            r.replication_runtime_count(),
            count_after_first,
            "second enable_replication must not disturb existing wiring"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalid_replication_config_surfaces_typed_channel_error() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh);
        // factor=0 violates REPLICATION_FACTOR_MIN.
        let cfg = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_factor(0)));
        let err = r.open_file(&cn("repl/bad"), cfg).unwrap_err();
        match err {
            RedexError::Channel(msg) => {
                assert!(msg.contains("replication config invalid"));
            }
            other => panic!("expected Channel error, got {other:?}"),
        }
        assert_eq!(r.replication_runtime_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reopen_replicated_channel_replaces_runtime() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh);
        let name = cn("repl/reopen");
        let cfg1 = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
        let _f1 = r.open_file(&name, cfg1).unwrap();
        assert_eq!(r.replication_runtime_count(), 1);
        // Second open returns the existing file (re-open path) and
        // does NOT spawn a second runtime — the replication slot
        // is only honored on first open per the open_file contract.
        let cfg2 = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
        let _f2 = r.open_file(&name, cfg2).unwrap();
        assert_eq!(
            r.replication_runtime_count(),
            1,
            "reopen must not spawn a second runtime"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reopen_replicated_channel_with_different_config_rejects() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh);
        let name = cn("repl/reopen-mismatch");
        let cfg1 = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
        r.open_file(&name, cfg1).unwrap();
        // Reopen with a different heartbeat — the prior code path
        // silently returned the existing handle. Now a typed error
        // surfaces so operators don't get a coordinator running on
        // a config different from what they asked for.
        let cfg2 = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(45_000)));
        let err = r.open_file(&name, cfg2).unwrap_err();
        match err {
            RedexError::Channel(msg) => assert!(
                msg.contains("different from the original"),
                "expected 'different from the original' message, got: {msg}"
            ),
            other => panic!("expected Channel error, got {other:?}"),
        }
        // Original runtime still alive.
        assert_eq!(r.replication_runtime_count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reopen_replicated_channel_without_replication_rejects() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh);
        let name = cn("repl/reopen-no-repl");
        let cfg1 = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
        r.open_file(&name, cfg1).unwrap();
        // Reopen with replication=None when the original had it
        // would silently re-use the original (a different
        // operator-visible surface). Reject.
        let cfg2 = RedexFileConfig::default();
        let err = r.open_file(&name, cfg2).unwrap_err();
        match err {
            RedexError::Channel(msg) => assert!(
                msg.contains("omitted the replication config"),
                "expected 'omitted the replication config' message, got: {msg}"
            ),
            other => panic!("expected Channel error, got {other:?}"),
        }
    }

    /// REPL-06: a first open published its file and only then registered
    /// its replication runtime. A concurrent identical first open that
    /// found the file in between read the missing registration as "opened
    /// without replication" and refused, though both asked for the same
    /// config. The hook runs that opener's check at the instant the file
    /// becomes visible.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_published_replicated_file_already_has_its_runtime() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh);
        let name = cn("repl/publish-race");
        let cfg = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
        let requested = cfg.replication.clone();
        let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
        {
            let seen = seen.clone();
            AFTER_PUBLISH.with(|h| {
                *h.borrow_mut() = Some(Box::new(move |redex, name| {
                    *seen.borrow_mut() = Some(ensure_reopen_replication_matches(
                        redex,
                        name,
                        requested.as_ref(),
                    ));
                }));
            });
        }
        r.open_file(&name, cfg).expect("first open");
        let concurrent = seen.borrow_mut().take().expect("the hook ran");
        assert!(
            concurrent.is_ok(),
            "an identical concurrent open was refused: {concurrent:?}"
        );
    }

    #[test]
    fn replication_status_snapshot_returns_none_when_not_enabled() {
        let r = Redex::new();
        assert!(r.replication_status_snapshot().is_none());
    }

    /// `enable_gravity_for_greedy` fails when greedy isn't
    /// installed first — surfaces a typed `GreedyNotEnabled`
    /// error rather than panicking or silently no-oping.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn enable_gravity_without_greedy_returns_typed_error() {
        use super::super::super::dataforts::{DataGravityPolicy, DataGravityPolicyError};

        let mesh = build_mesh_for_test().await;
        let r = Arc::new(Redex::new());
        // Note: greedy is NOT enabled before this call.
        let err = r
            .enable_gravity_for_greedy(
                mesh,
                DataGravityPolicy::default(),
                std::time::Duration::from_secs(1),
            )
            .expect_err("must reject without greedy installed");
        assert!(matches!(err, DataGravityPolicyError::GreedyNotEnabled));
    }

    /// Happy path: install greedy, install gravity on top,
    /// disable gravity, disable greedy. Each step is idempotent
    /// and leaves the next-step state consistent.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn enable_disable_gravity_round_trip() {
        use super::super::super::dataforts::{DataGravityPolicy, GreedyConfig};

        let mesh = build_mesh_for_test().await;
        let r = Arc::new(Redex::new());
        r.enable_greedy_dataforts(
            mesh.clone(),
            GreedyConfig::default(),
            Arc::new(crate::adapter::net::behavior::capability::CapabilitySet::default()),
            crate::adapter::net::behavior::placement::IntentRegistry::defaults(),
        )
        .expect("greedy enable");
        let runtime = r.greedy_runtime().expect("runtime");
        assert!(!runtime.gravity_enabled());

        r.enable_gravity_for_greedy(
            mesh.clone(),
            DataGravityPolicy::default(),
            std::time::Duration::from_millis(50),
        )
        .expect("gravity enable");
        assert!(runtime.gravity_enabled());

        // Idempotent re-enable.
        r.enable_gravity_for_greedy(
            mesh.clone(),
            DataGravityPolicy::default(),
            std::time::Duration::from_millis(75),
        )
        .expect("idempotent re-enable");
        assert!(runtime.gravity_enabled());

        // Disable gravity — greedy stays.
        r.disable_gravity_for_greedy();
        assert!(!runtime.gravity_enabled());

        // Disable greedy — wiring drops, Drop uninstalls.
        r.disable_greedy_dataforts();
        assert!(!mesh.has_greedy_observer());
    }

    /// PLMT-03: greedy evicting its last channel of an origin withdraws
    /// only its own claim — an origin another claimant on the mesh still
    /// holds stays advertised.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn greedy_eviction_keeps_an_origin_another_claimant_holds() {
        use super::super::super::dataforts::greedy::MIN_PER_CHANNEL_CAP_BYTES;
        use super::super::super::dataforts::{GreedyConfig, IntentMatchPolicy};
        use crate::adapter::net::behavior::capability::CapabilitySet;
        const SHARED: u64 = 0x0003_0003_0003_0003;
        let mesh = build_mesh_for_test().await;
        let r = Arc::new(Redex::new());
        r.enable_greedy_dataforts(
            mesh.clone(),
            GreedyConfig::default()
                .with_per_channel_cap_bytes(MIN_PER_CHANNEL_CAP_BYTES)
                .with_total_cap_bytes(MIN_PER_CHANNEL_CAP_BYTES)
                .with_bandwidth_budget_fraction(1.0)
                .with_nic_peak_bytes_per_s(Some(u64::MAX / 4))
                .with_intent_match(IntentMatchPolicy::Disabled),
            Arc::new(CapabilitySet::default()),
            crate::adapter::net::behavior::placement::IntentRegistry::defaults(),
        )
        .expect("greedy enable");
        let runtime = r.greedy_runtime().expect("runtime");
        // Another claimant (a replicated channel, say) holds the origin.
        mesh.announce_chain_held(u64::MAX, SHARED, 1)
            .await
            .expect("claim");

        let mut chain = CapabilitySet::default();
        chain
            .tags
            .insert(crate::adapter::net::behavior::tag::Tag::Reserved {
                prefix: "scope:".to_string(),
                body: "any".to_string(),
            });
        let big = vec![0u8; 700 * 1024];
        runtime
            .dispatch_event(&cn("plmt03/shared"), SHARED, &chain, &big)
            .await;
        assert!(runtime.contains(&cn("plmt03/shared")));
        // A second channel pushes the first out of the one-channel cap.
        runtime
            .dispatch_event(&cn("plmt03/other"), 0x0003_0004, &chain, &big)
            .await;
        assert!(
            !runtime.contains(&cn("plmt03/shared")),
            "precondition: evicted"
        );

        let hex = format!("causal:{SHARED:016x}");
        assert!(
            mesh.user_caps_snapshot()
                .tags
                .iter()
                .any(|t| t.to_string().starts_with(&hex)),
            "the other claimant's origin is still advertised"
        );
    }

    /// PLMT-01: dropping an enabled manager without disabling greedy
    /// first releases it and its wiring — the runtime no longer holds the
    /// manager strongly, so there is no ownership cycle.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_a_greedy_enabled_manager_releases_it() {
        use super::super::super::dataforts::GreedyConfig;
        let mesh = build_mesh_for_test().await;
        let r = Arc::new(Redex::new());
        r.enable_greedy_dataforts(
            mesh.clone(),
            GreedyConfig::default(),
            Arc::new(crate::adapter::net::behavior::capability::CapabilitySet::default()),
            crate::adapter::net::behavior::placement::IntentRegistry::defaults(),
        )
        .expect("greedy enable");
        assert!(mesh.has_greedy_observer());
        let weak = Arc::downgrade(&r);
        drop(r);
        assert!(weak.upgrade().is_none(), "the manager was freed");
        assert!(
            !mesh.has_greedy_observer(),
            "its wiring was dropped and uninstalled the observer"
        );
    }

    /// PLMT-07: disabling greedy balances the blob references its cache
    /// recorded on an installed refcount table.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disabling_greedy_balances_its_blob_references() {
        use super::super::super::dataforts::blob::{BlobRef, BlobRefcountTable};
        use super::super::super::dataforts::GreedyConfig;
        let mesh = build_mesh_for_test().await;
        let r = Arc::new(Redex::new());
        r.enable_greedy_dataforts(
            mesh.clone(),
            GreedyConfig::default()
                .with_intent_match(super::super::super::dataforts::IntentMatchPolicy::Disabled),
            Arc::new(crate::adapter::net::behavior::capability::CapabilitySet::default()),
            crate::adapter::net::behavior::placement::IntentRegistry::defaults(),
        )
        .expect("greedy enable");
        let runtime = r.greedy_runtime().expect("runtime");
        runtime.set_local_caps(Arc::new(
            crate::adapter::net::behavior::capability::CapabilitySet::new()
                .add_tag("dataforts.blob.storage")
                .add_tag("dataforts.blob.disk_total_gb=100")
                .add_tag("dataforts.blob.disk_free_gb=50")
                .add_tag("dataforts.greedy.enabled")
                .add_tag("dataforts.greedy.scope=mesh")
                .add_tag("dataforts.greedy.proximity=128"),
        ));
        let table = BlobRefcountTable::new();
        runtime.set_blob_refcount_table(table.clone());

        let payload = b"referenced by a cached chain";
        let hash: [u8; 32] = blake3::hash(payload).into();
        let encoded = BlobRef::small("mesh://test", hash, payload.len() as u64).encode();
        let chain = crate::adapter::net::behavior::capability::CapabilitySet::new()
            .add_tag("dataforts.greedy.scope=mesh")
            .add_tag("dataforts.gravity.scope=mesh");
        runtime
            .dispatch_event(&cn("plmt07/cached"), 0x77, &chain, &encoded)
            .await;
        assert_eq!(
            table.get(&hash).map(|e| e.refcount),
            Some(1),
            "precondition: the cache recorded the reference"
        );

        r.disable_greedy_dataforts();
        drop(runtime);
        assert_eq!(
            table.get(&hash).map(|e| e.refcount),
            Some(0),
            "the discarded cache's reference was balanced"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replication_status_snapshot_includes_open_channels() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh);
        let name_a = cn("repl/status_a");
        let name_b = cn("repl/status_b");
        let cfg = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
        let file_a = r.open_file(&name_a, cfg.clone()).expect("open A");
        r.open_file(&name_b, cfg).expect("open B");

        // Append on A to bump its tail; B stays at 0.
        for i in 0..3 {
            file_a.append(format!("event-{i}").as_bytes()).unwrap();
        }
        // Drive A's coordinator to Replica so its role is observable
        // as non-Idle.
        let coord_a = r.replication_coordinator_for(&name_a).unwrap();
        coord_a
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        coord_a.record_tail_seq(3);

        let snap = r.replication_status_snapshot().expect("snapshot enabled");
        assert_eq!(snap.len(), 2, "both channels in snapshot");
        // Sorted by channel name.
        assert_eq!(snap[0].channel_name, "repl/status_a");
        assert_eq!(snap[1].channel_name, "repl/status_b");
        // A is Replica with tail 3; B is Idle with tail 0.
        assert_eq!(snap[0].role, ReplicaRole::Replica);
        assert_eq!(snap[0].tail_seq, 3);
        assert_eq!(snap[1].role, ReplicaRole::Idle);
        assert_eq!(snap[1].tail_seq, 0);

        r.close_file(&name_a).unwrap();
        r.close_file(&name_b).unwrap();
    }

    #[test]
    fn replication_metrics_snapshot_returns_none_when_not_enabled() {
        let r = Redex::new();
        assert!(r.replication_metrics_snapshot().is_none());
        // prometheus_text is the empty string in this case so the
        // caller can pipe straight into an HTTP body without
        // branching.
        assert_eq!(r.replication_prometheus_text(), "");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drop_redex_uninstalls_router_from_mesh() {
        // Build a mesh, install a Redex with an active replication
        // runtime, drop the Redex, then install a second Redex on
        // the same mesh. The second `enable_replication` must
        // succeed without observing the prior Redex's router —
        // proves the Drop impl cleared the mesh's slot.
        let mesh = build_mesh_for_test().await;
        {
            let r = Redex::new();
            r.enable_replication(mesh.clone());
            let name = cn("repl/drop");
            let cfg = RedexFileConfig::default()
                .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
            r.open_file(&name, cfg).expect("open");
            assert_eq!(r.replication_runtime_count(), 1);
            // `r` goes out of scope here; Drop fires.
        }
        // Give the dropped runtime task a tick to observe its
        // inbox close.
        tokio::task::yield_now().await;

        // A second Redex on the same mesh should install cleanly.
        // If the prior router were still pinned, the second
        // installation would silently leak it (the mesh's slot
        // would have been swapped to the new router without
        // shutting down the first set of runtimes).
        let r2 = Redex::new();
        r2.enable_replication(mesh);
        assert_eq!(
            r2.replication_runtime_count(),
            0,
            "fresh Redex starts with zero runtimes"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replication_metrics_snapshot_includes_open_channel() {
        let mesh = build_mesh_for_test().await;
        let r = Redex::new();
        r.enable_replication(mesh);
        let name = cn("repl/metrics");
        let cfg = RedexFileConfig::default()
            .with_replication(Some(ReplicationConfig::new().with_heartbeat_ms(60_000)));
        let _file = r.open_file(&name, cfg).expect("open");

        let snap = r
            .replication_metrics_snapshot()
            .expect("snapshot when enabled");
        assert_eq!(snap.channels.len(), 1);
        assert_eq!(snap.channels[0].channel, "repl/metrics");
        // Counters all zero on a freshly-opened channel.
        assert_eq!(snap.channels[0].sync_bytes_total, 0);
        assert_eq!(snap.channels[0].leader_changes_total, 0);

        // Prometheus text is non-empty + includes the channel name.
        let text = r.replication_prometheus_text();
        assert!(text.contains("repl/metrics"));

        r.close_file(&name).unwrap();
    }
}
