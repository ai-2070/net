//! Node.js bindings for the CortEX adapter slice — tasks + memories.
//!
//! Feature-gated behind `cortex` in this crate (which turns on the
//! core's `cortex` feature). Exposes:
//!
//! - [`Redex`] — local RedEX manager handle
//! - [`TasksAdapter`] / [`MemoriesAdapter`] — typed adapters with CRUD
//!   plus a synchronous `list*(filter)` snapshot query
//!
//! u64 fields (ids, timestamps, RedEX sequences) cross the napi
//! boundary as `BigInt` to preserve full 64-bit precision.
//!
//! Live watch surface: [`TaskWatchIter`] / [`MemoryWatchIter`] (plus
//! the `*SnapshotAndWatch` flavours) expose `next()` / `close()` so
//! the SDK wrapper can adapt them into a JS `for await` loop.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use futures::stream::BoxStream;
use futures::StreamExt;
use napi::bindgen_prelude::*;
use napi_derive::napi;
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

// =========================================================================
// Error-class prefix contract
// =========================================================================
//
// Stable prefixes the `@net-mesh/core/errors` wrapper inspects to re-throw
// typed `CortexError` / `NetDbError` instances. Keep these strings
// byte-stable — they are part of the SDK's public contract.

pub(crate) const ERR_CORTEX_PREFIX: &str = "cortex:";
pub(crate) const ERR_NETDB_PREFIX: &str = "netdb:";
/// R-29: stable prefix on every RedEX-originated error. JS-side
/// callers should `e.message.startsWith("redex:")` to discriminate
/// (no dedicated `RedexError` JS class — napi-rs only emits plain
/// `Error` and the prefix is the contract). The full shape is
/// `"redex: <context>: <detail>"` where `<context>` is a stable
/// identifier the SDK can pattern-match on (e.g. `"open_file"`,
/// `"replication.factor"`, `"enable_replication"`).
pub(crate) const ERR_REDEX_PREFIX: &str = "redex:";

#[inline]
pub(crate) fn cortex_err(context: &str, detail: impl std::fmt::Display) -> Error {
    Error::from_reason(format!("{} {}: {}", ERR_CORTEX_PREFIX, context, detail))
}

#[inline]
pub(crate) fn netdb_err(context: &str, detail: impl std::fmt::Display) -> Error {
    Error::from_reason(format!("{} {}: {}", ERR_NETDB_PREFIX, context, detail))
}

#[inline]
pub(crate) fn redex_err(context: &str, detail: impl std::fmt::Display) -> Error {
    Error::from_reason(format!("{} {}: {}", ERR_REDEX_PREFIX, context, detail))
}

// =========================================================================
// Shared helpers
// =========================================================================

use crate::common::bigint_u64;

/// A captured CortEX adapter state snapshot, suitable for
/// `openFromSnapshot`. Callers persist both fields together.
#[napi(object)]
pub struct CortexSnapshot {
    /// postcard-serialized materialized state.
    pub state_bytes: Buffer,
    /// Highest RedEX sequence folded into `state_bytes`. `null` if
    /// no event had been folded at snapshot time.
    pub last_seq: Option<BigInt>,
}

fn redex_config_from_persistent(persistent: Option<bool>) -> RedexFileConfig {
    if persistent.unwrap_or(false) {
        RedexFileConfig::default().with_persistent(true)
    } else {
        RedexFileConfig::default()
    }
}

// =========================================================================
// WriteToken — typed handle to a specific write, returned by ingest
// paths and consumed by read-your-writes wait primitives.
// =========================================================================

/// Address of a single write. Get one from the adapter that made the
/// write (`tasks.token(seq)` / `memories.token(seq)`) and pair it with
/// that adapter's `waitForToken(token, deadlineMs)` to make sure the local
/// fold has caught up before reading state. `originHash` is the 64-bit
/// chain identifier, `channelHash` the channel the write went to, and
/// `seq` the per-channel sequence assigned by `RedexFile.append`. There is
/// no public constructor: sequence numbers are per channel, so a token is
/// only meaningful with the channel the adapter stamps on it.
#[napi]
#[derive(Clone, Copy)]
pub struct WriteToken {
    inner: InnerWriteToken,
}

#[napi]
impl WriteToken {
    #[napi(getter)]
    pub fn origin_hash(&self) -> BigInt {
        BigInt::from(self.inner.origin_hash)
    }

    #[napi(getter)]
    pub fn channel_hash(&self) -> BigInt {
        BigInt::from(self.inner.channel_hash)
    }

    #[napi(getter)]
    pub fn seq(&self) -> BigInt {
        BigInt::from(self.inner.seq)
    }

    /// Parse a token from its `<16-hex-origin>:<16-hex-channel>:<seq>`
    /// string form (what `toString()` produces).
    #[napi(factory)]
    pub fn from_string(s: String) -> Result<Self> {
        s.parse::<InnerWriteToken>()
            .map(|inner| Self { inner })
            .map_err(|e| Error::from_reason(format!("WriteToken parse: {}", e)))
    }

    #[napi(js_name = "toString")]
    #[allow(clippy::inherent_to_string, clippy::wrong_self_convention)]
    pub fn to_string(&self) -> String {
        self.inner.to_string()
    }
}

impl WriteToken {
    fn as_inner(&self) -> InnerWriteToken {
        self.inner
    }
}

fn wait_for_token_err(e: InnerWaitForTokenError) -> Error {
    cortex_err("wait_for_token", e)
}

// =========================================================================
// Redex manager
// =========================================================================

/// Local RedEX manager. Holds the set of open files on this node.
///
/// Cheap to share — methods take `&self`.
#[napi]
pub struct Redex {
    inner: Arc<InnerRedex>,
}

/// napi's tokio runtime, for a sync method that may spawn.
///
/// napi runs sync methods on the JS thread, which has no reactor, but
/// several `Redex` calls spawn tokio tasks: `openFile` for a replicated
/// channel or an interval fsync policy, and the replication / greedy /
/// gravity switches. Spawning there panicked ("there is no reactor
/// running") and aborted the Node process. `NetMesh.create` runs on this
/// same runtime, so tasks spawned here sit beside the mesh's own.
fn napi_runtime() -> tokio::runtime::Handle {
    napi::bindgen_prelude::within_runtime_if_available(tokio::runtime::Handle::current)
}

impl Redex {
    /// Internal accessor — sibling Node binding modules (e.g.
    /// `blob` for `MeshBlobAdapter`) need a shared
    /// `Arc<InnerRedex>` to compose against. Not exposed to JS
    /// directly; the consuming napi class wraps it.
    ///
    /// Only `bindings/node/src/blob.rs` (gated on the `dataforts`
    /// feature) calls this today; without that feature the
    /// method has no callers and `-D dead-code` trips in CI.
    /// Suppress at the method level so a future feature-OFF
    /// caller doesn't also need the `#[allow]` annotation.
    #[allow(dead_code)]
    pub(crate) fn inner_arc(&self) -> Arc<InnerRedex> {
        self.inner.clone()
    }
}

#[napi]
impl Redex {
    /// Open a new Redex manager.
    ///
    /// `persistentDir`: if provided, files opened through adapters
    /// with `persistent: true` write to `<persistentDir>/<channel_path>/{idx,dat}`
    /// and replay from those files on reopen. Heap-only when omitted.
    #[napi(constructor)]
    #[allow(clippy::new_without_default)]
    pub fn new(persistent_dir: Option<String>) -> Self {
        let inner = match persistent_dir {
            Some(dir) => InnerRedex::new().with_persistent_dir(dir),
            None => InnerRedex::new(),
        };
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Apply retention to every file this manager currently has open.
    /// See `RedexFile.sweepRetention` for what one sweep does. Every file
    /// is swept even when one fails; the first failure rejects. Declared
    /// `async` because compacting persistent files is disk I/O.
    #[napi]
    pub async fn sweep_retention(&self) -> Result<()> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || inner.try_sweep_retention())
            .await
            .map_err(|e| napi::Error::from_reason(format!("redex: sweep_retention join: {e}")))?
            .map_err(|e| redex_err("sweep_retention", e))
    }

    /// Install cross-node replication wiring rooted at `mesh`. After
    /// this returns, `openFile` calls with
    /// `config.replication = { ... }` spawn per-channel replication
    /// runtimes. Idempotent — repeated calls leave the existing
    /// wiring in place (the second installation would orphan every
    /// per-channel runtime registered under the first).
    ///
    /// Gated on the `net` feature: replication requires a
    /// `NetMesh`, which only ships when `net` is enabled. Build the
    /// Node binding with both `--features cortex` and `--features
    /// net` (or any superset) to expose this method.
    ///
    /// R-42: `index.d.ts` is regenerated by napi with the full
    /// build matrix and therefore emits `enableReplication` even
    /// when the runtime binary was built without `net`. The
    /// `cfg(not(feature = "net"))` stub at the bottom of this
    /// `impl` block returns a typed `redex:` error so consumers
    /// of a non-`net` build see the same error class, just with
    /// a "rebuild with --features net" hint.
    ///
    /// See `CONFIG_REPLICATION.md` for the full operator surface.
    #[cfg(feature = "net")]
    #[napi]
    pub fn enable_replication(&self, mesh: &crate::NetMesh) -> Result<()> {
        let rt = napi_runtime();
        let _enter = rt.enter();
        let arc = mesh.node_arc_clone()?;
        self.inner.enable_replication(arc);
        Ok(())
    }

    /// R-7: when this binding is built without the `net` feature
    /// (cortex-only build), surface a typed `redex:` error
    /// naming the missing feature instead of
    /// `TypeError: redex.enableReplication is not a function`.
    /// Takes `napi::Unknown` so a JS call site with any
    /// arg shape still reaches the typed error.
    #[cfg(not(feature = "net"))]
    #[napi]
    pub fn enable_replication(&self, _mesh: napi::Unknown) -> Result<()> {
        Err(redex_err(
            "enable_replication",
            "binding built without `net` feature; rebuild with --features net",
        ))
    }

    /// Undo `enableReplication`: shut down every channel's replication
    /// (gracefully, withdrawing its chain advertisement) and release this
    /// manager's reference to the mesh, so `NetMesh.shutdown()` can take
    /// sole ownership. Idempotent. Open files stay open as local logs.
    ///
    /// Resolves once every channel's runtime has stopped and dropped its
    /// mesh reference: `await` it before `shutdown()`, which otherwise can
    /// still find those references and refuse.
    #[cfg(feature = "net")]
    #[napi]
    pub async fn disable_replication(&self) {
        self.inner.disable_replication_and_wait().await;
    }

    /// No-op without the `net` feature: replication can't be enabled.
    #[cfg(not(feature = "net"))]
    #[napi]
    pub async fn disable_replication(&self) {}

    /// Count of per-channel replication runtimes currently registered
    /// on this manager. `0` when replication isn't enabled. Useful
    /// for tests + operator observability.
    #[napi]
    pub fn replication_runtime_count(&self) -> u32 {
        // Safe — count is bounded by MAX_TRACKED_CHANNELS (1024)
        // plus reasonable channel counts in practice.
        self.inner.replication_runtime_count() as u32
    }

    /// Render the replication metrics as Prometheus text. Returns
    /// the empty string when replication isn't enabled —
    /// convenient for piping into an HTTP scrape endpoint without
    /// branching.
    ///
    /// Covers the seven per-channel shapes from
    /// `CONFIG_REPLICATION.md`: `*_lag_seconds{role}`,
    /// `*_sync_bytes_total`, `*_leader_changes_total`,
    /// `*_under_capacity_total`, `*_skip_ahead_total`,
    /// `*_election_thrash_total`, `*_witness_withdrawals_total`.
    #[napi]
    pub fn replication_prometheus_text(&self) -> String {
        self.inner.replication_prometheus_text()
    }

    /// Install greedy-LRU dataforts wiring rooted at `mesh`. The
    /// runtime opens per-channel cache files against this Redex
    /// and announces chains via the mesh's `ChainTagSink` impl.
    ///
    /// Idempotent — a second call with greedy already enabled is
    /// a no-op (use `disableGreedyDataforts` to reconfigure).
    ///
    /// Locked Phase-1 defaults from `DATAFORTS_PLAN.md`:
    /// scopes empty (admit any), 200 ms proximity bound,
    /// 100 MiB per channel, 10 GiB total, 0.25 NIC fraction,
    /// `any_of_local_capabilities` intent, `soft_preference`
    /// colocation.
    ///
    /// `intentMatch` values: `'disabled'` / `'any_of_local_capabilities'` / `'strict'`.
    /// `colocationPolicy` values: `'ignore'` / `'soft_preference'` / `'strict_required'`.
    #[cfg(all(feature = "net", feature = "dataforts"))]
    #[napi]
    pub fn enable_greedy_dataforts(
        &self,
        mesh: &crate::NetMesh,
        config: Option<GreedyConfigJs>,
    ) -> Result<()> {
        use net::adapter::net::dataforts::{
            ColocationPolicy, GreedyConfig, IntentMatchPolicy, ScopeLabel,
        };
        let cfg_js = config.unwrap_or_default();
        let mut cfg = GreedyConfig::new();
        if let Some(scopes) = cfg_js.scopes {
            cfg = cfg.with_scopes(scopes.into_iter().map(ScopeLabel::new).collect());
        }
        if let Some(ms) = cfg_js.proximity_max_rtt_ms {
            cfg = cfg.with_proximity_max_rtt(std::time::Duration::from_millis(ms as u64));
        }
        if let Some(b) = cfg_js.per_channel_cap_bytes {
            let bytes = redex_bigint_u64("greedy.per_channel_cap_bytes", b)?;
            cfg = cfg.with_per_channel_cap_bytes(bytes);
        }
        if let Some(b) = cfg_js.total_cap_bytes {
            let bytes = redex_bigint_u64("greedy.total_cap_bytes", b)?;
            cfg = cfg.with_total_cap_bytes(bytes);
        }
        if let Some(f) = cfg_js.bandwidth_budget_fraction {
            cfg = cfg.with_bandwidth_budget_fraction(f as f32);
        }
        if let Some(peak) = cfg_js.nic_peak_bytes_per_s {
            let peak_u64 = redex_bigint_u64("greedy.nic_peak_bytes_per_s", peak)?;
            cfg = cfg.with_nic_peak_bytes_per_s(Some(peak_u64));
        }
        if let Some(cap) = cfg_js.observer_inflight_cap {
            cfg = cfg.with_observer_inflight_cap(cap as usize);
        }
        if let Some(policy) = cfg_js.intent_match {
            let parsed = match policy.as_str() {
                "disabled" => IntentMatchPolicy::Disabled,
                "any_of_local_capabilities" => IntentMatchPolicy::AnyOfLocalCapabilities,
                "strict" => IntentMatchPolicy::Strict,
                other => {
                    return Err(redex_err(
                        "enable_greedy_dataforts",
                        format!("intentMatch {other:?} unknown"),
                    ))
                }
            };
            cfg = cfg.with_intent_match(parsed);
        }
        if let Some(policy) = cfg_js.colocation_policy {
            let parsed = match policy.as_str() {
                "ignore" => ColocationPolicy::Ignore,
                "soft_preference" => ColocationPolicy::SoftPreference,
                "strict_required" => ColocationPolicy::StrictRequired,
                other => {
                    return Err(redex_err(
                        "enable_greedy_dataforts",
                        format!("colocationPolicy {other:?} unknown"),
                    ))
                }
            };
            cfg = cfg.with_colocation_policy(parsed);
        }
        let rt = napi_runtime();
        let _enter = rt.enter();
        let arc = mesh.node_arc_clone()?;
        let local_caps =
            Arc::new(net::adapter::net::behavior::capability::CapabilitySet::default());
        let registry = net::adapter::net::behavior::placement::IntentRegistry::defaults();
        self.inner
            .enable_greedy_dataforts(arc, cfg, local_caps, registry)
            .map_err(|e| redex_err("enable_greedy_dataforts", e))
    }

    /// Stub for builds without the `dataforts` feature.
    /// Surfaces a typed `redex:` error rather than the napi
    /// `TypeError: ...is not a function`.
    #[cfg(not(all(feature = "net", feature = "dataforts")))]
    #[napi]
    pub fn enable_greedy_dataforts(
        &self,
        _mesh: napi::Unknown,
        _config: napi::Unknown,
    ) -> Result<()> {
        Err(redex_err(
            "enable_greedy_dataforts",
            "binding built without `dataforts` feature; rebuild with --features dataforts",
        ))
    }

    /// Uninstall greedy wiring. Idempotent — no-op when not
    /// enabled.
    #[cfg(feature = "dataforts")]
    #[napi]
    pub fn disable_greedy_dataforts(&self) {
        self.inner.disable_greedy_dataforts();
    }

    /// Stub for builds without the `dataforts` feature. No-op so
    /// JS callers don't get a `TypeError: ...is not a function`.
    #[cfg(not(feature = "dataforts"))]
    #[napi]
    pub fn disable_greedy_dataforts(&self) {}

    /// Number of channels currently in the greedy cache. `0` when
    /// greedy isn't enabled.
    #[cfg(feature = "dataforts")]
    #[napi]
    pub fn greedy_cached_channel_count(&self) -> u32 {
        self.inner
            .greedy_runtime()
            .map(|r| r.cached_channel_count() as u32)
            .unwrap_or(0)
    }

    /// Stub for builds without the `dataforts` feature. Reports
    /// `0` so dashboards can treat absence as "greedy not enabled".
    #[cfg(not(feature = "dataforts"))]
    #[napi]
    pub fn greedy_cached_channel_count(&self) -> u32 {
        0
    }

    /// Read path into the greedy cache: the cached copy of
    /// `channelName` (the real channel name), or `null` when it isn't
    /// cached or greedy isn't enabled. A hit counts as a served read
    /// and, under data gravity, as heat — gravity's announcements are
    /// counted in `dataforts_greedy_gravity_heat_emissions_total`.
    #[cfg(feature = "dataforts")]
    #[napi]
    pub fn greedy_cache_for(&self, channel_name: String) -> Result<Option<RedexFile>> {
        let name =
            ChannelName::new(&channel_name).map_err(|e| redex_err("invalid channel name", e))?;
        let rt = napi_runtime();
        let _enter = rt.enter();
        Ok(self.inner.greedy_cache_for(&name).map(|file| RedexFile {
            inner: Arc::new(file),
            cache_view: true,
        }))
    }

    /// `null` without the `dataforts` feature.
    #[cfg(not(feature = "dataforts"))]
    #[napi]
    pub fn greedy_cache_for(&self, _channel_name: String) -> Result<Option<RedexFile>> {
        Ok(None)
    }

    /// Render the greedy metrics as Prometheus text. Empty string
    /// when greedy isn't enabled.
    #[cfg(feature = "dataforts")]
    #[napi]
    pub fn greedy_prometheus_text(&self) -> String {
        self.inner
            .greedy_runtime()
            .map(|r| r.metrics().snapshot().prometheus_text())
            .unwrap_or_default()
    }

    /// Stub for builds without the `dataforts` feature. Returns
    /// an empty string so a scrape integration sees no greedy
    /// metrics.
    #[cfg(not(feature = "dataforts"))]
    #[napi]
    pub fn greedy_prometheus_text(&self) -> String {
        String::new()
    }

    /// Install data-gravity heat-counter emission on the
    /// already-installed greedy runtime. Validates the policy
    /// and spawns a tokio task that fires `gravityTick` on
    /// `tickIntervalMs` cadence. Requires greedy to be enabled
    /// first; throws a typed `redex:` error otherwise.
    ///
    /// Locked Phase-4 defaults from `DATAFORTS_PLAN.md`:
    /// emitThresholdRatio = 2.0, decayHalfLifeSecs = 1800.
    #[cfg(all(feature = "net", feature = "dataforts"))]
    #[napi]
    pub fn enable_gravity_for_greedy(
        &self,
        mesh: &crate::NetMesh,
        config: Option<DataGravityConfigJs>,
    ) -> Result<()> {
        use net::adapter::net::dataforts::DataGravityPolicy;
        let cfg_js = config.unwrap_or_default();
        let mut policy = DataGravityPolicy::new().with_enabled(cfg_js.enabled.unwrap_or(true));
        if let Some(r) = cfg_js.emit_threshold_ratio {
            policy = policy.with_emit_threshold_ratio(r as f32);
        }
        if let Some(secs) = cfg_js.decay_half_life_secs {
            let secs_u64 = bigint_u64(secs)?;
            policy = policy.with_decay_half_life(std::time::Duration::from_secs(secs_u64));
        }
        if let Some(reference) = cfg_js.normalization_reference_rate {
            policy = policy.with_normalization_reference_rate(reference as f32);
        }
        let tick = match cfg_js.tick_interval_ms {
            Some(v) => std::time::Duration::from_millis(bigint_u64(v)?),
            None => std::time::Duration::from_millis(500),
        };
        let rt = napi_runtime();
        let _enter = rt.enter();
        let arc = mesh.node_arc_clone()?;
        self.inner
            .enable_gravity_for_greedy(arc, policy, tick)
            .map_err(|e| redex_err("enable_gravity_for_greedy", e))
    }

    /// Stub for builds without `dataforts`.
    #[cfg(not(all(feature = "net", feature = "dataforts")))]
    #[napi]
    pub fn enable_gravity_for_greedy(
        &self,
        _mesh: napi::Unknown,
        _config: napi::Unknown,
    ) -> Result<()> {
        Err(redex_err(
            "enable_gravity_for_greedy",
            "binding built without `dataforts` feature; rebuild with --features dataforts",
        ))
    }

    /// Uninstall the gravity layer. Greedy stays running.
    /// Idempotent.
    #[cfg(feature = "dataforts")]
    #[napi]
    pub fn disable_gravity_for_greedy(&self) {
        self.inner.disable_gravity_for_greedy();
    }

    /// Stub for builds without the `dataforts` feature.
    #[cfg(not(feature = "dataforts"))]
    #[napi]
    pub fn disable_gravity_for_greedy(&self) {}

    /// Open (or get) a raw RedEX file bound to `channelName`. Returns
    /// a handle for append / tail / read operations without going
    /// through the CortEX adapter layer.
    ///
    /// Re-opening an existing name returns the live handle; the
    /// `config` argument is honored only on first open.
    ///
    /// With `config.persistent = true`, this manager must have been
    /// constructed with a `persistentDir`. Otherwise the call fails
    /// with a `redex:` error.
    #[napi]
    pub fn open_file(
        &self,
        channel_name: String,
        config: Option<RedexFileConfigJs>,
    ) -> Result<RedexFile> {
        let name =
            ChannelName::new(&channel_name).map_err(|e| redex_err("invalid channel name", e))?;
        let cfg = resolve_redex_file_config(config)?;
        let rt = napi_runtime();
        let _enter = rt.enter();
        let file = self
            .inner
            .open_file(&name, cfg)
            .map_err(|e| redex_err("open_file", e))?;
        Ok(RedexFile {
            inner: Arc::new(file),
            cache_view: false,
        })
    }
}

// =========================================================================
// Raw RedEX file — domain-agnostic event log
// =========================================================================

/// Configuration for [`Redex::open_file`]. Mirrors the core
/// `RedexFileConfig` but flattens `FsyncPolicy` into two mutually
/// exclusive optional fields. Leave both unset for the default
/// `Never` policy.
#[napi(object)]
pub struct RedexFileConfigJs {
    /// Disk-backed storage. Requires `Redex` to have been constructed
    /// with `persistentDir`. Default: `false` (heap only).
    pub persistent: Option<bool>,
    /// Fsync after every N appends (`1` fsyncs on every append).
    /// Mutually exclusive with `fsync_interval_ms`. Ignored unless
    /// `persistent: true`. `0` is rejected.
    pub fsync_every_n: Option<BigInt>,
    /// Fsync on a timer (milliseconds). Mutually exclusive with
    /// `fsync_every_n`. Ignored unless `persistent: true`. `0` is
    /// rejected.
    pub fsync_interval_ms: Option<u32>,
    /// Retain at most N events.
    pub retention_max_events: Option<BigInt>,
    /// Retain at most N bytes of payload.
    pub retention_max_bytes: Option<BigInt>,
    /// Drop entries older than this many milliseconds at the next
    /// retention sweep.
    pub retention_max_age_ms: Option<BigInt>,
    /// Let a persistent file grow an eighth past its count or byte cap
    /// before a sweep trims it to the cap, so that a full log is not
    /// rewritten at every sweep. Age stays exact. Defaults to `false`.
    pub retention_slack: Option<bool>,
    /// Opt the channel into cross-node replication. When set, the
    /// owning `Redex` must have called `enableReplication(mesh)`
    /// first — otherwise `openFile` rejects with a typed
    /// `redex:` error. Leave unset (or `null`) for single-node
    /// behavior. See `CONFIG_REPLICATION.md` for field semantics.
    pub replication: Option<ReplicationConfigJs>,
}

/// Opt-in cross-node replication settings for a RedEX channel.
/// Mirrors `ReplicationConfig` from the core. All fields are
/// optional — omitted ones fall back to the core's defaults
/// (`factor=3`, `heartbeat_ms=500`, `placement=Standard`,
/// `on_under_capacity=Withdraw`, `replication_budget_fraction=0.5`).
#[napi(object)]
pub struct ReplicationConfigJs {
    /// Replication factor (replicas including the leader). Range
    /// `[1, 16]`. Defaults to `3` when omitted.
    pub factor: Option<u32>,
    /// Heartbeat cadence between leader → replicas in milliseconds.
    /// Minimum `100`. Defaults to `500` when omitted.
    pub heartbeat_ms: Option<BigInt>,
    /// Placement strategy. One of `"standard"` (default), `"pinned"`,
    /// or `"colocation-strict"`. With `"pinned"` the `pinned_nodes`
    /// field is required and pins the effective replication factor
    /// to the list length.
    pub placement: Option<String>,
    /// Pinned `NodeId` list, required when `placement = "pinned"`.
    /// Ignored otherwise.
    pub pinned_nodes: Option<Vec<BigInt>>,
    /// Pin the leader to a specific `NodeId`. Optional; the
    /// deterministic election picks the lowest-RTT healthy replica
    /// when omitted.
    pub leader_pinned: Option<BigInt>,
    /// Behavior on disk-pressure. `"withdraw"` (default) drops the
    /// replica role; `"evict-oldest"` calls retention sweep and
    /// retries.
    pub on_under_capacity: Option<String>,
    /// What a persistent replica that holds events does when its leader has
    /// trimmed the next ones. `"hold"` (default) keeps its log and gets no
    /// further events; `"reset"` starts again at the first event the leader
    /// still has, and sets the old ones aside on disk.
    pub on_behind_retention: Option<String>,
    /// Bandwidth budget for replication-sync I/O as a fraction of
    /// measured NIC peak. Range `(0.0, 1.0]`. Defaults to `0.5`
    /// when omitted.
    pub replication_budget_fraction: Option<f64>,
    /// Placement hints for `"standard"` / `"colocation-strict"`:
    /// `colocate-with` (soft) or `colocate-with-strict` (required by
    /// `"colocation-strict"`), each a chain's 16-hex origin hash, and
    /// `intent`. Ignored by `"pinned"`.
    pub placement_metadata: Option<std::collections::HashMap<String, String>>,
    /// Heartbeat every 20 intervals instead of every one while every
    /// replica holds the leader's log and nothing changes. A replica
    /// that fails meanwhile is noticed after 20 times the usual
    /// silence, so this is for channels written once or rarely.
    /// Defaults to `false`; blob chunk channels always have it on.
    pub quiet_when_idle: Option<bool>,
    /// The most catch-up data this node sends one peer, in bytes per
    /// second, for all its channels with the same value together. At least
    /// 262144 (one 256 KiB window). Defaults to 125000000 (1 Gbit/s).
    pub peer_sync_bytes_per_s: Option<BigInt>,
}

/// JS-side config for `Redex.enableGravityForGreedy`. Locked
/// Phase-4 defaults — `DATAFORTS_PLAN.md` § Phase 4. All fields
/// optional; omit any to keep the substrate default.
//
// Declaration NOT gated on `dataforts` (unlike its methods): napi-derive
// collects the impl block's method signatures past inner `#[cfg]`s (the
// `lib.rs` test-helpers comment's trap), so a feature-off build's
// `index.d.ts` still names this type in `enableGravityForGreedy`'s
// signature — gating the declaration left the shipped pair referencing a
// type nothing declares (`TS2304` under a consumer's `skipLibCheck: false`).
// The struct is an inert POD compileable everywhere; only its consumers are
// feature-gated — hence the `allow(dead_code)`: in a feature-off build
// nothing constructs it, but its DECLARATION must exist for the shipped
// `index.d.ts` to be self-consistent.
#[allow(dead_code)]
#[napi(object)]
#[derive(Default)]
pub struct DataGravityConfigJs {
    /// Whether the counter + emission cycle is active. Default
    /// `true`; pass `false` to keep the policy carried but
    /// suppress emissions.
    pub enabled: Option<bool>,
    /// Re-emission threshold ratio. Range `[1.01, 10.0]`. Default
    /// `2.0`.
    pub emit_threshold_ratio: Option<f64>,
    /// Decay half-life in seconds. Default `1800` (30 min).
    /// `BigInt` so values match the Python `u64` / Go `uint64`
    /// shape; u32 here would overflow at ~136 years which is
    /// silly but the cross-binding parity matters more.
    pub decay_half_life_secs: Option<BigInt>,
    /// Tick interval for the gravity tick task, in milliseconds.
    /// Default `500`. `BigInt` for parity with Python u64 / Go
    /// uint64; a u32 ms field overflows at ~49 days.
    pub tick_interval_ms: Option<BigInt>,
    /// Wire normalization reference rate. Higher value = wider
    /// dynamic range on the `[0.0, 1.0]` wire encoding for heat
    /// tags. Default `1000.0`.
    pub normalization_reference_rate: Option<f64>,
}

/// JS-side config for `Redex.enableGreedyDataforts`. Locked
/// Phase-1 defaults — `DATAFORTS_PLAN.md` § Phase 1. All fields
/// optional; omit any to keep the substrate default.
//
// Declaration NOT gated on `dataforts` — see `DataGravityConfigJs`'s note.
#[allow(dead_code)]
#[napi(object)]
#[derive(Default)]
pub struct GreedyConfigJs {
    /// Scope filter — chains whose `scope:` tag matches any of
    /// these admit. Empty / omitted admits regardless of scope.
    pub scopes: Option<Vec<String>>,
    /// Maximum acceptable RTT to the chain's home node, in
    /// milliseconds. Default `200`.
    pub proximity_max_rtt_ms: Option<u32>,
    /// Per-channel byte cap on the cache substrate. Default
    /// `100 * 1024 * 1024` (100 MiB). Floor `1 * 1024 * 1024`.
    pub per_channel_cap_bytes: Option<BigInt>,
    /// Total byte cap across every channel. LRU eviction drives
    /// toward this bound. Default `10 * 1024 * 1024 * 1024` (10
    /// GiB).
    pub total_cap_bytes: Option<BigInt>,
    /// I/O budget as a fraction of measured NIC peak.
    /// Range `(0.0, 1.0]`. Default `0.25`.
    pub bandwidth_budget_fraction: Option<f64>,
    /// Override for the NIC peak (bytes/sec) the bandwidth budget
    /// computes against. Default falls back to 1 Gbps. Deployments
    /// on faster NICs should set this explicitly to avoid the
    /// `bandwidth` reason saturating the admit_rejected counter
    /// under normal load.
    pub nic_peak_bytes_per_s: Option<BigInt>,
    /// Maximum in-flight `observe_event` tasks. Default `1024`.
    /// Floor 1. Past this many spawned tasks the observer drops
    /// events with a metric increment rather than blocking the
    /// mesh inbound hot path.
    pub observer_inflight_cap: Option<u32>,
    /// Intent-match policy. One of `"disabled"` /
    /// `"any_of_local_capabilities"` (default) / `"strict"`.
    pub intent_match: Option<String>,
    /// Colocation policy. One of `"ignore"` / `"soft_preference"`
    /// (default) / `"strict_required"`.
    pub colocation_policy: Option<String>,
}

fn resolve_placement_strategy(
    placement: Option<String>,
    pinned_nodes: Option<Vec<BigInt>>,
    leader_pinned: Option<&BigInt>,
) -> Result<InnerPlacementStrategy> {
    match placement.as_deref() {
        None | Some("standard") => Ok(InnerPlacementStrategy::Standard),
        Some("colocation-strict") => Ok(InnerPlacementStrategy::ColocationStrict),
        Some("pinned") => {
            let nodes = pinned_nodes.ok_or_else(|| {
                redex_err(
                    "replication.pinned_nodes",
                    "required when placement = 'pinned'",
                )
            })?;
            // R-27: reject empty pinned_nodes at the binding
            // layer for a clearer error than the core
            // validator's PinnedSetEmpty.
            if nodes.is_empty() {
                return Err(redex_err(
                    "replication.pinned_nodes",
                    "must be non-empty when placement = 'pinned'",
                ));
            }
            let mut out = Vec::with_capacity(nodes.len());
            for (i, n) in nodes.into_iter().enumerate() {
                out.push(redex_bigint_u64(
                    &format!("replication.pinned_nodes[{i}]"),
                    n,
                )?);
            }
            // R-28: cross-check leader_pinned membership at
            // the binding layer for a clearer error than the
            // core's LeaderPinnedNotInPinnedSet.
            if let Some(lp_big) = leader_pinned {
                let lp = redex_bigint_u64("replication.leader_pinned", lp_big.clone())?;
                if !out.contains(&lp) {
                    return Err(redex_err(
                        "replication.leader_pinned",
                        format!("{lp} is not in replication.pinned_nodes"),
                    ));
                }
            }
            Ok(InnerPlacementStrategy::Pinned(out))
        }
        Some(other) => Err(redex_err(
            "replication.placement",
            format!(
                "unknown strategy {other:?}; expected 'standard', 'pinned', or 'colocation-strict'"
            ),
        )),
    }
}

fn resolve_under_capacity(s: Option<String>) -> Result<InnerUnderCapacity> {
    match s.as_deref() {
        None | Some("withdraw") => Ok(InnerUnderCapacity::Withdraw),
        Some("evict-oldest") => Ok(InnerUnderCapacity::EvictOldest),
        Some(other) => Err(redex_err(
            "replication.on_under_capacity",
            format!("unknown policy {other:?}; expected 'withdraw' or 'evict-oldest'"),
        )),
    }
}

fn resolve_behind_retention(s: Option<String>) -> Result<InnerBehindRetention> {
    match s.as_deref() {
        None | Some("hold") => Ok(InnerBehindRetention::Hold),
        Some("reset") => Ok(InnerBehindRetention::Reset),
        Some(other) => Err(redex_err(
            "replication.on_behind_retention",
            format!("unknown policy {other:?}; expected 'hold' or 'reset'"),
        )),
    }
}

fn resolve_replication_config(cfg: ReplicationConfigJs) -> Result<InnerReplicationConfig> {
    let mut out = InnerReplicationConfig::new();
    if let Some(f) = cfg.factor {
        // `factor` rides as `u32` (BigInt would be overkill for a
        // u8 range). Reject anything that doesn't fit in u8 here
        // rather than silently truncating.
        if f > u8::MAX as u32 {
            return Err(redex_err(
                "replication.factor",
                format!("must fit in u8 (got {f})"),
            ));
        }
        out = out.with_factor(f as u8);
    }
    if let Some(hb) = cfg.heartbeat_ms {
        out = out.with_heartbeat_ms(redex_bigint_u64("replication.heartbeat_ms", hb)?);
    }
    out = out.with_placement(resolve_placement_strategy(
        cfg.placement,
        cfg.pinned_nodes,
        cfg.leader_pinned.as_ref(),
    )?);
    if let Some(leader) = cfg.leader_pinned {
        out = out.with_leader_pinned(Some(redex_bigint_u64("replication.leader_pinned", leader)?));
    }
    out = out.with_on_under_capacity(resolve_under_capacity(cfg.on_under_capacity)?);
    out = out.with_on_behind_retention(resolve_behind_retention(cfg.on_behind_retention)?);
    if let Some(fraction) = cfg.replication_budget_fraction {
        out = out.with_replication_budget_fraction(fraction as f32);
    }
    for (key, value) in cfg.placement_metadata.unwrap_or_default() {
        out = out.with_placement_metadata(key, value);
    }
    if let Some(quiet) = cfg.quiet_when_idle {
        out = out.with_quiet_when_idle(quiet);
    }
    if let Some(rate) = cfg.peer_sync_bytes_per_s {
        let rate = redex_bigint_u64("replication.peer_sync_bytes_per_s", rate)?;
        out = out.with_peer_sync_bytes_per_s(rate);
    }
    // Validate fail-fast so a malformed config can't reach
    // `open_file`. The core revalidates there too, but the
    // binding-side error gives a cleaner stack trace.
    out.validate()
        .map_err(|e| redex_err("replication config invalid", e))?;
    Ok(out)
}

/// Validate a `BigInt` config field while preserving the `redex:`
/// error-message prefix so the SDK can classify it as `RedexError`.
/// The shared `common::bigint_u64` emits prefix-less errors; rethrow
/// with the RedEX prefix tacked on.
fn redex_bigint_u64(field: &str, b: BigInt) -> Result<u64> {
    bigint_u64(b).map_err(|e| redex_err(&format!("config.{}", field), e.reason.clone()))
}

fn resolve_redex_file_config(cfg: Option<RedexFileConfigJs>) -> Result<RedexFileConfig> {
    let Some(c) = cfg else {
        return Ok(RedexFileConfig::default());
    };
    let mut out = RedexFileConfig::default();
    if let Some(p) = c.persistent {
        out.persistent = p;
    }
    match (c.fsync_every_n, c.fsync_interval_ms) {
        (Some(_), Some(_)) => {
            return Err(redex_err(
                "config",
                "fsync_every_n and fsync_interval_ms are mutually exclusive",
            ));
        }
        (Some(n), None) => {
            let n = redex_bigint_u64("fsync_every_n", n)?;
            if n == 0 {
                return Err(redex_err("config", "fsync_every_n must be > 0"));
            }
            out.fsync_policy = InnerFsyncPolicy::EveryN(n);
        }
        (None, Some(ms)) => {
            if ms == 0 {
                return Err(redex_err("config", "fsync_interval_ms must be > 0"));
            }
            out.fsync_policy =
                InnerFsyncPolicy::Interval(std::time::Duration::from_millis(ms as u64));
        }
        (None, None) => {}
    }
    if let Some(n) = c.retention_max_events {
        out.retention_max_events = Some(redex_bigint_u64("retention_max_events", n)?);
    }
    if let Some(b) = c.retention_max_bytes {
        out.retention_max_bytes = Some(redex_bigint_u64("retention_max_bytes", b)?);
    }
    if let Some(ms) = c.retention_max_age_ms {
        let ms = redex_bigint_u64("retention_max_age_ms", ms)?;
        out.retention_max_age_ns = Some(ms.saturating_mul(1_000_000));
    }
    out.retention_slack = c.retention_slack.unwrap_or(false);
    if let Some(rep) = c.replication {
        out.replication = Some(resolve_replication_config(rep)?);
    }
    Ok(out)
}

/// A materialized RedEX event: `seq` + `payload`.
#[napi(object)]
pub struct RedexEventJs {
    pub seq: BigInt,
    pub payload: Buffer,
    /// Low-28-bit xxh3 truncation of the payload, stamped at append
    /// time. Use to detect storage corruption.
    pub checksum: u32,
    /// True if the 8-byte payload was stored inline in the entry
    /// record rather than in the payload segment.
    pub is_inline: bool,
}

impl From<InnerRedexEvent> for RedexEventJs {
    fn from(ev: InnerRedexEvent) -> Self {
        RedexEventJs {
            seq: BigInt::from(ev.entry.seq),
            payload: Buffer::from(ev.payload.as_ref()),
            checksum: ev.entry.checksum(),
            is_inline: ev.entry.is_inline(),
        }
    }
}

/// Raw RedEX file handle. Append / tail / read without the CortEX
/// adapter layer. Cheap to clone (internal `Arc`).
#[napi]
pub struct RedexFile {
    inner: Arc<InnerRedexFile>,
    /// From `Redex.greedyCacheFor`: the greedy runtime owns the file, so
    /// `close` must not close it (that would stop the cache admitting).
    cache_view: bool,
}

#[napi]
impl RedexFile {
    /// Append one payload. Returns the assigned sequence number.
    #[napi]
    pub fn append(&self, payload: Buffer) -> Result<BigInt> {
        let seq = self
            .inner
            .append(payload.as_ref())
            .map_err(|e| redex_err("append", e))?;
        Ok(BigInt::from(seq))
    }

    /// Append a batch of payloads atomically. Returns the sequence
    /// number of the FIRST appended event, or `null` if `payloads`
    /// was empty (no events appended). Callers deduce subsequent
    /// seqs as `first + 0, first + 1, ...`.
    ///
    /// The underlying `RedexFile::append_batch`
    /// returns `Result<Option<u64>>` so callers can distinguish
    /// "wrote zero" from "wrote one with seq N". The TypeScript
    /// signature mirrors that — `BigInt | null`.
    #[napi]
    pub fn append_batch(&self, payloads: Vec<Buffer>) -> Result<Option<BigInt>> {
        let bytes: Vec<Bytes> = payloads
            .into_iter()
            .map(|b| Bytes::copy_from_slice(b.as_ref()))
            .collect();
        let seq = self
            .inner
            .append_batch(&bytes)
            .map_err(|e| redex_err("append_batch", e))?;
        Ok(seq.map(BigInt::from))
    }

    /// Read the half-open range `[start, end)` from the in-memory
    /// index. Returns only entries still retained — any seq in the
    /// range that has been evicted is silently skipped.
    #[napi]
    pub fn read_range(&self, start: BigInt, end: BigInt) -> Result<Vec<RedexEventJs>> {
        let s = redex_bigint_u64("start", start)?;
        let e = redex_bigint_u64("end", end)?;
        Ok(self
            .inner
            .read_range(s, e)
            .into_iter()
            .map(RedexEventJs::from)
            .collect())
    }

    /// Number of retained events (post-retention eviction). Returned
    /// as `BigInt` so event counts above `u32::MAX` (~4.3 B) don't
    /// silently truncate.
    #[napi]
    pub fn len(&self) -> BigInt {
        BigInt::from(self.inner.len() as u64)
    }

    /// Open a live tail over this file. The iterator yields every
    /// event with `seq >= fromSeq` (default `0`), atomically
    /// backfilling the existing retained range and then streaming
    /// subsequent appends. Terminate early with `.close()` or by
    /// breaking out of `for await` — breaking triggers `return()`,
    /// which the SDK wrapper routes to `close()`.
    ///
    /// Declared `async` so the underlying `UnboundedReceiverStream`
    /// lives inside the napi tokio runtime.
    #[napi]
    pub async fn tail(&self, from_seq: Option<BigInt>) -> Result<RedexTailIter> {
        let from = match from_seq {
            Some(s) => redex_bigint_u64("from_seq", s)?,
            None => 0,
        };
        let stream = self.inner.tail(from);
        use futures::StreamExt;
        let boxed: BoxStream<'static, std::result::Result<InnerRedexEvent, InnerRedexError>> =
            stream.boxed();
        Ok(RedexTailIter {
            inner: Arc::new(RedexTailIterInner {
                stream: TokioMutex::new(Some(boxed)),
                shutdown: Notify::new(),
                is_shutdown: AtomicBool::new(false),
            }),
        })
    }

    /// Explicit fsync. Always fsyncs regardless of configured
    /// `fsyncPolicy`. No-op on heap-only files.
    ///
    /// Declared `async` so the disk flush runs on a napi worker
    /// thread rather than the JavaScript event-loop thread —
    /// without this, a `persistent: true` channel's fsync stalls
    /// every other JS callback until the kernel completes the
    /// write.
    #[napi]
    pub async fn sync(&self) -> Result<()> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || inner.sync())
            .await
            .map_err(|e| napi::Error::from_reason(format!("redex: sync join: {e}")))?
            .map_err(|e| redex_err("sync", e))
    }

    /// Apply this file's retention caps now: evict the events past the
    /// configured count, byte and age limits and, for a persistent file,
    /// compact its on-disk segments in the same step. A file with no cap
    /// configured is left untouched.
    ///
    /// Retention does not run on append, so a cap is not enforced until
    /// a sweep runs. That holds for a replicated channel too, which is
    /// swept only under disk pressure with the evict-oldest policy.
    /// Declared `async` because compacting a persistent file is disk I/O.
    ///
    /// Rejects with a `redex:` error when a persistent file's on-disk
    /// compaction fails; nothing is evicted in that case, so the cap is
    /// still unapplied.
    #[napi]
    pub async fn sweep_retention(&self) -> Result<()> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || inner.try_sweep_retention())
            .await
            .map_err(|e| napi::Error::from_reason(format!("redex: sweep_retention join: {e}")))?
            .map_err(|e| redex_err("sweep_retention", e))
    }

    /// Close the file. Outstanding tail iterators resolve with a
    /// `redex:` error on their next `.next()` call.
    ///
    /// Declared `async` for the same reason as `sync` — close
    /// flushes pending writes on persistent files.
    ///
    /// A no-op on a file from `Redex.greedyCacheFor`: the cached file
    /// belongs to the greedy runtime and stays open.
    #[napi]
    pub async fn close(&self) -> Result<()> {
        if self.cache_view {
            return Ok(());
        }
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || inner.close())
            .await
            .map_err(|e| napi::Error::from_reason(format!("redex: close join: {e}")))?
            .map_err(|e| redex_err("close", e))
    }
}

struct RedexTailIterInner {
    stream: TokioMutex<
        Option<BoxStream<'static, std::result::Result<InnerRedexEvent, InnerRedexError>>>,
    >,
    shutdown: Notify,
    is_shutdown: AtomicBool,
}

/// Async iterator over a live `RedexFile::tail`.
#[napi]
pub struct RedexTailIter {
    inner: Arc<RedexTailIterInner>,
}

#[napi]
impl RedexTailIter {
    /// Wait for the next event. Returns `null` when the iterator has
    /// been closed or the underlying file was closed. Throws a
    /// `redex:` error if the backing stream yielded an error item.
    #[napi]
    pub async fn next(&self) -> Result<Option<RedexEventJs>> {
        if self.inner.is_shutdown.load(Ordering::Acquire) {
            return Ok(None);
        }
        let mut guard = self.inner.stream.lock().await;
        let stream = match guard.as_mut() {
            Some(s) => s,
            None => return Ok(None),
        };

        let shutdown_fut = self.inner.shutdown.notified();
        tokio::pin!(shutdown_fut);
        shutdown_fut.as_mut().enable();

        if self.inner.is_shutdown.load(Ordering::Acquire) {
            *guard = None;
            return Ok(None);
        }

        let out = tokio::select! {
            biased;
            _ = shutdown_fut => {
                *guard = None;
                Ok(None)
            }
            msg = stream.next() => match msg {
                Some(Ok(event)) => Ok(Some(RedexEventJs::from(event))),
                Some(Err(e)) => {
                    // The tail stream surfaces RedexError::Closed when
                    // the owning file is closed; map that to a normal
                    // stream-end so for-await loops terminate cleanly.
                    *guard = None;
                    if matches!(e, InnerRedexError::Closed) {
                        Ok(None)
                    } else {
                        Err(redex_err("tail", e))
                    }
                }
                None => {
                    *guard = None;
                    Ok(None)
                }
            }
        };
        // A `close()` that raced this read could not take the lock to
        // drop the stream; do it here, or a retained iterator keeps it.
        if self.inner.is_shutdown.load(Ordering::Acquire) {
            *guard = None;
        }
        out
    }

    /// Terminate the iterator. Idempotent.
    #[napi]
    pub fn close(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        self.inner.shutdown.notify_waiters();
        release_idle_stream(&self.inner.stream);
    }
}

// =========================================================================
// Tasks
// =========================================================================

/// Task lifecycle status.
#[napi(string_enum)]
#[derive(Clone)]
pub enum TaskStatus {
    Pending,
    Completed,
}

impl From<InnerTaskStatus> for TaskStatus {
    fn from(s: InnerTaskStatus) -> Self {
        match s {
            InnerTaskStatus::Pending => TaskStatus::Pending,
            InnerTaskStatus::Completed => TaskStatus::Completed,
        }
    }
}

impl From<TaskStatus> for InnerTaskStatus {
    fn from(s: TaskStatus) -> Self {
        match s {
            TaskStatus::Pending => InnerTaskStatus::Pending,
            TaskStatus::Completed => InnerTaskStatus::Completed,
        }
    }
}

/// Ordering for task queries.
#[napi(string_enum)]
pub enum TasksOrderBy {
    IdAsc,
    IdDesc,
    CreatedAsc,
    CreatedDesc,
    UpdatedAsc,
    UpdatedDesc,
}

impl From<TasksOrderBy> for InnerTasksOrderBy {
    fn from(o: TasksOrderBy) -> Self {
        match o {
            TasksOrderBy::IdAsc => InnerTasksOrderBy::IdAsc,
            TasksOrderBy::IdDesc => InnerTasksOrderBy::IdDesc,
            TasksOrderBy::CreatedAsc => InnerTasksOrderBy::CreatedAsc,
            TasksOrderBy::CreatedDesc => InnerTasksOrderBy::CreatedDesc,
            TasksOrderBy::UpdatedAsc => InnerTasksOrderBy::UpdatedAsc,
            TasksOrderBy::UpdatedDesc => InnerTasksOrderBy::UpdatedDesc,
        }
    }
}

/// A materialized task record.
#[napi(object)]
#[derive(Clone)]
pub struct Task {
    pub id: BigInt,
    pub title: String,
    pub status: TaskStatus,
    pub created_ns: BigInt,
    pub updated_ns: BigInt,
}

impl From<InnerTask> for Task {
    fn from(t: InnerTask) -> Self {
        Task {
            id: BigInt::from(t.id),
            title: t.title,
            status: t.status.into(),
            created_ns: BigInt::from(t.created_ns),
            updated_ns: BigInt::from(t.updated_ns),
        }
    }
}

/// Filter for [`TasksAdapter::list_tasks`] and
/// [`TasksAdapter::watch_tasks`].
#[napi(object)]
pub struct TaskFilter {
    pub status: Option<TaskStatus>,
    pub title_contains: Option<String>,
    pub created_after_ns: Option<BigInt>,
    pub created_before_ns: Option<BigInt>,
    pub updated_after_ns: Option<BigInt>,
    pub updated_before_ns: Option<BigInt>,
    pub order_by: Option<TasksOrderBy>,
    pub limit: Option<u32>,
}

// =========================================================================
// Task watch iterator (napi)
// =========================================================================

struct TaskWatchIterInner {
    stream: TokioMutex<Option<BoxStream<'static, Vec<InnerTask>>>>,
    shutdown: Notify,
    /// Set by `close()` before notifying. `next()` pre-checks this
    /// flag so a close that races ahead of `next()` is still observed
    /// (raw `Notify::notify_waiters` only wakes currently-registered
    /// waiters).
    is_shutdown: AtomicBool,
}

/// Async iterator over a live task filter.
///
/// Rust returns `null` from [`Self::next`] when the underlying
/// watcher ends; JS should treat that as `done: true`. Paired with
/// the JS helper in the test suite below, this cleanly wraps into a
/// `for await (const tasks of ...)` loop.
#[napi]
pub struct TaskWatchIter {
    inner: Arc<TaskWatchIterInner>,
}

#[napi]
impl TaskWatchIter {
    /// Wait for the next filter result. Returns `null` when the
    /// iterator has been closed or the underlying stream has ended.
    #[napi]
    pub async fn next(&self) -> Option<Vec<Task>> {
        task_watch_next(&self.inner).await
    }

    /// Terminate the iterator early. Any pending `next()` call
    /// resolves to `null`. Subsequent `next()` calls also return
    /// `null`. Idempotent.
    #[napi]
    pub fn close(&self) {
        task_watch_close(&self.inner);
    }
}

/// Typed tasks adapter handle.
#[napi]
pub struct TasksAdapter {
    inner: Arc<InnerTasksAdapter>,
}

impl Clone for TasksAdapter {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

#[napi]
impl TasksAdapter {
    /// Open the tasks adapter against a Redex manager.
    ///
    /// `persistent` — when `true`, the file writes to disk under the
    /// Redex's configured persistent directory and replays from disk
    /// on reopen. Requires the Redex to have been constructed with
    /// `persistentDir`; otherwise `open()` errors.
    ///
    /// Declared `async` so napi-rs runs it with its tokio runtime
    /// active — the underlying `CortexAdapter::open` spawns the
    /// fold task via `tokio::spawn` and needs a live reactor.
    #[napi(factory)]
    pub async fn open(
        redex: &Redex,
        origin_hash: BigInt,
        persistent: Option<bool>,
    ) -> Result<Self> {
        let cfg = redex_config_from_persistent(persistent);
        let origin = bigint_u64(origin_hash)?;
        let inner = InnerTasksAdapter::open_with_config(&redex.inner, origin, cfg)
            .await
            .map_err(|e| cortex_err("TasksAdapter open failed", e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Open from a snapshot captured via [`Self::snapshot`]. Skips
    /// replay of events `[0, lastSeq]` on the underlying file.
    #[napi(factory)]
    pub async fn open_from_snapshot(
        redex: &Redex,
        origin_hash: BigInt,
        #[napi(ts_arg_type = "Buffer")] state_bytes: crate::common::JsBytes,
        last_seq: Option<BigInt>,
        persistent: Option<bool>,
    ) -> Result<Self> {
        let cfg = redex_config_from_persistent(persistent);
        let origin = bigint_u64(origin_hash)?;
        let last = last_seq.map(bigint_u64).transpose()?;
        let inner = InnerTasksAdapter::open_from_snapshot_with_config(
            &redex.inner,
            origin,
            cfg,
            state_bytes.as_ref(),
            last,
        )
        .await
        .map_err(|e| cortex_err("TasksAdapter open_from_snapshot failed", e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Capture a state snapshot. Persist both fields together; restore
    /// via [`Self::open_from_snapshot`].
    #[napi]
    pub fn snapshot(&self) -> Result<CortexSnapshot> {
        let (bytes, last_seq) = self
            .inner
            .snapshot()
            .map_err(|e| cortex_err("snapshot failed", e))?;
        Ok(CortexSnapshot {
            state_bytes: Buffer::from(bytes),
            last_seq: last_seq.map(BigInt::from),
        })
    }

    /// Create a new task. Returns the RedEX sequence of the append.
    #[napi]
    pub fn create(&self, id: BigInt, title: String, now_ns: BigInt) -> Result<BigInt> {
        self.inner
            .create(bigint_u64(id)?, title, bigint_u64(now_ns)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("create failed", e))
    }

    /// Rename an existing task. No-op at fold time if `id` is unknown.
    #[napi]
    pub fn rename(&self, id: BigInt, new_title: String, now_ns: BigInt) -> Result<BigInt> {
        self.inner
            .rename(bigint_u64(id)?, new_title, bigint_u64(now_ns)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("rename failed", e))
    }

    /// Mark a task completed. No-op at fold time if `id` is unknown.
    #[napi]
    pub fn complete(&self, id: BigInt, now_ns: BigInt) -> Result<BigInt> {
        self.inner
            .complete(bigint_u64(id)?, bigint_u64(now_ns)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("complete failed", e))
    }

    /// Delete a task.
    #[napi]
    pub fn delete(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .delete(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("delete failed", e))
    }

    /// Block until every event up through `seq` has been folded into
    /// state. Use as a read-after-write barrier. Throws if the fold
    /// task stopped before reaching `seq` (close, Stop-policy halt,
    /// retention-evicted tail lag).
    #[napi]
    pub async fn wait_for_seq(&self, seq: BigInt) -> Result<()> {
        self.inner
            .wait_for_seq(bigint_u64(seq)?)
            .await
            .map_err(|folded| {
                cortex_err(
                    "wait_for_seq",
                    format!("fold task stopped; folded_through={folded:?}"),
                )
            })
    }

    /// Hash of this adapter's channel: the `channelHash` of every token
    /// it issues. A token for another channel is refused.
    #[napi]
    pub fn channel_hash(&self) -> BigInt {
        BigInt::from(self.inner.channel_hash())
    }

    /// The token naming the write that returned `seq` on this adapter:
    /// its origin, its channel and `seq`. Pass it to `waitForToken`.
    #[napi]
    pub fn token(&self, seq: BigInt) -> Result<WriteToken> {
        Ok(WriteToken {
            inner: self.inner.token(bigint_u64(seq)?),
        })
    }

    /// Read-your-writes wait. Blocks until this adapter's fold has
    /// applied through `token.seq`, or `deadlineMs` elapses. Rejects
    /// a wrong-origin token, a token for another channel, or a saturated
    /// wait queue (default cap 1024) immediately. Every failure surfaces
    /// as a `cortex:` prefixed napi `Error`.
    #[napi]
    pub async fn wait_for_token(&self, token: &WriteToken, deadline_ms: u32) -> Result<()> {
        let inner_token = token.as_inner();
        self.inner
            .wait_for_token(
                inner_token,
                std::time::Duration::from_millis(deadline_ms as u64),
            )
            .await
            .map_err(wait_for_token_err)
    }

    /// Close the adapter. Idempotent.
    #[napi]
    pub fn close(&self) -> Result<()> {
        self.inner
            .close()
            .map_err(|e| cortex_err("close failed", e))
    }

    /// True if the fold task is currently running.
    #[napi]
    pub fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    /// Snapshot query over current state. Clones out matching tasks
    /// as a Vec. Pass `null` / `undefined` for no filter (returns all).
    #[napi]
    pub fn list_tasks(&self, filter: Option<TaskFilter>) -> Result<Vec<Task>> {
        let state_handle = self.inner.state();
        let state = state_handle.read();
        let mut q = state.query();
        if let Some(f) = filter {
            if let Some(s) = f.status {
                q = q.where_status(s.into());
            }
            if let Some(s) = f.title_contains {
                q = q.title_contains(s);
            }
            if let Some(ns) = f.created_after_ns {
                q = q.created_after(bigint_u64(ns)?);
            }
            if let Some(ns) = f.created_before_ns {
                q = q.created_before(bigint_u64(ns)?);
            }
            if let Some(ns) = f.updated_after_ns {
                q = q.updated_after(bigint_u64(ns)?);
            }
            if let Some(ns) = f.updated_before_ns {
                q = q.updated_before(bigint_u64(ns)?);
            }
            if let Some(o) = f.order_by {
                q = q.order_by(o.into());
            }
            if let Some(l) = f.limit {
                q = q.limit(l as usize);
            }
        }
        Ok(q.collect().into_iter().map(Task::from).collect())
    }

    /// Total task count in current state (ignores any filter).
    #[napi]
    pub fn count(&self) -> u32 {
        self.inner.state().read().len() as u32
    }

    /// Open a reactive watcher over the filter. Returns an iterator
    /// whose `.next()` yields the current filter result on first
    /// call, then yields again whenever a fold tick produces a
    /// different filter result (deduplicated).
    ///
    /// Declared `async` so the underlying watcher's `tokio::spawn`
    /// fold-forwarding task runs inside napi's tokio runtime.
    #[napi]
    pub async fn watch_tasks(&self, filter: Option<TaskFilter>) -> Result<TaskWatchIter> {
        let w = task_watcher_with_filter(&self.inner, filter)?;
        let stream: BoxStream<'static, Vec<InnerTask>> = w.stream().boxed();
        Ok(TaskWatchIter {
            inner: Arc::new(TaskWatchIterInner {
                stream: TokioMutex::new(Some(stream)),
                shutdown: Notify::new(),
                is_shutdown: AtomicBool::new(false),
            }),
        })
    }

    /// Atomic "paint what's here now, then react to changes" primitive.
    /// Computes the current filter result AND hands back an iterator
    /// over subsequent deltas in one call so the caller can't race a
    /// mutation that lands between a separate `listTasks` and
    /// `watchTasks`. The iterator drops only leading emissions equal
    /// to the returned snapshot; if a change lands during construction,
    /// the watcher's first emission is forwarded through instead of
    /// being silently dropped.
    ///
    /// Declared `async` for the same tokio-runtime reason as
    /// [`Self::watch_tasks`].
    #[napi]
    pub async fn snapshot_and_watch_tasks(
        &self,
        filter: Option<TaskFilter>,
    ) -> Result<TasksSnapshotAndWatch> {
        let w = task_watcher_with_filter(&self.inner, filter)?;
        let (snapshot, stream) = self.inner.snapshot_and_watch(w);
        let stream: BoxStream<'static, Vec<InnerTask>> = stream;
        Ok(TasksSnapshotAndWatch {
            snapshot: snapshot.into_iter().map(Task::from).collect(),
            inner: Arc::new(TaskWatchIterInner {
                stream: TokioMutex::new(Some(stream)),
                shutdown: Notify::new(),
                is_shutdown: AtomicBool::new(false),
            }),
        })
    }
}

fn task_watcher_with_filter(
    adapter: &InnerTasksAdapter,
    filter: Option<TaskFilter>,
) -> Result<::net::adapter::net::cortex::tasks::TasksWatcher> {
    let mut w = adapter.watch();
    if let Some(f) = filter {
        if let Some(s) = f.status {
            w = w.where_status(s.into());
        }
        if let Some(s) = f.title_contains {
            w = w.title_contains(s);
        }
        if let Some(ns) = f.created_after_ns {
            w = w.created_after(bigint_u64(ns)?);
        }
        if let Some(ns) = f.created_before_ns {
            w = w.created_before(bigint_u64(ns)?);
        }
        if let Some(ns) = f.updated_after_ns {
            w = w.updated_after(bigint_u64(ns)?);
        }
        if let Some(ns) = f.updated_before_ns {
            w = w.updated_before(bigint_u64(ns)?);
        }
        if let Some(o) = f.order_by {
            w = w.order_by(o.into());
        }
        if let Some(l) = f.limit {
            w = w.limit(l as usize);
        }
    }
    Ok(w)
}

/// Result of [`TasksAdapter::snapshot_and_watch_tasks`]. The snapshot
/// reflects the filter result at the moment of the call; `next()` /
/// `close()` drive the delta iterator for subsequent changes.
#[napi]
pub struct TasksSnapshotAndWatch {
    snapshot: Vec<Task>,
    inner: Arc<TaskWatchIterInner>,
}

#[napi]
impl TasksSnapshotAndWatch {
    /// The initial filter result, captured atomically with the
    /// watcher. Clone-on-read; safe to call from JS without
    /// invalidating the iterator.
    #[napi(getter)]
    pub fn snapshot(&self) -> Vec<Task> {
        self.snapshot.clone()
    }

    /// Wait for the next delta. Returns `null` when the iterator has
    /// been closed or the underlying stream has ended. Mirrors
    /// [`TaskWatchIter::next`].
    #[napi]
    pub async fn next(&self) -> Option<Vec<Task>> {
        task_watch_next(&self.inner).await
    }

    /// Terminate the iterator early. Idempotent.
    #[napi]
    pub fn close(&self) {
        task_watch_close(&self.inner);
    }
}

async fn task_watch_next(inner: &Arc<TaskWatchIterInner>) -> Option<Vec<Task>> {
    if inner.is_shutdown.load(Ordering::Acquire) {
        return None;
    }
    let mut guard = inner.stream.lock().await;
    let stream = match guard.as_mut() {
        Some(s) => s,
        None => return None,
    };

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
            Some(items) => Some(items.into_iter().map(Task::from).collect()),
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
}

fn task_watch_close(inner: &Arc<TaskWatchIterInner>) {
    inner.is_shutdown.store(true, Ordering::Release);
    inner.shutdown.notify_waiters();
    release_idle_stream(&inner.stream);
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

/// Ordering for memory queries.
#[napi(string_enum)]
pub enum MemoriesOrderBy {
    IdAsc,
    IdDesc,
    CreatedAsc,
    CreatedDesc,
    UpdatedAsc,
    UpdatedDesc,
}

impl From<MemoriesOrderBy> for InnerMemoriesOrderBy {
    fn from(o: MemoriesOrderBy) -> Self {
        match o {
            MemoriesOrderBy::IdAsc => InnerMemoriesOrderBy::IdAsc,
            MemoriesOrderBy::IdDesc => InnerMemoriesOrderBy::IdDesc,
            MemoriesOrderBy::CreatedAsc => InnerMemoriesOrderBy::CreatedAsc,
            MemoriesOrderBy::CreatedDesc => InnerMemoriesOrderBy::CreatedDesc,
            MemoriesOrderBy::UpdatedAsc => InnerMemoriesOrderBy::UpdatedAsc,
            MemoriesOrderBy::UpdatedDesc => InnerMemoriesOrderBy::UpdatedDesc,
        }
    }
}

/// A materialized memory record.
#[napi(object)]
#[derive(Clone)]
pub struct Memory {
    pub id: BigInt,
    pub content: String,
    pub tags: Vec<String>,
    pub source: String,
    pub created_ns: BigInt,
    pub updated_ns: BigInt,
    pub pinned: bool,
}

impl From<InnerMemory> for Memory {
    fn from(m: InnerMemory) -> Self {
        Memory {
            id: BigInt::from(m.id),
            content: m.content,
            tags: m.tags,
            source: m.source,
            created_ns: BigInt::from(m.created_ns),
            updated_ns: BigInt::from(m.updated_ns),
            pinned: m.pinned,
        }
    }
}

impl From<std::sync::Arc<InnerMemory>> for Memory {
    fn from(m: std::sync::Arc<InnerMemory>) -> Self {
        // Per perf #96: post-Arc-query refactor, list/watch
        // paths return `Vec<Arc<InnerMemory>>`. The napi
        // `Memory` JS type needs owned String / Vec bytes;
        // `Arc::try_unwrap` is zero-cost when refcount is 1
        // (typical after a query terminates with us as the only
        // holder) and falls back to a deep clone otherwise. Net
        // per-result cost at the FFI boundary is at most one
        // `InnerMemory` clone — same as pre-fix.
        let owned = std::sync::Arc::try_unwrap(m).unwrap_or_else(|arc| (*arc).clone());
        owned.into()
    }
}

/// Filter for [`MemoriesAdapter::list_memories`] and
/// [`MemoriesAdapter::watch_memories`]. Tag predicates:
///
/// - `tag` — must include this exact tag.
/// - `any_tag` — must include at least one tag from the array.
/// - `all_tags` — must include every tag in the array.
#[napi(object)]
pub struct MemoryFilter {
    pub source: Option<String>,
    pub content_contains: Option<String>,
    pub tag: Option<String>,
    pub any_tag: Option<Vec<String>>,
    pub all_tags: Option<Vec<String>>,
    pub pinned: Option<bool>,
    pub created_after_ns: Option<BigInt>,
    pub created_before_ns: Option<BigInt>,
    pub updated_after_ns: Option<BigInt>,
    pub updated_before_ns: Option<BigInt>,
    pub order_by: Option<MemoriesOrderBy>,
    pub limit: Option<u32>,
}

// =========================================================================
// Memory watch iterator (napi)
// =========================================================================

struct MemoryWatchIterInner {
    stream: TokioMutex<Option<BoxStream<'static, Vec<std::sync::Arc<InnerMemory>>>>>,
    shutdown: Notify,
    is_shutdown: AtomicBool,
}

/// Async iterator over a live memory filter.
#[napi]
pub struct MemoryWatchIter {
    inner: Arc<MemoryWatchIterInner>,
}

#[napi]
impl MemoryWatchIter {
    /// Wait for the next filter result. Returns `null` when the
    /// iterator has been closed or the underlying stream has ended.
    #[napi]
    pub async fn next(&self) -> Option<Vec<Memory>> {
        memory_watch_next(&self.inner).await
    }

    /// Terminate the iterator early. Idempotent.
    #[napi]
    pub fn close(&self) {
        memory_watch_close(&self.inner);
    }
}

async fn memory_watch_next(inner: &Arc<MemoryWatchIterInner>) -> Option<Vec<Memory>> {
    if inner.is_shutdown.load(Ordering::Acquire) {
        return None;
    }
    let mut guard = inner.stream.lock().await;
    let stream = match guard.as_mut() {
        Some(s) => s,
        None => return None,
    };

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
            Some(items) => Some(items.into_iter().map(Memory::from).collect()),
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
}

fn memory_watch_close(inner: &Arc<MemoryWatchIterInner>) {
    inner.is_shutdown.store(true, Ordering::Release);
    inner.shutdown.notify_waiters();
    release_idle_stream(&inner.stream);
}

/// Typed memories adapter handle.
#[napi]
pub struct MemoriesAdapter {
    inner: Arc<InnerMemoriesAdapter>,
}

impl Clone for MemoriesAdapter {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

#[napi]
impl MemoriesAdapter {
    /// Open the memories adapter against a Redex manager. See
    /// [`TasksAdapter::open`] for `persistent` semantics.
    #[napi(factory)]
    pub async fn open(
        redex: &Redex,
        origin_hash: BigInt,
        persistent: Option<bool>,
    ) -> Result<Self> {
        let cfg = redex_config_from_persistent(persistent);
        let origin = bigint_u64(origin_hash)?;
        let inner = InnerMemoriesAdapter::open_with_config(&redex.inner, origin, cfg)
            .await
            .map_err(|e| cortex_err("MemoriesAdapter open failed", e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Open from a snapshot captured via [`Self::snapshot`].
    #[napi(factory)]
    pub async fn open_from_snapshot(
        redex: &Redex,
        origin_hash: BigInt,
        #[napi(ts_arg_type = "Buffer")] state_bytes: crate::common::JsBytes,
        last_seq: Option<BigInt>,
        persistent: Option<bool>,
    ) -> Result<Self> {
        let cfg = redex_config_from_persistent(persistent);
        let origin = bigint_u64(origin_hash)?;
        let last = last_seq.map(bigint_u64).transpose()?;
        let inner = InnerMemoriesAdapter::open_from_snapshot_with_config(
            &redex.inner,
            origin,
            cfg,
            state_bytes.as_ref(),
            last,
        )
        .await
        .map_err(|e| cortex_err("MemoriesAdapter open_from_snapshot failed", e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Capture a state snapshot for restore via
    /// [`Self::open_from_snapshot`].
    #[napi]
    pub fn snapshot(&self) -> Result<CortexSnapshot> {
        let (bytes, last_seq) = self
            .inner
            .snapshot()
            .map_err(|e| cortex_err("snapshot failed", e))?;
        Ok(CortexSnapshot {
            state_bytes: Buffer::from(bytes),
            last_seq: last_seq.map(BigInt::from),
        })
    }

    /// Store a new memory.
    #[napi]
    pub fn store(
        &self,
        id: BigInt,
        content: String,
        tags: Vec<String>,
        source: String,
        now_ns: BigInt,
    ) -> Result<BigInt> {
        self.inner
            .store(bigint_u64(id)?, content, tags, source, bigint_u64(now_ns)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("store failed", e))
    }

    /// Replace the tag set on an existing memory. No-op at fold time
    /// if `id` is unknown.
    #[napi]
    pub fn retag(&self, id: BigInt, tags: Vec<String>, now_ns: BigInt) -> Result<BigInt> {
        self.inner
            .retag(bigint_u64(id)?, tags, bigint_u64(now_ns)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("retag failed", e))
    }

    /// Pin a memory.
    #[napi]
    pub fn pin(&self, id: BigInt, now_ns: BigInt) -> Result<BigInt> {
        self.inner
            .pin(bigint_u64(id)?, bigint_u64(now_ns)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("pin failed", e))
    }

    /// Unpin a memory.
    #[napi]
    pub fn unpin(&self, id: BigInt, now_ns: BigInt) -> Result<BigInt> {
        self.inner
            .unpin(bigint_u64(id)?, bigint_u64(now_ns)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("unpin failed", e))
    }

    /// Delete a memory.
    #[napi]
    pub fn delete(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .delete(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("delete failed", e))
    }

    /// Block until every event up through `seq` has been folded.
    /// Throws if the fold task stopped before reaching `seq`.
    #[napi]
    pub async fn wait_for_seq(&self, seq: BigInt) -> Result<()> {
        self.inner
            .wait_for_seq(bigint_u64(seq)?)
            .await
            .map_err(|folded| {
                cortex_err(
                    "wait_for_seq",
                    format!("fold task stopped; folded_through={folded:?}"),
                )
            })
    }

    /// Hash of this adapter's channel: the `channelHash` of every token
    /// it issues. A token for another channel is refused.
    #[napi]
    pub fn channel_hash(&self) -> BigInt {
        BigInt::from(self.inner.channel_hash())
    }

    /// The token naming the write that returned `seq` on this adapter:
    /// its origin, its channel and `seq`. Pass it to `waitForToken`.
    #[napi]
    pub fn token(&self, seq: BigInt) -> Result<WriteToken> {
        Ok(WriteToken {
            inner: self.inner.token(bigint_u64(seq)?),
        })
    }

    /// Read-your-writes wait. See `TasksAdapter.waitForToken` for
    /// the full contract.
    #[napi]
    pub async fn wait_for_token(&self, token: &WriteToken, deadline_ms: u32) -> Result<()> {
        let inner_token = token.as_inner();
        self.inner
            .wait_for_token(
                inner_token,
                std::time::Duration::from_millis(deadline_ms as u64),
            )
            .await
            .map_err(wait_for_token_err)
    }

    /// Close the adapter. Idempotent.
    #[napi]
    pub fn close(&self) -> Result<()> {
        self.inner
            .close()
            .map_err(|e| cortex_err("close failed", e))
    }

    /// True if the fold task is currently running.
    #[napi]
    pub fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    /// Snapshot query. See [`MemoryFilter`] for available predicates.
    #[napi]
    pub fn list_memories(&self, filter: Option<MemoryFilter>) -> Result<Vec<Memory>> {
        let state_handle = self.inner.state();
        let state = state_handle.read();
        let mut q = state.query();
        if let Some(f) = filter {
            if let Some(s) = f.source {
                q = q.where_source(s);
            }
            if let Some(s) = f.content_contains {
                q = q.content_contains(s);
            }
            if let Some(tag) = f.tag {
                q = q.where_tag(tag);
            }
            if let Some(tags) = f.any_tag {
                q = q.where_any_tag(tags);
            }
            if let Some(tags) = f.all_tags {
                q = q.where_all_tags(tags);
            }
            if let Some(pinned) = f.pinned {
                q = q.where_pinned(pinned);
            }
            if let Some(ns) = f.created_after_ns {
                q = q.created_after(bigint_u64(ns)?);
            }
            if let Some(ns) = f.created_before_ns {
                q = q.created_before(bigint_u64(ns)?);
            }
            if let Some(ns) = f.updated_after_ns {
                q = q.updated_after(bigint_u64(ns)?);
            }
            if let Some(ns) = f.updated_before_ns {
                q = q.updated_before(bigint_u64(ns)?);
            }
            if let Some(o) = f.order_by {
                q = q.order_by(o.into());
            }
            if let Some(l) = f.limit {
                q = q.limit(l as usize);
            }
        }
        Ok(q.collect().into_iter().map(Memory::from).collect())
    }

    /// Total memory count in current state (ignores any filter).
    #[napi]
    pub fn count(&self) -> u32 {
        self.inner.state().read().len() as u32
    }

    /// Open a reactive watcher over the filter. See
    /// [`TasksAdapter::watch_tasks`] for emission semantics.
    #[napi]
    pub async fn watch_memories(&self, filter: Option<MemoryFilter>) -> Result<MemoryWatchIter> {
        let w = memory_watcher_with_filter(&self.inner, filter)?;
        let stream: BoxStream<'static, Vec<std::sync::Arc<InnerMemory>>> = w.stream().boxed();
        Ok(MemoryWatchIter {
            inner: Arc::new(MemoryWatchIterInner {
                stream: TokioMutex::new(Some(stream)),
                shutdown: Notify::new(),
                is_shutdown: AtomicBool::new(false),
            }),
        })
    }

    /// Atomic "paint + react" primitive. Mirrors
    /// [`TasksAdapter::snapshot_and_watch_tasks`] for memories.
    #[napi]
    pub async fn snapshot_and_watch_memories(
        &self,
        filter: Option<MemoryFilter>,
    ) -> Result<MemoriesSnapshotAndWatch> {
        let w = memory_watcher_with_filter(&self.inner, filter)?;
        let (snapshot, stream) = self.inner.snapshot_and_watch(w);
        let stream: BoxStream<'static, Vec<std::sync::Arc<InnerMemory>>> = stream;
        Ok(MemoriesSnapshotAndWatch {
            snapshot: snapshot.into_iter().map(Memory::from).collect(),
            inner: Arc::new(MemoryWatchIterInner {
                stream: TokioMutex::new(Some(stream)),
                shutdown: Notify::new(),
                is_shutdown: AtomicBool::new(false),
            }),
        })
    }
}

fn memory_watcher_with_filter(
    adapter: &InnerMemoriesAdapter,
    filter: Option<MemoryFilter>,
) -> Result<::net::adapter::net::cortex::memories::MemoriesWatcher> {
    let mut w = adapter.watch();
    if let Some(f) = filter {
        if let Some(s) = f.source {
            w = w.where_source(s);
        }
        if let Some(s) = f.content_contains {
            w = w.content_contains(s);
        }
        if let Some(tag) = f.tag {
            w = w.where_tag(tag);
        }
        if let Some(tags) = f.any_tag {
            w = w.where_any_tag(tags);
        }
        if let Some(tags) = f.all_tags {
            w = w.where_all_tags(tags);
        }
        if let Some(pinned) = f.pinned {
            w = w.where_pinned(pinned);
        }
        if let Some(ns) = f.created_after_ns {
            w = w.created_after(bigint_u64(ns)?);
        }
        if let Some(ns) = f.created_before_ns {
            w = w.created_before(bigint_u64(ns)?);
        }
        if let Some(ns) = f.updated_after_ns {
            w = w.updated_after(bigint_u64(ns)?);
        }
        if let Some(ns) = f.updated_before_ns {
            w = w.updated_before(bigint_u64(ns)?);
        }
        if let Some(o) = f.order_by {
            w = w.order_by(o.into());
        }
        if let Some(l) = f.limit {
            w = w.limit(l as usize);
        }
    }
    Ok(w)
}

/// Result of [`MemoriesAdapter::snapshot_and_watch_memories`].
#[napi]
pub struct MemoriesSnapshotAndWatch {
    snapshot: Vec<Memory>,
    inner: Arc<MemoryWatchIterInner>,
}

#[napi]
impl MemoriesSnapshotAndWatch {
    /// Initial filter result captured atomically with the watcher.
    #[napi(getter)]
    pub fn snapshot(&self) -> Vec<Memory> {
        self.snapshot.clone()
    }

    /// Wait for the next delta. `null` when closed / ended.
    #[napi]
    pub async fn next(&self) -> Option<Vec<Memory>> {
        memory_watch_next(&self.inner).await
    }

    /// Terminate the iterator early. Idempotent.
    #[napi]
    pub fn close(&self) {
        memory_watch_close(&self.inner);
    }
}

// =========================================================================
// NetDB — unified query façade over tasks + memories
// =========================================================================

use ::net::adapter::net::netdb::NetDbSnapshot as InnerNetDbSnapshot;

/// Options for [`NetDb::open`] / [`NetDb::open_from_snapshot`].
#[napi(object)]
pub struct NetDbOpenConfig {
    /// Optional persistent base directory. When set, adapters opened
    /// with `persistent: true` write to `<dir>/<channel_path>/{idx,dat}`.
    pub persistent_dir: Option<String>,
    /// Producer origin hash stamped on every `EventMeta`.
    pub origin_hash: BigInt,
    /// Open enabled adapters with `persistent: true`. Requires
    /// `persistentDir`.
    pub persistent: Option<bool>,
    /// Include the tasks model.
    pub with_tasks: Option<bool>,
    /// Include the memories model.
    pub with_memories: Option<bool>,
}

/// Serialized NetDB snapshot bundle returned by [`NetDb::snapshot`]
/// and consumed by [`NetDb::open_from_snapshot`].
#[napi(object)]
pub struct NetDbBundle {
    /// Postcard-encoded [`InnerNetDbSnapshot`] — opaque to callers.
    pub state_bytes: Buffer,
}

/// Unified NetDB handle. Bundles `TasksAdapter` + `MemoriesAdapter`
/// under one object; access them via `.tasks` / `.memories` getters.
///
/// NetDB is the recommended entry point for callers that want a
/// database-like surface. For raw event / stream access, drop down
/// to the individual adapters.
#[napi]
pub struct NetDb {
    tasks: Option<TasksAdapter>,
    memories: Option<MemoriesAdapter>,
}

impl NetDb {
    fn build_redex(config: &NetDbOpenConfig) -> InnerRedex {
        match &config.persistent_dir {
            Some(dir) => InnerRedex::new().with_persistent_dir(dir),
            None => InnerRedex::new(),
        }
    }

    fn cfg(config: &NetDbOpenConfig) -> RedexFileConfig {
        if config.persistent.unwrap_or(false) {
            RedexFileConfig::default().with_persistent(true)
        } else {
            RedexFileConfig::default()
        }
    }
}

#[napi]
impl NetDb {
    /// Open a NetDB with the requested models. Each enabled model
    /// spawns its own CortEX fold task.
    #[napi(factory)]
    pub async fn open(config: NetDbOpenConfig) -> Result<Self> {
        let redex = Self::build_redex(&config);
        let cfg = Self::cfg(&config);
        let origin = bigint_u64(config.origin_hash)?;
        let tasks = if config.with_tasks.unwrap_or(false) {
            Some(TasksAdapter {
                inner: Arc::new(
                    InnerTasksAdapter::open_with_config(&redex, origin, cfg.clone())
                        .await
                        .map_err(|e| cortex_err("NetDb open tasks", e))?,
                ),
            })
        } else {
            None
        };
        let memories = if config.with_memories.unwrap_or(false) {
            Some(MemoriesAdapter {
                inner: Arc::new(
                    InnerMemoriesAdapter::open_with_config(&redex, origin, cfg)
                        .await
                        .map_err(|e| cortex_err("NetDb open memories", e))?,
                ),
            })
        } else {
            None
        };
        Ok(Self { tasks, memories })
    }

    /// Open a NetDB and restore each enabled model's state from the
    /// bundle. Models whose bundle entry is `None` are opened from
    /// scratch (equivalent to [`Self::open`] for that model).
    #[napi(factory)]
    pub async fn open_from_snapshot(config: NetDbOpenConfig, bundle: NetDbBundle) -> Result<Self> {
        let snapshot = InnerNetDbSnapshot::decode(bundle.state_bytes.as_ref())
            .map_err(|e| netdb_err("decode snapshot bundle", e))?;
        let redex = Self::build_redex(&config);
        let cfg = Self::cfg(&config);
        let origin = bigint_u64(config.origin_hash)?;

        let tasks = if config.with_tasks.unwrap_or(false) {
            let adapter = match snapshot.tasks {
                Some((bytes, last_seq)) => InnerTasksAdapter::open_from_snapshot_with_config(
                    &redex,
                    origin,
                    cfg.clone(),
                    &bytes,
                    last_seq,
                )
                .await
                .map_err(|e| cortex_err("NetDb restore tasks", e))?,
                None => InnerTasksAdapter::open_with_config(&redex, origin, cfg.clone())
                    .await
                    .map_err(|e| cortex_err("NetDb open tasks", e))?,
            };
            Some(TasksAdapter {
                inner: Arc::new(adapter),
            })
        } else {
            None
        };

        let memories = if config.with_memories.unwrap_or(false) {
            let adapter = match snapshot.memories {
                Some((bytes, last_seq)) => InnerMemoriesAdapter::open_from_snapshot_with_config(
                    &redex,
                    origin,
                    cfg.clone(),
                    &bytes,
                    last_seq,
                )
                .await
                .map_err(|e| cortex_err("NetDb restore memories", e))?,
                None => InnerMemoriesAdapter::open_with_config(&redex, origin, cfg)
                    .await
                    .map_err(|e| cortex_err("NetDb open memories", e))?,
            };
            Some(MemoriesAdapter {
                inner: Arc::new(adapter),
            })
        } else {
            None
        };

        Ok(Self { tasks, memories })
    }

    /// The tasks adapter (or `null` if tasks weren't enabled).
    #[napi(getter)]
    pub fn tasks(&self) -> Option<TasksAdapter> {
        self.tasks.clone()
    }

    /// The memories adapter (or `null` if memories weren't enabled).
    #[napi(getter)]
    pub fn memories(&self) -> Option<MemoriesAdapter> {
        self.memories.clone()
    }

    /// Snapshot every enabled model into one bundle. Persist the
    /// `stateBytes` blob; restore via [`Self::open_from_snapshot`].
    #[napi]
    pub fn snapshot(&self) -> Result<NetDbBundle> {
        let tasks = match &self.tasks {
            Some(t) => Some(
                t.inner
                    .snapshot()
                    .map_err(|e| cortex_err("snapshot tasks", e))?,
            ),
            None => None,
        };
        let memories = match &self.memories {
            Some(m) => Some(
                m.inner
                    .snapshot()
                    .map_err(|e| cortex_err("snapshot memories", e))?,
            ),
            None => None,
        };
        let snap = InnerNetDbSnapshot { tasks, memories };
        let bytes = snap.encode().map_err(|e| netdb_err("encode snapshot", e))?;
        Ok(NetDbBundle {
            state_bytes: Buffer::from(bytes),
        })
    }

    /// Close every enabled adapter. Idempotent.
    #[napi]
    pub fn close(&self) -> Result<()> {
        if let Some(t) = &self.tasks {
            t.inner.close().map_err(|e| cortex_err("close tasks", e))?;
        }
        if let Some(m) = &self.memories {
            m.inner
                .close()
                .map_err(|e| cortex_err("close memories", e))?;
        }
        Ok(())
    }
}

// =========================================================================
// Task lifecycle (WorkflowAdapter)
// =========================================================================

/// Materialized lifecycle state of one workflow task.
#[napi(object)]
pub struct WorkflowTaskState {
    /// Current step cursor.
    pub step: u32,
    /// Lifecycle status: `submitted` / `running` / `waiting` /
    /// `blocked` / `done` / `failed`.
    pub status: String,
    /// Retries of the current step.
    pub attempts: u32,
}

/// Roll-up of workflow task counts per status.
#[napi(object)]
pub struct WorkflowStatusCounts {
    pub submitted: u32,
    pub running: u32,
    pub waiting: u32,
    pub blocked: u32,
    pub done: u32,
    pub failed: u32,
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

fn parse_wf_status(s: &str) -> Result<InnerWfTaskStatus> {
    Ok(match s {
        "submitted" => InnerWfTaskStatus::Submitted,
        "running" => InnerWfTaskStatus::Running,
        "waiting" => InnerWfTaskStatus::Waiting,
        "blocked" => InnerWfTaskStatus::Blocked,
        "done" => InnerWfTaskStatus::Done,
        "failed" => InnerWfTaskStatus::Failed,
        other => {
            return Err(cortex_err(
                "transition",
                format!("unknown task status {other:?}"),
            ))
        }
    })
}

impl From<InnerWfTaskState> for WorkflowTaskState {
    fn from(t: InnerWfTaskState) -> Self {
        Self {
            step: t.step,
            status: wf_status_str(t.status).to_string(),
            attempts: t.attempts,
        }
    }
}

impl From<InnerStatusCounts> for WorkflowStatusCounts {
    fn from(c: InnerStatusCounts) -> Self {
        Self {
            submitted: c.submitted as u32,
            running: c.running as u32,
            waiting: c.waiting as u32,
            blocked: c.blocked as u32,
            done: c.done as u32,
            failed: c.failed as u32,
        }
    }
}

/// Typed task-lifecycle adapter handle — a single-writer RedEX chain
/// folded into per-task `{ step, status, attempts }`.
#[napi]
pub struct WorkflowAdapter {
    inner: Arc<InnerWorkflowAdapter>,
}

#[napi]
impl WorkflowAdapter {
    /// Open the workflow adapter against a Redex manager. `persistent`
    /// routes the chain to disk (requires a Redex with a persistent dir).
    #[napi(factory)]
    pub async fn open(
        redex: &Redex,
        origin_hash: BigInt,
        persistent: Option<bool>,
    ) -> Result<Self> {
        let cfg = redex_config_from_persistent(persistent);
        let origin = bigint_u64(origin_hash)?;
        let inner = InnerWorkflowAdapter::open_with_config(&redex.inner, origin, cfg)
            .await
            .map_err(|e| cortex_err("WorkflowAdapter open failed", e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Open from a snapshot, skipping replay up through `lastSeq`.
    #[napi(factory)]
    pub async fn open_from_snapshot(
        redex: &Redex,
        origin_hash: BigInt,
        #[napi(ts_arg_type = "Buffer")] state_bytes: crate::common::JsBytes,
        last_seq: Option<BigInt>,
        persistent: Option<bool>,
    ) -> Result<Self> {
        let cfg = redex_config_from_persistent(persistent);
        let origin = bigint_u64(origin_hash)?;
        let last = last_seq.map(bigint_u64).transpose()?;
        let inner = InnerWorkflowAdapter::open_from_snapshot_with_config(
            &redex.inner,
            origin,
            cfg,
            state_bytes.as_ref(),
            last,
        )
        .await
        .map_err(|e| cortex_err("WorkflowAdapter open_from_snapshot failed", e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Submit a new task — enters at step 0, `submitted`.
    #[napi]
    pub fn submit(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .submit(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("submit failed", e))
    }

    /// Set a task's status (`submitted` / `running` / `waiting` /
    /// `blocked` / `done` / `failed`). A terminal task is never moved.
    #[napi]
    pub fn transition(&self, id: BigInt, status: String) -> Result<BigInt> {
        self.inner
            .transition(bigint_u64(id)?, parse_wf_status(&status)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("transition failed", e))
    }

    /// Mark the task `running`.
    #[napi]
    pub fn start(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .start(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("start failed", e))
    }

    /// Park the task `waiting`.
    #[napi]
    pub fn wait(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .wait(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("wait failed", e))
    }

    /// Park the task `blocked`.
    #[napi]
    pub fn block(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .block(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("block failed", e))
    }

    /// Mark the task `done` (terminal success).
    #[napi]
    pub fn complete(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .complete(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("complete failed", e))
    }

    /// Mark the task `failed` (terminal failure).
    #[napi]
    pub fn fail(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .fail(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("fail failed", e))
    }

    /// Advance the step cursor (bumps step, resets attempts).
    #[napi]
    pub fn advance(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .advance(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("advance failed", e))
    }

    /// Retry the current step (bumps attempts, status → `running`).
    /// Never resurrects a `done` task.
    #[napi]
    pub fn retry(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .retry(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("retry failed", e))
    }

    /// Delete a task, reclaiming its whole linked subtree.
    #[napi]
    pub fn delete(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .delete(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("delete failed", e))
    }

    /// Record a parent→child lineage edge (idempotent).
    #[napi]
    pub fn link(&self, parent: BigInt, child: BigInt) -> Result<BigInt> {
        self.inner
            .link(bigint_u64(parent)?, bigint_u64(child)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("link failed", e))
    }

    /// Request cancellation — a worker-observed signal.
    #[napi]
    pub fn request_cancel(&self, id: BigInt) -> Result<BigInt> {
        self.inner
            .request_cancel(bigint_u64(id)?)
            .map(BigInt::from)
            .map_err(|e| cortex_err("request_cancel failed", e))
    }

    /// Current state for `id`, or `null` if unknown.
    #[napi]
    pub fn get(&self, id: BigInt) -> Result<Option<WorkflowTaskState>> {
        Ok(self.inner.get(bigint_u64(id)?).map(WorkflowTaskState::from))
    }

    /// Has cancellation been requested for `id`?
    #[napi]
    pub fn is_cancel_requested(&self, id: BigInt) -> Result<bool> {
        Ok(self.inner.is_cancel_requested(bigint_u64(id)?))
    }

    /// `id` plus all transitive descendants — the delete subtree.
    #[napi]
    pub fn subtree(&self, id: BigInt) -> Result<Vec<BigInt>> {
        Ok(self
            .inner
            .subtree(bigint_u64(id)?)
            .into_iter()
            .map(BigInt::from)
            .collect())
    }

    /// Roll-up of task counts per status.
    #[napi]
    pub fn status_counts(&self) -> WorkflowStatusCounts {
        self.inner.status_counts().into()
    }

    /// Capture a state snapshot for restore via `openFromSnapshot`.
    #[napi]
    pub fn snapshot(&self) -> Result<CortexSnapshot> {
        let (bytes, last_seq) = self
            .inner
            .snapshot()
            .map_err(|e| cortex_err("snapshot failed", e))?;
        Ok(CortexSnapshot {
            state_bytes: Buffer::from(bytes),
            last_seq: last_seq.map(BigInt::from),
        })
    }

    /// Block until every event up through `seq` has folded.
    #[napi]
    pub async fn wait_for_seq(&self, seq: BigInt) -> Result<()> {
        self.inner
            .wait_for_seq(bigint_u64(seq)?)
            .await
            .map_err(|folded| {
                cortex_err(
                    "wait_for_seq",
                    format!("fold task stopped; folded_through={folded:?}"),
                )
            })
    }
}

// =========================================================================
// Tier 2: shards (fan-out / fan-in)
// =========================================================================

/// A map-reduce shard group: the shard task ids + the reduce task id.
#[napi]
pub struct ShardGroup {
    inner: InnerShardGroup,
}

#[napi]
impl ShardGroup {
    #[napi(constructor)]
    pub fn new(shards: Vec<BigInt>, reduce: BigInt) -> Result<Self> {
        let shards = shards
            .into_iter()
            .map(bigint_u64)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            inner: InnerShardGroup::new(shards, bigint_u64(reduce)?),
        })
    }
}

/// Result of a `tryJoin`. `kind` is one of `submitted` (reduce just
/// appended at `seq`), `already_submitted`, `pending`, or `failed`
/// (with the `failed` shard ids).
#[napi(object)]
pub struct JoinResult {
    pub kind: String,
    pub seq: Option<BigInt>,
    pub failed: Option<Vec<BigInt>>,
}

#[napi]
impl WorkflowAdapter {
    /// Fan out: submit every shard task (+ link them under the parent
    /// when the group was derived). Returns the last append seq.
    #[napi]
    pub fn fan_out(&self, group: &ShardGroup) -> Result<BigInt> {
        fan_out(&self.inner, &group.inner)
            .map(BigInt::from)
            .map_err(|e| cortex_err("fan_out", e))
    }

    /// Try to join: submit the reduce once every shard is `done`,
    /// surface `failed` shards, or report `pending`. Idempotent.
    #[napi]
    pub fn try_join(&self, group: &ShardGroup) -> Result<JoinResult> {
        match try_join(&self.inner, &group.inner).map_err(|e| cortex_err("try_join", e))? {
            InnerJoin::Submitted(s) => Ok(JoinResult {
                kind: "submitted".into(),
                seq: Some(BigInt::from(s)),
                failed: None,
            }),
            InnerJoin::AlreadySubmitted => Ok(JoinResult {
                kind: "already_submitted".into(),
                seq: None,
                failed: None,
            }),
            InnerJoin::Pending => Ok(JoinResult {
                kind: "pending".into(),
                seq: None,
                failed: None,
            }),
            InnerJoin::Failed(ids) => Ok(JoinResult {
                kind: "failed".into(),
                seq: None,
                failed: Some(ids.into_iter().map(BigInt::from).collect()),
            }),
        }
    }
}

// =========================================================================
// Tier 2: triggers (dependency / branch engine) — D5 (a): the engine
// binds the WorkflowAdapter and fetches state internally, so the JS call
// is just `engine.onTaskChange(taskId)`.
// =========================================================================

/// A fired trigger's action: `kind` is `submit` or `start`, `id` the task.
#[napi(object)]
pub struct TriggerAction {
    pub kind: String,
    pub id: BigInt,
}

fn action_to_js(a: InnerWfAction) -> TriggerAction {
    match a {
        InnerWfAction::Submit(id) => TriggerAction {
            kind: "submit".into(),
            id: BigInt::from(id),
        },
        InnerWfAction::Start(id) => TriggerAction {
            kind: "start".into(),
            id: BigInt::from(id),
        },
    }
}

fn parse_action(kind: &str, id: u64) -> Result<InnerWfAction> {
    match kind {
        "submit" => Ok(InnerWfAction::Submit(id)),
        "start" => Ok(InnerWfAction::Start(id)),
        other => Err(cortex_err("arm", format!("unknown action kind {other:?}"))),
    }
}

/// The pure trigger engine, bound to a `WorkflowAdapter` (D5: it reads
/// the adapter's state internally). `arm*` a dependency, then drive it
/// with `onTaskChange` — it returns the satisfied actions for the caller
/// to apply (it starts no tasks itself).
#[napi]
pub struct TriggerEngine {
    engine: parking_lot::Mutex<InnerTriggerEngine>,
    /// Recorded task results (populated via `recordResult`), threaded
    /// into the `TriggerWorld` so `IfResult` branches can evaluate.
    results: parking_lot::Mutex<
        std::collections::HashMap<u64, std::collections::HashMap<String, String>>,
    >,
    adapter: Arc<InnerWorkflowAdapter>,
}

#[napi]
impl TriggerEngine {
    #[napi(constructor)]
    pub fn new(wf: &WorkflowAdapter) -> Self {
        Self {
            engine: parking_lot::Mutex::new(InnerTriggerEngine::new()),
            results: parking_lot::Mutex::new(std::collections::HashMap::new()),
            adapter: wf.inner.clone(),
        }
    }

    /// Arm `AfterTask(task)` -> action (fires when `task` is `done`).
    #[napi]
    pub fn arm_after_task(
        &self,
        task: BigInt,
        action_kind: String,
        action_id: BigInt,
    ) -> Result<()> {
        let trigger = InnerWfTrigger::AfterTask(bigint_u64(task)?);
        let action = parse_action(&action_kind, bigint_u64(action_id)?)?;
        self.engine.lock().arm(trigger, action);
        Ok(())
    }

    /// Arm `IfResult(task, key, value)` -> action: fires when `task` is
    /// `done` AND its recorded result `key` equals `value`. Record the
    /// result first via `recordResult`.
    #[napi]
    pub fn arm_if_result(
        &self,
        task: BigInt,
        key: String,
        value: String,
        action_kind: String,
        action_id: BigInt,
    ) -> Result<()> {
        let trigger = InnerWfTrigger::IfResult {
            task: bigint_u64(task)?,
            key,
            value,
        };
        let action = parse_action(&action_kind, bigint_u64(action_id)?)?;
        self.engine.lock().arm(trigger, action);
        Ok(())
    }

    /// Record `task`'s result `key = value` for `IfResult` evaluation.
    #[napi]
    pub fn record_result(&self, task: BigInt, key: String, value: String) -> Result<()> {
        self.results
            .lock()
            .entry(bigint_u64(task)?)
            .or_default()
            .insert(key, value);
        Ok(())
    }

    /// Arm `AfterTerminal(task)` -> action (fires on `done` OR `failed`).
    #[napi]
    pub fn arm_after_terminal(
        &self,
        task: BigInt,
        action_kind: String,
        action_id: BigInt,
    ) -> Result<()> {
        let trigger = InnerWfTrigger::AfterTerminal(bigint_u64(task)?);
        let action = parse_action(&action_kind, bigint_u64(action_id)?)?;
        self.engine.lock().arm(trigger, action);
        Ok(())
    }

    /// `task` changed status: evaluate the triggers waiting on it against
    /// the bound adapter's current state and return the fired actions.
    #[napi]
    pub fn on_task_change(&self, task: BigInt, tick: Option<BigInt>) -> Result<Vec<TriggerAction>> {
        let task = bigint_u64(task)?;
        let tick = tick.map(bigint_u64).transpose()?.unwrap_or(0);
        let state = self.adapter.state();
        let guard = state.read();
        let results = self.results.lock();
        let world = InnerTriggerWorld::with_results(&guard, tick, &results);
        let actions = self.engine.lock().on_task_change(task, &world);
        Ok(actions.into_iter().map(action_to_js).collect())
    }

    /// Arm `AtTick(tick)` -> action (fires once the clock reaches `tick`).
    #[napi]
    pub fn arm_at_tick(&self, tick: BigInt, action_kind: String, action_id: BigInt) -> Result<()> {
        let trigger = InnerWfTrigger::AtTick(bigint_u64(tick)?);
        let action = parse_action(&action_kind, bigint_u64(action_id)?)?;
        self.engine.lock().arm(trigger, action);
        Ok(())
    }

    /// The clock advanced to `now`: fire + disarm every `AtTick` trigger
    /// whose deadline has passed. Returns the fired actions.
    #[napi]
    pub fn on_tick(&self, now: BigInt) -> Result<Vec<TriggerAction>> {
        let now = bigint_u64(now)?;
        let state = self.adapter.state();
        let guard = state.read();
        let results = self.results.lock();
        let world = InnerTriggerWorld::with_results(&guard, now, &results);
        let actions = self.engine.lock().on_tick(&world);
        Ok(actions.into_iter().map(action_to_js).collect())
    }

    /// Total armed (not-yet-fired) triggers.
    #[napi]
    pub fn armed_count(&self) -> u32 {
        self.engine.lock().armed_count() as u32
    }
}

// Test-only (TVIEW-02): whether a watch iterator still holds its stream, and
// with it the core watch. Separate `#[napi] impl` blocks so the methods are
// not registered without `test-helpers` (see the note in `lib.rs`).
#[cfg(feature = "test-helpers")]
fn holds_stream<T>(stream: &TokioMutex<Option<T>>) -> bool {
    // A read in flight holds the lock: the stream is still held.
    stream.try_lock().map(|held| held.is_some()).unwrap_or(true)
}

#[cfg(feature = "test-helpers")]
#[napi]
impl TaskWatchIter {
    /// **Test-only.** Whether this iterator still holds its core watch.
    #[napi]
    pub fn test_holds_stream(&self) -> bool {
        holds_stream(&self.inner.stream)
    }
}

#[cfg(feature = "test-helpers")]
#[napi]
impl MemoryWatchIter {
    /// **Test-only.** Whether this iterator still holds its core watch.
    #[napi]
    pub fn test_holds_stream(&self) -> bool {
        holds_stream(&self.inner.stream)
    }
}

// =========================================================================
// Views — a keyed read model described as data
// =========================================================================

/// One row of a view, with its key.
#[napi(object)]
pub struct ViewRowJs {
    /// One string per key component.
    pub key: Vec<String>,
    /// The row as JSON text: an object with one member per field
    /// that has been written.
    pub row: String,
}

/// What a view has counted about events it could not apply.
#[napi(object)]
pub struct ViewStatsJs {
    /// Events that matched the view and resolved a key, whether or not
    /// they changed a field. A delete counts.
    pub applied: BigInt,
    /// Events whose payload was not JSON, or failed its checksum.
    pub payload_errors: BigInt,
    /// Events whose key did not resolve to a string or an integer.
    pub key_errors: BigInt,
    /// Field updates skipped for a value of the wrong type.
    pub type_errors: BigInt,
    /// Field updates skipped because a count or sum would overflow.
    pub overflow_errors: BigInt,
    /// Values a full `set` field had no room for.
    pub cap_drops: BigInt,
    /// RedEX sequence of the most recent event counted above.
    pub last_error_seq: Option<BigInt>,
}

/// One emission of a [`ViewWatchIter`]. Wrapped so that "the row is
/// absent" (`row: null`) is distinct from "the iterator ended".
#[napi(object)]
pub struct ViewWatchEvent {
    /// The row as JSON text, or `null` if it is absent or was deleted.
    pub row: Option<String>,
}

type ViewRowStream = BoxStream<'static, Option<serde_json::Value>>;

struct ViewWatchIterInner {
    stream: TokioMutex<Option<ViewRowStream>>,
    shutdown: Notify,
    is_shutdown: AtomicBool,
}

/// Async iterator over one row of a view.
#[napi]
pub struct ViewWatchIter {
    inner: Arc<ViewWatchIterInner>,
}

#[napi]
impl ViewWatchIter {
    /// Wait for the row to change. Returns `null` once the iterator
    /// is closed or the view has closed.
    #[napi]
    pub async fn next(&self) -> Option<ViewWatchEvent> {
        let inner = &self.inner;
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
                Some(row) => Some(ViewWatchEvent { row: row.map(|v| v.to_string()) }),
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
    }

    /// Terminate the iterator early. Idempotent.
    #[napi]
    pub fn close(&self) {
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

fn view_channel(channel: &str) -> Result<ChannelName> {
    ChannelName::new(channel).map_err(|e| cortex_err("ViewAdapter channel", e))
}

fn view_config(config_json: &str) -> Result<InnerViewConfig> {
    InnerViewConfig::from_json(config_json).map_err(|e| cortex_err("ViewAdapter config", e))
}

/// A keyed view over a channel of JSON events. The view is described
/// by a config (JSON text) and folded in Rust; rows cross this
/// boundary as JSON text.
#[napi]
pub struct ViewAdapter {
    inner: Arc<InnerViewAdapter>,
}

#[napi]
impl ViewAdapter {
    /// Open a view on `channel`, replaying its history. Resolves once
    /// the view has caught up with the log. Rejects if `configJson`
    /// is not a valid view config.
    #[napi(factory)]
    pub async fn open(
        redex: &Redex,
        channel: String,
        origin_hash: BigInt,
        config_json: String,
        persistent: Option<bool>,
    ) -> Result<Self> {
        let inner = InnerViewAdapter::open_with_config(
            &redex.inner,
            &view_channel(&channel)?,
            bigint_u64(origin_hash)?,
            view_config(&config_json)?,
            redex_config_from_persistent(persistent),
        )
        .await
        .map_err(|e| cortex_err("ViewAdapter open failed", e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Open from a snapshot of the same log, taken under the same
    /// config. A different config is refused.
    #[napi(factory)]
    pub async fn open_from_snapshot(
        redex: &Redex,
        channel: String,
        origin_hash: BigInt,
        config_json: String,
        #[napi(ts_arg_type = "Buffer")] state_bytes: crate::common::JsBytes,
        last_seq: Option<BigInt>,
        persistent: Option<bool>,
    ) -> Result<Self> {
        let last = last_seq.map(bigint_u64).transpose()?;
        let inner = InnerViewAdapter::open_from_snapshot(
            &redex.inner,
            &view_channel(&channel)?,
            bigint_u64(origin_hash)?,
            view_config(&config_json)?,
            redex_config_from_persistent(persistent),
            state_bytes.as_ref(),
            last,
        )
        .await
        .map_err(|e| cortex_err("ViewAdapter open_from_snapshot failed", e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Append one event, given as JSON text. Returns its sequence.
    #[napi]
    pub fn ingest(&self, payload_json: String) -> Result<BigInt> {
        self.inner
            .ingest_json(&payload_json)
            .map(BigInt::from)
            .map_err(|e| cortex_err("ingest failed", e))
    }

    /// The row at `key` as JSON text, or `null`.
    #[napi]
    pub fn get(&self, key: Vec<String>) -> Option<String> {
        self.inner.get(&key).map(|v| v.to_string())
    }

    /// Rows in key order whose key starts with `prefix`, strictly
    /// after `after`, at most `limit`.
    #[napi]
    pub fn list(
        &self,
        prefix: Option<Vec<String>>,
        after: Option<Vec<String>>,
        limit: Option<u32>,
    ) -> Vec<ViewRowJs> {
        self.inner
            .list(&InnerViewListOptions {
                prefix: prefix.unwrap_or_default(),
                after,
                limit: limit.map(|n| n as usize),
            })
            .into_iter()
            .map(|r| ViewRowJs {
                key: r.key,
                row: r.row.to_string(),
            })
            .collect()
    }

    /// Number of rows.
    #[napi]
    pub fn count(&self) -> u32 {
        self.inner.count().min(u32::MAX as usize) as u32
    }

    /// The view's error counters.
    #[napi]
    pub fn stats(&self) -> ViewStatsJs {
        let s = self.inner.stats();
        ViewStatsJs {
            applied: BigInt::from(s.applied),
            payload_errors: BigInt::from(s.payload_errors),
            key_errors: BigInt::from(s.key_errors),
            type_errors: BigInt::from(s.type_errors),
            overflow_errors: BigInt::from(s.overflow_errors),
            cap_drops: BigInt::from(s.cap_drops),
            last_error_seq: s.last_error_seq.map(BigInt::from),
        }
    }

    /// The config in canonical form: defaults filled in, keys sorted.
    #[napi]
    pub fn config_json(&self) -> String {
        self.inner.config().canonical_json()
    }

    /// Follow one row. The first emission is the row as it is now.
    #[napi]
    pub async fn watch(&self, key: Vec<String>) -> Result<ViewWatchIter> {
        let stream: ViewRowStream = self.inner.watch(&key).boxed();
        Ok(ViewWatchIter {
            inner: Arc::new(ViewWatchIterInner {
                stream: TokioMutex::new(Some(stream)),
                shutdown: Notify::new(),
                is_shutdown: AtomicBool::new(false),
            }),
        })
    }

    /// Capture state and log position for `openFromSnapshot`.
    #[napi]
    pub fn snapshot(&self) -> Result<CortexSnapshot> {
        let (bytes, last_seq) = self
            .inner
            .snapshot()
            .map_err(|e| cortex_err("snapshot failed", e))?;
        Ok(CortexSnapshot {
            state_bytes: Buffer::from(bytes),
            last_seq: last_seq.map(BigInt::from),
        })
    }

    /// Wait until every event through `seq` has been folded. Throws
    /// if the fold stopped first.
    #[napi]
    pub async fn wait_for_seq(&self, seq: BigInt) -> Result<()> {
        self.inner
            .wait_for_seq(bigint_u64(seq)?)
            .await
            .map_err(|folded| {
                cortex_err(
                    "wait_for_seq",
                    format!("fold task stopped; folded_through={folded:?}"),
                )
            })
    }

    /// Hash of this view's channel: the `channelHash` of its tokens.
    #[napi]
    pub fn channel_hash(&self) -> BigInt {
        BigInt::from(self.inner.channel_hash())
    }

    /// The token naming the write that returned `seq` on this view.
    #[napi]
    pub fn token(&self, seq: BigInt) -> Result<WriteToken> {
        Ok(WriteToken {
            inner: self.inner.token(bigint_u64(seq)?),
        })
    }

    /// Read-your-writes wait. See `TasksAdapter.waitForToken`.
    #[napi]
    pub async fn wait_for_token(&self, token: &WriteToken, deadline_ms: u32) -> Result<()> {
        self.inner
            .wait_for_token(
                token.as_inner(),
                std::time::Duration::from_millis(deadline_ms as u64),
            )
            .await
            .map_err(wait_for_token_err)
    }

    /// Close the view. Idempotent.
    #[napi]
    pub fn close(&self) -> Result<()> {
        self.inner
            .close()
            .map_err(|e| cortex_err("close failed", e))
    }

    /// True while the fold task is running.
    #[napi]
    pub fn is_running(&self) -> bool {
        self.inner.is_running()
    }
}
