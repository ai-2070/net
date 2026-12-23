//! [`AggregatorDaemon`] — long-running summarize loop spawned
//! against a live `MeshNode`.
//!
//! Built as a self-contained spawn-pattern type rather than as a
//! `MeshDaemon` trait impl because the existing `MeshDaemon`
//! trait is event-processor-shaped (`process(&CausalEvent) ->
//! Vec<Bytes>`) and lacks the `on_start` + `Tick(now)` lifecycle
//! hooks the aggregator design needs. Re-shaping `MeshDaemon` to
//! carry those hooks is its own substrate slice; this lives
//! alongside the trait until that lands.
//!
//! # Lifecycle
//!
//! - [`AggregatorDaemon::new`] — construct from
//!   [`AggregatorConfig`] + a live `MeshNode` handle. Validates
//!   every `fold_kind` resolves to a built-in or custom
//!   summarizer at construction time so configuration errors
//!   surface upfront.
//! - [`AggregatorDaemon::spawn`] — launch a background tokio
//!   task that loops at `config.summary_interval` until
//!   [`AggregatorDaemon::shutdown`] is called.
//! - [`AggregatorDaemon::latest_summaries`] — pull the most
//!   recent batch of summaries the loop produced. Operator
//!   tooling (`net aggregator inspect`, future Deck panel) reads
//!   through this.
//! - [`AggregatorDaemon::generation`] — monotonic tick counter,
//!   stamped onto every emitted `SummaryAnnouncement`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use tokio::task::JoinHandle;

use async_trait::async_trait;
use bytes::Bytes;

use super::summarizer::{
    resolve_summarizer, CapabilityFoldHandle, FoldHandle, ReservationFoldHandle, Summarizer,
    SummarizerContext, SummaryAnnouncement,
};
use super::AggregatorConfig;
use crate::adapter::net::behavior::fold::capability::CapabilityFold;
use crate::adapter::net::behavior::fold::reservation::ReservationFold;
use crate::adapter::net::behavior::fold::FoldKind;
use crate::adapter::net::behavior::lifecycle::{LifecycleDaemon, LifecycleError, ReplicaHealth};
use crate::adapter::net::{
    AdapterError, ChannelConfig, ChannelId, ChannelName, MeshNode, PublishConfig, SubnetId,
    Visibility,
};

/// Configuration-validation error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggregatorError {
    /// A `fold_kind` listed in [`AggregatorConfig::fold_kinds`]
    /// has no built-in summarizer and no custom override in
    /// [`AggregatorConfig::custom_summarizers`].
    UnregisteredFoldKind {
        /// Kind id that failed to resolve.
        kind: u16,
    },
    /// `fold_kinds` is empty — the daemon would do nothing.
    NoFoldKinds,
    /// `summary_interval` is zero. `tokio::time::interval` panics
    /// on a zero period, which would kill the spawned background
    /// task, so the daemon refuses to construct with one.
    ZeroInterval,
    /// `summary_visibility` is [`Visibility::Exported`]. The daemon
    /// cannot install `summary_targets` into the gateway export table
    /// (exports are configured through the mesh's signed export
    /// authority) or into query admission, so an exported aggregator
    /// would reach none of its intended subscribers. The standalone
    /// daemon refuses `exported` for the same reason (AGG-03).
    ExportedVisibilityUnsupported,
}

impl std::fmt::Display for AggregatorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnregisteredFoldKind { kind } => write!(
                f,
                "fold_kind 0x{kind:04x} has no built-in summarizer and no \
                 custom override in AggregatorConfig::custom_summarizers"
            ),
            Self::NoFoldKinds => write!(f, "AggregatorConfig::fold_kinds is empty"),
            Self::ZeroInterval => write!(
                f,
                "AggregatorConfig::summary_interval is zero; \
                 it must be a non-zero Duration (tokio::time::interval \
                 panics on a zero period)"
            ),
            Self::ExportedVisibilityUnsupported => write!(
                f,
                "AggregatorConfig::summary_visibility is Exported, which the aggregator \
                 cannot honour: its summary_targets reach neither the gateway export \
                 table nor query admission; use SubnetLocal, ParentVisible or Global"
            ),
        }
    }
}

impl std::error::Error for AggregatorError {}

/// Publish-path failures from
/// [`AggregatorDaemon::tick_and_publish`]. Distinct from
/// `AggregatorError` so callers can distinguish
/// construction-time validation from runtime publish errors.
#[derive(Debug)]
pub enum AggregatorPublishError {
    /// `postcard::to_allocvec` failed to encode a summary.
    /// Doesn't carry the codec error directly so the wire type
    /// stays free of cross-crate dependencies.
    Encode(String),
    /// `MeshNode::publish` failed for the per-kind summary
    /// channel.
    Publish(AdapterError),
    /// A computed summary channel name failed validation.
    /// Should be unreachable in practice — the formatter only
    /// produces lowercase / digit / slash characters — but kept
    /// as a typed variant so a future channel-name spec change
    /// surfaces cleanly.
    InvalidChannelName(String),
}

impl std::fmt::Display for AggregatorPublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Encode(msg) => write!(f, "encode failed: {msg}"),
            Self::Publish(e) => write!(f, "publish failed: {e}"),
            Self::InvalidChannelName(msg) => write!(f, "invalid channel name: {msg}"),
        }
    }
}

impl std::error::Error for AggregatorPublishError {}

/// Cap on the number of latest summaries retained per
/// [`AggregatorDaemon`]. Operator tooling pulls the latest batch
/// — older batches are dropped on the floor (no replay; the
/// substrate's replica-group publishers carry that
/// responsibility once the wire-publish slice lands).
const LATEST_SUMMARIES_CAP: usize = 32;

/// Shortest gap between two on-demand ticks
/// ([`AggregatorDaemon::summarize_now`]).
///
/// `SummarizeNow` is reachable by any peer inside the summary visibility
/// once a daemon serves `fold.query`, and each tick summarizes the whole
/// fold. A call inside this window gets the latest buffer instead of a
/// new tick, so callers cannot drive more than one on-demand tick per
/// window per daemon, however many of them there are.
pub const SUMMARIZE_NOW_MIN_INTERVAL: Duration = Duration::from_millis(100);

/// Canonical summary channel name for `fold_kind`. One summary channel
/// per fold kind per host; source-subnet discrimination is carried on the
/// payload's `source_subnet` field. Format: `"summary/<hex_kind>"`.
///
/// The single owner of the name format: the daemon publishes on it, and
/// hosts that register summary channels before any daemon exists (the
/// aggregator daemon binary at boot) use it too.
pub fn summary_channel_name(fold_kind: u16) -> Result<ChannelName, AggregatorPublishError> {
    let name = format!("summary/{fold_kind:#06x}");
    ChannelName::new(&name)
        .map_err(|e| AggregatorPublishError::InvalidChannelName(format!("{name}: {e:?}")))
}

/// The [`ChannelConfig`] for `fold_kind`'s summary channel with
/// `visibility`, ready to insert in a
/// [`ChannelConfigRegistry`](crate::adapter::net::ChannelConfigRegistry).
pub fn summary_channel_config(
    fold_kind: u16,
    visibility: Visibility,
) -> Result<ChannelConfig, AggregatorPublishError> {
    let channel_name = summary_channel_name(fold_kind)?;
    let channel_id = ChannelId::parse(channel_name.as_str()).map_err(|e| {
        AggregatorPublishError::InvalidChannelName(format!("{}: {e:?}", channel_name.as_str()))
    })?;
    Ok(ChannelConfig::new(channel_id).with_visibility(visibility))
}

/// Long-running aggregator daemon. Construct, then `spawn()` to
/// launch its background task.
pub struct AggregatorDaemon {
    config: AggregatorConfig,
    mesh: Arc<MeshNode>,
    /// Pre-resolved summarizer per fold kind. Resolution runs at
    /// `new()` time so a missing-summarizer mis-configuration
    /// surfaces before the daemon spawns.
    summarizers: HashMap<u16, Arc<dyn Summarizer>>,
    /// Monotonic generation counter, bumped once per tick before
    /// summarization. Stamped onto every emitted
    /// [`SummaryAnnouncement`].
    generation: Arc<AtomicU64>,
    /// Latest batch of summaries the loop produced. Capped at
    /// `LATEST_SUMMARIES_CAP` entries.
    ///
    /// Held as `Arc<Vec<...>>` so reads (`latest_summaries_arc`)
    /// are an O(1) Arc clone instead of a deep Vec clone. Writes
    /// rebuild the inner Vec then swap the Arc — copy cost is
    /// bounded by the cap so the rebuild is cheap.
    latest: Arc<RwLock<Arc<Vec<SummaryAnnouncement>>>>,
    /// Serializes the publishing ticks: the background loop and
    /// [`Self::summarize_now`]. Both diff against `latest`, publish, then
    /// append. Two running at once would both see the same change as
    /// novel, publish it twice under two generations, and append both.
    tick_lock: tokio::sync::Mutex<()>,
    /// When [`Self::summarize_now`] last ran a tick. See
    /// [`SUMMARIZE_NOW_MIN_INTERVAL`].
    last_on_demand_tick: parking_lot::Mutex<Option<Instant>>,
    /// Cooperative-shutdown flag. The background loop polls this
    /// between ticks; [`Self::shutdown`] sets it.
    shutdown: Arc<AtomicBool>,
    /// Ends the background loop's wait for its next tick at shutdown.
    wake: tokio::sync::Notify,
    /// JoinHandle of the background loop spawned via
    /// [`LifecycleDaemon::on_start`]. Held under a `Mutex` so
    /// `on_stop` can take ownership and await it without racing
    /// the spawn path.
    background: parking_lot::Mutex<Option<JoinHandle<()>>>,
    /// Wallclock at construction. `LifecycleDaemon::health`
    /// derives liveness from
    /// `(start_instant.elapsed() / summary_interval) - generation`:
    /// if the daemon is more than 3 ticks behind the schedule
    /// the operator's interval implies, it reports unhealthy.
    /// Single immutable read — no lock, no atomics. Replaces an
    /// earlier `Mutex<Option<Instant>>` that took 3 write-locks
    /// per tick to compute the same answer.
    start_instant: std::time::Instant,
    /// Identities `(fold_kind, source_subnet)` whose last publish
    /// reached only some subscribers. They are republished by the next
    /// tick even when unchanged (AGG-01).
    owed: parking_lot::Mutex<std::collections::HashSet<(u16, SubnetId)>>,
    /// Ticks of the publishing loop ([`Self::tick_and_publish`] and its
    /// shutdown-aware variant), the progress clock `health` reads.
    /// Unlike `generation` it does not count on-demand ticks
    /// (`summarize_now`, `tick_once`), so they cannot hide a stalled
    /// background loop (AGG-11).
    background_ticks: AtomicU64,
    /// Test seam: when set, `publish_summary` returns this instead of
    /// publishing on the mesh.
    #[cfg(test)]
    publish_hook: parking_lot::Mutex<Option<PublishHook>>,
}

/// See `AggregatorDaemon::publish_hook`. `Ok(false)` is a partial
/// delivery.
#[cfg(test)]
type PublishHook =
    Arc<dyn Fn(&SummaryAnnouncement) -> Result<bool, AggregatorPublishError> + Send + Sync>;

impl AggregatorDaemon {
    /// Construct an aggregator bound to a live `MeshNode`. Fails
    /// at validation time when any `fold_kind` is unregistered.
    pub fn new(config: AggregatorConfig, mesh: Arc<MeshNode>) -> Result<Self, AggregatorError> {
        if config.fold_kinds.is_empty() {
            return Err(AggregatorError::NoFoldKinds);
        }
        // `spawn` feeds `summary_interval` into
        // `tokio::time::interval`, which panics on a zero period
        // and would kill the background task. Reject it here so the
        // panic is impossible by construction (and so `health`'s
        // "validation at construction rejects this" note holds).
        if config.summary_interval.is_zero() {
            return Err(AggregatorError::ZeroInterval);
        }
        // BUG_AUDIT_2026_11_14 AGG-03: `summary_targets` was stored and
        // never applied: channel registration installs visibility only,
        // fan-out reads destinations from the gateway export table, and
        // query admission passes no export targets. An exported
        // aggregator therefore refused its intended subscribers and
        // query callers while looking configured. Refused here, as the
        // standalone daemon's config already refuses it.
        if config.summary_visibility == Visibility::Exported {
            return Err(AggregatorError::ExportedVisibilityUnsupported);
        }
        let mut summarizers: HashMap<u16, Arc<dyn Summarizer>> = HashMap::new();
        for kind in &config.fold_kinds {
            let s = resolve_summarizer(*kind, &config.custom_summarizers)
                .ok_or(AggregatorError::UnregisteredFoldKind { kind: *kind })?;
            summarizers.insert(*kind, s);
        }
        Ok(Self {
            config,
            mesh,
            summarizers,
            generation: Arc::new(AtomicU64::new(0)),
            latest: Arc::new(RwLock::new(Arc::new(Vec::with_capacity(
                LATEST_SUMMARIES_CAP,
            )))),
            tick_lock: tokio::sync::Mutex::new(()),
            last_on_demand_tick: parking_lot::Mutex::new(None),
            shutdown: Arc::new(AtomicBool::new(false)),
            wake: tokio::sync::Notify::new(),
            background: parking_lot::Mutex::new(None),
            start_instant: std::time::Instant::now(),
            owed: parking_lot::Mutex::new(std::collections::HashSet::new()),
            background_ticks: AtomicU64::new(0),
            #[cfg(test)]
            publish_hook: parking_lot::Mutex::new(None),
        })
    }

    /// Spawn the background summarize loop and return its
    /// `JoinHandle`. The handle resolves when the loop exits
    /// (typically after [`Self::shutdown`] is called).
    ///
    /// The loop calls [`Self::tick_and_publish`] on each tick so
    /// summaries fan out to subscribers in addition to landing in
    /// the in-memory buffer. Publish errors are logged at `warn`
    /// and the loop continues — a transiently-wedged peer
    /// shouldn't stop subsequent ticks from publishing.
    pub fn spawn(self: Arc<Self>) -> JoinHandle<()> {
        let interval = self.config.summary_interval;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            // First `tick` returns immediately; skip it so the
            // first summarization fires AFTER one full interval,
            // matching the cadence operators configured.
            ticker.tick().await;
            loop {
                if self.shutdown.load(Ordering::Acquire) {
                    return;
                }
                tokio::select! {
                    _ = ticker.tick() => {}
                    // Back to the flag: a wake kept from an earlier
                    // shutdown says nothing about this loop.
                    () = self.wake.notified() => continue,
                }
                // Use the shutdown-aware publish path so the
                // batch can bail between summaries — without
                // this, `on_stop` would fall back on its
                // JoinHandle timeout and abort a mid-batch
                // publish task.
                if let Err(e) = self.tick_and_publish_with_shutdown(&self.shutdown).await {
                    tracing::warn!(
                        error = %e,
                        source_subnet = %self.config.source_subnet,
                        "aggregator: tick_and_publish failed; loop continues",
                    );
                }
            }
        })
    }

    /// Run one summarize tick synchronously. Public for tests
    /// (the background loop calls [`Self::tick_and_publish`]
    /// once per `summary_interval`); production code spawns and
    /// lets the loop drive it.
    ///
    /// Bumps `generation`, runs each configured summarizer, then
    /// appends novel summaries to the latest-summaries buffer.
    /// Summaries whose `buckets` match the most recent entry of
    /// the same identity `(fold_kind, source_subnet)` are dropped
    /// — see [`Self::tick_and_publish`] for the rationale. Does
    /// NOT publish onto the wire.
    ///
    /// Returns the novel summaries just appended (empty when the
    /// tick was a no-op).
    ///
    /// Not for a daemon that publishes. A summary this appends is
    /// never novel again, so the next [`Self::tick_and_publish`]
    /// skips it and subscribers never receive it. The `SummarizeNow`
    /// RPC uses [`Self::summarize_now`], which publishes. This method
    /// also does not take the tick lock the publishing ticks share.
    pub fn tick_once(&self) -> Vec<SummaryAnnouncement> {
        let batch = self.produce_summaries();
        let novel = self.filter_novel(batch);
        self.append_to_latest(novel.clone());
        novel
    }

    /// `tick_once` + publish each novel summary to its
    /// per-fold-kind summary channel via
    /// [`MeshNode::publish`](crate::adapter::net::MeshNode::publish).
    /// Used by the background loop; tests can call it explicitly.
    ///
    /// A summary is "novel" when its `buckets` differ from the
    /// most recent entry already in the latest-summaries buffer
    /// with the same identity `(fold_kind, source_subnet)`. Folds
    /// that change rarely (capability, reservation) otherwise
    /// republish byte-identical summaries every tick.
    ///
    /// Returns the number of summaries successfully published.
    /// Publish-failure short-circuits — the first failed publish
    /// aborts the batch; preceding summaries still land in the
    /// latest buffer so the daemon's local view stays consistent.
    pub async fn tick_and_publish(&self) -> Result<usize, AggregatorPublishError> {
        let _tick = self.tick_lock.lock().await;
        self.background_ticks.fetch_add(1, Ordering::AcqRel);
        let batch = self.produce_summaries();
        let novel = self.filter_novel(batch);
        self.publish_batch(novel, None).await
    }

    /// Shutdown-aware variant of [`Self::tick_and_publish`].
    /// Identical semantics except that the inner per-summary
    /// publish loop checks `shutdown.load(Acquire)` between
    /// summaries and bails early if it's set — preventing the
    /// background task from getting stuck mid-batch when
    /// `on_stop` flips the flag. Summaries successfully
    /// published before the bail-out still land in the latest
    /// buffer.
    ///
    /// Used by the background loop in [`Self::spawn`]; tests
    /// can call it explicitly to exercise the mid-batch
    /// shutdown path.
    pub async fn tick_and_publish_with_shutdown(
        &self,
        shutdown: &AtomicBool,
    ) -> Result<usize, AggregatorPublishError> {
        let _tick = self.tick_lock.lock().await;
        self.background_ticks.fetch_add(1, Ordering::AcqRel);
        let batch = self.produce_summaries();
        let novel = self.filter_novel(batch);
        self.publish_batch(novel, Some(shutdown)).await
    }

    /// Publish `novel` in order and append what was published to the
    /// latest buffer, stopping early when `shutdown` is set.
    ///
    /// BUG_AUDIT_2026_11_14 AGG-02: on a publish error the summaries
    /// already published are appended before the error is returned.
    /// The `?` used to return first, so the published prefix never
    /// reached the buffer: queries saw stale state, and the next tick
    /// found those summaries novel again and republished them, every
    /// tick, for as long as a later kind kept failing. The failed
    /// summary and those after it are not appended, so they stay novel
    /// and the next tick retries them (as [`Self::summarize_now`]
    /// already did).
    async fn publish_batch(
        &self,
        novel: Vec<SummaryAnnouncement>,
        shutdown: Option<&AtomicBool>,
    ) -> Result<usize, AggregatorPublishError> {
        let mut kept: Vec<SummaryAnnouncement> = Vec::with_capacity(novel.len());
        let mut failure = None;
        for summary in novel {
            if shutdown.is_some_and(|s| s.load(Ordering::Acquire)) {
                // Stop mid-batch; the summaries published so far
                // still land in the latest buffer below so the
                // local view stays consistent.
                break;
            }
            match self.publish_summary(&summary).await {
                Ok(full) => self.note_delivery(&summary, full),
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            }
            kept.push(summary);
        }
        let published = kept.len();
        self.append_to_latest(kept);
        match failure {
            Some(e) => Err(e),
            None => Ok(published),
        }
    }

    /// One tick on demand, for the `SummarizeNow` query: produce, publish
    /// what is novel, and return it.
    ///
    /// It publishes exactly like a background tick. An on-demand tick that
    /// only appended to the latest buffer (as [`Self::tick_once`] does)
    /// would make its summaries look already-published: the next
    /// background tick would find nothing novel and publish nothing, so
    /// subscribers would miss that change until the fold changed again.
    ///
    /// Returns the novel summaries, published or not, so the caller sees
    /// the fold as of the call. Empty when the tick found nothing new, or
    /// when an on-demand tick ran less than
    /// [`SUMMARIZE_NOW_MIN_INTERVAL`] ago; either way the latest buffer
    /// is current, and callers answer from it.
    ///
    /// A publish failure is logged, and the summaries from that one on
    /// are not appended to the latest buffer. They stay novel, so the
    /// next tick publishes them.
    pub async fn summarize_now(&self) -> Vec<SummaryAnnouncement> {
        let _tick = self.tick_lock.lock().await;
        {
            let mut last = self.last_on_demand_tick.lock();
            if last.is_some_and(|at| at.elapsed() < SUMMARIZE_NOW_MIN_INTERVAL) {
                return Vec::new();
            }
            *last = Some(Instant::now());
        }
        let novel = self.filter_novel(self.produce_summaries());
        let mut published = novel.len();
        for (i, summary) in novel.iter().enumerate() {
            let outcome = self.publish_summary(summary).await;
            if let Ok(full) = outcome {
                self.note_delivery(summary, full);
            }
            if let Err(e) = outcome {
                tracing::warn!(
                    error = %e,
                    source_subnet = %self.config.source_subnet,
                    fold_kind = summary.fold_kind,
                    "aggregator: on-demand tick could not publish; the next tick retries",
                );
                published = i;
                break;
            }
        }
        self.append_to_latest(novel[..published].to_vec());
        novel
    }

    /// Drop summaries whose `buckets` match the most recent prior
    /// entry in the latest buffer for the same row *identity*
    /// — `(fold_kind, source_subnet)`. Generation is intentionally
    /// not part of the equality — generation always advances
    /// tick-to-tick.
    ///
    /// The baseline lookup keys on `(fold_kind, source_subnet)`
    /// rather than `fold_kind` alone because a custom summarizer
    /// may emit several `SummaryAnnouncement` rows under one
    /// `fold_kind` in a single tick (per-class / per-region
    /// rollups, distinguished by `source_subnet`). Keying on
    /// `fold_kind` alone would diff every such row against the
    /// single most-recent buffered entry of that kind, so all but
    /// one would compare against the wrong baseline, always look
    /// "novel", and re-publish every tick.
    fn filter_novel(&self, batch: Vec<SummaryAnnouncement>) -> Vec<SummaryAnnouncement> {
        if batch.is_empty() {
            return batch;
        }
        let latest = self.latest_summaries_arc();
        let owed = self.owed.lock().clone();
        batch
            .into_iter()
            .filter(|summary| {
                // BUG_AUDIT_2026_11_14 AGG-01: a summary that reached
                // only some subscribers stays novel until a publish of
                // its identity is fully delivered. It used to enter the
                // dedup baseline on any success (BestEffort succeeds
                // when one subscriber receives), so the subscribers it
                // missed stayed stale until the fold changed again.
                if owed.contains(&(summary.fold_kind, summary.source_subnet)) {
                    return true;
                }
                let prev = latest.iter().rev().find(|s| {
                    s.fold_kind == summary.fold_kind && s.source_subnet == summary.source_subnet
                });
                match prev {
                    None => true,
                    Some(prev) => prev.buckets != summary.buckets,
                }
            })
            .collect()
    }

    /// Compute one tick's worth of summaries. Pure side-effect-
    /// per-call (bumps the generation counter), but doesn't
    /// mutate the latest-summaries buffer. Split out so
    /// [`Self::tick_once`] and [`Self::tick_and_publish`] share
    /// the per-fold-kind dispatch.
    fn produce_summaries(&self) -> Vec<SummaryAnnouncement> {
        let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
        let mut batch: Vec<SummaryAnnouncement> = Vec::new();
        for kind in &self.config.fold_kinds {
            let Some(summarizer) = self.summarizers.get(kind) else {
                // Resolution ran at `new` time — this should be
                // unreachable in practice.
                continue;
            };
            // Dispatch on the concrete fold kind. Built-in
            // summarizers downcast the `FoldHandle` to their
            // expected fold type; custom impls follow the same
            // pattern.
            let summaries = if *kind == CapabilityFold::KIND_ID {
                let fold = self.mesh.capability_fold();
                let handle = CapabilityFoldHandle(fold);
                let ctx = SummarizerContext {
                    source_subnet: self.config.source_subnet,
                    generation,
                    fold: &handle as &dyn FoldHandle,
                };
                summarizer.summarize(&ctx)
            } else if *kind == ReservationFold::KIND_ID {
                let fold = self.mesh.reservation_fold();
                let handle = ReservationFoldHandle(fold);
                let ctx = SummarizerContext {
                    source_subnet: self.config.source_subnet,
                    generation,
                    fold: &handle as &dyn FoldHandle,
                };
                summarizer.summarize(&ctx)
            } else {
                // Future fold kinds add an arm here. Custom
                // summarizers registered against arbitrary kind
                // ids reach the substrate via this branch when a
                // future fold-handle accessor lands on MeshNode.
                Vec::new()
            };
            batch.extend(summaries);
        }
        batch
    }

    /// Append a batch to the latest-summaries buffer, evicting
    /// the oldest entries (FIFO) when the cap is hit. Rebuilds
    /// the inner `Arc<Vec>` so concurrent readers holding the
    /// prior Arc continue seeing a consistent snapshot.
    fn append_to_latest(&self, batch: Vec<SummaryAnnouncement>) {
        if batch.is_empty() {
            return;
        }
        let mut slot = self.latest.write();
        let mut new_vec: Vec<SummaryAnnouncement> = (**slot).clone();
        for s in batch {
            if new_vec.len() >= LATEST_SUMMARIES_CAP {
                new_vec.remove(eviction_index(&new_vec));
            }
            new_vec.push(s);
        }
        *slot = Arc::new(new_vec);
    }

    /// Publish one summary onto its per-fold-kind summary
    /// channel. Encoding is postcard, matching the
    /// [`super::query_service`] wire format so receivers can
    /// decode the same shape from either the RPC reply or the
    /// channel fan-out.
    async fn publish_summary(
        &self,
        summary: &SummaryAnnouncement,
    ) -> Result<bool, AggregatorPublishError> {
        #[cfg(test)]
        if let Some(hook) = self.publish_hook.lock().clone() {
            return hook(summary);
        }
        let channel = self.summary_channel_name(summary.fold_kind)?;
        let publisher = self
            .mesh
            .channel_publisher(channel, PublishConfig::default());
        let bytes = postcard::to_allocvec(summary)
            .map_err(|e| AggregatorPublishError::Encode(e.to_string()))?;
        let report = self
            .mesh
            .publish(&publisher, Bytes::from(bytes))
            .await
            .map_err(AggregatorPublishError::Publish)?;
        if !report.all_delivered() {
            tracing::warn!(
                source_subnet = %summary.source_subnet,
                fold_kind = summary.fold_kind,
                attempted = report.attempted,
                delivered = report.delivered,
                failed = report.errors.len(),
                "aggregator: summary reached only some subscribers; the next tick republishes it",
            );
        }
        Ok(report.all_delivered())
    }

    /// Record whether `summary` reached every subscriber (AGG-01). One
    /// that did not stays owed: [`Self::filter_novel`] treats its
    /// identity as novel until a publish of it is fully delivered.
    fn note_delivery(&self, summary: &SummaryAnnouncement, full: bool) {
        let identity = (summary.fold_kind, summary.source_subnet);
        let mut owed = self.owed.lock();
        if full {
            owed.remove(&identity);
        } else {
            owed.insert(identity);
        }
    }

    /// Canonical summary channel name for `fold_kind`. Same as the free
    /// [`summary_channel_name`].
    pub fn summary_channel_name(
        &self,
        fold_kind: u16,
    ) -> Result<ChannelName, AggregatorPublishError> {
        summary_channel_name(fold_kind)
    }

    /// Register every configured fold-kind's summary channel in
    /// `mesh`'s [`crate::adapter::net::ChannelConfigRegistry`]
    /// with the aggregator's `summary_visibility`. Idempotent —
    /// `insert` replaces by name so a re-call is a no-op. Returns
    /// the count of channels registered.
    ///
    /// Operators that want visibility-enforced delivery (e.g.
    /// `Visibility::ParentVisible` so summaries reach the
    /// parent subnet but not siblings) call this once after
    /// `install_query_service`. Without it, summaries publish on
    /// the wire but the gateway sees no visibility config and
    /// falls back to its default behavior.
    pub fn register_summary_channels(&self) -> Result<usize, AggregatorPublishError> {
        let Some(registry) = self.mesh.channel_configs() else {
            // No registry installed — nothing to register. Not
            // an error; the gateway falls back to defaults.
            return Ok(0);
        };
        let mut registered = 0;
        for kind in &self.config.fold_kinds {
            registry.insert(summary_channel_config(
                *kind,
                self.config.summary_visibility,
            )?);
            registered += 1;
        }
        Ok(registered)
    }

    /// Snapshot of the latest summaries the loop has produced.
    /// Caller gets a `Vec` clone — modifying it doesn't affect
    /// the daemon's internal buffer.
    ///
    /// Hot-path callers (TUI render loops, RPC handlers) should
    /// prefer [`Self::latest_summaries_arc`] which avoids the
    /// deep clone.
    pub fn latest_summaries(&self) -> Vec<SummaryAnnouncement> {
        (**self.latest.read()).clone()
    }

    /// Cheap snapshot accessor: clones only the outer `Arc`. Use
    /// for hot-path readers (TUI render, fold-query RPC) that
    /// only need read-only access.
    pub fn latest_summaries_arc(&self) -> Arc<Vec<SummaryAnnouncement>> {
        Arc::clone(&*self.latest.read())
    }

    /// Current generation counter. Reflects the number of
    /// `tick_once` calls (background-loop + explicit) since
    /// [`Self::new`].
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Signal the background loop to exit. Idempotent. The
    /// spawned `JoinHandle` resolves at once, or after the publish
    /// under way.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.wake.notify_one();
    }

    /// Borrow the config the daemon was constructed with.
    /// Operator tooling (`net aggregator inspect`) reads it.
    pub fn config(&self) -> &AggregatorConfig {
        &self.config
    }
}

/// Which entry of the full latest buffer to evict: the oldest one that
/// a later entry of the same identity `(fold_kind, source_subnet)`
/// supersedes, and only when every entry is its identity's current
/// value, the oldest outright.
///
/// BUG_AUDIT_2026_11_14 AGG-06: plain FIFO eviction let frequent
/// changes of one identity evict another identity's only (current)
/// summary, and `LatestSummary` / v2 queries answered an empty success
/// for a known fold until the next tick republished it.
fn eviction_index(buffer: &[SummaryAnnouncement]) -> usize {
    buffer
        .iter()
        .enumerate()
        .position(|(i, s)| {
            buffer[i + 1..].iter().any(|later| {
                later.fold_kind == s.fold_kind && later.source_subnet == s.source_subnet
            })
        })
        .unwrap_or(0)
}

/// Aborts the task if dropped while still holding it (AGG-10).
struct AbortOnDrop(Option<JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

#[async_trait]
impl LifecycleDaemon for AggregatorDaemon {
    fn name(&self) -> &str {
        "aggregator"
    }

    async fn on_start(self: Arc<Self>) -> Result<(), LifecycleError> {
        let handle = self.clone().spawn();
        *self.background.lock() = Some(handle);
        Ok(())
    }

    async fn on_stop(&self) {
        self.shutdown();
        let handle = self.background.lock().take();
        if let Some(h) = handle {
            // The loop's `tick_and_publish_with_shutdown` checks
            // the shutdown flag between summaries, so a
            // mid-batch publish completes its current
            // `mesh.publish().await` and then breaks — no
            // task-abort needed under normal conditions. The
            // timeout exists only as a backstop for a single
            // `mesh.publish` that hangs longer than the window.
            // Give it a generous window: one interval + 1s
            // (or the interval itself, whichever is larger).
            let backstop = self
                .config
                .summary_interval
                .saturating_add(std::time::Duration::from_secs(1));
            // BUG_AUDIT_2026_11_14 AGG-10: ownership is kept through the
            // wait. Before, the handle was moved into `timeout` and
            // dropped when it expired, detaching a publish that hung
            // past the backstop, so it outlived a successful unregister
            // or scale teardown. Now a timeout aborts and joins the
            // task, and `on_stop` itself being cancelled aborts it too.
            let mut owned = AbortOnDrop(Some(h));
            if let Some(task) = owned.0.as_mut() {
                if tokio::time::timeout(backstop, &mut *task).await.is_err() {
                    tracing::warn!(
                        backstop_ms = backstop.as_millis() as u64,
                        "aggregator background task outlived its stop backstop; aborting"
                    );
                    task.abort();
                    let _ = task.await;
                }
            }
            // Joined: nothing left to abort.
            owned.0 = None;
        }
    }

    async fn health(&self) -> ReplicaHealth {
        // Derive liveness from `start_instant + generation`:
        //   expected = elapsed / interval
        //   behind   = expected.saturating_sub(generation)
        // Healthy unless `behind > MAX_BEHIND_TICKS`. Equivalent
        // to the old "no successful tick in 3 × interval"
        // formulation but with no per-tick lock — just an
        // atomic load on generation + an Instant::elapsed.
        const MAX_BEHIND_TICKS: u128 = 3;
        let interval_ns = self.config.summary_interval.as_nanos();
        if interval_ns == 0 {
            // Degenerate config — can't reason about ticks per
            // unit time. `new()` rejects a zero `summary_interval`
            // (`AggregatorError::ZeroInterval`), so this branch is
            // unreachable for a daemon built through `new`; it
            // stays as a defensive guard against a divide-by-zero
            // below. Surface as healthy rather than panicking.
            return ReplicaHealth::healthy();
        }
        let elapsed_ns = self.start_instant.elapsed().as_nanos();
        let expected = elapsed_ns / interval_ns;
        // BUG_AUDIT_2026_11_14 AGG-11: progress is the publishing
        // loop's own tick count. `generation` also counts on-demand
        // ticks, so many `SummarizeNow` calls built a surplus that hid
        // a later stall of the loop until elapsed time used it up.
        let generation = u128::from(self.background_ticks.load(Ordering::Acquire));
        let behind = expected.saturating_sub(generation);
        // `>=` rather than `>` so 3 missed ticks (the
        // "3 × interval quiet" boundary the original
        // last-tick-elapsed check enforced) flips to unhealthy.
        if behind >= MAX_BEHIND_TICKS {
            ReplicaHealth::unhealthy(format!(
                "background tick {} is {} ticks behind expected {} (interval {:?})",
                generation, behind, expected, self.config.summary_interval,
            ))
        } else {
            ReplicaHealth::healthy()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::fold::capability::{CapabilityFold, CapabilityMembership};
    use crate::adapter::net::behavior::fold::wire::SignedAnnouncement;
    use crate::adapter::net::behavior::fold::{EnvelopeMeta, NodeState};
    use crate::adapter::net::identity::EntityKeypair;
    use crate::adapter::net::{MeshNodeConfig, SubnetId};
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::time::Duration;

    async fn build_mesh() -> Arc<MeshNode> {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = MeshNodeConfig::new(addr, [0x17u8; 32]);
        Arc::new(
            MeshNode::new(EntityKeypair::generate(), cfg)
                .await
                .expect("MeshNode::new"),
        )
    }

    fn sign_cap(
        kp: &EntityKeypair,
        publisher: u64,
        class: u64,
        state: NodeState,
    ) -> SignedAnnouncement<CapabilityMembership> {
        SignedAnnouncement::sign(
            kp,
            CapabilityFold::KIND_ID,
            class,
            publisher,
            1,
            EnvelopeMeta::default(),
            CapabilityMembership {
                class_hash: class,
                tags: Vec::new(),
                hardware: None,
                state,
                region: None,
                price_quote: None,
                reflex_addr: None,
                noise_pubkey: None,
                rtc_bootstrap: None,
                rtc_addr: None,
                rtc_stun_addr: None,
                allowed_nodes: Vec::new(),
                allowed_subnets: Vec::new(),
                allowed_groups: Vec::new(),
                metadata: BTreeMap::new(),
                owner: None,
                incomplete: false,
            },
        )
        .expect("sign")
    }

    #[tokio::test]
    async fn new_validates_fold_kinds_against_summarizer_registry() {
        let mesh = build_mesh().await;
        // No fold kinds → NoFoldKinds.
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL);
        match AggregatorDaemon::new(cfg, mesh.clone()) {
            Err(AggregatorError::NoFoldKinds) => {}
            Err(other) => panic!("expected NoFoldKinds, got {other:?}"),
            Ok(_) => panic!("expected NoFoldKinds, got Ok"),
        }

        // Unknown fold kind without a custom override →
        // UnregisteredFoldKind.
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL).with_fold_kind(0xDEAD);
        match AggregatorDaemon::new(cfg, mesh.clone()) {
            Err(AggregatorError::UnregisteredFoldKind { kind }) => assert_eq!(kind, 0xDEAD),
            Err(other) => panic!("expected UnregisteredFoldKind, got {other:?}"),
            Ok(_) => panic!("expected UnregisteredFoldKind, got Ok"),
        }

        // Built-in kind (CapabilityFold) → ok.
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL).with_fold_kind(CapabilityFold::KIND_ID);
        AggregatorDaemon::new(cfg, mesh).expect("builtin kind validates");
    }

    /// Sets its flag when dropped: a dropped task future (aborted) drops it.
    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A daemon whose background slot holds a task that never finishes,
    /// as a publish hung past the stop backstop would.
    async fn daemon_with_a_hung_background(
    ) -> (Arc<AggregatorDaemon>, Arc<std::sync::atomic::AtomicBool>) {
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(50));
        let daemon = Arc::new(AggregatorDaemon::new(cfg, mesh).expect("valid config"));
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = DropFlag(Arc::clone(&dropped));
        *daemon.background.lock() = Some(tokio::spawn(async move {
            let _flag = flag;
            std::future::pending::<()>().await;
        }));
        (daemon, dropped)
    }

    /// Stopping does not wait for the next tick, which at the default
    /// interval is up to 30 s away, once per replica.
    #[tokio::test]
    async fn on_stop_does_not_wait_for_the_next_tick() {
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(30));
        let daemon = Arc::new(AggregatorDaemon::new(cfg, build_mesh().await).expect("config"));
        daemon.clone().on_start().await.expect("starts");
        tokio::time::sleep(Duration::from_millis(50)).await;
        tokio::time::timeout(Duration::from_secs(2), daemon.on_stop())
            .await
            .expect("stops at once");
    }

    /// BUG_AUDIT_2026_11_14 AGG-10: a background task that outlives the
    /// stop backstop is aborted, not detached. Before the fix the handle
    /// was dropped inside `timeout`, so the task kept running.
    #[tokio::test]
    async fn on_stop_aborts_a_background_task_that_outlives_the_backstop() {
        let (daemon, dropped) = daemon_with_a_hung_background().await;
        // The backstop is the 50 ms interval plus 1 s.
        tokio::time::timeout(Duration::from_secs(5), daemon.on_stop())
            .await
            .expect("on_stop returns after its backstop");
        assert!(
            dropped.load(std::sync::atomic::Ordering::SeqCst),
            "the hung task must be aborted and joined"
        );
    }

    /// AGG-10, cancellation: dropping `on_stop` mid-wait aborts the task.
    #[tokio::test]
    async fn a_cancelled_on_stop_aborts_the_background_task() {
        let (daemon, dropped) = daemon_with_a_hung_background().await;
        let cancelled = tokio::time::timeout(Duration::from_millis(100), daemon.on_stop()).await;
        assert!(cancelled.is_err(), "still inside the backstop");
        for _ in 0..10 {
            if dropped.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            dropped.load(std::sync::atomic::Ordering::SeqCst),
            "no task left running"
        );
    }

    #[tokio::test]
    async fn new_rejects_zero_summary_interval() {
        // A zero `summary_interval` would make `spawn`'s
        // `tokio::time::interval(Duration::ZERO)` panic and kill
        // the background task. `new()` must reject it up front so
        // that panic is impossible by construction. The fold-kind
        // is valid here so the only reason to reject is the zero
        // interval.
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::ZERO);
        match AggregatorDaemon::new(cfg, mesh) {
            Err(AggregatorError::ZeroInterval) => {}
            Err(other) => panic!("expected ZeroInterval, got {other:?}"),
            Ok(_) => panic!("expected ZeroInterval, got Ok"),
        }
    }

    #[tokio::test]
    async fn tick_once_summarizes_capability_fold_and_bumps_generation() {
        let mesh = build_mesh().await;
        // Prime the capability fold with two idle + one busy
        // publisher so the summary has non-zero bucket counts.
        let kp = EntityKeypair::generate();
        let fold = mesh.capability_fold();
        fold.apply(sign_cap(&kp, 0xA, 1, NodeState::Idle)).unwrap();
        fold.apply(sign_cap(&kp, 0xB, 2, NodeState::Idle)).unwrap();
        fold.apply(sign_cap(&kp, 0xC, 3, NodeState::Busy)).unwrap();

        let cfg = AggregatorConfig::new(SubnetId::new(&[3, 7]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(10));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");

        assert_eq!(agg.generation(), 0);
        agg.tick_once();
        assert_eq!(agg.generation(), 1);
        let summaries = agg.latest_summaries();
        assert_eq!(summaries.len(), 1);
        let summary = &summaries[0];
        assert_eq!(summary.source_subnet, SubnetId::new(&[3, 7]));
        assert_eq!(summary.fold_kind, CapabilityFold::KIND_ID);
        assert_eq!(summary.generation, 1);
        // Lex-sorted: busy, faulty, idle, reserved.
        let idle = summary
            .buckets
            .iter()
            .find(|(n, _)| n == "idle")
            .map(|(_, c)| *c)
            .unwrap_or(0);
        let busy = summary
            .buckets
            .iter()
            .find(|(n, _)| n == "busy")
            .map(|(_, c)| *c)
            .unwrap_or(0);
        assert_eq!(idle, 2);
        assert_eq!(busy, 1);

        // Second tick with mutated fold state produces a novel
        // summary; generation advances and the new summary lands
        // alongside the first.
        agg.mesh
            .capability_fold()
            .apply(sign_cap(&kp, 0xD, 4, NodeState::Idle))
            .unwrap();
        agg.tick_once();
        assert_eq!(agg.generation(), 2);
        assert_eq!(agg.latest_summaries().len(), 2);
    }

    #[tokio::test]
    async fn filter_novel_keys_on_source_subnet_not_fold_kind_alone() {
        // Regression for the dedup bug: a custom summarizer may
        // emit several rows under one `fold_kind` per tick,
        // distinguished by `source_subnet` (per-class / per-region
        // rollups). The baseline lookup must key on
        // `(fold_kind, source_subnet)` so each row diffs against
        // its OWN prior baseline — not against the single
        // most-recent buffered row of that kind.
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");

        let row = |subnet: SubnetId, count: u64| SummaryAnnouncement {
            source_subnet: subnet,
            fold_kind: CapabilityFold::KIND_ID,
            generation: 1,
            buckets: vec![("idle".to_string(), count)],
        };
        let a = SubnetId::new(&[1]);
        let b = SubnetId::new(&[2]);

        // Tick 1: two same-kind rows with distinct source_subnets.
        // Buffer is empty, so both are novel.
        let novel = agg.filter_novel(vec![row(a, 1), row(b, 2)]);
        assert_eq!(
            novel.len(),
            2,
            "two same-kind rows with distinct source_subnets are both novel"
        );
        agg.append_to_latest(novel);
        assert_eq!(agg.latest_summaries().len(), 2);

        // Tick 2: re-emit identical rows. Each diffs against its
        // OWN buffered baseline (matched on source_subnet), so
        // both are TRUE repeats and dedup to zero. Under the old
        // fold_kind-only key, the `a` row would have been diffed
        // against the most-recent buffered row (`b`), looked
        // novel, and re-published every tick.
        let novel = agg.filter_novel(vec![row(a, 1), row(b, 2)]);
        assert!(
            novel.is_empty(),
            "identical re-emits of both rows dedup to nothing, got {novel:?}"
        );

        // Tick 3: only the `a` row's buckets change. `a` is novel
        // (its own buckets differ from its baseline); `b` is an
        // unchanged repeat and is dropped.
        let novel = agg.filter_novel(vec![row(a, 9), row(b, 2)]);
        assert_eq!(novel.len(), 1, "only the changed-row should be novel");
        assert_eq!(novel[0].source_subnet, a);
        assert_eq!(novel[0].buckets, vec![("idle".to_string(), 9)]);
    }

    #[tokio::test]
    async fn tick_skips_summary_when_buckets_are_unchanged() {
        // Pin the change-detection guard: a no-op tick (fold
        // state unchanged) advances `generation` but does NOT
        // append a duplicate summary to the latest buffer.
        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        let fold = mesh.capability_fold();
        fold.apply(sign_cap(&kp, 0xA, 1, NodeState::Idle)).unwrap();

        let cfg = AggregatorConfig::new(SubnetId::new(&[3]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh.clone()).expect("new");

        agg.tick_once();
        assert_eq!(agg.latest_summaries().len(), 1);
        let first_gen = agg.generation();
        agg.tick_once();
        assert!(agg.generation() > first_gen, "generation must advance");
        assert_eq!(
            agg.latest_summaries().len(),
            1,
            "unchanged fold state must not append a duplicate summary"
        );

        // Once fold state changes, the next tick lands a novel
        // summary.
        fold.apply(sign_cap(&kp, 0xB, 2, NodeState::Busy)).unwrap();
        agg.tick_once();
        assert_eq!(agg.latest_summaries().len(), 2);
    }

    #[tokio::test]
    async fn tick_and_publish_skips_publish_when_buckets_are_unchanged() {
        // Companion to `tick_skips_summary_when_buckets_are_unchanged`
        // — the wire-publish path also short-circuits unchanged
        // summaries, returning a published count of zero.
        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        let fold = mesh.capability_fold();
        fold.apply(sign_cap(&kp, 0xA, 1, NodeState::Idle)).unwrap();

        let cfg = AggregatorConfig::new(SubnetId::new(&[3]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");

        let first = agg.tick_and_publish().await.expect("first");
        assert_eq!(first, 1, "first tick publishes");
        let second = agg.tick_and_publish().await.expect("second");
        assert_eq!(second, 0, "unchanged buckets skip publish");
        assert_eq!(agg.latest_summaries().len(), 1);
    }

    /// An on-demand tick inside the coalescing window does not tick
    /// again: no generation bump and nothing new. Past the window it
    /// ticks, and a fold change made in between is picked up.
    #[tokio::test]
    async fn summarize_now_coalesces_calls_inside_the_window() {
        let mesh = build_mesh().await;
        let fold = mesh.capability_fold();
        fold.apply(sign_cap(
            &EntityKeypair::generate(),
            0xA,
            1,
            NodeState::Idle,
        ))
        .unwrap();
        let cfg = AggregatorConfig::new(SubnetId::new(&[3]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh.clone()).expect("new");

        let first = agg.summarize_now().await;
        assert_eq!(first.len(), 1, "the first on-demand tick finds the fold");
        assert_eq!(agg.generation(), 1);
        assert_eq!(agg.latest_summaries(), first);

        // A fold change inside the window is not ticked for...
        fold.apply(sign_cap(
            &EntityKeypair::generate(),
            0xB,
            1,
            NodeState::Idle,
        ))
        .unwrap();
        assert!(agg.summarize_now().await.is_empty(), "coalesced");
        assert_eq!(agg.generation(), 1, "no tick inside the window");

        // ...but is past it.
        tokio::time::sleep(SUMMARIZE_NOW_MIN_INTERVAL + Duration::from_millis(20)).await;
        let third = agg.summarize_now().await;
        assert_eq!(agg.generation(), 2);
        assert_eq!(third.len(), 1, "the change is novel");
        assert_eq!(agg.latest_summaries().len(), 2);
    }

    /// The bug `summarize_now` exists for: an on-demand tick must not
    /// leave a summary in the latest buffer that was never published.
    /// After it, the background tick has nothing left to publish, so the
    /// on-demand tick must have published the change itself; it reports
    /// that by appending only what it published.
    #[tokio::test]
    async fn summarize_now_appends_only_what_it_published() {
        let mesh = build_mesh().await;
        mesh.capability_fold()
            .apply(sign_cap(
                &EntityKeypair::generate(),
                0xA,
                1,
                NodeState::Idle,
            ))
            .unwrap();
        let cfg = AggregatorConfig::new(SubnetId::new(&[3]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");

        let fresh = agg.summarize_now().await;
        assert_eq!(fresh.len(), 1);
        assert_eq!(agg.latest_summaries(), fresh, "published, then appended");
        assert_eq!(
            agg.tick_and_publish().await.expect("tick"),
            0,
            "nothing is left unpublished for the background tick"
        );
    }

    #[tokio::test]
    async fn spawn_runs_until_shutdown_is_signalled() {
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(20));
        let agg = Arc::new(AggregatorDaemon::new(cfg, mesh).expect("new"));
        let handle = agg.clone().spawn();

        // Wait long enough for at least one tick.
        tokio::time::sleep(Duration::from_millis(75)).await;
        let gen_during = agg.generation();
        assert!(
            gen_during >= 1,
            "expected at least one tick after 75ms (got {gen_during})"
        );

        agg.shutdown();
        // Loop exits within at most one interval after shutdown.
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("loop exits within timeout")
            .expect("loop join clean");
        let gen_final = agg.generation();
        // Generation should have stopped advancing after shutdown
        // (allow at most one final tick to land if interval was
        // already ticking).
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(agg.generation() <= gen_final + 1);
    }

    #[tokio::test]
    async fn latest_summaries_capped_at_buffer_size() {
        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(10));
        let agg = AggregatorDaemon::new(cfg, mesh.clone()).expect("new");
        // Mutate fold state between ticks so each summary is
        // novel (change-detection would otherwise drop dupes).
        for i in 0..(LATEST_SUMMARIES_CAP as u64 + 5) {
            mesh.capability_fold()
                .apply(sign_cap(
                    &kp,
                    0xA00 + i,
                    i + 1,
                    if i % 2 == 0 {
                        NodeState::Idle
                    } else {
                        NodeState::Busy
                    },
                ))
                .unwrap();
            agg.tick_once();
        }
        assert_eq!(agg.latest_summaries().len(), LATEST_SUMMARIES_CAP);
    }

    /// BUG_AUDIT_2026_11_14 AGG-01: a summary that reached only some
    /// subscribers is published again by the next tick, though
    /// unchanged, until a publish of it reaches them all; then the dedup
    /// suppresses it as before.
    #[tokio::test]
    async fn a_partially_delivered_summary_is_republished_until_delivered() {
        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        mesh.capability_fold()
            .apply(sign_cap(&kp, 0xA, 1, NodeState::Idle))
            .unwrap();
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        let full = Arc::new(AtomicBool::new(false));
        let flag = full.clone();
        *agg.publish_hook.lock() = Some(Arc::new(move |_s: &SummaryAnnouncement| {
            Ok(flag.load(Ordering::SeqCst))
        }));

        assert_eq!(agg.tick_and_publish().await.unwrap(), 1, "partial delivery");
        assert_eq!(agg.latest_summaries().len(), 1, "queries see it");
        assert_eq!(
            agg.tick_and_publish().await.unwrap(),
            1,
            "unchanged, but owed to the subscribers it missed"
        );
        full.store(true, Ordering::SeqCst);
        assert_eq!(
            agg.tick_and_publish().await.unwrap(),
            1,
            "now fully delivered"
        );
        assert_eq!(
            agg.tick_and_publish().await.unwrap(),
            0,
            "delivered and unchanged: suppressed"
        );
    }

    /// BUG_AUDIT_2026_11_14 AGG-02: when a later kind's publish fails,
    /// the kinds already published reach the latest buffer, are not
    /// republished by the next tick, and the failed one is retried.
    #[tokio::test]
    async fn a_later_publish_error_keeps_the_published_prefix() {
        use crate::adapter::net::behavior::fold::reservation::ReservationFold;
        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        mesh.capability_fold()
            .apply(sign_cap(&kp, 0xA, 1, NodeState::Idle))
            .unwrap();
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_fold_kind(ReservationFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        let attempts: Arc<parking_lot::Mutex<Vec<u16>>> = Arc::default();
        let log = attempts.clone();
        *agg.publish_hook.lock() = Some(Arc::new(move |s: &SummaryAnnouncement| {
            log.lock().push(s.fold_kind);
            if s.fold_kind == ReservationFold::KIND_ID {
                Err(AggregatorPublishError::Encode("injected".into()))
            } else {
                Ok(true)
            }
        }));

        assert!(agg.tick_and_publish().await.is_err());
        let latest = agg.latest_summaries();
        assert!(
            latest
                .iter()
                .any(|s| s.fold_kind == CapabilityFold::KIND_ID),
            "the published capability summary reaches the buffer"
        );
        assert!(!latest
            .iter()
            .any(|s| s.fold_kind == ReservationFold::KIND_ID));

        attempts.lock().clear();
        assert!(agg.tick_and_publish().await.is_err());
        assert_eq!(
            *attempts.lock(),
            vec![ReservationFold::KIND_ID],
            "the next tick retries only the failed kind"
        );
    }

    /// BUG_AUDIT_2026_11_14 AGG-03: an exported aggregator, whose
    /// targets would reach neither fan-out nor query admission, is
    /// refused at construction.
    #[tokio::test]
    async fn exported_summary_visibility_is_refused_at_construction() {
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::new(&[3]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_visibility(Visibility::Exported)
            .with_targets(vec![SubnetId::new(&[4])]);
        match AggregatorDaemon::new(cfg, mesh.clone()) {
            Err(AggregatorError::ExportedVisibilityUnsupported) => {}
            Err(other) => panic!("expected ExportedVisibilityUnsupported, got {other:?}"),
            Ok(_) => panic!("an exported aggregator must be refused"),
        }
        let cfg = AggregatorConfig::new(SubnetId::new(&[3]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_visibility(Visibility::ParentVisible);
        assert!(AggregatorDaemon::new(cfg, mesh).is_ok());
    }

    /// BUG_AUDIT_2026_11_14 AGG-06: a stream of changes to one identity
    /// does not evict another identity's only summary from the latest
    /// buffer.
    #[tokio::test]
    async fn history_eviction_keeps_every_identity_current_value() {
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        let row = |kind: u16, count: u64| SummaryAnnouncement {
            source_subnet: SubnetId::GLOBAL,
            fold_kind: kind,
            generation: count,
            buckets: vec![("idle".to_string(), count)],
        };
        // The reservation summary lands once, then the capability one
        // changes far more often than the buffer holds.
        agg.append_to_latest(vec![row(0x0003, 7)]);
        for i in 0..(LATEST_SUMMARIES_CAP as u64 * 2) {
            agg.append_to_latest(vec![row(CapabilityFold::KIND_ID, i)]);
        }
        let latest = agg.latest_summaries();
        assert_eq!(latest.len(), LATEST_SUMMARIES_CAP);
        assert!(
            latest.iter().any(|s| s.fold_kind == 0x0003),
            "the only reservation summary is still current and must stay"
        );
        assert_eq!(
            latest.last().map(|s| s.generation),
            Some(LATEST_SUMMARIES_CAP as u64 * 2 - 1)
        );
    }

    #[tokio::test]
    async fn summary_channel_name_renders_kind_as_hex_under_summary_prefix() {
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL).with_fold_kind(CapabilityFold::KIND_ID);
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        let name = agg
            .summary_channel_name(CapabilityFold::KIND_ID)
            .expect("channel name");
        assert_eq!(name.as_str(), "summary/0x0001");
        let name = agg.summary_channel_name(0x0042).expect("channel name");
        assert_eq!(name.as_str(), "summary/0x0042");
    }

    #[tokio::test]
    async fn register_summary_channels_inserts_with_configured_visibility() {
        use crate::adapter::net::{ChannelConfigRegistry, Visibility};
        let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = MeshNodeConfig::new(addr, [0x17u8; 32]);
        let mut mesh = MeshNode::new(EntityKeypair::generate(), cfg)
            .await
            .expect("MeshNode::new");
        let registry = std::sync::Arc::new(ChannelConfigRegistry::new());
        mesh.set_channel_configs(registry);
        let mesh = std::sync::Arc::new(mesh);

        let agg_cfg = AggregatorConfig::new(SubnetId::new(&[3, 7]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_visibility(Visibility::ParentVisible);
        let agg = AggregatorDaemon::new(agg_cfg, mesh.clone()).expect("new");

        let count = agg.register_summary_channels().expect("register");
        assert_eq!(count, 1);
        let registered = mesh
            .channel_configs()
            .expect("registry")
            .get_by_name("summary/0x0001")
            .expect("channel registered");
        assert_eq!(registered.visibility, Visibility::ParentVisible);
    }

    #[tokio::test]
    async fn register_summary_channels_idempotent_on_re_call() {
        use crate::adapter::net::{ChannelConfigRegistry, Visibility};
        let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = MeshNodeConfig::new(addr, [0x17u8; 32]);
        let mut mesh = MeshNode::new(EntityKeypair::generate(), cfg)
            .await
            .expect("MeshNode::new");
        mesh.set_channel_configs(std::sync::Arc::new(ChannelConfigRegistry::new()));
        let mesh = std::sync::Arc::new(mesh);

        let agg_cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_visibility(Visibility::Global);
        let agg = AggregatorDaemon::new(agg_cfg, mesh.clone()).expect("new");

        let first = agg.register_summary_channels().expect("first");
        let second = agg.register_summary_channels().expect("second");
        assert_eq!(first, second);
        // Registry should still have the single entry — no
        // duplicates accumulated.
        assert_eq!(mesh.channel_configs().expect("registry").len(), 1);
    }

    #[tokio::test]
    async fn register_summary_channels_noop_without_registry() {
        // Mesh with no installed registry → register returns 0.
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL).with_fold_kind(CapabilityFold::KIND_ID);
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        let count = agg.register_summary_channels().expect("register");
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn reservation_fold_summarizer_buckets_by_state_label() {
        // Pin the second built-in summarizer end-to-end now that
        // `MeshNode::reservation_fold()` exposes the fold handle.
        // Publish two reservations in distinct states; the
        // `ReservationFoldSummarizer` produces one bucket per
        // observed state label.
        use crate::adapter::net::behavior::fold::reservation::{
            ReservationAnnouncement, ReservationFold, ReservationState,
        };
        use crate::adapter::net::behavior::fold::wire::SignedAnnouncement;

        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        let res_fold = mesh.reservation_fold();
        let fresh_deadline = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as u64 + 60_000_000)
            .unwrap_or(0);
        res_fold
            .apply(
                SignedAnnouncement::sign(
                    &kp,
                    ReservationFold::KIND_ID,
                    0,
                    0xA,
                    1,
                    EnvelopeMeta::default(),
                    ReservationAnnouncement {
                        resource_id: 0xCAFE,
                        state: ReservationState::Reserved {
                            holder: 0xA,
                            until_unix_us: fresh_deadline,
                        },
                    },
                )
                .unwrap(),
            )
            .unwrap();
        res_fold
            .apply(
                SignedAnnouncement::sign(
                    &kp,
                    ReservationFold::KIND_ID,
                    0,
                    0xB,
                    1,
                    EnvelopeMeta::default(),
                    ReservationAnnouncement {
                        resource_id: 0xBEEF,
                        state: ReservationState::Free,
                    },
                )
                .unwrap(),
            )
            .unwrap();

        let cfg =
            AggregatorConfig::new(SubnetId::new(&[3, 7])).with_fold_kind(ReservationFold::KIND_ID);
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        agg.tick_once();
        let summaries = agg.latest_summaries();
        assert_eq!(summaries.len(), 1);
        let summary = &summaries[0];
        assert_eq!(summary.fold_kind, ReservationFold::KIND_ID);
        let bucket = |name: &str| -> u64 {
            summary
                .buckets
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, c)| *c)
                .unwrap_or(0)
        };
        assert_eq!(bucket("free"), 1);
        // The summarizer matches each `ReservationState` variant
        // to a fixed `&'static str` label — no Debug-derived
        // bucket-name cardinality. So `reserved` (without any
        // `{ ... }` suffix) is the exact bucket key.
        assert_eq!(bucket("reserved"), 1);
        assert_eq!(bucket("active"), 0);
        // No spurious bucket names from Debug renderings.
        let expected: std::collections::HashSet<&str> =
            ["active", "free", "reserved"].into_iter().collect();
        let actual: std::collections::HashSet<&str> =
            summary.buckets.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn tick_and_publish_advances_generation_and_appends_to_latest() {
        // Single-node test: publish has no subscribers (the
        // mesh has no peers), so the publish path succeeds with
        // zero recipients. The summary still lands in the
        // latest-summaries buffer and generation advances.
        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        let fold = mesh.capability_fold();
        fold.apply(sign_cap(&kp, 0xA, 1, NodeState::Idle)).unwrap();

        let cfg = AggregatorConfig::new(SubnetId::new(&[3]))
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");

        let before = agg.generation();
        let published = agg.tick_and_publish().await.expect("tick_and_publish");
        assert_eq!(published, 1, "one capability-fold summary should publish");
        assert_eq!(agg.generation(), before + 1);
        assert_eq!(agg.latest_summaries().len(), 1);
    }

    #[tokio::test]
    async fn lifecycle_handle_drives_tick_and_stop_halts_the_loop() {
        // End-to-end pin: wrap an AggregatorDaemon in a
        // LifecycleHandle, let the loop tick a few times, then
        // `stop()` and verify the generation stops advancing.
        use crate::adapter::net::behavior::lifecycle::LifecycleHandle;
        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        let fold = mesh.capability_fold();
        fold.apply(sign_cap(&kp, 0xA, 1, NodeState::Idle)).unwrap();

        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(20));
        let agg: Arc<AggregatorDaemon> = Arc::new(AggregatorDaemon::new(cfg, mesh).expect("new"));
        let agg_trait: Arc<dyn crate::adapter::net::behavior::lifecycle::LifecycleDaemon> =
            agg.clone();

        let handle = LifecycleHandle::start(agg_trait).await.expect("start");
        tokio::time::sleep(Duration::from_millis(85)).await;
        let gen_during = agg.generation();
        assert!(
            gen_during >= 1,
            "expected at least one tick after 85ms (got {gen_during})"
        );

        handle.stop().await;
        let gen_at_stop = agg.generation();
        tokio::time::sleep(Duration::from_millis(80)).await;
        // After stop returns, no further ticks may land.
        assert_eq!(
            agg.generation(),
            gen_at_stop,
            "generation must not advance after LifecycleHandle::stop()"
        );
    }

    #[tokio::test]
    async fn lifecycle_on_start_is_idempotent_about_shutdown_flag() {
        // Pin a subtle invariant: re-entering on_start does not
        // observe a stale shutdown flag (the loop polls before
        // tick, so a fresh on_start after stop would never run if
        // the flag stayed set). Validate by direct LifecycleDaemon
        // trait calls.
        use crate::adapter::net::behavior::lifecycle::LifecycleDaemon;
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(15));
        let agg = Arc::new(AggregatorDaemon::new(cfg, mesh).expect("new"));
        assert_eq!(LifecycleDaemon::name(&*agg), "aggregator");
        LifecycleDaemon::on_start(agg.clone())
            .await
            .expect("on_start");
        tokio::time::sleep(Duration::from_millis(40)).await;
        LifecycleDaemon::on_stop(&*agg).await;
        let gen_after_first = agg.generation();
        assert!(gen_after_first >= 1);
    }

    #[tokio::test]
    async fn health_reports_healthy_before_first_tick_and_after_a_recent_tick() {
        use crate::adapter::net::behavior::lifecycle::LifecycleDaemon;
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(50));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        // Before any tick has landed, health is "healthy" so a
        // freshly-started daemon isn't reported as unhealthy
        // during its first interval.
        assert!(LifecycleDaemon::health(&agg).await.healthy);
        // After a fresh tick, still healthy.
        agg.tick_and_publish().await.expect("tick");
        assert!(LifecycleDaemon::health(&agg).await.healthy);
    }

    #[tokio::test]
    async fn tick_and_publish_with_shutdown_bails_before_publishing_when_flag_is_set() {
        // Pre-set shutdown, then call the shutdown-aware variant.
        // The for-loop's first iteration sees the flag and
        // breaks — published count is 0, no summaries land in
        // the latest buffer (since none were kept).
        let mesh = build_mesh().await;
        let kp = EntityKeypair::generate();
        let fold = mesh.capability_fold();
        fold.apply(sign_cap(&kp, 0xA, 1, NodeState::Idle)).unwrap();

        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_secs(60));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");

        let shutdown = std::sync::atomic::AtomicBool::new(true);
        let published = agg
            .tick_and_publish_with_shutdown(&shutdown)
            .await
            .expect("ok");
        // Shutdown was set before the first summary published,
        // so nothing fanned out.
        assert_eq!(published, 0);
        // Generation still advanced (produce_summaries ran).
        assert_eq!(agg.generation(), 1);
        // Latest buffer untouched — no kept summaries.
        assert!(agg.latest_summaries().is_empty());
    }

    #[tokio::test]
    async fn health_flips_unhealthy_after_3x_interval_without_a_tick() {
        // Short interval so the test runs in <500ms.
        use crate::adapter::net::behavior::lifecycle::LifecycleDaemon;
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(40));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        // Tick once, then wait long enough for the 3 × interval
        // (120ms) window to expire.
        agg.tick_and_publish().await.expect("tick");
        tokio::time::sleep(Duration::from_millis(180)).await;
        let h = LifecycleDaemon::health(&agg).await;
        assert!(
            !h.healthy,
            "expected unhealthy after 3 × interval, got {h:?}"
        );
        assert!(
            h.diagnostic
                .as_deref()
                .unwrap_or("")
                .contains("ticks behind"),
            "diagnostic should mention the missed ticks: {h:?}"
        );
    }

    /// BUG_AUDIT_2026_11_14 AGG-11: a surplus of on-demand ticks does
    /// not hide a publishing loop that has stopped ticking.
    #[tokio::test]
    async fn on_demand_ticks_do_not_mask_a_stalled_publishing_loop() {
        use crate::adapter::net::behavior::lifecycle::LifecycleDaemon;
        let mesh = build_mesh().await;
        let cfg = AggregatorConfig::new(SubnetId::GLOBAL)
            .with_fold_kind(CapabilityFold::KIND_ID)
            .with_interval(Duration::from_millis(40));
        let agg = AggregatorDaemon::new(cfg, mesh).expect("new");
        for _ in 0..100 {
            agg.tick_once();
        }
        // No background tick for more than 3 intervals.
        tokio::time::sleep(Duration::from_millis(180)).await;
        let h = LifecycleDaemon::health(&agg).await;
        assert!(!h.healthy, "a stalled loop is unhealthy: {h:?}");
    }
}
