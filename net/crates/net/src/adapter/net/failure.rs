//! Failure detection and recovery for Net.
//!
//! This module provides:
//! - `FailureDetector` - Heartbeat-based failure detection
//! - `LossSimulator` - Packet loss simulation for testing
//! - `RecoveryManager` - Route recovery and failover
//! - `CircuitBreaker` - Prevent cascading failures

use super::transport::PeerAddr;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Failure detector configuration
#[derive(Debug, Clone)]
pub struct FailureDetectorConfig {
    /// Heartbeat timeout before considering node failed
    pub timeout: Duration,
    /// Number of missed heartbeats before declaring failure
    pub miss_threshold: u32,
    /// Suspicion threshold (soft failure)
    pub suspicion_threshold: u32,
    /// Cleanup interval for stale entries
    pub cleanup_interval: Duration,
}

impl Default for FailureDetectorConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            miss_threshold: 3,
            suspicion_threshold: 2,
            cleanup_interval: Duration::from_secs(30),
        }
    }
}

/// Node health status
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeStatus {
    /// Node is healthy (receiving heartbeats)
    Healthy,
    /// Node is suspected (missed some heartbeats)
    Suspected,
    /// Node is considered failed
    Failed,
    /// Node status is unknown (never seen)
    Unknown,
}

/// Per-node failure tracking state
#[derive(Debug)]
struct NodeState {
    /// Last heartbeat timestamp
    last_heartbeat: Instant,
    /// Number of consecutive missed heartbeats
    missed_count: u32,
    /// Current status
    status: NodeStatus,
    /// Node address
    addr: PeerAddr,
    /// Total heartbeats received
    total_heartbeats: u64,
    /// Time node was first seen
    #[allow(dead_code)]
    first_seen: Instant,
    /// The peer INCARNATION the most recent heartbeat came from — the
    /// session id, when the caller supplies one (0 = unknown).
    ///
    /// Carried so a failure verdict can name the exact incarnation it
    /// is about. A consumer cannot reconstruct that after the fact: by
    /// the time a callback runs, the peer may already have been
    /// replaced, and "read the current session" would then attribute
    /// the failure to the replacement.
    epoch: u64,
    /// Sequence number of the most recent verdict issued for this node.
    ///
    /// The epoch alone cannot order verdicts. A failure and a recovery
    /// for the SAME incarnation both legitimately name epoch E, so a
    /// delayed failure callback and a concurrent recovery callback are
    /// indistinguishable by incarnation — and the failure, running
    /// second, would undo a recovery that had already restored the
    /// peer's routes. This orders them: every verdict draws a
    /// monotonic sequence under the node's shard guard, and a consumer
    /// revalidates at its mutation point that no later verdict has
    /// been issued since.
    verdict_seq: u64,
}

impl NodeState {
    fn new(addr: PeerAddr, epoch: u64) -> Self {
        let now = Instant::now();
        Self {
            last_heartbeat: now,
            missed_count: 0,
            status: NodeStatus::Healthy,
            addr,
            total_heartbeats: 1,
            first_seen: now,
            epoch,
            verdict_seq: 0,
        }
    }

    fn on_heartbeat(&mut self, addr: PeerAddr, epoch: u64) {
        self.last_heartbeat = Instant::now();
        self.missed_count = 0;
        self.status = NodeStatus::Healthy;
        self.total_heartbeats += 1;
        self.addr = addr;
        // A heartbeat under a NEW incarnation re-stamps the epoch, so a
        // later failure names the incarnation that actually died.
        if epoch != 0 {
            self.epoch = epoch;
        }
    }

    fn check(
        &mut self,
        now: Instant,
        timeout: Duration,
        suspicion_threshold: u32,
        miss_threshold: u32,
    ) {
        // `now` is read once by the caller and shared across the whole
        // check_all sweep instead of a per-node clock read.
        let elapsed = now.saturating_duration_since(self.last_heartbeat);

        if elapsed > timeout {
            // Compute how many heartbeat intervals have been missed based on
            // actual elapsed time, not just how many times check() was called.
            // This prevents both under- and over-counting when check_all()
            // runs at a different frequency than the heartbeat interval.
            let timeout_nanos = timeout.as_nanos().max(1);
            self.missed_count = (elapsed.as_nanos() / timeout_nanos) as u32;

            if self.missed_count >= miss_threshold {
                self.status = NodeStatus::Failed;
            } else if self.missed_count >= suspicion_threshold {
                self.status = NodeStatus::Suspected;
            }
        }
    }
}

/// Failure detection statistics
#[derive(Debug, Clone, Default)]
pub struct FailureStats {
    /// Total nodes tracked
    pub nodes_tracked: usize,
    /// Healthy nodes
    pub nodes_healthy: usize,
    /// Suspected nodes
    pub nodes_suspected: usize,
    /// Failed nodes
    pub nodes_failed: usize,
    /// Total failures detected
    pub total_failures: u64,
    /// Total recoveries
    pub total_recoveries: u64,
}

/// The exact peer state a failure or recovery verdict is ABOUT.
///
/// Supplied by the detector, which is the only component that knows
/// which incarnation's heartbeats it was tracking when it reached the
/// verdict. A callback cannot reconstruct this from current state:
/// production runs substantial work between the verdict and the
/// downstream consumer, and by then a replacement session for the
/// same `node_id` may already be installed — reading "the current
/// session" would silently attribute the failure to the replacement
/// and let a dead peer's callback rewrite a live peer's routes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerFailureEvent {
    /// The node the verdict concerns.
    pub node_id: u64,
    /// Its address as the detector last observed it.
    pub addr: PeerAddr,
    /// The incarnation (session id) the detector was tracking, or 0
    /// when the heartbeat source supplied none.
    pub epoch: u64,
    /// Monotonic order of this verdict among all verdicts for
    /// `node_id`. Revalidate it with
    /// [`FailureDetector::verdict_is_current`] before acting on the
    /// verdict — see [`VerdictStatus`] for why the epoch is not enough.
    pub verdict_seq: u64,
    /// Which verdict this is.
    pub status: VerdictStatus,
}

/// Which way a verdict went.
///
/// Failure and recovery are not distinguishable by incarnation: both
/// legitimately name the epoch whose heartbeats the detector was
/// tracking. A consumer handed only `{node_id, addr, epoch}` therefore
/// cannot tell a stale failure from the recovery that superseded it,
/// which is how a delayed failure callback ends up tearing down routes
/// a recovery has already restored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerdictStatus {
    /// The detector declared this incarnation failed.
    Failed,
    /// Heartbeats resumed for this incarnation.
    Recovered,
}

/// Heartbeat-based failure detector.
///
/// Tracks node health via heartbeat messages and detects failures.
pub struct FailureDetector {
    /// Configuration
    config: FailureDetectorConfig,
    /// Per-node state
    nodes: DashMap<u64, NodeState>,
    /// Failure callback, carrying the exact failed incarnations one
    /// [`Self::check_all`] found.
    #[allow(clippy::type_complexity)]
    on_failures: Option<Arc<dyn Fn(&FailureDetector, &[PeerFailureEvent]) + Send + Sync>>,
    /// Recovery callback, carrying the recovered incarnation.
    on_recovery: Option<Arc<dyn Fn(PeerFailureEvent) + Send + Sync>>,
    /// Total failures detected
    total_failures: AtomicU64,
    /// Total recoveries
    total_recoveries: AtomicU64,
    /// O(1) tracked-node count. `DashMap::len()` walks every shard (~1us);
    /// node_count()/stats().nodes_tracked read this instead. Maintained on the
    /// insert (heartbeat) / remove / cleanup paths — the only ones that change
    /// map size. See docs/internal/misc/PERF_AUDIT_2026_06_08_BENCHMARK_WINS.md §4.
    num_nodes: AtomicUsize,
    /// Last cleanup time
    last_cleanup: Mutex<Instant>,
    /// Monotonic source of verdict sequence numbers, table-wide so a
    /// node removed and re-tracked cannot reissue one an earlier
    /// consumer already holds. Starts at 1: 0 means "no verdict", so a
    /// freshly tracked node can never be mistaken for one that has
    /// already been judged.
    next_verdict_seq: AtomicU64,
}

impl FailureDetector {
    /// Create a new failure detector with default config
    pub fn new() -> Self {
        Self::with_config(FailureDetectorConfig::default())
    }

    /// Create with custom config
    pub fn with_config(config: FailureDetectorConfig) -> Self {
        Self {
            config,
            nodes: DashMap::new(),
            on_failures: None,
            on_recovery: None,
            total_failures: AtomicU64::new(0),
            total_recoveries: AtomicU64::new(0),
            num_nodes: AtomicUsize::new(0),
            last_cleanup: Mutex::new(Instant::now()),
            next_verdict_seq: AtomicU64::new(1),
        }
    }

    /// Draw the next verdict sequence number.
    fn issue_verdict_seq(&self) -> u64 {
        self.next_verdict_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Whether `verdict_seq` is still the most recent verdict issued
    /// for `node_id`.
    ///
    /// A consumer calls this at the point where it MUTATES state, not
    /// where it received the callback. Between the two, the detector
    /// may have reached the opposite verdict for the same incarnation
    /// — a failure and the recovery that superseded it both name epoch
    /// E, so nothing in the event itself distinguishes them.
    ///
    /// An unknown node answers `false`: a verdict about a node the
    /// detector no longer tracks has nothing to revalidate against, and
    /// refusing is the safe direction.
    pub fn verdict_is_current(&self, node_id: u64, verdict_seq: u64) -> bool {
        self.nodes
            .get(&node_id)
            .is_some_and(|s| s.verdict_seq == verdict_seq)
    }

    /// Set failure callback. Receives the exact failed incarnation —
    /// see [`PeerFailureEvent`].
    pub fn on_failure<F>(self, f: F) -> Self
    where
        F: Fn(PeerFailureEvent) + Send + Sync + 'static,
    {
        self.on_failures(move |_, events| {
            for event in events {
                f(*event);
            }
        })
    }

    /// Set the failure callback for all that one [`Self::check_all`] found
    /// failed, so that work common to them is done once. Replaces
    /// [`Self::on_failure`]. Called with at least one event, and with the
    /// detector, no lock of which is held.
    pub fn on_failures<F>(mut self, f: F) -> Self
    where
        F: Fn(&FailureDetector, &[PeerFailureEvent]) + Send + Sync + 'static,
    {
        self.on_failures = Some(Arc::new(f));
        self
    }

    /// Set recovery callback.
    pub fn on_recovery<F>(mut self, f: F) -> Self
    where
        F: Fn(PeerFailureEvent) + Send + Sync + 'static,
    {
        self.on_recovery = Some(Arc::new(f));
        self
    }

    /// Record a heartbeat from a node
    ///
    /// Previously the recovery callback was invoked inside
    /// `entry().and_modify(...)`, which holds the DashMap shard's
    /// write lock. A user-supplied callback that re-entered the same
    /// shard (or any structure ordered against it) deadlocked; even
    /// without deadlock, every concurrent `heartbeat` hashing to the
    /// same shard stalled while the callback ran. The fix collects a
    /// "should I notify?" flag inside the closure and fires the
    /// callback *after* the `and_modify` returns, releasing the
    /// shard lock.
    pub fn heartbeat(&self, node_id: u64, addr: PeerAddr) {
        self.heartbeat_for_incarnation(node_id, addr, 0);
    }

    /// Liveness evidence from ordinary AUTHENTICATED traffic: a
    /// [`Self::heartbeat_for_incarnation`], but only when this node's
    /// record is at least `min_interval` old, or not `Healthy`, or
    /// under a different incarnation or address.
    ///
    /// A peer that never sends heartbeats — a browser leaf — is still
    /// alive while its authenticated packets arrive. Without this, the
    /// detector declared every such peer failed `timeout ×
    /// miss_threshold` after it connected and evicted it, however busy
    /// it was. The caller must have verified the packet (AEAD and the
    /// replay window) first: an unauthenticated datagram is not
    /// evidence, for the same reason the heartbeat path verifies before
    /// it records.
    ///
    /// Checked under the shard's read lock first, so steady traffic
    /// costs one read per packet, and a write at most once per
    /// `min_interval`.
    pub fn observe_liveness(
        &self,
        node_id: u64,
        addr: PeerAddr,
        epoch: u64,
        min_interval: Duration,
    ) {
        if let Some(state) = self.nodes.get(&node_id) {
            if state.status == NodeStatus::Healthy
                && state.addr == addr
                && (epoch == 0 || state.epoch == epoch)
                && state.last_heartbeat.elapsed() < min_interval
            {
                return;
            }
        }
        self.heartbeat_for_incarnation(node_id, addr, epoch);
    }

    /// [`Self::heartbeat`], naming the peer INCARNATION the heartbeat
    /// came from (the session id).
    ///
    /// Recording it here is what lets a later failure verdict say
    /// which incarnation died, instead of leaving every consumer to
    /// guess from state that may already have moved on.
    pub fn heartbeat_for_incarnation(&self, node_id: u64, addr: PeerAddr, epoch: u64) {
        let mut should_notify_recovery = false;
        let mut node_inserted = false;
        let mut recovered_epoch = epoch;
        let mut recovered_seq = 0u64;
        self.nodes
            .entry(node_id)
            .and_modify(|state| {
                let was_failed = state.status == NodeStatus::Failed;
                state.on_heartbeat(addr, epoch);
                recovered_epoch = state.epoch;

                if was_failed {
                    self.total_recoveries.fetch_add(1, Ordering::Relaxed);
                    // Stamp the verdict order UNDER the shard guard,
                    // even though the callback fires after it is
                    // released. Sequencing is what makes this recovery
                    // and any concurrent failure verdict comparable;
                    // taking the number outside the guard would let two
                    // verdicts for the same node be stamped in the
                    // opposite order from the one they were decided in.
                    state.verdict_seq = self.issue_verdict_seq();
                    recovered_seq = state.verdict_seq;
                    should_notify_recovery = true;
                }
            })
            .or_insert_with(|| {
                node_inserted = true;
                NodeState::new(addr, epoch)
            });
        if node_inserted {
            self.num_nodes.fetch_add(1, Ordering::Relaxed);
        }

        if should_notify_recovery {
            if let Some(ref cb) = self.on_recovery {
                cb(PeerFailureEvent {
                    node_id,
                    addr,
                    epoch: recovered_epoch,
                    verdict_seq: recovered_seq,
                    status: VerdictStatus::Recovered,
                });
            }
        }
    }

    /// Check all nodes for failures
    ///
    /// Callbacks are now invoked *after* the `iter_mut` loop has
    /// dropped its shard locks. Previously `cb(*entry.key())` ran
    /// inside the iteration, with the per-shard write lock still
    /// held — a user-supplied callback that touched another DashMap
    /// entry on the same shard (or re-entered the failure detector
    /// itself via `heartbeat` / `status`) would deadlock. We collect
    /// the failed ids first, release the iteration locks, then fire
    /// the callbacks.
    pub fn check_all(&self) -> Vec<u64> {
        let mut newly_failed = Vec::new();

        // Read the clock once for the whole sweep instead of per node.
        let now = Instant::now();
        for mut entry in self.nodes.iter_mut() {
            let prev_status = entry.status;
            entry.check(
                now,
                self.config.timeout,
                self.config.suspicion_threshold,
                self.config.miss_threshold,
            );

            if entry.status == NodeStatus::Failed && prev_status != NodeStatus::Failed {
                // Capture the exact incarnation this verdict is about,
                // while the state that produced it is still in hand,
                // and order it against every other verdict for this
                // node. Both stamps happen under the shard guard the
                // iteration holds; only the callbacks below run after
                // it is released.
                entry.verdict_seq = self.issue_verdict_seq();
                newly_failed.push(PeerFailureEvent {
                    node_id: *entry.key(),
                    addr: entry.addr,
                    epoch: entry.epoch,
                    verdict_seq: entry.verdict_seq,
                    status: VerdictStatus::Failed,
                });
                self.total_failures.fetch_add(1, Ordering::Relaxed);
            }
        }

        if let Some(cb) = self
            .on_failures
            .as_ref()
            .filter(|_| !newly_failed.is_empty())
        {
            cb(self, &newly_failed);
        }

        newly_failed.into_iter().map(|e| e.node_id).collect()
    }

    /// The peer said that it ended the incarnation `epoch`: fail it now, as
    /// [`Self::check_all`] does once it has missed enough heartbeats.
    ///
    /// Nothing happens if the detector follows a newer incarnation, or has
    /// failed this one already.
    pub fn fail_incarnation(&self, node_id: u64, addr: PeerAddr, epoch: u64) {
        let failed = {
            let mut state = self.nodes.entry(node_id).or_insert_with(|| {
                self.num_nodes.fetch_add(1, Ordering::Relaxed);
                NodeState::new(addr, epoch)
            });
            let other = state.epoch != 0 && state.epoch != epoch;
            if other || state.status == NodeStatus::Failed {
                return;
            }
            state.status = NodeStatus::Failed;
            // Ordered under the shard guard, like every verdict.
            state.verdict_seq = self.issue_verdict_seq();
            PeerFailureEvent {
                node_id,
                addr: state.addr,
                epoch,
                verdict_seq: state.verdict_seq,
                status: VerdictStatus::Failed,
            }
        };
        self.total_failures.fetch_add(1, Ordering::Relaxed);
        if let Some(cb) = &self.on_failures {
            cb(self, &[failed]);
        }
    }

    /// Get node status
    pub fn status(&self, node_id: u64) -> NodeStatus {
        self.nodes
            .get(&node_id)
            .map(|s| s.status)
            .unwrap_or(NodeStatus::Unknown)
    }

    /// Get all failed nodes
    pub fn failed_nodes(&self) -> Vec<u64> {
        self.nodes
            .iter()
            .filter(|r| r.status == NodeStatus::Failed)
            .map(|r| *r.key())
            .collect()
    }

    /// Get all suspected nodes
    pub fn suspected_nodes(&self) -> Vec<u64> {
        self.nodes
            .iter()
            .filter(|r| r.status == NodeStatus::Suspected)
            .map(|r| *r.key())
            .collect()
    }

    /// Get all healthy nodes
    pub fn healthy_nodes(&self) -> Vec<u64> {
        self.nodes
            .iter()
            .filter(|r| r.status == NodeStatus::Healthy)
            .map(|r| *r.key())
            .collect()
    }

    /// Remove a node from tracking
    pub fn remove(&self, node_id: u64) {
        if self.nodes.remove(&node_id).is_some() {
            self.num_nodes.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Remove a node from tracking only while it is still the
    /// incarnation `epoch` names.
    ///
    /// The eviction path decides to drop a peer, then removes its
    /// detector entry. Between the two a fresh session for the same
    /// `node_id` can be installed and start heartbeating; an
    /// unconditional remove then discards the LIVE peer's tracking, and
    /// nothing re-creates it until that peer's next heartbeat — during
    /// which window no failure verdict can be reached for it at all.
    ///
    /// `epoch == 0` means the caller has no incarnation to name and the
    /// removal is unconditional, matching [`Self::remove`].
    pub fn remove_for_incarnation(&self, node_id: u64, epoch: u64) {
        if epoch == 0 {
            self.remove(node_id);
            return;
        }
        if self
            .nodes
            .remove_if(&node_id, |_, s| s.epoch == epoch)
            .is_some()
        {
            self.num_nodes.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Clean up stale entries (nodes that have been failed for too long)
    pub fn cleanup(&self) -> usize {
        // Recover from poisoning rather than panic. A panic
        // anywhere holding this mutex would otherwise turn every
        // subsequent `cleanup()` call into a runtime panic that
        // takes the failure-detection loop down with it. Matches
        // the recovery pattern used elsewhere in the crate
        // (e.g. `crypto.rs::sliding_window`).
        let mut last = self.last_cleanup.lock();
        if last.elapsed() < self.config.cleanup_interval {
            return 0;
        }
        *last = Instant::now();
        drop(last);

        let stale_threshold = self.config.timeout * 10; // 10x timeout = stale
        let mut removed = 0;

        self.nodes.retain(|_, state| {
            if state.status == NodeStatus::Failed
                && state.last_heartbeat.elapsed() > stale_threshold
            {
                removed += 1;
                false
            } else {
                true
            }
        });

        self.num_nodes.fetch_sub(removed, Ordering::Relaxed);
        removed
    }

    /// Get statistics
    ///
    /// `nodes_tracked` reads the O(1) counter; the per-status tally is still
    /// a single pass over the entries. That scan is observability-only (not on
    /// any hot path) and is deliberately NOT replaced by per-status counters:
    /// node status is mutated in-place via `get_mut().status = ...` in tests
    /// and could be elsewhere, which would silently drift maintained counters.
    /// The scan is always exact.
    pub fn stats(&self) -> FailureStats {
        let mut healthy = 0;
        let mut suspected = 0;
        let mut failed = 0;

        for entry in self.nodes.iter() {
            match entry.status {
                NodeStatus::Healthy => healthy += 1,
                NodeStatus::Suspected => suspected += 1,
                NodeStatus::Failed => failed += 1,
                NodeStatus::Unknown => {}
            }
        }

        FailureStats {
            nodes_tracked: self.num_nodes.load(Ordering::Relaxed),
            nodes_healthy: healthy,
            nodes_suspected: suspected,
            nodes_failed: failed,
            total_failures: self.total_failures.load(Ordering::Relaxed),
            total_recoveries: self.total_recoveries.load(Ordering::Relaxed),
        }
    }

    /// Get node count
    pub fn node_count(&self) -> usize {
        self.num_nodes.load(Ordering::Relaxed)
    }
}

impl Default for FailureDetector {
    fn default() -> Self {
        Self::new()
    }
}

/// Packet loss simulator for testing.
///
/// Simulates various network failure conditions.
pub struct LossSimulator {
    /// Base loss rate (0.0 - 1.0)
    loss_rate: f32,
    /// Burst loss state
    in_burst: AtomicBool,
    /// Burst probability
    burst_prob: f32,
    /// Burst length (packets)
    burst_length: u32,
    /// Current burst remaining
    burst_remaining: AtomicU64,
    /// Random state (simple LCG)
    rng_state: AtomicU64,
    /// Total packets seen
    total_packets: AtomicU64,
    /// Total packets dropped
    total_dropped: AtomicU64,
}

impl LossSimulator {
    /// Create a new loss simulator with given loss rate
    pub fn new(loss_rate: f32) -> Self {
        Self {
            loss_rate: loss_rate.clamp(0.0, 1.0),
            in_burst: AtomicBool::new(false),
            burst_prob: 0.0,
            burst_length: 0,
            burst_remaining: AtomicU64::new(0),
            rng_state: AtomicU64::new(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos() as u64,
            ),
            total_packets: AtomicU64::new(0),
            total_dropped: AtomicU64::new(0),
        }
    }

    /// Create with burst loss behavior
    pub fn with_bursts(mut self, burst_prob: f32, burst_length: u32) -> Self {
        self.burst_prob = burst_prob.clamp(0.0, 1.0);
        self.burst_length = burst_length;
        self
    }

    /// Check if a packet should be dropped
    pub fn should_drop(&self) -> bool {
        self.total_packets.fetch_add(1, Ordering::Relaxed);

        // Check burst state — use compare-and-swap to avoid underflow wrapping
        // to u64::MAX when multiple threads race on the last remaining count.
        loop {
            let remaining = self.burst_remaining.load(Ordering::Relaxed);
            if remaining == 0 {
                break;
            }
            match self.burst_remaining.compare_exchange_weak(
                remaining,
                remaining - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.total_dropped.fetch_add(1, Ordering::Relaxed);
                    return true;
                }
                Err(_) => continue, // Retry CAS
            }
        }

        // Generate random value
        let r = self.next_random();

        // Check for burst start
        if self.burst_prob > 0.0 && r < self.burst_prob {
            // The triggering packet counts as the first drop in the burst,
            // so only burst_length - 1 additional packets remain.
            self.burst_remaining.store(
                self.burst_length.saturating_sub(1) as u64,
                Ordering::Relaxed,
            );
            self.in_burst.store(true, Ordering::Relaxed);
            self.total_dropped.fetch_add(1, Ordering::Relaxed);
            return true;
        }

        // Normal loss
        if r < self.loss_rate {
            self.total_dropped.fetch_add(1, Ordering::Relaxed);
            return true;
        }

        false
    }

    /// Get current effective loss rate
    pub fn effective_loss_rate(&self) -> f32 {
        let total = self.total_packets.load(Ordering::Relaxed);
        let dropped = self.total_dropped.load(Ordering::Relaxed);
        if total == 0 {
            return 0.0;
        }
        dropped as f32 / total as f32
    }

    /// Reset statistics
    pub fn reset(&self) {
        self.total_packets.store(0, Ordering::Relaxed);
        self.total_dropped.store(0, Ordering::Relaxed);
        self.burst_remaining.store(0, Ordering::Relaxed);
        self.in_burst.store(false, Ordering::Relaxed);
    }

    /// Get statistics
    pub fn stats(&self) -> (u64, u64) {
        (
            self.total_packets.load(Ordering::Relaxed),
            self.total_dropped.load(Ordering::Relaxed),
        )
    }

    // Simple LCG random number generator (0.0 - 1.0).
    // Uses CAS loop so concurrent threads don't get identical random values.
    // update returns the previous value; derive the output from the
    // new state (prev * M + 1) which the closure already stored atomically.
    fn next_random(&self) -> f32 {
        let prev = self
            .rng_state
            .update(Ordering::Relaxed, Ordering::Relaxed, |s| {
                s.wrapping_mul(6364136223846793005).wrapping_add(1)
            });
        let new_state = prev.wrapping_mul(6364136223846793005).wrapping_add(1);
        (new_state >> 33) as f32 / (1u64 << 31) as f32
    }
}

/// Circuit breaker state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    /// Circuit is closed (normal operation)
    Closed,
    /// Circuit is open (blocking requests)
    Open,
    /// Circuit is half-open (testing recovery)
    HalfOpen,
}

/// Circuit breaker for preventing cascading failures.
pub struct CircuitBreaker {
    /// Current state
    state: RwLock<CircuitState>,
    /// Failure count in current window
    failure_count: AtomicU64,
    /// Success count in current window
    success_count: AtomicU64,
    /// Failure threshold to trip
    failure_threshold: u64,
    /// Success threshold to close
    success_threshold: u64,
    /// Time to wait before half-open
    reset_timeout: Duration,
    /// Last state change time
    last_state_change: Mutex<Instant>,
    /// Total trips
    total_trips: AtomicU64,
}

impl CircuitBreaker {
    /// Create a new circuit breaker
    pub fn new(failure_threshold: u64, success_threshold: u64, reset_timeout: Duration) -> Self {
        Self {
            state: RwLock::new(CircuitState::Closed),
            failure_count: AtomicU64::new(0),
            success_count: AtomicU64::new(0),
            failure_threshold,
            success_threshold,
            reset_timeout,
            last_state_change: Mutex::new(Instant::now()),
            total_trips: AtomicU64::new(0),
        }
    }

    /// Check if request should be allowed
    pub fn allow(&self) -> bool {
        // Fast path: read lock for the common Closed/HalfOpen case so
        // typical allow() calls don't contend on the writer lock.
        {
            let state = *self.state.read();
            match state {
                CircuitState::Closed | CircuitState::HalfOpen => return true,
                CircuitState::Open => {} // fall through to slow path
            }
        }
        // Slow path: when the fast path observed Open, hold the write
        // lock across the entire read-decide-transition. Dropping it
        // between the read and the transition (the previous
        // implementation) lets a concurrent reset() — which transitions
        // Open → Closed — be silently undone by this method's
        // transition Open → HalfOpen layered on top of the Closed
        // state. record_success/record_failure deliberately hold the
        // write lock throughout for the same reason; allow() was the
        // outlier.
        let mut state = self.state.write();
        match *state {
            CircuitState::Closed | CircuitState::HalfOpen => true,
            CircuitState::Open => {
                let elapsed = self.last_state_change.lock().elapsed();
                if elapsed >= self.reset_timeout {
                    Self::transition_locked(
                        &mut state,
                        CircuitState::HalfOpen,
                        &self.failure_count,
                        &self.success_count,
                        &self.last_state_change,
                        &self.total_trips,
                    );
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Record a success
    pub fn record_success(&self) {
        // Hold write lock through the entire read-decide-transition path
        // to prevent TOCTOU races where concurrent threads undo each other's
        // state transitions.
        let mut state = self.state.write();
        match *state {
            CircuitState::Closed => {
                // Reset failure count on success
                self.failure_count.store(0, Ordering::Relaxed);
            }
            CircuitState::HalfOpen => {
                let count = self.success_count.fetch_add(1, Ordering::Relaxed) + 1;
                if count >= self.success_threshold {
                    Self::transition_locked(
                        &mut state,
                        CircuitState::Closed,
                        &self.failure_count,
                        &self.success_count,
                        &self.last_state_change,
                        &self.total_trips,
                    );
                }
            }
            CircuitState::Open => {}
        }
    }

    /// Record a failure
    pub fn record_failure(&self) {
        // Hold write lock through the entire read-decide-transition path
        // to prevent TOCTOU races where concurrent threads undo each other's
        // state transitions.
        let mut state = self.state.write();
        match *state {
            CircuitState::Closed => {
                let count = self.failure_count.fetch_add(1, Ordering::Relaxed) + 1;
                if count >= self.failure_threshold {
                    Self::transition_locked(
                        &mut state,
                        CircuitState::Open,
                        &self.failure_count,
                        &self.success_count,
                        &self.last_state_change,
                        &self.total_trips,
                    );
                }
            }
            CircuitState::HalfOpen => {
                // Single failure in half-open trips back to open
                Self::transition_locked(
                    &mut state,
                    CircuitState::Open,
                    &self.failure_count,
                    &self.success_count,
                    &self.last_state_change,
                    &self.total_trips,
                );
            }
            CircuitState::Open => {}
        }
    }

    /// Get current state
    pub fn state(&self) -> CircuitState {
        *self.state.read()
    }

    /// Get total trip count
    pub fn total_trips(&self) -> u64 {
        self.total_trips.load(Ordering::Relaxed)
    }

    /// Reset the circuit breaker
    pub fn reset(&self) {
        self.transition_to(CircuitState::Closed);
        self.failure_count.store(0, Ordering::Relaxed);
        self.success_count.store(0, Ordering::Relaxed);
    }

    fn transition_to(&self, new_state: CircuitState) {
        let mut state = self.state.write();
        Self::transition_locked(
            &mut state,
            new_state,
            &self.failure_count,
            &self.success_count,
            &self.last_state_change,
            &self.total_trips,
        );
    }

    /// Transition while already holding the write lock (avoids deadlock
    /// when called from record_success/record_failure which hold the lock).
    fn transition_locked(
        state: &mut CircuitState,
        new_state: CircuitState,
        failure_count: &AtomicU64,
        success_count: &AtomicU64,
        last_state_change: &Mutex<Instant>,
        total_trips: &AtomicU64,
    ) {
        let old_state = *state;
        if old_state != new_state {
            *state = new_state;
            *last_state_change.lock() = Instant::now();

            // Reset counters on transition
            failure_count.store(0, Ordering::Relaxed);
            success_count.store(0, Ordering::Relaxed);

            // Track trips
            if new_state == CircuitState::Open {
                total_trips.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Recovery action for a failed node
#[derive(Debug, Clone)]
pub enum RecoveryAction {
    /// Reroute traffic through alternate path
    Reroute {
        /// Node IDs forming the alternate path
        via: Vec<u64>,
    },
    /// Retry with backoff
    Retry {
        /// Delay before retry in milliseconds
        delay_ms: u64,
    },
    /// Drop and notify
    Drop {
        /// Reason for dropping the message
        reason: String,
    },
    /// Queue for later delivery
    Queue,
}

/// Recovery statistics
#[derive(Debug, Clone, Default)]
pub struct RecoveryStats {
    /// Reroutes performed
    pub reroutes: u64,
    /// Retries performed
    pub retries: u64,
    /// Packets dropped
    pub dropped: u64,
    /// Packets queued
    pub queued: u64,
    /// Average recovery time (ms)
    pub avg_recovery_ms: u64,
}

/// The recovery queue: arrival order plus a membership set, so the
/// one-entry-per-node rule costs O(1) per failure instead of a scan of
/// the whole queue (PART-07 review).
#[derive(Debug, Default)]
struct RecoveryQueue {
    order: VecDeque<(u64, Instant)>,
    members: std::collections::HashSet<u64>,
}

impl RecoveryQueue {
    fn insert(&mut self, node_id: u64, at: Instant) {
        if self.members.insert(node_id) {
            self.order.push_back((node_id, at));
        }
    }

    fn remove(&mut self, node_id: u64) {
        if self.members.remove(&node_id) {
            self.order.retain(|(queued, _)| *queued != node_id);
        }
    }
}

/// Recovery manager for handling node failures.
pub struct RecoveryManager {
    /// Failed nodes and their recovery state
    failed_nodes: DashMap<u64, FailedNodeState>,
    /// Nodes waiting for recovery with no alternate route, oldest
    /// first: at most one entry per node, removed on recovery or when an
    /// alternate route appears
    recovery_queue: Mutex<RecoveryQueue>,
    /// Stats
    reroutes: AtomicU64,
    retries: AtomicU64,
    dropped: AtomicU64,
    queued: AtomicU64,
    total_recovery_time_ms: AtomicU64,
    recovery_count: AtomicU64,
}

#[derive(Debug)]
struct FailedNodeState {
    /// When failure was detected
    failed_at: Instant,
    /// Retry count
    retry_count: u32,
    /// Alternate routes
    alternates: Vec<u64>,
}

impl RecoveryManager {
    /// Create a new recovery manager
    pub fn new() -> Self {
        Self {
            failed_nodes: DashMap::new(),
            recovery_queue: Mutex::new(RecoveryQueue::default()),
            reroutes: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            queued: AtomicU64::new(0),
            total_recovery_time_ms: AtomicU64::new(0),
            recovery_count: AtomicU64::new(0),
        }
    }

    /// Handle a node failure
    pub fn on_failure(&self, node_id: u64, alternates: Vec<u64>) -> RecoveryAction {
        // Repeat failures must NOT reset `failed_at` or
        // `retry_count`. A flapping peer that fails, gets one or
        // more retries, then fails again would otherwise have its
        // retry budget restored from zero each time and never
        // reach `max_retries` in `get_action`. Preserve the
        // existing state on a repeat; refresh `alternates` so a
        // newly-discovered reroute path takes effect.
        self.failed_nodes
            .entry(node_id)
            .and_modify(|s| {
                // Refresh the alternates even to EMPTY (PART-08): the
                // caller is reporting the routes that exist now, and an
                // empty list means the old reroute disappeared.
                // Keeping it made `get_action` reroute through the
                // obsolete path forever, bypassing retry/drop.
                s.alternates = alternates.clone();
            })
            .or_insert_with(|| FailedNodeState {
                failed_at: Instant::now(),
                retry_count: 0,
                alternates: alternates.clone(),
            });

        if !alternates.is_empty() {
            // A node that now has an alternate route is no longer
            // waiting without one (PART-07 review).
            self.recovery_queue.lock().remove(node_id);
            self.reroutes.fetch_add(1, Ordering::Relaxed);
            RecoveryAction::Reroute { via: alternates }
        } else {
            self.queued.fetch_add(1, Ordering::Relaxed);
            // One entry per queued node (PART-07): a repeat failure of a
            // node already waiting does not add another, and recovery
            // removes it. The queue had no drain, so every fail/recover
            // cycle left an entry behind for the manager's lifetime.
            self.recovery_queue.lock().insert(node_id, Instant::now());
            RecoveryAction::Queue
        }
    }

    /// Handle node recovery
    pub fn on_recovery(&self, node_id: u64) {
        self.recovery_queue.lock().remove(node_id);
        if let Some((_, state)) = self.failed_nodes.remove(&node_id) {
            let recovery_time = state.failed_at.elapsed().as_millis() as u64;
            self.total_recovery_time_ms
                .fetch_add(recovery_time, Ordering::Relaxed);
            self.recovery_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Get recovery action for a node
    pub fn get_action(&self, node_id: u64, max_retries: u32) -> RecoveryAction {
        if let Some(mut state) = self.failed_nodes.get_mut(&node_id) {
            if !state.alternates.is_empty() {
                return RecoveryAction::Reroute {
                    via: state.alternates.clone(),
                };
            }

            if state.retry_count < max_retries {
                state.retry_count += 1;
                self.retries.fetch_add(1, Ordering::Relaxed);
                let delay = 100 * (1 << state.retry_count.min(6)); // Exponential backoff
                return RecoveryAction::Retry { delay_ms: delay };
            }

            self.dropped.fetch_add(1, Ordering::Relaxed);
            RecoveryAction::Drop {
                reason: "max retries exceeded".into(),
            }
        } else {
            // Node not in failed list — caller asked for an action
            // on a node we don't track as failed. Pre-fix this
            // returned `Retry { delay_ms: 0 }`, which a caller
            // dutifully respecting the delay would busy-loop on.
            // The semantically-cleanest answer is "no action
            // needed, treat as healthy," but the variant doesn't
            // exist. Return the same 100ms first-backoff step the
            // failed-node path uses on its first retry, so the
            // caller paces itself even when get_action was called
            // by mistake on a healthy node.
            RecoveryAction::Retry { delay_ms: 100 }
        }
    }

    /// Check if a node is failed
    pub fn is_failed(&self, node_id: u64) -> bool {
        self.failed_nodes.contains_key(&node_id)
    }

    /// Get statistics
    pub fn stats(&self) -> RecoveryStats {
        let count = self.recovery_count.load(Ordering::Relaxed);
        let total_time = self.total_recovery_time_ms.load(Ordering::Relaxed);
        let avg = total_time.checked_div(count).unwrap_or(0);

        RecoveryStats {
            reroutes: self.reroutes.load(Ordering::Relaxed),
            retries: self.retries.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
            queued: self.queued.load(Ordering::Relaxed),
            avg_recovery_ms: avg,
        }
    }

    /// Nodes currently waiting in the recovery queue (no alternate
    /// route), at most one entry each.
    pub fn queued_count(&self) -> usize {
        self.recovery_queue.lock().order.len()
    }

    /// Get failed node count
    pub fn failed_count(&self) -> usize {
        self.failed_nodes.len()
    }
}

impl Default for RecoveryManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peer_that_says_it_ended_fails_at_once_and_once() {
        let failed = Arc::new(Mutex::new(Vec::new()));
        let seen = failed.clone();
        let detector = FailureDetector::new()
            .on_failures(move |_, events| seen.lock().extend(events.iter().map(|e| e.epoch)));
        let addr = PeerAddr::Udp("127.0.0.1:9".parse().unwrap());
        detector.heartbeat_for_incarnation(7, addr, 2);
        // About the incarnation before this one.
        detector.fail_incarnation(7, addr, 1);
        assert_eq!(detector.status(7), NodeStatus::Healthy);
        detector.fail_incarnation(7, addr, 2);
        detector.fail_incarnation(7, addr, 2);
        assert_eq!(detector.status(7), NodeStatus::Failed);
        assert_eq!(*failed.lock(), [2]);
        detector.heartbeat_for_incarnation(7, addr, 3);
        assert_eq!(detector.status(7), NodeStatus::Healthy);
    }

    #[test]
    fn test_failure_detector_basic() {
        let detector = FailureDetector::with_config(FailureDetectorConfig {
            timeout: Duration::from_millis(100),
            miss_threshold: 2,
            suspicion_threshold: 1,
            cleanup_interval: Duration::from_secs(60),
        });

        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        detector.heartbeat(0x1234, addr);

        assert_eq!(detector.status(0x1234), NodeStatus::Healthy);
        assert_eq!(detector.node_count(), 1);
    }

    /// node_count() / stats().nodes_tracked read an O(1) counter that must
    /// track the map across new heartbeats, duplicate heartbeats (no growth),
    /// and removal.
    #[test]
    fn node_count_tracks_heartbeats_and_removal() {
        let detector = FailureDetector::new();
        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());

        detector.heartbeat(1, addr);
        detector.heartbeat(2, addr);
        detector.heartbeat(3, addr);
        assert_eq!(detector.node_count(), 3);
        assert_eq!(detector.stats().nodes_tracked, 3);

        // Duplicate heartbeat for an existing node must not grow the count.
        detector.heartbeat(1, addr);
        assert_eq!(detector.node_count(), 3, "re-heartbeat must not grow count");

        detector.remove(2);
        assert_eq!(detector.node_count(), 2);
        assert_eq!(detector.stats().nodes_tracked, 2);

        // Removing an absent node is a no-op for the counter.
        detector.remove(999);
        assert_eq!(detector.node_count(), 2);
    }

    #[test]
    fn test_failure_detector_failure() {
        // Timings: timeout=100ms, sleeps=150ms. `missed_count`
        // computes `elapsed / timeout`, so after 150ms we
        // expect 1 miss → Suspected. After 300ms we expect 3
        // misses → Failed. Wider ratio than the original
        // (10ms / 15ms) because OS scheduler slippage + deps
        // that pull in larger runtimes (hyper / igd-next for
        // the `port-mapping` feature) can add several-ms jitter
        // on top of a 15ms sleep, which was enough to push
        // `missed_count` from 1 into 2 (i.e. Failed) after the
        // first sleep — false positive on the Suspected assert.
        let detector = FailureDetector::with_config(FailureDetectorConfig {
            timeout: Duration::from_millis(100),
            miss_threshold: 2,
            suspicion_threshold: 1,
            cleanup_interval: Duration::from_secs(60),
        });

        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        detector.heartbeat(0x1234, addr);

        // Wait for timeout (~1.5× the timeout → 1 miss).
        std::thread::sleep(Duration::from_millis(150));

        // First check - should be suspected
        detector.check_all();
        assert_eq!(detector.status(0x1234), NodeStatus::Suspected);

        // Wait more (total ~300ms → 3 misses → Failed).
        std::thread::sleep(Duration::from_millis(150));

        // Second check - should be failed
        let failed = detector.check_all();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0], 0x1234);
        assert_eq!(detector.status(0x1234), NodeStatus::Failed);
    }

    /// A peer that sends no heartbeats but keeps delivering
    /// authenticated traffic (a browser leaf) stays Healthy through
    /// `observe_liveness`. Without it, the same schedule reaches
    /// Failed — the anchor-evicts-browsers-at-90-s bug in miniature.
    #[test]
    fn observe_liveness_keeps_a_heartbeatless_peer_healthy() {
        let config = || FailureDetectorConfig {
            timeout: Duration::from_millis(100),
            miss_threshold: 2,
            suspicion_threshold: 1,
            cleanup_interval: Duration::from_secs(60),
        };
        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());

        let talking = FailureDetector::with_config(config());
        let silent = FailureDetector::with_config(config());
        talking.heartbeat_for_incarnation(0x1, addr, 7);
        silent.heartbeat_for_incarnation(0x1, addr, 7);
        for _ in 0..10 {
            std::thread::sleep(Duration::from_millis(40));
            talking.observe_liveness(0x1, addr, 7, Duration::from_millis(10));
            talking.check_all();
            silent.check_all();
        }
        assert_eq!(talking.status(0x1), NodeStatus::Healthy);
        assert_eq!(silent.status(0x1), NodeStatus::Failed);
    }

    /// Steady traffic writes the record at most once per
    /// `min_interval`; a different incarnation or address, or a peer
    /// that is not Healthy, is recorded at once.
    #[test]
    fn observe_liveness_is_rate_limited_but_not_for_a_change() {
        let detector = FailureDetector::with_config(FailureDetectorConfig {
            timeout: Duration::from_millis(100),
            miss_threshold: 2,
            suspicion_threshold: 1,
            cleanup_interval: Duration::from_secs(60),
        });
        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        let other: PeerAddr = PeerAddr::Udp("127.0.0.1:9001".parse().unwrap());
        let beats = || {
            detector
                .nodes
                .get(&0x1)
                .map(|s| s.total_heartbeats)
                .unwrap_or(0)
        };

        detector.observe_liveness(0x1, addr, 7, Duration::from_secs(60));
        assert_eq!(beats(), 1, "an unknown peer is recorded");
        for _ in 0..100 {
            detector.observe_liveness(0x1, addr, 7, Duration::from_secs(60));
        }
        assert_eq!(
            beats(),
            1,
            "a fresh, healthy, unchanged record is not rewritten"
        );

        detector.observe_liveness(0x1, addr, 8, Duration::from_secs(60));
        assert_eq!(beats(), 2, "a new incarnation is recorded at once");
        assert_eq!(detector.nodes.get(&0x1).unwrap().epoch, 8);
        detector.observe_liveness(0x1, other, 8, Duration::from_secs(60));
        assert_eq!(beats(), 3, "a new address is recorded at once");

        detector.nodes.get_mut(&0x1).unwrap().status = NodeStatus::Suspected;
        detector.observe_liveness(0x1, other, 8, Duration::from_secs(60));
        assert_eq!(beats(), 4, "a suspected peer is recorded at once");
        assert_eq!(detector.status(0x1), NodeStatus::Healthy);
    }

    #[test]
    fn test_failure_detector_recovery() {
        let detector = FailureDetector::with_config(FailureDetectorConfig {
            timeout: Duration::from_millis(10),
            miss_threshold: 1,
            suspicion_threshold: 1,
            cleanup_interval: Duration::from_secs(60),
        });

        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        detector.heartbeat(0x1234, addr);

        std::thread::sleep(Duration::from_millis(15));
        detector.check_all();
        assert_eq!(detector.status(0x1234), NodeStatus::Failed);

        // Recovery
        detector.heartbeat(0x1234, addr);
        assert_eq!(detector.status(0x1234), NodeStatus::Healthy);

        let stats = detector.stats();
        assert_eq!(stats.total_failures, 1);
        assert_eq!(stats.total_recoveries, 1);
    }

    #[test]
    fn test_failure_detector_elapsed_based_missed_count() {
        // Regression: check() incremented missed_count by 1 per call regardless
        // of elapsed time. If check_all() ran infrequently, a node could stay
        // healthy much longer than the configured timeout. Now missed_count is
        // computed from elapsed / timeout.
        let detector = FailureDetector::with_config(FailureDetectorConfig {
            timeout: Duration::from_millis(10),
            miss_threshold: 3,
            suspicion_threshold: 2,
            cleanup_interval: Duration::from_secs(60),
        });

        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        detector.heartbeat(0x1234, addr);

        // Wait long enough that multiple timeouts have elapsed
        std::thread::sleep(Duration::from_millis(35));

        // A single check_all() call should detect the node as failed
        // because ~35ms / 10ms = 3 missed heartbeats >= miss_threshold(3).
        // With the old code (increment by 1), this would only be missed_count=1.
        let failed = detector.check_all();
        assert_eq!(
            detector.status(0x1234),
            NodeStatus::Failed,
            "node should be Failed after 3+ timeout intervals, even with one check call"
        );
        assert_eq!(failed.len(), 1);
    }

    #[test]
    fn test_loss_simulator() {
        let sim = LossSimulator::new(0.5);

        let mut dropped = 0;
        for _ in 0..1000 {
            if sim.should_drop() {
                dropped += 1;
            }
        }

        // Should be roughly 50% (allow wide margin for randomness)
        assert!(dropped > 300 && dropped < 700);
    }

    #[test]
    fn test_loss_simulator_burst() {
        let sim = LossSimulator::new(0.0).with_bursts(0.1, 5);

        let mut total_bursts = 0;
        let mut in_burst = false;
        for _ in 0..1000 {
            if sim.should_drop() {
                if !in_burst {
                    in_burst = true;
                    total_bursts += 1;
                }
            } else {
                in_burst = false;
            }
        }

        // Should have had some bursts
        assert!(total_bursts > 0);
    }

    #[test]
    fn test_burst_drops_exactly_burst_length_packets() {
        // Regression: a burst starting dropped the triggering packet AND then
        // burst_length more, for burst_length + 1 total drops per burst.
        //
        // We verify by directly inspecting burst_remaining after triggering.
        // With burst_prob = 1.0, the first call always starts a burst.
        let burst_len = 5u32;
        let sim = LossSimulator::new(0.0).with_bursts(1.0, burst_len);

        // First call: triggers burst, drops the triggering packet.
        assert!(sim.should_drop());
        // burst_remaining should be burst_length - 1 (since the trigger was the 1st drop)
        let remaining = sim.burst_remaining.load(Ordering::Relaxed);
        assert_eq!(
            remaining,
            (burst_len - 1) as u64,
            "after trigger, burst_remaining should be burst_length - 1, \
             not burst_length (which would cause burst_length + 1 total drops)"
        );

        // Drain the remaining burst
        for _ in 0..remaining {
            assert!(sim.should_drop());
        }

        // After exactly burst_length total drops, burst_remaining should be 0
        assert_eq!(sim.burst_remaining.load(Ordering::Relaxed), 0);
        assert_eq!(sim.total_dropped.load(Ordering::Relaxed), burst_len as u64);
    }

    #[test]
    fn test_circuit_breaker() {
        let cb = CircuitBreaker::new(3, 2, Duration::from_millis(50));

        assert_eq!(cb.state(), CircuitState::Closed);
        assert!(cb.allow());

        // Trip the breaker
        cb.record_failure();
        cb.record_failure();
        cb.record_failure();

        assert_eq!(cb.state(), CircuitState::Open);
        assert!(!cb.allow());

        // Wait for reset timeout
        std::thread::sleep(Duration::from_millis(60));

        // Should transition to half-open
        assert!(cb.allow());
        assert_eq!(cb.state(), CircuitState::HalfOpen);

        // Successes should close it
        cb.record_success();
        cb.record_success();
        assert_eq!(cb.state(), CircuitState::Closed);
    }

    #[test]
    fn test_regression_loss_simulator_burst_no_underflow() {
        // Regression: concurrent should_drop() calls could race on
        // burst_remaining decrement, wrapping u64 to MAX. The fix uses
        // compare_exchange_weak (CAS loop) instead of fetch_sub.
        use std::sync::Arc;

        let sim = Arc::new(LossSimulator::new(0.0).with_bursts(0.3, 10));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let sim = Arc::clone(&sim);
                std::thread::spawn(move || {
                    for _ in 0..5_000 {
                        sim.should_drop();
                    }
                })
            })
            .collect();

        for t in threads {
            t.join().unwrap();
        }

        let (total, dropped) = sim.stats();
        // burst_remaining should never have wrapped to u64::MAX, so
        // dropped can never exceed total.
        assert!(
            dropped <= total,
            "dropped ({dropped}) must not exceed total ({total}) — \
             would indicate burst_remaining underflow"
        );
        // Sanity: we actually ran packets
        assert_eq!(total, 8 * 5_000);
    }

    #[test]
    fn test_regression_circuit_breaker_concurrent_transitions() {
        // Regression: record_failure/record_success read state then
        // transitioned without holding the lock, allowing TOCTOU races
        // that could corrupt state. The fix holds the write lock across
        // the entire read-decide-transition path.
        use std::sync::Arc;

        let cb = Arc::new(CircuitBreaker::new(3, 2, Duration::from_millis(10)));

        let threads: Vec<_> = (0..8)
            .map(|i| {
                let cb = Arc::clone(&cb);
                std::thread::spawn(move || {
                    for _ in 0..2_000 {
                        if i % 2 == 0 {
                            cb.record_failure();
                        } else {
                            cb.record_success();
                        }
                    }
                })
            })
            .collect();

        for t in threads {
            t.join().unwrap();
        }

        // State must be one of the valid variants (not corrupted)
        let state = cb.state();
        assert!(
            state == CircuitState::Closed
                || state == CircuitState::Open
                || state == CircuitState::HalfOpen,
            "circuit breaker state is invalid after concurrent access"
        );
        // total_trips should be reasonable (not wildly inflated)
        let trips = cb.total_trips();
        // With 4 failure threads * 2000 calls, at most 8000 trips possible
        assert!(
            trips <= 8_000,
            "total_trips ({trips}) is unreasonably high, suggests corruption"
        );
    }

    #[test]
    fn test_regression_allow_does_not_undo_reset() {
        // Regression: allow() previously read state under the read lock,
        // dropped it, then called transition_to(HalfOpen) without
        // re-checking. A reset() that ran in that gap (transition_to
        // Closed) was silently overwritten when allow()'s transition_to
        // re-acquired the write lock and stamped HalfOpen on top.
        //
        // Fix: allow() holds the write lock across the read-decide-
        // transition path, so a state change between the fast-path read
        // and the slow-path write lock is observed before any
        // transition runs.
        //
        // The test repeatedly trips the breaker to Open, then races
        // allow() (in an observer thread) against reset() (on the main
        // thread). The reset_timeout is 1ns so allow() always sees the
        // timeout as elapsed and would transition to HalfOpen if it
        // could. Final state should always be Closed: either reset()
        // ran "after" allow()'s transition (write-lock serialization
        // guarantees Closed wins), or it ran "before" and allow()
        // observed Closed under the write lock and skipped the
        // transition. With the bug, some trials end in HalfOpen.
        use std::sync::atomic::{AtomicU8, Ordering};
        use std::sync::Arc;
        use std::thread;

        const TRIALS: u32 = 5_000;

        let cb = Arc::new(CircuitBreaker::new(1, 1, Duration::from_nanos(1)));
        let signal = Arc::new(AtomicU8::new(0)); // 0=idle, 1=run, 2=stop

        let cb_observer = cb.clone();
        let signal_observer = signal.clone();
        let observer = thread::spawn(move || loop {
            match signal_observer.load(Ordering::Acquire) {
                0 => std::hint::spin_loop(),
                1 => {
                    cb_observer.allow();
                    signal_observer.store(0, Ordering::Release);
                }
                _ => return,
            }
        });

        let mut bug_count = 0u32;
        for _ in 0..TRIALS {
            // Trip Closed → Open (failure_threshold = 1).
            cb.record_failure();
            assert_eq!(cb.state(), CircuitState::Open);

            // Hand off to observer; race reset() against its allow().
            signal.store(1, Ordering::Release);
            cb.reset();
            while signal.load(Ordering::Acquire) != 0 {
                std::hint::spin_loop();
            }

            if cb.state() != CircuitState::Closed {
                bug_count += 1;
                // Recover for the next trial so the assertion below
                // surfaces the race count, not a stuck state.
                cb.reset();
            }
        }

        signal.store(2, Ordering::Release);
        observer.join().unwrap();

        assert_eq!(
            bug_count, 0,
            "{bug_count} of {TRIALS} trials ended in non-Closed state — \
             allow() transitioned to HalfOpen on top of a fresh reset()"
        );
    }

    #[test]
    fn test_recovery_manager() {
        let mgr = RecoveryManager::new();

        // Failure with alternates
        let action = mgr.on_failure(0x1234, vec![0x5678, 0x9ABC]);
        match action {
            RecoveryAction::Reroute { via } => {
                assert_eq!(via, vec![0x5678, 0x9ABC]);
            }
            _ => panic!("expected reroute"),
        }

        // Failure without alternates
        let action = mgr.on_failure(0x2222, vec![]);
        match action {
            RecoveryAction::Queue => {}
            _ => panic!("expected queue"),
        }

        assert!(mgr.is_failed(0x1234));
        assert!(mgr.is_failed(0x2222));

        // Recovery
        mgr.on_recovery(0x1234);
        assert!(!mgr.is_failed(0x1234));

        let stats = mgr.stats();
        assert_eq!(stats.reroutes, 1);
        assert_eq!(stats.queued, 1);
    }

    /// Pin: a flapping peer (fail, retry, fail, retry, ...) must
    /// reach `max_retries` and be dropped. Pre-fix `on_failure`
    /// unconditionally re-`insert`-ed the node, resetting
    /// `retry_count` to 0 every time, so `get_action` never saw
    /// the count climb past 1 and the node was retried forever.
    #[test]
    fn on_failure_preserves_retry_count_on_repeat() {
        let mgr = RecoveryManager::new();
        let node = 0x42u64;
        let max_retries = 3u32;

        // Failure 1 → enters the failed list with retry_count=0,
        // no alternates so action is Queue.
        let action = mgr.on_failure(node, vec![]);
        assert!(matches!(action, RecoveryAction::Queue));

        // Drive `get_action` to bump retry_count up to the cap.
        for expected_count in 1..=max_retries {
            match mgr.get_action(node, max_retries) {
                RecoveryAction::Retry { .. } => {}
                other => panic!(
                    "expected Retry on attempt {} (count would become {}), got {:?}",
                    expected_count, expected_count, other
                ),
            }
        }

        // Now simulate a re-failure WITHOUT recovery in between
        // (the flapping case). Pre-fix this re-`insert`-ed and
        // wiped `retry_count` back to 0, restoring an unbounded
        // retry budget.
        let _ = mgr.on_failure(node, vec![]);

        // The very next `get_action` must return Drop — the
        // budget set by the prior Retries should still apply.
        match mgr.get_action(node, max_retries) {
            RecoveryAction::Drop { .. } => {}
            other => panic!(
                "expected Drop after exhausting retries across a flap; got {:?} \
                 (pre-fix on_failure reset retry_count to 0 on repeat)",
                other
            ),
        }
    }

    /// PART-07 review: a queued node whose repeat failure brings an
    /// alternate route returned `Reroute` but stayed in the queue, so
    /// `queued_count()` reported it as waiting without one.
    #[test]
    fn a_node_that_gains_an_alternate_leaves_the_recovery_queue() {
        let mgr = RecoveryManager::new();
        assert!(matches!(
            mgr.on_failure(0x12, vec![]),
            RecoveryAction::Queue
        ));
        assert_eq!(mgr.queued_count(), 1);
        assert!(matches!(
            mgr.on_failure(0x12, vec![0xA2]),
            RecoveryAction::Reroute { .. }
        ));
        assert_eq!(
            mgr.queued_count(),
            0,
            "a rerouted node is not waiting without an alternate"
        );
    }

    /// PART-07: the recovery queue had no drain. Every no-alternate
    /// failure appended an entry and recovery never removed it, so
    /// fail/recover cycles grew it for the manager's lifetime.
    #[test]
    fn recovery_queue_entries_drain_on_recovery() {
        let mgr = RecoveryManager::new();
        for _ in 0..100 {
            assert!(matches!(
                mgr.on_failure(0x10, vec![]),
                RecoveryAction::Queue
            ));
            mgr.on_recovery(0x10);
        }
        assert_eq!(mgr.queued_count(), 0, "recovered nodes leave the queue");

        // A node that fails again while still waiting is queued once.
        let _ = mgr.on_failure(0x11, vec![]);
        let _ = mgr.on_failure(0x11, vec![]);
        assert_eq!(mgr.queued_count(), 1);
        assert_eq!(
            mgr.stats().queued,
            102,
            "the Queue-action counter is unchanged"
        );
    }

    /// PART-08: a repeat failure reporting NO alternates (the old
    /// reroute is gone) kept the obsolete alternate, so every later
    /// `get_action` rerouted through it and never reached retry/drop.
    #[test]
    fn an_empty_alternate_update_clears_the_obsolete_reroute() {
        let mgr = RecoveryManager::new();
        let node = 0x77u64;
        assert!(matches!(
            mgr.on_failure(node, vec![0xA1]),
            RecoveryAction::Reroute { .. }
        ));
        assert!(matches!(
            mgr.on_failure(node, vec![]),
            RecoveryAction::Queue
        ));
        match mgr.get_action(node, 3) {
            RecoveryAction::Retry { .. } => {}
            other => panic!("the vanished alternate must not be rerouted through: {other:?}"),
        }
    }

    /// Pin: a repeat `on_failure` carrying newly-discovered
    /// alternates must update the alternates list (so a node
    /// that was unreachable can become reroutable when topology
    /// changes), but must NOT reset `retry_count`.
    #[test]
    fn on_failure_repeat_updates_alternates_without_resetting_count() {
        let mgr = RecoveryManager::new();
        let node = 0x99u64;
        let max_retries = 2u32;

        // First failure with no alternates → Queue.
        let _ = mgr.on_failure(node, vec![]);
        // Bump the retry count once via get_action.
        let _ = mgr.get_action(node, max_retries);

        // Second failure now learns of an alternate — semantics
        // should switch to Reroute, but the prior retry_count
        // must be preserved.
        let action = mgr.on_failure(node, vec![0xDEAD]);
        match action {
            RecoveryAction::Reroute { via } => assert_eq!(via, vec![0xDEAD]),
            other => panic!("expected Reroute, got {:?}", other),
        }

        // One more get_action without alternates path: clear
        // alternates and confirm retry budget is exhausted at
        // max_retries (count was 1 after first get_action; one
        // more retry brings it to 2; the next call must Drop).
        if let Some(mut s) = mgr.failed_nodes.get_mut(&node) {
            s.alternates.clear();
        }
        let _ = mgr.get_action(node, max_retries); // count → 2 (== max)
        match mgr.get_action(node, max_retries) {
            RecoveryAction::Drop { .. } => {}
            other => panic!("expected Drop after exhausting retries; got {:?}", other),
        }
    }

    /// Regression: BUG_REPORT.md #14 — `heartbeat` and `check_all`
    /// previously invoked the user-supplied recovery / failure
    /// callbacks while still holding the DashMap shard's write
    /// lock (`and_modify` / `iter_mut` respectively). A callback
    /// that re-entered the failure detector — calling
    /// `heartbeat` / `status` / `is_failed` for *any* node — could
    /// deadlock if it hashed to the same shard, and at minimum
    /// serialized concurrent heartbeats hashing to that shard
    /// behind the user code.
    ///
    /// The fix: collect the "should I notify?" signal inside the
    /// closure / loop, drop the shard locks, then fire the
    /// callbacks. We pin this by setting a callback that calls
    /// back into the detector's `status()` (which acquires a
    /// read lock on the same shard). With the bug present, this
    /// deadlocks; with the fix, it returns successfully.
    #[test]
    fn callbacks_run_after_shard_lock_release() {
        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
        use std::sync::Arc;

        let detector = Arc::new(FailureDetector::with_config(FailureDetectorConfig {
            timeout: Duration::from_millis(10),
            miss_threshold: 1,
            suspicion_threshold: 1,
            cleanup_interval: Duration::from_secs(60),
        }));

        let detector_for_cb = Arc::clone(&detector);
        let observed = Arc::new(AtomicBool::new(false));
        let observed_clone = Arc::clone(&observed);

        // The recovery callback re-enters `status()`, which must
        // be able to acquire a read lock on the same DashMap
        // shard the recovery path is mutating. With the pre-fix
        // code (callback under `and_modify`'s write lock), this
        // would deadlock on a single-shard DashMap.
        let detector_arc = Arc::new(
            // Re-create using the constructor that accepts a
            // callback. We'll thread it via the public setter.
            FailureDetector::with_config(FailureDetectorConfig {
                timeout: Duration::from_millis(10),
                miss_threshold: 1,
                suspicion_threshold: 1,
                cleanup_interval: Duration::from_secs(60),
            })
            .on_recovery(move |event| {
                // Re-enter the same detector; observable proof
                // we got here without a deadlock.
                let _ = detector_for_cb.status(event.node_id);
                observed_clone.store(true, AtomicOrdering::SeqCst);
            }),
        );

        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        // Drive node into Failed state, then heartbeat to recover.
        detector_arc.heartbeat(0x4242, addr);
        std::thread::sleep(Duration::from_millis(25));
        let _ = detector_arc.check_all();
        assert_eq!(detector_arc.status(0x4242), NodeStatus::Failed);

        // This call would deadlock under the pre-fix code.
        detector_arc.heartbeat(0x4242, addr);

        assert!(
            observed.load(AtomicOrdering::SeqCst),
            "recovery callback must have run (and re-entered status()) — \
             a deadlock here would manifest as the test hanging (#14)"
        );
        let _ = detector;
    }

    /// Pin: `get_action` on a node not in the failed list must
    /// return a non-zero retry delay. Pre-fix the unfailed-node
    /// branch returned `Retry { delay_ms: 0 }`, which a caller
    /// dutifully respecting the delay would busy-loop on,
    /// pegging a CPU. The fix returns the same first-step
    /// backoff (100ms) the failed-node path uses on retry 1, so
    /// the caller paces itself even when `get_action` was
    /// called by mistake on a healthy node.
    #[test]
    fn get_action_on_unfailed_node_does_not_busy_loop() {
        let mgr = RecoveryManager::new();
        let untracked = 0xDEAD_BEEFu64;

        // Sanity: node is not in the failed list.
        assert!(
            !mgr.is_failed(untracked),
            "precondition: node must not be tracked as failed"
        );

        let action = mgr.get_action(untracked, 3);
        match action {
            RecoveryAction::Retry { delay_ms } => {
                assert!(
                    delay_ms > 0,
                    "regression: get_action on an unfailed node returned \
                     Retry {{ delay_ms: 0 }} — a delay-respecting caller \
                     would busy-loop on this and saturate a CPU"
                );
                assert_eq!(
                    delay_ms, 100,
                    "first-step backoff should match the failed-node \
                     path's retry-1 delay (100ms) so callers pace \
                     consistently across both branches"
                );
            }
            other => panic!("unfailed-node branch must return Retry, got {:?}", other),
        }
    }

    /// Circuit-breaker HalfOpen → Open on a single failure.
    ///
    /// The existing `test_circuit_breaker` covers Closed → Open
    /// → HalfOpen → Closed, but never the HalfOpen → Open arm
    /// at L646-L656. That arm is the "probe failed, snap back to
    /// open" path. A regression here means a half-open probe
    /// that fails would NOT trip back to open — a known-broken
    /// backend would continue receiving probe traffic indefinitely
    /// instead of waiting another reset_timeout cycle.
    #[test]
    fn circuit_breaker_half_open_failure_trips_back_to_open() {
        // `from_nanos(1)` lets `allow()` see the reset_timeout as
        // already elapsed without a real-time sleep — same trick
        // as `test_regression_allow_does_not_undo_reset`. The
        // trade-off is that after the HalfOpen → Open snap-back,
        // any further `allow()` call would also see the timeout
        // elapsed and immediately transition back to HalfOpen.
        // The decisive observable for this regression is the
        // state right after `record_failure()`, not what `allow()`
        // returns on the next call.
        let cb = CircuitBreaker::new(2, 2, Duration::from_nanos(1));

        // Open the breaker.
        cb.record_failure();
        cb.record_failure();
        assert_eq!(cb.state(), CircuitState::Open);

        // Probe — moves to HalfOpen.
        assert!(
            cb.allow(),
            "expected allow() to admit a probe after reset_timeout"
        );
        assert_eq!(cb.state(), CircuitState::HalfOpen);

        // Single failure in HalfOpen must trip back to Open.
        cb.record_failure();
        assert_eq!(
            cb.state(),
            CircuitState::Open,
            "HalfOpen + failure must snap back to Open; \
             a regression here keeps probing a broken backend",
        );
    }

    /// Pin: the `Default` for `FailureDetectorConfig` is what
    /// `FailureDetector::new()` installs, and downstream timing
    /// (heartbeat windows, suspicion → failure escalation, the
    /// 30s cleanup cadence that frees stale-node memory) depends
    /// on the specific values. A refactor that bumps `timeout`
    /// to 50s or drops `cleanup_interval` to 3s would silently
    /// change failure-detection latency in every default-config
    /// caller — pin the load-bearing values.
    #[test]
    fn failure_detector_config_default_values() {
        let cfg = FailureDetectorConfig::default();
        assert_eq!(cfg.timeout, Duration::from_secs(5));
        assert_eq!(cfg.miss_threshold, 3);
        assert_eq!(cfg.suspicion_threshold, 2);
        assert_eq!(cfg.cleanup_interval, Duration::from_secs(30));
    }

    /// `suspected_nodes` / `healthy_nodes` filter the tracked
    /// nodes by `NodeStatus`. A regression that swaps the two
    /// (or aliases either to `failed_nodes`) would mis-route
    /// every operator query — dashboards would render Suspected
    /// nodes as Healthy or vice versa.
    #[test]
    fn suspected_and_healthy_nodes_filter_by_status() {
        let detector = FailureDetector::new();
        // Seed three nodes in distinct states by manipulating
        // the internal `nodes` map directly (the same trick
        // existing tests use to stage failure-detector state
        // without sleeping out real timeouts).
        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        detector.heartbeat(1, addr);
        detector.heartbeat(2, addr);
        detector.heartbeat(3, addr);
        // Drop their statuses into known classes.
        detector.nodes.get_mut(&2).unwrap().status = NodeStatus::Suspected;
        detector.nodes.get_mut(&3).unwrap().status = NodeStatus::Failed;

        let mut healthy = detector.healthy_nodes();
        healthy.sort_unstable();
        assert_eq!(healthy, vec![1]);

        let suspected = detector.suspected_nodes();
        assert_eq!(suspected, vec![2]);
    }

    /// `cleanup` is rate-limited by `cleanup_interval`. Two
    /// calls within the interval must return early (no nodes
    /// scanned, no removals) so a hot loop can't pin the mutex
    /// or thrash DashMap iteration.
    #[test]
    fn cleanup_returns_zero_within_cleanup_interval() {
        let detector = FailureDetector::with_config(FailureDetectorConfig {
            cleanup_interval: Duration::from_secs(60),
            ..Default::default()
        });
        // Force `last_cleanup` to "just now" so the rate-limit
        // gate fires.
        *detector.last_cleanup.lock() = Instant::now();
        assert_eq!(
            detector.cleanup(),
            0,
            "cleanup called inside the rate-limit window must return 0 without scanning",
        );
    }

    /// `LossSimulator::effective_loss_rate` returns `0.0` on the
    /// divide-by-zero guard (no packets observed) and a real
    /// ratio once packets have flowed. Operator dashboards
    /// reading this on a freshly-started simulator must see 0,
    /// not `NaN` from `0/0`.
    #[test]
    fn loss_simulator_effective_loss_rate_handles_div_by_zero_and_ratio() {
        let sim = LossSimulator::new(1.0); // drop everything
        assert_eq!(sim.effective_loss_rate(), 0.0, "no packets → 0, not NaN");

        // Drive 4 should_drop() calls — with prob 1.0 every
        // packet is dropped, so the ratio reads 4/4 = 1.0.
        for _ in 0..4 {
            let _ = sim.should_drop();
        }
        let rate = sim.effective_loss_rate();
        assert!(
            (rate - 1.0).abs() < 1e-6,
            "expected loss_rate ≈ 1.0 after 4 drops; got {rate}",
        );

        // reset() zeroes the counters AND the burst state. The
        // post-reset rate is 0/0 → the div-by-zero guard fires
        // again.
        sim.reset();
        assert_eq!(sim.total_packets.load(Ordering::Relaxed), 0);
        assert_eq!(sim.total_dropped.load(Ordering::Relaxed), 0);
        assert_eq!(sim.burst_remaining.load(Ordering::Relaxed), 0);
        assert!(!sim.in_burst.load(Ordering::Relaxed));
        assert_eq!(sim.effective_loss_rate(), 0.0);
    }
}
