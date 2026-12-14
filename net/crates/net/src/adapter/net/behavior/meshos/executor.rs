//! The action executor — drains the
//! [`super::action::PendingAction`] queue the
//! [`super::event_loop::MeshOsLoop`] fills, runs each action
//! through the Phase G [`super::backpressure::BackpressureState::admit`]
//! gate, and dispatches to a pluggable
//! [`ActionDispatcher`].
//!
//! Locked decision #4 (action emission ≠ action execution): the
//! executor is a separate task, not inlined in reconcile.
//! Locked decision #10 (single backpressure layer): every
//! action passes through one admit; deferrals re-enter via a
//! per-executor `BinaryHeap` keyed by retry deadline; gates
//! drop with a structured failure record.
//!
//! Phase-A through G shipped the upstream side (event loop +
//! state + reconcile + gate); this module is the downstream
//! consumer. The dispatcher itself is pluggable — a
//! [`LoggingDispatcher`] ships for bootstrap / tests, and the
//! production path will wrap [`super::action::MeshOsAction`]
//! variants over the existing `DaemonRegistry`, migration
//! orchestrator, and `MeshNode::send_subprotocol` paths.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use futures::FutureExt;
use parking_lot::{Mutex, RwLock};
use tokio::sync::mpsc;
use tokio::time::sleep_until;

use super::action::{MeshOsAction, PendingAction};
use super::backpressure::{AdmissionResult, BackpressureState, ClusterBackpressureChange};
use super::chain::{
    append_dispatched, append_failed, append_gated, ActionChainAppender, AppendError,
    NoOpActionChainAppender,
};
use super::config::MeshOsConfig;
use super::snapshot::{FailureRecord, RECENT_FAILURES_CAPACITY};

/// Pluggable action sink. The executor calls `dispatch` once
/// per admitted action; the impl owns the substrate-side
/// wiring (daemon registry, migration orchestrator, MeshDB
/// admin commits, etc.).
///
/// Returns a [`BoxFuture`] so the trait stays dyn-compatible;
/// production dispatchers spawn substrate-side futures
/// themselves rather than blocking the executor task.
pub trait ActionDispatcher: Send + Sync + 'static {
    /// Dispatch an admitted action. Errors record on the
    /// recent-failures ring buffer; the action is not retried
    /// (admit / defer is the retry surface).
    fn dispatch<'a>(&'a self, action: MeshOsAction) -> BoxFuture<'a, Result<(), DispatchError>>;

    /// Cluster-wide backpressure flag transitioned. The executor
    /// invokes this once per edge crossing — `Asserted` when the
    /// action-queue depth crosses the high-water mark, `Released`
    /// when it drops below the low-water mark. Production
    /// dispatchers fan `DaemonControl::BackpressureOn { level }` /
    /// `DaemonControl::BackpressureOff` out to supervised daemons
    /// so they can shed optional work. Default impl is a no-op —
    /// dispatchers that don't supervise daemons (e.g. the test
    /// logger) can ignore the hook.
    fn on_cluster_backpressure(&self, _change: ClusterBackpressureChange) {}
}

/// Dispatch error surface. Carries the operator-readable reason
/// and an optional retry hint — the executor honors the hint
/// by re-queuing the action through `admit()` after the hint
/// elapses (if any).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DispatchError {
    /// Operator-readable reason.
    pub reason: String,
    /// Optional retry hint — if `Some`, the executor re-enters
    /// the action through `admit()` after this duration. `None`
    /// drops the action (the typical case — admit is the retry
    /// surface).
    pub retry_after: Option<Duration>,
}

impl DispatchError {
    /// Construct a non-retried error.
    pub fn drop(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            retry_after: None,
        }
    }

    /// Construct a retried error.
    pub fn retry(reason: impl Into<String>, after: Duration) -> Self {
        Self {
            reason: reason.into(),
            retry_after: Some(after),
        }
    }
}

/// Logging-only dispatcher. Records every admitted action in an
/// internal `Mutex<Vec<MeshOsAction>>` and returns `Ok(())`.
/// Useful for bootstrap (before real subsystem wiring lands) +
/// the executor's unit tests.
#[derive(Debug, Default)]
pub struct LoggingDispatcher {
    log: Mutex<Vec<MeshOsAction>>,
    fail_next: Mutex<Option<DispatchError>>,
    backpressure_log: Mutex<Vec<ClusterBackpressureChange>>,
}

impl LoggingDispatcher {
    /// Construct an empty logger.
    pub fn new() -> Self {
        Self::default()
    }

    /// Snapshot of the actions dispatched so far.
    pub fn log(&self) -> Vec<MeshOsAction> {
        self.log.lock().clone()
    }

    /// Inject an error to surface on the next `dispatch` call.
    /// Used by tests to exercise the retry / drop paths.
    pub fn fail_next(&self, err: DispatchError) {
        *self.fail_next.lock() = Some(err);
    }

    /// Snapshot of the cluster-backpressure transitions the
    /// executor has surfaced through `on_cluster_backpressure`.
    pub fn backpressure_log(&self) -> Vec<ClusterBackpressureChange> {
        self.backpressure_log.lock().clone()
    }
}

impl ActionDispatcher for LoggingDispatcher {
    fn dispatch<'a>(&'a self, action: MeshOsAction) -> BoxFuture<'a, Result<(), DispatchError>> {
        Box::pin(async move {
            if let Some(err) = self.fail_next.lock().take() {
                return Err(err);
            }
            self.log.lock().push(action);
            Ok(())
        })
    }

    fn on_cluster_backpressure(&self, change: ClusterBackpressureChange) {
        self.backpressure_log.lock().push(change);
    }
}

/// Counters the executor maintains for diagnostics / Deck
/// rendering. Returned by [`ActionExecutor::run`] when the
/// task exits; sampled live via [`ExecutorHandle::stats`].
#[derive(Debug, Default)]
pub struct ExecutorStats {
    /// Total actions admitted + successfully dispatched.
    pub dispatched: AtomicU64,
    /// Total actions that ended without being dispatched for a reason
    /// other than a gate (gates count in `gated`): a dispatch error
    /// without a retry, an exhausted defer or retry budget, a deferred
    /// action cancelled when the input closed (MOS-02), and an action
    /// superseded by the desired state or the maintenance hold before
    /// dispatch (MOS-10, MOS-07).
    pub failed: AtomicU64,
    /// Total actions deferred via `AdmissionResult::Defer`.
    /// Re-admits count here each time, so a flapping action
    /// inflates the metric — the queue-depth gauge is the
    /// healthy signal, not this counter.
    pub deferred: AtomicU64,
    /// Total actions hard-gated via `AdmissionResult::Gate`.
    pub gated: AtomicU64,
    /// Total actions retried via a dispatch error's
    /// `retry_after` hint.
    pub dispatch_retries: AtomicU64,
    /// Number of cluster-backpressure assert transitions
    /// surfaced to the dispatcher.
    pub cluster_backpressure_asserts: AtomicU64,
    /// Number of cluster-backpressure release transitions
    /// surfaced to the dispatcher.
    pub cluster_backpressure_releases: AtomicU64,
    /// Total times an `append_dispatched` / `append_failed` /
    /// `append_gated` / `append_deferred` call returned an error.
    /// The dispatch itself already succeeded (or hit its terminal
    /// state) when this counter ticks — the chain record is
    /// missing for that action, but the action's effect is real.
    /// Non-zero indicates the chain appender is dropping records;
    /// in-memory ring and dispatcher state remain consistent.
    pub chain_append_failures: AtomicU64,
}

impl ExecutorStats {
    fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Feedback from the executor to the event loop: actions the
/// executor ended without applying (gated, failed without a retry,
/// out of defer or retry budget, cancelled at close). The loop
/// committed suppression state for some of them when it handed them
/// over, and rolls that back when it drains this (MOS-04). Shared
/// between the two halves by the runtime; see
/// [`ActionExecutor::with_unapplied_feedback`].
pub type UnappliedActions = Arc<Mutex<Vec<PendingAction>>>;

/// The event loop's current desired state and maintenance hold,
/// republished whenever either changes, so the executor can drop a
/// queued or deferred action they have since withdrawn (MOS-10, MOS-07
/// review). See [`ActionExecutor::with_desired_view`].
pub type DesiredView = Arc<arc_swap::ArcSwap<super::state::IntentView>>;

/// Whether the event loop commits suppression state for `action` at
/// handoff, so its failure has to be fed back.
fn carries_suppression(action: &MeshOsAction) -> bool {
    matches!(
        action,
        MeshOsAction::MarkAvoid { .. }
            | MeshOsAction::ApplyBackoff { .. }
            | MeshOsAction::RequestEviction { .. }
    )
}

/// Internal heap entry — `Reverse<Instant>` so the smallest
/// retry deadline is popped first.
struct DeferredEntry {
    retry_at: Instant,
    action: PendingAction,
    /// Number of times this action has been deferred. Capped by
    /// `BackpressureConfig::max_defer_count`; past the cap the
    /// executor drops the action with a structured failure
    /// record rather than keep it on the heap forever.
    defer_count: u32,
}

impl PartialEq for DeferredEntry {
    fn eq(&self, other: &Self) -> bool {
        self.retry_at == other.retry_at
    }
}
impl Eq for DeferredEntry {}
impl PartialOrd for DeferredEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for DeferredEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Min-heap by retry_at: smallest first.
        Reverse(self.retry_at).cmp(&Reverse(other.retry_at))
    }
}

/// The executor task body. Owns:
///
/// - the receiver side of the loop's action queue,
/// - a [`BackpressureState`] (Phase G),
/// - the dispatcher,
/// - the deferred-retry heap.
///
/// Construct via [`ActionExecutor::new`]; drive via
/// [`ActionExecutor::run`].
pub struct ActionExecutor<D: ActionDispatcher> {
    actions_rx: mpsc::Receiver<PendingAction>,
    config: Arc<MeshOsConfig>,
    backpressure: BackpressureState,
    dispatcher: Arc<D>,
    deferred: BinaryHeap<DeferredEntry>,
    /// Bounded ring of recent dispatch failures. Shared with the
    /// loop so the snapshot publish path can copy it into the
    /// `MeshOsSnapshot::recent_failures` field without going
    /// through the chain-fold path (which requires a real
    /// `ActionChainAppender` to be wired). Writer is the
    /// executor task; reader is the loop task on every publish.
    recent_failures: Arc<RwLock<VecDeque<FailureRecord>>>,
    /// Monotonic counter the executor stamps onto every
    /// `FailureRecord` it pushes. Same dedup primitive as the
    /// admin audit ring's seq — the Deck SDK's
    /// `subscribe_failures` stream uses it. Shared via
    /// `Arc<AtomicU64>` because the loop also records failures
    /// (e.g. migration-abort dispatch errors) and needs to
    /// stamp the same monotonic sequence — without the shared
    /// counter, loop-recorded failures would collide with
    /// executor-recorded ones at the SDK dedup gate.
    failure_seq: Arc<AtomicU64>,
    /// Orders failure records across the executor's and the loop's
    /// writers: each allocates its sequence, appends to the chain and
    /// pushes to the ring under this lock, so both grow in sequence
    /// order (MOS-11) while the ring itself is write-locked only for
    /// the push, never across the appender's I/O. Shared with the loop
    /// through [`Self::failure_order_handle`].
    failure_order: Arc<Mutex<()>>,
    /// Failure chain appender. Production deployments wire a
    /// `TypedRedexFile<FailureRecord>` here so the failure
    /// ring's bounded history extends to cluster-lifetime
    /// replay. Default is `NoOpFailureChainAppender` — only
    /// the in-memory ring is observable when no chain is
    /// wired.
    failure_appender: Arc<dyn super::failure_chain::FailureChainAppender>,
    stats: Arc<ExecutorStats>,
    /// Optional action-chain appender. Each admit/dispatch
    /// outcome appends an [`super::chain::ActionChainRecord`].
    /// Defaults to [`NoOpActionChainAppender`] — a real
    /// appender wires only when a chain consumer is set up.
    chain_appender: Arc<dyn ActionChainAppender>,
    /// Where actions that ended unapplied are reported back to the
    /// loop. `None` (the default) reports nothing.
    unapplied: Option<UnappliedActions>,
    /// The loop's desired state and this node's id, for revalidating
    /// deferred actions before their retry. `None` (the default)
    /// retries them as they were.
    desired: Option<(DesiredView, super::event::NodeId)>,
}

impl<D: ActionDispatcher> ActionExecutor<D> {
    /// Build an executor. `actions_rx` is the loop's queue
    /// (returned by [`super::event_loop::MeshOsLoop::new`]).
    pub fn new(
        actions_rx: mpsc::Receiver<PendingAction>,
        config: Arc<MeshOsConfig>,
        dispatcher: Arc<D>,
    ) -> Self {
        Self {
            actions_rx,
            config,
            backpressure: BackpressureState::new(),
            dispatcher,
            deferred: BinaryHeap::new(),
            recent_failures: Arc::new(RwLock::new(VecDeque::with_capacity(
                RECENT_FAILURES_CAPACITY,
            ))),
            failure_seq: Arc::new(AtomicU64::new(0)),
            failure_order: Arc::new(Mutex::new(())),
            failure_appender: super::failure_chain::no_op_arc(),
            stats: Arc::new(ExecutorStats::default()),
            chain_appender: Arc::new(NoOpActionChainAppender),
            unapplied: None,
            desired: None,
        }
    }

    /// Revalidate each deferred action against `desired` (the event
    /// loop's view, given to
    /// [`MeshOsLoop::with_desired_view`](super::event_loop::MeshOsLoop::with_desired_view);
    /// the runtime wires both) before its retry. An action the
    /// desired state now contradicts — a start for a daemon whose
    /// intent here became `Stop` or whose pin moved away, a stop for
    /// one that became `Run`, a pull or drop for a chain whose local
    /// intent flipped — is not dispatched; it ends as a recorded
    /// failure.
    pub fn with_desired_view(
        mut self,
        desired: DesiredView,
        this_node: super::event::NodeId,
    ) -> Self {
        self.desired = Some((desired, this_node));
        self
    }

    /// Whether the desired state now contradicts a deferred action
    /// (MOS-10).
    fn superseded(&self, action: &MeshOsAction) -> bool {
        self.desired
            .as_ref()
            .is_some_and(|(view, this_node)| view.load().supersedes(action, *this_node))
    }

    /// Report actions that end without being applied (gated, failed
    /// without a retry, out of defer or retry budget, cancelled at
    /// close) into `unapplied`, for the event loop to roll back the
    /// suppression state it committed at handoff. Give the same
    /// handle to
    /// [`MeshOsLoop::with_executor_unapplied`](super::event_loop::MeshOsLoop::with_executor_unapplied);
    /// the runtime does. Only actions that carry suppression state
    /// (`MarkAvoid`, `ApplyBackoff`, `RequestEviction`) are reported.
    pub fn with_unapplied_feedback(mut self, unapplied: UnappliedActions) -> Self {
        self.unapplied = Some(unapplied);
        self
    }

    /// Report `action` as ended without being applied (MOS-04).
    fn note_unapplied(&self, action: &PendingAction) {
        if let Some(unapplied) = self.unapplied.as_ref() {
            if carries_suppression(&action.action) {
                unapplied.lock().push(action.clone());
            }
        }
    }

    /// Attach a [`super::failure_chain::FailureChainAppender`].
    /// The executor's `record_failure` path dual-writes every
    /// failure to both the in-memory ring (snapshot readable)
    /// and this appender (chain-backed history). Without an
    /// explicit appender the executor uses the no-op default.
    pub fn with_failure_appender(
        mut self,
        appender: Arc<dyn super::failure_chain::FailureChainAppender>,
    ) -> Self {
        self.failure_appender = appender;
        self
    }

    /// Clone the shared recent-failures ring. The runtime hands
    /// this to the loop so the snapshot publish path can copy it
    /// into the [`super::snapshot::MeshOsSnapshot::recent_failures`]
    /// field — the chain-fold path is not the only failure
    /// surface.
    pub fn recent_failures_handle(&self) -> Arc<RwLock<VecDeque<FailureRecord>>> {
        Arc::clone(&self.recent_failures)
    }

    /// Clone the shared failure-seq counter. The loop side
    /// records its own failures (e.g. migration-abort
    /// dispatcher errors) and needs the same monotonic
    /// sequence so SDK consumers' dedup gate doesn't see
    /// colliding `seq` values.
    pub fn failure_seq_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.failure_seq)
    }

    /// Clone the lock that orders failure records across the executor
    /// and the loop. Give it to
    /// [`MeshOsLoop::with_executor_failure_order`](super::event_loop::MeshOsLoop::with_executor_failure_order);
    /// the runtime does.
    pub fn failure_order_handle(&self) -> Arc<Mutex<()>> {
        Arc::clone(&self.failure_order)
    }

    /// Clone the shared failure-chain appender. The loop side
    /// dual-writes records via its internal
    /// `record_runtime_failure` helper so the durable chain
    /// history covers loop-side failures too, not just
    /// executor-side dispatch failures.
    pub fn failure_appender_handle(&self) -> Arc<dyn super::failure_chain::FailureChainAppender> {
        Arc::clone(&self.failure_appender)
    }

    /// Builder: install an action-chain appender. The default
    /// `NoOpActionChainAppender` swallows every record; a real
    /// appender (e.g. one writing to a RedEX chain consumed by
    /// `MeshOsSnapshotFold`) takes over per-action recording.
    pub fn with_chain_appender(mut self, appender: Arc<dyn ActionChainAppender>) -> Self {
        self.chain_appender = appender;
        self
    }

    /// Handle on the executor's live state — `stats` + the
    /// recent-failures snapshot. Cheap to clone (Arc /
    /// fixed-size copies). Useful for Phase F snapshot
    /// building from outside the task.
    pub fn handle(&self) -> ExecutorHandle {
        ExecutorHandle {
            stats: Arc::clone(&self.stats),
        }
    }

    /// Clone the stats `Arc`. Useful for the [`super::runtime::MeshOsRuntime`]
    /// stitching layer, which holds the Arc across `run()`'s
    /// consumption of `self`.
    pub fn stats_arc(&self) -> Arc<ExecutorStats> {
        Arc::clone(&self.stats)
    }

    /// Drive the executor until either the action receiver
    /// closes (the loop dropped its sender) or the inner
    /// dispatcher panics. Returns the accumulated stats.
    ///
    /// Deferred actions still waiting for their retry when the
    /// receiver closes are cancelled, each recorded as a failure
    /// (MOS-02).
    #[expect(
        clippy::expect_used,
        reason = "tokio::select arm is gated on `next_deadline.is_some()` which means the prior `peek()` returned Some; pop() on the same heap must succeed"
    )]
    pub async fn run(mut self) -> Arc<ExecutorStats> {
        // Periodic idle tick. The cluster-backpressure release
        // edge only fires inside `handle_one_retry`, so a queue
        // that drains below the low-water mark while no fresh
        // action arrives would otherwise leave daemons throttled
        // forever in a quiet steady-state cluster. The tick polls
        // the live queue depth on every 100 ms boundary so the
        // release surfaces independently of incoming actions.
        let mut idle_tick = tokio::time::interval(Duration::from_millis(100));
        idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let next_deadline = self.deferred.peek().map(|e| e.retry_at);
            tokio::select! {
                action = self.actions_rx.recv() => {
                    let Some(action) = action else { break };
                    // MOS-07 review: an action queued before the
                    // desired state or local maintenance changed is
                    // checked too (a StartDaemon queued just before a
                    // drain began would otherwise undo it).
                    if self.superseded(&action.action) {
                        self.drop_superseded(action);
                        continue;
                    }
                    self.handle_one(action).await;
                }
                _ = sleep_until_opt(next_deadline), if next_deadline.is_some() => {
                    // SAFETY: peek above returned Some.
                    let due = self.deferred.pop().expect("deferred heap non-empty");
                    // BUG_AUDIT_2026_11_14 MOS-10: a deferred action is
                    // checked against the current desired state before
                    // its retry. It used to be dispatched as emitted, so
                    // a start whose intent had since become Stop (or
                    // whose pin had moved) still ran, and while the
                    // daemon was Stopped reconcile had no stop to undo it.
                    if self.superseded(&due.action.action) {
                        self.drop_superseded(due.action);
                        continue;
                    }
                    self.handle_one_retry(due.action, due.defer_count).await;
                }
                _ = idle_tick.tick() => {
                    self.poll_cluster_backpressure();
                }
            }
        }
        self.cancel_deferred_at_close();
        Arc::clone(&self.stats)
    }

    /// End a queued or deferred action the desired state or the
    /// maintenance hold withdrew (MOS-10, MOS-07 review): not
    /// dispatched, counted in `failed`, recorded on the failure ring and
    /// the action chain.
    fn drop_superseded(&mut self, action: PendingAction) {
        ExecutorStats::inc(&self.stats.failed);
        let reason = "superseded: the desired state or the maintenance hold changed \
                      before the action was dispatched"
            .to_string();
        self.record_failure(format!("action-id:{}", action.id.0), reason.clone());
        let r = append_failed(&self.chain_appender, &action, reason, None);
        self.record_chain_append(action.id.0, "superseded", r);
        self.note_unapplied(&action);
    }

    /// The input closed with deferred actions still waiting for their
    /// retry deadline. They are not dispatched: shutdown does not wait
    /// out retry deadlines, and the intent behind a deferred action may
    /// be stale by then. Each one ends as a recorded failure (counted
    /// in `failed`, pushed on the failure ring and the action chain),
    /// so a clean exit never reports accepted work that silently
    /// vanished.
    ///
    /// BUG_AUDIT_2026_11_14 MOS-02: `recv() == None` broke the loop
    /// and dropped the heap with no record, so shutdown reported
    /// success for work that was neither dispatched nor failed.
    fn cancel_deferred_at_close(&mut self) {
        while let Some(entry) = self.deferred.pop() {
            ExecutorStats::inc(&self.stats.failed);
            let reason = format!(
                "cancelled: the executor's input closed before the deferred retry \
                 (attempt {}) was due",
                entry.defer_count,
            );
            self.record_failure(format!("action-id:{}", entry.action.id.0), reason.clone());
            let r = append_failed(&self.chain_appender, &entry.action, reason, None);
            self.record_chain_append(entry.action.id.0, "cancelled_at_close", r);
            self.note_unapplied(&entry.action);
        }
    }

    /// Re-evaluate the cluster-backpressure hysteresis with the
    /// current live queue depth, without consuming an action.
    /// Used by the idle tick and the post-release path so the
    /// `Released` edge fires even with zero in-flight actions.
    /// Pre-fix `update_cluster_backpressure` had only one
    /// non-test caller (inside `handle_one_retry`); a queue that
    /// drained below the low-water mark while no fresh action
    /// arrived left daemons throttled indefinitely.
    fn poll_cluster_backpressure(&mut self) {
        let depth = self.actions_rx.len() + self.deferred.len();
        let change = self
            .backpressure
            .update_cluster_backpressure(depth, &self.config.backpressure);
        match change {
            ClusterBackpressureChange::Asserted => {
                ExecutorStats::inc(&self.stats.cluster_backpressure_asserts);
                self.dispatcher.on_cluster_backpressure(change);
            }
            ClusterBackpressureChange::Released => {
                ExecutorStats::inc(&self.stats.cluster_backpressure_releases);
                self.dispatcher.on_cluster_backpressure(change);
            }
            ClusterBackpressureChange::Steady => {}
        }
    }

    async fn handle_one(&mut self, action: PendingAction) {
        self.handle_one_retry(action, 0).await
    }

    async fn handle_one_retry(&mut self, action: PendingAction, prior_defers: u32) {
        // Source `now` from tokio's clock and convert to std so the
        // deferred-heap deadlines stay coherent with tokio::time::sleep_until
        // — under `tokio::time::pause()` the std::Instant::now() formulation
        // diverged from the paused timer, leaving tests unable to drive
        // deferred-retry semantics. into_std() round-trips through
        // tokio::time::Instant::from_std() in sleep_until_opt below.
        let now = tokio::time::Instant::now().into_std();
        self.backpressure.tick(now);
        // Compute live queue depth (channel + deferred heap) and
        // run hysteresis; surface edge crossings to the
        // dispatcher so it can broadcast
        // `DaemonControl::BackpressureOn`/`Off` to supervised
        // daemons.
        let depth = self.actions_rx.len() + self.deferred.len() + 1;
        let change = self
            .backpressure
            .update_cluster_backpressure(depth, &self.config.backpressure);
        match change {
            ClusterBackpressureChange::Asserted => {
                ExecutorStats::inc(&self.stats.cluster_backpressure_asserts);
                self.dispatcher.on_cluster_backpressure(change);
            }
            ClusterBackpressureChange::Released => {
                ExecutorStats::inc(&self.stats.cluster_backpressure_releases);
                self.dispatcher.on_cluster_backpressure(change);
            }
            ClusterBackpressureChange::Steady => {}
        }
        match self
            .backpressure
            .admit(action.id, &action.action, now, &self.config.backpressure)
        {
            AdmissionResult::Admit => {
                self.dispatch_now_with_defer_count(action, now, prior_defers)
                    .await
            }
            AdmissionResult::Defer { retry_after } => {
                let next_count = prior_defers.saturating_add(1);
                if next_count > self.config.backpressure.max_defer_count {
                    ExecutorStats::inc(&self.stats.failed);
                    let reason = format!(
                        "deferred {next_count} times — exceeds max_defer_count {}",
                        self.config.backpressure.max_defer_count,
                    );
                    self.record_failure(format!("action-id:{}", action.id.0), reason.clone());
                    let r = append_failed(&self.chain_appender, &action, reason, None);
                    self.record_chain_append(action.id.0, "failed_defer_budget", r);
                    self.note_unapplied(&action);
                    return;
                }
                ExecutorStats::inc(&self.stats.deferred);
                self.deferred.push(DeferredEntry {
                    retry_at: now.checked_add(retry_after).unwrap_or(now),
                    action,
                    defer_count: next_count,
                });
            }
            AdmissionResult::Gate {
                cooldown_until,
                reason,
            } => {
                ExecutorStats::inc(&self.stats.gated);
                let age = cooldown_until.saturating_duration_since(now);
                let cooldown_ms = age.as_millis() as u64;
                self.record_failure(
                    format!("action-id:{}", action.id.0),
                    format!("gated ({reason}) for {cooldown_ms} ms"),
                );
                let r = append_gated(
                    &self.chain_appender,
                    &action,
                    reason.to_string(),
                    Some(cooldown_ms),
                );
                self.record_chain_append(action.id.0, "gated", r);
                self.note_unapplied(&action);
            }
        }
    }

    async fn dispatch_now_with_defer_count(
        &mut self,
        action: PendingAction,
        admit_anchor: Instant,
        prior_defers: u32,
    ) {
        // Wrap the dispatcher in `catch_unwind` so a panicking
        // future doesn't unwind the executor task. The trait is
        // pluggable + third-party-installed; trust-but-isolate.
        let dispatch_future = self.dispatcher.dispatch(action.action.clone());
        let result = match std::panic::AssertUnwindSafe(dispatch_future)
            .catch_unwind()
            .await
        {
            Ok(result) => result,
            Err(_) => {
                tracing::error!(
                    target: "meshos",
                    action_id = action.id.0,
                    "dispatcher panicked — recording as drop",
                );
                Err(DispatchError::drop("dispatcher panicked"))
            }
        };
        match result {
            Ok(()) => {
                ExecutorStats::inc(&self.stats.dispatched);
                let r = append_dispatched(&self.chain_appender, &action);
                self.record_chain_append(action.id.0, "dispatched", r);
            }
            Err(err) => {
                // Dispatch did not happen — roll back the
                // reservations admit installed against this
                // action's id so unrelated future actions aren't
                // gated by a side effect that never occurred.
                self.backpressure
                    .release_failed_admit(action.id, &action.action);
                // Refresh cluster-backpressure: the release just
                // dropped one in-flight action's reservation, so a
                // queue that was hovering near the release water
                // mark should surface that edge here rather than
                // wait for the next idle tick.
                self.poll_cluster_backpressure();
                let _ = admit_anchor;
                if let Some(after) = err.retry_after {
                    // Dispatch-error retries share the
                    // max_defer_count budget with admit-side
                    // defers — both occupy the same heap, both
                    // are "this action couldn't run, try later".
                    let next_count = prior_defers.saturating_add(1);
                    if next_count > self.config.backpressure.max_defer_count {
                        ExecutorStats::inc(&self.stats.failed);
                        let reason =
                            format!("dispatch retry budget exhausted after {next_count} attempts",);
                        self.record_failure(format!("action-id:{}", action.id.0), reason.clone());
                        let r = append_failed(&self.chain_appender, &action, reason, None);
                        self.record_chain_append(action.id.0, "failed_retry_budget", r);
                        self.note_unapplied(&action);
                        return;
                    }
                    ExecutorStats::inc(&self.stats.dispatch_retries);
                    let retry_ms = after.as_millis() as u64;
                    let r = append_failed(
                        &self.chain_appender,
                        &action,
                        err.reason.clone(),
                        Some(retry_ms),
                    );
                    self.record_chain_append(action.id.0, "failed_retry", r);
                    // Same time-source rationale as handle_one_retry above.
                    let now = tokio::time::Instant::now().into_std();
                    self.deferred.push(DeferredEntry {
                        retry_at: now.checked_add(after).unwrap_or(now),
                        action,
                        defer_count: next_count,
                    });
                } else {
                    ExecutorStats::inc(&self.stats.failed);
                    let reason = err.reason.clone();
                    self.record_failure(format!("action-id:{}", action.id.0), err.reason);
                    let r = append_failed(&self.chain_appender, &action, reason, None);
                    self.record_chain_append(action.id.0, "failed", r);
                    self.note_unapplied(&action);
                }
            }
        }
    }

    /// Record the outcome of a chain-append call. Bumps the
    /// `chain_append_failures` counter on `Err` and emits a
    /// warn log so operators can see the chain is dropping
    /// records — the dispatch / admit / gate side effect
    /// already happened either way.
    fn record_chain_append(
        &self,
        action_id: u64,
        kind: &'static str,
        result: Result<(), AppendError>,
    ) {
        if let Err(e) = result {
            self.stats
                .chain_append_failures
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                target: "meshos",
                action_id,
                kind,
                error = %e,
                "executor chain append failed; in-memory state stayed consistent \
                 but the action's chain record is missing",
            );
        }
    }

    /// `pub(super)` for the event loop's MOS-11 witness, which races
    /// this writer against the loop's own.
    pub(super) fn record_failure(&mut self, source: String, reason: String) {
        let recorded_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        // BUG_AUDIT_2026_11_14 MOS-11: the sequence is allocated and
        // published under the order lock, which the loop's writer
        // (`record_runtime_failure`) takes the same way, so the ring
        // and the chain only ever grow in sequence order. Before, a
        // writer could allocate N, pause, and push N after another
        // writer had pushed N+1 and a snapshot had exposed it: the
        // failure stream's watermark had passed N, and N was skipped
        // for good. The ring's own lock is held only for the push, so
        // a slow chain append does not block snapshot readers (MOS-11
        // review).
        let _order = self.failure_order.lock();
        let seq = self.failure_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let record = FailureRecord {
            seq,
            source,
            reason,
            recorded_at_ms,
        };
        // Dual-write: chain first, ring second, both in sequence
        // order. The chain append is non-fatal — a hiccup there must
        // never wedge the executor's dispatch loop.
        if let Err(err) = self.failure_appender.append(&record) {
            tracing::warn!(
                target: "meshos",
                seq = record.seq,
                error = %err,
                "failure-chain append failed — record kept on in-memory ring only",
            );
        }
        let mut ring = self.recent_failures.write();
        if ring.len() >= RECENT_FAILURES_CAPACITY {
            ring.pop_front();
        }
        ring.push_back(record);
    }
}

/// External handle for sampling executor live state.
#[derive(Clone)]
pub struct ExecutorHandle {
    stats: Arc<ExecutorStats>,
}

impl ExecutorHandle {
    /// Sample the current stats. Atomic loads; consistent
    /// per-counter but not as a single snapshot.
    pub fn stats(&self) -> ExecutorStatsSnapshot {
        ExecutorStatsSnapshot {
            dispatched: self.stats.dispatched.load(Ordering::Relaxed),
            failed: self.stats.failed.load(Ordering::Relaxed),
            deferred: self.stats.deferred.load(Ordering::Relaxed),
            gated: self.stats.gated.load(Ordering::Relaxed),
            dispatch_retries: self.stats.dispatch_retries.load(Ordering::Relaxed),
            cluster_backpressure_asserts: self
                .stats
                .cluster_backpressure_asserts
                .load(Ordering::Relaxed),
            cluster_backpressure_releases: self
                .stats
                .cluster_backpressure_releases
                .load(Ordering::Relaxed),
            chain_append_failures: self.stats.chain_append_failures.load(Ordering::Relaxed),
        }
    }
}

/// Plain-value stats snapshot (no atomics; safe to copy +
/// serialize).
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct ExecutorStatsSnapshot {
    /// Total actions admitted + successfully dispatched.
    pub dispatched: u64,
    /// Total actions that ended without being dispatched for a reason
    /// other than a gate (gates count in `gated`): a dispatch error
    /// without a retry, an exhausted defer or retry budget, a deferred
    /// action cancelled when the input closed (MOS-02), and an action
    /// superseded by the desired state or the maintenance hold before
    /// dispatch (MOS-10, MOS-07).
    pub failed: u64,
    /// Total `AdmissionResult::Defer` re-queues.
    pub deferred: u64,
    /// Total `AdmissionResult::Gate` drops.
    pub gated: u64,
    /// Total dispatch errors retried via `retry_after`.
    pub dispatch_retries: u64,
    /// Number of cluster-backpressure assert edges surfaced.
    pub cluster_backpressure_asserts: u64,
    /// Number of cluster-backpressure release edges surfaced.
    pub cluster_backpressure_releases: u64,
    /// Times the chain appender returned `Err` for an action
    /// the executor was attempting to record (dispatched /
    /// failed / gated / deferred). Non-zero means the chain is
    /// missing records — the in-memory ring and dispatcher state
    /// remain consistent, but downstream chain consumers will
    /// not see those entries.
    pub chain_append_failures: u64,
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(tokio::time::Instant::from_std(deadline)).await;
    } else {
        // No deferred work — park forever. The select! arm
        // gating on `if next_deadline.is_some()` keeps this
        // branch from ever being polled when no deadline is
        // pending.
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::mpsc;

    use super::super::action::{ActionId, MaintenanceTransition};
    use super::super::config::MeshOsConfig;
    use super::super::event::{ChainId, DaemonRef};
    use super::*;

    fn pending(id: u64, action: MeshOsAction) -> PendingAction {
        PendingAction {
            id: ActionId(id),
            action,
            emitted_at: Instant::now(),
        }
    }

    fn dref(name: &str, id: u64) -> DaemonRef {
        DaemonRef {
            id,
            name: name.into(),
        }
    }

    fn fast_cfg() -> Arc<MeshOsConfig> {
        Arc::new(MeshOsConfig::default())
    }

    /// Chain appender that always returns Err. Used to pin the
    /// counter-bumping behavior — dispatch must still succeed,
    /// but `chain_append_failures` records the dropped record.
    struct FailingChainAppender;

    impl super::super::chain::ActionChainAppender for FailingChainAppender {
        fn append(
            &self,
            _record: super::super::chain::ActionChainRecord,
        ) -> Result<(), AppendError> {
            Err(AppendError {
                reason: "test-injected appender failure".into(),
            })
        }
    }

    #[tokio::test]
    async fn chain_append_failure_bumps_counter_but_dispatch_still_succeeds() {
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher))
            .with_chain_appender(Arc::new(FailingChainAppender));
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Maintenance,
            },
        ))
        .await
        .unwrap();
        drop(tx);

        let stats = task.await.expect("join");
        // Dispatch still happened — chain miss is not a correctness gap.
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 1);
        assert_eq!(dispatcher.log().len(), 1);
        // And the counter recorded the dropped chain record.
        assert_eq!(stats.chain_append_failures.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn admitted_actions_reach_the_dispatcher() {
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Maintenance,
            },
        ))
        .await
        .unwrap();
        tx.send(pending(
            2,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        drop(tx);

        let stats = task.await.expect("join");
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 2);
        assert_eq!(dispatcher.log().len(), 2);
    }

    #[tokio::test]
    async fn gated_actions_do_not_reach_the_dispatcher() {
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let mut exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        // Pre-load the daemon gate so StartDaemon is gated.
        let d = dref("telemetry", 1);
        exec.backpressure
            .record_daemon_gate(d.clone(), Instant::now() + Duration::from_secs(60));
        let task = tokio::spawn(exec.run());

        tx.send(pending(1, MeshOsAction::StartDaemon { daemon: d }))
            .await
            .unwrap();
        drop(tx);

        let stats = task.await.expect("join");
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 0);
        assert_eq!(stats.gated.load(Ordering::Relaxed), 1);
        assert_eq!(dispatcher.log().len(), 0);
    }

    #[tokio::test]
    async fn deferred_actions_eventually_reach_the_dispatcher() {
        // Two PullReplica in quick succession; default
        // pull_cooldown is 250 ms so the second defers.
        // tokio::time::pause() doesn't compose with our
        // Instant::now() reads (we use std time, not tokio
        // time), so we rely on real-time delays — pull_cooldown
        // is 250 ms, drift is small enough.
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let task = tokio::spawn(exec.run());

        let chain_a: ChainId = 1;
        let chain_b: ChainId = 2;
        tx.send(pending(
            1,
            MeshOsAction::PullReplica {
                chain: chain_a,
                source: 5,
            },
        ))
        .await
        .unwrap();
        tx.send(pending(
            2,
            MeshOsAction::PullReplica {
                chain: chain_b,
                source: 5,
            },
        ))
        .await
        .unwrap();

        // Give the executor enough wall time to: dispatch the
        // first, defer the second, wake up after the cooldown,
        // and dispatch the second.
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(tx);

        let stats = task.await.expect("join");
        assert_eq!(
            stats.dispatched.load(Ordering::Relaxed),
            2,
            "both pulls should eventually reach the dispatcher",
        );
        assert!(
            stats.deferred.load(Ordering::Relaxed) >= 1,
            "second pull should have been deferred at least once",
        );
        assert_eq!(dispatcher.log().len(), 2);
    }

    #[tokio::test]
    async fn dispatch_errors_without_retry_record_failures() {
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        dispatcher.fail_next(DispatchError::drop("boom"));
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        drop(tx);

        let stats = task.await.expect("join");
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 0);
        assert_eq!(stats.failed.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn failure_chain_appender_receives_every_recorded_failure() {
        use super::super::failure_chain::BufferingFailureChainAppender;
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        dispatcher.fail_next(DispatchError::drop("first boom"));
        let appender = Arc::new(BufferingFailureChainAppender::default());
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher)).with_failure_appender(
            appender.clone() as Arc<dyn super::super::failure_chain::FailureChainAppender>,
        );
        // Capture the failure ring handle BEFORE moving `exec`
        // into the spawned task.
        let ring_handle = exec.recent_failures_handle();
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        drop(tx);
        let _ = task.await.expect("join");

        let captured = appender.captured();
        assert_eq!(captured.len(), 1, "appender should see one record");
        assert!(captured[0].reason.contains("first boom"));
        assert!(captured[0].seq > 0);

        // Appender + executor ring see the SAME record.
        let ring: Vec<FailureRecord> = ring_handle.read().iter().cloned().collect();
        assert_eq!(ring.len(), 1);
        assert_eq!(ring[0].seq, captured[0].seq);
        assert_eq!(ring[0].reason, captured[0].reason);
    }

    #[tokio::test]
    async fn dispatch_errors_with_retry_re_enqueue() {
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        // First call errors with a 50 ms retry; the second
        // call (after re-queue) succeeds.
        dispatcher.fail_next(DispatchError::retry("transient", Duration::from_millis(50)));
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        // Wait long enough for the retry to fire + drain.
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(tx);

        let stats = task.await.expect("join");
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 1);
        assert_eq!(stats.dispatch_retries.load(Ordering::Relaxed), 1);
    }

    /// BUG_AUDIT_2026_11_14 MOS-02: an action deferred by a dispatcher
    /// retry hint, still waiting when the input closes, ends as a
    /// recorded failure rather than vanishing from a clean exit.
    #[tokio::test]
    async fn closing_the_input_cancels_deferred_actions_on_the_record() {
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        dispatcher.fail_next(DispatchError::retry("transient", Duration::from_secs(600)));
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let ring = exec.recent_failures_handle();
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            7,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        // Let the first dispatch fail and defer the action.
        for _ in 0..400 {
            if dispatcher.fail_next.lock().is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(tx);

        let stats = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("executor exits on close; it does not wait out the retry")
            .expect("join");
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 0);
        assert_eq!(stats.dispatch_retries.load(Ordering::Relaxed), 1);
        assert_eq!(
            stats.failed.load(Ordering::Relaxed),
            1,
            "the deferred action is counted as failed at close"
        );
        let ring = ring.read();
        assert!(
            ring.iter()
                .any(|r| r.source == "action-id:7" && r.reason.contains("cancelled")),
            "the cancellation is on the failure ring: {ring:?}"
        );
    }

    /// BUG_AUDIT_2026_11_14 MOS-04: a suppression-bearing action that
    /// fails without a retry is reported back to the loop; a dispatched
    /// one, and an action that carries no suppression, are not.
    #[tokio::test]
    async fn unapplied_suppression_actions_are_reported_back() {
        let (tx, rx) = mpsc::channel(8);
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let unapplied: UnappliedActions = Arc::default();
        let exec = ActionExecutor::new(rx, fast_cfg(), Arc::clone(&dispatcher))
            .with_unapplied_feedback(Arc::clone(&unapplied));
        let task = tokio::spawn(exec.run());
        let avoid = |id| {
            pending(
                id,
                MeshOsAction::MarkAvoid {
                    peer: 42,
                    reason: "rtt".into(),
                    ttl: Duration::from_secs(60),
                },
            )
        };

        dispatcher.fail_next(DispatchError::drop("refused"));
        tx.send(avoid(1)).await.unwrap();
        for _ in 0..400 {
            if dispatcher.fail_next.lock().is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        dispatcher.fail_next(DispatchError::drop("refused"));
        tx.send(pending(
            2,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        tx.send(avoid(3)).await.unwrap();
        drop(tx);
        let stats = task.await.expect("join");
        assert_eq!(stats.failed.load(Ordering::Relaxed), 2);
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 1);
        let reported: Vec<u64> = unapplied.lock().iter().map(|p| p.id.0).collect();
        assert_eq!(reported, vec![1], "only the failed MarkAvoid is reported");
    }

    /// BUG_AUDIT_2026_11_14 MOS-10: a `StartDaemon` deferred by a retry
    /// hint is not dispatched once the desired intent has become `Stop`;
    /// it ends as a recorded failure.
    #[tokio::test]
    async fn a_deferred_start_withdrawn_by_desired_state_is_not_dispatched() {
        use super::super::event::{DaemonIntent, DaemonIntentUpdate};
        use super::super::state::DesiredState;
        let d = dref("telemetry", 1);
        let intent = |intent| DaemonIntentUpdate {
            daemon: d.clone(),
            intent,
            node: None,
        };
        let mut desired = DesiredState::default();
        desired.apply_daemon_intent(&intent(DaemonIntent::Run));
        let view: DesiredView = Arc::new(arc_swap::ArcSwap::from_pointee(
            super::super::state::IntentView {
                desired: desired.clone(),
                holding_starts: false,
            },
        ));

        let (tx, rx) = mpsc::channel(8);
        let dispatcher = Arc::new(LoggingDispatcher::new());
        dispatcher.fail_next(DispatchError::retry("busy", Duration::from_millis(100)));
        let exec = ActionExecutor::new(rx, fast_cfg(), Arc::clone(&dispatcher))
            .with_desired_view(Arc::clone(&view), 1);
        let ring = exec.recent_failures_handle();
        let task = tokio::spawn(exec.run());
        tx.send(pending(9, MeshOsAction::StartDaemon { daemon: d.clone() }))
            .await
            .unwrap();
        for _ in 0..400 {
            if dispatcher.fail_next.lock().is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The intent becomes Stop while the start waits for its retry.
        desired.apply_daemon_intent(&intent(DaemonIntent::Stop));
        view.store(Arc::new(super::super::state::IntentView {
            desired,
            holding_starts: false,
        }));
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(tx);

        let stats = task.await.expect("join");
        assert!(dispatcher.log().is_empty(), "the withdrawn start never ran");
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 0);
        assert_eq!(stats.failed.load(Ordering::Relaxed), 1);
        assert!(ring
            .read()
            .iter()
            .any(|r| r.source == "action-id:9" && r.reason.contains("superseded")));
    }

    /// MOS-11 review: a slow failure-chain append does not hold the
    /// shared ring's lock, so snapshot readers are not blocked by it.
    #[test]
    fn a_slow_chain_append_does_not_block_ring_readers() {
        use super::super::failure_chain::{FailureAppendError, FailureChainAppender};
        struct SlowAppend;
        impl FailureChainAppender for SlowAppend {
            fn append(&self, _record: &FailureRecord) -> Result<(), FailureAppendError> {
                std::thread::sleep(Duration::from_millis(300));
                Ok(())
            }
        }
        let (_tx, rx) = mpsc::channel(4);
        let mut exec = ActionExecutor::new(rx, fast_cfg(), Arc::new(LoggingDispatcher::new()))
            .with_failure_appender(Arc::new(SlowAppend));
        let ring = exec.recent_failures_handle();
        let writer = std::thread::spawn(move || {
            exec.record_failure("executor".into(), "slow".into());
        });
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            ring.try_read().is_some(),
            "the ring is readable while the chain append runs"
        );
        writer.join().unwrap();
        assert_eq!(ring.read().len(), 1);
    }

    /// MOS-07 review: a `StartDaemon` already queued when local
    /// maintenance began holding starts is not dispatched; other actions
    /// still are.
    #[tokio::test]
    async fn a_queued_start_is_dropped_while_maintenance_holds_starts() {
        let view: DesiredView = Arc::new(arc_swap::ArcSwap::from_pointee(
            super::super::state::IntentView {
                desired: Default::default(),
                holding_starts: true,
            },
        ));
        let (tx, rx) = mpsc::channel(8);
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let exec =
            ActionExecutor::new(rx, fast_cfg(), Arc::clone(&dispatcher)).with_desired_view(view, 1);
        let task = tokio::spawn(exec.run());
        tx.send(pending(
            1,
            MeshOsAction::StartDaemon {
                daemon: dref("telemetry", 1),
            },
        ))
        .await
        .unwrap();
        tx.send(pending(
            2,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Maintenance,
            },
        ))
        .await
        .unwrap();
        drop(tx);
        let stats = task.await.expect("join");
        assert_eq!(
            stats.failed.load(Ordering::Relaxed),
            1,
            "the start is dropped"
        );
        assert_eq!(dispatcher.log().len(), 1);
        assert!(matches!(
            dispatcher.log()[0],
            MeshOsAction::CommitMaintenanceTransition { .. }
        ));
    }

    #[tokio::test]
    async fn executor_exits_when_sender_drops() {
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let task = tokio::spawn(exec.run());
        drop(tx);
        let stats = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("executor did not exit after sender dropped")
            .expect("join");
        assert_eq!(stats.dispatched.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn dispatch_retry_drops_after_exceeding_max_defer_count() {
        // Regression for I7: a dispatcher that returns
        // `retry_after` forever (a poison pill) used to occupy
        // the deferred-action heap indefinitely. The defer
        // budget caps total attempts; past the cap the
        // executor drops the action with a failure record.
        struct AlwaysRetry {
            attempts: parking_lot::Mutex<u32>,
        }
        impl ActionDispatcher for AlwaysRetry {
            fn dispatch<'a>(
                &'a self,
                _action: MeshOsAction,
            ) -> BoxFuture<'a, Result<(), DispatchError>> {
                Box::pin(async move {
                    *self.attempts.lock() += 1;
                    Err(DispatchError::retry("transient", Duration::from_millis(5)))
                })
            }
        }

        let mut cfg = MeshOsConfig::default();
        cfg.backpressure.max_defer_count = 3;
        let cfg = Arc::new(cfg);
        let (tx, rx) = mpsc::channel(8);
        let dispatcher = Arc::new(AlwaysRetry {
            attempts: parking_lot::Mutex::new(0),
        });
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        // Give the executor enough wall time for max_defer_count
        // attempts + a few ms each.
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(tx);
        let stats = task.await.expect("join");
        let attempts = *dispatcher.attempts.lock();
        assert_eq!(
            stats.failed.load(Ordering::Relaxed),
            1,
            "action must drop with a failure after exceeding max_defer_count",
        );
        assert!(
            (3..=5).contains(&attempts),
            "expected ~max_defer_count dispatch attempts, got {attempts}",
        );
    }

    #[tokio::test]
    async fn dispatcher_panic_does_not_kill_executor() {
        // Regression for I6: a panicking dispatcher future used
        // to unwind the executor task. The catch_unwind wrapper
        // converts the panic into a `DispatchError::drop`, so
        // the executor continues servicing subsequent actions.
        struct PanicOnce {
            armed: parking_lot::Mutex<bool>,
            log: Mutex<Vec<MeshOsAction>>,
        }
        impl ActionDispatcher for PanicOnce {
            fn dispatch<'a>(
                &'a self,
                action: MeshOsAction,
            ) -> BoxFuture<'a, Result<(), DispatchError>> {
                Box::pin(async move {
                    let armed = {
                        let mut g = self.armed.lock();
                        let was = *g;
                        *g = false;
                        was
                    };
                    if armed {
                        panic!("boom");
                    }
                    self.log.lock().push(action);
                    Ok(())
                })
            }
        }

        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(PanicOnce {
            armed: parking_lot::Mutex::new(true),
            log: Mutex::new(Vec::new()),
        });
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Maintenance,
            },
        ))
        .await
        .unwrap();
        tx.send(pending(
            2,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(tx);

        let stats = task
            .await
            .expect("executor task should NOT have panicked despite dispatcher panic");
        assert_eq!(
            stats.dispatched.load(Ordering::Relaxed),
            1,
            "second action should have dispatched after the first panicked",
        );
        assert_eq!(stats.failed.load(Ordering::Relaxed), 1);
        assert_eq!(dispatcher.log.lock().len(), 1);
    }

    #[tokio::test]
    async fn cluster_backpressure_edges_surface_through_dispatcher_hook() {
        // Set high-water = 3, low-water = 1 so the channel-only
        // depth crosses the threshold quickly. The executor pushes
        // four actions into a buffered channel before draining;
        // depth at first admit reaches 4 (rx.len() == 3 + 1 in
        // flight) crossing the high mark, then drops as actions
        // drain.
        let mut cfg = MeshOsConfig::default();
        cfg.backpressure.cluster_backpressure_threshold = 3;
        cfg.backpressure.cluster_backpressure_release = 1;
        let cfg = Arc::new(cfg);
        let (tx, rx) = mpsc::channel(8);
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        // Buffer four actions before letting the executor start
        // (cargo holds the spawn until we `.await`).
        for i in 1..=4u64 {
            tx.send(pending(
                i,
                MeshOsAction::CommitMaintenanceTransition {
                    node: 1,
                    target: MaintenanceTransition::Active,
                },
            ))
            .await
            .unwrap();
        }
        let task = tokio::spawn(exec.run());
        // Let everything drain.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(tx);
        let stats = task.await.expect("join");
        assert!(
            stats.cluster_backpressure_asserts.load(Ordering::Relaxed) >= 1,
            "depth crossed the high-water mark at least once",
        );
        assert!(
            stats.cluster_backpressure_releases.load(Ordering::Relaxed) >= 1,
            "depth dropped below the low-water mark at least once",
        );
        let log = dispatcher.backpressure_log();
        assert!(matches!(
            log.first(),
            Some(ClusterBackpressureChange::Asserted)
        ));
        assert!(matches!(
            log.last(),
            Some(ClusterBackpressureChange::Released)
        ));
    }

    #[tokio::test]
    async fn dispatch_failure_with_retry_releases_pull_cooldown() {
        // Regression: a PullReplica admit sets the global pull
        // cooldown; if dispatch fails the cooldown must be
        // rolled back so unrelated pulls aren't gated by a side
        // effect that never happened.
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        // First dispatch fails with a long retry hint; the
        // second admit (on a different chain) must succeed
        // without waiting on the rolled-back cooldown.
        dispatcher.fail_next(DispatchError::retry("transient", Duration::from_secs(60)));
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::PullReplica {
                chain: 1,
                source: 5,
            },
        ))
        .await
        .unwrap();
        // Brief settle: first action processed (admit + fail +
        // release + heap push) before the second arrives.
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(pending(
            2,
            MeshOsAction::PullReplica {
                chain: 2,
                source: 5,
            },
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(tx);

        let stats = task.await.expect("join");
        assert_eq!(
            stats.dispatched.load(Ordering::Relaxed),
            1,
            "second pull should dispatch immediately after the first \
             released its leaked cooldown",
        );
        assert_eq!(stats.dispatch_retries.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn handle_exposes_atomic_stats_to_outside_observers() {
        let (tx, rx) = mpsc::channel(8);
        let cfg = fast_cfg();
        let dispatcher = Arc::new(LoggingDispatcher::new());
        let exec = ActionExecutor::new(rx, cfg, Arc::clone(&dispatcher));
        let handle = exec.handle();
        let task = tokio::spawn(exec.run());

        tx.send(pending(
            1,
            MeshOsAction::CommitMaintenanceTransition {
                node: 1,
                target: MaintenanceTransition::Active,
            },
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let snap = handle.stats();
        assert!(snap.dispatched >= 1);
        drop(tx);
        let _ = task.await;
    }
}
