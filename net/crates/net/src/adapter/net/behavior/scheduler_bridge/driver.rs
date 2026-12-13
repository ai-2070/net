//! The scheduler-bridge driver — the loop that wires the projections to
//! the live subsystems.
//!
//! [`SchedulerBridgeDriver`] owns the live handles and does the I/O the
//! [`SchedulerBridge`] facade deliberately does not:
//!   - [`tick`](SchedulerBridgeDriver::tick): each pass, feed
//!     `project_liveness_from_snapshot(snapshot)` →
//!     `MeshNode::set_liveness_down`, and publish the merged desired
//!     daemon intents into the MeshOS loop;
//!   - [`on_running`](SchedulerBridgeDriver::on_running) /
//!     [`on_released`](SchedulerBridgeDriver::on_released): the claim-
//!     lifecycle hooks the step-driver calls;
//!   - [`lifecycle_observer`](SchedulerBridgeDriver::lifecycle_observer):
//!     a `DaemonLifecycleObserver` applying Projection 3 — fan it in
//!     beside the MeshOS sink with [`fan_out_lifecycle`] (the registry
//!     holds a single observer slot) so daemon signals reach both the
//!     MeshOS loop and the workflow.
//!
//! This is the one place that imports the live runtime types (MeshNode,
//! MeshOsHandle, WorkflowAdapter, the lifecycle observer) — appropriate,
//! since the bridge is the integration point (LD 5 keeps `workflow` /
//! `gang` and `meshos` from importing each other; the bridge sees all).

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::adapter::net::behavior::fold::{IslandId, IslandQuery, NodeId};
use crate::adapter::net::behavior::meshos::event_loop::{MeshOsHandle, MeshOsSnapshotReader};
use crate::adapter::net::behavior::meshos::{
    DaemonIntent, DaemonIntentUpdate, DaemonLifecycleSignal, DaemonRef, MeshOsEvent,
};
use crate::adapter::net::compute::{DaemonLifecycleEvent, DaemonLifecycleObserver};
use crate::adapter::net::cortex::workflow::{ActiveClaim, TaskId, WorkflowAdapter};
use crate::adapter::net::MeshNode;

use super::lifecycle::LifecycleTransition;
use super::liveness::project_liveness_from_snapshot;
use super::runtime::SchedulerBridge;

/// Resolve a claim's island to its current host via the node's
/// `IslandTopology` fold — the `resolve_host` closure Projection 2 needs.
fn resolve_island_host(mesh: &MeshNode, island: IslandId) -> Option<NodeId> {
    mesh.island_fold()
        .query(IslandQuery::Get(island))
        .first()
        .map(|(_, record)| record.host)
}

/// Translate a registry `DaemonLifecycleEvent` into the `(daemon, signal)`
/// the bridge consumes — the same mapping `MeshOsDaemonLifecycleSink`
/// uses, so the two sinks agree on what each event means.
fn event_to_signal(event: DaemonLifecycleEvent) -> (DaemonRef, DaemonLifecycleSignal) {
    match event {
        DaemonLifecycleEvent::Registered { id, name, at } => (
            DaemonRef { id, name },
            DaemonLifecycleSignal::Started { at },
        ),
        DaemonLifecycleEvent::Unregistered { id, name, at } => (
            DaemonRef { id, name },
            DaemonLifecycleSignal::ExitedCleanly { at },
        ),
        DaemonLifecycleEvent::Crashed {
            id,
            name,
            at,
            reason,
        } => (
            DaemonRef { id, name },
            DaemonLifecycleSignal::Crashed { at, reason },
        ),
        DaemonLifecycleEvent::HealthChanged {
            id,
            name,
            at,
            health,
        } => (
            DaemonRef { id, name },
            DaemonLifecycleSignal::HealthChanged { at, health },
        ),
        DaemonLifecycleEvent::SaturationChanged {
            id,
            name,
            at,
            saturation,
        } => (
            DaemonRef { id, name },
            DaemonLifecycleSignal::SaturationChanged { at, saturation },
        ),
    }
}

/// Applies Projection 3 to the workflow as daemon signals arrive. On each
/// signal it computes the transition and writes it to the task chain —
/// `FailStep` calls `WorkflowAdapter::fail`, driving the task `Failed`,
/// which fires the `AfterTerminal` failure policy. The held claim is kept
/// until `tick` sees the failure applied (GANG-03), and released then.
struct BridgeLifecycleObserver {
    bridge: Arc<Mutex<SchedulerBridge>>,
    workflow: Arc<WorkflowAdapter>,
}

impl DaemonLifecycleObserver for BridgeLifecycleObserver {
    fn observe(&self, event: DaemonLifecycleEvent) {
        let (daemon, signal) = event_to_signal(event);
        let transition = {
            let state = self.workflow.state();
            let guard = state.read();
            self.bridge
                .lock()
                .lifecycle_transition(&signal, &daemon, &guard)
        };
        match transition {
            Some(LifecycleTransition::ConfirmRunning(task)) => {
                let _ = self.workflow.start(task);
            }
            Some(LifecycleTransition::FailStep(task)) => {
                // GANG-03: keep the claim (and the pin) until the failure is
                // applied; `tick` releases it then, and retries an append
                // that failed instead of discarding its error.
                let appended = match self.workflow.fail(task) {
                    Ok(_) => true,
                    Err(e) => {
                        tracing::warn!(task, error = %e, "scheduler bridge: failure append failed; will retry");
                        false
                    }
                };
                self.bridge.lock().on_fail_requested(task, appended);
            }
            None => {}
        }
    }
}

/// Fans a daemon lifecycle signal out to several observers. The
/// `DaemonRegistry` holds a single observer slot, so install one of these
/// to reach both the existing MeshOS sink AND the bridge's observer.
struct FanOutLifecycleObserver {
    observers: Vec<Arc<dyn DaemonLifecycleObserver>>,
}

impl DaemonLifecycleObserver for FanOutLifecycleObserver {
    fn observe(&self, event: DaemonLifecycleEvent) {
        for obs in &self.observers {
            obs.observe(event.clone());
        }
    }
}

/// Compose several lifecycle observers into one — install the result on
/// the `DaemonRegistry` (which holds a single observer slot) so a daemon
/// signal reaches every observer (e.g. the MeshOS sink + the bridge's
/// [`SchedulerBridgeDriver::lifecycle_observer`]).
pub fn fan_out_lifecycle(
    observers: Vec<Arc<dyn DaemonLifecycleObserver>>,
) -> Arc<dyn DaemonLifecycleObserver> {
    Arc::new(FanOutLifecycleObserver { observers })
}

/// What one [`tick`](SchedulerBridgeDriver::tick) did — for diagnostics
/// and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TickReport {
    /// `DaemonIntentUpdate`s published this tick — only those that changed
    /// since the last publish (an unchanged steady state publishes 0).
    pub published: usize,
    /// Hosts marked down (fed to `set_liveness_down`).
    pub down: usize,
}

/// The driver loop facade — owns the live handles and drives the bridge.
pub struct SchedulerBridgeDriver {
    bridge: Arc<Mutex<SchedulerBridge>>,
    workflow: Arc<WorkflowAdapter>,
    mesh: Arc<MeshNode>,
    handle: MeshOsHandle,
    snapshot: MeshOsSnapshotReader,
    /// The intent most recently published per daemon. [`tick`](Self::tick)
    /// publishes only intents that differ from this, so a steady state
    /// re-emits nothing instead of O(tasks) events every pass. An intent
    /// the channel drops (full / closed) is deliberately *not* recorded
    /// here, so the next tick retries it.
    last_published: Mutex<std::collections::HashMap<DaemonRef, DaemonIntentUpdate>>,
    /// Stop signal for the [`spawn`](SchedulerBridgeDriver::spawn)ed loop.
    /// `notify_one` so a shutdown raised while the loop is mid-`tick`
    /// stores a permit and is never lost.
    shutdown: Arc<Notify>,
}

impl SchedulerBridgeDriver {
    /// Build a driver over the live handles. Starts with an empty
    /// `ClaimRegistry`.
    pub fn new(
        workflow: Arc<WorkflowAdapter>,
        mesh: Arc<MeshNode>,
        handle: MeshOsHandle,
        snapshot: MeshOsSnapshotReader,
    ) -> Self {
        Self {
            bridge: Arc::new(Mutex::new(SchedulerBridge::new())),
            workflow,
            mesh,
            handle,
            snapshot,
            last_published: Mutex::new(std::collections::HashMap::new()),
            shutdown: Arc::new(Notify::new()),
        }
    }

    /// Record a claim — call on `Acquired::Running(guard)` (with `guard.claim()`).
    pub fn on_running(&self, task: TaskId, claim: ActiveClaim) {
        self.bridge.lock().on_running(task, claim);
    }

    /// Clear a claim — call when its `ClaimGuard` releases it, and also
    /// when `ClaimGuard::run` returns `ClaimedStep::Lost` (see
    /// [`SchedulerBridge::on_released`]). Clears only `claim`: a late release of an earlier acquisition
    /// leaves a later one recorded. Returns whether it was cleared.
    pub fn on_released(&self, task: TaskId, claim: &ActiveClaim) -> bool {
        self.bridge.lock().on_released(task, claim)
    }

    /// One driver pass: apply liveness from the snapshot, then publish the
    /// merged desired daemon intents (Projection 1 + 2). Only intents that
    /// changed since the previous pass are published, so a steady state
    /// emits nothing rather than O(tasks) events per tick. Publishes are
    /// non-blocking and drop on a wedged / closed loop (like the MeshOS
    /// sinks); returns what the pass did.
    pub fn tick(&self) -> TickReport {
        // Projection 4: snapshot → down-set → set_liveness_down. Borrow
        // the snapshot through its `Arc` (`load`) rather than deep-cloning
        // it (`read`): the projection only reads `.peers`, and the guard is
        // dropped as soon as the delta is computed, so the borrow is short.
        let delta = {
            let snapshot = self.snapshot.load();
            project_liveness_from_snapshot(&snapshot)
        };
        let down = delta.down.len();
        self.mesh
            .set_liveness_down(delta.down.into_iter().collect());

        // Projection 1 + 2: publish the merged desired daemon intents.
        // GANG-03: release the claims of crashed tasks whose failure is now
        // applied; retry failure appends that errored.
        let retry = {
            let state = self.workflow.state();
            let guard = state.read();
            let mut bridge = self.bridge.lock();
            bridge.prune_bindings(&guard);
            bridge.settle_failures(&guard)
        };
        for task in retry {
            match self.workflow.fail(task) {
                Ok(_) => self.bridge.lock().on_fail_requested(task, true),
                Err(e) => tracing::warn!(
                    task,
                    error = %e,
                    "scheduler bridge: failure append failed again; will retry"
                ),
            }
        }

        let intents: Vec<DaemonIntentUpdate> = {
            let state = self.workflow.state();
            let guard = state.read();
            let mesh = &self.mesh;
            self.bridge
                .lock()
                .desired_intents(&guard, |island| resolve_island_host(mesh, island))
        };
        let mut published = 0;
        let mut last = self.last_published.lock();
        let mut current: std::collections::HashSet<DaemonRef> = std::collections::HashSet::new();
        for intent in intents {
            current.insert(intent.daemon.clone());
            // Skip intents unchanged since the last publish — a steady state
            // re-emits nothing.
            if last.get(&intent.daemon) == Some(&intent) {
                continue;
            }
            if self
                .handle
                .try_publish(MeshOsEvent::DaemonIntentUpdate(intent.clone()))
                .is_ok()
            {
                last.insert(intent.daemon.clone(), intent);
                published += 1;
            }
            // A dropped publish leaves `last` untouched, so the next tick
            // retries this intent.
        }
        // Tear down daemons whose task vanished from the workflow (e.g. a
        // deleted task): the projection emits nothing for a task no longer
        // in `WorkflowState`, so its last intent would otherwise linger in
        // MeshOS `desired_daemons` and keep the daemon running forever.
        // Synthesize an unpinned `Stop` for each. A daemon last published as
        // `Stop` is already being torn down, so just forget it.
        let vanished: Vec<DaemonRef> = last
            .keys()
            .filter(|daemon| !current.contains(*daemon))
            .cloned()
            .collect();
        for daemon in vanished {
            let was_run = last.get(&daemon).map(|u| u.intent) == Some(DaemonIntent::Run);
            if !was_run {
                last.remove(&daemon);
                continue;
            }
            let stop = DaemonIntentUpdate {
                daemon: daemon.clone(),
                intent: DaemonIntent::Stop,
                node: None,
            };
            if self
                .handle
                .try_publish(MeshOsEvent::DaemonIntentUpdate(stop))
                .is_ok()
            {
                last.remove(&daemon);
                published += 1;
            }
            // A dropped publish keeps the entry so the next tick retries the
            // teardown.
        }
        drop(last);
        TickReport { published, down }
    }

    /// A `DaemonLifecycleObserver` applying Projection 3 to the workflow.
    /// Fan it in beside the MeshOS sink with [`fan_out_lifecycle`].
    pub fn lifecycle_observer(&self) -> Arc<dyn DaemonLifecycleObserver> {
        Arc::new(BridgeLifecycleObserver {
            bridge: Arc::clone(&self.bridge),
            workflow: Arc::clone(&self.workflow),
        })
    }

    /// Spawn the periodic driver loop: call [`tick`](Self::tick) every
    /// `interval` until [`shutdown`](Self::shutdown) is signalled. Returns
    /// the task handle — await it after `shutdown()` for a clean stop.
    ///
    /// The driver bridges three subsystems (`MeshNode` / `MeshOsRuntime` /
    /// `WorkflowAdapter`) with no single natural owner, so its lifetime is
    /// the caller's: tie `shutdown()` to your own teardown rather than to
    /// any one subsystem's. The first tick fires immediately; missed ticks
    /// are skipped (no burst catch-up).
    pub fn spawn(self: Arc<Self>, interval: Duration) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        self.tick();
                    }
                    _ = self.shutdown.notified() => break,
                }
            }
        })
    }

    /// Signal the [`spawn`](Self::spawn)ed loop to stop. `notify_one`
    /// stores a permit if the loop is mid-`tick`, so the signal is never
    /// lost; await the returned `JoinHandle` for a clean shutdown.
    pub fn shutdown(&self) {
        self.shutdown.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use super::*;

    #[test]
    fn event_to_signal_mirrors_the_meshos_sink_mapping() {
        let at = Instant::now();
        let (d, s) = event_to_signal(DaemonLifecycleEvent::Registered {
            id: 7,
            name: "task/1".into(),
            at,
        });
        assert_eq!(
            d,
            DaemonRef {
                id: 7,
                name: "task/1".into()
            }
        );
        assert_eq!(s, DaemonLifecycleSignal::Started { at });

        let (_, s) = event_to_signal(DaemonLifecycleEvent::Unregistered {
            id: 7,
            name: "task/1".into(),
            at,
        });
        assert_eq!(s, DaemonLifecycleSignal::ExitedCleanly { at });

        let (_, s) = event_to_signal(DaemonLifecycleEvent::Crashed {
            id: 7,
            name: "task/1".into(),
            at,
            reason: "oom".into(),
        });
        assert_eq!(
            s,
            DaemonLifecycleSignal::Crashed {
                at,
                reason: "oom".into(),
            }
        );
    }

    /// Counting observer for the fan-out test.
    struct Counter(Arc<AtomicUsize>);
    impl DaemonLifecycleObserver for Counter {
        fn observe(&self, _event: DaemonLifecycleEvent) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn fan_out_forwards_to_every_observer() {
        let a = Arc::new(AtomicUsize::new(0));
        let b = Arc::new(AtomicUsize::new(0));
        let fan = fan_out_lifecycle(vec![
            Arc::new(Counter(a.clone())),
            Arc::new(Counter(b.clone())),
        ]);
        fan.observe(DaemonLifecycleEvent::Registered {
            id: 1,
            name: "x".into(),
            at: Instant::now(),
        });
        assert_eq!(a.load(Ordering::Relaxed), 1);
        assert_eq!(b.load(Ordering::Relaxed), 1);
    }

    /// BUG_AUDIT_2026_11_14 GANG-03: a crashed exclusive-resource task
    /// keeps its claim, and so its pin, until its failure is applied, and
    /// is not restarted meanwhile. Before the fix the claim was dropped at
    /// once, and while the task still read Running the next tick published
    /// an unpinned Run.
    #[tokio::test]
    async fn a_crashed_exclusive_task_keeps_its_pin_until_the_failure_is_applied() {
        use crate::adapter::net::behavior::meshos::DaemonIntent;
        use crate::adapter::net::cortex::workflow::TaskStatus;
        use crate::adapter::net::redex::Redex;

        let redex = Redex::new();
        let wf = Arc::new(WorkflowAdapter::open(&redex, 0x5C4E_DB20).await.unwrap());
        wf.submit(1).unwrap();
        let seq = wf.start(1).unwrap();
        wf.wait_for_seq(seq).await.unwrap();

        let bridge = Arc::new(Mutex::new(SchedulerBridge::new()));
        bridge.lock().on_running(1, ActiveClaim::new(0xA0, 1));
        let observer = BridgeLifecycleObserver {
            bridge: bridge.clone(),
            workflow: wf.clone(),
        };
        let daemon = super::super::daemon_ref::daemon_ref(1);
        observer.observe(DaemonLifecycleEvent::Crashed {
            id: daemon.id,
            name: daemon.name.clone(),
            at: Instant::now(),
            reason: "oom".into(),
        });

        let resolve = |island| (island == 0xA0).then_some(7);
        let intents = bridge.lock().desired_intents(&wf.state().read(), resolve);
        let t1 = intents
            .iter()
            .find(|u| u.daemon == daemon)
            .expect("task/1 projected");
        assert_eq!(t1.node, Some(7), "the exclusive pin survives the crash");
        assert_eq!(t1.intent, DaemonIntent::Stop, "not restarted while failing");

        // Once the failure is applied, the claim is released.
        let deadline = Instant::now() + Duration::from_secs(5);
        while wf.get(1).map(|s| s.status) != Some(TaskStatus::Failed) {
            assert!(Instant::now() < deadline, "the failure never folded");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(bridge.lock().settle_failures(&wf.state().read()).is_empty());
        assert!(
            bridge.lock().claims().get(&daemon).is_none(),
            "claim released"
        );
    }
}
