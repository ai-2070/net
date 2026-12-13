//! The scheduler-bridge runtime facade.
//!
//! [`SchedulerBridge`] owns the one piece of cross-tick mutable state the
//! projections share — the [`ClaimRegistry`] — and composes all five
//! projections behind a single surface the driver loop drives:
//!   - **claim lifecycle:** [`on_running`](SchedulerBridge::on_running)
//!     (`Acquired::Running`) / [`on_released`](SchedulerBridge::on_released)
//!     (the `ClaimGuard` release) maintain the registry;
//!   - **desired-down:** [`desired_intents`](SchedulerBridge::desired_intents)
//!     merges Projection 1 + 2 into the `DaemonIntentUpdate`s to publish;
//!   - **observed-up:**
//!     [`lifecycle_transition`](SchedulerBridge::lifecycle_transition)
//!     (Projection 3) maps a daemon signal to the workflow transition to
//!     apply;
//!   - **veto:** [`check_migration`](SchedulerBridge::check_migration)
//!     (Projection 5) gates a migration on the registry.
//!
//! It holds **no live handles** (no `MeshOsHandle` / `WorkflowAdapter` /
//! `MeshNode`): it takes the read state per call and returns values. The
//! driver loop owns the handles and does the I/O — publish the intents,
//! call `MeshNode::set_liveness_down`, apply the transitions via
//! `WorkflowAdapter`. That keeps this facade pure and testable, and keeps
//! the bridge from importing the runtime (plan LD 5).

use std::collections::{HashMap, HashSet};

use crate::adapter::net::behavior::fold::{IslandId, NodeId};
use crate::adapter::net::behavior::meshos::{DaemonIntentUpdate, DaemonLifecycleSignal, DaemonRef};
use crate::adapter::net::cortex::workflow::{ActiveClaim, TaskId, TaskStatus, WorkflowState};

use super::claim_registry::ClaimRegistry;
use super::daemon_ref::daemon_ref;
use super::lifecycle::{
    apply_lifecycle, build_daemon_task_map, signal_implies_transition, LifecycleTransition,
};
use super::migration::{ClaimHeld, MigrationEligible};
use super::projection::{project_daemon_intents, project_forced_placements};

/// Compose Projection 1 (task → intent, `node: None`) and Projection 2
/// (claim → node-pin) into the single set of `DaemonIntentUpdate`s to
/// publish this tick — one intent per daemon, with claim-bearing daemons
/// pinned to their resolved host. Merging in-process (rather than
/// publishing both projections' outputs and relying on
/// `apply_daemon_intent`'s last-write-wins) emits one event per daemon,
/// not two. A claim whose daemon has no live task intent (stale) is
/// ignored; an island that no longer resolves leaves its daemon
/// run-anywhere (Projection 2 emits nothing for it). Output sorted by
/// daemon id.
pub fn desired_daemon_intents<F>(
    workflow: &WorkflowState,
    claims: &ClaimRegistry,
    resolve_host: F,
) -> Vec<DaemonIntentUpdate>
where
    F: Fn(IslandId) -> Option<NodeId>,
{
    // Projection 1 baseline, keyed by daemon for the overlay.
    let mut by_daemon: HashMap<DaemonRef, DaemonIntentUpdate> = project_daemon_intents(workflow)
        .into_iter()
        .map(|u| (u.daemon.clone(), u))
        .collect();
    // Projection 2 overlay: pin each claim-bearing daemon to its host by
    // setting only the `node` — Projection 1's Run/Stop is preserved, so a
    // claim held against a non-Running task stays Stop (pinned).
    for (daemon, host) in project_forced_placements(claims, resolve_host) {
        if let Some(intent) = by_daemon.get_mut(&daemon) {
            intent.node = Some(host);
        }
    }
    let mut out: Vec<DaemonIntentUpdate> = by_daemon.into_values().collect();
    out.sort_by_key(|u| u.daemon.id);
    out
}

/// The task a `task/<id>` daemon name refers to.
fn task_named(name: &str) -> Option<TaskId> {
    name.strip_prefix("task/")?.parse().ok()
}

/// The scheduler-bridge runtime facade — owns the [`ClaimRegistry`] and
/// composes the five projections. The driver loop holds one of these.

#[derive(Debug, Default)]
pub struct SchedulerBridge {
    claims: ClaimRegistry,
    /// Crashed tasks whose failure was requested but is not yet folded
    /// into the workflow state, with whether the failure append succeeded.
    ///
    /// BUG_AUDIT_2026_11_14 GANG-03: the driver used to drop a crashed
    /// task's claim at once. Until the failure folded, the task still
    /// read Running, so the next tick published an unpinned Run for an
    /// exclusive-resource task and MeshOS could restart it off its
    /// island. A failing task now keeps its claim (and its pin) and is
    /// projected as a pinned Stop, until the failure is applied.
    failing: HashMap<TaskId, bool>,
    /// Task → the registered daemon that executes it, and the reverse.
    ///
    /// BUG_AUDIT_2026_11_14 GANG-02: the bridge named every task by a
    /// synthesized `daemon_ref(task)` (a task-domain hash), but a real
    /// registered daemon's lifecycle events carry its signing key's origin
    /// hash. A lookup on the full ref never matched, so a real worker's
    /// start and crash never reached the task. Lifecycle events and
    /// desired intents are now normalized through this binding.
    bindings: HashMap<TaskId, DaemonRef>,
    bound: HashMap<DaemonRef, TaskId>,
    /// `Started` signals refused because their task was parked with no
    /// claim (GANG-08).
    refused_starts: u64,
}

impl SchedulerBridge {
    /// A bridge with no claims held.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that `task`'s step is now `Running` holding `claim` — call
    /// when `acquire_step` returns `Acquired::Running(guard)` (with `guard.claim()`).
    pub fn on_running(&mut self, task: TaskId, claim: ActiveClaim) {
        self.claims.insert(daemon_ref(task), claim);
    }

    /// Clear `task`'s claim `claim` — call when its `ClaimGuard` releases
    /// it, and also when `ClaimGuard::run` returns `ClaimedStep::Lost`: a
    /// lost claim left here would let a late `Started` restart the parked
    /// task with no claim (GANG-08). Returns whether it was cleared.
    /// Idempotent, and only `claim` is cleared: a release reported late
    /// for an earlier acquisition leaves a later one recorded (GANG-06).
    ///
    /// A pending crash failure is NOT cleared here: only
    /// [`Self::settle_failures`] does, once the failure is folded. A
    /// release arriving first would otherwise drop the failure while the
    /// task still read `Running`, losing its retry (GANG-03).
    pub fn on_released(&mut self, task: TaskId, claim: &ActiveClaim) -> bool {
        self.claims.release(&daemon_ref(task), claim)
    }

    /// A crashed task's failure was requested; `appended` says whether
    /// the append succeeded. The claim is kept until `settle_failures`
    /// sees the failure applied (GANG-03).
    pub fn on_fail_requested(&mut self, task: TaskId, appended: bool) {
        let entry = self.failing.entry(task).or_insert(false);
        *entry = *entry || appended;
    }

    /// Release the claims of failing tasks whose failure is now applied
    /// (the task no longer reads Running), and return those whose
    /// failure append has not succeeded yet, for the driver to retry.
    pub fn settle_failures(&mut self, workflow: &WorkflowState) -> Vec<TaskId> {
        let mut retry = Vec::new();
        let mut settled = Vec::new();
        for (&task, &appended) in &self.failing {
            let running = workflow
                .get(task)
                .is_some_and(|s| s.status == TaskStatus::Running);
            if !running {
                settled.push(task);
            } else if !appended {
                retry.push(task);
            }
        }
        for task in settled {
            self.failing.remove(&task);
            self.claims.remove(&daemon_ref(task));
        }
        retry.sort_unstable();
        retry
    }

    /// The `DaemonIntentUpdate`s to publish this tick (Projection 1 + 2
    /// merged). `resolve_host` maps a claim's island to its host node
    /// (the driver supplies a closure over the `IslandTopology` fold).
    pub fn desired_intents<F>(
        &self,
        workflow: &WorkflowState,
        resolve_host: F,
    ) -> Vec<DaemonIntentUpdate>
    where
        F: Fn(IslandId) -> Option<NodeId>,
    {
        let failing: HashSet<DaemonRef> = self.failing.keys().map(|&t| daemon_ref(t)).collect();
        let bound: HashMap<DaemonRef, &DaemonRef> = self
            .bindings
            .iter()
            .map(|(&t, d)| (daemon_ref(t), d))
            .collect();
        let mut intents = desired_daemon_intents(workflow, &self.claims, resolve_host);
        for intent in &mut intents {
            // A failing task is not restarted while its failure folds: Stop,
            // keeping the claim's pin (GANG-03).
            if failing.contains(&intent.daemon) {
                intent.intent = crate::adapter::net::behavior::meshos::DaemonIntent::Stop;
            }
            // Name the registered daemon, so MeshOS reconciles the identity
            // its lifecycle events describe (GANG-02).
            if let Some(real) = bound.get(&intent.daemon) {
                intent.daemon = (*real).clone();
            }
        }
        intents
    }

    /// Bind `task` to the registered daemon that executes it (GANG-02).
    /// A `Started` event for a daemon named `task/<id>` binds itself; call
    /// this for a worker registered under any other name.
    pub fn bind_task_daemon(&mut self, task: TaskId, daemon: DaemonRef) {
        if let Some(old) = self.bindings.insert(task, daemon.clone()) {
            self.bound.remove(&old);
        }
        // A daemon executes one task: rebinding it moves it, rather than
        // leaving its old task bound to it too (which emitted two intents
        // for one daemon).
        if let Some(previous) = self.bound.insert(daemon, task) {
            if previous != task {
                self.bindings.remove(&previous);
            }
        }
    }

    /// The registered daemon bound to `task`, if any.
    pub fn bound_daemon(&self, task: TaskId) -> Option<&DaemonRef> {
        self.bindings.get(&task)
    }

    /// Drop bindings whose task left the workflow.
    pub fn prune_bindings(&mut self, workflow: &WorkflowState) {
        let gone: Vec<TaskId> = self
            .bindings
            .keys()
            .copied()
            .filter(|&t| !workflow.contains(t))
            .collect();
        for task in gone {
            if let Some(daemon) = self.bindings.remove(&task) {
                self.bound.remove(&daemon);
            }
        }
    }

    /// Map a daemon lifecycle signal to the workflow transition to apply
    /// (Projection 3), or `None` for a system daemon, a no-op signal, or a
    /// refused `Started` (one for a task parked `Waiting` or `Blocked` that
    /// holds no claim; GANG-08, counted by
    /// [`refused_starts`](Self::refused_starts)). A `Started` for a
    /// `Submitted` task is confirmed with or without a claim, because the
    /// bridge cannot tell which tasks need an exclusive resource: that
    /// case is a known gap, and only `acquire_step` authorizes the step
    /// itself. A
    /// signal that can't imply a transition (health / saturation reports,
    /// graceful exit) returns *before* the daemon→task map is built, so the
    /// common high-frequency signals cost nothing. For a transition-bearing
    /// signal the map is rebuilt from `workflow`; a driver processing a
    /// burst can instead call [`build_daemon_task_map`] once and use
    /// [`apply_lifecycle`] directly.
    ///
    /// A registered daemon bound to a task (GANG-02) resolves through the
    /// binding first; a `Started` signal for an unbound daemon named
    /// `task/<id>` binds it.
    pub fn lifecycle_transition(
        &mut self,
        signal: &DaemonLifecycleSignal,
        daemon: &DaemonRef,
        workflow: &WorkflowState,
    ) -> Option<LifecycleTransition> {
        // A registered worker named after its task binds on start, but only
        // a task not bound yet: any daemon can be named `task/<id>`, and one
        // that started later must not displace the live worker.
        if matches!(signal, DaemonLifecycleSignal::Started { .. })
            && !self.bound.contains_key(daemon)
        {
            if let Some(task) = task_named(&daemon.name)
                .filter(|&t| workflow.contains(t) && !self.bindings.contains_key(&t))
            {
                if *daemon != daemon_ref(task) {
                    self.bind_task_daemon(task, daemon.clone());
                }
            }
        }
        if !signal_implies_transition(signal) {
            return None;
        }
        let transition = if let Some(&task) = self.bound.get(daemon) {
            let map = HashMap::from([(daemon.clone(), task)]);
            apply_lifecycle(signal, daemon, &map)
        } else {
            apply_lifecycle(signal, daemon, &build_daemon_task_map(workflow))
        };
        // BUG_AUDIT_2026_11_14 GANG-08: a `Started` is an observation, not
        // an authorization. A late or replayed one for a task parked
        // `Waiting` (its acquisition failed) or `Blocked` (a dependency is
        // unmet) used to make it `Running`, and the projection then asked
        // for execution with no claim. Such a start is confirmed only while
        // the task holds a claim. A task that is not parked (submitted, or
        // already running) is confirmed as before: a task that needs no
        // exclusive resource reaches `Running` this way. Known gap: the
        // bridge cannot tell an exclusive task from one that is not, so a
        // `Started` for a `Submitted` exclusive task is confirmed too,
        // before `acquire_step` has taken its claim. Execution is still
        // gated by the claim: only `acquire_step` hands out the guard.
        if let Some(LifecycleTransition::ConfirmRunning(task)) = transition {
            let parked = workflow
                .get(task)
                .is_some_and(|t| matches!(t.status, TaskStatus::Waiting | TaskStatus::Blocked));
            if parked && self.claims.get(&daemon_ref(task)).is_none() {
                self.refused_starts += 1;
                tracing::debug!(
                    task,
                    "scheduler bridge: refused a start for a parked task holding no claim"
                );
                return None;
            }
        }
        transition
    }

    /// How many `Started` signals were refused because their task was
    /// parked (`Waiting` or `Blocked`) and held no claim (GANG-08).
    pub fn refused_starts(&self) -> u64 {
        self.refused_starts
    }

    /// Gate a migration on the claim registry (Projection 5). `Ok` is the
    /// proof token that `daemon` holds no exclusive claim and may move;
    /// `Err(ClaimHeld)` is the veto.
    pub fn check_migration(&self, daemon: DaemonRef) -> Result<MigrationEligible, ClaimHeld> {
        MigrationEligible::check(daemon, &self.claims)
    }

    /// Borrow the claim registry read-only (diagnostics / tests).
    pub fn claims(&self) -> &ClaimRegistry {
        &self.claims
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::cortex::workflow::WorkflowAdapter;
    use crate::adapter::net::redex::Redex;

    #[test]
    fn claim_lifecycle_drives_the_migration_veto() {
        let mut bridge = SchedulerBridge::new();
        let d1 = daemon_ref(1);
        // Free daemon → migratable.
        assert!(bridge.check_migration(d1.clone()).is_ok());

        // Running with a claim → vetoed.
        bridge.on_running(1, ActiveClaim::new(0xA0, 1));
        assert!(bridge.check_migration(d1.clone()).is_err());
        assert_eq!(bridge.claims().get(&d1).map(|c| c.island()), Some(0xA0));

        // Released → migratable again.
        assert!(
            !bridge.on_released(1, &ActiveClaim::new(0xA0, 0)),
            "a release of another acquisition clears nothing"
        );
        assert!(bridge.check_migration(d1.clone()).is_err());
        assert!(bridge.on_released(1, &ActiveClaim::new(0xA0, 1)));
        assert!(bridge.check_migration(d1).is_ok());
    }

    #[tokio::test]
    async fn desired_intents_pins_only_the_claim_holder() {
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x5C4E_DB06).await.unwrap();
        wf.submit(1).unwrap();
        wf.submit(2).unwrap();
        wf.start(1).unwrap();
        let seq = wf.start(2).unwrap();
        wf.wait_for_seq(seq).await.unwrap();

        let mut bridge = SchedulerBridge::new();
        bridge.on_running(1, ActiveClaim::new(0xA0, 1));
        let resolve = |island| (island == 0xA0).then_some(7);

        let intents = bridge.desired_intents(&wf.state().read(), resolve);
        let by_name: HashMap<String, &DaemonIntentUpdate> =
            intents.iter().map(|u| (u.daemon.name.clone(), u)).collect();
        // One intent per task; the claim-holder pinned, the other free.
        assert_eq!(intents.len(), 2);
        assert_eq!(by_name["task/1"].node, Some(7));
        assert!(by_name["task/2"].node.is_none());
    }

    /// BUG_AUDIT_2026_11_14 GANG-08: a late or replayed `Started` for a
    /// task parked `Waiting` after a failed acquisition does not make it
    /// `Running` while it holds no claim. Before the fix every `Started`
    /// for a known task became `ConfirmRunning`.
    #[tokio::test]
    async fn a_started_signal_cannot_start_a_parked_task_without_a_claim() {
        use std::time::Instant;
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x5C4E_DB31).await.unwrap();
        wf.submit(1).unwrap();
        let seq = wf.wait(1).unwrap(); // parked: its acquisition failed
        wf.wait_for_seq(seq).await.unwrap();

        let mut bridge = SchedulerBridge::new();
        let started = DaemonLifecycleSignal::Started { at: Instant::now() };
        assert_eq!(
            bridge.lifecycle_transition(&started, &daemon_ref(1), &wf.state().read()),
            None,
            "a parked task without a claim is not started by an observation"
        );
        assert_eq!(bridge.refused_starts(), 1);

        // Holding a claim, the same start is confirmed.
        bridge.on_running(1, ActiveClaim::new(0xA0, 1));
        assert_eq!(
            bridge.lifecycle_transition(&started, &daemon_ref(1), &wf.state().read()),
            Some(LifecycleTransition::ConfirmRunning(1)),
        );

        // A task that is not parked (one needing no exclusive resource)
        // still reaches Running through its daemon's start.
        let seq = wf.submit(2).unwrap();
        wf.wait_for_seq(seq).await.unwrap();
        assert_eq!(
            bridge.lifecycle_transition(&started, &daemon_ref(2), &wf.state().read()),
            Some(LifecycleTransition::ConfirmRunning(2)),
        );
        assert_eq!(bridge.refused_starts(), 1);
    }

    #[tokio::test]
    async fn lifecycle_transition_maps_a_crash_to_failstep() {
        use std::time::Instant;

        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x5C4E_DB07).await.unwrap();
        let seq = wf.submit(1).unwrap();
        wf.wait_for_seq(seq).await.unwrap();

        let mut bridge = SchedulerBridge::new();
        let crash = DaemonLifecycleSignal::Crashed {
            at: Instant::now(),
            reason: "oom".into(),
        };
        assert_eq!(
            bridge.lifecycle_transition(&crash, &daemon_ref(1), &wf.state().read()),
            Some(LifecycleTransition::FailStep(1)),
        );
    }

    /// BUG_AUDIT_2026_11_14 GANG-02: a real registered worker (its id is
    /// its signing key's origin hash, not the bridge's synthesized task
    /// hash) drives its task's lifecycle, and desired intents name it.
    /// Before the fix its start and crash resolved to no task at all.
    #[tokio::test]
    async fn a_registered_workers_lifecycle_reaches_its_task() {
        use std::time::Instant;
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x5C4E_DB21).await.unwrap();
        wf.submit(1).unwrap();
        let seq = wf.start(1).unwrap();
        wf.wait_for_seq(seq).await.unwrap();

        let mut bridge = SchedulerBridge::new();
        let worker = DaemonRef {
            id: 0xABCD_0001, // an origin hash, not daemon_ref(1).id
            name: "task/1".into(),
        };
        assert_ne!(worker, daemon_ref(1));
        let at = Instant::now();
        assert_eq!(
            bridge.lifecycle_transition(
                &DaemonLifecycleSignal::Started { at },
                &worker,
                &wf.state().read()
            ),
            Some(LifecycleTransition::ConfirmRunning(1)),
        );
        assert_eq!(
            bridge.lifecycle_transition(
                &DaemonLifecycleSignal::Crashed {
                    at,
                    reason: "oom".into()
                },
                &worker,
                &wf.state().read()
            ),
            Some(LifecycleTransition::FailStep(1)),
        );
        let intents = bridge.desired_intents(&wf.state().read(), |_| None);
        assert!(
            intents.iter().any(|u| u.daemon == worker),
            "the desired intent names the registered worker: {intents:?}"
        );
    }

    /// GANG-03 review follow-up: a release that lands before the failure
    /// folds does not drop the pending failure, so its append is retried.
    #[tokio::test]
    async fn a_release_before_the_failure_folds_keeps_the_retry() {
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x5C4E_DB31).await.unwrap();
        wf.submit(1).unwrap();
        let seq = wf.start(1).unwrap();
        wf.wait_for_seq(seq).await.unwrap();

        let mut bridge = SchedulerBridge::new();
        bridge.on_running(1, ActiveClaim::new(0xA0, 1));
        bridge.on_fail_requested(1, false); // the append failed
        bridge.on_released(1, &ActiveClaim::new(0xA0, 1));
        assert_eq!(
            bridge.settle_failures(&wf.state().read()),
            vec![1],
            "the task still reads Running, so its failure is retried"
        );
    }

    /// GANG-02 review follow-ups: a later daemon named `task/<id>` does not
    /// displace the bound worker, and rebinding a daemon moves it.
    #[tokio::test]
    async fn bindings_are_not_displaced_and_a_rebind_moves() {
        use std::time::Instant;
        let redex = Redex::new();
        let wf = WorkflowAdapter::open(&redex, 0x5C4E_DB32).await.unwrap();
        wf.submit(1).unwrap();
        wf.submit(2).unwrap();
        let seq = wf.start(1).unwrap();
        wf.wait_for_seq(seq).await.unwrap();

        let mut bridge = SchedulerBridge::new();
        let worker = DaemonRef {
            id: 0xA1,
            name: "task/1".into(),
        };
        let imposter = DaemonRef {
            id: 0xB2,
            name: "task/1".into(),
        };
        let at = Instant::now();
        let state = wf.state();
        bridge.lifecycle_transition(
            &DaemonLifecycleSignal::Started { at },
            &worker,
            &state.read(),
        );
        bridge.lifecycle_transition(
            &DaemonLifecycleSignal::Started { at },
            &imposter,
            &state.read(),
        );
        assert_eq!(
            bridge.bound_daemon(1),
            Some(&worker),
            "the live worker stays bound"
        );

        bridge.bind_task_daemon(2, worker.clone());
        assert_eq!(bridge.bound_daemon(2), Some(&worker));
        assert_eq!(bridge.bound_daemon(1), None, "the daemon moved to task 2");
    }
}
