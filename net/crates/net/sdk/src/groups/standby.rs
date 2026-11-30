//! SDK wrapper around `adapter::net::compute::StandbyGroup`.
//!
//! Active-passive replication. One member processes events; N−1
//! standbys hold snapshots and catch up via `sync_standbys`. On
//! active failure, `promote` picks the standby with the highest
//! `synced_through` sequence, re-keys it to active, and replays
//! any events that arrived after the last sync.
//!
//! # Usage pattern
//!
//! ```ignore
//! let group = StandbyGroup::spawn(&rt, "counter", cfg)?;
//!
//! // Every event deliver — this ALSO buffers it for replay:
//! rt.deliver(group.active_origin(), &event)?;
//!
//! // Periodic catchup:
//! group.sync_standbys()?;
//!
//! // On active node failure:
//! group.on_node_failure(failed_node)?;  // may auto-promote
//! ```
//!
//! **Replay buffering is automatic.** The group installs a delivery
//! interceptor on every member's origin at spawn, so every
//! `DaemonRuntime::deliver` to the active is processed and recorded in
//! the replay log in one step, under the group lock, and a delivery to
//! a member that is not the active fails with `DaemonError::NotActive`.
//! Do NOT also call `on_event_delivered`: the buffer does not dedup,
//! so a paired manual call buffers each event twice and promotion
//! replays it twice — silently diverging stateful daemons. That
//! method exists for tests that simulate a gap without a live
//! runtime. (Same contract as the Node and TS SDKs.)

use parking_lot::Mutex;
use std::sync::Arc;

use ::net::adapter::net::compute::DaemonHostConfig;
use ::net::adapter::net::compute::{
    standby_group::StandbyGroup as CoreStandbyGroup,
    standby_group::StandbyGroupConfig as CoreStandbyGroupConfig,
};
use ::net::adapter::net::state::causal::CausalEvent;

use crate::compute::{DaemonError, DaemonRuntime, InterceptorHandle};
use crate::groups::common::{GroupHealth, MemberInfo, MemberRole};
use crate::groups::error::GroupError;
use crate::groups::fence::{fence_after_registration, require_ready};

/// Configuration for a standby group.
#[derive(Debug, Clone)]
pub struct StandbyGroupConfig {
    /// Total members (1 active + N−1 standbys). Must be ≥ 2 or
    /// the core rejects with `InvalidConfig`.
    pub member_count: u8,
    /// 32-byte seed for deterministic per-member keypair derivation.
    pub group_seed: [u8; 32],
    /// Daemon host configuration applied to every member.
    pub host_config: DaemonHostConfig,
}

impl From<StandbyGroupConfig> for CoreStandbyGroupConfig {
    fn from(cfg: StandbyGroupConfig) -> Self {
        CoreStandbyGroupConfig {
            member_count: cfg.member_count,
            group_seed: cfg.group_seed,
            host_config: cfg.host_config,
        }
    }
}

/// A standby group. See module docs for the usage pattern.
pub struct StandbyGroup {
    /// One delivery interceptor per member origin (BUG_AUDIT_2026_11_14
    /// CGRP-08). `DaemonRuntime::deliver` to a member goes through it:
    /// under the group lock, a delivery to the active is processed AND
    /// appended to the replay log in one step, and a delivery to any
    /// other member is refused with `DaemonError::NotActive`.
    ///
    /// Declared first so the handles drop (unregistering) before
    /// `inner` does.
    _interceptors: Vec<InterceptorHandle>,
    inner: Arc<Mutex<CoreStandbyGroup>>,
    runtime: DaemonRuntime,
    /// Kind the group was spawned under. Pinned at spawn so
    /// `promote` / `on_node_failure` can't be passed a different
    /// kind that would reconstruct the newly-active member from
    /// a different implementation than the original active +
    /// standbys were built from.
    kind: String,
}

/// Build the delivery interceptor for one member origin.
///
/// Replaces the old post-delivery observer, which ran after the active
/// had processed an input and took the group lock separately: a
/// promotion between the two steps unbound the observer, so a processed
/// input went unrecorded, and two inputs could be recorded in the
/// opposite order to the one they were applied in (CGRP-08). Here the
/// group lock covers processing and recording, and sync and promotion
/// take the same lock, so the replay log is exactly the applied order.
///
/// Lock order is group lock → registry (host mutex) on every path. A
/// delivery into a standby group made from inside a standby-group
/// member's processing (its own group, which would re-enter the lock, or
/// another, which can deadlock against a delivery in the other direction)
/// is refused with [`DaemonError::ReentrantDelivery`].
fn make_member_interceptor(
    inner: &Arc<Mutex<CoreStandbyGroup>>,
    runtime: &DaemonRuntime,
    origin: u64,
) -> crate::compute::DeliverInterceptor {
    let weak = Arc::downgrade(inner);
    let registry = runtime.registry_arc();
    Arc::new(move |event: &CausalEvent| {
        let Some(core) = weak.upgrade() else {
            // The group is gone and this interceptor is about to be
            // removed. Delivering directly would bypass whatever now owns
            // the origin (a group recreated with the same deterministic
            // keypairs registers its own interceptor), so refuse.
            return Err(DaemonError::NotActive(origin));
        };
        let _entered = GroupDeliveryGuard::enter(origin)?;
        let mut guard = core.lock();
        if guard.active_origin() != origin {
            return Err(DaemonError::NotActive(origin));
        }
        let outputs = registry.deliver(origin, event).map_err(DaemonError::Core)?;
        guard.on_event_delivered(event.clone());
        Ok(outputs)
    })
}

thread_local! {
    /// Set while this thread is inside a standby group's delivery.
    static IN_GROUP_DELIVERY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Marks this thread as inside a standby group's delivery for the guard's
/// life; refuses a nested one.
struct GroupDeliveryGuard;

impl GroupDeliveryGuard {
    fn enter(origin: u64) -> Result<Self, DaemonError> {
        if IN_GROUP_DELIVERY.with(|flag| flag.replace(true)) {
            return Err(DaemonError::ReentrantDelivery(origin));
        }
        Ok(Self)
    }
}

impl Drop for GroupDeliveryGuard {
    fn drop(&mut self) {
        IN_GROUP_DELIVERY.with(|flag| flag.set(false));
    }
}

impl StandbyGroup {
    /// Spawn a standby group. Member 0 starts as active; the rest
    /// start as standbys with no snapshot (`synced_through == 0`).
    /// The kind is stored and reused by every subsequent mutator.
    pub fn spawn(
        runtime: &DaemonRuntime,
        kind: &str,
        config: StandbyGroupConfig,
    ) -> Result<Self, GroupError> {
        if !runtime.is_ready_pub() {
            return Err(GroupError::NotReady);
        }
        let factory = runtime
            .factory_for_kind_pub(kind)
            .map_err(|_| GroupError::FactoryNotFound(kind.to_string()))?;
        let scheduler = runtime.scheduler_arc();
        let registry = runtime.registry_arc();
        let core =
            CoreStandbyGroup::spawn(config.into(), move || (factory)(), &scheduler, &registry)?;
        fence_after_registration(runtime, core.members())?;
        let inner = Arc::new(Mutex::new(core));

        // One interceptor per member origin. Member origins are fixed
        // for the group's life (keypairs are derived per index), so
        // promotion and re-placement need no rebinding.
        let origins: Vec<u64> = inner
            .lock()
            .members()
            .iter()
            .map(|m| m.origin_hash)
            .collect();
        let interceptors = origins
            .into_iter()
            .map(|origin| {
                runtime.register_deliver_interceptor(
                    origin,
                    make_member_interceptor(&inner, runtime, origin),
                )
            })
            .collect();

        Ok(Self {
            _interceptors: interceptors,
            inner,
            runtime: runtime.clone(),
            kind: kind.to_string(),
        })
    }

    /// The kind this group was spawned with.
    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// `origin_hash` of the current active member. Events always
    /// go through the active; standbys don't process inputs.
    pub fn active_origin(&self) -> u64 {
        self.inner.lock().active_origin()
    }

    /// **Test-only.** Manually push an event into the replay
    /// buffer. Production code does NOT need to call this — the
    /// member interceptors installed at `spawn` feed the buffer on every
    /// `DaemonRuntime::deliver(active_origin, event)`. The method
    /// stays public (and `#[doc(hidden)]`) so tests can simulate
    /// a gap between the last sync and a failure without a live
    /// runtime, but it's not part of the stable public API.
    #[doc(hidden)]
    pub fn on_event_delivered(&self, event: CausalEvent) {
        self.inner.lock().on_event_delivered(event);
    }

    /// Snapshot the active and push to every standby. Returns the
    /// sequence number through which the sync caught up.
    pub fn sync_standbys(&self) -> Result<u64, GroupError> {
        let registry = self.runtime.registry_arc();
        let mut guard = self.inner.lock();
        Ok(guard.sync_standbys(&registry)?)
    }

    /// Promote the most-synced standby to active. Used
    /// automatically by `on_node_failure` when the active fails;
    /// can also be called manually for planned failover.
    /// Returns the promoted member's new `origin_hash` (stays
    /// the same as before — keypair is re-derived deterministically).
    /// Reuses the group's spawn kind; no external parameter.
    pub fn promote(&self) -> Result<u64, GroupError> {
        let factory = self
            .runtime
            .factory_for_kind_pub(&self.kind)
            .map_err(|_| GroupError::FactoryNotFound(self.kind.clone()))?;
        let scheduler = self.runtime.scheduler_arc();
        let registry = self.runtime.registry_arc();
        // The member interceptors read the active under this same lock,
        // so no delivery can fall between the promotion and recording.
        let mut guard = self.inner.lock();
        let new_origin = guard.promote(move || (factory)(), &registry, &scheduler)?;
        drop(guard);
        Ok(new_origin)
    }

    /// Handle node failure. If the active was on `failed_node_id`,
    /// auto-promotes the most-synced standby and returns its
    /// `origin_hash`. If only standbys were affected, returns
    /// `None` — the caller can re-sync those standbys later.
    pub fn on_node_failure(&self, failed_node_id: u64) -> Result<Option<u64>, GroupError> {
        require_ready(&self.runtime)?;
        let factory = self
            .runtime
            .factory_for_kind_pub(&self.kind)
            .map_err(|_| GroupError::FactoryNotFound(self.kind.clone()))?;
        let scheduler = self.runtime.scheduler_arc();
        let registry = self.runtime.registry_arc();
        let mut guard = self.inner.lock();
        // Fenced whatever the core operation returned: one that fails partway
        // may already have registered hosts a concurrent shutdown missed.
        let outcome =
            guard.on_node_failure(failed_node_id, move || (factory)(), &scheduler, &registry);
        fence_after_registration(&self.runtime, guard.members())?;
        let result = outcome?;
        drop(guard);
        Ok(result)
    }

    pub fn on_node_recovery(&self, recovered_node_id: u64) {
        let registry = self.runtime.registry_arc();
        let mut guard = self.inner.lock();
        guard.on_node_recovery(recovered_node_id, &registry);
    }

    pub fn health(&self) -> GroupHealth {
        self.inner.lock().health()
    }

    pub fn active_healthy(&self) -> bool {
        self.inner.lock().active_healthy()
    }

    pub fn active_index(&self) -> u8 {
        self.inner.lock().active_index()
    }

    pub fn member_role(&self, index: u8) -> Option<MemberRole> {
        self.inner.lock().member_role(index)
    }

    pub fn synced_through(&self, index: u8) -> Option<u64> {
        self.inner.lock().synced_through(index)
    }

    pub fn buffered_event_count(&self) -> usize {
        self.inner.lock().buffered_event_count()
    }

    pub fn group_id(&self) -> u32 {
        self.inner.lock().group_id()
    }

    pub fn members(&self) -> Vec<MemberInfo> {
        self.inner.lock().members().to_vec()
    }

    pub fn member_count(&self) -> u8 {
        self.inner.lock().member_count()
    }

    pub fn standby_count(&self) -> u8 {
        self.inner.lock().standby_count()
    }
}

impl std::fmt::Debug for StandbyGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let guard = self.inner.lock();
        f.debug_struct("StandbyGroup")
            .field("group_id", &format_args!("{:#x}", guard.group_id()))
            .field("active_index", &guard.active_index())
            .field("member_count", &guard.member_count())
            .field("buffered_events", &guard.buffered_event_count())
            .finish()
    }
}

#[cfg(test)]
mod reentrancy_tests {
    use super::*;

    /// CGRP-08 review follow-up: a delivery nested inside a standby
    /// group's delivery on the same thread is refused, not left to
    /// re-enter (or deadlock on) a group lock; the flag clears with the
    /// outer delivery.
    #[test]
    fn a_nested_group_delivery_is_refused_and_the_flag_clears() {
        let outer = GroupDeliveryGuard::enter(1).expect("the outer delivery enters");
        assert!(matches!(
            GroupDeliveryGuard::enter(2),
            Err(DaemonError::ReentrantDelivery(2))
        ));
        drop(outer);
        assert!(
            GroupDeliveryGuard::enter(3).is_ok(),
            "the flag clears on exit"
        );
    }
}
