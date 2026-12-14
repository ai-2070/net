//! Rust SDK surface tests for `ReplicaGroup` / `ForkGroup` /
//! `StandbyGroup`. Covers Stage 1 of `SDK_GROUPS_SURFACE_PLAN.md`
//! — spawn, route, scale, failure/recovery, error paths.

#![cfg(feature = "groups")]

use std::sync::Arc;

use bytes::Bytes;

use net::adapter::net::behavior::capability::{CapabilityAnnouncement, CapabilitySet};
use net::adapter::net::behavior::loadbalance::{RequestContext, Strategy};
use net::adapter::net::compute::DaemonError as CoreDaemonError;
use net::adapter::net::identity::EntityId;
use net::adapter::net::state::causal::{CausalEvent, CausalLink};
use net_sdk::capabilities::CapabilityFilter;
use net_sdk::compute::{DaemonHostConfig, DaemonRuntime, MeshDaemon};
use net_sdk::groups::{
    ForkGroup, ForkGroupConfig, GroupError, GroupHealth, ReplicaGroup, ReplicaGroupConfig,
    StandbyGroup, StandbyGroupConfig,
};
use net_sdk::mesh::MeshBuilder;

const PSK: [u8; 32] = [0x42u8; 32];

// ---- Fixtures ---------------------------------------------------------

struct NoopDaemon;

impl MeshDaemon for NoopDaemon {
    fn name(&self) -> &str {
        "noop"
    }
    fn requirements(&self) -> CapabilityFilter {
        CapabilityFilter::default()
    }
    fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, CoreDaemonError> {
        Ok(vec![])
    }
}

/// Build a started `DaemonRuntime` with the given number of
/// synthetic peer nodes indexed in the capability graph, so the
/// scheduler has enough candidates for `place_with_spread`.
async fn runtime_with_peers(extra_peers: usize) -> DaemonRuntime {
    let mesh = MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .build()
        .await
        .expect("build mesh");

    // Inject synthetic capability announcements so the scheduler
    // has N+1 candidates (local + `extra_peers`). The core's
    // replica_group tests use the same pattern because
    // `place_with_spread` needs multiple distinct node IDs.
    let filler_eid = EntityId::from_bytes([0u8; 32]);
    for i in 0..extra_peers {
        let node_id = 0x1000_0000_0000_0000u64 + (i as u64 + 1);
        mesh.inner()
            .test_inject_capability_announcement(CapabilityAnnouncement::new(
                node_id,
                filler_eid.clone(),
                1,
                CapabilitySet::new(),
            ));
    }

    let rt = DaemonRuntime::new(Arc::new(mesh));
    rt.register_factory("noop", || Box::new(NoopDaemon))
        .expect("register factory");
    rt.start().await.expect("start runtime");
    rt
}

fn replica_config(n: u8, seed: u8) -> ReplicaGroupConfig {
    ReplicaGroupConfig {
        replica_count: n,
        group_seed: [seed; 32],
        lb_strategy: Strategy::RoundRobin,
        host_config: DaemonHostConfig::default(),
    }
}

// ---- ReplicaGroup tests -----------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_group_spawn_registers_members_and_reports_health() {
    let rt = runtime_with_peers(3).await;
    let group =
        ReplicaGroup::spawn(&rt, "noop", replica_config(3, 0x11)).expect("spawn replica group");

    assert_eq!(group.replica_count(), 3);
    assert_eq!(group.healthy_count(), 3);
    assert_eq!(group.health(), GroupHealth::Healthy);
    assert_eq!(rt.daemon_count(), 3);
    let replicas = group.replicas();
    assert_eq!(replicas.len(), 3);
    // Deterministic origin_hashes — same seed always produces the
    // same set of replica identities.
    for r in &replicas {
        assert!(r.healthy);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_group_route_event_returns_live_origin() {
    let rt = runtime_with_peers(3).await;
    let group =
        ReplicaGroup::spawn(&rt, "noop", replica_config(3, 0x22)).expect("spawn replica group");

    // Route 30 requests via consistent-hash on distinct keys — we
    // only care that every routed origin is one of the group's
    // live member origin_hashes.
    let live: std::collections::HashSet<u64> =
        group.replicas().iter().map(|m| m.origin_hash).collect();
    for i in 0..30u64 {
        let ctx = RequestContext::new().with_routing_key(format!("req-{i}"));
        let origin = group.route_event(&ctx).expect("route");
        assert!(
            live.contains(&origin),
            "route returned {:#x}; not in live set {:?}",
            origin,
            live
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_group_scale_up_and_down_tracks_daemon_count() {
    let rt = runtime_with_peers(5).await;
    let group = ReplicaGroup::spawn(&rt, "noop", replica_config(2, 0x33)).expect("spawn");
    assert_eq!(rt.daemon_count(), 2);

    group.scale_to(5).expect("scale up");
    assert_eq!(group.replica_count(), 5);
    assert_eq!(rt.daemon_count(), 5);

    group.scale_to(1).expect("scale down");
    assert_eq!(group.replica_count(), 1);
    assert_eq!(rt.daemon_count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_group_spawn_on_not_ready_runtime_errors() {
    // Build a runtime but DON'T call start().
    let mesh = MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .build()
        .await
        .expect("build mesh");
    let rt = DaemonRuntime::new(Arc::new(mesh));
    rt.register_factory("noop", || Box::new(NoopDaemon))
        .expect("register");

    let err = ReplicaGroup::spawn(&rt, "noop", replica_config(2, 0x44))
        .expect_err("spawn before start must error");
    assert!(matches!(err, GroupError::NotReady));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_group_unknown_kind_errors_with_factory_not_found() {
    let rt = runtime_with_peers(2).await;
    let err = ReplicaGroup::spawn(&rt, "never-registered", replica_config(2, 0x55))
        .expect_err("unknown kind must error");
    match err {
        GroupError::FactoryNotFound(k) => assert_eq!(k, "never-registered"),
        other => panic!("expected FactoryNotFound, got {other:?}"),
    }
}

// ---- ForkGroup tests --------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_group_forks_produce_unique_origins_with_verifiable_lineage() {
    let rt = runtime_with_peers(4).await;
    let parent_origin: u64 = 0xabcd_ef01;
    let fork_seq: u64 = 42;
    let group = ForkGroup::fork(
        &rt,
        "noop",
        parent_origin,
        fork_seq,
        ForkGroupConfig {
            fork_count: 3,
            lb_strategy: Strategy::RoundRobin,
            host_config: DaemonHostConfig::default(),
        },
    )
    .expect("fork");

    assert_eq!(group.fork_count(), 3);
    assert_eq!(group.parent_origin(), parent_origin);
    assert_eq!(group.fork_seq(), fork_seq);

    let members = group.members();
    let mut origins: Vec<u64> = members.iter().map(|m| m.origin_hash).collect();
    origins.sort_unstable();
    origins.dedup();
    assert_eq!(origins.len(), 3, "each fork must have a unique origin_hash");

    assert!(group.verify_lineage());

    let records = group.fork_records();
    assert_eq!(records.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_group_spawn_on_not_ready_runtime_errors() {
    let mesh = MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .build()
        .await
        .expect("build mesh");
    let rt = DaemonRuntime::new(Arc::new(mesh));
    rt.register_factory("noop", || Box::new(NoopDaemon))
        .expect("register");
    let err = ForkGroup::fork(
        &rt,
        "noop",
        0x1234,
        1,
        ForkGroupConfig {
            fork_count: 2,
            lb_strategy: Strategy::RoundRobin,
            host_config: DaemonHostConfig::default(),
        },
    )
    .expect_err("fork on not-ready runtime");
    assert!(matches!(err, GroupError::NotReady));
}

// ---- StandbyGroup tests -----------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standby_group_spawn_member_zero_is_active() {
    let rt = runtime_with_peers(3).await;
    let group = StandbyGroup::spawn(
        &rt,
        "noop",
        StandbyGroupConfig {
            member_count: 3,
            group_seed: [0x77; 32],
            host_config: DaemonHostConfig::default(),
        },
    )
    .expect("spawn standby");

    assert_eq!(group.member_count(), 3);
    assert_eq!(group.standby_count(), 2);
    assert_eq!(group.active_index(), 0);
    assert!(group.active_healthy());
    assert!(group.active_origin() != 0);
    assert_eq!(group.buffered_event_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standby_group_member_count_below_two_is_rejected() {
    let rt = runtime_with_peers(3).await;
    let err = StandbyGroup::spawn(
        &rt,
        "noop",
        StandbyGroupConfig {
            member_count: 1,
            group_seed: [0x88; 32],
            host_config: DaemonHostConfig::default(),
        },
    )
    .expect_err("member_count=1 must error");
    // Surfaces as GroupError::Core wrapping InvalidConfig.
    match err {
        GroupError::Core(_) => {}
        other => panic!("expected GroupError::Core, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standby_group_unknown_kind_errors() {
    let rt = runtime_with_peers(3).await;
    let err = StandbyGroup::spawn(
        &rt,
        "never-registered",
        StandbyGroupConfig {
            member_count: 2,
            group_seed: [0x99; 32],
            host_config: DaemonHostConfig::default(),
        },
    )
    .expect_err("unknown kind");
    match err {
        GroupError::FactoryNotFound(k) => assert_eq!(k, "never-registered"),
        other => panic!("expected FactoryNotFound, got {other:?}"),
    }
}

// Regression: the replay buffer must grow automatically on
// `DaemonRuntime::deliver(active_origin, event)` — no caller-side
// `on_event_delivered` pairing required. Before the fix,
// `StandbyGroup` relied on the caller to make both calls; a
// forgotten buffering call silently dropped events on failover.
// The fix installs a post-delivery observer at spawn so every
// successful delivery to the active's origin automatically feeds
// the buffer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standby_group_buffers_events_without_manual_hook() {
    use ::net::adapter::net::state::causal::{CausalEvent, CausalLink};
    use bytes::Bytes;

    let rt = runtime_with_peers(3).await;
    let group = StandbyGroup::spawn(
        &rt,
        "noop",
        StandbyGroupConfig {
            member_count: 3,
            group_seed: [0xAAu8; 32],
            host_config: DaemonHostConfig::default(),
        },
    )
    .expect("spawn standby");

    let active = group.active_origin();
    assert_eq!(group.buffered_event_count(), 0, "buffer starts empty");

    // Deliver three events through the plain `rt.deliver` path —
    // NO `group.on_event_delivered` call. The auto-wired observer
    // must catch every one.
    for i in 1..=3u64 {
        let event = CausalEvent {
            link: CausalLink {
                origin_hash: active,
                horizon_encoded: 0,
                sequence: i,
                parent_hash: 0,
            },
            payload: Bytes::from(format!("tick-{i}")),
            received_at: 0,
        };
        rt.deliver(active, &event).expect("deliver");
    }

    assert_eq!(
        group.buffered_event_count(),
        3,
        "expected 3 buffered events from automatic observer",
    );
}

/// BUG_AUDIT_2026_11_14 CGRP-07: a group mutation after its runtime shut
/// down registers nothing. Before the fix `scale_to` re-populated the
/// drained registry with hosts `deliver` refuses to use.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_mutations_after_runtime_shutdown_register_nothing() {
    let rt = runtime_with_peers(4).await;
    let group = ReplicaGroup::spawn(&rt, "noop", replica_config(2, 0x31)).expect("spawn replica");
    assert_eq!(rt.daemon_count(), 2);

    rt.shutdown().await.expect("shutdown");
    assert_eq!(rt.daemon_count(), 0, "shutdown drains the registry");

    assert!(
        group.scale_to(4).is_err(),
        "scale-up after shutdown is refused"
    );
    assert!(
        group.on_node_failure(0x1000_0000_0000_0001).is_err(),
        "replacement after shutdown is refused"
    );
    assert_eq!(rt.daemon_count(), 0, "nothing was re-registered");
}

/// Order-sensitive state: each input folds in non-commutatively, so two
/// members agree only if they applied the same inputs in the same order.
struct OrderDaemon {
    value: u64,
}

impl MeshDaemon for OrderDaemon {
    fn name(&self) -> &str {
        "order"
    }
    fn requirements(&self) -> CapabilityFilter {
        CapabilityFilter::default()
    }
    fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, CoreDaemonError> {
        let id = u64::from_le_bytes(event.payload[..8].try_into().unwrap());
        self.value = self.value.wrapping_mul(1_000_003).wrapping_add(id);
        Ok(vec![])
    }
    fn snapshot(&self) -> Option<Bytes> {
        Some(Bytes::copy_from_slice(&self.value.to_le_bytes()))
    }
    fn restore(&mut self, state: Bytes) -> Result<(), CoreDaemonError> {
        self.value = u64::from_le_bytes(state[..8].try_into().unwrap());
        Ok(())
    }
}

fn order_event(id: u64) -> CausalEvent {
    CausalEvent {
        link: CausalLink {
            origin_hash: 0xFEED,
            horizon_encoded: 0,
            sequence: id,
            parent_hash: 0,
        },
        payload: Bytes::copy_from_slice(&id.to_le_bytes()),
        received_at: 0,
    }
}

async fn order_value(rt: &DaemonRuntime, origin: u64) -> u64 {
    let snap = rt.snapshot(origin).await.unwrap().expect("stateful");
    u64::from_le_bytes(snap.state[..8].try_into().unwrap())
}

async fn order_group(seed: u8) -> (DaemonRuntime, StandbyGroup) {
    let rt = runtime_with_peers(3).await;
    rt.register_factory("order", || Box::new(OrderDaemon { value: 0 }))
        .expect("register order factory");
    let group = StandbyGroup::spawn(
        &rt,
        "order",
        StandbyGroupConfig {
            member_count: 2,
            group_seed: [seed; 32],
            host_config: DaemonHostConfig::default(),
        },
    )
    .expect("spawn standby");
    (rt, group)
}

/// BUG_AUDIT_2026_11_14 CGRP-08: a delivery to a member that is no longer
/// the active is refused, never processed unrecorded. Before the fix the
/// demoted host processed it and the replay log never saw it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delivery_to_a_demoted_member_is_refused() {
    let (rt, group) = order_group(0x51).await;
    let old_active = group.active_origin();
    rt.deliver(old_active, &order_event(1))
        .expect("deliver to active");
    let new_active = group.promote().expect("promote");
    assert_ne!(new_active, old_active);
    let logged = group.buffered_event_count();

    let late = rt.deliver(old_active, &order_event(2));
    assert!(
        matches!(late, Err(net_sdk::compute::DaemonError::NotActive(o)) if o == old_active),
        "a demoted member must refuse inputs, got {late:?}"
    );
    assert_eq!(
        group.buffered_event_count(),
        logged,
        "nothing unrecorded was accepted"
    );
}

/// CGRP-08: inputs are recorded in the order they were applied, so a
/// promoted standby's replay reproduces the active's state exactly, even
/// under concurrent producers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_inputs_replay_in_the_order_they_were_applied() {
    let (rt, group) = order_group(0x52).await;
    let active = group.active_origin();
    let rt = Arc::new(rt);
    let mut producers = Vec::new();
    for p in 0..4u64 {
        let rt = rt.clone();
        producers.push(std::thread::spawn(move || {
            for i in 0..200u64 {
                rt.deliver(active, &order_event(p * 1_000 + i + 1))
                    .expect("deliver");
            }
        }));
    }
    for t in producers {
        t.join().unwrap();
    }
    let applied = order_value(&rt, active).await;
    let promoted = group.promote().expect("promote");
    assert_eq!(
        order_value(&rt, promoted).await,
        applied,
        "replay must reproduce the active's applied order"
    );
}

/// Where `ReenteringDaemon` delivers, and what that delivery returned. The
/// runtime is held weakly, so the test still owns (and shuts down) it.
static REENTRY_TARGET: std::sync::OnceLock<(std::sync::Weak<DaemonRuntime>, u64)> =
    std::sync::OnceLock::new();
static REENTRY_OUTCOME: parking_lot::Mutex<Option<String>> = parking_lot::Mutex::new(None);

/// A member that, while processing, delivers into another standby group.
struct ReenteringDaemon;

impl MeshDaemon for ReenteringDaemon {
    fn name(&self) -> &str {
        "reenter"
    }
    fn requirements(&self) -> CapabilityFilter {
        CapabilityFilter::default()
    }
    fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, CoreDaemonError> {
        if let Some((rt, target)) = REENTRY_TARGET
            .get()
            .and_then(|(rt, target)| Some((rt.upgrade()?, *target)))
        {
            let outcome = rt.deliver(target, event);
            *REENTRY_OUTCOME.lock() = Some(format!("{outcome:?}"));
        }
        Ok(vec![])
    }
}

/// CGRP-08 review follow-up: the member interceptor refuses a delivery
/// made from inside a standby-group member's processing. Group locks are
/// held while a member processes, so a nested delivery could re-enter one
/// or deadlock against a delivery running the other way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delivery_nested_in_a_standby_members_processing_is_refused() {
    let rt = Arc::new(runtime_with_peers(3).await);
    rt.register_factory("order", || Box::new(OrderDaemon { value: 0 }))
        .expect("register order factory");
    rt.register_factory("reenter", || Box::new(ReenteringDaemon))
        .expect("register reenter factory");
    let config = |seed: u8| StandbyGroupConfig {
        member_count: 2,
        group_seed: [seed; 32],
        host_config: DaemonHostConfig::default(),
    };
    let target = StandbyGroup::spawn(&rt, "order", config(0x61)).expect("spawn target");
    let outer = StandbyGroup::spawn(&rt, "reenter", config(0x62)).expect("spawn outer");
    REENTRY_TARGET
        .set((Arc::downgrade(&rt), target.active_origin()))
        .unwrap_or_else(|_| panic!("set once"));

    rt.deliver(outer.active_origin(), &order_event(1))
        .expect("the outer delivery itself succeeds");
    let outcome = REENTRY_OUTCOME
        .lock()
        .clone()
        .expect("the member delivered");
    assert!(
        outcome.contains("ReentrantDelivery"),
        "a nested delivery must be refused, got {outcome}"
    );
    assert_eq!(
        target.buffered_event_count(),
        0,
        "the target applied nothing"
    );
    drop((outer, target));
    rt.shutdown().await.expect("shutdown");
}

/// Two handshaken meshes: `rt` runs on the local one, with a `"noop"`
/// factory and three filler peers for placement; the publisher owns a
/// global channel. Shared by the CGRP-10 scale-down tests.
struct ShrinkFixture {
    rt: DaemonRuntime,
    publisher: net_sdk::mesh::Mesh,
    channel: net_sdk::ChannelName,
    channel_id: net_sdk::ChannelId,
    pub_id: u64,
    node: u64,
}

impl ShrinkFixture {
    async fn new(channel: &str) -> Self {
        use net_sdk::mesh::Mesh;
        use net_sdk::{ChannelConfig, ChannelId, ChannelName, Visibility};
        use std::time::Duration;

        async fn handshake(a: &Mesh, b: &Mesh) {
            let addr_b = b.inner().local_addr();
            let pub_b = *b.inner().public_key();
            let nid_b = b.inner().node_id();
            let nid_a = a.inner().node_id();
            let (r1, r2) = tokio::join!(b.inner().accept(nid_a), async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                a.inner().connect(addr_b, &pub_b, nid_b).await
            });
            r1.expect("accept");
            r2.expect("connect");
        }

        let local = MeshBuilder::new("127.0.0.1:0", &PSK)
            .unwrap()
            .build()
            .await
            .expect("local mesh");
        let publisher = MeshBuilder::new("127.0.0.1:0", &PSK)
            .unwrap()
            .build()
            .await
            .expect("publisher mesh");
        handshake(&local, &publisher).await;
        let filler_eid = EntityId::from_bytes([0u8; 32]);
        for i in 0..3u64 {
            local
                .inner()
                .test_inject_capability_announcement(CapabilityAnnouncement::new(
                    0x1000_0000_0000_0000u64 + i + 1,
                    filler_eid.clone(),
                    1,
                    CapabilitySet::new(),
                ));
        }
        let rt = DaemonRuntime::new(Arc::new(local));
        rt.register_factory("noop", || Box::new(NoopDaemon))
            .expect("register factory");
        rt.start().await.expect("start runtime");
        rt.mesh().start().expect("local start");
        publisher.start().expect("publisher start");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let channel = ChannelName::new(channel).unwrap();
        let channel_id = ChannelId::new(channel.clone());
        publisher.register_channel(
            ChannelConfig::new(channel_id.clone()).with_visibility(Visibility::Global),
        );
        let pub_id = publisher.inner().node_id();
        let node = rt.mesh().inner().node_id();
        Self {
            rt,
            publisher,
            channel,
            channel_id,
            pub_id,
            node,
        }
    }

    fn on_roster(&self) -> bool {
        self.publisher
            .inner()
            .roster()
            .members(&self.channel_id)
            .contains(&self.node)
    }

    /// Spawn a two-member group and subscribe member 1 to the channel;
    /// returns the group and member 1's origin.
    async fn group_with_subscribed_trailer(&self, seed: u8) -> (ReplicaGroup, u64) {
        let group = ReplicaGroup::spawn(&self.rt, "noop", replica_config(2, seed)).expect("spawn");
        let trailing = member_origin(&group, 1);
        self.rt
            .subscribe_channel(trailing, self.pub_id, self.channel.clone(), None)
            .await
            .expect("subscribe");
        assert!(self.on_roster());
        (group, trailing)
    }

    /// Poll for up to 2 s until the node has left the roster.
    async fn left_roster(&self) -> bool {
        for _ in 0..40 {
            if !self.on_roster() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        false
    }
}

fn member_origin(group: &ReplicaGroup, index: u8) -> u64 {
    group
        .replicas()
        .into_iter()
        .find(|m| m.index == index)
        .unwrap_or_else(|| panic!("member {index}"))
        .origin_hash
}

/// BUG_AUDIT_2026_11_14 CGRP-10: shrinking a group leaves the channels
/// its removed members subscribed to, as `stop` does for a single
/// daemon. Before, the trailing member was unregistered in core with its
/// ledger discarded, and this node stayed on the publisher's roster.
///
/// Gated on `groups` like the rest of this file; CI's SDK test job does
/// not enable it, so this runs locally.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_down_leaves_the_removed_members_channels() {
    let fx = ShrinkFixture::new("sensors/group-shrink").await;
    let (group, _) = fx.group_with_subscribed_trailer(0x5A).await;

    group.scale_to(1).expect("scale down");
    assert!(
        fx.left_roster().await,
        "the removed member was the last subscriber: the node must leave the roster"
    );
}

/// Review of #1598: the CGRP-10 teardown needed a current tokio runtime,
/// and the Go (cgo thread) and Python (`py.detach`) bindings call the
/// sync `scale_to` from threads that have none, so it skipped the
/// teardown with an `eprintln!` and the node stayed on the roster. It
/// now spawns on the runtime `start` captured.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_down_from_a_thread_without_a_runtime_leaves_channels() {
    let fx = ShrinkFixture::new("sensors/group-shrink-ffi").await;
    let (group, _) = fx.group_with_subscribed_trailer(0x5B).await;

    std::thread::scope(|s| {
        s.spawn(|| {
            assert!(
                tokio::runtime::Handle::try_current().is_err(),
                "the call must come from a thread with no runtime, as cgo's does"
            );
            group.scale_to(1).expect("scale down");
        })
        .join()
        .expect("scale thread");
    });
    assert!(
        fx.left_roster().await,
        "a scale-down from a runtime-less thread must still leave the channel"
    );
}

/// Review of #1598: replica members derive their origin from their
/// index, so `scale_to(1)` then `scale_to(2)` re-registers the trailing
/// member's origin. When the new incarnation subscribed before the
/// shrink's teardown took the membership lock, the teardown excluded
/// that origin from the held-elsewhere check and unsubscribed the node
/// from under it. The teardown now re-checks under the lock.
///
/// A current-thread runtime makes the interleaving deterministic: the
/// teardown task spawned by `scale_to(1)` cannot run before the test's
/// own subscribe takes the (FIFO) membership lock.
#[tokio::test(flavor = "current_thread")]
async fn regrow_before_teardown_keeps_the_new_members_channel() {
    let fx = ShrinkFixture::new("sensors/group-regrow").await;
    let (group, trailing) = fx.group_with_subscribed_trailer(0x5C).await;

    group.scale_to(1).expect("scale down");
    group.scale_to(2).expect("scale back up");
    let reborn = member_origin(&group, 1);
    assert_eq!(reborn, trailing, "the slot's origin is reused");
    fx.rt
        .subscribe_channel(reborn, fx.pub_id, fx.channel.clone(), None)
        .await
        .expect("the new incarnation subscribes");

    // Let the shrink's teardown run, and any Unsubscribe it sent land.
    assert!(
        !fx.left_roster().await,
        "the live member holds the channel: the node must stay on the roster"
    );
}
