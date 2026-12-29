// SPDX-License-Identifier: MIT OR Apache-2.0
//! Many first calls at once (PERF_AUDIT_2026_12_17 finding 3).
//!
//! A call's first contact with a service subscribes to its reply channel,
//! and the target refuses that until it has pinned the caller's identity.
//! Every concurrent first call used to subscribe for itself, so a burst of
//! them was a burst of refusals — and 16 refusals throttle the caller for
//! 30 s.
use super::*;
use crate::adapter::net::cortex::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
};
use crate::adapter::net::mesh_rpc::{CallOptions, RpcError, ServeHandle};
use crate::adapter::net::ChannelConfig;

const BURST: usize = 64;

async fn connected_pair() -> (Arc<MeshNode>, Arc<MeshNode>) {
    async fn node() -> Arc<MeshNode> {
        let mut node = MeshNode::new(
            EntityKeypair::generate(),
            MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
                .with_heartbeat_interval(Duration::from_millis(200))
                .with_session_timeout(Duration::from_secs(10)),
        )
        .await
        .unwrap();
        node.set_channel_configs(Arc::new(ChannelConfigRegistry::new()));
        Arc::new(node)
    }
    let (caller, server) = (node().await, node().await);
    let accept = {
        let (server, caller_id) = (server.clone(), caller.node_id());
        tokio::spawn(async move { server.accept(caller_id).await.unwrap() })
    };
    caller
        .connect(server.local_addr(), server.public_key(), server.node_id())
        .await
        .unwrap();
    accept.await.unwrap();
    caller.start();
    server.start();
    (caller, server)
}

struct Echo;

#[async_trait::async_trait]
impl RpcHandler for Echo {
    async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: ctx.payload.body,
        })
    }
}

/// Serve each service the way the SDK does: with its channel defaults, which
/// bind every reply channel to the identity in its name.
fn serve(server: &Arc<MeshNode>, services: &[String]) -> Vec<ServeHandle> {
    let configs = server.channel_configs.as_ref().expect("a registry");
    services
        .iter()
        .map(|s| {
            configs
                .install_rpc_service_defaults(s)
                .expect("a valid service name");
            server.serve_rpc(s, Arc::new(Echo)).expect("serve")
        })
        .collect()
}

/// One call per listed service, all released together; the errors.
async fn burst(caller: &Arc<MeshNode>, target: u64, services: &[String]) -> Vec<RpcError> {
    let gate = Arc::new(tokio::sync::Barrier::new(services.len()));
    let calls: Vec<_> = services
        .iter()
        .cloned()
        .map(|service| {
            let (caller, gate) = (caller.clone(), gate.clone());
            tokio::spawn(async move {
                gate.wait().await;
                caller
                    .call(
                        target,
                        &service,
                        Bytes::from_static(b"x"),
                        CallOptions::default(),
                    )
                    .await
            })
        })
        .collect();
    let mut errors = Vec::new();
    for call in calls {
        if let Err(e) = call.await.expect("call task") {
            errors.push(e);
        }
    }
    errors
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_of_first_calls_to_one_service_all_succeed() {
    let (caller, server) = connected_pair().await;
    let services = vec!["cold".to_string(); BURST];
    let _serving = serve(&server, &services[..1]);
    let errors = burst(&caller, server.node_id(), &services).await;
    assert!(errors.is_empty(), "{} failed: {}", errors.len(), errors[0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_of_first_calls_to_many_services_all_succeed() {
    let (caller, server) = connected_pair().await;
    let services: Vec<String> = (0..BURST).map(|i| format!("cold.{i}")).collect();
    let _serving = serve(&server, &services);
    let errors = burst(&caller, server.node_id(), &services).await;
    assert!(errors.is_empty(), "{} failed: {}", errors.len(), errors[0]);
}

/// A service that refuses this caller for good costs a burst one caller's
/// attempts, not one set per call: the refusal is shared. Sharing nothing
/// would spend the peer's whole allowance on a question already answered,
/// and throttle its calls to services that do admit it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_refused_for_good_does_not_throttle_the_peer() {
    let (caller, server) = connected_pair().await;
    let root = EntityKeypair::generate();
    server.channel_configs.as_ref().unwrap().insert_prefix(
        "locked.replies.",
        ChannelConfig::new(ChannelId::parse("locked.replies.prefix").unwrap())
            .with_token_roots(vec![root.entity_id().clone()]),
    );
    let _serving = serve(&server, &["locked".to_string(), "open".to_string()]);

    let locked = vec!["locked".to_string(); BURST];
    let errors = burst(&caller, server.node_id(), &locked).await;
    assert_eq!(errors.len(), BURST, "the gate refuses every call");
    for e in &errors {
        assert!(
            matches!(e, RpcError::NoRoute { reason, .. } if reason.contains("Unauthorized")),
            "each call reports the refusal itself: {e}"
        );
    }

    let errors = burst(&caller, server.node_id(), &["open".to_string()]).await;
    assert!(errors.is_empty(), "the peer was throttled: {}", errors[0]);
}

/// A first subscribe that stalls (its datagram lost, say) holds up the calls
/// behind it only briefly. This one never finishes, so nothing but relief
/// by a waiter can release them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_first_subscribe_does_not_stall_later_calls() {
    use super::super::single_flight::Turn;
    let (caller, server) = connected_pair().await;
    let services = ["cold".to_string(), "other".to_string()];
    let _serving = serve(&server, &services);
    let target = server.node_id();
    let session = caller.peer_session_id(target).expect("a session");

    let subscribing = caller.rpc_reply_subscribing();
    let Turn::Lead(_stalled) = subscribing
        .by_service
        .join((target, session, "cold".to_string()))
        .await
    else {
        panic!("nothing else is subscribing")
    };
    let Turn::Lead(_first) = subscribing.first_contact.join((target, session)).await else {
        panic!("nothing else is subscribing")
    };

    let start = Instant::now();
    let errors = burst(&caller, target, &services).await;
    assert!(errors.is_empty(), "{}", errors[0]);
    assert!(
        start.elapsed() < Duration::from_millis(1_500),
        "the calls waited {:?} behind a stalled subscribe",
        start.elapsed()
    );
}

/// A lone first call whose subscribe is lost recovers on an early
/// retransmit. The first one used to be a third of the 5 s ack budget away,
/// so this call could not take less than 1.6 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_first_subscribe_is_sent_again_soon() {
    let (caller, server) = connected_pair().await;
    let services = ["cold".to_string()];
    let _serving = serve(&server, &services);
    // The server hears nothing from the caller for a moment.
    server.block_peer(caller.local_addr());
    let heal = {
        let (server, from) = (server.clone(), caller.local_addr());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            server.unblock_peer(&from);
        })
    };
    let start = Instant::now();
    let errors = burst(&caller, server.node_id(), &services).await;
    heal.await.unwrap();
    assert!(errors.is_empty(), "{}", errors[0]);
    assert!(
        start.elapsed() < Duration::from_millis(1_500),
        "the lost subscribe cost {:?}",
        start.elapsed()
    );
}

/// The early repeats are added to the even schedule, not taken from it: the
/// later transmissions stay where they were and the budget is unchanged.
#[test]
fn membership_waits_add_early_repeats_to_an_even_schedule() {
    let ms = Duration::from_millis;
    let plan = |budget, attempts| membership_waits(budget, attempts).collect::<Vec<_>>();
    let early = [ms(50), ms(150), ms(800), ms(1_000), ms(1_000)];
    assert_eq!(plan(ms(3_000), 3), early);
    assert_eq!(plan(ms(300), 3), [ms(100); 3], "already close together");
    assert_eq!(
        plan(ms(5_000), 1),
        [ms(5_000)],
        "one attempt is single-shot"
    );
    assert_eq!(plan(ms(5_000), 0), [ms(5_000)]);
}

/// Copies of a proof's messages lie ever further apart, and the last one has all
/// the time that is left.
#[test]
fn waits_for_answer_grow_and_fill_the_budget() {
    let ms = Duration::from_millis;
    let plan = |budget, copies| waits_for_answer(budget, copies).collect::<Vec<_>>();
    assert_eq!(plan(ms(1_000), 4), [ms(50), ms(150), ms(450), ms(350)]);
    assert_eq!(plan(ms(150), 4), [ms(50), ms(100)], "no time for more");
    assert_eq!(plan(ms(1_000), 1), [ms(1_000)]);
    assert!(plan(ms(0), 4).is_empty());
}
