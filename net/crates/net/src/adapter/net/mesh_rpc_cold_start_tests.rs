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
