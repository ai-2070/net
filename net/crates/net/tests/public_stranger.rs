// SPDX-License-Identifier: MIT OR Apache-2.0
//! What somebody can do who has a mesh's public key and nothing else.
//! Plan: `docs/internal/plans/PUBLIC_MESH_JOIN_PLAN.md`, slice 1.
//!
//! The target is a node with default settings. A stranger that keeps to its own
//! identity is an ordinary peer; these are about what it cannot do.
#![cfg(all(feature = "cortex", feature = "fixtures"))]

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::cortex::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
};
use net::adapter::net::mesh_rpc::CallOptions;
use net::adapter::net::{
    ChannelConfigRegistry, ChannelName, EntityId, EntityKeypair, MeshNode, MeshNodeConfig,
    SessionPath,
};
use net::adapter::Adapter;
use parking_lot::Mutex;

/// Well known, as an open mesh's is.
const PSK: [u8; 32] = [0x42; 32];
const DOOR: &str = "door.knock";

async fn node(keys: EntityKeypair) -> Arc<MeshNode> {
    let mut config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(2))
        .with_handshake(2, Duration::from_secs(1))
        .with_announce_noise_key(true)
        .with_public_psk(true);
    config.socket_buffers.send_buffer_size = 256 * 1024;
    config.socket_buffers.recv_buffer_size = 256 * 1024;
    config.min_announce_interval = Duration::from_millis(50);
    let mut node = MeshNode::new(keys, config).await.expect("node");
    // As the SDK builds it: a registry with nothing in it.
    node.set_channel_configs(Arc::new(ChannelConfigRegistry::new()));
    let node = Arc::new(node);
    node.start();
    node
}

/// Dial until it works: an id whose last session is still live is refused.
async fn dial(from: &MeshNode, to: &MeshNode) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while let Err(e) = from
        .connect_via(to.local_addr(), to.public_key(), to.node_id())
        .await
    {
        assert!(Instant::now() < deadline, "{e}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// What the service was told about each call: session peer, claimed origin,
/// proven caller.
type Seen = Arc<Mutex<Vec<(u64, u64, Option<EntityId>)>>>;

struct Door(Seen);

#[async_trait::async_trait]
impl RpcHandler for Door {
    async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        let seen = (ctx.session_peer, ctx.caller_origin, ctx.proven_caller);
        self.0.lock().push(seen);
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: Bytes::new(),
        })
    }
}

async fn knock(from: &Arc<MeshNode>, to: &MeshNode) {
    let call = from.call(to.node_id(), DOOR, Bytes::new(), CallOptions::default());
    let reply = tokio::time::timeout(Duration::from_secs(5), call).await;
    reply.expect("in time").expect("answered");
}

/// The node id and the origin of a call are what the caller says. Only a proof
/// on the session that carries the call says who it is, and a proof from an
/// earlier session is worth nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_learns_who_calls_only_from_a_proof_on_that_session() {
    let target = node(EntityKeypair::generate()).await;
    let seen = Seen::default();
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(seen.clone())))
        .expect("serve");

    let keys = EntityKeypair::generate();
    let member = keys.entity_id().clone();
    let said = (member.node_id(), member.origin_hash());

    let first = node(keys.clone()).await;
    dial(&first, &target).await;
    first
        .announce_capabilities(CapabilitySet::new())
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while target.peer_entity_id(member.node_id()).is_none() {
        assert!(Instant::now() < deadline, "the target knows the member");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    knock(&first, &target).await;
    first.prove_identity_to(target.node_id()).await.unwrap();
    knock(&first, &target).await;
    // It crashes: the target would forget a member that says it leaves.
    first.block_peer(target.local_addr());
    first.shutdown().await.unwrap();

    // Anybody can take the public half of its key and say the same things.
    let impostor = node(EntityKeypair::public_only(member.clone())).await;
    dial(&impostor, &target).await;
    assert!(impostor.prove_identity_to(target.node_id()).await.is_err());
    knock(&impostor, &target).await;

    let told = |proven| (said.0, said.1, proven);
    let expected = [told(None), told(Some(member.clone())), told(None)];
    assert_eq!(*seen.lock(), expected);
}

/// Once a member has said that it leaves, nobody without its key gets an answer
/// under its id, and asking for one does not bring the asking node down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_calls_as_a_member_that_left() {
    let target = node(EntityKeypair::generate()).await;
    let seen = Seen::default();
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(seen.clone())))
        .expect("serve");
    let keys = EntityKeypair::generate();
    let member = keys.entity_id().clone();

    let first = node(keys).await;
    dial(&first, &target).await;
    first
        .announce_capabilities(CapabilitySet::new())
        .await
        .unwrap();
    knock(&first, &target).await;
    first.shutdown().await.unwrap();

    let impostor = node(EntityKeypair::public_only(member)).await;
    dial(&impostor, &target).await;
    let call = impostor.call(target.node_id(), DOOR, Bytes::new(), CallOptions::default());
    let answer = tokio::time::timeout(Duration::from_secs(5), call).await;
    assert!(answer.expect("in time").is_err());
    assert_eq!(seen.lock().len(), 1, "only the member was heard");
}

/// Channels that nobody configured are closed, and so are the reply channels of
/// others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stranger_listens_to_nothing_that_was_not_opened() {
    let target = node(EntityKeypair::generate()).await;
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(Seen::default())))
        .expect("serve");
    let member = EntityKeypair::generate().entity_id().origin_hash();
    let stranger = node(EntityKeypair::generate()).await;
    dial(&stranger, &target).await;
    stranger
        .announce_capabilities(CapabilitySet::new())
        .await
        .unwrap();
    // The control: it may do what every caller does.
    let deadline = Instant::now() + Duration::from_secs(10);
    let own = format!("{DOOR}.replies.{:016x}", stranger.origin_hash());
    let own = ChannelName::new(&own).unwrap();
    while let Err(e) = stranger
        .subscribe_channel(target.node_id(), own.clone())
        .await
    {
        assert!(Instant::now() < deadline, "{e}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for name in [
        "sensors.kitchen".into(),
        format!("{DOOR}.replies.{member:016x}"),
    ] {
        let channel = ChannelName::new(&name).unwrap();
        let answer = stranger.subscribe_channel(target.node_id(), channel).await;
        assert!(answer.is_err(), "{name}");
    }
}

/// A stranger that got in first under a provider's node id receives nothing
/// meant for the provider.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_sent_to_somebody_who_only_claims_a_providers_id() {
    let hub = node(EntityKeypair::generate()).await;
    let keys = EntityKeypair::generate();
    let provider = node(keys.clone()).await;
    let consumer = node(EntityKeypair::generate()).await;
    dial(&provider, &hub).await;
    dial(&consumer, &hub).await;
    let id = provider.node_id();
    let deadline = Instant::now() + Duration::from_secs(10);
    while consumer.peer_announced_noise_pubkey(id).is_none() {
        assert!(Instant::now() < deadline, "the consumer finds the provider");
        for node in [&provider, &consumer] {
            node.announce_capabilities(CapabilitySet::new()).await.ok();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let squatter = node(EntityKeypair::public_only(keys.entity_id().clone())).await;
    dial(&squatter, &consumer).await;
    let budget = Duration::from_secs(3);
    let deadline = Instant::now() + Duration::from_secs(5);
    while consumer.peer_session_id(id).is_none() {
        assert!(Instant::now() < deadline, "the squatter is in");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!consumer.peer_session_authenticated(id));
    let path = consumer.ensure_session(id, budget).await;
    match path {
        Ok(path) => {
            assert_ne!(path, SessionPath::Existing);
            assert_eq!(
                consumer.peer_static_x25519(id),
                Some(*provider.public_key())
            );
        }
        Err(_) => assert!(!consumer.peer_session_authenticated(id)),
    }

    // The control: without one, the provider is reached and the session stays.
    squatter.shutdown().await.unwrap();
    let other = node(EntityKeypair::generate()).await;
    dial(&other, &hub).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while other.ensure_session(id, budget).await.is_err() {
        assert!(Instant::now() < deadline, "the provider is reachable");
        provider
            .announce_capabilities(CapabilitySet::new())
            .await
            .ok();
        other.announce_capabilities(CapabilitySet::new()).await.ok();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let again = other.ensure_session(id, budget).await.unwrap();
    assert_eq!(again, SessionPath::Existing);
}
