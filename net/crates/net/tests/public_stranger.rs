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
    node_with(keys, |config| config).await
}

/// On a private mesh, where a handshake need not prove the node id.
async fn private_node(keys: EntityKeypair) -> Arc<MeshNode> {
    node_with(keys, |config| config.with_public_psk(false)).await
}

async fn node_with(
    keys: EntityKeypair,
    adjust: impl FnOnce(MeshNodeConfig) -> MeshNodeConfig,
) -> Arc<MeshNode> {
    let mut config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(2))
        .with_handshake(2, Duration::from_secs(1))
        .with_announce_noise_key(true)
        .with_public_psk(true);
    config.socket_buffers.send_buffer_size = 256 * 1024;
    config.socket_buffers.recv_buffer_size = 256 * 1024;
    config.min_announce_interval = Duration::from_millis(50);
    let mut node = MeshNode::new(keys, adjust(config)).await.expect("node");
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

/// An open mesh asks for the proof at the door. Nobody gets in under the id of
/// another node, whether that node is there or not, and the owner's first call
/// already says who it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_gets_in_under_the_id_of_another() {
    let target = node(EntityKeypair::generate()).await;
    let seen = Seen::default();
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(seen.clone())))
        .expect("serve");
    let keys = EntityKeypair::generate();
    let member = keys.entity_id().clone();

    let refused = async || {
        let impostor = node(EntityKeypair::public_only(member.clone())).await;
        let (addr, key) = (target.local_addr(), target.public_key());
        let e = impostor.connect_via(addr, key, target.node_id()).await;
        let text = e.expect_err("refused").to_string();
        assert!(text.contains("did not prove which node it is"), "{text}");
    };
    refused().await;
    assert!(target.peer_session_id(member.node_id()).is_none());

    let owner = node(keys).await;
    dial(&owner, &target).await;
    let session = target.peer_session_id(member.node_id());
    refused().await;
    assert_eq!(target.peer_session_id(member.node_id()), session);
    knock(&owner, &target).await;
    let who = (member.node_id(), member.origin_hash(), Some(member.clone()));
    assert_eq!(*seen.lock(), [who]);
}

/// Somebody who saw a member's handshake can send it again. That opens a session
/// nobody can use, and it does not keep the member out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copied_handshake_does_not_keep_its_owner_out() {
    // Long enough that waiting for the copy to go silent would show.
    let patient = |config: MeshNodeConfig| config.with_session_timeout(Duration::from_secs(30));
    let target = node_with(EntityKeypair::generate(), patient).await;
    let seen = Seen::default();
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(seen.clone())))
        .expect("serve");
    let member = node(EntityKeypair::generate()).await;

    let wire = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let dialing = tokio::spawn({
        let (member, target) = (member.clone(), target.clone());
        let via = wire.local_addr().unwrap();
        async move {
            let _ = member
                .connect_via(via, target.public_key(), target.node_id())
                .await;
        }
    });
    let mut msg1 = vec![0; 2048];
    let (len, _) = wire.recv_from(&mut msg1).await.unwrap();
    dialing.abort();
    let copy = || wire.send_to(&msg1[..len], target.local_addr());
    let deadline = Instant::now() + Duration::from_secs(5);
    while target.peer_session_id(member.node_id()).is_none() {
        assert!(Instant::now() < deadline, "the copy opens a session");
        copy().await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let begun = Instant::now();
    dial(&member, &target).await;
    assert!(begun.elapsed() < Duration::from_secs(5));
    let session = target.peer_session_id(member.node_id());
    copy().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(target.peer_session_id(member.node_id()), session);
    knock(&member, &target).await;
    assert_eq!(seen.lock().len(), 1);
}

/// On a private mesh the node id and the origin of a call are what the caller
/// says. Only a proof
/// on the session that carries the call says who it is, and a proof from an
/// earlier session is worth nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_learns_who_calls_only_from_a_proof_on_that_session() {
    let target = private_node(EntityKeypair::generate()).await;
    let seen = Seen::default();
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(seen.clone())))
        .expect("serve");

    let keys = EntityKeypair::generate();
    let member = keys.entity_id().clone();
    let said = (member.node_id(), member.origin_hash());

    let first = private_node(keys.clone()).await;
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
    let impostor = private_node(EntityKeypair::public_only(member.clone())).await;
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
    let target = private_node(EntityKeypair::generate()).await;
    let seen = Seen::default();
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(seen.clone())))
        .expect("serve");
    let keys = EntityKeypair::generate();
    let member = keys.entity_id().clone();

    let first = private_node(keys).await;
    dial(&first, &target).await;
    first
        .announce_capabilities(CapabilitySet::new())
        .await
        .unwrap();
    knock(&first, &target).await;
    first.shutdown().await.unwrap();

    let impostor = private_node(EntityKeypair::public_only(member)).await;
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

/// Identities cost nothing, so sessions are counted by address. Somebody who
/// has used up one address keeps nobody at another address out, and those who
/// are in stay in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_address_does_not_use_up_a_node() {
    // One socket for both address families, so that loopback has two sources.
    let target = node_with(EntityKeypair::generate(), |mut config| {
        config.bind_addr = "[::]:0".parse().unwrap();
        config.with_sessions_per_source(3)
    })
    .await;
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(Seen::default())))
        .expect("serve");
    let port = target.local_addr().port();
    let enter = async |from: &MeshNode, host: &str| {
        let addr = format!("{host}:{port}").parse().unwrap();
        from.connect_via(addr, target.public_key(), target.node_id())
            .await
            .map_err(|e| e.to_string())
    };
    let mut crowd = Vec::new();
    for _ in 0..3 {
        let one = node(EntityKeypair::generate()).await;
        enter(&one, "127.0.0.1").await.expect("within the share");
        crowd.push(one);
    }
    let late = node(EntityKeypair::generate()).await;
    let refused = enter(&late, "127.0.0.1").await.unwrap_err();
    assert!(refused.contains("no room"), "{refused}");

    let elsewhere = node_with(EntityKeypair::generate(), |mut config| {
        config.bind_addr = "[::1]:0".parse().unwrap();
        config
    })
    .await;
    enter(&elsewhere, "[::1]").await.expect("another address");
    knock(&elsewhere, &target).await;
    knock(&crowd[0], &target).await;

    // Whoever leaves makes room.
    crowd.pop().unwrap().shutdown().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while let Err(e) = enter(&late, "127.0.0.1").await {
        assert!(Instant::now() < deadline, "{e}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    knock(&late, &target).await;
}

/// A program that reads no events does not keep any for strangers to fill.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_reads_no_events_keeps_none() {
    let closed = |config: MeshNodeConfig| config.with_inbound_queue_bytes(0);
    let target = node_with(EntityKeypair::generate(), closed).await;
    let _door = target
        .serve_rpc(DOOR, Arc::new(Door(Seen::default())))
        .expect("serve");
    let stranger = node(EntityKeypair::generate()).await;
    dial(&stranger, &target).await;
    let event = serde_json::json!({ "fill": 1 });
    let batch = net::event::Batch {
        shard_id: 0,
        events: vec![net::event::InternalEvent::from_value(event, 0, 0)],
        sequence_start: 0,
        process_nonce: net::event::batch_process_nonce(),
    };
    let sent = stranger.send_to_peer_node(target.node_id(), &batch);
    sent.await.expect("sent");
    let deadline = Instant::now() + Duration::from_secs(10);
    while target.inbound_refused() == 0 {
        assert!(Instant::now() < deadline, "the event was not refused");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    knock(&stranger, &target).await;
}

/// `accept` takes the peer's word for who it is, before the node starts. That is
/// no reason to send it what was meant for the node it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_does_not_go_to_a_peer_that_only_says_who_it_is() {
    let accepted = async |keys: EntityKeypair| {
        let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), PSK)
            .with_handshake(3, Duration::from_secs(2))
            .with_announce_noise_key(true)
            .with_public_psk(true);
        let caller = MeshNode::new(EntityKeypair::generate(), config.clone()).await;
        let peer = MeshNode::new(keys, config).await;
        let (caller, peer) = (Arc::new(caller.unwrap()), Arc::new(peer.unwrap()));
        let (from, to) = (peer.clone(), caller.clone());
        let dialed = tokio::spawn(async move {
            let (addr, key) = (to.local_addr(), *to.public_key());
            from.connect(addr, &key, to.node_id()).await
        });
        caller.accept(peer.node_id()).await.expect("accepted");
        dialed.await.unwrap().expect("connected");
        caller.start();
        peer.start();
        (caller, peer)
    };
    let owner = EntityKeypair::generate();
    let impostor = EntityKeypair::public_only(owner.entity_id().clone());
    let (caller, peer) = accepted(impostor).await;
    let id = peer.node_id();
    assert_eq!(id, owner.entity_id().node_id());
    assert!(caller.peer_session_id(id).is_some());
    let call = caller.call(id, DOOR, Bytes::new(), CallOptions::default());
    let refused = call.await.expect_err("sent to an impostor").to_string();
    assert!(refused.contains("has not proven"), "{refused}");
    let opened = caller.call_streaming(id, DOOR, Bytes::new(), CallOptions::default());
    let refused = opened.await.err().expect("sent to an impostor").to_string();
    assert!(refused.contains("has not proven"), "{refused}");

    // Its owner says so with a signature, and is called.
    let (caller, peer) = accepted(owner).await;
    let seen = Seen::default();
    let _door = peer.serve_rpc(DOOR, Arc::new(Door(seen.clone())));
    peer.prove_identity_to(caller.node_id())
        .await
        .expect("proof");
    knock(&caller, &peer).await;
    assert_eq!(seen.lock().len(), 1);
}

/// Two nodes that want to talk to each other use the one session they have,
/// whoever opened it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_ends_of_a_session_are_content_with_it() {
    let a = node(EntityKeypair::generate()).await;
    let b = node(EntityKeypair::generate()).await;
    dial(&a, &b).await;
    for node in [&a, &b] {
        let announced = node.announce_capabilities(CapabilitySet::new()).await;
        announced.expect("announce");
    }
    let heard =
        |of: &MeshNode, at: &MeshNode| at.peer_announced_noise_pubkey(of.node_id()).is_some();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !(heard(&a, &b) && heard(&b, &a)) {
        assert!(Instant::now() < deadline, "not announced");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let session = a.peer_session_id(b.node_id());
    let wait = Duration::from_secs(5);
    for _ in 0..3 {
        for (from, to) in [(&a, &b), (&b, &a)] {
            let path = from.ensure_session(to.node_id(), wait).await;
            assert_eq!(path.expect("a session"), SessionPath::Existing);
        }
    }
    assert_eq!(a.peer_session_id(b.node_id()), session);
    assert_eq!(b.peer_session_id(a.node_id()), session);
}

/// Proving it again on the same session asks the other end nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identity_is_proven_once_for_each_session() {
    let caller = private_node(EntityKeypair::generate()).await;
    let provider = private_node(EntityKeypair::generate()).await;
    dial(&caller, &provider).await;
    let id = provider.node_id();
    caller.prove_identity_to(id).await.expect("proof");
    // Nothing the provider says arrives any more.
    caller.block_peer(provider.local_addr());
    caller.prove_identity_to(id).await.expect("known already");
}
