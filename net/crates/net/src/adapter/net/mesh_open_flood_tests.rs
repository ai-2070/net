//! An open mesh under a flood (`docs/internal/plans/OPEN_MESH_ADMISSION_DESIGN.md`,
//! parts 3 and 4). The floods are handed to the node behind its socket, because
//! a test cannot forge a source address in front of it.

use super::super::handshake_payload::{
    encode_routed_msg1_with, restart_proof_message, RestartProof,
};
use super::*;

const PSK: [u8; 32] = [0x4F; 32];

async fn node() -> Arc<MeshNode> {
    node_with(|config| config).await
}

async fn node_with(set: impl FnOnce(MeshNodeConfig) -> MeshNodeConfig) -> Arc<MeshNode> {
    let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), PSK).with_public_psk(true);
    let config = set(config);
    let node = MeshNode::new(EntityKeypair::generate(), config).await;
    let node = Arc::new(node.expect("node"));
    node.start();
    node
}

/// What an honest newcomer sends first.
fn msg1(to: &MeshNode) -> (bytes::Bytes, RoutingHeader) {
    msg1_signed_at(to, super::super::behavior::org::current_timestamp())
}

fn msg1_signed_at(to: &MeshNode, signed_at: u64) -> (bytes::Bytes, RoutingHeader) {
    let keys = EntityKeypair::generate();
    let id = keys.entity_id().node_id();
    let key = *to.public_key();
    let restart = RestartProof {
        entity: *keys.entity_id().as_bytes(),
        incarnation: 1,
        signed_at: Some(signed_at),
        signature: keys
            .sign(&restart_proof_message(&key, id, 1, Some(signed_at)))
            .to_bytes(),
    };
    let prologue = handshake_prologue(routing_id(id), routing_id(to.node_id));
    let mut noise = NoiseHandshake::initiator_with_prologue(&PSK, &key, &prologue).unwrap();
    let payload = encode_routed_msg1_with(id, None, Some(&restart));
    let msg1 = noise.write_message(&payload).unwrap();
    let inner = PacketBuilder::new(&[0u8; 32], 0).build_handshake(&msg1);
    let header = RoutingHeader::new(to.node_id, id as u32, DEFAULT_HANDSHAKE_TTL);
    (inner, header)
}

/// Loopback addresses, so that no answer leaves this machine.
fn forged(n: u32) -> PeerAddr {
    let [_, a, b, c] = (n % 0x00FF_FFFF + 2).to_be_bytes();
    PeerAddr::Udp((std::net::Ipv4Addr::new(127, a, b, c), 9).into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_newcomer_gets_in_during_a_flood_of_forged_addresses() {
    let target = node().await;
    let newcomer = node().await;
    let ctx = target.dispatch_ctx();
    let (packet, header) = msg1(&target);
    let stop = Arc::new(AtomicBool::new(false));
    let flood = std::thread::spawn({
        let (stop, runtime) = (stop.clone(), tokio::runtime::Handle::current());
        move || {
            let _runtime = runtime.enter();
            let (began, mut sent) = (std::time::Instant::now(), 0u32);
            while !stop.load(Ordering::Acquire) {
                if f64::from(sent) >= began.elapsed().as_secs_f64() * 10_000.0 {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                }
                let source = forged(sent);
                let parsed = ParsedPacket::parse(packet.clone(), source).unwrap();
                MeshNode::schedule_routed_handshake(parsed, header, source, &ctx);
                sent += 1;
            }
            sent
        }
    });
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let begun = std::time::Instant::now();
    let joined = newcomer
        .connect_via(target.local_addr(), target.public_key(), target.node_id())
        .await;
    let took = begun.elapsed();
    stop.store(true, Ordering::Release);
    let sent = flood.join().unwrap();
    joined.expect("the newcomer joins");
    assert!(
        took < Duration::from_secs(5),
        "within one attempt: {took:?}"
    );
    let dropped = target.routed_handshakes_paced();
    println!("{sent} forged, {dropped} dropped, joined in {took:?}");
    assert!(dropped > 1_000, "a flood: {dropped} of {sent}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_thousand_identities_at_one_address_leave_room_for_others() {
    let target = node().await;
    let ctx = target.dispatch_ctx();
    let enter = |source: PeerAddr| {
        let (packet, header) = msg1(&target);
        let parsed = ParsedPacket::parse(packet, source).unwrap();
        MeshNode::handle_routed_handshake(&parsed, &header, source, &ctx);
    };
    for _ in 0..1_000 {
        enter(forged(1));
    }
    assert_eq!(target.peers.len(), seats::SESSIONS_PER_SOURCE);
    enter(forged(2));
    assert_eq!(target.peers.len(), seats::SESSIONS_PER_SOURCE + 1);
}

/// Somebody kept a copy of the first message of a member, and the hub was
/// restarted, so it remembers no message at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_of_an_old_handshake_opens_nothing_after_a_restart() {
    let hub = node().await;
    let ctx = hub.dispatch_ctx();
    let now = super::super::behavior::org::current_timestamp();
    for (signed_at, sessions) in [(now - 400, 0), (now + 400, 0), (now - 100, 1)] {
        let (packet, header) = msg1_signed_at(&hub, signed_at);
        let parsed = ParsedPacket::parse(packet, forged(1)).unwrap();
        MeshNode::handle_routed_handshake(&parsed, &header, forged(1), &ctx);
        assert_eq!(
            hub.peers.len(),
            sessions,
            "signed at {signed_at}, now {now}"
        );
    }
}

/// The packets that seem to come from a hub are forged as easily as any, but
/// the ones that do not cannot take the place of those that do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flood_leaves_room_for_newcomers_behind_a_hub() {
    let (target, hub) = (node().await, node().await);
    target.trust_carrier(hub.node_id());
    hub.connect_via(target.local_addr(), target.public_key(), target.node_id())
        .await
        .expect("the hub's session");
    let ctx = target.dispatch_ctx();
    let send = |source: PeerAddr| {
        let (packet, header) = msg1(&target);
        let parsed = ParsedPacket::parse(packet, source).unwrap();
        MeshNode::schedule_routed_handshake(parsed, header, source, &ctx);
    };
    for n in 0..400 {
        send(forged(n + 10));
    }
    let dropped = target.routed_handshakes_paced();
    assert!(dropped > 100, "a flood: {dropped}");
    for _ in 0..10 {
        send(PeerAddr::Udp(hub.local_addr()));
    }
    assert_eq!(target.routed_handshakes_paced(), dropped);
}

/// A node that hears nothing from another for a while forgets who that proved to
/// be, and the session outlives it. Saying it again has to work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identity_can_be_proven_again_on_the_same_session() {
    let (caller, provider) = (node().await, node().await);
    caller
        .connect_via(
            provider.local_addr(),
            provider.public_key(),
            provider.node_id(),
        )
        .await
        .expect("a session");
    let (id, session) = (caller.node_id(), caller.peer_session_id(provider.node_id()));
    let known = || provider.peer_identity_sessions.contains_key(&id);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !known() {
        assert!(std::time::Instant::now() < deadline, "by the handshake");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    provider.peer_identity_sessions.remove(&id);
    let proof = caller.prove_identity_to(provider.node_id()).await;
    proof.expect("proven again");
    assert!(known());
    assert_eq!(caller.peer_session_id(provider.node_id()), session);
}

/// A session whose first message had a forged address stays for minutes. They get
/// half of the places, and the rest is for those who receive at their address.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forged_addresses_do_not_take_every_place() {
    const MOST: usize = 10;
    let target = node_with(|config| config.with_max_sessions(MOST)).await;
    let ctx = target.dispatch_ctx();
    for n in 0..4 * MOST as u32 {
        let (packet, header) = msg1(&target);
        let parsed = ParsedPacket::parse(packet, forged(n)).unwrap();
        MeshNode::schedule_routed_handshake(parsed, header, forged(n), &ctx);
        // Far slower than what the handshake budget would stop.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let taken = target.peers.len();
    assert!((MOST / 2..MOST).contains(&taken), "{taken} of {MOST}");
    let newcomer = node().await;
    newcomer
        .connect_via(target.local_addr(), target.public_key(), target.node_id())
        .await
        .expect("a newcomer gets in");
}
