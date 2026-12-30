//! An open mesh under a flood (`docs/internal/plans/OPEN_MESH_ADMISSION_DESIGN.md`,
//! parts 3 and 4). The floods are handed to the node behind its socket, because
//! a test cannot forge a source address in front of it.

use super::super::handshake_payload::{
    encode_routed_msg1_with, restart_proof_message, RestartProof,
};
use super::*;

const PSK: [u8; 32] = [0x4F; 32];

async fn node() -> Arc<MeshNode> {
    let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), PSK).with_public_psk(true);
    let node = MeshNode::new(EntityKeypair::generate(), config).await;
    let node = Arc::new(node.expect("node"));
    node.start();
    node
}

/// What an honest newcomer sends first.
fn msg1(to: &MeshNode) -> (bytes::Bytes, RoutingHeader) {
    let keys = EntityKeypair::generate();
    let id = keys.entity_id().node_id();
    let key = *to.public_key();
    let restart = RestartProof {
        entity: *keys.entity_id().as_bytes(),
        incarnation: 1,
        signature: keys.sign(&restart_proof_message(&key, id, 1)).to_bytes(),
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
