//! T-0.5 — opt-in scheduled-stream routing.
//!
//! Pins that `StreamConfig.scheduled` controls whether a stream's
//! originating sends go through the router's `FairScheduler` (so bulk
//! transfers participate in per-stream weighted fairness) or take the
//! direct `socket.send_to` path (every existing caller's behavior).
//!
//! The scheduler's `total_queued()` is a cumulative enqueue counter, so
//! a scheduled send bumps it and a default send leaves it unchanged.
//!
//! Run: `cargo test --features net --test scheduled_stream`

#![cfg(feature = "net")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use net::adapter::net::{
    EntityKeypair, MeshNode, MeshNodeConfig, Reliability, SessionMembership, SocketBufferConfig,
    StreamConfig, MAX_EVENT_SIZE,
};

const TEST_BUFFER_SIZE: usize = 256 * 1024;
const PSK: [u8; 32] = [0x42u8; 32];

fn test_config() -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(3, Duration::from_secs(2));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: TEST_BUFFER_SIZE,
        recv_buffer_size: TEST_BUFFER_SIZE,
    };
    cfg
}

async fn build_node() -> Arc<MeshNode> {
    let cfg = test_config();
    let keypair = EntityKeypair::generate();
    Arc::new(MeshNode::new(keypair, cfg).await.expect("MeshNode::new"))
}

async fn handshake(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    let a_id = a.node_id();
    let b_id = b.node_id();
    let b_pub = *b.public_key();
    let b_addr = b.local_addr();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(b_addr, &b_pub, b_id).await.expect("connect");
    accept.await.expect("accept task").expect("accept");
    a.start();
    b.start();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduled_stream_routes_through_scheduler_default_does_not() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_a, &node_b).await;
    let b_id = node_b.node_id();

    let scheduler = node_a.router().scheduler();
    let payload = Bytes::from(vec![7u8; 1024]);

    // A default (unscheduled) stream: send goes straight to the socket,
    // the scheduler never sees it.
    let before_default = scheduler.total_queued();
    let direct = node_a
        .open_stream(b_id, 0x4000_0000_0000_0001, StreamConfig::new())
        .expect("open direct stream");
    node_a
        .send_on_stream(&direct, std::slice::from_ref(&payload))
        .await
        .expect("direct send");
    let after_default = scheduler.total_queued();
    assert_eq!(
        after_default, before_default,
        "a default stream's send must NOT touch the scheduler",
    );

    // A scheduled stream: the same send is enqueued on the scheduler,
    // so the cumulative enqueue counter advances.
    let before_sched = scheduler.total_queued();
    let scheduled = node_a
        .open_stream(
            b_id,
            0x4000_0000_0000_0002,
            StreamConfig::new()
                .with_scheduled(true)
                .with_fairness_weight(4),
        )
        .expect("open scheduled stream");
    node_a
        .send_on_stream(&scheduled, std::slice::from_ref(&payload))
        .await
        .expect("scheduled send");
    let after_sched = scheduler.total_queued();
    assert!(
        after_sched > before_sched,
        "a scheduled stream's send must route through the scheduler \
         (total_queued {before_sched} -> {after_sched})",
    );
}

/// Two nodes that reach each other only through a third. What one sends on a
/// stream arrives whole and in order, directly or from the scheduler.
///
/// RED against stream packets that go to the relay's address without naming the
/// peer: the relay dropped each of them, and only what was sent again arrived.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_crosses_a_relay_whether_scheduled_or_not() {
    const EVENTS: u64 = 1_000;
    let node = || async {
        let cfg = test_config().with_session_membership(SessionMembership::Anyone);
        let node = MeshNode::new(EntityKeypair::generate(), cfg).await;
        let node = Arc::new(node.expect("MeshNode::new"));
        node.start();
        node
    };
    let (a, r, b) = (node().await, node().await, node().await);
    for (from, to) in [(&a, &r), (&b, &r), (&a, &b)] {
        from.connect_via(r.local_addr(), to.public_key(), to.node_id())
            .await
            .expect("a session");
    }
    assert_eq!(a.peer_addr(b.node_id()), Some(r.local_addr()));

    for (id, scheduled) in [(0x20_0001, false), (0x20_0002, true)] {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        b.register_stream_inbound(
            id,
            Arc::new(move |event| {
                let _ = tx.send(event.payload);
            }),
        )
        .expect("nobody reads this stream");
        let config = StreamConfig::new()
            .with_reliability(Reliability::Reliable)
            .with_scheduled(scheduled);
        let stream = a.open_stream(b.node_id(), id, config).expect("a stream");
        let since = std::time::Instant::now();
        let sender = tokio::spawn({
            let a = a.clone();
            async move {
                for n in 0..EVENTS {
                    let mut event = vec![0; MAX_EVENT_SIZE];
                    event[..8].copy_from_slice(&n.to_le_bytes());
                    let sent = a.send_blocking(&stream, &[Bytes::from(event)]).await;
                    sent.expect("sent");
                }
            }
        });
        for n in 0..EVENTS {
            let event = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
            let event = event.unwrap_or_else(|_| panic!("scheduled {scheduled}: stuck at {n}"));
            let event = event.expect("the sink is there");
            assert_eq!(event.len(), MAX_EVENT_SIZE);
            assert_eq!(event[..8], n.to_le_bytes(), "scheduled {scheduled}");
        }
        sender.await.expect("the sender");
        let mb = EVENTS as f64 * MAX_EVENT_SIZE as f64 / 1e6;
        println!(
            "scheduled {scheduled}: {:.0} MB/s",
            mb / since.elapsed().as_secs_f64()
        );
    }
}
