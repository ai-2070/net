//! A node that keeps its datagrams small cuts the events that do not fit one,
//! for peers that say they put them together again.
//!
//! Everything goes through a wire that notes the largest datagram and loses
//! some of them.

#![cfg(all(feature = "net", feature = "cortex"))]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use net::adapter::net::behavior::capability::{CapabilityFilter, CapabilitySet};
use net::adapter::net::cortex::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
};
use net::adapter::net::mesh_rpc::CallOptions;
use net::adapter::net::{
    ChannelName, ChannelPublisher, EntityKeypair, MeshNode, MeshNodeConfig, OnFailure,
    PublishConfig, Reliability, StreamConfig, StreamError, StreamInbox,
    EVENT_PIECES_CAPABILITY_TAG,
};
use tokio::net::UdpSocket;

const MOST: usize = 1_232;
const STREAM: u64 = 0x4000_0000_0000_0001;
/// Around what one datagram and one piece take, and the largest event.
const SIZES: [usize; 10] = [
    1, 900, 1_125, 1_126, 1_143, 1_144, 1_145, 3_000, 8_000, 8_104,
];

#[derive(Default)]
struct Wire {
    largest: AtomicUsize,
    /// Lose every n-th datagram of more than 1,000 bytes. 0: none.
    lose_every: AtomicUsize,
    large: AtomicUsize,
}

impl Wire {
    /// Two nodes that reach each other through this wire: the address at which
    /// the first finds the second, and the other way round.
    async fn between(self: &Arc<Self>, a: SocketAddr, b: SocketAddr) -> (SocketAddr, SocketAddr) {
        let bind = async || Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let (faces_a, faces_b) = (bind().await, bind().await);
        let addrs = (faces_a.local_addr().unwrap(), faces_b.local_addr().unwrap());
        for (from, to, dest) in [(faces_a.clone(), faces_b.clone(), b), (faces_b, faces_a, a)] {
            let wire = self.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65_536];
                loop {
                    let Ok((n, _)) = from.recv_from(&mut buf).await else {
                        continue;
                    };
                    wire.largest.fetch_max(n, Ordering::SeqCst);
                    let every = wire.lose_every.load(Ordering::SeqCst);
                    if n > 1_000 && every > 0 {
                        let count = wire.large.fetch_add(1, Ordering::SeqCst);
                        if count % every == every - 1 {
                            continue;
                        }
                    }
                    let _ = to.send_to(&buf[..n], dest).await;
                }
            });
        }
        addrs
    }
}

async fn node() -> Arc<MeshNode> {
    let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_max_datagram_bytes(MOST)
        .with_find_datagram_size(false);
    let node = MeshNode::new(EntityKeypair::generate(), config).await;
    Arc::new(node.expect("node"))
}

async fn connected(wire: &Arc<Wire>) -> (Arc<MeshNode>, Arc<MeshNode>) {
    let (a, b) = (node().await, node().await);
    let (b_seen_by_a, _) = wire.between(a.local_addr(), b.local_addr()).await;
    let (accepting, a_id) = (b.clone(), a.node_id());
    let accept = tokio::spawn(async move { accepting.accept(a_id).await });
    a.connect(b_seen_by_a, b.public_key(), b.node_id())
        .await
        .expect("connect");
    accept.await.unwrap().expect("accept");
    a.start();
    b.start();
    (a, b)
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Every node says what it can do, and each of `pairs` has heard it.
async fn announced(pairs: &[(&Arc<MeshNode>, &Arc<MeshNode>)]) {
    for node in pairs.iter().flat_map(|(one, other)| [one, other]) {
        let caps = CapabilitySet::new();
        node.announce_capabilities(caps).await.expect("announce");
    }
    let filter = CapabilityFilter::new().require_tag(EVENT_PIECES_CAPABILITY_TAG);
    for (one, other) in pairs {
        for (hears, says) in [(one, other), (other, one)] {
            until("heard", || {
                hears
                    .find_nodes_by_filter(&filter)
                    .contains(&says.node_id())
            })
            .await;
        }
    }
}

/// Two nodes that know that the other puts events together, on a wire that has
/// seen no datagram yet.
async fn pair(wire: &Arc<Wire>) -> (Arc<MeshNode>, Arc<MeshNode>) {
    let (a, b) = connected(wire).await;
    announced(&[(&a, &b)]).await;
    wire.largest.store(0, Ordering::SeqCst);
    (a, b)
}

/// An event that is not like any other.
fn event(n: usize, size: usize) -> Bytes {
    (0..size).map(|i| (n * 31 + i % 251) as u8).collect()
}

fn events(count: usize) -> Vec<Bytes> {
    (0..count)
        .map(|n| event(n, SIZES[n % SIZES.len()]))
        .collect()
}

async fn send(from: &Arc<MeshNode>, to: u64, how: Reliability, events: &[Bytes]) {
    let config = StreamConfig::new().with_reliability(how);
    let stream = from.open_stream(to, STREAM, config).expect("open");
    for some in events.chunks(7) {
        from.send_with_retry(&stream, some, 500)
            .await
            .expect("send");
    }
}

async fn receive(inbox: &StreamInbox, count: usize) -> Vec<Bytes> {
    let mut got = Vec::new();
    until("all arrive", || {
        while let Some(event) = inbox.try_recv() {
            got.push(event.payload);
        }
        got.len() >= count
    })
    .await;
    got
}

fn no_larger_than_allowed(wire: &Wire) {
    let largest = wire.largest.load(Ordering::SeqCst);
    assert!(largest > 1_000, "nothing was measured: {largest}");
    assert!(largest <= MOST, "a datagram of {largest} bytes");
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

async fn echo(from: &Arc<MeshNode>, to: u64, size: usize) {
    let body = event(size, size);
    let opts = CallOptions {
        deadline: Some(Instant::now() + Duration::from_secs(20)),
        ..Default::default()
    };
    let reply = from.call(to, "echo", body.clone(), opts).await;
    let reply = reply.unwrap_or_else(|e| panic!("{size} bytes: {e}"));
    assert_eq!(reply.body, body, "{size} bytes");
}

/// In order and once each, though every 7th datagram is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reliable_stream_delivers_cut_events_in_order_under_loss() {
    let wire = Arc::new(Wire::default());
    let (a, b) = pair(&wire).await;
    let inbox = b.open_stream_inbox(STREAM, 4_096).expect("inbox");
    wire.lose_every.store(7, Ordering::SeqCst);
    let events = events(200);
    send(&a, b.node_id(), Reliability::Reliable, &events).await;
    let got = receive(&inbox, events.len()).await;
    assert!(got == events, "{} of {}", got.len(), events.len());
    no_larger_than_allowed(&wire);
}

/// A window that holds an event whole and not in pieces, set by the first handle
/// on the stream, counts for the second one too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_too_small_for_pieces_gets_the_event_whole() {
    let wire = Arc::new(Wire::default());
    let (a, b) = pair(&wire).await;
    let inbox = b.open_stream_inbox(STREAM, 4_096).expect("inbox");
    let reliable = StreamConfig::new().with_reliability(Reliability::Reliable);
    let small = reliable.with_window_bytes(8_300);
    let _first = a.open_stream(b.node_id(), STREAM, small).expect("open");
    let second = a.open_stream(b.node_id(), STREAM, reliable).expect("open");
    let sent = [event(1, 8_104)];
    a.send_with_retry(&second, &sent, 20).await.expect("sent");
    assert_eq!(receive(&inbox, 1).await, sent);
    assert!(wire.largest.load(Ordering::SeqCst) > 8_104);
}

/// Without repair an event that lost a piece is missing. The others are whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lossy_stream_delivers_whole_events_or_none() {
    let wire = Arc::new(Wire::default());
    let (a, b) = pair(&wire).await;
    let inbox = b.open_stream_inbox(STREAM, 4_096).expect("inbox");
    let events = events(100);
    // One at a time, so that no socket buffer overflows.
    for (n, one) in events.iter().enumerate() {
        send(
            &a,
            b.node_id(),
            Reliability::FireAndForget,
            std::slice::from_ref(one),
        )
        .await;
        let got = receive(&inbox, 1).await;
        assert!(got == [one.clone()], "event {n}");
    }
    no_larger_than_allowed(&wire);

    wire.lose_every.store(11, Ordering::SeqCst);
    send(&a, b.node_id(), Reliability::FireAndForget, &events).await;
    wire.lose_every.store(0, Ordering::SeqCst);
    let last = Bytes::from_static(b"the last");
    tokio::time::sleep(Duration::from_millis(200)).await;
    send(
        &a,
        b.node_id(),
        Reliability::FireAndForget,
        std::slice::from_ref(&last),
    )
    .await;
    let mut got = Vec::new();
    while got.last() != Some(&last) {
        got.extend(receive(&inbox, 1).await);
    }
    assert!(got.len() > 10, "only {} arrived", got.len());
    assert!(got.len() <= events.len(), "nothing was lost");
    got.pop();
    let mut sent = events.iter();
    assert!(got.iter().all(|one| sent.any(|event| event == one)));
}

/// What is lost must not hold the window of a stream without repair. It did for
/// 2 to 4 s, and a sender that lost a window's worth stood still that long.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lossy_stream_goes_on_however_much_it_loses() {
    let wire = Arc::new(Wire::default());
    let (a, b) = pair(&wire).await;
    let _inbox = b.open_stream_inbox(STREAM, 4_096).expect("inbox");
    wire.lose_every.store(4, Ordering::SeqCst);
    let config = StreamConfig::new().with_reliability(Reliability::FireAndForget);
    let stream = a.open_stream(b.node_id(), STREAM, config).expect("open");
    let mut longest = Duration::ZERO;
    // A quarter of it is four windows.
    for n in 0..1_000 {
        let began = Instant::now();
        while let Err(error) = a.send_on_stream(&stream, &[event(n, 1_100)]).await {
            assert!(matches!(error, StreamError::Backpressure), "{error}");
            assert!(began.elapsed() < Duration::from_secs(10), "{n}: shut");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        longest = longest.max(began.elapsed());
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
    assert!(longest < Duration::from_secs(1), "it waited {longest:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_of_any_size_go_in_small_datagrams_under_loss() {
    let wire = Arc::new(Wire::default());
    let (a, b) = pair(&wire).await;
    let _serve = b.serve_rpc("echo", Arc::new(Echo)).unwrap();
    wire.lose_every.store(10, Ordering::SeqCst);
    for size in SIZES.into_iter().chain([20_000, 300_000]) {
        echo(&a, b.node_id(), size).await;
    }
    no_larger_than_allowed(&wire);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publication_is_cut_for_its_subscriber() {
    let wire = Arc::new(Wire::default());
    let (a, b) = pair(&wire).await;
    let channel = ChannelName::new("pieces/test").unwrap();
    b.subscribe_channel(a.node_id(), channel.clone())
        .await
        .expect("subscribe");
    let config = PublishConfig {
        reliability: Reliability::Reliable,
        on_failure: OnFailure::BestEffort,
        ..Default::default()
    };
    let publisher = ChannelPublisher::new(channel, config);
    wire.lose_every.store(5, Ordering::SeqCst);
    let events = events(30);
    for event in &events {
        let report = a.publish(&publisher, event.clone()).await.expect("publish");
        assert_eq!(report.delivered, 1);
    }
    use net::adapter::Adapter;
    let mut got = Vec::new();
    let end = Instant::now() + Duration::from_secs(20);
    while got.len() < events.len() {
        assert!(Instant::now() < end, "{} of {}", got.len(), events.len());
        for shard in 0..64 {
            let Ok(polled) = b.poll_shard(shard, None, 1_000).await else {
                break;
            };
            got.extend(polled.events.into_iter().map(|e| e.raw));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(got == events);
    no_larger_than_allowed(&wire);
}

/// What nodes tell each other about themselves is cut like anything else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_announcement_goes_in_small_datagrams() {
    let wire = Arc::new(Wire::default());
    let (a, b) = pair(&wire).await;
    let caps = (0..400).fold(CapabilitySet::new(), |caps, n| {
        caps.add_tag(format!("hardware.sensor.of-the-front-axle.{n}"))
    });
    a.announce_capabilities(caps).await.expect("announce");
    let last = CapabilityFilter::new().require_tag("hardware.sensor.of-the-front-axle.399");
    until("announced", || {
        b.find_nodes_by_filter(&last).contains(&a.node_id())
    })
    .await;
    no_larger_than_allowed(&wire);
}

/// A peer that has not said that it puts events together gets them whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_does_not_know_pieces_gets_whole_events() {
    let wire = Arc::new(Wire::default());
    let (a, b) = connected(&wire).await;
    let inbox = b.open_stream_inbox(STREAM, 4_096).expect("inbox");
    let events = events(40);
    send(&a, b.node_id(), Reliability::Reliable, &events).await;
    assert!(receive(&inbox, events.len()).await == events);
    let _serve = b.serve_rpc("echo", Arc::new(Echo)).unwrap();
    echo(&a, b.node_id(), 100_000).await;
    assert!(wire.largest.load(Ordering::SeqCst) > 8_000);
}

/// The relay's header has room in the datagram, and the relay sees nothing of
/// what it passes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pieces_cross_a_relay() {
    let (wire, other) = (Arc::new(Wire::default()), Arc::new(Wire::default()));
    let (relay, b) = connected(&other).await;
    let x = node().await;
    let (relay_seen_by_x, _) = wire.between(x.local_addr(), relay.local_addr()).await;
    x.start();
    x.connect_via(relay_seen_by_x, relay.public_key(), relay.node_id())
        .await
        .expect("x reaches the relay");
    let _serve = b.serve_rpc("echo", Arc::new(Echo)).unwrap();
    x.connect_via(relay_seen_by_x, b.public_key(), b.node_id())
        .await
        .expect("x reaches b through the relay");
    announced(&[(&x, &b), (&x, &relay), (&b, &relay)]).await;
    for wire in [&wire, &other] {
        wire.largest.store(0, Ordering::SeqCst);
        wire.lose_every.store(12, Ordering::SeqCst);
    }
    for size in SIZES.into_iter().chain([100_000]) {
        echo(&x, b.node_id(), size).await;
    }
    no_larger_than_allowed(&wire);
    no_larger_than_allowed(&other);
}
