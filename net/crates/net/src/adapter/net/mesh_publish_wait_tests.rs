// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a channel publish does about a subscriber whose send window is full.
//! Real UDP sessions between real nodes; a window is filled by taking its
//! credit, not by a mocked refusal.
use super::*;
use crate::adapter::net::Reliability;

/// Of the size a packet takes.
const FULL_PACKET: usize = 7_900;

async fn node() -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(
            EntityKeypair::generate(),
            MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32]),
        )
        .await
        .unwrap(),
    )
}

/// A publisher, and `subscribers` nodes subscribed to the channel `name`.
async fn subscribed(name: &str, subscribers: usize) -> (Arc<MeshNode>, Vec<Arc<MeshNode>>) {
    let publisher = node().await;
    let channel = ChannelName::new(name).unwrap();
    let mut nodes = Vec::new();
    for _ in 0..subscribers {
        let subscriber = node().await;
        let accept = {
            let (publisher, id) = (publisher.clone(), subscriber.node_id());
            tokio::spawn(async move { publisher.accept(id).await.unwrap() })
        };
        subscriber
            .connect(
                publisher.local_addr(),
                publisher.public_key(),
                publisher.node_id(),
            )
            .await
            .unwrap();
        accept.await.unwrap();
        nodes.push(subscriber);
    }
    publisher.start();
    for subscriber in &nodes {
        subscriber.start();
        subscriber
            .subscribe_channel(publisher.node_id(), channel.clone())
            .await
            .unwrap();
    }
    (publisher, nodes)
}

fn reliable(node: &MeshNode, name: &str) -> PublishConfigOn {
    let config = PublishConfig::new()
        .with_reliability(Reliability::Reliable)
        .with_on_failure(OnFailure::Collect);
    PublishConfigOn {
        channel: ChannelName::new(name).unwrap(),
        config,
        stream: MeshNode::publish_stream_id(&ChannelId::new(ChannelName::new(name).unwrap())),
        publisher: node.node_id(),
    }
}

/// A channel, how to publish to it, and the stream that takes.
#[derive(Clone)]
struct PublishConfigOn {
    channel: ChannelName,
    config: PublishConfig,
    stream: u64,
    publisher: u64,
}

impl PublishConfigOn {
    async fn publish(&self, node: &MeshNode, body: &[u8]) -> PublishReport {
        assert_eq!(node.node_id(), self.publisher);
        let publisher = node.channel_publisher(self.channel.clone(), self.config.clone());
        node.publish(&publisher, Bytes::copy_from_slice(body))
            .await
            .unwrap()
    }

    /// Take the window to `peer`, once nothing is in flight, as if something
    /// were. The peer will not report it: only [`Self::open`] gives it back.
    async fn fill(&self, node: &MeshNode, peer: &MeshNode) -> u32 {
        let session = node.peers.get(&peer.node_id()).unwrap().session.clone();
        for _ in 0..500 {
            let window = session.try_stream(self.stream).unwrap().tx_window();
            if session
                .try_stream(self.stream)
                .unwrap()
                .try_acquire_tx_credit(window)
            {
                return window;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the window never emptied");
    }

    fn open(&self, node: &MeshNode, peer: &MeshNode, credit: u32) {
        let session = node.peers.get(&peer.node_id()).unwrap().session.clone();
        session
            .try_stream(self.stream)
            .unwrap()
            .refund_tx_credit(credit);
    }
}

/// Publishing more at once than a window holds waits for the window. Most of
/// it used to be reported as failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reliable_publish_waits_for_the_window() {
    let (publisher, _subscribers) = subscribed("wait/all", 2).await;
    let on = reliable(&publisher, "wait/all");
    let body = vec![7u8; FULL_PACKET];
    let all = (0..64).map(|_| on.publish(&publisher, &body));
    let reports = futures::future::join_all(all).await;
    let failed: usize = reports.iter().map(|r| r.errors.len()).sum();
    assert_eq!(failed, 0, "of {} sends", 2 * reports.len());
    assert!(reports.iter().all(|r| r.delivered == 2));
}

/// A subscriber that takes nothing costs the publisher one wait, not one per
/// publish, and holds up nobody else's copy. Once it takes something, it is
/// waited for again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_subscriber_is_waited_for_once() {
    const WAIT: Duration = Duration::from_millis(400);
    let (publisher, nodes) = subscribed("wait/stalled", 3).await;
    let mut on = reliable(&publisher, "wait/stalled");
    // One send at a time: a wait must not count as one.
    on.config = on.config.with_max_wait(WAIT).with_max_inflight(1);
    assert!(on
        .publish(&publisher, b"opens the streams")
        .await
        .all_delivered());
    let stalled = &nodes[0];
    let credit = on.fill(&publisher, stalled).await;

    let sent_to = |node: &MeshNode| {
        let stats = publisher.stream_stats(node.node_id(), on.stream);
        stats.unwrap().tx_seq
    };
    let before = sent_to(&nodes[2]);
    let started = Instant::now();
    let waiting = {
        let (on, publisher) = (on.clone(), publisher.clone());
        tokio::spawn(async move { on.publish(&publisher, b"first").await })
    };
    tokio::time::sleep(WAIT / 2).await;
    assert!(!waiting.is_finished());
    assert!(sent_to(&nodes[2]) > before, "the others have theirs");
    let report = waiting.await.unwrap();
    assert!(started.elapsed() >= WAIT);
    assert_eq!((report.attempted, report.delivered), (3, 2));
    assert_eq!(report.errors[0].0, stalled.node_id());

    let started = Instant::now();
    for _ in 0..10 {
        assert_eq!(on.publish(&publisher, b"next").await.delivered, 2);
    }
    assert!(started.elapsed() < WAIT, "waited again for nothing");

    on.open(&publisher, stalled, credit);
    assert!(on.publish(&publisher, b"back").await.all_delivered());
    let stream_stalled = || {
        let session = publisher
            .peers
            .get(&stalled.node_id())
            .unwrap()
            .session
            .clone();
        let stalled = session.try_stream(on.stream).unwrap().tx_stalled();
        stalled
    };
    for _ in 0..200 {
        if !stream_stalled() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the subscriber took a packet and still counts as stalled");
}

/// A subscriber that leaves while a publish waits for it does not get it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_that_left_meanwhile_gets_nothing() {
    let (publisher, nodes) = subscribed("wait/left", 1).await;
    let on = reliable(&publisher, "wait/left");
    assert!(on
        .publish(&publisher, b"opens the stream")
        .await
        .all_delivered());
    let credit = on.fill(&publisher, &nodes[0]).await;
    let waiting = {
        let (on, publisher) = (on.clone(), publisher.clone());
        tokio::spawn(async move { on.publish(&publisher, b"late").await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    nodes[0]
        .unsubscribe_channel(publisher.node_id(), on.channel.clone())
        .await
        .unwrap();
    let report = tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("no reason to wait on")
        .unwrap();
    assert_eq!(report.delivered, 0);
    let message = report.errors[0].1.to_string();
    assert!(message.contains("left the channel"), "{message}");
    on.open(&publisher, &nodes[0], credit);
}

/// Fire-and-forget does not wait, and neither does a reliable publish that
/// asks not to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_publish_that_wants_to_waits() {
    let (publisher, nodes) = subscribed("wait/none", 1).await;
    let mut on = reliable(&publisher, "wait/none");
    assert!(on
        .publish(&publisher, b"opens the stream")
        .await
        .all_delivered());
    on.fill(&publisher, &nodes[0]).await;
    let never = on.config.clone().with_max_wait(Duration::ZERO);
    let lossy = on
        .config
        .clone()
        .with_reliability(Reliability::FireAndForget);
    for config in [never, lossy.clone()] {
        on.config = config;
        let started = Instant::now();
        assert_eq!(on.publish(&publisher, b"x").await.delivered, 0);
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    on.config = lossy.with_max_wait(Duration::from_millis(300));
    let started = Instant::now();
    assert_eq!(on.publish(&publisher, b"x").await.delivered, 0);
    assert!(started.elapsed() >= Duration::from_millis(300));
}

/// Audit issue 89: a large fan-out is sent from more than one thread, and a
/// send a worker made is waited for like any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_fan_out_uses_more_than_one_thread() {
    const SUBSCRIBERS: usize = 2 * MeshNode::PUBLISH_SHARE;
    let (publisher, nodes) = subscribed("wait/wide", SUBSCRIBERS).await;
    let mut on = reliable(&publisher, "wait/wide");
    on.config = on.config.with_max_wait(Duration::from_secs(5));

    // Hold the first send until a second thread makes one.
    let threads = Arc::new((
        parking_lot::Mutex::new(std::collections::HashSet::new()),
        parking_lot::Condvar::new(),
    ));
    let (seen, stream) = (threads.clone(), on.stream);
    publisher.set_stream_deliver_hook_for_test(Some(Arc::new(move |on_stream, _, _| {
        if on_stream == stream {
            let mut ids = seen.0.lock();
            let first = ids.is_empty();
            ids.insert(std::thread::current().id());
            seen.1.notify_all();
            if first {
                let wait = Duration::from_secs(5);
                seen.1.wait_while_for(&mut ids, |ids| ids.len() < 2, wait);
            }
        }
        Box::pin(async { StreamDeliverVerdict::Deliver })
    })));
    let report = on.publish(&publisher, b"to all").await;
    assert_eq!(
        (report.attempted, report.delivered),
        (SUBSCRIBERS, SUBSCRIBERS)
    );
    assert!(threads.0.lock().len() >= 2, "one thread sent it all");
    publisher.set_stream_deliver_hook_for_test(None);

    let mut taken = Vec::new();
    for node in &nodes {
        taken.push(on.fill(&publisher, node).await);
    }
    let publish = tokio::spawn({
        let (on, publisher) = (on.clone(), publisher.clone());
        async move { on.publish(&publisher, b"once there is room").await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!publish.is_finished());
    for (node, credit) in nodes.iter().zip(taken) {
        on.open(&publisher, node, credit);
    }
    let report = publish.await.unwrap();
    assert_eq!(report.delivered, SUBSCRIBERS, "{:?}", report.errors);
}
