// SPDX-License-Identifier: MIT OR Apache-2.0
//! Phase C3 of `BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md`: every producer
//! goes through `NetSession::admit_tx` (`RELIABLE_SEND_ADMISSION_DESIGN.md`
//! §3), and a reliable receiver acknowledges whatever its byte window.
//!
//! Real UDP sessions between real nodes. Loss is injected per sequence by the
//! stream deliver hook, after admission and before the socket, so the sender
//! believes the packet left and the receiver never sees it — wire loss as both
//! ends see it. Every witness ends with what the receiver delivered.
use super::*;
use crate::event::{Batch, InternalEvent};
use net_wire::reliability::ReliableStream;
use net_wire::stream::DEFAULT_STREAM_WINDOW_BYTES;
use parking_lot::Mutex as SyncMutex;

async fn node() -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(
            EntityKeypair::generate(),
            MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
                .with_heartbeat_interval(Duration::from_millis(200))
                .with_session_timeout(Duration::from_secs(10)),
        )
        .await
        .unwrap(),
    )
}

type Seen = Arc<SyncMutex<Vec<Bytes>>>;

/// A started, connected pair; `b` collects every event on `stream_id`.
async fn pair(stream_id: u64) -> (Arc<MeshNode>, Arc<MeshNode>, Seen) {
    let (a, b) = (node().await, node().await);
    let accept = {
        let (b, a_id) = (b.clone(), a.node_id());
        tokio::spawn(async move { b.accept(a_id).await.unwrap() })
    };
    a.connect(b.local_addr(), b.public_key(), b.node_id())
        .await
        .unwrap();
    accept.await.unwrap();
    a.start();
    b.start();
    let seen: Seen = Arc::new(SyncMutex::new(Vec::new()));
    let sink: StreamInboundSink = {
        let seen = seen.clone();
        Arc::new(move |event| seen.lock().push(event.payload))
    };
    b.register_stream_inbound(stream_id, sink)
        .expect("the stream sink");
    (a, b, seen)
}

/// Lose the first transmission of each listed sequence on `stream_id`.
fn lose_once(node: &MeshNode, stream_id: u64, seqs: &[u64]) {
    let pending = Arc::new(SyncMutex::new(seqs.to_vec()));
    node.set_stream_deliver_hook_for_test(Some(Arc::new(move |stream, seq, _| {
        let lose = stream == stream_id && {
            let mut pending = pending.lock();
            let hit = pending.iter().position(|s| *s == seq);
            hit.map(|i| pending.remove(i)).is_some()
        };
        Box::pin(async move {
            if lose {
                StreamDeliverVerdict::Lose
            } else {
                StreamDeliverVerdict::Deliver
            }
        })
    })));
}

/// Wait for exactly `want`, in order, with nothing else delivered: a
/// reliable stream owes in-order delivery, once.
async fn expect_delivered(seen: &Seen, want: &[&[u8]], what: &str) {
    for _ in 0..500 {
        if seen.lock().len() >= want.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Long enough for a duplicate or a straggler to show.
    tokio::time::sleep(Duration::from_millis(100)).await;
    {
        let got = seen.lock();
        if got.len() == want.len() && got.iter().zip(want).all(|(g, w)| g.as_ref() == *w) {
            return;
        }
    }
    panic!(
        "{what}: delivered {:?}",
        seen.lock()
            .iter()
            .map(|b| String::from_utf8_lossy(&b[..b.len().min(24)]).into_owned())
            .collect::<Vec<_>>()
    );
}

async fn publish(a: &MeshNode, b_id: u64, stream_id: u64, reliable: bool, body: &[u8]) {
    a.publish_to_peer(
        b_id,
        0xC3,
        stream_id,
        reliable,
        &[Bytes::copy_from_slice(body)],
    )
    .await
    .expect("publish");
}

/// WIRE-03 — a reliable publish after a lost fire-and-forget prefix states
/// the mode boundary, so the receiver concedes the prefix and delivers it.
/// Pre-fix a publish never stated one: the receiver promoted at its own
/// frontier and held the reliable packet behind a hole nothing could fill.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire03_a_reliable_publish_states_the_boundary_after_a_lost_prefix() {
    const STREAM: u64 = 0xC301;
    let (a, b, seen) = pair(STREAM).await;
    lose_once(&a, STREAM, &[0]);
    publish(&a, b.node_id(), STREAM, false, b"lost-prefix").await;
    publish(&a, b.node_id(), STREAM, true, b"reliable").await;
    expect_delivered(&seen, &[b"reliable"], "the first reliable publish").await;
}

/// WIRE-04 — a fire-and-forget publish on a stream already reliable is sent
/// reliable. Pre-fix it took its mode from its argument: an unrebuildable
/// packet inside the reliable region, and the next reliable publish waited
/// behind it forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire04_a_fire_and_forget_publish_cannot_weaken_a_reliable_stream() {
    const STREAM: u64 = 0xC302;
    let (a, b, seen) = pair(STREAM).await;
    lose_once(&a, STREAM, &[1]);
    publish(&a, b.node_id(), STREAM, true, b"first").await;
    publish(&a, b.node_id(), STREAM, false, b"middle").await;
    publish(&a, b.node_id(), STREAM, true, b"third").await;
    expect_delivered(
        &seen,
        &[b"first", b"middle", b"third"],
        "the middle publish is rebuilt; the third is not held behind a hole",
    )
    .await;
}

/// WIRE-02 — a reliable batch through `send_to_peer_node` registers its
/// packets for retransmit: one lost datagram is rebuilt and delivered.
/// Pre-fix the packets were flagged RELIABLE with no descriptor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire02_a_lost_packet_of_a_reliable_batch_is_retransmitted() {
    const SHARD: u16 = 0x0C3;
    let (a, b, seen) = pair(u64::from(SHARD)).await;
    a.peers
        .get(&b.node_id())
        .unwrap()
        .session
        .open_stream_with(u64::from(SHARD), true, 1);
    lose_once(&a, u64::from(SHARD), &[1]);
    // Three events too big to share a packet: three packets.
    let bodies: Vec<Vec<u8>> = (0..3u8)
        .map(|i| {
            let mut body = format!("batch-{i}-").into_bytes();
            body.resize(5000, b'.');
            body
        })
        .collect();
    let events = bodies
        .iter()
        .map(|body| InternalEvent::new(Bytes::from(body.clone()), 0, SHARD))
        .collect();
    a.send_to_peer_node(b.node_id(), &Batch::new(SHARD, events, 0))
        .await
        .expect("send_to_peer_node");
    let want: Vec<&[u8]> = bodies.iter().map(|b| b.as_slice()).collect();
    expect_delivered(&seen, &want, "every packet of the batch").await;
}

/// WIRE-01 — with the byte window disabled on both ends, a reliable stream
/// is still acknowledged. Pre-fix the receiver sent no window frame — the
/// frame that carries the cumulative ack — so every packet was retransmitted
/// until its retries ran out and the sender gave up on a stream that lost
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire01_a_zero_window_reliable_stream_is_still_acknowledged() {
    const STREAM: u64 = 0xC304;
    let (a, b, seen) = pair(STREAM).await;
    let config = || {
        let mut config = StreamConfig::new().with_window_bytes(0);
        config.reliability = super::super::stream::Reliability::Reliable;
        config
    };
    b.open_stream(a.node_id(), STREAM, config())
        .expect("b open");
    let stream = a
        .open_stream(b.node_id(), STREAM, config())
        .expect("a open");
    a.send_on_stream(&stream, &[Bytes::from_static(b"acked")])
        .await
        .expect("send");
    expect_delivered(&seen, &[b"acked"], "the packet").await;
    let session = a.peers.get(&b.node_id()).unwrap().session.clone();
    let mut acked = None;
    for _ in 0..100 {
        acked = session
            .try_stream(STREAM)
            .unwrap()
            .with_reliability(|r| r.ack_frontier());
        if acked.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(acked, Some(1), "the receiver acknowledged sequence 0");
    assert_eq!(
        session
            .try_stream(STREAM)
            .unwrap()
            .with_reliability(|r| (r.has_pending(), r.abandoned_seq())),
        (false, None),
        "nothing is outstanding and nothing was given up on"
    );
}

/// RPC-06 (the publish overlap) — reliable publishes with no feedback fill
/// the retransmit window and are then REFUSED. Pre-fix the window evicted
/// the oldest unacknowledged descriptor to make room: that packet, if lost,
/// could never be rebuilt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc06_reliable_publishes_are_refused_not_evicted() {
    const STREAM: u64 = 0xC305;
    let (a, b, _seen) = pair(STREAM).await;
    // Every packet lost: no acknowledgement ever frees a slot.
    a.set_stream_deliver_hook_for_test(Some(Arc::new(move |stream, _, _| {
        Box::pin(async move {
            if stream == STREAM {
                StreamDeliverVerdict::Lose
            } else {
                StreamDeliverVerdict::Deliver
            }
        })
    })));
    let session = a.peers.get(&b.node_id()).unwrap().session.clone();
    let mut published = 0usize;
    let refusal = loop {
        match a
            .publish_to_peer(b.node_id(), 0xC3, STREAM, true, &[Bytes::from_static(b"x")])
            .await
        {
            Ok(()) => published += 1,
            Err(e) => break e,
        }
        assert!(published < 10_000, "never refused");
    };
    assert!(
        is_publish_backpressure(&refusal),
        "a full window refuses as backpressure: {refusal:?}"
    );
    let capacity = ReliableStream::max_pending_for_window(DEFAULT_STREAM_WINDOW_BYTES);
    assert_eq!(published, capacity, "every slot was filled first");
    assert_eq!(
        session
            .try_stream(STREAM)
            .unwrap()
            .with_reliability(|r| r.retransmit_headroom()),
        Some(0),
        "and every one of them is still owned"
    );
}
