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
    assert_eq!(
        session
            .try_stream(STREAM)
            .unwrap()
            .with_reliability(|r| r.retransmit_headroom()),
        Some(capacity - published),
        "every one of them is still owned"
    );
}

/// The stream handle `a` sends `stream_id` on.
fn reliable_stream(a: &MeshNode, b: &MeshNode, stream_id: u64, window: u32) -> Stream {
    a.open_stream(
        b.node_id(),
        stream_id,
        StreamConfig::new()
            .with_reliability(super::super::stream::Reliability::Reliable)
            .with_window_bytes(window),
    )
    .expect("open_stream")
}

/// What the docs of [`MeshNode::open_stream`] say to do to change a stream's
/// config: close it and open it again. The receiver still has it as reliable,
/// and asks for every packet; one that was sent fire-and-forget nobody kept.
/// It used to wait for that one for good, with all that followed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loss_does_not_stop_a_stream_reopened_as_fire_and_forget() {
    const STREAM: u64 = 0xC3B0;
    let (a, b, seen) = pair(STREAM).await;
    let send = async |stream: &Stream, body: &'static [u8]| {
        a.send_on_stream(stream, &[Bytes::from_static(body)])
            .await
            .expect("send");
    };
    let stream = reliable_stream(&a, &b, STREAM, DEFAULT_STREAM_WINDOW_BYTES);
    send(&stream, b"reliable").await;
    let session = a.peers.get(&b.node_id()).unwrap().session.clone();
    while session
        .try_stream(STREAM)
        .is_some_and(|s| s.with_reliability(|r| r.has_outstanding()))
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    a.close_stream(b.node_id(), STREAM);
    let stream = a
        .open_stream(b.node_id(), STREAM, StreamConfig::new())
        .expect("open again");
    lose_once(&a, STREAM, &[2]);
    for body in [b"one", b"two", b"six"] {
        send(&stream, body).await;
    }
    expect_delivered(
        &seen,
        &[b"reliable", b"one", b"six"],
        "all but the lost one",
    )
    .await;
    // And with the stream closed there is still an answer.
    lose_once(&a, STREAM, &[4]);
    for body in [b"4th", b"5th"] {
        send(&stream, body).await;
    }
    a.close_stream(b.node_id(), STREAM);
    let want: [&[u8]; 4] = [b"reliable", b"one", b"six", b"5th"];
    expect_delivered(&seen, &want, "what followed the last loss").await;
}

/// A receive half that failed waits for a reset. A sender that is
/// fire-and-forget has nothing to reset, so its next packet opens the half
/// again. A reliable sender's packets are refused until it gives up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_receive_half_goes_on_with_a_sender_that_keeps_nothing() {
    const STREAM: u64 = 0xC3B1;
    let (a, b, seen) = pair(STREAM).await;
    let at_b = b.peers.get(&a.node_id()).unwrap().session.clone();
    publish(&a, b.node_id(), STREAM, false, b"before").await;
    expect_delivered(&seen, &[b"before"], "an open stream").await;
    at_b.latch_recv_failed(STREAM);
    publish(&a, b.node_id(), STREAM, false, b"after").await;
    let want: [&[u8]; 2] = [b"before", b"after"];
    expect_delivered(&seen, &want, "what is new").await;
    at_b.latch_recv_failed(STREAM);
    publish(&a, b.node_id(), STREAM, true, b"reliable").await;
    expect_delivered(&seen, &want, "nothing reliable").await;
    assert!(at_b.is_recv_failed(STREAM));
}

/// An application closes a stream that it receives, with a packet missing. The
/// packet is acknowledged when it comes and not delivered, and the stream goes
/// on with what is new.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_closed_stream_missed_does_not_reach_the_next_reader() {
    const STREAM: u64 = 0xC3B2;
    let (a, b, seen) = pair(STREAM).await;
    publish(&a, b.node_id(), STREAM, true, b"zero").await;
    expect_delivered(&seen, &[b"zero"], "an open stream").await;
    // As if 2 had overtaken 1.
    let at_b = b.peers.get(&a.node_id()).unwrap().session.clone();
    let accepted = at_b
        .try_stream(STREAM)
        .unwrap()
        .with_reliability(|r| r.on_receive(2));
    assert!(accepted);
    b.close_stream(a.node_id(), STREAM);
    for body in [b"one", b"two", b"3rd"] {
        publish(&a, b.node_id(), STREAM, true, body).await;
    }
    expect_delivered(&seen, &[b"zero", b"3rd"], "what is new").await;
    let at_a = a.peers.get(&b.node_id()).unwrap().session.clone();
    let state = at_a.try_stream(STREAM).unwrap();
    assert!(!state.with_reliability(|r| r.has_pending()));
}

/// PERF_AUDIT_2026_12_17 §1 — a sender waiting out a full window resumes on
/// the grant, not on the retry timer.
///
/// Pre-fix every refill cost at least one 5 ms sleep, so this transfer had a
/// hard floor of `refills × 5 ms` however fast the machine. Half of that
/// floor is far above what a woken sender needs, and unreachable by a
/// sleeping one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_window_resumes_on_the_grant_not_the_timer() {
    const STREAM: u64 = 0xC3A1;
    const EVENT: usize = 8_000;
    const EVENTS: usize = 2_000;
    let (a, b, seen) = pair(STREAM).await;
    let stream = reliable_stream(&a, &b, STREAM, DEFAULT_STREAM_WINDOW_BYTES);
    let event = [Bytes::from(vec![7u8; EVENT])];

    let start = Instant::now();
    for _ in 0..EVENTS {
        a.send_blocking(&stream, &event).await.expect("send");
    }
    let took = start.elapsed();

    let refills = (EVENTS * EVENT) as u32 / DEFAULT_STREAM_WINDOW_BYTES;
    let sleeping_floor = STREAM_RETRY_BACKOFF * refills;
    assert!(
        took < sleeping_floor / 2,
        "{EVENTS} events took {took:?}; a sender that sleeps between refills needs {sleeping_floor:?}"
    );
    for _ in 0..500 {
        if seen.lock().len() == EVENTS {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(seen.lock().len(), EVENTS, "nothing lost or repeated");
    assert_eq!(a.tx_progress.watched_streams(), 0, "no watch left behind");
}

/// A `StreamWindow` grant wakes the stream's waiting senders. No timing: the
/// only other way out of this wait is its 10 s limit, which fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grant_wakes_the_streams_waiters() {
    const STREAM: u64 = 0xC3A2;
    let (a, b, _seen) = pair(STREAM).await;
    let stream = reliable_stream(&a, &b, STREAM, DEFAULT_STREAM_WINDOW_BYTES);
    let mut waiter = a.watch_stream(&stream).expect("a watch");
    a.send_on_stream(&stream, &[Bytes::from_static(b"x")])
        .await
        .expect("send");
    assert!(waiter.wait(Duration::from_secs(10)).await);
}

/// So does a SACK-range ack, which frees retransmit slots without any grant.
/// Sent by hand, so nothing but that arm can be what woke the waiter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sack_range_ack_wakes_the_streams_waiters() {
    const STREAM: u64 = 0xC3A3;
    let (a, b, _seen) = pair(STREAM).await;
    let stream = reliable_stream(&a, &b, STREAM, DEFAULT_STREAM_WINDOW_BYTES);
    let mut waiter = a.watch_stream(&stream).expect("a watch");

    let (addr, session) = {
        let peer = b.peers.get(&a.node_id()).expect("b's session with a");
        (peer.addr(), peer.session.clone())
    };
    let ack = StreamAckRanges {
        stream_id: STREAM,
        ack_seq: 0,
        ranges: vec![(1, 2)],
    };
    let packet = session.thread_local_pool().get().build_subprotocol(
        CONTROL_STREAM_ID,
        session.next_control_tx_seq(),
        &[Bytes::from(ack.encode())],
        PacketFlags::NONE,
        SUBPROTOCOL_STREAM_ACK,
    );
    b.sink.send(&packet, addr).await.expect("send the ack");
    assert!(waiter.wait(Duration::from_secs(10)).await);
}

/// What was sent after a reset can overtake it. The receiver has acknowledged
/// it and holds it behind what the reset gives up on, and has to deliver it
/// once the reset arrives, as well as what follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_packet_that_overtakes_the_reset_before_it_is_delivered() {
    const STREAM: u64 = 0xC3A7;
    let (a, b, seen) = pair(STREAM).await;
    let stream = reliable_stream(&a, &b, STREAM, DEFAULT_STREAM_WINDOW_BYTES);
    let session = a.peers.get(&b.node_id()).unwrap().session.clone();
    session.resume_after_reset(STREAM);
    // Sequence 0 is given out and never sent.
    let never_sent = admit_batch(&session, STREAM, &[(Vec::new(), 100)]).expect("admitted");
    a.send_on_stream(&stream, &[Bytes::from_static(b"held")])
        .await
        .expect("send");
    let receiver = b.peers.get(&a.node_id()).unwrap().session.clone();
    for _ in 0..500 {
        if receiver.holds_in_order(STREAM) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(receiver.holds_in_order(STREAM));
    // The reset names the sequence before it.
    let reset = StreamReset {
        stream_id: STREAM,
        resume_at: 1,
    };
    let packet = session.thread_local_pool().get().build_subprotocol(
        CONTROL_STREAM_ID,
        session.next_control_tx_seq(),
        &[Bytes::copy_from_slice(&reset.encode())],
        PacketFlags::NONE,
        SUBPROTOCOL_STREAM_RESET,
    );
    let addr = a.peers.get(&b.node_id()).unwrap().addr();
    a.sink.send(&packet, addr).await.expect("send the reset");
    expect_delivered(&seen, &[b"held"], "it was acknowledged").await;
    a.send_on_stream(&stream, &[Bytes::from_static(b"next")])
        .await
        .expect("send");
    expect_delivered(&seen, &[b"held", b"next"], "and the stream goes on").await;
    drop(never_sent);
}

/// Acknowledgements of what was never sent do not count for what is sent
/// later: the first packet is lost, and still arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acknowledgement_from_the_future_costs_no_packet() {
    const STREAM: u64 = 0xC3A6;
    let (a, b, seen) = pair(STREAM).await;
    let stream = reliable_stream(&a, &b, STREAM, DEFAULT_STREAM_WINDOW_BYTES);
    let (addr, session) = {
        let peer = b.peers.get(&a.node_id()).expect("b's session with a");
        (peer.addr(), peer.session.clone())
    };
    let window = StreamWindow {
        stream_id: STREAM,
        total_consumed: 0,
        ack_seq: 1_000,
    };
    let ranges = StreamAckRanges {
        stream_id: STREAM,
        ack_seq: 0,
        ranges: vec![(1, 1_000)],
    };
    for (subprotocol_id, event) in [
        (
            SUBPROTOCOL_STREAM_WINDOW,
            Bytes::copy_from_slice(&window.encode()),
        ),
        (SUBPROTOCOL_STREAM_ACK, Bytes::from(ranges.encode())),
    ] {
        let mut waiter = a.watch_stream(&stream).expect("a watch");
        let packet = session.thread_local_pool().get().build_subprotocol(
            CONTROL_STREAM_ID,
            session.next_control_tx_seq(),
            &[event],
            PacketFlags::NONE,
            subprotocol_id,
        );
        b.sink.send(&packet, addr).await.expect("send the ack");
        assert!(waiter.wait(Duration::from_secs(10)).await, "a handled it");
    }

    lose_once(&a, STREAM, &[0]);
    a.send_on_stream(&stream, &[Bytes::from_static(b"first")])
        .await
        .expect("send");
    expect_delivered(&seen, &[b"first"], "the lost packet").await;
}

/// `max_retries` still bounds the wait when wakeups keep coming but never
/// free enough credit. Counting a wakeup as a retry would end it too early;
/// letting one restart the backoff step would never end it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wakeups_neither_use_up_nor_extend_the_retry_budget() {
    const STREAM: u64 = 0xC3A4;
    let (a, b, _seen) = pair(STREAM).await;
    // An event larger than the whole window is refused for ever.
    let stream = reliable_stream(&a, &b, STREAM, 100);
    let event = [Bytes::from(vec![7u8; 1_000])];

    let spam = {
        let (a, session) = (a.clone(), stream.session_id());
        tokio::spawn(async move {
            loop {
                a.tx_progress.advanced(session, STREAM);
                tokio::task::yield_now().await;
            }
        })
    };
    let start = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        a.send_with_retry(&stream, &event, 3),
    )
    .await
    .expect("the budget ends the wait");
    let took = start.elapsed();
    spam.abort();
    assert!(matches!(result, Err(StreamError::Backpressure)));
    assert!(
        took >= STREAM_RETRY_BACKOFF * (1 + 2 + 4),
        "gave up after {took:?}, before its three steps were over"
    );
}

/// `max_retries: 0` is one attempt, and a send dropped mid-wait leaves no
/// watch behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_or_unretried_send_leaves_no_watch() {
    const STREAM: u64 = 0xC3A5;
    let (a, b, _seen) = pair(STREAM).await;
    let stream = reliable_stream(&a, &b, STREAM, 100);
    let event = [Bytes::from(vec![7u8; 1_000])];

    assert!(matches!(
        a.send_with_retry(&stream, &event, 0).await,
        Err(StreamError::Backpressure)
    ));
    let refusals = a
        .stream_stats(b.node_id(), STREAM)
        .unwrap()
        .backpressure_events;
    assert_eq!(refusals, 1, "one attempt");

    assert!(
        tokio::time::timeout(Duration::from_millis(50), a.send_blocking(&stream, &event))
            .await
            .is_err(),
        "still waiting"
    );
    assert_eq!(a.tx_progress.watched_streams(), 0);
}

/// PERF_AUDIT_2026_12_17 finding 2 — the node's own origin hash is read from
/// its keypair, where it is cached. `EntityId::origin_hash` is a keyed
/// BLAKE2s, and the publish path ran it twice for every packet. Both give the
/// same value, so only the source can tell them apart.
#[test]
fn the_nodes_own_origin_hash_is_not_recomputed() {
    let key = EntityKeypair::generate();
    assert_eq!(key.origin_hash(), key.entity_id().origin_hash());
    for (file, src) in [
        ("mesh.rs", include_str!("mesh.rs")),
        ("mesh_rpc.rs", include_str!("mesh_rpc.rs")),
    ] {
        assert!(
            !src.contains("self.identity.entity_id().origin_hash()"),
            "{file} recomputes the cached hash: use `self.identity.origin_hash()`"
        );
    }
}

/// Two connected nodes; `b`'s application queue holds `limit` bytes.
async fn queue_pair(limit: usize) -> (Arc<MeshNode>, Arc<MeshNode>) {
    let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(10));
    let a = Arc::new(
        MeshNode::new(EntityKeypair::generate(), config.clone())
            .await
            .unwrap(),
    );
    let config = config.with_inbound_queue_bytes(limit);
    let b = Arc::new(
        MeshNode::new(EntityKeypair::generate(), config)
            .await
            .unwrap(),
    );
    let (accepted, connected) = tokio::join!(
        b.accept(a.node_id()),
        a.connect(b.local_addr(), b.public_key(), b.node_id())
    );
    accepted.unwrap();
    connected.unwrap();
    a.start();
    b.start();
    (a, b)
}

/// Everything `b`'s application queues hold, drained.
async fn drain_queue(b: &MeshNode) -> Vec<Bytes> {
    let mut got = Vec::new();
    for shard in 0..4 {
        let polled = b.poll_shard(shard, None, 10_000).await.unwrap();
        got.extend(polled.events.into_iter().map(|event| event.raw));
    }
    got
}

/// Issue 62: a node that does not read its application queue used to keep
/// all a peer sent it. Past the limit a reliable packet is refused, so its
/// sender keeps it, and once the queue is read every event arrives, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_inbound_queue_holds_reliable_events_back_until_read() {
    const LIMIT: usize = 64 << 10;
    const EVENTS: usize = 96;
    const STREAM: u64 = 0x4000_0000_0000_00D1;
    let (a, b) = queue_pair(LIMIT).await;
    let event = |i: usize| {
        let mut body = vec![b'.'; 4096];
        body[..8].copy_from_slice(&(i as u64).to_le_bytes());
        Bytes::from(body)
    };
    let stream = a
        .open_stream(
            b.node_id(),
            STREAM,
            StreamConfig::new().with_reliability(super::super::stream::Reliability::Reliable),
        )
        .unwrap();
    let sending = tokio::spawn({
        let a = a.clone();
        async move {
            for i in 0..EVENTS {
                loop {
                    match a.send_with_retry(&stream, &[event(i)], 8).await {
                        Ok(()) => break,
                        Err(StreamError::Backpressure) => {
                            tokio::time::sleep(Duration::from_millis(5)).await
                        }
                        Err(e) => panic!("event {i}: {e}"),
                    }
                }
            }
        }
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while b.inbound_refused() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "nothing was refused"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let held = b.inbound_queued_bytes();
    assert!(
        held < 2 * LIMIT,
        "{held} bytes queued past a {LIMIT}-byte limit"
    );

    let mut got = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while got.len() < EVENTS {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} of {EVENTS} events arrived",
            got.len()
        );
        got.extend(drain_queue(&b).await);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    sending.await.unwrap();
    let order: Vec<u64> = got
        .iter()
        .map(|raw| u64::from_le_bytes(raw[..8].try_into().unwrap()))
        .collect();
    assert_eq!(order, (0..EVENTS as u64).collect::<Vec<_>>());
    assert_eq!(b.inbound_queued_bytes(), 0);
}

/// Failure-mode audit 120: a queue that is not read stops the sender by its
/// window. Nothing is refused, which it would take for loss and answer by
/// cutting the window that all its streams to the peer share, and it waits as
/// long as it takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unread_inbound_queue_is_not_taken_for_loss() {
    const LIMIT: usize = 4 << 20;
    const EVENTS: u64 = 1_500;
    const STREAM: u64 = 0x4000_0000_0000_00D3;
    let (a, b) = queue_pair(LIMIT).await;
    let stream = reliable_stream(&a, &b, STREAM, DEFAULT_STREAM_WINDOW_BYTES);
    let sending = tokio::spawn({
        let a = a.clone();
        async move {
            for i in 0..EVENTS {
                let mut body = vec![b'.'; 4096];
                body[..8].copy_from_slice(&i.to_le_bytes());
                a.send_blocking(&stream, &[Bytes::from(body)])
                    .await
                    .unwrap_or_else(|e| panic!("event {i}: {e}"));
            }
        }
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while b.inbound_queued_bytes() < LIMIT / 2 {
        assert!(tokio::time::Instant::now() < deadline, "not filled");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stats = a.control_plane_stats();
    let resent = || stats.retransmit_packets_sent.load(Ordering::Relaxed);
    let (held, before) = (b.inbound_queued_bytes(), resent());
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(b.inbound_queued_bytes(), held, "the sender has stopped");
    assert_eq!(resent(), before, "and has nothing to send again");
    assert_eq!(b.inbound_refused(), 0);
    assert!(!sending.is_finished());

    let mut got = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while got.len() < EVENTS as usize {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} of {EVENTS} events arrived",
            got.len()
        );
        got.extend(drain_queue(&b).await);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    sending.await.unwrap();
    let order: Vec<u64> = got
        .iter()
        .map(|raw| u64::from_le_bytes(raw[..8].try_into().unwrap()))
        .collect();
    assert_eq!(order, (0..EVENTS).collect::<Vec<_>>());
}

/// Issue 62: a fire-and-forget event that finds the queue full is dropped
/// and counted; nothing will send it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_inbound_queue_drops_fire_and_forget_events() {
    let (a, b) = queue_pair(0).await;
    let stream = a
        .open_stream(
            b.node_id(),
            0x4000_0000_0000_00D2,
            StreamConfig::new().with_reliability(super::super::stream::Reliability::FireAndForget),
        )
        .unwrap();
    for _ in 0..10 {
        a.send_on_stream(&stream, &[Bytes::from_static(b"dropped")])
            .await
            .unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while b.inbound_refused() < 10 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} refused",
            b.inbound_refused()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(drain_queue(&b).await.is_empty());
}

/// One call may be for more packets than the retransmit window ever holds. It
/// used to be refused as if that would pass, and a caller that waited did so for
/// good. It goes in parts now, and all of it arrives in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_larger_than_the_retransmit_window_goes_in_parts() {
    const STREAM: u64 = 0xC3C0;
    const EVENTS: u32 = 3_000;
    let (a, b, seen) = pair(STREAM).await;
    let stream = reliable_stream(&a, &b, STREAM, DEFAULT_STREAM_WINDOW_BYTES);
    // Two do not fit one packet.
    let events: Vec<Bytes> = (0..EVENTS)
        .map(|n| {
            let mut event = vec![0; 4_100];
            event[..4].copy_from_slice(&n.to_le_bytes());
            event.into()
        })
        .collect();
    assert!(EVENTS as usize > ReliableStream::max_pending_for_window(DEFAULT_STREAM_WINDOW_BYTES));
    let sent = tokio::time::timeout(Duration::from_secs(30), a.send_blocking(&stream, &events));
    sent.await.expect("in time").expect("sent");
    let end = std::time::Instant::now() + Duration::from_secs(20);
    while seen.lock().len() < EVENTS as usize {
        assert!(
            std::time::Instant::now() < end,
            "{} arrived",
            seen.lock().len()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let seen = seen.lock();
    let numbers = seen
        .iter()
        .map(|event| u32::from_le_bytes(event[..4].try_into().unwrap()));
    assert!(numbers.eq(0..EVENTS), "in order, once each");
}

/// The count of packets and the parts that a call is cut into are one rule.
#[test]
fn parts_of_a_call_hold_what_they_say() {
    let sizes = [1usize, 700, 1_100, 1_126, 1_127, 3_000, 8_104, 20, 500, 500];
    let events: Vec<Bytes> = (0..400)
        .map(|n| vec![0; sizes[n * 7 % 10]].into())
        .collect();
    for packing in [
        Packing {
            room: 1_130,
            piece: Some(1_126),
        },
        Packing {
            room: 8_108,
            piece: None,
        },
    ] {
        for most in [1, 2, 9, 100, usize::MAX] {
            let mut rest = &events[..];
            while !rest.is_empty() {
                let (packets, end) = MeshNode::packets_up_to(rest, packing, most);
                assert!(end > 0);
                assert!(packets <= most || end == 1, "{packets} of {most}");
                let part = rest[..end].iter().cloned();
                assert_eq!(Packets::pack(part, packing).packets.len(), packets);
                rest = &rest[end..];
            }
        }
    }
}

/// The path of `session` takes only the smallest datagrams from now on, and
/// nothing larger is asked for in the next minute.
fn shrink_path(session: &NetSession) {
    let (search, least) = (session.path_size(), LEAST_MAX_DATAGRAM_BYTES);
    let later = std::time::Instant::now() + Duration::from_secs(60);
    search.begin(least, least, 0, later);
    for _ in 0..10 {
        if search.get() == Some(least) {
            return;
        }
        if let Some(ask) = search.due(later) {
            search.refused(ask.nonce);
        }
    }
    panic!("still {:?}", search.get());
}

/// The path of a blob shrinks while the blob is on it. An event that was cut to
/// fit was never put in its place: the receiver waited for the sequences of its
/// first pieces, until it gave up after 15 s.
#[cfg(feature = "dataforts")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blob_arrives_over_a_path_that_shrinks_meanwhile() {
    use super::super::dataforts::blob::{BlobAdapter, BlobRef, MeshBlobAdapter};
    use crate::adapter::net::redex::Redex;

    let (a, b, _) = pair(0xC3D0).await;
    let blobs = |name| Arc::new(MeshBlobAdapter::new(name, Arc::new(Redex::new())));
    let holder = blobs("a");
    a.serve_blob_transfer(holder.clone());
    b.serve_blob_transfer(blobs("b"));
    let blob: Vec<u8> = (0..2_000_000u32).map(|n| (n % 251) as u8).collect();
    let hash: [u8; 32] = blake3::hash(&blob).into();
    let of = BlobRef::small("mesh://shrinks", hash, blob.len() as u64);
    holder.store(&of, &blob).await.expect("stored");

    let session = a.peers.get(&b.node_id()).unwrap().session.clone();
    let end = std::time::Instant::now() + Duration::from_secs(5);
    while session.path_size().get() != Some(DEFAULT_MAX_DATAGRAM_BYTES) {
        assert!(std::time::Instant::now() < end, "the search has not begun");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let packer = a.sink.packer().expect("a packer");
    let takes_pieces = ControlSupport {
        event_pieces: true,
        ..ControlSupport::default()
    };
    let known = (takes_pieces, std::time::Instant::now());
    packer.support.insert(b.node_id(), known);
    a.set_stream_deliver_hook_for_test(Some(Arc::new(move |_, seq, _| {
        if seq == 100 {
            shrink_path(&session);
        }
        Box::pin(async { StreamDeliverVerdict::Deliver })
    })));
    let fetched = b.transfer_fetch_chunk(a.node_id(), hash);
    let fetched = tokio::time::timeout(Duration::from_secs(10), fetched).await;
    assert!(fetched.expect("in time").expect("fetched") == blob);

    // The path can shrink between the choice of an event's size and the packing
    // of it, too.
    let id = super::super::dataforts::blob::transfer_stream_id(77);
    let stream = reliable_stream(&a, &b, id, DEFAULT_STREAM_WINDOW_BYTES);
    a.send_on_stream(&stream, &[vec![1; 8_000].into()])
        .await
        .expect("sent");
    let session = a.peers.get(&b.node_id()).unwrap().session.clone();
    let packets = session.try_stream(id).unwrap().current_tx_seq();
    assert_eq!(packets, 1, "an event of a transfer is never cut");
}

/// A publish of several packets with room for only one in the congestion window.
/// It sent that one, waited a second for more, and then said that nothing had
/// been sent, so its caller published all of it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_of_several_packets_is_not_held_up_after_the_first() {
    const STREAM: u64 = 0xC3E0;
    const BUSY: u64 = 0xC3E1;
    let (a, b, seen) = pair(STREAM).await;
    let session = a.peers.get(&b.node_id()).unwrap().session.clone();
    shrink_path(&session);
    // More is under way on another stream than the window takes.
    session.open_stream_full(BUSY, true, 1, 0);
    let mut under_way = Vec::new();
    while let TxAdmission::Admitted(ticket) = session.admit_tx(TxRequest {
        stream_id: BUSY,
        lifetime: None,
        positions: 1,
        bytes: 8_192,
        requested_reliable: true,
        lossy: false,
        credit: CreditMode::Windowed,
        congestion: Congestion::EachPacket,
        reservation: None,
    }) {
        under_way.push(ticket);
        assert!(under_way.len() < 1_000, "the window has no end");
    }

    // The other packets cannot go because the first is acknowledged.
    b.block_peer(a.local_addr());
    let events: Vec<Bytes> = (0..7u8).map(|n| vec![n; 1_000].into()).collect();
    let started = std::time::Instant::now();
    a.publish_to_peer(b.node_id(), 0xC3, STREAM, true, &events)
        .await
        .expect("a stream with nothing under way may always send");
    assert!(started.elapsed() < Duration::from_millis(500), "it waited");
    let refused = (a.publish_to_peer(b.node_id(), 0xC3, STREAM, true, &events)).await;
    let refused = refused.expect_err("there is no room at all");
    assert!(is_publish_backpressure(&refused), "{refused}");
    let sent = session.try_stream(STREAM).unwrap().current_tx_seq();
    assert_eq!(sent, 7, "nothing of the second was sent");
    b.unblock_peer(&a.local_addr());
    let want: Vec<&[u8]> = events.iter().map(|e| &e[..]).collect();
    expect_delivered(&seen, &want, "once each").await;
}
