//! Reliable send admission over two real nodes (Phase C of
//! `BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md`,
//! `RELIABLE_SEND_ADMISSION_DESIGN.md`).
//!
//! Loss, backpressure and parking are injected deterministically, per
//! sequence, through `set_stream_deliver_hook_for_test`. Every witness ends
//! the same way: what the receiver actually delivered.
//!
//! Run: `cargo nextest run --features fixtures --test stream_send_admission`

#![cfg(all(feature = "net", feature = "fixtures"))]

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use net::adapter::net::{
    EntityKeypair, MeshNode, MeshNodeConfig, PacketFlags, Reliability, SocketBufferConfig, Stream,
    StreamConfig, StreamDeliverHook, StreamDeliverVerdict, StreamError, StreamTerminal,
};
use net_wire::session::StreamTerminalCause;
use parking_lot::Mutex;
use tokio::sync::Notify;

const PSK: [u8; 32] = [0x42u8; 32];
const STREAM: u64 = 0x4000_0000_0000_00C1;

async fn node() -> Arc<MeshNode> {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(10))
        .with_handshake(3, Duration::from_secs(2));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: 256 * 1024,
        recv_buffer_size: 256 * 1024,
    };
    Arc::new(
        MeshNode::new(EntityKeypair::generate(), cfg)
            .await
            .expect("MeshNode::new"),
    )
}

/// A connected pair; `b` collects every payload delivered on [`STREAM`].
struct Pair {
    a: Arc<MeshNode>,
    b: Arc<MeshNode>,
    delivered: Arc<Mutex<Vec<Bytes>>>,
}

impl Pair {
    async fn new() -> Self {
        let (a, b) = (node().await, node().await);
        let (a_id, b_id) = (a.node_id(), b.node_id());
        let (b_pub, b_addr) = (*b.public_key(), b.local_addr());
        let accept = tokio::spawn({
            let b = b.clone();
            async move { b.accept(a_id).await }
        });
        a.connect(b_addr, &b_pub, b_id).await.expect("connect");
        accept.await.expect("accept task").expect("accept");
        a.start();
        b.start();
        let delivered = Arc::new(Mutex::new(Vec::new()));
        let sink = delivered.clone();
        b.register_stream_inbound(STREAM, Arc::new(move |ev| sink.lock().push(ev.payload)))
            .expect("the stream sink");
        Self { a, b, delivered }
    }

    fn open(&self, reliability: Reliability, window: u32) -> Stream {
        self.a
            .open_stream(
                self.b.node_id(),
                STREAM,
                StreamConfig::new()
                    .with_reliability(reliability)
                    .with_window_bytes(window),
            )
            .expect("open_stream")
    }

    fn hook(
        &self,
        f: impl Fn(u64, PacketFlags) -> futures::future::BoxFuture<'static, StreamDeliverVerdict>
            + Send
            + Sync
            + 'static,
    ) {
        let hook: StreamDeliverHook = Arc::new(move |stream_id, seq, flags| {
            if stream_id == STREAM {
                f(seq, flags)
            } else {
                Box::pin(async { StreamDeliverVerdict::Deliver })
            }
        });
        self.a.set_stream_deliver_hook_for_test(Some(hook));
    }

    /// Wait until every one of `want` has been delivered.
    async fn expect_delivered(&self, want: &[Bytes], what: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            {
                let got: HashSet<Bytes> = self.delivered.lock().iter().cloned().collect();
                if want.iter().all(|w| got.contains(w)) {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{what}: {} of {} delivered",
                    want.iter().filter(|w| got.contains(*w)).count(),
                    want.len(),
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

fn event(tag: &str, len: usize) -> Bytes {
    let mut v = tag.as_bytes().to_vec();
    v.resize(len.max(v.len()), b'.');
    Bytes::from(v)
}

/// WIRE-05 — a fire-and-forget call already in progress inherits the stream's
/// promotion for the packets it has not sent yet. Pre-fix its mode was fixed
/// at call start, so a lost packet of it above the boundary was a hole nothing
/// could rebuild and every later reliable packet waited behind it forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire05_a_call_in_progress_inherits_a_concurrent_promotion() {
    let pair = Pair::new().await;
    let best_effort = pair.open(Reliability::FireAndForget, 1 << 20);
    let reliable = pair.open(Reliability::Reliable, 1 << 20);

    let parked = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let lost = Arc::new(Mutex::new(false));
    {
        let (parked, release, lost) = (parked.clone(), release.clone(), lost.clone());
        pair.hook(move |seq, flags| {
            let (parked, release, lost) = (parked.clone(), release.clone(), lost.clone());
            Box::pin(async move {
                if seq == 0 {
                    parked.notify_one();
                    release.notified().await;
                }
                // The call's first packet after the promotion.
                if seq == 2 && !std::mem::replace(&mut *lost.lock(), true) {
                    assert!(
                        flags.contains(PacketFlags::RELIABLE),
                        "a packet above the boundary must be reliable"
                    );
                    return StreamDeliverVerdict::Lose;
                }
                StreamDeliverVerdict::Deliver
            })
        });
    }

    // Three packets: too big to share one.
    let call: Vec<Bytes> = (0..3).map(|i| event(&format!("ff-{i}"), 5000)).collect();
    let task = tokio::spawn({
        let (a, call) = (pair.a.clone(), call.clone());
        async move { a.send_on_stream(&best_effort, &call).await }
    });
    parked.notified().await;
    let promote = event("promote", 64);
    pair.a
        .send_on_stream(&reliable, std::slice::from_ref(&promote))
        .await
        .expect("the promoting send");
    release.notify_one();
    task.await.expect("task").expect("the call in progress");
    assert!(*lost.lock(), "premise: one packet was lost");

    let later: Vec<Bytes> = (0..3).map(|i| event(&format!("later-{i}"), 64)).collect();
    for e in &later {
        pair.a
            .send_on_stream(&reliable, std::slice::from_ref(e))
            .await
            .expect("later reliable send");
    }
    let mut want = vec![promote, call[1].clone(), call[2].clone()];
    want.extend(later);
    pair.expect_delivered(&want, "everything from the boundary on")
        .await;
}

/// WIRE-06 — a refused first reliable send does not spend the stream's
/// boundary statement. Pre-fix the claim lived in the refused call, the retry
/// stated nothing, and the receiver waited forever for the lost
/// fire-and-forget prefix below it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire06_a_retried_first_reliable_send_still_states_the_boundary() {
    let pair = Pair::new().await;
    let best_effort = pair.open(Reliability::FireAndForget, 1 << 20);
    let reliable = pair.open(Reliability::Reliable, 1 << 20);

    let refused = Arc::new(Mutex::new(false));
    let stated = Arc::new(Mutex::new(Vec::new()));
    {
        let (refused, stated) = (refused.clone(), stated.clone());
        pair.hook(move |seq, flags| {
            if flags.contains(PacketFlags::MODE_BOUNDARY) {
                stated.lock().push(seq);
            }
            let verdict = match seq {
                0 => StreamDeliverVerdict::Lose,
                1 if !std::mem::replace(&mut *refused.lock(), true) => StreamDeliverVerdict::Refuse,
                _ => StreamDeliverVerdict::Deliver,
            };
            Box::pin(async move { verdict })
        });
    }

    pair.a
        .send_on_stream(&best_effort, &[event("lost-prefix", 64)])
        .await
        .expect("fire-and-forget prefix");
    let first = event("first-reliable", 64);
    let err = pair
        .a
        .send_on_stream(&reliable, std::slice::from_ref(&first))
        .await
        .expect_err("refused by the transport");
    assert!(matches!(err, StreamError::Backpressure), "got {err:?}");
    pair.a
        .send_on_stream(&reliable, std::slice::from_ref(&first))
        .await
        .expect("the retry");
    let later = event("later", 64);
    pair.a
        .send_on_stream(&reliable, std::slice::from_ref(&later))
        .await
        .expect("later reliable send");
    assert_eq!(
        *stated.lock(),
        vec![1, 1],
        "both attempts at the boundary sequence state it, and nothing else does"
    );
    pair.expect_delivered(&[first, later], "the reliable region")
        .await;
}

/// RPC-06 — the retransmit slots of a call in progress are its own. Two calls
/// that each need more than half of a stream's: the second is refused before its
/// first packet. Pre-fix both saw them all free and together evicted
/// unacknowledged descriptors.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc06_concurrent_calls_cannot_share_retransmit_slots() {
    let pair = Pair::new().await;
    const SLOTS: usize = net_wire::reliability::ReliableStream::DEFAULT_MAX_PENDING;
    const CALL: usize = SLOTS / 2 + 1;
    // A zero byte window: no byte credit in the way.
    let reliable = pair.open(Reliability::Reliable, 0);

    let parked = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    {
        let (parked, release) = (parked.clone(), release.clone());
        pair.hook(move |seq, _| {
            let (parked, release) = (parked.clone(), release.clone());
            Box::pin(async move {
                if seq == 0 {
                    parked.notify_one();
                    release.notified().await;
                }
                StreamDeliverVerdict::Deliver
            })
        });
    }
    let big = |call: &str| -> Vec<Bytes> {
        (0..CALL)
            .map(|i| event(&format!("{call}-{i}"), 5000))
            .collect()
    };
    let first = big("first");
    let task = tokio::spawn({
        let (a, stream, first) = (pair.a.clone(), reliable.clone(), first.clone());
        async move { a.send_on_stream(&stream, &first).await }
    });
    parked.notified().await;

    let err = pair
        .a
        .send_on_stream(&reliable, &big("second"))
        .await
        .expect_err("two calls do not fit");
    assert!(matches!(err, StreamError::Backpressure), "got {err:?}");
    let headroom = pair
        .a
        .peer_session_for_test(pair.b.node_id())
        .expect("session")
        .try_stream(STREAM)
        .expect("stream")
        .with_reliability(|r| r.retransmit_headroom());
    assert_eq!(
        headroom,
        Some(SLOTS - CALL),
        "the parked call holds its slots, and the refused one took none"
    );
    release.notify_one();
    task.await.expect("task").expect("the first call");
    pair.expect_delivered(&first, "the first call").await;
}

/// WIRE-07 — a reliable send cancelled while its packet waits for the
/// transport leaves no hole: a later send already holds the next sequence,
/// so the cancelled one is settled as a filler, and everything after it is
/// delivered. Pre-fix the guard refunded bytes and nothing owned the
/// sequence, so every later reliable packet waited behind it forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire07_a_cancelled_send_leaves_no_hole_behind_it() {
    let pair = Pair::new().await;
    let reliable = pair.open(Reliability::Reliable, 1 << 20);
    let parked = Arc::new(Notify::new());
    {
        let parked = parked.clone();
        pair.hook(move |seq, _| {
            let parked = parked.clone();
            Box::pin(async move {
                if seq == 0 {
                    parked.notify_one();
                    std::future::pending::<()>().await;
                }
                StreamDeliverVerdict::Deliver
            })
        });
    }
    let cancelled = tokio::spawn({
        let (a, stream) = (pair.a.clone(), reliable.clone());
        async move { a.send_on_stream(&stream, &[event("cancelled", 64)]).await }
    });
    parked.notified().await;
    let later = event("later", 64);
    pair.a
        .send_on_stream(&reliable, std::slice::from_ref(&later))
        .await
        .expect("a later send");
    cancelled.abort();
    let _ = cancelled.await;
    pair.a.set_stream_deliver_hook_for_test(None);
    let last = event("last", 64);
    pair.a
        .send_on_stream(&reliable, std::slice::from_ref(&last))
        .await
        .expect("the next send");
    pair.expect_delivered(&[later, last.clone()], "past the cancelled send")
        .await;
    assert!(
        !pair
            .delivered
            .lock()
            .iter()
            .any(|e| e.starts_with(b"cancelled")),
        "a cancelled send is delivered as nothing, never late"
    );
}

/// Collects every terminal `node` reports for [`STREAM`].
fn terminals(node: &MeshNode) -> Arc<Mutex<Vec<StreamTerminal>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = seen.clone();
    node.register_stream_terminal(STREAM, Arc::new(move |t| sink.lock().push(t)))
        .expect("the terminal sink");
    seen
}

/// Lose every packet on [`STREAM`].
fn lose_everything(pair: &Pair) {
    pair.hook(|_, _| Box::pin(async { StreamDeliverVerdict::Lose }));
}

async fn wait_for(mut f: impl FnMut() -> bool, within: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    while tokio::time::Instant::now() < deadline {
        if f() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    f()
}

/// WIRE-12 — a send half whose retransmits are exhausted is latched
/// terminal: the next send is refused typed, a reopen is refused, and the
/// consumer is told once. Pre-fix admission kept admitting onto a stream
/// whose receiver had already been told the send half gave up and had reset
/// its cursor, so later reliable data waited behind a hole forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire12_an_exhausted_send_half_is_refused_and_reported() {
    let pair = Pair::new().await;
    let told = terminals(&pair.a);
    let reliable = pair.open(Reliability::Reliable, 1 << 20);
    // Nothing from A reaches B, retransmits included: no ack ever comes.
    pair.b.block_peer(pair.a.local_addr());
    pair.a
        .send_on_stream(&reliable, &[event("never-arrives", 64)])
        .await
        .expect("accepted by the transport");
    let horizon = net_wire::reliability::ReliableStream::give_up_horizon(
        net_wire::reliability::ReliableStream::UNKNOWN_PATH_RTO,
        net_wire::reliability::ReliableStream::DEFAULT_MAX_RETRIES,
    );
    assert!(
        wait_for(|| !told.lock().is_empty(), horizon + Duration::from_secs(5)).await,
        "the give-up must be reported"
    );
    let err = pair
        .a
        .send_on_stream(&reliable, &[event("after", 64)])
        .await
        .expect_err("a failed send half admits nothing");
    assert!(matches!(err, StreamError::Failed), "got {err:?}");
    assert!(
        pair.a
            .open_stream(pair.b.node_id(), STREAM, StreamConfig::new())
            .is_err(),
        "and the id cannot be reopened on this session"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    let told = told.lock().clone();
    assert_eq!(told.len(), 1, "told once: {told:?}");
    assert_eq!(told[0].cause, StreamTerminalCause::SendFailed);
    assert_eq!(told[0].from_node, pair.b.node_id());
}

/// RPC-04 — closing and reopening a stream id continues its sequence space,
/// so a peer that KEPT its receive stream delivers the successor's data.
/// Pre-fix the successor restarted at sequence 0, below the peer's frontier,
/// and every packet was acknowledged as a duplicate and never delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc04_a_reopened_stream_is_delivered_by_a_peer_that_kept_it() {
    let pair = Pair::new().await;
    let first = pair.open(Reliability::Reliable, 1 << 20);
    let before = event("before-close", 64);
    pair.a
        .send_on_stream(&first, std::slice::from_ref(&before))
        .await
        .expect("send");
    pair.expect_delivered(std::slice::from_ref(&before), "the predecessor")
        .await;
    pair.a
        .close_stream_graceful_handle(&first, Duration::from_secs(5))
        .await
        .expect("a drained close");
    let second = pair.open(Reliability::Reliable, 1 << 20);
    let after = event("after-reopen", 64);
    pair.a
        .send_on_stream(&second, std::slice::from_ref(&after))
        .await
        .expect("send on the successor");
    pair.expect_delivered(&[after], "the successor").await;
}

/// RPC-04 — the same with a FRESH receiver (the peer closed too): the
/// successor's first reliable packet states the boundary, and the window does
/// not stall on a ledger the fresh receiver does not share — more than a
/// window's worth goes through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc04_a_reopened_stream_reaches_a_fresh_receiver_without_stalling() {
    const WINDOW: u32 = 64 * 1024;
    let pair = Pair::new().await;
    let first = pair.open(Reliability::Reliable, WINDOW);
    let warmup: Vec<Bytes> = (0..20).map(|i| event(&format!("warm-{i}"), 4000)).collect();
    for e in &warmup {
        pair.a
            .send_with_retry(&first, std::slice::from_ref(e), 64)
            .await
            .expect("warm-up send");
    }
    pair.expect_delivered(&warmup, "the predecessor").await;
    pair.a
        .close_stream_graceful_handle(&first, Duration::from_secs(5))
        .await
        .expect("a drained close");
    pair.b.close_stream(pair.a.node_id(), STREAM);
    let second = pair.open(Reliability::Reliable, WINDOW);
    let after: Vec<Bytes> = (0..40)
        .map(|i| event(&format!("fresh-{i}"), 4000))
        .collect();
    for e in &after {
        pair.a
            .send_with_retry(&second, std::slice::from_ref(e), 64)
            .await
            .expect("successor send");
    }
    pair.expect_delivered(&after, "the successor, past a whole window")
        .await;
}

/// RPC-04 — closing a stream with reliable data unacknowledged latches it:
/// the receiver may hold a gap no successor can fill, so the reopen is
/// refused typed and the send half is reported failed. Pre-fix the reopen
/// succeeded and its data was silently lost behind the gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc04_an_undrained_eager_close_refuses_the_reopen() {
    let pair = Pair::new().await;
    let told = terminals(&pair.a);
    let reliable = pair.open(Reliability::Reliable, 1 << 20);
    lose_everything(&pair);
    pair.a
        .send_on_stream(&reliable, &[event("unacked", 64)])
        .await
        .expect("accepted by the transport");
    pair.a.close_stream_handle(&reliable).expect("eager close");
    assert!(
        pair.a
            .open_stream(pair.b.node_id(), STREAM, StreamConfig::new())
            .is_err(),
        "the reopen is refused"
    );
    assert!(
        wait_for(|| !told.lock().is_empty(), Duration::from_secs(2)).await,
        "the failed send half is reported"
    );
    assert_eq!(told.lock()[0].cause, StreamTerminalCause::SendFailed);
}
