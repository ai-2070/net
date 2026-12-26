//! The direct handshake's retry budget must be a real budget.
//!
//! `MeshNode::connect` retries `handshake_retries` times. Those retries
//! are only worth anything if a later attempt can still be answered,
//! and that turns entirely on whether the initiator RETRANSMITS its
//! `msg1` or mints a fresh one.
//!
//! The only direct responder is [`MeshNode::accept`], which is
//! ONE-SHOT: it returns after its first success and stops listening,
//! and after that the node only repeats the `msg2` it already sent, to
//! copies of the `msg1` it answered. So a responder that was
//! merely slow to be scheduled consumes the FIRST `msg1` it finds
//! buffered and answers exactly that one. An initiator that minted a
//! fresh handshake for its current attempt has already discarded the
//! state that `msg2` belongs to: it fails `read_message`, spends the
//! rest of its budget re-asking a question nobody is listening for,
//! and reports `Connection("handshake timeout")` — while its peer's
//! `accept()` reports success. The retry count cannot rescue that,
//! because every retry recreates the very mismatch.
//!
//! Retransmitting one `msg1` leaves every copy answerable by the one
//! state the initiator still holds, so the budget spans real time.
//!
//! # Properties under test
//!
//! - **A lost datagram costs a moment, not the connection.** `msg1` is
//!   sent again within an attempt, and a lost `msg2` is said again: by the
//!   started node, by its next `accept()`, or by the idle node itself.
//! - **A missed first window is survivable.** A responder scheduled
//!   after attempt 1's window closed still connects, and the resulting
//!   session is real — signed announcements decrypt in both
//!   directions, which they cannot do unless both sides derived the
//!   same keys.
//! - **The budget spans more than one missed window.** A responder
//!   that only arrives during a later attempt still connects.
//! - **An absent responder still fails.** The widened tolerance is not
//!   a way to hang: with no responder at all, `connect` returns
//!   `handshake timeout` inside the configured budget.
//! - **Foreign handshakes are drained, not charged.** Handshake
//!   datagrams that don't decrypt under this pairing's prologue —
//!   stale `msg1` copies left by an earlier pairing's retransmits —
//!   cost the responder loop iterations, never attempts.
//! - **Draining is bounded, and does not starve the initiator.** A
//!   one-source flood is paced, every datagram is accounted for, and
//!   the legitimate initiator still connects.
//! - **Draining does not swallow someone else's reply.** A
//!   pre-`start()` `accept()` shares the node's socket with a
//!   concurrent `connect()`; the reply it cannot use is handed over,
//!   not discarded.
//! - **Draining does not swallow the diagnosis.** A wrong-PSK peer is
//!   drained like any other non-decrypting datagram, but the error
//!   names the decrypt failure — including when the rejection was
//!   observed several attempts before the one that finally times out.

#![cfg(feature = "net")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, NetHeader, SocketBufferConfig};
use net::adapter::Adapter;
use net::event::{Batch, InternalEvent};

const PSK: [u8; 32] = [0x42u8; 32];
const TEST_BUFFER_SIZE: usize = 256 * 1024;

/// A deliberately TIGHT per-attempt window. The point of these tests
/// is to make the retry budget — not the window — do the work, so the
/// window is small enough that a modest delay reliably overruns it
/// while the whole test still finishes in well under a second.
const WINDOW: Duration = Duration::from_millis(150);
const RETRIES: usize = 4;

/// `handshake_initiator` sleeps `100ms * attempt` between attempts, so
/// attempt N opens at roughly `N*WINDOW + 100ms*N(N-1)/2`.
fn attempt_opens_at(n: u32) -> Duration {
    let windows = WINDOW * (n - 1);
    let sleeps = Duration::from_millis(100 * u64::from((n - 1) * n) / 2);
    windows + sleeps
}

fn config_with_psk(psk: [u8; 32]) -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, psk)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(RETRIES, WINDOW);
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: TEST_BUFFER_SIZE,
        recv_buffer_size: TEST_BUFFER_SIZE,
    };
    cfg
}

fn test_config() -> MeshNodeConfig {
    config_with_psk(PSK)
}

async fn build_node(seed: [u8; 32]) -> Arc<MeshNode> {
    build_node_with_config(seed, test_config()).await
}

async fn build_node_with_config(seed: [u8; 32], cfg: MeshNodeConfig) -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(EntityKeypair::from_bytes(seed), cfg)
            .await
            .expect("MeshNode::new"),
    )
}

/// Connect `initiator → responder`, but hold the responder's
/// `accept()` back by `late` so it misses the initiator's opening
/// window(s) — the scheduling stall a loaded runner produces, made
/// deterministic.
async fn connect_with_late_accept(
    initiator: &Arc<MeshNode>,
    responder: &Arc<MeshNode>,
    late: Duration,
) -> Result<(), String> {
    let i_id = initiator.node_id();
    let r_id = responder.node_id();
    let r_pub = *responder.public_key();
    let r_addr = responder.local_addr();
    let r = responder.clone();

    let accept = tokio::spawn(async move {
        tokio::time::sleep(late).await;
        r.accept(i_id).await
    });

    let connect = initiator.connect(r_addr, &r_pub, r_id).await;
    let accepted = accept.await.expect("accept task panicked");

    match (connect, accepted) {
        (Ok(_), Ok(_)) => Ok(()),
        (c, a) => Err(format!("connect={c:?} accept={a:?}")),
    }
}

/// Prove the pair share keys, not merely that both calls returned Ok:
/// capability announcements ride the session cipher, so a pin in each
/// direction is only reachable if both sides derived the same keys.
async fn assert_session_is_real(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    a.start();
    b.start();
    a.announce_capabilities(CapabilitySet::new())
        .await
        .expect("a announces");
    b.announce_capabilities(CapabilitySet::new())
        .await
        .expect("b announces");

    let (a_id, b_id) = (a.node_id(), b.node_id());
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if a.peer_entity_id(b_id).is_some() && b.peer_entity_id(a_id).is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the handshake reported success but no session-encrypted traffic crossed it");
}

/// A responder scheduled after attempt 1's window closed — the exact
/// shape of the loaded-runner failure — still connects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_responder_that_misses_the_first_window_still_connects() {
    let a = build_node([0x11; 32]).await;
    let b = build_node([0x22; 32]).await;

    // Comfortably past attempt 1's window, comfortably inside the
    // budget: only a retry that is answerable can rescue this.
    let late = WINDOW + Duration::from_millis(70);
    assert!(late > WINDOW, "the responder must miss attempt 1");
    assert!(
        late < attempt_opens_at(RETRIES as u32),
        "the responder must still arrive inside the budget",
    );

    connect_with_late_accept(&a, &b, late)
        .await
        .expect("a late responder must still complete the handshake");

    assert_session_is_real(&a, &b).await;
}

/// The budget is worth more than one missed window: a responder that
/// only shows up for a later attempt still connects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_budget_survives_more_than_one_missed_window() {
    let a = build_node([0x33; 32]).await;
    let b = build_node([0x44; 32]).await;

    // Inside attempt 3's window: two full windows have closed
    // unanswered before the responder exists at all.
    let late = attempt_opens_at(3) + Duration::from_millis(20);
    assert!(
        late < attempt_opens_at(RETRIES as u32),
        "the responder must still arrive inside the budget",
    );

    connect_with_late_accept(&a, &b, late)
        .await
        .expect("a responder arriving on a later attempt must still connect");

    assert_session_is_real(&a, &b).await;
}

/// Tolerating a late responder is not the same as waiting forever: with
/// no responder at all the budget is spent and the call fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_absent_responder_still_fails_inside_the_budget() {
    let a = build_node([0x55; 32]).await;
    let b = build_node([0x66; 32]).await;

    let started = Instant::now();
    let err = a
        .connect(b.local_addr(), b.public_key(), b.node_id())
        .await
        .expect_err("nobody accepted, so the handshake cannot complete");
    let elapsed = started.elapsed();

    assert!(
        format!("{err:?}").contains("handshake timeout"),
        "an unanswered handshake must report a timeout, got {err:?}",
    );
    // Every window plus every inter-attempt sleep, with slack for a
    // loaded runner — the point is that it is BOUNDED by the config.
    let budget = attempt_opens_at(RETRIES as u32) + WINDOW;
    assert!(
        elapsed < budget * 3,
        "the failure must land inside the configured budget, took {elapsed:?} (budget {budget:?})",
    );
}

/// The per-source handshake budget the responder paces to, read from
/// the responder itself rather than mirrored: a mirrored copy makes a
/// budget change surface as an off-by-N counter mismatch in an
/// unrelated-looking assertion instead of a compile error.
const RESPONDER_BURST: usize = MeshNode::RESPONDER_HANDSHAKE_BURST as usize;

/// Build a well-formed handshake packet whose body cannot decrypt —
/// exactly what another pairing's `msg1` looks like to this
/// responder (handshake flag set, NKpsk0-sized body, wrong prologue).
fn foreign_handshake_packet() -> Vec<u8> {
    let mut packet = NetHeader::handshake(48).to_bytes().to_vec();
    packet.extend_from_slice(&[0x5a; 48]);
    packet
}

/// Spray `count` foreign handshakes at `target` from one source.
///
/// `send_to` returning means the datagram reached the kernel, NOT that
/// it is already in another socket's receive queue — loopback delivery
/// is not synchronous everywhere (notably Windows). So this makes no
/// ordering promise; pair it with [`await_classified`], which waits on
/// the responder's own counters, whenever a test needs the spray to be
/// provably ahead of a later `msg1`.
async fn spray_foreign_handshakes(target: &Arc<MeshNode>, count: usize) {
    let sprayer = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind sprayer");
    let packet = foreign_handshake_packet();
    for _ in 0..count {
        sprayer
            .send_to(&packet, target.local_addr())
            .await
            .expect("spray a foreign handshake");
    }
}

/// Block until `node`'s responder has classified at least `count`
/// handshake datagrams — drained (read, did not decrypt) or paced
/// (dropped before Noise).
///
/// This is the synchronisation point that lets the tests below assert
/// exact counts: it turns "sprayed, therefore surely already queued"
/// into "the responder says it has seen them", which is the same claim
/// the assertions rest on and is actually observable.
async fn await_classified(node: &Arc<MeshNode>, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let seen = node.responder_handshakes_drained() + node.responder_handshakes_paced();
        if seen >= count as u64 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the responder classified only {seen} of the {count} sprayed handshakes",
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Handshake datagrams that belong to a DIFFERENT pairing must not
/// consume the responder's attempt budget.
///
/// This is the other half of the retransmit design. Because the
/// initiator retransmits identical `msg1` copies and `accept()` is
/// one-shot, a slow responder answers copy 1 and leaves the rest
/// parked on its socket; the node's next `accept()` reads them and
/// they cannot decrypt under the new pairing's prologue. Charging
/// each one an attempt let a handful of stale copies exhaust
/// `handshake_retries` in milliseconds — `accept()` returned `Err`
/// while the real initiator was still retransmitting into a node
/// with no responder, and the initiator reported `handshake timeout`
/// after its full budget. Observed in CI as a topology-setup flake.
///
/// The drain counter — not just a successful connect — is the
/// assertion: it proves the responder actually read and discarded
/// every sprayed copy, so the test cannot pass vacuously by the junk
/// never reaching the responder's recv loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreign_handshakes_do_not_consume_the_responder_budget() {
    let a = build_node([0x77; 32]).await;
    let b = build_node([0x88; 32]).await;

    // One more copy than `RETRIES`, so a budget-consuming responder
    // cannot survive it; still inside the per-source pacing budget,
    // so every copy reaches `read_message`.
    let sprayed = RETRIES + 1;
    assert!(
        sprayed <= RESPONDER_BURST,
        "the drain path, not the pacer, must be what handles these",
    );

    // Order the spray ahead of the initiator's `msg1` by construction
    // rather than by hoping UDP does it: start the responder, spray,
    // and wait on ITS counters before the initiator sends anything.
    let responder = b.clone();
    let initiator_id = a.node_id();
    let accept = tokio::spawn(async move { responder.accept(initiator_id).await });

    spray_foreign_handshakes(&b, sprayed).await;
    await_classified(&b, sprayed).await;

    let connect = a.connect(b.local_addr(), b.public_key(), b.node_id()).await;
    let accepted = accept.await.expect("accept task panicked");
    assert!(
        connect.is_ok() && accepted.is_ok(),
        "queued foreign handshakes must be drained, not counted: \
         connect={connect:?} accept={accepted:?}",
    );

    assert_eq!(
        b.responder_handshakes_drained(),
        sprayed as u64,
        "the responder must have read and discarded every sprayed copy",
    );
    assert_eq!(
        b.responder_handshakes_paced(),
        0,
        "nothing was over budget — the pacer must not have been involved",
    );

    assert_session_is_real(&a, &b).await;
}

/// Draining is bounded work: a source that keeps spraying has most of
/// its datagrams dropped before any Noise work, and the legitimate
/// initiator still connects.
///
/// Without pacing, "skip and keep waiting" would hand an off-path
/// sprayer a full Noise read per datagram for the whole deadline —
/// trading the old kill-the-accept bug for a starve-the-accept one.
///
/// The assertions are deliberately *invariants*, not an exact
/// drained/paced split. The split depends on how many wall-clock
/// pacing windows elapse while the responder is draining, and a
/// descheduled task on a loaded (llvm-cov) runner rolls the window
/// mid-loop: the budget refills, more datagrams are admitted, and an
/// `assert_eq!` on the split fails with no defect behind it —
/// reintroducing exactly the kind of flake this file exists to remove.
/// The pacer's arithmetic is pinned deterministically by
/// `handshake_pacer_rejects_floods_per_source` in the unit suite; what
/// belongs here is the behaviour: every datagram is accounted for,
/// pacing engaged, and the initiator got through anyway.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_one_source_handshake_flood_is_paced_and_does_not_starve_the_initiator() {
    let a = build_node([0x99; 32]).await;
    let b = build_node([0xaa; 32]).await;

    // Several times the per-window budget, so `paced > 0` survives
    // even if the responder stalls long enough to roll the window a
    // few times mid-drain.
    let flood = RESPONDER_BURST * 12;

    let responder = b.clone();
    let initiator_id = a.node_id();
    let accept = tokio::spawn(async move { responder.accept(initiator_id).await });

    spray_foreign_handshakes(&b, flood).await;
    await_classified(&b, flood).await;

    // Snapshot before the initiator adds traffic of its own.
    let drained = b.responder_handshakes_drained();
    let paced = b.responder_handshakes_paced();
    assert_eq!(
        drained + paced,
        flood as u64,
        "every sprayed datagram must be accounted for as drained or paced",
    );
    assert!(
        paced > 0,
        "a flood this far over budget must have been paced ({drained} drained, \
         {paced} paced of {flood})",
    );
    assert!(
        drained > 0,
        "pacing must not be so eager that nothing reaches Noise at all",
    );

    let connect = a.connect(b.local_addr(), b.public_key(), b.node_id()).await;
    let accepted = accept.await.expect("accept task panicked");
    assert!(
        connect.is_ok() && accepted.is_ok(),
        "a paced flood must not stop a legitimate initiator: \
         connect={connect:?} accept={accepted:?}",
    );

    assert_session_is_real(&a, &b).await;
}

/// A concurrent `accept()` must not destroy a `connect()`'s reply.
///
/// Pre-`start()` there is no dispatch loop, so `accept()`'s responder
/// and `connect()`'s initiator both poll the node's one socket — and
/// tokio hands each datagram to exactly one waiter. The responder sees
/// the peer's `msg2` as a handshake datagram that does not decrypt
/// under the pairing it is accepting, which is precisely the shape it
/// now drains. Draining it does not merely fail to help: that datagram
/// is the only copy, and because the drain loop no longer backs off
/// between datagrams it is well placed to swallow every retransmit
/// too, so the initiator times out against a peer that answered every
/// single time.
///
/// The hub below accepts a peer that never arrives, so its responder
/// camps on the shared socket for the whole budget while the hub's own
/// `connect()` runs. The responder is given a head start on purpose so
/// it is deterministically the one that reads the reply — without it
/// the two racing `recv_from`s make the witness a coin flip. The
/// connect must complete anyway.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrent_accept_does_not_swallow_a_connects_reply() {
    let hub = build_node([0x21; 32]).await;
    let peer = build_node([0x23; 32]).await;

    // Nobody will ever send this node's msg1, so the hub's responder
    // stays in its drain loop for the accept's entire budget.
    let absent_peer = 0x0000_dead_beef_u64;

    let hub_id = hub.node_id();
    let responder = peer.clone();
    let peer_accept = tokio::spawn(async move { responder.accept(hub_id).await });

    // Its own task, and first on the socket: the accept must be the
    // consumer that wins `msg2`, or the test proves nothing.
    let camper = hub.clone();
    let accept_task = tokio::spawn(async move { camper.accept(absent_peer).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let connected = hub
        .connect(peer.local_addr(), peer.public_key(), peer.node_id())
        .await;
    let accepted = accept_task.await.expect("accept task panicked");

    assert!(
        accepted.is_err(),
        "the peer that never arrives cannot be accepted, got {accepted:?}",
    );
    connected.expect("a concurrent accept must not swallow the connect's msg2");
    peer_accept
        .await
        .expect("peer accept task panicked")
        .expect("the peer's side of the handshake must complete");

    assert_session_is_real(&hub, &peer).await;
}

/// The diagnosis must survive the attempts that follow it.
///
/// A responder's retry budget is its own, not the initiator's, so a
/// misconfigured peer can fall silent while the responder still has
/// attempts to burn. Every one of those later attempts sees an empty
/// wire and times out with nothing to report — so if the rejection is
/// per-attempt state, the operator gets a bare `handshake timeout` for
/// a key mismatch that WAS diagnosed, three attempts ago, and thrown
/// away.
///
/// One foreign handshake, delivered early and never repeated, is the
/// smallest shape of that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decrypt_failure_survives_the_silent_attempts_that_follow_it() {
    let responder = build_node([0xee; 32]).await;
    // A peer that never actually shows up, so nothing but the single
    // foreign datagram below ever reaches the responder.
    let absent_peer = 0x0bad_0bad_0bad_0badu64;

    let node = responder.clone();
    let accept = tokio::spawn(async move { node.accept(absent_peer).await });

    spray_foreign_handshakes(&responder, 1).await;
    await_classified(&responder, 1).await;
    assert!(
        !accept.is_finished(),
        "the rejection must land while the responder still has attempts left, \
         or this witness proves nothing",
    );

    let err = accept
        .await
        .expect("accept task panicked")
        .expect_err("nobody completed a handshake");
    let text = format!("{err:?}");
    assert!(
        text.contains("did not decrypt"),
        "a rejection from an earlier attempt must still name the cause, got {text}",
    );
}

/// Draining must not swallow the diagnosis. A real initiator with the
/// wrong PSK is indistinguishable from a stale foreign `msg1` at this
/// layer, so it is drained too — but the responder's error names the
/// decrypt failure instead of reporting a bare timeout, which is the
/// only signal an operator has that the key exchange itself failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_psk_initiator_is_reported_as_a_decrypt_failure_not_a_bare_timeout() {
    let responder = build_node([0xbb; 32]).await;
    let stranger = build_node_with_config([0xcc; 32], config_with_psk([0x11u8; 32])).await;

    let r = responder.clone();
    let stranger_id = stranger.node_id();
    let accept = tokio::spawn(async move { r.accept(stranger_id).await });

    // Fails on both sides by construction: the responder cannot read
    // a msg1 keyed with a different PSK, so it never answers.
    let _ = stranger
        .connect(
            responder.local_addr(),
            responder.public_key(),
            responder.node_id(),
        )
        .await
        .expect_err("a PSK mismatch cannot produce a session");

    let err = accept
        .await
        .expect("accept task panicked")
        .expect_err("the responder cannot complete a mismatched handshake");
    let text = format!("{err:?}");
    assert!(
        text.contains("did not decrypt"),
        "the failure must name the decrypt failure, got {text}",
    );
    assert!(
        responder.responder_handshakes_drained() > 0,
        "the mismatched msg1 must have been read and drained",
    );
}

/// The handshake datagram that `target` gets, or the one it sends.
#[derive(Clone, Copy, PartialEq)]
enum Message {
    Msg1,
    Msg2,
}

/// A link to `target`, and the handshake datagrams it saw, lost ones too.
struct Link {
    /// Where the initiator finds `target`.
    seen: SocketAddr,
    target: SocketAddr,
    faces_target: Arc<tokio::net::UdpSocket>,
    msg1: Arc<parking_lot::Mutex<Vec<Vec<u8>>>>,
    msg2: Arc<parking_lot::Mutex<Vec<Vec<u8>>>>,
}

impl Link {
    fn msg2_count(&self) -> usize {
        self.msg2.lock().len()
    }

    /// Send the first `msg1` to `target` once more, as anyone could who saw
    /// it. Returns how many `msg2` came back.
    async fn replay_msg1(&self) -> usize {
        // Longer than two copies of one msg2 are kept apart.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let before = self.msg2_count();
        let msg1 = self.msg1.lock()[0].clone();
        self.faces_target.send_to(&msg1, self.target).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.msg2_count() - before
    }
}

/// A link to `target` that loses the first `msg1` and the first `msg2`.
/// Returns where the initiator finds `target`.
async fn link_that_loses_each_first_handshake(
    initiator: SocketAddr,
    target: SocketAddr,
) -> SocketAddr {
    let link = link_that_loses(initiator, target, |_, earlier| earlier == 0);
    link.await.seen
}

/// A link to `target`. `loses` says whether it loses a handshake datagram,
/// by what it is and how many of those came before it.
async fn link_that_loses(
    initiator: SocketAddr,
    target: SocketAddr,
    loses: impl Fn(Message, usize) -> bool + Clone + Send + 'static,
) -> Link {
    let bind = async || Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let (faces_initiator, faces_target) = (bind().await, bind().await);
    let link = Link {
        seen: faces_initiator.local_addr().unwrap(),
        target,
        faces_target: faces_target.clone(),
        msg1: Arc::default(),
        msg2: Arc::default(),
    };
    for (from, to, dest, message, log) in [
        (
            faces_initiator.clone(),
            faces_target.clone(),
            target,
            Message::Msg1,
            link.msg1.clone(),
        ),
        (
            faces_target,
            faces_initiator,
            initiator,
            Message::Msg2,
            link.msg2.clone(),
        ),
    ] {
        let loses = loses.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                let Ok((n, _)) = from.recv_from(&mut buf).await else {
                    continue;
                };
                let handshake =
                    NetHeader::from_bytes(&buf[..n]).is_some_and(|h| h.flags.is_handshake());
                if handshake {
                    let earlier = {
                        let mut log = log.lock();
                        log.push(buf[..n].to_vec());
                        log.len() - 1
                    };
                    if loses(message, earlier) {
                        continue;
                    }
                }
                let _ = to.send_to(&buf[..n], dest).await;
            }
        });
    }
    link
}

/// One long attempt, so that only resending within it can connect in time.
fn one_long_attempt() -> MeshNodeConfig {
    test_config().with_handshake(1, Duration::from_secs(10))
}

/// `accept()` returned when it had sent its `msg2`, and nothing on the node
/// answered after that: a lost `msg2` left the responder connected and the
/// initiator failing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_started_responder_says_a_lost_msg2_again() {
    let a = build_node_with_config([0xA1; 32], one_long_attempt()).await;
    let b = build_node_with_config([0xB1; 32], one_long_attempt()).await;
    let a_seen = link_that_loses_each_first_handshake(b.local_addr(), a.local_addr()).await;
    let accepting = {
        let (a, b_id) = (a.clone(), b.node_id());
        tokio::spawn(async move {
            a.accept(b_id).await.expect("accept");
            a.start();
        })
    };
    let started = Instant::now();
    b.connect(a_seen, a.public_key(), a.node_id())
        .await
        .expect("a lost msg1 and a lost msg2 are both repaired");
    assert!(started.elapsed() < Duration::from_secs(5));
    accepting.await.unwrap();
    b.start();
    assert_session_is_real(&a, &b).await;
}

/// A peer may be set to dial for longer than the responder would itself. As
/// long as it asks, it is answered: the link is down for longer than the
/// responder waits for a silent peer. Both before `start()` and after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_dials_for_longer_than_the_responder_would_is_answered() {
    /// How long the responder keeps a `msg2` that nobody asks for. More than
    /// the second between two copies of a `msg1`.
    const PATIENCE: Duration = Duration::from_millis(1_500);
    const DOWN: Duration = Duration::from_secs(3);
    let answered = async |seed: u8, start: bool| {
        let short = test_config()
            .with_handshake(1, Duration::from_secs(1))
            .with_session_timeout(PATIENCE);
        let a = build_node_with_config([seed; 32], short).await;
        let b = build_node_with_config([seed + 1; 32], one_long_attempt()).await;
        let up_at = Instant::now() + DOWN;
        let loses = move |message, _| message == Message::Msg2 && Instant::now() < up_at;
        let link = link_that_loses(b.local_addr(), a.local_addr(), loses).await;
        let accepting = {
            let (a, b_id) = (a.clone(), b.node_id());
            tokio::spawn(async move {
                a.accept(b_id).await.expect("accept");
                if start {
                    a.start();
                }
            })
        };
        b.connect(link.seen, a.public_key(), a.node_id())
            .await
            .expect("the responder still holds the session, and says so");
        assert!(Instant::now() > up_at);
        accepting.await.unwrap();
        assert_session_is_real(&a, &b).await;
    };
    tokio::join!(answered(0xD1, false), answered(0xD3, true));
}

/// Once the peer has used the session it has the `msg2`, and nobody who
/// repeats its `msg1` gets another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_msg2_is_not_said_again_to_a_peer_that_used_the_session() {
    let a = build_node([0xD5; 32]).await;
    let b = build_node([0xD6; 32]).await;
    let link = link_that_loses(b.local_addr(), a.local_addr(), |_, _| false).await;
    let accepting = {
        let (a, b_id) = (a.clone(), b.node_id());
        tokio::spawn(async move { a.accept(b_id).await })
    };
    b.connect(link.seen, a.public_key(), a.node_id())
        .await
        .expect("connect");
    accepting.await.unwrap().expect("accept");
    assert_eq!(link.replay_msg1().await, 1, "b may not have heard it");
    assert_session_is_real(&a, &b).await;
    assert_eq!(link.replay_msg1().await, 0, "b has shown that it did");
}

/// The same while the responder waits for its next peer and has not started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accept_for_the_next_peer_says_a_lost_msg2_again() {
    let a = build_node_with_config([0xA2; 32], one_long_attempt()).await;
    let b = build_node_with_config([0xB2; 32], one_long_attempt()).await;
    let c = build_node_with_config([0xC2; 32], one_long_attempt()).await;
    let a_seen = link_that_loses_each_first_handshake(b.local_addr(), a.local_addr()).await;
    let accepting = {
        let (a, b_id, c_id) = (a.clone(), b.node_id(), c.node_id());
        tokio::spawn(async move {
            a.accept(b_id).await.expect("accept b");
            a.accept(c_id).await.expect("accept c");
            a.start();
        })
    };
    b.connect(a_seen, a.public_key(), a.node_id())
        .await
        .expect("answered by the accept for c");
    c.connect(a.local_addr(), a.public_key(), a.node_id())
        .await
        .expect("c connects as usual");
    accepting.await.unwrap();
    b.start();
    c.start();
    assert_session_is_real(&a, &b).await;
}

/// The same when the responder does nothing at all after its `accept()`: it
/// has not started, and accepts nobody else. An `accept()` that is given up
/// in between changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_responder_that_has_not_started_says_a_lost_msg2_again() {
    for (seed, give_up_an_accept) in [(0xA3, false), (0xA4, true)] {
        let a = build_node_with_config([seed; 32], one_long_attempt()).await;
        let b = build_node_with_config([seed + 0x10; 32], one_long_attempt()).await;
        let a_seen = link_that_loses_each_first_handshake(b.local_addr(), a.local_addr()).await;
        let accepting = {
            let (a, b_id) = (a.clone(), b.node_id());
            tokio::spawn(async move {
                a.accept(b_id).await.expect("accept");
                if give_up_an_accept {
                    let nobody = a.accept(0x0000_dead_beef);
                    tokio::time::timeout(Duration::from_millis(20), nobody)
                        .await
                        .expect_err("nobody else connects");
                }
            })
        };
        let started = Instant::now();
        b.connect(a_seen, a.public_key(), a.node_id())
            .await
            .expect("the idle responder repeats its msg2");
        assert!(started.elapsed() < Duration::from_secs(5));
        accepting.await.unwrap();
        assert_session_is_real(&a, &b).await;
    }
}

/// The same while the responder waits for an answer to its own `connect()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connect_to_the_next_peer_says_a_lost_msg2_again() {
    let a = build_node_with_config([0xA5; 32], one_long_attempt()).await;
    let b = build_node_with_config([0xB5; 32], one_long_attempt()).await;
    let silent = build_node_with_config([0xC5; 32], one_long_attempt()).await;
    let a_seen = link_that_loses_each_first_handshake(b.local_addr(), a.local_addr()).await;
    let busy = {
        let (a, b_id, silent) = (a.clone(), b.node_id(), silent.clone());
        tokio::spawn(async move {
            a.accept(b_id).await.expect("accept b");
            a.connect(silent.local_addr(), silent.public_key(), silent.node_id())
                .await
        })
    };
    let started = Instant::now();
    b.connect(a_seen, a.public_key(), a.node_id())
        .await
        .expect("answered by the connect to the silent peer");
    assert!(started.elapsed() < Duration::from_secs(5));
    busy.abort();
    let _ = busy.await;
    assert_session_is_real(&a, &b).await;
}

/// Send the events `numbers` from `from` to `to`.
async fn send_events(from: &Arc<MeshNode>, to: &Arc<MeshNode>, numbers: std::ops::Range<u64>) {
    for n in numbers {
        let event = InternalEvent::from_value(serde_json::json!({ "n": n }), n, 0);
        let batch = Batch::new(0, vec![event], n);
        from.send_to_peer(to.local_addr(), &batch)
            .await
            .expect("send");
    }
}

/// `node` receives the events up to `sent`, each of them once and in order.
async fn assert_receives_events(node: &Arc<MeshNode>, sent: u64) {
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while got.len() < sent as usize && Instant::now() < deadline {
        for shard in 0..node.received_shards().expect("a mesh reports its shards") {
            let polled = node.poll_shard(shard, None, 64).await.expect("poll");
            got.extend(polled.events.into_iter().map(|e| e.raw));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let sent: Vec<_> = (0..sent).map(|n| format!("{{\"n\":{n}}}")).collect();
    assert_eq!(got, sent);
}

/// What peers send between `accept()` and `start()` reaches the node once it
/// starts, in order. The sender never starts, so nothing here is sent twice:
/// a datagram lost in between would be missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_arrives_between_accept_and_start_is_received_in_order() {
    let a = build_node([0xA6; 32]).await;
    let b = build_node([0xB6; 32]).await;
    connect_with_late_accept(&b, &a, Duration::ZERO)
        .await
        .expect("connect");
    send_events(&b, &a, 0..20).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    a.start();
    assert_receives_events(&a, 20).await;
}

/// The same for what a connected peer sends before, while and after the node
/// accepts another one, or connects to it. Also with the batched receive loop,
/// which only Linux has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_arrives_during_the_next_accept_or_connect_is_received_in_order() {
    for (seed, connects, batched) in [
        (0x51, false, false),
        (0x54, true, false),
        (0x5A, false, true),
    ] {
        let config = one_long_attempt();
        #[cfg(feature = "batched-ingress")]
        let config = config.with_batched_ingress(batched);
        #[cfg(not(feature = "batched-ingress"))]
        if batched {
            continue;
        }
        let a = build_node_with_config([seed; 32], config).await;
        let b = build_node_with_config([seed + 1; 32], one_long_attempt()).await;
        let c = build_node_with_config([seed + 2; 32], one_long_attempt()).await;
        connect_with_late_accept(&b, &a, Duration::ZERO)
            .await
            .expect("b connects");
        let settle = || tokio::time::sleep(Duration::from_millis(50));
        send_events(&b, &a, 0..10).await;
        settle().await;
        let handshake = {
            let (a, c) = (a.clone(), c.clone());
            tokio::spawn(async move {
                if connects {
                    a.connect(c.local_addr(), c.public_key(), c.node_id())
                        .await
                        .map(drop)
                } else {
                    a.accept(c.node_id()).await.map(drop)
                }
            })
        };
        settle().await;
        send_events(&b, &a, 10..20).await;
        settle().await;
        assert!(!handshake.is_finished(), "c has done nothing yet");
        if connects {
            c.accept(a.node_id()).await.expect("c accepts");
        } else {
            c.connect(a.local_addr(), a.public_key(), a.node_id())
                .await
                .expect("c connects");
        }
        handshake.await.unwrap().expect("a's side");
        send_events(&b, &a, 20..30).await;
        settle().await;
        a.start();
        assert_receives_events(&a, 30).await;
    }
}

/// An `accept()` that reads the `msg1` of a peer it does not wait for leaves
/// it for the `accept()` that does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_msg1_that_an_accept_for_another_peer_read_is_kept_for_its_own() {
    let a = build_node_with_config([0x57; 32], one_long_attempt()).await;
    let c = build_node_with_config([0x58; 32], one_long_attempt()).await;
    let connecting = {
        let (a, c) = (a.clone(), c.clone());
        tokio::spawn(async move {
            c.connect(a.local_addr(), a.public_key(), a.node_id())
                .await
                .map(|_| Instant::now())
        })
    };
    // Until after the resends at 250 ms and 750 ms. The next is at 1,750 ms.
    let nobody = a.accept(0x0000_dead_beef);
    tokio::time::timeout(Duration::from_millis(900), nobody)
        .await
        .expect_err("nobody else connects");
    assert!(a.responder_handshakes_drained() > 0, "it read c's msg1");
    let accepting = Instant::now();
    a.accept(c.node_id()).await.expect("accept c");
    let connected = connecting.await.unwrap().expect("c connects");
    assert!(
        connected.duration_since(accepting) < Duration::from_millis(500),
        "answered from what had arrived, not from the next resend",
    );
    assert_session_is_real(&a, &c).await;
}

/// A `msg1` that arrives while nobody accepts is answered by the `accept()`
/// for it, however late, also after an earlier peer's `accept()` returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_msg1_that_arrives_between_two_accepts_is_kept_for_the_second() {
    let a = build_node_with_config([0xA7; 32], one_long_attempt()).await;
    let b = build_node_with_config([0xB7; 32], one_long_attempt()).await;
    let c = build_node_with_config([0xC7; 32], one_long_attempt()).await;
    connect_with_late_accept(&b, &a, Duration::ZERO)
        .await
        .expect("b connects");
    let connecting = {
        let (a, c) = (a.clone(), c.clone());
        tokio::spawn(async move {
            c.connect(a.local_addr(), a.public_key(), a.node_id())
                .await
                .map(|_| Instant::now())
        })
    };
    // After the resends at 250 ms and 750 ms. The next is at 1,750 ms.
    tokio::time::sleep(Duration::from_millis(900)).await;
    let accepting = Instant::now();
    a.accept(c.node_id()).await.expect("accept c");
    let connected = connecting.await.unwrap().expect("c connects");
    assert!(
        connected.duration_since(accepting) < Duration::from_millis(500),
        "answered from what had arrived, not from the next resend",
    );
    assert_session_is_real(&a, &c).await;
}
