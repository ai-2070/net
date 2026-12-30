// SPDX-License-Identifier: MIT OR Apache-2.0
//! Real UDP calls with deliberately incomplete replies. Session eviction and
//! credit exhaustion are injected at the owning table/window, not mocked RPCs.
use super::*;
use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
use crate::adapter::net::behavior::org_admission::OrgAdmission;
use crate::adapter::net::cortex::{
    encode_rpc_route, rpc::fragments::InboundFragments, EventMeta, RpcContext, RpcHandler,
    RpcHandlerError, RpcInboundEvent, RpcResponsePayload, RpcStatus, DISPATCH_RPC_REQUEST,
    DISPATCH_RPC_RESPONSE, HEADER_NRPC_HANDLER_RAN,
};
use crate::adapter::net::mesh_rpc::{CallOptions, RpcError};
use crate::adapter::net::session::TxAdmit;
use crate::adapter::net::DEFAULT_STREAM_WINDOW_BYTES;
use std::sync::atomic::{AtomicUsize, Ordering};

/// How long a call may take to reach its handler. A liveness wait, not the
/// property under test: 1 s timed out on a loaded CI runner.
const HANDLER_ENTRY_WAIT: Duration = Duration::from_secs(5);

async fn connected_pair(start: bool) -> (Arc<MeshNode>, Arc<MeshNode>) {
    connected_pair_with(start, |config| config).await
}

async fn connected_pair_with(
    start: bool,
    configure: impl Fn(MeshNodeConfig) -> MeshNodeConfig,
) -> (Arc<MeshNode>, Arc<MeshNode>) {
    let node = || {
        let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
            .with_heartbeat_interval(Duration::from_millis(200))
            .with_session_timeout(Duration::from_secs(5));
        let config = configure(config);
        async { Arc::new((MeshNode::new(EntityKeypair::generate(), config).await).unwrap()) }
    };
    let caller = node().await;
    let server = node().await;
    let accept = {
        let server = server.clone();
        let caller_id = caller.node_id();
        tokio::spawn(async move { server.accept(caller_id).await.unwrap() })
    };
    caller
        .connect(server.local_addr(), server.public_key(), server.node_id())
        .await
        .unwrap();
    accept.await.unwrap();
    if start {
        caller.start();
        server.start();
    }
    (caller, server)
}

struct PausedHandler {
    entered: tokio::sync::mpsc::UnboundedSender<u64>,
    release: Arc<tokio::sync::Notify>,
    calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl RpcHandler for PausedHandler {
    async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.send(ctx.call_id).unwrap();
        self.release.notified().await;
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: Bytes::new(),
        })
    }
}

/// Publish up to `limit` fragments of a 22 000-byte response for `call_id`,
/// in order, over the real reply path (stream 0xF123).
/// `send_first_fragment` is `limit == 1`; the delayed-duplicate correlation
/// sends the complete transfer.
async fn send_response_fragments(server: &MeshNode, caller: &MeshNode, call_id: u64, limit: usize) {
    let channel = ChannelName::new(&format!(
        "partial.replies.{:016x}",
        caller.identity.entity_id().origin_hash()
    ))
    .unwrap();
    let mut frame = EventMeta::new(
        DISPATCH_RPC_RESPONSE,
        0,
        server.identity.entity_id().origin_hash(),
        call_id,
        0,
    )
    .to_bytes()
    .to_vec();
    encode_rpc_route(&mut frame, channel.hash());
    RpcResponsePayload {
        status: RpcStatus::Ok,
        headers: vec![],
        body: Bytes::from(vec![b'x'; 22_000]),
    }
    .encode_into(&mut frame);
    let pieces = net_wire::rpc_fragment::split(Bytes::from(frame), server.next_rpc_item()).unwrap();
    for piece in pieces.into_iter().take(limit) {
        assert!(matches!(
            server
                .try_publish_to_peer_bound(
                    caller.node_id(),
                    channel.hash(),
                    0xF123,
                    true,
                    &[piece],
                    server.peer_session_id(caller.node_id()),
                )
                .await,
            PeerPublishOutcome::Sent
        ));
    }
}

async fn send_first_fragment(server: &MeshNode, caller: &MeshNode, call_id: u64) {
    send_response_fragments(server, caller, call_id, 1).await;
}

#[derive(Clone, Copy)]
enum End {
    Deadline,
    Drop,
    DropDuringPublish,
    Cancel,
    SessionEviction,
    SessionRetirement,
    Shutdown,
}

async fn partial_call_cleanup(end: End) {
    let (caller, server) = connected_pair(true).await;
    let (entered, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc(
            "partial",
            Arc::new(PausedHandler {
                entered,
                release: release.clone(),
                calls: calls.clone(),
            }),
        )
        .unwrap();
    if matches!(end, End::DropDuringPublish) {
        // Drop the call future INSIDE its request-publish await — the gap
        // between `register_large` and the `UnaryCallGuard` — with fragment
        // state already attached. The same `(1, 22_007) -> (0, 0)`
        // leak-vs-release transition the other ends assert proves the
        // pre-publish cleanup; without the guard installed before the
        // publish, the entry and its 22 007 budget bytes strand forever.
        let request_stream = MeshNode::publish_stream_id(&ChannelId::new(
            ChannelName::new("partial.requests").unwrap(),
        ));
        let arrived = caller.arm_publish_park(request_stream);
        let call = {
            let caller = caller.clone();
            let server_id = server.node_id();
            tokio::spawn(async move {
                caller
                    .call(server_id, "partial", Bytes::new(), CallOptions::default())
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(2), arrived.notified())
            .await
            .expect("call must park inside its publish await");
        let pending = caller.rpc_client_pending_arc();
        assert_eq!(
            pending.retained_for_test(),
            (1, 0),
            "the pending entry is registered before the publish runs"
        );
        let ids = pending.unary_call_ids_for_test();
        assert_eq!(ids.len(), 1, "exactly the parked call is pending");
        let call_id = ids[0];
        send_first_fragment(&server, &caller, call_id).await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while pending.retained_for_test().1 == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first fragment must reach real reply dispatcher");
        assert_eq!(
            pending.retained_for_test(),
            (1, 22_007),
            "fragment state hangs off the still-pending call"
        );
        assert!(!call.is_finished(), "the call is parked mid-publish");
        caller.disarm_publish_park();
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        assert_eq!(
            pending.retained_for_test(),
            (0, 0),
            "drop during publish must release the pending entry and all fragment storage"
        );
        release.notify_one();
        caller.shutdown().await.unwrap();
        server.shutdown().await.unwrap();
        assert_eq!(pending.retained_for_test(), (0, 0));
        return;
    }
    let token = caller.reserve_cancel_token();
    let call = {
        let caller = caller.clone();
        let server_id = server.node_id();
        tokio::spawn(async move {
            caller
                .call(
                    server_id,
                    "partial",
                    Bytes::new(),
                    CallOptions {
                        deadline: matches!(end, End::Deadline)
                            .then(|| Instant::now() + Duration::from_secs(2)),
                        cancel_token: matches!(end, End::Cancel).then_some(token),
                        ..Default::default()
                    },
                )
                .await
        })
    };
    let call_id = tokio::time::timeout(HANDLER_ENTRY_WAIT, entered_rx.recv())
        .await
        .unwrap()
        .unwrap();
    send_first_fragment(&server, &caller, call_id).await;
    let pending = caller.rpc_client_pending_arc();
    tokio::time::timeout(Duration::from_secs(1), async {
        while pending.retained_for_test().1 == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first fragment must reach real reply dispatcher");
    assert_eq!(pending.retained_for_test(), (1, 22_007));
    assert!(
        !call.is_finished(),
        "a partial reply must not complete a call"
    );
    match end {
        End::Deadline => {
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(3), call)
                    .await
                    .unwrap()
                    .unwrap(),
                Err(RpcError::Timeout { .. })
            ));
        }
        End::Drop => {
            call.abort();
            assert!(call.await.unwrap_err().is_cancelled());
        }
        End::Cancel => {
            caller.cancel_registry().cancel(token);
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), call)
                    .await
                    .unwrap()
                    .unwrap(),
                Err(RpcError::Cancelled)
            ));
        }
        End::DropDuringPublish => unreachable!("handled above"),
        End::SessionEviction | End::SessionRetirement | End::Shutdown => {
            // Deterministic session-table eviction: exercise the live call's
            // retirement watcher without relying on heartbeat timing.
            match end {
                End::SessionEviction => {
                    assert!(caller.peers.remove(&server.node_id()).is_some());
                }
                End::SessionRetirement => caller
                    .peers
                    .get(&server.node_id())
                    .unwrap()
                    .session
                    .retire_receive_lifetime(),
                End::Shutdown => caller.shutdown().await.unwrap(),
                _ => unreachable!(),
            }
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), call)
                    .await
                    .unwrap()
                    .unwrap(),
                Err(RpcError::Transport(_))
            ));
        }
    }
    assert_eq!(
        pending.retained_for_test(),
        (0, 0),
        "all fragment storage must be released"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no handler retry");
    // A delayed duplicate cannot recreate a retired pending entry. The
    // duplicate has no state effect to wait on — that IS the property — so
    // its processing is correlated through a LIVE control call on the same
    // reply stream (review finding 17). The control call is registered
    // FIRST, so no later registration can sweep state the duplicate
    // creates; then the duplicate; then the control's completing fragment
    // transfer — all on stream 0xF123 in publish order. The control call
    // resolving with its reassembled 22 000-byte body is the real reply
    // dispatcher having processed everything ahead of it, duplicate
    // included, so the final (0, 0) is observed AFTER the duplicate was
    // processed rather than vacuously before it.
    if matches!(end, End::Deadline | End::Drop | End::Cancel) {
        let control = {
            let caller = caller.clone();
            let server_id = server.node_id();
            tokio::spawn(async move {
                caller
                    .call(server_id, "partial", Bytes::new(), CallOptions::default())
                    .await
            })
        };
        let control_id = tokio::time::timeout(HANDLER_ENTRY_WAIT, entered_rx.recv())
            .await
            .expect("control call must reach the handler")
            .expect("handler reports its call id");
        send_first_fragment(&server, &caller, call_id).await;
        send_response_fragments(&server, &caller, control_id, usize::MAX).await;
        let reply = tokio::time::timeout(Duration::from_secs(3), control)
            .await
            .expect("control response must be processed in-window")
            .unwrap()
            .expect("control call must complete");
        assert_eq!(
            reply.body.len(),
            22_000,
            "the control must ride the real fragment path"
        );
        assert_eq!(
            pending.retained_for_test(),
            (0, 0),
            "a delayed duplicate must not recreate a retired pending entry"
        );
    }
    release.notify_one();
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(pending.retained_for_test(), (0, 0));
}

#[tokio::test]
async fn partial_response_deadline_releases_real_call_storage() {
    partial_call_cleanup(End::Deadline).await;
}
#[tokio::test]
async fn partial_response_dropped_future_releases_real_call_storage() {
    partial_call_cleanup(End::Drop).await;
}
#[tokio::test]
async fn partial_response_drop_during_publish_releases_real_call_storage() {
    partial_call_cleanup(End::DropDuringPublish).await;
}
#[tokio::test]
async fn partial_response_cancel_token_releases_real_call_storage() {
    partial_call_cleanup(End::Cancel).await;
}
#[tokio::test]
async fn partial_response_session_eviction_releases_call_without_deadline() {
    partial_call_cleanup(End::SessionEviction).await;
}

#[tokio::test]
async fn partial_response_retired_session_releases_call_without_deadline() {
    partial_call_cleanup(End::SessionRetirement).await;
}

#[tokio::test]
async fn partial_response_node_shutdown_releases_call_without_deadline() {
    partial_call_cleanup(End::Shutdown).await;
}

/// A call with no deadline on a node already shut down ends rather than
/// waiting for a pass that will not run again.
#[tokio::test]
async fn a_call_after_shutdown_ends_without_a_deadline() {
    let (caller, server) = connected_pair(true).await;
    let (entered, _entered_rx) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    release.notify_one();
    let _serve = server
        .serve_rpc(
            "late",
            Arc::new(PausedHandler {
                entered,
                release,
                calls: Arc::default(),
            }),
        )
        .unwrap();
    let call = || {
        tokio::time::timeout(
            Duration::from_secs(5),
            caller.call(
                server.node_id(),
                "late",
                Bytes::new(),
                CallOptions::default(),
            ),
        )
    };
    // Subscribed to the reply channel, so the next call gets as far as
    // waiting for its reply; nothing releases that one's handler.
    call().await.expect("in time").expect("the first call");
    caller.shutdown().await.unwrap();
    assert!(call().await.expect("the call must end").is_err());
    assert_eq!(caller.rpc_client_pending_arc().retained_for_test(), (0, 0));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn fragment_credit_stall_is_bounded_and_credit_can_be_reused() {
    // No receive loops: peer credit cannot be replenished by the network.
    let (sender, receiver) = connected_pair(false).await;
    let session = sender
        .peers
        .get(&receiver.node_id())
        .unwrap()
        .session
        .clone();
    const STREAM: u64 = 0xF124;
    session.open_stream_with(STREAM, true, 1);
    let reservation = match session.try_acquire_tx_credit_guard(STREAM, DEFAULT_STREAM_WINDOW_BYTES)
    {
        TxAdmit::Acquired { guard, .. } => guard,
        _ => panic!("fresh stream must have its full window"),
    };
    let event = Bytes::from_static(b"bounded fragment send");
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        sender.try_publish_to_peer_bound(
            receiver.node_id(),
            1,
            STREAM,
            true,
            std::slice::from_ref(&event),
            Some(session.session_id()),
        ),
    )
    .await
    .expect("credit stall must be bounded");
    assert!(matches!(result, PeerPublishOutcome::SendFailed(_)));
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "must wait for credit, not fail immediately"
    );
    drop(reservation);
    assert!(matches!(
        sender
            .try_publish_to_peer_bound(
                receiver.node_id(),
                1,
                STREAM,
                true,
                &[event],
                Some(session.session_id()),
            )
            .await,
        PeerPublishOutcome::Sent
    ));
}

async fn interrupted_credit_wait(retire: bool) {
    let (sender, receiver) = connected_pair(false).await;
    let session = sender
        .peers
        .get(&receiver.node_id())
        .unwrap()
        .session
        .clone();
    const STREAM: u64 = 0xF125;
    session.open_stream_with(STREAM, true, 1);
    let reservation = match session.try_acquire_tx_credit_guard(STREAM, DEFAULT_STREAM_WINDOW_BYTES)
    {
        TxAdmit::Acquired { guard, .. } => guard,
        _ => panic!("fresh window"),
    };
    let events = [Bytes::from_static(b"waiting fragment")];
    let send = sender.try_publish_to_peer_bound(
        receiver.node_id(),
        1,
        STREAM,
        true,
        &events,
        Some(session.session_id()),
    );
    tokio::pin!(send);
    tokio::select! {
        _ = &mut send => panic!("send must be blocked before credit returns"),
        _ = tokio::time::sleep(Duration::from_millis(20)) => {}
    }
    if retire {
        session.retire_receive_lifetime();
    }
    // Refund after retirement too: available credit must not revive a retired
    // incarnation or allow a blocked fragment to escape the liveness fence.
    drop(reservation);
    let result = tokio::time::timeout(Duration::from_millis(300), send)
        .await
        .unwrap();
    if retire {
        assert!(matches!(result, PeerPublishOutcome::SendFailed(_)));
        assert_eq!(
            session.try_stream(STREAM).unwrap().tx_credit_remaining(),
            DEFAULT_STREAM_WINDOW_BYTES
        );
    } else {
        assert!(matches!(result, PeerPublishOutcome::Sent));
        assert!(
            session.try_stream(STREAM).unwrap().tx_credit_remaining() < DEFAULT_STREAM_WINDOW_BYTES
        );
    }
}

#[tokio::test]
async fn fragment_wait_resumes_after_credit_refund() {
    interrupted_credit_wait(false).await;
}

#[tokio::test]
async fn fragment_wait_cannot_send_after_session_retirement() {
    interrupted_credit_wait(true).await;
}

#[tokio::test]
async fn inactive_but_unretired_session_still_accepts_fragment_send() {
    let (sender, receiver) = connected_pair(false).await;
    let session = sender
        .peers
        .get(&receiver.node_id())
        .unwrap()
        .session
        .clone();
    // Advisory inactivity is not retirement; fencing it would break legitimate
    // late traffic (wire::Session's NR3 contract).
    session.deactivate();
    assert!(matches!(
        sender
            .try_publish_to_peer_bound(
                receiver.node_id(),
                1,
                0xF126,
                true,
                &[Bytes::from_static(b"still live")],
                Some(session.session_id())
            )
            .await,
        PeerPublishOutcome::Sent
    ));
}

struct SizedHandler(Arc<AtomicUsize>);
#[async_trait::async_trait]
impl RpcHandler for SizedHandler {
    async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: Bytes::from(vec![
                b'x';
                if ctx.payload.body.is_empty() {
                    22_000
                } else {
                    5
                }
            ]),
        })
    }
}

/// With every sender busy a large reply waits its turn: its handler has run,
/// and refusing it had the caller run that again. Failure-mode audit issue 140.
#[tokio::test]
async fn a_large_reply_waits_for_a_sender_without_blocking_small_replies() {
    let (caller, server) = connected_pair(true).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc("capacity", Arc::new(SizedHandler(calls.clone())))
        .unwrap();
    let held = server
        .rpc_large_response_slots
        .clone()
        .try_acquire_many_owned(MeshNode::LARGE_RESPONSE_PUMP_SLOTS as u32)
        .unwrap();
    let call = |body: &'static [u8]| {
        let (caller, to) = (caller.clone(), server.node_id());
        tokio::spawn(async move {
            let options = CallOptions::default();
            caller
                .call(to, "capacity", Bytes::from_static(body), options)
                .await
        })
    };
    let large: Vec<_> = (0..3).map(|_| call(b"")).collect();
    let small = call(b"small").await.unwrap().unwrap();
    assert_eq!(small.body.len(), 5);
    while calls.load(Ordering::SeqCst) < 4 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(large.iter().all(|call| !call.is_finished()));
    drop(held);
    for call in large {
        assert_eq!(call.await.unwrap().unwrap().body.len(), 22_000);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 4, "no handler ran twice");
    assert_eq!(server.rpc_large_response_slots.available_permits(), 8);
    assert_eq!(caller.rpc_client_pending_arc().retained_for_test(), (0, 0));
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// Use up the send window of `service`'s replies to `caller`. The returned
/// closure gives it back.
fn fill_reply_window(server: &MeshNode, caller: &MeshNode, service: &str) -> impl FnOnce() {
    let origin = caller.identity.entity_id().origin_hash();
    let channel = ChannelName::new(&format!("{service}.replies.{origin:016x}")).unwrap();
    let stream = MeshNode::publish_stream_id(&ChannelId::new(channel));
    let session = server.peers.get(&caller.node_id()).unwrap().session.clone();
    session.open_stream_with(stream, true, 1);
    // Not through the guard: it takes a sequence number as well.
    assert!(session
        .try_stream(stream)
        .unwrap()
        .try_acquire_tx_credit(DEFAULT_STREAM_WINDOW_BYTES));
    move || {
        session
            .try_stream(stream)
            .unwrap()
            .refund_tx_credit(DEFAULT_STREAM_WINDOW_BYTES);
    }
}

/// A large reply outlasts a window that is full for more than a second.
/// Failure-mode audit issue 205.
#[tokio::test]
async fn a_large_reply_waits_out_a_long_full_window() {
    let (caller, server) = connected_pair(true).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc("stalled", Arc::new(SizedHandler(calls.clone())))
        .unwrap();
    let refund = fill_reply_window(&server, &caller, "stalled");
    let refund = async {
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        refund();
    };
    let options = CallOptions::default();
    let call = caller.call(server.node_id(), "stalled", Bytes::new(), options);
    let call = tokio::time::timeout(Duration::from_secs(10), call);
    let (reply, ()) = tokio::join!(call, refund);
    let reply = reply.expect("the caller hears back").expect("the reply");
    assert_eq!(reply.body.len(), 22_000);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// A node that holds as many large replies as it may refuses the next one. The
/// refusal waits for a full window like any reply, and says that the handler
/// ran, so that nothing calls again by itself. Failure-mode audit issues 140
/// and 205.
#[tokio::test]
async fn a_refused_large_reply_is_told_to_its_caller() {
    let (caller, server) = connected_pair(true).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc("full", Arc::new(SizedHandler(calls.clone())))
        .unwrap();
    let _held = server
        .rpc_large_responses_held
        .clone()
        .try_acquire_many_owned(MeshNode::LARGE_RESPONSES_HELD_KIB as u32)
        .unwrap();
    let refund = fill_reply_window(&server, &caller, "full");
    let refund = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        refund();
    };
    let options = CallOptions::default();
    let call = caller.call(server.node_id(), "full", Bytes::new(), options);
    let call = tokio::time::timeout(Duration::from_secs(10), call);
    let (reply, ()) = tokio::join!(call, refund);
    let refused = reply.expect("the caller hears back").unwrap_err();
    let RpcError::ServerError {
        status,
        message,
        headers,
    } = refused
    else {
        panic!("a capacity refusal is a ServerError: {refused:?}");
    };
    assert_eq!(status, RpcStatus::Backpressure.to_wire());
    assert!(message.contains("sender capacity exhausted"));
    assert!(headers
        .iter()
        .any(|(name, _)| name == HEADER_NRPC_HANDLER_RAN));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(caller.rpc_client_pending_arc().retained_for_test(), (0, 0));
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// A REQUEST that meets the service's full queue is answered and counted; any
/// other frame is counted. Failure-mode audit issue 139.
#[tokio::test]
async fn a_request_that_meets_a_full_queue_is_answered() {
    use crate::adapter::net::cortex::{RpcInboundEvent, RpcRequestPayload, DISPATCH_RPC_CANCEL};
    let (caller, server) = connected_pair(true).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc("busy", Arc::new(SizedHandler(calls.clone())))
        .unwrap();
    // Subscribes the caller to the service's replies.
    let options = CallOptions::default();
    caller
        .call(server.node_id(), "busy", Bytes::from_static(b"x"), options)
        .await
        .unwrap();

    let origin = caller.identity.entity_id().origin_hash();
    let frame = |dispatch: u8, call_id: u64| {
        let mut payload = EventMeta::new(dispatch, 0, origin, call_id, 0)
            .to_bytes()
            .to_vec();
        encode_rpc_route(&mut payload, 0);
        RpcRequestPayload {
            service: "busy".into(),
            deadline_ns: 0,
            flags: 0,
            headers: vec![],
            body: Bytes::new(),
        }
        .encode_into(&mut payload);
        RpcInboundEvent {
            held: None,
            session_id: 1,
            channel_hash: 0,
            origin_hash: origin,
            from_node: caller.node_id(),
            payload: payload.into(),
        }
    };
    let metrics = server.rpc_metrics_arc().for_service("busy");
    let (tx, _queue) = tokio::sync::mpsc::channel(1);
    let dispatch = crate::adapter::net::mesh_rpc::inbound_dispatcher(&server, "busy", &metrics, tx);
    let pending = caller.rpc_client_pending_arc();
    let answer = pending.register(7, server.node_id());
    dispatch(frame(DISPATCH_RPC_REQUEST, 6));
    dispatch(frame(DISPATCH_RPC_REQUEST, 7));
    dispatch(frame(DISPATCH_RPC_CANCEL, 6));
    let answer = tokio::time::timeout(Duration::from_secs(5), answer)
        .await
        .expect("the refused call is answered")
        .unwrap();
    assert_eq!(answer.status, RpcStatus::Backpressure);
    let dropped = metrics.inbound_queue_full_total.load(Ordering::Relaxed);
    assert_eq!(dropped, 2);
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

enum SenderEnd {
    Cancel,
    Deadline,
    Shutdown,
}

async fn stopped_sender_returns_slot(end: SenderEnd) {
    let deadline = matches!(end, SenderEnd::Deadline);
    let (caller, server) = connected_pair(true).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc("blocked_delivery", Arc::new(SizedHandler(calls.clone())))
        .unwrap();
    let channel = ChannelName::new(&format!(
        "blocked_delivery.replies.{:016x}",
        caller.identity.entity_id().origin_hash()
    ))
    .unwrap();
    let stream = MeshNode::publish_stream_id(&ChannelId::new(channel));
    let session = server.peers.get(&caller.node_id()).unwrap().session.clone();
    session.open_stream_with(stream, true, 1);
    assert!(session
        .try_stream(stream)
        .unwrap()
        .try_acquire_tx_credit(DEFAULT_STREAM_WINDOW_BYTES));
    let token = caller.reserve_cancel_token();
    let call = {
        let caller = caller.clone();
        let server_id = server.node_id();
        tokio::spawn(async move {
            caller
                .call(
                    server_id,
                    "blocked_delivery",
                    Bytes::new(),
                    CallOptions {
                        deadline: deadline.then(|| Instant::now() + Duration::from_millis(500)),
                        cancel_token: Some(token),
                        ..Default::default()
                    },
                )
                .await
        })
    };
    tokio::time::timeout(Duration::from_millis(400), async {
        while server.rpc_large_response_slots.available_permits() == 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("handler returned and pump is blocked on credit");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(server.rpc_large_response_slots.available_permits(), 7);
    if matches!(end, SenderEnd::Shutdown) {
        server.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_millis(300), async {
            while server.rpc_large_response_slots.available_permits() != 8 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("server shutdown stops the pump without a caller CANCEL");
        caller.cancel(token);
    } else if deadline {
        // Suppress the caller's automatic CANCEL on timeout: the sender must
        // stop on the request deadline itself, not pass because CANCEL arrived.
        caller
            .partition_filter
            .insert(PeerAddr::Udp(server.local_addr()));
    } else {
        caller.cancel(token);
    }
    let result = tokio::time::timeout(Duration::from_secs(1), call)
        .await
        .unwrap()
        .unwrap();
    if deadline {
        assert!(matches!(result, Err(RpcError::Timeout { .. })));
    } else if matches!(end, SenderEnd::Shutdown) {
        // The server said that it leaves, or the cancel was first.
        let ended = matches!(result, Err(RpcError::Transport(_) | RpcError::Cancelled));
        assert!(ended, "{result:?}");
    } else {
        assert!(matches!(result, Err(RpcError::Cancelled)), "{result:?}");
    }
    tokio::time::timeout(Duration::from_millis(300), async {
        while server.rpc_large_response_slots.available_permits() != 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancel/deadline releases server ownership before per-packet stall timeout");
    assert_eq!(caller.rpc_client_pending_arc().retained_for_test(), (0, 0));
    session
        .try_stream(stream)
        .unwrap()
        .refund_tx_credit(DEFAULT_STREAM_WINDOW_BYTES);
    // No queued fragment may consume newly available credit after completion.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        session.try_stream(stream).unwrap().tx_credit_remaining(),
        DEFAULT_STREAM_WINDOW_BYTES
    );
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancel_after_handler_return_stops_large_sender_and_releases_slot() {
    stopped_sender_returns_slot(SenderEnd::Cancel).await;
}

#[tokio::test]
async fn shared_request_deadline_stops_large_sender_before_credit_stall_timeout() {
    stopped_sender_returns_slot(SenderEnd::Deadline).await;
}

#[tokio::test]
async fn server_shutdown_stops_large_sender_and_releases_slot() {
    stopped_sender_returns_slot(SenderEnd::Shutdown).await;
}

/// Answers one full packet, once `0` calls are waiting to.
struct TogetherHandler(tokio::sync::Barrier);
#[async_trait::async_trait]
impl RpcHandler for TogetherHandler {
    async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        self.0.wait().await;
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: Bytes::from(vec![b'x'; 7_900]),
        })
    }
}

/// Replies that finish together can be more than the reply stream's 64 KiB
/// window. The ones that met a full window were dropped, and their callers
/// waited out their deadlines.
#[tokio::test]
async fn replies_that_finish_together_all_arrive() {
    const CALLS: usize = 64;
    let (caller, server) = connected_pair(true).await;
    let handler = TogetherHandler(tokio::sync::Barrier::new(CALLS));
    let _serve = server.serve_rpc("together", Arc::new(handler)).unwrap();
    let calls = (0..CALLS).map(|_| {
        caller.call(
            server.node_id(),
            "together",
            Bytes::new(),
            CallOptions {
                deadline: Some(Instant::now() + Duration::from_secs(10)),
                ..Default::default()
            },
        )
    });
    let replies = futures::future::join_all(calls).await;
    let lost = replies.iter().filter(|r| r.is_err()).count();
    assert_eq!(lost, 0, "of {CALLS} replies");
    assert!(replies.iter().flatten().all(|r| r.body.len() == 7_900));
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// A caller whose window is full holds up neither another caller of the
/// service nor its own reply for longer than the window stays full.
#[tokio::test]
async fn a_full_reply_window_holds_up_only_its_own_caller() {
    let (slow, server) = connected_pair(false).await;
    let quick = Arc::new(
        MeshNode::new(
            EntityKeypair::generate(),
            MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32]),
        )
        .await
        .unwrap(),
    );
    let accept = {
        let (server, quick_id) = (server.clone(), quick.node_id());
        tokio::spawn(async move { server.accept(quick_id).await.unwrap() })
    };
    quick
        .connect(server.local_addr(), server.public_key(), server.node_id())
        .await
        .unwrap();
    accept.await.unwrap();
    for node in [&slow, &quick, &server] {
        node.start();
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc("window", Arc::new(SizedHandler(calls.clone())))
        .unwrap();
    let call = |from: &Arc<MeshNode>| {
        let (from, to) = (from.clone(), server.node_id());
        tokio::spawn(async move {
            let options = CallOptions {
                deadline: Some(Instant::now() + Duration::from_secs(10)),
                ..Default::default()
            };
            from.call(to, "window", Bytes::from_static(b"x"), options)
                .await
        })
    };
    // Both are subscribed to their reply channels before the window fills.
    call(&slow).await.unwrap().unwrap();
    call(&quick).await.unwrap().unwrap();

    let channel = ChannelName::new(&format!(
        "window.replies.{:016x}",
        slow.identity.entity_id().origin_hash()
    ))
    .unwrap();
    let stream = MeshNode::publish_stream_id(&ChannelId::new(channel));
    let session = server.peers.get(&slow.node_id()).unwrap().session.clone();
    // The reply before is acknowledged a moment later, and that would open the
    // window again.
    while session.has_unacked() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let credit = session.try_stream(stream).unwrap().tx_credit_remaining();
    // Not through the guard: it takes a sequence number as well, and the
    // caller would wait for the packet that never carried it.
    assert!(session
        .try_stream(stream)
        .unwrap()
        .try_acquire_tx_credit(credit));
    let waiting: Vec<_> = (0..3).map(|_| call(&slow)).collect();
    while calls.load(Ordering::SeqCst) < 5 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let others = tokio::time::timeout(Duration::from_secs(3), async {
        for _ in 0..5 {
            call(&quick).await.unwrap().unwrap();
        }
    });
    others.await.expect("the other caller is served meanwhile");
    assert!(waiting.iter().all(|call| !call.is_finished()));

    session.try_stream(stream).unwrap().refund_tx_credit(credit);
    for call in waiting {
        assert_eq!(call.await.unwrap().unwrap().body.len(), 5);
    }
    for node in [slow, quick, server] {
        node.shutdown().await.unwrap();
    }
}

/// The packets of a request of `body` bytes from `caller` to `service`.
fn request_pieces(caller: &MeshNode, service: &str, call_id: u64, body: usize) -> Vec<Bytes> {
    let request = crate::adapter::net::cortex::RpcRequestPayload {
        service: service.into(),
        deadline_ns: 0,
        flags: 0,
        headers: vec![],
        body: Bytes::from(vec![b'x'; body]),
    };
    pieces_of(caller, call_id, &request)
}

fn pieces_of(
    caller: &MeshNode,
    call_id: u64,
    request: &crate::adapter::net::cortex::RpcRequestPayload,
) -> Vec<Bytes> {
    let service = &request.service;
    let origin = caller.identity.entity_id().origin_hash();
    let mut frame = EventMeta::new(DISPATCH_RPC_REQUEST, 0, origin, call_id, 0)
        .to_bytes()
        .to_vec();
    let channel = ChannelName::new(&format!("{service}.requests")).unwrap();
    encode_rpc_route(&mut frame, channel.hash());
    request.encode_into(&mut frame);
    net_wire::rpc_fragment::split(Bytes::from(frame), caller.next_rpc_item()).unwrap()
}

async fn send_request_frame(caller: &MeshNode, server: &MeshNode, service: &str, frame: &Bytes) {
    let channel = ChannelId::new(ChannelName::new(&format!("{service}.requests")).unwrap());
    let sent = caller
        .try_publish_to_peer_bound(
            server.node_id(),
            channel.hash(),
            MeshNode::publish_stream_id(&channel),
            true,
            std::slice::from_ref(frame),
            caller.peer_session_id(server.node_id()),
        )
        .await;
    assert!(matches!(sent, PeerPublishOutcome::Sent));
}

async fn until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

/// A request that stops arriving holds memory only until its caller cancels
/// it, or its session ends. Its handler never runs.
#[tokio::test]
async fn an_unfinished_request_is_dropped_with_its_call_or_session() {
    use crate::adapter::net::cortex::DISPATCH_RPC_CANCEL;
    let (caller, server) = connected_pair(true).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc("unfinished", Arc::new(SizedHandler(calls.clone())))
        .unwrap();
    let used = || server.rpc_fragments().used_for_test();
    let pieces = request_pieces(&caller, "unfinished", 7, 22_000);
    send_request_frame(&caller, &server, "unfinished", &pieces[0]).await;
    until("the first piece arrives", || used().0 > 22_000).await;
    let mut cancel = pieces[0][..crate::adapter::net::cortex::RPC_FRAME_BODY_OFFSET].to_vec();
    cancel[0] = DISPATCH_RPC_CANCEL;
    send_request_frame(&caller, &server, "unfinished", &cancel.into()).await;
    until("a cancel frees it", || used() == (0, 0)).await;

    let pieces = request_pieces(&caller, "unfinished", 8, 22_000);
    send_request_frame(&caller, &server, "unfinished", &pieces[0]).await;
    until("the first piece arrives", || used().0 > 22_000).await;
    assert!(server.peers.remove(&caller.node_id()).is_some());
    until("the end of the session frees it", || used() == (0, 0)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// A request that lost a piece is answered, and does not reach its handler.
#[tokio::test]
async fn a_request_with_a_missing_piece_is_answered() {
    let (caller, server) = connected_pair(true).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc("gap", Arc::new(SizedHandler(calls.clone())))
        .unwrap();
    // Subscribes the caller to the service's replies.
    let options = CallOptions::default();
    let small = caller.call(server.node_id(), "gap", Bytes::from_static(b"x"), options);
    small.await.unwrap();
    let answer = caller
        .rpc_client_pending_arc()
        .register(7, server.node_id());
    let pieces = request_pieces(&caller, "gap", 7, 22_000);
    for piece in [&pieces[0], &pieces[2]] {
        send_request_frame(&caller, &server, "gap", piece).await;
    }
    let answer = tokio::time::timeout(Duration::from_secs(5), answer)
        .await
        .expect("the call is answered")
        .unwrap();
    assert_eq!(answer.status, RpcStatus::Internal);
    assert!(String::from_utf8_lossy(&answer.body).contains("missing"));
    assert_eq!(server.rpc_fragments().used_for_test(), (0, 0));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// `server` belongs to `org` and knows who `caller` is.
async fn adopt(server: &MeshNode, caller: &MeshNode, org: &OrgKeypair) -> tempfile::TempDir {
    use crate::adapter::net::behavior::org_authority::NodeAuthority;
    let me = server.identity.entity_id().clone();
    let cert = OrgMembershipCert::try_issue(org, me.clone(), 1, 3600).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let authority = NodeAuthority::adopt(dir.path(), cert, &me, 0, None).unwrap();
    server.install_node_authority(Arc::new(authority)).unwrap();
    for node in [caller, server] {
        node.announce_capabilities(Default::default())
            .await
            .unwrap();
    }
    until("the caller is known", || {
        server.peer_entity_id(caller.node_id()).is_some()
    })
    .await;
    dir
}

/// A caller that a protected service would refuse is refused on the headers of
/// its large request. The rest of the body is neither awaited nor kept.
#[tokio::test]
async fn a_refused_caller_does_not_get_to_send_its_body() {
    let (caller, server) = connected_pair(true).await;
    let _dir = adopt(&server, &caller, &OrgKeypair::from_bytes([0x42; 32])).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc_protected(
            "guarded",
            Arc::new(SizedHandler(calls.clone())),
            OrgAdmission::OwnerDelegated,
            Arc::new(|_| true),
        )
        .unwrap();
    // Subscribes the caller to the service's replies; refused for the same
    // reason as the large one.
    let options = CallOptions::default();
    let small = caller.call(server.node_id(), "guarded", Bytes::new(), options);
    small.await.unwrap_err();
    let answer = caller
        .rpc_client_pending_arc()
        .register(7, server.node_id());
    let pieces = request_pieces(&caller, "guarded", 7, 1_000_000);
    send_request_frame(&caller, &server, "guarded", &pieces[0]).await;
    let answer = tokio::time::timeout(Duration::from_secs(5), answer)
        .await
        .expect("the call is answered on its first piece")
        .unwrap();
    assert_eq!(answer.status, RpcStatus::AdmissionDenied);
    assert_eq!(server.rpc_fragments().used_for_test(), (0, 0));
    send_request_frame(&caller, &server, "guarded", &pieces[1]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(server.rpc_fragments().used_for_test(), (0, 0));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// The headers and the whole of a request to `guarded` that is in order, as the
/// packets it came in put them together. The first of them came at `began`.
fn guarded_request(
    (caller, server): (&MeshNode, &MeshNode),
    org: &OrgKeypair,
    inbound: &InboundFragments,
    call_id: u64,
    expires: std::time::SystemTime,
    began: Instant,
) -> (RpcInboundEvent, RpcInboundEvent) {
    use crate::adapter::net::behavior::{
        org_call::{OrgCallProof, ORG_ADMISSION_HEADER},
        org_grant::{CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant},
    };
    use crate::adapter::net::cortex::{rpc::fragments::Step, RpcRequestPayload};
    let me = caller.identity.entity_id().clone();
    let session = server.peer_session_id(caller.node_id()).unwrap();
    let mut request = RpcRequestPayload {
        service: "guarded".into(),
        deadline_ns: 0,
        flags: 0,
        headers: vec![],
        body: Bytes::from(vec![b'x'; 22_000]),
    };
    let expires = expires.duration_since(std::time::UNIX_EPOCH).unwrap();
    let proof = OrgCallProof::sign_for_call(
        &caller.identity,
        OrgMembershipCert::try_issue(org, me.clone(), 1, 3600).unwrap(),
        OrgDispatcherGrant::try_issue(org, me.clone(), DispatcherScope::Any, 3600).unwrap(),
        None,
        org.org_id(),
        org.org_id(),
        server.identity.entity_id().clone(),
        call_id,
        CapabilityAuthorityId::for_tag("nrpc:guarded"),
        expires.as_nanos() as u64,
        crate::adapter::net::org_admission_gate::org_request_digest(&request).unwrap(),
    );
    let header = (ORG_ADMISSION_HEADER.into(), proof.encode().unwrap());
    request.headers.push(header);
    let origin = me.origin_hash();
    let (mut events, mut at) = (Vec::new(), began);
    for piece in pieces_of(caller, call_id, &request) {
        let call = (caller.node_id(), origin, call_id);
        let step = inbound.accept(call, session, &piece, at);
        at = Instant::now();
        let (payload, held) = match step {
            Step::Wait => continue,
            Step::Head(payload, held) | Step::Whole(payload, held) => (payload, held),
            Step::Refused { why, .. } => panic!("{why}"),
        };
        events.push(RpcInboundEvent {
            held: Some(held),
            session_id: session,
            channel_hash: 0,
            origin_hash: origin,
            from_node: caller.node_id(),
            payload,
        });
    }
    let whole = events.pop().unwrap();
    (events.pop().expect("its headers came first"), whole)
}

/// The proof of a large request has to be good when the request begins to
/// arrive. How long the rest takes is up to the link.
///
/// RED when it had to be good at the end: a caller with a slow uplink could not
/// send a large request at all.
#[tokio::test]
async fn a_large_request_may_take_longer_than_its_proof_is_good_for() {
    let (caller, server) = connected_pair(true).await;
    let org = OrgKeypair::from_bytes([0x42; 32]);
    let _dir = adopt(&server, &caller, &org).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let serve = server
        .serve_rpc_protected(
            "guarded",
            Arc::new(SizedHandler(calls.clone())),
            OrgAdmission::OwnerDelegated,
            Arc::new(|_| true),
        )
        .unwrap();
    // Subscribes the caller to the service's replies.
    let options = CallOptions::default();
    let small = caller.call(server.node_id(), "guarded", Bytes::new(), options);
    small.await.unwrap_err();

    let inbound = InboundFragments::default();
    let pending = caller.rpc_client_pending_arc();
    for (call_id, began_ago, status) in [
        (7, 4, RpcStatus::Ok),
        // It had expired before the first packet came.
        (8, 0, RpcStatus::AdmissionDenied),
    ] {
        let expired = std::time::SystemTime::now() - Duration::from_secs(1);
        let began = Instant::now() - Duration::from_secs(began_ago);
        let pair = (&*caller, &*server);
        let (head, whole) = guarded_request(pair, &org, &inbound, call_id, expired, began);
        let answer = pending.register(call_id, server.node_id());
        assert!(serve.inject_inbound_for_test(head));
        assert!(serve.inject_inbound_for_test(whole));
        let answer = tokio::time::timeout(Duration::from_secs(5), answer).await;
        let answer = answer.expect("the call is answered").unwrap();
        assert_eq!(answer.status, status, "began {began_ago} s ago");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// A caller outside the subnets a service takes calls from is refused on the
/// headers too, whatever else is in order.
///
/// RED when only the whole request was looked at: it could have the provider
/// hold 4 MiB for each call, and refusals of this kind are not counted.
#[tokio::test]
async fn a_caller_from_outside_does_not_get_to_send_its_body() {
    use crate::adapter::net::subnet::{SubnetAuthorityConfig, SubnetRef, TopologySubnetId};
    let root = EntityKeypair::generate().entity_id().clone();
    let (caller, server) = connected_pair_with(true, |config| {
        config.with_subnet_authority(SubnetAuthorityConfig {
            authority: root.clone(),
            roots: vec![root.clone()],
            maximum_grant_lifetime_secs: 3600,
        })
    })
    .await;
    let org = OrgKeypair::from_bytes([0x42; 32]);
    let _dir = adopt(&server, &caller, &org).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let inside = SubnetRef {
        authority: root.clone(),
        path: TopologySubnetId::new(&[3]),
    };
    let serve = server
        .serve_rpc_from_subnets(
            "guarded",
            Arc::new(SizedHandler(calls.clone())),
            OrgAdmission::OwnerDelegated,
            vec![inside],
            Arc::new(|_| true),
        )
        .unwrap();
    // Subscribes the caller to the service's replies.
    let options = CallOptions::default();
    let small = caller.call(server.node_id(), "guarded", Bytes::new(), options);
    small.await.unwrap_err();

    let expires = std::time::SystemTime::now() + Duration::from_secs(20);
    let (pair, inbound) = ((&*caller, &*server), InboundFragments::default());
    let (head, _) = guarded_request(pair, &org, &inbound, 7, expires, Instant::now());
    let pending = caller.rpc_client_pending_arc();
    let answer = pending.register(7, server.node_id());
    assert!(serve.inject_inbound_for_test(head));
    let answer = tokio::time::timeout(Duration::from_secs(5), answer)
        .await
        .expect("the call is answered on its headers")
        .unwrap();
    assert_eq!(answer.status, RpcStatus::AdmissionDenied);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// The whole of a large request can be queued by the time its headers are
/// refused. If the reason has passed when its turn comes, it still does not
/// run: its caller was told so, and may have gone to another provider.
#[tokio::test]
async fn a_request_refused_on_its_headers_never_runs() {
    use crate::adapter::net::behavior::org_admission::CoarseAdmissionReason;
    let (caller, server) = connected_pair(true).await;
    let org = OrgKeypair::from_bytes([0x42; 32]);
    let _dir = adopt(&server, &caller, &org).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let serve = server
        .serve_rpc_protected(
            "guarded",
            Arc::new(SizedHandler(calls.clone())),
            OrgAdmission::OwnerDelegated,
            Arc::new(|_| true),
        )
        .unwrap();
    // Subscribes the caller to the service's replies.
    let options = CallOptions::default();
    let small = caller.call(server.node_id(), "guarded", Bytes::new(), options);
    small.await.unwrap_err();

    let inbound = InboundFragments::default();
    let request = |call_id: u64| {
        let expires = std::time::SystemTime::now() + Duration::from_secs(20);
        let (pair, now) = ((&*caller, &*server), Instant::now());
        guarded_request(pair, &org, &inbound, call_id, expires, now)
    };
    let pending = caller.rpc_client_pending_arc();
    let answer = |call_id| {
        let answer = pending.register(call_id, server.node_id());
        async {
            let answer = tokio::time::timeout(Duration::from_secs(5), answer).await;
            answer.expect("the call is answered").unwrap()
        }
    };

    // Out of attempts, for the moment.
    let limiter = server.admission_rate_limiter();
    while limiter.may_attempt(caller.node_id(), Instant::now()) {
        limiter.on_failure(caller.node_id(), Instant::now());
    }
    let (head, whole) = request(7);
    let refused = answer(7);
    assert!(serve.inject_inbound_for_test(head));
    let refused = refused.await;
    assert_eq!(refused.status, RpcStatus::AdmissionDenied);
    assert_eq!(
        refused.body[..],
        [CoarseAdmissionReason::Unavailable.to_wire()]
    );
    let later = Instant::now() + Duration::from_secs(3600);
    assert!(limiter.may_attempt(caller.node_id(), later));

    assert!(serve.inject_inbound_for_test(whole));
    // One like it that was not refused does run, after it.
    let (head, whole) = request(8);
    let served = answer(8);
    assert!(serve.inject_inbound_for_test(head));
    assert!(serve.inject_inbound_for_test(whole));
    assert_eq!(served.await.status, RpcStatus::Ok);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(inbound.used_for_test(), (0, 0));
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}
