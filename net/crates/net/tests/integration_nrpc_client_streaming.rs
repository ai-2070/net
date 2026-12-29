//! End-to-end nRPC client-streaming integration tests against
//! real `MeshNode`s. Mirror of `integration_nrpc_streaming.rs`
//! but flipped on the data-direction axis: caller pushes N
//! REQUEST_CHUNK bodies via `ClientStreamCallRaw::send`, server
//! handler drains a `RequestStream`, then returns one terminal
//! `RpcResponsePayload`.
//!
//! Coverage:
//! 1. Happy path — N=10 chunks round-trip; handler observes all
//!    10 in order and emits one terminal RESPONSE.
//! 2. Degenerate path — caller calls `finish()` without any
//!    `send()`s; handler sees one empty chunk + EOF, returns Ok.
//! 3. Cancellation — caller drops the handle mid-send; handler's
//!    `ctx.cancellation` fires and the terminal RESPONSE surfaces
//!    as `Cancelled`.
//! 4. Application error — handler returns
//!    `RpcHandlerError::Application`; caller sees the matching
//!    `RpcError::ServerError(status, message)`.
//! 5. Flow control — caller sets `request_window_initial = 2` and
//!    server is slow draining. The caller's third `send()` blocks
//!    on credit; once the server consumes one chunk and emits a
//!    REQUEST_GRANT, the blocked send completes.

#![cfg(all(feature = "net", feature = "cortex"))]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use net::adapter::net::behavior::CapabilitySet;
use net::adapter::net::cortex::{
    RequestStream, RpcClientStreamingHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
    RpcStreamingContext,
};
use net::adapter::net::mesh_rpc::{CallOptions, CodecDirection, RpcError};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig};

const TEST_BUFFER_SIZE: usize = 256 * 1024;
const PSK: [u8; 32] = [0x42u8; 32];

fn test_config() -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(3, Duration::from_secs(2))
        .with_capability_gc_interval(Duration::from_millis(250));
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

async fn handshake_pair(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    let a_id = a.node_id();
    let b_id = b.node_id();
    let b_pub = *b.public_key();
    let b_addr = b.local_addr();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(b_addr, &b_pub, b_id)
        .await
        .expect("connect failed");
    accept
        .await
        .expect("accept task panicked")
        .expect("accept failed");
    a.start();
    b.start();

    // Exchange SIGNED capability announcements so each side TOFU-pins the
    // other's entity id (`peer_entity_id`). A Noise session authenticates the
    // transport, but the origin_hash <-> node_id binding is only learned from a
    // signed announcement — and the Gate-3 upload-grant classifier
    // (`classify_request_grant_route`) reads exactly that pin: an unpinned
    // caller classifies as `RelayedOrUntrusted`, so a flow-controlled REQUEST is
    // dropped before the fold and the caller just hangs until its deadline.
    // Production peers always announce; this harness did not, which made every
    // `request_window_initial` call unservable.
    a.announce_capabilities(CapabilitySet::new())
        .await
        .expect("a announce");
    b.announce_capabilities(CapabilitySet::new())
        .await
        .expect("b announce");
    assert!(
        wait_until(
            || a.peer_entity_id(b_id).is_some() && b.peer_entity_id(a_id).is_some(),
            Duration::from_secs(5),
        )
        .await,
        "both peers must TOFU-pin each other before a flow-controlled call",
    );
}

/// Poll `cond` until true or `timeout` elapses.
async fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cond()
}

// ============================================================================
// Test handlers.
// ============================================================================

/// Drains the request stream into a Vec; returns an Ok response
/// whose body encodes the count of chunks seen (8 LE bytes).
/// Captured chunks are exposed via the Arc<Mutex<Vec<Bytes>>> so
/// tests can assert ordering + content.
struct CollectingHandler {
    seen: Arc<parking_lot::Mutex<Vec<Bytes>>>,
}

#[async_trait::async_trait]
impl RpcClientStreamingHandler for CollectingHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
    ) -> Result<RpcResponsePayload, RpcHandlerError> {
        while let Some(chunk) = requests.next().await {
            self.seen.lock().push(chunk);
        }
        let count = self.seen.lock().len() as u64;
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: bytes::Bytes::copy_from_slice(&count.to_le_bytes()),
        })
    }
}

/// Loops on the request stream forever, observing cancellation
/// via `ctx.cancellation`. Used to verify caller-drop -> CANCEL
/// propagation.
struct ObserveCancelHandler {
    observed_cancel: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl RpcClientStreamingHandler for ObserveCancelHandler {
    async fn call(
        &self,
        ctx: RpcStreamingContext,
        mut requests: RequestStream,
    ) -> Result<RpcResponsePayload, RpcHandlerError> {
        // Drain the stream — yields None when REQUEST_END or
        // CANCEL closes it. Either way, after the loop ends we
        // probe the cancellation token to distinguish.
        while requests.next().await.is_some() {}
        if ctx.cancellation.is_cancelled() {
            self.observed_cancel.store(true, Ordering::SeqCst);
        }
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: bytes::Bytes::new(),
        })
    }
}

/// Returns an Application error after draining the request stream.
struct AppErrorHandler;

#[async_trait::async_trait]
impl RpcClientStreamingHandler for AppErrorHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
    ) -> Result<RpcResponsePayload, RpcHandlerError> {
        while requests.next().await.is_some() {}
        Err(RpcHandlerError::Application {
            code: 0xBEEF,
            message: "validation failed".to_string(),
        })
    }
}

/// Hangs on `requests.next()` forever, ignoring cancellation.
/// Used to verify the server-side deadline guard force-drops the
/// handler when the caller declares `deadline` but no REQUEST_END
/// (or CANCEL) ever arrives.
struct HangForeverHandler;

#[async_trait::async_trait]
impl RpcClientStreamingHandler for HangForeverHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
    ) -> Result<RpcResponsePayload, RpcHandlerError> {
        // Pure sequential `next().await` — does NOT select on
        // ctx.cancellation. This emulates a misbehaving handler
        // that doesn't honor cooperative cancellation.
        while requests.next().await.is_some() {}
        // Add a deliberate forever-hang past the EOF in case the
        // caller did send something — exercises the deadline path
        // for handlers that ignore the stream's EOF signal too.
        std::future::pending::<()>().await;
        unreachable!()
    }
}

/// Slow-draining handler. Pre-sleeps `pre_sleep_ms` BEFORE
/// touching the request stream — this ensures the caller's
/// sends pile up against the initial credit window without any
/// auto-grants firing yet (auto-grant only fires on a successful
/// `next().await`, which is gated by the pre-sleep). After the
/// pre-sleep, drains as fast as the wire delivers.
///
/// Used to verify flow-control throttling: the caller's
/// (initial_window + 1)th send must block until the FIRST
/// auto-grant arrives, which can't happen until the handler
/// finishes the pre-sleep.
struct SlowDrainHandler {
    pre_sleep_ms: u64,
    consumed: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl RpcClientStreamingHandler for SlowDrainHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
    ) -> Result<RpcResponsePayload, RpcHandlerError> {
        tokio::time::sleep(Duration::from_millis(self.pre_sleep_ms)).await;
        while requests.next().await.is_some() {
            self.consumed.fetch_add(1, Ordering::SeqCst);
        }
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: bytes::Bytes::new(),
        })
    }
}

// ============================================================================
// Tests.
// ============================================================================

/// 1/5 — Caller sends N=10 chunks, then finish(); handler sees
/// all 10 in order and emits one terminal RESPONSE whose body
/// carries the count.
#[tokio::test]
async fn client_streaming_collects_all_chunks() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let _serve = server
        .serve_rpc_client_stream(
            "collect",
            Arc::new(CollectingHandler { seen: seen.clone() }),
        )
        .expect("serve_rpc_client_stream");

    let mut call = caller
        .call_client_stream(server.node_id(), "collect", CallOptions::default())
        .await
        .expect("call_client_stream");

    for i in 0..10u8 {
        call.send(Bytes::from(vec![i])).await.expect("send");
    }
    let reply = call.finish().await.expect("finish");
    let count = u64::from_le_bytes(
        reply.body[..8]
            .try_into()
            .expect("response body must encode u64"),
    );
    assert_eq!(count, 10);
    let bodies: Vec<u8> = seen.lock().iter().map(|b| b[0]).collect();
    assert_eq!(bodies, (0..10).collect::<Vec<u8>>());
}

/// 2/5 — Degenerate path: caller calls finish() with no sends.
/// The initial REQUEST is published with BOTH
/// FLAG_RPC_CLIENT_STREAMING_REQUEST and FLAG_RPC_REQUEST_END set
/// and an empty body — by the fold's terminator-semantics rule
/// (empty body + FLAG_END = pure terminator), no stream item is
/// yielded. Handler's stream is empty, returns Ok with count=0.
#[tokio::test]
async fn client_streaming_zero_send_finish() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let _serve = server
        .serve_rpc_client_stream("empty", Arc::new(CollectingHandler { seen: seen.clone() }))
        .expect("serve_rpc_client_stream");

    let call = caller
        .call_client_stream(server.node_id(), "empty", CallOptions::default())
        .await
        .expect("call_client_stream");
    let reply = call.finish().await.expect("finish");
    let count = u64::from_le_bytes(reply.body[..8].try_into().unwrap());
    assert_eq!(count, 0, "zero-send finish must yield zero stream items");
    assert!(seen.lock().is_empty());
}

/// 3/5 — Caller drops the handle mid-flight (before finish).
/// CANCEL is published to the server; handler's
/// `ctx.cancellation` fires; the spawned task's cancel_probe
/// overrides the terminal RESPONSE with `Cancelled`.
#[tokio::test]
async fn client_streaming_drop_cancels_handler() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let observed = Arc::new(AtomicBool::new(false));
    let _serve = server
        .serve_rpc_client_stream(
            "watch_cancel",
            Arc::new(ObserveCancelHandler {
                observed_cancel: observed.clone(),
            }),
        )
        .expect("serve_rpc_client_stream");

    let mut call = caller
        .call_client_stream(server.node_id(), "watch_cancel", CallOptions::default())
        .await
        .expect("call_client_stream");

    // Send a couple of chunks to ensure the server's handler is
    // running, then drop without finish.
    call.send(Bytes::from_static(b"a")).await.expect("send a");
    call.send(Bytes::from_static(b"b")).await.expect("send b");
    drop(call);

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !observed.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        observed.load(Ordering::SeqCst),
        "handler must observe ctx.cancellation after caller drops the handle"
    );
}

/// 4/5 — Handler returns `RpcHandlerError::Application` after
/// draining. Caller's `finish()` surfaces an
/// `RpcError::ServerError` with the same status code and the
/// handler's message in the body.
#[tokio::test]
async fn client_streaming_handler_application_error_round_trips() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_client_stream("app_err", Arc::new(AppErrorHandler))
        .expect("serve_rpc_client_stream");

    let mut call = caller
        .call_client_stream(server.node_id(), "app_err", CallOptions::default())
        .await
        .expect("call_client_stream");
    call.send(Bytes::from_static(b"x")).await.expect("send");
    let err = call.finish().await.expect_err("must error");
    match err {
        RpcError::ServerError {
            status, message, ..
        } => {
            assert_eq!(status, 0xBEEF);
            assert!(message.contains("validation failed"));
        }
        other => panic!("expected ServerError, got {other:?}"),
    }
}

/// 5/5 — Flow control: caller opts in with
/// `request_window_initial = 2`; server pre-sleeps 500 ms BEFORE
/// touching the request stream. During the pre-sleep the caller's
/// first two sends consume both initial credits; the third send
/// must block (no auto-grants can fire until the server's first
/// `next().await`). After the pre-sleep, the server drains
/// quickly, grants flow back, and THE SAME blocked send future
/// completes — the REQUEST_GRANT round trip, not just the block.
#[tokio::test]
async fn client_streaming_window_throttles_caller_send() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let consumed = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc_client_stream(
            "slow",
            Arc::new(SlowDrainHandler {
                pre_sleep_ms: 500,
                consumed: consumed.clone(),
            }),
        )
        .expect("serve_rpc_client_stream");

    let opts = CallOptions {
        request_window_initial: Some(2),
        ..Default::default()
    };
    let mut call = caller
        .call_client_stream(server.node_id(), "slow", opts)
        .await
        .expect("call_client_stream");
    assert!(call.flow_controlled());

    // First two sends fit in the initial window — should return
    // immediately. (The server is still pre-sleeping, but the
    // caller-side semaphore has 2 permits up front.)
    call.send(Bytes::from_static(b"a")).await.expect("send a");
    call.send(Bytes::from_static(b"b")).await.expect("send b");

    // Third send must block on credit: the server is still pre-sleeping
    // (500 ms), so it has consumed nothing and emitted no auto-grant.
    //
    // PIN the future and re-poll it rather than dropping it. Dropping after
    // the first timeout proves only that credit is ENFORCED — a server that
    // never emitted a single grant would pass that assertion just as happily
    // (verified: with `add_request_grant_credits` neutered, the drop-based
    // form of this test still passed). Holding the same future and driving it
    // to completion is what actually pins the REQUEST_GRANT round trip.
    {
        let third = call.send(Bytes::from_static(b"c"));
        tokio::pin!(third);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut third)
                .await
                .is_err(),
            "third send must block on credit while server is still pre-sleeping"
        );
        tokio::time::timeout(Duration::from_secs(5), &mut third)
            .await
            .expect("a REQUEST_GRANT must unblock the blocked send once the server drains")
            .expect("send c");
    }

    let _reply = tokio::time::timeout(Duration::from_secs(5), call.finish())
        .await
        .expect("finish must complete")
        .expect("finish ok");

    // All three user sends reached the handler: "a" as the initial REQUEST
    // body, "b" from the second credit, and "c" once a grant replenished it.
    // finish()'s terminator (empty body + FLAG_END) yields no stream item.
    assert_eq!(
        consumed.load(Ordering::SeqCst),
        3,
        "handler must observe all three uploaded chunks",
    );
}

/// Regression (cubic-dev-ai bot P2): `CallOptions::request_window_initial
/// = Some(0)` must be rejected up front. The initial REQUEST is
/// lazy (deferred until the first `send`), so a Some(0) caller
/// would deadlock — `send().await` blocks waiting for a credit
/// but the server never even sees the call, so it can never
/// publish a REQUEST_GRANT. `None` means "no flow control" /
/// unbounded credit and stays accepted; `Some(n>=1)` is the
/// normal flow-control case.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn call_client_stream_rejects_zero_request_window() {
    let caller = build_node().await;
    let target = 0xC0DE_u64;
    let opts = CallOptions {
        request_window_initial: Some(0),
        ..CallOptions::default()
    };
    let err = match caller.call_client_stream(target, "anything", opts).await {
        Ok(_) => panic!("Some(0) must be rejected before any wire traffic"),
        Err(e) => e,
    };
    match err {
        RpcError::Codec { direction, message } => {
            assert_eq!(direction, CodecDirection::Encode);
            assert!(
                message.contains("request_window_initial"),
                "diagnostic must name the offending option: {message}",
            );
        }
        other => panic!("expected RpcError::Codec(Encode), got {other:?}"),
    }

    // Sanity: Some(1) still works (or at least gets past the
    // validation — it'll later fail with NoRoute because no peer
    // is wired up; we only care that we passed the deadlock guard).
    let opts = CallOptions {
        request_window_initial: Some(1),
        ..CallOptions::default()
    };
    let err = match caller.call_client_stream(target, "anything", opts).await {
        Ok(_) => panic!("no peer is connected; must fail with NoRoute, not Codec"),
        Err(e) => e,
    };
    assert!(
        !matches!(err, RpcError::Codec { .. }),
        "Some(1) must clear the deadlock guard; got {err:?}",
    );
}

/// Server-side deadline guard: a handler that ignores cancellation
/// and hangs on the request stream must still be forced to terminate
/// once `deadline_ns` elapses. Without the guard, the per-call
/// sender in `RpcStreamingRequestFold::senders` would be orphaned
/// indefinitely.
#[tokio::test]
async fn client_streaming_server_deadline_force_drops_hanging_handler() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_client_stream("hang", Arc::new(HangForeverHandler))
        .expect("serve_rpc_client_stream");

    let opts = CallOptions {
        deadline: Some(std::time::Instant::now() + Duration::from_millis(300)),
        ..CallOptions::default()
    };
    let call = caller
        .call_client_stream(server.node_id(), "hang", opts)
        .await
        .expect("call_client_stream");
    // Hold the call open without sending — the handler is stuck on
    // `requests.next().await` waiting for chunks that never arrive.
    // The deadline guard must drop the handler future once
    // deadline_ns elapses; the terminal RESPONSE carries Internal.
    let started = std::time::Instant::now();
    let result = call.finish().await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "deadline guard must terminate the call quickly; took {elapsed:?}",
    );
    let err = result.expect_err("hanging handler under deadline must error");
    match err {
        RpcError::Timeout { .. } => { /* caller-side deadline beat the server's terminal */ }
        RpcError::ServerError { status, .. } => {
            assert_eq!(
                status, 0x0006,
                "expected Internal (0x0006), got {status:#06x}"
            );
        }
        other => panic!("expected Timeout or ServerError(Internal), got {other:?}"),
    }
}

/// Waits, then fails the call without reading a single request chunk — so it
/// never grants an upload credit.
struct RejectLaterHandler;

#[async_trait::async_trait]
impl RpcClientStreamingHandler for RejectLaterHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        _requests: RequestStream,
    ) -> Result<RpcResponsePayload, RpcHandlerError> {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Err(RpcHandlerError::Application {
            code: 0x8001,
            message: "no thanks".into(),
        })
    }
}

/// Never returns and never reads its uploads.
struct IgnoreEverythingHandler;

#[async_trait::async_trait]
impl RpcClientStreamingHandler for IgnoreEverythingHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        _requests: RequestStream,
    ) -> Result<RpcResponsePayload, RpcHandlerError> {
        std::future::pending().await
    }
}

/// RPC-02 — a remote terminal wakes an upload parked on credit with that
/// terminal, and `finish` still returns it. Pre-fix the send hung, and its
/// `&mut` borrow kept `finish` out of reach.
#[tokio::test]
async fn rpc02_remote_terminal_wakes_a_parked_client_stream_send() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_client_stream("reject", Arc::new(RejectLaterHandler))
        .expect("serve_rpc_client_stream");
    let mut call = caller
        .call_client_stream(
            server.node_id(),
            "reject",
            CallOptions {
                request_window_initial: Some(1),
                ..CallOptions::default()
            },
        )
        .await
        .expect("call_client_stream");
    call.send(Bytes::from_static(b"a")).await.expect("send a");
    let refused = tokio::time::timeout(Duration::from_secs(5), call.send(Bytes::from_static(b"b")))
        .await
        .expect("a send must not outlive the call's terminal")
        .expect_err("the call is over");
    assert!(
        matches!(&refused, RpcError::ServerError { message, .. } if message == "no thanks"),
        "the send reports the call's own terminal, got {refused:?}",
    );
    let terminal = call.finish().await.expect_err("the terminal");
    assert!(
        matches!(&terminal, RpcError::ServerError { message, .. } if message == "no thanks"),
        "finish still returns the terminal, got {terminal:?}",
    );
}

/// RPC-02 — the call's deadline bounds a send parked on credit even when the
/// peer never answers at all.
#[tokio::test]
async fn rpc02_deadline_bounds_a_parked_client_stream_send() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_client_stream("ignore", Arc::new(IgnoreEverythingHandler))
        .expect("serve_rpc_client_stream");
    let mut call = caller
        .call_client_stream(
            server.node_id(),
            "ignore",
            CallOptions {
                request_window_initial: Some(1),
                deadline: Some(std::time::Instant::now() + Duration::from_millis(400)),
                ..CallOptions::default()
            },
        )
        .await
        .expect("call_client_stream");
    call.send(Bytes::from_static(b"a")).await.expect("send a");
    let err = tokio::time::timeout(Duration::from_secs(5), call.send(Bytes::from_static(b"b")))
        .await
        .expect("the deadline bounds the wait")
        .expect_err("no credit can arrive");
    assert!(matches!(err, RpcError::Timeout { .. }), "got {err:?}");
}

/// RPC-03 — a send whose publication fails gives its credit back.
#[tokio::test]
async fn rpc03_a_failed_first_client_stream_send_keeps_its_credit() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let _serve = server
        .serve_rpc_client_stream(
            "collect",
            Arc::new(CollectingHandler { seen: seen.clone() }),
        )
        .expect("serve_rpc_client_stream");
    let mut call = caller
        .call_client_stream(
            server.node_id(),
            "collect",
            CallOptions {
                request_window_initial: Some(1),
                ..CallOptions::default()
            },
        )
        .await
        .expect("call_client_stream");
    // Over the item limit: refused before anything is published.
    call.send(Bytes::from(vec![0u8; (4 << 20) + 1]))
        .await
        .expect_err("an oversized publish is refused");
    tokio::time::timeout(
        Duration::from_secs(5),
        call.send(Bytes::from_static(b"small")),
    )
    .await
    .expect("the failed send must not have spent the only credit")
    .expect("retry");
    call.finish().await.expect("finish");
    assert_eq!(*seen.lock(), vec![Bytes::from_static(b"small")]);
}

// ============================================================================
// Upload frames wait out a full request-stream window (#1511).
// ============================================================================

/// Fixtures-only: refuse or lose the caller's upload frames on demand, through
/// the stream deliver hook (after admission, before the socket).
///
/// A refusal is the exact `publish: stream … backpressured` error a full
/// retransmit window returns since #1511, and it sends nothing (the admission
/// is rolled back), so it stands in for a full window deterministically. A
/// loss is wire loss: the frame keeps its retransmit slot until the peer
/// acknowledges a retransmission, so enough of them fill the real window.
#[cfg(feature = "fixtures")]
mod upload_window {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use net::adapter::net::{MeshNode, StreamDeliverHook, StreamDeliverVerdict};

    /// Channel-keyed publish streams carry this bit
    /// (`MeshNode::publish_stream_id`); during a call the caller's only ones
    /// are the call's request stream.
    const CHANNEL_STREAM_BIT: u64 = 1 << 48;

    #[derive(Default)]
    pub struct UploadWindow {
        refuse_left: AtomicUsize,
        refused: AtomicUsize,
        lose: AtomicBool,
        lost: AtomicUsize,
    }

    impl UploadWindow {
        pub fn install(node: &MeshNode) -> Arc<Self> {
            let window = Arc::new(Self::default());
            let hook: StreamDeliverHook = {
                let window = Arc::clone(&window);
                Arc::new(move |stream_id, _, _| {
                    let verdict = window.verdict(stream_id);
                    Box::pin(async move { verdict })
                })
            };
            node.set_stream_deliver_hook_for_test(Some(hook));
            window
        }

        fn verdict(&self, stream_id: u64) -> StreamDeliverVerdict {
            if stream_id & CHANNEL_STREAM_BIT == 0 {
                return StreamDeliverVerdict::Deliver;
            }
            let refuse = self
                .refuse_left
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            if refuse {
                self.refused.fetch_add(1, Ordering::SeqCst);
                StreamDeliverVerdict::Refuse
            } else if self.lose.load(Ordering::SeqCst) {
                self.lost.fetch_add(1, Ordering::SeqCst);
                StreamDeliverVerdict::Lose
            } else {
                StreamDeliverVerdict::Deliver
            }
        }

        /// Refuse the next `n` upload frames as backpressure.
        pub fn refuse_next(&self, n: usize) {
            self.refuse_left.store(n, Ordering::SeqCst);
        }

        pub fn refused(&self) -> usize {
            self.refused.load(Ordering::SeqCst)
        }

        /// Lose every upload frame's first transmission while `on`.
        pub fn lose(&self, on: bool) {
            self.lose.store(on, Ordering::SeqCst);
        }

        pub fn lost(&self) -> usize {
            self.lost.load(Ordering::SeqCst)
        }
    }
}

/// #1511 — every upload frame of a client-streaming call (the opening
/// REQUEST, a REQUEST_CHUNK and the REQUEST_END) waits out a refusal for a
/// full window, and the server still gets the whole upload in order. Pre-fix
/// the first refusal was the call's error:
/// `Transport(Connection("publish: stream … backpressured"))`.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn upload_frames_wait_out_a_full_window() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let _serve = server
        .serve_rpc_client_stream(
            "collect",
            Arc::new(CollectingHandler { seen: seen.clone() }),
        )
        .expect("serve_rpc_client_stream");
    let window = upload_window::UploadWindow::install(&caller);
    let mut call = caller
        .call_client_stream(server.node_id(), "collect", CallOptions::default())
        .await
        .expect("call_client_stream");

    window.refuse_next(3);
    call.send(Bytes::from(vec![0u8]))
        .await
        .expect("the opening REQUEST waits out the full window");
    window.refuse_next(3);
    call.send(Bytes::from(vec![1u8]))
        .await
        .expect("a REQUEST_CHUNK waits out the full window");
    for i in 2..10u8 {
        call.send(Bytes::from(vec![i])).await.expect("send");
    }
    window.refuse_next(3);
    let reply = tokio::time::timeout(Duration::from_secs(10), call.finish())
        .await
        .expect("finish")
        .expect("the REQUEST_END waits out the full window");
    assert_eq!(window.refused(), 9, "every frame under test was refused");
    assert_eq!(u64::from_le_bytes(reply.body[..8].try_into().unwrap()), 10);
    let bodies: Vec<u8> = seen.lock().iter().map(|b| b[0]).collect();
    assert_eq!(bodies, (0..10).collect::<Vec<u8>>());
}

/// #1511 — the CI shape: an upload that outruns the server's acknowledgements
/// fills the real retransmit window (every first transmission lost, so no
/// slot frees until a retransmission is acknowledged), and the send that
/// meets the full window waits for it to refill instead of failing. The
/// server gets every chunk once, in order.
#[cfg(feature = "fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_waits_for_a_real_full_retransmit_window_to_refill() {
    // More than the window holds, by its bytes and by its packets, so that the
    // upload is sure to meet it full.
    const CHUNKS: u32 = 2 * net_wire::reliability::ReliableStream::DEFAULT_MAX_PENDING as u32;
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let _serve = server
        .serve_rpc_client_stream(
            "collect",
            Arc::new(CollectingHandler { seen: seen.clone() }),
        )
        .expect("serve_rpc_client_stream");
    let window = upload_window::UploadWindow::install(&caller);
    let mut call = caller
        .call_client_stream(server.node_id(), "collect", CallOptions::default())
        .await
        .expect("call_client_stream");
    call.send(Bytes::copy_from_slice(&0u32.to_le_bytes()))
        .await
        .expect("open");

    window.lose(true);
    let sent = Arc::new(AtomicUsize::new(1));
    let upload = {
        let sent = sent.clone();
        tokio::spawn(async move {
            for i in 1..CHUNKS {
                call.send(Bytes::copy_from_slice(&i.to_le_bytes())).await?;
                sent.fetch_add(1, Ordering::SeqCst);
            }
            Ok::<_, RpcError>(call)
        })
    };
    // Lose until the window is full (or the upload has failed on it).
    assert!(
        wait_until(
            || window.lost() >= 128 || upload.is_finished(),
            Duration::from_secs(10)
        )
        .await,
        "the upload never filled the window",
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    window.lose(false);
    let call = tokio::time::timeout(Duration::from_secs(20), upload)
        .await
        .expect("the upload resumes once the window refills")
        .expect("upload task")
        .unwrap_or_else(|e| {
            panic!(
                "a send failed after {} chunks: {e:?}",
                sent.load(Ordering::SeqCst)
            )
        });
    let reply = tokio::time::timeout(Duration::from_secs(20), call.finish())
        .await
        .expect("finish")
        .expect("finish");
    assert_eq!(
        u64::from_le_bytes(reply.body[..8].try_into().unwrap()),
        u64::from(CHUNKS)
    );
    let got: Vec<u32> = seen
        .lock()
        .iter()
        .map(|b| u32::from_le_bytes(b[..4].try_into().unwrap()))
        .collect();
    assert_eq!(got, (0..CHUNKS).collect::<Vec<u32>>());
}

/// #1511 — the window wait is bounded by the call's deadline: a send that
/// meets a window that never refills fails with `RpcError::Timeout` at the
/// deadline, not the backpressure, and not a hang.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn the_deadline_bounds_an_upload_waiting_for_the_window() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_client_stream("ignore", Arc::new(IgnoreEverythingHandler))
        .expect("serve_rpc_client_stream");
    let window = upload_window::UploadWindow::install(&caller);
    let mut call = caller
        .call_client_stream(
            server.node_id(),
            "ignore",
            CallOptions {
                deadline: Some(std::time::Instant::now() + Duration::from_millis(400)),
                ..CallOptions::default()
            },
        )
        .await
        .expect("call_client_stream");
    call.send(Bytes::from_static(b"a")).await.expect("send a");
    window.refuse_next(usize::MAX);
    let err = tokio::time::timeout(Duration::from_secs(5), call.send(Bytes::from_static(b"b")))
        .await
        .expect("the deadline bounds the wait")
        .expect_err("the window never refills");
    assert!(matches!(err, RpcError::Timeout { .. }), "got {err:?}");
    assert!(window.refused() > 1, "the send retried before the deadline");
}

/// #1511 — the window wait ends with the call: a server terminal that lands
/// while a send waits for the window refuses the send with that terminal.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn a_remote_terminal_ends_an_upload_waiting_for_the_window() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_client_stream("reject", Arc::new(RejectLaterHandler))
        .expect("serve_rpc_client_stream");
    let window = upload_window::UploadWindow::install(&caller);
    let mut call = caller
        .call_client_stream(server.node_id(), "reject", CallOptions::default())
        .await
        .expect("call_client_stream");
    call.send(Bytes::from_static(b"a")).await.expect("send a");
    window.refuse_next(usize::MAX);
    let refused = tokio::time::timeout(Duration::from_secs(5), call.send(Bytes::from_static(b"b")))
        .await
        .expect("a send must not outlive the call's terminal")
        .expect_err("the call is over");
    assert!(
        matches!(&refused, RpcError::ServerError { message, .. } if message == "no thanks"),
        "the send reports the call's own terminal, got {refused:?}",
    );
    let terminal = call.finish().await.expect_err("the terminal");
    assert!(
        matches!(&terminal, RpcError::ServerError { message, .. } if message == "no thanks"),
        "finish still returns the terminal, got {terminal:?}",
    );
}

/// #1511 + RPC-03 — the window wait is cancel-safe: a send dropped while it
/// waits sends nothing and gives its credit back. The call's only credit
/// carries the retry, and the server sees the chunk once.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn a_send_dropped_while_waiting_for_the_window_keeps_its_credit() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let _serve = server
        .serve_rpc_client_stream(
            "collect",
            Arc::new(CollectingHandler { seen: seen.clone() }),
        )
        .expect("serve_rpc_client_stream");
    let window = upload_window::UploadWindow::install(&caller);
    let mut call = caller
        .call_client_stream(
            server.node_id(),
            "collect",
            CallOptions {
                request_window_initial: Some(1),
                ..CallOptions::default()
            },
        )
        .await
        .expect("call_client_stream");
    window.refuse_next(usize::MAX);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(200),
            call.send(Bytes::from_static(b"a"))
        )
        .await
        .is_err(),
        "the send waits for the window, and is dropped mid-wait",
    );
    assert!(
        window.refused() > 1,
        "the send retried before it was dropped"
    );
    window.refuse_next(0);
    tokio::time::timeout(Duration::from_secs(5), call.send(Bytes::from_static(b"a")))
        .await
        .expect("the dropped send must not have spent the only credit")
        .expect("retry");
    call.finish().await.expect("finish");
    assert_eq!(*seen.lock(), vec![Bytes::from_static(b"a")]);
}

/// #1511 — the server-side mirror: an upload REQUEST_GRANT refused by a full
/// reply-stream window waits and is sent, so a flow-controlled upload
/// completes. Pre-fix the grant drainer dropped the refused grant with a
/// warning, and the caller's `send` waited on credit that never came.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn a_refused_request_grant_is_retried_not_dropped() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let _serve = server
        .serve_rpc_client_stream(
            "collect",
            Arc::new(CollectingHandler { seen: seen.clone() }),
        )
        .expect("serve_rpc_client_stream");
    // On the SERVER: its channel-keyed frames are the caller's reply
    // channel — REQUEST_GRANTs, and the terminal at the very end. The
    // refusals are spent on the first grant's attempts.
    let window = upload_window::UploadWindow::install(&server);
    window.refuse_next(3);
    let mut call = caller
        .call_client_stream(
            server.node_id(),
            "collect",
            CallOptions {
                request_window_initial: Some(2),
                ..CallOptions::default()
            },
        )
        .await
        .expect("call_client_stream");
    for i in 0..10u8 {
        tokio::time::timeout(Duration::from_secs(10), call.send(Bytes::from(vec![i])))
            .await
            .expect("an upload must not stall on a dropped grant")
            .expect("send");
    }
    tokio::time::timeout(Duration::from_secs(10), call.finish())
        .await
        .expect("finish")
        .expect("finish");
    assert_eq!(window.refused(), 3, "the grants under test were refused");
    let bodies: Vec<u8> = seen.lock().iter().map(|b| b[0]).collect();
    assert_eq!(bodies, (0..10).collect::<Vec<u8>>());
}
