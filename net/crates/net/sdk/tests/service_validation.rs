//! Optional runtime validation of nRPC bodies against a described service
//! (`docs/internal/plans/NRPC_SERVICE_RETURN_TYPES_PLAN.md`, phase 8).
//!
//! Each of the four checks is exercised over a real two-node call: a
//! provider checking requests and its own replies, a caller checking its
//! own requests and the replies it gets. The handlers here are deliberately
//! loose (they take and return any JSON value), so it is the schema, not
//! the Rust type, that decides.

#![cfg(feature = "validate")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::mesh_rpc::{CallOptionsTyped, Codec, RpcError};
use net_sdk::service_descriptor::{DescribedServeError, ServiceDescriptor};
use net_sdk::service_validation::{
    provider_violation, Checks, Direction, SchemaViolation, ServiceValidator, Side,
    ValidatedCallError, ValidatorError, NRPC_SCHEMA_REPLY_INVALID, NRPC_SCHEMA_REQUEST_REJECTED,
    SCHEMA_VIOLATION_MARKER,
};
use serde_json::{json, Value};

const PSK: [u8; 32] = [0x42u8; 32];
const REQUEST: &str = r#"{"type":"object","properties":{"text":{"type":"string"}},"required":["text"],"additionalProperties":false}"#;
const REPLY: &str =
    r#"{"type":"object","properties":{"summary":{"type":"string"}},"required":["summary"]}"#;

fn described() -> ServiceDescriptor {
    ServiceDescriptor::new()
        .with_input_schema(REQUEST)
        .with_output_schema(REPLY)
        .with_contract("2")
}

async fn mesh() -> Mesh {
    MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .build()
        .await
        .unwrap()
}

/// Two started, handshaken nodes: `(caller, provider)`.
async fn pair() -> (Mesh, Mesh) {
    let (caller, provider) = (mesh().await, mesh().await);
    let addr = provider.inner().local_addr();
    let key = *provider.inner().public_key();
    let (provider_id, caller_id) = (provider.inner().node_id(), caller.inner().node_id());
    let (accepted, connected) = tokio::join!(provider.inner().accept(caller_id), async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        caller.inner().connect(addr, &key, provider_id).await
    });
    accepted.expect("accept");
    connected.expect("connect");
    caller.start().expect("start");
    provider.start().expect("start");
    (caller, provider)
}

/// A handler that echoes `text` as `summary`, except that the text
/// `"break"` makes it return a reply its own schema rejects. Counts its
/// runs, so a test can tell a refused request from one the handler saw.
fn summarize(runs: Arc<AtomicUsize>) -> impl Fn(Value) -> SummarizeFuture + Send + Sync + 'static {
    move |request: Value| {
        runs.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            Ok(match request["text"].as_str() {
                Some("break") => json!({ "digest": "not what was declared" }),
                text => json!({ "summary": text }),
            })
        })
    }
}
type SummarizeFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send>>;

async fn call(caller: &Mesh, provider: &Mesh, request: Value) -> Result<Value, RpcError> {
    caller
        .call_typed(
            provider.inner().node_id(),
            "summarize",
            &request,
            CallOptionsTyped::default(),
        )
        .await
}

fn violation(result: Result<Value, ValidatedCallError>) -> SchemaViolation {
    match result {
        Err(ValidatedCallError::Violation(violation)) => violation,
        other => panic!("expected a schema violation, got {other:?}"),
    }
}

/// A provider that checks requests answers a mismatched one itself: the
/// handler does not run, and the caller gets the reserved status with the
/// marked body, which reads back as a typed violation. A request
/// that matches is served as usual.
///
/// Inverse: drop the `checks.requests` branch from `ValidatingHandler` —
/// the handler runs on the bad request and `runs` is 1, not 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provider_refuses_a_request_its_schema_rejects() {
    let (caller, provider) = pair().await;
    let runs = Arc::new(AtomicUsize::new(0));
    let _serving = provider
        .serve_rpc_typed_validated(
            "summarize",
            Codec::Json,
            described(),
            Checks::REQUESTS,
            summarize(runs.clone()),
        )
        .expect("serve");

    let refused = call(&caller, &provider, json!({ "text": 7 }))
        .await
        .unwrap_err();
    assert_eq!(runs.load(Ordering::SeqCst), 0, "the handler did not run");
    let RpcError::ServerError {
        status, message, ..
    } = &refused
    else {
        panic!("expected a server error, got {refused:?}");
    };
    assert_eq!(*status, NRPC_SCHEMA_REQUEST_REJECTED);
    assert!(
        message.starts_with(&format!("{SCHEMA_VIOLATION_MARKER}request: ")),
        "{message}"
    );
    let reported = provider_violation("summarize", &refused).expect("a typed violation");
    assert_eq!(
        (reported.side, reported.direction),
        (Side::Provider, Direction::Request)
    );
    assert!(reported.detail.contains("/text"), "{reported}");

    // A field the schema does not allow is refused too.
    let extra = call(&caller, &provider, json!({ "text": "t", "mode": "x" })).await;
    assert!(provider_violation("summarize", &extra.unwrap_err()).is_some());
    assert_eq!(runs.load(Ordering::SeqCst), 0);

    let served = call(&caller, &provider, json!({ "text": "net" }))
        .await
        .expect("a matching request is served");
    assert_eq!(served, json!({ "summary": "net" }));
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // Replies are not checked here: the handler's broken reply goes out.
    let unchecked = call(&caller, &provider, json!({ "text": "break" }))
        .await
        .expect("reply checks are off");
    assert_eq!(unchecked, json!({ "digest": "not what was declared" }));
}

/// A provider that checks its own replies never hands a broken one to the
/// caller as a success. The handler ran; the reply is withheld and the
/// caller is told the provider broke its contract.
///
/// Inverse: drop the `checks.replies` branch from `ValidatingHandler` —
/// the broken reply arrives as `Ok` and the first assertion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_providers_own_broken_reply_is_withheld() {
    let (caller, provider) = pair().await;
    let runs = Arc::new(AtomicUsize::new(0));
    let _serving = provider
        .serve_rpc_typed_validated(
            "summarize",
            Codec::Json,
            described(),
            Checks::REPLIES,
            summarize(runs.clone()),
        )
        .expect("serve");

    let withheld = call(&caller, &provider, json!({ "text": "break" }))
        .await
        .unwrap_err();
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the handler ran");
    let RpcError::ServerError { status, .. } = &withheld else {
        panic!("expected a server error, got {withheld:?}");
    };
    assert_eq!(*status, NRPC_SCHEMA_REPLY_INVALID);
    let reported = provider_violation("summarize", &withheld).expect("a typed violation");
    assert_eq!(
        (reported.side, reported.direction),
        (Side::Provider, Direction::Reply)
    );
    // The verdict names the schema rule that failed and nothing from the
    // reply the provider withheld.
    assert_eq!(reported.detail, "the reply does not satisfy `/required`");
    let RpcError::ServerError { message, .. } = &withheld else {
        unreachable!()
    };
    assert!(!message.contains("not what was declared"), "{message}");

    // Requests are not checked here: one the schema rejects reaches the
    // handler, whose reply still has to match.
    let served = call(&caller, &provider, json!({ "text": "net", "mode": "x" }))
        .await
        .expect("request checks are off");
    assert_eq!(served, json!({ "summary": "net" }));
}

/// A caller checks its own request before sending, and the reply before
/// returning it, against what the provider announced. A request that fails
/// is never sent; a reply that fails is an error, not a value. The provider
/// here checks nothing, so every verdict is the caller's.
///
/// Inverse: return `Ok` from `checked_request` without checking — the bad
/// request is sent and `runs` is 1 where 0 is asserted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_checks_against_what_the_provider_announced() {
    let (caller, provider) = pair().await;
    let provider_id = provider.inner().node_id();
    let runs = Arc::new(AtomicUsize::new(0));
    let _serving = provider
        .serve_rpc_typed_described(
            "summarize",
            Codec::Json,
            described(),
            summarize(runs.clone()),
        )
        .expect("serve");

    // Build the validator from discovery, once the whole description is
    // held. Before that it is refused, not built from half.
    let mut announced = None;
    for _ in 0..500 {
        announced = caller.service_descriptor(provider_id, "summarize");
        if announced
            .as_ref()
            .is_some_and(|a| a.fingerprint_matches() && a.input_schema.is_some())
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let announced = announced.expect("the provider announced the service");
    let validator = ServiceValidator::from_announced("summarize", &announced).expect("whole");

    let checked = |request: Value, checks: Checks| {
        let (caller, validator) = (&caller, &validator);
        async move {
            caller
                .call_typed_validated::<Value, Value>(
                    provider_id,
                    "summarize",
                    &request,
                    CallOptionsTyped::default(),
                    validator,
                    checks,
                )
                .await
        }
    };

    // Its own request: refused locally, nothing sent.
    let own = violation(checked(json!({ "text": 7 }), Checks::BOTH).await);
    assert_eq!(
        (own.side, own.direction),
        (Side::Caller, Direction::Request)
    );
    assert_eq!(runs.load(Ordering::SeqCst), 0, "nothing was sent");

    // The reply: the provider answered with something it did not declare.
    let reply = violation(checked(json!({ "text": "break" }), Checks::BOTH).await);
    assert_eq!(
        (reply.side, reply.direction),
        (Side::Caller, Direction::Reply)
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // A call that matches both ways returns the reply.
    let ok = checked(json!({ "text": "net" }), Checks::BOTH).await;
    assert_eq!(ok.expect("matches"), json!({ "summary": "net" }));

    // Each check is its own switch. With only requests checked, the broken
    // reply is returned; with only replies checked, the bad request is sent.
    let unchecked_reply = checked(json!({ "text": "break" }), Checks::REQUESTS).await;
    assert_eq!(
        unchecked_reply.expect("reply checks are off"),
        json!({ "digest": "not what was declared" })
    );
    let before = runs.load(Ordering::SeqCst);
    let sent = checked(json!({ "text": "net", "mode": "x" }), Checks::REPLIES).await;
    assert_eq!(
        sent.expect("request checks are off"),
        json!({ "summary": "net" })
    );
    assert_eq!(
        runs.load(Ordering::SeqCst),
        before + 1,
        "the request was sent"
    );

    // The same checks through the routed call.
    let routed = caller
        .call_service_typed_validated::<Value, Value>(
            "summarize",
            &json!({ "text": 7 }),
            CallOptionsTyped::default(),
            &validator,
            Checks::REQUESTS,
        )
        .await;
    assert_eq!(violation(routed).side, Side::Caller);
}

/// A caller that validates sees the provider's verdict as the same typed
/// error, saying it was the provider that checked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_providers_verdict_reaches_a_validating_caller_typed() {
    let (caller, provider) = pair().await;
    let runs = Arc::new(AtomicUsize::new(0));
    let _serving = provider
        .serve_rpc_typed_validated(
            "summarize",
            Codec::Json,
            described(),
            Checks::BOTH,
            summarize(runs),
        )
        .expect("serve");
    // The caller checks nothing itself, so the request goes out.
    let validator = ServiceValidator::compile("summarize", &described()).expect("compile");
    let call = |request: Value| {
        let (caller, validator, provider_id) = (&caller, &validator, provider.inner().node_id());
        async move {
            caller
                .call_typed_validated::<Value, Value>(
                    provider_id,
                    "summarize",
                    &request,
                    CallOptionsTyped::default(),
                    validator,
                    Checks::NONE,
                )
                .await
        }
    };
    let request = violation(call(json!({ "text": 7 })).await);
    assert_eq!(
        (request.side, request.direction),
        (Side::Provider, Direction::Request)
    );
    let reply = violation(call(json!({ "text": "break" })).await);
    assert_eq!(
        (reply.side, reply.direction),
        (Side::Provider, Direction::Reply)
    );
}

/// The status alone is not a schema violation: an application may use the
/// same code for its own ends. Without the marked body a checking provider
/// answers with, the error stays an ordinary server error.
#[tokio::test]
async fn an_applications_own_use_of_the_status_is_not_a_violation() {
    let server_error = |status, message: &str| RpcError::ServerError {
        status,
        message: message.into(),
        headers: vec![],
    };
    let unmarked = server_error(NRPC_SCHEMA_REQUEST_REJECTED, "the application's own 0x8002");
    assert_eq!(provider_violation("svc", &unmarked), None);

    // The marker on another status is not one either, nor is a marker
    // that names the other direction.
    for (status, body) in [
        (0x9000, "net-schema-violation:request: x"),
        (
            NRPC_SCHEMA_REQUEST_REJECTED,
            "net-schema-violation:reply: x",
        ),
        (NRPC_SCHEMA_REPLY_INVALID, "net-schema-violation:request: x"),
    ] {
        assert_eq!(
            provider_violation("svc", &server_error(status, body)),
            None,
            "{status:#x} {body}"
        );
    }
    assert_eq!(provider_violation("svc", &RpcError::Cancelled), None);

    let marked = server_error(NRPC_SCHEMA_REPLY_INVALID, "net-schema-violation:reply: x");
    let reported = provider_violation("svc", &marked).expect("status and marker agree");
    assert_eq!(
        (reported.side, reported.direction, reported.detail.as_str()),
        (Side::Provider, Direction::Reply, "x")
    );
}

/// Checks that cannot run are refused when the service is registered, and
/// nothing is left behind: not the service, not its description.
#[tokio::test]
async fn checks_that_cannot_run_are_refused_at_registration() {
    let mesh = mesh().await;
    let handler = |request: Value| async move { Ok::<_, String>(request) };

    // No request schema to check requests against.
    let reply_only = ServiceDescriptor::new().with_output_schema(REPLY);
    let refused = mesh.serve_rpc_typed_validated(
        "summarize",
        Codec::Json,
        reply_only.clone(),
        Checks::BOTH,
        handler,
    );
    assert!(matches!(
        refused,
        Err(DescribedServeError::Validation(ValidatorError::NoSchema {
            direction: Direction::Request,
            ..
        }))
    ));

    // A schema that refers outside itself is never compiled, so never
    // fetched.
    let remote =
        ServiceDescriptor::new().with_output_schema(r#"{"$ref":"https://example.com/reply.json"}"#);
    let refused =
        mesh.serve_rpc_typed_validated("summarize", Codec::Json, remote, Checks::REPLIES, handler);
    assert!(matches!(
        refused,
        Err(DescribedServeError::Validation(ValidatorError::BadSchema {
            direction: Direction::Reply,
            ..
        }))
    ));

    assert_eq!(mesh.inner().local_service_descriptor("summarize"), None);
    // The name is free, and the checks it can run are accepted.
    let _serving = mesh
        .serve_rpc_typed_validated(
            "summarize",
            Codec::Json,
            reply_only,
            Checks::REPLIES,
            handler,
        )
        .expect("reply checks have a schema");
    assert!(mesh.inner().local_service_descriptor("summarize").is_some());
}

/// The provider's checks wrap any unary handler, working on the bodies as
/// bytes: this is what a language binding forwards to. A raw handler that
/// answers with an error of its own is passed through, since only a
/// success is a reply in the declared shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_checks_wrap_a_raw_handler() {
    use net_sdk::mesh_rpc::RpcStatus;
    use net_sdk::mesh_rpc::{RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload};

    /// Answers `{"summary": …}`, a broken reply for the text `break`, and
    /// an application error for the text `fail`.
    struct Raw;
    #[async_trait::async_trait]
    impl RpcHandler for Raw {
        async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
            let request: Value = serde_json::from_slice(&ctx.payload.body).unwrap();
            let body = match request["text"].as_str() {
                Some("fail") => {
                    return Err(RpcHandlerError::Application {
                        code: 0x9000,
                        message: "the handler's own error".into(),
                    })
                }
                Some("break") => json!([1, 2, 3]),
                text => json!({ "summary": text }),
            };
            Ok(RpcResponsePayload {
                status: RpcStatus::Ok,
                headers: vec![],
                body: serde_json::to_vec(&body).unwrap().into(),
            })
        }
    }

    let (caller, provider) = pair().await;
    let _serving = provider
        .serve_rpc_validated(
            "summarize",
            described().with_codec("json"),
            Checks::BOTH,
            Arc::new(Raw),
        )
        .expect("serve");

    let ok = call(&caller, &provider, json!({ "text": "net" })).await;
    assert_eq!(ok.expect("matches"), json!({ "summary": "net" }));

    let request = call(&caller, &provider, json!({ "text": 7 }))
        .await
        .unwrap_err();
    let reported = provider_violation("summarize", &request).expect("typed");
    assert_eq!(reported.direction, Direction::Request);

    let reply = call(&caller, &provider, json!({ "text": "break" }))
        .await
        .unwrap_err();
    let reported = provider_violation("summarize", &reply).expect("typed");
    assert_eq!(reported.direction, Direction::Reply);

    // The handler's own error is not a reply to check: it arrives as it is.
    let own = call(&caller, &provider, json!({ "text": "fail" }))
        .await
        .unwrap_err();
    assert!(
        matches!(&own, RpcError::ServerError { status: 0x9000, .. }),
        "{own:?}"
    );
    assert_eq!(provider_violation("summarize", &own), None);

    // A description in another codec cannot be checked at all.
    let refused = provider.serve_rpc_validated(
        "binary",
        described().with_codec("postcard"),
        Checks::BOTH,
        Arc::new(Raw),
    );
    assert!(matches!(
        refused,
        Err(DescribedServeError::Validation(
            ValidatorError::NotJson { .. }
        ))
    ));
}

/// A caller that asks for a check its validator has no schema for gets an
/// error before anything is sent, not a call that passes every body.
#[tokio::test]
async fn a_caller_check_with_no_schema_is_refused_before_sending() {
    let mesh = mesh().await;
    let reply_only = ServiceDescriptor::new().with_output_schema(REPLY);
    let validator = ServiceValidator::compile("summarize", &reply_only).expect("compile");
    // No provider exists: a call that was sent would fail with NoRoute.
    let refused = mesh
        .call_service_typed_validated::<Value, Value>(
            "summarize",
            &json!({}),
            CallOptionsTyped::default(),
            &validator,
            Checks::BOTH,
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(ValidatedCallError::Validator(ValidatorError::NoSchema {
                direction: Direction::Request,
                ..
            }))
        ),
        "{refused:?}"
    );
}

// ---------------------------------------------------------------------------
// Streams: the response schema describes one item, and every item is checked
// ---------------------------------------------------------------------------

const TICK: &str =
    r#"{"type":"object","properties":{"seq":{"type":"integer"}},"required":["seq"]}"#;
const TICK_REQUEST: &str = r#"{"type":"object","properties":{"count":{"type":"integer"},"bad_at":{"type":"integer"}},"required":["count"]}"#;

fn ticks() -> ServiceDescriptor {
    ServiceDescriptor::new()
        .with_input_schema(TICK_REQUEST)
        .with_output_schema(TICK)
}

/// What a `ticks` handler saw of its own stream.
#[derive(Default)]
struct Produced {
    /// Handler invocations.
    runs: AtomicUsize,
    /// Items the sink accepted.
    queued: AtomicUsize,
    /// Set when a send reported the sink closed.
    stopped: std::sync::atomic::AtomicBool,
}

/// A handler that emits `count` items `{"seq": i}`, except that item
/// `bad_at` is `{"oops": i}`, which the item schema rejects. It stops at
/// the first send the sink refuses.
fn tick_handler(
    produced: Arc<Produced>,
) -> impl Fn(Value, net_sdk::mesh_rpc::ResponseSinkTyped<Value>) -> TickFuture + Send + Sync + 'static
{
    move |request: Value, sink| {
        let produced = produced.clone();
        produced.runs.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let count = request["count"].as_u64().unwrap_or(0);
            let bad_at = request["bad_at"].as_u64();
            for seq in 0..count {
                let item = if Some(seq) == bad_at {
                    json!({ "oops": seq })
                } else {
                    json!({ "seq": seq })
                };
                if sink.send_wait(&item).await.is_err() {
                    produced.stopped.store(true, Ordering::SeqCst);
                    break;
                }
                produced.queued.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            Ok(())
        })
    }
}
type TickFuture = std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>;

/// A provider that checks its stream withholds the first item its schema
/// rejects and every item after it, and ends the stream with the
/// reply-invalid status instead of a clean close. The items before it were
/// valid and arrive. The handler sees its sink refuse the item.
///
/// Inverse: return `inner.call(ctx, sink)` unchecked from
/// `ValidatingStreamingHandler` — the broken item arrives as an `Ok` item
/// and the stream closes cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provider_withholds_a_stream_item_its_schema_rejects() {
    use futures::StreamExt;
    let (caller, provider) = pair().await;
    let produced = Arc::new(Produced::default());
    let _serving = provider
        .serve_rpc_streaming_typed_validated(
            "ticks",
            Codec::Json,
            ticks(),
            Checks::BOTH,
            tick_handler(produced.clone()),
        )
        .expect("serve");
    let open = |request: Value| {
        let (caller, provider_id) = (&caller, provider.inner().node_id());
        async move {
            caller
                .call_streaming_typed::<Value, Value>(
                    provider_id,
                    "ticks",
                    &request,
                    CallOptionsTyped::default(),
                )
                .await
        }
    };

    // Item 2 of 6 is broken: 0 and 1 arrive, then the verdict, then nothing.
    let mut stream = open(json!({ "count": 6, "bad_at": 2 }))
        .await
        .expect("open");
    let mut items = Vec::new();
    while let Some(item) = stream.next().await {
        items.push(item);
    }
    assert_eq!(items.len(), 3, "{items:?}");
    assert_eq!(items[0].as_ref().unwrap(), &json!({ "seq": 0 }));
    assert_eq!(items[1].as_ref().unwrap(), &json!({ "seq": 1 }));
    let verdict = items[2].as_ref().unwrap_err();
    let RpcError::ServerError { status, .. } = verdict else {
        panic!("expected a server error, got {verdict:?}");
    };
    assert_eq!(*status, NRPC_SCHEMA_REPLY_INVALID);
    let reported = provider_violation("ticks", verdict).expect("a typed violation");
    assert_eq!(
        (reported.side, reported.direction),
        (Side::Provider, Direction::Reply)
    );
    assert_eq!(reported.detail, "the reply does not satisfy `/required`");
    // The handler was told: its sink refused the item, and it stopped.
    assert_eq!(produced.queued.load(Ordering::SeqCst), 2);
    assert!(produced.stopped.load(Ordering::SeqCst));

    // A stream whose items all match closes cleanly.
    let mut stream = open(json!({ "count": 3 })).await.expect("open");
    let mut seqs = Vec::new();
    while let Some(item) = stream.next().await {
        seqs.push(item.expect("every item matches")["seq"].as_u64().unwrap());
    }
    assert_eq!(seqs, [0, 1, 2]);

    // A request the schema rejects never reaches the handler.
    let runs = produced.runs.load(Ordering::SeqCst);
    let refused = match open(json!({ "count": "three" })).await {
        Err(error) => error,
        Ok(mut stream) => stream
            .next()
            .await
            .expect("a refused request ends the stream with an error")
            .unwrap_err(),
    };
    let reported = provider_violation("ticks", &refused).expect("a typed violation");
    assert_eq!(reported.direction, Direction::Request);
    assert_eq!(
        produced.runs.load(Ordering::SeqCst),
        runs,
        "the handler did not run"
    );
}

/// A refused item ends the stream at once. This handler sends one good
/// item, one its schema rejects, and then works on for a minute without
/// ever looking at what its sink reported (`send` reports nothing). The
/// caller gets the verdict straight away, and the handler is cancelled.
///
/// Inverse: await the handler before looking at the refusal in
/// `ValidatingStreamingHandler` — the caller waits out the minute and
/// this test times out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_item_ends_the_stream_without_waiting_for_the_handler() {
    use futures::StreamExt;
    let (caller, provider) = pair().await;
    let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let handler_finished = finished.clone();
    let _serving = provider
        .serve_rpc_streaming_typed_validated(
            "ticks",
            Codec::Json,
            ticks(),
            Checks::REPLIES,
            move |_request: Value, sink: net_sdk::mesh_rpc::ResponseSinkTyped<Value>| {
                let finished = handler_finished.clone();
                async move {
                    sink.send(&json!({ "seq": 0 }))?;
                    sink.send(&json!({ "oops": 1 }))?;
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    finished.store(true, Ordering::SeqCst);
                    Ok(())
                }
            },
        )
        .expect("serve");

    let started = std::time::Instant::now();
    let mut stream = caller
        .call_streaming_typed::<Value, Value>(
            provider.inner().node_id(),
            "ticks",
            &json!({ "count": 2 }),
            CallOptionsTyped::default(),
        )
        .await
        .expect("open");
    assert_eq!(stream.next().await.unwrap().unwrap(), json!({ "seq": 0 }));
    let verdict = tokio::time::timeout(std::time::Duration::from_secs(10), stream.next())
        .await
        .expect("the verdict does not wait for the handler")
        .expect("the stream ends with the verdict")
        .unwrap_err();
    let reported = provider_violation("ticks", &verdict).expect("a typed violation");
    assert_eq!(reported.direction, Direction::Reply);
    assert!(stream.next().await.is_none());
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    assert!(
        !finished.load(Ordering::SeqCst),
        "the handler was cancelled"
    );
}

/// A raw `ticks` handler that also records when the caller cancels: a
/// typed handler cannot see that, since a public sink keeps accepting
/// items after the caller has gone.
struct CancelAware {
    cancelled: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl net_sdk::mesh_rpc::RpcStreamingHandler for CancelAware {
    async fn call(
        &self,
        ctx: net_sdk::mesh_rpc::RpcContext,
        sink: net_sdk::mesh_rpc::RpcResponseSink,
    ) -> Result<(), net_sdk::mesh_rpc::RpcHandlerError> {
        let request: Value = serde_json::from_slice(&ctx.payload.body).unwrap();
        let bad_at = request["bad_at"].as_u64();
        for seq in 0..request["count"].as_u64().unwrap_or(0) {
            if ctx.cancellation.is_cancelled() {
                self.cancelled.store(true, Ordering::SeqCst);
                return Ok(());
            }
            let item = if Some(seq) == bad_at {
                json!({ "oops": seq })
            } else {
                json!({ "seq": seq })
            };
            sink.send(serde_json::to_vec(&item).unwrap());
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Ok(())
    }
}

/// A caller that checks a stream gets the violation in place of the first
/// item that fails, and the stream is cancelled there: nothing after it is
/// yielded, and the provider, which checks nothing here, is told to stop.
/// The items before it were valid and are yielded.
///
/// Inverse: skip the check in `ValidatedStream::item` — the broken item is
/// yielded as `Ok` and every item arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_checks_every_stream_item() {
    use futures::StreamExt;
    let (caller, provider) = pair().await;
    let provider_id = provider.inner().node_id();
    let produced = Arc::new(Produced::default());
    let _serving = provider
        .serve_rpc_streaming_typed_described(
            "ticks",
            Codec::Json,
            ticks(),
            tick_handler(produced.clone()),
        )
        .expect("serve");
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let _slow = provider
        .serve_rpc_streaming(
            "slow-ticks",
            Arc::new(CancelAware {
                cancelled: cancelled.clone(),
            }),
        )
        .expect("serve");
    let validator = Arc::new(ServiceValidator::compile("ticks", &ticks()).expect("compile"));
    let open = |request: Value, checks: Checks| {
        let (caller, validator) = (&caller, validator.clone());
        async move {
            caller
                .call_streaming_typed_validated::<Value, Value>(
                    provider_id,
                    "ticks",
                    &request,
                    CallOptionsTyped::default(),
                    validator,
                    checks,
                )
                .await
        }
    };

    let mut stream = open(json!({ "count": 200, "bad_at": 2 }), Checks::REPLIES)
        .await
        .expect("open");
    assert!(stream.call_id().is_some());
    assert_eq!(stream.next().await.unwrap().unwrap(), json!({ "seq": 0 }));
    assert_eq!(stream.next().await.unwrap().unwrap(), json!({ "seq": 1 }));
    let broken = match stream.next().await {
        Some(Err(ValidatedCallError::Violation(violation))) => violation,
        other => panic!("expected a schema violation, got {other:?}"),
    };
    assert_eq!(
        (broken.side, broken.direction),
        (Side::Caller, Direction::Reply)
    );
    // The first error is the last item, and the stream is gone.
    assert!(stream.next().await.is_none());
    assert_eq!(stream.call_id(), None);

    // The violation cancels the call: a provider still producing is told
    // to stop, long before its 2,000 items (ten seconds) are out.
    let mut slow = caller
        .call_streaming_typed_validated::<Value, Value>(
            provider_id,
            "slow-ticks",
            &json!({ "count": 2000, "bad_at": 1 }),
            CallOptionsTyped::default(),
            validator.clone(),
            Checks::REPLIES,
        )
        .await
        .expect("open");
    assert_eq!(slow.next().await.unwrap().unwrap(), json!({ "seq": 0 }));
    assert!(matches!(
        slow.next().await,
        Some(Err(ValidatedCallError::Violation(_)))
    ));
    assert!(slow.next().await.is_none());
    for _ in 0..300 {
        if cancelled.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        cancelled.load(Ordering::SeqCst),
        "the provider was not told to stop"
    );

    // With reply checks off the same stream is passed through as it is.
    let mut stream = open(json!({ "count": 4, "bad_at": 2 }), Checks::NONE)
        .await
        .expect("open");
    let mut items = Vec::new();
    while let Some(item) = stream.next().await {
        items.push(item.expect("unchecked"));
    }
    assert_eq!(items.len(), 4);
    assert_eq!(items[2], json!({ "oops": 2 }));

    // The caller's own request is checked before anything is sent.
    let runs = produced.runs.load(Ordering::SeqCst);
    let own = open(json!({ "count": "three" }), Checks::REQUESTS).await;
    assert!(
        matches!(&own, Err(ValidatedCallError::Violation(v))
            if v.side == Side::Caller && v.direction == Direction::Request),
        "{:?}",
        own.err()
    );
    assert_eq!(
        produced.runs.load(Ordering::SeqCst),
        runs,
        "nothing was sent"
    );

    // The same checks through the routed call.
    let routed = caller
        .call_service_streaming_typed_validated::<Value, Value>(
            "ticks",
            &json!({ "count": "three" }),
            CallOptionsTyped::default(),
            validator.clone(),
            Checks::REQUESTS,
        )
        .await;
    assert!(matches!(routed, Err(ValidatedCallError::Violation(_))));
}

/// A provider's verdict on a stream reaches a validating caller as the
/// same typed error, saying the provider checked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_providers_stream_verdict_reaches_a_validating_caller_typed() {
    use futures::StreamExt;
    let (caller, provider) = pair().await;
    let _serving = provider
        .serve_rpc_streaming_typed_validated(
            "ticks",
            Codec::Json,
            ticks(),
            Checks::REPLIES,
            tick_handler(Arc::new(Produced::default())),
        )
        .expect("serve");
    let validator = Arc::new(ServiceValidator::compile("ticks", &ticks()).expect("compile"));
    let mut stream = caller
        .call_streaming_typed_validated::<Value, Value>(
            provider.inner().node_id(),
            "ticks",
            &json!({ "count": 5, "bad_at": 1 }),
            CallOptionsTyped::default(),
            validator,
            Checks::NONE,
        )
        .await
        .expect("open");
    assert_eq!(stream.next().await.unwrap().unwrap(), json!({ "seq": 0 }));
    let verdict = match stream.next().await {
        Some(Err(ValidatedCallError::Violation(violation))) => violation,
        other => panic!("expected a schema violation, got {other:?}"),
    };
    assert_eq!(
        (verdict.side, verdict.direction),
        (Side::Provider, Direction::Reply)
    );
    assert!(stream.next().await.is_none());
}

/// Stream checks that cannot run are refused at registration, like the
/// unary ones.
#[tokio::test]
async fn stream_checks_that_cannot_run_are_refused_at_registration() {
    let mesh = mesh().await;
    let items_only = ServiceDescriptor::new().with_output_schema(TICK);
    let refused = mesh.serve_rpc_streaming_typed_validated(
        "ticks",
        Codec::Json,
        items_only.clone(),
        Checks::BOTH,
        tick_handler(Arc::new(Produced::default())),
    );
    assert!(matches!(
        refused,
        Err(DescribedServeError::Validation(ValidatorError::NoSchema {
            direction: Direction::Request,
            ..
        }))
    ));
    assert_eq!(mesh.inner().local_service_descriptor("ticks"), None);
    let _serving = mesh
        .serve_rpc_streaming_typed_validated(
            "ticks",
            Codec::Json,
            items_only,
            Checks::REPLIES,
            tick_handler(Arc::new(Produced::default())),
        )
        .expect("item checks have a schema");
}

/// Switching checks on does not change what a call can carry. An integer
/// beyond 64 bits survives a validated call in both directions, on a unary
/// call and on a stream, exactly as it does on an unvalidated one: the
/// bytes checked are the bytes sent, and a reply is decoded from the bytes
/// that were checked.
///
/// Inverse: decode the reply from a `serde_json::Value` in `decode_checked`
/// — the value comes back as a float and deserializing `u128` fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checks_do_not_change_what_a_call_can_carry() {
    use futures::StreamExt;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Wide {
        n: u128,
    }
    const WIDE: &str =
        r#"{"type":"object","properties":{"n":{"type":"integer","minimum":0}},"required":["n"]}"#;
    let descriptor = ServiceDescriptor::new()
        .with_input_schema(WIDE)
        .with_output_schema(WIDE);
    // Past `u64::MAX`, and past what an `f64` holds exactly.
    let wide = Wide {
        n: u128::from(u64::MAX) * 1_000 + 7,
    };

    let (caller, provider) = pair().await;
    let provider_id = provider.inner().node_id();
    let _unary = provider
        .serve_rpc_typed_validated(
            "wide",
            Codec::Json,
            descriptor.clone(),
            Checks::BOTH,
            |request: Wide| async move { Ok::<_, String>(request) },
        )
        .expect("serve");
    let _stream = provider
        .serve_rpc_streaming_typed_validated(
            "wide-stream",
            Codec::Json,
            descriptor.clone(),
            Checks::BOTH,
            |request: Wide, sink: net_sdk::mesh_rpc::ResponseSinkTyped<Wide>| async move {
                sink.send_wait(&request).await
            },
        )
        .expect("serve");
    let validator = Arc::new(ServiceValidator::compile("wide", &descriptor).expect("compile"));

    let echoed: Wide = caller
        .call_typed_validated(
            provider_id,
            "wide",
            &wide,
            CallOptionsTyped::default(),
            &validator,
            Checks::BOTH,
        )
        .await
        .expect("a wide integer passes every check");
    assert_eq!(echoed, wide);

    let mut stream = caller
        .call_streaming_typed_validated::<Wide, Wide>(
            provider_id,
            "wide-stream",
            &wide,
            CallOptionsTyped::default(),
            validator.clone(),
            Checks::BOTH,
        )
        .await
        .expect("open");
    assert_eq!(stream.next().await.unwrap().unwrap(), wide);
    assert!(stream.next().await.is_none());

    // The schema still applies to it: a negative number is refused.
    let negative = caller
        .call_typed_validated::<Value, Value>(
            provider_id,
            "wide",
            &json!({ "n": -1 }),
            CallOptionsTyped::default(),
            &validator,
            Checks::REQUESTS,
        )
        .await;
    assert!(matches!(negative, Err(ValidatedCallError::Violation(_))));
}
