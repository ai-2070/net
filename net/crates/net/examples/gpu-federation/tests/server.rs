// SPDX-License-Identifier: MIT OR Apache-2.0
//! The HTTP endpoint over sites whose cluster is a real server. The server
//! here is a stand-in that behaves like vLLM: a fixed number of requests at
//! once, first come first served, and metrics that say how many it holds.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::StreamExt;
use http_body_util::BodyExt;
use parking_lot::Mutex;
use serde_json::{json, Value};
use tower::ServiceExt;

use net_gpu_federation_ingress::federation::{Backend, Federation, ModelSpec, SiteSpec};
use net_gpu_federation_ingress::router;
use net_gpu_federation_ingress::server::{Server, ServerConfig};

const KEY: &str = "test-key";
const PER_WORD: Duration = Duration::from_millis(10);

/// The stand-in's state, and what a test may change about it.
struct Fake {
    slots: tokio::sync::Semaphore,
    held: AtomicUsize,
    /// Requests it claims to hold besides.
    others: AtomicUsize,
    /// Everything answers 500.
    broken: AtomicBool,
    /// Answers stop after the third word.
    cuts_off: AtomicBool,
    completed: AtomicUsize,
    bodies: Mutex<Vec<Value>>,
    /// Prompt words read a second, when that takes any time.
    reads: AtomicUsize,
}

/// Counts a request as held until it is over or its client is gone.
struct Held(Arc<Fake>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.held.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Fake {
    async fn start(slots: usize) -> (Arc<Self>, ServerConfig) {
        let fake = Arc::new(Self {
            slots: tokio::sync::Semaphore::new(slots),
            held: AtomicUsize::new(0),
            others: AtomicUsize::new(0),
            broken: AtomicBool::new(false),
            cuts_off: AtomicBool::new(false),
            completed: AtomicUsize::new(0),
            bodies: Mutex::new(Vec::new()),
            reads: AtomicUsize::new(0),
        });
        let app = Router::new()
            .route("/v1/models", get(models))
            .route("/metrics", get(metrics))
            .route("/v1/chat/completions", post(complete))
            .layer(DefaultBodyLimit::max(16 << 20))
            .with_state(fake.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ServerConfig {
            url: format!("http://{}", listener.local_addr().unwrap()),
            model: "org/Small-7B".into(),
            api_key: None,
            slots,
            queue: 4,
        };
        tokio::spawn(async move { axum::serve(listener, app).await });
        (fake, config)
    }

    fn held(&self) -> usize {
        self.held.load(Ordering::SeqCst)
    }
}

async fn models(State(fake): State<Arc<Fake>>) -> Response {
    if fake.broken.load(Ordering::SeqCst) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    Json(json!({"object": "list", "data": [{"id": "org/Small-7B"}]})).into_response()
}

async fn metrics(State(fake): State<Arc<Fake>>) -> String {
    let held = fake.held() + fake.others.load(Ordering::SeqCst);
    format!(
        "# TYPE vllm:num_requests_running gauge\n\
         vllm:num_requests_running{{model_name=\"m\"}} {held}.0\n\
         vllm:num_requests_waiting{{model_name=\"m\"}} 0.0\n\
         vllm:num_requests_waiting_by_reason{{reason=\"capacity\"}} 7.0\n"
    )
}

/// Answers with `max_tokens` words: w0, w1, and so on.
async fn complete(State(fake): State<Arc<Fake>>, Json(body): Json<Value>) -> Response {
    fake.bodies.lock().push(body.clone());
    if fake.broken.load(Ordering::SeqCst) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    if body["temperature"] == json!(-1) {
        let error = json!({"error": {"message": "temperature must not be negative"}});
        return (StatusCode::BAD_REQUEST, Json(error)).into_response();
    }
    fake.held.fetch_add(1, Ordering::SeqCst);
    let held = Held(fake.clone());
    let words = body["max_tokens"].as_u64().unwrap_or(16);
    let model = body["model"].clone();
    let mut usage = json!({"prompt_tokens": 7, "completion_tokens": words,
        "prompt_tokens_details": {"cached_tokens": 5}});
    if body["stream"] != json!(true) {
        let _slot = fake.slots.acquire().await.unwrap();
        let reads = fake.reads.load(Ordering::SeqCst);
        if reads > 0 {
            let prompt = body["messages"][0]["content"].as_str().unwrap_or_default();
            let tokens = prompt.split_whitespace().count();
            usage = json!({"prompt_tokens": tokens, "completion_tokens": words});
            tokio::time::sleep(Duration::from_secs_f64(tokens as f64 / reads as f64)).await;
        }
        tokio::time::sleep(PER_WORD * words.min(64) as u32).await;
        let text: Vec<String> = (0..words).map(|n| format!("w{n}")).collect();
        fake.completed.fetch_add(1, Ordering::SeqCst);
        return Json(
            json!({"id": "x", "model": model, "usage": usage, "choices": [{"index": 0,
            "message": {"role": "assistant", "content": text.join(" "),
                "tool_calls": [{"id": "call-1"}]},
            "finish_reason": "tool_calls"}]}),
        )
        .into_response();
    }
    let with_usage = body["stream_options"]["include_usage"] == json!(true);
    let (tx, rx) = futures::channel::mpsc::unbounded::<Result<String, std::io::Error>>();
    tokio::spawn(async move {
        let _held = held;
        let gone = async {
            while !tx.is_closed() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let send = |object: Value| {
            let _ = tx.unbounded_send(Ok(format!("data: {object}\r\n\r\n")));
        };
        let write = async {
            let _slot = fake.slots.acquire().await.unwrap();
            for n in 0..words {
                tokio::time::sleep(PER_WORD).await;
                if n == 3 && fake.cuts_off.load(Ordering::SeqCst) {
                    return;
                }
                send(json!({"model": model, "choices": [
                    {"index": 0, "delta": {"content": format!("w{n} ")}, "finish_reason": null}]}));
            }
            send(json!({"model": model, "choices": [
                {"index": 0, "delta": {}, "finish_reason": "stop"}]}));
            if with_usage {
                send(json!({"model": model, "choices": [], "usage": usage}));
            }
            let _ = tx.unbounded_send(Ok("data: [DONE]\n\n".into()));
            fake.completed.fetch_add(1, Ordering::SeqCst);
        };
        tokio::select! { () = gone => {}, () = write => {} }
    });
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        Body::from_stream(rx),
    )
        .into_response()
}

fn site(name: &'static str, slots: usize) -> SiteSpec {
    SiteSpec {
        name,
        region: "test",
        partner: false,
        pool_per_model: false,
        gpu: "RTX 4090",
        slots,
        tokens_per_sec: 100,
        queue: 4,
        ready_within: Duration::from_secs(2),
        models: vec![ModelSpec {
            name: "small",
            cold: None,
        }],
    }
}

/// One site per stand-in, named a, b and so on, behind one endpoint.
async fn stand_up(slots: &[usize]) -> (Vec<Arc<Fake>>, Arc<Federation>, Router) {
    let (mut fakes, mut sites) = (Vec::new(), Vec::new());
    for (name, slots) in ["a", "b"].into_iter().zip(slots) {
        let (fake, config) = Fake::start(*slots).await;
        let server = Server::connect(config).await.expect("the server is up");
        fakes.push(fake);
        sites.push((
            site(name, *slots),
            Some(Arc::new(server) as Arc<dyn Backend>),
        ));
    }
    let federation = Federation::stand_up_with(sites, &[""], Duration::ZERO, true)
        .await
        .expect("stand up");
    let federation = Arc::new(federation);
    let app = router(federation.clone(), 0, KEY.to_string());
    (fakes, federation, app)
}

async fn post_chat(app: &Router, body: Value) -> Response {
    let request = Request::post("/v1/chat/completions")
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    app.clone().oneshot(request).await.unwrap()
}

fn chat(stream: bool, words: u32) -> Value {
    json!({"model": "small", "stream": stream, "max_tokens": words,
           "messages": [{"role": "user", "content": "hello"}]})
}

async fn text(response: Response) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// The events of a stream, without the last if it is `[DONE]`, and whether it
/// was.
fn events(body: &str) -> (Vec<Value>, bool) {
    let mut data: Vec<&str> = body
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .collect();
    let done = data.pop_if(|last| *last == "[DONE]").is_some();
    let events = data.iter().map(|d| serde_json::from_str(d).unwrap());
    (events.collect(), done)
}

fn written(events: &[Value]) -> String {
    let words = events
        .iter()
        .filter_map(|event| event["choices"][0]["delta"]["content"].as_str());
    words.collect()
}

async fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !holds() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_servers_own_words_reach_the_client() {
    let (fakes, federation, app) = stand_up(&[2]).await;

    let response = post_chat(&app, chat(true, 5)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let (stream, done) = events(&text(response).await);
    assert!(done);
    assert_eq!(written(&stream), "w0 w1 w2 w3 w4 ");
    let last = stream.last().unwrap();
    assert_eq!(last["choices"][0]["finish_reason"], "stop");
    assert_eq!(last["model"], "small", "the federation's name for it");
    assert_eq!(last["system_fingerprint"], "a");
    let sent = fakes[0].bodies.lock().last().cloned().unwrap();
    assert_eq!(sent["model"], "org/Small-7B", "the server's name for it");

    let mut asks_usage = chat(true, 5);
    asks_usage["stream_options"] = json!({"include_usage": true});
    let (stream, _) = events(&text(post_chat(&app, asks_usage).await).await);
    assert_eq!(stream.last().unwrap()["usage"]["completion_tokens"], 5);

    // Whole, with a prompt far beyond one packet and parts the endpoint knows
    // nothing about.
    let long = "word ".repeat(60_000);
    let mut whole = chat(false, 5);
    whole["messages"][0]["content"] = json!([{"type": "text", "text": long}]);
    whole["tools"] = json!([{"type": "function"}]);
    let response = post_chat(&app, whole).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_str(&text(response).await).unwrap();
    let message = &body["choices"][0]["message"];
    assert_eq!(message["content"], "w0 w1 w2 w3 w4");
    assert_eq!(message["tool_calls"][0]["id"], "call-1");
    let sent = fakes[0].bodies.lock().last().cloned().unwrap();
    assert_eq!(sent["messages"][0]["content"][0]["text"], json!(long));
    assert_eq!(sent["tools"][0]["type"], "function");

    // An answer far beyond one packet, in one piece.
    let response = post_chat(&app, chat(false, 20_000)).await;
    let body: Value = serde_json::from_str(&text(response).await).unwrap();
    let content = body["choices"][0]["message"]["content"].as_str().unwrap();
    assert!(content.ends_with(" w19999"));

    // Billed with the server's own counts.
    let usage = federation.sites[0].usage();
    let counts: Vec<_> = usage.iter().map(|u| (u.tokens_in, u.tokens_out)).collect();
    assert_eq!(counts, [(7, 5), (7, 5), (7, 5), (7, 20_000)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_request_gets_the_servers_answer_and_is_not_tried_elsewhere() {
    let (fakes, federation, app) = stand_up(&[2, 2]).await;
    let mut wrong = chat(true, 5);
    wrong["temperature"] = json!(-1);
    let response = post_chat(&app, wrong).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(body["error"]["message"], "temperature must not be negative");
    let asked: usize = fakes.iter().map(|fake| fake.bodies.lock().len()).sum();
    assert_eq!(asked, 1);
    assert!(federation.sites.iter().all(|site| site.usage().is_empty()));
}

/// No request fails while one of two servers does, and it is used again once
/// it recovers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_server_is_left_out_until_it_recovers() {
    let (fakes, federation, app) = stand_up(&[2, 2]).await;
    fakes[0].broken.store(true, Ordering::SeqCst);
    for _ in 0..12 {
        let response = post_chat(&app, chat(false, 2)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_str(&text(response).await).unwrap();
        assert_eq!(body["system_fingerprint"], "b");
    }
    fakes[0].broken.store(false, Ordering::SeqCst);
    let (ingress, a) = (&federation.ingresses[0], federation.sites[0].node_id());
    let ready = |site| ingress.ranked("small").unwrap().contains(&site);
    eventually("the first is ready again", || ready(a)).await;
    // Two idle sites may both be chosen, so leave only the first.
    fakes[1].others.store(6, Ordering::SeqCst);
    let b = federation.sites[1].node_id();
    eventually("the second is full", || !ready(b)).await;
    let response = post_chat(&app, chat(false, 2)).await;
    let body: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(body["system_fingerprint"], "a");
}

/// The server stops mid-answer: an error, and nothing that looks complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_off_answer_does_not_pass_for_a_whole_one() {
    let (fakes, federation, app) = stand_up(&[2]).await;
    fakes[0].cuts_off.store(true, Ordering::SeqCst);
    let (stream, done) = events(&text(post_chat(&app, chat(true, 9)).await).await);
    assert!(!done);
    assert_eq!(written(&stream), "w0 w1 w2 ");
    assert_eq!(stream.last().unwrap()["error"]["code"], "upstream_failed");
    assert!(federation.sites[0].usage().is_empty());
}

/// A client that hangs up frees the server, in the middle of its answer and
/// in the queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_hangs_up_frees_the_server() {
    let (fakes, _federation, app) = stand_up(&[1]).await;
    let response = post_chat(&app, chat(true, 3_000)).await;
    let mut body = response.into_body().into_data_stream();
    body.next().await.expect("it has begun").unwrap();
    let queued = {
        let app = app.clone();
        tokio::spawn(async move { post_chat(&app, chat(true, 3_000)).await })
    };
    eventually("the second waits", || fakes[0].held() == 2).await;
    queued.abort();
    eventually("the second is gone", || fakes[0].held() == 1).await;
    drop(body);
    eventually("the first is gone", || fakes[0].held() == 0).await;
    assert_eq!(fakes[0].completed.load(Ordering::SeqCst), 0);
}

/// Work that reaches a server some other way counts too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_busy_with_other_work_is_avoided() {
    let (fakes, federation, app) = stand_up(&[2, 2]).await;
    for (busy, idle) in [(0, 1), (1, 0)] {
        fakes[busy].others.store(6, Ordering::SeqCst);
        fakes[idle].others.store(0, Ordering::SeqCst);
        let ingress = &federation.ingresses[0];
        let idle_id = federation.sites[idle].node_id();
        eventually("only the idle one is ready", || {
            ingress.ranked("small").unwrap() == [idle_id]
        })
        .await;
        for _ in 0..4 {
            let response = post_chat(&app, chat(false, 2)).await;
            let body: Value = serde_json::from_str(&text(response).await).unwrap();
            assert_eq!(body["system_fingerprint"], ["a", "b"][idle]);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_model_is_reported_at_the_start() {
    let (_fake, mut config) = Fake::start(1).await;
    config.model = "absent".into();
    let error = Server::connect(config).await.err().expect("refused");
    assert!(error.to_string().contains("org/Small-7B"), "{error}");
}

/// Two servers that differ only in speed: each finds out its own, the ingress
/// hears of both, and a long prompt goes to the faster reader.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_prompt_goes_to_the_server_that_reads_faster() {
    let mut sites = Vec::new();
    for (name, reads) in [("a", 1_000), ("b", 4_000)] {
        let (fake, config) = Fake::start(4).await;
        fake.reads.store(reads, Ordering::SeqCst);
        let server = Server::connect(config).await.unwrap();
        let speeds = server.measure().await.expect("it can be measured");
        // The stand-in's timers are a little late, never early.
        let near =
            |found: u32, real: usize| (real * 3 / 4..=real * 11 / 10).contains(&(found as usize));
        assert!(near(speeds.reads, reads), "{speeds:?}");
        assert!(near(speeds.writes, 100), "{speeds:?}");
        sites.push((site(name, 4), Some(Arc::new(server) as Arc<dyn Backend>)));
    }
    let federation = Federation::stand_up_with(sites, &[""], Duration::ZERO, true).await;
    let federation = Arc::new(federation.expect("stand up"));
    let ingress = &federation.ingresses[0];
    eventually("both announce their speed", || {
        let known = |s: &net_gpu_federation_ingress::federation::Site| {
            ingress.reading_speed(s.node().node_id(), "small").is_some()
        };
        federation.sites.iter().all(known)
    })
    .await;
    let app = router(federation.clone(), 0, KEY.to_string());
    for n in 0..6 {
        let mut body = chat(false, 1);
        body["prompt_cache_key"] = json!(format!("conversation-{n}"));
        body["messages"][0]["content"] = json!(format!("{n} {}", "word ".repeat(2_000)));
        let answer = post_chat(&app, body).await;
        assert_eq!(answer.status(), StatusCode::OK);
        text(answer).await;
    }
    let served = federation.sites.iter().map(|s| s.usage().len());
    assert_eq!(served.collect::<Vec<_>>(), [0, 6]);
}
