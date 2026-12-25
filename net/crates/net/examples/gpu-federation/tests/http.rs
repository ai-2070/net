// SPDX-License-Identifier: MIT OR Apache-2.0
//! The HTTP endpoint over a live federation: real mesh nodes and real signed
//! readiness. Requests enter at the router, without a TCP port.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use net_gpu_federation_ingress::federation::{Federation, ModelSpec, SiteSpec};
use net_gpu_federation_ingress::router;

const KEY: &str = "test-key";

fn site(name: &'static str) -> SiteSpec {
    SiteSpec {
        name,
        region: "test",
        partner: false,
        pool_per_model: false,
        gpu: "H100",
        slots: 1,
        tokens_per_sec: 100,
        queue: 0,
        ready_within: Duration::from_millis(50),
        models: vec![ModelSpec {
            name: "small",
            cold: None,
        }],
    }
}

async fn stand_up(sites: Vec<SiteSpec>) -> (Arc<Federation>, Router) {
    let federation = Arc::new(
        Federation::stand_up(sites, 1, true)
            .await
            .expect("stand up"),
    );
    let app = router(federation.clone(), 0, KEY.to_string());
    (federation, app)
}

async fn post(app: &Router, key: &str, body: Value) -> Response {
    app.clone()
        .oneshot(
            Request::post("/v1/chat/completions")
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .expect("request"),
        )
        .await
        .expect("infallible")
}

fn chat(stream: bool, max_tokens: u32) -> Value {
    json!({"model": "small", "stream": stream, "max_tokens": max_tokens,
           "messages": [{"role": "user", "content": "three short words"}]})
}

async fn text(response: Response) -> String {
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    String::from_utf8(bytes.to_vec()).expect("utf-8")
}

async fn error_code(response: Response) -> String {
    let body: Value = serde_json::from_str(&text(response).await).expect("json");
    body["error"]["code"].as_str().expect("code").to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_arrives_whole_or_as_a_stream() {
    let (federation, app) = stand_up(vec![site("a")]).await;

    let response = post(&app, KEY, chat(false, 20)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_str(&text(response).await).expect("json");
    assert_eq!(body["system_fingerprint"], "a");
    assert_eq!(body["usage"]["prompt_tokens"], 3);
    assert_eq!(body["usage"]["completion_tokens"], 20);
    let content = body["choices"][0]["message"]["content"]
        .as_str()
        .expect("text");
    assert_eq!(content.split_whitespace().count(), 20);

    let response = post(&app, KEY, chat(true, 20)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let body = text(response).await;
    let data: Vec<&str> = body
        .lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .collect();
    assert_eq!(data.last(), Some(&"[DONE]"));
    let chunks: Vec<Value> = data[..data.len() - 1]
        .iter()
        .map(|d| serde_json::from_str(d).expect("json"))
        .collect();
    let tokens: usize = chunks
        .iter()
        .filter_map(|c| c["choices"][0]["delta"]["content"].as_str())
        .map(|t| t.split_whitespace().count())
        .sum();
    assert_eq!(tokens, 20);
    let end = chunks.last().expect("a final chunk");
    assert_eq!(end["choices"][0]["finish_reason"], "length");
    assert_eq!(end["system_fingerprint"], "a");
    assert_eq!(
        federation.sites[0].usage().len(),
        2,
        "one record per request"
    );
}

/// One site is full: the request lands on the other. Both full: a 503 before
/// any body, with nothing billed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_site_is_avoided_and_a_full_federation_is_a_503() {
    let (federation, app) = stand_up(vec![site("a"), site("b")]).await;
    federation.sites[0].occupy("small", 3_000).expect("idle");
    let response = post(&app, KEY, chat(false, 8)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_str(&text(response).await).expect("json");
    assert_eq!(body["system_fingerprint"], "b");

    // `b` frees its slot at the end of the answer above, a moment from now.
    while federation.sites[1].occupy("small", 3_000).is_none() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let response = post(&app, KEY, chat(true, 8)).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
    assert_eq!(error_code(response).await, "overloaded");
    let billed: usize = federation.sites.iter().map(|s| s.usage().len()).sum();
    assert_eq!(billed, 1);
}

/// A client that hangs up cancels the call at the site, which then neither
/// finishes nor bills it. Without the cancel the answer would complete in 1 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_hangs_up_cancels_the_call() {
    let (federation, app) = stand_up(vec![site("a")]).await;
    let response = post(&app, KEY, chat(true, 100)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    body.frame().await.expect("a first chunk").expect("frame");
    drop(body);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(federation.sites[0].served(), 0);
    assert!(federation.sites[0].usage().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bad_requests_are_refused_before_the_mesh() {
    let (federation, app) = stand_up(vec![site("a")]).await;
    for key in ["", "test-kez", "test-key-and-more"] {
        let response = post(&app, key, chat(false, 8)).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{key:?}");
    }
    let mut unknown = chat(false, 8);
    unknown["model"] = json!("absent");
    let response = post(&app, KEY, unknown).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(error_code(response).await, "model_not_found");
    for tokens in [0, 32_769] {
        let response = post(&app, KEY, chat(false, tokens)).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{tokens}");
    }
    let response = post(&app, KEY, json!({"model": "small"})).await;
    assert!(response.status().is_client_error());
    assert_eq!(error_code(response).await, "invalid_body");
    let site = &federation.sites[0];
    assert_eq!((site.served(), site.refused()), (0, 0));
}
