// SPDX-License-Identifier: MIT OR Apache-2.0
//! An OpenAI-style HTTP endpoint in front of a GPU federation ingress node.
//!
//! A serverless function posts to `/v1/chat/completions` over plain HTTP and
//! needs no Net code. This process holds the mesh sessions and the
//! organization credentials, places the call, and streams the answer back.
//!
//! A site runs its requests on a real server ([`server`]), whose answers pass
//! through as they are, or simulates it. Then the text is filler and prompt
//! tokens are counted as words. Everything between is real either way.

pub mod check;
// The example's own module. `tests/` of the SDK drives the parts unused here.
#[allow(dead_code)]
#[path = "../../../sdk/examples/gpu_federation/federation.rs"]
pub mod federation;
pub mod load;
pub mod nodes;
pub mod server;
pub mod wait;

use std::convert::Infallible;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use federation::{Answer, Federation, InferEvent, InferRequest, Ingress};

const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_MAX_TOKENS: u32 = 64;
const MAX_TOKENS: u32 = 32_768;
/// How often a request is placed again after `Busy`, before the client is told.
const ATTEMPTS: u32 = 5;
const BACKOFF: Duration = Duration::from_millis(50);

/// The ingress node this endpoint fronts.
enum Front {
    /// One of a federation that runs in this process.
    Of(Arc<Federation>, usize),
    Alone(Box<Ingress>),
}

impl Front {
    fn ingress(&self) -> &Ingress {
        match self {
            Self::Of(federation, index) => &federation.ingresses[*index],
            Self::Alone(ingress) => ingress,
        }
    }
}

struct App {
    front: Front,
    models: Vec<String>,
    api_key: String,
}

/// The endpoint for one ingress node. Every request must carry
/// `Authorization: Bearer <api_key>`.
pub fn router(federation: Arc<Federation>, ingress: usize, api_key: String) -> Router {
    let mut models: Vec<String> = federation
        .sites
        .iter()
        .flat_map(|site| site.spec().models.iter().map(|m| m.name.to_string()))
        .collect();
    models.sort();
    models.dedup();
    routes(Front::Of(federation, ingress), models, api_key)
}

/// [`router`] for an ingress whose sites run elsewhere, offering `models`.
pub fn router_for(ingress: Ingress, models: Vec<String>, api_key: String) -> Router {
    routes(Front::Alone(Box::new(ingress)), models, api_key)
}

fn routes(front: Front, models: Vec<String>, api_key: String) -> Router {
    Router::new()
        .route("/v1/models", get(list_models))
        .route("/v1/chat/completions", post(chat))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(Arc::new(App {
            front,
            models,
            api_key,
        }))
}

#[derive(Deserialize)]
struct ChatRequest {
    model: String,
    messages: Vec<Message>,
    #[serde(alias = "max_completion_tokens")]
    max_tokens: Option<u32>,
    /// OpenAI's field for requests that share a prompt's beginning. They go to
    /// the site that last read it, if it is not too busy.
    prompt_cache_key: Option<String>,
    #[serde(default)]
    stream: bool,
}

#[derive(Deserialize)]
struct Message {
    /// Text, a list of parts, or nothing beside a tool call.
    #[serde(default)]
    content: Value,
}

/// Every word of text in a message's content.
fn words(content: &Value) -> usize {
    match content {
        Value::String(text) => text.split_whitespace().count(),
        Value::Array(parts) => parts.iter().map(|part| words(&part["text"])).sum(),
        _ => 0,
    }
}

/// An error in the shape OpenAI clients parse.
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    fn body(&self) -> Value {
        let kind = if self.status.is_server_error() {
            "server_error"
        } else {
            "invalid_request_error"
        };
        json!({"error": {"message": self.message, "type": kind, "code": self.code}})
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.status, Json(self.body())).into_response();
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        }
        response
    }
}

fn upstream(error: federation::Error) -> ApiError {
    // The detail names nodes and credentials, so it stays on this side.
    eprintln!("inference call failed: {error}");
    ApiError::new(
        StatusCode::BAD_GATEWAY,
        "upstream_failed",
        "the inference call failed",
    )
}

impl App {
    fn authorize(&self, headers: &HeaderMap) -> Result<(), ApiError> {
        let given = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .unwrap_or_default();
        // Compare every byte, so timing says nothing about where they differ.
        let same = given.len() == self.api_key.len()
            && given
                .bytes()
                .zip(self.api_key.bytes())
                .fold(0, |diff, (a, b)| diff | (a ^ b))
                == 0;
        if same && !self.api_key.is_empty() {
            Ok(())
        } else {
            Err(ApiError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
                "missing or wrong API key",
            ))
        }
    }
}

async fn list_models(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    app.authorize(&headers)?;
    let data: Vec<Value> = app
        .models
        .iter()
        .map(|id| json!({"id": id, "object": "model", "created": 0, "owned_by": "net"}))
        .collect();
    Ok(Json(json!({"object": "list", "data": data})))
}

async fn chat(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<Response, ApiError> {
    app.authorize(&headers)?;
    let Json(body) = body.map_err(|e| ApiError::new(e.status(), "invalid_body", e.body_text()))?;
    let chat = ChatRequest::deserialize(&body)
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, "invalid_body", e.to_string()))?;
    if !app.models.contains(&chat.model) {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "model_not_found",
            format!("no site serves the model {:?}", chat.model),
        ));
    }
    let max_tokens = chat.max_tokens.unwrap_or(DEFAULT_MAX_TOKENS);
    if chat.messages.is_empty() || !(1..=MAX_TOKENS).contains(&max_tokens) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_value",
            format!("messages must not be empty and max_tokens must be 1 to {MAX_TOKENS}"),
        ));
    }
    let words: usize = chat.messages.iter().map(|m| words(&m.content)).sum();
    let request = InferRequest {
        tokens_in: words as u32,
        tokens_out: max_tokens,
        conversation: chat.prompt_cache_key.map(|key| {
            let mut hasher = std::hash::DefaultHasher::new();
            key.hash(&mut hasher);
            hasher.finish()
        }),
        body: Some(body.to_string()),
    };

    // The status line is sent only once a site has started, so a full
    // federation is a clean 503 and not a broken stream.
    let answer = app
        .front
        .ingress()
        .open(&chat.model, &request, ATTEMPTS, BACKOFF)
        .await
        .map_err(upstream)?
        .map_err(|_| {
            ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "overloaded",
                "every site is full; try again",
            )
        })?;
    if let Some((status, body)) = answer.rejected() {
        // The server's own words: they say what is wrong with the request.
        let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST);
        let json = [(header::CONTENT_TYPE, "application/json")];
        return Ok((status, json, body.to_string()).into_response());
    }
    let head = Head {
        id: format!("chatcmpl-{:032x}", rand::random::<u128>()),
        created: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        model: chat.model,
    };
    if chat.stream {
        Ok(stream(head, answer))
    } else {
        collect(head, answer, &request).await
    }
}

/// The fields every response object repeats.
struct Head {
    id: String,
    created: u64,
    model: String,
}

impl Head {
    /// `site` is reported as `system_fingerprint`, the field OpenAI defines for
    /// the backend that produced an answer.
    fn object(&self, object: &str, site: Option<&str>, choice: Value) -> Value {
        json!({
            "id": self.id, "object": object, "created": self.created, "model": self.model,
            "system_fingerprint": site, "choices": [choice],
        })
    }
}

/// What a server sent, under the federation's name for the model and with the
/// site that answered.
fn relayed(head: &Head, site: &str, data: &str) -> Result<Value, federation::Error> {
    let mut object: Value = serde_json::from_str(data)?;
    object["model"] = json!(head.model);
    object["system_fingerprint"] = json!(site);
    Ok(object)
}

fn filler(tokens: u32) -> String {
    "token ".repeat(tokens as usize)
}

async fn collect(
    head: Head,
    mut answer: Answer,
    request: &InferRequest,
) -> Result<Response, ApiError> {
    let mut text = String::new();
    let mut from = None;
    let mut whole = None;
    while let Some(event) = answer.next().await {
        match event.map_err(upstream)? {
            InferEvent::Tokens { count } => text.push_str(&filler(count)),
            InferEvent::Done { site, .. } => from = Some(site),
            InferEvent::Chunk { site, data, .. } => {
                whole = Some(relayed(&head, &site, &data).map_err(upstream)?);
            }
            InferEvent::Busy { .. } | InferEvent::Later { .. } | InferEvent::Rejected { .. } => {
                return Err(upstream("refused after the answer began".into()));
            }
        }
    }
    if let Some(whole) = whole {
        return Ok(Json(whole).into_response());
    }
    let mut body = head.object(
        "chat.completion",
        from.as_deref(),
        json!({"index": 0, "finish_reason": "length",
               "message": {"role": "assistant", "content": text}}),
    );
    body["usage"] = json!({
        "prompt_tokens": request.tokens_in,
        "completion_tokens": request.tokens_out,
        "total_tokens": request.tokens_in + request.tokens_out,
    });
    Ok(Json(body).into_response())
}

/// Server-sent events. When the client hangs up the body is dropped, which
/// drops the [`Answer`] and cancels the call at the site.
fn stream(head: Head, answer: Answer) -> Response {
    enum Step {
        Next(Box<Answer>),
        /// A real server's answer has begun, so it brings its own last chunk.
        Relay(Box<Answer>),
        Finish,
        End,
    }
    let chunks = futures::stream::unfold(
        (head, Step::Next(Box::new(answer))),
        |(head, step)| async move {
            let (mut answer, relays) = match step {
                Step::Next(answer) => (answer, false),
                Step::Relay(answer) => (answer, true),
                Step::Finish => {
                    return Some((Event::default().data("[DONE]"), (head, Step::End)));
                }
                Step::End => return None,
            };
            let chunk = |site: Option<&str>, delta: Value, finish: Option<&str>| {
                let choice = json!({"index": 0, "delta": delta, "finish_reason": finish});
                Event::default().data(
                    head.object("chat.completion.chunk", site, choice)
                        .to_string(),
                )
            };
            let (event, next) = match answer.next().await {
                Some(Ok(InferEvent::Tokens { count })) => (
                    chunk(
                        None,
                        json!({"role": "assistant", "content": filler(count)}),
                        None,
                    ),
                    Step::Next(answer),
                ),
                Some(Ok(InferEvent::Chunk { site, data, .. })) => {
                    match relayed(&head, &site, &data) {
                        Ok(object) => (
                            Event::default().data(object.to_string()),
                            Step::Relay(answer),
                        ),
                        Err(error) => (
                            Event::default().data(upstream(error).body().to_string()),
                            Step::End,
                        ),
                    }
                }
                Some(Ok(InferEvent::Done { .. })) if relays => {
                    (Event::default().data("[DONE]"), Step::End)
                }
                Some(Ok(InferEvent::Done { site, .. })) => {
                    (chunk(Some(&site), json!({}), Some("length")), Step::Finish)
                }
                // The status is already sent. Report the failure in the stream and
                // leave out `[DONE]`, so it cannot pass for a complete answer.
                Some(Ok(
                    InferEvent::Busy { .. }
                    | InferEvent::Later { .. }
                    | InferEvent::Rejected { .. },
                ))
                | None => (
                    Event::default().data(
                        upstream("the answer stopped early".into())
                            .body()
                            .to_string(),
                    ),
                    Step::End,
                ),
                Some(Err(error)) => (
                    Event::default().data(upstream(error).body().to_string()),
                    Step::End,
                ),
            };
            Some((event, (head, next)))
        },
    );
    Sse::new(futures::StreamExt::map(chunks, Ok::<_, Infallible>)).into_response()
}
