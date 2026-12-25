// SPDX-License-Identifier: MIT OR Apache-2.0
//! A site's cluster, when it is a real server that speaks OpenAI's HTTP API:
//! vLLM, LM Studio, llama.cpp and others.
//!
//! The client's request goes to the server as it came, apart from the model's
//! name, and the answer comes back as the server wrote it. What the server does
//! not say, how long a new request would wait, is estimated by [`Waits`].

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures::stream::{self, BoxStream};
use futures::StreamExt;
use parking_lot::Mutex;
use serde_json::{json, Value};

use crate::federation::{Backend, Error, InferRequest, Piece, Speeds, PIECE_BYTES};
use crate::wait::Waits;

/// How often the server is asked whether it is up and how much it holds.
const POLL: Duration = Duration::from_secs(1);
/// A busy server answers late, so this is long.
const POLL_WITHIN: Duration = Duration::from_secs(5);
const CONNECT_WITHIN: Duration = Duration::from_secs(2);
/// How long measuring its speed may take. LM Studio loads the model first.
const MEASURE_WITHIN: Duration = Duration::from_secs(120);
/// Four-digit numbers in the prompt that measures reading: one to two thousand
/// tokens, which fits the smallest context window in use.
const LONG_PROMPT: usize = 400;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Up to and without `/v1`, such as `http://127.0.0.1:8000`. No TLS: the
    /// server is on this machine or next to it.
    pub url: String,
    /// The server's name for the model.
    pub model: String,
    pub api_key: Option<String>,
    /// Requests it runs at once: vLLM's `--max-num-seqs`, or the number of
    /// parallel requests set in LM Studio.
    pub slots: usize,
    /// How many more may wait there before the site refuses.
    pub queue: usize,
}

struct Inner {
    config: ServerConfig,
    http: reqwest::Client,
    waits: Mutex<Waits>,
    /// Cleared by any failure, set by the next poll that succeeds.
    up: AtomicBool,
    changed: OnceLock<Box<dyn Fn() + Send + Sync>>,
    speeds: OnceLock<Speeds>,
}

/// One server, which runs one model.
pub struct Server {
    inner: Arc<Inner>,
    poll: tokio::task::JoinHandle<()>,
}

impl Server {
    /// Fails when the server does not answer or does not have the model.
    pub async fn connect(config: ServerConfig) -> Result<Self, Error> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(CONNECT_WITHIN)
            .build()?;
        let inner = Arc::new(Inner {
            waits: Mutex::new(Waits::new(config.slots, config.queue)),
            config,
            http,
            up: AtomicBool::new(true),
            changed: OnceLock::new(),
            speeds: OnceLock::new(),
        });
        let models: Value = serde_json::from_str(&inner.get("/v1/models").await?)?;
        let models: Vec<&str> = models["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|model| model["id"].as_str())
            .collect();
        if !models.contains(&inner.config.model.as_str()) {
            let (url, model) = (&inner.config.url, &inner.config.model);
            return Err(format!("{url} has no model {model:?}, only {models:?}").into());
        }
        let watched = Arc::downgrade(&inner);
        let poll = tokio::spawn(async move {
            loop {
                tokio::time::sleep(POLL).await;
                let Some(inner) = watched.upgrade() else {
                    return;
                };
                inner.poll().await;
            }
        });
        Ok(Self { inner, poll })
    }

    /// Measure how fast the server reads a prompt and writes an answer, with
    /// a few short requests of its own. For before the site joins: other work
    /// on the server makes it look slow. `None` when it cannot be told.
    pub async fn measure(&self) -> Option<Speeds> {
        let measured = tokio::time::timeout(MEASURE_WITHIN, self.inner.measure()).await;
        let speeds = measured.ok().flatten()?;
        Some(*self.inner.speeds.get_or_init(|| speeds))
    }

    /// Find out how many requests the server runs at once, by sending it
    /// `sent`: the ones that begin before any is over run together. `sent`
    /// itself means that many or more. `None` when it cannot be told.
    pub async fn count_slots(&self, sent: usize) -> Option<usize> {
        let one = |_| self.inner.begins_and_ends();
        let all = futures::future::join_all((0..sent).map(one));
        let times = tokio::time::timeout(MEASURE_WITHIN, all).await.ok()?;
        let times = times.into_iter().collect::<Option<Vec<_>>>()?;
        let first_over = times.iter().map(|(_, ends)| *ends).min()?;
        Some(
            times
                .iter()
                .filter(|(begins, _)| *begins < first_over)
                .count(),
        )
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.poll.abort();
    }
}

impl Inner {
    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let url = format!("{}{path}", self.config.url.trim_end_matches('/'));
        let request = self.http.request(method, url);
        match &self.config.api_key {
            Some(key) => request.bearer_auth(key),
            None => request,
        }
    }

    async fn get(&self, path: &str) -> Result<String, reqwest::Error> {
        let request = self.request(reqwest::Method::GET, path);
        let response = request.timeout(POLL_WITHIN).send().await?;
        response.error_for_status()?.text().await
    }

    async fn poll(&self) {
        let up = self.get("/v1/models").await.is_ok();
        let ours = self.waits.lock().open();
        // Only vLLM has these. Without them, requests that reach the server
        // some other way go unseen.
        let total = match self.get("/metrics").await {
            Ok(metrics) if up => requests_held(&metrics),
            _ => None,
        };
        let mut moved = self.up.swap(up, Ordering::Relaxed) != up;
        if let Some(total) = total {
            moved |= self.waits.lock().observe_total(total, ours, Instant::now());
        }
        if moved {
            self.changed();
        }
    }

    /// When the first word of an answer arrives, and when it is complete.
    async fn begins_and_ends(&self) -> Option<(Instant, Instant)> {
        let body = json!({"model": self.config.model, "max_tokens": 64, "temperature": 0,
            "stream": true,
            "messages": [{"role": "user", "content": "Count from 1 to 200."}]});
        let request = self.request(reqwest::Method::POST, "/v1/chat/completions");
        let request = request.header("content-type", "application/json");
        let response = request.body(body.to_string()).send().await.ok()?;
        let mut bytes = response.error_for_status().ok()?.bytes_stream();
        let (mut unread, mut begins) = (Vec::new(), None);
        while let Some(more) = bytes.next().await {
            unread.extend_from_slice(&more.ok()?);
            while let Some(end) = unread.iter().position(|byte| *byte == b'\n') {
                let line: Vec<u8> = unread.drain(..=end).collect();
                let line = String::from_utf8_lossy(&line);
                let data = line
                    .strip_prefix("data:")
                    .map(str::trim)
                    .unwrap_or_default();
                if begins.is_none() && !word(data).is_empty() {
                    begins = Some(Instant::now());
                }
            }
        }
        Some((begins?, Instant::now()))
    }

    /// How long an answer of at most `tokens` to `prompt` takes, and the
    /// tokens in and out.
    async fn time(&self, prompt: String, tokens: u32) -> Option<(f64, u32, u32)> {
        let body = json!({"model": self.config.model, "max_tokens": tokens, "temperature": 0,
            "messages": [{"role": "user", "content": prompt}]});
        let begun = Instant::now();
        let request = self.request(reqwest::Method::POST, "/v1/chat/completions");
        let request = request.header("content-type", "application/json");
        let response = request.body(body.to_string()).send().await.ok()?;
        let answer = response.error_for_status().ok()?.text().await.ok()?;
        let took = begun.elapsed().as_secs_f64();
        let mut usage = Usage::default();
        usage.read(&serde_json::from_str(&answer).ok()?);
        Some((
            took,
            usage.tokens_in - usage.cached.min(usage.tokens_in),
            usage.tokens_out,
        ))
    }

    /// Everything is measured against a request that does next to nothing, so
    /// the connection and the server's own overhead cancel out. The best of a
    /// few tries counts: disturbances only ever add time.
    async fn measure(&self) -> Option<Speeds> {
        // New numbers each time, or the server has the prompt cached.
        let numbers = |count: usize| -> String {
            let number = |_| rand::random_range(1000..10_000).to_string();
            (0..count).map(number).collect::<Vec<_>>().join(" ")
        };
        // This one may load the model.
        self.time(numbers(1), 1).await?;
        let (mut least, mut reads, mut writes) = (f64::MAX, f64::MAX, f64::MAX);
        let mut least_read = 0;
        let mut tokens = (0, 0);
        for _ in 0..3 {
            let (took, read, _) = self.time(numbers(1), 1).await?;
            least = least.min(took);
            least_read = read;
            let (took, read, _) = self.time(numbers(LONG_PROMPT), 1).await?;
            reads = reads.min(took);
            tokens.0 = read;
        }
        for _ in 0..2 {
            let prompt = format!("{} Count from 1 to 200.", numbers(1));
            let (took, _, written) = self.time(prompt, 64).await?;
            writes = writes.min(took);
            tokens.1 = written;
        }
        let speed = |tokens: u32, took: f64| {
            let took = took - least;
            // Shorter than this is noise.
            (tokens >= 16 && took > 0.002).then(|| (f64::from(tokens) / took) as u32)
        };
        Some(Speeds {
            reads: speed(tokens.0.saturating_sub(least_read), reads)?,
            writes: speed(tokens.1.saturating_sub(1), writes)?,
        })
    }

    fn changed(&self) {
        if let Some(changed) = self.changed.get() {
            changed();
        }
    }

    /// The server is no use for now. The poll finds out when it is again.
    fn failed(&self, why: &str) -> Piece {
        eprintln!("{}: {why}", self.config.url);
        self.up.store(false, Ordering::Relaxed);
        self.changed();
        Piece::Unavailable
    }

    /// The body to send, and whether the client asked for usage in the stream.
    fn body(&self, request: &InferRequest) -> Option<(Value, bool)> {
        let mut body: Value = serde_json::from_str(request.body.as_deref()?).ok()?;
        body.as_object()?;
        body["model"] = json!(self.config.model);
        let wants_usage = body["stream_options"]["include_usage"] == json!(true);
        if body["stream"] == json!(true) {
            if !body["stream_options"].is_object() {
                body["stream_options"] = json!({});
            }
            body["stream_options"]["include_usage"] = json!(true);
        }
        Some((body, wants_usage))
    }
}

/// The text in one event of a streamed answer. Some servers send events
/// without any before the request has a slot.
pub fn word(event: &str) -> String {
    let event: Value = serde_json::from_str(event).unwrap_or_default();
    let delta = &event["choices"][0]["delta"];
    // Models that think first put that in a field of its own.
    let text = ["content", "reasoning_content", "reasoning"].map(|field| delta[field].as_str());
    text.into_iter().flatten().collect()
}

/// Requests a vLLM server holds, running and waiting, from its metrics.
fn requests_held(metrics: &str) -> Option<usize> {
    let mut held = None;
    for line in metrics.lines() {
        if line.starts_with("vllm:num_requests_running{")
            || line.starts_with("vllm:num_requests_waiting{")
        {
            let value: f64 = line.rsplit(' ').next()?.parse().ok()?;
            held = Some(held.unwrap_or(0) + value as usize);
        }
    }
    held
}

/// A request's place at the server, given up when this is dropped.
struct Place {
    inner: Arc<Inner>,
    id: u64,
    complete: bool,
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut waits = self.inner.waits.lock();
        waits.finish(self.id, self.complete, Instant::now());
    }
}

impl Backend for Server {
    fn estimate(&self, _model: &str) -> Option<Duration> {
        if !self.inner.up.load(Ordering::Relaxed) {
            return None;
        }
        self.inner.waits.lock().estimate()
    }

    fn run(&self, _model: &str, request: &InferRequest) -> Option<BoxStream<'static, Piece>> {
        let inner = self.inner.clone();
        let Some((body, wants_usage)) = inner.body(request) else {
            let body = json!({"error": {"message": "the request has no JSON body",
                "type": "invalid_request_error", "code": "invalid_body"}});
            let status = 400;
            let body = body.to_string();
            return Some(stream::iter([Piece::Rejected { status, body }]).boxed());
        };
        let id = inner.waits.lock().admit(Instant::now())?;
        let place = Place {
            id,
            inner,
            complete: false,
        };
        Some(
            stream::once(answer(place, body, wants_usage))
                .flatten()
                .boxed(),
        )
    }

    fn speeds(&self) -> Option<Speeds> {
        self.inner.speeds.get().copied()
    }

    fn on_change(&self, changed: Box<dyn Fn() + Send + Sync>) {
        let _ = self.inner.changed.set(changed);
    }
}

/// Send the request, and turn what comes back into pieces.
async fn answer(place: Place, body: Value, wants_usage: bool) -> BoxStream<'static, Piece> {
    let one = |piece| stream::iter([piece]).boxed();
    let inner = place.inner.clone();
    let sent = inner
        .request(reqwest::Method::POST, "/v1/chat/completions")
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await;
    let response = match sent {
        Ok(response) => response,
        Err(error) => return one(inner.failed(&error.to_string())),
    };
    let status = response.status();
    if !status.is_success() {
        let text = response.text().await.unwrap_or_default();
        // The key, the model's name and the load are the site's affair.
        let ours = matches!(status.as_u16(), 401 | 403 | 404 | 408 | 429);
        if ours || !status.is_client_error() {
            return one(inner.failed(&format!("{status}")));
        }
        // Some servers repeat the whole request in the error.
        let text = if text.len() > PIECE_BYTES {
            let message = &text[..text.floor_char_boundary(PIECE_BYTES / 4)];
            json!({"error": {"message": message, "type": "invalid_request_error"}}).to_string()
        } else {
            text
        };
        return one(Piece::Rejected {
            status: status.as_u16(),
            body: text,
        });
    }
    if body["stream"] == json!(true) {
        let events = Events {
            place,
            bytes: response.bytes_stream().boxed(),
            unread: Vec::new(),
            wants_usage,
            usage: Usage::default(),
            over: false,
        };
        return stream::unfold(events, Events::next).boxed();
    }
    let Ok(text) = response.text().await else {
        // Cut off: ending without a last piece says so.
        return stream::empty().boxed();
    };
    let Ok(object) = serde_json::from_str::<Value>(&text) else {
        return one(inner.failed("the answer is not JSON"));
    };
    let mut place = place;
    place.complete = true;
    let mut usage = Usage::default();
    usage.read(&object);
    stream::iter([Piece::Chunk(text), usage.end()]).boxed()
}

#[derive(Default)]
struct Usage {
    tokens_in: u32,
    tokens_out: u32,
    cached: u32,
}

impl Usage {
    /// Take the counts from `object`, if it has them.
    fn read(&mut self, object: &Value) {
        let usage = &object["usage"];
        let count = |value: &Value| value.as_u64().unwrap_or(0) as u32;
        if usage.is_object() {
            self.tokens_in = count(&usage["prompt_tokens"]);
            self.tokens_out = count(&usage["completion_tokens"]);
            self.cached = count(&usage["prompt_tokens_details"]["cached_tokens"]);
        }
    }

    fn end(&self) -> Piece {
        Piece::End {
            tokens_in: self.tokens_in,
            tokens_out: self.tokens_out,
            cached: self.cached,
        }
    }
}

/// The server-sent events of one answer.
struct Events {
    place: Place,
    bytes: BoxStream<'static, reqwest::Result<axum::body::Bytes>>,
    unread: Vec<u8>,
    wants_usage: bool,
    usage: Usage,
    over: bool,
}

impl Events {
    /// The next piece. `None` before [`Piece::End`]: the server failed.
    async fn next(mut self) -> Option<(Piece, Self)> {
        if self.over {
            return None;
        }
        loop {
            while let Some(end) = self.unread.iter().position(|byte| *byte == b'\n') {
                let line: Vec<u8> = self.unread.drain(..=end).collect();
                let line = String::from_utf8_lossy(&line);
                let Some(data) = line.strip_prefix("data:").map(str::trim) else {
                    continue;
                };
                if data == "[DONE]" {
                    self.over = true;
                    self.place.complete = true;
                    return Some((self.usage.end(), self));
                }
                let object: Value = serde_json::from_str(data).ok()?;
                if object.get("error").is_some_and(|error| !error.is_null()) {
                    eprintln!("{}: {data}", self.place.inner.config.url);
                    return None;
                }
                self.usage.read(&object);
                let only_usage = object["choices"].as_array().is_some_and(Vec::is_empty);
                if only_usage && !self.wants_usage {
                    continue;
                }
                return Some((Piece::Chunk(data.to_string()), self));
            }
            let more = self.bytes.next().await?.ok()?;
            self.unread.extend_from_slice(&more);
        }
    }
}
