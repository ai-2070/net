// SPDX-License-Identifier: MIT OR Apache-2.0
//! The two listeners. Clients come over HTTP, behind a proxy that ends their TLS.
//! The operator comes over a loopback port of their own, which that proxy does not
//! know, with a secret that is in the state directory.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Request, State as Shared};
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use axum::Router;
use http_body_util::BodyExt as _;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::contract::{self, Code, H_SIGNATURE};
use crate::forward::{now_ms, Forward, Reply};
use crate::ledger::CredentialId;
use crate::scope::ScopeDoc;
use crate::state::State;

/// The most requests at once.
pub const MAX_IN_FLIGHT: usize = 256;
/// The most bodies at once that are still on their way from one sender. Until a body is
/// there, nobody knows whether the sender is who it says.
pub const MAX_READING: usize = 64;
const MAX_HEADER_BYTES: usize = 16 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const OPERATOR_BYTES: u64 = 256 * 1024;
/// The most connections to the operator's port at once.
const OPERATORS: usize = 32;

#[derive(Clone)]
struct App {
    forward: Forward,
    room: Arc<Semaphore>,
    reading: Arc<Mutex<HashMap<String, usize>>>,
}

/// A body that is being read.
struct Reading<'a> {
    all: &'a Mutex<HashMap<String, usize>>,
    sender: String,
}

impl<'a> Reading<'a> {
    fn start(all: &'a Mutex<HashMap<String, usize>>, sender: String) -> Result<Self, Code> {
        let mut now = all.lock();
        let count = now.entry(sender.clone()).or_default();
        if *count >= MAX_READING {
            return Err(Code::Busy);
        }
        *count += 1;
        Ok(Self { all, sender })
    }
}

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        let mut now = self.all.lock();
        if let Some(count) = now.get_mut(&self.sender) {
            *count -= 1;
            if *count == 0 {
                now.remove(&self.sender);
            }
        }
    }
}

/// What the operator may ask.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Ask {
    /// Everything there is to see.
    Status,
    /// A new root token.
    IssueToken {
        /// What it allows.
        scope: ScopeDoc,
    },
    /// Revoke a token and everything made from it.
    RevokeToken {
        /// Its hash.
        id: String,
    },
    /// Disable a deployment's workload key.
    Disable {
        /// Its label.
        deployment: String,
    },
}

#[derive(Serialize, Deserialize)]
struct OperatorFile {
    addr: SocketAddr,
    secret: String,
}

#[derive(Serialize, Deserialize)]
struct Envelope {
    secret: String,
    ask: Ask,
}

/// A forward that listens.
pub struct Server {
    /// Where clients reach it.
    pub addr: SocketAddr,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Server {
    /// Start listening.
    pub async fn start(forward: Forward) -> Result<Self, String> {
        let text = |e: std::io::Error| e.to_string();
        let listener = TcpListener::bind(forward.config().listen)
            .await
            .map_err(text)?;
        let addr = listener.local_addr().map_err(text)?;

        let operator = TcpListener::bind(("127.0.0.1", 0)).await.map_err(text)?;
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).map_err(|e| e.to_string())?;
        let secret = hex::encode(secret);
        let file = OperatorFile {
            addr: operator.local_addr().map_err(text)?,
            secret: secret.clone(),
        };
        State::write_json(&forward.state().path("operator.json"), &file)
            .map_err(|e| e.to_string())?;

        let app = App {
            forward: forward.clone(),
            room: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
            reading: Arc::default(),
        };
        let router = Router::new().fallback(serve).with_state(app);
        let clients = tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                tracing::error!(error = %e, "listener ended");
            }
        });
        let operators = tokio::spawn(operate(operator, forward.clone(), secret));
        let sweeper = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                forward.sweep(now_ms()).await;
            }
        });
        Ok(Self {
            addr,
            tasks: vec![clients, operators, sweeper],
        })
    }
}

async fn serve(Shared(app): Shared<App>, request: Request) -> Response {
    let (head, body) = request.into_parts();
    let path = head.uri.path();
    if head.method == "GET" && path == "/v1/health" {
        return json_response(200, app.forward.health(now_ms()).to_string().into_bytes());
    }
    let received = Instant::now();
    // Before the body is read, so that this also bounds the memory.
    let room = app.room.try_acquire();
    let headers: usize = head
        .headers
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len())
        .sum();
    let is_json = head.headers.get(CONTENT_TYPE).is_some_and(|v| {
        v.to_str()
            .is_ok_and(|v| v.split(';').next().unwrap_or("").trim() == "application/json")
    });
    let body = if room.is_err() {
        Err(Code::Busy)
    } else if headers > MAX_HEADER_BYTES {
        Err(Code::TooLarge)
    } else if head.uri.query().is_some() || !is_json {
        // A query is not signed, so there is none.
        Err(Code::Malformed)
    } else {
        // Nobody gets to send a body, and to take their time with it, who does not at
        // least name somebody that there is.
        match app
            .forward
            .claimed_sender(&head.headers)
            .and_then(|sender| Reading::start(&app.reading, sender))
        {
            Err(code) => Err(code),
            Ok(_reading) => {
                let limit = contract::body_bytes(app.forward.config().max_payload_bytes);
                tokio::time::timeout(READ_TIMEOUT, read(body, limit))
                    .await
                    .unwrap_or(Err(Code::DeadlineTooShort))
            }
        }
    };
    let Reply {
        status,
        body,
        signature,
    } = app
        .forward
        .answer(head.method.as_str(), path, &head.headers, body, received)
        .await;
    let mut response = json_response(status, body);
    if let Some(value) = signature.and_then(|s| s.parse().ok()) {
        response.headers_mut().insert(H_SIGNATURE, value);
    }
    response
}

/// A body of at most `limit` bytes. One that is somewhat longer is read to its end
/// and not kept: who gets no chance to send it all may not see the answer.
async fn read(mut body: Body, limit: usize) -> Result<Bytes, Code> {
    let mut kept = Vec::new();
    let mut length = 0usize;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| Code::Malformed)?;
        let data = frame.data_ref().map_or(&[][..], |d| d);
        length = length.saturating_add(data.len());
        if length <= limit {
            kept.extend_from_slice(data);
        } else if length > limit.saturating_mul(4) {
            break;
        }
    }
    if length > limit {
        return Err(Code::TooLarge);
    }
    Ok(kept.into())
}

fn json_response(status: u16, body: Vec<u8>) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status.try_into().unwrap_or_default();
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        "application/json"
            .parse()
            .unwrap_or_else(|_| unreachable!()),
    );
    response
}

async fn operate(listener: TcpListener, forward: Forward, secret: String) {
    // They end with this task, so that none goes on after the server has stopped.
    let mut asks = tokio::task::JoinSet::new();
    loop {
        while asks.try_join_next().is_some() {}
        if asks.len() >= OPERATORS {
            asks.join_next().await;
        }
        let Ok((stream, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let (forward, secret) = (forward.clone(), secret.clone());
        asks.spawn(async move {
            let _ = tokio::time::timeout(READ_TIMEOUT, one_ask(stream, forward, secret)).await;
        });
    }
}

/// One line in, one line out.
async fn one_ask(stream: TcpStream, forward: Forward, secret: String) -> std::io::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut line = String::new();
    BufReader::new(read.take(OPERATOR_BYTES))
        .read_line(&mut line)
        .await?;
    let reply = match serde_json::from_str::<Envelope>(&line) {
        // The hashes differ in many places or in none, so how long this takes says
        // nothing about the secret.
        Ok(e) if Sha256::digest(&e.secret) == Sha256::digest(&secret) => obey(&forward, e.ask)
            .await
            .unwrap_or_else(|why| json!({ "refused": why })),
        _ => json!({ "refused": Code::Unauthenticated }),
    };
    write.write_all(format!("{reply}\n").as_bytes()).await
}

async fn obey(forward: &Forward, ask: Ask) -> Result<Value, String> {
    let text = |code: Code| code.to_string();
    match ask {
        Ask::Status => serde_json::to_value(forward.status(now_ms())).map_err(|e| e.to_string()),
        Ask::IssueToken { scope } => {
            let (secret, id) = forward.issue(&scope).await.map_err(text)?;
            Ok(json!({ "token": secret.reveal(), "id": id.to_string() }))
        }
        Ask::RevokeToken { id } => {
            let id_bytes = contract::key(&id).map_err(text)?;
            forward.revoke(&CredentialId(id_bytes)).await?;
            Ok(json!({ "revoked": id }))
        }
        Ask::Disable { deployment } => {
            forward.disable(&deployment).await?;
            Ok(json!({ "disabled": deployment }))
        }
    }
}

/// Ask the forward that runs on this state directory.
pub async fn ask(state: &State, ask: Ask) -> Result<Value, String> {
    let file: OperatorFile =
        State::read_json(&state.path("operator.json")).map_err(|e| e.to_string())?;
    let envelope = Envelope {
        secret: file.secret,
        ask,
    };
    let exchange = async {
        let mut stream = TcpStream::connect(file.addr).await?;
        let line = serde_json::to_string(&envelope)?;
        stream.write_all(format!("{line}\n").as_bytes()).await?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await?;
        Ok::<_, std::io::Error>(reply)
    };
    let reply = tokio::time::timeout(READ_TIMEOUT, exchange)
        .await
        .map_err(|_| "no answer".to_string())?
        .map_err(|e| format!("is the forward running? {e}"))?;
    let reply: Value = serde_json::from_str(&reply).map_err(|e| e.to_string())?;
    match reply["refused"].as_str() {
        Some(code) => Err(format!("refused: {code}")),
        None => Ok(reply),
    }
}
