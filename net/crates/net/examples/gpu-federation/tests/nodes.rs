// SPDX-License-Identifier: MIT OR Apache-2.0
//! Each node as its own process, from files that `init` wrote, as on separate
//! machines. The servers behind the sites are stand-ins.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};

const PROGRAM: &str = env!("CARGO_BIN_EXE_net-gpu-ingress");

/// A process that ends, without warning, when dropped.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn run(args: &[&str]) -> Running {
    let child = Command::new(PROGRAM)
        .args(args)
        .env("NET_INGRESS_KEY", "k")
        .stdout(Stdio::null())
        .spawn();
    Running(child.unwrap())
}

/// Answers after `WORK` with the number of characters it was sent, or with as
/// many as the client's `max_tokens`.
async fn stand_in() -> String {
    let complete = |Json(body): Json<Value>| async move {
        tokio::time::sleep(WORK).await;
        let prompt = body["messages"][0]["content"].as_str().unwrap().len();
        let text = match body["max_tokens"].as_u64() {
            Some(long) => "x".repeat(long as usize),
            None => prompt.to_string(),
        };
        Json(json!({
            "model": body["model"],
            "choices": [{"index": 0, "finish_reason": "stop",
                         "message": {"role": "assistant", "content": text}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1},
        }))
    };
    let app = Router::new()
        .route(
            "/v1/models",
            get(|| async { Json(json!({"data": [{"id": "m"}]})) }),
        )
        .route("/v1/chat/completions", post(complete))
        .layer(DefaultBodyLimit::max(16 << 20));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    url
}

const WORK: Duration = Duration::from_millis(200);

fn free_udp() -> String {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap().to_string()
}

fn free_tcp() -> String {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap().to_string()
}

struct Client(reqwest::Client, String);

impl Client {
    /// The site that answered and what it said, or the status.
    async fn ask(&self, prompt: &str, max_tokens: Option<u32>) -> Result<(String, String), u16> {
        let mut body = json!({"model": "chat", "messages": [{"role": "user", "content": prompt}]});
        if let Some(max) = max_tokens {
            body["max_tokens"] = json!(max);
        }
        let sent = self
            .0
            .post(format!("http://{}/v1/chat/completions", self.1));
        let sent = sent.header("authorization", "Bearer k");
        let sent = sent.header("content-type", "application/json");
        // Not listening yet.
        let Ok(answer) = sent.body(body.to_string()).send().await else {
            return Err(0);
        };
        if !answer.status().is_success() {
            return Err(answer.status().as_u16());
        }
        let body: Value = serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
        let text = |v: &Value| v.as_str().unwrap().to_string();
        let said = text(&body["choices"][0]["message"]["content"]);
        Ok((text(&body["system_fingerprint"]), said))
    }

    /// Four at once: more than one site of one slot starts within its bound.
    async fn sites_used(&self) -> Vec<Result<String, u16>> {
        let ask = || async { self.ask("hi", None).await.map(|(site, _)| site) };
        let (a, b, c, d) = tokio::join!(ask(), ask(), ask(), ask());
        vec![a, b, c, d]
    }

    async fn until_used(&self, site: &str) -> Duration {
        let begun = Instant::now();
        loop {
            let used = self.sites_used().await;
            if used.iter().any(|s| s.as_deref() == Ok(site)) {
                return begun.elapsed();
            }
            assert!(
                begun.elapsed() < Duration::from_secs(20),
                "{site}: {used:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn path(dir: &Path, name: &str) -> String {
    let path: PathBuf = dir.join(format!("{name}.json"));
    path.to_str().unwrap().into()
}

#[tokio::test(flavor = "multi_thread")]
async fn nodes_on_their_own_start_in_any_order_and_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let files = dir.path().join("files");
    let init = |files: &Path| {
        let a = format!("a={}", free_udp());
        let b = format!("b={}", free_udp());
        let output = Command::new(PROGRAM)
            .args(["init", files.to_str().unwrap(), &a, &b])
            .output();
        output.unwrap().status.success()
    };
    assert!(init(&files));
    let written = std::fs::read(files.join("a.json")).unwrap();
    assert!(!init(&files), "init replaced the files");
    assert_eq!(std::fs::read(files.join("a.json")).unwrap(), written);

    let listen = free_tcp();
    let servers = [stand_in().await, stand_in().await];
    let site = |name: &str, url: &str| {
        let file = path(&files, name);
        run(&["site", &file, "--model", "chat", "--server", url, "m", "1"])
    };

    // The ingress is first, with nobody to send a request to.
    let file = path(&files, "ingress");
    let start = || run(&["ingress", &file, "--model", "chat", "--listen", &listen]);
    let ingress = start();
    let client = Client(reqwest::Client::new(), listen.clone());
    let begun = Instant::now();
    let refused = loop {
        match client.ask("hi", None).await {
            Err(0) => tokio::time::sleep(Duration::from_millis(50)).await,
            other => break other,
        }
        assert!(begun.elapsed() < Duration::from_secs(20), "never listened");
    };
    println!("without a site: {refused:?} after {:?}", begun.elapsed());
    assert!(matches!(refused, Err(502..=504)), "{refused:?}");

    let _a = site("a", &servers[0]);
    println!("a used after {:?}", client.until_used("a").await);
    let b = site("b", &servers[1]);
    println!("b used after {:?}", client.until_used("b").await);

    let long = "y".repeat(100_000);
    let (_, said) = client.ask(&long, None).await.unwrap();
    assert_eq!(said, "100000");
    let (_, said) = client.ask("hi", Some(30_000)).await.unwrap();
    assert_eq!(said.len(), 30_000);

    // One dies. Requests go to the other, and to it again once it is back.
    drop(b);
    for _ in 0..5 {
        let answer = client.ask("hi", None).await;
        assert_eq!(answer.map(|(site, _)| site), Ok("a".into()));
    }
    let _b = site("b", &servers[1]);
    println!("b back after {:?}", client.until_used("b").await);

    // The ingress too comes back as the same node.
    drop(ingress);
    let _ingress = start();
    println!("ingress back after {:?}", client.until_used("a").await);
}
