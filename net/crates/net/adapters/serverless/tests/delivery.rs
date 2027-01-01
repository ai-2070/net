// SPDX-License-Identifier: MIT OR Apache-2.0
//! Calls of a native node to a function over real HTTPS. The function's side is
//! scripted here, so that it can also misbehave; `npm.rs` has the real one.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use net_sdk::org::{OrgClient, OrgSdkError};
use net_serverless::contract::{self, Delivery};
use net_serverless::endpoint::PrivateHost;
use net_serverless::state::{Deployment, State};
use parking_lot::Mutex;
use serde_json::json;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// What the endpoint does with a delivery.
#[derive(Clone)]
enum Does {
    /// Answer with this outcome.
    Says(fn(&Delivery) -> serde_json::Value),
    /// Answer without the wrapper's header.
    Platform(u16, &'static str),
    /// Read it, and hang up.
    HangsUp,
    /// Read it, and never answer.
    Stalls,
    /// Answer after a second.
    Late,
}

struct Seen {
    head: String,
    body: Vec<u8>,
}

#[derive(Clone)]
struct Function {
    does: Arc<Mutex<Does>>,
    seen: Arc<Mutex<Vec<Seen>>>,
    hung_up_on: Arc<AtomicUsize>,
    host: PrivateHost,
    _dir: Arc<tempfile::TempDir>,
}

impl Function {
    async fn start(host: &str, name_in_certificate: &str) -> Self {
        let made = rcgen::generate_simple_self_signed([name_in_certificate.to_string()]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root.pem");
        std::fs::write(&root, made.cert.pem()).unwrap();
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(made.signing_key.serialize_der());
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![made.cert.der().clone()], key.into())
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let function = Self {
            does: Arc::new(Mutex::new(Does::HangsUp)),
            seen: Arc::default(),
            hung_up_on: Arc::default(),
            host: PrivateHost {
                host: host.into(),
                addr: listener.local_addr().unwrap(),
                root: Some(root),
            },
            _dir: Arc::new(dir),
        };
        let this = function.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (this, acceptor) = (this.clone(), acceptor.clone());
                tokio::spawn(async move {
                    if let Ok(stream) = acceptor.accept(stream).await {
                        this.serve(stream).await;
                    }
                });
            }
        });
        function
    }

    async fn serve(&self, mut stream: tokio_rustls::server::TlsStream<tokio::net::TcpStream>) {
        let mut raw = Vec::new();
        let end = loop {
            if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                break end + 4;
            }
            if stream.read_buf(&mut raw).await.unwrap_or(0) == 0 {
                return;
            }
        };
        let head = String::from_utf8(raw[..end].to_vec()).unwrap();
        let length: usize = header(&head, "content-length").parse().unwrap();
        while raw.len() < end + length {
            stream.read_buf(&mut raw).await.unwrap();
        }
        let body = raw[end..].to_vec();
        let does = self.does.lock().clone();
        self.seen.lock().push(Seen {
            head,
            body: body.clone(),
        });
        if matches!(does, Does::Late) {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let (status, extra, body) = match does {
            Does::HangsUp => return,
            Does::Stalls => {
                let _ = stream.read_buf(&mut raw).await;
                self.hung_up_on.fetch_add(1, Ordering::SeqCst);
                return;
            }
            Does::Platform(status, extra) => (status, extra, "nope".to_string()),
            Does::Late => {
                let body = echo(&serde_json::from_slice(&body).unwrap()).to_string();
                (200, "x-net-serverless: 1\r\n", body)
            }
            Does::Says(what) => {
                let body = what(&serde_json::from_slice(&body).unwrap()).to_string();
                (200, "x-net-serverless: 1\r\n", body)
            }
        };
        let answer = format!(
            "HTTP/1.1 {status} x\r\ncontent-length: {}\r\nconnection: close\r\n{extra}\r\n{body}",
            body.len()
        );
        stream.write_all(answer.as_bytes()).await.unwrap();
        let _ = stream.shutdown().await;
    }

    fn does(&self, does: Does) {
        *self.does.lock() = does;
        self.seen.lock().clear();
    }
}

fn header<'a>(head: &'a str, name: &str) -> &'a str {
    head.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(": "))
        .unwrap_or("")
}

fn echo(d: &Delivery) -> serde_json::Value {
    json!({ "contract": 1, "outcome": "ok", "call_id": d.call_id, "payload_b64": d.payload_b64 })
}

struct World {
    org: Org,
    native: Native,
    client: OrgClient,
    setup: Setup,
    f: Running,
    function: Function,
}

/// A native node, a forward, and one function that is registered as `fn.a`.
async fn world(name_in_certificate: &str) -> World {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let function = Function::start(HOST, name_in_certificate).await;
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.config.hosts.private = vec![function.host.clone()];
    setup.add(&org, "orders");
    let f = setup.run(&org, 1).await;
    assert_eq!(f.put("orders", "fn.a", 0).await.0, 200);
    until("found", || async {
        (client.prepare("fn.a").await.ok()? == 1).then_some(())
    })
    .await;
    World {
        org,
        native,
        client,
        setup,
        f,
        function,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_function_gets_exactly_the_call_and_the_caller_its_answer() {
    let w = world(HOST).await;
    w.function.does(Does::Says(echo));
    let got = w
        .client
        .call_bytes_deadline("fn.a", bytes::Bytes::from_static(b"\x00\xffhi"), 9_000, 0)
        .await
        .unwrap();
    assert_eq!(&got[..], b"\x00\xffhi");

    let seen = w.function.seen.lock().pop().unwrap();
    assert!(
        seen.head.starts_with("POST / HTTP/1.1\r\n"),
        "{}",
        seen.head
    );
    assert_eq!(header(&seen.head, "host"), HOST);
    let timestamp = header(&seen.head, contract::H_TIMESTAMP).parse().unwrap();
    let nonce = contract::hex_bytes(header(&seen.head, contract::H_NONCE)).unwrap();
    let signed =
        contract::delivery_transcript(&w.f.public, "orders", timestamp, &nonce, &seen.body);
    let signature = header(&seen.head, contract::H_SIGNATURE);
    assert!(contract::verify(&w.f.public, &signed, signature));

    let d: Delivery = serde_json::from_slice(&seen.body).unwrap();
    assert_eq!(
        (d.deployment.as_str(), d.capability.as_str()),
        ("orders", "fn.a")
    );
    assert_eq!((d.generation, d.call_shape.as_str()), (1, "unary"));
    // The clocks may differ, so it is given longer than the caller waits.
    let left = d.deadline_at - timestamp;
    assert!((15_000..=19_000).contains(&left), "{left}");
    assert_eq!(d.caller.entity, w.native.peer().entity);
    assert_eq!(d.caller.acting_org, w.org.hex());
    assert_eq!(d.caller.provider_org, w.org.hex());
    let provider = hex::encode(w.setup.identities[0].entity.as_bytes());
    assert_eq!(d.caller.provider, provider);

    // What the function says went wrong.
    w.function.does(Does::Says(|d| {
        json!({ "contract": 1, "outcome": "app_error", "call_id": d.call_id, "code": 0x8123, "message": "no" })
    }));
    assert_eq!(outcome(&w.client, "fn.a").await, "status 0x8123");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_uncertain_end_is_reported_as_that_and_nothing_is_sent_twice() {
    const NOT_RUN: &str = "status 0xf501";
    const UNKNOWN: &str = "status 0xf502";
    let w = world(HOST).await;
    let cases = [
        (Does::Platform(403, ""), NOT_RUN),
        (Does::Platform(404, ""), NOT_RUN),
        (Does::Platform(413, ""), NOT_RUN),
        (Does::Platform(429, ""), NOT_RUN),
        (Does::Platform(200, ""), UNKNOWN),
        (Does::Platform(500, ""), UNKNOWN),
        (Does::Platform(502, ""), UNKNOWN),
        (Does::Platform(503, "retry-after: 0\r\n"), UNKNOWN),
        // To itself: one that is followed is seen twice.
        (Does::Platform(307, "location: /again\r\n"), UNKNOWN),
        (Does::HangsUp, UNKNOWN),
        (
            Does::Says(
                |_| json!({ "contract": 1, "outcome": "ok", "call_id": "00", "payload_b64": "" }),
            ),
            UNKNOWN,
        ),
        (
            Does::Says(
                |d| json!({ "contract": 1, "outcome": "refused", "call_id": d.call_id, "code": "stale_request" }),
            ),
            NOT_RUN,
        ),
    ];
    for (i, (does, expected)) in cases.into_iter().enumerate() {
        w.function.does(does);
        assert_eq!(outcome(&w.client, "fn.a").await, expected, "case {i}");
        assert_eq!(w.function.seen.lock().len(), 1, "case {i}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_stops_waiting_ends_the_request() {
    let w = world(HOST).await;
    w.function.does(Does::Stalls);
    let body = bytes::Bytes::new();
    let started = tokio::time::Instant::now();
    let late = w
        .client
        .call_bytes_deadline("fn.a", body.clone(), 1_000, 0)
        .await;
    assert!(
        matches!(
            late,
            Err(OrgSdkError::Rpc(
                net_sdk::mesh_rpc::RpcError::Timeout { .. }
            ))
        ) || matches!(
            &late,
            Err(OrgSdkError::Rpc(net_sdk::mesh_rpc::RpcError::ServerError {
                status: 0xF502,
                ..
            }))
        ),
        "{late:?}"
    );
    until("the late request ended", || async {
        (w.function.hung_up_on.load(Ordering::SeqCst) == 1).then_some(())
    })
    .await;
    // When it stopped, and not when everybody's clock agrees that it has.
    assert!(started.elapsed() < Duration::from_secs(5));

    let token = w.client.reserve_cancel_token();
    let (client, other) = (w.client.clone(), w.client.clone());
    let call = tokio::spawn(async move {
        client
            .call_bytes_deadline("fn.a", body, 60_000, token)
            .await
    });
    until("the function has it", || async {
        (w.function.seen.lock().len() == 2).then_some(())
    })
    .await;
    other.cancel(token);
    let cancelled = call.await.unwrap();
    assert!(
        matches!(
            cancelled,
            Err(OrgSdkError::Rpc(net_sdk::mesh_rpc::RpcError::Cancelled))
        ),
        "{cancelled:?}"
    );
    until("the cancelled request ended", || async {
        (w.function.hung_up_on.load(Ordering::SeqCst) == 2).then_some(())
    })
    .await;
    assert_eq!(w.function.seen.lock().len(), 2);
    tokio::time::sleep(Duration::from_millis(200)).await;
}

/// As at every deploy. A call that runs meanwhile is not given up for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_registration_that_is_replaced_leaves_running_calls_alone() {
    let w = world(HOST).await;
    w.function.does(Does::Late);
    let (running, ()) = tokio::join!(outcome(&w.client, "fn.a"), async {
        until("the function has it", || async {
            (w.function.seen.lock().len() == 1).then_some(())
        })
        .await;
        assert_eq!(w.f.put("orders", "fn.a", 1).await.1["generation"], 2);
    });
    assert_eq!(running, "ok {}");
    w.function.does(Does::Says(echo));
    assert_eq!(outcome(&w.client, "fn.a").await, "ok {}");
    let seen = w.function.seen.lock().pop().unwrap();
    let d: Delivery = serde_json::from_slice(&seen.body).unwrap();
    assert_eq!(d.generation, 2);

    // It is for others now, so whoever it was for has to be asked again.
    let (status, reply) =
        w.f.put_with("orders", "fn.a", 2, "same_org_or_granted", HOST)
            .await;
    assert_eq!(status, 200, "{reply}");
    until_outcome(&w.client, "fn.a", "ok {}").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_host_itself_gets_a_delivery_and_only_while_it_may() {
    // A certificate for another name.
    let w = world("other.internal").await;
    w.function.does(Does::Says(echo));
    assert_eq!(outcome(&w.client, "fn.a").await, "status 0xf501");
    assert!(w.function.seen.lock().is_empty());
    w.f.stop().await;

    // The operator takes the host out of the scope: what is registered there ends.
    let path = w
        .setup
        .state
        .identity_dir("orders", false)
        .join("deployment.json");
    let mut deployment: Deployment = State::read_json(&path).unwrap();
    deployment.scope.as_mut().unwrap().hosts = vec!["elsewhere.internal".into()];
    State::write_json(&path, &deployment).unwrap();
    let f = w.setup.start().await;
    until_outcome(&w.client, "fn.a", "error").await;
    assert!(w.function.seen.lock().is_empty());
    let (_, reply) = f.put("orders", "fn.a", 1).await;
    assert_eq!(reply["code"], "host_not_allowed");
}

/// Two functions offer the same capability, and both directions of calls choose
/// between them. Nothing here measures how fast they are: with nothing else known,
/// a call goes where this caller has fewer calls open. Where it goes, it stays.
#[tokio::test(flavor = "multi_thread")]
async fn two_functions_share_the_calls_and_neither_gets_the_others_failure() {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.config.hosts.private.clear();
    let mut functions = vec![];
    for label in ["one", "two"] {
        let host = format!("{label}.internal");
        let function = Function::start(&host, &host).await;
        setup.config.hosts.private.push(function.host.clone());
        let mut scope = setup.scope(&org);
        scope.hosts = vec![host];
        setup.add_with(&org, label, Some(scope), 1, DAY);
        functions.push(function);
    }
    setup.add(&org, "caller");
    let f = setup.run(&org, 1).await;
    for label in ["one", "two"] {
        let host = format!("{label}.internal");
        let (status, r) = f.put_with(label, "fn.x", 0, "same_org", &host).await;
        assert_eq!(status, 200, "{r}");
    }
    until("both are found", || async {
        (client.prepare("fn.x").await.ok()? == 2
            && f.query("caller", &org, "fn.x").await == (2, 2, 2))
            .then_some(())
    })
    .await;

    // With nothing open, the first by identity.
    let first = usize::from(setup.identities[1].entity < setup.identities[0].entity);
    let (first, other) = (&functions[first], &functions[1 - first]);
    let seen = |f: &Function| f.seen.lock().len();

    for native_side in [true, false] {
        let call = || async {
            if native_side {
                outcome(&client, "fn.x").await
            } else {
                brief(
                    &f.signed("caller", "/v1/invoke", invocation(&org, "fn.x", 5_000))
                        .await,
                )
            }
        };
        // While the slow one has a call open, the next ones go to the other.
        first.does(Does::Late);
        other.does(Does::Says(echo));
        let (slow, ()) = tokio::join!(call(), async {
            until("the slow one has it", || async {
                (seen(first) == 1).then_some(())
            })
            .await;
            for _ in 0..3 {
                let quick = call().await;
                assert!(quick.starts_with("ok"), "{quick}");
            }
            assert_eq!((seen(first), seen(other)), (1, 3), "native {native_side}");
        });
        assert!(slow.starts_with("ok"), "{slow}");

        // A failure is told, and the other one never hears of that call: nobody
        // knows what the first did, or it said no for itself.
        for (does, native, caller) in [
            (Does::HangsUp, "status 0xf502", "unknown connection_lost"),
            (
                Does::Platform(502, ""),
                "status 0xf502",
                "unknown connection_lost",
            ),
            (
                Does::Platform(429, ""),
                "status 0xf501",
                "refused platform_rejected",
            ),
        ] {
            first.does(does);
            other.does(Does::Says(echo));
            let told = call().await;
            assert_eq!(told, if native_side { native } else { caller });
            assert_eq!((seen(first), seen(other)), (1, 0), "{told}");
        }
    }
}
