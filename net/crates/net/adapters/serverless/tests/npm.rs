// SPDX-License-Identifier: MIT OR Apache-2.0
//! The npm package as its users get it, packed and installed into a project of its
//! own, against a real forward and native nodes. Only the cloud is not real: the
//! function runs behind a local HTTPS server that does what a function URL does.
//!
//! Needs Node 22 and a build of the package, so it is ignored by default:
//!
//! ```text
//! (cd sdk-serverless && npm install && npm run build)
//! cargo test -p net-mesh-serverless --test npm -- --ignored
//! ```

mod common;

use std::path::{Path, PathBuf};
use std::process::Stdio;

use common::*;
use net_sdk::capabilities::CapabilitySet;
use net_sdk::org::OrgAccess;
use net_serverless::contract;
use net_serverless::endpoint::PrivateHost;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::process::{Child, Command};

/// An npm project outside this repository with the packed package installed.
struct Project {
    dir: tempfile::TempDir,
}

async fn run(command: &mut Command) -> Vec<u8> {
    let out = command.output().await.unwrap();
    assert!(
        out.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

impl Project {
    async fn new() -> Self {
        let here = Path::new(env!("CARGO_MANIFEST_DIR"));
        let package = here.join("../../sdk-serverless");
        let dir = tempfile::tempdir().unwrap();
        let npm = |at: &Path| {
            let mut npm = Command::new(if cfg!(windows) { "npm.cmd" } else { "npm" });
            // It has no dependencies, so this asks no registry.
            npm.current_dir(at).args(["--offline", "--ignore-scripts"]);
            npm
        };
        let packed = run(npm(&package)
            .args(["pack", "--json", "--pack-destination"])
            .arg(dir.path()))
        .await;
        let packed: Value = serde_json::from_slice(&packed).unwrap();
        // An array of packages, or since npm 12 an object of them.
        let packed = packed
            .get(0)
            .or_else(|| packed.as_object()?.values().next());
        let tarball = packed.unwrap()["filename"].as_str().unwrap().to_string();
        std::fs::write(dir.path().join("package.json"), r#"{"type":"module"}"#).unwrap();
        run(npm(dir.path()).args([
            "install",
            "--no-audit",
            "--no-fund",
            &format!("./{tarball}"),
        ]))
        .await;
        std::fs::copy(
            here.join("tests/npm/project.mjs"),
            dir.path().join("project.mjs"),
        )
        .unwrap();
        Self { dir }
    }

    fn node(&self, input: &Value) -> Command {
        let mut node = Command::new("node");
        node.current_dir(self.dir.path())
            .arg("project.mjs")
            .arg(input.to_string())
            .kill_on_drop(true);
        node
    }

    /// Run a caller, and return what each of its calls came to.
    async fn calls(&self, f: &Running, credential: Value, calls: Value) -> Vec<Value> {
        let forward = json!({
            "url": format!("http://{}", f.server.addr), "key": hex::encode(f.public),
        });
        let client = json!({ "forward": forward, "credential": credential });
        let out = run(&mut self.node(&json!({ "client": client, "calls": calls }))).await;
        serde_json::from_slice(&out).unwrap()
    }
}

fn workload(f: &Running, label: &str) -> Value {
    json!({ "deployment": label, "workloadKey": hex::encode(f.workloads[label].to_bytes()) })
}

/// The deployment `label`, running at `<label>.internal`.
struct Function {
    _node: Child,
    host: PrivateHost,
}

impl Function {
    async fn start(project: &Project, setup: &Setup, label: &str) -> Self {
        let host = format!("{label}.internal");
        let made = rcgen::generate_simple_self_signed([host.clone()]).unwrap();
        let file = |name: &str, text: String| -> PathBuf {
            let path = project.dir.path().join(format!("{label}.{name}"));
            std::fs::write(&path, text).unwrap();
            path
        };
        let cert = file("crt", made.cert.pem());
        let key = file("key", made.signing_key.serialize_pem());
        let serve = json!({
            "forwardKey": hex::encode(setup.forward.verifying_key().to_bytes()),
            "deployment": label,
            "workloadKey": hex::encode(setup.workloads[label].to_bytes()),
            "cert": cert, "key": key,
        });
        let mut node = project
            .node(&json!({ "serve": serve }))
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(node.stdout.take().unwrap())
            .read_line(&mut line)
            .await
            .unwrap();
        let port: u16 = line.trim().parse().unwrap();
        Self {
            _node: node,
            host: PrivateHost {
                host,
                addr: ([127, 0, 0, 1], port).into(),
                root: Some(cert),
            },
        }
    }
}

/// Add a deployment that may have its endpoint at `<label>.internal`.
fn add(setup: &mut Setup, org: &Org, label: &str) -> PathBuf {
    let mut scope = setup.scope(org);
    scope.hosts = vec![format!("{label}.internal")];
    setup.add_with(org, label, Some(scope), 1, DAY)
}

fn offer(label: &str, capability: &str, access: &str) -> Value {
    json!(["register", {
        "capability": capability, "access": access,
        "endpoint": format!("https://{label}.internal/"),
    }])
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Node and a built npm package"]
async fn a_native_node_calls_a_function() {
    let project = Project::new().await;
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let mut setup = Setup::new(&org);
    add(&mut setup, &org, "orders");
    let function = Function::start(&project, &setup, "orders").await;
    setup.config.peers = vec![native.peer()];
    setup.config.hosts.private = vec![function.host.clone()];
    let f = setup.run(&org, 1).await;

    let services = ["fn.echo", "fn.fails", "fn.throws", "fn.slow", "fn.absent"];
    let offers: Vec<_> = services.map(|s| offer("orders", s, "same_org")).into();
    let registered = project
        .calls(&f, workload(&f, "orders"), json!(offers))
        .await;
    assert!(
        registered.iter().all(|r| r["generation"] == 1),
        "{registered:?}"
    );

    until_outcome(&client, "fn.echo", "ok").await;
    let call = |service: &'static str, ms: u64| {
        client.call_bytes_deadline(service, bytes::Bytes::from_static(b"hello"), ms, 0)
    };
    let said: Value = serde_json::from_slice(&call("fn.echo", 5_000).await.unwrap()).unwrap();
    assert_eq!(said["said"], "hello");
    assert_eq!(said["caller"]["entity"], native.peer().entity);
    // What the caller asked for, and what its clock may be behind.
    let most = 5_000 + contract::CLOCK_TOLERANCE_MS;
    assert!(
        (most - 4_000..=most).contains(&said["left"].as_u64().unwrap()),
        "{said}"
    );

    let failed = call("fn.fails", 5_000).await.unwrap_err().to_string();
    assert!(failed.contains("no such order"), "{failed}");
    let threw = call("fn.throws", 5_000).await.unwrap_err().to_string();
    assert!(!threw.contains("secret"), "{threw}");
    assert_eq!(outcome(&client, "fn.throws").await, "status 0x8001");
    // Registered, and the function has no such handler.
    assert_eq!(outcome(&client, "fn.absent").await, "status 0xf501");

    // Somebody who finds the endpoint gets nowhere without the forward's signature.
    let pem = std::fs::read(function.host.root.as_ref().unwrap()).unwrap();
    let addr = function.host.addr;
    let delivery = json!({
        "contract": 1, "call_shape": "unary", "deployment": "orders", "capability": "fn.echo",
        "generation": 1, "call_id": "ab".repeat(16), "deadline_at": u64::MAX >> 12,
        "caller": said["caller"], "payload_b64": "",
    });
    for forward in ["".to_string(), hex::encode(f.public)] {
        let answer = direct(addr, &pem, &forward, delivery.to_string()).await;
        assert_eq!(answer["outcome"], "refused", "{answer}");
    }
    let again: Value = serde_json::from_slice(&call("fn.echo", 5_000).await.unwrap()).unwrap();
    assert_eq!(again["runs"].as_u64(), said["runs"].as_u64().map(|n| n + 1));

    // The function runs on, and the caller is told that it does not know.
    let late = call("fn.slow", 1_000).await.unwrap_err();
    let late = format!("{late:?}");
    assert!(late.contains("Timeout") || late.contains("62722"), "{late}");
}

/// A caller with nothing but a token calls a function, which calls another function
/// and a native node with its own credential.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Node and a built npm package"]
async fn functions_call_functions_and_native_nodes() {
    let project = Project::new().await;
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let _serving = native
        .mesh
        .serve_org_bytes("fn.native", OrgAccess::SameOrg, |caller, body| async move {
            let who = hex::encode(caller.entity.as_bytes());
            Ok(
                json!({ "said": String::from_utf8_lossy(&body), "caller": who })
                    .to_string()
                    .into(),
            )
        })
        .unwrap();
    native
        .mesh
        .announce_capabilities(CapabilitySet::new())
        .await
        .unwrap();
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.config.hosts.private.clear();
    let mut running = vec![];
    for label in ["front", "back"] {
        add(&mut setup, &org, label);
        let function = Function::start(&project, &setup, label).await;
        setup.config.hosts.private.push(function.host.clone());
        running.push(function);
    }
    setup.add_shared(&org);
    let entity = |i: usize| hex::encode(setup.identities[i].entity.as_bytes());
    let f = setup.run(&org, 1).await;

    let scope = json!({
        "verbs": ["call", "query"], "hosts": [], "calls_per_minute": 500, "max_active": 4,
        "targets": [{ "organization": org.hex(), "capability": { "prefix": "fn." } }],
        "expires_at": net_serverless::forward::now_ms() + 600_000,
    });
    let back = json!([
        offer("back", "fn.echo", "same_org"),
        offer("back", "fn.slow", "same_org")
    ]);
    let front = json!([offer("front", "fn.relay", "same_org"), ["delegate", scope]]);
    let (back, front) = tokio::join!(
        project.calls(&f, workload(&f, "back"), back),
        project.calls(&f, workload(&f, "front"), front),
    );
    assert!(back.iter().all(|r| r["generation"] == 1), "{back:?}");
    let token = json!({ "token": front[1].as_str().unwrap() });

    let call = |capability: &str, payload: &str| json!({ "organization": org.hex(), "capability": capability, "payload": payload, "deadlineMs": 5_000 });
    let relay = |capability: &str, ms: u64| {
        let mut inner = call(capability, "deep");
        inner["deadlineMs"] = ms.into();
        let url = format!("http://{}", f.server.addr);
        json!([
            "invoke",
            call(
                "fn.relay",
                &json!({ "url": url, "call": inner }).to_string()
            )
        ])
    };
    let asks = json!([
        ["query", org.hex(), "fn.relay"],
        ["invoke", call("fn.echo", "hi")],
        relay("fn.echo", 3_000),
        relay("fn.native", 3_000),
        relay("fn.slow", 1_000),
        relay("fn.nobody", 3_000),
        relay("other.echo", 3_000),
        ["invoke", call("fn.nobody", "")],
        ["invoke", call("other.echo", "")],
    ]);
    let ready = json!([
        ["query", org.hex(), "fn.relay"],
        ["query", org.hex(), "fn.echo"],
        ["query", org.hex(), "fn.native"],
    ]);
    for who in [token.clone(), workload(&f, "front")] {
        until("everything is connected", || async {
            // A deployment does not find itself.
            let found = project.calls(&f, who.clone(), ready.clone()).await;
            let missing = found.iter().filter(|r| r["connected"] != 1).count();
            (missing <= usize::from(who["deployment"] == "front")).then_some(())
        })
        .await;
    }
    let got = project.calls(&f, token, asks).await;
    assert_eq!(got[0], json!({ "found": 1, "callable": 1, "connected": 1 }));
    let inside = |r: &Value| -> Value {
        assert_eq!(r["outcome"], "ok", "{got:?}");
        serde_json::from_str(r["payload"].as_str().unwrap()).unwrap()
    };
    // Each sees who called it, and not who called that one.
    let echoed = inside(&got[1]);
    assert_eq!(echoed["said"], "hi");
    assert_eq!(echoed["caller"]["entity"], entity(2));
    assert_eq!(echoed["caller"]["provider"], entity(1));
    let relayed = inside(&got[2]);
    assert_eq!(relayed["for"], entity(2));
    let deep = inside(&relayed["result"]);
    assert_eq!(
        (&deep["said"], &deep["caller"]["entity"]),
        (&json!("deep"), &json!(entity(0)))
    );
    let deep = inside(&inside(&got[3])["result"]);
    assert_eq!(
        (&deep["said"], &deep["caller"]),
        (&json!("deep"), &json!(entity(0)))
    );
    let results: Vec<_> = (4..7).map(|i| inside(&got[i])["result"].clone()).collect();
    assert_eq!(
        results[0],
        json!({ "outcome": "unknown", "reason": "timeout" })
    );
    assert_eq!(
        results[1],
        json!({ "outcome": "refused", "code": "no_provider" })
    );
    assert_eq!(results[2], json!({ "outcome": "refused", "code": "scope" }));
    assert_eq!(
        got[7],
        json!({ "outcome": "refused", "code": "no_provider" })
    );
    assert_eq!(got[8], json!({ "outcome": "refused", "code": "scope" }));
}

/// Post to the endpoint without the forward, with a signature that is not its.
async fn direct(addr: std::net::SocketAddr, root: &[u8], forward: &str, body: String) -> Value {
    use rustls::pki_types::{pem::PemObject as _, CertificateDer, ServerName};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(root).unwrap())
        .unwrap();
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = ServerName::try_from("orders.internal").unwrap();
    let mut stream = connector.connect(name, stream).await.unwrap();
    let head = format!(
        "POST / HTTP/1.1\r\nhost: orders.internal\r\nconnection: close\r\n\
         content-length: {}\r\n{}: {forward}\r\n{}: {}\r\n{}: {}\r\n{}: {}\r\n\r\n",
        body.len(),
        contract::H_FORWARD,
        contract::H_TIMESTAMP,
        net_serverless::forward::now_ms(),
        contract::H_NONCE,
        "cd".repeat(16),
        contract::H_SIGNATURE,
        "00".repeat(64),
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw).await;
    let text = String::from_utf8(raw).unwrap();
    let start = text.find("{\"contract\"").unwrap();
    let end = text.rfind('}').unwrap();
    serde_json::from_str(&text[start..=end]).unwrap()
}
