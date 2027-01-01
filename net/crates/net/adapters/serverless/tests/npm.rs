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
            let mut npm = Command::new("npm");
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
    assert!(
        (1_000..=5_000).contains(&said["left"].as_u64().unwrap()),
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
