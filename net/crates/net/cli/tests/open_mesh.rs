//! An open mesh through the CLI: anybody joins it with a public descriptor.
//! Real subprocesses on loopback.

#[path = "fixtures/capability_client.rs"]
mod client;

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Output, Stdio};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::AsyncBufReadExt as _;

struct Fx {
    tmp: tempfile::TempDir,
}

impl Fx {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = tmp.path().join("config.toml");
        std::fs::write(&cfg, "").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&cfg, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        Self { tmp }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.tmp.path().join(name)
    }

    fn arg(&self, name: &str) -> String {
        self.path(name).display().to_string()
    }

    fn command(&self) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_net-mesh"));
        c.env_remove("NET_MESH_CONFIG")
            .env_remove("NET_MESH_PROFILE")
            // Default state directories land in the fixture.
            .env("HOME", self.tmp.path())
            .env("XDG_DATA_HOME", self.path("data"))
            .arg("--config")
            .arg(self.path("config.toml"))
            .stdin(Stdio::null());
        c
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command()
            .args(["--output", "json"])
            .args(args)
            .output()
            .unwrap()
    }

    fn json(&self, args: &[&str]) -> Value {
        let out = self.run(args);
        assert!(out.status.success(), "{args:?}: {}", stderr(&out));
        serde_json::from_slice(&out.stdout).unwrap()
    }

    /// `args` as a running node, once it says that it is ready.
    fn node(&self, args: &[&str]) -> Node {
        let mut c = self.command();
        c.args(["--output", "ndjson"]).args(args);
        let mut child = c.stdout(Stdio::piped()).spawn().unwrap();
        let mut events = BufReader::new(child.stdout.take().unwrap());
        let mut ready = Value::Null;
        let mut before = Vec::new();
        while ready["event"] != "ready" {
            before.push(ready["event"].clone());
            let mut line = String::new();
            assert_ne!(events.read_line(&mut line).unwrap(), 0, "{args:?} ended");
            ready = serde_json::from_str(&line).unwrap();
        }
        Node {
            child,
            events,
            ready,
            before: before.split_off(1),
        }
    }

    /// A hub on loopback, and `<descriptor>#<root key>` of its mesh `street`.
    fn hub(&self) -> (Node, String) {
        let root = self.root("root.toml");
        let port = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = port.local_addr().unwrap().to_string();
        drop(port);
        let (state, file) = (self.arg("hub"), self.arg("street.mesh"));
        let contact = self.hub_contact("hub", &addr);
        let made = self.json(&[
            "mesh",
            "descriptor",
            "sign",
            "--root-identity",
            &root,
            "--name",
            "street",
            "--hub",
            &contact,
            "--out",
            &file,
        ]);
        let mesh = format!("{file}#{}", made["root"].as_str().unwrap());
        let hub = self.node(&[
            "up",
            "--mesh",
            &mesh,
            "--state-dir",
            &state,
            "--bind",
            &addr,
        ]);
        // It has nobody to attach to, and that is not a failure.
        assert_eq!(
            hub.ready["open_mesh"]["detail"],
            Value::Null,
            "{}",
            hub.ready
        );
        (hub, mesh)
    }

    fn refused(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(!out.status.success(), "{args:?} was accepted");
        stderr(&out)
    }

    /// A mesh root key; returns its file.
    fn root(&self, name: &str) -> String {
        let file = self.arg(name);
        self.json(&["identity", "generate", "--out", &file]);
        file
    }

    fn hub_contact(&self, state: &str, addr: &str) -> String {
        let state = self.arg(state);
        let out = self.json(&["mesh", "hub-contact", "--addr", addr, "--state-dir", &state]);
        out["hub"].as_str().unwrap().to_string()
    }
}

struct Node {
    child: Child,
    events: BufReader<ChildStdout>,
    ready: Value,
    /// Events before `ready`.
    before: Vec<Value>,
}

impl Node {
    fn entity(&self) -> String {
        self.ready["entity_id"].as_str().unwrap().to_string()
    }

    fn stopped(mut self) {
        let mut rest = String::new();
        self.events.read_to_string(&mut rest).unwrap();
        assert!(self.child.wait().unwrap().success(), "{rest}");
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

const LOCAL: [&str; 2] = ["--bind", "127.0.0.1:0"];

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn text(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap().trim().to_string()
}

#[test]
fn a_descriptor_is_signed_inspected_and_replaced() {
    let fx = Fx::new();
    let root = fx.root("root.toml");
    let hub = fx.hub_contact("hub", "hub.example.net:7777");
    // The hub keeps its keys: the contact can be asked for again.
    assert_eq!(hub, fx.hub_contact("hub", "hub.example.net:7777"));

    let (first, second) = (fx.arg("one"), fx.arg("two"));
    let made = fx.json(&[
        "mesh",
        "descriptor",
        "sign",
        "--root-identity",
        &root,
        "--name",
        "street",
        "--hub",
        &hub,
        "--out",
        &first,
    ]);
    assert_eq!(made["serial"], 1);
    assert_eq!(made["hubs"], serde_json::json!([hub]));
    let root_hex = made["root"].as_str().unwrap();

    // From the file, and from the text itself.
    for source in [first.clone(), text(&fx.path("one"))] {
        let seen = fx.json(&["mesh", "descriptor", "inspect", &source, "--root", root_hex]);
        assert_eq!(seen["name"], "street");
        assert_eq!(seen["trust_domain"], made["trust_domain"]);
    }
    let foreign = "11".repeat(32);
    let why = fx.refused(&["mesh", "descriptor", "inspect", &first, "--root", &foreign]);
    assert!(why.contains("pinned root"), "{why}");

    // The next one keeps the mesh key unless told otherwise.
    let sign_next = |root: &str, out: &str, extra: &[&str]| {
        let mut args = vec![
            "mesh",
            "descriptor",
            "sign",
            "--root-identity",
            root,
            "--previous",
            &first,
            "--hub",
            &hub,
            "--out",
            out,
        ];
        args.extend(extra);
        fx.run(&args)
    };
    assert!(sign_next(&root, &second, &[]).status.success());
    let next = fx.json(&["mesh", "descriptor", "inspect", &second]);
    assert_eq!((&next["serial"], &next["name"]), (&2.into(), &made["name"]));
    assert_eq!(next["trust_domain"], made["trust_domain"]);

    let moved = fx.arg("moved");
    assert!(sign_next(&root, &moved, &["--new-key"]).status.success());
    let moved = fx.json(&["mesh", "descriptor", "inspect", &moved]);
    assert_ne!(moved["trust_domain"], made["trust_domain"]);

    // Another root cannot continue this mesh, and no file is replaced.
    let other = fx.root("other.toml");
    let out = sign_next(&other, &fx.arg("three"), &[]);
    assert!(!out.status.success() && !fx.path("three").exists());
    assert!(!sign_next(&root, &second, &[]).status.success());
}

/// The default state directories follow the environment only there.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_command_joins_and_a_provider_and_a_consumer_run_beside_it() {
    let street = Fx::new();
    let (hub, mesh) = street.hub();
    let hub_node = &hub.ready["node_id"];

    // A clean device: one command, and the same one again.
    let a = Fx::new();
    let up = |mesh: &str| a.node(&["up", "--mesh", mesh, LOCAL[0], LOCAL[1]]);
    let first = up(&mesh);
    let on = &first.ready["open_mesh"];
    assert_eq!(
        (&on["attached"], &on["hub"]),
        (&json!(true), hub_node),
        "{on}"
    );
    let entity = first.entity();
    assert_eq!(a.json(&["down", "--mesh", "street"])["state"], "stopped");
    first.stopped();
    let again = up(&mesh);
    assert_eq!(again.entity(), entity);
    a.json(&["down", "--mesh", "street"]);
    again.stopped();
    // The name is enough by now.
    let node = up("street");
    assert_eq!(node.entity(), entity);
    let status = a.json(&["node", "status", "--mesh", "street"]);
    assert_eq!(status["link"]["attached"], true, "{status}");
    // It did not touch the profile's own node.
    assert_eq!(a.json(&["node", "status"])["state"], "stopped");

    // Another device learns who it is there, to be let in by name.
    let b = Fx::new();
    let b_state = b.arg("caller");
    let joined = b.json(&["join", &mesh, "--state-dir", &b_state]);
    assert_eq!(
        (&joined["attached"], &joined["mesh"]),
        (&json!(true), &json!("street"))
    );
    let origin = joined["origin_hash"].as_str().unwrap();

    // The provider runs beside the node, as somebody else.
    let audit = a.path("invocations.jsonl");
    let control = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let piped = |c: Command| {
        let mut c = tokio::process::Command::from(c);
        c.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        c
    };
    let mut wrap = a.command();
    wrap.args([
        "--output",
        "ndjson",
        "--timeout",
        "30s",
        "wrap",
        "echo",
        "--mesh",
        "street",
    ])
    .args(["--allow", origin, "--", "python3"])
    .arg(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/capability_server.py"
    ))
    .arg(&audit)
    .arg(control.local_addr().unwrap().to_string());
    let mut provider = piped(wrap).spawn().unwrap();
    let served = tokio::time::timeout(Duration::from_secs(30), control.accept());
    let _control = served.await.expect("the provider starts").unwrap();
    let mut events = tokio::io::BufReader::new(provider.stdout.take().unwrap()).lines();
    let wrapped: Value = serde_json::from_str(&events.next_line().await.unwrap().unwrap()).unwrap();
    let provider_node = wrapped["connection"]["node_id"].as_str().unwrap();
    assert_ne!(provider_node, node.ready["node_id"].as_str().unwrap());
    let provider_id = u64::from_str_radix(provider_node.trim_start_matches("0x"), 16).unwrap();

    // The consumer finds it through the hub and calls it.
    let cap_id = format!("{provider_id}/echo_journey_echo");
    let mut serve = b.command();
    serve
        .args([
            "--timeout",
            "30s",
            "mcp",
            "serve",
            "--mesh",
            &mesh,
            "--state-dir",
            &b_state,
        ])
        .arg("--pin-store")
        .arg(b.path("pins.json"));
    let mut caller = piped(serve).spawn().unwrap();
    let mut mcp = client::Client::new(caller.stdin.take().unwrap(), caller.stdout.take().unwrap());
    mcp.initialize().await;
    let mut last = String::new();
    let found = tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let query = json!({"query": "journey_echo"});
            let found = mcp.tool("net_search_capabilities", query).await;
            last = client::text(&found).to_string();
            let rows: Value = serde_json::from_str(&last).unwrap_or_default();
            let rows = rows["capabilities"].as_array().cloned().unwrap_or_default();
            let of_provider = |r: &Value| {
                let id = r["cap_id"].as_str()?;
                id.starts_with(&format!("{provider_id}/"))
                    .then(|| id.to_string())
            };
            if let Some(id) = rows.iter().find_map(of_provider) {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
    let found = found.await;
    let cap_id = found.unwrap_or_else(|_| panic!("{cap_id} is not found; last search: {last}"));
    let pins = b.arg("pins.json");
    b.json(&["mcp", "pin", "approve", &cap_id, "--pin-store", &pins]);
    let call = json!({"cap_id": cap_id, "arguments": {"message": "hello"}});
    let result = mcp.tool("net_invoke_capability", call).await;
    assert_eq!(result["isError"], false, "{result}");
    assert_eq!(std::fs::read_to_string(&audit).unwrap().lines().count(), 1);

    // Leaving takes a stopped node, and holds until it is undone.
    let why = a.refused(&["leave", "--mesh", "street"]);
    assert!(why.contains("in use"), "{why}");
    a.json(&["down", "--mesh", "street"]);
    node.stopped();
    assert_eq!(a.json(&["leave", "--mesh", "street"])["state"], "left");
    let why = a.refused(&["up", "--mesh", "street"]);
    assert!(why.contains("--rejoin"), "{why}");
    a.json(&["join", "street", "--rejoin"]);
    assert_eq!(up("street").entity(), entity);
}

#[test]
fn private_and_open_state_never_mix() {
    let fx = Fx::new();
    let (_hub, mesh) = fx.hub();

    let own = fx.arg("own");
    let private = fx.node(&["up", "--state-dir", &own, LOCAL[0], LOCAL[1]]);
    let private_domain = private.ready["trust_domain"].clone();
    fx.json(&["down", "--state-dir", &own]);
    private.stopped();
    for args in [
        &["up", "--mesh", &mesh, "--state-dir", &own][..],
        &["join", &mesh, "--state-dir", &own][..],
    ] {
        let why = fx.refused(args);
        assert!(why.contains("private mesh"), "{why}");
    }
    let private = fx.node(&["up", "--state-dir", &own, LOCAL[0], LOCAL[1]]);
    assert_eq!(private.ready["trust_domain"], private_domain);

    let open = fx.arg("open");
    fx.json(&["join", &mesh, "--state-dir", &open]);
    for flags in [&["--enroll"][..], &["--psk-from", "stdin"][..]] {
        let mut args = vec!["up", "--state-dir", &open];
        args.extend(flags);
        let why = fx.refused(&args);
        assert!(why.contains("open mesh"), "{why}");
    }
    // Without a flag it runs where it belongs.
    let node = fx.node(&["up", "--state-dir", &open, LOCAL[0], LOCAL[1]]);
    assert_eq!(node.ready["psk_source"], "open_mesh");
    assert_ne!(node.ready["trust_domain"], private_domain);

    // Another root's word is not enough, and neither is no root at all.
    let (file, _) = mesh.split_once('#').unwrap();
    let fresh = fx.arg("fresh");
    let foreign = format!("{file}#{}", "11".repeat(32));
    for named in [foreign.as_str(), text(Path::new(file)).as_str()] {
        fx.refused(&["join", named, "--state-dir", &fresh]);
        assert!(!Path::new(&fresh).exists());
    }
}

/// The web server is trusted with nothing, and needed only the first time.
#[cfg(unix)]
#[test]
fn a_descriptor_comes_from_a_web_server_and_is_kept() {
    let fx = Fx::new();
    let (_hub, mesh) = fx.hub();
    let (file, root) = mesh.split_once('#').unwrap();
    let body = text(Path::new(file));
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/street#{root}", server.local_addr().unwrap());
    let served = std::thread::spawn(move || {
        let (mut stream, _) = server.accept().unwrap();
        let mut request = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        while request.read_line(&mut line).unwrap() > 2 {
            line.clear();
        }
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", body.len());
        stream.write_all((head + &body).as_bytes()).unwrap();
    });
    let device = Fx::new();
    let joined = device.json(&["join", &url]);
    served.join().unwrap();
    // The server is gone.
    let node = device.node(&["up", "--mesh", &url, LOCAL[0], LOCAL[1]]);
    assert_eq!(node.ready["entity_id"], joined["device"]);
    assert_eq!(node.ready["open_mesh"]["attached"], true);
}

#[test]
fn a_private_token_is_redeemed_by_up_itself_once() {
    let fx = Fx::new();
    let (operator, device) = (fx.arg("operator"), fx.arg("device"));
    let _operator = fx.node(&[
        "up",
        "--enroll",
        "--no-port-mapping",
        "--no-relay",
        "--state-dir",
        &operator,
        LOCAL[0],
        LOCAL[1],
    ]);
    let invite = fx.json(&["invite", "create", "--state-dir", &operator]);
    let token = invite["token"].as_str().unwrap();
    let args = [
        "up",
        "--join",
        token,
        "--yes",
        "--state-dir",
        &device,
        LOCAL[0],
        LOCAL[1],
    ];
    let first = fx.node(&args);
    assert_eq!(first.before, ["joined"]);
    assert_eq!(first.ready["joined"]["attached"], true);
    let entity = first.entity();
    fx.json(&["down", "--state-dir", &device]);
    first.stopped();
    let again = fx.node(&args);
    assert_eq!(again.before, [] as [Value; 0]);
    assert_eq!(again.entity(), entity);
}

/// One machine on both kinds of mesh: nothing of the private one shows on the
/// open one, and the two cannot talk.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_mesh_runs_beside_an_open_one_and_stays_hidden() {
    use net_sdk::enrollment::descriptor::MeshDescriptor;
    use net_sdk::enrollment::open_mesh::OpenMeshJoin;

    let street = Fx::new();
    let (_hub, mesh) = street.hub();
    let a = Fx::new();
    let kinds = || {
        let all = a.json(&["node", "status", "--all"]);
        let row = |r: &Value| format!("{} {} {}", r["kind"], r["mesh"], r["state"]);
        let rows: Vec<_> = all.as_array().unwrap().iter().map(row).collect();
        rows.join(", ").replace('"', "")
    };
    // Joining the open mesh starts no private one.
    let public = a.node(&["up", "--mesh", &mesh, LOCAL[0], LOCAL[1]]);
    assert_eq!(kinds(), "own null stopped, open street ready");
    // Nor does a name alone: it has to be asked for.
    a.refused(&["up", "--mesh", "home", LOCAL[0], LOCAL[1]]);

    // A relay and an identity in the profile are for the profile's own node.
    let relay = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    relay
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let shared = a.root("shared.toml");
    let profile = format!(
        "[default]\nrelay = \"{}\"\nidentity = \"{shared}\"\n",
        relay.local_addr().unwrap()
    );
    std::fs::write(a.path("config.toml"), profile).unwrap();
    let enroll = ["--enroll", "--no-port-mapping", LOCAL[0], LOCAL[1]];
    let start = |args: &[&str]| a.node(&[&["up"], args, &enroll[..]].concat());
    let home = start(&["--mesh", "home", "--private"]);
    assert_eq!(home.ready["enrollment"]["domain_name"], "home");
    let mut buf = [0u8; 2048];
    assert!(relay.recv_from(&mut buf).is_err(), "it called the relay");
    assert_eq!(
        kinds(),
        "own null stopped, private home ready, open street ready"
    );
    let own = start(&[]);
    relay
        .recv_from(&mut buf)
        .expect("the control: the profile's node calls it");
    let ids = [&public, &home, &own].map(Node::entity);
    assert!(ids[0] != ids[1] && ids[1] != ids[2], "{ids:?}");
    assert_ne!(home.ready["trust_domain"], public.ready["trust_domain"]);

    // A stranger on the open mesh hears of the node there, never of the other,
    // and cannot connect to it even when told where it is.
    let (file, root) = mesh.split_once('#').unwrap();
    let descriptor = MeshDescriptor::inspect(&text(Path::new(file))).unwrap();
    assert_eq!(hex::encode(descriptor.root().as_bytes()), root);
    let (me, root) = (
        net_sdk::identity::Identity::generate(),
        descriptor.root().clone(),
    );
    let dir = a.path("stranger");
    let join = OpenMeshJoin::install(&dir, me, descriptor, &root, None, 0).unwrap();
    let bind = "127.0.0.1:0".parse().unwrap();
    let stranger = join.mesh_builder(bind).unwrap().build().await.unwrap();
    stranger.start().unwrap();
    let wait = Duration::from_secs(10);
    join.attach(&stranger, wait).await.unwrap().unwrap();
    let id = |n: &Node| {
        let id = n.ready["node_id"].as_str().unwrap();
        u64::from_str_radix(id.trim_start_matches("0x"), 16).unwrap()
    };
    let heard = |n: &Node| stranger.node().peer_announced_noise_pubkey(id(n)).is_some();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !heard(&public) {
        assert!(
            std::time::Instant::now() < deadline,
            "never heard of the open node"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!heard(&home));
    let key: [u8; 32] = hex::decode(home.ready["public_key"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    let addr = home.ready["bind"].as_str().unwrap();
    let dial = stranger.connect_via(addr, &key, id(&home));
    let dialed = tokio::time::timeout(Duration::from_secs(5), dial).await;
    assert!(!matches!(dialed, Ok(Ok(()))));

    // It stays private when started again by name, or by directory alone.
    let entity = home.entity();
    let state = home.ready["state_dir"].as_str().unwrap().to_string();
    for by in [["--mesh", "home"], ["--state-dir", &state]] {
        a.json(&["down", "--mesh", "home"]);
        let again = start(&by);
        assert_eq!(again.entity(), entity);
        assert!(
            again.ready["enrollment"]["relay"].is_null(),
            "{}",
            again.ready
        );
    }
}

#[cfg(unix)]
#[test]
fn a_private_mesh_takes_no_public_key_and_no_shared_identity() {
    let fx = Fx::new();
    let (_hub, mesh) = fx.hub();
    fx.json(&["join", &mesh]);
    let (file, _) = mesh.split_once('#').unwrap();
    let descriptor =
        net_sdk::enrollment::descriptor::MeshDescriptor::inspect(&text(Path::new(file))).unwrap();
    let key = fx.arg("key");
    std::fs::write(&key, hex::encode(descriptor.psk().expose_bytes())).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    let source = format!("file:{key}");
    let why = fx.refused(&["up", "--mesh", "home", "--private", "--psk-from", &source]);
    assert!(
        why.contains("public key of the open mesh `street`"),
        "{why}"
    );
    let own = fx.arg("own");
    let why = fx.refused(&["up", "--state-dir", &own, "--psk-from", &source]);
    assert!(
        why.contains("public key of the open mesh `street`"),
        "{why}"
    );

    let id = fx.root("id.toml");
    fx.refused(&["up", "--mesh", "home", "--private", "--identity", &id]);
    let why = fx.refused(&["up", "--mesh", "street", "--private"]);
    assert!(why.contains("choose another name"), "{why}");
}

/// Being named with `--allow` is about who somebody is, not who they say they
/// are. Everybody on an open mesh has its key and can read who else is there.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_impostor_of_an_allowed_caller_cannot_run_its_tools() {
    use net::adapter::net::{ChannelConfigRegistry, EntityKeypair, MeshNode, MeshNodeConfig};
    use net_sdk::enrollment::{attach, descriptor::MeshDescriptor};

    let street = Fx::new();
    let (_hub, mesh) = street.hub();
    let (file, _) = mesh.split_once('#').unwrap();
    let descriptor = MeshDescriptor::inspect(&text(Path::new(file))).unwrap();

    let owner = EntityKeypair::generate();
    let a = Fx::new();
    let audit = a.path("invocations.jsonl");
    let control = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut wrap = a.command();
    wrap.args(["--output", "ndjson", "--timeout", "30s", "wrap", "echo"])
        .args(["--mesh", &mesh, "--allow"])
        .arg(format!("{:#x}", owner.origin_hash()))
        .args(["--", "python3"])
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/capability_server.py"
        ))
        .arg(&audit)
        .arg(control.local_addr().unwrap().to_string());
    let mut wrap = tokio::process::Command::from(wrap);
    wrap.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut provider = wrap.kill_on_drop(true).spawn().unwrap();
    let served = tokio::time::timeout(Duration::from_secs(30), control.accept());
    let _control = served.await.expect("the provider starts").unwrap();
    let mut events = tokio::io::BufReader::new(provider.stdout.take().unwrap()).lines();
    let wrapped: Value = serde_json::from_str(&events.next_line().await.unwrap().unwrap()).unwrap();
    let id = wrapped["connection"]["node_id"].as_str().unwrap();
    let id = u64::from_str_radix(id.trim_start_matches("0x"), 16).unwrap();

    let calls = || std::fs::read_to_string(&audit).map_or(0, |a| a.lines().count());
    let call = |keys: EntityKeypair, prove: bool| {
        let psk = *descriptor.psk().expose_bytes();
        let hubs = descriptor.hubs().to_vec();
        async move {
            let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), psk);
            let node = std::sync::Arc::new(MeshNode::new(keys, config).await.unwrap());
            node.start();
            let wait = Duration::from_secs(10);
            attach::attach_hubs(&node, &hubs, wait).await.unwrap();
            let mesh = net_sdk::mesh::Mesh::from_node_arc(
                node.clone(),
                std::sync::Arc::new(ChannelConfigRegistry::new()),
                None,
            );
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while let Err(e) = mesh.ensure_session(id, wait).await {
                assert!(std::time::Instant::now() < deadline, "{e}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            if prove {
                node.reannounce_current_capabilities().await.unwrap();
                node.prove_identity_to(id).await.unwrap();
            }
            let body = br#"{"message":"hello"}"#.to_vec().into();
            let call = mesh.call(id, "journey_echo", body, Default::default());
            let reply = tokio::time::timeout(Duration::from_secs(5), call).await;
            let _ = mesh.shutdown().await;
            reply.map(|r| r.map(|r| r.body))
        }
    };
    // The owner calls once and leaves; the provider goes on knowing it.
    let real = call(owner.clone(), true).await;
    assert_eq!(calls(), 1, "the control: the owner may call: {real:?}");
    // With the public half alone it has the owner's node id and origin.
    let impostor = EntityKeypair::public_only(owner.entity_id().clone());
    let reply = call(impostor, false).await;
    assert_eq!(calls(), 1, "the tool ran for an impostor: {reply:?}");
}
