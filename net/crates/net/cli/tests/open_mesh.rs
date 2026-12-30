//! An open mesh through the CLI: anybody joins it with a public descriptor.
//! Real subprocesses on loopback.

#[path = "fixtures/capability_client.rs"]
mod client;

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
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
        self.hub_of(None)
    }

    /// The same, certified by `org`. Such a hub is told to accept strangers.
    fn hub_of(&self, org: Option<&Org>) -> (Node, String) {
        let root = self.root("root.toml");
        let port = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = port.local_addr().unwrap().to_string();
        drop(port);
        let (state, file) = (self.arg("hub"), self.arg("street.mesh"));
        let contact = self.hub_contact("hub", &addr);
        let (mut certified, mut open) = (Vec::new(), None);
        if let Some(org) = org {
            org.adopt(self, "hub", contact.split_once('@').unwrap().0);
            certified = vec!["--hub-org", &org.id];
            open = Some("--accept-non-members");
        }
        let sign = [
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
        ];
        let made = self.json(&[&sign[..], &certified].concat());
        let mesh = format!("{file}#{}", made["root"].as_str().unwrap());
        let mut up = vec!["up", "--mesh", &mesh, "--state-dir", &state];
        up.extend(["--bind", &addr]);
        up.extend(open);
        let hub = self.node(&up);
        // It has nobody to attach to, and that is not a failure.
        assert_eq!(
            hub.ready["open_mesh"]["detail"],
            Value::Null,
            "{}",
            hub.ready
        );
        (hub, mesh)
    }

    /// Read the state of the node on `street` until `done`.
    fn until(&self, what: &str, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            let status = self.json(&["node", "status", "--mesh", "street"]);
            if done(&status["link"]) {
                return status;
            }
            assert!(std::time::Instant::now() < deadline, "{what}: {status}");
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    /// Sign a descriptor of a mesh `name` with the root key in `root`, for a hub
    /// that does not run; returns `<file>#<root key>`.
    fn descriptor(&self, root: &str, name: &str, valid_for: &str) -> String {
        let contact = self.hub_contact(&format!("hub-of-{name}"), "127.0.0.1:9");
        let file = self.arg(&format!("{name}.mesh"));
        let made = self.json(&[
            "mesh",
            "descriptor",
            "sign",
            "--root-identity",
            root,
            "--name",
            name,
            "--hub",
            &contact,
            "--valid-for",
            valid_for,
            "--out",
            &file,
        ]);
        format!("{file}#{}", made["root"].as_str().unwrap())
    }

    /// `join` a mesh whose hub does not run: it says so, and has joined.
    fn join_alone(&self, args: &[&str]) {
        let why = self.refused(&[&["join"], args].concat());
        assert!(why.contains("but no hub answered"), "{why}");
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

/// An organization, whose root key and shared audience are in `home`.
struct Org {
    home: Fx,
    id: String,
}

impl Org {
    fn new() -> Self {
        let home = Fx::new();
        let (key, audience) = (home.arg("org.toml"), home.arg("audience"));
        let made = home.json(&["org", "keygen", "--out", &key]);
        home.json(&[
            "org",
            "audience-keygen",
            "--org-key",
            &key,
            "--out",
            &audience,
        ]);
        let id = made["org_id_hex"].as_str().unwrap().to_string();
        Self { home, id }
    }

    /// Make the node of `state`, which is `entity`, a member.
    fn adopt(&self, fx: &Fx, state: &str, entity: &str) {
        let (key, audience) = (self.home.arg("org.toml"), self.home.arg("audience"));
        let cert = self.home.arg(&format!("{entity}.json"));
        let issue = ["org", "issue-cert", "--org-key", &key, "--member", entity];
        self.home.json(&[&issue[..], &["--out", &cert]].concat());
        let authority = fx.path(state).join("authority").display().to_string();
        let adopt = ["node", "adopt", "--cert", &cert, "--entity", entity];
        let into = ["--authority-dir", &authority, "--audience", &audience];
        fx.json(&[&adopt[..], &into].concat());
    }

    /// Join `mesh` in `state` and make that node a member. Its origin.
    fn member(&self, fx: &Fx, state: &str, mesh: &str) -> String {
        let joined = fx.json(&["join", mesh, "--state-dir", &fx.arg(state)]);
        self.adopt(fx, state, joined["device"].as_str().unwrap());
        joined["origin_hash"].as_str().unwrap().to_string()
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

/// Where the default profile keeps the private mesh `name`.
fn home_dir(fx: &Fx, name: &str) -> String {
    let all = fx.json(&["node", "status", "--all"]);
    let row = all.as_array().unwrap().iter().find(|r| r["mesh"] == name);
    row.unwrap()["state_dir"].as_str().unwrap().to_string()
}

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
    let result = use_echo(&b, "caller", &mesh, provider_id).await;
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
    // Nor from somebody who runs a mesh on that key and invites to it.
    let other = Fx::new();
    let _operator = other.node(&[
        "up",
        "--enroll",
        "--no-port-mapping",
        "--no-relay",
        "--psk-from",
        &source,
        LOCAL[0],
        LOCAL[1],
    ]);
    let invite = other.json(&["invite", "create"]);
    let token = invite["token"].as_str().unwrap();
    let joining = [
        "up",
        "--mesh",
        "home",
        "--private",
        "--join",
        token,
        "--yes",
    ];
    let why = fx.refused(&[&joining[..], &LOCAL].concat());
    assert!(
        why.contains("public key of the open mesh `street`"),
        "{why}"
    );
    // And before it used the invitation.
    assert!(!why.contains("Joining"), "{why}");
    let offers = other.json(&["invite", "status"]).to_string();
    assert!(offers.contains("\"offered\""), "{offers}");

    let id = fx.root("id.toml");
    fx.refused(&["up", "--mesh", "home", "--private", "--identity", &id]);
    let why = fx.refused(&["up", "--mesh", "street", "--private"]);
    assert!(why.contains("choose another name"), "{why}");
}

/// A provider of the recorded echo tool that runs until it is dropped.
#[cfg(unix)]
struct Echo {
    _wrap: tokio::process::Child,
    _control: tokio::net::TcpStream,
    /// What `wrap` reported.
    wrapped: Value,
    id: u64,
    audit: PathBuf,
}

#[cfg(unix)]
impl Echo {
    /// Run `wrap` on `mesh` with `flags`. The server writes the environment
    /// it was given to `env` first.
    async fn start(fx: &Fx, mesh: &str, flags: &[&str]) -> Self {
        let audit = fx.path("invocations.jsonl");
        let control = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut wrap = fx.command();
        wrap.args(["--output", "ndjson", "--timeout", "30s", "wrap", "echo"])
            .args(["--mesh", mesh])
            .args(flags)
            .env("UNRELATED_SECRET", "do not hand on")
            .args(["--", "sh", "-c", r#"env > "$0"; exec python3 "$@""#])
            .arg(fx.path("env"))
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/capability_server.py"
            ))
            .arg(&audit)
            .arg(control.local_addr().unwrap().to_string());
        let mut wrap = tokio::process::Command::from(wrap);
        wrap.stdin(Stdio::piped()).stdout(Stdio::piped());
        let mut wrap = wrap.kill_on_drop(true).spawn().unwrap();
        let served = tokio::time::timeout(Duration::from_secs(30), control.accept());
        let control = served.await.expect("the provider starts").unwrap().0;
        let mut events = tokio::io::BufReader::new(wrap.stdout.take().unwrap()).lines();
        let wrapped = events.next_line().await.unwrap().unwrap();
        let wrapped: Value = serde_json::from_str(&wrapped).unwrap();
        let id = wrapped["connection"]["node_id"].as_str().unwrap();
        let id = u64::from_str_radix(id.trim_start_matches("0x"), 16).unwrap();
        Self {
            _wrap: wrap,
            _control: control,
            wrapped,
            id,
            audit,
        }
    }

    /// How often the tool ran.
    fn calls(&self) -> usize {
        std::fs::read_to_string(&self.audit).map_or(0, |a| a.lines().count())
    }
}

/// Run `mcp serve` in `state`, find the echo tool of `provider` with it, and
/// call that.
#[cfg(unix)]
async fn use_echo(fx: &Fx, state: &str, mesh: &str, provider: u64) -> Value {
    let pins = fx.arg("pins.json");
    let mut serve = fx.command();
    serve
        .args(["--timeout", "30s", "mcp", "serve", "--mesh", mesh])
        .args(["--state-dir", &fx.arg(state), "--pin-store", &pins]);
    let mut serve = tokio::process::Command::from(serve);
    serve.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut caller = serve.kill_on_drop(true).spawn().unwrap();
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
            let ids = rows.iter().filter_map(|r| r["cap_id"].as_str());
            let mut ours = ids.filter(|id| id.starts_with(&format!("{provider}/")));
            if let Some(id) = ours.next() {
                return id.to_string();
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
    let found = found.await;
    let id = found.unwrap_or_else(|_| panic!("{provider} is not found; last search: {last}"));
    fx.json(&["mcp", "pin", "approve", &id, "--pin-store", &pins]);
    let call = json!({"cap_id": id, "arguments": {"message": "hello"}});
    mcp.tool("net_invoke_capability", call).await
}

/// Somebody who knows of the mesh only what its descriptor says.
#[cfg(unix)]
async fn stranger(mesh: &str, keys: net::adapter::net::EntityKeypair) -> net_sdk::mesh::Mesh {
    enter(mesh, keys).await.unwrap()
}

/// The same, or why the hub does not let it in.
#[cfg(unix)]
async fn enter(
    mesh: &str,
    keys: net::adapter::net::EntityKeypair,
) -> Result<net_sdk::mesh::Mesh, String> {
    use net::adapter::net::{ChannelConfigRegistry, MeshNode, MeshNodeConfig};
    use net_sdk::enrollment::{attach, descriptor::MeshDescriptor};

    let (file, _) = mesh.split_once('#').unwrap();
    let descriptor = MeshDescriptor::inspect(&text(Path::new(file))).unwrap();
    let psk = *descriptor.psk().expose_bytes();
    let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), psk).with_public_psk(true);
    let node = std::sync::Arc::new(MeshNode::new(keys, config).await.unwrap());
    node.start();
    attach::attach_hubs(&node, descriptor.hubs(), Duration::from_secs(10))
        .await
        .map_err(|e| e.to_string())?;
    let channels = std::sync::Arc::new(ChannelConfigRegistry::new());
    Ok(net_sdk::mesh::Mesh::from_node_arc(node, channels, None))
}

/// A session of `mesh` with `provider`, once the two know of each other.
#[cfg(unix)]
async fn reach(mesh: &net_sdk::mesh::Mesh, provider: u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while let Err(e) = mesh.ensure_session(provider, Duration::from_secs(10)).await {
        assert!(std::time::Instant::now() < deadline, "{e}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Call the echo tool: its answer, or why there is none.
#[cfg(unix)]
async fn echo(mesh: &net_sdk::mesh::Mesh, provider: u64) -> Result<(), String> {
    let body = br#"{"message":"hello"}"#.to_vec().into();
    let call = mesh.call(provider, "journey_echo", body, Default::default());
    match tokio::time::timeout(Duration::from_secs(5), call).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("no answer".into()),
    }
}

/// Being named with `--allow` is about who somebody is, not who they say they
/// are. Everybody on an open mesh has its key and can read who else is there.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_impostor_of_an_allowed_caller_cannot_run_its_tools() {
    use net::adapter::net::EntityKeypair;

    let street = Fx::new();
    let (_hub, mesh) = street.hub();
    let owner = EntityKeypair::generate();
    let a = Fx::new();
    let origin = format!("{:#x}", owner.origin_hash());
    let provider = Echo::start(&a, &mesh, &["--allow", &origin]).await;

    // The owner calls once and leaves; the provider goes on knowing it.
    let real = stranger(&mesh, owner.clone()).await;
    reach(&real, provider.id).await;
    real.node().reannounce_current_capabilities().await.unwrap();
    real.prove_identity_to(provider.id).await.unwrap();
    let reply = echo(&real, provider.id).await;
    let _ = real.shutdown().await;
    assert_eq!(
        provider.calls(),
        1,
        "the control: the owner may call: {reply:?}"
    );

    // With the public half alone it has the owner's node id and origin, and
    // cannot sign for them. The hub that `net-mesh up` runs keeps it out.
    let impostor = EntityKeypair::public_only(owner.entity_id().clone());
    let refused = enter(&mesh, impostor).await.err().unwrap_or_default();
    assert!(refused.contains("did not prove which node"), "{refused}");
    assert_eq!(provider.calls(), 1, "the tool ran for an impostor");
}

/// `--public` opens one provider's tools to anyone, within limits. The
/// provider beside it stays its owner's.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stranger_calls_a_public_tool_within_its_limits() {
    use net::adapter::net::EntityKeypair;

    let street = Fx::new();
    let (_hub, mesh) = street.hub();
    let (a, b) = (Fx::new(), Fx::new());
    let public = ["--public", "--no-credentials", "--force"];
    let limits = ["--per-caller-limit", "2", "--total-limit", "3"];
    let open = Echo::start(&a, &mesh, &[&public[..], &limits[..]].concat()).await;
    let owned = Echo::start(&b, &mesh, &[]).await;
    assert_eq!(open.wrapped["visibility"], "public");
    assert_eq!(open.wrapped["scope"], "anyone");
    assert_eq!(open.wrapped["limits"]["calls_per_minute"], 3);
    assert_eq!(owned.wrapped["visibility"], "owner_only");
    assert!(owned.wrapped.get("limits").is_none());

    // Strangers drive the public one, so it does not get this shell's secrets.
    let env = |fx: &Fx| text(&fx.path("env"));
    assert!(env(&b).contains("UNRELATED_SECRET"), "the control");
    assert!(!env(&a).contains("UNRELATED_SECRET"), "{}", env(&a));

    let first = stranger(&mesh, EntityKeypair::generate()).await;
    reach(&first, open.id).await;
    reach(&first, owned.id).await;
    let refused = echo(&first, owned.id).await.unwrap_err();
    assert!(refused.contains("owner scope"), "{refused}");
    echo(&first, open.id).await.unwrap();
    echo(&first, open.id).await.unwrap();
    let refused = echo(&first, open.id).await.unwrap_err();
    assert!(refused.contains("from one caller"), "{refused}");

    // Another identity gets its own share, but not past the total.
    let second = stranger(&mesh, EntityKeypair::generate()).await;
    reach(&second, open.id).await;
    echo(&second, open.id).await.unwrap();
    let refused = echo(&second, open.id).await.unwrap_err();
    assert!(refused.contains("takes 3 calls a minute"), "{refused}");
    assert_eq!((open.calls(), owned.calls()), (3, 0));
    let _ = first.shutdown().await;
    let _ = second.shutdown().await;
}

/// A server with a credential is never opened to strangers, and one that may
/// have some only on the owner's word. Nothing is joined or started first.
#[test]
fn a_tool_that_may_hold_credentials_is_not_made_public() {
    let fx = Fx::new();
    let public = |flags: &[&str], server: &[&str]| {
        let head = ["wrap", "x", "--mesh", "never-joined", "--public"];
        fx.refused(&[&head[..], flags, &["--"], server].concat())
    };
    let sure = ["--no-credentials", "--force"];
    let unknown = public(&[], &["server"]);
    assert!(unknown.contains("--no-credentials --force"), "{unknown}");
    let key = [&sure[..], &["--env", "GITHUB_TOKEN=hunter2"]].concat();
    for (flags, server, says) in [
        (&key[..], &["server"][..], "GITHUB_TOKEN"),
        (&sure, &["server", "--api-key=hunter2"], "-api-key"),
        (&sure, &["server", "db://me:hunter2@host/x"], "password"),
        (&sure, &["npx", "server-github"], "external service"),
        (
            &sure,
            &["docker", "run", "-e", "DB_PASSWORD=hunter2", "x"],
            "DB_PASSWORD",
        ),
    ] {
        let refused = public(flags, server);
        assert!(refused.contains(says), "{refused}");
        assert!(!refused.contains("hunter2"), "{refused}");
    }
    // Whom to let in is one question with one answer.
    let both = public(&[&sure[..], &["--allow", "0x1"]].concat(), &["server"]);
    assert!(both.contains("cannot be used with"), "{both}");
}

/// Two members of an organization work together through a hub that takes
/// anybody. A stranger on that hub gets no session with either.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_organization_works_on_an_open_mesh_and_strangers_stay_out() {
    use net::adapter::net::EntityKeypair;

    let (street, project, acme) = (Fx::new(), Org::new(), Org::new());
    let (_hub, mesh) = street.hub_of(Some(&project));
    let (a, b) = (Fx::new(), Fx::new());
    acme.member(&a, "tools", &mesh);
    let colleague = acme.member(&b, "caller", &mesh);
    let state = a.arg("tools");
    let member = ["--state-dir", &state, "--allow", &colleague];
    let provider = Echo::start(&a, &mesh, &member).await;

    let result = use_echo(&b, "caller", &mesh, provider.id).await;
    assert_eq!(result["isError"], false, "{result}");
    assert_eq!(provider.calls(), 1);

    // The control: the stranger reaches a provider that is nobody's member.
    let c = Fx::new();
    let public = ["--public", "--no-credentials", "--force"];
    let open = Echo::start(&c, &mesh, &public).await;
    let someone = stranger(&mesh, EntityKeypair::generate()).await;
    reach(&someone, open.id).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !someone
        .find_nodes(&Default::default())
        .contains(&provider.id)
    {
        assert!(std::time::Instant::now() < deadline, "it is not hidden");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let wait = Duration::from_secs(5);
    let refused = someone.ensure_session(provider.id, wait).await.unwrap_err();
    let why = "no organization membership was shown";
    assert!(refused.to_string().contains(why), "{refused}");
    let _ = someone.shutdown().await;

    // Strangers could not get at a tool of a member, so it is not called public.
    let head = ["wrap", "x", "--mesh", &mesh, "--state-dir"];
    let state = b.arg("caller");
    let why = b.refused(&[&head[..], &[&state], &public, &["--", "server"]].concat());
    assert!(why.contains("--accept-non-members"), "{why}");
}

/// The project's hubs are a default. An organization can go without them, and
/// is told what strangers see of it.
#[test]
fn a_member_chooses_whose_hubs_it_uses() {
    let (street, project, acme) = (Fx::new(), Org::new(), Org::new());
    let (_hub, mesh) = street.hub_of(Some(&project));
    let a = Fx::new();
    acme.member(&a, "node", &mesh);
    let state = a.arg("node");
    let wrap = |more: &[&str]| {
        let head = ["--timeout", "20s", "wrap", "x", "--mesh", &mesh];
        let server = ["--state-dir", &state, "--", "/no/such/server"];
        a.refused(&[&head[..], more, &server].concat())
    };
    // With a hub it gets as far as the server, which does not exist.
    let listed = wrap(&[]);
    assert!(listed.contains("spawn"), "{listed}");
    let told = format!("belongs to organization {}", acme.id);
    assert!(listed.contains(&told), "{listed}");
    assert!(listed.contains("--private"), "{listed}");
    let without = wrap(&["--no-hub-org"]);
    assert!(without.contains("no hub of `street` answered"), "{without}");
    let direct = wrap(&["--no-hub-org", "--partner-org", &project.id]);
    assert!(direct.contains("spawn"), "{direct}");

    // A node that belongs to nobody is told nothing.
    let joined = Fx::new().run(&["join", &mesh]);
    assert!(joined.status.success(), "{}", stderr(&joined));
    assert!(!stderr(&joined).contains("organization"));
}

/// Nobody approves a hub. One that the descriptor does not list serves its own
/// members, connects them to those of the listed hub, and keeps the mesh going
/// when that one is gone.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn anybody_runs_a_hub_and_the_mesh_outlives_the_listed_one() {
    use net::adapter::net::EntityKeypair;

    let street = Fx::new();
    let (listed, mesh) = street.hub();
    let listed_id = listed.ready["node_id"].clone();
    let (theirs, member, tool) = (Fx::new(), Fx::new(), Fx::new());
    let port = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = port.local_addr().unwrap().to_string();
    drop(port);
    let community = theirs.node(&["up", "--mesh", &mesh, "--hub", &addr]);
    let on = &community.ready["open_mesh"];
    assert_eq!(on["hub"], listed_id, "{on}");
    let contact = on["contact"].as_str().unwrap().to_string();
    let community_id = community.ready["node_id"].clone();

    // A member of the listed hub hears of the other one.
    let up = |mesh: &str| member.node(&["up", "--mesh", mesh, LOCAL[0], LOCAL[1]]);
    let node = up(&mesh);
    assert_eq!(node.ready["open_mesh"]["hub"], listed_id);
    member.until("it hears of the hub", |on| on["known_hubs"] == 1);

    // A tool behind the one is called from behind the other.
    let public = ["--public", "--no-credentials", "--force"];
    let echoes = Echo::start(&tool, &mesh, &[&public[..], &["--via", &contact]].concat()).await;
    let caller = stranger(&mesh, EntityKeypair::generate()).await;
    caller
        .node()
        .reannounce_current_capabilities()
        .await
        .unwrap();
    reach(&caller, echoes.id).await;
    echo(&caller, echoes.id).await.unwrap();
    let _ = caller.shutdown().await;

    drop(listed);
    let moved = member.until("it moves to the other hub", |on| on["hub"] == community_id);
    assert_eq!(moved["link"]["attached"], true, "{moved}");
    // It is on disk, so a restart finds it too.
    member.json(&["down", "--mesh", "street"]);
    node.stopped();
    let node = up("street");
    assert_eq!(
        node.ready["open_mesh"]["hub"], community_id,
        "{}",
        node.ready
    );

    // Somebody new gets in with nothing but the contact.
    let late = Fx::new();
    let joined = late.json(&["join", &mesh, "--via", &contact]);
    assert_eq!(joined["hub"], community_id, "{joined}");
}

/// The flags of an open mesh do nothing on a private one, and say so.
#[test]
fn a_private_mesh_has_no_hubs_to_run_or_name() {
    let fx = Fx::new();
    let up = ["up", "--mesh", "den", "--private"];
    let why = fx.refused(&[&up[..], &["--hub", "127.0.0.1:9"]].concat());
    assert!(why.contains("--private"), "{why}");
    let why = fx.refused(&["up", "--hub", "127.0.0.1:9"]);
    assert!(why.contains("--mesh"), "{why}");
}

/// A state directory that was named by hand may be on another mesh than the one
/// that was asked for. What was meant for one is not started on the other.
#[cfg(unix)]
#[test]
fn a_state_directory_is_not_used_for_another_mesh() {
    let fx = Fx::new();
    let root = fx.root("root.toml");
    let street = fx.descriptor(&root, "street", "1d");
    let office = fx.descriptor(&root, "office", "1d");
    let state = fx.arg("a");
    fx.join_alone(&[&street, "--state-dir", &state]);
    // By its name, known here or not, and by a descriptor of the same root.
    for mesh in ["office", &office] {
        let tool = ["wrap", "x", "--mesh", mesh, "--state-dir", &state];
        let public = ["--public", "--no-credentials", "--force", "--", "server"];
        let up = ["up", "--mesh", mesh, "--state-dir", &state];
        for args in [[&tool[..], &public].concat(), up.to_vec()] {
            let why = fx.refused(&args);
            assert!(why.contains("is on the mesh `street`"), "{why}");
        }
    }
    let node = fx.node(&[
        "up",
        "--mesh",
        "street",
        "--state-dir",
        &state,
        "--bind",
        "127.0.0.1:0",
    ]);
    assert_eq!(node.ready["psk_source"], "open_mesh");
}

/// The name of a private mesh with a directory that is not one starts nothing: it
/// would run under the profile's own identity and call its relay.
#[cfg(unix)]
#[test]
fn a_private_mesh_does_not_start_in_an_unmarked_directory() {
    let fx = Fx::new();
    let home = fx.node(&["up", "--mesh", "home", "--private", LOCAL[0], LOCAL[1]]);
    fx.json(&["down", "--mesh", "home"]);
    home.stopped();
    let new = fx.arg("new");
    let why = fx.refused(&["up", "--mesh", "home", "--state-dir", &new]);
    assert!(why.contains("not the state of a private mesh"), "{why}");
    assert!(!Path::new(&new).exists());
    // Its own directory, and one that was marked, will do.
    let own = home_dir(&fx, "home");
    for args in [
        &["up", "--mesh", "home", "--state-dir", &own][..],
        &["up", "--mesh", "home", "--private", "--state-dir", &new],
        &["up", "--mesh", "home", "--state-dir", &new],
    ] {
        drop(fx.node(&[args, &LOCAL].concat()));
    }
}

/// A descriptor that ran out keeps newcomers out, and nobody who is in.
#[cfg(unix)]
#[test]
fn a_member_starts_again_after_its_descriptor_expired() {
    let fx = Fx::new();
    let root = fx.root("root.toml");
    let mesh = fx.descriptor(&root, "street", "4s");
    let signed = std::time::Instant::now();
    fx.join_alone(&[&mesh]);
    std::thread::sleep(Duration::from_secs(6).saturating_sub(signed.elapsed()));
    let node = fx.node(&["up", "--mesh", &mesh, LOCAL[0], LOCAL[1]]);
    assert_eq!(node.ready["psk_source"], "open_mesh");
    let late = Fx::new();
    for args in [&["join", &mesh][..], &["up", "--mesh", &mesh]] {
        let why = late.refused(args);
        assert!(why.contains("expired"), "{why}");
    }
}

/// A web server that answers everything with the returned text, `first` for now.
#[cfg(unix)]
fn serve(first: String) -> (std::net::SocketAddr, Arc<Mutex<String>>) {
    let body = Arc::new(Mutex::new(first));
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = server.local_addr().unwrap();
    let served = body.clone();
    std::thread::spawn(move || {
        for stream in server.incoming() {
            let mut stream = stream.unwrap();
            let mut request = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            while request.read_line(&mut line).unwrap() > 2 {
                line.clear();
            }
            let body = served.lock().unwrap().clone();
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", body.len());
            let _ = stream.write_all((head + &body).as_bytes());
        }
    });
    (at, body)
}

/// When the server has nothing usable, a member goes on with what it joined from
/// there. Another mesh of the same root is not what it asked for.
#[cfg(unix)]
#[test]
fn a_failed_fetch_does_not_choose_another_mesh() {
    let fx = Fx::new();
    let root = fx.root("root.toml");
    let prod = fx.descriptor(&root, "prod", "1d");
    let (file, root) = prod.split_once('#').unwrap();
    let (at, body) = serve(text(Path::new(file)));
    let [prod, staging] = ["prod", "staging"].map(|name| format!("http://{at}/{name}#{root}"));
    let joined = fx.node(&["up", "--mesh", &prod, LOCAL[0], LOCAL[1]]);
    fx.json(&["down", "--mesh", "prod"]);
    *body.lock().unwrap() = "<html>Bad gateway</html>".to_string();
    for args in [
        &["up", "--mesh", &staging][..],
        &["up", "--mesh", &staging, "--state-dir", &fx.arg("new")],
    ] {
        let why = fx.refused(args);
        assert!(!why.contains("from the last time"), "{why}");
    }
    let node = fx.node(&["up", "--mesh", &prod, LOCAL[0], LOCAL[1]]);
    assert_eq!(node.entity(), joined.entity());
}

/// A hub at an IPv6 address listens there, and a member calls it from there,
/// without either having to say so.
#[cfg(unix)]
#[test]
fn an_ipv6_hub_is_reached_without_a_bind_option() {
    let Ok(port) = std::net::UdpSocket::bind("[::1]:0") else {
        eprintln!("skipped: this machine has no IPv6");
        return;
    };
    let addr = port.local_addr().unwrap().to_string();
    drop(port);
    let fx = Fx::new();
    let (root, file) = (fx.root("root.toml"), fx.arg("street.mesh"));
    let contact = fx.hub_contact("hub", &addr);
    let mut sign = vec!["mesh", "descriptor", "sign", "--root-identity", &root];
    sign.extend(["--name", "street", "--hub", &contact, "--out", &file]);
    let made = fx.json(&sign);
    let mesh = format!("{file}#{}", made["root"].as_str().unwrap());
    let state = fx.arg("hub");
    let hub = fx.node(&["up", "--mesh", &mesh, "--state-dir", &state, "--hub", &addr]);
    let member = Fx::new();
    let node = member.node(&["up", "--mesh", &mesh]);
    let on = &node.ready["open_mesh"];
    assert_eq!(on["hub"], hub.ready["node_id"], "{on}");
}

/// A node asks for a new descriptor where it was last told to, and starts
/// without it when nobody answers there.
#[cfg(unix)]
#[test]
fn a_member_remembers_where_its_descriptor_moved_to() {
    let fx = Fx::new();
    let (_hub, first) = fx.hub();
    let (file, root) = first.split_once('#').unwrap();
    let (at, body) = serve(text(Path::new(file)));
    let moved = format!("http://{at}/street#{root}");
    let state = fx.arg("a");
    let up = |mesh: &str| {
        let args = ["up", "--mesh", mesh, "--state-dir", &state];
        let node = fx.node(&[&args[..], &LOCAL].concat());
        assert_eq!(node.ready["psk_source"], "open_mesh");
        fx.json(&["down", "--state-dir", &state]);
        node.stopped();
    };
    up(&first);
    up(&moved);
    *body.lock().unwrap() = "<html>Bad gateway</html>".to_string();
    up(&moved);
}

/// One directory with a broken descriptor is that mesh's trouble only.
#[cfg(unix)]
#[test]
fn a_broken_descriptor_does_not_stop_other_meshes() {
    let fx = Fx::new();
    let root = fx.root("root.toml");
    for name in ["street", "office"] {
        fx.join_alone(&[&fx.descriptor(&root, name, "1d")]);
    }
    let broken = Path::new(&home_dir(&fx, "office")).join("descriptor");
    assert!(broken.exists());
    std::fs::write(broken, "nonsense").unwrap();
    for mesh in [&["--mesh", "street"][..], &["--mesh", "home", "--private"]] {
        drop(fx.node(&[&["up"], mesh, &LOCAL].concat()));
    }
    let why = fx.refused(&["up", "--mesh", "office"]);
    assert!(why.contains("no mesh called `office`"), "{why}");
    assert!(why.contains("unusable mesh descriptor"), "{why}");
}
