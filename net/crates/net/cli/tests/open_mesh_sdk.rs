//! A program and the CLI know the same open meshes: what one joins, the other
//! finds by name, and each has an identity of its own there.
//!
//! One test in this binary, because it sets where this process keeps its data.
#![cfg(unix)]

use std::path::Path;
use std::process::{Command, Stdio};

use net_sdk::bootstrap_credential::Psk;
use net_sdk::enrollment::descriptor::{DescriptorSpec, HubContact, MeshDescriptor};
use net_sdk::enrollment::invite::EnrollmentEndpoint;
use net_sdk::enrollment::local::OpenJoin;
use net_sdk::identity::Identity;
use net_sdk::{Mesh, MeshBuilder};
use serde_json::Value;

const KEY: [u8; 32] = [0x0A; 32];

fn cli(home: &Path, args: &[&str]) -> Value {
    let out = Command::new(env!("CARGO_BIN_EXE_net-mesh"))
        .env_remove("NET_MESH_CONFIG")
        .env_remove("NET_MESH_PROFILE")
        .args(["--output", "json"])
        .args(args)
        .current_dir(home)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{args:?}: {said}");
    serde_json::from_slice(&out.stdout).unwrap()
}

#[test]
fn a_program_and_the_cli_share_what_they_joined() {
    let home = tempfile::tempdir().unwrap();
    std::env::set_var("HOME", home.path());
    std::env::set_var("XDG_DATA_HOME", home.path().join("data"));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mesh = runtime.block_on(hub());
    let join = |mesh: &str, app: &str| {
        let node = runtime.block_on(Mesh::join_open(OpenJoin::new(mesh, app)));
        let node = node.unwrap();
        let id = node.mesh.node_id();
        runtime.block_on(node.mesh.shutdown()).unwrap();
        id
    };

    // The program joins by descriptor; after that the name is enough for both.
    let program = join(&mesh.1, "greeter");
    let known = cli(home.path(), &["node", "status", "--all"]);
    assert!(known.to_string().contains("street"), "{known}");
    let device = cli(home.path(), &["join", "street"]);
    assert_eq!(device["mesh"], "street");
    assert_eq!(join("street", "greeter"), program, "the same identity");
    assert_ne!(join("street", "other"), program, "one of its own");

    // The CLI opens the program's own state, and finds the same node in it.
    let state = Path::new(device["state_dir"].as_str().unwrap()).join("roles/app-greeter");
    let state = state.to_str().unwrap();
    let opened = cli(home.path(), &["join", "street", "--state-dir", state]);
    let key: Vec<u8> = hex::decode(opened["device"].as_str().unwrap()).unwrap();
    let key = net_sdk::identity::EntityId::from_bytes(key.try_into().unwrap());
    assert_eq!(key.node_id(), program);
    // Also through the node state, which the organization commands read.
    let contact = [
        "mesh",
        "hub-contact",
        "--addr",
        "127.0.0.1:9",
        "--state-dir",
    ];
    let contact = cli(home.path(), &[&contact[..], &[state]].concat());
    let contact = contact["hub"].as_str().unwrap();
    assert!(contact.starts_with(opened["device"].as_str().unwrap()));
}

/// A running hub, and `<descriptor>#<root key>` of its mesh `street`.
async fn hub() -> (Mesh, String) {
    let (root, me) = (Identity::generate(), Identity::generate());
    let hub = MeshBuilder::new("127.0.0.1:0", &KEY).unwrap();
    let hub = hub.identity(me.clone()).build().await.unwrap();
    hub.start().unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let spec = DescriptorSpec {
        name: "street".into(),
        psk: Psk::new(KEY),
        hubs: vec![HubContact {
            entity: me.entity_id().clone(),
            noise_pubkey: *hub.public_key(),
            endpoint: Some(EnrollmentEndpoint::parse(&hub.local_addr().to_string()).unwrap()),
            relay: None,
        }],
        hub_org: None,
        serial: 1,
        not_after: now.as_secs() + 3_600,
    };
    let text = MeshDescriptor::sign(&root, spec).unwrap().encode();
    let root = hex::encode(root.entity_id().as_bytes());
    (hub, format!("{text}#{root}"))
}
