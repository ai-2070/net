// SPDX-License-Identifier: MIT OR Apache-2.0
//! A daemon that belongs to an organization accepts its members only, so a
//! command that attaches to one shows a certificate with `--membership`.

use std::path::Path;

use assert_cmd::Command;
use net_sdk::identity::Identity;
use net_sdk::org::types::{NodeAuthority, OrgKeypair, OrgMembershipCert};
use net_sdk::MeshBuilder;

const PSK: [u8; 32] = [0x5A; 32];

fn write_secret(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attaching_to_an_organizations_node_takes_a_membership() {
    let dir = tempfile::tempdir().unwrap();
    let org = OrgKeypair::generate();
    let certify = |identity: &Identity| {
        let entity = identity.entity_id().clone();
        OrgMembershipCert::try_issue(&org, entity, 1, 3_600).unwrap()
    };

    let owner = Identity::generate();
    let authority = dir.path().join("authority");
    NodeAuthority::adopt(&authority, certify(&owner), owner.entity_id(), 0, None).unwrap();
    let daemon = MeshBuilder::new("127.0.0.1:0", &PSK).unwrap();
    let daemon = daemon.identity(owner).build().await.unwrap();
    daemon.install_org_authority(&authority).unwrap();
    daemon.start().unwrap();

    let seed = [7u8; 32];
    let operator = Identity::from_bytes(&seed).unwrap();
    let identity = dir.path().join("operator.toml");
    write_secret(&identity, &format!("seed_hex = '{}'\n", hex::encode(seed)));
    let write_cert = |name: &str, cert: &OrgMembershipCert| {
        let path = dir.path().join(name);
        let file = serde_json::json!({ "version": 1, "cert": cert });
        std::fs::write(&path, file.to_string()).unwrap();
        path.to_str().unwrap().to_string()
    };
    let own = write_cert("own.json", &certify(&operator));
    let foreign = write_cert("foreign.json", &certify(&Identity::generate()));

    let (address, id) = (daemon.local_addr().to_string(), daemon.node_id());
    let key = hex::encode(daemon.public_key());
    let attach = |extra: Vec<String>| {
        let (address, key, identity) = (address.clone(), key.clone(), identity.clone());
        tokio::task::spawn_blocking(move || {
            let output = Command::cargo_bin("net-mesh")
                .unwrap()
                .args(["typegen", "snapshot", "--tool", "none", "--identity"])
                .arg(identity)
                .args(["--node-addr", &address, "--node-pubkey", &key])
                .args(["--node-id", &id.to_string()])
                .args(["--psk-hex", &hex::encode(PSK)])
                .args(["--out", "/dev/null", "--timeout", "3s"])
                .args(extra)
                .output()
                .unwrap();
            String::from_utf8_lossy(&output.stderr).into_owned()
        })
    };
    let with = |path: &String| vec!["--membership".to_string(), path.clone()];

    let refused = attach(vec![]).await.unwrap();
    assert!(
        refused.contains("no organization membership was shown"),
        "{refused}"
    );
    let not_ours = attach(with(&foreign)).await.unwrap();
    assert!(not_ours.contains("names another identity"), "{not_ours}");
    // There is no such tool, but the daemon let it in to look.
    let accepted = attach(with(&own)).await.unwrap();
    assert!(!accepted.contains("session refused"), "{accepted}");
    assert!(
        daemon.node().peer_membership(operator.node_id()).is_some(),
        "{accepted}"
    );
}
