// SPDX-License-Identifier: MIT OR Apache-2.0
//! The kill bundle that was written with the roster ends every identity of the
//! forward: as a caller and as a provider, over the sessions that stand, and for
//! somebody who starts them again elsewhere from a copy of the state directory.

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use common::*;
use net_sdk::mesh_rpc::ServeHandle;
use net_sdk::org::roster::ForwardRoster;
use net_sdk::org::{OrgAccess, RevocationMaterial, RevocationMaterialKind};
use net_serverless::host::Hosted;
use net_serverless::state::{Deployment, State};

const MINUTE: Duration = Duration::from_secs(60);

async fn start_all(setup: &Setup, dir: &Path) -> BTreeMap<String, Hosted> {
    let roster: ForwardRoster = State::read_json(&dir.join("roster.json")).unwrap();
    let state = State::at(dir);
    let mut all = BTreeMap::new();
    for identity in &setup.identities {
        let shared = identity.label == "shared";
        let dir = state.identity_dir(&identity.label, shared);
        let deployment: Deployment = State::read_json(&dir.join("deployment.json")).unwrap();
        let label = &identity.label;
        let hosted = Hosted::start(label, &dir, &deployment, &roster, &PSK, &setup.config)
            .await
            .unwrap();
        all.insert(label.clone(), hosted);
    }
    all
}

/// Serve `fn.<label>` at each.
async fn serve_all(hosted: &BTreeMap<String, Hosted>) -> Vec<ServeHandle> {
    let mut serving = Vec::new();
    for (label, host) in hosted {
        let echo = |_, body| async move { Ok(body) };
        let service = format!("fn.{label}");
        let served = host
            .mesh
            .serve_org_bytes(&service, OrgAccess::SameOrg, echo);
        serving.push(served.unwrap());
        host.announce().await;
    }
    serving
}

fn copy(from: &Path, to: &Path) {
    State::create_dir(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_ends_every_identity_wherever_it_runs() {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let _serving = native
        .mesh
        .serve_org_bytes("native.echo", OrgAccess::SameOrg, |_, body| async move {
            Ok(body)
        })
        .unwrap();
    native
        .mesh
        .announce_capabilities(net_sdk::CapabilitySet::new())
        .await
        .unwrap();

    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.add(&org, "one");
    setup.add(&org, "two");
    setup.add_shared(&org);
    let kill = setup.sign(&org, 1);
    let stolen = tempfile::tempdir().unwrap();
    copy(setup.dir.path(), stolen.path());

    let hosted = start_all(&setup, setup.dir.path()).await;
    let serving = serve_all(&hosted).await;
    // All of them call and are called, so what follows is the kill's doing.
    for (label, host) in &hosted {
        until_outcome(&host.clients[0].1, "native.echo", "ok").await;
        until_outcome(&client, &format!("fn.{label}"), "ok").await;
    }

    native
        .mesh
        .apply_org_revocation_material(&RevocationMaterial {
            kind: RevocationMaterialKind::Floors,
            bytes: kill.to_bytes(),
        })
        .unwrap();
    for (label, host) in &hosted {
        let calls = outcome(&host.clients[0].1, "native.echo").await;
        assert!(calls.starts_with("error"), "{label}: {calls}");
        let called = outcome(&client, &format!("fn.{label}")).await;
        assert!(called.starts_with("error"), "{label}: {called}");
    }

    drop(serving);
    for (_, host) in hosted {
        host.mesh.shutdown().await.unwrap();
    }
    let again = start_all(&setup, stolen.path()).await;
    let _serving = serve_all(&again).await;
    // A node that has not heard of the kill. It is taken in by the copies, so they do
    // run, offer and call, and what the others see below is not merely silence.
    let unaware = Native::start(&org, &[]).await;
    let _unaware_serving = unaware
        .mesh
        .serve_org_bytes("unaware.echo", OrgAccess::SameOrg, |_, body| async move {
            Ok(body)
        })
        .unwrap();
    for host in again.values() {
        let addr = host.mesh.local_addr().to_string();
        unaware
            .mesh
            .keep_attached_via(host.mesh.node_id(), &addr, host.mesh.public_key())
            .unwrap();
    }
    unaware
        .mesh
        .announce_capabilities(net_sdk::CapabilitySet::new())
        .await
        .unwrap();
    for (label, host) in &again {
        until_outcome(&unaware.client(&org), &format!("fn.{label}"), "ok").await;
        until_outcome(&host.clients[0].1, "unaware.echo", "ok").await;
    }
    // The node that applied it has been dialed all that time, and then some.
    tokio::time::sleep(Duration::from_secs(5)).await;
    for (label, host) in &again {
        let heard = host.mesh.peer_heard_within(native.mesh.node_id(), MINUTE);
        assert!(
            !heard,
            "{label} has a session with the node that revoked it"
        );
        let calls = outcome(&host.clients[0].1, "native.echo").await;
        assert!(calls.starts_with("error"), "{label}: {calls}");
        let called = outcome(&client, &format!("fn.{label}")).await;
        assert!(called.starts_with("error"), "{label}: {called}");
    }
    // The node that applied it still works for everybody else.
    let other = Native::start(&org, &[]).await;
    let node = native.mesh.node_id();
    other
        .mesh
        .keep_attached_via(
            node,
            &native.mesh.local_addr().to_string(),
            native.mesh.public_key(),
        )
        .unwrap();
    until_outcome(&other.client(&org), "native.echo", "ok").await;
}
