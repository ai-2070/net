// SPDX-License-Identifier: MIT OR Apache-2.0
//! Registrations over HTTP, and what a native node of the mesh sees of them.

mod common;

use common::*;
use net_serverless::contract::Access;
use net_serverless::forward::now_ms;
use net_serverless::registry::{Live, Registration};
use net_serverless::scope::{CapabilityDoc, Verb};
use net_serverless::state::State;
use serde_json::json;

/// The call reached the forward, and the forward could not reach the function:
/// nothing listens at its endpoint.
const REACHED: &str = "status 0xf501";

#[tokio::test(flavor = "multi_thread")]
async fn a_registration_is_callable_until_it_is_withdrawn() {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.add(&org, "orders");
    let f = setup.run(&org, 1).await;

    let (status, reply) = f.put("orders", "fn.read", 0).await;
    assert_eq!((status, &reply["generation"]), (200, &json!(1)), "{reply}");
    assert_eq!(reply["warnings"], json!([]));
    until_outcome(&client, "fn.read", REACHED).await;

    // A second first registration, and one that replaces.
    let (status, reply) = f.put("orders", "fn.read", 0).await;
    assert_eq!(status, 409, "{reply}");
    assert_eq!(reply["code"], "stale_generation");
    assert_eq!(reply["current_generation"], 1);
    assert_eq!(f.put("orders", "fn.read", 1).await.1["generation"], 2);
    until_outcome(&client, "fn.read", REACHED).await;
    assert_eq!(
        f.renew("orders", "fn.read", 1).await.1["current_generation"],
        2
    );
    assert_eq!(f.renew("orders", "fn.read", 2).await.0, 200);

    // Nothing that the scope or the operator does not allow.
    for (capability, host, code) in [
        ("other.read", HOST, "scope"),
        ("fn.b", "elsewhere.example", "host_not_allowed"),
        ("fn.b", "127.0.0.1", "host_not_allowed"),
        ("FN.b", HOST, "malformed"),
        // What the deployment's node serves by itself.
        ("net-serverless.deployment", HOST, "malformed"),
    ] {
        let (_, reply) = f.put_with("orders", capability, 0, "same_org", host).await;
        assert_eq!(reply["code"], code, "{capability} {host}");
    }

    // A number that JavaScript does not read as what it is.
    for (_, reply) in [
        f.put("orders", "fn.read", 1 << 53).await,
        f.renew("orders", "fn.read", 1 << 53).await,
        f.withdraw("orders", "fn.read", 1 << 53).await,
    ] {
        assert_eq!(reply["code"], "malformed", "{reply}");
    }

    // One that cannot be written down does not happen, and what stood still does.
    let file = setup.state.path("registrations.json");
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();
    for reply in [
        f.put("orders", "fn.read", 2).await,
        f.withdraw("orders", "fn.read", 2).await,
    ] {
        assert_eq!(reply.1["code"], "busy", "{}", reply.1);
    }
    std::fs::remove_dir(&file).unwrap();
    assert_eq!(outcome(&client, "fn.read").await, REACHED);

    assert_eq!(f.withdraw("orders", "fn.read", 2).await.0, 200);
    until_outcome(&client, "fn.read", "error").await;
    assert_eq!(
        f.renew("orders", "fn.read", 2).await.1["code"],
        "stale_generation"
    );
    assert_eq!(
        f.withdraw("orders", "fn.none", 1).await.1["code"],
        "not_found"
    );

    // Back, under a new generation.
    assert_eq!(f.put("orders", "fn.read", 2).await.1["generation"], 3);
    until_outcome(&client, "fn.read", REACHED).await;

    // Whoever asks and does not wait for the answer gets all of it done.
    let body = json!({ "contract": 1, "capability": "fn.read", "generation": 3 });
    f.signed_and_gone("orders", "/v1/registrations/withdraw", body)
        .await;
    until("nobody finds it", || async {
        let got = outcome(&client, "fn.read").await;
        got.contains("no authorized provider").then_some(())
    })
    .await;
    let (_, reply) = f.withdraw("orders", "fn.read", 3).await;
    assert_eq!(reply["code"], "stale_generation", "{reply}");
}

/// What stands on disk and cannot be offered is not passed over in silence.
#[tokio::test(flavor = "multi_thread")]
async fn a_registration_that_cannot_be_served_is_in_the_status() {
    let org = Org::new();
    let mut setup = Setup::new(&org);
    let mut scope = setup.scope(&org);
    scope.targets.push(scope.targets[0].clone());
    scope.targets[1].capability = CapabilityDoc::Prefix("net-".into());
    setup.add_with(&org, "orders", Some(scope), 1, DAY);
    setup.sign(&org, 1);
    let entry = |capability: &str| Registration {
        deployment: "orders".into(),
        capability: capability.into(),
        generation: 1,
        live: Some(Live {
            endpoint: format!("https://{HOST}/"),
            access: Access::SameOrg,
            lease_until: now_ms() + 600_000,
        }),
    };
    // The deployment's node serves the second one itself.
    let list = [entry("fn.read"), entry("net-serverless.deployment")];
    State::write_json(&setup.state.path("registrations.json"), &list).unwrap();
    let forward = setup.open().await;
    let status = forward.status(now_ms());
    assert_eq!(status.not_served, ["orders net-serverless.deployment"]);
    let health = forward.health(now_ms());
    assert_eq!(
        (&health["status"], &health["not_served"]),
        (&json!("warning"), &json!(1))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_keeps_what_stands_and_ends_what_ran_out() {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.add(&org, "orders");
    let f = setup.run(&org, 1).await;
    assert_eq!(f.put("orders", "fn.keeps", 0).await.0, 200);
    assert_eq!(f.put("orders", "fn.ends", 0).await.0, 200);
    until_outcome(&client, "fn.ends", REACHED).await;
    f.stop().await;

    let path = setup.state.path("registrations.json");
    let mut list: Vec<Registration> = State::read_json(&path).unwrap();
    for r in &mut list {
        if r.capability == "fn.ends" {
            r.live.as_mut().unwrap().lease_until = now_ms();
        }
    }
    State::write_json(&path, &list).unwrap();

    let f = setup.start().await;
    // Nobody registered anything again.
    until_outcome(&client, "fn.keeps", REACHED).await;
    let gone = outcome(&client, "fn.ends").await;
    assert!(gone.contains("no authorized provider"), "{gone}");
    let (_, reply) = f.renew("orders", "fn.ends", 1).await;
    assert_eq!(reply["code"], "stale_generation");
    assert_eq!(reply["current_generation"], 1);
    assert_eq!(f.renew("orders", "fn.keeps", 1).await.0, 200);
}

/// A start without it, for a reason that has nothing to do with what it registered,
/// and with others that change the same files meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_deployment_that_was_not_hosted_once_has_its_registrations_and_tokens_back() {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.add(&org, "orders");
    setup.add(&org, "other");
    setup.add_shared(&org);
    let f = setup.run(&org, 1).await;
    assert_eq!(f.put("orders", "fn.read", 0).await.0, 200);
    let mut scope = setup.scope(&org);
    scope.verbs = vec![Verb::Call, Verb::Query];
    scope.hosts.clear();
    scope.expires_at -= 600_000;
    let ask = json!({ "contract": 1, "scope": scope });
    let (_, reply) = f.signed("orders", "/v1/tokens/delegate", ask.clone()).await;
    let token = reply["token"].as_str().expect("a token").to_string();
    let query = json!({ "contract": 1, "organization": org.hex(), "capability": "fn.read" });
    assert_eq!(f.bearer(&token, "/v1/query", query.clone()).await.0, 200);
    f.stop().await;

    let key = setup
        .state
        .identity_dir("orders", false)
        .join("identity.key");
    let away = key.with_extension("away");
    std::fs::rename(&key, &away).unwrap();
    let f = setup.start().await;
    assert!(f.forward.status(now_ms()).refused.contains_key("orders"));
    assert_eq!(f.put("other", "fn.other", 0).await.0, 200);
    let (status, reply) = f.signed("other", "/v1/tokens/delegate", ask).await;
    assert_eq!(status, 200, "{reply}");
    f.forward.sweep(now_ms()).await;
    let (_, reply) = f.bearer(&token, "/v1/query", query.clone()).await;
    assert_eq!(reply["code"], "unauthenticated");
    let none = outcome(&client, "fn.read").await;
    assert!(none.starts_with("error"), "{none}");
    f.stop().await;

    std::fs::rename(&away, &key).unwrap();
    let f = setup.start().await;
    assert_eq!(f.renew("orders", "fn.read", 1).await.0, 200);
    until_outcome(&client, "fn.read", REACHED).await;
    assert_eq!(f.bearer(&token, "/v1/query", query).await.0, 200);
    f.stop().await;

    // Taken away for good.
    std::fs::remove_dir_all(setup.state.identity_dir("orders", false)).unwrap();
    let f = setup.start().await;
    let status = f.forward.status(now_ms());
    let of = |label: &str| status.registrations.iter().find(|r| r.deployment == label);
    assert!(of("orders").unwrap().live.is_none());
    assert!(of("other").unwrap().live.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn two_deployments_offer_the_same_and_one_can_be_disabled() {
    let org = Org::new();
    let mut setup = Setup::new(&org);
    setup.add(&org, "one");
    setup.add(&org, "two");
    let f = setup.run(&org, 1).await;
    assert_eq!(f.put("one", "fn.same", 0).await.0, 200);
    assert_eq!(f.put("two", "fn.same", 0).await.0, 200);

    // A node that comes late finds both, and so finds the one that is left.
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let status = f.forward.status(now_ms());
    for d in &status.deployments {
        let entity = net_serverless::contract::key(&d.entity).unwrap();
        let noise = net_serverless::contract::key(&d.noise_key).unwrap();
        let node = net_sdk::identity::EntityId::from_bytes(entity).node_id();
        native
            .mesh
            .keep_attached_via(node, &d.addr, &noise)
            .unwrap();
    }
    until("both are found", || async {
        (client.prepare("fn.same").await.ok()? == 2).then_some(())
    })
    .await;

    f.forward.disable("one").await.unwrap();
    until("one is left", || async {
        (client.prepare("fn.same").await.ok()? == 1).then_some(())
    })
    .await;
    until_outcome(&client, "fn.same", REACHED).await;
    // Its key is good for nothing now, also after a restart.
    assert_eq!(
        f.put("one", "fn.same", 1).await.1["code"],
        "unauthenticated"
    );
    assert_eq!(f.renew("two", "fn.same", 1).await.0, 200);
    f.stop().await;
    let f = setup.start().await;
    assert_eq!(
        f.put("one", "fn.same", 1).await.1["code"],
        "unauthenticated"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partner_finds_only_what_it_was_granted() {
    let (ours, partner) = (Org::new(), Org::new());
    let native = Native::start(&partner, &[&ours]).await;
    let mut setup = Setup::new(&ours);
    setup.config.peers = vec![native.peer()];
    setup.config.partners = vec![partner.hex()];
    let dir = setup.add(&ours, "orders");
    let (grant, secret) = ours.grant(&partner, "fn.shared");
    write_grant(&dir.join("grant-partner.json"), &grant);
    write_owned(&dir.join("audience-partner.key"), &secret);
    let held = native.dir.path().join("audience.key");
    write_owned(&held, &secret);

    let f = setup.run(&ours, 1).await;
    let access = "same_org_or_granted";
    for capability in ["fn.shared", "fn.secret"] {
        let (status, reply) = f.put_with("orders", capability, 0, access, HOST).await;
        assert_eq!(status, 200, "{reply}");
    }
    let granted = native.client_with(&partner, &[grant], &[held]);
    until_outcome(&granted, "fn.shared", REACHED).await;
    // The session stands and the announcement is there, so this is no race.
    let secret = outcome(&granted, "fn.secret").await;
    assert!(secret.starts_with("error"), "{secret}");
    let bare = outcome(&native.client(&partner), "fn.shared").await;
    assert!(bare.starts_with("error"), "{bare}");
}
