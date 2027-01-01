// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which identities a forward hosts, what runs out, and the operator's commands.

mod common;

use std::process::Command;
use std::time::Duration;

use common::*;
use net_sdk::org::DispatcherScope;
use net_serverless::contract::{self, CONTRACT};
use net_serverless::forward::{now_ms, Forward};
use net_serverless::server::{self, MAX_READING};
use net_serverless::state::State;
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt as _;

#[tokio::test(flavor = "multi_thread")]
async fn only_what_the_roster_lists_is_hosted_and_the_rest_says_why() {
    let org = Org::new();
    let mut setup = Setup::new(&org);
    setup.add(&org, "good");
    setup.add(&org, "unlisted");
    setup.identities.pop();
    setup.add(&org, "generation");
    setup.identities.last_mut().unwrap().generation = 2;
    let scope = setup.scope(&org);
    setup.add_with(&org, "long", Some(scope), 1, 31 * DAY);
    setup.add(&org, "renamed");
    setup.identities.last_mut().unwrap().label = "other".into();
    setup.sign(&org, 5);

    let forward = setup.open().await;
    let status = forward.status(now_ms());
    let hosted: Vec<_> = status.deployments.iter().map(|d| &d.label[..]).collect();
    assert_eq!(hosted, ["good"]);
    for (label, why) in [
        ("unlisted", "not on the roster"),
        ("generation", "generation 1"),
        ("long", "valid for"),
        ("renamed", "'other'"),
    ] {
        assert!(status.refused[label].contains(why), "{:?}", status.refused);
    }
    assert_eq!(forward.health(now_ms())["not_hosted"], 4);

    // One forward for one directory.
    let second = Forward::open(setup.dir.path()).await.err().unwrap();
    assert!(second.contains("another forward"), "{second}");
    drop(forward);

    // An older roster, somebody else's, and too many.
    let refused = |setup: &Setup| {
        let dir = setup.dir.path().to_path_buf();
        async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            Forward::open(dir).await.err().unwrap()
        }
    };
    setup.sign(&org, 4);
    let why = refused(&setup).await;
    assert!(why.contains("has seen 5"), "{why}");
    setup.sign(&Org::new(), 6);
    let why = refused(&setup).await;
    assert!(why.contains("another organization"), "{why}");
    setup.config.max_deployments = 4;
    setup.sign(&org, 6);
    let why = refused(&setup).await;
    assert!(why.contains("`max_deployments` is 4"), "{why}");
}

#[tokio::test(flavor = "multi_thread")]
async fn warnings_come_at_two_thirds_of_whatever_the_lifetime_is() {
    for (max, secs) in [(30, 30 * DAY), (90, 90 * DAY)] {
        let org = Org::new();
        let mut setup = Setup::new(&org);
        setup.max_cert = max * DAY;
        let mut scope = setup.scope(&org);
        scope.expires_at = now_ms() + 2 * max * DAY * 1000;
        setup.add_with(&org, "orders", Some(scope), 1, secs);
        std::fs::remove_file(
            setup
                .state
                .identity_dir("orders", false)
                .join("dispatcher-any.json"),
        )
        .unwrap();
        setup.sign(&org, 1);
        let forward = setup.open().await;
        let at = |days: u64| now_ms() + days * DAY * 1000;
        assert_eq!(forward.warnings(at(max * 2 / 3 - 1)), []);
        let late = forward.warnings(at(max * 2 / 3) + 60_000);
        assert_eq!(late.len(), 1, "{late:?}");
        assert_eq!(late[0].what, "certificate");
        assert!(late[0].renew_with.contains("net-mesh org issue-cert"));
        // What the function may do ends, too, and with it everything that it offers.
        let later = forward.warnings(at(max * 4 / 3) + 60_000);
        let what: Vec<_> = later.iter().map(|w| &w.what[..]).collect();
        assert_eq!(what, ["certificate", "scope"]);
        let ends = forward.status(now_ms()).deployments[0].scope_expires_at;
        assert_eq!(Some(later[1].expires_at / 1000), ends.map(|e| e / 1000));
        // A function is told these. Where we keep our files is not for it.
        let here = setup.dir.path().to_str().unwrap();
        assert!(!later.iter().any(|w| w.renew_with.contains(here)));
        // First in the status, as it is printed.
        let status = serde_json::to_string(&forward.status(at(max))).unwrap();
        assert!(
            status.starts_with(r#"{"warnings":[{"deployment":"orders""#),
            "{status}"
        );
        assert_eq!(forward.health(at(max))["status"], "warning");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deployment_hears_of_it_when_it_renews_its_lease() {
    let org = Org::new();
    let mut setup = Setup::new(&org);
    let dir = setup.add(&org, "orders");
    let entity = setup.identities[0].entity.clone();
    setup.grant_dispatcher(&org, &dir, &entity, "short", DispatcherScope::Any, 30);
    let signed = now_ms();
    let f = setup.run(&org, 1).await;
    let (_, reply) = f.put("orders", "fn.a", 0).await;
    assert_eq!(reply["warnings"], json!([]), "{reply}");
    let wait = (signed + 21_000).saturating_sub(now_ms());
    tokio::time::sleep(Duration::from_millis(wait)).await;
    let (_, reply) = f.renew("orders", "fn.a", 1).await;
    let what = reply["warnings"][0]["what"].as_str().unwrap_or("");
    assert!(what.contains("dispatcher-short.json"), "{reply}");
}

/// A partner that is late with one grant does not stop what has nothing to do with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_grant_that_is_no_good_is_left_out_and_everything_else_goes_on() {
    let (org, partner) = (Org::new(), Org::new());
    let mut setup = Setup::new(&org);
    let dir = setup.add(&org, "orders");
    let entity = setup.identities[0].entity.clone();
    let grants = [
        ("held-good", partner.grant(&org, "fn.a")),
        ("held-over", partner.grant_for(&org, "fn.b", 1)),
        ("given-over", org.grant_for(&partner, "fn.c", 1)),
        ("keyless", partner.grant(&org, "fn.d")),
        // With a name that starts as all do.
        ("grant-x", org.grant(&partner, "fn.e")),
    ];
    for (name, (grant, secret)) in &grants {
        write_grant(&dir.join(format!("grant-{name}.json")), grant);
        if *name != "keyless" {
            write_owned(&dir.join(format!("audience-{name}.key")), secret);
        }
    }
    write_owned(&dir.join("grant-torn.json"), b"{");
    setup.grant_dispatcher(&org, &dir, &entity, "over", DispatcherScope::Any, 1);
    tokio::time::sleep(Duration::from_secs(3)).await;

    let f = setup.run(&org, 1).await;
    let status = f.forward.status(now_ms());
    assert!(status.refused.is_empty(), "{:?}", status.refused);
    let mut files: Vec<_> = status.unusable.iter().map(|u| &u.file[..]).collect();
    files.sort_unstable();
    assert_eq!(
        files,
        [
            "grant-given-over.json",
            "grant-held-over.json",
            "grant-keyless.json",
            "grant-torn.json",
        ],
        "{:?}",
        status.unusable
    );
    assert_eq!(f.forward.health(now_ms())["unusable"], 4);
    // It offers, and it calls with the dispatcher grant that is not over.
    assert_eq!(f.put("orders", "fn.a", 0).await.0, 200);
    assert_eq!(
        f.invoke("orders", &org, "fn.nobody").await,
        "refused no_provider"
    );
}

fn cli(setup: &Setup, args: &[&str]) -> Result<Value, String> {
    let out = Command::new(env!("CARGO_BIN_EXE_net-forward"))
        .arg("--state")
        .arg(setup.dir.path())
        .args(args)
        .output()
        .unwrap();
    if out.status.success() {
        Ok(serde_json::from_slice(&out.stdout).unwrap())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).into_owned())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_operator_sets_up_and_runs_it_from_the_command_line() {
    let org = Org::new();
    // A directory from nothing.
    let mut setup = Setup::new(&org);
    let psk = setup.dir.path().join("mesh.psk");
    let made = tempfile::tempdir().unwrap();
    let fresh = Setup {
        dir: made,
        ..Setup::new(&org)
    };
    let init = [
        "init",
        "--organization",
        &org.hex(),
        "--psk-file",
        psk.to_str().unwrap(),
    ];
    // One that fails halfway can be tried again.
    let state = State::at(fresh.dir.path());
    let config = state.path("forward.json");
    std::fs::create_dir(&config).unwrap();
    assert!(cli(&fresh, &init).unwrap_err().contains("forward.json"));
    std::fs::remove_dir(&config).unwrap();
    let reply = cli(&fresh, &init).unwrap();
    assert_eq!(reply["forward"].as_str().unwrap().len(), 64);
    assert!(cli(&fresh, &init).unwrap_err().contains("already there"));
    let scope = fresh.dir.path().join("scope.json");
    std::fs::write(&scope, serde_json::to_vec(&fresh.scope(&org)).unwrap()).unwrap();
    let add = ["add", "orders", "--scope", scope.to_str().unwrap()];
    let file = state.identity_dir("orders", false);
    let file = file.join("deployment.json");
    std::fs::create_dir_all(&file).unwrap();
    assert!(cli(&fresh, &add).unwrap_err().contains("deployment.json"));
    std::fs::remove_dir(&file).unwrap();
    let reply = cli(&fresh, &add).unwrap();
    assert_eq!(reply["workload_key"].as_str().unwrap().len(), 64);
    assert!(cli(&fresh, &add).unwrap_err().contains("already there"));
    assert!(cli(&fresh, &["status"])
        .unwrap_err()
        .contains("operator.json"));
    assert!(cli(&fresh, &["run"]).unwrap_err().contains("roster.json"));

    // One that runs.
    setup.add(&org, "orders");
    setup.add_shared(&org);
    let f = setup.run(&org, 1).await;
    let status = cli(&setup, &["status"]).unwrap();
    assert_eq!(
        status["deployments"].as_array().unwrap().len(),
        2,
        "{status}"
    );

    let mut scope = setup.scope(&org);
    scope.hosts.clear();
    scope
        .verbs
        .retain(|v| *v != net_serverless::scope::Verb::Offer);
    let path = setup.dir.path().join("scope.json");
    std::fs::write(&path, serde_json::to_vec(&scope).unwrap()).unwrap();
    let issued = cli(&setup, &["issue-token", "--scope", path.to_str().unwrap()]).unwrap();
    let (token, id) = (
        issued["token"].as_str().unwrap(),
        issued["id"].as_str().unwrap(),
    );
    let stored = std::fs::read_to_string(setup.state.path("tokens.json")).unwrap();
    assert!(stored.contains(id) && !stored.contains(token));

    scope.max_active = 1;
    let ask = json!({ "contract": CONTRACT, "scope": scope });
    let (_, reply) = f.bearer(token, "/v1/tokens/delegate", ask.clone()).await;
    let child = reply["token"].as_str().expect("a token").to_string();
    let put = f.bearer(
        token,
        "/v1/registrations/put",
        json!({
            "contract": CONTRACT, "capability": "fn.a", "access": "same_org",
            "endpoint": format!("https://{HOST}/"), "replaces_generation": 0,
        }),
    );
    assert_eq!(put.await.1["code"], "scope");

    // Revoking the parent ends the child, and both stay so.
    cli(&setup, &["revoke-token", id]).unwrap();
    for token in [token, &child] {
        let (_, reply) = f.bearer(token, "/v1/tokens/delegate", ask.clone()).await;
        assert_eq!(reply["code"], "unauthenticated");
    }
    f.stop().await;
    let f = setup.start().await;
    let (_, reply) = f.bearer(&child, "/v1/tokens/delegate", ask).await;
    assert_eq!(reply["code"], "unauthenticated");

    // The log names a deployment's key like a token. It is not revoked like one.
    let key = f.workloads["orders"].verifying_key().to_bytes();
    let id = net_serverless::ledger::workload_id(&key).to_string();
    let why = cli(&setup, &["revoke-token", &id]).unwrap_err();
    assert!(why.contains("disable orders"), "{why}");
    assert_eq!(f.put("orders", "fn.a", 0).await.0, 200);

    // What cannot be written down is said to be, and holds until the next start. What
    // it offers ends all the same.
    let file = setup
        .state
        .identity_dir("orders", false)
        .join("deployment.json");
    let good = std::fs::read(&file).unwrap();
    std::fs::write(&file, "{").unwrap();
    let why = cli(&setup, &["disable", "orders"]).unwrap_err();
    assert!(why.contains("not on disk"), "{why}");
    assert!(f.forward.status(now_ms()).registrations[0].live.is_none());
    std::fs::write(&file, good).unwrap();
    cli(&setup, &["disable", "orders"]).unwrap();
    assert_eq!(
        f.put("orders", "fn.a", 0).await.1["code"],
        "unauthenticated"
    );

    // Without the secret nobody is the operator.
    let file = setup.state.path("operator.json");
    let mut operator: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    operator["secret"] = "00".repeat(32).into();
    std::fs::write(&file, operator.to_string()).unwrap();
    assert!(cli(&setup, &["status"])
        .unwrap_err()
        .contains("unauthenticated"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_is_bounded_and_health_names_nobody() {
    let org = Org::new();
    let mut setup = Setup::new(&org);
    setup.config.max_payload_bytes = 1024;
    setup.add(&org, "orders");
    setup.add(&org, "other");
    setup.sign(&org, 1);
    let f = setup.start().await;
    let addr = f.server.addr;

    let (status, _, body) = http(
        addr,
        "GET /v1/health HTTP/1.1\r\nhost: f\r\nconnection: close\r\n",
        b"",
    )
    .await;
    let text = String::from_utf8(body).unwrap();
    assert_eq!(status, 200);
    assert!(
        text.contains(r#""status":"ok""#) && !text.contains("orders"),
        "{text}"
    );

    let post = |path: &str, extra: &str, length: usize| {
        format!(
            "POST {path} HTTP/1.1\r\nhost: f\r\nconnection: close\r\ncontent-length: {length}\r\n{extra}"
        )
    };
    let json_type = "content-type: application/json\r\n";
    let nonce = format!("{json_type}x-net-nonce: {}\r\n", "ab".repeat(16));
    let forward = format!("x-net-forward: {}\r\n", hex::encode(f.public));
    let long = "x".repeat(20 * 1024);
    let orders = format!("{nonce}{forward}x-net-deployment: orders\r\n");
    let nobody = format!("{nonce}{forward}x-net-deployment: nobody\r\n");
    let guessed = format!(
        "{nonce}{forward}authorization: Bearer nsb1.{}.{}\r\n",
        "A".repeat(43),
        "A".repeat(43)
    );
    let cases = [
        (post("/v1/invoke", "", 2), vec![b'{'; 2], "malformed"),
        (
            post("/v1/invoke?a=b", json_type, 2),
            vec![b'{'; 2],
            "malformed",
        ),
        (
            post("/v1/invoke", &orders, 60_000),
            vec![b'{'; 60_000],
            "too_large",
        ),
        // These are answered without their bodies, which never come.
        (
            post("/v1/invoke", &nobody, 1_000),
            vec![],
            "unauthenticated",
        ),
        (post("/v1/invoke", &guessed, 1_000), vec![], "wrong_forward"),
        (
            post("/v1/invoke", &format!("{json_type}x-a: {long}\r\n"), 2),
            vec![b'{'; 2],
            "too_large",
        ),
        (
            post("/v1/invoke", &nonce, 2),
            vec![b'{'; 2],
            "wrong_forward",
        ),
        (
            post("/v1/invoke", &format!("{nonce}{nonce}"), 2),
            vec![b'{'; 2],
            "malformed",
        ),
        (
            post("/v1/invoke", &format!("{nonce}{forward}"), 2),
            vec![b'{'; 2],
            "unauthenticated",
        ),
    ];
    // A refusal is the forward's, and says so, also if another header is what is wrong.
    let twice = format!("{nonce}x-net-timestamp: 1\r\nx-net-timestamp: 1\r\n");
    let (status, signature, reply) = http(addr, &post("/v1/invoke", &twice, 2), b"{{").await;
    let bound: [u8; 16] = [0xab; 16];
    let signed = contract::reply_transcript(&f.public, &bound, status, &reply);
    assert!(contract::verify(&f.public, &signed, &signature));
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["code"], "malformed");

    for (head, body, code) in cases {
        let (_, _, reply) = http(addr, &head, &body).await;
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(reply["code"], code, "{}", &head[..head.len().min(200)]);
    }

    // Somebody who names a deployment and never sends the bodies is in its way, and in
    // nobody else's.
    let mut slow = vec![];
    for _ in 0..MAX_READING {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let head = post("/v1/invoke", &orders, 1_000);
        stream
            .write_all(format!("{head}\r\n{{").as_bytes())
            .await
            .unwrap();
        slow.push(stream);
    }
    until("they are all being read", || async {
        (f.query_code("orders", &org).await == "busy").then_some(())
    })
    .await;
    assert_ne!(f.query_code("other", &org).await, "busy");
    drop(slow);
    until("they are gone", || async {
        (f.query_code("orders", &org).await != "busy").then_some(())
    })
    .await;

    // An operator who never says anything does not keep it from stopping.
    let file: Value = State::read_json(&f.forward.state().path("operator.json")).unwrap();
    let addr = file["addr"].as_str().unwrap();
    let _silent = tokio::net::TcpStream::connect(addr).await.unwrap();
    // Connections are taken in their order, so once a later one has its answer, the
    // silent one is being read.
    server::ask(f.forward.state(), server::Ask::Status)
        .await
        .unwrap();
    let stopping = tokio::time::Instant::now();
    f.stop().await;
    assert!(stopping.elapsed() < Duration::from_secs(10));
}
