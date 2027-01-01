// SPDX-License-Identifier: MIT OR Apache-2.0
//! Functions that call into the mesh, and everything that has to stop them.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use net_sdk::capabilities::CapabilitySet;
use net_sdk::mesh_rpc::ServeHandle;
use net_sdk::org::{
    CapabilityAuthorityId, DispatcherScope, GrantRights, GrantTargetScope, OrgAccess, OrgCaller,
    OrgCapabilityGrant, OrgDispatcherGrant, OrgGrantRevocationBundle, OrgHandlerError,
    RevocationMaterial, RevocationMaterialKind, RevokedGrant, RevokedGrantKind,
};
use net_serverless::scope::{CapabilityDoc, ScopeDoc, TargetDoc, Verb};
use net_serverless::state::State;
use parking_lot::Mutex;
use serde_json::json;

/// What a native provider saw.
#[derive(Clone, Default)]
struct Calls {
    runs: Arc<AtomicUsize>,
    callers: Arc<Mutex<Vec<OrgCaller>>>,
}

impl Calls {
    fn runs(&self) -> usize {
        self.runs.load(Ordering::SeqCst)
    }

    /// Serve `service` at `native`, answering with `name`.
    async fn serve(
        &self,
        native: &Native,
        service: &str,
        access: OrgAccess,
        name: &'static str,
    ) -> ServeHandle {
        let calls = self.clone();
        let handle = native
            .mesh
            .serve_org_bytes(service, access, move |caller, body| {
                let calls = calls.clone();
                async move {
                    calls.runs.fetch_add(1, Ordering::SeqCst);
                    calls.callers.lock().push(caller);
                    match name {
                        "fails" => Err(OrgHandlerError::Application {
                            code: 0x8123,
                            message: "no".into(),
                        }),
                        "slow" => {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            Ok(body)
                        }
                        name => Ok([name.as_bytes(), b":", &body].concat().into()),
                    }
                }
            })
            .unwrap();
        native
            .mesh
            .announce_capabilities(CapabilitySet::new())
            .await
            .unwrap();
        handle
    }
}

/// Wait until `label` has a provider that it could call.
async fn until_connected(f: &Running, label: &str, org: &Org, capability: &str) {
    until(capability, || async {
        (f.query(label, org, capability).await.2 > 0).then_some(())
    })
    .await;
}

fn scope_on(org: &Org, verbs: &[Verb]) -> ScopeDoc {
    ScopeDoc {
        verbs: verbs.to_vec(),
        targets: vec![TargetDoc {
            organization: org.hex(),
            capability: CapabilityDoc::Prefix("fn.".into()),
        }],
        hosts: vec![],
        expires_at: net_serverless::forward::now_ms() + 600_000,
        calls_per_minute: 1_000,
        max_active: 16,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_function_calls_a_native_provider_of_its_organization() {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let calls = Calls::default();
    let mut served = vec![];
    for (service, name) in [
        ("fn.echo", "native"),
        ("fn.fails", "fails"),
        ("fn.slow", "slow"),
    ] {
        served.push(
            calls
                .serve(&native, service, OrgAccess::SameOrg, name)
                .await,
        );
    }
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.add(&org, "orders");
    setup.add_shared(&org);
    let f = setup.run(&org, 1).await;
    for service in ["fn.echo", "fn.fails", "fn.slow"] {
        until_connected(&f, "orders", &org, service).await;
    }

    assert_eq!(f.invoke("orders", &org, "fn.echo").await, "ok native:hi");
    let caller = calls.callers.lock().pop().unwrap();
    assert_eq!(
        caller.entity, setup.identities[0].entity,
        "its own identity"
    );
    assert_eq!(caller.acting_org, org.id());
    assert_eq!(
        f.invoke("orders", &org, "fn.fails").await,
        "app_error 33059"
    );
    assert_eq!(
        f.invoke("orders", &org, "fn.nobody").await,
        "refused no_provider"
    );
    assert_eq!(f.query("orders", &org, "fn.nobody").await, (0, 0, 0));

    // It runs, and nobody can say so in time. That is not a refusal, and it is not
    // tried again.
    let before = calls.runs();
    let started = tokio::time::Instant::now();
    let late = f
        .signed("orders", "/v1/invoke", invocation(&org, "fn.slow", 700))
        .await;
    assert_eq!(brief(&late), "unknown timeout");
    assert!(started.elapsed() < Duration::from_millis(1_500));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(calls.runs(), before + 1);

    // The same signed bytes again.
    let before = calls.runs();
    let twice = f
        .signed_times(
            2,
            "orders",
            "/v1/invoke",
            invocation(&org, "fn.echo", 5_000),
        )
        .await;
    assert_eq!(brief(&twice[0]), "ok native:hi");
    assert_eq!(brief(&twice[1]), "refused replayed");
    assert_eq!(calls.runs(), before + 1);

    // A token acts as the identity that all tokens share.
    let token = f
        .forward
        .issue(&scope_on(&org, &[Verb::Call]))
        .await
        .unwrap();
    let token = token.0.reveal();
    until("the shared identity is connected", || async {
        let r = f
            .bearer(token, "/v1/invoke", invocation(&org, "fn.echo", 5_000))
            .await;
        (brief(&r) == "ok native:hi").then_some(())
    })
    .await;
    let caller = calls.callers.lock().pop().unwrap();
    assert_eq!(caller.entity, setup.identities[1].entity);
    let before = calls.runs();
    let query = json!({ "contract": 1, "organization": org.hex(), "capability": "fn.echo" });
    for (path, body) in [
        ("/v1/query", query),
        ("/v1/invoke", invocation(&org, "other.echo", 5_000)),
        ("/v1/invoke", invocation(&Org::new(), "fn.echo", 5_000)),
    ] {
        assert_eq!(brief(&f.bearer(token, path, body).await), "refused scope");
    }

    // The provider goes away. What is left is no answer, and it says that much.
    drop(served);
    until("nobody offers it", || async {
        (f.invoke("orders", &org, "fn.echo").await == "refused no_provider").then_some(())
    })
    .await;
    assert_eq!(calls.runs(), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_for_a_partner_needs_its_grant_and_ends_at_the_partner() {
    let (ours, partner) = (Org::new(), Org::new());
    let own = Native::start(&ours, &[&partner]).await;
    let theirs = Native::start(&partner, &[&ours]).await;
    let calls = Calls::default();

    let (grant, secret) = partner.grant(&ours, "fn.shared");
    let (found_only, found_secret) = OrgCapabilityGrant::try_issue(
        &partner.key,
        ours.id(),
        CapabilityAuthorityId::for_tag("nrpc:fn.seen"),
        GrantRights::DISCOVER,
        GrantTargetScope::AnyNodeOwnedBy(partner.id()),
        DAY,
    )
    .unwrap();
    let found_secret = found_secret.unwrap().encode_config().to_vec();
    for (name, grant, secret) in [
        ("shared", &grant, &secret),
        ("seen", &found_only, &found_secret),
    ] {
        let path = theirs.dir.path().join(format!("{name}.key"));
        write_owned(&path, secret);
        theirs
            .mesh
            .install_provider_grant_audience(&grant.to_bytes(), &path)
            .unwrap();
    }

    let mut setup = Setup::new(&ours);
    setup.config.peers = vec![own.peer(), theirs.peer()];
    setup.config.partners = vec![partner.hex()];
    let mut scope = setup.scope(&ours);
    scope.targets.extend(scope_on(&partner, &[]).targets);
    for label in ["granted", "bare"] {
        let dir = setup.add_with(&ours, label, Some(scope.clone()), 1, DAY);
        if label == "granted" {
            write_grant(&dir.join("grant-shared.json"), &grant);
            write_owned(&dir.join("audience-shared.key"), &secret);
            write_grant(&dir.join("grant-seen.json"), &found_only);
            write_owned(&dir.join("audience-seen.key"), &found_secret);
        }
    }
    let f = setup.run(&ours, 1).await;
    let _a = calls
        .serve(&own, "fn.shared", OrgAccess::SameOrg, "own")
        .await;
    let _b = calls
        .serve(&theirs, "fn.shared", OrgAccess::Granted, "partner")
        .await;
    let _c = calls
        .serve(&theirs, "fn.seen", OrgAccess::Granted, "partner")
        .await;
    for label in ["granted", "bare"] {
        until_connected(&f, label, &ours, "fn.shared").await;
    }
    until_connected(&f, "granted", &partner, "fn.shared").await;
    until("fn.seen is found", || async {
        (f.query("granted", &partner, "fn.seen").await.0 == 1).then_some(())
    })
    .await;

    // The same name at both. Who is named decides.
    for _ in 0..5 {
        let at_partner = f.invoke("granted", &partner, "fn.shared").await;
        assert_eq!(at_partner, "ok partner:hi");
        assert_eq!(f.invoke("granted", &ours, "fn.shared").await, "ok own:hi");
    }
    let acting: Vec<_> = calls.callers.lock().iter().map(|c| c.acting_org).collect();
    assert_eq!(acting, vec![ours.id(); 10]);

    // To find is not to call, and without a grant there is nothing to find. Our own
    // provider of the same name is no substitute.
    let before = calls.runs();
    assert_eq!(f.query("granted", &partner, "fn.seen").await, (1, 0, 0));
    assert_eq!(
        f.invoke("granted", &partner, "fn.seen").await,
        "refused credentials"
    );
    assert_eq!(f.query("bare", &partner, "fn.shared").await, (0, 0, 0));
    assert_eq!(
        f.invoke("bare", &partner, "fn.shared").await,
        "refused no_provider"
    );
    assert_eq!(calls.runs(), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn membership_alone_calls_nobody_and_a_dispatcher_grant_only_what_it_names() {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let calls = Calls::default();
    let _a = calls.serve(&native, "fn.a", OrgAccess::SameOrg, "a").await;
    let _b = calls.serve(&native, "fn.b", OrgAccess::SameOrg, "b").await;
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.add(&org, "full");
    for label in ["member", "exact", "late"] {
        let dir = setup.add(&org, label);
        std::fs::remove_file(dir.join("dispatcher-any.json")).unwrap();
        if label == "exact" {
            let entity = setup.identities.last().unwrap().entity.clone();
            let only = CapabilityAuthorityId::for_tag("nrpc:fn.a");
            setup.grant_dispatcher(&org, &dir, &entity, "a", DispatcherScope::Exact(only), DAY);
        } else if label == "late" {
            // It is over before the first call.
            let entity = setup.identities.last().unwrap().entity.clone();
            setup.grant_dispatcher(&org, &dir, &entity, "over", DispatcherScope::Any, 1);
        }
    }
    setup.add_shared(&org);
    let f = setup.run(&org, 1).await;
    until_connected(&f, "full", &org, "fn.b").await;
    until_connected(&f, "exact", &org, "fn.a").await;

    assert_eq!(f.invoke("exact", &org, "fn.a").await, "ok a:hi");
    assert_eq!(f.invoke("full", &org, "fn.b").await, "ok b:hi");
    let before = calls.runs();
    for (label, service) in [
        ("exact", "fn.b"),
        ("member", "fn.a"),
        ("member", "fn.b"),
        ("late", "fn.a"),
    ] {
        let got = f.invoke(label, &org, service).await;
        assert_eq!(got, "refused credentials", "{label} {service}");
    }
    assert_eq!(calls.runs(), before);

    // Nor do they get there with a token of their own making. The identity that it
    // acts as may call everything, and that is not theirs to use.
    let may = scope_on(&org, &[Verb::Call, Verb::Query]);
    let mut tokens = std::collections::BTreeMap::new();
    for label in ["full", "exact", "member", "late"] {
        let ask = json!({ "contract": 1, "scope": &may });
        let (_, r) = f.signed(label, "/v1/tokens/delegate", ask).await;
        tokens.insert(label, r["token"].as_str().expect("a token").to_string());
    }
    let call = |label: &str, service: &str| {
        let (f, token, ask) = (&f, tokens[label].clone(), invocation(&org, service, 5_000));
        async move { brief(&f.bearer(&token, "/v1/invoke", ask).await) }
    };
    for service in ["fn.a", "fn.b"] {
        let expected = format!("ok {}:hi", &service[3..]);
        until("the shared identity is connected", || async {
            (call("full", service).await == expected).then_some(())
        })
        .await;
    }
    assert_eq!(call("exact", "fn.a").await, "ok a:hi");
    let before = calls.runs();
    for (label, service) in [
        ("exact", "fn.b"),
        ("member", "fn.a"),
        ("member", "fn.b"),
        ("late", "fn.a"),
    ] {
        let got = call(label, service).await;
        assert_eq!(got, "refused credentials", "{label} {service}");
    }
    assert_eq!(calls.runs(), before);
}

/// The provider's admission let the call in and then ended it, with the word that it
/// has for a refusal. Whoever believes that pays twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_whose_grant_is_revoked_while_it_runs_was_not_refused() {
    #[derive(serde::Deserialize)]
    struct File {
        grant: OrgDispatcherGrant,
    }
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let calls = Calls::default();
    let _s = calls
        .serve(&native, "fn.slow", OrgAccess::SameOrg, "slow")
        .await;
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    let dir = setup.add(&org, "orders");
    let f = setup.run(&org, 1).await;
    until_connected(&f, "orders", &org, "fn.slow").await;

    let File { grant } = State::read_json(&dir.join("dispatcher-any.json")).unwrap();
    let revoked = RevokedGrant {
        kind: RevokedGrantKind::Dispatcher,
        grant_id: grant.revocation_id(),
        not_after: grant.not_after,
    };
    let (told, ()) = tokio::join!(f.invoke("orders", &org, "fn.slow"), async {
        until("it runs", || async { (calls.runs() == 1).then_some(()) }).await;
        let bundle = OrgGrantRevocationBundle::try_issue(&org.key, [revoked]).unwrap();
        native
            .mesh
            .apply_org_revocation_material(&RevocationMaterial {
                kind: RevocationMaterialKind::Grants,
                bytes: bundle.to_bytes(),
            })
            .unwrap();
    });
    assert_eq!(told, "unknown bad_reply");
    // And one that did not get that far was.
    assert_eq!(f.invoke("orders", &org, "fn.slow").await, "denied denied");
    assert_eq!(calls.runs(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn narrower_tokens_add_nothing_to_what_their_parent_may_use() {
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let calls = Calls::default();
    let _a = calls.serve(&native, "fn.a", OrgAccess::SameOrg, "a").await;
    let _s = calls
        .serve(&native, "fn.slow", OrgAccess::SameOrg, "slow")
        .await;
    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.add(&org, "orders");
    setup.add_shared(&org);
    let f = setup.run(&org, 1).await;
    // Another root, so that waiting uses nothing of what is counted below.
    let ready = f
        .forward
        .issue(&scope_on(&org, &[Verb::Query]))
        .await
        .unwrap();
    let ready = ready.0.reveal();
    let forward_started = f.started;
    for service in ["fn.a", "fn.slow"] {
        let query = json!({ "contract": 1, "organization": org.hex(), "capability": service });
        until(service, || async {
            let (_, r) = f.bearer(ready, "/v1/query", query.clone()).await;
            (r["connected"] == 1).then_some(())
        })
        .await;
    }

    let family = |per_minute: u32, active: u32| {
        let mut scope = scope_on(&org, &[Verb::Call, Verb::Delegate]);
        (scope.calls_per_minute, scope.max_active) = (per_minute, active);
        let f = &f;
        async move {
            let root = f
                .forward
                .issue(&scope)
                .await
                .unwrap()
                .0
                .reveal()
                .to_string();
            scope.verbs = vec![Verb::Call];
            let mut children = vec![];
            for _ in 0..4 {
                let ask = json!({ "contract": 1, "scope": scope });
                let (_, r) = f.bearer(&root, "/v1/tokens/delegate", ask).await;
                children.push(
                    r["token"]
                        .as_str()
                        .unwrap_or_else(|| panic!("{r}"))
                        .to_string(),
                );
            }
            children
        }
    };

    // The minutes are counted from the start of the forward. All of what follows has to
    // be in one of them.
    let into = forward_started.elapsed().as_secs() % 60;
    if into > 35 {
        tokio::time::sleep(Duration::from_secs(62 - into)).await;
    }

    // Delegating was four of the ten, so six are left for all children together.
    let children = family(10, 8).await;
    let mut told = vec![];
    for child in children.iter().cycle().take(12) {
        let r = f
            .bearer(child, "/v1/invoke", invocation(&org, "fn.a", 5_000))
            .await;
        told.push(brief(&r));
    }
    let ran = told.iter().filter(|t| *t == "ok a:hi").count();
    assert_eq!((ran, calls.runs()), (6, 6), "{told:?}");
    assert!(told[6..].iter().all(|t| t == "refused quota"), "{told:?}");

    // At most two at once, whoever of the children asks.
    let children = family(100, 2).await;
    let before = calls.runs();
    let at_once = children
        .iter()
        .map(|child| f.bearer(child, "/v1/invoke", invocation(&org, "fn.slow", 5_000)));
    let told: Vec<_> = futures::future::join_all(at_once)
        .await
        .iter()
        .map(brief)
        .collect();
    let ran = told.iter().filter(|t| *t == "ok hi").count();
    assert_eq!((ran, calls.runs() - before), (2, 2), "{told:?}");
    assert_eq!(told.iter().filter(|t| *t == "refused quota").count(), 2);
}
