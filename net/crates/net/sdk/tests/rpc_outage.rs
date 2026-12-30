// SPDX-License-Identifier: MIT OR Apache-2.0
//! Streamed calls through a network outage, live over loopback UDP.
//!
//! Every reply of a service to one caller rides one reliable stream. When the
//! provider gave up resending on it, the stream stayed failed for as long as
//! the session lived, and the one message that said so was lost with the
//! link: the open call hung, and so did every later one, on a session both
//! sides thought healthy.
//!
//! * a short outage delays an answer and loses nothing;
//! * a long one ends the open call with an error, and the service answers
//!   again right after the link returns;
//! * a dead host ends the open call long before its deadline;
//! * a host that shuts down says so, and does not blame the caller;
//! * a dead host costs its next callers under two seconds, and none an error;
//! * a host that comes back is called again within seconds, as is a new one.

#![cfg(all(feature = "net", feature = "cortex"))]

#[path = "../examples/gpu_federation/federation.rs"]
#[allow(dead_code)]
mod federation;

use std::sync::Arc;
use std::time::{Duration, Instant};

use federation::{Answer, Federation, InferEvent, InferRequest, ModelSpec, SiteSpec};

const MODEL: &str = "small";
/// Chunks of 8 tokens at 100 tokens a second: 12 s of streaming.
const TOKENS: u32 = 1_200;

/// One site behind a link that can be cut, and an answer that has been
/// streaming long enough for the link's round trip to be measured. The
/// provider gives up later on a link it knows nothing about.
async fn streaming() -> (Federation, Answer, u32) {
    let apart = Duration::from_millis(20);
    let federation = Federation::stand_up_apart(vec![site("a")], &["here"], apart, true)
        .await
        .expect("stand up");
    let mut answer = federation.ingresses[0]
        .open(MODEL, &request(TOKENS), 1, Duration::ZERO)
        .await
        .expect("open")
        .unwrap_or_else(|_| panic!("the site is idle"));
    let started = Instant::now();
    let mut got = 0;
    while started.elapsed() < Duration::from_secs(2) {
        if let Some(Ok(InferEvent::Tokens { count })) = answer.next().await {
            got += count;
        }
    }
    (federation, answer, got)
}

fn site(name: &'static str) -> SiteSpec {
    SiteSpec {
        name,
        region: "far",
        partner: false,
        pool_per_model: false,
        gpu: "H100",
        slots: 8,
        tokens_per_sec: 100,
        queue: 8,
        ready_within: Duration::from_secs(2),
        models: vec![ModelSpec {
            name: MODEL,
            cold: None,
        }],
    }
}

fn request(tokens_out: u32) -> InferRequest {
    InferRequest {
        tokens_in: 1,
        tokens_out,
        conversation: None,
        body: None,
    }
}

/// Drain `answer`: the tokens it still brought, and its error if it ended in
/// one. Panics when it says nothing for `patience`.
async fn drain(answer: &mut Answer, patience: Duration) -> (u32, Option<String>) {
    let mut got = 0;
    loop {
        match tokio::time::timeout(patience, answer.next())
            .await
            .expect("the call neither went on nor ended")
        {
            Some(Ok(InferEvent::Tokens { count })) => got += count,
            Some(Ok(_)) | None => return (got, None),
            Some(Err(error)) => return (got, Some(error.to_string())),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_short_outage_delays_an_answer_and_loses_nothing() {
    let (federation, mut answer, before) = streaming().await;
    let site = federation.sites[0].node_id();
    federation.cut(site, true);
    tokio::time::sleep(Duration::from_secs(3)).await;
    federation.cut(site, false);
    let (after, error) = drain(&mut answer, Duration::from_secs(5)).await;
    assert_eq!(error, None);
    assert_eq!(before + after, TOKENS);
}

/// RED against a reset that is sent once, against one that does not reach the
/// waiting call, and against a stream that stays failed for the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_outage_ends_the_open_call_and_not_the_service() {
    let (federation, mut answer, _) = streaming().await;
    let site = federation.sites[0].node_id();
    federation.cut(site, true);
    // Well past the retransmit ladder, and short of the three missed
    // heartbeats (15 s) after which the caller ends the call by itself.
    tokio::time::sleep(Duration::from_secs(12)).await;
    federation.cut(site, false);
    let healed = Instant::now();

    let (_, error) = drain(&mut answer, Duration::from_secs(2)).await;
    let error = error.expect("tokens are missing, so the answer must not look complete");
    assert!(error.contains("lost part of the call"), "{error}");

    let ingress = &federation.ingresses[0];
    let short = request(8);
    loop {
        let call = ingress.call(MODEL, &short);
        if let Ok(Ok(events)) = tokio::time::timeout(Duration::from_secs(1), call).await {
            assert!(matches!(events.last(), Some(InferEvent::Done { .. })));
            break;
        }
        assert!(
            healed.elapsed() < Duration::from_secs(5),
            "the site did not answer again"
        );
    }
}

/// The link never returns, so nothing the provider sends can tell the caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_host_ends_the_open_call() {
    let (federation, mut answer, _) = streaming().await;
    federation.cut(federation.sites[0].node_id(), true);
    let (_, error) = drain(&mut answer, Duration::from_secs(20)).await;
    let error = error.expect("the call must not look complete");
    assert!(error.contains("stopped answering"), "{error}");
}

/// RED against a shutdown reported as the caller's own cancellation, which no
/// retry policy tries again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_that_shuts_down_says_so() {
    let (federation, mut answer, _) = streaming().await;
    let site = federation.sites[0].node().node().clone();
    net::adapter::Adapter::shutdown(site.as_ref())
        .await
        .expect("shut down");
    let (_, error) = drain(&mut answer, Duration::from_secs(5)).await;
    let error = error.expect("the call must not look complete");
    // The call's own end and the node's goodbye leave together, and either may
    // arrive first. Both say what the caller has to know.
    let ends = [
        "the service stopped",
        "the session the call was opened on is gone",
    ];
    assert!(ends.iter().any(|end| error.contains(end)), "{error}");
    assert!(error.contains("it may have run") || error.contains("the call may have run"));
}

/// Two sites, and the one that was serving vanishes without a word. Its last
/// readiness report stays valid for seconds, and the request stream to it then
/// fails for good.
///
/// RED against choosing by the last report alone (up to 11 s to the first
/// token), and against returning the failed send to the user.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_host_costs_the_next_callers_little() {
    let apart = Duration::from_millis(20);
    for conversation in [None, Some(1)] {
        let sites = vec![site("a"), site("b")];
        let federation = Federation::stand_up_apart(sites, &["here"], apart, true)
            .await
            .expect("stand up");
        let federation = Arc::new(federation);
        let request = InferRequest {
            tokens_in: 3_000,
            conversation,
            ..request(8)
        };
        let ask = |federation: Arc<Federation>| {
            let request = request.clone();
            async move {
                let backoff = Duration::from_millis(50);
                let ingress = &federation.ingresses[0];
                let outcome = ingress.infer(MODEL, &request, 5, backoff).await;
                let outcome = outcome.expect("no error reaches the user");
                (outcome.site.expect("served"), outcome.first_token)
            }
        };
        let (dead, _) = ask(federation.clone()).await;
        let gone = federation.sites.iter().find(|s| s.spec().name == dead);
        federation.cut(gone.expect("a known site").node_id(), true);
        // 9 s of requests: past the readiness window and the failed stream.
        let mut calls = tokio::task::JoinSet::new();
        for _ in 0..36 {
            calls.spawn(ask(federation.clone()));
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        while let Some(answer) = calls.join_next().await {
            let (site, first_token) = answer.expect("answered");
            assert_ne!(site, dead);
            let first_token = first_token.expect("begun");
            assert!(first_token < Duration::from_secs(2), "{first_token:?}");
        }
    }
}

/// The site vanishes while it reads the prompt. The request had arrived, so
/// nothing is resent and only asking can tell.
///
/// RED against waiting out the three missed heartbeats (15 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_leaves_a_host_that_dies_over_its_prompt() {
    let sites = vec![site("a"), site("b")];
    let apart = Duration::from_millis(20);
    let federation = Federation::stand_up_apart(sites, &["here"], apart, true)
        .await
        .expect("stand up");
    // 4 s of reading, at 2500 tokens a second.
    let request = InferRequest {
        tokens_in: 10_000,
        conversation: Some(1),
        body: None,
        ..request(8)
    };
    let cut = async {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let busy = |s: &&federation::Site| s.scheduler().load(Instant::now()) > 0.0;
        let site = federation.sites.iter().find(busy).expect("one is reading");
        federation.cut(site.node_id(), true);
        site.spec().name
    };
    let backoff = Duration::from_millis(50);
    let ask = federation.ingresses[0].infer(MODEL, &request, 5, backoff);
    let (dead, outcome) = tokio::join!(cut, ask);
    let outcome = outcome.expect("no error reaches the user");
    assert_ne!(outcome.site.expect("served"), dead);
    // 1.5 s wasted, 1.5 s to notice, 4 s to read it again, and room.
    let first_token = outcome.first_token.expect("begun");
    assert!(first_token < Duration::from_secs(9), "{first_token:?}");
}

/// The first call an ingress ever makes to a site finds it dead. Before the
/// request is sent, the caller subscribes to the site's replies.
///
/// RED against waiting 5 s for that and reporting "no route" to the user.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_call_moves_on_from_a_dead_host() {
    let sites = vec![site("a"), site("b")];
    let apart = Duration::from_millis(20);
    let federation = Federation::stand_up_apart(sites, &["here"], apart, true)
        .await
        .expect("stand up");
    let ingress = &federation.ingresses[0];
    let dead = ingress.ranked(MODEL).expect("sensing")[0];
    federation.cut(dead, true);
    let backoff = Duration::from_millis(50);
    let outcome = ingress.infer(MODEL, &request(8), 5, backoff).await;
    let outcome = outcome.expect("no error reaches the user");
    let served = outcome.site.expect("served");
    let by = federation.sites.iter().find(|s| s.spec().name == served);
    assert_ne!(by.expect("a known site").node_id(), dead);
    let first_token = outcome.first_token.expect("begun");
    // RED only if the dead site was tried at all.
    assert!(first_token > Duration::from_secs(1), "{first_token:?}");
    assert!(first_token < Duration::from_secs(4), "{first_token:?}");
}

/// How long after `up` the site called `name` serves a request.
async fn served_after(federation: &Federation, name: &str, up: Instant) -> Duration {
    let request = request(8);
    while up.elapsed() < Duration::from_secs(20) {
        let ingress = &federation.ingresses[0];
        let served = tokio::time::timeout(
            Duration::from_secs(2),
            ingress.infer(MODEL, &request, 1, Duration::ZERO),
        );
        if let Ok(Ok(outcome)) = served.await {
            if outcome.site.as_deref() == Some(name) {
                return up.elapsed();
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{name} was never called");
}

/// The only site vanishes and its process is replaced. The replacement knows
/// none of its callers, so they have to notice and dial it.
///
/// RED against redialing after three missed heartbeats (9 to 19 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_host_is_called_again_within_seconds() {
    let (federation, answer, _) = streaming().await;
    drop(answer);
    federation.cut(federation.sites[0].node_id(), true);
    for _ in 0..4 {
        // Callers are what notices.
        let request = request(8);
        let call = federation.ingresses[0].infer(MODEL, &request, 1, Duration::ZERO);
        let _ = tokio::time::timeout(Duration::from_millis(500), call).await;
    }
    let up = Instant::now();
    let _site = federation.bring_up(site("a")).await.expect("restart");
    let took = served_after(&federation, "a", up).await;
    assert!(took < Duration::from_secs(5), "{took:?}");
}

/// A site that joins a federation whose only other site is full.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_host_is_called_within_seconds() {
    let (federation, answer, _) = streaming().await;
    drop(answer);
    for _ in 0..16 {
        federation.sites[0].occupy(MODEL, 6_000);
    }
    let up = Instant::now();
    let _site = federation.bring_up(site("b")).await.expect("join");
    let took = served_after(&federation, "b", up).await;
    assert!(took < Duration::from_secs(5), "{took:?}");
}
