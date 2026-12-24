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
//! * a host that shuts down says so, and does not blame the caller.

#![cfg(all(feature = "net", feature = "cortex"))]

#[path = "../examples/gpu_federation/federation.rs"]
#[allow(dead_code)]
mod federation;

use std::time::{Duration, Instant};

use federation::{Answer, Federation, InferEvent, InferRequest, ModelSpec, SiteSpec};

const MODEL: &str = "small";
/// Chunks of 8 tokens at 100 tokens a second: 12 s of streaming.
const TOKENS: u32 = 1_200;

/// One site behind a link that can be cut, and an answer that has been
/// streaming long enough for the link's round trip to be measured. The
/// provider gives up later on a link it knows nothing about.
async fn streaming() -> (Federation, Answer, u32) {
    let site = SiteSpec {
        name: "a",
        region: "far",
        partner: false,
        gpu: "H100",
        slots: 8,
        tokens_per_sec: 100,
        queue: 8,
        ready_within: Duration::from_secs(2),
        models: vec![ModelSpec {
            name: MODEL,
            cold: None,
        }],
    };
    let apart = Duration::from_millis(20);
    let federation = Federation::stand_up_apart(vec![site], &["here"], apart, true)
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

fn request(tokens_out: u32) -> InferRequest {
    InferRequest {
        tokens_in: 1,
        tokens_out,
        conversation: None,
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
    assert!(error.contains("the service stopped"), "{error}");
}
