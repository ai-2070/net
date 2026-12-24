// SPDX-License-Identifier: MIT OR Apache-2.0
//! GPU federation, live: sites that front a cluster, one ingress, and signed
//! readiness deciding where a protected inference stream lands.
//!
//! Everything runs over real loopback UDP through the public SDK. The module
//! under test is the `gpu_federation` example's own, so the example cannot
//! drift from what is asserted here.
//!
//! * a stream reaches a ready site, not the full one selection would take
//!   without sensing;
//! * of two ready sites, the lower estimated start wins;
//! * a nearer site wins until its queue costs more than the trip;
//! * a changed estimate reaches the ingress at once;
//! * a site that queues past its own threshold is left at once;
//! * a busy answer did no work, and a second call then succeeds;
//! * without sensing, a full site is still called: the contrast that makes the
//!   first witness mean something.

#![cfg(all(feature = "net", feature = "cortex"))]

#[path = "../examples/gpu_federation/federation.rs"]
#[allow(dead_code)]
mod federation;

use std::time::{Duration, Instant};

use federation::{
    Federation, InferEvent, InferRequest, Ingress, ModelSpec, Scheduler, Site, SiteSpec,
};

const MODEL: &str = "small";
const SETTLE: Duration = Duration::from_secs(10);

fn site(name: &'static str, slots: usize, queue: usize) -> SiteSpec {
    SiteSpec {
        name,
        region: "test",
        gpu: "H100",
        slots,
        tokens_per_sec: 100,
        queue,
        ready_within: Duration::from_secs(2),
        models: vec![ModelSpec {
            name: MODEL,
            cold: None,
        }],
    }
}

fn request() -> InferRequest {
    InferRequest {
        tokens_in: 16,
        tokens_out: 16,
    }
}

/// Sites in the order an unsensed call considers them: index 0 is the one it
/// takes when nothing is in flight.
fn in_call_order(federation: &Federation) -> Vec<&Site> {
    let mut sites: Vec<&Site> = federation.sites.iter().collect();
    sites.sort_by_key(|site| site.entity_bytes());
    sites
}

/// Wait until the first ingress ranks exactly `wanted`, best first.
async fn until_ranked(federation: &Federation, wanted: &[u64]) {
    until_ingress_ranked(&federation.ingresses[0], wanted).await
}

async fn until_ingress_ranked(ingress: &Ingress, wanted: &[u64]) {
    let deadline = Instant::now() + SETTLE;
    loop {
        let ranked = ingress.ranked(MODEL).expect("ranked");
        if ranked == wanted {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "readiness never ranked {wanted:x?}, last {ranked:x?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn answered_by(events: &[InferEvent]) -> &str {
    match events.last() {
        Some(InferEvent::Done { site, .. }) => site,
        other => panic!("the stream did not complete: {other:?}"),
    }
}

/// The site selection would take first is full. The stream goes to the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_reaches_a_ready_site_and_not_the_full_one() {
    let federation = Federation::stand_up(vec![site("a", 1, 0), site("b", 1, 0)], 1, true)
        .await
        .expect("stand up");
    let sites = in_call_order(&federation);
    // 30 s of work on its only slot, and no queue.
    sites[0].occupy(MODEL, 3_000).expect("the site was idle");
    until_ranked(&federation, &[sites[1].node_id()]).await;

    let events = federation.ingresses[0]
        .call(MODEL, &request())
        .await
        .expect("call");
    assert_eq!(answered_by(&events), sites[1].spec().name);
    assert_eq!(sites[0].refused(), 0, "the full site was never asked");
    let usage = sites[1].usage();
    assert_eq!(usage.len(), 1, "one request, one usage record");
    assert_eq!((usage[0].tokens_in, usage[0].tokens_out), (16, 16));
}

/// Both sites would have to load the model first, and both are ready to. The
/// one that loads faster wins, although the other comes first in call order.
/// The estimate holds still until a request arrives, so nothing here races.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_ready_sites_the_lower_estimate_wins() {
    let federation = Federation::stand_up(vec![site("a", 1, 4), site("b", 1, 4)], 1, true)
        .await
        .expect("stand up");
    let sites = in_call_order(&federation);
    sites[0].evict(MODEL, Duration::from_millis(1_500));
    sites[1].evict(MODEL, Duration::from_millis(500));
    until_ranked(&federation, &[sites[1].node_id(), sites[0].node_id()]).await;

    let events = federation.ingresses[0]
        .call(MODEL, &request())
        .await
        .expect("call");
    assert_eq!(answered_by(&events), sites[1].spec().name);
}

/// Both sites stay ready and only their estimates move, 1.8 s against 1.0 s.
/// The ingress must hear that at once: by its next two-second sample both
/// queues would be empty again. RED against estimates that wait for a sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_estimate_reaches_the_ingress_at_once() {
    let federation = Federation::stand_up(vec![site("a", 1, 4), site("b", 1, 4)], 1, true)
        .await
        .expect("stand up");
    let sites = in_call_order(&federation);
    sites[0].occupy(MODEL, 178).expect("idle");
    sites[1].occupy(MODEL, 98).expect("idle");
    let asked = Instant::now();
    until_ranked(&federation, &[sites[1].node_id(), sites[0].node_id()]).await;
    assert!(
        asked.elapsed() < Duration::from_millis(900),
        "ranked after {:?}, when the shorter queue had drained",
        asked.elapsed()
    );
    let events = federation.ingresses[0]
        .call(MODEL, &request())
        .await
        .expect("call");
    assert_eq!(answered_by(&events), sites[1].spec().name);
}

/// Two regions 160 ms apart, a site and an ingress in each. Each ingress calls
/// its own region's site, so the two rank the same sites in opposite orders;
/// a flat estimate for every direct peer would give both the same order. When
/// the near site has to queue for longer than the trip takes, the far one is
/// called.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distance_is_measured_and_weighed_against_the_wait() {
    let mut specs = vec![site("a", 1, 4), site("b", 1, 4)];
    specs[0].region = "west";
    specs[1].region = "east";
    let apart = Duration::from_millis(160);
    let federation = Federation::stand_up_apart(specs, &["west", "east"], apart, true)
        .await
        .expect("stand up");
    for (index, ingress) in federation.ingresses.iter().enumerate() {
        let (near, far) = (&federation.sites[index], &federation.sites[1 - index]);
        let trip = |site: &Site| {
            let node = ingress.node().node();
            node.direct_round_trip(site.node_id()).expect("measured")
        };
        // The first sample can be long on a busy machine; the next replaces it.
        let deadline = Instant::now() + Duration::from_secs(10);
        while trip(near) >= apart / 2 {
            assert!(Instant::now() < deadline, "near: {:?}", trip(near));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(trip(far) >= apart, "far: {:?}", trip(far));
        // Both before any call: a call makes its site busy for a moment, and
        // that alone could produce the order the other ingress is waiting for.
        until_ingress_ranked(ingress, &[near.node_id(), far.node_id()]).await;
    }
    for (index, ingress) in federation.ingresses.iter().enumerate() {
        let events = ingress.call(MODEL, &request()).await.expect("call");
        assert_eq!(answered_by(&events), federation.sites[index].spec().name);
    }

    // 1.5 s of work against a 0.16 s trip.
    let (near, far) = (&federation.sites[0], &federation.sites[1]);
    let ingress = &federation.ingresses[0];
    near.occupy(MODEL, 150).expect("room");
    until_ingress_ranked(ingress, &[far.node_id(), near.node_id()]).await;
    let events = ingress.call(MODEL, &request()).await.expect("call");
    assert_eq!(answered_by(&events), far.spec().name);
}

/// Requests queue behind a long one well inside the two-second start bound.
/// A site that advertises only short waits turns not-ready at once, and the
/// ingress leaves it without waiting for a sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queueing_site_stops_being_ready_at_its_own_threshold() {
    let mut specs = vec![site("a", 1, 4), site("b", 1, 4)];
    for spec in &mut specs {
        spec.ready_within = Duration::from_millis(50);
    }
    let federation = Federation::stand_up(specs, 1, true)
        .await
        .expect("stand up");
    let sites = in_call_order(&federation);
    // 1.5 s of work: a site that used the two-second bound would stay ready.
    sites[0].occupy(MODEL, 150).expect("idle");
    let asked = Instant::now();
    until_ranked(&federation, &[sites[1].node_id()]).await;
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "left after {:?}, while the site was still queueing",
        asked.elapsed()
    );
    let events = federation.ingresses[0]
        .call(MODEL, &request())
        .await
        .expect("call");
    assert_eq!(answered_by(&events), sites[1].spec().name);
}

/// Every site is full: sensing prunes nothing, so the call still goes out and
/// is refused before any work. Once a slot frees, a new call succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_answer_does_no_work_and_a_second_call_succeeds() {
    let federation = Federation::stand_up(vec![site("a", 1, 0)], 1, true)
        .await
        .expect("stand up");
    let only = &federation.sites[0];
    let held = only.occupy(MODEL, 100).expect("idle");

    let events = federation.ingresses[0]
        .call(MODEL, &request())
        .await
        .expect("call");
    assert_eq!(
        events,
        vec![InferEvent::Busy {
            site: "a".to_string()
        }],
        "a refusal is the whole stream"
    );
    assert_eq!((only.refused(), only.served()), (1, 0));
    assert!(only.usage().is_empty(), "a refusal is not billed");

    tokio::time::sleep_until(held.finish.into()).await;
    let events = federation.ingresses[0]
        .call(MODEL, &request())
        .await
        .expect("call");
    assert_eq!(answered_by(&events), "a");
    assert_eq!((only.refused(), only.served()), (1, 1));
}

/// The control: the same full first site, sensing off. Sequential calls have
/// nothing in flight to compare, so the full site is asked every time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_sensing_the_full_site_is_still_called() {
    let federation = Federation::stand_up(vec![site("a", 1, 0), site("b", 1, 0)], 1, false)
        .await
        .expect("stand up");
    let sites = in_call_order(&federation);
    sites[0].occupy(MODEL, 3_000).expect("idle");
    for _ in 0..3 {
        let events = federation.ingresses[0]
            .call(MODEL, &request())
            .await
            .expect("call");
        assert!(
            matches!(events[..], [InferEvent::Busy { .. }]),
            "{events:?}"
        );
    }
    assert_eq!((sites[0].refused(), sites[1].served()), (3, 0));
}

/// The simulator's own arithmetic, with the clock passed in.
#[test]
fn the_scheduler_queues_refuses_and_loads() {
    let now = Instant::now();
    let mut spec = site("a", 1, 1);
    spec.models.push(ModelSpec {
        name: "cold",
        cold: Some(Duration::from_secs(4)),
    });
    let scheduler = Scheduler::new(&spec, now);
    assert_eq!(scheduler.estimate(MODEL, now), Some(Duration::ZERO));
    assert_eq!(
        scheduler.estimate("cold", now),
        Some(Duration::from_secs(4))
    );
    assert_eq!(scheduler.estimate("unknown", now), None);

    let first = scheduler.admit(MODEL, 100, now).expect("idle");
    assert_eq!(first.start, now);
    let second = scheduler.admit(MODEL, 100, now).expect("one may wait");
    assert_eq!(second.start, first.finish, "FIFO behind the first");
    assert_eq!(scheduler.admit(MODEL, 100, now), None, "the queue is full");
    assert_eq!(scheduler.estimate(MODEL, now), None);

    // The second has started, so the queue has room again.
    let later = second.start;
    assert_eq!(
        scheduler.estimate(MODEL, later),
        Some(second.finish - later)
    );
    // Asking for a cold model starts its load; it is warm from then on.
    let idle = second.finish;
    let loading = scheduler.admit("cold", 1, idle).expect("idle");
    assert_eq!(loading.start, idle + Duration::from_secs(4));
    assert_eq!(
        scheduler.estimate("cold", loading.finish),
        Some(Duration::ZERO)
    );
}
