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
//! * a new conversation goes to the idle site that reads its prompt first;
//! * a conversation returns to the site that has it cached, up to a point;
//! * a changed estimate reaches the ingress at once;
//! * a site that queues past its own threshold is left at once;
//! * a site can withdraw a model and offer it again without failing a request;
//! * a busy answer did no work, and a second call then succeeds;
//! * without sensing, a full site is still called: the contrast that makes the
//!   first witness mean something.

#![cfg(all(feature = "net", feature = "cortex"))]

#[path = "../examples/gpu_federation/federation.rs"]
#[allow(dead_code)]
mod federation;

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use federation::{
    Federation, InferEvent, InferRequest, Ingress, ModelSpec, Scheduler, Site, SiteSpec, PARTNER,
};

const MODEL: &str = "small";
const SETTLE: Duration = Duration::from_secs(10);

fn site(name: &'static str, slots: usize, queue: usize) -> SiteSpec {
    SiteSpec {
        name,
        region: "test",
        partner: false,
        pool_per_model: false,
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
        conversation: None,
        body: None,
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
    // Not the ranking alone: the round trips can give the same one before either
    // estimate arrives, and then the second to arrive could still turn it.
    let ingress = &federation.ingresses[0];
    let start = |site: &Site| ingress.estimated_start(site.node_id(), MODEL);
    while !(start(sites[1]) > Some(Duration::ZERO) && start(sites[0]) > start(sites[1])) {
        assert!(
            asked.elapsed() < Duration::from_millis(900),
            "the shorter queue has drained, and the ingress has {:?}",
            [start(sites[0]), start(sites[1])]
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let wanted = [sites[1].node_id(), sites[0].node_id()];
    assert_eq!(ingress.ranked(MODEL).expect("ranked"), wanted);
    let events = federation.ingresses[0]
        .call(MODEL, &request())
        .await
        .expect("call");
    assert_eq!(answered_by(&events), sites[1].spec().name);
}

/// Our site, and one of a partner organization that granted us its model. The
/// partner's is sensed like ours: it takes the call when ours is full, and is
/// left alone when it is the busy one. Each site bills the calls it served, and
/// a partner sees which of our nodes called.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partner_takes_the_overflow_and_is_sensed_like_our_own() {
    let mut specs = vec![site("ours", 1, 4), site("partner", 1, 4)];
    specs[1].partner = true;
    let federation = Federation::stand_up(specs, 1, true)
        .await
        .expect("stand up");
    let ingress = &federation.ingresses[0];
    let [ours, partner] = &federation.sites[..] else {
        panic!("two sites");
    };
    // Sensing a partner starts with the first call.
    ingress.call(MODEL, &request()).await.expect("call");
    tokio::time::sleep(Duration::from_millis(500)).await;

    for (full, expected) in [(ours, "partner"), (partner, "ours")] {
        // 4 s of work: not ready until 2 s are left.
        let held = full.occupy(MODEL, 400).expect("idle");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let before = full.served();
        for _ in 0..3 {
            let events = ingress.call(MODEL, &request()).await.expect("call");
            assert_eq!(answered_by(&events), expected);
        }
        assert_eq!(full.served(), before, "the busy site was left alone");
        tokio::time::sleep_until(held.finish.into()).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(partner.usage().len() >= 3, "{:?}", partner.usage());
    let caller = &partner.usage()[0].caller;
    assert_eq!(*caller, ours.usage()[0].caller, "the same ingress node");
}

/// Our site is ready but has a queue; the partner's is idle. Ours is called
/// anyway, unless the ingress puts a price on the partner that the queue
/// exceeds. A conversation cached at the partner goes back there under a price,
/// where otherwise our ready site takes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partner_relieves_a_queue_that_costs_more_than_its_price() {
    let mut specs = vec![site("ours", 1, 4), site("partner", 1, 4)];
    specs[1].partner = true;
    let federation = Federation::stand_up(specs, 1, true)
        .await
        .expect("stand up");
    let ingress = &federation.ingresses[0];
    ingress.call(MODEL, &request()).await.expect("call");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let ms = Duration::from_millis;
    for (price, expected) in [
        (None, "ours"),
        (Some(ms(5_000)), "ours"),
        (Some(ms(200)), "partner"),
    ] {
        *ingress.partner_charge.lock() = price;
        // 1.5 s of work, so inside the two-second start bound: ready.
        let held = federation.sites[0].occupy(MODEL, 150).expect("room");
        tokio::time::sleep(ms(200)).await;
        let events = ingress.call(MODEL, &request()).await.expect("call");
        assert_eq!(answered_by(&events), expected, "{price:?}");
        tokio::time::sleep_until(held.finish.into()).await;
        tokio::time::sleep(ms(400)).await;
    }

    // Cached at the partner, and both idle.
    let turn = InferRequest {
        tokens_in: 6_000,
        tokens_out: 8,
        conversation: Some(1),
        body: None,
    };
    let ask = || async {
        let outcome = ingress.infer(MODEL, &turn, 1, Duration::ZERO).await;
        tokio::time::sleep(ms(400)).await;
        outcome.expect("answered").site
    };
    let held = federation.sites[0].occupy(MODEL, 150).expect("room");
    tokio::time::sleep(ms(200)).await;
    assert_eq!(ask().await.as_deref(), Some("partner"), "ours queues");
    tokio::time::sleep_until(held.finish.into()).await;
    tokio::time::sleep(ms(400)).await;
    assert_eq!(ask().await.as_deref(), Some("partner"), "cached there");
    *ingress.partner_charge.lock() = None;
    assert_eq!(ask().await.as_deref(), Some("ours"), "ours come first");
}

/// A partner's site serves its own members and ours under one name. Ours call
/// it under the grant. The partner's call it as members, hold no grant, and
/// never reach our site, idle as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partner_serves_its_own_members_and_ours_under_one_name() {
    let mut specs = vec![site("ours", 1, 4), site("partner", 1, 4)];
    specs[1].partner = true;
    let regions = ["", PARTNER];
    let federation = Federation::stand_up_apart(specs, &regions, Duration::ZERO, true)
        .await
        .expect("stand up");
    let [us, them] = &federation.ingresses[..] else {
        panic!("two ingresses");
    };
    let [ours, partner] = &federation.sites[..] else {
        panic!("two sites");
    };
    us.call(MODEL, &request()).await.expect("call");
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Both sites sense for their callers: ours is busy, so we overflow.
    let held = ours.occupy(MODEL, 400).expect("idle");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let events = us.call(MODEL, &request()).await.expect("granted");
    assert_eq!(answered_by(&events), "partner");
    let events = them.call(MODEL, &request()).await.expect("member");
    assert_eq!(answered_by(&events), "partner");
    let callers: Vec<_> = partner.usage().iter().map(|u| u.caller.clone()).collect();
    assert_eq!(callers.len(), 2);
    assert_ne!(callers[0], callers[1], "each caller is billed as itself");
    tokio::time::sleep_until(held.finish.into()).await;

    // Now theirs is busy and ours idle, which only we can use.
    partner.occupy(MODEL, 400).expect("idle");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = ours.served();
    let events = us.call(MODEL, &request()).await.expect("ours");
    assert_eq!(answered_by(&events), "ours");
    let events = them.call(MODEL, &request()).await.expect("queues");
    assert_eq!(answered_by(&events), "partner");
    assert_eq!(ours.served(), before + 1, "our site served only us");
}

/// Our idle site reads slowly and the partner's reads fast. A long prompt
/// goes to the partner when what it saves there exceeds the price, and stays
/// with us when it does not or when no price is set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_prompt_goes_to_a_partner_that_is_worth_its_price() {
    let mut specs = vec![site("ours", 2, 4), site("partner", 2, 4)];
    specs[1].partner = true;
    specs[1].tokens_per_sec = 400;
    let federation = Federation::stand_up(specs, 1, true)
        .await
        .expect("stand up");
    let ingress = &federation.ingresses[0];
    ingress.call(MODEL, &request()).await.expect("call");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let ms = Duration::from_millis;
    for (conversation, price, tokens_in, expected) in [
        (1, None, 4_000, "ours"),
        (2, Some(ms(200)), 4_000, "partner"),
        (3, Some(ms(200)), 100, "ours"),
        (4, Some(ms(5_000)), 4_000, "ours"),
    ] {
        *ingress.partner_charge.lock() = price;
        let request = InferRequest {
            tokens_in,
            tokens_out: 8,
            conversation: Some(conversation),
            body: None,
        };
        let outcome = ingress.infer(MODEL, &request, 1, Duration::ZERO).await;
        let site = outcome.expect("answered").site;
        assert_eq!(site.as_deref(), Some(expected), "{price:?} {tokens_in}");
        // Both idle again.
        tokio::time::sleep(ms(500)).await;
    }
}

/// The site that holds a conversation is too busy to be ready. The follow-up
/// waits there while the other site is busy too, and leaves once that one is
/// idle. Without insisting it leaves at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conversation_leaves_a_site_that_is_not_ready_only_for_an_idle_one() {
    let ms = Duration::from_millis;
    for (insists, other_busy, stays) in [
        (true, true, true),
        (true, false, false),
        (false, true, false),
    ] {
        let federation = Federation::stand_up(vec![site("a", 1, 4), site("b", 1, 4)], 1, true)
            .await
            .expect("stand up");
        let ingress = &federation.ingresses[0];
        ingress.insists.store(insists, Ordering::Relaxed);
        let turn = InferRequest {
            tokens_in: 1_600,
            tokens_out: 8,
            conversation: Some(1),
            body: None,
        };
        let ask = || async {
            let outcome = ingress.infer(MODEL, &turn, 1, Duration::ZERO).await;
            outcome.expect("answered").site.expect("served")
        };
        let home = ask().await;
        tokio::time::sleep(ms(300)).await;
        for site in &federation.sites {
            // 3 s: past the two-second bound. 1 s: ready, with a wait.
            let tokens = if site.spec().name == home { 300 } else { 100 };
            if site.spec().name == home || other_busy {
                site.occupy(MODEL, tokens).expect("idle");
            }
        }
        tokio::time::sleep(ms(300)).await;
        assert_eq!(ask().await == home, stays, "{insists} {other_busy}");
    }
}

/// A site shuts down with a request in its queue. No token was sent, so the
/// ingress places the request again and the user sees only a delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_request_moves_on_when_its_site_shuts_down() {
    let ms = Duration::from_millis;
    for (attempts, served_by) in [(1, None), (3, Some("b"))] {
        let federation = Federation::stand_up(vec![site("a", 1, 4), site("b", 1, 4)], 1, true)
            .await
            .expect("stand up");
        // 1 s of work at a, 1.6 s at b: the request queues at a.
        federation.sites[0].occupy(MODEL, 100).expect("idle");
        federation.sites[1].occupy(MODEL, 160).expect("idle");
        tokio::time::sleep(ms(300)).await;
        let request = InferRequest {
            tokens_in: 1,
            tokens_out: 8,
            conversation: None,
            body: None,
        };
        let stop = async {
            tokio::time::sleep(ms(300)).await;
            assert_eq!(federation.sites[0].scheduler().peak_waiting(), 1);
            let a = federation.sites[0].node().node();
            net::adapter::Adapter::shutdown(a.as_ref()).await
        };
        let ask = federation.ingresses[0].infer(MODEL, &request, attempts, ms(50));
        let (stopped, outcome) = tokio::join!(stop, ask);
        stopped.expect("shut down");
        assert_eq!(
            outcome.ok().and_then(|outcome| outcome.site).as_deref(),
            served_by
        );
    }
}

/// A slow site next door and a fast one 100 ms away, both idle. A long prompt
/// travels, because the fast site has it read a second sooner. A short one
/// stays, because the trip costs more than it saves. Without placing, distance
/// decides and both stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_prompt_travels_to_a_faster_reader_and_a_short_one_stays() {
    let mut specs = vec![site("slow", 2, 4), site("fast", 2, 4)];
    specs[0].region = "here";
    specs[1].tokens_per_sec = 400;
    let apart = Duration::from_millis(100);
    let federation = Federation::stand_up_apart(specs, &["here"], apart, true)
        .await
        .expect("stand up");
    let ingress = &federation.ingresses[0];
    let near_first = [federation.sites[0].node_id(), federation.sites[1].node_id()];
    for (conversation, places, tokens_in, expected) in [
        (1, true, 4_000, "fast"),
        (2, true, 100, "slow"),
        (3, false, 4_000, "slow"),
    ] {
        // Both idle again.
        until_ranked(&federation, &near_first).await;
        ingress.places_by_reading.store(places, Ordering::Relaxed);
        let request = InferRequest {
            tokens_in,
            tokens_out: 8,
            conversation: Some(conversation),
            body: None,
        };
        let outcome = ingress.infer(MODEL, &request, 1, Duration::ZERO).await;
        let site = outcome.expect("answered").site;
        assert_eq!(site.as_deref(), Some(expected), "{tokens_in} {places}");
    }
}

/// A conversation goes back to the site that has it cached, past an idle site
/// that call order or readiness would have chosen, and leaves once the wait
/// there costs more than reading the prompt again. Without the preference the
/// follow-up goes to the idle site.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conversation_returns_to_its_site_until_the_wait_costs_more() {
    let federation = Federation::stand_up(vec![site("a", 1, 4), site("b", 1, 4)], 1, true)
        .await
        .expect("stand up");
    let ingress = &federation.ingresses[0];
    // 3,000 tokens: worth one second to the ingress, and 1.2 s at a site.
    let turn = |tokens_in| InferRequest {
        tokens_in,
        tokens_out: 8,
        conversation: Some(7),
        body: None,
    };
    let ask = |request: InferRequest| async move {
        let started = Instant::now();
        let outcome = ingress
            .infer(MODEL, &request, 1, Duration::ZERO)
            .await
            .expect("answered");
        assert!(outcome.first_token.is_some_and(|t| t <= started.elapsed()));
        (outcome.site.expect("served"), outcome.first_token.unwrap())
    };
    let (home, first) = ask(turn(3_000)).await;
    assert!(first >= Duration::from_secs(1), "nothing cached: {first:?}");
    let of = |name: &str| federation.sites.iter().find(|s| s.spec().name == name);
    let home_site = of(&home).expect("a site");
    let other = federation.sites.iter().find(|s| s.spec().name != home);
    let other = other.expect("two sites");

    // 0.5 s of work at home, less than the prompt is worth.
    home_site.occupy(MODEL, 48).expect("room");
    until_ranked(&federation, &[other.node_id(), home_site.node_id()]).await;
    let (site, first) = ask(turn(3_100)).await;
    assert_eq!(site, home, "the cache is worth the wait");
    assert!(first < Duration::from_secs(1), "and was used: {first:?}");

    // 1.8 s of work, more than it is worth. The rank does not change with it,
    // so there is nothing to wait for but the update, 50 ms at most apart.
    home_site.occupy(MODEL, 178).expect("room");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (site, _) = ask(turn(3_200)).await;
    assert_eq!(site, other.spec().name, "the wait costs more");

    // The control: back at the other site now, and told not to prefer it.
    ingress.prefers_home.store(false, Ordering::Relaxed);
    until_ranked_first(&federation, home_site.node_id(), || {
        other.occupy(MODEL, 48);
    })
    .await;
    let (site, _) = ask(turn(3_300)).await;
    assert_eq!(site, home, "without the preference readiness decides");
}

/// Keep `busy` occupied until the first ingress ranks `wanted` first.
async fn until_ranked_first(federation: &Federation, wanted: u64, occupy: impl Fn()) {
    let deadline = Instant::now() + SETTLE;
    loop {
        occupy();
        tokio::time::sleep(Duration::from_millis(100)).await;
        if federation.ingresses[0]
            .ranked(MODEL)
            .expect("ranked")
            .first()
            == Some(&wanted)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{wanted:x} was never ranked first"
        );
    }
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

/// A site takes a model down under traffic and brings it back. The other site
/// is full, so requests keep trying this one until its service is gone: they
/// may be told that everything is busy, and never fail.
///
/// Traffic runs only around the withdrawal. A test build checks credentials
/// slowly, about 60 calls a second on a small CI machine, and every request here
/// may call five times: three times the traffic took minutes to answer there.
///
/// RED against returning the refusal of a service that is already gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_withdrawn_model_fails_no_request_and_can_return() {
    let specs = vec![site("a", 32, 8), site("b", 1, 0)];
    let federation = Federation::stand_up(specs, 1, true).await.unwrap();
    let ingress = &federation.ingresses[0];
    federation.sites[1].occupy(MODEL, 6_000);
    let traffic = async {
        let mut calls = Vec::new();
        for turn in 0..100u32 {
            calls.push(async move {
                tokio::time::sleep(Duration::from_millis(4) * turn).await;
                ingress
                    .infer(MODEL, &request(), 5, Duration::from_millis(20))
                    .await
                    .map_err(|error| error.to_string())
            });
        }
        futures::future::join_all(calls).await
    };
    let swap = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        federation.sites[0].withdraw(MODEL).await.unwrap();
    };
    let (answers, ()) = tokio::join!(traffic, swap);
    let served = answers
        .into_iter()
        .filter(|answer| answer.as_ref().expect("no request fails").site.is_some());
    assert!(served.count() > 0);

    let back = federation.offer(&federation.sites[0], MODEL).await;
    back.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let served = ingress.infer(MODEL, &request(), 1, Duration::ZERO).await;
        if served.is_ok_and(|outcome| outcome.site.as_deref() == Some("a")) {
            break;
        }
        assert!(Instant::now() < deadline, "the model never came back");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The first call to a site that was prepared takes one round trip, like every
/// call after it. Unprepared, it takes a second one to subscribe to replies.
///
/// RED against a `prepare` that leaves the subscription to the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_first_call_takes_one_round_trip() {
    let apart = Duration::from_millis(400);
    let federation = Federation::stand_up_apart(vec![site("a", 1, 8)], &["far"], apart, true)
        .await
        .unwrap();
    let ingress = &federation.ingresses[0];
    let begun = Instant::now();
    while ingress.prepare(MODEL).await.unwrap_or(0) < 1 {
        assert!(begun.elapsed() < SETTLE, "the site was never prepared");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let begun = Instant::now();
    ingress.call(MODEL, &request()).await.expect("call");
    let took = begun.elapsed();
    assert!(took >= apart, "{took:?}");
    assert!(took < apart * 7 / 4, "{took:?} is a second round trip");
}

/// A site that is killed and comes back is judged by its new load at once, not
/// at the next renewal of the ingress's subscriptions 15 s later.
///
/// RED against a new session that leaves the subscriptions as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_site_is_seen_again_at_once() {
    see_a_restarted_site_again(Duration::from_millis(10)).await;
}

/// So is one that is far away.
///
/// RED against asking only peers less than 250 ms away whether they are still
/// there: the ingress noticed the restart after 17 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_site_far_away_is_seen_again_at_once() {
    see_a_restarted_site_again(Duration::from_millis(300)).await;
}

async fn see_a_restarted_site_again(apart: Duration) {
    let specs = vec![site("a", 1, 8), site("b", 1, 8)];
    // The site returns at the far end of its link, as at a fixed address.
    let mut federation = Federation::stand_up_apart(specs, &["far"], apart, true)
        .await
        .unwrap();
    // 60 s of work, so not ready. It is gone after the restart.
    federation.sites[0].occupy(MODEL, 6_000);
    let (a, b) = (federation.sites[0].node_id(), federation.sites[1].node_id());
    until_ranked(&federation, &[b]).await;

    drop(federation.sites.remove(0));
    let back = federation.bring_up(site("a", 1, 8)).await.unwrap();
    assert_eq!(back.node_id(), a, "the same node");
    let begun = Instant::now();
    while !federation.ingresses[0].ranked(MODEL).unwrap().contains(&a) {
        // Usually 4 s, and a lost packet adds one or two. The renewal is at 15 s.
        assert!(begun.elapsed() < Duration::from_secs(10), "still not seen");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// An ingress sees the load of every model at every site of a large fleet:
/// more models than 64, and more pairs than 256, which were once the limits.
#[tokio::test(flavor = "multi_thread")]
async fn an_ingress_sees_every_model_of_a_large_fleet() {
    const MODELS: usize = 90;
    let models: Vec<ModelSpec> = (0..MODELS)
        .map(|i| ModelSpec {
            name: Box::leak(format!("m{i}").into_boxed_str()),
            cold: None,
        })
        .collect();
    let specs = ["a", "b", "c"].map(|name| {
        let mut spec = site(name, 1, 1);
        spec.pool_per_model = true;
        spec.models = models.clone();
        (spec, None)
    });
    let sites = specs.len();
    let federation = Federation::assemble(specs.into(), &[""], Duration::ZERO, true)
        .await
        .unwrap();
    let ingress = &federation.ingresses[0];
    for model in &models {
        ingress.watch(model.name).unwrap();
    }
    let begun = Instant::now();
    loop {
        let seen: usize = models.iter().map(|m| ingress.seen(m.name)).sum();
        if seen == sites * MODELS {
            break;
        }
        assert!(
            begun.elapsed() < Duration::from_secs(20),
            "sees {seen} of {}",
            sites * MODELS
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A change in a pool that many models share reaches the ingress for every
/// one of them, under a few signatures and not one for each model.
#[tokio::test(flavor = "multi_thread")]
async fn models_that_share_a_pool_share_its_updates() {
    let models: Vec<ModelSpec> = (0..24)
        .map(|i| ModelSpec {
            name: Box::leak(format!("m{i}").into_boxed_str()),
            cold: None,
        })
        .collect();
    let mut spec = site("a", 1, 8);
    spec.models = models.clone();
    let federation = Federation::assemble(vec![(spec, None)], &[""], Duration::ZERO, true)
        .await
        .unwrap();
    let ingress = &federation.ingresses[0];
    for model in &models {
        ingress.watch(model.name).unwrap();
    }
    let wait_for = |ready: usize| {
        let models = &models;
        async move {
            let begun = Instant::now();
            while models.iter().map(|m| ingress.seen(m.name)).sum::<usize>() != ready {
                assert!(begun.elapsed() < Duration::from_secs(20), "not {ready}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    wait_for(models.len()).await;
    // Let the schedules fall into step.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let site = &federation.sites[0];
    let before = (site.readiness_signed(), site.signatures());
    let answer = ingress.infer("m3", &request(), 1, Duration::ZERO).await;
    assert!(answer.unwrap().first_token.is_some());
    tokio::time::sleep(Duration::from_secs(2)).await;
    let updates = site.readiness_signed() - before.0;
    let signatures = site.signatures() - before.1;
    assert!(updates >= 48, "{updates} updates");
    assert!(
        signatures * 4 <= updates,
        "{signatures} signatures for {updates} updates"
    );
    wait_for(models.len()).await;
}

/// With the model cold everywhere, a request loads it where that is quickest,
/// and the next one, from another ingress, waits for that copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_cold_model_is_loaded_where_that_is_quickest_and_only_once() {
    // Both ways round, so that no fixed order passes.
    for quick in [0, 1] {
        let specs = [0, 1].map(|index| {
            let mut spec = site(["a", "b"][index], 4, 4);
            let load = if index == quick { 4 } else { 9 };
            spec.models[0].cold = Some(Duration::from_secs(load));
            (spec, None)
        });
        let federation = Federation::assemble(specs.into(), &["", ""], Duration::ZERO, true)
            .await
            .unwrap();
        for ingress in &federation.ingresses {
            ingress.watch(MODEL).unwrap();
        }
        // Both say they are not ready, and when they could be.
        let begun = Instant::now();
        while federation.ingresses.iter().any(|i| i.seen(MODEL) < 2) {
            assert!(begun.elapsed() < SETTLE, "not both seen");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let ask = |ingress: usize| {
            let ingress = &federation.ingresses[ingress];
            async move {
                let request = request();
                let answer = ingress.infer(MODEL, &request, 1, Duration::ZERO).await;
                answer.unwrap().site.expect("answered")
            }
        };
        let second = async {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            ask(1).await
        };
        let name = ["a", "b"][quick];
        let answers = tokio::join!(ask(0), second);
        assert_eq!(answers, (name.to_string(), name.to_string()));
    }
}

/// Two ingresses that pick the same idle site at the same moment: the second
/// request is turned away on arrival and served by the other site at once,
/// not queued behind the first.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_would_wait_longer_than_expected_goes_elsewhere() {
    // Both want the one that reads a long prompt faster.
    let mut fast = site("a", 1, 4);
    fast.tokens_per_sec *= 4;
    let sites = vec![(fast, None), (site("b", 1, 4), None)];
    let apart = Duration::from_millis(40);
    let federation = Federation::stand_up_with(sites, &["x", "y"], apart, true)
        .await
        .unwrap();
    let ask = |ingress: usize, conversation: u64| {
        let ingress = &federation.ingresses[ingress];
        async move {
            let mut request = request();
            request.tokens_in = 2_000;
            request.tokens_out = 100;
            request.conversation = Some(conversation);
            let answer = ingress.infer(MODEL, &request, 3, Duration::ZERO).await;
            answer.unwrap()
        }
    };
    let moved = || -> u64 {
        let each = federation.ingresses.iter();
        each.map(|i| i.moved_on.load(Ordering::Relaxed)).sum()
    };
    for round in 0..12 {
        let (one, other) = tokio::join!(ask(0, 2 * round), ask(1, 2 * round + 1));
        for outcome in [&one, &other] {
            let waited = outcome.waited;
            assert!(waited < Duration::from_millis(200), "{round}: {waited:?}");
        }
        assert_ne!(one.site, other.site, "{round}");
        // On a slow machine the second may hear of the first in time.
        if moved() > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    panic!("they never picked the same site");
}
