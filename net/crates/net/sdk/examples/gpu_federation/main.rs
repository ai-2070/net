// SPDX-License-Identifier: MIT OR Apache-2.0
//! GPU federation for inference, measured.
//!
//! Six sites in two regions each front a simulated GPU cluster. One ingress
//! per region takes user requests, as a serverless endpoint would hand them
//! over, and streams the answer back from whichever site the mesh picks. The
//! same requests are replayed under three policies:
//!
//! 1. **spread**: sensing off. A call compares two random sites by how many
//!    calls this ingress has open there.
//! 2. **sensed, 2 s**: sites publish readiness and an estimated wait, and call
//!    themselves ready for as long as a caller's default bound allows.
//! 3. **sensed, short**: the same, but a site stops being ready as soon as
//!    requests start to queue, so its estimate is lost when all sites are busy.
//!
//! ```text
//! cargo run -p net-mesh-sdk --features net,cortex --example gpu_federation
//! cargo run ... --example gpu_federation -- --seed 2 --seconds 10 --ready-ms 50
//! cargo run ... --example gpu_federation -- --uniform
//! cargo run ... --example gpu_federation -- --apart-ms 80
//! cargo run ... --example gpu_federation -- --chat --seconds 20
//! ```
//!
//! `--chat` replays conversations instead of single requests: every turn repeats
//! the earlier ones, and a site that still holds a conversation reads only what
//! is new. Its arms add one thing at a time: sensing, a preference for the site
//! a conversation last ran on, and placing a new conversation on the idle site
//! that reads its prompt first, and staying with a site that is too busy to be
//! ready. `--load 140` is where the last one starts to matter.
//!
//! `--fleet 20x50` measures instead what it costs to watch 20 sites with 50
//! models each, `--pool-per-model` with GPUs of its own for every model:
//!
//! ```text
//! cargo run --release ... --example gpu_federation -- --fleet 20x50 --pool-per-model
//! ```
//!
//! `--processes` gives every node of the fleet a process of its own, as in
//! production, and also times how long a site that is killed and restarted
//! takes to be seen again. `--apart-ms 40 --loss 100` puts 40 ms between the
//! nodes and loses 1% of the datagrams (`--loss` is in ten thousandths).
//!
//! With `--busy 80` it measures how often several ingresses pick the same site
//! at once, at 80% of what the fleet can do:
//!
//! ```text
//! cargo run --release ... --example gpu_federation -- --fleet 10x1 --busy 80 --apart-ms 40
//! ```
//!
//! `model/model.py` runs the same federation in virtual time, for trying a
//! policy over hundreds of seeds.
//!
//! `--uniform` makes the six sites identical and fully warm, which is the best
//! case for the spread. The run takes about 40 seconds. The seed fixes the requests; timings still
//! vary a little from run to run. Everything shares one machine; `--apart-ms`
//! sets the round trip between an ingress and the sites of the other region.

// `tests/gpu_federation.rs` drives the parts this binary does not.
#[allow(dead_code)]
mod federation;
mod fleet;
mod processes;

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use federation::{Error, Federation, InferRequest, ModelSpec, Outcome, SiteSpec};
use net_sdk::capabilities::{CapacityQuery, GroupBy, TagMatcher};
use net_sdk::gang::{
    CapabilityFilter, CapabilityQuery, MatchCriteria, NumericFilter, SelectionPolicy,
};
use net_sdk::sensing::DEFAULT_PROVIDER_START_WITHIN;

const MODELS: [&str; 2] = ["small", "large"];
/// How often an ingress places a request again after `Busy`.
const ATTEMPTS: u32 = 5;
const BACKOFF: Duration = Duration::from_millis(50);

struct Args {
    seed: u64,
    seconds: u64,
    ready: Duration,
    uniform: bool,
    apart: Duration,
    chat: bool,
    /// Load of `--chat`, in percent of three conversations a second.
    load: u64,
    /// Datagrams lost between regions, in ten thousand.
    loss: u64,
    fleet: Option<fleet::Fleet>,
    pool_per_model: bool,
    processes: bool,
    busy: Option<u64>,
}

fn parse_args() -> Result<Args, Error> {
    let mut args = Args {
        seed: 1,
        seconds: 10,
        ready: Duration::from_millis(50),
        uniform: false,
        apart: Duration::ZERO,
        chat: false,
        load: 100,
        loss: 0,
        fleet: None,
        pool_per_model: false,
        processes: false,
        busy: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        match flag.as_str() {
            "--uniform" => {
                args.uniform = true;
                continue;
            }
            "--chat" => {
                args.chat = true;
                continue;
            }
            "--pool-per-model" => {
                args.pool_per_model = true;
                continue;
            }
            "--processes" => {
                args.processes = true;
                continue;
            }
            "--fleet" => {
                let size = it.next().ok_or("--fleet needs a size")?;
                args.fleet = Some(fleet::Fleet::parse(&size)?);
                continue;
            }
            _ => {}
        }
        let value: u64 = it
            .next()
            .ok_or_else(|| format!("{flag} needs a value"))?
            .parse()?;
        match flag.as_str() {
            "--seed" => args.seed = value,
            "--load" => args.load = value.max(1),
            "--busy" => args.busy = Some(value),
            "--loss" => args.loss = value,
            "--seconds" => args.seconds = value.max(1),
            "--apart-ms" => args.apart = Duration::from_millis(value),
            "--ready-ms" => args.ready = Duration::from_millis(value),
            _ => return Err(format!("unknown flag {flag}").into()),
        }
    }
    Ok(args)
}

/// Sites differ in size, speed and models, as real fleets do. `uniform` gives
/// every site about the same share of the same total instead.
fn sites(ready_within: Duration, uniform: bool) -> Vec<SiteSpec> {
    let warm = |name| ModelSpec { name, cold: None };
    let site = |name, region, gpu, slots, tokens_per_sec, models| SiteSpec {
        name,
        region,
        partner: false,
        pool_per_model: false,
        gpu,
        slots,
        tokens_per_sec,
        queue: slots,
        ready_within,
        models,
    };
    let [small, large] = MODELS;
    if uniform {
        return [
            ("us-a", "us"),
            ("us-b", "us"),
            ("us-c", "us"),
            ("eu-a", "eu"),
            ("eu-b", "eu"),
            ("eu-c", "eu"),
        ]
        .into_iter()
        .map(|(name, region)| site(name, region, "H100", 5, 135, vec![warm(small), warm(large)]))
        .collect();
    }
    let cold = ModelSpec {
        name: large,
        cold: Some(Duration::from_secs(3)),
    };
    vec![
        site("us-a", "us", "H200", 8, 200, vec![warm(small), warm(large)]),
        site("us-b", "us", "H100", 4, 120, vec![warm(small)]),
        site("us-c", "us", "A100", 2, 60, vec![warm(small)]),
        site("eu-a", "eu", "H200", 6, 200, vec![warm(small), warm(large)]),
        site("eu-b", "eu", "H100", 4, 120, vec![warm(small), cold]),
        site("eu-c", "eu", "A100", 3, 60, vec![warm(small)]),
    ]
}

/// The turns that follow a conversation's first request.
struct Turns {
    /// `(think time, new prompt tokens, answer tokens)`.
    next: Vec<(Duration, u32, u32)>,
}

struct Arrival {
    turns: Turns,
    at: Duration,
    ingress: usize,
    model: &'static str,
    request: InferRequest,
}

/// Open-loop arrivals: 25 a second, 45 a second in the middle third. The sites
/// can serve about 50 a second when the work is spread to fit them.
fn arrivals(seed: u64, seconds: u64) -> Vec<Arrival> {
    let mut rng = StdRng::seed_from_u64(seed);
    let total = seconds as f64;
    let mut at = 0.0_f64;
    let mut arrivals = Vec::new();
    loop {
        let burst = at >= total / 3.0 && at < total * 2.0 / 3.0;
        let rate = if burst { 45.0 } else { 25.0 };
        at += -(1.0 - rng.random_range(0.0..1.0_f64)).ln() / rate;
        if at >= total {
            return arrivals;
        }
        arrivals.push(Arrival {
            turns: Turns { next: Vec::new() },
            at: Duration::from_secs_f64(at),
            // Two users in three are near the first region.
            ingress: usize::from(rng.random_range(0..3) == 0),
            model: MODELS[usize::from(rng.random_range(0..4) == 0)],
            request: InferRequest {
                tokens_in: rng.random_range(16..512),
                tokens_out: rng.random_range(32..=128),
                conversation: None,
                body: None,
            },
        });
    }
}

/// Three conversations a second at a `load` of 100: three chats to one agent session. A chat
/// starts short and waits for its reader. An agent starts with a long context
/// and answers at once.
fn conversations(seed: u64, seconds: u64, load: u64) -> Vec<Arrival> {
    let mut rng = StdRng::seed_from_u64(seed);
    let wait = |rng: &mut StdRng, mean: f64| {
        Duration::from_secs_f64(-(1.0 - rng.random_range(0.0..1.0_f64)).ln() * mean)
    };
    let mut at = Duration::ZERO;
    let mut arrivals = Vec::new();
    loop {
        at += wait(&mut rng, 100.0 / (3 * load) as f64);
        if at.as_secs() >= seconds {
            return arrivals;
        }
        let agent = rng.random_range(0..4) == 0;
        let (first, turns, think) = if agent {
            (6_000..24_000, 5..15, 0.5)
        } else {
            (200..2_000, 2..9, 4.0)
        };
        let next = (0..rng.random_range(turns))
            .map(|_| {
                (
                    wait(&mut rng, think),
                    rng.random_range(20..300),
                    rng.random_range(32..=128),
                )
            })
            .collect();
        arrivals.push(Arrival {
            turns: Turns { next },
            at,
            ingress: usize::from(rng.random_range(0..3) == 0),
            model: MODELS[usize::from(rng.random_range(0..4) == 0)],
            request: InferRequest {
                tokens_in: rng.random_range(first),
                tokens_out: rng.random_range(32..=128),
                conversation: Some(arrivals.len() as u64),
                body: None,
            },
        });
    }
}

/// One answered request, for [`Report::explain`].
struct Sample {
    outcome: Outcome,
    /// 0 for a conversation's first request.
    turn: usize,
    /// Tokens the previous turns do not hold.
    new_tokens: u32,
    tokens_in: u32,
    ingress: usize,
    model: &'static str,
}

struct Report {
    samples: Vec<Sample>,
    arm: String,
    /// Sorted times to first token of the answered requests.
    first_token: Vec<Duration>,
    unanswered: usize,
    busy: u32,
    readiness_signed: u64,
    served: BTreeMap<&'static str, (u64, usize)>,
}

impl Report {
    /// Where the slowest twentieth spent its time, against the least each
    /// request could have taken on an idle fleet with its conversation cached
    /// at the best site.
    fn explain(&self, sites: &[SiteSpec], regions: &[&str], apart: Duration) {
        let reading = |tokens: u32, site: &SiteSpec| {
            Duration::from_secs_f64(f64::from(tokens) / f64::from(site.prompt_tokens_per_sec()))
        };
        let trip = |site: &SiteSpec, ingress: usize| {
            if site.region == regions[ingress] {
                Duration::ZERO
            } else {
                apart
            }
        };
        // `[total, least, trip, queue, reading, rest]`
        let mut rows: Vec<(&Sample, &str, [Duration; 6])> = Vec::new();
        for sample in &self.samples {
            let (Some(total), Some(name)) = (sample.outcome.first_token, &sample.outcome.site)
            else {
                continue;
            };
            let Some(site) = sites.iter().find(|site| site.name == name) else {
                continue;
            };
            let least = sites
                .iter()
                .filter(|site| site.models.iter().any(|m| m.name == sample.model))
                .map(|site| trip(site, sample.ingress) + reading(sample.new_tokens, site))
                .min()
                .unwrap_or_default();
            let trip = trip(site, sample.ingress);
            let queue = sample.outcome.waited;
            let read = reading(sample.tokens_in - sample.outcome.cached, site);
            let rest = total.saturating_sub(trip + queue + read);
            rows.push((sample, site.name, [total, least, trip, queue, read, rest]));
        }
        rows.sort_by_key(|(_, _, times)| std::cmp::Reverse(times[0]));
        rows.truncate(rows.len().div_ceil(20));
        println!(
            "\n  {}: the slowest {} answers, in ms",
            self.arm,
            rows.len()
        );
        println!(
            "  {:<16} {:>5} {:>7} {:>7} {:>6} {:>7} {:>7} {:>6}",
            "", "count", "total", "least", "trip", "queue", "reading", "rest"
        );
        let print = |label: String, count: usize, times: [u128; 6]| {
            let [total, least, trip, queue, read, rest] = times;
            println!(
                "  {label:<16} {count:>5} {total:>7} {least:>7} {trip:>6} {queue:>7} {read:>7} {rest:>6}"
            );
        };
        for (label, first) in [("new", true), ("returning", false)] {
            let group: Vec<_> = rows.iter().filter(|r| (r.0.turn == 0) == first).collect();
            if group.is_empty() {
                continue;
            }
            let mean = std::array::from_fn(|i| {
                group.iter().map(|r| r.2[i].as_millis()).sum::<u128>() / group.len() as u128
            });
            print(label.to_string(), group.len(), mean);
        }
        for (sample, site, times) in rows.iter().take(8) {
            let label = format!("{site} {} #{}", sample.model, sample.turn);
            print(
                label,
                sample.tokens_in as usize,
                times.map(|t| t.as_millis()),
            );
        }
    }

    fn percentile(&self, p: f64) -> String {
        let last = self.first_token.len().saturating_sub(1);
        match self.first_token.get((last as f64 * p).round() as usize) {
            Some(value) => format!("{} ms", value.as_millis()),
            None => "-".to_string(),
        }
    }
}

async fn run(
    arm: String,
    federation: Arc<Federation>,
    load: Vec<Arrival>,
) -> Result<Report, Error> {
    let started = tokio::time::Instant::now();
    let signed = || {
        federation
            .sites
            .iter()
            .map(|s| s.readiness_signed())
            .sum::<u64>()
    };
    let signed_before = signed();
    let mut calls = tokio::task::JoinSet::new();
    for arrival in load {
        let federation = federation.clone();
        calls.spawn(async move {
            tokio::time::sleep_until(started + arrival.at).await;
            let ingress = &federation.ingresses[arrival.ingress];
            let mut request = arrival.request;
            let ask = |request| async move {
                ingress
                    .infer(arrival.model, &request, ATTEMPTS, BACKOFF)
                    .await
            };
            let sample = |outcome, turn, new_tokens, tokens_in| Sample {
                outcome,
                turn,
                new_tokens,
                tokens_in,
                ingress: arrival.ingress,
                model: arrival.model,
            };
            let first = ask(request.clone()).await?;
            let mut outcomes = vec![sample(first, 0, request.tokens_in, request.tokens_in)];
            for (turn, (think, new, answer)) in arrival.turns.next.into_iter().enumerate() {
                tokio::time::sleep(think).await;
                request.tokens_in += request.tokens_out + new;
                request.tokens_out = answer;
                let outcome = ask(request.clone()).await?;
                outcomes.push(sample(outcome, turn + 1, new, request.tokens_in));
            }
            Ok::<_, Error>(outcomes)
        });
    }
    let mut samples: Vec<Sample> = Vec::new();
    while let Some(outcome) = calls.join_next().await {
        samples.extend(outcome??);
    }
    let outcomes: Vec<&Outcome> = samples.iter().map(|sample| &sample.outcome).collect();
    let mut first_token: Vec<Duration> = outcomes.iter().filter_map(|o| o.first_token).collect();
    first_token.sort();
    Ok(Report {
        arm,
        unanswered: outcomes.len() - first_token.len(),
        first_token,
        busy: outcomes.iter().map(|o| o.busy).sum(),
        readiness_signed: signed() - signed_before,
        served: federation
            .sites
            .iter()
            .map(|s| (s.spec().name, (s.served(), s.scheduler().peak_waiting())))
            .collect(),
        samples,
    })
}

/// What an operator sees from one ingress, without asking any site.
fn print_capacity(federation: &Federation) {
    let ingress = federation.ingresses[0].node();
    println!("\nCapacity by region, from the public announcements:");
    for model in MODELS {
        let rows = ingress.capability_capacity_ranking(
            CapacityQuery {
                matcher: Some(TagMatcher::Exact {
                    value: format!("model:{model}"),
                }),
                group_by: GroupBy::Region,
                sum_axis_key: Some("hardware.limits.max_concurrent_requests".into()),
                ..CapacityQuery::default()
            },
            |_| None,
        );
        for row in rows {
            println!(
                "  {model:<6} {:<3} {} sites, {} request slots",
                row.bucket,
                row.available,
                row.summed_capacity.unwrap_or(0)
            );
        }
    }
}

/// The GPU pools behind one model, by the load each site last published.
/// A view for operators and batch schedulers; request routing does not use it.
fn print_pools(federation: &Federation) {
    for model in MODELS {
        let pools = federation.ingresses[0]
            .node()
            .match_islands(&MatchCriteria {
                capability: CapabilityQuery::Composite(CapabilityFilter {
                    tags_all: vec![format!("model:{model}")],
                    ..CapabilityFilter::default()
                }),
                numeric: NumericFilter::default(),
                selection: SelectionPolicy::LeastLoaded,
                prefer_capability: None,
            });
        // Each site publishes one pool, named by its node id.
        let names: Vec<&str> = pools
            .iter()
            .filter_map(|id| federation.sites.iter().find(|s| s.node_id() == *id))
            .map(|s| s.spec().name)
            .collect();
        println!(
            "  pools for {model}, least loaded first: {}",
            names.join(" ")
        );
    }
}

fn print_usage(federation: &Federation) {
    println!("\nUsage handed to the provider's billing:");
    for site in &federation.sites {
        let mut by_model: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new();
        for record in site.usage() {
            let total = by_model.entry(record.model).or_default();
            total.0 += 1;
            total.1 += u64::from(record.tokens_in);
            total.2 += u64::from(record.tokens_out);
        }
        for (model, (requests, tokens_in, tokens_out)) in by_model {
            println!(
                "  {:<5} {model:<6} {requests:>4} requests {tokens_in:>7} in {tokens_out:>6} out",
                site.spec().name
            );
        }
    }
}

/// `--chat`: what remembering a conversation's site is worth.
async fn chat(args: &Args) -> Result<(), Error> {
    println!(
        "seed {}: {} conversations started over {} s, replayed per arm\n",
        args.seed,
        conversations(args.seed, args.seconds, args.load).len(),
        args.seconds
    );
    println!(
        "  {:<22} {:>9} {:>9} {:>9} {:>8} {:>11} {:>6}",
        "arm", "p50", "p95", "p99", "answers", "unanswered", "busy"
    );
    // The arms run side by side, each on a federation of its own: they mostly
    // sleep, and one after the other would take four times as long.
    let mut arms = Vec::new();
    for (arm, sensing, prefers_home, places_by_reading, insists, checks) in [
        ("spread", false, false, false, false, false),
        ("sensed", true, false, false, false, false),
        ("+ prefers home", true, true, false, false, false),
        ("+ places by reading", true, true, true, false, false),
        ("+ insists on home", true, true, true, true, false),
        ("+ checks on arrival", true, true, true, true, true),
    ] {
        let sites = sites(DEFAULT_PROVIDER_START_WITHIN, args.uniform);
        let federation =
            Federation::stand_up_apart(sites, &["us", "eu"], args.apart, sensing).await?;
        federation.lose(args.loss);
        for ingress in &federation.ingresses {
            ingress.prefers_home.store(prefers_home, Ordering::Relaxed);
            ingress.insists.store(insists, Ordering::Relaxed);
            ingress.checks.store(checks, Ordering::Relaxed);
            ingress
                .places_by_reading
                .store(places_by_reading, Ordering::Relaxed);
        }
        let load = conversations(args.seed, args.seconds, args.load);
        arms.push(tokio::spawn(run(
            arm.to_string(),
            Arc::new(federation),
            load,
        )));
    }
    let mut last = None;
    for arm in arms {
        let report = arm.await??;
        println!(
            "  {:<22} {:>9} {:>9} {:>9} {:>8} {:>11} {:>6}",
            report.arm,
            report.percentile(0.50),
            report.percentile(0.95),
            report.percentile(0.99),
            report.first_token.len(),
            report.unanswered,
            report.busy
        );
        last = Some(report);
    }
    if let Some(report) = last {
        let sites = sites(DEFAULT_PROVIDER_START_WITHIN, args.uniform);
        report.explain(&sites, &["us", "eu"], args.apart);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    if std::env::args().nth(1).as_deref() == Some(processes::NODE) {
        return processes::node().await;
    }
    let args = parse_args()?;
    if let Some(mut fleet) = args.fleet {
        fleet.pool_per_model = args.pool_per_model;
        if args.processes {
            return processes::run(&fleet, args.apart, args.loss, args.seed, args.seconds).await;
        }
        if let Some(percent) = args.busy {
            return fleet::busy(&fleet, percent, args.apart, args.seed, args.seconds).await;
        }
        return fleet::run(&fleet, args.apart, args.loss, args.seed, args.seconds).await;
    }
    if args.chat {
        return chat(&args).await;
    }
    let slow = DEFAULT_PROVIDER_START_WITHIN;
    let arms = [
        ("spread".to_string(), slow, false),
        (format!("sensed, {} ms", slow.as_millis()), slow, true),
        (
            format!("sensed, {} ms", args.ready.as_millis()),
            args.ready,
            true,
        ),
    ];
    println!(
        "seed {}: {} requests over {} s, replayed per arm",
        args.seed,
        arrivals(args.seed, args.seconds).len(),
        args.seconds
    );

    let mut reports = Vec::new();
    let last = arms.len() - 1;
    for (index, (arm, ready_within, sensing)) in arms.into_iter().enumerate() {
        // A fresh federation per arm: no arm inherits another's warm models.
        let federation = Arc::new(
            Federation::stand_up_apart(
                sites(ready_within, args.uniform),
                &["us", "eu"],
                args.apart,
                sensing,
            )
            .await?,
        );
        if index == 0 {
            print_capacity(&federation);
        }
        println!("\nrunning: {arm}");
        let load = arrivals(args.seed, args.seconds);
        let replay = run(arm, federation.clone(), load);
        let midway = async {
            tokio::time::sleep(Duration::from_secs(args.seconds) / 2).await;
            if index == last {
                println!("  midway, in the burst:");
                print_pools(&federation);
            }
        };
        let (report, ()) = tokio::join!(replay, midway);
        reports.push(report?);
        if index == last {
            print_usage(&federation);
        }
    }

    println!("\nTime to first token, from arrival:");
    println!(
        "  {:<16} {:>8} {:>8} {:>8} {:>11} {:>6} {:>9}",
        "arm", "p50", "p95", "p99", "unanswered", "busy", "signed"
    );
    for report in &reports {
        println!(
            "  {:<16} {:>8} {:>8} {:>8} {:>11} {:>6} {:>9}",
            report.arm,
            report.percentile(0.50),
            report.percentile(0.95),
            report.percentile(0.99),
            report.unanswered,
            report.busy,
            report.readiness_signed
        );
    }
    println!("\nRequests served / peak queue, per site:");
    for report in &reports {
        let sites: Vec<String> = report
            .served
            .iter()
            .map(|(site, (served, peak))| format!("{site} {served}/{peak}"))
            .collect();
        println!("  {:<16} {}", report.arm, sites.join("  "));
    }
    Ok(())
}
