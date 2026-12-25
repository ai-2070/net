// SPDX-License-Identifier: MIT OR Apache-2.0
//! `--fleet`: how the cost of knowing every site's load grows with the fleet.
//! Every site offers every model, and three ingresses watch all of them.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde::{Deserialize, Serialize};

use crate::federation::{Error, Federation, InferRequest, Ingress, ModelSpec, SiteSpec};
use net_sdk::sensing::DEFAULT_PROVIDER_START_WITHIN;

pub const INGRESSES: usize = 3;
/// How long the ingresses may take to see everything.
pub const PATIENCE: Duration = Duration::from_secs(30);
/// How long the cost of doing nothing is measured.
pub const IDLE: Duration = Duration::from_secs(5);
/// Requests a second for each site.
pub const RATE: usize = 5;
/// Half a second of work each.
const TOKENS: u32 = 50;

pub struct Fleet {
    pub sites: usize,
    pub models: usize,
    pub pool_per_model: bool,
}

impl Fleet {
    /// `SITESxMODELS`.
    pub fn parse(size: &str) -> Result<Self, Error> {
        let (sites, models) = size.split_once('x').ok_or("--fleet takes SITESxMODELS")?;
        let (sites, models) = (sites.parse()?, models.parse()?);
        if sites == 0 || models == 0 {
            return Err("a fleet has sites and models".into());
        }
        Ok(Self {
            sites,
            models,
            pool_per_model: false,
        })
    }

    pub fn model_names(&self) -> Vec<&'static str> {
        (0..self.models).map(|i| name("model", i)).collect()
    }

    /// Site number `index`, offering all of `models`.
    pub fn site(&self, index: usize, models: &[&'static str]) -> SiteSpec {
        SiteSpec {
            name: name("site", index),
            region: "",
            partner: false,
            pool_per_model: self.pool_per_model,
            gpu: "H100",
            slots: if self.pool_per_model { 4 } else { 16 },
            tokens_per_sec: 100,
            queue: 16,
            ready_within: DEFAULT_PROVIDER_START_WITHIN,
            models: models
                .iter()
                .map(|name| ModelSpec { name, cold: None })
                .collect(),
        }
    }

    pub fn describe(&self) -> String {
        let pools = if self.pool_per_model {
            "a pool per model"
        } else {
            "one pool per site"
        };
        format!("{} sites, {} models, {pools}", self.sites, self.models)
    }
}

fn name(kind: &str, i: usize) -> &'static str {
    Box::leak(format!("{kind}-{i:02}").into_boxed_str())
}

/// How the requests of one ingress went.
#[derive(Serialize, Deserialize)]
pub struct Answers {
    /// How long each answer took to begin.
    first: Vec<Duration>,
    busy: usize,
    failed: Vec<String>,
}

impl Answers {
    pub fn print(all: Vec<Self>) {
        let (mut first, mut busy, mut failed) = (Vec::new(), 0, Vec::new());
        for answers in all {
            first.extend(answers.first);
            busy += answers.busy;
            failed.extend(answers.failed);
        }
        first.sort();
        let at = |percent: usize| {
            let wait = first.get((first.len() * percent / 100).min(first.len().max(1) - 1));
            wait.map_or(0, |wait| wait.as_millis())
        };
        println!(
            "  first token   p50 {} ms, p95 {} ms, p99 {} ms; {} answered, {busy} refused, {} failed",
            at(50),
            at(95),
            at(99),
            first.len(),
            failed.len()
        );
        if let Some(error) = failed.first() {
            println!("  first failure {error}");
        }
    }
}

/// Send `requests` through `ingress`, one every `gap`.
pub async fn drive(
    ingress: &Ingress,
    models: &[&str],
    seed: u64,
    requests: usize,
    gap: Duration,
) -> Answers {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut running = Vec::new();
    for index in 0..requests {
        // A few models get most of the requests.
        let skewed = rng.random::<f64>().powi(3) * models.len() as f64;
        let model = models[skewed as usize];
        running.push(async move {
            tokio::time::sleep(gap * index as u32).await;
            let request = InferRequest {
                tokens_in: 100,
                tokens_out: TOKENS,
                conversation: None,
                body: None,
            };
            let answer = ingress.infer(model, &request, 3, Duration::from_millis(50));
            answer.await.map(|outcome| outcome.first_token)
        });
    }
    let mut answers = Answers {
        first: Vec::new(),
        busy: 0,
        failed: Vec::new(),
    };
    for outcome in futures::future::join_all(running).await {
        match outcome {
            Ok(Some(wait)) => answers.first.push(wait),
            Ok(None) => answers.busy += 1,
            Err(error) => answers.failed.push(error.to_string()),
        }
    }
    answers
}

/// Processor time this process has used, where `ps` can tell.
pub fn cpu() -> f64 {
    let pid = std::process::id().to_string();
    let output = std::process::Command::new("ps")
        .args(["-o", "time=", "-p", &pid])
        .output();
    let time = output.map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string());
    time.unwrap_or_default().split(':').fold(0.0, |sum, part| {
        sum * 60.0 + part.parse::<f64>().unwrap_or(0.0)
    })
}

/// Updates, signatures and processor time since the last look.
struct Cost(Instant, u64, u64, f64);

impl Cost {
    fn now(federation: &Federation) -> Self {
        let updates = federation.sites.iter().map(|s| s.readiness_signed()).sum();
        let signatures = federation.sites.iter().map(|s| s.signatures()).sum();
        Self(Instant::now(), updates, signatures, cpu())
    }

    fn since(&self, federation: &Federation) -> String {
        let now = Self::now(federation);
        let seconds = (now.0 - self.0).as_secs_f64();
        let updates = (now.1 - self.1) as f64 / seconds;
        let signatures = (now.2 - self.2) as f64 / seconds;
        let cores = (now.3 - self.3) / seconds;
        format!("{updates:5.0} updates/s, {signatures:4.0} signatures/s, {cores:.2} cores")
    }
}

/// `loss` is datagrams lost in ten thousand on every link, from the first
/// subscription on.
pub async fn run(
    fleet: &Fleet,
    apart: Duration,
    loss: u64,
    seed: u64,
    seconds: u64,
) -> Result<(), Error> {
    let models = fleet.model_names();
    println!("{}", fleet.describe());

    let begun = Instant::now();
    let sites = (0..fleet.sites)
        .map(|i| (fleet.site(i, &models), None))
        .collect();
    let federation = Federation::assemble(sites, &["a", "b", "c"], apart, true).await?;
    federation.lose(loss);
    println!("  connected in  {:.1} s", begun.elapsed().as_secs_f64());

    let all = fleet.sites * fleet.models * INGRESSES;
    let begun = Instant::now();
    let mut refused = 0;
    for ingress in &federation.ingresses {
        refused += models.iter().filter(|m| ingress.watch(m).is_err()).count();
    }
    let seen = loop {
        let of = |ingress: &crate::federation::Ingress| -> usize {
            models.iter().map(|model| ingress.seen(model)).sum()
        };
        let seen: usize = federation.ingresses.iter().map(of).sum();
        if seen == all || begun.elapsed() > PATIENCE {
            break seen;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let ingresses = federation.ingresses.iter();
    let unwatched: usize = ingresses
        .map(|ingress| models.iter().map(|m| ingress.unwatched(m)).sum::<usize>())
        .sum();
    println!(
        "  sees          {seen} of {all} after {:.1} s; at the limits, {refused} watches \
         refused and {unwatched} sites not watched",
        begun.elapsed().as_secs_f64()
    );

    let cost = Cost::now(&federation);
    tokio::time::sleep(IDLE).await;
    println!("  idle          {}", cost.since(&federation));

    let cost = Cost::now(&federation);
    let requests = RATE * fleet.sites * seconds as usize / INGRESSES;
    let gap = Duration::from_secs(seconds) / requests.max(1) as u32;
    let ingresses = federation.ingresses.iter().enumerate();
    let answers = ingresses
        .map(|(index, ingress)| drive(ingress, &models, seed + index as u64, requests, gap));
    let answers = futures::future::join_all(answers).await;
    println!("  loaded        {}", cost.since(&federation));
    Answers::print(answers);
    Ok(())
}

/// `--busy PERCENT`: how often a request queues at one site while another is
/// idle, with several ingresses choosing at once. Arrivals are random and the
/// work is one second on average. Both arms get the same requests.
pub async fn busy(
    fleet: &Fleet,
    percent: u64,
    apart: Duration,
    seed: u64,
    seconds: u64,
) -> Result<(), Error> {
    const SLOTS: usize = 4;
    println!(
        "{} sites of {SLOTS} slots, {INGRESSES} ingresses, {percent}% busy",
        fleet.sites
    );
    println!("                          p50       p95       p99    queued  unanswered  moved on");
    let mut arms = Vec::new();
    for (arm, checks) in [("as expected", false), ("checked on arrival", true)] {
        let site = |i| SiteSpec {
            name: Box::leak(format!("site-{i:02}").into_boxed_str()),
            region: "",
            partner: false,
            pool_per_model: false,
            gpu: "H100",
            slots: SLOTS,
            tokens_per_sec: 100,
            queue: 16,
            ready_within: DEFAULT_PROVIDER_START_WITHIN,
            models: vec![ModelSpec {
                name: "model",
                cold: None,
            }],
        };
        let sites = (0..fleet.sites).map(|i| (site(i), None)).collect();
        let regions: Vec<&str> = (0..INGRESSES).map(|i| ["a", "b", "c"][i]).collect();
        let federation = Federation::stand_up_with(sites, &regions, apart, true).await?;
        for ingress in &federation.ingresses {
            ingress.checks.store(checks, Ordering::Relaxed);
        }
        arms.push(tokio::spawn(arrivals(
            arm,
            Arc::new(federation),
            (fleet.sites * SLOTS) as f64 * percent as f64 / 100.0,
            seed,
            seconds,
        )));
    }
    for arm in arms {
        println!("{}", arm.await??);
    }
    Ok(())
}

async fn arrivals(
    arm: &'static str,
    federation: Arc<Federation>,
    rate: f64,
    seed: u64,
    seconds: u64,
) -> Result<String, Error> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut random = move |mean: f64| -mean * (1.0 - rng.random::<f64>()).ln();
    let begun = Instant::now();
    let (mut at, mut running) = (0.0, Vec::new());
    while at < seconds as f64 {
        at += random(1.0 / rate);
        let tokens_out = random(100.0).clamp(10.0, 500.0) as u32;
        let due = begun + Duration::from_secs_f64(at);
        tokio::time::sleep_until(due.into()).await;
        let (federation, index) = (federation.clone(), running.len());
        running.push(tokio::spawn(async move {
            let request = InferRequest {
                tokens_in: 100,
                tokens_out,
                conversation: None,
                body: None,
            };
            let ingress = &federation.ingresses[index % INGRESSES];
            let answer = ingress.infer("model", &request, 4, Duration::from_millis(50));
            answer
                .await
                .map(|outcome| (outcome.first_token, outcome.waited))
        }));
    }
    let (mut first, mut queued, mut unanswered) = (Vec::new(), 0, 0);
    let all = running.len();
    for request in running {
        match request.await? {
            Ok((Some(wait), waited)) => {
                first.push(wait);
                queued += usize::from(waited > Duration::from_millis(50));
            }
            _ => unanswered += 1,
        }
    }
    first.sort();
    let at = |percent: usize| {
        first
            .get(first.len() * percent / 100)
            .map_or(0, |w| w.as_millis())
    };
    let moved: u64 = federation
        .ingresses
        .iter()
        .map(|i| i.moved_on.load(Ordering::Relaxed))
        .sum();
    Ok(format!(
        "  {arm:<20} {:>5} ms {:>5} ms {:>5} ms {:>8.1}% {unanswered:>11} {moved:>9}",
        at(50),
        at(95),
        at(99),
        100.0 * queued as f64 / all as f64,
    ))
}
