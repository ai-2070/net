// SPDX-License-Identifier: MIT OR Apache-2.0
//! `--fleet`: how the cost of knowing every site's load grows with the fleet.
//! Every site offers every model, and three ingresses watch all of them.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use crate::federation::{Error, Federation, InferRequest, ModelSpec, SiteSpec};
use net_sdk::sensing::DEFAULT_PROVIDER_START_WITHIN;

const INGRESSES: usize = 3;
/// How long the ingresses may take to see everything.
const PATIENCE: Duration = Duration::from_secs(30);
/// How long the cost of doing nothing is measured.
const IDLE: Duration = Duration::from_secs(5);
/// Requests a second for each site.
const RATE: usize = 5;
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
}

/// Processor time this process has used, where `ps` can tell.
fn cpu() -> f64 {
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

pub async fn run(fleet: &Fleet, seed: u64, seconds: u64) -> Result<(), Error> {
    let name = |kind: &str, i: usize| -> &'static str {
        Box::leak(format!("{kind}-{i:02}").into_boxed_str())
    };
    let models: Vec<&'static str> = (0..fleet.models).map(|i| name("model", i)).collect();
    let site = |i| SiteSpec {
        name: name("site", i),
        region: "",
        partner: false,
        pool_per_model: fleet.pool_per_model,
        gpu: "H100",
        slots: if fleet.pool_per_model { 4 } else { 16 },
        tokens_per_sec: 100,
        queue: 16,
        ready_within: DEFAULT_PROVIDER_START_WITHIN,
        models: models
            .iter()
            .map(|name| ModelSpec { name, cold: None })
            .collect(),
    };
    let pools = if fleet.pool_per_model {
        "a pool per model"
    } else {
        "one pool per site"
    };
    println!("{} sites, {} models, {pools}", fleet.sites, fleet.models);

    let begun = Instant::now();
    let sites = (0..fleet.sites).map(|i| (site(i), None)).collect();
    let federation = Federation::assemble(sites, &[""; INGRESSES], Duration::ZERO, true).await?;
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
    println!(
        "  sees          {seen} of {all} after {:.1} s, {refused} watches refused",
        begun.elapsed().as_secs_f64()
    );

    let cost = Cost::now(&federation);
    tokio::time::sleep(IDLE).await;
    println!("  idle          {}", cost.since(&federation));

    let federation = Arc::new(federation);
    let mut rng = StdRng::seed_from_u64(seed);
    let cost = Cost::now(&federation);
    let requests = RATE * fleet.sites * seconds as usize;
    let gap = Duration::from_secs(seconds) / requests as u32;
    let mut tick = tokio::time::interval(gap);
    let mut running = Vec::new();
    for index in 0..requests {
        tick.tick().await;
        // A few models get most of the requests.
        let skewed = rng.random::<f64>().powi(3) * models.len() as f64;
        let model = models[skewed as usize];
        let federation = federation.clone();
        running.push(tokio::spawn(async move {
            let request = InferRequest {
                tokens_in: 100,
                tokens_out: TOKENS,
                conversation: None,
                body: None,
            };
            let ingress = &federation.ingresses[index % INGRESSES];
            let answer = ingress.infer(model, &request, 3, Duration::from_millis(50));
            answer.await.map(|outcome| outcome.first_token)
        }));
    }
    let (mut first, mut busy, mut failed) = (Vec::new(), 0, Vec::new());
    for request in running {
        match request.await? {
            Ok(Some(wait)) => first.push(wait),
            Ok(None) => busy += 1,
            Err(error) => failed.push(error.to_string()),
        }
    }
    println!("  loaded        {}", cost.since(&federation));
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
    Ok(())
}
