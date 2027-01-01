//! A car on Net, in one organization: a BMW M5 (G90) or a Mercedes-Benz
//! E-Class (W214). Ten or twelve computers, about 150 sensors and actuators
//! behind them, and about 200 services.
//!
//! ```text
//! cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- \
//!     [--car g90] [--layout specialized] [--seed 1] [--calls 20000] [--seconds 5]
//!     [--tape run.jsonl] [--driving [flood]] [--scenario all] [--fault all]
//!     [--domains] [--cables [--loss 0.5] [--mbit 100] [--delay-us 1000]] [--cpu 25]
//! cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- \
//!     [--car g90] --replay run.jsonl
//! ```
//!
//! Layouts: `specialized` for both, `central` and `central_partitioned` for the
//! G90, `partitioned` for the W214.
//!
//! With `--domains`, nodes in different domains reach each other only through the
//! car's gateway. With `--cables`, each domain also has a network of its own:
//! Linux only, see `linux.sh`. A delay below a millisecond takes a kernel with
//! high-resolution timers, and the one of Docker Desktop has none: any delay is
//! some milliseconds there. With `--fault`, each node is a process, and `--cpu`
//! gives each so many percent of one processor core, also on Linux only. With
//! `VEHICLE_DATAGRAM=1232` in the environment, no node fills a datagram further.
//!
//! It starts the car, tries every unit against every service, races several
//! units for the brakes, and measures calls and then the car as it drives. With
//! `--driving` it does only the last, beside everything or only what is named:
//! `nothing`, `cameras`, `update` or `flood`. It fails if a call does. What is known about the real car
//! and what is assumed is in `g90.json` and `w214.json`; the plan is
//! `docs/internal/plans/VEHICLE_TESTBED_PLAN.md`.

mod arbiter;
mod bridge;
mod car;
mod cpu;
mod faults;
mod fleet;
mod loads;
mod network;
mod runs;
mod scenarios;
mod topology;

use std::collections::BTreeMap;

use car::Car;
use loads::Beside;
use topology::{Error, Topology};

fn option(name: &str) -> Option<String> {
    let mut args = std::env::args().skip_while(|arg| arg != name);
    args.nth(1)
}

fn main() -> Result<(), Error> {
    if fleet::be_a_node(&runs::PROFILES)? {
        return Ok(());
    }
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(run())
}

async fn run() -> Result<(), Error> {
    let car = option("--car").unwrap_or_else(|| runs::G90.name.into());
    let mut profiles = runs::PROFILES.into_iter();
    let profile = (profiles.find(|p| p.name == car)).ok_or_else(|| format!("no car {car}"))?;
    if let Some(path) = option("--replay") {
        let tape = arbiter::Tape::from_json_lines(&std::fs::read_to_string(path)?)?;
        let again = tape.replay(profile.policy)?;
        let same = again.to_json_lines()? == tape.to_json_lines()?;
        println!("seed {}, decided the same: {same}", tape.seed);
        println!("  {}", runs::handovers(&again));
        return Ok(());
    }
    let layout = option("--layout").unwrap_or_else(|| "specialized".into());
    let seed = option("--seed").map_or(Ok(1), |seed| seed.parse())?;
    let calls: usize = option("--calls").map_or(Ok(20_000), |calls| calls.parse())?;

    let seconds: u64 = option("--seconds").map_or(Ok(5), |seconds| seconds.parse())?;

    let topology = Topology::read(profile.topology, &layout)?;
    println!("{}, {layout}, seed {seed}", topology.car);
    let endpoints = topology.services.values().filter(|s| s.endpoint.is_some());
    println!(
        "  {} nodes, {} units, {} endpoints, {} services",
        topology.nodes.len(),
        topology.units.len(),
        endpoints.count(),
        topology.services.len()
    );
    println!("  evidence: {:?}", topology.evidence());

    // By up to 50 ms either way.
    let skew: BTreeMap<_, _> = (topology.nodes.keys().zip(seed..))
        .filter(|_| std::env::args().any(|arg| arg == "--skew"))
        .map(|(node, n)| (node.clone(), (car::noise(n) * 100.0) as i64 - 50))
        .collect();
    let number = |name: &str| option(name).map_or(Ok(0.0), |number| number.parse::<f64>());
    let cable = network::Cable {
        delay_us: number("--delay-us")? as u32,
        loss: number("--loss")?,
        mbit: number("--mbit")? as u32,
    };
    let given = |name: &str| std::env::args().any(|arg| arg == name);
    let of_cables = ["--delay-us", "--loss", "--mbit"];
    if let Some(ignored) = of_cables.into_iter().find(|name| given(name)) {
        if !given("--cables") {
            return Err(format!("{ignored} is about cables, and needs --cables").into());
        }
    }
    let cable = given("--cables").then_some(cable);
    let domains = given("--domains") || cable.is_some();
    if domains {
        println!(
            "  the domains meet only at {}, a plain relay: Net's senders cannot cross a gateway \
             with subnet credentials yet",
            topology.gateway()
        );
    }
    if let Some(name) = option("--fault") {
        drop(topology);
        let settings = fleet::Settings {
            seed,
            skew_ms: skew,
            domains,
            cable,
            cpu: option("--cpu").map(|percent| percent.parse()).transpose()?,
            ..fleet::Settings::default()
        };
        let (fleet, woke) = fleet::Fleet::start(profile, &layout, settings).await?;
        println!(
            "start, a process for each node\n  up in {:.0?}, connected and in their subnets in \
             {:.0?}, serving in {:.0?}, every service found in {:.0?}",
            woke.up, woke.connected, woke.serving, woke.found
        );
        let mut wrong = 0;
        let chosen = match &*name {
            "all" => faults::ALL.to_vec(),
            one => vec![one],
        };
        for known in chosen {
            let report = faults::run(known, &fleet, profile).await?;
            wrong += report.wrong.len();
            println!("{known}\n{report}");
        }
        return match wrong {
            0 => Ok(()),
            wrong => Err(format!("{wrong} wrong").into()),
        };
    }
    let network = domains.then(|| network::Network::new(&topology, cable));
    let car = Car::start(topology, profile.policy, seed, &skew, network.transpose()?).await?;
    let grants: usize = car
        .names()
        .map(|name| car.topology.rights_of(name).count())
        .sum();
    println!("  {grants} grants");
    let took = &car.started;
    println!(
        "start\n  provisioned in {:.0?}, booted in {:.0?}, connected in {:.0?}, in their subnets in {:.0?}, \
         serving in {:.0?}, every service found in {:.0?}",
        took.provisioned, took.booted, took.connected, took.attached, took.served, took.found
    );

    let car = std::sync::Arc::new(car);
    if let Some(node) = option("--reset") {
        let off = std::time::Duration::from_millis(200);
        println!("reset\n{}", scenarios::reset(&car, &node, off).await?.0);
        return Ok(());
    }
    if let Some(name) = option("--scenario") {
        let mut wrong = 0;
        for known in scenarios::ALL
            .iter()
            .filter(|s| name == "all" || name == **s)
        {
            let report = scenarios::run(known, &car, profile).await?;
            wrong += report.wrong.len();
            println!("{known}\n{report}");
        }
        if let Some(path) = option("--tape") {
            std::fs::write(path, car.tape().to_json_lines()?)?;
        }
        return match wrong {
            0 => Ok(()),
            wrong => Err(format!("{wrong} wrong").into()),
        };
    }
    let mut failed = 0;
    if !std::env::args().any(|arg| arg == "--driving") {
        failed += calls_and_race(&car, profile, seed, calls).await?;
    }
    println!("driving, every sensor read at its own rate");
    let time = std::time::Duration::from_secs(seconds);
    let named = option("--driving").filter(|name| !name.starts_with("--"));
    let beside = match &named {
        Some(name) => vec![Beside::named(name).ok_or_else(|| format!("no load {name}"))?],
        None => Beside::ALL.to_vec(),
    };
    for beside in beside {
        let driven = loads::drive(&car, profile, beside, time).await?;
        println!("  beside {beside:?}\n    {driven}");
        failed += driven.failed();
    }
    match failed {
        0 => Ok(()),
        failed => Err(format!("{failed} calls failed or were answered wrong").into()),
    }
}

/// How many calls failed, or had another answer than the topology says.
async fn calls_and_race(
    car: &std::sync::Arc<Car>,
    profile: &runs::Profile,
    seed: u64,
    calls: usize,
) -> Result<usize, Error> {
    let matrix = runs::matrix(car).await;
    let mut all_failed = matrix.wrong.len();
    println!("call matrix\n  {matrix}");
    for (gap, why) in &car.topology.known_gaps {
        println!("  known gap, {gap}: {why}");
    }

    runs::race(car, profile, seed).await?;
    let tape = car.tape();
    let text = tape.to_json_lines()?;
    let same = tape.replay(profile.policy)?.to_json_lines()? == text;
    println!("race for the brakes\n  {}", runs::handovers(&tape));
    println!(
        "  {} lines on the tape, replayed the same: {same}",
        tape.lines.len()
    );
    if let Some(path) = option("--tape") {
        std::fs::write(path, text)?;
    }

    println!("calls");
    for (what, times) in runs::one_at_a_time(car, profile, calls).await? {
        println!("  one at a time, {what:<16}: {times}");
    }
    for at_once in [10, 100] {
        let (busy, failed) = runs::whole_car(car, at_once, calls).await?;
        println!("  whole car, {at_once:>3} at once: {busy}, {failed} failed");
        all_failed += failed;
    }
    Ok(all_failed)
}
