//! A car on Net, in one organization: a BMW M5 (G90) or a Mercedes-Benz
//! E-Class (W214). Ten or twelve computers, about 150 sensors and actuators
//! behind them, and about 200 services.
//!
//! ```text
//! cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- \
//!     [--car g90] [--layout specialized] [--seed 1] [--calls 20000] [--tape run.jsonl]
//! cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- \
//!     [--car g90] --replay run.jsonl
//! ```
//!
//! Layouts: `specialized` for both, `central` and `central_partitioned` for the
//! G90, `partitioned` for the W214.
//!
//! It starts the car, tries every unit against every service, races several
//! units for the brakes, and measures calls. What is known about the real car
//! and what is assumed is in `g90.json` and `w214.json`; the plan is
//! `docs/internal/plans/VEHICLE_TESTBED_PLAN.md`.

mod arbiter;
mod car;
mod runs;
mod topology;

use std::collections::BTreeMap;

use car::Car;
use topology::{Error, Topology};

fn option(name: &str) -> Option<String> {
    let mut args = std::env::args().skip_while(|arg| arg != name);
    args.nth(1)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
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

    let car = Car::start(topology, profile.policy, seed, &BTreeMap::new()).await?;
    let grants: usize = car.nodes.values().map(|node| node.grants.len()).sum();
    println!("  {grants} grants");
    let took = &car.started;
    println!(
        "start\n  provisioned in {:.0?}, connected in {:.0?}, in their subnets in {:.0?}, \
         serving in {:.0?}, every service found in {:.0?}",
        took.provisioned, took.connected, took.attached, took.served, took.found
    );

    println!("call matrix\n  {}", runs::matrix(&car).await);
    for (gap, why) in &car.topology.known_gaps {
        println!("  known gap, {gap}: {why}");
    }

    runs::race(&car, profile, seed).await?;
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
    let car = std::sync::Arc::new(car);
    for (what, times) in runs::one_at_a_time(&car, profile, calls).await? {
        println!("  one at a time, {what:<16}: {times}");
    }
    for at_once in [10, 100] {
        let busy = runs::whole_car(&car, at_once, calls).await?;
        println!("  whole car, {at_once:>3} at once: {busy}");
    }
    Ok(())
}
