//! A BMW M5 (G90) on Net: ten computers, 143 sensors and actuators behind
//! them, and 188 services in one organization.
//!
//! ```text
//! cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- \
//!     [--layout specialized] [--seed 1] [--calls 20000] [--tape run.jsonl]
//! cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- \
//!     --replay run.jsonl
//! ```
//!
//! It starts the car, tries every unit against every service, races several
//! units for the brakes, and measures calls. What is known about the real car
//! and what is assumed is in `g90.json`; the plan is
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
    if let Some(path) = option("--replay") {
        let tape = arbiter::Tape::from_json_lines(&std::fs::read_to_string(path)?)?;
        let again = tape.replay(runs::G90_POLICY)?;
        let same = again.to_json_lines()? == tape.to_json_lines()?;
        println!("seed {}, decided the same: {same}", tape.seed);
        println!("  {}", runs::handovers(&again));
        return Ok(());
    }
    let layout = option("--layout").unwrap_or_else(|| "specialized".into());
    let seed = option("--seed").map_or(Ok(1), |seed| seed.parse())?;
    let calls: usize = option("--calls").map_or(Ok(20_000), |calls| calls.parse())?;

    let topology = Topology::read(runs::G90, &layout)?;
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

    let car = Car::start(topology, runs::G90_POLICY, seed, &BTreeMap::new()).await?;
    let grants: usize = car.nodes.values().map(|node| node.grants.len()).sum();
    println!("  {grants} grants");
    let took = &car.started;
    println!(
        "start\n  provisioned in {:.0?}, connected in {:.0?}, serving in {:.0?}, \
         every service found in {:.0?}",
        took.provisioned, took.connected, took.served, took.found
    );

    println!("call matrix\n  {}", runs::matrix(&car).await);
    for (gap, why) in &car.topology.known_gaps {
        println!("  known gap, {gap}: {why}");
    }

    runs::race(&car, seed).await?;
    let tape = car.tape();
    let text = tape.to_json_lines()?;
    let same = tape.replay(runs::G90_POLICY)?.to_json_lines()? == text;
    println!("race for the brakes\n  {}", runs::handovers(&tape));
    println!(
        "  {} lines on the tape, replayed the same: {same}",
        tape.lines.len()
    );
    if let Some(path) = option("--tape") {
        std::fs::write(path, text)?;
    }

    println!("calls");
    for line in runs::latency(&car, calls).await? {
        println!("  {line}");
    }
    Ok(())
}
