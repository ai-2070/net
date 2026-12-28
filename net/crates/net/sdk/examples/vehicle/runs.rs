//! What is done with a car: the call matrix, a race for an actuator, and
//! measurements.

use std::fmt;
use std::time::{Duration, Instant};

use futures::StreamExt;
use hdrhistogram::Histogram;

use net_sdk::mesh_rpc::CallOptionsTyped;

use super::arbiter::Tape;
use super::car::{noise, Answer, Ask, Car, Outcome, OPEN_TWIN, OPEN_TWIN_OF};
use super::topology::Error;

pub const G90: &str = include_str!("g90.json");
pub const G90_POLICY: &str = include_str!("g90.policy.json");

const AT_ONCE: usize = 32;

/// Every unit tried against every service.
#[derive(Debug, Default)]
pub struct Matrix {
    /// Declared in the topology, and answered.
    pub allowed: usize,
    /// Not declared, and refused by the provider.
    pub refused: usize,
    /// Not declared, and answered because another unit on the same node may.
    pub shared_computer: usize,
    /// Not declared, and answered with a grant for everything.
    pub broad_grant: usize,
    /// Between units on one node. Net is not asked.
    pub inside: usize,
    /// Anything else.
    pub wrong: Vec<String>,
}

impl fmt::Display for Matrix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} allowed, {} refused, {} let through by a shared computer, {} by a broad \
             grant, {} inside one computer, {} wrong",
            self.allowed,
            self.refused,
            self.shared_computer,
            self.broad_grant,
            self.inside,
            self.wrong.len()
        )?;
        for wrong in &self.wrong {
            write!(f, "\n  wrong: {wrong}")?;
        }
        Ok(())
    }
}

pub async fn matrix(car: &Car) -> Matrix {
    let pairs = (car.topology.units.keys()).flat_map(|unit| {
        car.topology
            .services
            .values()
            .map(move |service| (unit, service))
    });
    let tried = futures::stream::iter(pairs)
        .map(|(unit, service)| async move {
            let mut found = Matrix::default();
            if *unit == service.unit {
                return found;
            }
            if !car.topology.crosses(unit, service) {
                found.inside = 1;
                return found;
            }
            let name = &service.name;
            let gap = |gap: &str| car.topology.known_gaps.contains_key(gap);
            let declared = service.callers.contains(unit);
            let grants = &car.node_of(unit).grants;
            // Without the right grant, present one for something else.
            let Some(grant) = grants.get(name).or_else(|| grants.values().next()) else {
                found
                    .wrong
                    .push(format!("{unit} has no grant to try {name} with"));
                return found;
            };
            let held = grants.contains_key(name);
            match car.force(unit, name, grant).await {
                Outcome::Answered if declared => found.allowed = 1,
                Outcome::Refused if !declared && !held => found.refused = 1,
                Outcome::Answered if held && gap("shared_computer") => found.shared_computer = 1,
                other => found.wrong.push(format!("{unit} to {name}: {other:?}")),
            }
            if !declared {
                match car.force(unit, name, car.broad_grant(unit)).await {
                    Outcome::Answered if gap("broad_grant") => found.broad_grant = 1,
                    Outcome::Refused if !gap("broad_grant") => {}
                    other => {
                        let wrong = format!("{unit} to {name}, broad grant: {other:?}");
                        found.wrong.push(wrong);
                    }
                }
            }
            found
        })
        .buffer_unordered(AT_ONCE);
    tried
        .fold(Matrix::default(), |mut all, one| async move {
            all.allowed += one.allowed;
            all.refused += one.refused;
            all.shared_computer += one.shared_computer;
            all.broad_grant += one.broad_grant;
            all.inside += one.inside;
            all.wrong.extend(one.wrong);
            all
        })
        .await
}

/// Parking, driver assistance and the dynamics manager ask for the brakes, each
/// at its own rate and for its own time. All look at the wheels first.
pub async fn race(car: &Car, seed: u64) -> Result<(), Error> {
    const ROUND_MS: u64 = 20;
    let units = ["parking", "assistance", "dynamics"];
    let asking = units.iter().enumerate().map(|(n, unit)| async move {
        let own = seed.wrapping_add(1_000 * n as u64);
        let first = Duration::from_millis(50 * n as u64 + (noise(own) * 50.0) as u64);
        let rounds = 10 + (noise(own + 1) * 10.0) as u64;
        // Only the dynamics manager may read the wheels; the others read the
        // pedal, or the state of the brakes.
        let look = ["brake.state", "brake.pedal", "brake.wheel_speed.fl"][n];
        tokio::time::sleep(first).await;
        for round in 0..rounds {
            let seen = car.call(unit, look, 0.0, Vec::new()).await?;
            let setpoint = noise(own + 2 + round);
            (car.call(unit, "brake.decelerate", setpoint, vec![seen.input()])).await?;
            tokio::time::sleep(Duration::from_millis(ROUND_MS)).await;
        }
        Ok::<_, Error>(())
    });
    futures::future::try_join_all(asking).await?;
    // Until the last request is no longer valid and the brakes are released.
    tokio::time::sleep(Duration::from_millis(150)).await;
    Ok(())
}

/// Who held the brakes, in order, and how long each change took.
pub fn handovers(tape: &Tape) -> String {
    let mut changes = Vec::new();
    for line in tape
        .lines
        .iter()
        .filter(|l| l.service == "brake.decelerate")
    {
        let Some(applied) = &line.applied else {
            continue;
        };
        if let Some(took) = applied.handover_ns {
            let holder = applied.holder.as_ref().unwrap_or_else(|mode| mode);
            changes.push(format!("{holder} after {:.1} ms", took as f64 / 1e6));
        }
    }
    changes.join(", ")
}

/// Calls from one unit at a time, then from the whole car at once.
pub async fn latency(car: &Car, calls: usize) -> Result<Vec<String>, Error> {
    let mut lines = Vec::new();
    let caller = &car.node_of("dynamics").mesh;
    let provider = car.node_of("brake").mesh.node_id();
    let mut open = Times::new()?;
    let mut protected = Times::new()?;
    // Taking turns, so that whatever else the machine does hits both.
    for _ in 0..calls {
        let ask = Ask {
            unit: "dynamics".into(),
            setpoint: 0.0,
            inputs: Vec::new(),
        };
        let sent = Instant::now();
        let options = CallOptionsTyped::default();
        (caller.call_typed::<_, Answer>(provider, OPEN_TWIN, &ask, options)).await?;
        open.add(sent);
        let sent = Instant::now();
        car.call("dynamics", OPEN_TWIN_OF, 0.0, Vec::new()).await?;
        protected.add(sent);
    }
    lines.push(format!("public, one at a time:    {open}"));
    lines.push(format!("protected, one at a time: {protected}"));

    let rights: Vec<_> = (car.topology.services.values())
        .flat_map(|service| service.callers.iter().map(move |unit| (unit, service)))
        .filter(|(unit, service)| car.topology.crosses(unit, service))
        .collect();
    for at_once in [10, 100] {
        let mut busy = Times::new()?;
        let start = Instant::now();
        let mut answers = futures::stream::iter(rights.iter().cycle().take(calls))
            .map(|(unit, service)| async move {
                let sent = Instant::now();
                car.call(unit, &service.name, 0.0, Vec::new())
                    .await
                    .map(|_| sent)
            })
            .buffer_unordered(at_once);
        let mut failed = 0;
        while let Some(answer) = answers.next().await {
            match answer {
                Ok(sent) => busy.add(sent),
                Err(_) => failed += 1,
            }
        }
        let rate = calls as f64 / start.elapsed().as_secs_f64();
        lines.push(format!(
            "whole car, {at_once:>3} at once:   {busy}, {rate:.0} calls/s, {failed} failed"
        ));
    }
    Ok(lines)
}

struct Times(Histogram<u64>);

impl Times {
    fn new() -> Result<Self, Error> {
        Ok(Self(Histogram::new_with_bounds(1, 60_000_000_000, 3)?))
    }

    fn add(&mut self, since: Instant) {
        self.0.saturating_record(since.elapsed().as_nanos() as u64);
    }
}

impl fmt::Display for Times {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let at = |q| self.0.value_at_quantile(q) as f64 / 1e3;
        write!(
            f,
            "p50 {:.0} µs, p99 {:.0} µs, p99.9 {:.0} µs, max {:.0} µs",
            at(0.5),
            at(0.99),
            at(0.999),
            self.0.max() as f64 / 1e3
        )
    }
}
