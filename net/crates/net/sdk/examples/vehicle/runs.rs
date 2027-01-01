//! What is done with a car: the call matrix, a race for an actuator, and
//! measurements.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use hdrhistogram::Histogram;

use net_sdk::mesh_rpc::CallOptionsTyped;

use super::arbiter::{Policy, Rule, Tape};
use super::car::{noise, Answer, Ask, Car, Outcome, GRANT_TWIN, OPEN_TWIN, TWIN_OF};
use super::topology::Error;

/// A car, and who races for its brakes.
pub struct Profile {
    pub name: &'static str,
    pub topology: &'static str,
    pub policy: &'static str,
    /// Each unit, in reverse order of precedence, and what it looks at first.
    pub race: [(&'static str, &'static str); 3],
    /// What slows the car with the motor, and what says how much it can.
    pub motor: (&'static str, &'static str),
    /// Each unit in turn, and what it calls to let the car drive.
    pub start: &'static [(&'static str, &'static str)],
    /// The start needs an answer from here.
    pub start_needs: (&'static str, &'static str),
    /// Who films, and who shows or records it. Assumed.
    pub cameras: &'static [(&'static str, &'static str)],
}

impl Profile {
    pub fn rule(&self, service: &str) -> Result<Rule, Error> {
        let mut rules: Policy = serde_json::from_str(self.policy)?;
        (rules.remove(service)).ok_or_else(|| format!("no rule for {service}").into())
    }
}

pub const PROFILES: [&Profile; 2] = [&G90, &W214];

pub const G90: Profile = Profile {
    name: "g90",
    topology: include_str!("g90.json"),
    policy: include_str!("g90.policy.json"),
    race: [
        ("parking", "brake.state"),
        ("assistance", "brake.pedal"),
        ("dynamics", "brake.wheel_speed.fl"),
    ],
    motor: ("powertrain.recuperate", "energy.power_limits"),
    start: &[
        ("body", "telematics.key_state"),
        ("body", "powertrain.start"),
    ],
    start_needs: ("powertrain", "energy.connect"),
    cameras: &CAMERAS,
};

pub const W214: Profile = Profile {
    name: "w214",
    topology: include_str!("w214.json"),
    policy: include_str!("w214.policy.json"),
    race: [
        ("parking", "brake.state"),
        ("assistance", "brake.wheel_speed.fl"),
        ("restraints", "brake.yaw_rate"),
    ],
    motor: (
        "starter_generator.recuperate",
        "starter_generator.recuperate",
    ),
    start: &[
        ("telematics", "gateway.authorize_start"),
        ("gateway", "powertrain.start"),
    ],
    start_needs: ("powertrain", "starter_generator.recuperate"),
    cameras: &CAMERAS,
};

/// Four around the car, one ahead and one on the driver.
const CAMERAS: [(&str, &str); 6] = [
    ("parking", "infotainment"),
    ("parking", "infotainment"),
    ("parking", "infotainment"),
    ("parking", "infotainment"),
    ("assistance", "infotainment"),
    ("assistance", "instruments"),
];

const AT_ONCE: usize = 32;

/// Every unit tried against every service.
#[derive(Debug, Default)]
pub struct Matrix {
    /// Declared in the topology, and answered.
    pub allowed: usize,
    /// Not declared, and refused by the provider: without the right grant, and
    /// again with a grant for everything.
    pub refused: usize,
    /// Not declared, and answered because another unit on the same node may.
    pub shared_computer: usize,
    /// Inside one node. Net is not asked.
    pub inside: usize,
    /// Anything else.
    pub wrong: Vec<String>,
}

impl fmt::Display for Matrix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} allowed, {} refused, {} let through by a shared computer, {} inside one \
             node, {} wrong",
            self.allowed,
            self.refused,
            self.shared_computer,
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
            if !car.topology.crosses(unit, service) {
                found.inside = 1;
                return found;
            }
            let name = &service.name;
            let declared = car.topology.may_call(unit, service);
            let grants = &car.part_of(unit).grants;
            // Without the right grant, present one for something else.
            let Some(grant) = grants.get(name).or_else(|| grants.values().next()) else {
                found
                    .wrong
                    .push(format!("{unit} has no grant to try {name} with"));
                return found;
            };
            let held = grants.contains_key(name);
            let with_own = car.force(unit, name, grant).await;
            let with_any = match declared {
                true => with_own.clone(),
                false => car.force(unit, name, car.broad_grant(unit)).await,
            };
            let shared = car.topology.known_gaps.contains_key("shared_computer");
            match (&with_own, &with_any) {
                (Outcome::Answered, Outcome::Answered) if declared => found.allowed = 1,
                (Outcome::Refused, Outcome::Refused) if !held => found.refused = 1,
                (Outcome::Answered, Outcome::Answered) if held && shared => {
                    found.shared_computer = 1;
                }
                _ => found.wrong.push(format!(
                    "{unit} to {name}: {with_own:?}, with a grant for everything {with_any:?}"
                )),
            }
            found
        })
        .buffer_unordered(AT_ONCE);
    tried
        .fold(Matrix::default(), |mut all, one| async move {
            all.allowed += one.allowed;
            all.refused += one.refused;
            all.shared_computer += one.shared_computer;
            all.inside += one.inside;
            all.wrong.extend(one.wrong);
            all
        })
        .await
}

/// Three units ask for the brakes, each at its own rate and for its own time,
/// on what they looked at just before.
pub async fn race(car: &Car, profile: &Profile, seed: u64) -> Result<(), Error> {
    const ROUND_MS: u64 = 20;
    let asking = profile.race.iter().enumerate();
    let asking = asking.map(|(n, (unit, look))| async move {
        let own = seed.wrapping_add(1_000 * n as u64);
        let first = Duration::from_millis(50 * n as u64 + (noise(own) * 50.0) as u64);
        let rounds = 10 + (noise(own + 1) * 10.0) as u64;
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

/// Calls from the first in line for the brakes, one after another: to a public
/// service, to one that asks for a grant, and to one that asks for a grant and
/// a subnet. All three do the same. In a car with a network for each domain, also
/// a call from one domain to another.
pub async fn one_at_a_time(
    car: &Car,
    profile: &Profile,
    calls: usize,
) -> Result<Vec<(&'static str, Times)>, Error> {
    let (unit, _) = profile.race[2];
    let caller = car.node_of(unit);
    let provider = car.id_of("brake");
    let ask = || Ask {
        unit: unit.into(),
        setpoint: 0.0,
        inputs: Vec::new(),
        level: car.level_of(unit),
    };
    let (mut open, mut grant, mut subnet) = (Times::new()?, Times::new()?, Times::new()?);
    // The same service if it has such a caller, or else any.
    let far = car.network.as_ref().and_then(|network| {
        let topology = &car.topology;
        let twin = &topology.services[TWIN_OF];
        ([twin].into_iter().chain(topology.services.values()))
            .flat_map(|service| service.callers.iter().map(move |unit| (unit, service)))
            .find(|(unit, service)| !network.direct(topology.node_of(unit), &service.host))
    });
    let mut through = Times::new()?;
    // Taking turns, so that whatever else the machine does hits all of them.
    for _ in 0..calls {
        let sent = Instant::now();
        let options = CallOptionsTyped::default();
        (caller.mesh)
            .call_typed::<_, Answer>(provider, OPEN_TWIN, &ask(), options)
            .await?;
        open.add(sent);
        let sent = Instant::now();
        (caller.broad_client)
            .call::<_, Answer>(GRANT_TWIN, &ask())
            .await?;
        grant.add(sent);
        let sent = Instant::now();
        car.call(unit, TWIN_OF, 0.0, Vec::new()).await?;
        subnet.add(sent);
        if let Some((unit, service)) = far {
            let sent = Instant::now();
            car.call(unit, &service.name, 0.0, Vec::new()).await?;
            through.add(sent);
        }
    }
    let mut all = vec![
        ("public", open),
        ("grant", grant),
        ("grant and subnet", subnet),
    ];
    all.extend(far.map(|_| ("and a gateway", through)));
    Ok(all)
}

/// Every declared caller of every service in turn, `at_once` calls at a time,
/// each of those in a task of its own: the car's computers do not wait for each
/// other to send. Says how long they took, and how many failed.
pub async fn whole_car(
    car: &Arc<Car>,
    at_once: usize,
    calls: usize,
) -> Result<(String, usize), Error> {
    let rights: Arc<Vec<_>> = Arc::new(
        (car.topology.services.values())
            .flat_map(|service| {
                let callers = service.callers.iter().chain([&service.unit]);
                callers.map(move |unit| (unit, service))
            })
            .filter(|(unit, service)| car.topology.crosses(unit, service))
            .map(|(unit, service)| (unit.clone(), service.name.clone()))
            .collect(),
    );
    let next = Arc::new(AtomicUsize::new(0));
    let start = Instant::now();
    let callers = (0..at_once).map(|_| {
        let (car, rights, next) = (car.clone(), rights.clone(), next.clone());
        tokio::spawn(async move {
            let (mut busy, mut failed) = (Times::new()?, 0);
            loop {
                let n = next.fetch_add(1, Ordering::Relaxed);
                if n >= calls {
                    return Ok::<_, Error>((busy, failed));
                }
                let (unit, service) = &rights[n % rights.len()];
                let sent = Instant::now();
                match car.call(unit, service, 0.0, Vec::new()).await {
                    Ok(_) => busy.add(sent),
                    Err(_) => failed += 1,
                }
            }
        })
    });
    let (mut busy, mut failed) = (Times::new()?, 0);
    for caller in callers.collect::<Vec<_>>() {
        let (own, own_failed) = caller.await??;
        busy.merge(&own)?;
        failed += own_failed;
    }
    let rate = calls as f64 / start.elapsed().as_secs_f64();
    Ok((format!("{busy}, {rate:.0} calls/s"), failed))
}

#[derive(Debug)]
pub struct Times(Histogram<u64>);

impl Times {
    pub fn new() -> Result<Self, Error> {
        Ok(Self(Histogram::new_with_bounds(1, 60_000_000_000, 3)?))
    }

    pub fn count(&self) -> u64 {
        self.0.len()
    }

    pub fn merge(&mut self, other: &Self) -> Result<(), Error> {
        Ok(self.0.add(&other.0)?)
    }

    pub fn add(&mut self, since: Instant) {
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
