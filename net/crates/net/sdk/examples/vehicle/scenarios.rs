//! What happens in a car, and what each part of it has to show.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::arbiter::Applied;
use super::car::{every, Car, Outcome, Started, OTHER_LEVEL};
use super::runs::{matrix, Profile};
use super::topology::{Error, Topology};

pub const ALL: [&str; 7] = [
    "corner", "regen", "cockpit", "key", "parked", "workshop", "half",
];

pub async fn run(name: &str, car: &Arc<Car>, profile: &Profile) -> Result<Report, Error> {
    match name {
        "corner" => corner(car, profile).await,
        "regen" => regen(car, profile).await,
        "cockpit" => cockpit(car).await,
        "key" => key(car, profile).await,
        "parked" => parked(car).await,
        "workshop" => workshop(car).await,
        "half" => half(car).await,
        _ => Err(format!("no scenario {name}").into()),
    }
}

/// What was seen, and what of it should not have been.
#[derive(Debug, Default)]
pub struct Report {
    pub seen: Vec<String>,
    pub wrong: Vec<String>,
    /// Right, but later than it should be. That is also up to the machine.
    pub late: Vec<String>,
}

impl Report {
    pub fn saw(&mut self, line: impl Into<String>) {
        self.seen.push(line.into());
    }

    pub fn expect(&mut self, holds: bool, line: impl Into<String>) {
        if !holds {
            self.wrong.push(line.into());
        }
    }
}

impl Report {
    pub fn within(&mut self, took: Duration, limit: Duration, what: &str) {
        if took > limit {
            (self.late).push(format!("{what}: {took:.0?}, should be within {limit:.0?}"));
        }
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for line in &self.seen {
            writeln!(f, "  {line}")?;
        }
        for line in &self.wrong {
            writeln!(f, "  WRONG: {line}")?;
        }
        for line in &self.late {
            writeln!(f, "  LATE: {line}")?;
        }
        Ok(())
    }
}

/// A unit that calls a service every `PERIOD_MS`, as long as it is asked to.
struct Watch {
    what: String,
    stop: Arc<AtomicBool>,
    /// When each call was sent, and when it was answered.
    calls: tokio::task::JoinHandle<Vec<(Instant, Option<Instant>)>>,
}

const PERIOD_MS: u64 = 10;
/// What a unit waits for one answer. A real one has the next period by then.
const PATIENCE: Duration = Duration::from_millis(50);

impl Watch {
    fn start(car: &Arc<Car>, unit: &str, service: &str) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let what = format!("{unit} to {service}");
        let (car, unit, service) = (car.clone(), unit.to_owned(), service.to_owned());
        let calls = {
            let stop = stop.clone();
            tokio::spawn(async move {
                let (mut calls, mut due) = (Vec::new(), every(PERIOD_MS));
                while !stop.load(Ordering::Relaxed) {
                    due.tick().await;
                    let sent = Instant::now();
                    let call = car.call_within(PATIENCE, &unit, &service, 0.0, Vec::new());
                    calls.push((sent, call.await.ok().map(|_| Instant::now())));
                }
                calls
            })
        };
        Self { what, stop, calls }
    }

    /// The longest time from one answer to the next, how many calls failed,
    /// and how many were made.
    async fn end(self) -> Result<(String, Duration, usize, usize), Error> {
        self.stop.store(true, Ordering::Relaxed);
        let calls = self.calls.await?;
        let answers: Vec<_> = calls.iter().filter_map(|(_, answered)| *answered).collect();
        let gap = answers.windows(2).map(|two| two[1] - two[0]).max();
        let failed = calls.len() - answers.len();
        Ok((self.what, gap.unwrap_or(Duration::MAX), failed, calls.len()))
    }
}

/// A node goes dark while the car drives, stays off for `off`, and starts
/// again. How long do the others go without it, and does anything else notice?
pub async fn reset(car: &Arc<Car>, node: &str, off: Duration) -> Result<(Report, Started), Error> {
    let mut report = Report::default();
    let services = car.topology.services.values();
    let crossing = services.flat_map(|service| {
        (service.callers.iter())
            .filter(|unit| car.topology.crosses(unit, service))
            .map(move |unit| (unit, service))
    });
    let (mut to_it, mut past_it) = (Vec::new(), Vec::new());
    for (unit, service) in crossing {
        let from = car.topology.node_of(unit);
        if service.host == node && !to_it.iter().any(|(f, _, _)| *f == from) {
            to_it.push((from, unit, &service.name));
        } else if service.host != node
            && from != node
            && !past_it.iter().any(|(f, _, _)| *f == from)
        {
            past_it.push((from, unit, &service.name));
        }
    }
    // Whatever goes dark, the brakes are asked.
    if let Some(brakes) = (car.topology.services.get("brake.decelerate")).filter(|b| b.host != node)
    {
        let asks = |unit: &&String| car.topology.node_of(unit) != node;
        let unit = brakes.callers.iter().find(asks);
        past_it.extend(unit.map(|unit| ("", unit, &brakes.name)));
    }
    let watch = |rows: &[(&str, &String, &String)]| {
        (rows.iter())
            .map(|(_, unit, service)| Watch::start(car, unit, service))
            .collect::<Vec<_>>()
    };
    let (to_it, past_it) = (watch(&to_it), watch(&past_it));
    tokio::time::sleep(Duration::from_millis(300)).await;
    car.crash(node).await?;
    tokio::time::sleep(off).await;
    let booting = Instant::now();
    let woke = car.wake(&[node.to_owned()]).await?;
    let back = booting.elapsed();
    tokio::time::sleep(Duration::from_millis(500)).await;

    report.saw(format!(
        "{node} was off for {off:.0?}, and back in the car {back:.0?} after it started \
         (booted {:.0?}, connected {:.0?}, in its subnet {:.0?}, serving {:.0?}, found {:.0?})",
        woke.booted, woke.connected, woke.attached, woke.served, woke.found
    ));
    let mut longest = Duration::ZERO;
    for watch in to_it {
        let (what, gap, failed, calls) = watch.end().await?;
        longest = longest.max(gap);
        report.saw(format!(
            "{what}: {gap:.0?} without an answer, {failed} of {calls} failed"
        ));
    }
    report.saw(format!(
        "longest {longest:.0?}, {:.0?} more than it was off",
        longest.saturating_sub(off)
    ));
    for watch in past_it {
        let (what, gap, failed, calls) = watch.end().await?;
        let line = format!("{what}, without {node}: {failed} of {calls} failed, {gap:.0?} at most");
        // One that needs the node has no answer for as long as it is off.
        report.expect(gap < off, line.clone());
        if failed > 0 {
            report.late.push(line);
        }
    }
    Ok((report, woke))
}

/// What the host may add to a deadline that the rules give. macOS wakes a
/// sleeping thread up to some milliseconds late. The number is this example's.
const SLACK: Duration = Duration::from_millis(20);

async fn pause(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

fn ms(ns: u64) -> f64 {
    ns as f64 / 1e6
}

/// `unit` looks at something and asks for the brakes because of it, every 20 ms
/// until it is aborted.
pub fn brake_for(
    car: &Arc<Car>,
    (unit, look): (&str, &str),
    setpoint: f64,
) -> tokio::task::JoinHandle<()> {
    let (car, unit, look) = (car.clone(), unit.to_owned(), look.to_owned());
    tokio::spawn(async move {
        let mut due = every(20);
        loop {
            due.tick().await;
            let Ok(seen) = car
                .call_within(PATIENCE, &unit, &look, 0.0, Vec::new())
                .await
            else {
                continue;
            };
            let inputs = vec![seen.input()];
            let ask = car.call_within(PATIENCE, &unit, "brake.decelerate", setpoint, inputs);
            let _ = ask.await;
        }
    })
}

/// Driver assistance brakes, the unit above it takes over, and dies. Who holds
/// the brakes, from when, and how old is what they acted on?
async fn corner(car: &Arc<Car>, profile: &Profile) -> Result<Report, Error> {
    const SERVICE: &str = "brake.decelerate";
    let mut report = Report::default();
    let rule = profile.rule(SERVICE)?;
    let (low, high) = (profile.race[1], profile.race[2]);
    let first = car.tape().lines.len();
    let below = brake_for(car, low, 0.2);
    pause(200).await;
    let above = brake_for(car, high, 0.4);
    pause(300).await;
    let died = car.now_ns();
    above.abort();
    let node = car.topology.node_of(high.0).to_owned();
    car.crash(&node).await?;
    pause(300).await;
    let silent = car.now_ns();
    below.abort();
    pause(300).await;

    let tape = car.tape();
    let mut held: Vec<(u64, &Applied)> = Vec::new();
    for line in tape.lines[first..]
        .iter()
        .filter(|line| line.service == SERVICE)
    {
        if let Some(applied) = &line.applied {
            if held
                .last()
                .is_none_or(|(_, last)| last.holder != applied.holder)
            {
                held.push((line.at_ns, applied));
            }
        }
    }
    let mode = rule.otherwise.mode.clone();
    let expected = [Ok(low.0), Ok(high.0), Ok(low.0), Err(&*mode)];
    let holders: Vec<_> = (held.iter())
        .map(|(_, a)| a.holder.as_deref().map_err(|mode| &**mode))
        .collect();
    report.expect(holders == expected, format!("the brakes went {holders:?}"));
    if holders == expected {
        let limit = Duration::from_millis(rule.cycle_ms) + SLACK;
        let took = held[1].1.handover_ns.unwrap_or(u64::MAX);
        report.saw(format!(
            "{} takes over from {} in {:.1} ms",
            high.0,
            low.0,
            ms(took)
        ));
        report.within(Duration::from_nanos(took), limit, "the handover");
        let limit = limit + Duration::from_millis(rule.valid_ms);
        for (what, from, at) in [
            (
                format!("{} dies, {} holds the brakes", high.0, low.0),
                died,
                held[2].0,
            ),
            (
                format!("{} stops asking too, {mode}", low.0),
                silent,
                held[3].0,
            ),
        ] {
            let took = at.saturating_sub(from);
            report.saw(format!("{what} after {:.0} ms", ms(took)));
            report.within(Duration::from_nanos(took), limit, &what);
        }
    }
    ages(car, first, &mut report);
    car.wake(&[node]).await?;
    Ok(report)
}

/// How old the inputs of the decisions since line `first` were.
fn ages(car: &Car, first: usize, report: &mut Report) {
    let tape = car.tape();
    let applied = tape.lines[first..]
        .iter()
        .filter_map(|line| line.applied.as_ref());
    let inputs: Vec<_> = applied.flat_map(|applied| &applied.inputs).collect();
    let most = |of: &dyn Fn(&super::arbiter::Input) -> u64| inputs.iter().map(|i| of(i)).max();
    let off = |input: &super::arbiter::Input| input.claimed_ns.abs_diff(input.true_ns as i64);
    let (Some(old), Some(bound), Some(off)) =
        (most(&|i| i.true_ns), most(&|i| i.bounded_ns), most(&off))
    else {
        report.expect(false, "no decision had an input");
        return;
    };
    report.saw(format!(
        "{} decisions on data up to {:.1} ms old: the bound said at most {:.1} ms, the \
         clocks were wrong by up to {:.1} ms",
        inputs.len(),
        ms(old),
        ms(bound),
        ms(off)
    ));
    let broken = inputs.iter().filter(|i| i.bounded_ns < i.true_ns).count();
    report.expect(
        broken == 0,
        format!("{broken} inputs were older than their bound"),
    );
}

/// The brake unit slows the car with the motor as far as that can, and with
/// friction for the rest. Then the motor can no longer, and then it is gone.
async fn regen(car: &Arc<Car>, profile: &Profile) -> Result<Report, Error> {
    const DEMAND: f64 = 0.5;
    const PERIOD_MS: u64 = 10;
    const WAIT: Duration = Duration::from_millis(20);
    let mut report = Report::default();
    let (motor, limit) = profile.motor;
    car.set(limit, 0.3);
    // When each split was made, and how much of it the motor was to do.
    let splits = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let braking = tokio::spawn({
        let (car, splits) = (car.clone(), splits.clone());
        async move {
            let mut due = every(PERIOD_MS);
            loop {
                due.tick().await;
                let can = car.call_within(WAIT, "brake", limit, 0.0, Vec::new()).await;
                let share = can.map_or(0.0, |can| can.answer.value.min(DEMAND));
                let asked = car
                    .call_within(WAIT, "brake", motor, share, Vec::new())
                    .await;
                let share = if asked.is_ok() { share } else { 0.0 };
                splits.lock().push((car.now_ns(), share));
            }
        }
    });
    pause(200).await;
    let refused = car.now_ns();
    car.set(limit, 0.0);
    pause(200).await;
    car.set(limit, 0.3);
    pause(200).await;
    let node = car.topology.services[motor].host.clone();
    let died = car.now_ns();
    car.crash(&node).await?;
    pause(400).await;
    braking.abort();
    let splits = splits.lock().clone();
    let after = |from: u64, share: f64| {
        (splits.iter()).find(|(at, now)| *at >= from && (*now - share).abs() < 1e-9)
    };
    report.expect(after(0, 0.3).is_some(), "the motor never helped");
    let most = Duration::from_millis(PERIOD_MS) + 2 * WAIT + SLACK;
    for (what, from) in [("can do no more", refused), ("is gone", died)] {
        match after(from, 0.0) {
            Some((at, _)) => {
                let took = at - from;
                report.saw(format!(
                    "the motor {what}: friction does all of it {:.0} ms later",
                    ms(took)
                ));
                report.within(Duration::from_nanos(took), most, what);
            }
            None => report.expect(false, format!("the motor {what}, and nobody noticed")),
        }
    }
    let without = splits.iter().filter(|(at, _)| *at > died).count();
    report.saw(format!(
        "without the motor's node a split takes {:.0} ms, not {PERIOD_MS}",
        400.0 / without.max(1) as f64
    ));
    car.wake(&[node]).await?;
    Ok(report)
}

/// A routine sets seat, light and climate, an app wants the same and the
/// brakes, and then the cockpit's computer resets.
async fn cockpit(car: &Arc<Car>) -> Result<Report, Error> {
    let mut report = Report::default();
    let comfort = ["body.seat", "body.ambience", "body.climate"];
    let there = |name: &&str| car.topology.services.contains_key(*name);
    for service in comfort.into_iter().filter(there) {
        let set = car.call("infotainment", service, 22.0, Vec::new()).await;
        report.expect(set.is_ok(), format!("the routine could not set {service}"));
    }
    car.call("apps", "body.climate", 30.0, Vec::new()).await?;
    pause(300).await;
    let climate = car
        .call("infotainment", "body.climate", 22.0, Vec::new())
        .await?;
    let climate = climate.answer.value;
    report.saw(format!(
        "the routine asks for 22 degrees, an app for 30: {climate}"
    ));
    report.expect((climate - 22.0).abs() < 1e-9, "the app got its way");
    for service in comfort.into_iter().chain(["brake.decelerate"]) {
        let Some(service) = car.topology.services.get(service) else {
            continue;
        };
        if car.topology.may_call("apps", service) {
            continue;
        }
        let outcome = car
            .force("apps", &service.name, car.broad_grant("apps"))
            .await;
        let shares = (car.topology.calling_nodes(service)).contains(car.topology.node_of("apps"));
        let why = if shares { ", as its computer may" } else { "" };
        report.saw(format!("an app tries {}: {outcome:?}{why}", service.name));
        let expected = matches!(
            (shares, &outcome),
            (true, Outcome::Answered) | (false, Outcome::Refused)
        );
        report.expect(expected, "that is not what the subnets say");
    }
    let node = car.topology.node_of("instruments").to_owned();
    let (reset, _) = reset(car, &node, Duration::from_millis(200)).await?;
    report.seen.extend(reset.seen);
    report.wrong.extend(reset.wrong);
    Ok(report)
}

/// The nodes of these units, each once.
fn nodes_of(topology: &Topology, units: &[&str]) -> Vec<String> {
    let there = units
        .iter()
        .filter(|unit| topology.units.contains_key(**unit));
    let nodes: std::collections::BTreeSet<_> = there.map(|u| topology.node_of(u)).collect();
    nodes.into_iter().map(str::to_owned).collect()
}

/// Everything sleeps but telematics, the body, and the gateway between them. The
/// key arrives, the car wakes in waves, and may drive.
async fn key(car: &Arc<Car>, profile: &Profile) -> Result<Report, Error> {
    let mut report = Report::default();
    let mut awake = nodes_of(&car.topology, &["telematics", "body"]);
    awake.push(car.topology.gateway().to_owned());
    let (needy, needed) = profile.start_needs;
    let late = car.topology.services[needed].host.clone();
    let mut first = nodes_of(
        &car.topology,
        &[
            "brake",
            "powertrain",
            "gateway",
            "dynamics",
            "chassis",
            "restraints",
        ],
    );
    first.retain(|node| !awake.contains(node));
    let own_node = first.contains(&late);
    let rest: Vec<_> = (car.names())
        .filter(|name| !awake.contains(name) && !first.contains(name) && **name != late)
        .cloned()
        .collect();
    for name in car.names().filter(|name| !awake.contains(name)) {
        car.sleep(name).await?;
    }
    let asked = Instant::now();
    let answer = car.call("body", "powertrain.state", 0.0, Vec::new()).await;
    let error = answer.err().map(|error| error.to_string());
    report.saw(format!(
        "a call to a unit that sleeps ends after {:.0?}: {}",
        asked.elapsed(),
        error.as_deref().unwrap_or("answered")
    ));
    report.expect(error.is_some(), "a unit answered in its sleep");

    let key = Instant::now();
    let woke = car.call("telematics", "body.wake", 1.0, Vec::new()).await;
    if car
        .topology
        .crosses("telematics", &car.topology.services["body.wake"])
    {
        woke?;
    }
    let wave = car.wake(&first).await?;
    report.saw(format!(
        "{} nodes that drive woke in {:.0?}",
        first.len(),
        wave.total()
    ));
    if !own_node {
        let refused = start(car, profile).await;
        let cause = refused.err().map(|error| error.to_string());
        report.saw(format!(
            "with {late} asleep the start is refused: {}",
            cause.as_deref().unwrap_or("no, it started")
        ));
        let named = cause.is_some_and(|cause| cause.contains(needed) && cause.contains(needy));
        report.expect(named, "the start did not fail with its cause");
        let wave = car.wake(std::slice::from_ref(&late)).await?;
        report.saw(format!("{late} woke in {:.0?}", wave.total()));
    }
    let began = Instant::now();
    start(car, profile).await?;
    report.saw(format!(
        "the start took {:.1} ms, {:.0?} after the key arrived",
        began.elapsed().as_secs_f64() * 1e3,
        key.elapsed()
    ));
    let wave = car.wake(&rest).await?;
    report.saw(format!(
        "the other {} woke in {:.0?}",
        rest.len(),
        wave.total()
    ));
    all_works(car, &mut report).await;
    Ok(report)
}

async fn start(car: &Car, profile: &Profile) -> Result<(), Error> {
    let (unit, service) = profile.start_needs;
    let steps = [(unit, service)]
        .into_iter()
        .chain(profile.start.iter().copied());
    for (unit, service) in steps {
        (car.call_within(4 * PATIENCE, unit, service, 1.0, Vec::new())
            .await)
            .map_err(|error| format!("{unit} has no answer from {service}: {error}"))?;
    }
    Ok(())
}

async fn all_works(car: &Car, report: &mut Report) {
    let matrix = matrix(car).await;
    report.saw(format!("then {matrix}"));
    report.expect(matrix.wrong.is_empty(), "not every right is as declared");
}

/// The owner sets climate and charging from afar, and an update restarts the
/// nodes one after another.
async fn parked(car: &Arc<Car>) -> Result<Report, Error> {
    let mut report = Report::default();
    for (service, setpoint) in [("body.climate", 24.0), ("energy.charge_plan", 0.8)] {
        if let Some(service) = car.topology.services.get(service) {
            if car.topology.crosses("telematics", service) {
                car.call("telematics", &service.name, setpoint, Vec::new())
                    .await?;
            }
        }
    }
    let updating = Instant::now();
    let leader = car.topology.node_of("telematics").to_owned();
    let mut took = Vec::new();
    for name in car.names().filter(|name| **name != leader) {
        let off = Instant::now();
        car.sleep(name).await?;
        car.wake(std::slice::from_ref(name)).await?;
        took.push((off.elapsed(), name));
    }
    took.sort();
    if let (Some((least, _)), Some((most, slowest))) = (took.first(), took.last()) {
        report.saw(format!(
            "{} nodes restarted one after another in {:.0?}, each back after {least:.0?} to \
             {most:.0?} ({slowest})",
            took.len(),
            updating.elapsed()
        ));
        report.within(*most, Duration::from_secs(1), slowest);
    }
    all_works(car, &mut report).await;
    Ok(report)
}

/// The tester's right is taken back while it works. It tries again with all it
/// has, also after it reconnected and after the provider restarted.
async fn workshop(car: &Arc<Car>) -> Result<Report, Error> {
    const SERVICE: &str = "brake.diagnose";
    /// On the same provider, and still allowed.
    const OTHER: &str = "brake.pedal";
    let mut report = Report::default();
    let grant = car.part_of("tester").grants[SERVICE].clone();
    let proof = car.capture("tester", SERVICE)?;
    let early = car.resend("tester", SERVICE, &proof).await;
    report.saw(format!("before that, the proof of another call: {early:?}"));
    report.expect(early == Outcome::Refused, "a proof was good for two calls");
    car.call("tester", SERVICE, 0.0, Vec::new()).await?;
    let began = Instant::now();
    car.revoke("tester", SERVICE).await?;
    report.saw(format!(
        "the right was taken back everywhere in {:.0?}",
        began.elapsed()
    ));
    let provider = car.topology.services[SERVICE].host.clone();
    let tester = car.topology.node_of("tester").to_owned();
    for (when, restart) in [
        ("at once", None),
        ("after it reconnected", Some(tester)),
        ("after the provider restarted", Some(provider)),
    ] {
        if let Some(node) = restart {
            car.sleep(&node).await?;
            // The restarted node finds every service, but may not call this one.
            car.wake(&[node]).await?;
        }
        let before = car.handled(SERVICE);
        let sdk = car.call("tester", SERVICE, 0.0, Vec::new()).await;
        let control = car.call("tester", OTHER, 0.0, Vec::new()).await;
        let control = control.map_err(|error| error.to_string()).err();
        report.expect(control.is_none(), format!("{when}, {OTHER}: {control:?}"));
        let refused = [
            ("the old proof", car.resend("tester", SERVICE, &proof).await),
            ("a new call", car.force("tester", SERVICE, &grant).await),
        ];
        for (what, outcome) in &refused {
            let line = format!("{when}, {what}: {outcome:?}");
            report.expect(*outcome == Outcome::Refused, line.clone());
            report.saw(line);
        }
        report.expect(sdk.is_err(), format!("{when}, the SDK's call was answered"));
        let ran = car.handled(SERVICE) - before;
        report.expect(ran == 0, format!("{when}, the handler ran {ran} times"));
    }
    Ok(report)
}

/// How the declared calls between nodes end when the nodes differ in level.
#[derive(Debug, Default)]
struct Levels {
    at_once: usize,
    /// Answered when the caller tried again with the level before its own.
    second_try: usize,
    /// No level that both speak.
    never: usize,
    other: Vec<String>,
}

async fn levels(car: &Car) -> Levels {
    let mut found = Levels::default();
    for service in car.topology.services.values() {
        // The workshop took one of the tester's rights.
        let callers = service.callers.iter().filter(|unit| *unit != "tester");
        for unit in callers.filter(|unit| car.topology.crosses(unit, service)) {
            let own = car.level_of(unit);
            let mut said = None;
            for (level, count) in [(own, &mut found.at_once), (own - 1, &mut found.second_try)] {
                match car.call_speaking(level, unit, &service.name).await {
                    Ok(_) => {
                        *count += 1;
                        said = None;
                        break;
                    }
                    Err(error) => said = Some(error.to_string()),
                }
            }
            match said {
                Some(said) if said.contains(OTHER_LEVEL) => found.never += 1,
                Some(said) => found
                    .other
                    .push(format!("{unit} to {}: {said}", service.name)),
                None => {}
            }
        }
    }
    found
}

/// An update stops in the middle, and the car drives between two levels. Then
/// the half that was updated is updated once more.
async fn half(car: &Arc<Car>) -> Result<Report, Error> {
    let mut report = Report::default();
    let all: Vec<_> = car.names().cloned().collect();
    let new: Vec<_> = all.iter().step_by(2).collect();
    let mut tell = |what: &str, found: Levels, allowed: bool| {
        report.saw(format!(
            "{what}: {} calls answered at once, {} at the second try, {} never",
            found.at_once, found.second_try, found.never
        ));
        report.expect(found.other.is_empty(), format!("{:?}", found.other));
        report.expect(
            (found.never == 0) == allowed,
            "that is not what the levels allow",
        );
        report.expect(found.second_try == 0 || what != ONE_LEVEL, "for nothing");
    };
    const ONE_LEVEL: &str = "all nodes on level 2";
    for name in &new {
        car.update(name, 2).await?;
    }
    tell("half on level 2, half on 1", levels(car).await, true);
    for name in &new {
        car.update(name, 3).await?;
    }
    tell("half on level 3, half on 1", levels(car).await, false);
    for name in &all {
        car.update(name, 2).await?;
    }
    tell(ONE_LEVEL, levels(car).await, true);
    Ok(report)
}
