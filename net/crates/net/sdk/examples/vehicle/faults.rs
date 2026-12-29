//! What goes wrong in a car, with a process for each node: who notices, how
//! soon, and what the others lose.

use std::collections::BTreeSet;
use std::time::Duration;

use hdrhistogram::Histogram;

use super::arbiter::{Applied, Tape};
use super::bridge::Crossed;
use super::fleet::{faketime, Call, Calls, Do, Fleet, Said, Settings, Woke};
use super::runs::Profile;
use super::scenarios::Report;
use super::topology::Error;

/// How soon a node that starts again is of use to every other one.
const BACK_WITHIN: Duration = Duration::from_secs(1);

pub const ALL: [&str; 11] = [
    "manager", "restarts", "brake", "babble", "cockpit", "overload", "timers", "cut", "gateway",
    "revoke", "clock",
];

pub async fn run(name: &str, fleet: &Fleet, profile: &Profile) -> Result<Report, Error> {
    match name {
        "manager" => manager(fleet, profile).await,
        "restarts" => restarts(fleet, profile).await,
        "brake" => brake(fleet, profile).await,
        "babble" => babble(fleet, profile, true).await,
        // Not one of ALL: it has to come out wrong.
        "babble-unlimited" => babble(fleet, profile, false).await,
        "cockpit" => cockpit(fleet).await,
        "overload" => overload(fleet).await,
        "timers" => timers(fleet).await,
        "cut" => cut(fleet, profile).await,
        "gateway" => gateway(fleet).await,
        "revoke" => revoke(fleet, profile).await,
        "clock" => clock(fleet, profile).await,
        _ => Err(format!("no fault {name}").into()),
    }
}

const BRAKES: &str = "brake.decelerate";
const PERIOD_MS: u64 = 10;
/// What a caller waits for one answer.
const PATIENCE_MS: u64 = 50;
/// What the host may add: it wakes a sleeping thread some milliseconds late.
const SLACK_MS: u64 = 20;
/// Longer than any limit here, and shorter than Net's own verdict on a peer.
const OFF: Duration = Duration::from_millis(1_000);

async fn pause(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

fn ms(ns: u64) -> f64 {
    ns as f64 / 1e6
}

fn watch(unit: &str, service: &str) -> Do {
    Do::Watch {
        unit: unit.into(),
        service: service.into(),
        period_ms: PERIOD_MS,
        patience_ms: PATIENCE_MS,
    }
}

/// For each node but `without`, one service it calls at another node, and that
/// is on `at` if that is given.
fn one_call_each(fleet: &Fleet, at: Option<&str>, without: &str) -> Vec<(String, String, String)> {
    let topology = &fleet.car.topology;
    let mut seen = BTreeSet::new();
    let mut calls = Vec::new();
    for service in topology.services.values() {
        let wanted = match at {
            Some(at) => service.host == at,
            None => service.host != without,
        };
        for unit in service.callers.iter().filter(|_| wanted) {
            let from = topology.node_of(unit);
            if from != without && topology.crosses(unit, service) && seen.insert(from.to_owned()) {
                calls.push((from.to_owned(), unit.clone(), service.name.clone()));
            }
        }
    }
    calls
}

async fn start(fleet: &Fleet, calls: &[(String, String, String)]) -> Result<(), Error> {
    for (node, unit, service) in calls {
        fleet.tell(node, watch(unit, service)).await?;
    }
    Ok(())
}

/// End every watch in the car.
async fn end(fleet: &Fleet, report: &mut Report) -> Result<Vec<Calls>, Error> {
    let said = fleet.each(&fleet.names(), |_| Do::End).await?;
    let all: Vec<_> = (said.into_iter())
        .flat_map(|said| match said {
            Said::Calls(calls) => calls,
            _ => Vec::new(),
        })
        .collect();
    // Whatever happens, no call may outlive what its caller gave it.
    let longest = (all.iter().flat_map(|calls| &calls.calls))
        .map(|call| call.ended_ns.saturating_sub(call.sent_ns))
        .max()
        .unwrap_or(0);
    let limit = Duration::from_millis(PATIENCE_MS + SLACK_MS);
    report.within(Duration::from_nanos(longest), limit, "the longest call");
    Ok(all)
}

fn failed(calls: &Calls) -> usize {
    calls.calls.iter().filter(|c| c.error.is_some()).count()
}

/// The first answered call that was sent after `since`.
fn first_good(calls: &Calls, since: u64) -> Option<&Call> {
    (calls.calls.iter()).find(|call| call.error.is_none() && call.sent_ns >= since)
}

/// The longest time from one answer to the next.
fn gap(calls: &Calls) -> u64 {
    let answered = calls.calls.iter().filter(|call| call.error.is_none());
    let at: Vec<_> = answered.map(|call| call.ended_ns).collect();
    (at.windows(2).map(|two| two[1] - two[0]).max()).unwrap_or(u64::MAX)
}

/// Whom each node of the car takes for failed or suspect.
async fn doubts(fleet: &Fleet, about: &str) -> Result<(usize, usize), Error> {
    let id = fleet.car.id_of(about);
    let names: Vec<_> = (fleet.names().into_iter()).filter(|n| n != about).collect();
    let (mut suspect, mut fail) = (0, 0);
    for said in fleet.each(&names, |_| Do::Doubts).await? {
        if let Said::Doubts { suspected, failed } = said {
            suspect += usize::from(suspected.contains(&id));
            fail += usize::from(failed.contains(&id));
        }
    }
    Ok((suspect, fail))
}

fn back(report: &mut Report, node: &str, woke: &Woke) {
    report.saw(format!(
        "{node} starts again: its process is up after {:.0?}, connected after {:.0?}, serving \
         after {:.0?}, and has found everything after {:.0?}",
        woke.up, woke.connected, woke.serving, woke.found
    ));
    let what = format!("{node} finding and being found again");
    report.within(woke.found, BACK_WITHIN, &what);
}

/// Who held the brakes, and from when, since `since`.
async fn holders(fleet: &Fleet, since: u64) -> Result<Vec<(u64, Applied)>, Error> {
    let said = fleet.tell(fleet.node_of("brake"), Do::Tape).await?;
    let Said::Tape(tape) = said else {
        return Err("no tape".into());
    };
    let mut held: Vec<(u64, Applied)> = Vec::new();
    for line in Tape::from_json_lines(&tape)?.lines {
        let Some(applied) = line.applied.filter(|_| line.service == BRAKES) else {
            continue;
        };
        if line.at_ns >= since && held.last().is_none_or(|(_, l)| l.holder != applied.holder) {
            held.push((line.at_ns, applied));
        }
    }
    Ok(held)
}

/// One node is killed and started again, many times: what takes how long, and
/// how much longer when it goes badly.
async fn restarts(fleet: &Fleet, profile: &Profile) -> Result<Report, Error> {
    const TIMES: usize = 30;
    let mut report = Report::default();
    let node = fleet.node_of(profile.race[0].0).to_owned();
    let mut took: [Vec<Duration>; 7] = Default::default();
    for _ in 0..TIMES {
        fleet.kill(&node)?;
        pause(100).await;
        let woke = fleet.wake(std::slice::from_ref(&node)).await?;
        let ends = [
            woke.up,
            woke.dialed,
            woke.proven,
            woke.connected,
            woke.serving,
            woke.found,
        ];
        let mut before = Duration::ZERO;
        for (took, end) in took.iter_mut().zip(ends) {
            took.push(end - before);
            before = end;
        }
        took[6].push(woke.found);
    }
    let parts = [
        "its process",
        "sessions",
        "who it belongs to",
        "its subnets",
        "serving",
        "finding and being found",
        "in all",
    ];
    report.saw(format!("{node} starts again {TIMES} times"));
    for (part, took) in parts.iter().zip(&mut took) {
        took.sort();
        report.saw(format!(
            "  {part}: {:.0?}, one in ten over {:.0?}, {:.0?} at worst",
            took[TIMES / 2],
            took[TIMES * 9 / 10],
            took[TIMES - 1]
        ));
    }
    report.within(took[6][TIMES / 2], BACK_WITHIN, "one restart in two");
    Ok(report)
}

/// The unit that holds the brakes is killed, and then the one that took over.
/// The brakes' own controller has to notice, by the age of the last request.
async fn manager(fleet: &Fleet, profile: &Profile) -> Result<Report, Error> {
    let mut report = Report::default();
    let rule = profile.rule(BRAKES)?;
    let (low, high) = (profile.race[1], profile.race[2]);
    let since = fleet.car.now_ns();
    for ((unit, look), setpoint) in [(low, 0.2), (high, 0.4)] {
        let brake = Do::Brake {
            unit: unit.into(),
            look: look.into(),
            setpoint,
        };
        fleet.tell(fleet.node_of(unit), brake).await?;
        pause(200).await;
    }
    let (high_node, low_node) = (fleet.node_of(high.0), fleet.node_of(low.0));
    let first = fleet.kill(high_node)?;
    pause(400).await;
    let (suspect, fail) = doubts(fleet, high_node).await?;
    let second = fleet.kill(low_node)?;
    pause(400).await;

    let mode = rule.otherwise.mode.clone();
    let limit = Duration::from_millis(rule.valid_ms + rule.cycle_ms + SLACK_MS);
    let held = holders(fleet, since).await?;
    let names: Vec<_> = (held.iter())
        .map(|(_, a)| a.holder.as_deref().map_err(|mode| &**mode))
        .collect();
    let expected = [Ok(low.0), Ok(high.0), Ok(low.0), Err(&*mode)];
    report.expect(names == expected, format!("the brakes went {names:?}"));
    if names == expected {
        for (what, from, at) in [
            (
                format!("{} is killed: {} holds the brakes", high.0, low.0),
                first,
                held[2].0,
            ),
            (
                format!("{} is killed too: {mode}", low.0),
                second,
                held[3].0,
            ),
        ] {
            let took = at.saturating_sub(from);
            report.saw(format!(
                "{what} after {:.0} ms. The brake unit noticed, as no request was younger than \
                 {} ms",
                ms(took),
                rule.valid_ms
            ));
            report.within(Duration::from_nanos(took), limit, &what);
        }
    }
    report.saw(format!(
        "Net itself after 400 ms: {suspect} nodes suspect {}, {fail} take it for failed",
        high.0
    ));
    let woke = fleet
        .wake(&[high_node.to_owned(), low_node.to_owned()])
        .await?;
    back(&mut report, &format!("{high_node} and {low_node}"), &woke);
    Ok(report)
}

/// The brake unit itself is killed. What is left is the pedal and hydraulics.
async fn brake(fleet: &Fleet, profile: &Profile) -> Result<Report, Error> {
    let mut report = Report::default();
    let node = fleet.node_of("brake").to_owned();
    let lost = profile
        .rule(BRAKES)?
        .if_lost
        .ok_or("no rule for losing the brakes")?;
    let calls = one_call_each(fleet, Some(&node), &node);
    let past = one_call_each(fleet, None, &node);
    start(fleet, &calls).await?;
    start(fleet, &past).await?;
    pause(300).await;
    let killed = fleet.kill(&node)?;
    tokio::time::sleep(OFF).await;
    let starting = fleet.car.now_ns();
    let woke = fleet.wake(std::slice::from_ref(&node)).await?;
    pause(300).await;
    let watches = end(fleet, &mut report).await?;
    let to_it = |calls: &&Calls| fleet.car.topology.services[&calls.service].host == node;
    for calls in watches.iter().filter(to_it) {
        // It knows once a request has gone without an answer for that long.
        let answered = (calls.calls.iter())
            .filter(|c| c.error.is_none() && c.ended_ns <= starting)
            .map(|c| c.ended_ns)
            .max();
        let knows = (calls.calls.iter())
            .find(|c| {
                let silent = c.ended_ns.saturating_sub(answered.unwrap_or(killed));
                c.error.is_some() && c.sent_ns >= killed && silent >= lost.after_ms * 1_000_000
            })
            .map(|c| c.ended_ns.saturating_sub(killed));
        let again = first_good(calls, starting).map(|c| c.ended_ns - starting);
        let (Some(knows), Some(again)) = (knows, again) else {
            report.expect(
                false,
                format!("{} did not notice, or never got through again", calls.unit),
            );
            continue;
        };
        let by = if lost.noticed_by == calls.unit {
            format!(", and declares {}", lost.mode)
        } else {
            String::new()
        };
        report.saw(format!(
            "{} has no answer from {} for {} ms: it knows {:.0} ms after the kill{by}. First \
             answer {:.0} ms after the restart",
            calls.unit,
            calls.service,
            lost.after_ms,
            ms(knows),
            ms(again)
        ));
        let limit = lost.after_ms + PATIENCE_MS + PERIOD_MS + SLACK_MS;
        let what = format!("{} noticing", calls.unit);
        report.within(
            Duration::from_nanos(knows),
            Duration::from_millis(limit),
            &what,
        );
    }
    others(&mut report, watches.iter().filter(|c| !to_it(c)), &node);
    back(&mut report, &node, &woke);
    Ok(report)
}

/// Calls that have nothing to do with `node` must not notice.
fn others<'a>(report: &mut Report, watches: impl Iterator<Item = &'a Calls>, node: &str) {
    let (mut all, mut bad, mut longest) = (0, 0, 0);
    for calls in watches {
        all += calls.calls.len();
        bad += failed(calls);
        longest = longest.max(gap(calls));
    }
    report.saw(format!(
        "calls that do not need {node}: {bad} of {all} failed, {:.0} ms without an answer at most",
        ms(longest)
    ));
    report.within(
        Duration::from_nanos(longest),
        Duration::from_millis(2 * PATIENCE_MS + SLACK_MS),
        "the calls past it",
    );
    report.expect(
        longest < OFF.as_nanos() as u64,
        format!("others stood still with {node}"),
    );
}

fn times(watches: &[Calls]) -> Result<(Histogram<u64>, usize), Error> {
    let mut times = Histogram::new(3)?;
    let mut bad = 0;
    for call in watches.iter().flat_map(|calls| &calls.calls) {
        match call.error {
            None => times.record(call.ended_ns.saturating_sub(call.sent_ns))?,
            Some(_) => bad += 1,
        }
    }
    Ok((times, bad))
}

/// One sensor behind the brake unit sends as fast as its bus can. With
/// `limited` off, the bridge passes everything on, and that has to show.
pub async fn babble(fleet: &Fleet, profile: &Profile, limited: bool) -> Result<Report, Error> {
    const FOR_MS: u64 = 2_000;
    let mut report = Report::default();
    let (reader, sensor) = profile.race[2];
    let (at, reader) = (
        fleet.node_of("brake").to_owned(),
        fleet.node_of(reader).to_owned(),
    );
    let endpoint = &fleet.car.topology.services[sensor].endpoint;
    let period = endpoint.as_ref().ok_or("not an endpoint")?.period_ms;
    let calls = one_call_each(fleet, None, "");
    for flood in [false, true] {
        start(fleet, &calls).await?;
        fleet.tell(&reader, Do::Heard).await?;
        let push = Do::Push {
            service: sensor.into(),
            to: fleet.car.id_of(&reader),
            flood,
            limited,
            for_ms: FOR_MS,
        };
        let Said::Crossed(Crossed {
            frames,
            overrun,
            sent,
        }) = fleet.tell(&at, push).await?
        else {
            return Err("no count".into());
        };
        pause(50).await;
        let Said::Heard(heard) = fleet.tell(&reader, Do::Heard).await? else {
            return Err("no count".into());
        };
        let watches = end(fleet, &mut report).await?;
        let (times, bad) = times(&watches)?;
        let at = |q| times.value_at_quantile(q) as f64 / 1e3;
        report.saw(format!(
            "{sensor} sends {frames} values in {} s{}: {overrun} find the controller full, the \
             bridge drops {}, {sent} go on Net, {heard} arrive",
            FOR_MS / 1000,
            if flood { ", as fast as it can" } else { "" },
            frames - overrun - sent,
        ));
        report.saw(format!(
            "  every other path: {} calls, {bad} failed, p50 {:.0} µs, p99 {:.0} µs, max {:.0} µs",
            times.len(),
            at(0.5),
            at(0.99),
            times.max() as f64 / 1e3
        ));
        let declared = FOR_MS / period + 2;
        report.expect(
            sent <= declared,
            format!("{sent} values went on Net, and {declared} are declared"),
        );
        report.expect(
            heard * 10 >= sent * 9,
            "the reader missed more than a tenth",
        );
        // On a machine that is busy with something else, some are.
        if bad > 0 {
            report.late.push(format!(
                "{bad} other calls had no answer in {PATIENCE_MS} ms"
            ));
        }
    }
    Ok(report)
}

/// The cockpit's computer resets while the car drives.
async fn cockpit(fleet: &Fleet) -> Result<Report, Error> {
    let mut report = Report::default();
    let node = fleet.node_of("instruments").to_owned();
    let calls = one_call_each(fleet, Some(&node), &node);
    let past = one_call_each(fleet, None, &node);
    start(fleet, &calls).await?;
    start(fleet, &past).await?;
    pause(300).await;
    let killed = fleet.kill(&node)?;
    let woke = fleet.wake(std::slice::from_ref(&node)).await?;
    // What the instruments show comes from these.
    let topology = &fleet.car.topology;
    let shown: Vec<_> = (topology.services.values())
        .filter(|s| s.callers.contains("instruments") && s.host != node)
        .take(3)
        .map(|s| s.name.clone())
        .collect();
    for service in &shown {
        fleet.tell(&node, watch("instruments", service)).await?;
    }
    pause(300).await;
    let watches = end(fleet, &mut report).await?;
    let dark = (watches.iter().filter(|calls| calls.unit == "instruments"))
        .filter_map(|calls| Some(first_good(calls, killed)?.ended_ns - killed))
        .max();
    report.expect(dark.is_some(), "the instruments got nothing any more");
    report.saw(format!(
        "the instruments had no data for {:.0} ms",
        ms(dark.unwrap_or(0))
    ));
    let to_it = |calls: &&Calls| topology.services[&calls.service].host == node;
    for calls in watches.iter().filter(to_it) {
        report.saw(format!(
            "{} to {}: {:.0} ms without an answer, {} of {} failed",
            calls.unit,
            calls.service,
            ms(gap(calls)),
            failed(calls),
            calls.calls.len()
        ));
        let what = format!("{} getting through again", calls.unit);
        report.within(Duration::from_nanos(gap(calls)), BACK_WITHIN, &what);
        let last = calls
            .calls
            .iter()
            .rev()
            .find_map(|call| call.error.as_ref());
        if let Some(last) = last.filter(|_| Duration::from_nanos(gap(calls)) > BACK_WITHIN) {
            report.saw(format!("    at last: {last:.300}"));
        }
    }
    let rest = watches
        .iter()
        .filter(|c| !to_it(c) && c.unit != "instruments");
    others(&mut report, rest, &node);
    back(&mut report, &node, &woke);
    Ok(report)
}

/// Something takes all the time of one computer's processor. It still answers,
/// late. What do its callers lose?
async fn overload(fleet: &Fleet) -> Result<Report, Error> {
    const FOR_MS: u64 = 3_000;
    let mut report = Report::default();
    let node = fleet.node_of("powertrain").to_owned();
    for busy_ms in [5, 20, 100] {
        let calls = one_call_each(fleet, Some(&node), &node);
        let past = one_call_each(fleet, None, &node);
        start(fleet, &calls).await?;
        start(fleet, &past).await?;
        let load = Do::Overload {
            busy_ms,
            for_ms: FOR_MS,
        };
        fleet.tell(&node, load).await?;
        pause(FOR_MS).await;
        let watches = end(fleet, &mut Report::default()).await?;
        let to_it = |calls: &&Calls| fleet.car.topology.services[&calls.service].host == node;
        let slow: Vec<_> = watches.iter().filter(to_it).cloned().collect();
        let (times, bad) = times(&slow)?;
        report.saw(format!(
            "{node} is busy for {busy_ms} ms at a time: {bad} of {} calls to it got no answer in \
             {PATIENCE_MS} ms, p50 {:.1} ms, p99 {:.1} ms",
            times.len() as usize + bad,
            ms(times.value_at_quantile(0.5)),
            ms(times.value_at_quantile(0.99)),
        ));
        others(&mut report, watches.iter().filter(|c| !to_it(c)), &node);
        pause(300).await;
    }
    Ok(report)
}

/// With which timers does Net take a busy computer for dead, and how soon does
/// it notice a dead one?
async fn timers(fleet: &Fleet) -> Result<Report, Error> {
    let mut report = Report::default();
    let node = fleet.node_of("powertrain").to_owned();
    for every_ms in [500, 200, 100, 50, 20] {
        detect(fleet, &node, every_ms, &mut report).await?;
    }
    Ok(report)
}

/// With a heartbeat and a timeout of `every_ms`: is `node` declared dead while it
/// is busy for 100 ms at a time, and how soon once it is dead?
async fn detect(
    fleet: &Fleet,
    node: &str,
    every_ms: u64,
    report: &mut Report,
) -> Result<(), Error> {
    const BUSY_MS: u64 = 100;
    // Net takes three timeouts without a word for a failure.
    let verdict_ms = 3 * every_ms;
    let settings = Settings {
        timing_ms: Some((every_ms, every_ms)),
        ..fleet.settings.clone()
    };
    let fleet = match fleet.again(settings).await {
        Ok(fleet) => fleet,
        // Nodes that take each other for failed drop each other's services.
        Err(error) if verdict_ms <= 5 * BUSY_MS => {
            report.saw(format!(
                "heartbeat and timeout of {every_ms} ms: THE CAR DOES NOT START: {error}"
            ));
            return Ok(());
        }
        Err(error) => return Err(format!("heartbeat of {every_ms} ms: {error}").into()),
    };
    let others = fleet.names().len() - 1;
    // Enough for several verdicts.
    let for_ms = (6 * verdict_ms).max(2_000);
    let load = Do::Overload {
        busy_ms: BUSY_MS,
        for_ms,
    };
    let quiet = until_failed(&fleet, node, Duration::from_millis(1_000), 1).await?;
    fleet.tell(node, load).await?;
    let alarm = until_failed(&fleet, node, Duration::from_millis(for_ms), 1).await?;
    pause(500 + verdict_ms).await;
    let killed = fleet.kill(node)?;
    let limit = Duration::from_millis(3 * verdict_ms + 1_000);
    let dead = until_failed(&fleet, node, limit, others).await?;
    let after = |at: Option<u64>| at.map(|at| ms(at - killed));
    report.saw(format!(
        "heartbeat and timeout of {every_ms} ms: {}, {}; killed, it is dead to every node after \
         {:.0} ms",
        match quiet {
            Some(_) => "declared dead while it was idle",
            None => "alive while idle",
        },
        match alarm {
            Some(_) => "DECLARED DEAD while it was busy for 100 ms at a time",
            None => "alive while busy for 100 ms at a time",
        },
        after(dead).unwrap_or(f64::INFINITY)
    ));
    // After 30 timeouts Net forgets a dead node, and then it is not failed.
    let forgotten = Duration::from_millis(30 * every_ms);
    report.expect(
        dead.is_some() || forgotten < limit,
        format!("not every node noticed that {node} was dead"),
    );
    // A computer with two cores that are both taken leaves about this much.
    if verdict_ms > 5 * BUSY_MS {
        report.expect(
            quiet.is_none() && alarm.is_none(),
            format!("{node} was declared dead while it worked, after {verdict_ms} ms"),
        );
    }
    Ok(())
}

/// When at least `enough` other nodes took `node` for failed at the same time.
async fn until_failed(
    fleet: &Fleet,
    node: &str,
    within: Duration,
    enough: usize,
) -> Result<Option<u64>, Error> {
    let begun = fleet.car.now_ns();
    while fleet.car.now_ns() - begun < within.as_nanos() as u64 {
        if doubts(fleet, node).await?.1 >= enough {
            return Ok(Some(fleet.car.now_ns()));
        }
        pause(5).await;
    }
    Ok(None)
}

/// The link between two nodes is cut while both live, and mended.
async fn cut(fleet: &Fleet, profile: &Profile) -> Result<Report, Error> {
    let mut report = Report::default();
    let host = |service: &str| &fleet.car.topology.services[service].host;
    // There is a link between them, and it is not the gateway's.
    let linked = |unit: &str, service: &str| {
        let ends = [fleet.node_of(unit), host(service)];
        ends[0] != ends[1]
            && fleet.direct(ends[0], ends[1])
            && !ends.contains(&fleet.car.topology.gateway())
    };
    let (unit, service) = match profile.race[2] {
        (unit, service) if linked(unit, service) => (unit, service),
        _ => (fleet.car.topology.services.values())
            .flat_map(|s| s.callers.iter().map(move |unit| (&**unit, &*s.name)))
            .find(|(unit, service)| linked(unit, service))
            .ok_or("no two nodes share a network")?,
    };
    let (one, other) = (fleet.node_of(unit).to_owned(), host(service).clone());
    let past: Vec<_> = (one_call_each(fleet, None, &one).into_iter())
        .filter(|(_, _, called)| fleet.car.topology.services[called].host != one)
        .collect();
    fleet.tell(&one, watch(unit, service)).await?;
    start(fleet, &past).await?;
    pause(300).await;
    let cut = |cut| {
        let (to_other, to_one) = (fleet.address(&one, &other), fleet.address(&other, &one));
        futures::future::try_join(
            fleet.tell(
                &one,
                Do::Cut {
                    address: to_other,
                    cut,
                },
            ),
            fleet.tell(
                &other,
                Do::Cut {
                    address: to_one,
                    cut,
                },
            ),
        )
    };
    let since = fleet.car.now_ns();
    cut(true).await?;
    tokio::time::sleep(OFF).await;
    let mended = fleet.car.now_ns();
    cut(false).await?;
    pause(500).await;
    let watches = end(fleet, &mut report).await?;
    let is_it = |calls: &&Calls| calls.unit == unit && calls.service == service;
    let calls = watches.iter().find(is_it).ok_or("the watch is gone")?;
    let notices = (calls.calls.iter()).find(|c| c.error.is_some() && c.sent_ns >= since);
    let again = first_good(calls, mended).map(|c| c.ended_ns - mended);
    report.expect(notices.is_some(), "a call got through a link that is cut");
    report.expect(
        again.is_some(),
        "no call got through after the link was back",
    );
    if let (Some(notices), Some(again)) = (notices, again) {
        report.saw(format!(
            "{one} and {other} cannot reach each other for {OFF:.0?}: the first call fails {:.0} \
             ms later, and the first one gets through {:.0} ms after the link is back",
            ms(notices.ended_ns - since),
            ms(again)
        ));
        let limit = Duration::from_millis(PATIENCE_MS + PERIOD_MS + SLACK_MS);
        report.within(
            Duration::from_nanos(again),
            limit,
            "the first call after the cut",
        );
    }
    others(
        &mut report,
        watches.iter().filter(|c| !is_it(c)),
        "that link",
    );
    Ok(report)
}

/// The node that joins the domains dies, and starts again. Each domain goes on
/// by itself, and nobody has to do anything to reach the others again.
async fn gateway(fleet: &Fleet) -> Result<Report, Error> {
    let mut report = Report::default();
    let topology = &fleet.car.topology;
    let node = topology.gateway().to_owned();
    let (mut inside, mut across) = (BTreeSet::new(), BTreeSet::new());
    let mut calls = Vec::new();
    for service in topology.services.values().filter(|s| s.host != node) {
        for unit in &service.callers {
            let from = topology.node_of(unit);
            if from == node || !topology.crosses(unit, service) {
                continue;
            }
            let direct = fleet.direct(from, &service.host);
            let seen = if direct { &mut inside } else { &mut across };
            if seen.insert(from.to_owned()) {
                calls.push((from.to_owned(), unit.clone(), service.name.clone()));
            }
        }
    }
    if across.is_empty() {
        report.saw("the car is one network, so no node joins its domains");
        return Ok(report);
    }
    start(fleet, &calls).await?;
    pause(300).await;
    let killed = fleet.kill(&node)?;
    tokio::time::sleep(OFF).await;
    let woken = fleet.car.now_ns();
    let woke = fleet.wake(std::slice::from_ref(&node)).await?;
    pause(500).await;
    let watches = end(fleet, &mut report).await?;
    let crosses = |calls: &&Calls| {
        let from = fleet.node_of(&calls.unit);
        !fleet.direct(from, &topology.services[&calls.service].host)
    };
    let (mut noticed, mut again) = (0, 0);
    for calls in watches.iter().filter(crosses) {
        let what = format!("{} to {}", calls.unit, calls.service);
        // One that was sent before the kill may still be answered after it, and
        // one that still waits at the restart is sent again.
        let settled = killed + SLACK_MS * 1_000_000;
        let waits = woken - PATIENCE_MS * 1_000_000;
        let through = (calls.calls.iter())
            .filter(|c| c.error.is_none() && (settled..waits).contains(&c.sent_ns));
        report.expect(through.count() == 0, format!("{what} got past the gateway"));
        let first = (calls.calls.iter()).find(|c| c.error.is_some() && c.ended_ns >= killed);
        noticed = noticed.max(first.map_or(u64::MAX, |c| c.ended_ns - killed));
        let good = first_good(calls, woken).map_or(u64::MAX, |c| c.ended_ns - woken);
        report.within(
            Duration::from_nanos(good),
            BACK_WITHIN,
            &format!("{what} getting through again"),
        );
        again = again.max(good);
    }
    report.saw(format!(
        "{} nodes call into another domain: they know after {:.0} ms at most, and get through \
         again {:.0} ms after {node} starts again at most",
        across.len(),
        ms(noticed),
        ms(again)
    ));
    let rest = watches.iter().filter(|calls| !crosses(calls));
    others(&mut report, rest, "the gateway");
    back(&mut report, &node, &woke);
    Ok(report)
}

/// The right to call is taken back while a call is under way.
async fn revoke(fleet: &Fleet, profile: &Profile) -> Result<Report, Error> {
    const TAKES_MS: u64 = 30;
    let mut report = Report::default();
    let (unit, service) = profile.race[2];
    let at = fleet.car.topology.services[service].host.clone();
    let node = fleet.node_of(unit).to_owned();
    fleet.tell(&at, Do::SlowDown(TAKES_MS)).await?;
    fleet.tell(&node, watch(unit, service)).await?;
    pause(300).await;
    let revocation = fleet.car.revocation(unit, service)?;
    let since = fleet.car.now_ns();
    fleet
        .each(&fleet.names(), |_| Do::Apply(revocation.clone()))
        .await?;
    let everywhere = fleet.car.now_ns();
    pause(300).await;
    let watches = end(fleet, &mut report).await?;
    fleet.tell(&at, Do::SlowDown(0)).await?;
    let calls = &watches.first().ok_or("the watch is gone")?.calls;
    let before = calls.iter().filter(|c| c.ended_ns < since);
    report.expect(
        before.clone().all(|c| c.error.is_none()),
        "calls failed before that",
    );
    let during: Vec<_> = (calls.iter())
        .filter(|c| c.sent_ns < since && c.ended_ns >= since)
        .collect();
    let answered = during.iter().filter(|c| c.error.is_none()).count();
    let after = calls.iter().filter(|c| c.sent_ns >= everywhere);
    let through = after.clone().filter(|c| c.error.is_none()).count();
    report.saw(format!(
        "the right is gone everywhere {:.0} ms after it was taken back. Of {} calls under way \
         {answered} were answered, and of {} made after that {through}",
        ms(everywhere - since),
        during.len(),
        after.count()
    ));
    report.expect(
        through == 0,
        format!("{through} calls got through without the right"),
    );
    Ok(report)
}

/// One computer's clock is wrong, all of it and not only the testbed's
/// timestamps. With what error does it still work?
async fn clock(fleet: &Fleet, profile: &Profile) -> Result<Report, Error> {
    const SECOND: i64 = 1_000;
    const YEAR: i64 = 365 * 24 * 60 * 60 * SECOND;
    // What a call allows for by itself: half the longest life of its proof.
    const ALWAYS: u64 = 15;
    let mut report = Report::default();
    if faketime().is_none() {
        report.saw("SKIPPED: this needs Linux with libfaketime");
        return Ok(report);
    }
    let (unit, service) = profile.race[2];
    let node = fleet.node_of(unit).to_owned();
    let to_it = one_call_each(fleet, Some(&node), &node);
    let to_it = to_it.first().ok_or("nobody calls it")?;
    let its = (node.clone(), unit.to_owned(), service.to_owned());
    for tolerance_secs in [0, 300] {
        let settings = Settings {
            tolerance_secs,
            age_secs: 60 * 60,
            ..fleet.settings.clone()
        };
        let fleet = fleet.again(settings).await?;
        report.saw(format!("Net lets clocks be {tolerance_secs} s apart"));
        let mut wrong_by = vec![20, -20];
        for secs in [1, 10, 45, 250, 400] {
            wrong_by.extend([secs * SECOND, -secs * SECOND]);
        }
        wrong_by.push(-56 * YEAR);
        for off_by in wrong_by {
            // It is off already if it did not start the last time.
            let _ = fleet.kill(&node);
            fleet.clocks.lock().insert(node.clone(), off_by);
            let name = [node.clone()];
            let woke = tokio::time::timeout(Duration::from_secs(4), fleet.wake(&name)).await;
            let mut broken = !matches!(woke, Ok(Ok(_)));
            let mut line = match woke {
                Ok(Ok(_)) => "it joins".to_owned(),
                Ok(Err(why)) => format!("{why:.160}"),
                Err(_) => "it does not join in 4 s".to_owned(),
            };
            for (what, (from, unit, service)) in [("calls from it", &its), ("to it", to_it)] {
                if fleet.tell(from, watch(unit, service)).await.is_err() {
                    continue;
                }
                pause(300).await;
                let Said::Calls(calls) = fleet.tell(from, Do::End).await? else {
                    return Err("no calls".into());
                };
                let calls = calls.first().ok_or("the watch is gone")?;
                let (all, bad) = (calls.calls.len(), failed(calls));
                // A rough cable loses some; a clock that is not allowed, all.
                broken |= bad > all / 2;
                let why = calls.calls.iter().find_map(|call| call.error.clone());
                line += &format!("; {what}: {} of {all}", all - bad);
                line += &why.map_or(String::new(), |why| format!(" ({why:.160})"));
            }
            let secs = off_by as f64 / 1_000.0;
            report.saw(format!("  {secs:+} s: {line}"));
            let allowed = off_by.unsigned_abs() < tolerance_secs.max(ALWAYS) * 1_000;
            report.expect(
                !broken || !allowed,
                format!("{secs:+} s is allowed, and breaks it"),
            );
        }
    }
    Ok(report)
}
