//! What happens in a car, and what each part of it has to show.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::car::{every, Car, Started};
use super::topology::Error;

/// What was seen, and what of it should not have been.
#[derive(Debug, Default)]
pub struct Report {
    pub seen: Vec<String>,
    pub wrong: Vec<String>,
}

impl Report {
    fn saw(&mut self, line: impl Into<String>) {
        self.seen.push(line.into());
    }

    fn expect(&mut self, holds: bool, line: impl Into<String>) {
        if !holds {
            self.wrong.push(line.into());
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
    let watch = |rows: &[(&str, &String, &String)]| {
        (rows.iter())
            .map(|(_, unit, service)| Watch::start(car, unit, service))
            .collect::<Vec<_>>()
    };
    let (to_it, past_it) = (watch(&to_it), watch(&past_it));
    tokio::time::sleep(Duration::from_millis(300)).await;
    car.sleep(node).await?;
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
        report.expect(
            failed == 0,
            format!("{what}, without {node}: {failed} of {calls} failed, {gap:.0?} at most"),
        );
    }
    Ok((report, woke))
}
