//! What a car sends while it drives: every unit reads the sensors it depends on
//! at the rate they change, beside cameras and an update.
//!
//! A bare UDP ping between two threads runs along, without Net. What it shows is
//! the machine's own: on macOS, loopback alone takes several milliseconds now and
//! then while the machine has little to do.

use std::collections::BTreeMap;
use std::fmt;
use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use net::adapter::net::{Reliability, StreamConfig, MAX_EVENT_SIZE};

use super::car::{every, noise, Car};
use super::runs::{Profile, Times};
use super::topology::{Error, Kind};

/// Sensors that change at least this often are for control.
const CONTROL_MS: u64 = 10;

/// Assumed, like every rate here: compressed, 30 pictures a second.
const PICTURE_BYTES: usize = 100_000;
const PICTURE_MS: u64 = 33;

const CAMERAS: u64 = 0x10_0000;
const UPDATE: u64 = 0x20_0000;
/// How much of an update is handed to Net at once.
const UPDATE_CHUNK: usize = 8;
/// A sender that waits this long will wait for ever.
const STUCK: Duration = Duration::from_secs(20);
/// What a gigabit link carries, less headers.
const LINK_BYTES_PER_SECOND: usize = 117_000_000;

/// What runs beside the calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Beside {
    Nothing,
    Cameras,
    /// To every node at once, all of it over the sender's gigabit link.
    CamerasAndUpdate,
    /// As fast as the nodes take it, which no car's network carries.
    CamerasAndFlood,
}

impl Beside {
    pub const ALL: [Self; 4] = [
        Self::Nothing,
        Self::Cameras,
        Self::CamerasAndUpdate,
        Self::CamerasAndFlood,
    ];

    pub fn named(name: &str) -> Option<Self> {
        let names = ["nothing", "cameras", "update", "flood"];
        let (_, beside) = names.into_iter().zip(Self::ALL).find(|(n, _)| *n == name)?;
        Some(beside)
    }
}

/// Reads that failed for one reason, and when the first and the last one did.
#[derive(Clone, Copy, Debug)]
pub struct Failed {
    pub times: usize,
    pub from: Duration,
    pub to: Duration,
}

/// By the caller's node, the provider's node and the error.
type Failures = BTreeMap<String, Failed>;

fn add_failures(all: &mut Failures, more: Failures) {
    for (why, one) in more {
        let all = all.entry(why).or_insert(Failed { times: 0, ..one });
        all.times += one.times;
        all.from = all.from.min(one.from);
        all.to = all.to.max(one.to);
    }
}

#[derive(Debug)]
pub struct Driven {
    /// Reads of sensors that change every 10 ms or more often.
    pub control: Times,
    pub control_late: usize,
    pub other: Times,
    pub other_late: usize,
    pub failures: Failures,
    /// The bare ping.
    pub machine: Times,
    pub took: Duration,
    pub pictures_sent: u64,
    /// With every part.
    pub pictures_whole: u64,
    /// Those of which Net did not take every part.
    pub pictures_refused: u64,
    pub update_bytes: u64,
    /// The longest that one of its senders waited to send [`UPDATE_CHUNK`].
    pub update_waited: Duration,
}

impl Driven {
    pub fn failed(&self) -> usize {
        self.failures.values().map(|one| one.times).sum()
    }
}

impl fmt::Display for Driven {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seconds = self.took.as_secs_f64();
        let rate = |times: &Times| times.count() as f64 / seconds;
        write!(
            f,
            "control: {}, {:.0}/s, {} late\n    other: {}, {:.0}/s, {} late; {} failed",
            self.control,
            rate(&self.control),
            self.control_late,
            self.other,
            rate(&self.other),
            self.other_late,
            self.failed()
        )?;
        let mut failures: Vec<_> = self.failures.iter().collect();
        failures.sort_by_key(|(_, one)| std::cmp::Reverse(one.times));
        for (why, one) in failures {
            let (from, to) = (one.from.as_secs_f64(), one.to.as_secs_f64());
            let times = one.times;
            write!(
                f,
                "\n    FAILED {times} times from {from:.1} s to {to:.1} s: {why}"
            )?;
        }
        write!(f, "\n    without Net: {}", self.machine)?;
        if self.pictures_sent > 0 {
            write!(
                f,
                "\n    pictures: {} of {} whole, {} refused",
                self.pictures_whole, self.pictures_sent, self.pictures_refused
            )?;
        }
        if self.update_bytes > 0 {
            let rate = self.update_bytes as f64 / 1e6 / seconds;
            let waited = self.update_waited;
            write!(
                f,
                "\n    update: {rate:.0} MB/s in all, waited {waited:.0?} at most"
            )?;
        }
        Ok(())
    }
}

/// Every unit reads each sensor it may read on another node, once per period of
/// that sensor. A read is late if the next one was due before its answer came.
pub async fn drive(
    car: &Arc<Car>,
    profile: &Profile,
    beside: Beside,
    time: Duration,
) -> Result<Driven, Error> {
    let stop = Arc::new(AtomicBool::new(false));
    let load = Load::start(car, profile, beside, &stop)?;
    let ping = {
        let stop = stop.clone();
        std::thread::spawn(move || ping(&stop))
    };
    let begun = Instant::now();
    let mut readers = Vec::new();
    for service in car.topology.services.values() {
        let sensor = service.endpoint.as_ref().filter(|e| e.kind == Kind::Sensor);
        let Some(sensor) = sensor else { continue };
        let callers = service.callers.iter();
        for unit in callers.filter(|unit| car.topology.crosses(unit, service)) {
            let (car, unit, name) = (car.clone(), unit.clone(), service.name.clone());
            let (host, period_ms, stop) = (service.host.clone(), sensor.period_ms, stop.clone());
            let phase = noise(readers.len() as u64) * period_ms as f64;
            readers.push(tokio::spawn(async move {
                let (mut times, mut late, mut failures) = (Times::new()?, 0, Failures::new());
                tokio::time::sleep(Duration::from_secs_f64(phase / 1e3)).await;
                let mut due = every(period_ms);
                while !stop.load(Ordering::Relaxed) {
                    due.tick().await;
                    let sent = Instant::now();
                    match car.call(&unit, &name, 0.0, Vec::new()).await {
                        Ok(_) => times.add(sent),
                        Err(error) => {
                            let at = begun.elapsed();
                            let (from, to) = (car.topology.node_of(&unit), &host);
                            let why = format!("{from} to {to}: {error:.200}");
                            let one = Failed {
                                times: 1,
                                from: at,
                                to: at,
                            };
                            add_failures(&mut failures, Failures::from([(why, one)]));
                        }
                    }
                    late += usize::from(sent.elapsed() > Duration::from_millis(period_ms));
                }
                Ok::<_, Error>((period_ms, times, late, failures))
            }));
        }
    }
    tokio::time::sleep(time).await;
    let took = begun.elapsed();
    stop.store(true, Ordering::Relaxed);
    let mut driven = Driven {
        control: Times::new()?,
        control_late: 0,
        other: Times::new()?,
        other_late: 0,
        failures: Failures::new(),
        machine: ping.join().map_err(|_| "the ping panicked")??,
        took,
        pictures_sent: 0,
        pictures_whole: 0,
        pictures_refused: 0,
        update_bytes: load.update_bytes.load(Ordering::Relaxed),
        update_waited: Duration::ZERO,
    };
    for reader in readers {
        let (period_ms, times, late, failures) = reader.await??;
        let (all, all_late) = match period_ms {
            ..=CONTROL_MS => (&mut driven.control, &mut driven.control_late),
            _ => (&mut driven.other, &mut driven.other_late),
        };
        all.merge(&times)?;
        *all_late += late;
        add_failures(&mut driven.failures, failures);
    }
    // The last pictures are still on their way: until none came for a while.
    let count = |of: &AtomicU64| of.load(Ordering::Relaxed);
    let mut quiet = 0;
    while quiet < 10 && count(&load.pictures_whole) < count(&load.pictures_sent) {
        let before = count(&load.pictures_whole);
        tokio::time::sleep(Duration::from_millis(20)).await;
        quiet = if count(&load.pictures_whole) == before {
            quiet + 1
        } else {
            0
        };
    }
    driven.pictures_sent = count(&load.pictures_sent);
    driven.pictures_whole = count(&load.pictures_whole);
    driven.pictures_refused = count(&load.pictures_refused);
    let waited = load.update_waited.clone();
    load.end().await?;
    driven.update_waited = Duration::from_micros(count(&waited));
    Ok(driven)
}

/// A datagram to another thread and back, every millisecond.
fn ping(stop: &AtomicBool) -> Result<Times, Error> {
    let (here, there) = (
        UdpSocket::bind("127.0.0.1:0")?,
        UdpSocket::bind("127.0.0.1:0")?,
    );
    here.connect(there.local_addr()?)?;
    there.connect(here.local_addr()?)?;
    let patience = Some(Duration::from_millis(100));
    here.set_read_timeout(patience)?;
    there.set_read_timeout(patience)?;
    std::thread::scope(|threads| {
        threads.spawn(|| {
            let mut data = [0; 256];
            while !stop.load(Ordering::Relaxed) {
                if let Ok(length) = there.recv(&mut data) {
                    let _ = there.send(&data[..length]);
                }
            }
        });
        let (mut times, mut data) = (Times::new()?, [0; 256]);
        while !stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(1));
            let sent = Instant::now();
            here.send(&data)?;
            if here.recv(&mut data).is_ok() {
                times.add(sent);
            }
        }
        Ok(times)
    })
}

#[derive(Default)]
struct Load {
    pictures_sent: Arc<AtomicU64>,
    pictures_whole: Arc<AtomicU64>,
    pictures_refused: Arc<AtomicU64>,
    update_bytes: Arc<AtomicU64>,
    /// In microseconds.
    update_waited: Arc<AtomicU64>,
    senders: Vec<tokio::task::JoinHandle<Result<(), Error>>>,
    /// Receivers, which end when dropped.
    receivers: Vec<net_sdk::mesh::StreamDataSubscription>,
}

impl Load {
    fn start(
        car: &Arc<Car>,
        profile: &Profile,
        beside: Beside,
        stop: &Arc<AtomicBool>,
    ) -> Result<Self, Error> {
        let mut load = Self::default();
        if beside == Beside::Nothing {
            return Ok(load);
        }
        for (n, (from, to)) in profile.cameras.iter().enumerate() {
            if car.topology.node_of(from) != car.topology.node_of(to) {
                load.camera(car, from, to, CAMERAS + n as u64, stop)?;
            }
        }
        if matches!(beside, Beside::CamerasAndUpdate | Beside::CamerasAndFlood) {
            let from = car.topology.node_of("telematics").to_owned();
            let chunks = LINK_BYTES_PER_SECOND / (UPDATE_CHUNK * MAX_EVENT_SIZE);
            let pace = Duration::from_secs(car.names().count() as u64 - 1) / chunks as u32;
            let pace = (beside == Beside::CamerasAndUpdate).then_some(pace);
            for (n, to) in car.names().filter(|to| **to != from).enumerate() {
                load.update(car, &from, to, UPDATE + n as u64, pace, stop)?;
            }
        }
        Ok(load)
    }

    fn camera(
        &mut self,
        car: &Arc<Car>,
        from: &str,
        to: &str,
        stream: u64,
        stop: &Arc<AtomicBool>,
    ) -> Result<(), Error> {
        let parts = PICTURE_BYTES.div_ceil(MAX_EVENT_SIZE);
        let whole = self.pictures_whole.clone();
        // The picture that is arriving, and how many parts of it have.
        let arriving = parking_lot::Mutex::new((0_u64, 0));
        let to = car.node_of(to);
        let to = &to.mesh;
        let receiver = to.on_stream_data(stream, move |event| {
            let Some(Ok(picture)) = event.payload.get(..8).map(<[u8; 8]>::try_from) else {
                return;
            };
            let picture = u64::from_le_bytes(picture);
            let mut arriving = arriving.lock();
            if arriving.0 != picture {
                *arriving = (picture, 0);
            }
            arriving.1 += 1;
            if arriving.1 == parts {
                whole.fetch_add(1, Ordering::Relaxed);
            }
        });
        (self.receivers).push(receiver.ok_or("the camera's stream is in use")?);
        let config = StreamConfig::new().with_reliability(Reliability::FireAndForget);
        let (car, from, to) = (car.clone(), from.to_owned(), to.node_id());
        let (stop, sent) = (stop.clone(), self.pictures_sent.clone());
        let refused = self.pictures_refused.clone();
        self.senders.push(tokio::spawn(async move {
            let from = car.node_of(&from);
            let mesh = &from.mesh;
            let open = mesh.open_stream(to, stream, config)?;
            let mut due = every(PICTURE_MS);
            let mut picture = 0_u64;
            while !stop.load(Ordering::Relaxed) {
                due.tick().await;
                picture += 1;
                let mut part = vec![0; PICTURE_BYTES / parts];
                part[..8].copy_from_slice(&picture.to_le_bytes());
                let part = Bytes::from(part);
                // A camera does not wait: what does not fit is lost.
                let took = mesh.send_on_stream(&open, &vec![part; parts]).await;
                refused.fetch_add(u64::from(took.is_err()), Ordering::Relaxed);
                sent.fetch_add(1, Ordering::Relaxed);
            }
            mesh.close_stream_handle(&open)?;
            Ok(())
        }));
        Ok(())
    }

    fn update(
        &mut self,
        car: &Arc<Car>,
        from: &str,
        to: &str,
        stream: u64,
        pace: Option<Duration>,
        stop: &Arc<AtomicBool>,
    ) -> Result<(), Error> {
        let bytes = self.update_bytes.clone();
        let waited = self.update_waited.clone();
        let to = car.node(to);
        let to = &to.mesh;
        let receiver = to.on_stream_data(stream, move |event| {
            bytes.fetch_add(event.payload.len() as u64, Ordering::Relaxed);
        });
        (self.receivers).push(receiver.ok_or("the update's stream is in use")?);
        let config = StreamConfig::new()
            .with_reliability(Reliability::Reliable)
            .with_scheduled(true);
        let (car, from, to, stop) = (car.clone(), from.to_owned(), to.node_id(), stop.clone());
        self.senders.push(tokio::spawn(async move {
            let from = car.node(&from);
            let mesh = &from.mesh;
            let open = mesh.open_stream(to, stream, config)?;
            let chunk = vec![Bytes::from(vec![0; MAX_EVENT_SIZE]); UPDATE_CHUNK];
            let mut due = pace.map(tokio::time::interval);
            while !stop.load(Ordering::Relaxed) {
                if let Some(due) = &mut due {
                    due.tick().await;
                }
                // A send that waits for the receiver outlives `stop`.
                let begun = Instant::now();
                let sent = tokio::time::timeout(STUCK, mesh.send_blocking(&open, &chunk));
                sent.await.map_err(|_| "the update got stuck")??;
                let took = begun.elapsed().as_micros() as u64;
                waited.fetch_max(took, Ordering::Relaxed);
            }
            mesh.close_stream_gracefully(&open, STUCK).await?;
            Ok(())
        }));
        Ok(())
    }

    async fn end(self) -> Result<(), Error> {
        for sender in self.senders {
            sender.await??;
        }
        Ok(())
    }
}
