//! A car with a process for each node, so that one can be killed, starved or
//! cut off while the others go on.
//!
//! The first process makes the car and starts the others. It tells them what to
//! do over a local TCP connection, as lines of JSON, and does nothing on Net
//! itself.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

use net::adapter::net::NodeStatus;

use super::bridge::{self, Crossed};
use super::car::{every, Car, Contact, Node, DEADLINE};
use super::cpu;
use super::network::{self, Cable, Network};
use super::runs::Profile;
use super::scenarios::brake_for;
use super::topology::{Error, Topology};

/// Set for the process of a node: where the first process listens, and which
/// node this is.
const CONTROL: &str = "VEHICLE_CONTROL";
/// The network namespace of the node, if it has one.
const NAMESPACE: &str = "VEHICLE_NAMESPACE";
/// How many threads a node runs on. A control unit has a few cores.
const WORKERS: usize = 2;
/// The stream of the sensor that sends by itself.
const PUSHED: u64 = 0x5E50;
const ANSWER_WITHIN: Duration = Duration::from_secs(60);

#[derive(Serialize, Deserialize)]
struct Hello {
    node: String,
}

/// What a process needs to be its node.
#[derive(Serialize, Deserialize)]
struct Setup {
    car: String,
    layout: String,
    directory: PathBuf,
    address: Option<String>,
    timing_ms: Option<(u64, u64)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Do {
    Dial(Vec<Contact>),
    ProveTo(Vec<u64>),
    BeInSubnetAt(Vec<u64>),
    Serve,
    /// Every service it may call on these nodes.
    Find(Vec<String>),
    /// Call this service once per period until [`Do::End`].
    Watch {
        unit: String,
        service: String,
        period_ms: u64,
        patience_ms: u64,
    },
    /// Look at something and brake because of it, until the node goes.
    Brake {
        unit: String,
        look: String,
        setpoint: f64,
    },
    /// End the watches, and hand over what they saw.
    End,
    Tape,
    Apply(Vec<u8>),
    SlowDown(u64),
    /// Keep every worker busy for this long at a time, with short breaks.
    Overload {
        busy_ms: u64,
        for_ms: u64,
    },
    /// Neither send to this address nor take anything from it, or do again.
    Cut {
        address: String,
        cut: bool,
    },
    Push {
        service: String,
        to: u64,
        flood: bool,
        limited: bool,
        for_ms: u64,
    },
    /// How many values of the pushed sensor came, since the last time.
    Heard,
    /// Which nodes it takes for suspect or failed.
    Doubts,
    Stop,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Said {
    Done,
    Up(Contact),
    Calls(Vec<Calls>),
    Tape(String),
    Crossed(Crossed),
    Heard(u64),
    Doubts {
        suspected: Vec<u64>,
        failed: Vec<u64>,
    },
    Wrong(String),
}

/// What one watch saw.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Calls {
    pub unit: String,
    pub service: String,
    pub calls: Vec<Call>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Call {
    pub sent_ns: u64,
    pub ended_ns: u64,
    /// `None` if it was answered.
    pub error: Option<String>,
}

// ---- the process of a node ----

/// Be a node, if this process was started for that. Then this does not return
/// before the car has gone.
pub fn be_a_node(profiles: &[&Profile]) -> Result<bool, Error> {
    let Ok(control) = std::env::var(CONTROL) else {
        return Ok(false);
    };
    let (address, node) = control.split_once(' ').ok_or("no node")?;
    // The first process is not on the node's network, and what is connected
    // stays so.
    let control = std::net::TcpStream::connect(address)?;
    control.set_nonblocking(true)?;
    if let Ok(namespace) = std::env::var(NAMESPACE) {
        network::enter(&namespace)?;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()?;
    runtime.block_on(serve_node(control, node, profiles))?;
    Ok(true)
}

struct Running {
    car: Arc<Car>,
    /// Until it serves.
    booted: tokio::sync::Mutex<Option<Node>>,
    name: String,
    watches: Mutex<Vec<Watching>>,
    heard: Arc<AtomicU64>,
    _hearing: Mutex<Vec<Box<dyn Send>>>,
}

struct Watching {
    stop: oneshot::Sender<()>,
    calls: tokio::task::JoinHandle<Calls>,
}

async fn serve_node(
    control: std::net::TcpStream,
    name: &str,
    profiles: &[&Profile],
) -> Result<(), Error> {
    let control = TcpStream::from_std(control)?;
    control.set_nodelay(true)?;
    let (from, mut to) = control.into_split();
    let mut lines = BufReader::new(from).lines();
    let hello = Hello { node: name.into() };
    write_line(&mut to, &hello).await?;
    let setup = lines.next_line().await?.ok_or("no setup")?;
    let setup: Setup = serde_json::from_str(&setup)?;
    // What time is it? It was the answer about halfway between.
    let asked = Instant::now();
    write_line(&mut to, &()).await?;
    let now_ns: u64 = serde_json::from_str(&lines.next_line().await?.ok_or("no time")?)?;
    let now_ns = now_ns + asked.elapsed().as_nanos() as u64 / 2;
    let profile = (profiles.iter().find(|p| p.name == setup.car)).ok_or("no such car")?;
    let topology = Topology::read(profile.topology, &setup.layout)?;
    let mut car = Car::open(setup.directory, name, topology, profile.policy, now_ns)?;
    car.timing_ms = setup.timing_ms;
    if let Some(address) = setup.address {
        car.place(name, address);
    }
    let node = car.boot(name).await?;
    let up = Said::Up(node.contact());
    let running = Arc::new(Running {
        car: Arc::new(car),
        booted: tokio::sync::Mutex::new(Some(node)),
        name: name.into(),
        watches: Mutex::default(),
        heard: Arc::default(),
        _hearing: Mutex::default(),
    });
    let (say, mut said) = mpsc::unbounded_channel::<(u64, Said)>();
    let _ = say.send((0, up));
    let writer = tokio::spawn(async move {
        while let Some(line) = said.recv().await {
            if write_line(&mut to, &line).await.is_err() {
                return;
            }
        }
    });
    while let Some(line) = lines.next_line().await? {
        let (id, what): (u64, Do) = serde_json::from_str(&line)?;
        let (running, say) = (running.clone(), say.clone());
        let last = matches!(what, Do::Stop);
        let doing = tokio::spawn(async move {
            let done = running.act(what).await;
            let _ = say.send((id, done.unwrap_or_else(|e| Said::Wrong(e.to_string()))));
        });
        if last {
            doing.await?;
            break;
        }
    }
    drop(say);
    let _ = tokio::time::timeout(Duration::from_secs(1), writer).await;
    Ok(())
}

async fn write_line(
    to: &mut (impl AsyncWriteExt + Unpin),
    line: &impl Serialize,
) -> Result<(), Error> {
    let mut line = serde_json::to_vec(line)?;
    line.push(b'\n');
    Ok(to.write_all(&line).await?)
}

impl Running {
    async fn act(&self, what: Do) -> Result<Said, Error> {
        let (car, name) = (&self.car, &self.name);
        match what {
            Do::Dial(others) => {
                let node = self.booted.lock().await;
                let node = node.as_ref().ok_or("it serves already")?;
                futures::future::try_join_all(others.iter().map(|to| node.dial(to))).await?;
            }
            Do::ProveTo(others) => match &*self.booted.lock().await {
                Some(node) => prove(node, &others).await?,
                None => prove(&car.node(name), &others).await?,
            },
            Do::BeInSubnetAt(others) => match &*self.booted.lock().await {
                Some(node) => settle(node, &others).await?,
                None => settle(&car.node(name), &others).await?,
            },
            Do::Serve => {
                let node = self.booted.lock().await.take();
                let node = car.put_on(node.ok_or("it serves already")?)?;
                let heard = self.heard.clone();
                let hearing = node.mesh.on_stream_data(PUSHED, move |_| {
                    heard.fetch_add(1, Ordering::Relaxed);
                });
                let hearing = hearing.ok_or("the sensor's stream is in use")?;
                self._hearing.lock().push(Box::new(hearing));
                node.mesh.announce_capabilities(Default::default()).await?;
            }
            Do::Find(at) => car.find(&car.node(name), &at).await?,
            Do::Watch {
                unit,
                service,
                period_ms,
                patience_ms,
            } => {
                let patience = Duration::from_millis(patience_ms);
                self.watch(unit, service, period_ms, patience);
            }
            Do::Brake {
                unit,
                look,
                setpoint,
            } => drop(brake_for(car, (&unit, &look), setpoint)),
            Do::End => {
                let watches = std::mem::take(&mut *self.watches.lock());
                let mut calls = Vec::new();
                for watch in watches {
                    let _ = watch.stop.send(());
                    calls.push(watch.calls.await?);
                }
                return Ok(Said::Calls(calls));
            }
            Do::Tape => return Ok(Said::Tape(car.tape().to_json_lines()?)),
            Do::Apply(revocation) => car.apply(&revocation).await?,
            Do::SlowDown(ms) => car.node(name).slow_down(ms),
            Do::Overload { busy_ms, for_ms } => overload(busy_ms, for_ms),
            Do::Cut { address, cut } => {
                let node = car.node(name);
                match cut {
                    true => node.mesh.block_peer(&address)?,
                    false => node.mesh.unblock_peer(&address)?,
                }
            }
            Do::Push {
                service,
                to,
                flood,
                limited,
                for_ms,
            } => {
                let endpoint = car.topology.services[&service].endpoint.as_ref();
                let period = endpoint.ok_or("not an endpoint")?.period_ms;
                let node = car.node(name);
                let crossed = bridge::run(
                    &node.mesh,
                    (to, PUSHED),
                    Duration::from_millis(period),
                    (flood, limited),
                    Duration::from_millis(for_ms),
                );
                return Ok(Said::Crossed(crossed.await?));
            }
            Do::Heard => return Ok(Said::Heard(self.heard.swap(0, Ordering::Relaxed))),
            Do::Doubts => {
                let node = car.node(name);
                let detector = node.mesh.node().failure_detector();
                let (mut suspected, mut failed) = (Vec::new(), Vec::new());
                for other in car.topology.nodes.keys().filter(|other| *other != name) {
                    let id = car.id_of(other);
                    match detector.status(id) {
                        NodeStatus::Suspected => suspected.push(id),
                        NodeStatus::Failed => failed.push(id),
                        _ => {}
                    }
                }
                return Ok(Said::Doubts { suspected, failed });
            }
            Do::Stop => car.sleep(name).await?,
        }
        Ok(Said::Done)
    }

    fn watch(&self, unit: String, service: String, period_ms: u64, patience: Duration) {
        let (stop, mut stopped) = oneshot::channel();
        let car = self.car.clone();
        let calls = tokio::spawn(async move {
            let (mut calls, mut due) = (Vec::new(), every(period_ms));
            loop {
                tokio::select! {
                    _ = due.tick() => {}
                    _ = &mut stopped => break,
                }
                let sent_ns = car.now_ns();
                let answer = car.call_within(patience, &unit, &service, 0.0, Vec::new());
                let error = answer.await.err().map(|error| error.to_string());
                calls.push(Call {
                    sent_ns,
                    ended_ns: car.now_ns(),
                    error,
                });
            }
            Calls {
                unit,
                service,
                calls,
            }
        });
        self.watches.lock().push(Watching { stop, calls });
    }
}

async fn prove(node: &Node, others: &[u64]) -> Result<(), Error> {
    let all = others.iter().map(|id| node.prove_identity_to(*id));
    futures::future::try_join_all(all).await?;
    Ok(())
}

async fn settle(node: &Node, others: &[u64]) -> Result<(), Error> {
    let all = others
        .iter()
        .map(|id| node.mesh.wait_in_subnet(*id, DEADLINE));
    futures::future::try_join_all(all).await?;
    Ok(())
}

/// Something on this computer takes all of its time and lets go only briefly.
fn overload(busy_ms: u64, for_ms: u64) {
    let until = Instant::now() + Duration::from_millis(for_ms);
    for _ in 0..WORKERS {
        tokio::spawn(async move {
            while Instant::now() < until {
                let busy = Instant::now() + Duration::from_millis(busy_ms);
                while Instant::now() < busy {
                    std::hint::spin_loop();
                }
                tokio::task::yield_now().await;
            }
        });
    }
}

// ---- the first process ----

/// The library that gives a process another clock, on Linux where it is
/// installed (Debian: `apt install faketime`).
pub fn faketime() -> Option<PathBuf> {
    let there = std::fs::read_dir("/usr/lib").ok()?.flatten();
    let mut files = there.map(|dir| dir.path().join("faketime/libfaketime.so.1"));
    files.find(|file| cfg!(target_os = "linux") && file.exists())
}

type Waiting = Arc<Mutex<BTreeMap<u64, oneshot::Sender<Said>>>>;

struct Process {
    process: Child,
    say: mpsc::UnboundedSender<(u64, Do)>,
    waiting: Waiting,
    contact: Contact,
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// The car's seed, and how its nodes run: as this program, started again with
/// `arguments`.
#[derive(Clone, Default)]
pub struct Settings {
    pub seed: u64,
    pub skew_ms: BTreeMap<String, i64>,
    pub timing_ms: Option<(u64, u64)>,
    /// How far apart Net lets clocks be.
    pub tolerance_secs: u64,
    /// How long ago the car was made: by so much the clocks of its nodes are
    /// ahead of the one that dated their certificates.
    pub age_secs: i64,
    /// Only the gateway reaches the nodes of every domain, by such cables or on
    /// loopback.
    pub domains: bool,
    pub cable: Option<Cable>,
    /// What each node has of one processor core, in percent.
    pub cpu: Option<u32>,
    pub arguments: Vec<String>,
}

pub struct Fleet {
    pub car: Car,
    profile: &'static Profile,
    layout: String,
    pub settings: Settings,
    listener: TcpListener,
    /// Processes that have not said yet which node they are.
    starting: Mutex<BTreeMap<String, Child>>,
    on: Mutex<BTreeMap<String, Process>>,
    /// By how many milliseconds the clock of a node's whole process is wrong,
    /// from its next start on.
    pub clocks: Mutex<BTreeMap<String, i64>>,
    /// Where each node was the last time.
    addresses: Mutex<BTreeMap<String, String>>,
    next: AtomicU64,
}

/// How long each part of a node's start took, from the start of its process.
#[derive(Clone, Copy, Debug)]
pub struct Woke {
    pub up: Duration,
    /// It has a session with every other node.
    pub dialed: Duration,
    /// Each has proven to the other whom it belongs to.
    pub proven: Duration,
    /// And they are in their subnets.
    pub connected: Duration,
    pub serving: Duration,
    pub found: Duration,
}

impl Fleet {
    pub async fn start(
        profile: &'static Profile,
        layout: &str,
        settings: Settings,
    ) -> Result<(Self, Woke), Error> {
        let topology = Topology::read(profile.topology, layout)?;
        let network = settings
            .domains
            .then(|| Network::new(&topology, settings.cable));
        let mut fleet = Self {
            car: {
                let Settings {
                    seed,
                    skew_ms,
                    tolerance_secs,
                    ..
                } = &settings;
                Car::provision(topology, profile.policy, *seed, skew_ms, *tolerance_secs).await?
            },
            profile,
            layout: layout.into(),
            settings,
            listener: TcpListener::bind("127.0.0.1:0").await?,
            starting: Mutex::default(),
            on: Mutex::default(),
            clocks: Mutex::default(),
            addresses: Mutex::default(),
            next: AtomicU64::new(1),
        };
        fleet.car.network = network.transpose()?;
        let all: Vec<_> = fleet.car.names().cloned().collect();
        for name in &all {
            fleet.car.save(name)?;
        }
        let woke = fleet.wake(&all).await?;
        Ok((fleet, woke))
    }

    /// Another car of the same kind, with other settings.
    pub async fn again(&self, settings: Settings) -> Result<Self, Error> {
        Ok(Self::start(self.profile, &self.layout, settings).await?.0)
    }

    /// Start the processes of these nodes, and wait until they and the others
    /// can call each other.
    pub async fn wake(&self, names: &[String]) -> Result<Woke, Error> {
        let start = Instant::now();
        let before: Vec<_> = self.names();
        for name in names {
            self.spawn(name)?;
        }
        // They come in any order.
        let mut streams = Vec::new();
        for _ in names {
            let begun = Instant::now();
            loop {
                let soon = Duration::from_millis(100);
                if let Ok(stream) = tokio::time::timeout(soon, self.listener.accept()).await {
                    streams.push(stream?.0);
                    break;
                }
                if begun.elapsed() > ANSWER_WITHIN {
                    return Err("a process says nothing".into());
                }
            }
        }
        let greeted = streams.into_iter().map(|stream| self.greet(stream));
        let greeted = futures::future::try_join_all(greeted).await?;
        self.on.lock().extend(greeted);
        let up = start.elapsed();
        let contacts: BTreeMap<_, _> = (self.on.lock().iter())
            .map(|(name, process)| (name.clone(), process.contact.clone()))
            .collect();
        // First those they reach without the gateway: the others need it.
        for direct in [true, false] {
            let others = |name: &String| -> Vec<Contact> {
                let new = names.iter().take_while(|other| *other != name);
                (before.iter().chain(new))
                    .filter(|other| self.direct(name, other) == direct)
                    .map(|other| Contact {
                        address: self.address(name, other),
                        ..contacts[other].clone()
                    })
                    .collect()
            };
            self.each(names, |name| Do::Dial(others(name))).await?;
        }
        let dialed = start.elapsed();
        let all: Vec<_> = contacts.keys().cloned().collect();
        // Those that were there already have to do only with the new ones.
        let concerned = |name: &String| -> Vec<String> {
            let of = if names.contains(name) { &all } else { names };
            of.iter().filter(|other| *other != name).cloned().collect()
        };
        let ids = |name: &String| concerned(name).iter().map(|o| contacts[o].id).collect();
        self.each(&all, |name| Do::ProveTo(ids(name))).await?;
        let proven = start.elapsed();
        self.each(&all, |name| Do::BeInSubnetAt(ids(name))).await?;
        let connected = start.elapsed();
        self.each(names, |_| Do::Serve).await?;
        let serving = start.elapsed();
        self.each(&all, |name| Do::Find(concerned(name))).await?;
        Ok(Woke {
            up,
            dialed,
            proven,
            connected,
            serving,
            found: start.elapsed(),
        })
    }

    fn spawn(&self, name: &str) -> Result<(), Error> {
        let control = format!("{} {name}", self.listener.local_addr()?);
        let mut command = Command::new(std::env::current_exe()?);
        command
            .args(&self.settings.arguments)
            .env(CONTROL, control)
            .stdout(std::process::Stdio::null());
        let network = self.car.network.as_ref();
        if let Some(namespace) = network.and_then(|network| network.namespace(name)) {
            command.env(NAMESPACE, namespace);
        }
        let wrong_by = self.clocks.lock().get(name).copied().unwrap_or(0);
        let ahead_ms = self.settings.age_secs * 1_000 + wrong_by;
        if ahead_ms != 0 {
            let library = faketime().ok_or("no libfaketime")?;
            command
                .env("LD_PRELOAD", library)
                .env("FAKETIME", format!("{:+.3}s", ahead_ms as f64 / 1_000.0))
                // Time still passes at the right speed.
                .env("FAKETIME_DONT_FAKE_MONOTONIC", "1");
        }
        let process = command.spawn()?;
        if let Some(percent) = self.settings.cpu {
            cpu::limit(process.id(), percent)?;
        }
        self.starting.lock().insert(name.to_owned(), process);
        Ok(())
    }

    async fn greet(&self, stream: TcpStream) -> Result<(String, Process), Error> {
        stream.set_nodelay(true)?;
        let (from, mut to) = stream.into_split();
        let mut lines = BufReader::new(from).lines();
        let hello = lines.next_line().await?.ok_or("no hello")?;
        let Hello { node } = serde_json::from_str(&hello)?;
        let process = self.starting.lock().remove(&node);
        let process = process.ok_or_else(|| format!("{node} was not started"))?;
        let setup = Setup {
            car: self.profile.name.into(),
            layout: self.layout.clone(),
            directory: self.car.save(&node)?,
            timing_ms: self.settings.timing_ms,
            address: (self.car.network.as_ref())
                .and_then(|network| network.listens(&node))
                .or_else(|| self.addresses.lock().get(&node).cloned()),
        };
        write_line(&mut to, &setup).await?;
        lines.next_line().await?.ok_or("no question")?;
        write_line(&mut to, &self.car.now_ns()).await?;
        let up = tokio::time::timeout(ANSWER_WITHIN, lines.next_line()).await??;
        let up = up.ok_or_else(|| format!("{node} does not start"))?;
        let (_, Said::Up(contact)) = serde_json::from_str::<(u64, Said)>(&up)? else {
            return Err(format!("{node} said {up}").into());
        };
        (self.addresses.lock()).insert(node.clone(), contact.address.clone());
        let (say, mut said) = mpsc::unbounded_channel();
        let waiting = Waiting::default();
        tokio::spawn(async move {
            while let Some(line) = said.recv().await {
                if write_line(&mut to, &line).await.is_err() {
                    return;
                }
            }
        });
        let answers = waiting.clone();
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok((id, said)) = serde_json::from_str::<(u64, Said)>(&line) else {
                    break;
                };
                if let Some(answer) = answers.lock().remove(&id) {
                    let _ = answer.send(said);
                }
            }
            // Whoever still waits learns that nothing will come.
            answers.lock().clear();
        });
        let process = Process {
            process,
            say,
            waiting,
            contact,
        };
        Ok((node, process))
    }

    pub fn names(&self) -> Vec<String> {
        self.on.lock().keys().cloned().collect()
    }

    /// Where `from` sends what is for `to`.
    pub fn address(&self, from: &str, to: &str) -> String {
        let network = self.car.network.as_ref();
        let next = network.map_or(to, |network| network.next(from, to));
        let address = network.and_then(|network| network.address(from, next));
        address.unwrap_or_else(|| self.on.lock()[next].contact.address.clone())
    }

    /// Whether they reach each other without the gateway's help.
    pub fn direct(&self, one: &str, other: &str) -> bool {
        let network = self.car.network.as_ref();
        network.is_none_or(|network| network.direct(one, other))
    }

    pub fn node_of(&self, unit: &str) -> &str {
        self.car.topology.node_of(unit)
    }

    pub async fn tell(&self, node: &str, what: Do) -> Result<Said, Error> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let on = self.on.lock();
            let process = on.get(node).ok_or_else(|| format!("{node} is off"))?;
            process.waiting.lock().insert(id, tx);
            process.say.send((id, what))?;
        }
        let said = tokio::time::timeout(ANSWER_WITHIN, rx).await?;
        match said.map_err(|_| format!("{node} went away"))? {
            Said::Wrong(why) => Err(format!("{node}: {why}").into()),
            said => Ok(said),
        }
    }

    /// Tell each of `names` something at once.
    pub async fn each(
        &self,
        names: &[String],
        what: impl Fn(&String) -> Do,
    ) -> Result<Vec<Said>, Error> {
        let all = names.iter().map(|name| self.tell(name, what(name)));
        futures::future::try_join_all(all).await
    }

    /// End the process of a node, without a word to anyone. Returns when.
    pub fn kill(&self, node: &str) -> Result<u64, Error> {
        let process = self.on.lock().remove(node);
        let process = process.or_else(|| {
            // Or it did not get as far as that.
            self.starting.lock().remove(node);
            None
        });
        let mut process = process.ok_or_else(|| format!("{node} is off"))?;
        let at = self.car.now_ns();
        process.process.kill()?;
        Ok(at)
    }
}
