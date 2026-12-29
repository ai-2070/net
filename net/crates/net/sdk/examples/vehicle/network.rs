//! A network for each domain of the car, joined only at its gateway.
//!
//! A domain is the first number of a node's subnet. With cables, each node has a
//! network namespace of its own, with one cable to the switch of its domain; the
//! gateway has a cable to every switch. Nothing forwards between domains but Net
//! on the gateway. That is Linux only, and it takes the right to make namespaces:
//! see `linux.sh`. Without cables all nodes are on loopback, and only know each
//! other's address inside a domain.

use std::collections::BTreeMap;
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use super::topology::{Error, Topology};

const PORT: u16 = 9_000;
/// The gateway's cables are this much faster.
const BACKBONE: u32 = 10;
/// How long the switch may take until it forwards.
const READY_WITHIN: Duration = Duration::from_secs(5);
/// How many packets wait at the end of a cable. The next one is lost.
const QUEUE: u32 = 200;

/// What a cable does to packets.
#[derive(Clone, Copy, Debug, Default)]
pub struct Cable {
    /// Each way.
    pub delay_us: u32,
    /// Of a hundred packets a node sends.
    pub loss: f64,
    /// 0 is as fast as the machine.
    pub mbit: u32,
}

#[derive(Debug)]
pub struct Network {
    /// Of this car's namespaces, if it has cables.
    prefix: Option<String>,
    gateway: String,
    /// For each node, its number and its domains.
    places: BTreeMap<String, (usize, Vec<u8>)>,
}

impl Network {
    pub fn new(topology: &Topology, cable: Option<Cable>) -> Result<Self, Error> {
        static CARS: AtomicU32 = AtomicU32::new(0);
        let car = CARS.fetch_add(1, Ordering::Relaxed);
        let all: Vec<_> = topology.domains().into_iter().collect();
        let places = (topology.nodes.keys().zip(1..))
            .map(|(node, n)| {
                let domains = match node == topology.gateway() {
                    true => all.clone(),
                    false => vec![topology.domain_of(node)],
                };
                (node.clone(), (n, domains))
            })
            .collect();
        let network = Self {
            prefix: cable.map(|_| format!("car-{}-{car}", std::process::id())),
            gateway: topology.gateway().into(),
            places,
        };
        if let (Some(cable), Some(prefix)) = (cable, &network.prefix) {
            network.make(prefix, &all, cable)?;
        }
        Ok(network)
    }

    fn make(&self, prefix: &str, domains: &[u8], cable: Cable) -> Result<(), Error> {
        let switch = format!("{prefix}-switch");
        let mut root = format!("netns add {switch}\n");
        let mut switched = String::new();
        for domain in domains {
            switched += &format!("link add sw{domain} type bridge\nlink set sw{domain} up\n");
        }
        let mut switch_queues = String::new();
        for (node, (n, own)) in &self.places {
            let space = format!("{prefix}-{node}");
            root += &format!("netns add {space}\n");
            let mut inside = "link set lo up\n".to_owned();
            let mut queues = String::new();
            for domain in own {
                let (cable_end, port) = (format!("eth{domain}"), format!("p{domain}x{n}"));
                root += &format!(
                    "link add {cable_end} netns {space} type veth peer name {port} netns {switch}\n"
                );
                inside += &format!(
                    "addr add {}/24 dev {cable_end}\nlink set {cable_end} up\n",
                    ip(*domain, *n)
                );
                switched += &format!("link set {port} master sw{domain}\nlink set {port} up\n");
                let mbit = cable.mbit * if own.len() > 1 { BACKBONE } else { 1 };
                let queue = |dev: &str, loss: f64| {
                    let mut queue = String::new();
                    let mut at = "root";
                    if mbit > 0 {
                        // What it may send at once: that of two of the kernel's
                        // milliseconds, or it does not reach its rate.
                        let (burst, waits) = (2 * mbit * 125 + 2_000, QUEUE * 1_500);
                        queue += &format!(
                            "qdisc add dev {dev} root handle 1: tbf rate {mbit}mbit burst {burst} \
                             limit {waits}\n"
                        );
                        at = "parent 1:1";
                    }
                    if loss > 0.0 || cable.delay_us > 0 {
                        let mut netem = format!("limit {QUEUE} loss {loss}%");
                        if cable.delay_us > 0 {
                            netem += &format!(" delay {}us", cable.delay_us);
                        }
                        queue += &format!("qdisc add dev {dev} {at} netem {netem}\n");
                    }
                    queue
                };
                if cable.delay_us > 0 || cable.loss > 0.0 || cable.mbit > 0 {
                    queues += &queue(&cable_end, cable.loss);
                    // Lost once on the way, not again at the other end.
                    switch_queues += &queue(&port, 0.0);
                }
            }
            // Before the switch's side, which needs the cables to be there.
            batch("ip", None, &root)?;
            root.clear();
            batch("ip", Some(&space), &inside)?;
            batch("tc", Some(&space), &queues)?;
        }
        batch("ip", Some(&switch), &switched)?;
        forward_only(&switch)?;
        batch("tc", Some(&switch), &switch_queues)?;
        // The kernel takes up to a second to let a new port take part.
        let ports: usize = self.places.values().map(|(_, own)| own.len()).sum();
        let until = Instant::now() + READY_WITHIN;
        loop {
            let show = ["-n", &switch, "-d", "link", "show", "type", "bridge_slave"];
            let shown = Command::new("ip").args(show).output()?;
            let shown = String::from_utf8_lossy(&shown.stdout).into_owned();
            if shown.matches("state forwarding").count() == ports {
                return Ok(());
            }
            if Instant::now() > until {
                return Err(format!("not every port of the switch is ready: {shown}").into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn namespace(&self, node: &str) -> Option<String> {
        let prefix = self.prefix.as_ref()?;
        Some(format!("{prefix}-{node}"))
    }

    /// Where `node` listens, if that is fixed.
    pub fn listens(&self, node: &str) -> Option<String> {
        self.prefix.as_ref()?;
        let (n, domains) = &self.places[node];
        Some(match domains[..] {
            [domain] => format!("{}:{PORT}", ip(domain, *n)),
            _ => format!("0.0.0.0:{PORT}"),
        })
    }

    /// The domain both are in.
    fn shared(&self, one: &str, other: &str) -> Option<u8> {
        let (one, other) = (&self.places[one].1, &self.places[other].1);
        one.iter().copied().find(|domain| other.contains(domain))
    }

    /// Whether they reach each other without the gateway's help.
    pub fn direct(&self, one: &str, other: &str) -> bool {
        self.shared(one, other).is_some()
    }

    /// The node to which `from` sends what is for `to`: that one, or the
    /// gateway.
    pub fn next<'a>(&'a self, from: &str, to: &'a str) -> &'a str {
        match self.direct(from, to) {
            true => to,
            false => &self.gateway,
        }
    }

    /// Where `from` reaches `to`, which it does directly, if that is fixed.
    pub fn address(&self, from: &str, to: &str) -> Option<String> {
        self.prefix.as_ref()?;
        let domain = self.shared(from, to)?;
        Some(format!("{}:{PORT}", ip(domain, self.places[to].0)))
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        for node in self.places.keys().map(String::as_str).chain(["switch"]) {
            let Some(namespace) = self.namespace(node) else {
                return;
            };
            let gone = Command::new("ip")
                .args(["netns", "del", &namespace])
                .stderr(Stdio::null())
                .status();
            drop(gone);
        }
    }
}

fn ip(domain: u8, n: usize) -> String {
    format!("10.0.{domain}.{n}")
}

/// A bridge of Linux can hand what it forwards to the firewall, which puts the
/// pieces of a large datagram together first and drops them when it has no more
/// room. Docker turns that on for every namespace. A switch does no such thing.
fn forward_only(switch: &str) -> Result<(), Error> {
    const OFF: &str = "cd /proc/sys/net/bridge 2>/dev/null || exit 0
        mount -o remount,rw /proc/sys
        for call in iptables ip6tables arptables; do echo 0 > bridge-nf-call-$call || exit 1; done";
    let run = ["netns", "exec", switch, "sh", "-c", OFF];
    let done = Command::new("ip").args(run).output()?;
    match done.status.success() {
        true => Ok(()),
        false => Err(format!("the switch: {}", String::from_utf8_lossy(&done.stderr)).into()),
    }
}

/// `ip` or `tc`, in a namespace, for all these lines at once.
fn batch(program: &str, space: Option<&str>, lines: &str) -> Result<(), Error> {
    if lines.is_empty() {
        return Ok(());
    }
    let mut command = Command::new(program);
    if let Some(space) = space {
        command.args(["-n", space]);
    }
    let mut running = (command.args(["-batch", "-"]).stdin(Stdio::piped()))
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("{program}: {error}"))?;
    let mut input = running.stdin.take().ok_or("no input")?;
    input.write_all(lines.as_bytes())?;
    drop(input);
    let done = running.wait_with_output()?;
    match done.status.success() {
        true => Ok(()),
        false => Err(format!("{program}: {}", String::from_utf8_lossy(&done.stderr)).into()),
    }
}

/// Every socket this thread, or one it starts, makes from now on is in
/// `namespace`.
#[cfg(target_os = "linux")]
pub fn enter(namespace: &str) -> Result<(), Error> {
    use std::os::fd::AsFd;
    let space = std::fs::File::open(format!("/run/netns/{namespace}"))?;
    let network = Some(rustix::thread::LinkNameSpaceType::Network);
    Ok(rustix::thread::move_into_link_name_space(
        space.as_fd(),
        network,
    )?)
}

#[cfg(not(target_os = "linux"))]
pub fn enter(_: &str) -> Result<(), Error> {
    Err("a network for each domain takes Linux".into())
}
