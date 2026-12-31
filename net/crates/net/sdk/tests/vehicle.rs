//! The `vehicle` example's car: who can call what, who gets the brakes, and
//! whether a run can be decided again from its tape.
#![cfg(all(feature = "net", feature = "cortex"))]

#[path = "../examples/vehicle/arbiter.rs"]
mod arbiter;
#[allow(dead_code)]
#[path = "../examples/vehicle/bridge.rs"]
mod bridge;
// The example measures and prints more than is asserted here.
#[allow(dead_code)]
#[path = "../examples/vehicle/car.rs"]
mod car;
#[allow(dead_code)]
#[path = "../examples/vehicle/cpu.rs"]
mod cpu;
#[allow(dead_code)]
#[path = "../examples/vehicle/faults.rs"]
mod faults;
#[allow(dead_code)]
#[path = "../examples/vehicle/fleet.rs"]
mod fleet;
#[allow(dead_code)]
#[path = "../examples/vehicle/loads.rs"]
mod loads;
#[allow(dead_code)]
#[path = "../examples/vehicle/network.rs"]
mod network;
#[allow(dead_code)]
#[path = "../examples/vehicle/runs.rs"]
mod runs;
#[allow(dead_code)]
#[path = "../examples/vehicle/scenarios.rs"]
mod scenarios;
#[allow(dead_code)]
#[path = "../examples/vehicle/topology.rs"]
mod topology;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arbiter::{Arbiter, Event, Policy, Tape};
use car::Car;
use fleet::{Fleet, Settings};
use network::Network;
use runs::{Profile, G90, W214};
use tokio::sync::RwLock;
use topology::{Evidence, Topology};

/// Whoever measures time has the machine alone, and the others share it. Under
/// nextest each test is a process, and `.config/nextest.toml` keeps them apart.
static MACHINE: RwLock<()> = RwLock::const_new(());

fn topology(profile: &Profile, layout: &str) -> Topology {
    Topology::read(profile.topology, layout).expect("a topology")
}

/// Every unit against every service: the answer is the topology's, also for a
/// unit with a grant for everything. The one gap is units that share a node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_g90_answers_a_call_only_where_its_topology_says() {
    check_every_call(&G90, "specialized").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_w214_answers_a_call_only_where_its_topology_says() {
    check_every_call(&W214, "specialized").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn so_does_a_g90_with_central_computers() {
    check_every_call(&G90, "central").await;
}

/// With a node for each unit, no unit can use the rights of another.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_gets_through_central_computers_that_are_partitioned() {
    check_every_call(&G90, "central_partitioned").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_gets_through_a_w214_whose_cockpit_is_partitioned() {
    check_every_call(&W214, "partitioned").await;
}

/// With a network for each domain, joined at the gateway. Nodes of different
/// domains have no session but through it, and nothing else changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_g90_of_separate_domains_answers_the_same() {
    check_every_call_in(&G90, "specialized", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_w214_of_separate_domains_answers_the_same() {
    check_every_call_in(&W214, "specialized", true).await;
}

async fn check_every_call(profile: &Profile, layout: &str) {
    check_every_call_in(profile, layout, false).await;
}

async fn check_every_call_in(profile: &Profile, layout: &str, domains: bool) {
    let _machine = MACHINE.read().await;
    let topology = topology(profile, layout);
    let sources = topology.evidence();
    println!("evidence: {sources:?}");
    assert!(sources[&Evidence::Maker] > 0 && sources[&Evidence::Assumed] > 0);
    let (mut declared, mut shared) = (0, 0);
    for service in topology.services.values() {
        for unit in topology
            .units
            .keys()
            .filter(|u| topology.crosses(u, service))
        {
            let callers = topology.calling_nodes(service);
            match topology.may_call(unit, service) {
                true => declared += 1,
                false => shared += usize::from(callers.contains(topology.node_of(unit))),
            }
        }
    }
    let pairs = topology.units.len() * topology.services.len();
    let partitioned = topology.nodes.values().all(|place| place.units.len() <= 1);
    assert_eq!(shared == 0, partitioned, "what sharing a computer opens");

    let skew = BTreeMap::new();
    let network = domains.then(|| Network::new(&topology, None).expect("a network"));
    let car = Car::start(topology, profile.policy, 1, &skew, network).await;
    let car = car.expect("the car starts");
    if let Some(network) = &car.network {
        check_paths(&car, network);
    }
    // The announcements of a node with 50 services took 10 s to go out.
    let found = car.started.found;
    assert!(found < Duration::from_secs(5), "found after {found:?}");

    let matrix = runs::matrix(&car).await;
    println!("{matrix}");
    assert!(matrix.wrong.is_empty(), "{matrix}");
    assert_eq!((matrix.allowed, matrix.shared_computer), (declared, shared));
    // Every pair was tried.
    let tried = matrix.allowed + matrix.refused + matrix.shared_computer + matrix.inside;
    assert_eq!(tried, pairs);
}

/// Between domains, every packet goes to the gateway's address.
fn check_paths(car: &Car, network: &Network) {
    let gateway = car.topology.gateway();
    let at = |name: &str| car.node(name).mesh.local_addr();
    let mut through = 0;
    for from in car.names() {
        for to in car.names().filter(|to| *to != from) {
            let sends_to = car.node(from).mesh.node().peer_addr(car.id_of(to));
            let sends_to = sends_to.expect("a session");
            let next = network.next(from, to);
            assert_eq!(sends_to, at(next), "{from} to {to}");
            through += usize::from(next == gateway && to != gateway);
        }
    }
    assert!(through > 0, "every node is in one domain");
}

/// Three units race for the brakes, with clocks up to 40 ms apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_race_is_decided_the_same_from_its_tape() {
    let _machine = MACHINE.write().await;
    let skew = [("assistance", 40), ("brake", -20)].map(|(node, ms)| (node.to_string(), ms));
    let skew = BTreeMap::from(skew);
    let car = Car::start(topology(&G90, "specialized"), G90.policy, 7, &skew, None).await;
    let car = car.expect("the car starts");
    runs::race(&car, &G90, 7).await.expect("everyone may ask");
    let tape = car.tape();
    println!("{}", runs::handovers(&tape));

    let text = tape.to_json_lines().expect("a tape is JSON");
    let read = Tape::from_json_lines(&text).expect("and is read back");
    for _ in 0..2 {
        let again = read.replay(G90.policy).expect("the same rules");
        assert_eq!(again.to_json_lines().expect("JSON"), text);
    }
    let other = G90.policy.replace("\"valid_ms\": 100", "\"valid_ms\": 101");
    assert!(read.replay(&other).is_err(), "decided by other rules");

    let applied: Vec<_> = tape
        .lines
        .iter()
        .filter_map(|l| l.applied.as_ref())
        .collect();
    for unit in ["parking", "assistance", "dynamics"] {
        let held = applied.iter().any(|a| a.holder.as_deref() == Ok(unit));
        assert!(held, "{unit} never had the brakes");
    }
    let last = applied.last().expect("somebody had the brakes");
    assert_eq!(last.holder, Err("driver_only".into()), "they were released");

    // What the requests were based on. The dynamics manager reads the wheels
    // from a node whose clock is 20 ms behind its own.
    let inputs: Vec<_> = applied.iter().flat_map(|a| &a.inputs).collect();
    assert!(!inputs.is_empty());
    for input in &inputs {
        assert!(
            input.bounded_ns >= input.true_ns,
            "older than its bound: {input:?}"
        );
    }
    let wheels = inputs.iter().find(|i| i.service == "brake.wheel_speed.fl");
    let wheels = wheels.expect("the dynamics manager looked at them");
    let error = wheels.claimed_ns - wheels.true_ns as i64;
    assert!((19_000_000..=21_000_000).contains(&error), "{wheels:?}");
}

/// Everything that happens to a car, one after another, with clocks up to
/// 60 ms apart. What is too slow is not checked: this machine may be busy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_g90_gets_through_every_scenario() {
    check_scenarios(&G90, "specialized", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_w214_gets_through_every_scenario() {
    check_scenarios(&W214, "partitioned", false).await;
}

/// Also with a network for each domain, where a node that restarts finds the
/// others, and is found, through the gateway.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_w214_of_separate_domains_gets_through_every_scenario() {
    check_scenarios(&W214, "specialized", true).await;
}

async fn check_scenarios(profile: &Profile, layout: &str, domains: bool) {
    let _machine = MACHINE.write().await;
    let skew = [("assistance", 40), ("brake", -20), ("dynamics", 25)];
    let skew = BTreeMap::from(skew.map(|(node, ms)| (node.to_string(), ms)));
    let topology = topology(profile, layout);
    let network = domains.then(|| Network::new(&topology, None).expect("a network"));
    let car = Car::start(topology, profile.policy, 3, &skew, network).await;
    let car = Arc::new(car.expect("the car starts"));
    for name in scenarios::ALL {
        let report = scenarios::run(name, &car, profile).await;
        let report = report.unwrap_or_else(|error| panic!("{name}: {error}"));
        println!("{name}\n{report}");
        assert!(report.wrong.is_empty(), "{name}\n{report}");
    }
    let tape = car.tape();
    let again = tape.replay(profile.policy).expect("the same rules");
    assert!(
        again.lines == tape.lines,
        "decided differently from the tape"
    );
}

/// Not a test: [`fleet_of`] starts this program again for each node of its car,
/// and this is where that becomes the node.
#[test]
fn a_node_of_a_fleet() {
    fleet::be_a_node(&runs::PROFILES).expect("a node");
}

async fn fleet_of(profile: &'static Profile, layout: &str, domains: bool) -> Fleet {
    let settings = Settings {
        seed: 5,
        domains,
        arguments: ["a_node_of_a_fleet", "--exact"].map(String::from).into(),
        ..Settings::default()
    };
    let fleet = Fleet::start(profile, layout, settings).await;
    fleet.expect("the car starts").0
}

/// What goes wrong ends as the car's policy says. How long Net's own timers
/// need is left out, as that says more about how busy this machine is, and so
/// is another clock, which not every machine can give a process.
async fn check_faults(profile: &'static Profile, domains: bool) {
    let _machine = MACHINE.write().await;
    let fleet = fleet_of(profile, "specialized", domains).await;
    for name in faults::ALL
        .into_iter()
        .filter(|name| !["timers", "clock"].contains(name))
    {
        let report = faults::run(name, &fleet, profile).await;
        let report = report.unwrap_or_else(|error| panic!("{name}: {error}"));
        println!("{name}\n{report}");
        assert!(report.wrong.is_empty(), "{name}\n{report}");
        if name == "gateway" {
            // It has nothing to check in a car that is one network.
            let across = report
                .seen
                .iter()
                .any(|s| s.contains("into another domain"));
            assert_eq!(across, domains, "{report}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_g90_of_separate_domains_survives_every_fault() {
    check_faults(&G90, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_w214_survives_every_fault() {
    check_faults(&W214, false).await;
}

/// The flood's check finds a bridge that lets everything through.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bridge_without_its_limit_is_found_out() {
    let _machine = MACHINE.write().await;
    let fleet = fleet_of(&G90, "specialized", false).await;
    let report = faults::run("babble-unlimited", &fleet, &G90).await;
    let report = report.expect("the sensor sends");
    let wrong = report.wrong.iter().any(|w| w.contains("are declared"));
    assert!(wrong, "{report}");
}

/// A drive says which of its reads failed and why, and counts no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drive_names_the_reads_that_fail() {
    let _machine = MACHINE.write().await;
    let topology = topology(&G90, "specialized");
    let car = Car::start(topology, G90.policy, 1, &BTreeMap::new(), None).await;
    let car = Arc::new(car.expect("the car starts"));
    let (unit, sensor) = G90.race[2];
    car.revoke(unit, sensor).await.expect("it is taken back");
    let time = Duration::from_millis(500);
    let driven = loads::drive(&car, &G90, loads::Beside::Nothing, time).await;
    let driven = driven.expect("the car drives");
    println!("{driven}");
    assert!(driven.failed() > 0 && driven.control.count() > 0);
    let between = format!("{} to brake: ", car.topology.node_of(unit));
    for why in driven.failures.keys() {
        assert!(why.starts_with(&between), "{why}");
    }
    let said = format!("FAILED {} times", driven.failed());
    assert!(driven.to_string().contains(&said));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_sensor_is_read_beside_cameras_and_an_update() {
    let _machine = MACHINE.write().await;
    // Most of it goes through the gateway.
    let topology = topology(&G90, "specialized");
    let network = Network::new(&topology, None).expect("a network");
    let car = Car::start(topology, G90.policy, 1, &BTreeMap::new(), Some(network)).await;
    let car = Arc::new(car.expect("the car starts"));
    let update = loads::Beside::named("update").expect("a load");
    let dropped = dropped_by_linux();
    let driven = loads::drive(&car, &G90, update, Duration::from_secs(1)).await;
    let driven = driven.expect("the car drives");
    println!("{driven}");
    assert!(driven.failures.is_empty(), "{driven}");
    assert!(driven.control.count() > 0 && driven.update_bytes > 0);
    // A camera does not wait, and this build is slow: some pictures are refused.
    // What was taken arrives, unless Linux dropped packets that a node was too
    // slow to read: a camera's are not sent again.
    let taken = driven.pictures_sent - driven.pictures_refused;
    let dropped = dropped_by_linux() - dropped;
    println!("dropped by Linux: {dropped} packets");
    assert!(driven.pictures_sent > 0);
    if dropped == 0 {
        assert!(driven.pictures_whole > 0);
        assert_eq!(driven.pictures_whole, taken, "a picture was lost");
    }
}

/// How many datagrams Linux threw away so far because their socket's buffer
/// was full. Zero elsewhere.
fn dropped_by_linux() -> u64 {
    let counters = std::fs::read_to_string("/proc/net/snmp").unwrap_or_default();
    let mut udp = (counters.lines())
        .filter_map(|line| line.strip_prefix("Udp: "))
        .map(str::split_whitespace);
    let (Some(mut names), Some(mut values)) = (udp.next(), udp.next()) else {
        return 0;
    };
    let at = names.position(|name| name == "RcvbufErrors");
    let value = at.and_then(|at| values.nth(at));
    value.map_or(0, |value| value.parse().expect("a count"))
}

#[test]
fn the_first_in_precedence_holds_until_its_request_is_too_old() {
    let rules: Policy = serde_json::from_str(G90.policy).expect("the policy");
    let mut brakes = Arbiter::new(rules["brake.decelerate"].clone());
    let ms = |ms: u64| ms * 1_000_000;
    let ask = |unit: &str, setpoint| Event::Asked {
        unit: unit.into(),
        setpoint,
        inputs: Vec::new(),
    };
    let idle = brakes.step(0, &Event::Cycle).expect("the first setpoint");
    assert_eq!(idle.holder, Err("driver_only".into()));
    assert_eq!(brakes.step(ms(5), &Event::Cycle), None, "nothing changed");

    assert_eq!(brakes.step(ms(10), &ask("assistance", 0.3)), None);
    let taken = brakes.step(ms(12), &Event::Cycle).expect("a new holder");
    assert_eq!(taken.holder.as_deref(), Ok("assistance"));
    assert_eq!(taken.handover_ns, Some(ms(2)));

    // The dynamics manager comes first, and a lower request changes nothing.
    brakes.step(ms(50), &ask("dynamics", 0.8));
    brakes.step(ms(51), &ask("assistance", 0.4));
    let taken = brakes.step(ms(55), &Event::Cycle).expect("preempted");
    assert_eq!(taken.holder.as_deref(), Ok("dynamics"));
    assert_eq!((taken.setpoint, taken.handover_ns), (0.8, Some(ms(5))));
    assert_eq!(taken.asking, ["dynamics", "assistance"]);

    // It stops asking. Its request counts for 100 ms, then the other's does,
    // which was made 1 ms later.
    assert_eq!(brakes.step(ms(149), &Event::Cycle), None);
    let back = brakes.step(ms(150), &Event::Cycle).expect("too old");
    assert_eq!(back.holder.as_deref(), Ok("assistance"));
    assert_eq!(back.handover_ns, Some(0), "entitled from that moment");
    let free = brakes.step(ms(160), &Event::Cycle).expect("nobody asks");
    assert_eq!(free.holder, Err("driver_only".into()));
    assert_eq!(free.handover_ns, Some(ms(9)));
}
