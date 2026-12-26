// SPDX-License-Identifier: MIT OR Apache-2.0
//! `--fleet SIZE --processes`: the same fleet with every node in a process of
//! its own, as in production. Ingresses dial sites that are already running,
//! which takes other paths through Net than nodes assembled in one process.
//!
//! This program starts itself once for each node. A node reads its [`Setup`]
//! and then one [`Command`] at a time from standard input, and answers each
//! with one line.

use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::federation::{Error, Ingress, Org, Pass, Site, SiteAddress, SlowLink};
use crate::fleet::{cpu, drive, Answers, Fleet, IDLE, INGRESSES, PATIENCE, RATE};

/// The argument that makes this program one node of the fleet.
pub const NODE: &str = "--fleet-node";
/// How long to look for the effect of a restart and of lost messages: longer
/// than a site keeps a subscription that is not renewed.
const WATCH: Duration = Duration::from_secs(40);
/// How often a site announces anew while the ingresses watch it, and how far
/// apart: not a whole number of samples.
const ANNOUNCEMENTS: u32 = 4;
const BETWEEN: Duration = Duration::from_millis(2_300);
/// How long the credentials are good for.
const TTL_SECS: u64 = 3600;

#[derive(Serialize, Deserialize)]
struct Setup {
    pass: Pass,
    dir: PathBuf,
    sites: usize,
    models: usize,
    pool_per_model: bool,
    role: Role,
}

#[derive(Serialize, Deserialize)]
enum Role {
    Site {
        index: usize,
        bind: String,
    },
    Ingress {
        sites: Vec<(u64, [u8; 32], SocketAddr)>,
    },
}

#[derive(Serialize, Deserialize)]
enum Command {
    /// Answer once every model is seen at every site: how many are, and the
    /// seconds since the node was told to begin.
    SeeAll,
    /// Answer with what [`watch`] finds.
    Watch { site: u64, span: Duration },
    /// Announce a site anew, [`ANNOUNCEMENTS`] times.
    Announce,
    /// What it has spent so far.
    Cost,
    /// Send requests, and answer with how they went.
    Drive {
        seed: u64,
        requests: usize,
        gap: Duration,
    },
}

#[derive(Serialize, Deserialize, Default)]
struct Spent {
    updates: u64,
    signatures: u64,
    cpu: f64,
}

/// One node, until its standard input ends.
pub async fn node() -> Result<(), Error> {
    let mut lines = std::io::stdin().lines();
    let Some(setup) = lines.next() else {
        return Ok(());
    };
    let setup: Setup = serde_json::from_str(&setup?)?;
    let fleet = Fleet {
        sites: setup.sites,
        models: setup.models,
        pool_per_model: setup.pool_per_model,
    };
    std::fs::create_dir_all(&setup.dir)?;
    let models = fleet.model_names();
    let (site, ingress) = match &setup.role {
        Role::Site { index, bind } => {
            let spec = fleet.site(*index, &models);
            let site = Site::join(&setup.pass, &setup.dir, bind, spec, None).await?;
            say(&site.node().local_addr())?;
            (Some(site), None)
        }
        Role::Ingress { sites } => {
            let address =
                |(node_id, public_key, address): &(u64, [u8; 32], SocketAddr)| SiteAddress {
                    node_id: *node_id,
                    public_key: *public_key,
                    address: *address,
                };
            let sites: Vec<SiteAddress> = sites.iter().map(address).collect();
            let names: Vec<String> = models.iter().map(|m| m.to_string()).collect();
            let ingress = Ingress::join(&setup.pass, &setup.dir, &sites, &names).await?;
            (None, Some(ingress))
        }
    };
    let begun = Instant::now();
    let all = fleet.sites * fleet.models;
    for line in lines {
        let ingress = || ingress.as_ref().ok_or("only an ingress does that");
        match serde_json::from_str(&line?)? {
            Command::SeeAll => {
                let seen = until(ingress()?, &models, |seen| seen == all).await;
                say(&(seen, begun.elapsed().as_secs_f64()))?;
            }
            Command::Watch { site, span } => {
                say(&watch(ingress()?, &models, all, site, span).await)?
            }
            Command::Announce => {
                let site = site.as_ref().ok_or("only a site does that")?;
                for _ in 0..ANNOUNCEMENTS {
                    site.announce().await?;
                    tokio::time::sleep(BETWEEN).await;
                }
                say(&())?;
            }
            Command::Cost => {
                let site = site.as_ref();
                say(&Spent {
                    updates: site.map_or(0, Site::readiness_signed),
                    signatures: site.map_or(0, Site::signatures),
                    cpu: cpu(),
                })?;
            }
            Command::Drive {
                seed,
                requests,
                gap,
            } => say(&drive(ingress()?, &models, seed, requests, gap).await)?,
        }
    }
    Ok(())
}

/// Wait until the number of model and site pairs in sight is `enough`.
async fn until(ingress: &Ingress, models: &[&str], enough: impl Fn(usize) -> bool) -> usize {
    let begun = Instant::now();
    loop {
        let seen = models.iter().map(|model| ingress.seen(model)).sum();
        if enough(seen) || begun.elapsed() > PATIENCE {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// How many pairs are in sight after `span`, and for how many seconds some
/// were not: of `site`, and of the others.
async fn watch(
    ingress: &Ingress,
    models: &[&str],
    all: usize,
    site: u64,
    span: Duration,
) -> (usize, f64, f64) {
    let (begun, mut last) = (Instant::now(), Instant::now());
    let (mut there, mut elsewhere) = (Duration::ZERO, Duration::ZERO);
    loop {
        let seen: usize = models.iter().map(|model| ingress.seen(model)).sum();
        let here = models.iter().filter(|model| ingress.sees(site, model));
        let here = here.count();
        if here < models.len() {
            there += last.elapsed();
        }
        if seen - here.min(seen) < all - models.len() {
            elsewhere += last.elapsed();
        }
        last = Instant::now();
        if begun.elapsed() > span {
            return (seen, there.as_secs_f64(), elsewhere.as_secs_f64());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn say(answer: &impl Serialize) -> Result<(), Error> {
    println!("{}", serde_json::to_string(answer)?);
    Ok(())
}

/// A running node, killed when dropped.
struct Node {
    process: Child,
    tell: ChildStdin,
    hear: BufReader<ChildStdout>,
}

impl Node {
    fn start(setup: &Setup) -> Result<Self, Error> {
        let mut process = std::process::Command::new(std::env::current_exe()?)
            .arg(NODE)
            // A machine of its own would have cores of its own; here they
            // share, and a full set of workers each would only add switching.
            .env("TOKIO_WORKER_THREADS", "2")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let tell = process.stdin.take().ok_or("no standard input")?;
        let hear = process.stdout.take().ok_or("no standard output")?;
        let mut node = Self {
            process,
            tell,
            hear: BufReader::new(hear),
        };
        node.write(setup)?;
        Ok(node)
    }

    fn write(&mut self, message: &impl Serialize) -> Result<(), Error> {
        writeln!(self.tell, "{}", serde_json::to_string(message)?)?;
        Ok(())
    }

    fn read<T: DeserializeOwned>(&mut self) -> Result<T, Error> {
        let mut line = String::new();
        if self.hear.read_line(&mut line)? == 0 {
            return Err("a node stopped".into());
        }
        Ok(serde_json::from_str(&line)?)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Give every node `command`, then collect the answers.
fn ask<T: DeserializeOwned>(nodes: &mut [Node], command: &Command) -> Result<Vec<T>, Error> {
    for node in nodes.iter_mut() {
        node.write(command)?;
    }
    nodes.iter_mut().map(Node::read).collect()
}

/// What `sites` and `ingresses` spend, per second, while `work` runs.
fn cost<T>(
    sites: &mut [Node],
    ingresses: &mut [Node],
    work: impl FnOnce(&mut [Node]) -> Result<T, Error>,
) -> Result<(T, String), Error> {
    let spent = |sites: &mut [Node], ingresses: &mut [Node]| -> Result<[f64; 4], Error> {
        let at_sites: Vec<Spent> = ask(sites, &Command::Cost)?;
        let at_ingresses: Vec<Spent> = ask(ingresses, &Command::Cost)?;
        Ok([
            at_sites.iter().map(|s| s.updates as f64).sum(),
            at_sites.iter().map(|s| s.signatures as f64).sum(),
            at_sites.iter().map(|s| s.cpu).sum(),
            at_ingresses.iter().map(|s| s.cpu).sum(),
        ])
    };
    let (begun, before) = (Instant::now(), spent(sites, ingresses)?);
    let result = work(ingresses)?;
    let (seconds, after) = (begun.elapsed().as_secs_f64(), spent(sites, ingresses)?);
    let rate = |i: usize| (after[i] - before[i]) / seconds;
    let line = format!(
        "{:5.0} updates/s, {:4.0} signatures/s, {:.2} cores at the sites, {:.2} at the ingresses",
        rate(0),
        rate(1),
        rate(2),
        rate(3)
    );
    Ok((result, line))
}

/// `apart` is the round trip between any two nodes, and `loss` the datagrams
/// lost in ten thousand on every link, from the first.
pub async fn run(
    fleet: &Fleet,
    apart: Duration,
    loss: u64,
    seed: u64,
    seconds: u64,
) -> Result<(), Error> {
    println!("{}, each node its own process", fleet.describe());
    if !apart.is_zero() || loss > 0 {
        let percent = loss as f64 / 100.0;
        println!("  {apart:?} between nodes, {percent}% of datagrams lost");
    }
    let org = Org::new()?;
    let dir = tempfile::tempdir()?;
    let setup = |name: String, pass: &Pass, role: Role| Setup {
        pass: pass.clone(),
        dir: dir.path().join(name),
        sites: fleet.sites,
        models: fleet.models,
        pool_per_model: fleet.pool_per_model,
        role,
    };
    let site = |index: usize, pass: &Pass, bind: String| {
        Node::start(&setup(
            format!("site-{index}"),
            pass,
            Role::Site { index, bind },
        ))
    };

    let begun = Instant::now();
    let (mut sites, mut passes, mut addresses) = (Vec::new(), Vec::new(), Vec::new());
    for index in 0..fleet.sites {
        let pass = org.admit(TTL_SECS)?;
        sites.push(site(index, &pass, "127.0.0.1:0".into())?);
        passes.push(pass);
    }
    for (node, pass) in sites.iter_mut().zip(&passes) {
        addresses.push((pass.node_id()?, pass.public_key()?, node.read()?));
    }
    println!("  sites up in   {:.1} s", begun.elapsed().as_secs_f64());

    // The links run here, so they are in no node's cost.
    let (mut ingresses, mut links) = (Vec::new(), Vec::new());
    for index in 0..INGRESSES {
        let mut sites = addresses.clone();
        if !apart.is_zero() || loss > 0 {
            for (id, _, address) in &mut sites {
                let link = SlowLink::open(*id, *address, apart / 2).await?;
                link.loss.store(loss, Ordering::Relaxed);
                *address = link.address;
                links.push(link);
            }
        }
        let role = Role::Ingress { sites };
        let pass = org.admit(TTL_SECS)?;
        ingresses.push(Node::start(&setup(
            format!("ingress-{index}"),
            &pass,
            role,
        ))?);
    }
    let all = fleet.sites * fleet.models * INGRESSES;
    let answers: Vec<(usize, f64)> = ask(&mut ingresses, &Command::SeeAll)?;
    let seen: usize = answers.iter().map(|(seen, _)| seen).sum();
    let after = answers.iter().map(|(_, after)| *after).fold(0.0, f64::max);
    println!("  sees          {seen} of {all} after {after:.1} s");

    let ((), line) = cost(&mut sites, &mut ingresses, |_| {
        std::thread::sleep(IDLE);
        Ok(())
    })?;
    println!("  idle          {line}");

    let requests = RATE * fleet.sites * seconds as usize / INGRESSES;
    let gap = Duration::from_secs(seconds) / requests.max(1) as u32;
    let (answers, line) = cost(&mut sites, &mut ingresses, |ingresses| {
        for (index, node) in ingresses.iter_mut().enumerate() {
            let seed = seed + index as u64;
            node.write(&Command::Drive {
                seed,
                requests,
                gap,
            })?;
        }
        ingresses.iter_mut().map(Node::read).collect()
    })?;
    println!("  loaded        {line}");
    Answers::print(answers);

    let watching = |ingresses: &mut Vec<Node>, span| -> Result<(), Error> {
        let site = addresses[0].0;
        ingresses
            .iter_mut()
            .try_for_each(|node| node.write(&Command::Watch { site, span }))
    };
    let span = BETWEEN * ANNOUNCEMENTS;
    watching(&mut ingresses, span)?;
    sites[0].write(&Command::Announce)?;
    let answers: Vec<(usize, f64, f64)> = ingresses
        .iter_mut()
        .map(Node::read)
        .collect::<Result<_, _>>()?;
    let () = sites[0].read()?;
    let there = answers.iter().map(|a| a.1).fold(0.0, f64::max);
    println!("  announcing    some model out of sight for {there:.1} s of {span:?}");

    watching(&mut ingresses, WATCH)?;
    // Killed, not shut down: nobody is told.
    drop(sites.remove(0));
    let mut site = site(0, &passes[0], addresses[0].2.to_string())?;
    let _: SocketAddr = site.read()?;
    sites.insert(0, site);
    let answers: Vec<(usize, f64, f64)> = ingresses
        .iter_mut()
        .map(Node::read)
        .collect::<Result<_, _>>()?;
    let seen: usize = answers.iter().map(|(seen, ..)| seen).sum();
    let there = answers.iter().map(|a| a.1).fold(0.0, f64::max);
    let elsewhere = answers.iter().map(|a| a.2).fold(0.0, f64::max);
    println!("  site restarted out of sight for {there:.1} s; then {seen} of {all}");
    println!("  other sites   some model out of sight for {elsewhere:.1} s of {WATCH:?}");
    Ok(())
}
