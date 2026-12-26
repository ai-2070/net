// SPDX-License-Identifier: MIT OR Apache-2.0
//! A swarm of AI agents that belong to one organization and talk to each
//! other, until the organization revokes them.
//!
//! ```text
//! cargo run --release -p net-mesh-sdk --features net,cortex --example agent_swarm
//! cargo run --release ... --example agent_swarm -- --agents 2000 --cell 500
//! cargo run --release ... --example agent_swarm -- --agents 20 --live 2 --harness 'claude -p'
//! ```
//!
//! While the agents talk, the operator
//!
//! 1. withdraws one agent's permission to deploy: it can still talk;
//! 2. expels one agent: its stream ends and it cannot come back;
//! 3. expels a tenth of the swarm at once.
//!
//! Agents think with a script, so thousands cost nothing. `--harness` is a
//! shell command that answers for the first `--live` agents instead: it reads
//! a prompt on stdin and prints its answer. It is started for every message,
//! which other agents wrote, so give it no tools you would not give them.
//!
//! An agent takes about 1.2 MB, so one machine holds a few thousand. 4,000 in
//! 16 cells on a laptop with 10 cores joined in 85 s, and expelling 400 of them
//! took a third of a second until the last had stopped.
//!
//! An expelled agent keeps the key of its cell's network. It can still connect
//! there, but the hub refuses every call. To shut it out of the network as well,
//! give the cell a new key.
//!
//! `swarm.rs` is the part to copy. Everything here runs in one process over
//! loopback UDP; in production each agent and each hub has its own.

// `tests/agent_swarm.rs` uses the rest.
#[allow(dead_code)]
mod swarm;

use std::process::Stdio;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

use swarm::{Agent, Error, Harness, Heard, Left, Receipt, Say, Swarm, To};

/// Agents that start at the same time.
const STARTING: usize = 32;
const PATIENCE: Duration = Duration::from_secs(60);
const HARNESS_WITHIN: Duration = Duration::from_secs(120);
/// Answers in one conversation.
const ANSWERS: u32 = 4;
/// Agents to a room.
const ROOM: usize = 20;

struct Args {
    agents: usize,
    cell: usize,
    seconds: u64,
    /// Time between two conversations that one agent starts.
    every: Duration,
    seed: u64,
    live: usize,
    harness: Option<String>,
}

fn parse_args() -> Result<Args, Error> {
    let mut args = Args {
        agents: 200,
        cell: 100,
        seconds: 5,
        every: Duration::from_secs(5),
        seed: 1,
        live: 2,
        harness: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let value = it.next().ok_or(format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--agents" => args.agents = value.parse()?,
            "--cell" => args.cell = value.parse()?,
            "--seconds" => args.seconds = value.parse()?,
            "--every-ms" => args.every = Duration::from_millis(value.parse()?),
            "--seed" => args.seed = value.parse()?,
            "--live" => args.live = value.parse()?,
            "--harness" => args.harness = Some(value),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    if args.agents < 20 || args.cell == 0 || args.every.is_zero() {
        return Err("a swarm has 20 agents or more, in cells, that pause".into());
    }
    Ok(args)
}

/// Thinks for a moment and says something.
struct Scripted(StdRng);

impl Harness for Scripted {
    fn answer<'a>(&'a mut self, heard: &'a Heard) -> BoxFuture<'a, Option<String>> {
        let thought = Duration::from_millis(self.0.random_range(20..200));
        async move {
            tokio::time::sleep(thought).await;
            Some(format!("re: {}", heard.said.text))
        }
        .boxed()
    }
}

/// Runs a command for every message.
struct Command {
    name: String,
    command: String,
}

impl Command {
    async fn ask(&self, heard: &Heard) -> Result<String, Error> {
        let prompt = format!(
            "You are agent {} in a swarm. Agent {} says:\n\n{}\n\nAnswer in one short sentence.\n",
            self.name, heard.from, heard.said.text
        );
        let mut child = tokio::process::Command::new("sh")
            .args(["-c", &self.command])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child.stdin.take().ok_or("no stdin")?;
        // A command that does not read its prompt may still answer.
        let _ = stdin.write_all(prompt.as_bytes()).await;
        drop(stdin);
        let output = tokio::time::timeout(HARNESS_WITHIN, child.wait_with_output()).await??;
        if !output.status.success() {
            return Err(format!("the harness ended with {}", output.status).into());
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    }
}

impl Harness for Command {
    fn answer<'a>(&'a mut self, heard: &'a Heard) -> BoxFuture<'a, Option<String>> {
        async move {
            match self.ask(heard).await {
                Ok(text) => {
                    println!("  {} to {}: {text}", self.name, heard.from);
                    Some(text)
                }
                Err(error) => {
                    eprintln!("  {}: {error}", self.name);
                    None
                }
            }
        }
        .boxed()
    }
}

struct Running {
    agent: Arc<Agent>,
    says: mpsc::Sender<Say>,
    task: tokio::task::JoinHandle<(Left, Instant)>,
}

fn run(agent: Agent, index: usize, args: &Args) -> Running {
    let agent = Arc::new(agent);
    let (says, outbox) = mpsc::channel(16);
    let command = args.harness.clone().filter(|_| index < args.live);
    let (me, seed) = (agent.clone(), args.seed + index as u64);
    let task = tokio::spawn(async move {
        let room = format!("team-{}", index / ROOM);
        let left = match command {
            Some(command) => {
                let name = me.address.to_string();
                me.run(&room, Command { name, command }, outbox).await
            }
            None => {
                let brain = Scripted(StdRng::seed_from_u64(seed));
                me.run(&room, brain, outbox).await
            }
        };
        (left, Instant::now())
    });
    Running { agent, says, task }
}

/// Have every agent start conversations, with one agent or with its room.
fn converse(swarm: &[Running], args: &Args) -> tokio::task::JoinHandle<()> {
    let agents: Vec<_> = swarm
        .iter()
        .map(|r| (r.agent.address, r.says.clone()))
        .collect();
    let gap = args.every.as_secs_f64() / agents.len() as f64;
    let mut rng = StdRng::seed_from_u64(args.seed);
    tokio::spawn(async move {
        let begun = tokio::time::Instant::now();
        let mut count = 0u64;
        loop {
            tokio::time::sleep_until(begun + Duration::from_secs_f64(gap * count as f64)).await;
            let index = rng.random_range(0..agents.len());
            let say = if rng.random_range(0..10) == 0 {
                Say {
                    to: To::Room(format!("team-{}", index / ROOM)),
                    text: "status?".into(),
                    left: 1,
                }
            } else {
                Say {
                    to: To::Agent(agents[rng.random_range(0..agents.len())].0),
                    text: format!("can you look at task {count}?"),
                    left: ANSWERS,
                }
            };
            // An agent that was expelled no longer takes any.
            let _ = agents[index].1.try_send(say);
            count += 1;
        }
    })
}

fn total(swarm: &Swarm) -> [u64; 4] {
    swarm.hubs.iter().fold([0; 4], |sum, hub| {
        let c = hub.counts();
        let of = [&c.delivered, &c.relayed, &c.absent, &c.dropped];
        std::array::from_fn(|i| sum[i] + of[i].load(Relaxed))
    })
}

async fn talk(swarm: &Swarm, seconds: u64) {
    let before = total(swarm);
    let begun = Instant::now();
    tokio::time::sleep(Duration::from_secs(seconds)).await;
    let after = total(swarm);
    let [delivered, relayed, absent, dropped] = std::array::from_fn(|i| after[i] - before[i]);
    println!(
        "talking      {:.0} messages/s delivered, {relayed} between cells, {absent} to absent \
         agents, {dropped} dropped",
        delivered as f64 / begun.elapsed().as_secs_f64()
    );
}

fn confirmed(receipt: &Receipt, hubs: usize) -> Result<(), Error> {
    if receipt.pending.is_empty() && receipt.applied >= hubs {
        return Ok(());
    }
    Err(format!("not every hub confirmed: {:?}", receipt.pending).into())
}

/// Expel `out` and print how long it took until each had stopped.
async fn expel(swarm: &Swarm, out: Vec<Running>) -> Result<(), Error> {
    let members: Vec<_> = out.iter().map(|r| r.agent.entity.clone()).collect();
    let begun = Instant::now();
    let receipt = swarm.operator.expel(&members).await?;
    let applied = begun.elapsed();
    confirmed(&receipt, swarm.hubs.len())?;
    let mut last = Duration::ZERO;
    for running in out {
        let (left, at) = tokio::time::timeout(PATIENCE, running.task).await??;
        if left != Left::Revoked {
            return Err(format!("{} left: {left:?}", running.agent.address).into());
        }
        last = last.max(at.saturating_duration_since(begun));
    }
    println!(
        "expelled     {} of them: every hub confirmed in {} ms, the last had stopped after {} ms; \
         {} remain",
        members.len(),
        applied.as_millis(),
        last.as_millis(),
        swarm.seated()
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args = parse_args()?;
    let cells = u16::try_from(args.agents.div_ceil(args.cell))?;

    let begun = Instant::now();
    let swarm = Swarm::new(cells).await?;
    let agents: Vec<Agent> = futures::stream::iter(0..args.agents)
        .map(|index| swarm.admit((index / args.cell) as u16))
        .buffered(STARTING)
        .try_collect()
        .await?;
    let agents = agents.into_iter().enumerate();
    let mut running: Vec<_> = agents.map(|(i, agent)| run(agent, i, &args)).collect();
    while !running.iter().all(|r| r.agent.seated()) {
        if begun.elapsed() > PATIENCE + Duration::from_millis(50 * args.agents as u64) {
            return Err(format!("only {} of {} joined", swarm.seated(), args.agents).into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!(
        "joined       {} agents in {cells} cells after {:.1} s",
        swarm.seated(),
        begun.elapsed().as_secs_f64()
    );

    let talking = converse(&running, &args);
    talk(&swarm, args.seconds).await;

    let one = running.pop().ok_or("no agents")?;
    println!("deploy       {}", one.agent.deploy("v1").await?);
    let begun = Instant::now();
    let receipt = swarm.operator.withdraw(&[&one.agent.deploy]).await?;
    confirmed(&receipt, swarm.hubs.len())?;
    let took = begun.elapsed().as_millis();
    match one.agent.deploy("v2").await {
        Err(error) => println!("withdrawn    in {took} ms: {error}"),
        Ok(_) => return Err("it deployed without permission".into()),
    }
    if !one.agent.seated() {
        return Err("it lost more than the permission to deploy".into());
    }

    expel(&swarm, vec![one]).await?;
    talk(&swarm, args.seconds).await;

    let tenth = running.split_off(running.len() - args.agents / 10);
    expel(&swarm, tenth).await?;
    talk(&swarm, args.seconds).await;
    talking.abort();
    Ok(())
}
