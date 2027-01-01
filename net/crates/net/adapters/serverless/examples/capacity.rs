// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a number of deployments in one forward cost, and how soon the mesh sees a
//! registration and its end.
//!
//! ```text
//! cargo run --release -p net-mesh-serverless --example capacity -- 16
//! ```

#[path = "../tests/common/mod.rs"]
mod common;

use std::time::{Duration, Instant};

use common::{Native, Org, Setup};
use net_sdk::org::{OrgClient, OrgSdkError};
use net_serverless::state::MAX_DEPLOYMENTS;

fn ps(what: &str) -> f64 {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", what, "-p", &pid])
        .output()
        .expect("ps");
    let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
    // `cputime` is [[hh:]mm:]ss.
    text.split(':').fold(0.0, |sum, part| {
        sum * 60.0 + part.parse::<f64>().unwrap_or(0.0)
    })
}

/// How many there are. Nobody yet is none, and anything else that goes wrong is no
/// number at all.
async fn count(client: &OrgClient, service: &str) -> usize {
    match client.prepare(service).await {
        Ok(n) => n,
        Err(OrgSdkError::Discovery(_)) => 0,
        Err(e) => panic!("{service}: {e}"),
    }
}

async fn until_count(client: &OrgClient, service: &str, n: usize) -> Duration {
    let start = Instant::now();
    loop {
        let found = count(client, service).await;
        if found == n {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(40),
            "{found} of {n} after 40 s"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    start.elapsed()
}

#[tokio::main]
async fn main() {
    let n: usize = match std::env::args().nth(1).map(|n| n.parse()) {
        None => 16,
        Some(Ok(n)) if (1..=MAX_DEPLOYMENTS).contains(&n) => n,
        Some(_) => {
            eprintln!("capacity [N]: 1 to {MAX_DEPLOYMENTS} deployments");
            std::process::exit(2);
        }
    };
    let org = Org::new();
    let native = Native::start(&org, &[]).await;
    let client = native.client(&org);
    let before = ps("rss=");

    let mut setup = Setup::new(&org);
    setup.config.peers = vec![native.peer()];
    setup.config.max_deployments = n;
    let labels: Vec<String> = (0..n).map(|i| format!("d{i}")).collect();
    for label in &labels {
        setup.add(&org, label);
    }
    setup.sign(&org, 1);
    let start = Instant::now();
    let forward = setup.open().await;
    let opened = start.elapsed();
    drop(forward);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let f = setup.start().await;

    let start = Instant::now();
    for label in &labels {
        let (status, reply) = f.put(label, "fn.load", 0).await;
        assert_eq!(status, 200, "{reply}");
    }
    let put = start.elapsed() / u32::try_from(n).expect("a small number");
    let seen = until_count(&client, "fn.load", n).await;

    let (cpu, idle) = (ps("cputime="), Duration::from_secs(15));
    tokio::time::sleep(idle).await;
    let cpu = (ps("cputime=") - cpu) / idle.as_secs_f64() * 100.0;
    let status = f.forward.status(net_serverless::forward::now_ms());
    let peers = status.deployments.iter().map(|d| d.peers).min();

    let (status, reply) = f.withdraw("d0", "fn.load", 1).await;
    assert_eq!(status, 200, "{reply}");
    let gone = until_count(&client, "fn.load", n - 1).await;
    println!(
        "deployments {n}: start {opened:.1?}, put {put:.1?} each, all found after {seen:.1?}, \
         one withdrawn is gone after {gone:.1?}, memory {:.0} MiB, idle CPU {cpu:.1} % of a core, \
         sessions per node at least {}",
        (ps("rss=") - before) / 1024.0,
        peers.unwrap_or(0),
    );
}
