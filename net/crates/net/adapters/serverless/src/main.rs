// SPDX-License-Identifier: MIT OR Apache-2.0
//! `net-forward`: set up and run a serverless forward.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use ed25519_dalek::SigningKey;
use net_serverless::contract;
use net_serverless::endpoint::HostPolicy;
use net_serverless::forward::Forward;
use net_serverless::scope::ScopeDoc;
use net_serverless::server::{ask, Ask, Server};
use net_serverless::state::{Config, Deployment, State};
use serde_json::{json, Value};

/// Lets serverless functions offer and call the capabilities of one organization.
#[derive(Parser)]
#[command(name = "net-forward", version)]
struct Cli {
    /// The state directory. It holds the keys of every hosted identity.
    #[arg(long, value_name = "DIR")]
    state: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Make a state directory, with the forward's key. Edit `forward.json` in it
    /// afterwards: peers, and the hosts that endpoints may be on.
    Init {
        /// The organization's id.
        #[arg(long, value_name = "HEX")]
        organization: String,
        /// The mesh key, in a file of 64 hex digits.
        #[arg(long, value_name = "PATH")]
        psk_file: PathBuf,
        /// Where your TLS proxy reaches the forward. A loopback address.
        #[arg(long, default_value = "127.0.0.1:8790")]
        listen: SocketAddr,
    },
    /// Make the identity and the workload key of a deployment. It is hosted once the
    /// organization has certified it and put it on the roster.
    Add {
        /// Its label.
        label: String,
        /// What it may do, in a JSON file.
        #[arg(long, value_name = "PATH")]
        scope: PathBuf,
        /// Where its mesh node listens.
        #[arg(long, default_value = "0.0.0.0:0")]
        bind: SocketAddr,
    },
    /// Make the identity that bearer tokens act as.
    AddShared {
        /// Where its mesh node listens.
        #[arg(long, default_value = "0.0.0.0:0")]
        bind: SocketAddr,
    },
    /// Run the forward.
    Run,
    /// What the running forward hosts. What has to be renewed comes first.
    Status,
    /// Issue a bearer token. It is shown once.
    IssueToken {
        /// What it allows, in a JSON file.
        #[arg(long, value_name = "PATH")]
        scope: PathBuf,
    },
    /// Revoke a bearer token and every token made from it.
    RevokeToken {
        /// The token's id (not the token).
        id: String,
    },
    /// Disable a deployment's workload key and end what it offers. Its identity
    /// stays a member: `net-mesh org remove` ends that.
    Disable {
        /// Its label.
        label: String,
    },
}

fn random() -> Result<[u8; 32], String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|e| e.to_string())?;
    Ok(bytes)
}

fn public(seed: &[u8; 32]) -> String {
    hex::encode(SigningKey::from_bytes(seed).verifying_key().to_bytes())
}

/// Remove files that were made for something that failed.
fn forget(paths: &[&Path]) {
    for path in paths {
        if let Err(e) = std::fs::remove_file(path) {
            eprintln!("net-forward: remove {} yourself: {e}", path.display());
        }
    }
}

fn init(
    state: &State,
    organization: String,
    psk: &Path,
    listen: SocketAddr,
) -> Result<Value, String> {
    let text = |e: net_serverless::state::StateError| e.to_string();
    contract::key(&organization).map_err(|_| "--organization is not an id")?;
    let psk = State::read_secret(psk).map_err(text)?;
    State::create_dir(&state.path("")).map_err(text)?;
    State::create_dir(&state.path("deployments")).map_err(text)?;
    state.warn_if_open();
    let seed = random()?;
    // First, so that a second `init` stops here and changes nothing.
    let key = state.path("forward.key");
    State::write_secret(&key, &seed).map_err(text)?;
    let config = Config {
        organization,
        listen,
        peers: vec![],
        partners: vec![],
        hosts: HostPolicy::default(),
        max_deployments: 16,
        max_payload_bytes: contract::DEFAULT_PAYLOAD_BYTES,
    };
    let secret = state.path("mesh.psk");
    State::write_secret(&secret, &psk)
        .and_then(|()| {
            State::write_json(&state.path("forward.json"), &config)
                .inspect_err(|_| forget(&[&secret]))
        })
        // So that it can be tried again.
        .inspect_err(|_| forget(&[&key]))
        .map_err(text)?;
    Ok(json!({
        "forward": public(&seed),
        "config": state.path("forward.json"),
        "next": "net-forward add LABEL --scope scope.json",
    }))
}

fn add(
    state: &State,
    label: &str,
    scope: Option<ScopeDoc>,
    bind: SocketAddr,
) -> Result<Value, String> {
    let text = |e: net_serverless::state::StateError| e.to_string();
    let shared = scope.is_none();
    if !shared && !contract::is_label(label) {
        return Err(format!("'{label}' is not a label (1 to 63 of a-z 0-9 -)"));
    }
    if let Some(scope) = &scope {
        scope.check().map_err(|_| "the scope is not valid")?;
    }
    state.config().map_err(text)?;
    state.warn_if_open();
    let dir = state.identity_dir(label, shared);
    State::create_dir(&dir).map_err(text)?;
    let identity = random()?;
    let workload = match shared {
        true => None,
        false => Some(random()?),
    };
    let key = dir.join("identity.key");
    State::write_secret(&key, &identity).map_err(text)?;
    let deployment = Deployment {
        bind,
        workload_key: workload.as_ref().map(public),
        scope,
        disabled: false,
    };
    State::write_json(&dir.join("deployment.json"), &deployment)
        // So that it can be tried again. Nobody has been told of that key.
        .inspect_err(|_| forget(&[&key]))
        .map_err(text)?;
    let entity = public(&identity);
    Ok(json!({
        "entity": entity,
        "workload_key": workload.map(hex::encode),
        "next": [
            format!("net-mesh org issue-cert --member {entity} (at most as long as the roster will allow)"),
            format!("net-mesh node adopt --entity {entity} --audience <the organization's> --authority-dir {}", dir.join("authority").display()),
            format!("net-mesh org grant-dispatcher --dispatcher {entity}, to call; save it as {}", dir.join("dispatcher-NAME.json").display()),
            format!("net-mesh org sign-forward-roster; save it as {}", state.path("roster.json").display()),
        ],
    }))
}

fn read_scope(path: &Path) -> Result<ScopeDoc, String> {
    State::read_json(path).map_err(|e| e.to_string())
}

async fn run(state: &State) -> Result<(), String> {
    let forward = Forward::open(state.path("")).await?;
    let server = Server::start(forward.clone()).await?;
    tracing::info!(addr = %server.addr, forward = %hex::encode(forward.public_key()), "listening");
    for warning in forward.warnings(net_serverless::forward::now_ms()) {
        tracing::warn!(?warning, "to be renewed");
    }
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut stop = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
        tokio::select! {
            _ = stop.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.map_err(|e| e.to_string())?;
    Ok(())
}

async fn obey(cli: Cli) -> Result<Option<Value>, String> {
    let state = State::at(cli.state);
    let value = match cli.command {
        Command::Init {
            organization,
            psk_file,
            listen,
        } => init(&state, organization, &psk_file, listen)?,
        Command::Add { label, scope, bind } => {
            add(&state, &label, Some(read_scope(&scope)?), bind)?
        }
        Command::AddShared { bind } => add(&state, "shared", None, bind)?,
        Command::Run => {
            run(&state).await?;
            return Ok(None);
        }
        Command::Status => ask(&state, Ask::Status).await?,
        Command::IssueToken { scope } => {
            let scope = read_scope(&scope)?;
            ask(&state, Ask::IssueToken { scope }).await?
        }
        Command::RevokeToken { id } => ask(&state, Ask::RevokeToken { id }).await?,
        Command::Disable { label } => ask(&state, Ask::Disable { deployment: label }).await?,
    };
    Ok(Some(value))
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    match obey(Cli::parse()).await {
        Ok(value) => {
            if let Some(value) = value {
                println!("{value:#}");
            }
            ExitCode::SUCCESS
        }
        Err(why) => {
            eprintln!("net-forward: {why}");
            ExitCode::FAILURE
        }
    }
}
