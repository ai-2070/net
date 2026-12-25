// SPDX-License-Identifier: MIT OR Apache-2.0
//! A federation in one process, or one node of it on this machine. See the
//! README next to this crate.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use net_gpu_federation_ingress::federation::{Backend, Error, Federation, ModelSpec, SiteSpec};
use net_gpu_federation_ingress::nodes::{init, IngressFile, SiteFile};
use net_gpu_federation_ingress::server::{Server, ServerConfig};
use net_gpu_federation_ingress::{router, router_for};
use net_sdk::sensing::DEFAULT_PROVIDER_START_WITHIN;

fn site(
    name: &'static str,
    region: &'static str,
    gpu: &'static str,
    slots: usize,
    models: &[&'static str],
) -> SiteSpec {
    SiteSpec {
        name,
        region,
        partner: false,
        pool_per_model: false,
        gpu,
        slots,
        tokens_per_sec: 100,
        queue: slots,
        ready_within: DEFAULT_PROVIDER_START_WITHIN,
        models: models
            .iter()
            .map(|name| ModelSpec { name, cold: None })
            .collect(),
    }
}

const USAGE: &str = "usage:
  net-gpu-ingress [--listen ADDRESS] [--model NAME] [--server SITE URL SERVER_MODEL SLOTS]...
  net-gpu-ingress init DIR SITE=HOST:PORT...
  net-gpu-ingress site FILE --model NAME --server URL SERVER_MODEL SLOTS [--gpu NAME]
  net-gpu-ingress ingress FILE --model NAME... [--listen ADDRESS]";

type Args = std::iter::Skip<std::env::Args>;

fn value(args: &mut Args) -> Result<String, Error> {
    Ok(args.next().ok_or(USAGE)?)
}

/// `URL SERVER_MODEL SLOTS`.
fn server(args: &mut Args) -> Result<ServerConfig, Error> {
    let (url, model) = (value(args)?, value(args)?);
    let slots = value(args)?.parse()?;
    Ok(ServerConfig {
        url,
        model,
        api_key: std::env::var("NET_SERVER_KEY").ok(),
        slots,
        queue: slots,
    })
}

/// Connect to a site's server and find out how fast it is.
async fn connect(name: &str, config: ServerConfig) -> Result<Server, Error> {
    let server = Server::connect(config).await?;
    match server.measure().await {
        Some(speeds) => println!(
            "{name} reads {} and writes {} tokens a second",
            speeds.reads, speeds.writes
        ),
        None => println!("{name}: its speed could not be measured, so it counts as the slowest"),
    }
    Ok(server)
}

/// The spec's names live as long as the program.
fn forever(name: String) -> &'static str {
    Box::leak(name.into_boxed_str())
}

#[tokio::main]
async fn main() {
    let result = match std::env::args().nth(1).as_deref() {
        Some("init") => run_init(std::env::args().skip(2)),
        Some("site") => run_site(std::env::args().skip(2)).await,
        Some("ingress") => run_ingress(std::env::args().skip(2)).await,
        _ => run_all(std::env::args().skip(1)).await,
    };
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

fn run_init(mut args: Args) -> Result<(), Error> {
    let dir = PathBuf::from(value(&mut args)?);
    let sites = args.map(|site| {
        let (name, address) = site.split_once('=').ok_or(USAGE)?;
        Ok((name.to_string(), address.to_string()))
    });
    for path in init(&dir, &sites.collect::<Result<Vec<_>, Error>>()?)? {
        println!("{}", path.display());
    }
    println!("Good for 30 days. Each file is a secret: copy it to its machine only.");
    Ok(())
}

async fn run_site(mut args: Args) -> Result<(), Error> {
    let path = PathBuf::from(value(&mut args)?);
    let (mut model, mut config, mut gpu) = (None, None, "unknown");
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--model" => model = Some(forever(value(&mut args)?)),
            "--server" => config = Some(server(&mut args)?),
            "--gpu" => gpu = forever(value(&mut args)?),
            _ => return Err(USAGE.into()),
        }
    }
    let (model, config) = (model.ok_or(USAGE)?, config.ok_or(USAGE)?);
    let file = SiteFile::read(&path)?;
    let name = forever(file.name.clone());
    let spec = site(name, "local", gpu, config.slots, &[model]);
    let server = connect(name, config).await?;
    let site = file.join(&path, spec, server).await?;
    println!("{name} serves {model} on UDP {}", site.node().local_addr());
    tokio::signal::ctrl_c().await?;
    Ok(())
}

async fn run_ingress(mut args: Args) -> Result<(), Error> {
    let path = PathBuf::from(value(&mut args)?);
    let (mut models, mut listen) = (Vec::new(), LISTEN.to_string());
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--model" => models.push(value(&mut args)?),
            "--listen" => listen = value(&mut args)?,
            _ => return Err(USAGE.into()),
        }
    }
    if models.is_empty() {
        return Err(USAGE.into());
    }
    let api_key = api_key()?;
    let ingress = IngressFile::read(&path)?.join(&path, &models).await?;
    serve(&listen, router_for(ingress, models, api_key)).await
}

const LISTEN: &str = "127.0.0.1:8080";

/// Every site and the ingress in this process.
async fn run_all(mut args: Args) -> Result<(), Error> {
    let (mut listen, mut model, mut servers) = (LISTEN.to_string(), "local", Vec::new());
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--listen" => listen = value(&mut args)?,
            "--model" => model = forever(value(&mut args)?),
            "--server" => servers.push((forever(value(&mut args)?), server(&mut args)?)),
            _ => return Err(USAGE.into()),
        }
    }
    let api_key = api_key()?;
    let mut sites: Vec<(SiteSpec, Option<Arc<dyn Backend>>)> = Vec::new();
    for (name, config) in servers {
        let spec = site(name, "local", "unknown", config.slots, &[model]);
        let server = connect(name, config).await?;
        sites.push((spec, Some(Arc::new(server))));
    }
    if sites.is_empty() {
        let simulated = [
            site("us-a", "us", "H100", 4, &["small", "large"]),
            site("us-b", "us", "H100", 2, &["small"]),
            site("eu-a", "eu", "H100", 4, &["small", "large"]),
            site("eu-b", "eu", "H100", 2, &["small"]),
        ];
        sites.extend(simulated.map(|spec| (spec, None)));
    }
    let federation = Federation::stand_up_with(sites, &[""], Duration::ZERO, true).await?;
    serve(&listen, router(Arc::new(federation), 0, api_key)).await
}

fn api_key() -> Result<String, Error> {
    match std::env::var("NET_INGRESS_KEY") {
        Ok(key) if !key.is_empty() => Ok(key),
        _ => Err("set NET_INGRESS_KEY to the key clients must send".into()),
    }
}

async fn serve(listen: &str, app: axum::Router) -> Result<(), Error> {
    let listener = tokio::net::TcpListener::bind(listen).await?;
    println!("listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
