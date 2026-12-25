// SPDX-License-Identifier: MIT OR Apache-2.0
//! Stand up a site for each real server given, or four simulated ones in two
//! regions, and serve the HTTP endpoint. See the README next to this crate.

use std::sync::Arc;
use std::time::Duration;

use net_gpu_federation_ingress::federation::{Backend, Error, Federation, ModelSpec, SiteSpec};
use net_gpu_federation_ingress::router;
use net_gpu_federation_ingress::server::{Server, ServerConfig};
use net_sdk::sensing::DEFAULT_PROVIDER_START_WITHIN;

fn site(
    name: &'static str,
    region: &'static str,
    slots: usize,
    models: &[&'static str],
) -> SiteSpec {
    SiteSpec {
        name,
        region,
        partner: false,
        gpu: "H100",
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

const USAGE: &str = "usage: net-gpu-ingress [--listen ADDRESS] [--model NAME] \
[--server SITE URL SERVER_MODEL SLOTS]...";

struct Options {
    listen: String,
    /// The name clients ask for. Each server may have its own for the model.
    model: String,
    servers: Vec<(String, ServerConfig)>,
}

fn options(mut args: impl Iterator<Item = String>) -> Result<Options, Error> {
    let mut options = Options {
        listen: "127.0.0.1:8080".into(),
        model: "local".into(),
        servers: Vec::new(),
    };
    while let Some(flag) = args.next() {
        let mut value = || args.next().ok_or(USAGE);
        match flag.as_str() {
            "--listen" => options.listen = value()?,
            "--model" => options.model = value()?,
            "--server" => {
                let (site, url, model) = (value()?, value()?, value()?);
                let slots: usize = value()?.parse()?;
                let config = ServerConfig {
                    url,
                    model,
                    api_key: std::env::var("NET_SERVER_KEY").ok(),
                    slots,
                    queue: slots,
                };
                options.servers.push((site, config));
            }
            _ => return Err(USAGE.into()),
        }
    }
    Ok(options)
}

/// The spec's names live as long as the program.
fn forever(name: String) -> &'static str {
    Box::leak(name.into_boxed_str())
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let options = options(std::env::args().skip(1))?;
    let api_key = match std::env::var("NET_INGRESS_KEY") {
        Ok(key) if !key.is_empty() => key,
        _ => return Err("set NET_INGRESS_KEY to the key clients must send".into()),
    };
    let mut sites: Vec<(SiteSpec, Option<Arc<dyn Backend>>)> = Vec::new();
    let model = forever(options.model);
    for (name, config) in options.servers {
        let spec = site(forever(name), "local", config.slots, &[model]);
        let server = Server::connect(config).await?;
        sites.push((spec, Some(Arc::new(server))));
    }
    if sites.is_empty() {
        let simulated = [
            site("us-a", "us", 4, &["small", "large"]),
            site("us-b", "us", 2, &["small"]),
            site("eu-a", "eu", 4, &["small", "large"]),
            site("eu-b", "eu", 2, &["small"]),
        ];
        sites.extend(simulated.map(|spec| (spec, None)));
    }
    let federation = Federation::stand_up_with(sites, &[""], Duration::ZERO, true).await?;
    let listener = tokio::net::TcpListener::bind(&options.listen).await?;
    println!("listening on http://{}", listener.local_addr()?);
    axum::serve(listener, router(Arc::new(federation), 0, api_key))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
