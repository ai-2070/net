// SPDX-License-Identifier: MIT OR Apache-2.0
//! Stand up four simulated sites in two regions and serve the HTTP endpoint.
//! See the README next to this crate.

use std::sync::Arc;

use net_gpu_federation_ingress::federation::{Error, Federation, ModelSpec, SiteSpec};
use net_gpu_federation_ingress::router;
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

#[tokio::main]
async fn main() -> Result<(), Error> {
    let listen = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_string());
    let api_key = match std::env::var("NET_INGRESS_KEY") {
        Ok(key) if !key.is_empty() => key,
        _ => return Err("set NET_INGRESS_KEY to the key clients must send".into()),
    };
    let federation = Federation::stand_up(
        vec![
            site("us-a", "us", 4, &["small", "large"]),
            site("us-b", "us", 2, &["small"]),
            site("eu-a", "eu", 4, &["small", "large"]),
            site("eu-b", "eu", 2, &["small"]),
        ],
        1,
        true,
    )
    .await?;
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    println!("listening on http://{}", listener.local_addr()?);
    axum::serve(listener, router(Arc::new(federation), 0, api_key))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
