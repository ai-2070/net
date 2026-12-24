// SPDX-License-Identifier: MIT OR Apache-2.0
//! GPU federation for inference: two sites, one ingress, one request.
//!
//! ```text
//! cargo run -p net-mesh-sdk --features net,cortex --example gpu_federation
//! ```

// `tests/gpu_federation.rs` drives the parts this binary does not.
#[allow(dead_code)]
mod federation;

use std::time::Duration;

use federation::{Error, Federation, InferRequest, ModelSpec, SiteSpec};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let site = |name, slots| SiteSpec {
        name,
        region: "us",
        gpu: "H100",
        slots,
        tokens_per_sec: 200,
        queue: 4,
        ready_within: Duration::from_millis(50),
        models: vec![ModelSpec {
            name: "small",
            cold: None,
        }],
    };
    let federation = Federation::stand_up(vec![site("us-a", 8), site("us-b", 4)], 1, true).await?;
    let request = InferRequest {
        tokens_in: 32,
        tokens_out: 64,
    };
    let outcome = federation.ingresses[0]
        .infer("small", &request, 3, Duration::from_millis(50))
        .await?;
    println!("{outcome:?}");
    Ok(())
}
