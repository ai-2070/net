//! A local open mesh for tests and examples: one hub on loopback that accepts
//! anybody, with a root key made on the spot.
//!
//! Prints `<descriptor>#<root key>`, which `join_open` takes in every language,
//! and runs until its standard input closes. A hub that others depend on is run
//! with the CLI (`net-mesh mesh hub-contact`, `net-mesh mesh descriptor sign`).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use net_sdk::bootstrap_credential::Psk;
use net_sdk::enrollment::descriptor::{DescriptorSpec, HubContact, MeshDescriptor};
use net_sdk::enrollment::invite::EnrollmentEndpoint;
use net_sdk::identity::Identity;
use net_sdk::MeshBuilder;

/// Everybody is given this key, so it protects nothing.
const KEY: [u8; 32] = *b"the public key of a test mesh...";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (root, identity) = (Identity::generate(), Identity::generate());
    let hub = MeshBuilder::new("127.0.0.1:0", &KEY)?
        .identity(identity.clone())
        .public_psk(true)
        .carry(true)
        .build()
        .await?;
    hub.start()?;

    let hour = Duration::from_secs(3_600);
    let spec = DescriptorSpec {
        name: "street".into(),
        psk: Psk::new(KEY),
        hubs: vec![HubContact {
            entity: identity.entity_id().clone(),
            noise_pubkey: *hub.public_key(),
            endpoint: Some(EnrollmentEndpoint::parse(&hub.local_addr().to_string())?),
            relay: None,
        }],
        hub_org: None,
        serial: 1,
        not_after: (SystemTime::now().duration_since(UNIX_EPOCH)? + hour).as_secs(),
    };
    let root_key = root.entity_id().as_bytes().map(|b| format!("{b:02x}"));
    let descriptor = MeshDescriptor::sign(&root, spec)?.encode();
    println!("{descriptor}#{}", root_key.concat());

    tokio::task::spawn_blocking(|| std::io::copy(&mut std::io::stdin(), &mut std::io::sink()))
        .await??;
    hub.shutdown().await?;
    Ok(())
}
