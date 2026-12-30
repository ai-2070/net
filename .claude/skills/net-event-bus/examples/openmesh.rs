//! Two programs that know nothing of each other meet on an open mesh.
//!
//! An open mesh is one that anybody may join with its public descriptor.
//! `Mesh::join_open` is the whole of it: the program gets an identity there,
//! which it keeps, and a hub that carries it to everybody else. Nobody
//! exchanges keys or addresses, and no hub operator is asked.
//!
//! The other side of that: whoever is on the mesh can call what you serve.
//!
//! `NET_OPEN_MESH` names the mesh, as `<descriptor file or text>#<root key>`.
//! For one of your own on this machine, from a checkout of Net:
//!
//!     cargo run -p net-mesh-sdk --example open_mesh_hub
//!
//! Expected final line: `RESULT ok mesh=street path=relayed`

use std::time::{Duration, Instant};

use net_sdk::enrollment::local::OpenJoin;
use net_sdk::mesh::Mesh;
use net_sdk::mesh_rpc::{CallOptionsTyped, Codec};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mesh = std::env::var("NET_OPEN_MESH")?;
    // Only so that the example leaves nothing behind. Without `state_dir` the
    // identity is kept beside the CLI's state, and the next run has it again.
    let tmp = tempfile::tempdir()?;
    let program = |app: &str| OpenJoin {
        state_dir: Some(tmp.path().join(app)),
        ..OpenJoin::new(&mesh, app)
    };

    let greeter = Mesh::join_open(program("greeter")).await?;
    let _serving = greeter
        .mesh
        .serve_rpc_typed("greet", Codec::Json, |who: String| async move {
            Ok(format!("hello {who}"))
        })?;

    // Usually another machine.
    let caller = Mesh::join_open(program("caller")).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    let provider = loop {
        if let Some(node) = caller.mesh.find_service_nodes("greet").first() {
            break *node;
        }
        if Instant::now() > deadline {
            return Err("nobody serves `greet`".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    // Both are attached to the hub and not to each other. This opens a session
    // between them, encrypted end to end; the hub only carries it.
    let path = caller.mesh.ensure_session(provider, Duration::from_secs(10)).await?;
    let opts = CallOptionsTyped::default();
    let reply: String = caller
        .mesh
        .call_typed(provider, "greet", &"stranger".to_string(), opts)
        .await?;
    println!("{reply}");
    println!("RESULT ok mesh={} path={}", caller.link.descriptor().name(), path.as_str());

    caller.mesh.shutdown().await?;
    greeter.mesh.shutdown().await?;
    Ok(())
}
