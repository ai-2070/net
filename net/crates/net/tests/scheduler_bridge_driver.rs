//! Integration: the `SchedulerBridgeDriver` end-to-end over live handles.
//!
//! Proves the driver's two glue paths the unit tests can't reach:
//!   - `tick()` computes the merged desired intents and publishes them
//!     into the MeshOS loop's event channel;
//!   - the lifecycle observer applies Projection 3 — a daemon crash fails
//!     the task and releases its claim.

#![cfg(all(feature = "cortex", feature = "meshos"))]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::meshos::event_loop::{MeshOsLoop, MeshOsLoopParts};
use net::adapter::net::behavior::meshos::MeshOsConfig;
use net::adapter::net::behavior::scheduler_bridge::{daemon_ref, SchedulerBridgeDriver};
use net::adapter::net::compute::DaemonLifecycleEvent;
use net::adapter::net::cortex::workflow::{ActiveClaim, TaskStatus, WorkflowAdapter};
use net::adapter::net::redex::Redex;
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig};

const PSK: [u8; 32] = [0x42u8; 32];

async fn build_mesh() -> Arc<MeshNode> {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = MeshNodeConfig::new(addr, PSK);
    let kp = EntityKeypair::generate();
    Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
}

#[tokio::test]
async fn driver_tick_publishes_and_a_crash_fails_the_task() {
    // MeshOS loop pieces — we don't run the loop; `try_publish` lands in
    // the buffered channel (the loop owns the receiver) and the initial
    // snapshot has no peers, which is all `tick()` needs here.
    let MeshOsLoopParts {
        mesh_loop: _mesh_loop,
        handle,
        actions_rx: _actions_rx,
        reader,
    } = MeshOsLoop::new(MeshOsConfig::default());

    let mesh = build_mesh().await;
    let redex = Redex::new();
    let wf = Arc::new(WorkflowAdapter::open(&redex, 0x00D2_1442).await.unwrap());

    // Task 1 runs, holding a claim.
    wf.submit(1).unwrap();
    let seq = wf.start(1).unwrap();
    wf.wait_for_seq(seq).await.unwrap();

    let driver = SchedulerBridgeDriver::new(wf.clone(), mesh.clone(), handle.clone(), reader);
    driver.on_running(1, ActiveClaim::new(0xA0, 1));

    // tick(): one live task → one published intent; no peers → none down.
    let report = driver.tick();
    assert_eq!(
        report.published, 1,
        "the one Running task's intent is published"
    );
    assert_eq!(report.down, 0, "an empty snapshot marks no host down");

    // A daemon crash for task 1's daemon fails the step; the claim is
    // released once the failure is applied (the observed-up path,
    // Projection 3).
    let observer = driver.lifecycle_observer();
    let d = daemon_ref(1);
    observer.observe(DaemonLifecycleEvent::Crashed {
        id: d.id,
        name: d.name.clone(),
        at: Instant::now(),
        reason: "oom".into(),
    });

    // `wf.fail` folds asynchronously — poll until the task is terminal.
    let mut status = None;
    for _ in 0..100 {
        if let Some(st) = wf.get(1) {
            if st.status.is_terminal() {
                status = Some(st.status);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        status,
        Some(TaskStatus::Failed),
        "the crash drove the task Failed"
    );
    // BUG_AUDIT_2026_11_14 GANG-03: the crash keeps the claim (and its
    // pin) until the failure is applied; the next tick then releases it.
    driver.tick();
    assert!(
        !driver.on_released(1, &ActiveClaim::new(0xA0, 1)),
        "the tick after the applied failure released the claim",
    );
}

#[tokio::test]
async fn tick_republishes_only_changed_intents() {
    // A steady state must not re-emit every task's intent each tick.
    let MeshOsLoopParts {
        mesh_loop: _mesh_loop,
        handle,
        actions_rx: _actions_rx,
        reader,
    } = MeshOsLoop::new(MeshOsConfig::default());

    let mesh = build_mesh().await;
    let redex = Redex::new();
    let wf = Arc::new(WorkflowAdapter::open(&redex, 0x00D2_1444).await.unwrap());
    wf.submit(1).unwrap();
    let seq = wf.start(1).unwrap();
    wf.wait_for_seq(seq).await.unwrap();

    let driver = SchedulerBridgeDriver::new(wf.clone(), mesh, handle, reader);
    driver.on_running(1, ActiveClaim::new(0xA0, 1));

    // First tick publishes the one Running task's intent.
    assert_eq!(
        driver.tick().published,
        1,
        "first tick publishes the intent"
    );
    // Nothing changed → the next tick publishes nothing.
    assert_eq!(
        driver.tick().published,
        0,
        "an unchanged steady state re-emits no intents",
    );

    // A real change (task 1 completes → Stop) is published again.
    let seq = wf.complete(1).unwrap();
    wf.wait_for_seq(seq).await.unwrap();
    assert_eq!(
        driver.tick().published,
        1,
        "a changed intent (Running → Done) is republished",
    );
}

#[tokio::test]
async fn deleting_a_task_tears_down_its_daemon_then_goes_quiet() {
    // A deleted task vanishes from WorkflowState, so the projection emits
    // nothing for it; the driver must synthesize a Stop to tear its daemon
    // down rather than leave it running forever.
    let MeshOsLoopParts {
        mesh_loop: _mesh_loop,
        handle,
        actions_rx: _actions_rx,
        reader,
    } = MeshOsLoop::new(MeshOsConfig::default());

    let mesh = build_mesh().await;
    let redex = Redex::new();
    let wf = Arc::new(WorkflowAdapter::open(&redex, 0x00D2_1445).await.unwrap());
    wf.submit(1).unwrap();
    let seq = wf.start(1).unwrap();
    wf.wait_for_seq(seq).await.unwrap();

    let driver = SchedulerBridgeDriver::new(wf.clone(), mesh, handle, reader);
    driver.on_running(1, ActiveClaim::new(0xA0, 1));
    assert_eq!(driver.tick().published, 1, "Run is published once");

    // Delete task 1 → next tick tears its orphaned daemon down with a Stop.
    let seq = wf.delete(1).unwrap();
    wf.wait_for_seq(seq).await.unwrap();
    assert_eq!(
        driver.tick().published,
        1,
        "a deleted task's daemon is torn down with a Stop",
    );
    // Once torn down it is forgotten — no further events.
    assert_eq!(
        driver.tick().published,
        0,
        "the torn-down daemon emits nothing thereafter",
    );
}

#[tokio::test]
async fn spawn_loop_runs_until_shutdown_then_stops_cleanly() {
    let MeshOsLoopParts {
        mesh_loop: _mesh_loop,
        handle,
        actions_rx: _actions_rx,
        reader,
    } = MeshOsLoop::new(MeshOsConfig::default());

    let mesh = build_mesh().await;
    let redex = Redex::new();
    let wf = Arc::new(WorkflowAdapter::open(&redex, 0x00D2_1443).await.unwrap());
    wf.submit(1).unwrap();
    let seq = wf.start(1).unwrap();
    wf.wait_for_seq(seq).await.unwrap();

    let driver = Arc::new(SchedulerBridgeDriver::new(wf.clone(), mesh, handle, reader));
    driver.on_running(1, ActiveClaim::new(0xA0, 1));

    // The loop keeps ticking on its own clock until shutdown.
    let loop_handle = driver.clone().spawn(Duration::from_millis(5));
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !loop_handle.is_finished(),
        "the loop runs on its own until shutdown",
    );

    // Shutdown → the loop stops promptly and without panicking.
    driver.shutdown();
    tokio::time::timeout(Duration::from_secs(2), loop_handle)
        .await
        .expect("the spawned loop stops within 2s of shutdown")
        .expect("the loop task did not panic");
}
