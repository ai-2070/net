//! Capability announcement parts — the soak (slice 8 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! **Local loopback, not natsim.** The plan names natsim scenarios, but
//! natsim (`.github/workflows/natsim.yml`, `tests/natsim.rs`) provisions
//! Linux network namespaces with nftables NAT under `sudo`, and models two
//! to four hosts behind NAT gateways — it cannot run on a Windows host, and
//! it has no shape for a 50- or 200-node mesh. This binary is the closest
//! honest equivalent: real `MeshNode`s on real loopback UDP sockets in one
//! process, every node announcing and receiving as parts, with link loss
//! injected by a fixtures seam (`set_capability_part_loss_for_test`: each
//! inbound part and repair message is lost with the given probability
//! before the node sees it). What loopback cannot show — real RTTs, real
//! bandwidth limits, NAT — it does not claim to.
//!
//! The scenarios are `#[ignore]`d: they print measurements (`SOAK ...`
//! lines) for `docs/internal/performance/CAPABILITY_ENTRY_PARTS_SOAK.md`,
//! take seconds to minutes each, and are run on demand:
//!
//! ```text
//! cargo test --features fixtures --test capability_parts_soak -- \
//!     --ignored --nocapture --test-threads=1
//! ```
//!
//! `soak_smoke_a_lossy_mesh_converges` is not ignored: it runs in CI and
//! asserts the property the scenarios measure — every node of a lossy mesh
//! completes every origin's era by repair, without a resend of the whole
//! set.

#![cfg(all(feature = "net", feature = "fixtures"))]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::capability::{
    CapabilityAnnouncement, CapabilitySet, ToolCapability,
};
use net::adapter::net::behavior::capability_entry::{
    era_parts, Assertion, CapabilityEntry, EntryStore, NodeBody, Now,
};
use net::adapter::net::behavior::fold::capability_bridge::{
    capability_set_completeness, synthesize_capability_set_if_known,
};
use net::adapter::net::behavior::fold::{CapabilityFold, Fold};
use net::adapter::net::{
    CapabilityPartStats, EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig,
};
use net::adapter::Adapter;
use net_wire::cap_part::Part;

const PSK: [u8; 32] = [0x42u8; 32];

// =========================================================================
// The harness
// =========================================================================

fn config(buffer: usize) -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(500))
        .with_session_timeout(Duration::from_secs(30))
        .with_handshake(3, Duration::from_secs(5))
        .with_capability_gc_interval(Duration::from_millis(500))
        .with_capability_parts(true)
        .with_min_announce_interval(Duration::ZERO);
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: buffer,
        recv_buffer_size: buffer,
    };
    cfg
}

async fn node_with(cfg: MeshNodeConfig) -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(EntityKeypair::generate(), cfg)
            .await
            .expect("MeshNode::new"),
    )
}

async fn nodes(n: usize, buffer: usize) -> Vec<Arc<MeshNode>> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(node_with(config(buffer)).await);
    }
    out
}

async fn handshake(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    let a_id = a.node_id();
    let b_id = b.node_id();
    let b_pub = *b.public_key();
    let b_addr = b.local_addr();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(b_addr, &b_pub, b_id)
        .await
        .expect("connect failed");
    accept
        .await
        .expect("accept task panicked")
        .expect("accept failed");
}

/// A deterministic xorshift, so a scenario's topology is reproducible.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// A connected random graph of `n` nodes with average degree about
/// `degree`: a ring (connectivity) plus random chords.
fn random_graph(n: usize, degree: usize, seed: u64) -> Vec<(usize, usize)> {
    let mut rng = Rng(seed | 1);
    let mut edges = std::collections::BTreeSet::new();
    for i in 0..n {
        let j = (i + 1) % n;
        edges.insert((i.min(j), i.max(j)));
    }
    let target = n * degree / 2;
    while edges.len() < target {
        let (a, b) = (rng.below(n), rng.below(n));
        if a != b {
            edges.insert((a.min(b), a.max(b)));
        }
    }
    edges.into_iter().collect()
}

async fn connect_edges(nodes: &[Arc<MeshNode>], edges: &[(usize, usize)]) {
    for &(a, b) in edges {
        handshake(&nodes[a], &nodes[b]).await;
    }
}

fn start(nodes: &[Arc<MeshNode>]) {
    for n in nodes {
        n.start();
    }
}

fn set_loss(nodes: &[Arc<MeshNode>], per_million: u32) {
    for n in nodes {
        n.set_capability_part_loss_for_test(per_million);
    }
}

/// Past both late-attacher replay passes (250 ms and 2 s after a session
/// comes up).
async fn settle_replays() {
    tokio::time::sleep(Duration::from_millis(2_500)).await;
}

fn complete(node: &MeshNode, origin: u64) -> bool {
    capability_set_completeness(node.capability_fold(), origin) == Some(true)
}

fn tool_count(node: &MeshNode, origin: u64) -> usize {
    synthesize_capability_set_if_known(node.capability_fold(), origin)
        .map(|caps| caps.views().tools().len())
        .unwrap_or(0)
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Mesh-wide sums (maxima for the gauges) of the part plane's counters.
#[derive(Debug, Default, Clone, Copy)]
struct Totals {
    parts_received: u64,
    part_bytes_received: u64,
    parts_forwarded: u64,
    parts_duplicate: u64,
    parts_over_verify_budget: u64,
    verifications: u64,
    wants_sent: u64,
    want_parts_requested: u64,
    parts_served: u64,
    own_parts_served: u64,
    not_held_sent: u64,
    serve_over_budget: u64,
    parts_replayed: u64,
    parts_sent: u64,
    part_bytes_sent: u64,
    union_rebuilds: u64,
    entry_changes: u64,
    losses: u64,
    max_cache_bytes: u64,
    max_store_bytes: u64,
}

fn totals(nodes: &[Arc<MeshNode>]) -> Totals {
    let mut t = Totals::default();
    for n in nodes {
        let s: CapabilityPartStats = n.capability_part_stats();
        t.parts_received += s.parts_received;
        t.part_bytes_received += s.part_bytes_received;
        t.parts_forwarded += s.parts_forwarded;
        t.parts_duplicate += s.parts_duplicate;
        t.parts_over_verify_budget += s.parts_over_verify_budget;
        t.verifications += s.verifications;
        t.wants_sent += s.wants_sent;
        t.want_parts_requested += s.want_parts_requested;
        t.parts_served += s.parts_served;
        t.own_parts_served += s.own_parts_served;
        t.not_held_sent += s.not_held_sent;
        t.serve_over_budget += s.serve_over_budget;
        t.parts_replayed += s.parts_replayed;
        t.parts_sent += s.parts_sent;
        t.part_bytes_sent += s.part_bytes_sent;
        t.union_rebuilds += s.union_rebuilds;
        t.entry_changes += s.entry_changes;
        t.losses += n.capability_part_losses_for_test();
        t.max_cache_bytes = t.max_cache_bytes.max(s.cache_bytes);
        t.max_store_bytes = t.max_store_bytes.max(s.store_bytes);
    }
    t
}

impl Totals {
    fn since(self, before: Totals) -> Totals {
        Totals {
            parts_received: self.parts_received - before.parts_received,
            part_bytes_received: self.part_bytes_received - before.part_bytes_received,
            parts_forwarded: self.parts_forwarded - before.parts_forwarded,
            parts_duplicate: self.parts_duplicate - before.parts_duplicate,
            parts_over_verify_budget: self.parts_over_verify_budget
                - before.parts_over_verify_budget,
            verifications: self.verifications - before.verifications,
            wants_sent: self.wants_sent - before.wants_sent,
            want_parts_requested: self.want_parts_requested - before.want_parts_requested,
            parts_served: self.parts_served - before.parts_served,
            own_parts_served: self.own_parts_served - before.own_parts_served,
            not_held_sent: self.not_held_sent - before.not_held_sent,
            serve_over_budget: self.serve_over_budget - before.serve_over_budget,
            parts_replayed: self.parts_replayed - before.parts_replayed,
            parts_sent: self.parts_sent - before.parts_sent,
            part_bytes_sent: self.part_bytes_sent - before.part_bytes_sent,
            union_rebuilds: self.union_rebuilds - before.union_rebuilds,
            entry_changes: self.entry_changes - before.entry_changes,
            losses: self.losses - before.losses,
            max_cache_bytes: self.max_cache_bytes,
            max_store_bytes: self.max_store_bytes,
        }
    }

    fn print(&self, scenario: &str, phase: &str) {
        println!(
            "SOAK {scenario} {phase}: link_parts={} link_bytes={} forwarded={} dup={} \
             over_verify_budget={} verifications={} wants={} want_parts={} served={} \
             own_served={} not_held={} serve_over_budget={} replayed={} own_parts_sent={} \
             own_bytes_sent={} union_rebuilds={} entry_changes={} losses={} \
             max_cache_bytes={} max_store_bytes={}",
            self.parts_received,
            self.part_bytes_received,
            self.parts_forwarded,
            self.parts_duplicate,
            self.parts_over_verify_budget,
            self.verifications,
            self.wants_sent,
            self.want_parts_requested,
            self.parts_served,
            self.own_parts_served,
            self.not_held_sent,
            self.serve_over_budget,
            self.parts_replayed,
            self.parts_sent,
            self.part_bytes_sent,
            self.union_rebuilds,
            self.entry_changes,
            self.losses,
            self.max_cache_bytes,
            self.max_store_bytes,
        );
    }
}

/// Poll until every node in `receivers` satisfies `done` for every origin,
/// recording when each node first did. Returns the per-node completion
/// times (None for a node that never got there).
async fn converge(
    receivers: &[Arc<MeshNode>],
    origins: &[u64],
    deadline: Duration,
    done: impl Fn(&MeshNode, u64) -> bool,
) -> Vec<Option<Duration>> {
    let started = Instant::now();
    let mut at: Vec<Option<Duration>> = vec![None; receivers.len()];
    while started.elapsed() < deadline {
        for (i, node) in receivers.iter().enumerate() {
            if at[i].is_none() && origins.iter().all(|o| done(node, *o)) {
                at[i] = Some(started.elapsed());
            }
        }
        if at.iter().all(Option::is_some) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    at
}

fn percentile(times: &[Option<Duration>], p: f64) -> String {
    let mut done: Vec<Duration> = times.iter().flatten().copied().collect();
    if done.is_empty() {
        return "never".into();
    }
    done.sort();
    let i = ((done.len() as f64 - 1.0) * p).round() as usize;
    format!("{}ms", done[i].as_millis())
}

fn report_convergence(scenario: &str, phase: &str, times: &[Option<Duration>]) -> bool {
    let missing = times.iter().filter(|t| t.is_none()).count();
    println!(
        "SOAK {scenario} {phase}: nodes={} converged={} p50={} p95={} max={}",
        times.len(),
        times.len() - missing,
        percentile(times, 0.5),
        percentile(times, 0.95),
        percentile(times, 1.0),
    );
    missing == 0
}

// =========================================================================
// The capability sets
// =========================================================================

/// `n` tools, tags only.
fn plain_tools(prefix: &str, n: usize) -> CapabilitySet {
    CapabilitySet::new().add_tools((0..n).map(|i| {
        let id = format!("{prefix}-{i:05}");
        ToolCapability::new(id.clone(), id)
    }))
}

/// `n` tools with a description and a 5-property input schema (the
/// plan's "200 tools with description + 5-property schema" row).
fn schema_tools(prefix: &str, n: usize) -> CapabilitySet {
    let mut caps = CapabilitySet::new();
    let mut tools = Vec::with_capacity(n);
    for i in 0..n {
        let id = format!("{prefix}-{i:05}");
        let mut tool = ToolCapability::new(id.clone(), id.clone());
        let mut props = BTreeMap::new();
        for p in 0..5 {
            props.insert(
                format!("param_{p}_{i}"),
                serde_json::json!({
                    "type": if p % 3 == 0 { "integer" } else { "string" },
                    "description": format!("The parameter {p} of tool {i}, which selects the records the call returns."),
                }),
            );
        }
        tool.input_schema = Some(
            serde_json::json!({"type": "object", "properties": props, "required": ["param_0_0"]})
                .to_string(),
        );
        caps = caps.with_metadata(
            format!("tool::{id}::description"),
            format!("Lists the records of collection {i} matching the given criteria and returns them as a paginated list."),
        );
        tools.push(tool);
    }
    caps.add_tools(tools)
}

/// `n` public services (`nrpc:` tags), one `service` entry each.
fn services(prefix: &str, n: usize) -> CapabilitySet {
    let mut caps = CapabilitySet::new();
    for i in 0..n {
        caps = caps.add_tag(format!("nrpc:{prefix}.svc.{i:05}"));
    }
    caps
}

// =========================================================================
// The smoke (runs in CI)
// =========================================================================

/// The soak's property at CI size: a 10-node mesh (average degree 3) with
/// 5 % loss on every link, one origin announcing 200 schema tools (≈ 200
/// parts). Every node completes the era, by repair: `Want`s are sent and
/// answered, and the parts resent are a small fraction of the parts on
/// the links (no whole-set resend).
///
/// **Sixteen workers, not four.** Each of the ten nodes stands for a
/// machine with its own CPU and runtime; here they share one process. On
/// four tokio workers they are scheduled cooperatively: a node's receive
/// loop keeps its worker while packets are queued (up to tokio's
/// cooperative budget per poll), verifying each one inline, so on a slow
/// host a node queued behind a busy worker hears nothing at all. Under
/// cargo-llvm-cov, and locally on one pinned core, nodes went silent for
/// 4-14 s mid-flood with their peers' packets waiting in the socket. Past
/// the 5 s repair window such a node asks for the whole rest of the era,
/// which then also arrives by the flood, and the resend bound below failed
/// (coverage on `047f6c7ae`) on the harness's scheduling, not on the
/// repair client. With more threads than nodes the OS preempts them
/// fairly, as separate machines would run: in the same pinned runs the
/// silences stayed around 1 s, no `Want` named more than a few parts, and
/// the parts served fell from 5-20 % of the link traffic to 1-3 %.
#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn soak_smoke_a_lossy_mesh_converges() {
    let mesh = nodes(10, 2 << 20).await;
    connect_edges(&mesh, &random_graph(10, 3, 7)).await;
    start(&mesh);
    settle_replays().await;
    set_loss(&mesh, 50_000);
    let origin = mesh[0].clone();
    let o = origin.node_id();
    let before = totals(&mesh);
    origin
        .announce_capabilities(schema_tools("smoke", 200))
        .await
        .expect("announce");
    let times = converge(&mesh[1..], &[o], Duration::from_secs(60), |n, o| {
        complete(n, o)
    })
    .await;
    let t = totals(&mesh).since(before);
    t.print("smoke", "era");
    assert!(
        report_convergence("smoke", "era", &times),
        "not every node completed the era: {times:?} {t:?}"
    );
    for n in &mesh[1..] {
        assert_eq!(tool_count(n, o), 200, "{:?}", n.capability_part_stats());
    }
    assert!(t.losses > 0, "the seam lost nothing: {t:?}");
    assert!(t.wants_sent > 0, "nothing was repaired: {t:?}");
    assert!(
        t.parts_served * 5 < t.parts_received,
        "repair resent too much — a lost part must cost one part, not the set: {t:?}"
    );
    // Exact, not statistical: a source serves a part only in answer to a
    // `Want` that named it, so the mesh never serves more parts than its
    // `Want`s asked for. The ratio above cannot see a source that answers
    // each `Want` with the whole set while few `Want`s go out.
    assert!(
        t.parts_served <= t.want_parts_requested,
        "a source served parts no Want asked for: {t:?}"
    );
}

// =========================================================================
// The scenarios (ignored; run on demand)
// =========================================================================

struct MeshRun {
    nodes: usize,
    degree: usize,
    loss_ppm: u32,
    buffer: usize,
}

/// A mesh of `nodes` with five origins: 1,600 tools (tags only), 200 schema
/// tools, 320 services, and two small sets (10 tools; these also send the
/// whole-set copy). Measures the era's convergence, a one-tool change and a
/// keep-alive, mesh-wide.
async fn mesh_scenario(name: &str, run: MeshRun) {
    let t_build = Instant::now();
    let mesh = nodes(run.nodes, run.buffer).await;
    let edges = random_graph(run.nodes, run.degree, 0x5EED);
    connect_edges(&mesh, &edges).await;
    start(&mesh);
    settle_replays().await;
    println!(
        "SOAK {name} setup: nodes={} links={} loss_ppm={} build_ms={}",
        run.nodes,
        edges.len(),
        run.loss_ppm,
        t_build.elapsed().as_millis()
    );
    set_loss(&mesh, run.loss_ppm);

    // Origins spread over the mesh.
    let step = run.nodes / 5;
    let idx: Vec<usize> = (0..5).map(|k| k * step).collect();
    let sets = [
        plain_tools("plain", 1_600),
        schema_tools("schema", 200),
        services("gw", 320),
        plain_tools("small-a", 10),
        plain_tools("small-b", 10),
    ];
    let origins: Vec<u64> = idx.iter().map(|&i| mesh[i].node_id()).collect();

    // --- The era -----------------------------------------------------------
    let before = totals(&mesh);
    let started = Instant::now();
    let mut announces = Vec::new();
    for (k, &i) in idx.iter().enumerate() {
        let node = mesh[i].clone();
        let caps = sets[k].clone();
        announces.push(tokio::spawn(async move {
            let t = Instant::now();
            node.announce_capabilities(caps).await.expect("announce");
            t.elapsed()
        }));
    }
    for (k, a) in announces.into_iter().enumerate() {
        let took = a.await.expect("announce task");
        println!(
            "SOAK {name} announce: origin={k} returned_ms={}",
            took.as_millis()
        );
    }
    let times = converge(&mesh, &origins, Duration::from_secs(180), |n, o| {
        n.node_id() == o || complete(n, o)
    })
    .await;
    println!("SOAK {name} era: wall_ms={}", started.elapsed().as_millis());
    let ok = report_convergence(name, "era", &times);
    let t_era = totals(&mesh).since(before);
    t_era.print(name, "era");
    assert!(ok, "the era did not converge everywhere");
    // Every receiver holds the right sets.
    for n in &mesh {
        if n.node_id() != origins[0] {
            assert_eq!(tool_count(n, origins[0]), 1_600);
        }
        if n.node_id() != origins[1] {
            assert_eq!(tool_count(n, origins[1]), 200);
        }
    }

    // --- A one-tool change (on the 200-schema-tool origin) ------------------
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = totals(&mesh);
    let started = Instant::now();
    let mut changed = schema_tools("schema", 200);
    let mut all = changed.views().tools().clone();
    all.push(ToolCapability::new("schema-new", "schema-new"));
    changed.set_tools(all);
    mesh[idx[1]]
        .announce_capabilities(changed)
        .await
        .expect("announce change");
    let o1 = origins[1];
    let times = converge(&mesh, &[o1], Duration::from_secs(60), |n, o| {
        n.node_id() == o || (complete(n, o) && tool_count(n, o) == 201)
    })
    .await;
    let ok = report_convergence(name, "one-tool-change", &times);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let t = totals(&mesh).since(before);
    println!(
        "SOAK {name} one-tool-change: wall_ms={} links={}",
        started.elapsed().as_millis(),
        edges.len()
    );
    t.print(name, "one-tool-change");
    assert!(ok, "the change did not converge");

    // --- A keep-alive (an unchanged set re-announced: one refresh part) -----
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = totals(&mesh);
    mesh[idx[0]]
        .announce_capabilities(plain_tools("plain", 1_600))
        .await
        .expect("keep-alive");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let t = totals(&mesh).since(before);
    println!(
        "SOAK {name} keep-alive: links={} estimate_bytes_lossless={} (121 B x links)",
        edges.len(),
        121 * edges.len()
    );
    t.print(name, "keep-alive");
    for n in &mesh {
        n.shutdown().await.ok();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_mesh_50_nodes_lossless() {
    mesh_scenario(
        "mesh50-0pct",
        MeshRun {
            nodes: 50,
            degree: 6,
            loss_ppm: 0,
            buffer: 4 << 20,
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_mesh_50_nodes_1pct_loss() {
    mesh_scenario(
        "mesh50-1pct",
        MeshRun {
            nodes: 50,
            degree: 6,
            loss_ppm: 10_000,
            buffer: 4 << 20,
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_mesh_50_nodes_5pct_loss() {
    mesh_scenario(
        "mesh50-5pct",
        MeshRun {
            nodes: 50,
            degree: 6,
            loss_ppm: 50_000,
            buffer: 4 << 20,
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_mesh_200_nodes_1pct_loss() {
    mesh_scenario(
        "mesh200-1pct",
        MeshRun {
            nodes: 200,
            degree: 6,
            loss_ppm: 10_000,
            buffer: 1 << 20,
        },
    )
    .await;
}

/// Time to complete at 16 hops (§8 "a set crosses 16 hops in 16 datagram
/// latencies"): a chain of 17 nodes, the 200-schema-tool set from one end,
/// at 0 %, 1 % and 5 % loss. Prints, per hop, when the first tool became
/// visible and when the era completed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_chain_16_hops() {
    for loss in [0u32, 10_000, 50_000] {
        let chain = nodes(17, 4 << 20).await;
        for i in 0..16 {
            handshake(&chain[i], &chain[i + 1]).await;
        }
        start(&chain);
        settle_replays().await;
        set_loss(&chain, loss);
        let o = chain[0].node_id();
        let before = totals(&chain);
        let started = Instant::now();
        let announce = {
            let c = chain[0].clone();
            tokio::spawn(async move {
                c.announce_capabilities(schema_tools("chain", 200))
                    .await
                    .expect("announce")
            })
        };
        let mut first = vec![None; 17];
        let mut done = vec![None; 17];
        while started.elapsed() < Duration::from_secs(120) {
            for h in 1..17 {
                if first[h].is_none() && tool_count(&chain[h], o) > 0 {
                    first[h] = Some(started.elapsed());
                }
                if done[h].is_none() && complete(&chain[h], o) && tool_count(&chain[h], o) == 200 {
                    done[h] = Some(started.elapsed());
                }
            }
            if done[1..].iter().all(Option::is_some) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        announce.await.expect("announce task");
        let fmt =
            |t: &Option<Duration>| t.map_or("never".to_string(), |d| d.as_millis().to_string());
        let firsts: Vec<String> = first[1..].iter().map(fmt).collect();
        let dones: Vec<String> = done[1..].iter().map(fmt).collect();
        println!(
            "SOAK chain16 loss_ppm={loss}: first_tool_ms_by_hop=[{}]",
            firsts.join(",")
        );
        println!(
            "SOAK chain16 loss_ppm={loss}: complete_ms_by_hop=[{}]",
            dones.join(",")
        );
        totals(&chain)
            .since(before)
            .print(&format!("chain16-{loss}ppm"), "era");
        assert!(done[16].is_some(), "the 16th hop never completed");
        for n in &chain {
            n.shutdown().await.ok();
        }
    }
}

/// Era churn at the compaction threshold (§6): an origin making 70
/// one-tool changes in a row — 64 revisions, then compaction into a new
/// era — in a 12-node mesh. Measures what each revision and the
/// compaction cost on the links, and that receivers see exactly the 70
/// `Added` events (no flicker at the compaction).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_era_churn_at_the_compaction_threshold() {
    let mesh = nodes(12, 4 << 20).await;
    let edges = random_graph(12, 4, 11);
    connect_edges(&mesh, &edges).await;
    start(&mesh);
    settle_replays().await;
    let origin = mesh[0].clone();
    let o = origin.node_id();
    let base = 200;
    origin
        .announce_capabilities(plain_tools("churn", base))
        .await
        .expect("announce");
    let times = converge(&mesh[1..], &[o], Duration::from_secs(30), |n, o| {
        complete(n, o) && tool_count(n, o) == base
    })
    .await;
    assert!(report_convergence("churn", "era", &times));
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = totals(&mesh);
    let s0 = origin.capability_part_stats();
    let started = Instant::now();
    let mut per_revision = Vec::new();
    for k in 1..=70 {
        let b = totals(&mesh);
        origin
            .announce_capabilities(plain_tools("churn", base + k))
            .await
            .expect("announce");
        let want = base + k;
        let times = converge(&mesh[1..], &[o], Duration::from_secs(20), |n, o| {
            complete(n, o) && tool_count(n, o) == want
        })
        .await;
        assert!(
            times.iter().all(Option::is_some),
            "change {k} did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        let d = totals(&mesh).since(b);
        per_revision.push((k, d.parts_received, d.part_bytes_received));
    }
    let s1 = origin.capability_part_stats();
    let t = totals(&mesh).since(before);
    println!(
        "SOAK churn: changes=70 wall_ms={} eras_started={} revisions_emitted={} links={}",
        started.elapsed().as_millis(),
        s1.eras_started - s0.eras_started,
        s1.revisions_emitted - s0.revisions_emitted,
        edges.len()
    );
    for (k, parts, bytes) in &per_revision {
        if *k <= 2 || (62..=67).contains(k) || *k >= 69 {
            println!("SOAK churn change={k}: link_parts={parts} link_bytes={bytes}");
        }
    }
    t.print("churn", "70-changes");
    // Every receiver saw exactly 70 per-entry events: the compaction's
    // re-asserted entries produced none.
    for n in &mesh[1..] {
        assert_eq!(tool_count(n, o), base + 70);
    }
    assert_eq!(
        t.entry_changes,
        70 * 11,
        "no flicker at the compaction: one Added per change per receiver"
    );
    for n in &mesh {
        n.shutdown().await.ok();
    }
}

/// Late attachers and the relay cache (§7, §8): `ORIGINS` origins, each
/// announcing 200 schema tools (≈ 200 parts), all attached to relay R. A
/// node that attaches to R afterwards gets R's whole cache replayed.
/// Measures R's cache, the replay, the attacher's verification-budget
/// drops and how long the attacher takes to complete every origin.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_late_attacher_and_relay_cache() {
    const ORIGINS: usize = 20;
    let relay = node_with(config(8 << 20)).await;
    let origins = nodes(ORIGINS, 4 << 20).await;
    for o in &origins {
        handshake(o, &relay).await;
    }
    relay.start();
    start(&origins);
    settle_replays().await;
    for (k, o) in origins.iter().enumerate() {
        o.announce_capabilities(schema_tools(&format!("o{k}"), 200))
            .await
            .expect("announce");
    }
    let ids: Vec<u64> = origins.iter().map(|o| o.node_id()).collect();
    let times = converge(
        std::slice::from_ref(&relay),
        &ids,
        Duration::from_secs(60),
        complete,
    )
    .await;
    assert!(report_convergence("late", "relay", &times));
    let r = relay.capability_part_stats();
    println!(
        "SOAK late relay: origins={ORIGINS} cache_bytes={} cache_streams={} store_bytes={} \
         budget_bytes={}",
        r.cache_bytes,
        r.cache_streams,
        r.store_bytes,
        64u64 << 20
    );

    let late = node_with(config(8 << 20)).await;
    let r0 = relay.capability_part_stats();
    let started = Instant::now();
    handshake(&relay, &late).await;
    late.start();
    let times = converge(
        std::slice::from_ref(&late),
        &ids,
        Duration::from_secs(120),
        complete,
    )
    .await;
    let ok = report_convergence("late", "attacher", &times);
    let r1 = relay.capability_part_stats();
    let l = late.capability_part_stats();
    println!(
        "SOAK late attacher: wall_ms={} replayed={} relay_served={} late_received={} \
         late_over_verify_budget={} late_wants={} late_want_parts={} late_dup={}",
        started.elapsed().as_millis(),
        r1.parts_replayed - r0.parts_replayed,
        r1.parts_served - r0.parts_served,
        l.parts_received,
        l.parts_over_verify_budget,
        l.wants_sent,
        l.want_parts_requested,
        l.parts_duplicate,
    );
    assert!(ok, "the late attacher never completed every origin");
    relay.shutdown().await.ok();
    late.shutdown().await.ok();
    for o in &origins {
        o.shutdown().await.ok();
    }
}

/// The broadcast fan-out (handoff note: a broadcast walks peers one after
/// another in the announcing task, each paced): an origin with a
/// ≈ 1,600-part era and `PEERS` direct peers. Measures how long
/// `announce_capabilities` takes to return, and how long until every peer
/// holds the era.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_broadcast_fan_out() {
    const PEERS: usize = 30;
    let origin = node_with(config(8 << 20)).await;
    let peers = nodes(PEERS, 4 << 20).await;
    for p in &peers {
        handshake(&origin, p).await;
    }
    origin.start();
    start(&peers);
    settle_replays().await;
    let o = origin.node_id();
    let started = Instant::now();
    origin
        .announce_capabilities(schema_tools("fan", 1_600))
        .await
        .expect("announce");
    let returned = started.elapsed();
    let times = converge(&peers, &[o], Duration::from_secs(120), complete).await;
    let ok = report_convergence("fanout", "era", &times);
    let s = origin.capability_part_stats();
    let t = totals(&peers);
    println!(
        "SOAK fanout: peers={PEERS} era_parts={} announce_returned_ms={} own_parts_sent={} \
         peers_over_verify_budget={} peers_wants={}",
        s.parts_signed,
        returned.as_millis(),
        s.parts_sent,
        t.parts_over_verify_budget,
        t.wants_sent,
    );
    assert!(ok, "not every peer completed the era");
    origin.shutdown().await.ok();
    for p in &peers {
        p.shutdown().await.ok();
    }
}

/// The extremes (open questions 1 and 2): the signing and verification time
/// of a full era for each large set, the union rebuild cost of an origin
/// with 8,192 single-tag entries (decision 7), and that origin end to end
/// over two hops.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "soak: run on demand, see the module docs"]
async fn soak_signing_and_union_rebuild_extremes() {
    // --- Signing and verifying a full era ----------------------------------
    let kp = EntityKeypair::generate();
    let rows: Vec<(&str, CapabilitySet)> = vec![
        ("1600-tools", plain_tools("t", 1_600)),
        ("200-schema-tools", schema_tools("s", 200)),
        ("1600-schema-tools", schema_tools("s", 1_600)),
        ("320-services", services("g", 320)),
        ("8191-services", services("g", 8_191)),
    ];
    for (name, caps) in &rows {
        let ann =
            CapabilityAnnouncement::new(kp.node_id(), kp.entity_id().clone(), 1, caps.clone());
        let sign = |m: &[u8]| kp.sign(m).to_bytes();
        let t = Instant::now();
        let parts =
            era_parts(&ann, unix_ms(), (unix_ms() / 1_000 + 300) as u32, &sign).expect("era_parts");
        let signed = t.elapsed();
        let bytes: usize = parts.iter().map(Vec::len).sum();
        let t = Instant::now();
        for p in &parts {
            let part = Part::decode(p).expect("decode");
            kp.entity_id()
                .verify_bytes(&part.signing_message(), &part.signature())
                .expect("verify");
        }
        let verified = t.elapsed();
        println!(
            "SOAK sign {name}: parts={} bytes={bytes} build_and_sign_ms={} verify_ms={} \
             per_part_sign_us={} per_part_verify_us={}",
            parts.len(),
            signed.as_millis(),
            verified.as_millis(),
            signed.as_micros() / parts.len() as u128,
            verified.as_micros() / parts.len() as u128,
        );
    }

    // --- The union rebuild of an 8,192-entry origin (decision 7) ------------
    let fold: Fold<CapabilityFold> = Fold::new();
    let mut store = EntryStore::new();
    let origin = 0xABCD_u64;
    let expiry = unix_ms() / 1_000 + 300;
    let assertion = Assertion {
        era: 1,
        revision: 0,
        expiry,
    };
    store
        .upsert(
            origin,
            CapabilityEntry::node(NodeBody {
                tags: vec!["hardware.cpu_cores=8".into()],
                ..NodeBody::default()
            }),
            assertion,
            None,
        )
        .expect("node");
    for i in 0..8_190 {
        store
            .upsert(
                origin,
                CapabilityEntry::service(format!("g.svc.{i:05}")),
                assertion,
                None,
            )
            .expect("service");
    }
    let epoch = Instant::now();
    let now = || Now {
        mono_ms: epoch.elapsed().as_millis() as u64 + 1_000_000,
        unix_ms: unix_ms(),
    };
    let t = Instant::now();
    store.flush(&fold, now());
    let full = t.elapsed();
    // One more entry: the rebuild is O(entries of the origin) again.
    std::thread::sleep(Duration::from_millis(60));
    store
        .upsert(
            origin,
            CapabilityEntry::service("g.svc.extra".to_string()),
            Assertion {
                era: 1,
                revision: 1,
                expiry,
            },
            None,
        )
        .expect("service");
    let t = Instant::now();
    store.flush(&fold, now());
    let one_more = t.elapsed();
    // A keep-alive that changed nothing moves the union's expiry in place.
    let t = Instant::now();
    assert!(store.refresh(origin, 1, 1, expiry + 150) > 8_000);
    let renewed = store.flush(&fold, now());
    let keep_alive = t.elapsed();
    assert_eq!((renewed.renewed, renewed.rebuilt), (1, 0));
    println!(
        "SOAK keep-alive 8192-entries: renew_us={}",
        keep_alive.as_micros()
    );
    println!(
        "SOAK rebuild 8191-entries: first_rebuild_ms={} rebuild_after_one_change_ms={} \
         worst_case_cpu_share_at_20_rebuilds_per_s={:.1}%",
        full.as_millis(),
        one_more.as_millis(),
        one_more.as_secs_f64() * 20.0 * 100.0,
    );

    // --- That origin end to end over two hops -------------------------------
    let a = node_with(config(4 << 20)).await;
    let r = node_with(config(4 << 20)).await;
    let b = node_with(config(4 << 20)).await;
    handshake(&a, &r).await;
    handshake(&r, &b).await;
    start(&[a.clone(), r.clone(), b.clone()]);
    settle_replays().await;
    let started = Instant::now();
    a.announce_capabilities(services("g", 8_100))
        .await
        .expect("announce 8,100 services");
    let returned = started.elapsed();
    let o = a.node_id();
    let times = converge(
        &[r.clone(), b.clone()],
        &[o],
        Duration::from_secs(60),
        complete,
    )
    .await;
    let ok = report_convergence("rebuild-e2e", "8100-services", &times);
    let (rs, bs) = (r.capability_part_stats(), b.capability_part_stats());
    println!(
        "SOAK rebuild-e2e: announce_returned_ms={} era_parts={} relay_rebuilds={} \
         far_rebuilds={} far_entries={} far_store_bytes={}",
        returned.as_millis(),
        a.capability_part_stats().parts_signed,
        rs.union_rebuilds,
        bs.union_rebuilds,
        b.capability_entry_count(o),
        bs.store_bytes,
    );
    assert!(ok);
    for n in [a, r, b] {
        n.shutdown().await.ok();
    }
}
