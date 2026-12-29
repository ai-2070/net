//! Capability announcement PARTS over real UDP (slice 4 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`):
//! the `0x0C05` part handler, cut-through forwarding, the relay part cache
//! answering `0x0C06` `Want`s and replaying to late attachers, the repair
//! client, per-part verification under the per-session budget, and the
//! transition rule for whole-set `0x0C00` announcements.
//!
//! The slice-4 witnesses drive each origin by hand: a real `MeshNode` whose
//! parts the test builds with the `net-mesh-wire` codec, signs with the
//! node's own key, and sends on its session. The slice-5 witnesses (the
//! "Emission" section) let the node emit them itself, with
//! `MeshNodeConfig::capability_parts` on.
//!
//! CI pins this binary by name with `retries = 0` (`.config/nextest.toml`)
//! and requires the splice/replay and budget witnesses by name.
//!
//! Run: `cargo nextest run --features fixtures --test capability_entry_parts`

#![cfg(all(feature = "net", feature = "fixtures"))]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::capability::{CapabilityFilter, CapabilitySet, ToolCapability};
use net::adapter::net::behavior::capability_entry::{CapabilityEntry, NodeBody, ToolBody};
use net::adapter::net::behavior::fold::capability_bridge::{
    capability_set_completeness, synthesize_capability_set_if_known,
};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig};
use net::adapter::Adapter;
use net_wire::cap_part::{
    encode_refresh_part, pack_records, EntryRecord, Part, PartHeader, SUBPROTOCOL_CAPABILITY_PART,
};

const PSK: [u8; 32] = [0x42u8; 32];
/// Room for a 201-part burst at every hop (loss would turn the exact
/// repair counts into a flake).
const TEST_BUFFER_SIZE: usize = 4 * 1024 * 1024;

fn test_config() -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(10))
        .with_handshake(3, Duration::from_secs(2))
        .with_capability_gc_interval(Duration::from_millis(250))
        // Explicit, so `NET_TEST_CAPABILITY_PARTS` cannot turn the
        // hand-driven origins and plain receivers into emitters.
        .with_capability_parts(false);
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: TEST_BUFFER_SIZE,
        recv_buffer_size: TEST_BUFFER_SIZE,
    };
    cfg
}

/// A node and the key it signs with (an origin's parts are signed with
/// its own entity key; nothing in the node emits them yet).
async fn build_node() -> (Arc<MeshNode>, EntityKeypair) {
    let keypair = EntityKeypair::generate();
    let node = MeshNode::new(keypair.clone(), test_config())
        .await
        .expect("MeshNode::new");
    (Arc::new(node), keypair)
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

fn start_all(nodes: &[&Arc<MeshNode>]) {
    for n in nodes {
        n.start();
    }
}

async fn wait_for(deadline: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let until = Instant::now() + deadline;
    while Instant::now() < until {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cond()
}

/// Past both late-attacher replay passes (250 ms and 2 s after a session
/// comes up), so a witness that counts resends sees only repairs.
async fn settle_replays() {
    tokio::time::sleep(Duration::from_millis(2_300)).await;
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn node_entry() -> CapabilityEntry {
    CapabilityEntry::node(NodeBody {
        tags: vec!["hardware.cpu_cores=8".into()],
        ..NodeBody::default()
    })
}

fn tool_entry(id: &str) -> CapabilityEntry {
    CapabilityEntry::tool(ToolBody {
        tool: ToolCapability::new(id, id),
        metadata: BTreeMap::new(),
        ai_tool: true,
    })
}

/// A metadata entry of one part on its own (a ~1,005-byte record).
fn big_meta(i: usize) -> CapabilityEntry {
    CapabilityEntry::meta(format!("key{i:03}"), "v".repeat(980))
}

fn header(
    kp: &EntityKeypair,
    era: u64,
    revision: u32,
    part_number: u16,
    part_count: u16,
) -> PartHeader {
    PartHeader {
        hop_count: 0,
        entity_id: kp.entity_id().0,
        scope: 0,
        era,
        revision,
        part_number,
        part_count,
        expiry: (unix_ms() / 1_000 + 300) as u32,
    }
}

/// `entries` as the signed parts of `(era, revision)`, numbered in order.
fn parts_of(
    kp: &EntityKeypair,
    era: u64,
    revision: u32,
    entries: &[CapabilityEntry],
) -> Vec<Vec<u8>> {
    let bodies: Vec<Vec<u8>> = entries.iter().map(CapabilityEntry::encode_body).collect();
    let records: Vec<EntryRecord<'_>> = entries
        .iter()
        .zip(&bodies)
        .map(|(entry, body)| EntryRecord::upsert(entry.kind, &entry.id, body))
        .collect();
    let packed = pack_records(0, &records).expect("pack");
    let count = packed.len() as u16;
    packed
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            payload
                .encode(&header(kp, era, revision, i as u16, count))
                .expect("encode")
                .sign_with(|m| kp.sign(m).to_bytes())
        })
        .collect()
}

/// Send `parts` from origin node `from` to its session peer `to`, a few
/// at a time so no socket buffer overflows on the way.
async fn send_parts(from: &Arc<MeshNode>, to: u64, parts: &[Vec<u8>]) {
    for (i, part) in parts.iter().enumerate() {
        from.send_subprotocol_to_node(to, SUBPROTOCOL_CAPABILITY_PART, part)
            .await
            .expect("send part");
        if i % 16 == 15 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

fn has_tag(node: &MeshNode, origin: u64, tag: &str) -> bool {
    synthesize_capability_set_if_known(node.capability_fold(), origin)
        .is_some_and(|caps| caps.tags.iter().any(|t| t.to_string() == tag))
}

fn complete(node: &MeshNode, origin: u64) -> bool {
    capability_set_completeness(node.capability_fold(), origin) == Some(true)
}

// =========================================================================
// Repair
// =========================================================================

/// §7, rule 6: one lost part costs one re-request of that part, not a
/// resend. A — R — B; part 100 of 201 is lost on R → B (a seam on R's
/// forwarder). B asks R, which holds it, exactly once, naming exactly
/// it; R resends exactly it.
#[tokio::test]
async fn one_lost_part_costs_one_want() {
    let (a, a_kp) = build_node().await;
    let (r, _) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &r).await;
    handshake(&r, &b).await;
    start_all(&[&a, &r, &b]);
    settle_replays().await;

    let mut entries = vec![node_entry()];
    entries.extend((0..200).map(big_meta));
    let parts = parts_of(&a_kp, unix_ms(), 0, &entries);
    assert_eq!(parts.len(), 201, "one part per entry");
    let lost = 100u16;
    r.drop_capability_part_forward_for_test(a.node_id(), 0, lost);
    send_parts(&a, r.node_id(), &parts).await;

    let a_id = a.node_id();
    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)
            && b.capability_entry_count(a_id) == 201)
        .await,
        "B never completed A's era: {:?}",
        b.capability_part_stats()
    );
    // Let any further (wrong) repair round show itself.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let asked = b.capability_part_stats();
    let served = r.capability_part_stats();
    assert_eq!(asked.wants_sent, 1, "exactly one Want: {asked:?}");
    assert_eq!(
        asked.want_parts_requested, 1,
        "naming exactly the lost part"
    );
    assert_eq!(served.wants_received, 1);
    assert_eq!(
        served.parts_served, 1,
        "and exactly it is resent: {served:?}"
    );
    assert_eq!(served.not_held_sent, 0);
    assert_eq!(served.parts_replayed, 0, "no replay resent anything either");
    assert_eq!(asked.parts_accepted, 201);
}

/// §7: any holder can answer, because parts are signed. B has no session
/// to the origin; a multi-part entry's middle slice is lost on R → B, and
/// R's relay part cache repairs it, so the entry lands whole (rule 9).
#[tokio::test]
async fn a_node_without_a_session_to_the_origin_repairs_from_a_relay() {
    let (a, a_kp) = build_node().await;
    let (r, _) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &r).await;
    handshake(&r, &b).await;
    start_all(&[&a, &r, &b]);
    settle_replays().await;
    assert_eq!(b.peer_count(), 1, "B's only session is to R");

    // A tool with a ~9 KB schema: one entry over ten slices.
    let mut schema_tool = ToolCapability::new("schema-tool", "schema-tool");
    schema_tool.input_schema = Some(format!("{{\"description\":\"{}\"}}", "s".repeat(9_000)));
    let big = CapabilityEntry::tool(ToolBody {
        tool: schema_tool,
        metadata: BTreeMap::new(),
        ai_tool: true,
    });
    let parts = parts_of(&a_kp, unix_ms(), 0, &[node_entry(), big]);
    assert!(parts.len() >= 10, "{} parts", parts.len());
    r.drop_capability_part_forward_for_test(a.node_id(), 0, 5);
    send_parts(&a, r.node_id(), &parts).await;

    let a_id = a.node_id();
    assert!(
        wait_for(Duration::from_secs(10), || has_tag(
            &b,
            a_id,
            "ai-tool:schema-tool"
        ) && complete(&b, a_id))
        .await,
        "the multi-part entry never landed on B: {:?}",
        b.capability_part_stats()
    );
    let caps = synthesize_capability_set_if_known(b.capability_fold(), a_id).expect("known");
    let schema = caps
        .metadata
        .get("tool::schema-tool::input_schema")
        .expect("the schema rode inside the entry");
    assert!(schema.len() > 9_000);
    assert!(b.capability_part_stats().wants_sent >= 1);
    assert!(r.capability_part_stats().parts_served >= 1);
}

// =========================================================================
// Forwarding and replay
// =========================================================================

/// §8: cut-through. A — R1 — R2 — B. The first tool is usable at B, three
/// hops away, before the origin has sent its last part: no hop waits for
/// the set (or for anything but each part's own signature).
#[tokio::test]
async fn parts_cut_through_three_hops() {
    let (a, a_kp) = build_node().await;
    let (r1, _) = build_node().await;
    let (r2, _) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &r1).await;
    handshake(&r1, &r2).await;
    handshake(&r2, &b).await;
    start_all(&[&a, &r1, &r2, &b]);

    let mut entries = vec![node_entry(), tool_entry("tool-first")];
    entries.extend((0..40).map(big_meta));
    let parts = parts_of(&a_kp, unix_ms(), 0, &entries);
    let (head, rest) = parts.split_at(1);
    assert!(!rest.is_empty());
    let a_id = a.node_id();

    // Only the first part (the node entry and the first tool).
    send_parts(&a, r1.node_id(), head).await;
    assert!(
        wait_for(Duration::from_secs(5), || has_tag(
            &b,
            a_id,
            "ai-tool:tool-first"
        ))
        .await,
        "the first tool did not cut through three hops: {:?}",
        b.capability_part_stats()
    );
    assert!(!complete(&b, a_id), "B knows the set is not complete yet");

    send_parts(&a, r1.node_id(), rest).await;
    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)).await,
        "B never completed: {:?}",
        b.capability_part_stats()
    );
    assert_eq!(b.capability_entry_count(a_id), entries.len());
    // Verbatim forwarding: each relay forwarded each part once.
    assert_eq!(
        r1.capability_part_stats().parts_forwarded,
        parts.len() as u64
    );
    assert_eq!(
        r2.capability_part_stats().parts_forwarded,
        parts.len() as u64
    );
}

/// §8 "Late attachers": a peer that attaches after the flood gets each
/// origin's CURRENT era from the relay part cache — not the era before.
#[tokio::test]
async fn a_late_attacher_receives_the_current_era() {
    let (a, a_kp) = build_node().await;
    let (r, _) = build_node().await;
    handshake(&a, &r).await;
    start_all(&[&a, &r]);
    let a_id = a.node_id();

    let first_era = unix_ms();
    let old = parts_of(
        &a_kp,
        first_era,
        0,
        &[
            node_entry(),
            tool_entry("old-tool"),
            tool_entry("kept-tool"),
        ],
    );
    send_parts(&a, r.node_id(), &old).await;
    assert!(
        wait_for(Duration::from_secs(5), || has_tag(
            &r,
            a_id,
            "ai-tool:old-tool"
        ))
        .await
    );
    let current = parts_of(
        &a_kp,
        first_era + 1,
        0,
        &[
            node_entry(),
            tool_entry("kept-tool"),
            tool_entry("new-tool"),
        ],
    );
    send_parts(&a, r.node_id(), &current).await;
    assert!(
        wait_for(Duration::from_secs(5), || has_tag(
            &r,
            a_id,
            "ai-tool:new-tool"
        ) && !has_tag(
            &r,
            a_id,
            "ai-tool:old-tool"
        ))
        .await,
        "R never swept the old era"
    );

    // C attaches to R only now (R, running, dials it).
    let (c, _) = build_node().await;
    handshake(&r, &c).await;
    c.start();
    assert!(
        wait_for(Duration::from_secs(5), || has_tag(
            &c,
            a_id,
            "ai-tool:new-tool"
        ) && complete(&c, a_id))
        .await,
        "the late attacher never received the current era: {:?}",
        c.capability_part_stats()
    );
    assert!(has_tag(&c, a_id, "ai-tool:kept-tool"));
    assert!(
        !has_tag(&c, a_id, "ai-tool:old-tool"),
        "the old era is not replayed"
    );
    assert_eq!(c.capability_entry_count(a_id), 3);
    assert!(r.capability_part_stats().parts_replayed >= current.len() as u64);
}

// =========================================================================
// Authenticity and budgets
// =========================================================================

/// §3: every header field is signed. A part spliced into another
/// position, signed by another key, relabelled as another origin's on a
/// direct session, or replayed from an older era is refused at the first
/// hop — and never forwarded.
#[tokio::test]
async fn a_spliced_or_replayed_part_is_refused() {
    let (a, a_kp) = build_node().await;
    let (r, _) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &r).await;
    handshake(&r, &b).await;
    start_all(&[&a, &r, &b]);
    // No replay pass may resend anything to B while this counts.
    settle_replays().await;
    let (a_id, r_id) = (a.node_id(), r.node_id());

    let era = unix_ms();
    let genuine = parts_of(&a_kp, era, 0, &[node_entry(), tool_entry("genuine")]);
    assert_eq!(genuine.len(), 1);

    // Spliced: the genuine part moved to another position (part_number is
    // signed, so its signature no longer covers it).
    let mut spliced =
        parts_of(&a_kp, era, 0, &[node_entry(), tool_entry("x"), big_meta(0)])[0].clone();
    assert_eq!(Part::decode(&spliced).unwrap().header.part_count, 2);
    spliced[49] = 1; // part_number 0 -> 1
                     // Forged: A's entity id, another key's signature.
    let forger = EntityKeypair::generate();
    let mut forged_header = header(&a_kp, era, 0, 0, 1);
    forged_header.entity_id = a_kp.entity_id().0;
    let forged_parts = {
        let entry = tool_entry("forged");
        let body = entry.encode_body();
        let record = EntryRecord::upsert(entry.kind, &entry.id, &body);
        pack_records(0, &[record]).unwrap()[0]
            .encode(&forged_header)
            .unwrap()
            .sign_with(|m| forger.sign(m).to_bytes())
    };
    // Relabelled: a genuine part of ANOTHER origin, sent by A as if it
    // were direct (hop 0) — A may only speak for itself.
    let other = parts_of(&forger, era, 0, &[node_entry(), tool_entry("relabelled")]);

    for bad in [&spliced, &forged_parts, &other[0]] {
        a.send_subprotocol_to_node(r_id, SUBPROTOCOL_CAPABILITY_PART, bad)
            .await
            .expect("send");
    }
    assert!(
        wait_for(Duration::from_secs(3), || {
            let s = r.capability_part_stats();
            s.verify_failures == 2 && s.parts_binding_refused == 1
        })
        .await,
        "R did not refuse all three: {:?}",
        r.capability_part_stats()
    );

    // The genuine current era lands; a part of an OLDER era, freshly and
    // validly signed, is then refused as stale (§4) and not forwarded.
    send_parts(&a, r_id, &genuine).await;
    assert!(
        wait_for(Duration::from_secs(5), || has_tag(
            &b,
            a_id,
            "ai-tool:genuine"
        ))
        .await
    );
    let older = parts_of(&a_kp, era - 60_000, 0, &[node_entry(), tool_entry("stale")]);
    send_parts(&a, r_id, &older).await;
    assert!(
        wait_for(Duration::from_secs(3), || r
            .capability_part_stats()
            .parts_refused
            == 1)
        .await,
        "the older era was not refused: {:?}",
        r.capability_part_stats()
    );
    tokio::time::sleep(Duration::from_millis(300)).await;

    let r_stats = r.capability_part_stats();
    assert_eq!(r_stats.parts_forwarded, 1, "only the genuine part went on");
    let b_stats = b.capability_part_stats();
    assert_eq!(
        b_stats.parts_received, 1,
        "B saw only the genuine part: {b_stats:?}"
    );
    for tag in ["ai-tool:x", "ai-tool:forged", "ai-tool:stale"] {
        assert!(
            !has_tag(&r, a_id, tag) && !has_tag(&b, a_id, tag),
            "{tag} landed"
        );
    }
    assert!(!has_tag(&r, forger.node_id(), "ai-tool:relabelled"));
}

/// Decision 12: a session's parts past 2,000 a second are dropped BEFORE
/// verification. A peer flooding signed-looking garbage gets at most its
/// budget of verifications out of this node, and none of it is forwarded.
#[tokio::test]
async fn the_verification_budget_drops_before_verifying() {
    let (a, a_kp) = build_node().await;
    let (r, _) = build_node().await;
    handshake(&a, &r).await;
    start_all(&[&a, &r]);
    let r_id = r.node_id();

    // Small (121-byte) refresh parts, each distinct, each with a garbage
    // signature: every one that is verified fails.
    let era = unix_ms();
    let base = header(&a_kp, era, 0, 0, 1);
    let flood: Vec<Vec<u8>> = (0..8_000u32)
        .map(|i| {
            let mut h = base;
            h.expiry += i;
            encode_refresh_part(&h)
                .expect("encode")
                .with_signature([0xA5; 64])
        })
        .collect();
    let started = Instant::now();
    for part in &flood {
        a.send_subprotocol_to_node(r_id, SUBPROTOCOL_CAPABILITY_PART, part)
            .await
            .expect("send");
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let elapsed = started.elapsed().as_secs_f64();

    let s = r.capability_part_stats();
    assert!(
        s.parts_over_verify_budget > 0,
        "no part was over budget: {s:?}"
    );
    // Every part that was verified failed; none over budget was verified.
    assert_eq!(s.verify_failures, s.verifications, "{s:?}");
    let ceiling = 2_000 + (2_000.0 * elapsed).ceil() as u64;
    assert!(
        s.verifications <= ceiling,
        "{} verifications in {elapsed:.2} s; the budget allows {ceiling}",
        s.verifications
    );
    assert_eq!(
        s.verifications + s.parts_over_verify_budget + s.parts_duplicate,
        s.parts_received,
        "every received part was either verified or dropped before it: {s:?}"
    );
    assert_eq!(s.parts_forwarded, 0);
    assert_eq!(s.parts_accepted, 0);
}

// =========================================================================
// The transition (decision 11)
// =========================================================================

/// A whole-set `0x0C00` announcement keeps its own path: it is one
/// complete era, whole-set replaced, as before this slice.
#[tokio::test]
async fn a_legacy_announcement_materializes_as_one_complete_era() {
    let (a, _) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    start_all(&[&a, &b]);
    let a_id = a.node_id();

    a.announce_capabilities(CapabilitySet::new().add_tag("legacy-gpu"))
        .await
        .expect("announce");
    let filter = CapabilityFilter::new().require_tag("legacy-gpu");
    assert!(
        wait_for(Duration::from_secs(5), || b
            .find_nodes_by_filter(&filter)
            .contains(&a_id))
        .await
    );
    assert!(complete(&b, a_id), "a whole set is complete by definition");
    assert_eq!(b.capability_entry_count(a_id), 0, "no parts were involved");
    assert_eq!(b.capability_part_stats().legacy_ignored, 0);
}

/// Once any part from an origin has verified, its whole-set `0x0C00`
/// announcements are not applied: both would write the origin's one fold
/// membership, and the legacy set would replace the per-entry union.
#[tokio::test]
async fn legacy_is_ignored_after_parts() {
    let (a, a_kp) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    start_all(&[&a, &b]);
    let a_id = a.node_id();

    let parts = parts_of(
        &a_kp,
        unix_ms(),
        0,
        &[node_entry(), tool_entry("parts-tool")],
    );
    send_parts(&a, b.node_id(), &parts).await;
    assert!(
        wait_for(Duration::from_secs(5), || has_tag(
            &b,
            a_id,
            "ai-tool:parts-tool"
        ))
        .await
    );

    a.announce_capabilities(CapabilitySet::new().add_tag("legacy-only"))
        .await
        .expect("announce");
    // It arrives and is either ignored (counted) or applied (visible).
    let filter = CapabilityFilter::new().require_tag("legacy-only");
    wait_for(Duration::from_secs(5), || {
        b.capability_part_stats().legacy_ignored >= 1
            || b.find_nodes_by_filter(&filter).contains(&a_id)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !b.find_nodes_by_filter(&filter).contains(&a_id),
        "the whole-set announcement replaced the parts view"
    );
    assert_eq!(b.capability_part_stats().legacy_ignored, 1);
    assert!(
        has_tag(&b, a_id, "ai-tool:parts-tool"),
        "the parts view stays"
    );
}

// =========================================================================
// Emission (slice 5): the node emits its own parts
// =========================================================================

/// A node that announces as parts, with no announce coalescing in the
/// way of the per-change witnesses.
fn parts_config() -> MeshNodeConfig {
    test_config()
        .with_capability_parts(true)
        .with_min_announce_interval(Duration::ZERO)
}

async fn build_parts_node_with(keypair: EntityKeypair, cfg: MeshNodeConfig) -> Arc<MeshNode> {
    Arc::new(MeshNode::new(keypair, cfg).await.expect("MeshNode::new"))
}

async fn build_parts_node() -> Arc<MeshNode> {
    build_parts_node_with(EntityKeypair::generate(), parts_config()).await
}

fn tools(ids: impl IntoIterator<Item = usize>) -> Vec<ToolCapability> {
    ids.into_iter()
        .map(|i| ToolCapability::new(format!("tool-{i:04}"), format!("tool-{i:04}")))
        .collect()
}

fn tool_set(ids: impl IntoIterator<Item = usize>) -> CapabilitySet {
    CapabilitySet::new().add_tools(tools(ids))
}

/// The tool ids `node` sees for `origin`, sorted.
fn tool_ids(node: &MeshNode, origin: u64) -> Vec<String> {
    let mut ids: Vec<String> = synthesize_capability_set_if_known(node.capability_fold(), origin)
        .map(|caps| {
            caps.views()
                .tools()
                .iter()
                .map(|t| t.tool_id.clone())
                .collect()
        })
        .unwrap_or_default();
    ids.sort();
    ids
}

fn expected_ids(ids: impl IntoIterator<Item = usize>) -> Vec<String> {
    let mut out: Vec<String> = ids.into_iter().map(|i| format!("tool-{i:04}")).collect();
    out.sort();
    out
}

/// The tool ids `node` sees for `origin`, in the order it numbers them.
fn tool_order(node: &MeshNode, origin: u64) -> Vec<String> {
    synthesize_capability_set_if_known(node.capability_fold(), origin)
        .map(|caps| {
            caps.views()
                .tools()
                .iter()
                .map(|t| t.tool_id.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// Slice 5, §7: the origin answers `Want`s for its OWN parts. The relay
/// part cache never holds a node's own parts, so without the emitter
/// serving them a part the origin lost on its first link could be
/// repaired by nobody. Part 3 of A's era is lost on A → B (a seam on A's
/// own send); B asks A, its only source, and A resends exactly it.
#[tokio::test]
async fn the_origin_answers_wants_for_its_own_parts() {
    let a = build_parts_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    start_all(&[&a, &b]);
    settle_replays().await;
    let a_id = a.node_id();
    a.drop_capability_part_forward_for_test(a_id, 0, 3);
    a.announce_capabilities(tool_set(0..400))
        .await
        .expect("announce");
    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)
            && tool_ids(&b, a_id).len() == 400)
        .await,
        "B never repaired A's lost part: {:?}",
        b.capability_part_stats()
    );
    let (a_stats, b_stats) = (a.capability_part_stats(), b.capability_part_stats());
    assert_eq!(b_stats.wants_sent, 1, "{b_stats:?}");
    assert_eq!(b_stats.want_parts_requested, 1);
    assert_eq!(a_stats.own_parts_served, 1, "{a_stats:?}");
    assert_eq!(a_stats.not_held_sent, 0);
}

/// Slice 5, §8 "Late attachers", for the origin itself: a peer that
/// attaches after the origin announced gets the origin's whole current
/// era — every revision — pushed on session open, with nothing to repair.
#[tokio::test]
async fn a_direct_late_attacher_gets_the_origins_whole_era() {
    let a = build_parts_node().await;
    a.start();
    let a_id = a.node_id();
    // An era and two revisions, emitted while A has no peer at all (the
    // send boundary runs with no one to send to).
    a.announce_capabilities(tool_set(0..300))
        .await
        .expect("announce");
    a.announce_capabilities(tool_set(0..301))
        .await
        .expect("announce");
    a.announce_capabilities(tool_set(1..301))
        .await
        .expect("announce");
    let emitted = a.capability_part_stats();
    assert_eq!((emitted.eras_started, emitted.revisions_emitted), (1, 2));

    // B attaches only now (A, started, dials it).
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    b.start();
    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)
            && tool_ids(&b, a_id) == expected_ids(1..301))
        .await,
        "the late attacher never got A's era: {:?}",
        b.capability_part_stats()
    );
    assert_eq!(
        b.capability_part_stats().wants_sent,
        0,
        "the session push carried the whole era: nothing to repair"
    );
}

/// A peer that dials the origin — the session the origin's responder
/// path installs, which pushes nothing — after the origin's era went out,
/// gets the WHOLE era with the origin's next change, not just the diff.
///
/// The broadcast used to send what no broadcast had carried yet, one
/// cursor for every peer: the attacher got revision 1 alone, could not
/// complete the era from it, ignored the origin's whole-set copies from
/// then on (decision 11), and saw an incomplete set until a `Want` round
/// repaired revision 0 — 500 ms of quiet first. That is what took
/// `net-mesh typegen`'s discovery past its budget in CI (#1615): the CLI
/// dials a node whose node entry changed once after its first announce.
///
/// Inverse: broadcast `own().take_broadcast()` to every peer instead of
/// each peer's `own_parts_for` — B sends a `Want` and A serves it.
#[tokio::test]
async fn a_peer_that_dials_the_origin_gets_the_whole_era_with_the_next_change() {
    let a = build_parts_node().await;
    a.start();
    let a_id = a.node_id();
    a.announce_capabilities(tool_set(0..300))
        .await
        .expect("announce");
    assert_eq!(a.capability_part_stats().eras_started, 1);

    // B dials A the way `net-mesh` attaches to a running node
    // (`connect_via`, A not `accept`ing): A's responder path installs the
    // session and pushes nothing to B when it opens.
    let (b, _) = build_node().await;
    b.start();
    b.connect_via(a.local_addr(), a.public_key(), a_id)
        .await
        .expect("connect_via");

    // A's next change, before the replay's settle: revision 1.
    a.announce_capabilities(tool_set(0..301))
        .await
        .expect("announce");
    assert_eq!(a.capability_part_stats().revisions_emitted, 1);
    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)
            && tool_ids(&b, a_id) == expected_ids(0..301))
        .await,
        "B never completed A's era: {:?}",
        b.capability_part_stats()
    );
    // Past the repair client's quiet period and both replay passes: a
    // repair, had one been needed, has been asked for by now.
    settle_replays().await;
    let (a_stats, b_stats) = (a.capability_part_stats(), b.capability_part_stats());
    assert_eq!(
        b_stats.wants_sent, 0,
        "the broadcast carried the whole era to B: nothing to repair ({b_stats:?})"
    );
    assert_eq!(a_stats.own_parts_served, 0, "{a_stats:?}");
}

/// The DISC-01 witness split (slice 5), over the wire: with parts on, a
/// set no packet carries — a 9 KB metadata value and a tool with a ~9 KB
/// input schema — is announced, and reaches a peer two hops away whole,
/// the tool as one atomic multi-part entry. The whole-set copy, which no
/// peer could receive, is not sent. (Parts off, the refusal stands:
/// `mesh::…::an_announcement_over_the_packet_limit_is_refused_with_parts_off`.)
#[tokio::test]
async fn an_over_one_packet_set_reaches_a_peer_two_hops_away() {
    let a = build_parts_node().await;
    let (r, _) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &r).await;
    handshake(&r, &b).await;
    start_all(&[&a, &r, &b]);
    let a_id = a.node_id();

    let mut schema_tool = ToolCapability::new("schema-tool", "schema-tool");
    schema_tool.input_schema = Some(format!("{{\"description\":\"{}\"}}", "s".repeat(9_000)));
    let caps = CapabilitySet::new()
        .add_tag("big-set")
        .with_metadata("blob", "x".repeat(9_000))
        .add_tools(vec![schema_tool]);
    a.announce_capabilities(caps)
        .await
        .expect("with parts on the set is announced");

    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)
            && has_tag(&b, a_id, "big-set"))
        .await,
        "B never completed A's era: {:?}",
        b.capability_part_stats()
    );
    let caps = synthesize_capability_set_if_known(b.capability_fold(), a_id).expect("known");
    assert_eq!(caps.metadata.get("blob").map(String::len), Some(9_000));
    let tool = caps
        .views()
        .tools()
        .iter()
        .find(|t| t.tool_id == "schema-tool")
        .cloned()
        .expect("the tool landed");
    assert!(
        tool.input_schema.is_some_and(|s| s.len() > 9_000),
        "the schema rode inside its entry, whole"
    );
    let a_stats = a.capability_part_stats();
    assert!(a_stats.legacy_suppressed >= 1, "{a_stats:?}");
    assert_eq!(
        b.capability_part_stats().legacy_ignored,
        0,
        "no whole-set copy was sent"
    );
}

/// Slice 5: large sets are discovered over the wire two hops away — a
/// 1,600-tool node and a 320-service node, each far past one packet.
#[tokio::test]
async fn large_sets_are_discovered_two_hops_away() {
    let tool_host = build_parts_node().await;
    let gateway = build_parts_node().await;
    let (r, _) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&tool_host, &r).await;
    handshake(&gateway, &r).await;
    handshake(&r, &b).await;
    start_all(&[&tool_host, &gateway, &r, &b]);
    let (t_id, g_id) = (tool_host.node_id(), gateway.node_id());

    tool_host
        .announce_capabilities(tool_set(0..1_600))
        .await
        .expect("1,600 tools");
    let mut services = CapabilitySet::new();
    for i in 0..320 {
        services = services.add_tag(format!("nrpc:svc.gateway.{i:04}.example"));
    }
    gateway
        .announce_capabilities(services)
        .await
        .expect("320 services");

    assert!(
        wait_for(Duration::from_secs(20), || complete(&b, t_id)
            && complete(&b, g_id)
            && tool_ids(&b, t_id).len() == 1_600)
        .await,
        "B: {} tools, complete {}/{}: {:?}",
        tool_ids(&b, t_id).len(),
        complete(&b, t_id),
        complete(&b, g_id),
        b.capability_part_stats()
    );
    assert_eq!(tool_ids(&b, t_id), expected_ids(0..1_600));
    let filter = CapabilityFilter::new().require_tag("nrpc:svc.gateway.0319.example");
    assert!(b.find_nodes_by_filter(&filter).contains(&g_id));
    let caps = synthesize_capability_set_if_known(b.capability_fold(), g_id).expect("known");
    let services = caps
        .tags
        .iter()
        .filter(|t| t.to_string().starts_with("nrpc:svc.gateway."))
        .count();
    assert_eq!(services, 320);
}

/// Slice 5, §6: a change of one tool is one diff of one part on each link,
/// said again by the beacons that follow a change, and the receiver sees
/// exactly one per-entry change (`Added`).
#[tokio::test]
async fn a_one_tool_change_is_one_diff() {
    let a = build_parts_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    start_all(&[&a, &b]);
    let a_id = a.node_id();
    a.announce_capabilities(tool_set(0..40))
        .await
        .expect("announce");
    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)
            && tool_ids(&b, a_id).len() == 40)
        .await
    );
    settle_replays().await;
    let (a0, b0) = (a.capability_part_stats(), b.capability_part_stats());

    a.announce_capabilities(tool_set(0..41))
        .await
        .expect("announce");
    assert!(
        wait_for(Duration::from_secs(5), || tool_ids(&b, a_id)
            == expected_ids(0..41))
        .await
    );
    // Let any further (wrong) traffic show itself.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (a1, b1) = (a.capability_part_stats(), b.capability_part_stats());
    assert_eq!(a1.revisions_emitted - a0.revisions_emitted, 1, "{a1:?}");
    assert_eq!(a1.eras_started, a0.eras_started, "no new era");
    assert_eq!(
        a1.parts_sent - a0.parts_sent,
        3,
        "the part and its first two beacons on the one link: {a1:?}"
    );
    assert_eq!(
        b1.entry_changes - b0.entry_changes,
        1,
        "exactly one Added at the receiver: {b1:?}"
    );
    assert_eq!(b1.parts_accepted - b0.parts_accepted, 1);
    assert!(complete(&b, a_id));
}

/// Slice 5, §5/§6: removal. One tool removed is one tombstone in a
/// revision; enough removed that tombstones pass a quarter of the live
/// set starts a new era (compaction), whose completion sweeps the rest —
/// and the entries the new era re-asserts produce no event at all (no
/// `Removed`/`Added` flicker).
#[tokio::test]
async fn compaction_starts_a_new_era_without_flicker() {
    let a = build_parts_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    start_all(&[&a, &b]);
    let a_id = a.node_id();
    a.announce_capabilities(tool_set(0..40))
        .await
        .expect("announce");
    assert!(wait_for(Duration::from_secs(10), || tool_ids(&b, a_id).len() == 40).await);
    settle_replays().await;

    // One removed: a tombstone in revision 1.
    let b0 = b.capability_part_stats();
    a.announce_capabilities(tool_set(1..40))
        .await
        .expect("announce");
    assert!(
        wait_for(Duration::from_secs(5), || tool_ids(&b, a_id)
            == expected_ids(1..40))
        .await,
        "the tombstone did not remove tool-0000"
    );
    let a1 = a.capability_part_stats();
    assert_eq!((a1.eras_started, a1.revisions_emitted), (1, 1), "{a1:?}");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let b1 = b.capability_part_stats();
    assert_eq!(b1.entry_changes - b0.entry_changes, 1, "one Removed");

    // Twelve more removed: 13 tombstones over 27 live entries is past a
    // quarter, so this is a new era, not revision 2.
    a.announce_capabilities(tool_set(13..40))
        .await
        .expect("announce");
    assert!(
        wait_for(Duration::from_secs(5), || tool_ids(&b, a_id)
            == expected_ids(13..40)
            && complete(&b, a_id))
        .await,
        "the new era's sweep did not remove the absent tools: {:?}",
        tool_ids(&b, a_id)
    );
    let a2 = a.capability_part_stats();
    assert_eq!(a2.eras_started, 2, "compaction started an era: {a2:?}");
    assert_eq!(a2.revisions_emitted, 1);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let b2 = b.capability_part_stats();
    assert_eq!(
        b2.entry_changes - b1.entry_changes,
        12,
        "only the twelve removed tools changed; the 27 re-asserted ones did not \
         flicker: {b2:?}"
    );
}

/// Slice 5, §5 (decision 4): an unchanged set's keep-alive is one signed
/// refresh part — 121 bytes per link — and it extends the receiver's
/// entries past the expiry they arrived with.
#[tokio::test]
async fn a_keep_alive_is_one_refresh_part() {
    // Keep-alive every 2 s, TTL 4 s (2 × the cadence).
    let cfg = parts_config().with_capability_reannounce_interval(Duration::from_secs(2));
    let a = build_parts_node_with(EntityKeypair::generate(), cfg).await;
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    start_all(&[&a, &b]);
    let a_id = a.node_id();
    // 200 tools: over one packet, so no whole-set copy rides beside the
    // parts and every byte on the link is the parts plane's.
    let started = Instant::now();
    a.announce_capabilities_with(tool_set(0..200), Duration::from_secs(4), true)
        .await
        .expect("announce");
    assert!(wait_for(Duration::from_secs(5), || tool_ids(&b, a_id).len() == 200).await);
    // Past the session's replay passes (each sends one beacon of A's era).
    settle_replays().await;
    let a0 = a.capability_part_stats();
    assert!(a0.legacy_suppressed >= 1, "{a0:?}");
    assert!(
        wait_for(Duration::from_secs(5), || a
            .capability_part_stats()
            .refreshes_emitted
            > a0.refreshes_emitted)
        .await,
        "no keep-alive refresh: {:?}",
        a.capability_part_stats()
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    let a1 = a.capability_part_stats();
    let keep_alives = a1.refreshes_emitted - a0.refreshes_emitted;
    assert_eq!(a1.revisions_emitted, a0.revisions_emitted, "no diff");
    assert_eq!(a1.eras_started, a0.eras_started, "no new era");
    let sent = a1.parts_sent - a0.parts_sent;
    let bytes = a1.part_bytes_sent - a0.part_bytes_sent;
    assert_eq!(
        sent, keep_alives,
        "one part per keep-alive per link: {a1:?}"
    );
    assert_eq!(bytes, 121 * keep_alives, "a refresh part is 121 bytes");

    // Well past the 4 s the era arrived with, the entries are still held:
    // the refreshes extended them.
    let until = Duration::from_secs(8).saturating_sub(started.elapsed());
    tokio::time::sleep(until).await;
    assert_eq!(
        tool_ids(&b, a_id).len(),
        200,
        "{:?}",
        b.capability_part_stats()
    );
    assert!(complete(&b, a_id));
}

/// Slice 5, §4 (decision 13): a restarted origin starts a higher era (wall
/// clock, nothing persisted), which supersedes the old one cleanly at a
/// receiver: what the new era re-asserts stays, what it drops is swept.
#[tokio::test]
async fn a_restart_starts_a_higher_era() {
    let keypair = EntityKeypair::generate();
    let a = build_parts_node_with(keypair.clone(), parts_config()).await;
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    start_all(&[&a, &b]);
    let a_id = a.node_id();
    a.announce_capabilities(tool_set([1, 2]).add_tag("first-life"))
        .await
        .expect("announce");
    assert!(
        wait_for(Duration::from_secs(5), || tool_ids(&b, a_id)
            == expected_ids([1, 2]))
        .await
    );
    a.shutdown().await.expect("shutdown");
    drop(a);

    // The same identity, a new process: a new emitter, a new era.
    let a2 = build_parts_node_with(keypair, parts_config()).await;
    assert_eq!(a2.node_id(), a_id);
    // The survivor dials the returning node (a started node cannot
    // `accept` a new direct handshake; `cold_start_smoke` does the same).
    handshake(&b, &a2).await;
    a2.start();
    a2.announce_capabilities(tool_set([1, 3]).add_tag("second-life"))
        .await
        .expect("announce");
    assert!(
        wait_for(Duration::from_secs(10), || tool_ids(&b, a_id)
            == expected_ids([1, 3])
            && has_tag(&b, a_id, "second-life")
            && !has_tag(&b, a_id, "first-life")
            && complete(&b, a_id))
        .await,
        "the new era did not supersede the old: {:?} {:?}",
        tool_ids(&b, a_id),
        b.capability_part_stats()
    );
    assert_eq!(a2.capability_part_stats().eras_started, 1);
}

/// The transition's dual emission (decision 11): a node that predates
/// parts (it drops `0x0C05`) still discovers a small-set node from the
/// whole-set copy sent beside the parts; a set over one packet reaches it
/// no longer (no regression: it never could), while a node that speaks
/// parts gets it.
#[tokio::test]
async fn dual_emission_reaches_an_old_format_only_receiver() {
    let a = build_parts_node().await;
    let (old, _) = build_node().await;
    old.ignore_capability_parts_for_test();
    let (new, _) = build_node().await;
    handshake(&a, &old).await;
    handshake(&a, &new).await;
    start_all(&[&a, &old, &new]);
    let a_id = a.node_id();

    // Tools added out of id order: the published set is numbered by id
    // (decision 6), so the old node reading the whole-set copy and the
    // new node reading parts number them alike.
    a.announce_capabilities(
        CapabilitySet::new()
            .add_tools(tools([2, 0, 1]))
            .add_tag("small-set"),
    )
    .await
    .expect("announce");
    for node in [&old, &new] {
        assert!(
            wait_for(Duration::from_secs(5), || has_tag(node, a_id, "small-set")
                && tool_ids(node, a_id) == expected_ids(0..3))
            .await,
            "the small set was not discovered"
        );
    }
    assert_eq!(
        tool_order(&old, a_id),
        tool_order(&new, a_id),
        "one numbering for both formats"
    );
    assert_eq!(tool_order(&new, a_id), expected_ids(0..3));
    assert_eq!(
        old.capability_entry_count(a_id),
        0,
        "the old node read 0x0C00"
    );
    assert!(
        new.capability_entry_count(a_id) > 0,
        "the new node read parts"
    );

    a.announce_capabilities(tool_set(0..200).add_tag("large-set"))
        .await
        .expect("announce");
    assert!(
        wait_for(Duration::from_secs(5), || has_tag(&new, a_id, "large-set")
            && tool_ids(&new, a_id).len() == 200)
        .await
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !has_tag(&old, a_id, "large-set"),
        "no whole-set copy over one packet was sent"
    );
    assert!(a.capability_part_stats().legacy_suppressed >= 1);
}

/// Parts off (the default in this release): emission is what it was — no
/// part is signed or sent, and the peer folds the whole-set announcement.
#[tokio::test]
async fn with_parts_off_nothing_but_the_whole_set_goes_out() {
    let (a, _) = build_node().await;
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    start_all(&[&a, &b]);
    let a_id = a.node_id();
    a.announce_capabilities(tool_set(0..3).add_tag("off"))
        .await
        .expect("announce");
    assert!(wait_for(Duration::from_secs(5), || has_tag(&b, a_id, "off")).await);
    settle_replays().await;
    let a_stats = a.capability_part_stats();
    assert_eq!(
        (
            a_stats.parts_signed,
            a_stats.parts_sent,
            a_stats.legacy_suppressed
        ),
        (0, 0, 0),
        "{a_stats:?}"
    );
    assert_eq!(b.capability_part_stats().parts_received, 0);
    assert_eq!(b.capability_entry_count(a_id), 0);
}

// =========================================================================
// Past the part TTL (review after v0.48)
// =========================================================================

/// An origin announcing 200 tools (over one packet: no whole-set copy
/// rides beside the parts) with a 4 s TTL and a keep-alive every 2 s, and
/// the moment its era's parts were first signed (they expire one TTL on).
async fn origin_with_short_ttl() -> (Arc<MeshNode>, Instant) {
    let cfg = parts_config().with_capability_reannounce_interval(Duration::from_secs(2));
    let a = build_parts_node_with(EntityKeypair::generate(), cfg).await;
    a.start();
    let started = Instant::now();
    a.announce_capabilities_with(tool_set(0..200), Duration::from_secs(4), true)
        .await
        .expect("announce");
    (a, started)
}

/// Wait until 6 s after `started`: past the 4 s the era's parts were
/// first signed with, with keep-alives (refreshes) flowing, and still in
/// the same era.
async fn past_the_part_ttl(a: &MeshNode, started: Instant) {
    tokio::time::sleep(Duration::from_secs(6).saturating_sub(started.elapsed())).await;
    let stats = a.capability_part_stats();
    assert_eq!(stats.eras_started, 1, "still the first era: {stats:?}");
    assert!(
        stats.refreshes_emitted >= 1,
        "keep-alives flowed: {stats:?}"
    );
}

/// Review after v0.48: a peer that attaches to the origin more than one
/// part TTL into an era gets the era from the session push. Every part
/// was signed with an expiry one TTL after the era started, and the push
/// re-sent them as signed: the attacher refused each one as expired
/// (the receiver checks a part's own expiry before anything else, so the
/// refreshes still flowing rescued nothing), and its `Want`s were
/// answered with the same expired parts, until the origin's next era.
#[tokio::test]
async fn a_peer_attaching_past_the_part_ttl_gets_the_origins_era() {
    let (a, started) = origin_with_short_ttl().await;
    let a_id = a.node_id();
    past_the_part_ttl(&a, started).await;

    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    b.start();
    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)
            && tool_ids(&b, a_id).len() == 200)
        .await,
        "the peer attaching past the TTL never got A's era: {:?}",
        b.capability_part_stats()
    );
    assert_eq!(
        b.capability_part_stats().wants_sent,
        0,
        "the session push carried the whole era unexpired: nothing to repair"
    );
}

/// Review after v0.48, the origin's `Want` answer: a part the origin's
/// session push loses past the part TTL is repaired from the origin with
/// an unexpired copy.
#[tokio::test]
async fn a_part_lost_past_the_part_ttl_is_repaired_from_the_origin() {
    let (a, started) = origin_with_short_ttl().await;
    let a_id = a.node_id();
    past_the_part_ttl(&a, started).await;

    a.drop_capability_part_forward_for_test(a_id, 0, 3);
    let (b, _) = build_node().await;
    handshake(&a, &b).await;
    b.start();
    assert!(
        wait_for(Duration::from_secs(10), || complete(&b, a_id)
            && tool_ids(&b, a_id).len() == 200)
        .await,
        "B never repaired the part lost past the TTL: {:?}",
        b.capability_part_stats()
    );
    let (a_stats, b_stats) = (a.capability_part_stats(), b.capability_part_stats());
    assert!(b_stats.wants_sent >= 1, "{b_stats:?}");
    assert!(a_stats.own_parts_served >= 1, "{a_stats:?}");
}

/// Review after v0.48, the relay's replay to a late attacher: A — R, and C
/// attaches to R only, past the part TTL. R's cache held the era's parts
/// as first signed, so its replay carried expired parts only (and the
/// refresh). R now withholds them, fetches unexpired copies from its own
/// source and passes them on: C completes from the replay alone. C asks
/// for nothing here, or it would, half a second after the last part, if
/// a slow R is still fetching.
#[tokio::test]
async fn a_late_attacher_through_a_relay_past_the_part_ttl_gets_the_era() {
    let (a, started) = origin_with_short_ttl().await;
    let a_id = a.node_id();
    let (r, _) = build_node().await;
    handshake(&a, &r).await;
    r.start();
    assert!(wait_for(Duration::from_secs(5), || tool_ids(&r, a_id).len() == 200).await);
    past_the_part_ttl(&a, started).await;

    let (c, _) = build_node().await;
    c.withhold_capability_wants_for_test();
    handshake(&r, &c).await;
    c.start();
    assert!(
        wait_for(Duration::from_secs(20), || complete(&c, a_id)
            && tool_ids(&c, a_id).len() == 200)
        .await,
        "the late attacher behind R never got A's era: {:?} / R {:?}",
        c.capability_part_stats(),
        r.capability_part_stats()
    );
    let c_stats = c.capability_part_stats();
    assert_eq!(
        c_stats.parts_refused, 0,
        "nothing expired reached C: {c_stats:?}"
    );
}

/// Review after v0.48, a `Want` answered by a relay: A — R — C from the
/// start, C deaf to parts until past the part TTL (the loss seam). It
/// then hears A's next refresh, asks R for the whole era, and R — whose
/// cached copies have expired — answers with unexpired ones it fetched
/// from A. Before, R answered with the expired copies, and C (which had
/// heard only a refresh) had no peer to ask in the first place.
#[tokio::test]
async fn a_want_to_a_relay_past_the_part_ttl_is_answered_unexpired() {
    let (a, started) = origin_with_short_ttl().await;
    let a_id = a.node_id();
    let (r, _) = build_node().await;
    let (c, _) = build_node().await;
    c.set_capability_part_loss_for_test(1_000_000);
    handshake(&a, &r).await;
    handshake(&r, &c).await;
    start_all(&[&r, &c]);
    assert!(wait_for(Duration::from_secs(5), || tool_ids(&r, a_id).len() == 200).await);
    past_the_part_ttl(&a, started).await;
    assert_eq!(c.capability_entry_count(a_id), 0, "C heard nothing yet");

    c.set_capability_part_loss_for_test(0);
    assert!(
        wait_for(Duration::from_secs(15), || complete(&c, a_id)
            && tool_ids(&c, a_id).len() == 200)
        .await,
        "C never repaired A's era from R: {:?} / R {:?}",
        c.capability_part_stats(),
        r.capability_part_stats()
    );
    let (r_stats, c_stats) = (r.capability_part_stats(), c.capability_part_stats());
    assert!(c_stats.wants_sent >= 1, "{c_stats:?}");
    assert!(r_stats.wants_received >= 1, "{r_stats:?}");
}
