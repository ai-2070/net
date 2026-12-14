//! Capability announcement PARTS over real UDP (slice 4 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`):
//! the `0x0C05` part handler, cut-through forwarding, the relay part cache
//! answering `0x0C06` `Want`s and replaying to late attachers, the repair
//! client, per-part verification under the per-session budget, and the
//! transition rule for whole-set `0x0C00` announcements.
//!
//! Nothing emits parts yet (slice 5 does), so each origin here is a real
//! `MeshNode` whose parts the test builds with the `net-mesh-wire` codec,
//! signs with the node's own key, and sends on its session.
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
        .with_capability_gc_interval(Duration::from_millis(250));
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
