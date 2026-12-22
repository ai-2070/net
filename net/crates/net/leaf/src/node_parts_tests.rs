//! Capability parts through the whole `LeafNode` path (slice 7 of
//! `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`): two leaves over a
//! real Noise session, every packet built, sealed, opened and dispatched
//! exactly as in production.

use super::*;
use crate::cap_parts::{
    canonical_json, LEAF_MAX_ENTRY_BYTES, PART_VERIFY_BUDGET_PER_SEC, REPAIR_QUIET_MS,
};
use crate::identity::EntityKeypair;
use crate::leader::FollowerRegistry;
use net_wire::cap_part::{
    encode_refresh_part, set_part_hop_count, EmitEntry, EntryKind, PartHeader,
};
use net_wire::parsed_packet::ParsedPacket;
use serde_json::{Map, Value};
use std::time::Duration;

const PSK: [u8; 32] = [0x4B; 32];

fn identity(seed: u8) -> LeafIdentity {
    LeafIdentity::from_secrets(EntityKeypair::from_secret([seed; 32]), [seed ^ 0xFF; 32])
}

/// Two leaves with an application-capable session (the `tests`
/// module's `pair`, which needs a whole-set announcement for the
/// establishment proof).
fn pair() -> (LeafNode, LeafNode) {
    let mut a = LeafNode::new(identity(0x71), 1);
    let mut b = LeafNode::new(identity(0x72), 2);
    let (aid, bid) = (a.node_id(), b.node_id());
    let from_a = a.build_announcement(&["pair".to_string()]).expect("a");
    let from_b = b.build_announcement(&["pair".to_string()]).expect("b");
    assert!(b.ingest_announcement(&from_a));
    assert!(a.ingest_announcement(&from_b));
    let msg1 = a
        .begin_handshake(bid, &PSK, b.identity().noise().public_key(), 10)
        .expect("msg1");
    let msg2 = b.accept_handshake(aid, &PSK, &msg1, 10).expect("msg2");
    a.complete_handshake(bid, &msg2).expect("install");
    pump(&mut a, &mut b);
    assert_eq!(b.take_verified_admissions(), vec![aid]);
    a.drain_events();
    b.drain_events();
    (a, b)
}

/// Move everything `from` has queued into `to`; returns the
/// subprotocol id of each packet moved.
fn pump(from: &mut LeafNode, to: &mut LeafNode) -> Vec<u16> {
    pump_at(from, to, clock::now())
}

fn pump_at(from: &mut LeafNode, to: &mut LeafNode, at: Instant) -> Vec<u16> {
    let id = from.node_id();
    let mut ids = Vec::new();
    for packet in from.take_outbound() {
        ids.push(subprotocol(&packet.packet));
        to.on_datagram(id, packet.packet, at);
    }
    ids
}

fn subprotocol(packet: &Bytes) -> u16 {
    ParsedPacket::parse(packet.clone(), crate::session::rtc_addr(0, 1))
        .expect("parses")
        .header
        .subprotocol_id
}

fn count(ids: &[u16], subprotocol: u16) -> usize {
    ids.iter().filter(|id| **id == subprotocol).count()
}

fn entry_events(node: &mut LeafNode) -> Vec<(String, String, EntryChangeKind)> {
    node.drain_events()
        .into_iter()
        .filter_map(|e| match e {
            LeafEvent::CapabilityEntry {
                kind, id, change, ..
            } => Some((kind, id, change)),
            _ => None,
        })
        .collect()
}

/// A leaf announces as signed parts — parts first, then the whole-set
/// copy that fits one packet — and the peer leaf materializes its
/// entries: discovery, its Noise key, `complete`, one event per entry.
/// Its `0x0C00` copy is then not applied (decision 11).
#[test]
fn a_leaf_announces_as_parts_and_its_peer_materializes_the_entries() {
    let (mut a, mut b) = pair();
    let (aid, bid) = (a.node_id(), b.node_id());
    let report = a
        .announce_capabilities(bid, &["chat".to_string(), "region:eu".to_string()])
        .expect("announce");
    assert!(matches!(report.emitted, Emitted::Era { parts: 1, .. }));
    assert!(report.legacy_sent, "a small set also goes out whole");
    let ids = pump(&mut a, &mut b);
    assert_eq!(
        ids,
        [SUBPROTOCOL_CAPABILITY_PART, SUBPROTOCOL_CAPABILITY_ANN],
        "parts first, then the whole-set copy"
    );

    assert!(b.capability_parts().speaks_parts(aid));
    let held = b.announcement_for(aid).expect("discoverable");
    assert!(held.complete);
    assert_eq!(
        held.capabilities,
        [
            "chat",
            "leaf",
            "net.stream.fragment_reassembly@1",
            "region:eu",
            "transport:rtc"
        ]
    );
    assert_eq!(
        held.noise_pubkey.as_ref(),
        Some(a.identity().noise().public_key())
    );
    assert_eq!(held.version, a.own_parts_era().expect("era").0, "the era");

    let events = b.drain_events();
    let entries: Vec<String> = events
        .iter()
        .filter_map(|e| match e {
            LeafEvent::CapabilityEntry { kind, id, .. } => Some(format!("{kind}/{id}")),
            _ => None,
        })
        .collect();
    assert_eq!(entries, ["node/", "tags/region", "tags/user"]);
    assert!(events.iter().any(|e| matches!(
        e,
        LeafEvent::CapabilityCompleteness { complete: true, node_id, .. } if *node_id == aid
    )));
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, LeafEvent::Announcement(_))),
        "the whole-set copy of an origin that speaks parts is not applied"
    );
    assert_eq!(b.query("region:eu").matches("\"complete\":true").count(), 1);
}

/// **The plan's witness: a follower join is one diff.** A leader tab
/// announces the union of its followers' capabilities; a follower
/// attaching with one more changes one entry, which goes out as ONE
/// part (revision 1), not a re-flood of the union.
///
/// Inverse: make every change a new era (`COMPACT_AFTER_REVISIONS` = 0
/// in the wire emitter) — the join re-sends the whole union.
#[test]
fn a_follower_join_is_one_diff() {
    let (mut a, mut b) = pair();
    let bid = b.node_id();
    let mut registry = FollowerRegistry::new();
    for follower in 0..12u64 {
        registry.attach(
            follower,
            Vec::<String>::new(),
            vec![format!("tab-{follower:02}.capability")],
        );
    }
    let first = a
        .announce_capabilities(bid, &registry.capability_union())
        .expect("union");
    assert!(matches!(first.emitted, Emitted::Era { .. }));
    pump(&mut a, &mut b);
    b.drain_events();

    registry.attach(99, Vec::<String>::new(), vec!["chat".to_string()]);
    let join = a
        .announce_capabilities(bid, &registry.capability_union())
        .expect("join");
    assert_eq!(
        join.emitted,
        Emitted::Revision {
            revision: 1,
            parts: 1
        },
        "one diff of one part"
    );
    assert_eq!(join.parts_sent, 1);
    let ids = pump(&mut a, &mut b);
    assert_eq!(count(&ids, SUBPROTOCOL_CAPABILITY_PART), 1);
    assert_eq!(
        entry_events(&mut b),
        [(
            "tags".to_string(),
            "user".to_string(),
            EntryChangeKind::Added
        )],
        "watchers see exactly the one entry that changed"
    );
    assert_eq!(b.query("chat").matches("\"node_id\"").count(), 1);

    // And a leave is one diff too: the entry is tombstoned.
    registry.detach(99);
    let leave = a
        .announce_capabilities(bid, &registry.capability_union())
        .expect("leave");
    assert!(matches!(
        leave.emitted,
        Emitted::Revision { revision: 2, .. }
    ));
    pump(&mut a, &mut b);
    assert_eq!(
        entry_events(&mut b),
        [(
            "tags".to_string(),
            "user".to_string(),
            EntryChangeKind::Removed
        )]
    );
    assert_eq!(b.query("chat"), "[]");
}

/// A union over one packet — refused outright before slice 7 (slice 0,
/// gap 1) — now goes out as parts alone: no `0x0C00` copy, and the
/// peer sees every follower's capability.
///
/// Inverse: send the whole-set copy whatever its size — the send
/// refuses the over-packet document and `announce_capabilities` fails.
#[test]
fn a_union_over_one_packet_goes_out_as_parts_alone() {
    let (mut a, mut b) = pair();
    let (aid, bid) = (a.node_id(), b.node_id());
    let mut registry = FollowerRegistry::new();
    for follower in 0..40u64 {
        let capabilities: Vec<String> = (0..4)
            .map(|i| {
                // Eight namespaces, so the entry count stays within an
                // `embedded` leaf's per-origin cap as well.
                format!(
                    "group-{}.follower-{follower:02}-capability-{i}.{}",
                    follower % 8,
                    "x".repeat(40)
                )
            })
            .collect();
        registry.attach(follower, Vec::<String>::new(), capabilities);
    }
    let union = registry.capability_union();
    assert!(
        union.iter().map(String::len).sum::<usize>() > announce::MAX_ANNOUNCEMENT_WIRE_BYTES,
        "the premise: a union no single packet can carry"
    );
    let report = a.announce_capabilities(bid, &union).expect("announced");
    assert!(!report.legacy_sent, "the whole-set copy does not fit");
    assert!(report.parts_sent > 1, "{report:?}");
    let ids = pump(&mut a, &mut b);
    assert_eq!(count(&ids, SUBPROTOCOL_CAPABILITY_ANN), 0, "{ids:?}");
    assert_eq!(count(&ids, SUBPROTOCOL_CAPABILITY_PART), report.parts_sent);
    let held = b.announcement_for(aid).expect("discoverable");
    assert!(held.complete);
    for tag in &union {
        assert!(held.capabilities.contains(tag), "{tag} reached the peer");
    }
}

/// Rule 6 end to end: a part lost on the way is asked for by `Want`
/// after the quiet period, the announcing leaf answers from its own
/// emitter with exactly that part, and the peer is complete.
///
/// Inverse: answer no `Want` in `handle_capability_repair` — the peer
/// stays incomplete.
#[test]
fn a_lost_part_costs_one_want_and_the_leaf_answers_it() {
    let (mut a, mut b) = pair();
    let (aid, bid) = (a.node_id(), b.node_id());
    let capabilities: Vec<String> = (0..60)
        .map(|i| format!("ns{i:02}.capability.{}", "y".repeat(30)))
        .collect();
    let report = a
        .announce_capabilities(bid, &capabilities)
        .expect("announce");
    assert!(report.parts_sent >= 3, "{report:?}");
    let start = clock::now();
    let out = a.take_outbound();
    for (i, packet) in out.into_iter().enumerate() {
        if i == 1 {
            continue; // lost
        }
        b.on_datagram(aid, packet.packet, start);
    }
    assert!(!b.capability_parts().is_complete(aid));
    pump(&mut b, &mut a); // the stream acks of the whole-set copy

    b.tick(start + Duration::from_millis(REPAIR_QUIET_MS - 100));
    assert_eq!(
        count(&pump(&mut b, &mut a), SUBPROTOCOL_CAPABILITY_REPAIR),
        0,
        "quiet first"
    );
    b.tick(start + Duration::from_millis(REPAIR_QUIET_MS + 10));
    let wants = pump(&mut b, &mut a);
    assert_eq!(count(&wants, SUBPROTOCOL_CAPABILITY_REPAIR), 1, "one Want");
    let answer = pump(&mut a, &mut b);
    assert_eq!(
        count(&answer, SUBPROTOCOL_CAPABILITY_PART),
        1,
        "exactly the lost part"
    );
    assert!(b.capability_parts().is_complete(aid));
    assert_eq!(b.capability_parts().counters().wants_sent, 1);
}

/// An origin's signed parts, built with the wire emitter and a key of
/// its own — what a native anchor sends — as a relay forwards them.
fn anchor_parts(kp: &EntityKeypair, entries: &[EmitEntry]) -> Vec<Vec<u8>> {
    let mut emitter = net_wire::cap_part::PartEmitter::new();
    let now_ms = clock::now_unix_nanos() / 1_000_000;
    let sign = |m: &[u8]| kp.sign(m);
    emitter
        .sync(
            *kp.entity_id(),
            crate::identity::node_id_for_entity(kp.entity_id()),
            1,
            entries,
            b"",
            (now_ms / 1000) as u32 + 300,
            300,
            now_ms,
            &sign,
        )
        .expect("sync");
    emitter
        .take_broadcast()
        .into_iter()
        .map(|bytes| {
            let mut bytes = bytes.to_vec();
            assert!(set_part_hop_count(&mut bytes, 1));
            bytes
        })
        .collect()
}

fn node_body(tags: &[&str], noise: [u8; 32], rtc_addr: &str) -> EmitEntry {
    let mut body = Map::new();
    body.insert(
        "tags".into(),
        Value::Array(tags.iter().map(|t| Value::from(*t)).collect()),
    );
    body.insert(
        "noise_pubkey".into(),
        Value::Array(noise.iter().map(|b| Value::from(*b)).collect()),
    );
    body.insert("rtc_addr".into(), Value::from(rtc_addr));
    EmitEntry {
        kind: EntryKind::NODE,
        id: String::new(),
        body: canonical_json(&Value::Object(body)).into_bytes(),
    }
}

fn tool(id: &str, schema_len: usize) -> EmitEntry {
    let mut body = Map::new();
    body.insert("ai_tool".into(), Value::from(true));
    body.insert("estimated_time_ms".into(), Value::from(0));
    body.insert("input_schema".into(), Value::from("s".repeat(schema_len)));
    body.insert("name".into(), Value::from(id));
    body.insert("requires".into(), Value::Array(Vec::new()));
    body.insert("stateless".into(), Value::from(true));
    body.insert("tool_id".into(), Value::from(id));
    body.insert("version".into(), Value::from("1.0.0"));
    EmitEntry {
        kind: EntryKind::TOOL,
        id: id.to_owned(),
        body: canonical_json(&Value::Object(body)).into_bytes(),
    }
}

/// Deliver `parts` from session peer `relay` to `node`, as `relay`'s own
/// subprotocol frames (the leaf's receive path for forwarded parts).
fn relay_parts(relay: &mut LeafNode, node: &mut LeafNode, parts: &[Vec<u8>]) {
    let to = node.node_id();
    for part in parts {
        // The relay's `0x0C05` stream is credit-gated: let the
        // receiver's grants flow back whenever the window fills.
        while let Err(e) = relay.send_capability_part(to, part) {
            assert!(matches!(e, LeafError::Backpressure { .. }), "{e:?}");
            pump(relay, node);
            node.tick(clock::now());
            pump(node, relay);
        }
    }
    pump(relay, node);
}

/// **The plan's witness: a browser `query` sees a large-set anchor's
/// tools.** An anchor announcing 300 tools as parts (far over one
/// packet, so invisible to a leaf before slice 7) reaches the leaf
/// through a relay; `query` answers for any one of them, lists them
/// all, and carries `complete`. Browser profile only: an `embedded`
/// leaf holds at most 32 entries per origin by design.
#[cfg(not(feature = "embedded"))]
#[test]
fn a_browser_query_sees_a_large_set_anchors_tools() {
    let (mut relay, mut leaf) = pair();
    let anchor = EntityKeypair::from_secret([0xA7; 32]);
    let anchor_id = crate::identity::node_id_for_entity(anchor.entity_id());
    let mut entries = vec![node_body(&["rtc-anchor"], [0x31; 32], "198.51.100.7:4433")];
    entries.extend((0..300).map(|i| tool(&format!("tool_{i:04}"), 40)));
    let parts = anchor_parts(&anchor, &entries);
    assert!(parts.len() > 20, "{} parts", parts.len());
    relay_parts(&mut relay, &mut leaf, &parts);

    let json = leaf.query("ai-tool:tool_0123");
    let found: Value = serde_json::from_str(&json).expect("JSON");
    let found = found.as_array().expect("array");
    assert_eq!(found.len(), 1, "{json}");
    assert_eq!(found[0]["node_id"], Value::from(anchor_id.to_string()));
    assert_eq!(found[0]["complete"], Value::from(true));
    assert_eq!(found[0]["tools"].as_array().expect("tools").len(), 300);
    assert_eq!(found[0]["rtc_addr"], Value::from("198.51.100.7:4433"));
    assert_eq!(leaf.query("rtc-anchor").matches("\"node_id\"").count(), 1);
}

/// **The plan's ESP32 witness, through the node**, under whichever
/// profile this build selects: an anchor `tool` entry larger than
/// [`LEAF_MAX_ENTRY_BYTES`] is skipped silently — no event, nothing held
/// — and the anchor's `node` entry still lands and yields its Noise key.
/// (Under `embedded` that is a 16 KiB tool; the browser profile's bound
/// is 256 KiB.)
#[test]
fn a_tool_entry_over_the_local_maximum_is_skipped_and_the_node_entry_lands() {
    let (mut relay, mut leaf) = pair();
    let anchor = EntityKeypair::from_secret([0xA8; 32]);
    let anchor_id = crate::identity::node_id_for_entity(anchor.entity_id());
    let noise = [0x42; 32];
    let parts = anchor_parts(
        &anchor,
        &[
            node_body(&["rtc-anchor"], noise, "198.51.100.7:4433"),
            tool("too_big", LEAF_MAX_ENTRY_BYTES + 1),
            tool("fits", 16),
        ],
    );
    relay_parts(&mut relay, &mut leaf, &parts);
    let ids: Vec<String> = entry_events(&mut leaf)
        .into_iter()
        .map(|(_, id, _)| id)
        .collect();
    assert_eq!(ids, ["", "fits"], "no event for the skipped entry");
    let held = leaf
        .announcement_for(anchor_id)
        .expect("the node entry landed");
    assert_eq!(held.noise_pubkey, Some(noise));
    assert_eq!(held.tools, ["fits"]);
    // A silent skip is legal (rule 7), and every part arrived, but the
    // entry is not held here: a miss on it is no evidence, so the anchor
    // is not complete (decision 2; review of #1615).
    assert!(!held.complete, "an entry skipped here is not known absent");
    assert!(leaf
        .capability_parts()
        .receiver()
        .missing(net_wire::cap_part::StreamId {
            origin: anchor_id,
            scope: 0
        })
        .is_empty());
    assert!(
        leaf.capability_parts()
            .receiver()
            .counters()
            .slices_skipped_oversize
            > 0
    );
}

/// A tampered part, a part signed by another key, and another origin's
/// part presented as direct (hop 0) over a peer's session are refused,
/// counted, and change nothing.
#[test]
fn a_forged_or_misbound_part_is_refused() {
    let (mut relay, mut leaf) = pair();
    let anchor = EntityKeypair::from_secret([0xA9; 32]);
    let anchor_id = crate::identity::node_id_for_entity(anchor.entity_id());
    let parts = anchor_parts(&anchor, &[node_body(&["rtc-anchor"], [1; 32], "1.2.3.4:5")]);

    let mut tampered = parts[0].clone();
    let at = tampered.len() - 70;
    tampered[at] ^= 1;
    let mut direct = parts[0].clone();
    assert!(set_part_hop_count(&mut direct, 0));
    relay_parts(&mut relay, &mut leaf, &[tampered, direct]);
    assert_eq!(leaf.counters().drops(DropReason::CapabilityPartRefused), 2);
    assert!(leaf.announcement_for(anchor_id).is_none());
    assert!(!leaf.capability_parts().speaks_parts(anchor_id));

    relay_parts(&mut relay, &mut leaf, &parts);
    assert!(
        leaf.announcement_for(anchor_id).is_some(),
        "the genuine part lands"
    );
}

/// Decision 12 on the leaf: past the per-peer verification budget a
/// part is dropped BEFORE its signature is checked, counted, with no
/// event per drop.
///
/// Inverse: take no token — every flooded part costs a verification.
#[test]
fn the_verification_budget_drops_before_verifying() {
    let (mut relay, mut leaf) = pair();
    let now_s = clock::now_unix_secs() as u32;
    let flood = PART_VERIFY_BUDGET_PER_SEC as usize + 40;
    let parts: Vec<Vec<u8>> = (0..flood)
        .map(|i| {
            encode_refresh_part(&PartHeader {
                hop_count: 1,
                entity_id: [0xAB; 32],
                scope: 0,
                era: clock::now_unix_nanos() / 1_000_000,
                revision: 0,
                part_number: 0,
                part_count: 1,
                expiry: now_s + 300 + i as u32,
            })
            .expect("encode")
            .with_signature([0x5A; 64])
        })
        .collect();
    // One instant for the whole flood: the bucket's clock is the one
    // the node is handed, so nothing refills mid-test.
    let at = clock::now();
    let to = leaf.node_id();
    for part in &parts {
        while let Err(e) = relay.send_capability_part(to, part) {
            assert!(matches!(e, LeafError::Backpressure { .. }), "{e:?}");
            pump_at(&mut relay, &mut leaf, at);
            leaf.tick(at);
            pump_at(&mut leaf, &mut relay, at);
        }
    }
    pump_at(&mut relay, &mut leaf, at);
    let refused = leaf.counters().drops(DropReason::CapabilityPartRefused);
    let over = leaf.counters().drops(DropReason::CapabilityPartOverBudget);
    assert_eq!(
        refused, PART_VERIFY_BUDGET_PER_SEC,
        "exactly one second's verifications were spent"
    );
    assert_eq!(over, 40, "the excess was dropped unverified");
    let dropped_events = leaf
        .drain_events()
        .into_iter()
        .filter(|e| {
            matches!(
                e,
                LeafEvent::Dropped {
                    reason: DropReason::CapabilityPartOverBudget
                }
            )
        })
        .count();
    assert_eq!(dropped_events, 0, "a flood is not an event flood");
}

/// The JSON of the two new events, and the announcement event's nested
/// shape with `complete`, `tools` and `metadata` — what the browser
/// decoder reads.
#[test]
fn the_parts_events_serialize_with_exact_ids() {
    let entry = LeafEvent::CapabilityEntry {
        node_id: u64::MAX,
        kind: "tool".into(),
        id: "a\"b".into(),
        change: EntryChangeKind::Changed,
    };
    assert_eq!(
        entry.to_json(),
        "{\"type\":\"capability_entry\",\"node_id\":\"18446744073709551615\",\
         \"kind\":\"tool\",\"id\":\"a\\\"b\",\"change\":\"changed\"}"
    );
    let complete = LeafEvent::CapabilityCompleteness {
        node_id: 7,
        complete: false,
        era: u64::MAX,
        revision: 3,
    };
    assert_eq!(
        complete.to_json(),
        "{\"type\":\"capability_complete\",\"node_id\":\"7\",\"complete\":false,\
         \"era\":\"18446744073709551615\",\"revision\":3}"
    );
    let signed = announce::build_announcement(
        &identity(0x73),
        &["x".into()],
        1,
        clock::now_unix_nanos(),
        300,
    )
    .expect("build");
    let json =
        LeafEvent::Announcement(announce::verify_announcement(&signed).expect("verify")).to_json();
    assert!(
        json.starts_with("{\"type\":\"announcement\",\"announcement\":{\"node_id\":\""),
        "{json}"
    );
    assert!(
        json.contains("\"complete\":true,\"tools\":[],\"metadata\":{}"),
        "{json}"
    );
}

/// §3's dedup on the leaf: a part already held is dropped BEFORE its
/// signature is checked — the held copy verified — so repeats cost no
/// verification and no budget.
///
/// Inverse: never call `is_duplicate` — every repeat spends a token and
/// the excess is dropped as over budget.
#[test]
fn a_held_part_is_dropped_before_verifying() {
    let (mut relay, mut leaf) = pair();
    let anchor = EntityKeypair::from_secret([0xAC; 32]);
    let parts = anchor_parts(&anchor, &[node_body(&["rtc-anchor"], [2; 32], "1.2.3.4:5")]);
    let at = clock::now();
    let to = leaf.node_id();
    let repeats = PART_VERIFY_BUDGET_PER_SEC as usize + 10;
    for _ in 0..repeats {
        while let Err(e) = relay.send_capability_part(to, &parts[0]) {
            assert!(matches!(e, LeafError::Backpressure { .. }), "{e:?}");
            pump_at(&mut relay, &mut leaf, at);
            leaf.tick(at);
            pump_at(&mut leaf, &mut relay, at);
        }
    }
    pump_at(&mut relay, &mut leaf, at);
    assert_eq!(
        leaf.counters().drops(DropReason::CapabilityPartOverBudget),
        0
    );
    assert_eq!(
        leaf.capability_parts().receiver().counters().parts_accepted,
        1,
        "one part taken in; every repeat dropped before the receiver"
    );
}

/// An own announcement larger than the peer stream's send window (64
/// KiB of credit on `0x0C05`) is not cut short: what does not fit waits
/// in order and goes out from `tick` as the peer's grants return, and
/// the peer ends complete.
///
/// Inverse: drop a part that meets backpressure instead of holding it —
/// the peer stays incomplete.
#[test]
fn an_announce_over_the_send_window_drains_as_credit_returns() {
    let (mut a, mut b) = pair();
    let (aid, bid) = (a.node_id(), b.node_id());
    let capabilities: Vec<String> = (0..1_200)
        .map(|i| format!("ns{:02}.capability-{i:04}.{}", i % 12, "z".repeat(40)))
        .collect();
    let report = a
        .announce_capabilities(bid, &capabilities)
        .expect("announce");
    assert!(
        report.parts_pending > 0,
        "the premise: over one window: {report:?}"
    );
    let total = report.parts_sent + report.parts_pending;
    // One instant for the whole drain. Credit returns with the peer's
    // grants, not with time, so nothing here needs the clock to move; and
    // a moving clock lets the peer's repair fire (500 ms quiet) on a slow
    // run and ask for parts still queued behind the window, whose answers
    // this count would then include (CI saw 113 for 85). A test SLEEP of
    // 700 ms per round reproduced exactly that.
    let at = clock::now();
    let mut delivered = 0;
    for _ in 0..64 {
        delivered += count(&pump_at(&mut a, &mut b, at), SUBPROTOCOL_CAPABILITY_PART);
        b.tick(at);
        pump_at(&mut b, &mut a, at);
        a.tick(at);
        if delivered == total {
            break;
        }
    }
    assert_eq!(delivered, total, "every part went out, in order");
    assert!(b.capability_parts().is_complete(aid));
}

/// Establish an application-capable session between `a` and `b` (what
/// `pair` does, for leaves already built).
fn link(a: &mut LeafNode, b: &mut LeafNode) {
    let (aid, bid) = (a.node_id(), b.node_id());
    let from_a = a.build_announcement(&["pair".to_string()]).expect("a");
    let from_b = b.build_announcement(&["pair".to_string()]).expect("b");
    b.ingest_announcement(&from_a);
    a.ingest_announcement(&from_b);
    let msg1 = a
        .begin_handshake(bid, &PSK, b.identity().noise().public_key(), 10)
        .expect("msg1");
    let msg2 = b.accept_handshake(aid, &PSK, &msg1, 10).expect("msg2");
    a.complete_handshake(bid, &msg2).expect("install");
    pump(a, b);
    assert_eq!(b.take_verified_admissions(), vec![aid]);
    a.drain_events();
    b.drain_events();
}

/// A union no single packet carries: parts are its only form.
fn union_over_one_packet() -> Vec<String> {
    let union: Vec<String> = (0..40)
        .map(|i| format!("group-{}.capability-{i:02}.{}", i % 8, "x".repeat(200)))
        .collect();
    assert!(
        union.iter().map(String::len).sum::<usize>() > announce::MAX_ANNOUNCEMENT_WIRE_BYTES,
        "the premise: no whole-set copy goes out"
    );
    union
}

/// Review of #1615: a leaf announcing to a SECOND peer — another anchor,
/// or the same one over a new session after a reconnect — with the same
/// set sends it the whole era. The emitter's shared broadcast cursor gave
/// it nothing (the set unchanged, and no whole-set copy for a set over
/// one packet), so the new peer had no era to repair from until the next
/// keep-alive.
///
/// The expiry is wall-clock SECONDS, so a re-announcement of the same set
/// emits one refresh part whenever the second has moved since the last
/// (the keep-alive of §5, by design). Which call that lands on depends on
/// how fast the test runs: a fast host crosses no boundary, a slow debug
/// CI run can cross one between any two calls. Each call's `emitted` says
/// which happened, and the counts below expect exactly that refresh and
/// nothing else — never a resent era, never a revision.
///
/// Inverse: send `take_broadcast()` instead of the peer's `catch_up` —
/// the second peer gets no era part.
#[test]
fn every_peer_and_every_new_session_gets_the_whole_era() {
    /// Parts a re-announcement of an unchanged set adds: its refresh, if
    /// the wall-clock second moved. Anything else is a bug.
    fn keep_alive(emitted: &Emitted) -> usize {
        match emitted {
            Emitted::Nothing => 0,
            Emitted::Refresh => 1,
            other => panic!("an unchanged set emitted {other:?}"),
        }
    }

    let mut a = LeafNode::new(identity(0x81), 1);
    let mut b = LeafNode::new(identity(0x82), 2);
    let mut c = LeafNode::new(identity(0x83), 3);
    link(&mut a, &mut b);
    link(&mut a, &mut c);
    let (aid, bid, cid) = (a.node_id(), b.node_id(), c.node_id());
    let union = union_over_one_packet();

    let first = a.announce_capabilities(bid, &union).expect("to b");
    assert!(matches!(first.emitted, Emitted::Era { .. }), "{first:?}");
    assert!(!first.legacy_sent);
    let era_parts = first.parts_sent;
    assert!(era_parts > 1, "{first:?}");
    let ids = pump(&mut a, &mut b);
    assert_eq!(count(&ids, SUBPROTOCOL_CAPABILITY_PART), era_parts);
    assert!(b.announcement_for(aid).expect("b discovers a").complete);

    // A second anchor, the same set: the whole era (plus the current
    // refresh, if one was made).
    let second = a.announce_capabilities(cid, &union).expect("to c");
    let mut refreshed = keep_alive(&second.emitted) > 0;
    let ids = pump(&mut a, &mut c);
    assert_eq!(
        count(&ids, SUBPROTOCOL_CAPABILITY_PART),
        era_parts + usize::from(refreshed),
        "the second peer gets the whole era ({second:?})"
    );
    assert!(c.announcement_for(aid).expect("c discovers a").complete);

    // Announcing again to a peer that has it all sends nothing new: at
    // most the refresh it has not seen yet, never the era again.
    let again = a.announce_capabilities(bid, &union).expect("to b again");
    refreshed |= keep_alive(&again.emitted) > 0;
    assert_eq!(
        count(&pump(&mut a, &mut b), SUBPROTOCOL_CAPABILITY_PART),
        usize::from(refreshed),
        "{second:?} then {again:?}"
    );

    // C's session drops and comes back: the new session gets the era.
    a.drop_session(cid, "test: reconnect");
    c.drop_session(aid, "test: reconnect");
    link(&mut a, &mut c);
    let reconnected = a.announce_capabilities(cid, &union).expect("to c again");
    refreshed |= keep_alive(&reconnected.emitted) > 0;
    assert_eq!(
        count(&pump(&mut a, &mut c), SUBPROTOCOL_CAPABILITY_PART),
        era_parts + usize::from(refreshed),
        "a new session starts from nothing"
    );
}

/// Slice 11: a bare part of the org scope is ignored BEFORE verification —
/// no budget token, no signature check, no refusal, no event, nothing
/// stored. Its signature here is garbage: had it been checked, the part
/// would have been refused (`CapabilityPartRefused`) instead.
#[test]
fn a_bare_org_scope_part_is_ignored_before_verifying() {
    let (mut relay, mut leaf) = pair();
    let now_s = clock::now_unix_secs() as u32;
    let part = encode_refresh_part(&PartHeader {
        hop_count: 1,
        entity_id: [0xCD; 32],
        scope: net_wire::cap_part::SCOPE_ORG_OWNER,
        era: clock::now_unix_nanos() / 1_000_000,
        revision: 0,
        part_number: 0,
        part_count: 1,
        expiry: now_s + 300,
    })
    .expect("encode")
    .with_signature([0x5A; 64]);
    relay
        .send_capability_part(leaf.node_id(), &part)
        .expect("send");
    pump(&mut relay, &mut leaf);
    assert_eq!(leaf.capability_parts().counters().scopes_ignored, 1);
    assert_eq!(
        leaf.counters().drops(DropReason::CapabilityPartRefused),
        0,
        "never verified, so never refused"
    );
    assert_eq!(
        leaf.counters().drops(DropReason::CapabilityPartOverBudget),
        0
    );
    assert!(
        leaf.drain_events()
            .iter()
            .all(|e| !matches!(e, LeafEvent::Dropped { .. })),
        "no event"
    );
}

/// Wall-clock `secs_ago` seconds before now, in unix nanoseconds.
fn ns_ago(secs_ago: u64) -> u64 {
    clock::now_unix_nanos() - secs_ago * 1_000_000_000
}

/// Review after v0.48: a peer a leaf first announces to more than one
/// part TTL into its era gets the era unexpired. The era's parts were
/// signed with an expiry one TTL (300 s) after it started, and
/// `catch_up` handed them out as signed: the new peer refused every one
/// as expired, the refreshes notwithstanding. The shared emitter now
/// renews them before it hands them out.
///
/// Inverse: the wire emitter's `renew_held` does nothing — the peer
/// takes only the refresh and stays incomplete.
#[test]
fn a_peer_announced_to_past_the_part_ttl_gets_the_era_unexpired() {
    let mut a = LeafNode::new(identity(0x91), 1);
    let mut b = LeafNode::new(identity(0x92), 2);
    let mut c = LeafNode::new(identity(0x93), 3);
    link(&mut a, &mut b);
    link(&mut a, &mut c);
    let (aid, bid, cid) = (a.node_id(), b.node_id(), c.node_id());
    let union = union_over_one_packet();

    // The era started 400 s ago; keep-alives 250 s and 100 s ago.
    let era = a
        .announce_capabilities_at(bid, &union, ns_ago(400))
        .expect("era");
    assert!(matches!(era.emitted, Emitted::Era { .. }), "{era:?}");
    for secs_ago in [250, 100] {
        let keep_alive = a
            .announce_capabilities_at(bid, &union, ns_ago(secs_ago))
            .expect("keep-alive");
        assert_eq!(keep_alive.emitted, Emitted::Refresh);
    }
    a.take_outbound();

    // C, announced to only now, gets the whole era — unexpired.
    let report = a.announce_capabilities(cid, &union).expect("to c");
    assert_eq!(
        report.parts_sent,
        era.parts_sent + 1,
        "the era and its refresh"
    );
    pump(&mut a, &mut c);
    assert!(
        c.capability_parts().is_complete(aid),
        "{:?}",
        c.capability_parts().receiver().counters()
    );
    assert_eq!(c.capability_parts().receiver().counters().parts_expired, 0);
    assert_eq!(
        a.own_parts_counters().parts_renewed,
        era.parts_sent as u64,
        "each part once, for C"
    );
}

/// Review after v0.48, the leaf's `Want` answer: a peer that lost a
/// leaf's era and hears its next keep-alive more than one part TTL into
/// the era asks for the era, and the leaf answers from its emitter with
/// renewed, unexpired parts.
///
/// Inverse: no renewal in the wire emitter — every answered part is
/// refused as expired.
#[test]
fn a_want_past_the_part_ttl_is_answered_with_unexpired_parts() {
    let (mut a, mut b) = pair();
    let (aid, bid) = (a.node_id(), b.node_id());
    let union = union_over_one_packet();
    let era = a
        .announce_capabilities_at(bid, &union, ns_ago(400))
        .expect("era");
    assert!(era.parts_sent > 1, "{era:?}");
    a.take_outbound(); // lost: B never hears the era

    let keep_alive = a
        .announce_capabilities_at(bid, &union, ns_ago(100))
        .expect("keep-alive");
    assert_eq!(keep_alive.emitted, Emitted::Refresh);
    let start = clock::now();
    pump_at(&mut a, &mut b, start);
    assert!(
        !b.capability_parts().is_complete(aid),
        "B heard the refresh only"
    );
    pump(&mut b, &mut a);

    b.tick(start + Duration::from_millis(REPAIR_QUIET_MS + 10));
    let wants = pump(&mut b, &mut a);
    assert!(
        count(&wants, SUBPROTOCOL_CAPABILITY_REPAIR) >= 1,
        "B asks A"
    );
    let answer = pump(&mut a, &mut b);
    assert_eq!(count(&answer, SUBPROTOCOL_CAPABILITY_PART), era.parts_sent);
    assert!(
        b.capability_parts().is_complete(aid),
        "{:?}",
        b.capability_parts().receiver().counters()
    );
    assert_eq!(b.capability_parts().receiver().counters().parts_expired, 0);
}
