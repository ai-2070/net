//! Unit witnesses of the leaf's capability-parts store and entry
//! builder (slice 7 of `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).

use super::*;
use crate::announce::AnnouncementStore;
use crate::identity::{unhex, EntityKeypair};
use net_wire::cap_part::{set_part_hop_count, EntryRecord, PartEmitter, RemovalReason};

/// Wall-clock "now" for the store: inside every part's lifetime.
fn now_at(mono_ms: u64) -> Now {
    Now {
        mono_ms,
        unix_ms: crate::clock::now_unix_nanos() / 1_000_000,
    }
}

/// An origin with its own key and the shared wire emitter — what a
/// native anchor (or another leaf) puts on the wire.
struct Origin {
    kp: EntityKeypair,
    emitter: PartEmitter,
    version: u64,
}

impl Origin {
    fn new(seed: u8) -> Self {
        Self {
            kp: EntityKeypair::from_secret([seed; 32]),
            emitter: PartEmitter::new(),
            version: 0,
        }
    }

    fn id(&self) -> u64 {
        node_id_for_entity(self.kp.entity_id())
    }

    /// Sync `entries` and return every part of the era so far, signed,
    /// as a relay would forward them (hop 1).
    fn emit(&mut self, entries: &[EmitEntry]) -> Vec<Vec<u8>> {
        self.emit_at(entries, crate::clock::now_unix_nanos() / 1_000_000)
    }

    /// [`Self::emit`] at wall-clock `now_ms` (the parts' expiry is
    /// `now + 300 s`).
    fn emit_at(&mut self, entries: &[EmitEntry], now_ms: u64) -> Vec<Vec<u8>> {
        self.version += 1;
        let kp = &self.kp;
        let sign = |m: &[u8]| kp.sign(m);
        self.emitter
            .sync(
                *kp.entity_id(),
                node_id_for_entity(kp.entity_id()),
                self.version,
                entries,
                b"",
                (now_ms / 1000) as u32 + 300,
                300,
                now_ms,
                &sign,
            )
            .expect("sync");
        self.emitter
            .take_broadcast()
            .into_iter()
            .map(|bytes| {
                let mut bytes = bytes.to_vec();
                assert!(set_part_hop_count(&mut bytes, 1));
                bytes
            })
            .collect()
    }
}

fn node_entry(tags: &[&str], noise: Option<[u8; 32]>, rtc_addr: Option<&str>) -> EmitEntry {
    let mut body = Map::new();
    body.insert(
        "tags".into(),
        Value::Array(tags.iter().map(|t| Value::from(*t)).collect()),
    );
    if let Some(key) = noise {
        body.insert(
            "noise_pubkey".into(),
            Value::Array(key.iter().map(|b| Value::from(*b)).collect()),
        );
    }
    if let Some(addr) = rtc_addr {
        body.insert("rtc_addr".into(), Value::from(addr));
    }
    EmitEntry {
        kind: EntryKind::NODE,
        id: String::new(),
        body: canonical_json(&Value::Object(body)).into_bytes(),
    }
}

/// A `tool` entry in the core's body shape, padded to about `len`
/// bytes with an input schema.
fn tool_entry(id: &str, ai_tool: bool, len: usize) -> EmitEntry {
    let mut body = Map::new();
    body.insert("tool_id".into(), Value::from(id));
    body.insert("name".into(), Value::from(id));
    body.insert("version".into(), Value::from("1.0.0"));
    body.insert("stateless".into(), Value::from(true));
    body.insert("requires".into(), Value::Array(Vec::new()));
    body.insert("estimated_time_ms".into(), Value::from(0));
    body.insert("input_schema".into(), Value::from("s".repeat(len)));
    if ai_tool {
        body.insert("ai_tool".into(), Value::from(true));
    }
    EmitEntry {
        kind: EntryKind::TOOL,
        id: id.to_owned(),
        body: canonical_json(&Value::Object(body)).into_bytes(),
    }
}

/// Verify and ingest every part, as `peer` delivered them.
fn ingest_all(store: &mut PartsStore, peer: u64, parts: &[Vec<u8>], at: Now) -> Vec<PartsChange> {
    let mut changes = Vec::new();
    for bytes in parts {
        let (origin, part) = verify_part(bytes).expect("every emitted part verifies");
        store.ingest(peer, origin, &part, at, true, &mut changes);
    }
    changes
}

const RELAY: u64 = 0x7E1A_0000_0000_0001;

/// The leaf places every tag where the core's `classify` does, builds
/// canonical bodies byte for byte, and puts the `node` entry first.
/// A native receiver refuses a `node` entry with a foreign tag and a
/// `tags` entry with a tag of another namespace — the WHOLE entry — so
/// a placement drift here would make a leaf vanish from native
/// discovery rather than lose one tag.
#[test]
fn the_leaf_places_every_tag_where_the_core_does() {
    let tags: Vec<String> = [
        "leaf",
        "transport:rtc",
        "net.stream.fragment_reassembly@1",
        "hardware.gpu",
        "chat",
        "nrpc:acme.search",
        "nrpc:",
        "region:eu",
        "ai-tool:orphan",
        "software.tool.0.tool_id=x",
        "stage5.browser",
        "",
    ]
    .iter()
    .map(|t| (*t).to_owned())
    .collect();
    let mut sorted = tags.clone();
    sorted.sort();
    sorted.dedup();
    let entries = entries_for_tags(&sorted, Some([7; 32]));
    let shape: Vec<(String, String, String)> = entries
        .iter()
        .map(|e| {
            (
                kind_name(e.kind),
                e.id.clone(),
                String::from_utf8(e.body.clone()).expect("utf-8"),
            )
        })
        .collect();
    let noise = format!("[{}]", vec!["7"; 32].join(","));
    assert_eq!(
        shape,
        vec![
            (
                "node".into(),
                String::new(),
                format!(
                    "{{\"noise_pubkey\":{noise},\"tags\":[\"hardware.gpu\",\"leaf\",\
                     \"net.stream.fragment_reassembly@1\",\"transport:rtc\"]}}"
                )
            ),
            ("service".into(), "acme.search".into(), "{}".into()),
            (
                "tags".into(),
                "ai-tool".into(),
                "{\"tags\":[\"ai-tool:orphan\"]}".into()
            ),
            (
                "tags".into(),
                "nrpc".into(),
                "{\"tags\":[\"nrpc:\"]}".into()
            ),
            (
                "tags".into(),
                "region".into(),
                "{\"tags\":[\"region:eu\"]}".into()
            ),
            (
                "tags".into(),
                "software".into(),
                "{\"tags\":[\"software.tool.0.tool_id=x\"]}".into()
            ),
            (
                "tags".into(),
                "stage5".into(),
                "{\"tags\":[\"stage5.browser\"]}".into()
            ),
            ("tags".into(), "user".into(), "{\"tags\":[\"chat\"]}".into()),
        ],
        "node first, then (kind, id) order; the empty tag is skipped"
    );
    // Every body this leaf builds reads back as the same entry, with
    // the same placement rule a native receiver applies.
    for entry in &entries {
        let held = Entry {
            kind: entry.kind,
            id: entry.id.clone(),
            body: bytes::Bytes::from(entry.body.clone()),
            era: 1,
            revision: 0,
            expiry: u32::MAX,
        };
        assert!(contribution(&held).is_some(), "{entry:?}");
    }
}

/// A described service's selectors reach the leaf as the tags a native
/// receiver derives, so a leaf can tell providers of one contract from
/// another; a service that declares nothing reads exactly as it always did.
///
/// Inverse: ignore the body in `contribution` — only `nrpc:<name>` comes
/// back and the described cases fail.
#[test]
fn a_described_services_selectors_reach_the_leaf() {
    let service = |id: &str, body: &str| Entry {
        kind: EntryKind::SERVICE,
        id: id.into(),
        body: bytes::Bytes::copy_from_slice(body.as_bytes()),
        era: 1,
        revision: 0,
        expiry: u32::MAX,
    };
    let tags = |entry: &Entry| match contribution(entry) {
        Some(Contribution::Tags(tags)) => Some(tags),
        Some(other) => panic!("a service contributes tags, not {other:?}"),
        None => None,
    };

    // Cases from the shared vectors the core emits: the service, its entry
    // body, and the tags a native receiver derives from them.
    for (name, body, want) in [
        ("summarize", "{}", vec!["nrpc:summarize"]),
        (
            "summarize",
            "{\"contract\":\"2\"}",
            vec!["nrpc:summarize", "nrpc-contract:summarize=2"],
        ),
        (
            "raw.bytes",
            "{\"fingerprint\":\"61189256a95201be2aa34739a5c3f66b\"}",
            vec![
                "nrpc:raw.bytes",
                "nrpc-schema:raw.bytes=61189256a95201be2aa34739a5c3f66b",
            ],
        ),
        (
            "acme/search",
            "{\"contract\":\"2026-12.rc1\",\"fingerprint\":\"e71484da6ba5ee78482f6201d22f9b92\"}",
            vec![
                "nrpc:acme/search",
                "nrpc-contract:acme/search=2026-12.rc1",
                "nrpc-schema:acme/search=e71484da6ba5ee78482f6201d22f9b92",
            ],
        ),
    ] {
        assert_eq!(
            tags(&service(name, body)).expect("the core's body decodes"),
            want,
            "{body}"
        );
    }

    // What the fields did not exist for still reads as the service alone,
    // and a field this build does not know is ignored.
    for body in ["{}", "{\"later\":1}", "{\"contract\":null}"] {
        assert_eq!(tags(&service("echo", body)).expect(body), ["nrpc:echo"]);
    }
    // What a native receiver refuses is refused here: not the format, a
    // selector of the wrong type or shape, a derived tag over the limit.
    let long_name = "s".repeat(MAX_SERVICE_ID_LEN);
    for (id, body) in [
        ("echo", "not json"),
        ("echo", "[]"),
        ("echo", "{\"contract\":2}"),
        ("echo", "{\"contract\":\"\"}"),
        ("echo", "{\"contract\":\"Two\"}"),
        ("echo", "{\"contract\":\"a=b\"}"),
        ("echo", "{\"fingerprint\":\"abc\"}"),
        (
            "echo",
            "{\"fingerprint\":\"89AE0C161751ACF0B92B5FD71733E419\"}",
        ),
        (long_name.as_str(), "{\"contract\":\"2\"}"),
    ] {
        assert_eq!(tags(&service(id, body)), None, "{body}");
    }
}

/// The slice-1 golden vector's bodies — the core's canonical shapes for
/// every kind — decode on the leaf: the `node` entry's tags and Noise
/// key, the service's `nrpc:` tag, the tool id, the `tags` entry and
/// the `meta` value all reach the origin's view, complete.
#[test]
fn the_cores_entry_bodies_reach_the_leafs_view() {
    let doc: Value =
        serde_json::from_str(crate::test_vectors::CAPABILITY_PART_PACKED).expect("vector");
    let bytes = unhex(doc["parts"][0]["hex"].as_str().expect("hex")).expect("hex");
    let era = doc["parts"][0]["header"]["era"].as_u64().expect("era");
    let (origin, part) = verify_part(&bytes).expect("the vector verifies on the leaf");
    // The vector's lifetime is in the past: hand the store its era's clock.
    let at = Now {
        mono_ms: 1,
        unix_ms: era + 1_000,
    };
    let mut store = PartsStore::new();
    let mut changes = Vec::new();
    assert_eq!(
        store.ingest(RELAY, origin, &part, at, true, &mut changes),
        Some(PartVerdict::Accepted)
    );
    assert_eq!(store.counters().entries_undecodable, 0);
    let view = store.announcement(origin).expect("the node entry landed");
    assert!(view.complete);
    assert_eq!(view.noise_pubkey, Some(core::array::from_fn(|i| i as u8)));
    assert_eq!(view.tools, ["search_docs"]);
    assert_eq!(
        view.metadata.get("region").map(String::as_str),
        Some("eu-west")
    );
    assert_eq!(
        view.capabilities,
        [
            "edge",
            "gpu-pool-a",
            "hardware.cpu_cores=16",
            "nat:full-cone",
            "nrpc:acme.search.v1.SearchService",
            "transport:ack-ranges",
            "transport:reassembly",
        ]
    );
    assert_eq!(view.node_id, origin);
    // Six entries landed, then completeness.
    assert_eq!(
        changes
            .iter()
            .filter(|c| matches!(
                c,
                PartsChange::Entry {
                    change: EntryChangeKind::Added,
                    ..
                }
            ))
            .count(),
        6
    );
    assert!(changes.contains(&PartsChange::Completeness {
        origin,
        complete: true,
        era,
        revision: 0
    }));
}

/// **The plan's ESP32 witness** (slice 7): under the `embedded`
/// profile a `tool` entry over 16 KiB is skipped silently — no event,
/// nothing buffered, nothing held — and the anchor's `node` entry still
/// lands and yields its Noise key. Pinned with the EMBEDDED profile
/// explicitly, so it runs in every build; the node-level twin runs
/// under whichever profile the build selects.
///
/// Inverse: drop the declared-size skip in the wire receiver's
/// `apply_slice` — the 20 KiB tool is buffered and lands.
#[test]
fn on_embedded_a_tool_entry_over_16_kib_is_skipped_and_the_node_entry_lands() {
    let mut anchor = Origin::new(0xA1);
    let noise = [0x5C; 32];
    let parts = anchor.emit(&[
        node_entry(&["rtc-anchor"], Some(noise), Some("198.51.100.7:4433")),
        tool_entry("big_tool", true, 20 * 1024),
        tool_entry("small_tool", true, 64),
    ]);
    assert!(parts.len() > 2, "the big tool is a multi-part entry");
    let mut store = PartsStore::with_profile(ReceiverProfile::EMBEDDED);
    let changes = ingest_all(&mut store, RELAY, &parts, now_at(1));

    let ids: Vec<&str> = changes
        .iter()
        .filter_map(|c| match c {
            PartsChange::Entry { id, .. } => Some(id.as_str()),
            PartsChange::Completeness { .. } => None,
        })
        .collect();
    assert_eq!(ids, ["", "small_tool"], "no event for the skipped entry");
    let counters = store.receiver().counters();
    assert!(counters.slices_skipped_oversize > 0, "{counters:?}");
    assert_eq!(store.receiver().partial_bytes(), 0, "nothing buffered");
    let view = store
        .announcement(anchor.id())
        .expect("the node entry landed");
    assert_eq!(view.noise_pubkey, Some(noise), "and yields its Noise key");
    assert_eq!(view.rtc_addr.as_deref(), Some("198.51.100.7:4433"));
    assert_eq!(view.tools, ["small_tool"]);
    assert!(view.capabilities.iter().any(|t| t == "rtc-anchor"));

    // The browser profile buffers the same entry whole.
    let mut browser = PartsStore::with_profile(ReceiverProfile::BROWSER);
    ingest_all(&mut browser, RELAY, &parts, now_at(1));
    assert_eq!(
        browser.announcement(anchor.id()).expect("view").tools,
        ["big_tool", "small_tool"]
    );
}

/// The build selects its profile by feature, and the plan's local
/// constants read from it (decision 9).
#[test]
fn the_local_budgets_are_the_profiles() {
    #[cfg(feature = "embedded")]
    let expect = (ReceiverProfile::EMBEDDED, 4, 16 * 1024, 3_000, 4);
    #[cfg(not(feature = "embedded"))]
    let expect = (ReceiverProfile::BROWSER, 8, 256 * 1024, 5_000, 1_024);
    assert_eq!(PART_PROFILE, expect.0);
    assert_eq!(MAX_PARTIAL_ENTRIES_PER_PEER, expect.1);
    assert_eq!(LEAF_MAX_ENTRY_BYTES, expect.2);
    assert_eq!(MULTIPART_WINDOW_MS, expect.3);
    assert_eq!(MAX_ORIGINS, expect.4);
}

/// An origin's view follows its entries: a diff's tombstone takes its
/// tag out of the union, an incomplete origin reads `complete: false`,
/// and losing the `node` entry takes the origin out of every answer.
#[test]
fn an_origins_view_follows_its_entries() {
    let mut origin = Origin::new(0xB2);
    let user = |tags: &[&str]| {
        let mut body = Map::new();
        body.insert(
            "tags".into(),
            Value::Array(tags.iter().map(|t| Value::from(*t)).collect()),
        );
        EmitEntry {
            kind: EntryKind::TAGS,
            id: "user".into(),
            body: canonical_json(&Value::Object(body)).into_bytes(),
        }
    };
    let meta = EmitEntry {
        kind: EntryKind::META,
        id: "decommissioning".into(),
        body: b"{\"value\":\"true\"}".to_vec(),
    };
    let node = node_entry(&["leaf"], None, None);
    let era = origin.emit(&[node.clone(), user(&["chat", "video"]), meta.clone()]);
    let mut store = PartsStore::new();
    ingest_all(&mut store, RELAY, &era, now_at(1));
    let view = store.announcement(origin.id()).expect("view");
    assert!(view.complete);
    assert_eq!(view.capabilities, ["chat", "leaf", "video"]);
    assert_eq!(view.metadata.len(), 1);

    // Revision 1: `video` leaves and the metadata is tombstoned.
    let diff = origin.emit(&[node.clone(), user(&["chat"])]);
    let changes = ingest_all(&mut store, RELAY, &diff, now_at(2));
    assert!(changes.contains(&PartsChange::Entry {
        origin: origin.id(),
        kind: EntryKind::META,
        id: "decommissioning".into(),
        change: EntryChangeKind::Removed,
    }));
    let view = store.announcement(origin.id()).expect("view");
    assert_eq!(view.capabilities, ["chat", "leaf"]);
    assert!(view.metadata.is_empty());

    // Revision 2 arrives without revision 3's announcement: a refresh
    // naming revision 3 makes the origin incomplete.
    let _lost = origin.emit(&[node.clone(), user(&["chat", "files"])]);
    let refresh_only = origin.emit(&[node.clone(), user(&["chat", "files", "maps"])]);
    let changes = ingest_all(&mut store, RELAY, &refresh_only, now_at(3));
    assert!(!store.is_complete(origin.id()));
    assert!(changes.iter().any(|c| matches!(
        c,
        PartsChange::Completeness {
            complete: false,
            ..
        }
    )));
    let view = store.announcement(origin.id()).expect("view");
    assert!(!view.complete, "an incomplete origin says so");
    assert!(view.capabilities.iter().any(|t| t == "maps"), "rule 4");
}

/// Decision 11 on the leaf: once an origin speaks parts, its whole-set
/// `0x0C00` announcements are not applied — the parts view answers —
/// and the last whole-set record answers only until the `node` entry
/// lands.
#[test]
fn a_whole_set_announcement_is_ignored_once_its_origin_speaks_parts() {
    let identity = crate::identity::LeafIdentity::from_secrets(
        EntityKeypair::from_secret([0xC3; 32]),
        [0x3C; 32],
    );
    let legacy = |caps: &[&str], version: u64| {
        let caps: Vec<String> = caps.iter().map(|c| (*c).to_owned()).collect();
        crate::announce::verify_announcement(
            &crate::announce::build_announcement(
                &identity,
                &caps,
                version,
                crate::clock::now_unix_nanos(),
                300,
            )
            .expect("build"),
        )
        .expect("verify")
    };
    let mut store = AnnouncementStore::new();
    assert!(store.ingest(legacy(&["old"], 1)));
    let node = identity.node_id();
    assert_eq!(store.query("old").len(), 1);

    let mut origin = Origin {
        kp: EntityKeypair::from_secret([0xC3; 32]),
        emitter: PartEmitter::new(),
        version: 0,
    };
    assert_eq!(origin.id(), node);
    let parts = origin.emit(&[
        tool_entry("t", true, 800),
        node_entry(&["leaf"], Some(*identity.noise().public_key()), None),
    ]);
    assert_eq!(parts.len(), 2, "the node entry rides the second part");
    let mut changes = Vec::new();
    let (_, first) = verify_part(&parts[0]).expect("verify");
    store.ingest_part(RELAY, node, &first, now_at(1), &mut changes);
    assert!(store.parts().speaks_parts(node));
    assert!(
        !store.ingest(legacy(&["newer"], 2)),
        "a speaking origin's 0x0C00 is not applied"
    );
    assert!(store.query("newer").is_empty());
    assert_eq!(
        store.query("old").len(),
        1,
        "until its node entry lands, the last whole-set record answers"
    );
    for bytes in &parts[1..] {
        let (_, part) = verify_part(bytes).expect("verify");
        store.ingest_part(RELAY, node, &part, now_at(1), &mut changes);
    }
    assert!(store.query("old").is_empty(), "the parts view answers now");
    assert_eq!(store.query("ai-tool:t").len(), 1);
    assert_eq!(store.len(), 1, "one origin, one answering record");
    assert_eq!(
        store.get(node).map(|a| a.noise_pubkey),
        Some(Some(*identity.noise().public_key()))
    );
}

/// The store holds at most `MAX_ORIGINS` origins, whole-set and parts
/// together; a new origin past it is refused until an expired record
/// makes room, and a known origin is never refused.
#[test]
fn the_store_holds_at_most_max_origins() {
    let mut store = AnnouncementStore::new();
    let mut changes = Vec::new();
    let mut origins = Vec::new();
    for i in 0..=MAX_ORIGINS {
        let mut entity_id = [0xEE; 32];
        entity_id[..8].copy_from_slice(&(i as u64).to_le_bytes());
        let header = net_wire::cap_part::PartHeader {
            hop_count: 1,
            entity_id,
            scope: 0,
            era: now_at(0).unix_ms,
            revision: 0,
            part_number: 0,
            part_count: 1,
            expiry: (now_at(0).unix_ms / 1000) as u32 + 300,
        };
        let body = b"{\"tags\":[]}";
        let bytes = net_wire::cap_part::encode_records_part(
            &header,
            &[EntryRecord::upsert(EntryKind::NODE, "", body)],
        )
        .expect("encode")
        .with_signature([0; 64]);
        origins.push(bytes);
    }
    for (i, bytes) in origins.iter().enumerate() {
        let part = Part::decode(bytes).expect("decode");
        let origin = node_id_for_entity(&part.header.entity_id);
        let verdict = store.ingest_part(RELAY, origin, &part, now_at(1), &mut changes);
        if i < MAX_ORIGINS {
            assert_eq!(verdict, Some(PartVerdict::Accepted), "origin {i}");
        } else {
            assert_eq!(verdict, None, "origin {i} is past the cap");
        }
    }
    assert_eq!(store.parts().counters().origins_refused, 1);
    assert_eq!(store.parts().origins().count(), MAX_ORIGINS);
}

/// The repair client asks the delivering peer for what a quiet stream
/// is missing — not before [`REPAIR_QUIET_MS`], backing off between
/// rounds, giving up after the window — and starts over when the
/// stream's next part arrives.
#[test]
fn the_repair_client_asks_the_deliverer_after_the_quiet_period() {
    let mut origin = Origin::new(0xD4);
    let mut entries = vec![node_entry(&["leaf"], None, None)];
    entries.extend((0..12).map(|i| tool_entry(&format!("t{i:02}"), false, 300)));
    let parts = origin.emit(&entries);
    assert!(parts.len() >= 3, "{}", parts.len());
    let mut store = PartsStore::new();
    let mut kept: Vec<Vec<u8>> = parts.clone();
    kept.remove(1);
    ingest_all(&mut store, RELAY, &kept, now_at(1_000));

    assert!(
        store
            .due_wants(1_000 + REPAIR_QUIET_MS - 1, |_| usize::MAX)
            .is_empty(),
        "quiet first"
    );
    let wants = store.due_wants(1_000 + REPAIR_QUIET_MS, |_| usize::MAX);
    assert_eq!(wants.len(), 1);
    let (peer, want) = &wants[0];
    assert_eq!(*peer, RELAY, "the deliverer is asked");
    assert_eq!(want.target.origin, origin.id());
    assert_eq!(want.part_total(), 1, "exactly the lost part: {want:?}");
    assert!(want.wants(1));
    assert!(
        store
            .due_wants(1_000 + REPAIR_QUIET_MS + 999, |_| usize::MAX)
            .is_empty(),
        "backs off a second"
    );
    assert_eq!(
        store
            .due_wants(1_000 + REPAIR_QUIET_MS + 1_000, |_| usize::MAX)
            .len(),
        1
    );
    assert!(
        store
            .due_wants(1_000 + REPAIR_QUIET_MS + MULTIPART_WINDOW_MS, |_| {
                usize::MAX
            })
            .is_empty(),
        "gives up after the window"
    );
    // The answer arrives: complete, nothing more to ask.
    ingest_all(
        &mut store,
        RELAY,
        &parts[1..2],
        now_at(1_000 + MULTIPART_WINDOW_MS + REPAIR_QUIET_MS),
    );
    assert!(store.is_complete(origin.id()));
    assert!(store.due_wants(u64::MAX / 2, |_| usize::MAX).is_empty());
}

#[test]
fn a_token_bucket_refills_at_its_rate_with_a_one_second_burst() {
    let mut bucket = TokenBucket::new(4, 0);
    assert_eq!((0..10).filter(|_| bucket.take(0)).count(), 4, "the burst");
    assert!(!bucket.take(249));
    assert!(bucket.take(250), "one token per 250 ms at 4/s");
    assert_eq!((0..10).filter(|_| bucket.take(10_000)).count(), 4, "capped");
}

/// A removal reason the receiver gives for a stream over its byte cap
/// reaches the view as a removal.
#[test]
fn an_entry_over_the_stream_budget_leaves_the_view() {
    let profile = ReceiverProfile {
        max_stream_bytes: 2_000,
        ..ReceiverProfile::BROWSER
    };
    let mut origin = Origin::new(0xE5);
    let node = node_entry(&["leaf"], None, None);
    let era = origin.emit(&[node.clone(), tool_entry("t", true, 100)]);
    let mut store = PartsStore::with_profile(profile);
    ingest_all(&mut store, RELAY, &era, now_at(1));
    assert_eq!(store.announcement(origin.id()).expect("view").tools, ["t"]);
    let grown = origin.emit(&[node, tool_entry("t", true, 3_000)]);
    let changes = ingest_all(&mut store, RELAY, &grown, now_at(2));
    assert!(changes.contains(&PartsChange::Entry {
        origin: origin.id(),
        kind: EntryKind::TOOL,
        id: "t".into(),
        change: EntryChangeKind::Removed,
    }));
    assert!(store
        .announcement(origin.id())
        .expect("view")
        .tools
        .is_empty());
    let _ = RemovalReason::OverBudget;
}

/// A refresh part extends a parts origin's freshness — the receiver
/// emits no event for it, so the view re-reads the `node` entry's
/// extended expiry — and the one freshness rule (`is_fresh_at_nanos`)
/// expires the origin exactly at that expiry.
///
/// Inverse: skip the expiry re-read on a refresh — the origin expires
/// at its era's first expiry despite the keep-alive.
#[test]
fn a_refresh_extends_a_parts_origins_freshness() {
    let mut origin = Origin::new(0xF6);
    let t0 = crate::clock::now_unix_nanos() / 1_000_000;
    let entries = [node_entry(&["leaf"], None, None)];
    let era = origin.emit_at(&entries, t0);
    let mut store = AnnouncementStore::new();
    let mut changes = Vec::new();
    let at = |ms: u64| Now {
        mono_ms: 1,
        unix_ms: ms,
    };
    for bytes in &era {
        let (o, part) = verify_part(bytes).expect("verify");
        store.ingest_part(RELAY, o, &part, at(t0), &mut changes);
    }
    let first_expiry_ns = (t0 / 1000 + 300) * 1_000_000_000;
    assert!(store
        .get_at_nanos(origin.id(), first_expiry_ns - 1)
        .is_some());
    assert!(store.get_at_nanos(origin.id(), first_expiry_ns).is_none());

    let keep_alive = origin.emit_at(&entries, t0 + 200_000);
    assert_eq!(keep_alive.len(), 1, "an unchanged set is one refresh");
    let (o, refresh) = verify_part(&keep_alive[0]).expect("verify");
    assert!(refresh.is_refresh());
    store.ingest_part(RELAY, o, &refresh, at(t0 + 200_000), &mut changes);
    let second_expiry_ns = first_expiry_ns + 200 * 1_000_000_000;
    assert!(
        store.get_at_nanos(origin.id(), first_expiry_ns).is_some(),
        "the keep-alive extended it"
    );
    assert!(store
        .get_at_nanos(origin.id(), second_expiry_ns - 1)
        .is_some());
    assert!(store.get_at_nanos(origin.id(), second_expiry_ns).is_none());
}

// =============================================================================
// Slice 8: an ESP32 receiving a large anchor era (a modelled link)
// =============================================================================

/// What one run of [`simulate_embedded_receiver`] measured.
#[derive(Debug, Clone, Copy)]
struct ModelRun {
    /// Virtual ms from the first push until the stream held every part.
    /// (Not until it was `complete`: past the embedded per-origin entry
    /// cap most tools are refused here, so the anchor never reads complete
    /// on an ESP32 — decision 2, review of #1615.)
    complete_ms: Option<u64>,
    /// Parts the anchor put on the link: the push plus every answer.
    anchor_sent: u64,
    /// Parts the leaf dropped unverified over its verification budget.
    dropped_over_budget: u64,
    /// Signatures the leaf verified.
    verified: u64,
    /// `Want`s the leaf sent.
    wants: u64,
}

/// A native anchor pushing its whole era of `parts` to an `embedded`
/// leaf session, in VIRTUAL time, then answering the leaf's `Want`s.
///
/// The leaf side is the real code, in `LeafNode::ingest_capability_part`'s
/// order: the pre-verification dedup ([`PartsStore::is_duplicate`]), the
/// per-peer verification [`TokenBucket`] at `verify_rate`, the
/// signature ([`verify_decoded`]), [`PartsStore::ingest`]; and
/// `tick_capability_parts`' order every `tick_ms`: [`PartsStore::tick`],
/// then [`PartsStore::due_wants`] with the bucket's tokens as the round's
/// part budget. The anchor and the link are a MODEL: the native push
/// pacing (16 parts per 2 ms, `send_own_parts`), the native serve budget
/// (256 parts/s per peer, answered at once, `send_capability_events`), a
/// fixed `rtt_ms`, no loss.
fn simulate_embedded_receiver(
    parts: &[Vec<u8>],
    verify_rate: u64,
    rtt_ms: u64,
    tick_ms: u64,
    limit_ms: u64,
) -> ModelRun {
    const ANCHOR: u64 = 0xA0C4_0000_0000_0001;
    let mut store = PartsStore::with_profile(ReceiverProfile::EMBEDDED);
    let mut verify = TokenBucket::new(verify_rate, 0);
    let mut serve = TokenBucket::new(REPAIR_SERVE_BUDGET_PER_SEC, 0);
    // Arrivals at the leaf, by virtual ms: part indices.
    let mut arrivals: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    for i in 0..parts.len() {
        let at = rtt_ms / 2 + (i as u64 / 16) * 2;
        arrivals.entry(at).or_default().push(i);
    }
    let origin = verify_part(&parts[0]).expect("verify").0;
    let mut run = ModelRun {
        complete_ms: None,
        anchor_sent: parts.len() as u64,
        dropped_over_budget: 0,
        verified: 0,
        wants: 0,
    };
    let mut changes = Vec::new();
    let mut t = 0u64;
    while t <= limit_ms {
        let now = now_at(t);
        if let Some(batch) = arrivals.remove(&t) {
            for i in batch {
                let part = Part::decode(&parts[i]).expect("decode");
                if store.is_duplicate(origin, &part) {
                    continue;
                }
                if !verify.take(t) {
                    run.dropped_over_budget += 1;
                    continue;
                }
                verify_decoded(&part).expect("verify");
                run.verified += 1;
                store.ingest(ANCHOR, origin, &part, now, true, &mut changes);
            }
        }
        let stream = StreamId { origin, scope: 0 };
        if store.receiver().era(stream).is_some() && store.receiver().missing(stream).is_empty() {
            run.complete_ms = Some(t);
            break;
        }
        if t.is_multiple_of(tick_ms) {
            store.tick(now, &mut changes);
            let budget = verify.available(t) as usize;
            for (_, want) in store.due_wants(t, |_| budget) {
                run.wants += 1;
                // The anchor answers on arrival, from its own era.
                let at_anchor = t + rtt_ms / 2;
                for (i, _) in parts.iter().enumerate() {
                    if want.wants(i as u16) && serve.take(at_anchor) {
                        run.anchor_sent += 1;
                        arrivals.entry(t + rtt_ms).or_default().push(i);
                    }
                }
            }
        }
        t += 1;
    }
    run
}

/// An anchor's era of `tools` one-part tool entries plus its `node` entry.
fn anchor_era(tools: usize) -> Vec<Vec<u8>> {
    let mut origin = Origin::new(0xE5);
    let mut entries = vec![node_entry(
        &["rtc-anchor"],
        Some([7; 32]),
        Some("1.2.3.4:5"),
    )];
    entries.extend((0..tools).map(|i| tool_entry(&format!("tool{i:05}"), true, 800)));
    origin.emit(&entries)
}

/// **Slice 8: an ESP32 repairs a large anchor era within its verification
/// budget, without the anchor resending what it would drop.** A native
/// anchor pushes its era at the native pacing (16 parts / 2 ms) — two
/// orders above the `embedded` verification budget (64/s) — so the
/// leaf verifies one second's burst and drops the rest unverified. It
/// then repairs by `Want`, each round asking for no more parts than its
/// bucket can verify when they arrive.
///
/// Measured on the model (see [`simulate_embedded_receiver`], recorded in
/// `CAPABILITY_ENTRY_PARTS_SOAK.md`): without the round cap, every round
/// asked for up to 4 × 64 parts, the anchor sent them, and the leaf
/// dropped all but the few tokens it had — the anchor resent several
/// times the era to converge.
///
/// Inverse: ignore the budget in `due_wants` — the anchor's resends
/// pass the bound below.
#[test]
fn an_embedded_leaf_repairs_a_large_anchor_era_within_its_verification_budget() {
    for tools in [200, 1_000] {
        let parts = anchor_era(tools);
        let run = simulate_embedded_receiver(&parts, 64, 40, 50, 600_000);
        std::println!(
            "SOAK esp32-model tools={tools} parts={} complete_ms={:?} anchor_sent={} \
             dropped_over_budget={} verified={} wants={}",
            parts.len(),
            run.complete_ms,
            run.anchor_sent,
            run.dropped_over_budget,
            run.verified,
            run.wants,
        );
        let n = parts.len() as u64;
        let complete = run.complete_ms.expect("the era completed");
        // At most what the push dropped is resent again (plus a margin
        // for the parts in flight when a round's tokens were counted).
        let first_burst_drops = n.saturating_sub(64);
        assert!(
            run.anchor_sent <= n + first_burst_drops + n / 10,
            "the anchor resent too much: {run:?}"
        );
        // Converges near the budget's rate: n parts at 64/s, plus the
        // quiet periods.
        assert!(
            complete <= n * 1_000 / 64 * 2 + 5_000,
            "too slow for the budget: {run:?}"
        );
        assert_eq!(run.verified, n, "every part verified once: {run:?}");
    }
}

/// An anchor era of about 300 parts whose flood paused after part 19:
/// parts `0..=19` but part 7 reach the store from [`RELAY`], one every
/// 40 ms from 1,000 ms (the last at 1,760 ms). Returns the parts.
fn a_paused_flood(store: &mut PartsStore) -> Vec<Vec<u8>> {
    let parts = anchor_era(300);
    assert!(parts.len() > 250, "{}", parts.len());
    for bytes in &parts {
        let (origin, part) = verify_part(bytes).expect("verify");
        let n = part.header.part_number;
        if n < 20 && n != 7 {
            let mut changes = Vec::new();
            store.ingest(
                RELAY,
                origin,
                &part,
                now_at(1_000 + 40 * u64::from(n)),
                true,
                &mut changes,
            );
        }
    }
    parts
}

/// The core's soak over-request (review of PR #1617), on the leaf: 500 ms
/// into a pause of its flood, the repair client asked for every part the
/// revision missed — the whole tail still on its way. A missing part is
/// overdue once the stream has been quiet as long as the parts missing
/// would take at the pace the revision flowed at: part 7, a hole below
/// the highest arrival, after the quiet period; the tail not while it
/// could still be on time.
///
/// Inverse: the first round names part 7 and the tail `20..`.
#[test]
fn a_revision_whose_flood_paused_is_asked_for_its_holes_not_its_tail() {
    let mut store = PartsStore::new();
    a_paused_flood(&mut store);
    assert!(store.due_wants(2_259, |_| usize::MAX).is_empty());
    let wants = store.due_wants(2_260, |_| usize::MAX);
    assert_eq!(wants.len(), 1, "{wants:?}");
    let (peer, want) = &wants[0];
    assert_eq!(*peer, RELAY);
    assert_eq!(want.ranges, vec![PartRange::single(7)], "the hole alone");
    let mut t = 2_300;
    while t < 4_000 {
        for (_, want) in store.due_wants(t, |_| usize::MAX) {
            assert!(
                want.ranges.iter().all(|r| r.last < 20),
                "the tail asked for at {t} ms: {want:?}"
            );
        }
        t += 50;
    }
}

/// A tail that was lost for good is still repaired: asked for once the
/// stream has been quiet for the multipart window, at once then — not
/// held by the back-off or the window of the rounds that asked for the
/// hole.
///
/// Inverse (no fresh run for parts no round asked for): the hole's
/// rounds have stopped at their window by then, and the tail is never
/// asked for until the stream's next part.
#[test]
fn the_tail_of_a_revision_whose_flow_stopped_is_asked_for_by_the_window() {
    let mut store = PartsStore::new();
    a_paused_flood(&mut store);
    let mut tail_at = None;
    let mut t = 1_800;
    while t <= 60_000 && tail_at.is_none() {
        let wants = store.due_wants(t, |_| usize::MAX);
        if wants
            .iter()
            .any(|(_, w)| w.ranges.iter().any(|r| r.last >= 20))
        {
            tail_at = Some(t);
        }
        t += 50;
    }
    let tail_at = tail_at.expect("the tail is asked for");
    assert!(
        (1_760 + MULTIPART_WINDOW_MS..1_760 + MULTIPART_WINDOW_MS + 50).contains(&tail_at),
        "the tail asked for at {tail_at} ms, the window after the last arrival is {}",
        1_760 + MULTIPART_WINDOW_MS
    );
}
