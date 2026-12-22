//! Witnesses for `capability_entry` (slice 3 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! CI floors this module by count (`capability_entry::`, ci.yml) and pins
//! the two security witnesses by name:
//! `a_half_arrived_node_never_satisfies_a_negated_predicate` and
//! `an_origin_without_its_node_entry_is_not_a_candidate_for_any_query`.

use std::time::Duration;

use super::*;
use crate::adapter::net::behavior::capability::{CapabilityFilter as LegacyFilter, ScopeFilter};
use crate::adapter::net::behavior::fold::capability_bridge::{
    capability_set_completeness, filter_by_predicate, find_nodes_matching,
    find_nodes_matching_scoped, has_local_capability, may_admit, may_execute, owner_org_for,
    public_owned_providers, synthesize_capability_set_if_known, translate_announcement,
};
use crate::adapter::net::behavior::fold::CapabilityQuery;
use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
use crate::adapter::net::behavior::predicate::{EvalContext, Predicate, Truth};
use crate::adapter::net::identity::EntityKeypair;

fn new_fold() -> Fold<CapabilityFold> {
    Fold::with_sweep_interval(Duration::ZERO)
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A clock at monotonic `mono_ms` and the real wall clock.
fn at(mono_ms: u64) -> Now {
    Now {
        mono_ms,
        unix_ms: unix_ms(),
    }
}

/// An assertion in era 1, revision `revision`, living five minutes.
fn asserted(revision: u32) -> Assertion {
    Assertion {
        era: 1,
        revision,
        expiry: unix_ms() / 1_000 + 300,
    }
}

fn node_with(tags: &[&str]) -> CapabilityEntry {
    CapabilityEntry::node(NodeBody {
        tags: tags.iter().map(|t| (*t).to_owned()).collect(),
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

/// Upsert every entry of `entries` for `origin` at revision 0, owner none.
fn put(store: &mut EntryStore, origin: NodeId, entries: Vec<CapabilityEntry>) {
    for entry in entries {
        store
            .upsert(origin, entry, asserted(0), None)
            .expect("upsert");
    }
}

fn fixture_announcement(text: &str) -> CapabilityAnnouncement {
    let doc: Value = serde_json::from_str(text).expect("fixture json");
    let bytes = doc["bytes_utf8"].as_str().expect("bytes_utf8");
    CapabilityAnnouncement::from_bytes(bytes.as_bytes()).expect("announcement decodes")
}

/// `CapabilitySet → entries → union` reproduces the announcement: its
/// capability set exactly and its announcement-level fields in the `node`
/// entry.
fn assert_round_trip(ann: &CapabilityAnnouncement) {
    let entries = entries_from_announcement(ann).expect("entries");
    assert_eq!(entries[0].kind, EntryKind::NODE, "the node entry is first");
    for entry in &entries {
        let reencoded = CapabilityEntry::decode(entry.kind, &entry.id, &entry.encode_body())
            .expect("an entry decodes from its own canonical body");
        assert_eq!(&reencoded, entry);
    }
    let union = union_of(&entries);
    assert_eq!(union.caps, ann.capabilities, "the union is the set");
    let mut node = union.node.expect("node entry");
    node.tags.clear();
    assert_eq!(node, NodeBody::from_announcement(ann));
}

#[test]
fn set_to_entries_to_union_is_the_identity_on_the_golden_announcements() {
    for text in [
        include_str!("../../../../tests/cross_lang_wire/capability_announcement.json"),
        include_str!("../../../../tests/cross_lang_wire/capability_announcement_rtc.json"),
        include_str!("../../../../tests/cross_lang_wire/capability_announcement_leaf.json"),
    ] {
        assert_round_trip(&fixture_announcement(text));
    }
}

fn hardware_caps() -> CapabilitySet {
    CapabilitySet::new()
        .add_tag("hardware.cpu_cores=16")
        .add_tag("hardware.gpu")
        .add_tag("nat:full-cone")
        .add_tag("transport:ack-ranges")
        .add_tag("relay-capable")
        .add_tag("edge")
        .add_tag("dataforts.blob.storage")
}

fn announcement(caps: CapabilitySet) -> CapabilityAnnouncement {
    let kp = EntityKeypair::from_bytes([0x31; 32]);
    CapabilityAnnouncement::new(kp.entity_id().node_id(), kp.entity_id().clone(), 7, caps)
}

#[test]
fn set_to_entries_to_union_is_the_identity_on_1600_tools() {
    let tools: Vec<ToolCapability> = (0..1_600)
        .map(|i| {
            let id = format!("tool_{i:04}");
            let mut tool = ToolCapability::new(&id, format!("Tool {i}"))
                .with_version("1.2.3")
                .with_stateless(i % 3 != 0)
                .with_estimated_time(i);
            if i % 7 == 0 {
                tool = tool.with_input_schema(r#"{"type":"object"}"#);
            }
            if i % 11 == 0 {
                tool = tool.requires("python:3.11").requires("a,b");
            }
            tool
        })
        .collect();
    let mut caps = hardware_caps().add_tools(tools);
    for i in 0..1_600 {
        let id = format!("tool_{i:04}");
        caps = caps.add_tag(format!("ai-tool:{id}"));
        caps = caps.with_metadata(format!("tool::{id}::description"), format!("Does {i}."));
    }
    caps = caps
        .add_model(ModelCapability::new("llama-3.1-70b", "llama").with_context_length(8192))
        .add_model(ModelCapability::new("mistral-7b", "mistral"))
        .with_metadata("region", "eu-west")
        .with_metadata("tool::absent::description", "a key for no tool");
    let ann = announcement(caps);
    let entries = entries_from_announcement(&ann).expect("entries");
    let count = |kind: EntryKind| entries.iter().filter(|e| e.kind == kind).count();
    assert_eq!(
        count(EntryKind::TOOL),
        1_600,
        "every tool is a typed tool entry"
    );
    assert_eq!(count(EntryKind::MODEL), 2);
    assert!(
        !entries
            .iter()
            .any(|e| e.kind == EntryKind::TAGS && (e.id == "software" || e.id == "ai-tool")),
        "nothing fell back to verbatim tags"
    );
    assert_round_trip(&ann);
}

#[test]
fn set_to_entries_to_union_is_the_identity_on_320_services() {
    let mut caps = hardware_caps();
    for i in 0..320 {
        caps = caps.add_tag(format!("nrpc:acme.svc{i:03}.v1.Service"));
    }
    let mut ann = announcement(caps);
    ann.allowed_nodes = vec![1, 2, 3];
    ann.reflex_addr = Some("203.0.113.7:9000".parse().expect("addr"));
    ann.noise_pubkey = Some([7; 32]);
    assert_round_trip(&ann);
}

/// A set whose tools are NOT numbered in id order comes back with the
/// same tools, renumbered by id (decision 6): positions are not identities.
#[test]
fn a_set_numbered_out_of_id_order_comes_back_renumbered_by_id() {
    let caps = CapabilitySet::new().add_tools(vec![
        ToolCapability::new("zeta", "Z"),
        ToolCapability::new("alpha", "A"),
    ]);
    let union = union_of(&entries_from_set(&caps, NodeBody::default()).expect("entries")).caps;
    assert_ne!(union, caps, "positions moved");
    let ids = |c: &CapabilitySet| -> Vec<String> {
        c.views()
            .tools()
            .iter()
            .map(|t| t.tool_id.clone())
            .collect()
    };
    assert_eq!(ids(&union), vec!["alpha", "zeta"]);
    let mut original = ids(&caps);
    original.sort();
    assert_eq!(ids(&union), original);
}

/// The slice-1 golden vector's bodies are this module's canonical forms:
/// each decodes, and re-encodes to the same bytes.
#[test]
fn the_slice_1_vector_bodies_are_canonical_entry_bodies() {
    let doc: Value = serde_json::from_str(include_str!(
        "../../../../tests/cross_lang_wire/capability_part_packed.json"
    ))
    .expect("vector json");
    let records = doc["parts"][0]["records"].as_array().expect("records");
    assert_eq!(records.len(), 6, "one record of every kind");
    for record in records {
        let kind = EntryKind::from_name(record["kind"].as_str().expect("kind")).expect("known");
        let id = record["id"].as_str().expect("id");
        let body = record["body"].as_str().expect("body");
        let entry = CapabilityEntry::decode(kind, id, body.as_bytes())
            .unwrap_or_else(|e| panic!("{kind:?} body decodes: {e}"));
        assert_eq!(
            String::from_utf8(entry.encode_body()).expect("utf-8"),
            body,
            "{kind:?} body is canonical"
        );
    }
}

#[test]
fn entries_refuse_tags_that_belong_elsewhere() {
    // A scope tag can only arrive in the node entry: in a tags entry it
    // would let a late node entry leave the origin globally visible.
    let scoped = CapabilityEntry::tags("scope", vec!["scope:tenant:acme".into()]);
    assert!(matches!(scoped.validate(), Err(EntryError::BadTag { .. })));
    // Heat rides `tags`/`heat`, where the authorization filter runs.
    assert!(matches!(
        node_with(&["heat:blob:aa:1"]).validate(),
        Err(EntryError::BadTag { .. })
    ));
    // nRPC tags are services.
    assert!(matches!(
        node_with(&["nrpc:svc"]).validate(),
        Err(EntryError::BadTag { .. })
    ));
    // A tags entry holds its own namespace only.
    assert!(CapabilityEntry::tags("heat", vec!["heat:blob:aa:1".into()])
        .validate()
        .is_ok());
    assert!(matches!(
        CapabilityEntry::tags("heat", vec!["causal:aa".into()]).validate(),
        Err(EntryError::BadTag { .. })
    ));
    // A tool's body names its own id.
    let mut tool = tool_entry("a");
    tool.id = "b".into();
    assert!(matches!(
        tool.validate(),
        Err(EntryError::IdMismatch { .. })
    ));
    // The node entry's id is "".
    let mut node = node_with(&[]);
    node.id = "x".into();
    assert!(matches!(node.validate(), Err(EntryError::BadId(_))));
    // An unknown kind is skippable, not a format error.
    assert_eq!(
        CapabilityEntry::decode(EntryKind(9), "x", b"{}"),
        Err(EntryError::UnknownKind(9))
    );
}

// -----------------------------------------------------------------------------
// The store and the fold
// -----------------------------------------------------------------------------

const ORIGIN: NodeId = 0xA11CE;

#[test]
fn a_conjunction_over_tags_in_two_entries_of_one_origin_matches() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(
        &mut store,
        ORIGIN,
        vec![
            node_with(&["nat:full-cone"]),
            CapabilityEntry::tags(USER_NAMESPACE, vec!["edge".into()]),
            CapabilityEntry::service("svc.a"),
        ],
    );
    store.flush(&fold, at(0));
    let filter = LegacyFilter::default()
        .require_tag("nat:full-cone".to_string())
        .require_tag("edge".to_string())
        .require_tag("nrpc:svc.a".to_string());
    assert_eq!(find_nodes_matching(&fold, &filter), vec![ORIGIN]);
}

/// Decision 2. With `meta`/`decommissioning` absent and the origin
/// incomplete, `Not(MetadataEquals("decommissioning", "true"))` is
/// `Unknown` and does not match; a positive predicate on what has landed
/// still does (rule 4). Once the origin is complete with the key absent,
/// the negation matches; with the key present and `true`, it does not.
#[test]
fn a_half_arrived_node_never_satisfies_a_negated_predicate() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(
        &mut store,
        ORIGIN,
        vec![
            node_with(&["nat:full-cone"]),
            CapabilityEntry::meta("role", "worker"),
        ],
    );
    store.set_complete(ORIGIN, false);
    store.flush(&fold, at(0));

    let not_decommissioning = Predicate::not(Predicate::MetadataEquals {
        key: "decommissioning".into(),
        value: "true".into(),
    });
    let role = Predicate::MetadataEquals {
        key: "role".into(),
        value: "worker".into(),
    };

    let (caps, complete) =
        crate::adapter::net::behavior::fold::capability_bridge::synthesize_capability_set_with_completeness(
            &fold, ORIGIN,
        )
        .expect("the origin is in the fold");
    assert!(!complete);
    let tags: Vec<Tag> = caps.tags.iter().cloned().collect();
    let ctx = EvalContext::new(&tags, &caps.metadata);
    assert_eq!(
        not_decommissioning.evaluate_partial(&ctx, complete),
        Truth::Unknown
    );
    assert!(
        not_decommissioning.evaluate(&ctx),
        "two-valued evaluation is the false positive this guards against"
    );
    assert!(
        filter_by_predicate(&fold, &not_decommissioning).is_empty(),
        "a half-arrived node never satisfies a negated predicate"
    );
    let matched: Vec<NodeId> = filter_by_predicate(&fold, &role)
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(
        matched,
        vec![ORIGIN],
        "a positive predicate matches at once"
    );

    // Complete, key absent: the negation holds.
    store.set_complete(ORIGIN, true);
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    assert_eq!(capability_set_completeness(&fold, ORIGIN), Some(true));
    let matched: Vec<NodeId> = filter_by_predicate(&fold, &not_decommissioning)
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(matched, vec![ORIGIN]);

    // The entry lands: the node is decommissioning.
    store
        .upsert(
            ORIGIN,
            CapabilityEntry::meta("decommissioning", "true"),
            asserted(1),
            None,
        )
        .expect("upsert");
    store.flush(&fold, at(2 * REBUILD_WINDOW_MS));
    assert!(filter_by_predicate(&fold, &not_decommissioning).is_empty());
}

/// Decision 2's eligibility floor: an origin whose `node` entry has not
/// landed is not a candidate for ANY fold query path — its allow-lists,
/// scope and subnet tags would otherwise read as their permissive
/// defaults. It becomes one when the entry lands, and stops being one
/// when the entry goes.
#[test]
fn an_origin_without_its_node_entry_is_not_a_candidate_for_any_query() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(
        &mut store,
        ORIGIN,
        vec![
            CapabilityEntry::service("echo"),
            CapabilityEntry::tags(USER_NAMESPACE, vec!["edge".into()]),
            tool_entry("search"),
            CapabilityEntry::meta("role", "worker"),
        ],
    );
    store.set_complete(ORIGIN, true);
    store.flush(&fold, at(0));

    let check = |fold: &Fold<CapabilityFold>, expect: bool| {
        let want: Vec<NodeId> = if expect { vec![ORIGIN] } else { Vec::new() };
        let echo = LegacyFilter::default().require_tag("nrpc:echo".to_string());
        assert_eq!(
            find_nodes_matching(fold, &echo),
            want,
            "find_nodes_matching"
        );
        assert_eq!(
            find_nodes_matching(fold, &LegacyFilter::default()),
            want,
            "the permissive fast path"
        );
        assert_eq!(
            find_nodes_matching(fold, &LegacyFilter::default().require_tool("search")),
            want,
            "the tool axis"
        );
        assert_eq!(
            find_nodes_matching_scoped(fold, &echo, &ScopeFilter::Any, |_, _| true),
            want,
            "find_nodes_matching_scoped"
        );
        assert_eq!(
            may_execute(fold, ORIGIN, "nrpc:echo", 7),
            expect,
            "may_execute"
        );
        assert_eq!(may_admit(fold, ORIGIN, "nrpc:echo", 7), expect, "may_admit");
        assert_eq!(
            has_local_capability(fold, ORIGIN, "nrpc:echo"),
            expect,
            "has_local_capability"
        );
        let queried: Vec<NodeId> = fold
            .query(CapabilityQuery::HasAllTags(vec!["nrpc:echo".into()]))
            .into_iter()
            .map(|((_, node), _)| node)
            .collect();
        assert_eq!(queried, want, "CapabilityQuery");
        let predicated: Vec<NodeId> = filter_by_predicate(fold, &Predicate::And(Vec::new()))
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(predicated, want, "filter_by_predicate");
        assert_eq!(
            synthesize_capability_set_if_known(fold, ORIGIN).is_some(),
            expect,
            "synthesis (placement)"
        );
    };

    check(&fold, false);
    assert_eq!(store.take_changes(), Vec::new(), "nothing is visible yet");

    store
        .upsert(ORIGIN, node_with(&["nat:full-cone"]), asserted(0), None)
        .expect("node");
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    check(&fold, true);
    assert_eq!(store.take_changes().len(), 5, "every entry becomes visible");

    // The node entry goes (a tombstone): the origin stops being a
    // candidate, though its other entries are still held.
    assert!(store.remove(ORIGIN, EntryKind::NODE, ""));
    store.flush(&fold, at(2 * REBUILD_WINDOW_MS));
    check(&fold, false);
    assert_eq!(store.entry_count(ORIGIN), 4);
    assert_eq!(store.counters().evictions, 1);
}

/// §9: an entry that would push its origin past the tag budget is refused
/// on its own and counted; the origin's other entries stay.
#[test]
fn an_entry_over_the_tag_budget_is_refused_alone() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(
        &mut store,
        ORIGIN,
        vec![
            node_with(&["nat:full-cone", "hardware.gpu"]),
            CapabilityEntry::service("echo"),
        ],
    );
    let filler: Vec<String> = (0..MAX_CAPABILITY_TAGS - 3)
        .map(|i| format!("bulk:{i}"))
        .collect();
    store
        .upsert(
            ORIGIN,
            CapabilityEntry::tags("bulk", filler),
            asserted(0),
            None,
        )
        .expect("exactly at the budget");
    let over = store.upsert(
        ORIGIN,
        CapabilityEntry::tags("more", vec!["more:1".into()]),
        asserted(0),
        None,
    );
    assert_eq!(
        over,
        Err(EntryRefusal::OverTagBudget {
            would_hold: MAX_CAPABILITY_TAGS + 1,
            max: MAX_CAPABILITY_TAGS,
        })
    );
    assert_eq!(store.counters().refused_over_budget, 1);
    assert_eq!(store.entry_count(ORIGIN), 3, "the rest of the origin stays");

    store.flush(&fold, at(0));
    let echo = LegacyFilter::default().require_tag("nrpc:echo".to_string());
    assert_eq!(find_nodes_matching(&fold, &echo), vec![ORIGIN]);
    let more = LegacyFilter::default().require_tag("more:1".to_string());
    assert!(find_nodes_matching(&fold, &more).is_empty());

    // Replacing an entry is charged net of the version it replaces.
    store
        .upsert(ORIGIN, CapabilityEntry::service("echo"), asserted(1), None)
        .expect("a same-size replacement fits");
}

fn org_root() -> OrgKeypair {
    OrgKeypair::from_bytes([0x42u8; 32])
}

/// Decision 5: tool ownership appears once the `node` entry carrying a
/// valid cert lands, and not before; a cert on an unverified part, or for
/// another entity, projects nothing.
#[test]
fn tool_ownership_appears_once_the_node_entry_with_a_valid_cert_lands() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    let kp = EntityKeypair::generate();
    let origin = kp.entity_id().node_id();
    put(
        &mut store,
        origin,
        vec![CapabilityEntry::service("echo"), tool_entry("search")],
    );
    store.flush(&fold, at(0));
    assert_eq!(owner_org_for(&fold, origin), None);
    assert!(public_owned_providers(&fold, "nrpc:echo").is_empty());

    let cert =
        OrgMembershipCert::try_issue(&org_root(), kp.entity_id().clone(), 1, 3600).expect("issue");
    let node = NodeBody {
        tags: vec!["nat:full-cone".into()],
        owner_cert: Some(cert),
        ..NodeBody::default()
    };

    // Not on an unverified part, and not for another origin.
    assert!(verify_node_entry_owner(origin, kp.entity_id(), &node, false, None, 0).is_none());
    let stranger = EntityKeypair::generate();
    assert!(verify_node_entry_owner(
        stranger.entity_id().node_id(),
        stranger.entity_id(),
        &node,
        true,
        None,
        0
    )
    .is_none());

    let owner = verify_node_entry_owner(origin, kp.entity_id(), &node, true, None, 0);
    assert!(owner.is_some());
    store
        .upsert(origin, CapabilityEntry::node(node), asserted(0), owner)
        .expect("node");
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    assert_eq!(owner_org_for(&fold, origin), Some(org_root().org_id()));
    let owned = public_owned_providers(&fold, "nrpc:echo");
    assert_eq!(owned.len(), 1);
    assert_eq!(owned[0].node_id, origin);
    assert_eq!(&owned[0].member, kp.entity_id());

    // A floor raise retracts it in the store too, so a rebuild does not
    // reinstall it.
    assert_eq!(
        store.retract_floored_ownership(org_root().org_id(), kp.entity_id(), 2),
        1
    );
    crate::adapter::net::behavior::fold::capability_bridge::retract_floored_ownership(
        &fold,
        org_root().org_id(),
        kp.entity_id(),
        2,
    );
    store
        .upsert(origin, CapabilityEntry::meta("k", "v"), asserted(1), None)
        .expect("meta");
    store.flush(&fold, at(2 * REBUILD_WINDOW_MS));
    assert_eq!(owner_org_for(&fold, origin), None);
}

/// Decision 7: under a 200-entry burst, one upsert and one flush per
/// millisecond, the union is rebuilt at most once per window — and the
/// first rebuild is immediate.
#[test]
fn the_union_rebuild_coalesces_to_one_per_window_under_a_200_entry_burst() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    let mut rebuilt_at: Vec<u64> = Vec::new();
    store
        .upsert(ORIGIN, node_with(&["nat:full-cone"]), asserted(0), None)
        .expect("node");
    for i in 0..200u64 {
        store
            .upsert(
                ORIGIN,
                CapabilityEntry::meta(format!("k{i:03}"), "v"),
                asserted(0),
                None,
            )
            .expect("meta");
        if store.flush(&fold, at(i)).rebuilt > 0 {
            rebuilt_at.push(i);
        }
    }
    assert_eq!(
        rebuilt_at.first(),
        Some(&0),
        "the first rebuild is immediate"
    );
    for pair in rebuilt_at.windows(2) {
        assert!(
            pair[1] - pair[0] >= REBUILD_WINDOW_MS,
            "two rebuilds inside one window: {pair:?}"
        );
    }
    assert!(rebuilt_at.len() <= 200 / REBUILD_WINDOW_MS as usize + 1);
    assert_eq!(store.counters().rebuilds as usize, rebuilt_at.len());

    // The tail lands once its window passes.
    assert!(store.next_flush_at().is_some());
    store.flush(&fold, at(200 + REBUILD_WINDOW_MS));
    assert_eq!(store.next_flush_at(), None);
    let caps = synthesize_capability_set_if_known(&fold, ORIGIN).expect("installed");
    assert_eq!(caps.metadata.len(), 200);
}

/// §9 "Watchers": each visible entry produces `Added`, `Changed` or
/// `Removed` when the rebuilt union lands; a re-assertion of the same body
/// (a new era re-asserting it) is not a change.
#[test]
fn watchers_see_one_event_per_entry_change() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(
        &mut store,
        ORIGIN,
        vec![node_with(&[]), tool_entry("a"), tool_entry("b")],
    );
    store.flush(&fold, at(0));
    let added: Vec<(String, EntryChangeKind)> = store
        .take_changes()
        .into_iter()
        .map(|c| (c.id, c.change))
        .collect();
    assert_eq!(
        added,
        vec![
            (String::new(), EntryChangeKind::Added),
            ("a".into(), EntryChangeKind::Added),
            ("b".into(), EntryChangeKind::Added),
        ]
    );

    // Era 2 re-asserts `a` unchanged and changes `b`; `c` is new.
    let era2 = Assertion {
        era: 2,
        revision: 0,
        expiry: unix_ms() / 1_000 + 300,
    };
    store
        .upsert(ORIGIN, tool_entry("a"), era2, None)
        .expect("a");
    let mut b = tool_entry("b");
    if let EntryBody::Tool(body) = &mut b.body {
        body.tool.version = "2.0.0".into();
    }
    store.upsert(ORIGIN, b, era2, None).expect("b");
    store
        .upsert(ORIGIN, tool_entry("c"), era2, None)
        .expect("c");
    assert!(store.remove(ORIGIN, EntryKind::TOOL, "a"));
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    let changes: Vec<(String, EntryChangeKind)> = store
        .take_changes()
        .into_iter()
        .map(|c| (c.id, c.change))
        .collect();
    assert_eq!(
        changes,
        vec![
            ("a".into(), EntryChangeKind::Removed),
            ("b".into(), EntryChangeKind::Changed),
            ("c".into(), EntryChangeKind::Added),
        ]
    );
}

#[test]
fn last_writer_wins_by_era_and_revision() {
    let mut store = EntryStore::new();
    store
        .upsert(
            ORIGIN,
            CapabilityEntry::meta("k", "new"),
            Assertion {
                era: 2,
                revision: 1,
                expiry: u64::MAX,
            },
            None,
        )
        .expect("upsert");
    let older = store.upsert(
        ORIGIN,
        CapabilityEntry::meta("k", "old"),
        Assertion {
            era: 2,
            revision: 0,
            expiry: u64::MAX,
        },
        None,
    );
    assert_eq!(older, Err(EntryRefusal::Stale));
    assert_eq!(
        store.entry(ORIGIN, EntryKind::META, "k"),
        Some(&CapabilityEntry::meta("k", "new"))
    );
}

/// A whole-set announcement is complete by definition; an entry-assembled
/// union carries the receiver's completeness.
#[test]
fn completeness_reaches_the_fold() {
    let fold = new_fold();
    let ann = announcement(hardware_caps());
    fold.apply(translate_announcement(&ann, None))
        .expect("apply");
    assert_eq!(capability_set_completeness(&fold, ann.node_id), Some(true));

    let mut store = EntryStore::new();
    put(&mut store, ORIGIN, vec![node_with(&[])]);
    store.flush(&fold, at(0));
    assert_eq!(capability_set_completeness(&fold, ORIGIN), Some(false));
    store.set_complete(ORIGIN, true);
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    assert_eq!(capability_set_completeness(&fold, ORIGIN), Some(true));
    assert_eq!(capability_set_completeness(&fold, 0xDEAD), None);
}

/// A refresh extends the entries of its era, and forgetting an origin
/// evicts its union and reports its entries removed.
#[test]
fn refresh_extends_and_forget_evicts() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(&mut store, ORIGIN, vec![node_with(&[]), tool_entry("a")]);
    let later = unix_ms() / 1_000 + 3_600;
    assert_eq!(store.refresh(ORIGIN, 1, 0, later), 2);
    assert_eq!(store.refresh(ORIGIN, 2, 0, later + 1), 0, "another era");
    assert_eq!(
        store
            .assertion(ORIGIN, EntryKind::TOOL, "a")
            .map(|a| a.expiry),
        Some(later)
    );
    store.flush(&fold, at(0));
    let _ = store.take_changes();
    store.forget_origin(ORIGIN);
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    assert!(synthesize_capability_set_if_known(&fold, ORIGIN).is_none());
    assert_eq!(store.take_changes().len(), 2);
    assert_eq!(store.entry_count(ORIGIN), 0);

    // Expiry removes an entry on its own.
    put(&mut store, ORIGIN, vec![node_with(&[])]);
    assert_eq!(store.expire(u64::MAX), 1);
}

/// The fold entry of `ORIGIN`'s union: `(generation, time left)`.
fn union_entry(fold: &Fold<CapabilityFold>) -> Option<(u64, std::time::Duration)> {
    fold.with_state(|s| {
        s.get(&(0, ORIGIN)).map(|e| {
            let left = e
                .expires_at
                .saturating_duration_since(std::time::Instant::now());
            (e.generation, left)
        })
    })
}

/// Perf audit 106: a refresh moves the installed union's expiry without
/// rebuilding it, inside a rebuild window too. Consumers still see the
/// renewal as before: a new generation, a new publisher revision and a
/// change signal, but no content change and no entry event.
#[test]
fn a_refresh_renews_the_union_in_place() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(&mut store, ORIGIN, vec![node_with(&[]), tool_entry("a")]);
    store.flush(&fold, at(0));
    let _ = store.take_changes();
    let (generation, left) = union_entry(&fold).expect("installed");
    let revision = fold.with_state(|s| s.publisher_rev(ORIGIN));
    let mut changes = fold.subscribe_changes();
    let mut content = fold.subscribe_content_changes();
    changes.mark_unchanged();
    content.mark_unchanged();

    let later = at(1).unix_ms / 1_000 + 7_200;
    assert!(left.as_secs() < 7_000);
    assert_eq!(store.refresh(ORIGIN, 1, 0, later), 2);
    assert_eq!(store.next_flush_at(), Some(0));
    let report = store.flush(&fold, at(1));
    assert_eq!((report.renewed, report.rebuilt, report.deferred), (1, 0, 0));
    assert_eq!(store.counters().rebuilds, 1, "only the first");
    assert_eq!(store.next_flush_at(), None);

    let (renewed, left) = union_entry(&fold).expect("still installed");
    assert_eq!(renewed, generation + 1);
    assert!(left.as_secs() > 7_000, "{left:?}");
    assert!(fold.with_state(|s| s.publisher_rev(ORIGIN)) > revision);
    assert!(changes.has_changed().expect("open"));
    assert!(!content.has_changed().expect("open"));
    assert!(store.take_changes().is_empty());

    // The store still owns the entry it renewed: a later change replaces
    // it, and forgetting the origin evicts it.
    put(&mut store, ORIGIN, vec![tool_entry("b")]);
    assert_eq!(store.flush(&fold, at(REBUILD_WINDOW_MS)).rebuilt, 1);
    assert_eq!(union_entry(&fold).map(|(g, _)| g), Some(renewed + 1));
    store.forget_origin(ORIGIN);
    store.flush(&fold, at(2 * REBUILD_WINDOW_MS));
    assert!(union_entry(&fold).is_none());
}

/// A refresh of an origin whose union the fold lost puts it back, and one
/// of an origin that also changed takes the change with it.
#[test]
fn a_refresh_rebuilds_a_union_that_is_gone_or_changed() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(&mut store, ORIGIN, vec![node_with(&[])]);
    store.flush(&fold, at(0));

    fold.evict_node(ORIGIN, "test");
    let later = unix_ms() / 1_000 + 3_600;
    store.refresh(ORIGIN, 1, 0, later);
    let report = store.flush(&fold, at(REBUILD_WINDOW_MS));
    assert_eq!((report.renewed, report.rebuilt), (0, 1));
    assert!(union_entry(&fold).is_some(), "reinstalled");

    put(&mut store, ORIGIN, vec![tool_entry("a")]);
    store.refresh(ORIGIN, 1, 0, later + 1);
    let report = store.flush(&fold, at(2 * REBUILD_WINDOW_MS));
    assert_eq!((report.renewed, report.rebuilt), (0, 1));
    let caps = synthesize_capability_set_if_known(&fold, ORIGIN).expect("installed");
    assert!(caps.tags.iter().any(|t| t.to_string() == "ai-tool:a"));
}

/// §9's receive-side metadata filter, per entry: a peer's `meta` entry for
/// a key the substrate reserves for local trust decisions (`intent` steers
/// placement and greedy admission) never lands; its other entries do.
#[test]
fn a_reserved_metadata_entry_never_lands() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(&mut store, ORIGIN, vec![node_with(&[])]);
    assert!(is_reserved_metadata_key("intent"));
    assert_eq!(
        store.upsert(
            ORIGIN,
            CapabilityEntry::meta("intent", "high-priority-tenant-x"),
            asserted(0),
            None
        ),
        Err(EntryRefusal::ReservedMetadata("intent".into()))
    );
    put(
        &mut store,
        ORIGIN,
        vec![CapabilityEntry::meta("role", "worker")],
    );
    assert_eq!(store.counters().refused_reserved, 1);
    store.flush(&fold, at(0));
    let caps = synthesize_capability_set_if_known(&fold, ORIGIN).expect("installed");
    assert!(!caps.metadata.contains_key("intent"));
    assert_eq!(
        caps.metadata.get("role").map(String::as_str),
        Some("worker")
    );
}

/// Slice 4's receive-side heat filter (§9): chain heat (`heat:<hex>=…`)
/// is kept only for a chain the origin also claims (`causal:<hex>`), and
/// the rule runs on the union, so it does not matter which of the two
/// entries (`tags`/`heat`, `tags`/`causal`) landed first. Blob heat is
/// kept (its count is bounded per entry on receive).
#[test]
fn chain_heat_needs_a_causal_claim_anywhere_in_the_union() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(
        &mut store,
        ORIGIN,
        vec![
            node_with(&[]),
            CapabilityEntry::tags(
                "heat",
                vec![
                    "heat:abc=0.9".into(),
                    "heat:def=0.8".into(),
                    format!("heat:blob:{}=0.5", "ab".repeat(32)),
                ],
            ),
        ],
    );
    store.flush(&fold, at(0));
    let caps = synthesize_capability_set_if_known(&fold, ORIGIN).expect("installed");
    let rendered: Vec<String> = caps.tags.iter().map(ToString::to_string).collect();
    assert!(!rendered.iter().any(|t| t.starts_with("heat:abc")));
    assert!(!rendered.iter().any(|t| t.starts_with("heat:def")));
    assert!(rendered.iter().any(|t| t.starts_with("heat:blob:")));

    // The claim lands later, in another entry: the chain it names is
    // visible from the next rebuild on, and only that chain.
    put(
        &mut store,
        ORIGIN,
        vec![CapabilityEntry::tags("causal", vec!["causal:abc".into()])],
    );
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    let caps = synthesize_capability_set_if_known(&fold, ORIGIN).expect("installed");
    let rendered: Vec<String> = caps.tags.iter().map(ToString::to_string).collect();
    assert!(rendered.iter().any(|t| t == "heat:abc=0.9"));
    assert!(!rendered.iter().any(|t| t.starts_with("heat:def")));
}

/// The review's wipe: origin X announces as parts AND publishes a
/// class-0xC1 membership through the fold subprotocol. When X's `node`
/// entry leaves, the store withdraws its union — the `(class 0, X)` key —
/// and nothing else: the 0xC1 membership stays in the fold.
#[test]
fn losing_the_node_entry_evicts_only_the_union_not_the_origins_other_classes() {
    use crate::adapter::net::behavior::fold::capability_bridge::project_membership;
    let fold = new_fold();
    let class = 0xC1;
    let caps = CapabilitySet::new().add_tag("class-member");
    let mut membership = project_membership(
        &caps.tags,
        BTreeMap::new(),
        NodeBody::default().node_fields(),
        None,
        false,
    );
    membership.class_hash = class;
    let published = SignedAnnouncement::placeholder(
        CapabilityFold::KIND_ID,
        class,
        ORIGIN,
        1,
        EnvelopeMeta {
            announced_at: unix_ms().saturating_mul(1_000),
            ttl_secs: Some(300),
            flags: 0,
        },
        membership,
    );
    assert!(matches!(fold.apply(published), Ok(ApplyOutcome::Inserted)));

    let mut store = EntryStore::new();
    put(&mut store, ORIGIN, vec![node_with(&[]), tool_entry("a")]);
    store.flush(&fold, at(0));
    let holds = |key: (u64, NodeId)| fold.with_state(|s| s.get(&key).is_some());
    assert!(holds((0, ORIGIN)), "the union is installed");
    assert!(holds((class, ORIGIN)));

    assert!(store.remove(ORIGIN, EntryKind::NODE, ""));
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    assert!(!holds((0, ORIGIN)), "the union is withdrawn");
    assert!(
        holds((class, ORIGIN)),
        "the origin's class-0xC1 membership is not the store's to remove"
    );
    assert_eq!(
        fold.with_state(|s| s.keys_for(ORIGIN).map(<[_]>::len)),
        Some(1)
    );
}

/// The union is withdrawn only at the generation the store installed it
/// at: a whole-set entry written over `(class 0, origin)` since (its
/// parts lapsed and its `0x0C00` applied again) is not the store's.
#[test]
fn the_union_is_withdrawn_only_at_the_generation_the_store_installed() {
    use crate::adapter::net::behavior::fold::capability_bridge::project_membership;
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(&mut store, ORIGIN, vec![node_with(&[]), tool_entry("a")]);
    store.flush(&fold, at(0));
    let generation = fold
        .with_state(|s| s.get(&(0, ORIGIN)).map(|e| e.generation))
        .expect("installed");
    let caps = CapabilitySet::new().add_tag("whole-set");
    let membership = project_membership(
        &caps.tags,
        BTreeMap::new(),
        NodeBody::default().node_fields(),
        None,
        false,
    );
    let whole_set = SignedAnnouncement::placeholder(
        CapabilityFold::KIND_ID,
        0,
        ORIGIN,
        generation + 1,
        EnvelopeMeta {
            announced_at: unix_ms().saturating_mul(1_000),
            ttl_secs: Some(300),
            flags: 0,
        },
        membership,
    );
    assert!(matches!(fold.apply(whole_set), Ok(ApplyOutcome::Replaced)));

    assert!(store.remove(ORIGIN, EntryKind::NODE, ""));
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    assert_eq!(
        fold.with_state(|s| s.get(&(0, ORIGIN)).map(|e| e.generation)),
        Some(generation + 1),
        "the whole-set entry written since stays"
    );
}

/// Review of #1615 (two findings, one mechanism). When this node refuses
/// the origin's NEWER version of an entry — invalid here, over a budget,
/// a reserved key — the version it supersedes is not served on (the store
/// never shows an assertion the origin replaced), and the origin reads
/// incomplete while the refusal stands, so a negated predicate cannot
/// match on the missing entry (decision 2). It is complete again once the
/// refusal no longer applies: the entry is accepted, removed (a
/// tombstone, the era sweep, its expiry) or the origin forgotten.
#[test]
fn a_refused_entry_drops_its_old_version_and_keeps_the_origin_incomplete() {
    let fold = new_fold();
    let mut store = EntryStore::with_limits(EntryStoreLimits {
        max_bytes_per_origin: 4_096,
        ..EntryStoreLimits::DEFAULT
    });
    let user = |tags: Vec<String>| CapabilityEntry::tags(USER_NAMESPACE, tags);
    put(
        &mut store,
        ORIGIN,
        vec![node_with(&[]), user(vec!["blue".into()])],
    );
    store.set_complete(ORIGIN, true);
    let mut window = 0;
    let mut flush = |store: &mut EntryStore| {
        window += REBUILD_WINDOW_MS;
        store.flush(&fold, at(window));
    };
    flush(&mut store);
    let negated = Predicate::not(Predicate::MetadataEquals {
        key: "decommissioning".into(),
        value: "true".into(),
    });
    let matches_negated = |fold: &Fold<CapabilityFold>| {
        filter_by_predicate(fold, &negated)
            .into_iter()
            .any(|(n, _)| n == ORIGIN)
    };
    assert_eq!(capability_set_completeness(&fold, ORIGIN), Some(true));
    assert!(matches_negated(&fold));

    // Version 2 does not validate here (a node tag in the user entry).
    let bad = user(vec!["hardware.cpu_cores=8".into()]);
    assert!(matches!(
        store.upsert(ORIGIN, bad, asserted(1), None),
        Err(EntryRefusal::Invalid(_))
    ));
    assert!(
        store
            .entry(ORIGIN, EntryKind::TAGS, USER_NAMESPACE)
            .is_none(),
        "the superseded version 1 is not served"
    );
    assert_eq!(store.is_complete(ORIGIN), Some(false));
    flush(&mut store);
    assert_eq!(capability_set_completeness(&fold, ORIGIN), Some(false));
    assert!(
        !matches_negated(&fold),
        "a negated predicate does not match on an entry refused here"
    );
    // The version it superseded cannot come back in its place.
    assert!(matches!(
        store.upsert(ORIGIN, user(vec!["blue".into()]), asserted(0), None),
        Err(EntryRefusal::Stale)
    ));
    assert_eq!(store.is_complete(ORIGIN), Some(false));
    // The origin's version 3 validates: accepted.
    assert!(store
        .upsert(ORIGIN, user(vec!["green".into()]), asserted(2), None)
        .is_ok());
    assert_eq!(
        store.is_complete(ORIGIN),
        Some(true),
        "accepted: the refusal no longer stands"
    );

    // Version 4 over the byte budget: refused, the held version leaves.
    let wide: Vec<String> = (0..30)
        .map(|i| format!("{i:02}{}", "x".repeat(200)))
        .collect();
    assert!(matches!(
        store.upsert(ORIGIN, user(wide), asserted(3), None),
        Err(EntryRefusal::OverByteBudget { .. })
    ));
    assert!(store
        .entry(ORIGIN, EntryKind::TAGS, USER_NAMESPACE)
        .is_none());
    assert_eq!(store.is_complete(ORIGIN), Some(false));
    // The origin removes it (a tombstone): complete again.
    assert!(store.remove(ORIGIN, EntryKind::TAGS, USER_NAMESPACE));
    assert_eq!(store.is_complete(ORIGIN), Some(true));
    flush(&mut store);
    assert_eq!(capability_set_completeness(&fold, ORIGIN), Some(true));
    assert!(matches_negated(&fold));

    // A reserved metadata key, refused; forgetting the origin clears it.
    assert!(matches!(
        store.upsert(
            ORIGIN,
            CapabilityEntry::meta("intent", "x"),
            asserted(4),
            None
        ),
        Err(EntryRefusal::ReservedMetadata(_))
    ));
    assert_eq!(store.is_complete(ORIGIN), Some(false));
    store.forget_origin(ORIGIN);
    assert!(!store.is_complete(ORIGIN).unwrap_or(false));
    store.set_complete(ORIGIN, true);
    assert_eq!(store.is_complete(ORIGIN), Some(true));
}

/// RECONNECTION_LATENCY_PLAN slice 1: a failure verdict evicts an origin's
/// union from the fold directly. The store keeps the origin's entries,
/// reports them removed, and reinstalls the union from them on `revive` —
/// with nothing new from the origin, which is the case a recovered,
/// unchanged peer is in.
#[test]
fn an_evicted_union_is_reinstalled_from_held_entries_on_revive() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    put(&mut store, ORIGIN, vec![node_with(&[]), tool_entry("a")]);
    store.flush(&fold, at(0));
    store.take_changes();
    let installed =
        |fold: &Fold<CapabilityFold>| fold.with_state(|s| s.get(&(0, ORIGIN)).is_some());
    assert!(installed(&fold), "precondition: the union is installed");

    // The failure path evicts the node from the fold behind the store.
    fold.evict_node(ORIGIN, "failure-detector");
    assert!(
        store.note_union_evicted(ORIGIN),
        "the union had been installed"
    );
    assert!(!installed(&fold));
    let removed: Vec<(String, EntryChangeKind)> = store
        .take_changes()
        .into_iter()
        .map(|c| (c.id, c.change))
        .collect();
    assert_eq!(
        removed,
        vec![
            (String::new(), EntryChangeKind::Removed),
            ("a".into(), EntryChangeKind::Removed),
        ],
        "watchers learn the entries are gone"
    );
    // Nothing is due until the origin is revived: a flush must not undo
    // the verdict on its own.
    store.flush(&fold, at(REBUILD_WINDOW_MS));
    assert!(!installed(&fold), "a flush alone does not reinstall");

    assert!(store.revive(ORIGIN));
    store.flush(&fold, at(REBUILD_WINDOW_MS * 2));
    assert!(installed(&fold), "revive reinstalls the held union");
    let added: Vec<(String, EntryChangeKind)> = store
        .take_changes()
        .into_iter()
        .map(|c| (c.id, c.change))
        .collect();
    assert_eq!(
        added,
        vec![
            (String::new(), EntryChangeKind::Added),
            ("a".into(), EntryChangeKind::Added),
        ]
    );
}

/// Reviving an origin this store holds nothing for is a no-op.
#[test]
fn reviving_an_unknown_origin_does_nothing() {
    let mut store = EntryStore::new();
    assert!(!store.revive(ORIGIN));
    assert!(!store.note_union_evicted(ORIGIN));
}

// =============================================================================
// Described services (`docs/internal/plans/NRPC_SERVICE_RETURN_TYPES_PLAN.md`)
// =============================================================================

use crate::adapter::net::behavior::service_descriptor::{
    AnnouncedService, ServiceDescriptor, CONTRACT_TAG_PREFIX,
};

const REPLY_SCHEMA: &str = r#"{"properties":{"summary":{"type":"string"}},"type":"object"}"#;

fn described_set() -> CapabilitySet {
    let caps = hardware_caps()
        .add_tag("nrpc:summarize")
        .add_tag("nrpc:plain");
    ServiceDescriptor::new()
        .with_output_schema(REPLY_SCHEMA)
        .with_codec("json")
        .with_contract("2")
        .apply("summarize", caps)
}

fn service_body(entries: &[CapabilityEntry], name: &str) -> ServiceBody {
    entries
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::Service(body) if entry.id == name => Some(body.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no service entry {name:?}"))
}

/// Opt-in means opt-in: a service that declares nothing still has the body
/// `{}`, so the bytes its origin signs, and every older receiver reads, are
/// the ones they were before the fields existed.
#[test]
fn an_undescribed_service_is_announced_exactly_as_before() {
    assert_eq!(CapabilityEntry::service("plain").encode_body(), b"{}");
    let entries = entries_from_set(&described_set(), NodeBody::default()).expect("entries");
    let plain = entries
        .iter()
        .find(|e| e.kind == EntryKind::SERVICE && e.id == "plain")
        .expect("the plain service");
    assert_eq!(plain.encode_body(), b"{}");
    assert_eq!(plain.tag_count(), 1);
}

/// A described service's selectors ride its own entry and its schema and
/// codec ride `meta` entries, and the union is the set again.
#[test]
fn a_described_service_splits_into_its_entry_and_its_metadata() {
    let caps = described_set();
    let entries = entries_from_set(&caps, NodeBody::default()).expect("entries");

    let body = service_body(&entries, "summarize");
    assert_eq!(body.contract.as_deref(), Some("2"));
    let fingerprint = body.fingerprint.clone().expect("a fingerprint");
    let service = CapabilityEntry::described_service("summarize", body);
    assert_eq!(
        String::from_utf8(service.encode_body()).unwrap(),
        format!(r#"{{"contract":"2","fingerprint":"{fingerprint}"}}"#),
        "canonical: keys sorted, nothing else"
    );
    assert_eq!(service.tag_count(), 3, "the service and its two selectors");

    let metas: Vec<&str> = entries
        .iter()
        .filter(|e| e.kind == EntryKind::META)
        .map(|e| e.id.as_str())
        .collect();
    assert_eq!(
        metas,
        ["nrpc::summarize::codec", "nrpc::summarize::output_schema"]
    );
    assert!(
        !entries.iter().any(
            |e| e.kind == EntryKind::TAGS && (e.id == "nrpc-contract" || e.id == "nrpc-schema")
        ),
        "the selectors are not carried a second time as plain tags"
    );

    let union = union_of(&entries);
    assert_eq!(union.caps, caps, "the union is the set");
    let read = AnnouncedService::read("summarize", &union.caps).expect("announced");
    assert_eq!(read.output_schema.as_deref(), Some(REPLY_SCHEMA));
    assert!(read.fingerprint_matches());
    for entry in &entries {
        let again = CapabilityEntry::decode(entry.kind, &entry.id, &entry.encode_body())
            .expect("an entry decodes from its own canonical body");
        assert_eq!(&again, entry);
    }
}

/// A receiver from before the fields existed decodes a described service's
/// body, ignores what it does not know, and still derives `nrpc:<name>`.
/// `OldServiceBody` is that receiver's type, verbatim.
#[test]
fn a_receiver_that_predates_the_fields_still_sees_the_service() {
    #[derive(Debug, Default, PartialEq, serde::Deserialize)]
    struct OldServiceBody {}

    let entries = entries_from_set(&described_set(), NodeBody::default()).expect("entries");
    let described = entries
        .iter()
        .find(|e| e.kind == EntryKind::SERVICE && e.id == "summarize")
        .expect("the described service");
    let body = described.encode_body();
    assert_ne!(body, b"{}");
    assert_eq!(
        serde_json::from_slice::<OldServiceBody>(&body).expect("decodes"),
        OldServiceBody {}
    );
    // And the other way: this build reads a body with fields it does not
    // know, so the next addition is as cheap as this one.
    let future = br#"{"contract":"2","later":{"anything":[1,2]}}"#;
    let entry = CapabilityEntry::decode(EntryKind::SERVICE, "summarize", future).expect("decodes");
    assert_eq!(
        entry,
        CapabilityEntry::described_service(
            "summarize",
            ServiceBody {
                contract: Some("2".into()),
                fingerprint: None,
            }
        )
    );
}

/// A selector tag with no service of its own to ride, or one of two that
/// disagree, is still a tag of the set: it is carried verbatim, and the
/// union is the set.
#[test]
fn a_selector_without_one_service_to_ride_is_carried_as_a_plain_tag() {
    let caps = hardware_caps()
        .add_tag("nrpc:torn")
        .add_tag("nrpc-contract:torn=1")
        .add_tag("nrpc-contract:torn=2")
        .add_tag("nrpc-contract:absent=1");
    let entries = entries_from_set(&caps, NodeBody::default()).expect("entries");
    assert_eq!(service_body(&entries, "torn"), ServiceBody::default());
    let carried = entries
        .iter()
        .find(|e| e.kind == EntryKind::TAGS && e.id == "nrpc-contract")
        .expect("carried verbatim");
    let EntryBody::Tags(tags) = &carried.body else {
        panic!("a tags entry")
    };
    assert_eq!(
        tags.tags,
        [
            "nrpc-contract:absent=1",
            "nrpc-contract:torn=1",
            "nrpc-contract:torn=2"
        ]
    );
    assert_eq!(union_of(&entries).caps, caps);
    // Readers agree on which of two values a torn announcement means.
    assert_eq!(
        AnnouncedService::read("torn", &caps)
            .expect("announced")
            .contract
            .as_deref(),
        Some("1")
    );
}

/// A service body may only derive well-formed selectors of its own
/// service: a peer cannot use one to plant an arbitrary tag in its union.
#[test]
fn a_service_body_cannot_smuggle_a_tag() {
    let body = |contract: Option<&str>, fingerprint: Option<&str>| ServiceBody {
        contract: contract.map(str::to_owned),
        fingerprint: fingerprint.map(str::to_owned),
    };
    let good = "0123456789abcdef0123456789abcdef";
    CapabilityEntry::described_service("svc", body(Some("2"), Some(good)))
        .validate()
        .expect("well formed");
    for bad in [
        body(Some("2=x"), None),
        body(Some("scope:tenant:other"), None),
        body(Some(""), None),
        body(None, Some("not-a-fingerprint")),
        body(None, Some(&good.to_uppercase())),
    ] {
        let entry = CapabilityEntry::described_service("svc", bad.clone());
        assert!(
            matches!(entry.validate(), Err(EntryError::BadTag { .. })),
            "{bad:?}"
        );
        let encoded = entry.encode_body();
        assert!(
            CapabilityEntry::decode(EntryKind::SERVICE, "svc", &encoded).is_err(),
            "refused on receive too: {bad:?}"
        );
    }
    // A name can be a service and still too long to carry a selector.
    let long = "s".repeat(MAX_SERVICE_ID_LEN);
    CapabilityEntry::service(long.clone())
        .validate()
        .expect("a valid service");
    assert!(
        format!("{CONTRACT_TAG_PREFIX}{long}=2").len() > MAX_CAPABILITY_TAG_LEN,
        "precondition"
    );
    assert!(matches!(
        CapabilityEntry::described_service(long, body(Some("2"), None)).validate(),
        Err(EntryError::BadTag { .. })
    ));
}

/// The store installs a described service like any other entry: the
/// selectors are tags of the origin's union, so the existing tag index
/// selects on them, and they are charged to its tag budget.
#[test]
fn a_described_service_is_selectable_through_the_fold() {
    let fold = new_fold();
    let mut store = EntryStore::new();
    let entries = entries_from_set(&described_set(), NodeBody::default()).expect("entries");
    put(&mut store, ORIGIN, entries);
    store.flush(&fold, at(0));
    let on_contract = |contract: &str| {
        find_nodes_matching(
            &fold,
            &LegacyFilter::default()
                .require_tag("nrpc:summarize")
                .require_tag(ServiceDescriptor::contract_tag("summarize", contract)),
        )
    };
    assert_eq!(on_contract("2"), vec![ORIGIN]);
    assert!(on_contract("3").is_empty());
    let caps = synthesize_capability_set_if_known(&fold, ORIGIN).expect("installed");
    assert_eq!(
        AnnouncedService::read("summarize", &caps)
            .expect("announced")
            .output_schema
            .as_deref(),
        Some(REPLY_SCHEMA)
    );
}

/// The shared vectors every binding reads: what a descriptor announces.
#[test]
fn the_service_descriptor_vectors_hold() {
    let doc: Value = serde_json::from_str(include_str!(
        "../../../../tests/cross_lang_capability/service_descriptor.json"
    ))
    .expect("vector json");
    let cases = doc["cases"].as_array().expect("cases");
    assert!(cases.len() >= 5);
    let text = |value: &Value| value.as_str().map(str::to_owned);
    for case in cases {
        let name = case["name"].as_str().expect("name");
        let service = case["service"].as_str().expect("service");
        let declared = &case["descriptor"];
        let descriptor = ServiceDescriptor {
            input_schema: text(&declared["input_schema"]),
            output_schema: text(&declared["output_schema"]),
            codec: text(&declared["codec"]),
            contract: text(&declared["contract"]),
        };
        descriptor.validate(service).expect(name);
        assert_eq!(
            descriptor.fingerprint(),
            text(&case["fingerprint"]),
            "{name}"
        );

        let caps = descriptor.apply(
            service,
            CapabilitySet::new().add_tag(format!("nrpc:{service}")),
        );
        let mut tags: Vec<String> = caps.tags.iter().map(|t| t.to_string()).collect();
        tags.sort();
        let want_tags: Vec<String> = case["tags"]
            .as_array()
            .expect("tags")
            .iter()
            .filter_map(text)
            .collect();
        assert_eq!(tags, want_tags, "{name}");
        let want_meta: BTreeMap<String, String> = case["metadata"]
            .as_object()
            .expect("metadata")
            .iter()
            .map(|(k, v)| (k.clone(), text(v).expect("a string")))
            .collect();
        assert_eq!(caps.metadata, want_meta, "{name}");

        let entries = entries_from_set(&caps, NodeBody::default()).expect(name);
        let entry = CapabilityEntry::described_service(service, service_body(&entries, service));
        assert_eq!(
            String::from_utf8(entry.encode_body()).unwrap(),
            case["service_entry_body"].as_str().expect("body"),
            "{name}"
        );
        assert_eq!(union_of(&entries).caps, caps, "{name}");
    }
}

#[test]
#[ignore = "prints the vector values; run by hand when a vector is added"]
fn print_service_descriptor_vectors() {
    let doc: Value = serde_json::from_str(include_str!(
        "../../../../tests/cross_lang_capability/service_descriptor.json"
    ))
    .expect("vector json");
    let text = |value: &Value| value.as_str().map(str::to_owned);
    let mut out = doc.clone();
    for (i, case) in doc["cases"].as_array().expect("cases").iter().enumerate() {
        let service = case["service"].as_str().expect("service");
        let declared = &case["descriptor"];
        let descriptor = ServiceDescriptor {
            input_schema: text(&declared["input_schema"]),
            output_schema: text(&declared["output_schema"]),
            codec: text(&declared["codec"]),
            contract: text(&declared["contract"]),
        };
        descriptor.validate(service).expect("valid");
        let caps = descriptor.apply(
            service,
            CapabilitySet::new().add_tag(format!("nrpc:{service}")),
        );
        let mut tags: Vec<String> = caps.tags.iter().map(|t| t.to_string()).collect();
        tags.sort();
        let entries = entries_from_set(&caps, NodeBody::default()).expect("entries");
        let entry = CapabilityEntry::described_service(service, service_body(&entries, service));
        out["cases"][i]["fingerprint"] = serde_json::json!(descriptor.fingerprint());
        out["cases"][i]["tags"] = serde_json::json!(tags);
        out["cases"][i]["metadata"] = serde_json::json!(caps.metadata);
        out["cases"][i]["service_entry_body"] =
            serde_json::json!(String::from_utf8(entry.encode_body()).unwrap());
    }
    println!("VECTORS {}", serde_json::to_string(&out).unwrap());
    println!(
        "STABLE {:?}",
        ServiceDescriptor::new()
            .with_output_schema(r#"{"type":"object","properties":{"summary":{"type":"string"}}}"#)
            .with_input_schema(r#"{"type":"string"}"#)
            .with_codec("json")
            .with_contract("2")
            .fingerprint()
    );
}
