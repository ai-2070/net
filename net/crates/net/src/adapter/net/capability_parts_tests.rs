//! Unit witnesses for the capability-part plane (slice 4 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`):
//! the pre-verification dedup and budget, the relay part cache, the
//! repair client's timing and source order, and the store feed. The
//! end-to-end witnesses over real UDP are `tests/capability_entry_parts.rs`.

use std::collections::BTreeMap;

use net_wire::cap_part::{
    encode_records_part, encode_refresh_part, EntryRecord, PartHeader, PartRange, RevisionId,
};

use super::*;
use crate::adapter::net::behavior::capability::ToolCapability;
use crate::adapter::net::behavior::capability_entry::{NodeBody, ToolBody};
use crate::adapter::net::behavior::fold::capability_bridge::{
    capability_set_completeness, synthesize_capability_set_if_known,
};
use crate::adapter::net::identity::EntityKeypair;

fn at(mono_ms: u64) -> Now {
    Now {
        mono_ms,
        unix_ms: unix_ms(),
    }
}

fn new_fold() -> Fold<CapabilityFold> {
    Fold::with_sweep_interval(Duration::ZERO)
}

/// An era within the receiver's future-skew allowance.
fn era() -> u64 {
    unix_ms()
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

fn sign(kp: &EntityKeypair, unsigned: net_wire::cap_part::UnsignedPart) -> Vec<u8> {
    unsigned.sign_with(|message| kp.sign(message).to_bytes())
}

fn records_part(kp: &EntityKeypair, header: &PartHeader, entries: &[CapabilityEntry]) -> Vec<u8> {
    let bodies: Vec<Vec<u8>> = entries.iter().map(CapabilityEntry::encode_body).collect();
    let records: Vec<EntryRecord<'_>> = entries
        .iter()
        .zip(&bodies)
        .map(|(entry, body)| EntryRecord::upsert(entry.kind, &entry.id, body))
        .collect();
    sign(kp, encode_records_part(header, &records).expect("encode"))
}

fn refresh_part(kp: &EntityKeypair, header: &PartHeader) -> Vec<u8> {
    sign(kp, encode_refresh_part(header).expect("encode"))
}

#[test]
fn the_dedup_forgets_one_origin_and_keeps_its_bound() {
    let mut dedup = Dedup::default();
    for origin in 1..=3 {
        for part in 0..10 {
            dedup.insert(key(origin, 0, part));
        }
    }
    dedup.forget_origin(2);
    assert!(dedup.contains(&key(1, 0, 4)));
    assert!(!dedup.contains(&key(2, 0, 4)));
    assert!(dedup.contains(&key(3, 0, 4)));

    // Seen again after being forgotten: the older record of the same part
    // leaving the window does not take the newer one with it.
    dedup.insert(key(2, 0, 4));
    for n in 0..PART_DEDUP_CAPACITY as u32 - 1 {
        dedup.insert(key(9, n >> 16, n as u16));
    }
    assert_eq!(dedup.order.len(), PART_DEDUP_CAPACITY);
    assert!(dedup.contains(&key(2, 0, 4)), "the newer record stands");
    assert!(!dedup.contains(&key(1, 0, 4)), "left the window");
    assert!(!dedup.seen.contains_key(&3), "an empty origin is dropped");
    assert!(dedup.contains(&key(9, 1, 7)));
}

/// An origin that went away for good leaves no per-origin state behind.
#[test]
fn a_departed_origin_leaves_the_per_origin_sets() {
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let kp = EntityKeypair::generate();
    let origin = kp.entity_id().node_id();
    let bytes = records_part(&kp, &header(&kp, era(), 0, 0, 1), &[node_entry()]);
    feed(&parts, origin, &bytes, at(0)).expect("taken");
    parts.housekeeping(at(0), &fold, &no_session, true);
    parts.on_origin_failed(origin);
    parts.housekeeping(
        Now {
            mono_ms: 2_000,
            unix_ms: unix_ms() + 2_000,
        },
        &fold,
        &no_session,
        true,
    );
    {
        let inner = parts.inner.lock();
        assert!(inner.direct_origins.contains(&origin), "still held");
        assert!(inner.awaiting_revival.contains(&origin), "still held");
    }

    // Past the entries' expiry (300 s), over a few passes.
    for secs in 400..404u64 {
        let now = Now {
            mono_ms: secs * 1_000,
            unix_ms: unix_ms() + secs * 1_000,
        };
        parts.housekeeping(now, &fold, &no_session, true);
    }
    let inner = parts.inner.lock();
    assert!(inner.direct_origins.is_empty());
    assert!(inner.awaiting_revival.is_empty());
}

/// Sources come from the stream's own era, the revision asked about first
/// and the others by revision, whatever else the node has heard.
#[test]
fn the_sources_of_a_revision_are_its_own_streams_and_eras() {
    let (a, b) = (EntityKeypair::generate(), EntityKeypair::generate());
    let stream = |kp: &EntityKeypair| StreamId {
        origin: kp.entity_id().node_id(),
        scope: 0,
    };
    let mut repair = RepairClient::default();
    let mut note = |kp: &EntityKeypair, era: u64, revision: u32, from: u64| {
        repair.note_taken(stream(kp), &header(kp, era, revision, 0, 1), from, 0);
    };
    note(&a, 2, 5, 15);
    note(&a, 2, 3, 13);
    note(&a, 2, 4, 14);
    note(&a, 2, 4, 13);
    note(&a, 1, 4, 99); // another era
    note(&a, 3, 4, 98); // another era
    note(&b, 2, 4, 97); // another origin

    let sources =
        |key: RevisionKey, waiter: u64| repair.pull_sources(key, waiter, &no_session, &[]);
    assert_eq!(sources((stream(&a), 2, 4), 0), [14, 13, 15]);
    assert_eq!(
        sources((stream(&a), 2, 4), 14),
        [13, 15],
        "never the waiter"
    );
    assert_eq!(sources((stream(&a), 2, 9), 0), [13, 14, 15]);
    assert_eq!(sources((stream(&a), 7, 4), 0), [0u64; 0]);
    assert_eq!(sources((stream(&b), 2, 4), 0), [97]);
}

/// What the handler does with a part short of the mesh: admit, verify,
/// ingest. `None` when it was not admitted.
fn feed(parts: &CapabilityParts, from: u64, bytes: &[u8], now: Now) -> Option<Ingest> {
    let part = Part::decode(bytes).expect("decode");
    let entity = EntityId::from_bytes(part.header.entity_id);
    let origin = entity.node_id();
    if !parts.in_bounds(&part.header) {
        return None;
    }
    let key = PartKey::of(origin, &part.header, part.is_refresh());
    if parts.admit(from, &key, now) != Admit::Verify {
        return None;
    }
    entity
        .verify_bytes(&part.signing_message(), &part.signature())
        .expect("verifies");
    #[allow(clippy::let_unit_value)]
    let tenant: Tenant = Default::default();
    Some(parts.ingest(from, origin, &entity, &part, now, None, tenant))
}

fn key(origin: u64, revision: u32, part_number: u16) -> PartKey {
    PartKey {
        origin,
        scope: 0,
        era: 1,
        revision,
        part_number,
        refresh_expiry: None,
    }
}

fn no_session(_: u64) -> bool {
    false
}

#[test]
fn the_verification_budget_admits_its_rate_then_drops_before_verifying() {
    let parts = CapabilityParts::new();
    for i in 0..2_000u16 {
        assert_eq!(parts.admit(7, &key(1, 0, i), at(0)), Admit::Verify);
    }
    // The 2,001st within the same second is dropped unverified.
    assert_eq!(parts.admit(7, &key(1, 1, 0), at(0)), Admit::OverBudget);
    // The budget is per session.
    assert_eq!(parts.admit(8, &key(1, 1, 0), at(0)), Admit::Verify);
    // Half a second refills half the budget, and no more.
    for i in 0..1_000u16 {
        assert_eq!(parts.admit(7, &key(1, 2, i), at(500)), Admit::Verify);
    }
    assert_eq!(parts.admit(7, &key(1, 3, 0), at(500)), Admit::OverBudget);
    let stats = parts.stats();
    assert_eq!(stats.verifications, 3_001);
    assert_eq!(stats.parts_over_verify_budget, 2);
}

#[test]
fn a_verified_part_is_dropped_before_verification_the_next_time() {
    let kp = EntityKeypair::generate();
    let parts = CapabilityParts::new();
    let bytes = records_part(&kp, &header(&kp, era(), 0, 0, 1), &[node_entry()]);
    assert!(feed(&parts, 7, &bytes, at(0)).is_some());
    // Another peer delivering the same part: no second verification, so
    // no second forward either.
    assert!(feed(&parts, 8, &bytes, at(1)).is_none());
    let stats = parts.stats();
    assert_eq!(stats.verifications, 1);
    assert_eq!(stats.parts_duplicate, 1);
}

#[test]
fn a_refresh_is_keyed_apart_from_part_zero() {
    let kp = EntityKeypair::generate();
    let parts = CapabilityParts::new();
    let era = era();
    let part0 = records_part(&kp, &header(&kp, era, 0, 0, 2), &[node_entry()]);
    assert!(feed(&parts, 7, &part0, at(0)).is_some());
    // A refresh names part 0 of the same (era, revision): it is not a
    // duplicate of the real part 0.
    let mut refresh_header = header(&kp, era, 0, 0, 2);
    refresh_header.expiry += 10;
    let refresh = refresh_part(&kp, &refresh_header);
    let ingest = feed(&parts, 7, &refresh, at(1)).expect("a refresh is admitted");
    assert_eq!(ingest.verdict, PartVerdict::Accepted);
    // The same refresh again is.
    assert!(feed(&parts, 7, &refresh, at(2)).is_none());
    // The next keep-alive (a later expiry) is not.
    refresh_header.expiry += 10;
    assert!(feed(&parts, 7, &refresh_part(&kp, &refresh_header), at(3)).is_some());
}

#[test]
fn entries_reach_the_fold_through_the_store_and_the_origin_then_speaks_parts() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    assert!(!parts.speaks_parts(origin));
    let bytes = records_part(
        &kp,
        &header(&kp, era(), 0, 0, 1),
        &[node_entry(), tool_entry("summarize")],
    );
    let ingest = feed(&parts, origin, &bytes, at(0)).expect("admitted");
    assert!(ingest.forward);
    assert!(ingest.store_changed);
    assert!(parts.speaks_parts(origin));
    let pass = parts.housekeeping(at(1), &fold, &no_session, false);
    assert!(pass.rebuilt);
    assert_eq!(pass.changed_origins, vec![origin]);
    let caps = synthesize_capability_set_if_known(&fold, origin).expect("installed");
    assert!(caps
        .tags
        .iter()
        .any(|t| t.to_string() == "ai-tool:summarize"));
    assert_eq!(capability_set_completeness(&fold, origin), Some(true));
    assert_eq!(parts.entry_count(origin), 2);
}

#[test]
fn a_refresh_extends_the_store_so_the_union_outlives_its_first_expiry() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let era = era();
    let first = header(&kp, era, 0, 0, 1);
    feed(
        &parts,
        origin,
        &records_part(&kp, &first, &[node_entry()]),
        at(0),
    );
    parts.housekeeping(at(1), &fold, &no_session, false);
    let mut refresh = first;
    refresh.expiry += 600;
    let ingest = feed(&parts, origin, &refresh_part(&kp, &refresh), at(2)).expect("admitted");
    assert!(ingest.store_changed, "the store's entries were extended");
    let inner = parts.inner.lock();
    let assertion = inner
        .store
        .assertion(origin, EntryKind::NODE, "")
        .expect("held");
    assert_eq!(assertion.expiry, u64::from(refresh.expiry));
}

#[test]
fn an_over_cap_heat_entry_is_refused_whole() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts = CapabilityParts::new();
    let heat: Vec<String> = (0..=MAX_BLOB_HEAT_TAGS_PER_ANNOUNCE)
        .map(|i| format!("heat:blob:{i:064x}=0.5"))
        .collect();
    let entry = CapabilityEntry::tags("heat", heat);
    let body = entry.encode_body();
    // Too large for one part: send it as slices.
    let record = EntryRecord::upsert(entry.kind, &entry.id, &body);
    let packed = net_wire::cap_part::pack_records(0, &[record]).expect("pack");
    let count = packed.len() as u16;
    let era = era();
    for (i, payload) in packed.iter().enumerate() {
        let bytes = sign(
            &kp,
            payload
                .encode(&header(&kp, era, 0, i as u16, count))
                .expect("encode"),
        );
        feed(&parts, origin, &bytes, at(i as u64));
    }
    let stats = parts.stats();
    assert_eq!(stats.entries_refused, 1);
    assert_eq!(parts.entry_count(origin), 0);
}

#[test]
fn the_relay_cache_answers_a_want_and_names_what_it_holds_otherwise() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts = CapabilityParts::new();
    let era = era();
    for i in 0..3u16 {
        let bytes = records_part(
            &kp,
            &header(&kp, era, 0, i, 3),
            &[tool_entry(&format!("t{i}"))],
        );
        feed(&parts, origin, &bytes, at(u64::from(i)));
    }
    let target = RevisionId {
        origin,
        scope: 0,
        era,
        revision: 0,
    };
    let want = Want::new(target, vec![PartRange::single(1)]).expect("want");
    match parts.serve(9, &want, at(10), &|_| true, &no_session).0 {
        Served::Parts(answer) => {
            assert_eq!(answer.len(), 1);
            let part = Part::decode(&answer[0]).expect("decode");
            assert_eq!(part.header.part_number, 1);
            assert_eq!(part.header.hop_count, 1, "served as a forward");
        }
        other => panic!("expected the part, got {other:?}"),
    }
    let newer = Want::new(
        RevisionId {
            era: era + 1,
            ..target
        },
        vec![PartRange::single(0)],
    )
    .expect("want");
    match parts.serve(9, &newer, at(11), &|_| true, &no_session).0 {
        Served::NotHeld(not_held) => {
            assert_eq!((not_held.held_era, not_held.held_revision), (era, 0));
        }
        other => panic!("expected NotHeld, got {other:?}"),
    }
    let unknown = Want::new(
        RevisionId {
            origin: 42,
            ..target
        },
        vec![PartRange::single(0)],
    )
    .expect("want");
    match parts.serve(9, &unknown, at(12), &|_| true, &no_session).0 {
        Served::NotHeld(not_held) => {
            assert_eq!((not_held.held_era, not_held.held_revision), (0, 0));
        }
        other => panic!("expected NotHeld, got {other:?}"),
    }
    let stats = parts.stats();
    assert_eq!(stats.parts_served, 1);
    assert_eq!(stats.not_held_sent, 2);
}

#[test]
fn the_serve_budget_bounds_what_one_peer_can_draw() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts =
        CapabilityParts::with_budgets(PART_VERIFY_BUDGET_PER_SEC, 4, RELAY_PART_CACHE_BYTES);
    let era = era();
    for i in 0..8u16 {
        let bytes = records_part(
            &kp,
            &header(&kp, era, 0, i, 8),
            &[tool_entry(&format!("t{i}"))],
        );
        feed(&parts, origin, &bytes, at(u64::from(i)));
    }
    let want = Want::new(
        RevisionId {
            origin,
            scope: 0,
            era,
            revision: 0,
        },
        vec![PartRange::new(0, 7)],
    )
    .expect("want");
    let Served::Parts(answer) = parts.serve(9, &want, at(20), &|_| true, &no_session).0 else {
        panic!("expected parts");
    };
    assert_eq!(answer.len(), 4, "four tokens a second");
    assert!(matches!(
        parts.serve(9, &want, at(21), &|_| true, &no_session).0,
        Served::Nothing
    ));
    // Another peer has its own bucket.
    assert!(matches!(
        parts.serve(10, &want, at(21), &|_| true, &no_session).0,
        Served::Parts(_)
    ));
    assert_eq!(parts.stats().serve_over_budget, 4 + 8 + 4);
}

#[test]
fn the_relay_cache_keeps_one_era_and_evicts_the_least_recently_used_origin() {
    let a = EntityKeypair::generate();
    let b = EntityKeypair::generate();
    let era = era();
    let part_a = records_part(&a, &header(&a, era, 0, 0, 1), &[tool_entry("a")]);
    let part_a2 = records_part(&a, &header(&a, era + 1, 0, 0, 1), &[tool_entry("a2")]);
    let big: Vec<CapabilityEntry> = (0..4)
        .map(|i| tool_entry(&format!("b-tool-{i:04}")))
        .collect();
    let part_b = records_part(&b, &header(&b, era, 0, 0, 1), &big);
    // Room for either origin's part, not both.
    let budget = part_a2.len() + part_b.len() + 2 * CACHED_PART_OVERHEAD - 1;
    let parts = CapabilityParts::with_budgets(PART_VERIFY_BUDGET_PER_SEC, 256, budget);
    feed(&parts, a.node_id(), &part_a, at(0));
    assert_eq!(parts.stats().cache_streams, 1);
    // A newer era replaces the stream's cached parts.
    feed(&parts, a.node_id(), &part_a2, at(1));
    {
        let inner = parts.inner.lock();
        let held = inner
            .cache
            .streams
            .get(&StreamId {
                origin: a.node_id(),
                scope: 0,
            })
            .expect("cached");
        assert_eq!(held.era, era + 1);
        assert_eq!(held.revisions.values().map(BTreeMap::len).sum::<usize>(), 1);
    }
    // Another origin's part pushes the cache over its budget: the least
    // recently used origin (a) goes.
    feed(&parts, b.node_id(), &part_b, at(2));
    let stats = parts.stats();
    assert_eq!(stats.cache_evictions, 1);
    assert_eq!(stats.cache_streams, 1);
    let inner = parts.inner.lock();
    assert!(inner.cache.streams.contains_key(&StreamId {
        origin: b.node_id(),
        scope: 0
    }));
}

/// Three parts of revision 0; parts 0 and 2 arrive (from peers 11 and 12)
/// at t = 1,000 ms; part 1 is lost.
fn one_part_lost(kp: &EntityKeypair, parts: &CapabilityParts) -> u64 {
    let era = era();
    let p0 = records_part(kp, &header(kp, era, 0, 0, 3), &[node_entry()]);
    let p2 = records_part(kp, &header(kp, era, 0, 2, 3), &[tool_entry("t2")]);
    feed(parts, 11, &p0, at(1_000));
    feed(parts, 12, &p2, at(1_000));
    era
}

#[test]
fn the_repair_client_waits_for_quiet_then_asks_each_source_in_order() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let era = one_part_lost(&kp, &parts);
    let has_origin = |node: u64| node == origin;
    // Within the quiet period: nothing.
    assert!(parts
        .housekeeping(at(1_400), &fold, &has_origin, false)
        .wants
        .is_empty());
    // After it: one Want, to the peer that delivered parts of the
    // revision first, naming exactly the lost part.
    let wants = parts
        .housekeeping(at(1_500), &fold, &has_origin, false)
        .wants;
    assert_eq!(wants.len(), 1);
    let (peer, want) = &wants[0];
    assert_eq!(*peer, 11);
    assert_eq!(want.target.era, era);
    assert_eq!(want.ranges, vec![PartRange::single(1)]);
    // `NotHeld` moves to the next source at once: the other deliverer,
    // then the origin (a session peer).
    let target = want.target;
    let not_held = |held_era| NotHeld {
        target,
        held_era,
        held_revision: 0,
    };
    parts.note_not_held(11, &not_held(era), at(1_510));
    let wants = parts
        .housekeeping(at(1_520), &fold, &has_origin, false)
        .wants;
    assert_eq!(wants.iter().map(|(p, _)| *p).collect::<Vec<_>>(), vec![12]);
    parts.note_not_held(12, &not_held(era), at(1_530));
    let wants = parts
        .housekeeping(at(1_540), &fold, &has_origin, false)
        .wants;
    assert_eq!(
        wants.iter().map(|(p, _)| *p).collect::<Vec<_>>(),
        vec![origin]
    );
    // Every source said NotHeld: give up — until the slow retry (slice 8),
    // 5 s later, which asks every source again from the first.
    parts.note_not_held(origin, &not_held(era), at(1_550));
    assert!(parts
        .housekeeping(at(1_560), &fold, &has_origin, false)
        .wants
        .is_empty());
    assert!(parts
        .housekeeping(at(6_500), &fold, &has_origin, false)
        .wants
        .is_empty());
    let wants = parts
        .housekeeping(at(6_600), &fold, &has_origin, false)
        .wants;
    assert_eq!(wants.iter().map(|(p, _)| *p).collect::<Vec<_>>(), vec![11]);
    // A refresh from the origin (the next keep-alive) starts a new round
    // after its quiet period, whatever the rounds were doing.
    let mut refresh = header(&kp, era, 0, 0, 3);
    refresh.expiry += 60;
    feed(&parts, origin, &refresh_part(&kp, &refresh), at(31_000));
    assert!(parts
        .housekeeping(at(31_100), &fold, &has_origin, false)
        .wants
        .is_empty());
    let wants = parts
        .housekeeping(at(31_500), &fold, &has_origin, false)
        .wants;
    assert_eq!(wants.iter().map(|(p, _)| *p).collect::<Vec<_>>(), vec![11]);
}

/// Contact is lost for longer than a TTL: revision 0 expires, revision 1
/// still stands. The origin reads incomplete, and nobody is asked. The next
/// refresh makes that one repair: a `Want` for revision 0 alone, whose answer
/// is not dropped as seen before.
///
/// Inverse: ask as soon as something expires, and every peer of an origin
/// that died asks for what nobody has any more.
#[test]
fn what_expired_costs_one_want_once_the_origin_is_heard_of_again() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let (era, start) = (era(), unix_ms());
    let after = |ms: u64| Now {
        mono_ms: ms,
        unix_ms: start + ms,
    };
    let part = |revision, entry, longer| {
        let mut header = header(&kp, era, revision, 0, 1);
        header.expiry += longer;
        records_part(&kp, &header, &[entry])
    };
    feed(&parts, 11, &part(0, node_entry(), 0), after(0));
    feed(&parts, 11, &part(1, tool_entry("t"), 60), after(0));
    let pass = |ms| {
        parts
            .housekeeping(after(ms), &fold, &no_session, false)
            .wants
    };
    for ms in (310_000..330_000).step_by(500) {
        assert!(pass(ms).is_empty(), "nobody is asked at {ms}");
    }
    assert_eq!(parts.entry_count(origin), 1);

    let mut refresh = header(&kp, era, 1, 0, 1);
    refresh.expiry += 330;
    feed(&parts, 11, &refresh_part(&kp, &refresh), after(330_000));
    assert!(pass(330_100).is_empty(), "within the quiet period");
    let wants = pass(330_600);
    assert_eq!(wants.len(), 1);
    assert_eq!(wants[0].0, 11);
    assert_eq!(wants[0].1.target.revision, 0);
    assert_eq!(wants[0].1.ranges, vec![PartRange::single(0)]);
    let answer = feed(&parts, 11, &part(0, node_entry(), 330), after(330_700));
    assert_eq!(answer.expect("taken").verdict, PartVerdict::Accepted);
    assert_eq!(parts.entry_count(origin), 2);
    assert!((331_000..345_000)
        .step_by(500)
        .all(|ms| pass(ms).is_empty()));
}

/// Slice 8 changed the end of the rounds: once the window from the first
/// round has passed with the part still missing, the revision is asked
/// for again by a SLOW retry — 5 s, then 10 s, 20 s, capped at 30 s, while
/// the stream stays quiet — not only after the stream's next part or
/// refresh (up to a whole keep-alive, 150 s).
///
/// Inverse: no slow retry — nothing after the window until a refresh.
#[test]
fn the_repair_client_backs_off_to_the_window_then_retries_slowly() {
    let kp = EntityKeypair::generate();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    one_part_lost(&kp, &parts);
    let mut rounds = Vec::new();
    let mut t = 1_000;
    while t <= 60_000 {
        for (peer, _) in parts.housekeeping(at(t), &fold, &no_session, false).wants {
            rounds.push((t, peer));
        }
        t += 50;
    }
    // Rounds at 1.5 s, then backing off (1 s, 2 s, ...), alternating the
    // two deliverers. The next round would be due at 8.5 s, past the 5 s
    // window from the first: they give up there, and retry slowly — 5 s
    // later (13.5 s) a new cycle of three rounds, giving up at 20.5 s;
    // 10 s later (30.5 s) another, giving up at 37.5 s; 20 s later
    // (57.5 s) another.
    let times: Vec<u64> = rounds.iter().map(|(t, _)| *t).collect();
    assert_eq!(
        times,
        vec![1_500, 2_500, 4_500, 13_500, 14_500, 16_500, 30_500, 31_500, 33_500, 57_500, 58_500],
        "{rounds:?}"
    );
    assert_eq!(
        rounds.iter().take(3).map(|(_, p)| *p).collect::<Vec<_>>(),
        vec![11, 12, 11]
    );
    // The answer lands: nothing more to ask, and the state is dropped.
    let p1 = records_part(
        &kp,
        &header(&kp, era_of(&parts, kp.node_id()), 0, 1, 3),
        &[tool_entry("t1")],
    );
    let ingest = feed(&parts, 11, &p1, at(60_100)).expect("a re-requested part is admitted");
    assert_eq!(ingest.verdict, PartVerdict::Accepted);
    assert!(parts
        .housekeeping(at(61_000), &fold, &no_session, false)
        .wants
        .is_empty());
    assert!(parts.inner.lock().repair.repairs.is_empty());
}

fn era_of(parts: &CapabilityParts, origin: u64) -> u64 {
    parts
        .inner
        .lock()
        .receiver
        .era(StreamId { origin, scope: 0 })
        .expect("known")
        .0
}

#[test]
fn a_part_marked_missing_again_is_admitted_when_asked_for() {
    let kp = EntityKeypair::generate();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let era = era();
    // One entry of three slices; slices 0 and 1 arrive, slice 2 is lost.
    let entry = CapabilityEntry::meta("notes", "x".repeat(2_500));
    let body = entry.encode_body();
    let record = EntryRecord::upsert(entry.kind, &entry.id, &body);
    let packed = net_wire::cap_part::pack_records(0, &[record]).expect("pack");
    assert_eq!(packed.len(), 3);
    let slices: Vec<Vec<u8>> = packed
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            sign(
                &kp,
                payload
                    .encode(&header(&kp, era, 0, i as u16, 3))
                    .expect("encode"),
            )
        })
        .collect();
    feed(&parts, 11, &slices[0], at(0)).expect("admitted");
    feed(&parts, 11, &slices[1], at(0)).expect("admitted");
    // Held: a copy is dropped before verification.
    assert!(feed(&parts, 13, &slices[0], at(10)).is_none());
    // The multi-part window passes: the partial expires without a trace
    // and its parts are missing again, so the Want names all three...
    let wants = parts
        .housekeeping(at(6_000), &fold, &no_session, false)
        .wants;
    assert_eq!(wants.len(), 1);
    assert_eq!(wants[0].1.ranges, vec![PartRange::new(0, 2)]);
    // ...and the answers are not dropped as duplicates of the parts this
    // node held before.
    for slice in &slices {
        let ingest = feed(&parts, 11, slice, at(6_100)).expect("an asked-for part is admitted");
        assert_eq!(ingest.verdict, PartVerdict::Accepted);
    }
    assert_eq!(parts.entry_count(kp.node_id()), 1);
}

#[test]
fn replay_sends_every_cached_part_or_one_beacon_per_stream_never_the_peers_own() {
    let a = EntityKeypair::generate();
    let b = EntityKeypair::generate();
    let parts = CapabilityParts::new();
    let era = era();
    for i in 0..3u16 {
        let bytes = records_part(
            &a,
            &header(&a, era, 0, i, 3),
            &[tool_entry(&format!("a{i}"))],
        );
        feed(&parts, a.node_id(), &bytes, at(u64::from(i)));
    }
    let mut refresh = header(&a, era, 0, 0, 3);
    refresh.expiry += 30;
    feed(&parts, a.node_id(), &refresh_part(&a, &refresh), at(5));
    let b_part = records_part(&b, &header(&b, era, 0, 0, 1), &[tool_entry("b")]);
    feed(&parts, b.node_id(), &b_part, at(6));

    let full = parts
        .replay_for(99, false, &|_| true, &|_| true, &no_session)
        .0;
    assert_eq!(
        full.len(),
        3 + 1 + 1,
        "a's three parts and refresh, b's part"
    );
    assert!(full.iter().all(|p| p[0] == 1), "replayed as forwards");
    // Never echo a peer's own parts back to it.
    let to_b = parts
        .replay_for(b.node_id(), false, &|_| true, &|_| true, &no_session)
        .0;
    assert_eq!(to_b.len(), 4);
    let beacons = parts
        .replay_for(99, true, &|_| true, &|_| true, &no_session)
        .0;
    assert_eq!(beacons.len(), 2);
    let a_beacon = beacons
        .iter()
        .map(|p| Part::decode(p).expect("decode"))
        .find(|p| p.header.entity_id == a.entity_id().0)
        .expect("a's beacon");
    assert!(a_beacon.is_refresh(), "the latest refresh is the beacon");
    // A tenant filter that refuses everything sends nothing.
    assert!(parts
        .replay_for(99, false, &|_| true, &|_| false, &no_session)
        .0
        .is_empty());
}

/// Slice 8: a repair round asks one source for no more parts than that
/// source's serve budget ([`REPAIR_SERVE_BUDGET_PER_SEC`]) answers — it
/// answers past it with nothing at all, and a revision whose answers never
/// come waited out a whole keep-alive. A revision 600 parts short asks for
/// 256 in its first round and the rest as the budget refills, without
/// spending its rounds' back-off on asks the source would drop.
///
/// Inverse: ask for every missing part at once — the first round names
/// all 599.
#[test]
fn a_round_asks_a_source_for_no_more_than_its_serve_budget() {
    let kp = EntityKeypair::generate();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let era = era();
    // Revision 0 has 600 parts; only part 0 arrived (from peer 11).
    let p0 = records_part(&kp, &header(&kp, era, 0, 0, 600), &[node_entry()]);
    feed(&parts, 11, &p0, at(1_000));
    let asked =
        |wants: &[(u64, Want)]| -> usize { wants.iter().map(|(_, w)| w.part_total()).sum() };
    let first = parts
        .housekeeping(at(1_500), &fold, &no_session, false)
        .wants;
    assert!(first.iter().all(|(p, _)| *p == 11));
    assert_eq!(
        asked(&first),
        REPAIR_SERVE_BUDGET_PER_SEC as usize,
        "one second's serve budget, not all 599: {first:?}"
    );
    // Half a second later the mirror bucket holds half a second's worth:
    // the rest of the revision is asked for as it refills, not after a
    // back-off.
    let second = parts
        .housekeeping(at(2_000), &fold, &no_session, false)
        .wants;
    assert_eq!(asked(&second), REPAIR_SERVE_BUDGET_PER_SEC as usize / 2);
    let mut total = asked(&first) + asked(&second);
    let mut t = 2_000;
    while total < 599 && t < 4_000 {
        t += 50;
        total += asked(&parts.housekeeping(at(t), &fold, &no_session, false).wants);
    }
    assert_eq!(total, 599, "every missing part asked for once");
    assert!(t <= 3_400, "at the serve budget's pace: done at {t} ms");
}

// ─────────────── review of #1615: what junk parts may cost ───────────────

/// A part no native receiver would track — another scope (org-scoped
/// entries are slice 11's, inside `0x0C04`), a revision past
/// `max_revisions`, a part count past `max_parts_per_stream` — is
/// refused before its signature is checked, so it costs no verification
/// and is never forwarded.
#[test]
fn a_part_out_of_bounds_is_refused_before_verifying() {
    let parts = CapabilityParts::new();
    let kp = EntityKeypair::generate();
    let ok = header(&kp, era(), 0, 0, 1);
    assert!(parts.in_bounds(&ok));
    let scoped = PartHeader { scope: 7, ..ok };
    let late = PartHeader {
        revision: ReceiverProfile::NATIVE.max_revisions,
        ..ok
    };
    let wide = PartHeader {
        part_count: u16::MAX,
        ..ok
    };
    for header in [scoped, late, wide] {
        assert!(!parts.in_bounds(&header));
        let bytes = refresh_part(&kp, &header);
        assert!(feed(&parts, 7, &bytes, at(0)).is_none());
    }
    let stats = parts.stats();
    assert_eq!(stats.parts_out_of_bounds, 6);
    assert_eq!(stats.verifications, 0, "refused before any verification");
    assert_eq!(stats.parts_forwarded + stats.parts_accepted, 0);
}

/// A part claiming to live forever is held, in the relay cache and as a
/// parts speaker, only to the receiver's maximum TTL.
#[test]
fn a_far_future_expiry_is_held_only_to_the_maximum_ttl() {
    let parts = CapabilityParts::new();
    let kp = EntityKeypair::generate();
    let forever = PartHeader {
        expiry: u32::MAX,
        ..header(&kp, era(), 0, 0, 1)
    };
    let bytes = refresh_part(&kp, &forever);
    let now = at(0);
    feed(&parts, 7, &bytes, now).expect("admitted");
    let clamped = (now.unix_ms / 1_000) as u32 + ReceiverProfile::NATIVE.max_ttl_secs;
    let inner = parts.inner.lock();
    let origin = kp.entity_id().node_id();
    assert_eq!(inner.parts_origins.get(&origin), Some(&clamped));
    let stream = StreamId { origin, scope: 0 };
    assert_eq!(
        inner.cache.streams.get(&stream).map(|s| s.expiry),
        Some(clamped)
    );
}

/// The review's tick: many incomplete junk streams. The repair client
/// builds `Want`s for none of them while they are in their quiet period,
/// nor once its source has no room — only for a revision that is due,
/// from a source with room. The peer that delivered the junk refreshes
/// is their source (review after v0.48: a refresh's deliverer is asked
/// too), so the junk costs that peer's serve budget and no more.
#[test]
fn the_repair_client_builds_wants_only_for_revisions_that_are_due() {
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let mut origins = Vec::new();
    for _ in 0..50 {
        let kp = EntityKeypair::generate();
        let junk = header(&kp, era(), 10, 0, 1_000);
        feed(&parts, 7, &refresh_part(&kp, &junk), at(0)).expect("admitted");
        origins.push(kp.entity_id().node_id());
    }
    let built = |parts: &CapabilityParts| parts.inner.lock().repair.revisions_wanted;

    // Quiet: nothing is due.
    let pass = parts.housekeeping(at(100), &fold, &no_session, false);
    assert!(pass.wants.is_empty());
    assert_eq!(
        built(&parts),
        0,
        "no Want built for a stream in its quiet period"
    );

    // Past the quiet period, the refreshes' deliverer is asked, within its
    // serve budget; the next tick builds nothing more.
    let pass = parts.housekeeping(at(600), &fold, &no_session, false);
    assert!(pass.wants.iter().all(|(peer, _)| *peer == 7));
    let asked: usize = pass.wants.iter().map(|(_, want)| want.part_total()).sum();
    assert_eq!(
        asked, REPAIR_SERVE_BUDGET_PER_SEC as usize,
        "its budget, no more"
    );
    let after = built(&parts);
    let pass = parts.housekeeping(at(601), &fold, &no_session, false);
    assert!(pass.wants.is_empty());
    assert_eq!(built(&parts), after, "no Want built without room to ask");

    // With the origins as sources, revisions are due and asked for —
    // within each source's serve budget.
    let has = |node: u64| origins.contains(&node);
    let pass = parts.housekeeping(at(40_000), &fold, &has, false);
    assert!(!pass.wants.is_empty());
    let first = built(&parts);
    assert!(first > 0);
    // Each source's budget is spent: the next tick builds nothing more.
    let pass = parts.housekeeping(at(40_001), &fold, &has, false);
    assert!(pass.wants.is_empty());
    assert_eq!(built(&parts), first, "no Want built without room to ask");
}

/// Audit issue 67: a pass costs what changed, not what is held. The repair
/// client looks at incomplete streams alone, and only the origins whose
/// union was rebuilt have their ownership rechecked.
#[test]
fn a_pass_looks_only_at_what_is_incomplete_or_changed() {
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let keys: Vec<EntityKeypair> = (0..20).map(|_| EntityKeypair::generate()).collect();
    let era = era();
    for kp in &keys {
        let bytes = records_part(kp, &header(kp, era, 0, 0, 1), &[node_entry()]);
        feed(&parts, 7, &bytes, at(0)).expect("taken");
    }
    let lossy = EntityKeypair::generate();
    one_part_lost(&lossy, &parts);
    let id = |kp: &EntityKeypair| kp.entity_id().node_id();
    let pass = parts.housekeeping(at(1_010), &fold, &no_session, false);
    assert_eq!(pass.changed_origins.len(), 21);

    let planned = |parts: &CapabilityParts| parts.inner.lock().repair.streams_planned;
    let before = planned(&parts);
    let pass = parts.housekeeping(at(1_600), &fold, &no_session, false);
    assert_eq!(planned(&parts) - before, 1, "only the incomplete stream");
    let asked = |(_, want): &(u64, Want)| want.target.origin == id(&lossy);
    assert!(!pass.wants.is_empty() && pass.wants.iter().all(asked));

    // A keep-alive from one origin renews that one alone, in place.
    let mut renewed = header(&keys[3], era, 0, 0, 1);
    renewed.expiry += 60;
    feed(&parts, 7, &refresh_part(&keys[3], &renewed), at(9_000)).expect("taken");
    let counters = |parts: &CapabilityParts| parts.inner.lock().store.counters();
    let before = counters(&parts);
    let pass = parts.housekeeping(at(9_010), &fold, &no_session, false);
    assert!(pass.rebuilt, "consumers of the union hear of the renewal");
    let after = counters(&parts);
    assert_eq!(after.renewals - before.renewals, 1);
    assert_eq!(after.rebuilds, before.rebuilds);
}

/// The review's leak: anchor A caches leaf L's era confined to tenant T
/// (L was A's session peer). L moves on, restarts, and its new era
/// reaches A through a relay, where no tenant resolves. The new era keeps
/// T's confinement: it is replayed and served to T's sessions only, never
/// to tenant U's. A new era from a resolved tenant takes that one.
#[test]
fn a_new_era_keeps_the_tenant_its_stream_was_confined_to() {
    const T: u32 = 7;
    const U: u32 = 9;
    let mut cache: PartCache<Option<u32>> = PartCache::new(RELAY_PART_CACHE_BYTES);
    let kp = EntityKeypair::generate();
    let stream = StreamId {
        origin: kp.entity_id().node_id(),
        scope: 0,
    };
    let first = header(&kp, era(), 0, 0, 1);
    let bytes = records_part(&kp, &first, &[node_entry()]);
    cache.insert(stream, &first, first.expiry, false, &bytes, Some(T));

    let next = header(&kp, era() + 1, 0, 0, 1);
    let bytes = records_part(&kp, &next, &[node_entry()]);
    cache.insert(stream, &next, next.expiry, false, &bytes, None);
    let held = cache.streams.get(&stream).expect("held");
    assert_eq!(held.era, next.era, "the new era replaced the old");
    assert_eq!(held.tenant, Some(T), "and kept its confinement");

    let reaches =
        |tenant: u32| move |held: &Option<u32>| held.is_none_or(|confined| confined == tenant);
    assert!(
        cache
            .replay(0, false, &|_| true, &reaches(U), unix_ms() / 1_000)
            .0
            .is_empty(),
        "never replayed to another tenant's session"
    );
    assert_eq!(
        cache
            .replay(0, false, &|_| true, &reaches(T), unix_ms() / 1_000)
            .0
            .len(),
        1
    );

    // A new era delivered where a tenant does resolve takes it.
    let third = header(&kp, era() + 2, 0, 0, 1);
    let bytes = records_part(&kp, &third, &[node_entry()]);
    cache.insert(stream, &third, third.expiry, false, &bytes, Some(U));
    assert_eq!(cache.streams.get(&stream).map(|s| s.tenant), Some(Some(U)));
}

/// Feed one revision of `records` (packed and sliced as needed).
fn feed_revision(
    parts: &CapabilityParts,
    kp: &EntityKeypair,
    era: u64,
    revision: u32,
    records: &[EntryRecord<'_>],
    now: Now,
) {
    let packed = net_wire::cap_part::pack_records(0, records).expect("pack");
    let count = packed.len() as u16;
    for (i, payload) in packed.iter().enumerate() {
        let bytes = sign(
            kp,
            payload
                .encode(&header(kp, era, revision, i as u16, count))
                .expect("encode"),
        );
        feed(parts, kp.node_id(), &bytes, now).expect("admitted");
    }
}

/// The review's two findings on refused entries, end to end through the
/// receiver and the store. Every part of the origin arrives, so the
/// receiver alone would call it complete; but:
/// - its newer version of tool `t` does not decode here (version skew):
///   the old `t` is not served on, and the origin reads incomplete;
/// - its `tags`/`heat` entry is over the blob-heat cap and refused: the
///   origin stays incomplete, so `Not(..heat..)`-style negations do not
///   match on it (decision 2).
///
/// Once neither refusal stands (both tombstoned) it is complete again.
#[test]
fn an_entry_refused_here_drops_the_old_version_and_keeps_the_origin_incomplete() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let era = era();
    let clock = std::cell::Cell::new(0u64);
    let tick = |parts: &CapabilityParts| {
        clock.set(clock.get() + 100);
        parts.housekeeping(at(clock.get()), &fold, &no_session, false);
        let inner = parts.inner.lock();
        (
            inner.store.is_complete(origin),
            inner.store.entry(origin, EntryKind::TOOL, "t").is_some(),
        )
    };
    let node = node_entry();
    let tool = tool_entry("t");
    let (node_body, tool_body) = (node.encode_body(), tool.encode_body());
    feed_revision(
        &parts,
        &kp,
        era,
        0,
        &[
            EntryRecord::upsert(node.kind, &node.id, &node_body),
            EntryRecord::upsert(tool.kind, &tool.id, &tool_body),
        ],
        at(clock.get()),
    );
    assert_eq!(tick(&parts), (Some(true), true));

    // Revision 1: `t` again, in a body this node cannot read as a tool.
    feed_revision(
        &parts,
        &kp,
        era,
        1,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", b"[]")],
        at(clock.get()),
    );
    assert_eq!(
        tick(&parts),
        (Some(false), false),
        "the superseded `t` is gone, and the origin is not complete"
    );

    // Revision 2: a heat entry over the blob-heat cap.
    let heat: Vec<String> = (0..=MAX_BLOB_HEAT_TAGS_PER_ANNOUNCE)
        .map(|i| format!("heat:blob:{i:064x}=0.5"))
        .collect();
    let heat = CapabilityEntry::tags("heat", heat);
    let heat_body = heat.encode_body();
    feed_revision(
        &parts,
        &kp,
        era,
        2,
        &[EntryRecord::upsert(heat.kind, &heat.id, &heat_body)],
        at(clock.get()),
    );
    assert_eq!(tick(&parts).0, Some(false));
    assert!(
        parts
            .inner
            .lock()
            .receiver
            .is_complete(StreamId { origin, scope: 0 }),
        "every part arrived: only this node's refusals make it incomplete"
    );
    assert_eq!(capability_set_completeness(&fold, origin), Some(false));

    // The origin tombstones `t`: one refusal left.
    feed_revision(
        &parts,
        &kp,
        era,
        3,
        &[EntryRecord::tombstone(EntryKind::TOOL, "t")],
        at(clock.get()),
    );
    assert_eq!(tick(&parts).0, Some(false));
    // And the heat entry: none left.
    feed_revision(
        &parts,
        &kp,
        era,
        4,
        &[EntryRecord::tombstone(heat.kind, &heat.id)],
        at(clock.get()),
    );
    assert_eq!(tick(&parts), (Some(true), false));
    assert_eq!(capability_set_completeness(&fold, origin), Some(true));
}

/// The soak's stuck node (master CI run 49644267562): a round split over
/// the source's serve budget asked for parts `1..=256` of a revision and
/// left the rest for when the budget refilled — but the rest arrived
/// meanwhile (the flood was still landing), while one asked-for part's
/// answer was lost. Nothing was left past the split point to ask for, so
/// the continuation asked for nothing; the round never ended (no attempt,
/// no back-off, no window, no give-up) and the lost part was never asked
/// for again: the node stayed incomplete until the origin's next revision.
///
/// The round ends when nothing is left past its split point: the whole
/// revision has been asked for, so it backs off and asks again for what is
/// still missing.
///
/// Inverse: the continuation asks for nothing, forever — no `Want` names
/// the lost part in the minute that follows.
#[test]
fn a_split_round_whose_rest_arrived_meanwhile_asks_again_for_what_is_missing() {
    let kp = EntityKeypair::generate();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let era = era();
    let count = 300u16;
    let part = |n: u16| {
        let entry = if n == 0 {
            node_entry()
        } else {
            tool_entry(&format!("t{n}"))
        };
        records_part(&kp, &header(&kp, era, 0, n, count), &[entry])
    };
    feed(&parts, 11, &part(0), at(1_000)).expect("admitted");
    // The first round is split at the source's serve budget: parts 1..=256.
    let first = parts
        .housekeeping(at(1_500), &fold, &no_session, false)
        .wants;
    let asked: Vec<PartRange> = first.iter().flat_map(|(_, w)| w.ranges.clone()).collect();
    assert_eq!(asked.first().map(|r| r.first), Some(1));
    assert_eq!(asked.last().map(|r| r.last), Some(256), "{asked:?}");
    // The answers land but for part 5's, and the rest of the revision
    // (257..) arrives too, from the flood.
    for n in (1..count).filter(|n| *n != 5) {
        feed(&parts, 11, &part(n), at(1_600)).expect("admitted");
    }
    let lost = PartRange::single(5);
    let mut asked_again = None;
    let mut t = 1_650;
    while t <= 60_000 && asked_again.is_none() {
        let wants = parts.housekeeping(at(t), &fold, &no_session, false).wants;
        if wants.iter().any(|(_, w)| w.ranges.contains(&lost)) {
            asked_again = Some(t);
        }
        t += 50;
    }
    let asked_again = asked_again.expect("the lost part is asked for again");
    // After the round's back-off, not a slow retry.
    assert!(asked_again <= 5_000, "asked again at {asked_again} ms");
    let ingest = feed(&parts, 11, &part(5), at(asked_again + 10)).expect("admitted");
    assert_eq!(ingest.verdict, PartVerdict::Accepted);
    assert!(parts.inner.lock().receiver.is_complete(StreamId {
        origin: kp.node_id(),
        scope: 0
    }));
}

// ─────── review of #1617: a paused flood is not asked for again ───────

/// Part `n` of a 301-part revision 0.
fn part_of_301(kp: &EntityKeypair, era: u64, n: u16) -> Vec<u8> {
    let entry = if n == 0 {
        node_entry()
    } else {
        tool_entry(&format!("t{n}"))
    };
    records_part(kp, &header(kp, era, 0, n, 301), &[entry])
}

/// Revision 0 of 301 parts whose flood paused after part 19: parts
/// `0..=19` but part 7 arrive from peer 11, one every 40 ms from 1,000 ms
/// (the last at 1,760 ms). Returns the origin's key and the era.
fn a_paused_flood(parts: &CapabilityParts) -> (EntityKeypair, u64) {
    let kp = EntityKeypair::generate();
    let era = era();
    for n in (0..20u16).filter(|n| *n != 7) {
        let t = 1_000 + 40 * u64::from(n);
        feed(parts, 11, &part_of_301(&kp, era, n), at(t)).expect("admitted");
    }
    (kp, era)
}

/// The soak's over-request (PR #1617's CI run 49664310431: 2,715 parts
/// asked for and 1,993 served against 367 lost): a node whose flood
/// paused for seconds behind a busy relay asked, 500 ms into the pause,
/// for the whole rest of the revision, and the flood then delivered
/// nearly all of it anyway.
///
/// The parts missing are overdue only once the stream has been quiet as
/// long as they would take at the rate the revision has been arriving:
/// part 7, a hole below the highest arrival, after the 500 ms quiet
/// period; the 281 parts past part 19 not while their flood may still be
/// on time. When the flood resumes, nothing past part 19 was ever asked
/// for.
///
/// Inverse: the first round, at 2,260 ms, names part 7 and the tail
/// `20..` up to the source's serve budget.
#[test]
fn a_revision_whose_flood_paused_is_asked_for_its_holes_not_its_tail() {
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let (kp, era) = a_paused_flood(&parts);
    let hole = PartRange::single(7);
    assert!(parts
        .housekeeping(at(2_200), &fold, &no_session, false)
        .wants
        .is_empty());
    let first = parts
        .housekeeping(at(2_260), &fold, &no_session, false)
        .wants;
    let asked: Vec<(u64, Vec<PartRange>)> = first
        .iter()
        .map(|(peer, want)| (*peer, want.ranges.clone()))
        .collect();
    assert_eq!(asked, vec![(11, vec![hole])], "the hole alone");
    // The pause lasts: still nothing past the highest arrival is asked
    // for while the rest would be on time at the revision's rate.
    let mut t = 2_300;
    while t < 4_000 {
        for (_, want) in parts.housekeeping(at(t), &fold, &no_session, false).wants {
            assert!(
                want.ranges.iter().all(|r| r.last < 20),
                "the tail asked for at {t} ms: {want:?}"
            );
        }
        t += 50;
    }
    // The flood resumes and the hole's answer lands: complete, with only
    // the hole ever asked for.
    for n in (7..301u16).filter(|n| *n == 7 || *n >= 20) {
        feed(&parts, 11, &part_of_301(&kp, era, n), at(4_000)).expect("admitted");
    }
    assert!(parts.inner.lock().receiver.is_complete(StreamId {
        origin: kp.node_id(),
        scope: 0
    }));
    let requested = parts.stats().want_parts_requested;
    assert!(
        requested <= 2,
        "the hole, and at most its one retry: {requested}"
    );
}

/// The other half of the over-request fix: a tail that was lost (the
/// flow stopped for good, no part past 19 will come) is still repaired —
/// once the stream has been quiet for the multipart window, and at once
/// then, not after the back-off of the rounds that asked for the hole or
/// a slow retry.
///
/// Inverse (no fresh round for parts no round asked for): the tail waits
/// out the back-off of the hole's rounds, gives up with them past the
/// window, and is first asked for by the slow retry, at 14,300 ms.
#[test]
fn the_tail_of_a_revision_whose_flow_stopped_is_asked_for_by_the_window() {
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let window = parts.inner.lock().receiver.profile().multipart_window_ms;
    a_paused_flood(&parts);
    let mut tail_at = None;
    let mut t = 1_800;
    while t <= 60_000 && tail_at.is_none() {
        let wants = parts.housekeeping(at(t), &fold, &no_session, false).wants;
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
        (1_760 + window..1_760 + window + 50).contains(&tail_at),
        "the tail asked for at {tail_at} ms, the window after the last arrival is {}",
        1_760 + window
    );
}

/// Slice 11: cleartext repair never touches another scope. A `Want` naming
/// the org scope is answered with nothing at all — not even `NotHeld` — so
/// the answer is the same whether or not such a stream exists; the same
/// `Want` for an unknown public stream is a `NotHeld` (the control).
#[test]
fn a_cleartext_want_for_an_org_scope_is_never_answered() {
    let parts = CapabilityParts::new();
    let target = RevisionId {
        origin: 42,
        scope: net_wire::cap_part::SCOPE_ORG_OWNER,
        era: era(),
        revision: 0,
    };
    let want = Want::new(target, vec![PartRange::new(0, 63)]).expect("want");
    let (served, pulls) = parts.serve(9, &want, at(1), &|_| true, &|_| true);
    assert!(
        matches!(served, Served::Nothing),
        "an org-scope Want gets nothing"
    );
    assert!(pulls.is_empty(), "nor a fetch from any source");
    let public = Want::new(
        RevisionId {
            scope: net_wire::cap_part::SCOPE_PUBLIC,
            ..target
        },
        vec![PartRange::new(0, 63)],
    )
    .expect("want");
    assert!(matches!(
        parts.serve(9, &public, at(2), &|_| true, &no_session).0,
        Served::NotHeld(_)
    ));
    let stats = parts.stats();
    assert_eq!(stats.not_held_sent, 1, "only the public Want is NotHeld");
    assert_eq!(stats.wants_received, 2);
}

/// Review after v0.48: a relay never sends a cached part past its own
/// signed expiry — every receiver refuses it before anything else, so it
/// only spent the asker's verifications and sat in its dedup. With no
/// unexpired copy the `Want` is answered `NotHeld` (the asker moves to
/// its next source), and the relay asks its own source for the revision's
/// expired parts, once per [`PULL_INTERVAL_MS`]; the unexpired copies
/// replace the cached ones and are passed on to the asker as they arrive.
/// The replay to a late attacher withholds them likewise and names the
/// revision to fetch.
///
/// Inverses: serve the expired copies (the asker gets three parts it
/// refuses); no fetch (no `Want` upstream, nothing passed on); keep the
/// first copy (the renewed one is not cached, and the second `Want` is
/// `NotHeld` again).
#[test]
fn a_relay_withholds_an_expired_cached_part_and_passes_on_an_unexpired_copy() {
    let kp = EntityKeypair::generate();
    let origin = kp.node_id();
    let parts = CapabilityParts::new();
    let era = era();
    let tools = ["t0", "t1", "t2"];
    for (i, tool) in tools.iter().enumerate() {
        let bytes = records_part(&kp, &header(&kp, era, 0, i as u16, 3), &[tool_entry(tool)]);
        feed(&parts, origin, &bytes, at(i as u64));
    }
    // 400 s on: past the 300 s the parts were signed for.
    let late = Now {
        mono_ms: 10_000,
        unix_ms: unix_ms() + 400_000,
    };
    let late_secs = late.unix_ms / 1_000;
    let target = RevisionId {
        origin,
        scope: 0,
        era,
        revision: 0,
    };
    let want = Want::new(target, vec![PartRange::new(0, 2)]).expect("want");
    let (served, pulls) = parts.serve(9, &want, late, &|_| true, &no_session);
    assert!(
        matches!(served, Served::NotHeld(_)),
        "no expired part is sent: {served:?}"
    );
    assert_eq!(pulls.len(), 1, "one fetch for the revision");
    let (source, pull) = &pulls[0];
    assert_eq!(*source, origin, "the peer that delivered the revision");
    assert_eq!(pull.target, target);
    assert_eq!(pull.ranges, vec![PartRange::new(0, 2)]);
    // Within the interval, no second fetch.
    let again = Now {
        mono_ms: late.mono_ms + 10,
        ..late
    };
    assert!(parts
        .serve(9, &want, again, &|_| true, &no_session)
        .1
        .is_empty());
    // The replay withholds the expired parts and names their revision.
    let stream = StreamId { origin, scope: 0 };
    let (replayed, expired) =
        parts
            .inner
            .lock()
            .cache
            .replay(99, false, &|_| true, &|_| true, late_secs);
    assert!(replayed.is_empty(), "nothing expired is replayed");
    assert_eq!(expired, vec![(stream, era, 0)]);

    // The origin's renewed copies: the receiver holds the parts, the
    // cache takes the later-expiring copy and passes it on to peer 9.
    let mut renewed_header = header(&kp, era, 0, 0, 3);
    renewed_header.expiry = (late_secs + 300) as u32;
    for (i, tool) in tools.iter().enumerate() {
        let bytes = records_part(
            &kp,
            &PartHeader {
                part_number: i as u16,
                ..renewed_header
            },
            &[tool_entry(tool)],
        );
        let ingest = feed(&parts, origin, &bytes, late).expect("admitted: asked for");
        assert_eq!(ingest.verdict, PartVerdict::Duplicate);
        assert!(!ingest.forward, "a renewal is not forwarded");
        assert_eq!(ingest.pass_on.len(), 1, "passed on to the asker");
        let (peer, copy) = &ingest.pass_on[0];
        assert_eq!(*peer, 9);
        let copy = Part::decode(copy).expect("decode");
        assert_eq!(copy.header.expiry, renewed_header.expiry);
        assert_eq!(copy.header.hop_count, 1);
    }
    match parts.serve(9, &want, late, &|_| true, &no_session) {
        (Served::Parts(answer), pulls) => {
            assert_eq!(answer.len(), 3);
            assert!(pulls.is_empty());
        }
        other => panic!("expected the renewed parts, got {other:?}"),
    }
    let stats = parts.stats();
    assert_eq!(stats.cache_parts_expired, 6, "{stats:?}");
    assert_eq!(stats.cache_pulls_sent, 1);
    assert_eq!(stats.cache_parts_renewed, 3);
    assert_eq!(stats.renewed_parts_passed_on, 3);
    assert_eq!(stats.not_held_sent, 2);
}

/// Review after v0.48: the peer that delivered a refresh is a repair
/// source. A late attacher whose peer withholds expired parts hears only
/// the refresh; before, it then had no peer to ask (the sources were the
/// peers that delivered data parts, and the origin only if a session
/// peer) and stayed incomplete.
///
/// Inverse: record deliverers for data parts only — no `Want`.
#[test]
fn the_peer_that_delivered_only_a_refresh_is_asked_for_the_era() {
    let kp = EntityKeypair::generate();
    let parts = CapabilityParts::new();
    let fold = new_fold();
    let era = era();
    feed(
        &parts,
        7,
        &refresh_part(
            &kp,
            &PartHeader {
                hop_count: 1,
                ..header(&kp, era, 0, 0, 3)
            },
        ),
        at(1_000),
    );
    let wants = parts
        .housekeeping(at(1_600), &fold, &no_session, false)
        .wants;
    assert_eq!(wants.len(), 1, "{wants:?}");
    assert_eq!(wants[0].0, 7);
    assert_eq!(wants[0].1.ranges, vec![PartRange::new(0, 2)]);
}
