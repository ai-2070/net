//! The receiver's witnesses (slice 2 of
//! `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! Parts are built with the slice-1 codec and a stand-in signature: the
//! receiver takes parts its caller has already verified.

use super::*;

const ORIGIN: u64 = 0x00A1_1CE0;
const PEER: u64 = 7;
const OTHER_PEER: u64 = 8;
/// Era g, in wall-clock ms.
const ERA: u64 = 1_765_700_000_000;
/// The parts' expiry: 300 s after the era started.
const EXPIRY: u32 = (ERA / 1000) as u32 + 300;

fn now() -> Now {
    Now {
        mono_ms: 10_000,
        unix_ms: ERA + 1_000,
    }
}

fn later(now: Now, ms: u64) -> Now {
    Now {
        mono_ms: now.mono_ms + ms,
        unix_ms: now.unix_ms + ms,
    }
}

fn stream() -> StreamId {
    StreamId {
        origin: ORIGIN,
        scope: 0,
    }
}

fn key(kind: EntryKind, id: &str) -> EntryKey {
    EntryKey::derive(0, kind, id)
}

/// A JSON-shaped body of exactly `len` bytes.
fn body(tag: &str, len: usize) -> Vec<u8> {
    let mut b = format!("{{\"v\":\"{tag}").into_bytes();
    while b.len() < len - 2 {
        b.push(b'x');
    }
    b.extend_from_slice(b"\"}");
    b
}

/// One emission of `(era, revision)`: the records packed and encoded
/// into parts, in order, with a stand-in signature.
fn emit(era: u64, revision: u32, records: &[EntryRecord<'_>], expiry: u32) -> Vec<Vec<u8>> {
    let packed = pack_records(0, records).expect("pack");
    let count = packed.len() as u16;
    packed
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            let header = PartHeader {
                hop_count: 0,
                entity_id: [0xE1; 32],
                scope: 0,
                era,
                revision,
                part_number: i as u16,
                part_count: count,
                expiry,
            };
            payload
                .encode(&header)
                .expect("encode")
                .with_signature([0x5A; PART_SIGNATURE_SIZE])
        })
        .collect()
}

fn refresh(era: u64, revision: u32, part_count: u16, expiry: u32) -> Vec<u8> {
    encode_refresh_part(&PartHeader {
        hop_count: 0,
        entity_id: [0xE1; 32],
        scope: 0,
        era,
        revision,
        part_number: 0,
        part_count,
        expiry,
    })
    .expect("encode")
    .with_signature([0x5A; PART_SIGNATURE_SIZE])
}

fn deliver(rx: &mut CapPartReceiver, part: &[u8], now: Now) -> PartVerdict {
    deliver_from(rx, PEER, part, now)
}

fn deliver_from(rx: &mut CapPartReceiver, peer: u64, part: &[u8], now: Now) -> PartVerdict {
    let decoded = Part::decode(part).expect("a well-formed part");
    let verdict = rx.receive(peer, ORIGIN, &decoded, now);
    assert_incomplete_tracked(rx);
    verdict
}

/// The set of incomplete streams is what a walk over every stream finds.
fn assert_incomplete_tracked(rx: &CapPartReceiver) {
    let mut walked: Vec<StreamId> = rx.streams().filter(|s| !rx.is_complete(*s)).collect();
    walked.sort();
    assert_eq!(rx.incomplete_streams().collect::<Vec<_>>(), walked);
    for stream in rx.streams().filter(|s| rx.is_complete(*s)) {
        assert!(rx.missing(stream).is_empty());
    }
}

fn upserted_ids(events: &[ReceiverEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            ReceiverEvent::EntryUpserted { entry, .. } => Some(entry.id.clone()),
            _ => None,
        })
        .collect()
}

fn removed(events: &[ReceiverEvent]) -> Vec<(String, RemovalReason)> {
    events
        .iter()
        .filter_map(|e| match e {
            ReceiverEvent::EntryRemoved { entry, reason, .. } => Some((entry.id.clone(), *reason)),
            _ => None,
        })
        .collect()
}

fn held_ids(rx: &CapPartReceiver) -> Vec<String> {
    assert_incomplete_tracked(rx);
    let mut ids: Vec<String> = rx.entries(stream()).map(|(_, e)| e.id.clone()).collect();
    ids.sort();
    ids
}

fn is_slice(part: &[u8]) -> bool {
    Part::decode(part).expect("part").flags() == FLAG_SLICE
}

// ─────────────────────────── rule 9 / rule 10 ───────────────────────────

/// Two of three slices, then the window passes: no event, no stored
/// entry, nothing buffered — only the expiry counter moves. The parts it
/// held read as missing again, so a re-request can fetch them.
#[test]
fn a_multi_part_entry_never_folds_half() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let node = body("node", 100);
    let tool = body("tool", 2_500);
    let parts = emit(
        ERA,
        0,
        &[
            EntryRecord::upsert(EntryKind::NODE, "", &node),
            EntryRecord::upsert(EntryKind::TOOL, "huge", &tool),
        ],
        EXPIRY,
    );
    assert_eq!(parts.len(), 4, "the node's part and three slices");
    assert!(is_slice(&parts[3]));
    let t = now();
    for part in &parts[..3] {
        assert_eq!(deliver(&mut rx, part, t), PartVerdict::Accepted);
    }
    let events = rx.take_events();
    assert_eq!(
        upserted_ids(&events),
        vec![""],
        "the node entry, and nothing of the tool"
    );
    assert_eq!(rx.partial_count(PEER), 1);
    let before = rx.counters();

    rx.tick(later(t, ReceiverProfile::NATIVE.multipart_window_ms));

    assert!(
        rx.take_events().is_empty(),
        "an expired partial emits nothing"
    );
    assert!(rx.entry(stream(), key(EntryKind::TOOL, "huge")).is_none());
    assert_eq!(rx.partial_count(PEER), 0);
    assert_eq!(rx.partial_bytes(), 0, "nothing of it is buffered");
    let after = rx.counters();
    assert_eq!(after.partials_expired, 1);
    assert_eq!(
        ReceiverCounters {
            partials_expired: before.partials_expired,
            ..after
        },
        before,
        "only the expiry counter moved"
    );
    assert_eq!(
        rx.missing(stream())[0].ranges,
        vec![PartRange::new(1, 3)],
        "its two slices read as missing again, beside the one never sent"
    );
}

/// Era g+1's first part drops era g's partials, and a late era-g slice
/// is refused: no entry is built from two eras.
#[test]
fn the_next_era_fences_partials() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let node = body("node", 100);
    let tool = body("tool", 2_500);
    let old = emit(
        ERA,
        0,
        &[
            EntryRecord::upsert(EntryKind::NODE, "", &node),
            EntryRecord::upsert(EntryKind::TOOL, "huge", &tool),
        ],
        EXPIRY,
    );
    let t = now();
    for part in &old[..3] {
        deliver(&mut rx, part, t);
    }
    assert_eq!(rx.partial_count(PEER), 1);

    let next = emit(
        ERA + 60_000,
        0,
        &[EntryRecord::upsert(EntryKind::NODE, "", &node)],
        EXPIRY + 60,
    );
    assert_eq!(deliver(&mut rx, &next[0], t), PartVerdict::Accepted);
    assert_eq!(rx.partial_count(PEER), 0, "the era-g partial is fenced");
    assert_eq!(rx.counters().partials_fenced, 1);

    assert_eq!(
        deliver(&mut rx, &old[3], t),
        PartVerdict::StaleEra,
        "a late era-g slice is refused"
    );
    assert_eq!(rx.partial_count(PEER), 0);
    assert!(
        !upserted_ids(&rx.take_events()).contains(&"huge".to_string()),
        "no half-era entry was ever built"
    );
    assert_eq!(rx.era(stream()), Some((ERA + 60_000, 0)));
}

/// A newer revision of an entry drops the older revision's partial, and
/// the older revision's late slice changes nothing.
#[test]
fn a_newer_revision_supersedes_an_entrys_partial() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let big = body("v0", 2_500);
    let rev0 = emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &big)],
        EXPIRY,
    );
    let t = now();
    deliver(&mut rx, &rev0[0], t);
    deliver(&mut rx, &rev0[1], t);
    assert_eq!(rx.partial_count(PEER), 1);

    let small = body("v1", 50);
    let rev1 = emit(
        ERA,
        1,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &small)],
        EXPIRY,
    );
    deliver(&mut rx, &rev1[0], t);
    assert_eq!(rx.partial_count(PEER), 0);
    assert_eq!(rx.counters().partials_superseded, 1);
    let held = rx.entry(stream(), key(EntryKind::TOOL, "t")).expect("held");
    assert_eq!(held.revision, 1);
    assert_eq!(&held.body[..], &small[..]);

    assert_eq!(deliver(&mut rx, &rev0[2], t), PartVerdict::Accepted);
    assert_eq!(rx.partial_count(PEER), 0, "the stale slice is not buffered");
    let events = rx.take_events();
    assert_eq!(
        upserted_ids(&events),
        vec!["t"],
        "only revision 1 ever landed"
    );
    assert_eq!(
        rx.entry(stream(), key(EntryKind::TOOL, "t"))
            .expect("held")
            .revision,
        1
    );
}

// ─────────────────────────── §6: last writer wins ───────────────────────────

/// Revision-0 parts arriving after a tombstoning diff do not bring the
/// entry back — whole or multi-part — and the result is the same set as
/// in-order delivery.
#[test]
fn last_writer_wins_is_order_independent() {
    let node = body("node", 80);
    let small = body("small", 80);
    let big = body("big", 2_200);
    let rev0 = emit(
        ERA,
        0,
        &[
            EntryRecord::upsert(EntryKind::NODE, "", &node),
            EntryRecord::upsert(EntryKind::TOOL, "small", &small),
            EntryRecord::upsert(EntryKind::TOOL, "big", &big),
        ],
        EXPIRY,
    );
    let rev1 = emit(
        ERA,
        1,
        &[
            EntryRecord::tombstone(EntryKind::TOOL, "small"),
            EntryRecord::tombstone(EntryKind::TOOL, "big"),
        ],
        EXPIRY,
    );
    let t = now();

    // In order.
    let mut in_order = CapPartReceiver::new(ReceiverProfile::NATIVE);
    for part in rev0.iter().chain(&rev1) {
        deliver(&mut in_order, part, t);
    }
    // The diff first.
    let mut reversed = CapPartReceiver::new(ReceiverProfile::NATIVE);
    for part in rev1.iter().chain(&rev0) {
        deliver(&mut reversed, part, t);
    }
    let events = reversed.take_events();
    assert_eq!(
        upserted_ids(&events),
        vec![""],
        "neither tombstoned entry was ever resurrected"
    );
    assert_eq!(held_ids(&in_order), vec![""]);
    assert_eq!(held_ids(&reversed), held_ids(&in_order));
    assert_eq!(
        reversed.partial_count(PEER),
        0,
        "a stale slice is never buffered"
    );
    assert!(reversed.counters().records_stale >= 2);
    assert!(in_order.is_complete(stream()) && reversed.is_complete(stream()));
}

/// Out-of-order and duplicated delivery over several revisions converges
/// to the in-order result.
#[test]
fn out_of_order_parts_converge() {
    let bodies: Vec<Vec<u8>> = (0..30).map(|i| body(&format!("b{i}"), 300)).collect();
    let ids: Vec<String> = (0..30).map(|i| format!("e{i:02}")).collect();
    let rev0_records: Vec<EntryRecord<'_>> = ids
        .iter()
        .zip(&bodies)
        .map(|(id, b)| EntryRecord::upsert(EntryKind::SERVICE, id, b))
        .collect();
    let big = body("big", 3_000);
    let mut rev0_with_big = rev0_records.clone();
    rev0_with_big.push(EntryRecord::upsert(EntryKind::TOOL, "big", &big));
    let rev0 = emit(ERA, 0, &rev0_with_big, EXPIRY);
    let changed = body("changed", 120);
    let rev1 = emit(
        ERA,
        1,
        &[
            EntryRecord::tombstone(EntryKind::SERVICE, "e03"),
            EntryRecord::upsert(EntryKind::SERVICE, "e04", &changed),
        ],
        EXPIRY,
    );
    let t = now();
    let mut in_order = CapPartReceiver::new(ReceiverProfile::NATIVE);
    for part in rev0.iter().chain(&rev1) {
        deliver(&mut in_order, part, t);
    }
    let all: Vec<&Vec<u8>> = rev0.iter().chain(&rev1).collect();
    let mut shuffled = CapPartReceiver::new(ReceiverProfile::NATIVE);
    // Reverse, interleaved with duplicates of every third part.
    for (i, part) in all.iter().rev().enumerate() {
        deliver(&mut shuffled, part, t);
        if i % 3 == 0 {
            assert_eq!(deliver(&mut shuffled, part, t), PartVerdict::Duplicate);
        }
    }
    let snapshot = |rx: &CapPartReceiver| {
        let mut v: Vec<(String, Vec<u8>, u32)> = rx
            .entries(stream())
            .map(|(_, e)| (e.id.clone(), e.body.to_vec(), e.revision))
            .collect();
        v.sort();
        v
    };
    assert_eq!(snapshot(&shuffled), snapshot(&in_order));
    assert!(shuffled.is_complete(stream()));
    assert!(!held_ids(&shuffled).contains(&"e03".to_string()));
}

// ─────────────────────────── rule 7 ───────────────────────────

/// An entry over the local maximum is never buffered and emits no
/// event, and the rest of the origin materializes. Every part arrived,
/// but the stream is NOT complete: what the origin asserts for the
/// skipped entry is not held here, so a miss on it is no evidence
/// (decision 2; review of #1615).
#[test]
fn skip_by_declared_size_is_silent() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::EMBEDDED);
    let node = body("node", 100);
    let huge = body("huge", 20 * 1024);
    let svc = body("svc", 40);
    let parts = emit(
        ERA,
        0,
        &[
            EntryRecord::upsert(EntryKind::NODE, "", &node),
            EntryRecord::upsert(EntryKind::TOOL, "huge", &huge),
            EntryRecord::upsert(EntryKind::SERVICE, "svc", &svc),
        ],
        EXPIRY,
    );
    let slices = parts.iter().filter(|p| is_slice(p)).count();
    assert!(slices > 16, "20 KiB is more than sixteen slices");
    let t = now();
    for part in &parts {
        assert_eq!(deliver(&mut rx, part, t), PartVerdict::Accepted);
        assert_eq!(
            rx.partial_count(PEER),
            0,
            "never buffered, not even briefly"
        );
    }
    let events = rx.take_events();
    assert_eq!(upserted_ids(&events), vec!["", "svc"]);
    assert!(removed(&events).is_empty());
    assert_eq!(rx.counters().slices_skipped_oversize as usize, slices);
    assert_eq!(rx.partial_bytes(), 0);
    assert!(
        !rx.is_complete(stream()),
        "the parts all arrived, but one entry is not held here"
    );
    assert!(
        rx.missing(stream()).is_empty(),
        "nothing to repair: it was refused"
    );
}

/// Past the per-peer cap the peer's OLDEST partial is dropped; another
/// peer's are untouched. The dropped partial's parts read as missing.
#[test]
fn the_per_peer_partial_cap_drops_the_oldest() {
    let profile = ReceiverProfile::BROWSER;
    let mut rx = CapPartReceiver::new(profile);
    let n = profile.max_partials_per_peer + 1;
    let bodies: Vec<Vec<u8>> = (0..n).map(|i| body(&format!("t{i}"), 1_500)).collect();
    let ids: Vec<String> = (0..n).map(|i| format!("tool{i:02}")).collect();
    let records: Vec<EntryRecord<'_>> = ids
        .iter()
        .zip(&bodies)
        .map(|(id, b)| EntryRecord::upsert(EntryKind::TOOL, id, b))
        .collect();
    let parts = emit(ERA, 0, &records, EXPIRY);
    assert_eq!(parts.len(), 2 * n, "two slices per entry");
    let t = now();
    // Another peer opens one partial first.
    let other_records = [EntryRecord::upsert(EntryKind::TOOL, "other", &bodies[0])];
    let other = emit(ERA, 0, &other_records, EXPIRY);
    // (A different revision layout: same era, so deliver it under rev 0
    // would clash on part_count. Give the other peer its own stream.)
    let other_part = Part::decode(&other[0]).expect("part");
    rx.receive(OTHER_PEER, ORIGIN + 1, &other_part, t);
    assert_eq!(rx.partial_count(OTHER_PEER), 1);

    for i in 0..n {
        deliver(&mut rx, &parts[2 * i], later(t, i as u64));
    }
    assert_eq!(rx.partial_count(PEER), profile.max_partials_per_peer);
    assert_eq!(rx.counters().partials_evicted, 1);
    assert_eq!(
        rx.partial_count(OTHER_PEER),
        1,
        "another peer's budget is its own"
    );
    assert_eq!(
        rx.missing(stream())[0].ranges.first(),
        Some(&PartRange::new(0, 1)),
        "the oldest (tool00) was dropped: both its parts are missing"
    );
    // Completing a surviving one folds it.
    deliver(&mut rx, &parts[3], t);
    assert!(rx.entry(stream(), key(EntryKind::TOOL, "tool01")).is_some());
    assert!(rx.entry(stream(), key(EntryKind::TOOL, "tool00")).is_none());
    assert!(
        rx.partial_bytes() <= profile.max_partials_per_peer * 2 * MAX_SLICE_DATA,
        "bounded by the profile"
    );
}

/// Kinds outside the receiver's interest are skipped, multi-part ones
/// after their first slice and without buffering the rest.
#[test]
fn kinds_outside_the_interest_are_skipped() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::EMBEDDED)
        .with_interest(KindInterest::only(&[EntryKind::NODE]));
    let node = body("node", 100);
    let tool = body("tool", 2_500);
    let small_tool = body("st", 60);
    let parts = emit(
        ERA,
        0,
        &[
            EntryRecord::upsert(EntryKind::NODE, "", &node),
            EntryRecord::upsert(EntryKind::TOOL, "small", &small_tool),
            EntryRecord::upsert(EntryKind::TOOL, "huge", &tool),
        ],
        EXPIRY,
    );
    let t = now();
    for part in &parts {
        deliver(&mut rx, part, t);
        assert_eq!(rx.partial_count(PEER), 0);
    }
    assert_eq!(upserted_ids(&rx.take_events()), vec![""]);
    assert!(rx.is_complete(stream()));
}

// ─────────────────────────── §5: eras, refresh, completeness ───────────────────────────

fn spread_records<'a>(ids: &'a [String], bodies: &'a [Vec<u8>]) -> Vec<EntryRecord<'a>> {
    ids.iter()
        .zip(bodies)
        .map(|(id, b)| EntryRecord::upsert(EntryKind::SERVICE, id, b))
        .collect()
}

/// Era g's entries that era g+1 does not re-assert leave once g+1's
/// revision 0 is complete — and stay until their own expiry while one
/// part of it is missing.
#[test]
fn an_era_sweeps_only_when_complete() {
    // 600-byte bodies: one record per part.
    let ids_g: Vec<String> = ["a", "b", "c"].iter().map(|s| s.to_string()).collect();
    let bodies_g: Vec<Vec<u8>> = ids_g.iter().map(|id| body(id, 600)).collect();
    let era_g = emit(ERA, 0, &spread_records(&ids_g, &bodies_g), EXPIRY);
    let ids_h: Vec<String> = ["a", "c"].iter().map(|s| s.to_string()).collect();
    let bodies_h: Vec<Vec<u8>> = ids_h
        .iter()
        .map(|id| body(&format!("{id}2"), 600))
        .collect();
    let era_h = emit(
        ERA + 60_000,
        0,
        &spread_records(&ids_h, &bodies_h),
        EXPIRY + 60,
    );
    assert_eq!(era_h.len(), 2);
    let t = now();

    // Complete: the sweep runs.
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    for part in &era_g {
        deliver(&mut rx, part, t);
    }
    rx.take_events();
    deliver(&mut rx, &era_h[0], t);
    assert_eq!(
        held_ids(&rx),
        vec!["a", "b", "c"],
        "nothing leaves on the fence"
    );
    assert!(removed(&rx.take_events()).is_empty());
    deliver(&mut rx, &era_h[1], t);
    assert_eq!(held_ids(&rx), vec!["a", "c"]);
    assert_eq!(
        removed(&rx.take_events()),
        vec![("b".to_string(), RemovalReason::EraSweep)]
    );
    assert!(rx.is_complete(stream()));

    // One part missing: b stays until its own expiry.
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    for part in &era_g {
        deliver(&mut rx, part, t);
    }
    deliver(&mut rx, &era_h[0], t);
    rx.take_events();
    rx.tick(later(t, 100_000));
    assert_eq!(
        held_ids(&rx),
        vec!["a", "b", "c"],
        "not complete, nothing swept"
    );
    let past_g = Now {
        mono_ms: t.mono_ms + 400_000,
        unix_ms: u64::from(EXPIRY) * 1000,
    };
    rx.tick(past_g);
    let gone = removed(&rx.take_events());
    assert!(gone.contains(&("b".to_string(), RemovalReason::Expired)));
    assert!(gone.contains(&("c".to_string(), RemovalReason::Expired)));
    assert_eq!(
        held_ids(&rx),
        vec!["a"],
        "era h's re-assertion of a lives on"
    );
}

/// A refresh extends the entries asserted in its era at or below its
/// revision, to its own signed expiry and no further; it leaves the
/// previous era's entries, and later revisions, as they were.
#[test]
fn a_refresh_extends_only_its_era() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let ids_g: Vec<String> = ["old", "kept"].iter().map(|s| s.to_string()).collect();
    let bodies_g: Vec<Vec<u8>> = ids_g.iter().map(|id| body(id, 600)).collect();
    let era_g = emit(ERA, 0, &spread_records(&ids_g, &bodies_g), EXPIRY);
    // 20 s after era g: within the 30 s skew of the receiver clock.
    let h = ERA + 20_000;
    let ids_h: Vec<String> = ["kept", "new"].iter().map(|s| s.to_string()).collect();
    let bodies_h: Vec<Vec<u8>> = ids_h.iter().map(|id| body(id, 600)).collect();
    let era_h = emit(h, 0, &spread_records(&ids_h, &bodies_h), EXPIRY + 60);
    let diff_body = body("diff", 50);
    let diff = emit(
        h,
        1,
        &[EntryRecord::upsert(EntryKind::SERVICE, "diff", &diff_body)],
        EXPIRY + 60,
    );
    let t = now();
    for part in &era_g {
        deliver(&mut rx, part, t);
    }
    deliver(&mut rx, &era_h[0], t); // "kept" re-asserted; "new" missing, so no sweep
    deliver(&mut rx, &diff[0], t);
    assert_eq!(held_ids(&rx), vec!["diff", "kept", "old"]);

    let refreshed = EXPIRY + 600;
    assert_eq!(
        deliver(&mut rx, &refresh(h, 0, 2, refreshed), t),
        PartVerdict::Accepted
    );
    let expiry_of = |rx: &CapPartReceiver, id: &str| {
        rx.entry(stream(), key(EntryKind::SERVICE, id))
            .expect("held")
            .expiry
    };
    assert_eq!(
        expiry_of(&rx, "kept"),
        refreshed,
        "era h, revision 0: extended"
    );
    assert_eq!(expiry_of(&rx, "old"), EXPIRY, "era g: untouched");
    assert_eq!(
        expiry_of(&rx, "diff"),
        EXPIRY + 60,
        "revision 1 is above the refresh's"
    );

    // A replayed, older refresh shortens nothing.
    deliver(&mut rx, &refresh(h, 1, 1, EXPIRY + 100), t);
    assert_eq!(expiry_of(&rx, "kept"), refreshed);
    assert_eq!(expiry_of(&rx, "diff"), EXPIRY + 100);

    // An era from the future (more than the skew ahead) is not extended.
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let future = t.unix_ms + 3_600_000;
    let ids_f = vec!["f".to_string()];
    let bodies_f = vec![body("f", 60)];
    let f = emit(future, 0, &spread_records(&ids_f, &bodies_f), EXPIRY);
    deliver(&mut rx, &f[0], t);
    deliver(&mut rx, &refresh(future, 0, 1, EXPIRY + 9_000), t);
    assert_eq!(expiry_of(&rx, "f"), EXPIRY, "a fast clock costs the origin");
}

/// A lower era is accepted only once everything held from the stream
/// has expired (DISC-03's rule, moved to eras).
#[test]
fn a_lower_era_waits_for_expiry() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let high = emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::SERVICE, "high", b"{}")],
        EXPIRY,
    );
    let low_expiry = EXPIRY + 1_000;
    let low = emit(
        ERA - 3_600_000,
        0,
        &[EntryRecord::upsert(EntryKind::SERVICE, "low", b"{}")],
        low_expiry,
    );
    let t = now();
    deliver(&mut rx, &high[0], t);
    rx.take_events();
    assert_eq!(deliver(&mut rx, &low[0], t), PartVerdict::StaleEra);
    assert_eq!(held_ids(&rx), vec!["high"]);

    let after = Now {
        mono_ms: t.mono_ms + 1,
        unix_ms: u64::from(EXPIRY) * 1000,
    };
    assert_eq!(deliver(&mut rx, &low[0], after), PartVerdict::Accepted);
    let events = rx.take_events();
    assert_eq!(
        removed(&events),
        vec![("high".to_string(), RemovalReason::Expired)]
    );
    assert_eq!(upserted_ids(&events), vec!["low"]);
    assert_eq!(rx.era(stream()), Some((ERA - 3_600_000, 0)));
}

/// Missing parts are named as exact ranges; a revision known only from a
/// later part is asked for by its first `Want` window; `wants()` stays
/// within the bounds of §7.
#[test]
fn missing_parts_name_exact_ranges() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let ids: Vec<String> = (0..10).map(|i| format!("s{i}")).collect();
    let bodies: Vec<Vec<u8>> = ids.iter().map(|id| body(id, 600)).collect();
    let rev0 = emit(ERA, 0, &spread_records(&ids, &bodies), EXPIRY);
    assert_eq!(rev0.len(), 10);
    let t = now();
    for (i, part) in rev0.iter().enumerate() {
        if ![2, 3, 4, 7].contains(&i) {
            deliver(&mut rx, part, t);
        }
    }
    deliver(&mut rx, &refresh(ERA, 2, 5, EXPIRY), later(t, 5));
    let missing = rx.missing(stream());
    assert_eq!(missing.len(), 3);
    assert_eq!(
        missing[0],
        MissingRevision {
            era: ERA,
            revision: 0,
            ranges: vec![PartRange::new(2, 4), PartRange::single(7)],
            count_known: true,
            last_arrival_ms: Some(t.mono_ms),
            flowing_ms: 0,
            arrivals: 6,
            highest_arrived: Some(9),
        }
    );
    assert_eq!(missing[1].revision, 1);
    assert!(!missing[1].count_known);
    assert_eq!(
        missing[1].ranges,
        vec![PartRange::new(0, MAX_WANT_PARTS as u16 - 1)]
    );
    assert_eq!(missing[2].ranges, vec![PartRange::new(0, 4)]);
    assert!(!rx.is_complete(stream()));

    let wants = rx.wants(stream());
    assert_eq!(wants.len(), 3);
    assert_eq!(wants[0].target.origin, ORIGIN);
    assert_eq!(wants[0].ranges, missing[0].ranges);
    for want in &wants {
        want.validate().expect("every Want is within bounds");
    }

    // A long run splits into bounded Wants.
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    deliver(&mut rx, &refresh(ERA, 0, 200, EXPIRY), t);
    let wants = rx.wants(stream());
    assert_eq!(wants.len(), 4, "200 parts at 64 per Want");
    assert_eq!(wants.iter().map(Want::part_total).sum::<usize>(), 200);
    for want in &wants {
        want.validate().expect("bounded");
    }
    // Many short runs split by range count.
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let ids: Vec<String> = (0..40).map(|i| format!("r{i}")).collect();
    let bodies: Vec<Vec<u8>> = ids.iter().map(|id| body(id, 600)).collect();
    let rev0 = emit(ERA, 0, &spread_records(&ids, &bodies), EXPIRY);
    for (i, part) in rev0.iter().enumerate() {
        if i % 2 == 1 {
            deliver(&mut rx, part, t);
        }
    }
    let wants = rx.wants(stream());
    assert_eq!(wants.len(), 2, "20 single-part gaps at 16 ranges per Want");
    assert_eq!(wants[0].ranges.len(), MAX_WANT_RANGES);
}

/// One lost part costs one re-request: exactly that part is named, and
/// delivering it completes the origin.
#[test]
fn one_lost_part_is_repaired_by_one_re_request() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let ids: Vec<String> = (0..50).map(|i| format!("svc{i:02}")).collect();
    let bodies: Vec<Vec<u8>> = ids.iter().map(|id| body(id, 600)).collect();
    let parts = emit(ERA, 0, &spread_records(&ids, &bodies), EXPIRY);
    let lost = 31;
    let t = now();
    for (i, part) in parts.iter().enumerate() {
        if i != lost {
            deliver(&mut rx, part, t);
        }
    }
    let wants = rx.wants(stream());
    assert_eq!(wants.len(), 1, "one Want");
    assert_eq!(
        wants[0].ranges,
        vec![PartRange::single(lost as u16)],
        "naming the one part"
    );
    deliver(&mut rx, &parts[lost], later(t, 500));
    assert!(rx.is_complete(stream()));
    assert!(rx.wants(stream()).is_empty());
    assert_eq!(held_ids(&rx).len(), 50);
    let events = rx.take_events();
    assert!(events.contains(&ReceiverEvent::CompletenessChanged {
        stream: stream(),
        complete: true,
        era: ERA,
        revision: 0,
    }));
}

// ─────────────────────────── refusals ───────────────────────────

#[test]
fn refusals_change_nothing() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let t = now();
    let part = emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::SERVICE, "s", b"{}")],
        EXPIRY,
    );
    // Its own expiry has passed.
    let past = Now {
        mono_ms: t.mono_ms,
        unix_ms: u64::from(EXPIRY) * 1000,
    };
    assert_eq!(deliver(&mut rx, &part[0], past), PartVerdict::Expired);
    assert!(rx.take_events().is_empty());
    assert_eq!(deliver(&mut rx, &part[0], t), PartVerdict::Accepted);
    assert_eq!(deliver(&mut rx, &part[0], t), PartVerdict::Duplicate);
    // Another part_count for the same (era, revision).
    let other = emit(
        ERA,
        0,
        &[
            EntryRecord::upsert(EntryKind::SERVICE, "a", &body("a", 900)),
            EntryRecord::upsert(EntryKind::SERVICE, "b", &body("b", 900)),
        ],
        EXPIRY,
    );
    assert_eq!(deliver(&mut rx, &other[1], t), PartVerdict::Inconsistent);
    // A revision past the local budget.
    let far = emit(
        ERA,
        ReceiverProfile::NATIVE.max_revisions,
        &[EntryRecord::upsert(EntryKind::SERVICE, "z", b"{}")],
        EXPIRY,
    );
    assert_eq!(deliver(&mut rx, &far[0], t), PartVerdict::OverBudget);
    assert_eq!(held_ids(&rx), vec!["s"]);
    let c = rx.counters();
    assert_eq!(
        (
            c.parts_expired,
            c.parts_duplicate,
            c.parts_inconsistent,
            c.parts_over_budget
        ),
        (1, 1, 1, 1)
    );
}

/// Reassembled bytes that do not hash to the slices' entry key are
/// dropped: a slice cannot be spliced into another entry.
#[test]
fn a_reassembled_entry_must_hash_to_its_key() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let big = body("big", 2_500);
    let record = EntryRecord::upsert(EntryKind::TOOL, "real", &big);
    let packed = pack_records(0, &[record]).expect("pack");
    let t = now();
    for (i, payload) in packed.iter().enumerate() {
        let PackedPart::Slice { framing, data } = payload else {
            panic!("slices");
        };
        let lying = SliceFraming {
            entry_key: key(EntryKind::TOOL, "claimed"),
            ..*framing
        };
        let header = PartHeader {
            hop_count: 0,
            entity_id: [0xE1; 32],
            scope: 0,
            era: ERA,
            revision: 0,
            part_number: i as u16,
            part_count: packed.len() as u16,
            expiry: EXPIRY,
        };
        let bytes = encode_slice_part(&header, &lying, data)
            .expect("encode")
            .with_signature([0; PART_SIGNATURE_SIZE]);
        deliver(&mut rx, &bytes, t);
    }
    assert_eq!(rx.counters().entries_key_mismatch, 1);
    assert!(upserted_ids(&rx.take_events()).is_empty());
    assert_eq!(rx.partial_count(PEER), 0);
}

/// A slice whose framing contradicts its partial is refused before it is
/// recorded, so the consistent one is still taken.
#[test]
fn a_contradicting_slice_is_refused_and_the_consistent_one_still_lands() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let big = body("big", 2_500);
    let parts = emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &big)],
        EXPIRY,
    );
    let t = now();
    deliver(&mut rx, &parts[0], t);
    // Same key, era, revision and part number 1, but a framing for a
    // longer entry (four slices).
    let longer = body("other", 3_500);
    let packed =
        pack_records(0, &[EntryRecord::upsert(EntryKind::TOOL, "t", &longer)]).expect("pack");
    let PackedPart::Slice { framing, data } = &packed[1] else {
        panic!("slice");
    };
    let header = PartHeader {
        hop_count: 0,
        entity_id: [0xE1; 32],
        scope: 0,
        era: ERA,
        revision: 0,
        part_number: 1,
        part_count: 3,
        expiry: EXPIRY,
    };
    let contradiction = encode_slice_part(&header, framing, data)
        .expect("encode")
        .with_signature([0; PART_SIGNATURE_SIZE]);
    assert_eq!(
        deliver(&mut rx, &contradiction, t),
        PartVerdict::Inconsistent
    );
    deliver(&mut rx, &parts[1], t);
    deliver(&mut rx, &parts[2], t);
    assert_eq!(
        &rx.entry(stream(), key(EntryKind::TOOL, "t"))
            .expect("folded")
            .body[..],
        &big[..]
    );
}

#[test]
fn forgetting_a_peer_releases_its_partials() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let big = body("big", 2_500);
    let parts = emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &big)],
        EXPIRY,
    );
    let t = now();
    deliver(&mut rx, &parts[0], t);
    assert_eq!(rx.partial_count(PEER), 1);
    rx.forget_peer(PEER);
    assert_eq!(rx.partial_count(PEER), 0);
    assert_eq!(rx.partial_bytes(), 0);
    // Another peer's delivery of the whole entry folds it.
    for part in &parts {
        deliver_from(&mut rx, OTHER_PEER, part, t);
    }
    assert!(rx.entry(stream(), key(EntryKind::TOOL, "t")).is_some());
    rx.forget_origin(ORIGIN);
    assert_incomplete_tracked(&rx);
    assert!(rx.era(stream()).is_none());
}

// ─────────────────────────── convergence ───────────────────────────

/// xorshift64*: a seeded generator, so a failure names its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            v.swap(i, self.below(i + 1));
        }
    }
}

/// Random part order, loss and duplication over a random entry set
/// (whole and multi-part entries, upserts and tombstones over three
/// revisions, two delivering peers) always converges to the origin's set
/// once every part is delivered — by re-request rounds driven by
/// `wants()`, as a repair client would.
#[test]
fn any_order_loss_and_duplication_converges_to_the_origins_set() {
    for seed in 1..=200u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let n = 5 + rng.below(40);
        let ids: Vec<String> = (0..n).map(|i| format!("e{i:03}")).collect();
        let sizes: Vec<usize> = (0..n)
            .map(|_| match rng.below(10) {
                0 => 1_100 + rng.below(4_000), // multi-part
                _ => 20 + rng.below(700),
            })
            .collect();
        let bodies: Vec<Vec<u8>> = ids
            .iter()
            .zip(&sizes)
            .map(|(id, len)| body(id, *len))
            .collect();
        let kinds: Vec<EntryKind> = (0..n).map(|_| EntryKind(rng.below(6) as u8)).collect();

        // The origin's set, revision by revision.
        let mut expected: std::collections::BTreeMap<String, (EntryKind, Vec<u8>)> =
            Default::default();
        let mut revisions: Vec<Vec<Vec<u8>>> = Vec::new();
        let rev0: Vec<EntryRecord<'_>> = (0..n)
            .map(|i| EntryRecord::upsert(kinds[i], &ids[i], &bodies[i]))
            .collect();
        for r in &rev0 {
            expected.insert(
                r.id.to_string(),
                (r.kind, r.body.unwrap_or_default().to_vec()),
            );
        }
        revisions.push(emit(ERA, 0, &rev0, EXPIRY));
        let mut diff_bodies: Vec<Vec<u8>> = Vec::new();
        let mut plans: Vec<Vec<(usize, bool)>> = Vec::new();
        for revision in 1..=2u32 {
            let changes: Vec<(usize, bool)> = (0..1 + rng.below(4))
                .map(|_| (rng.below(n), rng.below(3) == 0))
                .collect();
            let mut seen = std::collections::HashSet::new();
            let changes: Vec<(usize, bool)> = changes
                .into_iter()
                .filter(|(i, _)| seen.insert(*i))
                .collect();
            for (i, _) in &changes {
                let len = if rng.below(4) == 0 { 1_500 } else { 80 };
                diff_bodies.push(body(&format!("{}r{revision}", ids[*i]), len));
            }
            plans.push(changes);
        }
        let mut cursor = 0;
        for (r, changes) in plans.iter().enumerate() {
            let revision = r as u32 + 1;
            let mut records = Vec::new();
            for (i, tombstone) in changes {
                let b = &diff_bodies[cursor];
                cursor += 1;
                if *tombstone {
                    records.push(EntryRecord::tombstone(kinds[*i], &ids[*i]));
                    expected.remove(&ids[*i]);
                } else {
                    records.push(EntryRecord::upsert(kinds[*i], &ids[*i], b));
                    expected.insert(ids[*i].clone(), (kinds[*i], b.clone()));
                }
            }
            revisions.push(emit(ERA, revision, &records, EXPIRY));
        }

        // Deliver: shuffled across revisions, ~15 % lost, ~15 % twice,
        // from two peers.
        let all: Vec<&Vec<u8>> = revisions.iter().flatten().collect();
        let mut order: Vec<usize> = (0..all.len()).collect();
        rng.shuffle(&mut order);
        let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
        let t = now();
        for i in order {
            if rng.below(100) < 15 {
                continue;
            }
            let peer = if rng.below(2) == 0 { PEER } else { OTHER_PEER };
            deliver_from(&mut rx, peer, all[i], t);
            if rng.below(100) < 15 {
                deliver_from(&mut rx, peer, all[i], t);
            }
        }
        // The origin's keep-alive names its latest revision, so a revision
        // lost whole is still known to be missing.
        let last = revisions.len() - 1;
        deliver(
            &mut rx,
            &refresh(ERA, last as u32, revisions[last].len() as u16, EXPIRY),
            t,
        );
        // Repair rounds: ask for what is missing, deliver exactly that.
        for _round in 0..20 {
            let wants = rx.wants(stream());
            if wants.is_empty() {
                break;
            }
            for want in wants {
                let parts = &revisions[want.target.revision as usize];
                for (number, part) in parts.iter().enumerate() {
                    if want.wants(number as u16) {
                        deliver(&mut rx, part, t);
                    }
                }
            }
        }
        assert!(rx.is_complete(stream()), "seed {seed}: never completed");
        let got: std::collections::BTreeMap<String, (EntryKind, Vec<u8>)> = rx
            .entries(stream())
            .map(|(_, e)| (e.id.clone(), (e.kind, e.body.to_vec())))
            .collect();
        assert_eq!(got, expected, "seed {seed}: diverged from the origin's set");
        assert_eq!(rx.partial_bytes(), 0, "seed {seed}: nothing left buffered");
    }
}

// ─────────────────────── slice 7: per-stream caps ───────────────────────

/// A stream at its entry cap skips a NEW entry silently (rule 7); an
/// entry it already holds still updates in place, and a byte-cap breach
/// drops the version the skipped upsert superseded. The stream's byte
/// count follows every insert, replacement and removal.
#[test]
fn a_stream_holds_at_most_its_entry_and_byte_caps() {
    let profile = ReceiverProfile {
        max_entries_per_stream: 2,
        max_stream_bytes: 100,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    let (a, b, c) = (body("a", 30), body("b", 30), body("c", 30));
    let records = [
        EntryRecord::upsert(EntryKind::TOOL, "a", &a),
        EntryRecord::upsert(EntryKind::TOOL, "b", &b),
        EntryRecord::upsert(EntryKind::TOOL, "c", &c),
    ];
    for part in emit(ERA, 0, &records, EXPIRY) {
        assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    }
    assert_eq!(held_ids(&rx), ["a", "b"], "the third entry is past the cap");
    assert_eq!(upserted_ids(&rx.take_events()), ["a", "b"]);
    assert_eq!(rx.counters().records_over_stream_budget, 1);
    assert_eq!(rx.stream_bytes(stream()), 60);
    assert!(
        !rx.is_complete(stream()),
        "a skipped entry is not held: the stream is not complete"
    );

    // An entry already held may change at the cap.
    let a2 = body("a2", 40);
    for part in emit(
        ERA,
        1,
        &[EntryRecord::upsert(EntryKind::TOOL, "a", &a2)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert_eq!(upserted_ids(&rx.take_events()), ["a"]);
    assert_eq!(rx.stream_bytes(stream()), 70);

    // Past the byte cap: skipped, and the superseded version leaves.
    let b2 = body("b2", 80);
    for part in emit(
        ERA,
        2,
        &[EntryRecord::upsert(EntryKind::TOOL, "b", &b2)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert_eq!(
        removed(&rx.take_events()),
        [("b".to_string(), RemovalReason::OverBudget)]
    );
    assert_eq!(held_ids(&rx), ["a"]);
    assert_eq!(rx.stream_bytes(stream()), 40);
    assert_eq!(rx.counters().records_over_stream_budget, 2);

    // A tombstone frees its bytes.
    for part in emit(
        ERA,
        3,
        &[EntryRecord::tombstone(EntryKind::TOOL, "a")],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert_eq!(rx.stream_bytes(stream()), 0);
}

/// `holds_part` is true exactly for a part of the stream's current era
/// that arrived — the pre-verification dedup a caller keys on.
#[test]
fn holds_part_names_exactly_what_arrived() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let one = body("one", 600);
    let two = body("two", 600);
    let parts = emit(
        ERA,
        0,
        &[
            EntryRecord::upsert(EntryKind::TOOL, "one", &one),
            EntryRecord::upsert(EntryKind::TOOL, "two", &two),
        ],
        EXPIRY,
    );
    assert_eq!(parts.len(), 2);
    assert!(!rx.holds_part(stream(), ERA, 0, 0));
    deliver(&mut rx, &parts[1], now());
    assert!(rx.holds_part(stream(), ERA, 0, 1));
    assert!(!rx.holds_part(stream(), ERA, 0, 0), "not yet arrived");
    assert!(!rx.holds_part(stream(), ERA + 1, 0, 1), "another era");
    assert!(!rx.holds_part(stream(), ERA, 1, 1), "another revision");
    assert!(!rx.holds_part(stream(), ERA, 0, 9), "past the part count");
}

// ─────────────── review of #1615: what junk parts may cost ───────────────

/// A refresh of `origin`'s stream naming `part_count` parts.
fn junk_refresh(part_count: u16, revision: u32, expiry: u32) -> Vec<u8> {
    refresh(ERA, revision, part_count, expiry)
}

fn deliver_as(rx: &mut CapPartReceiver, origin: u64, part: &[u8], now: Now) -> PartVerdict {
    let decoded = Part::decode(part).expect("a well-formed part");
    let verdict = rx.receive(PEER, origin, &decoded, now);
    assert_incomplete_tracked(rx);
    verdict
}

/// The review's flood: verified refreshes from ever new origins, each
/// naming a large part count and an expiry that never comes. The
/// receiver holds at most `max_streams` streams; a stream holding
/// entries outlives every one that holds none (the least useful goes
/// first), and its entries leave with an event only when it goes itself.
#[test]
fn a_flood_of_new_streams_is_held_to_the_stream_cap() {
    let profile = ReceiverProfile {
        max_streams: 4,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    let tool = body("t", 40);
    for part in emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &tool)],
        EXPIRY,
    ) {
        assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    }
    rx.take_events();
    for junk in 0..100u64 {
        let part = junk_refresh(30_000, 0, u32::MAX);
        assert_eq!(
            deliver_as(&mut rx, 0xBAD0_0000 + junk, &part, later(now(), junk)),
            PartVerdict::Accepted
        );
        assert!(rx.streams().count() <= 4, "held to the cap at every step");
    }
    assert_eq!(rx.counters().streams_evicted, 97);
    assert!(
        rx.streams().any(|s| s == stream()),
        "the stream holding an entry is not the least useful"
    );
    assert_eq!(held_ids(&rx), ["t"]);
    assert!(
        rx.take_events().is_empty(),
        "entry-less streams leave silently"
    );

    // With nothing but populated streams left to choose from, the least
    // recently touched goes, and its entries leave with it.
    let profile = ReceiverProfile {
        max_streams: 1,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    for part in emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &tool)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert!(rx.is_complete(stream()));
    rx.take_events();
    deliver_as(&mut rx, 0xBAD0_0001, &junk_refresh(1, 0, EXPIRY), now());
    let events = rx.take_events();
    assert_eq!(
        removed(&events),
        [("t".to_string(), RemovalReason::Evicted)]
    );
    assert!(events.iter().any(|e| matches!(
        e,
        ReceiverEvent::CompletenessChanged {
            complete: false,
            ..
        }
    )));
    assert!(rx.era(stream()).is_none());
}

/// A part naming more parts than a stream may track is refused before
/// any state is made for it; a stream's revisions together stay within
/// `max_parts_per_stream`.
#[test]
fn a_stream_tracks_at_most_its_part_budget() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    assert_eq!(
        deliver(&mut rx, &junk_refresh(u16::MAX, 255, u32::MAX), now()),
        PartVerdict::OverBudget
    );
    assert_eq!(rx.streams().count(), 0, "no stream for a refused part");

    let half = (ReceiverProfile::NATIVE.max_parts_per_stream / 2) as u16;
    assert_eq!(
        deliver(&mut rx, &junk_refresh(half, 0, EXPIRY), now()),
        PartVerdict::Accepted
    );
    assert_eq!(
        deliver(&mut rx, &junk_refresh(half, 1, EXPIRY), now()),
        PartVerdict::Accepted
    );
    assert_eq!(
        deliver(&mut rx, &junk_refresh(1, 2, EXPIRY), now()),
        PartVerdict::OverBudget,
        "a third revision would take the stream past its budget"
    );
    // A revision already tracked still takes parts.
    assert_eq!(
        deliver(&mut rx, &junk_refresh(half, 1, EXPIRY + 1), now()),
        PartVerdict::Accepted
    );
}

/// A part's signed expiry is held to `max_ttl_secs` from its arrival:
/// a stream claiming to live forever is reclaimed a day later like any
/// other, and its entries carry the clamped expiry.
#[test]
fn an_expiry_past_the_maximum_ttl_is_clamped() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let tool = body("t", 40);
    for part in emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &tool)],
        u32::MAX,
    ) {
        assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    }
    let max = ReceiverProfile::NATIVE.max_ttl_secs;
    let clamped = (now().unix_ms / 1_000) as u32 + max;
    let held: Vec<u32> = rx.entries(stream()).map(|(_, e)| e.expiry).collect();
    assert_eq!(held, [clamped]);
    assert_eq!(
        ReceiverProfile::NATIVE.clamp_expiry(EXPIRY, now()),
        EXPIRY,
        "an ordinary expiry is untouched"
    );

    // A refresh-only stream from another origin, also "forever".
    deliver_as(&mut rx, 0xBAD0_0002, &junk_refresh(4, 0, u32::MAX), now());
    assert_eq!(rx.streams().count(), 2);
    rx.tick(later(now(), u64::from(max) * 1_000 - 1_000));
    assert_eq!(rx.streams().count(), 2, "held until the clamped expiry");
    rx.tick(later(now(), u64::from(max) * 1_000 + 1_000));
    assert_eq!(rx.streams().count(), 0, "both reclaimed at the clamp");
}

/// Entries and tombstones count together against the entry cap: a
/// tombstone for an entry never held, at the cap, takes no place in it.
#[test]
fn tombstones_count_against_the_entry_cap() {
    let profile = ReceiverProfile {
        max_entries_per_stream: 2,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    let records = [
        EntryRecord::tombstone(EntryKind::TOOL, "x"),
        EntryRecord::tombstone(EntryKind::TOOL, "y"),
        EntryRecord::tombstone(EntryKind::TOOL, "z"),
    ];
    for part in emit(ERA, 0, &records, EXPIRY) {
        deliver(&mut rx, &part, now());
    }
    assert_eq!(rx.counters().records_over_stream_budget, 1);
    let a = body("a", 30);
    for part in emit(
        ERA,
        1,
        &[EntryRecord::upsert(EntryKind::TOOL, "a", &a)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert!(held_ids(&rx).is_empty(), "the cap is full of tombstones");
    // A tombstoned key may come back: its tombstone makes way.
    let x = body("x", 30);
    for part in emit(
        ERA,
        2,
        &[EntryRecord::upsert(EntryKind::TOOL, "x", &x)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert_eq!(held_ids(&rx), ["x"]);
}

/// The missing runs of a bitmap spanning several words, with whole
/// words held, whole words missing and runs crossing word edges.
#[test]
fn missing_runs_cross_word_edges() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let count = 200u16;
    let held: Vec<u16> = (0..64).chain(70..140).chain([199]).collect();
    let one = body("p", 20);
    for &number in &held {
        let header = PartHeader {
            hop_count: 0,
            entity_id: [0xE1; 32],
            scope: 0,
            era: ERA,
            revision: 0,
            part_number: number,
            part_count: count,
            expiry: EXPIRY,
        };
        let id = format!("p{number}");
        let part = encode_records_part(&header, &[EntryRecord::upsert(EntryKind::TOOL, &id, &one)])
            .expect("encode")
            .with_signature([0x5A; PART_SIGNATURE_SIZE]);
        assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    }
    let missing = rx.missing(stream());
    assert_eq!(missing.len(), 1);
    assert_eq!(
        missing[0].ranges,
        [PartRange::new(64, 69), PartRange::new(140, 198)]
    );
}

// ─────────────── review of #1615: records refused here ───────────────

/// A record this receiver skips over its stream budget keeps the stream
/// incomplete while the refusal stands — every part arrived, but what the
/// origin asserts for that entry is not held, so a miss on it is no
/// evidence (decision 2). It is complete again once a newer record of
/// the key is held, or a new era that does not re-assert it is complete.
#[test]
fn a_record_refused_here_keeps_the_stream_incomplete_until_it_no_longer_stands() {
    let profile = ReceiverProfile {
        max_stream_bytes: 100,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    let send = |rx: &mut CapPartReceiver, era: u64, revision: u32, records: &[EntryRecord<'_>]| {
        for part in emit(era, revision, records, EXPIRY) {
            assert_eq!(deliver(rx, &part, now()), PartVerdict::Accepted);
        }
    };
    let (a, b, small_b, wide_a) = (body("a", 60), body("b", 60), body("b", 30), body("a", 80));
    send(
        &mut rx,
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "a", &a)],
    );
    assert!(rx.is_complete(stream()));

    send(
        &mut rx,
        ERA,
        1,
        &[EntryRecord::upsert(EntryKind::TOOL, "b", &b)],
    );
    assert!(!rx.is_complete(stream()), "b is refused here");
    assert!(
        rx.missing(stream()).is_empty(),
        "and there is nothing to repair"
    );

    send(
        &mut rx,
        ERA,
        2,
        &[EntryRecord::upsert(EntryKind::TOOL, "b", &small_b)],
    );
    assert!(rx.is_complete(stream()), "the newer b is held");

    // A newer `a` over the budget: refused, and the `a` it supersedes
    // leaves (the origin no longer asserts it).
    rx.take_events();
    send(
        &mut rx,
        ERA,
        3,
        &[EntryRecord::upsert(EntryKind::TOOL, "a", &wide_a)],
    );
    assert_eq!(
        removed(&rx.take_events()),
        [("a".to_string(), RemovalReason::OverBudget)]
    );
    assert!(!rx.is_complete(stream()));

    // A new era asserting only `b`: once its revision 0 is complete the
    // old era's refusal is swept with it.
    send(
        &mut rx,
        ERA + 1,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "b", &small_b)],
    );
    assert!(rx.is_complete(stream()));
    assert_eq!(held_ids(&rx), ["b"]);
}

/// An entry over `max_entry_bytes` that supersedes a held version: the
/// held version leaves and the stream is incomplete until the origin
/// removes the entry. One outside the receiver's interest is skipped for
/// that, and leaves the stream complete.
#[test]
fn an_oversize_newer_version_drops_the_old_and_keeps_the_stream_incomplete() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::EMBEDDED);
    let (small, huge) = (body("t", 40), body("t", 20 * 1024));
    for part in emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &small)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert!(rx.is_complete(stream()));
    rx.take_events();
    for part in emit(
        ERA,
        1,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &huge)],
        EXPIRY,
    ) {
        assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    }
    assert_eq!(
        removed(&rx.take_events()),
        [("t".to_string(), RemovalReason::OverBudget)],
        "the superseded small `t` is not held on"
    );
    assert!(!rx.is_complete(stream()));
    for part in emit(
        ERA,
        2,
        &[EntryRecord::tombstone(EntryKind::TOOL, "t")],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert!(rx.is_complete(stream()), "the origin removed it");

    // Outside the interest: skipped for that, not refused.
    let mut rx = CapPartReceiver::new(ReceiverProfile::EMBEDDED)
        .with_interest(KindInterest::only(&[EntryKind::NODE]));
    for part in emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::TOOL, "t", &huge)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, now());
    }
    assert!(rx.is_complete(stream()));
}

/// A refresh extends a refusal as it extends the entry it stands for —
/// the origin still asserts it — so the stream does not turn complete
/// when the refused record's first expiry passes.
#[test]
fn a_refresh_extends_a_refusal_like_an_entry() {
    let profile = ReceiverProfile {
        max_stream_bytes: 100,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    let (a, b) = (body("a", 60), body("b", 60));
    let records = [
        EntryRecord::upsert(EntryKind::TOOL, "a", &a),
        EntryRecord::upsert(EntryKind::TOOL, "b", &b),
    ];
    let parts = emit(ERA, 0, &records, EXPIRY);
    for part in &parts {
        deliver(&mut rx, part, now());
    }
    assert!(!rx.is_complete(stream()), "b is refused here");
    let count = parts.len() as u16;
    assert_eq!(
        deliver(&mut rx, &refresh(ERA, 0, count, EXPIRY + 600), now()),
        PartVerdict::Accepted
    );
    let past_first_expiry = Now {
        mono_ms: now().mono_ms + 1,
        unix_ms: (u64::from(EXPIRY) + 1) * 1_000,
    };
    rx.tick(past_first_expiry);
    assert_eq!(held_ids(&rx), ["a"], "the refresh kept a");
    assert!(
        !rx.is_complete(stream()),
        "and kept b's refusal: the origin still asserts b"
    );
}

// ─────── review of #1617: what of a missing revision is overdue ───────

/// A revision of 300 parts whose flow paused after part 19, part 7 lost
/// on the way: parts arrived one every 40 ms. Its missing parts are
/// overdue once the stream has been quiet as long as they would take at
/// that pace (pauses left out), held to the bounds: the hole (one part,
/// 40 ms) at the minimum, the tail (281 parts, 11 s) only at the maximum.
/// A revision whose count is unknown, or with one arrival, has no pace:
/// all of it at the minimum.
#[test]
fn a_missing_revision_is_overdue_at_the_pace_it_flowed_holes_first() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let one = body("p", 20);
    let part = |number: u16| {
        let header = PartHeader {
            hop_count: 0,
            entity_id: [0xE1; 32],
            scope: 0,
            era: ERA,
            revision: 0,
            part_number: number,
            part_count: 300,
            expiry: EXPIRY,
        };
        let id = format!("p{number}");
        encode_records_part(&header, &[EntryRecord::upsert(EntryKind::TOOL, &id, &one)])
            .expect("encode")
            .with_signature([0x5A; PART_SIGNATURE_SIZE])
    };
    let t = now();
    // Part 0, then a pause (left out of the pace), then 1..=19 but 7.
    deliver(&mut rx, &part(0), t);
    for n in (1..20u16).filter(|n| *n != 7) {
        let at = later(t, 2_000 + 40 * u64::from(n));
        assert_eq!(deliver(&mut rx, &part(n), at), PartVerdict::Accepted);
    }
    let missing = rx.missing(stream()).remove(0);
    assert_eq!(missing.arrivals, 19);
    assert_eq!(missing.highest_arrived, Some(19));
    // 16 gaps of 40 ms and one of 80 ms (over the lost part 7); the
    // 2,040 ms pause after part 0 is not the pace.
    assert_eq!(missing.flowing_ms, 16 * 40 + 80);
    let hole = [PartRange::single(7)];
    let all = [PartRange::single(7), PartRange::new(20, 299)];
    let asked = |quiet: u64| missing.overdue(quiet, 500, 5_000).map(|m| m.ranges);
    assert_eq!(asked(499), None, "nothing inside the minimum");
    assert_eq!(asked(500).as_deref(), Some(&hole[..]), "the hole first");
    assert_eq!(asked(4_999).as_deref(), Some(&hole[..]), "the tail on time");
    assert_eq!(
        asked(5_000).as_deref(),
        Some(&all[..]),
        "everything at the cap"
    );
    // A flow at a fast pace: the tail is due at the minimum too.
    let fast = MissingRevision {
        flowing_ms: 18,
        ..missing.clone()
    };
    assert_eq!(
        fast.overdue(500, 500, 5_000).map(|m| m.ranges).as_deref(),
        Some(&all[..])
    );
    // No pace: everything at the minimum.
    let unknown = MissingRevision {
        count_known: false,
        ..missing.clone()
    };
    assert_eq!(unknown.overdue(499, 500, 5_000), None);
    assert_eq!(unknown.overdue(500, 500, 5_000), Some(unknown.clone()));
    let lone = MissingRevision {
        arrivals: 1,
        ..missing
    };
    assert_eq!(lone.overdue(500, 500, 5_000), Some(lone.clone()));
}

/// Entries expire on whole unix seconds, so the walk over every stream runs
/// on the first tick of a second and not again until the next. Walking it on
/// every 50 ms tick cost 15 ms a pass at 20,000 origins.
#[test]
fn the_stream_sweep_runs_once_per_unix_second() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let t = now();
    let node = body("node", 100);
    for part in emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::NODE, "", &node)],
        EXPIRY,
    ) {
        assert_eq!(deliver(&mut rx, &part, t), PartVerdict::Accepted);
    }
    rx.tick(t);
    rx.take_events();

    // Age the entry behind the receiver's back: only a walk can notice.
    rx.age_entries_for_test();
    for ms in [50, 500, 950] {
        rx.tick(later(t, ms));
        assert_eq!(held_ids(&rx), vec![""], "no walk within the second");
    }
    rx.tick(later(t, 1_000));
    assert!(held_ids(&rx).is_empty(), "the next second walks");
    assert_eq!(
        removed(&rx.take_events()),
        vec![(String::new(), RemovalReason::Expired)]
    );

    // A clock stepped back is another second, so it walks too.
    for part in emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::NODE, "", &node)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, t);
    }
    rx.age_entries_for_test();
    rx.tick(t);
    assert!(held_ids(&rx).is_empty(), "a backward step walks");
}

/// The real deadline still holds to the tick: the first tick at or after an
/// entry's expiry removes it.
#[test]
fn an_entry_leaves_on_the_first_tick_of_its_expiry_second() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let t = now();
    let node = body("node", 100);
    for part in emit(
        ERA,
        0,
        &[EntryRecord::upsert(EntryKind::NODE, "", &node)],
        EXPIRY,
    ) {
        deliver(&mut rx, &part, t);
    }
    let deadline = u64::from(EXPIRY) * 1_000 - t.unix_ms;
    for ms in [deadline - 1_000, deadline - 50, deadline - 1] {
        rx.tick(later(t, ms));
        assert_eq!(held_ids(&rx), vec![""]);
    }
    rx.tick(later(t, deadline));
    assert!(held_ids(&rx).is_empty());
}

/// A stream full at `cap` refuses `c` (or has not heard of it), then hears
/// that `c` was removed, and only then the older revision that has it, by
/// which time there is room.
fn removed_while_full(cap: usize, refused_first: bool) -> CapPartReceiver {
    let profile = ReceiverProfile {
        max_entries_per_stream: cap,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    let t = now();
    let soon = (t.unix_ms / 1_000) as u32 + 10;
    let (a, c) = (body("a", 30), body("c", 30));
    let has_c = [EntryRecord::upsert(EntryKind::TOOL, "c", &c)];
    let send = |rx: &mut CapPartReceiver, revision, records: &[EntryRecord<'_>], expiry, at| {
        for part in emit(ERA, revision, records, expiry) {
            assert_eq!(deliver(rx, &part, at), PartVerdict::Accepted);
        }
    };
    let holds_a = [EntryRecord::upsert(EntryKind::TOOL, "a", &a)];
    send(&mut rx, 0, &holds_a, soon, t);
    let first = if refused_first { &has_c } else { &holds_a };
    send(&mut rx, 1, first, soon, t);
    let gone = [EntryRecord::tombstone(EntryKind::TOOL, "c")];
    send(&mut rx, 3, &gone, EXPIRY, t);
    assert!(!rx.is_complete(stream()), "revision 2 is missing");

    let t = later(t, 11_000);
    rx.tick(t);
    assert!(held_ids(&rx).is_empty(), "a expired, which makes room");
    send(&mut rx, 2, &has_c, EXPIRY, t);
    rx
}

/// A removal is remembered though the stream was full when it came: an older
/// record that arrives late does not bring the entry back. All that is missing
/// then is the revision that had said `a`, which expired.
#[test]
fn an_entry_removed_while_the_stream_was_full_does_not_come_back() {
    for cap in [1, 8] {
        for refused_first in [true, false] {
            let rx = removed_while_full(cap, refused_first);
            assert!(held_ids(&rx).is_empty(), "cap {cap}, {refused_first}");
            let missing = rx.missing(stream());
            assert_eq!(missing.len(), 1, "cap {cap}, {refused_first}");
            assert_eq!(missing[0].revision, u32::from(!refused_first));
            assert_incomplete_tracked(&rx);
        }
    }
}

/// A removal remembered so makes way for a newer version of the entry, and
/// goes with its expiry like any tombstone.
#[test]
fn a_removal_remembered_past_the_cap_yields_to_a_newer_record_and_expires() {
    let mut rx = removed_while_full(1, true);
    let c = body("c", 30);
    let again = [EntryRecord::upsert(EntryKind::TOOL, "c", &c)];
    for part in emit(ERA, 4, &again, EXPIRY) {
        deliver(&mut rx, &part, later(now(), 12_000));
    }
    assert_eq!(held_ids(&rx), ["c"]);

    let mut rx = removed_while_full(1, true);
    let deadline = u64::from(EXPIRY) * 1_000 - now().unix_ms;
    rx.tick(later(now(), deadline));
    assert_eq!(rx.streams().count(), 0, "nothing is left of the stream");
}

/// A refresh extends a removal remembered past the cap, like any tombstone:
/// an older record that arrives after the first expiry does not bring the
/// entry back either.
#[test]
fn a_refresh_extends_a_removal_remembered_past_the_cap() {
    let profile = ReceiverProfile {
        max_entries_per_stream: 1,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    let c = body("c", 30);
    let (has_a, has_c, gone) = (
        [EntryRecord::upsert(EntryKind::TOOL, "a", &c)],
        [EntryRecord::upsert(EntryKind::TOOL, "c", &c)],
        [EntryRecord::tombstone(EntryKind::TOOL, "c")],
    );
    for (revision, records) in [(0, &has_a), (2, &gone)] {
        for part in emit(ERA, revision, records, EXPIRY) {
            assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
        }
    }
    let part = refresh(ERA, 2, 1, EXPIRY + 600);
    assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    // Revision 3 removes `a`, which makes room, and the first expiry passes.
    let gone = [EntryRecord::tombstone(EntryKind::TOOL, "a")];
    for part in emit(ERA, 3, &gone, EXPIRY) {
        assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    }
    let past = later(now(), u64::from(EXPIRY) * 1_000 - now().unix_ms + 1_000);
    rx.tick(past);
    assert!(held_ids(&rx).is_empty());
    for part in emit(ERA, 1, &has_c, EXPIRY + 600) {
        assert_eq!(deliver(&mut rx, &part, past), PartVerdict::Accepted);
    }
    assert!(held_ids(&rx).is_empty(), "revision 2 removed it");
}

/// What is remembered is bounded: past the cap a removal is not, and the
/// stream says that it may be wrong instead.
#[test]
fn removals_past_what_is_remembered_leave_the_stream_incomplete() {
    let profile = ReceiverProfile {
        max_entries_per_stream: 2,
        ..ReceiverProfile::NATIVE
    };
    let mut rx = CapPartReceiver::new(profile);
    let gone = |ids: &[&'static str]| {
        ids.iter()
            .map(|id| EntryRecord::tombstone(EntryKind::TOOL, id))
            .collect::<Vec<_>>()
    };
    // Two that fill the stream, then two past it.
    for (revision, ids, complete) in [
        (0, &["w", "x"][..], true),
        (1, &["y", "z"], true),
        (2, &["v"], false),
    ] {
        for part in emit(ERA, revision, &gone(ids), EXPIRY) {
            deliver(&mut rx, &part, now());
        }
        assert_eq!(rx.is_complete(stream()), complete, "revision {revision}");
    }
    // The next era starts afresh.
    for part in emit(ERA + 1, 0, &gone(&["w"]), EXPIRY) {
        deliver(&mut rx, &part, now());
    }
    assert!(rx.is_complete(stream()));
}

/// The clock steps back to before a second that was swept, a part arrives
/// that expires by that second, and no tick runs until the clock is there
/// again. That tick sweeps.
#[test]
fn a_second_swept_before_the_clock_stepped_back_is_swept_again() {
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let ahead = later(now(), 60_000);
    rx.tick(ahead);
    let node = body("node", 100);
    let expiry = (ahead.unix_ms / 1_000) as u32;
    let records = [EntryRecord::upsert(EntryKind::NODE, "", &node)];
    for part in emit(ERA, 0, &records, expiry) {
        assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    }
    assert_eq!(held_ids(&rx), [""]);
    rx.tick(ahead);
    assert!(held_ids(&rx).is_empty(), "expired by the second it is");
}

// ──────────────── expiries that go back between revisions ────────────────

/// An expiry that has passed a minute after `now()`.
const SOON: u32 = EXPIRY - 250;

fn tool<'a>(id: &'a str, body: &'a [u8]) -> EntryRecord<'a> {
    EntryRecord::upsert(EntryKind::TOOL, id, body)
}

fn gone(id: &str) -> EntryRecord<'_> {
    EntryRecord::tombstone(EntryKind::TOOL, id)
}

/// Deliver revision `revision` of `ERA`, one part.
fn give(
    rx: &mut CapPartReceiver,
    revision: u32,
    records: &[EntryRecord<'_>],
    expiry: u32,
    at: Now,
) {
    for part in emit(ERA, revision, records, expiry) {
        assert_eq!(deliver(rx, &part, at), PartVerdict::Accepted);
    }
}

/// An origin should not sign a record with an earlier expiry than one it
/// replaces. If it does, a removal still keeps an older record out for as
/// long as it would have stood itself: when the record that brought the
/// entry back has expired, when the removal arrived after that record, and
/// when a shorter removal took its place.
///
/// Inverse: forget the removal with the record that replaced it. The late
/// revision 0 brings `k` back.
#[test]
fn a_removal_outlasts_a_shorter_lived_record_that_replaced_it() {
    let b = body("b", 50);
    let expired = later(now(), 60_000);
    for order in [[1, 2], [2, 1]] {
        for second in [tool("k", &b), gone("k")] {
            let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
            for revision in order {
                match revision {
                    1 => give(&mut rx, 1, &[gone("k")], EXPIRY, now()),
                    _ => give(&mut rx, 2, &[second], SOON, now()),
                }
            }
            assert_eq!(held_ids(&rx).len(), usize::from(!second.is_tombstone()));
            rx.tick(expired);
            assert!(held_ids(&rx).is_empty(), "revision 2 has expired");
            give(&mut rx, 0, &[tool("k", &b)], EXPIRY, expired);
            assert!(held_ids(&rx).is_empty(), "revision 1 had removed it");
            // What only revision 2 said has expired: that is asked for again,
            // and taken.
            let missing = rx.missing(stream());
            assert!(!missing.is_empty() || second.is_tombstone());
            for m in missing {
                assert_eq!(m.revision, 2);
                give(&mut rx, 2, &[second], EXPIRY, expired);
            }
            assert_eq!(held_ids(&rx).len(), usize::from(!second.is_tombstone()));
            assert!(rx.is_complete(stream()));
            // A newer record is news all the same.
            give(&mut rx, 3, &[tool("k", &b)], EXPIRY, expired);
            assert_eq!(held_ids(&rx), ["k"]);
            assert!(rx.is_complete(stream()));
        }
    }
}

/// A removal signed for less long than the entry it removes keeps that
/// entry's older versions out for as long as the entry would have stood.
#[test]
fn a_short_removal_lasts_as_long_as_what_it_removed() {
    let (a, b) = (body("a", 50), body("b", 50));
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    give(&mut rx, 1, &[tool("k", &b)], EXPIRY, now());
    give(&mut rx, 2, &[gone("k")], SOON, now());
    let expired = later(now(), 60_000);
    rx.tick(expired);
    give(&mut rx, 0, &[tool("k", &a)], EXPIRY, expired);
    assert!(held_ids(&rx).is_empty());
    assert!(rx.is_complete(stream()));
}

/// What is remembered that way is bounded with the rest. Past the bound the
/// stream is not complete until its era ends. For an origin whose expiries do
/// not go back nothing is remembered that way, however often entries come and
/// go.
#[test]
fn removals_that_outlast_their_records_are_bounded() {
    let profile = ReceiverProfile {
        max_entries_per_stream: 2,
        ..ReceiverProfile::NATIVE
    };
    let b = body("b", 50);
    for (expiry, complete) in [(EXPIRY, true), (SOON, false)] {
        let mut rx = CapPartReceiver::new(profile);
        give(&mut rx, 0, &[tool("a", &b)], EXPIRY, now());
        for round in 0..5 {
            let r = 2 * round;
            give(&mut rx, r + 1, &[gone("a"), gone("b")], EXPIRY, now());
            let both = [tool("a", &b), tool("b", &b)];
            give(&mut rx, r + 2, &both, expiry, now());
        }
        assert!(rx.is_complete(stream()), "two keys can be remembered");
        // Two more removals fit only where none is.
        give(&mut rx, 11, &[gone("c"), gone("d")], EXPIRY, now());
        assert_eq!(held_ids(&rx), ["a", "b"]);
        assert_eq!(rx.is_complete(stream()), complete);
        for part in emit(ERA + 1, 0, &[tool("a", &b)], EXPIRY) {
            deliver(&mut rx, &part, now());
        }
        assert!(rx.is_complete(stream()), "until the era ends");
    }
}

// ──────────── what expires while its stream stands ────────────

/// A peer loses revision 0 and every refresh. The removal in revision 1
/// expires, revision 2 still stands, and then a renewed revision 0 brings the
/// removed entry back. The stream does not say that it is complete: it asks
/// for revision 1 again, and with that the entry goes.
///
/// Inverse: keep revision 1 as received. `k` is back, and the stream says
/// that it is complete.
#[test]
fn a_removal_that_expired_is_asked_for_again() {
    let b = body("b", 50);
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let later_on = EXPIRY + 300;
    give(&mut rx, 1, &[gone("k")], EXPIRY, now());
    give(&mut rx, 2, &[tool("m", &b)], later_on, now());
    let t = later(now(), 310_000);
    rx.tick(t);
    give(&mut rx, 0, &[tool("k", &b)], later_on, t);
    assert_eq!(held_ids(&rx), ["k", "m"], "nothing here says otherwise");
    assert!(!rx.is_complete(stream()));
    let missing: Vec<u32> = rx.missing(stream()).iter().map(|m| m.revision).collect();
    assert_eq!(missing, [1]);
    give(&mut rx, 1, &[gone("k")], later_on, t);
    assert_eq!(held_ids(&rx), ["m"]);
    assert!(rx.is_complete(stream()));
}

/// Contact is lost for longer than a TTL. What expires meanwhile makes the
/// stream incomplete, and nobody is asked for it: the origin may be gone. If
/// it is, the stream ends like any other. If a refresh comes, what expired is
/// missing, and nothing else is.
#[test]
fn what_expired_is_asked_for_once_the_stream_is_heard_of_again() {
    let b = body("b", 50);
    let long = EXPIRY + 60;
    for origin_lives in [true, false] {
        let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
        give(&mut rx, 0, &[tool("a", &b), tool("b", &b)], EXPIRY, now());
        give(&mut rx, 1, &[tool("b", &b)], long, now());
        assert!(rx.is_complete(stream()));
        rx.take_events();

        let t = later(now(), 310_000);
        rx.tick(t);
        assert_eq!(held_ids(&rx), ["b"]);
        assert!(!rx.is_complete(stream()));
        assert!(rx.missing(stream()).is_empty(), "nobody is asked yet");
        assert!(!rx.holds_part(stream(), ERA, 0, 0), "a copy is welcome");
        assert!(rx.holds_part(stream(), ERA, 1, 0));
        rx.tick(later(t, 1_000));
        assert_eq!(
            rx.take_events().len(),
            2,
            "one entry left, and that is news once"
        );

        if origin_lives {
            assert_eq!(
                deliver(&mut rx, &refresh(ERA, 1, 1, EXPIRY + 600), t),
                PartVerdict::Accepted
            );
            let wants = rx.wants(stream());
            assert_eq!(wants.len(), 1);
            assert_eq!(wants[0].target.revision, 0);
            give(&mut rx, 0, &[tool("a", &b), tool("b", &b)], EXPIRY + 600, t);
            assert_eq!(held_ids(&rx), ["a", "b"]);
            assert!(rx.is_complete(stream()));
            assert!(rx.wants(stream()).is_empty());
        } else {
            let end = later(t, 60_000);
            rx.tick(end);
            assert_eq!(rx.streams().count(), 0, "it ended");
        }
    }
}

/// A copy of a part that stands is word of the stream too, also if this peer
/// has that part; and so is a new copy of what expired.
#[test]
fn any_part_of_the_era_is_word_of_the_stream() {
    let b = body("b", 50);
    let long = EXPIRY + 60;
    for revision in [0, 1] {
        let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
        give(&mut rx, 0, &[tool("a", &b)], EXPIRY, now());
        give(&mut rx, 1, &[tool("b", &b)], long, now());
        let t = later(now(), 310_000);
        rx.tick(t);
        let id = ["a", "b"][revision as usize];
        let copy = emit(ERA, revision, &[tool(id, &b)], long).remove(0);
        let verdict = deliver(&mut rx, &copy, t);
        if revision == 0 {
            assert_eq!(verdict, PartVerdict::Accepted);
            assert!(rx.is_complete(stream()));
        } else {
            assert_eq!(verdict, PartVerdict::Duplicate);
            assert_eq!(rx.missing(stream()).len(), 1);
        }
    }
}

/// Refreshes do not extend an era from the future, so its entries expire
/// however often it is heard of. The stream says that it is not complete, and
/// does not ask for the era time and again.
#[test]
fn an_era_from_the_future_is_not_asked_for_again() {
    let b = body("b", 50);
    let mut rx = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let era = ERA + 60_000;
    for part in emit(era, 0, &[tool("a", &b)], EXPIRY) {
        assert_eq!(deliver(&mut rx, &part, now()), PartVerdict::Accepted);
    }
    deliver(&mut rx, &refresh(era, 0, 1, EXPIRY + 150), now());
    assert!(rx.is_complete(stream()));
    let t = later(now(), 310_000);
    rx.tick(t);
    deliver(&mut rx, &refresh(era, 0, 1, EXPIRY + 300), t);
    assert!(held_ids(&rx).is_empty());
    assert!(!rx.is_complete(stream()));
    assert!(rx.missing(stream()).is_empty());
}
