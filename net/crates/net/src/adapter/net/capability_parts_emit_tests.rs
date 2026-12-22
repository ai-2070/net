//! Unit witnesses of the origin's part emitter (slice 5).

use super::*;
use crate::adapter::net::identity::EntityKeypair;
use bytes::Bytes;
use net_wire::cap_part::{
    CapPartReceiver, Emitted, EntryKind, Now, Part, PartPayload, PartRange, ReceiverProfile,
    RevisionId, StreamId, Want, COMPACT_AFTER_REVISIONS,
};

const NOW_MS: u64 = 1_800_000_000_000;
const TTL: u32 = 300;

struct Origin {
    kp: EntityKeypair,
    emitter: PartEmitter,
    version: u64,
}

impl Origin {
    fn new() -> Self {
        Self {
            kp: EntityKeypair::generate(),
            emitter: PartEmitter::new(),
            version: 0,
        }
    }

    fn id(&self) -> u64 {
        self.kp.node_id()
    }

    fn sync_at(&mut self, entries: &[EmitEntry], fence: &[u8], now_ms: u64) -> Emitted {
        self.version += 1;
        let kp = self.kp.clone();
        let sign = move |m: &[u8]| kp.sign(m).to_bytes();
        let expiry = (now_ms / 1_000) as u32 + TTL;
        self.emitter
            .sync(
                self.kp.entity_id().0,
                self.kp.node_id(),
                self.version,
                entries,
                fence,
                expiry,
                TTL,
                now_ms,
                &sign,
            )
            .expect("sync")
    }

    /// What a node does before it hands out parts of the era.
    fn renew(&mut self) {
        let kp = self.kp.clone();
        self.emitter
            .renew_held(&move |m: &[u8]| kp.sign(m).to_bytes())
            .expect("renew");
    }

    fn sync(&mut self, entries: &[EmitEntry]) -> Emitted {
        self.sync_at(entries, b"", NOW_MS)
    }
}

fn entry(kind: EntryKind, id: &str, body: &str) -> EmitEntry {
    EmitEntry {
        kind,
        id: id.to_owned(),
        body: body.as_bytes().to_vec(),
    }
}

fn set(tools: impl IntoIterator<Item = usize>) -> Vec<EmitEntry> {
    let mut out = vec![entry(EntryKind::NODE, "", "{\"tags\":[]}")];
    out.extend(
        tools
            .into_iter()
            .map(|i| entry(EntryKind::TOOL, &format!("tool-{i:04}"), "{}")),
    );
    out
}

fn decode(bytes: &Bytes) -> Part<'_> {
    Part::decode(bytes).expect("decodes")
}

/// Feed `parts` to a receiver for `origin` and return it.
fn deliver(receiver: &mut CapPartReceiver, origin: &Origin, parts: &[Bytes]) {
    let now = Now {
        mono_ms: 1,
        unix_ms: NOW_MS,
    };
    for bytes in parts {
        let part = decode(bytes);
        assert!(
            origin
                .kp
                .entity_id()
                .verify_bytes(&part.signing_message(), &part.signature())
                .is_ok(),
            "every emitted part verifies under the origin's key"
        );
        receiver.receive(origin.id(), origin.id(), &part, now);
    }
}

#[test]
fn an_era_is_wall_clock_ms_and_stays_monotonic() {
    let mut o = Origin::new();
    let Emitted::Era { era, .. } = o.sync_at(&set(0..2), b"", NOW_MS) else {
        panic!("first sync starts an era");
    };
    assert_eq!(era, NOW_MS);
    // A new era (fence change) with the clock stepped BACK still rises.
    let Emitted::Era { era: second, .. } = o.sync_at(&set(0..2), b"cert", NOW_MS - 60_000) else {
        panic!("a fence change starts an era");
    };
    assert_eq!(second, NOW_MS + 1, "previous + 1 when the clock is behind");
    // A restart is a new emitter: wall clock again.
    let mut restarted = Origin::new();
    let Emitted::Era { era: third, .. } = restarted.sync_at(&set(0..2), b"", NOW_MS + 5_000) else {
        panic!("era");
    };
    assert!(third > second);
}

#[test]
fn the_full_era_puts_the_node_entry_first_and_is_signed_per_part() {
    let mut o = Origin::new();
    let entries = set(0..50);
    let Emitted::Era { parts, .. } = o.sync(&entries) else {
        panic!("era");
    };
    let all = o.emitter.full_era();
    assert_eq!(all.len(), parts);
    let first = decode(&all[0]);
    let PartPayload::Records(records) = &first.payload else {
        panic!("records");
    };
    assert_eq!(records[0].kind, EntryKind::NODE, "node entry first");
    for (i, bytes) in all.iter().enumerate() {
        let part = decode(bytes);
        assert_eq!(part.header.part_number as usize, i);
        assert_eq!(part.header.part_count as usize, parts);
        assert_eq!(part.header.revision, 0);
        assert_eq!(part.header.hop_count, 0);
    }
    let mut receiver = CapPartReceiver::new(ReceiverProfile::NATIVE);
    deliver(&mut receiver, &o, &all);
    let stream = StreamId {
        origin: o.id(),
        scope: 0,
    };
    assert!(receiver.is_complete(stream));
    assert_eq!(receiver.entries(stream).count(), 51);
}

#[test]
fn a_one_entry_change_is_one_diff_part_and_a_removal_is_a_tombstone() {
    let mut o = Origin::new();
    o.sync(&set(0..40));
    o.emitter.take_broadcast();

    // One tool added: revision 1, one part, one record.
    assert_eq!(
        o.sync(&set(0..41)),
        Emitted::Revision {
            revision: 1,
            parts: 1
        }
    );
    let sent = o.emitter.take_broadcast();
    assert_eq!(sent.len(), 1, "a one-tool change is one part on the wire");
    let part = decode(&sent[0]);
    let PartPayload::Records(records) = &part.payload else {
        panic!("records");
    };
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].id, "tool-0040");

    // One tool removed: revision 2, one tombstone.
    let mut without = set(0..41);
    without.retain(|e| e.id != "tool-0007");
    assert_eq!(
        o.sync(&without),
        Emitted::Revision {
            revision: 2,
            parts: 1
        }
    );
    let sent = o.emitter.take_broadcast();
    let part = decode(&sent[0]);
    let PartPayload::Records(records) = &part.payload else {
        panic!("records");
    };
    assert!(records[0].is_tombstone());
    assert_eq!(records[0].id, "tool-0007");
}

#[test]
fn an_unchanged_set_is_one_refresh_of_the_current_revision() {
    let mut o = Origin::new();
    o.sync_at(&set(0..30), b"", NOW_MS);
    o.sync_at(&set(0..31), b"", NOW_MS);
    o.emitter.take_broadcast();
    let current_count = o
        .emitter
        .full_era()
        .iter()
        .map(|b| decode(b).header)
        .find(|h| h.revision == 1)
        .expect("revision 1")
        .part_count;

    // The same set a second later: nothing to emit but a refresh.
    assert_eq!(
        o.sync_at(&set(0..31), b"", NOW_MS + 1_000),
        Emitted::Refresh
    );
    let sent = o.emitter.take_broadcast();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].len(), 121, "a refresh part is 121 bytes");
    let refresh = decode(&sent[0]);
    assert!(refresh.is_refresh());
    assert_eq!(refresh.header.revision, 1, "the current revision");
    assert_eq!(
        refresh.header.part_count, current_count,
        "with the current revision's part count"
    );
    // The same expiry again extends nothing: nothing to send.
    assert_eq!(
        o.sync_at(&set(0..31), b"", NOW_MS + 1_000),
        Emitted::Nothing
    );
    assert!(o.emitter.take_broadcast().is_empty());
}

#[test]
fn a_revision_refreshes_too_once_the_last_extension_is_half_a_ttl_old() {
    let mut o = Origin::new();
    o.sync_at(&set(0..10), b"", NOW_MS);
    o.emitter.take_broadcast();
    // Ten seconds later: the diff alone.
    o.sync_at(&set(0..11), b"", NOW_MS + 10_000);
    assert_eq!(o.emitter.take_broadcast().len(), 1);
    // A whole keep-alive interval (half the TTL) later: diff + refresh.
    o.sync_at(&set(0..12), b"", NOW_MS + 160_000);
    let sent = o.emitter.take_broadcast();
    assert_eq!(sent.len(), 2);
    assert!(!decode(&sent[0]).is_refresh());
    let refresh = decode(&sent[1]);
    assert!(refresh.is_refresh());
    assert_eq!(refresh.header.revision, 2);
}

#[test]
fn compaction_starts_a_new_era_at_the_revision_limit() {
    let mut o = Origin::new();
    o.sync(&set(0..10));
    for n in 1..=COMPACT_AFTER_REVISIONS {
        assert!(matches!(
            o.sync(&set(0..10 + n as usize)),
            Emitted::Revision { revision, .. } if revision == n
        ));
    }
    let Emitted::Era { .. } = o.sync(&set(0..80)) else {
        panic!("the 65th change starts a new era");
    };
    assert_eq!(o.emitter.current().map(|(_, r)| r), Some(0));
    assert_eq!(o.emitter.counters().eras_started, 2);
}

#[test]
fn compaction_starts_a_new_era_when_tombstones_pass_a_quarter_of_the_live_set() {
    let mut o = Origin::new();
    o.sync(&set(0..20)); // 21 live entries
                         // Five removed: 5 × 4 = 20 ≤ 16? No — 5 × 4 > 16 live → new era.
    let Emitted::Revision { .. } = o.sync(&set(0..16)) else {
        panic!("4 tombstones of 17 live: a revision");
    };
    let Emitted::Era { .. } = o.sync(&set(0..15)) else {
        panic!("5 tombstones of 16 live: a new era");
    };
    // A re-asserted entry is no tombstone any more.
    let mut o = Origin::new();
    o.sync(&set(0..20));
    o.sync(&set(0..17));
    assert!(matches!(o.sync(&set(0..20)), Emitted::Revision { .. }));
    assert!(matches!(o.sync(&set(0..16)), Emitted::Revision { .. }));
}

#[test]
fn an_owner_certificate_change_fences_a_new_era() {
    let mut o = Origin::new();
    o.sync_at(&set(0..5), b"cert-a", NOW_MS);
    assert!(matches!(
        o.sync_at(&set(0..5), b"", NOW_MS),
        Emitted::Era { .. }
    ));
}

#[test]
fn an_older_announcement_changes_nothing() {
    let mut o = Origin::new();
    o.sync(&set(0..5));
    let kp = o.kp.clone();
    let sign = move |m: &[u8]| kp.sign(m).to_bytes();
    let emitted = o
        .emitter
        .sync(
            o.kp.entity_id().0,
            o.id(),
            o.version, // not newer
            &set(0..9),
            b"",
            u32::MAX,
            TTL,
            NOW_MS,
            &sign,
        )
        .unwrap();
    assert_eq!(emitted, Emitted::Nothing);
    assert_eq!(o.emitter.current().map(|(_, r)| r), Some(0));
}

#[test]
fn a_broadcast_sends_what_no_broadcast_has_sent() {
    let mut o = Origin::new();
    o.sync(&set(0..10));
    o.sync(&set(0..11)); // revision 1 before any broadcast
    let all = o.emitter.take_broadcast();
    assert_eq!(all.len(), o.emitter.full_era().len(), "the whole era");
    o.sync(&set(0..12));
    o.sync(&set(0..13));
    let next = o.emitter.take_broadcast();
    assert_eq!(next.len(), 2, "revisions 2 and 3, not the era again");
    assert!(o.emitter.take_broadcast().is_empty());
}

#[test]
fn the_origin_answers_wants_for_its_own_parts_and_says_what_it_holds() {
    let mut o = Origin::new();
    let Emitted::Era { era, parts } = o.sync(&set(0..600)) else {
        panic!("era");
    };
    assert!(parts > 3);
    let want = |era: u64, revision: u32, first: u16, last: u16| Want {
        target: RevisionId {
            origin: o.id(),
            scope: 0,
            era,
            revision,
        },
        ranges: vec![PartRange { first, last }],
    };
    let got = o.emitter.lookup(&want(era, 0, 1, 2)).expect("held");
    assert_eq!(got.len(), 2);
    assert_eq!(decode(&got[0]).header.part_number, 1);
    assert_eq!(o.emitter.lookup(&want(era - 1, 0, 0, 0)), Err((era, 0)));
    assert_eq!(o.emitter.lookup(&want(era, 5, 0, 0)), Err((era, 0)));
    // The beacon names the current revision.
    let beacon = o.emitter.beacon().expect("beacon");
    assert_eq!(decode(&beacon).header.era, era);
}

#[test]
fn the_emitted_stream_converges_at_a_receiver_through_diffs_and_eras() {
    let mut o = Origin::new();
    let mut receiver = CapPartReceiver::new(ReceiverProfile::NATIVE);
    let stream = StreamId {
        origin: o.id(),
        scope: 0,
    };
    let mut state: Vec<usize> = (0..30).collect();
    o.sync(&set(state.iter().copied()));
    for step in 0..100usize {
        // Add one, sometimes remove two.
        state.push(1_000 + step);
        if step % 3 == 0 {
            state.remove(step % state.len());
            state.remove((step * 7) % state.len());
        }
        o.sync(&set(state.iter().copied()));
        let sent = o.emitter.take_broadcast();
        deliver(&mut receiver, &o, &sent);
        assert!(receiver.is_complete(stream), "step {step}");
        let mut held: Vec<String> = receiver
            .entries(stream)
            .filter(|(_, e)| e.kind == EntryKind::TOOL)
            .map(|(_, e)| e.id.clone())
            .collect();
        held.sort();
        let mut want: Vec<String> = state.iter().map(|i| format!("tool-{i:04}")).collect();
        want.sort();
        assert_eq!(held, want, "step {step}");
    }
    assert!(o.emitter.counters().eras_started > 1, "compaction happened");
}

/// Review of #1615: `catch_up` keeps one mark per peer. A peer sent
/// nothing gets the whole era whatever any other peer was sent; a peer
/// with the era gets only the revisions after its mark, then a refresh it
/// has not had; a peer of an older era gets the whole new one.
#[test]
fn catch_up_sends_each_peer_what_it_lacks() {
    let mut o = Origin::new();
    o.sync(&set(0..10));
    let (all, b) = o.emitter.catch_up(None);
    assert_eq!(all, o.emitter.full_era());
    let (again, b_again) = o.emitter.catch_up(b);
    assert!(again.is_empty(), "a peer with everything gets nothing");
    assert_eq!(b_again, b);

    // Two revisions later, peer B gets those two; a new peer C, the era.
    o.sync(&set(0..11));
    o.sync(&set(0..12));
    let (diffs, b) = o.emitter.catch_up(b);
    assert_eq!(diffs.len(), 2, "revisions 1 and 2");
    let (era, _) = o.emitter.catch_up(None);
    assert_eq!(era, o.emitter.full_era());

    // A refresh B has not had: that one part.
    assert_eq!(
        o.sync_at(&set(0..12), b"", NOW_MS + 1_000),
        Emitted::Refresh
    );
    let (refresh, b) = o.emitter.catch_up(b);
    assert_eq!(refresh.len(), 1);
    assert!(decode(&refresh[0]).is_refresh());
    assert!(o.emitter.catch_up(b).0.is_empty());

    // A new era: B's mark is of the old one, so it gets all of it.
    o.sync_at(&set(0..12), b"another fence", NOW_MS + 2_000);
    let (new_era, _) = o.emitter.catch_up(b);
    assert_eq!(new_era, o.emitter.full_era());

    // Withdrawn: nothing to send, no mark.
    o.emitter.withdraw();
    assert_eq!(o.emitter.catch_up(b), (Vec::new(), None));
}

/// Slice 11: an emitter of another scope signs that scope into every part
/// it emits — revision 0, a diff and a refresh — derives its entry keys
/// under it, and answers `Want`s for its own scope only. A part signed for
/// the owner audience therefore cannot be taken for a public part (or the
/// reverse): the scope is in the signed bytes.
#[test]
fn an_org_scoped_emitter_signs_its_scope_into_every_part() {
    use net_wire::cap_part::{EntryKey, SCOPE_ORG_OWNER, SCOPE_PUBLIC};
    let mut o = Origin::new();
    o.emitter = PartEmitter::for_scope(SCOPE_ORG_OWNER);
    assert_eq!(o.emitter.scope(), SCOPE_ORG_OWNER);
    let services = |n: usize| -> Vec<EmitEntry> {
        (0..n)
            .map(|i| {
                entry(
                    EntryKind::SERVICE,
                    &format!("org.private.service-with-a-long-name-{i:04}"),
                    "{}",
                )
            })
            .collect()
    };
    let Emitted::Era { era, parts } = o.sync(&services(120)) else {
        panic!("era");
    };
    assert!(parts > 2, "more than one part: {parts}");
    o.sync(&services(121)); // one diff
    o.sync_at(&services(121), b"", NOW_MS + 200_000); // one refresh
    o.renew();
    let all = o.emitter.full_era();
    assert!(all.iter().any(|b| decode(b).is_refresh()));
    for bytes in &all {
        assert_eq!(
            decode(bytes).header.scope,
            SCOPE_ORG_OWNER,
            "every part, diff and refresh carries the emitter's scope"
        );
    }
    let mut receiver = CapPartReceiver::new(ReceiverProfile::NATIVE);
    deliver(&mut receiver, &o, &all);
    let org = StreamId {
        origin: o.id(),
        scope: SCOPE_ORG_OWNER,
    };
    let public = StreamId {
        origin: o.id(),
        scope: SCOPE_PUBLIC,
    };
    assert!(receiver.is_complete(org));
    assert_eq!(receiver.entries(org).count(), 121);
    assert_eq!(
        receiver.entries(public).count(),
        0,
        "nothing lands as public"
    );
    let id = "org.private.service-with-a-long-name-0007";
    assert!(
        receiver
            .entry(
                org,
                EntryKey::derive(SCOPE_ORG_OWNER, EntryKind::SERVICE, id)
            )
            .is_some(),
        "entry keys are derived under the stream's scope"
    );
    let want = |scope: u16| Want {
        target: RevisionId {
            origin: o.id(),
            scope,
            era,
            revision: 0,
        },
        ranges: vec![PartRange { first: 0, last: 0 }],
    };
    assert!(o.emitter.lookup(&want(SCOPE_ORG_OWNER)).is_ok());
    assert!(
        o.emitter.lookup(&want(SCOPE_PUBLIC)).is_err(),
        "an org emitter never answers for the public scope"
    );
}

/// Feed `parts` to `receiver` at wall-clock `unix_ms`, verifying each.
fn deliver_at(receiver: &mut CapPartReceiver, origin: &Origin, parts: &[Bytes], unix_ms: u64) {
    let now = Now {
        mono_ms: 1,
        unix_ms,
    };
    for bytes in parts {
        let part = decode(bytes);
        assert!(origin
            .kp
            .entity_id()
            .verify_bytes(&part.signing_message(), &part.signature())
            .is_ok());
        receiver.receive(origin.id(), origin.id(), &part, now);
    }
}

/// Review after v0.48: held parts are renewed to the latest keep-alive's
/// expiry before they are handed out. So one TTL into the era the whole
/// era handed to a new peer (`catch_up`), and a `Want` answer (`lookup`),
/// are still taken by a receiver — before, every part carried the expiry
/// it was first signed with and was refused as expired, the refreshes
/// notwithstanding. A renewed part keeps its place, so a receiver that
/// holds the era drops it as a duplicate, and a peer that holds the era is
/// sent only the refresh. Renewal never runs ahead of the refresh's expiry.
///
/// Perf audit 106: a keep-alive itself signs one part, its refresh, and
/// however many there were, the held parts are re-signed once.
///
/// Inverse: `renew_held` does nothing — the receiver one TTL in takes
/// nothing but the refresh.
#[test]
fn held_parts_are_renewed_when_handed_out_so_the_era_is_obtainable_past_the_ttl() {
    let mut o = Origin::new();
    o.sync(&set(0..300));
    o.sync(&set(0..301));
    let (_, early_peer) = o.emitter.catch_up(None);
    let first = o.emitter.full_era();
    let first_expiry = decode(&first[0]).header.expiry;
    assert_eq!(first_expiry, (NOW_MS / 1_000) as u32 + TTL);
    let mut holder = CapPartReceiver::new(ReceiverProfile::NATIVE);
    deliver_at(&mut holder, &o, &first, NOW_MS);

    // Two keep-alives, 150 s apart (the default cadence).
    let signed = o.emitter.counters().parts_signed;
    for step in 1..=2u64 {
        assert_eq!(
            o.sync_at(&set(0..301), b"", NOW_MS + step * 150_000),
            Emitted::Refresh
        );
    }
    let renewed_expiry = ((NOW_MS + 300_000) / 1_000) as u32 + TTL;
    let counters = o.emitter.counters();
    assert_eq!(counters.parts_signed, signed + 2, "the two refreshes");
    assert_eq!(counters.parts_renewed, 0);
    // A peer that holds the era costs no renewal.
    let (to_early, _) = o.emitter.catch_up(early_peer);
    assert_eq!(to_early.len(), 1);
    assert!(decode(&to_early[0]).is_refresh());
    for _ in 0..2 {
        o.renew();
        assert_eq!(
            o.emitter.counters().parts_renewed,
            first.len() as u64,
            "every held part, once"
        );
    }

    // One TTL and then some into the era: a new peer gets the era.
    let (era, _) = o.emitter.catch_up(None);
    let data: Vec<Bytes> = era
        .iter()
        .filter(|bytes| !decode(bytes).is_refresh())
        .cloned()
        .collect();
    assert_eq!(data.len(), first.len());
    for (old, new) in first.iter().zip(&data) {
        let (old, new) = (decode(old).header, decode(new).header);
        assert_eq!(
            (new.era, new.revision, new.part_number),
            (old.era, old.revision, old.part_number),
            "a renewed part keeps its place"
        );
        assert_eq!(new.expiry, renewed_expiry, "the latest refresh's expiry");
    }
    let late = NOW_MS + 320_000;
    let mut receiver = CapPartReceiver::new(ReceiverProfile::NATIVE);
    deliver_at(&mut receiver, &o, &era, late);
    let stream = StreamId {
        origin: o.id(),
        scope: 0,
    };
    assert!(receiver.is_complete(stream), "{:?}", receiver.counters());
    assert_eq!(receiver.counters().parts_expired, 0);
    assert_eq!(
        receiver
            .entries(stream)
            .filter(|(_, e)| e.kind == EntryKind::TOOL)
            .count(),
        301
    );

    // A `Want` answer is renewed too.
    let target = RevisionId {
        origin: o.id(),
        scope: 0,
        era: decode(&first[0]).header.era,
        revision: 0,
    };
    let want = Want::new(target, vec![PartRange::single(1)]).expect("want");
    let answer = o.emitter.lookup(&want).expect("held");
    assert_eq!(decode(&answer[0]).header.expiry, renewed_expiry);

    // A holder drops every renewed part as a duplicate, unverified.
    assert!(data.iter().all(|bytes| {
        let h = decode(bytes).header;
        holder.holds_part(stream, h.era, h.revision, h.part_number)
    }));
}
