//! Unit witnesses of slice 11's org plane: the origin's sealing and
//! re-flood, retraction, and serving from the org part cache. The
//! end-to-end witnesses over real UDP are `tests/capability_org_parts.rs`.

use std::cell::Cell;

use super::*;
use crate::adapter::net::behavior::org::{OrgKeypair, OrgRevocationBundle};
use crate::adapter::net::identity::EntityKeypair;
use net_wire::cap_part::{PartRange, RevisionId, SCOPE_PUBLIC};

const NOW_MS: u64 = 1_900_000_000_000;

fn at(mono_ms: u64, unix_ms: u64) -> Now {
    Now { mono_ms, unix_ms }
}

fn services(n: usize) -> Vec<String> {
    (0..n)
        .map(|i| format!("org.private.service-with-a-long-name-{i:04}"))
        .collect()
}

struct Origin {
    kp: EntityKeypair,
    version: u64,
}

impl Origin {
    /// Sync `org` to `set` at `now_ms`, sealing with a counting sealer that
    /// returns each envelope's relay identity as its bytes.
    fn sync(&mut self, org: &OrgParts, set: &[String], now_ms: u64, seals: &Cell<u64>) -> Emitted {
        self.version += 1;
        let kp = self.kp.clone();
        let sign = move |m: &[u8]| kp.sign(m).to_bytes();
        let seal = |_: &[u8], _: u32, generation: u64| -> Option<Bytes> {
            seals.set(seals.get() + 1);
            Some(Bytes::from(generation.to_le_bytes().to_vec()))
        };
        let expiry = (now_ms / 1_000) as u32 + 300;
        org.sync_own(
            self.kp.entity_id().0,
            self.kp.node_id(),
            self.version,
            set,
            b"fence",
            expiry,
            300,
            now_ms,
            &sign,
            &seal,
        )
        .expect("sync")
    }
}

fn identity(envelope: &Bytes) -> u64 {
    u64::from_le_bytes(envelope[..8].try_into().expect("8 bytes"))
}

/// The origin seals each part ONCE — every peer gets the same envelope, so
/// relays dedup copies — gives each peer only what it lacks, and every
/// fourth keep-alive re-floods the whole set, as a new era under fresh
/// identities, so a member reachable only through non-members repairs from
/// that (S11-3).
#[test]
fn the_org_emitter_seals_each_part_once_and_refloods_every_fourth_keep_alive() {
    let org = OrgParts::new();
    let mut o = Origin {
        kp: EntityKeypair::generate(),
        version: 0,
    };
    let seals = Cell::new(0);
    let set = services(200);
    let Emitted::Era { parts, .. } = o.sync(&org, &set, NOW_MS, &seals) else {
        panic!("era");
    };
    assert!(parts > 2);
    assert_eq!(seals.get(), parts as u64, "one seal per part");
    let to_a = org.own_for(7, 1);
    let to_b = org.own_for(8, 1);
    assert_eq!(to_a.len(), parts);
    assert_eq!(to_a, to_b, "every peer gets the same sealed bytes");
    assert!(
        org.own_for(7, 1).is_empty(),
        "nothing new for a peer that has it"
    );

    for k in 1..=3u64 {
        assert_eq!(
            o.sync(&org, &set, NOW_MS + k * 200_000, &seals),
            Emitted::Refresh
        );
        assert_eq!(org.own_for(7, 1).len(), 1, "a keep-alive is one envelope");
    }
    let before = seals.get();
    assert!(
        matches!(
            o.sync(&org, &set, NOW_MS + 4 * 200_000, &seals),
            Emitted::Era { parts: again, .. } if again == parts
        ),
        "the fourth keep-alive starts a new era of the same set"
    );
    assert_eq!(
        seals.get() - before,
        parts as u64,
        "the fourth keep-alive seals the whole new era"
    );
    let reflood = org.own_for(7, 1);
    assert_eq!(reflood.len(), parts, "the whole set goes out again");
    let first: Vec<u64> = to_a.iter().map(identity).collect();
    assert!(
        reflood.iter().map(identity).all(|id| !first.contains(&id)),
        "under fresh relay identities"
    );
    let mut stats = CapabilityPartStats::default();
    org.merge_stats(&mut stats);
    assert_eq!(stats.org_refloods, 1);
}

/// The re-flood (S11-3) exists for a member that missed parts of the era and
/// has no one to repair from. It must carry parts such a member can still
/// take. A part signed when the era started carries that moment's expiry —
/// one TTL (300 s) — and the fourth keep-alive comes about 600 s in, so
/// re-sealing the era's original parts floods envelopes every member refuses
/// as expired. Review of PR #1619.
#[test]
fn a_reflood_carries_parts_a_member_that_missed_the_era_can_still_take() {
    const N: usize = 200;
    let org = OrgParts::new();
    let kp = EntityKeypair::generate();
    let set = services(N);
    // The sealer hands back the plain part, so what a peer is sent can be fed
    // straight to a member's receiver.
    let sync = |version: u64, now_ms: u64| -> Emitted {
        let signer = kp.clone();
        let sign = move |m: &[u8]| signer.sign(m).to_bytes();
        let seal =
            |part: &[u8], _: u32, _: u64| -> Option<Bytes> { Some(Bytes::copy_from_slice(part)) };
        org.sync_own(
            kp.entity_id().0,
            kp.node_id(),
            version,
            &set,
            b"fence",
            (now_ms / 1_000) as u32 + 300,
            300,
            now_ms,
            &sign,
            &seal,
        )
        .expect("sync")
    };
    assert!(matches!(sync(1, NOW_MS), Emitted::Era { .. }));
    assert!(!org.own_for(7, 1).is_empty(), "peer 7 is given the era");
    let mut reflood_at = NOW_MS;
    for k in 1..=u64::from(ORG_REFLOOD_EVERY_REFRESHES) {
        reflood_at = NOW_MS + k * 150_000;
        sync(1 + k, reflood_at);
    }
    let mut stats = CapabilityPartStats::default();
    org.merge_stats(&mut stats);
    assert_eq!(stats.org_refloods, 1, "the fourth keep-alive re-floods");
    let reflood = org.own_for(7, 1);
    assert!(reflood.len() > 2, "the whole era goes out again");

    // A member that missed the era hears the re-flood, at the time it is sent.
    let member = OrgParts::new();
    let cert = CertInfo {
        owner_org: OrgKeypair::generate().org_id(),
        audience_handle: [0x11; 32],
        generation: 1,
        not_after: reflood_at / 1_000 + 3_600,
    };
    for bytes in &reflood {
        let part = Part::decode(bytes).expect("decode");
        member.ingest(7, kp.entity_id(), &part, bytes, cert, at(1, reflood_at));
    }
    assert_eq!(
        member.entry_count(kp.node_id()),
        N,
        "every service of the re-flood is taken in"
    );
}

/// Decision 2B (review of PR #1619, open item 2): every parts envelope is
/// its own relay identity, and the scoped-relay gate used to charge each one
/// a slot of the ingress link's 1,024. About 22 owner sets of 1,024 services
/// filled a link, and the fail-closed refusal then dropped every scoped
/// envelope on it. A provider's parts envelopes now share one slot.
///
/// The identities are the real emitter's, for the largest owner set a record
/// may declare (S11-2) across one retention horizon: an era, three
/// keep-alives and the re-flood's new era (S11-3), all offered at once.
///
/// Red-witness: charging every parts identity a gate slot of its own (the
/// gate before 2B, which the control below also measures) forwards 1,024 of
/// them and drops the rest.
#[test]
fn a_link_carrying_a_hundred_full_owner_sets_forwards_every_parts_envelope() {
    use crate::adapter::net::behavior::org_scoped_relay::{
        RelayAdmission, RelayDedupKey, ScopedAnnRelayGate,
    };
    const PROVIDERS: u64 = 100;
    const LINK: u64 = 0x11;
    let org = OrgParts::new();
    let mut o = Origin {
        kp: EntityKeypair::generate(),
        version: 0,
    };
    let seals = Cell::new(0);
    let set = services(MAX_ORG_RECORD_SERVICES);
    let mut identities: Vec<u64> = Vec::new();
    let Emitted::Era { parts, .. } = o.sync(&org, &set, NOW_MS, &seals) else {
        panic!("era");
    };
    identities.extend(org.own_for(7, 1).iter().map(identity));
    for k in 1..=u64::from(ORG_REFLOOD_EVERY_REFRESHES) {
        o.sync(&org, &set, NOW_MS + k * 150_000, &seals);
        identities.extend(org.own_for(7, 1).iter().map(identity));
    }
    let mut stats = CapabilityPartStats::default();
    org.merge_stats(&mut stats);
    assert_eq!(stats.org_refloods, 1, "the horizon includes the re-flood");
    assert_eq!(
        identities.len(),
        2 * parts + ORG_REFLOOD_EVERY_REFRESHES as usize - 1,
        "two eras and three keep-alives",
    );
    assert!(
        identities.len() <= ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER,
        "a full owner set fits its provider's share: {} identities",
        identities.len(),
    );

    let key = |provider: u64, generation: u64| {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&provider.to_le_bytes());
        RelayDedupKey {
            provider: EntityId::from_bytes(bytes),
            grant_id: [0u8; 32],
            audience_handle: [0x11; 32],
            generation,
        }
    };
    let now_secs = NOW_MS / 1_000 + 600;
    let total = PROVIDERS as usize * identities.len();

    let gate = ScopedAnnRelayGate::new();
    let mut forwarded = 0usize;
    for provider in 0..PROVIDERS {
        for &generation in &identities {
            if gate.admit_part(LINK, key(provider, generation), 1, now_secs)
                == RelayAdmission::Fresh
            {
                forwarded += 1;
            }
        }
    }
    assert_eq!(
        forwarded, total,
        "every parts envelope on the link is forwarded"
    );
    assert_eq!(gate.len(), total);

    // Control: the same traffic charged a slot per identity, as before 2B.
    let before = ScopedAnnRelayGate::new();
    let mut forwarded_before = 0usize;
    for provider in 0..PROVIDERS {
        for &generation in &identities {
            if before.admit(LINK, key(provider, generation), 1, now_secs) == RelayAdmission::Fresh {
                forwarded_before += 1;
            }
        }
    }
    assert!(
        forwarded_before < total,
        "the gate before 2B forwards only {forwarded_before} of {total}",
    );
}

struct Member {
    org: OrgParts,
    provider: EntityKeypair,
    cert: CertInfo,
}

/// A member holding `n` services of one provider, each part "opened" from
/// an envelope whose bytes are `env-<part_number>`.
fn member_with(n: usize, org_keys: &OrgKeypair) -> Member {
    let provider = EntityKeypair::generate();
    let mut emitter = PartEmitter::for_scope(SCOPE_ORG_OWNER);
    let entries: Vec<EmitEntry> = services(n)
        .into_iter()
        .map(|id| EmitEntry {
            kind: EntryKind::SERVICE,
            id,
            body: b"{}".to_vec(),
        })
        .collect();
    let kp = provider.clone();
    let sign = move |m: &[u8]| kp.sign(m).to_bytes();
    let now_ms = unix_ms();
    emitter
        .sync(
            provider.entity_id().0,
            provider.node_id(),
            1,
            &entries,
            b"",
            (now_ms / 1_000) as u32 + 300,
            300,
            now_ms,
            &sign,
        )
        .expect("sync");
    let cert = CertInfo {
        owner_org: org_keys.org_id(),
        audience_handle: [0x11; 32],
        generation: 1,
        not_after: now_ms / 1_000 + 3_600,
    };
    let org = OrgParts::new();
    for bytes in emitter.full_era() {
        let part = Part::decode(&bytes).expect("decode");
        let envelope = format!("env-{}", part.header.part_number);
        org.ingest(
            5,
            provider.entity_id(),
            &part,
            envelope.as_bytes(),
            cert,
            at(1, now_ms),
        );
    }
    Member {
        org,
        provider,
        cert,
    }
}

/// A provider floored above its certificate leaves the org plane at the
/// next housekeeping: its entries, view, cached envelopes and legacy-ignore
/// mark are forgotten, it is no longer a repair source, and no record is
/// republished.
#[test]
fn a_floored_provider_is_forgotten_at_the_next_housekeeping() {
    let org_keys = OrgKeypair::generate();
    let m = member_with(40, &org_keys);
    let origin = m.provider.node_id();
    let now = at(2, unix_ms());
    assert_eq!(m.org.entry_count(origin), 40);
    let pass = m.org.housekeeping(now, None, 0, &|_| false);
    assert_eq!(pass.records.len(), 1, "the record is due");
    assert_eq!(pass.records[0].services.len(), 40);
    assert!(pass.records[0].expires_at <= m.cert.not_after);

    let mut floors_map = std::collections::BTreeMap::new();
    floors_map.insert(m.provider.entity_id().clone(), 2u32);
    let mut floors = OrgRevocationState::empty();
    floors.merge_bundle(&OrgRevocationBundle::try_issue(&org_keys, &floors_map).expect("bundle"));
    let pass = m.org.housekeeping(now, Some(&floors), 0, &|_| false);
    assert!(pass.records.is_empty(), "nothing is republished");
    assert_eq!(m.org.entry_count(origin), 0);
    assert!(!m.org.holds_origin(origin));
    let mut stats = CapabilityPartStats::default();
    m.org.merge_stats(&mut stats);
    assert_eq!(stats.org_streams_retracted, 1);
}

/// A member answers an opened org `Want` with the verbatim envelopes it
/// opened, a `NotHeld` for an era it does not hold, and nothing at all for a
/// `Want` naming another scope.
#[test]
fn a_member_serves_the_envelopes_it_opened_and_nothing_for_another_scope() {
    let org_keys = OrgKeypair::generate();
    let m = member_with(120, &org_keys);
    let origin = m.provider.node_id();
    let era = m.org.stream_era(origin).expect("era");
    let now = at(3, unix_ms());
    let target = RevisionId {
        origin,
        scope: SCOPE_ORG_OWNER,
        era,
        revision: 0,
    };
    let want = Want::new(target, vec![PartRange::new(1, 2)]).expect("want");
    match m.org.serve(9, &want, now) {
        OrgServed::Envelopes(envelopes) => {
            assert_eq!(envelopes, vec![Bytes::from("env-1"), Bytes::from("env-2")]);
        }
        other => panic!("expected envelopes, got {other:?}"),
    }
    let older = Want::new(
        RevisionId {
            era: era - 1,
            ..target
        },
        vec![PartRange::single(0)],
    )
    .expect("want");
    assert!(matches!(m.org.serve(9, &older, now), OrgServed::NotHeld(_)));
    let public = Want::new(
        RevisionId {
            scope: SCOPE_PUBLIC,
            ..target
        },
        vec![PartRange::single(0)],
    )
    .expect("want");
    assert!(matches!(m.org.serve(9, &public, now), OrgServed::Nothing));
}
