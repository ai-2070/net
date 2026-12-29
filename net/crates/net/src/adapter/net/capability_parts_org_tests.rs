//! Unit witnesses of slice 11's org plane: the origin's sealing and
//! re-flood, retraction, and serving from the org part cache. The
//! end-to-end witnesses over real UDP are `tests/capability_org_parts.rs`.

use super::*;
use crate::adapter::net::behavior::org::{OrgKeypair, OrgRevocationBundle};
use crate::adapter::net::identity::EntityKeypair;
use net_wire::cap_part::{PartRange, RevisionId, SCOPE_PUBLIC};
use std::collections::HashSet;

const NOW_MS: u64 = 1_900_000_000_000;

fn at(mono_ms: u64, unix_ms: u64) -> Now {
    Now { mono_ms, unix_ms }
}

fn services(n: usize) -> Vec<String> {
    (0..n)
        .map(|i| format!("org.private.service-with-a-long-name-{i:04}"))
        .collect()
}

/// Counts what the test sealer sealed.
#[derive(Clone, Default)]
struct Seals(Arc<AtomicU64>);

impl Seals {
    fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

struct Origin {
    kp: EntityKeypair,
    version: u64,
}

impl Origin {
    /// Sync `org` to `set` at `now_ms` (a 300 s TTL), sealing with a counting
    /// sealer whose envelope is the relay identity (8 bytes) followed by the
    /// plain part, so a witness can read both.
    fn sync(&mut self, org: &OrgParts, set: &[String], now_ms: u64, seals: &Seals) -> Emitted {
        self.version += 1;
        let kp = self.kp.clone();
        let sign = move |m: &[u8]| kp.sign(m).to_bytes();
        let seals = seals.clone();
        let seal = move |part: &[u8], _: u32, generation: u64| -> Option<Bytes> {
            seals.0.fetch_add(1, Ordering::Relaxed);
            let mut envelope = generation.to_le_bytes().to_vec();
            envelope.extend_from_slice(part);
            Some(Bytes::from(envelope))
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
            OrgSealer {
                sign: Arc::new(sign),
                seal: Arc::new(seal),
            },
        )
        .expect("sync")
    }
}

/// The relay identity of an envelope the test sealer made.
fn identity(envelope: &Bytes) -> u64 {
    u64::from_le_bytes(envelope[..8].try_into().expect("8 bytes"))
}

/// The plain part inside an envelope the test sealer made.
fn plain(envelope: &Bytes) -> Part<'_> {
    Part::decode(&envelope[8..]).expect("part")
}

/// The flooding copies of `sends`, as relay identities.
fn flooded(sends: &[OrgSend]) -> Vec<u64> {
    sends
        .iter()
        .filter_map(|send| match send {
            OrgSend::Flood(envelope) => Some(identity(envelope)),
            OrgSend::Unicast(_) => None,
        })
        .collect()
}

/// A member's certificate view, valid an hour past `now_ms`.
fn cert_at(now_ms: u64) -> CertInfo {
    CertInfo {
        owner_org: OrgKeypair::generate().org_id(),
        audience_handle: [0x11; 32],
        generation: 1,
        not_after: now_ms / 1_000 + 3_600,
    }
}

/// The origin seals each part ONCE — every peer gets the same envelope, so
/// relays dedup copies — and gives each peer only what it lacks. A keep-alive
/// signs and seals its refresh alone, which is all a peer that has the era is
/// sent; the held parts it renews (decision 1A) are signed and sealed again when
/// a peer needs them, once per keep-alive however many ask. Every fourth
/// keep-alive re-floods the current, renewed era under fresh relay
/// identities, so a member reachable only through non-members repairs from
/// that (S11-3); it is not a new era.
#[test]
fn the_org_emitter_seals_each_part_once_and_refloods_every_fourth_keep_alive() {
    let org = OrgParts::new();
    let mut o = Origin {
        kp: EntityKeypair::generate(),
        version: 0,
    };
    let seals = Seals::default();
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
    assert_eq!(flooded(&to_a).len(), parts, "the era floods");
    assert!(
        org.own_for(7, 1).is_empty(),
        "nothing new for a peer that has it"
    );

    for k in 1..=3u64 {
        let before = seals.get();
        assert_eq!(
            o.sync(&org, &set, NOW_MS + k * 200_000, &seals),
            Emitted::Refresh
        );
        assert_eq!(
            seals.get() - before,
            1,
            "a keep-alive seals its refresh alone"
        );
        let sent = org.own_for(7, 1);
        assert_eq!(seals.get() - before, 1, "nor does a peer that has the era");
        assert_eq!(sent.len(), 1, "a keep-alive is one envelope");
        assert_eq!(flooded(&sent).len(), 1, "and it floods");
    }
    // Two peers attach after the third keep-alive.
    let before = seals.get();
    let late = org.own_for(20, 1);
    assert_eq!(seals.get() - before, parts as u64, "the era, sealed again");
    assert_eq!(org.own_for(21, 1), late, "once for both");
    assert_eq!(seals.get() - before, parts as u64);

    let before = seals.get();
    assert_eq!(
        o.sync(&org, &set, NOW_MS + 4 * 200_000, &seals),
        Emitted::Refresh,
        "the fourth keep-alive keeps the era"
    );
    assert_eq!(
        seals.get() - before,
        parts as u64 + 1,
        "and seals the whole renewed era again, with its refresh"
    );
    let reflood = org.own_for(7, 1);
    assert_eq!(reflood.len(), parts + 1, "the whole set goes out again");
    let first: Vec<u64> = flooded(&to_a);
    let again = flooded(&reflood);
    assert_eq!(again.len(), parts + 1, "as flooding copies");
    assert!(
        again.iter().all(|id| !first.contains(id)),
        "under fresh relay identities"
    );
    let mut stats = CapabilityPartStats::default();
    org.merge_stats(&mut stats);
    assert_eq!(stats.org_refloods, 1);
    assert_eq!(stats.org_eras_started, 1, "the re-flood is not a new era");
    assert_eq!(stats.org_parts_renewed, 2 * parts as u64);
    assert_eq!(stats.org_envelopes_resealed, 2 * parts as u64);
}

/// A change follows a keep-alive before a peer is sent it. The peer gets the
/// refresh with the change, in the envelope the others got: relays drop it.
///
/// Inverse: drop the refresh's seal at the change. It is sealed again, under a
/// relay identity nobody has seen, and floods once more.
#[test]
fn a_refresh_that_a_change_followed_goes_out_in_the_envelope_it_had() {
    let org = OrgParts::new();
    let mut o = Origin {
        kp: EntityKeypair::generate(),
        version: 0,
    };
    let seals = Seals::default();
    o.sync(&org, &services(20), NOW_MS, &seals);
    org.own_for(7, 1);
    org.own_for(8, 1);
    let refreshed = o.sync(&org, &services(20), NOW_MS + 150_000, &seals);
    assert_eq!(refreshed, Emitted::Refresh);
    let refresh = org.own_for(7, 1);
    assert_eq!(refresh.len(), 1);
    let revised = o.sync(&org, &services(21), NOW_MS + 160_000, &seals);
    assert!(matches!(revised, Emitted::Revision { parts: 1, .. }));
    let before = seals.get();
    let change = org.own_for(7, 1);
    assert_eq!(change.len(), 1, "peer 7 has the refresh");
    assert_eq!(org.own_for(8, 1), [change, refresh].concat());
    assert_eq!(seals.get(), before);
    assert!(org.own_for(8, 1).is_empty());
}

/// The re-flood (S11-3) exists for a member that missed parts of the era and
/// has no one to repair from. It must carry parts such a member can still
/// take. A part signed when the era started carries that moment's expiry —
/// one TTL (300 s) — and the fourth keep-alive comes about 600 s in: the
/// re-flood therefore carries the era as that keep-alive renewed it (review
/// of PR #1619, then decision 1A).
#[test]
fn a_reflood_carries_parts_a_member_that_missed_the_era_can_still_take() {
    const N: usize = 200;
    let org = OrgParts::new();
    let mut o = Origin {
        kp: EntityKeypair::generate(),
        version: 0,
    };
    let seals = Seals::default();
    let set = services(N);
    assert!(matches!(
        o.sync(&org, &set, NOW_MS, &seals),
        Emitted::Era { .. }
    ));
    assert!(!org.own_for(7, 1).is_empty(), "peer 7 is given the era");
    let mut reflood_at = NOW_MS;
    for k in 1..=u64::from(ORG_REFLOOD_EVERY_REFRESHES) {
        reflood_at = NOW_MS + k * 150_000;
        o.sync(&org, &set, reflood_at, &seals);
    }
    let mut stats = CapabilityPartStats::default();
    org.merge_stats(&mut stats);
    assert_eq!(stats.org_refloods, 1, "the fourth keep-alive re-floods");
    let reflood = org.own_for(7, 1);
    assert!(reflood.len() > 2, "the whole era goes out again");

    // A member that missed the era hears the re-flood, at the time it is sent.
    let member = OrgParts::new();
    let cert = cert_at(reflood_at);
    for send in &reflood {
        let envelope = send.envelope();
        member.ingest(
            7,
            o.kp.entity_id(),
            plain(envelope),
            envelope,
            cert,
            0,
            at(1, reflood_at),
        );
    }
    assert_eq!(
        member.entry_count(o.kp.node_id()),
        N,
        "every service of the re-flood is taken in"
    );
}

/// Decision 1A on the org plane: a keep-alive renews the origin's held parts,
/// and the origin must re-seal them — its envelopes carry the part verbatim,
/// and were keyed without the part's expiry, so a new session and a sealed
/// `Want` were handed the envelopes sealed at the era's start, whose parts
/// every member refuses one TTL in. A re-sealed copy goes only to the peer
/// that lacks it, unicast: it is not a new flooded relay identity.
///
/// Red-witness: keeping the seal of a renewed part (sealing only parts never
/// sealed, as before) hands the attacher 200 expired parts; it takes none.
#[test]
fn a_keep_alive_reseals_the_renewed_parts_so_a_late_peer_gets_them_unexpired() {
    const N: usize = 200;
    let org = OrgParts::new();
    let mut o = Origin {
        kp: EntityKeypair::generate(),
        version: 0,
    };
    let seals = Seals::default();
    let set = services(N);
    let Emitted::Era { parts, .. } = o.sync(&org, &set, NOW_MS, &seals) else {
        panic!("era");
    };
    let flood = flooded(&org.own_for(7, 1));
    assert_eq!(flood.len(), parts);
    // One keep-alive, 200 s in: the era's parts are renewed to 500 s.
    assert_eq!(
        o.sync(&org, &set, NOW_MS + 200_000, &seals),
        Emitted::Refresh
    );
    assert_eq!(org.own_for(7, 1).len(), 1, "peer 7 gets only the refresh");

    // A peer attaching 350 s in: past the 300 s the era was first signed with.
    let late = NOW_MS + 350_000;
    let sent = org.own_for(8, 1);
    assert_eq!(sent.len(), parts + 1, "the whole era and its refresh");
    let now_secs = late / 1_000;
    for send in &sent {
        let part = plain(send.envelope());
        assert!(
            u64::from(part.header.expiry) > now_secs,
            "an envelope carries a part that expired at {} (now {now_secs})",
            part.header.expiry
        );
        if part.is_refresh() {
            assert!(matches!(send, OrgSend::Flood(_)), "the refresh floods");
        } else {
            assert!(
                matches!(send, OrgSend::Unicast(_)),
                "a renewed part's re-seal is unicast"
            );
            assert!(
                !flood.contains(&identity(send.envelope())),
                "a re-seal is its own envelope"
            );
        }
    }
    let member = OrgParts::new();
    let cert = cert_at(late);
    for send in &sent {
        let envelope = send.envelope();
        member.ingest(
            1,
            o.kp.entity_id(),
            plain(envelope),
            envelope,
            cert,
            0,
            at(1, late),
        );
    }
    assert_eq!(
        member.entry_count(o.kp.node_id()),
        N,
        "the late peer takes all"
    );

    // The origin's sealed `Want` answer is renewed too.
    let era = org.own.lock().emitter.current().expect("era").0;
    let want = Want::new(
        RevisionId {
            origin: o.kp.node_id(),
            scope: SCOPE_ORG_OWNER,
            era,
            revision: 0,
        },
        vec![PartRange::new(0, 2)],
    )
    .expect("want");
    let OrgServed::Envelopes(answer) = org.serve(9, &want, at(5, late), &|_| false).0 else {
        panic!("the origin answers its own parts");
    };
    assert_eq!(answer.len(), 3);
    assert!(answer
        .iter()
        .all(|envelope| u64::from(plain(envelope).header.expiry) > now_secs));
}

/// Decision 2B (review of PR #1619, open item 2), re-measured under decision
/// 1A: every parts envelope that floods is its own relay identity, and a
/// provider's share at each relay holds 256.
///
/// The identities are the real emitter's, for the largest owner set a record
/// may declare (S11-2) across one retention horizon (600 s): the era, four
/// keep-alives 150 s apart, the fourth re-flooding the renewed era (S11-3),
/// with a new peer attaching after every keep-alive. Only flooding copies
/// count: the renewed re-seals the new peers get are unicast. Had they
/// flooded, the horizon would carry 156 identities more than a share holds
/// room for (the second half of the measurement).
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
    let seals = Seals::default();
    let set = services(MAX_ORG_RECORD_SERVICES);
    let mut flood: Vec<u64> = Vec::new();
    let mut unicast: HashSet<u64> = HashSet::new();
    let Emitted::Era { parts, .. } = o.sync(&org, &set, NOW_MS, &seals) else {
        panic!("era");
    };
    flood.extend(flooded(&org.own_for(7, 1)));
    for k in 1..=u64::from(ORG_REFLOOD_EVERY_REFRESHES) {
        o.sync(&org, &set, NOW_MS + k * 150_000, &seals);
        flood.extend(flooded(&org.own_for(7, 1)));
        // A peer attaching now: the renewed era, unicast, and the refresh.
        for send in org.own_for(100 + k, 1) {
            match send {
                OrgSend::Flood(envelope) => assert!(flood.contains(&identity(&envelope))),
                OrgSend::Unicast(envelope) => {
                    unicast.insert(identity(&envelope));
                }
            }
        }
    }
    let mut stats = CapabilityPartStats::default();
    org.merge_stats(&mut stats);
    assert_eq!(stats.org_refloods, 1, "the horizon includes the re-flood");
    assert_eq!(parts, 52, "1,024 services of 43-byte names are 52 parts");
    let identities = flood;
    assert_eq!(
        identities.len(),
        2 * parts + ORG_REFLOOD_EVERY_REFRESHES as usize,
        "the era, its re-flood and four keep-alives",
    );
    assert_eq!(identities.len(), 108);
    assert!(
        identities.len() <= ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER,
        "a full owner set fits its provider's share: {} identities",
        identities.len(),
    );
    assert_eq!(
        unicast.len(),
        3 * parts,
        "three keep-alives' re-seals went to new peers unicast"
    );
    assert!(
        identities.len() + unicast.len() > ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER,
        "flooded, the re-seals would overrun the share: {}",
        identities.len() + unicast.len(),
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

/// The busiest honest emitter, measured: the largest owner set changing at
/// every announce for a whole horizon. At the default announce interval
/// (10 s) that is 60 changes in 600 s, each a one-part revision, with the
/// keep-alive renewals folded into the revisions (a set that changes at
/// every announce has no pure keep-alive, so no re-flood either). It floods
/// 115 identities: more than a steady set's 108, still inside one share, and
/// far inside the share's admission bound
/// ([`ScopedAnnRelayGate::MAX_PART_ADMISSIONS_PER_PROVIDER`]), which exists
/// only for a provider flooding faster than any emitter does.
#[test]
fn the_busiest_honest_owner_set_floods_well_inside_a_shares_admissions() {
    use crate::adapter::net::behavior::org_scoped_relay::ScopedAnnRelayGate;
    let org = OrgParts::new();
    let mut o = Origin {
        kp: EntityKeypair::generate(),
        version: 0,
    };
    let seals = Seals::default();
    let base = services(MAX_ORG_RECORD_SERVICES - 1);
    let mut flood: HashSet<u64> = HashSet::new();
    for tick in 0..=60u64 {
        let mut set = base.clone();
        if tick % 2 == 1 {
            set.push("org.private.service-that-comes-and-goes".to_string());
        }
        o.sync(&org, &set, NOW_MS + tick * 10_000, &seals);
        flood.extend(flooded(&org.own_for(7, 1)));
    }
    let measured = flood.len();
    assert_eq!(
        measured, 115,
        "the busiest honest set's identities per horizon"
    );
    assert!(measured <= ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER);
    assert!(
        measured * 8 <= ScopedAnnRelayGate::MAX_PART_ADMISSIONS_PER_PROVIDER,
        "{measured} identities per horizon, far inside a share's admissions"
    );
}

struct Member {
    org: OrgParts,
    provider: EntityKeypair,
    /// The provider's own org emitter, to renew its parts.
    emitter: PartEmitter,
    entries: Vec<EmitEntry>,
    cert: CertInfo,
    /// When the member took the era (unix ms).
    at_ms: u64,
}

impl Member {
    /// The provider's next keep-alive, `secs` after the era: its held parts
    /// renewed to that moment plus 300 s (decision 1A). Returns the renewed
    /// parts.
    fn renew(&mut self, version: u64, secs: u64) -> Vec<Bytes> {
        let kp = self.provider.clone();
        let sign = move |m: &[u8]| kp.sign(m).to_bytes();
        let now_ms = self.at_ms + secs * 1_000;
        let emitted = self
            .emitter
            .sync(
                self.provider.entity_id().0,
                self.provider.node_id(),
                version,
                &self.entries,
                b"",
                (now_ms / 1_000) as u32 + 300,
                300,
                now_ms,
                &sign,
            )
            .expect("sync");
        assert_eq!(emitted, Emitted::Refresh);
        self.emitter.renew_held(&sign).expect("renew");
        self.emitter
            .full_era()
            .into_iter()
            .filter(|bytes| Part::decode(bytes).is_ok_and(|p| !p.is_refresh()))
            .collect()
    }
}

/// A member holding `n` services of one provider, each part "opened" from
/// an envelope whose bytes are `env-<part_number>`, delivered by peer 5.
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
            part,
            envelope.as_bytes(),
            cert,
            0,
            at(1, now_ms),
        );
    }
    Member {
        org,
        provider,
        emitter,
        entries,
        cert,
        at_ms: now_ms,
    }
}

/// A member whose clock is ahead sees a provider's services for as long as its
/// authority allows for that: until the signed expiry and the tolerance have
/// both passed, and not at all with no tolerance.
///
/// RED against holding a part until its signed expiry alone: the envelope was
/// taken, and its services were gone or never there.
#[test]
fn a_member_whose_clock_is_ahead_holds_services_for_the_tolerance_too() {
    const TTL: u64 = 300;
    let origin = OrgParts::new();
    let mut o = Origin {
        kp: EntityKeypair::generate(),
        version: 0,
    };
    let set = services(3);
    o.sync(&origin, &set, NOW_MS, &Seals::default());
    let sent = origin.own_for(7, 1);
    // What a member `ahead` seconds ahead that allows for `skew_secs` finds.
    let found = |ahead: u64, skew_secs: u64| {
        let member = OrgParts::new();
        let now = at(1, NOW_MS + ahead * 1_000);
        for send in &sent {
            let envelope = send.envelope();
            let part = plain(envelope);
            let (from, cert) = (o.kp.entity_id(), cert_at(NOW_MS));
            member.ingest(7, from, part, envelope, cert, skew_secs, now);
        }
        let records = member.housekeeping(now, None, skew_secs, &|_| true).records;
        let live = |record: &OrgRecord| record.expires_at > now.unix_ms / 1_000;
        let services = records.into_iter().filter(live).flat_map(|r| r.services);
        services.count()
    };
    assert_eq!(found(TTL - 1, 0), set.len(), "not expired yet");
    assert_eq!(found(TTL, 0), 0, "no tolerance");
    assert_eq!(found(TTL, 300), set.len());
    assert_eq!(
        found(TTL + 299, 300),
        set.len(),
        "just within the tolerance"
    );
    assert_eq!(found(TTL + 300, 300), 0, "past it");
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
    match m.org.serve(9, &want, now, &|_| false).0 {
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
    assert!(matches!(
        m.org.serve(9, &older, now, &|_| false).0,
        OrgServed::NotHeld(_)
    ));
    let public = Want::new(
        RevisionId {
            scope: SCOPE_PUBLIC,
            ..target
        },
        vec![PartRange::single(0)],
    )
    .expect("want");
    assert!(matches!(
        m.org.serve(9, &public, now, &|_| false).0,
        OrgServed::Nothing
    ));
}

/// The org part cache never sends a part past its own signed expiry, and
/// fetches an unexpired copy instead (the public relay cache's rule, review
/// after v0.48, on the org plane — decision 1A follow-up).
///
/// A member took the provider's era from peer 5. 301 s later — past the
/// 300 s the era was first signed with — member 9 asks it for three parts.
/// The cached copies are expired, so 9 is answered `NotHeld` (it moves to its
/// next source), and the cache asks its own source, peer 5, for every
/// expired part of the revision. The provider's renewed copies then arrive
/// from 5: the receiver calls them duplicates, the cache takes them (a later
/// expiry), and passes each on to 9. The next `Want` is answered with the
/// renewed envelopes.
///
/// Red-witnesses: the cache serving an expired copy (every cached part
/// treated as unexpired) answers 9 with `env-*`; no fetch sends no `Want`;
/// no pass-on hands 9 nothing; a cache that keeps its first copy neither
/// passes on nor serves the renewal.
#[test]
fn the_org_cache_withholds_an_expired_part_fetches_an_unexpired_one_and_passes_it_on() {
    let org_keys = OrgKeypair::generate();
    let mut m = member_with(120, &org_keys);
    let origin = m.provider.node_id();
    let era = m.org.stream_era(origin).expect("era");
    let parts = m.emitter.full_era().len();
    assert!(parts > 3);
    let later = m.at_ms + 301_000;
    let now = at(10_000, later);
    let target = RevisionId {
        origin,
        scope: SCOPE_ORG_OWNER,
        era,
        revision: 0,
    };
    let want = Want::new(target, vec![PartRange::new(1, 3)]).expect("want");

    let (served, pulls) = m.org.serve(9, &want, now, &|_| false);
    assert!(
        matches!(served, OrgServed::NotHeld(_)),
        "an expired cached part is not sent: {served:?}"
    );
    let asked: Vec<u16> = pulls
        .iter()
        .inspect(|(source, _)| assert_eq!(*source, 5, "the cache asks its own source"))
        .flat_map(|(_, want)| {
            want.ranges
                .iter()
                .flat_map(|r| r.first..=r.last)
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        asked,
        (0..parts as u16).collect::<Vec<_>>(),
        "for every expired part of the revision"
    );
    // A second `Want` within the second does not fetch again.
    assert!(m.org.serve(9, &want, now, &|_| false).1.is_empty());

    // The provider's renewed copies arrive from the source.
    let renewed = m.renew(2, 250);
    let mut passed: Vec<(u64, Bytes)> = Vec::new();
    for bytes in &renewed {
        let part = Part::decode(bytes).expect("decode");
        let envelope = format!("env-{}-renewed", part.header.part_number);
        let ingested = m.org.ingest(
            5,
            m.provider.entity_id(),
            part,
            envelope.as_bytes(),
            m.cert,
            0,
            at(10_100, later),
        );
        passed.extend(ingested.pass_on);
    }
    assert_eq!(passed.len(), parts, "each renewed copy is passed on");
    assert!(passed.iter().all(|(peer, _)| *peer == 9), "to the waiter");
    assert!(passed
        .iter()
        .all(|(_, envelope)| envelope.ends_with(b"-renewed")));

    let (served, pulls) = m.org.serve(9, &want, at(10_200, later), &|_| false);
    match served {
        OrgServed::Envelopes(envelopes) => assert_eq!(
            envelopes,
            vec![
                Bytes::from("env-1-renewed"),
                Bytes::from("env-2-renewed"),
                Bytes::from("env-3-renewed")
            ]
        ),
        other => panic!("expected the renewed envelopes, got {other:?}"),
    }
    assert!(pulls.is_empty(), "nothing left to fetch");
    let mut stats = CapabilityPartStats::default();
    m.org.merge_stats(&mut stats);
    assert_eq!(stats.org_cache_parts_renewed, parts as u64);
    assert_eq!(stats.org_renewed_parts_passed_on, parts as u64);
    assert!(stats.org_cache_parts_expired >= 3);
    assert_eq!(stats.org_cache_pulls_sent, 1);
}

/// A fetch for unexpired copies is never sent to the member that wanted them,
/// and moves to the next source each time: a deliverer may be a non-member
/// relay, which can never answer a sealed `Want`, so the origin (a session
/// peer here) is asked next.
#[test]
fn an_org_fetch_moves_to_the_next_source_and_never_asks_the_waiter() {
    let org_keys = OrgKeypair::generate();
    let m = member_with(120, &org_keys);
    let origin = m.provider.node_id();
    let era = m.org.stream_era(origin).expect("era");
    let later = m.at_ms + 301_000;
    let want = Want::new(
        RevisionId {
            origin,
            scope: SCOPE_ORG_OWNER,
            era,
            revision: 0,
        },
        vec![PartRange::single(0)],
    )
    .expect("want");
    let origin_is_peer = |node: u64| node == origin;
    let first = m.org.serve(9, &want, at(20_000, later), &origin_is_peer).1;
    assert_eq!(
        first.first().map(|(s, _)| *s),
        Some(5),
        "the deliverer first"
    );
    let second = m.org.serve(9, &want, at(21_100, later), &origin_is_peer).1;
    assert_eq!(
        second.first().map(|(s, _)| *s),
        Some(origin),
        "then the origin"
    );
    // The deliverer itself asking: it is never its own source.
    let third = m.org.serve(5, &want, at(22_200, later), &origin_is_peer).1;
    assert!(third.iter().all(|(source, _)| *source != 5));
}
