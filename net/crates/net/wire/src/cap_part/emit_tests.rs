//! The emitter and a receiver together: what a peer holds, and until when,
//! when expiries go back or a keep-alive passes it by. What the emitter signs
//! and hands out otherwise is tested in the core crate, with real signatures
//! (`capability_parts_emit_tests.rs`).

use super::*;
use bytes::Bytes;

const TTL: u32 = 60;

fn sign(_: &[u8]) -> [u8; PART_SIGNATURE_SIZE] {
    [0; PART_SIGNATURE_SIZE]
}

fn tool(id: &str, body: &str) -> EmitEntry {
    EmitEntry {
        kind: EntryKind::TOOL,
        id: id.into(),
        body: body.as_bytes().to_vec(),
    }
}

/// An origin. Times are unix seconds.
struct Origin {
    emitter: PartEmitter,
    version: u64,
}

impl Origin {
    fn new() -> Self {
        Self {
            emitter: PartEmitter::new(),
            version: 0,
        }
    }

    fn announce(&mut self, set: &[EmitEntry], at: u64, ttl: u32) -> Emitted {
        self.version += 1;
        self.emitter
            .sync(
                [1; 32],
                7,
                self.version,
                set,
                b"",
                at as u32 + ttl,
                ttl,
                at * 1000,
                &sign,
            )
            .expect("sync")
    }
}

/// A peer, sent what `catch_up` says it lacks.
struct Peer {
    rx: CapPartReceiver,
    mark: Option<SentMark>,
}

impl Peer {
    fn new() -> Self {
        Self {
            rx: CapPartReceiver::new(ReceiverProfile::NATIVE),
            mark: None,
        }
    }

    /// Returns how many parts it was sent: with records, and refreshes.
    fn visit(&mut self, origin: &mut Origin, at: u64) -> (usize, usize) {
        if self.mark.map(|m| (m.era, m.revision)) != origin.emitter.current() {
            origin.emitter.renew_held(&sign).expect("renew");
        }
        let (parts, mark) = origin.emitter.catch_up(self.mark);
        self.mark = mark;
        self.take(&parts, at);
        let refreshes = parts
            .iter()
            .filter(|p| Part::decode(p).expect("part").is_refresh())
            .count();
        (parts.len() - refreshes, refreshes)
    }

    fn take(&mut self, parts: &[Bytes], at: u64) {
        for part in parts {
            let verdict = self
                .rx
                .receive(9, 7, &Part::decode(part).expect("part"), now(at));
            assert_eq!(verdict, PartVerdict::Accepted);
        }
    }

    /// The ids it holds at `at`, and whether it says that is all.
    fn holds(&mut self, at: u64) -> (Vec<String>, bool) {
        self.rx.tick(now(at));
        let stream = StreamId {
            origin: 7,
            scope: 0,
        };
        let mut ids: Vec<String> = self.rx.entries(stream).map(|(_, e)| e.id.clone()).collect();
        ids.sort();
        (ids, self.rx.is_complete(stream))
    }
}

fn now(at: u64) -> Now {
    Now {
        mono_ms: at * 1000,
        unix_ms: at * 1000,
    }
}

fn ids(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_string()).collect()
}

/// A revision follows a keep-alive before a peer is sent it. The peer still
/// gets the refresh, with the revision: one part, once. A peer that was sent
/// the refresh gets no more than the revision, and a new one no more than the
/// era: both hold everything as long.
///
/// Inverse: drop the refresh when a revision follows it. The peer counts as
/// caught up, and `a` leaves 30 s before the origin's word for it ends.
#[test]
fn a_refresh_that_a_revision_followed_still_reaches_a_peer_behind_it() {
    let mut o = Origin::new();
    let (mut behind, mut level) = (Peer::new(), Peer::new());
    o.announce(&[tool("a", "1"), tool("b", "1")], 1_000, TTL);
    assert_eq!(behind.visit(&mut o, 1_000), (1, 0));
    assert_eq!(level.visit(&mut o, 1_000), (1, 0));

    let refreshed = o.announce(&[tool("a", "1"), tool("b", "1")], 1_030, TTL);
    assert_eq!(refreshed, Emitted::Refresh);
    assert_eq!(level.visit(&mut o, 1_030), (0, 1));
    let revised = o.announce(&[tool("a", "1"), tool("b", "2")], 1_035, TTL);
    assert!(matches!(revised, Emitted::Revision { revision: 1, .. }));
    // The signatures so far: the era, the refresh and the revision.
    assert_eq!(o.emitter.counters().parts_signed, 3);

    let mut fresh = Peer::new();
    assert_eq!(level.visit(&mut o, 1_035), (1, 0), "it has the refresh");
    assert_eq!(behind.visit(&mut o, 1_035), (1, 1), "it lacks the refresh");
    assert_eq!(fresh.visit(&mut o, 1_035), (2, 0), "its parts are renewed");
    assert_eq!(o.emitter.full_era().len(), 2);
    for peer in [&mut behind, &mut level, &mut fresh] {
        assert_eq!(peer.visit(&mut o, 1_036), (0, 0), "caught up");
        assert_eq!(peer.holds(1_089), (ids(&["a", "b"]), true));
        assert_eq!(peer.holds(1_090).0, ids(&["b"]), "1030 + 60");
    }
    // Who asks what the origin has now learns of the revision.
    let beacon = o.emitter.beacon().expect("beacon");
    assert_eq!(Part::decode(&beacon).expect("part").header.revision, 1);
}

/// The same for a broadcast: a refresh that no broadcast sent goes with the
/// revision after it, and one that was sent does not go again.
#[test]
fn a_broadcast_sends_a_refresh_once_whatever_followed_it() {
    let mut o = Origin::new();
    o.announce(&[tool("a", "1")], 1_000, TTL);
    assert_eq!(o.emitter.take_broadcast().len(), 1);
    o.announce(&[tool("a", "1")], 1_030, TTL);
    o.announce(&[tool("a", "1"), tool("b", "1")], 1_031, TTL);
    let sent = o.emitter.take_broadcast();
    assert_eq!(sent.len(), 2, "revision 1, and the refresh of revision 0");
    let refresh = Part::decode(&sent[1]).expect("part");
    assert!(refresh.is_refresh());
    assert_eq!((refresh.header.revision, refresh.header.expiry), (0, 1_090));
    o.announce(&[tool("a", "2"), tool("b", "1")], 1_032, TTL);
    assert_eq!(o.emitter.take_broadcast().len(), 1, "revision 2");
}

/// The TTL gets shorter while the origin runs, and an entry changes. Every
/// entry stays as long as the origin announces it, for no more parts than
/// with one TTL: none until the promise already given is about to run out.
/// A new peer gets the same.
///
/// Inverse: sign the change with the expiry asked for. `b` leaves at 1070,
/// though it is announced every 30 s.
#[test]
fn a_shorter_ttl_loses_no_entry_and_costs_no_part() {
    let mut o = Origin::new();
    let mut peer = Peer::new();
    let (first, second) = (
        [tool("a", "1"), tool("b", "1")],
        [tool("a", "1"), tool("b", "2")],
    );
    o.announce(&first, 1_000, 600);
    assert_eq!(peer.visit(&mut o, 1_000), (1, 0));
    let revised = o.announce(&second, 1_010, TTL);
    assert!(matches!(revised, Emitted::Revision { .. }), "not an era");
    assert_eq!(peer.visit(&mut o, 1_010), (1, 0));
    let mut late = Peer::new();
    for at in (1_040..3_000).step_by(30) {
        let emitted = o.announce(&second, at, TTL);
        let due = at + u64::from(TTL) > 1_600;
        assert_eq!(emitted == Emitted::Refresh, due, "at {at}");
        assert_eq!(peer.visit(&mut o, at), (0, usize::from(due)));
        assert_eq!(peer.holds(at + 29), (ids(&["a", "b"]), true), "at {at}");
        late.visit(&mut o, at);
        assert_eq!(late.holds(at + 29), (ids(&["a", "b"]), true), "at {at}");
    }
}

/// A node's own announce and its keep-alive may use two TTLs in turn, and
/// entries come and go. That is one era, a removal lasts as long as what it
/// removed was promised, and no peer is sent more than what changed.
#[test]
fn two_ttls_in_turn_are_one_era() {
    let mut o = Origin::new();
    let mut peer = Peer::new();
    let full: Vec<EmitEntry> = (0..8).map(|n| tool(&format!("t{n}"), "1")).collect();
    let mut sent = 0;
    for round in 0..40u64 {
        let at = 1_000 + round * 10;
        let set = if round % 4 == 1 {
            &full[..7]
        } else {
            &full[..]
        };
        o.announce(set, at, if round % 2 == 0 { 300 } else { 20 });
        let (records, refreshes) = peer.visit(&mut o, at);
        sent += records + refreshes;
        assert_eq!(peer.holds(at + 9).0.len(), set.len());
    }
    assert_eq!(o.emitter.counters().eras_started, 1);
    // The era, `t7` leaving and coming back 10 times each, and a refresh for
    // each unchanged announcement with the longer TTL.
    assert_eq!(sent, 1 + 20 + 9);
}

/// Receivers keep nothing for more than a day, so no expiry is signed for
/// longer: after a TTL of a week, a keep-alive with a short one extends the
/// entries in time.
#[test]
fn a_ttl_over_a_day_is_refreshed_before_receivers_let_go() {
    const DAY: u64 = 86_400;
    let mut o = Origin::new();
    let mut peer = Peer::new();
    let set = [tool("a", "1")];
    o.announce(&set, DAY, 7 * DAY as u32);
    peer.visit(&mut o, DAY);
    for at in (DAY + 150..DAY * 3).step_by(150) {
        o.announce(&set, at, 300);
        peer.visit(&mut o, at);
        assert_eq!(peer.holds(at + 149).0, ids(&["a"]), "at {at}");
    }
}
