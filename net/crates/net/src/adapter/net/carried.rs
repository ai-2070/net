// SPDX-License-Identifier: MIT OR Apache-2.0
//! The handshakes that a node on an open mesh passes on to others.
//!
//! Each costs the one it is for Noise work, and that one sees only the address
//! of the hub, so it is the hub that has to share them out. No node gets more
//! than [`TO_ONE`] a second, and one source has only a part of that, or it could
//! keep everybody else from reaching a node it chose. The answer to a handshake
//! that was passed on counts for nobody.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::seats::{Source, Tally};

/// Handshakes a second to one node: half of what it takes from its hubs.
pub(super) const TO_ONE: u32 = 64;
/// How many of these one source may send.
const FROM_ONE: usize = 8;
/// Handshakes a second from one source to all nodes.
const FROM_ONE_TO_ALL: usize = 64;
const WINDOW: Duration = Duration::from_secs(1);
/// How long an answer may take, and how many there may be to one handshake: a
/// lost one is sent again.
const ANSWER_WITHIN: Duration = Duration::from_secs(10);
const ANSWERS: u32 = 3;

#[derive(Default)]
struct To {
    total: u32,
    from: Tally,
}

/// See the module docs. Nodes are named by their routing ids.
#[derive(Default)]
pub(super) struct Carried {
    window: Option<Instant>,
    to: HashMap<u64, To>,
    from: Tally,
    /// The answers still expected, by who asked whom.
    asked: HashMap<(u64, u64), (u32, Instant)>,
}

impl Carried {
    /// Whether to pass on a handshake of `from` for `to` that came from
    /// `source`; `None` when a hub that this node chose let it through.
    /// `is_from`: whether `from` is known to have sent it. Anybody can write
    /// another's id on one, so only then is an answer expected, or is it one.
    pub(super) fn take(
        &mut self,
        from: u64,
        to: u64,
        source: Option<Source>,
        is_from: bool,
        now: Instant,
    ) -> bool {
        if (self.window).is_none_or(|at| now.saturating_duration_since(at) >= WINDOW) {
            self.window = Some(now);
            self.to.clear();
            self.from = Tally::default();
            self.asked.retain(|_, (_, until)| *until > now);
        }
        let answers = self.asked.get_mut(&(to, from)).filter(|_| is_from);
        if let Some((left, until)) = answers {
            if *left > 0 && *until > now {
                *left -= 1;
                return true;
            }
        }
        let target = self.to.entry(to).or_default();
        if target.total >= TO_ONE {
            return false;
        }
        if let Some(source) = source {
            // Many come through another hub, which has 8 times the share of an
            // address. All of it would leave nothing for others.
            let each = match source {
                Source::Hub(_) => FROM_ONE / 2,
                _ => FROM_ONE,
            };
            if target.from.room(source, each) == 0 || self.from.room(source, FROM_ONE_TO_ALL) == 0 {
                return false;
            }
            target.from.add(source, 1);
            self.from.add(source, 1);
        }
        target.total += 1;
        if is_from {
            let asked = self.asked.entry((from, to)).or_insert((0, now));
            *asked = ((asked.0 + ANSWERS).min(2 * ANSWERS), now + ANSWER_WITHIN);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::PeerAddr;

    fn at(addr: &str) -> Option<Source> {
        Some(Source::of(PeerAddr::Udp(addr.parse().unwrap())))
    }

    #[test]
    fn one_sender_leaves_room_for_others_to_the_same_node() {
        let (mut carried, now) = (Carried::default(), Instant::now());
        let mut flood = |source| {
            let sent = (0..1_000).filter(|id| carried.take(*id, 5_000, source, true, now));
            sent.count()
        };
        assert_eq!(flood(at("192.0.2.1:1")), FROM_ONE);
        assert_eq!(flood(at("192.0.2.2:1")), FROM_ONE);
        assert_eq!(flood(Some(Source::Hub(1))), TO_ONE as usize / 2);
        assert_eq!(flood(None), TO_ONE as usize / 2 - 2 * FROM_ONE);
        assert!(
            carried.take(1, 5_001, at("192.0.2.3:1"), true, now),
            "another node"
        );
        assert!(carried.take(1, 5_000, at("192.0.2.1:1"), true, now + WINDOW));
    }

    #[test]
    fn an_answer_gets_through_when_nothing_else_does() {
        let (mut carried, now) = (Carried::default(), Instant::now());
        assert!(carried.take(1, 2, at("192.0.2.1:1"), true, now));
        assert!(carried.take(1, 4, at("192.0.2.3:1"), false, now));
        while carried.take(9, 1, None, true, now) {}
        // Somebody else in the name of the one that was asked.
        for _ in 0..2 * ANSWERS {
            assert!(!carried.take(2, 1, at("192.0.2.4:1"), false, now));
        }
        for _ in 0..ANSWERS {
            assert!(carried.take(2, 1, at("192.0.2.2:1"), true, now));
        }
        for (from, why) in [
            (2, "not for ever"),
            (3, "nobody asked it"),
            (4, "in its name"),
        ] {
            assert!(
                !carried.take(from, 1, at("192.0.2.2:1"), true, now),
                "{why}"
            );
        }
    }
}
