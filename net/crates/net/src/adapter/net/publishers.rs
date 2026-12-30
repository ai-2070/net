// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who may be announced on an open mesh, and how often.
//!
//! What a node announced outlives its session, so the number of sessions
//! ([`super::seats`]) does not bound it: an identity costs nothing, and one
//! that left makes room for the next. Publishers are therefore counted by the
//! address they first announced from until what they said has expired. Those a
//! hub this node chose passes on count toward the total only.
//!
//! The bytes a node keeps of what they said are shared out by address too.
//!
//! It also keeps the hubs each publisher named ([`super::hubs`]), as long as the
//! rest of what it said.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::seats::{Source, Tally};

/// Live publishers one source may have: twice its sessions, so that somebody
/// who comes back under a new identity still finds room.
const PER_SOURCE: usize = 128;
/// The bytes that the publishers of one source may have here together: as much
/// of [`super::capability_parts::STRANGERS_BYTES`] as of the publishers a hub
/// has room for.
const BYTES_PER_SOURCE: usize = 2 << 20;
/// The longest that something is announced for on an open mesh, as with
/// capability parts. A node makes a new announcement long before.
pub(super) const LONGEST: Duration = Duration::from_secs(86_400);
/// Announcements a publisher may make at once, and one more each second. A node
/// makes one every few minutes and when something changes.
const BURST: f64 = 32.0;
/// How often a full ledger is searched for publishers that expired.
const SWEEP: Duration = Duration::from_secs(1);

struct Publisher {
    source: Option<Source>,
    until: Instant,
    tokens: f64,
    at: Instant,
    /// The bytes kept of what it said in capability parts.
    bytes: usize,
    /// The hubs it named last, in each [`Form`].
    named: [Named; 2],
}

/// A node may announce itself in both forms. They are ordered differently, so
/// neither can say of the other that it is out of date.
#[derive(Debug, Clone, Copy)]
pub(super) enum Form {
    Whole,
    Parts,
}

#[derive(Default)]
struct Named {
    /// When, by the publisher's clock and count, and not until when: something
    /// said for an hour is not newer than what was said for a minute after it.
    said: (u64, u32),
    hubs: Vec<u64>,
}

#[derive(Default)]
struct Ledger {
    held: HashMap<u64, Publisher>,
    by_source: Tally,
    bytes: Tally,
    swept: Option<Instant>,
}

impl Ledger {
    fn sweep(&mut self, now: Instant) {
        if self.swept.is_some_and(|at| now < at + SWEEP) {
            return;
        }
        self.swept = Some(now);
        let (by_source, bytes) = (&mut self.by_source, &mut self.bytes);
        self.held.retain(|_, publisher| {
            if publisher.until > now {
                return true;
            }
            if let Some(source) = publisher.source {
                by_source.sub(source, 1);
                bytes.sub(source, publisher.bytes);
            }
            false
        });
    }
}

/// See the module docs.
pub(super) struct Publishers {
    most: usize,
    ledger: parking_lot::Mutex<Ledger>,
}

impl Publishers {
    /// Room for `most` publishers.
    pub(super) fn new(most: usize) -> Self {
        Self {
            most,
            ledger: parking_lot::Mutex::default(),
        }
    }

    /// Whether `origin` may announce something that lasts for `ttl`, having
    /// come from `source`. `None` for a source counts toward the total only.
    pub(super) fn admit(
        &self,
        origin: u64,
        source: Option<Source>,
        ttl: Duration,
        now: Instant,
    ) -> bool {
        let mut ledger = self.ledger.lock();
        let until = now + ttl.min(LONGEST);
        if let Some(publisher) = ledger.held.get_mut(&origin) {
            let since = now.saturating_duration_since(publisher.at).as_secs_f64();
            publisher.tokens = (publisher.tokens + since).min(BURST);
            publisher.at = now;
            if publisher.tokens < 1.0 {
                return false;
            }
            publisher.tokens -= 1.0;
            publisher.until = publisher.until.max(until);
            return true;
        }
        let has_room = |ledger: &Ledger| {
            ledger.held.len() < self.most
                && source.is_none_or(|s| ledger.by_source.room(s, PER_SOURCE) > 0)
        };
        if !has_room(&ledger) {
            ledger.sweep(now);
            if !has_room(&ledger) {
                return false;
            }
        }
        if let Some(source) = source {
            ledger.by_source.add(source, 1);
        }
        let publisher = Publisher {
            source,
            until,
            tokens: BURST - 1.0,
            at: now,
            bytes: 0,
            named: Default::default(),
        };
        ledger.held.insert(origin, publisher);
        true
    }

    /// The same for a part of a set of announcements. Parts have a budget of
    /// their own, so `origin` is only counted.
    pub(super) fn count(
        &self,
        origin: u64,
        source: Option<Source>,
        ttl: Duration,
        now: Instant,
    ) -> bool {
        if let Some(publisher) = self.ledger.lock().held.get_mut(&origin) {
            publisher.until = publisher.until.max(now + ttl.min(LONGEST));
            return true;
        }
        self.admit(origin, source, ttl, now)
    }

    /// How many bytes this node may keep of what `origin` says, with what it
    /// keeps already.
    pub(super) fn most_bytes(&self, origin: u64, now: Instant) -> usize {
        let mut ledger = self.ledger.lock();
        let most = |ledger: &Ledger| {
            let publisher = ledger.held.get(&origin)?;
            let source = publisher.source?;
            Some(publisher.bytes + ledger.bytes.room(source, BYTES_PER_SOURCE))
        };
        if most(&ledger).is_some_and(|most| most < BYTES_PER_SOURCE / 2) {
            ledger.sweep(now);
        }
        most(&ledger).unwrap_or(usize::MAX)
    }

    /// This node now keeps `bytes` of what `origin` said.
    pub(super) fn keeps(&self, origin: u64, bytes: usize) {
        let mut ledger = self.ledger.lock();
        let ledger = &mut *ledger;
        let Some(publisher) = ledger.held.get_mut(&origin) else {
            return;
        };
        let before = std::mem::replace(&mut publisher.bytes, bytes);
        if let Some(source) = publisher.source {
            ledger.bytes.sub(source, before);
            ledger.bytes.add(source, bytes);
        }
    }

    /// `origin` named `hubs` under its signature, at `said`: when, and which of
    /// the changes since then. An older statement does not replace a newer one,
    /// whoever plays it back.
    pub(super) fn note_hubs(&self, origin: u64, form: Form, said: (u64, u32), hubs: Vec<u64>) {
        if let Some(publisher) = self.ledger.lock().held.get_mut(&origin) {
            let named = &mut publisher.named[form as usize];
            if said >= named.said {
                *named = Named { said, hubs };
            }
        }
    }

    /// Whether `origin` last said that it uses `hub`.
    pub(super) fn uses(&self, origin: u64, hub: u64, now: Instant) -> bool {
        let ledger = self.ledger.lock();
        let publisher = ledger.held.get(&origin);
        let names = |p: &Publisher| p.named.iter().any(|named| named.hubs.contains(&hub));
        publisher.is_some_and(|p| p.until > now && names(p))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::PeerAddr;

    const TTL: Duration = Duration::from_secs(300);

    fn at(addr: &str) -> Option<Source> {
        Some(Source::of(PeerAddr::Udp(addr.parse().unwrap())))
    }

    #[test]
    fn a_source_has_its_share_until_what_it_said_expires() {
        let (all, now) = (Publishers::new(1_000), Instant::now());
        let one = at("192.0.2.1:1");
        let made = (0..1_000).filter(|id| all.admit(*id, one, TTL, now));
        assert_eq!(made.count(), PER_SOURCE);
        assert!(all.admit(5_000, at("192.0.2.2:1"), TTL, now));
        assert!(all.admit(5_001, None, TTL, now), "through a hub");
        let later = now + TTL + SWEEP;
        assert!(all.admit(5_002, one, TTL, later));
        assert_eq!(all.ledger.lock().held.len(), 1);
        assert!(all.admit(5_003, one, TTL, later + TTL + SWEEP));
        assert_eq!(all.ledger.lock().held.len(), 2, "not full: not searched");
    }

    #[test]
    fn a_publisher_cannot_go_on_making_versions() {
        let (all, now) = (Publishers::new(10), Instant::now());
        let made = (0..1_000).filter(|_| all.admit(1, None, TTL, now)).count();
        assert_eq!(made, BURST as usize);
        assert!(all.count(1, None, TTL, now), "parts have their own budget");
        assert!(all.admit(1, None, TTL, now + Duration::from_secs(1)));
    }

    #[test]
    fn what_a_node_said_last_about_its_hubs_counts_until_it_expires() {
        let (all, now) = (Publishers::new(10), Instant::now());
        for form in [Form::Whole, Form::Parts] {
            let id = form as u64;
            all.note_hubs(id, form, (5, 0), vec![7]);
            assert!(!all.uses(id, 7, now), "it is no publisher yet");
            assert!(all.admit(id, None, TTL, now));
            all.note_hubs(id, form, (5, 1), vec![8]);
            all.note_hubs(id, form, (5, 0), vec![7]);
            assert!(all.uses(id, 8, now) && !all.uses(id, 7, now));
            all.note_hubs(id, form, (6, 0), vec![9]);
            assert!(all.uses(id, 9, now) && !all.uses(id, 8, now));
            assert!(!all.uses(id, 9, now + TTL));
        }
    }

    #[test]
    fn nobody_is_a_publisher_for_longer_than_a_day() {
        let (all, now) = (Publishers::new(1), Instant::now());
        let decades = Duration::from_secs(u64::from(u32::MAX));
        assert!(all.admit(1, None, decades, now) && all.count(1, None, decades, now));
        assert!(!all.admit(2, None, TTL, now + LONGEST - SWEEP));
        assert!(all.admit(2, None, TTL, now + LONGEST + SWEEP));
    }

    #[test]
    fn the_publishers_of_one_source_share_its_bytes() {
        let (all, now) = (Publishers::new(1_000), Instant::now());
        for id in 0..3 {
            assert!(all.admit(id, at("192.0.2.1:1"), TTL, now));
        }
        assert!(all.admit(3, at("192.0.2.2:1"), TTL, now));
        all.keeps(0, BYTES_PER_SOURCE - 10);
        assert_eq!(all.most_bytes(1, now), 10);
        all.keeps(1, 10);
        assert_eq!((all.most_bytes(1, now), all.most_bytes(2, now)), (10, 0));
        assert_eq!(all.most_bytes(3, now), BYTES_PER_SOURCE);
        all.keeps(0, 0);
        assert_eq!(all.most_bytes(2, now), BYTES_PER_SOURCE - 10);
        all.keeps(0, BYTES_PER_SOURCE);
        let later = now + TTL + SWEEP;
        assert!(all.count(2, None, TTL, later));
        assert_eq!(
            all.most_bytes(2, later),
            BYTES_PER_SOURCE,
            "the others left"
        );
    }

    #[test]
    fn a_full_node_keeps_those_it_knows() {
        let (all, now) = (Publishers::new(2), Instant::now());
        assert!(all.admit(1, None, TTL, now) && all.admit(2, None, TTL, now));
        assert!(!all.admit(3, None, TTL, now));
        assert!(all.admit(1, None, TTL, now));
    }
}
