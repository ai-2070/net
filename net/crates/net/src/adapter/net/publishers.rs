// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who may be announced on an open mesh, and how often.
//!
//! What a node announced outlives its session, so the number of sessions
//! ([`super::seats`]) does not bound it: an identity costs nothing, and one
//! that left makes room for the next. Publishers are therefore counted by the
//! address they first announced from until what they said has expired. Those a
//! hub this node chose passes on count toward the total only.
//!
//! It also keeps the hubs each publisher named ([`super::hubs`]), as long as the
//! rest of what it said.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::seats::Source;

/// Live publishers one source may have: twice its sessions, so that somebody
/// who comes back under a new identity still finds room.
const PER_SOURCE: usize = 128;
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
    /// When what `hubs` holds was said, by the publisher's clock.
    said: u64,
    hubs: Vec<u64>,
}

#[derive(Default)]
struct Ledger {
    held: HashMap<u64, Publisher>,
    by_source: HashMap<Source, usize>,
    swept: Option<Instant>,
}

impl Ledger {
    fn sweep(&mut self, now: Instant) {
        if self.swept.is_some_and(|at| now < at + SWEEP) {
            return;
        }
        self.swept = Some(now);
        let by_source = &mut self.by_source;
        self.held.retain(|_, publisher| {
            if publisher.until > now {
                return true;
            }
            if let Some(source) = publisher.source {
                if let Some(count) = by_source.get_mut(&source) {
                    *count -= 1;
                    if *count == 0 {
                        by_source.remove(&source);
                    }
                }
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
        let until = now + ttl;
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
            let of_source = source.and_then(|s| ledger.by_source.get(&s));
            ledger.held.len() < self.most
                && of_source.copied().unwrap_or(0)
                    < source.map_or(usize::MAX, |s| s.share(PER_SOURCE))
        };
        if !has_room(&ledger) {
            ledger.sweep(now);
            if !has_room(&ledger) {
                return false;
            }
        }
        if let Some(source) = source {
            *ledger.by_source.entry(source).or_default() += 1;
        }
        let publisher = Publisher {
            source,
            until,
            tokens: BURST - 1.0,
            at: now,
            said: 0,
            hubs: Vec::new(),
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
            publisher.until = publisher.until.max(now + ttl);
            return true;
        }
        self.admit(origin, source, ttl, now)
    }

    /// `origin` named `hubs` under its signature, at `said` by its clock. An
    /// older statement does not replace a newer one, whoever plays it back.
    pub(super) fn note_hubs(&self, origin: u64, said: u64, hubs: Vec<u64>) {
        if let Some(publisher) = self.ledger.lock().held.get_mut(&origin) {
            if said >= publisher.said {
                publisher.said = said;
                publisher.hubs = hubs;
            }
        }
    }

    /// Whether `origin` last said that it uses `hub`.
    pub(super) fn uses(&self, origin: u64, hub: u64, now: Instant) -> bool {
        let ledger = self.ledger.lock();
        let publisher = ledger.held.get(&origin);
        publisher.is_some_and(|p| p.until > now && p.hubs.contains(&hub))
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
        assert_eq!(all.ledger.lock().by_source.len(), 1);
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
        all.note_hubs(1, 5, vec![7]);
        assert!(!all.uses(1, 7, now), "it is no publisher yet");
        assert!(all.admit(1, None, TTL, now));
        all.note_hubs(1, 6, vec![8]);
        all.note_hubs(1, 5, vec![7]);
        assert!(all.uses(1, 8, now) && !all.uses(1, 7, now));
        assert!(!all.uses(1, 8, now + TTL));
    }

    #[test]
    fn a_full_node_keeps_those_it_knows() {
        let (all, now) = (Publishers::new(2), Instant::now());
        assert!(all.admit(1, None, TTL, now) && all.admit(2, None, TTL, now));
        assert!(!all.admit(3, None, TTL, now));
        assert!(all.admit(1, None, TTL, now));
    }
}
