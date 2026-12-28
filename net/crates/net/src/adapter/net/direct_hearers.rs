//! Which peers hear an origin's announcements from the origin itself, so that
//! a relay need not send them another copy.
//!
//! An announcement is flooded: every node passes on what is new to it to all
//! its peers. Where everybody has a session with everybody, each of `n` nodes
//! then sends `n` copies of what all of them have already, and the traffic of a
//! start grows with the cube of `n`. In a car with 16 nodes two thirds of all
//! packets were such copies, and services were found after 200 ms, not 20.
//!
//! What a relay goes by is the hop count of the copies it is sent. A peer that
//! passes on a statement with hop count 1 got it from the origin. Its session
//! authenticates that, and a peer that lies about it only loses copies of its
//! own. Pingwaves say the same but are not authenticated: with a forged one,
//! anybody could keep announcements from somebody else.
//!
//! - **It holds for [`HEARD_FOR`]**, which covers a burst. The keep-alive comes
//!   less often, so it is flooded in full.
//! - **[`RELAYS`] of those peers pass everything on all the same**, in case the
//!   origin's own packet was lost or its link has just broken. Which ones
//!   follows from the ids, so nodes that see the same peers agree.
//! - **Without evidence a peer gets its copy**, as before.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use dashmap::DashMap;

/// How long a peer counts as a direct hearer of an origin after it showed that.
const HEARD_FOR: Duration = Duration::from_secs(30);
/// How many direct hearers of an origin pass its announcements on to the others.
const RELAYS: usize = 2;
/// Pairs of origin and hearer kept: a full mesh of 256 nodes. Past it nothing
/// new is noted, and those peers get their copies.
const MAX_PAIRS: usize = 65_536;

/// See the module docs.
#[derive(Default)]
pub(super) struct DirectHearers {
    by_origin: DashMap<u64, HashMap<u64, Instant>>,
    pairs: AtomicUsize,
    /// Copies not sent.
    spared: AtomicU64,
}

impl DirectHearers {
    /// Session peer `hearer` passed on a statement of `origin` that it had from
    /// `origin` itself.
    pub(super) fn note(&self, origin: u64, hearer: u64, now: Instant) {
        if origin == hearer {
            return;
        }
        if self.pairs.load(Ordering::Relaxed) >= MAX_PAIRS {
            let known = (self.by_origin.get(&origin)).is_some_and(|h| h.contains_key(&hearer));
            if !known {
                return;
            }
        }
        let mut hearers = self.by_origin.entry(origin).or_default();
        if hearers.insert(hearer, now).is_none() {
            self.pairs.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `hearer` says it lost its way to `origin`.
    pub(super) fn forget(&self, origin: u64, hearer: u64) {
        if let Some(mut hearers) = self.by_origin.get_mut(&origin) {
            if hearers.remove(&hearer).is_some() {
                self.pairs.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    /// Drop what no longer holds.
    pub(super) fn sweep(&self, now: Instant) {
        self.by_origin.retain(|_, hearers| {
            let before = hearers.len();
            hearers.retain(|_, at| now.saturating_duration_since(*at) < HEARD_FOR);
            let dropped = before - hearers.len();
            self.pairs.fetch_sub(dropped, Ordering::Relaxed);
            !hearers.is_empty()
        });
    }

    /// Whom `me` leaves out when it passes on a statement of `origin`. A hearer
    /// that is not `alive` counts for nothing.
    pub(super) fn left_out(
        &self,
        origin: u64,
        me: u64,
        now: Instant,
        alive: impl Fn(u64) -> bool,
    ) -> LeftOut {
        let hearers: HashSet<u64> = match self.by_origin.get(&origin) {
            Some(hearers) => (hearers.iter())
                .filter(|(_, at)| now.saturating_duration_since(**at) < HEARD_FOR)
                .map(|(hearer, _)| *hearer)
                .collect(),
            None => HashSet::new(),
        };
        let hearers: HashSet<u64> = hearers.into_iter().filter(|peer| alive(*peer)).collect();
        // One more than needed: a relay does not count for itself.
        let mut first: Vec<(u64, u64)> = (hearers.iter().copied().chain([me]))
            .map(|relay| (rank(origin, relay), relay))
            .collect();
        first.sort_unstable();
        first.truncate(RELAYS + 1);
        LeftOut {
            hearers,
            first: first.into_iter().map(|(_, relay)| relay).collect(),
            me,
        }
    }

    pub(super) fn note_spared(&self, copies: usize) {
        self.spared.fetch_add(copies as u64, Ordering::Relaxed);
    }

    pub(super) fn spared(&self) -> u64 {
        self.spared.load(Ordering::Relaxed)
    }
}

/// See [`DirectHearers::left_out`].
pub(super) struct LeftOut {
    hearers: HashSet<u64>,
    first: Vec<u64>,
    me: u64,
}

impl LeftOut {
    pub(super) fn contains(&self, peer: u64) -> bool {
        let mut relays = self.first.iter().filter(|relay| **relay != peer);
        self.hearers.contains(&peer) && !relays.by_ref().take(RELAYS).any(|r| *r == self.me)
    }
}

/// The order in which nodes relay for `origin`: a different one for each, so
/// that no node relays for all. SplitMix64.
fn rank(origin: u64, relay: u64) -> u64 {
    let mut z = origin.rotate_left(32) ^ relay;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGIN: u64 = 1_000;

    /// `nodes` all hear the origin and each other. Who sends whom a copy?
    fn copies(nodes: &[u64], down: &[u64]) -> HashMap<u64, usize> {
        let now = Instant::now();
        let mut copies: HashMap<u64, usize> = nodes.iter().map(|n| (*n, 0)).collect();
        for me in nodes.iter().filter(|n| !down.contains(n)) {
            let hearers = DirectHearers::default();
            for other in nodes.iter().filter(|n| *n != me) {
                hearers.note(ORIGIN, *other, now);
            }
            let left_out = hearers.left_out(ORIGIN, *me, now, |n| !down.contains(&n));
            for peer in nodes.iter().filter(|n| *n != me) {
                if !left_out.contains(*peer) {
                    *copies.get_mut(peer).unwrap() += 1;
                }
            }
        }
        copies
    }

    #[test]
    fn in_a_full_mesh_everyone_gets_two_more_copies_however_many_they_are() {
        for size in [4, 16, 200] {
            let nodes: Vec<u64> = (1..=size).collect();
            assert!(copies(&nodes, &[]).values().all(|n| *n == RELAYS), "{size}");
        }
        // Three share what there is: each gets the copies of both others.
        assert!(copies(&[1, 2, 3], &[]).values().all(|n| *n == 2));
    }

    #[test]
    fn a_relay_that_is_down_is_replaced() {
        let nodes: Vec<u64> = (1..=16).collect();
        for down in &nodes {
            let copies = copies(&nodes, &[*down]);
            let up = nodes.iter().filter(|n| *n != down);
            assert!(up.clone().all(|n| copies[n] == RELAYS), "without {down}");
        }
    }

    #[test]
    fn a_peer_is_left_out_only_on_its_own_word_and_not_for_long() {
        let (hearers, now) = (DirectHearers::default(), Instant::now());
        for peer in 1..=16 {
            hearers.note(ORIGIN, peer, now);
        }
        // Somebody who is not among the first for this origin.
        let left_out = |me, now| hearers.left_out(ORIGIN, me, now, |_| true);
        let me = (17..).find(|me| left_out(*me, now).contains(1)).unwrap();
        assert!(!left_out(me, now).contains(99), "it said nothing");
        let other = hearers.left_out(ORIGIN + 1, me, now, |_| true);
        assert!(!other.contains(1), "nor about another origin");

        hearers.forget(ORIGIN, 1);
        assert!(!left_out(me, now).contains(1), "it lost its way there");
        assert!(left_out(me, now).contains(2));
        let later = now + HEARD_FOR;
        assert!(!left_out(me, later).contains(2), "that was a while ago");
        hearers.sweep(later);
        assert_eq!(hearers.pairs.load(Ordering::Relaxed), 0);
        assert!(hearers.by_origin.is_empty());
    }

    #[test]
    fn a_peer_cannot_make_it_grow_without_end() {
        let (hearers, now) = (DirectHearers::default(), Instant::now());
        for origin in 0..MAX_PAIRS as u64 + 100 {
            hearers.note(origin, u64::MAX, now);
        }
        assert_eq!(hearers.pairs.load(Ordering::Relaxed), MAX_PAIRS);
        assert_eq!(hearers.by_origin.len(), MAX_PAIRS);
    }
}
