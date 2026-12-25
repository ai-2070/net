//! Measured round trips to the peers this node has a session with.
//!
//! The proximity graph's own latency samples are one-way, read off the
//! sender's clock, and never cover the edge to a direct peer. So every direct
//! provider looked equally far away, and a caller could not prefer the one
//! next door. This times the authenticated session probe (`0x0A03`) instead:
//! one clock, and a reply only the session's holder can produce.
//!
//! Pure state: the caller sends the probe and passes the clock in.

use std::time::{Duration, Instant};

use dashmap::DashMap;

use super::metadata::NodeId;

/// The least time between two probes to one peer. Also how long a reply is
/// waited for, so a round trip above this is never recorded.
pub(crate) const PROBE_GAP: Duration = Duration::from_secs(1);

/// How far the estimate must move before consumers are told.
const REPORT_STEP: Duration = Duration::from_millis(10);

#[derive(Debug)]
struct Peer {
    session_id: u64,
    /// The probe a reply is awaited for.
    awaited: Option<u64>,
    sent_at: Instant,
    smoothed: Option<Duration>,
    /// The estimate consumers were last told to look at.
    reported: Option<Duration>,
}

/// Round trips by peer. See the module docs.
#[derive(Debug, Default)]
pub(crate) struct DirectRtts {
    peers: DashMap<NodeId, Peer>,
}

impl DirectRtts {
    /// Whether to probe `peer` on `session_id` now. When true, `nonce` is what
    /// the reply must carry. It must be unpredictable: a peer that could guess
    /// it could answer early and look nearer than it is.
    pub(crate) fn begin(&self, peer: NodeId, session_id: u64, nonce: u64, now: Instant) -> bool {
        let mut entry = match self.peers.entry(peer) {
            dashmap::mapref::entry::Entry::Occupied(entry) => entry.into_ref(),
            dashmap::mapref::entry::Entry::Vacant(slot) => {
                slot.insert(Peer {
                    session_id,
                    awaited: Some(nonce),
                    sent_at: now,
                    smoothed: None,
                    reported: None,
                });
                return true;
            }
        };
        if entry.session_id == session_id
            && now.saturating_duration_since(entry.sent_at) < PROBE_GAP
        {
            return false;
        }
        if entry.session_id != session_id {
            // Another session can be another path: measure it afresh.
            entry.session_id = session_id;
            entry.smoothed = None;
        }
        entry.awaited = Some(nonce);
        entry.sent_at = now;
        true
    }

    /// Take a reply. Returns whether the estimate moved enough for consumers
    /// to rank again. Anything but the awaited nonce on the probed session is
    /// ignored, so a replayed, late or invented reply records nothing.
    pub(crate) fn reply(&self, peer: NodeId, session_id: u64, nonce: u64, now: Instant) -> bool {
        let Some(mut entry) = self.peers.get_mut(&peer) else {
            return false;
        };
        if entry.session_id != session_id || entry.awaited != Some(nonce) {
            return false;
        }
        entry.awaited = None;
        // Never zero: zero means unmeasured elsewhere in the graph.
        let sample = now
            .saturating_duration_since(entry.sent_at)
            .max(Duration::from_micros(1));
        // A shorter sample is taken whole: a busy host only ever adds to a
        // round trip, and the first one is often timed while both ends are
        // still starting. A longer one counts a quarter: probes are seconds
        // apart, so the usual eighth would take a minute to follow a path
        // that got longer.
        let smoothed = match entry.smoothed {
            Some(before) if sample < before => sample,
            Some(before) => before - before / 4 + sample / 4,
            None => sample,
        };
        entry.smoothed = Some(smoothed);
        let moved = entry
            .reported
            .is_none_or(|told| told.abs_diff(smoothed) >= REPORT_STEP);
        if moved {
            entry.reported = Some(smoothed);
        }
        moved
    }

    /// The smoothed round trip to `peer`, once one was measured.
    pub(crate) fn get(&self, peer: &NodeId) -> Option<Duration> {
        self.peers.get(peer)?.smoothed
    }

    /// Forget every peer that `keep` does not name.
    pub(crate) fn retain(&self, keep: impl Fn(&NodeId) -> bool) {
        self.peers.retain(|peer, _| keep(peer));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PEER: NodeId = [7; 32];

    fn ms(v: u64) -> Duration {
        Duration::from_millis(v)
    }

    #[test]
    fn a_reply_measures_and_samples_are_smoothed() {
        let rtts = DirectRtts::default();
        let t0 = Instant::now();
        assert_eq!(rtts.get(&PEER), None);
        assert!(rtts.begin(PEER, 1, 10, t0));
        assert_eq!(rtts.get(&PEER), None, "nothing until the reply");
        assert!(rtts.reply(PEER, 1, 10, t0 + ms(80)), "the first is news");
        assert_eq!(rtts.get(&PEER), Some(ms(80)));

        let t1 = t0 + PROBE_GAP;
        assert!(rtts.begin(PEER, 1, 11, t1));
        assert!(!rtts.reply(PEER, 1, 11, t1 + ms(84)), "1 ms is not news");
        assert_eq!(rtts.get(&PEER), Some(ms(81)));
        let t2 = t1 + PROBE_GAP;
        assert!(rtts.begin(PEER, 1, 12, t2));
        assert!(rtts.reply(PEER, 1, 12, t2 + ms(161)), "20 ms is");
        assert_eq!(rtts.get(&PEER), Some(ms(101)));
    }

    #[test]
    fn a_slow_first_sample_is_replaced_by_the_next_good_one() {
        let rtts = DirectRtts::default();
        let t0 = Instant::now();
        assert!(rtts.begin(PEER, 1, 10, t0));
        assert!(rtts.reply(PEER, 1, 10, t0 + ms(166)));
        let t1 = t0 + PROBE_GAP;
        assert!(rtts.begin(PEER, 1, 11, t1));
        assert!(rtts.reply(PEER, 1, 11, t1 + ms(1)), "consumers are told");
        assert_eq!(rtts.get(&PEER), Some(ms(1)));
    }

    #[test]
    fn only_the_awaited_reply_counts() {
        let rtts = DirectRtts::default();
        let t0 = Instant::now();
        assert!(!rtts.reply(PEER, 1, 0, t0), "never probed");
        assert!(rtts.begin(PEER, 1, 10, t0));
        assert!(!rtts.reply(PEER, 1, 11, t0 + ms(1)), "a guessed nonce");
        assert!(!rtts.reply(PEER, 2, 10, t0 + ms(1)), "another session");
        assert_eq!(rtts.get(&PEER), None);
        assert!(rtts.reply(PEER, 1, 10, t0 + ms(50)));
        assert!(!rtts.reply(PEER, 1, 10, t0 + ms(900)), "a replay");
        assert_eq!(rtts.get(&PEER), Some(ms(50)));
    }

    #[test]
    fn probes_are_spaced_and_a_new_session_starts_over() {
        let rtts = DirectRtts::default();
        let t0 = Instant::now();
        assert!(rtts.begin(PEER, 1, 10, t0));
        assert!(!rtts.begin(PEER, 1, 11, t0 + ms(999)));
        assert!(
            rtts.reply(PEER, 1, 10, t0 + ms(999)),
            "the refused probe did not displace the awaited one"
        );
        assert!(rtts.begin(PEER, 2, 12, t0 + ms(1_000)));
        assert_eq!(
            rtts.get(&PEER),
            None,
            "the old session's path is not this one"
        );
        rtts.retain(|_| false);
        assert!(!rtts.reply(PEER, 2, 12, t0 + ms(1_010)), "forgotten");
    }
}
