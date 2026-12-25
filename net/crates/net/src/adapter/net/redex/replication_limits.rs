//! What one node's replicated channels may do together.
//!
//! Each channel has its own bandwidth budget, which says nothing about how
//! many channels there are: a thousand that fall behind at once (a node
//! joining, a link coming back) asked for a window each, and the replies
//! overran the socket that also carries heartbeats and nRPC. Two limits here
//! are shared by every channel of a manager:
//!
//! - as a replica, how many windows are asked for at once
//!   ([`NodeLimits::turns`]). A channel takes a turn per window, first come
//!   first served, so a long log does not keep a short one waiting;
//! - as a leader, how much goes to one peer ([`NodeLimits::admit`]).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::bandwidth::BandwidthClass;
use super::replication_budget::BandwidthBudget;
use crate::adapter::net::behavior::placement::NodeId;

/// The link a replication budget is a share of: 1 Gbit/s, in place of a
/// measurement.
pub(super) const LINK_BYTES_PER_S: u64 = 125_000_000;

/// Windows of `RANGE_WINDOW_BYTES` (256 KiB) in flight to this node at once:
/// 2 MiB, half its socket's receive buffer.
pub(super) const WINDOWS_AT_ONCE: usize = 8;

/// A peer's budget is forgotten after this long unused. It is full again after
/// one second.
const PEER_IDLE: Duration = Duration::from_secs(60);

/// See the module comment.
pub(super) struct NodeLimits {
    turns: Arc<Semaphore>,
    link_bytes_per_s: u64,
    peers: Mutex<HashMap<NodeId, (Instant, BandwidthBudget)>>,
}

impl NodeLimits {
    pub(super) fn new() -> Self {
        Self::with(WINDOWS_AT_ONCE, LINK_BYTES_PER_S)
    }

    pub(super) fn with(windows: usize, link_bytes_per_s: u64) -> Self {
        Self {
            turns: Arc::new(Semaphore::new(windows)),
            link_bytes_per_s,
            peers: Mutex::new(HashMap::new()),
        }
    }

    /// Up to `windows` turns now, held as one: as many as are free, and none
    /// while anybody waits.
    pub(super) fn try_turns(&self, windows: usize) -> Option<OwnedSemaphorePermit> {
        (1..=windows).rev().find_map(|n| {
            let n = u32::try_from(n).ok()?;
            self.turns.clone().try_acquire_many_owned(n).ok()
        })
    }

    /// The next turn. The place in the queue is the future's, from its first
    /// poll until it is dropped.
    pub(super) async fn turn(turns: Arc<Semaphore>) -> OwnedSemaphorePermit {
        match turns.acquire_owned().await {
            Ok(turn) => turn,
            // Closed, which nothing here does.
            Err(_) => std::future::pending().await,
        }
    }

    pub(super) fn turns(&self) -> Arc<Semaphore> {
        self.turns.clone()
    }

    /// Whether `bytes` may go to `peer` now, for a channel whose own budget
    /// has admitted them. The arguments are
    /// [`BandwidthBudget::try_consume_response`]'s.
    pub(super) fn admit(
        &self,
        peer: NodeId,
        bytes: u64,
        class: BandwidthClass,
        indivisible: bool,
        now: Instant,
        background_fraction: f32,
    ) -> bool {
        let mut peers = self.peers.lock();
        if !peers.contains_key(&peer) {
            peers.retain(|_, (used, _)| now.saturating_duration_since(*used) < PEER_IDLE);
        }
        let (used, budget) = peers.entry(peer).or_insert_with(|| {
            let budget = BandwidthBudget::new(1.0, self.link_bytes_per_s, now);
            (now, budget)
        });
        *used = now;
        budget.try_consume_response(bytes, class, indivisible, now, background_fraction)
    }

    /// Give back bytes that were admitted and not sent.
    pub(super) fn refund(&self, peer: NodeId, bytes: u64) {
        if let Some((_, budget)) = self.peers.lock().get_mut(&peer) {
            budget.refund(bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Audit issue 176. What several channels send one peer adds up, and
    /// another peer is not held to it.
    #[test]
    fn channels_share_the_budget_of_a_peer() {
        let limits = NodeLimits::with(1, 1_000);
        let start = Instant::now();
        let class = BandwidthClass::Foreground;
        let admit = |peer, bytes, at| limits.admit(peer, bytes, class, false, at, 0.3);
        assert!(admit(1, 600, start));
        assert!(!admit(1, 600, start), "a second channel, the same link");
        assert!(admit(2, 600, start), "another peer");
        limits.refund(1, 600);
        assert!(admit(1, 600, start), "the first was not sent after all");
        assert!(admit(1, 600, start + Duration::from_secs(1)));

        assert!(admit(3, 1, start + PEER_IDLE * 2));
        assert_eq!(limits.peers.lock().len(), 1, "idle peers are forgotten");
    }
}
