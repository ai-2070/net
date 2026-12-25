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
use super::replication_config::PEER_SYNC_BYTES_PER_S_MIN;
use super::replication_range::RANGE_WINDOW_BYTES;
use crate::adapter::net::behavior::placement::NodeId;

/// Windows of `RANGE_WINDOW_BYTES` (256 KiB) in flight to this node at once:
/// 2 MiB, half its socket's receive buffer.
pub(super) const WINDOWS_AT_ONCE: usize = 8;

const _: () = assert!(PEER_SYNC_BYTES_PER_S_MIN == RANGE_WINDOW_BYTES as u64);

/// A peer, and how much may go to it a second
/// ([`ReplicationConfig::peer_sync_bytes_per_s`](super::ReplicationConfig::peer_sync_bytes_per_s)).
/// Channels that name the same link share one budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Link {
    pub(super) peer: NodeId,
    pub(super) bytes_per_s: u64,
}

impl Link {
    fn budget(self, now: Instant) -> BandwidthBudget {
        BandwidthBudget::new(1.0, self.bytes_per_s, now)
    }

    /// [`BandwidthBudget::max_class_grant`] on this link.
    pub(super) fn max_class_grant(self, class: BandwidthClass, fraction: f32) -> u64 {
        self.budget(Instant::now()).max_class_grant(class, fraction)
    }

    /// [`BandwidthBudget::max_range_grant`] on this link.
    pub(super) fn max_range_grant(self, class: BandwidthClass, fraction: f32) -> u64 {
        self.budget(Instant::now()).max_range_grant(class, fraction)
    }
}

/// A link's budget is forgotten after this long unused. It is full again after
/// one second.
const LINK_IDLE: Duration = Duration::from_secs(60);

/// See the module comment.
pub(super) struct NodeLimits {
    turns: Arc<Semaphore>,
    links: Mutex<HashMap<Link, (Instant, BandwidthBudget)>>,
}

impl NodeLimits {
    pub(super) fn new() -> Self {
        Self::with(WINDOWS_AT_ONCE)
    }

    pub(super) fn with(windows: usize) -> Self {
        Self {
            turns: Arc::new(Semaphore::new(windows)),
            links: Mutex::new(HashMap::new()),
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

    /// Whether `bytes` may go over `link` now, for a channel whose own budget
    /// has admitted them. The arguments are
    /// [`BandwidthBudget::try_consume_response`]'s.
    pub(super) fn admit(
        &self,
        link: Link,
        bytes: u64,
        class: BandwidthClass,
        indivisible: bool,
        now: Instant,
        background_fraction: f32,
    ) -> bool {
        let mut links = self.links.lock();
        if !links.contains_key(&link) {
            links.retain(|_, (used, _)| now.saturating_duration_since(*used) < LINK_IDLE);
        }
        let (used, budget) = links.entry(link).or_insert_with(|| (now, link.budget(now)));
        *used = now;
        budget.try_consume_response(bytes, class, indivisible, now, background_fraction)
    }

    /// Give back bytes that were admitted and not sent.
    pub(super) fn refund(&self, link: Link, bytes: u64) {
        if let Some((_, budget)) = self.links.lock().get_mut(&link) {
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
        let limits = NodeLimits::with(1);
        let start = Instant::now();
        let class = BandwidthClass::Foreground;
        let link = |peer, bytes_per_s| Link { peer, bytes_per_s };
        let admit = |to, bytes, at| limits.admit(to, bytes, class, false, at, 0.3);
        assert!(admit(link(1, 1_000), 600, start));
        assert!(
            !admit(link(1, 1_000), 600, start),
            "a second channel, the same link"
        );
        assert!(admit(link(2, 1_000), 600, start), "another peer");
        assert!(admit(link(1, 2_000), 1_500, start), "another rate");
        limits.refund(link(1, 1_000), 600);
        assert!(
            admit(link(1, 1_000), 600, start),
            "the first was not sent after all"
        );
        assert!(admit(link(1, 1_000), 600, start + Duration::from_secs(1)));

        assert!(admit(link(3, 1_000), 1, start + LINK_IDLE * 2));
        assert_eq!(limits.links.lock().len(), 1, "idle links are forgotten");
    }
}
