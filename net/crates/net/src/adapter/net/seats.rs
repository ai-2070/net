// SPDX-License-Identifier: MIT OR Apache-2.0
//! How many sessions strangers may hold on an open mesh.
//!
//! An identity costs nothing there, so sessions are counted by what a stranger
//! cannot make up as easily: the address the handshake came from. One source
//! is an IPv4 address or an IPv6 /64. Whoever comes through a hub this node
//! chose counts toward the total only: the hub has its own limits, and all its
//! members share its address.
//!
//! A [`Seat`] is held by the session and given back when that is dropped, so
//! the count is of the memory in use and no path that closes a session has to
//! remember it. A full node refuses newcomers. It closes nobody's session.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;

use super::PeerAddr;

/// See [`super::MeshNodeConfig::sessions_per_source`].
pub(super) const SESSIONS_PER_SOURCE: usize = 64;
/// See [`super::MeshNodeConfig::max_sessions`], on a hub.
pub(super) const HUB_SESSIONS: usize = 16_384;
/// The same on any other node.
pub(super) const MEMBER_SESSIONS: usize = 1_024;

/// Who a session is counted against.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Source {
    V4([u8; 4]),
    /// The /64, which is what one subscriber is given.
    V6([u8; 8]),
    /// An endpoint that is not an IP address.
    Endpoint(PeerAddr),
    /// A hub that this node dials and did not choose, by node id, whatever its
    /// address is.
    Hub(u64),
}

/// How many times the share of an address a [`Source::Hub`] has. With the few
/// that a node dials, all of them together do not fill it.
const HUB_SHARE: usize = 8;

impl Source {
    /// This source's part of something of which an address may have `each`.
    pub(super) fn share(self, each: usize) -> usize {
        match self {
            Self::Hub(_) => each.saturating_mul(HUB_SHARE),
            _ => each,
        }
    }

    pub(super) fn of(addr: PeerAddr) -> Self {
        let PeerAddr::Udp(addr) = addr else {
            return Self::Endpoint(addr);
        };
        match addr.ip().to_canonical() {
            IpAddr::V4(ip) => Self::V4(ip.octets()),
            IpAddr::V6(ip) => {
                let mut net = [0; 8];
                net.copy_from_slice(&ip.octets()[..8]);
                Self::V6(net)
            }
        }
    }
}

#[derive(Default)]
struct Taken {
    total: usize,
    by_source: HashMap<Source, usize>,
}

/// The seats of one node. Clones share them.
#[derive(Clone)]
pub(super) struct Seats {
    per_source: usize,
    most: usize,
    taken: Arc<parking_lot::Mutex<Taken>>,
}

impl Seats {
    pub(super) fn new(per_source: usize, most: usize) -> Self {
        Self {
            per_source,
            most,
            taken: Arc::default(),
        }
    }

    /// A seat for a session from `source`, or `None` when it has its share or
    /// the node is full. `None` for a source counts toward the total only. One
    /// that `replaces` a session is always given: the old one's comes back.
    pub(super) fn take(&self, source: Option<Source>, replaces: bool) -> Option<Seat> {
        let mut taken = self.taken.lock();
        if !replaces && taken.total >= self.most {
            return None;
        }
        if let Some(source) = source {
            let held = taken.by_source.get(&source).copied().unwrap_or(0);
            if !replaces && held >= source.share(self.per_source) {
                return None;
            }
            taken.by_source.insert(source, held + 1);
        }
        taken.total += 1;
        Some(Seat {
            source,
            taken: self.taken.clone(),
        })
    }

    #[cfg(test)]
    fn count(&self) -> (usize, usize) {
        let taken = self.taken.lock();
        (taken.total, taken.by_source.len())
    }
}

/// One session's place. Dropping it gives the place back.
pub(super) struct Seat {
    source: Option<Source>,
    taken: Arc<parking_lot::Mutex<Taken>>,
}

impl Drop for Seat {
    fn drop(&mut self) {
        let mut taken = self.taken.lock();
        taken.total -= 1;
        let Some(source) = self.source else { return };
        if let Some(held) = taken.by_source.get_mut(&source) {
            *held -= 1;
            if *held == 0 {
                taken.by_source.remove(&source);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(addr: &str) -> Option<Source> {
        Some(Source::of(PeerAddr::Udp(addr.parse().unwrap())))
    }

    #[test]
    fn one_source_cannot_take_the_seats_of_another() {
        let seats = Seats::new(2, 10);
        let _a = seats.take(at("192.0.2.1:1000"), false).unwrap();
        let _b = seats.take(at("192.0.2.1:1001"), false).unwrap();
        assert!(seats.take(at("192.0.2.1:1002"), false).is_none());
        assert!(seats.take(at("192.0.2.2:1000"), false).is_some());
    }

    #[test]
    fn a_hub_has_a_larger_share_that_still_ends() {
        let seats = Seats::new(2, 100);
        let held: Vec<_> = (0..50)
            .map_while(|_| seats.take(Some(Source::Hub(1)), false))
            .collect();
        assert_eq!(held.len(), 2 * HUB_SHARE);
    }

    #[test]
    fn an_ipv6_subscriber_is_one_source_and_a_mapped_address_is_ipv4() {
        assert_eq!(at("[2001:db8:0:1::1]:1"), at("[2001:db8:0:1:ffff::2]:2"));
        assert_ne!(at("[2001:db8:0:1::1]:1"), at("[2001:db8:0:2::1]:1"));
        assert_eq!(at("[::ffff:192.0.2.1]:1"), at("192.0.2.1:2"));
    }

    #[test]
    fn a_full_node_refuses_and_a_closed_session_leaves_nothing_behind() {
        let seats = Seats::new(2, 3);
        let held: Vec<_> = (0..3).map(|_| seats.take(None, false).unwrap()).collect();
        assert!(seats.take(at("192.0.2.1:1"), false).is_none());
        assert!(seats.take(None, true).is_some(), "a member renews its keys");
        drop(held);
        drop(seats.take(at("192.0.2.1:1"), false).unwrap());
        assert_eq!(seats.count(), (0, 0));
    }
}
