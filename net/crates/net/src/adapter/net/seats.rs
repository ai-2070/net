// SPDX-License-Identifier: MIT OR Apache-2.0
//! How many sessions strangers may hold on an open mesh.
//!
//! An identity costs nothing there, so sessions are counted by what a stranger
//! cannot make up as easily: the address the handshake came from. One source
//! is an IPv4 address or an IPv6 /64, and the /56 and the /48 around that have
//! limits too ([`Tally`]). Whoever comes through a hub this node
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
    /// The /64, which is the least that one subscriber is given.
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

/// What each source has of something, and each network it is part of. One
/// customer may have a whole /56 or /48, so these have 4 and 8 times the share of
/// a /64.
#[derive(Debug, Default)]
pub(super) struct Tally(HashMap<(Source, u8), usize>);

impl Tally {
    /// `source` and the networks around it, with how many shares each has.
    fn nets(source: Source) -> impl Iterator<Item = ((Source, u8), usize)> {
        let around = match source {
            Source::V6([a, b, c, d, e, f, g, _]) => [
                Some(((Source::V6([a, b, c, d, e, f, g, 0]), 56), 4)),
                Some(((Source::V6([a, b, c, d, e, f, 0, 0]), 48), 8)),
            ],
            _ => [None, None],
        };
        std::iter::once(((source, 64), 1)).chain(around.into_iter().flatten())
    }

    /// How much more `source` may have where an address may have `each`.
    pub(super) fn room(&self, source: Source, each: usize) -> usize {
        let each = source.share(each);
        let left = Self::nets(source).map(|(net, shares)| {
            let held = self.0.get(&net).copied().unwrap_or(0);
            each.saturating_mul(shares).saturating_sub(held)
        });
        left.min().unwrap_or(0)
    }

    pub(super) fn add(&mut self, source: Source, n: usize) {
        for (net, _) in Self::nets(source).filter(|_| n > 0) {
            *self.0.entry(net).or_default() += n;
        }
    }

    pub(super) fn sub(&mut self, source: Source, n: usize) {
        for (net, _) in Self::nets(source) {
            if let Some(held) = self.0.get_mut(&net) {
                *held = held.saturating_sub(n);
                if *held == 0 {
                    self.0.remove(&net);
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Default)]
struct Taken {
    total: usize,
    by_source: Tally,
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
            if !replaces && taken.by_source.room(source, self.per_source) == 0 {
                return None;
            }
            taken.by_source.add(source, 1);
        }
        taken.total += 1;
        Some(Seat {
            source,
            taken: self.taken.clone(),
        })
    }

    /// Whether half the seats are taken. From then on they are for those who
    /// receive at their address, or a flood of forged ones would take them all.
    pub(super) fn are_low(&self) -> bool {
        self.taken.lock().total >= self.most / 2
    }

    #[cfg(test)]
    fn is_unused(&self) -> bool {
        let taken = self.taken.lock();
        taken.total == 0 && taken.by_source.is_empty()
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
        if let Some(source) = self.source {
            taken.by_source.sub(source, 1);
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
    fn an_ipv6_customer_with_many_networks_does_not_fill_a_node() {
        let seats = Seats::new(2, 1_000);
        let from = |nets: std::ops::Range<u32>, prefix: &str| {
            let nets = nets.flat_map(|n| [n, n, n]);
            let taken = nets.filter_map(|n| {
                let [_, _, high, low] = n.to_be_bytes();
                seats.take(at(&format!("[{prefix}:{high:x}{low:02x}::1]:1")), false)
            });
            taken.collect::<Vec<_>>()
        };
        let one = from(0..200, "2001:db8:1");
        assert_eq!(one.len(), 2 * 4, "a /56");
        let more = from(0x100..0x1000, "2001:db8:1");
        assert_eq!(one.len() + more.len(), 2 * 8, "a /48");
        assert_eq!(from(0..1, "2001:db8:2").len(), 2, "somebody else");
        drop((one, more));
        assert!(seats.is_unused());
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
        assert!(seats.is_unused());
    }
}
