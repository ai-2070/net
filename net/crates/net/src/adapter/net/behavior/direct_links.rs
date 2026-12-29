//! Which nodes this node's peers reach directly, so that an announcement takes
//! the direct path where there is one, and the relayed path where there is not.
//!
//! An announcement is flooded: every node passes on what is new to it to all
//! its peers. That is what carries it across a mesh where not everybody hears
//! everybody. But where they do, each of `n` nodes sends `n` copies of what all
//! of them have already, and the traffic of a start grows with the cube of
//! `n`. In a car with 16 nodes two thirds of all packets were such copies, and
//! services were found after 220 ms instead of 17.
//!
//! So each node tells its peers whom it reaches directly
//! ([`SUBPROTOCOL_DIRECT_LINKS`]), and a relay leaves out a peer that has a
//! direct link to the origin. Pingwaves cannot say this. A copy that comes
//! through a relay is a repeat of the origin's own and is dropped, so in a full
//! mesh they show few of the links. They are not authenticated either, and
//! with a forged one anybody could keep announcements from somebody else. A
//! node's own word, in its session, costs at most that node its own copies.
//!
//! - **[`RELAYS`] nodes that hear the origin go on relaying to everybody**, in
//!   case its own packet is lost or the link has just broken. Which ones
//!   follows from the ids and links, so nodes that know the same links agree.
//! - **A peer that said nothing gets every copy.** Older versions do not.
//! - **It is not used for routes.** A link that has gone for a moment longer
//!   than its node knows costs copies that two relays still send.
//! - **It is told to peers and goes no further.** This is not a link-state
//!   database: a node knows its peers' links, not the mesh's.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use tokio::sync::Notify;

/// The nodes the sender has a direct session with. It replaces what the sender
/// said before on the same session. A node that does not know this id drops it.
///
/// ```text
/// version(1) ‖ sequence(8) ‖ node id(8) × n        little-endian, n ≤ 128
/// ```
pub const SUBPROTOCOL_DIRECT_LINKS: u16 = 0x0C07;

const VERSION: u8 = 1;
const HEADER: usize = 9;
/// Links in a message: with 128 it fits one datagram on every path. A node with
/// more tells none, and is sent every copy.
const MAX_LINKS: usize = 128;
/// How many nodes that hear an origin relay to those that hear it as well.
const RELAYS: usize = 2;
/// Links change in bursts, when nodes start: how long changes are gathered.
pub(crate) const GATHER: Duration = Duration::from_millis(10);
/// Everything is sent twice. The first may overtake the handshake that installs
/// the session at the other end, and is dropped then.
pub(crate) const RESEND: Duration = Duration::from_millis(100);
/// And again after this long, in case both were lost.
const REFRESH: Duration = Duration::from_secs(30);

/// What one peer said last.
struct Told {
    session: u64,
    sequence: u64,
    nodes: HashSet<u64>,
}

/// See the module docs.
#[derive(Default)]
pub(crate) struct DirectLinks {
    peers: DashMap<u64, Told>,
    /// What this node says of itself.
    own: parking_lot::RwLock<HashSet<u64>>,
    /// A session came or went.
    pub(crate) changed: Notify,
    /// Copies not sent.
    spared: AtomicU64,
}

impl DirectLinks {
    /// `peer` sent `message` on `session`. `false` if it is not one.
    pub(crate) fn hear(&self, peer: u64, session: u64, message: &[u8]) -> bool {
        let Some((sequence, nodes)) = decode(message) else {
            return false;
        };
        let told = Told {
            session,
            sequence,
            nodes,
        };
        let mut known = self.peers.entry(peer).or_insert_with(|| Told {
            session,
            sequence: 0,
            nodes: HashSet::new(),
        });
        if known.session != session || known.sequence < sequence {
            *known = told;
        }
        true
    }

    /// Forget those that are no peers any more.
    pub(crate) fn retain(&self, is_peer: impl Fn(u64) -> bool) {
        self.peers.retain(|peer, _| is_peer(*peer));
    }

    fn has(&self, node: u64, link: u64) -> bool {
        (self.peers.get(&node)).is_some_and(|told| told.nodes.contains(&link))
    }

    /// Who passes on what `origin` announced. A node that is not `alive` does
    /// not.
    pub(crate) fn relays(&self, origin: u64, me: u64, alive: impl Fn(u64) -> bool) -> Relays<'_> {
        let mut hearers: Vec<u64> = (self.peers.iter())
            .filter(|told| told.nodes.contains(&origin))
            .map(|told| *told.key())
            .collect();
        hearers.retain(|node| alive(*node));
        if self.own.read().contains(&origin) {
            hearers.push(me);
        }
        hearers.sort_unstable_by_key(|node| (rank(origin, *node), *node));
        Relays {
            links: self,
            origin,
            me,
            hearers,
        }
    }

    pub(crate) fn note_spared(&self, copies: usize) {
        self.spared.fetch_add(copies as u64, Ordering::Relaxed);
    }

    pub(crate) fn spared(&self) -> u64 {
        self.spared.load(Ordering::Relaxed)
    }
}

/// See [`DirectLinks::relays`].
pub(crate) struct Relays<'a> {
    links: &'a DirectLinks,
    origin: u64,
    me: u64,
    /// Those that hear the origin, first the ones that relay.
    hearers: Vec<u64>,
}

impl Relays<'_> {
    /// Whether this node can leave out `peer`: it hears the origin, and enough
    /// others that hear it too have a link to `peer`.
    pub(crate) fn spare(&self, peer: u64) -> bool {
        if !self.links.has(peer, self.origin) {
            return false;
        }
        let mut first = (self.hearers.iter())
            .filter(|relay| **relay != peer)
            .filter(|relay| **relay == self.me || self.links.has(**relay, peer))
            .take(RELAYS);
        let others = first.by_ref().take_while(|relay| **relay != self.me);
        others.count() == RELAYS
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

/// What this node has told whom.
#[derive(Default)]
pub(crate) struct Teller {
    sequence: u64,
    told: HashMap<u64, Sent>,
}

struct Sent {
    session: u64,
    sequence: u64,
    again: bool,
    at: Instant,
}

impl Teller {
    /// This node has direct links to `peers`, each with its session. Returns
    /// what to send, and to which of them.
    pub(crate) fn round(
        &mut self,
        links: &DirectLinks,
        peers: &[(u64, u64)],
        now: Instant,
    ) -> (Vec<u8>, Vec<u64>) {
        let nodes: HashSet<u64> = peers.iter().map(|(peer, _)| *peer).collect();
        if self.sequence == 0 || *links.own.read() != nodes {
            self.sequence += 1;
            self.told.retain(|peer, _| nodes.contains(peer));
            *links.own.write() = nodes;
        }
        let mut to = Vec::new();
        for &(peer, session) in peers {
            let sent = (self.told.get(&peer))
                .filter(|sent| sent.session == session && sent.sequence == self.sequence);
            let again = match sent {
                None => true,
                Some(sent) if sent.again && now >= sent.at + RESEND => false,
                Some(sent) if now >= sent.at + REFRESH => false,
                Some(_) => continue,
            };
            let sent = Sent {
                session,
                sequence: self.sequence,
                again,
                at: now,
            };
            self.told.insert(peer, sent);
            to.push(peer);
        }
        let mut own: Vec<u64> = peers.iter().map(|(peer, _)| *peer).collect();
        own.sort_unstable();
        (encode(self.sequence, &own), to)
    }

    /// Whether something is to be sent a second time.
    pub(crate) fn owes(&self) -> bool {
        self.told.values().any(|sent| sent.again)
    }
}

fn encode(sequence: u64, nodes: &[u64]) -> Vec<u8> {
    let nodes = if nodes.len() > MAX_LINKS { &[] } else { nodes };
    let mut message = Vec::with_capacity(HEADER + nodes.len() * 8);
    message.push(VERSION);
    message.extend_from_slice(&sequence.to_le_bytes());
    for node in nodes {
        message.extend_from_slice(&node.to_le_bytes());
    }
    message
}

fn decode(message: &[u8]) -> Option<(u64, HashSet<u64>)> {
    let (version, rest) = message.split_first()?;
    let (sequence, rest) = rest.split_first_chunk::<8>()?;
    let (nodes, partial) = rest.as_chunks::<8>();
    if *version != VERSION || !partial.is_empty() || nodes.len() > MAX_LINKS {
        return None;
    }
    let nodes = nodes.iter().map(|node| u64::from_le_bytes(*node));
    Some((u64::from_le_bytes(*sequence), nodes.collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGIN: u64 = 1_000;

    /// What `me` knows in a mesh with these links, `silent` nodes aside.
    fn known(me: u64, links: &[(u64, u64)], silent: &[u64]) -> DirectLinks {
        let of = |node: u64| -> Vec<u64> {
            let ends = links.iter().flat_map(|(a, b)| [(*a, *b), (*b, *a)]);
            ends.filter(|(a, _)| *a == node).map(|(_, b)| b).collect()
        };
        let known = DirectLinks::default();
        *known.own.write() = of(me).into_iter().collect();
        for peer in of(me).into_iter().filter(|peer| !silent.contains(peer)) {
            assert!(known.hear(peer, 7, &encode(1, &of(peer))));
        }
        known
    }

    fn full_mesh(nodes: &[u64]) -> Vec<(u64, u64)> {
        let pairs = |(i, a): (usize, &u64)| -> Vec<(u64, u64)> {
            nodes[i + 1..].iter().map(|b| (*a, *b)).collect()
        };
        nodes.iter().enumerate().flat_map(pairs).collect()
    }

    /// How many copies each peer of the origin is sent by the others.
    fn copies(nodes: &[u64], links: &[(u64, u64)], down: &[u64]) -> HashMap<u64, usize> {
        let mut copies: HashMap<u64, usize> = nodes.iter().map(|n| (*n, 0)).collect();
        for me in nodes.iter().filter(|n| !down.contains(n)) {
            let known = known(*me, links, &[]);
            let relays = known.relays(ORIGIN, *me, |n| !down.contains(&n));
            for peer in known.own.read().iter().filter(|n| **n != ORIGIN) {
                if !relays.spare(*peer) {
                    *copies.get_mut(peer).unwrap() += 1;
                }
            }
        }
        copies
    }

    #[test]
    fn in_a_full_mesh_everyone_gets_two_more_copies_however_many_they_are() {
        for size in [3, 4, 16, 100] {
            let nodes: Vec<u64> = (1..=size).collect();
            let links = full_mesh(&[&nodes[..], &[ORIGIN]].concat());
            let copies = copies(&nodes, &links, &[]);
            assert!(copies.values().all(|n| *n == RELAYS), "{size}: {copies:?}");
        }
    }

    #[test]
    fn a_relay_that_is_down_is_replaced() {
        let nodes: Vec<u64> = (1..=16).collect();
        let links = full_mesh(&[&nodes[..], &[ORIGIN]].concat());
        for down in &nodes {
            let copies = copies(&nodes, &links, &[*down]);
            let mut up = nodes.iter().filter(|n| *n != down);
            assert!(up.all(|n| copies[n] == RELAYS), "without {down}");
        }
    }

    #[test]
    fn a_node_that_does_not_hear_the_origin_gets_every_copy() {
        let nodes: Vec<u64> = (1..=8).collect();
        let mut links = full_mesh(&[&nodes[..], &[ORIGIN]].concat());
        links.retain(|link| *link != (3, ORIGIN));
        let copies = copies(&nodes, &links, &[]);
        assert_eq!(copies[&3], 7);
        // It is not counted on as a relay, but passes on what reaches it.
        let others = nodes.iter().filter(|n| **n != 3);
        assert!(others.clone().all(|n| copies[n] >= RELAYS), "{copies:?}");
    }

    /// Two segments: 1 to 4 and 5 to 8 hear each other and the origin, but only
    /// 4 and 5 hear one another. Nobody counts on a relay across the gap.
    #[test]
    fn only_a_relay_with_a_link_to_the_peer_counts() {
        let (left, right) = ([1, 2, 3, 4, ORIGIN], [5, 6, 7, 8, ORIGIN]);
        let links = [full_mesh(&left), full_mesh(&right), vec![(4, 5)]].concat();
        let copies = copies(&[1, 2, 3, 4, 5, 6, 7, 8], &links, &[]);
        assert!(copies.values().all(|n| *n >= RELAYS), "{copies:?}");
    }

    #[test]
    fn a_peer_that_said_nothing_gets_its_copy() {
        let nodes: Vec<u64> = (1..=8).chain([ORIGIN]).collect();
        for me in 1..=7 {
            let known = known(me, &full_mesh(&nodes), &[8]);
            assert!(!known.relays(ORIGIN, me, |_| true).spare(8), "{me}");
        }
    }

    #[test]
    fn the_last_word_on_a_session_counts() {
        let links = DirectLinks::default();
        assert!(links.hear(1, 7, &encode(2, &[5])));
        assert!(links.hear(1, 7, &encode(1, &[6])), "late, but well formed");
        assert!(links.has(1, 5) && !links.has(1, 6));
        assert!(links.hear(1, 7, &encode(3, &[])));
        assert!(!links.has(1, 5), "the link is gone");
        // It restarted, and counts from the beginning.
        assert!(links.hear(1, 8, &encode(1, &[6])));
        assert!(links.has(1, 6));
        links.retain(|peer| peer != 1);
        assert!(links.peers.is_empty());
    }

    #[test]
    fn what_is_not_a_message_is_refused() {
        let (links, good) = (DirectLinks::default(), encode(1, &[5]));
        let mut version = good.clone();
        version[0] = 2;
        let many = [&good[..HEADER], &[0; 8 * (MAX_LINKS + 1)]].concat();
        for bad in [&[][..], &good[..8], &good[..16], &version, &many] {
            assert!(!links.hear(1, 7, bad));
        }
        assert!(links.peers.is_empty());
        let most: Vec<u64> = (0..MAX_LINKS as u64).collect();
        assert_eq!(decode(&encode(1, &most)).unwrap().1.len(), MAX_LINKS);
        let more: Vec<u64> = (0..=MAX_LINKS as u64).collect();
        assert!(decode(&encode(1, &more)).unwrap().1.is_empty());
    }

    #[test]
    fn every_change_is_told_twice_and_then_now_and_then() {
        let (links, start) = (DirectLinks::default(), Instant::now());
        let mut teller = Teller::default();
        let mut round = |peers: &[(u64, u64)], at: Duration| {
            let (message, to) = teller.round(&links, peers, start + at);
            (decode(&message).unwrap().0, to)
        };
        let ms = Duration::from_millis;
        assert_eq!(round(&[(1, 7), (2, 7)], ms(0)), (1, vec![1, 2]));
        assert_eq!(round(&[(1, 7), (2, 7)], ms(50)), (1, vec![]));
        assert_eq!(round(&[(1, 7), (2, 7)], ms(100)), (1, vec![1, 2]));
        assert_eq!(round(&[(1, 7), (2, 7)], ms(900)), (1, vec![]));
        assert_eq!(round(&[(1, 7), (2, 8)], ms(900)), (1, vec![2]), "restarted");
        assert_eq!(round(&[(1, 7)], ms(910)), (2, vec![1]), "2 has gone");
        assert_eq!(round(&[(1, 7)], ms(1_010)), (2, vec![1]));
        assert_eq!(round(&[(1, 7)], ms(1_010) + REFRESH), (2, vec![1]));
        assert!(!teller.owes());
        assert_eq!(*links.own.read(), HashSet::from([1]));
    }
}
