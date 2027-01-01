// SPDX-License-Identifier: MIT OR Apache-2.0
//! For whom a node carries, and whom it believes about other nodes.
//!
//! On a private mesh every node holds the key, and each carries for all and
//! believes all. An open mesh's key is public, so there:
//!
//! - a **hub** carries for everybody ([`MeshNodeConfig::carry`]);
//! - any other node carries only inside its own organization: both ends have to
//!   be members of it;
//! - a node believes the hubs it chose ([`MeshNode::trust_carrier`]) and the
//!   members of its own organization about anybody, and any other hub only
//!   about the nodes that name it ([`super::hubs`]).
//!
//! Belief concerns the way to a node. What a node says of itself is signed, and
//! a session is encrypted from end to end, whoever carries it.
//!
//! [`MeshNodeConfig::carry`]: super::MeshNodeConfig::carry
//! [`MeshNode::trust_carrier`]: super::MeshNode::trust_carrier

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use dashmap::{DashMap, DashSet};

use super::publishers::Publishers;
use super::seats::Source;
use super::{MembershipGate, PeerAddr, PeerInfo};
use crate::adapter::net::behavior::fold::capability_bridge::owner_org_for;
use crate::adapter::net::behavior::fold::{CapabilityFold, Fold};
use crate::adapter::net::behavior::org::OrgId;

/// How often a packet from an unknown address may have the peers read again.
const LOOK_AGAIN: Duration = Duration::from_millis(100);

/// Who is attached at which address, read off the peers when a packet comes from
/// an address that is not here. A node that joined by a routed handshake is in no
/// other index by address.
#[derive(Default)]
struct Attached {
    by_addr: ArcSwap<HashMap<PeerAddr, Vec<u64>>>,
    read_at: parking_lot::Mutex<Option<Instant>>,
}

impl Attached {
    /// The nodes whose sessions end at `addr`.
    fn at(&self, addr: PeerAddr, peers: &DashMap<u64, PeerInfo>) -> Vec<u64> {
        let here = |node: &u64| peers.get(node).is_some_and(|p| ends_at(&p) == Some(addr));
        let known = || -> Vec<u64> {
            let by_addr = self.by_addr.load();
            let nodes = by_addr.get(&addr).into_iter().flatten().copied();
            nodes.filter(|node| here(node)).collect()
        };
        let nodes = known();
        if !nodes.is_empty() {
            return nodes;
        }
        let mut read_at = self.read_at.lock();
        if read_at.is_some_and(|at| at.elapsed() < LOOK_AGAIN) {
            return nodes;
        }
        let mut by_addr: HashMap<PeerAddr, Vec<u64>> = HashMap::new();
        for peer in peers.iter() {
            if let Some(addr) = ends_at(&peer) {
                by_addr.entry(addr).or_default().push(*peer.key());
            }
        }
        self.by_addr.store(Arc::new(by_addr));
        *read_at = Some(Instant::now());
        drop(read_at);
        known()
    }
}

/// The address of `peer` itself, unless it is behind a relay.
pub(super) fn ends_at(peer: &PeerInfo) -> Option<PeerAddr> {
    (!peer.transport.needs_routing_header()).then(|| peer.addr())
}

/// See the module docs. Clones share the node's state.
#[derive(Clone)]
pub(super) struct Carriage {
    /// Whether the mesh key is public.
    open: bool,
    /// See [`super::MeshNodeConfig::carry`].
    carry: Option<bool>,
    /// The hubs this node chose, by node id.
    hubs: Arc<DashSet<u64>>,
    /// The hubs it dials without having chosen them ([`Self::dials`]).
    dialled: Arc<DashSet<u64>>,
    /// Who named which hub.
    publishers: Arc<Publishers>,
    attached: Arc<Attached>,
    membership: Arc<MembershipGate>,
    fold: Arc<Fold<CapabilityFold>>,
}

impl Carriage {
    pub(super) fn new(
        config: &super::MeshNodeConfig,
        membership: Arc<MembershipGate>,
        fold: Arc<Fold<CapabilityFold>>,
        publishers: Arc<Publishers>,
    ) -> Self {
        Self {
            open: config.public_psk,
            carry: config.carry,
            hubs: Arc::default(),
            dialled: Arc::default(),
            publishers,
            attached: Arc::default(),
            membership,
            fold,
        }
    }

    pub(super) fn trust(&self, hub: u64) {
        self.hubs.insert(hub);
    }

    pub(super) fn distrust(&self, hub: u64) {
        self.hubs.remove(&hub);
    }

    /// `hub` is one that this node dials to reach the nodes behind it. It is
    /// believed about those that name it only, and has a larger share than an
    /// address, because many come through it.
    pub(super) fn dials(&self, hub: u64, yes: bool) {
        match yes {
            true => self.dialled.insert(hub),
            false => self.dialled.remove(&hub).is_some(),
        };
    }

    /// The hubs this node chose.
    pub(super) fn chosen(&self) -> Vec<u64> {
        let mut hubs: Vec<u64> = self.hubs.iter().map(|hub| *hub).collect();
        hubs.sort_unstable();
        hubs
    }

    /// Whether this node carries for everybody.
    pub(super) fn for_all(&self) -> bool {
        self.carry.unwrap_or(!self.open)
    }

    /// The organization inside which this node carries, when that is all.
    pub(super) fn own_org(&self) -> Option<OrgId> {
        (self.open && self.carry.is_none())
            .then(|| self.membership.own_org())
            .flatten()
    }

    /// Whether this node carries what `node` sends or is sent, as far as that
    /// end is concerned.
    pub(super) fn serves(&self, node: u64) -> bool {
        self.for_all() || self.own_org().is_some_and(|org| self.belongs(node, org))
    }

    /// Whether this node carries from `a` to `b`.
    pub(super) fn between(&self, a: u64, b: u64) -> bool {
        self.for_all() || (self.serves(a) && self.serves(b))
    }

    /// Whether to pass on a packet for `to` that came from `source`. On an open
    /// mesh that takes a session at the address, and one with a colleague unless
    /// this node is a hub.
    pub(super) fn takes_packet(
        &self,
        source: PeerAddr,
        to: u64,
        peers: &DashMap<u64, PeerInfo>,
    ) -> bool {
        if !self.open {
            return self.for_all();
        }
        if !self.serves(to) {
            return false;
        }
        let from = self.attached.at(source, peers);
        !from.is_empty() && from.into_iter().all(|node| self.serves(node))
    }

    /// On an open mesh, the one node whose session ends at `source`.
    pub(super) fn neighbour(
        &self,
        source: PeerAddr,
        peers: &DashMap<u64, PeerInfo>,
    ) -> Option<u64> {
        if !self.open {
            return None;
        }
        match self.attached.at(source, peers)[..] {
            [node] => Some(node),
            _ => None,
        }
    }

    /// Whom to count what comes from `source` against. `None` when a carrier that
    /// this node believes let it through, which has limits of its own.
    pub(super) fn counts(
        &self,
        source: PeerAddr,
        peers: &DashMap<u64, PeerInfo>,
    ) -> Option<Source> {
        let at = self.attached.at(source, peers);
        if at.iter().any(|node| self.believes(*node)) {
            return None;
        }
        let hub = at.into_iter().find(|node| self.dialled.contains(node));
        Some(hub.map_or_else(|| Source::of(source), Source::Hub))
    }

    /// Whether the node with the routing id `from` is known to have sent what
    /// came from `source`: by its session there, or by a carrier this node
    /// believes.
    pub(super) fn sent(&self, from: u64, source: PeerAddr, peers: &DashMap<u64, PeerInfo>) -> bool {
        let at = self.attached.at(source, peers);
        at.into_iter()
            .any(|node| super::routing_id(node) == from || self.believes(node))
    }

    /// Whether to believe the session peer `node` about others.
    pub(super) fn believes(&self, node: u64) -> bool {
        !self.open || self.hubs.contains(&node) || self.is_colleague(node)
    }

    /// Whether to believe the session peer `node` about `origin`: also when
    /// `origin` says itself that it is attached to `node`.
    pub(super) fn believes_about(&self, node: u64, origin: u64) -> bool {
        self.believes(node) || self.publishers.uses(origin, node, Instant::now())
    }

    /// Whether to take a way to `origin` through `from` from a pingwave.
    /// Nothing authenticates one, not even against its source address, so on an
    /// open mesh it only offers a way to a node whose signed announcement is
    /// here, and through a colleague only to another colleague.
    pub(super) fn takes_pingwave(&self, from: u64, origin: u64, hop_count: u8) -> bool {
        if !self.open || (self.for_all() && hop_count == 0 && origin == from) {
            return true;
        }
        let announced = || self.fold.with_state(|s| s.keys_for(origin).is_some());
        let believed = self.hubs.contains(&from)
            || (self.is_colleague(from) && self.is_colleague(origin))
            || self.publishers.uses(origin, from, Instant::now());
        believed && announced()
    }

    /// Whether `node` is a proven member of this node's own organization.
    fn is_colleague(&self, node: u64) -> bool {
        (self.membership.own_org()).is_some_and(|org| self.belongs(node, org))
    }

    /// By the certificate its session was accepted on, or the one in its signed
    /// announcement.
    fn belongs(&self, node: u64, org: OrgId) -> bool {
        self.membership.admitted_org(node) == Some(org)
            || owner_org_for(&self.fold, node) == Some(org)
    }
}
