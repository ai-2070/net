// SPDX-License-Identifier: MIT OR Apache-2.0
//! Attach a node to the mesh it joined: **direct first**, then the contact's
//! blind relay. The session authenticates the contact's key end-to-end on
//! either path, so neither an address, a DNS name nor a relay is trusted.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use net::adapter::net::MeshNode;
use net::error::AdapterError;
use tokio::time::Instant;

use super::bundle::MeshContact;
use super::descriptor::HubContact;
use super::hub_book::HubBook;
use super::invite::EnrollmentEndpoint;
use crate::bootstrap_credential::Psk;
use crate::identity::Identity;
use crate::mesh::{Mesh, MeshBuilder};

/// The longest a direct attach may take before the relay fallback, when the
/// contact also names a relay. Without a relay the direct path has the whole
/// wait.
const DIRECT_ATTACH_WAIT: Duration = Duration::from_secs(5);
/// What each hub gets at least, once a round over all of them found none.
/// Nobody waits for the later rounds.
const HUB_WAIT: Duration = Duration::from_secs(10);
/// Pause between direct handshake attempts inside one attach budget.
const DIRECT_RETRY_PAUSE: Duration = Duration::from_millis(500);

/// The path an attach used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachPath {
    /// The contact's own address.
    Direct,
    /// The contact's blind relay.
    Relay,
    /// The relay's TCP tunnel, because UDP to the relay went unanswered.
    RelayTcp,
}

impl AttachPath {
    /// Stable name for reports: `direct`, `relay` or `relay_tcp`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Relay => "relay",
            Self::RelayTcp => "relay_tcp",
        }
    }
}

impl core::fmt::Display for AttachPath {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why no session was established, for each path that was tried.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct AttachError(pub(super) String);

/// The hub a node attached to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AttachedHub {
    /// The hub's routing node id.
    pub node_id: u64,
    /// The path used.
    pub path: AttachPath,
}

/// Attach `node` to `contact` via the routed handshake, within `wait`.
pub async fn attach_contact(
    node: &Arc<MeshNode>,
    contact: &MeshContact,
    wait: Duration,
) -> Result<AttachPath, AttachError> {
    let deadline = Instant::now() + wait;
    let mut direct_failure = None;
    if let Some(addr) = contact.addr {
        let budget = if contact.relay.is_some() {
            // Never all of it: with several hubs the wait of one is short.
            DIRECT_ATTACH_WAIT.min(wait / 2)
        } else {
            wait
        };
        // Keep trying within the budget: a peer that just restarted can be
        // refused for a few heartbeats while its old session still looks
        // busy at the other end (C3), which outlasts one handshake's retries.
        let direct_deadline = Instant::now() + budget;
        loop {
            let attempt = tokio::time::timeout_at(
                direct_deadline,
                node.connect_via(addr, &contact.noise_pubkey, contact.node_id),
            )
            .await;
            match attempt {
                Ok(Ok(_)) => return Ok(AttachPath::Direct),
                // It has no more room for this address. The relay has another.
                Ok(Err(e)) if contact.relay.is_some() && e.is_refused_for_room() => {
                    direct_failure = Some(format!("direct {addr}: {e}"));
                    break;
                }
                // The contact itself answered, and says the same over the relay.
                Ok(Err(e @ AdapterError::SessionRefused(_))) => {
                    return Err(AttachError(format!("direct {addr}: {e}")))
                }
                Ok(Err(e)) => direct_failure = Some(format!("direct {addr}: {e}")),
                Err(_) => {
                    direct_failure = Some(format!("direct {addr}: timed out"));
                    break;
                }
            }
            if direct_deadline.saturating_duration_since(Instant::now()) < DIRECT_RETRY_PAUSE {
                break;
            }
            tokio::time::sleep(DIRECT_RETRY_PAUSE).await;
        }
    }
    if contact.relay.is_none() {
        return Err(AttachError(
            direct_failure.unwrap_or_else(|| "the contact names no address".to_string()),
        ));
    }
    match attach_relay(node, contact, deadline).await {
        Ok(path) => Ok(path),
        Err(relay_failure) => Err(AttachError(match direct_failure {
            Some(direct) => format!("{direct}; {relay_failure}"),
            None => relay_failure,
        })),
    }
}

#[cfg(feature = "nat-traversal")]
async fn attach_relay(
    node: &Arc<MeshNode>,
    contact: &MeshContact,
    deadline: Instant,
) -> Result<AttachPath, String> {
    let Some(relay) = &contact.relay else {
        return Err("the contact names no relay".to_string());
    };
    let name = relay.endpoint.as_str();
    let relayed = tokio::time::timeout_at(deadline, async {
        let addr = resolve(&relay.endpoint, node.local_addr()).await?;
        let via = node
            .relay_bind(addr, relay.registration)
            .await
            .map_err(|e| e.to_string())?;
        node.connect_via_endpoint(via, &contact.noise_pubkey, contact.node_id)
            .await
            .map(|_| addr)
            .map_err(|e| e.to_string())
    })
    .await;
    match relayed {
        Ok(Ok(addr)) if node.relay_tunneled(addr) => Ok(AttachPath::RelayTcp),
        Ok(Ok(_)) => Ok(AttachPath::Relay),
        Ok(Err(e)) => Err(format!("relay {name}: {e}")),
        Err(_) => Err(format!("relay {name}: timed out")),
    }
}

#[cfg(not(feature = "nat-traversal"))]
async fn attach_relay(
    _node: &Arc<MeshNode>,
    _contact: &MeshContact,
    _deadline: Instant,
) -> Result<AttachPath, String> {
    Err("relays need the `nat-traversal` feature".to_string())
}

/// Attach `node` to the first of `hubs` that answers, in order, within `wait`.
/// A hub that is `node` itself is skipped: `None` when no other is listed.
pub async fn attach_hubs(
    node: &Arc<MeshNode>,
    hubs: &[HubContact],
    wait: Duration,
) -> Result<Option<AttachedHub>, AttachError> {
    // Not only the one that answers: a hub also believes those that dial it.
    for hub in hubs.iter().filter(|hub| hub.entity != *node.entity_id()) {
        node.trust_carrier(hub.node_id());
    }
    attach_first(node, hubs, wait, |_, _| {}).await
}

/// [`attach_hubs`] for the hubs that `node` chose, and after them for `others`
/// that it only heard of. One of these is believed about other nodes while it is
/// tried, because of what it says on arrival, and then only if it is the one the
/// node is attached to.
pub(super) async fn attach_chosen(
    node: &Arc<MeshNode>,
    chosen: Vec<HubContact>,
    others: Vec<HubContact>,
    wait: Duration,
    tried: impl FnMut(&HubContact, bool),
) -> Result<Option<AttachedHub>, AttachError> {
    let ids = |hubs: &[HubContact]| -> Vec<u64> {
        let hubs = hubs.iter().filter(|hub| hub.entity != *node.entity_id());
        hubs.map(HubContact::node_id).collect()
    };
    let (own, heard_of) = (ids(&chosen), ids(&others));
    for hub in own.iter().chain(&heard_of) {
        node.trust_carrier(*hub);
    }
    let hubs: Vec<_> = chosen.into_iter().chain(others).collect();
    let attempt = attach_first(node, &hubs, wait, tried).await;
    let attached = attempt.as_ref().ok().copied().flatten();
    for hub in heard_of {
        if !own.contains(&hub) && attached.is_none_or(|a| a.node_id != hub) {
            node.distrust_carrier(hub);
        }
    }
    attempt
}

/// [`attach_hubs`] without choosing them, telling `tried` how each attempt ended.
async fn attach_first(
    node: &Arc<MeshNode>,
    hubs: &[HubContact],
    wait: Duration,
    mut tried: impl FnMut(&HubContact, bool),
) -> Result<Option<AttachedHub>, AttachError> {
    let deadline = Instant::now() + wait;
    let others = hubs.iter().filter(|hub| hub.entity != *node.entity_id());
    let others: Vec<_> = others.collect();
    let mut failures = Vec::new();
    for (i, hub) in others.iter().enumerate() {
        // An equal share of what is left, so that a dead hub cannot use up
        // the time of the ones after it.
        let left = deadline.saturating_duration_since(Instant::now());
        let share = left / u32::try_from(others.len() - i).unwrap_or(u32::MAX);
        let node_id = hub.node_id();
        let attempt = attach_hub(node, hub, share).await;
        tried(hub, attempt.is_ok());
        match attempt {
            Ok(path) => return Ok(Some(AttachedHub { node_id, path })),
            Err(e) => failures.push(format!("hub {node_id:#x}: {e}")),
        }
    }
    if failures.is_empty() {
        return Ok(None);
    }
    Err(AttachError(failures.join("; ")))
}

/// How often [`HubLink`] looks at its session.
const LINK_CHECK: Duration = Duration::from_secs(1);
/// First and longest pause between attach attempts of [`HubLink`].
const RETRY_MIN: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);
/// How often it writes down the hubs that announced themselves and, on a hub,
/// connects to them.
const LOOK_AROUND: Duration = Duration::from_secs(10);
/// Remembered hubs tried in one attempt, after the listed ones.
const REMEMBERED_AT_ONCE: usize = 4;
/// Other hubs that a hub keeps a session with, beside the one it is attached to.
const PEER_HUBS: usize = 8;
const PEER_WAIT: Duration = Duration::from_secs(5);

/// What a [`HubLink`] sees now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HubLinkState {
    /// The hub the node is attached to. `None` while it is not, and for good
    /// when the node is the only hub.
    pub hub: Option<AttachedHub>,
    /// Why the last attempt failed, until one succeeds.
    pub error: Option<String>,
    /// How often the link was lost and made again.
    pub reattaches: u64,
    /// Hubs it remembers beside those the descriptor lists.
    pub known_hubs: usize,
    /// On a hub, the other hubs it has a session with to reach the nodes behind
    /// them.
    pub peer_hubs: usize,
}

/// Keeps a node attached to a hub until dropped: when the session goes silent it
/// tries again, first the hubs the user named, then those of the descriptor, then
/// others it remembers. A node that is a hub also connects to those others.
#[derive(Debug)]
pub struct HubLink {
    keeper: Arc<Keeper>,
    // `None` while paused.
    task: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

#[derive(Debug)]
struct Keeper {
    state: parking_lot::Mutex<HubLinkState>,
    listed: Vec<HubContact>,
    book: parking_lot::Mutex<HubBook>,
    wait: Duration,
}

impl HubLink {
    /// Try the hubs once within `wait`, then keep the link in the background.
    /// Returns after the first attempt either way; see [`Self::state`].
    pub(super) async fn start(
        node: Arc<MeshNode>,
        listed: Vec<HubContact>,
        book: HubBook,
        wait: Duration,
    ) -> Self {
        let keeper = Arc::new(Keeper {
            state: parking_lot::Mutex::default(),
            listed,
            book: parking_lot::Mutex::new(book),
            wait,
        });
        keeper.attach(&node, 0).await;
        let task = parking_lot::Mutex::new(None);
        let link = Self { keeper, task };
        link.resume(node);
        link
    }

    /// Stop looking after the link, and let go of the node. The session with
    /// the hub stays as it is.
    pub fn pause(&self) {
        if let Some(task) = self.task.lock().take() {
            task.abort();
        }
    }

    /// Look after the link of `node`, the one this link was started for,
    /// again after [`Self::pause`]. Needs a Tokio runtime.
    pub fn resume(&self, node: Arc<MeshNode>) {
        let mut task = self.task.lock();
        if task.is_some() {
            return;
        }
        let keeper = self.keeper.clone();
        *task = Some(tokio::spawn(async move { keeper.keep(&node).await }));
    }

    /// The link as it is now.
    pub fn state(&self) -> HubLinkState {
        let mut state = self.keeper.state.lock().clone();
        state.known_hubs = self.keeper.book.lock().len();
        state
    }
}

impl Drop for HubLink {
    fn drop(&mut self) {
        self.pause();
    }
}

pub(super) fn unix_now() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.map_or(0, |d| d.as_secs())
}

/// Whether `node` has a session with `hub` that is not silent. A dead peer keeps
/// its table entry for a long while, so silence is what says that it is gone.
fn is_live(node: &MeshNode, hub: u64) -> bool {
    node.peer_session_id(hub).is_some() && !node.peer_session_is_silent(hub)
}

impl Keeper {
    /// One round over the hubs, the `round`th without success. A node believes a
    /// remembered hub about others only while it is attached to it.
    async fn attach(&self, node: &Arc<MeshNode>, round: usize) -> bool {
        let (named, others) = self.book.lock().ranked();
        let skip = match others.len() {
            0 => 0,
            len => round.saturating_mul(REMEMBERED_AT_ONCE) % len,
        };
        let some = others.len().min(REMEMBERED_AT_ONCE);
        let others = others.into_iter().cycle().skip(skip).take(some);
        let others: Vec<_> = others.collect();
        let chosen = named.into_iter().chain(self.listed.iter().cloned());
        let chosen: Vec<_> = chosen.collect();
        let mut results = Vec::new();
        let tried = |hub: &HubContact, ok| results.push((hub.clone(), ok));
        let wait = match (round, u32::try_from(chosen.len() + others.len())) {
            (1.., Ok(hubs)) => self.wait.max(HUB_WAIT * hubs),
            _ => self.wait,
        };
        let attempt = attach_chosen(node, chosen, others, wait, tried).await;
        let attached = attempt.as_ref().ok().copied().flatten();
        self.book.lock().round(&results, false, unix_now());
        if attached.is_some() {
            // Others take the way through the hub from it only once this node
            // has named it.
            let _ = node.announce_hub().await;
        }
        let ok = attempt.is_ok();
        let mut state = self.state.lock();
        state.hub = attached;
        state.error = attempt.err().map(|e| e.to_string());
        ok
    }

    async fn keep(&self, node: &Arc<MeshNode>) {
        let mut pause = RETRY_MIN;
        let mut was_attached = self.state.lock().hub.is_some();
        let mut round = 1;
        let mut look_at = Instant::now();
        loop {
            if Instant::now() >= look_at {
                self.look_around(node).await;
                look_at = Instant::now() + LOOK_AROUND;
            }
            let hub = self.state.lock().hub;
            if hub.is_some_and(|hub| is_live(node, hub.node_id)) {
                tokio::time::sleep(LINK_CHECK).await;
                continue;
            }
            if let Some(lost) = hub {
                self.state.lock().hub = None;
                let listed = self.listed.iter().any(|h| h.node_id() == lost.node_id);
                if !listed {
                    node.distrust_carrier(lost.node_id);
                }
            }
            let ok = self.attach(node, round).await;
            if self.state.lock().hub.is_some() {
                if was_attached {
                    self.state.lock().reattaches += 1;
                }
                was_attached = true;
                (pause, round) = (RETRY_MIN, 0);
            } else {
                // The only hub so far has nobody to dial, which is no failure.
                tokio::time::sleep(if ok { LOOK_AROUND } else { pause }).await;
                pause = (pause * 2).min(RETRY_MAX);
                round += 1;
            }
        }
    }

    /// Write down which hubs there are. A hub connects to some of them, and is
    /// then the way to its nodes for theirs, whoever runs them.
    async fn look_around(&self, node: &Arc<MeshNode>) {
        let own = node.entity_id();
        let found = node.known_hubs();
        (self.book.lock()).note(&found, own, &self.listed, unix_now());
        if !node.is_hub() {
            return;
        }
        let attached = self.state.lock().hub.map(|hub| hub.node_id);
        let hubs = self.book.lock().ranked().1.into_iter();
        let hubs = hubs.filter(|hub| Some(hub.node_id()) != attached);
        let mut dials = tokio::task::JoinSet::new();
        let mut live = 0;
        for hub in hubs.take(PEER_HUBS) {
            let id = hub.node_id();
            if is_live(node, id) {
                node.dial_carrier(id, true);
                live += 1;
                continue;
            }
            node.dial_carrier(id, false);
            if self.book.lock().is_due(&hub, unix_now()) {
                let node = node.clone();
                dials.spawn(async move {
                    let ok = attach_hub(&node, &hub, PEER_WAIT).await.is_ok();
                    node.dial_carrier(id, ok);
                    (hub, ok)
                });
            }
        }
        let mut results = Vec::new();
        while let Some(done) = dials.join_next().await {
            if let Ok((hub, ok)) = done {
                results.push((hub, ok));
            }
        }
        let online = live > 0 || attached.is_some_and(|hub| is_live(node, hub));
        self.book.lock().round(&results, online, unix_now());
        live += results.iter().filter(|(_, ok)| *ok).count();
        self.state.lock().peer_hubs = live;
    }
}

async fn attach_hub(
    node: &Arc<MeshNode>,
    hub: &HubContact,
    wait: Duration,
) -> Result<AttachPath, AttachError> {
    let started = Instant::now();
    let relay = hub.relay_locator();
    let addr = match &hub.endpoint {
        Some(endpoint) => {
            let wait = if relay.is_some() { wait / 4 } else { wait };
            match tokio::time::timeout(wait, resolve(endpoint, node.local_addr())).await {
                Ok(Ok(addr)) => Some(addr),
                // A name that does not resolve still leaves the relay.
                _ if relay.is_some() => None,
                Ok(Err(e)) => return Err(AttachError(e)),
                Err(_) => {
                    let name = endpoint.as_str();
                    return Err(AttachError(format!("resolve {name}: timed out")));
                }
            }
        }
        None => None,
    };
    let contact = MeshContact {
        addr,
        noise_pubkey: hub.noise_pubkey,
        node_id: hub.node_id(),
        relay,
    };
    attach_contact(node, &contact, wait.saturating_sub(started.elapsed())).await
}

/// Resolve `endpoint` to an address the socket at `local` can send to.
async fn resolve(endpoint: &EnrollmentEndpoint, local: SocketAddr) -> Result<SocketAddr, String> {
    let name = endpoint.as_str();
    let found: Vec<SocketAddr> = tokio::net::lookup_host(name)
        .await
        .map_err(|e| format!("resolve {name}: {e}"))?
        .collect();
    found
        .iter()
        .find(|addr| addr.is_ipv4() == local.is_ipv4())
        .or(found.first())
        .copied()
        .ok_or_else(|| format!("{name} does not resolve"))
}

/// Where a node that only dials out binds: loopback for a loopback peer,
/// else the wildcard of the peer's address family.
pub(super) fn outbound_bind(peer: Option<IpAddr>) -> SocketAddr {
    match peer {
        Some(ip) if ip.is_loopback() => SocketAddr::new(ip, 0),
        Some(ip) if ip.is_ipv6() => SocketAddr::from(([0u16; 8], 0)),
        _ => SocketAddr::from(([0, 0, 0, 0], 0)),
    }
}

/// The address in `endpoint`, when it is not a DNS name.
pub(super) fn literal_ip(endpoint: &EnrollmentEndpoint) -> Option<IpAddr> {
    let addr: Option<SocketAddr> = endpoint.as_str().parse().ok();
    addr.map(|a| a.ip())
}

/// Build and start a mesh as `identity` with `psk`, dialing out only, and
/// attach it to `contact` ([`attach_contact`]).
pub async fn attach_mesh(
    identity: Identity,
    psk: &Psk,
    contact: &MeshContact,
    wait: Duration,
) -> Result<(Mesh, AttachPath), AttachError> {
    let failed = |e: crate::error::SdkError| AttachError(e.to_string());
    let relay = contact.relay.as_ref();
    let peer = contact
        .addr
        .map(|a| a.ip())
        .or_else(|| relay.and_then(|r| literal_ip(&r.endpoint)));
    let mesh = MeshBuilder::new(&outbound_bind(peer).to_string(), psk.expose_bytes())
        .map_err(failed)?
        .identity(identity)
        .build()
        .await
        .map_err(failed)?;
    mesh.start().map_err(failed)?;
    match attach_contact(mesh.node(), contact, wait).await {
        Ok(path) => Ok((mesh, path)),
        Err(e) => {
            let _ = mesh.shutdown().await;
            Err(e)
        }
    }
}
