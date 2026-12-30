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
use super::invite::EnrollmentEndpoint;
use crate::bootstrap_credential::Psk;
use crate::identity::Identity;
use crate::mesh::{Mesh, MeshBuilder};

/// How long a direct attach may take before the relay fallback, when the
/// contact also names a relay. Without a relay the direct path has the whole
/// wait.
const DIRECT_ATTACH_WAIT: Duration = Duration::from_secs(5);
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
            DIRECT_ATTACH_WAIT.min(wait)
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
    let deadline = Instant::now() + wait;
    let others: Vec<_> = hubs
        .iter()
        .filter(|hub| hub.entity != *node.entity_id())
        .collect();
    // Not only the one that answers: a hub also believes those that dial it.
    for hub in &others {
        node.trust_carrier(hub.node_id());
    }
    let mut failures = Vec::new();
    for (i, hub) in others.iter().enumerate() {
        // An equal share of what is left, so that a dead hub cannot use up
        // the time of the ones after it.
        let left = deadline.saturating_duration_since(Instant::now());
        let share = left / u32::try_from(others.len() - i).unwrap_or(u32::MAX);
        let node_id = hub.node_id();
        match attach_hub(node, hub, share).await {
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
}

/// Keeps a node attached to one of its hubs until dropped: when the session
/// goes silent it tries the hubs again, in order.
#[derive(Debug)]
pub struct HubLink {
    state: Arc<parking_lot::Mutex<HubLinkState>>,
    hubs: Arc<[HubContact]>,
    wait: Duration,
    // `None` while paused, and for the only hub of a mesh.
    task: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl HubLink {
    /// Try the hubs once within `wait`, then keep the link in the background.
    /// Returns after the first attempt either way; see [`Self::state`].
    pub(super) async fn start(node: Arc<MeshNode>, hubs: Vec<HubContact>, wait: Duration) -> Self {
        let first = attach_hubs(&node, &hubs, wait).await;
        let alone = first == Ok(None);
        let state = Arc::new(parking_lot::Mutex::new(HubLinkState::default()));
        record(&state, first);
        let link = Self {
            state,
            // A node that is the only hub has nobody to look for.
            hubs: if alone { Vec::new() } else { hubs }.into(),
            wait,
            task: parking_lot::Mutex::new(None),
        };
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
        if task.is_some() || self.hubs.is_empty() {
            return;
        }
        let (hubs, wait, state) = (self.hubs.clone(), self.wait, self.state.clone());
        *task = Some(tokio::spawn(async move {
            keep_attached(&node, &hubs, wait, &state).await;
        }));
    }

    /// The link as it is now.
    pub fn state(&self) -> HubLinkState {
        self.state.lock().clone()
    }
}

impl Drop for HubLink {
    fn drop(&mut self) {
        self.pause();
    }
}

fn record(
    state: &parking_lot::Mutex<HubLinkState>,
    attempt: Result<Option<AttachedHub>, AttachError>,
) {
    let mut state = state.lock();
    match attempt {
        Ok(hub) => {
            state.hub = hub;
            state.error = None;
        }
        Err(e) => state.error = Some(e.to_string()),
    }
}

async fn keep_attached(
    node: &Arc<MeshNode>,
    hubs: &[HubContact],
    wait: Duration,
    state: &parking_lot::Mutex<HubLinkState>,
) {
    let mut pause = RETRY_MIN;
    let mut was_attached = state.lock().hub.is_some();
    loop {
        // A dead peer keeps its table entry for a long while, so silence is
        // what says that the link is down.
        let up = state.lock().hub.is_some_and(|hub| {
            node.peer_session_id(hub.node_id).is_some() && !node.peer_session_is_silent(hub.node_id)
        });
        if up {
            tokio::time::sleep(LINK_CHECK).await;
            continue;
        }
        state.lock().hub = None;
        let attempt = attach_hubs(node, hubs, wait).await;
        let attached = attempt.is_ok();
        record(state, attempt);
        if attached {
            if was_attached {
                state.lock().reattaches += 1;
            }
            was_attached = true;
            pause = RETRY_MIN;
        } else {
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(RETRY_MAX);
        }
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
