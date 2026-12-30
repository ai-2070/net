// SPDX-License-Identifier: MIT OR Apache-2.0
//! A node's durable membership of an **open mesh**, one that anybody may join.
//!
//! [`OpenMeshJoin::install`] keeps the node's identity and the
//! [`MeshDescriptor`] it joined with in a new protected directory. Nothing is
//! asked of anybody: whoever holds the descriptor is a member. The root that
//! signed it is pinned from then on, and [`OpenMeshJoin::refresh`] accepts a
//! newer descriptor from that root only.
//!
//! Joining gives connectivity, and discovery of what others announce. The mesh
//! key is public, so holding it proves nothing about anybody.
//!
//! ```no_run
//! # use std::time::Duration;
//! # async fn f(join: net_sdk::enrollment::open_mesh::OpenMeshJoin) -> Result<(), Box<dyn std::error::Error>> {
//! let mesh = join.mesh_builder("0.0.0.0:0".parse()?)?.build().await?;
//! mesh.start()?;
//! let _link = join.keep_attached(&mesh, Duration::from_secs(20)).await?;
//! # Ok(()) }
//! ```

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use net::adapter::net::behavior::enrollment_storage::{EnrollmentStorage, StorageError};

use super::attach::{attach_chosen, literal_ip, outbound_bind, AttachError, AttachedHub, HubLink};
use super::descriptor::{DescriptorError, HubContact, MeshDescriptor};
use super::hub_book::HubBook;
use super::invite::EnrollmentEndpoint;
use super::{fingerprint, Reader};
use crate::error::SdkError;
use crate::identity::{EntityId, Identity};
use crate::mesh::{Mesh, MeshBuilder, SessionMembership};

const MAGIC: [u8; 4] = *b"NMOJ";
const VERSION: u16 = 1;
const CHECKSUM_CONTEXT: &str = "net-mesh open mesh join snapshot v1";
const MAX_SNAPSHOT_BYTES: usize = 32 * 1024;
/// Remembered hubs that a single attempt tries after the listed ones.
const REMEMBERED: usize = 4;
/// Longest source address kept.
const MAX_SOURCE_BYTES: usize = 2 * 1024;

/// Open mesh join failures. None carries secret bytes.
#[derive(Debug, thiserror::Error)]
pub enum OpenMeshError {
    /// Protected storage failed; `Uncertain` requires close and reopen.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Persisted state failed integrity or validation.
    #[error("open mesh join state is corrupt")]
    Corrupt,
    /// The descriptor was refused; what is stored is unchanged.
    #[error(transparent)]
    Descriptor(#[from] DescriptorError),
    /// The source address is too long to keep.
    #[error("the descriptor source is longer than {MAX_SOURCE_BYTES} bytes")]
    Source,
    /// This node left the mesh.
    #[error("this node left the mesh at unix {at}; rejoin explicitly")]
    Left {
        /// When the departure was recorded (Unix seconds).
        at: u64,
    },
}

/// Exclusive owner of one node's membership of one open mesh.
pub struct OpenMeshJoin {
    dir: PathBuf,
    storage: EnrollmentStorage,
    state: State,
}

#[derive(Clone)]
struct State {
    identity: Identity,
    descriptor: MeshDescriptor,
    source: Option<String>,
    left_at: Option<u64>,
}

impl core::fmt::Debug for OpenMeshJoin {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("OpenMeshJoin")
            .field("node", &fingerprint(self.state.identity.entity_id()))
            .field("descriptor", &self.state.descriptor)
            .field("source", &self.state.source)
            .field("left_at", &self.state.left_at)
            .finish()
    }
}

impl OpenMeshJoin {
    /// Join the mesh of `descriptor` as `identity`, persisting both in a new
    /// protected directory. `root` is the root key the joiner trusts: a
    /// descriptor signed by another, or expired at `now`, is refused and
    /// nothing is written. `source` is where a newer descriptor can be had.
    pub fn install(
        dir: &Path,
        identity: Identity,
        descriptor: MeshDescriptor,
        root: &EntityId,
        source: Option<String>,
        now: u64,
    ) -> Result<Self, OpenMeshError> {
        descriptor.check(root, now)?;
        if source.as_ref().is_some_and(|s| s.len() > MAX_SOURCE_BYTES) {
            return Err(OpenMeshError::Source);
        }
        let state = State {
            identity,
            descriptor,
            source,
            left_at: None,
        };
        let storage = EnrollmentStorage::create(dir, &encode(&state))?;
        let dir = dir.to_path_buf();
        Ok(Self {
            dir,
            storage,
            state,
        })
    }

    /// Open the join in `dir`, taking its exclusive lock. Missing or corrupt
    /// state refuses. An expired descriptor does not: the node keeps running
    /// on the hubs it knows until it gets a newer one.
    pub fn open(dir: &Path) -> Result<Self, OpenMeshError> {
        let storage = EnrollmentStorage::open(dir)?;
        let state = decode(&storage.read()?)?;
        let dir = dir.to_path_buf();
        Ok(Self {
            dir,
            storage,
            state,
        })
    }

    /// Replace the descriptor with a newer one from the same root. Returns
    /// whether it changed. An older one is refused, so nobody who serves
    /// descriptors can take a node back to hubs the root has dropped.
    pub fn refresh(&mut self, newer: MeshDescriptor, now: u64) -> Result<bool, OpenMeshError> {
        if let Some(at) = self.state.left_at {
            return Err(OpenMeshError::Left { at });
        }
        let held = &self.state.descriptor;
        newer.check(held.root(), now)?;
        newer.check_succeeds(held)?;
        if newer == *held {
            return Ok(false);
        }
        self.commit(State {
            descriptor: newer,
            ..self.state.clone()
        })?;
        Ok(true)
    }

    /// Remember that descriptors are had from `source` now.
    pub fn set_source(&mut self, source: &str) -> Result<(), OpenMeshError> {
        if source.len() > MAX_SOURCE_BYTES {
            return Err(OpenMeshError::Source);
        }
        if self.source() == Some(source) {
            return Ok(());
        }
        self.commit(State {
            source: Some(source.to_string()),
            ..self.state.clone()
        })
    }

    /// Leave the mesh: durably recorded, so that no later start attaches
    /// again. The identity and the pinned root are kept. Returns `false` when
    /// it had already left. Nothing is sent, and it revokes nothing.
    pub fn leave(&mut self, now: u64) -> Result<bool, OpenMeshError> {
        if self.state.left_at.is_some() {
            return Ok(false);
        }
        self.commit(State {
            left_at: Some(now),
            ..self.state.clone()
        })?;
        Ok(true)
    }

    /// Undo [`Self::leave`]. No-op for a join that has not left.
    pub fn rejoin(&mut self) -> Result<(), OpenMeshError> {
        if self.state.left_at.is_none() {
            return Ok(());
        }
        self.commit(State {
            left_at: None,
            ..self.state.clone()
        })
    }

    fn commit(&mut self, next: State) -> Result<(), OpenMeshError> {
        self.storage.replace(&encode(&next))?;
        self.state = next;
        Ok(())
    }

    /// A builder for this node on this mesh, bound to `bind`: its identity and
    /// the mesh key, with its Noise key announced so that others reach it
    /// through a hub. A node of an organization accepts its own members and
    /// the hubs' organization; [`MeshBuilder::session_membership`] replaces
    /// that.
    pub fn mesh_builder(&self, bind: SocketAddr) -> crate::error::Result<MeshBuilder> {
        if let Some(at) = self.state.left_at {
            return Err(SdkError::Config(OpenMeshError::Left { at }.to_string()));
        }
        let descriptor = &self.state.descriptor;
        let partners = descriptor.hub_org().into_iter().collect();
        let builder = MeshBuilder::new(&bind.to_string(), descriptor.psk().expose_bytes())?
            .identity(self.state.identity.clone())
            .session_membership(SessionMembership::Members { partners });
        Ok(self.rules(builder))
    }

    /// The rules of an open mesh, on a builder made some other way than by
    /// [`Self::mesh_builder`]. Without them a node takes the public key for
    /// proof that its peers can be trusted.
    pub fn rules(&self, builder: MeshBuilder) -> MeshBuilder {
        let builder = builder.announce_noise_key(true).public_psk(true);
        // Any other member carries only between members of its organization.
        let own = self.state.identity.entity_id();
        let mut listed = self.state.descriptor.hubs().iter();
        match listed.find(|hub| hub.entity == *own) {
            Some(HubContact { endpoint, .. }) => match endpoint {
                Some(addr) => self.hub_rules(builder, addr),
                None => builder.carry(true),
            },
            None => builder,
        }
    }

    /// [`Self::rules`] and what makes this node a hub, reached by others at
    /// `addr`: it carries for everybody and announces itself. Anybody may run
    /// one, and nobody has to approve it. Others believe it only about nodes that
    /// chose it. A node that finds no other hub is one by itself.
    pub fn hub_rules(&self, builder: MeshBuilder, addr: &EnrollmentEndpoint) -> MeshBuilder {
        let builder = builder.announce_noise_key(true).public_psk(true);
        builder.carry(true).hub_addr(addr.as_str())
    }

    /// Use `hub` before those of the descriptor from now on, for as long as it
    /// answers: a way onto the mesh when none of them does.
    pub fn use_hub(&self, hub: &HubContact) -> Result<(), OpenMeshError> {
        let named = HubBook::open(&self.dir).name(hub, super::attach::unix_now());
        named.map_err(|e| OpenMeshError::Storage(e.into()))
    }

    /// Announce a started `mesh` and attach it to the first hub that answers
    /// within `wait`. `None` when this node is the only hub. A node that never
    /// announced itself cannot be answered from beyond its own hub.
    pub async fn attach(
        &self,
        mesh: &Mesh,
        wait: Duration,
    ) -> Result<Option<AttachedHub>, AttachError> {
        announce(mesh).await?;
        let (mut chosen, mut others) = HubBook::open(&self.dir).ranked();
        chosen.extend(self.state.descriptor.hubs().iter().cloned());
        others.truncate(REMEMBERED);
        let attached = attach_chosen(mesh.node(), chosen, others, wait, |_, _| {}).await?;
        let named = mesh.node().announce_hub().await;
        named.map_err(|e| AttachError(format!("announce: {e}")))?;
        Ok(attached)
    }

    /// [`Self::attach`], and attach again whenever the hub is lost, for a node
    /// that keeps running. The first attempt gets `wait`, and so does each
    /// later one. A failed first attempt is not an error here: the link goes on
    /// trying, and [`HubLink::state`] says why. It also remembers other hubs that
    /// announce themselves, for when none of the descriptor's answers.
    pub async fn keep_attached(&self, mesh: &Mesh, wait: Duration) -> Result<HubLink, AttachError> {
        announce(mesh).await?;
        let hubs = self.state.descriptor.hubs().to_vec();
        let book = HubBook::open(&self.dir);
        Ok(HubLink::start(mesh.node().clone(), hubs, book, wait).await)
    }

    /// Where a node that only dials out can bind to reach the hubs.
    pub fn outbound_bind(&self) -> SocketAddr {
        let hubs = self.state.descriptor.hubs().iter();
        let mut addrs = hubs.flat_map(|h| [h.endpoint.as_ref(), h.relay.as_ref()]);
        outbound_bind(addrs.find_map(|e| e.and_then(literal_ip)))
    }

    /// Whether the descriptor names this node as one of its hubs, which carry
    /// for everybody else.
    pub fn is_hub(&self) -> bool {
        let own = self.state.identity.entity_id();
        let mut hubs = self.state.descriptor.hubs().iter();
        hubs.any(|hub| hub.entity == *own)
    }

    /// The node identity on this mesh.
    pub fn identity(&self) -> &Identity {
        &self.state.identity
    }

    /// The descriptor in force.
    pub fn descriptor(&self) -> &MeshDescriptor {
        &self.state.descriptor
    }

    /// Where a newer descriptor can be had, as given at install.
    pub fn source(&self) -> Option<&str> {
        self.state.source.as_deref()
    }

    /// When this node left the mesh, if it has.
    pub fn left_at(&self) -> Option<u64> {
        self.state.left_at
    }
}

async fn announce(mesh: &Mesh) -> Result<(), AttachError> {
    let announced = mesh.node().reannounce_current_capabilities().await;
    announced.map_err(|e| AttachError(format!("announce: {e}")))
}

// MAGIC | u16 VERSION | seed[32] | u32 descriptor | u32 source (empty: none) |
// u8 left [u64 left_at] | blake3 checksum[32] over everything before it.
fn encode(state: &State) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&state.identity.to_bytes());
    super::push_lp(&mut out, state.descriptor.as_bytes());
    super::push_lp(&mut out, state.source.as_deref().unwrap_or("").as_bytes());
    match state.left_at {
        Some(at) => {
            out.push(1);
            out.extend_from_slice(&at.to_le_bytes());
        }
        None => out.push(0),
    }
    let sum = blake3::derive_key(CHECKSUM_CONTEXT, &out);
    out.extend_from_slice(&sum);
    out
}

fn decode(bytes: &[u8]) -> Result<State, OpenMeshError> {
    let corrupt = || OpenMeshError::Corrupt;
    if bytes.len() > MAX_SNAPSHOT_BYTES {
        return Err(corrupt());
    }
    let body_len = bytes.len().checked_sub(32).ok_or_else(corrupt)?;
    let (body, sum) = bytes.split_at(body_len);
    if blake3::derive_key(CHECKSUM_CONTEXT, body) != sum {
        return Err(corrupt());
    }
    let mut r = Reader::new(body);
    if r.take_arr::<4>() != Some(MAGIC) || r.take_u16() != Some(VERSION) {
        return Err(corrupt());
    }
    let identity = Identity::from_seed(r.take_arr::<32>().ok_or_else(corrupt)?);
    let descriptor =
        MeshDescriptor::from_bytes(r.take_lp().ok_or_else(corrupt)?).map_err(|_| corrupt())?;
    let source = r.take_lp_string().ok_or_else(corrupt)?;
    let left_at = match r.take_arr::<1>().ok_or_else(corrupt)?[0] {
        0 => None,
        1 => Some(r.take_u64().ok_or_else(corrupt)?),
        _ => return Err(corrupt()),
    };
    if !r.done() {
        return Err(corrupt());
    }
    Ok(State {
        identity,
        descriptor,
        source: (!source.is_empty()).then_some(source),
        left_at,
    })
}
