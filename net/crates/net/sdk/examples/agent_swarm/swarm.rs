// SPDX-License-Identifier: MIT OR Apache-2.0
//! A swarm of AI agents in one organization, cut off one by one or all at once.
//!
//! Every agent is a node with an identity of its own, and the organization
//! signs what it may do. It talks over one protected stream to the hub of its
//! cell, and hubs pass messages between cells.
//!
//! A cell is a mesh of its own. Nodes of one mesh hear of each other, which
//! costs the square of their number, so a large swarm is many cells of up to
//! about a thousand agents. Only the hubs share the backbone.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

use net_sdk::error::SdkError;
use net_sdk::identity::{EntityId, Identity};
use net_sdk::mesh::{Mesh, MeshBuilder, ProtectedCallLimits};
use net_sdk::mesh_rpc::{RequestStreamTyped, ResponseSinkTyped, ServeHandle};
use net_sdk::org::floors::{request_org_floor, serve_org_floor, OrgFloorOutcome, OrgFloorRequest};
use net_sdk::org::grant_revocation::{
    request_org_grant_revocation, OrgGrantRevocationOutcome, OrgGrantRevocationRequest,
};
use net_sdk::org::types::{
    CapabilityAuthorityId, CoarseAdmissionReason, DispatcherScope, NodeAuthority,
    OrgDispatcherGrant, OrgGrantRevocationBundle, OrgKeypair, OrgMembershipCert,
    OrgRevocationBundle, OwnerAudienceCredential, RevokedGrant, MAX_ORG_GRANT_TTL_SECS,
};
use net_sdk::org::{OrgAccess, OrgCaller, OrgClient, OrgCredentials, OrgSdkError};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// The stream an agent holds to its hub while it is in the swarm.
const TALK: &str = "swarm.talk";
/// A tool that only agents with a permission for it may use.
const DEPLOY: &str = "swarm.deploy";

/// Messages that wait for one agent, and the bytes of text in them. Past
/// either, the hub drops new ones.
const SEAT_QUEUE: (usize, usize) = (1_024, 4 << 20);
/// The same for another hub.
const LINK_QUEUE: (usize, usize) = (16_384, 64 << 20);
/// Messages that wait for one agent's harness.
const HARNESS_QUEUE: usize = 64;
/// The longest text one agent takes from another, in bytes.
pub const MAX_TEXT: usize = 256 * 1024;
/// The longest name of a room, in bytes.
const MAX_ROOM: usize = 64;
/// Members or permissions named in one revocation. A hub answers for at most
/// 1,024.
const MAX_REVOKED_AT_ONCE: usize = 1_000;
/// Every node beacons this often, and its whole cell hears it.
const HEARTBEAT_MS: u64 = 15_000;
const ANSWER_WITHIN: Duration = Duration::from_secs(10);
const JOIN_WITHIN: Duration = Duration::from_secs(30);
/// Nodes that start, or connections that are made, at the same time.
pub const AT_ONCE: usize = 32;
const RETRY: Duration = Duration::from_millis(100);
/// The generation of every first certificate. Revoking raises the floor above
/// it, so an agent returns only with a new certificate.
const GENERATION: u32 = 1;

/// The service on which hub `cell` takes messages from other hubs.
fn relay(cell: u16) -> String {
    format!("swarm.relay.{cell}")
}

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/// Where an agent is reached. The hub fills in a sender's from the identity it
/// verified, so an agent cannot speak as another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Address {
    pub cell: u16,
    pub agent: u64,
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{:016x}", self.cell, self.agent)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum To {
    Agent(Address),
    /// Everyone who entered this room, in any cell.
    Room(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Say {
    pub to: To,
    /// Up to [`MAX_TEXT`]; the hub drops a longer one.
    pub text: String,
    /// Answers that may follow this one. Two agents would otherwise talk to
    /// each other forever.
    pub left: u32,
}

impl Say {
    fn fits(&self) -> bool {
        let room = match &self.to {
            To::Agent(_) => 0,
            To::Room(room) => room.len(),
        };
        self.text.len() <= MAX_TEXT && room <= MAX_ROOM
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Heard {
    pub from: Address,
    pub said: Say,
}

/// From an agent to its hub.
#[derive(Serialize, Deserialize)]
enum Up {
    /// Always first.
    Enter {
        room: String,
    },
    Say(Say),
}

/// From a hub to its agent.
#[derive(Serialize, Deserialize)]
enum Down {
    Seated,
    Heard(Heard),
}

// ---------------------------------------------------------------------------
// The organization
// ---------------------------------------------------------------------------

/// What a member carries: its identity, what the organization signed for it,
/// and the key of the mesh it joins. Whoever holds it is that member.
pub struct Pass {
    identity: Identity,
    membership: OrgMembershipCert,
    psk: [u8; 32],
}

/// Holds the organization's key, admits members and revokes them. In
/// production the key stays offline and this is `net-mesh org` and
/// `net-mesh node adopt`.
pub struct Operator {
    keypair: OrgKeypair,
    audience: Arc<OwnerAudienceCredential>,
    backbone: [u8; 32],
    dir: tempfile::TempDir,
    /// Its own node on the backbone, to reach the hubs.
    mesh: Mesh,
    hubs: Vec<EntityId>,
}

/// The hubs that confirmed a revocation, and those that did not and may still
/// admit whom it names.
#[derive(Debug, Default)]
pub struct Receipt {
    pub applied: usize,
    pub pending: Vec<String>,
}

impl Operator {
    async fn new() -> Result<Self, Error> {
        let keypair = OrgKeypair::generate();
        let backbone = rand::random();
        // Hubs accept members only, so the operator's node is one as well.
        let identity = Identity::generate();
        let entity = identity.entity_id().clone();
        let membership =
            OrgMembershipCert::try_issue(&keypair, entity, GENERATION, MAX_ORG_GRANT_TTL_SECS)?;
        let mesh = MeshBuilder::new("127.0.0.1:0", &backbone)?
            .identity(identity)
            .build()
            .await?;
        mesh.present_membership(membership)?;
        mesh.start()?;
        Ok(Self {
            audience: Arc::new(OwnerAudienceCredential::generate(keypair.org_id())),
            keypair,
            backbone,
            dir: tempfile::tempdir()?,
            mesh,
            hubs: Vec::new(),
        })
    }

    fn admit(&self, psk: [u8; 32]) -> Result<Pass, Error> {
        let identity = Identity::generate();
        let entity = identity.entity_id().clone();
        let membership = OrgMembershipCert::try_issue(
            &self.keypair,
            entity,
            GENERATION,
            MAX_ORG_GRANT_TTL_SECS,
        )?;
        Ok(Pass {
            identity,
            membership,
            psk,
        })
    }

    /// Permission for one member to act for the organization.
    fn permit(&self, pass: &Pass, scope: DispatcherScope) -> Result<OrgDispatcherGrant, Error> {
        let entity = pass.identity.entity_id().clone();
        let ttl = MAX_ORG_GRANT_TTL_SECS;
        Ok(OrgDispatcherGrant::try_issue(
            &self.keypair,
            entity,
            scope,
            ttl,
        )?)
    }

    /// `net-mesh node adopt`, for the member of `pass`. It waits for the disk,
    /// so other members join meanwhile.
    async fn adopt(&self, pass: &Pass) -> Result<Arc<NodeAuthority>, Error> {
        let entity = pass.identity.entity_id().clone();
        let dir = self.dir.path().join(format!("{:016x}", entity.node_id()));
        let (cert, audience) = (pass.membership.clone(), self.audience.clone());
        let adopted = tokio::task::spawn_blocking(move || {
            NodeAuthority::adopt_with_audience(&dir, cert, &entity, 0, None, &audience)
        });
        Ok(Arc::new(adopted.await??))
    }

    /// Expel members. Every hub ends their streams and their connections, and
    /// accepts no new ones, whatever permissions they hold and even though
    /// they still have the key of their cell's network.
    pub async fn expel(&self, members: &[EntityId]) -> Result<Receipt, Error> {
        let mut receipt = Receipt::default();
        for members in members.chunks(MAX_REVOKED_AT_ONCE) {
            let floors = members.iter().map(|m| (m.clone(), GENERATION + 1));
            let bundle = OrgRevocationBundle::try_issue(&self.keypair, &floors.collect())?;
            let asked = self.hubs.iter().map(|hub| async {
                let request = OrgFloorRequest::new(&bundle, hub.clone())?;
                let node = self.mesh.node();
                let answer =
                    request_org_floor(node, hub.node_id(), &request, ANSWER_WITHIN).await?;
                answer.verify_for(&request)?;
                match answer.outcome {
                    OrgFloorOutcome::Applied => Ok(()),
                    other => Err(format!("{:016x}: {other:?}", hub.node_id())),
                }
            });
            receipt.add(futures::future::join_all(asked).await);
        }
        Ok(receipt)
    }

    /// Withdraw single permissions. Their holders stay in the swarm with
    /// whatever else they were permitted.
    pub async fn withdraw(&self, permissions: &[&OrgDispatcherGrant]) -> Result<Receipt, Error> {
        let mut receipt = Receipt::default();
        for permissions in permissions.chunks(MAX_REVOKED_AT_ONCE) {
            let revoked = permissions.iter().map(|p| RevokedGrant::dispatcher(p));
            let bundle = OrgGrantRevocationBundle::try_issue(&self.keypair, revoked)?;
            let asked = self.hubs.iter().map(|hub| async {
                let request = OrgGrantRevocationRequest::new(&bundle, hub.clone())?;
                let node = self.mesh.node();
                let answer =
                    request_org_grant_revocation(node, hub.node_id(), &request, ANSWER_WITHIN)
                        .await?;
                answer.verify_for(&request)?;
                match answer.outcome {
                    OrgGrantRevocationOutcome::Applied => Ok(()),
                    other => Err(format!("{:016x}: {other:?}", hub.node_id())),
                }
            });
            receipt.add(futures::future::join_all(asked).await);
        }
        Ok(receipt)
    }
}

impl Receipt {
    fn add(&mut self, answers: Vec<Result<(), String>>) {
        for answer in answers {
            match answer {
                Ok(()) => self.applied += 1,
                Err(error) => self.pending.push(error),
            }
        }
    }
}

/// A started node for `pass`, which acts with `authority`.
async fn enter(
    pass: &Pass,
    psk: &[u8; 32],
    authority: Arc<NodeAuthority>,
    limits: Option<ProtectedCallLimits>,
) -> Result<Mesh, Error> {
    let mut builder = MeshBuilder::new("127.0.0.1:0", psk)?
        .identity(pass.identity.clone())
        .heartbeat_ms(HEARTBEAT_MS)
        .session_timeout_ms(4 * HEARTBEAT_MS);
    if let Some(limits) = limits {
        builder = builder.protected_call_limits(limits);
    }
    let mesh = builder.build().await?;
    mesh.node().install_node_authority(authority)?;
    mesh.node().set_owner_cert_emission(true)?;
    mesh.start()?;
    Ok(mesh)
}

// ---------------------------------------------------------------------------
// Hubs
// ---------------------------------------------------------------------------

/// Messages that wait to be sent, bounded in number and in bytes.
#[derive(Clone)]
struct Queue {
    messages: mpsc::Sender<(Heard, OwnedSemaphorePermit)>,
    bytes: Arc<Semaphore>,
}

type Waiting = mpsc::Receiver<(Heard, OwnedSemaphorePermit)>;

impl Queue {
    fn new((messages, bytes): (usize, usize)) -> (Self, Waiting) {
        let (messages, waiting) = mpsc::channel(messages);
        let bytes = Arc::new(Semaphore::new(bytes));
        (Self { messages, bytes }, waiting)
    }

    /// Whether there was room.
    fn offer(&self, heard: Heard) -> bool {
        let bytes = heard.said.text.len() as u32;
        let Ok(room) = self.bytes.clone().try_acquire_many_owned(bytes) else {
            return false;
        };
        self.messages.try_send((heard, room)).is_ok()
    }
}

struct Seat {
    ticket: u64,
    room: String,
    queue: Queue,
}

/// What became of the messages that reached a hub.
#[derive(Default)]
pub struct Counts {
    pub delivered: AtomicU64,
    /// Passed on to another hub.
    pub relayed: AtomicU64,
    /// For an agent that is not in the swarm.
    pub absent: AtomicU64,
    /// For an agent or a hub that is too far behind, or too long.
    pub dropped: AtomicU64,
}

struct HubState {
    cell: u16,
    seats: Mutex<HashMap<u64, Seat>>,
    tickets: AtomicU64,
    links: Mutex<HashMap<u16, Queue>>,
    counts: Counts,
    deploys: Mutex<Vec<(Address, String)>>,
}

impl HubState {
    /// Take a message from an agent of this cell.
    fn route(&self, heard: Heard) {
        match &heard.said.to {
            To::Agent(to) if to.cell != self.cell => {
                let link = self.links.lock().get(&to.cell).cloned();
                self.pass_on(link, heard);
            }
            To::Agent(_) => self.deliver(heard),
            To::Room(_) => {
                let links: Vec<_> = self.links.lock().values().cloned().collect();
                for link in links {
                    self.pass_on(Some(link), heard.clone());
                }
                self.deliver(heard);
            }
        }
    }

    fn pass_on(&self, link: Option<Queue>, heard: Heard) {
        let count = match link.map(|link| link.offer(heard)) {
            None => &self.counts.absent,
            Some(true) => &self.counts.relayed,
            Some(false) => &self.counts.dropped,
        };
        count.fetch_add(1, Relaxed);
    }

    /// Hand a message to the agents of this cell that it is for.
    fn deliver(&self, heard: Heard) {
        let seats = self.seats.lock();
        let hand = |seat: &Seat, heard: Heard| {
            let count = match seat.queue.offer(heard) {
                true => &self.counts.delivered,
                false => &self.counts.dropped,
            };
            count.fetch_add(1, Relaxed);
        };
        match &heard.said.to {
            To::Agent(to) => match seats.get(&to.agent) {
                Some(seat) => hand(seat, heard),
                None => {
                    self.counts.absent.fetch_add(1, Relaxed);
                }
            },
            To::Room(room) => {
                for (agent, seat) in seats.iter() {
                    if seat.room == *room && *agent != heard.from.agent {
                        hand(seat, heard.clone());
                    }
                }
            }
        }
    }
}

/// Gives the seat up when the stream ends, which a revocation does at once.
struct Seated {
    hub: Arc<HubState>,
    agent: u64,
    ticket: u64,
}

impl Drop for Seated {
    fn drop(&mut self) {
        let mut seats = self.hub.seats.lock();
        // An agent that came back already has a new one.
        if seats
            .get(&self.agent)
            .is_some_and(|s| s.ticket == self.ticket)
        {
            seats.remove(&self.agent);
        }
    }
}

/// One agent's stream, for as long as it is in the swarm.
async fn host(
    hub: Arc<HubState>,
    caller: OrgCaller,
    mut up: RequestStreamTyped<Up>,
    down: ResponseSinkTyped<Down>,
) -> Result<(), String> {
    let Some(Ok(Up::Enter { room })) = up.next().await else {
        return Err("an agent enters a room first".into());
    };
    if room.len() > MAX_ROOM {
        return Err("the name of the room is too long".into());
    }
    let from = Address {
        cell: hub.cell,
        agent: caller.entity.node_id(),
    };
    let ticket = hub.tickets.fetch_add(1, Relaxed);
    let (queue, mut waiting) = Queue::new(SEAT_QUEUE);
    let seat = Seat {
        ticket,
        room,
        queue,
    };
    hub.seats.lock().insert(from.agent, seat);
    let _seated = Seated {
        hub: hub.clone(),
        agent: from.agent,
        ticket,
    };
    // Both at once: an agent that is slow to listen can still speak.
    let speaking = async {
        while let Some(item) = up.next().await {
            match item.map_err(|e| e.to_string())? {
                Up::Say(said) if said.fits() => hub.route(Heard { from, said }),
                Up::Say(_) => {
                    hub.counts.dropped.fetch_add(1, Relaxed);
                }
                Up::Enter { .. } => return Err("already in a room".into()),
            }
        }
        Ok(())
    };
    let listening = async {
        down.send_wait(&Down::Seated).await?;
        while let Some((heard, _room)) = waiting.recv().await {
            down.send_wait(&Down::Heard(heard)).await?;
        }
        Ok(())
    };
    tokio::select! {
        ended = speaking => ended,
        ended = listening => ended,
    }
}

/// One node on two meshes: its cell's and the backbone. Both act with the same
/// authority, so a revocation that arrives on the backbone ends streams in the
/// cell.
pub struct Hub {
    state: Arc<HubState>,
    cell: Mesh,
    backbone: Mesh,
    client: OrgClient,
    psk: [u8; 32],
    tasks: Vec<tokio::task::JoinHandle<()>>,
    _serves: Vec<ServeHandle>,
}

impl Hub {
    async fn open(operator: &Operator, cell: u16) -> Result<(Self, EntityId), Error> {
        let pass = operator.admit(rand::random())?;
        let authority = operator.adopt(&pass).await?;
        // Each agent holds one call open. The default of 4,096 is for all of
        // the node, so it is the bound on a cell.
        let limits = ProtectedCallLimits::q1_defaults();
        let inside = enter(&pass, &pass.psk, authority.clone(), Some(limits)).await?;
        let backbone = enter(&pass, &operator.backbone, authority, None).await?;
        let state = Arc::new(HubState {
            cell,
            seats: Mutex::default(),
            tickets: AtomicU64::new(0),
            links: Mutex::default(),
            counts: Counts::default(),
            deploys: Mutex::default(),
        });

        let hub = state.clone();
        let talk = inside.serve_org_duplex(TALK, OrgAccess::SameOrg, move |caller, up, down| {
            host(hub.clone(), caller, up, down)
        })?;
        let hub = state.clone();
        let deploy = inside.serve_org(
            DEPLOY,
            OrgAccess::SameOrg,
            move |caller: OrgCaller, what: String| {
                let by = Address {
                    cell: hub.cell,
                    agent: caller.entity.node_id(),
                };
                let answer = format!("deployed {what}");
                hub.deploys.lock().push((by, what));
                async move { Ok::<_, String>(answer) }
            },
        )?;
        // Agents have neither the backbone's key nor a permission for this.
        let hub = state.clone();
        let relay = backbone.serve_org_client_stream(
            &relay(cell),
            OrgAccess::SameOrg,
            move |_: OrgCaller, mut items: RequestStreamTyped<Heard>| {
                let hub = hub.clone();
                async move {
                    while let Some(heard) = items.next().await {
                        hub.deliver(heard.map_err(|e| e.to_string())?);
                    }
                    Ok::<_, String>(())
                }
            },
        )?;
        let floors = serve_org_floor(backbone.node())?;
        for mesh in [&inside, &backbone] {
            mesh.announce_capabilities(Default::default()).await?;
        }
        let permission = operator.permit(&pass, DispatcherScope::Any)?;
        let client = backbone.org(OrgCredentials::new(
            pass.membership.clone(),
            permission,
            Vec::new(),
            Vec::new(),
        )?)?;
        let hub = Self {
            state,
            cell: inside,
            backbone,
            client,
            psk: pass.psk,
            tasks: Vec::new(),
            _serves: vec![talk, deploy, relay, floors],
        };
        Ok((hub, pass.identity.entity_id().clone()))
    }

    /// Carry messages to the hub of `cell`.
    fn link(&mut self, cell: u16) {
        let (queue, mut waiting) = Queue::new(LINK_QUEUE);
        self.state.links.lock().insert(cell, queue);
        let client = self.client.clone();
        self.tasks.push(tokio::spawn(async move {
            let mut unsent = None;
            loop {
                // A stream lives for five minutes at most, so open the next.
                let mut stream = match client.call_client_stream::<_, ()>(&relay(cell)).await {
                    Ok(stream) => stream,
                    Err(_) => {
                        tokio::time::sleep(RETRY).await;
                        continue;
                    }
                };
                loop {
                    let heard = match unsent.take() {
                        Some(heard) => heard,
                        None => match waiting.recv().await {
                            Some(heard) => heard,
                            None => return,
                        },
                    };
                    if stream.send(&heard.0).await.is_err() {
                        unsent = Some(heard);
                        tokio::time::sleep(RETRY).await;
                        break;
                    }
                }
            }
        }));
    }

    pub fn counts(&self) -> &Counts {
        &self.state.counts
    }

    /// Agents in this cell that are in the swarm now.
    pub fn seated(&self) -> usize {
        self.state.seats.lock().len()
    }

    pub fn hosts(&self, agent: Address) -> bool {
        self.state.seats.lock().contains_key(&agent.agent)
    }

    /// Who used the tool, and for what.
    pub fn deploys(&self) -> Vec<(Address, String)> {
        self.state.deploys.lock().clone()
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

// ---------------------------------------------------------------------------
// Agents
// ---------------------------------------------------------------------------

/// What thinks for an agent.
pub trait Harness: Send + 'static {
    /// The answer to what was heard, for whoever said it, if any.
    fn answer<'a>(&'a mut self, heard: &'a Heard) -> BoxFuture<'a, Option<String>>;
}

/// Why an agent is no longer in the swarm.
#[derive(Debug, PartialEq, Eq)]
pub enum Left {
    /// Its hub refuses its calls, or to connect at all.
    Revoked,
    /// Its own credentials do not hold up, for example because they expired.
    Credentials(String),
}

/// Where a node can be reached.
#[derive(Clone)]
struct Door {
    id: u64,
    address: String,
    key: [u8; 32],
}

impl Door {
    fn of(mesh: &Mesh) -> Self {
        Self {
            id: mesh.node_id(),
            address: mesh.local_addr().to_string(),
            key: *mesh.public_key(),
        }
    }

    /// Connect `from` to this node, unless it is.
    async fn reach(&self, from: &Mesh) -> Result<(), SdkError> {
        if from.node().peer_session_id(self.id).is_none() {
            from.connect_via(&self.address, &self.key, self.id).await?;
        }
        // To this node only. Announcing capabilities would also do it, but
        // the whole cell would have to check the signature.
        Ok(from.node().prove_identity_to(self.id).await?)
    }
}

pub struct Agent {
    pub address: Address,
    pub entity: EntityId,
    /// Kept by the operator, to withdraw them one at a time.
    pub talk: OrgDispatcherGrant,
    pub deploy: OrgDispatcherGrant,
    mesh: Mesh,
    hub: Door,
    talks: OrgClient,
    deploys: OrgClient,
    seated: AtomicBool,
    pub heard: AtomicU64,
}

impl Agent {
    /// Take part until the organization ends it. `outbox` is what the agent
    /// says unprompted.
    pub async fn run(
        &self,
        room: &str,
        mut harness: impl Harness,
        mut outbox: mpsc::Receiver<Say>,
    ) -> Left {
        let (hears, mut heard) = mpsc::channel::<Heard>(HARNESS_QUEUE);
        let (answers, mut answered) = mpsc::channel::<Say>(HARNESS_QUEUE);
        // Apart from the stream, so that a revocation interrupts a thought.
        // Dropping the set ends the task.
        let mut thinking = tokio::task::JoinSet::new();
        thinking.spawn(async move {
            while let Some(heard) = heard.recv().await {
                let Some(left) = heard.said.left.checked_sub(1) else {
                    continue;
                };
                if let Some(text) = harness.answer(&heard).await {
                    let to = To::Agent(heard.from);
                    if answers.send(Say { to, text, left }).await.is_err() {
                        return;
                    }
                }
            }
        });
        let mut refusals = 0;
        loop {
            // Does nothing while the hub still knows this connection.
            if let Err(SdkError::SessionRefused(_)) = self.connect().await {
                return Left::Revoked;
            }
            let ended = self
                .sit(room, &hears, &mut answered, &mut outbox, &mut refusals)
                .await;
            self.seated.store(false, Relaxed);
            match ended {
                Err(OrgSdkError::AdmissionDenied(CoarseAdmissionReason::Denied)) => {
                    // The hub does not say why. After a dropped connection it
                    // may only have to be shown again who this is, so ask once
                    // more.
                    refusals += 1;
                    if refusals > 1 {
                        return Left::Revoked;
                    }
                }
                Err(OrgSdkError::Credentials(error)) => {
                    return Left::Credentials(error.to_string())
                }
                // The stream's time was up, or the hub is out of reach.
                Ok(()) | Err(_) => tokio::time::sleep(RETRY).await,
            }
        }
    }

    /// Connect to the hub, unless it is connected.
    pub async fn connect(&self) -> Result<(), SdkError> {
        self.hub.reach(&self.mesh).await
    }

    /// One stream, from its opening to its end.
    async fn sit(
        &self,
        room: &str,
        hears: &mpsc::Sender<Heard>,
        answered: &mut mpsc::Receiver<Say>,
        outbox: &mut mpsc::Receiver<Say>,
        refusals: &mut u32,
    ) -> Result<(), OrgSdkError> {
        let call = self.talks.call_duplex::<Up, Down>(TALK).await?;
        let (mut up, mut down) = call.into_split();
        up.send(&Up::Enter { room: room.into() }).await?;
        loop {
            let say = tokio::select! {
                item = down.next() => match item {
                    Some(Ok(Down::Seated)) => {
                        *refusals = 0;
                        self.seated.store(true, Relaxed);
                        continue;
                    }
                    Some(Ok(Down::Heard(heard))) => {
                        self.heard.fetch_add(1, Relaxed);
                        // A harness this far behind misses it.
                        let _ = hears.try_send(heard);
                        continue;
                    }
                    Some(Err(error)) => return Err(error),
                    None => return Ok(()),
                },
                Some(say) = answered.recv() => say,
                Some(say) = outbox.recv() => say,
            };
            // When this fails, the stream says why.
            let _ = up.send(&Up::Say(say)).await;
        }
    }

    pub fn seated(&self) -> bool {
        self.seated.load(Relaxed)
    }

    /// Use the tool.
    pub async fn deploy(&self, what: &str) -> Result<String, OrgSdkError> {
        self.deploys.call(DEPLOY, &what.to_string()).await
    }
}

// ---------------------------------------------------------------------------
// The swarm
// ---------------------------------------------------------------------------

/// An agent of this organization that has not joined yet.
pub struct Admitted {
    cell: u16,
    pass: Pass,
    authority: Arc<NodeAuthority>,
}

pub struct Swarm {
    pub operator: Operator,
    pub hubs: Vec<Hub>,
}

impl Swarm {
    /// `cells` hubs that can reach each other, and no agents yet.
    pub async fn new(cells: u16) -> Result<Self, Error> {
        let mut operator = Operator::new().await?;
        let opened: Vec<_> = futures::stream::iter(0..cells)
            .map(|cell| Hub::open(&operator, cell))
            .buffered(AT_ONCE)
            .try_collect()
            .await?;
        let (mut hubs, entities): (Vec<_>, Vec<_>) = opened.into_iter().unzip();
        // Nearest neighbors first, so that no hub has to answer all of the
        // others at once.
        let backbone = |cell: usize| &hubs[cell].backbone;
        let count = hubs.len();
        let pairs = (1..count).flat_map(|apart| (apart..count).map(move |to| (to - apart, to)));
        let between = pairs.map(|(from, to)| (backbone(from), backbone(to)));
        let from_operator = (0..count).map(|to| (&operator.mesh, backbone(to)));
        futures::stream::iter(between.chain(from_operator))
            .map(|(from, to)| attach(from, to))
            .buffer_unordered(AT_ONCE)
            .try_collect::<()>()
            .await?;
        operator.hubs = entities;
        for hub in &mut hubs {
            let own = hub.state.cell;
            for cell in (0..cells).filter(|cell| *cell != own) {
                hub.link(cell);
            }
        }
        Ok(Self { operator, hubs })
    }

    /// Admit an agent and set up its machine, which waits for the disk. It
    /// is done once; the agent can join at any time after.
    pub async fn admit(&self, cell: u16) -> Result<Admitted, Error> {
        let pass = self.operator.admit(self.hubs[usize::from(cell)].psk)?;
        let authority = self.operator.adopt(&pass).await?;
        Ok(Admitted {
            cell,
            pass,
            authority,
        })
    }

    /// Connect an agent to its cell's hub.
    pub async fn join(&self, admitted: Admitted) -> Result<Agent, Error> {
        let Admitted {
            cell,
            pass,
            authority,
        } = admitted;
        let hub = &self.hubs[usize::from(cell)];
        let mesh = enter(&pass, &pass.psk, authority, None).await?;
        attach(&mesh, &hub.cell).await?;
        // One permission each, so that either can go without the other.
        let permit = |service: &str| {
            let capability = CapabilityAuthorityId::for_tag(&format!("nrpc:{service}"));
            self.operator
                .permit(&pass, DispatcherScope::Exact(capability))
        };
        let (talk, deploy) = (permit(TALK)?, permit(DEPLOY)?);
        let client = |permission: &OrgDispatcherGrant| -> Result<OrgClient, Error> {
            let membership = pass.membership.clone();
            let credentials =
                OrgCredentials::new(membership, permission.clone(), Vec::new(), Vec::new())?;
            Ok(mesh.org(credentials)?)
        };
        let entity = pass.identity.entity_id().clone();
        Ok(Agent {
            address: Address {
                cell,
                agent: entity.node_id(),
            },
            entity,
            talks: client(&talk)?,
            deploys: client(&deploy)?,
            talk,
            deploy,
            hub: Door::of(&hub.cell),
            mesh,
            seated: AtomicBool::new(false),
            heard: AtomicU64::new(0),
        })
    }

    pub fn seated(&self) -> usize {
        self.hubs.iter().map(Hub::seated).sum()
    }
}

/// Connect `from` to `to`, and again whenever the connection is lost. A hub
/// that many agents join at once can be slow to answer, so this keeps trying.
async fn attach(from: &Mesh, to: &Mesh) -> Result<(), Error> {
    let to = Door::of(to);
    let deadline = Instant::now() + JOIN_WITHIN;
    loop {
        match to.reach(from).await {
            Ok(()) => break,
            Err(error @ SdkError::SessionRefused(_)) => return Err(error.into()),
            Err(error) if Instant::now() > deadline => return Err(error.into()),
            Err(_) => tokio::time::sleep(RETRY).await,
        }
    }
    from.keep_attached(to.id);
    Ok(())
}
