//! A car on the network: its nodes, the services on them, the endpoints they
//! bridge, and a grant for each service a node may call.
//!
//! Over loopback UDP, in one process, or with a process for each node: then each
//! runs a [`Car`] of which it turns only its own node on (see `fleet.rs`).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};

use net::adapter::net::behavior::org_call::{OrgCallProof, ORG_ADMISSION_HEADER};
use net::adapter::net::identity::{EntityId, EntityKeypair};
use net::adapter::net::subnet::{
    admission::unix_now_secs, SubnetCredentialSet, SubnetGrant, SubnetRights,
};
use net::adapter::Adapter;
use net_sdk::identity::Identity;
use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::mesh_rpc::{CallOptions, ServeHandle};
use net_sdk::org::types::{
    CapabilityAuthorityId, DispatcherScope, NodeAuthority, OrgDispatcherGrant,
    OrgGrantRevocationBundle, OrgId, OrgKeypair, OrgMembershipCert, OrgProofIntent,
    OwnerAudienceCredential, RevocationMaterial, RevokedGrant, MAX_ORG_GRANT_TTL_SECS,
};
use net_sdk::org::{OrgAccess, OrgCaller, OrgClient, OrgCredentials, OrgSdkError};
use net_sdk::sensing::{next_incarnation, FileIncarnation};
use net_sdk::subnet::{SubnetAuthorityConfig, SubnetRef, TopologySubnetId};
use net_sdk::subnets::SubnetId;

use super::arbiter::{fingerprint, Arbiter, Event, Input, Line, Policy, Tape};
use super::network::{self, Network};
use super::topology::{Error, Kind, Service, Topology};

/// Every vehicle call has a deadline; the SDK's own is five minutes.
pub const DEADLINE: Duration = Duration::from_secs(2);
const DISCOVER_WITHIN: Duration = Duration::from_secs(30);
const AT_ONCE: usize = 32;
const PROOF_TTL_SECS: u64 = 30;
/// How a refusal begins that is for the caller's software level.
pub const OTHER_LEVEL: &str = "this node speaks level";
const DAY: u64 = 24 * 60 * 60;

/// To compare with: services with the handler of a protected one, of which the
/// first is public and the second asks for a grant but not for a subnet.
pub const OPEN_TWIN: &str = "brake.open_twin";
pub const GRANT_TWIN: &str = "brake.grant_twin";
pub const TWIN_OF: &str = "brake.state";

/// What a node takes for the time. All nodes really share one clock.
#[derive(Clone, Copy)]
pub struct Clock {
    pub start: Instant,
    /// The time at `start`: nothing, but for a process that started later.
    pub start_ns: u64,
    pub skew_ns: i64,
}

impl Clock {
    pub fn true_ns(&self) -> u64 {
        self.start_ns + self.start.elapsed().as_nanos() as u64
    }

    pub fn claimed_ns(&self) -> i64 {
        self.true_ns() as i64 + self.skew_ns
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Ask {
    /// Which of the caller's units asks.
    pub unit: String,
    pub setpoint: f64,
    pub inputs: Vec<Input>,
    /// The software level whose contract the caller speaks.
    pub level: u32,
}

/// A value and how old it was when it was sent.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Answer {
    pub value: f64,
    /// By the sender's clock.
    pub sampled_at_ns: i64,
    pub age_ns: u64,
    /// By the clock all nodes share here. A real car has none.
    pub truly_at_ns: u64,
}

/// An answer, and when it was here.
pub struct Fetched {
    pub answer: Answer,
    service: String,
    round_trip: Duration,
    held_since: Instant,
    clock: Clock,
}

impl Fetched {
    /// Its age now.
    pub fn input(&self) -> Input {
        let waited = self.round_trip + self.held_since.elapsed();
        Input {
            service: self.service.clone(),
            claimed_ns: self.clock.claimed_ns() - self.answer.sampled_at_ns,
            true_ns: (self.clock.true_ns()).saturating_sub(self.answer.truly_at_ns),
            bounded_ns: self.answer.age_ns + waited.as_nanos() as u64,
        }
    }
}

#[derive(Clone, Copy)]
struct Sample {
    value: f64,
    at_ns: u64,
}

/// What the services of a node share with its bridge.
struct Bridged {
    clock: Clock,
    /// Of the node's software. It takes calls from its own level and the one
    /// before, as an update must allow while it is under way.
    level: u32,
    samples: HashMap<String, Mutex<Sample>>,
    arbiters: HashMap<String, Mutex<Arbiter>>,
    /// How often each service's handler ran.
    handled: HashMap<String, AtomicU64>,
    /// How long each handler takes.
    takes_ms: AtomicU64,
    tape: Arc<Mutex<Tape>>,
}

impl Bridged {
    fn arbitrate(&self, service: &str, event: Event) {
        let Some(arbiter) = self.arbiters.get(service) else {
            return;
        };
        // Held while the line is written, so that the tape has the order in
        // which the arbiter saw the events.
        let mut arbiter = arbiter.lock();
        let at_ns = self.clock.true_ns();
        let applied = arbiter.step(at_ns, &event);
        // A cycle that changes nothing leaves no trace in the arbiter either.
        if event == Event::Cycle && applied.is_none() {
            return;
        }
        if let Some(applied) = &applied {
            *self.samples[service].lock() = Sample {
                value: applied.setpoint,
                at_ns,
            };
        }
        self.tape.lock().lines.push(Line {
            at_ns,
            service: service.into(),
            event,
            applied,
        });
    }

    fn answer(&self, service: &str) -> Answer {
        let sample = *self.samples[service].lock();
        let now = self.clock.true_ns();
        Answer {
            value: sample.value,
            sampled_at_ns: sample.at_ns as i64 + self.clock.skew_ns,
            age_ns: now.saturating_sub(sample.at_ns),
            truly_at_ns: sample.at_ns,
        }
    }
}

/// What a node keeps while it is off: its keys, its rights, its address and the
/// directory with its organization's state.
pub struct Part {
    identity: Identity,
    clock: Clock,
    membership: OrgMembershipCert,
    /// One for each service it may call.
    pub grants: BTreeMap<String, OrgDispatcherGrant>,
    /// For every service there is. The car issues it to find out what a
    /// careless operator would open.
    broad: OrgDispatcherGrant,
    /// Says which subnet the node is in.
    attachment: Vec<u8>,
    directory: PathBuf,
    /// Of the software it starts with next.
    level: AtomicU32,
    /// Where it was the last time it was on.
    address: Mutex<Option<String>>,
}

/// [`Part`], with all that its node has to know of the car.
#[derive(Serialize, Deserialize)]
struct Saved {
    identity: [u8; 32],
    skew_ns: i64,
    membership: Vec<u8>,
    grants: BTreeMap<String, Vec<u8>>,
    broad: Vec<u8>,
    attachment: Vec<u8>,
    seed: u64,
    psk: [u8; 32],
    org: [u8; 32],
    subnets: [u8; 32],
    members: BTreeMap<String, [u8; 32]>,
}

const SAVED: &str = "part.json";

/// What another node needs to call a node up.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Contact {
    pub address: String,
    pub key: [u8; 32],
    pub id: u64,
}

/// A node that is on.
pub struct Node {
    pub name: String,
    pub mesh: Mesh,
    pub clock: Clock,
    clients: HashMap<String, OrgClient>,
    pub broad_client: OrgClient,
    bridged: Arc<Bridged>,
    served: Vec<ServeHandle>,
    buses: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Node {
    fn drop(&mut self) {
        for bus in &self.buses {
            bus.abort();
        }
    }
}

/// How long each part of starting the car took.
#[derive(Debug, Default)]
pub struct Started {
    /// Every node's keys, certificates and grants, once per car.
    pub provisioned: Duration,
    pub booted: Duration,
    pub connected: Duration,
    /// Every node to its subnet, at every other node.
    pub attached: Duration,
    pub served: Duration,
    /// Every node found every service it may call, after they were announced.
    pub found: Duration,
}

impl Started {
    pub fn total(&self) -> Duration {
        self.booted + self.connected + self.attached + self.served + self.found
    }
}

pub struct Car {
    pub topology: Topology,
    pub started: Started,
    parts: BTreeMap<String, Part>,
    /// Who each node is, also those that another process runs.
    members: BTreeMap<String, EntityId>,
    on: RwLock<BTreeMap<String, Arc<Node>>>,
    policy: Policy,
    seed: u64,
    /// Net's heartbeat, and the silence of which three are a failure. Net's own
    /// are 5 s and 30 s.
    pub timing_ms: Option<(u64, u64)>,
    /// Without one, all are on loopback.
    pub network: Option<Network>,
    psk: [u8; 32],
    org: OrgId,
    /// Not on a node: only who made the car can take rights back.
    org_key: Option<OrgKeypair>,
    /// Signs who is in which subnet of this car.
    subnets: EntityId,
    tape: Arc<Mutex<Tape>>,
    _disk: Option<tempfile::TempDir>,
}

/// How a call ended, as far as the rights in the car are concerned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Answered,
    /// By the provider.
    Refused,
    Failed(String),
}

impl Car {
    /// Start `topology`. `skew_ms` is by how much each node's clock is wrong;
    /// it moves the testbed's timestamps and not Net's own clock.
    pub async fn start(
        topology: Topology,
        policy_file: &str,
        seed: u64,
        skew_ms: &BTreeMap<String, i64>,
        network: Option<Network>,
    ) -> Result<Self, Error> {
        let mut car = Self::provision(topology, policy_file, seed, skew_ms, 0).await?;
        car.network = network;
        let provisioned = car.started.provisioned;
        let all: Vec<_> = car.parts.keys().cloned().collect();
        car.started = Started {
            provisioned,
            ..car.wake(&all).await?
        };
        Ok(car)
    }

    /// Give every node its keys and rights, and turn none on. Net allows clocks
    /// to be `tolerance_secs` apart.
    pub async fn provision(
        topology: Topology,
        policy_file: &str,
        seed: u64,
        skew_ms: &BTreeMap<String, i64>,
        tolerance_secs: u64,
    ) -> Result<Self, Error> {
        let (policy, tape) = rules(&topology, policy_file, seed)?;
        let (org, disk, psk) = (OrgKeypair::generate(), tempfile::tempdir()?, rand::random());
        let audience = Arc::new(OwnerAudienceCredential::generate(org.org_id()));
        let subnets = EntityKeypair::generate();
        let start = Instant::now();
        let mut parts = BTreeMap::new();
        for name in topology.nodes.keys() {
            let identity = Identity::generate();
            let entity = identity.entity_id().clone();
            let ttl = MAX_ORG_GRANT_TTL_SECS;
            let membership = OrgMembershipCert::try_issue(&org, entity.clone(), 1, ttl)?;
            let grant = |scope| OrgDispatcherGrant::try_issue(&org, entity.clone(), scope, ttl);
            let grants = (topology.rights_of(name))
                .map(|s| {
                    Ok((
                        s.name.clone(),
                        grant(DispatcherScope::Exact(capability(&s.name)))?,
                    ))
                })
                .collect::<Result<BTreeMap<_, _>, Error>>()?;
            let directory = disk.path().join(name);
            let (dir, cert, member) = (directory.clone(), membership.clone(), entity.clone());
            let audience = audience.clone();
            tokio::task::spawn_blocking(move || {
                NodeAuthority::adopt_with_audience(
                    &dir,
                    cert,
                    &member,
                    tolerance_secs,
                    None,
                    &audience,
                )
            })
            .await??;
            let attachment = SubnetGrant::try_issue(
                &subnets,
                subnets.entity_id().clone(),
                TopologySubnetId::new(topology.subnet_of(name)),
                0,
                entity.clone(),
                SubnetRights::ATTACH,
                1,
                unix_now_secs() - 60,
                DAY,
            )?;
            let part = Part {
                identity,
                clock: Clock {
                    start,
                    start_ns: 0,
                    skew_ns: skew_ms.get(name).copied().unwrap_or(0) * 1_000_000,
                },
                membership,
                grants,
                broad: grant(DispatcherScope::Any)?,
                attachment: SubnetCredentialSet::Direct(attachment).to_bytes(),
                directory,
                level: AtomicU32::new(1),
                address: Mutex::new(None),
            };
            parts.insert(name.clone(), part);
        }
        let members = (parts.iter())
            .map(|(name, part)| (name.clone(), part.identity.entity_id().clone()))
            .collect();
        Ok(Self {
            topology,
            started: Started {
                provisioned: start.elapsed(),
                ..Started::default()
            },
            parts,
            members,
            on: RwLock::default(),
            policy,
            seed,
            timing_ms: None,
            network: None,
            psk,
            org: org.org_id(),
            org_key: Some(org),
            subnets: subnets.entity_id().clone(),
            tape,
            _disk: Some(disk),
        })
    }

    /// Write down what the process of node `name` needs, and return where. It
    /// has the node's secrets, and is gone with the car.
    pub fn save(&self, name: &str) -> Result<PathBuf, Error> {
        let part = &self.parts[name];
        let bytes = |grant: &OrgDispatcherGrant| grant.to_bytes();
        let saved = Saved {
            identity: part.identity.to_bytes(),
            skew_ns: part.clock.skew_ns,
            membership: part.membership.to_bytes(),
            grants: (part.grants.iter())
                .map(|(service, grant)| (service.clone(), bytes(grant)))
                .collect(),
            broad: bytes(&part.broad),
            attachment: part.attachment.clone(),
            seed: self.seed,
            psk: self.psk,
            org: *self.org.as_bytes(),
            subnets: *self.subnets.as_bytes(),
            members: (self.members.iter())
                .map(|(name, member)| (name.clone(), *member.as_bytes()))
                .collect(),
        };
        std::fs::write(part.directory.join(SAVED), serde_json::to_vec(&saved)?)?;
        Ok(part.directory.clone())
    }

    /// The car as the process of node `name` has it, from [`Self::save`]. The
    /// time is `now_ns` now.
    pub fn open(
        directory: PathBuf,
        name: &str,
        topology: Topology,
        policy_file: &str,
        now_ns: u64,
    ) -> Result<Self, Error> {
        let saved: Saved = serde_json::from_slice(&std::fs::read(directory.join(SAVED))?)?;
        let (policy, tape) = rules(&topology, policy_file, saved.seed)?;
        let grant = |bytes: &Vec<u8>| OrgDispatcherGrant::from_bytes(bytes);
        let part = Part {
            identity: Identity::from_seed(saved.identity),
            clock: Clock {
                start: Instant::now(),
                start_ns: now_ns,
                skew_ns: saved.skew_ns,
            },
            membership: OrgMembershipCert::from_bytes(&saved.membership)?,
            grants: (saved.grants.iter())
                .map(|(service, bytes)| Ok((service.clone(), grant(bytes)?)))
                .collect::<Result<_, Error>>()?,
            broad: grant(&saved.broad)?,
            attachment: saved.attachment,
            directory,
            level: AtomicU32::new(1),
            address: Mutex::new(None),
        };
        Ok(Self {
            topology,
            started: Started::default(),
            parts: [(name.to_owned(), part)].into(),
            members: (saved.members.into_iter())
                .map(|(name, member)| (name, EntityId::from_bytes(member)))
                .collect(),
            on: RwLock::default(),
            policy,
            seed: saved.seed,
            timing_ms: None,
            network: None,
            psk: saved.psk,
            org: OrgId::from_bytes(saved.org),
            org_key: None,
            subnets: EntityId::from_bytes(saved.subnets),
            tape,
            _disk: None,
        })
    }

    /// Start this node at `address`, not where it was the last time.
    pub fn place(&self, name: &str, address: String) {
        *self.parts[name].address.lock() = Some(address);
    }

    /// Turn these nodes on, and wait until they and the ones that are on
    /// already can call each other.
    pub async fn wake(&self, names: &[String]) -> Result<Started, Error> {
        let start = Instant::now();
        let mut woken = Vec::new();
        for name in names {
            woken.push(self.boot(name).await?);
        }
        let booted = start.elapsed();
        let on: Vec<_> = self.on.read().values().cloned().collect();
        // Each new one with those that were on, and with the new ones before it.
        let pairs: Vec<_> = (woken.iter().enumerate())
            .flat_map(|(n, new)| {
                let before = on.iter().map(|node| &**node).chain(&woken[..n]);
                before.map(move |other| (new, other))
            })
            .collect();
        self.connect(&pairs).await?;
        let connected = start.elapsed();
        self.attach(&pairs).await?;
        let attached = start.elapsed();
        let ready = (woken.into_iter())
            .map(|node| self.put_on(node))
            .collect::<Result<Vec<_>, _>>()?;
        let served = start.elapsed();
        self.announce(&ready).await?;
        Ok(Started {
            provisioned: Duration::ZERO,
            booted,
            connected: connected - booted,
            attached: attached - connected,
            served: served - attached,
            found: start.elapsed() - served,
        })
    }

    /// The node loses its supply: it is off, and the others are not told.
    pub async fn crash(&self, name: &str) -> Result<(), Error> {
        let node = self.node(name);
        for other in self.on.read().values().filter(|other| other.name != name) {
            let address = self.contact(&node, other).address;
            node.mesh.block_peer(&address)?;
        }
        drop(node);
        self.sleep(name).await
    }

    /// Turn a node off as planned. It tells the others.
    pub async fn sleep(&self, name: &str) -> Result<(), Error> {
        let node = self.on.write().remove(name);
        let node = node.ok_or_else(|| format!("{name} is off already"))?;
        for bus in &node.buses {
            bus.abort();
        }
        Ok(node.mesh.node().shutdown().await?)
    }

    pub async fn boot(&self, name: &str) -> Result<Node, Error> {
        let part = &self.parts[name];
        let network = self.network.as_ref();
        let at = network.and_then(|network| network.listens(name));
        let at = at.or_else(|| part.address.lock().clone());
        let at = at.unwrap_or_else(|| "127.0.0.1:0".into());
        let mut boots = FileIncarnation::new(part.directory.join("boots"));
        let mut mesh = MeshBuilder::new(&at, &self.psk)?;
        // In the environment, which a node that is a process of its own has too.
        if let Ok(bytes) = std::env::var("VEHICLE_DATAGRAM") {
            mesh = mesh
                .max_datagram_bytes(bytes.parse()?)
                .find_datagram_size(false);
        }
        if let Some((heartbeat, timeout)) = self.timing_ms {
            mesh = mesh.heartbeat_ms(heartbeat).session_timeout_ms(timeout);
        }
        let mesh = mesh
            .sensing_incarnation(next_incarnation(&mut boots)?)
            .identity(part.identity.clone())
            .subnet(SubnetId::new(self.topology.subnet_of(name)))
            .subnet_authority(SubnetAuthorityConfig {
                authority: self.subnets.clone(),
                roots: vec![self.subnets.clone()],
                maximum_grant_lifetime_secs: DAY,
            })
            .build();
        let mesh = match network.and_then(|network| network.namespace(name)) {
            Some(namespace) => inside(namespace, mesh).await?,
            None => mesh.await?,
        };
        *part.address.lock() = Some(mesh.local_addr().to_string());
        let (dir, member) = (part.directory.clone(), part.identity.entity_id().clone());
        let authority = tokio::task::spawn_blocking(move || NodeAuthority::open(&dir, &member));
        mesh.node()
            .install_node_authority(Arc::new(authority.await??))?;
        mesh.node().set_owner_cert_emission(true)?;
        mesh.start()?;
        mesh.stay_in_subnet(&part.attachment, self.subnet(name))?;
        let client = |grant: &OrgDispatcherGrant| {
            let (cert, grant) = (part.membership.clone(), grant.clone());
            let held = OrgCredentials::new(cert, grant, Vec::new(), Vec::new())?;
            Ok::<_, Error>(mesh.org(held)?)
        };
        let broad_client = client(&part.broad)?;
        let clients = (part.grants.iter())
            .map(|(service, grant)| Ok((service.clone(), client(grant)?)))
            .collect::<Result<_, Error>>()?;
        let hosted: Vec<_> = hosted(&self.topology, name).collect();
        let now = part.clock.true_ns();
        let sample = || {
            Mutex::new(Sample {
                value: 0.0,
                at_ns: now,
            })
        };
        let ruled = hosted
            .iter()
            .filter_map(|s| Some((s, self.policy.get(&s.name)?)));
        let bridged = Arc::new(Bridged {
            clock: part.clock,
            level: part.level.load(Ordering::Relaxed),
            samples: hosted.iter().map(|s| (s.name.clone(), sample())).collect(),
            handled: (hosted.iter())
                .map(|s| (s.name.clone(), AtomicU64::new(0)))
                .collect(),
            takes_ms: AtomicU64::new(0),
            arbiters: ruled
                .map(|(s, rule)| (s.name.clone(), Mutex::new(Arbiter::new(rule.clone()))))
                .collect(),
            tape: self.tape.clone(),
        });
        for service in bridged.arbiters.keys() {
            bridged.arbitrate(service, Event::Started);
        }
        Ok(Node {
            name: name.into(),
            mesh,
            clock: part.clock,
            clients,
            broad_client,
            bridged,
            served: Vec::new(),
            buses: Vec::new(),
        })
    }

    /// `to`, as `from` reaches it.
    fn contact(&self, from: &Node, to: &Node) -> Contact {
        let mut contact = to.contact();
        if let Some(network) = &self.network {
            let next = network.next(&from.name, &to.name);
            // The gateway may be waking with `to`; then it is not needed yet.
            let was_at = || self.parts[next].address.lock().clone();
            let address = network.address(&from.name, next).or_else(was_at);
            contact.address = address.unwrap_or(contact.address);
        }
        contact
    }

    /// A session for each of these pairs. First those that reach each other,
    /// because the others need the gateway.
    async fn connect(&self, pairs: &[(&Node, &Node)]) -> Result<(), Error> {
        let direct = |(one, other): &&(&Node, &Node)| {
            let network = self.network.as_ref();
            network.is_none_or(|network| network.direct(&one.name, &other.name))
        };
        let (near, far): (Vec<_>, Vec<_>) = pairs.iter().partition(direct);
        for pairs in [near, far] {
            futures::stream::iter(pairs)
                .map(|(from, to)| async move {
                    from.dial(&self.contact(from, to)).await?;
                    from.prove_identity_to(to.mesh.node_id()).await?;
                    to.prove_identity_to(from.mesh.node_id()).await
                })
                .buffer_unordered(AT_ONCE)
                .try_collect::<()>()
                .await?;
        }
        Ok(())
    }

    fn subnet(&self, node: &str) -> SubnetRef {
        SubnetRef {
            authority: self.subnets.clone(),
            path: TopologySubnetId::new(self.topology.subnet_of(node)),
        }
    }

    /// Wait until both of each pair have proven to the other which subnet they
    /// are in. They do that by themselves, and again after a reconnect.
    async fn attach(&self, pairs: &[(&Node, &Node)]) -> Result<(), Error> {
        let both = pairs.iter().flat_map(|(a, b)| [(*a, *b), (*b, *a)]);
        futures::stream::iter(both)
            .map(|(from, to)| async move {
                let at = to.mesh.node_id();
                Ok::<_, Error>(from.mesh.wait_in_subnet(at, DEADLINE).await?)
            })
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await
    }

    fn serve(&self, node: &mut Node) -> Result<(), Error> {
        let units_at: Arc<HashMap<u64, Vec<String>>> = Arc::new(
            (self.members.iter())
                .map(|(name, member)| (member.node_id(), self.topology.nodes[name].units.clone()))
                .collect(),
        );
        let callers_from: HashMap<_, _> = hosted(&self.topology, &node.name)
            .map(|service| {
                let mut callers = self.topology.calling_nodes(service);
                if callers.is_empty() {
                    // Its own: no other node is there.
                    callers.insert(&service.host);
                }
                let subnets: Vec<_> = callers.into_iter().map(|node| self.subnet(node)).collect();
                (service.name.clone(), subnets)
            })
            .collect();
        for service in hosted(&self.topology, &node.name) {
            let (name, bridged) = (service.name.clone(), node.bridged.clone());
            let (units_at, ruled) = (units_at.clone(), self.policy.contains_key(&name));
            let handler = move |caller: OrgCaller, ask: Ask| {
                bridged.handled[&name].fetch_add(1, Ordering::Relaxed);
                let node = caller.entity.node_id();
                // The caller's node is proven. Which of its units asks is
                // only its word, so at least hold it to its own.
                let own = units_at
                    .get(&node)
                    .is_some_and(|own| own.contains(&ask.unit));
                let (level, spoken) = (bridged.level, ask.level);
                let answer = if own && (spoken > level || spoken + 1 < level) {
                    Err(format!("{OTHER_LEVEL} {level}, not {spoken}"))
                } else if own {
                    if ruled {
                        bridged.ask(&name, ask);
                    }
                    Ok(bridged.answer(&name))
                } else {
                    Err(format!("{} is not on that node", ask.unit))
                };
                let takes = bridged.takes_ms.load(Ordering::Relaxed);
                async move {
                    if takes > 0 {
                        tokio::time::sleep(Duration::from_millis(takes)).await;
                    }
                    answer
                }
            };
            if service.name == TWIN_OF {
                let same = handler.clone();
                let twin = (node.mesh).serve_org(GRANT_TWIN, OrgAccess::SameOrg, same)?;
                node.served.push(twin);
            }
            node.served.push(node.mesh.serve_org_from(
                &service.name,
                OrgAccess::SameOrg,
                callers_from[&service.name].clone(),
                handler,
            )?);
            if service.name == TWIN_OF {
                let bridged = node.bridged.clone();
                let open = move |_: Ask| {
                    let answer = Ok(bridged.answer(TWIN_OF));
                    async move { answer }
                };
                let codec = net_sdk::mesh_rpc::Codec::Json;
                node.served
                    .push(node.mesh.serve_rpc_typed(OPEN_TWIN, codec, open)?);
            }
        }
        Ok(())
    }

    /// Feed the sensors, and let the actuators take their setpoints.
    fn run_buses(&self, node: &mut Node) {
        let (policy, seed) = (&self.policy, self.seed);
        let mut periods: BTreeMap<u64, Vec<(String, u64)>> = BTreeMap::new();
        for service in hosted(&self.topology, &node.name) {
            let sensor = service.endpoint.as_ref().filter(|e| e.kind == Kind::Sensor);
            if let Some(sensor) = sensor {
                let own = fingerprint(&format!("{seed} {}", service.name));
                let own = u64::from_str_radix(&own, 16).unwrap_or(seed);
                let row = (service.name.clone(), own);
                periods.entry(sensor.period_ms).or_default().push(row);
            }
        }
        for (period, sensors) in periods {
            let bridged = node.bridged.clone();
            node.buses.push(tokio::spawn(async move {
                let mut cycle = every(period);
                let mut n = 0_u64;
                loop {
                    cycle.tick().await;
                    n += 1;
                    for (service, own) in &sensors {
                        *bridged.samples[service].lock() = Sample {
                            value: noise(own.wrapping_add(n)),
                            at_ns: bridged.clock.true_ns(),
                        };
                    }
                }
            }));
        }
        for (service, rule) in policy {
            if !node.bridged.arbiters.contains_key(service) {
                continue;
            }
            let (bridged, service) = (node.bridged.clone(), service.clone());
            let mut cycle = every(rule.cycle_ms);
            node.buses.push(tokio::spawn(async move {
                loop {
                    cycle.tick().await;
                    bridged.arbitrate(&service, Event::Cycle);
                }
            }));
        }
    }

    /// Announce the services of the nodes that woke, and wait until every node
    /// found all it may call there, and they all they may call, and their
    /// providers know where to send replies.
    async fn announce(&self, woken: &[Arc<Node>]) -> Result<(), Error> {
        for node in woken {
            node.mesh.announce_capabilities(Default::default()).await?;
        }
        let on: Vec<_> = self.on.read().values().cloned().collect();
        let (is_new, all): (Vec<_>, Vec<_>) = (
            woken.iter().map(|node| node.name.clone()).collect(),
            on.iter().map(|node| node.name.clone()).collect(),
        );
        futures::future::try_join_all(on.iter().map(|node| {
            let new = is_new.contains(&node.name);
            self.find(node, if new { &all } else { &is_new })
        }))
        .await?;
        Ok(())
    }

    /// Wait until `node` found every service it may call on the nodes `at`.
    pub async fn find(&self, node: &Node, at: &[String]) -> Result<(), Error> {
        let until = Instant::now() + DISCOVER_WITHIN;
        let there = |service: &str| at.contains(&self.topology.services[service].host);
        let wanted = node.clients.iter().filter(|(service, _)| there(service));
        let all: Vec<_> = wanted
            .map(|(service, client)| find_one(&node.name, service, client, until))
            .collect();
        futures::stream::iter(all)
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await
    }

    /// Serve what is on `node`, and count it among the nodes that are on.
    pub fn put_on(&self, mut node: Node) -> Result<Arc<Node>, Error> {
        self.serve(&mut node)?;
        self.run_buses(&mut node);
        let node = Arc::new(node);
        self.on.write().insert(node.name.clone(), node.clone());
        Ok(node)
    }

    /// Panics if it is off: whoever turned it off knows.
    pub fn node(&self, name: &str) -> Arc<Node> {
        let node = self.on.read().get(name).cloned();
        node.unwrap_or_else(|| panic!("{name} is off"))
    }

    pub fn node_of(&self, unit: &str) -> Arc<Node> {
        self.node(self.topology.node_of(unit))
    }

    /// The time by the clock that all nodes share here.
    pub fn now_ns(&self) -> u64 {
        self.parts.values().next().map_or(0, |p| p.clock.true_ns())
    }

    /// What `service` answers from now on, unless a sensor or an arbiter says
    /// otherwise.
    pub fn set(&self, service: &str, value: f64) {
        let node = self.node(&self.topology.services[service].host);
        let at_ns = node.clock.true_ns();
        *node.bridged.samples[service].lock() = Sample { value, at_ns };
    }

    /// How often the handler of `service` ran since its node was turned on.
    pub fn handled(&self, service: &str) -> u64 {
        let node = self.node(&self.topology.services[service].host);
        node.bridged.handled[service].load(Ordering::Relaxed)
    }

    /// Take back what lets `unit` call `service`, at every node that is on.
    pub async fn revoke(&self, unit: &str, service: &str) -> Result<(), Error> {
        self.apply(&self.revocation(unit, service)?).await
    }

    /// What tells a node that `unit` may no longer call `service`.
    pub fn revocation(&self, unit: &str, service: &str) -> Result<Vec<u8>, Error> {
        let key = (self.org_key.as_ref()).ok_or("a node cannot take rights back")?;
        let grant = RevokedGrant::dispatcher(&self.part_of(unit).grants[service]);
        Ok(OrgGrantRevocationBundle::try_issue(key, [grant])?.to_bytes())
    }

    /// Take in a [`Self::revocation`] at every node that is on.
    pub async fn apply(&self, revocation: &[u8]) -> Result<(), Error> {
        let bundle = OrgGrantRevocationBundle::from_bytes(revocation)?;
        let material = RevocationMaterial::grants(&bundle);
        let on: Vec<_> = self.on.read().values().cloned().collect();
        tokio::task::spawn_blocking(move || {
            for node in on {
                (node.mesh.apply_org_revocation_material(&material))
                    .map_err(|refused| format!("{}: {refused:?}", node.name))?;
            }
            Ok::<_, String>(())
        })
        .await??;
        Ok(())
    }

    /// The network's name for a node.
    pub fn id_of(&self, node: &str) -> u64 {
        self.members[node].node_id()
    }

    pub fn part_of(&self, unit: &str) -> &Part {
        &self.parts[self.topology.node_of(unit)]
    }

    /// The software level that the node of `unit` runs.
    pub fn level_of(&self, unit: &str) -> u32 {
        self.node_of(unit).bridged.level
    }

    /// Restart a node with the software of `level`.
    pub async fn update(&self, name: &str, level: u32) -> Result<Started, Error> {
        self.sleep(name).await?;
        self.parts[name].level.store(level, Ordering::Relaxed);
        self.wake(&[name.to_owned()]).await
    }

    pub fn names(&self) -> impl Iterator<Item = &String> {
        self.parts.keys()
    }

    /// Call as `unit`, with the grant its node holds for `service`.
    pub async fn call(
        &self,
        unit: &str,
        service: &str,
        setpoint: f64,
        inputs: Vec<Input>,
    ) -> Result<Fetched, OrgSdkError> {
        (self.call_within(DEADLINE, unit, service, setpoint, inputs)).await
    }

    pub async fn call_within(
        &self,
        limit: Duration,
        unit: &str,
        service: &str,
        setpoint: f64,
        inputs: Vec<Input>,
    ) -> Result<Fetched, OrgSdkError> {
        let node = self.node_of(unit);
        let ask = Ask {
            unit: unit.into(),
            setpoint,
            inputs,
            level: node.bridged.level,
        };
        self.ask_within(limit, &node, service, &ask).await
    }

    /// Call as the software of `level` does.
    pub async fn call_speaking(
        &self,
        level: u32,
        unit: &str,
        service: &str,
    ) -> Result<Fetched, OrgSdkError> {
        let ask = Ask {
            unit: unit.into(),
            setpoint: 0.0,
            inputs: Vec::new(),
            level,
        };
        let node = self.node_of(unit);
        self.ask_within(DEADLINE, &node, service, &ask).await
    }

    async fn ask_within(
        &self,
        limit: Duration,
        node: &Node,
        service: &str,
        ask: &Ask,
    ) -> Result<Fetched, OrgSdkError> {
        let client = node.clients.get(service).ok_or_else(|| {
            net_sdk::org::OrgCredentialError::DispatcherScopeExcludesCapability {
                capability: service.into(),
            }
        })?;
        let sent = Instant::now();
        let answer = tokio::time::timeout(limit, client.call::<_, Answer>(service, ask));
        let answer = answer.await.unwrap_or_else(|_| {
            let elapsed_ms = limit.as_millis() as u64;
            Err(net_sdk::mesh_rpc::RpcError::Timeout { elapsed_ms }.into())
        })?;
        Ok(Fetched {
            answer,
            service: service.into(),
            round_trip: sent.elapsed(),
            held_since: Instant::now(),
            clock: node.clock,
        })
    }

    /// Call `service` with `grant`, whatever it is for, past every check on the
    /// caller's side: what an attacker on that node would do.
    pub async fn force(&self, unit: &str, service: &str, grant: &OrgDispatcherGrant) -> Outcome {
        let options = CallOptions {
            org_proof_intent: Some(OrgProofIntent {
                caller: self.node_of(unit).mesh.node().entity_keypair_arc(),
                membership: self.part_of(unit).membership.clone(),
                dispatcher: grant.clone(),
                capability_grant: None,
                acting_org: self.org,
                provider_owner_org: self.org,
                provider: self.provider(service).clone(),
                capability: capability(service),
                proof_ttl_secs: PROOF_TTL_SECS,
            }),
            ..CallOptions::default()
        };
        self.send(unit, service, options).await
    }

    /// The proof that came with one call, as someone who saw it has it.
    pub fn capture(&self, unit: &str, service: &str) -> Result<Vec<u8>, Error> {
        let part = self.part_of(unit);
        let expires = unix_now_secs() + PROOF_TTL_SECS;
        let proof = OrgCallProof::sign_for_call(
            &self.node_of(unit).mesh.node().entity_keypair_arc(),
            part.membership.clone(),
            part.grants[service].clone(),
            None,
            self.org,
            self.org,
            self.provider(service).clone(),
            1,
            capability(service),
            expires * 1_000_000_000,
            [0; 32],
        );
        Ok(proof.encode()?)
    }

    /// Call with a proof that was made for another call.
    pub async fn resend(&self, unit: &str, service: &str, proof: &[u8]) -> Outcome {
        let options = CallOptions {
            request_headers: vec![(ORG_ADMISSION_HEADER.into(), proof.to_vec())],
            ..CallOptions::default()
        };
        self.send(unit, service, options).await
    }

    async fn send(&self, unit: &str, service: &str, options: CallOptions) -> Outcome {
        let options = CallOptions {
            deadline: Some(Instant::now() + DEADLINE),
            ..options
        };
        let ask = Ask {
            unit: unit.into(),
            setpoint: 0.0,
            inputs: Vec::new(),
            level: self.level_of(unit),
        };
        let body = match serde_json::to_vec(&ask) {
            Ok(body) => Bytes::from(body),
            Err(error) => return Outcome::Failed(error.to_string()),
        };
        let (node, target) = (self.node_of(unit), self.provider(service).node_id());
        match node.mesh.node().call(target, service, body, options).await {
            Ok(_) => Outcome::Answered,
            Err(net_sdk::mesh_rpc::RpcError::ServerError { status: 9, .. }) => Outcome::Refused,
            Err(error) => Outcome::Failed(error.to_string()),
        }
    }

    fn provider(&self, service: &str) -> &EntityId {
        &self.members[&self.topology.services[service].host]
    }

    pub fn broad_grant(&self, unit: &str) -> &OrgDispatcherGrant {
        &self.part_of(unit).broad
    }

    pub fn tape(&self) -> Tape {
        self.tape.lock().clone()
    }
}

impl Node {
    pub fn contact(&self) -> Contact {
        Contact {
            address: self.mesh.local_addr().to_string(),
            key: *self.mesh.public_key(),
            id: self.mesh.node_id(),
        }
    }

    pub async fn dial(&self, to: &Contact) -> Result<(), Error> {
        Ok((self.mesh.connect_via(&to.address, &to.key, to.id)).await?)
    }

    pub async fn prove_identity_to(&self, id: u64) -> Result<(), Error> {
        Ok(self.mesh.node().prove_identity_to(id).await?)
    }

    /// From now on, every handler takes this long.
    pub fn slow_down(&self, ms: u64) {
        self.bridged.takes_ms.store(ms, Ordering::Relaxed);
    }
}

/// The arbiters' rules, and an empty tape for them.
fn rules(
    topology: &Topology,
    policy_file: &str,
    seed: u64,
) -> Result<(Policy, Arc<Mutex<Tape>>), Error> {
    let policy: Policy = serde_json::from_str(policy_file)?;
    if let Some(unknown) = policy.keys().find(|s| !topology.services.contains_key(*s)) {
        return Err(format!("the policy has a rule for {unknown}, which is not there").into());
    }
    let tape = Tape {
        seed,
        policy: fingerprint(policy_file),
        lines: Vec::new(),
    };
    Ok((policy, Arc::new(Mutex::new(tape))))
}

async fn find_one(
    node: &str,
    service: &str,
    client: &OrgClient,
    until: Instant,
) -> Result<(), Error> {
    while !matches!(client.prepare(service).await, Ok(1)) {
        if Instant::now() > until {
            let last = client.prepare(service).await;
            return Err(format!("{node} did not find {service}: {last:?}").into());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

/// A socket belongs to the network of the thread that makes it.
async fn inside<T: Send + 'static>(
    namespace: String,
    making: impl Future<Output = net_sdk::error::Result<T>> + Send + 'static,
) -> Result<T, Error> {
    let (tell, told) = tokio::sync::oneshot::channel();
    let runtime = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let made = network::enter(&namespace).and_then(|()| Ok(runtime.block_on(making)?));
        let _ = tell.send(made);
    });
    told.await?
}

impl Bridged {
    fn ask(&self, service: &str, ask: Ask) {
        let known = (self.arbiters.get(service)).is_some_and(|a| a.lock().may_ask(&ask.unit));
        if known {
            let Ask {
                unit,
                setpoint,
                inputs,
                level: _,
            } = ask;
            let event = Event::Asked {
                unit,
                setpoint,
                inputs,
            };
            self.arbitrate(service, event);
        }
    }
}

fn hosted<'a>(topology: &'a Topology, node: &'a str) -> impl Iterator<Item = &'a Service> + 'a {
    (topology.services.values()).filter(move |service| service.host == node)
}

fn capability(service: &str) -> CapabilityAuthorityId {
    CapabilityAuthorityId::for_tag(&format!("nrpc:{service}"))
}

pub fn every(period_ms: u64) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(Duration::from_millis(period_ms.max(1)));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval
}

/// SplitMix64, as a number from 0 to 1.
pub fn noise(n: u64) -> f64 {
    let mut z = n.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    ((z ^ (z >> 31)) >> 11) as f64 / (1_u64 << 53) as f64
}
