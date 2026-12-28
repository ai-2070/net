//! A car on the network: its nodes, the services on them, the endpoints they
//! bridge, and a grant for each service a node may call.
//!
//! Everything runs in one process over loopback UDP.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};

use net::adapter::net::behavior::org_call::{OrgCallProof, ORG_ADMISSION_HEADER};
use net::adapter::net::identity::EntityKeypair;
use net::adapter::net::subnet::{
    admission::unix_now_secs, SubnetCredentialSet, SubnetGrant, SubnetRights,
};
use net::adapter::Adapter;
use net_sdk::identity::Identity;
use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::mesh_rpc::{CallOptions, ServeHandle};
use net_sdk::org::types::{
    CapabilityAuthorityId, DispatcherScope, NodeAuthority, OrgDispatcherGrant,
    OrgGrantRevocationBundle, OrgKeypair, OrgMembershipCert, OrgProofIntent,
    OwnerAudienceCredential, RevocationMaterial, RevokedGrant, MAX_ORG_GRANT_TTL_SECS,
};
use net_sdk::org::{OrgAccess, OrgCaller, OrgClient, OrgCredentials, OrgSdkError};
use net_sdk::sensing::{next_incarnation, FileIncarnation};
use net_sdk::subnet::{SubnetAuthorityConfig, SubnetRef, TopologySubnetId};
use net_sdk::subnets::SubnetId;

use super::arbiter::{fingerprint, Arbiter, Event, Input, Line, Policy, Tape};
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
    start: Instant,
    skew_ns: i64,
}

impl Clock {
    pub fn true_ns(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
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
    on: RwLock<BTreeMap<String, Arc<Node>>>,
    policy: Policy,
    seed: u64,
    psk: [u8; 32],
    org: OrgKeypair,
    /// Signs who is in which subnet of this car.
    subnets: EntityKeypair,
    tape: Arc<Mutex<Tape>>,
    _disk: tempfile::TempDir,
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
    ) -> Result<Self, Error> {
        let policy: Policy = serde_json::from_str(policy_file)?;
        if let Some(unknown) = policy.keys().find(|s| !topology.services.contains_key(*s)) {
            return Err(format!("the policy has a rule for {unknown}, which is not there").into());
        }
        let tape = Arc::new(Mutex::new(Tape {
            seed,
            policy: fingerprint(policy_file),
            lines: Vec::new(),
        }));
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
                NodeAuthority::adopt_with_audience(&dir, cert, &member, 0, None, &audience)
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
        let mut car = Self {
            topology,
            started: Started::default(),
            parts,
            on: RwLock::default(),
            policy,
            seed,
            psk,
            org,
            subnets,
            tape,
            _disk: disk,
        };
        let provisioned = start.elapsed();
        let all: Vec<_> = car.parts.keys().cloned().collect();
        car.started = Started {
            provisioned,
            ..car.wake(&all).await?
        };
        Ok(car)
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
        connect(&pairs).await?;
        let connected = start.elapsed();
        self.attach(&pairs).await?;
        let attached = start.elapsed();
        let mut ready = Vec::new();
        for mut node in woken {
            self.serve(&mut node)?;
            self.run_buses(&mut node);
            ready.push(Arc::new(node));
        }
        for node in &ready {
            self.on.write().insert(node.name.clone(), node.clone());
        }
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
        for other in self.on.read().values() {
            node.mesh.node().block_peer(other.mesh.local_addr());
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

    async fn boot(&self, name: &str) -> Result<Node, Error> {
        let part = &self.parts[name];
        let at = part.address.lock().clone();
        let at = at.unwrap_or_else(|| "127.0.0.1:0".into());
        let mut boots = FileIncarnation::new(part.directory.join("boots"));
        let mesh = MeshBuilder::new(&at, &self.psk)?
            .sensing_incarnation(next_incarnation(&mut boots)?)
            .identity(part.identity.clone())
            .subnet(SubnetId::new(self.topology.subnet_of(name)))
            .subnet_authority(SubnetAuthorityConfig {
                authority: self.subnets.entity_id().clone(),
                roots: vec![self.subnets.entity_id().clone()],
                maximum_grant_lifetime_secs: DAY,
            })
            .build()
            .await?;
        *part.address.lock() = Some(mesh.local_addr().to_string());
        let (dir, member) = (part.directory.clone(), part.identity.entity_id().clone());
        let authority = tokio::task::spawn_blocking(move || NodeAuthority::open(&dir, &member));
        mesh.node()
            .install_node_authority(Arc::new(authority.await??))?;
        mesh.node().set_owner_cert_emission(true)?;
        mesh.start()?;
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

    fn subnet(&self, node: &str) -> SubnetRef {
        SubnetRef {
            authority: self.subnets.entity_id().clone(),
            path: TopologySubnetId::new(self.topology.subnet_of(node)),
        }
    }

    /// Both of each pair tell the other which subnet they are in, and prove it.
    async fn attach(&self, pairs: &[(&Node, &Node)]) -> Result<(), Error> {
        let both = pairs.iter().flat_map(|(a, b)| [(*a, *b), (*b, *a)]);
        futures::stream::iter(both)
            .map(|(from, to)| async move {
                let (at, subnet) = (to.mesh.node_id(), self.subnet(&from.name));
                let attachment = &self.parts[&from.name].attachment;
                (from.mesh)
                    .attach_to_subnet_at(at, attachment, subnet, DEADLINE)
                    .await?;
                Ok::<_, Error>(())
            })
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await
    }

    fn serve(&self, node: &mut Node) -> Result<(), Error> {
        let units_at: Arc<HashMap<u64, Vec<String>>> = Arc::new(
            (self.parts.iter())
                .map(|(name, part)| (part.node_id(), self.topology.nodes[name].units.clone()))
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
                async move { answer }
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
        let until = Instant::now() + DISCOVER_WITHIN;
        let on: Vec<_> = self.on.read().values().cloned().collect();
        let new = |name: &str| woken.iter().any(|node| node.name == name);
        let is_on = |name: &str| on.iter().any(|node| node.name == name);
        let wanted = on.iter().flat_map(|node| {
            (node.clients.iter())
                .map(move |(service, client)| (node, service, client))
                .filter(|(node, service, _)| {
                    let host = &self.topology.services[*service].host;
                    is_on(host) && (new(host) || new(&node.name))
                })
        });
        futures::stream::iter(wanted)
            .map(|(node, service, client)| async move {
                while !matches!(client.prepare(service).await, Ok(1)) {
                    if Instant::now() > until {
                        return Err(format!("{} did not find {service}", node.name).into());
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Ok::<_, Error>(())
            })
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await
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
        let grant = RevokedGrant::dispatcher(&self.part_of(unit).grants[service]);
        let bundle = OrgGrantRevocationBundle::try_issue(&self.org, [grant])?;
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
                acting_org: self.org.org_id(),
                provider_owner_org: self.org.org_id(),
                provider: self.provider(service).identity.entity_id().clone(),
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
            self.org.org_id(),
            self.org.org_id(),
            self.provider(service).identity.entity_id().clone(),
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

    fn provider(&self, service: &str) -> &Part {
        &self.parts[&self.topology.services[service].host]
    }

    pub fn broad_grant(&self, unit: &str) -> &OrgDispatcherGrant {
        &self.part_of(unit).broad
    }

    pub fn tape(&self) -> Tape {
        self.tape.lock().clone()
    }
}

impl Part {
    pub fn node_id(&self) -> u64 {
        self.identity.entity_id().node_id()
    }
}

/// A session for each of these pairs.
async fn connect(pairs: &[(&Node, &Node)]) -> Result<(), Error> {
    futures::stream::iter(pairs.iter().map(|(a, b)| (&a.mesh, &b.mesh)))
        .map(|(from, to)| async move {
            let address = to.local_addr().to_string();
            from.connect_via(&address, to.public_key(), to.node_id())
                .await?;
            from.node().prove_identity_to(to.node_id()).await?;
            to.node().prove_identity_to(from.node_id()).await?;
            Ok::<_, Error>(())
        })
        .buffer_unordered(AT_ONCE)
        .try_collect()
        .await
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
