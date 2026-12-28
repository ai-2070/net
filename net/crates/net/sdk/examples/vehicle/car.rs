//! A car on the network: its nodes, the services on them, the endpoints they
//! bridge, and a grant for each service a node may call.
//!
//! Everything runs in one process over loopback UDP.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use net::adapter::net::identity::EntityKeypair;
use net::adapter::net::subnet::{
    admission::unix_now_secs, SubnetCredentialSet, SubnetGrant, SubnetRights,
};
use net_sdk::identity::Identity;
use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::mesh_rpc::{CallOptions, ServeHandle};
use net_sdk::org::types::{
    CapabilityAuthorityId, DispatcherScope, NodeAuthority, OrgDispatcherGrant, OrgKeypair,
    OrgMembershipCert, OrgProofIntent, OwnerAudienceCredential, MAX_ORG_GRANT_TTL_SECS,
};
use net_sdk::org::{OrgAccess, OrgCaller, OrgClient, OrgCredentials, OrgSdkError};
use net_sdk::subnet::{SubnetAuthorityConfig, SubnetRef, TopologySubnetId};
use net_sdk::subnets::SubnetId;

use super::arbiter::{fingerprint, Arbiter, Event, Input, Line, Policy, Tape};
use super::topology::{Error, Kind, Service, Topology};

/// Every vehicle call has a deadline; the SDK's own is five minutes.
pub const DEADLINE: Duration = Duration::from_secs(2);
const DISCOVER_WITHIN: Duration = Duration::from_secs(30);
const AT_ONCE: usize = 32;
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
    samples: HashMap<String, Mutex<Sample>>,
    arbiters: HashMap<String, Mutex<Arbiter>>,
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

pub struct Node {
    pub name: String,
    pub mesh: Mesh,
    pub clock: Clock,
    membership: OrgMembershipCert,
    /// One for each service it may call.
    pub grants: BTreeMap<String, OrgDispatcherGrant>,
    clients: HashMap<String, OrgClient>,
    /// For every service there is. The car issues it to find out what a
    /// careless operator would open.
    broad: OrgDispatcherGrant,
    pub broad_client: OrgClient,
    /// Says which subnet the node is in.
    attachment: Vec<u8>,
    bridged: Arc<Bridged>,
    _served: Vec<ServeHandle>,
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
    /// Keys, certificates and grants.
    pub provisioned: Duration,
    pub connected: Duration,
    /// Every node to its subnet, at every other node.
    pub attached: Duration,
    pub served: Duration,
    /// Every node found every service it may call, after they were announced.
    pub found: Duration,
}

pub struct Car {
    pub topology: Topology,
    pub nodes: BTreeMap<String, Node>,
    pub started: Started,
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
        let mut nodes = BTreeMap::new();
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
            let (dir, cert) = (disk.path().join(name), membership.clone());
            let (audience, member) = (audience.clone(), entity.clone());
            let authority = tokio::task::spawn_blocking(move || {
                NodeAuthority::adopt_with_audience(&dir, cert, &member, 0, None, &audience)
            });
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
            let mesh = MeshBuilder::new("127.0.0.1:0", &psk)?
                .identity(identity)
                .subnet(SubnetId::new(topology.subnet_of(name)))
                .subnet_authority(SubnetAuthorityConfig {
                    authority: subnets.entity_id().clone(),
                    roots: vec![subnets.entity_id().clone()],
                    maximum_grant_lifetime_secs: DAY,
                })
                .build()
                .await?;
            mesh.node()
                .install_node_authority(Arc::new(authority.await??))?;
            mesh.node().set_owner_cert_emission(true)?;
            mesh.start()?;
            let client = |grant: &OrgDispatcherGrant| {
                let (cert, grant) = (membership.clone(), grant.clone());
                let held = OrgCredentials::new(cert, grant, Vec::new(), Vec::new())?;
                Ok::<_, Error>(mesh.org(held)?)
            };
            let broad = grant(DispatcherScope::Any)?;
            let broad_client = client(&broad)?;
            let clients = (grants.iter())
                .map(|(service, grant)| Ok((service.clone(), client(grant)?)))
                .collect::<Result<_, Error>>()?;
            let clock = Clock {
                start,
                skew_ns: skew_ms.get(name).copied().unwrap_or(0) * 1_000_000,
            };
            let hosted: Vec<_> = hosted(&topology, name).collect();
            let now = clock.true_ns();
            let sample = || {
                Mutex::new(Sample {
                    value: 0.0,
                    at_ns: now,
                })
            };
            let ruled = hosted
                .iter()
                .filter_map(|s| Some((s, policy.get(&s.name)?)));
            let bridged = Arc::new(Bridged {
                clock,
                samples: hosted.iter().map(|s| (s.name.clone(), sample())).collect(),
                arbiters: ruled
                    .map(|(s, rule)| (s.name.clone(), Mutex::new(Arbiter::new(rule.clone()))))
                    .collect(),
                tape: tape.clone(),
            });
            let node = Node {
                name: name.clone(),
                mesh,
                clock,
                membership,
                grants,
                clients,
                broad,
                broad_client,
                attachment: SubnetCredentialSet::Direct(attachment).to_bytes(),
                bridged,
                _served: Vec::new(),
                buses: Vec::new(),
            };
            nodes.insert(name.clone(), node);
        }
        let provisioned = start.elapsed();
        let mut car = Self {
            topology,
            nodes,
            started: Started::default(),
            org,
            subnets,
            tape,
            _disk: disk,
        };
        car.connect().await?;
        let connected = start.elapsed();
        car.attach().await?;
        let attached = start.elapsed();
        car.serve(&policy)?;
        car.run_buses(&policy, seed);
        let served = start.elapsed();
        car.announce().await?;
        car.started = Started {
            provisioned,
            connected: connected - provisioned,
            attached: attached - connected,
            served: served - attached,
            found: start.elapsed() - served,
        };
        Ok(car)
    }

    /// A session between every two nodes.
    async fn connect(&self) -> Result<(), Error> {
        let nodes: Vec<_> = self.nodes.values().map(|node| &node.mesh).collect();
        let pairs = (0..nodes.len()).flat_map(|a| (0..a).map(move |b| (a, b)));
        futures::stream::iter(pairs.map(|(a, b)| (nodes[a], nodes[b])))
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

    fn subnet(&self, node: &str) -> SubnetRef {
        SubnetRef {
            authority: self.subnets.entity_id().clone(),
            path: TopologySubnetId::new(self.topology.subnet_of(node)),
        }
    }

    /// Every node tells every other which subnet it is in, and proves it.
    async fn attach(&self) -> Result<(), Error> {
        let nodes = || self.nodes.values();
        let pairs = nodes().flat_map(|from| nodes().map(move |to| (from, to)));
        futures::stream::iter(pairs.filter(|(from, to)| from.name != to.name))
            .map(|(from, to)| async move {
                let (at, subnet) = (to.mesh.node_id(), self.subnet(&from.name));
                (from
                    .mesh
                    .attach_to_subnet_at(at, &from.attachment, subnet, DEADLINE))
                .await?;
                Ok::<_, Error>(())
            })
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await
    }

    fn serve(&mut self, policy: &Policy) -> Result<(), Error> {
        let names: HashMap<_, _> = (self.nodes.values())
            .map(|node| (node.mesh.node_id(), node.name.clone()))
            .collect();
        let units_at: Arc<HashMap<u64, Vec<String>>> = Arc::new(
            (names.iter())
                .map(|(id, name)| (*id, self.topology.nodes[name].units.clone()))
                .collect(),
        );
        let callers_from: HashMap<_, _> = (self.topology.services.values())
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
        for node in self.nodes.values_mut() {
            for service in hosted(&self.topology, &node.name) {
                let (name, bridged) = (service.name.clone(), node.bridged.clone());
                let (units_at, ruled) = (units_at.clone(), policy.contains_key(&name));
                let handler = move |caller: OrgCaller, ask: Ask| {
                    let node = caller.entity.node_id();
                    // The caller's node is proven. Which of its units asks is
                    // only its word, so at least hold it to its own.
                    let own = units_at
                        .get(&node)
                        .is_some_and(|own| own.contains(&ask.unit));
                    let answer = if own {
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
                    node._served.push(twin);
                }
                node._served.push(node.mesh.serve_org_from(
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
                    node._served
                        .push(node.mesh.serve_rpc_typed(OPEN_TWIN, codec, open)?);
                }
            }
        }
        Ok(())
    }

    /// Feed the sensors, and let the actuators take their setpoints.
    fn run_buses(&mut self, policy: &Policy, seed: u64) {
        for node in self.nodes.values_mut() {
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
    }

    /// Announce every service, and wait until each node found all it may call
    /// and their providers know where to send replies.
    async fn announce(&self) -> Result<(), Error> {
        for node in self.nodes.values() {
            node.mesh.announce_capabilities(Default::default()).await?;
        }
        let until = Instant::now() + DISCOVER_WITHIN;
        let wanted = (self.nodes.values()).flat_map(|node| {
            node.clients
                .iter()
                .map(move |(name, client)| (node, name, client))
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

    pub fn node_of(&self, unit: &str) -> &Node {
        &self.nodes[self.topology.node_of(unit)]
    }

    /// Call as `unit`, with the grant its node holds for `service`.
    pub async fn call(
        &self,
        unit: &str,
        service: &str,
        setpoint: f64,
        inputs: Vec<Input>,
    ) -> Result<Fetched, OrgSdkError> {
        let node = self.node_of(unit);
        let client = node.clients.get(service).ok_or_else(|| {
            net_sdk::org::OrgCredentialError::DispatcherScopeExcludesCapability {
                capability: service.into(),
            }
        })?;
        let ask = Ask {
            unit: unit.into(),
            setpoint,
            inputs,
        };
        let sent = Instant::now();
        let answer = tokio::time::timeout(DEADLINE, client.call::<_, Answer>(service, &ask));
        let answer = answer.await.unwrap_or_else(|_| {
            let elapsed_ms = DEADLINE.as_millis() as u64;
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
        let node = self.node_of(unit);
        let provider = &self.nodes[&self.topology.services[service].host];
        let intent = OrgProofIntent {
            caller: node.mesh.node().entity_keypair_arc(),
            membership: node.membership.clone(),
            dispatcher: grant.clone(),
            capability_grant: None,
            acting_org: self.org.org_id(),
            provider_owner_org: self.org.org_id(),
            provider: provider.mesh.node().entity_id().clone(),
            capability: capability(service),
            proof_ttl_secs: 30,
        };
        let options = CallOptions {
            deadline: Some(Instant::now() + DEADLINE),
            org_proof_intent: Some(intent),
            ..CallOptions::default()
        };
        let ask = Ask {
            unit: unit.into(),
            setpoint: 0.0,
            inputs: Vec::new(),
        };
        let body = match serde_json::to_vec(&ask) {
            Ok(body) => Bytes::from(body),
            Err(error) => return Outcome::Failed(error.to_string()),
        };
        let target = provider.mesh.node_id();
        match node.mesh.node().call(target, service, body, options).await {
            Ok(_) => Outcome::Answered,
            Err(net_sdk::mesh_rpc::RpcError::ServerError { status: 9, .. }) => Outcome::Refused,
            Err(error) => Outcome::Failed(error.to_string()),
        }
    }

    pub fn broad_grant(&self, unit: &str) -> &OrgDispatcherGrant {
        &self.node_of(unit).broad
    }

    pub fn tape(&self) -> Tape {
        self.tape.lock().clone()
    }
}

impl Bridged {
    fn ask(&self, service: &str, ask: Ask) {
        let known = (self.arbiters.get(service)).is_some_and(|a| a.lock().may_ask(&ask.unit));
        if known {
            let Ask {
                unit,
                setpoint,
                inputs,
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
