//! What a car is made of, read from its topology file.
//!
//! A *unit* is a function with its own rights, such as the brakes or the
//! instruments. A *node* is a member of the network: a computer, or one
//! partition of it. A layout says which units share a node and which endpoints
//! a zone controller bridges for them, so one file can describe a car with a
//! computer per unit and the same car with a few central computers.

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// How sure we are that a unit or an endpoint is in the car.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Evidence {
    Maker,
    ThirdParty,
    /// Named for a car of the same family.
    Related,
    Assumed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Sensor,
    Actuator,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Bus {
    Can,
    Flexray,
    Lin,
    Ethernet,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unit {
    pub name: String,
    pub subnet: Vec<u8>,
    pub evidence: Evidence,
    /// The maker's name for it.
    #[serde(rename = "unit")]
    _part: Option<String>,
    #[serde(default)]
    pub reads_every_endpoint: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EndpointRow {
    name: String,
    #[serde(default)]
    at: Vec<String>,
    unit: String,
    kind: Kind,
    #[serde(rename = "bus")]
    _bus: Bus,
    period_ms: u64,
    /// In COVESA's Vehicle Signal Specification.
    #[serde(rename = "signal")]
    _signal: Option<String>,
    callers: Vec<String>,
    evidence: Evidence,
    #[serde(rename = "device")]
    _device: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceRow {
    name: String,
    unit: String,
    callers: Vec<String>,
}

/// A node in a layout.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Place {
    #[serde(default)]
    pub units: Vec<String>,
    /// Endpoints of units on other nodes. `body.window` is all of them, and
    /// `body.window.fl` is one.
    #[serde(default)]
    bridges: Vec<String>,
    /// Not needed for a node with one unit, which is in the unit's.
    #[serde(default)]
    subnet: Vec<u8>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    car: String,
    #[serde(rename = "assumed")]
    _assumed: Vec<String>,
    units: Vec<Unit>,
    layouts: BTreeMap<String, BTreeMap<String, Place>>,
    known_gaps: BTreeMap<String, String>,
    gateway: String,
    endpoints: Vec<EndpointRow>,
    services: Vec<ServiceRow>,
}

/// A sensor or an actuator behind the unit that bridges it. Not a node.
#[derive(Clone, Debug)]
pub struct Endpoint {
    pub kind: Kind,
    pub period_ms: u64,
    pub evidence: Evidence,
}

#[derive(Clone, Debug)]
pub struct Service {
    pub name: String,
    /// Whose it is. The unit may use it wherever it is served.
    pub unit: String,
    /// The node that serves it.
    pub host: String,
    pub callers: BTreeSet<String>,
    /// Set when the service is one sensor or actuator.
    pub endpoint: Option<Endpoint>,
}

/// One car in one layout.
#[derive(Clone, Debug)]
pub struct Topology {
    pub car: String,
    pub units: BTreeMap<String, Unit>,
    pub nodes: BTreeMap<String, Place>,
    pub services: BTreeMap<String, Service>,
    /// What a call matrix finds today that the car should not allow.
    pub known_gaps: BTreeMap<String, String>,
    /// The unit whose node joins the networks of the domains.
    gateway: String,
}

impl Topology {
    pub fn read(json: &str, layout: &str) -> Result<Self, Error> {
        let file: File = serde_json::from_str(json)?;
        let units: BTreeMap<_, _> = (file.units.iter())
            .map(|unit| (unit.name.clone(), unit.clone()))
            .collect();
        let mut nodes = (file.layouts.get(layout))
            .ok_or_else(|| format!("{} has no layout {layout}", file.car))?
            .clone();
        for (name, place) in &mut nodes {
            if let ([unit], []) = (&place.units[..], &place.subnet[..]) {
                place.subnet = units.get(unit).map_or(Vec::new(), |u| u.subnet.clone());
            }
            if place.subnet.is_empty() {
                return Err(format!("{name} has to be in a subnet of its own").into());
            }
        }
        // Letting in one node would let in the other.
        for (a, outer) in &nodes {
            for (b, inner) in &nodes {
                if a != b && inner.subnet.starts_with(&outer.subnet) {
                    return Err(format!("{b} is inside the subnet of {a}").into());
                }
            }
        }
        let placed: Vec<_> = nodes.values().flat_map(|place| &place.units).collect();
        let distinct: BTreeSet<_> = placed.iter().copied().collect();
        if placed.len() != distinct.len() || !distinct.into_iter().eq(units.keys()) {
            return Err(format!("layout {layout} must place every unit once").into());
        }
        let host = |unit: &str, name: &str| {
            let bridges = |bridge: &String| {
                (name.strip_prefix(bridge.as_str()))
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
            };
            (nodes.iter())
                .find(|(_, place)| place.bridges.iter().any(bridges))
                .or_else(|| {
                    nodes
                        .iter()
                        .find(|(_, p)| p.units.iter().any(|u| u == unit))
                })
                .map_or(String::new(), |(node, _)| node.clone())
        };
        if !units.contains_key(&file.gateway) {
            return Err(format!("{} is no unit", file.gateway).into());
        }
        let mut services = BTreeMap::new();
        let mut add = |service: Service| -> Result<(), Error> {
            let known = |unit: &String| units.contains_key(unit) && *unit != service.unit;
            if !units.contains_key(&service.unit) || !service.callers.iter().all(known) {
                return Err(format!("{} names a unit wrongly", service.name).into());
            }
            match services.insert(service.name.clone(), service) {
                Some(twice) => Err(format!("{} is there twice", twice.name).into()),
                None => Ok(()),
            }
        };
        for row in file.endpoints {
            let mut callers: BTreeSet<_> = row.callers.into_iter().collect();
            let readers = units.values().filter(|unit| unit.reads_every_endpoint);
            if row.kind == Kind::Sensor {
                callers.extend(readers.map(|unit| unit.name.clone()));
            }
            let places = match row.at.is_empty() {
                true => vec![String::new()],
                false => row.at.iter().map(|at| format!(".{at}")).collect(),
            };
            for at in places {
                let name = format!("{}.{}{at}", row.unit, row.name);
                add(Service {
                    host: host(&row.unit, &name),
                    name,
                    unit: row.unit.clone(),
                    callers: callers.clone(),
                    endpoint: Some(Endpoint {
                        kind: row.kind,
                        period_ms: row.period_ms.max(1),
                        evidence: row.evidence,
                    }),
                })?;
            }
        }
        for row in file.services {
            add(Service {
                host: host(&row.unit, &row.name),
                name: row.name,
                unit: row.unit,
                callers: row.callers.into_iter().collect(),
                endpoint: None,
            })?;
        }
        Ok(Self {
            car: file.car,
            units,
            nodes,
            services,
            known_gaps: file.known_gaps,
            gateway: file.gateway,
        })
    }

    pub fn node_of(&self, unit: &str) -> &str {
        let hosts = |(_, place): &(&String, &Place)| place.units.iter().any(|u| u == unit);
        // Every unit was placed when the file was read.
        self.nodes.iter().find(hosts).map_or("", |(node, _)| node)
    }

    /// Whether the call would leave the node.
    pub fn crosses(&self, unit: &str, service: &Service) -> bool {
        self.node_of(unit) != service.host
    }

    pub fn may_call(&self, unit: &str, service: &Service) -> bool {
        unit == service.unit || service.callers.contains(unit)
    }

    pub fn subnet_of(&self, node: &str) -> &[u8] {
        &self.nodes[node].subnet
    }

    /// The first number of its subnet: cockpit, assistance, motion and so on.
    pub fn domain_of(&self, node: &str) -> u8 {
        self.subnet_of(node)[0]
    }

    pub fn domains(&self) -> BTreeSet<u8> {
        self.nodes.keys().map(|node| self.domain_of(node)).collect()
    }

    /// The node that joins the domains.
    pub fn gateway(&self) -> &str {
        self.node_of(&self.gateway)
    }

    /// The nodes that may call `service` over the network, for any of their
    /// units.
    pub fn calling_nodes(&self, service: &Service) -> BTreeSet<&str> {
        (service.callers.iter().chain([&service.unit]))
            .map(|unit| self.node_of(unit))
            .filter(|node| *node != service.host)
            .collect()
    }

    /// The services a node may call over the network.
    pub fn rights_of<'a>(&'a self, node: &'a str) -> impl Iterator<Item = &'a Service> + 'a {
        (self.services.values()).filter(move |service| self.calling_nodes(service).contains(node))
    }

    pub fn evidence(&self) -> BTreeMap<Evidence, usize> {
        let mut counts = BTreeMap::new();
        let endpoints = (self.services.values())
            .filter_map(|service| service.endpoint.as_ref())
            .map(|endpoint| endpoint.evidence);
        for evidence in self
            .units
            .values()
            .map(|unit| unit.evidence)
            .chain(endpoints)
        {
            *counts.entry(evidence).or_default() += 1;
        }
        counts
    }
}
