//! What a car is made of, read from its topology file.
//!
//! A *unit* is a function with its own rights, such as the brakes or the
//! instruments. A *node* is a computer on the network. A layout says which
//! units share a node, so one file can describe a car with a computer per unit
//! and the same car with a few central computers.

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

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    car: String,
    #[serde(rename = "assumed")]
    _assumed: Vec<String>,
    units: Vec<Unit>,
    layouts: BTreeMap<String, BTreeMap<String, Vec<String>>>,
    known_gaps: BTreeMap<String, String>,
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
    pub unit: String,
    pub callers: BTreeSet<String>,
    /// Set when the service is one sensor or actuator.
    pub endpoint: Option<Endpoint>,
}

/// One car in one layout.
#[derive(Clone, Debug)]
pub struct Topology {
    pub car: String,
    pub units: BTreeMap<String, Unit>,
    /// The units on each node.
    pub nodes: BTreeMap<String, Vec<String>>,
    pub services: BTreeMap<String, Service>,
    /// What a call matrix finds today that the car should not allow.
    pub known_gaps: BTreeMap<String, String>,
}

impl Topology {
    pub fn read(json: &str, layout: &str) -> Result<Self, Error> {
        let file: File = serde_json::from_str(json)?;
        let units: BTreeMap<_, _> = (file.units.iter())
            .map(|unit| (unit.name.clone(), unit.clone()))
            .collect();
        let nodes = (file.layouts.get(layout))
            .ok_or_else(|| format!("{} has no layout {layout}", file.car))?
            .clone();
        let placed: Vec<_> = nodes.values().flatten().collect();
        let distinct: BTreeSet<_> = placed.iter().copied().collect();
        if placed.len() != distinct.len() || !distinct.into_iter().eq(units.keys()) {
            return Err(format!("layout {layout} must place every unit once").into());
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
                add(Service {
                    name: format!("{}.{}{at}", row.unit, row.name),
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
        })
    }

    pub fn node_of(&self, unit: &str) -> &str {
        let hosts = |(_, units): &(&String, &Vec<String>)| units.iter().any(|u| u == unit);
        // Every unit was placed when the file was read.
        self.nodes.iter().find(hosts).map_or("", |(node, _)| node)
    }

    /// Whether the call would leave the computer.
    pub fn crosses(&self, unit: &str, service: &Service) -> bool {
        self.node_of(unit) != self.node_of(&service.unit)
    }

    /// The subnet a node is in: what its units' subnets have in common.
    pub fn subnet_of(&self, node: &str) -> Vec<u8> {
        let mut subnets = self.nodes[node].iter().map(|unit| &self.units[unit].subnet);
        let first = subnets.next().cloned().unwrap_or_default();
        subnets.fold(first, |common, subnet| {
            let same = common.iter().zip(subnet).take_while(|(a, b)| a == b);
            same.map(|(level, _)| *level).collect()
        })
    }

    /// The services a node may call over the network, for any of its units.
    pub fn rights_of(&self, node: &str) -> impl Iterator<Item = &Service> + '_ {
        let units = &self.nodes[node];
        let called = |service: &&Service| {
            !units.contains(&service.unit) && units.iter().any(|u| service.callers.contains(u))
        };
        self.services.values().filter(called)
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
