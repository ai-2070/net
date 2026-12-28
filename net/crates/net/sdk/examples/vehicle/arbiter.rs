//! Who gets an actuator that several units ask for.
//!
//! The rules are a file. The arbiter is a function of those rules and the
//! events it is given, with no clock of its own, so the same events always give
//! the same decisions. A [`Tape`] keeps the events of a run.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::topology::Error;

/// The rules for one service, from the policy file.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    /// The first of these with a valid request holds the actuator.
    pub precedence: Vec<String>,
    /// How long a request counts after it arrived.
    pub valid_ms: u64,
    /// How often the actuator takes a setpoint.
    pub cycle_ms: u64,
    pub otherwise: Otherwise,
    /// What the others do when the actuator's own controller is gone.
    #[serde(default)]
    pub if_lost: Option<IfLost>,
}

/// Nobody can ask for the actuator any more.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IfLost {
    /// The unit that says so.
    pub noticed_by: String,
    /// After this long without an answer.
    pub after_ms: u64,
    pub mode: String,
}

/// What happens when nobody asks.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Otherwise {
    pub mode: String,
    pub setpoint: f64,
}

pub type Policy = BTreeMap<String, Rule>;

/// How old one input of a decision was, in nanoseconds, by three measures.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Input {
    pub service: String,
    /// By the clocks of the two nodes, which may disagree.
    pub claimed_ns: i64,
    /// At most this, by no clock but each node's own stopwatch.
    pub bounded_ns: u64,
    pub true_ns: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    /// The arbiter's node was turned on, and knows of no request.
    Started,
    Asked {
        unit: String,
        setpoint: f64,
        inputs: Vec<Input>,
    },
    /// The actuator takes a setpoint.
    Cycle,
}

/// A setpoint that reached the actuator and differs from the one before.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Applied {
    /// The unit that holds the actuator, or the mode it fell back to.
    pub holder: Result<String, String>,
    pub setpoint: f64,
    /// Everyone with a valid request, in order of precedence.
    pub asking: Vec<String>,
    /// On a change of holder: how long the new one was entitled to the
    /// actuator before its setpoint was applied.
    pub handover_ns: Option<u64>,
    pub inputs: Vec<Input>,
}

struct Ask {
    /// When this unit started to ask without a break.
    since_ns: u64,
    until_ns: u64,
    setpoint: f64,
    inputs: Vec<Input>,
}

pub struct Arbiter {
    rule: Rule,
    asks: BTreeMap<String, Ask>,
    applied: Option<(Result<String, String>, f64)>,
}

impl Arbiter {
    pub fn new(rule: Rule) -> Self {
        Self {
            rule,
            asks: BTreeMap::new(),
            applied: None,
        }
    }

    pub fn may_ask(&self, unit: &str) -> bool {
        self.rule.precedence.iter().any(|u| u == unit)
    }

    /// Take the next event. Times never go back.
    pub fn step(&mut self, at_ns: u64, event: &Event) -> Option<Applied> {
        match event {
            Event::Started => {
                self.asks.clear();
                self.applied = None;
                None
            }
            Event::Asked {
                unit,
                setpoint,
                inputs,
            } => {
                let before = self.asks.get(unit).filter(|ask| ask.until_ns > at_ns);
                let ask = Ask {
                    since_ns: before.map_or(at_ns, |ask| ask.since_ns),
                    until_ns: at_ns + self.rule.valid_ms * 1_000_000,
                    setpoint: *setpoint,
                    inputs: inputs.clone(),
                };
                self.asks.insert(unit.clone(), ask);
                None
            }
            Event::Cycle => self.apply(at_ns),
        }
    }

    fn apply(&mut self, at_ns: u64) -> Option<Applied> {
        let valid = |unit: &&String| self.asks.get(*unit).is_some_and(|a| a.until_ns > at_ns);
        let asking: Vec<_> = (self.rule.precedence.iter().filter(valid))
            .cloned()
            .collect();
        let (holder, setpoint) = match asking.first() {
            Some(unit) => (Ok(unit.clone()), self.asks[unit].setpoint),
            None => (
                Err(self.rule.otherwise.mode.clone()),
                self.rule.otherwise.setpoint,
            ),
        };
        let now = Some((holder.clone(), setpoint));
        if self.applied == now {
            return None;
        }
        let before = std::mem::replace(&mut self.applied, now).map(|(holder, _)| holder);
        // Entitled since it asked, or since the last one above it stopped.
        let rank = |unit: &String| self.rule.precedence.iter().position(|u| u == unit);
        let own = holder.as_ref().ok();
        let above = (self.asks.iter())
            .filter(|(unit, _)| own.is_none_or(|own| rank(unit) < rank(own)))
            .map(|(_, ask)| ask.until_ns);
        let since = own.map(|own| self.asks[own].since_ns);
        let entitled = above.chain(since).max();
        let changed = before.is_some_and(|before| before != holder);
        Some(Applied {
            inputs: own.map_or_else(Vec::new, |own| self.asks[own].inputs.clone()),
            handover_ns: entitled
                .filter(|_| changed)
                .map(|t| at_ns.saturating_sub(t)),
            holder,
            setpoint,
            asking,
        })
    }
}

/// One line of a tape: an event at the arbiter of `service`, and what it did.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Line {
    pub at_ns: u64,
    pub service: String,
    pub event: Event,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub applied: Option<Applied>,
}

/// What every arbiter of a run was given, in order.
#[derive(Clone, Debug, Default)]
pub struct Tape {
    pub seed: u64,
    /// Of the policy file.
    pub policy: String,
    pub lines: Vec<Line>,
}

#[derive(Serialize, Deserialize)]
struct Header {
    seed: u64,
    policy: String,
}

impl Tape {
    pub fn to_json_lines(&self) -> Result<String, Error> {
        let mut text = serde_json::to_string(&Header {
            seed: self.seed,
            policy: self.policy.clone(),
        })?;
        for line in &self.lines {
            text.push('\n');
            text.push_str(&serde_json::to_string(line)?);
        }
        text.push('\n');
        Ok(text)
    }

    pub fn from_json_lines(text: &str) -> Result<Self, Error> {
        let mut lines = text.lines();
        let header: Header = serde_json::from_str(lines.next().ok_or("an empty tape")?)?;
        Ok(Self {
            seed: header.seed,
            policy: header.policy,
            lines: lines.map(serde_json::from_str).collect::<Result<_, _>>()?,
        })
    }

    /// Decide everything on the tape again. The result is the same tape, byte
    /// for byte, if the rules are the ones it was made with.
    pub fn replay(&self, policy_file: &str) -> Result<Self, Error> {
        if self.policy != fingerprint(policy_file) {
            return Err("the tape was made with other rules".into());
        }
        let rules: Policy = serde_json::from_str(policy_file)?;
        let mut arbiters: BTreeMap<_, _> = (rules.into_iter())
            .map(|(service, rule)| (service, Arbiter::new(rule)))
            .collect();
        let mut again = self.clone();
        for line in &mut again.lines {
            let arbiter = arbiters.get_mut(&line.service);
            let arbiter = arbiter.ok_or_else(|| format!("no rule for {}", line.service))?;
            line.applied = arbiter.step(line.at_ns, &line.event);
        }
        Ok(again)
    }
}

/// FNV-1a. It tells two policy files apart; it is no protection.
pub fn fingerprint(text: &str) -> String {
    let hash = text.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    format!("{hash:016x}")
}
