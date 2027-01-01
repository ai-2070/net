// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the deployments offer. A registration is a lease: it ends by itself unless
//! it is renewed, and each one has a generation, so that a message that comes late
//! cannot bring back what was replaced or has ended.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::contract::{Access, Code};

/// The most registrations of one deployment, ended ones included.
pub const MAX_REGISTRATIONS: usize = 64;

/// What is offered while a registration stands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Live {
    /// Where the function is.
    pub endpoint: String,
    /// Who may call it.
    pub access: Access,
    /// When it ends, Unix milliseconds.
    pub lease_until: u64,
}

/// One capability of one deployment, now or in the past.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    /// The deployment.
    pub deployment: String,
    /// The capability.
    pub capability: String,
    /// How many there have been.
    pub generation: u64,
    /// The offer, or none once it has ended.
    pub live: Option<Live>,
}

/// A refusal, with the generation to name instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused {
    /// Why.
    pub code: Code,
    /// The newest generation, with [`Code::StaleGeneration`].
    pub current: Option<u64>,
}

impl From<Code> for Refused {
    fn from(code: Code) -> Self {
        Self {
            code,
            current: None,
        }
    }
}

type Key = (String, String);

/// Every registration of a forward.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Registry {
    entries: BTreeMap<Key, Registration>,
}

fn key(deployment: &str, capability: &str) -> Key {
    (deployment.to_string(), capability.to_string())
}

impl Registry {
    /// What was written down.
    pub fn restore(list: Vec<Registration>) -> Self {
        let entries = list
            .into_iter()
            .map(|r| (key(&r.deployment, &r.capability), r))
            .collect();
        Self { entries }
    }

    /// To be written down.
    pub fn list(&self) -> Vec<Registration> {
        self.entries.values().cloned().collect()
    }

    fn check(entry: &Registration, generation: u64) -> Result<(), Refused> {
        if entry.generation == generation {
            return Ok(());
        }
        Err(Refused {
            code: Code::StaleGeneration,
            current: Some(entry.generation),
        })
    }

    /// Offer a capability in place of generation `replaces`, `0` for none. Returns
    /// the new generation.
    pub fn put(
        &mut self,
        deployment: &str,
        capability: &str,
        replaces: u64,
        live: Live,
    ) -> Result<u64, Refused> {
        let key = key(deployment, capability);
        if let Some(entry) = self.entries.get_mut(&key) {
            Self::check(entry, replaces)?;
            entry.generation += 1;
            entry.live = Some(live);
            return Ok(entry.generation);
        }
        if replaces != 0 {
            return Err(Refused {
                code: Code::StaleGeneration,
                current: Some(0),
            });
        }
        let count = self.entries.keys().filter(|(d, _)| d == deployment).count();
        if count >= MAX_REGISTRATIONS {
            return Err(Code::TooMany.into());
        }
        self.entries.insert(
            key,
            Registration {
                deployment: deployment.to_string(),
                capability: capability.to_string(),
                generation: 1,
                live: Some(live),
            },
        );
        Ok(1)
    }

    fn current(
        &mut self,
        deployment: &str,
        capability: &str,
        generation: u64,
        now: u64,
    ) -> Result<&mut Registration, Refused> {
        let entry = self
            .entries
            .get_mut(&key(deployment, capability))
            .ok_or(Code::NotFound)?;
        Self::check(entry, generation)?;
        if entry.live.as_ref().is_none_or(|l| now >= l.lease_until) {
            return Err(Refused {
                code: Code::StaleGeneration,
                current: Some(generation),
            });
        }
        Ok(entry)
    }

    /// Move the end of a registration that stands.
    pub fn renew(
        &mut self,
        deployment: &str,
        capability: &str,
        generation: u64,
        lease_until: u64,
        now: u64,
    ) -> Result<(), Refused> {
        let entry = self.current(deployment, capability, generation, now)?;
        if let Some(live) = &mut entry.live {
            live.lease_until = lease_until;
        }
        Ok(())
    }

    /// End a registration that stands.
    pub fn withdraw(
        &mut self,
        deployment: &str,
        capability: &str,
        generation: u64,
        now: u64,
    ) -> Result<(), Refused> {
        self.current(deployment, capability, generation, now)?.live = None;
        Ok(())
    }

    /// End everything whose lease is over and everything of a deployment that `gone`
    /// names. Returns what ended.
    pub fn end(&mut self, now: u64, gone: impl Fn(&str) -> bool) -> Vec<(String, String)> {
        let mut ended = Vec::new();
        for (key, entry) in &mut self.entries {
            let over = entry.live.as_ref().is_some_and(|l| now >= l.lease_until);
            if over || (entry.live.is_some() && gone(&entry.deployment)) {
                entry.live = None;
                ended.push(key.clone());
            }
        }
        ended
    }

    /// The offer under exactly this generation, if it stands.
    pub fn live(
        &self,
        deployment: &str,
        capability: &str,
        generation: u64,
        now: u64,
    ) -> Option<&Live> {
        self.entries
            .get(&key(deployment, capability))
            .filter(|r| r.generation == generation)?
            .live
            .as_ref()
            .filter(|l| now < l.lease_until)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn live(until: u64) -> Live {
        Live {
            endpoint: "https://a.example/".into(),
            access: Access::SameOrg,
            lease_until: until,
        }
    }

    fn stale(current: u64) -> Refused {
        Refused {
            code: Code::StaleGeneration,
            current: Some(current),
        }
    }

    #[test]
    fn a_late_message_changes_nothing() {
        let mut r = Registry::default();
        assert_eq!(r.put("a", "x", 3, live(100)), Err(stale(0)));
        assert_eq!(r.put("a", "x", 0, live(100)), Ok(1));
        assert_eq!(r.put("a", "x", 0, live(100)), Err(stale(1)));
        assert_eq!(r.put("a", "x", 1, live(200)), Ok(2));
        let before = r.clone();
        assert_eq!(r.renew("a", "x", 1, 999, 0), Err(stale(2)));
        assert_eq!(r.withdraw("a", "x", 1, 0), Err(stale(2)));
        assert_eq!(r, before);
        assert!(r.live("a", "x", 1, 0).is_none() && r.live("a", "x", 2, 0).is_some());
    }

    #[test]
    fn what_has_ended_is_not_renewed_but_replaced() {
        let mut r = Registry::default();
        r.put("a", "x", 0, live(100)).unwrap();
        assert_eq!(r.renew("a", "x", 1, 150, 99), Ok(()));
        // Over, and nobody has swept yet.
        assert!(r.live("a", "x", 1, 150).is_none());
        assert_eq!(r.renew("a", "x", 1, 300, 150), Err(stale(1)));
        assert_eq!(r.end(150, |_| false), [("a".into(), "x".into())]);
        assert_eq!(r.end(150, |_| false), []);
        assert_eq!(r.renew("a", "x", 1, 300, 0), Err(stale(1)));
        assert_eq!(r.put("a", "x", 0, live(300)), Err(stale(1)));
        assert_eq!(r.put("a", "x", 1, live(300)), Ok(2));
        r.withdraw("a", "x", 2, 200).unwrap();
        assert_eq!(r.withdraw("a", "x", 2, 200), Err(stale(2)));
        assert_eq!(r.renew("b", "x", 1, 1, 0), Err(Code::NotFound.into()));
        assert_eq!(Registry::restore(r.list()), r);
    }

    #[test]
    fn ended_ones_count_and_each_deployment_has_its_own() {
        let mut r = Registry::default();
        for i in 0..MAX_REGISTRATIONS {
            r.put("a", &format!("x{i}"), 0, live(1)).unwrap();
        }
        r.end(1, |_| false);
        assert_eq!(
            r.put("a", "one-more", 0, live(9)),
            Err(Code::TooMany.into())
        );
        assert_eq!(r.put("a", "x0", 1, live(9)), Ok(2));
        assert_eq!(r.put("b", "x0", 0, live(9)), Ok(1));
        assert_eq!(r.end(1, |d| d == "b"), [("b".into(), "x0".into())]);
    }
}
