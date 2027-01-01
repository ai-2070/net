// SPDX-License-Identifier: MIT OR Apache-2.0
//! A scope as it is written in JSON, and the checks that do not depend on a
//! parent. What a scope means is in `scope_rules.rs`.

use serde::{Deserialize, Serialize};

use crate::contract::{self, Code, INTEGER_LIMIT};
pub use crate::scope_rules::{Scope, Target, CALL, DELEGATE, MAX_CHAIN, OFFER, QUERY};

/// The most targets in a scope.
pub const MAX_TARGETS: usize = 32;
/// The most hosts in a scope.
pub const MAX_HOSTS: usize = 16;

/// What a credential may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verb {
    /// Invoke.
    Call,
    /// Ask whether it can be invoked.
    Query,
    /// Register, renew and withdraw.
    Offer,
    /// Make narrower credentials.
    Delegate,
}

impl Verb {
    /// Its bit in [`Scope::verbs`].
    pub const fn bit(self) -> u8 {
        match self {
            Self::Call => CALL,
            Self::Query => QUERY,
            Self::Offer => OFFER,
            Self::Delegate => DELEGATE,
        }
    }
}

const VERBS: [Verb; 4] = [Verb::Call, Verb::Query, Verb::Offer, Verb::Delegate];

/// One capability, or all that start the same.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CapabilityDoc {
    /// A whole name.
    Exact(String),
    /// The start of a name.
    Prefix(String),
}

/// Capabilities of one organization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetDoc {
    /// The organization.
    pub organization: String,
    /// Which of its capabilities.
    pub capability: CapabilityDoc,
}

/// A scope in JSON.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeDoc {
    /// What it may do.
    pub verbs: Vec<Verb>,
    /// To what.
    pub targets: Vec<TargetDoc>,
    /// Where an endpoint may be. Only with [`Verb::Offer`].
    #[serde(default)]
    pub hosts: Vec<String>,
    /// Unix milliseconds.
    pub expires_at: u64,
    /// Requests in one minute.
    pub calls_per_minute: u32,
    /// Requests at once.
    pub max_active: u32,
}

/// Whether `text` is a DNS name as an endpoint has to have it: lower case, at
/// least two labels, and not an address.
pub fn is_host(text: &str) -> bool {
    let label = |l: &str| {
        !l.is_empty()
            && l.len() <= 63
            && !l.starts_with('-')
            && !l.ends_with('-')
            && l.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    text.len() <= 253
        && text.contains('.')
        && text.split('.').all(label)
        // The last label of a name is never a number. One that is makes an address.
        && !text
            .rsplit('.')
            .next()
            .is_some_and(|last| last.bytes().all(|b| b.is_ascii_digit()) || last.starts_with("0x"))
}

impl ScopeDoc {
    /// Check it by itself and turn it into the form the rules are about.
    pub fn check(&self) -> Result<Scope, Code> {
        let mut verbs = 0u8;
        for verb in &self.verbs {
            if verbs & verb.bit() != 0 {
                return Err(Code::Malformed);
            }
            verbs |= verb.bit();
        }
        if verbs == 0
            || self.targets.is_empty()
            || self.targets.len() > MAX_TARGETS
            || self.hosts.len() > MAX_HOSTS
            || (verbs & OFFER == 0 && !self.hosts.is_empty())
            || self.expires_at >= INTEGER_LIMIT
            || !self.hosts.iter().all(|h| is_host(h))
        {
            return Err(Code::Malformed);
        }
        let targets = self
            .targets
            .iter()
            .map(|target| {
                let organization = contract::key(&target.organization)?;
                let (exact, text) = match &target.capability {
                    CapabilityDoc::Exact(name) => (true, contract::capability(name.clone())?),
                    CapabilityDoc::Prefix(text) => {
                        // What a name can start with: a name's letters, up to its length.
                        let end = if text.len() < 128 { "0" } else { "" };
                        contract::capability(format!("{text}{end}"))?;
                        if text.is_empty() {
                            return Err(Code::Malformed);
                        }
                        (false, text.clone())
                    }
                };
                Ok(Target {
                    organization,
                    exact,
                    text: text.into_bytes(),
                })
            })
            .collect::<Result<Vec<_>, Code>>()?;
        Ok(Scope {
            verbs,
            targets,
            hosts: self.hosts.iter().map(|h| h.clone().into_bytes()).collect(),
            expires_at: self.expires_at,
            calls_per_minute: self.calls_per_minute,
            max_active: self.max_active,
        })
    }

    /// The JSON form of a checked scope.
    pub fn of(scope: &Scope) -> Self {
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        Self {
            verbs: VERBS
                .into_iter()
                .filter(|v| scope.verbs & v.bit() != 0)
                .collect(),
            targets: scope
                .targets
                .iter()
                .map(|t| TargetDoc {
                    organization: hex::encode(t.organization),
                    capability: if t.exact {
                        CapabilityDoc::Exact(text(&t.text))
                    } else {
                        CapabilityDoc::Prefix(text(&t.text))
                    },
                })
                .collect(),
            hosts: scope.hosts.iter().map(|h| text(h)).collect(),
            expires_at: scope.expires_at,
            calls_per_minute: scope.calls_per_minute,
            max_active: scope.max_active,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn doc() -> ScopeDoc {
        ScopeDoc {
            verbs: vec![Verb::Call, Verb::Delegate],
            targets: vec![TargetDoc {
                organization: "ab".repeat(32),
                capability: CapabilityDoc::Prefix("orders.".into()),
            }],
            hosts: vec![],
            expires_at: 1_000_000,
            calls_per_minute: 10,
            max_active: 2,
        }
    }

    #[test]
    fn a_prefix_may_be_as_long_as_a_name() {
        let read = |text: String| {
            let mut doc = doc();
            doc.targets[0].capability = CapabilityDoc::Prefix(text);
            doc.check().is_ok()
        };
        assert!(read("a".repeat(128)) && read("a".repeat(126) + "."));
        // No name of 128 characters ends like that, so none starts with it.
        assert!(!read("a".repeat(127) + ".") && !read("a".repeat(129)));
    }

    #[test]
    fn a_scope_survives_the_round_trip() {
        let mut doc = doc();
        doc.verbs.push(Verb::Offer);
        doc.hosts.push("x.lambda-url.eu-west-1.on.aws".into());
        assert_eq!(ScopeDoc::of(&doc.check().unwrap()), {
            doc.verbs = vec![Verb::Call, Verb::Offer, Verb::Delegate];
            doc
        });
    }

    #[test]
    fn what_cannot_be_enforced_or_read_is_refused() {
        let subnet = br#"{"organization":"","capability":{"exact":"a"},"subnet":[3]}"#;
        assert!(serde_json::from_slice::<TargetDoc>(subnet).is_err());
        let bad: [&dyn Fn(&mut ScopeDoc); 9] = [
            &|d| d.verbs.clear(),
            &|d| d.verbs.push(Verb::Call),
            &|d| d.targets.clear(),
            &|d| d.targets = vec![d.targets[0].clone(); MAX_TARGETS + 1],
            &|d| d.targets[0].capability = CapabilityDoc::Prefix(String::new()),
            &|d| d.targets[0].capability = CapabilityDoc::Prefix("*".into()),
            &|d| d.targets[0].capability = CapabilityDoc::Exact("orders.".into()),
            &|d| d.hosts.push("a.example".into()),
            &|d| d.expires_at = INTEGER_LIMIT,
        ];
        for (i, edit) in bad.iter().enumerate() {
            let mut doc = doc();
            edit(&mut doc);
            assert_eq!(doc.check().unwrap_err(), Code::Malformed, "case {i}");
        }
    }

    #[test]
    fn a_host_is_a_name_and_not_an_address() {
        for good in ["a.example", "x-1.eu-west-1.on.aws", "xn--e1afmkfd.example"] {
            assert!(is_host(good), "{good}");
        }
        for bad in [
            "",
            "localhost",
            "A.example",
            "a..example",
            ".example",
            "a.example.",
            "-a.example",
            "127.0.0.1",
            "1.2",
            "0x7f.0x1",
            "[::1]",
            "a.example:443",
            "a_b.example",
            "u@a.example",
        ] {
            assert!(!is_host(bad), "{bad}");
        }
    }
}
