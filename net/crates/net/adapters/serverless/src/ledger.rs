// SPDX-License-Identifier: MIT OR Apache-2.0
//! Every credential the forward knows, and what each has used.
//!
//! They form one tree. A root is a deployment's workload credential or a token
//! that the operator issued. Every other one was delegated, is made here, and
//! names its parent. Whoever presents one is checked from it up to its root each
//! time, and every credential on that way is charged.
//!
//! What is checked and charged is decided by `scope_rules.rs` and
//! `quota_rules.rs`, about which `proofs/bearer` proves what its README lists.
//! This module finds the chain, holds the lock and reads the clock.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use base64::prelude::{Engine as _, BASE64_URL_SAFE_NO_PAD};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::contract::{self, Code};
use crate::quota_rules::Meters;
use crate::scope::{Scope, ScopeDoc, Verb, CALL, DELEGATE, MAX_CHAIN, QUERY};
use crate::scope_rules::{check_chain, narrow, Credential};

/// Changes to its registrations that a deployment may ask for in one minute: enough to
/// renew each of them more than once.
pub const UPKEEP_PER_MINUTE: u32 = 256;
/// The longest a bearer token may live.
pub const MAX_TOKEN_MS: u64 = 24 * 60 * 60 * 1000;
/// The most live tokens.
pub const MAX_TOKENS: usize = 10_000;
/// The most live tokens made from one root, so that no holder of one that may
/// delegate takes the room of all others.
pub const MAX_TOKENS_OF_ONE: usize = 2_500;
const TOKEN_PREFIX: &str = "nsb1.";

/// Hash of a credential: the only form in which one is stored or logged.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct CredentialId(pub [u8; 32]);

impl std::fmt::Display for CredentialId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&hex::encode(self.0))
    }
}

impl std::fmt::Debug for CredentialId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CredentialId({self})")
    }
}

/// A bearer token, shown once to whoever asked for it. It does not print itself.
pub struct Secret(String);

impl Secret {
    /// The token, to be given to its holder.
    pub fn reveal(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// Who a credential lets somebody act as.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActsAs {
    /// The deployment with this label.
    Deployment(String),
    /// The identity that all simple callers share.
    Shared,
}

/// What a request needs its credential to allow.
#[derive(Clone, Copy, Debug)]
pub enum Need<'a> {
    /// A verb on a capability.
    On {
        /// The verb.
        verb: Verb,
        /// Whose capability.
        organization: &'a [u8; 32],
        /// Its name.
        capability: &'a str,
    },
    /// To make a narrower one.
    Delegate,
}

struct Entry {
    credential: Credential,
    meter: usize,
    /// What a deployment's registrations are charged to, next to nobody else. Its
    /// other meter is for everybody who calls with its credential or with a token made
    /// from it, and they must not be able to let a lease run out.
    upkeep: Option<usize>,
    acts_as: ActsAs,
}

struct Inner {
    forward: [u8; 32],
    organization: [u8; 32],
    entries: HashMap<[u8; 32], Entry>,
    meters: Meters,
    started: Instant,
    /// Tokens whose root is not here, such as that of a deployment that could not be
    /// hosted at this start. They let nobody in, and are kept for when it is back.
    waiting: Vec<TokenRecord>,
}

/// A token as it is kept on disk. Counters are not: a restart refills them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRecord {
    /// Hash of the token.
    pub id: String,
    /// The credential it was delegated from, or none if the operator issued it.
    pub parent: Option<String>,
    /// Whether it was revoked.
    pub revoked: bool,
    /// What it allows.
    pub scope: ScopeDoc,
}

/// The credentials of one forward.
#[derive(Clone)]
pub struct Ledger(Arc<Mutex<Inner>>);

/// A request that was let in. It counts as running until this is dropped.
pub struct Permit {
    ledger: Ledger,
    meter: usize,
    /// The credential that was presented.
    pub credential: CredentialId,
    /// The root of its chain.
    pub root: CredentialId,
    /// Who it acts as.
    pub acts_as: ActsAs,
}

impl Drop for Permit {
    fn drop(&mut self) {
        // The meter cannot have gone: one with a running request is not removed,
        // and neither are those above it.
        self.ledger.0.lock().meters.release(self.meter);
    }
}

impl std::fmt::Debug for Permit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Permit")
            .field("credential", &self.credential)
            .field("root", &self.root)
            .field("acts_as", &self.acts_as)
            .finish()
    }
}

/// The hash under which a token is kept.
pub fn token_id(token: &str) -> CredentialId {
    CredentialId(Sha256::digest(token.as_bytes()).into())
}

/// The hash under which a deployment's workload key is kept.
pub fn workload_id(key: &[u8; 32]) -> CredentialId {
    let mut hash = Sha256::new();
    hash.update(b"net-serverless-workload-v1");
    hash.update(key);
    CredentialId(hash.finalize().into())
}

impl Inner {
    /// The chain that ends with `id`, root first, or nothing if a link is missing.
    fn chain(&self, id: &[u8; 32]) -> Option<Vec<Credential>> {
        let mut chain = Vec::new();
        let mut next = Some(*id);
        while let Some(id) = next {
            // One more than is allowed is enough for the check to refuse it.
            if chain.len() > MAX_CHAIN {
                break;
            }
            let credential = &self.entries.get(&id)?.credential;
            next = credential.parent;
            chain.push(credential.clone());
        }
        chain.reverse();
        Some(chain)
    }

    fn insert(&mut self, credential: Credential, acts_as: ActsAs) -> Result<(), Code> {
        let above = match &credential.parent {
            None => None,
            Some(parent) => Some(self.entries.get(parent).ok_or(Code::Unauthenticated)?.meter),
        };
        let (calls, active) = (
            credential.scope.calls_per_minute,
            credential.scope.max_active,
        );
        let meter = self
            .meters
            .add(above, calls, active)
            .ok_or(Code::Unauthenticated)?;
        let upkeep = match acts_as {
            ActsAs::Shared => None,
            ActsAs::Deployment(_) => {
                let at_once = crate::forward::MAX_ACTIVE_PER_DEPLOYMENT;
                self.meters.add(None, UPKEEP_PER_MINUTE, at_once)
            }
        };
        let entry = Entry {
            credential,
            meter,
            upkeep,
            acts_as,
        };
        self.entries.insert(entry.credential.id, entry);
        Ok(())
    }

    /// The root of `id`, and whether everything from `id` up to it is good.
    fn standing(&self, id: &[u8; 32], now: u64) -> Option<([u8; 32], bool)> {
        let (mut at, mut good) = (*id, true);
        loop {
            let credential = &self.entries.get(&at)?.credential;
            good &= !credential.revoked && now < credential.scope.expires_at;
            match credential.parent {
                Some(parent) => at = parent,
                None => return Some((at, good)),
            }
        }
    }

    /// How many tokens were made from `root`.
    fn made_from(&self, root: &[u8; 32], now: u64) -> usize {
        self.entries
            .keys()
            .filter(|id| *id != root)
            .filter(|id| self.standing(id, now).is_some_and(|(r, _)| r == *root))
            .count()
    }

    /// Forget tokens that are good for nothing any more, as they have run out or were
    /// revoked, or one above them was. One that still has something below it or
    /// running stays until that is gone.
    fn prune(&mut self, now: u64) {
        self.waiting
            .retain(|t| !t.revoked && now < t.scope.expires_at);
        loop {
            let over: Vec<[u8; 32]> = self
                .entries
                .values()
                .filter(|e| e.acts_as == ActsAs::Shared)
                .map(|e| e.credential.id)
                .filter(|id| self.standing(id, now).is_none_or(|(_, good)| !good))
                .collect();
            let before = self.entries.len();
            for id in over {
                let Some(meter) = self.entries.get(&id).map(|e| e.meter) else {
                    continue;
                };
                if self.meters.remove(meter) {
                    self.entries.remove(&id);
                }
            }
            // A parent can go once its last child has.
            if self.entries.len() == before {
                return;
            }
        }
    }

    fn tokens(&self) -> usize {
        self.entries
            .values()
            .filter(|e| e.acts_as == ActsAs::Shared)
            .count()
            + self.waiting.len()
    }

    /// A bearer token acts as the shared identity, so it has to stay within what
    /// that one may do: no registration, and our own organization only.
    fn check_bearer(&self, scope: &Scope, now: u64) -> Result<(), Code> {
        let ours = |t: &crate::scope::Target| t.organization == self.organization;
        if scope.verbs & !(CALL | QUERY | DELEGATE) != 0 || !scope.targets.iter().all(ours) {
            return Err(Code::Scope);
        }
        if scope.expires_at <= now || scope.expires_at - now > MAX_TOKEN_MS {
            return Err(Code::Malformed);
        }
        Ok(())
    }

    /// A new token, made from `root` if it is not one itself.
    fn new_token(&mut self, root: Option<&[u8; 32]>, now: u64) -> Result<(Secret, [u8; 32]), Code> {
        let full = |inner: &Self| {
            inner.tokens() >= MAX_TOKENS
                || root.is_some_and(|r| inner.made_from(r, now) >= MAX_TOKENS_OF_ONE)
        };
        if full(self) {
            self.prune(now);
            if full(self) {
                return Err(Code::TooMany);
            }
        }
        let mut random = [0u8; 32];
        getrandom::fill(&mut random).map_err(|_| Code::Busy)?;
        let token = format!(
            "{TOKEN_PREFIX}{}.{}",
            BASE64_URL_SAFE_NO_PAD.encode(self.forward),
            BASE64_URL_SAFE_NO_PAD.encode(random)
        );
        let id = token_id(&token).0;
        Ok((Secret(token), id))
    }
}

impl Ledger {
    /// An empty ledger for the forward with this key, of this organization.
    pub fn new(forward: [u8; 32], organization: [u8; 32]) -> Self {
        Self(Arc::new(Mutex::new(Inner {
            forward,
            organization,
            entries: HashMap::new(),
            meters: Meters::new(),
            started: Instant::now(),
            waiting: Vec::new(),
        })))
    }

    /// The credential id of a token, if it is written like one and names this
    /// forward. Whether it exists is for [`Self::admit`] to say.
    pub fn read_token(&self, token: &str) -> Result<CredentialId, Code> {
        let (forward, secret) = token
            .strip_prefix(TOKEN_PREFIX)
            .and_then(|rest| rest.split_once('.'))
            .ok_or(Code::Unauthenticated)?;
        let bytes = |text: &str| BASE64_URL_SAFE_NO_PAD.decode(text).ok();
        if bytes(secret).is_none_or(|s| s.len() != 32) {
            return Err(Code::Unauthenticated);
        }
        match bytes(forward) {
            Some(f) if f == self.0.lock().forward => Ok(token_id(token)),
            Some(f) if f.len() == 32 => Err(Code::WrongForward),
            _ => Err(Code::Unauthenticated),
        }
    }

    /// Record a deployment's workload credential as a root.
    pub fn add_deployment(
        &self,
        label: &str,
        workload_key: &[u8; 32],
        scope: Scope,
    ) -> Result<CredentialId, Code> {
        let mut inner = self.0.lock();
        let id = workload_id(workload_key);
        if inner.entries.contains_key(&id.0) {
            return Err(Code::TooMany);
        }
        let credential = Credential {
            id: id.0,
            parent: None,
            issuer: inner.forward,
            revoked: false,
            scope,
        };
        inner.insert(credential, ActsAs::Deployment(label.to_string()))?;
        Ok(id)
    }

    /// Issue a root token. Only the operator can.
    pub fn issue(&self, scope: Scope, now: u64) -> Result<(Secret, CredentialId), Code> {
        let mut inner = self.0.lock();
        inner.check_bearer(&scope, now)?;
        let (secret, id) = inner.new_token(None, now)?;
        let credential = Credential {
            id,
            parent: None,
            issuer: inner.forward,
            revoked: false,
            scope,
        };
        inner.insert(credential, ActsAs::Shared)?;
        Ok((secret, CredentialId(id)))
    }

    /// Make a narrower token from `parent`. The caller holds a [`Permit`] for
    /// [`Need::Delegate`]; the whole chain is checked again all the same.
    pub fn delegate(
        &self,
        parent: &CredentialId,
        scope: Scope,
        now: u64,
    ) -> Result<(Secret, CredentialId), Code> {
        let mut inner = self.0.lock();
        let chain = inner.chain(&parent.0).ok_or(Code::Unauthenticated)?;
        check_chain(&chain, &inner.forward, now).map_err(|_| Code::Unauthenticated)?;
        if chain.len() >= MAX_CHAIN {
            return Err(Code::TooMany);
        }
        inner.check_bearer(&scope, now)?;
        let (secret, id) = inner.new_token(chain.first().map(|root| &root.id), now)?;
        let above = chain.last().ok_or(Code::Unauthenticated)?;
        let credential = narrow(above, id, scope).map_err(|_| Code::Scope)?;
        inner.insert(credential, ActsAs::Shared)?;
        Ok((secret, CredentialId(id)))
    }

    /// Revoke a credential, and with it everything that was made from it. Returns
    /// whether there was one.
    pub fn revoke(&self, id: &CredentialId) -> bool {
        let mut inner = self.0.lock();
        if let Some(entry) = inner.entries.get_mut(&id.0) {
            entry.credential.revoked = true;
            return true;
        }
        let id = id.to_string();
        match inner.waiting.iter_mut().find(|t| t.id == id) {
            Some(token) => {
                token.revoked = true;
                true
            }
            None => false,
        }
    }

    /// Whether there is such a credential. It may have run out or be revoked.
    pub fn knows(&self, id: &CredentialId) -> bool {
        self.0.lock().entries.contains_key(&id.0)
    }

    /// Whose workload credential `id` is, if it is one.
    pub fn deployment(&self, id: &CredentialId) -> Option<String> {
        match &self.0.lock().entries.get(&id.0)?.acts_as {
            ActsAs::Deployment(label) => Some(label.clone()),
            ActsAs::Shared => None,
        }
    }

    /// Let a request in: every credential from `id` up to its root has to be good,
    /// `id` has to allow what is needed, and all of them need room.
    pub fn admit(&self, id: &CredentialId, need: Need<'_>, now: u64) -> Result<Permit, Code> {
        let mut inner = self.0.lock();
        let chain = inner.chain(&id.0).ok_or(Code::Unauthenticated)?;
        check_chain(&chain, &inner.forward, now).map_err(|_| Code::Unauthenticated)?;
        let (Some(root), Some(last)) = (chain.first(), chain.last()) else {
            return Err(Code::Unauthenticated);
        };
        // No wider than any above it, as `check_chain` made sure, so the last one
        // speaks for them all.
        let allowed = match need {
            Need::On {
                verb,
                organization,
                capability,
            } => last
                .scope
                .allows(verb.bit(), organization, capability.as_bytes()),
            Need::Delegate => last.scope.verbs & DELEGATE != 0,
        };
        if !allowed {
            return Err(Code::Scope);
        }
        let root = CredentialId(root.id);
        let entry = inner.entries.get(&id.0).ok_or(Code::Unauthenticated)?;
        let acts_as = entry.acts_as.clone();
        let meter = match need {
            Need::On {
                verb: Verb::Offer, ..
            } => entry.upkeep.unwrap_or(entry.meter),
            _ => entry.meter,
        };
        let minute = inner.started.elapsed().as_secs() / 60;
        inner.meters.admit(meter, minute).map_err(|_| Code::Quota)?;
        Ok(Permit {
            ledger: self.clone(),
            meter,
            credential: *id,
            root,
            acts_as,
        })
    }

    /// Whether `id` is good now and its scope lets an endpoint for `capability` be on
    /// `host`. Asked again for each delivery, so that what was registered under a
    /// credential does not outlive it.
    pub fn allows_endpoint(
        &self,
        id: &CredentialId,
        capability: &str,
        host: &str,
        now: u64,
    ) -> bool {
        let inner = self.0.lock();
        let Some(chain) = inner.chain(&id.0) else {
            return false;
        };
        check_chain(&chain, &inner.forward, now).is_ok()
            && chain.last().is_some_and(|c| {
                c.scope.allows(
                    Verb::Offer.bit(),
                    &inner.organization,
                    capability.as_bytes(),
                ) && c.scope.allows_host(host.as_bytes())
            })
    }

    /// When `id` ends, Unix milliseconds.
    pub fn expires_at(&self, id: &CredentialId) -> Option<u64> {
        let inner = self.0.lock();
        inner
            .entries
            .get(&id.0)
            .map(|e| e.credential.scope.expires_at)
    }

    /// Every token, parents before children, for the disk.
    pub fn tokens(&self) -> Vec<TokenRecord> {
        let inner = self.0.lock();
        let mut tokens: Vec<(usize, &Credential)> = inner
            .entries
            .values()
            .filter(|e| e.acts_as == ActsAs::Shared)
            .map(|e| {
                let depth = inner.chain(&e.credential.id).map_or(0, |c| c.len());
                (depth, &e.credential)
            })
            .collect();
        tokens.sort_by_key(|(depth, c)| (*depth, c.id));
        tokens
            .into_iter()
            .map(|(_, c)| TokenRecord {
                id: hex::encode(c.id),
                parent: c.parent.map(hex::encode),
                revoked: c.revoked,
                scope: ScopeDoc::of(&c.scope),
            })
            // In the order in which they were read, which has parents first, too.
            .chain(inner.waiting.iter().cloned())
            .collect()
    }

    /// Take back what [`Self::tokens`] gave, after the deployments were added.
    /// One that has run out is left out. One whose parent is not here is good for
    /// nothing, and [`Self::tokens`] still gives it.
    pub fn restore(&self, tokens: &[TokenRecord], now: u64) -> Result<(), Code> {
        let mut inner = self.0.lock();
        for token in tokens {
            let scope = token.scope.check()?;
            let id = contract::key(&token.id)?;
            let parent = token.parent.as_deref().map(contract::key).transpose()?;
            if now >= scope.expires_at {
                continue;
            }
            if parent.is_some_and(|p| !inner.entries.contains_key(&p)) {
                inner.waiting.push(token.clone());
                continue;
            }
            let credential = Credential {
                id,
                parent,
                issuer: inner.forward,
                revoked: token.revoked,
                scope,
            };
            inner.insert(credential, ActsAs::Shared)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scope::tests::doc;
    use crate::scope::CapabilityDoc;

    const ORG: [u8; 32] = [0xab; 32];
    const NOW: u64 = 1_000;

    fn ledger() -> Ledger {
        Ledger::new([1; 32], ORG)
    }

    fn call(capability: &str) -> Need<'_> {
        Need::On {
            verb: Verb::Call,
            organization: &ORG,
            capability,
        }
    }

    fn scope(edit: impl FnOnce(&mut ScopeDoc)) -> Scope {
        let mut doc = doc();
        edit(&mut doc);
        doc.check().unwrap()
    }

    #[test]
    fn a_token_is_found_by_its_secret_and_only_here() {
        let ledger = ledger();
        let (secret, id) = ledger.issue(scope(|_| {}), NOW).unwrap();
        assert_eq!(ledger.read_token(secret.reveal()).unwrap(), id);
        assert!(!format!("{secret:?}").contains(secret.reveal()));
        let other = Ledger::new([2; 32], ORG);
        assert_eq!(
            other.read_token(secret.reveal()).unwrap_err(),
            Code::WrongForward
        );
        for bad in ["", "nsb1.", "nsb1.a.b", "nsb2.x.y", &secret.reveal()[..40]] {
            assert_eq!(ledger.read_token(bad).unwrap_err(), Code::Unauthenticated);
        }
        // Written well, and never recorded.
        let mut forged = secret.reveal().to_string();
        let last = if forged.ends_with('A') { 'E' } else { 'A' };
        forged.pop();
        forged.push(last);
        let id = ledger.read_token(&forged).unwrap();
        assert_eq!(
            ledger.admit(&id, call("orders.a"), NOW).unwrap_err(),
            Code::Unauthenticated
        );
    }

    #[test]
    fn a_token_allows_its_scope_and_no_more() {
        let ledger = ledger();
        let (_, id) = ledger.issue(scope(|_| {}), NOW).unwrap();
        assert!(ledger.admit(&id, call("orders.read"), NOW).is_ok());
        assert_eq!(
            ledger.admit(&id, call("order"), NOW).unwrap_err(),
            Code::Scope
        );
        let query = Need::On {
            verb: Verb::Query,
            organization: &ORG,
            capability: "orders.read",
        };
        assert_eq!(ledger.admit(&id, query, NOW).unwrap_err(), Code::Scope);
        let abroad = Need::On {
            verb: Verb::Call,
            organization: &[1; 32],
            capability: "orders.read",
        };
        assert_eq!(ledger.admit(&id, abroad, NOW).unwrap_err(), Code::Scope);
        let end = doc().expires_at;
        assert!(ledger.admit(&id, call("orders.read"), end - 1).is_ok());
        assert_eq!(
            ledger.admit(&id, call("orders.read"), end).unwrap_err(),
            Code::Unauthenticated
        );
    }

    #[test]
    fn a_bearer_token_cannot_offer_or_leave_the_organization() {
        let ledger = ledger();
        let offer = scope(|d| d.verbs.push(Verb::Offer));
        assert_eq!(ledger.issue(offer.clone(), NOW).unwrap_err(), Code::Scope);
        let abroad = scope(|d| d.targets[0].organization = "cd".repeat(32));
        assert_eq!(ledger.issue(abroad, NOW).unwrap_err(), Code::Scope);
        // Not from a deployment that may offer, either.
        let parent = ledger
            .add_deployment("orders", &[5; 32], offer.clone())
            .unwrap();
        assert_eq!(
            ledger.delegate(&parent, offer, NOW).unwrap_err(),
            Code::Scope
        );
        let (_, child) = ledger.delegate(&parent, scope(|_| {}), NOW).unwrap();
        let permit = ledger.admit(&child, call("orders.read"), NOW).unwrap();
        assert_eq!(permit.acts_as, ActsAs::Shared);
        assert_eq!(permit.root, parent);
    }

    #[test]
    fn a_child_is_narrower_and_dies_with_its_parent() {
        let ledger = ledger();
        let (_, root) = ledger.issue(scope(|_| {}), NOW).unwrap();
        let wider: [&dyn Fn(&mut ScopeDoc); 5] = [
            &|d| d.verbs.push(Verb::Query),
            &|d| d.targets[0].capability = CapabilityDoc::Prefix("order".into()),
            &|d| d.expires_at += 1,
            &|d| d.calls_per_minute += 1,
            &|d| d.max_active += 1,
        ];
        for (i, edit) in wider.iter().enumerate() {
            let got = ledger.delegate(&root, scope(edit), NOW);
            assert_eq!(got.unwrap_err(), Code::Scope, "case {i}");
        }
        let exact = scope(|d| {
            d.verbs = vec![Verb::Call];
            d.targets[0].capability = CapabilityDoc::Exact("orders.read".into());
        });
        let (_, child) = ledger.delegate(&root, exact.clone(), NOW).unwrap();
        // It was not given the right to go on.
        assert_eq!(
            ledger.delegate(&child, exact, NOW).unwrap_err(),
            Code::Scope
        );
        assert!(ledger.admit(&child, call("orders.read"), NOW).is_ok());
        assert!(ledger.revoke(&root));
        let got = ledger.admit(&child, call("orders.read"), NOW);
        assert_eq!(got.unwrap_err(), Code::Unauthenticated);
    }

    #[test]
    fn children_together_stop_at_their_parents_limit() {
        let ledger = ledger();
        let (_, root) = ledger.issue(scope(|_| {}), NOW).unwrap();
        let children: Vec<_> = (0..4)
            .map(|_| ledger.delegate(&root, scope(|_| {}), NOW).unwrap().1)
            .collect();
        // Two at once, whoever they are.
        let held: Vec<_> = children[..2]
            .iter()
            .map(|c| ledger.admit(c, call("orders.a"), NOW).unwrap())
            .collect();
        for id in children.iter().chain([&root]) {
            assert_eq!(
                ledger.admit(id, call("orders.a"), NOW).unwrap_err(),
                Code::Quota
            );
        }
        drop(held);
        // Ten in a minute. The refused ones were charged to nobody.
        for i in 0..8 {
            assert!(
                ledger
                    .admit(&children[i % 4], call("orders.a"), NOW)
                    .is_ok(),
                "{i}"
            );
        }
        for id in children.iter().chain([&root]) {
            assert_eq!(
                ledger.admit(id, call("orders.a"), NOW).unwrap_err(),
                Code::Quota
            );
        }
    }

    #[test]
    fn what_others_call_lets_no_lease_run_out() {
        let ledger = ledger();
        let may_offer = scope(|d| d.verbs.push(Verb::Offer));
        let workload = ledger
            .add_deployment("orders", &[5; 32], may_offer)
            .unwrap();
        let (_, child) = ledger.delegate(&workload, scope(|_| {}), NOW).unwrap();
        let held = [(); 2].map(|()| ledger.admit(&child, call("orders.a"), NOW).unwrap());
        for id in [&child, &workload] {
            let got = ledger.admit(id, call("orders.a"), NOW);
            assert_eq!(got.unwrap_err(), Code::Quota);
        }
        let offer = Need::On {
            verb: Verb::Offer,
            organization: &ORG,
            capability: "orders.a",
        };
        // And the other way round it takes nothing from them.
        for i in 0..UPKEEP_PER_MINUTE {
            assert!(ledger.admit(&workload, offer, NOW).is_ok(), "{i}");
        }
        let got = ledger.admit(&workload, offer, NOW);
        assert_eq!(got.unwrap_err(), Code::Quota);
        drop(held);
        assert!(ledger.admit(&child, call("orders.a"), NOW).is_ok());
    }

    #[test]
    fn a_chain_ends_at_its_longest() {
        let ledger = ledger();
        let (_, mut id) = ledger.issue(scope(|_| {}), NOW).unwrap();
        for _ in 1..MAX_CHAIN {
            id = ledger.delegate(&id, scope(|_| {}), NOW).unwrap().1;
        }
        assert!(ledger.admit(&id, call("orders.a"), NOW).is_ok());
        assert_eq!(
            ledger.delegate(&id, scope(|_| {}), NOW).unwrap_err(),
            Code::TooMany
        );
    }

    #[test]
    fn a_restart_keeps_tokens_and_revocations() {
        let before = ledger();
        let workload = before
            .add_deployment("orders", &[5; 32], scope(|_| {}))
            .unwrap();
        let (_, good) = before.delegate(&workload, scope(|_| {}), NOW).unwrap();
        let (_, root) = before.issue(scope(|_| {}), NOW).unwrap();
        let (_, child) = before.delegate(&root, scope(|_| {}), NOW).unwrap();
        before.revoke(&root);
        let saved = before.tokens();
        let text = serde_json::to_string(&saved).unwrap();
        let saved: Vec<TokenRecord> = serde_json::from_str(&text).unwrap();

        let after = ledger();
        after
            .add_deployment("orders", &[5; 32], scope(|_| {}))
            .unwrap();
        after.restore(&saved, NOW).unwrap();
        assert!(after.admit(&good, call("orders.a"), NOW).is_ok());
        for id in [&root, &child] {
            let got = after.admit(id, call("orders.a"), NOW);
            assert_eq!(got.unwrap_err(), Code::Unauthenticated);
        }
    }

    #[test]
    fn a_token_waits_for_its_deployment_and_is_no_good_meanwhile() {
        let before = ledger();
        let add = |ledger: &Ledger| {
            let scope = scope(|_| {});
            ledger.add_deployment("orders", &[5; 32], scope).unwrap()
        };
        let workload = add(&before);
        let (_, parent) = before.delegate(&workload, scope(|_| {}), NOW).unwrap();
        let (_, child) = before.delegate(&parent, scope(|_| {}), NOW).unwrap();
        let (_, other) = before.delegate(&workload, scope(|_| {}), NOW).unwrap();

        // It is not hosted this time. Meanwhile the tokens are written again.
        let without = ledger();
        without.restore(&before.tokens(), NOW).unwrap();
        for id in [&parent, &child, &other] {
            assert!(without.admit(id, call("orders.a"), NOW).is_err());
        }
        assert!(without.revoke(&other));
        without.issue(scope(|_| {}), NOW).unwrap();
        let saved = without.tokens();
        assert_eq!(saved.len(), 4);

        let after = ledger();
        add(&after);
        after.restore(&saved, NOW).unwrap();
        for id in [&parent, &child] {
            assert!(after.admit(id, call("orders.a"), NOW).is_ok());
        }
        assert!(after.admit(&other, call("orders.a"), NOW).is_err());

        // One that could not be read when it is needed is not kept until then.
        let mut bad = saved.clone();
        bad.last_mut().unwrap().id.pop();
        assert_eq!(ledger().restore(&bad, NOW), Err(Code::Malformed));

        // Not for longer than they live.
        without.0.lock().prune(doc().expires_at);
        assert!(without.tokens().is_empty());
    }

    #[test]
    fn revoked_tokens_make_room_with_everything_made_from_them() {
        let ledger = ledger();
        let (_, root) = ledger.issue(scope(|_| {}), NOW).unwrap();
        let (_, child) = ledger.delegate(&root, scope(|_| {}), NOW).unwrap();
        let (_, other) = ledger.issue(scope(|_| {}), NOW).unwrap();
        ledger.revoke(&root);
        ledger.0.lock().prune(NOW);
        let inner = ledger.0.lock();
        assert!(!inner.entries.contains_key(&root.0) && !inner.entries.contains_key(&child.0));
        assert!(inner.entries.contains_key(&other.0));
    }

    #[test]
    fn nobody_takes_the_room_of_all_others() {
        let ledger = ledger();
        let workload = ledger
            .add_deployment("orders", &[5; 32], scope(|_| {}))
            .unwrap();
        let (_, first) = ledger.delegate(&workload, scope(|_| {}), NOW).unwrap();
        // Also not by way of another that it made.
        for i in 1..MAX_TOKENS_OF_ONE {
            let parent = if i % 2 == 0 { &workload } else { &first };
            ledger.delegate(parent, scope(|_| {}), NOW).unwrap();
        }
        for parent in [&workload, &first] {
            let got = ledger.delegate(parent, scope(|_| {}), NOW);
            assert_eq!(got.unwrap_err(), Code::TooMany);
        }
        let (_, other) = ledger.issue(scope(|_| {}), NOW).unwrap();
        ledger.delegate(&other, scope(|_| {}), NOW).unwrap();
        ledger.revoke(&first);
        ledger.delegate(&workload, scope(|_| {}), NOW).unwrap();
    }

    #[test]
    fn tokens_that_ran_out_make_room_and_live_ones_do_not() {
        let ledger = ledger();
        let (_, root) = ledger.issue(scope(|_| {}), NOW).unwrap();
        let (_, child) = ledger.delegate(&root, scope(|_| {}), NOW).unwrap();
        let (_, long) = ledger.issue(scope(|d| d.expires_at += 1), NOW).unwrap();
        ledger.0.lock().prune(doc().expires_at);
        let inner = ledger.0.lock();
        assert!(!inner.entries.contains_key(&root.0) && !inner.entries.contains_key(&child.0));
        assert!(inner.entries.contains_key(&long.0));
    }
}
