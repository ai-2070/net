// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a credential allows, when one is narrower than another, and when a
//! chain of them is good: no clock, no storage, no randomness.
//!
//! `net/crates/net/proofs/bearer` compiles this file and proves what its README
//! lists. The contracts, `cfg_attr(verus_only, ..)`, are for Verus alone: no
//! other build sees them.

#[cfg(verus_only)]
use crate::scope::*;
#[cfg(verus_only)]
use vstd::prelude::*;

/// Invoke a capability.
#[cfg_attr(verus_only, verus_verify)]
pub const CALL: u8 = 1;
/// Ask whether a capability can be reached.
#[cfg_attr(verus_only, verus_verify)]
pub const QUERY: u8 = 2;
/// Register, renew and withdraw a capability.
#[cfg_attr(verus_only, verus_verify)]
pub const OFFER: u8 = 4;
/// Make narrower credentials.
#[cfg_attr(verus_only, verus_verify)]
pub const DELEGATE: u8 = 8;

/// The longest chain from a root to the credential that is presented.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_CHAIN: usize = 8;

/// Capabilities of one organization: one by name, or all that start with `text`.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    /// The organization that provides them.
    pub organization: [u8; 32],
    /// Whether `text` is a whole name, and not a prefix.
    pub exact: bool,
    /// The name or the prefix.
    pub text: Vec<u8>,
}

/// What a credential allows, for how long and how much.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope {
    /// Bits of [`CALL`], [`QUERY`], [`OFFER`] and [`DELEGATE`].
    pub verbs: u8,
    /// The capabilities it is about.
    pub targets: Vec<Target>,
    /// The hosts an endpoint may be on.
    pub hosts: Vec<Vec<u8>>,
    /// The first moment it is no longer good.
    pub expires_at: u64,
    /// The most requests in one minute.
    pub calls_per_minute: u32,
    /// The most requests at once.
    pub max_active: u32,
}

/// One credential as the forward recorded it.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credential {
    /// Hash of the secret, or of the workload key.
    pub id: [u8; 32],
    /// The credential it was made from. A root has none.
    pub parent: Option<[u8; 32]>,
    /// Who made it, if it is a root.
    pub issuer: [u8; 32],
    /// Whether it was revoked.
    pub revoked: bool,
    /// What it allows.
    pub scope: Scope,
}

/// Why a chain is not good.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// There is no credential, or there are too many.
    Length,
    /// The root is not from this forward's operator.
    Issuer,
    /// A credential does not name the one before it as its parent.
    Parent,
    /// A parent may not delegate.
    Delegate,
    /// A child is wider than its parent.
    Wider,
    /// One has run out.
    Expired,
    /// One was revoked.
    Revoked,
}

/// Whether `text` starts with `prefix`.
#[cfg_attr(verus_only, verus_spec(r => ensures r == prefix@.is_prefix_of(text@)))]
fn starts_with(text: &[u8], prefix: &[u8]) -> bool {
    if prefix.len() > text.len() {
        return false;
    }
    let mut i = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= prefix@.len() <= text@.len(),
            forall|k: int| 0 <= k < i ==> prefix@[k] == text@[k],
        decreases prefix@.len() - i,
    ))]
    while i < prefix.len() {
        if prefix[i] != text[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_only, verus_spec(r => ensures r == (a@ == b@)))]
fn same(a: &[u8], b: &[u8]) -> bool {
    #[cfg(verus_only)]
    proof! { same_length_prefix(a@, b@); }
    a.len() == b.len() && starts_with(a, b)
}

/// Whether `verbs` has every bit of `verb`, which has to be at least one.
#[cfg_attr(verus_only, verus_spec(r => ensures r == carries(verbs, verb)))]
pub fn has_verb(verbs: u8, verb: u8) -> bool {
    verb != 0 && verbs & verb == verb
}

#[cfg_attr(verus_only, verus_verify)]
impl Target {
    /// Whether it is about the capability `name` of `organization`.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.covered(organization@, name@)))]
    pub fn covers(&self, organization: &[u8; 32], name: &[u8]) -> bool {
        if !same(&self.organization, organization) {
            return false;
        }
        if self.exact {
            same(name, &self.text)
        } else {
            starts_with(name, &self.text)
        }
    }

    /// Whether everything it is about, `parent` is about too.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.inside(*parent)))]
    fn within(&self, parent: &Target) -> bool {
        if !same(&self.organization, &parent.organization) {
            return false;
        }
        if parent.exact {
            self.exact && same(&self.text, &parent.text)
        } else {
            starts_with(&self.text, &parent.text)
        }
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Scope {
    /// Whether it allows `verb` on the capability `name` of `organization`.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.allowed(verb, organization@, name@)))]
    pub fn allows(&self, verb: u8, organization: &[u8; 32], name: &[u8]) -> bool {
        if !has_verb(self.verbs, verb) {
            return false;
        }
        let mut i = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                i <= self.targets@.len(),
                carries(self.verbs, verb),
                forall|k: int| 0 <= k < i ==> !(#[trigger] self.targets@[k]).covered(organization@, name@),
            decreases self.targets@.len() - i,
        ))]
        while i < self.targets.len() {
            if self.targets[i].covers(organization, name) {
                return true;
            }
            i += 1;
        }
        false
    }

    /// Whether an endpoint may be on `host`.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.host_allowed(host@)))]
    pub fn allows_host(&self, host: &[u8]) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                i <= self.hosts@.len(),
                forall|k: int| 0 <= k < i ==> (#[trigger] self.hosts@[k])@ != host@,
            decreases self.hosts@.len() - i,
        ))]
        while i < self.hosts.len() {
            if same(&self.hosts[i], host) {
                return true;
            }
            i += 1;
        }
        false
    }

    /// Whether it is no wider than `parent` in anything.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.inside(*parent)))]
    pub fn within(&self, parent: &Scope) -> bool {
        if self.verbs & !parent.verbs != 0
            || self.expires_at > parent.expires_at
            || self.calls_per_minute > parent.calls_per_minute
            || self.max_active > parent.max_active
        {
            return false;
        }
        let mut i = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                i <= self.targets@.len(),
                forall|k: int| 0 <= k < i ==> inside_one(#[trigger] self.targets@[k], parent.targets@),
            decreases self.targets@.len() - i,
        ))]
        while i < self.targets.len() {
            if !within_one(&self.targets[i], &parent.targets) {
                return false;
            }
            i += 1;
        }
        let mut i = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                i <= self.hosts@.len(),
                forall|k: int| 0 <= k < i ==> parent.host_allowed((#[trigger] self.hosts@[k])@),
            decreases self.hosts@.len() - i,
        ))]
        while i < self.hosts.len() {
            if !parent.allows_host(&self.hosts[i]) {
                return false;
            }
            i += 1;
        }
        true
    }
}

#[cfg_attr(verus_only, verus_spec(r => ensures r == inside_one(*target, parents@)))]
fn within_one(target: &Target, parents: &[Target]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= parents@.len(),
            forall|k: int| 0 <= k < i ==> !target.inside(#[trigger] parents@[k]),
        decreases parents@.len() - i,
    ))]
    while i < parents.len() {
        if target.within(&parents[i]) {
            return true;
        }
        i += 1;
    }
    false
}

/// Whether `child` may follow `parent` in a chain.
#[cfg_attr(verus_only, verus_spec(r =>
    ensures match r { Ok(()) => follows(*child, *parent), Err(e) => bad_link(*child, *parent, e) },
))]
fn check_link(child: &Credential, parent: &Credential) -> Result<(), Refusal> {
    match &child.parent {
        Some(named) if same(named, &parent.id) => {}
        _ => return Err(Refusal::Parent),
    }
    if !has_verb(parent.scope.verbs, DELEGATE) {
        return Err(Refusal::Delegate);
    }
    if !child.scope.within(&parent.scope) {
        return Err(Refusal::Wider);
    }
    Ok(())
}

/// Check a whole chain, root first, at the time `now`. It believes nothing of
/// whoever put the chain together, or made the credentials in it.
#[cfg_attr(verus_only, verus_spec(r =>
    ensures match r { Ok(()) => good_chain(chain@, issuer@, now), Err(e) => bad_chain(chain@, issuer@, now, e) },
))]
pub fn check_chain(chain: &[Credential], issuer: &[u8; 32], now: u64) -> Result<(), Refusal> {
    if chain.is_empty() || chain.len() > MAX_CHAIN {
        return Err(Refusal::Length);
    }
    if chain[0].parent.is_some() || !same(&chain[0].issuer, issuer) {
        return Err(Refusal::Issuer);
    }
    let mut i = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= chain@.len(),
            forall|k: int| 0 <= k < i ==> live(#[trigger] chain@[k], now),
            forall|k: int| 0 < k < i ==> follows(#[trigger] chain@[k], chain@[k - 1]),
        decreases chain@.len() - i,
    ))]
    while i < chain.len() {
        if chain[i].revoked {
            return Err(Refusal::Revoked);
        }
        if now >= chain[i].scope.expires_at {
            return Err(Refusal::Expired);
        }
        if i > 0 {
            check_link(&chain[i], &chain[i - 1])?;
        }
        i += 1;
    }
    Ok(())
}

/// Make a credential from `parent` that allows `scope`.
#[cfg_attr(verus_only, verus_spec(r =>
    ensures match r {
        Ok(child) => follows(child, *parent) && child.id == id && child.scope == scope && !child.revoked,
        Err(Refusal::Delegate) => !carries(parent.scope.verbs, DELEGATE),
        Err(Refusal::Wider) => !scope.inside(parent.scope),
        Err(_) => false,
    },
))]
pub fn narrow(parent: &Credential, id: [u8; 32], scope: Scope) -> Result<Credential, Refusal> {
    if !has_verb(parent.scope.verbs, DELEGATE) {
        return Err(Refusal::Delegate);
    }
    if !scope.within(&parent.scope) {
        return Err(Refusal::Wider);
    }
    Ok(Credential {
        id,
        parent: Some(parent.id),
        issuer: parent.issuer,
        revoked: false,
        scope,
    })
}
