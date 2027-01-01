//! What the contracts in `scope_rules.rs` say, and the theorems about credentials.
use crate::scope_rules::*;
use vstd::prelude::*;

verus! {

pub open spec fn carries(verbs: u8, verb: u8) -> bool {
    verb != 0 && verbs & verb == verb
}

impl Target {
    /// It is about this capability.
    pub open spec fn covered(self, organization: Seq<u8>, name: Seq<u8>) -> bool {
        &&& self.organization@ == organization
        &&& if self.exact { name == self.text@ } else { self.text@.is_prefix_of(name) }
    }

    pub open spec fn inside(self, parent: Target) -> bool {
        &&& self.organization@ == parent.organization@
        &&& if parent.exact { self.exact && self.text@ == parent.text@ } else { parent.text@.is_prefix_of(self.text@) }
    }
}

pub open spec fn inside_one(target: Target, parents: Seq<Target>) -> bool {
    exists|k: int| 0 <= k < parents.len() && target.inside(#[trigger] parents[k])
}

impl Scope {
    pub open spec fn allowed(self, verb: u8, organization: Seq<u8>, name: Seq<u8>) -> bool {
        &&& carries(self.verbs, verb)
        &&& exists|k: int| 0 <= k < self.targets@.len() && (#[trigger] self.targets@[k]).covered(organization, name)
    }

    pub open spec fn host_allowed(self, host: Seq<u8>) -> bool {
        exists|k: int| 0 <= k < self.hosts@.len() && (#[trigger] self.hosts@[k])@ == host
    }

    /// What `within` checks, part by part.
    pub open spec fn inside(self, parent: Scope) -> bool {
        &&& self.verbs & !parent.verbs == 0
        &&& self.expires_at <= parent.expires_at
        &&& self.calls_per_minute <= parent.calls_per_minute
        &&& self.max_active <= parent.max_active
        &&& forall|k: int| 0 <= k < self.targets@.len() ==> inside_one(#[trigger] self.targets@[k], parent.targets@)
        &&& forall|k: int| 0 <= k < self.hosts@.len() ==> parent.host_allowed((#[trigger] self.hosts@[k])@)
    }

    /// What being narrower has to mean: whatever it allows, `other` allows, and for no longer and no more.
    /// This speaks of requests, and not of how a scope is written down.
    pub open spec fn no_more_than(self, other: Scope) -> bool {
        &&& forall|verb: u8, organization: Seq<u8>, name: Seq<u8>|
            self.allowed(verb, organization, name) ==> #[trigger] other.allowed(verb, organization, name)
        &&& forall|host: Seq<u8>| self.host_allowed(host) ==> #[trigger] other.host_allowed(host)
        &&& self.expires_at <= other.expires_at
        &&& self.calls_per_minute <= other.calls_per_minute
        &&& self.max_active <= other.max_active
    }
}

pub open spec fn live(c: Credential, now: u64) -> bool {
    !c.revoked && now < c.scope.expires_at
}

pub open spec fn names(c: Credential, parent: Credential) -> bool {
    c.parent matches Some(p) && p@ == parent.id@
}

pub open spec fn follows(child: Credential, parent: Credential) -> bool {
    &&& names(child, parent)
    &&& carries(parent.scope.verbs, DELEGATE)
    &&& child.scope.inside(parent.scope)
}

pub open spec fn bad_link(child: Credential, parent: Credential, why: Refusal) -> bool {
    match why {
        Refusal::Parent => !names(child, parent),
        Refusal::Delegate => !carries(parent.scope.verbs, DELEGATE),
        Refusal::Wider => !child.scope.inside(parent.scope),
        _ => false,
    }
}

pub open spec fn good_chain(chain: Seq<Credential>, issuer: Seq<u8>, now: u64) -> bool {
    &&& 0 < chain.len() <= MAX_CHAIN
    &&& chain[0].parent is None
    &&& chain[0].issuer@ == issuer
    &&& forall|k: int| 0 <= k < chain.len() ==> live(#[trigger] chain[k], now)
    &&& forall|k: int| 0 < k < chain.len() ==> follows(#[trigger] chain[k], chain[k - 1])
}

/// The chain really has the fault that `why` names.
pub open spec fn bad_chain(chain: Seq<Credential>, issuer: Seq<u8>, now: u64, why: Refusal) -> bool {
    match why {
        Refusal::Length => chain.len() == 0 || chain.len() > MAX_CHAIN,
        Refusal::Issuer => chain.len() > 0 && (chain[0].parent is Some || chain[0].issuer@ != issuer),
        Refusal::Revoked => exists|k: int| 0 <= k < chain.len() && (#[trigger] chain[k]).revoked,
        Refusal::Expired => exists|k: int| 0 <= k < chain.len() && now >= (#[trigger] chain[k]).scope.expires_at,
        _ => exists|k: int| 0 < k < chain.len() && bad_link(#[trigger] chain[k], chain[k - 1], why),
    }
}

pub proof fn same_length_prefix(a: Seq<u8>, b: Seq<u8>)
    ensures a.len() == b.len() ==> (b.is_prefix_of(a) <==> a == b),
{
    if a.len() == b.len() && b.is_prefix_of(a) {
        assert(a =~= b);
    }
}

proof fn prefix_of_prefix(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires a.is_prefix_of(b), b.is_prefix_of(c),
    ensures a.is_prefix_of(c),
{
    assert(a =~= c.subrange(0, a.len() as int));
}

/// The check on how two scopes are written means what it should: no request is allowed by the narrower
/// one alone.
proof fn inside_means_no_more(child: Scope, parent: Scope)
    requires child.inside(parent),
    ensures child.no_more_than(parent),
{
    let (c, p) = (child.verbs, parent.verbs);
    assert forall|verb: u8, organization: Seq<u8>, name: Seq<u8>| child.allowed(verb, organization, name)
        implies #[trigger] parent.allowed(verb, organization, name) by {
        assert(c & !p == 0 && c & verb == verb ==> p & verb == verb) by (bit_vector);
        let k = choose|k: int| 0 <= k < child.targets@.len() && (#[trigger] child.targets@[k]).covered(organization, name);
        let t = child.targets@[k];
        assert(inside_one(t, parent.targets@));
        let j = choose|j: int| 0 <= j < parent.targets@.len() && t.inside(#[trigger] parent.targets@[j]);
        let u = parent.targets@[j];
        if !u.exact {
            if t.exact {
                assert(name == t.text@);
            } else {
                prefix_of_prefix(u.text@, t.text@, name);
            }
        }
        assert(u.covered(organization, name));
    }
    assert forall|host: Seq<u8>| child.host_allowed(host) implies #[trigger] parent.host_allowed(host) by {
        let k = choose|k: int| 0 <= k < child.hosts@.len() && (#[trigger] child.hosts@[k])@ == host;
        assert(parent.host_allowed(child.hosts@[k]@));
    }
}

proof fn no_more_in_turn(a: Scope, b: Scope, c: Scope)
    requires a.no_more_than(b), b.no_more_than(c),
    ensures a.no_more_than(c),
{
    assert forall|verb: u8, organization: Seq<u8>, name: Seq<u8>| a.allowed(verb, organization, name)
        implies #[trigger] c.allowed(verb, organization, name) by {
        assert(b.allowed(verb, organization, name));
    }
    assert forall|host: Seq<u8>| a.host_allowed(host) implies #[trigger] c.host_allowed(host) by {
        assert(b.host_allowed(host));
    }
}

/// THEOREM `bearer_attenuation_never_escalates`. Narrow a credential, then the result, and so on, with any
/// scopes and any number of times. No credential that comes out allows a verb on a capability, or a host,
/// that an earlier one does not; none has a higher limit; and none outlives an earlier one.
fn bearer_attenuation_never_escalates(root: Credential, asked: Vec<([u8; 32], Scope)>) -> (made: Vec<Credential>)
    ensures
        made@.len() > 0,
        made@[0] == root,
        forall|i: int, j: int| 0 <= i < j < made@.len() ==>
            (#[trigger] made@[j]).scope.no_more_than((#[trigger] made@[i]).scope),
{
    let mut made: Vec<Credential> = Vec::new();
    made.push(root);
    let mut asked = asked;
    while asked.len() > 0
        invariant
            made@.len() > 0,
            made@[0] == root,
            forall|i: int, j: int| 0 <= i < j < made@.len() ==>
                (#[trigger] made@[j]).scope.no_more_than((#[trigger] made@[i]).scope),
        decreases asked@.len(),
    {
        let (id, scope) = match asked.pop() {
            Some(x) => x,
            None => break,
        };
        let last = made.len() - 1;
        match narrow(&made[last], id, scope) {
            Ok(child) => {
                let ghost before = made@;
                proof {
                    let parent = before[last as int];
                    inside_means_no_more(child.scope, parent.scope);
                    assert forall|i: int| 0 <= i < before.len() implies
                        child.scope.no_more_than((#[trigger] before[i]).scope) by {
                        if i < last {
                            no_more_in_turn(child.scope, parent.scope, before[i].scope);
                        }
                    }
                }
                made.push(child);
            },
            Err(_) => {},
        }
    }
    made
}

proof fn chain_narrows(chain: Seq<Credential>, issuer: Seq<u8>, now: u64, i: int, j: int)
    requires good_chain(chain, issuer, now), 0 <= i < j < chain.len(),
    ensures chain[j].scope.no_more_than(chain[i].scope),
    decreases j - i,
{
    assert(follows(chain[j], chain[j - 1]));
    inside_means_no_more(chain[j].scope, chain[j - 1].scope);
    if i < j - 1 {
        chain_narrows(chain, issuer, now, i, j - 1);
        no_more_in_turn(chain[j].scope, chain[j - 1].scope, chain[i].scope);
    }
}

/// THEOREM `bearer_verifier_trusts_no_holder`. Whatever chain is presented, put together and made by
/// anybody in any way: if `check_chain` accepts it, its root was made by the issuer that the forward
/// trusts; every other credential names the one before, which may delegate; each one allows no more than
/// any before it; each one is live at that time, and none is revoked.
fn bearer_verifier_trusts_no_holder(chain: Vec<Credential>, issuer: [u8; 32], now: u64) -> (accepted: bool)
    ensures
        accepted ==> {
            &&& 0 < chain@.len() <= MAX_CHAIN
            &&& chain@[0].parent is None && chain@[0].issuer@ == issuer@
            &&& forall|k: int| 0 <= k < chain@.len() ==> !(#[trigger] chain@[k]).revoked && now < chain@[k].scope.expires_at
            &&& forall|k: int| 0 < k < chain@.len() ==> names(#[trigger] chain@[k], chain@[k - 1]) && carries(chain@[k - 1].scope.verbs, DELEGATE)
            &&& forall|i: int, j: int| 0 <= i < j < chain@.len() ==>
                (#[trigger] chain@[j]).scope.no_more_than((#[trigger] chain@[i]).scope)
        },
{
    match check_chain(&chain, &issuer, now) {
        Ok(()) => {
            proof {
                assert forall|k: int| 0 <= k < chain@.len() implies
                    !(#[trigger] chain@[k]).revoked && now < chain@[k].scope.expires_at by {
                    assert(live(chain@[k], now));
                }
                assert forall|k: int| 0 < k < chain@.len() implies
                    names(#[trigger] chain@[k], chain@[k - 1]) && carries(chain@[k - 1].scope.verbs, DELEGATE) by {
                    assert(follows(chain@[k], chain@[k - 1]));
                }
                assert forall|i: int, j: int| 0 <= i < j < chain@.len() implies
                    (#[trigger] chain@[j]).scope.no_more_than((#[trigger] chain@[i]).scope) by {
                    chain_narrows(chain@, issuer@, now, i, j);
                }
            }
            true
        },
        Err(_) => false,
    }
}

/// THEOREM `bearer_refuses_only_for_a_reason`. A chain that has none of the named faults is accepted, and
/// one that is refused has the fault that the refusal names. So the other theorems do not hold merely
/// because everything is refused.
fn bearer_refuses_only_for_a_reason(chain: Vec<Credential>, issuer: [u8; 32], now: u64) -> (r: Result<(), Refusal>)
    ensures
        r is Ok <==> good_chain(chain@, issuer@, now),
        r matches Err(why) ==> bad_chain(chain@, issuer@, now, why),
{
    let r = check_chain(&chain, &issuer, now);
    proof {
        if let Err(why) = r {
            bad_is_not_good(chain@, issuer@, now, why);
        }
    }
    r
}

proof fn bad_is_not_good(chain: Seq<Credential>, issuer: Seq<u8>, now: u64, why: Refusal)
    requires bad_chain(chain, issuer, now, why),
    ensures !good_chain(chain, issuer, now),
{
    if good_chain(chain, issuer, now) {
        assert(forall|k: int| 0 <= k < chain.len() ==> live(#[trigger] chain[k], now));
        assert(forall|k: int| 0 < k < chain.len() ==> follows(#[trigger] chain[k], chain[k - 1]));
    }
}

// Must FAIL to verify: if it passes, the assumptions contradict each other. `cargo nocap check`
// runs it by itself. The package assumes nothing of its own, so it is about Verus's library alone.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use {vstd::std_specs::vec::group_vec_axioms, vstd::seq::group_seq_axioms, vstd::slice::group_slice_axioms, vstd::array::group_array_axioms};
}

} // verus!
