// What the contracts in `identity/token.rs` say, and the theorems about them. `token.rs` includes this
// file, so that both are one module: the specifications are about private fields.
use vstd::bytes::{spec_u32_to_le_bytes, spec_u64_to_le_bytes};

verus! {
// ---- What is taken for granted ----

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSignature(ed25519_dalek::Signature);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExEntityKeypair(EntityKeypair);
#[verifier::external_type_specification]
pub struct ExEntityError(super::entity::EntityError);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRevocationRegistry(RevocationRegistry);
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExOnceLock<T>(std::sync::OnceLock<T>);
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(K)]
#[verifier::reject_recursive_types(V)]
#[verifier::reject_recursive_types(S)]
pub struct ExDashMap<K, V, S>(DashMap<K, V, S>);
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(K)]
#[verifier::reject_recursive_types(V)]
pub struct ExDashRef<'a, K, V>(dashmap::mapref::one::Ref<'a, K, V>);
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(R)]
#[verifier::reject_recursive_types(T)]
pub struct ExMutex<R, T: ?Sized>(parking_lot::lock_api::Mutex<R, T>);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRawMutex(parking_lot::RawMutex);
#[verifier::external_type_specification]
#[verifier::external_body]
struct ExVerifiedChains(VerifiedChains);

/// The clock gave `t` when the code read it. Nothing is said about when that was, or about two reads.
pub uninterp spec fn clock_read(t: u64) -> bool;
/// `floor` was asked for the floor of `issuer` and said `f`. A relation, not a function: the floor moves.
pub uninterp spec fn floor_read(r: RevocationRegistry, issuer: EntityId, f: u32) -> bool;
/// `is_subject_revoked` was asked about `subject` and said `b`. A relation, for the same reason.
pub uninterp spec fn subject_read(r: RevocationRegistry, subject: EntityId, b: bool) -> bool;

/// Ed25519's strict verification accepts `signature` for `message` under the public key `key`.
pub uninterp spec fn signed_by(key: Seq<u8>, message: Seq<u8>, signature: Seq<u8>) -> bool;
pub uninterp spec fn signature_bytes(s: ed25519_dalek::Signature) -> Seq<u8>;
// ASSUMPTION: a `Signature` is the 64 bytes it was made of.
pub assume_specification [ed25519_dalek::Signature::from_bytes] (bytes: &[u8; 64]) -> (s: ed25519_dalek::Signature)
    ensures signature_bytes(s) == bytes@;
// ASSUMPTION: it does not panic.
pub assume_specification [ed25519_dalek::Signature::to_bytes] (s: &ed25519_dalek::Signature) -> [u8; 64];
// ASSUMPTION: verification is a function of the key, the message and the signature. Not that a
// signature is hard to forge.
pub assume_specification [EntityId::verify] (id: &EntityId, message: &[u8], signature: &ed25519_dalek::Signature) -> (r: Result<(), super::entity::EntityError>)
    ensures r is Ok <==> signed_by(id.0@, message@, signature_bytes(*signature));
// ASSUMPTION, from the standard library's documentation: little-endian bytes.
pub assume_specification [u32::to_le_bytes] (x: u32) -> (r: [u8; 4]) ensures r@ == spec_u32_to_le_bytes(x);
pub assume_specification [u64::to_le_bytes] (x: u64) -> (r: [u8; 8]) ensures r@ == spec_u64_to_le_bytes(x);
// ASSUMPTION: the derived `clone`s give an equal value: every field is a number or an array of bytes.
pub assume_specification [<EntityId as Clone>::clone] (id: &EntityId) -> (r: EntityId) ensures r == *id;
pub assume_specification [<PermissionToken as Clone>::clone] (t: &PermissionToken) -> (r: PermissionToken) ensures r == *t;
pub uninterp spec fn id_of(k: EntityKeypair) -> EntityId;
// ASSUMPTION: a getter: `entity_id` does not change behind a shared reference.
pub assume_specification [EntityKeypair::entity_id] (k: &EntityKeypair) -> (r: &EntityId) ensures *r == id_of(*k);
// ASSUMPTION: it does not panic. That what it signs verifies is not assumed, and not needed.
pub assume_specification [EntityKeypair::try_sign] (k: &EntityKeypair, message: &[u8]) -> Result<ed25519_dalek::Signature, super::entity::EntityError>;
// ASSUMPTION: these do not panic. Nothing is said about what is in the map: the theorem about the
// cache holds whatever it holds.
pub assume_specification<'a, K: 'a + Eq + std::hash::Hash, V: 'a, S: std::hash::BuildHasher + Clone, Q: std::hash::Hash + Eq + ?Sized>
    [DashMap::<K, V, S>::get::<Q>] (m: &'a DashMap<K, V, S>, k: &Q) -> Option<dashmap::mapref::one::Ref<'a, K, V>>
    where K: std::borrow::Borrow<Q>;
pub assume_specification<'a, 'r, K: Eq + std::hash::Hash, V> [dashmap::mapref::one::Ref::<'a, K, V>::value] (r: &'r dashmap::mapref::one::Ref<'a, K, V>) -> &'r V;

broadcast use crate::lemmas::same_key;

// ---- What a token and a chain allow ----

pub open spec fn wildcard_bit() -> u32 { 16 }
pub open spec fn delegate_bit() -> u32 { 8 }
/// The bits of `scope` include all of `action`, and `action` is not empty.
pub open spec fn has(scope: u32, action: u32) -> bool { action != 0 && scope & action == action }

impl TokenScope {
    /// The bits.
    pub closed spec fn mask(self) -> u32 { self.bits }
}
impl PermissionToken {
    /// The 105 bytes that the signature is over.
    pub closed spec fn payload(self) -> Seq<u8> {
        self.issuer.0@ + self.subject.0@ + spec_u32_to_le_bytes(self.scope.mask()) + spec_u64_to_le_bytes(self.channel_hash)
            + spec_u32_to_le_bytes(self.issuer_generation) + spec_u64_to_le_bytes(self.not_before)
            + spec_u64_to_le_bytes(self.not_after) + seq![self.delegation_depth] + spec_u64_to_le_bytes(self.nonce)
    }
    /// The named issuer signed exactly these fields.
    pub closed spec fn signed(self) -> bool { signed_by(self.issuer.0@, self.payload(), self.signature@) }
    /// The token by itself allows `action` on `channel`.
    pub closed spec fn allows(self, action: TokenScope, channel: ChannelHash) -> bool {
        has(self.scope.mask(), action.mask()) && (has(self.scope.mask(), wildcard_bit()) || self.channel_hash == channel)
    }
    /// In its window, `skew` wider at both ends, when the clock says `now`; and the window is not too wide.
    pub open spec fn live_at(self, now: u64, skew: u64) -> bool {
        &&& self.not_before - skew <= now < self.not_after + skew
        &&& now < u64::MAX
        &&& self.not_after - self.not_before <= MAX_TOKEN_TTL_SECS
    }
    /// Live at a time that the clock gave.
    pub open spec fn was_live(self, skew: u64) -> bool { exists|now: u64| #[trigger] clock_read(now) && self.live_at(now, skew) }
    pub open spec fn was_not_live(self, skew: u64) -> bool { exists|now: u64| #[trigger] clock_read(now) && !self.live_at(now, skew) }
    /// A window that some time is in, and no wider than allowed.
    pub open spec fn window_open(self) -> bool { self.not_before < self.not_after <= self.not_before + MAX_TOKEN_TTL_SECS }
    /// The registry, when asked, said that its issuer's floor is not above its generation and that its
    /// subject is not revoked.
    pub open spec fn was_not_revoked(self, r: RevocationRegistry) -> bool {
        &&& exists|f: u32| #[trigger] floor_read(r, self.issuer, f) && self.issuer_generation >= f
        &&& subject_read(r, self.subject, false)
    }
    /// The registry, when asked, said that the floor is above its generation or its subject is revoked.
    pub open spec fn was_revoked(self, r: RevocationRegistry) -> bool {
        ||| exists|f: u32| #[trigger] floor_read(r, self.issuer, f) && self.issuer_generation < f
        ||| subject_read(r, self.subject, true)
    }
    /// `self` may stand directly after `parent` in a chain.
    pub closed spec fn continues(self, parent: Self) -> bool {
        &&& self.issuer == parent.subject
        &&& has(parent.scope.mask(), delegate_bit())
        &&& self.delegation_depth < parent.delegation_depth
        &&& parent.not_before <= self.not_before && self.not_after <= parent.not_after
    }
    /// What `delegate` makes of `parent`.
    pub closed spec fn delegated_from(self, parent: Self, restricted: TokenScope) -> bool {
        &&& parent.signed() && parent.was_live(0)
        &&& self.issuer == parent.subject
        &&& has(parent.scope.mask(), delegate_bit())
        &&& self.scope.mask() == parent.scope.mask() & restricted.mask()
        &&& self.channel_hash == parent.channel_hash
        &&& self.delegation_depth == parent.delegation_depth - 1
        &&& self.not_after == parent.not_after
        &&& clock_read(self.not_before)
    }
    /// Whatever `self` allows, `other` allows.
    pub open spec fn no_wider_than(self, other: Self) -> bool {
        forall|a: TokenScope, c: ChannelHash| #[trigger] self.allows(a, c) ==> other.allows(a, c)
    }
}
}

verus! {
/// The chain is anchored at one of `roots`, ends at `presenter`, every link allows `action` on
/// `channel`, and each follows from the one before. Nothing here depends on who built it, or how.
pub closed spec fn chain_grants(ts: Seq<PermissionToken>, action: TokenScope, channel: ChannelHash, presenter: EntityId, roots: Seq<EntityId>) -> bool {
    &&& ts.len() >= 1
    &&& roots.contains(ts[0].issuer)
    &&& ts.last().subject == presenter
    &&& forall|i: int| 0 <= i < ts.len() ==> (#[trigger] ts[i]).allows(action, channel)
    &&& forall|i: int| 1 <= i < ts.len() ==> (#[trigger] ts[i]).continues(ts[i - 1])
}
pub open spec fn chain_signed(ts: Seq<PermissionToken>) -> bool { forall|i: int| 0 <= i < ts.len() ==> (#[trigger] ts[i]).signed() }
/// Each link was live, and was not revoked, when it was checked.
pub open spec fn chain_live(ts: Seq<PermissionToken>, r: RevocationRegistry, skew: u64) -> bool {
    forall|i: int| 0 <= i < ts.len() ==> (#[trigger] ts[i]).was_live(skew) && ts[i].was_not_revoked(r)
}
pub open spec fn chain_windows_open(ts: Seq<PermissionToken>) -> bool { forall|i: int| 0 <= i < ts.len() ==> (#[trigger] ts[i]).window_open() }

/// A link that by itself is a reason to refuse. Without a registry the clock is not asked either.
pub open spec fn chain_has_bad_link(ts: Seq<PermissionToken>, r: Option<&RevocationRegistry>, skew: u64) -> bool {
    exists|i: int| 0 <= i < ts.len() && {
        ||| !(#[trigger] ts[i]).signed()
        ||| r is Some && (ts[i].was_not_live(skew) || ts[i].was_revoked(*r->0))
        ||| r is None && !ts[i].window_open()
    }
}

/// `later` comes somewhere after `earlier` in a chain, `steps` links down.
pub open spec fn descends(later: PermissionToken, earlier: PermissionToken, steps: int) -> bool {
    &&& later.delegation_depth + steps <= earlier.delegation_depth
    &&& earlier.not_before <= later.not_before && later.not_after <= earlier.not_after
}
proof fn all_descend(ts: Seq<PermissionToken>, i: int, j: int)
    requires 0 <= i <= j < ts.len(), forall|k: int| 1 <= k < ts.len() ==> (#[trigger] ts[k]).continues(ts[k - 1])
    ensures descends(ts[j], ts[i], j - i)
    decreases j - i
{
    if i < j { all_descend(ts, i, j - 1); assert(ts[j].continues(ts[j - 1])); }
}

/// THEOREM. Whatever chain of tokens is presented, of any length and built by anyone in any way, if
/// `verify_authorizes` accepts it for `action` on `channel`, then
/// - the first token was issued by one of `roots` and the last one to `presenter`,
/// - each token was signed by its issuer, over all of its fields, and its issuer is the subject of the one before,
/// - the first token allows `action` on `channel`, and so does every other,
/// - every token but the last has the right to delegate, the depth goes down at every link, and so
///   the chain has at most one link more than the first token's depth,
/// - no token's window reaches outside that of any token before it,
/// - there is one time, read from the clock, at which every token was live, up to `skew`, and
/// - no token was revoked when the registry was asked.
fn verifier_trusts_no_holder(chain: &TokenChain, action: TokenScope, channel: ChannelHash, presenter: &EntityId,
    roots: &[EntityId], revocation: &RevocationRegistry, skew: u64) -> (r: Result<(), TokenError>)
    ensures r is Ok ==> ({
        let ts = chain.tokens@;
        &&& ts.len() >= 1 && roots@.contains(ts[0].issuer) && ts.last().subject == *presenter
        &&& forall|i: int| 0 <= i < ts.len() ==> (#[trigger] ts[i]).signed()
        &&& forall|i: int| 1 <= i < ts.len() ==> (#[trigger] ts[i]).issuer == ts[i - 1].subject
        &&& forall|i: int| 0 <= i < ts.len() ==> (#[trigger] ts[i]).allows(action, channel)
        &&& forall|i: int| 0 <= i < ts.len() - 1 ==> has((#[trigger] ts[i]).scope.mask(), delegate_bit())
        &&& forall|i: int, j: int| 0 <= i <= j < ts.len() ==> descends(#[trigger] ts[j], #[trigger] ts[i], j - i)
        &&& ts.len() <= ts[0].delegation_depth + 1
        &&& exists|now: u64| #[trigger] clock_read(now) && forall|i: int| 0 <= i < ts.len() ==> (#[trigger] ts[i]).live_at(now, skew)
        &&& forall|i: int| 0 <= i < ts.len() ==> (#[trigger] ts[i]).was_not_revoked(*revocation)
    })
{
    let r = chain.verify_authorizes(action, channel, presenter, roots, revocation, skew);
    proof {
        if r is Ok {
            let ts = chain.tokens@;
            let end = ts.len() - 1;
            assert forall|i: int, j: int| 0 <= i <= j < ts.len() implies descends(#[trigger] ts[j], #[trigger] ts[i], j - i) by { all_descend(ts, i, j); }
            assert forall|i: int| 0 <= i < ts.len() - 1 implies has((#[trigger] ts[i]).scope.mask(), delegate_bit()) by { assert(ts[i + 1].continues(ts[i])); }
            assert(descends(ts[end], ts[0], end));
            let now = choose|now: u64| #[trigger] clock_read(now) && ts[end].live_at(now, skew);
            assert(ts[end].was_live(skew));
            assert forall|i: int| 0 <= i < ts.len() implies (#[trigger] ts[i]).live_at(now, skew) by {
                assert(descends(ts[end], ts[i], end - i));
                assert(ts[i].was_live(skew));
            }
        }
    }
    r
}

/// THEOREM. `verify_authorizes` refuses only for one of these reasons: the chain is not anchored at one
/// of `roots`, does not end at `presenter`, has a link that does not allow `action` on `channel` or
/// that does not follow from the one before, or has a link that is not signed, was not live or was revoked.
fn refuses_only_for_a_reason(chain: &TokenChain, action: TokenScope, channel: ChannelHash, presenter: &EntityId,
    roots: &[EntityId], revocation: &RevocationRegistry, skew: u64) -> (r: Result<(), TokenError>)
    ensures r is Err ==> !chain_grants(chain.tokens@, action, channel, *presenter, roots@)
        || exists|i: int| 0 <= i < chain.tokens@.len() && (!(#[trigger] chain.tokens@[i]).signed()
            || chain.tokens@[i].was_not_live(skew) || chain.tokens@[i].was_revoked(*revocation)),
{ chain.verify_authorizes(action, channel, presenter, roots, revocation, skew) }

/// THEOREM. What a channel is asked for over a chain, in any number of questions, each about any
/// action on any channel: nothing that the first token does not allow is ever answered with yes.
fn never_more_than_the_root(chain: &TokenChain, asked: &[(TokenScope, ChannelHash)], presenter: &EntityId,
    roots: &[EntityId], revocation: &RevocationRegistry, skew: u64) -> (yes: Vec<bool>)
    ensures yes@.len() == asked@.len(),
        forall|i: int| 0 <= i < asked@.len() && #[trigger] yes@[i] ==> chain.tokens@[0].allows(asked@[i].0, asked@[i].1),
{
    let mut yes: Vec<bool> = Vec::new();
    let mut at = 0;
    while at < asked.len()
        invariant at <= asked@.len(), yes@.len() == at,
            forall|i: int| 0 <= i < at && #[trigger] yes@[i] ==> chain.tokens@[0].allows(asked@[i].0, asked@[i].1),
        decreases asked@.len() - at
    {
        let r = verifier_trusts_no_holder(chain, asked[at].0, asked[at].1, presenter, roots, revocation, skew);
        yes.push(r.is_ok());
        at += 1;
    }
    yes
}

/// One use of `delegate_with_generation`.
struct Hop { signer: EntityKeypair, generation: u32, subject: EntityId, restricted: TokenScope }

proof fn narrower(x: u32, y: u32, a: u32)
    ensures has(x & y, a) <==> has(x, a) && has(y, a)
{ assert((x & y) & a == a <==> x & a == a && y & a == a) by (bit_vector); }

proof fn child_is_narrower(child: PermissionToken, parent: PermissionToken, restricted: TokenScope)
    requires child.delegated_from(parent, restricted)
    ensures child.no_wider_than(parent),
        forall|a: TokenScope, c: ChannelHash| #[trigger] child.allows(a, c) ==> has(restricted.mask(), a.mask()),
{
    assert forall|a: TokenScope, c: ChannelHash| #[trigger] child.allows(a, c) implies parent.allows(a, c) && has(restricted.mask(), a.mask()) by {
        narrower(parent.scope.mask(), restricted.mask(), a.mask());
        narrower(parent.scope.mask(), restricted.mask(), wildcard_bit());
    }
}

/// THEOREM. Delegate a token, then the result, and so on, any number of times, by anyone to anyone
/// with any scope. Whatever a token in that line allows, every token before it allows, on every
/// channel. Each has a depth exactly one less than the one before, so there are at most as many
/// delegations as the first token has depth. All expire when the first one does. And a token whose
/// window does not start before that of the one before is live only when that one is.
fn delegation_never_escalates(first: PermissionToken, hops: &[Hop]) -> (line: Vec<PermissionToken>)
    ensures 1 <= line@.len() <= hops@.len() + 1, line@[0] == first,
        forall|i: int, j: int| 0 <= i <= j < line@.len() ==> (#[trigger] line@[j]).no_wider_than(#[trigger] line@[i]),
        forall|i: int| 0 <= i < line@.len() ==> (#[trigger] line@[i]).delegation_depth == first.delegation_depth - i && line@[i].not_after == first.not_after,
        forall|i: int, now: u64, skew: u64| 1 <= i < line@.len() && line@[i - 1].not_before <= line@[i].not_before
            && #[trigger] line@[i].live_at(now, skew) ==> line@[i - 1].live_at(now, skew),
{
    let mut line: Vec<PermissionToken> = Vec::new();
    line.push(first);
    let mut at = 0;
    while at < hops.len()
        invariant at <= hops@.len(), line@.len() == at + 1, line@[0] == first,
            forall|i: int, j: int| 0 <= i <= j < line@.len() ==> (#[trigger] line@[j]).no_wider_than(#[trigger] line@[i]),
            forall|i: int| 0 <= i < line@.len() ==> (#[trigger] line@[i]).delegation_depth == first.delegation_depth - i && line@[i].not_after == first.not_after,
            forall|i: int| 0 <= i < line@.len() - 1 ==> #[trigger] line@[i].was_live(0),
        decreases hops@.len() - at
    {
        let hop = &hops[at];
        let Ok(child) = line[at].delegate_with_generation(&hop.signer, hop.generation, hop.subject.clone(), hop.restricted) else { break };
        let ghost before = line@;
        line.push(child);
        proof {
            child_is_narrower(child, before[at as int], hop.restricted);
            assert forall|i: int, j: int| 0 <= i <= j < line@.len() implies (#[trigger] line@[j]).no_wider_than(#[trigger] line@[i]) by {
                if j == at + 1 && i <= at { assert(before[at as int].no_wider_than(before[i])); }
            }
            assert forall|i: int| 0 <= i < line@.len() - 1 implies #[trigger] line@[i].was_live(0) by { assert(line@[i] == before[i]); }
        }
        at += 1;
    }
    proof {
        assert forall|i: int, now: u64, skew: u64| 1 <= i < line@.len() && line@[i - 1].not_before <= line@[i].not_before
            && #[trigger] line@[i].live_at(now, skew) implies line@[i - 1].live_at(now, skew) by { assert(line@[i - 1].was_live(0)); }
    }
    line
}

/// THEOREM. `contains` asks for every bit of the action, and for at least one. `intersect` has an
/// action if and only if both sides have it, `union` has whatever one side has.
fn scope_arithmetic(x: TokenScope, y: TokenScope, a: TokenScope) -> (r: (bool, bool, bool))
    ensures
        r.0 == (a.mask() != 0 && forall|n: u32| n < 32 && a.mask() & (1u32 << n) != 0 ==> #[trigger] (x.mask() & (1u32 << n)) != 0),
        r.1 == (has(x.mask(), a.mask()) && has(y.mask(), a.mask())),
        has(x.mask(), a.mask()) || has(y.mask(), a.mask()) ==> r.2,
{
    proof {
        let (p, q, b) = (x.mask(), y.mask(), a.mask());
        narrower(p, q, b);
        assert(p & b == b || q & b == b ==> (p | q) & b == b) by (bit_vector);
        if p & b == b {
            assert forall|n: u32| n < 32 && b & (1u32 << n) != 0 implies #[trigger] (p & (1u32 << n)) != 0 by {
                assert(p & b == b && b & (1u32 << n) != 0 ==> p & (1u32 << n) != 0) by (bit_vector);
            }
        }
        if forall|n: u32| n < 32 && b & (1u32 << n) != 0 ==> #[trigger] (p & (1u32 << n)) != 0 { bits_make_the_mask(p, b); }
    }
    (x.contains(a), x.intersect(y).contains(a), x.union(y).contains(a))
}
proof fn bits_make_the_mask(p: u32, b: u32)
    requires forall|n: u32| n < 32 && b & (1u32 << n) != 0 ==> #[trigger] (p & (1u32 << n)) != 0
    ensures p & b == b
{
    assert((forall|n: u32| n < 32 && b & (1u32 << n) != 0 ==> #[trigger] (p & (1u32 << n)) != 0) ==> p & b == b) by (bit_vector);
}

/// THEOREM. A bit that has no name grants nothing: if two tokens for one channel differ only in bits
/// other than the five named ones, they allow the same named actions, on the same channels.
fn unknown_bits_grant_nothing(t: &PermissionToken, u: &PermissionToken, a: TokenScope, channel: ChannelHash) -> (r: (bool, bool))
    requires t.channel_hash == u.channel_hash, t.scope.mask() & 0b1_1111 == u.scope.mask() & 0b1_1111, a.mask() & !0b1_1111u32 == 0,
    ensures r.0 == r.1, r.0 == t.allows(a, channel),
{
    proof {
        let (x, y, b) = (t.scope.mask(), u.scope.mask(), a.mask());
        assert(x & b == y & b && x & 16 == y & 16) by (bit_vector) requires x & 0b1_1111 == y & 0b1_1111, b & !0b1_1111u32 == 0;
    }
    (t.authorizes(a, channel), u.authorizes(a, channel))
}

/// THEOREM. The signature is over every field: two tokens with the same signed bytes differ at most
/// in the signature.
proof fn signature_covers_every_field(t: PermissionToken, u: PermissionToken)
    requires t.payload() == u.payload()
    ensures t == (PermissionToken { signature: t.signature, ..u })
{
    let (p, q) = (t.payload(), u.payload());
    vstd::bytes::lemma_auto_spec_u32_to_from_le_bytes();
    vstd::bytes::lemma_auto_spec_u64_to_from_le_bytes();
    assert(t.issuer.0@ =~= p.subrange(0, 32) && u.issuer.0@ =~= q.subrange(0, 32));
    assert(t.subject.0@ =~= p.subrange(32, 64) && u.subject.0@ =~= q.subrange(32, 64));
    assert(spec_u32_to_le_bytes(t.scope.mask()) =~= p.subrange(64, 68) && spec_u32_to_le_bytes(u.scope.mask()) =~= q.subrange(64, 68));
    assert(spec_u64_to_le_bytes(t.channel_hash) =~= p.subrange(68, 76) && spec_u64_to_le_bytes(u.channel_hash) =~= q.subrange(68, 76));
    assert(spec_u32_to_le_bytes(t.issuer_generation) =~= p.subrange(76, 80) && spec_u32_to_le_bytes(u.issuer_generation) =~= q.subrange(76, 80));
    assert(spec_u64_to_le_bytes(t.not_before) =~= p.subrange(80, 88) && spec_u64_to_le_bytes(u.not_before) =~= q.subrange(80, 88));
    assert(spec_u64_to_le_bytes(t.not_after) =~= p.subrange(88, 96) && spec_u64_to_le_bytes(u.not_after) =~= q.subrange(88, 96));
    assert(t.delegation_depth == p[96] && u.delegation_depth == q[96]);
    assert(spec_u64_to_le_bytes(t.nonce) =~= p.subrange(97, 105) && spec_u64_to_le_bytes(u.nonce) =~= q.subrange(97, 105));
    assert(t.issuer.0@ == u.issuer.0@ && t.subject.0@ == u.subject.0@);
    assert(t.issuer.0 =~= u.issuer.0 && t.subject.0 =~= u.subject.0);
}

impl TokenCache {
    /// `t` was issued to `subject`, allows `action` on `channel`, is signed by its issuer, and was live
    /// and not revoked when the clock and the registry were asked: what the check without a cache wants.
    pub closed spec fn may_grant(self, t: PermissionToken, subject: EntityId, action: TokenScope, channel: ChannelHash) -> bool {
        &&& t.signed() && t.was_live(self.clock_skew_secs) && t.was_not_revoked(*self.revocation)
        &&& t.subject == subject && t.allows(action, channel)
    }
}

/// THEOREM. Whatever is in the cache, however it came there and whatever else runs at the same time:
/// if `check` says yes, there is a token, and if `get_for_action` gives one, it is a token, that was
/// issued to `subject`, that allows `action` on `channel`, whose signature by its issuer verifies,
/// that was live, up to the cache's tolerance, when the clock was read, and that was not revoked when
/// the cache's registry was asked. Whether its issuer may grant anything is not looked at.
fn cache_grants_nothing_new(cache: &TokenCache, subject: &EntityId, action: TokenScope, channel: ChannelHash) -> (r: (bool, Option<PermissionToken>))
    ensures
        r.0 ==> exists|t: PermissionToken| #[trigger] cache.may_grant(t, *subject, action, channel),
        r.1 matches Some(t) ==> cache.may_grant(t, *subject, action, channel),
{ (cache.check(subject, action, channel).is_ok(), cache.get_for_action(subject, action, channel)) }

/// Two calls, with the same arguments, of every function whose contract is taken for granted. That
/// `false` does not follow is what `mutants.sh` asks: `assumptions-contradict` puts it in the last line
/// of the contract.
fn every_assumption(cache: &TokenCache, registry: &RevocationRegistry, id: &EntityId, token: &PermissionToken, key: &EntityKeypair,
    bytes: &[u8; 64], n: u32, m: u64, slot: &([u8; 32], ChannelHash))
    ensures
        true,
{
    let (s, t) = (ed25519_dalek::Signature::from_bytes(bytes), ed25519_dalek::Signature::from_bytes(&token.signature));
    let (a, b) = (id.verify(bytes, &s), id.verify(bytes, &s));
    let c = id.verify(bytes, &t);
    let (x, y) = (id.clone(), token.clone());
    let (p, q) = (token.verify(), y.verify());
    let (f, g) = (registry.floor(id), registry.floor(id));
    let (d, e) = (registry.is_subject_revoked(id), registry.is_subject_revoked(id));
    let (now, later) = (current_timestamp(), current_timestamp());
    let (n1, n2) = (fresh_nonce(), fresh_nonce());
    let (nb, mb) = (n.to_le_bytes(), m.to_le_bytes());
    let (who, same) = (key.entity_id(), key.entity_id());
    let (s1, s2) = (key.try_sign(bytes), key.try_sign(&s.to_bytes()));
    let unsure = CachedToken::unverified(token.clone());
    let (u, v) = (unsure.signature_verifies(), unsure.signature_verifies());
    if token.verify().is_ok() {
        let sure = CachedToken::verified(token.clone());
        let w = sure.signature_verifies();
        cache.insert_cached(sure);
    }
    if let Some(found) = cache.tokens.get(slot) {
        let (h, i) = (found.value(), found.value());
    }
    proof {
        vstd::bytes::lemma_auto_spec_u32_to_from_le_bytes();
        vstd::bytes::lemma_auto_spec_u64_to_from_le_bytes();
    }
}

// Must FAIL to verify: if it passes, the assumptions contradict each other. `cargo nocap check`
// runs it by itself. There is no axiom to name here: what is taken for granted are contracts of
// functions, and `every_assumption` calls those.
#[cfg(nocap_canary)]
proof fn canary() ensures false {}
}
