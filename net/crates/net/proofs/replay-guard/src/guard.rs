// What the leaf's guard and the core's have in common: their records, the counters over them, the
// failure limiter's table, and what follows from these. `replay.rs` and `org_admission_replay.rs` each
// include this file, so that it is about the private fields of either. The two differ in `Time` and
// `ticks`. Everything here is checked; what is assumed is in `models.rs`, `models_core.rs`.
use crate::limiter::*;
use crate::spec::*;
use crate::sums::*;
use vstd::std_specs::hash::*;
use vstd::std_specs::iter::IteratorSpec;
use vstd::std_specs::cmp::{PartialEqSpec, PartialEqSpecImpl};

verus! {
broadcast use {keys, vstd::map::group_map_lemmas, vstd::set::group_set_lemmas};

type Inner = HashMap<u64, ReplayEntry>;
type Callers = Map<EntityId, Inner>;
type Cond = spec_fn(ReplayEntry) -> bool;

impl ReplayEntry {
    spec fn rec(self) -> Rec { Rec { digest: self.binding_digest, until: ticks(self.expires_at), org: self.acting_org.0, external: self.external } }
}
impl ReplayOutcome {
    pub open spec fn said(self) -> Said {
        match self {
            ReplayOutcome::Admitted => Said::Admitted,
            ReplayOutcome::Replay => Said::Replay,
            ReplayOutcome::CallIdCollision => Said::Collision,
            _ => Said::Full,
        }
    }
}
impl AdmissionReplayConfig {
    pub open spec fn pool(self) -> int { if self.max_entries >= self.owner_reserved_entries { self.max_entries - self.owner_reserved_entries } else { 0 } }
}

spec fn of(org: OrgId) -> Cond { |e: ReplayEntry| e.acting_org == org }
spec fn external() -> Cond { |e: ReplayEntry| e.external }
spec fn internal() -> Cond { |e: ReplayEntry| !e.external }

/// The value of a counter of `by_org`.
spec fn count_of(by_org: Map<OrgId, usize>, org: OrgId) -> int { if by_org.contains_key(org) { by_org[org] as int } else { 0 } }

impl ReplayState {
    spec fn has(self, c: EntityId, i: u64) -> bool { self.by_caller@.contains_key(c) && self.by_caller@[c]@.contains_key(i) }
    spec fn at(self, c: EntityId, i: u64) -> ReplayEntry { self.by_caller@[c]@[i] }
    spec fn book(self) -> Book { IMap::new(|k: Key| self.has(EntityId(k.0), k.1), |k: Key| self.at(EntityId(k.0), k.1).rec()) }
    spec fn held_by(self, c: EntityId) -> nat { if self.by_caller@.contains_key(c) { self.by_caller@[c]@.dom().len() } else { 0 } }
    /// How many records satisfy `p`.
    spec fn many(self, p: Cond) -> nat { tally(self.by_caller@, p) }

    /// The maps are sound, and no caller is there with nothing recorded.
    spec fn maps_ok(self) -> bool {
        &&& hash_map_inv(&self.by_caller) &&& hash_map_inv(&self.by_org)
        &&& forall|c: EntityId| #[trigger] self.by_caller@.contains_key(c) ==> hash_map_inv(&self.by_caller@[c]) && self.by_caller@[c]@.dom().len() > 0
    }
    /// The counters are right, but for the entries `extra`, which are gone and still counted.
    #[verifier::opaque]
    spec fn counted(self, extra: Seq<ReplayEntry>) -> bool {
        &&& self.total == self.many(any()) + cnt(extra, any())
        &&& self.external_total == self.many(external()) + cnt(extra, external())
        &&& forall|o: OrgId| #[trigger] count_of(self.by_org@, o) == self.many(of(o)) + cnt(extra, of(o))
        &&& forall|o: OrgId| #[trigger] self.by_org@.contains_key(o) ==> self.by_org@[o] > 0
    }
    /// `self` is `b` with some records gone, all of which have expired.
    #[verifier::opaque]
    spec fn less(self, b: ReplayState, now: Time) -> bool {
        &&& forall|c: EntityId| #[trigger] self.by_caller@.contains_key(c) ==> b.by_caller@.contains_key(c)
        &&& forall|c: EntityId, i: u64| #[trigger] self.has(c, i) ==> b.has(c, i) && self.at(c, i) == b.at(c, i)
        &&& forall|c: EntityId, i: u64| #[trigger] b.has(c, i) && ticks(b.at(c, i).expires_at) > ticks(now) ==> self.has(c, i)
        &&& forall|p: Cond| #[trigger] self.many(p) <= b.many(p)
    }
    /// Nothing recorded of `c` has expired.
    spec fn fresh(self, c: EntityId, now: Time) -> bool { forall|i: u64| #[trigger] self.has(c, i) ==> ticks(self.at(c, i).expires_at) > ticks(now) }
}
proof fn less_held(a: ReplayState, b: ReplayState, c: EntityId, now: Time)
    requires a.less(b, now) ensures a.held_by(c) <= b.held_by(c)
{ reveal(ReplayState::less);
    if a.by_caller@.contains_key(c) {
        assert forall|i: u64| a.by_caller@[c]@.contains_key(i) implies #[trigger] b.by_caller@[c]@.contains_key(i) by { assert(a.has(c, i)); assert(b.has(c, i)); }
        assert(a.by_caller@[c]@.dom().subset_of(b.by_caller@[c]@.dom()));
        vstd::set_lib::lemma_len_subset(a.by_caller@[c]@.dom(), b.by_caller@[c]@.dom());
    }
}
proof fn less_self(a: ReplayState, now: Time) ensures a.less(a, now) { reveal(ReplayState::less); }
/// `less` is about the records, not the counters.
proof fn less_same(b: ReplayState, a: ReplayState, x: ReplayState, now: Time)
    requires a.less(b, now), x.by_caller == a.by_caller ensures x.less(b, now)
{ reveal(ReplayState::less);
    assert forall|c: EntityId, i: u64| #[trigger] x.has(c, i) == a.has(c, i) && x.at(c, i) == a.at(c, i) by {}
    assert forall|p: Cond| #[trigger] x.many(p) <= b.many(p) by { assert(a.many(p) <= b.many(p)); }
}
/// Records that expired go in steps. The counters go down with them.
proof fn less_more(b: ReplayState, last: ReplayState, a: ReplayState, now: Time)
    requires last.less(b, now), a.less(last, now), last.counted(seq![]), a.counted(seq![]),
    ensures a.less(b, now), forall|c: EntityId| #[trigger] a.held_by(c) <= last.held_by(c),
        forall|c: EntityId| #[trigger] last.fresh(c, now) ==> a.fresh(c, now),
        a.total <= last.total, a.external_total <= last.external_total, forall|o: OrgId| #[trigger] count_of(a.by_org@, o) <= count_of(last.by_org@, o),
{
    reveal(ReplayState::less); reveal(ReplayState::counted);
    assert forall|o: OrgId| #[trigger] count_of(a.by_org@, o) <= count_of(last.by_org@, o) by { counts(a, o); counts(last, o); }
    assert forall|c: EntityId| #[trigger] a.held_by(c) <= last.held_by(c) by { less_held(a, last, c, now); }
    assert forall|p: Cond| #[trigger] a.many(p) <= b.many(p) by { assert(last.many(p) <= b.many(p)); }
}
/// What the counters say.
proof fn counts(s: ReplayState, o: OrgId)
    requires s.counted(seq![])
    ensures s.total == s.many(any()), s.external_total == s.many(external()), count_of(s.by_org@, o) == s.many(of(o)), s.external_total <= s.total, count_of(s.by_org@, o) <= s.total
{
    reveal(ReplayState::counted);
    tally_le(s.by_caller@, external(), any()); tally_le(s.by_caller@, of(o), any());
    assert(count_of(s.by_org@, o) == s.many(of(o)) + cnt(Seq::<ReplayEntry>::empty(), of(o)));
}
proof fn absent(b: ReplayState, last: ReplayState, c: EntityId, i: u64, now: Time)
    requires last.less(b, now), !(b.has(c, i) && ticks(b.at(c, i).expires_at) > ticks(now)), !b.has(c, i) || last.fresh(c, now),
    ensures !last.has(c, i)
{ reveal(ReplayState::less); }
spec fn call_of(c: EntityId, i: u64, e: ReplayEntry) -> Call { Call::Admit { key: (c.0, i), rec: e.rec() } }
proof fn known(b: ReplayState, a: ReplayState, c: EntityId, i: u64, e: ReplayEntry, now: Time)
    requires a.less(b, now), a.has(c, i), ticks(a.at(c, i).expires_at) > ticks(now)
    ensures step(b.book(), a.book(), call_of(c, i, e), ticks(now), if a.at(c, i).binding_digest@ =~= e.binding_digest@ { Said::Replay } else { Said::Collision })
{ reveal(ReplayState::less); reveal(step);
    assert(EntityId(c.0) == c); assert(b.has(c, i));
    if a.at(c, i).binding_digest@ =~= e.binding_digest@ { same_bytes(a.at(c, i).binding_digest, e.binding_digest); }
    assert forall|k: Key| #[trigger] live(b.book(), k, ticks(now)) implies a.book().contains_key(k) && a.book()[k] == b.book()[k] by { assert(b.has(EntityId(k.0), k.1)); }
    assert forall|k: Key| #[trigger] a.book().contains_key(k) implies b.book().contains_key(k) && a.book()[k] == b.book()[k] by { assert(a.has(EntityId(k.0), k.1)); }
}
/// Records that expired went, and nothing else changed: so it is when a call is refused, and in a sweep.
proof fn only_less(b: ReplayState, a: ReplayState, now: Time)
    requires a.less(b, now)
    ensures step(b.book(), a.book(), Call::Sweep, ticks(now), Said::Full),
        forall|c: EntityId, i: u64, e: ReplayEntry| !(b.has(c, i) && ticks(b.at(c, i).expires_at) > ticks(now)) ==> step(b.book(), a.book(), #[trigger] call_of(c, i, e), ticks(now), Said::Full),
{
    reveal(ReplayState::less); reveal(step);
    assert forall|c: EntityId| EntityId((#[trigger] c.0)) == c by {}
    assert forall|k: Key| #[trigger] live(b.book(), k, ticks(now)) implies a.book().contains_key(k) && a.book()[k] == b.book()[k] by { assert(b.has(EntityId(k.0), k.1)); }
    assert forall|k: Key| #[trigger] a.book().contains_key(k) implies b.book().contains_key(k) && a.book()[k] == b.book()[k] by { assert(a.has(EntityId(k.0), k.1)); }
}
/// What `c` has recorded, which is nothing if it is not there.
spec fn inner_of(s: ReplayState, c: EntityId) -> Map<u64, ReplayEntry> { if s.by_caller@.contains_key(c) { s.by_caller@[c]@ } else { Map::empty() } }
/// `a` is `b` with `e` recorded for `(c, i)`.
spec fn with(b: ReplayState, a: ReplayState, c: EntityId, i: u64, e: ReplayEntry) -> bool {
    &&& a.by_caller@ == b.by_caller@.insert(c, a.by_caller@[c])
    &&& a.by_caller@[c]@ == inner_of(b, c).insert(i, e)
}
proof fn admitted(b: ReplayState, last: ReplayState, a: ReplayState, c: EntityId, i: u64, e: ReplayEntry, now: Time)
    requires last.less(b, now), with(last, a, c, i, e), !(b.has(c, i) && ticks(b.at(c, i).expires_at) > ticks(now))
    ensures step(b.book(), a.book(), call_of(c, i, e), ticks(now), Said::Admitted)
{ reveal(ReplayState::less); reveal(step);
    assert(EntityId(c.0) == c);
    assert(a.by_caller@.contains_key(c));
    assert forall|x: EntityId, j: u64| (x != c || j != i) implies #[trigger] a.has(x, j) == last.has(x, j) && (a.has(x, j) ==> a.at(x, j) == last.at(x, j)) by {}
    assert(a.has(c, i) && a.at(c, i) == e);
    assert forall|k: Key| #[trigger] live(b.book(), k, ticks(now)) implies a.book().contains_key(k) && a.book()[k] == b.book()[k] by {
        assert(b.has(EntityId(k.0), k.1)); assert(last.has(EntityId(k.0), k.1)); assert(a.has(EntityId(k.0), k.1));
    }
    assert forall|k: Key| #[trigger] a.book().contains_key(k) implies (b.book().contains_key(k) && a.book()[k] == b.book()[k]) || (k == (c.0, i) && a.book()[k] == e.rec()) by {
        assert(a.has(EntityId(k.0), k.1));
        if !(EntityId(k.0) == c && k.1 == i) { assert(last.has(EntityId(k.0), k.1)); assert(b.has(EntityId(k.0), k.1)); }
    }
}
proof fn with_counts(b: ReplayState, a: ReplayState, c: EntityId, i: u64, e: ReplayEntry, p: Cond)
    requires with(b, a, c, i, e)
    ensures a.many(p) + (if b.has(c, i) { one(p)(b.at(c, i)) } else { 0 }) == b.many(p) + one(p)(e)
{
    sum_insert(b.by_caller@, holds(p), c, a.by_caller@[c]);
    sum_insert(inner_of(b, c), one(p), i, e);
}
/// The counters after one more record.
proof fn counted_with(b: ReplayState, a: ReplayState, c: EntityId, i: u64, e: ReplayEntry)
    requires b.counted(seq![]), with(b, a, c, i, e), !b.has(c, i), a.total == b.total + 1, a.external_total == b.external_total + if e.external { 1int } else { 0 },
        a.by_org@ == b.by_org@.insert(e.acting_org, (count_of(b.by_org@, e.acting_org) + 1) as usize), count_of(b.by_org@, e.acting_org) < usize::MAX,
    ensures a.counted(seq![])
{
    reveal(ReplayState::counted);
    with_counts(b, a, c, i, e, any()); with_counts(b, a, c, i, e, external());
    assert forall|o: OrgId| #[trigger] count_of(a.by_org@, o) == a.many(of(o)) + cnt(Seq::<ReplayEntry>::empty(), of(o)) by { with_counts(b, a, c, i, e, of(o)); counts(b, o); }
}
/// After `i` steps of a walk over `m`, `seen` holds what was visited.
spec fn walked<K, V>(m: Map<K, V>, all: Seq<(&K, &V)>, seen: Map<K, V>, i: int) -> bool {
    &&& all.no_duplicates() && all.len() == m.dom().len() && 0 <= i <= all.len()
    &&& forall|j: int| 0 <= j < all.len() ==> m.contains_key(*#[trigger] all[j].0) && m[*all[j].0] == *all[j].1
    &&& forall|k: K| #[trigger] m.contains_key(k) ==> all.contains((&k, &m[k]))
    &&& forall|k: K| #[trigger] seen.contains_key(k) <==> exists|j: int| 0 <= j < i && *#[trigger] all[j].0 == k
    &&& forall|k: K| #[trigger] seen.contains_key(k) ==> m.contains_key(k) && seen[k] == m[k]
    &&& i == all.len() ==> seen == m
}
proof fn walk_start<K, V>(m: Map<K, V>) ensures m.dom().len() == 0 ==> m == Map::<K, V>::empty()
{ if m.dom().len() == 0 { assert(m =~= Map::empty()); } }
proof fn step_walk<K, V>(m: Map<K, V>, all: Seq<(&K, &V)>, seen: Map<K, V>, i: int)
    requires walked(m, all, seen, i), i < all.len()
    ensures !seen.contains_key(*all[i].0), walked(m, all, seen.insert(*all[i].0, *all[i].1), i + 1)
{
    let k = *all[i].0;
    if seen.contains_key(k) {
        let j = choose|j: int| 0 <= j < i && *#[trigger] all[j].0 == k;
        assert(all[j] == all[i]);
    }
    let after = seen.insert(k, *all[i].1);
    assert forall|x: K| #[trigger] after.contains_key(x) <==> exists|j: int| 0 <= j < i + 1 && *#[trigger] all[j].0 == x by {
        if x == k { assert(*all[i].0 == x); }
        if seen.contains_key(x) { let j = choose|j: int| 0 <= j < i && *#[trigger] all[j].0 == x; assert(*all[j].0 == x); }
    }
    if i + 1 == all.len() {
        assert forall|x: K| #[trigger] m.contains_key(x) implies after.contains_key(x) by {
            let j = choose|j: int| 0 <= j < all.len() && all[j] == (&x, &m[x]);
            assert(*all[j].0 == x);
        }
        assert(after =~= m);
    }
}

impl AdmissionRateLimitConfig {
    pub open spec fn valid(self) -> bool { self.max_failed_per_peer > 0 && self.refill_per_sec > 0 && self.max_tracked_peers > 0 }
    spec fn limits(self) -> Limits { Limits { burst: self.max_failed_per_peer as int, rate: self.refill_per_sec as int, peers: self.max_tracked_peers as int, sec: ticks_per_sec() } }
}
impl PeerBucket {
    spec fn abs(self) -> Bucket { Bucket { tokens: self.tokens as int, filled: ticks(self.last_refill), seen: ticks(self.last_seen) } }
}
impl PeerBuckets {
    spec fn table(self) -> Table { self.by_peer@.map_values(|b: PeerBucket| b.abs()) }
    spec fn wf(self, cfg: AdmissionRateLimitConfig) -> bool {
        &&& cfg.valid() && hash_map_inv(&self.by_peer) && self.by_peer@.dom().len() <= cfg.max_tracked_peers
        &&& forall|p: u64| #[trigger] self.by_peer@.contains_key(p) ==> self.by_peer@[p].tokens <= cfg.max_failed_per_peer
    }
}
}
