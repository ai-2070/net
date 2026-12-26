// The ceilings of the core's guard, the order its records leave in, and the lemmas about what its
// methods do. `org_admission_replay.rs` includes this file and `guard.rs`, so that all are one module:
// the specifications are about private fields. Everything here is checked; what is assumed is in
// `models.rs` and `models_core.rs`.
use crate::models_core::*;
use vstd::multiset::Multiset;

verus! {
type Time = Instant;
spec fn ticks(t: Time) -> int { nanos(t) }
spec fn ticks_per_sec() -> int { 1_000_000_000 }

type Record = Reverse<(Instant, EntityId, u64)>;
spec fn is_due(now: Time) -> spec_fn(Record) -> bool { |r: Record| nanos(r.0.0) <= nanos(now) }

impl AdmissionReplayConfig {
    /// The guard is full enough for the per-caller and per-org limits to apply.
    pub open spec fn shares(self, total: int, external_total: int, external: bool) -> bool {
        total * 100 >= self.max_entries * self.fair_share_from_percent || (external && external_total * 100 >= self.pool() * self.fair_share_from_percent)
    }
}
impl ReplayState {
    /// Every entry has its record in the heap, so that it is found when it has expired.
    spec fn covered(self) -> bool {
        forall|c: EntityId, i: u64| #[trigger] self.has(c, i) ==> items(self.by_expiry).contains(Reverse((self.at(c, i).expires_at, c, i)))
    }
    spec fn sound(self) -> bool { self.maps_ok() && self.counted(seq![]) && self.covered() }
    /// Records in the heap whose window has closed.
    spec fn due_records(self, now: Time) -> nat { items(self.by_expiry).filter(is_due(now)).len() }
    /// The two ceilings that are never exceeded.
    #[verifier::opaque]
    spec fn within(self, config: AdmissionReplayConfig) -> bool {
        &&& self.many(any()) <= config.max_entries
        &&& self.many(external()) <= config.pool()
    }
    /// THE INVARIANT.
    spec fn wf(self, config: AdmissionReplayConfig) -> bool { self.sound() && self.within(config) }

    /// `self` is `b` without the entry of `(c, i)`, if it had one.
    spec fn without(self, b: ReplayState, c: EntityId, i: u64) -> bool {
        &&& !self.has(c, i)
        &&& forall|x: EntityId| #[trigger] self.by_caller@.contains_key(x) ==> b.by_caller@.contains_key(x)
        &&& forall|x: EntityId, j: u64| #[trigger] self.has(x, j) ==> b.has(x, j) && self.at(x, j) == b.at(x, j)
        &&& forall|x: EntityId, j: u64| #[trigger] b.has(x, j) && !(x == c && j == i) ==> self.has(x, j)
        &&& forall|p: Cond| #[trigger] self.many(p) <= b.many(p)
    }

    /// Why a call was refused for want of room: a ceiling is full, of records that have not expired. For
    /// the shares of a caller and of an org, the guard is also full enough for them to apply.
    spec fn refused_for(self, config: AdmissionReplayConfig, who: ReplayPrincipal<'_>, now: Time, outcome: ReplayOutcome) -> bool {
        let external_call = *who.acting_org != *who.provider_owner_org;
        outcome.said() is Full ==> {
            &&& forall|c: EntityId| #[trigger] self.fresh(c, now)
            &&& outcome is PerCallerCapacityExhausted ==> self.held_by(*who.caller) >= config.max_entries_per_caller
                && config.shares(self.many(any()) as int, self.many(external()) as int, external_call)
            &&& outcome is PerOrganizationCapacityExhausted ==> external_call && self.many(of(*who.acting_org)) >= config.max_entries_per_external_org
                && config.shares(self.many(any()) as int, self.many(external()) as int, external_call)
            &&& outcome is ExternalPoolCapacityExhausted ==> external_call && self.many(external()) >= config.pool()
            &&& outcome is CapacityExhausted ==> self.many(any()) >= config.max_entries
        }
    }
    /// After a call is admitted, its caller and its external org hold no more than their shares, unless the
    /// guard was not full enough for shares to apply, or more windows had closed than one check reclaims.
    spec fn fair_to_others(self, b: ReplayState, config: AdmissionReplayConfig, who: ReplayPrincipal<'_>, now: Time) -> bool {
        let external_call = *who.acting_org != *who.provider_owner_org;
        let room = !config.shares(self.many(any()) - 1, self.many(external()) - 1, external_call) || b.due_records(now) > RECLAIM_PER_SHARE_CHECK;
        &&& self.held_by(*who.caller) <= config.max_entries_per_caller || room
        &&& external_call ==> self.many(of(*who.acting_org)) <= config.max_entries_per_external_org || room
    }
}

proof fn less_again(b: ReplayState, last: ReplayState, a: ReplayState, now: Time, config: AdmissionReplayConfig)
    requires last.less(b, now), a.less(last, now), last.within(config), last.counted(seq![]), a.counted(seq![]),
    ensures a.less(b, now), a.within(config), forall|c: EntityId| #[trigger] a.held_by(c) <= last.held_by(c),
        a.total <= last.total, a.external_total <= last.external_total, forall|o: OrgId| #[trigger] count_of(a.by_org@, o) <= count_of(last.by_org@, o),
        forall|c: EntityId, i: u64| !#[trigger] last.has(c, i) ==> !a.has(c, i),
{ less_more(b, last, a, now); reveal(ReplayState::less); reveal(ReplayState::within); }

/// If the earliest window has not closed, none has.
proof fn none_due(s: ReplayState, now: Time)
    requires s.covered()
    ensures items(s.by_expiry).len() == 0 || nanos(top(s.by_expiry).0.0) > nanos(now) ==> forall|c: EntityId| #[trigger] s.fresh(c, now)
{
    broadcast use {vstd::multiset::group_multiset_axioms, vstd::multiset::group_multiset_properties, top_is_earliest};
    if items(s.by_expiry).len() == 0 || nanos(top(s.by_expiry).0.0) > nanos(now) {
        assert forall|c: EntityId| #[trigger] s.fresh(c, now) by {
            assert forall|i: u64| #[trigger] s.has(c, i) implies nanos(s.at(c, i).expires_at) > nanos(now) by {
                assert(items(s.by_expiry).contains(Reverse((s.at(c, i).expires_at, c, i))));
            }
        }
    }
}
/// The top record is taken out of the heap. Only its own entry can be without a record now.
proof fn popped(b: ReplayState, a: ReplayState, now: Time)
    requires b.covered(), a == (ReplayState { by_expiry: a.by_expiry, ..b }), items(b.by_expiry).contains(top(b.by_expiry)), nanos(top(b.by_expiry).0.0) <= nanos(now),
        items(a.by_expiry) == items(b.by_expiry).remove(top(b.by_expiry)),
    ensures a.due_records(now) + 1 == b.due_records(now), a.less(b, now), b.maps_ok() ==> a.maps_ok(), b.counted(seq![]) ==> a.counted(seq![]),
        forall|c: EntityId, i: u64| #[trigger] a.has(c, i) ==> items(a.by_expiry).contains(Reverse((a.at(c, i).expires_at, c, i))) || top(b.by_expiry) == Reverse((a.at(c, i).expires_at, c, i)),
{
    let (x, m) = (top(b.by_expiry), items(b.by_expiry));
    broadcast use vstd::multiset::group_multiset_axioms;
    assert(m.remove(x).filter(is_due(now)) =~= m.filter(is_due(now)).remove(x));
    less_self(b, now); less_same(b, b, a, now);
    reveal(ReplayState::counted);
    assert forall|p: Cond| #[trigger] a.many(p) == b.many(p) by {}
    if b.counted(seq![]) {
        assert forall|o: OrgId| #[trigger] count_of(a.by_org@, o) == a.many(of(o)) + cnt(Seq::<ReplayEntry>::empty(), of(o)) by { counts(b, o); }
    }
    assert forall|c: EntityId, i: u64| #[trigger] a.has(c, i) implies items(a.by_expiry).contains(Reverse((a.at(c, i).expires_at, c, i))) || x == Reverse((a.at(c, i).expires_at, c, i)) by {
        assert(b.has(c, i)); assert(m.contains(Reverse((b.at(c, i).expires_at, c, i))));
    }
}
proof fn popped_and_removed(b: ReplayState, a: ReplayState, x: ReplayState, c: EntityId, i: u64, now: Time)
    requires a.less(b, now), x.without(a, c, i), x.by_expiry == a.by_expiry, a.has(c, i), a.at(c, i).expires_at == top(b.by_expiry).0.0, nanos(top(b.by_expiry).0.0) <= nanos(now),
        top(b.by_expiry).0.1 == c, top(b.by_expiry).0.2 == i, a.due_records(now) + 1 == b.due_records(now),
        forall|c: EntityId, i: u64| #[trigger] a.has(c, i) ==> items(a.by_expiry).contains(Reverse((a.at(c, i).expires_at, c, i))) || top(b.by_expiry) == Reverse((a.at(c, i).expires_at, c, i)),
    ensures x.less(b, now), x.covered(), x.due_records(now) + 1 == b.due_records(now)
{
    reveal(ReplayState::less);
    assert forall|p: Cond| #[trigger] x.many(p) <= b.many(p) by { assert(a.many(p) <= b.many(p)); }
    assert forall|y: EntityId, j: u64| #[trigger] x.has(y, j) implies items(x.by_expiry).contains(Reverse((x.at(y, j).expires_at, y, j))) by { assert(a.has(y, j)); }
}
/// An entry left the map, and the counters have not followed.
proof fn one_removed(b: ReplayState, a: ReplayState, c: EntityId, i: u64, kept: Inner, removed: Option<ReplayEntry>)
    requires b.maps_ok(), b.counted(seq![]), b.by_caller@.contains_key(c), a == (ReplayState { by_caller: a.by_caller, ..b }), hash_map_inv(&a.by_caller), hash_map_inv(&kept),
        kept@ == b.by_caller@[c]@.remove(i), removed == (if b.has(c, i) { Some(b.at(c, i)) } else { None }),
        a.by_caller@ == (if kept@.dom().len() > 0 { b.by_caller@.insert(c, kept) } else { b.by_caller@.insert(c, kept).remove(c) }),
    ensures a.maps_ok(), a.without(b, c, i), forall|p: Cond| #[trigger] b.many(p) == a.many(p) + (match removed { Some(e) => one(p)(e), None => 0 }),
        a.total == b.total, a.by_org == b.by_org, a.external_total == b.external_total, removed matches Some(e) ==> b.total > 0 && (e.external ==> b.external_total > 0) && count_of(b.by_org@, e.acting_org) > 0,
        forall|o: OrgId| #[trigger] b.by_org@.contains_key(o) ==> b.by_org@[o] > 0,
{
    let (m, n) = (b.by_caller@, a.by_caller@);
    let inner = m[c]@;
    if kept@.dom().len() == 0 { assert(kept@ =~= Map::empty()); assert(n =~= m.remove(c)); }
    assert forall|p: Cond| #[trigger] b.many(p) == a.many(p) + (match removed { Some(e) => one(p)(e), None => 0 }) by {
        sum_remove(m, holds(p), c);
        if n.contains_key(c) { sum_insert(m, holds(p), c, n[c]); }
        if inner.contains_key(i) { sum_remove(inner, one(p), i); } else { assert(inner.remove(i) =~= inner); }
    }
    assert forall|x: EntityId, j: u64| #[trigger] b.has(x, j) && !(x == c && j == i) implies a.has(x, j) by { if x == c { assert(kept@.contains_key(j)); } }
    reveal(ReplayState::counted);
    if let Some(e) = removed {
        counts(b, e.acting_org);
        assert(b.many(any()) > 0) by { assert(b.many(any()) == a.many(any()) + one(any())(e)); }
        assert(b.many(of(e.acting_org)) == a.many(of(e.acting_org)) + one(of(e.acting_org))(e));
        assert(b.many(external()) == a.many(external()) + one(external())(e));
    }
}
proof fn counted_without(b: ReplayState, a: ReplayState, x: ReplayState, c: EntityId, i: u64, removed: Option<ReplayEntry>)
    requires b.counted(seq![]), a.maps_ok(), a.without(b, c, i), forall|p: Cond| #[trigger] b.many(p) == a.many(p) + (match removed { Some(e) => one(p)(e), None => 0 }),
        x.by_caller == a.by_caller, hash_map_inv(&x.by_org), a.by_org == b.by_org, a.external_total == b.external_total, a.total == b.total,
        match removed {
            Some(e) => x.total == a.total - 1 && x.external_total == a.external_total - (if e.external { 1int } else { 0 })
                && forall|o: OrgId| #[trigger] count_of(x.by_org@, o) == count_of(a.by_org@, o) - if o == e.acting_org { 1int } else { 0 },
            None => x == a,
        },
        forall|o: OrgId| #[trigger] x.by_org@.contains_key(o) ==> x.by_org@[o] > 0,
    ensures x.maps_ok(), x.counted(seq![]), x.without(b, c, i)
{
    reveal(ReplayState::counted);
    assert forall|p: Cond| #[trigger] x.many(p) == a.many(p) by {}
    assert forall|y: EntityId, j: u64| #[trigger] x.has(y, j) == a.has(y, j) && x.at(y, j) == a.at(y, j) by {}
    assert(b.many(any()) == a.many(any()) + (match removed { Some(e) => one(any::<ReplayEntry>())(e), None => 0 }));
    assert(b.many(external()) == a.many(external()) + (match removed { Some(e) => one(external())(e), None => 0 }));
    assert forall|o: OrgId| #[trigger] count_of(x.by_org@, o) == x.many(of(o)) + cnt(Seq::<ReplayEntry>::empty(), of(o)) by {
        counts(b, o); assert(b.many(of(o)) == a.many(of(o)) + (match removed { Some(e) => one(of(o))(e), None => 0 }));
    }
    assert forall|p: Cond| #[trigger] x.many(p) <= b.many(p) by { assert(a.many(p) <= b.many(p)); }
}
proof fn expired_removed(b: ReplayState, a: ReplayState, c: EntityId, i: u64, now: Time)
    requires a.without(b, c, i), b.has(c, i) ==> nanos(b.at(c, i).expires_at) <= nanos(now) ensures a.less(b, now)
{ reveal(ReplayState::less); }
/// No more windows have closed than the heap has records, and if one has it counts.
proof fn due_is_more(s: ReplayState, now: Time)
    ensures s.due_records(now) <= items(s.by_expiry).len() <= usize::MAX, forall|x: Record| #[trigger] items(s.by_expiry).contains(x) && nanos(x.0.0) <= nanos(now) ==> s.due_records(now) > 0
{
    broadcast use {vstd::multiset::group_multiset_axioms, heap_len};
    let m = items(s.by_expiry);
    assert(m.filter(is_due(now)).subset_of(m));
    broadcast use vstd::multiset::group_multiset_properties;
    assert(m =~= m.filter(is_due(now)).add(m.sub(m.filter(is_due(now)))));
    assert forall|x: Record| #[trigger] m.contains(x) && nanos(x.0.0) <= nanos(now) implies s.due_records(now) > 0 by { assert(m.filter(is_due(now)).count(x) > 0); }
}
proof fn not_there(b: ReplayState, a: ReplayState, c: EntityId, i: u64, now: Time)
    requires a.less(b, now), !a.has(c, i) ensures !(b.has(c, i) && nanos(b.at(c, i).expires_at) > nanos(now))
{ reveal(ReplayState::less); }
proof fn refused(b: ReplayState, a: ReplayState, i: u64, e: ReplayEntry, now: Time, config: AdmissionReplayConfig, who: ReplayPrincipal<'_>, outcome: ReplayOutcome)
    requires a.less(b, now), !(b.has(*who.caller, i) && nanos(b.at(*who.caller, i).expires_at) > nanos(now)), a.counted(seq![]), e.external == (*who.acting_org != *who.provider_owner_org),
        forall|c: EntityId| #[trigger] a.fresh(c, now), outcome.said() is Full,
        outcome is PerCallerCapacityExhausted ==> a.held_by(*who.caller) >= config.max_entries_per_caller && config.shares(a.total as int, a.external_total as int, e.external),
        outcome is PerOrganizationCapacityExhausted ==> e.external && count_of(a.by_org@, *who.acting_org) >= config.max_entries_per_external_org && config.shares(a.total as int, a.external_total as int, e.external),
        outcome is ExternalPoolCapacityExhausted ==> e.external && a.external_total >= config.pool(),
        outcome is CapacityExhausted ==> a.total >= config.max_entries,
    ensures step(b.book(), a.book(), call_of(*who.caller, i, e), ticks(now), Said::Full), a.refused_for(config, who, now, outcome)
{ only_less(b, a, now); counts(a, *who.acting_org); }
proof fn inserted(b: ReplayState, a: ReplayState, c: EntityId, i: u64, e: ReplayEntry, config: AdmissionReplayConfig)
    requires b.wf(config), with(b, a, c, i, e), hash_map_inv(&a.by_caller), hash_map_inv(&a.by_caller@[c]), hash_map_inv(&a.by_org), !b.has(c, i),
        a.total == b.total + 1, a.external_total == b.external_total + if e.external { 1int } else { 0 },
        a.by_org@ == b.by_org@.insert(e.acting_org, (count_of(b.by_org@, e.acting_org) + 1) as usize), count_of(b.by_org@, e.acting_org) < usize::MAX,
        b.total < config.max_entries, e.external ==> b.external_total < config.pool(),
        items(a.by_expiry) == items(b.by_expiry).insert(Reverse((e.expires_at, c, i))),
    ensures a.wf(config), a.held_by(c) == b.held_by(c) + 1, a.many(of(e.acting_org)) == count_of(b.by_org@, e.acting_org) + 1, a.many(any()) == b.total + 1, a.many(external()) == a.external_total
{
    reveal(ReplayState::within);
    broadcast use vstd::multiset::group_multiset_axioms;
    counted_with(b, a, c, i, e);
    counts(b, e.acting_org); counts(a, e.acting_org);
    assert forall|x: EntityId, j: u64| #[trigger] a.has(x, j) implies items(a.by_expiry).contains(Reverse((a.at(x, j).expires_at, x, j))) by {
        if !(x == c && j == i) { assert(b.has(x, j)); assert(items(b.by_expiry).contains(Reverse((b.at(x, j).expires_at, x, j)))); }
    }
}

/// `evict_expired`, without the lock.
fn sweep(guard: &mut ReplayState, now: Time)
    requires old(guard).sound() ensures final(guard).sound(), final(guard).less(*old(guard), now)
{ guard.reclaim_expired(now, usize::MAX); }

// Must FAIL to verify: if it passes, the assumptions contradict each other. `cargo nocap check`
// runs it by itself.
#[cfg(nocap_canary)]
proof fn canary(h: BinaryHeap<Record>, x: Record) requires items(h).contains(x) ensures false {
    broadcast use {keys, heap_len, top_is_earliest};
    reveal(vstd::laws_eq::obeys_eq_spec_properties); reveal(vstd::laws_eq::obeys_concrete_eq);
    reveal(ReplayState::less); reveal(ReplayState::counted); reveal(ReplayState::within); reveal(step);
    assert(vstd::laws_eq::obeys_eq_spec_properties::<EntityId>()); assert(vstd::laws_eq::obeys_eq_spec_properties::<OrgId>());
    assert(vstd::laws_eq::obeys_concrete_eq::<EntityId>()); assert(vstd::laws_eq::obeys_concrete_eq::<OrgId>());
    assert(obeys_key_model::<EntityId>()); assert(obeys_key_model::<OrgId>());
    assert(nanos(top(h).0.0) <= nanos(x.0.0)); assert(items(h).len() <= usize::MAX);
}
}
