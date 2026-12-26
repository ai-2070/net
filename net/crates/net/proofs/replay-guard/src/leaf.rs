// The ceilings of the leaf's guard, and the lemmas about what its methods do. `replay.rs` includes this
// file and `guard.rs`, so that all are one module: the specifications are about private fields.
// Everything here is checked; what is assumed is in `models.rs`.
use crate::models::*;

verus! {
/// The leaf's clock counts milliseconds.
type Time = u64;
spec fn ticks(t: Time) -> int { t as int }
spec fn ticks_per_sec() -> int { 1000 }

spec fn due(now: u64, p: Cond) -> Cond { |e: ReplayEntry| e.expires_at <= now && p(e) }
/// `n` is what is left of `m` when what has expired goes.
spec fn thinned(m: Map<u64, ReplayEntry>, n: Map<u64, ReplayEntry>, now: u64) -> bool {
    &&& forall|i: u64| #[trigger] n.contains_key(i) ==> m.contains_key(i) && n[i] == m[i] && n[i].expires_at > now
    &&& forall|i: u64| #[trigger] m.contains_key(i) && m[i].expires_at > now ==> n.contains_key(i)
}
proof fn thinned_counts(m: Map<u64, ReplayEntry>, n: Map<u64, ReplayEntry>, now: u64, p: Cond)
    requires thinned(m, n, now) ensures held(m, p) == held(n, p) + held(m, due(now, p))
{ sum_split(m, n, one(p), one(due(now, p))); }

impl ReplayState {
    /// No ceiling is exceeded.
    #[verifier::opaque]
    spec fn within(self, config: AdmissionReplayConfig) -> bool {
        &&& self.many(any()) <= config.max_entries
        &&& self.many(external()) <= config.pool()
        &&& forall|c: EntityId| #[trigger] self.held_by(c) <= config.max_entries_per_caller
        &&& forall|o: OrgId| #[trigger] self.many(both(external(), of(o))) <= config.max_entries_per_external_org
    }
    /// THE INVARIANT.
    spec fn wf(self, config: AdmissionReplayConfig) -> bool { self.maps_ok() && self.counted(seq![]) && self.within(config) }

    /// Why a call was refused for want of room: a ceiling is full, of records that have not expired.
    spec fn refused_for(self, config: AdmissionReplayConfig, who: ReplayPrincipal<'_>, now: u64, outcome: ReplayOutcome) -> bool {
        let external_call = *who.acting_org != *who.provider_owner_org;
        &&& outcome is PerCallerCapacityExhausted ==> self.fresh(*who.caller, now) && self.held_by(*who.caller) >= config.max_entries_per_caller
        &&& outcome is PerOrganizationCapacityExhausted ==> external_call && (forall|c: EntityId| #[trigger] self.fresh(c, now))
            && self.many(of(*who.acting_org)) >= config.max_entries_per_external_org
        &&& outcome is ExternalPoolCapacityExhausted ==> external_call && (forall|c: EntityId| #[trigger] self.fresh(c, now))
            && self.many(external()) >= config.pool()
        &&& outcome is CapacityExhausted ==> (forall|c: EntityId| #[trigger] self.fresh(c, now)) && self.many(any()) >= config.max_entries
    }
}
proof fn less_within(a: ReplayState, b: ReplayState, now: u64, config: AdmissionReplayConfig)
    requires a.less(b, now), b.within(config) ensures a.within(config)
{ reveal(ReplayState::less); reveal(ReplayState::within);
    assert forall|c: EntityId| #[trigger] a.held_by(c) <= config.max_entries_per_caller by { less_held(a, b, c, now); }
    assert forall|o: OrgId| #[trigger] a.many(both(external(), of(o))) <= config.max_entries_per_external_org by { assert(b.many(both(external(), of(o))) <= config.max_entries_per_external_org); }
}
proof fn nothing_due_in(m: Map<u64, ReplayEntry>, now: u64)
    requires held(m, due(now, any())) == 0 ensures forall|i: u64| #[trigger] m.contains_key(i) ==> m[i].expires_at > now
{ assert forall|i: u64| #[trigger] m.contains_key(i) implies m[i].expires_at > now by { sum_remove(m, one(due(now, any())), i); } }
proof fn nothing_due(s: ReplayState, now: u64)
    requires s.many(due(now, any())) == 0 ensures forall|c: EntityId| #[trigger] s.fresh(c, now)
{
    assert forall|c: EntityId| #[trigger] s.fresh(c, now) by {
        if s.by_caller@.contains_key(c) { sum_remove(s.by_caller@, holds(due(now, any())), c); nothing_due_in(s.by_caller@[c]@, now); }
    }
}
proof fn swept(b: ReplayState, a: ReplayState, now: u64, gone: Seq<ReplayEntry>)
    requires b.maps_ok(), b.counted(seq![]), a == (ReplayState { by_caller: a.by_caller, ..b }), hash_map_inv(&a.by_caller),
        a.by_caller@.dom().subset_of(b.by_caller@.dom()),
        forall|p: Cond| #[trigger] cnt(gone, p) == b.many(due(now, p)),
        forall|c: EntityId| #[trigger] b.by_caller@.contains_key(c) ==> exists|v: &mut Inner| #![auto] *v == b.by_caller@[c] && hash_map_inv(final(v)) && thinned(v@, final(v)@, now)
            && a.by_caller@.contains_key(c) == (final(v)@.dom().len() > 0) && (a.by_caller@.contains_key(c) ==> a.by_caller@[c] == *final(v)),
    ensures a.maps_ok(), a.counted(gone), a.less(b, now), forall|c: EntityId| #[trigger] a.fresh(c, now),
{ reveal(ReplayState::less); reveal(ReplayState::counted);
    let (m, n) = (b.by_caller@, a.by_caller@);
    assert forall|c: EntityId| #[trigger] m.contains_key(c) && !n.contains_key(c) implies thinned(m[c]@, Map::empty(), now) by {
        let v = choose|v: &mut Inner| #![auto] *v == m[c] && hash_map_inv(final(v)) && thinned(v@, final(v)@, now)
            && n.contains_key(c) == (final(v)@.dom().len() > 0) && (n.contains_key(c) ==> n[c] == *final(v));
        assert(final(v)@ =~= Map::empty());
    }
    assert forall|p: Cond| #[trigger] b.many(p) == a.many(p) + cnt(gone, p) by {
        assert forall|c: EntityId| #[trigger] m.contains_key(c) implies holds(p)(m[c]) == (if n.contains_key(c) { holds(p)(n[c]) } else { 0 }) + holds(due(now, p))(m[c]) by {
            if n.contains_key(c) { thinned_counts(m[c]@, n[c]@, now, p); } else { thinned_counts(m[c]@, Map::empty(), now, p); }
        }
        sum_split(m, n, holds(p), holds(due(now, p)));
    }
    left(b, a, now);
}
/// What `less` says of single records follows from what it says of each caller.
proof fn left(b: ReplayState, a: ReplayState, now: u64)
    requires a.by_caller@.dom().subset_of(b.by_caller@.dom()),
        forall|c: EntityId| #[trigger] a.by_caller@.contains_key(c) ==> thinned(b.by_caller@[c]@, a.by_caller@[c]@, now),
        forall|c: EntityId| #[trigger] b.by_caller@.contains_key(c) && !a.by_caller@.contains_key(c) ==> thinned(b.by_caller@[c]@, Map::empty(), now),
        forall|p: Cond| #[trigger] a.many(p) <= b.many(p),
    ensures a.less(b, now)
{ reveal(ReplayState::less);
    assert forall|c: EntityId, i: u64| #[trigger] b.has(c, i) && b.at(c, i).expires_at > now implies a.has(c, i) by {
        if !a.by_caller@.contains_key(c) { assert(Map::<u64, ReplayEntry>::empty().contains_key(i)); }
    }
}
proof fn swept_one(b: ReplayState, a: ReplayState, c: EntityId, kept: Inner, now: u64, gone: Seq<ReplayEntry>)
    requires b.maps_ok(), b.counted(seq![]), b.by_caller@.contains_key(c), a == (ReplayState { by_caller: a.by_caller, ..b }), hash_map_inv(&a.by_caller),
        forall|p: Cond| #[trigger] cnt(gone, p) == held(b.by_caller@[c]@, due(now, p)),
        hash_map_inv(&kept), thinned(b.by_caller@[c]@, kept@, now),
        a.by_caller@ == (if kept@.dom().len() > 0 { b.by_caller@.insert(c, kept) } else { b.by_caller@.insert(c, kept).remove(c) }),
    ensures a.maps_ok(), a.counted(gone), a.fresh(c, now),
        forall|x: EntityId, i: u64| #[trigger] a.has(x, i) ==> b.has(x, i) && a.at(x, i) == b.at(x, i),
        forall|x: EntityId, i: u64| #[trigger] b.has(x, i) && b.at(x, i).expires_at > now ==> a.has(x, i),
        a.less(b, now),
{ reveal(ReplayState::less); reveal(ReplayState::counted);
    let (m, n) = (b.by_caller@, a.by_caller@);
    if kept@.dom().len() == 0 { assert(kept@ =~= Map::empty()); assert(n =~= m.remove(c)); }
    assert forall|p: Cond| #[trigger] b.many(p) == a.many(p) + cnt(gone, p) by {
        sum_remove(m, holds(p), c);
        if n.contains_key(c) { sum_insert(m, holds(p), c, n[c]); thinned_counts(m[c]@, n[c]@, now, p); } else { thinned_counts(m[c]@, Map::empty(), now, p); }
    }
    assert forall|x: EntityId, i: u64| #[trigger] b.has(x, i) && b.at(x, i).expires_at > now implies a.has(x, i) by {
        if x == c && !n.contains_key(c) { assert(Map::<u64, ReplayEntry>::empty().contains_key(i)); }
    }
}
proof fn less_again(b: ReplayState, last: ReplayState, a: ReplayState, now: u64, config: AdmissionReplayConfig)
    requires last.less(b, now), a.less(last, now), last.within(config), last.counted(seq![]), a.counted(seq![]),
    ensures a.less(b, now), a.within(config), forall|c: EntityId| #[trigger] a.held_by(c) <= last.held_by(c),
        forall|c: EntityId| #[trigger] last.fresh(c, now) ==> a.fresh(c, now),
        a.external_total <= last.external_total, forall|o: OrgId| #[trigger] count_of(a.by_org@, o) <= count_of(last.by_org@, o),
{ less_more(b, last, a, now); less_within(a, last, now, config); }
proof fn refused(b: ReplayState, a: ReplayState, i: u64, e: ReplayEntry, now: u64, config: AdmissionReplayConfig, who: ReplayPrincipal<'_>, outcome: ReplayOutcome)
    requires a.less(b, now), !(b.has(*who.caller, i) && b.at(*who.caller, i).expires_at > now), a.counted(seq![]), e.external == (*who.acting_org != *who.provider_owner_org),
        outcome is PerCallerCapacityExhausted ==> a.fresh(*who.caller, now) && a.held_by(*who.caller) >= config.max_entries_per_caller,
        !(outcome is PerCallerCapacityExhausted) ==> forall|c: EntityId| #[trigger] a.fresh(c, now),
        outcome is PerOrganizationCapacityExhausted ==> e.external && count_of(a.by_org@, *who.acting_org) >= config.max_entries_per_external_org,
        outcome is ExternalPoolCapacityExhausted ==> e.external && a.external_total >= config.pool(),
        outcome is CapacityExhausted ==> a.total >= config.max_entries,
        outcome.said() is Full,
    ensures step(b.book(), a.book(), call_of(*who.caller, i, e), now as int, Said::Full), a.refused_for(config, who, now, outcome)
{ only_less(b, a, now); counts(a, *who.acting_org); }
proof fn overwritten(b: ReplayState, a: ReplayState, c: EntityId, i: u64, e: ReplayEntry, config: AdmissionReplayConfig)
    requires b.wf(config), a == (ReplayState { by_caller: a.by_caller, ..b }), with(b, a, c, i, e), hash_map_inv(&a.by_caller), hash_map_inv(&a.by_caller@[c]),
        b.has(c, i), b.at(c, i).acting_org == e.acting_org, b.at(c, i).external == e.external,
    ensures a.wf(config)
{ reveal(ReplayState::counted); reveal(ReplayState::within);
    with_counts(b, a, c, i, e, any()); with_counts(b, a, c, i, e, external());
    assert forall|o: OrgId| #[trigger] count_of(a.by_org@, o) == a.many(of(o)) + cnt(Seq::<ReplayEntry>::empty(), of(o)) by {
        with_counts(b, a, c, i, e, of(o)); assert(count_of(b.by_org@, o) == b.many(of(o)) + cnt(Seq::<ReplayEntry>::empty(), of(o)));
    }
    assert forall|o: OrgId| #[trigger] a.many(both(external(), of(o))) <= config.max_entries_per_external_org by {
        with_counts(b, a, c, i, e, both(external(), of(o))); assert(b.many(both(external(), of(o))) <= config.max_entries_per_external_org);
    }
    assert(inner_of(b, c).insert(i, e).dom() =~= inner_of(b, c).dom());
    assert forall|x: EntityId| #[trigger] a.held_by(x) <= config.max_entries_per_caller by { assert(b.held_by(x) <= config.max_entries_per_caller); }
}
/// The counters have room for one more.
proof fn room(s: ReplayState, o: OrgId, config: AdmissionReplayConfig)
    requires s.wf(config), s.total < config.max_entries
    ensures s.total < usize::MAX, s.external_total < usize::MAX, count_of(s.by_org@, o) < usize::MAX
{ counts(s, o); }
proof fn inserted(b: ReplayState, a: ReplayState, c: EntityId, i: u64, e: ReplayEntry, config: AdmissionReplayConfig)
    requires b.wf(config), with(b, a, c, i, e), hash_map_inv(&a.by_caller), hash_map_inv(&a.by_caller@[c]), hash_map_inv(&a.by_org), !b.has(c, i),
        a.total == b.total + 1, a.external_total == b.external_total + if e.external { 1int } else { 0 },
        a.by_org@ == b.by_org@.insert(e.acting_org, (count_of(b.by_org@, e.acting_org) + 1) as usize), count_of(b.by_org@, e.acting_org) < usize::MAX,
        b.total < config.max_entries, b.held_by(c) < config.max_entries_per_caller,
        e.external ==> b.external_total < config.pool() && count_of(b.by_org@, e.acting_org) < config.max_entries_per_external_org,
    ensures a.wf(config)
{
    reveal(ReplayState::within);
    counted_with(b, a, c, i, e);
    with_counts(b, a, c, i, e, any()); with_counts(b, a, c, i, e, external()); counts(b, e.acting_org);
    assert forall|o: OrgId| #[trigger] a.many(both(external(), of(o))) <= config.max_entries_per_external_org by {
        with_counts(b, a, c, i, e, both(external(), of(o))); assert(b.many(both(external(), of(o))) <= config.max_entries_per_external_org);
        tally_le(b.by_caller@, both(external(), of(o)), of(o)); counts(b, o);
    }
    assert forall|x: EntityId| #[trigger] a.held_by(x) <= config.max_entries_per_caller by { assert(b.held_by(x) <= config.max_entries_per_caller); }
}

/// `evict_expired`, without the borrow.
fn sweep(guard: &mut ReplayState, now: Time)
    requires old(guard).maps_ok(), old(guard).counted(seq![]) ensures final(guard).maps_ok(), final(guard).counted(seq![]), final(guard).less(*old(guard), now)
{ guard.reclaim_all(now); }

// Must FAIL to verify: if it passes, the assumptions contradict each other. `cargo nocap check`
// runs it by itself.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use keys;
    // What the assumptions are about, unfolded: a contradiction behind an opaque definition would
    // not show otherwise.
    reveal(vstd::laws_eq::obeys_eq_spec_properties); reveal(vstd::laws_eq::obeys_concrete_eq);
    reveal(ReplayState::less); reveal(ReplayState::counted); reveal(ReplayState::within); reveal(step);
    assert(vstd::laws_eq::obeys_eq_spec_properties::<EntityId>()); assert(vstd::laws_eq::obeys_eq_spec_properties::<OrgId>());
    assert(vstd::laws_eq::obeys_concrete_eq::<EntityId>()); assert(vstd::laws_eq::obeys_concrete_eq::<OrgId>());
    assert(obeys_key_model::<EntityId>()); assert(obeys_key_model::<OrgId>()); assert(obeys_key_model::<u64>());
}
}
