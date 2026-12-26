//! What the ceilings of the core's guard are, and what they leave to others. A child of
//! `org_admission_replay.rs`, like `calls.rs`.
use super::calls::*;
use super::*;
verus! {
broadcast use keys;

/// The state a guard starts with: what the derived `Default` gives, written out.
fn new_state() -> (guard: ReplayState)
    ensures hash_map_inv(&guard.by_caller) && hash_map_inv(&guard.by_org), guard.by_caller@ == Callers::empty(), guard.by_org@ == Map::<OrgId, usize>::empty(), guard.total == 0, guard.external_total == 0
{ ReplayState { by_caller: HashMap::new(), total: 0, by_org: HashMap::new(), external_total: 0, by_expiry: BinaryHeap::new() } }
proof fn empty_is_sound(guard: ReplayState, config: AdmissionReplayConfig)
    requires hash_map_inv(&guard.by_caller) && hash_map_inv(&guard.by_org), guard.by_caller@ == Callers::empty(), guard.by_org@ == Map::<OrgId, usize>::empty(), guard.total == 0, guard.external_total == 0
    ensures guard.wf(config)
{
    reveal(ReplayState::counted); reveal(ReplayState::within);
}

/// THEOREM. The ceilings of the core's guard, in any state it can be in: all callers together hold no more
/// than `max_entries`, and those of other orgs than the provider's own no more than that less the reserve.
proof fn ceilings(guard: ReplayState, config: AdmissionReplayConfig)
    requires guard.wf(config) ensures guard.many(any()) <= config.max_entries, guard.many(external()) <= config.pool()
{ reveal(ReplayState::within); }

/// THEOREM. The core refuses a call for want of room only if nothing it holds has expired and a ceiling that
/// applies to the call is full. For the shares of a caller and of an org, the guard is also as full as
/// `fair_share_from_percent` says. And after it admitted a call, neither the caller nor its external org
/// holds more than its share, unless the guard was not that full, or more than 256 windows had closed whose
/// records were still there.
fn no_room(guard: &mut ReplayState, config: &AdmissionReplayConfig, who: ReplayPrincipal<'_>, call_id: u64, digest: [u8; 32], expires_at: Instant, now: Instant) -> (outcome: ReplayOutcome)
    requires old(guard).wf(*config)
    ensures final(guard).wf(*config), ({
        let external_call = *who.acting_org != *who.provider_owner_org;
        let all_fresh = forall|c: EntityId| #[trigger] final(guard).fresh(c, now);
        let (total, external_total) = (final(guard).many(any()) as int, final(guard).many(external()) as int);
        let shares = config.shares(total, external_total, external_call);
        let room = !config.shares(total - 1, external_total - 1, external_call) || old(guard).due_records(now) > 256;
        match outcome {
            ReplayOutcome::PerCallerCapacityExhausted => all_fresh && shares && final(guard).held_by(*who.caller) >= config.max_entries_per_caller,
            ReplayOutcome::PerOrganizationCapacityExhausted => all_fresh && shares && external_call && final(guard).many(of(*who.acting_org)) >= config.max_entries_per_external_org,
            ReplayOutcome::ExternalPoolCapacityExhausted => all_fresh && external_call && external_total == config.pool(),
            ReplayOutcome::CapacityExhausted => all_fresh && total == config.max_entries,
            ReplayOutcome::Admitted => (final(guard).held_by(*who.caller) <= config.max_entries_per_caller || room)
                && (external_call ==> final(guard).many(of(*who.acting_org)) <= config.max_entries_per_external_org || room),
            _ => true,
        }
    })
{
    let outcome = guard.admit(config, who, call_id, digest, expires_at, now);
    proof { ceilings(*guard, *config); }
    outcome
}

/// THEOREM. What is reserved for the provider's own org cannot be used up by others: a call is refused
/// because the guard is full only if as many records as are reserved, none of them expired, were charged to
/// the org that was the provider's own when they were made.
proof fn reserve_holds(guard: ReplayState, config: AdmissionReplayConfig, who: ReplayPrincipal<'_>, now: Instant)
    requires guard.wf(config), config.owner_reserved_entries <= config.max_entries, guard.refused_for(config, who, now, ReplayOutcome::CapacityExhausted)
    ensures guard.many(internal()) >= config.owner_reserved_entries, forall|c: EntityId| #[trigger] guard.fresh(c, now)
{ reveal(ReplayState::within); tally_two(guard.by_caller@, internal(), external()); }

/// The configurations that ship are valid, and a call can be admitted.
fn shipped(now: Instant, later: Instant) requires nanos(now) < nanos(later) {
    let config = AdmissionReplayConfig {
        max_entries: DEFAULT_MAX_REPLAY_ENTRIES, max_entries_per_caller: DEFAULT_MAX_REPLAY_ENTRIES_PER_CALLER,
        owner_reserved_entries: DEFAULT_OWNER_RESERVED_REPLAY_ENTRIES, max_entries_per_external_org: DEFAULT_MAX_REPLAY_ENTRIES_PER_EXTERNAL_ORG,
        fair_share_from_percent: DEFAULT_FAIR_SHARE_FROM_PERCENT,
    };
    let limits = AdmissionRateLimitConfig { max_failed_per_peer: DEFAULT_MAX_FAILED_ADMISSIONS_PER_PEER, refill_per_sec: DEFAULT_FAILED_ADMISSION_REFILL_PER_SEC, max_tracked_peers: DEFAULT_MAX_RATE_LIMITED_PEERS };
    let mut guard = new_state();
    proof { empty_is_sound(guard, config); assert(limits.valid()); }
    let (caller, org, owner) = (EntityId([1; 32]), OrgId([2; 32]), OrgId([3; 32]));
    let who = ReplayPrincipal { caller: &caller, acting_org: &org, provider_owner_org: &owner };
    let first = guard.admit(&config, who, 7, [4; 32], later, now);
    proof { reveal(step); }
    let again = guard.admit(&config, who, 7, [4; 32], later, now);
    assert(first is Admitted ==> again is Replay);
}
}
