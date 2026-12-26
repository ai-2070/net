//! The leaf's guard as its caller uses it. A child of `replay.rs`, like `calls.rs`.
use super::calls::*;
use super::*;
use crate::org::window::*;
verus! {
broadcast use keys;

/// A call as it reaches `verify_org_admission`, and the wall time when it does.
struct Arrival { pub caller: EntityId, pub acting_org: OrgId, pub owner_org: OrgId, pub call_id: u64, pub digest: [u8; 32], pub expires_ns: u64, pub now_ns: u64, pub skew_secs: u64 }

/// THEOREM. The leaf's guard as its caller uses it, from the start: a proof is checked for its expiry, kept
/// until `retain_until_ms`, and the monotonic time is the wall time in milliseconds. If call `i` was admitted
/// and the time did not go back between `i` and `j`, then as long as any skew that call `j` may be checked
/// with accepts the proof of call `i`, call `j` of the same caller with the same call id is not admitted.
/// The time may be anything before `i`.
fn any_arrivals(config: &AdmissionReplayConfig, arrivals: Vec<Arrival>) -> (admitted: Vec<bool>)
    ensures admitted@.len() == arrivals@.len(),
        forall|i: int, j: int| #![trigger admitted@[i], admitted@[j]] {
            &&& 0 <= i < j < arrivals@.len() && admitted@[i]
            &&& forall|m: int, n: int| i <= m <= n <= j ==> (#[trigger] arrivals@[m]).now_ns <= (#[trigger] arrivals@[n]).now_ns
            &&& arrivals@[i].caller == arrivals@[j].caller && arrivals@[i].call_id == arrivals@[j].call_id
            &&& acceptable(arrivals@[i].expires_ns, arrivals@[j].now_ns, arrivals@[j].skew_secs)
        } ==> !admitted@[j],
{
    let mut guard = new_state();
    let mut admitted: Vec<bool> = Vec::new();
    let ghost all = arrivals@;
    let ghost mut books = seq![guard.book()];
    let ghost mut calls = Seq::<Call>::empty();
    let ghost mut times = Seq::<int>::empty();
    let ghost mut says = Seq::<Said>::empty();
    proof { empty_is_sound(guard, *config); }
    for a in it: arrivals
        invariant guard.wf(*config), it.seq() == all, calls.len() == it.index(), admitted@.len() == it.index(), books[it.index() as int] == guard.book(),
            history(books, calls, times, says),
            forall|m: int| 0 <= m < it.index() ==> #[trigger] times[m] == all[m].now_ns / 1_000_000,
            forall|m: int| 0 <= m < it.index() ==> (#[trigger] admitted@[m] <==> says[m] is Admitted),
            forall|m: int| 0 <= m < it.index() ==> (#[trigger] calls[m] is Admit <==> acceptable(all[m].expires_ns, all[m].now_ns, all[m].skew_secs)),
            forall|m: int| 0 <= m < it.index() && !(calls[m] is Admit) ==> !#[trigger] admitted@[m],
            forall|m: int| 0 <= m < it.index() && (#[trigger] calls[m]) is Admit ==> calls[m]->key == (all[m].caller.0, all[m].call_id)
                && calls[m]->rec.until == retained(all[m].expires_ns, all[m].now_ns, all[m].now_ns / 1_000_000),
    {
        let now_ms = a.now_ns / 1_000_000;
        let ghost (mut call, mut said) = (Call::Sweep, Said::Full);
        let ghost b = guard;
        let ok = match check_proof_expiry_at(a.expires_ns, a.now_ns, a.skew_secs) {
            Ok(()) => {
                let expires_at = retain_until_ms(a.expires_ns, a.now_ns, now_ms);
                let who = ReplayPrincipal { caller: &a.caller, acting_org: &a.acting_org, provider_owner_org: &a.owner_org };
                let outcome = guard.admit(config, who, a.call_id, a.digest, expires_at, now_ms);
                proof {
                    call = Call::Admit { key: (a.caller.0, a.call_id), rec: Rec { digest: a.digest, until: expires_at as int, org: a.acting_org.0, external: a.acting_org != a.owner_org } };
                    said = outcome.said();
                }
                match outcome { ReplayOutcome::Admitted => true, _ => false }
            }
            Err(_) => {
                proof { less_self(b, now_ms); only_less(b, b, now_ms); }
                false
            }
        };
        admitted.push(ok);
        proof {
            one_more(books, calls, times, says, guard.book(), call, now_ms as int, said);
            books = books.push(guard.book()); calls = calls.push(call); times = times.push(now_ms as int); says = says.push(said);
        }
    }
    proof {
        assert forall|i: int, j: int| #![trigger admitted@[i], admitted@[j]] {
            &&& 0 <= i < j < all.len() && admitted@[i]
            &&& forall|m: int, n: int| i <= m <= n <= j ==> (#[trigger] all[m]).now_ns <= (#[trigger] all[n]).now_ns
            &&& all[i].caller == all[j].caller && all[i].call_id == all[j].call_id
            &&& acceptable(all[i].expires_ns, all[j].now_ns, all[j].skew_secs)
        } implies !admitted@[j] by {
            assert(calls[i] is Admit);
            one_clock_will_do(all[i].expires_ns, all[i].now_ns, all[i].skew_secs, all[j].now_ns, all[j].skew_secs);
            if calls[j] is Admit {
                assert forall|m: int| i < m <= j implies #[trigger] times[m] < calls[i]->rec.until by { assert(all[m].now_ns <= all[j].now_ns); }
                at_most_once(books, calls, times, says, i, j);
            }
        }
    }
    admitted
}

/// The state a guard starts with: what the derived `Default` gives, written out.
fn new_state() -> (guard: ReplayState)
    ensures hash_map_inv(&guard.by_caller) && hash_map_inv(&guard.by_org), guard.by_caller@ == Callers::empty(), guard.by_org@ == Map::<OrgId, usize>::empty(), guard.total == 0, guard.external_total == 0
{ ReplayState { by_caller: HashMap::new(), total: 0, by_org: HashMap::new(), external_total: 0 } }
proof fn empty_is_sound(guard: ReplayState, config: AdmissionReplayConfig)
    requires hash_map_inv(&guard.by_caller) && hash_map_inv(&guard.by_org), guard.by_caller@ == Callers::empty(), guard.by_org@ == Map::<OrgId, usize>::empty(), guard.total == 0, guard.external_total == 0
    ensures guard.wf(config)
{
    reveal(ReplayState::counted); reveal(ReplayState::within);
}

/// THEOREM. The ceilings of the leaf's guard, in any state it can be in. All callers together hold no more
/// than `max_entries`, and those of other orgs than the provider's own no more than that less the reserve.
/// No caller holds more than `max_entries_per_caller`. No org holds more than `max_entries_per_external_org`
/// of the records it was charged as an external one for.
proof fn ceilings(guard: ReplayState, config: AdmissionReplayConfig, caller: EntityId, org: OrgId)
    requires guard.wf(config)
    ensures guard.many(any()) <= config.max_entries, guard.many(external()) <= config.pool(),
        guard.held_by(caller) <= config.max_entries_per_caller, guard.many(both(external(), of(org))) <= config.max_entries_per_external_org
{ reveal(ReplayState::within); assert(guard.held_by(caller) <= config.max_entries_per_caller); assert(guard.many(both(external(), of(org))) <= config.max_entries_per_external_org); }

/// THEOREM. The leaf refuses a call for want of room only if a ceiling that applies to it is full, of records
/// that have not expired. For the ceiling of a caller these are the caller's own, for that of an org the
/// org's.
fn no_room(guard: &mut ReplayState, config: &AdmissionReplayConfig, who: ReplayPrincipal<'_>, call_id: u64, digest: [u8; 32], expires_at: u64, now: u64) -> (outcome: ReplayOutcome)
    requires old(guard).wf(*config)
    ensures final(guard).wf(*config), ({
        let external_call = *who.acting_org != *who.provider_owner_org;
        let all_fresh = forall|c: EntityId| #[trigger] final(guard).fresh(c, now);
        match outcome {
            ReplayOutcome::PerCallerCapacityExhausted => final(guard).fresh(*who.caller, now) && final(guard).held_by(*who.caller) == config.max_entries_per_caller,
            ReplayOutcome::PerOrganizationCapacityExhausted => all_fresh && external_call && final(guard).many(of(*who.acting_org)) >= config.max_entries_per_external_org,
            ReplayOutcome::ExternalPoolCapacityExhausted => all_fresh && external_call && final(guard).many(external()) == config.pool(),
            ReplayOutcome::CapacityExhausted => all_fresh && final(guard).many(any()) == config.max_entries,
            _ => true,
        }
    })
{
    let outcome = guard.admit(config, who, call_id, digest, expires_at, now);
    proof { ceilings(*guard, *config, *who.caller, *who.acting_org); }
    outcome
}

/// THEOREM. What is reserved for the provider's own org cannot be used up by others: a call is refused
/// because the guard is full only if as many records as are reserved, none of them expired, were charged to
/// the org that was the provider's own when they were made.
proof fn reserve_holds(guard: ReplayState, config: AdmissionReplayConfig, who: ReplayPrincipal<'_>, now: u64)
    requires guard.wf(config), config.owner_reserved_entries <= config.max_entries, guard.refused_for(config, who, now, ReplayOutcome::CapacityExhausted)
    ensures guard.many(internal()) >= config.owner_reserved_entries, forall|c: EntityId| #[trigger] guard.fresh(c, now)
{ reveal(ReplayState::within); tally_two(guard.by_caller@, internal(), external()); }

/// The two configurations that ship are valid, and a call can be admitted.
fn shipped() {
    let config = AdmissionReplayConfig {
        max_entries: DEFAULT_MAX_REPLAY_ENTRIES, max_entries_per_caller: DEFAULT_MAX_REPLAY_ENTRIES_PER_CALLER,
        owner_reserved_entries: DEFAULT_OWNER_RESERVED_REPLAY_ENTRIES, max_entries_per_external_org: DEFAULT_MAX_REPLAY_ENTRIES_PER_EXTERNAL_ORG,
    };
    let limits = AdmissionRateLimitConfig { max_failed_per_peer: DEFAULT_MAX_FAILED_ADMISSIONS_PER_PEER, refill_per_sec: DEFAULT_FAILED_ADMISSION_REFILL_PER_SEC, max_tracked_peers: DEFAULT_MAX_RATE_LIMITED_PEERS };
    let mut guard = new_state();
    proof { empty_is_sound(guard, config); assert(limits.valid()); }
    let (caller, org, owner) = (EntityId([1; 32]), OrgId([2; 32]), OrgId([3; 32]));
    let who = ReplayPrincipal { caller: &caller, acting_org: &org, provider_owner_org: &owner };
    let ghost b = guard;
    let first = guard.admit(&config, who, 7, [4; 32], 10, 1);
    proof { reveal(step); reveal(ReplayState::within); assert(!b.book().contains_key((caller.0, 7u64))); }
    let again = guard.admit(&config, who, 7, [4; 32], 10, 9);
    assert(first is Admitted ==> again is Replay);
}
}
