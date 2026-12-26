//! Any sequence of calls to the leaf's guard and limiter, and to the core's. A child of `replay.rs` and
//! of `org_admission_replay.rs`, so that it can read the contracts there; nothing in Net calls it.
use super::*;
verus! {
broadcast use keys;

/// One call to the guard: `AdmissionReplayGuard::admit` or `evict_expired`.
enum Event {
    Admit { caller: EntityId, acting_org: OrgId, owner_org: OrgId, call_id: u64, digest: [u8; 32], expires_at: Time, now: Time },
    Evict { now: Time },
}
impl Event {
    spec fn call(self) -> Call {
        match self {
            Event::Admit { caller, acting_org, owner_org, call_id, digest, expires_at, .. } =>
                Call::Admit { key: (caller.0, call_id), rec: Rec { digest, until: ticks(expires_at), org: acting_org.0, external: acting_org != owner_org } },
            Event::Evict { .. } => Call::Sweep,
        }
    }
    spec fn time(self) -> int { match self { Event::Admit { now, .. } => ticks(now), Event::Evict { now } => ticks(now) } }
}
spec fn calls_of(events: Seq<Event>) -> Seq<Call> { events.map_values(|e: Event| e.call()) }
spec fn times_of(events: Seq<Event>) -> Seq<int> { events.map_values(|e: Event| e.time()) }
spec fn said_of(outcomes: Seq<ReplayOutcome>) -> Seq<Said> { outcomes.map_values(|o: ReplayOutcome| o.said()) }

pub(super) proof fn one_more(books: Seq<Book>, calls: Seq<Call>, times: Seq<int>, says: Seq<Said>, book: Book, call: Call, now: int, said: Said)
    requires history(books, calls, times, says), step(books[calls.len() as int], book, call, now, said)
    ensures history(books.push(book), calls.push(call), times.push(now), says.push(said))
{
    let (b, c, t, s) = (books.push(book), calls.push(call), times.push(now), says.push(said));
    assert forall|i: int| 0 <= i < c.len() implies step(b[i], b[i + 1], #[trigger] c[i], t[i], s[i]) by {
        if i < calls.len() { assert(step(books[i], books[i + 1], calls[i], times[i], says[i])); }
    }
}
/// THEOREM. Take any calls to the guard, in any order and at any times, also at times that go back.
/// If call `i` was admitted, and no call after it up to and including `j` was given a time at or past the
/// expiry that `i` gave, then a call `j` of the same caller with the same call id is not admitted: with the
/// same binding digest it is called a replay, and with another a collision.
/// The invariant holds after any calls if it held before them: the counters are right and no ceiling is exceeded.
fn any_calls(guard: &mut ReplayState, config: &AdmissionReplayConfig, events: Vec<Event>) -> (outcomes: Vec<ReplayOutcome>)
    requires old(guard).wf(*config)
    ensures final(guard).wf(*config), outcomes@.len() == events@.len(),
        forall|i: int, j: int| #![trigger outcomes@[i], outcomes@[j]] {
            &&& unexpired(calls_of(events@), times_of(events@), said_of(outcomes@), i, j)
            &&& events@[j] is Admit && events@[i]->caller == events@[j]->caller && events@[i]->call_id == events@[j]->call_id
        } ==> outcomes@[j] == (if events@[i]->digest == events@[j]->digest { ReplayOutcome::Replay } else { ReplayOutcome::CallIdCollision }),
{
    let mut outcomes: Vec<ReplayOutcome> = Vec::new();
    let ghost all = events@;
    let ghost mut books = seq![guard.book()];
    proof { assert(calls_of(all.take(0)) =~= seq![]); assert(times_of(all.take(0)) =~= seq![]); assert(said_of(outcomes@) =~= seq![]); }
    for event in it: events
        invariant guard.wf(*config), it.seq() == all, outcomes@.len() == it.index(), books[it.index() as int] == guard.book(),
            history(books, calls_of(all.take(it.index() as int)), times_of(all.take(it.index() as int)), said_of(outcomes@)),
    {
        let ghost (n, b, said) = (it.index() as int, *guard, outcomes@);
        let outcome = match &event {
            Event::Admit { caller, acting_org, owner_org, call_id, digest, expires_at, now } =>
                guard.admit(config, ReplayPrincipal { caller, acting_org, provider_owner_org: owner_org }, *call_id, *digest, *expires_at, *now),
            Event::Evict { now } => {
                sweep(guard, *now);
                proof { less_self(b, *now); less_again(b, b, *guard, *now, *config); only_less(b, *guard, *now); }
                ReplayOutcome::CapacityExhausted
            }
        };
        outcomes.push(outcome);
        proof {
            one_more(books, calls_of(all.take(n)), times_of(all.take(n)), said_of(said), guard.book(), event.call(), event.time(), outcome.said());
            books = books.push(guard.book());
            assert(calls_of(all.take(n + 1)) =~= calls_of(all.take(n)).push(event.call()));
            assert(times_of(all.take(n + 1)) =~= times_of(all.take(n)).push(event.time()));
            assert(said_of(outcomes@) =~= said_of(said).push(outcome.said()));
        }
    }
    proof {
        assert(all.take(all.len() as int) =~= all);
        let (calls, times, says) = (calls_of(all), times_of(all), said_of(outcomes@));
        assert forall|i: int, j: int| #![trigger outcomes@[i], outcomes@[j]] {
            &&& unexpired(calls, times, says, i, j)
            &&& all[j] is Admit && all[i]->caller == all[j]->caller && all[i]->call_id == all[j]->call_id
        } implies outcomes@[j] == (if all[i]->digest == all[j]->digest { ReplayOutcome::Replay } else { ReplayOutcome::CallIdCollision }) by {
            assert(calls[i] == all[i].call() && calls[j] == all[j].call());
            at_most_once(books, calls, times, says, i, j);
            assert(says[j] == outcomes@[j].said());
        }
    }
    outcomes
}

/// One question to the limiter, or one failure.
enum Try { May { peer: u64, now: Time }, Failed { peer: u64, now: Time } }
impl Try {
    spec fn ask(self) -> Ask { match self { Try::May { peer, .. } => Ask::May { peer }, Try::Failed { peer, .. } => Ask::Failed { peer } } }
    spec fn time(self) -> int { match self { Try::May { now, .. } => ticks(now), Try::Failed { now, .. } => ticks(now) } }
}
spec fn asks_of(tries: Seq<Try>) -> Seq<Ask> { tries.map_values(|t: Try| t.ask()) }

/// THEOREM. Take any calls to the limiter from the start, in any order, at any times between `t0` and
/// `t1`. If no more peers fail than it may track, then of the attempts of any one peer that it let through, no
/// more fail than the burst, plus the rate for every second from `t0` to `t1`.
fn any_tries(cfg: AdmissionRateLimitConfig, tries: Vec<Try>, Ghost(failing): Ghost<Set<u64>>, Ghost(t0): Ghost<int>, Ghost(t1): Ghost<int>) -> (says: Vec<bool>)
    requires cfg.valid(), failing.len() <= cfg.max_tracked_peers, t0 <= t1,
        forall|i: int| 0 <= i < tries@.len() ==> t0 <= (#[trigger] tries@[i]).time() <= t1,
        forall|i: int| 0 <= i < tries@.len() ==> (#[trigger] tries@[i] matches Try::Failed { peer, .. } ==> failing.contains(peer)),
    ensures says@.len() == tries@.len(),
        forall|p: u64| #[trigger] let_through(asks_of(tries@), says@, p, tries@.len() as int) * ticks_per_sec()
            <= cfg.max_failed_per_peer * ticks_per_sec() + cfg.refill_per_sec * (t1 - t0),
{
    let mut limiter = PeerBuckets { by_peer: HashMap::new() };
    let mut says: Vec<bool> = Vec::new();
    let ghost all = tries@;
    let ghost l = cfg.limits();
    let ghost mut tables = seq![limiter.table()];
    let ghost mut asks = Seq::<Ask>::empty();
    let ghost mut times = Seq::<int>::empty();
    proof { assert(limiter.table() =~= Table::empty()); }
    for t in it: tries
        invariant cfg.valid(), l == cfg.limits(), limiter.wf(cfg), it.seq() == all, says@.len() == it.index(), asks.len() == it.index(), tables[it.index() as int] == limiter.table(), trace(tables, asks, times, says@, l),
            forall|i: int| 0 <= i < it.index() ==> #[trigger] asks[i] == all[i].ask(),
            forall|i: int| 0 <= i < it.index() ==> #[trigger] times[i] == all[i].time(),
    {
        let ghost (n, b, before, said) = (it.index() as int, limiter, tables, says@);
        let allowed = match t {
            Try::May { peer, now } => limiter.may_attempt(cfg, peer, now),
            Try::Failed { peer, now } => { limiter.on_failure(cfg, peer, now); false }
        };
        says.push(allowed);
        proof {
            let (asks1, times1) = (asks, times);
            assert(took(b.table(), limiter.table(), l, t.ask(), t.time(), allowed));
            tables = tables.push(limiter.table()); asks = asks.push(t.ask()); times = times.push(t.time());
            assert forall|i: int| 0 <= i < asks.len() implies took(tables[i], tables[i + 1], l, #[trigger] asks[i], times[i], says@[i]) by {
                if i < n { assert(took(before[i], before[i + 1], l, asks1[i], times1[i], said[i])); }
            }
            assert(tables[0] == before[0]);
        }
    }
    proof {
        assert(asks =~= asks_of(all));
        assert forall|p: u64| #[trigger] let_through(asks, says@, p, all.len() as int) * ticks_per_sec() <= cfg.max_failed_per_peer * ticks_per_sec() + cfg.refill_per_sec * (t1 - t0) by {
            few_peers_are_kept(tables, asks, times, says@, l, failing, p);
            assert forall|i: int| 0 <= i < asks.len() implies t0 <= #[trigger] times[i] <= t1 by { assert(times[i] == all[i].time()); }
            failures_are_bounded(tables, asks, times, says@, l, p, t0, t1);
        }
    }
    says
}
}
