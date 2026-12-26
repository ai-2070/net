//! The order in which the floor store logs what it accepted.
use vstd::prelude::*;
use crate::floor_queue::*;
use crate::floor_rules::FloorAcceptance;
verus! {
// ASSUMPTION: `to_vec` clones each element, in order. This is what vstd says of `Vec::clone`, and
// it says nothing of `to_vec`.
pub assume_specification<T: Clone> [<[T]>::to_vec] (s: &[T]) -> (r: Vec<T>)
    ensures r@.len() == s@.len(), forall|i: int| 0 <= i < s@.len() ==> cloned::<T>(#[trigger] s@[i], r@[i]);

impl Queue {
    pub(crate) open spec fn wf(&self) -> bool { self.logged + self.pending@.len() <= MAX_LOGGED_FLOORS }
    /// One more fact can be logged.
    pub(crate) open spec fn takes(&self, fact: Seq<u8>) -> bool { self.logged + self.pending@.len() < MAX_LOGGED_FLOORS && fact.len() <= MAX_FACT_BYTES }
    /// The pending facts, as bytes.
    pub(crate) open spec fn waiting(&self) -> Seq<Seq<u8>> { self.pending@.map_values(|p: PendingFact| p.bytes@) }
}
pub(crate) proof fn pushed(before: Queue, after: Queue, fact: Seq<u8>)
    requires after.pending@.len() == before.pending@.len() + 1, after.pending@.last().bytes@ =~= fact, after.pending@.drop_last() =~= before.pending@
    ensures after.waiting() == before.waiting().push(fact)
{
    assert forall|i: int| 0 <= i < before.pending@.len() implies after.pending@[i] == before.pending@[i] by { assert(after.pending@.drop_last()[i] == after.pending@[i]); }
    assert(after.waiting() =~= before.waiting().push(fact));
}

/// What happens to the store, one step for each time it holds the queue. `Accept` is a commit of
/// either kind, with what the registry said. A write begins and ends apart, and facts are accepted
/// in between; `End` tells whether the disk took it. Only one write is under way at a time, which the
/// lock on the log sees to: a `Begin` during a write, and an `End` without one, do nothing here.
pub(crate) enum Step { Accept { fact: Vec<u8>, said: Result<FloorAcceptance, ()> }, Begin, End { written: bool } }
/// The facts the registry accepted in the first `n` steps, in that order.
pub(crate) open spec fn accepted_in(steps: Seq<Step>, n: int) -> Seq<Seq<u8>> decreases n {
    if n <= 0 { Seq::empty() } else {
        match steps[n - 1] {
            Step::Accept { fact, said: Ok(a) } if a.accepted => accepted_in(steps, n - 1).push(fact@),
            _ => accepted_in(steps, n - 1),
        }
    }
}
pub(crate) open spec fn bytes_of(facts: Seq<Vec<u8>>) -> Seq<Seq<u8>> { facts.map_values(|b: Vec<u8>| b@) }

/// THEOREM. Open a store on any log within its cap and take any steps. Unless `lost` says that a fact
/// was too long or one too many, the log and then the queue are exactly the facts that were in the log
/// and then those the registry accepted, in the order it accepted them. So when `all_logged` says yes,
/// the log is that sequence.
pub(crate) fn log_is_what_was_accepted(opened: Vec<Vec<u8>>, steps: &Vec<Step>) -> (r: (Vec<Vec<u8>>, Queue, bool))
    requires opened@.len() <= MAX_LOGGED_FLOORS
    ensures !r.1.lost ==> bytes_of(r.0@) + r.1.waiting() == bytes_of(opened@) + accepted_in(steps@, steps@.len() as int),
        r.2 ==> bytes_of(r.0@) == bytes_of(opened@) + accepted_in(steps@, steps@.len() as int),
        r.0@.len() == r.1.logged <= MAX_LOGGED_FLOORS,
{
    let ghost first = bytes_of(opened@);
    let mut log = opened;
    let mut queue = Queue { logged: log.len(), pending: Vec::new(), lost: false, write_owed: false };
    let mut writing: Option<Vec<Vec<u8>>> = None;
    let mut i = 0;
    proof { assert(bytes_of(log@) + queue.waiting() =~= first + accepted_in(steps@, 0)); }
    while i < steps.len()
        invariant i <= steps@.len(), queue.wf(), log@.len() == queue.logged,
            first == bytes_of(opened@), !queue.lost ==> bytes_of(log@) + queue.waiting() == first + accepted_in(steps@, i as int),
            writing matches Some(w) ==> w@.len() <= queue.pending@.len() && bytes_of(w@) == queue.waiting().take(w@.len() as int),
        decreases steps@.len() - i
    {
        let ghost (log0, waiting0) = (bytes_of(log@), queue.waiting());
        match &steps[i] {
            Step::Accept { fact, said } => {
                let said = match said { Ok(a) => Ok(*a), Err(()) => Err(()) };
                let r = queue.accept(fact.as_slice(), || -> (x: Result<FloorAcceptance, ()>) ensures x == said { said });
                proof {
                    assert(queue.waiting().len() == queue.pending@.len());
                    let before = accepted_in(steps@, i as int);
                    assert((log0 + waiting0).push(fact@) =~= log0 + waiting0.push(fact@));
                    assert((first + before).push(fact@) =~= first + before.push(fact@));
                    if writing is Some { let n = writing->0@.len() as int; assert(waiting0.push(fact@).take(n) =~= waiting0.take(n)); }
                }
            }
            Step::Begin => if writing.is_none() {
                let facts = queue.pending_facts();
                proof { assert(bytes_of(facts@).len() == queue.waiting().len()); assert(queue.waiting().take(facts@.len() as int) =~= queue.waiting()); }
                writing = Some(facts);
            },
            Step::End { written } => {
                if let Some(mut added) = writing {
                    if *written {
                        let n = added.len();
                        let ghost was = added@;
                        let ghost old_log = log@;
                        log.append(&mut added);
                        queue.landed(n, log.len());
                        proof {
                            assert(bytes_of(log@) =~= log0 + bytes_of(was));
                            assert(waiting0.take(n as int) + waiting0.skip(n as int) =~= waiting0);
                            assert(bytes_of(log@) + queue.waiting() =~= log0 + waiting0);
                        }
                    }
                }
                writing = None;
            }
        }
        i += 1;
    }
    let all = queue.all_logged();
    proof { if all { assert(bytes_of(log@) + queue.waiting() =~= bytes_of(log@)); } }
    (log, queue, all)
}

// Must FAIL to verify, as the one in `grants.rs`.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use vstd::std_specs::vec::group_vec_axioms;
    assert(forall|s: &[u8], r: Vec<u8>| #[trigger] call_ensures(<[u8]>::to_vec, (s,), r) ==> r@ =~= s@);
}
}
