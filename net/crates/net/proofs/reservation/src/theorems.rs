//! What follows from the rules in `rules.rs`, whatever a node hears.
use crate::adapter::net::behavior::fold::reservation::*;
use crate::adapter::net::behavior::fold::state::*;
use crate::rules::*;
use vstd::prelude::*;
verus! {
proof fn one_more(r: u64, e: Option<Claim>, events: Seq<Event>, n: int)
    requires 0 <= n < events.len()
    ensures before(r, e, events, n + 1) == after(r, before(r, e, events, n), events[n])
{ assert(events.take(n + 1).drop_last() =~= events.take(n)); }
proof fn all_of(r: u64, e: Option<Claim>, events: Seq<Event>)
    ensures before(r, e, events, events.len() as int) == run(r, e, events), before(r, e, events, 0) == e
{ assert(events.take(events.len() as int) =~= events); assert(events.take(0).len() == 0); }

/// `holder` holds the resource by this entry.
pub open spec fn holds(e: Option<Claim>, holder: u64) -> bool { e matches Some(c) && c.publisher == holder && c.holder() == Some(holder) }

/// While `events` happen, the entry does not leave the fold, `holder` announces no release, and nobody
/// else is heard at or after the deadline that the entry has at that time.
pub open spec fn left_to(r: u64, e: Option<Claim>, events: Seq<Event>, holder: u64) -> bool {
    forall|i: int| 0 <= i < events.len() ==> match #[trigger] events[i] {
        Event::Gone => false,
        Event::Hear { claim, at, .. } => if claim.publisher == holder { claim.holder() is Some } else {
            before(r, e, events, i) matches Some(c) ==> c.fresh(at as int) },
    }
}
/// THEOREM. No takeover. While a node holds a resource, nobody else's announcement changes the entry,
/// and the node still holds it in the end. This asks that the entry does not leave the fold, that the
/// holder does not announce that the resource is free, and that the clock of whoever keeps the entry
/// is before the deadline, if the entry is a reservation, whenever another's announcement arrives. An
/// entry with a job has no deadline.
pub proof fn no_takeover(r: u64, e: Option<Claim>, events: Seq<Event>, holder: u64)
    requires holds(e, holder), left_to(r, e, events, holder),
    ensures holds(run(r, e, events), holder),
        forall|i: int| 0 <= i < events.len() ==> (#[trigger] events[i] matches Event::Hear { claim, .. } && claim.publisher != holder
            ==> before(r, e, events, i + 1) == before(r, e, events, i)),
{
    held_throughout(r, e, events, holder, events.len() as int);
    all_of(r, e, events);
    assert forall|i: int| 0 <= i < events.len() && (#[trigger] events[i] matches Event::Hear { claim, .. } && claim.publisher != holder)
        implies before(r, e, events, i + 1) == before(r, e, events, i) by { held_throughout(r, e, events, holder, i); one_more(r, e, events, i); }
}
proof fn held_throughout(r: u64, e: Option<Claim>, events: Seq<Event>, holder: u64, n: int)
    requires holds(e, holder), left_to(r, e, events, holder), 0 <= n <= events.len()
    ensures holds(before(r, e, events, n), holder)
    decreases n
{
    if n == 0 { all_of(r, e, events); } else {
        held_throughout(r, e, events, holder, n - 1); one_more(r, e, events, n - 1); let _ = events[n - 1];
    }
}

/// Any rule by which a node decides from what it hears who holds a resource: what it remembers at the
/// start, what it remembers after it heard a claim when its clock showed a time, and who holds the
/// resource then. It may remember anything.
#[verifier::reject_recursive_types(M)]
pub ghost struct Rule<M> { pub start: M, pub hears: spec_fn(M, Claim, u64) -> M, pub holder: spec_fn(M) -> Option<u64> }
impl<M> Rule<M> {
    /// Who holds the resource after two claims, the first heard at `at` and the second at `later`.
    pub open spec fn holder_after(self, first: Claim, at: u64, second: Claim, later: u64) -> Option<u64> {
        (self.holder)((self.hears)((self.hears)(self.start, first, at), second, later))
    }
    /// A node that reserved the resource and was alone with it for `quiet` microseconds keeps it until
    /// its deadline, whatever another then announces.
    pub open spec fn keeps_holders(self, r: u64, quiet: nat) -> bool {
        forall|held: Claim, other: Claim, at: u64, later: u64| reserves(r, held) && reserves(r, other) && other.publisher != held.publisher
            && at + quiet <= later && held.fresh(later as int) ==> #[trigger] self.holder_after(held, at, other, later) == Some(held.publisher)
    }
}
/// `c` is a reservation of `r` for its publisher.
pub open spec fn reserves(r: u64, c: Claim) -> bool { concerns(r, c) && c.own() && c.about.state is Reserved }
/// The rule of the fold for what it hears.
pub open spec fn fold_rule(r: u64) -> Rule<Option<Claim>> {
    Rule {
        start: None,
        hears: |e: Option<Claim>, claim: Claim, at: u64| after(r, e, Event::Hear { claim, at, own: false }),
        holder: |e: Option<Claim>| match e { Some(c) => c.holder(), None => None },
    }
}
/// THEOREM. No tie-break. Whatever rule nodes follow, and whatever they remember: if it never takes a
/// resource from a node that reserved it and was alone with it for `quiet` microseconds, then two nodes
/// that hear the same two claims in opposite order, that far apart, believe in different holders. So a
/// rule by which nodes always agree lets some claimant take a resource that another held undisturbed.
/// The two nodes may even follow different rules.
pub proof fn no_tie_break<M, N>(r: u64, one: Rule<M>, other: Rule<N>, a: Claim, b: Claim, at: u64, later: u64, quiet: nat)
    requires one.keeps_holders(r, quiet), other.keeps_holders(r, quiet), reserves(r, a), reserves(r, b), a.publisher != b.publisher,
        at + quiet <= later, a.fresh(later as int), b.fresh(later as int),
    ensures one.holder_after(a, at, b, later) == Some(a.publisher), other.holder_after(b, at, a, later) == Some(b.publisher),
        one.holder_after(a, at, b, later) != other.holder_after(b, at, a, later),
{}
/// THEOREM. The fold keeps holders, even one that was not alone for any time. So the theorem above is
/// about it: two nodes that hear two reservations in opposite order believe in different holders.
pub proof fn the_fold_keeps_holders(r: u64) ensures fold_rule(r).keeps_holders(r, 0) {}

/// THEOREM. Two views stay two. One node has the entry of `a` and another that of `b`, for the same
/// resource. As long as both renew in time and neither releases it, each node goes on believing in its
/// holder, whatever else it hears.
pub proof fn both_believed(r: u64, one: (Option<Claim>, Seq<Event>), other: (Option<Claim>, Seq<Event>), a: u64, b: u64)
    requires a != b, holds(one.0, a), left_to(r, one.0, one.1, a), holds(other.0, b), left_to(r, other.0, other.1, b)
    ensures holds(run(r, one.0, one.1), a), holds(run(r, other.0, other.1), b), run(r, one.0, one.1) != run(r, other.0, other.1)
{ no_takeover(r, one.0, one.1, a); no_takeover(r, other.0, other.1, b); }

/// `c` is what `node` announced of `r`, and can be taken: it names nobody else.
pub open spec fn says(r: u64, node: u64, c: Claim) -> bool { concerns(r, c) && c.publisher == node && c.own() }
/// `top` is the last word over `c`: it is `c`, or it is later and not about an earlier acquisition.
pub open spec fn tops(top: Claim, c: Claim) -> bool {
    c == top || c.generation < top.generation && !earlier_acquisition(c.about.state, top.about.state)
}
/// Nobody but `node` is heard, or `node` holds the resource from the start, announces no release, and
/// every deadline it names is after every time at which another is heard.
pub open spec fn undisputed(r: u64, e: Option<Claim>, events: Seq<Event>, node: u64) -> bool {
    ||| forall|i: int| 0 <= i < events.len() ==> (#[trigger] events[i] matches Event::Hear { claim, .. } ==> claim.publisher == node)
    ||| holds(e, node) && forall|i: int, c: Claim| 0 <= i < events.len() && #[trigger] said(r, e, events, node, c)
            ==> c.holder() is Some && (#[trigger] events[i] matches Event::Hear { claim, at, .. } ==> (claim.publisher != node ==> c.fresh(at as int)))
}
/// `c` is the entry at the start, or `node` is heard to say it.
pub open spec fn said(r: u64, e: Option<Claim>, events: Seq<Event>, node: u64, c: Claim) -> bool {
    e == Some(c) || says(r, node, c) && exists|i: int| 0 <= i < events.len() && (#[trigger] events[i] matches Event::Hear { claim, .. } && claim == c)
}
/// What a node has to have heard to end with `top`, in whatever order.
pub open spec fn settles(r: u64, e: Option<Claim>, events: Seq<Event>, top: Claim) -> bool {
    &&& says(r, top.publisher, top) && said(r, e, events, top.publisher, top)
    &&& e matches Some(c) ==> says(r, top.publisher, c)
    &&& forall|c: Claim| #[trigger] said(r, e, events, top.publisher, c) ==> tops(top, c)
    &&& undisputed(r, e, events, top.publisher)
    &&& forall|i: int| 0 <= i < events.len() ==> match #[trigger] events[i] {
        Event::Gone => false,
        Event::Hear { claim, own, .. } => claim.publisher == top.publisher ==> !own,
    }
}
proof fn settling(r: u64, e: Option<Claim>, events: Seq<Event>, top: Claim, n: int)
    requires settles(r, e, events, top), 0 <= n <= events.len()
    ensures
        before(r, e, events, n) matches Some(c) ==> said(r, e, events, top.publisher, c) && says(r, top.publisher, c),
        holds(e, top.publisher) ==> before(r, e, events, n) is Some,
        (e == Some(top) || exists|i: int| 0 <= i < n && (#[trigger] events[i] matches Event::Hear { claim, .. } && claim == top)) ==> before(r, e, events, n) == Some(top),
    decreases n
{
    all_of(r, e, events);
    if n > 0 {
        settling(r, e, events, top, n - 1); one_more(r, e, events, n - 1);
        let b = before(r, e, events, n - 1);
        match events[n - 1] {
            Event::Hear { claim, at, .. } => {
                if claim.publisher == top.publisher {
                    if says(r, top.publisher, claim) { assert(said(r, e, events, top.publisher, claim)); }
                } else if b is Some { assert(said(r, e, events, top.publisher, b->0)); }
            }
            Event::Gone => {}
        }
    }
}
/// THEOREM. The order does not matter, nor do repeats. Take what one node announces of a resource, in
/// any order, any number of times and with any losses. If its last announcement arrives at a peer, it is
/// the entry there in the end, whatever was lost before it. This asks that the entry does not leave the
/// fold, that two announcements with the same generation are the same, that the last one is not about an
/// earlier acquisition than another, and that either no other node announces anything of the resource, or the
/// node holds it from the start and does not release it, and every deadline it names is after all the
/// times at which others are heard.
pub proof fn last_word_wins(r: u64, e: Option<Claim>, events: Seq<Event>, top: Claim)
    requires settles(r, e, events, top) ensures run(r, e, events) == Some(top)
{ settling(r, e, events, top, events.len() as int); all_of(r, e, events); }

/// THEOREM. A release is not lost if it overtakes its claim. Take a claim that a peer would take now.
/// If the claimant's later release arrives instead, the resource is free there, and the claim changes
/// nothing when it arrives after it, at whatever time. This asks that the release is not about an
/// earlier acquisition than the entry there was.
pub proof fn release_first(r: u64, e: Option<Claim>, claim: Claim, release: Claim, at: u64, later: u64)
    requires says(r, claim.publisher, claim), says(r, claim.publisher, release), claim.holder() is Some, release.holder() is None,
        claim.generation < release.generation, !(heard_verdict(e, claim, at) is Reject),
        e matches Some(c) ==> !earlier_acquisition(c.about.state, release.about.state),
    ensures run(r, e, seq![Event::Hear { claim: release, at, own: false }, Event::Hear { claim, at: later, own: false }]) == Some(release)
{
    let events = seq![Event::Hear { claim: release, at, own: false }, Event::Hear { claim, at: later, own: false }];
    all_of(r, e, events); one_more(r, e, events, 0); one_more(r, e, events, 1);
}

/// THEOREM. Two nodes agree. They have the same publisher, generation and state for a resource in the
/// end, if the last announcement of its holder reached both as `last_word_wins` asks. They may have
/// started differently, missed different announcements of the holder, heard different ones of others,
/// all in different orders, and their clocks may differ.
pub proof fn nodes_agree(r: u64, one: (Option<Claim>, Seq<Event>), other: (Option<Claim>, Seq<Event>), top: Claim)
    requires settles(r, one.0, one.1, top), settles(r, other.0, other.1, top)
    ensures run(r, one.0, one.1) == run(r, other.0, other.1)
{ last_word_wins(r, one.0, one.1, top); last_word_wins(r, other.0, other.1, top); }

/// THEOREM. An announcement that was taken is not taken again, whatever arrived since, as long as the
/// entry was its publisher's all the time.
pub proof fn never_twice(r: u64, e: Option<Claim>, events: Seq<Event>, again: Claim, at: u64, own: bool)
    requires e == Some(again),
        forall|i: int| 0 <= i <= events.len() ==> (#[trigger] before(r, e, events, i) matches Some(c) && c.publisher == again.publisher),
    ensures after(r, run(r, e, events), Event::Hear { claim: again, at, own }) == run(r, e, events)
{ rises(r, e, events, again, events.len() as int); all_of(r, e, events); }
proof fn rises(r: u64, e: Option<Claim>, events: Seq<Event>, again: Claim, n: int)
    requires e == Some(again), 0 <= n <= events.len(),
        forall|i: int| 0 <= i <= events.len() ==> (#[trigger] before(r, e, events, i) matches Some(c) && c.publisher == again.publisher),
    ensures before(r, e, events, n)->0.generation >= again.generation
    decreases n
{ all_of(r, e, events); if n > 0 { rises(r, e, events, again, n - 1); one_more(r, e, events, n - 1); let _ = before(r, e, events, n - 1); let _ = before(r, e, events, n); } }

/// A lease of `task` for `node` until `until`, as `TaskLease::acquire` announces it.
pub open spec fn lease(task: u64, node: u64, generation: u64, until: u64) -> Claim {
    Claim { publisher: node, generation, about: ReservationAnnouncement { resource_id: task, state: ReservationState::Reserved { holder: node, until_unix_us: until } } }
}
/// What `TaskLease::release` announces.
pub open spec fn freeing(task: u64, node: u64, generation: u64) -> Claim {
    Claim { publisher: node, generation, about: ReservationAnnouncement { resource_id: task, state: ReservationState::Free } }
}
/// The owner's clock, when each event happens at another node, and that node's clock is at most
/// `ahead` ahead of it. The owner counts on its lease only until `ahead` before `until`.
pub open spec fn counted_on(events: Seq<Event>, owner_clock: Seq<int>, ahead: nat, until: u64) -> bool {
    &&& owner_clock.len() == events.len()
    &&& forall|i: int| 0 <= i < events.len() ==> (#[trigger] events[i] matches Event::Hear { at, .. } ==> at <= owner_clock[i] + ahead && owner_clock[i] + ahead < until)
}
/// THEOREM. One owner at a time. Once a node has taken in a lease until `until`, no other node gets
/// the task there: every announcement of another is refused while the owner counts on the lease. This
/// asks that
/// - the owner stops counting on it when its own clock is `ahead` before `until`, and the clock of the
///   node with the entry is at most `ahead` ahead of the owner's;
/// - what the owner announces of the task meanwhile are renewals, none with an earlier deadline;
/// - the entry does not leave the fold.
/// It says nothing of a node that has not heard of the lease.
pub proof fn one_owner(task: u64, owner: u64, generation: u64, until: u64, events: Seq<Event>, owner_clock: Seq<int>, ahead: nat)
    requires counted_on(events, owner_clock, ahead, until),
        forall|i: int| 0 <= i < events.len() ==> (#[trigger] events[i] matches Event::Hear { claim, .. } && (claim.publisher == owner && concerns(task, claim)
            ==> exists|g: u64, u: u64| u >= until && claim == #[trigger] lease(task, owner, g, u))),
    ensures ({
        let e = Some(lease(task, owner, generation, until));
        &&& holds(run(task, e, events), owner)
        &&& forall|i: int| 0 <= i < events.len() ==> (#[trigger] events[i] matches Event::Hear { claim, .. } && claim.publisher != owner
            ==> before(task, e, events, i + 1) == before(task, e, events, i))
    })
{
    let e = Some(lease(task, owner, generation, until));
    leased(task, owner, generation, until, events, owner_clock, ahead, events.len() as int);
    all_of(task, e, events);
    assert forall|i: int| 0 <= i < events.len() && (#[trigger] events[i] matches Event::Hear { claim, .. } && claim.publisher != owner)
        implies before(task, e, events, i + 1) == before(task, e, events, i) by {
        leased(task, owner, generation, until, events, owner_clock, ahead, i); one_more(task, e, events, i);
    }
}
proof fn leased(task: u64, owner: u64, generation: u64, until: u64, events: Seq<Event>, owner_clock: Seq<int>, ahead: nat, n: int)
    requires counted_on(events, owner_clock, ahead, until), 0 <= n <= events.len(),
        forall|i: int| 0 <= i < events.len() ==> (#[trigger] events[i] matches Event::Hear { claim, .. } && (claim.publisher == owner && concerns(task, claim)
            ==> exists|g: u64, u: u64| u >= until && claim == #[trigger] lease(task, owner, g, u))),
    ensures exists|g: u64, u: u64| u >= until && before(task, Some(lease(task, owner, generation, until)), events, n) == Some(#[trigger] lease(task, owner, g, u))
    decreases n
{
    let e = Some(lease(task, owner, generation, until));
    all_of(task, e, events);
    if n > 0 { leased(task, owner, generation, until, events, owner_clock, ahead, n - 1); one_more(task, e, events, n - 1); let _ = events[n - 1]; }
}

/// THEOREM. A renewal keeps a lease. While the entry is the owner's, a lease it announces with a later
/// generation takes its place, whatever the clock shows.
pub proof fn renewed(task: u64, owner: u64, held: (u64, u64), next: (u64, u64), at: u64, own: bool)
    requires held.0 < next.0
    ensures after(task, Some(lease(task, owner, held.0, held.1)), Event::Hear { claim: lease(task, owner, next.0, next.1), at, own }) == Some(lease(task, owner, next.0, next.1))
{}
/// THEOREM. A lease that was not renewed can be taken. Another node's lease takes its place if, and
/// only if, the clock of the node with the entry has reached the deadline, whatever the generations.
pub proof fn taken_over(task: u64, owner: u64, held: (u64, u64), other: u64, next: (u64, u64), at: u64, own: bool)
    requires other != owner, next.0 != 0
    ensures after(task, Some(lease(task, owner, held.0, held.1)), Event::Hear { claim: lease(task, other, next.0, next.1), at, own })
        == (if at >= held.1 { Some(lease(task, other, next.0, next.1)) } else { Some(lease(task, owner, held.0, held.1)) })
{}

/// What the theorems ask can be met: one node hears the leases 2 and 3 of node 1, in the wrong order and
/// one of them twice, and in between a lease of node 9. Another node hears lease 3 only.
proof fn for_example() {
    let (one, two, three) = (lease(5, 1, 1, 100), lease(5, 1, 2, 200), lease(5, 1, 3, 300));
    let foreign = lease(5, 9, 7, 400);
    let events = seq![Event::Hear { claim: three, at: 50, own: false }, Event::Hear { claim: foreign, at: 90, own: false }, Event::Hear { claim: two, at: 150, own: false }, Event::Hear { claim: three, at: 950, own: false }];
    let brief = seq![Event::Hear { claim: three, at: 0, own: false }];
    assert forall|c: Claim| said(5, Some(one), events, 1, c) implies c == one || c == two || c == three by {
        if Some(one) != Some(c) { let i = choose|i: int| 0 <= i < events.len() && (#[trigger] events[i] matches Event::Hear { claim, .. } && claim == c); assert(i == 0 || i == 1 || i == 2 || i == 3); }
    }
    assert(events[0] matches Event::Hear { claim, .. } && claim == three);
    assert(settles(5, Some(one), events, three));
    assert(brief[0] matches Event::Hear { claim, .. } && claim == three);
    assert(settles(5, None, brief, three));
    nodes_agree(5, (Some(one), events), (None, brief), three);
    // A lease until 200, with a clock that is up to 10 ahead of the owner's.
    let renewals = seq![Event::Hear { claim: foreign, at: 105, own: false }, Event::Hear { claim: three, at: 189, own: false }, Event::Hear { claim: foreign, at: 199, own: false }];
    let clock = seq![100int, 185, 189];
    assert(counted_on(renewals, clock, 10, 200));
    assert(renewals[1] matches Event::Hear { claim, .. } && claim == lease(5, 1, 3, 300));
    one_owner(5, 1, 2, 200, renewals, clock, 10);
    // Nodes 1 and 9 reserve at once. Two peers hear them in opposite order, and then a renewal of each.
    the_fold_keeps_holders(5);
    no_tie_break(5, fold_rule(5), fold_rule(5), one, foreign, 50, 60, 10);
    let both = seq![Event::Hear { claim: two, at: 70, own: false }, Event::Hear { claim: lease(5, 9, 8, 500), at: 80, own: false }];
    assert(both.take(0) =~= seq![]); assert(both.take(1) =~= seq![both[0]]);
    one_more(5, Some(one), both, 0); one_more(5, Some(foreign), both, 0);
    both_believed(5, (Some(one), both), (Some(foreign), both), 1, 9);
}
}
