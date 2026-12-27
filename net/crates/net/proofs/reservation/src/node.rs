//! One node's entry for one resource. A child of the fold's module, so that it can call `merge_at`,
//! which is private; nothing in Net calls it.
use super::*;
use crate::theorems::*;
verus! {
pub(super) open spec fn entry_of(e: FoldEntry<ReservationFold>) -> Claim {
    Claim { publisher: e.node_id, generation: e.generation, about: e.payload }
}
pub(super) open spec fn existing_of(e: Option<&FoldEntry<ReservationFold>>) -> Option<Claim> {
    match e { Some(e) => Some(entry_of(*e)), None => None }
}
/// What `Fold` holds of `resource`.
pub(super) struct Node { resource: ResourceId, entry: Option<FoldEntry<ReservationFold>> }

/// Everything there is that changes an entry of a running fold. `now` is what the clock shows if the
/// merge reads it.
pub(super) enum Call {
    /// `Fold::apply` if it is the node's own, `Fold::apply_heard` if it comes from a peer.
    Apply { ann: SignedAnnouncement<ReservationAnnouncement>, now: u64, own: bool },
    /// The sweep of what has expired, `evict_node` or `evict_key_if` removes the entry.
    Remove,
}
impl Call {
    pub(super) open spec fn event(self) -> Event {
        match self { Call::Apply { ann, now, own } => Event::Hear { claim: heard_of(ann), at: now, own }, Call::Remove => Event::Gone }
    }
}
pub(super) open spec fn events_of(calls: Seq<Call>) -> Seq<Event> { calls.map_values(|c: Call| c.event()) }

impl Node {
    pub(super) closed spec fn view(self) -> Option<Claim> { match self.entry { Some(e) => Some(entry_of(e)), None => None } }

    /// What `Fold::apply` and `Fold::apply_heard` do with an announcement, without the locks, the indices and the counters.
    fn apply(&mut self, ann: SignedAnnouncement<ReservationAnnouncement>, now: u64, own: bool)
        ensures final(self).resource == old(self).resource,
            final(self)@ == after(old(self).resource, old(self)@, Event::Hear { claim: heard_of(ann), at: now, own }),
    {
        if ann.generation == 0 { return; }
        if ReservationFold::key_for(ann.node_id, &ann.payload) != self.resource { return; }
        let clock = || -> (t: u64) ensures t == now { now };
        let action = if own { merge_at(self.entry.as_ref(), &ann, clock) } else { merge_heard_at(self.entry.as_ref(), &ann, clock) };
        match action {
            MergeAction::Insert | MergeAction::Replace => {
                let at = a_moment();
                self.entry = Some(FoldEntry { payload: ann.payload, node_id: ann.node_id, generation: ann.generation, received_at: at, expires_at: at, expiry_node: 0 });
            }
            MergeAction::Reject => {}
        }
    }

    /// THEOREM. Whatever announcements arrive, from whatever publishers, in whatever order and at
    /// whatever times, each makes the change that the docs of `reservation.rs` allow, and otherwise none:
    /// for the node's own announcements the table, for a peer's what is said there of what a peer
    /// hears. None that is late makes a change. The entry names nobody but its publisher as holder. It does
    /// not panic.
    fn any_announcements(&mut self, calls: Vec<Call>)
        requires well_held(old(self).resource, old(self)@),
        ensures final(self).resource == old(self).resource, final(self)@ == run(old(self).resource, old(self)@, events_of(calls@)),
            well_held(old(self).resource, final(self)@),
    {
        let ghost (r, e, all) = (self.resource, self@, events_of(calls@));
        for call in it: calls
            invariant self.resource == r, all == events_of(it.seq()), self@ == run(r, e, all.take(it.index() as int)), well_held(r, self@),
        {
            proof {
                let n = it.index() as int;
                assert(all.take(n + 1).drop_last() =~= all.take(n));
                assert(all.take(n + 1).last() == call.event());
            }
            match call {
                Call::Apply { ann, now, own } => self.apply(ann, now, own),
                Call::Remove => { self.entry = None; }
            }
        }
        assert(all.take(all.len() as int) =~= all);
    }
}
/// THEOREM. A reservation is kept for longer than it has left. If it is signed with the retention that
/// `reservation_ttl_secs` gives when the clock shows `now`, a fold that takes it in at `now` keeps it
/// until after its deadline: for the seconds given, or for the fold's default if none are. Unless the
/// deadline is a day away or more: a day is the longest that a fold keeps an entry, and what is given.
fn kept_past_its_deadline(until: u64, now: u64) -> (ttl: Option<u32>)
    ensures match ttl {
        Some(s) => s <= 86_400 && (now + s * 1_000_000 > until || s == 86_400 && until - now >= 86_399 * 1_000_000),
        None => now + secs_of(<ReservationFold as FoldKind>::DEFAULT_TTL) * 1_000_000 > until,
    }
{ ttl_secs_at(until, now) }

#[verifier::external_body]
fn a_moment() -> std::time::Instant { std::time::Instant::now() }

// Must FAIL to verify: if it passes, the assumptions contradict each other. `cargo nocap check` runs it
// by itself. All of them are contracts of functions, so it takes a call of each.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    assert forall|fold: &super::super::Fold<ReservationFold>, ann: SignedAnnouncement<ReservationAnnouncement>, taken: Result<super::super::ApplyOutcome, super::super::FoldError>,
        keypair: &crate::adapter::net::identity::EntityKeypair, meta: super::super::EnvelopeMeta, signed: SignedAnnouncement<ReservationAnnouncement>,
        a: u64, b: u64, q: u64, d: Duration, s: u64, now: u64, later: u64, at: std::time::Instant|
        b != 0 && #[trigger] call_ensures(u64::div_ceil, (a, b), q) && #[trigger] call_ensures(Duration::as_secs, (&d,), s)
        && #[trigger] call_ensures(current_timestamp_micros, (), now) && #[trigger] call_ensures(current_timestamp_micros, (), later)
        && #[trigger] call_ensures(a_moment, (), at)
        && #[trigger] call_ensures(SignedAnnouncement::<ReservationAnnouncement>::sign, (keypair, 3u16, 0u64, a, b, meta, ann.payload), Ok(signed))
        && #[trigger] call_ensures(super::super::Fold::<ReservationFold>::apply, (fold, signed), taken)
        implies false by {}
}
}
