//! The rules of the reservation fold as specifications: the table in the module docs of
//! `reservation.rs`, and what a node that hears announcements makes of them.
use crate::adapter::net::behavior::fold::reservation::*;
use crate::adapter::net::behavior::fold::state::*;
use crate::adapter::net::behavior::fold::wire::*;
use vstd::prelude::*;
verus! {
/// What an announcement says of a resource, and who says it. An entry is the last one taken.
pub ghost struct Claim { pub publisher: u64, pub generation: u64, pub about: ReservationAnnouncement }

pub open spec fn heard_of(a: SignedAnnouncement<ReservationAnnouncement>) -> Claim {
    Claim { publisher: a.node_id, generation: a.generation, about: a.payload }
}

pub open spec fn held_by(s: ReservationState) -> Option<u64> {
    match s {
        ReservationState::Free | ReservationState::Released { .. } => None,
        ReservationState::Reserved { holder, .. } | ReservationState::Active { holder, .. } | ReservationState::Activated { holder, .. } => Some(holder),
    }
}
impl Claim {
    pub open spec fn holder(self) -> Option<u64> { held_by(self.about.state) }
    /// It names nobody but its publisher as holder.
    pub open spec fn own(self) -> bool { self.holder() matches Some(h) ==> h == self.publisher }
    /// `t` is before the deadline, if it is a reservation. Nothing else has a deadline.
    pub open spec fn fresh(self, t: int) -> bool { self.about.state matches ReservationState::Reserved { until_unix_us, .. } ==> t < until_unix_us }
}

/// The rows of the table for the publisher of the entry: from which state to which it may go.
pub open spec fn publisher_may(from: ReservationState, to: ReservationState) -> bool {
    use ReservationState::*;
    match (from, to) {
        (Free | Released { .. }, _) => held_by(to) is Some,
        (Reserved { .. }, Released { .. }) => false,
        (Reserved { .. }, _) => true,
        (Active { .. }, Free | Active { .. } | Activated { .. }) => true,
        (Active { .. }, _) => false,
        (Activated { acquisition: a, .. }, Activated { acquisition: b, .. }) => a == b,
        (Activated { acquisition: a, .. }, Released { acquisition: b }) => a == b,
        (Activated { .. }, _) => false,
    }
}
/// The rows for anybody else, whose clock shows `at`: a claim of what is free, or of what was
/// reserved until `at` or earlier.
pub open spec fn others_may(from: ReservationState, to: ReservationState, at: u64) -> bool {
    use ReservationState::*;
    match (from, to) {
        (Free | Released { .. }, _) => held_by(to) is Some,
        (Reserved { until_unix_us, .. }, Reserved { .. }) => at >= until_unix_us,
        _ => false,
    }
}
/// The table allows it.
pub open spec fn documented(entry: Option<Claim>, heard: Claim, at: u64) -> bool {
    heard.own() && match entry {
        None => true,
        Some(e) if e.publisher == heard.publisher => publisher_may(e.about.state, heard.about.state),
        Some(e) => others_may(e.about.state, heard.about.state, at),
    }
}
/// `heard` is not news: its publisher's entry has this generation or a later one.
pub open spec fn is_late(entry: Option<Claim>, heard: Claim) -> bool {
    entry matches Some(e) && e.publisher == heard.publisher && heard.generation <= e.generation
}
/// What the merge says, when the clock shows `at` if it is read.
pub open spec fn verdict(entry: Option<Claim>, heard: Claim, at: u64) -> MergeAction {
    if is_late(entry, heard) || !documented(entry, heard, at) { MergeAction::Reject }
    else if entry is None { MergeAction::Insert }
    else { MergeAction::Replace }
}

/// What happens to a node's entry for one resource: it hears an announcement, while its clock shows
/// `at`, or the entry leaves the fold: its retention is over, or its publisher is evicted.
pub ghost enum Event { Hear { claim: Claim, at: u64 }, Gone }

/// The announcement is about `resource`, and not one that the runtime refuses for its generation.
pub open spec fn concerns(resource: u64, c: Claim) -> bool { c.about.resource_id == resource && c.generation != 0 }
pub open spec fn after(resource: u64, entry: Option<Claim>, event: Event) -> Option<Claim> {
    match event {
        Event::Gone => None,
        Event::Hear { claim, at } => if concerns(resource, claim) && !(verdict(entry, claim, at) is Reject) { Some(claim) } else { entry },
    }
}
/// The entry after all of `events`.
pub open spec fn run(resource: u64, entry: Option<Claim>, events: Seq<Event>) -> Option<Claim> decreases events.len() {
    if events.len() == 0 { entry } else { after(resource, run(resource, entry, events.drop_last()), events.last()) }
}
/// The entry when event `i` happens.
pub open spec fn before(resource: u64, entry: Option<Claim>, events: Seq<Event>, i: int) -> Option<Claim> { run(resource, entry, events.take(i)) }

/// An entry with the retention `ttl`, or the default one if there is none, is kept past `until` by a
/// fold that takes it in at `now`: more than the microseconds left. Or it is kept for the most seconds
/// that there are.
pub open spec fn outlives(ttl: Option<u32>, until: u64, now: u64, default_secs: u64) -> bool {
    match ttl { Some(s) => s == u32::MAX || now + s * 1_000_000 > until, None => now + default_secs * 1_000_000 > until }
}

/// The entry names nobody but its publisher as holder.
pub open spec fn well_held(resource: u64, entry: Option<Claim>) -> bool { entry matches Some(e) ==> e.own() && concerns(resource, e) }
}
