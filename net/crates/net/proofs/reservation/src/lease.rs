// What a `TaskLease` announces. `lease.rs` of the workflow includes this file: the specifications are
// about private fields.
use crate::models::*;
use crate::rules::*;
use crate::theorems::{freeing, lease};
verus! {
impl TaskLease<'_> {
    pub closed spec fn node(self) -> u64 { self.node_id }
    /// The generation of its next announcement.
    pub closed spec fn next_generation(self) -> u64 { self.generation }
    pub closed spec fn fold(self) -> Fold<ReservationFold> { *self.reservations }
    /// It made one announcement since `b`.
    pub open spec fn went_on(self, b: Self) -> bool {
        self.node() == b.node() && self.fold() == b.fold() && self.next_generation() == b.next_generation() + 1
    }
    /// Its fold was given an announcement that says `claim`, with this outcome.
    pub open spec fn offered(self, claim: Claim, taken: ApplyOutcome) -> bool {
        exists|ann: SignedAnnouncement<ReservationAnnouncement>| #[trigger] told::<ReservationFold>(self.fold(), ann, Ok(taken)) && heard_of(ann) == claim
    }
}
impl vstd::std_specs::convert::FromSpecImpl<WireError> for TaskLeaseError {
    open spec fn obeys_from_spec() -> bool { true }
    open spec fn from_spec(e: WireError) -> Self { TaskLeaseError::Sign(e) }
}
impl vstd::std_specs::convert::FromSpecImpl<FoldError> for TaskLeaseError {
    open spec fn obeys_from_spec() -> bool { true }
    open spec fn from_spec(e: FoldError) -> Self { TaskLeaseError::Apply(e) }
}
/// What an actor for `node` announces in its call number `i`: a lease of the task until some time, or a release.
pub open spec fn call_claim(node: u64, call: (TaskId, Option<u64>), i: int) -> Claim {
    match call.1 { Some(until) => lease(call.0, node, (i + 1) as u64, until), None => freeing(call.0, node, (i + 1) as u64) }
}
/// THEOREM. What a `TaskLease` says is what its fold said. Take a new actor and any calls: `acquire` of
/// a task until a time, or `release` of it. Call number `i`, from 1, gives the fold one announcement,
/// with generation `i`: a reservation of the task for this node until that time, or that the task is
/// free. If the call returns no error, it says `Acquired`, or `true`, if and only if the fold took it.
fn any_lease_calls(fold: &Fold<ReservationFold>, keypair: &EntityKeypair, node: NodeId, calls: Vec<(TaskId, Option<u64>)>) -> (said: Vec<Option<bool>>)
    requires calls@.len() < u64::MAX,
    ensures said@.len() == calls@.len(),
        forall|i: int| 0 <= i < calls@.len() ==> (#[trigger] said@[i] matches Some(yes) ==> exists|ann: SignedAnnouncement<ReservationAnnouncement>, taken: ApplyOutcome|
            #[trigger] told::<ReservationFold>(*fold, ann, Ok(taken)) && heard_of(ann) == call_claim(node, calls@[i], i) && (yes <==> !(taken is Rejected))),
{
    let mut actor = TaskLease::new(fold, keypair, node);
    let mut said: Vec<Option<bool>> = Vec::new();
    let ghost all = calls@;
    for call in it: calls
        invariant it.seq() == all, all.len() < u64::MAX, said@.len() == it.index(),
            actor.node() == node, actor.fold() == *fold, actor.next_generation() == it.index() + 1,
            forall|i: int| 0 <= i < it.index() ==> (#[trigger] said@[i] matches Some(yes) ==> exists|ann: SignedAnnouncement<ReservationAnnouncement>, taken: ApplyOutcome|
                #[trigger] told::<ReservationFold>(*fold, ann, Ok(taken)) && heard_of(ann) == call_claim(node, all[i], i) && (yes <==> !(taken is Rejected))),
    {
        let answer = match call.1 {
            Some(until) => match actor.acquire(call.0, until) { Ok(outcome) => Some(match outcome { TaskLeaseOutcome::Acquired => true, TaskLeaseOutcome::Contended => false }), Err(_) => None },
            None => match actor.release(call.0) { Ok(freed) => Some(freed), Err(_) => None },
        };
        said.push(answer);
    }
    said
}
// ASSUMPTION, from the body of `sign`: what it signs is what it was given. Nothing of the signature.
pub assume_specification<P: serde::Serialize + serde::de::DeserializeOwned> [SignedAnnouncement::<P>::sign]
    (keypair: &EntityKeypair, kind: u16, class: u64, node_id: NodeId, generation: u64, meta: EnvelopeMeta, payload: P) -> (r: Result<SignedAnnouncement<P>, WireError>)
    ensures r matches Ok(a) ==> a.kind == kind && a.node_id == node_id && a.generation == generation && a.ttl_secs == meta.ttl_secs && a.payload == payload;
}
