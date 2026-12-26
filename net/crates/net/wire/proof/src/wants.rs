// What the receiver says it lacks: the specification of `CapPartReceiver::missing` and `wants`.
// `receiver.rs` includes this file too, because it reads private fields.
use crate::repair::*;

verus! {
impl StreamState {
    /// Part `p` of revision `r` is one to ask for.
    spec fn lacks(self, r: u32, p: int) -> bool {
        if self.revisions@.contains_key(r) { 0 <= p < self.revisions@[r].part_count && !bit(self.revisions@[r].bits@, p) }
        else { 0 <= p < MAX_WANT_PARTS }
    }
}
impl CapPartReceiver {
    /// Part `p` of revision `r`, up to the highest one named, of the era that stands for `s`, is not
    /// held; or no part of that revision has come, and `p` is one of the first `MAX_WANT_PARTS`.
    pub closed spec fn lacks(self, s: StreamId, r: u32, p: int) -> bool {
        self.streams@.contains_key(s) && r <= self.streams@[s].highest_revision && self.streams@[s].lacks(r, p)
    }
    pub closed spec fn standing_era(self, s: StreamId) -> u64 { self.streams@[s].era }
}
}
