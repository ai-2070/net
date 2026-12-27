//! Generation fencing over any sequence of calls. A child of the receiver's module, so that it can
//! read the contracts there; nothing in Net calls it.
use super::*;
verus! {
/// Every call there is that changes a receiver.
pub(super) enum Call<'a> {
    Receive { peer: u64, origin: u64, part: Part<'a>, now: Now },
    Tick { now: Now },
    ForgetPeer { peer: u64 },
    ForgetOrigin { origin: u64 },
    TakeEvents,
}
impl Call<'_> {
    /// The call is a part of an older era for stream `s`, which has lapsed in `rx`.
    pub(super) open spec fn reopens(self, rx: CapPartReceiver, s: StreamId) -> bool {
        self matches Call::Receive { origin, part, now, .. } && s == (StreamId { origin, scope: part.header.scope })
            && part.header.era < rx.streams@[s].era && rx.streams@[s].has_lapsed(now.secs())
    }
    /// What the call did to a receiver, by the contract of the method it calls.
    pub(super) open spec fn did(self, b: CapPartReceiver, a: CapPartReceiver) -> bool {
        match self {
            Call::Receive { origin, part, now, .. } => exists|accepted: bool| #[trigger] a.received(b, StreamId { origin, scope: part.header.scope },
                (part.header.era, part.header.revision), now.secs(), accepted)
                && a.regains(b, StreamId { origin, scope: part.header.scope }, part),
            Call::Tick { now } => a.aged(b, now.secs()),
            _ => a.undisturbed(b),
        }
    }
}
/// What stream `s` of `rx` still owes to its state in `b`: the era has not gone back, and an entry
/// is one `b` held, at the same version, or is of `b`'s era or a later one.
pub(super) open spec fn fenced(rx: CapPartReceiver, b: CapPartReceiver, s: StreamId) -> bool {
    &&& rx.streams@.contains_key(s) && b.streams@.contains_key(s)
    &&& rx.streams@[s].era >= b.streams@[s].era
    &&& forall|k: EntryKey| #[trigger] rx.streams@[s].entries@.contains_key(k)
        ==> (b.streams@[s].entries@.contains_key(k) && rx.streams@[s].version_of(k) == b.streams@[s].version_of(k))
            || rx.streams@[s].version_of(k).0 >= b.streams@[s].era
}
proof fn fenced_received(after: CapPartReceiver, rx: CapPartReceiver, b: CapPartReceiver, s: StreamId, t: StreamId, v: (u64, u32), secs: u64, accepted: bool)
    requires fenced(rx, b, s), after.received(rx, t, v, secs, accepted), after.streams@.contains_key(s),
        !(s == t && v.0 < rx.streams@[s].era && rx.streams@[s].has_lapsed(secs)),
    ensures fenced(after, b, s)
{
    let (x, y, z) = (after.streams@[s], rx.streams@[s], b.streams@[s]);
    if s == t { assert(x.after_part(y, v, secs, accepted)); } else { assert(x.same_known(y)); }
    assert forall|k: EntryKey| #[trigger] x.entries@.contains_key(k)
        implies (z.entries@.contains_key(k) && x.version_of(k) == z.version_of(k)) || x.version_of(k).0 >= z.era by { if y.entries@.contains_key(k) {} }
}
proof fn fenced_thinner(after: CapPartReceiver, rx: CapPartReceiver, b: CapPartReceiver, s: StreamId)
    requires fenced(rx, b, s), after.thinner(rx), after.streams@.contains_key(s) ensures fenced(after, b, s)
{
    let (x, y, z) = (after.streams@[s], rx.streams@[s], b.streams@[s]);
    assert(x.thinned(y));
    assert forall|k: EntryKey| #[trigger] x.entries@.contains_key(k)
        implies (z.entries@.contains_key(k) && x.version_of(k) == z.version_of(k)) || x.version_of(k).0 >= z.era by { assert(y.entries@.contains_key(k)); }
}

/// `s` is held in every state, and no call is a part of an older era that meets it lapsed.
pub(super) open spec fn stood(states: Seq<CapPartReceiver>, calls: Seq<Call<'_>>, s: StreamId) -> bool {
    &&& forall|i: int| 0 <= i < states.len() ==> (#[trigger] states[i]).streams@.contains_key(s)
    &&& forall|i: int| 0 <= i < calls.len() ==> !(#[trigger] calls[i]).reopens(states[i], s)
}

/// THEOREM. Take any receiver that satisfies the invariant, any stream `s`, and any calls in any
/// order. If `s` stood throughout, its era has not gone back, and it holds no entry of an older
/// era that it did not hold, at that version, at the start. Each call did what the contract of its
/// method says.
pub(super) fn any_calls(rx: &mut CapPartReceiver, calls: Vec<Call<'_>>, Ghost(s): Ghost<StreamId>) -> (states: Ghost<Seq<CapPartReceiver>>)
    requires old(rx).wf(),
        forall|i: int| 0 <= i < calls@.len() ==> (#[trigger] calls@[i] matches Call::Receive { part, .. } ==> part.in_range()),
    ensures final(rx).wf(),
        states@.len() == calls@.len() + 1, states@[0] == *old(rx), states@[calls@.len() as int] == *final(rx),
        stood(states@, calls@, s) ==> fenced(*final(rx), *old(rx), s),
        forall|i: int| 0 <= i < calls@.len() ==> (#[trigger] calls@[i]).did(states@[i], states@[i + 1]),
        forall|i: int| 0 <= i < states@.len() ==> (#[trigger] states@[i]).wf(),
{
    let ghost all = calls@;
    let ghost mut states = seq![*rx];
    for call in it: calls
        invariant rx.wf(), it.seq() == all, states.len() == it.index() + 1, states[0] == *old(rx), states[it.index() as int] == *rx,
            forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i] matches Call::Receive { part, .. } ==> part.in_range()),
            stood(states, all.take(it.index() as int), s) ==> fenced(*rx, *old(rx), s),
            forall|i: int| 0 <= i < it.index() ==> (#[trigger] all[i]).did(states[i], states[i + 1]),
            forall|i: int| 0 <= i < states.len() ==> (#[trigger] states[i]).wf(),
    {
        let ghost (before, n, earlier) = (*rx, it.index() as int, states);
        match call {
            Call::Receive { peer, origin, part, now } => {
                let verdict = rx.receive(peer, origin, &part, now);
                proof {
                    let t = StreamId { origin, scope: part.header.scope };
                    if fenced(before, *old(rx), s) && rx.streams@.contains_key(s) && !call.reopens(before, s) {
                        fenced_received(*rx, before, *old(rx), s, t, (part.header.era, part.header.revision), now.secs(), verdict == PartVerdict::Accepted);
                    }
                }
            }
            Call::Tick { now } => rx.tick(now),
            Call::ForgetPeer { peer } => rx.forget_peer(peer),
            Call::ForgetOrigin { origin } => rx.forget_origin(origin),
            Call::TakeEvents => { rx.take_events(); }
        }
        proof {
            assert(call.did(before, *rx));
            states = states.push(*rx);
            assert forall|i: int| 0 <= i < n + 1 implies (#[trigger] all[i]).did(states[i], states[i + 1]) by { if i < n { assert(states[i] == earlier[i]); assert(states[i + 1] == earlier[i + 1]); } }
            if stood(states, all.take(n + 1), s) {
                assert forall|i: int| 0 <= i < earlier.len() implies (#[trigger] earlier[i]).streams@.contains_key(s) by { assert(states[i] == earlier[i]); }
                assert forall|i: int| 0 <= i < n implies !(#[trigger] all.take(n)[i]).reopens(earlier[i], s) by { assert(all.take(n + 1)[i] == all[i]); assert(states[i] == earlier[i]); }
                assert(states[n + 1] == *rx); assert(all.take(n + 1)[n] == call); assert(states[n] == before);
                assert(fenced(before, *old(rx), s));
                if !(call is Receive) { fenced_thinner(*rx, before, *old(rx), s); }
            }
        }
    }
    assert(all.take(all.len() as int) =~= all);
    Ghost(states)
}

/// THEOREM. The invariant holds for a new receiver, and still does after any calls in any order.
fn from_new(profile: ReceiverProfile, calls: Vec<Call<'_>>) -> (rx: CapPartReceiver)
    requires profile.fits_usize(),
        forall|i: int| 0 <= i < calls@.len() ==> (#[trigger] calls@[i] matches Call::Receive { part, .. } ==> part.in_range()),
    ensures rx.wf()
{
    let mut rx = CapPartReceiver::new(profile);
    for call in it: calls
        invariant rx.wf(), forall|i: int| 0 <= i < it.seq().len() ==> (#[trigger] it.seq()[i] matches Call::Receive { part, .. } ==> part.in_range()),
    {
        match call {
            Call::Receive { peer, origin, part, now } => { rx.receive(peer, origin, &part, now); }
            Call::Tick { now } => rx.tick(now),
            Call::ForgetPeer { peer } => rx.forget_peer(peer),
            Call::ForgetOrigin { origin } => rx.forget_origin(origin),
            Call::TakeEvents => { rx.take_events(); }
        }
    }
    rx
}
}
