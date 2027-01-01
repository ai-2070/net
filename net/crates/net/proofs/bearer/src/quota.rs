//! What the contracts in `quota_rules.rs` say, and the theorem about quotas.
use crate::quota_rules::*;
use vstd::prelude::*;

verus! {

pub(crate) open spec fn later(a: u64, b: u64) -> u64 {
    if b > a { b } else { a }
}

/// `k` is `slot` or above it.
pub(crate) open spec fn on_path(m: Seq<Meter>, slot: int, k: int) -> bool
    decreases (if 0 <= slot < m.len() { m[slot].depth as int } else { 0 }),
{
    0 <= slot < m.len() && (k == slot || (m[slot].parent matches Some(p)
        && p < m.len() && m[p as int].depth < m[slot].depth && on_path(m, p as int, k)))
}

/// Everything of a meter that says whose it is and how much it may.
pub(crate) open spec fn same_place(a: Meter, b: Meter) -> bool {
    a.parent == b.parent && a.depth == b.depth && a.in_use == b.in_use
        && a.calls_per_minute == b.calls_per_minute && a.max_active == b.max_active
}

/// Every parent is there, in use, and nearer to its root.
pub(crate) open spec fn tree(m: Seq<Meter>) -> bool {
    forall|i: int| 0 <= i < m.len() && (#[trigger] m[i]).in_use ==> (m[i].parent matches Some(p) ==>
        p < m.len() && m[p as int].in_use && m[p as int].depth < m[i].depth)
}

impl Meters {
    pub(crate) open spec fn well_formed(self) -> bool {
        &&& tree(self.meters@)
        &&& forall|i: int| 0 <= i < self.meters@.len() && (#[trigger] self.meters@[i]).in_use ==> {
            &&& self.meters@[i].minute <= self.minute
            &&& self.meters@[i].calls <= self.meters@[i].calls_per_minute
            &&& self.meters@[i].active <= self.meters@[i].max_active
        }
    }
}

pub(crate) open spec fn calls_in(x: Meter, minute: u64) -> int {
    if x.minute == minute { x.calls as int } else { 0 }
}

pub(crate) open spec fn has_room(x: Meter, minute: u64) -> bool {
    x.active < x.max_active && calls_in(x, minute) < x.calls_per_minute
}

pub(crate) open spec fn full(x: Meter, minute: u64, why: Full) -> bool {
    match why {
        Full::Active => x.active >= x.max_active,
        Full::Calls => calls_in(x, minute) >= x.calls_per_minute,
    }
}

pub(crate) open spec fn plus_one(a: Meter, b: Meter, minute: u64) -> bool {
    &&& same_place(a, b)
    &&& b.minute == minute
    &&& b.calls == calls_in(a, minute) + 1
    &&& b.active == a.active + 1
}

pub(crate) open spec fn charged(a: Seq<Meter>, b: Seq<Meter>, slot: int, minute: u64) -> bool {
    &&& a.len() == b.len()
    &&& forall|k: int| 0 <= k < a.len() ==>
        if on_path(a, slot, k) { has_room(a[k], minute) && plus_one(a[k], #[trigger] b[k], minute) } else { b[k] == a[k] }
}

/// Charged from `slot` up to, and without, `at`.
pub(crate) open spec fn partly_charged(a: Seq<Meter>, b: Seq<Meter>, slot: int, at: int, minute: u64) -> bool {
    &&& a.len() == b.len()
    &&& forall|k: int| 0 <= k < a.len() ==>
        if on_path(a, slot, k) && !on_path(a, at, k) { plus_one(a[k], #[trigger] b[k], minute) } else { b[k] == a[k] }
}

pub(crate) open spec fn less_one(a: Meter, b: Meter) -> bool {
    same_place(a, b) && b.minute == a.minute && b.calls == a.calls && b.active == a.active - 1
}

pub(crate) open spec fn released(a: Seq<Meter>, b: Seq<Meter>, slot: int) -> bool {
    &&& a.len() == b.len()
    &&& forall|k: int| 0 <= k < a.len() ==> if on_path(a, slot, k) { less_one(a[k], #[trigger] b[k]) } else { b[k] == a[k] }
}

pub(crate) open spec fn partly_released(a: Seq<Meter>, b: Seq<Meter>, slot: int, at: int) -> bool {
    &&& a.len() == b.len()
    &&& forall|k: int| 0 <= k < a.len() ==>
        if on_path(a, slot, k) && !on_path(a, at, k) { less_one(a[k], #[trigger] b[k]) } else { b[k] == a[k] }
}

pub(crate) open spec fn added(a: Meters, b: Meters, slot: int, parent: Option<usize>, calls: u32, active: u32) -> bool {
    &&& 0 <= slot <= a.meters@.len()
    &&& slot < a.meters@.len() ==> !a.meters@[slot].in_use && b.meters@.len() == a.meters@.len()
    &&& slot == a.meters@.len() ==> b.meters@.len() == slot + 1
    &&& forall|k: int| 0 <= k < a.meters@.len() && k != slot ==> #[trigger] b.meters@[k] == a.meters@[k]
    &&& parent matches Some(p) ==> p < a.meters@.len() && a.meters@[p as int].in_use
    &&& ({
        let x = b.meters@[slot];
        x.in_use && x.parent == parent && x.calls_per_minute == calls && x.max_active == active && x.calls == 0 && x.active == 0 && x.minute == 0
    })
}

pub(crate) open spec fn removed(a: Meters, b: Meters, slot: int) -> bool {
    &&& 0 <= slot < a.meters@.len() == b.meters@.len()
    &&& a.meters@[slot].in_use && a.meters@[slot].active == 0 && !b.meters@[slot].in_use
    &&& forall|k: int| 0 <= k < a.meters@.len() && k != slot ==> #[trigger] b.meters@[k] == a.meters@[k]
    &&& forall|k: int| 0 <= k < a.meters@.len() && (#[trigger] a.meters@[k]).in_use ==> a.meters@[k].parent != Some(slot as usize)
}

// ---- Paths ----

proof fn path_goes_up(m: Seq<Meter>, slot: int, k: int)
    requires on_path(m, slot, k),
    ensures 0 <= k < m.len(), k != slot ==> m[k].depth < m[slot].depth,
    decreases m[slot].depth,
{
    if k != slot {
        path_goes_up(m, m[slot].parent->0 as int, k);
    }
}

proof fn path_in_turn(m: Seq<Meter>, a: int, b: int, c: int)
    requires on_path(m, a, b), on_path(m, b, c),
    ensures on_path(m, a, c),
    decreases m[a].depth,
{
    if a != b {
        path_in_turn(m, m[a].parent->0 as int, b, c);
    }
}

proof fn path_in_use(m: Seq<Meter>, slot: int, k: int)
    requires tree(m), on_path(m, slot, k), m[slot].in_use,
    ensures m[k].in_use,
    decreases m[slot].depth,
{
    if k != slot {
        path_in_use(m, m[slot].parent->0 as int, k);
    }
}

/// The way up from a meter in use is the same in `a` and `b` if those on it stand in the same place.
proof fn same_path(a: Seq<Meter>, b: Seq<Meter>, slot: int, k: int)
    requires
        tree(a),
        0 <= slot < a.len() <= b.len(),
        a[slot].in_use,
        forall|i: int| 0 <= i < a.len() && (#[trigger] a[i]).in_use ==> same_place(a[i], b[i]),
    ensures on_path(a, slot, k) == on_path(b, slot, k),
    decreases a[slot].depth,
{
    assert(same_place(a[slot], b[slot]));
    if let Some(p) = a[slot].parent {
        assert(same_place(a[p as int], b[p as int]));
        same_path(a, b, p as int, k);
    }
}

/// One step up from `at`, which is on the way up from `slot`.
pub(crate) proof fn path_step(m: Seq<Meter>, slot: int, at: int)
    requires on_path(m, slot, at), tree(m), m[at].in_use,
    ensures
        m[at].parent matches Some(p) ==> p < m.len() && m[p as int].in_use && m[p as int].depth < m[at].depth
            && on_path(m, slot, p as int) && !on_path(m, p as int, at),
        forall|k: int| on_path(m, at, k) ==> on_path(m, slot, k),
        forall|k: int| on_path(m, at, k) <==> k == at || (m[at].parent matches Some(p) && on_path(m, p as int, k)),
{
    path_goes_up(m, slot, at);
    assert(on_path(m, at, at));
    if let Some(p) = m[at].parent {
        assert(on_path(m, p as int, p as int));
        assert(on_path(m, at, p as int));
        path_in_turn(m, slot, at, p as int);
        if on_path(m, p as int, at) {
            path_goes_up(m, p as int, at);
        }
    }
    assert forall|k: int| on_path(m, at, k) implies on_path(m, slot, k) by {
        path_in_turn(m, slot, at, k);
    }
}

pub(crate) proof fn charge_next(a: Seq<Meter>, b: Seq<Meter>, slot: int, at: int, minute: u64)
    requires partly_charged(a, b, slot, at, minute), on_path(a, slot, at), tree(a), a[at].in_use,
    ensures
        b[at] == a[at],
        a[at].parent matches Some(p) ==> p < a.len() && a[p as int].in_use && a[p as int].depth < a[at].depth
            && on_path(a, slot, p as int) && !on_path(a, p as int, at),
        forall|k: int| on_path(a, at, k) ==> on_path(a, slot, k),
        forall|k: int| on_path(a, at, k) <==> k == at || (a[at].parent matches Some(p) && on_path(a, p as int, k)),
{
    path_step(a, slot, at);
    assert(on_path(a, at, at));
}

pub(crate) proof fn release_next(a: Seq<Meter>, b: Seq<Meter>, slot: int, at: int)
    requires partly_released(a, b, slot, at), on_path(a, slot, at), tree(a), a[at].in_use,
    ensures
        b[at] == a[at],
        a[at].parent matches Some(p) ==> p < a.len() && a[p as int].in_use && a[p as int].depth < a[at].depth
            && on_path(a, slot, p as int) && !on_path(a, p as int, at),
        forall|k: int| on_path(a, at, k) ==> on_path(a, slot, k),
        forall|k: int| on_path(a, at, k) <==> k == at || (a[at].parent matches Some(p) && on_path(a, p as int, k)),
{
    path_step(a, slot, at);
    assert(on_path(a, at, at));
}

pub(crate) proof fn added_is_well_formed(a: Meters, b: Meters, slot: int, parent: Option<usize>, calls: u32, active: u32)
    requires
        a.well_formed(),
        added(a, b, slot, parent, calls, active),
        a.minute == b.minute,
        parent matches Some(p) ==> a.meters@[p as int].depth < b.meters@[slot].depth,
    ensures b.well_formed(),
{
    let (x, y) = (a.meters@, b.meters@);
    assert forall|i: int| 0 <= i < y.len() && (#[trigger] y[i]).in_use implies ({
        &&& y[i].minute <= b.minute
        &&& y[i].calls <= y[i].calls_per_minute
        &&& y[i].active <= y[i].max_active
        &&& (y[i].parent matches Some(p) ==> p < y.len() && y[p as int].in_use && y[p as int].depth < y[i].depth)
    }) by {
        if i != slot {
            assert(x[i].in_use);
        }
        if let Some(p) = y[i].parent {
            assert(x[p as int].in_use);
            assert(y[p as int] == x[p as int]);
        }
    }
}

pub(crate) proof fn charged_is_well_formed(a: Meters, b: Meters, slot: int)
    requires a.well_formed(), charged(a.meters@, b.meters@, slot, b.minute), a.minute <= b.minute,
    ensures b.well_formed(),
{
    assert forall|i: int| 0 <= i < b.meters@.len() && (#[trigger] b.meters@[i]).in_use implies ({
        &&& b.meters@[i].minute <= b.minute
        &&& b.meters@[i].calls <= b.meters@[i].calls_per_minute
        &&& b.meters@[i].active <= b.meters@[i].max_active
        &&& (b.meters@[i].parent matches Some(p) ==> p < b.meters@.len() && b.meters@[p as int].in_use
            && b.meters@[p as int].depth < b.meters@[i].depth)
    }) by {
        assert(a.meters@[i].in_use);
        if let Some(p) = a.meters@[i].parent {
            assert(a.meters@[p as int].in_use);
            assert(same_place(a.meters@[p as int], b.meters@[p as int]));
        }
    }
}

pub(crate) proof fn released_is_well_formed(a: Meters, b: Meters, slot: int)
    requires a.well_formed(), released(a.meters@, b.meters@, slot), a.minute == b.minute,
    ensures b.well_formed(),
{
    assert forall|i: int| 0 <= i < b.meters@.len() && (#[trigger] b.meters@[i]).in_use implies ({
        &&& b.meters@[i].minute <= b.minute
        &&& b.meters@[i].calls <= b.meters@[i].calls_per_minute
        &&& b.meters@[i].active <= b.meters@[i].max_active
        &&& (b.meters@[i].parent matches Some(p) ==> p < b.meters@.len() && b.meters@[p as int].in_use
            && b.meters@[p as int].depth < b.meters@[i].depth)
    }) by {
        assert(a.meters@[i].in_use);
        if let Some(p) = a.meters@[i].parent {
            assert(a.meters@[p as int].in_use);
            assert(same_place(a.meters@[p as int], b.meters@[p as int]));
        }
    }
}

// ---- What happened, told without the meters ----

/// One thing that happened. `up` is every credential that the request was made under: the one that was
/// presented and all above it.
pub(crate) ghost enum Event {
    Made { slot: int },
    Admitted { up: spec_fn(int) -> bool, minute: u64 },
    Ended { up: spec_fn(int) -> bool },
    Refused,
}

/// How many requests of `minute` were admitted under `k`, since `k` was made.
pub(crate) open spec fn admitted(h: Seq<Event>, k: int, minute: u64) -> int
    decreases h.len(),
{
    if h.len() == 0 {
        0
    } else {
        let before = admitted(h.drop_last(), k, minute);
        match h.last() {
            Event::Made { slot } => if slot == k { 0 } else { before },
            Event::Admitted { up, minute: m } => if up(k) && m == minute { before + 1 } else { before },
            _ => before,
        }
    }
}

/// How many requests under `k` are running.
pub(crate) open spec fn running(h: Seq<Event>, k: int) -> int
    decreases h.len(),
{
    if h.len() == 0 {
        0
    } else {
        let before = running(h.drop_last(), k);
        match h.last() {
            Event::Made { slot } => if slot == k { 0 } else { before },
            Event::Admitted { up, .. } => if up(k) { before + 1 } else { before },
            Event::Ended { up } => if up(k) { before - 1 } else { before },
            Event::Refused => before,
        }
    }
}

pub(crate) open spec fn up_from(m: Seq<Meter>, slot: int) -> spec_fn(int) -> bool {
    |k: int| on_path(m, slot, k)
}

/// How many of the open requests run under `k`.
pub(crate) open spec fn open_under(m: Seq<Meter>, open: Seq<usize>, k: int) -> int
    decreases open.len(),
{
    if open.len() == 0 {
        0
    } else {
        open_under(m, open.drop_last(), k) + if on_path(m, open.last() as int, k) { 1int } else { 0 }
    }
}

/// The meters tell the same as the history.
#[verifier::opaque]
pub(crate) open spec fn agree(s: Meters, h: Seq<Event>, open: Seq<usize>) -> bool {
    &&& s.well_formed()
    &&& forall|i: int| 0 <= i < open.len() ==> (#[trigger] open[i]) < s.meters@.len() && s.meters@[open[i] as int].in_use
    &&& forall|k: int| 0 <= k < s.meters@.len() && (#[trigger] s.meters@[k]).in_use ==> {
        &&& running(h, k) == s.meters@[k].active
        &&& open_under(s.meters@, open, k) == s.meters@[k].active
        &&& forall|minute: u64| #[trigger] admitted(h, k, minute) <= s.meters@[k].calls_per_minute
        &&& admitted(h, k, s.meters@[k].minute) == s.meters@[k].calls
        &&& forall|minute: u64| minute > s.meters@[k].minute ==> #[trigger] admitted(h, k, minute) == 0
    }
}

proof fn open_under_same(a: Seq<Meter>, b: Seq<Meter>, open: Seq<usize>, k: int)
    requires
        tree(a),
        a.len() <= b.len(),
        forall|i: int| 0 <= i < open.len() ==> (#[trigger] open[i]) < a.len() && a[open[i] as int].in_use,
        forall|i: int| 0 <= i < a.len() && (#[trigger] a[i]).in_use ==> same_place(a[i], b[i]),
    ensures open_under(a, open, k) == open_under(b, open, k),
    decreases open.len(),
{
    if open.len() > 0 {
        let rest = open.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies (#[trigger] rest[i]) < a.len() && a[rest[i] as int].in_use by {
            assert(rest[i] == open[i]);
        }
        open_under_same(a, b, rest, k);
        assert(open[open.len() - 1] < a.len());
        same_path(a, b, open.last() as int, k);
    }
}

proof fn open_under_without(m: Seq<Meter>, open: Seq<usize>, i: int, k: int)
    requires 0 <= i < open.len(),
    ensures open_under(m, open.remove(i), k) == open_under(m, open, k) - if on_path(m, open[i] as int, k) { 1int } else { 0 },
    decreases open.len(),
{
    let without = open.remove(i);
    if i == open.len() - 1 {
        assert(without =~= open.drop_last());
    } else {
        assert(without.last() == open.last());
        assert(without.drop_last() =~= open.drop_last().remove(i));
        open_under_without(m, open.drop_last(), i, k);
        assert(open.drop_last()[i] == open[i]);
    }
}

proof fn open_under_bounds(m: Seq<Meter>, open: Seq<usize>, i: int, k: int)
    requires 0 <= i < open.len(), on_path(m, open[i] as int, k),
    ensures open_under(m, open, k) > 0,
    decreases open.len(),
{
    open_under_without(m, open, i, k);
    open_under_at_least_zero(m, open.remove(i), k);
}

proof fn open_under_at_least_zero(m: Seq<Meter>, open: Seq<usize>, k: int)
    ensures open_under(m, open, k) >= 0,
    decreases open.len(),
{
    if open.len() > 0 {
        open_under_at_least_zero(m, open.drop_last(), k);
    }
}

/// No open request is under a meter that has nothing running, nor under one that is not in use.
proof fn none_under(m: Seq<Meter>, open: Seq<usize>, k: int)
    requires forall|i: int| 0 <= i < open.len() ==> !on_path(m, (#[trigger] open[i]) as int, k),
    ensures open_under(m, open, k) == 0,
    decreases open.len(),
{
    if open.len() > 0 {
        let rest = open.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies !on_path(m, (#[trigger] rest[i]) as int, k) by {
            assert(rest[i] == open[i]);
        }
        none_under(m, rest, k);
        assert(!on_path(m, open[open.len() - 1] as int, k));
    }
}

/// What the loop below needs of `agree`.
proof fn agree_gives(s: Meters, h: Seq<Event>, open: Seq<usize>)
    requires agree(s, h, open),
    ensures
        s.well_formed(),
        forall|i: int| 0 <= i < open.len() ==> (#[trigger] open[i]) < s.meters@.len() && s.meters@[open[i] as int].in_use,
{
    reveal(agree);
}

/// An open request is counted at each meter that it was charged to.
proof fn open_is_counted(s: Meters, h: Seq<Event>, open: Seq<usize>, index: int)
    requires agree(s, h, open), 0 <= index < open.len(),
    ensures forall|k: int| on_path(s.meters@, open[index] as int, k) ==> (#[trigger] s.meters@[k]).active > 0,
{
    reveal(agree);
    let slot = open[index] as int;
    assert forall|k: int| on_path(s.meters@, slot, k) implies (#[trigger] s.meters@[k]).active > 0 by {
        path_goes_up(s.meters@, slot, k);
        path_in_use(s.meters@, slot, k);
        open_under_bounds(s.meters@, open, index, k);
    }
}

proof fn nothing_yet(s: Meters)
    requires s.well_formed(), s.meters@.len() == 0,
    ensures agree(s, seq![], seq![]),
{
    reveal(agree);
}

/// What anybody may ask of the forward, in any order.
pub(crate) enum Ask {
    Make { parent: Option<usize>, calls_per_minute: u32, max_active: u32 },
    Forget { slot: usize },
    Request { slot: usize, minute: u64 },
    /// The `index`-th of the open requests ends.
    End { index: usize },
}

/// THEOREM `usage_counts_against_every_ancestor`. Any tree of credentials, made and forgotten at any time,
/// and any requests, in any order, with any clock: for every credential there is, the requests admitted in
/// any one minute for it and all its descendants together are never more than its own limit, and neither
/// are those that run at once. A request that is refused charges nobody, and one that ends gives back
/// one place to each that it was charged to.
fn usage_counts_against_every_ancestor(asks: Vec<Ask>) -> (r: (Meters, Ghost<Seq<Event>>))
    ensures
        forall|k: int, minute: u64| 0 <= k < r.0.meters@.len() && (#[trigger] r.0.meters@[k]).in_use ==>
            #[trigger] admitted(r.1@, k, minute) <= r.0.meters@[k].calls_per_minute,
        forall|k: int| 0 <= k < r.0.meters@.len() && (#[trigger] r.0.meters@[k]).in_use ==>
            0 <= running(r.1@, k) <= r.0.meters@[k].max_active,
{
    let mut s = Meters::new();
    let mut open: Vec<usize> = Vec::new();
    let ghost mut h: Seq<Event> = seq![];
    let mut asks = asks;
    proof {
        nothing_yet(s);
        assert(open@ =~= seq![]);
    }
    while asks.len() > 0
        invariant agree(s, h, open@),
        decreases asks@.len(),
    {
        let ask = match asks.pop() {
            Some(a) => a,
            None => break,
        };
        let Ghost(next) = match ask {
            Ask::Make { parent, calls_per_minute, max_active } => make(&mut s, &open, Ghost(h), parent, calls_per_minute, max_active),
            Ask::Forget { slot } => forget(&mut s, &open, Ghost(h), slot),
            Ask::Request { slot, minute } => request(&mut s, &mut open, Ghost(h), slot, minute),
            Ask::End { index } => end(&mut s, &mut open, Ghost(h), index),
        };
        proof { h = next; }
    }
    proof { reveal(agree); }
    (s, Ghost(h))
}

fn make(s: &mut Meters, open: &Vec<usize>, Ghost(h): Ghost<Seq<Event>>, parent: Option<usize>, calls: u32, active: u32) -> (g: Ghost<Seq<Event>>)
    requires agree(*old(s), h, open@),
    ensures agree(*final(s), g@, open@),
{
    proof { agree_gives(*s, h, open@); }
    match s.add(parent, calls, active) {
        Some(slot) => {
            proof { made_agrees(*old(s), *s, h, open@, slot as int, parent, calls, active); }
            Ghost(h.push(Event::Made { slot: slot as int }))
        },
        None => {
            proof { same_meters_agree(*old(s), *s, h, open@); }
            Ghost(h)
        },
    }
}

fn forget(s: &mut Meters, open: &Vec<usize>, Ghost(h): Ghost<Seq<Event>>, slot: usize) -> (g: Ghost<Seq<Event>>)
    requires agree(*old(s), h, open@),
    ensures agree(*final(s), g@, open@),
{
    proof { agree_gives(*s, h, open@); }
    if s.remove(slot) {
        proof { forgotten_agrees(*old(s), *s, h, open@, slot as int); }
    } else {
        proof { same_meters_agree(*old(s), *s, h, open@); }
    }
    Ghost(h)
}

fn request(s: &mut Meters, open: &mut Vec<usize>, Ghost(h): Ghost<Seq<Event>>, slot: usize, minute: u64) -> (g: Ghost<Seq<Event>>)
    requires agree(*old(s), h, old(open)@),
    ensures agree(*final(s), g@, final(open)@),
{
    proof { agree_gives(*s, h, open@); }
    if slot >= s.meters.len() || !s.meters[slot].in_use {
        return Ghost(h);
    }
    match s.admit(slot, minute) {
        Ok(()) => {
            open.push(slot);
            proof { admitted_agrees(*old(s), *s, h, old(open)@, slot); }
            Ghost(h.push(Event::Admitted { up: up_from(old(s).meters@, slot as int), minute: s.minute }))
        },
        Err(_) => {
            proof { refused_agrees(*old(s), *s, h, open@); }
            Ghost(h.push(Event::Refused))
        },
    }
}

fn end(s: &mut Meters, open: &mut Vec<usize>, Ghost(h): Ghost<Seq<Event>>, index: usize) -> (g: Ghost<Seq<Event>>)
    requires agree(*old(s), h, old(open)@),
    ensures agree(*final(s), g@, final(open)@),
{
    if index >= open.len() {
        return Ghost(h);
    }
    proof {
        agree_gives(*s, h, open@);
        open_is_counted(*s, h, open@, index as int);
    }
    let slot = open[index];
    s.release(slot);
    open.remove(index);
    proof { ended_agrees(*old(s), *s, h, old(open)@, index as int); }
    Ghost(h.push(Event::Ended { up: up_from(old(s).meters@, slot as int) }))
}

proof fn same_meters_agree(a: Meters, b: Meters, h: Seq<Event>, open: Seq<usize>)
    requires agree(a, h, open), b.well_formed(), a.meters@ == b.meters@,
    ensures agree(b, h, open),
{
    reveal(agree);
}

proof fn made_agrees(a: Meters, b: Meters, h: Seq<Event>, open: Seq<usize>, slot: int, parent: Option<usize>, calls: u32, active: u32)
    requires agree(a, h, open), b.well_formed(), a.minute == b.minute, added(a, b, slot, parent, calls, active),
    ensures agree(b, h.push(Event::Made { slot }), open),
{
    reveal(agree);
    let g = h.push(Event::Made { slot });
    assert(g.drop_last() =~= h);
    let (x, y) = (a.meters@, b.meters@);
    assert forall|i: int| 0 <= i < open.len() implies (#[trigger] open[i]) < y.len() && y[open[i] as int].in_use by {
        assert(x[open[i] as int].in_use);
    }
    assert forall|i: int| 0 <= i < x.len() && (#[trigger] x[i]).in_use implies same_place(x[i], y[i]) by {}
    assert forall|k: int| 0 <= k < y.len() && (#[trigger] y[k]).in_use implies ({
        &&& running(g, k) == y[k].active
        &&& open_under(y, open, k) == y[k].active
        &&& forall|minute: u64| #[trigger] admitted(g, k, minute) <= y[k].calls_per_minute
        &&& admitted(g, k, y[k].minute) == y[k].calls
        &&& forall|minute: u64| minute > y[k].minute ==> #[trigger] admitted(g, k, minute) == 0
    }) by {
        open_under_same(x, y, open, k);
        if k == slot {
            assert forall|i: int| 0 <= i < open.len() implies !on_path(x, (#[trigger] open[i]) as int, k) by {
                if on_path(x, open[i] as int, k) {
                    path_goes_up(x, open[i] as int, k);
                    path_in_use(x, open[i] as int, k);
                }
            }
            none_under(x, open, k);
        } else {
            assert(x[k].in_use);
            assert forall|minute: u64| #[trigger] admitted(g, k, minute) == admitted(h, k, minute) by {}
        }
    }
}

proof fn forgotten_agrees(a: Meters, b: Meters, h: Seq<Event>, open: Seq<usize>, slot: int)
    requires agree(a, h, open), b.well_formed(), a.minute == b.minute, removed(a, b, slot),
    ensures agree(b, h, open),
{
    reveal(agree);
    let (x, y) = (a.meters@, b.meters@);
    assert forall|i: int| 0 <= i < open.len() implies (#[trigger] open[i]) < y.len() && y[open[i] as int].in_use by {
        assert(x[open[i] as int].in_use);
        if open[i] == slot {
            assert(on_path(x, slot, slot));
            open_under_bounds(x, open, i, slot);
        }
    }
    assert forall|i: int| 0 <= i < y.len() && (#[trigger] y[i]).in_use implies same_place(y[i], x[i]) by {}
    assert forall|k: int| 0 <= k < y.len() && (#[trigger] y[k]).in_use implies ({
        &&& running(h, k) == y[k].active
        &&& open_under(y, open, k) == y[k].active
        &&& forall|minute: u64| #[trigger] admitted(h, k, minute) <= y[k].calls_per_minute
        &&& admitted(h, k, y[k].minute) == y[k].calls
        &&& forall|minute: u64| minute > y[k].minute ==> #[trigger] admitted(h, k, minute) == 0
    }) by {
        assert(x[k].in_use);
        open_under_same(y, x, open, k);
    }
}

proof fn refused_agrees(a: Meters, b: Meters, h: Seq<Event>, open: Seq<usize>)
    requires agree(a, h, open), b.well_formed(), a.meters@ == b.meters@,
    ensures agree(b, h.push(Event::Refused), open),
{
    reveal(agree);
    let g = h.push(Event::Refused);
    assert(g.drop_last() =~= h);
    assert forall|k: int, minute: u64| #[trigger] admitted(g, k, minute) == admitted(h, k, minute) by {}
    assert forall|k: int| 0 <= k < b.meters@.len() && (#[trigger] b.meters@[k]).in_use implies running(g, k) == b.meters@[k].active by {
        assert(a.meters@[k].in_use);
    }
}

proof fn admitted_agrees(a: Meters, b: Meters, h: Seq<Event>, open: Seq<usize>, slot: usize)
    requires
        agree(a, h, open),
        b.well_formed(),
        a.minute <= b.minute,
        slot < a.meters@.len(),
        a.meters@[slot as int].in_use,
        charged(a.meters@, b.meters@, slot as int, b.minute),
    ensures agree(b, h.push(Event::Admitted { up: up_from(a.meters@, slot as int), minute: b.minute }), open.push(slot)),
{
    reveal(agree);
    let (x, y, now) = (a.meters@, b.meters@, b.minute);
    let up = up_from(x, slot as int);
    let g = h.push(Event::Admitted { up, minute: now });
    let more = open.push(slot);
    assert(g.drop_last() =~= h);
    assert(more.drop_last() =~= open);
    assert forall|i: int| 0 <= i < x.len() && (#[trigger] x[i]).in_use implies same_place(x[i], y[i]) by {}
    assert forall|i: int| 0 <= i < more.len() implies (#[trigger] more[i]) < y.len() && y[more[i] as int].in_use by {
        if i < open.len() {
            assert(more[i] == open[i]);
            assert(x[open[i] as int].in_use);
        }
        assert(x[more[i] as int].in_use);
    }
    assert forall|k: int| 0 <= k < y.len() && (#[trigger] y[k]).in_use implies ({
        &&& running(g, k) == y[k].active
        &&& open_under(y, more, k) == y[k].active
        &&& forall|minute: u64| #[trigger] admitted(g, k, minute) <= y[k].calls_per_minute
        &&& admitted(g, k, y[k].minute) == y[k].calls
        &&& forall|minute: u64| minute > y[k].minute ==> #[trigger] admitted(g, k, minute) == 0
    }) by {
        assert(x[k].in_use);
        open_under_same(x, y, open, k);
        same_path(x, y, slot as int, k);
        assert(up(k) == on_path(x, slot as int, k));
        assert forall|minute: u64| #[trigger] admitted(g, k, minute)
            == admitted(h, k, minute) + if on_path(x, slot as int, k) && minute == now { 1int } else { 0 } by {}
        if on_path(x, slot as int, k) {
            assert(plus_one(x[k], y[k], now));
            assert(admitted(h, k, now) == calls_in(x[k], now));
        }
    }
}

/// What `agree` says of one meter.
pub(crate) open spec fn agrees_at(m: Seq<Meter>, h: Seq<Event>, open: Seq<usize>, k: int) -> bool {
    &&& running(h, k) == m[k].active
    &&& open_under(m, open, k) == m[k].active
    &&& forall|minute: u64| #[trigger] admitted(h, k, minute) <= m[k].calls_per_minute
    &&& admitted(h, k, m[k].minute) == m[k].calls
    &&& forall|minute: u64| minute > m[k].minute ==> #[trigger] admitted(h, k, minute) == 0
}

proof fn ended_at(x: Seq<Meter>, y: Seq<Meter>, h: Seq<Event>, open: Seq<usize>, index: int, k: int)
    requires
        tree(x),
        0 <= k < x.len(),
        x[k].in_use,
        agrees_at(x, h, open, k),
        0 <= index < open.len(),
        released(x, y, open[index] as int),
        forall|i: int| 0 <= i < open.remove(index).len() ==> (#[trigger] open.remove(index)[i]) < x.len() && x[open.remove(index)[i] as int].in_use,
    ensures agrees_at(y, h.push(Event::Ended { up: up_from(x, open[index] as int) }), open.remove(index), k),
{
    let slot = open[index] as int;
    let up = up_from(x, slot);
    let g = h.push(Event::Ended { up });
    assert(g.drop_last() =~= h);
    assert forall|i: int| 0 <= i < x.len() && (#[trigger] x[i]).in_use implies same_place(x[i], y[i]) by {}
    open_under_same(x, y, open.remove(index), k);
    open_under_without(x, open, index, k);
    assert(up(k) == on_path(x, slot, k));
    assert forall|minute: u64| #[trigger] admitted(g, k, minute) == admitted(h, k, minute) by {}
}

proof fn ended_agrees(a: Meters, b: Meters, h: Seq<Event>, open: Seq<usize>, index: int)
    requires
        agree(a, h, open),
        b.well_formed(),
        a.minute == b.minute,
        0 <= index < open.len(),
        released(a.meters@, b.meters@, open[index] as int),
    ensures agree(b, h.push(Event::Ended { up: up_from(a.meters@, open[index] as int) }), open.remove(index)),
{
    reveal(agree);
    let (x, y) = (a.meters@, b.meters@);
    let g = h.push(Event::Ended { up: up_from(x, open[index] as int) });
    let less = open.remove(index);
    assert forall|i: int| 0 <= i < less.len() implies (#[trigger] less[i]) < x.len() && x[less[i] as int].in_use && y[less[i] as int].in_use by {
        let j = if i < index { i } else { i + 1 };
        assert(less[i] == open[j]);
        assert(x[open[j] as int].in_use);
    }
    assert forall|k: int| 0 <= k < y.len() && (#[trigger] y[k]).in_use implies agrees_at(y, g, less, k) by {
        assert(x[k].in_use);
        assert(agrees_at(x, h, open, k));
        ended_at(x, y, h, open, index, k);
    }
}

} // verus!
