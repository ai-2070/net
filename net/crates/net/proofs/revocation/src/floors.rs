//! Floors over any sequence of facts. A subtree floor is treated as a subject floor with one right,
//! so that one argument covers both.
use vstd::prelude::*;
use crate::floor_rules::*;
use crate::org_revocation_rules::raise_floor;
verus! {
/// What a floor is held for: `(authority, topology_epoch, path)`, and the subject of a subject floor.
pub enum Name {
    Subtree([u8; 32], u32, u32),
    Subject([u8; 32], u32, u32, [u8; 32]),
}
impl Name {
    /// How many generations a floor of this kind has.
    pub(crate) open spec fn width(self) -> nat { if self is Subtree { 1 } else { 3 } }
    pub(crate) open spec fn authority(self) -> [u8; 32] { match self { Name::Subtree(a, _, _) => a, Name::Subject(a, _, _, _) => a } }
}
/// A verified floor fact. A subtree floor names its only generation.
pub struct Fact { pub name: Name, pub named: Seq<bool>, pub generation: u32, pub revision: u64 }
/// A floor held.
pub struct Floor { pub revision: u64, pub generations: Seq<u32> }
/// The floor registry: the floors held, and how often each authority's auth epoch advanced.
pub struct Registry { pub floors: Map<Name, Floor>, pub epochs: Map<[u8; 32], nat> }

impl Fact {
    pub(crate) open spec fn wf(self) -> bool { self.named.len() == self.name.width() }
    /// The generation it asks for the right `i`.
    pub(crate) open spec fn asks(self, i: int) -> u32 { if self.named[i] { self.generation } else { 0 } }
    /// Whether it raises anything above `held`.
    pub(crate) open spec fn raises(self, held: Seq<u32>) -> bool { exists|i: int| 0 <= i < self.named.len() && #[trigger] self.named[i] && self.generation > held[i] }
    pub(crate) open spec fn alone(self) -> Floor { Floor { revision: self.revision, generations: Seq::new(self.named.len(), |i: int| self.asks(i)) } }
    /// What is held of its name after it met `held`.
    pub(crate) open spec fn on(self, held: Option<Floor>) -> Floor {
        match held {
            None => self.alone(),
            Some(h) if self.revision > h.revision => Floor {
                revision: self.revision,
                generations: Seq::new(h.generations.len(), |i: int| if self.asks(i) > h.generations[i] { self.asks(i) } else { h.generations[i] }),
            },
            Some(h) => h,
        }
    }
    pub(crate) open spec fn accepted(self, held: Option<Floor>) -> bool { held matches Some(h) ==> self.revision > h.revision }
    pub(crate) open spec fn changes(self, held: Option<Floor>) -> bool {
        self.accepted(held) && self.raises(match held { Some(h) => h.generations, None => Seq::new(self.named.len(), |i: int| 0u32) })
    }
}
impl Registry {
    pub(crate) open spec fn empty() -> Self { Registry { floors: Map::empty(), epochs: Map::empty() } }
    pub(crate) open spec fn held(self, n: Name) -> Option<Floor> { if self.floors.contains_key(n) { Some(self.floors[n]) } else { None } }
    pub(crate) open spec fn epoch(self, authority: [u8; 32]) -> nat { if self.epochs.contains_key(authority) { self.epochs[authority] } else { 0 } }
    pub(crate) open spec fn wf(self) -> bool { forall|n: Name| #[trigger] self.floors.contains_key(n) ==> self.floors[n].generations.len() == n.width() }
    /// The registry after it took in `f`, as `apply_tracked` and `apply_subject_tracked` do it.
    pub(crate) open spec fn after(self, f: Fact) -> Self {
        if !f.accepted(self.held(f.name)) { self } else {
            Registry {
                floors: self.floors.insert(f.name, f.on(self.held(f.name))),
                epochs: if f.name is Subtree && f.changes(self.held(f.name)) { self.epochs.insert(f.name.authority(), self.epoch(f.name.authority()) + 1) } else { self.epochs },
            }
        }
    }
    pub(crate) open spec fn run(self, facts: Seq<Fact>) -> Self decreases facts.len() {
        if facts.len() == 0 { self } else { self.run(facts.drop_last()).after(facts.last()) }
    }
    /// The facts of `facts` that were accepted, in that order: what the log holds.
    pub(crate) open spec fn logged(self, facts: Seq<Fact>) -> Seq<Fact> decreases facts.len() {
        if facts.len() == 0 { facts } else {
            let (log, f) = (self.logged(facts.drop_last()), facts.last());
            if f.accepted(self.run(facts.drop_last()).held(f.name)) { log.push(f) } else { log }
        }
    }
}
pub(crate) open spec fn all_wf(facts: Seq<Fact>) -> bool { forall|i: int| 0 <= i < facts.len() ==> (#[trigger] facts[i]).wf() }
/// The facts of one name, in their order.
pub(crate) open spec fn of(facts: Seq<Fact>, n: Name) -> Seq<Fact> decreases facts.len() {
    if facts.len() == 0 { facts } else if facts.last().name == n { of(facts.drop_last(), n).push(facts.last()) } else { of(facts.drop_last(), n) }
}
/// One name's floor after `facts`, all taken to be about it.
pub(crate) open spec fn run_one(held: Option<Floor>, facts: Seq<Fact>) -> Option<Floor> decreases facts.len() {
    if facts.len() == 0 { held } else { Some(facts.last().on(run_one(held, facts.drop_last()))) }
}

// The rules that ship do what `Fact::on` says.

impl FloorEntry { pub(crate) open spec fn floor(self) -> Floor { Floor { revision: self.revision, generations: seq![self.minimum_generation] } } }
impl SubjectFloorEntry { pub(crate) open spec fn floor(self) -> Floor { Floor { revision: self.revision, generations: self.generations@ } } }
pub(crate) open spec fn subtree_facts(n: Name, facts: Seq<(u32, u64)>) -> Seq<Fact> {
    facts.map_values(|f: (u32, u64)| Fact { name: n, named: seq![true], generation: f.0, revision: f.1 })
}
pub(crate) open spec fn subject_facts(n: Name, facts: Seq<([bool; 3], u32, u64)>) -> Seq<Fact> {
    facts.map_values(|f: ([bool; 3], u32, u64)| Fact { name: n, named: f.0@, generation: f.1, revision: f.2 })
}

/// THEOREM. `FloorEntry::first` for the first fact `(generation, revision)` of a subtree and
/// `FloorEntry::advance` for each later one leave the floor that `run_one` says, and report of each
/// fact whether it was accepted and whether it changed a generation as `Fact` says.
pub(crate) fn subtree_floor(facts: Vec<(u32, u64)>, n: Ghost<Name>) -> (r: Option<FloorEntry>)
    ensures (match r { Some(e) => Some(e.floor()), None => None::<Floor> }) == run_one(None, subtree_facts(n@, facts@))
{
    let mut held: Option<FloorEntry> = None;
    let mut i = 0;
    let ghost all = subtree_facts(n@, facts@);
    while i < facts.len()
        invariant i <= facts@.len(), all == subtree_facts(n@, facts@),
            (match held { Some(e) => Some(e.floor()), None => None::<Floor> }) == run_one(None, all.take(i as int)),
        decreases facts@.len() - i
    {
        let (generation, revision) = facts[i];
        let ghost before = match held { Some(e) => Some(e.floor()), None => None::<Floor> };
        let ghost f = all[i as int];
        let (e, said) = match held {
            None => FloorEntry::first(generation, revision),
            Some(mut e) => { let said = e.advance(generation, revision); (e, said) }
        };
        proof {
            assert(all.take(i + 1).drop_last() =~= all.take(i as int)); assert(all.take(i + 1).last() == f);
            assert(f.named[0]);
            assert(e.floor().generations =~= f.on(before).generations);
            assert(said.accepted == f.accepted(before)); assert(said.changed == f.changes(before));
        }
        held = Some(e);
        i += 1;
    }
    proof { assert(all.take(i as int) =~= all); }
    held
}

/// THEOREM. The same for the floors of a subject, `SubjectFloorEntry::first` and `advance`.
pub(crate) fn subject_floor(facts: Vec<([bool; 3], u32, u64)>, n: Ghost<Name>) -> (r: Option<SubjectFloorEntry>)
    ensures (match r { Some(e) => Some(e.floor()), None => None::<Floor> }) == run_one(None, subject_facts(n@, facts@))
{
    let mut held: Option<SubjectFloorEntry> = None;
    let mut i = 0;
    let ghost all = subject_facts(n@, facts@);
    while i < facts.len()
        invariant i <= facts@.len(), all == subject_facts(n@, facts@),
            (match held { Some(e) => Some(e.floor()), None => None::<Floor> }) == run_one(None, all.take(i as int)),
        decreases facts@.len() - i
    {
        let (named, generation, revision) = facts[i];
        let ghost before = match held { Some(e) => Some(e.floor()), None => None::<Floor> };
        let ghost f = all[i as int];
        let (e, said) = match held {
            None => SubjectFloorEntry::first(named, generation, revision),
            Some(mut e) => { let said = e.advance(named, generation, revision); (e, said) }
        };
        proof {
            assert(all.take(i + 1).drop_last() =~= all.take(i as int)); assert(all.take(i + 1).last() == f);
            assert(forall|j: int| 0 <= j < 3 ==> f.named[j] == #[trigger] named[j]);
            assert(e.floor().generations =~= f.on(before).generations);
            assert(said.accepted == f.accepted(before)); assert(said.changed == f.changes(before));
        }
        held = Some(e);
        i += 1;
    }
    proof { assert(all.take(i as int) =~= all); }
    held
}

// Floors only rise.

/// `a` holds at least what `b` holds.
pub(crate) open spec fn at_least(a: Registry, b: Registry) -> bool {
    forall|n: Name| #[trigger] b.floors.contains_key(n) ==> {
        &&& a.floors.contains_key(n) && a.floors[n].revision >= b.floors[n].revision
        &&& a.floors[n].generations.len() == b.floors[n].generations.len()
        &&& forall|i: int| 0 <= i < b.floors[n].generations.len() ==> #[trigger] a.floors[n].generations[i] >= b.floors[n].generations[i]
    }
}
/// THEOREM. Whatever facts are applied, in whatever order and however often, no floor a registry
/// holds leaves it, no generation of it goes down, no revision watermark goes down, and no auth
/// epoch goes down.
pub(crate) proof fn floors_only_rise(r: Registry, facts: Seq<Fact>)
    requires r.wf(), all_wf(facts)
    ensures r.run(facts).wf(), at_least(r.run(facts), r), forall|a: [u8; 32]| #[trigger] r.run(facts).epoch(a) >= r.epoch(a)
    decreases facts.len()
{
    if facts.len() > 0 {
        assert(all_wf(facts.drop_last())) by { assert(forall|i: int| 0 <= i < facts.len() - 1 ==> facts.drop_last()[i] == #[trigger] facts[i]); }
        floors_only_rise(r, facts.drop_last());
        assert(facts.last().wf());
        let b = r.run(facts.drop_last());
        assert forall|a: [u8; 32]| #[trigger] r.run(facts).epoch(a) >= r.epoch(a) by { assert(b.epoch(a) >= r.epoch(a)); }
    }
}

/// A subtree-scoped credential: its generation, and the scope it is for with all scopes above it.
pub struct Credential { pub authority: [u8; 32], pub topology_epoch: u32, pub scopes: Set<u32>, pub generation: u32 }
/// What a presented leaf asks for a subject at a target, whose scopes are the target and all above it.
pub struct Request { pub leaf: Credential, pub subject: [u8; 32], pub requested: [bool; 3], pub one_hop: bool }
impl Credential {
    /// Some subtree floor over it is above its generation.
    pub(crate) open spec fn refused_by(self, r: Registry) -> bool {
        exists|p: u32| #[trigger] self.scopes.contains(p) && {
            let n = Name::Subtree(self.authority, self.topology_epoch, p);
            r.floors.contains_key(n) && self.generation < r.floors[n].generations[0]
        }
    }
}
/// `SubjectFloorEntry::refuses`, of a floor held.
pub(crate) open spec fn floor_refuses(f: Floor, requested: [bool; 3], generation: u32, one_hop: bool) -> bool {
    exists|i: int| 0 <= i < 3 && #[trigger] requested[i] && f.generations[i] > 0 && (one_hop || generation < f.generations[i])
}
impl Request {
    pub(crate) open spec fn refused_by(self, r: Registry) -> bool {
        exists|p: u32| #[trigger] self.leaf.scopes.contains(p) && {
            let n = Name::Subject(self.leaf.authority, self.leaf.topology_epoch, p, self.subject);
            r.floors.contains_key(n) && floor_refuses(r.floors[n], self.requested, self.leaf.generation, self.one_hop)
        }
    }
}
/// THEOREM. A credential that a subtree floor refuses is refused after any further facts, and so is a
/// request that a subject floor refuses, for the same topology epoch.
pub(crate) proof fn refused_stays_refused(r: Registry, facts: Seq<Fact>, c: Credential, q: Request)
    requires r.wf(), all_wf(facts)
    ensures c.refused_by(r) ==> c.refused_by(r.run(facts)), q.refused_by(r) ==> q.refused_by(r.run(facts))
{
    floors_only_rise(r, facts);
    let after = r.run(facts);
    if c.refused_by(r) {
        let p = choose|p: u32| #[trigger] c.scopes.contains(p) && { let n = Name::Subtree(c.authority, c.topology_epoch, p); r.floors.contains_key(n) && c.generation < r.floors[n].generations[0] };
        let n = Name::Subtree(c.authority, c.topology_epoch, p);
        assert(after.floors[n].generations[0] >= r.floors[n].generations[0]);
        assert(c.scopes.contains(p));
    }
    if q.refused_by(r) {
        let l = q.leaf;
        let p = choose|p: u32| #[trigger] l.scopes.contains(p) && { let n = Name::Subject(l.authority, l.topology_epoch, p, q.subject); r.floors.contains_key(n) && floor_refuses(r.floors[n], q.requested, l.generation, q.one_hop) };
        let n = Name::Subject(l.authority, l.topology_epoch, p, q.subject);
        let i = choose|i: int| 0 <= i < 3 && #[trigger] q.requested[i] && r.floors[n].generations[i] > 0 && (q.one_hop || l.generation < r.floors[n].generations[i]);
        assert(after.floors[n].generations[i] >= r.floors[n].generations[i]);
        assert(q.requested[i]); assert(l.scopes.contains(p));
    }
}
/// THEOREM. `SubjectFloorEntry::refuses` is the refusal that `Request` means.
pub(crate) fn refuses_is_that(e: &SubjectFloorEntry, requested: [bool; 3], generation: u32, one_hop: bool) -> (r: bool)
    ensures r == floor_refuses(e.floor(), requested, generation, one_hop)
{ e.refuses(requested, generation, one_hop) }

// Replay.

/// THEOREM. Applying the accepted facts again, in the order they were accepted, to the registry they
/// were first applied to (at a start: the empty one) gives the same registry: the floors, the revision
/// watermarks and the auth epochs. Each of them is accepted again.
pub(crate) proof fn replay_gives_the_same(r: Registry, facts: Seq<Fact>)
    ensures r.run(r.logged(facts)) == r.run(facts), r.logged(r.logged(facts)) == r.logged(facts)
    decreases facts.len()
{
    if facts.len() > 0 {
        let (rest, f) = (facts.drop_last(), facts.last());
        replay_gives_the_same(r, rest);
        let log = r.logged(rest);
        if f.accepted(r.run(rest).held(f.name)) {
            assert(log.push(f).drop_last() =~= log); assert(log.push(f).last() == f);
        }
    }
}

proof fn only_its_own(r: Registry, facts: Seq<Fact>, n: Name)
    ensures r.run(facts).held(n) == run_one(r.held(n), of(facts, n)) decreases facts.len()
{
    if facts.len() > 0 {
        let (rest, f) = (facts.drop_last(), facts.last());
        only_its_own(r, rest, n);
        if f.name == n { assert(of(rest, n).push(f).drop_last() =~= of(rest, n)); assert(of(rest, n).push(f).last() == f); }
    }
}
proof fn same_floors(x: Registry, y: Registry)
    requires forall|n: Name| #[trigger] x.held(n) == y.held(n) ensures x.floors == y.floors
{
    assert forall|n: Name| #[trigger] x.floors.contains_key(n) == y.floors.contains_key(n) by { assert(x.held(n) == y.held(n)); }
    assert forall|n: Name| #[trigger] x.floors.contains_key(n) implies x.floors[n] == y.floors[n] by { assert(x.held(n) == y.held(n)); }
    assert(x.floors =~= y.floors);
}
/// THEOREM. Which floors and watermarks a registry ends with depends only on the order of the facts
/// that share a name, not on how the names are interleaved.
pub(crate) proof fn only_the_order_within_a_name_matters(r: Registry, a: Seq<Fact>, b: Seq<Fact>)
    requires forall|n: Name| #[trigger] of(a, n) == of(b, n)
    ensures r.run(a).floors == r.run(b).floors
{
    assert forall|n: Name| #[trigger] r.run(a).held(n) == r.run(b).held(n) by { only_its_own(r, a, n); only_its_own(r, b, n); assert(of(a, n) == of(b, n)); }
    same_floors(r.run(a), r.run(b));
}
/// THEOREM. Within one name the order does matter: generation 5 at revision 1 and then 3 at revision
/// 2 leave 5, the other way round they leave 3. So a log has to keep the order of acceptance.
pub(crate) proof fn order_within_a_name_matters(n: Name)
    requires n is Subtree
    ensures ({
        let five = Fact { name: n, named: seq![true], generation: 5, revision: 1 };
        let three = Fact { name: n, named: seq![true], generation: 3, revision: 2 };
        &&& Registry::empty().run(seq![five, three]).floors[n] == (Floor { revision: 2, generations: seq![5u32] })
        &&& Registry::empty().run(seq![three, five]).floors[n] == (Floor { revision: 2, generations: seq![3u32] })
    })
{
    let five = Fact { name: n, named: seq![true], generation: 5, revision: 1 };
    let three = Fact { name: n, named: seq![true], generation: 3, revision: 2 };
    let e = Registry::empty();
    reveal_with_fuel(Registry::run, 3);
    assert(seq![five, three].drop_last() =~= seq![five]); assert(seq![three, five].drop_last() =~= seq![three]);
    assert(seq![five].drop_last() =~= Seq::<Fact>::empty()); assert(seq![three].drop_last() =~= Seq::<Fact>::empty());
    assert(five.named[0] && three.named[0]);
    assert(five.alone().generations =~= seq![5u32]); assert(three.alone().generations =~= seq![3u32]);
    assert(three.on(Some(five.alone())).generations =~= seq![5u32]);
}

/// If `g` is about the same name and its revision is not lower, it asks for at least as much of every right.
pub(crate) open spec fn grows(f: Fact, g: Fact) -> bool {
    f.name == g.name && f.revision <= g.revision ==> forall|k: int| 0 <= k < f.named.len() ==> #[trigger] f.asks(k) <= g.asks(k)
}
/// Of the facts of a name, one with a higher revision asks for at least as much of every right, and
/// two with the same revision ask for the same.
pub(crate) open spec fn cumulative(facts: Seq<Fact>) -> bool {
    forall|i: int, j: int| 0 <= i < facts.len() && 0 <= j < facts.len() ==> grows(#[trigger] facts[i], #[trigger] facts[j])
}
/// Fact `x` of `facts` is about `n` and has the highest revision of those that are.
pub(crate) open spec fn newest(facts: Seq<Fact>, n: Name, x: int) -> bool {
    0 <= x < facts.len() && facts[x].name == n && forall|i: int| 0 <= i < facts.len() && (#[trigger] facts[i]).name == n ==> facts[i].revision <= facts[x].revision
}
/// `h` is what the newest fact about `n` leaves by itself, or there is none.
pub(crate) open spec fn left_by_newest(facts: Seq<Fact>, n: Name, h: Option<Floor>) -> bool {
    match h {
        Some(h) => exists|x: int| #[trigger] newest(facts, n, x) && h == facts[x].alone(),
        None => forall|i: int| 0 <= i < facts.len() ==> (#[trigger] facts[i]).name != n,
    }
}
proof fn newest_on(f: Fact, l: Fact)
    requires f.wf(), l.wf(), f.name == l.name, grows(f, l)
    ensures l.on(Some(f.alone())) == if l.revision > f.revision { l.alone() } else { f.alone() }
{
    if l.revision > f.revision {
        assert forall|k: int| 0 <= k < f.named.len() implies f.asks(k) <= l.asks(k) by {}
        assert(l.on(Some(f.alone())).generations =~= l.alone().generations);
    }
}
proof fn newest_stands(facts: Seq<Fact>, n: Name)
    requires all_wf(facts), cumulative(facts)
    ensures left_by_newest(facts, n, Registry::empty().run(facts).held(n))
    decreases facts.len()
{
    if facts.len() > 0 {
        let (rest, last) = (facts.drop_last(), facts.len() - 1);
        let l = facts[last];
        assert(forall|i: int| 0 <= i < last ==> #[trigger] rest[i] == facts[i]);
        newest_stands(rest, n);
        let before = Registry::empty().run(rest).held(n);
        assert(Registry::empty().run(facts).held(n) == if l.name == n { Some(l.on(before)) } else { before });
        if before is Some {
            let x = choose|x: int| #[trigger] newest(rest, n, x) && before->0 == rest[x].alone();
            assert forall|i: int| 0 <= i < last && (#[trigger] facts[i]).name == n implies facts[i].revision <= facts[x].revision by { assert(rest[i] == facts[i]); }
            if l.name == n {
                assert(grows(facts[x], l));
                newest_on(facts[x], l);
                assert(newest(facts, n, if l.revision > facts[x].revision { last } else { x }));
            } else { assert(newest(facts, n, x)); }
        } else {
            assert forall|i: int| 0 <= i < last implies (#[trigger] facts[i]).name != n by { assert(rest[i] == facts[i]); }
            if l.name == n { assert(newest(facts, n, last)); }
        }
    }
}
/// THEOREM. If an issuer lets every higher revision ask for at least as much of every right, then any
/// order of the same facts, with any repeats, gives a new registry the same floors and watermarks.
pub(crate) proof fn any_order_if_revisions_are_cumulative(a: Seq<Fact>, b: Seq<Fact>)
    requires all_wf(a), all_wf(b), cumulative(a), cumulative(b), forall|f: Fact| #[trigger] a.contains(f) <==> b.contains(f)
    ensures Registry::empty().run(a).floors == Registry::empty().run(b).floors
{
    let (x, y) = (Registry::empty().run(a), Registry::empty().run(b));
    assert forall|n: Name| #[trigger] x.held(n) == y.held(n) by {
        newest_stands(a, n); newest_stands(b, n);
        if x.held(n) is Some {
            let i = choose|i: int| #[trigger] newest(a, n, i) && x.held(n)->0 == a[i].alone();
            assert(a.contains(a[i])); assert(b.contains(a[i]));
            let j0 = choose|j: int| 0 <= j < b.len() && b[j] == a[i];
            assert(b[j0].name == n);
            let j = choose|j: int| #[trigger] newest(b, n, j) && y.held(n)->0 == b[j].alone();
            assert(b.contains(b[j])); assert(a.contains(b[j]));
            let i0 = choose|i: int| 0 <= i < a.len() && a[i] == b[j];
            assert(a[i0].name == n);
            assert(grows(a[i], a[i0]) && grows(a[i0], a[i]));
            assert forall|k: int| 0 <= k < a[i].named.len() implies #[trigger] a[i].asks(k) == b[j].asks(k) by { assert(a[i0].asks(k) <= a[i].asks(k)); }
            assert(a[i].alone().generations =~= b[j].alone().generations);
        } else if y.held(n) is Some {
            let j = choose|j: int| #[trigger] newest(b, n, j) && y.held(n)->0 == b[j].alone();
            assert(b.contains(b[j])); assert(a.contains(b[j]));
            let i = choose|i: int| 0 <= i < a.len() && a[i] == b[j];
            assert(a[i].name == n);
        }
    }
    same_floors(x, y);
}

// Membership floors of an org.

/// THEOREM. The floor that `raise_floor` leaves after any assertions, from `held`, is the highest of
/// them and `held`. So it never goes down, and neither order nor repeats matter.
pub(crate) fn org_floor(held: u32, asserted: Vec<u32>) -> (r: u32)
    ensures r >= held, forall|i: int| 0 <= i < asserted@.len() ==> r >= #[trigger] asserted@[i], r == held || asserted@.contains(r)
{
    let mut floor = held;
    let mut i = 0;
    while i < asserted.len()
        invariant i <= asserted@.len(), floor >= held, forall|j: int| 0 <= j < i ==> floor >= #[trigger] asserted@[j], floor == held || asserted@.contains(floor),
        decreases asserted@.len() - i
    {
        let rose = raise_floor(&mut floor, asserted[i]);
        proof { if rose { assert(asserted@[i as int] == floor); } }
        i += 1;
    }
    floor
}
}
