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
            Some(h) if self.accepted(held) => Floor {
                revision: if self.revision > h.revision { self.revision } else { h.revision },
                generations: Seq::new(h.generations.len(), |i: int| if self.asks(i) > h.generations[i] { self.asks(i) } else { h.generations[i] }),
            },
            Some(h) => h,
        }
    }
    /// It has a higher revision, or raises something.
    pub(crate) open spec fn accepted(self, held: Option<Floor>) -> bool { held matches Some(h) ==> self.revision > h.revision || self.raises(h.generations) }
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
/// `FloorEntry::advance` for each later one leave the floor that `Registry` says, and report of each
/// fact whether it was accepted and whether it changed a generation as `Fact` says.
pub(crate) fn subtree_floor(facts: Vec<(u32, u64)>, n: Ghost<Name>) -> (r: Option<FloorEntry>)
    ensures (match r { Some(e) => Some(e.floor()), None => None::<Floor> }) == Registry::empty().run(subtree_facts(n@, facts@)).held(n@)
{
    let mut held: Option<FloorEntry> = None;
    let mut i = 0;
    let ghost all = subtree_facts(n@, facts@);
    while i < facts.len()
        invariant i <= facts@.len(), all == subtree_facts(n@, facts@),
            (match held { Some(e) => Some(e.floor()), None => None::<Floor> }) == Registry::empty().run(all.take(i as int)).held(n@),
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
            if before is Some { assert(f.raises(before->0.generations) == (generation > before->0.generations[0])); }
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
    ensures (match r { Some(e) => Some(e.floor()), None => None::<Floor> }) == Registry::empty().run(subject_facts(n@, facts@)).held(n@)
{
    let mut held: Option<SubjectFloorEntry> = None;
    let mut i = 0;
    let ghost all = subject_facts(n@, facts@);
    while i < facts.len()
        invariant i <= facts@.len(), all == subject_facts(n@, facts@),
            (match held { Some(e) => Some(e.floor()), None => None::<Floor> }) == Registry::empty().run(all.take(i as int)).held(n@),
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
            if before is Some { let h = before->0; assert(f.raises(h.generations) == exists|j: int| 0 <= j < 3 && #[trigger] named[j] && generation > h.generations[j]); }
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

proof fn same_floors(x: Registry, y: Registry)
    requires forall|n: Name| #[trigger] x.held(n) == y.held(n) ensures x.floors == y.floors
{
    assert forall|n: Name| #[trigger] x.floors.contains_key(n) == y.floors.contains_key(n) by { assert(x.held(n) == y.held(n)); }
    assert forall|n: Name| #[trigger] x.floors.contains_key(n) implies x.floors[n] == y.floors[n] by { assert(x.held(n) == y.held(n)); }
    assert(x.floors =~= y.floors);
}
/// `h` is the sum of the facts about `n`: at least the generation and the revision that each of them
/// asks for, and of each no more than some fact asks for. Without a fact about `n` there is no floor.
pub(crate) open spec fn sum(facts: Seq<Fact>, n: Name, h: Option<Floor>) -> bool {
    match h {
        Some(h) => {
            &&& h.generations.len() == n.width()
            &&& forall|x: int| 0 <= x < facts.len() && (#[trigger] facts[x]).name == n ==> facts[x].revision <= h.revision && forall|i: int| 0 <= i < n.width() ==> facts[x].asks(i) <= #[trigger] h.generations[i]
            &&& exists|x: int| 0 <= x < facts.len() && (#[trigger] facts[x]).name == n && facts[x].revision == h.revision
            &&& forall|i: int| 0 <= i < n.width() ==> asked_by_some(facts, n, i, #[trigger] h.generations[i])
        }
        None => forall|x: int| 0 <= x < facts.len() ==> (#[trigger] facts[x]).name != n,
    }
}
/// Some fact about `n` asks for exactly `generation` of the right `i`.
pub(crate) open spec fn asked_by_some(facts: Seq<Fact>, n: Name, i: int, generation: u32) -> bool {
    exists|x: int| 0 <= x < facts.len() && (#[trigger] facts[x]).name == n && facts[x].asks(i) == generation
}
/// THEOREM. The floor held for a name, a subtree or a subject in one, after any facts, from an empty
/// registry, is their sum: for each right the highest generation that any of them asks for, and the
/// highest revision of any of them.
pub(crate) proof fn floors_add_up(facts: Seq<Fact>, n: Name)
    requires all_wf(facts)
    ensures sum(facts, n, Registry::empty().run(facts).held(n))
    decreases facts.len()
{
    if facts.len() > 0 {
        let (rest, last) = (facts.drop_last(), facts.len() - 1);
        let l = facts[last];
        assert(forall|x: int| 0 <= x < last ==> #[trigger] rest[x] == facts[x]);
        floors_add_up(rest, n);
        let before = Registry::empty().run(rest).held(n);
        let after = Registry::empty().run(facts).held(n);
        assert(after == if l.name == n { Some(l.on(before)) } else { before });
        assert(l.wf());
        if after is None {
            assert forall|x: int| 0 <= x < facts.len() implies (#[trigger] facts[x]).name != n by { if x < last { assert(rest[x] == facts[x]); } }
        } else {
            let h = after->0;
            assert(h.generations.len() == n.width());
            if l.name == n && before is Some {
                let b = before->0;
                assert forall|i: int| 0 <= i < n.width() implies #[trigger] h.generations[i] == (if l.asks(i) > b.generations[i] { l.asks(i) } else { b.generations[i] }) by {
                    if !l.accepted(before) { assert(!l.raises(b.generations)); if l.named[i] { assert(l.generation <= b.generations[i]); } }
                }
                assert(h.revision == if l.revision > b.revision { l.revision } else { b.revision });
            }
            assert forall|x: int| 0 <= x < facts.len() && (#[trigger] facts[x]).name == n implies facts[x].revision <= h.revision && forall|i: int| 0 <= i < n.width() ==> facts[x].asks(i) <= #[trigger] h.generations[i] by {
                if x < last { assert(rest[x] == facts[x]); let b = before->0; assert(forall|i: int| 0 <= i < n.width() ==> facts[x].asks(i) <= #[trigger] b.generations[i]); }
            }
            if l.name == n && (before is None || l.revision > before->0.revision) { assert(facts[last].revision == h.revision); } else {
                let x = choose|x: int| 0 <= x < rest.len() && (#[trigger] rest[x]).name == n && rest[x].revision == before->0.revision;
                assert(facts[x].revision == h.revision);
            }
            assert forall|i: int| 0 <= i < n.width() implies asked_by_some(facts, n, i, #[trigger] h.generations[i]) by {
                if l.name == n && (before is None || l.asks(i) > before->0.generations[i]) { assert(facts[last].asks(i) == h.generations[i]); } else {
                    assert(asked_by_some(rest, n, i, before->0.generations[i]));
                    let x = choose|x: int| 0 <= x < rest.len() && (#[trigger] rest[x]).name == n && rest[x].asks(i) == before->0.generations[i];
                    assert(facts[x].asks(i) == h.generations[i]);
                }
            }
        }
    }
}
proof fn one_sum(a: Seq<Fact>, b: Seq<Fact>, n: Name, x: Option<Floor>, y: Option<Floor>)
    requires sum(a, n, x), sum(b, n, y), forall|f: Fact| #[trigger] a.contains(f) ==> b.contains(f)
    ensures x is Some ==> y is Some && x->0.revision <= y->0.revision && forall|i: int| 0 <= i < n.width() ==> #[trigger] x->0.generations[i] <= y->0.generations[i]
{
    if x is Some {
        let k = choose|k: int| 0 <= k < a.len() && (#[trigger] a[k]).name == n && a[k].revision == x->0.revision;
        assert(a.contains(a[k])); assert(b.contains(a[k]));
        let m = choose|m: int| 0 <= m < b.len() && b[m] == a[k];
        assert(b[m].name == n);
        assert forall|i: int| 0 <= i < n.width() implies #[trigger] x->0.generations[i] <= y->0.generations[i] by {
            assert(asked_by_some(a, n, i, x->0.generations[i]));
            let k = choose|k: int| 0 <= k < a.len() && (#[trigger] a[k]).name == n && a[k].asks(i) == x->0.generations[i];
            assert(a.contains(a[k])); assert(b.contains(a[k]));
            let m = choose|m: int| 0 <= m < b.len() && b[m] == a[k];
            assert(b[m].name == n);
            assert(b[m].asks(i) <= y->0.generations[i]);
        }
    }
}
/// THEOREM. The order in which facts arrive does not matter, nor how often each arrives, nor which
/// revisions they have: after the same facts a new registry holds the same floors, for subtrees and for
/// subjects, and so refuses the same credentials and the same requests.
pub(crate) proof fn any_order_revokes_the_same(a: Seq<Fact>, b: Seq<Fact>, c: Credential, q: Request)
    requires all_wf(a), all_wf(b), forall|f: Fact| #[trigger] a.contains(f) <==> b.contains(f)
    ensures Registry::empty().run(a).floors == Registry::empty().run(b).floors,
        c.refused_by(Registry::empty().run(a)) == c.refused_by(Registry::empty().run(b)),
        q.refused_by(Registry::empty().run(a)) == q.refused_by(Registry::empty().run(b)),
{
    let (x, y) = (Registry::empty().run(a), Registry::empty().run(b));
    assert forall|n: Name| #[trigger] x.held(n) == y.held(n) by {
        floors_add_up(a, n); floors_add_up(b, n);
        one_sum(a, b, n, x.held(n), y.held(n)); one_sum(b, a, n, y.held(n), x.held(n));
        if x.held(n) is Some { assert(x.held(n)->0.generations =~= y.held(n)->0.generations); }
    }
    same_floors(x, y);
}
/// THEOREM. What a subtree floor revokes is refused from its arrival on, whatever arrived before it and
/// whatever after: a credential below its generation, for a scope in its subtree.
pub(crate) proof fn a_subtree_floor_that_arrived_refuses(facts: Seq<Fact>, x: int, p: u32, c: Credential)
    requires all_wf(facts), 0 <= x < facts.len(), facts[x].name == Name::Subtree(c.authority, c.topology_epoch, p), c.scopes.contains(p),
        facts[x].named[0], c.generation < facts[x].generation,
    ensures c.refused_by(Registry::empty().run(facts))
{
    floors_add_up(facts, facts[x].name);
    let h = Registry::empty().run(facts).held(facts[x].name)->0;
    assert(facts[x].asks(0) <= h.generations[0]);
}
/// THEOREM. How often an auth epoch advanced does depend on the order: generation 5 at revision 1 and then
/// 3 at revision 2 advance it once, the other way round twice. So a log that keeps the order of acceptance
/// gives the same epochs, and one that does not gives only the same floors.
pub(crate) proof fn epochs_count_the_rises(n: Name)
    requires n is Subtree
    ensures ({
        let five = Fact { name: n, named: seq![true], generation: 5, revision: 1 };
        let three = Fact { name: n, named: seq![true], generation: 3, revision: 2 };
        &&& Registry::empty().run(seq![five, three]).epoch(n.authority()) == 1
        &&& Registry::empty().run(seq![three, five]).epoch(n.authority()) == 2
    })
{
    let five = Fact { name: n, named: seq![true], generation: 5, revision: 1 };
    let three = Fact { name: n, named: seq![true], generation: 3, revision: 2 };
    reveal_with_fuel(Registry::run, 3);
    assert(seq![five, three].drop_last() =~= seq![five]); assert(seq![three, five].drop_last() =~= seq![three]);
    assert(seq![five].drop_last() =~= Seq::<Fact>::empty()); assert(seq![three].drop_last() =~= Seq::<Fact>::empty());
    assert(five.named[0] && three.named[0]);
    assert(five.alone().generations =~= seq![5u32]); assert(three.alone().generations =~= seq![3u32]);
    assert(five.raises(three.alone().generations));
}
/// THEOREM. What a subject floor removes is removed from its arrival on, whatever arrived before it and
/// whatever after: a request for a right that it names, at a target in its scope, is refused unless a
/// root-direct leaf at its generation or above asks.
pub(crate) proof fn a_subject_floor_that_arrived_refuses(facts: Seq<Fact>, x: int, p: u32, i: int, q: Request)
    requires all_wf(facts), 0 <= x < facts.len(), 0 <= i < 3,
        facts[x].name == Name::Subject(q.leaf.authority, q.leaf.topology_epoch, p, q.subject), q.leaf.scopes.contains(p),
        facts[x].named[i], q.requested[i], facts[x].generation > 0, q.one_hop || q.leaf.generation < facts[x].generation,
    ensures q.refused_by(Registry::empty().run(facts))
{
    let n = facts[x].name;
    floors_add_up(facts, n);
    let h = Registry::empty().run(facts).held(n)->0;
    assert(facts[x].asks(i) <= h.generations[i]);
    assert(floor_refuses(h, q.requested, q.leaf.generation, q.one_hop));
}
/// THEOREM. A fact that a registry took in before changes nothing when it comes again, whatever came
/// between: no floor, no watermark, no auth epoch. It is not accepted, so the log does not grow.
pub(crate) proof fn a_repeat_changes_nothing(r: Registry, facts: Seq<Fact>, x: int)
    requires r.wf(), all_wf(facts), 0 <= x < facts.len()
    ensures !facts[x].accepted(r.run(facts).held(facts[x].name)), r.run(facts).after(facts[x]) == r.run(facts)
{
    let f = facts[x];
    let (upto, more) = (facts.take(x + 1), facts.skip(x + 1));
    assert(all_wf(upto)) by { assert(forall|i: int| 0 <= i <= x ==> #[trigger] upto[i] == facts[i]); }
    assert(all_wf(more)) by { assert(forall|i: int| 0 <= i < more.len() ==> #[trigger] more[i] == facts[i + x + 1]); }
    assert(upto + more =~= facts);
    run_on(r, upto, more);
    floors_only_rise(r, upto);
    floors_only_rise(r.run(upto), more);
    assert(upto.last() == f);
    let before = r.run(upto.drop_last()).held(f.name);
    let met = r.run(upto);
    assert(met.held(f.name) == Some(f.on(before)));
    assert(met.floors.contains_key(f.name));
    let (m, h) = (met.floors[f.name], r.run(facts).floors[f.name]);
    assert(f.wf());
    assert(m.revision >= f.revision);
    assert forall|i: int| 0 <= i < f.named.len() && #[trigger] f.named[i] implies f.generation <= h.generations[i] by {
        assert(f.asks(i) == f.generation);
        if before is Some && !f.accepted(before) { assert(!f.raises(before->0.generations)); }
        assert(m.generations[i] >= f.generation);
        assert(h.generations[i] >= m.generations[i]);
    }
}
proof fn run_on(r: Registry, a: Seq<Fact>, b: Seq<Fact>)
    ensures r.run(a + b) == r.run(a).run(b) decreases b.len()
{
    if b.len() == 0 { assert(a + b =~= a); } else {
        assert((a + b).drop_last() =~= a + b.drop_last()); assert((a + b).last() == b.last());
        run_on(r, a, b.drop_last());
    }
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
