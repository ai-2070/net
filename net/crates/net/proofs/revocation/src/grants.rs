//! The grant denylist over any sequence of merges and prunes, each with whatever clock it read.
use vstd::prelude::*;
use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::std_specs::btree::*;
use std::collections::BTreeMap;
use crate::org_revocation_rules::*;
verus! {
/// `u64::saturating_add`.
pub(crate) open spec fn sat(x: int) -> u64 { if x > u64::MAX { u64::MAX } else { x as u64 } }
/// A verifier that tolerates `skew` still accepts a grant's `not_after` at clock reading `now`.
pub(crate) open spec fn within_window(not_after: u64, now: u64, skew: u64) -> bool { now < sat(not_after + skew) }

/// The key type's `Ord` is a total order in which only equal keys are equal.
pub(crate) open spec fn key_is_ordered<K: Ord>() -> bool { obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() }
/// Both maps are trees as `BTreeMap` needs them, and only an entry has a mark.
pub(crate) open spec fn denylist_wf<K: Ord>(revoked: &BTreeMap<K, u64>, seen: &BTreeMap<K, u64>) -> bool {
    btree_map_inv(revoked) && btree_map_inv(seen) && forall|k: K| #[trigger] seen@.contains_key(k) ==> revoked@.contains_key(k)
}
pub(crate) broadcast group btree_facts {
    axiom_key_obeys_cmp_spec_meaning, axiom_spec_btree_map_len,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_get_mut_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_remove_ensures_if_obeys_cmp_concrete_eq,
}

/// An entry: the `not_after` it is kept for, and when it was first seen expired.
pub struct Entry { pub until: u64, pub seen: Option<u64> }
pub(crate) open spec fn held<K>(revoked: Map<K, u64>, seen: Map<K, u64>, k: K) -> Option<Entry> {
    if revoked.contains_key(k) { Some(Entry { until: revoked[k], seen: if seen.contains_key(k) { Some(seen[k]) } else { None } }) } else { None }
}
/// The `not_after` a merge at `now` keeps of the one asserted.
pub(crate) open spec fn kept(not_after: u64, now: u64) -> u64 { if not_after < sat(now + GRANT_TTL_SECS + SKEW_SECS) { not_after } else { sat(now + GRANT_TTL_SECS + SKEW_SECS) } }
pub(crate) open spec fn expired(not_after: u64, now: u64) -> bool { now > sat(not_after + SKEW_SECS) }
/// The entry after its grant was asserted revoked.
pub(crate) open spec fn asserted(h: Option<Entry>, not_after: u64, now: u64) -> Option<Entry> {
    if expired(not_after, now) || (h matches Some(e) && e.until >= kept(not_after, now)) { h } else { Some(Entry { until: kept(not_after, now), seen: None }) }
}
/// The entry after a prune.
pub(crate) open spec fn pruned(h: Option<Entry>, now: u64) -> Option<Entry> {
    match h {
        Some(e) if expired(e.until, now) => match e.seen {
            None => Some(Entry { until: e.until, seen: Some(now) }),
            Some(first) => if now > sat(first + GRACE_SECS) { None } else { h },
        },
        _ => h,
    }
}

// The two loops of `retire_expired_grants`.

/// What a prune leaves of an entry until it has gone through all of them: one to drop is still there.
pub(crate) open spec fn marked(h: Option<Entry>, now: u64) -> Option<Entry> { if pruned(h, now) is None { h } else { pruned(h, now) } }
/// `items` are the entries of `r`, each once.
pub(crate) open spec fn items_of<K>(items: Seq<(&K, &u64)>, r: Map<K, u64>) -> bool {
    &&& items.no_duplicates()
    &&& forall|i: int| 0 <= i < items.len() ==> r.contains_key(*(#[trigger] items[i]).0) && r[*items[i].0] == *items[i].1
    &&& forall|k: K| #[trigger] r.contains_key(k) ==> items.contains((&k, &r[k]))
}
/// The first loop has gone through `n` of `items`.
pub(crate) open spec fn marked_so_far<K>(items: Seq<(&K, &u64)>, n: int, r: Map<K, u64>, s0: Map<K, u64>, s: Map<K, u64>, dropped: Seq<K>, now: u64) -> bool {
    &&& forall|i: int| 0 <= i < items.len() ==> held(r, s, *(#[trigger] items[i]).0) == if i < n { marked(held(r, s0, *items[i].0), now) } else { held(r, s0, *items[i].0) }
    &&& forall|i: int| 0 <= i < n ==> pruned(held(r, s0, *(#[trigger] items[i]).0), now) is None ==> dropped.contains(*items[i].0)
    &&& forall|j: int| 0 <= j < dropped.len() ==> r.contains_key(#[trigger] dropped[j]) && pruned(held(r, s0, dropped[j]), now) is None
    &&& n == items.len() ==> all_marked(r, s0, s, dropped, now)
}
/// The first loop is through: `dropped` are the entries to drop.
pub(crate) open spec fn all_marked<K>(r: Map<K, u64>, s0: Map<K, u64>, s: Map<K, u64>, dropped: Seq<K>, now: u64) -> bool {
    forall|k: K| #[trigger] held(r, s, k) == marked(held(r, s0, k), now) && (dropped.contains(k) <==> held(r, s0, k) is Some && pruned(held(r, s0, k), now) is None)
}
proof fn all_are_marked<K>(items: Seq<(&K, &u64)>, r: Map<K, u64>, s0: Map<K, u64>, s: Map<K, u64>, dropped: Seq<K>, now: u64)
    requires items_of(items, r),
        forall|i: int| 0 <= i < items.len() ==> held(r, s, *(#[trigger] items[i]).0) == marked(held(r, s0, *items[i].0), now),
        forall|i: int| 0 <= i < items.len() ==> pruned(held(r, s0, *(#[trigger] items[i]).0), now) is None ==> dropped.contains(*items[i].0),
        forall|j: int| 0 <= j < dropped.len() ==> r.contains_key(#[trigger] dropped[j]) && pruned(held(r, s0, dropped[j]), now) is None,
    ensures all_marked(r, s0, s, dropped, now)
{
    assert forall|k: K| #[trigger] held(r, s, k) == marked(held(r, s0, k), now) && (dropped.contains(k) <==> held(r, s0, k) is Some && pruned(held(r, s0, k), now) is None) by {
        if r.contains_key(k) { let i = choose|i: int| 0 <= i < items.len() && items[i] == (&k, &r[k]); assert(*items[i].0 == k); }
        if dropped.contains(k) { let j = choose|j: int| 0 <= j < dropped.len() && dropped[j] == k; }
    }
}
/// What the next step of the first loop has to do.
pub(crate) proof fn mark_next<K>(items: Seq<(&K, &u64)>, n: int, r: Map<K, u64>, s0: Map<K, u64>, s: Map<K, u64>, dropped: Seq<K>, now: u64)
    requires items_of(items, r), marked_so_far(items, n, r, s0, s, dropped, now), 0 <= n < items.len()
    ensures ({
        let k = *items[n].0;
        &&& held(r, s0, k) == held(r, s, k) && held(r, s, k) is Some && r[k] == *items[n].1
        &&& marked(held(r, s, k), now) == held(r, s, k) && pruned(held(r, s, k), now) is Some ==> marked_so_far(items, n + 1, r, s0, s, dropped, now)
        &&& marked(held(r, s, k), now) == held(r, s.insert(k, now), k) ==> marked_so_far(items, n + 1, r, s0, s.insert(k, now), dropped, now)
        &&& pruned(held(r, s, k), now) is None ==> marked_so_far(items, n + 1, r, s0, s, dropped.push(k), now)
    })
{
    let k = *items[n].0;
    assert forall|i: int| 0 <= i < items.len() && i != n implies *(#[trigger] items[i]).0 != k by { if *items[i].0 == k { assert(items[i] == items[n]); } }
    let more = dropped.push(k);
    assert forall|x: K| dropped.contains(x) implies more.contains(x) by { let j = choose|j: int| 0 <= j < dropped.len() && dropped[j] == x; assert(more[j] == x); }
    assert(more[dropped.len() as int] == k);
    if n + 1 == items.len() {
        if marked(held(r, s, k), now) == held(r, s, k) && pruned(held(r, s, k), now) is Some { all_are_marked(items, r, s0, s, dropped, now); }
        if marked(held(r, s, k), now) == held(r, s.insert(k, now), k) {
            assert forall|i: int| 0 <= i < items.len() implies held(r, s.insert(k, now), *(#[trigger] items[i]).0) == marked(held(r, s0, *items[i].0), now) by {}
            all_are_marked(items, r, s0, s.insert(k, now), dropped, now);
        }
        if pruned(held(r, s, k), now) is None { all_are_marked(items, r, s0, s, more, now); }
    }
}
/// The second loop has gone through `n` of `dropped`, from `r1` and `s1`.
pub(crate) open spec fn dropped_so_far<K>(n: int, r1: Map<K, u64>, s1: Map<K, u64>, r: Map<K, u64>, s: Map<K, u64>, dropped: Seq<K>) -> bool {
    forall|k: K| #[trigger] held(r, s, k) == if dropped.take(n).contains(k) { None } else { held(r1, s1, k) }
}
pub(crate) proof fn drop_next<K>(n: int, r1: Map<K, u64>, s1: Map<K, u64>, r: Map<K, u64>, s: Map<K, u64>, dropped: Seq<K>)
    requires dropped_so_far(n, r1, s1, r, s, dropped), 0 <= n < dropped.len()
    ensures dropped_so_far(n + 1, r1, s1, r.remove(dropped[n]), s.remove(dropped[n]), dropped)
{
    let (d, a, b) = (dropped[n], dropped.take(n), dropped.take(n + 1));
    assert forall|k: K| #[trigger] held(r.remove(d), s.remove(d), k) == if b.contains(k) { None } else { held(r1, s1, k) } by {
        assert(held(r, s, k) == if a.contains(k) { None } else { held(r1, s1, k) });
        if a.contains(k) { let j = choose|j: int| 0 <= j < n && a[j] == k; assert(b[j] == k); }
        if b.contains(k) { let j = choose|j: int| 0 <= j < n + 1 && b[j] == k; if j < n { assert(a[j] == k); } }
        assert(b[n] == d);
    }
}
pub(crate) proof fn all_pruned<K>(r1: Map<K, u64>, s0: Map<K, u64>, s1: Map<K, u64>, r: Map<K, u64>, s: Map<K, u64>, dropped: Seq<K>, now: u64)
    requires all_marked(r1, s0, s1, dropped, now), dropped_so_far(dropped.len() as int, r1, s1, r, s, dropped)
    ensures forall|k: K| #[trigger] held(r, s, k) == pruned(held(r1, s0, k), now)
{
    assert(dropped.take(dropped.len() as int) =~= dropped);
    assert forall|k: K| #[trigger] held(r, s, k) == pruned(held(r1, s0, k), now) by { assert(held(r1, s1, k) == marked(held(r1, s0, k), now)); }
}

/// The calls that change the denylist. A bundle is one `Merge` for each entry and then a `Prune`.
pub enum Call<K> { Merge { key: K, not_after: u64, now: u64 }, Prune { now: u64 } }
impl<K> Call<K> {
    pub(crate) open spec fn on(self, h: Option<Entry>, k: K) -> Option<Entry> {
        match self { Call::Merge { key, not_after, now } => if key == k { asserted(h, not_after, now) } else { h }, Call::Prune { now } => pruned(h, now) }
    }
}
/// The entry of `k` after `calls`, from an empty denylist.
pub(crate) open spec fn after<K>(calls: Seq<Call<K>>, k: K) -> Option<Entry> decreases calls.len() {
    if calls.len() == 0 { None } else { calls.last().on(after(calls.drop_last(), k), k) }
}

/// THEOREM. `merge_grant_entry` and `retire_expired_grants`, called in any sequence on empty maps,
/// leave for every key the entry that `after` says; a key is in the map of revoked grants exactly if
/// it has one.
pub(crate) fn denylist<K: Ord + Copy>(calls: &Vec<Call<K>>) -> (r: (BTreeMap<K, u64>, BTreeMap<K, u64>))
    requires key_is_ordered::<K>()
    ensures forall|k: K| #[trigger] held(r.0@, r.1@, k) == after(calls@, k), forall|k: K| #[trigger] r.0@.contains_key(k) <==> after(calls@, k) is Some
{
    let mut revoked: BTreeMap<K, u64> = BTreeMap::new();
    let mut seen: BTreeMap<K, u64> = BTreeMap::new();
    let mut i = 0;
    while i < calls.len()
        invariant i <= calls@.len(), key_is_ordered::<K>(), denylist_wf(&revoked, &seen), forall|k: K| #[trigger] held(revoked@, seen@, k) == after(calls@.take(i as int), k),
        decreases calls@.len() - i
    {
        let ghost (r0, s0) = (revoked@, seen@);
        match &calls[i] {
            Call::Merge { key, not_after, now } => { merge_grant_entry(&mut revoked, &mut seen, *key, *not_after, *now); }
            Call::Prune { now } => { retire_expired_grants(&mut revoked, &mut seen, *now); }
        }
        proof {
            assert(calls@.take(i + 1).drop_last() =~= calls@.take(i as int));
            assert forall|k: K| #[trigger] held(revoked@, seen@, k) == after(calls@.take(i + 1), k) by { assert(held(r0, s0, k) == after(calls@.take(i as int), k)); }
        }
        i += 1;
    }
    proof {
        assert(calls@.take(i as int) =~= calls@);
        assert forall|k: K| #[trigger] revoked@.contains_key(k) <==> after(calls@, k) is Some by { assert(held(revoked@, seen@, k) == after(calls@, k)); }
    }
    (revoked, seen)
}
/// The precondition of `denylist` can be met.
fn denylist_of_numbers(calls: &Vec<Call<u64>>) {
    proof { broadcast use vstd::laws_cmp::group_laws_cmp; }
    denylist(calls);
}

/// A mark is the clock of an earlier prune, at which the entry had expired.
proof fn marked_by_a_prune<K>(calls: Seq<Call<K>>, k: K)
    ensures after(calls, k) matches Some(e) ==> (e.seen matches Some(first) ==> expired(e.until, first)
        && exists|a: int| 0 <= a < calls.len() && #[trigger] calls[a] == (Call::<K>::Prune { now: first }))
    decreases calls.len()
{
    if calls.len() > 0 {
        let rest = calls.drop_last();
        marked_by_a_prune(rest, k);
        assert(forall|a: int| 0 <= a < rest.len() ==> rest[a] == calls[a]);
        assert(calls[calls.len() - 1] == calls.last());
        if let Some(e) = after(rest, k) { if let Some(first) = e.seen {
            let a = choose|a: int| 0 <= a < rest.len() && #[trigger] rest[a] == (Call::<K>::Prune { now: first });
            assert(calls[a] == (Call::<K>::Prune { now: first }));
        } }
    }
}

/// THEOREM. Let call `i` assert a grant revoked, `not_after` of which has not expired by the clock that
/// call read. The grant stays revoked through any further calls, whatever clocks they read, unless one
/// prune saw it expired and a later one read a clock more than `GRACE_SECS` past that. Expired means
/// more than `SKEW_SECS` past what the merge kept: `not_after`, or the longest a grant can still be
/// valid by its clock if that is earlier.
pub(crate) proof fn revoked_stays_revoked<K>(calls: Seq<Call<K>>, i: int, k: K, not_after: u64, now: u64)
    requires
        0 <= i < calls.len(), calls[i] == (Call::Merge { key: k, not_after, now }), !expired(not_after, now),
        forall|a: int, b: int| 0 <= a < b < calls.len() && i < b ==> ((#[trigger] calls[a], #[trigger] calls[b]) matches (Call::Prune { now: x }, Call::Prune { now: y })
            ==> expired(kept(not_after, now), x) ==> y <= sat(x + GRACE_SECS)),
    ensures after(calls, k) matches Some(e) && e.until >= kept(not_after, now)
    decreases calls.len()
{
    let last = calls.len() - 1;
    let rest = calls.drop_last();
    assert(forall|a: int| 0 <= a < rest.len() ==> rest[a] == calls[a]);
    assert(calls[last] == calls.last());
    if i < last {
        revoked_stays_revoked(rest, i, k, not_after, now);
        marked_by_a_prune(rest, k);
        let e = after(rest, k)->0;
        if let Call::Prune { now: y } = calls.last() { if let Some(first) = e.seen {
            let a = choose|a: int| 0 <= a < rest.len() && #[trigger] rest[a] == (Call::<K>::Prune { now: first });
            assert(calls[a] == (Call::<K>::Prune { now: first })); assert(calls[last] == (Call::<K>::Prune { now: y }));
        } }
    }
}

/// THEOREM. A revoked grant is refused whenever it could verify: at clock reading `t` within its
/// window, for any tolerance up to `SKEW_SECS`, it is still in the denylist, provided that the merge
/// did not find it expired or longer valid than a grant can be, and that no prune so far read a clock
/// more than `GRACE_SECS` ahead of `t`. Clocks may go back.
pub(crate) proof fn refused_while_it_could_verify<K>(calls: Seq<Call<K>>, i: int, k: K, not_after: u64, now: u64, t: u64, skew: u64)
    requires
        0 <= i < calls.len(), calls[i] == (Call::Merge { key: k, not_after, now }), !expired(not_after, now), not_after <= now + GRANT_TTL_SECS + SKEW_SECS,
        within_window(not_after, t, skew), skew <= SKEW_SECS,
        forall|b: int| 0 <= b < calls.len() ==> (#[trigger] calls[b] matches Call::Prune { now: y } ==> y <= t + GRACE_SECS),
    ensures after(calls, k) is Some
{ revoked_stays_revoked(calls, i, k, not_after, now); }

/// THEOREM. Merging never takes a revocation away: whatever a bundle asserts and whatever its clock,
/// an entry stays, with a `not_after` that is not earlier, and is marked expired only if it was.
pub(crate) proof fn a_merge_removes_nothing<K>(calls: Seq<Call<K>>, more: Seq<Call<K>>, k: K)
    requires after(calls, k) is Some, forall|i: int| 0 <= i < more.len() ==> (#[trigger] more[i]) is Merge
    ensures after(calls + more, k) matches Some(e) && e.until >= after(calls, k)->0.until && (e.seen is Some ==> e == after(calls, k)->0)
    decreases more.len()
{
    if more.len() == 0 { assert(calls + more =~= calls); } else {
        assert((calls + more).drop_last() =~= calls + more.drop_last());
        assert((calls + more).last() == more.last());
        assert(forall|i: int| 0 <= i < more.len() - 1 ==> more.drop_last()[i] == #[trigger] more[i]);
        assert(more[more.len() - 1] is Merge);
        a_merge_removes_nothing(calls, more.drop_last(), k);
    }
}

proof fn kept_no_longer<K>(calls: Seq<Call<K>>, k: K, m: u64)
    requires forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i] matches Call::Merge { key, now, .. } ==> key == k ==> now <= m)
    ensures after(calls, k) matches Some(e) ==> e.until <= sat(m + GRANT_TTL_SECS + SKEW_SECS)
    decreases calls.len()
{
    if calls.len() > 0 {
        assert(forall|i: int| 0 <= i < calls.len() - 1 ==> calls.drop_last()[i] == #[trigger] calls[i]);
        kept_no_longer(calls.drop_last(), k, m);
        if let Call::Merge { key, not_after, now } = calls.last() { if key == k { assert(calls[calls.len() - 1] == (Call::Merge { key: k, not_after, now })); } }
    }
}
/// THEOREM. An entry is not kept for ever. Say no merge of `k` read a clock past `m`, none follows call
/// `a`, call `a` is a prune that read a clock past the longest any of them kept `k` for, and no prune
/// before it had read a later one. A prune that then reads a clock more than `GRACE_SECS` past that of `a` leaves
/// no entry of `k`, whatever `not_after` was claimed.
pub(crate) proof fn forgotten_in_the_end<K>(calls: Seq<Call<K>>, k: K, m: u64, a: int, x: u64)
    requires
        forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i] matches Call::Merge { key, now, .. } ==> key == k ==> now <= m && i < a),
        0 <= a < calls.len() - 1, calls[a] == (Call::<K>::Prune { now: x }), x > m + GRANT_TTL_SECS + 2 * SKEW_SECS,
        forall|i: int| 0 <= i < a ==> (#[trigger] calls[i] matches Call::Prune { now: y } ==> y <= x),
        calls.last() matches Call::Prune { now } && now > x + GRACE_SECS,
    ensures after(calls, k) is None
{
    marked_from(calls.drop_last(), k, m, a, x);
}
proof fn marked_from<K>(calls: Seq<Call<K>>, k: K, m: u64, a: int, x: u64)
    requires
        forall|i: int| 0 <= i < calls.len() ==> (#[trigger] calls[i] matches Call::Merge { key, now, .. } ==> key == k ==> now <= m && i < a),
        0 <= a < calls.len(), calls[a] == (Call::<K>::Prune { now: x }), x > m + GRANT_TTL_SECS + 2 * SKEW_SECS,
        forall|i: int| 0 <= i < a ==> (#[trigger] calls[i] matches Call::Prune { now: y } ==> y <= x),
    ensures after(calls, k) matches Some(e) ==> e.until <= m + GRANT_TTL_SECS + SKEW_SECS && (e.seen matches Some(first) && first <= x)
    decreases calls.len()
{
    let rest = calls.drop_last();
    assert(forall|i: int| 0 <= i < rest.len() ==> rest[i] == calls[i]);
    kept_no_longer(rest, k, m);
    assert(calls[calls.len() - 1] == calls.last());
    if a == calls.len() - 1 {
        marked_by_a_prune(rest, k);
        if let Some(e) = after(rest, k) { if let Some(first) = e.seen {
            let i = choose|i: int| 0 <= i < rest.len() && #[trigger] rest[i] == (Call::<K>::Prune { now: first });
            assert(calls[i] == (Call::<K>::Prune { now: first }));
        } }
    } else {
        marked_from(rest, k, m, a, x);
        if let Call::Merge { key, not_after, now } = calls.last() { if key == k { assert(calls[calls.len() - 1] == (Call::Merge { key: k, not_after, now })); } }
    }
}

// Must FAIL to verify: if it passes, the assumptions contradict each other. `cargo nocap check`
// runs it by itself.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use btree_facts;
    reveal(vstd::laws_eq::obeys_eq_spec_properties); reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord); reveal(vstd::laws_cmp::obeys_cmp_ord);
    assert(key_is_ordered::<u64>());
}
}
