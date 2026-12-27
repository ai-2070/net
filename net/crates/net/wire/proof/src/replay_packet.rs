// The replay window of a session's packets, and the theorems about it. `crypto.rs` includes this
// file, so that both are one module: `ReplayWindow` is private.
use crate::lemmas::*;

verus! {
impl ReplayWindow {
    /// The highest counter admitted.
    spec fn top(self) -> Option<u64> { if self.rx_counter > 0 { Some((self.rx_counter - 1) as u64) } else { None } }
    /// `n` is too far behind the highest admitted counter for the bitmap to have a bit for it.
    spec fn is_past(self, n: u64) -> bool { self.top() matches Some(top) && top - n >= 1024 }
    /// The window has `n` marked as admitted.
    spec fn has(self, n: u64) -> bool { self.top() matches Some(top) && 0 <= top - n < 1024 && bit(self.bitmap@, top - n) }
    /// `commit` admits `n`.
    spec fn admits(self, n: u64) -> bool { n < COUNTER_LIMIT && !self.is_past(n) && !self.has(n) }
    /// The window is what admitting exactly the counters in `admitted` leaves.
    spec fn records(self, admitted: Set<u64>) -> bool {
        &&& self.top() matches Some(top) ==> admitted.contains(top)
        &&& forall|n: u64| #[trigger] admitted.contains(n) ==> (self.top() matches Some(top) && n <= top)
        &&& forall|n: u64| !self.is_past(n) ==> (#[trigger] self.has(n) <==> admitted.contains(n))
    }
}

/// Word `i` of a bitmap moved up by `words` words and `bits` bits.
spec fn moved_word(old: Seq<u64>, words: int, bits: u32, i: int) -> u64 {
    if bits == 0 { if i >= words { old[i - words] } else { 0 } }
    else { (if i >= words { old[i - words] << bits } else { 0 }) | (if i > words { old[i - words - 1] >> ((64 - bits) as u32) } else { 0 }) }
}
proof fn moved_bit(a: u64, b: u64, s: u32, j: u64)
    requires 1 <= s < 64, j < 64
    ensures ((a << s) | (b >> ((64 - s) as u32))) & (1u64 << j) != 0
        <==> if j >= s { a & (1u64 << ((j - s) as u64)) != 0 } else { b & (1u64 << ((64 + j - s) as u64)) != 0 }
{
    let t = s as u64;
    assert(((a << s) | (b >> sub(64u32, s))) & (1u64 << j) != 0
        <==> if j >= t { a & (1u64 << sub(j, t)) != 0 } else { b & (1u64 << sub(add(64, j), t)) != 0 }) by (bit_vector)
        requires 1 <= s < 64, j < 64, t == s as u64;
}
/// Moving every word moves every bit.
proof fn moved_up(old: Seq<u64>, new: Seq<u64>, shift: int)
    requires old.len() == 16, new.len() == 16, 0 <= shift < 1024,
        forall|w: int| 0 <= w < 16 ==> #[trigger] new[w] == moved_word(old, shift / 64, (shift % 64) as u32, w),
    ensures forall|i: int| 0 <= i < 1024 ==> (#[trigger] bit(new, i) <==> i >= shift && bit(old, i - shift))
{
    let (words, bits) = (shift / 64, (shift % 64) as u32);
    assert forall|i: int| 0 <= i < 1024 implies (#[trigger] bit(new, i) <==> i >= shift && bit(old, i - shift)) by {
        let (w, j) = (i / 64, (i % 64) as u64);
        assert(new[w] == moved_word(old, words, bits, w));
        zero_bit(j);
        if bits == 0 {
            if i >= shift { assert((i - shift) / 64 == w - words && (i - shift) % 64 == i % 64); }
        } else {
            let a = if w >= words { old[w - words] } else { 0 };
            let b = if w > words { old[w - words - 1] } else { 0 };
            assert(0u64 << bits == 0) by (bit_vector);
            assert(0u64 >> sub(64u32, bits) == 0) by (bit_vector);
            moved_bit(a, b, bits, j);
            if j >= bits {
                zero_bit((j - bits) as u64);
                if i >= shift { assert((i - shift) / 64 == w - words && (i - shift) % 64 == j - bits); }
            } else {
                zero_bit((64 + j - bits) as u64);
                if i >= shift { assert((i - shift) / 64 == w - words - 1 && (i - shift) % 64 == 64 + j - bits); }
            }
        }
    }
}

/// One of the first `i` commits admitted `n`.
spec fn was_admitted(counters: Seq<u64>, said: Seq<bool>, i: int, n: u64) -> bool {
    exists|j: int| 0 <= j < i && said[j] && #[trigger] counters[j] == n
}
/// One of the first `i` commits admitted a counter 1024 or more above `n`.
spec fn was_overtaken(counters: Seq<u64>, said: Seq<bool>, i: int, n: u64) -> bool {
    exists|m: u64| m - n >= 1024 && #[trigger] was_admitted(counters, said, i, m)
}
/// What the window says to commit `i`.
spec fn commit_answer(counters: Seq<u64>, said: Seq<bool>, i: int) -> bool {
    &&& counters[i] < COUNTER_LIMIT
    &&& !was_admitted(counters, said, i, counters[i])
    &&& !was_overtaken(counters, said, i, counters[i])
}
/// Later answers do not change what the first ones were.
proof fn answers_stand(counters: Seq<u64>, a: Seq<bool>, b: Seq<bool>, n: int)
    requires n <= a.len(), n <= b.len(), forall|j: int| 0 <= j < n ==> #[trigger] a[j] == b[j]
    ensures forall|i: int, m: u64| 0 <= i <= n ==> #[trigger] was_admitted(counters, a, i, m) == was_admitted(counters, b, i, m),
        forall|i: int| 0 <= i <= n ==> #[trigger] commit_answer(counters, a, i) == commit_answer(counters, b, i),
{
    assert forall|i: int, m: u64| 0 <= i <= n implies #[trigger] was_admitted(counters, a, i, m) == was_admitted(counters, b, i, m) by {
        if was_admitted(counters, a, i, m) { let j = choose|j: int| 0 <= j < i && a[j] && #[trigger] counters[j] == m; assert(b[j]); }
        if was_admitted(counters, b, i, m) { let j = choose|j: int| 0 <= j < i && b[j] && #[trigger] counters[j] == m; assert(a[j]); }
    }
    assert forall|i: int| 0 <= i <= n implies #[trigger] commit_answer(counters, a, i) == commit_answer(counters, b, i) by {
        let m = counters[i];
        if was_overtaken(counters, a, i, m) { let k = choose|k: u64| k - m >= 1024 && #[trigger] was_admitted(counters, a, i, k); assert(was_admitted(counters, b, i, k)); }
        if was_overtaken(counters, b, i, m) { let k = choose|k: u64| k - m >= 1024 && #[trigger] was_admitted(counters, b, i, k); assert(was_admitted(counters, a, i, k)); }
    }
}

/// THEOREM. Commit any counters to a new `ReplayWindow`, in any order, with any gaps. It refuses one
/// if and only if the same one was admitted before, or one 1024 or more above it was, or it is
/// `COUNTER_LIMIT` or above. So admitting one makes it refuse only that one and those 1024 or more
/// below it, and how far a counter is ahead does not matter. None makes it panic or overflow.
fn packet_window_is_exact(counters: &[u64]) -> (said: Vec<bool>)
    ensures said@.len() == counters@.len(),
        forall|i: int| 0 <= i < counters@.len() ==> #[trigger] said@[i] == commit_answer(counters@, said@, i),
{
    let mut window = ReplayWindow::new();
    let mut said: Vec<bool> = Vec::new();
    let ghost mut admitted = Set::<u64>::empty();
    let mut at = 0;
    while at < counters.len()
        invariant at <= counters@.len(), said@.len() == at, window.records(admitted),
            forall|n: u64| #[trigger] admitted.contains(n) <==> was_admitted(counters@, said@, at as int, n),
            forall|i: int| 0 <= i < at ==> #[trigger] said@[i] == commit_answer(counters@, said@, i),
        decreases counters@.len() - at
    {
        let ghost (before, had, earlier) = (window, admitted, said@);
        let yes = window.commit(counters[at]);
        said.push(yes);
        proof {
            let now = said@;
            let n = counters@[at as int];
            if yes { admitted = admitted.insert(n); }
            answers_stand(counters@, now, earlier, at as int);
            assert forall|m: u64| #[trigger] admitted.contains(m) <==> was_admitted(counters@, now, at + 1, m) by {
                if was_admitted(counters@, now, at + 1, m) {
                    let j = choose|j: int| 0 <= j < at + 1 && now[j] && #[trigger] counters@[j] == m;
                    if j < at { assert(was_admitted(counters@, now, at as int, m)); }
                }
                if had.contains(m) {
                    let j = choose|j: int| 0 <= j < at && earlier[j] && #[trigger] counters@[j] == m;
                    assert(now[j] && counters@[j] == m);
                }
                if admitted.contains(m) && !had.contains(m) { assert(now[at as int] && counters@[at as int] == m); }
            }
            // The highest admitted decides whether one is overtaken.
            if let Some(top) = before.top() { assert(had.contains(top)); assert(was_admitted(counters@, earlier, at as int, top)); }
            assert(before.is_past(n) <==> was_overtaken(counters@, earlier, at as int, n)) by {
                if was_overtaken(counters@, earlier, at as int, n) {
                    let m = choose|m: u64| m - n >= 1024 && #[trigger] was_admitted(counters@, earlier, at as int, m);
                    assert(had.contains(m));
                }
            }
            assert(yes == commit_answer(counters@, earlier, at as int));
            assert(window.records(admitted)) by {
                assert forall|m: u64| !window.is_past(m) implies (#[trigger] window.has(m) <==> admitted.contains(m)) by {
                    assert(before.has(m) <==> had.contains(m));
                }
            }
            assert forall|i: int| 0 <= i < at + 1 implies #[trigger] now[i] == commit_answer(counters@, now, i) by {
                if i < at { assert(now[i] == earlier[i]); }
            }
        }
        at += 1;
    }
    said
}

/// THEOREM. Whatever is committed to a new `ReplayWindow`, and in whatever order, no counter is
/// admitted twice.
fn packet_never_twice(counters: &[u64]) -> (said: Vec<bool>)
    ensures said@.len() == counters@.len(),
        forall|i: int, j: int| 0 <= i < j < counters@.len() && #[trigger] said@[i] && #[trigger] said@[j] ==> counters@[i] != counters@[j],
{
    let said = packet_window_is_exact(counters);
    proof {
        assert forall|i: int, j: int| 0 <= i < j < counters@.len() && #[trigger] said@[i] && #[trigger] said@[j] implies counters@[i] != counters@[j] by {
            assert(commit_answer(counters@, said@, j));
            if counters@[i] == counters@[j] { assert(was_admitted(counters@, said@, j, counters@[j])); }
        }
    }
    said
}

/// THEOREM. What a sender gives is not refused. A counter below `COUNTER_LIMIT` that arrives for the
/// first time, and before any that is 1024 or more above it, is admitted, whatever was lost, repeated
/// or out of order until then.
fn packet_first_arrival_is_admitted(counters: &[u64]) -> (said: Vec<bool>)
    ensures said@.len() == counters@.len(),
        forall|i: int| 0 <= i < counters@.len() && #[trigger] counters@[i] < COUNTER_LIMIT
            && (forall|j: int| 0 <= j < i ==> #[trigger] counters@[j] != counters@[i] && counters@[j] - counters@[i] < 1024)
            ==> said@[i],
{
    let said = packet_window_is_exact(counters);
    proof {
        assert forall|i: int| 0 <= i < counters@.len() && #[trigger] counters@[i] < COUNTER_LIMIT
            && (forall|j: int| 0 <= j < i ==> #[trigger] counters@[j] != counters@[i] && counters@[j] - counters@[i] < 1024)
            implies said@[i] by { assert(said@[i] == commit_answer(counters@, said@, i)); }
    }
    said
}
}
