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
    /// `u64::MAX - 1` was admitted. The window admits nothing after that.
    spec fn is_spent(self) -> bool { self.rx_counter == u64::MAX }
    /// `commit` admits `n`.
    spec fn admits(self, n: u64) -> bool { n != u64::MAX && !self.is_spent() && !self.is_past(n) && !self.has(n) }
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

/// What a caller does with the window, in the order in which it is locked for it.
enum Step {
    /// `is_valid`, which may be asked before the packet is decrypted.
    Check(u64),
    /// `commit`, once the packet is decrypted.
    Commit(u64),
}
impl Step { spec fn counter(self) -> u64 { match self { Step::Check(n) => n, Step::Commit(n) => n } } }
/// One of the first `i` steps admitted `n`.
spec fn step_admitted(steps: Seq<Step>, said: Seq<bool>, i: int, n: u64) -> bool {
    exists|j: int| 0 <= j < i && said[j] && #[trigger] steps[j] == Step::Commit(n)
}
/// One of the first `i` steps admitted a counter 1024 or more above `n`.
spec fn step_overtaken(steps: Seq<Step>, said: Seq<bool>, i: int, n: u64) -> bool {
    exists|m: u64| m - n >= 1024 && #[trigger] step_admitted(steps, said, i, m)
}
/// `n` is more than 1024 above the counter that is next in order after the first `i` steps.
spec fn step_ahead(steps: Seq<Step>, said: Seq<bool>, i: int, n: u64) -> bool {
    n > 1024 && forall|m: u64| #[trigger] step_admitted(steps, said, i, m) ==> n - (m + 1) > 1024
}
/// What the window says to step `i`.
spec fn step_answer(steps: Seq<Step>, said: Seq<bool>, i: int) -> bool {
    match steps[i] {
        Step::Commit(n) => n != u64::MAX && !step_admitted(steps, said, i, n) && !step_overtaken(steps, said, i, n)
            && !step_admitted(steps, said, i, (u64::MAX - 1) as u64),
        Step::Check(n) => n != u64::MAX && !step_admitted(steps, said, i, n) && !step_overtaken(steps, said, i, n)
            && !step_ahead(steps, said, i, n),
    }
}
/// Later answers do not change what the first ones were.
proof fn step_prefix(steps: Seq<Step>, a: Seq<bool>, b: Seq<bool>, n: int)
    requires n <= a.len(), n <= b.len(), forall|j: int| 0 <= j < n ==> #[trigger] a[j] == b[j]
    ensures forall|i: int, m: u64| 0 <= i <= n ==> #[trigger] step_admitted(steps, a, i, m) == step_admitted(steps, b, i, m),
        forall|i: int| 0 <= i <= n ==> #[trigger] step_answer(steps, a, i) == step_answer(steps, b, i),
{
    assert forall|i: int, m: u64| 0 <= i <= n implies #[trigger] step_admitted(steps, a, i, m) == step_admitted(steps, b, i, m) by {
        if step_admitted(steps, a, i, m) { let j = choose|j: int| 0 <= j < i && a[j] && #[trigger] steps[j] == Step::Commit(m); assert(b[j]); }
        if step_admitted(steps, b, i, m) { let j = choose|j: int| 0 <= j < i && b[j] && #[trigger] steps[j] == Step::Commit(m); assert(a[j]); }
    }
    assert forall|i: int| 0 <= i <= n implies #[trigger] step_answer(steps, a, i) == step_answer(steps, b, i) by {
        assert forall|m: u64| #[trigger] step_overtaken(steps, a, i, m) == step_overtaken(steps, b, i, m) by {
            if step_overtaken(steps, a, i, m) { let k = choose|k: u64| k - m >= 1024 && #[trigger] step_admitted(steps, a, i, k); assert(step_admitted(steps, b, i, k)); }
            if step_overtaken(steps, b, i, m) { let k = choose|k: u64| k - m >= 1024 && #[trigger] step_admitted(steps, b, i, k); assert(step_admitted(steps, a, i, k)); }
        }
        let n = steps[i].counter();
        assert(step_overtaken(steps, a, i, n) == step_overtaken(steps, b, i, n));
        assert(step_ahead(steps, a, i, n) == step_ahead(steps, b, i, n)) by {
            if step_ahead(steps, a, i, n) { assert forall|k: u64| #[trigger] step_admitted(steps, b, i, k) implies n - (k + 1) > 1024 by { assert(step_admitted(steps, a, i, k)); } }
            if step_ahead(steps, b, i, n) { assert forall|k: u64| #[trigger] step_admitted(steps, a, i, k) implies n - (k + 1) > 1024 by { assert(step_admitted(steps, b, i, k)); } }
        }
    }
}

/// THEOREM. Check and commit any counters on a new `ReplayWindow`, in any order, with any gaps.
/// `commit` refuses a counter if and only if the same one was admitted before, or one 1024 or more
/// above it was, or the counter is `u64::MAX`, or `u64::MAX - 1` was admitted: after that it admits
/// nothing. `is_valid` changes nothing, and says no if and only if the counter was admitted before,
/// or one 1024 or more above it was, or it is `u64::MAX`, or it is more than 1024 above the next in
/// order. No counter makes either panic or overflow.
fn packet_window_is_exact(steps: &[Step]) -> (said: Vec<bool>)
    ensures said@.len() == steps@.len(),
        forall|i: int| 0 <= i < steps@.len() ==> #[trigger] said@[i] == step_answer(steps@, said@, i),
{
    let mut window = ReplayWindow::new();
    let mut said: Vec<bool> = Vec::new();
    let ghost mut admitted = Set::<u64>::empty();
    let mut at = 0;
    while at < steps.len()
        invariant at <= steps@.len(), said@.len() == at, window.records(admitted),
            forall|n: u64| #[trigger] admitted.contains(n) <==> step_admitted(steps@, said@, at as int, n),
            forall|i: int| 0 <= i < at ==> #[trigger] said@[i] == step_answer(steps@, said@, i),
        decreases steps@.len() - at
    {
        let ghost (before, had, earlier) = (window, admitted, said@);
        let yes = match &steps[at] {
            Step::Check(n) => window.is_valid(*n),
            Step::Commit(n) => window.commit(*n),
        };
        said.push(yes);
        proof {
            let now = said@;
            let n = steps@[at as int].counter();
            if yes && steps@[at as int] is Commit { admitted = admitted.insert(n); }
            step_prefix(steps@, now, earlier, at as int);
            assert forall|m: u64| #[trigger] admitted.contains(m) <==> step_admitted(steps@, now, at + 1, m) by {
                if step_admitted(steps@, now, at + 1, m) {
                    let j = choose|j: int| 0 <= j < at + 1 && now[j] && #[trigger] steps@[j] == Step::Commit(m);
                    if j < at { assert(step_admitted(steps@, now, at as int, m)); }
                }
                if had.contains(m) {
                    let j = choose|j: int| 0 <= j < at && earlier[j] && #[trigger] steps@[j] == Step::Commit(m);
                    assert(now[j] && steps@[j] == Step::Commit(m));
                }
                if admitted.contains(m) && !had.contains(m) { assert(now[at as int] && steps@[at as int] == Step::Commit(m)); }
            }
            // The highest admitted decides whether one is overtaken, too far ahead, or the last.
            if let Some(top) = before.top() { assert(had.contains(top)); assert(step_admitted(steps@, earlier, at as int, top)); }
            assert(before.is_past(n) <==> step_overtaken(steps@, earlier, at as int, n)) by {
                if step_overtaken(steps@, earlier, at as int, n) {
                    let m = choose|m: u64| m - n >= 1024 && #[trigger] step_admitted(steps@, earlier, at as int, m);
                    assert(had.contains(m));
                }
            }
            assert(before.is_spent() <==> had.contains((u64::MAX - 1) as u64));
            assert(n - before.rx_counter > 1024 <==> step_ahead(steps@, earlier, at as int, n)) by {
                if n - before.rx_counter > 1024 {
                    assert forall|m: u64| #[trigger] step_admitted(steps@, earlier, at as int, m) implies n - (m + 1) > 1024 by { assert(had.contains(m)); }
                }
            }
            assert(yes == step_answer(steps@, earlier, at as int));
            assert(window.records(admitted)) by {
                assert forall|m: u64| !window.is_past(m) implies (#[trigger] window.has(m) <==> admitted.contains(m)) by {
                    assert(before.has(m) <==> had.contains(m));
                }
            }
            assert forall|i: int| 0 <= i < at + 1 implies #[trigger] now[i] == step_answer(steps@, now, i) by {
                if i < at { assert(now[i] == earlier[i]); }
            }
        }
        at += 1;
    }
    said
}

/// THEOREM. Whatever is checked and committed on a new `ReplayWindow`, and in whatever order, no
/// counter is admitted twice.
fn packet_never_twice(steps: &[Step]) -> (said: Vec<bool>)
    ensures said@.len() == steps@.len(),
        forall|i: int, j: int| 0 <= i < j < steps@.len() && #[trigger] steps@[i] is Commit && #[trigger] steps@[j] is Commit
            && said@[i] && said@[j] ==> steps@[i].counter() != steps@[j].counter(),
{
    let said = packet_window_is_exact(steps);
    proof {
        assert forall|i: int, j: int| 0 <= i < j < steps@.len() && #[trigger] steps@[i] is Commit && #[trigger] steps@[j] is Commit
            && said@[i] && said@[j] implies steps@[i].counter() != steps@[j].counter() by {
            let n = steps@[j].counter();
            assert(step_answer(steps@, said@, j));
            if steps@[i].counter() == n { assert(steps@[i] == Step::Commit(n)); assert(step_admitted(steps@, said@, j, n)); }
        }
    }
    said
}

/// A step after `i` and before `j` admitted `n`, or a counter 1024 or more above it.
spec fn step_between(steps: Seq<Step>, said: Seq<bool>, i: int, j: int, n: u64) -> bool {
    exists|k: int| i < k < j && said[k] && #[trigger] steps[k] is Commit && (steps[k].counter() == n || steps[k].counter() - n >= 1024)
}

/// THEOREM. If `is_valid` said yes to a counter and `commit` refuses it at a later step, then a
/// step between the two admitted that counter or one 1024 or more above it, or `u64::MAX - 1` was
/// admitted before the `commit`.
fn packet_check_then_commit(steps: &[Step]) -> (said: Vec<bool>)
    ensures said@.len() == steps@.len(),
        forall|i: int, j: int| 0 <= i < j < steps@.len() && #[trigger] steps@[i] is Check && #[trigger] steps@[j] is Commit
            && steps@[i].counter() == steps@[j].counter() && said@[i] && !said@[j]
            ==> step_between(steps@, said@, i, j, steps@[j].counter()) || step_admitted(steps@, said@, j, (u64::MAX - 1) as u64),
{
    let said = packet_window_is_exact(steps);
    proof {
        assert forall|i: int, j: int| 0 <= i < j < steps@.len() && #[trigger] steps@[i] is Check && #[trigger] steps@[j] is Commit
            && steps@[i].counter() == steps@[j].counter() && said@[i] && !said@[j]
            implies step_between(steps@, said@, i, j, steps@[j].counter()) || step_admitted(steps@, said@, j, (u64::MAX - 1) as u64) by {
            let n = steps@[j].counter();
            assert(step_answer(steps@, said@, i) && !step_answer(steps@, said@, j));
            if !step_admitted(steps@, said@, j, (u64::MAX - 1) as u64) {
                let m = if step_admitted(steps@, said@, j, n) { n } else { choose|m: u64| m - n >= 1024 && #[trigger] step_admitted(steps@, said@, j, m) };
                let k = choose|k: int| 0 <= k < j && said@[k] && #[trigger] steps@[k] == Step::Commit(m);
                if k <= i { assert(step_admitted(steps@, said@, i, m)); }
                assert(steps@[k] is Commit);
            }
        }
    }
    said
}
}
