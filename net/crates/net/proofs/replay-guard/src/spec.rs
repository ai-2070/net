//! What a replay guard is for: one statement, which the leaf's guard and the core's both satisfy.
//! Nothing here is about code, and nothing is assumed.
use vstd::prelude::*;
verus! {
/// A caller and a call id.
pub type Key = ([u8; 32], u64);
/// What is recorded of an admitted call. `until` is a time, in the unit of the guard's clock.
pub ghost struct Rec { pub digest: [u8; 32], pub until: int, pub org: [u8; 32], pub external: bool }
/// What a guard has recorded, expired or not.
pub type Book = IMap<Key, Rec>;
pub ghost enum Call { Admit { key: Key, rec: Rec }, Sweep }
pub ghost enum Said { Admitted, Replay, Collision, Full }

/// The call `key` is recorded and its record has not expired.
pub open spec fn live(book: Book, key: Key, now: int) -> bool { book.contains_key(key) && book[key].until > now }

/// What one call at time `now` may do and say.
#[verifier::opaque]
pub open spec fn step(before: Book, after: Book, call: Call, now: int, said: Said) -> bool {
    // Records leave only when they have expired.
    &&& forall|k: Key| #[trigger] live(before, k, now) ==> after.contains_key(k) && after[k] == before[k]
    // The one record that can be new is that of the call that was admitted.
    &&& forall|k: Key| #[trigger] after.contains_key(k) ==> (before.contains_key(k) && after[k] == before[k])
        || (said is Admitted && call is Admit && k == call->key && after[k] == call->rec)
    &&& call matches Call::Admit { key, rec } ==> {
        &&& said is Admitted ==> !live(before, key, now) && after.contains_key(key) && after[key] == rec
        &&& said is Replay <==> live(before, key, now) && before[key].digest == rec.digest
        &&& said is Collision <==> live(before, key, now) && before[key].digest != rec.digest
    }
}

/// `books[i]` is what is recorded before call `i`, and `books[i + 1]` what is after it.
pub open spec fn history(books: Seq<Book>, calls: Seq<Call>, times: Seq<int>, says: Seq<Said>) -> bool {
    &&& books.len() == calls.len() + 1 && times.len() == calls.len() && says.len() == calls.len()
    &&& forall|i: int| 0 <= i < calls.len() ==> step(books[i], books[i + 1], #[trigger] calls[i], times[i], says[i])
}

/// Call `i` was admitted, and no call after it up to and including `j` was given a time at which its
/// record has expired. The times need not go up.
pub open spec fn unexpired(calls: Seq<Call>, times: Seq<int>, says: Seq<Said>, i: int, j: int) -> bool {
    &&& 0 <= i < j < calls.len() && calls[i] is Admit && says[i] is Admitted
    &&& forall|m: int| i < m <= j ==> #[trigger] times[m] < calls[i]->rec.until
}

pub proof fn still_recorded(books: Seq<Book>, calls: Seq<Call>, times: Seq<int>, says: Seq<Said>, i: int, j: int)
    requires history(books, calls, times, says), unexpired(calls, times, says, i, j)
    ensures live(books[j], calls[i]->key, times[j]), books[j][calls[i]->key] == calls[i]->rec
    decreases j - i
{
    reveal(step);
    let (key, rec) = (calls[i]->key, calls[i]->rec);
    assert(times[j] < rec.until);
    if j == i + 1 { assert(step(books[i], books[i + 1], calls[i], times[i], says[i])); }
    else {
        still_recorded(books, calls, times, says, i, j - 1);
        assert(step(books[j - 1], books[j], calls[j - 1], times[j - 1], says[j - 1]));
        assert(live(books[j - 1], key, times[j - 1]));
    }
}

/// THEOREM. Take any calls to a guard whose every call does what `step` says, at any times. Once a call
/// is admitted, the same caller and call id is not admitted again before some call was given a time at
/// which the record has expired. With the same binding digest it is called a replay, and with another
/// a collision.
pub proof fn at_most_once(books: Seq<Book>, calls: Seq<Call>, times: Seq<int>, says: Seq<Said>, i: int, j: int)
    requires history(books, calls, times, says), unexpired(calls, times, says, i, j),
        calls[j] is Admit, calls[j]->key == calls[i]->key,
    ensures says[j] == (if calls[j]->rec.digest == calls[i]->rec.digest { Said::Replay } else { Said::Collision })
{
    reveal(step);
    still_recorded(books, calls, times, says, i, j);
    assert(step(books[j], books[j + 1], calls[j], times[j], says[j]));
}
}
