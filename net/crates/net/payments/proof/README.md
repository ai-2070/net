# Proofs about `net-payments`

[Verus](https://github.com/verus-lang/verus) proves the statements below about the spend policy's
arithmetic, [`../src/policy/ledger.rs`](../src/policy/ledger.rs), and about amounts,
[`../src/core/units.rs`](../src/core/units.rs), for every input and not only for those a test tries.
`cargo nocap check` runs it and lists what the proofs take for granted.

`SpendPolicyEngine` calls `ledger::reserve` and `ledger::release` while it holds the lock on the
policy file. So all attempts and releases, by any number of tasks and processes, happen in some
order, and the theorems are about every order.

## What is proved

The comment that starts with `THEOREM` on each function says exactly what. In short:

- **The daily limit** (`daily_limit` in [`src/limits.rs`](src/limits.rs)). A counter is a day, a
  network and an asset. If every attempt on it without an approval was made under a `max_per_day` of
  at most `m`, what was reserved on it without an approval and not given back is never more than `m`.
  Attempts may come from capabilities with different limits, and limits may change between them. What
  was reserved on an approval comes on top, but is not ignored: every attempt without an approval is
  held to its own `max_per_day` against the whole counter (`reserve`).
- **The books balance** (`books_balance`). A counter that starts at zero is the sum of the
  reservations on file for it, until its day is more than two days past.
- **A release is about its own quote** (`a_release_is_its_own`). It gives back exactly what was
  reserved, once, and touches no other quote's reservation or counter.
- **A retry is free** (`who_holds`). The holders of a reservation are the allowed attempts that have
  not let go. It stays until the last one does.
- **Real networks** (`only_listed`). A reservation on a network that does not start with `mock:` was
  taken under limits that list the network, whatever the profile, flags and approvals.
- **One call** (`reserve`, `release`). What each does to the file, exactly. If they say that nothing
  changed, so that the file is not written, nothing did.
- **Counter keys** (`keys_do_not_collide` in [`src/book.rs`](src/book.rs)). Two different days, networks
  or assets never share a counter, if a network has no `|`. CAIP-2 rules that out.
- **Amounts** (`parse`, `decimal_reads`, `one_text`). `AtomicAmount::parse` accepts exactly the
  documented grammar and gives the value that the digits say, and an amount has one text. Sums and
  differences are exact or an error.
- **The theorems are about the code** (`any_calls`), and their conditions can be met (`one_day`).

## What is not

- That an approval is one: `approved` comes from `spend.rs`, as do the limits, the profile and the
  asset's CAIP-19 id. So do the wording of a decision, and the pending record.
- The lock, the JSON and the disk. A file that something else wrote may have a counter below its
  reservations: then `reserve` and `release` still do what they say, and `books_balance` says nothing.
- Anything where the conditions of a theorem do not hold. `daily_limit`, `books_balance` and
  `who_holds` each have one on the days at which the calls are made.
- That a caller releases only what it holds, and only when no value moved. `who_holds` counts the
  releases; it does not know whose they are.
- Holders past `u32::MAX`, where the count stops.
- Anything about the engine, the flows, or the claim on an approval.
- That one quote is one payment. The books count a quote once. `CallerPaymentFlow::author` makes that
  right by signing at most one transfer for it, which `tests/repeated_quote.rs` covers. The signed payload
  is put into the reservation by `spend.rs`, which changes nothing else of it.

## What it takes for granted

`cargo nocap check` prints the list, with file and line. It has:

- Verus, its solver, and its contracts for library types.
- That `String` is ordered as `Ord` asks, and what `BTreeMap::retain` does, in
  [`src/models.rs`](src/models.rs).
- Five functions whose bodies are not checked, only their contracts used: `counter_key` and
  `counter_day`, which format a key and parse its day; `is_mock_network`, a `starts_with`;
  `to_canonical_string`, which is taken to print a `u128` in decimal without leading zeros; and
  `parse_digits`, which is taken to give the value of a string of ASCII digits, or none if it is above
  `u128::MAX`. Unit tests cover them.
- That the derived code of three types (`Serialize`, `Error` and so on) does nothing the proofs would
  have to know: the types are read as they are, their `derive`s are not.

## Run it

Unpack the Verus release that [`proofs-payments.yml`](../../../../../.github/workflows/proofs-payments.yml) names,
install the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    cargo nocap check --locked     # the proofs, a few seconds once Verus's library is built
    ./mutants.sh                   # broken versions, each of which has to be refused

## When you change the code

The contracts are `#[cfg_attr(verus_only, ..)]` in the source. No other build sees them, and
`net-payments` does not depend on Verus. This directory is a package of its own that compiles the same
two files; there are no copies.

- If the check fails, read the error it prints: it names the contract and the function. Either the code
  no longer does what is stated, or the proof needs a hint, or a contract has to change.
- What a call has to do is `Book::reserved` and `Book::released` in `src/book.rs`. Change them with the
  code, and see whether the theorems in `src/limits.rs` still hold.
- A new function that changes the two maps belongs in `Call` in `src/limits.rs`. Nothing checks that it
  is there.

Before you add an assumption, try to prove `false` from it, with every opaque definition behind it
revealed, and name it in the canary in `src/models.rs`.
