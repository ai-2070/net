# Proofs about `cap_part`

[Verus](https://github.com/verus-lang/verus) proves four statements about the capability-part
receiver and decoder in [`../src/cap_part`](../src/cap_part), for every input and not only for
those a test tries. `cargo nocap check` runs it and lists what the proofs take for granted.

## What is proved

- **Any sequence of calls** (`any_calls` in [`src/fencing.rs`](src/fencing.rs)). Take parts, ticks
  and forgets in any order, with any losses and repeats. As long as a stream stays held, and no
  part of an older era arrives after everything held of the stream has expired, its era does not
  go back, and it holds no entry of an older era that it did not hold at the start.
- **One part** (`CapPartReceiver::receive`). While anything held of a stream has not expired, a
  part of an older era changes nothing known of it. Otherwise no entry goes back to a version
  older than one held, removed or refused. It does not panic.
- **The invariant** (`from_new`). For a new receiver and after any calls: the byte count is right,
  bytes, entries and what is remembered of others are within their budgets, bitmaps count right,
  and every unfinished entry belongs to a tracked revision of the standing era.
- **`Part::decode`** accepts only parts whose part number and slice index are in range, which
  `receive` relies on. It does not panic.

## What is not

- That a removed entry stays removed. The tests cover it.
- Anything about a stream after it was evicted, forgotten, or idle until it lapsed.
- That a part is what its origin signed: the caller checks signatures.
- That the loops in `receive_inner` and `apply_slice` end.
- Completeness, the `Want`s, the limits per peer, and the emitter.

## What it takes for granted

`cargo nocap check` prints the list, with file and line. It has:

- Verus, its solver, and contracts for library types: Verus's own and those in
  [`src/models.rs`](src/models.rs).
- Ten functions whose bodies are not checked, only their contracts used. Four do something the
  proofs rest on: `extend`, which a refresh runs; `bump`, which counts and is taken not to
  overflow a `u64`; and `sort_keys` and `sort_by_key`, which are taken to keep the elements and
  not to panic. For the others only that they do not panic. The unit tests cover `extend`.
- That the profile leaves room in a `usize`, which `NATIVE`, `BROWSER` and `EMBEDDED` do.

## Run it

Unpack the Verus release that [`proofs.yml`](../../../../../.github/workflows/proofs.yml) names,
install the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    cargo nocap check --locked     # the proofs, about 20 s once Verus's library is built
    ./mutants.sh                   # 22 broken versions, each of which has to be refused

## When you change `cap_part`

The contracts are `#[cfg_attr(verus_only, ..)]` in the source. No other build sees them, and
`net-mesh-wire` does not depend on Verus. This directory is a package of its own that compiles the
same files.

- A change the proof can follow needs nothing.
- If the check fails, read the error it prints: it names the contract and the function. Either
  the code no longer does what is stated, or the proof needs a hint, or a contract has to change.
- If Verus cannot read a construct, the error says so. `.map(|x| *x)` instead of `.copied()`, named
  closure arguments instead of patterns, and no `entry().or_insert_with()` cover most cases. A
  small function with `verifier::external_body` and an exact contract covers the rest: it then
  shows up in the list of what is taken for granted, and needs a test.
- A new method that changes the receiver belongs in `Call` in `src/fencing.rs`. Nothing checks
  that it is there.

`src/invariant.rs` has the invariant and the lemmas; it is included into `receiver.rs`, because it
is about private fields.
