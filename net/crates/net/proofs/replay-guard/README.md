# Proofs about the organization call replay guards

A valid call proof can be captured and sent again until it expires. Each provider therefore ends its
admission with a guard that remembers what it admitted: the leaf's
[`leaf/src/org/replay.rs`](../../leaf/src/org/replay.rs) and the core's
[`org_admission_replay.rs`](../../src/adapter/net/behavior/org_admission_replay.rs), which the leaf's was
ported from. [Verus](https://github.com/verus-lang/verus) proves the statements below about both, for every
input and not only for those a test tries. `cargo nocap check` runs it and lists what the proofs take for
granted.

## What is proved

The comment that starts with `THEOREM` on each function says exactly what. In short:

### Both guards

One specification, `step` in [`src/spec.rs`](src/spec.rs), says what a call may do and answer, and both
guards satisfy it.

- **At most once** (`any_calls` in [`src/calls.rs`](src/calls.rs), from `at_most_once`). Take any calls in any
  order and at any times, also at times that go back. Once a call is admitted, the same caller and call id is
  not admitted again before some call was given a time at or past the expiry of its record. Until then it is a
  replay if the binding digest is the same, and a collision if not.
- **The invariant.** After any calls the counters are right: the total, the count of each org, and that of
  external callers. A counter never goes below zero or over its type, and no function that is proved panics.
- **The reserve** (`reserve_holds`). A call is refused because the guard is full only if as many records as
  are reserved were charged to the org that was the provider's own when they were made. Others cannot use the
  reserve up.
- **The failure limiter** (`any_tries`, from [`src/limiter.rs`](src/limiter.rs)). Of the attempts of any one
  peer that it lets through, no more fail than the burst, plus the rate for every second between the earliest
  and the latest time given. This holds as long as the peer is not dropped, and it is not dropped while no
  more peers fail than the limiter may track. It never tracks more than that. When it has to drop one, it
  drops one that was seen no later than any other.

### The leaf's guard

- **As its caller uses it** (`any_arrivals` in [`src/arrivals.rs`](src/arrivals.rs)). With the expiry check
  and the retention of [`window.rs`](../../leaf/src/org/window.rs), and one clock whose times do not go back,
  a proof that was used is not admitted again while any allowed skew still accepts it. That is until its
  expiry plus the skew, at most 300 s. `remembered_while_acceptable` in [`src/window.rs`](src/window.rs) says
  what two clocks have to satisfy for this.
- **The ceilings** (`ceilings`). All callers, external callers, one caller, and one external org never hold more
  than the configuration says.
- **Refusals** (`no_room`). A call is refused for want of room only if a ceiling that applies to it is full of
  records that have not expired.

### The core's guard

- **The ceilings** (`ceilings` in [`src/core_calls.rs`](src/core_calls.rs)). All callers, and all external
  callers, never hold more than the configuration says.
- **Refusals and shares** (`no_room`). A call is refused for want of room only if nothing that is held has
  expired, and a ceiling that applies to it is full. The share of a caller or of an org refuses only when the
  guard is as full as `fair_share_from_percent` says. After an admission neither is over its share, unless the
  guard was not that full, or more than 256 windows had closed whose records were still there.

## What is not

- Anything about a record once the guard was given a time at or past its expiry, and anything about clocks.
- How long the core's caller keeps a proof: `ClockSample` and the expiry check of the core are not included.
  What is proved starts from the `expires_at` and the `now` that the guard is given.
- That one external org holds no more than its ceiling if records are counted that it was charged as the
  provider's own org for. Only what it was charged as an external one for is bounded.
- That there is room for external callers.
- What a limiter guarantees for a peer that was dropped: it starts again with a full burst.
- What is around the state: the leaf's `RefCell`, the core's mutex, and the metrics. `AdmissionReplayGuard::admit`
  in both borrows or locks, makes one call to the `ReplayState::admit` that is proved, and counts the denial.
- What the core remembers of a call after `HELD_FOR`, 30 s. The `ReplayState` that is proved is given an
  `expires_at` no later than that, so what is proved about a call ends there. `Spent`, beside it, refuses the call for
  the minutes for which its proof may still be good. `forgetting_the_details_changes_no_answer` in the core's
  tests compares the two together with a guard that keeps everything.
- `validate`, which refuses some configurations. No theorem about the guards needs it.
- That a proof is what its caller signed, and that the call id is part of what is signed.
- How long an admission takes.

## What it takes for granted

`cargo nocap check` prints the list, with file and line. It has:

- Verus, its solver, and its contracts for library types, and those in [`src/models.rs`](src/models.rs) and
  [`src/models_core.rs`](src/models_core.rs): three methods of `HashMap`, `u64::div_ceil`, `BinaryHeap`, and
  the `==` of `Instant`.
- That the derived `==`, `clone` and `Hash` of `EntityId` and `OrgId` go by their bytes. The package compiles
  the real files of these types, but does not check their code.
- That the top of the core's heap is an earliest record, which follows from how `Reverse` and tuples compare,
  and that a heap has no more elements than a `usize` counts.
- Two small functions of the core whose bodies are not checked, only their contracts used: `is_over` and
  `whole_secs_since`. Verus knows no arithmetic of `Instant`s.

## How it is put together

[`src/guard.rs`](src/guard.rs) is about what the two guards share, and is included into both modules, with
[`src/leaf.rs`](src/leaf.rs) into the one and [`src/core.rs`](src/core.rs) into the other, because they are about
private fields. The two guards differ in the type of a time and in how expired records leave: the leaf sweeps
its map when a ceiling is reached, and the core takes the earliest from a heap at every call.
[`src/sums.rs`](src/sums.rs) counts records. The proofs assume nothing outside the two `models` files.

## Run it

Unpack the Verus release that [`proofs.yml`](../../../../../.github/workflows/proofs.yml) names,
install the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    cargo nocap check --locked     # the proofs
    ./mutants.sh                   # 44 broken versions, each of which has to be refused

## When you change the code

The contracts are `#[cfg_attr(verus_only, ..)]` in the source. No other build sees them, and neither
`net-mesh` nor `net-mesh-leaf` depends on Verus. This directory is a package of its own that compiles the
same files.

- A change the proof can follow needs nothing. If the check fails, read the error it prints: it names the
  contract and the function.
- Verus does not read closures that change what they capture, so an expired record is collected in one
  pass and dropped in the next.
- Before you add an assumption, try to prove `false` from it, with every opaque definition behind it
  revealed, and name it in the canary of `src/leaf.rs` or `src/core.rs`.
