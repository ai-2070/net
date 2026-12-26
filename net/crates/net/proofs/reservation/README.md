# Proofs about the reservation fold and the task lease

[Verus](https://github.com/verus-lang/verus) proves the statements below about
[`reservation.rs`](../../src/adapter/net/behavior/fold/reservation.rs) and
[`lease.rs`](../../src/adapter/net/cortex/workflow/lease.rs), for every input and not only for those
a test tries. `cargo nocap check` runs it and lists what the proofs take for granted.

## What is proved

The comment that starts with `THEOREM` on each function says exactly what. In short:

- **Only what the docs allow** (`any_announcements` in [`src/node.rs`](src/node.rs)). Whatever
  announcements arrive, from whatever publishers, at whatever times, each does to an entry what the
  module docs say, if it is not late, and otherwise nothing. For a node's own announcements that is the
  table, and for a peer's `heard_verdict` in [`src/rules.rs`](src/rules.rs). The table is written down
  as `publisher_may` and `others_may` in [`src/rules.rs`](src/rules.rs). It also has what the docs do
  not list: for the holder, `Active` to `Activated` is allowed, and `Reserved` or `Active` to
  `Released` is not.
- **No takeover** (`no_takeover` in [`src/theorems.rs`](src/theorems.rs)). While a node holds a
  resource and does not release it, nobody else's announcement changes the entry, unless it is a
  reservation and its deadline has passed.
- **No tie-break** (`no_tie_break`, `the_fold_keeps_holders`, `both_believed`). Two nodes that hear two
  reservations in opposite order believe in different holders, and go on doing so while both holders
  renew in time. No other rule helps, whatever nodes remember: if a node that reserved a resource and
  was alone with it for some time keeps it, then two nodes that hear two claims that far apart, in
  opposite order, disagree. `Reserved` is therefore a hint, and what must not run twice needs the
  quorum of `gang/active.rs`, which is not proved here.
- **Order and repeats** (`last_word_wins`, `nodes_agree`, `never_twice`). If the last announcement of
  a holder arrives at a peer, it is the entry there in the end: in any order, with any repeats, and
  whatever was lost before it. Two nodes that it reached so agree, whatever else they heard. This asks
  that nobody else announces anything of the resource, or that the node holds it all the time.
- **A release that overtakes its claim** (`release_first`) is not lost, also if another node had the
  resource before.
- **The lease** (`one_owner`, `renewed`, `taken_over`, and `any_lease_calls` in
  [`src/lease.rs`](src/lease.rs)). A node that has heard of a lease lets no other have the task while
  the owner counts on it. A renewal is taken whatever the clock shows. Another's lease is taken if,
  and only if, the deadline has passed. `acquire` says `Acquired` if, and only if, the fold took the
  reservation.
- **Retention** (`kept_past_its_deadline` in `src/node.rs`). The retention that a reservation is signed with, or the fold's
  default, is longer than the time to its deadline, up to a day, which is the longest that a fold keeps an entry.
- **No panic** and no overflow in any of these, for any deadline and any clock. A `TaskLease` may make
  2^64 - 2 announcements.

## Whose clock

The deadline is a time by the wall clock of the node that announces it. Each node compares it with
its own wall clock when another's reservation arrives. So a node whose clock is ahead lets the
resource go early, by as much. A holder that wants to be sure has to stop that much before its
deadline: `one_owner` says so.

## What is not

- That at most one node in the mesh believes it holds a task. The lease is available, not consistent:
  - two nodes that have not heard of each other can both acquire it;
  - a node that has not heard of a renewal gives the task away at the older deadline;
  - a node that has dropped the entry gives it to whoever asks.
- That nodes agree on a resource that two nodes claim: they need not, see `no_tie_break`. Or that the
  order does not matter if the last announcement is about an earlier acquisition than one of the others.
- That a release is remembered for longer than the entry is its publisher's. An entry has one
  publisher: a claim that arrives after its release and after another node's word is taken.
- That an entry stays in the fold until its deadline: only that the retention `ttl_secs_at` gives is
  long enough for it. Retention runs on the clock of the node with the entry.
- `Fold::apply` and `Fold::apply_heard` themselves, with their locks, the sweep, `restore` and the
  queries.
- That an announcement comes from its publisher: `SignedAnnouncement::verify` checks that before.

## What it takes for granted

`cargo nocap check` prints the list, with file and line. It has:

- Verus, its solver, and its contracts for library types; and contracts for `u64::div_ceil`
  and `Duration::as_secs`, in [`src/models.rs`](src/models.rs).
- That `Node::apply` in `src/node.rs` does what `Fold::apply` and `Fold::apply_heard` do with one
  entry. The unit test `apply_does_what_merge_says` compares them with `merge` and `merge_heard` on
  random announcements.
- That `ReservationFold::merge` and `merge_heard` hand the system clock to `merge_at` and
  `merge_heard_at`: one line each. That `MAX_TTL` is the constant it is made of.
- That what `SignedAnnouncement::sign` signs is what it was given. Of `Fold::apply`, as `lease.rs`
  calls it, nothing but that it returned what it returned.

## Run it

Unpack the Verus release that [`proofs.yml`](../../../../../.github/workflows/proofs.yml) names,
install the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    cargo nocap check --locked     # the proofs
    ./mutants.sh                   # 48 broken versions, each of which has to be refused

## When you change the code

The contracts are `#[cfg_attr(verus_only, ..)]` in the source. No other build sees them, and
`net-mesh` does not depend on Verus. This directory is a package of its own that compiles the real
`reservation.rs`, `state.rs`, `wheel.rs`, `wire.rs`, `lease.rs` and `types.rs`. `src/lib.rs` and
`src/adapter` stand in for the modules around them. If a signature there changes, one of the two
builds fails: make the stand-in follow.

A new state, or a new way to change an entry, belongs in `src/rules.rs` and in `Call` in
`src/node.rs`. Nothing checks that the latter is there.

Before you add an assumption, try to prove `false` from it, with every opaque definition behind it
revealed, and name it in the canary in `src/node.rs`.
