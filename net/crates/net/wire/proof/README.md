# Proofs about `net-mesh-wire`

[Verus](https://github.com/verus-lang/verus) proves the statements below about the
capability parts in [`../src/cap_part`](../src/cap_part) and about the two replay windows, for
every input and not only for those a test tries. `cargo nocap check` runs it and lists what the proofs take for granted.

## What is proved

The comment that starts with `THEOREM` on each function says exactly what. In short:

### The receiver

- **Any sequence of calls** (`any_calls` in [`src/fencing.rs`](src/fencing.rs)). Take parts, ticks
  and forgets in any order, with any losses and repeats. As long as a stream stays held, and no
  part of an older era arrives after everything held of the stream has expired, its era does not
  go back, and it holds no entry of an older era that it did not hold at the start.
- **One part** (`CapPartReceiver::receive`). While anything held of a stream has not expired, a
  part of an older era changes nothing known of it. Otherwise no entry goes back to a version
  older than one held, removed or refused. It does not panic.
- **A removed entry stays removed** (`stays_removed` in [`src/removal.rs`](src/removal.rs)). After a
  receiver took in a removal, and whatever arrives then, the stream does not hold that entry at that
  version or an older one, if it is complete or does not say that it had to forget something. This
  holds while the stream stands and what it knows of the entry has not expired.
- **The invariant** (`from_new`). For a new receiver and after any calls: the byte count is right,
  bytes, entries and what is remembered of others are within their budgets, bitmaps count right,
  and every unfinished entry belongs to a tracked revision of the standing era.
- **Repair** (`missing`, `wants`, `revision_wants`). A receiver asks for exactly the parts it does not
  hold of the revisions it tracks, and for the first 64 of each it does not track yet. No part is
  asked for twice, and every `Want` is within its bounds.

### The emitter

- **Any sequence of calls** (`any_requests` in [`src/emit.rs`](src/emit.rs)). Whatever is announced and
  whatever the clock does below 2^63, the era and revision do not go back, one version stands for one
  set of entries, and no two parts handed out for one place differ in more than hop count, expiry and
  signature.
- **One peer** (`any_visits`). A peer that is given what `catch_up` returns for its last mark has every
  part of the era held then, but for expiries.
- **One call** (`sync`, `renew_held`, `catch_up`, `lookup`). A revision's records turn the old set of
  entries into the new one; held parts are renewed to the latest refresh; a `Want` is answered with
  the parts it asks for and no others.

### The codecs

- **Any bytes** can be given to `Part::decode`, `decode_records`, `EntryRecord::decode_prefix`,
  `RepairMessage::decode` and `route_hop::parse_prefix`: they do not panic, do not read out of
  bounds, and accept exactly the bytes that have the documented layout.
- **Round trips.** Headers, slice framings, records, whole parts and repair messages decode to what
  was encoded.
- **`pack_records`** lays records out in at most 65,535 parts, as documented.

### The replay windows

- **Never twice.** Whatever numbers arrive in whatever order, `HopReplayWindow` and the packet
  `ReplayWindow` admit none a second time.
- **Exact.** The hop window refuses a number only if it was admitted before or one more than 128
  above it was. The packet window refuses one only if it was admitted before, one 1024 or more above
  it was, it is `u64::MAX`, or `u64::MAX - 1` was admitted.
- **`route_hop::open`** succeeds only if the tag it computes equals the one in the packet.

## What is not

- That a removed entry stays removed once the record that replaced the removal has expired. If
  revision 2 brings the entry back with a shorter expiry than the removal in revision 1 had, a late
  revision 0 is taken in after that, and the stream says that it is complete.
- That a removal which itself arrives in slices is remembered.
- Anything about a stream after it was evicted, forgotten, or idle until it lapsed.
- That a part is what its origin signed: the caller checks signatures.
- That the loop in `receive_inner` that evicts streams ends.
- Completeness, and the limits per peer.
- That a peer hears of every extension: a refresh that a revision replaced before `catch_up` ran for the
  peer is not given to it.
- That a tag or a signature is hard to forge, that comparing it takes constant time, and anything
  about `SharedHopReplayWindow`, which uses atomics.
- That a jump forward of the packet window is bounded: `is_valid` bounds it, `commit` does not.

## What it takes for granted

`cargo nocap check` prints the list, with file and line. It has:

- Verus, its solver, and contracts for library types: Verus's own and those in
  [`src/models.rs`](src/models.rs).
- A few functions whose bodies are not checked, only their contracts used: `extend`, which a refresh
  runs and the unit tests cover; `bump`, which counts and is taken not to overflow a `u64`;
  `sort_keys` and `sort_by_key`, which are taken to keep the elements; `compute_tag`, of which only
  that its result depends on nothing but its arguments; `entry_key`, the same; `signature_of`, of which nothing is taken; `forget_partial`, which
  takes an id out of a queue; and two that are taken not to panic.
- Contracts for `subtle`, `RoutingHeader::from_bytes` and byte conversions, in `src/replay.rs` and
  `src/repair.rs`.
- That the profile leaves room in a `usize`, which `NATIVE`, `BROWSER` and `EMBEDDED` do.

## Run it

Unpack the Verus release that [`proofs.yml`](../../../../../.github/workflows/proofs.yml) names,
install the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    cargo nocap check --locked     # the proofs, about 20 s once Verus's library is built
    ./mutants.sh                   # 81 broken versions, each of which has to be refused

## When you change the code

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

`invariant.rs`, `wants.rs`, `emit.rs`, `replay.rs` and `replay_packet.rs` in `src` are included into the modules
they are about, because they are about private fields.

Before you add an assumption, try to prove `false` from it, with every opaque definition behind it
revealed.
