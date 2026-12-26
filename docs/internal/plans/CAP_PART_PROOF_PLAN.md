# Capability parts: proofs in CI

## Status

Done, 2026-12-26; no release needed, nothing that ships changes behaviour. Slices 1 to 4 land in
one pull request.

## The gap

`net_wire::cap_part::CapPartReceiver` decides which capability announcements a node believes. Its
promises are about every order of arrival, with loss and repeats: a stream does not go back to an
older era, an entry does not go back to an older version, memory stays within the profile.

Tests try some orders. `receiver_tests.rs` has one property test over random traces
(`any_order_loss_and_duplication_converges_to_the_origins_set`) and otherwise named cases. #1792
fixed two faults that all of those had passed: a removed entry came back when its stream had been
full, and an expired entry outlived a tick after the clock stepped back. Both were found
outside this repository, in `ai-2070/nocap-rs`: the first while proving an edited copy of the
receiver, the second by laws run on generated traces. A proof of a copy goes stale with the next
change here.

## The design

[Verus](https://github.com/verus-lang/verus) checks contracts written on the functions themselves.
`cargo nocap check`, from `nocap-rs`, runs it, refuses a proof with gaps, checks that the
assumptions do not contradict each other, and lists them.

- **Contracts in the source, for Verus only**, as `#[cfg_attr(verus_only, ..)]`. Every other build
  drops them before anything reads them.
- **A package of its own**, `net/crates/net/wire/proof`, with its own workspace and lock file. It
  compiles `../src/cap_part` by path. `net-mesh-wire` gains no dependency, the workspace lock does
  not change, and the package is not published.
- **The code changes only where Verus cannot read it**, and keeps its behaviour and its speed. The
  refresh loop is the one place where a readable form would have been slower. It moves as it is
  into `StreamState::extend`, whose contract is exact and whose body is taken on trust; its tests
  are the check.

Rejected:

- *Contracts on a patched copy, as before*: they do not hold for what ships.
- *`verus!` blocks around the code*: shorter to write, but every build would need Verus's macros.
- *A feature flag with an optional dependency*: `--all-features` builds would pull it in.
- *Aeneas and Lean, Creusot*: tried in `nocap-rs`. The first does not read the receiver, the second
  has no contracts for the maps it uses.

## The slices

1. **The receiver and decoder carry contracts.** Proved by: `cargo nocap check` in `wire/proof`,
   4 theorems. That the rewrites keep the behaviour: the wire suite, and a run of the receiver
   before and after on the same 60,000 random traces (2.06 million calls), comparing every
   verdict, event, counter and query after each call. No difference. *Done.*
2. **The proof can fail.** `wire/proof/mutants.sh` breaks the code or a theorem in 22 ways, one at a
   time; each has to be refused. *Done, 22 of 22.*
3. **What is taken on trust is tested.** Breaking `extend` in five ways showed one that no test
   noticed: a refresh that leaves out the removals #1792 remembers. New test:
   `a_refresh_extends_a_removal_remembered_past_the_cap`. *Done, 5 of 5 noticed.*
4. **CI.** `.github/workflows/proofs.yml` runs 1 and 2 when `cap_part` or the proof changes. *Done.*

Speed, before and after, on one Windows machine (release build, median of 15): 1,000 parts of
4,000 entries 2.5 and 2.5 ms; 100 refreshes of 4,000 entries 0.69 and 0.68 ms; first part of each of
20,000 origins 31 and 32 ms; a sweeping tick over 20,000 origins 1.8 to 2.3 ms in both.

5. **More of the wire crate**, a second pull request, 2026-12-26. The codecs of parts, records and
   repair messages, what a receiver asks for in repair, and the two replay windows: 25 theorems in
   all. Proved by: `cargo nocap check`, and 55 broken versions. The old and new receiver gave the same
   results on 60,000 random traces, the `Want`s included; the codecs and the packet window were
   compared on random inputs too.

   Found on the way, not fixed here. None of it admits a packet twice, and each needs a packet that
   the session's peer has authenticated:
   - `ReplayWindow`: after counter `u64::MAX - 1` every later packet of the session is refused. The
     comments say that this is closed; only `u64::MAX` is.
   - `MAX_FORWARD` is checked by `is_valid_rx_counter`, which no receive path calls any more: the core
     (`mesh.rs`, `mod.rs`), the leaf and the heartbeat call `try_admit_rx_counter` alone. A jump of any
     size is admitted. A test comment in `crypto.rs` still names it as the gate.

   Both are fixed since. Counters from `COUNTER_LIMIT` up are neither sent nor admitted, and
   `MAX_FORWARD` is gone: a jump stays unlimited, so that no loss forces a new handshake.

6. **A removed entry stays removed**, a third pull request, 2026-12-26: `stays_removed`, and that the
   loop in `apply_slice` ends. Proved by: `cargo nocap check`, 26 theorems, and 8 more broken
   versions. Old and new receiver again gave the same results on 60,000 random traces.

   The condition on expiry is needed. Revision 1 removes an entry, revision 2 brings it back with an
   earlier expiry, that expires, and then revision 0 arrives late: the old entry is taken in and the
   stream says that it is complete. It needs an origin that shortens its expiry between revisions.
   *Fixed since:* no such origin comes from here any more, and a receiver remembers the removal until
   it expires itself. The theorem lost that condition.

7. **The emitter**, a fourth pull request, 2026-12-26: its versions go forward, one version stands for one
   set of entries, and it answers what is asked. `pack_records`, `renew_part` and `PackedPart::encode` are
   proved with it. Proved by: `cargo nocap check`, 33 theorems, and 81 broken versions. Old and new
   emitter gave the same results on 8,000 random traces (880,046 calls).

8. **Reliable streams**, a fifth pull request, 2026-12-26: the bookkeeping of `ReliableStream`, moved without
   its clocks and congestion window to `reliability/{received,window,nack}.rs`. What is acknowledged has
   arrived or was waived, a NACK names what is missing, and no packet leaves the retransmit window without
   a stated reason. Proved by: `cargo nocap check`, 37 theorems, and 108 broken versions. Old and new
   streams gave the same results on 3,000 random runs of 500 steps.

9. **The small wire formats**, a sixth pull request, 2026-12-26: the packet header and the other fixed
   payloads of `protocol.rs`, the routing header, the stream control messages and the nRPC fragments.
   Every decoder takes any bytes, and reads back what the encoder wrote. Proved by: `cargo nocap check`,
   62 theorems, and 152 broken versions. Old and new code agreed on 400,000 random inputs.

## Risks

- **A change to `cap_part` breaks the proof and its author does not know Verus.** `wire/proof/README.md`
  says what to do. The fallback is to assume one function with `verifier::external_body`, which the
  check then lists.
- **Verus is young and its releases change.** The release, its Rust version, its library and
  `cargo-nocap` are pinned together in the workflow and `wire/proof/Cargo.toml`. An upgrade is a pull
  request like any other. Verus is one minor behind Net's Rust, so `cap_part` cannot use what is new
  in the latest.
- **A wrong assumption proves something false.** They are listed on every run. The canary catches
  contradictions among them, not every wrong one. It happened once, before this was merged: two
  axioms said that the derived order of the key types is total, which contradicts what Verus's
  library says of a derived order, behind a definition the canary did not unfold. Both are gone,
  the theorems hold without them, and the canary now unfolds those definitions.

## Not in scope

- The emitter, `Want`s, completeness, and that the loops end.
- `NetSession`, the routing layer, and anything with unsafe code, threads or a clock of its own.
