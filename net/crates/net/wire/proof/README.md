# Proofs about `net-mesh-wire`

[Verus](https://github.com/verus-lang/verus) proves the statements below about the
capability parts in [`../src/cap_part`](../src/cap_part), about the two replay windows, about what
reliable streams keep count of, and about the packet header, the routing header, the stream control
messages and the nRPC fragments, for every input and not only for those a test tries. `cargo nocap check`
runs it and lists what the proofs take for granted.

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
  holds while the stream stands and until the removal itself expires, also when a record with an
  earlier expiry took its place, or was there first.
- **Nor does it come back unnoticed after that** (`removed_until_told_again`, the same file). When the
  removal has expired and the stream still stands, the stream is not complete until every part of the
  revision that removed the entry, or of a later one that said something of it, has arrived again.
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
  signature. Whatever expiries are asked for, no part or refresh of a revision expires before a part
  of its era that was handed out before that revision was made.
- **One peer** (`any_visits`). A peer that is given what `catch_up` returns for its last mark has every
  part of the era held then, each until the latest refresh expires or later, whatever it missed in
  between.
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
  it was, or it is not below `COUNTER_LIMIT`, where senders stop. So admitting one makes
  it refuse only that one and those 1024 or more below it.
- **`route_hop::open`** succeeds only if the tag it computes equals the one in the packet.

### Reliable streams

About [`../src/reliability`](../src/reliability), which `ReliableStream` calls. This holds for any
sequence numbers. None from `SEQUENCE_END` on, 65 below `u64::MAX`, is taken in or continued at.

- **What is acknowledged has arrived** (`any_arrivals` and `acknowledged_has_arrived` in
  [`src/reliable_received.rs`](src/reliable_received.rs)). Packets arrive in any order, with any losses
  and repeats. After each, every number below the cumulative acknowledgement and every number in a
  range was taken in, or the sender waived it: it is below a `MODE_BOUNDARY` or the `resume_at` of a
  `StreamReset`, or below where the stream started over. Nothing else is ever passed over.
- **Repeats and room.** A number is not taken in twice. One that is new is refused only if it is not
  the lowest missing one, and is beyond the horizon or 32 ranges are held already, or if it is
  `SEQUENCE_END` or above. The ranges are in order, disjoint, not adjacent and never more than 32.
- **NACKs.** There is one if and only if a number below something that arrived is missing. It names
  exactly the missing ones up to 64 above the lowest, and `missing_sequences`
  ([`src/reliable_nack.rs`](src/reliable_nack.rs)) gives exactly those, each once.
- **The retransmit window** (`any_calls` in [`src/reliable_window.rs`](src/reliable_window.rs)). Let
  sends, reservations and acknowledgements with any numbers and ranges come in any order. A packet that
  was sent stays, unless the receiver said that it has it, a reset that names a later one was
  acknowledged after it, a packet sent without a slot took its place, or the stream gave up on it or
  a later one and says so. An acknowledgement of a number that was not handed out yet when it arrived
  is not applied, so none counts for a packet sent later. An applied one takes every packet it covers
  at once, and the packets stay in the order of their numbers, which is how a NACK finds them. Slots
  reserved are those that callers still hold, and packets and slots together stay within the limit,
  or one above it if a packet was ever sent without a slot.

### The small wire formats

- **Any bytes** can be given to `NetHeader::from_bytes`, `EventFrame::read_events`,
  `NackPayload::from_bytes`, `RoutingHeader::from_bytes` and `read_from`, the five `decode`s of
  `stream_window` and `FragmentHeader::decode`: they do not panic, do not read out of bounds, and
  accept exactly the documented layout.
- **Round trips.** Each of them reads what the encoder wrote, for every value that keeps the rules of
  its type; the others are refused: a header with another magic than that of Net, and ranges that are
  too many, empty, out of order or not merged. Up to 65535 events, none over 4 GiB.
- **The packet header.** `validate` accepts exactly the right magic and version, a payload that fits a
  packet, and as many events as that has room for. `aad` covers every field but the nonce and the hop
  count.
- **Relays** (`at_most_ttl_relays` in [`src/formats_route.rs`](src/formats_route.rs)). Relays that call
  `forward` pass a packet on at most as often as its TTL says, and change nothing after byte 5. Only
  the low nibble of the flags is read.
- **Fragments** ([`src/formats_fragment.rs`](src/formats_fragment.rs)). `split` accepts every frame
  within the limit that is not itself a fragment; each piece fits a packet, and an `Assembly` puts them
  together to the same frame. Whatever fragments arrive in whatever order, it does not panic, holds no
  more than was announced, and is complete only when every byte is there.

## What is not

- That a removed entry stays away once the removal has expired, unless a refresh extended it: an older
  record that arrives late brings it back, in a stream that says it is not complete. That what arrives
  again says the same as the first time is the origin's part (`any_requests`).
- That a removal which itself arrives in slices is remembered.
- Anything about a stream after it was evicted, forgotten, or idle until it lapsed.
- That a part is what its origin signed: the caller checks signatures.
- That the loop in `receive_inner` that evicts streams ends.
- Completeness, and the limits per peer.
- That the emitter makes a refresh in time, or that what is given to a peer arrives.
- That a tag or a signature is hard to forge, that comparing it takes constant time, and anything
  about `SharedHopReplayWindow`, which uses atomics.
- Of reliable streams: when a packet is sent again, the congestion window, and the marks on a packet
  that decide both. That what `on_receive` took in is delivered, and that the caller does not take in
  what it has no room for. That what a peer says it has is true. That the caller of `on_ack` reads
  the next number to hand out under the lock of the stream.
- That a relay calls `forward`, or that a caller asks `validate`: `from_bytes` does not look at the
  version, the lengths or the flags.
- `PacketFlags` but for its byte, and which error is given.
- `Assembly::open` with a header that `decode` did not give. How much memory the allocator gives for an
  `Assembly`: what is asked for is at most the prefix and the total.
- A bound on how far the packet window may jump ahead: there is none. A peer that jumps to just below
  `COUNTER_LIMIT` has no newer counter left to send with.
- That a sender stops at `COUNTER_LIMIT`: `next_tx_counter` uses an atomic, and a unit test covers it.

## What it takes for granted

`cargo nocap check` prints the list, with file and line. It has:

- Verus, its solver, and contracts for library types: Verus's own and those in
  [`src/models.rs`](src/models.rs).
- A few functions whose bodies are not checked, only their contracts used: `extend`, which a refresh
  runs and the unit tests cover; `bump`, which counts and is taken not to overflow a `u64`;
  `sort_keys` and `sort_by_key`, which are taken to keep the elements; `compute_tag`, of which only
  that its result depends on nothing but its arguments; `entry_key`, the same; `signature_of`, of which nothing is taken; `forget_partial`, which
  takes an id out of a queue; and four that are taken not to panic.
- Contracts for `subtle` and byte conversions, in `src/replay.rs` and `src/repair.rs`.
- That `VecDeque::swap` swaps, and that a packet's sequence number does not change, in
  `src/reliable_window.rs`.
- Contracts for the crate `bytes` in [`src/formats.rs`](src/formats.rs): what the `get_*` and `put_*`
  methods read and write, and that they panic only if too few bytes are left.
- That the profile leaves room in a `usize`, which `NATIVE`, `BROWSER` and `EMBEDDED` do.

## Run it

Unpack the Verus release that [`proofs.yml`](../../../../../.github/workflows/proofs.yml) names,
install the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    cargo nocap check --locked     # the proofs, about 20 s once Verus's library is built
    ./mutants.sh                   # 187 broken versions, each of which has to be refused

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
- A new method that changes the receiver belongs in `Call` in `src/fencing.rs`, one that changes the
  retransmit window in `Call` in `src/reliable_window.rs`, and one that changes what a stream has
  received in `Event` in `src/reliable_received.rs`. Nothing checks that it is there.

The `formats_*.rs` are child modules of the files they are about; `formats.rs` has what they share.
`invariant.rs`, `wants.rs`, `emit.rs`, `replay.rs`, `replay_packet.rs` and `reliable_*.rs` in `src` are included into the modules
they are about, because they are about private fields.

Before you add an assumption, try to prove `false` from it, with every opaque definition behind it
revealed.
