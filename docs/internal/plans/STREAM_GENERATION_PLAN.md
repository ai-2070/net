# Stream generations

## Status

**Shelved after slice 0, 2026-12-27**: its condition is not met, see the end of "The slices". The gain in reopening is taken by itself, on the branch `LZL0/reopen-at-once`, for the release after 0.51. What follows is the plan as it was: for the release after 0.51. The design decisions are made; slice 0 decides whether it is done at all: the owner wants it if both the code and the performance gain by it.

## The gap

A stream that is closed and opened again keeps its id and goes on with the old sequence numbers. Nothing in a packet, a grant, a NACK or a reset says whether it is about the stream as it was before or as it is now. Each side works that out from sequences, byte totals and timers, and can be wrong.

Where that is done today, in `net/crates/net/wire/src/session.rs`:

| What | How it tells |
|---|---|
| `recently_closed`, `is_grant_quarantined` | drops grants for 2 s after a close (`GRANT_QUARANTINE_WINDOW`) |
| `Continuation`, `continue_from`, `apply_grant` | takes the receiver for a new one if it reports fewer bytes than before |
| `ClosedTxTail`, `ClosedRxTail` | up to 4,096 closed streams are remembered (`MAX_CLOSED_TX_TAILS`), after that a stream starts at zero again |
| `tx_unsettled`, `settle` | bytes that may have been lost before the reopening, told once the receiver has everything |
| `rx_mode_boundary`, `rx_boundary_signalled` | whether a boundary is a late copy or a new statement |

What went wrong there in the last weeks, each found by a property test and fixed on its own:

- An old reset blocked the stream opened next, and an evicted receiver started again at zero (#1823).
- A late grant for the closed stream was credited to the new one, and a closed stream's write-offs were not carried over (#1820).
- A stream reopened as fire-and-forget stopped at its first lost packet (#1829).
- A failed receive half that nobody reset, and a send window that stayed too small after two reopenings (#1830).

They have one cause, so more of them are likely.

## The design

**The sequence says which life of the stream it belongs to.** Its 64 bits are split: the upper ones are the generation, the lower ones count the packets of that generation from zero. The header stays at 68 bytes. `ack_seq`, `next_expected`, `resume_at` and the ack ranges are sequences, so grants, NACKs, acks and resets carry the generation as well.

- **Sender.** Opening a stream takes a new generation, a zero counter, a full window and an empty ledger.
- **Receiver.** A higher generation than the one it has starts a fresh receive half. A lower one is late and is dropped. If the old half still held or missed reliable data, its reader is told of a break.
- **Feedback.** Whatever names another generation than the current one is dropped. A grant for a fire-and-forget stream names it too, with a counter of zero, where it says 0 today.
- **Each direction has its own generation**, as each has its own sequences.

### What it does not solve

- A receiver that evicts a stream which its sender keeps open. It still has to remember where it stopped, or get a new generation from the sender.
- A stream that becomes reliable within one generation, and control frames on a reliable stream. The mode boundary and the answer to a NACK for a packet that was not kept stay.
- Loss, credit and resets within one generation.

### Decisions

All three were settled by the owner on 2026-12-27, as recommended.

1. **How to split, and who counts.** 24 bits of generation and 40 of counter, with one count of generations for the whole session, so that no closed stream has to be remembered for its next number. That is 16.7 million openings in a session and 1.1 trillion packets in a generation. Rejected: with 16 and 48 bits the count would have to be one per stream id, and would be lost with the stream. Running out of either ends the session, as running out of nonces does.
2. **Old peers.** The protocol `VERSION` goes to 2, so that packets of an old peer are refused and not misread. There is no install base to keep.
3. **Reliable data still on its way when the stream is opened again.** The new generation ends the old one, and the reader is told. Who wants all of it delivered uses `close_stream_graceful`, as today.

### Rejected

- **A field of its own in the header.** It costs bytes in every packet, and the feedback frames would need it too.
- **The generation in the stream id.** Ids are chosen by applications or derived from channels, and are keys in many places.
- **A new id for every opening.** The same, and both sides would have to agree on it first.
- **Going on as now.** Each fix so far was right and small, but each added a rule that the next one has to respect.

## The slices

0. **Measure and decide.** A throwaway prototype, not merged. *Proves it:* numbers before and after for the cost per packet sent and received (`benches/reliability.rs`, `benches/stream_admission.rs`), the memory per open and per closed stream, and the time until a reopened stream sends at its full window; and a list that says for each past fault whether it would have been impossible. **Go on only if** the cost per packet is not worse beyond noise, reopening and memory are better, and more code goes than comes. If only the code gains, the owner decides.
1. **The type.** `Sequence` with `generation()` and `counter()` in the wire crate, used wherever a sequence is read or compared: `session.rs`, `reliability.rs`, `pool.rs`, and in the core `mesh.rs`, `transport.rs` and `rtc/`. The generation is always zero, so nothing changes on the wire. *Proves it:* all tests and the vectors in `tests/cross_lang_wire` pass unchanged, and nothing outside the type shifts or masks a sequence.
2. **Both sides use it**, in the core and the leaf together, with `VERSION` 2. The old rules stay beside it. *Proves it:* the property tests with late packets, grants, NACKs and resets of earlier generations; a test over two real nodes that reopens a stream in either mode under loss; an old packet is refused.
3. **The old rules go**, one commit for each row of the table above. *Proves it:* the property tests stay green after each, with 200,000 seeds at the end, and undoing the generation check makes them fail.
4. **Proofs.** The sequence bounds in `wire/proof` for the split, and a new theorem: nothing of an earlier generation changes a stream. *Proves it:* `cargo nocap check`, and a broken version of the code for each new rule.
5. **Docs.** `open_stream`, `StreamMode`, the transport docs, and the measured result in this plan.

All slices are made on the branch `LZL0/stream-generation-plan`. Each is committed and pushed when it is done and leaves the tree working, and one pull request at the end brings all of them to `master`. Of slice 0 only the results are committed, here.

### Slice 0: done 2026-12-27, the condition is not met

Two of three hold: a packet costs no more, and reopening is much faster. More code going than coming is too close to count. The shape in "The design" also loses data. **Slices 1 to 5 are not started.**

Two prototypes, wire and core only, thrown away. **A** is the design above. **B** has one bit of the generation that says "reliable", so that the mode is fixed for a life, and a stream that becomes reliable takes a new generation. Medians, versions run in turn on one machine, with a spread of about 3% in the rows for one packet:

| | Before | After |
|---|---|---|
| Send, reliable / fire-and-forget | 135 / 56 ns | 136 / 56 ns |
| Receive, reliable / fire-and-forget | 53 / 53 ns | 53 / 53 ns (A), 53 / 48 ns (B) |
| Grant, reliable / fire-and-forget | 124 / 63 ns | 113 / 50 ns |
| Four windows after reopening, fire-and-forget to fire-and-forget | 4.3 s | 0.34 s |
| The same, fire-and-forget to reliable | 2.5 s | 0.34 s |
| The same, from reliable | 0.34 s | 0.34 s |
| `StreamState` | 768 bytes | 640 (A), 768 (B) |
| Lines out / in, without tests, the leaf and the `Sequence` type | | 248 / 183 (A), 294 / 245 (B) |

Reopening was measured over two nodes with a window of 64 KB and a relay that waits 20 ms each way. With the timers of that machine it took about 77 ms from sending a packet to applying the grant for it. All of its gain is the quarantine of 2 s.

What the design above gets wrong:

1. **The mode is not known when a life starts.** In A a control frame that overtakes the first reliable packets makes the receiver give them up: about 1,300 of 200,000 random histories lost reliable data and told nobody. In B it was 7.
2. **A new generation cannot tell the reader of a loss at the very end of the old one**, as the receiver does not know that it was sent. The reset of the old one still has to, for every life that lost something.
3. **Generations have to be taken at the first send**, not at the opening, or a peer uses them up by creating streams. 1,000 transfers a second use up 24 bits in under 5 hours even so, and then the session ends.
4. **One mode serves both directions of a stream today.** A mode for each life needs them apart.
5. **A receiver that has forgotten a stream** still takes late packets of an old life for new ones.
6. **Each quick reopening puts another full window under way.** Not measured.
7. Blob transfers expect sequences from zero, and `insertion_ts` and event ids are the sequence.

It would have made the faults with an old reset and with a window after two reopenings impossible, and in B also a stopped stream after reopening it as fire-and-forget and a failed half that nobody resets. Not those within one life: evictions by the receiver alone, control frames on a reliable stream, the cost of NACKs.

**Decided by the owner, 2026-12-27:** not to go on with generations now. Take the gain in reopening by itself: if a fire-and-forget grant names a sequence in the field where it says 0 today, a late grant can be told from a new one and the quarantine can go. That is from reading and has to be shown. If faults between two lives of a stream keep coming, redraw this plan around B, with a sender that gives up also taking a new generation, which could remove most of the reset code.

**The gain by itself, done 2026-12-27.** It holds. A fire-and-forget grant names one past the highest sequence that the receiver has seen, with the top bit of `ack_seq` set: that says it acknowledges nothing, and a reliable sender forgets no packet for it. A grant from before a reopening names at most the first sequence of the new life. It pays for what was sent before, and for nothing else. The ledger is now always carried over, and a new life may send at least one packet whatever is on its way.

| | Before | After |
|---|---|---|
| Four windows after reopening, fire-and-forget to fire-and-forget | 4.3 s | 0.34 s |
| The same, fire-and-forget to reliable | 2.5 s | 0.34 s |
| The same, closed at once with 58 KB on their way, delivered or lost | 4.2 s / 2.5 s | 0.39 s |
| The first window of that | 1 ms | 78 ms, one round trip |
| Under way at most after n quick reopenings, nothing reported yet | n + 1 windows | 1 window and n packets |

The quarantine is left only for a stream whose predecessor the session has forgotten, more than 4,096 closed streams ago. A receiver that names nothing (0), which only an older version does, gets its grants applied 2 s after the reopening.

## Risks

- **It gains nothing per packet.** That is what I expect: the check replaces others of the same size. Slice 0 says so with numbers before anything is built.
- **Reopening quickly gets around flow control**, as each generation has a full window. The receiver has to bound what all generations of a stream hold together. Fallback: carry the open window over.
- **Someone uses a sequence as a plain count**, for instance to order the parts of a transfer. Slice 1 finds those, as the type does not turn into a number by itself.
- **Channels that change mode often** share one id between reliable and fire-and-forget traffic. Those must not become a new generation each time, or reliable data is cut off. The mode stays a matter within a generation.
- **The leaf falls behind the core.** It has its own consumer. Slice 2 changes both, and the leaf's property test has to cover generations.

## Not in scope

- The 0.51 release.
- Keeping compatibility with version 1.
- Congestion control, retransmission timing and the size of windows.
- Streams that survive a new session.
