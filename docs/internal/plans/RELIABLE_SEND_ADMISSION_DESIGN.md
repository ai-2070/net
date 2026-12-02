# Reliable send admission: design (slice C0)

## Status

**Implemented 2026-12-02** (C1–C5 on branch `fixes-2`; departures from this design are listed in the audit's Phase C follow-up round). Originally drafted 2026-11-28; the re-check table and file:line references below are from that draft, at `1c2e2c663`. The benchmark results are in [`RELIABLE_SEND_ADMISSION_BENCH.md`](../performance/RELIABLE_SEND_ADMISSION_BENCH.md).

Decision 8 (RPC-04) is decided here: **sequences continue across a reopen, and the wire format does not change.** RPC-04 stays in Phase C, in slice C4.

## The gap

[`../misc/BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md) has seventeen High findings in the native send and receive lifetime (WIRE-01..08 and 10..12, RPC-01/02/04..07), plus the Mediums that ride along: RPC-03, RPC-08 and (in part) WIRE-14. WIRE-09 was fixed in Phase A.

The audit's repair directions agree on the root cause. A native reliable send makes four decisions, and each is made in a different place at a different time:

1. **The sequence.** `StreamState::reserve_tx_seq_range` (`wire/src/session.rs:3380-3385`) is a `fetch_add`. It runs under a *shared* `DashMap::get` ref, which any number of senders hold at once.
2. **Whether the packet is reliable.** `send_on_stream` decides once per call, before admission (`src/adapter/net/mesh.rs:53628-53631`). Publish takes the caller's argument (`mesh.rs:48784-48788`). The batch producers read `needs_ack()` (`mesh.rs:36792-36795`, `src/adapter/net/mod.rs:1539-1543`).
3. **Who states the mode boundary.** `promote_tx_at` is a one-shot compare-exchange (`session.rs:2736-2740`), separate from the `fetch_add`. The winner is remembered only in the winning call's local `claimed_boundary` (`mesh.rs:53946`).
4. **Descriptor capacity.** It is checked once per call and never reserved (`mesh.rs:53688-53704`). The descriptor is registered after delivery (`mesh.rs:54076-54102`). A full window evicts the oldest unacked descriptor (`wire/src/reliability.rs:1157-1175`).

After a send, nothing owns its outcome. `TxSlotGuard` refunds bytes on drop and does nothing with the sequence. A failed rollback is ignored (`mesh.rs:54036`, `54048`). A failed send half is reported once and then forgotten (`mesh.rs:35640-35676`).

The leaf avoids all of this. It is single-owner (`&mut self`), so `LeafSession::build_packets` (`leaf/src/session.rs:523-700`) reserves headroom, allocates and claims the boundary in one step. It also latches terminal halves: `send_failed` (`leaf/src/node.rs:664-682`, set at `1675-1702`, fenced at `1812-1875`, `2137`, `2268`) and `recv_failed` (`end_receive_half`, `leaf/src/node.rs:3651-3674`). The native path needs the same transitions, made safe for concurrent senders.

### Re-check at `1c2e2c663`

Every finding is still present. Line numbers in `mesh.rs` moved by about 3.8k. Nothing is gone.

| ID | At head | Evidence |
|---|---|---|
| WIRE-01 | still present | Receiver: a zero window returns `None` from `on_bytes_consumed` (`session.rs:2417-2420`). The "ack still owed" arm also requires a nonzero window (`mesh.rs:35181-35193`), so no `StreamWindow` is queued. The sender's ack handling itself is independent of the window (`mesh.rs:33613-33619`). |
| WIRE-02 | still present | `send_to_peer_node` (`mesh.rs:36776-36860`) and `send_routed` (`36863-36945`) call `next_tx_seq()` and flag RELIABLE. They register no descriptor, take no credit and state no boundary. `Adapter::on_batch` reaches them (`56758-56777`). **Also:** `NetAdapter::on_batch` (`mod.rs:1539-1640`) registers descriptors, but with no headroom check and no boundary. It is the same family and gets the same fix. |
| WIRE-03 | still present | Publish admits through `try_acquire_tx_credit_guard` (`mesh.rs:48706`), which has no boundary claim. Its flags never carry MODE_BOUNDARY (`48784-48788`). |
| WIRE-04 | still present | Publish flags follow the `reliable` argument only (`mesh.rs:48784`). `tx_promoted` is consulted only by `send_on_stream` (`53628-53631`). |
| WIRE-05 | still present | `reliable` and `flags` are fixed for the whole call before the first admission (`mesh.rs:53628`, `53723`). `try_admit_stream_send` (`session.rs:951-996`) does not return the effective mode. |
| WIRE-06 | still present | `claimed_boundary` lives in one `flush_stream_batch` invocation (`mesh.rs:53946`, `53986-53988`). A pre-commit rollback returns `Backpressure` (`54035-54041`). The retry restamps nothing, because the claim was spent. The R4-1 internal-retry restamp is present, as the audit noted. |
| WIRE-07 | still present | A cancel at `deliver_stream_packet(...).await` (`mesh.rs:54009-54012`) drops the guard, which refunds bytes only. `try_rollback_tx_seq`'s `false` is ignored (`54036`, `54048`). |
| WIRE-08 | still present | `flush_stream_fragment_group` (`mesh.rs:54151-54316`): a cancel, or `await_credit_or_stall(...)?` at `54277`, drops the group guard, which refunds all of `group_bytes`, including delivered pieces. The explicit `Err(e)` arm (`54280-54308`) settles correctly; the other exits bypass it. |
| WIRE-10 | still present | The dispatch's `InboundDisposition::Deliver(_) => {}` (`mesh.rs:33370`) drops the accepting lifetime. `reassemble_rtc_fragments` re-reads the epoch from the live state (`44976-44978`). |
| WIRE-11 | still present | `dispose_abandoned_rtc_groups` (`mesh.rs:441-505`) resets the receive cursor (`491`) and fences groups. It tells no consumer and latches nothing. (R4-6's "send no StreamReset" ruling, `407-427`, is correct and stays.) |
| WIRE-12 | still present | Give-up takes and clears `failed` (`reliability.rs:1397-1399`) and records `abandoned_seq` (`1383-1388`). Nothing outside `reliability.rs` reads `abandoned_seq`. The tick emits a `StreamReset` (`mesh.rs:35640-35676`), and admission keeps admitting (`session.rs:951-996`). |
| RPC-01 | still present | `DuplexStream::poll_next` (`mesh_rpc.rs:3399-3410`) yields chunks and grants nothing. `RpcStream::poll_next` auto-grants (`accumulate_auto_grant` / `spawn_grant_publish`, `mesh_rpc.rs:2492-2540`, used from `2582-2607`). |
| RPC-02 | still present | The grant pumps exit when `grant_rx` closes and never close `credit_sem`: client-streaming at `mesh_rpc.rs:6906-6912`, duplex at `7562-7569`. |
| RPC-04 | still present | `close_stream` is local (`mesh.rs:53337-53352`). A new `StreamState` starts `tx_seq` at 0, and a retained peer rejects `seq < next_expected` as a duplicate (`reliability.rs:1213-1215`). |
| RPC-05 | **changed, still present** | Allocation and claim are now in one call (`session.rs:970-983`), and its comment (`927-936`) says "whoever allocates first claims first". That is not true: `streams.get` is a shared ref, so two senders can sit between `fetch_add` (`980`) and `promote_tx_at` (`981`) at once. |
| RPC-06 | still present | Headroom is checked and not reserved (`mesh.rs:53688-53704`). Publish checks no headroom at all (`48706-48837`); this is the audit's "known overlap". |
| RPC-07 | still present | The deadline covers the handler only (`cortex/rpc.rs:8627-8648`). `pump.await` has no bound (`8653`). The pump blocks on `acquire_owned` (`8550-8557`). CANCEL removes the map entry and does not close the semaphore (`8794-8800`). |
| RPC-08 | still present | Completion removes `in_flight` and `senders` (`cortex/rpc.rs:8727-8728`) and not `flow_control`, which only CANCEL removes (`8800`). |

Adjacent findings, outside the list but sharing code (rule 4):

- **RPC-03 (Medium).** `permit.forget()` runs before fallible publication (`mesh_rpc.rs:2834-2841`, `3203-3210`). It shares functions with RPC-02, so it rides along in C5.
- **WIRE-14 (Medium).** The congestion check is per call. It shares the admission code. C1 counts reservations in the existing check; full per-packet pacing stays out.
- **WIRE-13 (Medium).** Router weights. It shares no code with this work and stays out.

## The design

### 1. One admission transition per stream

**Where it lives.** A single function on `NetSession`, replacing `try_admit_stream_send` and `try_acquire_tx_credit_guard`/`_for_lifetime`/`_matching_epoch` for data streams:

```rust
// net/crates/net/wire/src/session.rs
pub struct TxRequest {
    pub stream_id: u64,
    /// `Some` for handle-addressed sends (lifetime-fenced, R12); `None`
    /// for producers that address whatever is current (publish, batch).
    pub lifetime: Option<StreamLifetime>,
    /// Consecutive sequence positions (a fragment group's pieces, or 1).
    pub positions: u32,
    /// Wire bytes for the whole admission.
    pub bytes: u32,
    pub credit: CreditMode,        // Windowed | Unconditional
    pub requested_reliable: bool,  // the caller's request; see "effective"
    pub lossy: bool,
}

pub enum TxAdmission {
    Admitted(TxTicket),
    WindowFull,          // byte credit
    DescriptorsFull,     // reliable: not enough unreserved retransmit slots
    CongestionFull,      // reliable: in-flight + reserved + positions > cwnd
    StreamClosed,
    SessionSuperseded,
    SendFailed,          // the send half is latched terminal (WIRE-12, RPC-04)
}

impl NetSession {
    pub fn admit_tx(self: &Arc<Self>, req: TxRequest) -> TxAdmission;
}
```

**What it does.** Inside `admit_tx`, under one `streams.get(&id)` lookup and the stream's **existing `reliability` mutex**, in this order:

1. **Fence.** The session id, then the epoch if `lifetime` is `Some`.
2. **Latch.** If the send half is terminal (§4), return `SendFailed`. The check reads `abandoned_seq().is_some() || send_abandoned()` on the reliability mode, which is already locked.
3. **Effective reliability:** `requested_reliable || tx_mode_boundary != u64::MAX`. The stream's mode is the contract, and the caller's flag is only a request (the R4-1 rule, now applied to every producer). This is what fixes WIRE-04 and WIRE-05.
4. **If effective reliability holds:**
   - **Congestion.** Return `CongestionFull` unless `pending + reserved + positions <= cwnd`, counting every position the ticket takes, as the descriptor check does. One exception: a ticket is also admitted when `pending + reserved == 0`, so a slice with more packets than the whole window is sent on its own rather than refused forever.
   - **Descriptors.** Return `DescriptorsFull` unless `pending + reserved + positions <= max_pending`.
   - **Reserve.** `reserved += positions`.
5. **Credit.** Byte credit, the existing `try_acquire_tx_credit` CAS. `CreditMode::Unconditional` debits as `note_tx_bytes_sent` does, for producers that must never be refused on bytes (see §3).
6. **Sequence and boundary.** `first = tx_seq.fetch_add(positions)`. If the transition is reliable and `tx_mode_boundary == MAX`, store `tx_mode_boundary = first`.
7. **Ticket.** Return the `TxTicket`, which carries `first`, `positions`, the effective flags, and `boundary = tx_mode_boundary` if that value falls in `[first, first + positions)`.

A refusal at step 4 or 5 releases anything taken earlier in the same call before returning, so a refusal consumes nothing. That property already holds today.

**Why holding one mutex fixes the four races.** Sequence allocation and the boundary claim now happen under one exclusive lock, so the lowest reliable sequence is always the boundary. That is the property the comment at `session.rs:927-936` claims and does not have (RPC-05). The effective mode is computed under the same lock, so it cannot be stale (WIRE-05). Descriptor capacity is reserved, not just checked, so concurrent admissions can no longer oversubscribe it (RPC-06).

**Boundary ownership is recorded on the stream, not in a call (WIRE-06).** `tx_mode_boundary` is set once and kept. Every build of the sequence equal to it carries MODE_BOUNDARY, whichever call or retry builds it. `TxTicket::flags_for(seq)` is the only place packet flags come from. Suppose the boundary packet is rolled back. The next admission gets the same sequence back, finds `tx_mode_boundary` inside its range, and stamps it. Even a fire-and-forget request gets the stamp, because step 3 already made that request reliable.

**Sequence writes go through the lock.** `tx_seq` stays an `AtomicU64` for its lock-free readers (`current_tx_seq`, stats), but it is written only inside `admit_tx` and the ticket's settlement. These become `pub(crate)` in wire and are no longer called from outside:

- `next_tx_seq`
- `reserve_tx_seq_range`
- `try_rollback_tx_seq`
- `promote_tx_at`

Their remaining callers move onto `admit_tx`:

- `mesh.rs:847`
- `mesh.rs:36815`, `36836`, `36903`, `36933`
- `mesh.rs:39724`
- `mesh.rs:43860`, `43911` (test probes)
- `mesh.rs:67295`
- `mod.rs:1563`, `1619`

The control-plane producers use `CreditMode::Unconditional`. Control stream IDs (`CONTROL_STREAM_ID`, the subprotocol-keyed IDs) are never promoted, so for them steps 3–4 are a single branch. The leaf's own `next_tx_seq` (`leaf/src/session.rs:663`, `leaf/src/node.rs:4434`, `6460`) is single-owner and unchanged.

**Descriptor reservation in the reliability mode.** `ReliabilityMode` gains:

- `reserve(n)`
- `register_reserved(descriptor)`, which pushes into `pending`, decrements `reserved`, and never evicts;
- `release_reserved(n)`.

`retransmit_headroom` subtracts `reserved`. The eviction branch of `on_send` (`reliability.rs:1157-1175`) stays as a defensive fallback with a `debug_assert!` that admitted traffic never reaches it. `FireAndForget` implements all three as no-ops.

### 2. The owner guard: `TxTicket`

`TxTicket` replaces `TxSlotGuard` on data paths. It owns every position it was admitted for, until each position is settled one of three ways:

- **Committed.** `ticket.commit(i, descriptor)` runs after the transport accepted piece `i`. The piece's bytes become the receiver's. A reliable piece's descriptor goes into its reserved slot, under the same epoch check `register_retransmit` does today.
- **Reclaimed.** The position was never on the wire, and it is the top of the sequence space. A top-down CAS rollback succeeds, and the bytes and reserved slot are released. This happens under the reliability mutex, so it is ordered against concurrent admissions.
- **Handed to retransmit.** The position cannot be reclaimed, because a later admission already holds a higher sequence. Its disposition is decided by what is already on the wire:
  - **Nothing of its message is on the wire.** A single packet, or a fragment group with no piece committed. Each such position gets a **filler descriptor**: zero events, the position's effective flags (MODE_BOUNDARY included if it is the boundary), and no fragment stamp. It is registered into the reserved slot. The NACK/RTO path sends it like any lost packet. The receiver accepts the sequence, delivers nothing, and its frontier moves on. The call itself reported failure or was cancelled, so delivering nothing is the correct result. The sender charges the filler's real wire size (`wire_bytes_for_payload(0)`) unconditionally, so the byte ledger matches what the receiver charges.
  - **Part of a fragment group is already on the wire.** The receiver has accepted and acknowledged the head, so delivering a filler would contradict the group, and the reassembler would abandon it. Instead, the unsent tail pieces are registered as real descriptors: the event is an owned `Bytes`, the slices are cheap, and the stamps are known. Retransmit then completes the group. Their bytes stay charged. This follows the existing post-commit rule (#19): after the first commit, the call may still fail, but the caller must not replay it.

**When settlement runs.** `Drop` settles every unsettled position, so cancellation and early `?` are covered by construction (WIRE-07, WIRE-08). `Drop` is synchronous. Settlement is only locks, CASes and descriptor pushes; nothing in it needs to send. The explicit error arms call the same settlement code instead of keeping their own copy, which removes the divergence the audit found between the `Err(e)` arm and the other exits.

**The byte ledger becomes per position.** The ticket tracks `committed_bytes`. A drop refunds only the bytes of reclaimed and filler-replaced positions, never committed ones. This fixes the over-refund half of WIRE-08.

Allocation happens only on the abandonment path (filler `Arc`s, `to_vec` of a borrowed batch for a real-tail descriptor). The ticket itself is a stack value.

### 3. Every producer goes through `admit_tx`

| Producer | Today | After |
|---|---|---|
| `send_on_stream` → `flush_stream_batch` (`mesh.rs:53909`) | `try_admit_stream_send`, local boundary, headroom checked once per call | `admit_tx` once per call for the whole slice (`positions = stream_call_packets`, R5-N2's count), then one ticket settled position by position. The call-level `can_send`/headroom pre-checks (`53669-53706`) are removed; admission now does both. |
| `flush_stream_fragment_group` (`mesh.rs:54151`) | group admission, guard refunds the whole group | Its positions are part of the call's ticket, and the tail rule of §2 applies. |
| `try_publish_to_peer_bound` (`mesh.rs:48629`) | `try_acquire_tx_credit_guard`, argument flags, no headroom | `admit_tx(positions = 1, lifetime = None)`, keeping its credit back-off loop. The ticket's flags replace `48784-48788`. Descriptor/congestion refusals map to the existing `PUBLISH_BACKPRESSURED` outcome (WIRE-03, WIRE-04, and the RPC-06 overlap). |
| `send_to_peer_node`, `send_routed` (`mesh.rs:36776`, `36863`), reached from `Adapter::on_batch` | raw `next_tx_seq`, RELIABLE with no descriptor | One `admit_tx` for the batch's packet count, before the first packet (as R5-N2 does), with `CreditMode::Unconditional`: these paths never had byte backpressure and should not gain it here. A reliable stream with no descriptor headroom is refused with a typed `AdapterError` before anything is sent. Each packet commits with a descriptor (WIRE-02). |
| `NetAdapter::on_batch` (`mod.rs:1539-1640`) | descriptors, no headroom or boundary | Same as the row above. |
| Control producers (`next_tx_seq_charged`, identity proof, sensing interest) | raw sequences | `admit_tx`, `Unconditional`, fire-and-forget. Effectively the same code path as today. |

**WIRE-01 is the receive half of the same contract.** A reliable stream owes acknowledgements whatever its byte window. In `account_inbound_stream_packet` (`mesh.rs:35181-35193`), the "ack still owed" arm drops its `window_bytes() != 0` condition when the stream is in reliable mode. `total_consumed` reports the receiver's real count, and with the window disabled that count is kept anyway. The sender already applies `ack_seq` independently of credit (`33613-33619`), so the sender needs no change.

### 4. Lifetimes and terminal latches (WIRE-10/11/12, RPC-04)

**Send half (WIRE-12).** `NetSession` gets `send_failed: parking_lot::Mutex<HashSet<u64>>`, mirroring the leaf's `send_failed` (`leaf/src/node.rs:664-682`). There is no incarnation in the key because a `NetSession` *is* one incarnation, so a new session clears it, exactly as the leaf's `retire_incarnation` does.

- **Who writes it:**
  - The retransmit tick, for each ID from `take_failed_stream_ids` (`mesh.rs:35640-35676`). The insertion is also the dedupe the leaf applies at `1683-1702`.
  - The eager close rule below.
- **Who reads it:** `open_stream*` refuses a latched ID, and the producers that create streams implicitly do the same.
- **Admission does not read it.** Admission reads the per-lifetime equivalent, `abandoned_seq().is_some() || send_abandoned()`, which is already under the lock it holds. So the per-packet cost of the latch is zero.

The refusal is a new `StreamError::Failed`. The enum is `#[non_exhaustive]`, so this is additive.

**Receive half (WIRE-11).** `NetSession` gets `recv_failed` with the same shape. `dispose_abandoned_rtc_groups` inserts the stream ID for a **reliable** group, at the point where it resets the cursor today (`mesh.rs:491`). It still sends no `StreamReset` (R4-6 stands).

The dispatch refuses non-feedback frames for a latched ID, using the same exemption as the leaf's `recv_failed` gate and `charges_inbound_bytes`. The consumer is told once, through a new terminal notification, described below. The reverse direction keeps its progress.

**Clearing it.** A peer `StreamReset` for the ID clears `recv_failed`, as on the leaf (`leaf/src/node.rs:3851`): the reset resets the receive cursor and retires the stream's groups, which is exactly the fresh receive half the latch was waiting for. A new session clears it too, since the latch lives on the `NetSession`. Nothing else clears it. A sender that reopens the ID without a reset continues the old sequence space (decision 8), and that space still holds the hole the abandoned group left, so its frames could not be delivered in order anyway.

**Receive lifetime carried to delivery (WIRE-10).** `InboundDisposition::Deliver(lifetime)` is no longer discarded (`mesh.rs:33370`). It is passed to `reassemble_rtc_fragments`, which uses `lifetime.epoch` instead of re-reading it (`44976-44978`). Inside the reassembler's session guard, a piece whose lifetime is no longer live is refused, alongside the existing `is_receive_lifetime_retired` probe. Reorder-held frames already carry the lifetime (NR4), so this completes the set.

**Decision 8: sequences continue across a reopen (RPC-04).** `NetSession` gets a bounded `closed_tx: DashMap<u64, ClosedTxTail>`:

```rust
struct ClosedTxTail { next_seq: u64, tx_bytes_sent: u64, max_consumed_seen: u64, overdraft: u64 }
```

**Writes.** Every path that removes a `StreamState` writes a tail record: `close_stream`, `close_stream_for_lifetime` and `evict_idle_streams` (idle eviction is the same close-then-implicit-reopen in disguise).

**Reads.** `open_stream_full` and the implicit creators seed the successor from the record. A successor keeps its own new epoch, but continues the predecessor's sequence space and byte ledger.

Its `tx_mode_boundary` starts unclaimed, so its first reliable packet states MODE_BOUNDARY. This works in every receiver state:

- **The receiver kept its stream, and the predecessor was drained.** `next_expected` equals the successor's first sequence, so delivery is in order. The receiver's stated boundary is final, so the new statement is ignored.
- **The receiver kept its stream, which is still fire-and-forget.** The stated boundary promotes it at the right place.
- **The receiver is fresh**, because the peer closed too, was evicted, or reset. A stated boundary resumes the fresh cursor there (`promote_rx`, `session.rs:2638-2710`, including the reset case where `rx_boundary_signalled` is false). A fire-and-forget receiver accepts any sequence (`reliability.rs:460-466`).

**The byte ledger, and a fresh receiver.** A receiver that kept its stream reports a cumulative `total_consumed`, so the successor continues the predecessor's ledger: it is seeded with `tx_bytes_sent = B` and `max_consumed_seen = M` (for a drained close, `M = B`). A fresh receiver counts from 0 again, and `apply_consumed_total` ignores any total at or below `M`, so a plainly seeded ledger would stall its window. The successor therefore tells the two cases apart from its first consumed total:

- **Which totals count.** Only a total carried by a `StreamWindow` whose `ack_seq` is at or above the successor's first sequence. A late grant from the predecessor names an older `ack_seq` and is ignored, so it can't be mistaken for a fresh receiver.
- **A total at or above `M`** comes from a receiver that kept its stream. The seeded ledger stands.
- **A total below `M`** can only come from a fresh receiver, because a kept receiver's total never goes down. The successor rebases once: `tx_bytes_sent -= B` and `max_consumed_seen = total`. From then on its ledger counts only its own bytes, which is what the fresh receiver counts.
- **Keeping that test unambiguous.** Until its first qualifying total arrives, a seeded successor keeps fewer than `M` bytes in flight. A fresh receiver cannot have consumed more than was sent, so its first total is always below `M`. When `M` is at least the window this costs nothing; otherwise it only shortens the successor's first burst.

A successor seeded from a tail with `B = 0` has nothing to reconcile and starts with a fresh ledger. C4 tests both receiver states against a reopen, and a late predecessor grant arriving after the reopen.

**The undrained eager close.** If the predecessor still had unacked reliable descriptors when it was closed, `close_stream_handle` drops its only copies. A receiver that kept its stream then has a reliable hole above a final boundary, and no sequence continuation can fill it. Such a close therefore:

- latches the ID in `send_failed`;
- calls `abandon_stream_send`, so the tick sends the `StreamReset` that means exactly "my send half gave up".

Reopening that ID on this session is refused, typed, as on the leaf. A drained or graceful close (`close_stream_graceful_handle`) never latches.

**Why not a wire lifetime transition.** Continuity fixes the audit's trigger without touching the wire, the leaf, the browser, or the `tests/cross_lang_*` vectors. The leaf already behaves this way, because its `close_stream` (`leaf/src/node.rs:2241-2246`) removes only registry entries and its sequence space carries on.

A fenced wire transition would need an epoch in the header, and the header has no room for one. It would be a protocol design in its own right (decision 7's class). It would also still need the undrained-close latch: a transition cannot make abandoned reliable data deliverable.

**Residual.** `closed_tx` is capped (`MAX_CLOSED_TX_TAILS = 4096`, oldest evicted). A reopen after its tail record was evicted starts at 0, which is today's behaviour. It is reachable only if more than 4096 distinct IDs are closed on one session while the peer still holds the oldest. The record carries nothing for the peer's side, so a peer whose idle-eviction horizon is longer than ours is also outside it. Both cases are documented in the doc comment and counted.

### 5. nRPC credit and supervision (RPC-01/02/07, RPC-03/08 riding along)

These sit above the wire and do not depend on §1–§4.

- **RPC-01.** `DuplexStream` gets `RpcStream`'s auto-grant bookkeeping: `accumulate_auto_grant` and `spawn_grant_publish` (`mesh_rpc.rs:2492-2540`). The window and the pending count live on `DuplexInner`, so `into_split` keeps them.
- **RPC-02.** When `grant_rx` closes, the grant pumps (`mesh_rpc.rs:6906-6912`, `7562-7569`) close `credit_sem`. Send waiters then wake with the call's terminal, not a hang. A terminal latch on the call refuses further sends.
- **RPC-03.** The permit is kept, not forgotten, until publication commits, and is refunded on any pre-publication failure (`mesh_rpc.rs:2834-2841`, `3203-3210`).
- **RPC-07.** The public duplex branch runs under the supervisor the protected branch already uses (`run_stream_call_supervisor`, `cortex/rpc.rs:6131`), in a public mode. One deadline and cancellation lifetime covers both the handler and the pump. On expiry or CANCEL the pump's semaphore is closed and the pump is joined before the terminal is emitted.
- **RPC-08.** Every completion path removes the call's `flow_control` entry, not only CANCEL (`cortex/rpc.rs:8727-8728`).

### 6. Cost: short and allocation-free

The plan rejected a per-stream mutex around the whole send, because it would undo the parallelism `NRPC_SEND_LOOP_BATCHING_PLAN.md` relies on. This design takes a lock only around the **admission computation**. That section has no `await`, no allocation and no syscall: about ten atomic or field operations and two branches. The packet build, the AEAD seal and the socket send all stay outside it.

| Path | Locks today | Locks after |
|---|---|---|
| Reliable `send_on_stream`, *k* packets | reliability ×2 per call (`can_send`, headroom) + ×1 per packet (`on_send`) | ×1 per call (`admit_tx`) + ×1 per packet (`commit`). One lock fewer per call. |
| Reliable publish, the unary nRPC hot path | ×1 (`on_send`) | ×2 (`admit_tx`, `commit`) |
| Fire-and-forget, any producer | none | ×1 per admission (uncontended) |

The lock is the stream's own `reliability` mutex. On the same stream ID it contends only with that stream's receive path, its acks and the retransmit tick, all of which already serialize on it.

The unary nRPC path pays one extra uncontended `parking_lot` lock, roughly 20 ns against a round trip measured in microseconds. That is the number the benchmark budget below has to confirm.

**Fallback if the fire-and-forget path regresses.** This is the fallback the parent plan's Risks section names: fire-and-forget sends stay lock-free, and the per-stream lock is taken only for reliable sends and at the mode change. In this design the fast path works like this:

- An unpromoted stream allocates its sequence from a packed `tx_word` (sequence plus a promoted bit) with one `fetch_add`.
- If the returned word shows the bit set, the stream was promoted concurrently. The sender takes the locked `admit_tx` path, and the sequence it over-allocated is settled as a filler.

Promotion sets the bit under the lock, so the mode change is the only point where the two paths meet.

### Benchmark

There is no existing benchmark of `send_on_stream`. The sends benchmarked today all go through publish:

- **`nrpc_qps`:** unary requests and responses, both of which go through `try_publish_to_peer`.
- **`nrpc_streaming`:** server-streaming chunks through the same path.
- **`nrpc_duplex`:** the duplex credit loop (RPC-01).

The wire-level `reliability` benchmark covers `on_receive` and `on_ack`.

**Baseline:** recorded as `c0-pre` at `18e2a43b7` (the master Phase C started from), with these commands from `net/crates/net`; the results are in [`RELIABLE_SEND_ADMISSION_BENCH.md`](../performance/RELIABLE_SEND_ADMISSION_BENCH.md):

```bash
cargo bench -p net-mesh-sdk --features net,cortex --bench nrpc_qps       -- --save-baseline c0-pre
cargo bench -p net-mesh-sdk --features net,cortex --bench nrpc_streaming -- --save-baseline c0-pre
cargo bench -p net-mesh-sdk --features net,cortex --bench nrpc_duplex    -- --save-baseline c0-pre
cargo bench --features net --bench reliability                           -- --save-baseline c0-pre
```

- **Metric:** Criterion's median time per iteration and its throughput (elements per second): requests per second for `nrpc_qps` (c1/c16/c128 × 32 B/1 KiB/16 KiB) and messages per second for streaming and duplex.
- **Budget for C1–C3:** median regression ≤ 2% on `nrpc_qps` c1/32B, and ≤ 3% elsewhere. Compare with `--baseline c0-pre`.
- **Build cost:** `[profile.bench]` is LTO with `codegen-units = 1` (`Cargo.toml:841`). It shares nothing with the debug target directory, so this is a cold release build of the SDK and the core. Check free disk before running it.

**C1 adds `benches/stream_admission.rs`** (`required-features = ["net"]`). It runs concurrent admissions on one `NetSession` with no socket:

- 1/4/16 threads;
- fire-and-forget versus reliable;
- one versus eight positions.

It reports admissions per second. Its **first commit runs against the old `try_admit_stream_send`** to record `c0-pre`, and the transition lands after it. The results go in `docs/internal/performance/RELIABLE_SEND_ADMISSION_BENCH.md`.

## The slices

These revise the plan's C1–C5. WIRE-03/04 move from C1 to C3, so that C1 is the transition plus the producer it was designed against, and C3 moves the other producers onto it. C5 depends on nothing in C1–C4 and may land at any point after C0.

| Slice | Findings | Change | Proof (fails without the fix) |
|---|---|---|---|
| C1 | **RPC-05, RPC-06, WIRE-05, WIRE-06.** WIRE-14 partial (reservations counted in the congestion check). | `admit_tx`, `TxTicket` (commit and top-down reclaim only), descriptor reservation in `ReliabilityMode`; `send_on_stream` and the fragment group moved onto it. Bench first. | **RPC-05:** a `tests/loom_models.rs` model of the old pattern (`fetch_add` then claim CAS) fails the invariant "boundary = lowest reliable sequence", and the locked pattern passes. A wire-level stress test of `admit_tx` checks the same invariant. **RPC-06:** two concurrent 17-packet admissions on a 32-slot stream; one is refused `DescriptorsFull` and no eviction is counted (`untracked_evictions == 0`). **WIRE-14 (partial):** with one congestion slot left, an 8-packet admission is refused `CongestionFull`; with nothing in flight, a ticket larger than `cwnd` is admitted. **WIRE-05:** a test-only park on `deliver_stream_packet` holds fire-and-forget A mid-call while reliable B promotes; A's next packet is lost via a stream-path drop seam (the counterpart of `publish_test_should_drop`), and every later reliable packet is delivered. **WIRE-06:** the first reliable send is refused by scheduler backpressure after a lost fire-and-forget prefix; the retry carries MODE_BOUNDARY and later packets are delivered. |
| C2 | **WIRE-07, WIRE-08** | `TxTicket` settlement in `Drop`: filler descriptors, real-tail handoff, per-position bytes; the explicit error arms reuse it. | Cancel a send at each await point (`deliver_stream_packet`, `await_credit_or_stall`) with a concurrent later admission holding the next sequence. Every later reliable packet is delivered, credit never exceeds the window, and no reserved position is left without a descriptor or a reclaim. A two-piece group cancelled after its head: the receiver gets the whole event, and `tx_credit_remaining` equals the window minus what is in flight. |
| C3 | **WIRE-01, WIRE-02, WIRE-03, WIRE-04**, and the RPC-06 publish overlap | Publish, `send_to_peer_node`, `send_routed`, both `on_batch`es and the control producers moved onto `admit_tx`; the receiver's ack no longer depends on the window. | **WIRE-03:** lose fire-and-forget publish seq 0, then a reliable publish is delivered. **WIRE-04:** reliable, fire-and-forget, reliable on one channel, the middle one lost; the third is delivered. **WIRE-02:** `default_reliable` batch with one datagram lost; it is retransmitted. **WIRE-01:** `window_bytes = 0` on both ends; data is acked and not retransmitted until retries run out. **RPC-06 overlap:** 129 tiny reliable publishes with no feedback; refused, not evicted. |
| C4 | **WIRE-10, WIRE-11, WIRE-12, RPC-04** | `send_failed`/`recv_failed` latches and `StreamError::Failed`; lifetime carried into `reassemble_rtc_fragments`; `closed_tx` continuity and the undrained-close latch; the terminal notification. | Native mirrors of the leaf witnesses (`send_failed`: `leaf/src/node.rs` tests around `7006`; `StreamFailed`: around `6492`). **WIRE-12:** exhaust retries, the next send is refused typed and a reopen is refused. **WIRE-11:** reliable head acked, tail past `GROUP_TTL`; the consumer is told once, and reverse-direction progress is untouched. **WIRE-10:** a fragment accepted on epoch E with a reopen to E+1 before reassembly; its expiry leaves E+1's receive state intact. **RPC-04:** reliable data delivered, close and reopen on one side, send again; the peer delivers it (today it is acked as a duplicate and not delivered). Run once with a peer that kept its stream and once with a fresh peer (window not stalled, ledger rebased), plus a late predecessor grant after the reopen. Undrained eager close, then reopen, is refused typed. A peer `StreamReset` clears `recv_failed`, and the next send on the ID is delivered. |
| C5 | **RPC-01, RPC-02, RPC-07.** RPC-03 and RPC-08 ride along. | §5 | The audit's window-of-one triggers. **RPC-01:** `stream_window_initial: Some(1)`, two chunks, consume one; the second arrives. **RPC-02:** `request_window_initial: Some(1)`, the server rejects, and a second send returns the terminal. **RPC-07:** a window of 1, two queued responses, no grant; the call ends by its deadline and the pump task is gone. **RPC-08:** after N completed calls, `flow_control_permits` is `None` for each. **RPC-03:** injected first-publish failure, then a retry sends. |

The security-relevant witnesses in this phase (the receive and send latches) run with `--retries 0` and are pinned in `ci.yml`, per working rule 5.

## Decisions for the maintainer

1. **Decision 8 (RPC-04): continuity with a latch on undrained close.** Recommended above. The cost is a behaviour change: reopening an ID whose predecessor was closed eagerly with unacknowledged reliable data now fails with `StreamError::Failed` until the session is replaced. Today it silently loses data.
   - **Alternative:** keep the predecessor's unacked descriptors retransmitting from the `closed_tx` record, so the close completes delivery instead of latching. It is kinder, but it makes the tick walk closed records, and it changes what "eager close" means.
2. **The native terminal notification (WIRE-11/12).** There is no failure channel on `StreamInboundEvent` (`mesh.rs:2115-2122`) or on the shard queue.
   - **Proposal:** a `StreamTerminal { from_node, stream_id, reason }` sink, registered beside `register_stream_inbound`. By the AGENTS.md "binding surface lands in `net-mesh-sdk` first" rule, the SDK method comes in the same slice and the bindings forward to it.
   - **Needs sign-off:** the name and shape.
3. **Fillers.** A cancelled send whose sequence cannot be reclaimed is delivered as an *empty* packet, not as its data. The other choice, registering the real data, turns a cancelled send into a late delivery, which a caller who retries would see twice. **Recommendation:** fillers, as designed.
4. **Batch producers stay credit-free.** WIRE-02's producers get descriptors and boundaries but `CreditMode::Unconditional` bytes, which preserves their current non-backpressured behaviour. Putting them under the byte window would be a separate behaviour change.

## Risks

- **The hot-path budget.** If `nrpc_qps` regresses beyond the budget, C1 adopts the fire-and-forget fast path from §6 before C3 moves publish. If the reliable path is the one that regresses, the extra `commit` lock can be folded into `register_reserved` without a second lookup, because the ticket already holds the stream epoch.
- **Fillers reach every receiver.** A zero-event data packet must be accepted, acknowledged, charged and delivered as nothing, by the native receiver, the leaf and the browser. C2 starts by testing all three before it relies on fillers. If any receiver mishandles it, C2 stops and records the result.
- **The `closed_tx` bound and asymmetric idle horizons.** These are the residual in §4. They are counted, so a deployment that hits them is visible.
- **Behaviour changes:** a typed refusal after a send-half failure, reopen refused after an undrained eager close, `DescriptorsFull` refusals on paths that used to evict silently, and acks now emitted with a zero window. Each goes in the release notes for the phase.
- **Line drift.** `mesh.rs` is 73k lines and moves daily. Each slice re-checks its rows of the table above first (working rule 1).

## Not in scope

- **A wire-level stream lifetime transition** and the "receive half ended, fail your send half" frame that R4-6 says does not exist. Both are protocol designs (decision 7's class).
- **WIRE-13** (scheduler weights) and **WIRE-14's** per-packet congestion pacing beyond counting reservations.
- **The leaf.** It is single-owner and already has the transitions this design copies.
- **Moving the bindings onto `net_sdk::Mesh`** (RUST_SDK_GAPS R2).
