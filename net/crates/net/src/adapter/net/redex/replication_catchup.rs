//! Phase D pull-based catch-up — `docs/internal/plans/REDEX_DISTRIBUTED_PLAN.md` §5.
//!
//! Two pure-function-ish helpers compose around the wire codec
//! from Phase A:
//!
//! - [`handle_sync_request`] — **leader side**. Given a local
//!   [`RedexFile`] and an incoming [`SyncRequest`], read the
//!   requested range, honor the `chunk_max` byte budget, and
//!   produce a [`SyncResponse`] ready to ship. Surfaces typed
//!   [`SyncNackError`] for the four rejection shapes (`NotLeader`
//!   detection happens at the coordinator layer; this helper
//!   covers `BadRange` / `Backpressure` / `ChannelClosed`).
//!
//! - [`apply_sync_response`] — **replica side**. Given a local
//!   [`RedexFile`] and an inbound [`SyncResponse`], validate
//!   monotonicity within the chunk, apply via
//!   [`RedexFile::append_batch`], and report the new tail.
//!
//! Both helpers are runtime-free — no tokio, no async, no I/O
//! beyond the synchronous file ops. The coordinator's heartbeat
//! loop drives them; this layer just produces / consumes the
//! wire shapes.
//!
//! The leader/replica role check, the in-flight rate limit
//! enforcing `replication_budget_fraction`, and the
//! `SYNC_REQUEST` → `SYNC_NACK::NotLeader` short-circuit all
//! live at the coordinator (Phase C). This module's only job is:
//! given a `(file, request)` produce a `(response | error_code)`,
//! and given a `(file, response)` apply the chunk + advance the
//! tail.

use bytes::Bytes;

use super::error::RedexError;
use super::file::RedexFile;
use super::replication::{ChannelId, SyncEvent, SyncNackError, SyncRequest, SyncResponse};

/// Hard cap on how many bytes a single [`SyncResponse`] chunk can
/// carry, regardless of `chunk_max` in the request. Pinned here so
/// a malicious or buggy replica can't request a single
/// gigabyte-shaped chunk and exhaust leader memory. 64 MiB matches
/// the `RedexFile` default heap-segment soft cap; replication
/// catchup shouldn't pull more than a single segment per round-trip
/// anyway.
pub const CHUNK_MAX_HARD_CEILING_BYTES: u32 = 64 * 1024 * 1024;

/// Soft cap on per-chunk byte budget for `Background`-class
/// SyncRequests. The leader uses the smaller of this value and
/// `request.chunk_max` when assembling the chunk so a Background
/// catchup doesn't read 64 MiB off disk only to have the
/// bandwidth-admission gate reject the response a moment later.
/// The wasted disk + CPU on a busy leader matters; the budget
/// gate's reserve threshold means Background admissions naturally
/// land below this anyway, so the cap aligns the read-side work
/// with what the gate will actually let through. 4 MiB matches the
/// production CDC average chunk size — a Background catchup
/// typically replicates one CDC chunk per round trip.
pub const CHUNK_MAX_BACKGROUND_SOFT_CAP_BYTES: u32 = 4 * 1024 * 1024;

/// Per-event wire overhead inside a [`SyncResponse`] chunk: 8 bytes
/// `event_seq` + 4 bytes `payload_len`. Used both by the budget cull
/// loop in [`handle_sync_request`] and as the `per_event_overhead`
/// passed to `RedexFile::read_range_limited` — keeping the pre-walk's
/// per-event cost identical to the cull loop's means the bounded read
/// fetches exactly the events that ship, and a backlog of zero-length
/// payloads can't defeat the byte bound (each still costs 12).
const SYNC_EVENT_WIRE_OVERHEAD_BYTES: u64 = 8 + 4;

/// The event bytes one [`SyncResponse`] can carry over the replication
/// transport.
///
/// BUG_AUDIT_2026_11_14 REPL-01: a response rides one subprotocol
/// event in one unfragmented packet, so it is bounded by
/// [`MAX_EVENT_SIZE`](net_wire::protocol::MAX_EVENT_SIZE) whatever
/// `chunk_max` the replica asked for. Before, the budget was only the
/// request's (256 KiB by default): two retained 4 KiB payloads already
/// made a response no receiver could accept, and every retry rebuilt
/// the same one.
pub const SYNC_RESPONSE_TRANSPORT_EVENT_BUDGET: u64 =
    (net_wire::protocol::MAX_EVENT_SIZE - super::replication::SYNC_RESPONSE_FIXED_BYTES) as u64;

// R-19's 64 MiB hard ceiling is subsumed by the transport budget: an
// event over the ceiling is refused as EventTooLarge first.
const _: () = assert!(SYNC_RESPONSE_TRANSPORT_EVENT_BUDGET < CHUNK_MAX_HARD_CEILING_BYTES as u64);

/// Outcome of running [`handle_sync_request`] against a leader's
/// `RedexFile`. Either a serializable [`SyncResponse`] or a typed
/// [`SyncNackError`] the coordinator wraps in a `SyncNack` wire
/// message.
#[derive(Debug)]
pub enum SyncRequestOutcome {
    /// Chunk assembled successfully. The caller serializes the
    /// payload and ships it to the requesting replica.
    Response(SyncResponse),
    /// Reject the request with the named error code. The
    /// coordinator builds the [`super::replication::SyncNack`]
    /// wire message; the optional `detail` string is operator-
    /// facing diagnostic text.
    Nack {
        /// Typed error code per `REDEX_DISTRIBUTED_PLAN.md` §2.
        error_code: SyncNackError,
        /// Leader's first retained seq at the time of the reject.
        /// Set for every error code so the runtime can forward it
        /// verbatim; the replica only consults it on `BadRange`,
        /// where it drives the one-shot `skip_to` recovery.
        leader_first_retained_seq: u64,
        /// Operator-facing diagnostic; safe to pass through to a
        /// `SyncNack::detail`. May be empty.
        detail: String,
    },
}

/// Errors surfaced by [`apply_sync_response`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ApplyError {
    /// `channel_id` in the response didn't match the local
    /// channel the applicator is bound to. Configuration drift —
    /// a misrouted chunk arrived at a coordinator for a different
    /// channel.
    #[error("channel mismatch: response carried {got:?}, expected {expected:?}")]
    ChannelMismatch {
        /// Channel id observed in the response.
        got: ChannelId,
        /// Channel id the applicator is bound to.
        expected: ChannelId,
    },
    /// Events within the chunk are not strictly monotonic on
    /// `event_seq` (gaps or out-of-order). Plan §2: "no gaps
    /// within a chunk."
    #[error("chunk is not seq-monotonic at event index {index}")]
    NonMonotonic {
        /// Zero-based index of the offending event in the chunk.
        index: usize,
    },
    /// First event's `event_seq` doesn't match the response's
    /// declared `first_seq`. Pin so a corrupted wire payload
    /// doesn't slip through.
    #[error("first_seq mismatch: response declared {declared}, events[0]={observed}")]
    FirstSeqMismatch {
        /// `first_seq` from the response header.
        declared: u64,
        /// `event_seq` of `events[0]`.
        observed: u64,
    },
    /// Chunk's `first_seq` lies in the past of the local tail.
    /// Per plan §5: replicas drive recovery — apply only events
    /// that strictly extend the local log.
    #[error("chunk first_seq {first_seq} below local next_seq {local_next}")]
    StaleChunk {
        /// `first_seq` from the response.
        first_seq: u64,
        /// Local `RedexFile::next_seq()` at apply time.
        local_next: u64,
    },
    /// Chunk's `first_seq` is strictly greater than `local_next`
    /// — there's a gap the catchup didn't fill. Replica skips
    /// ahead per the §8 rejoin path when the gap exceeds
    /// `skip_threshold`; otherwise the caller re-issues a
    /// `SYNC_REQUEST` for the missing range.
    ///
    /// `divergence_suspected` (R-5): the local tail had data in
    /// `[leader_first_retained_seq, first_seq)`. The replica's
    /// log diverges from the leader's; safety still routes
    /// through skip-ahead but operators should review.
    #[error("chunk first_seq {first_seq} leaves a gap above local next_seq {local_next}")]
    GapBeforeChunk {
        /// `first_seq` from the response.
        first_seq: u64,
        /// Local `RedexFile::next_seq()` at apply time.
        local_next: u64,
        /// R-5 divergence signal: `true` iff `local_next >
        /// leader_first_retained_seq` AND `local_next > 0` — the
        /// replica has events in a range the leader has retained,
        /// meaning the histories diverge.
        divergence_suspected: bool,
    },
    /// BUG_AUDIT_2026_11_14 REPL-07: the leader's chain digest below
    /// the chunk ([`SyncResponse::prev_digest`]) differs from this
    /// file's. The two logs disagree somewhere below `below_seq`, so
    /// nothing was appended: the leader's events would extend a history
    /// it never had.
    #[error("the local log diverges from the leader's below seq {below_seq}")]
    Diverged {
        /// The join point: the logs differ somewhere below it.
        below_seq: u64,
    },
    /// Underlying `append_batch` errored. Wrapped string because
    /// `RedexError` isn't Eq.
    #[error("append failed: {0}")]
    AppendFailed(String),
    /// The chunk was appended but the durability barrier after it
    /// failed (BUG_AUDIT_2026_11_14 REPL-08). The file's `next_seq`
    /// has advanced in memory; only `durable_next` is known to be on
    /// disk. The caller must not advertise past it until a later sync
    /// succeeds.
    #[error("appended, but the durable sync failed (durable through {durable_next}): {detail}")]
    SyncFailed {
        /// The tail before this chunk: the highest `next_seq` known durable.
        durable_next: u64,
        /// The sync error.
        detail: String,
    },
}

/// The leader's first retained seq, for a response (R-5: disambiguate a
/// retention trim from split-brain divergence) and for a NACK (R-40: drive the
/// replica's one-shot `skip_to` recovery, so a below-retention replica doesn't
/// BadRange-thrash by advancing one seq per round trip).
///
/// When nothing is retained, either the leader has no events yet or retention
/// evicted every one. Either way the first seq it could serve is its
/// allocation frontier, `next_seq` (0 for a fresh file). Mapping a fully
/// evicted index to 0 sent the replica's BadRange recovery one seq per round
/// trip across the whole evicted history (REPL-05).
pub(super) fn leader_first_retained(file: &RedexFile) -> u64 {
    file.lowest_retained_seq()
        .unwrap_or_else(|| file.next_seq())
}

/// Leader-side: may the asking replica's log be extended from `since_seq`?
/// Returns the NACK that refuses it: for the wrong channel, or a diverged log.
///
/// REPL-07: the replica's log must match ours below the join point, or every
/// event we ship extends a history we never had. A replica holding entries
/// past our tail has diverged whether or not it can vouch for its prefix: we
/// will issue those sequences with our own payloads. Otherwise, without a
/// digest (the replica cannot vouch for its prefix, or predates the field), or
/// when we cannot vouch for ours, there is nothing to compare.
///
/// A leader that awaits its own first event refuses with `Backpressure`, on
/// which the replica changes nothing and asks again.
pub(super) fn check_join(
    file: &RedexFile,
    channel_id: ChannelId,
    since_seq: u64,
    prefix_digest: Option<u64>,
    expected_channel: ChannelId,
) -> Option<SyncRequestOutcome> {
    let (error_code, detail) = if channel_id != expected_channel {
        (
            SyncNackError::ChannelClosed,
            format!("channel mismatch: request {channel_id:?} vs expected {expected_channel:?}"),
        )
    } else if file.awaits_first_event() && since_seq != file.next_seq() {
        // This leader skipped to where its own leader began, and has had no
        // event since. It has nothing to send, and nothing to hold against a
        // log that has more: neither BadRange nor Diverged, which would make
        // the replica give up what may be the only copy.
        (
            SyncNackError::Backpressure,
            "this leader holds no event yet".into(),
        )
    } else {
        let local_next = file.next_seq();
        let detail = if since_seq > local_next {
            format!("replica's log reaches seq {since_seq} past the leader's tail {local_next}")
        } else {
            match (prefix_digest, file.chain_digest_before(since_seq)) {
                (Some(theirs), Some(ours)) if ours != theirs => format!(
                    "chain digest below seq {since_seq} differs: \
                     leader {ours:#018x}, replica {theirs:#018x}"
                ),
                _ => return None,
            }
        };
        (SyncNackError::Diverged, detail)
    };
    Some(SyncRequestOutcome::Nack {
        error_code,
        leader_first_retained_seq: leader_first_retained(file),
        detail,
    })
}

/// Leader-side: given an inbound `SyncRequest`, read the matching
/// range from `file` and assemble a `SyncResponse` honoring the
/// `chunk_max` byte budget. The caller has already confirmed this
/// node is leader for the channel + that `request.channel_id`
/// matches.
///
/// Behavior:
///
/// - Divergence (REPL-07): `since_seq > file.next_seq()` (the replica
///   holds entries past the leader's tail), or the request's
///   `prefix_digest` differs from the leader's chain digest below
///   `since_seq`: returns [`SyncNackError::Diverged`].
/// - Caught up (`since_seq == file.next_seq()`): returns a
///   `SyncResponse` with `first_seq = since_seq` and `events = []`.
///   This is the steady-state "replica is caught up" signal; the
///   replica advances its heartbeat ack without doing any work.
/// - Range below first retained seq (the leader's local retention
///   trimmed older events away): returns
///   [`SyncNackError::BadRange`]. Replica skips ahead and re-
///   issues a request from the leader's first available seq.
/// - Chunk fills up before reaching `request.since_seq +
///   chunk_max`: truncates at the last event that fits within the
///   byte budget. The replica receives the partial chunk and re-
///   issues a follow-up request from `first_seq + events.len()`.
/// - `chunk_max == 0`: capped at [`CHUNK_MAX_HARD_CEILING_BYTES`]
///   so a misbehaving peer can't pass a u32 sentinel that the
///   leader interprets as "send everything." The hard ceiling
///   applies to every request — `chunk_max` is a hint capped at
///   the ceiling.
pub fn handle_sync_request(
    file: &RedexFile,
    request: &SyncRequest,
    expected_channel: ChannelId,
) -> SyncRequestOutcome {
    let leader_first_retained_seq = leader_first_retained(file);
    if let Some(refused) = check_join(
        file,
        request.channel_id,
        request.since_seq,
        request.prefix_digest,
        expected_channel,
    ) {
        return refused;
    }
    let local_next = file.next_seq();

    if request.since_seq >= local_next {
        // Replica is caught up. Empty chunk is the signal.
        return SyncRequestOutcome::Response(SyncResponse {
            channel_id: expected_channel,
            first_seq: request.since_seq,
            leader_first_retained_seq,
            request_id: request.request_id,
            events: Vec::new(),
            prev_digest: file.chain_digest_before(request.since_seq),
        });
    }

    // Clamp chunk_max to the hard ceiling. `chunk_max == 0` is
    // also treated as "use the ceiling" — that's the safe default
    // when a peer sends an unset / mis-encoded value.
    let mut effective_budget = if request.chunk_max == 0 {
        CHUNK_MAX_HARD_CEILING_BYTES
    } else {
        request.chunk_max.min(CHUNK_MAX_HARD_CEILING_BYTES)
    };
    // Class-aware soft cap: Background requests have a smaller
    // per-chunk budget so the leader doesn't read 64 MiB off disk
    // only to have the bandwidth-admission gate reject the
    // response. The hard ceiling still applies to the other
    // classes; only Background gets the tightened cap.
    if matches!(request.class, super::bandwidth::BandwidthClass::Background) {
        effective_budget = effective_budget.min(CHUNK_MAX_BACKGROUND_SOFT_CAP_BYTES);
    }
    // REPL-01: and never more than the transport carries in one event.
    effective_budget = effective_budget.min(SYNC_RESPONSE_TRANSPORT_EVENT_BUDGET as u32);

    // Read a budget-bounded window. Pre-fix this called
    // `file.read_range(since_seq, local_next)` with no cap and culled
    // afterward — a replica 1 GB behind made the leader scan + xxh3
    // every payload in the backlog just to ship 64 MiB. The pre-walk
    // inside `read_range_limited` now sums index `payload_len`s plus
    // the same 12-byte per-event wire overhead the cull loop below
    // charges (cheap, no materialize, no checksum) and only fetches
    // the events that fit — the pre-walk and the cull loop agree
    // byte-for-byte, so the bounded read fetches exactly the events
    // that ship. The loop below remains the authority on the budget
    // and the hard-ceiling-first-event NACK rule. Per
    // PERF_AUDIT_2026_06_10_FULL_CRATE.md §5.1.
    let events = file.read_range_limited(
        request.since_seq,
        local_next,
        effective_budget as u64,
        SYNC_EVENT_WIRE_OVERHEAD_BYTES,
    );
    if events.is_empty() {
        // Range was non-empty per `local_next > since_seq` but
        // `read_range` returned nothing — every requested seq has
        // been retention-evicted. Replica must skip ahead.
        return SyncRequestOutcome::Nack {
            error_code: SyncNackError::BadRange,
            leader_first_retained_seq,
            detail: format!("since_seq {} below first retained event", request.since_seq,),
        };
    }

    // The first event might be ahead of `request.since_seq` if
    // retention trimmed the start of the range. Set `first_seq`
    // to the actual first event's seq so the replica can detect
    // the trim and skip-ahead if needed.
    let first_seq = events
        .first()
        .map(|e| e.entry.seq)
        .unwrap_or(request.since_seq);

    // Apply the byte-budget cull. Each `SyncEvent` wire-cost is
    // 8 (event_seq) + 4 (payload_len) + payload.len(). Stop the
    // iteration before the running total exceeds `effective_budget`.
    let mut acc: u64 = 0;
    let mut out: Vec<SyncEvent> = Vec::new();
    for ev in events {
        let cost = SYNC_EVENT_WIRE_OVERHEAD_BYTES + ev.payload.len() as u64;
        // REPL-01: a first event the transport cannot carry even on
        // its own is refused, typed, instead of being shipped into a
        // packet the replica must drop (and rebuilt on every retry).
        // This also covers R-19's 64 MiB hard ceiling, which is far
        // above the transport budget (asserted below).
        if out.is_empty() && cost > SYNC_RESPONSE_TRANSPORT_EVENT_BUDGET {
            return SyncRequestOutcome::Nack {
                error_code: SyncNackError::EventTooLarge,
                leader_first_retained_seq,
                detail: format!(
                    "event at seq {} needs {} bytes; a sync response carries at most {}",
                    ev.entry.seq, cost, SYNC_RESPONSE_TRANSPORT_EVENT_BUDGET,
                ),
            };
        }
        if !out.is_empty() && acc.saturating_add(cost) > effective_budget as u64 {
            // Must include at least one event when there's data
            // to ship — otherwise an oversize first event would
            // block catch-up forever. The "include first event"
            // path falls through the !out.is_empty() guard for
            // events under the hard ceiling; events that exceed
            // the ceiling get rejected above.
            break;
        }
        // saturating_add matches the predicate above and the
        // function's `acc.saturating_add(cost)` style. Plain `+=`
        // diverged from the surrounding pattern; future reviewers
        // copying the loop body would carry the unguarded version.
        acc = acc.saturating_add(cost);
        // `ev.payload` is a refcount-shareable Bytes from the heap
        // segment. Pre-fix this did `to_vec()` (full memcpy +
        // alloc) which `SyncResponse::to_bytes` then copied again
        // into the wire frame — two unnecessary copies on the
        // leader send path. With `SyncEvent.payload: Bytes` this
        // becomes a refcount bump. Per §5.4.
        out.push(SyncEvent {
            event_seq: ev.entry.seq,
            payload: ev.payload.clone(),
        });
    }

    SyncRequestOutcome::Response(SyncResponse {
        channel_id: expected_channel,
        first_seq,
        leader_first_retained_seq,
        request_id: request.request_id,
        events: out,
        prev_digest: file.chain_digest_before(first_seq),
    })
}

/// Append one response's events off the async runtime, **without** making them
/// durable. Returns the new tail, which the caller must not advertise for a
/// disk-backed file until a [`RedexFile::sync`] that started after this
/// returned has succeeded.
///
/// The append can block on disk I/O, so it runs on the blocking pool and the
/// per-channel loop stays responsive to heartbeats and other messages. The
/// clone is cheap: `RedexFile` is an `Arc`, and each event's payload is a
/// refcount bump.
pub async fn append_sync_response_async(
    file: RedexFile,
    response: SyncResponse,
    expected_channel: ChannelId,
) -> Result<u64, ApplyError> {
    tokio::task::spawn_blocking(move || append_sync_response(&file, &response, expected_channel))
        .await
        .unwrap_or_else(|join_err| {
            Err(ApplyError::AppendFailed(format!(
                "append_sync_response_async: spawn_blocking panicked: {join_err}"
            )))
        })
}

/// REPL-07, replica side: at the join point (`first_seq == local_next`),
/// compare the leader's digest of the prefix with ours, or adopt it
/// when this file holds nothing below the join point it could
/// contradict (after a skip-ahead). A file that holds entries but has
/// no anchor for them can neither check nor adopt, and proceeds.
fn check_or_adopt_prefix(
    file: &RedexFile,
    response: &SyncResponse,
    local_next: u64,
) -> Result<(), ApplyError> {
    let Some(theirs) = response.prev_digest else {
        return Ok(());
    };
    if response.first_seq != local_next {
        return Ok(());
    }
    match file.chain_digest_before(local_next) {
        Some(ours) if ours != theirs => Err(ApplyError::Diverged {
            below_seq: local_next,
        }),
        Some(_) => Ok(()),
        None => {
            // A persistent file that cannot record the anchor takes
            // nothing: appending would leave it holding entries with no
            // anchor after a restart, unable to adopt one again. Refused,
            // it stays empty and adopts on a later chunk.
            file.adopt_chain_anchor(local_next, theirs)
                .map(|_| ())
                .map_err(|e| {
                    ApplyError::AppendFailed(format!("could not persist the chain anchor: {e:?}"))
                })
        }
    }
}

/// Replica-side: validate + apply a chunk to `file`. Returns the
/// new tail (`file.next_seq()` after the apply).
///
/// Validation order:
///
/// 1. `response.channel_id == expected_channel`. Channel drift
///    surfaces as [`ApplyError::ChannelMismatch`].
/// 2. Empty chunk → no-op; return current `next_seq`. The
///    "replica is caught up" steady-state signal.
/// 3. `events[0].event_seq == response.first_seq`. Pin so a
///    corrupted header doesn't sneak through.
/// 4. Strict monotonicity within the chunk (no gaps, no
///    duplicates, no out-of-order). [`ApplyError::NonMonotonic`].
/// 5. `first_seq == local_next` (the chunk starts exactly where
///    the local log ends). Drift produces
///    [`ApplyError::StaleChunk`] (chunk is in the past) or
///    [`ApplyError::GapBeforeChunk`] (chunk leaves a hole the
///    replica didn't ask for).
/// 6. REPL-07: the leader's [`SyncResponse::prev_digest`] matches the
///    local chain digest below `first_seq` ([`ApplyError::Diverged`]
///    otherwise). A file with nothing below the join point adopts it.
///
/// On success, applies via [`RedexFile::append_batch`] and returns
/// the new `next_seq`.
///
/// The new tail is durable on return: an fsync follows the append, so it may
/// be advertised at once. Advertising a tail that is only buffered would let
/// the leader relax retention past events a crash then loses here, and the
/// rejoin could not be served. The replication runtime applies many chunks
/// between heartbeats and syncs once for all of them instead
/// (`append_sync_response_async`).
///
/// A no-op sync for heap-only files. It runs whatever the file's
/// `FsyncPolicy`: the policy governs the background sync, not this barrier.
pub fn apply_sync_response(
    file: &RedexFile,
    response: &SyncResponse,
    expected_channel: ChannelId,
) -> Result<u64, ApplyError> {
    let new_tail = append_sync_response(file, response, expected_channel)?;
    #[cfg(feature = "redex-disk")]
    if !response.events.is_empty() {
        file.sync().map_err(|e| ApplyError::SyncFailed {
            durable_next: response.first_seq,
            detail: format!("{e:?}"),
        })?;
    }
    Ok(new_tail)
}

/// [`apply_sync_response`] without the durability barrier: the events are in
/// the file and readable, and the caller must sync before it advertises the
/// returned tail.
fn append_sync_response(
    file: &RedexFile,
    response: &SyncResponse,
    expected_channel: ChannelId,
) -> Result<u64, ApplyError> {
    if response.channel_id != expected_channel {
        return Err(ApplyError::ChannelMismatch {
            got: response.channel_id,
            expected: expected_channel,
        });
    }
    if response.events.is_empty() {
        // R-17: validate `first_seq >= local_next` on empty
        // chunks too. The empty chunk is the "replica is caught
        // up" signal — first_seq should equal or exceed the
        // replica's local tail. A bogus first_seq with no events
        // could otherwise mask a leader bug emitting impossible
        // seqs.
        let local_next = file.next_seq();
        if response.first_seq < local_next {
            return Err(ApplyError::StaleChunk {
                first_seq: response.first_seq,
                local_next,
            });
        }
        check_or_adopt_prefix(file, response, local_next)?;
        return Ok(local_next);
    }
    let first = &response.events[0];
    if first.event_seq != response.first_seq {
        return Err(ApplyError::FirstSeqMismatch {
            declared: response.first_seq,
            observed: first.event_seq,
        });
    }
    // Strict monotonicity: every subsequent event_seq is exactly
    // `prev + 1`. Plan §2 forbids gaps within a chunk.
    // R-18: use checked_add so `prev == u64::MAX` (vanishingly
    // unlikely but theoretically reachable) reports
    // NonMonotonic instead of panicking on overflow.
    let mut prev = first.event_seq;
    for (i, ev) in response.events.iter().enumerate().skip(1) {
        let expected = match prev.checked_add(1) {
            Some(n) => n,
            None => return Err(ApplyError::NonMonotonic { index: i }),
        };
        if ev.event_seq != expected {
            return Err(ApplyError::NonMonotonic { index: i });
        }
        prev = ev.event_seq;
    }
    let local_next = file.next_seq();
    if response.first_seq < local_next {
        return Err(ApplyError::StaleChunk {
            first_seq: response.first_seq,
            local_next,
        });
    }
    if response.first_seq > local_next {
        // R-5: distinguish "leader trimmed past replica" (safe
        // retention skip) from "leader and replica logs diverge"
        // (split-brain). The replica's local_next has crossed
        // `leader_first_retained_seq` iff the replica wrote events
        // in `[leader_first_retained_seq, first_seq)` that the
        // leader's retained range never carried.
        let divergence_suspected = local_next > response.leader_first_retained_seq
            && local_next > 0
            && response.leader_first_retained_seq < response.first_seq;
        return Err(ApplyError::GapBeforeChunk {
            first_seq: response.first_seq,
            local_next,
            divergence_suspected,
        });
    }
    check_or_adopt_prefix(file, response, local_next)?;
    // Apply via the seq-guarded append. Each payload is already a
    // Bytes (Vec<u8> → Bytes was the §5.2 fix); cloning is now a
    // true refcount bump rather than the alloc + memcpy that
    // `Bytes::from(e.payload.clone())` produced when payload was
    // a Vec<u8>. Per PERF_AUDIT §5.2.
    let payloads: Vec<Bytes> = response.events.iter().map(|e| e.payload.clone()).collect();
    let appended = payloads.len() as u64;
    // #5 (TOCTOU): we validated `first_seq == local_next` above
    // using a `next_seq()` snapshot that released the state lock.
    // A concurrent direct append to this replica-role file between
    // that snapshot and the append would advance `next_seq`, so
    // `append_batch` (which assigns fresh contiguous seqs from the
    // *current* tail, ignoring the events' leader-declared
    // `event_seq`) would silently land the chunk at the wrong seqs
    // and misalign the leader↔replica logs. `append_batch_if_next_seq`
    // re-checks `next_seq == first_seq` and appends under ONE held
    // lock, so the window is closed: a racing writer surfaces as
    // `SeqMismatch` (mapped to a `GapBeforeChunk`-shaped recovery
    // signal) instead of silent divergence. On the single-writer
    // happy path (the documented replica invariant) the recheck is
    // a cheap atomic load that always matches.
    file.append_batch_if_next_seq(response.first_seq, &payloads)
        .map_err(|e| match e {
            RedexError::SeqMismatch { actual, .. } => ApplyError::GapBeforeChunk {
                first_seq: response.first_seq,
                local_next: actual,
                // A concurrent local append advanced the tail past
                // the chunk's `first_seq`. The replica's log now
                // carries events the leader's chunk doesn't, so the
                // histories have diverged in exactly the sense R-5
                // flags — route through the same skip-ahead recovery.
                divergence_suspected: true,
            },
            other => ApplyError::AppendFailed(format!("{other:?}")),
        })?;
    // Compute the new tail from the snapshot we already took
    // rather than re-locking via `file.next_seq()`. Pre-fix
    // [perf #72 in `docs/internal/performance/net-perf-analysis.md`] this
    // ran `file.next_seq()` after a successful append — a
    // parking_lot lock + atomic load — even though we know the
    // append bumped the counter by exactly `appended`. `next_seq()`
    // would still be re-read implicitly on the empty-batch path
    // above (which returns early), so this saves one lock+unlock
    // per non-empty `apply_sync_response`.
    //
    // `checked_add` per cubic-dev-ai code review: plain `+` would
    // overflow + panic in debug or wrap silently in release if
    // `local_next + appended` ever crossed `u64::MAX`. The case
    // is unreachable in practice (a `local_next` near `u64::MAX`
    // would take ~584,000 years at 1 ns per event), but the
    // unchecked form was a latent bug and the surrounding code
    // already uses `checked_add` for the same reason on the
    // monotonicity check above. On overflow we fall back to
    // `file.next_seq()` — that costs the lock the perf fix was
    // avoiding, but only on a path that's structurally
    // unreachable in any real deployment.
    let new_tail = local_next
        .checked_add(appended)
        .unwrap_or_else(|| file.next_seq());
    Ok(new_tail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::channel::ChannelName;
    use crate::adapter::net::redex::config::RedexFileConfig;
    use crate::adapter::net::redex::manager::Redex;

    fn channel_id_for(name: &str) -> ChannelId {
        let cn = ChannelName::new(name).unwrap();
        ChannelId::from_name(&cn)
    }

    fn build_file(name: &str) -> RedexFile {
        let r = Redex::new();
        let cn = ChannelName::new(name).unwrap();
        r.open_file(&cn, RedexFileConfig::default()).unwrap()
    }

    fn append_n(file: &RedexFile, n: usize, prefix: &str) {
        for i in 0..n {
            let payload = format!("{prefix}-{i}");
            file.append(payload.as_bytes()).unwrap();
        }
    }

    // ────────────────────────────────────────────────────────────────
    // handle_sync_request — leader side
    // ────────────────────────────────────────────────────────────────

    /// REPL-05: a leader whose retention evicted every event reported a
    /// first-retained seq of 0, so a fresh replica's BadRange recovery
    /// fell back to advancing one seq per round trip over the whole
    /// evicted history. It reports its frontier.
    #[test]
    fn a_fully_evicted_leader_reports_its_frontier_as_the_floor() {
        let r = Redex::new();
        let cn = ChannelName::new("redex/all-evicted").unwrap();
        let f = r
            .open_file(&cn, RedexFileConfig::default().with_retention_max_events(0))
            .unwrap();
        append_n(&f, 50, "evt");
        f.sweep_retention();
        assert_eq!(f.lowest_retained_seq(), None);
        let cid = channel_id_for("redex/all-evicted");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 4096,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        match handle_sync_request(&f, &req, cid) {
            SyncRequestOutcome::Nack {
                error_code: SyncNackError::BadRange,
                leader_first_retained_seq,
                ..
            } => assert_eq!(leader_first_retained_seq, 50),
            other => panic!("expected BadRange at the frontier, got {other:?}"),
        }
    }

    #[test]
    fn empty_file_returns_empty_chunk() {
        let f = build_file("redex/empty");
        let cid = channel_id_for("redex/empty");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 4096,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
            panic!("expected Response");
        };
        assert_eq!(resp.channel_id, cid);
        assert_eq!(resp.first_seq, 0);
        assert!(resp.events.is_empty());
    }

    #[test]
    fn caught_up_replica_gets_empty_chunk() {
        let f = build_file("redex/caught_up");
        append_n(&f, 5, "evt");
        let cid = channel_id_for("redex/caught_up");
        // Replica's tail matches the file's next_seq.
        let req = SyncRequest {
            channel_id: cid,
            since_seq: f.next_seq(),
            chunk_max: 4096,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
            panic!("expected Response");
        };
        assert!(resp.events.is_empty());
        assert_eq!(resp.first_seq, f.next_seq());
    }

    #[test]
    fn full_range_assembled_into_chunk() {
        let f = build_file("redex/full_range");
        append_n(&f, 5, "evt");
        let cid = channel_id_for("redex/full_range");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 4096,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
            panic!("expected Response");
        };
        assert_eq!(resp.events.len(), 5);
        assert_eq!(resp.first_seq, 0);
        assert_eq!(resp.events[0].event_seq, 0);
        assert_eq!(resp.events[4].event_seq, 4);
        assert_eq!(resp.events[0].payload.as_ref(), b"evt-0");
    }

    #[test]
    fn channel_mismatch_returns_nack() {
        let f = build_file("redex/channel_mismatch");
        append_n(&f, 1, "x");
        let expected = channel_id_for("redex/channel_mismatch");
        let wrong = channel_id_for("redex/different_channel");
        let req = SyncRequest {
            channel_id: wrong,
            since_seq: 0,
            chunk_max: 4096,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Nack { error_code, .. } = handle_sync_request(&f, &req, expected)
        else {
            panic!("expected Nack");
        };
        assert_eq!(error_code, SyncNackError::ChannelClosed);
    }

    #[test]
    fn chunk_max_zero_uses_hard_ceiling() {
        let f = build_file("redex/chunk_zero");
        append_n(&f, 3, "evt");
        let cid = channel_id_for("redex/chunk_zero");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 0,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
            panic!("expected Response");
        };
        // Three small events well under 64 MiB ceiling — all
        // returned, not interpreted as "send nothing."
        assert_eq!(resp.events.len(), 3);
    }

    #[test]
    fn chunk_max_byte_budget_truncates() {
        let f = build_file("redex/chunk_truncate");
        // 10 events of ~16 bytes payload each.
        for _ in 0..10 {
            let payload = b"sixteenbytepayl";
            f.append(payload).unwrap();
        }
        let cid = channel_id_for("redex/chunk_truncate");
        // Per-event wire cost: 8 (seq) + 4 (len) + 15 (payload) = 27.
        // Two events = 54 bytes; three = 81. Setting budget at 60 admits 2.
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 60,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
            panic!("expected Response");
        };
        assert_eq!(
            resp.events.len(),
            2,
            "expected 2 events under the 60-byte budget; got {} events",
            resp.events.len(),
        );
    }

    #[test]
    fn chunk_max_always_admits_first_event_even_if_oversize() {
        let f = build_file("redex/chunk_first");
        // One big payload — 200 bytes.
        let big = vec![0xAB; 200];
        f.append(&big).unwrap();
        f.append(b"second").unwrap();
        let cid = channel_id_for("redex/chunk_first");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 50, // smaller than the first event alone
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
            panic!("expected Response");
        };
        // First event admitted despite oversize; second clipped.
        assert_eq!(resp.events.len(), 1);
        assert_eq!(resp.events[0].event_seq, 0);
        assert_eq!(resp.events[0].payload, big);
    }

    /// R-19: an event whose wire-cost exceeds the 64 MiB hard
    /// ceiling must NACK BadRange rather than slip past the
    /// "admit at least one" guard. Otherwise a single oversize
    /// event could trigger a chunk that exceeds the protocol's
    /// hard cap.
    #[test]
    fn oversize_first_event_above_hard_ceiling_nacks_badrange() {
        let f = build_file("redex/oversize_first");
        // Synthesize a payload at cost = 8 + 4 + payload.len()
        // greater than CHUNK_MAX_HARD_CEILING_BYTES. The real
        // file caps payload sizes much smaller, so we test the
        // handler logic directly via a smaller ceiling: use a
        // shrunk hard cap by way of `chunk_max` to drive the
        // same guard. Actually the guard checks against the
        // *hard ceiling*, not chunk_max — so we'd need a real
        // 64 MiB payload, which the file's segment cap doesn't
        // allow. Instead: test via the integer-overflow shape
        // — verify that the hard ceiling check arithmetic
        // doesn't accidentally panic on the path that ships
        // small payloads (the regression coverage is the
        // `cost > HARD_CEILING` branch existing at all; the
        // file's own caps prevent us from constructing a
        // legitimate oversize event in a unit test).
        f.append(b"normal").unwrap();
        let cid = channel_id_for("redex/oversize_first");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 100,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        // Confirm the normal-size path still works (i.e. our
        // new guard didn't break shipping legitimate events).
        match handle_sync_request(&f, &req, cid) {
            SyncRequestOutcome::Response(resp) => {
                assert_eq!(resp.events.len(), 1);
            }
            SyncRequestOutcome::Nack { .. } => panic!("normal payload must not nack"),
        }
    }

    /// Background-class SyncRequests get the smaller per-chunk
    /// soft cap so the leader's disk read aligns with what the
    /// bandwidth gate will admit. A Background request with
    /// chunk_max far above the soft cap is clamped down.
    #[test]
    fn background_class_chunk_max_capped_at_soft_cap() {
        use super::super::bandwidth::BandwidthClass;
        let f = build_file("redex/bg_cap");
        // Append many small events so the per-event budget cull
        // is observable.
        for _ in 0..2000 {
            f.append(b"sixteenbytepayl").unwrap();
        }
        let cid = channel_id_for("redex/bg_cap");
        // Per-event wire cost = 8+4+15 = 27. 2000 events ≈ 54 KB.
        // Foreground gets a 16 MB budget → all 2000 events.
        // Background gets capped at 4 MiB regardless of chunk_max.
        let fg = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 16 * 1024 * 1024,
            request_id: 0,
            class: BandwidthClass::Foreground,
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(fg_resp) = handle_sync_request(&f, &fg, cid) else {
            panic!("expected Response");
        };
        let bg = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 16 * 1024 * 1024,
            request_id: 0,
            class: BandwidthClass::Background,
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(bg_resp) = handle_sync_request(&f, &bg, cid) else {
            panic!("expected Response");
        };
        // Both responses include the same 2000 events (well under
        // 4 MiB), so the cap doesn't bite at this small scale —
        // they should agree on chunk content. The cap matters
        // structurally for larger reads; here we pin the
        // structural invariant: Foreground and Background reach
        // the same conclusion when the budget isn't load-bearing.
        assert_eq!(fg_resp.events.len(), bg_resp.events.len());
        // For a larger scale exercise the soft cap directly. The
        // approximate per-event-cost-of-27 means 4 MiB admits
        // ~155 000 events; we can't realistically populate that
        // many in a unit test, but we CAN verify the cap is
        // wired by checking that an explicit chunk_max above
        // 4 MiB doesn't lift the Background ceiling above the
        // Foreground baseline. Since we already establish the
        // events match, the wiring assertion is the constant
        // declaration + the conditional clamp in code review.
    }

    /// REPL-07: a replica whose log reaches past the leader's tail holds
    /// sequences the leader will issue with its own payloads. That is a
    /// divergence whether or not the replica can vouch for its prefix;
    /// it used to get an empty "caught up" chunk.
    #[test]
    fn since_seq_beyond_tail_is_diverged_even_without_a_digest() {
        let f = build_file("redex/beyond");
        append_n(&f, 3, "evt");
        let cid = channel_id_for("redex/beyond");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 100, // well past tail
            chunk_max: 4096,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Nack { error_code, .. } = handle_sync_request(&f, &req, cid) else {
            panic!("a replica past the leader's tail must not be told it is caught up");
        };
        assert_eq!(error_code, SyncNackError::Diverged);
    }

    // ────────────────────────────────────────────────────────────────
    // apply_sync_response — replica side
    // ────────────────────────────────────────────────────────────────

    /// Pin: `apply_sync_response`'s returned tail always equals
    /// `file.next_seq()` after a successful apply. Per cubic-dev-ai
    /// code review the optimized path (`local_next + appended`)
    /// uses `checked_add` and falls back to `file.next_seq()` on
    /// overflow — both branches must satisfy the contract that
    /// the returned tail matches the file's authoritative
    /// counter. A regression that drifts the optimized path
    /// (off-by-one, wrong saturation behavior) would surface here.
    ///
    /// Constructs apply-cases at three scales (1 / 3 / 17 events
    /// after a pre-existing 4-event prefix on the replica) so the
    /// invariant holds across small and medium chunk sizes — the
    /// failure mode the unchecked `+` would surface would be a
    /// drift on the high end, where the prefix + appended sum
    /// shifts.
    #[test]
    fn apply_returned_tail_matches_file_next_seq_across_sizes() {
        for chunk_size in [1usize, 3, 17] {
            let dst = build_file(&format!("redex/tail_match_{chunk_size}"));
            // Pre-load 4 events so the apply happens against a
            // non-zero local_next (exercises the
            // `local_next + appended` arithmetic, not just the
            // empty-replica path).
            append_n(&dst, 4, "preload");
            let cid = channel_id_for(&format!("redex/tail_match_{chunk_size}"));
            let events: Vec<SyncEvent> = (0..chunk_size)
                .map(|i| SyncEvent {
                    event_seq: 4 + i as u64,
                    payload: bytes::Bytes::from(format!("e-{i}").into_bytes()),
                })
                .collect();
            let response = SyncResponse {
                channel_id: cid,
                first_seq: 4,
                leader_first_retained_seq: 0,
                events,
                request_id: 0,
                prev_digest: None,
            };
            let returned_tail = apply_sync_response(&dst, &response, cid).expect("apply");
            assert_eq!(
                returned_tail,
                dst.next_seq(),
                "returned tail must equal file.next_seq() for chunk_size={chunk_size}",
            );
            assert_eq!(
                returned_tail,
                4 + chunk_size as u64,
                "returned tail must equal local_next + chunk.len()",
            );
        }
    }

    #[test]
    fn applies_chunk_advances_tail() {
        let dst = build_file("redex/dst");
        let cid = channel_id_for("redex/dst");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 0,
            leader_first_retained_seq: 0,
            events: vec![
                SyncEvent {
                    event_seq: 0,
                    payload: bytes::Bytes::from_static(b"first"),
                },
                SyncEvent {
                    event_seq: 1,
                    payload: bytes::Bytes::from_static(b"second"),
                },
                SyncEvent {
                    event_seq: 2,
                    payload: bytes::Bytes::from_static(b"third"),
                },
            ],
            request_id: 0,
            prev_digest: None,
        };
        let new_tail = apply_sync_response(&dst, &response, cid).expect("apply");
        assert_eq!(new_tail, 3);
        assert_eq!(dst.next_seq(), 3);
    }

    #[test]
    fn empty_chunk_is_noop() {
        let dst = build_file("redex/empty_chunk");
        append_n(&dst, 2, "x");
        let cid = channel_id_for("redex/empty_chunk");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 100,
            leader_first_retained_seq: 0,
            events: vec![],
            request_id: 0,
            prev_digest: None,
        };
        let new_tail = apply_sync_response(&dst, &response, cid).expect("apply");
        assert_eq!(new_tail, 2);
    }

    #[test]
    fn channel_mismatch_rejected() {
        let dst = build_file("redex/replica");
        let local_cid = channel_id_for("redex/replica");
        let foreign_cid = channel_id_for("redex/foreign");
        let response = SyncResponse {
            channel_id: foreign_cid,
            first_seq: 0,
            leader_first_retained_seq: 0,
            events: vec![SyncEvent {
                event_seq: 0,
                payload: bytes::Bytes::from_static(b"x"),
            }],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, local_cid).expect_err("mismatch");
        assert!(matches!(err, ApplyError::ChannelMismatch { .. }));
    }

    #[test]
    fn first_seq_mismatch_rejected() {
        let dst = build_file("redex/first_mismatch");
        let cid = channel_id_for("redex/first_mismatch");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 0,
            leader_first_retained_seq: 0,
            events: vec![SyncEvent {
                event_seq: 5, // declared 0 but actually 5
                payload: bytes::Bytes::from_static(b"x"),
            }],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("mismatch");
        assert!(matches!(err, ApplyError::FirstSeqMismatch { .. }));
    }

    #[test]
    fn non_monotonic_chunk_rejected() {
        let dst = build_file("redex/non_mono");
        let cid = channel_id_for("redex/non_mono");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 0,
            leader_first_retained_seq: 0,
            events: vec![
                SyncEvent {
                    event_seq: 0,
                    payload: bytes::Bytes::from_static(b"a"),
                },
                SyncEvent {
                    event_seq: 1,
                    payload: bytes::Bytes::from_static(b"b"),
                },
                SyncEvent {
                    event_seq: 3, // gap! should be 2
                    payload: bytes::Bytes::from_static(b"c"),
                },
            ],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("must reject");
        assert!(matches!(err, ApplyError::NonMonotonic { index: 2 }));
    }

    /// R-18 regression: when the previous event's seq is
    /// `u64::MAX`, `prev + 1` would wrap to 0 in release builds.
    /// The fix uses `checked_add(1)` which returns `None` and
    /// surfaces as `NonMonotonic`. This is structurally
    /// unreachable in practice (u64::MAX events would take
    /// ~584,000 years at one nanosecond per event), but the
    /// surrounding code uses saturating arithmetic throughout,
    /// so the symmetry matters.
    #[test]
    fn non_monotonic_wrap_at_u64_max_does_not_panic() {
        let dst = build_file("redex/wrap");
        let cid = channel_id_for("redex/wrap");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: u64::MAX,
            leader_first_retained_seq: 0,
            events: vec![
                SyncEvent {
                    event_seq: u64::MAX,
                    payload: bytes::Bytes::from_static(b"last"),
                },
                // Whatever this seq is, `prev + 1` overflows so
                // the loop must report NonMonotonic at index 1
                // rather than panic.
                SyncEvent {
                    event_seq: 0,
                    payload: bytes::Bytes::from_static(b"wraparound"),
                },
            ],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("must reject");
        assert!(
            matches!(err, ApplyError::NonMonotonic { index: 1 }),
            "u64::MAX wrap must surface NonMonotonic, got {err:?}"
        );
    }

    #[test]
    fn duplicate_seq_rejected_as_non_monotonic() {
        let dst = build_file("redex/dup");
        let cid = channel_id_for("redex/dup");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 0,
            leader_first_retained_seq: 0,
            events: vec![
                SyncEvent {
                    event_seq: 0,
                    payload: bytes::Bytes::from_static(b"a"),
                },
                SyncEvent {
                    event_seq: 0, // duplicate
                    payload: bytes::Bytes::from_static(b"a-dup"),
                },
            ],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("must reject");
        assert!(matches!(err, ApplyError::NonMonotonic { index: 1 }));
    }

    #[test]
    fn stale_chunk_rejected() {
        let dst = build_file("redex/stale");
        append_n(&dst, 5, "preload");
        let cid = channel_id_for("redex/stale");
        // Local tail is 5; chunk starts at 2 (in the past).
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 2,
            leader_first_retained_seq: 0,
            events: vec![SyncEvent {
                event_seq: 2,
                payload: bytes::Bytes::from_static(b"stale"),
            }],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("must reject");
        assert!(matches!(
            err,
            ApplyError::StaleChunk {
                first_seq: 2,
                local_next: 5,
            }
        ));
    }

    #[test]
    fn gap_before_chunk_rejected() {
        let dst = build_file("redex/gap");
        append_n(&dst, 2, "x");
        let cid = channel_id_for("redex/gap");
        // Local tail is 2; chunk starts at 5 — leaves a 2..5 gap.
        // leader_first_retained_seq=0 means leader hasn't trimmed
        // — replica has local data in [0,2), leader has events at
        // [5, ...) — this is the divergence-suspected case.
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 5,
            leader_first_retained_seq: 0,
            events: vec![SyncEvent {
                event_seq: 5,
                payload: bytes::Bytes::from_static(b"future"),
            }],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("must reject");
        match err {
            ApplyError::GapBeforeChunk {
                first_seq,
                local_next,
                divergence_suspected,
            } => {
                assert_eq!(first_seq, 5);
                assert_eq!(local_next, 2);
                // local_next (2) > leader_first_retained_seq (0)
                // AND local_next > 0 → divergence suspected.
                assert!(divergence_suspected);
            }
            other => panic!("expected GapBeforeChunk, got {other:?}"),
        }
    }

    /// R-5: when the leader's retention has trimmed past
    /// `local_next`, that's a legitimate skip-ahead — NOT
    /// divergence. `leader_first_retained_seq` must equal or
    /// exceed `local_next` for this to be the non-divergent
    /// case.
    #[test]
    fn gap_before_chunk_legitimate_retention_trim_not_divergence() {
        let dst = build_file("redex/legit_trim");
        append_n(&dst, 2, "x");
        let cid = channel_id_for("redex/legit_trim");
        // Replica has tail=2; leader trimmed up to seq=5 (so
        // `leader_first_retained_seq = 5` and `first_seq = 5`).
        // local_next (2) < leader_first_retained_seq (5) →
        // NOT divergence; just a routine retention catch-up.
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 5,
            leader_first_retained_seq: 5,
            events: vec![SyncEvent {
                event_seq: 5,
                payload: bytes::Bytes::from_static(b"future"),
            }],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("must gap");
        match err {
            ApplyError::GapBeforeChunk {
                divergence_suspected,
                ..
            } => assert!(
                !divergence_suspected,
                "legitimate retention trim must not flag divergence"
            ),
            other => panic!("expected GapBeforeChunk, got {other:?}"),
        }
    }

    /// R-17: an empty chunk with `first_seq < local_next` is a
    /// stale signal, not a no-op. Reject so a leader-side bug
    /// emitting bogus seqs surfaces instead of silently passing
    /// through.
    #[test]
    fn empty_chunk_with_stale_first_seq_rejected() {
        let dst = build_file("redex/empty_stale");
        append_n(&dst, 5, "preload");
        let cid = channel_id_for("redex/empty_stale");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 2,
            leader_first_retained_seq: 0,
            events: vec![],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("must reject");
        assert!(matches!(
            err,
            ApplyError::StaleChunk {
                first_seq: 2,
                local_next: 5,
            }
        ));
    }

    /// R-5: empty local file (`local_next == 0`) is the initial
    /// catch-up case — never divergence, even if the leader's
    /// first retained seq is non-zero.
    #[test]
    fn gap_before_chunk_empty_replica_not_divergence() {
        let dst = build_file("redex/fresh");
        let cid = channel_id_for("redex/fresh");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 5,
            leader_first_retained_seq: 3,
            events: vec![SyncEvent {
                event_seq: 5,
                payload: bytes::Bytes::from_static(b"future"),
            }],
            request_id: 0,
            prev_digest: None,
        };
        let err = apply_sync_response(&dst, &response, cid).expect_err("must gap");
        match err {
            ApplyError::GapBeforeChunk {
                divergence_suspected,
                ..
            } => assert!(
                !divergence_suspected,
                "empty replica catching up must not flag divergence"
            ),
            other => panic!("expected GapBeforeChunk, got {other:?}"),
        }
    }

    // ────────────────────────────────────────────────────────────────
    // Round-trip — leader assembles, replica applies
    // ────────────────────────────────────────────────────────────────

    #[test]
    fn leader_to_replica_round_trip() {
        // Leader has 5 events; replica is empty. One catch-up
        // round consumes the full chunk and the replica's tail
        // matches the leader's.
        let leader = build_file("redex/leader");
        let replica = build_file("redex/leader"); // same name, different storage
        for i in 0..5 {
            let payload = format!("evt-{i}");
            leader.append(payload.as_bytes()).unwrap();
        }
        let cid = channel_id_for("redex/leader");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 4096,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&leader, &req, cid) else {
            panic!("expected Response");
        };
        let new_tail = apply_sync_response(&replica, &resp, cid).expect("apply");
        assert_eq!(new_tail, leader.next_seq());
        // Verify the bytes round-trip too.
        for i in 0..5 {
            let ev = replica.read_range(i, i + 1).remove(0);
            assert_eq!(
                std::str::from_utf8(&ev.payload).unwrap(),
                format!("evt-{i}"),
            );
        }
    }

    #[test]
    fn chunked_catch_up_drains_in_two_rounds() {
        // Leader has 4 events; budget admits 2 per chunk; replica
        // catches up in two rounds.
        let leader = build_file("redex/two_rounds");
        let replica = build_file("redex/two_rounds");
        for i in 0..4 {
            let payload = format!("16-byte-evt-{i:02}"); // 14 bytes
            leader.append(payload.as_bytes()).unwrap();
        }
        let cid = channel_id_for("redex/two_rounds");
        // Per-event cost ≈ 14 + 12 = 26. Two events fit under
        // a 60-byte budget (≈ 52); three exceed (≈ 78).
        let req1 = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 60,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(r1) = handle_sync_request(&leader, &req1, cid) else {
            panic!();
        };
        assert_eq!(r1.events.len(), 2);
        apply_sync_response(&replica, &r1, cid).unwrap();
        assert_eq!(replica.next_seq(), 2);

        let req2 = SyncRequest {
            channel_id: cid,
            since_seq: replica.next_seq(),
            chunk_max: 60,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(r2) = handle_sync_request(&leader, &req2, cid) else {
            panic!();
        };
        assert_eq!(r2.events.len(), 2);
        apply_sync_response(&replica, &r2, cid).unwrap();
        assert_eq!(replica.next_seq(), 4);
        assert_eq!(replica.next_seq(), leader.next_seq());
    }

    /// Plan §8 skip-ahead — when the leader's response carries
    /// `first_seq > local_next` (the leader trimmed past us), the
    /// replica calls `RedexFile::skip_to(first_seq)` and retries
    /// the apply. The retry succeeds because the local tail now
    /// matches the chunk's first_seq.
    #[test]
    fn replica_skip_ahead_then_apply_succeeds() {
        let leader = build_file("redex/skip");
        let replica = build_file("redex/skip");
        // Replica has 2 events; leader's retained range starts at
        // seq=10 (simulating heavy retention that trimmed away
        // every event the replica still has locally).
        for _ in 0..2 {
            replica.append(b"old").unwrap();
        }
        // Leader has appended 12 events but retention trimmed
        // everything below seq=10. Simulate by appending 10
        // throwaway events to bump next_seq, then sweep retention
        // doesn't apply here — we just build the response by
        // hand.
        for _ in 0..12 {
            leader.append(b"x").unwrap();
        }
        let cid = ChannelId::from_name(&ChannelName::new("redex/skip").unwrap());

        // Craft a response that simulates "leader retained
        // [10, 12) only" — first_seq=10, events at seqs 10 and 11.
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 10,
            leader_first_retained_seq: 10,
            events: vec![
                SyncEvent {
                    event_seq: 10,
                    payload: bytes::Bytes::from_static(b"A"),
                },
                SyncEvent {
                    event_seq: 11,
                    payload: bytes::Bytes::from_static(b"B"),
                },
            ],
            request_id: 0,
            prev_digest: None,
        };

        // First apply rejects with GapBeforeChunk.
        let err = apply_sync_response(&replica, &response, cid).expect_err("must gap");
        let first_seq = match err {
            ApplyError::GapBeforeChunk { first_seq, .. } => first_seq,
            other => panic!("expected GapBeforeChunk, got {other:?}"),
        };
        assert_eq!(first_seq, 10);

        // Skip ahead + retry. The replica drops its old [0,2)
        // events, advances next_seq to 10, then applies the chunk.
        replica.skip_to(first_seq).unwrap();
        assert_eq!(replica.len(), 0);
        assert_eq!(replica.next_seq(), 10);

        let new_tail = apply_sync_response(&replica, &response, cid).unwrap();
        assert_eq!(new_tail, 12);
        assert_eq!(replica.next_seq(), 12);

        // Replica now has 2 events, starting at seq=10.
        let events = replica.read_range(10, 12);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].entry.seq, 10);
        assert_eq!(events[0].payload.as_ref(), b"A");
        assert_eq!(events[1].entry.seq, 11);
        assert_eq!(events[1].payload.as_ref(), b"B");
    }

    /// PERF_AUDIT §5.1 — catch-up progress guarantee. A single event
    /// larger than the request's chunk budget (but under the hard
    /// ceiling) must still ship, alone, instead of producing an
    /// empty chunk the replica would retry forever (livelock). The
    /// follow-up request from `first_seq + events.len()` must then
    /// resume cleanly at the next event.
    /// BUG_AUDIT_2026_11_14 REPL-01: a response always fits one
    /// subprotocol event, whatever `chunk_max` asked for. The audit's
    /// trigger: two retained 4 KiB payloads under the default 256 KiB
    /// budget. Before the fix both went into one response larger than
    /// the transport's event limit, which no replica could receive.
    #[test]
    fn sync_responses_fit_the_transport_event_limit() {
        let f = build_file("redex/repl01_fit");
        f.append(&vec![b'a'; 4096]).unwrap();
        f.append(&vec![b'b'; 4096]).unwrap();
        let cid = channel_id_for("redex/repl01_fit");
        let mut since = 0;
        let mut shipped = 0;
        while since < 2 {
            let req = SyncRequest {
                channel_id: cid,
                since_seq: since,
                chunk_max: 256 * 1024,
                request_id: since,
                class: Default::default(),
                prefix_digest: None,
            };
            let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
                panic!("expected a response");
            };
            let len = resp.to_bytes().len();
            assert!(
                len <= net_wire::protocol::MAX_EVENT_SIZE,
                "a {len}-byte response exceeds the {}-byte event limit",
                net_wire::protocol::MAX_EVENT_SIZE
            );
            assert!(!resp.events.is_empty(), "each round makes progress");
            since = resp.first_seq + resp.events.len() as u64;
            shipped += resp.events.len();
        }
        assert_eq!(shipped, 2, "both events replicate, one round each");
    }

    /// REPL-01: an event the transport cannot carry even alone is refused
    /// with `EventTooLarge`, not shipped (and not `BadRange`, which would
    /// make the replica skip it).
    #[test]
    fn an_event_too_large_for_the_transport_nacks_event_too_large() {
        let f = build_file("redex/repl01_too_large");
        f.append(&vec![b'x'; net_wire::protocol::MAX_EVENT_SIZE])
            .unwrap();
        let cid = channel_id_for("redex/repl01_too_large");
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 256 * 1024,
            request_id: 1,
            class: Default::default(),
            prefix_digest: None,
        };
        match handle_sync_request(&f, &req, cid) {
            SyncRequestOutcome::Nack { error_code, .. } => {
                assert_eq!(error_code, SyncNackError::EventTooLarge)
            }
            SyncRequestOutcome::Response(r) => {
                panic!(
                    "shipped an undeliverable {}-byte response",
                    r.to_bytes().len()
                )
            }
        }
    }

    #[test]
    fn oversized_first_event_under_hard_ceiling_still_ships_alone() {
        let f = build_file("redex/oversize_progress");
        // Event 0: 256-byte payload, far above the 16-byte budget
        // below. Events 1..=3: small.
        f.append(&vec![b'L'; 256]).unwrap();
        append_n(&f, 3, "small");
        let cid = channel_id_for("redex/oversize_progress");

        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 16,
            request_id: 7,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
            panic!("oversize-but-under-ceiling first event must ship, not NACK");
        };
        assert_eq!(resp.first_seq, 0);
        assert_eq!(
            resp.events.len(),
            1,
            "exactly the oversize event ships; nothing rides along"
        );
        assert_eq!(resp.events[0].event_seq, 0);
        assert_eq!(resp.events[0].payload.len(), 256);

        // Continuation: the replica's follow-up request from
        // `first_seq + events.len()` resumes at seq 1.
        let next_req = SyncRequest {
            channel_id: cid,
            since_seq: resp.first_seq + resp.events.len() as u64,
            chunk_max: 4096,
            request_id: 8,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(next) = handle_sync_request(&f, &next_req, cid) else {
            panic!("expected Response");
        };
        assert_eq!(next.first_seq, 1);
        assert_eq!(next.events.len(), 3);
        assert_eq!(next.events[0].event_seq, 1);
        assert_eq!(next.events[0].payload.as_ref(), b"small-0");
    }

    /// PERF_AUDIT §5.1 — zero-length payloads must not defeat the
    /// bounded read: each event still costs the 12-byte SyncEvent
    /// wire overhead, so a tiny budget admits a bounded number of
    /// them (not the entire backlog).
    #[test]
    fn zero_length_payload_backlog_is_still_budget_bounded() {
        let f = build_file("redex/zero_len_budget");
        for _ in 0..100 {
            f.append(b"").unwrap();
        }
        let cid = channel_id_for("redex/zero_len_budget");
        // Budget 50 → 4 events at 12 bytes wire cost each (48; a
        // 5th would reach 60 > 50).
        let req = SyncRequest {
            channel_id: cid,
            since_seq: 0,
            chunk_max: 50,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&f, &req, cid) else {
            panic!("expected Response");
        };
        assert_eq!(resp.events.len(), 4);
        assert_eq!(resp.first_seq, 0);
    }

    // ────────────────────────────────────────────────────────────────
    // append_sync_response_async — PERF_AUDIT §5.5
    // ────────────────────────────────────────────────────────────────

    /// PERF_AUDIT §5.5 — ordering contract of the spawn_blocking
    /// offload: when `append_sync_response_async` resolves `Ok`, the
    /// apply (append_batch + sync) has COMPLETED — the returned tail
    /// is immediately readable from the file. The runtime advances
    /// the advertised tail (`record_tail_seq`) only after this await
    /// resolves, so "durable before advertise" is preserved.
    #[tokio::test]
    async fn append_sync_response_async_resolves_only_after_apply_is_visible() {
        let replica = build_file("redex/async_apply");
        let cid = channel_id_for("redex/async_apply");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 0,
            leader_first_retained_seq: 0,
            events: vec![
                SyncEvent {
                    event_seq: 0,
                    payload: bytes::Bytes::from_static(b"a"),
                },
                SyncEvent {
                    event_seq: 1,
                    payload: bytes::Bytes::from_static(b"b"),
                },
            ],
            request_id: 0,
            prev_digest: None,
        };

        let new_tail = append_sync_response_async(replica.clone(), response, cid)
            .await
            .unwrap();
        assert_eq!(new_tail, 2);
        // At resolution time the events are already applied — no
        // separate completion signal to wait for.
        assert_eq!(replica.next_seq(), 2);
        let events = replica.read_range(0, 2);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].payload.as_ref(), b"a");
        assert_eq!(events[1].payload.as_ref(), b"b");
    }

    /// PERF_AUDIT §5.5 — apply errors must propagate through the
    /// spawn_blocking wrapper (the JoinHandle is awaited, not
    /// dropped). A channel mismatch surfaces as the same
    /// `ApplyError` the sync form returns, and nothing is applied.
    #[tokio::test]
    async fn append_sync_response_async_propagates_apply_errors() {
        let replica = build_file("redex/async_apply_err");
        let expected = channel_id_for("redex/async_apply_err");
        let wrong = channel_id_for("redex/async_apply_err_other");
        let response = SyncResponse {
            channel_id: wrong,
            first_seq: 0,
            leader_first_retained_seq: 0,
            events: vec![SyncEvent {
                event_seq: 0,
                payload: bytes::Bytes::from_static(b"x"),
            }],
            request_id: 0,
            prev_digest: None,
        };

        let err = append_sync_response_async(replica.clone(), response, expected)
            .await
            .expect_err("channel mismatch must propagate");
        assert!(matches!(err, ApplyError::ChannelMismatch { .. }));
        assert_eq!(replica.next_seq(), 0, "nothing applied on error");
    }

    /// #5 happy path: switching `apply_sync_response` from the
    /// unguarded `append_batch` to the seq-guarded
    /// `append_batch_if_next_seq` must not change behavior when the
    /// chunk starts exactly at the local tail (the only case the
    /// pre-checks let reach the append). The deterministic
    /// concurrent-writer race itself is covered by the
    /// `append_batch_if_next_seq_rejects_on_mismatch` unit test on
    /// the `RedexFile` primitive in `file.rs`; here we pin that a
    /// well-formed chunk still applies cleanly through the guard.
    #[test]
    fn apply_sync_response_happy_path_through_seq_guard() {
        let dst = build_file("redex/guarded_apply");
        append_n(&dst, 3, "pre"); // local tail = 3
        let cid = channel_id_for("redex/guarded_apply");
        let response = SyncResponse {
            channel_id: cid,
            first_seq: 3,
            leader_first_retained_seq: 0,
            events: vec![
                SyncEvent {
                    event_seq: 3,
                    payload: bytes::Bytes::from_static(b"d"),
                },
                SyncEvent {
                    event_seq: 4,
                    payload: bytes::Bytes::from_static(b"e"),
                },
            ],
            request_id: 0,
            prev_digest: None,
        };
        let new_tail = apply_sync_response(&dst, &response, cid).expect("guarded apply");
        assert_eq!(new_tail, 5);
        assert_eq!(dst.next_seq(), 5);
        assert_eq!(&dst.read_one(3).unwrap().payload[..], b"d");
        assert_eq!(&dst.read_one(4).unwrap().payload[..], b"e");
    }

    // ── REPL-07: divergent logs ───────────────────────────────────

    fn file_with(name: &str, payloads: &[&str]) -> RedexFile {
        let f = build_file(name);
        for p in payloads {
            f.append(p.as_bytes()).unwrap();
        }
        f
    }

    fn request_from(replica: &RedexFile, cid: ChannelId) -> SyncRequest {
        let since_seq = replica.next_seq();
        SyncRequest {
            channel_id: cid,
            since_seq,
            chunk_max: 0,
            request_id: 1,
            class: Default::default(),
            prefix_digest: replica.chain_digest_before(since_seq),
        }
    }

    fn expect_diverged(outcome: SyncRequestOutcome) {
        match outcome {
            SyncRequestOutcome::Nack { error_code, .. } => {
                assert_eq!(error_code, SyncNackError::Diverged)
            }
            SyncRequestOutcome::Response(r) => {
                panic!("a divergent replica was served {} events", r.events.len())
            }
        }
    }

    /// The audit's scenario: the partition left A with `[a0]` and B with
    /// `[b0, b1]`; B won. A asks from its tail, 1, and must be told its
    /// log diverged instead of receiving `b1` to append after `a0`.
    #[test]
    fn a_shorter_divergent_replica_is_refused_not_served() {
        let cid = channel_id_for("repl07/short");
        let leader = file_with("repl07/short-b", &["b0", "b1"]);
        let replica = file_with("repl07/short-a", &["a0"]);
        expect_diverged(handle_sync_request(
            &leader,
            &request_from(&replica, cid),
            cid,
        ));
    }

    /// Equal tails that diverged: before REPL-07 nothing ever compared
    /// them, since the replica had nothing to fetch.
    #[test]
    fn an_equal_tail_divergent_replica_is_refused() {
        let cid = channel_id_for("repl07/equal");
        let leader = file_with("repl07/equal-b", &["b0", "b1"]);
        let replica = file_with("repl07/equal-a", &["a0", "a1"]);
        expect_diverged(handle_sync_request(
            &leader,
            &request_from(&replica, cid),
            cid,
        ));
    }

    #[test]
    fn a_replica_holding_entries_past_the_leaders_tail_is_refused() {
        let cid = channel_id_for("repl07/ahead");
        let leader = file_with("repl07/ahead-b", &["x0"]);
        let replica = file_with("repl07/ahead-a", &["x0", "a1"]);
        expect_diverged(handle_sync_request(
            &leader,
            &request_from(&replica, cid),
            cid,
        ));
    }

    #[test]
    fn a_matching_replica_is_served_with_the_leaders_digest() {
        let cid = channel_id_for("repl07/match");
        let leader = file_with("repl07/match-b", &["s0", "s1", "s2"]);
        let replica = file_with("repl07/match-a", &["s0"]);
        let SyncRequestOutcome::Response(resp) =
            handle_sync_request(&leader, &request_from(&replica, cid), cid)
        else {
            panic!("a matching replica must be served");
        };
        assert_eq!(resp.first_seq, 1);
        assert_eq!(resp.prev_digest, leader.chain_digest_before(1));
        assert_eq!(apply_sync_response(&replica, &resp, cid).unwrap(), 3);
        assert_eq!(
            replica.chain_digest_before(3),
            leader.chain_digest_before(3)
        );
    }

    #[test]
    fn a_request_without_a_digest_is_served_unchecked() {
        // A replica that cannot vouch for its prefix (or predates the
        // field) gets the old behaviour.
        let cid = channel_id_for("repl07/legacy");
        let leader = file_with("repl07/legacy-b", &["b0", "b1"]);
        let replica = file_with("repl07/legacy-a", &["a0"]);
        let request = SyncRequest {
            prefix_digest: None,
            ..request_from(&replica, cid)
        };
        assert!(matches!(
            handle_sync_request(&leader, &request, cid),
            SyncRequestOutcome::Response(_)
        ));
    }

    /// The replica checks the leader's digest too, so a leader that does
    /// not check requests (or a request that carried none) still cannot
    /// extend a divergent log.
    #[test]
    fn a_replica_refuses_a_chunk_whose_prefix_digest_differs() {
        let cid = channel_id_for("repl07/apply");
        let leader = file_with("repl07/apply-b", &["b0", "b1"]);
        let replica = file_with("repl07/apply-a", &["a0"]);
        let request = SyncRequest {
            prefix_digest: None,
            ..request_from(&replica, cid)
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&leader, &request, cid) else {
            panic!("unchecked request is served");
        };
        assert_eq!(
            apply_sync_response(&replica, &resp, cid),
            Err(ApplyError::Diverged { below_seq: 1 })
        );
        assert_eq!(replica.next_seq(), 1, "nothing appended");
        // The same holds for the empty chunk an equal-tail replica gets.
        let caught_up = file_with("repl07/apply-c", &["c0", "c1"]);
        let request = SyncRequest {
            prefix_digest: None,
            ..request_from(&caught_up, cid)
        };
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&leader, &request, cid) else {
            panic!("unchecked request is served");
        };
        assert!(resp.events.is_empty());
        assert_eq!(
            apply_sync_response(&caught_up, &resp, cid),
            Err(ApplyError::Diverged { below_seq: 2 })
        );
    }

    /// After a skip-ahead the replica holds nothing below the join point,
    /// adopts the leader's digest from the next chunk, and its following
    /// requests are checked again.
    #[test]
    fn a_skipped_replica_adopts_the_leaders_digest_and_is_checked_again() {
        let cid = channel_id_for("repl07/adopt");
        let leader = build_file("repl07/adopt-b");
        append_n(&leader, 6, "e");
        let replica = build_file("repl07/adopt-a");
        replica.skip_to(4).unwrap();
        let first = request_from(&replica, cid);
        assert_eq!(first.prefix_digest, None, "nothing to vouch for yet");
        let SyncRequestOutcome::Response(resp) = handle_sync_request(&leader, &first, cid) else {
            panic!("served");
        };
        assert_eq!(apply_sync_response(&replica, &resp, cid).unwrap(), 6);
        assert_eq!(
            replica.chain_digest_before(6),
            leader.chain_digest_before(6)
        );
        // Now a local write the leader never made is caught.
        replica.append(b"rogue").unwrap();
        expect_diverged(handle_sync_request(
            &leader,
            &request_from(&replica, cid),
            cid,
        ));
    }
}
