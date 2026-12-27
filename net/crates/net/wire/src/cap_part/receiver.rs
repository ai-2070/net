//! The sans-IO receiver: what a node holds of other origins' entries,
//! built from verified parts (slice 2 of
//! `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! [`CapPartReceiver`] is a pure state machine. It has no clock, no
//! socket and no signature check of its own: the caller verifies each
//! part, derives the origin's node id from its `entity_id`, and passes
//! the time in ([`Now`]). It answers with a [`PartVerdict`] per part and
//! queues [`ReceiverEvent`]s for the caller to drain.
//!
//! What it implements, by the plan's sections:
//!
//! - **Eras** (§4, rule 5 as decided: the generation is the era). A part
//!   of a newer era fences every buffered partial of the older one. A
//!   lower era is accepted only once everything held from the stream has
//!   expired. An era more than [`ReceiverProfile::future_skew_ms`] ahead
//!   of the receiver's clock is accepted, but refreshes do not extend its
//!   entries.
//! - **Completeness** (§5): one part bitmap per `(era, revision)`, from
//!   the `part_count` every part carries. A stream is complete when every
//!   revision `0 ..= r` of its era is, `r` being the highest revision any
//!   part or refresh named. [`CapPartReceiver::missing`] and
//!   [`CapPartReceiver::wants`] name what is not. A revision that said
//!   something which expired here, while the stream stands, is not complete
//!   either: the refreshes were missed. Once a part or refresh of the era
//!   arrives, its parts are missing again. Until then nobody is asked, as
//!   the origin may be gone.
//! - **Last writer wins, per entry, by `(era, revision)`** (§6), with
//!   tombstones, so parts are order-independent within an era. What is
//!   known of an entry is known until the latest expiry of the records
//!   that said it: an origin should not sign a record with an earlier
//!   expiry than one it replaces, and if it does, the removal or the entry
//!   replaced is remembered for as long as it would have stood itself.
//! - **The era sweep** (§5): entries of older eras that the current era
//!   does not re-assert leave when the current era's revision 0 is
//!   complete, and not before (decision 3).
//! - **Multi-part entries** (rules 7, 9, 10): buffered per peer, at most
//!   [`ReceiverProfile::max_partials_per_peer`] at a time with the
//!   oldest dropped; skipped silently when their declared size is over
//!   [`ReceiverProfile::max_entry_bytes`] or their kind is outside the
//!   receiver's interest; folded as one event when every slice is
//!   present and the record hashes to its entry key; expired after
//!   [`ReceiverProfile::multipart_window_ms`] with no side effect.
//! - **Refresh parts** (§5): extend the expiry of the entries asserted in
//!   their era at or below their revision, never past their own signed
//!   expiry.
//! - **What a stream may hold** (slice 7, the leaf's store caps): at most
//!   [`ReceiverProfile::max_entries_per_stream`] entries and
//!   [`ReceiverProfile::max_stream_bytes`] of entry bodies per stream. An
//!   upsert past either is skipped silently (rule 7) and the version it
//!   supersedes leaves ([`RemovalReason::OverBudget`]); so does an entry
//!   over [`ReceiverProfile::max_entry_bytes`]. Such a refusal keeps the
//!   stream incomplete while it stands (decision 2: what the origin
//!   asserts for that entry is not held, so its absence is no evidence),
//!   until a newer record of the key is held, or its era is swept or it
//!   expires. The native profile sets the core store's per-origin budgets.

// Verus reads `.map(|x| *x)` and does not read `.copied()`.
#![allow(clippy::map_clone)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use bytes::Bytes;
#[cfg(verus_only)]
use vstd::prelude::*;

use super::{
    EntryKey, EntryKind, EntryRecord, Part, PartPayload, PartRange, RevisionId, SliceFraming, Want,
    MAX_WANT_PARTS, MAX_WANT_RANGES,
};

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. What they say and how to check them is in
// `../../proof/README.md`.
#[cfg(verus_only)]
include!("../../proof/src/invariant.rs");
#[cfg(verus_only)]
include!("../../proof/src/wants.rs");
#[cfg(verus_only)]
#[path = "../../proof/src/fencing.rs"]
mod fencing;
#[cfg(verus_only)]
#[path = "../../proof/src/removal.rs"]
mod removal;
#[cfg(verus_only)]
use removal::*;

/// The local budgets of one receiver (rule 7, decision 9). Compile-time
/// constants per profile; a receiver is built with one.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiverProfile {
    /// Concurrent partial (multi-part) entries one delivering peer may
    /// have open; past it the peer's oldest is dropped.
    pub max_partials_per_peer: usize,
    /// The largest entry this receiver buffers. A multi-part entry whose
    /// declared `entry_len` is over it is skipped silently.
    pub max_entry_bytes: usize,
    /// How long a partial entry may stay incomplete (rule 10).
    pub multipart_window_ms: u64,
    /// Revisions of one era this receiver tracks; a part naming a higher
    /// revision is refused. Origins compact into a new era at 64
    /// revisions (§6), so this is a local bound on bitmap memory, not a
    /// protocol limit.
    pub max_revisions: u32,
    /// How far ahead of the receiver's clock an era may be before
    /// refreshes stop extending its entries (§4).
    pub future_skew_ms: u64,
    /// Entries and tombstones one stream may hold together. An upsert of
    /// a new entry past it is skipped silently (rule 7); so is a
    /// tombstone for an entry not held. `usize::MAX` for no cap.
    pub max_entries_per_stream: usize,
    /// Entry body bytes one stream may hold. An upsert that would push
    /// the stream past it is skipped silently, and the version it
    /// supersedes leaves. `usize::MAX` for no cap.
    pub max_stream_bytes: usize,
    /// Streams this receiver holds at once. A part that would open one
    /// more drops the least useful held stream first: one holding no
    /// entry before one that does, then the one that took a part least
    /// recently ([`RemovalReason::Evicted`]).
    pub max_streams: usize,
    /// Parts one stream's era may name, summed over the `part_count`s of
    /// the revisions it tracks (the part bitmaps' size). A part that
    /// would open a revision past it is refused
    /// ([`PartVerdict::OverBudget`]).
    pub max_parts_per_stream: usize,
    /// The longest a part is held from the moment it arrives, in seconds.
    /// A later signed expiry is clamped to it, so a part claiming to live
    /// forever is reclaimed like any other; a live origin refreshes
    /// before it passes.
    pub max_ttl_secs: u32,
}

/// [`ReceiverProfile::max_parts_per_stream`] in every profile: four
/// times a full era at the native per-origin body budget (8 MiB in
/// [`MAX_SLICE_DATA`](super::MAX_SLICE_DATA)-byte slices is about 8,300
/// parts), so an era and a full replacement diff fit with room; a stream
/// at the cap holds 4 KiB of part bitmaps.
const PARTS_PER_STREAM: usize = 32_768;

/// [`ReceiverProfile::max_ttl_secs`] in every profile: a day. The
/// default announcement TTL is 300 s (twice the 150 s re-announce), and a
/// day covers any re-announce interval up to 12 hours. The emitter signs
/// nothing for longer, or it would not refresh in time.
#[cfg_attr(verus_only, verus_verify)]
pub(super) const MAX_TTL_SECS: u32 = 86_400;

#[cfg_attr(verus_only, verus_verify)]
impl ReceiverProfile {
    /// A native node: 16 partials per peer, 1 MiB entries, a 5 s window.
    /// Per stream, the core's per-origin entry store budgets
    /// (`EntryStoreLimits::DEFAULT`): 8 MiB of bodies, and 16,384 entries
    /// and tombstones (8,192 tags' worth of entries, every entry but a
    /// `meta` costing a tag, with as many again for `meta` entries and
    /// tombstones). At most 2^20 streams: the capability fold's operating
    /// point is a million publishers (`CAPABILITY_FOLD_SCALE_PLAN.md`).
    #[cfg_attr(verus_only, verifier::external)]
    pub const NATIVE: Self = Self {
        max_partials_per_peer: 16,
        max_entry_bytes: 1024 * 1024,
        multipart_window_ms: 5_000,
        max_revisions: 256,
        future_skew_ms: 30_000,
        max_entries_per_stream: 16_384,
        max_stream_bytes: 8 * 1024 * 1024,
        max_streams: 1 << 20,
        max_parts_per_stream: PARTS_PER_STREAM,
        max_ttl_secs: MAX_TTL_SECS,
    };

    /// A browser leaf: 8 partials per peer, 256 KiB entries, 5 s; per
    /// origin at most 8,192 entries (`MAX_CAPABILITY_TAGS`: every entry
    /// but a `meta` costs a tag) and 8 MiB of bodies (the native
    /// per-origin body budget); 1,024 streams (the leaf's `MAX_ORIGINS`).
    #[cfg_attr(verus_only, verifier::external)]
    pub const BROWSER: Self = Self {
        max_partials_per_peer: 8,
        max_entry_bytes: 256 * 1024,
        multipart_window_ms: 5_000,
        max_revisions: 256,
        future_skew_ms: 30_000,
        max_entries_per_stream: 8_192,
        max_stream_bytes: 8 * 1024 * 1024,
        max_streams: 1_024,
        max_parts_per_stream: PARTS_PER_STREAM,
        max_ttl_secs: MAX_TTL_SECS,
    };

    /// An ESP32 leaf (`embedded`): 4 partials per peer, 16 KiB entries,
    /// 3 s — 64 KiB of partial-entry memory per peer at worst; per origin
    /// at most 32 entries and 16 KiB of bodies, so an anchor's `node`
    /// entry (always first in an era) lands and a large tool set does
    /// not take the heap; 4 streams (the leaf's `MAX_ORIGINS`).
    #[cfg_attr(verus_only, verifier::external)]
    pub const EMBEDDED: Self = Self {
        max_partials_per_peer: 4,
        max_entry_bytes: 16 * 1024,
        multipart_window_ms: 3_000,
        max_revisions: 256,
        future_skew_ms: 30_000,
        max_entries_per_stream: 32,
        max_stream_bytes: 16 * 1024,
        max_streams: 4,
        max_parts_per_stream: PARTS_PER_STREAM,
        max_ttl_secs: MAX_TTL_SECS,
    };

    /// `expiry` (unix seconds) held to at most
    /// [`Self::max_ttl_secs`] from `now`.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.clamped(expiry, now)))]
    pub fn clamp_expiry(&self, expiry: u32, now: Now) -> u32 {
        let latest = now
            .unix_secs()
            .saturating_add(u64::from(self.max_ttl_secs))
            .min(u64::from(u32::MAX)) as u32;
        expiry.min(latest)
    }
}

/// The time, passed in. `mono_ms` is a monotonic clock (windows);
/// `unix_ms` is wall-clock time (part expiries, era skew).
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Now {
    /// Monotonic milliseconds, from any fixed origin.
    pub mono_ms: u64,
    /// Unix time in milliseconds.
    pub unix_ms: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl Now {
    #[cfg_attr(verus_only, verus_spec(s => ensures s == self.secs()))]
    fn unix_secs(self) -> u64 {
        self.unix_ms / 1000
    }
}

/// The kinds a receiver keeps. Entries of other kinds are skipped
/// silently (rule 7), multi-part ones without being buffered past their
/// first slice.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KindInterest([u64; 4]);

#[cfg_attr(verus_only, verus_verify)]
impl KindInterest {
    /// Every kind, known or not.
    #[cfg_attr(verus_only, verifier::external)]
    pub const ALL: Self = Self([u64::MAX; 4]);

    /// Only `kinds`.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn only(kinds: &[EntryKind]) -> Self {
        let mut mask = [0u64; 4];
        for kind in kinds {
            mask[usize::from(kind.0 / 64)] |= 1 << (kind.0 % 64);
        }
        Self(mask)
    }

    /// Whether `kind` is kept.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.keeps(kind)))]
    pub fn contains(&self, kind: EntryKind) -> bool {
        self.0[usize::from(kind.0 / 64)] & (1 << (kind.0 % 64)) != 0
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Default for KindInterest {
    #[cfg_attr(verus_only, verifier::external_body)]
    fn default() -> Self {
        Self::ALL
    }
}

/// One announce stream: an origin (its node id) and a scope.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId {
    /// The origin's node id.
    pub origin: u64,
    /// The scope within the origin.
    pub scope: u16,
}

/// A materialized entry.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Its kind.
    pub kind: EntryKind,
    /// Its id.
    pub id: String,
    /// Its JSON body, as the origin signed it.
    pub body: Bytes,
    /// The era in which it was last asserted.
    pub era: u64,
    /// The revision in which it was last asserted.
    pub revision: u32,
    /// When it expires, unix seconds: its part's signed expiry, as
    /// extended by refreshes.
    pub expiry: u32,
}

/// Why an entry left.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalReason {
    /// A tombstone record removed it.
    Tombstone,
    /// Its era ended: the current era's revision 0 is complete and does
    /// not re-assert it.
    EraSweep,
    /// Its expiry passed.
    Expired,
    /// A newer version of it arrived over the stream's local budget
    /// ([`ReceiverProfile::max_entries_per_stream`],
    /// [`ReceiverProfile::max_stream_bytes`]) and was skipped; the
    /// version it superseded is not kept either.
    OverBudget,
    /// Its stream was dropped to make room for another, over
    /// [`ReceiverProfile::max_streams`].
    Evicted,
}

/// What the receiver tells its caller, in order.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiverEvent {
    /// An entry landed or changed. Each is one whole fact: a multi-part
    /// entry appears only once all of it is present.
    EntryUpserted {
        /// The stream.
        stream: StreamId,
        /// The entry's key.
        key: EntryKey,
        /// The entry as it now stands.
        entry: Entry,
        /// Whether it replaced an entry held under the same key.
        replaced: bool,
    },
    /// An entry left.
    EntryRemoved {
        /// The stream.
        stream: StreamId,
        /// The entry's key.
        key: EntryKey,
        /// The entry that left.
        entry: Entry,
        /// Why.
        reason: RemovalReason,
    },
    /// The stream became complete, or stopped being.
    CompletenessChanged {
        /// The stream.
        stream: StreamId,
        /// Whether it is now complete.
        complete: bool,
        /// Its era.
        era: u64,
        /// The highest revision of that era any part or refresh named.
        revision: u32,
    },
}

/// What became of one part.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartVerdict {
    /// Taken in: its records applied (or were older than what is held,
    /// which is not an error), its slice buffered or skipped, or its
    /// refresh applied.
    Accepted,
    /// Already received: nothing changed.
    Duplicate,
    /// Of an era older than the stream's, which still holds something
    /// unexpired (§4).
    StaleEra,
    /// Its own signed expiry has passed.
    Expired,
    /// It contradicts what the origin already said for the same
    /// `(era, revision)`: another `part_count`, or another framing for
    /// the same multi-part entry.
    Inconsistent,
    /// Over a local budget: a revision past
    /// [`ReceiverProfile::max_revisions`].
    OverBudget,
}

/// Counters, all monotonic.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReceiverCounters {
    /// Parts taken in.
    pub parts_accepted: u64,
    /// Parts already received.
    pub parts_duplicate: u64,
    /// Parts of a stale era.
    pub parts_stale_era: u64,
    /// Parts past their own expiry.
    pub parts_expired: u64,
    /// Parts contradicting their `(era, revision)`.
    pub parts_inconsistent: u64,
    /// Parts over a local budget.
    pub parts_over_budget: u64,
    /// Records (or completed multi-part entries) older than what is held
    /// for their entry, so not applied.
    pub records_stale: u64,
    /// Records skipped because their kind is outside the interest.
    pub records_skipped_interest: u64,
    /// Slices skipped because their entry's declared size is over
    /// [`ReceiverProfile::max_entry_bytes`].
    pub slices_skipped_oversize: u64,
    /// Partials dropped because their window passed (rule 10).
    pub partials_expired: u64,
    /// Partials dropped, oldest first, to admit a newer one from the
    /// same peer (rule 7).
    pub partials_evicted: u64,
    /// Partials dropped by a newer era (rule 5).
    pub partials_fenced: u64,
    /// Partials dropped because a newer revision of their entry arrived.
    pub partials_superseded: u64,
    /// Reassembled entries whose record did not hash to the slices'
    /// entry key, dropped.
    pub entries_key_mismatch: u64,
    /// Upserts skipped because the stream was at its entry or byte cap.
    pub records_over_stream_budget: u64,
    /// Streams dropped to make room for another, over
    /// [`ReceiverProfile::max_streams`].
    pub streams_evicted: u64,
}

/// A gap at least this long between two arrivals of a revision's parts
/// is a pause in its flow, not its pace: [`MissingRevision::overdue`]
/// times the flow on the shorter gaps. The repair clients' shortest
/// quiet period (§7).
#[cfg_attr(verus_only, verus_verify)]
pub const FLOW_PAUSE_MS: u64 = 500;

/// One revision whose parts are not all present.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MissingRevision {
    /// The era.
    pub era: u64,
    /// The revision.
    pub revision: u32,
    /// The missing part numbers. When no part of the revision has
    /// arrived, its count is unknown and this is the first `Want`-sized
    /// window, `[0, MAX_WANT_PARTS − 1]`: the answer carries the count.
    pub ranges: Vec<PartRange>,
    /// Whether the revision's `part_count` is known.
    pub count_known: bool,
    /// When the last part of the revision arrived (monotonic ms), if any:
    /// what a repair client times its quiet period from.
    pub last_arrival_ms: Option<u64>,
    /// How long the revision's parts have spent arriving (ms): the gaps
    /// between consecutive arrivals of new parts, leaving out pauses of
    /// [`FLOW_PAUSE_MS`] or more. With [`Self::arrivals`], the pace the
    /// revision flows at — not counting the time it stood still.
    pub flowing_ms: u64,
    /// How many parts of the revision have arrived new (a part marked
    /// missing again and delivered again counts twice).
    pub arrivals: u32,
    /// The highest part number of the revision that has arrived, if any:
    /// how far its flow has come. A missing part below it is a hole; one
    /// above it is the tail, which may still be on its way.
    pub highest_arrived: Option<u16>,
}

impl MissingRevision {
    /// What of this revision a repair client should ask for once its
    /// stream has been quiet for `quiet_ms`, or `None` while nothing is
    /// overdue (review of PR #1617: asking for every missing part after a
    /// fixed quiet period re-requested parts a slow or stalled flood was
    /// still delivering — about five parts resent per part lost).
    ///
    /// Missing parts are overdue once the stream has been quiet as long
    /// as they would take to arrive at the pace the revision's parts have
    /// flowed at ([`Self::flowing_ms`]), held to
    /// `[min_quiet_ms, max_quiet_ms]`: a few parts
    /// lost from a flowing revision are asked for after `min_quiet_ms`; a
    /// revision whose flow paused half-way is not re-requested while the
    /// rest would still be on time; and nothing waits past `max_quiet_ms`.
    /// The holes below the highest part that arrived are timed on their
    /// own count, so they are asked for before the tail beyond it, which
    /// is asked for (with them) on the count of everything missing.
    ///
    /// A revision with fewer than two arrivals, or whose part count is not
    /// known, has no pace: everything it misses is overdue after
    /// `min_quiet_ms`.
    #[must_use]
    pub fn overdue(&self, quiet_ms: u64, min_quiet_ms: u64, max_quiet_ms: u64) -> Option<Self> {
        let max_quiet_ms = max_quiet_ms.max(min_quiet_ms);
        if !self.count_known || self.arrivals < 2 {
            return (quiet_ms >= min_quiet_ms).then(|| self.clone());
        }
        let gaps = u64::from(self.arrivals - 1);
        let wait = |parts: usize| {
            (self.flowing_ms.saturating_mul(parts as u64) / gaps).clamp(min_quiet_ms, max_quiet_ms)
        };
        let count = |ranges: &[PartRange]| ranges.iter().map(PartRange::len).sum::<usize>();
        if quiet_ms >= wait(count(&self.ranges)) {
            return Some(self.clone());
        }
        let highest = self.highest_arrived?;
        let holes: Vec<PartRange> = self
            .ranges
            .iter()
            .filter(|r| r.first < highest)
            .map(|r| PartRange::new(r.first, r.last.min(highest - 1)))
            .collect();
        (!holes.is_empty() && quiet_ms >= wait(count(&holes))).then(|| Self {
            ranges: holes,
            ..self.clone()
        })
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug)]
struct Bitmap {
    part_count: u16,
    bits: Vec<u64>,
    have: u32,
    last_arrival_ms: Option<u64>,
    last_new_ms: Option<u64>,
    flowing_ms: u64,
    arrivals: u32,
    highest_arrived: Option<u16>,
    /// Whether something this revision said has expired here, so that its
    /// parts count as never received ([`StreamState::lapse`]).
    lapsed: bool,
}

#[cfg_attr(verus_only, verus_verify)]
impl Bitmap {
    #[cfg_attr(verus_only, verus_spec(b => ensures b.wf(), b.part_count == part_count, b.have == 0, forall|p: int| !#[trigger] b.owns(p)))]
    fn new(part_count: u16) -> Self {
        let bitmap = Self {
            part_count,
            bits: vec![0; usize::from(part_count).div_ceil(64)],
            have: 0,
            last_arrival_ms: None,
            last_new_ms: None,
            flowing_ms: 0,
            arrivals: 0,
            highest_arrived: None,
            lapsed: false,
        };
        #[cfg(verus_only)]
        proof! {
            zeros_none(bitmap.bits@, part_count as nat);
            assert forall|p: int| !#[trigger] bitmap.owns(p) by { if 0 <= p < part_count { zero_bit((p % 64) as u64); assert(bitmap.bits@[p / 64] == 0); } }
        }
        bitmap
    }

    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.wf(), part < self.part_count,
        ensures r == bit(self.bits@, part as int),
    ))]
    fn get(&self, part: u16) -> bool {
        let i = usize::from(part);
        self.bits[i / 64] & (1 << (i % 64)) != 0
    }

    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), part < old(self).part_count,
        ensures final(self).wf(), *final(self) == (Bitmap { bits: final(self).bits, have: final(self).have, ..*old(self) }),
            forall|p: int| #[trigger] final(self).owns(p) ==> old(self).owns(p) || p == part,
    ))]
    fn set(&mut self, part: u16) {
        let i = usize::from(part);
        if self.bits[i / 64] & (1 << (i % 64)) == 0 {
            #[cfg(verus_only)]
            proof! {
                let new = self.bits@.update(i as int / 64, self.bits@[i as int / 64] | (1u64 << ((i % 64) as u64)));
                bit_written(self.bits@, new, i as int, true);
                count_add(bits_of(self.bits@), bits_of(new), self.part_count as nat, i as int);
            }
            self.bits[i / 64] |= 1 << (i % 64);
            self.have += 1;
        }
    }

    /// Part `part` arrived at `now_ms`: held, and counted in the
    /// revision's flow (a part already held only moves the last arrival).
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), part < old(self).part_count,
        ensures final(self).wf(), final(self).part_count == old(self).part_count,
            forall|p: int| #[trigger] final(self).owns(p) ==> old(self).owns(p) || p == part,
    ))]
    fn arrive(&mut self, part: u16, now_ms: u64) {
        let had = self.have;
        self.set(part);
        if self.have > had {
            self.arrivals = self.arrivals.saturating_add(1);
            if let Some(gap) = self.last_new_ms.map(|last| now_ms.saturating_sub(last)) {
                if gap < FLOW_PAUSE_MS {
                    self.flowing_ms = self.flowing_ms.saturating_add(gap);
                }
            }
            self.last_new_ms = Some(now_ms);
            self.highest_arrived = Some(self.highest_arrived.map_or(part, |h| h.max(part)));
        }
        self.last_arrival_ms = Some(now_ms);
    }

    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), part < old(self).part_count,
        ensures final(self).wf(), final(self).part_count == old(self).part_count, final(self).full() ==> old(self).full(),
            forall|p: int| #[trigger] final(self).owns(p) ==> old(self).owns(p),
    ))]
    fn clear(&mut self, part: u16) {
        let i = usize::from(part);
        if self.bits[i / 64] & (1 << (i % 64)) != 0 {
            #[cfg(verus_only)]
            proof! {
                count_le(bits_of(self.bits@), self.part_count as nat);
                let new = self.bits@.update(i as int / 64, self.bits@[i as int / 64] & !(1u64 << ((i % 64) as u64)));
                bit_written(self.bits@, new, i as int, false);
                count_add(bits_of(new), bits_of(self.bits@), self.part_count as nat, i as int);
            }
            self.bits[i / 64] &= !(1 << (i % 64));
            self.have -= 1;
        }
    }

    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.full()))]
    fn is_full(&self) -> bool {
        self.have == u32::from(self.part_count)
    }

    /// The runs of missing parts, ascending. Whole words that are all
    /// held or all missing are stepped over at once.
    ///
    /// THEOREM. For a bitmap that satisfies its invariant, a part number lies in one of
    /// these ranges if and only if it is below `part_count` and the bitmap does not hold
    /// it. The ranges are ascending, none is inverted, and a held part lies between each
    /// two. This ends and does not panic.
    #[cfg_attr(verus_only, verus_spec(ranges =>
        requires self.wf(),
        ensures unheld(ranges@, self.bits@, self.part_count as int), ascending(ranges@), apart(ranges@), below(ranges@, self.part_count as int),
    ))]
    fn missing_ranges(&self) -> Vec<PartRange> {
        let count = u32::from(self.part_count);
        let mut ranges = Vec::new();
        let mut start: Option<u32> = None;
        let mut part = 0u32;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                self.wf(), count == self.part_count, part <= count,
                scanned(ranges@, start, self.bits@, part as int),
            decreases count - part,
        ))]
        while part < count {
            #[cfg(verus_only)]
            proof_decl! { let ghost (ranges0, start0) = (ranges@, start); }
            let word = self.bits[(part / 64) as usize];
            let whole = part.is_multiple_of(64) && part + 64 <= count;
            let (held, step) = if whole && (word == 0 || word == u64::MAX) {
                (word == u64::MAX, 64)
            } else {
                (word & (1 << (part % 64)) != 0, 1)
            };
            #[cfg(verus_only)]
            proof! {
                assert forall|p: int| part <= p < part + step implies #[trigger] bit(self.bits@, p) == held by {
                    whole_word((p % 64) as u64);
                    assert(p / 64 == part / 64);
                }
            }
            match (held, start) {
                (false, None) => start = Some(part),
                (true, Some(first)) => {
                    ranges.push(PartRange::new(first as u16, (part - 1) as u16));
                    start = None;
                }
                _ => {}
            }
            #[cfg(verus_only)]
            proof! { scan(ranges0, start0, self.bits@, part as int, held, step as int, ranges@, start); }
            part += step;
        }
        if let Some(first) = start {
            #[cfg(verus_only)]
            proof! { names_push(ranges@, PartRange { first: first as u16, last: (count - 1) as u16 }); }
            ranges.push(PartRange::new(first as u16, (count - 1) as u16));
        }
        ranges
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug)]
struct Tombstone {
    era: u64,
    revision: u32,
    expiry: u32,
}

/// Whether `known` has `key` at `version` or later, until `until` or later.
#[cfg_attr(verus_only, verus_spec(r =>
    requires hash_map_inv(known),
    ensures r == has(known@, *key, version, until as int),
))]
fn knows(
    known: &HashMap<EntryKey, Tombstone>,
    key: &EntryKey,
    version: (u64, u32),
    until: u32,
) -> bool {
    #[cfg(verus_only)]
    proof! { broadcast use all_keys; }
    known.get(key).is_some_and(
        #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (!newer(version, (t.era, t.revision)) && t.expiry >= until)))]
        |t: &Tombstone| (t.era, t.revision) >= version && t.expiry >= until,
    )
}

/// The revisions of `era` that said what of `known` has expired at `secs`.
#[cfg_attr(verus_only, verus_spec(revisions =>
    requires hash_map_inv(known),
    ensures expired_named(known@, era, secs, revisions@),
))]
fn expired_revisions(known: &HashMap<EntryKey, Tombstone>, era: u64, secs: u64) -> Vec<u32> {
    #[cfg(verus_only)]
    proof! { broadcast use all_keys; }
    let expired = known.values().filter(
        #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (t.era == era && t.expiry <= secs)))]
        |t: &&Tombstone| t.era == era && u64::from(t.expiry) <= secs,
    );
    let revisions: Vec<u32> = expired
        .map(
            #[cfg_attr(verus_only, verus_spec(r: u32 => ensures r == t.revision))]
            |t: &Tombstone| t.revision,
        )
        .collect();
    #[cfg(verus_only)]
    proof! {
        let all = IteratorSpec::remaining(&filter_iter(expired));
        values_refs(known@, all);
        assert forall|k: EntryKey| #[trigger] known@.contains_key(k) && known@[k].era == era && known@[k].expiry <= secs implies revisions@.contains(known@[k].revision) by {
            let i = choose|i: int| 0 <= i < all.len() && *#[trigger] all[i] == known@[k];
            kept_is_there(all, filter_keep(expired), IteratorSpec::remaining(&expired), i);
            let j = choose|j: int| 0 <= j < IteratorSpec::remaining(&expired).len() && IteratorSpec::remaining(&expired)[j] == all[i];
            assert(revisions@[j] == known@[k].revision);
        }
    }
    revisions
}

/// The revision and the expiry `known` has for `key`, if it is of `era`; else
/// zeros.
#[cfg_attr(verus_only, verus_spec(r =>
    requires hash_map_inv(known),
    ensures r.0 == said_in(known@, *key, era), r.1 == until_in(known@, *key, era),
))]
fn known_in(known: &HashMap<EntryKey, Tombstone>, key: &EntryKey, era: u64) -> (u32, u32) {
    #[cfg(verus_only)]
    proof! { broadcast use all_keys; }
    match known.get(key) {
        Some(t) if t.era == era => (t.revision, t.expiry),
        _ => (0, 0),
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
struct StreamState {
    era: u64,
    era_from_future: bool,
    /// The latest expiry any part of the current era carried: until it
    /// passes, the era is held and a lower one is refused.
    era_seen_until: u32,
    revisions: BTreeMap<u32, Bitmap>,
    /// The `part_count`s of `revisions`, summed
    /// ([`ReceiverProfile::max_parts_per_stream`]).
    tracked_parts: usize,
    highest_revision: u32,
    /// Where the stream sits in the eviction order
    /// ([`ReceiverProfile::max_streams`]).
    rank: Rank,
    entries: HashMap<EntryKey, Entry>,
    /// The body bytes of `entries`.
    held_bytes: usize,
    tombstones: HashMap<EntryKey, Tombstone>,
    /// Records this receiver skipped over a local budget (the stream's
    /// entry or byte cap, an entry over `max_entry_bytes`), with the
    /// version and expiry they were asserted at: while any stands the
    /// stream is not complete, since what the origin asserts for them is
    /// not held (decision 2). Kept like an entry: superseded by a newer
    /// record of its key, swept with its era, expired with its part.
    refused: HashMap<EntryKey, Tombstone>,
    /// What is remembered of keys apart from that, so that a late, older
    /// record cannot bring an entry back: removals that arrived with the
    /// stream at its entry cap, of keys it did not hold; and versions known
    /// of a key until later than the record that replaced them, or that
    /// they arrived after, expires. An entry of the key may be held, at that
    /// version or a newer one. Unlike a refusal, none of these keeps the
    /// stream incomplete: the origin asserts nothing by it.
    /// Bounded together with `refused`; ends with its era or its expiry.
    removed_unheld: HashMap<EntryKey, Tombstone>,
    /// Set to its era when a refusal or a removal could not be remembered
    /// past `max_entries_per_stream`: the stream stays incomplete until the
    /// era ends.
    refused_overflow: Option<u64>,
    /// Multi-part entries of this era skipped for interest, so their
    /// later slices are not buffered either.
    skipped: HashSet<(EntryKey, u32)>,
    complete: bool,
    swept: bool,
    /// Whether some revision has lapsed ([`Bitmap::lapsed`]).
    lapsed: bool,
}

/// The key of `record` in `scope`.
#[cfg_attr(verus_only, verus_spec(key => ensures key == key_in(*record, scope)))]
fn key_of(record: &EntryRecord<'_>, scope: u16) -> EntryKey {
    record.entry_key(scope)
}

/// Take `id` out of a peer's queue.
// Its body is not checked: Verus's `VecDeque::retain` has a contract that does not say what leaves.
#[cfg_attr(verus_only, verus_spec(ensures
        forall|i: int| 0 <= i < final(queue)@.len() ==> old(queue)@.contains(#[trigger] final(queue)@[i]) && final(queue)@[i] != id,
))]
#[cfg_attr(verus_only, verifier::external_body)]
fn forget_partial(queue: &mut VecDeque<PartialId>, id: PartialId) {
    queue.retain(|other: &PartialId| *other != id);
}

/// A stream's place in the eviction order: one holding no entry before
/// one that does, then the least recently touched first.
type Rank = (bool, u64);

/// Count one more. A `u64` that goes up by one at a time does not overflow.
#[cfg_attr(verus_only, verus_spec(ensures true))]
#[cfg_attr(verus_only, verifier::external_body)]
fn bump(counter: &mut u64) {
    *counter += 1;
}

/// Sort keys, so that events come in the same order on every run. The proof
/// takes it that sorting keeps the elements, and claims nothing of the order.
#[cfg_attr(verus_only, verus_spec(ensures final(keys)@.to_multiset() == old(keys)@.to_multiset()))]
#[cfg_attr(verus_only, verifier::external_body)]
fn sort_keys<K: Ord>(keys: &mut [K]) {
    keys.sort();
}

/// Sort entries by their keys, as [`sort_keys`] does.
#[cfg_attr(verus_only, verus_spec(ensures final(entries)@.to_multiset() == old(entries)@.to_multiset()))]
#[cfg_attr(verus_only, verifier::external_body)]
fn sort_by_key(entries: &mut [(EntryKey, Entry)]) {
    entries.sort_by_key(|(key, _)| *key);
}

#[cfg_attr(verus_only, verus_verify)]
impl StreamState {
    #[cfg_attr(verus_only, verus_spec(s =>
        ensures
            s.era == era, s.maps_ok(), s.revisions_ok(*profile), s.eras_ok(), s.settled(), !s.swept, s.era_seen_until == 0,
            s.revisions@ == Map::<u32, Bitmap>::empty(), s.entries@ == Map::<EntryKey, Entry>::empty(), s.held_bytes == 0,
            s.tombstones@ == Map::<EntryKey, Tombstone>::empty(), s.refused@ == Map::<EntryKey, Tombstone>::empty(),
            s.removed_unheld@ == Map::<EntryKey, Tombstone>::empty(), !s.complete, s.refused_overflow is None,
    ))]
    fn new(era: u64, now: Now, profile: &ReceiverProfile) -> Self {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        Self {
            era,
            era_from_future: era > now.unix_ms.saturating_add(profile.future_skew_ms),
            era_seen_until: 0,
            revisions: BTreeMap::new(),
            tracked_parts: 0,
            highest_revision: 0,
            rank: (false, 0),
            entries: HashMap::new(),
            held_bytes: 0,
            tombstones: HashMap::new(),
            refused: HashMap::new(),
            removed_unheld: HashMap::new(),
            refused_overflow: None,
            skipped: HashSet::new(),
            complete: false,
            swept: false,
            lapsed: false,
        }
    }

    /// Whether nothing of the current era is held any more: every entry,
    /// tombstone and part of it has expired.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.maps_ok(),
        ensures r == self.has_lapsed(now.secs()),
    ))]
    fn lapsed(&self, now: Now) -> bool {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let secs = now.unix_secs();
        let (mut entries, mut tombstones) = (self.entries.values(), self.tombstones.values());
        #[cfg(verus_only)]
        proof! {
            values_refs(self.entries@, IteratorSpec::remaining(&entries));
            values_refs(self.tombstones@, IteratorSpec::remaining(&tombstones));
        }
        u64::from(self.era_seen_until) <= secs
            && entries.all(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (e.expiry <= secs)))]
                |e: &Entry| u64::from(e.expiry) <= secs,
            )
            && tombstones.all(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (t.expiry <= secs)))]
                |t: &Tombstone| u64::from(t.expiry) <= secs,
            )
    }

    #[cfg_attr(verus_only, verus_spec(
        requires old(self).maps_ok(), old(self).held_bytes == total(old(self).entries@), old(self).held_bytes + len(entry) <= usize::MAX,
        ensures
            *final(self) == (StreamState { entries: final(self).entries, held_bytes: final(self).held_bytes, ..*old(self) }),
            final(self).maps_ok(), final(self).entries@ == old(self).entries@.insert(key, entry), final(self).held_bytes == total(final(self).entries@),
            final(self).held_bytes == old(self).held_bytes + len(entry) - (if old(self).entries@.contains_key(key) { len(old(self).entries@[key]) } else { 0 }),
    ))]
    fn insert_entry(&mut self, key: EntryKey, entry: Entry) -> bool {
        #[cfg(verus_only)]
        proof! {
            broadcast use all_keys;
            total_insert(self.entries@, key, entry); total_nonneg(self.entries@); total_nonneg(self.entries@.remove(key));
            if self.entries@.contains_key(key) { total_remove(self.entries@, key); }
        }
        self.held_bytes += entry.body.len();
        match self.entries.insert(key, entry) {
            Some(old) => {
                self.held_bytes -= old.body.len();
                true
            }
            None => false,
        }
    }

    #[cfg_attr(verus_only, verus_spec(gone =>
        requires old(self).maps_ok(), old(self).held_bytes == total(old(self).entries@),
        ensures
            *final(self) == (StreamState { entries: final(self).entries, held_bytes: final(self).held_bytes, ..*old(self) }),
            final(self).maps_ok(), final(self).entries@ == old(self).entries@.remove(*key), final(self).held_bytes == total(final(self).entries@),
            final(self).held_bytes <= old(self).held_bytes, gone is Some <==> old(self).entries@.contains_key(*key),
            gone is Some ==> gone->0 == old(self).entries@[*key],
    ))]
    fn remove_entry(&mut self, key: &EntryKey) -> Option<Entry> {
        #[cfg(verus_only)]
        proof! {
            broadcast use all_keys;
            total_nonneg(self.entries@.remove(*key));
            if self.entries@.contains_key(*key) { total_remove(self.entries@, *key); } else { assert(self.entries@.remove(*key) =~= self.entries@); }
        }
        let old = self.entries.remove(key)?;
        self.held_bytes -= old.body.len();
        Some(old)
    }

    /// Whether a record of `key` at `version` is no news: a tombstone,
    /// entry, refusal or removal at that version or later is held.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.maps_ok(),
        ensures r == self.stale(*key, version),
    ))]
    fn is_stale(&self, key: &EntryKey, version: (u64, u32)) -> bool {
        self.is_known(key, version, 0)
    }

    /// Whether `key` is known at `version` or later, and that until `until`
    /// or later.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.maps_ok(),
        ensures r == self.knows_at(*key, version, until as int),
    ))]
    fn is_known(&self, key: &EntryKey, version: (u64, u32), until: u32) -> bool {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        knows(&self.tombstones, key, version, until)
            || knows(&self.refused, key, version, until)
            || knows(&self.removed_unheld, key, version, until)
            || self
                .entries
                .get(key)
                .is_some_and(
                    #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (!newer(version, (e.era, e.revision)) && e.expiry >= until)))]
                    |e: &Entry| (e.era, e.revision) >= version && e.expiry >= until,
                )
    }

    /// The latest revision in which something is known of `key` in the current
    /// era, and until when something is: zeros if nothing is. (Of an older
    /// era nothing need be known: none of its records is taken in any more.)
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.maps_ok(),
        ensures r.0 == self.said(*key), r.1 == self.until(*key),
    ))]
    fn known(&self, key: &EntryKey) -> (u32, u32) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let era = self.era;
        let entry = match self.entries.get(key) {
            Some(e) if e.era == era => (e.revision, e.expiry),
            _ => (0, 0),
        };
        let removal = known_in(&self.tombstones, key, era);
        let refusal = known_in(&self.refused, key, era);
        let remembered = known_in(&self.removed_unheld, key, era);
        (
            entry.0.max(removal.0).max(refusal.0).max(remembered.0),
            entry.1.max(removal.1).max(refusal.1).max(remembered.1),
        )
    }

    /// Remember that `key` is known at `version` until `expiry`, or at a later
    /// one and until later if that is remembered already. Past the bound on
    /// what is remembered the stream is not complete until the era ends.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).maps_ok(), old(self).refused@.len() + old(self).removed_unheld@.len() <= profile.max_entries_per_stream,
        ensures
            *final(self) == (StreamState { removed_unheld: final(self).removed_unheld, refused_overflow: final(self).refused_overflow, ..*old(self) }),
            final(self).maps_ok(), final(self).refused@.len() + final(self).removed_unheld@.len() <= profile.max_entries_per_stream,
            final(self).remembered(*old(self), key, version, expiry),
    ))]
    fn remember(
        &mut self,
        key: EntryKey,
        version: (u64, u32),
        expiry: u32,
        profile: &ReceiverProfile,
    ) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let mut known = Tombstone {
            era: version.0,
            revision: version.1,
            expiry,
        };
        match self.removed_unheld.get(&key) {
            Some(held) => {
                known.expiry = expiry.max(held.expiry);
                if (held.era, held.revision) > version {
                    known.era = held.era;
                    known.revision = held.revision;
                }
            }
            None => {
                if !self.may_remember(profile) {
                    self.refused_overflow = Some(version.0);
                    return;
                }
            }
        }
        self.removed_unheld.insert(key, known);
    }

    /// Whether one more refusal or removal of a key can be remembered.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.maps_ok(), self.refused@.len() + self.removed_unheld@.len() <= profile.max_entries_per_stream,
        ensures r == (self.refused@.len() + self.removed_unheld@.len() < profile.max_entries_per_stream),
    ))]
    fn may_remember(&self, profile: &ReceiverProfile) -> bool {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        self.refused.len() + self.removed_unheld.len() < profile.max_entries_per_stream
    }

    /// A refresh of `(era, revision)`: every entry of that era up to that
    /// revision, and what is remembered of others, is held until `expiry`. A
    /// refusal is extended like the entry it stands for: the origin still
    /// asserts it.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).maps_ok(),
        ensures final(self).refreshed(*old(self), (era, revision), expiry),
    ))]
    #[cfg_attr(verus_only, verifier::external_body)]
    fn extend(&mut self, era: u64, revision: u32, expiry: u32) {
        for entry in self.entries.values_mut() {
            if entry.era == era && entry.revision <= revision {
                entry.expiry = entry.expiry.max(expiry);
            }
        }
        for tombstone in self
            .tombstones
            .values_mut()
            .chain(self.refused.values_mut())
            .chain(self.removed_unheld.values_mut())
        {
            if tombstone.era == era && tombstone.revision <= revision {
                tombstone.expiry = tombstone.expiry.max(expiry);
            }
        }
    }

    /// Something that `revisions` said has expired here while the stream
    /// stands: the refreshes that kept it alive elsewhere were missed. What is
    /// gone cannot keep an older record out any more, nor can a stream without
    /// it be complete, so those revisions count as never received.
    ///
    /// They are not asked for yet ([`Self::ask_again`]): most often the origin
    /// is gone, and the rest of the stream is about to expire as well.
    #[cfg_attr(verus_only, verus_spec(
        requires btree_map_inv(&old(self).revisions),
        ensures
            *final(self) == (StreamState { revisions: final(self).revisions, lapsed: final(self).lapsed, ..*old(self) }),
            btree_map_inv(&final(self).revisions), final(self).same_revisions(*old(self)),
            forall|r: u32| #[trigger] final(self).revisions@.contains_key(r) ==>
                final(self).revisions@[r] == (Bitmap { lapsed: final(self).revisions@[r].lapsed, ..old(self).revisions@[r] }),
            forall|i: int, p: int| 0 <= i < revisions@.len() ==> !#[trigger] final(self).owns(#[trigger] revisions@[i], p),
    ))]
    fn lapse(&mut self, revisions: &[u32]) {
        #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    it.seq().len() == revisions@.len(), forall|i: int| 0 <= i < revisions@.len() ==> *#[trigger] it.seq()[i] == revisions@[i],
                    *self == (StreamState { revisions: self.revisions, lapsed: self.lapsed, ..*old(self) }),
                    btree_map_inv(&self.revisions), self.same_revisions(*old(self)),
                    forall|r: u32| #[trigger] self.revisions@.contains_key(r) ==> self.revisions@[r] == (Bitmap { lapsed: self.revisions@[r].lapsed, ..old(self).revisions@[r] }),
                    forall|i: int, p: int| 0 <= i < it.index() ==> !#[trigger] self.owns(#[trigger] revisions@[i], p),
        ))]
        for revision in revisions {
            #[cfg(verus_only)]
            proof_decl! { let ghost before = *self; }
            if let Some(bitmap) = self.revisions.get_mut(revision) {
                bitmap.lapsed = true;
                self.lapsed = true;
            }
            #[cfg(verus_only)]
            proof! {
                self.one_changed(before, *old(self), *revision);
                assert forall|i: int, p: int| 0 <= i < it.index() + 1 implies !#[trigger] self.owns(#[trigger] revisions@[i], p) by { if i < it.index() { assert(!before.owns(revisions@[i], p)); } }
            }
        }
    }

    /// The stream was heard of again in its era, so there is someone to ask:
    /// the parts of the lapsed revisions are missing from now on.
    #[cfg_attr(verus_only, verus_spec(
        requires btree_map_inv(&old(self).revisions), forall|r: u32| #[trigger] old(self).revisions@.contains_key(r) ==> old(self).revisions@[r].wf(),
        ensures
            *final(self) == (StreamState { revisions: final(self).revisions, lapsed: false, ..*old(self) }),
            btree_map_inv(&final(self).revisions), final(self).same_revisions(*old(self)),
            forall|r: u32| #[trigger] final(self).revisions@.contains_key(r) ==> final(self).revisions@[r].wf()
                && (!old(self).revisions@[r].lapsed ==> final(self).revisions@[r] == old(self).revisions@[r])
                && (final(self).revisions@[r].full() ==> old(self).revisions@[r].full()),
    ))]
    fn ask_again(&mut self) {
        #[cfg_attr(verus_only, verus_spec(
                invariant
                    *self == (StreamState { revisions: self.revisions, ..*old(self) }),
                    btree_map_inv(&self.revisions), self.same_revisions(*old(self)),
                    forall|r: u32| #[trigger] self.revisions@.contains_key(r) ==> self.revisions@[r].wf()
                        && (!old(self).revisions@[r].lapsed ==> self.revisions@[r] == old(self).revisions@[r])
                        && (self.revisions@[r].full() ==> old(self).revisions@[r].full()),
        ))]
        for revision in 0..=self.highest_revision {
            #[cfg(verus_only)]
            proof_decl! { let ghost before = *self; }
            if let Some(bitmap) = self.revisions.get_mut(&revision) {
                if bitmap.lapsed {
                    #[cfg(verus_only)]
                    proof! { count_le(bits_of(bitmap.bits@), bitmap.part_count as nat); }
                    *bitmap = Bitmap::new(bitmap.part_count);
                }
            }
            #[cfg(verus_only)]
            proof! { self.one_changed(before, *old(self), revision); }
        }
        self.lapsed = false;
    }

    #[cfg_attr(verus_only, verus_spec(r =>
        requires btree_map_inv(&self.revisions),
        ensures r ==> self.refused_overflow is None && self.whole(),
    ))]
    fn compute_complete(&self) -> bool {
        let mut all = 0..=self.highest_revision;
        #[cfg(verus_only)]
        proof_decl! { let ghost numbers = IteratorSpec::remaining(&all); }
        let whole = all.all(
            #[cfg_attr(verus_only, verus_spec(b: bool =>
                requires btree_map_inv(&self.revisions),
                ensures b ==> self.revisions@.contains_key(r) && self.revisions@[r].full() && !self.revisions@[r].lapsed))]
            |r: u32| {
                self.revisions.get(&r).is_some_and(
                    #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (x.full() && !x.lapsed)))]
                    |x: &Bitmap| x.is_full() && !x.lapsed,
                )
            },
        );
        #[cfg(verus_only)]
        proof! { if whole { assert forall|r: u32| r <= self.highest_revision implies #[trigger] self.revisions@.contains_key(r) && self.revisions@[r].full() && !self.revisions@[r].lapsed by { assert(numbers.len() == self.highest_revision + 1); assert(numbers[r as int] == r); } } }
        self.refused.is_empty() && self.refused_overflow.is_none() && whole
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct PartialId {
    stream: StreamId,
    key: EntryKey,
    era: u64,
    revision: u32,
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
struct Partial {
    owner: u64,
    opened_ms: u64,
    seq: u64,
    slice_count: u16,
    entry_len: u32,
    slices: Vec<Option<(u16, Bytes)>>,
    received: u16,
    min_expiry: u32,
}

/// The receiver: every announce stream this node hears, and the partial
/// multi-part entries in flight from every peer. See the module docs.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
pub struct CapPartReceiver {
    profile: ReceiverProfile,
    interest: KindInterest,
    streams: HashMap<StreamId, StreamState>,
    /// Every held stream by [`Rank`]: the first is the next to evict.
    order: BTreeSet<(Rank, StreamId)>,
    /// The held streams that are not complete.
    incomplete: BTreeSet<StreamId>,
    /// The touch clock behind [`Rank`].
    touches: u64,
    partials: HashMap<PartialId, Partial>,
    by_peer: HashMap<u64, VecDeque<PartialId>>,
    next_seq: u64,
    events: Vec<ReceiverEvent>,
    counters: ReceiverCounters,
    /// The unix second [`Self::tick`] last swept the streams for.
    swept_secs: Option<u64>,
}

#[cfg_attr(verus_only, verus_verify)]
impl CapPartReceiver {
    /// A receiver under `profile`, keeping every kind.
    #[cfg_attr(verus_only, verus_spec(rx =>
        requires profile.fits_usize(),
        ensures rx.wf(),
    ))]
    pub fn new(profile: ReceiverProfile) -> Self {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        Self {
            profile,
            interest: KindInterest::default(),
            streams: HashMap::new(),
            order: BTreeSet::new(),
            incomplete: BTreeSet::new(),
            touches: 0,
            partials: HashMap::new(),
            by_peer: HashMap::new(),
            next_seq: 0,
            events: Vec::new(),
            counters: ReceiverCounters::default(),
            swept_secs: None,
        }
    }

    /// Keep only the kinds in `interest`.
    #[cfg_attr(verus_only, verus_spec(rx =>
        requires self.wf(),
        ensures rx.wf(), rx.thinner(self), rx.undisturbed(self),
    ))]
    pub fn with_interest(mut self, interest: KindInterest) -> Self {
        self.interest = interest;
        self
    }

    /// The profile.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn profile(&self) -> &ReceiverProfile {
        &self.profile
    }

    /// The counters.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn counters(&self) -> ReceiverCounters {
        self.counters
    }

    /// Drain the queued events, oldest first.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(),
        ensures final(self).wf(), final(self).thinner(*old(self)), final(self).undisturbed(*old(self)),
    ))]
    pub fn take_events(&mut self) -> Vec<ReceiverEvent> {
        core::mem::take(&mut self.events)
    }

    /// The streams held.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn streams(&self) -> impl Iterator<Item = StreamId> + '_ {
        self.streams.keys().copied()
    }

    /// The held streams that are not complete (§5), in order: the only
    /// ones [`Self::missing`] can name anything of.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn incomplete_streams(&self) -> impl Iterator<Item = StreamId> + '_ {
        self.incomplete.iter().copied()
    }

    /// The stream's current era and the highest revision of it named.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn era(&self, stream: StreamId) -> Option<(u64, u32)> {
        self.streams
            .get(&stream)
            .map(|s| (s.era, s.highest_revision))
    }

    /// Whether the stream is complete (§5).
    #[cfg_attr(verus_only, verifier::external)]
    pub fn is_complete(&self, stream: StreamId) -> bool {
        self.streams.get(&stream).is_some_and(|s| s.complete)
    }

    /// One materialized entry.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn entry(&self, stream: StreamId, key: EntryKey) -> Option<&Entry> {
        self.streams.get(&stream)?.entries.get(&key)
    }

    /// The stream's materialized entries.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn entries(&self, stream: StreamId) -> impl Iterator<Item = (&EntryKey, &Entry)> + '_ {
        self.streams
            .get(&stream)
            .into_iter()
            .flat_map(|s| s.entries.iter())
    }

    /// Whether part `part_number` of `(era, revision)` on `stream` was
    /// received (refreshes are never "held": each carries its own
    /// expiry). A caller may drop such a part before verifying it — the
    /// held copy was verified — which is the per-part dedup of §3.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn holds_part(&self, stream: StreamId, era: u64, revision: u32, part_number: u16) -> bool {
        self.streams.get(&stream).is_some_and(|s| {
            s.era == era
                && s.revisions
                    .get(&revision)
                    .is_some_and(|b| !b.lapsed && part_number < b.part_count && b.get(part_number))
        })
    }

    /// Entry body bytes `stream` holds.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn stream_bytes(&self, stream: StreamId) -> usize {
        self.streams.get(&stream).map_or(0, |s| s.held_bytes)
    }

    /// Partial entries `peer` has open.
    pub fn partial_count(&self, peer: u64) -> usize {
        self.by_peer.get(&peer).map_or(0, VecDeque::len)
    }

    /// Bytes buffered in partial entries, over every peer.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn partial_bytes(&self) -> usize {
        self.partials
            .values()
            .flat_map(|p| p.slices.iter().flatten())
            .map(|(_, data)| data.len())
            .sum()
    }

    /// Take in one **verified** part, delivered by session peer `peer`,
    /// from the origin whose node id is `origin`.
    ///
    /// THEOREM. While anything held of a stream has not expired, a part of an
    /// older era changes nothing known of it. Otherwise an entry held afterwards
    /// was held before at the same version, or has the version of the part, and
    /// that is newer than what was known of the entry. This does not panic, and
    /// it keeps the invariant.
    ///
    /// A stream remembers a removal until some time when it holds no entry for
    /// the key of that version or older, and takes none in before then. A part
    /// that is not of an older era leaves every removal remembered that was,
    /// until the same time or later, or the stream says that it could not
    /// remember one. A removal that an accepted part brings, of a kind this
    /// receiver keeps, is remembered until the part expires, unless the part
    /// also has an upsert of the entry or the stream held the entry at the
    /// part's version already.
    #[cfg_attr(verus_only, verus_spec(verdict =>
        requires old(self).wf(), part.in_range(),
        ensures
            final(self).wf(),
            final(self).received(*old(self), StreamId { origin, scope: part.header.scope },
                (part.header.era, part.header.revision), now.secs(), verdict == PartVerdict::Accepted),
            verdict == PartVerdict::Accepted ==> final(self).buried(*old(self), StreamId { origin, scope: part.header.scope }, *part, now),
            final(self).regains(*old(self), StreamId { origin, scope: part.header.scope }, *part),
    ))]
    pub fn receive(&mut self, peer: u64, origin: u64, part: &Part<'_>, now: Now) -> PartVerdict {
        self.expire_partials(now);
        // The clock stepped back: this part may expire by the second last
        // swept, which has to be swept again when it comes round.
        if self
            .swept_secs
            .is_some_and(|swept: u64| swept > now.unix_secs())
        {
            self.swept_secs = None;
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost calm = *self; }
        let verdict = self.receive_inner(peer, origin, part, now);
        let counter = match verdict {
            PartVerdict::Accepted => &mut self.counters.parts_accepted,
            PartVerdict::Duplicate => &mut self.counters.parts_duplicate,
            PartVerdict::StaleEra => &mut self.counters.parts_stale_era,
            PartVerdict::Expired => &mut self.counters.parts_expired,
            PartVerdict::Inconsistent => &mut self.counters.parts_inconsistent,
            PartVerdict::OverBudget => &mut self.counters.parts_over_budget,
        };
        bump(counter);
        #[cfg(verus_only)]
        proof! { self.received_calm(calm, *old(self), StreamId { origin, scope: part.header.scope }, (part.header.era, part.header.revision), now.secs(), verdict == PartVerdict::Accepted); }
        #[cfg(verus_only)]
        proof! {
            let s = StreamId { origin, scope: part.header.scope };
            assert(calm.streams@.contains_key(s) ==> calm.streams@[s].same_known(old(self).streams@[s]));
            assert(verdict == PartVerdict::Accepted ==> self.buried(calm, s, *part, now));
            assert(calm.interest == old(self).interest);
            assert forall|k: EntryKey, w: (u64, u32)| calm.streams@.contains_key(s) && #[trigger] calm.streams@[s].holds_at(k, w)
                implies old(self).streams@.contains_key(s) && old(self).streams@[s].holds_at(k, w) by {}
        }
        verdict
    }

    #[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause)]
    #[cfg_attr(verus_only, verifier::spinoff_prover)]
    #[cfg_attr(verus_only, verifier::rlimit(100))]
    #[cfg_attr(verus_only, verus_spec(verdict =>
        requires old(self).wf(), part.in_range(),
        ensures
            final(self).wf(),
            final(self).received(*old(self), StreamId { origin, scope: part.header.scope },
                (part.header.era, part.header.revision), now.secs(), verdict == PartVerdict::Accepted),
            verdict == PartVerdict::Accepted ==> final(self).buried(*old(self), StreamId { origin, scope: part.header.scope }, *part, now),
            final(self).regains(*old(self), StreamId { origin, scope: part.header.scope }, *part),
    ))]
    fn receive_inner(&mut self, peer: u64, origin: u64, part: &Part<'_>, now: Now) -> PartVerdict {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        #[cfg(verus_only)]
        proof_decl! { let ghost version = (part.header.era, part.header.revision); let ghost secs = now.secs(); }
        let header = part.header;
        let stream = StreamId {
            origin,
            scope: header.scope,
        };
        if u64::from(header.expiry) <= now.unix_secs() {
            return PartVerdict::Expired;
        }
        if header.revision >= self.profile.max_revisions
            || usize::from(header.part_count) > self.profile.max_parts_per_stream
        {
            return PartVerdict::OverBudget;
        }
        // Held no longer than the profile allows, whatever it claims.
        let expiry = self.profile.clamp_expiry(header.expiry, now);

        // Eras (§4, rule 5).
        let standing = self.streams.get(&stream).map(
            #[cfg_attr(verus_only, verus_spec(r: (u64, bool) =>
                requires s.maps_ok(),
                ensures r == (s.era, s.has_lapsed(now.secs())),
            ))]
            |s: &StreamState| (s.era, s.lapsed(now)),
        );
        match standing {
            None => {
                #[cfg_attr(verus_only, verus_spec(
                        invariant
                            self.wf(), !self.streams@.contains_key(stream), self.profile == old(self).profile, self.interest == old(self).interest,
                            forall|x: StreamId| #[trigger] self.streams@.contains_key(x) ==> old(self).streams@.contains_key(x) && self.streams@[x] == old(self).streams@[x],
                ))]
                while self.streams.len() >= self.profile.max_streams.max(1) {
                    let Some(&(_, victim)) = self.order.first() else {
                        break;
                    };
                    self.evict_stream(victim);
                }
                let mut state = StreamState::new(header.era, now, &self.profile);
                bump(&mut self.touches);
                state.rank = (false, self.touches);
                self.order.insert((state.rank, stream));
                self.streams.insert(stream, state);
                self.incomplete.insert(stream);
            }
            Some((era, _)) if header.era > era => self.start_era(stream, header.era, now),
            Some((era, lapsed)) if header.era < era => {
                if !lapsed {
                    return PartVerdict::StaleEra;
                }
                self.start_era(stream, header.era, now);
            }
            Some(_) => {}
        }

        // From here on the stream is held, in the part's era. What lapsed of
        // it can be had again, as someone has a part of it that stands.
        #[cfg(verus_only)]
        proof_decl! { let ghost opened = *self; }
        #[cfg(verus_only)]
        proof! {
            assert(opened.wf() && opened.streams@.contains_key(stream) && opened.streams@[stream].era == header.era);
            if old(self).streams@.contains_key(stream) && old(self).streams@[stream].era < version.0 { opened.streams@[stream].started_keeps(old(self).streams@[stream], version.0); }
            assert(opened.received(*old(self), stream, version, secs, true));
        }
        self.ask_again(stream);
        #[cfg(verus_only)]
        proof_decl! { let ghost begun = *self; }
        #[cfg(verus_only)]
        proof! {
            assert(begun.wf() && begun.streams@.contains_key(stream) && begun.streams@[stream].era == header.era);
            assert(begun.streams@[stream].regained(opened.streams@[stream], None));
            assert(begun.received(*old(self), stream, version, secs, true));
            assert forall|k: EntryKey| #[trigger] begun.streams@[stream].holds_at(k, version) implies old(self).streams@.contains_key(stream) && old(self).streams@[stream].holds_at(k, version) by {}
        }

        // The revision's bitmap, and whether this part is news.
        let fresh = {
            let Some(state) = self.streams.get_mut(&stream) else {
                return PartVerdict::Inconsistent;
            };
            match state.revisions.get(&header.revision) {
                Some(bitmap) if bitmap.part_count != header.part_count => {
                    return PartVerdict::Inconsistent;
                }
                Some(bitmap) => part.is_refresh() || !bitmap.get(header.part_number),
                // A revision not tracked yet: its bitmap must fit the
                // stream's part budget.
                None if state.tracked_parts + usize::from(header.part_count)
                    > self.profile.max_parts_per_stream =>
                {
                    return PartVerdict::OverBudget;
                }
                None => true,
            }
        };
        if !fresh {
            return PartVerdict::Duplicate;
        }
        // A slice that contradicts its partial is refused before it is
        // recorded, so the consistent one can still be taken.
        if let PartPayload::Slice { framing, .. } = &part.payload {
            let id = PartialId {
                stream,
                key: framing.entry_key,
                era: header.era,
                revision: header.revision,
            };
            if let Some(p) = self.partials.get(&id) {
                if p.slice_count != framing.slice_count || p.entry_len != framing.entry_len {
                    return PartVerdict::Inconsistent;
                }
            }
        }
        #[cfg(verus_only)]
        proof! { assert(self.streams@ =~= begun.streams@); }
        let Some(state) = self.streams.get_mut(&stream) else {
            return PartVerdict::Inconsistent;
        };
        state.era_seen_until = state.era_seen_until.max(expiry);
        state.highest_revision = state.highest_revision.max(header.revision);
        if !state.revisions.contains_key(&header.revision) {
            state.tracked_parts += usize::from(header.part_count);
            state
                .revisions
                .insert(header.revision, Bitmap::new(header.part_count));
        }
        let Some(bitmap) = state.revisions.get_mut(&header.revision) else {
            return PartVerdict::Inconsistent;
        };
        if !part.is_refresh() {
            bitmap.arrive(header.part_number, now.mono_ms);
        }

        #[cfg(verus_only)]
        proof_decl! { let ghost noted = *state; let ghost profile = self.profile; }
        #[cfg(verus_only)]
        proof! {
            assert(noted.wf(profile));
            assert(noted.advance(begun.streams@[stream], version));
            assert(noted.keeps(begun.streams@[stream]));
            assert(noted.regained(begun.streams@[stream], part.brings()));
        }
        match &part.payload {
            PartPayload::Refresh => {
                if !state.era_from_future {
                    state.extend(header.era, header.revision, expiry);
                    #[cfg(verus_only)]
                    proof! {
                        state.refreshed_advance(noted, version, expiry, version, profile);
                        state.refreshed_keeps(noted, version, expiry);
                        assert(state.keeps(begun.streams@[stream]));
                        state.advance_advance(noted, begun.streams@[stream], version);
                    }
                }
            }
            PartPayload::Records(records) => {
                #[cfg(verus_only)]
                proof_decl! { let ghost start = *self; }
                #[cfg(verus_only)]
                proof! {
                    assert(start.grown(begun, stream, version));
                    applied_none(start.streams@[stream], records@, stream.scope, version, expiry, start.interest);
                }
                #[cfg_attr(verus_only, verus_spec(it =>
                        invariant
                            it.seq().unref() =~= records@, self.interest == start.interest, stream.scope == header.scope,
                            applied_all(self.streams@[stream], start.streams@[stream], records@, it.index() as int, stream.scope, version, expiry, start.interest),
                            self.sound(), self.moved(start, stream, version), version == (header.era, header.revision), header.revision <= start.streams@[stream].highest_revision,
                            start.streams@.contains_key(stream), start.streams@[stream].era == header.era,
                ))]
                for record in records {
                    #[cfg(verus_only)]
                    proof_decl! { let ghost before = *self; }
                    self.apply_record(stream, record, header.era, header.revision, expiry);
                    #[cfg(verus_only)]
                    proof! {
                        self.took_moved(before, stream, version); self.moved_moved(before, start, stream, version);
                        let n = it.index() as int;
                        assert(*record == records@[n]) by { assert(it.seq().unref()[n] == *it.seq()[n]); }
                        assert(before.streams@.contains_key(stream));
                        applied_next(self.streams@[stream], before.streams@[stream], start.streams@[stream], records@, n, stream.scope, version, expiry, start.interest);
                    }
                }
                #[cfg(verus_only)]
                proof! {
                    reveal(applied_all);
                    self.grown_moved(start, begun, stream, version);
                    assert(start.interest == old(self).interest);
                    assert forall|k: EntryKey| #[trigger] part.removes(k, old(self).interest)
                        && !(old(self).streams@.contains_key(stream) && old(self).streams@[stream].holds_at(k, version))
                        implies self.streams@[stream].recalls(k, version, expiry as int) by {
                        assert(!begun.streams@[stream].holds_at(k, version));
                        assert(start.streams@[stream].entries@ == begun.streams@[stream].entries@);
                        assert(!start.streams@[stream].holds_at(k, version));
                        let i = choose|i: int| 0 <= i < records@.len() && #[trigger] is_removal(records@[i], header.scope, k, old(self).interest);
                        assert(records@[i].body is None && key_in(records@[i], stream.scope) == k);
                    }
                    assert(self.buried(*old(self), stream, *part, now));
                }
            }
            PartPayload::Slice { framing, data } => {
                #[cfg(verus_only)]
                proof_decl! { let ghost start = *self; }
                #[cfg(verus_only)]
                proof! { assert(start.grown(begun, stream, version)); }
                self.apply_slice(
                    peer,
                    stream,
                    framing,
                    data,
                    header.part_number,
                    (header.era, header.revision, expiry),
                    now,
                );
                #[cfg(verus_only)]
                proof! { self.grown_moved(start, begun, stream, version); }
            }
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost applied = *self; }
        #[cfg(verus_only)]
        proof! {
            assert(applied.sound());
            assert(applied.grown(begun, stream, version));
            assert(applied.buried(*old(self), stream, *part, now));
            assert(applied.streams@[stream].regained(begun.streams@[stream], part.brings()));
        }
        self.update_completeness(stream);
        #[cfg(verus_only)]
        proof_decl! { let ghost settled = *self; }
        #[cfg(verus_only)]
        proof! {
            self.calm_moved(applied, stream, version);
            self.grown_moved(applied, begun, stream, version);
        }
        self.touch(stream, true);
        #[cfg(verus_only)]
        proof! {
            self.reranked_moved(settled, stream, version);
            self.grown_moved(settled, begun, stream, version);
            self.received_grown(begun, *old(self), stream, version, secs);
            assert(self.streams@[stream].keeps(settled.streams@[stream]) && settled.streams@[stream].keeps(applied.streams@[stream]));
        }
        PartVerdict::Accepted
    }

    /// What lapsed of `stream` is missing from now on
    /// ([`StreamState::ask_again`]). An era from the future is left as it is:
    /// refreshes do not extend it, so it would lapse time and again, and all
    /// of it be asked for each time.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).only(*old(self), stream), final(self).partials == old(self).partials,
            old(self).streams@.contains_key(stream) ==> final(self).streams@[stream] == (StreamState {
                revisions: final(self).streams@[stream].revisions, lapsed: final(self).streams@[stream].lapsed, ..old(self).streams@[stream] })
                && final(self).streams@[stream].same_revisions(old(self).streams@[stream]),
    ))]
    fn ask_again(&mut self, stream: StreamId) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        if state.lapsed && !state.era_from_future {
            #[cfg(verus_only)]
            proof_decl! { let ghost was = *state; }
            state.ask_again();
            #[cfg(verus_only)]
            proof! {
                assert(was.settled());
                if was.complete { assert forall|r: u32| r <= state.highest_revision implies #[trigger] state.revisions@.contains_key(r) && state.revisions@[r].full() && !state.revisions@[r].lapsed by { assert(was.revisions@.contains_key(r)); } assert(state.refused_overflow is None); assert(whole(state.revisions@, state.highest_revision)); }
                assert(state.complete == was.complete);
                assert(state.swept_up()) by { if state.revisions@.contains_key(0) { assert(was.revisions@.contains_key(0)); } }
                assert(state.settled());
                assert(state.wf(self.profile));
            }
        }
    }

    /// Re-rank `stream` in the eviction order: whether it holds an entry
    /// now, and (with `took_part`) that it took a part just now.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).sound(),
        ensures final(self).sound(), final(self).profile == old(self).profile, final(self).interest == old(self).interest, final(self).partials == old(self).partials, final(self).reranked(*old(self)),
    ))]
    fn touch(&mut self, stream: StreamId, took_part: bool) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        let seq = if took_part {
            bump(&mut self.touches);
            self.touches
        } else {
            state.rank.1
        };
        let rank = (!state.entries.is_empty(), seq);
        if rank != state.rank {
            self.order.remove(&(state.rank, stream));
            state.rank = rank;
            self.order.insert((rank, stream));
        }
    }

    /// Drop `stream` whole, to make room for another
    /// ([`ReceiverProfile::max_streams`]): its partials go without a
    /// trace, its entries leave ([`RemovalReason::Evicted`]), and a
    /// complete stream reports that it no longer is.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(),
        ensures final(self).wf(), final(self).profile == old(self).profile, final(self).interest == old(self).interest, final(self).streams@ == old(self).streams@.remove(stream),
    ))]
    fn evict_stream(&mut self, stream: StreamId) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let of_stream = self.partials.keys().filter(
            #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (id.stream == stream)))]
            |id: &&PartialId| id.stream == stream,
        );
        let ids: Vec<PartialId> = of_stream
            .map(
                #[cfg_attr(verus_only, verus_spec(id: PartialId => ensures id == *x))]
                |x: &PartialId| *x,
            )
            .collect();
        #[cfg(verus_only)]
        proof! {
            assert forall|id: PartialId| #[trigger] self.partials@.contains_key(id) && id.stream == stream implies ids@.contains(id) by {
                let keys = IteratorSpec::remaining(&filter_iter(of_stream));
                refs_index(keys);
                assert(keys.unref().to_set().contains(id));
                let i = choose|i: int| 0 <= i < keys.len() && *#[trigger] keys[i] == id;
                kept_is_there(keys, filter_keep(of_stream), IteratorSpec::remaining(&of_stream), i);
                let k = choose|k: int| 0 <= k < IteratorSpec::remaining(&of_stream).len() && IteratorSpec::remaining(&of_stream)[k] == keys[i];
                assert(ids@[k] == id);
            }
        }
        #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    self.wf(), self.streams == old(self).streams, self.profile == old(self).profile, self.interest == old(self).interest, self.partials_from(*old(self)), it.seq() == ids@,
                    forall|i: int| 0 <= i < it.index() ==> !self.partials@.contains_key(#[trigger] ids@[i]),
        ))]
        for id in ids {
            self.remove_partial(id);
        }
        #[cfg(verus_only)]
        proof! {
            assert forall|id: PartialId| #[trigger] self.partials@.contains_key(id) implies id.stream != stream by {
                if id.stream == stream { assert(old(self).partials@.contains_key(id)); assert(ids@.contains(id)); }
            }
        }
        #[cfg(verus_only)]
        proof! { assert(!self.streams@.contains_key(stream) ==> self.streams@.remove(stream) =~= self.streams@); }
        let Some(state) = self.streams.remove(&stream) else {
            return;
        };
        self.order.remove(&(state.rank, stream));
        self.incomplete.remove(&stream);
        bump(&mut self.counters.streams_evicted);
        let mut gone: Vec<(EntryKey, Entry)> = state.entries.into_iter().collect();
        sort_by_key(&mut gone);
        #[cfg(verus_only)]
        proof_decl! { let ghost left = *self; }
        #[cfg_attr(verus_only, verus_spec(invariant *self == (CapPartReceiver { events: self.events, ..left }),
        ))]
        for (key, entry) in gone {
            self.events.push(ReceiverEvent::EntryRemoved {
                stream,
                key,
                entry,
                reason: RemovalReason::Evicted,
            });
        }
        if state.complete {
            self.events.push(ReceiverEvent::CompletenessChanged {
                stream,
                complete: false,
                era: state.era,
                revision: state.highest_revision,
            });
        }
    }

    /// Start era `era` on `stream`: fence the older era's partials (rule
    /// 5), forget its bitmaps and tombstones. Materialized entries stay
    /// until the new era's revision 0 is complete (decision 3) — unless
    /// the new era is LOWER, which is accepted only once everything held
    /// has expired, so whatever is still stored goes now.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), old(self).streams@.contains_key(stream), old(self).streams@[stream].era != era,
        ensures final(self).wf(), final(self).only(*old(self), stream), final(self).streams@[stream].started_from(old(self).streams@[stream], era),
    ))]
    fn start_era(&mut self, stream: StreamId, era: u64, now: Now) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let of_stream = self.partials.keys().filter(
            #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (id.stream == stream && id.era != era)))]
            |id: &&PartialId| id.stream == stream && id.era != era,
        );
        let fenced: Vec<PartialId> = of_stream
            .map(
                #[cfg_attr(verus_only, verus_spec(id: PartialId => ensures id == *x))]
                |x: &PartialId| *x,
            )
            .collect();
        #[cfg(verus_only)]
        proof! {
            assert forall|id: PartialId| #[trigger] self.partials@.contains_key(id) && id.stream == stream implies fenced@.contains(id) by {
                let keys = IteratorSpec::remaining(&filter_iter(of_stream));
                refs_index(keys);
                assert(keys.unref().to_set().contains(id));
                let i = choose|i: int| 0 <= i < keys.len() && *#[trigger] keys[i] == id;
                kept_is_there(keys, filter_keep(of_stream), IteratorSpec::remaining(&of_stream), i);
                let k = choose|k: int| 0 <= k < IteratorSpec::remaining(&of_stream).len() && IteratorSpec::remaining(&of_stream)[k] == keys[i];
                assert(fenced@[k] == id);
            }
        }
        #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    self.wf(), self.streams == old(self).streams, self.profile == old(self).profile, self.interest == old(self).interest, self.partials_from(*old(self)), it.seq() == fenced@,
                    forall|i: int| 0 <= i < it.index() ==> !self.partials@.contains_key(#[trigger] fenced@[i]),
        ))]
        for id in fenced {
            self.drop_partial(id, false);
            bump(&mut self.counters.partials_fenced);
        }
        #[cfg(verus_only)]
        proof! {
            assert forall|id: PartialId| #[trigger] self.partials@.contains_key(id) implies id.stream != stream by {
                if id.stream == stream { assert(old(self).partials@.contains_key(id)); assert(fenced@.contains(id)); }
            }
        }
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        let lower = era < state.era;
        let was_complete = state.complete;
        let (old_era, old_revision) = (state.era, state.highest_revision);
        let fresh = StreamState::new(era, now, &self.profile);
        let entries = core::mem::take(&mut state.entries);
        let refused = core::mem::take(&mut state.refused);
        let held_bytes = state.held_bytes;
        *state = StreamState {
            entries,
            refused,
            refused_overflow: state.refused_overflow,
            held_bytes,
            rank: state.rank,
            ..fresh
        };
        self.incomplete.insert(stream);
        if lower {
            state.held_bytes = 0;
            state.refused.clear();
            state.refused_overflow = None;
            let entries = core::mem::take(&mut state.entries);
            let mut gone: Vec<(EntryKey, Entry)> = entries.into_iter().collect();
            sort_by_key(&mut gone);
            for (key, entry) in gone {
                self.events.push(ReceiverEvent::EntryRemoved {
                    stream,
                    key,
                    entry,
                    reason: RemovalReason::Expired,
                });
            }
        }
        if was_complete {
            self.events.push(ReceiverEvent::CompletenessChanged {
                stream,
                complete: false,
                era: old_era,
                revision: old_revision,
            });
        }
    }

    /// Apply one whole record at `(era, revision)` (§6).
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).sound(), old(self).streams@.contains_key(stream) ==> old(self).streams@[stream].era == era && revision <= old(self).streams@[stream].highest_revision,
        ensures final(self).sound(), final(self).took(*old(self), stream, (era, revision)), final(self).partials_from(*old(self)),
            old(self).streams@.contains_key(stream)
                ==> applied(final(self).streams@[stream], old(self).streams@[stream], *record, stream.scope, (era, revision), expiry, old(self).interest),
    ))]
    fn apply_record(
        &mut self,
        stream: StreamId,
        record: &EntryRecord<'_>,
        era: u64,
        revision: u32,
        expiry: u32,
    ) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let key = key_of(record, stream.scope);
        self.supersede_partials(stream, key, (era, revision));
        if !self.interest.contains(record.kind) {
            bump(&mut self.counters.records_skipped_interest);
            return;
        }
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        let version = (era, revision);
        #[cfg(verus_only)]
        proof_decl! { let ghost was = *state; }
        if state.is_stale(&key, version) {
            // Old news. But a removal still has to keep older records out
            // until it expires, and what made it old news may expire before.
            if record.body.is_none() && !state.is_known(&key, version, expiry) {
                state.remember(key, version, expiry, &self.profile);
            }
            #[cfg(verus_only)]
            proof! { state.old_news(was, key, version, expiry, record.body is None, self.profile); }
            bump(&mut self.counters.records_stale);
            return;
        }
        // What is known of the key until later than this record expires stays
        // known until then.
        let (known_revision, known_until) = state.known(&key);
        let lasting = expiry.max(known_until);
        // A newer record of a key this receiver refused, or knows to be
        // removed, supersedes that (it is remembered again below if it does
        // not fit either).
        state.refused.remove(&key);
        state.removed_unheld.remove(&key);
        // Entries and tombstones count together against the stream's
        // entry cap; a key already held (or tombstoned) changes nothing.
        let at_cap = !state.entries.contains_key(&key)
            && !state.tombstones.contains_key(&key)
            && state.entries.len() + state.tombstones.len() >= self.profile.max_entries_per_stream;
        match record.body {
            // A tombstone for an entry not held, past the cap: there is
            // nothing to remove, but an older record of the key may still be
            // on its way.
            None if at_cap => {
                bump(&mut self.counters.records_over_stream_budget);
                state.remember(key, version, lasting, &self.profile);
                #[cfg(verus_only)]
                proof! { state.record_keeps(was, key, version, lasting); }
            }
            None => {
                state.tombstones.insert(
                    key,
                    Tombstone {
                        era,
                        revision,
                        expiry: lasting,
                    },
                );
                if let Some(entry) = state.remove_entry(&key) {
                    self.events.push(ReceiverEvent::EntryRemoved {
                        stream,
                        key,
                        entry,
                        reason: RemovalReason::Tombstone,
                    });
                }
                #[cfg(verus_only)]
                proof! {
                    assert(state.maps_ok()); assert(state.held_bytes == total(state.entries@)); assert(state.held_bytes <= self.profile.max_stream_bytes);
                    assert(state.entries@.len() + state.tombstones@.len() <= self.profile.max_entries_per_stream);
                    state.record_keeps(was, key, version, lasting);
                }
            }
            Some(body) => {
                state.tombstones.remove(&key);
                #[cfg(verus_only)]
                proof! {
                    total_nonneg(state.entries@.remove(key));
                    if state.entries@.contains_key(key) { total_remove(state.entries@, key); }
                }
                // The stream's local caps (slice 7): a new entry past the
                // entry cap, or any upsert past the byte cap, is skipped
                // silently — and the version it supersedes leaves, since
                // the origin no longer asserts it.
                let held = state.entries.get(&key).map(
                    #[cfg_attr(verus_only, verus_spec(n: usize => ensures n == len(*e)))]
                    |e: &Entry| e.body.len(),
                );
                let over_count = at_cap;
                let over_bytes = (state.held_bytes - held.unwrap_or(0)).saturating_add(body.len())
                    > self.profile.max_stream_bytes;
                if over_count || over_bytes {
                    bump(&mut self.counters.records_over_stream_budget);
                    #[cfg(verus_only)]
                    proof_decl! { let ghost mid = *self; }
                    #[cfg(verus_only)]
                    proof! { assert(mid.took(*old(self), stream, version)); }
                    self.refuse_record(stream, key, (era, revision, lasting));
                    #[cfg(verus_only)]
                    proof! { self.took_took(mid, *old(self), stream, version); self.streams@[stream].record_keeps(was, key, version, lasting); }
                    return;
                }
                let entry = Entry {
                    kind: record.kind,
                    id: record.id.to_string(),
                    body: Bytes::copy_from_slice(body),
                    era,
                    revision,
                    expiry,
                };
                let replaced = state.insert_entry(key, entry.clone());
                if known_until > expiry {
                    // At the version it was known at: this record expires
                    // first, and must be taken again then.
                    state.remember(key, (era, known_revision), known_until, &self.profile);
                }
                #[cfg(verus_only)]
                proof! {
                    assert(state.maps_ok()); assert(state.held_bytes == total(state.entries@)); assert(state.held_bytes <= self.profile.max_stream_bytes);
                    assert(state.entries@.len() + state.tombstones@.len() <= self.profile.max_entries_per_stream);
                    state.entry_keeps(was, key, version);
                }
                self.events.push(ReceiverEvent::EntryUpserted {
                    stream,
                    key,
                    entry,
                    replaced,
                });
            }
        }
    }

    /// Buffer one slice of a multi-part entry, folding the entry when it
    /// is whole (rules 7, 9).
    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(verus_only, verus_spec(requires
            old(self).sound(), old(self).streams@.contains_key(stream), old(self).streams@[stream].era == era, revision <= old(self).streams@[stream].highest_revision,
            old(self).streams@[stream].revisions@.contains_key(revision), part_number < old(self).streams@[stream].revisions@[revision].part_count,
            framing.slice_index < framing.slice_count,
            old(self).partials@.contains_key(PartialId { stream, key: framing.entry_key, era, revision })
                ==> old(self).partials@[PartialId { stream, key: framing.entry_key, era, revision }].slice_count == framing.slice_count,
        ensures final(self).sound(), final(self).moved(*old(self), stream, (era, revision)),
    ))]
    fn apply_slice(
        &mut self,
        peer: u64,
        stream: StreamId,
        framing: &SliceFraming,
        data: &[u8],
        part_number: u16,
        (era, revision, expiry): (u64, u32, u32),
        now: Now,
    ) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let key = framing.entry_key;
        let version = (era, revision);
        // Rule 7: an entry over the local maximum is never buffered. It
        // is refused, not merely absent: its first slice names its kind,
        // and one inside the interest keeps the stream incomplete while
        // it stands (one outside it is skipped for that, as always).
        if framing.entry_len as usize > self.profile.max_entry_bytes {
            bump(&mut self.counters.slices_skipped_oversize);
            let wanted = framing.slice_index == 0
                && data
                    .first()
                    .is_some_and(|kind: &u8| self.interest.contains(EntryKind(*kind)));
            let Some(state) = self.streams.get(&stream) else {
                return;
            };
            if wanted && !state.is_stale(&key, version) {
                let lasting = expiry.max(state.known(&key).1);
                self.refuse_record(stream, key, (era, revision, lasting));
                #[cfg(verus_only)]
                proof! { self.streams@[stream].record_keeps(old(self).streams@[stream], key, version, lasting); }
            }
            return;
        }
        {
            let Some(state) = self.streams.get(&stream) else {
                return;
            };
            if state.skipped.contains(&(key, revision)) {
                bump(&mut self.counters.records_skipped_interest);
                return;
            }
            if state.is_stale(&key, version) {
                bump(&mut self.counters.records_stale);
                return;
            }
        }
        // Rule 10's "supersedes cleanly": a newer revision of this entry
        // drops the older one's partial.
        self.supersede_partials(stream, key, version);

        let id = PartialId {
            stream,
            key,
            era,
            revision,
        };
        // The first slice names the kind (the record's first byte): an
        // entry outside the interest is dropped now — before it can take
        // a partial slot from anything — and its later slices are not
        // buffered.
        if framing.slice_index == 0 {
            if let Some(&kind) = data.first() {
                if !self.interest.contains(EntryKind(kind)) {
                    self.remove_partial(id);
                    if let Some(state) = self.streams.get_mut(&stream) {
                        state.skipped.insert((key, revision));
                    }
                    bump(&mut self.counters.records_skipped_interest);
                    return;
                }
            }
        }
        if !self.partials.contains_key(&id) {
            // Rule 7: the peer's oldest partial makes room.
            #[cfg_attr(verus_only, verus_spec(
                    invariant
                        self.sound(), self.moved(*old(self), stream, version), !self.partials@.contains_key(id),
                        old(self).streams@.contains_key(stream), old(self).streams@[stream].era == era, version == (era, revision),
                    decreases self.partials@.len(),
            ))]
            while self.partial_count(peer) >= self.profile.max_partials_per_peer {
                #[cfg(verus_only)]
                proof! { broadcast use all_keys; }
                #[cfg(verus_only)]
                proof_decl! { let ghost before = *self; }
                let Some(oldest) = self.by_peer.get(&peer).and_then(
                    #[cfg_attr(verus_only, verus_spec(r => ensures r is Some ==> q@.len() > 0 && r == Some(q@[0])))]
                    |q: &VecDeque<PartialId>| -> Option<PartialId> { q.front().copied() },
                ) else {
                    break;
                };
                self.drop_partial(oldest, true);
                #[cfg(verus_only)]
                proof! {
                    self.calm_moved(before, stream, version);
                    self.moved_moved(before, *old(self), stream, version);
                }
                bump(&mut self.counters.partials_evicted);
            }
            bump(&mut self.next_seq);
            self.partials.insert(
                id,
                Partial {
                    owner: peer,
                    opened_ms: now.mono_ms,
                    seq: self.next_seq,
                    slice_count: framing.slice_count,
                    entry_len: framing.entry_len,
                    slices: vec![None; usize::from(framing.slice_count)],
                    received: 0,
                    min_expiry: expiry,
                },
            );
            #[cfg(verus_only)]
            proof! { count_none(filled(self.partials@[id].slices@), framing.slice_count as nat); }
            self.by_peer.entry(peer).or_default().push_back(id);
        }
        #[cfg(verus_only)]
        proof! { assert(self.sound()); }
        let Some(partial) = self.partials.get_mut(&id) else {
            return;
        };
        let index = usize::from(framing.slice_index);
        if partial.slices[index].is_none() {
            #[cfg(verus_only)]
            proof_decl! { let ghost before = partial.slices@; }
            partial.slices[index] = Some((part_number, Bytes::copy_from_slice(data)));
            #[cfg(verus_only)]
            proof! { count_add(filled(before), filled(partial.slices@), partial.slice_count as nat, index as int); }
            partial.received += 1;
            partial.min_expiry = partial.min_expiry.min(expiry);
        }
        if partial.received < partial.slice_count {
            return;
        }
        // Whole: one event (rule 9), or nothing.
        let Some(partial) = self.remove_partial(id) else {
            return;
        };
        let min_expiry = partial.min_expiry;
        let mut bytes = Vec::with_capacity(partial.entry_len as usize);
        #[cfg(verus_only)]
        proof_decl! { let ghost whole = *self; }
        let slices = partial
            .slices
            .iter()
            .filter_map(|s: &Option<(u16, Bytes)>| s.as_ref());
        #[cfg_attr(verus_only, verus_spec(invariant *self == whole,
        ))]
        for (_, slice) in slices {
            bytes.extend_from_slice(slice);
        }
        match EntryRecord::decode_exact(&bytes) {
            Ok(record) if key_of(&record, stream.scope) == key => {
                #[cfg(verus_only)]
                proof! { assert(whole.moved(*old(self), stream, version)); }
                self.apply_record(stream, &record, era, revision, min_expiry);
                #[cfg(verus_only)]
                proof! {
                    self.took_moved(whole, stream, version);
                    self.moved_moved(whole, *old(self), stream, version);
                }
            }
            _ => bump(&mut self.counters.entries_key_mismatch),
        }
    }

    /// This receiver will not hold `key` as asserted at `(era, revision)`
    /// (a local budget, rule 7). The version it supersedes leaves — the
    /// origin no longer asserts it — and the refusal is remembered, so
    /// the stream is not complete while it stands and an older record of
    /// the key cannot come back in its place.
    #[cfg_attr(verus_only, verus_spec(requires
            old(self).sound(),
            old(self).streams@.contains_key(stream) ==> old(self).streams@[stream].era == era && revision <= old(self).streams@[stream].highest_revision && !old(self).streams@[stream].stale(key, (era, revision)),
        ensures final(self).sound(), final(self).took(*old(self), stream, (era, revision)), final(self).partials == old(self).partials,
            old(self).streams@.contains_key(stream) ==> {
                &&& final(self).streams@[stream].but_for(old(self).streams@[stream], key)
                &&& final(self).streams@[stream].noted(key, (era, revision), expiry) &&& !final(self).streams@[stream].holds(key)
            },
    ))]
    fn refuse_record(
        &mut self,
        stream: StreamId,
        key: EntryKey,
        (era, revision, expiry): (u64, u32, u32),
    ) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        if let Some(entry) = state.remove_entry(&key) {
            self.events.push(ReceiverEvent::EntryRemoved {
                stream,
                key,
                entry,
                reason: RemovalReason::OverBudget,
            });
        }
        let refusal = Tombstone {
            era,
            revision,
            expiry,
        };
        state.removed_unheld.remove(&key);
        if state.refused.contains_key(&key) || state.may_remember(&self.profile) {
            state.refused.insert(key, refusal);
        } else {
            // Past what is remembered: the stream stays incomplete until
            // the era ends.
            state.refused_overflow = Some(era);
        }
    }

    /// Drop every partial of `key` on `stream` older than `version`.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).sound(),
        ensures final(self).streams == old(self).streams, final(self).profile == old(self).profile, final(self).interest == old(self).interest, final(self).sound(), final(self).partials_from(*old(self)),
    ))]
    fn supersede_partials(&mut self, stream: StreamId, key: EntryKey, version: (u64, u32)) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let older: Vec<PartialId> = self
            .partials
            .keys()
            .filter(|id: &&PartialId| {
                id.stream == stream && id.key == key && (id.era, id.revision) < version
            })
            .map(|x: &PartialId| *x)
            .collect();
        #[cfg_attr(verus_only, verus_spec(invariant self.sound(), self.streams == old(self).streams, self.profile == old(self).profile, self.interest == old(self).interest, self.partials_from(*old(self)),
        ))]
        for id in older {
            self.drop_partial(id, false);
            bump(&mut self.counters.partials_superseded);
        }
    }

    #[cfg_attr(verus_only, verus_spec(gone =>
        requires old(self).sound(),
        ensures
            final(self).streams == old(self).streams, final(self).profile == old(self).profile, final(self).interest == old(self).interest, final(self).sound(),
            final(self).partials@ == old(self).partials@.remove(id), gone is Some <==> old(self).partials@.contains_key(id),
            gone is Some ==> gone->0 == old(self).partials@[id],
    ))]
    fn remove_partial(&mut self, id: PartialId) -> Option<Partial> {
        #[cfg(verus_only)]
        proof! {
            broadcast use all_keys;
            assert(!self.partials@.contains_key(id) ==> self.partials@.remove(id) =~= self.partials@);
        }
        let partial = self.partials.remove(&id)?;
        if let Some(queue) = self.by_peer.get_mut(&partial.owner) {
            forget_partial(queue, id);
            if queue.is_empty() {
                self.by_peer.remove(&partial.owner);
            }
        }
        Some(partial)
    }

    /// Drop a partial. With `unreceive`, the parts it held are marked
    /// missing again — an evicted or expired partial is as if never
    /// received, so a re-request can fetch its parts again (rules 6, 10).
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).calm(*old(self)), final(self).partials@ == old(self).partials@.remove(id),
            !unreceive ==> final(self).streams == old(self).streams,
    ))]
    fn drop_partial(&mut self, id: PartialId, unreceive: bool) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let Some(partial) = self.remove_partial(id) else {
            return;
        };
        if !unreceive {
            return;
        }
        let Some(state) = self.streams.get_mut(&id.stream) else {
            return;
        };
        if state.era != id.era {
            return;
        }
        if let Some(bitmap) = state.revisions.get_mut(&id.revision) {
            #[cfg(verus_only)]
            proof_decl! { let ghost part_count = bitmap.part_count; let ghost was_full = bitmap.full(); let ghost held = *bitmap; }
            let slices = partial.slices.iter().filter_map(
                #[cfg_attr(verus_only, verus_spec(r => ensures r is Some ==> *s == Some(*r->0)))]
                |s: &Option<(u16, Bytes)>| -> Option<&(u16, Bytes)> { s.as_ref() },
            );
            #[cfg_attr(verus_only, verus_spec(it =>
                    invariant
                        bitmap.wf(), bitmap.part_count == part_count, bitmap.full() ==> was_full, forall|p: int| #[trigger] bitmap.owns(p) ==> held.owns(p),
                        forall|i: int| 0 <= i < it.seq().len() && it.snapshot@.produces()[i] ==> (#[trigger] it.seq()[i]).0 < part_count,
            ))]
            for (part_number, _) in slices {
                bitmap.clear(*part_number);
            }
        }
        // A part made missing again can only make the stream incomplete.
        #[cfg(verus_only)]
        proof_decl! { let ghost cleared = *self; }
        #[cfg(verus_only)]
        proof! {
            assert(cleared.sound());
            let (now, then) = (cleared.streams@[id.stream], old(self).streams@[id.stream]);
            now.one_changed(then, then, id.revision);
            assert(cleared.loose(*old(self)));
        }
        self.update_completeness(id.stream);
        #[cfg(verus_only)]
        proof! {
            self.loose_loose(cleared, *old(self));
            assert forall|s: StreamId| #[trigger] old(self).streams@.contains_key(s) && old(self).streams@[s].settled() implies self.streams@[s].settled() by {
                assert(cleared.streams@.contains_key(s)); if s != id.stream { assert(cleared.streams@[s] == old(self).streams@[s]); }
            }
        }
    }

    /// Returns how many partials were dropped.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).sound(),
        ensures final(self).sound(), final(self).calm(*old(self)), final(self).partials_from(*old(self)),
    ))]
    fn expire_partials(&mut self, now: Now) -> usize {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let window = self.profile.multipart_window_ms;
        let mut expired: Vec<(u64, PartialId)> = self
            .partials
            .iter()
            .filter(|x: &(&PartialId, &Partial)| {
                now.mono_ms >= x.1.opened_ms.saturating_add(window)
            })
            .map(|x: (&PartialId, &Partial)| (x.1.seq, *x.0))
            .collect();
        expired.sort_by_key(
            #[cfg_attr(verus_only, verus_spec(seq: u64 => ensures seq == x.0))]
            |x: &(u64, PartialId)| x.0,
        );
        let dropped = expired.len();
        #[cfg_attr(verus_only, verus_spec(invariant self.sound(), self.calm(*old(self)), self.partials_from(*old(self)),
        ))]
        for (_, id) in expired {
            #[cfg(verus_only)]
            proof_decl! { let ghost before = *self; }
            self.drop_partial(id, true);
            #[cfg(verus_only)]
            proof! { self.calm_calm(before, *old(self)); }
            bump(&mut self.counters.partials_expired);
        }
        dropped
    }

    #[cfg_attr(verus_only, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).calm(*old(self)), final(self).partials == old(self).partials,
            old(self).streams@.contains_key(stream) ==> final(self).streams@[stream].settled(),
            forall|s: StreamId| #[trigger] old(self).streams@.contains_key(s) && s != stream ==> final(self).streams@[s] == old(self).streams@[s],
    ))]
    fn update_completeness(&mut self, stream: StreamId) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        #[cfg(verus_only)]
        proof_decl! { let ghost profile = self.profile; let ghost was = *state; }
        // §5: the era sweep, once per era, when revision 0 is complete.
        if !state.swept && state.revisions.get(&0).is_some_and(Bitmap::is_full) {
            state.swept = true;
            let era = state.era;
            let older = state.entries.iter().filter(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (x.1.era < era)))]
                |x: &(&EntryKey, &Entry)| x.1.era < era,
            );
            let mut gone: Vec<EntryKey> = older
                .map(
                    #[cfg_attr(verus_only, verus_spec(k: EntryKey => ensures k == *x.0))]
                    |x: (&EntryKey, &Entry)| *x.0,
                )
                .collect();
            #[cfg(verus_only)]
            proof_decl! { let ghost found = gone@; }
            #[cfg(verus_only)]
            proof! {
                assert forall|i: int| 0 <= i < found.len() implies was.entries@.contains_key(#[trigger] found[i]) && was.entries@[found[i]].era < era by {}
                assert forall|k: EntryKey| #[trigger] was.entries@.contains_key(k) && was.entries@[k].era < era implies found.contains(k) by {
                    let all = IteratorSpec::remaining(&filter_iter(older));
                    assert(all.contains((&k, &was.entries@[k])));
                    let i = choose|i: int| 0 <= i < all.len() && #[trigger] all[i] == (&k, &was.entries@[k]);
                    kept_is_there(all, filter_keep(older), IteratorSpec::remaining(&older), i);
                    let j = choose|j: int| 0 <= j < IteratorSpec::remaining(&older).len() && IteratorSpec::remaining(&older)[j] == all[i];
                    assert(found[j] == k);
                }
            }
            sort_keys(&mut gone);
            #[cfg(verus_only)]
            proof! {
                same_elements(gone@, found);
                assert forall|i: int| 0 <= i < gone@.len() implies was.entries@.contains_key(#[trigger] gone@[i]) && was.entries@[gone@[i]].era < era by { assert(gone@.contains(gone@[i])); }
            }
            #[cfg_attr(verus_only, verus_spec(it =>
                    invariant
                        it.seq() == gone@, forall|i: int| 0 <= i < it.index() ==> !state.entries@.contains_key(#[trigger] gone@[i]),
                        forall|i: int| 0 <= i < it.seq().len() ==> was.entries@.contains_key(#[trigger] it.seq()[i]) && was.entries@[it.seq()[i]].era < era,
                        era == was.era, was.wf(profile), state.wf(profile), state.swept,
                        *state == (StreamState { entries: state.entries, held_bytes: state.held_bytes, swept: true, ..was }),
                        state.swept_from(was),
            ))]
            for key in gone {
                if let Some(entry) = state.remove_entry(&key) {
                    self.events.push(ReceiverEvent::EntryRemoved {
                        stream,
                        key,
                        entry,
                        reason: RemovalReason::EraSweep,
                    });
                }
            }
            #[cfg(verus_only)]
            proof! {
                assert forall|k: EntryKey| #[trigger] state.entries@.contains_key(k) implies state.entries@[k].era >= era by {
                    if was.entries@[k].era < era { assert(gone@.contains(k)); }
                }
            }
            // Refusals of older eras the current one did not re-assert
            // leave with them.
            state.refused.retain(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (old(t).era >= era), *final(t) == *old(t)))]
                |_key: &EntryKey, t: &mut Tombstone| t.era >= era,
            );
            #[cfg(verus_only)]
            proof! { vstd::set_lib::lemma_len_subset(state.refused@.dom(), was.refused@.dom()); }
            if state.refused_overflow.is_some_and(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (at < era)))]
                |at: u64| at < era,
            ) {
                state.refused_overflow = None;
            }
        }
        let complete = state.compute_complete();
        if complete != state.complete {
            state.complete = complete;
            if complete {
                self.incomplete.remove(&stream);
            } else {
                self.incomplete.insert(stream);
            }
            self.events.push(ReceiverEvent::CompletenessChanged {
                stream,
                complete,
                era: state.era,
                revision: state.highest_revision,
            });
        }
    }

    /// Housekeeping at `now`: partials past their window are dropped
    /// without a trace (rule 10), entries and tombstones past their
    /// expiry leave, and a stream with nothing left is forgotten.
    ///
    /// Partials age in milliseconds, so they are checked on every call. An
    /// entry, tombstone or refusal expires on a whole unix second, so the
    /// walk over every stream runs once per second (a clock step either way
    /// included), and when a dropped partial may have emptied a stream.
    /// Walking it on every 50 ms tick cost 15 ms at 20,000 origins.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(),
        ensures final(self).wf(), final(self).thinner(*old(self)), final(self).aged(*old(self), now.secs()),
    ))]
    pub fn tick(&mut self, now: Now) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let dropped = self.expire_partials(now);
        let secs = now.unix_secs();
        if dropped == 0 && self.swept_secs == Some(secs) {
            return;
        }
        self.swept_secs = Some(secs);
        let mut ids: Vec<StreamId> = self.streams.keys().map(|x: &StreamId| *x).collect();
        sort_keys(&mut ids);
        #[cfg_attr(verus_only, verus_spec(invariant self.wf(), self.thinner(*old(self)), self.aged(*old(self), secs),
        ))]
        for stream in ids {
            #[cfg(verus_only)]
            proof! { broadcast use all_keys; }
            #[cfg(verus_only)]
            proof_decl! { let ghost before = *self; let ghost profile = self.profile; }
            let Some(state) = self.streams.get_mut(&stream) else {
                continue;
            };
            #[cfg(verus_only)]
            proof_decl! { let ghost was = *state; }
            // The revisions of its era whose word for something ends here.
            let era = state.era;
            let mut lapsed = expired_revisions(&state.tombstones, era, secs);
            let mut of_refused = expired_revisions(&state.refused, era, secs);
            let mut of_unheld = expired_revisions(&state.removed_unheld, era, secs);
            #[cfg(verus_only)]
            proof_decl! { let ghost (x, y, z) = (lapsed@, of_refused@, of_unheld@); }
            lapsed.append(&mut of_refused);
            lapsed.append(&mut of_unheld);
            #[cfg(verus_only)]
            proof_decl! { let ghost named = lapsed@; }
            #[cfg(verus_only)]
            proof! { assert(named =~= x + y + z); in_sum(x, y, z); }
            let mut gone: Vec<EntryKey> = state
                .entries
                .iter()
                .filter(
                    #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (x.1.expiry <= secs)))]
                    |x: &(&EntryKey, &Entry)| u64::from(x.1.expiry) <= secs,
                )
                .map(
                    #[cfg_attr(verus_only, verus_spec(k: EntryKey => ensures k == *x.0))]
                    |x: (&EntryKey, &Entry)| *x.0,
                )
                .collect();
            #[cfg(verus_only)]
            proof_decl! { let ghost found = gone@; }
            #[cfg(verus_only)]
            proof! { assert forall|i: int| 0 <= i < found.len() implies was.entries@.contains_key(#[trigger] found[i]) && was.entries@[found[i]].expiry <= secs by {} }
            sort_keys(&mut gone);
            #[cfg(verus_only)]
            proof! {
                same_elements(gone@, found);
                assert forall|i: int| 0 <= i < gone@.len() implies was.entries@.contains_key(#[trigger] gone@[i]) && was.entries@[gone@[i]].expiry <= secs by { assert(gone@.contains(gone@[i])); }
            }
            #[cfg_attr(verus_only, verus_spec(it =>
                    invariant
                        forall|i: int| 0 <= i < it.seq().len() ==> was.entries@.contains_key(#[trigger] it.seq()[i]) && was.entries@[it.seq()[i]].expiry <= secs,
                        state.wf(profile), state.settled(), state.thinned(was), era == was.era,
                        named.len() <= lapsed@.len(), forall|i: int| 0 <= i < named.len() ==> #[trigger] lapsed@[i] == named[i],
                        forall|k: EntryKey| #[trigger] state.entries@.contains_key(k) ==> was.entries@.contains_key(k) && state.entries@[k] == was.entries@[k],
                        forall|k: EntryKey| #[trigger] was.entries@.contains_key(k) && !state.entries@.contains_key(k)
                            ==> was.entries@[k].expiry <= secs && (was.entries@[k].era == era ==> lapsed@.contains(was.entries@[k].revision)),
                        *state == (StreamState { entries: state.entries, held_bytes: state.held_bytes, ..was }),
            ))]
            for key in gone {
                #[cfg(verus_only)]
                proof_decl! { let ghost earlier = lapsed@; }
                if let Some(entry) = state.remove_entry(&key) {
                    if entry.era == era {
                        lapsed.push(entry.revision);
                    }
                    #[cfg(verus_only)]
                    proof! {
                        assert forall|r: u32| #[trigger] earlier.contains(r) implies lapsed@.contains(r) by { let i = choose|i: int| 0 <= i < earlier.len() && earlier[i] == r; assert(lapsed@[i] == r); }
                        if was.entries@[key].era == era { assert(lapsed@[earlier.len() as int] == was.entries@[key].revision); }
                    }
                    self.events.push(ReceiverEvent::EntryRemoved {
                        stream,
                        key,
                        entry,
                        reason: RemovalReason::Expired,
                    });
                }
            }
            #[cfg(verus_only)]
            proof_decl! { let ghost buried = state.tombstones@; let ghost refused = state.refused@; let ghost removed = state.removed_unheld@; }
            state.tombstones.retain(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (old(t).expiry > secs), *final(t) == *old(t)))]
                |_key: &EntryKey, t: &mut Tombstone| u64::from(t.expiry) > secs,
            );
            let refusals = state.refused.len();
            state.refused.retain(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (old(t).expiry > secs), *final(t) == *old(t)))]
                |_key: &EntryKey, t: &mut Tombstone| u64::from(t.expiry) > secs,
            );
            state.removed_unheld.retain(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (old(t).expiry > secs), *final(t) == *old(t)))]
                |_key: &EntryKey, t: &mut Tombstone| u64::from(t.expiry) > secs,
            );
            #[cfg(verus_only)]
            proof! {
                vstd::set_lib::lemma_len_subset(state.tombstones@.dom(), buried.dom());
                vstd::set_lib::lemma_len_subset(state.refused@.dom(), refused.dom());
                vstd::set_lib::lemma_len_subset(state.removed_unheld@.dom(), removed.dom());
            }
            let refusals_lapsed = state.refused.len() != refusals;
            #[cfg(verus_only)]
            proof! { assert(state.wf(profile)); assert(state.settled()); assert(state.thinned(was)); }
            let idle = state.entries.is_empty()
                && state.tombstones.is_empty()
                && state.refused.is_empty()
                && state.removed_unheld.is_empty()
                && u64::from(state.era_seen_until) <= secs
                && !self.partials.keys().any(
                    #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (id.stream == stream)))]
                    |id: &PartialId| id.stream == stream,
                );
            if !idle {
                #[cfg(verus_only)]
                proof_decl! { let ghost left = *state; }
                if !lapsed.is_empty() {
                    state.lapse(&lapsed);
                }
                #[cfg(verus_only)]
                proof! {
                    assert(state.wf(profile) && state.swept_up());
                    state.lapse_aged(left, was, secs, named, lapsed@);
                }
            }
            #[cfg(verus_only)]
            proof_decl! { let ghost mid = *self; }
            #[cfg(verus_only)]
            proof! { assert(mid.sound() && mid.thinner(before)); assert(!idle ==> mid.aged(before, secs) && mid.streams@[stream].swept_up()); }
            if idle {
                if let Some(state) = self.streams.remove(&stream) {
                    self.order.remove(&(state.rank, stream));
                    self.incomplete.remove(&stream);
                }
                #[cfg(verus_only)]
                proof! { assert(self.aged(before, secs)); }
            } else {
                self.touch(stream, false);
                #[cfg(verus_only)]
                proof_decl! { let ghost ranked = *self; }
                if refusals_lapsed || !lapsed.is_empty() {
                    self.update_completeness(stream);
                }
                #[cfg(verus_only)]
                proof! {
                    let (now, then) = (self.streams@[stream], mid.streams@[stream]);
                    assert(mid.streams@.contains_key(stream)); assert(ranked.streams@.contains_key(stream)); assert(ranked.streams@[stream].revisions == then.revisions && ranked.streams@[stream].swept == then.swept); assert(then.swept_up()); assert(ranked.streams@[stream].swept_up()); assert(ranked.streams@[stream].same_known(then)); assert(now.same_known(ranked.streams@[stream])); assert(now.same_known(then)); assert(self.aged(mid, secs));
                    self.aged_aged(mid, before, secs);
                }
            }
            #[cfg(verus_only)]
            proof! {
                self.thinner_thinner(mid, before);
                self.thinner_thinner(before, *old(self));
                self.aged_aged(before, *old(self), secs);
            }
        }
    }

    /// Expire everything held without telling [`Self::tick`], so a test can
    /// see which ticks walk the streams.
    #[cfg(test)]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn age_entries_for_test(&mut self) {
        for state in self.streams.values_mut() {
            for entry in state.entries.values_mut() {
                entry.expiry = 1;
            }
        }
    }

    /// What `stream` is missing of its current era, revision by revision
    /// (§7). Empty when it is complete or unknown.
    ///
    /// THEOREM. For a receiver that satisfies the invariant, a part is listed if and
    /// only if its revision is at most the highest one named of the stream's current
    /// era and either the revision is tracked and the part, below its `part_count`, is
    /// not held, or the revision is not tracked and the part is one of the first
    /// [`MAX_WANT_PARTS`]. Each revision is listed at most once, in ascending order,
    /// with ascending ranges, none inverted. This ends and does not panic.
    #[cfg_attr(verus_only, verus_spec(missing =>
        requires self.wf(),
        ensures
            forall|r: u32, p: int| #[trigger] told(missing@, r, p) <==> self.lacks(stream, r, p),
            forall|i: int| 0 <= i < missing@.len() ==> ascending((#[trigger] missing@[i]).ranges@) && missing@[i].era == self.standing_era(stream),
            forall|i: int, j: int| 0 <= i < j < missing@.len() ==> (#[trigger] missing@[i]).revision < (#[trigger] missing@[j]).revision,
    ))]
    pub fn missing(&self, stream: StreamId) -> Vec<MissingRevision> {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let Some(state) = self.streams.get(&stream) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                self.wf(), self.streams@.contains_key(stream), *state == self.streams@[stream],
                it.seq().len() == state.highest_revision + 1, forall|i: int| 0 <= i < it.seq().len() ==> #[trigger] it.seq()[i] == i,
                forall|r: u32, p: int| #[trigger] told(out@, r, p) <==> r < it.index() && state.lacks(r, p),
                forall|i: int| 0 <= i < out@.len() ==> ascending((#[trigger] out@[i]).ranges@) && out@[i].era == state.era && out@[i].revision < it.index(),
                forall|i: int, j: int| 0 <= i < j < out@.len() ==> (#[trigger] out@[i]).revision < (#[trigger] out@[j]).revision,
        ))]
        for revision in 0..=state.highest_revision {
            #[cfg(verus_only)]
            proof! {
                if state.revisions@.contains_key(revision) && state.revisions@[revision].full() {
                    full_holds(state.revisions@[revision].bits@, state.revisions@[revision].part_count as nat);
                }
                window();
            }
            #[cfg(verus_only)]
            proof_decl! { let ghost listed = out@; }
            match state.revisions.get(&revision) {
                Some(bitmap) if bitmap.is_full() => {}
                Some(bitmap) => out.push(MissingRevision {
                    era: state.era,
                    revision,
                    ranges: bitmap.missing_ranges(),
                    count_known: true,
                    last_arrival_ms: bitmap.last_arrival_ms,
                    flowing_ms: bitmap.flowing_ms,
                    arrivals: bitmap.arrivals,
                    highest_arrived: bitmap.highest_arrived,
                }),
                None => out.push(MissingRevision {
                    era: state.era,
                    revision,
                    ranges: vec![PartRange::new(0, MAX_WANT_PARTS as u16 - 1)],
                    count_known: false,
                    last_arrival_ms: None,
                    flowing_ms: 0,
                    arrivals: 0,
                    highest_arrived: None,
                }),
            }
            #[cfg(verus_only)]
            proof! {
                if out@.len() > listed.len() {
                    let m = out@.last();
                    told_push(listed, m);
                    assert(out@ =~= listed.push(m));
                    if !state.revisions@.contains_key(revision) { assert(m.ranges@ =~= seq![PartRange { first: 0, last: (MAX_WANT_PARTS - 1) as u16 }]); }
                    assert(forall|p: int| #[trigger] names(m.ranges@, p) <==> state.lacks(revision, p));
                } else {
                    assert(forall|p: int| !#[trigger] state.lacks(revision, p));
                }
            }
        }
        out
    }

    /// [`Self::missing`] as `Want` messages within the bounds of §7: each
    /// names at most [`MAX_WANT_RANGES`] ranges and [`MAX_WANT_PARTS`]
    /// parts, a long run split across several.
    ///
    /// THEOREM. For a receiver that satisfies the invariant, the `Want`s ask for
    /// exactly the parts [`Self::missing`] lists: those of tracked revisions of the
    /// stream's current era that are not held, and the first [`MAX_WANT_PARTS`] of each
    /// revision, up to the highest named, that is not tracked. None is asked for twice,
    /// and each `Want` is for this stream and era and passes [`Want::validate`]. This
    /// ends and does not panic.
    #[cfg_attr(verus_only, verus_spec(wants =>
        requires self.wf(),
        ensures
            forall|r: u32, p: int| #[trigger] sought(wants@, r, p) <==> self.lacks(stream, r, p),
            forall|i: int| 0 <= i < wants@.len() ==> (#[trigger] wants@[i]).valid() && wants@[i].target.origin == stream.origin
                && wants@[i].target.scope == stream.scope && wants@[i].target.era == self.standing_era(stream),
            all_in_order(wants@),
    ))]
    pub fn wants(&self, stream: StreamId) -> Vec<Want> {
        let missing = self.missing(stream);
        let mut wants = Vec::new();
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                it.seq().len() == missing@.len(), forall|i: int| 0 <= i < it.seq().len() ==> *#[trigger] it.seq()[i] == missing@[i],
                forall|i: int| 0 <= i < missing@.len() ==> ascending((#[trigger] missing@[i]).ranges@) && missing@[i].era == self.standing_era(stream),
                forall|i: int, j: int| 0 <= i < j < missing@.len() ==> (#[trigger] missing@[i]).revision < (#[trigger] missing@[j]).revision,
                forall|r: u32, p: int| #[trigger] sought(wants@, r, p) <==> told(missing@.take(it.index()), r, p),
                forall|i: int| 0 <= i < wants@.len() ==> (#[trigger] wants@[i]).valid() && wants@[i].target.origin == stream.origin
                    && wants@[i].target.scope == stream.scope && wants@[i].target.era == self.standing_era(stream),
                forall|i: int, j: int| 0 <= i < wants@.len() && it.index() <= j < missing@.len() ==> (#[trigger] wants@[i]).target.revision < (#[trigger] missing@[j]).revision,
                all_in_order(wants@),
        ))]
        for revision in &missing {
            let mut more = revision_wants(stream, revision);
            #[cfg(verus_only)]
            proof! { sought_more(wants@, more@, missing@, it.index()); }
            wants.append(&mut more);
        }
        #[cfg(verus_only)]
        proof! { assert(missing@.take(missing@.len() as int) =~= missing@); }
        wants
    }

    /// Drop every partial `peer` opened (its session ended). Their parts
    /// are marked missing again.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(),
        ensures final(self).wf(), final(self).thinner(*old(self)), final(self).undisturbed(*old(self)),
    ))]
    pub fn forget_peer(&mut self, peer: u64) {
        let ids: Vec<PartialId> = self
            .by_peer
            .get(&peer)
            .map(|q: &VecDeque<PartialId>| q.iter().map(|x: &PartialId| *x).collect())
            .unwrap_or_default();
        #[cfg_attr(verus_only, verus_spec(invariant self.wf(), self.thinner(*old(self)), self.undisturbed(*old(self)),
        ))]
        for id in ids {
            #[cfg(verus_only)]
            proof_decl! { let ghost before = *self; }
            self.drop_partial(id, true);
            #[cfg(verus_only)]
            proof! { self.thinner_thinner(before, *old(self)); }
        }
    }

    /// Forget every stream of `origin`, and its partials, without events.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(),
        ensures final(self).wf(), final(self).thinner(*old(self)), final(self).undisturbed(*old(self)),
    ))]
    pub fn forget_origin(&mut self, origin: u64) {
        #[cfg(verus_only)]
        proof! { broadcast use all_keys; }
        let of_origin = self.partials.keys().filter(
            #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (id.stream.origin == origin)))]
            |id: &&PartialId| id.stream.origin == origin,
        );
        let ids: Vec<PartialId> = of_origin
            .map(
                #[cfg_attr(verus_only, verus_spec(id: PartialId => ensures id == *x))]
                |x: &PartialId| *x,
            )
            .collect();
        #[cfg(verus_only)]
        proof! {
            assert forall|id: PartialId| #[trigger] self.partials@.contains_key(id) && id.stream.origin == origin implies ids@.contains(id) by {
                let keys = IteratorSpec::remaining(&filter_iter(of_origin));
                refs_index(keys);
                assert(keys.unref().to_set().contains(id));
                let i = choose|i: int| 0 <= i < keys.len() && *#[trigger] keys[i] == id;
                kept_is_there(keys, filter_keep(of_origin), IteratorSpec::remaining(&of_origin), i);
                let k = choose|k: int| 0 <= k < IteratorSpec::remaining(&of_origin).len() && IteratorSpec::remaining(&of_origin)[k] == keys[i];
                assert(ids@[k] == id);
            }
        }
        #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    self.wf(), self.streams == old(self).streams, self.profile == old(self).profile, self.interest == old(self).interest, self.partials_from(*old(self)), it.seq() == ids@,
                    forall|i: int| 0 <= i < it.index() ==> !self.partials@.contains_key(#[trigger] ids@[i]),
        ))]
        for id in ids {
            self.remove_partial(id);
        }
        #[cfg(verus_only)]
        proof! {
            assert forall|id: PartialId| #[trigger] self.partials@.contains_key(id) implies id.stream.origin != origin by {
                if id.stream.origin == origin { assert(old(self).partials@.contains_key(id)); assert(ids@.contains(id)); }
            }
        }
        let gone: Vec<StreamId> = self
            .streams
            .keys()
            .filter(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (s.origin == origin)))]
                |s: &&StreamId| s.origin == origin,
            )
            .map(
                #[cfg_attr(verus_only, verus_spec(s: StreamId => ensures s == *x))]
                |x: &StreamId| *x,
            )
            .collect();
        #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    self.wf(), self.thinner(*old(self)), self.undisturbed(*old(self)), forall|i: int| 0 <= i < it.seq().len() ==> (#[trigger] it.seq()[i]).origin == origin,
                    forall|id: PartialId| #[trigger] self.partials@.contains_key(id) ==> id.stream.origin != origin,
        ))]
        for stream in gone {
            #[cfg(verus_only)]
            proof! { broadcast use all_keys; }
            if let Some(state) = self.streams.remove(&stream) {
                self.order.remove(&(state.rank, stream));
                self.incomplete.remove(&stream);
            }
        }
    }
}

/// One missing revision of `stream` as `Want` messages within the bounds
/// of §7: each names at most [`MAX_WANT_RANGES`] ranges and
/// [`MAX_WANT_PARTS`] parts, a long run split across several. What
/// [`CapPartReceiver::wants`] does for every missing revision, for a
/// caller that asks only for the revisions due.
///
/// THEOREM. If the missing ranges are ascending and none is inverted, as those of
/// [`CapPartReceiver::missing`] are, the `Want`s name exactly the parts in them, and
/// none twice. Each `Want` is for that revision and passes [`Want::validate`]: 1 to
/// [`MAX_WANT_RANGES`] ascending ranges, at most [`MAX_WANT_PARTS`] parts. This ends
/// and does not panic.
#[cfg_attr(verus_only, verus_spec(wants =>
    requires ascending(missing.ranges@),
    ensures
        forall|p: int| #[trigger] asks(wants@, p) <==> names(missing.ranges@, p),
        forall|i: int| 0 <= i < wants@.len() ==> (#[trigger] wants@[i]).valid()
            && wants@[i].target == (RevisionId { origin: stream.origin, scope: stream.scope, era: missing.era, revision: missing.revision }),
        in_order(wants@),
))]
pub fn revision_wants(stream: StreamId, missing: &MissingRevision) -> Vec<Want> {
    let target = RevisionId {
        origin: stream.origin,
        scope: stream.scope,
        era: missing.era,
        revision: missing.revision,
    };
    let mut wants = Vec::new();
    let mut ranges: Vec<PartRange> = Vec::new();
    let mut parts = 0usize;
    #[cfg(verus_only)]
    proof_decl! {
        let ghost src = missing.ranges@;
        let ghost mut hi = 0int;
    }
    #[cfg_attr(verus_only, verus_spec(it =>
        invariant
            src == missing.ranges@, ascending(src),
            it.seq().len() == src.len(), forall|i: int| 0 <= i < it.seq().len() ==> *#[trigger] it.seq()[i] == src[i],
            hi == (if it.index() == 0 { 0 } else { src[it.index() - 1].last + 1 }),
            split_up(wants@, ranges@, src, hi, target), parts == parts_in(ranges@),
    ))]
    for range in &missing.ranges {
        let mut first = range.first;
        #[cfg(verus_only)]
        proof! { split_skip(wants@, ranges@, src, hi, it.index(), target); }
        #[cfg_attr(verus_only, verus_spec(
            invariant
                src == missing.ranges@, 0 <= it.index() < src.len(), *range == src[it.index()],
                range.first <= first <= range.last, parts == parts_in(ranges@),
            invariant_except_break
                split_up(wants@, ranges@, src, first as int, target),
            ensures split_up(wants@, ranges@, src, range.last + 1, target),
            decreases range.last - first,
        ))]
        loop {
            if ranges.len() == MAX_WANT_RANGES || parts == MAX_WANT_PARTS {
                #[cfg(verus_only)]
                proof! { split_flush(wants@, Want { target, ranges }, src, first as int); }
                wants.push(Want {
                    target,
                    ranges: core::mem::take(&mut ranges),
                });
                parts = 0;
            }
            let room = (MAX_WANT_PARTS - parts) as u32;
            let span = u32::from(range.last - first) + 1;
            let take = span.min(room);
            let last = first + (take - 1) as u16;
            #[cfg(verus_only)]
            proof! {
                let piece = PartRange { first, last };
                split_push(wants@, ranges@, src, piece, it.index(), target);
                names_push(ranges@, piece);
            }
            ranges.push(PartRange::new(first, last));
            parts += take as usize;
            if last == range.last {
                break;
            }
            first = last + 1;
        }
        #[cfg(verus_only)]
        proof! { hi = range.last + 1; }
    }
    #[cfg(verus_only)]
    proof! { split_done(wants@, ranges, src, hi, target); }
    if !ranges.is_empty() {
        wants.push(Want { target, ranges });
    }
    wants
}
