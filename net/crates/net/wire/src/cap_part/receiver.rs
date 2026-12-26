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
//!   [`CapPartReceiver::wants`] name what is not.
//! - **Last writer wins, per entry, by `(era, revision)`** (§6), with
//!   tombstones, so parts are order-independent within an era.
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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use bytes::Bytes;

use super::{
    EntryKey, EntryKind, EntryRecord, Part, PartPayload, PartRange, RevisionId, SliceFraming, Want,
    MAX_WANT_PARTS, MAX_WANT_RANGES,
};

/// The local budgets of one receiver (rule 7, decision 9). Compile-time
/// constants per profile; a receiver is built with one.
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
/// day covers any re-announce interval up to 12 hours.
const MAX_TTL_SECS: u32 = 86_400;

impl ReceiverProfile {
    /// A native node: 16 partials per peer, 1 MiB entries, a 5 s window.
    /// Per stream, the core's per-origin entry store budgets
    /// (`EntryStoreLimits::DEFAULT`): 8 MiB of bodies, and 16,384 entries
    /// and tombstones (8,192 tags' worth of entries, every entry but a
    /// `meta` costing a tag, with as many again for `meta` entries and
    /// tombstones). At most 2^20 streams: the capability fold's operating
    /// point is a million publishers (`CAPABILITY_FOLD_SCALE_PLAN.md`).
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Now {
    /// Monotonic milliseconds, from any fixed origin.
    pub mono_ms: u64,
    /// Unix time in milliseconds.
    pub unix_ms: u64,
}

impl Now {
    fn unix_secs(self) -> u64 {
        self.unix_ms / 1000
    }
}

/// The kinds a receiver keeps. Entries of other kinds are skipped
/// silently (rule 7), multi-part ones without being buffered past their
/// first slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KindInterest([u64; 4]);

impl KindInterest {
    /// Every kind, known or not.
    pub const ALL: Self = Self([u64::MAX; 4]);

    /// Only `kinds`.
    pub fn only(kinds: &[EntryKind]) -> Self {
        let mut mask = [0u64; 4];
        for kind in kinds {
            mask[usize::from(kind.0 / 64)] |= 1 << (kind.0 % 64);
        }
        Self(mask)
    }

    /// Whether `kind` is kept.
    pub fn contains(&self, kind: EntryKind) -> bool {
        self.0[usize::from(kind.0 / 64)] & (1 << (kind.0 % 64)) != 0
    }
}

impl Default for KindInterest {
    fn default() -> Self {
        Self::ALL
    }
}

/// One announce stream: an origin (its node id) and a scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId {
    /// The origin's node id.
    pub origin: u64,
    /// The scope within the origin.
    pub scope: u16,
}

/// A materialized entry.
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
pub const FLOW_PAUSE_MS: u64 = 500;

/// One revision whose parts are not all present.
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
}

impl Bitmap {
    fn new(part_count: u16) -> Self {
        Self {
            part_count,
            bits: vec![0; usize::from(part_count).div_ceil(64)],
            have: 0,
            last_arrival_ms: None,
            last_new_ms: None,
            flowing_ms: 0,
            arrivals: 0,
            highest_arrived: None,
        }
    }

    fn get(&self, part: u16) -> bool {
        let i = usize::from(part);
        self.bits[i / 64] & (1 << (i % 64)) != 0
    }

    fn set(&mut self, part: u16) {
        let i = usize::from(part);
        if self.bits[i / 64] & (1 << (i % 64)) == 0 {
            self.bits[i / 64] |= 1 << (i % 64);
            self.have += 1;
        }
    }

    /// Part `part` arrived at `now_ms`: held, and counted in the
    /// revision's flow (a part already held only moves the last arrival).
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

    fn clear(&mut self, part: u16) {
        let i = usize::from(part);
        if self.bits[i / 64] & (1 << (i % 64)) != 0 {
            self.bits[i / 64] &= !(1 << (i % 64));
            self.have -= 1;
        }
    }

    fn is_full(&self) -> bool {
        self.have == u32::from(self.part_count)
    }

    /// The runs of missing parts, ascending. Whole words that are all
    /// held or all missing are stepped over at once.
    fn missing_ranges(&self) -> Vec<PartRange> {
        let count = u32::from(self.part_count);
        let mut ranges = Vec::new();
        let mut start: Option<u32> = None;
        let mut part = 0u32;
        while part < count {
            let word = self.bits[(part / 64) as usize];
            let whole = part.is_multiple_of(64) && part + 64 <= count;
            let (held, step) = if whole && (word == 0 || word == u64::MAX) {
                (word == u64::MAX, 64)
            } else {
                (word & (1 << (part % 64)) != 0, 1)
            };
            match (held, start) {
                (false, None) => start = Some(part),
                (true, Some(first)) => {
                    ranges.push(PartRange::new(first as u16, (part - 1) as u16));
                    start = None;
                }
                _ => {}
            }
            part += step;
        }
        if let Some(first) = start {
            ranges.push(PartRange::new(first as u16, (count - 1) as u16));
        }
        ranges
    }
}

#[derive(Clone, Copy, Debug)]
struct Tombstone {
    era: u64,
    revision: u32,
    expiry: u32,
}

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
    /// Removals that arrived with the stream at its entry cap, of keys it
    /// did not hold. Remembered so that a late, older record of the key
    /// cannot bring it back once there is room. Unlike a refusal, one does
    /// not keep the stream incomplete: the origin asserts nothing for it.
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
}

/// A stream's place in the eviction order: one holding no entry before
/// one that does, then the least recently touched first.
type Rank = (bool, u64);

impl StreamState {
    fn new(era: u64, now: Now, profile: &ReceiverProfile) -> Self {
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
        }
    }

    /// Whether nothing of the current era is held any more: every entry,
    /// tombstone and part of it has expired.
    fn lapsed(&self, now: Now) -> bool {
        let secs = now.unix_secs();
        u64::from(self.era_seen_until) <= secs
            && self.entries.values().all(|e| u64::from(e.expiry) <= secs)
            && self
                .tombstones
                .values()
                .all(|t| u64::from(t.expiry) <= secs)
    }

    fn insert_entry(&mut self, key: EntryKey, entry: Entry) -> bool {
        self.held_bytes += entry.body.len();
        match self.entries.insert(key, entry) {
            Some(old) => {
                self.held_bytes -= old.body.len();
                true
            }
            None => false,
        }
    }

    fn remove_entry(&mut self, key: &EntryKey) -> Option<Entry> {
        let old = self.entries.remove(key)?;
        self.held_bytes -= old.body.len();
        Some(old)
    }

    /// Whether a record of `key` at `version` is no news: a tombstone,
    /// entry, refusal or removal at that version or later is held.
    fn is_stale(&self, key: &EntryKey, version: (u64, u32)) -> bool {
        let at_or_after = |t: &Tombstone| (t.era, t.revision) >= version;
        self.tombstones.get(key).is_some_and(at_or_after)
            || self.refused.get(key).is_some_and(at_or_after)
            || self.removed_unheld.get(key).is_some_and(at_or_after)
            || self
                .entries
                .get(key)
                .is_some_and(|e| (e.era, e.revision) >= version)
    }

    /// Whether one more refusal or removal of a key can be remembered.
    fn may_remember(&self, profile: &ReceiverProfile) -> bool {
        self.refused.len() + self.removed_unheld.len() < profile.max_entries_per_stream
    }

    fn compute_complete(&self) -> bool {
        self.refused.is_empty()
            && self.refused_overflow.is_none()
            && (0..=self.highest_revision)
                .all(|r| self.revisions.get(&r).is_some_and(Bitmap::is_full))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct PartialId {
    stream: StreamId,
    key: EntryKey,
    era: u64,
    revision: u32,
}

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

impl CapPartReceiver {
    /// A receiver under `profile`, keeping every kind.
    pub fn new(profile: ReceiverProfile) -> Self {
        Self {
            profile,
            interest: KindInterest::ALL,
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
    pub fn with_interest(mut self, interest: KindInterest) -> Self {
        self.interest = interest;
        self
    }

    /// The profile.
    pub fn profile(&self) -> &ReceiverProfile {
        &self.profile
    }

    /// The counters.
    pub fn counters(&self) -> ReceiverCounters {
        self.counters
    }

    /// Drain the queued events, oldest first.
    pub fn take_events(&mut self) -> Vec<ReceiverEvent> {
        core::mem::take(&mut self.events)
    }

    /// The streams held.
    pub fn streams(&self) -> impl Iterator<Item = StreamId> + '_ {
        self.streams.keys().copied()
    }

    /// The held streams that are not complete (§5), in order: the only
    /// ones [`Self::missing`] can name anything of.
    pub fn incomplete_streams(&self) -> impl Iterator<Item = StreamId> + '_ {
        self.incomplete.iter().copied()
    }

    /// The stream's current era and the highest revision of it named.
    pub fn era(&self, stream: StreamId) -> Option<(u64, u32)> {
        self.streams
            .get(&stream)
            .map(|s| (s.era, s.highest_revision))
    }

    /// Whether the stream is complete (§5).
    pub fn is_complete(&self, stream: StreamId) -> bool {
        self.streams.get(&stream).is_some_and(|s| s.complete)
    }

    /// One materialized entry.
    pub fn entry(&self, stream: StreamId, key: EntryKey) -> Option<&Entry> {
        self.streams.get(&stream)?.entries.get(&key)
    }

    /// The stream's materialized entries.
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
    pub fn holds_part(&self, stream: StreamId, era: u64, revision: u32, part_number: u16) -> bool {
        self.streams.get(&stream).is_some_and(|s| {
            s.era == era
                && s.revisions
                    .get(&revision)
                    .is_some_and(|b| part_number < b.part_count && b.get(part_number))
        })
    }

    /// Entry body bytes `stream` holds.
    pub fn stream_bytes(&self, stream: StreamId) -> usize {
        self.streams.get(&stream).map_or(0, |s| s.held_bytes)
    }

    /// Partial entries `peer` has open.
    pub fn partial_count(&self, peer: u64) -> usize {
        self.by_peer.get(&peer).map_or(0, VecDeque::len)
    }

    /// Bytes buffered in partial entries, over every peer.
    pub fn partial_bytes(&self) -> usize {
        self.partials
            .values()
            .flat_map(|p| p.slices.iter().flatten())
            .map(|(_, data)| data.len())
            .sum()
    }

    /// Take in one **verified** part, delivered by session peer `peer`,
    /// from the origin whose node id is `origin`.
    pub fn receive(&mut self, peer: u64, origin: u64, part: &Part<'_>, now: Now) -> PartVerdict {
        self.expire_partials(now);
        // The clock stepped back: this part may expire by the second last
        // swept, which has to be swept again when it comes round.
        self.swept_secs.take_if(|swept| *swept > now.unix_secs());
        let verdict = self.receive_inner(peer, origin, part, now);
        let counter = match verdict {
            PartVerdict::Accepted => &mut self.counters.parts_accepted,
            PartVerdict::Duplicate => &mut self.counters.parts_duplicate,
            PartVerdict::StaleEra => &mut self.counters.parts_stale_era,
            PartVerdict::Expired => &mut self.counters.parts_expired,
            PartVerdict::Inconsistent => &mut self.counters.parts_inconsistent,
            PartVerdict::OverBudget => &mut self.counters.parts_over_budget,
        };
        *counter += 1;
        verdict
    }

    fn receive_inner(&mut self, peer: u64, origin: u64, part: &Part<'_>, now: Now) -> PartVerdict {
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
        match self.streams.get(&stream).map(|s| (s.era, s.lapsed(now))) {
            None => {
                while self.streams.len() >= self.profile.max_streams.max(1) {
                    let Some(&(_, victim)) = self.order.first() else {
                        break;
                    };
                    self.evict_stream(victim);
                }
                let mut state = StreamState::new(header.era, now, &self.profile);
                self.touches += 1;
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
        let Some(state) = self.streams.get_mut(&stream) else {
            return PartVerdict::Inconsistent;
        };
        state.era_seen_until = state.era_seen_until.max(expiry);
        state.highest_revision = state.highest_revision.max(header.revision);
        let tracked = &mut state.tracked_parts;
        let bitmap = state.revisions.entry(header.revision).or_insert_with(|| {
            *tracked += usize::from(header.part_count);
            Bitmap::new(header.part_count)
        });
        if !part.is_refresh() {
            bitmap.arrive(header.part_number, now.mono_ms);
        }

        match &part.payload {
            PartPayload::Refresh => {
                if !state.era_from_future {
                    for entry in state.entries.values_mut() {
                        if entry.era == header.era && entry.revision <= header.revision {
                            entry.expiry = entry.expiry.max(expiry);
                        }
                    }
                    // A refusal is extended like the entry it stands for:
                    // the origin still asserts it.
                    for tombstone in state
                        .tombstones
                        .values_mut()
                        .chain(state.refused.values_mut())
                        .chain(state.removed_unheld.values_mut())
                    {
                        if tombstone.era == header.era && tombstone.revision <= header.revision {
                            tombstone.expiry = tombstone.expiry.max(expiry);
                        }
                    }
                }
            }
            PartPayload::Records(records) => {
                for record in records {
                    self.apply_record(stream, record, header.era, header.revision, expiry);
                }
            }
            PartPayload::Slice { framing, data } => {
                self.apply_slice(
                    peer,
                    stream,
                    framing,
                    data,
                    header.part_number,
                    (header.era, header.revision, expiry),
                    now,
                );
            }
        }
        self.update_completeness(stream);
        self.touch(stream, true);
        PartVerdict::Accepted
    }

    /// Re-rank `stream` in the eviction order: whether it holds an entry
    /// now, and (with `bump`) that it took a part just now.
    fn touch(&mut self, stream: StreamId, bump: bool) {
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        let seq = if bump {
            self.touches += 1;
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
    fn evict_stream(&mut self, stream: StreamId) {
        let ids: Vec<PartialId> = self
            .partials
            .keys()
            .filter(|id| id.stream == stream)
            .copied()
            .collect();
        for id in ids {
            self.remove_partial(id);
        }
        let Some(state) = self.streams.remove(&stream) else {
            return;
        };
        self.order.remove(&(state.rank, stream));
        self.incomplete.remove(&stream);
        self.counters.streams_evicted += 1;
        let mut gone: Vec<(EntryKey, Entry)> = state.entries.into_iter().collect();
        gone.sort_by_key(|(key, _)| *key);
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
    fn start_era(&mut self, stream: StreamId, era: u64, now: Now) {
        let fenced: Vec<PartialId> = self
            .partials
            .keys()
            .filter(|id| id.stream == stream && id.era != era)
            .copied()
            .collect();
        for id in fenced {
            self.drop_partial(id, false);
            self.counters.partials_fenced += 1;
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
            let mut gone: Vec<(EntryKey, Entry)> = state.entries.drain().collect();
            gone.sort_by_key(|(key, _)| *key);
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
    fn apply_record(
        &mut self,
        stream: StreamId,
        record: &EntryRecord<'_>,
        era: u64,
        revision: u32,
        expiry: u32,
    ) {
        let key = record.entry_key(stream.scope);
        self.supersede_partials(stream, key, (era, revision));
        if !self.interest.contains(record.kind) {
            self.counters.records_skipped_interest += 1;
            return;
        }
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        let version = (era, revision);
        if state.is_stale(&key, version) {
            self.counters.records_stale += 1;
            return;
        }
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
                self.counters.records_over_stream_budget += 1;
                if state.may_remember(&self.profile) {
                    let removal = Tombstone {
                        era,
                        revision,
                        expiry,
                    };
                    state.removed_unheld.insert(key, removal);
                } else {
                    state.refused_overflow = Some(era);
                }
            }
            None => {
                state.tombstones.insert(
                    key,
                    Tombstone {
                        era,
                        revision,
                        expiry,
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
            }
            Some(body) => {
                state.tombstones.remove(&key);
                // The stream's local caps (slice 7): a new entry past the
                // entry cap, or any upsert past the byte cap, is skipped
                // silently — and the version it supersedes leaves, since
                // the origin no longer asserts it.
                let held = state.entries.get(&key).map(|e| e.body.len());
                let over_count = at_cap;
                let over_bytes = (state.held_bytes - held.unwrap_or(0)).saturating_add(body.len())
                    > self.profile.max_stream_bytes;
                if over_count || over_bytes {
                    self.counters.records_over_stream_budget += 1;
                    self.refuse_record(stream, key, (era, revision, expiry));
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
        let key = framing.entry_key;
        let version = (era, revision);
        // Rule 7: an entry over the local maximum is never buffered. It
        // is refused, not merely absent: its first slice names its kind,
        // and one inside the interest keeps the stream incomplete while
        // it stands (one outside it is skipped for that, as always).
        if framing.entry_len as usize > self.profile.max_entry_bytes {
            self.counters.slices_skipped_oversize += 1;
            let wanted = framing.slice_index == 0
                && data
                    .first()
                    .is_some_and(|kind| self.interest.contains(EntryKind(*kind)));
            let fresh = self
                .streams
                .get(&stream)
                .is_some_and(|state| !state.is_stale(&key, version));
            if wanted && fresh {
                self.refuse_record(stream, key, (era, revision, expiry));
            }
            return;
        }
        {
            let Some(state) = self.streams.get(&stream) else {
                return;
            };
            if state.skipped.contains(&(key, revision)) {
                self.counters.records_skipped_interest += 1;
                return;
            }
            if state.is_stale(&key, version) {
                self.counters.records_stale += 1;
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
                    self.counters.records_skipped_interest += 1;
                    return;
                }
            }
        }
        if !self.partials.contains_key(&id) {
            // Rule 7: the peer's oldest partial makes room.
            while self.partial_count(peer) >= self.profile.max_partials_per_peer {
                let Some(oldest) = self.by_peer.get(&peer).and_then(|q| q.front().copied()) else {
                    break;
                };
                self.drop_partial(oldest, true);
                self.counters.partials_evicted += 1;
            }
            self.next_seq += 1;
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
            self.by_peer.entry(peer).or_default().push_back(id);
        }
        let Some(partial) = self.partials.get_mut(&id) else {
            return;
        };
        let index = usize::from(framing.slice_index);
        if partial.slices[index].is_none() {
            partial.slices[index] = Some((part_number, Bytes::copy_from_slice(data)));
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
        for (_, slice) in partial.slices.iter().flatten() {
            bytes.extend_from_slice(slice);
        }
        match EntryRecord::decode_exact(&bytes) {
            Ok(record) if record.entry_key(stream.scope) == key => {
                self.apply_record(stream, &record, era, revision, min_expiry);
            }
            _ => self.counters.entries_key_mismatch += 1,
        }
    }

    /// This receiver will not hold `key` as asserted at `(era, revision)`
    /// (a local budget, rule 7). The version it supersedes leaves — the
    /// origin no longer asserts it — and the refusal is remembered, so
    /// the stream is not complete while it stands and an older record of
    /// the key cannot come back in its place.
    fn refuse_record(
        &mut self,
        stream: StreamId,
        key: EntryKey,
        (era, revision, expiry): (u64, u32, u32),
    ) {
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
    fn supersede_partials(&mut self, stream: StreamId, key: EntryKey, version: (u64, u32)) {
        let older: Vec<PartialId> = self
            .partials
            .keys()
            .filter(|id| id.stream == stream && id.key == key && (id.era, id.revision) < version)
            .copied()
            .collect();
        for id in older {
            self.drop_partial(id, false);
            self.counters.partials_superseded += 1;
        }
    }

    fn remove_partial(&mut self, id: PartialId) -> Option<Partial> {
        let partial = self.partials.remove(&id)?;
        if let Some(queue) = self.by_peer.get_mut(&partial.owner) {
            queue.retain(|other| *other != id);
            if queue.is_empty() {
                self.by_peer.remove(&partial.owner);
            }
        }
        Some(partial)
    }

    /// Drop a partial. With `unreceive`, the parts it held are marked
    /// missing again — an evicted or expired partial is as if never
    /// received, so a re-request can fetch its parts again (rules 6, 10).
    fn drop_partial(&mut self, id: PartialId, unreceive: bool) {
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
            for (part_number, _) in partial.slices.iter().flatten() {
                bitmap.clear(*part_number);
            }
        }
        // A part made missing again can only make the stream incomplete.
        self.update_completeness(id.stream);
    }

    /// Returns how many partials were dropped.
    fn expire_partials(&mut self, now: Now) -> usize {
        let window = self.profile.multipart_window_ms;
        let mut expired: Vec<(u64, PartialId)> = self
            .partials
            .iter()
            .filter(|(_, p)| now.mono_ms >= p.opened_ms.saturating_add(window))
            .map(|(id, p)| (p.seq, *id))
            .collect();
        expired.sort_by_key(|(seq, _)| *seq);
        let dropped = expired.len();
        for (_, id) in expired {
            self.drop_partial(id, true);
            self.counters.partials_expired += 1;
        }
        dropped
    }

    fn update_completeness(&mut self, stream: StreamId) {
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        // §5: the era sweep, once per era, when revision 0 is complete.
        if !state.swept && state.revisions.get(&0).is_some_and(Bitmap::is_full) {
            state.swept = true;
            let era = state.era;
            let mut gone: Vec<EntryKey> = state
                .entries
                .iter()
                .filter(|(_, e)| e.era < era)
                .map(|(key, _)| *key)
                .collect();
            gone.sort();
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
            // Refusals of older eras the current one did not re-assert
            // leave with them.
            state.refused.retain(|_, t| t.era >= era);
            if state.refused_overflow.is_some_and(|at| at < era) {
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
    pub fn tick(&mut self, now: Now) {
        let dropped = self.expire_partials(now);
        let secs = now.unix_secs();
        if dropped == 0 && self.swept_secs == Some(secs) {
            return;
        }
        self.swept_secs = Some(secs);
        let mut ids: Vec<StreamId> = self.streams.keys().copied().collect();
        ids.sort();
        for stream in ids {
            let Some(state) = self.streams.get_mut(&stream) else {
                continue;
            };
            let mut gone: Vec<EntryKey> = state
                .entries
                .iter()
                .filter(|(_, e)| u64::from(e.expiry) <= secs)
                .map(|(key, _)| *key)
                .collect();
            gone.sort();
            for key in gone {
                if let Some(entry) = state.remove_entry(&key) {
                    self.events.push(ReceiverEvent::EntryRemoved {
                        stream,
                        key,
                        entry,
                        reason: RemovalReason::Expired,
                    });
                }
            }
            state.tombstones.retain(|_, t| u64::from(t.expiry) > secs);
            let refusals = state.refused.len();
            state.refused.retain(|_, t| u64::from(t.expiry) > secs);
            state
                .removed_unheld
                .retain(|_, t| u64::from(t.expiry) > secs);
            let refusals_lapsed = state.refused.len() != refusals;
            let idle = state.entries.is_empty()
                && state.tombstones.is_empty()
                && state.refused.is_empty()
                && state.removed_unheld.is_empty()
                && u64::from(state.era_seen_until) <= secs
                && !self.partials.keys().any(|id| id.stream == stream);
            if idle {
                if let Some(state) = self.streams.remove(&stream) {
                    self.order.remove(&(state.rank, stream));
                    self.incomplete.remove(&stream);
                }
            } else {
                self.touch(stream, false);
                if refusals_lapsed {
                    self.update_completeness(stream);
                }
            }
        }
    }

    /// Expire everything held without telling [`Self::tick`], so a test can
    /// see which ticks walk the streams.
    #[cfg(test)]
    pub(super) fn age_entries_for_test(&mut self) {
        for state in self.streams.values_mut() {
            for entry in state.entries.values_mut() {
                entry.expiry = 1;
            }
        }
    }

    /// What `stream` is missing of its current era, revision by revision
    /// (§7). Empty when it is complete or unknown.
    pub fn missing(&self, stream: StreamId) -> Vec<MissingRevision> {
        let Some(state) = self.streams.get(&stream) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for revision in 0..=state.highest_revision {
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
        }
        out
    }

    /// [`Self::missing`] as `Want` messages within the bounds of §7: each
    /// names at most [`MAX_WANT_RANGES`] ranges and [`MAX_WANT_PARTS`]
    /// parts, a long run split across several.
    pub fn wants(&self, stream: StreamId) -> Vec<Want> {
        self.missing(stream)
            .iter()
            .flat_map(|missing| revision_wants(stream, missing))
            .collect()
    }

    /// Drop every partial `peer` opened (its session ended). Their parts
    /// are marked missing again.
    pub fn forget_peer(&mut self, peer: u64) {
        let ids: Vec<PartialId> = self
            .by_peer
            .get(&peer)
            .map(|q| q.iter().copied().collect())
            .unwrap_or_default();
        for id in ids {
            self.drop_partial(id, true);
        }
    }

    /// Forget every stream of `origin`, and its partials, without events.
    pub fn forget_origin(&mut self, origin: u64) {
        let ids: Vec<PartialId> = self
            .partials
            .keys()
            .filter(|id| id.stream.origin == origin)
            .copied()
            .collect();
        for id in ids {
            self.remove_partial(id);
        }
        let (order, incomplete) = (&mut self.order, &mut self.incomplete);
        self.streams.retain(|stream, state| {
            let keep = stream.origin != origin;
            if !keep {
                order.remove(&(state.rank, *stream));
                incomplete.remove(stream);
            }
            keep
        });
    }
}

/// One missing revision of `stream` as `Want` messages within the bounds
/// of §7: each names at most [`MAX_WANT_RANGES`] ranges and
/// [`MAX_WANT_PARTS`] parts, a long run split across several. What
/// [`CapPartReceiver::wants`] does for every missing revision, for a
/// caller that asks only for the revisions due.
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
    for range in &missing.ranges {
        let mut first = range.first;
        loop {
            if ranges.len() == MAX_WANT_RANGES || parts == MAX_WANT_PARTS {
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
            ranges.push(PartRange::new(first, last));
            parts += take as usize;
            if last == range.last {
                break;
            }
            first = last + 1;
        }
    }
    if !ranges.is_empty() {
        wants.push(Want { target, ranges });
    }
    wants
}
