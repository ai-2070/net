//! Capability announcement parts: the native receive path (slice 4 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! A child module of `mesh` (included with `#[path]`), so the glue below
//! can use the dispatch context and the forwarding primitives the
//! whole-set announcement path uses.
//!
//! What lands here, by the plan's sections:
//!
//! - **Receive** (`0x0C05`, §3): each part is decoded, deduplicated on
//!   `(origin, scope, era, revision, part_number)` — a refresh, whose
//!   `part_number` is always 0, also on its signed expiry — and charged
//!   to its session's verification budget ([`PART_VERIFY_BUDGET_PER_SEC`],
//!   decision 12) BEFORE its signature is checked against the origin's
//!   key. Only then is it trusted: the TOFU pin and the route to the
//!   origin come from any verified part (§1), and the sans-IO
//!   [`CapPartReceiver`] takes it in.
//! - **Entries** (§9): the receiver's events feed the per-entry
//!   [`EntryStore`] for the public stream (scope 0), whose per-origin
//!   union is installed into the capability fold by a coalesced flush.
//!   The ownership projection is verified from the `node` entry's cert;
//!   the blob-heat cap applies per `tags`/`heat` entry and the chain-heat
//!   claim rule on the union.
//! - **Forwarding** (§8): cut-through and verbatim — a part is forwarded
//!   the moment it verifies, with only `hop_count` bumped, under the same
//!   split horizon, hop limit, partition and tenant rules as a whole-set
//!   announcement.
//! - **The relay part cache** (§7): the verified parts of each origin's
//!   current era, verbatim, at most [`RELAY_PART_CACHE_BYTES`], least
//!   recently used origin first out. It answers `Want`s (any holder can:
//!   parts are signed) under a per-peer token bucket
//!   ([`REPAIR_SERVE_BUDGET_PER_SEC`]) and replays to late attachers.
//!   A cached part past its own signed expiry is never sent (review
//!   after v0.48): every receiver refuses it before anything else, and a
//!   refused part also sits in the receiver's dedup. The cache fetches an
//!   unexpired copy instead, from its own source for that revision, and
//!   passes it on to the peers that wanted it ([`PULL_WAIT_MS`]).
//! - **The repair client** (§7): a revision with parts missing is asked
//!   for [`REPAIR_QUIET_MS`] after its last part arrived, from the peers
//!   that delivered parts of it, then the peers that delivered parts of
//!   its era, then the origin if it is a session peer; backing off to the
//!   multi-part window, then waiting for the stream's next part or
//!   refresh. `NotHeld` moves to the next source.
//! - **Legacy** (decision 11): a whole-set `0x0C00` announcement keeps its
//!   own path and stays one complete era there; once any part of an
//!   origin has verified, its `0x0C00` is no longer applied
//!   ([`CapabilityParts::speaks_parts`]).
//! - **Emission** (slice 5):
//!   this node's own parts come from the [`emit::PartEmitter`] it holds
//!   here, which keeps the current era's parts so the node answers `Want`s
//!   for them and replays a beacon of them to late attachers (the relay
//!   cache never holds a node's own parts). They are renewed to the
//!   latest keep-alive's expiry before they are handed out, so none a
//!   peer is given has expired while the node announces.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use bytes::Bytes;
use net_wire::cap_part::{
    revision_wants, set_part_hop_count, CapPartReceiver, EntryRecord, NotHeld, Part, PartHeader,
    PartRange, PartVerdict, ReceiverEvent, ReceiverProfile, RepairMessage, RevisionId, StreamId,
    Want,
};

use super::{
    send_subprotocol_event, DispatchCtx, MeshNode, PeerRecipient, MAX_BLOB_HEAT_TAGS_PER_ANNOUNCE,
};
use crate::adapter::net::behavior::broadcast::{
    SUBPROTOCOL_CAPABILITY_PART, SUBPROTOCOL_CAPABILITY_REPAIR,
};
use crate::adapter::net::behavior::capability::{
    CapabilityAnnouncement, CapabilitySet, MAX_CAPABILITY_HOPS,
};
use crate::adapter::net::behavior::capability_entry::{
    blob_heat_tag_count, entries_from_announcement, verify_node_entry_owner, Assertion,
    CapabilityEntry, EntryBody, EntryError, EntryKind, EntryRefusal, EntryStore, EntryStoreLimits,
    Now,
};
use crate::adapter::net::behavior::fold::capability::VerifiedOwner;
use crate::adapter::net::behavior::fold::{CapabilityFold, Fold};
use crate::adapter::net::behavior::org_revocation::OrgRevocationState;
use crate::adapter::net::identity::EntityId;
use emit::EmitEntry;

/// Part verifications one session may cost this node per second
/// (decision 12). Parts over it are dropped before verification and
/// counted.
pub const PART_VERIFY_BUDGET_PER_SEC: u32 = 2_000;

/// Parts this node serves one peer per second in answer to `Want`s (§7).
pub const REPAIR_SERVE_BUDGET_PER_SEC: u32 = 256;

/// The relay part cache's budget (decision 9).
pub const RELAY_PART_CACHE_BYTES: usize = 64 << 20;

/// How long after the last part of a revision arrived the repair client
/// waits, at least, before asking for what is missing (§7). A revision
/// missing more than its pace would deliver in that time waits longer, up
/// to the multipart window
/// ([`MissingRevision::overdue`](net_wire::cap_part::MissingRevision::overdue)).
pub const REPAIR_QUIET_MS: u64 = 500;

/// After a revision's repair rounds give up (every source said `NotHeld`,
/// or the multi-part window passed), the first slow retry waits this
/// long, doubling up to [`REPAIR_RETRY_MAX_MS`] while the stream stays
/// quiet; any part or refresh of the stream starts a full round at once.
/// Slice 8: waiting for the next part or refresh alone left a 200-node
/// mesh at 1 % loss with stragglers until the 150 s keep-alive, and a
/// 16-hop chain at 5 % loss incomplete after 120 s — a source that said
/// `NotHeld` has usually repaired itself a second later.
pub const REPAIR_RETRY_MS: u64 = 5_000;

/// The longest wait between slow retries.
pub const REPAIR_RETRY_MAX_MS: u64 = 30_000;

/// How long a peer that wanted a cached part this node held only past
/// its expiry (a `Want`, or a late attacher's replay) is passed the
/// unexpired copies of that revision as they arrive (review after v0.48).
/// One slow retry: an asker that heard `NotHeld` asks again by then.
pub const PULL_WAIT_MS: u64 = REPAIR_RETRY_MS;

/// At most one fetch of a revision's expired cached parts per this long:
/// the parts of one revision a round of `Want`s names arrive together,
/// and one fetch asks for every expired part of the revision.
const PULL_INTERVAL_MS: u64 = 1_000;

/// Peers waiting on one revision's unexpired copies; past it, a peer
/// waits for its next `Want`.
const MAX_PULL_WAITERS: usize = 16;

/// When a peer that was given a new revision of this node's own parts gets a
/// beacon of it. A receiver asks for what it knows of: without a beacon, one
/// that lost the last change whole, which is often one packet, first heard of
/// it at the next keep-alive. The others are for a peer that could not take
/// anything yet at the first, or lost that too.
const BEACON_AFTER: [Duration; 4] = [
    Duration::from_millis(50),
    Duration::from_millis(250),
    Duration::from_millis(750),
    Duration::from_secs(2),
];

/// The era in a `Want` that is for no parts, but for beacons of the sets of the
/// node that it goes to: whoever asks does not know what that node has. An era
/// is the time that it began, so none is this one. A node that does not know
/// this answers `NotHeld`.
const ANY_ERA: u64 = 0;

/// When a node asks a peer for beacons once it hears from it again, as long as
/// they have not come.
const ASK_AFTER: [Duration; 4] = [
    Duration::ZERO,
    Duration::from_millis(300),
    Duration::from_secs(1),
    Duration::from_secs(5),
];

/// The first parts that were asked for of nodes which are not known to use the
/// peer that passed something of theirs on, by that peer and node.
#[derive(Default)]
struct FirstParts(parking_lot::Mutex<HashMap<(u64, u64), Instant>>);

impl FirstParts {
    /// One is asked for again after this long, if more of the node comes.
    const AGAIN: Duration = Duration::from_secs(1);
    /// So many are asked for in that time.
    const MOST: usize = 1_024;

    /// Whether to ask `peer` for that of `origin` now.
    fn may_ask(&self, peer: u64, origin: u64, now: Instant) -> bool {
        let is_recent = |at: &Instant| now.duration_since(*at) < Self::AGAIN;
        let mut asked = self.0.lock();
        if asked.get(&(peer, origin)).is_some_and(is_recent) {
            return false;
        }
        if asked.len() >= Self::MOST {
            asked.retain(|_, at| is_recent(at));
        }
        let has_room = asked.len() < Self::MOST;
        if has_room {
            asked.insert((peer, origin), now);
        }
        has_room
    }
}

/// The peers that are owed beacons of one of this node's own streams.
#[derive(Default)]
struct OwedBeacons(parking_lot::Mutex<HashMap<u64, (Instant, usize)>>);

impl OwedBeacons {
    /// `peer` was just given something new. What it was owed before is part of
    /// that.
    fn owe(&self, peer: u64) {
        self.0.lock().insert(peer, (Instant::now(), 0));
    }

    /// `peer` asked for them. Asking often does not put them off, nor bring more.
    fn owe_if_none(&self, peer: u64) {
        self.0.lock().entry(peer).or_insert((Instant::now(), 0));
    }

    /// The peers whose next beacon is due, counted as sent.
    fn take_due(&self) -> Vec<u64> {
        let mut owed = self.0.lock();
        let mut due = Vec::new();
        owed.retain(|peer, (since, sent)| {
            if since.elapsed() >= BEACON_AFTER[*sent] {
                due.push(*peer);
                *sent += 1;
            }
            *sent < BEACON_AFTER.len()
        });
        due
    }
}

/// Own parts sent back to back before a short pause (slice 5 pacing).
pub(super) const EMIT_CHUNK: usize = 16;

/// The pause between chunks of own parts.
const EMIT_PAUSE: Duration = Duration::from_millis(2);

/// Own parts sent to one peer at full chunk speed before the rate below
/// applies: half the receiver's one-second verification burst.
const EMIT_BURST: usize = (PART_VERIFY_BUDGET_PER_SEC / 2) as usize;

/// Own parts per second to one peer past [`EMIT_BURST`]: under the
/// receiver's per-session verification budget, with room for forwarded
/// parts on the same session.
const EMIT_RATE_PER_SEC: u64 = 1_500;

/// Peers one broadcast of own parts sends to at once (slice 8). Each
/// peer's send is paced on its own ([`Pacer`]); walked one after another,
/// a large era to many peers held `announce_capabilities` for the sum of
/// their pacing.
pub(super) const BROADCAST_FAN_OUT: usize = 16;

/// Paces a run of parts to ONE peer: a short pause every [`EMIT_CHUNK`]
/// parts so the run does not overrun a socket buffer on the way, and past
/// the first [`EMIT_BURST`] parts at most [`EMIT_RATE_PER_SEC`], under the
/// receiver's per-session verification budget (decision 12). Used for
/// this node's own parts (slice 5) and for late-attacher replay (slice
/// 8: a replay of a large relay cache went out unpaced, and the attacher
/// dropped everything past one second's verifications).
pub(super) struct Pacer {
    started: Instant,
    sent: usize,
}

impl Pacer {
    pub(super) fn new() -> Self {
        Self {
            started: Instant::now(),
            sent: 0,
        }
    }

    /// Wait, if this run is ahead of its pace, before sending one more.
    pub(super) async fn before_send(&mut self) {
        let i = self.sent;
        self.sent += 1;
        if i > 0 && i.is_multiple_of(EMIT_CHUNK) {
            let budgeted =
                (i.saturating_sub(EMIT_BURST) as u64).saturating_mul(1_000) / EMIT_RATE_PER_SEC;
            let due = self.started + Duration::from_millis(budgeted);
            let wait = due
                .saturating_duration_since(Instant::now())
                .max(EMIT_PAUSE);
            tokio::time::sleep(wait).await;
        }
    }
}

/// Parts a second this node verifies for a session peer on an open mesh that is
/// not a hub it chose: a publisher's whole set, twice over.
const STRANGER_VERIFY_BUDGET_PER_SEC: u32 = 256;

/// The entry bytes a node on an open mesh holds for all publishers together.
const STRANGERS_BYTES: usize = 256 << 20;

/// What one publisher may have on an open mesh: 256 entries, of 128 KiB in all.
const STRANGERS: ReceiverProfile = ReceiverProfile {
    max_partials_per_peer: 4,
    max_entry_bytes: 64 << 10,
    max_entries_per_stream: 256,
    max_stream_bytes: 128 << 10,
    max_streams: 1 << 15,
    max_parts_per_stream: 1_024,
    ..ReceiverProfile::NATIVE
};

/// Verified parts remembered for the pre-verification dedup.
const PART_DEDUP_CAPACITY: usize = 1 << 17;

/// Distinct delivering peers remembered per revision (repair sources).
const MAX_DELIVERERS: usize = 8;

/// Bookkeeping charged per cached part on top of its bytes.
const CACHED_PART_OVERHEAD: usize = 64;

/// The housekeeping cadence: receiver windows, expiry, deferred union
/// rebuilds and repair timing. A store change also wakes it at once.
const PARTS_TICK: Duration = Duration::from_millis(50);

/// A token bucket idle this long is full again, so it is dropped.
const BUCKET_IDLE_MS: u64 = 10_000;

#[path = "capability_parts_emit.rs"]
pub(super) mod emit;

#[path = "capability_parts_org.rs"]
pub(super) mod org;

/// The tenant an origin's parts may reach (RTC tenant confinement, P0
/// slice 2); nothing without `webrtc`.
#[cfg(feature = "webrtc")]
pub(super) type Tenant = Option<crate::adapter::net::rtc::TenantId>;
/// The tenant an origin's parts may reach; nothing without `webrtc`.
#[cfg(not(feature = "webrtc"))]
pub(super) type Tenant = ();

/// What the relay cache needs of a tenant: whether one resolved. The
/// cache is generic over it so its confinement rule is witnessed without
/// `webrtc`.
pub(super) trait CacheTenant: Copy + std::fmt::Debug {
    /// Whether a tenant is known (a session peer's), as opposed to none.
    fn resolved(&self) -> bool;
}

impl CacheTenant for () {
    fn resolved(&self) -> bool {
        false
    }
}

impl<T: Copy + std::fmt::Debug> CacheTenant for Option<T> {
    fn resolved(&self) -> bool {
        self.is_some()
    }
}

/// Counters of the capability-part plane, all monotonic except the
/// cache gauges. Read with [`MeshNode::capability_part_stats`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CapabilityPartStats {
    /// `0x0C05` events received.
    pub parts_received: u64,
    /// The bytes of those events (one count per part per link: what the
    /// parts plane costs this node's inbound links).
    pub part_bytes_received: u64,
    /// Parts that did not decode.
    pub parts_undecodable: u64,
    /// Parts refused before verification because they did not arrive on
    /// a session, or because a direct (`hop_count == 0`) part's origin is
    /// not the session peer (or not the device its RTC session was
    /// enrolled as).
    pub parts_binding_refused: u64,
    /// Parts dropped before verification as already verified.
    pub parts_duplicate: u64,
    /// Parts dropped before verification over their session's
    /// verification budget (decision 12).
    pub parts_over_verify_budget: u64,
    /// Parts refused before verification, and not forwarded, because no
    /// native receiver would track them: a scope other than the public
    /// one (org-scoped entries are slice 11's, inside `0x0C04`
    /// envelopes), or a revision or part count past
    /// [`ReceiverProfile::NATIVE`]'s budgets.
    pub parts_out_of_bounds: u64,
    /// Signature verifications performed.
    pub verifications: u64,
    /// Parts whose signature did not verify.
    pub verify_failures: u64,
    /// Verified parts the receiver took in.
    pub parts_accepted: u64,
    /// Verified parts the receiver refused (stale era, expired,
    /// inconsistent, already held).
    pub parts_refused: u64,
    /// Parts forwarded (one count per part, not per link).
    pub parts_forwarded: u64,
    /// Entries upserted into the per-entry store.
    pub entries_upserted: u64,
    /// Entries the store or the heat cap refused.
    pub entries_refused: u64,
    /// Entries whose body did not decode as their kind.
    pub entries_undecodable: u64,
    /// Per-entry watcher events produced by union rebuilds.
    pub entry_changes: u64,
    /// `Want` messages sent.
    pub wants_sent: u64,
    /// Part numbers those `Want`s named.
    pub want_parts_requested: u64,
    /// `Want` messages received.
    pub wants_received: u64,
    /// Parts resent in answer to `Want`s.
    pub parts_served: u64,
    /// Parts (or `NotHeld` answers) not sent over a peer's serve budget.
    pub serve_over_budget: u64,
    /// `NotHeld` answers sent.
    pub not_held_sent: u64,
    /// `NotHeld` answers received.
    pub not_held_received: u64,
    /// Repair messages that did not decode.
    pub repair_undecodable: u64,
    /// Parts replayed to late attachers.
    pub parts_replayed: u64,
    /// Cached parts not replayed or served because their own signed
    /// expiry had passed (review after v0.48).
    pub cache_parts_expired: u64,
    /// `Want`s this node sent for unexpired copies of cached parts that
    /// had expired.
    pub cache_pulls_sent: u64,
    /// Cached parts replaced by a copy expiring later.
    pub cache_parts_renewed: u64,
    /// Unexpired copies passed on to the peers waiting for them (each
    /// waits 5 s from its `Want` or replay).
    pub renewed_parts_passed_on: u64,
    /// Whole-set `0x0C00` announcements not applied because their origin
    /// speaks parts (decision 11).
    pub legacy_ignored: u64,
    /// Origins evicted from the relay part cache over its budget.
    pub cache_evictions: u64,
    /// Bytes the relay part cache holds now.
    pub cache_bytes: u64,
    /// Streams the relay part cache holds now.
    pub cache_streams: u64,
    /// Entry body bytes the per-entry store holds now, over every origin
    /// (each origin at most `EntryStoreLimits::max_bytes_per_origin`).
    pub store_bytes: u64,
    /// Per-origin union rebuilds the store has run (decision 7's cost).
    pub union_rebuilds: u64,
    /// This node's own parts signed: eras, revisions and refreshes
    /// (slice 5).
    pub parts_signed: u64,
    /// Eras this node started for its own stream.
    pub eras_started: u64,
    /// Revisions (diffs) this node emitted within its eras.
    pub revisions_emitted: u64,
    /// Refresh (keep-alive) parts this node emitted.
    pub refreshes_emitted: u64,
    /// This node's own held parts re-signed with its latest keep-alive's
    /// expiry before being handed out, so none has expired (review after
    /// v0.48; also counted in `parts_signed`).
    pub parts_renewed: u64,
    /// This node's own parts sent, one count per part per link
    /// (broadcast, session push, replay beacon).
    pub parts_sent: u64,
    /// The bytes of those parts.
    pub part_bytes_sent: u64,
    /// This node's own parts resent in answer to `Want`s (also counted
    /// in `parts_served`).
    pub own_parts_served: u64,
    /// Org-scoped capability parts (slice 11): this node's own owner-stream
    /// parts signed (eras, revisions and refreshes).
    pub org_parts_signed: u64,
    /// Eras this node started for its own owner stream.
    pub org_eras_started: u64,
    /// This node's own parts envelopes sent, one per envelope per link.
    pub org_envelopes_sent: u64,
    /// Parts envelopes (`0x0C04` version 2) handed to the local open step,
    /// flooded or in repair answers — a non-member counts them too, and
    /// opens none.
    pub org_envelopes_received: u64,
    /// Org parts the org receiver took in.
    pub org_parts_accepted: u64,
    /// Org parts refused: not bound to their envelope (wrong scope or
    /// provider, bad signature) or refused by the receiver (stale era,
    /// expired, inconsistent, already held).
    pub org_parts_refused: u64,
    /// Parts envelopes this node could not or would not open: no authority
    /// (a non-member), not the owner audience, or refused by the owner ingest
    /// authority.
    pub org_open_refused: u64,
    /// Parts envelopes dropped unopened over their session's budget.
    pub org_over_verify_budget: u64,
    /// Legacy owner envelopes not applied because their provider speaks org
    /// parts (decision 11).
    pub org_legacy_ignored: u64,
    /// Owner records written into the scoped-discovery store from parts.
    pub org_records_published: u64,
    /// Providers whose org stream was forgotten: floored, or past their
    /// certificate.
    pub org_streams_retracted: u64,
    /// Sealed `Want`s sent.
    pub org_wants_sent: u64,
    /// Sealed `Want`s opened and answered (with envelopes or `NotHeld`).
    pub org_wants_received: u64,
    /// Repair requests refused, silently: malformed, relayed, stale, over
    /// budget, not openable (a non-member), a foreign or floored certificate,
    /// or a scope other than the owner stream.
    pub org_wants_refused: u64,
    /// Parts envelopes served in repair answers.
    pub org_parts_served: u64,
    /// Sealed `NotHeld`s sent.
    pub org_not_held_sent: u64,
    /// Sealed `NotHeld`s received.
    pub org_not_held_received: u64,
    /// Repair-answer frames received.
    pub org_repair_answers_received: u64,
    /// Own syncs whose owner set is over what a member's record admits.
    pub org_set_over_record_cap: u64,
    /// Re-floods of this node's whole org era (decision S11-3).
    pub org_refloods: u64,
    /// Bytes the org part cache holds now.
    pub org_cache_bytes: u64,
    /// This node's own held owner-stream parts re-signed at its keep-alives
    /// (decision 1A; also counted in `org_parts_signed`).
    pub org_parts_renewed: u64,
    /// This node's own parts envelopes sealed again because a keep-alive
    /// renewed their part: an envelope carries its part verbatim, so the old
    /// one would hand out an expired part.
    pub org_envelopes_resealed: u64,
    /// Of `org_envelopes_sent`, those sent unicast in repair-answer frames: a
    /// renewed part's re-seal, given to a peer that lacked the era, which
    /// never enters a relay gate.
    pub org_envelopes_unicast: u64,
    /// Cached parts envelopes not served because their part's signed expiry
    /// had passed.
    pub org_cache_parts_expired: u64,
    /// Sealed `Want`s this node sent for unexpired copies of cached org parts
    /// that had expired.
    pub org_cache_pulls_sent: u64,
    /// Cached parts envelopes replaced by a copy whose part expires later.
    pub org_cache_parts_renewed: u64,
    /// Unexpired copies passed on to the members waiting for them (each
    /// waits 5 s from its sealed `Want`).
    pub org_renewed_parts_passed_on: u64,
    /// Parts envelopes this node's scoped relay gate admitted by evicting
    /// the oldest identity of their provider's full share.
    pub org_relay_parts_evicted: u64,
    /// Fresh parts envelopes this node's scoped relay gate refused (not
    /// forwarded, not opened): a deliverer or the gate over its parts budget,
    /// a provider over its admissions, no slot for a new share, or an
    /// identity older than its full share holds.
    pub org_relay_parts_refused: u64,
}

/// The per-part dedup key (§3). A refresh carries `part_number` 0, which
/// would collide with the revision's real part 0, so it is keyed apart,
/// by its signed expiry: a new keep-alive is a new key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct PartKey {
    origin: u64,
    scope: u16,
    era: u64,
    revision: u32,
    part_number: u16,
    refresh_expiry: Option<u32>,
}

impl PartKey {
    pub(super) fn of(origin: u64, header: &PartHeader, refresh: bool) -> Self {
        Self {
            origin,
            scope: header.scope,
            era: header.era,
            revision: header.revision,
            part_number: header.part_number,
            refresh_expiry: refresh.then_some(header.expiry),
        }
    }
}

/// Verified parts, bounded, oldest out.
#[derive(Debug, Default)]
struct Dedup {
    /// By origin, so a failed peer's parts are forgotten without walking
    /// everyone's.
    seen: HashMap<u64, HashMap<PartKey, u64>>,
    order: VecDeque<(PartKey, u64)>,
    next: u64,
}

impl Dedup {
    fn contains(&self, key: &PartKey) -> bool {
        self.seen
            .get(&key.origin)
            .is_some_and(|parts| parts.contains_key(key))
    }

    fn insert(&mut self, key: PartKey) {
        self.next += 1;
        self.seen
            .entry(key.origin)
            .or_default()
            .insert(key, self.next);
        self.order.push_back((key, self.next));
        while self.order.len() > PART_DEDUP_CAPACITY {
            if let Some((old, seq)) = self.order.pop_front() {
                let newest = self.seen.get(&old.origin).and_then(|p| p.get(&old));
                if newest == Some(&seq) {
                    self.forget(&old);
                }
            }
        }
    }

    /// Forget a part this node is asking for again, so the answer is not
    /// dropped as a duplicate (the receiver marks a part missing again
    /// when the partial entry it fed expires).
    fn forget(&mut self, key: &PartKey) {
        if let Some(parts) = self.seen.get_mut(&key.origin) {
            parts.remove(key);
            if parts.is_empty() {
                self.seen.remove(&key.origin);
            }
        }
    }

    /// Forget every part of `origin`, so its next copies verify again (and
    /// a direct one pins again) instead of dropping as duplicates.
    fn forget_origin(&mut self, origin: u64) {
        self.seen.remove(&origin);
    }
}

#[derive(Debug, Clone, Copy)]
struct TokenBucket {
    tokens: f64,
    last_ms: u64,
}

impl TokenBucket {
    fn full(rate: u32, now_ms: u64) -> Self {
        Self {
            tokens: f64::from(rate),
            last_ms: now_ms,
        }
    }

    /// Take one token at `now_ms`, refilling at `rate` per second up to a
    /// burst of one second's worth.
    fn take(&mut self, rate: u32, now_ms: u64) -> bool {
        let elapsed = now_ms.saturating_sub(self.last_ms);
        self.tokens =
            (self.tokens + elapsed as f64 * f64::from(rate) / 1_000.0).min(f64::from(rate));
        self.last_ms = now_ms;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Whether a token is there at `now_ms`, without taking it.
    fn has_token(&mut self, rate: u32, now_ms: u64) -> bool {
        let elapsed = now_ms.saturating_sub(self.last_ms);
        self.tokens =
            (self.tokens + elapsed as f64 * f64::from(rate) / 1_000.0).min(f64::from(rate));
        self.last_ms = now_ms;
        self.tokens >= 1.0
    }

    /// Take up to `n` tokens at `now_ms`; how many were taken.
    fn take_up_to(&mut self, rate: u32, now_ms: u64, n: usize) -> usize {
        let mut taken = 0;
        while taken < n && self.take(rate, now_ms) {
            taken += 1;
        }
        taken
    }
}

#[derive(Debug)]
struct CachedStream<T = Tenant> {
    era: u64,
    /// Each revision's parts by number: `(signed expiry, bytes)`.
    revisions: BTreeMap<u32, BTreeMap<u16, (u32, Bytes)>>,
    /// The latest refresh: `(revision, expiry, bytes)`.
    refresh: Option<(u32, u32, Bytes)>,
    bytes: usize,
    expiry: u32,
    touched: u64,
    tenant: T,
}

impl<T: CacheTenant> CachedStream<T> {
    fn new(era: u64, tenant: T) -> Self {
        Self {
            era,
            revisions: BTreeMap::new(),
            refresh: None,
            bytes: 0,
            expiry: 0,
            touched: 0,
            tenant,
        }
    }

    fn highest_revision(&self) -> u32 {
        let parts = self.revisions.keys().next_back().copied().unwrap_or(0);
        let refresh = self.refresh.as_ref().map_or(0, |(r, _, _)| *r);
        parts.max(refresh)
    }
}

/// The relay part cache (§7): each stream's current era, verbatim.
#[derive(Debug)]
struct PartCache<T = Tenant> {
    streams: HashMap<StreamId, CachedStream<T>>,
    bytes: usize,
    budget: usize,
    clock: u64,
    evictions: u64,
}

impl<T: CacheTenant> PartCache<T> {
    fn new(budget: usize) -> Self {
        Self {
            streams: HashMap::new(),
            bytes: 0,
            budget,
            clock: 0,
            evictions: 0,
        }
    }

    /// Keep one verified part of `stream`'s current era, held until
    /// `expiry` (its signed expiry, clamped to the receiver's maximum
    /// TTL). A part of another era than the held one replaces the stream
    /// (the caller only offers parts of the receiver's current era). A
    /// part already held is replaced by a copy whose signed expiry is
    /// later (an origin's renewal, review after v0.48). Returns whether
    /// this data part was taken (new, or renewing the held copy).
    fn insert(
        &mut self,
        stream: StreamId,
        header: &PartHeader,
        expiry: u32,
        refresh: bool,
        bytes: &[u8],
        tenant: T,
    ) -> bool {
        self.clock += 1;
        let held = self
            .streams
            .entry(stream)
            .or_insert_with(|| CachedStream::new(header.era, tenant));
        if held.era != header.era {
            self.bytes -= held.bytes;
            // A new era replaces the stream's parts, not its confinement:
            // the tenant recorded while the origin was a session peer
            // stays (review of #1615 — reset to none, the stream reached
            // every tenant once its origin had moved on).
            let confined = held.tenant;
            *held = CachedStream::new(header.era, confined);
        }
        // The tenant recorded when the origin was a session peer is kept
        // when none resolves now (fail closed, like `RelayAnnouncements`).
        if tenant.resolved() {
            held.tenant = tenant;
        }
        let cost = bytes.len() + CACHED_PART_OVERHEAD;
        let mut taken = false;
        if refresh {
            let newer = held.refresh.as_ref().is_none_or(|(revision, expiry, _)| {
                (header.revision, header.expiry) > (*revision, *expiry)
            });
            if newer {
                if let Some((_, _, old)) = held.refresh.take() {
                    held.bytes -= old.len() + CACHED_PART_OVERHEAD;
                    self.bytes -= old.len() + CACHED_PART_OVERHEAD;
                }
                held.refresh = Some((
                    header.revision,
                    header.expiry,
                    Bytes::copy_from_slice(bytes),
                ));
                held.bytes += cost;
                self.bytes += cost;
            }
        } else {
            let revision = held.revisions.entry(header.revision).or_default();
            match revision.entry(header.part_number) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert((header.expiry, Bytes::copy_from_slice(bytes)));
                    held.bytes += cost;
                    self.bytes += cost;
                    taken = true;
                }
                std::collections::btree_map::Entry::Occupied(mut slot)
                    if slot.get().0 < header.expiry =>
                {
                    let old = slot.get().1.len();
                    slot.insert((header.expiry, Bytes::copy_from_slice(bytes)));
                    held.bytes = held.bytes - old + bytes.len();
                    self.bytes = self.bytes - old + bytes.len();
                    taken = true;
                }
                std::collections::btree_map::Entry::Occupied(_) => {}
            }
        }
        held.expiry = held.expiry.max(expiry);
        held.touched = self.clock;
        self.evict_over_budget(stream);
        taken
    }

    /// Evict least recently used streams until the cache is within its
    /// budget; `keep` (the stream just written) goes last, and only if it
    /// alone is over the budget.
    fn evict_over_budget(&mut self, keep: StreamId) {
        while self.bytes > self.budget {
            let victim = self
                .streams
                .iter()
                .filter(|(stream, _)| **stream != keep)
                .min_by_key(|(_, held)| held.touched)
                .map(|(stream, _)| *stream)
                .or_else(|| self.streams.contains_key(&keep).then_some(keep));
            let Some(victim) = victim else {
                break;
            };
            if let Some(held) = self.streams.remove(&victim) {
                self.bytes -= held.bytes;
                self.evictions += 1;
            }
        }
    }

    /// The parts of `want` this cache holds unexpired at `now_secs`, in
    /// order, and the numbers of those it holds only past their signed
    /// expiry (never sent: every receiver refuses them); or what it holds
    /// instead: `Err((held_era, held_revision))`, `(0, 0)` for nothing.
    fn lookup(&mut self, want: &Want, now_secs: u64) -> Result<CacheLookup, (u64, u32)> {
        let stream = StreamId {
            origin: want.target.origin,
            scope: want.target.scope,
        };
        self.clock += 1;
        let clock = self.clock;
        let Some(held) = self.streams.get_mut(&stream) else {
            return Err((0, 0));
        };
        let held_at = (held.era, held.highest_revision());
        if held.era != want.target.era {
            return Err(held_at);
        }
        let mut found = CacheLookup::default();
        if let Some(revision) = held.revisions.get(&want.target.revision) {
            for range in &want.ranges {
                for (number, (expiry, bytes)) in revision.range(range.first..=range.last) {
                    if u64::from(*expiry) > now_secs {
                        found.fresh.push(bytes.clone());
                    } else {
                        found.expired.push(*number);
                    }
                }
            }
        }
        if found.fresh.is_empty() && found.expired.is_empty() {
            return Err(held_at);
        }
        held.touched = clock;
        Ok(found)
    }

    /// The numbers of the parts of `(stream, era, revision)` held only
    /// past their signed expiry at `now_secs`.
    fn expired_parts(&self, stream: StreamId, era: u64, revision: u32, now_secs: u64) -> Vec<u16> {
        self.streams
            .get(&stream)
            .filter(|held| held.era == era)
            .and_then(|held| held.revisions.get(&revision))
            .map(|parts| {
                parts
                    .iter()
                    .filter(|(_, (expiry, _))| u64::from(*expiry) <= now_secs)
                    .map(|(number, _)| *number)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Everything held of every stream but `exclude_origin`'s that
    /// `may_reach` allows: each revision's parts in order, then the
    /// latest refresh. With `beacons_only`, one part per stream: its
    /// latest refresh, else the first part of its highest revision.
    ///
    /// Nothing past its own signed expiry at `now_secs` goes (review
    /// after v0.48): the second value names each revision with parts
    /// held only expired (none with `beacons_only`), for the caller to
    /// fetch unexpired copies of.
    fn replay(
        &self,
        exclude_origin: u64,
        beacons_only: bool,
        carried: &dyn Fn(u64) -> bool,
        may_reach: &dyn Fn(&T) -> bool,
        now_secs: u64,
    ) -> (Vec<Bytes>, Vec<RevisionKey>) {
        let live = |expiry: u32| u64::from(expiry) > now_secs;
        let mut streams: Vec<(&StreamId, &CachedStream<T>)> = self
            .streams
            .iter()
            .filter(|(stream, held)| stream.origin != exclude_origin && may_reach(&held.tenant))
            .filter(|(stream, _)| carried(stream.origin))
            .collect();
        streams.sort_by_key(|(stream, _)| **stream);
        let mut out = Vec::new();
        let mut expired = Vec::new();
        for (stream, held) in streams {
            let refresh = held
                .refresh
                .as_ref()
                .filter(|(_, expiry, _)| live(*expiry))
                .map(|(_, _, bytes)| bytes.clone());
            if beacons_only {
                let beacon = refresh.or_else(|| {
                    held.revisions.values().next_back().and_then(|parts| {
                        parts
                            .values()
                            .find(|(expiry, _)| live(*expiry))
                            .map(|(_, bytes)| bytes.clone())
                    })
                });
                out.extend(beacon);
                continue;
            }
            for (revision, parts) in &held.revisions {
                let mut any_expired = false;
                for (expiry, bytes) in parts.values() {
                    if live(*expiry) {
                        out.push(bytes.clone());
                    } else {
                        any_expired = true;
                    }
                }
                if any_expired {
                    expired.push((*stream, held.era, *revision));
                }
            }
            out.extend(refresh);
        }
        (out, expired)
    }

    /// Drop every stream all of whose parts have expired.
    fn prune(&mut self, now_secs: u64) {
        let mut freed = 0;
        self.streams.retain(|_, held| {
            let live = u64::from(held.expiry) > now_secs;
            if !live {
                freed += held.bytes;
            }
            live
        });
        self.bytes -= freed;
    }
}

/// The repair client's state for one `(stream, era, revision)` with parts
/// missing.
#[derive(Debug, Default)]
struct RepairState {
    /// `Want` rounds sent.
    attempts: u32,
    /// Not before this monotonic millisecond.
    next_at_ms: u64,
    /// When the first round went out.
    started_ms: Option<u64>,
    /// Given up at this stream activity mark: wait for a newer one (the
    /// next part or refresh of the stream) before asking again.
    gave_up_at: Option<u64>,
    /// After giving up with no stream activity since: not before this
    /// monotonic millisecond (the slow retry).
    resume_at_ms: u64,
    /// Slow retries in a row with no stream activity between them.
    idle_cycles: u32,
    /// The stream's activity mark when the current rounds began: a part
    /// or refresh since (an answer among them) starts them afresh.
    round_activity: u64,
    /// A round split over the source's serve budget: the highest part
    /// number asked so far; the next ask continues past it, and the round
    /// ends when nothing is missing past it any more.
    asked_through: Option<u16>,
    /// The highest part number these rounds have asked for. A part past
    /// it that becomes overdue later (the tail of a revision whose flow
    /// paused, `MissingRevision::overdue`) starts the rounds afresh: it
    /// was never asked for, so the back-off of the rounds that asked for
    /// the holes does not hold it.
    reach: Option<u16>,
    /// Peers that answered `NotHeld` this round.
    excluded: Vec<u64>,
    /// How many rounds went to each source: the next round goes to the
    /// least-asked one, in source order.
    asked: HashMap<u64, u32>,
}

impl RepairState {
    /// Stop asking until the stream moves or the slow retry is due.
    fn give_up(&mut self, activity: u64, now_ms: u64) {
        self.gave_up_at = Some(activity);
        let wait = REPAIR_RETRY_MS
            .saturating_mul(1 << self.idle_cycles.min(8))
            .min(REPAIR_RETRY_MAX_MS);
        self.resume_at_ms = now_ms.saturating_add(wait);
    }

    /// The whole revision has been asked for, of `peer` last: one attempt
    /// more, and the next round after the back-off (within `window`).
    fn end_round(&mut self, peer: u64, now_ms: u64, window: u64) {
        self.asked_through = None;
        self.attempts += 1;
        *self.asked.entry(peer).or_insert(0) += 1;
        let backoff = REPAIR_QUIET_MS
            .saturating_mul(1 << self.attempts.min(4))
            .min(window);
        self.next_at_ms = now_ms.saturating_add(backoff);
    }
}

type RevisionKey = (StreamId, u64, u32);

/// Delivering peers by stream and then `(era, revision)`
/// ([`RepairClient::deliverers`]).
type Deliverers = HashMap<StreamId, BTreeMap<(u64, u32), Vec<u64>>>;

/// The peers that delivered parts of revision `key`, then those that
/// delivered parts of its era by revision (so a peer can come twice).
fn delivered_by(deliverers: &Deliverers, key: RevisionKey) -> impl Iterator<Item = u64> + '_ {
    let (stream, era, revision) = key;
    let revisions = deliverers.get(&stream);
    let own = revisions.and_then(|r| r.get(&(era, revision)));
    let of_era = revisions
        .into_iter()
        .flat_map(move |r| r.range((era, 0)..=(era, u32::MAX)))
        .map(|(_, peers)| peers);
    own.into_iter().chain(of_era).flatten().copied()
}

/// What the relay cache holds of one `Want` ([`PartCache::lookup`]).
#[derive(Debug, Default)]
struct CacheLookup {
    /// The parts held unexpired, in order.
    fresh: Vec<Bytes>,
    /// The numbers of the parts held only past their signed expiry.
    expired: Vec<u16>,
}

/// What one verified part did.
#[derive(Debug)]
pub(super) struct Ingest {
    /// The receiver's verdict.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) verdict: PartVerdict,
    /// Whether to forward it (taken in, kept or skipped locally).
    pub(super) forward: bool,
    /// Whether the store changed (a flush is due).
    pub(super) store_changed: bool,
    /// Unexpired copies for the peers waiting on them ([`PULL_WAIT_MS`]),
    /// hop count bumped.
    pub(super) pass_on: Vec<(u64, Bytes)>,
    /// The origin's stream moved to a newer era than the one held: a
    /// restarted process starts a new era, so a session this node holds
    /// with the origin may belong to the process it replaced
    /// (RECONNECTION_LATENCY_PLAN slice 2).
    pub(super) era_advanced: bool,
    /// The bytes held of what the origin says.
    pub(super) kept_bytes: usize,
}

/// What one housekeeping pass asks the glue to do.
#[derive(Debug, Default)]
pub(super) struct Housekeeping {
    /// `Want`s to send, by peer.
    pub(super) wants: Vec<(u64, Want)>,
    /// Ownership projections installed by this pass's flush, to recheck
    /// against the current revocation floors (review-9).
    pub(super) owners: Vec<(EntityId, VerifiedOwner)>,
    /// Origins whose visible entries changed.
    pub(super) changed_origins: Vec<u64>,
    /// Unions of changed origins that are direct session speakers, for
    /// the `peer_subnets` binding.
    pub(super) direct_unions: Vec<(u64, CapabilitySet)>,
    /// Whether any union was rebuilt, or renewed by a refresh.
    pub(super) rebuilt: bool,
}

/// What to answer a `Want` with.
#[derive(Debug)]
pub(super) enum Served {
    /// These parts (hop count already bumped).
    Parts(Vec<Bytes>),
    /// "I do not hold that."
    NotHeld(NotHeld),
    /// Nothing: the peer is over its serve budget.
    Nothing,
}

/// Whether a part may be verified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Admit {
    /// Verify it.
    Verify,
    /// Already verified: drop.
    Duplicate,
    /// Over its session's verification budget: drop unverified.
    OverBudget,
}

#[derive(Debug)]
struct Inner {
    receiver: CapPartReceiver,
    store: EntryStore,
    dedup: Dedup,
    verify_buckets: HashMap<u64, TokenBucket>,
    serve_buckets: HashMap<u64, TokenBucket>,
    cache: PartCache,
    /// The repair client's state (§7).
    repair: RepairClient,
    /// When this node last asked for unexpired copies of a revision's
    /// expired cached parts ([`PULL_INTERVAL_MS`]).
    pulls: HashMap<RevisionKey, u64>,
    /// The peers to pass a revision's unexpired copies on to, each until
    /// a monotonic millisecond ([`PULL_WAIT_MS`]).
    waiters: HashMap<RevisionKey, Vec<(u64, u64)>>,
    /// Origins whose parts verified, until the latest expiry they carried
    /// (unix seconds): their `0x0C00` is not applied meanwhile.
    parts_origins: HashMap<u64, u32>,
    /// Origins that delivered a verified part directly (`hop_count == 0`
    /// on the origin's own session).
    direct_origins: HashSet<u64>,
    /// The verified owner of each origin's `node` entry, for the
    /// post-flush floor recheck.
    owners: HashMap<u64, (EntityId, VerifiedOwner)>,
    /// Origins whose union the failure detector evicted while its entries
    /// are still held, waiting for the origin to prove itself alive: its
    /// session recovering, or a verified direct part from it. Either one
    /// reinstalls the held union (RECONNECTION_LATENCY_PLAN slice 1).
    awaiting_revival: HashSet<u64>,
    /// The unix second the whole-second expiries were last swept for.
    swept_secs: Option<u64>,
    stats: CapabilityPartStats,
}

/// The repair client's state (§7): who delivered what, each missing
/// revision's rounds, and each source's serve budget as this node mirrors
/// it. One per receiver — the public plane's, and slice 11's org plane's
/// ([`org`]), which asks with sealed `Want`s instead of cleartext ones.
#[derive(Debug, Default)]
pub(super) struct RepairClient {
    /// Delivering peers, first delivery first, by stream and then by
    /// `(era, revision)`: a lookup reads one stream's revisions, not every
    /// origin's.
    deliverers: Deliverers,
    repairs: HashMap<RevisionKey, RepairState>,
    /// Per repair source, a mirror of the serve budget it answers this
    /// node under ([`REPAIR_SERVE_BUDGET_PER_SEC`]): the repair client
    /// asks a source for no more parts than it will answer (slice 8).
    ask_buckets: HashMap<u64, TokenBucket>,
    /// The last monotonic millisecond any part or refresh of the stream
    /// was taken in.
    activity: HashMap<StreamId, u64>,
    /// Test witness: missing revisions the repair client built `Want`s
    /// for (it builds them only for revisions that are due).
    #[cfg(test)]
    revisions_wanted: u64,
    /// Test witness: streams the repair client looked at.
    #[cfg(test)]
    streams_planned: u64,
}

/// The capability-part plane of one node. See the module docs.
pub(crate) struct CapabilityParts {
    /// What it takes from one publisher.
    profile: ReceiverProfile,
    epoch: Instant,
    verify_budget: u32,
    serve_budget: u32,
    inner: parking_lot::Mutex<Inner>,
    /// Wakes the housekeeping loop when the store has work.
    wake: tokio::sync::Notify,
    /// This node's own emitter (slice 5). Locked on its own, never while
    /// `inner` is held.
    own: parking_lot::Mutex<emit::PartEmitter>,
    /// The org plane (slice 11): its own receiver, cache, repair client and
    /// emitter, never sharing the public ones.
    org: org::OrgParts,
    /// What each session peer was last given of the own era, keyed by
    /// peer node id with the session it was given on
    /// ([`Self::own_parts_for`]). Locked only after `own`.
    own_marks: parking_lot::Mutex<HashMap<u64, (u64, net_wire::cap_part::SentMark)>>,
    /// Who gets a beacon of the own era soon.
    beacons: OwedBeacons,
    first_parts: FirstParts,
    /// Test seam: parts `(origin, revision, part_number)` not forwarded
    /// once each, to lose one on a link deterministically.
    #[cfg(any(test, feature = "fixtures"))]
    forward_drops: parking_lot::Mutex<Vec<(u64, u32, u16)>>,
    /// Test seam: drop every inbound part and repair message, as a node
    /// that predates parts would (it reads `0x0C00` only).
    #[cfg(any(test, feature = "fixtures"))]
    ignore_inbound: std::sync::atomic::AtomicBool,
    /// Test seam: send no `Want` for parts this node lacks.
    #[cfg(any(test, feature = "fixtures"))]
    withhold_wants: std::sync::atomic::AtomicBool,
    /// Test seam: the probability, in parts per million, that an inbound
    /// part or repair message is lost before this node sees it (link loss
    /// on every link into the node, for the soak).
    #[cfg(any(test, feature = "fixtures"))]
    loss_per_million: std::sync::atomic::AtomicU32,
    /// The seam's random state (splitmix64) and what it dropped.
    #[cfg(any(test, feature = "fixtures"))]
    loss_state: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "fixtures"))]
    loss_dropped: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for CapabilityParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapabilityParts")
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// `wants` without the part numbers at or below `after`.
fn wants_after(wants: Vec<Want>, after: Option<u16>) -> Vec<Want> {
    let Some(after) = after else {
        return wants;
    };
    wants
        .into_iter()
        .filter_map(|want| {
            let ranges: Vec<net_wire::cap_part::PartRange> = want
                .ranges
                .iter()
                .filter(|r| r.last > after)
                .map(|r| net_wire::cap_part::PartRange::new(r.first.max(after + 1), r.last))
                .collect();
            Want::new(want.target, ranges).ok()
        })
        .collect()
}

/// `wants`, naming at most `max_parts` parts in all (the last range cut
/// short).
fn trim_wants(wants: Vec<Want>, max_parts: usize) -> Vec<Want> {
    let mut left = max_parts;
    let mut out = Vec::new();
    for want in wants {
        if left == 0 {
            break;
        }
        let mut ranges = Vec::new();
        for range in &want.ranges {
            if left == 0 {
                break;
            }
            let take = range.len().min(left);
            left -= take;
            ranges.push(net_wire::cap_part::PartRange::new(
                range.first,
                range.first.saturating_add((take - 1) as u16),
            ));
        }
        if let Ok(want) = Want::new(want.target, ranges) {
            out.push(want);
        }
    }
    out
}

/// `Want`s naming exactly `parts` (ascending part numbers) of `target`,
/// each within the `Want` bounds (at most [`MAX_WANT_RANGES`] ranges and
/// [`MAX_WANT_PARTS`] parts).
///
/// [`MAX_WANT_RANGES`]: net_wire::cap_part::MAX_WANT_RANGES
/// [`MAX_WANT_PARTS`]: net_wire::cap_part::MAX_WANT_PARTS
fn wants_for_parts(target: RevisionId, parts: &[u16]) -> Vec<Want> {
    use net_wire::cap_part::{PartRange, MAX_WANT_PARTS, MAX_WANT_RANGES};
    let mut out = Vec::new();
    let mut ranges: Vec<PartRange> = Vec::new();
    let mut total = 0usize;
    for &part in parts {
        let extends = ranges
            .last()
            .is_some_and(|r| r.last.checked_add(1) == Some(part));
        if total == MAX_WANT_PARTS || (!extends && ranges.len() == MAX_WANT_RANGES) {
            if let Ok(want) = Want::new(target, std::mem::take(&mut ranges)) {
                out.push(want);
            }
            total = 0;
        }
        match ranges.last_mut() {
            Some(range) if range.last.checked_add(1) == Some(part) => range.last = part,
            _ => ranges.push(PartRange::single(part)),
        }
        total += 1;
    }
    if let Ok(want) = Want::new(target, ranges) {
        out.push(want);
    }
    out
}

/// A copy of a cached part as this node sends it on: `hop_count` one
/// higher, held below the forwarding limit.
fn relayed_copy(bytes: &Bytes) -> Bytes {
    let mut out = bytes.to_vec();
    let hop = out.first().copied().unwrap_or(0);
    set_part_hop_count(&mut out, hop.saturating_add(1).min(MAX_CAPABILITY_HOPS - 1));
    Bytes::from(out)
}

/// Renew `own`'s held parts. A failure (never, for parts it signed) leaves
/// them as first signed: receivers may refuse them as expired.
fn renew_held(own: &mut emit::PartEmitter, sign: emit::Signer<'_>) {
    if let Err(e) = own.renew_held(sign) {
        tracing::warn!(error = %e, "capability parts: renewing the own era failed");
    }
}

impl CapabilityParts {
    /// The plane with the decided budgets.
    pub(crate) fn new() -> Self {
        Self::with_budgets(
            PART_VERIFY_BUDGET_PER_SEC,
            REPAIR_SERVE_BUDGET_PER_SEC,
            RELAY_PART_CACHE_BYTES,
        )
    }

    /// The plane of a node on an open mesh, where anybody may announce: what
    /// one publisher can make this node hold is small, and so is the sum.
    pub(crate) fn for_strangers() -> Self {
        let mut plane = Self::new();
        plane.profile = STRANGERS;
        let inner = plane.inner.get_mut();
        inner.receiver = CapPartReceiver::new(STRANGERS);
        inner.store = EntryStore::with_limits(EntryStoreLimits {
            max_tags_per_origin: STRANGERS.max_entries_per_stream,
            max_bytes_per_origin: STRANGERS.max_stream_bytes,
            max_bytes: STRANGERS_BYTES,
            ..EntryStoreLimits::DEFAULT
        });
        plane
    }

    /// What this node keeps of one publisher, and others on its mesh do too.
    pub(super) fn profile(&self) -> ReceiverProfile {
        self.profile
    }

    /// The plane with explicit budgets.
    pub(crate) fn with_budgets(verify_budget: u32, serve_budget: u32, cache_bytes: usize) -> Self {
        Self {
            profile: ReceiverProfile::NATIVE,
            epoch: Instant::now(),
            verify_budget,
            serve_budget,
            inner: parking_lot::Mutex::new(Inner {
                receiver: CapPartReceiver::new(ReceiverProfile::NATIVE),
                store: EntryStore::new(),
                dedup: Dedup::default(),
                verify_buckets: HashMap::new(),
                serve_buckets: HashMap::new(),
                cache: PartCache::new(cache_bytes),
                repair: RepairClient::default(),
                pulls: HashMap::new(),
                waiters: HashMap::new(),
                parts_origins: HashMap::new(),
                direct_origins: HashSet::new(),
                owners: HashMap::new(),
                awaiting_revival: HashSet::new(),
                swept_secs: None,
                stats: CapabilityPartStats::default(),
            }),
            wake: tokio::sync::Notify::new(),
            own: parking_lot::Mutex::new(emit::PartEmitter::new()),
            org: org::OrgParts::new(),
            own_marks: parking_lot::Mutex::new(HashMap::new()),
            beacons: OwedBeacons::default(),
            first_parts: FirstParts::default(),
            #[cfg(any(test, feature = "fixtures"))]
            forward_drops: parking_lot::Mutex::new(Vec::new()),
            #[cfg(any(test, feature = "fixtures"))]
            ignore_inbound: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "fixtures"))]
            withhold_wants: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "fixtures"))]
            loss_per_million: std::sync::atomic::AtomicU32::new(0),
            #[cfg(any(test, feature = "fixtures"))]
            loss_state: std::sync::atomic::AtomicU64::new(unix_ms()),
            #[cfg(any(test, feature = "fixtures"))]
            loss_dropped: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// The clock the plane runs on.
    pub(super) fn now(&self) -> Now {
        Now {
            mono_ms: self.epoch.elapsed().as_millis() as u64,
            unix_ms: unix_ms(),
        }
    }

    /// The counters, with the cache gauges as of now.
    pub(crate) fn stats(&self) -> CapabilityPartStats {
        let emitted = self.own.lock().counters();
        let inner = self.inner.lock();
        let mut stats = inner.stats;
        stats.cache_evictions = inner.cache.evictions;
        stats.cache_bytes = inner.cache.bytes as u64;
        stats.cache_streams = inner.cache.streams.len() as u64;
        stats.store_bytes = inner.store.total_bytes() as u64;
        stats.union_rebuilds = inner.store.counters().rebuilds;
        stats.parts_signed = emitted.parts_signed;
        stats.eras_started = emitted.eras_started;
        stats.revisions_emitted = emitted.revisions_emitted;
        stats.refreshes_emitted = emitted.refreshes_emitted;
        stats.parts_renewed = emitted.parts_renewed;
        drop(inner);
        self.org.merge_stats(&mut stats);
        stats
    }

    /// The org plane (slice 11).
    pub(super) fn org(&self) -> &org::OrgParts {
        &self.org
    }

    /// This node's own emitter (slice 5).
    pub(super) fn own(&self) -> parking_lot::MutexGuard<'_, emit::PartEmitter> {
        self.own.lock()
    }

    /// This node's own parts that session peer `peer` lacks on session
    /// `session`, recorded as given: the whole current era (and its
    /// refresh) to a peer that has had none of it on this session, else
    /// only the revisions and refresh since what it was last given.
    ///
    /// Per peer, not the emitter's one broadcast cursor: a peer that
    /// attached after the era was broadcast — a session another node
    /// opened to this one gets no session push, only the replay beacon —
    /// was otherwise handed just the next diff. It could not complete the
    /// era from that, ignored this node's whole-set copies the moment it
    /// verified one part (decision 11), and saw an incomplete set until a
    /// `Want` round repaired it (the leaf's twin of this fix landed in
    /// #1615's review).
    ///
    /// `sign` renews the era's parts first if a peer that lacks some is
    /// given them ([`emit::PartEmitter::renew_held`]).
    pub(super) fn own_parts_for(
        &self,
        peer: u64,
        session: u64,
        sign: emit::Signer<'_>,
    ) -> Vec<Bytes> {
        let mut own = self.own.lock();
        let mut marks = self.own_marks.lock();
        let given = marks
            .get(&peer)
            .filter(|(given_on, _)| *given_on == session)
            .map(|(_, mark)| *mark);
        if given.map(|mark| (mark.era, mark.revision)) != own.current() {
            renew_held(&mut own, sign);
        }
        let (parts, mark) = own.catch_up(given);
        match mark {
            Some(mark) => {
                if given.map(|given| (given.era, given.revision)) != Some((mark.era, mark.revision))
                {
                    self.beacons.owe(peer);
                }
                marks.insert(peer, (session, mark));
            }
            None => {
                marks.remove(&peer);
            }
        }
        parts
    }

    /// Before [`Self::serve`]: if `want` names this node's own current era,
    /// renew its parts, so the answer holds none past its expiry.
    pub(super) fn renew_own_for(&self, want: &Want, sign: emit::Signer<'_>) {
        let mut own = self.own.lock();
        if own.origin() == Some(want.target.origin)
            && own.scope() == want.target.scope
            && own.current().is_some_and(|(era, _)| era == want.target.era)
        {
            renew_held(&mut own, sign);
        }
    }

    /// Beacons of this node's own eras for `peer`, which attached: it may have
    /// been given them before it could take them.
    pub(super) fn owe_beacons(&self, peer: u64) {
        self.beacons.owe(peer);
        self.org.beacons.owe(peer);
    }

    /// `peer` lost track of what this node has, and asks for beacons of it.
    fn beacons_wanted(&self, peer: u64) {
        self.beacons.owe_if_none(peer);
        self.org.beacons.owe_if_none(peer);
        self.wake();
    }

    /// Forget the own-era marks of every peer `is_peer` no longer names.
    pub(super) fn retain_own_marks(&self, is_peer: impl Fn(u64) -> bool) {
        self.own_marks.lock().retain(|peer, _| is_peer(*peer));
    }

    /// Forget what `peer` was last given of this node's own era, so the
    /// next [`Self::own_parts_for`] hands it the whole era again. Used
    /// when the peer's failure verdict may have discarded what it held.
    pub(super) fn forget_own_marks(&self, peer: u64) {
        self.own_marks.lock().remove(&peer);
    }

    /// The failure detector evicted `origin`'s union from the fold (its
    /// session went silent past the verdict). Keep the origin's held
    /// entries, but forget its parts as seen, so its next copies verify
    /// again and a direct one re-pins it, and wait for it to prove itself
    /// alive: [`Self::revive_origin`] or a verified direct part reinstalls
    /// the held union. Without this nothing reinstalls it — an unchanged
    /// origin sends no part until its entries near expiry, so a recovered
    /// peer stayed invisible (RECONNECTION_LATENCY_PLAN slice 0, `long_drop`).
    pub(super) fn on_origin_failed(&self, origin: u64) {
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        inner.dedup.forget_origin(origin);
        if inner.store.note_union_evicted(origin) {
            inner.awaiting_revival.insert(origin);
        }
    }

    /// `origin`'s session recovered: reinstall the union its failure
    /// evicted, from the entries still held. Returns whether a union was
    /// waiting.
    pub(super) fn revive_origin(&self, origin: u64) -> bool {
        let revived = {
            let mut guard = self.inner.lock();
            let inner = &mut *guard;
            inner.awaiting_revival.remove(&origin) && inner.store.revive(origin)
        };
        if revived {
            self.wake();
        }
        revived
    }

    /// Count own parts sent on a link.
    pub(super) fn note_parts_sent(&self, parts: u64, bytes: u64) {
        self.count(|s| {
            s.parts_sent += parts;
            s.part_bytes_sent += bytes;
        });
    }

    fn count(&self, bump: impl FnOnce(&mut CapabilityPartStats)) {
        bump(&mut self.inner.lock().stats);
    }

    /// How many entries the store holds for `origin`.
    pub(crate) fn entry_count(&self, origin: u64) -> usize {
        self.inner.lock().store.entry_count(origin)
    }

    /// Take `origin` for a parts speaker, as a verified part does.
    #[cfg(all(test, feature = "webrtc"))]
    pub(crate) fn mark_speaks_parts(&self, origin: u64) {
        self.inner.lock().parts_origins.insert(origin, u32::MAX);
    }

    /// Whether a part of `origin` has verified and has not yet expired:
    /// its whole-set announcements are then not applied (decision 11).
    pub(crate) fn speaks_parts(&self, origin: u64) -> bool {
        let now_secs = unix_ms() / 1_000;
        self.inner
            .lock()
            .parts_origins
            .get(&origin)
            .is_some_and(|expiry| u64::from(*expiry) > now_secs)
    }

    /// Count a whole-set announcement not applied.
    pub(crate) fn note_legacy_ignored(&self) {
        self.count(|s| s.legacy_ignored += 1);
    }

    /// The store's half of a revocation floor raise (slice 3's trap: the
    /// fold's half alone is reinstalled by the next rebuild).
    pub(crate) fn retract_floored_ownership(
        &self,
        org: crate::adapter::net::behavior::org::OrgId,
        member: &EntityId,
        floor: u32,
    ) -> usize {
        let mut inner = self.inner.lock();
        let retracted = inner.store.retract_floored_ownership(org, member, floor);
        if retracted > 0 {
            inner.owners.remove(&member.node_id());
            drop(inner);
            self.wake.notify_one();
        }
        retracted
    }

    /// Ask the housekeeping loop to run now.
    pub(super) fn wake(&self) {
        self.wake.notify_one();
    }

    /// Whether a part is one a native receiver could track at all: the
    /// public scope (org-scoped entries are slice 11's, and ride inside
    /// `0x0C04` envelopes, never bare), and a revision and part count
    /// within [`ReceiverProfile::NATIVE`]. A part out of those bounds is
    /// refused BEFORE its signature is checked, and not forwarded: every
    /// native hop would refuse it the same way, and flooding it would
    /// only spend the next hops' verification budgets.
    pub(super) fn in_bounds(&self, header: &PartHeader) -> bool {
        let profile = &self.profile;
        let bounded = header.scope == 0
            && header.revision < profile.max_revisions
            && usize::from(header.part_count) <= profile.max_parts_per_stream;
        if !bounded {
            self.count(|s| s.parts_out_of_bounds += 1);
        }
        bounded
    }

    /// The dedup check and the verification budget, both BEFORE the
    /// signature is checked (§3, decision 12).
    #[cfg(test)]
    pub(super) fn admit(&self, from: u64, key: &PartKey, now: Now) -> Admit {
        self.admit_at(self.verify_budget, from, key, false, now)
    }

    /// The same with the verification budget of `from`. It is verified `again`
    /// even if a copy was, for what only this one can tell.
    pub(super) fn admit_at(
        &self,
        rate: u32,
        from: u64,
        key: &PartKey,
        again: bool,
        now: Now,
    ) -> Admit {
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        if !again && inner.dedup.contains(key) {
            inner.stats.parts_duplicate += 1;
            return Admit::Duplicate;
        }
        let bucket = inner
            .verify_buckets
            .entry(from)
            .or_insert_with(|| TokenBucket::full(rate, now.mono_ms));
        if !bucket.take(rate, now.mono_ms) {
            inner.stats.parts_over_verify_budget += 1;
            return Admit::OverBudget;
        }
        inner.stats.verifications += 1;
        Admit::Verify
    }

    /// [`Self::ingest_within`] without a limit of its own for `origin`.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn ingest(
        &self,
        from: u64,
        origin: u64,
        entity: &EntityId,
        part: &Part<'_>,
        now: Now,
        floors: Option<&OrgRevocationState>,
        tenant: Tenant,
    ) -> Ingest {
        self.ingest_within(from, origin, entity, part, now, floors, tenant, usize::MAX)
    }

    /// Take in one VERIFIED part of `origin` (whose key is `entity`),
    /// delivered by session peer `from`, and keep at most `most` bytes of what
    /// `origin` says.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn ingest_within(
        &self,
        from: u64,
        origin: u64,
        entity: &EntityId,
        part: &Part<'_>,
        now: Now,
        floors: Option<&OrgRevocationState>,
        tenant: Tenant,
        most: usize,
    ) -> Ingest {
        let header = part.header;
        let refresh = part.is_refresh();
        let stream = StreamId {
            origin,
            scope: header.scope,
        };
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        inner.dedup.insert(PartKey::of(origin, &header, refresh));
        let era_before = inner.receiver.era(stream).map(|(era, _)| era);
        // As the receiver does: a second swept before the clock stepped back
        // is swept again.
        inner
            .swept_secs
            .take_if(|swept| *swept > now.unix_ms / 1_000);
        let verdict = inner.receiver.receive(from, origin, part, now);
        let era_after = inner.receiver.era(stream).map(|(era, _)| era);
        let era_advanced =
            matches!((era_before, era_after), (Some(before), Some(after)) if after > before);
        let mut pass_on = Vec::new();
        // What the part may claim to live, held to the receiver's maximum
        // TTL, as the receiver holds it.
        let expiry = inner.receiver.profile().clamp_expiry(header.expiry, now);
        // Forward even if not kept (§8): a part skipped by a local budget
        // is the receiver's choice; the next hop decides for itself.
        let taken = matches!(verdict, PartVerdict::Accepted | PartVerdict::OverBudget);
        if verdict == PartVerdict::Accepted {
            inner.stats.parts_accepted += 1;
        } else {
            inner.stats.parts_refused += 1;
        }
        let mut store_changed = false;
        // A verified part straight from an origin whose union a failure
        // verdict evicted proves the origin alive on its own session:
        // reinstall what is held, whether or not this copy adds anything.
        if header.hop_count == 0
            && from == origin
            && inner.awaiting_revival.remove(&origin)
            && inner.store.revive(origin)
        {
            store_changed = true;
        }
        if taken {
            inner.repair.note_taken(stream, &header, from, now.mono_ms);
            if header.hop_count == 0 && from == origin {
                inner.direct_origins.insert(origin);
            }
            if header.scope == 0 {
                let held = inner.parts_origins.entry(origin).or_insert(0);
                *held = (*held).max(expiry);
            }
            if inner.receiver.era(stream).map(|(era, _)| era) == Some(header.era)
                && inner
                    .cache
                    .insert(stream, &header, expiry, refresh, part.bytes(), tenant)
            {
                pass_on = inner.pass_on(stream, &header, part.bytes(), from, now);
            }
            // The receiver emits no event for a refresh: the store's
            // entries are extended here, or the union would expire at its
            // old TTL (slice 3's trap).
            if refresh
                && header.scope == 0
                && inner
                    .store
                    .refresh(origin, header.era, header.revision, u64::from(expiry))
                    > 0
            {
                store_changed = true;
            }
        }
        // A copy of a part this node holds, expiring later than the one
        // cached (an origin's renewal, fetched for a peer that wanted it):
        // the receiver has nothing to learn from it, but the cache keeps
        // it and passes it on. It is not forwarded.
        if verdict == PartVerdict::Duplicate
            && !refresh
            && inner.receiver.era(stream).map(|(era, _)| era) == Some(header.era)
            && inner
                .cache
                .insert(stream, &header, expiry, false, part.bytes(), tenant)
        {
            inner.stats.cache_parts_renewed += 1;
            pass_on = inner.pass_on(stream, &header, part.bytes(), from, now);
        }
        let events = inner.receiver.take_events();
        store_changed |= inner.apply_events(events, Some(entity), floors, most);
        Ingest {
            kept_bytes: inner.store.bytes_of(origin),
            verdict,
            forward: taken,
            store_changed,
            pass_on,
            era_advanced,
        }
    }

    /// Answer `want` from peer `from` out of the relay part cache, under
    /// the peer's serve budget (§7). Cached parts past their signed
    /// expiry are not sent (review after v0.48): with none unexpired the
    /// answer is `NotHeld`, so the asker moves to its next source, and
    /// the second value asks this node's own source for unexpired copies
    /// (`has_session` says who can be asked), which are passed on to
    /// `from` as they arrive ([`PULL_WAIT_MS`]).
    pub(super) fn serve(
        &self,
        from: u64,
        want: &Want,
        now: Now,
        may_reach: &dyn Fn(&Tenant) -> bool,
        has_session: &dyn Fn(u64) -> bool,
    ) -> (Served, Vec<(u64, Want)>) {
        // Slice 11: cleartext repair never touches another scope. An org
        // stream is never held here (the org plane has its own receiver and
        // cache), and the answer is nothing at all — not even `NotHeld`,
        // nor a fetch from a source — so it is the same whether or not such
        // a stream exists.
        if want.target.scope != net_wire::cap_part::SCOPE_PUBLIC {
            self.count(|s| s.wants_received += 1);
            return (Served::Nothing, Vec::new());
        }
        // This node's own parts come from its emitter, verbatim (hop 0:
        // the asker is a session peer of the origin); the relay cache
        // never holds them.
        let own = {
            let own = self.own.lock();
            (own.origin() == Some(want.target.origin)).then(|| own.lookup(want))
        };
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        inner.stats.wants_received += 1;
        let rate = self.serve_budget;
        let stream = StreamId {
            origin: want.target.origin,
            scope: want.target.scope,
        };
        let is_own = own.is_some();
        let mut pulls = Vec::new();
        let found = match own {
            Some(found) => found,
            None => {
                let reachable = inner
                    .cache
                    .streams
                    .get(&stream)
                    .is_none_or(|held| may_reach(&held.tenant));
                let looked = if reachable {
                    inner.cache.lookup(want, now.unix_ms / 1_000)
                } else {
                    Err((0, 0))
                };
                match looked {
                    Ok(found) => {
                        if !found.expired.is_empty() {
                            inner.stats.cache_parts_expired += found.expired.len() as u64;
                            let key = (stream, want.target.era, want.target.revision);
                            pulls = inner.pull(key, from, now, has_session);
                        }
                        if found.fresh.is_empty() {
                            let held = inner
                                .cache
                                .streams
                                .get(&stream)
                                .map_or((0, 0), |held| (held.era, held.highest_revision()));
                            Err(held)
                        } else {
                            Ok(found.fresh)
                        }
                    }
                    Err(held) => Err(held),
                }
            }
        };
        let bucket = inner
            .serve_buckets
            .entry(from)
            .or_insert_with(|| TokenBucket::full(rate, now.mono_ms));
        match found {
            Ok(parts) => {
                let mut out = Vec::with_capacity(parts.len());
                for part in &parts {
                    if bucket.take(rate, now.mono_ms) {
                        out.push(if is_own {
                            part.clone()
                        } else {
                            relayed_copy(part)
                        });
                    } else {
                        inner.stats.serve_over_budget += 1;
                    }
                }
                inner.stats.parts_served += out.len() as u64;
                if is_own {
                    inner.stats.own_parts_served += out.len() as u64;
                }
                let served = if out.is_empty() {
                    Served::Nothing
                } else {
                    Served::Parts(out)
                };
                (served, pulls)
            }
            Err((held_era, held_revision)) => {
                if !bucket.take(rate, now.mono_ms) {
                    inner.stats.serve_over_budget += 1;
                    return (Served::Nothing, pulls);
                }
                inner.stats.not_held_sent += 1;
                let not_held = Served::NotHeld(NotHeld {
                    target: want.target,
                    held_era,
                    held_revision,
                });
                (not_held, pulls)
            }
        }
    }

    /// Peer `from` does not hold what this node asked it for: ask the
    /// next source at once.
    pub(super) fn note_not_held(&self, from: u64, not_held: &NotHeld, now: Now) {
        let mut inner = self.inner.lock();
        inner.stats.not_held_received += 1;
        let key = (
            StreamId {
                origin: not_held.target.origin,
                scope: not_held.target.scope,
            },
            not_held.target.era,
            not_held.target.revision,
        );
        inner.repair.note_not_held(key, from, now.mono_ms);
    }

    /// Count an undecodable repair message.
    pub(super) fn note_repair_undecodable(&self) {
        self.count(|s| s.repair_undecodable += 1);
    }

    /// The cached parts to replay to newly attached `peer` (see
    /// [`PartCache::replay`]), hop count bumped, and the `Want`s that
    /// fetch unexpired copies of the cached parts that have expired
    /// (review after v0.48), passed on to `peer` as they arrive
    /// ([`PULL_WAIT_MS`]). A peer that predates this fix never asks a
    /// peer that delivered it only a refresh, so a late attacher is sent
    /// the copies, not left to ask for them.
    pub(super) fn replay_for(
        &self,
        peer: u64,
        beacons_only: bool,
        carried: &dyn Fn(u64) -> bool,
        may_reach: &dyn Fn(&Tenant) -> bool,
        has_session: &dyn Fn(u64) -> bool,
    ) -> (Vec<Bytes>, Vec<(u64, Want)>) {
        let now = self.now();
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        let (parts, expired) =
            inner
                .cache
                .replay(peer, beacons_only, carried, may_reach, now.unix_ms / 1_000);
        let parts: Vec<Bytes> = parts.iter().map(relayed_copy).collect();
        inner.stats.parts_replayed += parts.len() as u64;
        let mut pulls = Vec::new();
        for key in expired {
            pulls.extend(inner.pull(key, peer, now, has_session));
        }
        (parts, pulls)
    }

    /// One housekeeping pass at `now`: the receiver's windows and
    /// expiries, the store's expiry and its due union rebuilds into
    /// `fold`, the repair client, and the bounded state's pruning.
    /// `has_session` says whether a node is a session peer (the origin is
    /// the last repair source); `want_unions` asks for the unions of
    /// changed direct speakers (the `peer_subnets` binding).
    pub(super) fn housekeeping(
        &self,
        now: Now,
        fold: &Fold<CapabilityFold>,
        has_session: &dyn Fn(u64) -> bool,
        want_unions: bool,
    ) -> Housekeeping {
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        let now_secs = now.unix_ms / 1_000;
        inner.receiver.tick(now);
        let events = inner.receiver.take_events();
        inner.apply_events(events, None, None, 0);
        // Everything below that expires does so on a whole unix second, so
        // it is swept once per second, not on every [`PARTS_TICK`].
        let new_second = inner.swept_secs != Some(now_secs);
        inner.swept_secs = Some(now_secs);
        if new_second {
            inner.store.expire(now_secs);
        }

        let mut out = Housekeeping::default();
        if inner
            .store
            .next_flush_at()
            .is_some_and(|at| at <= now.mono_ms)
        {
            let (report, rebuilt) = inner.store.flush_due(fold, now);
            out.rebuilt = report.rebuilt + report.renewed > 0;
            let owners = rebuilt.iter().filter_map(|o| inner.owners.get(o));
            out.owners = owners.cloned().collect();
        }
        let changes = inner.store.take_changes();
        inner.stats.entry_changes += changes.len() as u64;
        let mut changed: Vec<u64> = changes.iter().map(|c| c.origin).collect();
        changed.sort_unstable();
        changed.dedup();
        if want_unions {
            for origin in &changed {
                if inner.direct_origins.contains(origin) {
                    if let Some(union) = inner.store.union(*origin) {
                        out.direct_unions.push((*origin, union.caps));
                    }
                }
            }
        }
        out.changed_origins = changed;
        out.wants = {
            let Inner {
                receiver,
                repair,
                dedup,
                ..
            } = inner;
            repair.plan(receiver, now, has_session, &[], &mut |key| {
                dedup.forget(&key)
            })
        };
        inner.stats.wants_sent += out.wants.len() as u64;
        inner.stats.want_parts_requested += out
            .wants
            .iter()
            .map(|(_, want)| want.part_total() as u64)
            .sum::<u64>();

        // Bounded state.
        if new_second {
            inner.cache.prune(now_secs);
            inner
                .parts_origins
                .retain(|_, expiry| u64::from(*expiry) > now_secs);
            // An origin that departed leaves these two as well: it is bound
            // again by its next direct part, and has nothing to revive.
            let (held, store) = (&inner.parts_origins, &inner.store);
            inner
                .direct_origins
                .retain(|origin| held.contains_key(origin) || store.is_complete(*origin).is_some());
            inner
                .awaiting_revival
                .retain(|origin| store.entry_count(*origin) > 0);
        }
        let mono = now.mono_ms;
        inner
            .verify_buckets
            .retain(|_, bucket| mono.saturating_sub(bucket.last_ms) < BUCKET_IDLE_MS);
        inner
            .serve_buckets
            .retain(|_, bucket| mono.saturating_sub(bucket.last_ms) < BUCKET_IDLE_MS);
        if new_second {
            inner.repair.prune(&inner.receiver, mono);
        }
        // The relay cache's fetches (review after v0.48): only for the
        // era the receiver holds, and only while a waiter may still be
        // passed the copies.
        let receiver = &inner.receiver;
        let current = |key: &RevisionKey| receiver.era(key.0).map(|(era, _)| era) == Some(key.1);
        inner
            .pulls
            .retain(|key, at| current(key) && mono.saturating_sub(*at) < PULL_WAIT_MS);
        inner.waiters.retain(|key, peers| {
            peers.retain(|(_, until)| *until > mono);
            current(key) && !peers.is_empty()
        });
        out
    }
}

impl Inner {
    /// Feed the receiver's events to the store (public stream only;
    /// org-scoped streams are slice 11's). `entity` is the key of the
    /// part that produced them — only a received part produces upserts.
    /// `most` is what its origin may have in the store. Returns whether the
    /// store changed.
    fn apply_events(
        &mut self,
        events: Vec<ReceiverEvent>,
        entity: Option<&EntityId>,
        floors: Option<&OrgRevocationState>,
        most: usize,
    ) -> bool {
        let mut changed = false;
        for event in events {
            match event {
                ReceiverEvent::EntryUpserted { stream, entry, .. } if stream.scope == 0 => {
                    let Some(entity) = entity else {
                        continue;
                    };
                    let origin = stream.origin;
                    let decoded = match CapabilityEntry::decode(entry.kind, &entry.id, &entry.body)
                    {
                        Ok(decoded) => decoded,
                        // A kind this node does not know: skipping it is
                        // legal (rule 7).
                        Err(EntryError::UnknownKind(_)) => continue,
                        // A body this node cannot read as its kind (a
                        // version skew): the version it supersedes is
                        // not served on, and the origin reads incomplete
                        // while it stands (review of #1615).
                        Err(_) => {
                            self.stats.entries_undecodable += 1;
                            changed |= self.store.refuse(
                                origin,
                                entry.kind,
                                &entry.id,
                                (entry.era, entry.revision),
                            );
                            if entry.kind == EntryKind::NODE {
                                self.owners.remove(&origin);
                            }
                            continue;
                        }
                    };
                    // The blob-heat cap, per `tags`/`heat` entry: over it
                    // the entry is refused whole, never thinned (the
                    // whole-set path refuses the announcement), the
                    // version it supersedes goes too, and the origin
                    // reads incomplete while it stands.
                    if let EntryBody::Tags(body) = &decoded.body {
                        if blob_heat_tag_count(body.tags.iter().map(String::as_str))
                            > MAX_BLOB_HEAT_TAGS_PER_ANNOUNCE
                        {
                            self.stats.entries_refused += 1;
                            changed |= self.store.refuse(
                                origin,
                                decoded.kind,
                                &decoded.id,
                                (entry.era, entry.revision),
                            );
                            continue;
                        }
                    }
                    let is_node = decoded.kind == EntryKind::NODE;
                    let owner = match &decoded.body {
                        EntryBody::Node(body) => {
                            verify_node_entry_owner(origin, entity, body, true, floors, 0)
                        }
                        _ => None,
                    };
                    let assertion = Assertion {
                        era: entry.era,
                        revision: entry.revision,
                        expiry: u64::from(entry.expiry),
                    };
                    let store = &mut self.store;
                    match store.upsert_within(origin, decoded, assertion, owner, most) {
                        Ok(_) => {
                            self.stats.entries_upserted += 1;
                            if is_node {
                                match owner {
                                    Some(owner) => {
                                        self.owners.insert(origin, (entity.clone(), owner));
                                    }
                                    None => {
                                        self.owners.remove(&origin);
                                    }
                                }
                            }
                        }
                        // The store refused it (`EntryStore::refuse`): the
                        // superseded version is gone and the origin reads
                        // incomplete — or it was stale, changing nothing.
                        Err(refusal) => {
                            self.stats.entries_refused += 1;
                            if is_node && refusal != EntryRefusal::Stale {
                                self.owners.remove(&origin);
                            }
                        }
                    }
                    changed = true;
                }
                ReceiverEvent::EntryRemoved { stream, entry, .. } if stream.scope == 0 => {
                    if self.store.remove(stream.origin, entry.kind, &entry.id) {
                        changed = true;
                        if entry.kind == EntryKind::NODE {
                            self.owners.remove(&stream.origin);
                        }
                    }
                }
                ReceiverEvent::CompletenessChanged {
                    stream, complete, ..
                } if stream.scope == 0 => {
                    self.store.set_complete(stream.origin, complete);
                    changed = true;
                }
                _ => {}
            }
        }
        changed
    }

    /// `waiter` wanted parts of revision `key` that the relay cache holds
    /// only past their signed expiry (review after v0.48): pass it the
    /// unexpired copies as they arrive, and — at most once per
    /// [`PULL_INTERVAL_MS`] — ask this node's own source for every
    /// expired part of the revision. The source is chosen as the repair
    /// client chooses one ([`RepairClient::pull_source`], §7: a peer that
    /// delivered parts of the revision, then of its era, then the origin
    /// if it is a session peer), never `waiter`, under the same
    /// per-source ask budget. A
    /// source whose cache has expired too does the same in turn, so the
    /// copies come down a chain of relays hop by hop. Returns the `Want`s
    /// to send.
    fn pull(
        &mut self,
        key: RevisionKey,
        waiter: u64,
        now: Now,
        has_session: &dyn Fn(u64) -> bool,
    ) -> Vec<(u64, Want)> {
        let until = now.mono_ms.saturating_add(PULL_WAIT_MS);
        let waiters = self.waiters.entry(key).or_default();
        if let Some(slot) = waiters.iter_mut().find(|(peer, _)| *peer == waiter) {
            slot.1 = until;
        } else if waiters.len() < MAX_PULL_WAITERS {
            waiters.push((waiter, until));
        }
        if self
            .pulls
            .get(&key)
            .is_some_and(|at| now.mono_ms.saturating_sub(*at) < PULL_INTERVAL_MS)
        {
            return Vec::new();
        }
        let (stream, era, revision) = key;
        let expired = self
            .cache
            .expired_parts(stream, era, revision, now.unix_ms / 1_000);
        if expired.is_empty() {
            return Vec::new();
        }
        let Some((source, room)) =
            self.repair
                .pull_source(key, waiter, has_session, expired.len(), now.mono_ms)
        else {
            return Vec::new();
        };
        self.pulls.insert(key, now.mono_ms);
        let target = RevisionId {
            origin: stream.origin,
            scope: stream.scope,
            era,
            revision,
        };
        let wants = wants_for_parts(target, &expired[..room]);
        for want in &wants {
            for range in &want.ranges {
                for part_number in range.first..=range.last {
                    // The answers must not be dropped as duplicates of
                    // the expired copies this node verified once.
                    self.dedup.forget(&PartKey {
                        origin: stream.origin,
                        scope: stream.scope,
                        era,
                        revision,
                        part_number,
                        refresh_expiry: None,
                    });
                }
            }
        }
        self.stats.cache_pulls_sent += wants.len() as u64;
        wants.into_iter().map(|want| (source, want)).collect()
    }

    /// The copies of a part just taken into the relay cache for the peers
    /// waiting on its revision ([`Self::pull`]), never back to `from`,
    /// each under that peer's serve budget.
    fn pass_on(
        &mut self,
        stream: StreamId,
        header: &PartHeader,
        bytes: &[u8],
        from: u64,
        now: Now,
    ) -> Vec<(u64, Bytes)> {
        let Some(waiters) = self.waiters.get(&(stream, header.era, header.revision)) else {
            return Vec::new();
        };
        let rate = REPAIR_SERVE_BUDGET_PER_SEC;
        let mut out = Vec::new();
        for &(peer, until) in waiters {
            if peer == from || until <= now.mono_ms {
                continue;
            }
            let bucket = self
                .serve_buckets
                .entry(peer)
                .or_insert_with(|| TokenBucket::full(rate, now.mono_ms));
            if bucket.take(rate, now.mono_ms) {
                out.push((peer, relayed_copy(&Bytes::copy_from_slice(bytes))));
            } else {
                self.stats.serve_over_budget += 1;
            }
        }
        self.stats.renewed_parts_passed_on += out.len() as u64;
        out
    }
}

impl RepairClient {
    /// Note a part of `stream` taken in from `from` at `now_ms`: the
    /// stream's activity, and `from` as a source of its revision. A
    /// refresh's deliverer is a source too (review after v0.48): a late
    /// attacher that heard only the refresh — its peer withholds expired
    /// parts — still has a peer to ask.
    pub(super) fn note_taken(
        &mut self,
        stream: StreamId,
        header: &PartHeader,
        from: u64,
        now_ms: u64,
    ) {
        self.activity.insert(stream, now_ms);
        let peers = self
            .deliverers
            .entry(stream)
            .or_default()
            .entry((header.era, header.revision))
            .or_default();
        if !peers.contains(&from) && peers.len() < MAX_DELIVERERS {
            peers.push(from);
        }
    }

    /// Peer `from` does not hold revision `key`: ask the next source at once.
    pub(super) fn note_not_held(&mut self, key: RevisionKey, from: u64, now_ms: u64) {
        if let Some(state) = self.repairs.get_mut(&key) {
            if !state.excluded.contains(&from) {
                state.excluded.push(from);
            }
            state.next_at_ms = now_ms;
        }
    }

    /// Drop what is no longer needed: idle ask buckets, and the sources and
    /// activity of streams or eras `receiver` no longer holds. Walks every
    /// stream, so it is for once a second, not for every pass.
    pub(super) fn prune(&mut self, receiver: &CapPartReceiver, mono: u64) {
        self.ask_buckets
            .retain(|_, bucket| mono.saturating_sub(bucket.last_ms) < BUCKET_IDLE_MS);
        self.deliverers.retain(|stream, revisions| {
            let Some((current, _)) = receiver.era(*stream) else {
                return false;
            };
            revisions.retain(|(era, _), _| *era == current);
            !revisions.is_empty()
        });
        self.activity
            .retain(|stream, _| receiver.era(*stream).is_some());
    }

    /// The source a relay cache asks for unexpired copies of revision
    /// `key`'s expired parts (review after v0.48), chosen as [`Self::plan`]
    /// chooses one — a peer that delivered parts of the revision, then of
    /// its era, then the origin if it is a session peer — never `waiter`,
    /// and how many of `wanted` parts it may be asked for under its ask
    /// budget (taken here). `None` with no source or no room.
    pub(super) fn pull_source(
        &mut self,
        key: RevisionKey,
        waiter: u64,
        has_session: &dyn Fn(u64) -> bool,
        wanted: usize,
        now_ms: u64,
    ) -> Option<(u64, usize)> {
        let source = *self.pull_sources(key, waiter, has_session, &[]).first()?;
        let room = self.take_ask_room(source, wanted, now_ms);
        (room > 0).then_some((source, room))
    }

    /// Every source a cache may ask for unexpired copies of revision `key`'s
    /// expired parts, in [`Self::plan`]'s order: the peers that delivered
    /// parts of the revision, then of its era, then `extra_sources` (slice
    /// 11: session peers known to be members), then the origin if it is a
    /// session peer; never `waiter`.
    pub(super) fn pull_sources(
        &self,
        key: RevisionKey,
        waiter: u64,
        has_session: &dyn Fn(u64) -> bool,
        extra_sources: &[u64],
    ) -> Vec<u64> {
        let mut sources: Vec<u64> = Vec::new();
        let mut push = |peer: u64| {
            if peer != waiter && !sources.contains(&peer) {
                sources.push(peer);
            }
        };
        delivered_by(&self.deliverers, key).for_each(&mut push);
        extra_sources.iter().copied().for_each(&mut push);
        let origin = key.0.origin;
        if has_session(origin) {
            push(origin);
        }
        sources
    }

    /// Take up to `wanted` parts of `source`'s ask budget (this node's mirror
    /// of the serve budget it answers under), returning how many it may be
    /// asked for now.
    pub(super) fn take_ask_room(&mut self, source: u64, wanted: usize, now_ms: u64) -> usize {
        self.ask_buckets
            .entry(source)
            .or_insert_with(|| TokenBucket::full(REPAIR_SERVE_BUDGET_PER_SEC, now_ms))
            .take_up_to(REPAIR_SERVE_BUDGET_PER_SEC, now_ms, wanted)
    }

    /// The repair client (§7): which `Want`s to send now, to whom, for the
    /// streams `receiver` holds. `extra_sources` are asked after the
    /// delivering peers and before the origin (slice 11: session peers known
    /// to be members of the audience). `forget` is told each part asked for,
    /// so the answer is not dropped as a duplicate.
    pub(super) fn plan(
        &mut self,
        receiver: &CapPartReceiver,
        now: Now,
        has_session: &dyn Fn(u64) -> bool,
        extra_sources: &[u64],
        forget: &mut dyn FnMut(PartKey),
    ) -> Vec<(u64, Want)> {
        let window = receiver.profile().multipart_window_ms;
        let mut out = Vec::new();
        let mut still_missing: HashSet<RevisionKey> = HashSet::new();
        // Streams that took a part within the quiet period: nothing of
        // theirs is asked for yet, and their repair state is kept (it
        // restarts on the activity anyway).
        let mut quiet: HashSet<StreamId> = HashSet::new();
        // Nothing is missing of a complete stream, and nearly all are.
        for stream in receiver.incomplete_streams() {
            #[cfg(test)]
            {
                self.streams_planned += 1;
            }
            let activity = self.activity.get(&stream).copied().unwrap_or(0);
            // A revision's last arrival is never later than its stream's
            // activity, so no revision of a stream still in its quiet
            // period is due: skip it before looking at what it misses.
            if now.mono_ms < activity.saturating_add(REPAIR_QUIET_MS) {
                quiet.insert(stream);
                continue;
            }
            let missing = receiver.missing(stream);
            for revision in missing {
                let key = (stream, revision.era, revision.revision);
                still_missing.insert(key);
                // What is overdue (review of PR #1617): the missing parts
                // once the stream has been quiet as long as they would take
                // at the pace the revision has flowed at, the holes below
                // its highest arrival first. A fixed quiet period asked for
                // the rest of a revision whose flood had only paused
                // (forwards held up behind a busy relay), and the soak
                // resent about five parts per part lost.
                let quiet_from = revision.last_arrival_ms.unwrap_or(0).max(activity);
                let Some(revision) = revision.overdue(
                    now.mono_ms.saturating_sub(quiet_from),
                    REPAIR_QUIET_MS,
                    window,
                ) else {
                    continue;
                };
                let state = self.repairs.entry(key).or_default();
                if let Some(mark) = state.gave_up_at {
                    if mark == activity && now.mono_ms < state.resume_at_ms {
                        continue;
                    }
                    // The stream moved since (a part or a refresh): a new
                    // round at once. Still quiet: the slow retry is due — a
                    // new round, from every source again.
                    let idle_cycles = if mark == activity {
                        state.idle_cycles.saturating_add(1)
                    } else {
                        0
                    };
                    *state = RepairState {
                        idle_cycles,
                        ..RepairState::default()
                    };
                }
                if state.attempts > 0
                    && (state.round_activity != activity
                        || revision.ranges.last().map(|r| r.last) > state.reach)
                {
                    // The stream moved while rounds were under way (an
                    // answer, a new part, a refresh), or parts no round has
                    // asked for are overdue now: what is still missing gets
                    // a fresh round, at once.
                    *state = RepairState::default();
                }
                if now.mono_ms < state.next_at_ms {
                    continue;
                }
                let started = state.started_ms.unwrap_or(now.mono_ms);
                if state.attempts > 0 && now.mono_ms.saturating_sub(started) >= window {
                    state.give_up(activity, now.mono_ms);
                    continue;
                }
                // Sources (§7): the peers that delivered parts of this
                // revision, then those that delivered parts of its era,
                // then the origin itself if it is a session peer.
                let mut sources: Vec<u64> = Vec::new();
                let mut push = |peer: u64| {
                    if !sources.contains(&peer) && !state.excluded.contains(&peer) {
                        sources.push(peer);
                    }
                };
                delivered_by(&self.deliverers, key).for_each(&mut push);
                extra_sources.iter().copied().for_each(&mut push);
                if has_session(stream.origin) {
                    push(stream.origin);
                }
                let Some(peer) = sources
                    .iter()
                    .copied()
                    .min_by_key(|peer| state.asked.get(peer).copied().unwrap_or(0))
                else {
                    // Every source said `NotHeld` (or there is none): wait
                    // for the stream's next part or refresh.
                    state.give_up(activity, now.mono_ms);
                    continue;
                };
                // Ask the source for no more than its serve budget will
                // answer (slice 8): a source answers parts past it with
                // nothing at all, and a revision whose answers never come
                // gives up for a whole keep-alive. A revision with no room
                // this pass keeps its round for a later one. Its `Want`s
                // are built only now that it is due (review of #1615: a
                // stream of junk revisions rebuilt every `Want` of every
                // incomplete stream each tick).
                let bucket = self
                    .ask_buckets
                    .entry(peer)
                    .or_insert_with(|| TokenBucket::full(REPAIR_SERVE_BUDGET_PER_SEC, now.mono_ms));
                if !bucket.has_token(REPAIR_SERVE_BUDGET_PER_SEC, now.mono_ms) {
                    continue;
                }
                #[cfg(test)]
                {
                    self.revisions_wanted += 1;
                }
                let wanted = revision_wants(stream, &revision);
                let wanted = wants_after(wanted, state.asked_through);
                let total: usize = wanted.iter().map(Want::part_total).sum();
                if total == 0 {
                    // A split round with nothing left past its split point:
                    // the rest of the revision arrived meanwhile, and what
                    // is still missing was asked for earlier in the round
                    // (an answer lost, or a part marked missing again). The
                    // whole revision has been asked for, so the round ends
                    // here and the next one asks again. Left open, the
                    // continuation asked for nothing on every pass and the
                    // revision was never asked for again (the soak's stuck
                    // node: no attempt, so no back-off, window or give-up).
                    state.end_round(peer, now.mono_ms, window);
                    continue;
                }
                let room = bucket.take_up_to(REPAIR_SERVE_BUDGET_PER_SEC, now.mono_ms, total);
                if room == 0 {
                    continue;
                }
                if state.started_ms.is_none() {
                    state.started_ms = Some(now.mono_ms);
                    state.round_activity = activity;
                }
                let asking = trim_wants(wanted, room);
                state.asked_through = asking
                    .iter()
                    .filter_map(|w| w.ranges.last().map(|r| r.last))
                    .max()
                    .or(state.asked_through);
                state.reach = state.reach.max(state.asked_through);
                for want in &asking {
                    // The answers must not be dropped as duplicates of
                    // parts this node once held (a partial entry that
                    // expired marks its parts missing again).
                    for range in &want.ranges {
                        for part_number in range.first..=range.last {
                            forget(PartKey {
                                origin: stream.origin,
                                scope: stream.scope,
                                era: revision.era,
                                revision: revision.revision,
                                part_number,
                                refresh_expiry: None,
                            });
                        }
                    }
                    out.push((peer, want.clone()));
                }
                // An attempt or a back-off only once the whole revision has
                // been asked for: a trimmed ask continues with the rest as
                // soon as there is room.
                if room < total {
                    continue;
                }
                state.end_round(peer, now.mono_ms, window);
            }
        }
        self.repairs
            .retain(|key, _| still_missing.contains(key) || quiet.contains(&key.0));
        out
    }
}

// =============================================================================
// The mesh glue
// =============================================================================

impl MeshNode {
    /// One `0x0C05` event: a capability part from session peer
    /// `from_node`. See the module docs for the order of checks.
    pub(super) fn handle_capability_part(payload: &[u8], from_node: u64, ctx: &DispatchCtx) {
        let parts = &ctx.capability_parts;
        if parts.ignores_inbound() || parts.lost_on_the_link() {
            return;
        }
        parts.count(|s| {
            s.parts_received += 1;
            s.part_bytes_received += payload.len() as u64;
        });
        // A part rides an authenticated session: the verification budget
        // is per session, and a direct part binds to its session peer.
        if from_node == 0 {
            parts.count(|s| s.parts_binding_refused += 1);
            return;
        }
        // §12 gate 4, as for a whole-set announcement: a provisional peer's
        // parts are neither ingested nor flooded. Fails closed when the
        // peer entry is gone.
        #[cfg(feature = "webrtc")]
        {
            let Some(endpoint) = Self::endpoint_of(from_node, ctx) else {
                ctx.endpoint_unresolvable_refusals
                    .note_admission_refused_unresolvable_announce();
                return;
            };
            if !Self::admission_gate_announce(&endpoint, ctx) {
                return;
            }
        }
        let Ok(part) = Part::decode(payload) else {
            parts.count(|s| s.parts_undecodable += 1);
            return;
        };
        let header = part.header;
        let entity = EntityId::from_bytes(header.entity_id);
        // The origin is derived from the key every part is signed with
        // (§1): there is no node id on the wire to disagree with it.
        let origin = entity.node_id();
        // Our own parts bounced back by a loop: nothing to learn.
        if origin == ctx.local_node_id {
            return;
        }
        let direct = header.hop_count == 0;
        // A direct part speaks only for its session peer (the
        // whole-set path's direct-sender binding).
        if direct && origin != from_node {
            parts.count(|s| s.parts_binding_refused += 1);
            return;
        }
        // ANCHOR-03: a session admitted on an enrollment grant speaks as
        // the device that grant named, and as nobody else.
        #[cfg(feature = "webrtc")]
        if direct {
            let granted = ctx
                .peers
                .get(&from_node)
                .and_then(|peer| peer.value().admission.granted_device());
            if granted.is_some_and(|device| device != header.entity_id) {
                parts.count(|s| s.parts_binding_refused += 1);
                return;
            }
        }
        // Also a part that has not been verified, if it says so itself.
        let named = match ctx.public_psk {
            true => super::hubs::named_in(&part),
            false => None,
        };
        if !direct
            && !ctx.carriage.believes_about(from_node, origin)
            && !named.as_ref().is_some_and(|hubs| hubs.contains(&from_node))
        {
            parts.count(|s| s.parts_binding_refused += 1);
            // Only the node entry says which hubs the origin uses, and it is in
            // the first part of an era. It may have gone by before this node
            // had a session with the peer.
            let now = Instant::now();
            if named.is_none() && parts.first_parts.may_ask(from_node, origin, now) {
                let target = RevisionId {
                    origin,
                    scope: header.scope,
                    era: header.era,
                    revision: 0,
                };
                let want = Want::new(target, vec![PartRange::single(0)]).ok();
                Self::send_pulls(
                    ctx,
                    want.map(|want| (from_node, want)).into_iter().collect(),
                );
            }
            return;
        }
        if !parts.in_bounds(&header) {
            return;
        }
        let now = parts.now();
        let key = PartKey::of(origin, &header, part.is_refresh());
        let vouched = !ctx.public_psk || ctx.carriage.believes(from_node);
        let rate = if vouched {
            parts.verify_budget
        } else {
            STRANGER_VERIFY_BUDGET_PER_SEC
        };
        // Only a direct copy says who the peer is, and a relayed one may have
        // been faster.
        let is_unknown = direct && !ctx.peer_entity_ids.contains_key(&from_node);
        if parts.admit_at(rate, from_node, &key, is_unknown, now) != Admit::Verify {
            return;
        }
        if entity
            .verify_bytes(&part.signing_message(), &part.signature())
            .is_err()
        {
            parts.count(|s| s.verify_failures += 1);
            tracing::trace!(
                from_node = format!("{from_node:#x}"),
                "capability part: signature verification failed"
            );
            return;
        }
        if !Self::may_publish(origin, from_node, header.expiry, false, ctx) {
            return;
        }
        if let Some(hubs) = named {
            // An era is the time it began, and its revisions follow each other.
            let said = (header.era, header.revision);
            (ctx.publishers).note_hubs(origin, super::publishers::Form::Parts, said, hubs);
            if !direct && !ctx.carriage.believes_about(from_node, origin) {
                return;
            }
        }
        // Session effects of any verified part (§1): the TOFU pin from a
        // direct one, the route to the origin from a forwarded one.
        if direct && Self::pin_announced_entity(from_node, &entity, ctx).is_err() {
            return;
        }
        if !direct {
            Self::install_announced_route(origin, from_node, header.hop_count, ctx);
        }
        let revocation = ctx.org_revocation.load();
        let floors = revocation.as_ref().map(|store| store.snapshot());
        #[cfg(feature = "webrtc")]
        let tenant: Tenant = super::tenant_of(&ctx.peers, origin);
        #[cfg(not(feature = "webrtc"))]
        let tenant: Tenant = ();
        let most = match ctx.public_psk {
            true => ctx.publishers.most_bytes(origin, Instant::now()),
            false => usize::MAX,
        };
        let ingest = parts.ingest_within(
            from_node,
            origin,
            &entity,
            &part,
            now,
            floors.as_deref(),
            tenant,
            most,
        );
        if ctx.public_psk {
            ctx.publishers.keeps(origin, ingest.kept_bytes);
        }
        if ingest.store_changed {
            parts.wake();
        }
        // A newer era from a peer this node keeps attached: its process
        // may have been replaced, so check the session it holds with it.
        if ingest.era_advanced {
            // Read the id out first: the cue must not run under a peers
            // shard guard. With no session there is nothing to doubt, and
            // the supervisor already dials a kept peer that has none.
            let held = ctx.peers.get(&origin).map(|p| p.session.session_id());
            if let Some(session_id) = held {
                ctx.redial.cue(origin, session_id);
            }
        }
        // Unexpired copies for the peers that wanted them (review after
        // v0.48), one send task per peer.
        let mut pass_on: HashMap<u64, Vec<Bytes>> = HashMap::new();
        for (peer, bytes) in ingest.pass_on {
            pass_on.entry(peer).or_default().push(bytes);
        }
        for (peer, copies) in pass_on {
            Self::send_capability_events(ctx, peer, SUBPROTOCOL_CAPABILITY_PART, copies);
        }
        // Cut-through (§8): forward the moment it verifies, verbatim but
        // for the hop count, which is outside the signature.
        if ctx.carriage.serves(origin)
            && ingest.forward
            && header.hop_count < MAX_CAPABILITY_HOPS - 1
        {
            if parts.take_forward_drop(origin, header.revision, header.part_number) {
                return;
            }
            let mut forwarded = payload.to_vec();
            set_part_hop_count(&mut forwarded, header.hop_count.saturating_add(1));
            parts.count(|s| s.parts_forwarded += 1);
            Self::forward_announcement_frame(
                SUBPROTOCOL_CAPABILITY_PART,
                forwarded,
                origin,
                from_node,
                ctx,
            );
        }
    }

    /// One `0x0C06` event: a `Want` this node answers from its relay part
    /// cache, or a `NotHeld` answer to one of its own.
    pub(super) fn handle_capability_repair(payload: &[u8], from_node: u64, ctx: &DispatchCtx) {
        let parts = &ctx.capability_parts;
        if from_node == 0 || parts.ignores_inbound() || parts.lost_on_the_link() {
            return;
        }
        #[cfg(feature = "webrtc")]
        {
            let Some(endpoint) = Self::endpoint_of(from_node, ctx) else {
                ctx.endpoint_unresolvable_refusals
                    .note_admission_refused_unresolvable_announce();
                return;
            };
            if !Self::admission_gate_announce(&endpoint, ctx) {
                return;
            }
        }
        // Slice 11: a sealed org repair (message type 0x03) goes to the org
        // plane; only a member can open it.
        if crate::adapter::net::behavior::org_scoped_parts::is_sealed_org_repair(payload) {
            Self::handle_org_repair(payload, from_node, ctx);
            return;
        }
        let Ok(message) = RepairMessage::decode(payload) else {
            parts.note_repair_undecodable();
            return;
        };
        let now = parts.now();
        match message {
            RepairMessage::Want(want) => {
                let origin = want.target.origin;
                if origin != ctx.local_node_id && !ctx.carriage.between(origin, from_node) {
                    return;
                }
                if origin == ctx.local_node_id && want.target.era == ANY_ERA {
                    parts.beacons_wanted(from_node);
                    return;
                }
                #[cfg(feature = "webrtc")]
                let Some(admission) = ctx.peers.get(&from_node).map(|p| p.admission) else {
                    return;
                };
                #[cfg(feature = "webrtc")]
                let may_reach = move |tenant: &Tenant| {
                    crate::adapter::net::rtc::announcement_may_reach(*tenant, &admission)
                };
                #[cfg(not(feature = "webrtc"))]
                let may_reach = |_: &Tenant| true;
                let has_session = |node: u64| ctx.peers.contains_key(&node);
                let identity = &ctx.signing_identity;
                parts.renew_own_for(&want, &|message| identity.sign(message).to_bytes());
                let (served, pulls) = parts.serve(from_node, &want, now, &may_reach, &has_session);
                Self::send_pulls(ctx, pulls);
                let answer = match served {
                    Served::Parts(answer) => (SUBPROTOCOL_CAPABILITY_PART, answer),
                    Served::NotHeld(not_held) => match RepairMessage::NotHeld(not_held).encode() {
                        Ok(bytes) => (SUBPROTOCOL_CAPABILITY_REPAIR, vec![Bytes::from(bytes)]),
                        Err(_) => return,
                    },
                    Served::Nothing => return,
                };
                Self::send_capability_events(ctx, from_node, answer.0, answer.1);
            }
            RepairMessage::NotHeld(not_held) => {
                parts.note_not_held(from_node, &not_held, now);
                parts.wake();
            }
        }
    }

    /// Send the relay cache's `Want`s for unexpired copies of expired
    /// cached parts ([`CapabilityParts::serve`]), each to its source.
    fn send_pulls(ctx: &DispatchCtx, pulls: Vec<(u64, Want)>) {
        for (peer, want) in pulls {
            if let Ok(bytes) = RepairMessage::Want(want).encode() {
                Self::send_capability_events(
                    ctx,
                    peer,
                    SUBPROTOCOL_CAPABILITY_REPAIR,
                    vec![Bytes::from(bytes)],
                );
            }
        }
    }

    /// Ask `peer`, whom this node had taken for failed, for beacons of its sets.
    /// The verdict dropped who it is and what it serves, and if it was only ours
    /// the peer does not know. A beacon is signed, so it brings back the former,
    /// and tells what is missing of the latter.
    pub(super) async fn ask_for_beacons(&self, peer: u64) {
        let Some(session) = self.peer_session_id(peer) else {
            return;
        };
        let target = RevisionId {
            origin: peer,
            scope: net_wire::cap_part::SCOPE_PUBLIC,
            era: ANY_ERA,
            revision: 0,
        };
        let Ok(want) = Want::new(target, vec![PartRange::single(0)]) else {
            return;
        };
        let Ok(want) = RepairMessage::Want(want).encode() else {
            return;
        };
        for wait in ASK_AFTER {
            tokio::time::sleep(wait).await;
            let is_known = self.peer_entity_id(peer).is_some();
            if is_known || self.peer_session_id(peer) != Some(session) {
                return;
            }
            let _ = self
                .send_subprotocol_to_node(peer, SUBPROTOCOL_CAPABILITY_REPAIR, &want)
                .await;
        }
    }

    /// Send `events` on `subprotocol_id` to session peer `peer`, one per
    /// packet, off the caller's path.
    fn send_capability_events(
        ctx: &DispatchCtx,
        peer: u64,
        subprotocol_id: u16,
        events: Vec<Bytes>,
    ) {
        let Some(recipient) = ctx
            .peers
            .get(&peer)
            .map(|p| PeerRecipient::of(&p, ctx.local_node_id))
        else {
            return;
        };
        let sink = ctx.sink.clone();
        tokio::spawn(async move {
            for event in events {
                send_subprotocol_event(&sink, &recipient, subprotocol_id, event).await;
            }
        });
    }

    /// Replay the relay part cache to newly attached `peer` (§8 "Late
    /// attachers"): every cached part of other origins' current eras, or
    /// only one beacon per stream.
    pub(super) async fn replay_capability_parts(
        peer: u64,
        me: u64,
        parts: &CapabilityParts,
        peers: &dashmap::DashMap<u64, super::PeerInfo>,
        sink: &super::PeerSink,
        carriage: &super::carriage::Carriage,
        full: bool,
    ) {
        // Tenant confinement (P0 slice 2), as for the whole-set replay.
        #[cfg(feature = "webrtc")]
        let Some(admission) = peers.get(&peer).map(|p| p.admission) else {
            return;
        };
        #[cfg(feature = "webrtc")]
        let may_reach = move |tenant: &Tenant| {
            crate::adapter::net::rtc::announcement_may_reach(*tenant, &admission)
        };
        #[cfg(not(feature = "webrtc"))]
        let may_reach = |_: &Tenant| true;
        let has_session = |node: u64| peers.contains_key(&node);
        let carried = |origin: u64| carriage.between(origin, peer);
        let (events, pulls) = parts.replay_for(peer, !full, &carried, &may_reach, &has_session);
        // The fetches for the cached parts that have expired go first:
        // their answers are passed on to `peer` as they arrive.
        for (source, want) in pulls {
            let Some(recipient) = peers.get(&source).map(|p| PeerRecipient::of(&p, me)) else {
                continue;
            };
            if let Ok(bytes) = RepairMessage::Want(want).encode() {
                send_subprotocol_event(
                    sink,
                    &recipient,
                    SUBPROTOCOL_CAPABILITY_REPAIR,
                    Bytes::from(bytes),
                )
                .await;
            }
        }
        if events.is_empty() {
            return;
        }
        let Some(recipient) = peers.get(&peer).map(|p| PeerRecipient::of(&p, me)) else {
            return;
        };
        // Paced like this node's own parts: a relay holding many origins'
        // eras otherwise sends the whole cache at once, past the
        // attacher's verification budget (slice 8).
        let mut pacer = Pacer::new();
        for event in events {
            pacer.before_send().await;
            send_subprotocol_event(sink, &recipient, SUBPROTOCOL_CAPABILITY_PART, event).await;
        }
    }

    /// Send the beacons of this node's own eras that are due: one part each,
    /// from which the peer learns the current era and revision, and repairs
    /// whatever it lacks with `Want`s answered from the emitter.
    async fn send_due_beacons(ctx: &DispatchCtx) {
        let parts = &ctx.capability_parts;
        let recipient = |peer: u64| {
            ctx.peers
                .get(&peer)
                .map(|p| PeerRecipient::of(&p, ctx.local_node_id))
        };
        let due = parts.beacons.take_due();
        let beacon = (!due.is_empty()).then(|| parts.own().beacon()).flatten();
        if let Some(beacon) = beacon {
            for to in due.into_iter().filter_map(recipient) {
                let (part, len) = (beacon.clone(), beacon.len() as u64);
                if send_subprotocol_event(&ctx.sink, &to, SUBPROTOCOL_CAPABILITY_PART, part).await {
                    parts.note_parts_sent(1, len);
                }
            }
        }
        let due = parts.org().beacons.take_due();
        let beacon = (!due.is_empty()).then(|| parts.org().beacon()).flatten();
        if let Some(beacon) = beacon {
            let frame = Bytes::from(beacon.frame());
            let subprotocol = super::SUBPROTOCOL_SCOPED_CAPABILITY_ANN;
            for to in due.into_iter().filter_map(recipient) {
                if send_subprotocol_event(&ctx.sink, &to, subprotocol, frame.clone()).await {
                    parts.org().count(|c| {
                        c.envelopes_sent += 1;
                        c.envelopes_unicast +=
                            u64::from(matches!(beacon, org::OrgSend::Unicast(_)));
                    });
                }
            }
        }
    }

    /// One housekeeping pass of the capability-part plane, and its side
    /// effects: the post-flush ownership floor recheck, the stale
    /// ack-range verdicts, the scheduler wake, the `peer_subnets`
    /// binding of direct speakers, and the repair client's `Want`s.
    async fn capability_parts_tick(ctx: &DispatchCtx) {
        Self::send_due_beacons(ctx).await;
        Self::org_parts_tick(ctx).await;
        let parts = &ctx.capability_parts;
        let now = parts.now();
        let has_session = |node: u64| ctx.peers.contains_key(&node);
        let pass = parts.housekeeping(
            now,
            &ctx.capability_fold,
            &has_session,
            ctx.local_subnet_policy.is_some(),
        );
        // Review-9: a floor raised between an owner's verification and the
        // flush that installed it finished its retraction before the
        // projection existed; reread the current floors.
        if !pass.owners.is_empty() {
            let revocation = ctx.org_revocation.load();
            let floors = revocation.as_ref().map(|store| store.snapshot());
            for (entity, owner) in &pass.owners {
                let retracted =
                    crate::adapter::net::behavior::fold::capability_bridge::recheck_projected_owner_floor(
                        &ctx.capability_fold,
                        floors.as_deref(),
                        entity,
                        owner,
                    );
                if retracted > 0 {
                    parts.retract_floored_ownership(
                        owner.org(),
                        entity,
                        floors
                            .as_deref()
                            .map_or(0, |f| f.floor_for(&owner.org(), entity)),
                    );
                }
            }
        }
        if let Some(policy) = ctx.local_subnet_policy.as_ref() {
            for (origin, caps) in &pass.direct_unions {
                ctx.peer_subnets.insert(*origin, policy.assign(caps));
            }
        }
        for origin in &pass.changed_origins {
            ctx.control_support_cache.remove(origin);
        }
        if pass.rebuilt && ctx.enable_sensing_coalescing {
            ctx.sensing_overlay_changed.send_modify(|generation| {
                *generation = generation.wrapping_add(1);
            });
            #[cfg(feature = "redex")]
            Self::reconcile_sensing_leader_fold(ctx, Instant::now());
        }
        for (peer, want) in pass.wants {
            if parts.withholds_wants() {
                break;
            }
            let Ok(bytes) = RepairMessage::Want(want).encode() else {
                continue;
            };
            let Some(recipient) = ctx
                .peers
                .get(&peer)
                .map(|p| PeerRecipient::of(&p, ctx.local_node_id))
            else {
                continue;
            };
            send_subprotocol_event(
                &ctx.sink,
                &recipient,
                SUBPROTOCOL_CAPABILITY_REPAIR,
                Bytes::from(bytes),
            )
            .await;
        }
    }

    /// Spawn the capability-part housekeeping loop: every
    /// [`PARTS_TICK`], or at once when the store has work.
    pub(super) fn spawn_capability_parts_loop(&self) -> tokio::task::JoinHandle<()> {
        let ctx = self.dispatch_ctx();
        let shutdown = self.shutdown.clone();
        let shutdown_notify = self.shutdown_notify.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(PARTS_TICK);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            while !shutdown.load(std::sync::atomic::Ordering::Acquire) {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = ctx.capability_parts.wake.notified() => {}
                    _ = shutdown_notify.notified() => break,
                }
                Self::capability_parts_tick(&ctx).await;
            }
        })
    }

    /// The announce-time check (slice 5): the
    /// set must be expressible as entries, no entry may be larger than a
    /// native receiver buffers ([`ReceiverProfile::NATIVE`]), and the
    /// bodies together must fit a receiver's per-origin store budget
    /// ([`EntryStoreLimits::DEFAULT`]). On an open mesh receivers keep far less
    /// of one publisher, as this node does itself: that is `receiver`. Packet
    /// size no longer matters: what does not fit one packet goes out as parts.
    pub(super) fn check_parts_announceable(
        ann: &CapabilityAnnouncement,
        receiver: ReceiverProfile,
    ) -> Result<(), crate::error::AdapterError> {
        use crate::error::{AdapterError, AnnounceRefusal};
        let entries = entries_from_announcement(ann).map_err(|e| {
            AdapterError::AnnounceRefused(AnnounceRefusal::NotEntries {
                reason: e.to_string(),
            })
        })?;
        let max_entry = receiver.max_entry_bytes;
        let budget =
            (EntryStoreLimits::DEFAULT.max_bytes_per_origin).min(receiver.max_stream_bytes);
        let tags: usize = entries.iter().map(CapabilityEntry::tag_count).sum();
        let count = tags.max(entries.len());
        if count > receiver.max_entries_per_stream {
            return Err(AdapterError::AnnounceRefused(
                AnnounceRefusal::TooManyTags {
                    self_indexed: false,
                    count,
                    max: receiver.max_entries_per_stream,
                },
            ));
        }
        let mut total = 0usize;
        for entry in &entries {
            let body = entry.encode_body();
            let record = EntryRecord::upsert(entry.kind, &entry.id, &body).encoded_len();
            if record > max_entry {
                return Err(AdapterError::AnnounceRefused(
                    AnnounceRefusal::EntryTooLarge {
                        entry_kind: entry.kind.name().unwrap_or("unknown").to_owned(),
                        id: entry.id.clone(),
                        bytes: record,
                        limit: max_entry,
                    },
                ));
            }
            total += body.len();
        }
        if total > budget {
            return Err(AdapterError::AnnounceRefused(
                AnnounceRefusal::OverOriginBudget {
                    bytes: total,
                    limit: budget,
                },
            ));
        }
        Ok(())
    }

    /// Bring this node's own emitter up to `ann`, the announcement a send
    /// path just validated (slice 5). A new set starts an era, a change
    /// is a revision, an unchanged set a refresh; an older announcement
    /// than the last synced changes nothing.
    pub(super) fn sync_own_parts(&self, ann: &CapabilityAnnouncement) {
        let entries = match entries_from_announcement(ann) {
            Ok(entries) => entries,
            Err(e) => {
                // An announce refuses such a set (`check_parts_announceable`).
                // Peers must not go on hearing of an earlier one.
                tracing::warn!(
                    error = %e,
                    "capability parts: set not expressible as entries; nothing is announced"
                );
                self.capability_parts.own().withdraw();
                return;
            }
        };
        let entries: Vec<EmitEntry> = entries
            .iter()
            .map(|entry| EmitEntry {
                kind: entry.kind,
                id: entry.id.clone(),
                body: entry.encode_body(),
            })
            .collect();
        // The era fence: the owner certificate the `node` entry carries.
        // A changed or withdrawn certificate starts a new era, so no
        // holder keeps serving parts with the superseded one.
        let fence = ann
            .owner_cert
            .as_ref()
            .and_then(|cert| serde_json::to_vec(cert).ok())
            .unwrap_or_default();
        let issued = ann.timestamp_ns / 1_000_000_000;
        let expiry = issued
            .saturating_add(u64::from(ann.ttl_secs))
            .min(u64::from(u32::MAX)) as u32;
        let identity = &self.identity;
        let sign = |message: &[u8]| identity.sign(message).to_bytes();
        let synced = self.capability_parts.own().sync(
            ann.entity_id.0,
            self.node_id,
            ann.version,
            &entries,
            &fence,
            expiry,
            ann.ttl_secs,
            unix_ms(),
            &sign,
        );
        if let Err(e) = synced {
            tracing::warn!(error = %e, "capability parts: own emission failed");
        }
    }

    /// Send this node's own `parts` to session peer `node_id`, paced: a
    /// short pause every [`EMIT_CHUNK`] parts so a full era does not
    /// overrun a socket buffer on the way, and past the first
    /// [`EMIT_BURST`] parts at most [`EMIT_RATE_PER_SEC`], under the
    /// receiver's per-session verification budget (decision 12).
    pub(super) async fn send_own_parts(&self, node_id: u64, parts: &[Bytes]) {
        if parts.is_empty() {
            return;
        }
        let mut pacer = Pacer::new();
        let (mut sent, mut bytes) = (0u64, 0u64);
        for part in parts {
            pacer.before_send().await;
            // The forward-drop seam covers this node's own sends too, so a
            // witness can lose one of its parts on the first link.
            #[cfg(any(test, feature = "fixtures"))]
            if let Ok(decoded) = Part::decode(part) {
                if self.capability_parts.take_forward_drop(
                    self.node_id,
                    decoded.header.revision,
                    decoded.header.part_number,
                ) {
                    continue;
                }
            }
            match self
                .send_subprotocol_to_node(node_id, SUBPROTOCOL_CAPABILITY_PART, part)
                .await
            {
                Ok(()) => {
                    sent += 1;
                    bytes += part.len() as u64;
                }
                Err(e) => {
                    tracing::trace!(
                        peer = format!("{node_id:#x}"),
                        error = %e,
                        "capability part send failed"
                    );
                }
            }
        }
        self.capability_parts.note_parts_sent(sent, bytes);
    }

    /// The capability-part plane's counters (slice 4 of
    /// `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
    pub fn capability_part_stats(&self) -> CapabilityPartStats {
        let mut stats = self.capability_parts.stats();
        let gate = self.scoped_relay_gate.counters();
        stats.org_relay_parts_evicted = gate.parts_evicted;
        stats.org_relay_parts_refused = gate.parts_refused;
        stats
    }

    /// How many org-scoped (owner audience) capability entries this node
    /// holds for `origin`, learned from its parts envelopes (slice 11).
    pub fn org_capability_entry_count(&self, origin: u64) -> usize {
        self.capability_parts.org().entry_count(origin)
    }

    /// Test seam (slice 11): whether this node holds anything of `origin`'s
    /// org stream — entries, a view or cached envelopes.
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn holds_org_capability_stream_for_test(&self, origin: u64) -> bool {
        self.capability_parts.org().holds_origin(origin)
    }

    /// Test seam (slice 11): the era this node holds of `origin`'s org stream.
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn org_capability_stream_era_for_test(&self, origin: u64) -> Option<u64> {
        self.capability_parts.org().stream_era(origin)
    }

    /// Test seam (slice 11): in this node's next own org-era send to a peer
    /// carrying more than `index` parts, do not send the part at `index`
    /// (once), so the link loses exactly one org part.
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn drop_org_part_send_for_test(&self, index: usize) {
        self.capability_parts.org().drop_next_send_at(index);
    }

    /// Test seam (slice 11): the sealed owner-scoped set as a new peer would be
    /// sent it now, one envelope per part. Empty when a send would be refused.
    #[doc(hidden)]
    pub fn org_part_envelopes_for_send_for_test(&self) -> Vec<Bytes> {
        const NOBODY: u64 = u64::MAX;
        if self.announcement_bytes_for_send().is_none() {
            return Vec::new();
        }
        let org = self.capability_parts.org();
        let sends = org.own_for(NOBODY, 0);
        org.forget_own_marks(NOBODY);
        sends
            .into_iter()
            .map(|send| match send {
                org::OrgSend::Flood(envelope) | org::OrgSend::Unicast(envelope) => envelope,
            })
            .collect()
    }

    /// Test seam (slice 11): drop every inbound parts envelope from now on, as
    /// a member that predates slice 11 does (it reads only legacy envelopes).
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn ignore_org_capability_parts_for_test(&self) {
        self.capability_parts.org().ignore_inbound_from_now();
    }

    /// How many capability entries this node holds for `origin`'s public
    /// stream, learned from its parts.
    pub fn capability_entry_count(&self, origin: u64) -> usize {
        self.capability_parts.entry_count(origin)
    }

    /// Test seam: make this node drop every inbound capability part and
    /// repair message, as a node that predates parts does (it reads only
    /// the whole-set `0x0C00` form).
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn ignore_capability_parts_for_test(&self) {
        self.capability_parts
            .ignore_inbound
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Test seam: make this node ask no peer for the parts it lacks, so
    /// that it gets only what is sent to it unasked. The wants still count
    /// in [`CapabilityPartStats::wants_sent`].
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn withhold_capability_wants_for_test(&self) {
        self.capability_parts
            .withhold_wants
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Test seam: lose each inbound capability part and repair message
    /// with probability `per_million` / 1,000,000 before this node sees
    /// it — uniform link loss on every link into this node. 0 turns it
    /// off. For the soak (`tests/capability_parts_soak.rs`).
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn set_capability_part_loss_for_test(&self, per_million: u32) {
        self.capability_parts
            .loss_per_million
            .store(per_million, std::sync::atomic::Ordering::Relaxed);
    }

    /// Test seam: how many inbound parts and repair messages the loss
    /// seam has dropped.
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn capability_part_losses_for_test(&self) -> u64 {
        self.capability_parts
            .loss_dropped
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test seam: do not forward part `part_number` of `origin`'s
    /// `revision` the next time it would be (once), so a link loses
    /// exactly that part. With `origin` this node's own id, its own next
    /// send of that part is dropped instead.
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub fn drop_capability_part_forward_for_test(
        &self,
        origin: u64,
        revision: u32,
        part_number: u16,
    ) {
        self.capability_parts
            .forward_drops
            .lock()
            .push((origin, revision, part_number));
    }
}

impl CapabilityParts {
    /// Whether the test seam makes this node ignore parts.
    #[cfg(any(test, feature = "fixtures"))]
    fn ignores_inbound(&self) -> bool {
        self.ignore_inbound
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(not(any(test, feature = "fixtures")))]
    fn ignores_inbound(&self) -> bool {
        false
    }

    /// Whether the test seam keeps this node's wants from going out.
    #[cfg(any(test, feature = "fixtures"))]
    fn withholds_wants(&self) -> bool {
        self.withhold_wants
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(not(any(test, feature = "fixtures")))]
    fn withholds_wants(&self) -> bool {
        false
    }

    /// Whether the loss seam loses this inbound message.
    #[cfg(any(test, feature = "fixtures"))]
    pub(super) fn lost_on_the_link(&self) -> bool {
        use std::sync::atomic::Ordering;
        let p = self.loss_per_million.load(Ordering::Relaxed);
        if p == 0 {
            return false;
        }
        // splitmix64 over a shared counter: cheap, lock-free, and good
        // enough to spread losses uniformly over a soak's parts.
        let mut z = self
            .loss_state
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            .wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        let lost = z % 1_000_000 < u64::from(p);
        if lost {
            self.loss_dropped.fetch_add(1, Ordering::Relaxed);
        }
        lost
    }

    #[cfg(not(any(test, feature = "fixtures")))]
    pub(super) fn lost_on_the_link(&self) -> bool {
        false
    }

    /// Whether the test seam drops this forward (once).
    #[cfg(any(test, feature = "fixtures"))]
    fn take_forward_drop(&self, origin: u64, revision: u32, part_number: u16) -> bool {
        let mut drops = self.forward_drops.lock();
        match drops
            .iter()
            .position(|d| *d == (origin, revision, part_number))
        {
            Some(i) => {
                drops.remove(i);
                true
            }
            None => false,
        }
    }

    #[cfg(not(any(test, feature = "fixtures")))]
    fn take_forward_drop(&self, _origin: u64, _revision: u32, _part_number: u16) -> bool {
        false
    }
}

#[cfg(test)]
#[path = "capability_parts_tests.rs"]
mod tests;
