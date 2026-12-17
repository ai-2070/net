//! Org-scoped capability announcements on parts: slice 11 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`.
//!
//! A child module of `capability_parts` (and so of `mesh`). The owner
//! audience's capability set — every owner-scoped `nrpc:` service a node
//! serves — is a stream of signed parts of scope [`SCOPE_ORG_OWNER`]. Each
//! part is the sealed plaintext of one version-2 `0x0C04` envelope (a *parts
//! envelope*), never a bare `0x0C05` part.
//!
//! - **The origin** ([`OrgParts::sync_own`]) keeps an org [`PartEmitter`] in
//!   step with the announcement the send seqlock just validated, and seals each
//!   new part ONCE, under the authority that seqlock validated, so every peer
//!   gets the same bytes and relays dedup copies. Each peer is sent what it
//!   lacks of the era ([`OrgParts::own_for`]); the whole set is re-flooded,
//!   as a new era freshly signed and sealed, every
//!   [`ORG_REFLOOD_EVERY_REFRESHES`]th keep-alive, for members whose every
//!   path runs through non-members (decision S11-3).
//! - **A member** opens each envelope through the owner ingest authority,
//!   binds the part to it (`org_scoped_parts::check_org_part`), and feeds it
//!   to its own [`CapPartReceiver`] — never the public one, so no org entry
//!   meets the public fold, relay cache or cleartext repair. A provider's
//!   entries become ONE owner record in the scoped-discovery store, written
//!   through the same publication gate as a legacy envelope's.
//! - **Repair** is sealed: `Want`s and `NotHeld`s for the org stream travel
//!   as `org_scoped_parts::SealedOrgRepair`, and are answered with the
//!   provider's verbatim parts envelopes in repair-answer frames, by the
//!   origin or by any member holding them (the org part cache). A non-member
//!   can neither ask nor answer.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use net_wire::cap_part::{
    CapPartReceiver, EmitEntry, Emitted, EntryKind, KindInterest, NotHeld, Part, PartEmitter,
    PartError, PartHeader, PartVerdict, ReceiverProfile, RepairMessage, SentMark, Signer, StreamId,
    Want, SCOPE_ORG_OWNER,
};

use super::{
    send_subprotocol_event, unix_ms, CapabilityPartStats, DispatchCtx, MeshNode, Pacer,
    PeerRecipient, RepairClient, TokenBucket, BUCKET_IDLE_MS, PART_VERIFY_BUDGET_PER_SEC,
    REPAIR_SERVE_BUDGET_PER_SEC,
};
use crate::adapter::net::behavior::broadcast::SUBPROTOCOL_CAPABILITY_REPAIR;
use crate::adapter::net::behavior::capability::CapabilitySet;
use crate::adapter::net::behavior::capability_entry::Now;
use crate::adapter::net::behavior::org::OrgId;
use crate::adapter::net::behavior::org_revocation::OrgRevocationState;
use crate::adapter::net::behavior::org_scoped_ann::{
    ScopedCapabilityAnnouncement, ORG_PART_PADDED_BYTES,
};
use crate::adapter::net::behavior::org_scoped_parts::{
    check_org_part, encode_repair_answer_frame, seal_org_repair, SealedOrgRepair,
};
use crate::adapter::net::identity::EntityId;

/// The org part cache's budget: the verbatim parts envelopes a member holds to
/// answer sealed `Want`s (slice 11).
pub const ORG_PART_CACHE_BYTES: usize = 16 << 20;

/// The origin re-floods its whole org set every this many keep-alives
/// (decision S11-3): about ten minutes with the default 150 s cadence. A
/// member reachable only through non-members — which cannot answer a sealed
/// `Want` — repairs from that. The re-flood is a new era, signed and sealed
/// afresh: the current era's parts expire one TTL after it started, before
/// the re-flood is due.
pub const ORG_REFLOOD_EVERY_REFRESHES: u32 = 4;

/// The generation of an owner record built from parts is `BASE | n`: above
/// every legacy envelope's generation (an announce counter), so a legacy
/// envelope can never supersede a parts record, and its tombstone keeps
/// legacy out until the tombstone horizon (decision 11).
pub const ORG_PARTS_GENERATION_BASE: u64 = 1 << 63;

/// The most owner-scoped services one provider's record may declare (the
/// store's owner bound, decision S11-2). A larger set is refused whole by
/// every member; the origin counts it (`org_set_over_record_cap`).
pub const MAX_ORG_RECORD_SERVICES: usize = 1_024;

/// Session peers remembered as known members (repair sources).
const MAX_KNOWN_MEMBERS: usize = 4_096;

/// How long a known member is remembered without a new part from it.
const KNOWN_MEMBER_TTL_MS: u64 = 10 * 60_000;

/// Bookkeeping charged per cached envelope on top of its bytes.
const CACHED_ENVELOPE_OVERHEAD: usize = 64;

/// Counters of the org plane, merged into [`CapabilityPartStats`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct OrgCounters {
    pub(crate) envelopes_sent: u64,
    pub(crate) envelopes_received: u64,
    pub(crate) parts_accepted: u64,
    pub(crate) parts_refused: u64,
    pub(crate) open_refused: u64,
    pub(crate) over_verify_budget: u64,
    pub(crate) legacy_suppressed: u64,
    pub(crate) legacy_ignored: u64,
    pub(crate) records_published: u64,
    pub(crate) streams_retracted: u64,
    pub(crate) wants_sent: u64,
    pub(crate) wants_received: u64,
    pub(crate) wants_refused: u64,
    pub(crate) parts_served: u64,
    pub(crate) not_held_sent: u64,
    pub(crate) not_held_received: u64,
    pub(crate) repair_answers_received: u64,
    pub(crate) set_over_record_cap: u64,
    pub(crate) refloods: u64,
}

impl OrgCounters {
    /// Write these counters into `stats`.
    pub(crate) fn merge_into(&self, stats: &mut CapabilityPartStats) {
        stats.org_envelopes_sent = self.envelopes_sent;
        stats.org_envelopes_received = self.envelopes_received;
        stats.org_parts_accepted = self.parts_accepted;
        stats.org_parts_refused = self.parts_refused;
        stats.org_open_refused = self.open_refused;
        stats.org_over_verify_budget = self.over_verify_budget;
        stats.org_legacy_suppressed = self.legacy_suppressed;
        stats.org_legacy_ignored = self.legacy_ignored;
        stats.org_records_published = self.records_published;
        stats.org_streams_retracted = self.streams_retracted;
        stats.org_wants_sent = self.wants_sent;
        stats.org_wants_received = self.wants_received;
        stats.org_wants_refused = self.wants_refused;
        stats.org_parts_served = self.parts_served;
        stats.org_not_held_sent = self.not_held_sent;
        stats.org_not_held_received = self.not_held_received;
        stats.org_repair_answers_received = self.repair_answers_received;
        stats.org_set_over_record_cap = self.set_over_record_cap;
        stats.org_refloods = self.refloods;
    }
}

/// Seals one plain part into a parts envelope: `(part, part expiry, envelope
/// relay identity) → envelope`, `None` when the seal failed.
pub(crate) type Sealer<'a> = &'a dyn Fn(&[u8], u32, u64) -> Option<Bytes>;

/// What identifies one sealed part of the origin's era:
/// `(era, revision, part_number, refresh expiry)`.
type SealKey = (u64, u32, u16, Option<u32>);

fn seal_key_of(part: &[u8]) -> Option<(SealKey, u32)> {
    let part = Part::decode(part).ok()?;
    let header = part.header;
    let refresh = part.is_refresh();
    Some((
        (
            header.era,
            header.revision,
            header.part_number,
            refresh.then_some(header.expiry),
        ),
        header.expiry,
    ))
}

/// The origin's org emitter and the envelopes it sealed.
#[derive(Debug)]
struct OrgEmitter {
    emitter: PartEmitter,
    /// The sealed parts envelope of each part of the current era.
    sealed: HashMap<SealKey, Bytes>,
    /// Keep-alives since the last full (re-)emission.
    refreshes_since_flood: u32,
    /// The last envelope relay identity used.
    envelope_clock: u64,
}

impl Default for OrgEmitter {
    fn default() -> Self {
        Self {
            emitter: PartEmitter::for_scope(SCOPE_ORG_OWNER),
            sealed: HashMap::new(),
            refreshes_since_flood: 0,
            envelope_clock: 0,
        }
    }
}

impl OrgEmitter {
    /// The sealed envelopes of `parts` (plain parts of the current era), in
    /// order; a part with no seal (its seal failed) is skipped.
    fn sealed_for(&self, parts: &[Bytes]) -> Vec<Bytes> {
        parts
            .iter()
            .filter_map(|part| seal_key_of(part).and_then(|(key, _)| self.sealed.get(&key)))
            .cloned()
            .collect()
    }
}

/// What a verified parts envelope said about its provider's membership.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CertInfo {
    /// The org (this node's own).
    pub(crate) owner_org: OrgId,
    /// The owner audience handle the envelope was sealed to.
    pub(crate) audience_handle: [u8; 32],
    /// The provider's membership certificate generation.
    pub(crate) generation: u32,
    /// The certificate's `not_after`.
    pub(crate) not_after: u64,
}

#[derive(Debug)]
struct OrgView {
    provider: EntityId,
    cert: CertInfo,
}

#[derive(Debug)]
struct CachedOrgStream {
    era: u64,
    parts: std::collections::BTreeMap<(u32, u16), Bytes>,
    /// The latest refresh: `(revision, expiry, envelope)`.
    refresh: Option<(u32, u32, Bytes)>,
    bytes: usize,
    expiry: u32,
    touched: u64,
}

/// The org part cache: each origin's current-era parts envelopes, verbatim.
#[derive(Debug)]
struct OrgCache {
    streams: HashMap<u64, CachedOrgStream>,
    bytes: usize,
    budget: usize,
    clock: u64,
}

impl OrgCache {
    fn new(budget: usize) -> Self {
        Self {
            streams: HashMap::new(),
            bytes: 0,
            budget,
            clock: 0,
        }
    }

    fn insert(
        &mut self,
        origin: u64,
        header: &PartHeader,
        refresh: bool,
        envelope: &[u8],
        expiry: u32,
    ) {
        self.clock += 1;
        let held = self
            .streams
            .entry(origin)
            .or_insert_with(|| CachedOrgStream {
                era: header.era,
                parts: Default::default(),
                refresh: None,
                bytes: 0,
                expiry: 0,
                touched: 0,
            });
        if held.era != header.era {
            self.bytes -= held.bytes;
            *held = CachedOrgStream {
                era: header.era,
                parts: Default::default(),
                refresh: None,
                bytes: 0,
                expiry: 0,
                touched: 0,
            };
        }
        let cost = envelope.len() + CACHED_ENVELOPE_OVERHEAD;
        if refresh {
            let newer = held
                .refresh
                .as_ref()
                .is_none_or(|(r, e, _)| (header.revision, header.expiry) > (*r, *e));
            if newer {
                if let Some((_, _, old)) = held.refresh.take() {
                    let freed = old.len() + CACHED_ENVELOPE_OVERHEAD;
                    held.bytes -= freed;
                    self.bytes -= freed;
                }
                held.refresh = Some((
                    header.revision,
                    header.expiry,
                    Bytes::copy_from_slice(envelope),
                ));
                held.bytes += cost;
                self.bytes += cost;
            }
        } else if let std::collections::btree_map::Entry::Vacant(slot) =
            held.parts.entry((header.revision, header.part_number))
        {
            slot.insert(Bytes::copy_from_slice(envelope));
            held.bytes += cost;
            self.bytes += cost;
        }
        held.expiry = held.expiry.max(expiry);
        held.touched = self.clock;
        while self.bytes > self.budget {
            let victim = self
                .streams
                .iter()
                .filter(|(o, _)| **o != origin)
                .min_by_key(|(_, s)| s.touched)
                .map(|(o, _)| *o)
                .unwrap_or(origin);
            if let Some(gone) = self.streams.remove(&victim) {
                self.bytes -= gone.bytes;
            }
            if victim == origin {
                break;
            }
        }
    }

    fn lookup(&mut self, want: &Want) -> Result<Vec<Bytes>, (u64, u32)> {
        self.clock += 1;
        let clock = self.clock;
        let Some(held) = self.streams.get_mut(&want.target.origin) else {
            return Err((0, 0));
        };
        let highest = held
            .parts
            .keys()
            .next_back()
            .map_or(0, |(r, _)| *r)
            .max(held.refresh.as_ref().map_or(0, |(r, _, _)| *r));
        if held.era != want.target.era {
            return Err((held.era, highest));
        }
        let found: Vec<Bytes> = want
            .ranges
            .iter()
            .flat_map(|range| {
                held.parts
                    .range((want.target.revision, range.first)..=(want.target.revision, range.last))
                    .map(|(_, bytes)| bytes.clone())
            })
            .collect();
        if found.is_empty() {
            return Err((held.era, highest));
        }
        held.touched = clock;
        Ok(found)
    }

    fn remove(&mut self, origin: u64) {
        if let Some(gone) = self.streams.remove(&origin) {
            self.bytes -= gone.bytes;
        }
    }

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

#[derive(Debug)]
struct OrgInner {
    receiver: CapPartReceiver,
    repair: RepairClient,
    views: HashMap<u64, OrgView>,
    cache: OrgCache,
    verify_buckets: HashMap<u64, TokenBucket>,
    serve_buckets: HashMap<u64, TokenBucket>,
    /// Origins whose org parts verified, until the latest expiry they
    /// carried: their legacy owner envelopes are not applied meanwhile.
    speaks: HashMap<u64, u32>,
    /// Providers whose parts envelopes verified here (members of this
    /// node's org), with when: repair sources when they are session peers.
    known_members: HashMap<u64, u64>,
    /// Origins whose owner record is due to be (re)published.
    dirty: BTreeSet<u64>,
    counters: OrgCounters,
}

/// One owner record to publish into the scoped-discovery store.
#[derive(Debug)]
pub(crate) struct OrgRecord {
    pub(crate) provider: EntityId,
    pub(crate) cert: CertInfo,
    pub(crate) services: Vec<String>,
    pub(crate) expires_at: u64,
}

/// What one org housekeeping pass asks the glue to do.
#[derive(Debug, Default)]
pub(crate) struct OrgPass {
    /// Sealed `Want`s to send, by peer (the glue seals them).
    pub(crate) wants: Vec<(u64, Want)>,
    /// Owner records to publish.
    pub(crate) records: Vec<OrgRecord>,
}

/// What to answer a sealed `Want` with.
#[derive(Debug)]
pub(crate) enum OrgServed {
    /// These parts envelopes, verbatim.
    Envelopes(Vec<Bytes>),
    /// "I do not hold that" (the glue seals it).
    NotHeld(NotHeld),
    /// Nothing: over budget, or not an org `Want`.
    Nothing,
}

/// The org plane of one node. See the module docs.
pub(crate) struct OrgParts {
    inner: parking_lot::Mutex<OrgInner>,
    own: parking_lot::Mutex<OrgEmitter>,
    /// What each session peer was last given of the own org era, keyed by
    /// peer node id with the session it was given on. Locked only after
    /// `own`.
    own_marks: parking_lot::Mutex<HashMap<u64, (u64, SentMark)>>,
    record_clock: AtomicU64,
    /// Test seam: in the next own-era send to any peer that carries more
    /// than this many (non-refresh) parts, the part at this index is not
    /// sent (once), so a link loses exactly one org part.
    #[cfg(any(test, feature = "fixtures"))]
    send_drop: parking_lot::Mutex<Option<usize>>,
    /// Test seam: drop every inbound parts envelope, as a member that
    /// predates slice 11 does.
    #[cfg(any(test, feature = "fixtures"))]
    ignore_inbound: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for OrgParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrgParts").finish_non_exhaustive()
    }
}

impl OrgParts {
    pub(crate) fn new() -> Self {
        Self {
            inner: parking_lot::Mutex::new(OrgInner {
                receiver: CapPartReceiver::new(ReceiverProfile::NATIVE)
                    .with_interest(KindInterest::only(&[EntryKind::SERVICE])),
                repair: RepairClient::default(),
                views: HashMap::new(),
                cache: OrgCache::new(ORG_PART_CACHE_BYTES),
                verify_buckets: HashMap::new(),
                serve_buckets: HashMap::new(),
                speaks: HashMap::new(),
                known_members: HashMap::new(),
                dirty: BTreeSet::new(),
                counters: OrgCounters::default(),
            }),
            own: parking_lot::Mutex::new(OrgEmitter::default()),
            own_marks: parking_lot::Mutex::new(HashMap::new()),
            record_clock: AtomicU64::new(0),
            #[cfg(any(test, feature = "fixtures"))]
            send_drop: parking_lot::Mutex::new(None),
            #[cfg(any(test, feature = "fixtures"))]
            ignore_inbound: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Bump a counter.
    pub(crate) fn count(&self, bump: impl FnOnce(&mut OrgCounters)) {
        bump(&mut self.inner.lock().counters);
    }

    /// The counters, and the emitter's (parts signed, eras started).
    pub(crate) fn merge_stats(&self, stats: &mut CapabilityPartStats) {
        let emitted = self.own.lock().emitter.counters();
        let inner = self.inner.lock();
        inner.counters.merge_into(stats);
        stats.org_parts_signed = emitted.parts_signed;
        stats.org_eras_started = emitted.eras_started;
        stats.org_cache_bytes = inner.cache.bytes as u64;
    }

    // ---------------------------------------------------------------- origin

    /// Bring the org emitter up to the owner-scoped `services` of the
    /// announcement numbered `version` (the one the send seqlock validated),
    /// and seal every part of the current era not yet sealed with `seal`
    /// (`part, part expiry, envelope relay identity → envelope`). `fence` is
    /// the era fence (owner org ‖ audience handle ‖ certificate). Every
    /// [`ORG_REFLOOD_EVERY_REFRESHES`]th keep-alive starts a new era of the
    /// same set and drops the seals and the peer marks, so the next broadcast
    /// re-floods the whole set, signed and sealed afresh (decision S11-3).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn sync_own(
        &self,
        entity: [u8; 32],
        origin: u64,
        version: u64,
        services: &[String],
        fence: &[u8],
        expiry: u32,
        ttl_secs: u32,
        now_ms: u64,
        sign: Signer<'_>,
        seal: Sealer<'_>,
    ) -> Result<Emitted, PartError> {
        if services.len() > MAX_ORG_RECORD_SERVICES {
            self.count(|c| c.set_over_record_cap += 1);
        }
        let mut sorted: Vec<&String> = services.iter().collect();
        sorted.sort();
        sorted.dedup();
        let entries: Vec<EmitEntry> = sorted
            .into_iter()
            .map(|id| EmitEntry {
                kind: EntryKind::SERVICE,
                id: id.clone(),
                body: b"{}".to_vec(),
            })
            .collect();
        let mut own = self.own.lock();
        let mut emitted = own.emitter.sync(
            entity, origin, version, &entries, fence, expiry, ttl_secs, now_ms, sign,
        )?;
        let mut reflood = false;
        match emitted {
            Emitted::Era { .. } => {
                own.sealed.clear();
                own.refreshes_since_flood = 0;
            }
            Emitted::Refresh => {
                own.refreshes_since_flood += 1;
                if own.refreshes_since_flood >= ORG_REFLOOD_EVERY_REFRESHES {
                    // The re-flood is a NEW era of the same set, signed now.
                    // The current era's parts carry the expiry they were
                    // signed with — one TTL after the era started, long past
                    // by the fourth keep-alive — so re-sealing them would
                    // flood envelopes every member refuses as expired. A
                    // member holding the era keeps its entries in place as
                    // the new era's parts land (decision 3); one that missed
                    // parts takes them (review of PR #1619).
                    own.sealed.clear();
                    own.emitter.withdraw();
                    emitted = own.emitter.sync(
                        entity, origin, version, &entries, fence, expiry, ttl_secs, now_ms, sign,
                    )?;
                    own.refreshes_since_flood = 0;
                    reflood = true;
                }
            }
            Emitted::Revision { .. } | Emitted::Nothing => {}
        }
        let current = own.emitter.full_era();
        let mut keep: HashSet<SealKey> = HashSet::with_capacity(current.len());
        for part in &current {
            let Some((key, part_expiry)) = seal_key_of(part) else {
                continue;
            };
            keep.insert(key);
            if own.sealed.contains_key(&key) {
                continue;
            }
            own.envelope_clock = own
                .envelope_clock
                .saturating_add(1)
                .max(now_ms.saturating_mul(1_024));
            if let Some(envelope) = seal(part, part_expiry, own.envelope_clock) {
                own.sealed.insert(key, envelope);
            }
        }
        own.sealed.retain(|key, _| keep.contains(key));
        drop(own);
        if reflood {
            self.own_marks.lock().clear();
            self.count(|c| c.refloods += 1);
        }
        Ok(emitted)
    }

    /// Drop the own org era: nothing to seal under (no owner-scoped service,
    /// no authority or certificate). Members' records expire.
    pub(crate) fn withdraw(&self) {
        let mut own = self.own.lock();
        own.emitter.withdraw();
        own.sealed.clear();
        drop(own);
        self.own_marks.lock().clear();
    }

    /// The sealed envelopes of the own org era that session peer `peer` lacks
    /// on session `session`, recorded as given (the public plane's
    /// `own_parts_for`, for the org stream).
    pub(crate) fn own_for(&self, peer: u64, session: u64) -> Vec<Bytes> {
        let own = self.own.lock();
        let mut marks = self.own_marks.lock();
        let given = marks
            .get(&peer)
            .filter(|(on, _)| *on == session)
            .map(|(_, mark)| *mark);
        let (parts, mark) = own.emitter.catch_up(given);
        match mark {
            Some(mark) => {
                marks.insert(peer, (session, mark));
            }
            None => {
                marks.remove(&peer);
            }
        }
        #[cfg(any(test, feature = "fixtures"))]
        let parts: Vec<Bytes> = {
            let mut drop = self.send_drop.lock();
            let entries = parts
                .iter()
                .filter(|p| Part::decode(p).is_ok_and(|d| !d.is_refresh()))
                .count();
            match *drop {
                Some(index) if entries > index => {
                    *drop = None;
                    let mut seen = 0usize;
                    parts
                        .into_iter()
                        .filter(|p| {
                            if Part::decode(p).is_ok_and(|d| d.is_refresh()) {
                                return true;
                            }
                            seen += 1;
                            seen != index + 1
                        })
                        .collect()
                }
                _ => parts,
            }
        };
        own.sealed_for(&parts)
    }

    /// Forget the own-era marks of every peer `is_peer` no longer names.
    pub(crate) fn retain_own_marks(&self, is_peer: impl Fn(u64) -> bool) {
        self.own_marks.lock().retain(|peer, _| is_peer(*peer));
    }

    /// Forget what `peer` was last given of this node's own org era, so
    /// the next [`Self::own_for`] hands it the whole era again.
    pub(crate) fn forget_own_marks(&self, peer: u64) {
        self.own_marks.lock().remove(&peer);
    }

    // ---------------------------------------------------------------- member

    /// Charge one envelope open to session peer `from`'s budget (decision
    /// 12's rate, its own bucket); false when over it.
    pub(crate) fn admit_open(&self, from: u64, now: Now) -> bool {
        let mut inner = self.inner.lock();
        let bucket = inner
            .verify_buckets
            .entry(from)
            .or_insert_with(|| TokenBucket::full(PART_VERIFY_BUDGET_PER_SEC, now.mono_ms));
        if bucket.take(PART_VERIFY_BUDGET_PER_SEC, now.mono_ms) {
            true
        } else {
            inner.counters.over_verify_budget += 1;
            false
        }
    }

    /// Take in one VERIFIED org part of `provider`, opened from `envelope`
    /// (kept verbatim to answer sealed `Want`s), delivered by `from`. Returns
    /// whether a record is due.
    pub(crate) fn ingest(
        &self,
        from: u64,
        provider: &EntityId,
        part: &Part<'_>,
        envelope: &[u8],
        cert: CertInfo,
        now: Now,
    ) -> bool {
        let origin = provider.node_id();
        let header = part.header;
        let refresh = part.is_refresh();
        let stream = StreamId {
            origin,
            scope: SCOPE_ORG_OWNER,
        };
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        let verdict = inner.receiver.receive(from, origin, part, now);
        let expiry = inner.receiver.profile().clamp_expiry(header.expiry, now);
        let events = inner.receiver.take_events();
        let taken = matches!(verdict, PartVerdict::Accepted | PartVerdict::OverBudget);
        if verdict == PartVerdict::Accepted {
            inner.counters.parts_accepted += 1;
        } else {
            inner.counters.parts_refused += 1;
        }
        if taken {
            inner.repair.note_taken(stream, &header, from, now.mono_ms);
            let held = inner.speaks.entry(origin).or_insert(0);
            *held = (*held).max(expiry);
            if inner.known_members.len() < MAX_KNOWN_MEMBERS
                || inner.known_members.contains_key(&origin)
            {
                inner.known_members.insert(origin, now.mono_ms);
            }
            inner.views.insert(
                origin,
                OrgView {
                    provider: provider.clone(),
                    cert,
                },
            );
            if inner.receiver.era(stream).map(|(era, _)| era) == Some(header.era) {
                inner
                    .cache
                    .insert(origin, &header, refresh, envelope, expiry);
            }
        }
        let due = !events.is_empty() || (taken && refresh);
        if due {
            inner.dirty.insert(origin);
        }
        due
    }

    /// Whether an org part of `origin` has verified and not yet expired: its
    /// legacy owner envelopes are then not applied (decision 11).
    pub(crate) fn speaks_parts(&self, origin: u64) -> bool {
        let now_secs = unix_ms() / 1_000;
        self.inner
            .lock()
            .speaks
            .get(&origin)
            .is_some_and(|expiry| u64::from(*expiry) > now_secs)
    }

    /// How many org entries this node holds for `origin`.
    pub(crate) fn entry_count(&self, origin: u64) -> usize {
        self.inner
            .lock()
            .receiver
            .entries(StreamId {
                origin,
                scope: SCOPE_ORG_OWNER,
            })
            .count()
    }

    /// Whether this node holds anything of `origin`'s org stream: entries,
    /// cached envelopes, a view, the legacy-ignore mark, or `origin` as a known
    /// member (a repair source) — a witness that a non-member holds none, and
    /// that a retracted provider leaves nothing behind.
    #[cfg(any(test, feature = "fixtures"))]
    pub(crate) fn holds_origin(&self, origin: u64) -> bool {
        let inner = self.inner.lock();
        inner.views.contains_key(&origin)
            || inner.cache.streams.contains_key(&origin)
            || inner.speaks.contains_key(&origin)
            || inner.known_members.contains_key(&origin)
            || inner
                .receiver
                .streams()
                .any(|stream| stream.origin == origin)
    }

    /// One housekeeping pass: the receiver's windows and expiries, the
    /// retraction of providers floored or past their certificate, the
    /// records due, and the repair client's `Want`s.
    pub(crate) fn housekeeping(
        &self,
        now: Now,
        floors: Option<&OrgRevocationState>,
        skew_secs: u64,
        has_session: &dyn Fn(u64) -> bool,
    ) -> OrgPass {
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        let now_secs = now.unix_ms / 1_000;
        inner.receiver.tick(now);
        for event in inner.receiver.take_events() {
            let stream = match &event {
                net_wire::cap_part::ReceiverEvent::EntryUpserted { stream, .. }
                | net_wire::cap_part::ReceiverEvent::EntryRemoved { stream, .. }
                | net_wire::cap_part::ReceiverEvent::CompletenessChanged { stream, .. } => *stream,
            };
            inner.dirty.insert(stream.origin);
        }
        // Retraction: a provider whose certificate is floored or lapsed
        // leaves the plane entirely; the store already hides its record by
        // query-time currentness or expiry.
        let retracted: Vec<u64> = inner
            .views
            .iter()
            .filter(|(_, view)| {
                let floor = floors.map_or(0, |f| f.floor_for(&view.cert.owner_org, &view.provider));
                view.cert.generation < floor
                    || now_secs >= view.cert.not_after.saturating_add(skew_secs)
            })
            .map(|(origin, _)| *origin)
            .collect();
        for origin in retracted {
            inner.receiver.forget_origin(origin);
            inner.views.remove(&origin);
            inner.cache.remove(origin);
            inner.speaks.remove(&origin);
            // No longer a repair source: a floored provider still holds the
            // audience key until it rotates, so a sealed `Want` sent to it
            // would tell it what this member lacks, and it answers nothing
            // (its own standing check), stalling the round until it times
            // out (review of PR #1619).
            inner.known_members.remove(&origin);
            inner.dirty.remove(&origin);
            inner.counters.streams_retracted += 1;
        }
        let _ = inner.receiver.take_events();

        let mut pass = OrgPass::default();
        for origin in std::mem::take(&mut inner.dirty) {
            let Some(view) = inner.views.get(&origin) else {
                continue;
            };
            let stream = StreamId {
                origin,
                scope: SCOPE_ORG_OWNER,
            };
            let mut services = Vec::new();
            let mut latest = 0u32;
            for (_, entry) in inner.receiver.entries(stream) {
                // The owner descriptor's only content: `service` entries
                // with an empty body. Any other shape is refused here and
                // drops what it superseded (the receiver holds the newer
                // version, which is not projected).
                if entry.kind == EntryKind::SERVICE
                    && &entry.body[..] == b"{}"
                    && !entry.id.is_empty()
                {
                    services.push(entry.id.clone());
                    latest = latest.max(entry.expiry);
                }
            }
            services.sort();
            let expires_at = if services.is_empty() {
                now_secs.saturating_add(1)
            } else {
                u64::from(latest)
            }
            .min(view.cert.not_after);
            pass.records.push(OrgRecord {
                provider: view.provider.clone(),
                cert: view.cert,
                services,
                expires_at,
            });
        }

        let mono = now.mono_ms;
        inner
            .known_members
            .retain(|_, seen| mono.saturating_sub(*seen) < KNOWN_MEMBER_TTL_MS);
        let mut members: Vec<u64> = inner
            .known_members
            .keys()
            .copied()
            .filter(|node| has_session(*node))
            .collect();
        members.sort_unstable();
        pass.wants = {
            let OrgInner {
                receiver, repair, ..
            } = inner;
            // No pre-open dedup to forget: part numbers are sealed.
            repair.plan(receiver, now, has_session, &members, &mut |_| {})
        };
        inner.counters.wants_sent += pass.wants.len() as u64;

        inner.cache.prune(now_secs);
        inner
            .speaks
            .retain(|_, expiry| u64::from(*expiry) > now_secs);
        inner
            .verify_buckets
            .retain(|_, bucket| mono.saturating_sub(bucket.last_ms) < BUCKET_IDLE_MS);
        inner
            .serve_buckets
            .retain(|_, bucket| mono.saturating_sub(bucket.last_ms) < BUCKET_IDLE_MS);
        inner.repair.prune(&inner.receiver, mono);
        pass
    }

    /// The next owner-record generation (`ORG_PARTS_GENERATION_BASE | n`).
    pub(crate) fn next_record_generation(&self) -> u64 {
        ORG_PARTS_GENERATION_BASE | (self.record_clock.fetch_add(1, Ordering::Relaxed) + 1)
    }

    // ---------------------------------------------------------------- repair

    /// Answer an opened sealed `want` from member `from`: the origin's own
    /// envelopes, or this member's cached ones, under the peer's serve
    /// budget; `NotHeld` when none of it is held.
    pub(crate) fn serve(&self, from: u64, want: &Want, now: Now) -> OrgServed {
        if want.target.scope != SCOPE_ORG_OWNER {
            self.count(|c| c.wants_refused += 1);
            return OrgServed::Nothing;
        }
        let own = {
            let own = self.own.lock();
            (own.emitter.origin() == Some(want.target.origin))
                .then(|| own.emitter.lookup(want).map(|parts| own.sealed_for(&parts)))
        };
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        inner.counters.wants_received += 1;
        let found = match own {
            Some(found) => found,
            None => inner.cache.lookup(want),
        };
        let bucket = inner
            .serve_buckets
            .entry(from)
            .or_insert_with(|| TokenBucket::full(REPAIR_SERVE_BUDGET_PER_SEC, now.mono_ms));
        match found {
            Ok(envelopes) if !envelopes.is_empty() => {
                let mut out = Vec::with_capacity(envelopes.len());
                for envelope in envelopes {
                    if bucket.take(REPAIR_SERVE_BUDGET_PER_SEC, now.mono_ms) {
                        out.push(envelope);
                    }
                }
                inner.counters.parts_served += out.len() as u64;
                if out.is_empty() {
                    OrgServed::Nothing
                } else {
                    OrgServed::Envelopes(out)
                }
            }
            Ok(_) | Err(_) => {
                if !bucket.take(REPAIR_SERVE_BUDGET_PER_SEC, now.mono_ms) {
                    return OrgServed::Nothing;
                }
                let (held_era, held_revision) = match found {
                    Err(held) => held,
                    Ok(_) => (0, 0),
                };
                inner.counters.not_held_sent += 1;
                OrgServed::NotHeld(NotHeld {
                    target: want.target,
                    held_era,
                    held_revision,
                })
            }
        }
    }

    /// Member `from` does not hold what this node asked it for.
    pub(crate) fn note_not_held(&self, from: u64, not_held: &NotHeld, now: Now) {
        let mut inner = self.inner.lock();
        inner.counters.not_held_received += 1;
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

    /// Test seam: arm [`Self::send_drop`].
    #[cfg(any(test, feature = "fixtures"))]
    pub(crate) fn drop_next_send_at(&self, index: usize) {
        *self.send_drop.lock() = Some(index);
    }

    /// Test seam: drop every inbound parts envelope from now on.
    #[cfg(any(test, feature = "fixtures"))]
    pub(crate) fn ignore_inbound_from_now(&self) {
        self.ignore_inbound.store(true, Ordering::Relaxed);
    }

    /// The era this node holds of `origin`'s org stream.
    #[cfg(any(test, feature = "fixtures"))]
    pub(crate) fn stream_era(&self, origin: u64) -> Option<u64> {
        self.inner
            .lock()
            .receiver
            .era(StreamId {
                origin,
                scope: SCOPE_ORG_OWNER,
            })
            .map(|(era, _)| era)
    }

    /// Whether the test seam makes this node drop parts envelopes.
    #[cfg(any(test, feature = "fixtures"))]
    pub(crate) fn ignores_inbound(&self) -> bool {
        self.ignore_inbound.load(Ordering::Relaxed)
    }

    #[cfg(not(any(test, feature = "fixtures")))]
    pub(crate) fn ignores_inbound(&self) -> bool {
        false
    }
}

// =============================================================================
// The mesh glue
// =============================================================================

impl MeshNode {
    /// Bring this node's org emitter up to `cached`, the emission the send
    /// seqlock just validated (with `capability_parts` on): its owner-scoped
    /// services, sealed under `cached.scoped_authority` and the certificate
    /// `cached.public` carries. No service, authority or certificate
    /// withdraws the org era.
    pub(in crate::adapter::net::mesh) fn sync_org_parts(
        &self,
        cached: &super::super::LocalCapabilityEmission,
    ) {
        let org = self.capability_parts.org();
        let (Some(authority), Some(cert)) = (
            cached.scoped_authority.as_ref(),
            cached.public.owner_cert.as_ref(),
        ) else {
            org.withdraw();
            return;
        };
        if cached.owner_scoped.is_empty() {
            org.withdraw();
            return;
        }
        if cached.owner_scoped.len() > MAX_ORG_RECORD_SERVICES {
            tracing::warn!(
                services = cached.owner_scoped.len(),
                limit = MAX_ORG_RECORD_SERVICES,
                "org-scoped capability parts: more owner-scoped services than a member's \
                 record admits; members refuse this provider's owner record"
            );
        }
        let owner_org = authority.owner_org();
        let handle = authority.audience.audience_handle;
        let mut fence = owner_org.as_bytes().to_vec();
        fence.extend_from_slice(&handle);
        fence.extend_from_slice(&cert.to_bytes());
        let ann = &cached.public;
        let issued = ann.timestamp_ns / 1_000_000_000;
        let expiry = issued
            .saturating_add(u64::from(ann.ttl_secs))
            .min(u64::from(u32::MAX)) as u32;
        let identity = &self.identity;
        let sign = |message: &[u8]| identity.sign(message).to_bytes();
        let seal = |part: &[u8], part_expiry: u32, generation: u64| -> Option<Bytes> {
            let expires_at = u64::from(part_expiry).min(cert.not_after);
            match ScopedCapabilityAnnouncement::build_owner_part(
                identity,
                owner_org,
                cert.clone(),
                handle,
                authority.audience.discovery_key(),
                generation,
                expires_at,
                part,
                ORG_PART_PADDED_BYTES,
            ) {
                Ok(envelope) => Some(Bytes::from(envelope.to_bytes())),
                Err(e) => {
                    tracing::warn!(error = %e, "org-scoped capability part: seal failed");
                    None
                }
            }
        };
        if let Err(e) = org.sync_own(
            ann.entity_id.0,
            self.node_id,
            ann.version,
            &cached.owner_scoped,
            &fence,
            expiry,
            ann.ttl_secs,
            unix_ms(),
            &sign,
            &seal,
        ) {
            tracing::warn!(error = %e, "org-scoped capability parts: own emission failed");
        }
    }

    /// Send this node's own org parts envelopes to session peer `node_id`,
    /// each in a hop-0 relay frame, paced like its public parts.
    pub(crate) async fn send_own_org_parts(&self, node_id: u64, envelopes: &[Bytes]) {
        if envelopes.is_empty() {
            return;
        }
        let mut pacer = Pacer::new();
        let mut sent = 0u64;
        for envelope in envelopes {
            pacer.before_send().await;
            let frame =
                crate::adapter::net::behavior::org_scoped_relay::ScopedCapabilityRelayFrame::encode(
                    0, envelope,
                );
            if self
                .send_subprotocol_to_node(
                    node_id,
                    super::super::SUBPROTOCOL_SCOPED_CAPABILITY_ANN,
                    &frame,
                )
                .await
                .is_ok()
            {
                sent += 1;
            }
        }
        self.capability_parts
            .org()
            .count(|c| c.envelopes_sent += sent);
    }

    /// Open, verify and take in one parts envelope already outer-verified
    /// (`from_bytes`), delivered by session peer `from_node`: the owner
    /// ingest authority (this node's standing, org, handle, the provider's
    /// certificate and floor, expiry, the AEAD), then the part's binding to
    /// the envelope, then the org receiver. `charge_budget` is false when the
    /// caller already charged this envelope's open (a repair answer).
    pub(in crate::adapter::net::mesh) fn ingest_org_part_envelope(
        envelope: &ScopedCapabilityAnnouncement,
        from_node: u64,
        ctx: &DispatchCtx,
        charge_budget: bool,
    ) -> super::super::ScopedIngestDisposition {
        use super::super::ScopedIngestDisposition;
        use crate::adapter::net::behavior::org_scoped_ingest::{
            verify_scoped_ingest, AudienceAuthority, LocalMemberStanding, ScopedIngestContext,
        };
        let org = ctx.capability_parts.org();
        if org.ignores_inbound() || !envelope.is_parts() {
            return ScopedIngestDisposition::Final;
        }
        org.count(|c| c.envelopes_received += 1);
        if !envelope.is_owner_audience() {
            org.count(|c| c.open_refused += 1);
            return ScopedIngestDisposition::Final;
        }
        let provider = envelope.provider().clone();
        if provider.node_id() == ctx.local_node_id {
            return ScopedIngestDisposition::Final;
        }
        let now = ctx.capability_parts.now();
        if charge_budget && !org.admit_open(from_node, now) {
            return ScopedIngestDisposition::Final;
        }
        // A node with no authority holds no owner audience key: a relay
        // forwards parts envelopes and never opens one.
        let Some(authority) = ctx.node_authority.load_full() else {
            org.count(|c| c.open_refused += 1);
            return ScopedIngestDisposition::Final;
        };
        let store = ctx.org_revocation.load_full();
        if store.as_ref().is_some_and(|s| s.is_poisoned()) {
            return ScopedIngestDisposition::Retryable;
        }
        let empty = OrgRevocationState::empty();
        let pinned = match store.as_ref().map(|s| s.snapshot_with_generation()) {
            None => None,
            Some(Ok(pair)) => Some(pair),
            Some(Err(_)) => return ScopedIngestDisposition::Final,
        };
        let floors: &OrgRevocationState = pinned.as_ref().map_or(&empty, |(f, _)| f.as_ref());
        let owner_org = authority.owner_org();
        let ictx = ScopedIngestContext {
            local_owner_org: owner_org,
            floors,
            now_secs: now.unix_ms / 1_000,
            skew_secs: authority.config.verification_skew_secs,
            local_member: Some(LocalMemberStanding {
                member: authority.config.owner_cert.member.clone(),
                generation: authority.config.owner_cert.generation,
            }),
        };
        let audience = AudienceAuthority::owner(owner_org, &authority.audience);
        let verified = match verify_scoped_ingest(envelope, &audience, &ictx) {
            Ok(verified) => verified,
            Err(e) => {
                org.count(|c| c.open_refused += 1);
                tracing::trace!(error = %e, "org-scoped part: ingest refused");
                return ScopedIngestDisposition::Final;
            }
        };
        let part = match check_org_part(&provider, verified.descriptor()) {
            Ok(part) => part,
            Err(refusal) => {
                org.count(|c| c.parts_refused += 1);
                tracing::trace!(?refusal, "org-scoped part: not bound to its envelope");
                return ScopedIngestDisposition::Final;
            }
        };
        let cert = CertInfo {
            owner_org,
            audience_handle: authority.audience.audience_handle,
            generation: verified.provider_cert_generation(),
            not_after: envelope.owner_cert().not_after,
        };
        let raw = envelope.to_bytes();
        if org.ingest(from_node, &provider, &part, &raw, cert, now) {
            ctx.capability_parts.wake();
        }
        ScopedIngestDisposition::Final
    }

    /// One repair-answer frame's envelope from session peer `from_node`:
    /// charged to its open budget BEFORE the outer signature is checked,
    /// never forwarded, not deduplicated by the relay gate.
    pub(in crate::adapter::net::mesh) fn handle_org_part_answer(
        envelope: &[u8],
        from_node: u64,
        ctx: &DispatchCtx,
    ) {
        let org = ctx.capability_parts.org();
        if from_node == 0 || org.ignores_inbound() {
            return;
        }
        org.count(|c| c.repair_answers_received += 1);
        if !org.admit_open(from_node, ctx.capability_parts.now()) {
            return;
        }
        let Ok(decoded) = ScopedCapabilityAnnouncement::from_bytes(envelope) else {
            org.count(|c| c.open_refused += 1);
            return;
        };
        if !decoded.is_parts() {
            org.count(|c| c.open_refused += 1);
            return;
        }
        Self::ingest_org_part_envelope(&decoded, from_node, ctx, false);
    }

    /// One sealed repair message (`0x0C06` type `0x03`) from session peer
    /// `from_node`. Every refusal is silent: a non-member, a relayed or stale
    /// request, a floored asker all get nothing, as from a peer that holds
    /// nothing.
    pub(in crate::adapter::net::mesh) fn handle_org_repair(
        payload: &[u8],
        from_node: u64,
        ctx: &DispatchCtx,
    ) {
        let org = ctx.capability_parts.org();
        let now = ctx.capability_parts.now();
        let now_secs = now.unix_ms / 1_000;
        let refuse = || org.count(|c| c.wants_refused += 1);
        let Ok(sealed) = SealedOrgRepair::parse(payload) else {
            refuse();
            return;
        };
        if sealed.check_binding(from_node, now_secs).is_err() {
            refuse();
            return;
        }
        // The asker's serve budget, before any cryptography.
        {
            let mut inner = org.inner.lock();
            let bucket = inner
                .serve_buckets
                .entry(from_node)
                .or_insert_with(|| TokenBucket::full(REPAIR_SERVE_BUDGET_PER_SEC, now.mono_ms));
            if !bucket.take(REPAIR_SERVE_BUDGET_PER_SEC, now.mono_ms) {
                inner.counters.wants_refused += 1;
                return;
            }
        }
        let Some(authority) = ctx.node_authority.load_full() else {
            refuse();
            return;
        };
        let store = ctx.org_revocation.load_full();
        let empty = OrgRevocationState::empty();
        let pinned = match store.as_ref().map(|s| s.snapshot_with_generation()) {
            None => None,
            Some(Ok(pair)) => Some(pair),
            Some(Err(_)) => {
                refuse();
                return;
            }
        };
        let floors: &OrgRevocationState = pinned.as_ref().map_or(&empty, |(f, _)| f.as_ref());
        let owner_org = authority.owner_org();
        let me = &authority.config.owner_cert;
        if me.generation < floors.floor_for(&owner_org, &me.member) {
            refuse();
            return;
        }
        let opened = match sealed.open(
            authority.audience.discovery_key(),
            &owner_org,
            floors,
            now_secs,
            authority.config.verification_skew_secs,
        ) {
            Ok(opened) => opened,
            Err(refusal) => {
                refuse();
                tracing::trace!(?refusal, "org-scoped repair: refused");
                return;
            }
        };
        match RepairMessage::decode(&opened.message) {
            Ok(RepairMessage::Want(want)) => match org.serve(from_node, &want, now) {
                OrgServed::Envelopes(envelopes) => {
                    let frames = envelopes
                        .iter()
                        .map(|e| Bytes::from(encode_repair_answer_frame(e)))
                        .collect();
                    Self::send_capability_events(
                        ctx,
                        from_node,
                        super::super::SUBPROTOCOL_SCOPED_CAPABILITY_ANN,
                        frames,
                    );
                }
                OrgServed::NotHeld(not_held) => {
                    if let Some(sealed) = Self::seal_org_repair_message(
                        ctx,
                        &authority,
                        now_secs,
                        &RepairMessage::NotHeld(not_held),
                    ) {
                        Self::send_capability_events(
                            ctx,
                            from_node,
                            SUBPROTOCOL_CAPABILITY_REPAIR,
                            vec![sealed],
                        );
                    }
                }
                OrgServed::Nothing => {}
            },
            Ok(RepairMessage::NotHeld(not_held)) => {
                org.note_not_held(from_node, &not_held, now);
                ctx.capability_parts.wake();
            }
            Err(_) => refuse(),
        }
    }

    /// Seal `message` for this node's owner audience under its own
    /// certificate.
    fn seal_org_repair_message(
        ctx: &DispatchCtx,
        authority: &crate::adapter::net::behavior::org_authority::NodeAuthority,
        now_secs: u64,
        message: &RepairMessage,
    ) -> Option<Bytes> {
        let bytes = message.encode().ok()?;
        seal_org_repair(
            &ctx.signing_identity,
            &authority.config.owner_cert,
            authority.audience.discovery_key(),
            now_secs,
            &bytes,
        )
        .ok()
        .map(Bytes::from)
    }

    /// One org housekeeping pass and its side effects: the records due go
    /// into the scoped-discovery store, the `Want`s go out sealed.
    pub(in crate::adapter::net::mesh) async fn org_parts_tick(ctx: &DispatchCtx) {
        let org = ctx.capability_parts.org();
        let now = ctx.capability_parts.now();
        let authority = ctx.node_authority.load_full();
        let store = ctx.org_revocation.load_full();
        let pinned = store
            .as_ref()
            .and_then(|s| s.snapshot_with_generation().ok());
        let floors = pinned.as_ref().map(|(f, _)| f.as_ref());
        let skew = authority
            .as_ref()
            .map_or(0, |a| a.config.verification_skew_secs);
        let has_session = |node: u64| ctx.peers.contains_key(&node);
        let pass = org.housekeeping(now, floors, skew, &has_session);
        for record in pass.records {
            Self::publish_org_record(ctx, record, now.unix_ms / 1_000);
        }
        let Some(authority) = authority else {
            return;
        };
        for (peer, want) in pass.wants {
            let Some(sealed) = Self::seal_org_repair_message(
                ctx,
                &authority,
                now.unix_ms / 1_000,
                &RepairMessage::Want(want),
            ) else {
                continue;
            };
            let Some(recipient) = ctx.peers.get(&peer).map(|p| PeerRecipient {
                addr: p.addr(),
                session: p.session.clone(),
            }) else {
                continue;
            };
            send_subprotocol_event(&ctx.sink, &recipient, SUBPROTOCOL_CAPABILITY_REPAIR, sealed)
                .await;
        }
    }

    /// Write one provider's owner record, built from its org parts, into the
    /// scoped-discovery store — through the same publication gate as a
    /// legacy envelope, after rechecking the authority, this node's standing
    /// and the provider's floor against the CURRENT view.
    fn publish_org_record(ctx: &DispatchCtx, record: OrgRecord, now_secs: u64) {
        use crate::adapter::net::behavior::org_scoped_ingest::{
            PreparedScopedCapability, VerifiedScopedCapability,
        };
        let org = ctx.capability_parts.org();
        let Some(authority) = ctx.node_authority.load_full() else {
            return;
        };
        if authority.owner_org() != record.cert.owner_org
            || authority.audience.audience_handle != record.cert.audience_handle
        {
            return;
        }
        let mut caps = CapabilitySet::new();
        for service in &record.services {
            caps = caps.add_tag(format!("nrpc:{service}"));
        }
        let verified = VerifiedScopedCapability::owner_record_from_parts(
            record.cert.owner_org,
            record.cert.audience_handle,
            record.provider.clone(),
            org.next_record_generation(),
            record.expires_at,
            record.cert.generation,
            caps.to_bytes_compact(),
        );
        let prepared = PreparedScopedCapability::prepare(verified);
        ctx.scoped_ingest_counters.note_descriptor_decode();
        let gate = ctx.scoped_publication.lock_gate();
        let store = ctx.org_revocation.load_full();
        if store.as_ref().is_some_and(|s| s.is_poisoned()) {
            return;
        }
        if let Some(store) = store.as_ref() {
            let Ok((floors, _)) = store.snapshot_with_generation() else {
                return;
            };
            let me = &authority.config.owner_cert;
            if floors.floor_for(&record.cert.owner_org, &record.provider) > record.cert.generation
                || floors.floor_for(&record.cert.owner_org, &me.member) > me.generation
            {
                return;
            }
        }
        let installed = ctx.consumer_grant_audiences.load_full();
        let outcome = ctx
            .scoped_publication
            .commit(&gate, &ctx.scoped_discovery, |state| {
                state.ingest(prepared, now_secs, &*installed)
            });
        ctx.scoped_ingest_counters.note_outcome(outcome);
        org.count(|c| c.records_published += 1);
    }
}

#[cfg(test)]
#[path = "capability_parts_org_tests.rs"]
mod tests;
