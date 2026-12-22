//! The origin's half of capability announcement parts (slice 5 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`):
//! turning this node's own entries into signed parts, era by era.
//!
//! It lives in `net-mesh-wire` (since slice 7) so the native node and
//! the leaf emit with ONE implementation: its only dependencies are this
//! module's codec and `bytes`, and the caller supplies the Ed25519
//! signer, so this crate still has no signature implementation.
//!
//! Sans-IO: [`PartEmitter`] is handed the entries of each announcement
//! this node is about to send, a wall clock and a signer, and keeps what
//! it emitted so the node can answer `Want`s for its own parts (the relay
//! part cache never holds them: a node drops its own parts on receipt).
//!
//! - **Eras (§4, decision 13).** An era is wall-clock milliseconds, kept
//!   monotonic in memory: `max(previous + 1, now_ms)`. Nothing is
//!   persisted, so a restart starts a higher era unless the clock stepped
//!   back further than the restart took.
//! - **Revisions (§6).** Within an era a change is a revision of whole
//!   upserted records and tombstones, numbered from 1. Nothing changed
//!   means no revision.
//! - **Keep-alive (§5, decision 4).** An announcement that changes
//!   nothing becomes one signed REFRESH part carrying the current
//!   revision and its `part_count`, with the new expiry. A revision also
//!   carries a refresh when the last extension is more than half a TTL
//!   old, so a change landing on a keep-alive tick does not leave the
//!   unchanged entries unextended.
//! - **Renewal before a hand-out (review after v0.48).** A receiver
//!   refuses an expired part before anything else, refreshes
//!   notwithstanding, so parts held as first signed are useless one TTL
//!   into the era. [`PartEmitter::renew_held`] re-signs the held parts
//!   with the latest refresh's expiry ([`renew_part`]); a caller runs it
//!   before it hands out parts of the era — the whole era to a new peer
//!   ([`PartEmitter::catch_up`], [`PartEmitter::full_era`]), `Want`
//!   answers ([`PartEmitter::lookup`]) — so none of them is past its
//!   expiry while the origin keeps announcing. It re-signs once per
//!   keep-alive at most, and a keep-alive after which nobody asks for the
//!   era signs only its refresh. Nothing renewed is
//!   broadcast: a peer that holds a part drops the renewed copy as a
//!   duplicate (same `era`, `revision`, `part_number`), so only peers that
//!   lack a part are ever sent one. A renewed part carries the refresh's
//!   expiry, so it asserts nothing for longer than the refresh does.
//! - **Compaction (§6).** A new era instead of another revision when the
//!   era already has [`COMPACT_AFTER_REVISIONS`] revisions, or when its
//!   tombstones would exceed a quarter of the live entries. Also when the
//!   era fence changes — the `node` entry's owner certificate — so no
//!   holder keeps serving parts with a superseded certificate.
//! - **The `node` entry first (§1):** in every era, and in every revision
//!   that changes it.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    encode_refresh_part, pack_records, renew_part, EntryKind, EntryRecord, PartError, PartHeader,
    Want,
};
use bytes::Bytes;

/// Revisions an era carries before the next change starts a new era (§6).
pub const COMPACT_AFTER_REVISIONS: u32 = 64;

/// A new era once tombstones exceed `live / COMPACT_TOMBSTONE_DIVISOR`
/// (a quarter, §6).
pub const COMPACT_TOMBSTONE_DIVISOR: usize = 4;

/// One entry as the emitter takes it: kind, id and canonical body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmitEntry {
    /// The entry's kind.
    pub kind: EntryKind,
    /// The entry's id (`""` for `node`).
    pub id: String,
    /// The entry's canonical JSON body. Bodies are compared byte for
    /// byte, so a body that re-serializes differently is a change.
    pub body: Vec<u8>,
}

type Key = (EntryKind, String);

/// What one [`PartEmitter::sync`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Emitted {
    /// A new era: its full emission, `parts` parts at revision 0.
    Era {
        /// The era started.
        era: u64,
        /// Parts in its revision 0.
        parts: usize,
    },
    /// A diff: revision `revision` of `parts` parts.
    Revision {
        /// The revision emitted.
        revision: u32,
        /// Parts in it.
        parts: usize,
    },
    /// Nothing changed: one refresh part.
    Refresh,
    /// Nothing to emit (an older announcement, or no new expiry).
    Nothing,
}

/// The emitter's counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmitCounters {
    /// Parts signed, refreshes included.
    pub parts_signed: u64,
    /// Eras started.
    pub eras_started: u64,
    /// Revisions (diffs) emitted.
    pub revisions_emitted: u64,
    /// Refresh parts emitted.
    pub refreshes_emitted: u64,
    /// Held parts re-signed with a later refresh's expiry (also counted in
    /// `parts_signed`).
    pub parts_renewed: u64,
}

#[derive(Debug)]
struct EraState {
    era: u64,
    /// The current revision (0 = the full emission).
    revision: u32,
    /// What the era currently asserts, by key.
    live: BTreeMap<Key, Vec<u8>>,
    /// Keys tombstoned in this era and not re-asserted since.
    tombstoned: BTreeSet<Key>,
    /// The signed parts of every revision, indexed by revision.
    revisions: Vec<Vec<Bytes>>,
    /// The expiry each revision's parts are signed with, indexed by
    /// revision (all of a revision's parts carry one).
    signed_until: Vec<u32>,
    /// The expiry of the era's latest refresh, which the held parts are
    /// renewed to ([`PartEmitter::renew_held`]); 0 before the first one.
    renew_to: u32,
    /// The latest refresh of the current revision: `(expiry, bytes)`.
    refresh: Option<(u32, Bytes)>,
    /// The expiry every live entry is extended to at least (the era's
    /// full emission or the latest refresh).
    covered_expiry: u32,
    /// The era fence the era was started under.
    fence: Vec<u8>,
}

impl EraState {
    fn part_count(&self) -> u16 {
        self.revisions
            .get(self.revision as usize)
            .map_or(0, |parts| parts.len() as u16)
    }

    /// Whether the held parts of every revision from `revision` on are
    /// signed until the latest refresh's expiry at least.
    fn renewed_from(&self, revision: usize) -> bool {
        self.signed_until
            .iter()
            .skip(revision)
            .all(|until| *until >= self.renew_to)
    }
}

/// What one peer was sent of an emitter's era ([`PartEmitter::catch_up`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SentMark {
    /// The era.
    pub era: u64,
    /// The highest revision of it sent.
    pub revision: u32,
    /// The expiry of the refresh sent with it, if any.
    pub refresh: Option<u32>,
}

/// The origin's emitter for one of its announce streams: the public one
/// (scope 0, [`PartEmitter::new`]) or another scope
/// ([`PartEmitter::for_scope`], slice 11's owner audience). See the module
/// docs.
#[derive(Debug, Default)]
pub struct PartEmitter {
    /// The stream's scope, signed into every part's header and every
    /// entry key it derives (§2, §3).
    scope: u16,
    entity: [u8; 32],
    /// This node's id (derived from `entity`), once anything was synced.
    origin: Option<u64>,
    /// The highest era this process has used.
    era_clock: u64,
    /// The highest announcement version synced; older ones are ignored.
    synced_version: Option<u64>,
    state: Option<EraState>,
    /// The `(era, revision)` last handed to a broadcast.
    broadcast: Option<(u64, u32)>,
    /// Whether the current refresh was handed to a broadcast.
    refresh_broadcast: bool,
    counters: EmitCounters,
}

/// A signer: the Ed25519 signature of a part's signing message.
pub type Signer<'a> = &'a dyn Fn(&[u8]) -> [u8; 64];

impl PartEmitter {
    /// An emitter of the public stream (scope 0) that has emitted nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// An emitter of the stream `scope` that has emitted nothing. The
    /// scope is in every part's signed header, so a part it signs cannot
    /// be taken for another stream's (slice 11: the owner audience's
    /// parts are [`SCOPE_ORG_OWNER`](super::SCOPE_ORG_OWNER), and only ever
    /// travel sealed inside `0x0C04` envelopes).
    pub fn for_scope(scope: u16) -> Self {
        Self {
            scope,
            ..Self::default()
        }
    }

    /// The scope this emitter signs its parts for.
    pub fn scope(&self) -> u16 {
        self.scope
    }

    /// This node's id, once it emitted anything.
    pub fn origin(&self) -> Option<u64> {
        self.origin
    }

    /// The current `(era, revision)`, if an era was started.
    pub fn current(&self) -> Option<(u64, u32)> {
        self.state.as_ref().map(|s| (s.era, s.revision))
    }

    /// The counters.
    pub fn counters(&self) -> EmitCounters {
        self.counters
    }

    /// Bring the emitter up to the announcement numbered `version`, whose
    /// entries are `entries` (the `node` entry first), valid until
    /// `expiry` (unix seconds) for `ttl_secs`. `fence` is the era fence
    /// (a change starts a new era). Announcements not newer than the last
    /// one synced change nothing.
    #[allow(clippy::too_many_arguments)]
    pub fn sync(
        &mut self,
        entity: [u8; 32],
        origin: u64,
        version: u64,
        entries: &[EmitEntry],
        fence: &[u8],
        expiry: u32,
        ttl_secs: u32,
        now_unix_ms: u64,
        sign: Signer<'_>,
    ) -> Result<Emitted, PartError> {
        if self.synced_version.is_some_and(|v| version <= v) && self.state.is_some() {
            return Ok(Emitted::Nothing);
        }
        if self.origin != Some(origin) {
            // Another identity (never in practice): start over.
            self.state = None;
        }
        self.entity = entity;
        self.origin = Some(origin);
        self.synced_version = Some(version);

        let Some(state) = self.state.as_ref() else {
            return self.start_era(entries, fence, expiry, now_unix_ms, sign);
        };
        if state.fence != fence {
            return self.start_era(entries, fence, expiry, now_unix_ms, sign);
        }

        let wanted: BTreeMap<Key, &[u8]> = entries
            .iter()
            .map(|e| ((e.kind, e.id.clone()), e.body.as_slice()))
            .collect();
        let upserts: Vec<&EmitEntry> = entries
            .iter()
            .filter(|e| {
                state
                    .live
                    .get(&(e.kind, e.id.clone()))
                    .is_none_or(|held| held.as_slice() != e.body.as_slice())
            })
            .collect();
        let tombstones: Vec<Key> = state
            .live
            .keys()
            .filter(|key| !wanted.contains_key(*key))
            .cloned()
            .collect();

        if upserts.is_empty() && tombstones.is_empty() {
            return self.refresh(expiry, sign);
        }

        let mut tombstoned_after = state.tombstoned.clone();
        tombstoned_after.extend(tombstones.iter().cloned());
        for e in &upserts {
            tombstoned_after.remove(&(e.kind, e.id.clone()));
        }
        let compact = state.revision >= COMPACT_AFTER_REVISIONS
            || tombstoned_after.len() * COMPACT_TOMBSTONE_DIVISOR > wanted.len();
        if compact {
            return self.start_era(entries, fence, expiry, now_unix_ms, sign);
        }

        let revision = state.revision + 1;
        let era = state.era;
        let refresh_due = state.covered_expiry < expiry.saturating_sub(ttl_secs / 2);
        let mut records: Vec<EntryRecord<'_>> = upserts
            .iter()
            .map(|e| EntryRecord::upsert(e.kind, &e.id, &e.body))
            .collect();
        records.extend(
            tombstones
                .iter()
                .map(|(kind, id)| EntryRecord::tombstone(*kind, id)),
        );
        let parts = self.sign_revision(era, revision, &records, expiry, sign)?;
        let count = parts.len();

        let Some(state) = self.state.as_mut() else {
            return Ok(Emitted::Nothing);
        };
        state.revision = revision;
        state.revisions.push(parts);
        state.signed_until.push(expiry);
        state.live = entries
            .iter()
            .map(|e| ((e.kind, e.id.clone()), e.body.clone()))
            .collect();
        state.tombstoned = tombstoned_after;
        state.refresh = None;
        self.counters.revisions_emitted += 1;
        if refresh_due {
            self.make_refresh(expiry, sign)?;
        }
        Ok(Emitted::Revision {
            revision,
            parts: count,
        })
    }

    fn start_era(
        &mut self,
        entries: &[EmitEntry],
        fence: &[u8],
        expiry: u32,
        now_unix_ms: u64,
        sign: Signer<'_>,
    ) -> Result<Emitted, PartError> {
        let era = self.era_clock.saturating_add(1).max(now_unix_ms);
        let records: Vec<EntryRecord<'_>> = entries
            .iter()
            .map(|e| EntryRecord::upsert(e.kind, &e.id, &e.body))
            .collect();
        let parts = self.sign_revision(era, 0, &records, expiry, sign)?;
        let count = parts.len();
        self.era_clock = era;
        self.state = Some(EraState {
            era,
            revision: 0,
            live: entries
                .iter()
                .map(|e| ((e.kind, e.id.clone()), e.body.clone()))
                .collect(),
            tombstoned: BTreeSet::new(),
            revisions: vec![parts],
            signed_until: vec![expiry],
            renew_to: 0,
            refresh: None,
            covered_expiry: expiry,
            fence: fence.to_vec(),
        });
        self.counters.eras_started += 1;
        Ok(Emitted::Era { era, parts: count })
    }

    fn refresh(&mut self, expiry: u32, sign: Signer<'_>) -> Result<Emitted, PartError> {
        let newer = self
            .state
            .as_ref()
            .is_some_and(|s| expiry > s.covered_expiry);
        if !newer {
            return Ok(Emitted::Nothing);
        }
        self.make_refresh(expiry, sign)?;
        Ok(Emitted::Refresh)
    }

    /// A refresh of the current revision, valid until `expiry`. The era's
    /// held parts are to be renewed to it before they are handed out
    /// ([`Self::renew_held`]).
    fn make_refresh(&mut self, expiry: u32, sign: Signer<'_>) -> Result<(), PartError> {
        let Some(state) = self.state.as_ref() else {
            return Ok(());
        };
        let header = PartHeader {
            hop_count: 0,
            entity_id: self.entity,
            scope: self.scope,
            era: state.era,
            revision: state.revision,
            part_number: 0,
            part_count: state.part_count(),
            expiry,
        };
        let bytes = Bytes::from(encode_refresh_part(&header)?.sign_with(sign));
        self.counters.parts_signed += 1;
        self.counters.refreshes_emitted += 1;
        if let Some(state) = self.state.as_mut() {
            state.refresh = Some((expiry, bytes));
            state.covered_expiry = state.covered_expiry.max(expiry);
            state.renew_to = expiry;
        }
        self.refresh_broadcast = false;
        Ok(())
    }

    /// Re-sign every held part whose expiry is before the latest
    /// refresh's with that refresh's expiry (see the module docs). Call it
    /// before handing out parts of the era; it does nothing until the next
    /// keep-alive. Only the held copies change: nothing is queued for a
    /// broadcast, and no peer's [`SentMark`] moves.
    pub fn renew_held(&mut self, sign: Signer<'_>) -> Result<(), PartError> {
        let Some(state) = self.state.as_mut() else {
            return Ok(());
        };
        let expiry = state.renew_to;
        let mut renewed = 0u64;
        for (parts, until) in state.revisions.iter_mut().zip(&mut state.signed_until) {
            if *until >= expiry {
                continue;
            }
            for part in parts.iter_mut() {
                *part = Bytes::from(renew_part(part, expiry)?.sign_with(sign));
            }
            renewed += parts.len() as u64;
            *until = expiry;
        }
        self.counters.parts_signed += renewed;
        self.counters.parts_renewed += renewed;
        Ok(())
    }

    fn sign_revision(
        &mut self,
        era: u64,
        revision: u32,
        records: &[EntryRecord<'_>],
        expiry: u32,
        sign: Signer<'_>,
    ) -> Result<Vec<Bytes>, PartError> {
        let packed = pack_records(self.scope, records)?;
        let count = u16::try_from(packed.len()).map_err(|_| PartError::PartNumberOutOfRange)?;
        let mut out = Vec::with_capacity(packed.len());
        for (number, payload) in packed.iter().enumerate() {
            let header = PartHeader {
                hop_count: 0,
                entity_id: self.entity,
                scope: self.scope,
                era,
                revision,
                part_number: number as u16,
                part_count: count,
                expiry,
            };
            out.push(Bytes::from(payload.encode(&header)?.sign_with(sign)));
        }
        self.counters.parts_signed += out.len() as u64;
        Ok(out)
    }

    /// Drop the current era: the node announces a set that cannot be
    /// entries, so it has no parts to offer. Nothing is held to send or
    /// to answer `Want`s with; the next [`Self::sync`] starts a new era,
    /// above every era this emitter used.
    pub fn withdraw(&mut self) {
        self.state = None;
        self.broadcast = None;
        self.refresh_broadcast = false;
    }

    /// The parts a broadcast sends now: every revision of the current era
    /// not yet handed to a broadcast (the whole era after an era change),
    /// then the current refresh if it was not. Empty when nothing is new.
    pub fn take_broadcast(&mut self) -> Vec<Bytes> {
        let Some(state) = self.state.as_ref() else {
            return Vec::new();
        };
        let from = match self.broadcast {
            Some((era, revision)) if era == state.era => revision as usize + 1,
            _ => 0,
        };
        let mut out: Vec<Bytes> = state
            .revisions
            .iter()
            .skip(from)
            .flatten()
            .cloned()
            .collect();
        if !self.refresh_broadcast {
            if let Some((_, refresh)) = &state.refresh {
                out.push(refresh.clone());
            }
        }
        self.broadcast = Some((state.era, state.revision));
        self.refresh_broadcast = true;
        out
    }

    /// The parts ONE peer lacks, given what it was sent (`mark`, from the
    /// last call for that peer; `None` for a peer sent nothing yet): the
    /// whole current era when `mark` is of another era, else the
    /// revisions after the one it was sent, then the current refresh if
    /// it is not the one it was sent. Returns the peer's new mark (`None`
    /// while no era is held). Unlike [`Self::take_broadcast`], whose
    /// cursor is shared, a node announcing to its peers one at a time
    /// keeps one mark per peer, so every peer — a new session, a second
    /// anchor — gets the era.
    ///
    /// Run [`Self::renew_held`] first when `mark` is behind
    /// [`Self::current`]: only then are parts of the era handed out.
    pub fn catch_up(&self, mark: Option<SentMark>) -> (Vec<Bytes>, Option<SentMark>) {
        let Some(state) = self.state.as_ref() else {
            return (Vec::new(), None);
        };
        let refresh = state.refresh.as_ref().map(|(expiry, _)| *expiry);
        let from = match mark {
            Some(mark) if mark.era == state.era => mark.revision as usize + 1,
            _ => 0,
        };
        debug_assert!(
            state.renewed_from(from),
            "stale parts handed out: `renew_held` was not run"
        );
        let mut out: Vec<Bytes> = state
            .revisions
            .iter()
            .skip(from)
            .flatten()
            .cloned()
            .collect();
        let sent_refresh = mark.filter(|m| m.era == state.era).and_then(|m| m.refresh);
        if refresh != sent_refresh || from == 0 {
            if let Some((_, bytes)) = &state.refresh {
                out.push(bytes.clone());
            }
        }
        let mark = SentMark {
            era: state.era,
            revision: state.revision,
            refresh,
        };
        (out, Some(mark))
    }

    /// Everything of the current era, for a newly attached direct peer:
    /// every revision's parts in order, then the current refresh. As held:
    /// run [`Self::renew_held`] first.
    pub fn full_era(&self) -> Vec<Bytes> {
        let Some(state) = self.state.as_ref() else {
            return Vec::new();
        };
        debug_assert!(
            state.renewed_from(0),
            "stale parts handed out: `renew_held` was not run"
        );
        let mut out: Vec<Bytes> = state.revisions.iter().flatten().cloned().collect();
        if let Some((_, refresh)) = &state.refresh {
            out.push(refresh.clone());
        }
        out
    }

    /// One part from which a peer learns the current era and revision
    /// (and repairs the rest with `Want`s): the current refresh, else the
    /// first part of the current revision.
    pub fn beacon(&self) -> Option<Bytes> {
        let state = self.state.as_ref()?;
        state
            .refresh
            .as_ref()
            .map(|(_, bytes)| bytes.clone())
            .or_else(|| {
                state
                    .revisions
                    .get(state.revision as usize)
                    .and_then(|parts| parts.first().cloned())
            })
    }

    /// The parts of `want` this node emitted, in order, or what it holds
    /// instead: `Err((held_era, held_revision))`, `(0, 0)` for nothing. As
    /// held: run [`Self::renew_held`] first.
    pub fn lookup(&self, want: &Want) -> Result<Vec<Bytes>, (u64, u32)> {
        let Some(state) = self.state.as_ref() else {
            return Err((0, 0));
        };
        let held = (state.era, state.revision);
        if want.target.scope != self.scope || want.target.era != state.era {
            return Err(held);
        }
        debug_assert!(
            state.renewed_from(0),
            "stale parts handed out: `renew_held` was not run"
        );
        let parts: Vec<Bytes> = state
            .revisions
            .get(want.target.revision as usize)
            .map(|parts| {
                want.ranges
                    .iter()
                    .flat_map(|range| {
                        parts
                            .iter()
                            .enumerate()
                            .filter(move |(i, _)| range.contains(*i as u16))
                            .map(|(_, bytes)| bytes.clone())
                    })
                    .collect()
            })
            .unwrap_or_default();
        if parts.is_empty() {
            return Err(held);
        }
        Ok(parts)
    }
}
