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
//!   unchanged entries unextended. The latest refresh is kept when a
//!   revision follows it, for the peers that were not sent it
//!   ([`PartEmitter::catch_up`]).
//! - **Expiries do not go back within an era.** An announcement that asks
//!   for an earlier expiry than the era has signed already (a shorter TTL)
//!   is signed with that one. A changed entry then lasts as long as the
//!   unchanged ones were promised to, the refreshes resume when they have
//!   something to extend, and no record expires before an older one it
//!   replaces. It sends no part. A new era for the shorter expiry would
//!   cost the whole set at each change between two TTLs, and a node's own
//!   announce and keep-alive may well use two. The shorter TTL takes effect
//!   as the promise already given runs out, or with the next era. No
//!   expiry is signed for more than a day ahead, as receivers hold no part
//!   for longer.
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

// Verus reads `.map(|x| x.clone())` and does not read `.cloned()`.
#![allow(clippy::map_clone)]

use std::collections::{BTreeMap, BTreeSet};

use super::receiver::MAX_TTL_SECS;
use super::{
    encode_refresh_part, pack_records, renew_part, EntryKind, EntryRecord, PartError, PartHeader,
    UnsignedPart, Want,
};
use bytes::Bytes;
#[cfg(verus_only)]
use vstd::prelude::*;

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. What they say and how to check them is in
// `../../proof/README.md`.
#[cfg(verus_only)]
include!("../../proof/src/emit.rs");

/// Revisions an era carries before the next change starts a new era (§6).
#[cfg_attr(verus_only, verus_verify)]
pub const COMPACT_AFTER_REVISIONS: u32 = 64;

/// A new era once tombstones exceed `live / COMPACT_TOMBSTONE_DIVISOR`
/// (a quarter, §6).
#[cfg_attr(verus_only, verus_verify)]
pub const COMPACT_TOMBSTONE_DIVISOR: usize = 4;

/// One entry as the emitter takes it: kind, id and canonical body.
#[cfg_attr(verus_only, verus_verify)]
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

/// What `entries` assert: each key's body, the last one if a key repeats.
#[cfg_attr(verus_only, verus_spec(live =>
    ensures btree_map_inv(&live), bodies(live@) == asserted(entries@), live@.len() == asserted(entries@).len(),
))]
fn live_of(entries: &[EmitEntry]) -> BTreeMap<Key, Vec<u8>> {
    let pairs = entries.iter().map(
        #[cfg_attr(verus_only, verus_spec(r: (Key, Vec<u8>) => ensures r.0 == key_of(*e), r.1@ == e.body@))]
        |e: &EmitEntry| ((e.kind, e.id.clone()), e.body.clone()),
    );
    #[cfg(verus_only)]
    proof_decl! { let ghost all = IteratorSpec::remaining(&pairs); }
    #[cfg(verus_only)]
    proof! { keys_ordered(); broadcast use collected_into_btree_map; }
    let live = pairs.collect();
    #[cfg(verus_only)]
    proof! { pairs_assert(entries@, all, |b: Vec<u8>| b@); assert(bodies(live@).dom() =~= live@.dom()); }
    live
}

/// The records of a revision: the upserts, then a tombstone for each key
/// that is gone.
#[cfg_attr(verus_only, verus_spec(records =>
    requires forall|i: int| 0 <= i < upserts@.len() ==> entry_fits(*#[trigger] upserts@[i]),
    ensures
        forall|i: int| 0 <= i < records@.len() ==> fits((#[trigger] records@[i]).rec()),
        recs(records@) == spelled(changes_of(upserts@, tombstones@)), records@.len() == upserts@.len() + tombstones@.len(),
))]
fn records_of<'a>(upserts: &[&'a EmitEntry], tombstones: &'a [Key]) -> Vec<EntryRecord<'a>> {
    let mut records: Vec<EntryRecord<'_>> = upserts
        .iter()
        .map(
            #[cfg_attr(verus_only, verus_spec(r: EntryRecord =>
                ensures r.kind == e.kind, r.id@ == e.id@, r.body matches Some(b) && b@ == e.body@))]
            |e: &&EmitEntry| EntryRecord::upsert(e.kind, &e.id, &e.body),
        )
        .collect();
    #[cfg(verus_only)]
    proof! { assert(recs(records@) =~= spelled(changes_of(upserts@, tombstones@.take(0)))); }
    records.reserve(tombstones.len());
    #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                it.seq().len() == tombstones@.len(), forall|i: int| 0 <= i < tombstones@.len() ==> *#[trigger] it.seq()[i] == tombstones@[i],
                recs(records@) == spelled(changes_of(upserts@, tombstones@.take(it.index() as int))),
                forall|i: int| 0 <= i < records@.len() ==> fits((#[trigger] records@[i]).rec()),
    ))]
    for key in tombstones {
        #[cfg(verus_only)]
        proof_decl! { let ghost (before, n) = (records@, it.index() as int); }
        #[cfg(verus_only)]
        str_fits(&key.1);
        records.push(EntryRecord::tombstone(key.0, &key.1));
        #[cfg(verus_only)]
        proof! {
            assert(tombstones@.take(n + 1) =~= tombstones@.take(n).push(tombstones@[n]));
            assert(recs(records@) =~= recs(before).push(recs(records@).last()));
            assert(recs(records@) =~= spelled(changes_of(upserts@, tombstones@.take(n + 1))));
        }
    }
    #[cfg(verus_only)]
    proof! { assert(tombstones@.take(tombstones@.len() as int) =~= tombstones@); }
    #[cfg(verus_only)]
    proof! { assert(recs(records@).len() == records@.len()); }
    records
}

/// Sign `parts` again with `expiry`.
#[cfg_attr(verus_only, verus_spec(r =>
    ensures
        says_same(final(parts)@, old(parts)@),
        forall|n: int| 0 <= n < old(parts)@.len() ==> renewed_part(bytes_view(&#[trigger] final(parts)@[n]), bytes_view(&old(parts)@[n]), expiry, r is Ok),
))]
fn renew_parts(parts: &mut [Bytes], expiry: u32, sign: Signer<'_>) -> Result<(), PartError> {
    let mut number = 0;
    #[cfg_attr(verus_only, verus_spec(
            invariant
                number <= parts@.len(), says_same(parts@, old(parts)@),
                forall|n: int| 0 <= n < parts@.len() ==> renewed_part(bytes_view(&#[trigger] parts@[n]), bytes_view(&old(parts)@[n]), expiry, n < number),
            decreases parts@.len() - number,
    ))]
    while number < parts.len() {
        let unsigned_part = renew_part(&parts[number], expiry)?;
        #[cfg(verus_only)]
        proof_decl! { let ghost (was, renewed) = (parts@, unsigned_part.bytes()); }
        parts[number] = signed(unsigned_part, sign);
        #[cfg(verus_only)]
        proof! {
            let (b, old_b) = (bytes_view(&parts@[number as int]), bytes_view(&was[number as int]));
            signed_reads(b, renewed);
            renewed_reads(renewed, old_b);
            assert(parts@ == was.update(number as int, parts@[number as int]));
        }
        number += 1;
    }
    Ok(())
}

/// The part `part`, signed.
#[cfg_attr(verus_only, verus_spec(b =>
    requires part.bytes().len() >= 121,
    ensures signs(bytes_view(&b), part.bytes()),
))]
fn signed(part: UnsignedPart, sign: Signer<'_>) -> Bytes {
    let signature = signature_of(&part, sign);
    let signed = part.with_signature(signature);
    #[cfg(verus_only)]
    proof! { assert(signed@.take(signed@.len() - 64) =~= part.bytes().take(part.bytes().len() - 64)); }
    Bytes::from(signed)
}

/// What `sign` returns for `part`.
#[cfg_attr(verus_only, verifier::external_body)]
#[cfg_attr(verus_only, verus_spec())]
fn signature_of(part: &UnsignedPart, sign: Signer<'_>) -> [u8; 64] {
    #[cfg(verus_only)]
    let sign = sign.0;
    sign(&part.signing_message())
}

/// What one [`PartEmitter::sync`] did.
#[cfg_attr(verus_only, verus_verify)]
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
#[cfg_attr(verus_only, verus_verify)]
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

#[cfg_attr(verus_only, verus_verify)]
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
    /// The latest refresh: `(expiry, bytes)`.
    refresh: Option<(u32, Bytes)>,
    /// The revision `refresh` names: the current one, or an earlier one if
    /// a revision followed. What that revision changed expires no earlier.
    refresh_revision: u32,
    /// The expiry every live entry is extended to at least (the era's
    /// full emission or the latest refresh).
    covered_expiry: u32,
    /// The latest expiry signed in the era. None signed later is before it.
    latest_expiry: u32,
    /// The era fence the era was started under.
    fence: Vec<u8>,
}

#[cfg_attr(verus_only, verus_verify)]
impl EraState {
    #[cfg_attr(verus_only, verus_spec(n =>
        requires self.sized(),
        ensures n == self.revisions@[self.revision as int]@.len(),
    ))]
    fn part_count(&self) -> u16 {
        self.revisions
            .get(self.revision as usize)
            .map_or(
                0,
                #[cfg_attr(verus_only, verus_spec(n: u16 => requires parts@.len() <= u16::MAX, ensures n == parts@.len()))]
                |parts: &Vec<Bytes>| parts.len() as u16,
            )
    }

    /// Whether the era asserts `e`, with the body it has.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires btree_map_inv(&self.live),
        ensures r == held_in(bodies(self.live@), *e),
    ))]
    fn asserts(&self, e: &EmitEntry) -> bool {
        #[cfg(verus_only)]
        proof! { keys_ordered(); }
        match self.live.get(&(e.kind, e.id.clone())) {
            Some(held) => {
                let same = held.as_slice() == e.body.as_slice();
                #[cfg(verus_only)]
                proof! { if same { assert(held@ =~= e.body@); } }
                same
            }
            None => false,
        }
    }

    /// What turns the live set into `entries`: the entries that are new or
    /// have another body, and the keys that are gone. And how many keys
    /// `entries` have.
    #[cfg_attr(verus_only, verifier::spinoff_prover)]
    #[cfg_attr(verus_only, verifier::rlimit(40))]
    #[cfg_attr(verus_only, verus_spec(r =>
        requires btree_map_inv(&self.live),
        ensures is_diff(entries@, bodies(self.live@), r.0@, r.1@), r.2 == asserted(entries@).len(),
    ))]
    fn changes<'a>(&self, entries: &'a [EmitEntry]) -> (Vec<&'a EmitEntry>, Vec<Key>, usize) {
        #[cfg(verus_only)]
        proof_decl! { let ghost live = bodies(self.live@); }
        #[cfg(verus_only)]
        proof! { keys_ordered(); broadcast use collected_into_btree_map; }
        let pairs = entries.iter().map(
            #[cfg_attr(verus_only, verus_spec(r: (Key, &[u8]) => ensures r.0 == key_of(*e), r.1@ == e.body@))]
            |e: &EmitEntry| ((e.kind, e.id.clone()), e.body.as_slice()),
        );
        #[cfg(verus_only)]
        proof_decl! { let ghost all_pairs = IteratorSpec::remaining(&pairs); }
        let wanted: BTreeMap<Key, &[u8]> = pairs.collect();
        let changed = entries.iter().filter(
            #[cfg_attr(verus_only, verus_spec(r: bool =>
                requires btree_map_inv(&self.live),
                ensures r == !held_in(bodies(self.live@), **e),
            ))]
            |e: &&EmitEntry| !self.asserts(e),
        );
        #[cfg(verus_only)]
        proof_decl! { let ghost changed_keep = filter_keep(changed); }
        let upserts: Vec<&EmitEntry> = changed.collect();
        let keys = self.live.keys();
        #[cfg(verus_only)]
        proof_decl! { let ghost all_keys = IteratorSpec::remaining(&keys); }
        let gone = keys.filter(
            #[cfg_attr(verus_only, verus_spec(r: bool =>
                requires btree_map_inv(&wanted), keys_ok(),
                ensures r == !wanted@.contains_key(**key),
            ))]
            |key: &&Key| !wanted.contains_key(*key),
        );
        #[cfg(verus_only)]
        proof_decl! { let ghost (gone_keep, gone_keys) = (filter_keep(gone), IteratorSpec::remaining(&gone)); }
        let tombstones: Vec<Key> = gone
            .map(
                #[cfg_attr(verus_only, verus_spec(r: Key => ensures r == *key))]
                |key: &Key| (key.0, key.1.clone()),
            )
            .collect();

        #[cfg(verus_only)]
        proof! {
            pairs_assert(entries@, all_pairs, |b: &[u8]| b@);
            assert(wanted@.dom() =~= asserted(entries@).dom());
            assert(live.dom() =~= self.live@.dom());
            upserts_are(entries@, live, changed_keep, upserts@);
            assert forall|i: int| 0 <= i < gone_keys.len() implies !wanted@.contains_key(*#[trigger] gone_keys[i]) by { assert(tombstones@[i] == *gone_keys[i]); }
            removals_are(self.live@.dom(), asserted(entries@).dom(), all_keys, gone_keep, gone_keys, tombstones@);
            assert(is_diff(entries@, live, upserts@, tombstones@));
        }
        (upserts, tombstones, wanted.len())
    }

    /// The keys tombstoned in this era once `tombstones` are gone and
    /// `upserts` are asserted.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires btree_set_inv(&self.tombstoned),
        ensures btree_set_inv(&r), r@.len() <= self.tombstoned@.len() + tombstones@.len(),
    ))]
    fn tombstoned_after(&self, upserts: &[&EmitEntry], tombstones: &[Key]) -> BTreeSet<Key> {
        #[cfg(verus_only)]
        proof! { keys_ordered(); }
        let mut tombstoned_after = self.tombstoned.clone();
        #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    keys_ok(), btree_set_inv(&tombstoned_after), tombstoned_after@.len() <= self.tombstoned@.len() + it.index(), it.seq().len() == tombstones@.len(),
        ))]
        for key in tombstones {
            tombstoned_after.insert((key.0, key.1.clone()));
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost added = tombstoned_after@.len(); }
        #[cfg_attr(verus_only, verus_spec(
                invariant keys_ok(), btree_set_inv(&tombstoned_after), tombstoned_after@.len() <= added,
        ))]
        for e in upserts {
            tombstoned_after.remove(&(e.kind, e.id.clone()));
        }
        tombstoned_after
    }

    /// The held parts of every revision from `from` on, in order.
    #[cfg_attr(verus_only, verus_spec(out =>
        ensures views(out@) == flat(from_on(self.revisions@, from as int)),
    ))]
    fn parts_from(&self, from: usize) -> Vec<Bytes> {
        let mut out = Vec::new();
        #[cfg(verus_only)]
        proof_decl! { let ghost all = from_on(self.revisions@, from as int); }
        #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    it.seq().len() == all.len(), forall|i: int| 0 <= i < all.len() ==> *#[trigger] it.seq()[i] == all[i],
                    views(out@) == flat(all.take(it.index() as int)),
        ))]
        for parts in self.revisions.iter().skip(from) {
            #[cfg(verus_only)]
            proof_decl! { let ghost (before, n) = (out@, it.index() as int); }
            out.extend_from_slice(parts);
            #[cfg(verus_only)]
            proof! {
                assert(all.take(n + 1).drop_last() =~= all.take(n));
                assert(views(out@) =~= views(before) + views(parts@)) by { copied(); }
            }
        }
        #[cfg(verus_only)]
        proof! { assert(all.take(all.len() as int) =~= all); }
        out
    }

    /// Whether the held parts of every revision from `revision` on are
    /// signed until the latest refresh's expiry at least.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.sized(),
        ensures r == self.renewed(revision as int),
    ))]
    fn renewed_from(&self, revision: usize) -> bool {
        let mut from = self.signed_until.iter().skip(revision);
        #[cfg(verus_only)]
        proof! {
            let all = IteratorSpec::remaining(&from);
            assert forall|r: int| revision <= r < self.signed_until@.len() implies *all[r - revision] == #[trigger] self.signed_until@[r] by {}
        }
        from.all(
            #[cfg_attr(verus_only, verus_spec(r: bool => ensures r == (*until >= self.renew_to)))]
            |until: &u32| *until >= self.renew_to,
        )
    }
}

/// What one peer was sent of an emitter's era ([`PartEmitter::catch_up`]).
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SentMark {
    /// The era.
    pub era: u64,
    /// The highest revision of it sent.
    pub revision: u32,
    /// The expiry of the latest refresh when it was sent, if any: all the
    /// peer has of the era lasts until then.
    pub refresh: Option<u32>,
}

/// The origin's emitter for one of its announce streams: the public one
/// (scope 0, [`PartEmitter::new`]) or another scope
/// ([`PartEmitter::for_scope`], slice 11's owner audience). See the module
/// docs.
#[cfg_attr(verus_only, verus_verify)]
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
#[cfg(not(verus_only))]
pub type Signer<'a> = &'a dyn Fn(&[u8]) -> [u8; 64];
/// To the proof a signer is anything: nothing is known of what it returns.
#[cfg(verus_only)]
#[verifier::external]
#[derive(Clone, Copy)]
pub struct Signer<'a>(&'a dyn Fn(&[u8]) -> [u8; 64]);

#[cfg_attr(verus_only, verus_verify)]
impl PartEmitter {
    /// An emitter of the public stream (scope 0) that has emitted nothing.
    #[cfg_attr(verus_only, verus_spec(e => ensures e.wf(), e.unused(0)))]
    pub fn new() -> Self {
        Self::for_scope(0)
    }

    /// An emitter of the stream `scope` that has emitted nothing. The
    /// scope is in every part's signed header, so a part it signs cannot
    /// be taken for another stream's (slice 11: the owner audience's
    /// parts are [`SCOPE_ORG_OWNER`](super::SCOPE_ORG_OWNER), and only ever
    /// travel sealed inside `0x0C04` envelopes).
    #[cfg_attr(verus_only, verus_spec(e => ensures e.wf(), e.unused(scope)))]
    pub fn for_scope(scope: u16) -> Self {
        Self {
            scope,
            entity: [0; 32],
            origin: None,
            era_clock: 0,
            synced_version: None,
            state: None,
            broadcast: None,
            refresh_broadcast: false,
            counters: EmitCounters {
                parts_signed: 0,
                eras_started: 0,
                revisions_emitted: 0,
                refreshes_emitted: 0,
                parts_renewed: 0,
            },
        }
    }

    /// The scope this emitter signs its parts for.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.stream()))]
    pub fn scope(&self) -> u16 {
        self.scope
    }

    /// This node's id, once it emitted anything.
    #[cfg_attr(verus_only, verus_spec())]
    pub fn origin(&self) -> Option<u64> {
        self.origin
    }

    /// The current `(era, revision)`, if an era was started.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.at()))]
    pub fn current(&self) -> Option<(u64, u32)> {
        self.state.as_ref().map(
            #[cfg_attr(verus_only, verus_spec(r: (u64, u32) => ensures r == (s.era, s.revision)))]
            |s: &EraState| (s.era, s.revision),
        )
    }

    /// The counters.
    #[cfg_attr(verus_only, verus_spec())]
    pub fn counters(&self) -> EmitCounters {
        self.counters
    }

    /// Bring the emitter up to the announcement numbered `version`, whose
    /// entries are `entries` (the `node` entry first), valid until
    /// `expiry` (unix seconds) for `ttl_secs`. `fence` is the era fence
    /// (a change starts a new era). Announcements not newer than the last
    /// one synced change nothing, unless no era is held. An `expiry` before
    /// the latest one signed in the era counts as that one, and one more than
    /// a day ahead as a day (see the module docs).
    ///
    /// THEOREM. If this succeeds for an announcement it takes up, the emitter
    /// asserts exactly the set `entries`. Either that is the set it asserted
    /// before, under the same era and revision; or it is the next revision of
    /// the era, whose records turn the old set into the new one if no key
    /// repeats in `entries`; or it is a new era, above every era used before,
    /// whose records are all of `entries`. This does not panic or overflow if
    /// the highest era used is not `u64::MAX`, no counter is within 2^23 of
    /// `u64::MAX`, and five times the number of entries, and the length of
    /// each as a record, fit a `usize`.
    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(verus_only, verifier::spinoff_prover)]
    #[cfg_attr(verus_only, verifier::rlimit(80))]
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).wf(), old(self).has_room(), room_for(entries@),
        ensures
            final(self).wf(), final(self).follows(*old(self)), final(self).used(*old(self), now_unix_ms),
            final(self).did(*old(self), r, entries@, version),
    ))]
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
        if self.synced_version.is_some_and(
            #[cfg_attr(verus_only, verus_spec(r: bool => ensures r == (version <= v)))]
            |v: u64| version <= v,
        ) && self.state.is_some()
        {
            return Ok(Emitted::Nothing);
        }
        if self.origin != Some(origin) {
            // Another identity (never in practice): start over.
            self.state = None;
        }
        self.entity = entity;
        self.origin = Some(origin);
        self.synced_version = Some(version);
        let longest = (now_unix_ms / 1000).saturating_add(u64::from(MAX_TTL_SECS));
        let expiry = u64::from(expiry).min(longest) as u32;

        let Some(state) = self.state.as_ref() else {
            return self.start_era(entries, fence, expiry, now_unix_ms, sign);
        };
        if state.fence.as_slice() != fence {
            return self.start_era(entries, fence, expiry, now_unix_ms, sign);
        }

        #[cfg(verus_only)]
        proof_decl! { let ghost live = bodies(state.live@); }
        let (upserts, tombstones, wanted) = state.changes(entries);
        #[cfg(verus_only)]
        proof! {
            keys_ordered();
            diff_patches(entries@, live, upserts@, tombstones@);
            asserted_from(entries@);
            assert(live.dom() =~= state.live@.dom());
        }
        if upserts.is_empty() && tombstones.is_empty() {
            return self.refresh(expiry, sign);
        }

        let tombstoned_after = state.tombstoned_after(&upserts, &tombstones);
        let compact = state.revision >= COMPACT_AFTER_REVISIONS
            || tombstoned_after.len() * COMPACT_TOMBSTONE_DIVISOR > wanted;
        if compact {
            return self.start_era(entries, fence, expiry, now_unix_ms, sign);
        }

        let revision = state.revision + 1;
        let era = state.era;
        let refresh_due = state.covered_expiry < expiry.saturating_sub(ttl_secs / 2);
        let signed_until = expiry.max(state.latest_expiry);
        let records = records_of(&upserts, &tombstones);
        let parts = self.sign_revision(era, revision, &records, signed_until, sign)?;
        let count = parts.len();

        let Some(state) = self.state.as_mut() else {
            return Ok(Emitted::Nothing);
        };
        state.revision = revision;
        state.revisions.push(parts);
        state.signed_until.push(signed_until);
        state.live = live_of(entries);
        state.tombstoned = tombstoned_after;
        state.latest_expiry = signed_until;
        #[cfg(verus_only)]
        proof! {
            let was = old(self).state->0;
            assert(state.revisions@.len() == revision + 1);
            assert forall|r: int| 0 <= r <= revision implies is_revision((#[trigger] state.revisions@[r])@, old(self).scope, era, r as u32, state.signed_until@[r]) by {
                if r < revision { assert(state.revisions@[r] == was.revisions@[r]); }
            }
            assert(state.sized());
            assert(state.wf(old(self).scope));
            assert(state.grew_from(was));
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost revised = *state; }
        self.counters.revisions_emitted += 1;
        if refresh_due {
            let refreshed = self.make_refresh(expiry, sign);
            #[cfg(verus_only)]
            proof! { self.state->0.grew_on(revised, old(self).state->0); }
            refreshed?;
        }
        #[cfg(verus_only)]
        proof! {
            let changes = changes_of(upserts@, tombstones@);
            assert(old(self).asserting() == Some(live));
            assert(carries(self.state->0.revisions@[revision as int]@, self.scope, spelled(changes)));
            if distinct(entries@) { assert(patched(old(self).asserting()->0, changes) == asserted(entries@)); }
        }
        Ok(Emitted::Revision {
            revision,
            parts: count,
        })
    }

    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).wf(), old(self).has_room(), room_for(entries@),
        ensures
            final(self).wf(), final(self).follows(*old(self)), final(self).used(*old(self), now_unix_ms),
            r is Ok ==> final(self).began(*old(self), r->Ok_0, entries@),
            r is Err ==> final(self).state == old(self).state,
            final(self).synced_version == old(self).synced_version,
    ))]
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
            .map(
                #[cfg_attr(verus_only, verus_spec(r: EntryRecord =>
                    ensures r.kind == e.kind, r.id@ == e.id@, r.body matches Some(b) && b@ == e.body@))]
                |e: &EmitEntry| EntryRecord::upsert(e.kind, &e.id, &e.body),
            )
            .collect();
        #[cfg(verus_only)]
        proof! { assert(recs(records@) =~= spelled(upserts_of(entries@))); asserted_from(entries@); }
        let parts = self.sign_revision(era, 0, &records, expiry, sign)?;
        let count = parts.len();
        self.era_clock = era;
        self.state = Some(EraState {
            era,
            revision: 0,
            live: live_of(entries),
            tombstoned: BTreeSet::new(),
            revisions: vec![parts],
            signed_until: vec![expiry],
            renew_to: 0,
            refresh: None,
            refresh_revision: 0,
            covered_expiry: expiry,
            latest_expiry: expiry,
            fence: fence.to_vec(),
        });
        self.counters.eras_started += 1;
        Ok(Emitted::Era { era, parts: count })
    }

    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).wf(), old(self).counts_fit(),
        ensures
            final(self).wf(), final(self).only_refreshed(*old(self)),
            r is Ok ==> r->Ok_0 is Refresh || r->Ok_0 is Nothing,
    ))]
    fn refresh(&mut self, expiry: u32, sign: Signer<'_>) -> Result<Emitted, PartError> {
        let newer = self.state.as_ref().is_some_and(
            #[cfg_attr(verus_only, verus_spec(r: bool => ensures r == (expiry > s.covered_expiry)))]
            |s: &EraState| expiry > s.covered_expiry,
        );
        if !newer {
            return Ok(Emitted::Nothing);
        }
        self.make_refresh(expiry, sign)?;
        Ok(Emitted::Refresh)
    }

    /// A refresh of the current revision, valid until `expiry`, or until the
    /// latest expiry signed in the era if that is later. The era's
    /// held parts are to be renewed to it before they are handed out
    /// ([`Self::renew_held`]).
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).wf(), old(self).counters.parts_signed < u64::MAX, old(self).counters.refreshes_emitted < u64::MAX,
            old(self).state matches Some(s) ==> expiry > s.covered_expiry,
        ensures final(self).wf(), final(self).only_refreshed(*old(self)),
    ))]
    fn make_refresh(&mut self, expiry: u32, sign: Signer<'_>) -> Result<(), PartError> {
        let Some(state) = self.state.as_ref() else {
            return Ok(());
        };
        let expiry = expiry.max(state.latest_expiry);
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
        let unsigned_part = encode_refresh_part(&header)?;
        #[cfg(verus_only)]
        proof_decl! { let ghost u = unsigned_part.bytes(); }
        #[cfg(verus_only)]
        proof! { part_framed(u, header, Carried::Refresh); }
        let bytes = signed(unsigned_part, sign);
        #[cfg(verus_only)]
        proof! { framed_reads(u, header, 2, Seq::empty()); signed_reads(bytes_view(&bytes), u); }
        self.counters.parts_signed += 1;
        self.counters.refreshes_emitted += 1;
        if let Some(state) = self.state.as_mut() {
            state.refresh = Some((expiry, bytes));
            state.refresh_revision = state.revision;
            state.covered_expiry = expiry;
            state.renew_to = expiry;
            state.latest_expiry = expiry;
        }
        self.refresh_broadcast = false;
        Ok(())
    }

    /// Re-sign every held part whose expiry is before the latest
    /// refresh's with that refresh's expiry (see the module docs). Call it
    /// before handing out parts of the era; it does nothing until the next
    /// keep-alive. Only the held copies change: nothing is queued for a
    /// broadcast, and no peer's [`SentMark`] moves.
    ///
    /// THEOREM. If this succeeds, every held part expires no earlier than the
    /// latest refresh. Whether or not it does, the held parts say what they
    /// said but for their expiries, and the era and revision stay.
    #[cfg_attr(verus_only, verifier::loop_isolation(false))]
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).wf(), old(self).counts_fit(),
        ensures
            final(self).wf(), final(self).follows(*old(self)), final(self).used(*old(self), 0), final(self).at() == old(self).at(),
            final(self).same_sent(*old(self)),
            r is Ok ==> final(self).ready(None),
    ))]
    pub fn renew_held(&mut self, sign: Signer<'_>) -> Result<(), PartError> {
        let Some(state) = self.state.as_mut() else {
            return Ok(());
        };
        let expiry = state.renew_to;
        let mut renewed = 0u64;
        #[cfg(verus_only)]
        proof_decl! { let ghost was = *state; }
        let mut revision = 0;
        #[cfg_attr(verus_only, verus_spec(
                invariant
                    was.wf(old(self).scope), state.wf(old(self).scope), state.grew_from(was),
                    *state == (EraState { revisions: state.revisions, signed_until: state.signed_until, ..was }),
                    expiry == state.renew_to, revision <= state.revisions@.len(), renewed <= revision * 65535,
                    forall|r: int| 0 <= r < revision ==> #[trigger] state.signed_until@[r] >= expiry,
                decreases state.revisions@.len() - revision,
        ))]
        while revision < state.revisions.len() {
            if state.signed_until[revision] < expiry {
                #[cfg(verus_only)]
                proof_decl! { let ghost before = *state; }
                let signed_again = renew_parts(&mut state.revisions[revision], expiry, sign);
                #[cfg(verus_only)]
                proof! { state.renewed_wf(before, was, old(self).scope, revision as int, expiry, signed_again is Ok); }
                signed_again?;
                renewed += state.revisions[revision].len() as u64;
                state.signed_until[revision] = expiry;
            }
            revision += 1;
        }
        self.counters.parts_signed += renewed;
        self.counters.parts_renewed += renewed;
        Ok(())
    }

    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).counters.parts_signed + step() <= u64::MAX, forall|i: int| 0 <= i < records@.len() ==> fits((#[trigger] records@[i]).rec()),
        ensures
            *final(self) == (PartEmitter { counters: EmitCounters { parts_signed: final(self).counters.parts_signed, ..old(self).counters }, ..*old(self) }),
            old(self).counters.parts_signed <= final(self).counters.parts_signed <= old(self).counters.parts_signed + u16::MAX,
            r matches Ok(parts) ==> parts@.len() <= u16::MAX && (records@.len() > 0 ==> parts@.len() > 0)
                && is_revision(parts@, old(self).scope, era, revision, expiry) && none_after(parts@, expiry) && carries(parts@, old(self).scope, recs(records@)),
    ))]
    fn sign_revision(
        &mut self,
        era: u64,
        revision: u32,
        records: &[EntryRecord<'_>],
        expiry: u32,
        sign: Signer<'_>,
    ) -> Result<Vec<Bytes>, PartError> {
        let packed = pack_records(self.scope, records)?;
        let count = u16::try_from(packed.len()).map_err(|_e| PartError::PartNumberOutOfRange)?;
        let mut out = Vec::with_capacity(packed.len());
        #[cfg_attr(verus_only, verus_spec(it =>
                invariant
                    *self == *old(self), count == packed@.len(), it.seq().len() == packed@.len(),
                    forall|i: int| 0 <= i < packed@.len() ==> #[trigger] it.seq()[i] == (i as usize, &packed@[i]),
                    out@.len() == it.index(), none_after(out@, expiry),
                    forall|n: int| 0 <= n < out@.len() ==> is_part(bytes_view(&#[trigger] out@[n]), self.scope, era, revision, n, count as int, expiry)
                        && body_of(bytes_view(&out@[n])) == packed@[n].laid().1 && (bytes_view(&out@[n])[2] == 1) == packed@[n].laid().0,
        ))]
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
            let unsigned_part = payload.encode(&header)?;
            #[cfg(verus_only)]
            proof_decl! { let ghost u = unsigned_part.bytes(); }
            out.push(signed(unsigned_part, sign));
            #[cfg(verus_only)]
            proof! {
                framed_reads(u, header, if payload.laid().0 { 1 } else { 0 }, payload.laid().1);
                signed_reads(bytes_view(&out@.last()), u);
            }
        }
        #[cfg(verus_only)]
        proof! {
            let laid = packing(self.scope, recs(records@));
            assert forall|n: int| 0 <= n < out@.len() implies laid[n] == (#[trigger] packed@[n]).laid() by {}
            assert(carries(out@, self.scope, recs(records@)));
        }
        self.counters.parts_signed += out.len() as u64;
        Ok(out)
    }

    /// Drop the current era: the node announces a set that cannot be
    /// entries, so it has no parts to offer. Nothing is held to send or
    /// to answer `Want`s with; the next [`Self::sync`] starts a new era,
    /// above every era this emitter used.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).follows(*old(self)), final(self).used(*old(self), 0), final(self).at() is None,
    ))]
    pub fn withdraw(&mut self) {
        self.state = None;
        self.broadcast = None;
        self.refresh_broadcast = false;
    }

    /// The parts a broadcast sends now: every revision of the current era
    /// not yet handed to a broadcast (the whole era after an era change),
    /// then the latest refresh if it was not. Empty when nothing is new.
    #[cfg_attr(verus_only, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).follows(*old(self)), final(self).used(*old(self), 0), final(self).at() == old(self).at(),
            final(self).gives(views(out@)), final(self).broadcasts(*old(self), views(out@)),
    ))]
    pub fn take_broadcast(&mut self) -> Vec<Bytes> {
        let Some(state) = self.state.as_ref() else {
            let none = Vec::new();
            #[cfg(verus_only)]
            proof! { assert(views(none@) =~= Seq::empty()); }
            return none;
        };
        #[cfg(verus_only)]
        proof! { state.vouches_all(self.scope); }
        let from = match self.broadcast {
            Some((era, revision)) if era == state.era => revision as usize + 1,
            _ => 0,
        };
        let mut out = state.parts_from(from);
        if !self.refresh_broadcast {
            if let Some((_, refresh)) = &state.refresh {
                out.push(refresh.clone());
            }
        }
        #[cfg(verus_only)]
        proof! {
            assert(views(out@) =~= flat(from_on(state.revisions@, from as int))
                + if !old(self).refresh_broadcast && state.refresh is Some { seq![bytes_view(&(state.refresh->0).1)] } else { Seq::empty() });
        }
        self.broadcast = Some((state.era, state.revision));
        self.refresh_broadcast = true;
        out
    }

    /// The parts ONE peer lacks, given what it was sent (`mark`, from the
    /// last call for that peer; `None` for a peer sent nothing yet): the
    /// whole current era when `mark` is of another era, else the
    /// revisions after the one it was sent, then the latest refresh if
    /// it is not the one it was sent, also when a revision followed that
    /// refresh: the entries that revision did not change need it. (A peer
    /// given the whole era needs a refresh of an earlier revision for
    /// nothing: its parts are renewed.) Returns the peer's new mark (`None`
    /// while no era is held). Unlike [`Self::take_broadcast`], whose
    /// cursor is shared, a node announcing to its peers one at a time
    /// keeps one mark per peer, so every peer — a new session, a second
    /// anchor — gets the era.
    ///
    /// Run [`Self::renew_held`] first when `mark` is behind
    /// [`Self::current`]: only then are parts of the era handed out.
    ///
    /// THEOREM. The parts are all of every revision after the mark's if the
    /// mark is of the held era, and all of the era otherwise; then the refresh
    /// held, unless the mark names its expiry, or all of the era was given and
    /// the refresh is of an earlier revision. None expires before the latest
    /// refresh, if `renew_held` succeeded since that refresh or the mark is not
    /// behind. This does not panic for a mark below revision `u32::MAX`.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.wf(), self.ready(mark), mark matches Some(m) ==> m.revision < u32::MAX,
        ensures self.caught_up(mark, views(r.0@), r.1), self.gives(views(r.0@)), self.lasting(views(r.0@)),
    ))]
    pub fn catch_up(&self, mark: Option<SentMark>) -> (Vec<Bytes>, Option<SentMark>) {
        let Some(state) = self.state.as_ref() else {
            let none = Vec::new();
            #[cfg(verus_only)]
            proof! { assert(views(none@) =~= Seq::empty()); }
            return (none, None);
        };
        #[cfg(verus_only)]
        proof! { state.vouches_all(self.scope); }
        let refresh = state.refresh.as_ref().map(
            #[cfg_attr(verus_only, verus_spec(expiry: u32 => ensures expiry == r.0))]
            |r: &(u32, Bytes)| r.0,
        );
        let from = match mark {
            Some(mark) if mark.era == state.era => mark.revision as usize + 1,
            _ => 0,
        };
        debug_assert!(
            state.renewed_from(from),
            "stale parts handed out: `renew_held` was not run"
        );
        let mut out = state.parts_from(from);
        let sent_refresh = match mark {
            Some(mark) if mark.era == state.era => mark.refresh,
            _ => None,
        };
        let lacks_refresh = if from == 0 {
            state.refresh_revision == state.revision
        } else {
            refresh != sent_refresh
        };
        if lacks_refresh {
            if let Some((_, bytes)) = &state.refresh {
                out.push(bytes.clone());
            }
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost sent = mark; }
        let mark = SentMark {
            era: state.era,
            revision: state.revision,
            refresh,
        };
        #[cfg(verus_only)]
        proof! { assert(views(out@) =~= state.lacking(sent)); }
        (out, Some(mark))
    }

    /// Everything of the current era, for a newly attached direct peer:
    /// every revision's parts in order, then the current revision's refresh,
    /// if there is one. As held:
    /// run [`Self::renew_held`] first.
    #[cfg_attr(verus_only, verus_spec(out =>
        requires self.wf(), self.ready(None),
        ensures self.caught_up(None, views(out@), self.mark()), self.gives(views(out@)), self.lasting(views(out@)),
    ))]
    pub fn full_era(&self) -> Vec<Bytes> {
        let Some(state) = self.state.as_ref() else {
            let none = Vec::new();
            #[cfg(verus_only)]
            proof! { assert(views(none@) =~= Seq::empty()); }
            return none;
        };
        debug_assert!(
            state.renewed_from(0),
            "stale parts handed out: `renew_held` was not run"
        );
        #[cfg(verus_only)]
        proof! { state.vouches_all(self.scope); }
        let mut out = state.parts_from(0);
        if state.refresh_revision == state.revision {
            if let Some((_, refresh)) = &state.refresh {
                out.push(refresh.clone());
            }
        }
        #[cfg(verus_only)]
        proof! { assert(views(out@) =~= state.lacking(None)); }
        out
    }

    /// One part from which a peer learns the current era and revision
    /// (and repairs the rest with `Want`s): the current revision's refresh,
    /// else the first part of the current revision.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.wf(),
        ensures r matches Some(b) ==> self.gives(seq![bytes_view(&b)]) && self.at() == Some((slot(bytes_view(&b)).era, slot(bytes_view(&b)).revision)),
    ))]
    pub fn beacon(&self) -> Option<Bytes> {
        let state = self.state.as_ref()?;
        if state.refresh_revision == state.revision {
            if let Some((_, refresh)) = &state.refresh {
                return Some(refresh.clone());
            }
        }
        let parts = state.revisions.get(state.revision as usize)?;
        Some(parts.first()?.clone())
    }

    /// The parts of `want` this node emitted, in order, or what it holds
    /// instead: `Err((held_era, held_revision))`, `(0, 0)` for nothing. As
    /// held: run [`Self::renew_held`] first.
    ///
    /// THEOREM. After `renew_held` succeeded this does not panic, for any
    /// `Want`. Every part in the answer is of the scope, era and revision asked
    /// for and has a number asked for; every held part that is asked for is in
    /// it; and it is refused only if none is held. The origin named in the
    /// `Want` is not looked at.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.wf(), self.ready(None),
        ensures self.answers(*want, r), r matches Ok(parts) ==> self.gives(views(parts@)) && self.lasting(views(parts@)),
    ))]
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
        let mut parts: Vec<Bytes> = Vec::new();
        #[cfg(verus_only)]
        proof! { state.vouches_all(self.scope); }
        if let Some(of_revision) = state.revisions.get(want.target.revision as usize) {
            #[cfg_attr(verus_only, verus_spec(it =>
                    invariant
                        it.seq().len() == want.ranges@.len(), forall|i: int| 0 <= i < want.ranges@.len() ==> *#[trigger] it.seq()[i] == want.ranges@[i],
                        of_revision@.len() <= u16::MAX, picked(of_revision@, parts@, |n: int| wanted(want.ranges@.take(it.index() as int), n)),
            ))]
            for range in &want.ranges {
                #[cfg(verus_only)]
                proof_decl! { let ghost (earlier, now) = (want.ranges@.take(it.index() as int), want.ranges@.take(it.index() + 1)); }
                #[cfg(verus_only)]
                proof! {
                    wanted_next(want.ranges@, it.index() as int);
                    picked_same(of_revision@, parts@, |n: int| wanted(earlier, n), |n: int| wanted(earlier, n) || (range.first <= n <= range.last && n < 0));
                }
                #[cfg_attr(verus_only, verus_spec(nth =>
                        invariant
                            nth.seq().len() == of_revision@.len(), forall|i: int| 0 <= i < of_revision@.len() ==> #[trigger] nth.seq()[i] == (i as usize, &of_revision@[i]),
                            of_revision@.len() <= u16::MAX,
                            picked(of_revision@, parts@, |n: int| wanted(earlier, n) || (range.first <= n <= range.last && n < nth.index())),
                ))]
                for (number, bytes) in of_revision.iter().enumerate() {
                    #[cfg(verus_only)]
                    proof_decl! { let ghost before = parts@; }
                    if range.contains(number as u16) {
                        parts.push(bytes.clone());
                    }
                    #[cfg(verus_only)]
                    proof! {
                        assert(number < of_revision@.len());
                        if range.first <= number <= range.last { assert(parts@.drop_last() =~= before); }
                        picked_next(of_revision@, before, parts@, |n: int| wanted(earlier, n) || (range.first <= n <= range.last && n < number),
                            |n: int| wanted(earlier, n) || (range.first <= n <= range.last && n < number + 1), number as int, range.first <= number <= range.last);
                    }
                }
                #[cfg(verus_only)]
                proof! {
                    picked_same(of_revision@, parts@, |n: int| wanted(earlier, n) || (range.first <= n <= range.last && n < of_revision@.len()), |n: int| wanted(now, n));
                }
            }
        }
        #[cfg(verus_only)]
        proof! { assert(want.ranges@.take(want.ranges@.len() as int) =~= want.ranges@); self.picked_answers(*want, parts); }
        if parts.is_empty() {
            return Err(held);
        }
        Ok(parts)
    }
}
