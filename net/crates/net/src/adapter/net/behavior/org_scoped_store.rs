//! OA-3 §3.3 — the consumer-side scoped-discovery store: where verified,
//! decrypted scoped capabilities live and are queried.
//!
//! # Why a separate store (design note)
//!
//! The plan sketches scoped capabilities as entries "in the fold, under
//! `Owner{…}` / `Grant{…}`". This implementation instead keeps them in a store
//! STRUCTURALLY SEPARATE from the plaintext [`CapabilityFold`](super::fold::CapabilityFold), so the mutual
//! invisibility the plan requires (Owner ↔ Grant ↔ Public all invisible to one
//! another and to unscoped queries) is a property of the DATA STRUCTURE rather
//! than of every existing fold query remembering to filter a scope dimension. A
//! confidentiality leak would otherwise be one forgotten `WHERE scope = public`
//! away; here an unscoped query physically cannot reach a scoped entry because
//! it queries a different structure.
//!
//! The way in is the SCOPE-FILTERED query surface of this module, and nothing
//! else. It has grown past the original pair, so it is described by its property
//! rather than enumerated (review-pass-3 §20g — the enumeration had gone stale
//! and a stale enumeration of a security boundary is worse than none): every
//! reader — [`ScopedDiscoveryStore::find_capabilities_for_grant`],
//! [`ScopedDiscoveryStore::find_owner_private_capabilities`],
//! [`ScopedDiscoveryState::find_owner_private_providers`] and
//! `ScopedDiscoveryState::find_scope_exact_private_providers` — filters on the
//! audience scope BEFORE returning anything, so no surface here can hand a
//! caller an entry from a scope it did not name. Anything added later must keep
//! that property; it is the whole of the partition.
//!
//! Entries arrive already verified and decrypted from the OA3-3 ingest authority
//! ([`verify_scoped_ingest`](super::org_scoped_ingest::verify_scoped_ingest)); this
//! layer never decrypts or verifies — it only stores, freshness-orders, expires,
//! and partitions.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use super::org::OrgId;
use super::org_grant::CapabilityAuthorityId;
use super::org_grant_revocation::RevokedGrantKind;
use super::org_revocation::{OrgRevocationState, RevokedGrantKey};
use super::org_scoped_ingest::{
    CapabilityAudienceScope, PreparedScopedCapability, VerifiedScopedCapability,
};
use crate::adapter::net::identity::EntityId;

/// One verified private-discovery candidate (OSDK S1).
///
/// An owned projection of a [`VerifiedScopedCapability`] already admitted by
/// [`verify_scoped_ingest`](super::org_scoped_ingest::verify_scoped_ingest) —
/// the whole envelope chain (outer signature, owner certificate and
/// currentness, audience selection, AEAD open, descriptor binding) ran before
/// the record was stored, and the query that produced this additionally applied
/// expiry and revocation-floor currentness.
///
/// Owned rather than borrowed so a caller never holds the discovery-store lock
/// across an `await`. Carries no ciphertext, no descriptor bytes, and no
/// audience material: discovery says WHERE a capability lives, never that you
/// may invoke it — invocation authority is the separate per-call proof.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateCapabilityProvider {
    /// The provider entity that announced the capability.
    pub provider: EntityId,
    /// The organization that owns the provider (proved by the provider's
    /// membership certificate at ingest).
    pub owner_org: OrgId,
    /// Effective expiry — the minimum of the envelope, owner-certificate, and
    /// (for granted records) grant windows.
    pub expires_at: u64,
    /// The announcement generation this candidate was learned from.
    pub generation: u64,
}

impl PrivateCapabilityProvider {
    pub(crate) fn from_verified(c: &VerifiedScopedCapability) -> Self {
        Self {
            provider: c.provider().clone(),
            owner_org: *c.owner_org(),
            expires_at: c.expires_at(),
            generation: c.generation(),
        }
    }
}

/// Outcome of ingesting a verified scoped capability into the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopedStoreOutcome {
    /// A new `(scope, provider)` entry was stored.
    Inserted,
    /// A newer generation replaced an existing `(scope, provider)` entry.
    Updated,
    /// The incoming generation was not newer than the stored one — ignored
    /// (monotone freshness, mirroring the CAP-ANN `version` discipline).
    Stale,
    /// A `Public`-scoped capability was handed to the scoped store — refused.
    /// The scoped store holds only the Owner/Grant partitions; Public
    /// capabilities live in the plaintext fold. The OA3-3 verify path never
    /// produces a `Public` scope, so this is a defensive guard.
    RejectedPublic,
    /// The store is at `ScopedDiscoveryStore::MAX_ENTRIES` and a NEW
    /// `(scope, provider)` key could not be admitted without evicting an
    /// unexpired high-water mark — refused FAIL-CLOSED (Kyra OA3-5). Rollback
    /// protection is never surrendered to admit a new provider; updates to
    /// already-known keys are always permitted, and the provider is re-admitted
    /// once a horizon-passed entry frees a slot.
    AtCapacity,
    /// The record declared more capabilities than the indexed layer's per-record
    /// association budget (`MAX_DECLARATIONS_PER_RECORD`) — refused FAIL-CLOSED
    /// by [`ScopedDiscoveryState`] BEFORE any store or index mutation, so a
    /// pathological owner descriptor cannot grow the index unbounded (Kyra
    /// OLB-2A.1). Produced only by the indexed layer, never the raw store; a
    /// resource bound, not an authority decision.
    TooManyDeclarations,
}

/// The most capability-authority ids one record may contribute to the index. An
/// owner descriptor is bounded by the wire cap (max 5,737 bytes of scoped
/// plaintext) but could still name enough tiny tags to inflate the index far
/// beyond what the per-scope / node-wide ROW caps bound; this bounds each
/// record's associations, so the node-wide association ceiling is
/// `row-cap × this` (Kyra OLB-2A.1 resource hardening). A granted descriptor
/// always names exactly one capability, so only pathological owner descriptors
/// are ever refused.
const MAX_DECLARATIONS_PER_RECORD: usize = 64;

/// The most capability-authority ids one OWNER record may contribute to the
/// index (slice 11 of `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`,
/// decision S11-2). An owner record names every owner-scoped service its
/// provider serves, and since slice 11 an owner set travels as capability
/// parts instead of one 6,144-byte envelope, so the 64 above — which made the
/// owner plane's real limit 64 services ("gap 3b") — would refuse every set
/// slice 11 exists to carry. The owner partition holds at most
/// [`ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE`] rows, so the node-wide
/// association ceiling becomes `1,024 × this + (8,192 − 1,024) × 64` (about
/// 1.5 million, from 524,288), reachable only by an org insider minting a
/// thousand providers. Grant records keep [`MAX_DECLARATIONS_PER_RECORD`]:
/// a granted descriptor is exactly one tag.
const MAX_OWNER_DECLARATIONS_PER_RECORD: usize = 1_024;

/// The declaration bound for a record in `scope`.
fn max_declarations_for(scope: &CapabilityAudienceScope) -> usize {
    match scope {
        CapabilityAudienceScope::Owner { .. } => MAX_OWNER_DECLARATIONS_PER_RECORD,
        _ => MAX_DECLARATIONS_PER_RECORD,
    }
}

/// A stored `(scope, provider)` key.
type ScopedKey = (CapabilityAudienceScope, EntityId);

/// The visible-set change an [`ScopedDiscoveryStore::ingest`] produced, so the
/// indexed [`ScopedDiscoveryState`] layer can update its sidecar index in the
/// SAME transaction as the store mutation.
///
/// `swept_live` matters because the fail-closed cardinality guard runs an
/// INTERNAL horizon sweep before refusing a new key: that sweep can demote a
/// live record to a tombstone even when the final `outcome` is
/// [`ScopedStoreOutcome::AtCapacity`], and such a record must leave the index
/// too (the wrapper-only hole the plan flags). The accepted key itself is not
/// listed — the caller already holds the incoming record and derives it from
/// `outcome`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedIngestReport {
    /// What the store did with the incoming record.
    pub outcome: ScopedStoreOutcome,
    /// `(scope, provider)` keys whose LIVE capability the ingest's internal
    /// capacity sweep demoted out of the live set. Empty unless the cardinality
    /// guard ran.
    pub swept_live: Vec<ScopedKey>,
}

/// Cap on the number of distinct capability ids a change stream names before it
/// collapses to [`DirtyCapabilities::RebuildAll`]. Keeps the delta bounded — a
/// burst wider than this reprojects everything rather than growing an unbounded
/// journal.
const MAX_DIRTY_CAPABILITIES: usize = 256;

/// The capabilities whose owner/grant provider set changed since a consumer last
/// drained this stream (OLB-2A.2), or a `RebuildAll` sentinel once more than
/// [`MAX_DIRTY_CAPABILITIES`] distinct capabilities were dirtied. A consumer
/// reconciles exactly the named capabilities, or — on `RebuildAll` — every
/// capability it has a standing interest in.
///
/// Crate-internal: this is drained destructively and belongs to the single
/// node-owned consumer of a stream, never a general public seam (Kyra OLB-2A.2).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum DirtyCapabilities {
    /// Nothing dirtied since the last drain.
    #[default]
    Clean,
    /// Exactly these capability ids were dirtied.
    Caps(BTreeSet<CapabilityAuthorityId>),
    /// More than the bound were dirtied — reproject everything.
    RebuildAll,
}

impl DirtyCapabilities {
    /// Merge a batch of dirtied capabilities, collapsing to `RebuildAll` past the
    /// bound. An empty batch is a no-op.
    fn mark(&mut self, caps: &BTreeSet<CapabilityAuthorityId>) {
        if caps.is_empty() {
            return;
        }
        match self {
            DirtyCapabilities::RebuildAll => {}
            DirtyCapabilities::Clean => {
                *self = if caps.len() > MAX_DIRTY_CAPABILITIES {
                    DirtyCapabilities::RebuildAll
                } else {
                    DirtyCapabilities::Caps(caps.clone())
                };
            }
            DirtyCapabilities::Caps(existing) => {
                existing.extend(caps.iter().copied());
                if existing.len() > MAX_DIRTY_CAPABILITIES {
                    *self = DirtyCapabilities::RebuildAll;
                }
            }
        }
    }

    /// Take the accumulated set, leaving the stream `Clean`.
    fn take(&mut self) -> DirtyCapabilities {
        std::mem::take(self)
    }
}

/// One atomic capture of a private-discovery change stream (Kyra OLB-2A.2): the
/// QUERY-VISIBLE change generation at the drain instant paired with the
/// capabilities invalidated since the previous drain. Captured under the state
/// lock in ONE operation, so a consumer can never checkpoint a generation and
/// separately miss a delta that committed between two reads. Crate-internal.
///
/// This pair — not the change watch — is the SOURCE OF TRUTH: the watch only
/// hints that something moved, while the generation and dirty set here say what
/// a consumer must reconcile.
///
/// Its single owner is the node-owned routing actor, which drains it through the
/// exclusive global lease (OLB-2B-E3c).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PrivateDiscoveryChangeBatch {
    /// The query-visible change generation at the drain instant — advanced by a
    /// store mutation, an exact expiry, or a revocation-floor retraction.
    pub generation: u64,
    /// The capabilities dirtied since the previous drain.
    pub dirty: DirtyCapabilities,
}

/// One stored scoped capability plus the freshness/expiry it is ordered by. When
/// `capability` is `None` the entry is a TOMBSTONE: the live capability was
/// swept (expired), but the `generation` high-water is retained until
/// `tombstone_until` so an OLDER generation can never revive the key after a
/// newer one was observed (Kyra OA3 closure — replay/rollback protection that
/// survives a sweep). `tombstone_until` is the max expiry ever seen for the key,
/// so it is bounded by the announcement TTL: once it passes, no
/// previously-accepted envelope for the key can still be in-window.
struct StoredEntry {
    generation: u64,
    expires_at: u64,
    tombstone_until: u64,
    capability: Option<VerifiedScopedCapability>,
}

/// A node's private-discovery store: verified scoped capabilities keyed by
/// `(audience scope, provider)`. Disjoint from the plaintext capability fold.
#[derive(Default)]
pub struct ScopedDiscoveryStore {
    entries: BTreeMap<(CapabilityAudienceScope, EntityId), StoredEntry>,
    /// Entries (live AND tombstoned) held per scope — the maintained form of what
    /// [`Self::entries_in_scope`] used to compute by scanning the whole map
    /// (OLB-2A.4). The per-scope admission guard consults it on every NEW key, so
    /// a scan there made admission cost grow with total store occupancy: up to two
    /// passes over 8192 entries per insert, on the inbound dispatch path, paid by
    /// every scope regardless of its own size.
    ///
    /// Maintained in the same operation as `entries`, whose membership it counts
    /// exactly. Only two operations change that membership — admitting a NEW key,
    /// and forgetting one whose tombstone horizon has passed — so a scope's count
    /// rises with its first entry and the scope's row disappears with its last.
    /// Tombstones are DELIBERATELY counted: a retained tombstone still occupies a
    /// slot, which is what stops a demoted-then-forgotten key from being used to
    /// roll a scope's budget backward.
    scope_counts: BTreeMap<CapabilityAudienceScope, usize>,
}

/// Release one entry's slot in `scope`, dropping the scope's row once its last
/// entry leaves — so a scope that empties cannot leave a stale non-zero count
/// behind, which would permanently shrink its budget.
fn release_scope_slot(
    scope_counts: &mut BTreeMap<CapabilityAudienceScope, usize>,
    scope: &CapabilityAudienceScope,
) {
    if let Some(count) = scope_counts.get_mut(scope) {
        *count -= 1;
        if *count == 0 {
            scope_counts.remove(scope);
        }
    }
}

impl ScopedDiscoveryStore {
    /// A fresh, empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Hard cap on stored `(scope, provider)` entries (live + tombstone). A flood
    /// of distinct providers — each a valid, org-certified envelope — must not
    /// grow the private-discovery store without bound before exposure (Kyra
    /// OA3-5). Enforced FAIL-CLOSED in [`Self::ingest`]: at the cap, only
    /// fully-forgotten (tombstone-horizon-passed) keys are reclaimed, and if the
    /// store is still full a NEW key is refused
    /// ([`ScopedStoreOutcome::AtCapacity`]) rather than evicting an unexpired
    /// high-water mark — so a distinct-provider flood can never roll a known
    /// provider's freshness backward. Updates to already-known keys are never
    /// capacity-gated.
    const MAX_ENTRIES: usize = 8192;

    /// Per-scope cap: no single audience may occupy more than this many of the
    /// [`Self::MAX_ENTRIES`] slots.
    ///
    /// The global cap alone is a bound that is correct in isolation and does
    /// not COMPOSE. Owner-scoped discovery and every installed grant share one
    /// budget, so a single grantor org — which owns its org key and can mint
    /// provider certificates for free — could publish 8192 valid envelopes
    /// under one DISCOVER grant and permanently occupy the whole store,
    /// including the slots this node needs for its OWN owner-scoped
    /// capabilities.
    ///
    /// That was reachable specifically because the fail-closed cardinality fix
    /// (which is correct, and stays) removed eviction: the earlier
    /// evict-to-low-water version self-healed, whereas fail-closed plus an
    /// attacker-chosen retention horizon does not. Clamping `expires_at` at
    /// ingest bounds the horizon; this bounds the blast radius per audience,
    /// so exhausting one scope cannot deny any other.
    ///
    /// Sized so the owner partition plus a full complement of installed grants
    /// each get a meaningful share rather than racing for one pool.
    const MAX_ENTRIES_PER_SCOPE: usize = 1024;

    /// Slots inside [`Self::MAX_ENTRIES`] that only OWNER-scoped keys may occupy
    /// (review-pass-3 §3).
    ///
    /// [`Self::MAX_ENTRIES_PER_SCOPE`] bounds each audience but does not compose
    /// either: eight fully-flooded grant scopes — or any mix of the up-to-
    /// `MAX_CONSUMER_GRANT_AUDIENCES` (256) installed grants summing to
    /// [`Self::MAX_ENTRIES`] — exhaust the global pool, after which the
    /// first-come-first-served global guard refuses every NEW owner-scoped
    /// `(scope, provider)` key. That wedges the node's own new-provider
    /// discovery, and the routing registry fed from it, for an attacker-chosen
    /// horizon; the store is in-memory, so recovery was node restart.
    ///
    /// The sizing comment above promised this reservation. This is it, made
    /// structural: a NEW non-owner key is admitted only while total occupancy is
    /// below `MAX_ENTRIES - OWNER_RESERVED_ENTRIES`, so a full complement of
    /// hostile grants leaves at least one whole per-scope share for the owner
    /// partition no matter how they compose.
    const OWNER_RESERVED_ENTRIES: usize = Self::MAX_ENTRIES_PER_SCOPE;

    /// The global occupancy ceiling a NEW key in `scope` may not reach.
    fn admission_ceiling(scope: &CapabilityAudienceScope) -> usize {
        match scope {
            CapabilityAudienceScope::Owner { .. } => Self::MAX_ENTRIES,
            _ => Self::MAX_ENTRIES - Self::OWNER_RESERVED_ENTRIES,
        }
    }

    /// Live + tombstoned entries currently held for `scope`. O(log n) against the
    /// maintained [`Self::scope_counts`] — never a scan of the entry map
    /// (OLB-2A.4).
    fn entries_in_scope(&self, scope: &CapabilityAudienceScope) -> usize {
        self.scope_counts.get(scope).copied().unwrap_or(0)
    }

    /// Ingest a verified scoped capability. At most one entry is kept per
    /// `(scope, provider)`; the newest generation wins, and an older-or-equal
    /// generation is [`ScopedStoreOutcome::Stale`] and ignored. A `Public` scope
    /// is refused ([`ScopedStoreOutcome::RejectedPublic`]); a NEW key that would
    /// exceed `Self::MAX_ENTRIES` with no forgettable slot to reclaim is refused
    /// [`ScopedStoreOutcome::AtCapacity`]. `now_secs` drives the fail-closed
    /// horizon sweep.
    pub fn ingest(
        &mut self,
        capability: VerifiedScopedCapability,
        now_secs: u64,
        installed: &dyn InstalledConsumerGrants,
    ) -> ScopedIngestReport {
        if matches!(capability.scope(), CapabilityAudienceScope::Public) {
            return ScopedIngestReport {
                outcome: ScopedStoreOutcome::RejectedPublic,
                swept_live: Vec::new(),
            };
        }
        let key = (capability.scope().clone(), capability.provider().clone());
        let generation = capability.generation();
        let expires_at = capability.expires_at();
        match self.entries.get_mut(&key) {
            // An older-or-equal generation is Stale even against a TOMBSTONE — the
            // retained high-water blocks reviving a key with a rolled-back
            // generation after a newer one was seen (and swept).
            Some(existing) if generation <= existing.generation => ScopedIngestReport {
                outcome: ScopedStoreOutcome::Stale,
                swept_live: Vec::new(),
            },
            Some(existing) => {
                // Newer generation: (re)populate the entry and extend the
                // tombstone watermark to the max expiry ever seen, so a later
                // sweep still blocks an older-generation replay.
                existing.generation = generation;
                existing.expires_at = expires_at;
                existing.tombstone_until = existing.tombstone_until.max(expires_at);
                existing.capability = Some(capability);
                ScopedIngestReport {
                    outcome: ScopedStoreOutcome::Updated,
                    swept_live: Vec::new(),
                }
            }
            None => {
                // Fail-closed cardinality (Kyra OA3-5): reclaim only
                // FULLY-FORGOTTEN keys (tombstone horizon passed) before admitting
                // a new one — NEVER evict an unexpired high-water mark, or an older
                // generation could replay after its tombstone was dropped. If the
                // store is still full of in-horizon entries, refuse the new key;
                // the provider is re-admitted once a slot frees. (Updates to
                // already-known keys, handled above, are never capacity-gated.)
                //
                // Each internal sweep surfaces the live records it demoted, so the
                // indexed layer drops them from its index even when this ingest
                // ultimately refuses the new key (AtCapacity).
                //
                // The ceiling is SCOPE-DEPENDENT: non-owner scopes stop one
                // per-scope share short of the global cap, so no composition of
                // grant floods can consume the owner partition's reservation
                // (review-pass-3 §3).
                let mut swept_live = Vec::new();
                let ceiling = Self::admission_ceiling(capability.scope());
                if !self.reclaim_for_admission(ceiling, now_secs, installed, &mut swept_live) {
                    return ScopedIngestReport {
                        outcome: ScopedStoreOutcome::AtCapacity,
                        swept_live,
                    };
                }
                // Per-scope share, checked AFTER the global sweep so a
                // reclaimable slot in this scope is counted. Same fail-closed
                // discipline: refuse the new key rather than evict a live one,
                // so one audience filling its share can never roll back
                // another audience's freshness — or its own.
                if self.entries_in_scope(capability.scope()) >= Self::MAX_ENTRIES_PER_SCOPE {
                    swept_live.append(&mut self.sweep_expired(now_secs));
                    if self.entries_in_scope(capability.scope()) >= Self::MAX_ENTRIES_PER_SCOPE {
                        return ScopedIngestReport {
                            outcome: ScopedStoreOutcome::AtCapacity,
                            swept_live,
                        };
                    }
                }
                // A NEW key: the only admission that grows a scope's occupancy
                // (the `Some(existing)` arms above mutate an entry in place).
                *self.scope_counts.entry(key.0.clone()).or_insert(0) += 1;
                self.entries.insert(
                    key,
                    StoredEntry {
                        generation,
                        expires_at,
                        tombstone_until: expires_at,
                        capability: Some(capability),
                    },
                );
                ScopedIngestReport {
                    outcome: ScopedStoreOutcome::Inserted,
                    swept_live,
                }
            }
        }
    }

    /// Free dormant occupancy until one more key fits under `ceiling`, reporting
    /// whether it now does (review-pass-3 §3, resolved per Kyra 2026-07-27).
    ///
    /// This is what makes an uninstalled grant's rows a RECLAIMABLE CACHE rather
    /// than either permanent occupancy or an eviction bolted onto credential
    /// removal. Removing a credential still evicts nothing and still changes no
    /// authority semantic — the record simply becomes non-queryable (OA3-4b2
    /// slice 4 remains authoritative) AND, from now on, disposable. A reinstall
    /// before pressure re-exposes the warm row with its generation high-water
    /// intact; a reinstall after reclamation starts cold and needs a
    /// re-announcement. Cache warmth may depend on pressure; authority may not.
    ///
    /// Ordered so the least valuable state goes first, and MINIMAL at every step —
    /// each phase stops the moment one slot is free:
    ///
    /// 1. the ordinary expiry / tombstone-horizon sweep;
    /// 2. TOMBSTONES of uninstalled grants — pure capacity, no visible provider
    ///    set changes, so this fabricates no transition;
    /// 3. LIVE rows of uninstalled grants — already invisible to every query, and
    ///    reported through `swept_live` so they take exactly the accounting an
    ///    expiry demotion takes;
    /// 4. otherwise `AtCapacity`, unchanged.
    ///
    /// NEVER reclaimed: owner rows, rows of an INSTALLED grant, and any unexpired
    /// active high-water merely because another key wants admission. Only rows
    /// whose credential is currently uninstalled are candidates, which is why the
    /// snapshot is the authority for that question and not a live lookup.
    ///
    /// `installed` is an immutable snapshot captured BEFORE the publication-gated
    /// mutation, so this takes no new lock and adds no lock edge. Both race
    /// directions are safe: a snapshot that still says "installed" after a removal
    /// merely misses a reclamation a later admission retries; a snapshot that says
    /// "uninstalled" while a reinstall lands linearizes the reclamation before the
    /// reinstall, so that reinstall starts cold. Neither exposes unauthorized
    /// state.
    fn reclaim_for_admission(
        &mut self,
        ceiling: usize,
        now_secs: u64,
        installed: &dyn InstalledConsumerGrants,
        swept_live: &mut Vec<ScopedKey>,
    ) -> bool {
        if self.entries.len() < ceiling {
            return true;
        }
        // (1) Ordinary expiry / horizon sweep.
        swept_live.append(&mut self.sweep_expired(now_secs));
        if self.entries.len() < ceiling {
            return true;
        }
        // (2) then (3). `entries` is a `BTreeMap`, so collecting candidates in
        // iteration order is already deterministic — no sort under the gate.
        for reclaim_live in [false, true] {
            let victims: Vec<ScopedKey> = self
                .entries
                .iter()
                .filter(|(_, entry)| entry.capability.is_some() == reclaim_live)
                .filter(|(key, _)| dormant_grant_scope(&key.0, installed))
                .map(|(key, _)| key.clone())
                .collect();
            for key in victims {
                if self.entries.len() < ceiling {
                    return true;
                }
                if self.entries.remove(&key).is_some() {
                    release_scope_slot(&mut self.scope_counts, &key.0);
                    if reclaim_live {
                        // Same reporting an expiry demotion uses, so the indexed
                        // layer drops the record, forgets its expiry slot and
                        // dirties exactly the capabilities it occupied.
                        swept_live.push(key);
                    }
                }
            }
        }
        self.entries.len() < ceiling
    }

    /// Capabilities discovered under a specific grant — entries whose scope is
    /// `Grant` with this `grant_id`, filtered by `predicate`. EXPIRY-SAFE: an
    /// entry past its `expires_at` at `now_secs` is excluded even if it has not
    /// yet been swept, so sweeping is an optimization, not the correctness
    /// boundary (Kyra OA3 closure). CURRENTNESS-SAFE: an entry whose provider
    /// membership floor in `floors` has risen above the generation it was
    /// admitted against is excluded at read time, so a floor raised AFTER a
    /// successful insert retracts the record immediately — without waiting for a
    /// re-announce or sweep (Kyra OA3-5 closure). Tombstones, owner entries, and
    /// entries from other grants are invisible.
    pub fn find_capabilities_for_grant<F>(
        &self,
        grant_id: &[u8; 32],
        now_secs: u64,
        floors: &OrgRevocationState,
        mut predicate: F,
    ) -> Vec<&VerifiedScopedCapability>
    where
        F: FnMut(&VerifiedScopedCapability) -> bool,
    {
        // One grant's entries are contiguous in `entries`: the key is
        // `(scope, provider)`, and `Grant` orders by `grant_id` before its
        // audience handle. So this reads that grant's range rather than
        // every entry in the store, which is what each DISCOVER grant of
        // every `org.call` paid (perf audit 93).
        let lo: ScopedKey = (
            CapabilityAudienceScope::Grant {
                grant_id: *grant_id,
                audience_handle: [0x00; 32],
            },
            EntityId::from_bytes([0x00; 32]),
        );
        let hi: ScopedKey = (
            CapabilityAudienceScope::Grant {
                grant_id: *grant_id,
                audience_handle: [0xFF; 32],
            },
            EntityId::from_bytes([0xFF; 32]),
        );
        self.entries
            .range(lo..=hi)
            .map(|(_, e)| e)
            .filter(|e| now_secs < e.expires_at)
            .filter_map(|e| e.capability.as_ref())
            .filter(|c| {
                matches!(
                    c.scope(),
                    CapabilityAudienceScope::Grant { grant_id: g, .. } if g == grant_id
                )
            })
            .filter(|c| is_current(c, floors))
            .filter(|c| predicate(c))
            .collect()
    }

    /// Owner-scoped internal private capabilities, filtered by `predicate`.
    /// EXPIRY-SAFE and CURRENTNESS-SAFE (see
    /// [`Self::find_capabilities_for_grant`]). Grant entries, tombstones, and
    /// (structurally) public capabilities are invisible.
    pub fn find_owner_private_capabilities<F>(
        &self,
        now_secs: u64,
        floors: &OrgRevocationState,
        mut predicate: F,
    ) -> Vec<&VerifiedScopedCapability>
    where
        F: FnMut(&VerifiedScopedCapability) -> bool,
    {
        self.entries
            .values()
            .filter(|e| now_secs < e.expires_at)
            .filter_map(|e| e.capability.as_ref())
            .filter(|c| matches!(c.scope(), CapabilityAudienceScope::Owner { .. }))
            .filter(|c| is_current(c, floors))
            .filter(|c| predicate(c))
            .collect()
    }

    /// Drop the live capability of each expired entry (leaving a generation
    /// tombstone), and fully forget a key once its tombstone watermark has passed
    /// (no previously-accepted envelope can still be in-window). Returns the
    /// `(scope, provider)` keys whose LIVE capability was dropped this call —
    /// every key that transitioned out of the live set (whether it became a
    /// tombstone or was demoted and then forgotten in the same pass), so the
    /// indexed layer can drop exactly those from its index. Pure tombstone
    /// garbage collection changes no live record and is not reported.
    pub fn sweep_expired(&mut self, now_secs: u64) -> Vec<ScopedKey> {
        let mut swept = Vec::new();
        // Split the field borrows so the retain maintains the per-scope counts in
        // the SAME pass that forgets the entry — the count can never observe a
        // membership the map does not have (OLB-2A.4).
        let Self {
            entries,
            scope_counts,
        } = self;
        entries.retain(|key, e| {
            if e.capability.is_some() && now_secs >= e.expires_at {
                e.capability = None; // live -> tombstone (generation high-water kept)
                swept.push(key.clone());
            }
            // A demotion to tombstone keeps the entry, and so keeps its slot; only
            // passing the tombstone horizon frees one.
            if now_secs < e.tombstone_until {
                return true;
            }
            release_scope_slot(scope_counts, &key.0);
            false
        });
        swept
    }

    /// The LIVE record stored under `key`, if any (tombstones read as absent).
    /// Lets the indexed [`ScopedDiscoveryState`] apply fresh expiry/floor
    /// currentness to an index bucket hit without exposing the entry map.
    fn live_record(&self, key: &ScopedKey) -> Option<&VerifiedScopedCapability> {
        self.entries.get(key).and_then(|e| e.capability.as_ref())
    }

    /// Number of LIVE stored scoped capabilities (tombstones excluded).
    pub fn len(&self) -> usize {
        self.entries
            .values()
            .filter(|e| e.capability.is_some())
            .count()
    }

    /// Whether the store holds no LIVE scoped capabilities.
    pub fn is_empty(&self) -> bool {
        !self.entries.values().any(|e| e.capability.is_some())
    }
}

/// The immutable installed-consumer-grant view a capacity reclamation tests
/// dormant `Grant` rows against (review-pass-3 §3, Kyra 2026-07-27).
///
/// A trait rather than the registry type itself, so the store answers "is this
/// grant currently installed?" from a value the CALLER captured, and can never be
/// tempted to reach for `consumer_grant_mu` from under the publication gate. The
/// snapshot must be loaded before the gated mutation begins; see
/// `ScopedDiscoveryStore::reclaim_for_admission` for why both race directions
/// are safe.
pub trait InstalledConsumerGrants {
    /// Whether a consumer grant credential for `grant_id` is installed.
    fn is_installed(&self, grant_id: &[u8; 32]) -> bool;
}

impl InstalledConsumerGrants for super::org_grant_registry::ConsumerGrantSnapshot {
    fn is_installed(&self, grant_id: &[u8; 32]) -> bool {
        self.get(grant_id).is_some()
    }
}

/// Every grant is uninstalled — the conservative view for callers with no
/// consumer registry (the raw-store unit witnesses, and any path that has not
/// captured a snapshot).
pub struct NoConsumerGrants;

impl InstalledConsumerGrants for NoConsumerGrants {
    fn is_installed(&self, _grant_id: &[u8; 32]) -> bool {
        false
    }
}

/// Is this scope a `Grant` whose credential is currently UNINSTALLED — i.e. a row
/// no query can return, and therefore reclaimable under pressure?
///
/// `Owner` (and structurally-refused `Public`) answer `false` unconditionally:
/// the owner partition is never reclaimed for another key's benefit, which is the
/// same reservation [`ScopedDiscoveryStore::OWNER_RESERVED_ENTRIES`] enforces from
/// the other direction.
fn dormant_grant_scope(
    scope: &CapabilityAudienceScope,
    installed: &dyn InstalledConsumerGrants,
) -> bool {
    match scope {
        CapabilityAudienceScope::Grant { grant_id, .. } => !installed.is_installed(grant_id),
        _ => false,
    }
}

/// Per-outcome counters for the private-discovery intake (review-pass-3 §10).
///
/// Every `ScopedStoreOutcome` and every pre-store refusal used to be `debug!` or
/// `trace!` and nothing else — the same observability gap the 2026-07-23 review
/// flagged on the sensing gate, reproduced on the new plane. A capacity wedge, a
/// forged-envelope storm, or a persistent publication-race refusal produced ZERO
/// signal above debug level, which is exactly the condition under which an
/// operator most needs one.
#[derive(Default)]
pub struct ScopedIngestCounters {
    inserted: AtomicU64,
    updated: AtomicU64,
    stale: AtomicU64,
    rejected_public: AtomicU64,
    at_capacity: AtomicU64,
    too_many_declarations: AtomicU64,
    /// The envelope failed `verify_scoped_ingest` — signature, membership,
    /// audience or floor. A forged-envelope storm lives here.
    verify_refused: AtomicU64,
    /// The security view moved between verify and the pre-insert recheck, so a
    /// valid envelope was refused rather than landing against a stale view.
    race_refused: AtomicU64,
    /// Descriptor decodes the ingest path performed (`org_scoped_descriptor_decode_total`,
    /// leader plan §6). Exactly one per verified envelope; nothing downstream of
    /// the store — no query, projection or reconciliation — ever decodes, which is
    /// what a witness reads this to prove. Kept out of [`Self::snapshot`] so that
    /// array's shape is unchanged.
    descriptor_decodes: AtomicU64,
}

impl ScopedIngestCounters {
    /// Record a store outcome, reporting whether the caller should WARN about
    /// capacity: on the first refusal, and on every 1024th after it, so a wedge
    /// is both announced and shown to be sustained without flooding the log.
    pub fn note_outcome(&self, outcome: ScopedStoreOutcome) -> bool {
        let counter = match outcome {
            ScopedStoreOutcome::Inserted => &self.inserted,
            ScopedStoreOutcome::Updated => &self.updated,
            ScopedStoreOutcome::Stale => &self.stale,
            ScopedStoreOutcome::RejectedPublic => &self.rejected_public,
            ScopedStoreOutcome::TooManyDeclarations => &self.too_many_declarations,
            ScopedStoreOutcome::AtCapacity => &self.at_capacity,
        };
        let previous = counter.fetch_add(1, Ordering::AcqRel);
        matches!(outcome, ScopedStoreOutcome::AtCapacity) && previous % 1024 == 0
    }

    /// Record an envelope refused by `verify_scoped_ingest` — signature,
    /// membership, audience or floor.
    pub fn note_verify_refused(&self) {
        self.verify_refused.fetch_add(1, Ordering::AcqRel);
    }

    /// Record an envelope refused because the security view moved between the
    /// verify and the pre-insert recheck.
    pub fn note_race_refused(&self) {
        self.race_refused.fetch_add(1, Ordering::AcqRel);
    }

    /// Record one descriptor decode (the ingest path's `prepare`).
    pub fn note_descriptor_decode(&self) {
        self.descriptor_decodes.fetch_add(1, Ordering::AcqRel);
    }

    /// Descriptor decodes recorded so far.
    pub fn descriptor_decodes(&self) -> u64 {
        self.descriptor_decodes.load(Ordering::Acquire)
    }

    /// `[inserted, updated, stale, rejected_public, at_capacity,
    /// too_many_declarations, verify_refused, race_refused]`.
    pub fn snapshot(&self) -> [u64; 8] {
        [
            self.inserted.load(Ordering::Acquire),
            self.updated.load(Ordering::Acquire),
            self.stale.load(Ordering::Acquire),
            self.rejected_public.load(Ordering::Acquire),
            self.at_capacity.load(Ordering::Acquire),
            self.too_many_declarations.load(Ordering::Acquire),
            self.verify_refused.load(Ordering::Acquire),
            self.race_refused.load(Ordering::Acquire),
        ]
    }
}

/// A sidecar capability index over the LIVE records in a [`ScopedDiscoveryStore`]
/// (OLB-2A). It is pure storage acceleration — never authority — so it lets an
/// owner-plane capability query be a SINGLE indexed bucket lookup instead of a
/// full store scan with a per-record descriptor decode. It carries no expiry or
/// floor state: every query still applies fresh expiry and revocation-floor
/// currentness to each bucket hit against the store.
///
/// It maintains, for the LIVE set only:
/// - `owner_by_capability`: for each capability, the ordered `(owner scope,
///   provider)` keys that declare it — one map lookup answers an owner query and
///   iterates only matching providers, never visiting an unrelated (e.g. grant)
///   scope;
/// - `declarations_by_record`: what each live `(scope, provider)` declared —
///   owner AND grant — so a record's associations drop on removal without a
///   re-decode, and a mutation's dirtied capabilities are computable for either
///   change stream;
/// - `floor_visible_by_provider`: the records each provider entity announced that
///   are still FLOOR-VISIBLE — admitted, and not yet retracted by a revocation
///   floor. A floor raise reaches exactly that provider's records without scanning
///   the live set (OLB-2A.3.3). Keyed by provider alone: the owning org is read
///   from the stored record itself at raise time, so the index can never hold an
///   org that disagrees with the row it points at, and a removal needs only the
///   key it already has.
///
///   This set — NOT the live set — is what a currentness transition is measured
///   against, which is what makes invalidation idempotent (Kyra OLB-2A.3.3): a
///   record leaves it the once, when a raise first hides it, so a later raise, a
///   duplicate raise, an install-snapshot replay, or the row's eventual
///   expiry/demotion finds nothing to retract and emits no second invalidation.
///   Membership of the authoritative store, `declarations_by_record`, and
///   `owner_by_capability` is deliberately untouched by that retraction — only
///   this currentness helper narrows.
#[derive(Default)]
struct ScopedCapabilityIndex {
    owner_by_capability: BTreeMap<CapabilityAuthorityId, BTreeSet<ScopedKey>>,
    declarations_by_record: BTreeMap<ScopedKey, Arc<[CapabilityAuthorityId]>>,
    floor_visible_by_provider: BTreeMap<EntityId, BTreeSet<ScopedKey>>,
}

impl ScopedCapabilityIndex {
    /// Index a newly LIVE record. The key must not already be indexed — an
    /// `Updated` record goes through [`Self::replace_record`], which removes the
    /// old declarations first. Only OWNER records enter the owner-capability
    /// projection; a grant record is recorded only in `declarations_by_record`
    /// (the grant plane is served by the store scan and is never an owner-query
    /// answer).
    fn insert_record(&mut self, key: ScopedKey, cap_ids: Arc<[CapabilityAuthorityId]>) {
        if matches!(key.0, CapabilityAudienceScope::Owner { .. }) {
            for cap in cap_ids.iter() {
                self.owner_by_capability
                    .entry(*cap)
                    .or_default()
                    .insert(key.clone());
            }
        }
        // An admitted record passed the ingest currentness gate, so it enters
        // FLOOR-VISIBLE. A re-announcement carrying a newer certificate generation
        // arrives here through `replace_record`, which is what restores visibility
        // to a row an earlier floor had retracted.
        self.floor_visible_by_provider
            .entry(key.1.clone())
            .or_default()
            .insert(key.clone());
        self.declarations_by_record.insert(key, cap_ids);
    }

    /// Drop a record that is no longer live from every structure. A key that was
    /// never indexed (declared nothing, or a tombstone GC touching no live row)
    /// is a no-op.
    fn remove_record(&mut self, key: &ScopedKey) {
        let Some(cap_ids) = self.declarations_by_record.remove(key) else {
            return;
        };
        if matches!(key.0, CapabilityAudienceScope::Owner { .. }) {
            for cap in cap_ids.iter() {
                if let Some(bucket) = self.owner_by_capability.get_mut(cap) {
                    bucket.remove(key);
                    if bucket.is_empty() {
                        self.owner_by_capability.remove(cap);
                    }
                }
            }
        }
        self.retract_floor_visibility(key);
    }

    /// Drop `key` from the FLOOR-VISIBLE projection, leaving the authoritative row,
    /// its declarations, and its owner buckets intact. Returns whether the key was
    /// still floor-visible — i.e. whether this call is the transition that hid it.
    /// Every later retraction attempt on the same row returns `false`, which is
    /// what makes floor invalidation idempotent (Kyra OLB-2A.3.3).
    fn retract_floor_visibility(&mut self, key: &ScopedKey) -> bool {
        let Some(bucket) = self.floor_visible_by_provider.get_mut(&key.1) else {
            return false;
        };
        let was_visible = bucket.remove(key);
        if bucket.is_empty() {
            self.floor_visible_by_provider.remove(&key.1);
        }
        was_visible
    }

    /// Whether `key` is still floor-visible — the guard that keeps an ordinary
    /// sweep or capacity demotion of an ALREADY-hidden row from emitting a second
    /// invalidation for a transition that already happened.
    fn is_floor_visible(&self, key: &ScopedKey) -> bool {
        self.floor_visible_by_provider
            .get(&key.1)
            .is_some_and(|bucket| bucket.contains(key))
    }

    /// Re-index an `Updated` record: drop the old declarations, then add the new.
    fn replace_record(&mut self, key: ScopedKey, cap_ids: Arc<[CapabilityAuthorityId]>) {
        self.remove_record(&key);
        self.insert_record(key, cap_ids);
    }
}

/// A [`ScopedDiscoveryStore`] plus a transactionally-maintained capability index
/// (OLB-2A). Every mutation updates the store and the index under one call, so
/// the index's live membership is always exactly the store's live set, and the
/// owner-plane capability query is served from the index with no descriptor
/// decode. The store's storage, cardinality, rollback, and currentness semantics
/// are unchanged — the index is a downstream mirror, never an authority.
#[derive(Default)]
pub struct ScopedDiscoveryState {
    store: ScopedDiscoveryStore,
    index: ScopedCapabilityIndex,
    /// Monotone private-discovery QUERY-VISIBLE-SET generation over EITHER private
    /// partition (owner or grant). Advances once per transition that changes a
    /// capability's visible provider bucket, from all three sources (OLB-2A.3
    /// complete): a store mutation (ingest/sweep), the exact-expiry timer's
    /// deadline sweep, and a revocation-floor raise. A consumer polls it — or waits
    /// on the change watch — to detect that private discovery moved.
    ///
    /// Each genuine transition advances it exactly ONCE: a no-op ingest, a repeated
    /// or incremental floor raise over an already-hidden row, and the later
    /// expiry/demotion of such a row are all structural no-ops (see
    /// [`Self::note_floors_raised`]).
    revision: u64,
    /// The same QUERY-VISIBLE-SET generation restricted to the OWNER partition, so
    /// valid grant-audience churn never advances it.
    owner_revision: u64,
    /// Latched once either generation reached its terminal `u64::MAX` sentinel.
    /// Terminal: a frozen generation can no longer witness that state moved, so
    /// the routing source fences on it (review-pass-3 §12).
    generations_exhausted: bool,
    /// Capabilities dirtied (owner or grant) since the last global drain.
    pending_global: DirtyCapabilities,
    /// Capabilities dirtied in the OWNER partition since the last owner drain.
    pending_owner: DirtyCapabilities,
    /// Earliest-first live expiries: each expiry deadline mapped to the number of
    /// tracked records that expire at it. [`Self::next_visible_expiry`] reads the
    /// first key in O(log n), so the node's exact-expiry timer arms to exactly
    /// the next query-visible deadline instead of scanning the store or waiting a
    /// fixed 60 s. Maintained in the SAME transaction as the store, index, and
    /// revisions (OLB-2A.3.2).
    ///
    /// Tracks exactly the records whose expiry can CHANGE A QUERY RESULT: live,
    /// and declaring at least one capability. Tombstones are excluded (not
    /// query-visible). A live record declaring NOTHING is excluded too, because it
    /// occupies no capability bucket — its movement advances no generation, dirties
    /// no capability, and publishes no wake, so reporting its deadline here would
    /// name a minimum that the timer is never woken to re-arm to (Kyra OLB-2A.3.2).
    /// Such inert rows are reclaimed by the 60 s GC retention backstop.
    live_expiries: BTreeMap<u64, u32>,
    /// Each TRACKED key's current expiry, so an update that moves a record's expiry
    /// or a sweep/capacity-demotion that drops it can release the record's
    /// [`Self::live_expiries`] slot without a scan. Its key set is exactly the
    /// tracked set above (a tombstone, a never-live key, or a live record declaring
    /// nothing is absent).
    expiry_by_key: BTreeMap<ScopedKey, u64>,
    /// The drain leases for THIS source (OLB-2B-E1 closure, Kyra).
    ///
    /// Lease identity lives with the source rather than with a mint façade, so
    /// exclusivity is structural: every [`PrivateDiscoveryDrains`] built over this
    /// state takes these same words, and a second façade therefore cannot hand out
    /// a live drain of a stream another façade already holds. Holding them here
    /// also means an accidental extra façade shares the namespace instead of
    /// opening a private one.
    drain_leases: PrivateDiscoveryLeaseState,
}

/// The per-source drain lease words. One pair per [`ScopedDiscoveryState`], shared
/// by every mint façade over it.
#[derive(Default)]
struct PrivateDiscoveryLeaseState {
    global: Arc<AtomicBool>,
    owner: Arc<AtomicBool>,
}

/// Add the capabilities a record declared — read from the index BEFORE the record
/// is removed — to the affected sets, tagging the owner stream when the record's
/// scope is `Owner`.
///
/// Dirties ONLY a record that is still FLOOR-VISIBLE. A row already retracted by a
/// revocation floor left the query-visible set at that raise and was invalidated
/// then; its eventual expiry, capacity demotion, or replacement is not a second
/// visible transition, so it is reclaimed silently (Kyra OLB-2A.3.3).
fn note_removed_record(
    index: &ScopedCapabilityIndex,
    key: &ScopedKey,
    global: &mut BTreeSet<CapabilityAuthorityId>,
    owner: &mut BTreeSet<CapabilityAuthorityId>,
) {
    if !index.is_floor_visible(key) {
        return;
    }
    if let Some(caps) = index.declarations_by_record.get(key) {
        note_caps(&key.0, caps, global, owner);
    }
}

/// Add `caps` to the affected sets, tagging the owner stream when `scope` is
/// `Owner`.
fn note_caps(
    scope: &CapabilityAudienceScope,
    caps: &[CapabilityAuthorityId],
    global: &mut BTreeSet<CapabilityAuthorityId>,
    owner: &mut BTreeSet<CapabilityAuthorityId>,
) {
    let is_owner = matches!(scope, CapabilityAudienceScope::Owner { .. });
    for c in caps {
        global.insert(*c);
        if is_owner {
            owner.insert(*c);
        }
    }
}

impl ScopedDiscoveryState {
    /// A fresh, empty indexed store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Ingest a [`PreparedScopedCapability`] — a verified record with its declared
    /// capabilities decoded and bound to it — maintaining the index and both
    /// change streams in the SAME transaction. Consuming the prepared object
    /// (rather than an independently-supplied record and declaration set) makes a
    /// divergence between the stored row and its index buckets unrepresentable
    /// (Kyra OLB-2A.1). The internal capacity sweep's demotions leave the index
    /// too, even when the outcome is [`ScopedStoreOutcome::AtCapacity`].
    ///
    /// Refused FAIL-CLOSED as [`ScopedStoreOutcome::TooManyDeclarations`], with NO
    /// store, index, or change-stream mutation, if the record declares more than
    /// its scope's bound: `MAX_OWNER_DECLARATIONS_PER_RECORD` for an owner
    /// record, `MAX_DECLARATIONS_PER_RECORD` for a granted one.
    pub fn ingest(
        &mut self,
        prepared: PreparedScopedCapability,
        now_secs: u64,
        installed: &dyn InstalledConsumerGrants,
    ) -> ScopedStoreOutcome {
        let (capability, cap_ids) = prepared.into_parts();
        // Resource-bound hardening: refuse before touching any state so a
        // pathological owner descriptor cannot inflate the index.
        if cap_ids.len() > max_declarations_for(capability.scope()) {
            return ScopedStoreOutcome::TooManyDeclarations;
        }
        let scope = capability.scope().clone();
        let key = (scope.clone(), capability.provider().clone());
        // Read the stored expiry before the store consumes the record; the store
        // keys its `StoredEntry` off this exact `expires_at()`, so expiry tracking
        // and the store agree on every deadline.
        let expires_at = capability.expires_at();
        let report = self.store.ingest(capability, now_secs, installed);
        let mut global = BTreeSet::new();
        let mut owner = BTreeSet::new();
        // Demotions from the internal capacity sweep are disjoint from the
        // incoming key; drop them from the index (and dirty their caps) first.
        for swept in &report.swept_live {
            note_removed_record(&self.index, swept, &mut global, &mut owner);
            self.index.remove_record(swept);
            self.forget_live_expiry(swept);
        }
        match report.outcome {
            ScopedStoreOutcome::Inserted => {
                note_caps(&scope, &cap_ids, &mut global, &mut owner);
                // Only a record that occupies a capability bucket can change a
                // query result, so only it gates the exact-expiry timer.
                let declares = !cap_ids.is_empty();
                self.index.insert_record(key.clone(), cap_ids);
                if declares {
                    self.track_live_expiry(&key, expires_at);
                }
            }
            ScopedStoreOutcome::Updated => {
                // Dirty the union of the old and new declarations — the query
                // trusts the index, so both the vacated and the new buckets moved.
                note_removed_record(&self.index, &key, &mut global, &mut owner);
                note_caps(&scope, &cap_ids, &mut global, &mut owner);
                let declares = !cap_ids.is_empty();
                self.index.replace_record(key.clone(), cap_ids);
                // Move the record onto its (possibly new) expiry; a revival from a
                // tombstone had no prior slot, an in-place update releases the old.
                // An update that drops the record's last declaration leaves the
                // tracked set entirely.
                if declares {
                    self.track_live_expiry(&key, expires_at);
                } else {
                    self.forget_live_expiry(&key);
                }
            }
            // `TooManyDeclarations` is returned early above and never produced by
            // the raw store, so it cannot appear here; listed for exhaustiveness.
            ScopedStoreOutcome::Stale
            | ScopedStoreOutcome::RejectedPublic
            | ScopedStoreOutcome::AtCapacity
            | ScopedStoreOutcome::TooManyDeclarations => {}
        }
        self.record_change(&global, &owner);
        report.outcome
    }

    /// Sweep expired records, dropping every demoted key from the index. Returns
    /// how many LIVE capabilities were dropped this call.
    pub fn sweep_expired(&mut self, now_secs: u64) -> usize {
        let removed = self.store.sweep_expired(now_secs);
        let dropped = removed.len();
        let mut global = BTreeSet::new();
        let mut owner = BTreeSet::new();
        for key in &removed {
            note_removed_record(&self.index, key, &mut global, &mut owner);
        }
        self.record_change(&global, &owner);
        for key in &removed {
            self.index.remove_record(key);
            self.forget_live_expiry(key);
        }
        dropped
    }

    /// Dirty the capabilities whose provider set changed because a
    /// revocation FLOOR ROSE (OLB-2A.3.3).
    ///
    /// A floor raise retracts a stored record the instant it lands — queries
    /// already apply `is_current` freshly, so a record admitted against a
    /// membership generation now below its provider's floor stops being returned
    /// with no re-announce and no sweep. That retraction moves a capability's
    /// visible provider set WITHOUT any store mutation, so until this landed it
    /// advanced no generation, dirtied nothing, and woke nobody: a consumer holding
    /// a projection kept serving a provider the org had just revoked until
    /// something unrelated happened to move the store. Handling it here is the
    /// third and last source that makes the generations track the QUERY-VISIBLE
    /// set, alongside store mutation and exact expiry.
    ///
    /// Each raised `(org, provider, floor)` reaches exactly that provider's records
    /// through the FLOOR-VISIBLE reverse index — never a scan of the live set — and
    /// a record is dirtied only on the TRANSITION out of visibility: it must still
    /// be floor-visible, its owning org must match the raise, and its admitted
    /// membership generation must now fall below the floor. The org and generation
    /// are read from the STORED record, so this cannot dirty on a stale cached copy.
    /// Returns how many records this raise retracted.
    ///
    /// Measuring against the floor-visible set — not the live set — is what makes
    /// this IDEMPOTENT (Kyra OLB-2A.3.3). A record leaves that set the once, when
    /// the first raise hides it, so each of these is a structural no-op rather than
    /// a second generation advance and a spurious wake:
    ///
    /// - a repeated or equal raise;
    /// - an INCREMENTAL raise over an already-hidden row (floor 6 then 7 against an
    ///   admitted generation of 5);
    /// - an install-snapshot reconciliation replaying floors the callback already
    ///   applied, in either order, and an equal or dominating store replacement;
    /// - the row's eventual expiry or capacity demotion (see
    ///   [`note_removed_record`]).
    ///
    /// Store membership, `declarations_by_record`, and `owner_by_capability` are
    /// deliberately UNCHANGED: the retracted row is still a live row that the
    /// read-time currentness filter hides, and it is reclaimed by the ordinary
    /// expiry/GC path — which preserves the signed invariant that the index mirrors
    /// exactly the store's live set. Only the currentness helpers narrow: the row
    /// also leaves the exact-expiry wake metadata, because an already-invisible
    /// row's deadline can no longer produce a visible transition. A later
    /// re-announcement carrying a current certificate generation is admitted
    /// normally and reinstalls both through `replace_record`/`track_live_expiry`.
    pub(crate) fn note_floors_raised(&mut self, raised: &[(OrgId, EntityId, u32)]) -> usize {
        // Collect first: the scan borrows the index, the retraction mutates it.
        // A set, so one raise naming a provider twice retracts it once.
        let mut retract: BTreeSet<ScopedKey> = BTreeSet::new();
        for (org, provider, floor) in raised {
            let Some(keys) = self.index.floor_visible_by_provider.get(provider) else {
                continue;
            };
            for key in keys {
                let Some(record) = self.store.live_record(key) else {
                    continue;
                };
                // The same boundary the query-time filter applies, so the source
                // and the read agree on exactly which records went invisible.
                if record.owner_org() != org || record.provider_cert_generation() >= *floor {
                    continue;
                }
                retract.insert(key.clone());
            }
        }
        let mut global = BTreeSet::new();
        let mut owner = BTreeSet::new();
        for key in &retract {
            // Still floor-visible here, so this dirties; the retraction below is
            // what makes every later attempt on the row silent.
            note_removed_record(&self.index, key, &mut global, &mut owner);
            self.index.retract_floor_visibility(key);
            self.forget_live_expiry(key);
        }
        self.record_change(&global, &owner);
        retract.len()
    }

    /// Dirty the capabilities whose provider set changed because a
    /// capability-grant REVOCATION landed (ORG-02).
    ///
    /// The grant-revocation counterpart of [`Self::note_floors_raised`]: query
    /// currentness already hides a record whose grant its issuer revoked, so the
    /// revocation moves a capability's visible provider set with no store
    /// mutation, and must dirty and wake exactly like a floor raise or a consumer
    /// projection keeps serving a provider whose grant was withdrawn. Only
    /// `Capability` revocations name scoped records (a dispatcher grant never
    /// authorizes discovery). A record is retracted on the transition out of the
    /// floor-visible set, so a repeated revocation or an install-snapshot replay
    /// retracts nothing twice. Grant revocations are rare, so the floor-visible
    /// set is scanned rather than indexed by grant. Returns how many records
    /// this revocation retracted.
    pub(crate) fn note_grants_revoked(&mut self, revoked: &[RevokedGrantKey]) -> usize {
        let revoked: BTreeSet<(OrgId, [u8; 32])> = revoked
            .iter()
            .filter(|(_, kind, _)| *kind == RevokedGrantKind::Capability)
            .map(|(org, _, grant_id)| (*org, *grant_id))
            .collect();
        if revoked.is_empty() {
            return 0;
        }
        let mut retract: BTreeSet<ScopedKey> = BTreeSet::new();
        for keys in self.index.floor_visible_by_provider.values() {
            for key in keys {
                let CapabilityAudienceScope::Grant { grant_id, .. } = &key.0 else {
                    continue;
                };
                let Some(record) = self.store.live_record(key) else {
                    continue;
                };
                if revoked.contains(&(*record.owner_org(), *grant_id)) {
                    retract.insert(key.clone());
                }
            }
        }
        let mut global = BTreeSet::new();
        let mut owner = BTreeSet::new();
        for key in &retract {
            note_removed_record(&self.index, key, &mut global, &mut owner);
            self.index.retract_floor_visibility(key);
            self.forget_live_expiry(key);
        }
        self.record_change(&global, &owner);
        retract.len()
    }

    /// Test-only: advance the query-visible generation and dirty `capability`
    /// exactly as a real mutation would, without constructing one.
    ///
    /// The witnesses that need a mutation to LAND between a routing snapshot and
    /// its commit pin care about the publication transition, not about which row
    /// moved — and they still drive it through the real
    /// `ScopedMutationPublication::gated_commit`, so the gate, the ordering and
    /// the watch publication are all production paths.
    ///
    /// `cfg(test)` rather than `feature = "fixtures"`: its only callers are
    /// in-crate units, and CI's gating `--lib` job does NOT enable `fixtures`, so
    /// a fixtures gate would silently drop those witnesses out of CI.
    #[cfg(test)]
    pub(crate) fn advance_query_visible_generation_for_test(
        &mut self,
        capability: CapabilityAuthorityId,
    ) {
        let mut global = BTreeSet::new();
        global.insert(capability);
        self.record_change(&global, &BTreeSet::new());
    }

    /// Advance the change generations and dirty streams for a mutation that
    /// touched `global` (and, where owner-scoped, `owner`) capability buckets.
    /// Empty sets are a no-op — a mutation that changed the store's live set but
    /// no query-visible capability bucket (e.g. a record declaring nothing)
    /// advances neither generation. The owner stream is a subset of the global
    /// stream, so valid grant-audience churn never advances the owner generation.
    fn record_change(
        &mut self,
        global: &BTreeSet<CapabilityAuthorityId>,
        owner: &BTreeSet<CapabilityAuthorityId>,
    ) {
        if !global.is_empty() {
            self.revision = self.advance_revision(self.revision);
            self.pending_global.mark(global);
        }
        if !owner.is_empty() {
            self.owner_revision = self.advance_revision(self.owner_revision);
            self.pending_owner.mark(owner);
        }
    }

    /// Advance a change generation, LATCHING terminally rather than wrapping
    /// (review-pass-3 §12).
    ///
    /// These two are `SourceEpoch::generation` — the routing plane's coherence
    /// token — and they are the only counters in the identity set a remote peer
    /// influences at all: every accepted scoped ingest advances one. `wrapping_add`
    /// therefore promised the one property the whole stamp discipline rests on
    /// (two different states never share an identity) and did not deliver it.
    ///
    /// Latching at `u64::MAX` makes the ceiling terminal and detectable rather
    /// than silent: `generations_exhausted` fences the routing source, so no pin
    /// can settle against a generation that can no longer distinguish states.
    /// Per-slot invalidation is unaffected — it rides the dirty streams, not the
    /// counter — so movement still colds the slots it touches; what stops is the
    /// installation of anything new, which is the fail-closed direction.
    fn advance_revision(&mut self, current: u64) -> u64 {
        match current.checked_add(1) {
            Some(next) if next != u64::MAX => next,
            _ => {
                if !self.generations_exhausted {
                    self.generations_exhausted = true;
                    tracing::error!(
                        "org scoped discovery: change-generation space exhausted; private \
                         discovery is fenced rather than reusing a generation identity"
                    );
                }
                u64::MAX
            }
        }
    }

    /// Whether either change generation has terminally latched, so a generation
    /// can no longer witness that private-discovery state moved
    /// (review-pass-3 §12).
    pub fn generations_exhausted(&self) -> bool {
        self.generations_exhausted
    }

    /// Test-only: park both change generations one advance below the ceiling, so
    /// a witness can drive the terminal transition without 2^64 ingests.
    #[cfg(test)]
    pub(crate) fn park_revisions_at_ceiling_for_test(&mut self) {
        self.revision = u64::MAX - 1;
        self.owner_revision = u64::MAX - 1;
    }

    /// Record that the tracked record at `key` now expires at `expires_at`, moving
    /// it off any prior deadline it held. An in-place update releases its old slot
    /// (the `insert` returns the prior expiry); a fresh insert, a revival from a
    /// tombstone, or a record that previously declared nothing has no prior slot.
    /// Two `BTreeMap` touches, never a scan.
    fn track_live_expiry(&mut self, key: &ScopedKey, expires_at: u64) {
        if let Some(previous) = self.expiry_by_key.insert(key.clone(), expires_at) {
            self.release_expiry_slot(previous);
        }
        *self.live_expiries.entry(expires_at).or_insert(0) += 1;
    }

    /// Drop the record at `key` from expiry tracking — a sweep or capacity-demotion
    /// moved it out of the live set, or an update dropped its last declaration. A
    /// key with no tracked expiry (a tombstone, a record that never went live, or
    /// one that declared nothing) is a no-op.
    fn forget_live_expiry(&mut self, key: &ScopedKey) {
        if let Some(previous) = self.expiry_by_key.remove(key) {
            self.release_expiry_slot(previous);
        }
    }

    /// Release one reference to `deadline`, dropping the deadline entirely once its
    /// last tracked record leaves — so [`Self::next_visible_expiry`] never reports
    /// a deadline no tracked record still holds.
    fn release_expiry_slot(&mut self, deadline: u64) {
        if let Some(count) = self.live_expiries.get_mut(&deadline) {
            *count -= 1;
            if *count == 0 {
                self.live_expiries.remove(&deadline);
            }
        }
    }

    /// The earliest expiry that can change a QUERY RESULT — the minimum over live
    /// records declaring at least one capability — or `None` when no such record
    /// exists. The node's exact-expiry timer arms to exactly this deadline; a
    /// mutation that introduces an earlier one advances a generation and so wakes
    /// the timer through the change watch, which re-reads this and re-arms. O(log
    /// n) — never a store scan.
    ///
    /// Every reported deadline is therefore one the timer is actually woken to
    /// re-arm to: a live record declaring NOTHING occupies no capability bucket, so
    /// it advances no generation and publishes no wake — reporting its deadline
    /// would name a minimum no wake can follow (Kyra OLB-2A.3.2). Such inert rows
    /// are reclaimed by the 60 s GC retention backstop instead.
    ///
    /// This is TRACKED STATE, not a wall-clock evaluation: a record whose deadline
    /// has passed still appears here until a sweep removes it (reads stay
    /// expiry-safe via the store's read-time `now < expires_at` filter, so a
    /// not-yet-swept expiry is invisible to queries regardless). A record
    /// retracted by a revocation floor leaves this set immediately, since an
    /// already-invisible row's deadline can no longer produce a visible transition.
    pub fn next_visible_expiry(&self) -> Option<u64> {
        self.live_expiries.keys().next().copied()
    }

    /// The private-discovery query-visible-set generation over EITHER partition — a
    /// read-only poll, safe to expose, useful for source recapture and
    /// publish-if-current checks. Reflects store mutations, exact expiry, and
    /// revocation-floor movement alike (see [`Self::revision`]).
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// The query-visible change generation restricted to the OWNER partition — the
    /// same three sources (store mutation, exact expiry, revocation-floor
    /// retraction) counted only over owner records.
    pub fn owner_revision(&self) -> u64 {
        self.owner_revision
    }

    /// Atomically capture the GLOBAL change stream — the current generation AND
    /// the capabilities dirtied since the last drain — leaving the stream
    /// `Clean`. One locked operation, so a consumer can never checkpoint a
    /// generation and separately miss a delta that committed between two reads
    /// (Kyra OLB-2A.2).
    ///
    /// PRIVATE TO THIS MODULE and DESTRUCTIVE (Kyra OLB-2B): its one production
    /// caller is [`PrivateDiscoveryDrain::drain`], which is obtainable only from
    /// the node's mint. Privacy is what stops an external or sibling module from
    /// opening a second drain of this stream; that exactly ONE production caller
    /// exists inside this module is a review-enforced invariant, not something
    /// privacy can prove.
    fn take_global_change_batch(&mut self) -> PrivateDiscoveryChangeBatch {
        PrivateDiscoveryChangeBatch {
            generation: self.revision,
            dirty: self.pending_global.take(),
        }
    }

    /// Atomically capture the OWNER change stream (generation + dirty), leaving
    /// it `Clean`. Module-private and destructive on the same terms as
    /// [`Self::take_global_change_batch`].
    fn take_owner_change_batch(&mut self) -> PrivateDiscoveryChangeBatch {
        PrivateDiscoveryChangeBatch {
            generation: self.owner_revision,
            dirty: self.pending_owner.take(),
        }
    }

    /// Force a stream to report `RebuildAll` on its next drain.
    ///
    /// Committed by the mint, under this state's lock, BEFORE a freshly minted
    /// drain handle is exposed (Kyra OLB-2B): an actor that drained a batch and
    /// died before applying it consumed a delta nobody applied, so a successor
    /// must not be allowed to observe a clean stream and assume it is current.
    /// Enforcing it at the mint means a successor cannot forget, and it reuses the
    /// bounded-overflow sentinel that already exists rather than adding recovery
    /// machinery.
    fn mark_rebuild_all(&mut self, stream: PrivateDiscoveryStream) {
        match stream {
            PrivateDiscoveryStream::Global => self.pending_global = DirtyCapabilities::RebuildAll,
            PrivateDiscoveryStream::Owner => self.pending_owner = DirtyCapabilities::RebuildAll,
        }
    }

    /// Owner-scoped private providers declaring `capability` (or every owner
    /// record when `None`), each paired with its provider entity, freshness-
    /// filtered.
    ///
    /// For a specific capability this is a SINGLE indexed bucket lookup —
    /// `owner_by_capability[cap]` — then a fresh expiry and revocation-floor
    /// currentness filter on each hit, with no descriptor decode and no visit to
    /// any unrelated (e.g. grant) scope. The `None` path (a test seam) enumerates
    /// every owner record via the store scan. Results are ordered
    /// deterministically (by scope, then provider).
    pub fn find_owner_private_providers(
        &self,
        capability: Option<&CapabilityAuthorityId>,
        now_secs: u64,
        floors: &OrgRevocationState,
    ) -> Vec<(PrivateCapabilityProvider, EntityId)> {
        let Some(cap) = capability else {
            return self
                .store
                .find_owner_private_capabilities(now_secs, floors, |_| true)
                .into_iter()
                .map(|c| {
                    (
                        PrivateCapabilityProvider::from_verified(c),
                        c.provider().clone(),
                    )
                })
                .collect();
        };
        let mut out = Vec::new();
        let Some(keys) = self.index.owner_by_capability.get(cap) else {
            return out;
        };
        for key in keys {
            let Some(rec) = self.store.live_record(key) else {
                continue;
            };
            if now_secs < rec.expires_at() && is_current(rec, floors) {
                out.push((
                    PrivateCapabilityProvider::from_verified(rec),
                    rec.provider().clone(),
                ));
            }
        }
        out
    }

    /// Providers for EXACTLY one authority scope and capability (OLB-2B-E3c).
    ///
    /// Strictly NARROWER than [`Self::find_owner_private_providers`], which
    /// answers "every owner-private record declaring this capability" across every
    /// owner scope this node holds. The routing registry retains one slot per
    /// `(scope, capability)`, so its source must not return rows from a scope the
    /// slot was not keyed under — sharing rows across scopes is precisely the
    /// authority broadening the scoped slot key exists to prevent.
    ///
    /// Served from `owner_by_capability` with a scope equality filter, so there is
    /// no per-record descriptor decode and no scan of the grant plane. Freshness
    /// (expiry + revocation-floor currentness) is applied per hit, as everywhere.
    ///
    /// The GRANT plane is deliberately not served here: it binds its capability at
    /// ingest and is not capability-indexed, so answering it would mean a scan.
    /// A grant-scoped caller gets an empty result — the registry's deterministic
    /// cold outcome — and the caller counts it rather than silently treating
    /// "unserved" as "no providers".
    pub(crate) fn find_scope_exact_private_providers(
        &self,
        scope: &CapabilityAudienceScope,
        capability: &CapabilityAuthorityId,
        now_secs: u64,
        floors: &OrgRevocationState,
    ) -> Vec<PrivateCapabilityProvider> {
        if !matches!(scope, CapabilityAudienceScope::Owner { .. }) {
            return Vec::new();
        }
        let Some(keys) = self.index.owner_by_capability.get(capability) else {
            return Vec::new();
        };
        keys.iter()
            .filter(|(key_scope, _)| key_scope == scope)
            .filter_map(|key| self.store.live_record(key))
            .filter(|rec| now_secs < rec.expires_at() && is_current(rec, floors))
            .map(PrivateCapabilityProvider::from_verified)
            .collect()
    }

    /// Grant-scoped providers under `grant_id`, filtered by `predicate`.
    /// Delegates to the store scan: the granted plane binds its capability at
    /// ingest, so it is not capability-indexed here.
    pub fn find_capabilities_for_grant<F>(
        &self,
        grant_id: &[u8; 32],
        now_secs: u64,
        floors: &OrgRevocationState,
        predicate: F,
    ) -> Vec<&VerifiedScopedCapability>
    where
        F: FnMut(&VerifiedScopedCapability) -> bool,
    {
        self.store
            .find_capabilities_for_grant(grant_id, now_secs, floors, predicate)
    }

    /// Grant-scoped providers for ONE capability under `grant_id`
    /// (OLB-2B.3c-pre).
    ///
    /// The routing analogue of [`Self::find_scope_exact_private_providers`], for
    /// the plane that has no capability index: the grant partition binds its
    /// capability at ingest and is served by a store scan, so the capability
    /// narrowing happens here against `declarations_by_record` rather than by
    /// decoding descriptors at query time. That keeps the ZERO-decode rule the
    /// owner path already holds.
    ///
    /// `predicate` carries the caller's exact installed-Grant currentness check
    /// (signature and audience handle). It is a parameter rather than something
    /// computed here because the installed Grant lives on the node, not in the
    /// store, and the source must compare against the very record it stamped.
    pub(crate) fn find_grant_exact_private_providers<F>(
        &self,
        grant_id: &[u8; 32],
        capability: &CapabilityAuthorityId,
        now_secs: u64,
        floors: &OrgRevocationState,
        predicate: F,
    ) -> Vec<PrivateCapabilityProvider>
    where
        F: FnMut(&VerifiedScopedCapability) -> bool,
    {
        let declarations = &self.index.declarations_by_record;
        self.store
            .find_capabilities_for_grant(grant_id, now_secs, floors, predicate)
            .into_iter()
            .filter(|rec| {
                declarations
                    .get(&(rec.scope().clone(), rec.provider().clone()))
                    .is_some_and(|caps| caps.contains(capability))
            })
            .map(PrivateCapabilityProvider::from_verified)
            .collect()
    }

    /// Number of LIVE stored scoped capabilities (tombstones excluded).
    pub fn len(&self) -> usize {
        self.store.len()
    }

    /// Whether the store holds no LIVE scoped capabilities.
    pub fn is_empty(&self) -> bool {
        self.store.is_empty()
    }
}

/// Which private-discovery change stream a [`PrivateDiscoveryDrain`] owns. The
/// global stream carries every private partition (owner or grant); the owner
/// stream carries the owner partition only.
///
/// OLB consumes the GLOBAL stream; the provider-free org leader reconciler
/// (leader plan LS-4) consumes the OWNER stream, through its own independent
/// lease, so neither competes with the other (Kyra OLB-2B, Q4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrivateDiscoveryStream {
    Global,
    /// The owner partition only. Claimed by the node's org leader reconciler
    /// (`MeshNode::start_org_leader_reconciler`), so valid grant-audience churn
    /// never rebuilds the owner-private leader projection.
    Owner,
}

/// The single, EXCLUSIVE drain of one private-discovery change stream (OLB-2B).
///
/// A drain is DESTRUCTIVE — it leaves the stream `Clean` — so two live drainers
/// would each observe only PART of the deltas and silently lose the rest. This
/// handle is the capability that makes a second one unrepresentable:
///
/// - it has PRIVATE fields and no public constructor, so it cannot be forged —
///   [`PrivateDiscoveryDrains::mint`] is the only source;
/// - it is NOT `Clone`, so an owner cannot duplicate its own;
/// - it holds the stream's lease for as long as it lives, and releases it on drop.
///
/// It is a LEASE rather than a one-shot burn (Kyra OLB-2B, Q1/Q3). This source is
/// how a consumer learns a provider was REVOKED, so permanently stranding the
/// stream when an actor panics would turn a recoverable fault into a node that
/// never reconciles a revocation again — failing open on the very path OLB-2A.3.3
/// closed. Releasing on drop keeps the real invariant (never two concurrent
/// drainers) while letting a supervisor recover.
pub(crate) struct PrivateDiscoveryDrain {
    state: Arc<parking_lot::Mutex<ScopedDiscoveryState>>,
    stream: PrivateDiscoveryStream,
    /// The stream's claim flag, released by [`Drop`]. Shared with the mint.
    lease: Arc<AtomicBool>,
}

impl PrivateDiscoveryDrain {
    /// Atomically drain this stream's `(generation, dirty)` since the last drain,
    /// leaving it `Clean`. The ONE production caller of the module-private
    /// destructive takes.
    pub(crate) fn drain(&mut self) -> PrivateDiscoveryChangeBatch {
        let mut state = self.state.lock();
        match self.stream {
            PrivateDiscoveryStream::Global => state.take_global_change_batch(),
            PrivateDiscoveryStream::Owner => state.take_owner_change_batch(),
        }
    }
}

impl Drop for PrivateDiscoveryDrain {
    fn drop(&mut self) {
        // Release the lease so a supervisor can mint a successor. `Release` pairs
        // with the mint's `Acquire` claim, so a successor observes everything this
        // owner did before dropping.
        self.lease.store(false, Ordering::Release);
    }
}

/// Releases a claimed lease unless disarmed — so a mint that claims the stream and
/// then fails (or unwinds) before publishing its handle cannot strand the stream
/// (Kyra OLB-2B rollback guard).
struct LeaseRollback<'a> {
    lease: &'a AtomicBool,
    armed: bool,
}

impl LeaseRollback<'_> {
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for LeaseRollback<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.lease.store(false, Ordering::Release);
        }
    }
}

/// The node's mint for the private-discovery change-stream drains (OLB-2B).
///
/// Each stream has at most one live [`PrivateDiscoveryDrain`] at a time, so the
/// destructive drains have exactly one owner by construction. One mint per node,
/// and ONE supervisor is its only caller — nothing else mints.
///
/// The lease state machine:
///
/// ```text
/// Vacant
///   │  CAS claim (Acquire on success)
///   ▼
/// Minting
///   │  commit RebuildAll for the stream UNDER the state lock
///   │  construct the !Clone handle
///   │  (failure/unwind here: the rollback guard releases -> Vacant)
///   ▼
/// Held
///   │  handle dropped (normal exit or task death) -> release (Release)
///   ▼
/// Vacant
/// ```
///
/// A leaked handle (`mem::forget`) never runs `Drop`, so it strands its stream
/// permanently. That is the SAFE direction and is deliberate: the alternative —
/// reclaiming a lease whose owner may still be alive — is exactly the double-drain
/// this type exists to prevent. A supervisor observes the strand as a refused mint
/// and fences routing health rather than proceeding.
pub(crate) struct PrivateDiscoveryDrains {
    state: Arc<parking_lot::Mutex<ScopedDiscoveryState>>,
    global_lease: Arc<AtomicBool>,
    owner_lease: Arc<AtomicBool>,
}

impl PrivateDiscoveryDrains {
    /// A mint over `state` — the SAME state the ingest path, exact-expiry timer,
    /// and floor-raise callback mutate.
    ///
    /// The lease words are taken FROM the state, never created here (Kyra
    /// OLB-2B-E1 closure). Lease identity belongs to the SOURCE, not to the mint
    /// façade: constructing a second `PrivateDiscoveryDrains` over the same state
    /// yields a façade sharing the same flags, so it cannot hand out a second live
    /// drain of a stream one façade already holds. Minting fresh flags per façade
    /// would have made exclusivity a property of "only one mint is ever built" —
    /// a convention, not a structure — while both façades destructively drained
    /// one `pending_global`.
    pub(crate) fn new(state: Arc<parking_lot::Mutex<ScopedDiscoveryState>>) -> Self {
        let (global_lease, owner_lease) = {
            let held = state.lock();
            (
                held.drain_leases.global.clone(),
                held.drain_leases.owner.clone(),
            )
        };
        Self {
            state,
            global_lease,
            owner_lease,
        }
    }

    fn lease_for(&self, stream: PrivateDiscoveryStream) -> &Arc<AtomicBool> {
        match stream {
            PrivateDiscoveryStream::Global => &self.global_lease,
            PrivateDiscoveryStream::Owner => &self.owner_lease,
        }
    }

    /// Claim `stream`'s exclusive drain, or `None` if it is already held (or
    /// stranded by a leak). The two streams claim independently.
    ///
    /// A successful claim commits `RebuildAll` for the stream BEFORE the handle
    /// exists, so the successor's first drain is unconditionally a complete
    /// recapture and no delta consumed by a dead predecessor is silently lost.
    pub(crate) fn mint(&self, stream: PrivateDiscoveryStream) -> Option<PrivateDiscoveryDrain> {
        let lease = self.lease_for(stream);
        // Vacant -> Minting. `Acquire` on success pairs with a predecessor's
        // `Release` on drop.
        lease
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()?;
        let rollback = LeaseRollback { lease, armed: true };
        // Committed under the state lock, and before the handle is exposed.
        self.state.lock().mark_rebuild_all(stream);
        let drain = PrivateDiscoveryDrain {
            state: self.state.clone(),
            stream,
            lease: lease.clone(),
        };
        rollback.disarm();
        Some(drain)
    }
}

/// Query-time revocation currentness (Kyra OA3-5 closure): a stored record stays
/// visible only while its provider membership floor is still at or below the
/// generation it was admitted against. If the floor for `(owner_org, provider)`
/// has since RISEN above that generation the record is stale and must not be
/// returned — the exact `cert.generation < floor` gate the ingest path applied,
/// re-evaluated against the CURRENT floor view so a post-insert revocation
/// retracts the record without a re-announce or sweep.
///
/// ORG-02: a GRANT-scoped record is likewise current only while its grant is
/// unrevoked. Ingest verified the grant against the issuer's revocation view of
/// that instant; a capability-grant revocation applied since withdraws the
/// grant's DISCOVER authority, so the record stops being returned at once —
/// the same read-time retraction a floor raise gets. The record's `owner_org`
/// is the grant's issuer (ingest requires it), which is the org whose
/// revocations count.
fn is_current(cap: &VerifiedScopedCapability, floors: &OrgRevocationState) -> bool {
    floors.floor_for(cap.owner_org(), cap.provider()) <= cap.provider_cert_generation()
        && !grant_revoked(cap, floors)
}

/// Whether `cap` is grant-scoped and its grant has been revoked by its issuer.
fn grant_revoked(cap: &VerifiedScopedCapability, floors: &OrgRevocationState) -> bool {
    match cap.scope() {
        CapabilityAudienceScope::Grant { grant_id, .. } => {
            floors.is_grant_revoked(cap.owner_org(), RevokedGrantKind::Capability, grant_id)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::org::{OrgId, OrgKeypair, OrgRevocationBundle};
    use std::collections::BTreeMap;

    /// Fixed membership-cert generation the store fixtures are admitted against.
    /// The currentness witness raises a floor above this to retract a record.
    const FIXTURE_CERT_GEN: u32 = 5;

    /// An empty floor view — the default for tests that don't exercise
    /// query-time revocation currentness (every record admitted against
    /// [`FIXTURE_CERT_GEN`] stays visible under a floor of 0).
    fn no_floors() -> OrgRevocationState {
        OrgRevocationState::empty()
    }

    fn provider(seed: u8) -> EntityId {
        EntityId::from_bytes([seed; 32])
    }

    fn org(seed: u8) -> OrgId {
        OrgId::from_bytes([seed; 32])
    }

    fn owner_cap(provider_seed: u8, generation: u64, expires_at: u64) -> VerifiedScopedCapability {
        VerifiedScopedCapability::for_test(
            CapabilityAudienceScope::Owner {
                org_id: org(1),
                audience_handle: [0x11; 32],
            },
            provider(provider_seed),
            org(1),
            generation,
            expires_at,
            FIXTURE_CERT_GEN,
            None,
            b"owner-descriptor".to_vec(),
        )
    }

    fn grant_cap(
        grant_id: [u8; 32],
        provider_seed: u8,
        generation: u64,
        expires_at: u64,
    ) -> VerifiedScopedCapability {
        VerifiedScopedCapability::for_test(
            CapabilityAudienceScope::Grant {
                grant_id,
                audience_handle: [0x22; 32],
            },
            provider(provider_seed),
            org(2),
            generation,
            expires_at,
            FIXTURE_CERT_GEN,
            Some([0x5A; 64]),
            b"grant-descriptor".to_vec(),
        )
    }

    /// A distinct provider entity per index — the `u8` `provider` seed only spans
    /// 256, too few for the cardinality flood.
    fn provider_n(index: u64) -> EntityId {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&index.to_le_bytes());
        EntityId::from_bytes(bytes)
    }

    fn owner_cap_n(
        provider_index: u64,
        generation: u64,
        expires_at: u64,
    ) -> VerifiedScopedCapability {
        VerifiedScopedCapability::for_test(
            CapabilityAudienceScope::Owner {
                org_id: org(1),
                audience_handle: [0x11; 32],
            },
            provider_n(provider_index),
            org(1),
            generation,
            expires_at,
            FIXTURE_CERT_GEN,
            None,
            b"owner-descriptor".to_vec(),
        )
    }

    /// Build a capability in an ARBITRARY scope, so a test can exercise the
    /// per-scope share (§4) rather than only the owner partition.
    fn scoped_cap_in(
        scope: CapabilityAudienceScope,
        provider_index: u64,
        generation: u64,
        expires_at: u64,
    ) -> VerifiedScopedCapability {
        VerifiedScopedCapability::for_test(
            scope,
            provider_n(provider_index),
            org(1),
            generation,
            expires_at,
            FIXTURE_CERT_GEN,
            Some([0x5Au8; 64]),
            b"granted-descriptor".to_vec(),
        )
    }

    /// OA3-5b (Kyra closure): a distinct-provider flood is bounded at
    /// MAX_ENTRIES and refused FAIL-CLOSED (`AtCapacity`) — never by evicting a
    /// known provider's unexpired high-water mark. Updates to known keys are
    /// never capacity-gated.
    #[test]
    fn ingest_bounds_cardinality_fail_closed_under_a_distinct_provider_flood() {
        let mut store = ScopedDiscoveryStore::new();
        // A single-audience flood is now bounded by the PER-SCOPE share, which
        // binds before the global cap (§4).
        let cap = ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE;
        for index in 0..cap as u64 {
            assert_eq!(
                store
                    .ingest(owner_cap_n(index, 1, 10_000), 1, &NoConsumerGrants)
                    .outcome,
                ScopedStoreOutcome::Inserted
            );
        }
        assert_eq!(store.len(), cap);
        // A further DISTINCT provider is refused; nothing is evicted (every entry
        // is in-horizon at now=1, so the fail-closed sweep frees no slot).
        assert_eq!(
            store
                .ingest(owner_cap_n(u64::MAX, 1, 10_000), 1, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::AtCapacity
        );
        assert_eq!(store.len(), cap);
        // An UPDATE to an already-known key is never capacity-gated.
        assert_eq!(
            store
                .ingest(owner_cap_n(0, 2, 10_000), 1, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Updated
        );
        assert_eq!(store.len(), cap);
    }

    /// §4 — exhausting ONE audience must not deny any other.
    ///
    /// `MAX_ENTRIES` alone is a bound that is correct in isolation and does not
    /// compose: owner discovery and every installed grant shared one 8192-slot
    /// pool, so a single grantor org — which owns its org key and mints
    /// provider certificates for free — could fill the whole store under one
    /// DISCOVER grant and lock this node out of its OWN owner-scoped
    /// capabilities.
    ///
    /// That became reachable when eviction was (correctly) removed for the
    /// rollback-preservation fix: the earlier evict-to-low-water version
    /// self-healed, fail-closed does not.
    #[test]
    fn one_exhausted_scope_never_denies_another() {
        let mut store = ScopedDiscoveryStore::new();
        let hostile = CapabilityAudienceScope::Grant {
            grant_id: [0x7Au8; 32],
            audience_handle: [0x7Bu8; 32],
        };

        // A hostile grantor fills its entire share.
        for index in 0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE as u64 {
            assert_eq!(
                store
                    .ingest(
                        scoped_cap_in(hostile.clone(), index, 1, 10_000),
                        1,
                        &AllInstalled
                    )
                    .outcome,
                ScopedStoreOutcome::Inserted
            );
        }
        assert_eq!(
            store
                .ingest(
                    scoped_cap_in(hostile.clone(), u64::MAX, 1, 10_000),
                    1,
                    &AllInstalled
                )
                .outcome,
            ScopedStoreOutcome::AtCapacity,
            "the hostile scope must be capped at its own share",
        );

        // The owner partition is untouched and still admits.
        assert_eq!(
            store
                .ingest(owner_cap_n(0, 1, 10_000), 1, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Inserted,
            "a flooded grant scope must not deny owner-scoped discovery",
        );
        // As does an unrelated grant.
        let other = CapabilityAudienceScope::Grant {
            grant_id: [0x0Cu8; 32],
            audience_handle: [0x0Du8; 32],
        };
        assert_eq!(
            store
                .ingest(scoped_cap_in(other, 0, 1, 10_000), 1, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Inserted,
            "a flooded grant scope must not deny an unrelated grant",
        );

        // And the global cap is nowhere near reached — proving the per-scope
        // share, not the global bound, is what stopped the flood.
        assert!(store.len() < ScopedDiscoveryStore::MAX_ENTRIES);
    }

    /// review-pass-3 §10 — every intake outcome is counted, and a capacity wedge
    /// warns on the FIRST refusal rather than only once it is 1024 deep.
    #[test]
    fn intake_counters_separate_the_outcomes_and_announce_the_first_wedge() {
        let counters = ScopedIngestCounters::default();
        assert!(
            counters.note_outcome(ScopedStoreOutcome::AtCapacity),
            "the first capacity refusal must warn — a wedge announced late is a \
             wedge an operator learns about from its consequences"
        );
        for _ in 1..1024 {
            assert!(!counters.note_outcome(ScopedStoreOutcome::AtCapacity));
        }
        assert!(
            counters.note_outcome(ScopedStoreOutcome::AtCapacity),
            "and a SUSTAINED wedge re-announces rather than going quiet"
        );

        counters.note_outcome(ScopedStoreOutcome::Inserted);
        counters.note_outcome(ScopedStoreOutcome::TooManyDeclarations);
        counters.note_verify_refused();
        counters.note_verify_refused();
        counters.note_race_refused();

        let counts = counters.snapshot();
        assert_eq!(counts[0], 1, "inserted");
        assert_eq!(counts[4], 1025, "at_capacity");
        assert_eq!(counts[5], 1, "too_many_declarations");
        assert_eq!(
            counts[6], 2,
            "verify_refused — a forged-envelope storm reads as a rate here"
        );
        assert_eq!(
            counts[7], 1,
            "race_refused — a persistent one means valid announcements never land"
        );
        assert_eq!(counts[1] + counts[2] + counts[3], 0, "and nothing bled");
    }

    /// review-pass-3 §3 — the per-scope share does not compose either.
    ///
    /// `one_exhausted_scope_never_denies_another` floods ONE scope and even
    /// asserts `len() < MAX_ENTRIES`, so it proves the per-scope cap and says
    /// nothing about k>1. Eight fully-flooded grant scopes — or any mix of the
    /// up-to-256 installable grants summing to `MAX_ENTRIES` — used to exhaust
    /// the global pool, after which the first-come-first-served global guard
    /// refused every NEW owner key: a hostile grantor wedging the node's OWN
    /// new-provider discovery until restart.
    #[test]
    fn composed_grant_floods_never_deny_a_new_owner_key() {
        let mut store = ScopedDiscoveryStore::new();
        let scopes =
            ScopedDiscoveryStore::MAX_ENTRIES / ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE;
        let mut provider_index = 0u64;
        let mut admitted = 0usize;
        for scope_index in 0..scopes as u8 {
            let scope = CapabilityAudienceScope::Grant {
                grant_id: [0xA0 ^ scope_index; 32],
                audience_handle: [0xB0 ^ scope_index; 32],
            };
            for _ in 0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE {
                let outcome = store
                    .ingest(
                        scoped_cap_in(scope.clone(), provider_index, 1, 10_000),
                        1,
                        &AllInstalled,
                    )
                    .outcome;
                provider_index += 1;
                if matches!(outcome, ScopedStoreOutcome::Inserted) {
                    admitted += 1;
                }
            }
        }
        assert_eq!(
            admitted,
            ScopedDiscoveryStore::MAX_ENTRIES - ScopedDiscoveryStore::OWNER_RESERVED_ENTRIES,
            "grant scopes COLLECTIVELY stop at the reservation boundary, not the global cap",
        );

        // The reservation is what the owner partition is for, and it is intact.
        assert_eq!(
            store
                .ingest(owner_cap_n(0, 1, 10_000), 1, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Inserted,
            "a composed grant flood must not deny a NEW owner key",
        );
        // …and the grants cannot reach into it, however many of them there are.
        let latecomer = CapabilityAudienceScope::Grant {
            grant_id: [0xCC; 32],
            audience_handle: [0xDD; 32],
        };
        assert_eq!(
            store
                .ingest(
                    scoped_cap_in(latecomer, u64::MAX, 1, 10_000),
                    1,
                    &AllInstalled
                )
                .outcome,
            ScopedStoreOutcome::AtCapacity,
            "an unrelated grant is refused at the reserve, with its own share empty",
        );
    }

    /// A view where EVERY grant is installed — the realistic shape for a flood
    /// arriving under credentials the operator has not removed, and the one that
    /// keeps the pure capacity witnesses about caps rather than about reclamation.
    struct AllInstalled;

    impl InstalledConsumerGrants for AllInstalled {
        fn is_installed(&self, _grant_id: &[u8; 32]) -> bool {
            true
        }
    }

    /// A view where exactly the listed grants are installed.
    struct Installed(Vec<[u8; 32]>);

    impl InstalledConsumerGrants for Installed {
        fn is_installed(&self, grant_id: &[u8; 32]) -> bool {
            self.0.contains(grant_id)
        }
    }

    fn grant_scope(id: u8, handle: u8) -> CapabilityAudienceScope {
        CapabilityAudienceScope::Grant {
            grant_id: [id; 32],
            audience_handle: [handle; 32],
        }
    }

    /// review-pass-3 §3, resolved per Kyra 2026-07-27 — an uninstalled grant's
    /// rows are a RECLAIMABLE CACHE, not permanent occupancy.
    ///
    /// Removal itself evicts nothing (OA3-4b2 slice 4 stays authoritative, and
    /// its integration witness is untouched). The wedge is closed at the other
    /// end: once the credential is gone the rows are disposable, so a valid
    /// admission that would otherwise hit `AtCapacity` reclaims them instead.
    ///
    /// One credential floods the whole non-owner budget through several audience
    /// handles — each handle is a distinct scope with its own per-scope share, so
    /// this is a single grant reaching the GLOBAL ceiling, which is exactly the
    /// wedge shape.
    #[test]
    fn a_dormant_grants_rows_are_reclaimed_before_at_capacity() {
        let mut store = ScopedDiscoveryStore::new();
        let hostile_id = [0x7A; 32];
        let live_id = [0x0C; 32];
        let live = grant_scope(0x0C, 0x0D);
        let non_owner_ceiling =
            ScopedDiscoveryStore::MAX_ENTRIES - ScopedDiscoveryStore::OWNER_RESERVED_ENTRIES;

        let mut provider_index = 0u64;
        let mut handle = 0u8;
        while store.entries.len() < non_owner_ceiling {
            let scope = CapabilityAudienceScope::Grant {
                grant_id: hostile_id,
                audience_handle: [handle; 32],
            };
            for _ in 0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE {
                if store.entries.len() >= non_owner_ceiling {
                    break;
                }
                store.ingest(
                    scoped_cap_in(scope.clone(), provider_index, 1, u64::MAX),
                    1,
                    &AllInstalled,
                );
                provider_index += 1;
            }
            handle += 1;
        }
        let occupied = store.entries.len();
        assert_eq!(occupied, non_owner_ceiling, "the non-owner budget is full");

        // While the credential is INSTALLED those rows are untouchable: another
        // grant key is refused rather than reclaiming a live grant's rows.
        assert_eq!(
            store
                .ingest(
                    scoped_cap_in(live.clone(), 9_000, 1, u64::MAX),
                    1,
                    &AllInstalled
                )
                .outcome,
            ScopedStoreOutcome::AtCapacity,
            "rows of an INSTALLED grant are never reclaimed for another key",
        );
        assert_eq!(store.entries.len(), occupied, "and nothing was taken");

        // The operator uninstalls the hostile credential. That evicts nothing…
        assert_eq!(
            store.entries.len(),
            occupied,
            "removal is a read-time filter — the rows are still stored",
        );
        // …but the same admission now succeeds by reclaiming dormant occupancy.
        let report = store.ingest(
            scoped_cap_in(live, 9_000, 1, u64::MAX),
            1,
            &Installed(vec![live_id]),
        );
        assert_eq!(
            report.outcome,
            ScopedStoreOutcome::Inserted,
            "a dormant grant's rows are reclaimed before AtCapacity",
        );
        assert_eq!(
            report.swept_live.len(),
            1,
            "MINIMAL: exactly one dormant row was freed to admit one key; got {:?}",
            report.swept_live.len(),
        );
        assert!(
            report.swept_live.iter().all(|key| matches!(
                &key.0,
                CapabilityAudienceScope::Grant { grant_id, .. } if grant_id == &hostile_id
            )),
            "and only the dormant grant's rows were taken",
        );
    }

    /// The owner partition is never reclaimed for another key's benefit — the
    /// same reservation `OWNER_RESERVED_ENTRIES` enforces from the other side.
    #[test]
    fn owner_rows_are_never_reclaimed_for_a_grant_admission() {
        let mut store = ScopedDiscoveryStore::new();
        let dormant = grant_scope(0x11, 0x12);
        // Fill the OWNER partition to its per-scope share with unexpiring rows.
        for index in 0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE as u64 {
            store.ingest(owner_cap_n(index, 1, u64::MAX), 1, &NoConsumerGrants);
        }
        let owner_occupancy = store.len();
        assert_eq!(owner_occupancy, ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE);

        // A grant admission under no pressure must not touch them…
        store.ingest(
            scoped_cap_in(dormant.clone(), 1, 1, u64::MAX),
            1,
            &NoConsumerGrants,
        );
        assert_eq!(
            store.len(),
            owner_occupancy + 1,
            "owner rows are not candidates for reclamation at any pressure",
        );
    }

    /// Reclaiming only TOMBSTONES frees capacity without fabricating a
    /// visible-provider transition: nothing is reported through `swept_live`, so
    /// no capability is dirtied and no generation moves for it.
    #[test]
    fn tombstone_only_reclamation_reports_no_provider_set_change() {
        let mut store = ScopedDiscoveryStore::new();
        let dormant = grant_scope(0x21, 0x22);
        let fresh = grant_scope(0x23, 0x24);
        // One row that expires, becoming a tombstone with a live horizon.
        store.ingest(
            scoped_cap_in(dormant.clone(), 1, 1, 10),
            1,
            &Installed(vec![[0x21; 32]]),
        );
        // Expire it into a tombstone (horizon == expires_at, so a later sweep at
        // the same instant forgets it — step 1 rather than step 2; either way the
        // point is that no LIVE row is reported).
        let report = store.ingest(scoped_cap_in(fresh, 2, 1, u64::MAX), 50, &NoConsumerGrants);
        assert_eq!(report.outcome, ScopedStoreOutcome::Inserted);
        assert!(
            report.swept_live.is_empty(),
            "an already-tombstoned row carries no live capability, so reclaiming \
             it fabricates no provider-set change; got {:?}",
            report.swept_live,
        );
    }

    /// OA3-5b (Kyra closure): capacity pressure never rolls a known provider's
    /// freshness backward. A stored gen-2 high-water survives a full-store flood,
    /// so an older gen-1 replay stays Stale (the flaw in the evict-based version).
    #[test]
    fn capacity_pressure_never_rolls_back_a_known_high_water() {
        let mut store = ScopedDiscoveryStore::new();
        // P (index 0) at generation 2, far-future expiry.
        assert_eq!(
            store
                .ingest(owner_cap_n(0, 2, 10_000), 1, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Inserted
        );
        // Fill this scope's share with distinct providers. The per-scope cap
        // (§4) binds before the global one for a single-audience flood, which
        // is the pressure this test is about.
        for index in 1..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE as u64 {
            store.ingest(owner_cap_n(index, 1, 10_000), 1, &NoConsumerGrants);
        }
        assert_eq!(store.len(), ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE);
        // A brand-new provider is refused rather than evicting P's high-water.
        assert_eq!(
            store
                .ingest(owner_cap_n(u64::MAX, 1, 10_000), 1, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::AtCapacity
        );
        // Replay P at the OLDER generation 1: still Stale — the gen-2 high-water
        // was never evicted under capacity pressure.
        assert_eq!(
            store
                .ingest(owner_cap_n(0, 1, 10_000), 1, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Stale
        );
    }

    #[test]
    fn ingest_reports_insert_update_and_stale() {
        let mut store = ScopedDiscoveryStore::new();
        assert_eq!(
            store
                .ingest(owner_cap(3, 1, 1000), 0, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Inserted
        );
        // Newer generation for the same (scope, provider) updates.
        assert_eq!(
            store
                .ingest(owner_cap(3, 2, 1000), 0, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Updated
        );
        // Older-or-equal generation is stale and ignored.
        assert_eq!(
            store
                .ingest(owner_cap(3, 2, 1000), 0, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Stale
        );
        assert_eq!(
            store
                .ingest(owner_cap(3, 1, 1000), 0, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Stale
        );
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn public_scope_is_refused() {
        let mut store = ScopedDiscoveryStore::new();
        let public = VerifiedScopedCapability::for_test(
            CapabilityAudienceScope::Public,
            provider(3),
            org(1),
            1,
            1000,
            FIXTURE_CERT_GEN,
            None,
            b"x".to_vec(),
        );
        assert_eq!(
            store.ingest(public, 0, &NoConsumerGrants).outcome,
            ScopedStoreOutcome::RejectedPublic
        );
        assert!(store.is_empty());
    }

    /// Perf audit 93: the grant query reads one grant's key range, so the range
    /// has to hold every entry of that grant and nothing of its neighbours —
    /// grant ids one bit apart, audience handles and providers at both
    /// extremes.
    #[test]
    fn a_grant_query_reads_exactly_its_own_range() {
        let mut store = ScopedDiscoveryStore::new();
        let mut grant = [0x40; 32];
        grant[31] = 0x10;
        let mut below = grant;
        below[31] = 0x0F;
        let mut above = grant;
        above[31] = 0x11;
        let cap = |grant_id: [u8; 32], handle: u8, provider_byte: u8| {
            VerifiedScopedCapability::for_test(
                CapabilityAudienceScope::Grant {
                    grant_id,
                    audience_handle: [handle; 32],
                },
                provider(provider_byte),
                org(2),
                1,
                1000,
                FIXTURE_CERT_GEN,
                Some([0x5A; 64]),
                b"grant-descriptor".to_vec(),
            )
        };
        for (handle, provider_byte) in [(0x00, 0x00), (0x00, 0xFF), (0xFF, 0x00), (0xFF, 0xFF)] {
            for id in [below, grant, above] {
                store.ingest(cap(id, handle, provider_byte), 0, &NoConsumerGrants);
            }
        }
        store.ingest(owner_cap(3, 1, 1000), 0, &NoConsumerGrants);
        assert_eq!(store.len(), 13);

        for id in [below, grant, above] {
            let found = store.find_capabilities_for_grant(&id, 0, &no_floors(), |_| true);
            assert_eq!(found.len(), 4, "every entry of the grant, and only those");
            assert!(found.iter().all(|c| matches!(
                c.scope(),
                CapabilityAudienceScope::Grant { grant_id, .. } if *grant_id == id
            )));
        }
    }

    #[test]
    fn owner_and_grant_partitions_are_mutually_invisible() {
        let mut store = ScopedDiscoveryStore::new();
        let grant_x = [0xAA; 32];
        let grant_y = [0xBB; 32];
        store.ingest(owner_cap(3, 1, 1000), 0, &NoConsumerGrants);
        store.ingest(grant_cap(grant_x, 4, 1, 1000), 0, &NoConsumerGrants);
        store.ingest(grant_cap(grant_y, 5, 1, 1000), 0, &NoConsumerGrants);
        assert_eq!(store.len(), 3);

        // The grant-X query sees only grant-X providers — not owner, not grant-Y.
        let x = store.find_capabilities_for_grant(&grant_x, 0, &no_floors(), |_| true);
        assert_eq!(x.len(), 1);
        assert_eq!(x[0].provider(), &provider(4));

        // The grant-Y query sees only grant-Y.
        let y = store.find_capabilities_for_grant(&grant_y, 0, &no_floors(), |_| true);
        assert_eq!(y.len(), 1);
        assert_eq!(y[0].provider(), &provider(5));

        // The owner query sees only the owner entry — no grants.
        let owner = store.find_owner_private_capabilities(0, &no_floors(), |_| true);
        assert_eq!(owner.len(), 1);
        assert_eq!(owner[0].provider(), &provider(3));

        // A grant query for an unknown grant sees nothing.
        assert!(store
            .find_capabilities_for_grant(&[0xCC; 32], 0, &no_floors(), |_| true)
            .is_empty());
    }

    #[test]
    fn predicate_filters_within_a_partition() {
        let mut store = ScopedDiscoveryStore::new();
        let grant = [0xAA; 32];
        store.ingest(grant_cap(grant, 4, 1, 1000), 0, &NoConsumerGrants);
        store.ingest(grant_cap(grant, 5, 1, 1000), 0, &NoConsumerGrants);
        // Predicate selecting only provider(5).
        let hits = store
            .find_capabilities_for_grant(&grant, 0, &no_floors(), |c| c.provider() == &provider(5));
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].provider(), &provider(5));
    }

    #[test]
    fn distinct_providers_under_one_grant_coexist() {
        let mut store = ScopedDiscoveryStore::new();
        let grant = [0xAA; 32];
        store.ingest(grant_cap(grant, 4, 1, 1000), 0, &NoConsumerGrants);
        store.ingest(grant_cap(grant, 5, 1, 1000), 0, &NoConsumerGrants);
        assert_eq!(
            store
                .find_capabilities_for_grant(&grant, 0, &no_floors(), |_| true)
                .len(),
            2
        );
    }

    #[test]
    fn sweep_removes_only_expired_entries() {
        let mut store = ScopedDiscoveryStore::new();
        store.ingest(owner_cap(3, 1, 1000), 0, &NoConsumerGrants); // expires 1000
        store.ingest(grant_cap([0xAA; 32], 4, 1, 5000), 0, &NoConsumerGrants); // expires 5000
                                                                               // At t=2000 the owner entry (expires 1000) is gone; the grant survives.
        assert_eq!(store.sweep_expired(2000).len(), 1);
        assert_eq!(store.len(), 1);
        assert!(store
            .find_owner_private_capabilities(2000, &no_floors(), |_| true)
            .is_empty());
        assert_eq!(
            store
                .find_capabilities_for_grant(&[0xAA; 32], 2000, &no_floors(), |_| true)
                .len(),
            1
        );
    }

    #[test]
    fn queries_exclude_expired_entries_before_any_sweep() {
        // Expiry safety is a property of the QUERY, not of remembering to sweep.
        let mut store = ScopedDiscoveryStore::new();
        let grant = [0xAA; 32];
        store.ingest(grant_cap(grant, 4, 1, 1000), 0, &NoConsumerGrants); // expires 1000
        assert_eq!(
            store
                .find_capabilities_for_grant(&grant, 500, &no_floors(), |_| true)
                .len(),
            1,
            "visible before expiry"
        );
        assert!(
            store
                .find_capabilities_for_grant(&grant, 2000, &no_floors(), |_| true)
                .is_empty(),
            "excluded past expiry even with no sweep",
        );
    }

    #[test]
    fn a_swept_newer_generation_cannot_be_revived_by_an_older_one() {
        // gen1 (long TTL) then gen2 (newer, short TTL). gen2 expires and is swept,
        // but the older gen1 envelope is still in-window — replaying it must NOT
        // revive the key (the generation high-water survives the sweep).
        let mut store = ScopedDiscoveryStore::new();
        let grant = [0xAA; 32];
        store.ingest(grant_cap(grant, 4, 1, 5000), 0, &NoConsumerGrants); // gen 1, expires 5000
        assert_eq!(
            store
                .ingest(grant_cap(grant, 4, 2, 2000), 0, &NoConsumerGrants)
                .outcome, // gen 2, expires 2000
            ScopedStoreOutcome::Updated
        );
        // Sweep at t=3000: gen 2's live capability (expired at 2000) becomes a
        // tombstone; the watermark (max expiry seen = 5000) is retained.
        store.sweep_expired(3000);
        assert!(store
            .find_capabilities_for_grant(&grant, 3000, &no_floors(), |_| true)
            .is_empty());
        // Replay the OLDER generation 1 (still unexpired at 3000): refused.
        assert_eq!(
            store
                .ingest(grant_cap(grant, 4, 1, 5000), 0, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Stale
        );
        assert!(store
            .find_capabilities_for_grant(&grant, 3000, &no_floors(), |_| true)
            .is_empty());
    }

    /// A revocation state that floors `(org_kp's org, member)` at `floor`, built
    /// through a real signed bundle so `floor_for` keys it exactly the way the
    /// ingest path does. Used by the currentness witness.
    fn floor_state(org_kp: &OrgKeypair, member: &EntityId, floor: u32) -> OrgRevocationState {
        let mut floors_map = BTreeMap::new();
        floors_map.insert(member.clone(), floor);
        let bundle = OrgRevocationBundle::try_issue(org_kp, &floors_map).expect("issue bundle");
        let mut state = OrgRevocationState::empty();
        state.merge_bundle(&bundle);
        state
    }

    /// OA3-5 (Kyra closure) — query-time revocation CURRENTNESS: a record
    /// admitted against a membership generation becomes non-queryable the instant
    /// the provider's revocation floor rises above that generation, with no
    /// re-announce and no sweep. A floor at exactly the admitted generation still
    /// returns the record (the ingest gate is `cert.generation < floor`, so
    /// equality is admissible); one generation higher retracts it. The entry
    /// stays physically stored — retraction is a read-time filter, not eviction.
    #[test]
    fn a_raised_provider_floor_retracts_a_stored_record_at_query_time() {
        // The floor is keyed by the ISSUING org's derived id, so the stored
        // record must carry that same org (not the synthetic `org(n)` fixtures).
        let org_kp = OrgKeypair::from_bytes([7u8; 32]);
        let org_id = org_kp.org_id();
        let member = EntityId::from_bytes([9u8; 32]);

        let mut store = ScopedDiscoveryStore::new();
        store.ingest(
            VerifiedScopedCapability::for_test(
                CapabilityAudienceScope::Owner {
                    org_id,
                    audience_handle: [0x11; 32],
                },
                member.clone(),
                org_id,
                1,
                10_000,
                FIXTURE_CERT_GEN,
                None,
                b"owner-descriptor".to_vec(),
            ),
            0,
            &NoConsumerGrants,
        );

        // Visible under the empty floor view it was admitted against.
        assert_eq!(
            store
                .find_owner_private_capabilities(0, &no_floors(), |_| true)
                .len(),
            1
        );

        // A floor at EXACTLY the admitted generation is still current.
        let floor_at = floor_state(&org_kp, &member, FIXTURE_CERT_GEN);
        assert_eq!(
            store
                .find_owner_private_capabilities(0, &floor_at, |_| true)
                .len(),
            1,
            "a floor equal to the admitted generation keeps the record"
        );

        // Raise the floor ABOVE the admitted generation: the record disappears
        // immediately from the owner-scoped query.
        let floor_above = floor_state(&org_kp, &member, FIXTURE_CERT_GEN + 1);
        assert!(
            store
                .find_owner_private_capabilities(0, &floor_above, |_| true)
                .is_empty(),
            "a floor above the admitted generation retracts the record at query time"
        );

        // Retraction is a read-time filter, not an eviction: the entry is still
        // physically present (a fresh higher-generation cert could revive it).
        assert_eq!(store.len(), 1);
    }

    // ----- OLB-2A: the indexed `ScopedDiscoveryState` -----

    use crate::adapter::net::behavior::capability::CapabilitySet;
    use crate::adapter::net::behavior::org_scoped_ingest::PreparedScopedCapability;

    /// The single owner scope the owner fixtures live in.
    fn owner_scope() -> CapabilityAudienceScope {
        CapabilityAudienceScope::Owner {
            org_id: org(1),
            audience_handle: [0x11; 32],
        }
    }

    /// The capability-authority id a service tag is indexed under.
    fn cap_id(tag: &str) -> CapabilityAuthorityId {
        CapabilityAuthorityId::for_tag(tag)
    }

    /// A real canonical descriptor declaring `tags`, decoded once at ingest
    /// exactly as the production path does.
    fn descriptor(tags: &[&str]) -> Vec<u8> {
        let mut caps = CapabilitySet::new();
        for t in tags {
            caps = caps.add_tag(*t);
        }
        caps.to_bytes_compact()
    }

    fn owner_cap_declaring(
        provider_seed: u8,
        generation: u64,
        expires_at: u64,
        tags: &[&str],
    ) -> VerifiedScopedCapability {
        VerifiedScopedCapability::for_test(
            owner_scope(),
            provider(provider_seed),
            org(1),
            generation,
            expires_at,
            FIXTURE_CERT_GEN,
            None,
            descriptor(tags),
        )
    }

    /// Like [`owner_cap_declaring`] but with a `u64`-indexed provider, for fills
    /// wider than the 256 the `u8` seed spans.
    fn owner_cap_declaring_n(
        provider_index: u64,
        generation: u64,
        expires_at: u64,
        tags: &[&str],
    ) -> VerifiedScopedCapability {
        VerifiedScopedCapability::for_test(
            owner_scope(),
            provider_n(provider_index),
            org(1),
            generation,
            expires_at,
            FIXTURE_CERT_GEN,
            None,
            descriptor(tags),
        )
    }

    /// Ingest through the indexed state as production does: prepare the verified
    /// record (decoding its declarations once and binding them) then ingest.
    fn ingest_indexed(
        state: &mut ScopedDiscoveryState,
        cap: VerifiedScopedCapability,
        now: u64,
    ) -> ScopedStoreOutcome {
        state.ingest(
            PreparedScopedCapability::prepare(cap),
            now,
            &NoConsumerGrants,
        )
    }

    /// The indexed owner query returns exactly the providers that declared the
    /// asked-for capability — a bucket lookup with no descriptor decode, across a
    /// multi-provider store.
    #[test]
    fn indexed_owner_query_matches_only_the_declared_capability() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        ingest_indexed(
            &mut state,
            owner_cap_declaring(4, 1, 10_000, &["nrpc:b"]),
            0,
        );

        let a = state.find_owner_private_providers(Some(&cap_id("nrpc:a")), 0, &no_floors());
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].0.provider, provider(3));

        let b = state.find_owner_private_providers(Some(&cap_id("nrpc:b")), 0, &no_floors());
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].0.provider, provider(4));

        assert!(state
            .find_owner_private_providers(Some(&cap_id("nrpc:none")), 0, &no_floors())
            .is_empty());
    }

    /// A provider whose descriptor declares several tags is indexed under each.
    #[test]
    fn a_multi_tag_owner_record_is_indexed_under_every_capability() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a", "nrpc:b"]),
            0,
        );
        assert_eq!(
            state
                .find_owner_private_providers(Some(&cap_id("nrpc:a")), 0, &no_floors())
                .len(),
            1
        );
        assert_eq!(
            state
                .find_owner_private_providers(Some(&cap_id("nrpc:b")), 0, &no_floors())
                .len(),
            1
        );
    }

    /// The load-bearing index-maintenance witness: because the query trusts the
    /// index and never re-decodes the descriptor, an `Updated` record that now
    /// declares a DIFFERENT capability must be re-indexed — the old capability
    /// must stop returning it, or the query would answer with a provider that no
    /// longer declares that capability.
    #[test]
    fn an_updated_descriptor_reindexes_the_record() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        assert_eq!(
            state
                .find_owner_private_providers(Some(&cap_id("nrpc:a")), 0, &no_floors())
                .len(),
            1
        );

        // gen 2 declares nrpc:b instead of nrpc:a.
        assert_eq!(
            ingest_indexed(
                &mut state,
                owner_cap_declaring(3, 2, 10_000, &["nrpc:b"]),
                0
            ),
            ScopedStoreOutcome::Updated
        );
        assert!(
            state
                .find_owner_private_providers(Some(&cap_id("nrpc:a")), 0, &no_floors())
                .is_empty(),
            "the old capability is re-indexed away"
        );
        assert_eq!(
            state
                .find_owner_private_providers(Some(&cap_id("nrpc:b")), 0, &no_floors())
                .len(),
            1,
            "the new capability is indexed"
        );
    }

    /// The indexed query applies fresh expiry per bucket hit — an expired record
    /// is excluded even before any sweep touches the index.
    #[test]
    fn the_indexed_owner_query_excludes_an_expired_record_before_sweep() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 1000, &["nrpc:a"]), 0);
        let a = cap_id("nrpc:a");
        assert_eq!(
            state
                .find_owner_private_providers(Some(&a), 500, &no_floors())
                .len(),
            1,
            "visible before expiry"
        );
        assert!(
            state
                .find_owner_private_providers(Some(&a), 2000, &no_floors())
                .is_empty(),
            "excluded past expiry with no sweep"
        );
    }

    /// The indexed query applies fresh revocation-floor currentness per bucket
    /// hit — a floor raised above the admitted generation retracts an indexed
    /// record at query time, no sweep needed.
    #[test]
    fn the_indexed_owner_query_applies_floor_currentness() {
        let org_kp = OrgKeypair::from_bytes([7u8; 32]);
        let org_id = org_kp.org_id();
        let member = EntityId::from_bytes([9u8; 32]);
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            VerifiedScopedCapability::for_test(
                CapabilityAudienceScope::Owner {
                    org_id,
                    audience_handle: [0x11; 32],
                },
                member.clone(),
                org_id,
                1,
                10_000,
                FIXTURE_CERT_GEN,
                None,
                descriptor(&["nrpc:a"]),
            ),
            0,
        );
        let a = cap_id("nrpc:a");
        assert_eq!(
            state
                .find_owner_private_providers(Some(&a), 0, &no_floors())
                .len(),
            1
        );
        let floor_above = floor_state(&org_kp, &member, FIXTURE_CERT_GEN + 1);
        assert!(
            state
                .find_owner_private_providers(Some(&a), 0, &floor_above)
                .is_empty(),
            "a raised floor retracts the indexed record at query time"
        );
    }

    /// `sweep_expired` reports every `(scope, provider)` key whose live capability
    /// it dropped, so the indexed layer updates in the same transaction.
    #[test]
    fn sweep_expired_reports_the_demoted_live_keys() {
        let mut store = ScopedDiscoveryStore::new();
        store.ingest(owner_cap(3, 1, 1000), 0, &NoConsumerGrants); // expires 1000
        store.ingest(grant_cap([0xAA; 32], 4, 1, 5000), 0, &NoConsumerGrants); // expires 5000
                                                                               // At t=2000 only the owner entry has expired.
        let removed = store.sweep_expired(2000);
        assert_eq!(removed, vec![(owner_scope(), provider(3))]);
    }

    /// The ingest's INTERNAL capacity sweep surfaces the live records it demoted,
    /// so they leave the index even though this ingest's own outcome is about the
    /// NEW key — the wrapper-only hole the plan flags.
    #[test]
    fn the_internal_capacity_sweep_reports_its_demotions() {
        let mut store = ScopedDiscoveryStore::new();
        // Fill the owner scope's share with entries that all expire at 1000.
        for index in 0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE as u64 {
            store.ingest(owner_cap_n(index, 1, 1000), 0, &NoConsumerGrants);
        }
        // At t=2000 a new provider trips the per-scope guard, whose internal sweep
        // demotes every expired entry; the report lists them and the freed slots
        // admit the new key.
        let report = store.ingest(owner_cap_n(u64::MAX, 1, 5000), 2000, &NoConsumerGrants);
        assert_eq!(report.outcome, ScopedStoreOutcome::Inserted);
        assert_eq!(
            report.swept_live.len(),
            ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE
        );
    }

    // ----- OLB-2A.2: change generations + affected-capability deltas -----

    fn grant_cap_declaring(
        grant_id: [u8; 32],
        provider_seed: u8,
        generation: u64,
        expires_at: u64,
        tag: &str,
    ) -> VerifiedScopedCapability {
        VerifiedScopedCapability::for_test(
            CapabilityAudienceScope::Grant {
                grant_id,
                audience_handle: [0x22; 32],
            },
            provider(provider_seed),
            org(2),
            generation,
            expires_at,
            FIXTURE_CERT_GEN,
            Some([0x5A; 64]),
            descriptor(&[tag]),
        )
    }

    fn one_cap(tag: &str) -> DirtyCapabilities {
        DirtyCapabilities::Caps([cap_id(tag)].into_iter().collect())
    }

    /// An owner ingest that changes a capability's provider set advances BOTH
    /// generations and names the capability in both delta streams; draining
    /// leaves each stream clean.
    #[test]
    fn an_owner_ingest_advances_both_generations_and_dirties_its_capability() {
        let mut state = ScopedDiscoveryState::new();
        assert_eq!(state.revision(), 0);
        assert_eq!(state.owner_revision(), 0);

        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        assert_eq!(state.revision(), 1);
        assert_eq!(state.owner_revision(), 1);
        assert_eq!(state.take_global_change_batch().dirty, one_cap("nrpc:a"));
        assert_eq!(state.take_owner_change_batch().dirty, one_cap("nrpc:a"));

        // Drained.
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean
        );
        assert_eq!(
            state.take_owner_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    /// Grant-audience churn advances the GLOBAL stream but NEVER the owner
    /// stream — an owner-private consumer is not woken by cross-org grant
    /// movement.
    #[test]
    fn grant_churn_never_advances_the_owner_stream() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            grant_cap_declaring([0xAA; 32], 4, 1, 10_000, "nrpc:g"),
            0,
        );
        assert_eq!(state.revision(), 1, "global advances");
        assert_eq!(state.owner_revision(), 0, "owner does not");
        assert_eq!(state.take_global_change_batch().dirty, one_cap("nrpc:g"));
        assert_eq!(
            state.take_owner_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    /// A Stale re-ingest advances no generation and dirties nothing.
    #[test]
    fn a_stale_ingest_advances_no_generation() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 2, 10_000, &["nrpc:a"]),
            0,
        );
        let (rev, owner_rev) = (state.revision(), state.owner_revision());
        let _ = state.take_global_change_batch().dirty;
        let _ = state.take_owner_change_batch().dirty;

        assert_eq!(
            ingest_indexed(
                &mut state,
                owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
                0
            ),
            ScopedStoreOutcome::Stale
        );
        assert_eq!(state.revision(), rev, "stale advances nothing");
        assert_eq!(state.owner_revision(), owner_rev);
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    /// An update dirties BOTH the vacated and the newly declared capability: the
    /// query trusts the index, so both buckets moved.
    #[test]
    fn an_update_dirties_the_old_and_new_capabilities() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        let _ = state.take_global_change_batch().dirty;
        let _ = state.take_owner_change_batch().dirty;

        assert_eq!(
            ingest_indexed(
                &mut state,
                owner_cap_declaring(3, 2, 10_000, &["nrpc:b"]),
                0
            ),
            ScopedStoreOutcome::Updated
        );
        let expected: std::collections::BTreeSet<_> =
            [cap_id("nrpc:a"), cap_id("nrpc:b")].into_iter().collect();
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Caps(expected)
        );
    }

    /// Expiring a record via sweep dirties its capability and advances the stream.
    #[test]
    fn a_sweep_dirties_the_expired_capability() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 1000, &["nrpc:a"]), 0);
        let rev = state.revision();
        let _ = state.take_global_change_batch().dirty;
        let _ = state.take_owner_change_batch().dirty;

        assert_eq!(state.sweep_expired(2000), 1);
        assert_eq!(state.revision(), rev + 1);
        assert_eq!(state.take_global_change_batch().dirty, one_cap("nrpc:a"));
    }

    /// Past the bound the dirty stream collapses to `RebuildAll` rather than
    /// growing an unbounded set. Each record declares ONE distinct capability
    /// (within the per-record budget), so the collapse is driven by the number of
    /// distinct dirtied capabilities across records, not one wide descriptor.
    #[test]
    fn the_delta_collapses_to_rebuild_all_past_the_bound() {
        let mut state = ScopedDiscoveryState::new();
        for i in 0..=MAX_DIRTY_CAPABILITIES as u64 {
            let tag = format!("nrpc:svc{i}");
            ingest_indexed(&mut state, owner_cap_declaring_n(i, 1, 10_000, &[&tag]), 0);
        }
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::RebuildAll
        );
    }

    /// A record declaring no capability (a non-decoding descriptor) changes the
    /// store but no query-visible bucket, so it advances no generation.
    #[test]
    fn a_record_declaring_no_capability_advances_nothing() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            VerifiedScopedCapability::for_test(
                owner_scope(),
                provider(3),
                org(1),
                1,
                10_000,
                FIXTURE_CERT_GEN,
                None,
                b"not-a-capability-set".to_vec(),
            ),
            0,
        );
        assert_eq!(state.revision(), 0);
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    // ----- OLB-2A closure (Kyra bounded review) -----

    /// The change batch captures the generation AND the dirty delta as ONE locked
    /// operation, so a consumer can never checkpoint a generation and separately
    /// miss a delta that committed between two reads (Kyra OLB-2A.2). A second
    /// drain is `Clean` at the same, monotone generation.
    #[test]
    fn the_change_batch_captures_generation_and_delta_atomically() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );

        let batch = state.take_global_change_batch();
        assert_eq!(batch.generation, state.revision());
        assert_eq!(batch.generation, 1);
        assert_eq!(batch.dirty, one_cap("nrpc:a"));

        let drained = state.take_global_change_batch();
        assert_eq!(drained.generation, 1, "generation is not reset by a drain");
        assert_eq!(drained.dirty, DirtyCapabilities::Clean);

        // The owner stream still holds its (undrained) delta at its own generation.
        let owner = state.take_owner_change_batch();
        assert_eq!(owner.generation, state.owner_revision());
        assert_eq!(owner.dirty, one_cap("nrpc:a"));
    }

    /// A record declaring more capabilities than the per-record association budget
    /// is refused FAIL-CLOSED: no store row, no index answer, and no change-stream
    /// movement (Kyra OLB-2A.1 resource hardening).
    #[test]
    fn a_record_declaring_too_many_capabilities_is_refused_fail_closed() {
        let mut state = ScopedDiscoveryState::new();
        let tags: Vec<String> = (0..=MAX_OWNER_DECLARATIONS_PER_RECORD)
            .map(|i| format!("nrpc:svc{i}"))
            .collect();
        let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();

        let outcome = ingest_indexed(&mut state, owner_cap_declaring(3, 1, 10_000, &tag_refs), 0);
        assert_eq!(outcome, ScopedStoreOutcome::TooManyDeclarations);

        assert_eq!(state.len(), 0, "no row stored");
        assert!(
            state
                .find_owner_private_providers(Some(&cap_id("nrpc:svc0")), 0, &no_floors())
                .is_empty(),
            "no index association"
        );
        assert_eq!(state.revision(), 0, "no generation advance");
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean,
            "no dirty"
        );
    }

    /// Slice 11, decision S11-2 ("gap 3b"): an OWNER record may declare up to
    /// the owner bound — a provider's whole owner-scoped set, which slice 11
    /// carries as parts — and every declaration is indexed; a GRANTED record
    /// keeps the 64 bound, its descriptor being one tag by rule. Before slice
    /// 11 an owner record of 65 services was refused, so the owner plane's
    /// real limit was 64 services however large the envelope.
    #[test]
    fn an_owner_record_may_declare_up_to_the_owner_bound_and_a_grant_record_stays_at_64() {
        let mut state = ScopedDiscoveryState::new();
        let tags: Vec<String> = (0..MAX_OWNER_DECLARATIONS_PER_RECORD)
            .map(|i| format!("nrpc:svc{i}"))
            .collect();
        let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
        let outcome = ingest_indexed(&mut state, owner_cap_declaring(3, 1, 10_000, &tag_refs), 0);
        assert_eq!(outcome, ScopedStoreOutcome::Inserted);
        for probe in ["nrpc:svc0", "nrpc:svc64", "nrpc:svc1023"] {
            assert_eq!(
                state
                    .find_owner_private_providers(Some(&cap_id(probe)), 0, &no_floors())
                    .len(),
                1,
                "{probe} is indexed"
            );
        }

        let grant_tags: Vec<String> = (0..=MAX_DECLARATIONS_PER_RECORD)
            .map(|i| format!("nrpc:g{i}"))
            .collect();
        let grant_refs: Vec<&str> = grant_tags.iter().map(String::as_str).collect();
        let granted = VerifiedScopedCapability::for_test(
            CapabilityAudienceScope::Grant {
                grant_id: [0x77; 32],
                audience_handle: [0x22; 32],
            },
            provider(4),
            org(2),
            1,
            10_000,
            FIXTURE_CERT_GEN,
            Some([0x5A; 64]),
            descriptor(&grant_refs),
        );
        assert_eq!(
            ingest_indexed(&mut state, granted, 0),
            ScopedStoreOutcome::TooManyDeclarations,
            "a granted record keeps the 64 bound"
        );
    }

    /// The internal capacity sweep's demotions flow through the WRAPPER even when
    /// the incoming key is refused `AtCapacity` (Kyra OLB-2A.2): a live row demoted
    /// to a retained tombstone leaves the owner index, advances both generations,
    /// and lands in both dirty streams.
    #[test]
    fn an_internal_capacity_demotion_is_visible_through_the_state_on_at_capacity() {
        let mut state = ScopedDiscoveryState::new();
        // Fill the owner scope's share with records carrying a LONG tombstone
        // watermark (gen 1, expiry 10_000) but a SHORT current expiry (gen 2,
        // expiry 1000); at t=2000 a sweep demotes them to RETAINED tombstones.
        for index in 0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE as u64 {
            ingest_indexed(
                &mut state,
                owner_cap_declaring_n(index, 1, 10_000, &["nrpc:a"]),
                0,
            );
            ingest_indexed(
                &mut state,
                owner_cap_declaring_n(index, 2, 1000, &["nrpc:a"]),
                0,
            );
        }
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();
        let (rev, owner_rev) = (state.revision(), state.owner_revision());
        assert_eq!(
            state
                .find_owner_private_providers(Some(&cap_id("nrpc:a")), 500, &no_floors())
                .len(),
            ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE,
            "all live before the sweep"
        );

        // A new provider at t=2000 trips the per-scope guard; its internal sweep
        // demotes every filler to a retained tombstone (watermark 10_000 > 2000),
        // so the scope stays full and the new key is refused.
        let outcome = ingest_indexed(
            &mut state,
            owner_cap_declaring_n(u64::MAX, 1, 20_000, &["nrpc:b"]),
            2000,
        );
        assert_eq!(outcome, ScopedStoreOutcome::AtCapacity);

        assert!(
            state
                .find_owner_private_providers(Some(&cap_id("nrpc:a")), 2000, &no_floors())
                .is_empty(),
            "the demoted records left the owner index"
        );
        assert_eq!(state.revision(), rev + 1, "global generation advanced");
        assert_eq!(
            state.owner_revision(),
            owner_rev + 1,
            "owner generation advanced"
        );
        assert_eq!(state.take_global_change_batch().dirty, one_cap("nrpc:a"));
        assert_eq!(state.take_owner_change_batch().dirty, one_cap("nrpc:a"));
    }

    // ----- OLB-2A.3.2: next_visible_expiry min-tracking -----

    /// An empty live set has no next expiry; an insert exposes exactly the
    /// earliest live deadline, and a later insert never hides it.
    #[test]
    fn next_visible_expiry_tracks_the_earliest_live_deadline() {
        let mut state = ScopedDiscoveryState::new();
        assert_eq!(
            state.next_visible_expiry(),
            None,
            "empty live set has no deadline"
        );

        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 5000, &["nrpc:a"]), 0);
        assert_eq!(state.next_visible_expiry(), Some(5000));

        // A LATER deadline does not move the minimum.
        ingest_indexed(&mut state, owner_cap_declaring(4, 1, 9000, &["nrpc:a"]), 0);
        assert_eq!(state.next_visible_expiry(), Some(5000));

        // An EARLIER deadline does — this is the edge the timer must re-arm to.
        ingest_indexed(&mut state, owner_cap_declaring(5, 1, 1000, &["nrpc:a"]), 0);
        assert_eq!(state.next_visible_expiry(), Some(1000));
    }

    /// An update MOVES a record's expiry contribution: a record that pushes its
    /// deadline later releases its old, earlier slot, so the minimum rises to the
    /// next live deadline instead of pinning to a deadline no live record holds.
    #[test]
    fn an_update_moves_the_records_expiry_slot() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 1000, &["nrpc:a"]), 0);
        assert_eq!(state.next_visible_expiry(), Some(1000));

        // Same provider, newer generation, later expiry: an Updated record.
        assert_eq!(
            ingest_indexed(&mut state, owner_cap_declaring(3, 2, 5000, &["nrpc:a"]), 0),
            ScopedStoreOutcome::Updated
        );
        assert_eq!(
            state.next_visible_expiry(),
            Some(5000),
            "the update released the vacated 1000 slot"
        );
    }

    /// Records sharing a deadline are reference-counted: the shared deadline
    /// survives until its LAST live holder leaves, so moving one of two records
    /// off it does not prematurely expose a later deadline.
    #[test]
    fn records_sharing_a_deadline_are_reference_counted() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 1000, &["nrpc:a"]), 0);
        ingest_indexed(&mut state, owner_cap_declaring(4, 1, 1000, &["nrpc:a"]), 0);
        assert_eq!(state.next_visible_expiry(), Some(1000));

        // Move provider 3 off 1000; provider 4 still holds it.
        ingest_indexed(&mut state, owner_cap_declaring(3, 2, 5000, &["nrpc:a"]), 0);
        assert_eq!(
            state.next_visible_expiry(),
            Some(1000),
            "provider 4 still holds the shared deadline"
        );

        // Move provider 4 off 1000 too; only 5000 remains.
        ingest_indexed(&mut state, owner_cap_declaring(4, 2, 5000, &["nrpc:a"]), 0);
        assert_eq!(state.next_visible_expiry(), Some(5000));
    }

    /// A sweep advances the next expiry to the surviving record: the swept
    /// deadline is released with the live record it belonged to, and a fully
    /// emptied live set reports no deadline.
    #[test]
    fn a_sweep_advances_next_visible_expiry_to_the_survivor() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 1000, &["nrpc:a"]), 0);
        ingest_indexed(&mut state, owner_cap_declaring(4, 1, 5000, &["nrpc:a"]), 0);
        assert_eq!(state.next_visible_expiry(), Some(1000));

        // Sweep at 2000: provider 3 (expiry 1000) is demoted; provider 4 survives.
        assert_eq!(state.sweep_expired(2000), 1);
        assert_eq!(
            state.next_visible_expiry(),
            Some(5000),
            "the swept 1000 slot was released with its live record"
        );

        // Sweep past the survivor: no live record, no deadline.
        assert_eq!(state.sweep_expired(6000), 1);
        assert_eq!(state.next_visible_expiry(), None);
    }

    /// An owner record whose descriptor declares NO capability, expiring at
    /// `expires_at`.
    fn owner_cap_declaring_nothing(
        provider_seed: u8,
        generation: u64,
        expires_at: u64,
    ) -> VerifiedScopedCapability {
        VerifiedScopedCapability::for_test(
            owner_scope(),
            provider(provider_seed),
            org(1),
            generation,
            expires_at,
            FIXTURE_CERT_GEN,
            None,
            b"not-a-capability-set".to_vec(),
        )
    }

    /// A record declaring NO capability never gates the timer: it occupies no
    /// capability bucket, so it advances no generation and publishes no wake — a
    /// deadline the timer could never be woken to re-arm to must not be reported
    /// (Kyra OLB-2A.3.2).
    #[test]
    fn a_declaration_empty_insert_does_not_gate_the_next_expiry() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring_nothing(3, 1, 500), 0);
        assert_eq!(
            state.next_visible_expiry(),
            None,
            "an inert record reports no deadline"
        );

        // A declaring record installs the only reported deadline, even though the
        // inert record above expires EARLIER.
        ingest_indexed(&mut state, owner_cap_declaring(4, 1, 5000, &["nrpc:a"]), 0);
        assert_eq!(
            state.next_visible_expiry(),
            Some(5000),
            "only the declaring record's deadline is reported"
        );
    }

    /// An update that drops a record's last declaration releases its expiry slot:
    /// the record stops occupying a capability bucket, so it stops gating the timer.
    #[test]
    fn an_update_to_no_declarations_releases_the_expiry_slot() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 1000, &["nrpc:a"]), 0);
        ingest_indexed(&mut state, owner_cap_declaring(4, 1, 5000, &["nrpc:a"]), 0);
        assert_eq!(state.next_visible_expiry(), Some(1000));

        // Provider 3 re-announces declaring nothing: it leaves the tracked set.
        assert_eq!(
            ingest_indexed(&mut state, owner_cap_declaring_nothing(3, 2, 1000), 0),
            ScopedStoreOutcome::Updated
        );
        assert_eq!(
            state.next_visible_expiry(),
            Some(5000),
            "the now-inert record released its deadline"
        );
    }

    /// An update that ADDS a first declaration installs the record's expiry slot,
    /// so a record that becomes query-visible starts gating the timer.
    #[test]
    fn an_update_to_declared_installs_the_expiry_slot() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring_nothing(3, 1, 1000), 0);
        ingest_indexed(&mut state, owner_cap_declaring(4, 1, 5000, &["nrpc:a"]), 0);
        assert_eq!(
            state.next_visible_expiry(),
            Some(5000),
            "only the declaring record gates it"
        );

        // Provider 3 re-announces WITH a declaration: its earlier deadline now
        // gates the timer.
        assert_eq!(
            ingest_indexed(&mut state, owner_cap_declaring(3, 2, 1000, &["nrpc:a"]), 0),
            ScopedStoreOutcome::Updated
        );
        assert_eq!(
            state.next_visible_expiry(),
            Some(1000),
            "becoming query-visible installed the earlier deadline"
        );
    }

    // ----- OLB-2B-E1: exclusive drain ownership + rollback-safe lease -----

    /// A state seeded with one dirtying owner record, wrapped for the mint.
    fn leased_state() -> Arc<parking_lot::Mutex<ScopedDiscoveryState>> {
        let state = Arc::new(parking_lot::Mutex::new(ScopedDiscoveryState::new()));
        {
            let mut s = state.lock();
            let prepared =
                PreparedScopedCapability::prepare(owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]));
            s.ingest(prepared, 0, &NoConsumerGrants);
        }
        state
    }

    /// Each stream leases to at most ONE live holder, and the two streams claim
    /// independently. A second claim while held is refused — that refusal is what
    /// makes a second concurrent drainer unrepresentable.
    #[test]
    fn a_stream_leases_to_one_holder_at_a_time() {
        let drains = PrivateDiscoveryDrains::new(leased_state());

        let global = drains
            .mint(PrivateDiscoveryStream::Global)
            .expect("first global claim");
        assert!(
            drains.mint(PrivateDiscoveryStream::Global).is_none(),
            "a second live claim on a held stream is refused"
        );

        // The owner stream is independent — OLB leaves it unclaimed, but the mint
        // must not couple the two.
        let owner = drains
            .mint(PrivateDiscoveryStream::Owner)
            .expect("owner claims independently");
        assert!(drains.mint(PrivateDiscoveryStream::Owner).is_none());
        drop((global, owner));
    }

    /// Two mint FAÇADES over one source cannot split a stream. Lease identity
    /// belongs to the source, not to the mint object, so exclusivity does not
    /// depend on "only one mint is ever constructed" — which would be a convention,
    /// not a structure (Kyra OLB-2B-E1 closure). Under the pre-closure code both
    /// mints succeeded while destructively draining the SAME `pending_global`.
    #[test]
    fn two_mint_facades_over_one_source_cannot_split_the_global_stream() {
        let state = leased_state();

        let a = PrivateDiscoveryDrains::new(state.clone());
        let b = PrivateDiscoveryDrains::new(state);

        let _held = a.mint(PrivateDiscoveryStream::Global).expect("first mint");

        assert!(
            b.mint(PrivateDiscoveryStream::Global).is_none(),
            "lease identity must belong to the source, not the mint façade"
        );
    }

    /// The same for the OWNER stream — and releasing through one façade makes the
    /// stream mintable through the OTHER, proving the two share one lease word
    /// rather than merely both being locked.
    #[test]
    fn mint_facades_share_one_lease_per_stream_including_release() {
        let state = leased_state();
        let a = PrivateDiscoveryDrains::new(state.clone());
        let b = PrivateDiscoveryDrains::new(state);

        let held = a.mint(PrivateDiscoveryStream::Owner).expect("first mint");
        assert!(
            b.mint(PrivateDiscoveryStream::Owner).is_none(),
            "the owner stream is exclusive across façades too"
        );

        drop(held);
        assert!(
            b.mint(PrivateDiscoveryStream::Owner).is_some(),
            "releasing through one façade frees the stream for the other — one \
             shared lease word, not two coincidentally-held ones"
        );
    }

    /// Dropping the handle RELEASES the lease, so a supervisor can mint a
    /// successor. This is the property that keeps an actor panic recoverable
    /// instead of stranding the revocation path for the node's lifetime.
    #[test]
    fn dropping_the_handle_releases_the_lease() {
        let drains = PrivateDiscoveryDrains::new(leased_state());

        let first = drains
            .mint(PrivateDiscoveryStream::Global)
            .expect("first claim");
        assert!(drains.mint(PrivateDiscoveryStream::Global).is_none());

        drop(first);
        assert!(
            drains.mint(PrivateDiscoveryStream::Global).is_some(),
            "the released lease can be reclaimed by a successor"
        );
    }

    /// A newly minted drain's FIRST batch is `RebuildAll`, committed before the
    /// handle exists. A predecessor that drained a delta and died without applying
    /// it must not leave a successor observing a clean stream and assuming it is
    /// current.
    #[test]
    fn a_minted_drain_starts_from_rebuild_all() {
        let state = leased_state();
        let drains = PrivateDiscoveryDrains::new(state.clone());

        // A predecessor drains the real delta, then dies without applying it.
        let mut predecessor = drains
            .mint(PrivateDiscoveryStream::Global)
            .expect("first claim");
        assert_eq!(
            predecessor.drain().dirty,
            DirtyCapabilities::RebuildAll,
            "even the first ever mint starts from a complete recapture"
        );
        // Its own next drain would be clean — the delta is consumed.
        assert_eq!(predecessor.drain().dirty, DirtyCapabilities::Clean);
        drop(predecessor);

        // The successor must NOT inherit that clean stream.
        let mut successor = drains
            .mint(PrivateDiscoveryStream::Global)
            .expect("successor claims");
        assert_eq!(
            successor.drain().dirty,
            DirtyCapabilities::RebuildAll,
            "a successor recaptures completely; no consumed delta is silently lost"
        );
    }

    /// The rollback guard releases a claimed lease if minting does not reach the
    /// handle — including on unwind — so a failed mint never strands the stream.
    /// A disarmed guard (the success path) leaves the claim standing.
    #[test]
    fn the_rollback_guard_releases_an_unpublished_claim() {
        // Armed and dropped == the mint failed or unwound after claiming.
        let lease = AtomicBool::new(true);
        drop(LeaseRollback {
            lease: &lease,
            armed: true,
        });
        assert!(
            !lease.load(Ordering::Acquire),
            "an armed guard releases the claim it was protecting"
        );

        // Disarmed == the handle was published and now owns the lease.
        let lease = AtomicBool::new(true);
        LeaseRollback {
            lease: &lease,
            armed: true,
        }
        .disarm();
        assert!(
            lease.load(Ordering::Acquire),
            "a disarmed guard leaves the successful claim in place"
        );

        // Unwinding through the guard releases too — the case the guard exists for.
        let lease = Arc::new(AtomicBool::new(true));
        let unwound = {
            let lease = lease.clone();
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let _rollback = LeaseRollback {
                    lease: &lease,
                    armed: true,
                };
                panic!("mint failed after claiming");
            }))
        };
        assert!(unwound.is_err(), "the mint unwound");
        assert!(
            !lease.load(Ordering::Acquire),
            "an unwinding mint releases its claim rather than stranding the stream"
        );
    }

    /// A leaked handle strands its stream — deliberately. Reclaiming a lease whose
    /// owner may still be alive is the double-drain this type exists to prevent, so
    /// stranding is the safe direction; a supervisor sees the refused mint.
    #[test]
    fn a_leaked_handle_strands_its_stream_rather_than_double_draining() {
        let drains = PrivateDiscoveryDrains::new(leased_state());
        let leaked = drains
            .mint(PrivateDiscoveryStream::Global)
            .expect("first claim");
        std::mem::forget(leaked);
        assert!(
            drains.mint(PrivateDiscoveryStream::Global).is_none(),
            "a leaked lease is never silently reclaimed into a second drainer"
        );
    }

    /// A drain routes to ITS stream: an owner ingest dirties both, so each handle
    /// reports the capability and leaves only its own stream clean.
    #[test]
    fn a_drain_routes_to_its_own_stream() {
        let state = leased_state();
        let drains = PrivateDiscoveryDrains::new(state);
        let expected = one_cap("nrpc:a");

        let mut global = drains
            .mint(PrivateDiscoveryStream::Global)
            .expect("global claim");
        // The mint forced RebuildAll; drain it away, then dirty afresh so the
        // routing assertion is about the stream and not the recapture.
        let _ = global.drain();
        {
            let mut s = global.state.lock();
            let prepared =
                PreparedScopedCapability::prepare(owner_cap_declaring(4, 1, 10_000, &["nrpc:a"]));
            s.ingest(prepared, 0, &NoConsumerGrants);
        }
        assert_eq!(global.drain().dirty, expected, "global reports its delta");
        assert_eq!(global.drain().dirty, DirtyCapabilities::Clean);

        // The owner stream was untouched by the global drain and still carries the
        // mint's RebuildAll plus the owner delta.
        let mut owner = drains
            .mint(PrivateDiscoveryStream::Owner)
            .expect("owner claim");
        assert_eq!(
            owner.drain().dirty,
            DirtyCapabilities::RebuildAll,
            "draining global did not clean owner"
        );
    }

    // ----- OLB-2A.4: maintained per-scope counts -----

    /// What `entries_in_scope` computed BEFORE OLB-2A.4 — a full scan of the entry
    /// map. The maintained count must equal this at every observable point; that
    /// equivalence is the whole correctness claim of the slice.
    fn scan_entries_in_scope(
        store: &ScopedDiscoveryStore,
        scope: &CapabilityAudienceScope,
    ) -> usize {
        store.entries.keys().filter(|(s, _)| s == scope).count()
    }

    /// Assert the maintained count agrees with the scan for every scope the store
    /// holds, and that no scope carries a stale zero row.
    fn assert_counts_match_scan(store: &ScopedDiscoveryStore) {
        let scopes: BTreeSet<CapabilityAudienceScope> =
            store.entries.keys().map(|(s, _)| s.clone()).collect();
        for scope in &scopes {
            assert_eq!(
                store.entries_in_scope(scope),
                scan_entries_in_scope(store, scope),
                "maintained count must equal the scan for {scope:?}"
            );
        }
        assert_eq!(
            store.scope_counts.len(),
            scopes.len(),
            "no scope row may outlive its last entry"
        );
        assert!(
            store.scope_counts.values().all(|c| *c > 0),
            "no scope row may sit at zero"
        );
    }

    /// The maintained per-scope count tracks the scan across every membership
    /// transition: admission of new keys in several scopes, an UPDATE (which must
    /// not double-count), a demotion to tombstone (which must KEEP the slot), and
    /// finally forgetting past the tombstone horizon (which frees it).
    #[test]
    fn the_maintained_scope_count_matches_the_scan_across_transitions() {
        let mut store = ScopedDiscoveryStore::new();
        let grant = [0xAA; 32];

        // Admissions across two distinct scopes.
        store.ingest(owner_cap(3, 1, 1000), 0, &NoConsumerGrants);
        store.ingest(owner_cap(4, 1, 5000), 0, &NoConsumerGrants);
        store.ingest(grant_cap(grant, 5, 1, 1000), 0, &NoConsumerGrants);
        assert_counts_match_scan(&store);
        assert_eq!(store.entries_in_scope(&owner_scope()), 2);

        // An UPDATE to a known key mutates in place — occupancy is unchanged.
        assert_eq!(
            store
                .ingest(owner_cap(3, 2, 1000), 0, &NoConsumerGrants)
                .outcome,
            ScopedStoreOutcome::Updated
        );
        assert_eq!(
            store.entries_in_scope(&owner_scope()),
            2,
            "an update must not grow the scope's occupancy"
        );
        assert_counts_match_scan(&store);

        // At t=2000 the short-lived entries demote to TOMBSTONES. Their watermark
        // equals their expiry, so this same sweep also forgets them.
        store.sweep_expired(2000);
        assert_counts_match_scan(&store);
        assert_eq!(
            store.entries_in_scope(&owner_scope()),
            1,
            "the forgotten key freed its slot; the survivor keeps its own"
        );

        // Sweeping past the survivor empties the store — and every scope row goes
        // with it.
        store.sweep_expired(6000);
        assert_counts_match_scan(&store);
        assert!(
            store.scope_counts.is_empty(),
            "an emptied store carries no scope rows"
        );
    }

    /// A RETAINED tombstone still occupies its scope slot. That is what stops a
    /// demoted key from being used to roll a scope's budget backward, so it is the
    /// property the maintained count must preserve, not merely a scan detail.
    #[test]
    fn a_retained_tombstone_still_occupies_its_scope_slot() {
        let mut store = ScopedDiscoveryStore::new();
        // Watermark 10_000 (generation 1) but a short current expiry (generation 2).
        store.ingest(owner_cap(3, 1, 10_000), 0, &NoConsumerGrants);
        store.ingest(owner_cap(3, 2, 1000), 0, &NoConsumerGrants);
        assert_eq!(store.entries_in_scope(&owner_scope()), 1);

        // At t=2000 it demotes to a tombstone the watermark still retains.
        store.sweep_expired(2000);
        assert_eq!(store.len(), 0, "no live capability remains");
        assert_eq!(
            store.entries_in_scope(&owner_scope()),
            1,
            "the retained tombstone still holds its slot"
        );
        assert_counts_match_scan(&store);
    }

    /// The per-scope guard still admits fail-closed off the MAINTAINED count: a
    /// scope filled to its share refuses a new key, and the refusal does not
    /// corrupt the count (a refused admission must not consume a slot).
    #[test]
    fn the_maintained_count_drives_the_fail_closed_scope_guard() {
        let mut store = ScopedDiscoveryStore::new();
        for index in 0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE as u64 {
            store.ingest(owner_cap_n(index, 1, 10_000), 0, &NoConsumerGrants);
        }
        assert_eq!(
            store.entries_in_scope(&owner_scope()),
            ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE
        );

        let refused = store.ingest(owner_cap_n(u64::MAX, 1, 10_000), 0, &NoConsumerGrants);
        assert_eq!(refused.outcome, ScopedStoreOutcome::AtCapacity);
        assert_eq!(
            store.entries_in_scope(&owner_scope()),
            ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE,
            "a refused admission consumes no slot"
        );
        assert_counts_match_scan(&store);
    }

    // ----- OLB-2A.3.3: revocation floor-raise dirtying -----

    /// A floor raise dirties EXACTLY the capabilities whose provider set it
    /// retracted, advances both generations, and leaves every other provider's
    /// capability alone — the retraction moved the query-visible set with no store
    /// mutation, so nothing else would have woken a consumer.
    #[test]
    fn a_floor_raise_dirties_only_the_retracted_providers_capabilities() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        ingest_indexed(
            &mut state,
            owner_cap_declaring(4, 1, 10_000, &["nrpc:b"]),
            0,
        );
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();
        let (rev, owner_rev) = (state.revision(), state.owner_revision());

        // Provider 3's floor rises above the generation it was admitted against.
        let retracted = state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN + 1)]);

        assert_eq!(retracted, 1, "exactly provider 3's record was retracted");
        assert_eq!(state.revision(), rev + 1, "global generation advanced");
        assert_eq!(
            state.owner_revision(),
            owner_rev + 1,
            "owner generation advanced"
        );
        assert_eq!(
            state.take_global_change_batch().dirty,
            one_cap("nrpc:a"),
            "only the retracted provider's capability is dirty"
        );
        assert_eq!(state.take_owner_change_batch().dirty, one_cap("nrpc:a"));
    }

    /// A floor at or below the admitted generation retracts nothing, so it
    /// advances no generation and dirties nothing — the same boundary the
    /// query-time filter applies (`floor <= admitted generation` stays current).
    #[test]
    fn a_floor_at_the_admitted_generation_dirties_nothing() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();
        let (rev, owner_rev) = (state.revision(), state.owner_revision());

        let retracted = state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN)]);

        assert_eq!(
            retracted, 0,
            "a floor at the admitted generation is current"
        );
        assert_eq!(state.revision(), rev, "no generation advance");
        assert_eq!(state.owner_revision(), owner_rev);
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    /// A raise naming a DIFFERENT org leaves the record alone. The reverse index is
    /// keyed by provider entity alone, so the owning-org check is load-bearing: one
    /// org must not be able to retract another org's records by raising a floor for
    /// the same entity id.
    #[test]
    fn a_floor_raise_for_another_org_retracts_nothing() {
        let mut state = ScopedDiscoveryState::new();
        // Owner fixtures are certified by org(1).
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();
        let rev = state.revision();

        let retracted = state.note_floors_raised(&[(org(9), provider(3), FIXTURE_CERT_GEN + 1)]);

        assert_eq!(retracted, 0, "a foreign org's raise retracts nothing");
        assert_eq!(state.revision(), rev, "no generation advance");
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    /// A raise retracting a GRANT record advances the global stream but never the
    /// owner stream — the same partition isolation store mutations obey.
    #[test]
    fn a_floor_raise_on_a_grant_record_never_advances_the_owner_stream() {
        let mut state = ScopedDiscoveryState::new();
        // Grant fixtures are certified by org(2).
        ingest_indexed(
            &mut state,
            grant_cap_declaring([0xAA; 32], 4, 1, 10_000, "nrpc:g"),
            0,
        );
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();
        let (rev, owner_rev) = (state.revision(), state.owner_revision());

        let retracted = state.note_floors_raised(&[(org(2), provider(4), FIXTURE_CERT_GEN + 1)]);

        assert_eq!(retracted, 1);
        assert_eq!(state.revision(), rev + 1, "global advances");
        assert_eq!(state.owner_revision(), owner_rev, "owner does not");
        assert_eq!(state.take_global_change_batch().dirty, one_cap("nrpc:g"));
        assert_eq!(
            state.take_owner_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    /// The reverse provider index is symmetric with the live set: a swept record
    /// leaves it entirely, so provider churn cannot grow it without bound. Asserted
    /// directly, because a leaked entry is invisible through the query surface —
    /// the store lookup simply finds no live record and skips it.
    #[test]
    fn the_reverse_provider_index_drops_swept_records() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 1000, &["nrpc:a"]), 0);
        ingest_indexed(&mut state, owner_cap_declaring(4, 1, 5000, &["nrpc:b"]), 0);
        assert_eq!(state.index.floor_visible_by_provider.len(), 2);

        // Sweep past provider 3 only.
        state.sweep_expired(2000);
        assert_eq!(
            state
                .index
                .floor_visible_by_provider
                .keys()
                .collect::<Vec<_>>(),
            vec![&provider(4)],
            "the swept provider left the reverse index"
        );

        // Sweep past the survivor: the reverse index empties.
        state.sweep_expired(6000);
        assert!(
            state.index.floor_visible_by_provider.is_empty(),
            "no provider entry outlives its last live record"
        );
    }

    // ----- OLB-2A.3.3 closure: floor invalidation is IDEMPOTENT (Kyra) -----

    /// An INCREMENTAL raise over an already-hidden row is a structural no-op. The
    /// transition is measured against the FLOOR-VISIBLE set, not "is it invisible
    /// under this floor" — otherwise every subsequent raise re-invalidates a record
    /// that left the query-visible set long ago.
    #[test]
    fn an_incremental_raise_over_a_hidden_row_dirties_nothing() {
        let mut state = ScopedDiscoveryState::new();
        // Admitted against FIXTURE_CERT_GEN (5).
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();

        // First raise: a genuine transition.
        assert_eq!(
            state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN + 1)]),
            1
        );
        let (rev, owner_rev) = (state.revision(), state.owner_revision());
        assert_eq!(state.take_global_change_batch().dirty, one_cap("nrpc:a"));
        assert_eq!(state.take_owner_change_batch().dirty, one_cap("nrpc:a"));

        // Second, HIGHER raise: the record was already invisible.
        assert_eq!(
            state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN + 2)]),
            0,
            "the record was already invisible below the previous floor"
        );
        assert_eq!(state.revision(), rev, "no second generation advance");
        assert_eq!(state.owner_revision(), owner_rev);
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean,
            "and no second invalidation"
        );
    }

    /// Replaying the SAME raise — an install-time snapshot reconciliation after the
    /// callback already applied it, an equal or dominating store replacement, or a
    /// duplicate entry within one batch — is a complete no-op.
    #[test]
    fn replaying_the_same_raise_is_a_complete_no_op() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();
        let raise = [(org(1), provider(3), FIXTURE_CERT_GEN + 1)];

        assert_eq!(state.note_floors_raised(&raise), 1, "the callback's pass");
        let rev = state.revision();
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();

        // The install snapshot replays every installed floor, including this one.
        assert_eq!(state.note_floors_raised(&raise), 0, "the snapshot's pass");
        assert_eq!(state.revision(), rev);
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean
        );

        // And the same row named twice inside ONE batch retracts once.
        let mut fresh = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut fresh,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        let _ = fresh.take_global_change_batch();
        let before = fresh.revision();
        assert_eq!(
            fresh.note_floors_raised(&[
                (org(1), provider(3), FIXTURE_CERT_GEN + 1),
                (org(1), provider(3), FIXTURE_CERT_GEN + 2),
            ]),
            1,
            "a duplicated provider in one batch retracts once"
        );
        assert_eq!(
            fresh.revision(),
            before + 1,
            "exactly one generation advance"
        );
    }

    /// A floor-hidden row's eventual EXPIRY is not a second visible transition: it
    /// left the query-visible set at the raise, so its sweep is silent.
    #[test]
    fn the_expiry_of_a_floor_hidden_row_dirties_nothing() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 1000, &["nrpc:a"]), 0);
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();

        assert_eq!(
            state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN + 1)]),
            1
        );
        let rev = state.revision();
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();
        assert_eq!(
            state.next_visible_expiry(),
            None,
            "a hidden row no longer gates the exact-expiry timer"
        );

        // The row is still physically live, so the sweep still reclaims it — but
        // silently.
        assert_eq!(state.sweep_expired(2000), 1, "the row is still reclaimed");
        assert_eq!(state.revision(), rev, "no second generation advance");
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    /// A floor-hidden row reclaimed under CAPACITY pressure is likewise silent.
    #[test]
    fn the_capacity_demotion_of_a_floor_hidden_row_dirties_nothing() {
        let mut state = ScopedDiscoveryState::new();
        // Fill the owner scope with long-watermark / short-expiry rows, exactly as
        // the capacity-demotion witness does.
        for index in 0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE as u64 {
            ingest_indexed(
                &mut state,
                owner_cap_declaring_n(index, 1, 10_000, &["nrpc:a"]),
                0,
            );
            ingest_indexed(
                &mut state,
                owner_cap_declaring_n(index, 2, 1000, &["nrpc:a"]),
                0,
            );
        }
        // Hide every one of them behind a floor raise.
        let raises: Vec<_> = (0..ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE as u64)
            .map(|i| (org(1), provider_n(i), FIXTURE_CERT_GEN + 1))
            .collect();
        assert_eq!(
            state.note_floors_raised(&raises),
            ScopedDiscoveryStore::MAX_ENTRIES_PER_SCOPE,
            "every filler row is hidden"
        );
        let rev = state.revision();
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();

        // A new provider trips the per-scope guard; its internal sweep demotes the
        // already-hidden fillers.
        ingest_indexed(
            &mut state,
            owner_cap_declaring_n(u64::MAX, 1, 20_000, &["nrpc:b"]),
            2000,
        );
        assert_eq!(
            state.revision(),
            rev,
            "reclaiming already-hidden rows is not a visible transition"
        );
        assert_eq!(
            state.take_global_change_batch().dirty,
            DirtyCapabilities::Clean
        );
    }

    /// A CURRENT re-announcement restores a floor-hidden row: a newer certificate
    /// generation is admitted normally, which reinstalls floor visibility and the
    /// exact-expiry metadata — so a later raise can retract it again, exactly once.
    #[test]
    fn a_current_reannouncement_restores_a_floor_hidden_row() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            owner_cap_declaring(3, 1, 10_000, &["nrpc:a"]),
            0,
        );
        assert_eq!(
            state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN + 1)]),
            1
        );
        let _ = state.take_global_change_batch();
        let _ = state.take_owner_change_batch();
        assert_eq!(state.next_visible_expiry(), None, "hidden: no deadline");

        // A newer certificate generation, above the floor, is admitted.
        let restored = VerifiedScopedCapability::for_test(
            owner_scope(),
            provider(3),
            org(1),
            2,
            10_000,
            FIXTURE_CERT_GEN + 1,
            None,
            descriptor(&["nrpc:a"]),
        );
        assert_eq!(
            ingest_indexed(&mut state, restored, 0),
            ScopedStoreOutcome::Updated
        );
        assert_eq!(
            state.next_visible_expiry(),
            Some(10_000),
            "the restored row gates the timer again"
        );
        assert_eq!(state.take_global_change_batch().dirty, one_cap("nrpc:a"));

        // The old floor no longer retracts it; a higher one does, once.
        assert_eq!(
            state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN + 1)]),
            0,
            "the restored certificate is current against the old floor"
        );
        assert_eq!(
            state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN + 2)]),
            1,
            "a higher floor retracts the restored row exactly once"
        );
        assert_eq!(
            state.note_floors_raised(&[(org(1), provider(3), FIXTURE_CERT_GEN + 3)]),
            0,
            "and not again"
        );
    }

    /// The dirtying predicate agrees with the QUERY: the same real signed floor
    /// that makes the indexed query return nothing is the one that reports the
    /// record retracted. Pins the source to the read-time filter rather than to a
    /// separately-drifting rule.
    #[test]
    fn floor_raise_dirtying_agrees_with_the_query_time_filter() {
        let org_kp = OrgKeypair::from_bytes([7u8; 32]);
        let org_id = org_kp.org_id();
        let member = EntityId::from_bytes([9u8; 32]);
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(
            &mut state,
            VerifiedScopedCapability::for_test(
                CapabilityAudienceScope::Owner {
                    org_id,
                    audience_handle: [0x11; 32],
                },
                member.clone(),
                org_id,
                1,
                10_000,
                FIXTURE_CERT_GEN,
                None,
                descriptor(&["nrpc:a"]),
            ),
            0,
        );
        let a = cap_id("nrpc:a");
        let _ = state.take_global_change_batch();

        // A floor AT the admitted generation: still queryable, and not retracted.
        let floor_at = floor_state(&org_kp, &member, FIXTURE_CERT_GEN);
        assert_eq!(
            state
                .find_owner_private_providers(Some(&a), 0, &floor_at)
                .len(),
            1,
            "still visible at the boundary"
        );
        assert_eq!(
            state.note_floors_raised(&[(org_id, member.clone(), FIXTURE_CERT_GEN)]),
            0,
            "and not reported retracted"
        );

        // One generation higher: invisible to the query, and reported retracted.
        let floor_above = floor_state(&org_kp, &member, FIXTURE_CERT_GEN + 1);
        assert!(
            state
                .find_owner_private_providers(Some(&a), 0, &floor_above)
                .is_empty(),
            "the query retracts it"
        );
        assert_eq!(
            state.note_floors_raised(&[(org_id, member, FIXTURE_CERT_GEN + 1)]),
            1,
            "and the source dirties it"
        );
        assert_eq!(state.take_global_change_batch().dirty, one_cap("nrpc:a"));
    }

    /// Expiry tracking is partition-agnostic: a GRANT record's deadline gates the
    /// next expiry exactly as an owner record's does, so the one node timer sweeps
    /// grant expiries too (the granted plane is not owner-indexed, but it still
    /// expires).
    #[test]
    fn a_grant_records_deadline_also_gates_the_next_expiry() {
        let mut state = ScopedDiscoveryState::new();
        ingest_indexed(&mut state, owner_cap_declaring(3, 1, 2000, &["nrpc:a"]), 0);
        ingest_indexed(
            &mut state,
            grant_cap_declaring([0xAA; 32], 4, 1, 800, "nrpc:g"),
            0,
        );
        assert_eq!(
            state.next_visible_expiry(),
            Some(800),
            "the earlier grant deadline gates the timer"
        );
    }
}
