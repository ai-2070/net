//! OA3-5 §3.2 — opaque scoped-announcement propagation: the outer relay frame
//! and the bounded relay dedup gate.
//!
//! A [`ScopedCapabilityAnnouncement`]
//! is flooded across the mesh so a consumer that shares the audience can
//! discover a provider it has no direct session with, WITHOUT any relay ever
//! learning the plaintext. The envelope itself stays byte-for-byte the signed
//! object OA3-2 defined; this module adds only the UNSIGNED transport wrapper (a
//! hop counter, exactly like plaintext CAP-ANN's `hop_count`) and the per-node
//! dedup state that stops a flood from looping (Kyra OA3-5 wire ruling — do NOT
//! add `hop_count` to the signed envelope).
//!
//! # §23 — "learning the plaintext" is the precise claim, and it is the only one
//!
//! A relay cannot open the descriptor: that needs the audience key, and the
//! AEAD binds provider‖owner_org‖handle‖grant_id‖generation‖expires_at, so an
//! envelope cannot be transplanted into another context either. The
//! ciphertext is padded to 256-byte buckets, so its length discloses only a
//! coarse bucket index rather than the capability name's length.
//!
//! What a relay DOES see, because routing needs it, is the envelope's
//! cleartext framing: `provider`, `owner_org`, `grant_id`, `audience_handle`,
//! `generation` and `expires_at`. `grant_id` and `audience_handle` are stable
//! for a grant's lifetime, so a relay on the path can build a persistent map
//! of WHICH providers serve WHICH cross-org grant, and the all-zero owner
//! sentinel explicitly labels owner-scoped envelopes — letting it count an
//! org's internal private-service announcements and watch their re-announce
//! cadence via `generation`.
//!
//! That is a metadata channel, not a confidentiality break, and it is
//! inherent: a relay that cannot read the routing fields cannot route. It is
//! documented here because the phrase "without any relay ever learning the
//! plaintext" is easy to read as "learning nothing", and an operator placing
//! an untrusted relay on a private-discovery path should know what that relay
//! can infer. (`grant_id` is arguably redundant with `audience_handle` on the
//! wire and could be dropped to narrow this — not done, because the ingest
//! selector keys on it and the change would be a wire break for a metadata
//! reduction, not an exposure fix.)
//!
//! # Parts envelopes: one gate slot per provider (slice 11, decision 2B)
//!
//! A version-2 (parts) envelope carries one capability part, so one provider's
//! owner set is tens of envelopes per era, each with its own relay identity.
//! Charged one gate slot each, about 22 providers of 1,024 services filled an
//! ingress link's share, and the fail-closed refusal then dropped every scoped
//! envelope on that link, legacy and granted included (review of PR #1619,
//! open item 2). The owner chose a per-provider share over larger caps.
//!
//! Every parts identity is still deduplicated globally, exactly like a legacy
//! one, but its cost is accounted differently:
//!
//! * a provider's parts envelopes share ONE slot of the gate (charged, like a
//!   legacy identity, to the ingress peer and the global cap), keyed by the
//!   cleartext `(provider, grant_id, audience_handle)` this module already
//!   documents above — the version byte says which envelopes are parts, and
//!   nothing else is read;
//! * within that share, a provider holds at most
//!   [`ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER`] identities;
//! * all parts identities together are bounded per ingress peer and in total
//!   ([`ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PEER`],
//!   [`ScopedAnnRelayGate::MAX_PART_IDENTITIES`]), so the memory a relay spends
//!   on them stays bounded whatever the senders do.
//!
//! So parts traffic costs a link one slot per provider rather than one per
//! envelope, and a peer minting providers still runs into the same per-peer
//! and global slot caps as a peer minting legacy identities, fail-closed as
//! before.
//!
//! # A full share evicts its own oldest identity (decision 1A follow-up)
//!
//! A provider whose share is full used to be refused its NEWEST identities —
//! the latest revision and the keep-alive refreshes — while its superseded
//! ones were kept, so members behind the relay saw stale state for up to the
//! retention horizon. A full share now evicts its own oldest-generation
//! identity to admit a newer one. The global and per-peer bounds stay
//! fail-closed and never evict. Why eviction is safe here when the gate's
//! global rule forbids it — "an evicted key's duplicates would be re-admitted
//! and re-flooded" — is argued at [`ScopedAnnRelayGate::admit_part`]: inside one
//! provider's share that re-forward cannot loop, and it is paid from the
//! same per-peer budget as every other admission.

use std::collections::BTreeMap;

use parking_lot::Mutex;

use crate::adapter::net::behavior::capability::MAX_CAPABILITY_HOPS;
use crate::adapter::net::behavior::org_scoped_ann::ScopedCapabilityAnnouncement;
use crate::adapter::net::identity::EntityId;

/// Coarse relay-level clock-skew tolerance for the expiry pre-filter. A relay
/// only drops envelopes already dead by this margin; the PRECISE expiry window
/// (with the authority's configured skew) is re-enforced at local open. Generous
/// so a slightly-fast relay clock never strands a still-fresh flood.
const RELAY_EXPIRY_SKEW_SECS: u64 = 300;

/// The UNSIGNED outer frame carried on `SUBPROTOCOL_SCOPED_CAPABILITY_ANN`:
///
/// ```text
/// version(1) ‖ hop_count(1) ‖ canonical scoped-announcement bytes
/// ```
///
/// The provider signature inside the envelope covers every envelope field but
/// its own signature; the `hop_count` prefix is hop-authored transport metadata
/// a relay increments without touching (or needing the key to re-sign) the
/// signed envelope — exactly the model plaintext CAP-ANN uses for its own
/// unsigned `hop_count`. No inner length is encoded: `EventFrame` already bounds
/// each event, and the envelope's fixed-offset codec bounds itself, so the
/// remainder after the two-byte prefix is the whole envelope.
pub struct ScopedCapabilityRelayFrame<'a> {
    /// Forwarding depth: the origin (B2 send) stamps 0; each relay increments
    /// before re-broadcast. Capped at [`MAX_CAPABILITY_HOPS`].
    pub hop_count: u8,
    /// The canonical, still-opaque scoped-announcement bytes (borrowed).
    pub envelope: &'a [u8],
}

impl<'a> ScopedCapabilityRelayFrame<'a> {
    /// Current frame version. An unknown version decodes to `None` (fail-closed
    /// — never a best-effort reinterpretation of an unknown layout).
    pub const VERSION: u8 = 1;
    /// `version` + `hop_count`.
    const PREFIX_LEN: usize = 2;

    /// Encode `version ‖ hop_count ‖ envelope`.
    pub fn encode(hop_count: u8, envelope: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::PREFIX_LEN + envelope.len());
        out.push(Self::VERSION);
        out.push(hop_count);
        out.extend_from_slice(envelope);
        out
    }

    /// Strict decode: the exact version byte, a hop byte, and a NON-EMPTY
    /// envelope remainder. Borrows the envelope bytes (no copy).
    pub fn decode(bytes: &'a [u8]) -> Option<Self> {
        // version + hop + at least one envelope byte.
        if bytes.len() < Self::PREFIX_LEN + 1 || bytes[0] != Self::VERSION {
            return None;
        }
        Some(Self {
            hop_count: bytes[1],
            envelope: &bytes[Self::PREFIX_LEN..],
        })
    }
}

/// The OUTER identity a relay dedups on. Every field is authenticated by the
/// envelope's provider signature (a forged frame can't collide a real one's
/// key), and together they name exactly one `(provider, audience, generation)`
/// announcement — the same dedup identity the consumer store keys on, lifted to
/// the relay so a re-flooded duplicate is dropped before any AEAD or forward
/// work.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct RelayDedupKey {
    /// The publishing provider P (from the envelope, signature-covered).
    pub provider: EntityId,
    /// The grant id (owner-scoped envelopes carry the zero sentinel).
    pub grant_id: [u8; 32],
    /// The audience handle the envelope is sealed to.
    pub audience_handle: [u8; 32],
    /// The announcement generation (freshness / dedup ordering).
    pub generation: u64,
}

/// Bounded, expiring relay dedup gate — SEPARATE from the consumer
/// [`ScopedDiscoveryStore`](super::org_scoped_store::ScopedDiscoveryStore) (Kyra
/// OA3-5). It gates FORWARDING + local-open work on outer-identity freshness so
/// a flooded envelope is relayed at most once per node, without ever decrypting
/// or storing anything. Properties:
///
/// * an entry is admitted only AFTER the caller has verified the outer
///   signature — a malformed/unsigned envelope never primes the gate;
/// * entries expire on a LOCAL retention horizon, never the envelope's own
///   attacker-controlled `expires_at`;
/// * when full, an unseen identity is refused FAIL-CLOSED — an active seen-key is
///   never evicted merely to admit another, or a re-flooded duplicate for the
///   evicted key would restart the flood loop;
/// * occupancy is accounted PER INGRESS PEER and capped, so no single peer can
///   consume the whole gate and turn that fail-closed refusal into a mesh-wide
///   outage (§7 — see `MAX_ENTRIES_PER_PEER`);
/// * a provider's parts envelopes (slice 11) share one slot, with their own
///   per-provider, per-peer and global identity bounds (see the module docs).
///   The per-peer and global ones are fail-closed like the slot caps; a full
///   provider share evicts its own oldest identity, the one exception, argued
///   at [`Self::admit_part`].
#[derive(Default)]
pub struct ScopedAnnRelayGate {
    inner: Mutex<RelayGateInner>,
}

/// What the dedup gate decided about one delivered frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayAdmission {
    /// First sighting of this identity: forward it AND hand it to the local
    /// audience open/store step.
    Fresh,
    /// A duplicate that arrived on a strictly SHORTER path (§8). Forward the
    /// improved hop count so the subtree behind this node is not truncated —
    /// but do NOT re-ingest: the store already holds this identity, and
    /// re-running the AEAD open on a duplicate would hand an attacker free
    /// repeated work.
    ShorterPath,
    /// Duplicate at an equal-or-worse hop, ingress peer over budget, or the
    /// gate is globally full (both budget cases fail closed).
    Drop,
}

impl RelayAdmission {
    /// Whether this frame should be forwarded onward.
    pub fn forwards(self) -> bool {
        matches!(self, Self::Fresh | Self::ShorterPath)
    }
    /// Whether this frame should also be handed to the LOCAL open/store step.
    pub fn ingests_locally(self) -> bool {
        matches!(self, Self::Fresh)
    }
}

/// One remembered relay identity.
#[derive(Debug)]
struct SeenEntry {
    /// Local retention deadline (unix secs).
    deadline: u64,
    /// The authenticated ingress peer whose frame first admitted this identity.
    /// Held so the sweep can return the slot to that peer's budget.
    admitted_by: u64,
    /// The BEST (lowest) hop count seen for this identity so far (§8).
    ///
    /// `hop_count` is outside the provider signature, so a relay can inflate
    /// it; remembering the minimum lets a later, honest, shorter-path copy
    /// re-forward and repair a subtree that an inflated first sighting would
    /// otherwise have cut off for the whole generation.
    min_hop: u8,
}

impl SeenEntry {
    /// The decision for a re-delivery of this remembered identity at
    /// `hop_count` (§8; see [`ScopedAnnRelayGate::admit`]).
    fn redelivered(&mut self, hop_count: u8) -> RelayAdmission {
        if hop_count < self.min_hop {
            self.min_hop = hop_count;
            return RelayAdmission::ShorterPath;
        }
        RelayAdmission::Drop // duplicate at an equal-or-worse hop
    }
}

/// The cleartext key of one provider's parts share: a relay identity without
/// its generation. Every field is signature-covered framing a relay already
/// sees (module docs, §23).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct PartsShareKey {
    provider: EntityId,
    grant_id: [u8; 32],
    audience_handle: [u8; 32],
}

impl PartsShareKey {
    fn of(key: &RelayDedupKey) -> Self {
        Self {
            provider: key.provider.clone(),
            grant_id: key.grant_id,
            audience_handle: key.audience_handle,
        }
    }
}

/// One provider's parts envelopes in the gate: a single gate slot, and the
/// identities it holds, each remembered for the retention horizon.
#[derive(Debug)]
struct PartsShare {
    /// The ingress peer charged the share's one gate slot (the peer that
    /// delivered its first identity). Each identity is charged separately to
    /// its own deliverer's parts budget.
    admitted_by: u64,
    /// The remembered identities, by generation.
    seen: BTreeMap<u64, SeenEntry>,
    /// Identities this share evicted while full, still charged to their
    /// deliverer, to the parts total and to this share's admissions until
    /// their own horizon: `(deadline, deliverer)`. The share (and its slot)
    /// lasts while it holds or is charged anything.
    evicted: Vec<(u64, u64)>,
}

impl PartsShare {
    /// Identities admitted within the horizon: held, and evicted.
    fn admissions(&self) -> usize {
        self.seen.len() + self.evicted.len()
    }
}

#[derive(Default)]
struct RelayGateInner {
    /// GLOBAL dedup — one identity is relayed at most once per node no matter
    /// how many peers deliver it. Keyed on the outer identity ALONE, never on
    /// `(peer, identity)`: keying per peer would admit the same envelope once
    /// per ingress adjacency and reopen the flood amplification this gate
    /// exists to close.
    seen: BTreeMap<RelayDedupKey, SeenEntry>,
    /// Live occupancy per ingress peer, derived from `seen` and kept in step
    /// with it by every mutation. A peer with no live entries is removed, so
    /// this never grows past the number of peers actually holding slots.
    ///
    /// A parts share counts here as ONE entry of the peer that opened it.
    per_peer: BTreeMap<u64, usize>,
    /// Parts envelopes (slice 11), one share per provider. Each share takes
    /// one slot of `per_peer` and of the global cap.
    parts: BTreeMap<PartsShareKey, PartsShare>,
    /// Parts identities held across every share.
    parts_len: usize,
    /// Parts identities charged per ingress peer (the identity's deliverer):
    /// the ones held, and the ones a full share evicted before their horizon
    /// (`PartsShare::evicted`). An eviction frees room in the share, never in
    /// the deliverer's budget.
    parts_per_peer: BTreeMap<u64, usize>,
    /// Evicted identities still charged, across every share. Bounded by
    /// [`ScopedAnnRelayGate::MAX_PART_IDENTITIES`] together with `parts_len`.
    parts_evicted: usize,
    /// The last second swept. Deadlines are whole seconds, so a second sweep
    /// within the same second (or at an earlier one) removes nothing.
    swept_at: Option<u64>,
    /// Counters (see [`RelayGateCounters`]).
    counters: RelayGateCounters,
}

/// What the relay gate refused and evicted, monotonic. A provider over its
/// parts share shows up in `parts_evicted`; any peer or provider over a
/// budget, in the refusals.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RelayGateCounters {
    /// Parts identities a full share evicted (its oldest) to admit a newer
    /// identity of the same provider.
    pub parts_evicted: u64,
    /// Fresh parts identities refused: the deliverer over its parts budget,
    /// the parts total full, no gate slot for a new share, or an identity no
    /// newer than everything its full share holds.
    pub parts_refused: u64,
    /// Fresh legacy identities refused: the deliverer over its slot budget,
    /// or the gate full.
    pub refused: u64,
}

/// Take one from `peer`'s count, removing the peer at zero.
fn uncharge(counts: &mut BTreeMap<u64, usize>, peer: u64) {
    if let Some(count) = counts.get_mut(&peer) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            counts.remove(&peer);
        }
    }
}

impl RelayGateInner {
    /// Gate slots in use: legacy identities plus one per parts share.
    fn occupancy(&self) -> usize {
        self.seen.len() + self.parts.len()
    }

    /// Drop horizon-passed entries, returning each slot to its admitting peer's
    /// budget. A horizon-passed key is fully forgotten and admissible again.
    /// A parts share whose last identity passed its horizon returns its slot.
    fn sweep(&mut self, now_secs: u64) {
        if self.swept_at.is_some_and(|at| now_secs <= at) {
            return;
        }
        self.swept_at = Some(now_secs);
        let per_peer = &mut self.per_peer;
        self.seen.retain(|_, entry| {
            if now_secs < entry.deadline {
                return true;
            }
            uncharge(per_peer, entry.admitted_by);
            false
        });
        let parts_per_peer = &mut self.parts_per_peer;
        let parts_len = &mut self.parts_len;
        let parts_evicted = &mut self.parts_evicted;
        self.parts.retain(|_, share| {
            share.seen.retain(|_, entry| {
                if now_secs < entry.deadline {
                    return true;
                }
                uncharge(parts_per_peer, entry.admitted_by);
                *parts_len = parts_len.saturating_sub(1);
                false
            });
            share.evicted.retain(|&(deadline, deliverer)| {
                if now_secs < deadline {
                    return true;
                }
                uncharge(parts_per_peer, deliverer);
                *parts_evicted = parts_evicted.saturating_sub(1);
                false
            });
            if share.admissions() == 0 {
                uncharge(per_peer, share.admitted_by);
                return false;
            }
            true
        });
    }

    /// Parts identities charged to the total: held, and evicted before their
    /// horizon.
    fn parts_charged(&self) -> usize {
        self.parts_len + self.parts_evicted
    }
}

impl ScopedAnnRelayGate {
    /// Hard bound on tracked identities. A distinct-identity flood is refused
    /// fail-closed at the cap rather than growing without bound.
    const MAX_ENTRIES: usize = 8192;
    /// Hard bound on how many live entries ONE ingress peer may hold (§7).
    ///
    /// Without this, the fail-closed rule above is a denial-of-service
    /// primitive rather than a protection. The gate is keyed on the envelope's
    /// SELF-DECLARED provider identity: `ScopedCapabilityAnnouncement::from_bytes`
    /// verifies the outer signature against whatever provider key the sender
    /// chose, `OrgMembershipCert::from_bytes` does not verify at all, and a
    /// frame at `hop_count > 0` skips the direct-origin bind. So relay
    /// identities are free to mint — one session-authenticated peer could
    /// generate `MAX_ENTRIES` fresh keypairs, fill the gate for
    /// `RETENTION_SECS`, and every subsequent LEGITIMATE envelope would hit the
    /// capacity refusal. Because `decide_scoped_relay` returning `None`
    /// suppresses the local ingest as well as the forward, that is a total
    /// scoped-discovery blackout — and since the fill-phase envelopes are
    /// themselves forwarded, one ~3.6 MB burst propagates it across the
    /// connected mesh.
    ///
    /// Capping per-peer occupancy at an eighth of the gate bounds one peer's
    /// share and leaves the rest available to everyone else. Colluding peers
    /// can still combine, but each must hold an authenticated session — a far
    /// higher bar than minting keypairs, and one the transport already
    /// accounts for.
    const MAX_ENTRIES_PER_PEER: usize = Self::MAX_ENTRIES / 8;
    /// How long a seen identity is remembered, as a LOCAL cap (not the
    /// envelope's `expires_at`). Long enough to absorb a flood's settling +
    /// ordinary re-announce cadence; short enough that the bounded map drains.
    const RETENTION_SECS: u64 = 600;
    /// The most parts identities one provider's share holds at once (slice
    /// 11, decision 2B).
    ///
    /// Sized from the owner record's bound (S11-2: 1,024 services) at one part
    /// per envelope (S11-1): with 43-byte service names such a set is 52
    /// parts, and within one retention horizon a provider floods at most
    /// about two copies of its era (the era, and its re-flood, S11-3, every
    /// ~600 s) plus a refresh per keep-alive — 108 identities, measured from
    /// the emitter with renewal and re-sealing in place (decision 1A: the
    /// renewed envelopes a keep-alive re-seals answer catch-up and repair
    /// unicast, and never enter a relay gate). 256 leaves room for revisions
    /// and longer names. A full share evicts its own oldest identity
    /// ([`Self::admit_part`]).
    pub const MAX_PART_IDENTITIES_PER_PROVIDER: usize = 256;
    /// The most parts identities one provider's share admits per retention
    /// horizon, held and evicted together ([`Self::admit_part`], point 4):
    /// four shares' worth. The largest owner set floods 108 identities a
    /// horizon held steady, and 115 changing at every announce of the default
    /// 10 s interval (measured from the emitter: its era and 60 one-part
    /// revisions), so this binds only a provider flooding several times faster
    /// than any emitter does. Past it the provider is refused alone, as
    /// decision 2B refused it at its share.
    pub const MAX_PART_ADMISSIONS_PER_PROVIDER: usize = 4 * Self::MAX_PART_IDENTITIES_PER_PROVIDER;
    /// The most parts identities the gate charges across every share: those
    /// held and those a full share evicted before their horizon. The memory
    /// bound of the parts side (about 8 MiB at the cap, by generous per-entry
    /// accounting), independent of how many providers are minted.
    pub const MAX_PART_IDENTITIES: usize = 131_072;
    /// The most parts identities delivered by ONE ingress peer that the gate
    /// charges at once (held, or evicted before their horizon): an eighth, as
    /// for the per-peer slot cap (1,024 of 8,192), so one peer cannot exhaust
    /// the parts side for everyone else. About 150 providers of 1,024
    /// services per ingress link; with smaller sets the per-peer slot cap
    /// (one slot per provider) binds first.
    pub const MAX_PART_IDENTITIES_PER_PEER: usize = Self::MAX_PART_IDENTITIES / 8;

    /// A fresh, empty gate.
    pub fn new() -> Self {
        Self::default()
    }

    /// Admit `key`, delivered by authenticated ingress peer `from_node`, for
    /// forwarding + local open iff it is FRESH (unseen within the retention
    /// horizon) and both the per-peer and global budgets have room; record it
    /// when admitted.
    ///
    /// Returns `false` for a duplicate (drop before any AEAD / forward work),
    /// when `from_node` is over its own budget, or when the gate is globally
    /// full — the last two are fail-closed refusals, see the type docs.
    pub fn admit(
        &self,
        from_node: u64,
        key: RelayDedupKey,
        hop_count: u8,
        now_secs: u64,
    ) -> RelayAdmission {
        let mut inner = self.inner.lock();
        inner.sweep(now_secs);
        if let Some(existing) = inner.seen.get_mut(&key) {
            // §8 — a duplicate that arrived on a STRICTLY SHORTER path must be
            // re-forwarded, or one relay can truncate the flood for a whole
            // generation.
            //
            // `hop_count` rides OUTSIDE the provider's signature by design, so
            // a malicious relay can re-emit a legitimate envelope verbatim with
            // `hop_count = MAX - 1`. Each victim admitted it, ingested locally,
            // and forwarded NOTHING (it is at the hop boundary). When the
            // honest copy arrived seconds later over a real path it was a plain
            // duplicate and was dropped — so it was not forwarded either. One
            // well-connected relay therefore suppressed propagation to every
            // subtree behind its victims until the generation rolled.
            //
            // Remembering the best hop seen and re-forwarding on improvement
            // costs one byte per entry and makes the attack self-correcting:
            // the honest shorter-path copy repairs the subtree. The dedup
            // identity is NOT re-admitted for local ingest — the store already
            // holds it — so this cannot be used to replay AEAD work.
            return existing.redelivered(hop_count);
        }
        // Per-peer budget FIRST, so a flooding peer exhausts its own share
        // before it can apply any pressure to the global cap.
        if inner.per_peer.get(&from_node).copied().unwrap_or(0) >= Self::MAX_ENTRIES_PER_PEER {
            inner.counters.refused += 1;
            return RelayAdmission::Drop;
        }
        if inner.occupancy() >= Self::MAX_ENTRIES {
            // FAIL-CLOSED at capacity: never evict an active seen-key to make
            // room, or a re-flooded duplicate for that key would be admitted
            // again and reflood. The horizon sweep above is the only reclaim.
            inner.counters.refused += 1;
            return RelayAdmission::Drop;
        }
        inner.seen.insert(
            key,
            SeenEntry {
                deadline: now_secs.saturating_add(Self::RETENTION_SECS),
                admitted_by: from_node,
                min_hop: hop_count,
            },
        );
        *inner.per_peer.entry(from_node).or_insert(0) += 1;
        RelayAdmission::Fresh
    }

    /// Whether `key` is held within its horizon and a copy at `hop_count`
    /// would be dropped as a duplicate. Read-only, so it may be asked about an
    /// identity nobody has verified: a forged frame can only learn that it is
    /// dropped, which verifying it would have done too. A copy on a strictly
    /// shorter path is NOT one of these: it changes the entry, so it has to
    /// verify first.
    fn would_drop_duplicate(
        &self,
        key: &RelayDedupKey,
        parts: bool,
        hop_count: u8,
        now_secs: u64,
    ) -> bool {
        let inner = self.inner.lock();
        let held = if parts {
            inner
                .parts
                .get(&PartsShareKey::of(key))
                .and_then(|share| share.seen.get(&key.generation))
        } else {
            inner.seen.get(key)
        };
        held.is_some_and(|entry| now_secs < entry.deadline && hop_count >= entry.min_hop)
    }

    /// [`Self::admit`] for a PARTS envelope (slice 11): the same global dedup
    /// and §8 hop rule, charged to its provider's share instead of a slot of
    /// its own (module docs, decision 2B).
    ///
    /// A fresh identity is admitted iff its deliverer `from_node` is under
    /// [`Self::MAX_PART_IDENTITIES_PER_PEER`], the gate is under
    /// [`Self::MAX_PART_IDENTITIES`], and either the provider's share exists,
    /// or it does not and a gate slot is free for it under the per-peer and
    /// global caps legacy identities use. Each of those refusals is
    /// fail-closed, as in `admit`: nothing is evicted to make room.
    ///
    /// # A full share evicts its own oldest identity
    ///
    /// A share already holding [`Self::MAX_PART_IDENTITIES_PER_PROVIDER`]
    /// identities admits a NEWER one by evicting its own oldest generation
    /// (a provider's generations are its monotonic per-envelope clock, so the
    /// oldest is its most superseded envelope). An identity no newer than
    /// everything the full share holds is refused. Refusing the newest
    /// instead lost exactly what members need — the latest revision and the
    /// keep-alive refreshes — and kept what they no longer do.
    ///
    /// The gate's global rule is never to evict an active key to make room,
    /// because the evicted key's duplicates would be re-admitted and
    /// re-flooded: evicting under pressure, a node forwards every late copy
    /// of every evicted envelope again, and an attacker minting identities
    /// decides whose. None of that holds inside one share:
    ///
    /// 1. **Only the provider can evict from its share.** The share key is
    ///    the provider, grant and handle under the provider's outer
    ///    signature, so only that provider's own envelopes (or replays of
    ///    them) can fill it. Minting providers opens new shares, each paying
    ///    a gate slot as before; it never evicts anyone else's identity.
    /// 2. **An evicted identity is not re-admitted while the share is full.**
    ///    It was the share's oldest, and while the share stays full every
    ///    admission replaces the oldest with something newer, so the share's
    ///    oldest only moves forward: a late duplicate of the evicted identity
    ///    is no newer than everything held and is refused, not re-forwarded.
    ///    Once the share drains below its bound (its identities pass the
    ///    horizon, or are released), re-admitting it is the same as
    ///    re-admitting any identity whose horizon passed, which the gate has
    ///    always allowed.
    /// 3. **The flood budget is unchanged.** An evicted identity stays charged
    ///    to its deliverer's parts budget and to the parts total until its
    ///    own horizon. Eviction frees room in the share, never admission
    ///    budget: one ingress peer still gets at most
    ///    [`Self::MAX_PART_IDENTITIES_PER_PEER`] parts identities forwarded
    ///    per horizon however its providers' shares churn, fail-closed past
    ///    that, and the total stays bounded by [`Self::MAX_PART_IDENTITIES`].
    ///
    /// 4. **One provider cannot spend its link's budget alone.** A share
    ///    admits at most [`Self::MAX_PART_ADMISSIONS_PER_PROVIDER`] identities
    ///    per horizon, held and evicted together; past that it is refused,
    ///    fail-closed. Without it, a provider evicting its own share could
    ///    spend its ingress peer's whole parts budget and starve every other
    ///    provider on that link — the property decision 2B gave each share.
    ///
    /// So the re-forward an eviction allows is bounded by the share (points
    /// 2 and 4) and paid from the same per-peer budget as any other admission
    /// (point 3). Evictions and refusals are counted ([`Self::counters`]).
    pub fn admit_part(
        &self,
        from_node: u64,
        key: RelayDedupKey,
        hop_count: u8,
        now_secs: u64,
    ) -> RelayAdmission {
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        inner.sweep(now_secs);
        let share_key = PartsShareKey::of(&key);
        let share_len = match inner.parts.get_mut(&share_key) {
            Some(share) => {
                if let Some(existing) = share.seen.get_mut(&key.generation) {
                    return existing.redelivered(hop_count);
                }
                Some(share.seen.len())
            }
            None => None,
        };
        // The deliverer's parts budget first, as `admit` checks the per-peer
        // budget before the global cap. Both count evicted identities until
        // their horizon (point 3 above), and neither ever evicts.
        if inner.parts_per_peer.get(&from_node).copied().unwrap_or(0)
            >= Self::MAX_PART_IDENTITIES_PER_PEER
        {
            inner.counters.parts_refused += 1;
            return RelayAdmission::Drop;
        }
        if inner.parts_charged() >= Self::MAX_PART_IDENTITIES {
            inner.counters.parts_refused += 1;
            return RelayAdmission::Drop;
        }
        match share_len {
            Some(len) => {
                let Some(share) = inner.parts.get_mut(&share_key) else {
                    return RelayAdmission::Drop;
                };
                // A provider's own admission rate (point 4 above), fail-closed.
                if share.admissions() >= Self::MAX_PART_ADMISSIONS_PER_PROVIDER {
                    inner.counters.parts_refused += 1;
                    return RelayAdmission::Drop;
                }
                if len >= Self::MAX_PART_IDENTITIES_PER_PROVIDER {
                    // Full: evict this share's oldest identity, unless the
                    // newcomer is no newer than it (point 2 above).
                    let oldest = share.seen.keys().next().copied();
                    let Some(oldest) = oldest.filter(|oldest| key.generation > *oldest) else {
                        inner.counters.parts_refused += 1;
                        return RelayAdmission::Drop;
                    };
                    let Some(evicted) = share.seen.remove(&oldest) else {
                        return RelayAdmission::Drop;
                    };
                    share.evicted.push((evicted.deadline, evicted.admitted_by));
                    inner.parts_len = inner.parts_len.saturating_sub(1);
                    inner.parts_evicted += 1;
                    inner.counters.parts_evicted += 1;
                }
            }
            None => {
                // A new share takes one gate slot, exactly like a legacy
                // identity: a peer minting providers spends its own slots.
                if inner.per_peer.get(&from_node).copied().unwrap_or(0)
                    >= Self::MAX_ENTRIES_PER_PEER
                {
                    inner.counters.parts_refused += 1;
                    return RelayAdmission::Drop;
                }
                if inner.occupancy() >= Self::MAX_ENTRIES {
                    inner.counters.parts_refused += 1;
                    return RelayAdmission::Drop;
                }
                *inner.per_peer.entry(from_node).or_insert(0) += 1;
            }
        }
        let share = inner.parts.entry(share_key).or_insert_with(|| PartsShare {
            admitted_by: from_node,
            seen: BTreeMap::new(),
            evicted: Vec::new(),
        });
        share.seen.insert(
            key.generation,
            SeenEntry {
                deadline: now_secs.saturating_add(Self::RETENTION_SECS),
                admitted_by: from_node,
                min_hop: hop_count,
            },
        );
        inner.parts_len += 1;
        *inner.parts_per_peer.entry(from_node).or_insert(0) += 1;
        RelayAdmission::Fresh
    }

    /// The gate's refusal and eviction counters.
    pub fn counters(&self) -> RelayGateCounters {
        self.inner.lock().counters
    }

    /// [`Self::release`] for an identity admitted by [`Self::admit_part`]:
    /// returns the identity to its deliverer's parts budget, and the share's
    /// slot when it was the share's last identity.
    pub fn release_part(&self, key: &RelayDedupKey) {
        let mut inner = self.inner.lock();
        let share_key = PartsShareKey::of(key);
        let Some(share) = inner.parts.get_mut(&share_key) else {
            return;
        };
        let Some(entry) = share.seen.remove(&key.generation) else {
            return;
        };
        let emptied = (share.admissions() == 0).then_some(share.admitted_by);
        if emptied.is_some() {
            inner.parts.remove(&share_key);
        }
        inner.parts_len = inner.parts_len.saturating_sub(1);
        uncharge(&mut inner.parts_per_peer, entry.admitted_by);
        if let Some(opener) = emptied {
            uncharge(&mut inner.per_peer, opener);
        }
    }

    /// Release an identity admitted by [`Self::admit`] whose LOCAL ingest was
    /// refused by a condition that can clear on its own (§24).
    ///
    /// The gate is primed before the local open/store runs — it has to be,
    /// because forwarding must not wait on an audience open a relay may not be
    /// able to perform. Without this, a fail-closed refusal (poisoned
    /// revocation view, publication race, store at capacity) consumed the
    /// identity for the full retention horizon with nothing stored, and every
    /// re-delivery of that generation was dropped as a duplicate.
    ///
    /// Only ever called for a Retryable disposition: releasing after a FINAL
    /// decision would re-open the dedup gate for an envelope this node has
    /// already judged, which is the loop suppression the gate exists for.
    /// Returns the per-peer slot too, so a peer is not charged for an
    /// admission that did not stick.
    pub fn release(&self, key: &RelayDedupKey) {
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.seen.remove(key) {
            uncharge(&mut inner.per_peer, entry.admitted_by);
        }
    }
    /// Number of tracked (currently-remembered) relay identities, legacy and
    /// parts. Used by the module unit tests and the live relay witnesses'
    /// `_for_test` seam to confirm a relay ADMITTED (and thus forwarded) an
    /// envelope it can't store.
    pub(crate) fn len(&self) -> usize {
        let inner = self.inner.lock();
        inner.seen.len() + inner.parts_len
    }

    /// `(legacy identities, parts shares, parts identities)`, for witnesses
    /// that must tell which side of the gate an admission was charged to.
    #[cfg(test)]
    pub(crate) fn occupancy_for_test(&self) -> (usize, usize, usize) {
        let inner = self.inner.lock();
        (inner.seen.len(), inner.parts.len(), inner.parts_len)
    }

    /// Test shim preserving the pre-§8 boolean shape: admit at hop 0 and report
    /// whether this was a FRESH sighting. Every pre-existing gate witness is
    /// about dedup / budgets / retention rather than hop improvement, so
    /// keeping their assertions verbatim keeps them honest about what they
    /// test; the §8 hop behaviour has its own witnesses.
    #[cfg(test)]
    fn admit_fresh(&self, from_node: u64, key: RelayDedupKey, now_secs: u64) -> bool {
        self.admit(from_node, key, 0, now_secs) == RelayAdmission::Fresh
    }
}

/// The outcome of an ADMITTED scoped-relay decision (see [`decide_scoped_relay`]).
pub struct ScopedRelayAdmit {
    /// The outer-verified envelope, handed to the independent LOCAL open/store
    /// step (a relay with no matching audience simply stores nothing).
    pub envelope: ScopedCapabilityAnnouncement,
    /// The hop-incremented frame to forward to peers-except-ingress, or `None`
    /// at the hop boundary (the frame has reached its forwarding depth).
    pub forward: Option<Vec<u8>>,
    /// The dedup identity this admission occupies, so the caller can RELEASE
    /// it if the local ingest turns out to be retryable (§24): with
    /// [`ScopedAnnRelayGate::release_part`] for a parts envelope, else
    /// [`ScopedAnnRelayGate::release`].
    pub dedup_key: RelayDedupKey,
    /// Whether to also run the LOCAL audience open/store step.
    ///
    /// `false` for a §8 shorter-path re-forward: the identity is already in the
    /// store, so re-opening the AEAD would be duplicated work an attacker could
    /// solicit by replaying the same envelope at ever-lower hop counts.
    pub ingest_locally: bool,
}

/// OA3-5 §3.2 relay decision — PURE, no I/O, so it is deterministically
/// unit-testable without sockets or a live authority. Given a raw inbound frame
/// and its authenticated ingress `from_node`, it:
///
/// 1. rejects the unresolved `from_node == 0` sentinel;
/// 2. strictly decodes the outer relay frame;
/// 3. drops a duplicate of an identity already held, by a READ-ONLY lookup on
///    the claimed identity, before paying for a signature check: in a flood
///    every neighbour delivers its own copy, and this runs on the ingress task;
/// 4. structurally decodes + OUTER-VERIFIES the envelope (`from_bytes` is
///    verified-by-construction) — a malformed / unsigned / forged envelope never
///    reaches the dedup gate;
/// 5. binds the DIRECT origin when `hop_count == 0` (the session peer must be the
///    provider); for `hop_count > 0` the session identifies only the relay and
///    the envelope signature identifies the provider;
/// 6. drops an already-expired envelope (coarse, local-skew bound);
/// 7. dedups on the OUTER identity through `gate` — a re-flood is dropped before
///    any forward or AEAD work, and the gate is fail-closed when full. A parts
///    envelope is charged to its provider's share ([`ScopedAnnRelayGate::admit_part`]).
///
/// Returns the verified envelope plus the frame to forward (present iff below the
/// hop cap) when ADMITTED; `None` when the frame is dropped. The caller performs
/// the actual forward and the independent local open/store.
pub fn decide_scoped_relay(
    frame_bytes: &[u8],
    from_node: u64,
    gate: &ScopedAnnRelayGate,
    now_secs: u64,
) -> Option<ScopedRelayAdmit> {
    decide_scoped_relay_from(frame_bytes, from_node, gate, now_secs, |_| true)
}

/// [`decide_scoped_relay`] where `from_node` may not be believed about every
/// provider: `believes` is asked about the provider's node id when that is
/// another one. A frame it refuses leaves nothing behind in `gate`.
pub fn decide_scoped_relay_from(
    frame_bytes: &[u8],
    from_node: u64,
    gate: &ScopedAnnRelayGate,
    now_secs: u64,
    believes: impl FnOnce(u64) -> bool,
) -> Option<ScopedRelayAdmit> {
    // A session-authenticated peer is always a real node id; 0 is the
    // unresolved sentinel and must never prime the gate or be forwarded from.
    if from_node == 0 {
        return None;
    }
    let frame = ScopedCapabilityRelayFrame::decode(frame_bytes)?;
    // A copy of what the gate already holds needs no signature check to be
    // dropped. Nothing here is remembered, so an unverified frame still
    // cannot prime the gate.
    let claimed = ScopedCapabilityAnnouncement::claimed_identity(frame.envelope)?;
    let provider = claimed.provider.node_id();
    if provider != from_node && !believes(provider) {
        return None;
    }
    let parts = claimed.parts;
    let claimed = RelayDedupKey {
        provider: claimed.provider,
        grant_id: claimed.grant_id,
        audience_handle: claimed.audience_handle,
        generation: claimed.generation,
    };
    if gate.would_drop_duplicate(&claimed, parts, frame.hop_count, now_secs) {
        return None;
    }
    // Structural + bounds + the provider's outer signature. A decode/verify
    // failure returns before the gate, so a malformed frame never primes dedup.
    let envelope = ScopedCapabilityAnnouncement::from_bytes(frame.envelope).ok()?;
    // Direct-origin binding: a hop-0 frame claims to come straight from the
    // provider, so the authenticated ingress peer MUST be that provider.
    if frame.hop_count == 0 && envelope.provider().node_id() != from_node {
        return None;
    }
    // Coarse expiry: never forward an already-dead envelope.
    if envelope.expires_at().saturating_add(RELAY_EXPIRY_SKEW_SECS) <= now_secs {
        return None;
    }
    // Bounded relay dedup on the outer identity — fail-closed when full.
    let key = RelayDedupKey {
        provider: envelope.provider().clone(),
        grant_id: *envelope.grant_id(),
        audience_handle: *envelope.audience_handle(),
        generation: envelope.generation(),
    };
    let key_for_result = key.clone();
    // Slice 11: a parts envelope (version 2, read from the cleartext framing)
    // is charged to its provider's share, not a slot of its own.
    let admission = if envelope.is_parts() {
        gate.admit_part(from_node, key, frame.hop_count, now_secs)
    } else {
        gate.admit(from_node, key, frame.hop_count, now_secs)
    };
    if !admission.forwards() {
        return None;
    }
    // Forward while below the hop cap; only the outer hop prefix is rewritten —
    // the signed envelope bytes are preserved verbatim.
    let forward = if frame.hop_count < MAX_CAPABILITY_HOPS - 1 {
        Some(ScopedCapabilityRelayFrame::encode(
            frame.hop_count.saturating_add(1),
            frame.envelope,
        ))
    } else {
        None
    };
    Some(ScopedRelayAdmit {
        envelope,
        forward,
        dedup_key: key_for_result,
        ingest_locally: admission.ingests_locally(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // ------------------------------------------------------------------
    // §8 — a relay must not be able to truncate the flood.
    // ------------------------------------------------------------------

    /// §24 — releasing a retryable identity lets the SAME generation be
    /// reconsidered; a final one stays deduped.
    ///
    /// The gate is primed before the local ingest runs, so a fail-closed
    /// refusal (poisoned revocation view, publication race, store at capacity)
    /// consumed the identity for the full 600 s retention with nothing stored,
    /// and every re-delivery of that generation was dropped as a duplicate. It
    /// self-healed only because the next periodic emission bumps the
    /// generation — incidental, and gone entirely if generation ever becomes
    /// change-triggered rather than emission-triggered.
    ///
    /// Both halves matter: release must restore admissibility, and NOT
    /// releasing must keep the loop suppression the gate exists for.
    #[test]
    fn a_released_identity_is_admissible_again_and_a_retained_one_is_not() {
        let gate = ScopedAnnRelayGate::new();
        const PEER: u64 = 9;
        let key = key_n(1, 7);

        assert_eq!(
            gate.admit(PEER, key.clone(), 0, 1_000),
            RelayAdmission::Fresh,
        );
        // Retained: the ordinary duplicate path is untouched.
        assert_eq!(
            gate.admit(PEER, key.clone(), 0, 1_000),
            RelayAdmission::Drop,
            "without a release, a re-delivery is still a duplicate — this is \
             the loop suppression the gate exists for",
        );

        // Released (the local ingest was refused by a transient condition).
        gate.release(&key);
        assert_eq!(gate.len(), 0, "the identity must leave the gate");
        assert_eq!(
            gate.admit(PEER, key.clone(), 0, 1_000),
            RelayAdmission::Fresh,
            "the same generation must be reconsidered after a retryable \
             refusal, not swallowed for the retention horizon",
        );

        // The per-peer budget is returned too, or a peer would be charged for
        // an admission that did not stick and could be starved by its own
        // retries.
        gate.release(&key);
        for index in 0..ScopedAnnRelayGate::MAX_ENTRIES_PER_PEER as u64 {
            assert_eq!(
                gate.admit(PEER, key_n(index + 100, 1), 0, 1_000),
                RelayAdmission::Fresh,
                "peer budget leaked across release at index {index}",
            );
        }
    }

    /// Releasing an identity the gate never admitted is a no-op, not a panic
    /// or an underflow of the per-peer budget.
    #[test]
    fn releasing_an_unknown_identity_is_harmless() {
        let gate = ScopedAnnRelayGate::new();
        gate.release(&key_n(42, 1));
        assert_eq!(gate.len(), 0);
        assert_eq!(gate.admit(7, key_n(42, 1), 0, 1_000), RelayAdmission::Fresh,);
    }
    /// The attack: `hop_count` rides OUTSIDE the provider's signature, so a
    /// malicious relay can re-emit a legitimate envelope verbatim at the hop
    /// boundary. The victim admits it, ingests locally, and forwards NOTHING.
    /// When the honest copy arrives over a real short path it used to be a
    /// plain duplicate and was dropped — so it was not forwarded either, and
    /// every subtree behind the victim went dark for the whole generation.
    ///
    /// The gate now remembers the best hop seen and re-admits for FORWARDING
    /// on a strict improvement, so the honest copy repairs the subtree.
    #[test]
    fn a_shorter_path_duplicate_is_re_forwarded() {
        let gate = ScopedAnnRelayGate::new();
        const MALICIOUS: u64 = 0xBAD;
        const HONEST: u64 = 0x600D;
        let key = key_n(1, 7);

        // Inflated first sighting: admitted, ingested, at the hop boundary.
        assert_eq!(
            gate.admit(MALICIOUS, key.clone(), MAX_CAPABILITY_HOPS - 1, 1_000),
            RelayAdmission::Fresh,
        );

        // The honest, genuinely-closer copy: re-forwarded, NOT re-ingested.
        let honest = gate.admit(HONEST, key.clone(), 0, 1_000);
        assert_eq!(honest, RelayAdmission::ShorterPath);
        assert!(
            honest.forwards(),
            "the shorter-path copy must be forwarded, or the subtree behind \
             this node stays truncated for the whole generation",
        );
        assert!(
            !honest.ingests_locally(),
            "it must NOT be re-ingested — the store already holds this \
             identity, and re-opening the AEAD would let a peer solicit \
             repeated crypto work by replaying at ever-lower hops",
        );

        // Ratchet: once the best hop is 0, nothing improves on it, so an
        // attacker cannot use this path to re-forward without bound.
        assert_eq!(
            gate.admit(HONEST, key.clone(), 0, 1_000),
            RelayAdmission::Drop,
        );
        assert_eq!(gate.admit(MALICIOUS, key, 5, 1_000), RelayAdmission::Drop);
    }

    /// The improvement is strict, and it does not re-open the dedup gate: a
    /// duplicate at an equal or WORSE hop is still dropped. Without this a
    /// relay could re-forward the same identity indefinitely by replaying it.
    #[test]
    fn an_equal_or_worse_hop_duplicate_is_still_dropped() {
        let gate = ScopedAnnRelayGate::new();
        const PEER: u64 = 7;
        let key = key_n(2, 3);

        assert_eq!(
            gate.admit(PEER, key.clone(), 4, 1_000),
            RelayAdmission::Fresh
        );
        assert_eq!(
            gate.admit(PEER, key.clone(), 4, 1_000),
            RelayAdmission::Drop,
            "equal hop is not an improvement",
        );
        assert_eq!(
            gate.admit(PEER, key.clone(), 9, 1_000),
            RelayAdmission::Drop,
            "a worse hop is not an improvement",
        );
        assert_eq!(
            gate.admit(PEER, key, 3, 1_000),
            RelayAdmission::ShorterPath,
            "a strictly better hop is",
        );
    }

    fn provider_n(index: u64) -> EntityId {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&index.to_le_bytes());
        EntityId::from_bytes(bytes)
    }

    fn key_n(index: u64, generation: u64) -> RelayDedupKey {
        RelayDedupKey {
            provider: provider_n(index),
            grant_id: [0u8; 32],
            audience_handle: [0x11; 32],
            generation,
        }
    }

    #[test]
    fn frame_round_trips_and_preserves_hop() {
        let env = b"opaque-envelope-bytes";
        let framed = ScopedCapabilityRelayFrame::encode(3, env);
        let decoded = ScopedCapabilityRelayFrame::decode(&framed).expect("decode");
        assert_eq!(decoded.hop_count, 3);
        assert_eq!(decoded.envelope, env);
    }

    #[test]
    fn frame_decode_is_strict() {
        // Too short: version + hop but no envelope byte.
        assert!(
            ScopedCapabilityRelayFrame::decode(&[ScopedCapabilityRelayFrame::VERSION, 0]).is_none()
        );
        assert!(ScopedCapabilityRelayFrame::decode(&[]).is_none());
        // Wrong version.
        let mut framed = ScopedCapabilityRelayFrame::encode(0, b"x");
        framed[0] = ScopedCapabilityRelayFrame::VERSION.wrapping_add(1);
        assert!(ScopedCapabilityRelayFrame::decode(&framed).is_none());
    }

    /// An arbitrary authenticated ingress peer for the gate unit tests.
    const PEER: u64 = 0xA1;

    #[test]
    fn gate_admits_a_fresh_identity_once() {
        let gate = ScopedAnnRelayGate::new();
        assert!(
            gate.admit_fresh(PEER, key_n(1, 7), 1_000),
            "first sighting admits"
        );
        assert!(
            !gate.admit_fresh(PEER, key_n(1, 7), 1_000),
            "the identical identity is a duplicate"
        );
        // A different generation for the same provider is a distinct identity.
        assert!(
            gate.admit_fresh(PEER, key_n(1, 8), 1_000),
            "newer generation is fresh"
        );
        // A different provider is distinct too.
        assert!(
            gate.admit_fresh(PEER, key_n(2, 7), 1_000),
            "different provider is fresh"
        );
    }

    /// Dedup is GLOBAL, not per ingress peer: the same envelope arriving from a
    /// second adjacency is still a duplicate. Keying the gate on
    /// `(peer, identity)` would have been the easy way to bound per-peer
    /// occupancy, and it would have reopened exactly the flood amplification
    /// this gate exists to close — one relay per adjacency.
    #[test]
    fn dedup_is_global_across_ingress_peers() {
        let gate = ScopedAnnRelayGate::new();
        assert!(gate.admit_fresh(PEER, key_n(1, 7), 1_000));
        assert!(
            !gate.admit_fresh(PEER + 1, key_n(1, 7), 1_000),
            "a second peer delivering the SAME identity is still a duplicate"
        );
        assert_eq!(gate.len(), 1);
    }

    #[test]
    fn gate_expires_on_the_local_horizon() {
        let gate = ScopedAnnRelayGate::new();
        assert!(gate.admit_fresh(PEER, key_n(1, 7), 1_000));
        // Still within the retention horizon: a duplicate is dropped.
        assert!(!gate.admit_fresh(
            PEER,
            key_n(1, 7),
            1_000 + ScopedAnnRelayGate::RETENTION_SECS - 1
        ));
        // Past the horizon: the identity is fully forgotten and admissible again.
        assert!(gate.admit_fresh(
            PEER,
            key_n(1, 7),
            1_000 + ScopedAnnRelayGate::RETENTION_SECS
        ));
    }

    #[test]
    fn gate_is_bounded_fail_closed_and_never_evicts_active() {
        let gate = ScopedAnnRelayGate::new();
        // Fill to the GLOBAL cap. Spread across enough peers that no single one
        // hits its own budget first — the per-peer rule is exercised separately
        // below; this test is about the global bound.
        let per_peer = ScopedAnnRelayGate::MAX_ENTRIES_PER_PEER;
        for index in 0..ScopedAnnRelayGate::MAX_ENTRIES {
            let peer = (index / per_peer) as u64;
            assert!(gate.admit_fresh(peer, key_n(index as u64, 1), 1_000));
        }
        assert_eq!(gate.len(), ScopedAnnRelayGate::MAX_ENTRIES);
        // A brand-new identity at capacity is refused fail-closed — nothing is
        // evicted (every entry is in-horizon). Delivered by a FRESH peer, so
        // the refusal is the global cap and not a per-peer budget.
        assert!(
            !gate.admit_fresh(u64::MAX, key_n(u64::MAX, 1), 1_000),
            "an unseen identity is refused when full"
        );
        assert_eq!(gate.len(), ScopedAnnRelayGate::MAX_ENTRIES);
        // A duplicate of a still-active key stays a duplicate (it was NOT
        // evicted to admit the flood above).
        assert!(!gate.admit_fresh(0, key_n(0, 1), 1_000));
        // Once the horizon passes, the whole set is reclaimed and new identities
        // are admissible again.
        assert!(gate.admit_fresh(
            u64::MAX,
            key_n(u64::MAX, 1),
            1_000 + ScopedAnnRelayGate::RETENTION_SECS
        ));
    }

    /// §7 — one peer must not be able to blackhole scoped discovery.
    ///
    /// The gate is keyed on the envelope's SELF-DECLARED provider identity:
    /// `from_bytes` verifies the outer signature against whatever key the
    /// sender chose, `OrgMembershipCert::from_bytes` does not verify at all,
    /// and `hop_count > 0` skips the direct-origin bind. Relay identities are
    /// therefore free to mint. Combined with the fail-closed capacity rule,
    /// one session-authenticated peer could fill all 8192 slots for the full
    /// 600 s retention — and because `decide_scoped_relay` returning `None`
    /// suppresses the local ingest as well as the forward, that is a total
    /// scoped-discovery blackout, propagated mesh-wide by the fill-phase
    /// envelopes' own forwarding.
    ///
    /// Red-witness: deleting the per-peer budget check lets the flooder fill
    /// the gate and the honest peer's admit returns false.
    #[test]
    fn one_peer_cannot_starve_another_out_of_the_gate() {
        let gate = ScopedAnnRelayGate::new();
        const FLOODER: u64 = 0xBAD;
        const HONEST: u64 = 0x600D;

        // The flooder mints distinct identities as fast as it likes.
        let mut admitted = 0usize;
        for index in 0..ScopedAnnRelayGate::MAX_ENTRIES as u64 {
            if gate.admit_fresh(FLOODER, key_n(index, 1), 1_000) {
                admitted += 1;
            }
        }
        assert_eq!(
            admitted,
            ScopedAnnRelayGate::MAX_ENTRIES_PER_PEER,
            "a single peer is capped at its own budget",
        );
        assert!(
            gate.len() < ScopedAnnRelayGate::MAX_ENTRIES,
            "the flooder must not have consumed the whole gate",
        );

        // An honest peer's legitimate announcement still gets through.
        assert!(
            gate.admit_fresh(HONEST, key_n(u64::MAX, 1), 1_000),
            "an honest peer must still be admitted after a flood",
        );
    }

    /// The per-peer budget is RECLAIMED as entries age out — it is a live
    /// occupancy cap, not a lifetime quota. Without the sweep's bookkeeping a
    /// peer would be permanently throttled after one busy window.
    #[test]
    fn per_peer_budget_is_returned_when_entries_expire() {
        let gate = ScopedAnnRelayGate::new();
        const PEER_A: u64 = 7;
        for index in 0..ScopedAnnRelayGate::MAX_ENTRIES_PER_PEER as u64 {
            assert!(gate.admit_fresh(PEER_A, key_n(index, 1), 1_000));
        }
        // At budget: refused.
        assert!(!gate.admit_fresh(PEER_A, key_n(u64::MAX, 1), 1_000));

        // Past the horizon the slots return and the peer is admissible again.
        let later = 1_000 + ScopedAnnRelayGate::RETENTION_SECS;
        assert!(gate.admit_fresh(PEER_A, key_n(u64::MAX, 1), later));
        assert_eq!(gate.len(), 1, "the expired window was fully reclaimed");
    }

    // ---------------- decide_scoped_relay ----------------

    /// Build a valid owner-scoped relay frame at `hop` and return it with the
    /// provider's derived node id (the required ingress for a hop-0 frame).
    fn build_owner_frame(
        hop: u8,
        provider_seed: u8,
        generation: u64,
        expires_at: u64,
    ) -> (Vec<u8>, u64) {
        use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
        use crate::adapter::net::behavior::org_authority::OwnerAudienceCredential;
        use crate::adapter::net::identity::EntityKeypair;

        let provider = EntityKeypair::from_bytes([provider_seed; 32]);
        let org = OrgKeypair::from_bytes([1u8; 32]);
        let credential = OwnerAudienceCredential::generate(org.org_id());
        let cert = OrgMembershipCert::issue_at(
            &org,
            provider.entity_id().clone(),
            5,
            0,
            1_000_000,
            0x1234,
        );
        let envelope = ScopedCapabilityAnnouncement::build_owner(
            &provider,
            org.org_id(),
            cert,
            credential.audience_handle,
            credential.discovery_key(),
            generation,
            expires_at,
            b"owner-descriptor",
        )
        .expect("build owner envelope");
        let provider_node = provider.entity_id().node_id();
        (
            ScopedCapabilityRelayFrame::encode(hop, &envelope.to_bytes()),
            provider_node,
        )
    }

    #[test]
    fn decide_relay_rejects_the_unresolved_from_node() {
        let gate = ScopedAnnRelayGate::new();
        let (frame, _) = build_owner_frame(1, 0x20, 1, 1_000_000);
        assert!(
            decide_scoped_relay(&frame, 0, &gate, 1_000).is_none(),
            "from_node == 0 (unresolved) is refused"
        );
        assert_eq!(gate.len(), 0, "a rejected frame never primes the gate");
        // The same frame from a real ingress is admitted (hop > 0 skips origin).
        assert!(decide_scoped_relay(&frame, 0xABCD, &gate, 1_000).is_some());
    }

    #[test]
    fn decide_relay_drops_a_malformed_frame_without_priming_the_gate() {
        let gate = ScopedAnnRelayGate::new();
        // Valid frame prefix, garbage envelope → outer verify (`from_bytes`) fails.
        let bad = ScopedCapabilityRelayFrame::encode(1, b"not-a-valid-envelope");
        assert!(decide_scoped_relay(&bad, 0xABCD, &gate, 1_000).is_none());
        // A bad version prefix is rejected at frame decode.
        assert!(decide_scoped_relay(&[0xFF, 0x00, 0x01], 0xABCD, &gate, 1_000).is_none());
        assert_eq!(
            gate.len(),
            0,
            "malformed / unsigned frames never prime the dedup gate"
        );
    }

    #[test]
    fn decide_relay_binds_the_direct_origin_at_hop_zero() {
        let gate = ScopedAnnRelayGate::new();
        let (frame, provider_node) = build_owner_frame(0, 0x21, 1, 1_000_000);
        // A hop-0 (direct) frame whose ingress is NOT the provider is refused.
        assert!(
            decide_scoped_relay(&frame, provider_node ^ 1, &gate, 1_000).is_none(),
            "a hop-0 frame from the wrong session peer is refused"
        );
        assert_eq!(gate.len(), 0);
        // The provider's own session admits it.
        assert!(decide_scoped_relay(&frame, provider_node, &gate, 1_000).is_some());
    }

    /// A copy from a peer that is not believed about the provider does not turn
    /// the one that comes after it into a duplicate.
    #[test]
    fn a_copy_from_somebody_not_believed_keeps_nobody_elses_out() {
        let gate = ScopedAnnRelayGate::new();
        let (frame, provider_node) = build_owner_frame(1, 0x24, 1, 1_000_000);
        let from = |peer, believed| {
            let believes = |about| {
                assert_eq!(about, provider_node);
                believed
            };
            decide_scoped_relay_from(&frame, peer, &gate, 1_000, believes).is_some()
        };
        assert!(!from(0xBAD, false));
        assert_eq!(gate.len(), 0);
        assert!(from(0xABCD, true));
        assert!(!from(0xABCE, true), "that is one");
    }

    #[test]
    fn decide_relay_rejects_an_expired_envelope() {
        let gate = ScopedAnnRelayGate::new();
        let (frame, _) = build_owner_frame(1, 0x22, 1, 1_000);
        assert!(
            decide_scoped_relay(&frame, 0xABCD, &gate, 1_000 + RELAY_EXPIRY_SKEW_SECS + 1)
                .is_none(),
            "an envelope dead past the relay skew is dropped"
        );
        assert_eq!(gate.len(), 0);
    }

    #[test]
    fn decide_relay_admits_once_and_forwards_below_the_cap() {
        let gate = ScopedAnnRelayGate::new();
        let (frame, _) = build_owner_frame(1, 0x23, 1, 1_000_000);
        let admit = decide_scoped_relay(&frame, 0xABCD, &gate, 1_000).expect("admitted");
        let fwd = admit.forward.expect("forwarded below the cap");
        let decoded = ScopedCapabilityRelayFrame::decode(&fwd).expect("decode forward");
        assert_eq!(decoded.hop_count, 2, "hop incremented on forward");
        // The envelope bytes are preserved verbatim across the forward.
        let orig = ScopedCapabilityRelayFrame::decode(&frame).unwrap();
        assert_eq!(decoded.envelope, orig.envelope);
        // A re-flood of the identical outer identity is dropped — no second fanout.
        assert!(
            decide_scoped_relay(&frame, 0xABCD, &gate, 1_000).is_none(),
            "a duplicate frame does not re-forward"
        );
    }

    /// A duplicate is recognised from its claimed identity alone, and only a
    /// duplicate is: anything that would change the gate still verifies.
    #[test]
    fn a_duplicate_is_dropped_before_its_signature_is_checked() {
        let gate = ScopedAnnRelayGate::new();
        let (frame, _) = build_owner_frame(2, 0x24, 7, 1_000_000);
        let decoded = ScopedCapabilityRelayFrame::decode(&frame).unwrap();
        let envelope = ScopedCapabilityAnnouncement::from_bytes(decoded.envelope).unwrap();
        let claimed = ScopedCapabilityAnnouncement::claimed_identity(decoded.envelope).unwrap();
        assert_eq!(&claimed.provider, envelope.provider());
        assert_eq!(&claimed.grant_id, envelope.grant_id());
        assert_eq!(&claimed.audience_handle, envelope.audience_handle());
        assert_eq!(claimed.generation, envelope.generation());
        assert_eq!(claimed.parts, envelope.is_parts());
        let parts = claimed.parts;
        let key = RelayDedupKey {
            provider: claimed.provider,
            grant_id: claimed.grant_id,
            audience_handle: claimed.audience_handle,
            generation: claimed.generation,
        };

        assert!(!gate.would_drop_duplicate(&key, parts, 2, 1_000), "unseen");
        // A forged first copy must not make the real one look like a duplicate.
        let mut forged = frame.clone();
        *forged.last_mut().unwrap() ^= 1;
        assert!(decide_scoped_relay(&forged, 0xABCD, &gate, 1_000).is_none());
        assert_eq!(gate.len(), 0);
        assert!(decide_scoped_relay(&frame, 0xABCD, &gate, 1_000).is_some());

        assert!(gate.would_drop_duplicate(&key, parts, 2, 1_000));
        assert!(gate.would_drop_duplicate(&key, parts, 3, 1_000));
        assert!(
            !gate.would_drop_duplicate(&key, parts, 1, 1_000),
            "a shorter path updates the entry, so it must verify"
        );
        let horizon = 1_000 + ScopedAnnRelayGate::RETENTION_SECS;
        assert!(!gate.would_drop_duplicate(&key, parts, 2, horizon));

        // So a forged copy claiming a shorter path changes nothing.
        let mut shorter = forged.clone();
        shorter[1] = 1;
        assert!(decide_scoped_relay(&shorter, 0xABCD, &gate, 1_000).is_none());
        assert!(!gate.would_drop_duplicate(&key, parts, 1, 1_000));
        let honest = ScopedCapabilityRelayFrame::encode(1, decoded.envelope);
        assert!(decide_scoped_relay(&honest, 0xABCD, &gate, 1_000).is_some());
    }

    // ------------------------------------------------------------------
    // Slice 11, decision 2B — parts envelopes share one slot per provider.
    // ------------------------------------------------------------------

    /// Parts identities of one owner set across a retention horizon, as the
    /// org emitter floods them for 1,024 services with 43-byte names: the era
    /// of 52 parts, its re-flood, and four keep-alives (renewed re-seals are
    /// unicast and never reach a gate). Measured from the real emitter in
    /// `mesh::capability_parts::org::tests::a_link_carrying_a_hundred_full_owner_sets_forwards_every_parts_envelope`.
    const FULL_SET_IDENTITIES: u64 = 108;

    /// A granted (non-owner) relay identity: a real grant id.
    fn granted_key(index: u64, generation: u64) -> RelayDedupKey {
        RelayDedupKey {
            grant_id: [0x22; 32],
            ..key_n(index, generation)
        }
    }

    /// Offer `count` parts identities of provider `provider` from `peer`,
    /// returning how many were admitted fresh.
    fn offer_parts(gate: &ScopedAnnRelayGate, peer: u64, provider: u64, count: u64) -> u64 {
        (0..count)
            .filter(|generation| {
                gate.admit_part(peer, key_n(provider, 1_000 + generation), 1, 1_000)
                    == RelayAdmission::Fresh
            })
            .count() as u64
    }

    /// Heavy parts traffic on a link must not starve that link's legacy and
    /// granted envelopes. Before decision 2B every parts envelope took a slot
    /// of the link's 1,024, so a few dozen full owner sets filled it and the
    /// fail-closed refusal then dropped every scoped envelope on the link.
    ///
    /// Red-witness: charging a gate slot per parts identity (the code before
    /// 2B) refuses the parts flood past 1,024 and then every legacy envelope.
    #[test]
    fn legacy_and_granted_envelopes_pass_while_parts_traffic_is_heavy() {
        let gate = ScopedAnnRelayGate::new();
        const LINK: u64 = 0x11;
        const OTHER: u64 = 0x22;
        // As many full owner sets as one link's parts budget holds.
        let providers =
            ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PEER as u64 / FULL_SET_IDENTITIES;
        for provider in 0..providers {
            assert_eq!(
                offer_parts(&gate, LINK, provider, FULL_SET_IDENTITIES),
                FULL_SET_IDENTITIES,
                "provider {provider}'s whole set must be forwarded",
            );
        }
        let (legacy, shares, parts) = gate.occupancy_for_test();
        assert_eq!((legacy, shares), (0, providers as usize));
        assert_eq!(parts as u64, providers * FULL_SET_IDENTITIES);

        // The link's remaining slots all take legacy and granted envelopes.
        let room = ScopedAnnRelayGate::MAX_ENTRIES_PER_PEER as u64 - providers;
        for index in 0..room {
            let key = if index % 2 == 0 {
                key_n(1_000_000 + index, 1)
            } else {
                granted_key(1_000_000 + index, 1)
            };
            assert_eq!(
                gate.admit(LINK, key, 0, 1_000),
                RelayAdmission::Fresh,
                "legacy/granted envelope {index} on the busy link was refused",
            );
        }
        // And another link is untouched.
        assert!(gate.admit_fresh(OTHER, granted_key(u64::MAX, 1), 1_000));
    }

    /// A provider that floods more parts envelopes per horizon than its
    /// share admits is refused alone: other providers on the same link keep
    /// their whole sets. Its share holds 256 identities, evicting its oldest
    /// for newer ones, until it has admitted
    /// [`ScopedAnnRelayGate::MAX_PART_ADMISSIONS_PER_PROVIDER`].
    ///
    /// Red-witness: removing the admission bound lets the greedy provider's
    /// evictions spend the link's whole parts budget, and the honest sets are
    /// refused; removing the per-provider bound altogether does the same.
    #[test]
    fn one_provider_over_its_share_is_bounded_without_affecting_others() {
        let gate = ScopedAnnRelayGate::new();
        const LINK: u64 = 0x33;
        const GREEDY: u64 = 0xBAD;
        let flood = 2 * ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PEER as u64;
        assert_eq!(
            offer_parts(&gate, LINK, GREEDY, flood),
            ScopedAnnRelayGate::MAX_PART_ADMISSIONS_PER_PROVIDER as u64,
            "one provider is capped at its share's admissions",
        );
        let (_, shares, held) = gate.occupancy_for_test();
        assert_eq!(
            (shares, held),
            (1, ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER),
            "and holds one share's worth",
        );
        for provider in 0..100 {
            assert_eq!(
                offer_parts(&gate, LINK, provider, FULL_SET_IDENTITIES),
                FULL_SET_IDENTITIES,
                "provider {provider} must not pay for the greedy one",
            );
        }
        assert!(gate.admit_fresh(LINK, key_n(u64::MAX, 1), 1_000));
        // Its share still deduplicates: a copy of an identity it holds drops,
        // and so does one it evicted.
        let newest = 1_000 + ScopedAnnRelayGate::MAX_PART_ADMISSIONS_PER_PROVIDER as u64 - 1;
        assert_eq!(
            gate.admit_part(LINK, key_n(GREEDY, newest), 1, 1_000),
            RelayAdmission::Drop,
        );
        assert_eq!(
            gate.admit_part(LINK, key_n(GREEDY, 1_000), 1, 1_000),
            RelayAdmission::Drop,
        );
    }

    /// Decision 1A follow-up: a provider whose share is full is admitted its
    /// NEWEST identity, and the share evicts its oldest. Refusing the newest
    /// lost the latest revision and the keep-alive refreshes while keeping
    /// envelopes they superseded, so members behind the relay saw stale state
    /// until the horizon. The evicted identity is not re-admitted while the
    /// share is full: a late copy is no newer than everything held.
    ///
    /// Red-witness: refusing the newest identity of a full share (the gate
    /// before this change) drops generation 1,256.
    #[test]
    fn a_full_share_evicts_its_oldest_identity_for_a_newer_one() {
        let gate = ScopedAnnRelayGate::new();
        const LINK: u64 = 0x55;
        const PROVIDER: u64 = 7;
        let share = ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER as u64;
        assert_eq!(offer_parts(&gate, LINK, PROVIDER, share), share);
        let newest = 1_000 + share;
        assert_eq!(
            gate.admit_part(LINK, key_n(PROVIDER, newest), 1, 1_000),
            RelayAdmission::Fresh,
            "the newest identity of a full share is admitted",
        );
        assert_eq!(gate.occupancy_for_test(), (0, 1, share as usize));
        assert_eq!(gate.counters().parts_evicted, 1);
        assert_eq!(
            gate.admit_part(LINK + 1, key_n(PROVIDER, 1_000), 1, 1_000),
            RelayAdmission::Drop,
            "the evicted oldest is not re-admitted while the share is full",
        );
        assert_eq!(
            gate.admit_part(LINK, key_n(PROVIDER, 1_001), 0, 1_000),
            RelayAdmission::ShorterPath,
            "the next oldest is still held",
        );
        assert_eq!(gate.counters().parts_refused, 1);
        assert_eq!(gate.counters().parts_evicted, 1);
    }

    /// An eviction stays inside the full share: it takes that provider's own
    /// oldest identity, never another provider's, however much older that
    /// one is, and the global and per-peer bounds never evict at all (the
    /// witnesses above: a fresh peer's part is refused when the total is
    /// full).
    ///
    /// Red-witness: evicting the gate's oldest parts identity across every
    /// share evicts B's generation 1, which is then re-admitted.
    #[test]
    fn an_eviction_stays_inside_the_full_share() {
        let gate = ScopedAnnRelayGate::new();
        const LINK: u64 = 0x66;
        const A: u64 = 1;
        const B: u64 = 2;
        for generation in 1..=10 {
            assert_eq!(
                gate.admit_part(LINK, key_n(B, generation), 1, 1_000),
                RelayAdmission::Fresh
            );
        }
        let share = ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER as u64;
        assert_eq!(offer_parts(&gate, LINK, A, share + 1), share + 1);
        assert_eq!(gate.counters().parts_evicted, 1);
        assert_eq!(
            gate.occupancy_for_test(),
            (0, 2, share as usize + 10),
            "A holds its share, B all ten",
        );
        for generation in 1..=10 {
            assert_eq!(
                gate.admit_part(LINK, key_n(B, generation), 1, 1_000),
                RelayAdmission::Drop,
                "B's identity {generation} is still held",
            );
        }
        assert_eq!(
            gate.admit_part(LINK, key_n(A, 1_000), 1, 1_000),
            RelayAdmission::Drop,
            "A's oldest went",
        );
    }

    /// An eviction frees room in the share, never in the deliverer's budget:
    /// the evicted identity stays charged to the peer that delivered it until
    /// its own horizon. So a link whose providers churn their shares still
    /// gets at most its parts budget forwarded per horizon, fail-closed, and
    /// gets it back at the horizon.
    ///
    /// Red-witness: returning an evicted identity's charge at eviction lets
    /// one link forward past its parts budget.
    #[test]
    fn an_evicted_identity_stays_charged_to_its_deliverer_until_its_horizon() {
        let gate = ScopedAnnRelayGate::new();
        const LINK: u64 = 0x77;
        let admissions = ScopedAnnRelayGate::MAX_PART_ADMISSIONS_PER_PROVIDER as u64;
        let budget = ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PEER as u64;
        let providers = budget / admissions;
        for provider in 0..providers {
            assert_eq!(offer_parts(&gate, LINK, provider, admissions), admissions);
        }
        let (_, _, held) = gate.occupancy_for_test();
        assert_eq!(
            held as u64,
            providers * ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER as u64,
            "the link holds a share per provider",
        );
        assert_eq!(
            offer_parts(&gate, LINK, providers, 1),
            0,
            "but has forwarded its whole parts budget: refused, fail-closed",
        );
        assert_eq!(
            offer_parts(&gate, LINK + 1, providers, 1),
            1,
            "another link is not"
        );
        let later = 1_000 + ScopedAnnRelayGate::RETENTION_SECS;
        assert_eq!(
            gate.admit_part(LINK, key_n(providers + 1, 1), 1, later),
            RelayAdmission::Fresh,
            "the budget returns at the horizon",
        );
    }

    /// An org insider (or anyone with a session) minting providers spends one
    /// gate slot per provider, so it still runs into the per-peer and global
    /// slot caps, fail-closed as before: its own link's legacy envelopes are
    /// refused once it has filled its share, and nothing is evicted.
    ///
    /// Red-witness: opening a share without charging a gate slot lets the
    /// minter hold every provider it offers.
    #[test]
    fn an_insider_minting_providers_still_hits_the_gates_overall_caps() {
        let gate = ScopedAnnRelayGate::new();
        const MINTER: u64 = 0xBAD;
        const HONEST: u64 = 0x600D;
        let per_peer = ScopedAnnRelayGate::MAX_ENTRIES_PER_PEER as u64;

        // One peer: capped at its own slot share.
        let admitted: u64 = (0..2 * per_peer)
            .map(|provider| offer_parts(&gate, MINTER, provider, 1))
            .sum();
        assert_eq!(admitted, per_peer, "a minting peer is capped at its slots");
        assert!(
            !gate.admit_fresh(MINTER, key_n(u64::MAX, 1), 1_000),
            "and its legacy envelopes are refused, fail-closed, as before",
        );
        assert!(
            gate.admit_fresh(HONEST, key_n(u64::MAX, 1), 1_000),
            "another peer is not",
        );

        // Every peer minting: the global slot cap holds, fail-closed.
        let gate = ScopedAnnRelayGate::new();
        let peers = (ScopedAnnRelayGate::MAX_ENTRIES as u64).div_ceil(per_peer);
        for peer in 0..peers {
            let admitted: u64 = (0..per_peer)
                .map(|n| offer_parts(&gate, 0x1000 + peer, peer * per_peer + n, 1))
                .sum();
            assert_eq!(admitted, per_peer);
        }
        let (legacy, shares, _) = gate.occupancy_for_test();
        assert_eq!(legacy + shares, ScopedAnnRelayGate::MAX_ENTRIES);
        assert_eq!(
            offer_parts(&gate, HONEST, u64::MAX, 1),
            0,
            "a new provider is refused when the gate is full",
        );
        assert!(!gate.admit_fresh(HONEST, key_n(u64::MAX - 1, 1), 1_000));
        assert_eq!(
            gate.admit_part(0x1000, key_n(0, 1_000), 1, 1_000),
            RelayAdmission::Drop,
            "an admitted identity was not evicted to make room",
        );
    }

    /// The parts side has its own memory bound: identities per ingress peer
    /// and in total, however few slots their shares take. A peer's parts flood
    /// is refused at its eighth, and every peer's at the total.
    ///
    /// Red-witness: removing the per-peer parts bound lets one peer's minted
    /// providers fill the total; removing the total bound lets the gate grow
    /// past it.
    #[test]
    fn parts_identities_are_bounded_per_peer_and_in_total() {
        let gate = ScopedAnnRelayGate::new();
        let share = ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PROVIDER as u64;
        let peer_cap = ScopedAnnRelayGate::MAX_PART_IDENTITIES_PER_PEER as u64;
        let providers_per_peer = peer_cap / share;
        let peers = ScopedAnnRelayGate::MAX_PART_IDENTITIES as u64 / peer_cap;
        for peer in 0..peers {
            let base = peer * (providers_per_peer + 1);
            for n in 0..providers_per_peer {
                assert_eq!(offer_parts(&gate, 0x1000 + peer, base + n, share), share);
            }
            assert_eq!(
                offer_parts(&gate, 0x1000 + peer, base + providers_per_peer, 1),
                0,
                "peer {peer} is refused past its parts budget",
            );
            assert!(
                gate.admit_fresh(0x1000 + peer, key_n(u64::MAX - peer, 1), 1_000),
                "its legacy slots are untouched by its parts",
            );
        }
        let (_, _, parts) = gate.occupancy_for_test();
        assert_eq!(parts, ScopedAnnRelayGate::MAX_PART_IDENTITIES);
        assert_eq!(
            offer_parts(&gate, 0x9999, u64::MAX, 1),
            0,
            "the parts side is full: a fresh peer's part is refused",
        );
        assert!(
            gate.admit_fresh(0x9999, key_n(u64::MAX - 0x9999, 1), 1_000),
            "and legacy envelopes still pass",
        );
    }

    /// A share's identities age out on the local horizon like legacy ones,
    /// and its slot returns with its last identity, by sweep or by release.
    ///
    /// Red-witness: the sweep keeping an emptied share's slot leaves the
    /// minter's link full after the horizon.
    #[test]
    fn a_shares_slot_and_identities_return_at_the_horizon_and_on_release() {
        let gate = ScopedAnnRelayGate::new();
        const LINK: u64 = 0x44;
        let per_peer = ScopedAnnRelayGate::MAX_ENTRIES_PER_PEER as u64;
        for provider in 0..per_peer {
            assert_eq!(offer_parts(&gate, LINK, provider, 2), 2);
        }
        assert!(!gate.admit_fresh(LINK, key_n(u64::MAX, 1), 1_000));

        // Release: an identity, then the share's last, returning its slot.
        gate.release_part(&key_n(0, 1_000));
        assert!(!gate.admit_fresh(LINK, key_n(u64::MAX, 1), 1_000));
        gate.release_part(&key_n(0, 1_001));
        assert_eq!(
            gate.occupancy_for_test(),
            (0, per_peer as usize - 1, 2 * per_peer as usize - 2)
        );
        assert!(gate.admit_fresh(LINK, key_n(u64::MAX, 1), 1_000));
        // Releasing what the gate does not hold is harmless.
        gate.release_part(&key_n(0, 1_000));
        gate.release_part(&key_n(u64::MAX - 1, 1));

        // The horizon: every share and its slot are reclaimed, so the link
        // has its whole slot share again.
        let later = 1_000 + ScopedAnnRelayGate::RETENTION_SECS;
        for index in 0..per_peer {
            assert!(
                gate.admit_fresh(LINK, key_n(2_000_000 + index, 1), later),
                "slot {index} of the link was not returned at the horizon",
            );
        }
        assert_eq!(gate.occupancy_for_test(), (per_peer as usize, 0, 0));
        assert_eq!(
            gate.admit_part(LINK + 1, key_n(1, 1_000), 1, later),
            RelayAdmission::Fresh,
            "a forgotten identity is admissible again",
        );
    }

    /// §8 holds for parts identities: a strictly shorter path re-forwards
    /// without re-ingesting, and dedup is global across ingress peers.
    #[test]
    fn a_parts_identity_dedups_globally_and_keeps_the_shorter_path_rule() {
        let gate = ScopedAnnRelayGate::new();
        let key = key_n(5, 1_000);
        assert_eq!(
            gate.admit_part(1, key.clone(), 4, 1_000),
            RelayAdmission::Fresh
        );
        assert_eq!(
            gate.admit_part(2, key.clone(), 4, 1_000),
            RelayAdmission::Drop
        );
        assert_eq!(
            gate.admit_part(2, key.clone(), 2, 1_000),
            RelayAdmission::ShorterPath
        );
        assert_eq!(
            gate.admit_part(1, key.clone(), 2, 1_000),
            RelayAdmission::Drop
        );
        assert_eq!(gate.len(), 1);
    }

    /// Build a valid owner-scoped PARTS envelope (version 2) relay frame,
    /// sealed to `credential` (one org's owner audience).
    fn build_parts_frame(
        credential: &crate::adapter::net::behavior::org_authority::OwnerAudienceCredential,
        hop: u8,
        provider_seed: u8,
        generation: u64,
    ) -> Vec<u8> {
        use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
        use crate::adapter::net::identity::EntityKeypair;

        let provider = EntityKeypair::from_bytes([provider_seed; 32]);
        let org = OrgKeypair::from_bytes([1u8; 32]);
        let cert = OrgMembershipCert::issue_at(
            &org,
            provider.entity_id().clone(),
            5,
            0,
            1_000_000,
            0x1234,
        );
        let envelope = ScopedCapabilityAnnouncement::build_owner_part(
            &provider,
            org.org_id(),
            cert,
            credential.audience_handle,
            credential.discovery_key(),
            generation,
            1_000_000,
            b"an opaque part",
            1_280,
        )
        .expect("build parts envelope");
        assert!(envelope.is_parts());
        ScopedCapabilityRelayFrame::encode(hop, &envelope.to_bytes())
    }

    /// `decide_scoped_relay` reads the version from the cleartext framing and
    /// charges a parts envelope to its provider's share; a descriptor envelope
    /// keeps a slot of its own.
    ///
    /// Red-witness: routing every envelope through `admit` charges each parts
    /// envelope a slot.
    #[test]
    fn decide_relay_charges_a_parts_envelope_to_its_providers_share() {
        use crate::adapter::net::behavior::org::OrgKeypair;
        use crate::adapter::net::behavior::org_authority::OwnerAudienceCredential;
        let credential =
            OwnerAudienceCredential::generate(OrgKeypair::from_bytes([1u8; 32]).org_id());
        let gate = ScopedAnnRelayGate::new();
        for generation in 1..=3 {
            let frame = build_parts_frame(&credential, 1, 0x30, generation);
            let admit = decide_scoped_relay(&frame, 0xABCD, &gate, 1_000).expect("admitted");
            assert!(admit.forward.is_some() && admit.ingest_locally);
        }
        assert_eq!(gate.occupancy_for_test(), (0, 1, 3));
        let (frame, _) = build_owner_frame(1, 0x31, 1, 1_000_000);
        assert!(decide_scoped_relay(&frame, 0xABCD, &gate, 1_000).is_some());
        assert_eq!(gate.occupancy_for_test(), (1, 1, 3));
        // A re-delivered parts envelope is a duplicate.
        let frame = build_parts_frame(&credential, 1, 0x30, 2);
        assert!(decide_scoped_relay(&frame, 0xABCD, &gate, 1_000).is_none());
    }

    #[test]
    fn decide_relay_admits_but_does_not_forward_at_the_hop_boundary() {
        let gate = ScopedAnnRelayGate::new();
        // A frame already at the last forwardable hop is still admitted (so the
        // local node opens it) but yields NO forward frame.
        let (frame, _) = build_owner_frame(MAX_CAPABILITY_HOPS - 1, 0x24, 1, 1_000_000);
        let admit =
            decide_scoped_relay(&frame, 0xABCD, &gate, 1_000).expect("admitted at boundary");
        assert!(
            admit.forward.is_none(),
            "a frame at the hop boundary is not forwarded"
        );
    }
}
