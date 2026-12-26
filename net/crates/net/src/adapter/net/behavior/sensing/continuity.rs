//! Observation state: evidence vs. continuity (plan §3.4, §4.5).
//!
//! Two independent facts, stored separately and never conflated:
//! what the provider last **attested** (signed, latest-wins) and
//! whether this consumer's **delivery stream** for the key is live.
//! The public projection is deliberately asymmetric — a stale
//! NotReady only costs unnecessary avoidance, while a stale Ready
//! selects a provider that may no longer be ready: **pessimism is
//! safe, optimism must be earned.**
//!
//! | attested | continuity | projected |
//! |---|---|---|
//! | Ready | Unestablished | **Unknown** |
//! | Ready | Established | Ready |
//! | NotReady | Unestablished or Established | NotReady |
//! | ProviderUnknown | any | Unknown |
//! | any | Expired | Unknown |
//!
//! Continuity is a *stream-suspicion* rule (the failure detector's
//! trick — clock-free, composes per hop), NOT an evidence-age bound:
//! a signature proves authorship, not recency (§4.5). The suspicion
//! window is
//!
//! ```text
//! continuity_window = k × max(promised_cadence, own D)    (k = 3)
//! ```
//!
//! where the `max` term is load-bearing under relay down-sampling —
//! keying off `promised_cadence` alone would false-Unknown every
//! down-sampled subscriber. Registration also starts an
//! *establishment deadline* derived the same way: **Unestablished
//! expires too** (a warm-started cached NotReady on a dead stream
//! must not become permanent pessimism — plan §3.4, SI-0 test 14),
//! and only CONTINUITY-BEARING beats reset either deadline — a chain
//! of strictly-newer *cached* beats is not a live stream (SI-0
//! test 13).

use std::time::{Duration, Instant};

use super::incarnation::Incarnation;

/// What the provider signed: its own evaluation of the predicate.
/// `ProviderUnknown` is emitted only when the provider cannot
/// evaluate (unsupported predicate, transient failure, invalid
/// constraints) — consumer-side Unknown is *derived* via projection,
/// never attested.
///
/// Serde exists for the SI-1 wire codec
/// (`super::wire::ReadinessAttestation`, postcard); the signature
/// transcript never hashes a serde encoding — it uses the
/// fixed-width canonical tag in `super::wire`.
#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Serialize, serde::Deserialize)]
pub enum AttestedStatus {
    /// Predicate holds; work can start within the envelope.
    Ready,
    /// Predicate evaluated false.
    NotReady,
    /// The provider could not evaluate the predicate.
    ProviderUnknown,
}

/// Delivery-stream continuity for one `ReadinessKey` at one
/// consumer or relay (plan §3.4).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Continuity {
    /// Registered (possibly warm-started from a relay cache), but no
    /// continuity-bearing strictly-newer beat has arrived yet.
    Unestablished,
    /// A live post-registration stream has been observed within the
    /// window.
    Established,
    /// The window elapsed without a qualifying beat, or the path /
    /// incarnation / generation / scope broke. Projects Unknown.
    Expired,
}

/// The consumer-facing three-state surface (plan §3.4). Everything
/// richer stays internal to the overlay.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ProjectedReadiness {
    /// Attested Ready over established continuity.
    Ready,
    /// Attested NotReady (pessimism is safe — projected even while
    /// Unestablished, until the establishment deadline).
    NotReady,
    /// No trustworthy signal: unestablished/expired optimism or a
    /// provider that could not evaluate.
    Unknown,
}

/// The projection table (plan §3.4), as one pure function so the
/// full matrix is pinned by a single test.
pub const fn project(status: AttestedStatus, continuity: Continuity) -> ProjectedReadiness {
    match (status, continuity) {
        (_, Continuity::Expired) => ProjectedReadiness::Unknown,
        (AttestedStatus::Ready, Continuity::Established) => ProjectedReadiness::Ready,
        (AttestedStatus::Ready, Continuity::Unestablished) => ProjectedReadiness::Unknown,
        (AttestedStatus::NotReady, _) => ProjectedReadiness::NotReady,
        (AttestedStatus::ProviderUnknown, _) => ProjectedReadiness::Unknown,
    }
}

/// Why continuity was force-expired (plan §4.7) — observability
/// only; every reason projects identically.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DisruptReason {
    /// RT-5 withdrawal or failure-detector edge toward the provider.
    PathFailed,
    /// The provider's incarnation was superseded; the old stream's
    /// continuity cannot vouch for the new one.
    IncarnationSuperseded,
    /// The capability generation changed; every old-generation key
    /// is dead.
    GenerationChanged,
    /// The downstream's scope validation failed.
    ScopeValidationFailed,
}

/// The latest admitted attestation for one key, as held in the fold
/// overlay (plan §3.4). `continuity` lives beside the attested
/// fields but is maintained exclusively by [`ObservationCell`].
#[derive(Clone, Copy, Debug)]
pub struct ReadinessObservation {
    /// The provider-signed status, as attested — never overwritten
    /// by local suspicion (projection handles that).
    pub attested_status: AttestedStatus,
    /// Provider's estimate of time-to-start, when Ready.
    pub estimated_start: Option<Duration>,
    /// Boot epoch the attestation was signed under.
    pub source_incarnation: Incarnation,
    /// The provider's announce generation the attestation was signed
    /// under (v4.1: generation is attested content — the interest
    /// never binds it, and continuity never crosses it, §3.4).
    pub capability_generation: u64,
    /// Seq of the latest admitted beat (post-gate).
    pub last_seq: u64,
    /// The emission cadence the provider signed for this branch.
    pub promised_cadence: Duration,
    /// Stream continuity at this consumer.
    pub continuity: Continuity,
    /// Local arrival time of the latest admitted beat.
    pub locally_observed_at: Instant,
}

impl ReadinessObservation {
    /// Project through the §3.4 table.
    pub const fn projected(&self) -> ProjectedReadiness {
        project(self.attested_status, self.continuity)
    }
}

/// One admitted beat as delivered to a consumer or relay. The
/// `continuity_bearing` flag is **local delivery metadata on the
/// relay→downstream envelope** (plan §4.4) — a relay may only set it
/// while its own upstream continuity for the key is Established, so
/// establishment propagates hop-by-hop from the live origin stream.
/// It is never a field inside the origin-signed attestation.
#[derive(Clone, Copy, Debug)]
pub struct DeliveredBeat {
    /// Signed status.
    pub attested_status: AttestedStatus,
    /// Signed time-to-start estimate.
    pub estimated_start: Option<Duration>,
    /// Signed boot epoch.
    pub source_incarnation: Incarnation,
    /// Signed provider announce generation.
    pub capability_generation: u64,
    /// Signed sequence number.
    pub seq: u64,
    /// Signed emission cadence.
    pub promised_cadence: Duration,
    /// Envelope metadata: live-stream delivery (`true`) vs cached
    /// warm-start (`false`).
    pub continuity_bearing: bool,
}

/// Per-key continuity state machine (plan §3.4 transitions). Owns
/// the observation, both deadlines, and the projection; callers feed
/// it only **gate-admitted** beats ([`super::IncarnationSeqGate`])
/// and drive time explicitly through `expire_if_due` — no hidden
/// clock reads, so every SI-0 test controls the timeline.
#[derive(Debug)]
pub struct ObservationCell {
    observation: Option<ReadinessObservation>,
    continuity: Continuity,
    /// When the current continuity state times out: the
    /// establishment deadline while Unestablished, the suspicion
    /// deadline while Established. Meaningless once Expired.
    deadline: Instant,
    /// This consumer's own requested_sample_interval D.
    own_interval: Duration,
    /// k in the window rule.
    factor: u32,
    last_disrupt: Option<DisruptReason>,
    /// When the cell last became Established.
    established_at: Option<Instant>,
}

impl ObservationCell {
    /// Interest registration (plan §3.4): continuity starts
    /// Unestablished and the establishment deadline starts counting
    /// — before any beat arrives there is no `promised_cadence`, so
    /// the window derives from the consumer's own D alone.
    pub fn register(now: Instant, own_interval: Duration, factor: u32) -> Self {
        Self {
            observation: None,
            continuity: Continuity::Unestablished,
            deadline: now + own_interval.saturating_mul(factor),
            own_interval,
            factor,
            last_disrupt: None,
            established_at: None,
        }
    }

    fn window(&self, promised_cadence: Duration) -> Duration {
        promised_cadence
            .max(self.own_interval)
            .saturating_mul(self.factor)
    }

    /// SI-4 review (interval update): the consumer's — or the
    /// relay's aggregate — own D moved. Recompute the CURRENT
    /// deadline for the new window WITHOUT resetting continuity and
    /// without waiting for a fresh beat: the deadline's anchor (the
    /// last qualifying event) is preserved by shifting the deadline
    /// by the window delta, so tightening pulls the deadline
    /// earlier and loosening pushes it later, exactly. A no-op when
    /// the interval is unchanged; skipped once Expired (the
    /// deadline is meaningless there — the next beat rebuilds state
    /// as usual).
    pub fn update_interval(&mut self, own_interval: Duration) {
        if own_interval == self.own_interval {
            return;
        }
        // The deadline is meaningless once Expired (the next beat
        // rebuilds state) — just record the new interval.
        if self.continuity == Continuity::Expired {
            self.own_interval = own_interval;
            return;
        }
        // Re-anchor against the window that ACTUALLY backs the current
        // deadline (2026-07-15 review §7): the ESTABLISHMENT deadline
        // (Unestablished) is `own D × factor` and ignores
        // `promised_cadence` — there is no live stream to suspect yet,
        // so `register`/generation-reset never fold the promised
        // cadence in — while the SUSPICION deadline (Established) is
        // the `k × max(promised, own)` continuity window. Using the
        // Established window for BOTH left an Unestablished cell that
        // had warm-started a beat whose `promised_cadence` exceeds
        // own D with a deadline that failed to move on an interval
        // change (the max term absorbed the delta).
        let old_window = self.deadline_window(self.own_interval);
        self.own_interval = own_interval;
        let new_window = self.deadline_window(own_interval);
        if new_window >= old_window {
            self.deadline += new_window - old_window;
        } else if let Some(deadline) = self.deadline.checked_sub(old_window - new_window) {
            self.deadline = deadline;
        }
    }

    /// The window backing the CURRENT deadline for a candidate own D.
    /// Unestablished → the establishment deadline `own D × factor`
    /// (the promised cadence is irrelevant before a live stream
    /// exists); Established → the `k × max(promised, own)` suspicion
    /// window. Meaningless once Expired (unused there).
    fn deadline_window(&self, own_interval: Duration) -> Duration {
        match self.continuity {
            Continuity::Established => {
                let promised = self
                    .observation
                    .as_ref()
                    .map(|obs| obs.promised_cadence)
                    .unwrap_or(Duration::ZERO);
                promised.max(own_interval).saturating_mul(self.factor)
            }
            Continuity::Unestablished | Continuity::Expired => {
                own_interval.saturating_mul(self.factor)
            }
        }
    }

    /// Apply one gate-admitted beat.
    ///
    /// - A **continuity-bearing** beat establishes (from
    ///   Unestablished, Established, or Expired — a resumed live
    ///   stream is how continuity recovers) and re-arms the
    ///   suspicion deadline from `max(promised_cadence, own D)`.
    /// - A **warm-start** beat updates the attested content but
    ///   NEVER touches continuity or either deadline: a chain of
    ///   strictly-newer cached beats is not a live stream, so it
    ///   must neither establish nor postpone expiry (SI-0 tests
    ///   13/14).
    /// - Continuity never carries across an incarnation boundary: a
    ///   warm-started beat from a NEW incarnation expires ESTABLISHED
    ///   continuity (§4.7) — the earned optimism the old stream can
    ///   no longer vouch for — until the new stream establishes on
    ///   its own live beat. An Unestablished cell has no earned
    ///   optimism to revoke: a cached Ready still projects Unknown
    ///   and a cached NotReady still projects NotReady (pessimism is
    ///   safe), both bounded by the unchanged establishment deadline.
    /// - Continuity never carries across a GENERATION boundary
    ///   either (v4.1, §3.4) — but a generation change is a
    ///   *redefinition*, not a failure signal: the cell resets to a
    ///   fresh observation (Unestablished, establishment deadline
    ///   restarted), so a warm-started NotReady under the new
    ///   generation still projects (pessimism is safe) while a
    ///   warm-started Ready must earn continuity anew.
    /// - A deadline that has already passed expires the cell FIRST
    ///   (SENSE-01), exactly as the maintenance tick would have. A
    ///   cell is only ticked every few seconds while windows can be
    ///   sub-second, and without this a provisional beat arriving
    ///   between the deadline and the tick found the cell still
    ///   Established, kept it so, and the ingress derived a
    ///   continuity-bearing feed from that state: an upstream relay's
    ///   flushed cached beat became live continuity downstream.
    pub fn on_admitted_beat(&mut self, now: Instant, beat: DeliveredBeat) {
        self.expire_if_due(now);
        let crossed_incarnation = self
            .observation
            .is_some_and(|obs| obs.source_incarnation != beat.source_incarnation);
        let crossed_generation = self
            .observation
            .is_some_and(|obs| obs.capability_generation != beat.capability_generation);

        if beat.continuity_bearing {
            if self.continuity != Continuity::Established {
                self.established_at = Some(now);
            }
            self.continuity = Continuity::Established;
            self.deadline = now + self.window(beat.promised_cadence);
            self.last_disrupt = None;
        } else if crossed_incarnation && self.continuity == Continuity::Established {
            self.continuity = Continuity::Expired;
            self.last_disrupt = Some(DisruptReason::IncarnationSuperseded);
        } else if crossed_generation {
            self.continuity = Continuity::Unestablished;
            self.deadline = now + self.own_interval.saturating_mul(self.factor);
            self.last_disrupt = Some(DisruptReason::GenerationChanged);
        }

        self.observation = Some(ReadinessObservation {
            attested_status: beat.attested_status,
            estimated_start: beat.estimated_start,
            source_incarnation: beat.source_incarnation,
            capability_generation: beat.capability_generation,
            last_seq: beat.seq,
            promised_cadence: beat.promised_cadence,
            continuity: self.continuity,
            locally_observed_at: now,
        });
    }

    /// Drive the clock: past-deadline Unestablished OR Established
    /// states expire (plan §3.4 — "Unestablished expires too").
    pub fn expire_if_due(&mut self, now: Instant) {
        if self.continuity != Continuity::Expired && now >= self.deadline {
            self.continuity = Continuity::Expired;
            if let Some(obs) = &mut self.observation {
                obs.continuity = Continuity::Expired;
            }
        }
    }

    /// Force-expire (plan §4.7): route withdrawal, path failure,
    /// generation change, scope-validation failure.
    pub fn disrupt(&mut self, reason: DisruptReason) {
        self.continuity = Continuity::Expired;
        self.last_disrupt = Some(reason);
        if let Some(obs) = &mut self.observation {
            obs.continuity = Continuity::Expired;
        }
    }

    /// The cell's current own-D (the interval its deadline window is anchored
    /// to). Crate-internal observability seam (used by the `MeshNode`
    /// consumer-cell-interval test accessor) — the shared local-consumer cell
    /// must carry the derived local aggregate (review L1 follow-up); kept
    /// `pub(crate)` so it does not widen the public sensing API — and gated with
    /// its only caller now that that accessor is test-only (review-pass-2 §1).
    #[cfg(any(test, feature = "fixtures"))]
    pub(crate) fn own_interval(&self) -> Duration {
        self.own_interval
    }

    /// Current projection (no observation yet → Unknown).
    pub fn projected(&self) -> ProjectedReadiness {
        match &self.observation {
            None => ProjectedReadiness::Unknown,
            Some(obs) => project(obs.attested_status, self.continuity),
        }
    }

    /// Projection at a CALLER-supplied instant, without mutating anything.
    ///
    /// Mirrors [`Self::expire_if_due`]'s bound without applying it, so a READ
    /// path can evaluate freshness at one captured `now` — no `&mut`, no second
    /// lock, and no worker tick required to turn expired evidence into
    /// `Unknown`. The comparison is `now >= deadline`, the same boundary the
    /// mutating driver uses, so the two cannot disagree about the exact instant
    /// a cell stops vouching for anything.
    ///
    /// Deliberately NOT a `deadline()` getter: keeping `deadline` private keeps
    /// the expiry rule in ONE place, next to `expire_if_due`, where a call site
    /// cannot drift from it.
    pub(crate) fn projected_at(&self, now: Instant) -> ProjectedReadiness {
        if now >= self.deadline {
            return ProjectedReadiness::Unknown;
        }
        self.projected()
    }

    /// When an established cell has gone without an update for half its window.
    /// Several are overdue by then, and there is still time to subscribe again
    /// before the cell runs out. `None`: it is not established.
    pub(crate) fn quiet_at(&self) -> Option<Instant> {
        let left = self.deadline_window(self.own_interval) / 2;
        (self.continuity == Continuity::Established)
            .then(|| self.deadline.checked_sub(left))
            .flatten()
    }

    /// Whether the last update would still count, had nothing voided it.
    #[cfg(feature = "redex")]
    pub(crate) fn within_window(&self, now: Instant) -> bool {
        self.observation.is_some() && now < self.deadline
    }

    /// Since when live updates have been arriving. `None` if they are not, or
    /// are overdue ([`Self::quiet_at`]).
    pub(crate) fn live_since(&self, now: Instant) -> Option<Instant> {
        self.quiet_at().filter(|quiet| now < *quiet)?;
        self.established_at
    }

    /// The instant this cell stops vouching (fixtures/tests only).
    ///
    /// Exposed so a witness can assert the EXACT boundary — `deadline - 1ns`
    /// still projects, `deadline` does not — instead of sleeping past a window
    /// and hoping. Production reads freshness through
    /// [`Self::projected_at`] alone.
    ///
    /// `pub(crate)` for the reason [`Self::own_interval`] is: its only caller
    /// is in this crate, and a `pub` method on a `pub` type in a `pub` module
    /// is nameable by any consumer that turns `fixtures` on, however hidden it
    /// is from rustdoc.
    #[cfg(any(test, feature = "fixtures"))]
    #[doc(hidden)]
    pub(crate) fn deadline_for_test(&self) -> Instant {
        self.deadline
    }

    /// Current continuity state.
    pub const fn continuity(&self) -> Continuity {
        self.continuity
    }

    /// The latest admitted observation, if any.
    pub fn observation(&self) -> Option<&ReadinessObservation> {
        self.observation.as_ref()
    }

    /// The reason for the last forced expiry, if continuity was
    /// disrupted rather than timed out.
    pub const fn last_disrupt(&self) -> Option<DisruptReason> {
        self.last_disrupt
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const K: u32 = 3;
    const D: Duration = Duration::from_millis(100);

    fn beat(seq: u64, status: AttestedStatus, bearing: bool) -> DeliveredBeat {
        DeliveredBeat {
            attested_status: status,
            estimated_start: None,
            source_incarnation: Incarnation::new(1),
            capability_generation: 4,
            seq,
            promised_cadence: Duration::from_millis(100),
            continuity_bearing: bearing,
        }
    }

    /// SI-4 review P1: an interval change re-anchors the CURRENT
    /// deadline for the new window without resetting continuity —
    /// tightening pulls the deadline earlier, loosening pushes it
    /// later, both exactly, and neither requires a fresh beat.
    #[test]
    fn interval_update_reanchors_deadline_without_resetting_continuity() {
        let t0 = Instant::now();
        // own D = 200 ms dominates the 100 ms promised cadence:
        // window = 3 × 200 = 600 ms from the establishing beat.
        let mut cell = ObservationCell::register(t0, Duration::from_millis(200), K);
        let t1 = t0 + Duration::from_millis(50);
        cell.on_admitted_beat(t1, beat(1, AttestedStatus::Ready, true));
        assert_eq!(cell.continuity(), Continuity::Established);

        // TIGHTEN to 100 ms: window becomes 3 × max(100, 100) =
        // 300 ms, still anchored at t1 — continuity survives the
        // update, and expiry honors the NEW deadline exactly.
        cell.update_interval(Duration::from_millis(100));
        assert_eq!(cell.continuity(), Continuity::Established);
        cell.expire_if_due(t1 + Duration::from_millis(299));
        assert_eq!(cell.continuity(), Continuity::Established);
        cell.expire_if_due(t1 + Duration::from_millis(301));
        assert_eq!(
            cell.continuity(),
            Continuity::Expired,
            "the tightened window expires at the re-anchored deadline",
        );

        // LOOSEN on a fresh established cell: 200 ms → 400 ms moves
        // the deadline out to t1 + 1200 ms.
        let mut cell = ObservationCell::register(t0, Duration::from_millis(200), K);
        cell.on_admitted_beat(t1, beat(1, AttestedStatus::Ready, true));
        cell.update_interval(Duration::from_millis(400));
        cell.expire_if_due(t1 + Duration::from_millis(1199));
        assert_eq!(
            cell.continuity(),
            Continuity::Established,
            "the loosened window holds past the old deadline",
        );
        cell.expire_if_due(t1 + Duration::from_millis(1201));
        assert_eq!(cell.continuity(), Continuity::Expired);
    }

    #[test]
    fn interval_update_reanchors_an_unestablished_deadline_by_own_d_not_promised() {
        // 2026-07-15 review §7: the ESTABLISHMENT deadline is
        // own D × factor and ignores promised_cadence (there is no
        // live stream to suspect yet). A warm-start beat can carry a
        // promised_cadence far LARGER than own D; an interval change
        // must still re-anchor the establishment deadline by the own-D
        // window delta, not the max(promised, own) window — otherwise
        // the max term absorbs the delta and the deadline never moves.
        let t0 = Instant::now();
        // own D = 100 ms, factor 3 → establishment deadline t0 + 300 ms.
        let mut cell = ObservationCell::register(t0, D, K);
        // A warm-start (non-bearing) beat with a promised cadence far
        // above own D: updates content only — still Unestablished, and
        // the establishment deadline stays t0 + 300 ms.
        let mut warm = beat(1, AttestedStatus::NotReady, false);
        warm.promised_cadence = Duration::from_secs(1);
        cell.on_admitted_beat(t0, warm);
        assert_eq!(cell.continuity(), Continuity::Unestablished);

        // Loosen own D to 200 ms → the establishment deadline must move
        // to t0 + 200 × 3 = 600 ms (own D drives it), NOT stay at
        // 300 ms as it would if the 1 s promised cadence dominated.
        cell.update_interval(Duration::from_millis(200));
        cell.expire_if_due(t0 + Duration::from_millis(599));
        assert_eq!(
            cell.continuity(),
            Continuity::Unestablished,
            "the loosened establishment deadline has not fired yet",
        );
        cell.expire_if_due(t0 + Duration::from_millis(600));
        assert_eq!(
            cell.continuity(),
            Continuity::Expired,
            "the establishment deadline re-anchored to own D × factor",
        );
    }

    /// SENSE-01: a provisional (non-bearing) beat that arrives after
    /// the deadline but before any maintenance tick cannot keep an
    /// Established cell live — the cell expires first, and the beat only
    /// updates the attested content.
    #[test]
    fn a_provisional_beat_past_the_deadline_cannot_keep_continuity() {
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(1, AttestedStatus::Ready, true));
        assert_eq!(cell.continuity(), Continuity::Established);
        let deadline = cell.deadline_for_test();

        // Same incarnation and generation, newer sequence, no tick yet.
        cell.on_admitted_beat(
            deadline + Duration::from_millis(1),
            beat(2, AttestedStatus::Ready, false),
        );
        assert_eq!(
            cell.continuity(),
            Continuity::Expired,
            "an elapsed deadline expires the cell before a cached beat is applied"
        );
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);

        // Before the deadline the same beat is a content update only.
        let mut live = ObservationCell::register(t0, D, K);
        live.on_admitted_beat(t0, beat(1, AttestedStatus::Ready, true));
        live.on_admitted_beat(
            live.deadline_for_test() - Duration::from_millis(1),
            beat(2, AttestedStatus::Ready, false),
        );
        assert_eq!(live.continuity(), Continuity::Established);

        // And a live beat after the deadline still re-establishes.
        cell.on_admitted_beat(
            deadline + Duration::from_millis(2),
            beat(3, AttestedStatus::Ready, true),
        );
        assert_eq!(cell.continuity(), Continuity::Established);
    }

    #[test]
    fn generation_change_starts_a_fresh_observation() {
        // v4.1 §3.4: continuity never crosses a generation change,
        // but the change is a redefinition, not a failure — the cell
        // resets to Unestablished with a restarted establishment
        // deadline.
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(10, AttestedStatus::Ready, true));
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);

        // Warm-started Ready under the NEW generation: optimism must
        // be earned anew.
        let mut regen = beat(11, AttestedStatus::Ready, false);
        regen.capability_generation = 5;
        cell.on_admitted_beat(t0 + D, regen);
        assert_eq!(cell.continuity(), Continuity::Unestablished);
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
        assert_eq!(cell.last_disrupt(), Some(DisruptReason::GenerationChanged));

        // The restarted establishment deadline still fires (stale
        // pessimism/optimism cannot sit forever)…
        cell.expire_if_due(t0 + D + D * K);
        assert_eq!(cell.continuity(), Continuity::Expired);

        // …and a live beat under the new generation establishes.
        let mut live = beat(12, AttestedStatus::Ready, true);
        live.capability_generation = 5;
        cell.on_admitted_beat(t0 + D * 5, live);
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);

        // The NotReady polarity: a fresh-generation warm-started
        // NotReady projects immediately (pessimism is safe).
        let mut pessimist = ObservationCell::register(t0, D, K);
        pessimist.on_admitted_beat(t0, beat(1, AttestedStatus::NotReady, true));
        let mut regen_nr = beat(2, AttestedStatus::NotReady, false);
        regen_nr.capability_generation = 5;
        pessimist.on_admitted_beat(t0 + D, regen_nr);
        assert_eq!(pessimist.projected(), ProjectedReadiness::NotReady);
    }

    #[test]
    fn live_beat_under_a_new_generation_establishes_immediately() {
        // A generation change resets a WARM-START to Unestablished
        // (covered by `generation_change_starts_a_fresh_observation`)
        // — but a CONTINUITY-BEARING beat is live evidence of a
        // stream under the new generation, so it establishes at once,
        // exactly like a live beat crossing an incarnation. The
        // continuity_bearing branch is checked FIRST by design: a
        // live beat IS the establishment, never "wait for the next
        // one." (Guards against turning generation-crossing into a
        // spurious Unknown gap on live streams.)
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(10, AttestedStatus::Ready, true));
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);

        // Live (bearing) Ready under a NEW generation: establishes
        // immediately, projects Ready, no disruption recorded.
        let mut live_regen = beat(11, AttestedStatus::Ready, true);
        live_regen.capability_generation = 5;
        cell.on_admitted_beat(t0 + D, live_regen);
        assert_eq!(
            cell.continuity(),
            Continuity::Established,
            "a live beat under the new generation IS the establishment",
        );
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);
        assert_eq!(cell.last_disrupt(), None);
        assert_eq!(
            cell.observation().unwrap().capability_generation,
            5,
            "the observation tracks the new generation",
        );

        // The re-armed suspicion deadline runs from this live beat
        // (promised_cadence == D == 100 ms → window 300 ms), not from
        // the old generation's beat.
        cell.expire_if_due(t0 + D + Duration::from_millis(299));
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);
        cell.expire_if_due(t0 + D + Duration::from_millis(300));
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
    }

    #[test]
    fn projection_table_is_pinned_exactly() {
        use AttestedStatus::*;
        use Continuity::*;
        use ProjectedReadiness as P;
        let table = [
            (Ready, Unestablished, P::Unknown), // optimism must be earned
            (Ready, Established, P::Ready),
            (Ready, Expired, P::Unknown),
            (NotReady, Unestablished, P::NotReady), // pessimism is safe
            (NotReady, Established, P::NotReady),
            (NotReady, Expired, P::Unknown),
            (ProviderUnknown, Unestablished, P::Unknown),
            (ProviderUnknown, Established, P::Unknown),
            (ProviderUnknown, Expired, P::Unknown),
        ];
        for (status, continuity, expected) in table {
            assert_eq!(
                project(status, continuity),
                expected,
                "project({status:?}, {continuity:?})",
            );
        }
    }

    #[test]
    fn registration_starts_unestablished_and_expires_at_the_deadline() {
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        assert_eq!(cell.continuity(), Continuity::Unestablished);
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
        // One tick short of k×D: still waiting.
        cell.expire_if_due(t0 + D * K - Duration::from_millis(1));
        assert_eq!(cell.continuity(), Continuity::Unestablished);
        // At the establishment deadline: Expired.
        cell.expire_if_due(t0 + D * K);
        assert_eq!(cell.continuity(), Continuity::Expired);
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
    }

    #[test]
    fn warm_start_ready_projects_unknown_but_notready_projects_immediately() {
        // The single-hop freshness-laundering tripwire (plan §7
        // tripwire 2, SI-0 test 11): a cached Ready must never
        // become "fresh" by being forwarded. Pessimism doesn't wait.
        let t0 = Instant::now();
        let mut ready_cell = ObservationCell::register(t0, D, K);
        ready_cell.on_admitted_beat(t0, beat(100, AttestedStatus::Ready, false));
        assert_eq!(ready_cell.continuity(), Continuity::Unestablished);
        assert_eq!(ready_cell.projected(), ProjectedReadiness::Unknown);

        let mut notready_cell = ObservationCell::register(t0, D, K);
        notready_cell.on_admitted_beat(t0, beat(100, AttestedStatus::NotReady, false));
        assert_eq!(notready_cell.projected(), ProjectedReadiness::NotReady);
    }

    #[test]
    fn continuity_bearing_beat_establishes_and_ready_projects() {
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(100, AttestedStatus::Ready, false));
        cell.on_admitted_beat(t0 + D, beat(101, AttestedStatus::Ready, true));
        assert_eq!(cell.continuity(), Continuity::Established);
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);
    }

    #[test]
    fn cached_newer_beats_never_extend_the_establishment_deadline() {
        // SI-0 test 14 core: a warm-started cached NotReady whose
        // stream only ever produces further CACHED beats expires to
        // Unknown at the original establishment deadline — stale
        // pessimism cannot persist indefinitely, and strictly-newer
        // cache chatter is not a live stream (test 13's single-cell
        // face).
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(100, AttestedStatus::NotReady, false));
        assert_eq!(cell.projected(), ProjectedReadiness::NotReady);
        // Strictly-newer cached beats keep arriving inside the
        // window...
        cell.on_admitted_beat(t0 + D, beat(101, AttestedStatus::NotReady, false));
        cell.on_admitted_beat(t0 + D * 2, beat(102, AttestedStatus::NotReady, false));
        // ...but none of them is qualifying, so the ORIGINAL
        // deadline still fires.
        cell.expire_if_due(t0 + D * K);
        assert_eq!(cell.continuity(), Continuity::Expired);
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
    }

    #[test]
    fn established_expires_on_silence_and_a_live_beat_recovers() {
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(1, AttestedStatus::Ready, true));
        // promised_cadence == D == 100ms → window 300ms.
        cell.expire_if_due(t0 + Duration::from_millis(299));
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);
        cell.expire_if_due(t0 + Duration::from_millis(300));
        assert_eq!(cell.continuity(), Continuity::Expired);
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
        // The stream resumes: continuity recovers through a live
        // beat, not through cache re-delivery.
        let t1 = t0 + Duration::from_millis(400);
        cell.on_admitted_beat(t1, beat(2, AttestedStatus::Ready, false));
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
        cell.on_admitted_beat(t1 + D, beat(3, AttestedStatus::Ready, true));
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);
    }

    #[test]
    fn window_is_k_times_max_of_promised_cadence_and_own_interval() {
        // The max term is what keeps a down-sampled subscriber from
        // being false-Unknowned (plan §4.5): own D = 500ms dominates
        // a 100ms promised cadence.
        let t0 = Instant::now();
        let own_d = Duration::from_millis(500);
        let mut cell = ObservationCell::register(t0, own_d, K);
        cell.on_admitted_beat(t0, beat(1, AttestedStatus::Ready, true));
        // Way past k×promised_cadence (300ms), inside k×D (1500ms):
        // still Established.
        cell.expire_if_due(t0 + Duration::from_millis(1499));
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);
        cell.expire_if_due(t0 + Duration::from_millis(1500));
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);

        // And the other direction: a slow provider cadence (1s)
        // dominates a strict own D (100ms) — the consumer must not
        // suspect a stream that is delivering exactly as promised.
        let mut slow = ObservationCell::register(t0, D, K);
        let mut b = beat(1, AttestedStatus::Ready, true);
        b.promised_cadence = Duration::from_secs(1);
        slow.on_admitted_beat(t0, b);
        slow.expire_if_due(t0 + Duration::from_millis(2999));
        assert_eq!(slow.projected(), ProjectedReadiness::Ready);
        slow.expire_if_due(t0 + Duration::from_secs(3));
        assert_eq!(slow.projected(), ProjectedReadiness::Unknown);
    }

    #[test]
    fn continuity_never_carries_across_incarnations() {
        // §4.7: a new incarnation's stream must EARN continuity; the
        // old stream's establishment cannot vouch for it.
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(50, AttestedStatus::Ready, true));
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);
        // Warm-started (cached) beat from the NEW incarnation.
        let mut restarted = beat(1, AttestedStatus::Ready, false);
        restarted.source_incarnation = Incarnation::new(2);
        cell.on_admitted_beat(t0 + D, restarted);
        assert_eq!(cell.continuity(), Continuity::Expired);
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
        assert_eq!(
            cell.last_disrupt(),
            Some(DisruptReason::IncarnationSuperseded),
        );
        // The new incarnation establishes on its own live beat.
        let mut live = beat(2, AttestedStatus::Ready, true);
        live.source_incarnation = Incarnation::new(2);
        cell.on_admitted_beat(t0 + D * 2, live);
        assert_eq!(cell.projected(), ProjectedReadiness::Ready);
    }

    #[test]
    fn incarnation_crossing_expires_only_established_optimism() {
        // The incarnation-crossing disruption targets ESTABLISHED
        // continuity — the earned optimism the old stream can no
        // longer vouch for. An UNESTABLISHED cell has none to revoke,
        // so a cached new-incarnation beat must NOT force-expire it:
        // a warm-started NotReady keeps projecting NotReady (pessimism
        // is safe), bounded by the unchanged establishment deadline.
        let t0 = Instant::now();

        // Unestablished NotReady, then a new-incarnation warm-start:
        // stays NotReady, NO IncarnationSuperseded disruption.
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(1, AttestedStatus::NotReady, false));
        assert_eq!(cell.continuity(), Continuity::Unestablished);
        assert_eq!(cell.projected(), ProjectedReadiness::NotReady);
        let mut restarted = beat(2, AttestedStatus::NotReady, false);
        restarted.source_incarnation = Incarnation::new(2);
        cell.on_admitted_beat(t0 + D, restarted);
        assert_eq!(
            cell.continuity(),
            Continuity::Unestablished,
            "a new-incarnation warm-start does not force-expire an unestablished cell",
        );
        assert_eq!(
            cell.projected(),
            ProjectedReadiness::NotReady,
            "cached pessimism still projects — pessimism is safe across the boundary",
        );
        assert_eq!(
            cell.last_disrupt(),
            None,
            "no established optimism was revoked",
        );
        // …but it is NOT permanent: the ORIGINAL establishment
        // deadline (unchanged by the warm-start) still fires.
        cell.expire_if_due(t0 + D * K);
        assert_eq!(cell.continuity(), Continuity::Expired);
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);

        // The ESTABLISHED case is the one that revokes: an
        // established Ready loses continuity on the incarnation
        // boundary (the covered `continuity_never_carries_across_
        // incarnations` path — asserted here for the contrast).
        let mut established = ObservationCell::register(t0, D, K);
        established.on_admitted_beat(t0, beat(1, AttestedStatus::Ready, true));
        assert_eq!(established.projected(), ProjectedReadiness::Ready);
        let mut warm_new_inc = beat(2, AttestedStatus::Ready, false);
        warm_new_inc.source_incarnation = Incarnation::new(2);
        established.on_admitted_beat(t0 + D, warm_new_inc);
        assert_eq!(established.continuity(), Continuity::Expired);
        assert_eq!(
            established.last_disrupt(),
            Some(DisruptReason::IncarnationSuperseded),
        );
    }

    #[test]
    fn disrupt_expires_immediately_with_reason() {
        let t0 = Instant::now();
        let mut cell = ObservationCell::register(t0, D, K);
        cell.on_admitted_beat(t0, beat(1, AttestedStatus::Ready, true));
        cell.disrupt(DisruptReason::PathFailed);
        assert_eq!(cell.continuity(), Continuity::Expired);
        assert_eq!(cell.projected(), ProjectedReadiness::Unknown);
        assert_eq!(cell.last_disrupt(), Some(DisruptReason::PathFailed));
        let obs = cell.observation().unwrap();
        assert_eq!(obs.continuity, Continuity::Expired);
    }
}
