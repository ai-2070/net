//! Subnet session admission — S3 of
//! `docs/internal/plans/SUBNET_AUTH_PLAN.md`.
//!
//! Verifier-side state for the challenge/presentation exchange that
//! turns a presented [`SubnetCredentialSet`](super::auth::SubnetCredentialSet)
//! into an immutable [`VerifiedSubnetContext`] on one session
//! incarnation:
//!
//! - [`SubnetChallengeStore`] mints, retains, and consumes the
//!   one-use 32-byte challenges;
//! - [`SubnetContextStore`] holds the compiled contexts, keyed by
//!   session incarnation so a replaced session can never inherit its
//!   predecessor's authority.
//!
//! Both are bounded and self-evicting. The `auth_failures` map is the
//! cautionary precedent here: it has no cap and no eviction site, so
//! neither structure copies its shape.

use std::time::{Duration, Instant};

use dashmap::DashMap;

use super::auth::{
    ExpectedBinding, SubnetAuthError, SubnetCredentialSet, SubnetFloorRegistry,
    VerifiedSubnetContext,
};
use crate::adapter::net::identity::EntityId;

/// How long an unconsumed challenge stays valid. Short: the subject
/// signs and returns it in one round trip, and an unbounded window
/// would only widen the replay surface.
pub const SUBNET_CHALLENGE_TTL: Duration = Duration::from_secs(30);

/// Maximum outstanding challenges per peer. A peer that floods
/// admission attempts evicts only its own oldest entries.
pub const MAX_CHALLENGES_PER_PEER: usize = 4;

/// Maximum peers with outstanding challenges. Node-wide backstop
/// against a fan-out flood from many sources.
pub const MAX_CHALLENGE_PEERS: usize = 4096;

/// Current unix time in seconds, saturating at the epoch on a
/// pre-epoch clock rather than panicking (same discipline as the
/// token and org modules).
pub fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// One outstanding challenge, bound to the exact session incarnation
/// it was issued on.
#[derive(Debug, Clone)]
struct PendingChallenge {
    nonce: [u8; 32],
    session_id: u64,
    issued_at: Instant,
}

/// Verifier-side challenge state.
///
/// A challenge is single-use: [`Self::consume`] removes it whether or
/// not verification later succeeds, so a captured presentation cannot
/// be replayed against the same nonce.
#[derive(Debug, Default)]
pub struct SubnetChallengeStore {
    /// `node_id → outstanding challenges`, newest last.
    by_peer: DashMap<u64, Vec<PendingChallenge>>,
}

impl SubnetChallengeStore {
    /// Empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Mint and retain a fresh challenge for `node_id` on
    /// `session_id`, returning the nonce to send.
    ///
    /// Aborts rather than unwinding on RNG failure: a predictable
    /// challenge would let a captured presentation be replayed, the
    /// exact property this exchange exists to provide (same stance as
    /// `PermissionToken` nonce generation).
    pub fn issue(&self, node_id: u64, session_id: u64, now: Instant) -> Option<[u8; 32]> {
        if !self.by_peer.contains_key(&node_id) && self.by_peer.len() >= MAX_CHALLENGE_PEERS {
            // Pruning is otherwise per-peer, on that peer's own next
            // touch, so the ceiling can be held entirely by peers that
            // requested one challenge and never returned — long past
            // TTL, still counted. Sweeping here keeps the bound a cap
            // on live challenges rather than on peers ever seen, and
            // costs O(peers) only on the refusal path, which a caller
            // reaches only after 4096 completed handshakes.
            self.by_peer.retain(|_, slot| {
                slot.retain(|c| now.duration_since(c.issued_at) < SUBNET_CHALLENGE_TTL);
                !slot.is_empty()
            });
            // Check-then-insert below can overshoot the ceiling by the
            // number of concurrent issuers; immaterial at this bound.
            if self.by_peer.len() >= MAX_CHALLENGE_PEERS {
                return None;
            }
        }
        let mut nonce = [0u8; 32];
        if let Err(e) = getrandom::fill(&mut nonce) {
            eprintln!(
                "FATAL: subnet challenge getrandom failure ({e:?}); aborting to avoid a predictable challenge"
            );
            std::process::abort();
        }
        let mut slot = self.by_peer.entry(node_id).or_default();
        slot.retain(|c| now.duration_since(c.issued_at) < SUBNET_CHALLENGE_TTL);
        if slot.len() >= MAX_CHALLENGES_PER_PEER {
            slot.remove(0);
        }
        slot.push(PendingChallenge {
            nonce,
            session_id,
            issued_at: now,
        });
        Some(nonce)
    }

    /// Consume the challenge matching `nonce` on `session_id`,
    /// returning the binding a presentation must satisfy.
    ///
    /// Removal is unconditional on match: consumed on accept AND on
    /// reject, so a failed attempt cannot retry the same nonce. An
    /// expired entry is dropped and reported as absent.
    pub fn consume(
        &self,
        node_id: u64,
        session_id: u64,
        nonce: &[u8; 32],
        verifier: &EntityId,
        now: Instant,
    ) -> Option<ExpectedBinding> {
        let mut slot = self.by_peer.get_mut(&node_id)?;
        slot.retain(|c| now.duration_since(c.issued_at) < SUBNET_CHALLENGE_TTL);
        let idx = slot.iter().position(|c| {
            c.session_id == session_id
                && bool::from(subtle::ConstantTimeEq::ct_eq(&c.nonce[..], &nonce[..]))
        })?;
        let found = slot.remove(idx);
        let empty = slot.is_empty();
        drop(slot);
        if empty {
            self.by_peer.remove_if(&node_id, |_, v| v.is_empty());
        }
        Some(ExpectedBinding {
            session_id: found.session_id,
            verifier: verifier.clone(),
            verifier_nonce: found.nonce,
        })
    }

    /// Drop every challenge for a peer — session replacement, peer
    /// failure, and eviction all invalidate outstanding attempts.
    pub fn forget_peer(&self, node_id: u64) {
        self.by_peer.remove(&node_id);
    }

    /// Outstanding challenge count (diagnostics/tests).
    pub fn len(&self) -> usize {
        self.by_peer.iter().map(|e| e.value().len()).sum()
    }

    /// `true` when no challenge is outstanding.
    pub fn is_empty(&self) -> bool {
        self.by_peer.is_empty()
    }
}

/// Compiled per-session subnet contexts.
///
/// Keyed by `node_id` and validated against the live session id on
/// every read: a replaced incarnation reuses the node id, so the
/// stored `session_id` — not the map key — is what makes a stale
/// context unusable. This is the S3 answer to the plan's D3 note that
/// failure *suspicion* is the wrong lifetime boundary; nothing here
/// depends on the failure callback firing.
#[derive(Debug, Default)]
pub struct SubnetContextStore {
    by_peer: DashMap<u64, Admitted>,
    /// Held by whatever goes over the contexts because of a revocation or a
    /// topology move. [`Self::revalidate_after_floor`] replaces contexts,
    /// and one of the others that had already looked at the old value would
    /// then not find it to drop.
    revoking: parking_lot::Mutex<()>,
}

/// One admitted context, with what its issuer's grant has to satisfy.
#[derive(Debug)]
struct Admitted {
    ctx: VerifiedSubnetContext,
    issuer: Issuer,
}

/// What signed the leaf credential of a context: a subtree floor revokes a
/// delegated credential through the issuer's grant as well as its own.
#[derive(Debug, Clone, Copy)]
enum Issuer {
    /// Not recorded, so nothing can be said about it.
    Unknown,
    /// A root, which no floor covers.
    Root,
    /// The holder of an issuer grant at `scope`, of `generation`.
    Delegated {
        scope: super::TopologySubnetId,
        generation: u32,
    },
}

impl Admitted {
    /// Whether no floor in `floors` revokes the credentials: the two floor
    /// checks of [`verify_credential_set`], on the same inputs.
    ///
    /// [`verify_credential_set`]: super::auth::verify_credential_set
    fn satisfies(&self, floors: &SubnetFloorRegistry) -> bool {
        let at_least = |scope, generation| {
            generation >= floors.max_floor(&self.ctx.authority, self.ctx.topology_epoch, scope)
        };
        let issuer = match self.issuer {
            Issuer::Unknown => false,
            Issuer::Root => true,
            Issuer::Delegated { scope, generation } => at_least(scope, generation),
        };
        issuer && at_least(self.ctx.scope, self.ctx.generation)
    }
}

/// Whether `a` and `b` are the same admission, though perhaps judged at
/// different auth epochs.
fn same_admission(a: &VerifiedSubnetContext, b: &VerifiedSubnetContext) -> bool {
    let mut a = a.clone();
    a.subnet_auth_epoch = b.subnet_auth_epoch;
    a == *b
}

/// What [`SubnetContextStore::revalidate_after_floor`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FloorRevalidation {
    /// Contexts dropped, as a floor revokes their credentials.
    pub dropped: usize,
    /// Contexts whose credentials satisfy every floor, kept.
    pub kept: usize,
}

impl SubnetContextStore {
    /// Empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Install (or atomically replace) the context for `node_id`.
    /// Replacement publishes a whole new value — a live context is
    /// never mutated in place.
    ///
    /// The next subtree floor under its authority drops the context whatever
    /// it covers, as nothing is known of who issued the credentials. See
    /// [`Self::install_admitted`].
    pub fn install(&self, node_id: u64, ctx: VerifiedSubnetContext) {
        let issuer = Issuer::Unknown;
        self.by_peer.insert(node_id, Admitted { ctx, issuer });
    }

    /// [`Self::install`] a context compiled from `set`, which a subtree floor
    /// that does not revoke `set` leaves in place.
    pub fn install_admitted(
        &self,
        node_id: u64,
        ctx: VerifiedSubnetContext,
        set: &SubnetCredentialSet,
    ) {
        let issuer = match set {
            SubnetCredentialSet::Direct(_) => Issuer::Root,
            SubnetCredentialSet::OneHop { issuer_grant, .. } => Issuer::Delegated {
                scope: issuer_grant.scope,
                generation: issuer_grant.generation,
            },
        };
        self.by_peer.insert(node_id, Admitted { ctx, issuer });
    }

    /// Context for `node_id` iff it was compiled on `session_id`.
    /// A displaced incarnation gets `None` without any cleanup having
    /// had to run first.
    pub fn get_for_session(&self, node_id: u64, session_id: u64) -> Option<VerifiedSubnetContext> {
        let entry = self.by_peer.get(&node_id)?;
        (entry.ctx.session_id == session_id).then(|| entry.ctx.clone())
    }

    /// Drop the context for a peer (failure, eviction, withdrawal).
    pub fn forget_peer(&self, node_id: u64) {
        self.by_peer.remove(&node_id);
    }

    /// Drop `node_id`'s context only if it is still exactly `ctx` — the
    /// admission fence's rollback, which must never remove a newer
    /// context a concurrent admission installed. Returns whether one was
    /// dropped.
    pub fn forget_if_same(&self, node_id: u64, ctx: &VerifiedSubnetContext) -> bool {
        self.by_peer
            .remove_if(&node_id, |_, held| held.ctx == *ctx)
            .is_some()
    }

    /// The SUBNET-01 publication fence, run on a context the caller has
    /// JUST installed for `node_id`: re-read every revocation input
    /// verification consulted, and roll the install back (only if it is
    /// still exactly `ctx`) when any of them moved. A subtree floor that has
    /// already judged this install and kept it ([`Self::revalidate_after_floor`])
    /// does not refuse it.
    ///
    /// Each revocation kind raises its registry state BEFORE it scans
    /// this store for contexts to drop. So for any revocation racing an
    /// admission, either its scan runs after the install (and drops the
    /// context itself), or its raise is visible to the re-read here.
    /// Subtree floors and topology moves are caught through their
    /// epochs. A subject floor advances no epoch, so it is re-read
    /// directly — exactly as [`verify_admission`] judged it (the leaf's
    /// generation, and whether it was delegated: `one_hop`), never
    /// conservatively, or a subject re-credentialed above its floor could
    /// never be admitted.
    ///
    /// [`verify_admission`]: super::auth::verify_admission
    pub fn fence_installed(
        &self,
        node_id: u64,
        ctx: &VerifiedSubnetContext,
        current_topology_epoch: u32,
        floors: &SubnetFloorRegistry,
        one_hop: bool,
    ) -> Result<(), SubnetAuthError> {
        let refusal = if ctx.topology_epoch != current_topology_epoch {
            Some(SubnetAuthError::WrongTopologyEpoch)
        } else if floors.subject_refuses(
            &ctx.authority,
            ctx.topology_epoch,
            &ctx.subject,
            ctx.attachment,
            ctx.rights,
            ctx.generation,
            one_hop,
        ) {
            Some(SubnetAuthError::Revoked)
        } else {
            None
        };
        if let Some(e) = refusal {
            // At whatever auth epoch: a subtree floor may have had the
            // context judged again since the install, but not on this.
            self.by_peer
                .remove_if(&node_id, |_, held| same_admission(&held.ctx, ctx));
            return Err(e);
        }
        let current = floors.auth_epoch(&ctx.authority);
        if ctx.subnet_auth_epoch == current {
            return Ok(());
        }
        // A floor landed. It may have found the context installed, and that
        // it does not revoke it.
        let kept = self.by_peer.get(&node_id).is_some_and(|held| {
            held.ctx.subnet_auth_epoch == current && same_admission(&held.ctx, ctx)
        });
        if kept {
            return Ok(());
        }
        self.forget_if_same(node_id, ctx);
        Err(SubnetAuthError::Revoked)
    }

    /// Drop `node_id`'s context only if it is the admission at exactly
    /// `attachment` under `authority` (a peer's self-withdrawal names one
    /// admission; any other stays). Returns whether one was dropped.
    pub fn forget_if_at(
        &self,
        node_id: u64,
        authority: &EntityId,
        attachment: super::TopologySubnetId,
    ) -> bool {
        self.by_peer
            .remove_if(&node_id, |_, held| {
                &held.ctx.authority == authority && held.ctx.attachment == attachment
            })
            .is_some()
    }

    /// Judge `authority`'s contexts by its floors after one was raised: the
    /// off-path half of an accepted revocation floor. A context whose
    /// credentials a floor revokes is dropped. One whose credentials satisfy
    /// them all is replaced by the same context at the current auth epoch;
    /// until then the raised epoch refuses it.
    ///
    /// No revoked context gets the new epoch. As in
    /// [`verify_credential_set`], the epoch is read before the floors, and a
    /// floor is raised before its epoch: a floor not seen here has yet to
    /// raise the epoch, which then refuses what was kept, until this runs
    /// for that floor.
    ///
    /// [`verify_credential_set`]: super::auth::verify_credential_set
    pub fn revalidate_after_floor(
        &self,
        authority: &EntityId,
        floors: &SubnetFloorRegistry,
    ) -> FloorRevalidation {
        let _revoking = self.revoking.lock();
        let current = floors.auth_epoch(authority);
        let mut done = FloorRevalidation::default();
        for (node_id, ctx) in
            self.sample(|c| &c.authority == authority && c.subnet_auth_epoch < current)
        {
            let dashmap::mapref::entry::Entry::Occupied(mut held) = self.by_peer.entry(node_id)
            else {
                continue;
            };
            // Replaced since: not the context that was found stale.
            if held.get().ctx != ctx {
                continue;
            }
            if held.get().satisfies(floors) {
                let issuer = held.get().issuer;
                let ctx = VerifiedSubnetContext {
                    subnet_auth_epoch: current,
                    ..ctx
                };
                held.insert(Admitted { ctx, issuer });
                done.kept += 1;
            } else {
                held.remove();
                done.dropped += 1;
            }
        }
        done
    }

    /// Drop contexts whose authority auth epoch is behind `current`,
    /// whatever floor raised it. Returns how many were dropped.
    pub fn invalidate_stale_epoch(&self, authority: &EntityId, current: u64) -> usize {
        let _revoking = self.revoking.lock();
        let stale = self.sample(|c| &c.authority == authority && c.subnet_auth_epoch < current);
        self.remove_sampled(stale)
    }

    /// Drop only `subject`'s contexts under `authority` that a subject
    /// floor now covers (attachment at/under a floored scope, for a
    /// right the context holds). Every other peer's context — every
    /// sibling — is left exactly as it was: no re-admission, no churn.
    /// Returns how many were dropped.
    pub fn invalidate_subject(
        &self,
        authority: &EntityId,
        subject: &EntityId,
        floors: &super::auth::SubnetFloorRegistry,
    ) -> usize {
        let _revoking = self.revoking.lock();
        let stale = self.sample(|c| {
            &c.authority == authority
                && &c.subject == subject
                && floors.subject_covers(
                    authority,
                    c.topology_epoch,
                    subject,
                    c.attachment,
                    c.rights,
                )
        });
        self.remove_sampled(stale)
    }

    /// Drop contexts minted under a superseded topology epoch.
    /// Reparenting changes what a path means, so old ancestry
    /// authority must not survive it.
    pub fn invalidate_stale_topology(&self, current_topology_epoch: u32) -> usize {
        let _revoking = self.revoking.lock();
        let stale = self.sample(|c| c.topology_epoch != current_topology_epoch);
        self.remove_sampled(stale)
    }

    /// The contexts an invalidation will drop, each with the exact value it
    /// judged: the first half of an invalidation.
    fn sample(
        &self,
        stale: impl Fn(&VerifiedSubnetContext) -> bool,
    ) -> Vec<(u64, VerifiedSubnetContext)> {
        self.by_peer
            .iter()
            .filter(|e| stale(&e.value().ctx))
            .map(|e| (*e.key(), e.value().ctx.clone()))
            .collect()
    }

    /// The second half: drop each sampled context only if it is still the
    /// one that was judged (SUBNET-06). A re-admission can install a valid
    /// replacement between the sample and the removal, and removing by
    /// node id alone deleted it, so authority that had just been
    /// successfully admitted disappeared. Returns how many were dropped.
    fn remove_sampled(&self, sampled: Vec<(u64, VerifiedSubnetContext)>) -> usize {
        sampled
            .iter()
            .filter(|(node_id, ctx)| self.forget_if_same(*node_id, ctx))
            .count()
    }

    /// Installed context count (diagnostics/tests).
    pub fn len(&self) -> usize {
        self.by_peer.len()
    }

    /// `true` when no context is installed.
    pub fn is_empty(&self) -> bool {
        self.by_peer.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context(authority: &EntityId, session_id: u64, epoch: u64) -> VerifiedSubnetContext {
        let subject = crate::adapter::net::identity::EntityKeypair::generate();
        VerifiedSubnetContext {
            authority: authority.clone(),
            attachment: super::super::TopologySubnetId::new(&[1]),
            scope: super::super::TopologySubnetId::new(&[1]),
            topology_epoch: 0,
            subject: subject.entity_id().clone(),
            subject_node: subject.entity_id().node_id(),
            session_id,
            rights: super::super::auth::SubnetRights::ALL,
            generation: 1,
            subnet_auth_epoch: epoch,
            expires_at: u64::MAX,
            credential_set_hash: [0x5A; 32],
        }
    }

    /// SUBNET-06: an invalidation sampled the stale node ids, then removed
    /// whatever context occupied each key. A re-admission that installed a
    /// valid replacement between the two lost it: authority that had just
    /// been admitted disappeared. Only the sampled context is removed.
    #[test]
    fn an_invalidation_spares_a_replacement_installed_after_its_sample() {
        let authority = crate::adapter::net::identity::EntityKeypair::generate()
            .entity_id()
            .clone();
        let store = SubnetContextStore::new();
        let node = 0x42;
        store.install(node, context(&authority, 1, 1));

        // A floor raised the auth epoch to 2: the epoch-1 context is stale.
        let sampled = store.sample(|c| c.authority == authority && c.subnet_auth_epoch < 2);
        assert_eq!(sampled.len(), 1);

        // The peer re-admits under the new epoch before the removal runs.
        let replacement = context(&authority, 2, 2);
        store.install(node, replacement.clone());

        assert_eq!(store.remove_sampled(sampled), 0, "nothing stale is left");
        assert_eq!(
            store.get_for_session(node, 2),
            Some(replacement),
            "the replacement survives the invalidation it raced"
        );

        // With nothing racing, the invalidation still drops a stale one.
        store.install(node, context(&authority, 3, 1));
        assert_eq!(store.invalidate_stale_epoch(&authority, 2), 1);
        assert!(store.is_empty());
    }

    /// The peer ceiling must cap *live* challenges, not peers ever
    /// seen. Per-peer pruning runs only when that peer is touched
    /// again, so peers that request one challenge and never return
    /// would otherwise hold the ceiling forever and wedge admission
    /// for every peer the store has not seen.
    #[test]
    fn the_peer_ceiling_reclaims_expired_peers_before_refusing() {
        let store = SubnetChallengeStore::new();
        let t0 = Instant::now();
        for peer in 0..MAX_CHALLENGE_PEERS as u64 {
            assert!(store.issue(peer, 1, t0).is_some(), "fill peer {peer}");
        }

        // While every entry is live the ceiling holds for a new peer
        // (a known peer is still served — it adds no map entry).
        let newcomer = MAX_CHALLENGE_PEERS as u64 + 7;
        assert!(store.issue(newcomer, 1, t0).is_none());
        assert!(store.issue(0, 2, t0).is_some());

        // Past TTL the same refusal path reclaims the expired peers
        // instead of refusing on their count.
        let expired = t0 + SUBNET_CHALLENGE_TTL;
        assert!(
            store.issue(newcomer, 1, expired).is_some(),
            "an all-expired ceiling must not refuse a new peer"
        );
        assert_eq!(store.len(), 1, "only the newcomer's challenge survives");
    }

    /// The sweep removes only expired entries — a live challenge
    /// issued shortly before the ceiling refusal is still consumable
    /// afterwards.
    #[test]
    fn the_ceiling_sweep_spares_live_challenges() {
        let store = SubnetChallengeStore::new();
        let t0 = Instant::now();
        for peer in 0..(MAX_CHALLENGE_PEERS as u64 - 1) {
            assert!(store.issue(peer, 1, t0).is_some());
        }
        let live_peer = MAX_CHALLENGE_PEERS as u64;
        let mid = t0 + SUBNET_CHALLENGE_TTL / 2;
        let live_nonce = store.issue(live_peer, 9, mid).expect("fills the ceiling");

        let later = t0 + SUBNET_CHALLENGE_TTL;
        let newcomer = live_peer + 1;
        assert!(store.issue(newcomer, 1, later).is_some());

        let verifier = EntityId::from_bytes([0xAB; 32]);
        assert!(
            store
                .consume(live_peer, 9, &live_nonce, &verifier, later)
                .is_some(),
            "the live challenge must survive the sweep"
        );
        assert!(
            store.consume(0, 1, &live_nonce, &verifier, later).is_none(),
            "swept peers are gone"
        );
    }
}
