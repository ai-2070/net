//! Replica-set selection for [`PlacementStrategy::Standard`] and
//! [`PlacementStrategy::ColocationStrict`] channels.
//!
//! `REDEX_DISTRIBUTED_PLAN.md` §4: replicas are the top N candidates by
//! `PlacementFilter::placement_score` for `Artifact::Replica`, re-selected
//! on roster change. `REDEX_REPLICA_PLACEMENT_PLAN.md` settles how nodes
//! agree on that set without coordinating: every node computes it from
//! data every node sees the same way.
//!
//! - **Candidates** are the nodes advertising the channel's
//!   `dataforts:replica-candidate:<id>` tag, which a node carries while
//!   it has the channel open.
//! - **Scoring** uses only axes whose inputs are announced data:
//!   colocation, intent (against the default registry, the same on every
//!   node) and storage resources. RTT proximity, leadership anti-affinity
//!   and node-local custom filters differ by viewer, so they don't choose
//!   replicas; election still ranks the chosen replicas by RTT.
//! - **Selection** is the top `factor` by score, ties to the lower NodeId.
//!
//! The same capability view therefore yields the same set on every node.
//!
//! [`PlacementStrategy::Standard`]: super::PlacementStrategy::Standard
//! [`PlacementStrategy::ColocationStrict`]: super::PlacementStrategy::ColocationStrict

use std::sync::Arc;

use crate::adapter::net::behavior::capability::CapabilitySet;
use crate::adapter::net::behavior::placement::{
    Artifact, ColocationPolicy, IntentMatchPolicy, IntentRegistry, NodeId, PlacementFilter,
    ResourceAxis, StandardPlacement,
};
use crate::adapter::net::channel::ChannelName;
use crate::adapter::net::MeshNode;
use crate::error::AdapterError;

use super::replication::ChannelId;

/// Pick the replica set: candidates with a positive score, ranked by
/// score (highest first) then NodeId (lowest first), the first `factor`
/// of them, returned in ascending NodeId order so two resolutions compare
/// equal exactly when they name the same nodes.
///
/// `score` returning `None` or a non-positive / non-finite value
/// excludes the candidate (`StandardPlacement` reports a strict
/// colocation miss as `0.0`).
pub fn select_replica_set(
    candidates: impl IntoIterator<Item = NodeId>,
    factor: usize,
    score: impl Fn(NodeId) -> Option<f32>,
) -> Vec<NodeId> {
    let mut scored: Vec<(NodeId, f32)> = candidates
        .into_iter()
        .filter_map(|node| {
            score(node)
                .filter(|s| s.is_finite() && *s > 0.0)
                .map(|s| (node, s))
        })
        .collect();
    scored.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    scored.dedup_by_key(|(node, _)| *node);
    let mut set: Vec<NodeId> = scored.into_iter().take(factor).map(|(n, _)| n).collect();
    set.sort_unstable();
    set
}

/// Resolves a channel's replica set while its replication runtime runs.
/// Installed for `Standard` / `ColocationStrict` channels; `Pinned`
/// channels have a fixed set and no resolver.
#[async_trait::async_trait]
pub trait ReplicaSetResolver: Send + Sync {
    /// The replica set now, as [`select_replica_set`] returns it.
    fn resolve(&self) -> Vec<NodeId>;

    /// The replication factor the set is resolved to.
    fn factor(&self) -> usize;

    /// How long a short set must stay unchanged before this node joins
    /// it. A node that resolves fewer than `factor` replicas may simply
    /// not have heard the other candidates yet; joining at once would
    /// make it the leader of a set of one, beside another such leader
    /// elsewhere, and writes on both would diverge. A full set joins at
    /// once.
    fn settle_window(&self) -> std::time::Duration;

    /// Make sure this node advertises itself as a candidate. Called every
    /// tick, so it must be cheap when the advertisement is in place; it
    /// re-announces when a concurrent capability rewrite dropped it.
    async fn ensure_candidate(&self);

    /// How often the mesh has refused the advertisement since the last call.
    fn take_refusals(&self) -> u64 {
        0
    }

    /// Stop advertising this node as a candidate (the runtime is
    /// shutting down).
    async fn withdraw_candidate(&self);
}

/// The production resolver: candidates from the mesh's capability fold,
/// scored by [`StandardPlacement`] with the viewer-independent axes.
pub struct MeshReplicaPlacement {
    mesh: Arc<MeshNode>,
    /// This resolver's claim on the channel's candidate tag (see
    /// `MeshNode::claim_replica_candidate`).
    holder: u64,
    /// Set once the graceful `withdraw_candidate` released the claim, so
    /// `Drop` doesn't release it twice.
    released: std::sync::atomic::AtomicBool,
    channel: ChannelName,
    channel_id: ChannelId,
    factor: usize,
    strict: bool,
    /// The replica artifact's capabilities: `placement_metadata` as its
    /// metadata, which the colocation and intent axes read.
    artifact_caps: CapabilitySet,
    /// The set last resolved, and the capability fold's content generation it
    /// was resolved at. Every input is in an announcement's payload, so it
    /// stands until one of those changes. Keep-alives do not count.
    resolved: parking_lot::Mutex<Option<(u64, Vec<NodeId>)>>,
    /// When to try to advertise again, after the mesh refused.
    retry_at: parking_lot::Mutex<Option<tokio::time::Instant>>,
    refusals: std::sync::atomic::AtomicU64,
}

/// How long after a refused advertisement the next one is tried. The refusal
/// stands until other capabilities go, and finding out costs a walk of the
/// whole set under the lock that every announce takes: once a tick, a few
/// dozen refused channels kept it busy.
const REFUSED_RETRY: std::time::Duration = std::time::Duration::from_secs(30);

impl MeshReplicaPlacement {
    /// A resolver for `channel` choosing `factor` replicas. `strict`
    /// selects `ColocationStrict` semantics (the colocation hint is a
    /// requirement, not a preference).
    pub fn new(
        mesh: Arc<MeshNode>,
        channel: ChannelName,
        factor: usize,
        strict: bool,
        placement_metadata: &std::collections::BTreeMap<String, String>,
    ) -> Self {
        let artifact_caps = CapabilitySet {
            metadata: placement_metadata.clone(),
            ..CapabilitySet::default()
        };
        let holder = NEXT_CANDIDATE_HOLDER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let channel_id = ChannelId::from_name(&channel);
        mesh.register_replica_candidate_holder(holder, channel_id.as_bytes());
        Self {
            mesh,
            holder,
            released: std::sync::atomic::AtomicBool::new(false),
            channel_id,
            channel,
            factor,
            strict,
            artifact_caps,
            resolved: parking_lot::Mutex::new(None),
            retry_at: parking_lot::Mutex::new(None),
            refusals: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn resolve_now(&self) -> Vec<NodeId> {
        let candidates = self
            .mesh
            .find_replica_candidates(self.channel_id.as_bytes());
        let fold = self.mesh.capability_fold();
        let placement = StandardPlacement::new(fold)
            .with_colocation_policy(if self.strict {
                ColocationPolicy::StrictRequired
            } else {
                ColocationPolicy::SoftPreference
            })
            .with_intent_match(IntentMatchPolicy::Strict)
            .with_intent_registry(IntentRegistry::defaults())
            .with_resource_axis(ResourceAxis::Storage);
        let artifact = Artifact::Replica {
            channel: &self.channel,
            capabilities: &self.artifact_caps,
        };
        select_replica_set(candidates, self.factor, |node| {
            placement.placement_score(&node, &artifact)
        })
    }
}

#[async_trait::async_trait]
impl ReplicaSetResolver for MeshReplicaPlacement {
    fn resolve(&self) -> Vec<NodeId> {
        // Read before resolving: a change that lands meanwhile is then seen
        // as one, next time.
        let generation = self.mesh.capability_fold().content_generation();
        let mut resolved = self.resolved.lock();
        if let Some((at, set)) = resolved.as_ref() {
            if *at == generation {
                return set.clone();
            }
        }
        let set = self.resolve_now();
        *resolved = Some((generation, set.clone()));
        set
    }

    fn factor(&self) -> usize {
        self.factor
    }

    /// Two announce windows: a candidate's tag can reach a peer up to one
    /// window late (the origin's trailing flush), plus one of slack.
    fn settle_window(&self) -> std::time::Duration {
        self.mesh.min_announce_interval().saturating_mul(2)
    }

    fn take_refusals(&self) -> u64 {
        self.refusals.swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    async fn ensure_candidate(&self) {
        let now = tokio::time::Instant::now();
        if self.retry_at.lock().is_some_and(|at| now < at) {
            return;
        }
        // A claim after a graceful withdraw (a lifted REPL-07 quarantine)
        // re-arms the drop-time release, or an aborted runtime would leave
        // the re-claimed tag advertised.
        self.released
            .store(false, std::sync::atomic::Ordering::Release);
        let claimed = self
            .mesh
            .claim_replica_candidate(self.holder, self.channel_id.as_bytes())
            .await;
        *self.retry_at.lock() = match claimed {
            Ok(()) => None,
            Err(AdapterError::AnnounceRefused(why)) => {
                self.refusals
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(
                    channel = %self.channel,
                    %why,
                    "replication: this channel is not replicated here, because the node may \
                     not advertise more capabilities; trying again in 30 s"
                );
                Some(now + REFUSED_RETRY)
            }
            Err(e) => {
                tracing::warn!(error = ?e, "replication: announcing replica candidacy failed");
                None
            }
        };
    }

    async fn withdraw_candidate(&self) {
        self.released
            .store(true, std::sync::atomic::Ordering::Release);
        if let Err(e) = self
            .mesh
            .release_replica_candidate(self.holder, self.channel_id.as_bytes())
            .await
        {
            tracing::warn!(error = ?e, "replication: withdrawing replica candidacy failed");
        }
    }
}

/// The graceful shutdown withdraws candidacy (`withdraw_candidate`), but a
/// runtime can also be aborted: shut down off a tokio runtime, dropped
/// with its `Redex` without `disable_replication`, or cancelled with a
/// full priority lane. The resolver lives in that task, so it is dropped
/// either way; dropping it takes the tag out of the baseline (every
/// later announce would otherwise re-send it, and peers would keep
/// choosing this node as a replica) and, on a runtime, re-announces.
impl Drop for MeshReplicaPlacement {
    fn drop(&mut self) {
        use crate::adapter::net::mesh::CandidateRelease;
        if self.released.load(std::sync::atomic::Ordering::Acquire) {
            return; // the graceful path released it
        }
        let id = *self.channel_id.as_bytes();
        let outcome = self.mesh.release_replica_candidate_sync(self.holder, &id);
        let rt = tokio::runtime::Handle::try_current();
        match (outcome, rt) {
            (CandidateRelease::StillClaimed | CandidateRelease::NotAdvertised, _) => {}
            // Out of the baseline; publish that.
            (CandidateRelease::Removed, Ok(rt)) => {
                let mesh = self.mesh.clone();
                rt.spawn(async move {
                    if let Err(e) = mesh.reannounce_current_capabilities().await {
                        tracing::warn!(error = ?e, "replication: re-announce after dropping candidacy failed");
                    }
                });
            }
            // Still in the baseline: withdraw it properly, unless a new
            // resolver claimed the channel meanwhile.
            (CandidateRelease::LockUnavailable, Ok(rt)) => {
                let mesh = self.mesh.clone();
                rt.spawn(async move {
                    // Atomic with any new claim: see
                    // `MeshNode::withdraw_unclaimed_replica_candidate`.
                    if let Err(e) = mesh.withdraw_unclaimed_replica_candidate(&id).await {
                        tracing::warn!(error = ?e, "replication: deferred candidacy withdraw failed");
                    }
                });
            }
            (CandidateRelease::Removed, Err(_)) => {
                // Removed from the baseline; peers learn at the next announce.
            }
            (CandidateRelease::LockUnavailable, Err(_)) => tracing::warn!(
                "replication: couldn't drop replica candidacy (announce lock busy, no runtime); \
                 it stays advertised until the channel is reopened or the node restarts"
            ),
        }
    }
}

/// Source of [`MeshReplicaPlacement`] holder ids.
static NEXT_CANDIDATE_HOLDER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
mod tests {
    use super::*;

    /// The set is recomputed when the capability fold changes, and only then.
    #[tokio::test]
    async fn the_resolved_set_stands_until_the_fold_changes() {
        use crate::adapter::net::{EntityKeypair, MeshNodeConfig};
        let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x61; 32]);
        let mesh = Arc::new(
            MeshNode::new(EntityKeypair::generate(), config)
                .await
                .unwrap(),
        );
        let channel = ChannelName::new("placement/cached").unwrap();
        let none = std::collections::BTreeMap::new();
        let resolver = MeshReplicaPlacement::new(mesh.clone(), channel, 2, false, &none);
        let me = mesh.node_id();

        assert!(resolver.resolve().is_empty());
        resolver.ensure_candidate().await;
        assert_eq!(resolver.resolve(), vec![me], "candidacy is a change");
        assert_eq!(resolver.resolve(), resolver.resolve_now());

        // With the fold untouched, the answer is the remembered one.
        let at = mesh.capability_fold().content_generation();
        *resolver.resolved.lock() = Some((at, vec![7]));
        assert_eq!(resolver.resolve(), vec![7]);
        // A keep-alive renews an announcement and changes nothing in it.
        let before = mesh.capability_fold().change_generation();
        mesh.reannounce_current_capabilities().await.unwrap();
        assert!(mesh.capability_fold().change_generation() > before);
        assert_eq!(resolver.resolve(), vec![7]);

        resolver.withdraw_candidate().await;
        assert!(resolver.resolve().is_empty(), "so is withdrawing it");
    }

    /// A node whose capability set is full is asked again after a while, not
    /// every tick, and each refusal is counted.
    #[tokio::test]
    async fn a_refused_candidacy_is_counted_and_not_retried_at_once() {
        use crate::adapter::net::behavior::fold::MAX_CAPABILITY_TAGS;
        use crate::adapter::net::{EntityKeypair, MeshNodeConfig};
        let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x62; 32]);
        let mesh = MeshNode::new(EntityKeypair::generate(), config).await;
        let mesh = Arc::new(mesh.unwrap());
        // As full as the node's own tags allow.
        let mut fill = MAX_CAPABILITY_TAGS;
        loop {
            let tags = (0..fill).map(|i| format!("software.filler.t{i}"));
            let full = tags.fold(CapabilitySet::default(), |set, tag| set.add_tag(tag));
            match mesh.announce_capabilities(full).await {
                Ok(()) => break,
                Err(_) => fill -= 1,
            }
            assert!(fill > MAX_CAPABILITY_TAGS - 64);
        }
        let channel = ChannelName::new("placement/refused").unwrap();
        let none = std::collections::BTreeMap::new();
        let resolver = MeshReplicaPlacement::new(mesh.clone(), channel, 2, false, &none);
        for _ in 0..5 {
            resolver.ensure_candidate().await;
        }
        assert_eq!(resolver.take_refusals(), 1);
        assert!(resolver.resolve().is_empty());

        mesh.announce_capabilities(CapabilitySet::default())
            .await
            .unwrap();
        *resolver.retry_at.lock() = Some(tokio::time::Instant::now());
        resolver.ensure_candidate().await;
        assert_eq!(resolver.take_refusals(), 0);
        assert_eq!(resolver.resolve(), vec![mesh.node_id()]);
    }

    #[test]
    fn takes_the_top_factor_by_score_then_node_id() {
        let scores = |n: NodeId| match n {
            1 => Some(0.5),
            2 => Some(0.9),
            3 => Some(0.9),
            4 => Some(0.7),
            _ => None,
        };
        // 2 and 3 tie at 0.9 (both in); 4 beats 1.
        assert_eq!(select_replica_set([1, 2, 3, 4], 3, scores), vec![2, 3, 4]);
        // A tie at the cut goes to the lower NodeId.
        assert_eq!(select_replica_set([3, 2, 1], 1, scores), vec![2]);
    }

    #[test]
    fn excludes_vetoed_zero_and_non_finite_scores() {
        let scores = |n: NodeId| match n {
            1 => None,
            2 => Some(0.0),
            3 => Some(f32::NAN),
            4 => Some(-1.0),
            5 => Some(0.1),
            _ => None,
        };
        assert_eq!(select_replica_set([1, 2, 3, 4, 5], 3, scores), vec![5]);
    }

    #[test]
    fn fewer_candidates_than_factor_takes_them_all_and_order_is_canonical() {
        let all = |_| Some(1.0);
        assert_eq!(select_replica_set([9, 4, 7], 5, all), vec![4, 7, 9]);
        // Input order and duplicates don't change the result.
        assert_eq!(select_replica_set([7, 9, 4, 9], 5, all), vec![4, 7, 9]);
        assert!(select_replica_set(Vec::<NodeId>::new(), 3, all).is_empty());
    }
}
