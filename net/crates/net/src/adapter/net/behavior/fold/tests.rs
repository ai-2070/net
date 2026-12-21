//! Framework-level tests for the generic fold runtime.
//!
//! Concrete-fold tests live alongside the impls in
//! `capability.rs` / `routing.rs` / `reservation.rs`; this module
//! uses synthetic `CapFold` / `RoutingTestFold` shapes to pin the
//! runtime contract (apply, query, merge, evict, snapshot,
//! restore, metrics, wire codec, sign / verify, dispatch, audit,
//! TTL sweep).

use std::collections::HashSet;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::*;

/// Synthetic "capability-shaped" fold for the simple-runtime
/// tests. Key is `(class, node_id)`; payload is a small struct
/// carrying tags so the secondary-index hook has something to
/// see; query is "all entries in class C tagged with T".
struct CapFold;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct CapPayload {
    class_hash: u64,
    tags: Vec<String>,
}

#[derive(Debug, Clone)]
struct CapQuery {
    class: u64,
    required_tag: Option<String>,
}

#[derive(Default)]
struct CapIndex {
    /// tag → set of (class, node_id) keys carrying that tag.
    by_tag: std::collections::HashMap<String, HashSet<(u64, NodeId)>>,
}

impl FoldIndex<CapFold> for CapIndex {
    fn on_insert(&mut self, key: &(u64, NodeId), payload: &CapPayload) {
        for tag in &payload.tags {
            self.by_tag.entry(tag.clone()).or_default().insert(*key);
        }
    }

    fn on_remove(&mut self, key: &(u64, NodeId), payload: &CapPayload) {
        for tag in &payload.tags {
            if let Some(set) = self.by_tag.get_mut(tag) {
                set.remove(key);
                if set.is_empty() {
                    self.by_tag.remove(tag);
                }
            }
        }
    }

    fn clear(&mut self) {
        self.by_tag.clear();
    }
}

impl FoldKind for CapFold {
    const KIND_ID: u16 = 0x0F00;
    const CHANNEL_PREFIX: &'static str = "test:cap:";
    const DEFAULT_TTL: Duration = Duration::from_secs(60);
    type Key = (u64, NodeId);
    type Payload = CapPayload;
    type Query = CapQuery;
    type Result = Vec<(u64, NodeId)>;
    type Index = CapIndex;
    type KeyHasher = std::collections::hash_map::RandomState;

    fn key_for(node_id: NodeId, payload: &CapPayload) -> Self::Key {
        (payload.class_hash, node_id)
    }

    fn build_index() -> CapIndex {
        CapIndex::default()
    }

    fn query(state: &FoldState<Self>, index: &CapIndex, q: CapQuery) -> Vec<(u64, NodeId)> {
        match &q.required_tag {
            Some(tag) => {
                // Use the inverted index for tag selectivity, then
                // filter by class against the primary store.
                index
                    .by_tag
                    .get(tag)
                    .into_iter()
                    .flat_map(|set| set.iter())
                    .filter(|(class, _)| *class == q.class)
                    .copied()
                    .collect()
            }
            None => state
                .entries
                .iter()
                .filter(|((class, _), _)| *class == q.class)
                .map(|(k, _)| *k)
                .collect(),
        }
    }
}

fn cap_announcement(
    node_id: NodeId,
    class: u64,
    generation: u64,
    tags: Vec<&str>,
) -> SignedAnnouncement<CapPayload> {
    SignedAnnouncement::placeholder(
        CapFold::KIND_ID,
        class,
        node_id,
        generation,
        EnvelopeMeta::default(),
        CapPayload {
            class_hash: class,
            tags: tags.into_iter().map(String::from).collect(),
        },
    )
}

#[test]
fn apply_then_query_round_trips_a_single_announcement() {
    let fold: Fold<CapFold> = Fold::new();
    let outcome = fold
        .apply(cap_announcement(0x42, 0x1000, 1, vec!["gpu", "h100"]))
        .expect("apply succeeds");
    assert_eq!(outcome, ApplyOutcome::Inserted);
    assert_eq!(fold.metrics().applies_inserted(), 1);
    assert_eq!(fold.metrics().entries(), 1);

    let hits = fold.query(CapQuery {
        class: 0x1000,
        required_tag: Some("h100".into()),
    });
    assert_eq!(hits, vec![(0x1000, 0x42)]);
}

#[test]
fn stale_generation_is_rejected_by_default_merge() {
    let fold: Fold<CapFold> = Fold::new();
    fold.apply(cap_announcement(0x42, 0x1000, 5, vec!["gpu"]))
        .expect("gen=5 accepted");

    // Equal-generation: rejected.
    let outcome = fold
        .apply(cap_announcement(0x42, 0x1000, 5, vec!["different-tags"]))
        .expect("apply returns Ok with Rejected outcome");
    assert_eq!(outcome, ApplyOutcome::Rejected);

    // Lower-generation: rejected.
    let outcome = fold
        .apply(cap_announcement(0x42, 0x1000, 3, vec!["even-different"]))
        .expect("apply returns Ok with Rejected outcome");
    assert_eq!(outcome, ApplyOutcome::Rejected);

    assert_eq!(fold.metrics().applies_inserted(), 1);
    assert_eq!(fold.metrics().applies_rejected(), 2);

    // Original entry's tags are intact (the rejected announcements
    // never reached the primary store).
    fold.with_state(|state| {
        let entry = state.entries.get(&(0x1000, 0x42)).expect("entry present");
        assert_eq!(entry.generation, 5);
        assert_eq!(entry.payload.tags, vec!["gpu".to_string()]);
    });
}

#[test]
fn subscribe_changes_fires_on_real_mutations_only() {
    // E-1: the fold's change-generation signal must fire on every
    // mutation that alters what queries observe (Insert, Replace,
    // evict) and stay silent on no-ops (Rejected apply, evict of an
    // absent node). `Fold::new()` skips the background sweeper when
    // there's no ambient runtime, so this runs as a plain sync test
    // using the `watch::Receiver` `has_changed` / `borrow_and_update`
    // pair instead of awaiting `changed()`.
    let fold: Fold<CapFold> = Fold::new();
    let mut rx = fold.subscribe_changes();
    assert!(
        !rx.has_changed().unwrap(),
        "fresh subscriber sees no change before any mutation"
    );

    // Insert → fires.
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["gpu"]))
        .expect("insert");
    assert!(rx.has_changed().unwrap(), "insert signals a change");
    rx.borrow_and_update();

    // Replace (higher generation) → fires.
    fold.apply(cap_announcement(0x42, 0x1000, 2, vec!["gpu", "h100"]))
        .expect("replace");
    assert!(rx.has_changed().unwrap(), "replace signals a change");
    rx.borrow_and_update();

    // Rejected (stale generation) → must NOT fire.
    let outcome = fold
        .apply(cap_announcement(0x42, 0x1000, 1, vec!["stale"]))
        .expect("apply ok");
    assert_eq!(outcome, ApplyOutcome::Rejected);
    assert!(
        !rx.has_changed().unwrap(),
        "rejected (no-op) apply must not signal a change"
    );

    // evict_node of a present node → fires.
    fold.evict_node(0x42, "test");
    assert!(rx.has_changed().unwrap(), "evict signals a change");
    rx.borrow_and_update();

    // evict_node of an absent node → must NOT fire.
    fold.evict_node(0x999, "absent");
    assert!(
        !rx.has_changed().unwrap(),
        "evicting an absent node must not signal a change"
    );
}

/// Audit issue 69: a refresh that changes nothing but the generation moves
/// the change signal and not the content signal; everything else moves both.
#[test]
fn content_changes_are_silent_on_a_refresh_with_the_same_payload() {
    let fold: Fold<capability::CapabilityFold> = Fold::with_sweep_interval(Duration::ZERO);
    let changes = fold.subscribe_changes();
    let content = fold.subscribe_content_changes();
    let seen = || (*changes.borrow(), *content.borrow());
    let member = |generation, price_quote, ttl| {
        let payload = capability::CapabilityMembership {
            class_hash: 0x100,
            tags: vec!["gpu".into()],
            hardware: None,
            state: capability::NodeState::Idle,
            region: None,
            price_quote,
            reflex_addr: None,
            noise_pubkey: None,
            rtc_bootstrap: None,
            rtc_addr: None,
            rtc_stun_addr: None,
            allowed_nodes: Vec::new(),
            allowed_subnets: Vec::new(),
            allowed_groups: Vec::new(),
            metadata: Default::default(),
            owner: None,
            incomplete: false,
        };
        let meta = EnvelopeMeta {
            announced_at: 0,
            ttl_secs: Some(ttl),
            flags: 0,
        };
        SignedAnnouncement::placeholder(1, 0, 0x42, generation, meta, payload)
    };

    fold.apply(member(1, None, 60)).expect("insert");
    assert_eq!(seen(), (1, 1));
    fold.apply(member(2, None, 60)).expect("refresh");
    assert_eq!(seen(), (2, 1), "a refresh is not a content change");
    // A field the index ignores still counts.
    fold.apply(member(3, Some(7), 0)).expect("new price");
    assert_eq!(seen(), (3, 2));
    std::thread::sleep(Duration::from_millis(5));
    assert_eq!(fold.sweep_expired_now(), 1);
    assert_eq!(seen(), (4, 3), "an expiry is a content change");
}

#[test]
fn higher_generation_replaces_existing_entry_and_index() {
    let fold: Fold<CapFold> = Fold::new();
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["old-tag"]))
        .expect("gen=1 accepted");
    let outcome = fold
        .apply(cap_announcement(0x42, 0x1000, 2, vec!["new-tag"]))
        .expect("gen=2 accepted");
    assert_eq!(outcome, ApplyOutcome::Replaced);
    assert_eq!(fold.metrics().applies_replaced(), 1);

    // Old tag must NOT match anymore (index was rebuilt on replace).
    let old_hits = fold.query(CapQuery {
        class: 0x1000,
        required_tag: Some("old-tag".into()),
    });
    assert!(old_hits.is_empty(), "stale tag must be evicted from index");

    let new_hits = fold.query(CapQuery {
        class: 0x1000,
        required_tag: Some("new-tag".into()),
    });
    assert_eq!(new_hits, vec![(0x1000, 0x42)]);
}

#[test]
fn generation_zero_is_refused_with_invalid_generation_error() {
    let fold: Fold<CapFold> = Fold::new();
    let result = fold.apply(cap_announcement(0x42, 0x1000, 0, vec!["gpu"]));
    match result {
        Err(FoldError::InvalidGeneration { node_id }) => assert_eq!(node_id, 0x42),
        other => panic!("expected InvalidGeneration, got {other:?}"),
    }
    assert_eq!(fold.metrics().applies_rejected(), 1);
    assert_eq!(fold.metrics().entries(), 0);
}

#[test]
fn evict_node_drops_every_entry_and_index_attachment_for_that_node() {
    let fold: Fold<CapFold> = Fold::new();
    // Node 0x42 carries TWO entries (two classes).
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["gpu"]))
        .expect("first apply");
    fold.apply(cap_announcement(0x42, 0x2000, 1, vec!["tpu"]))
        .expect("second apply");
    // Node 0x43 carries one entry to confirm it's NOT evicted.
    fold.apply(cap_announcement(0x43, 0x1000, 1, vec!["gpu"]))
        .expect("third apply");

    assert_eq!(fold.metrics().entries(), 3);

    fold.evict_node(0x42, "test");

    assert_eq!(fold.metrics().entries(), 1);
    assert_eq!(fold.metrics().evictions(), 2);

    // Surviving entry is the 0x43 one.
    fold.with_state(|state| {
        assert!(state.entries.contains_key(&(0x1000, 0x43)));
        assert!(!state.entries.contains_key(&(0x1000, 0x42)));
        assert!(!state.entries.contains_key(&(0x2000, 0x42)));
        // by_node reverse index must be cleared for the evicted node.
        assert!(!state.by_node.contains_key(&0x42));
    });

    // Index must also be cleaned up — querying for the evicted
    // node's tags returns only 0x43.
    let gpu_hits: HashSet<_> = fold
        .query(CapQuery {
            class: 0x1000,
            required_tag: Some("gpu".into()),
        })
        .into_iter()
        .collect();
    assert_eq!(gpu_hits, [(0x1000, 0x43)].into_iter().collect());

    let tpu_hits = fold.query(CapQuery {
        class: 0x2000,
        required_tag: Some("tpu".into()),
    });
    assert!(tpu_hits.is_empty());
}

#[test]
fn snapshot_round_trips_via_restore() {
    let fold: Fold<CapFold> = Fold::new();
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["gpu", "h100"]))
        .expect("apply #1");
    fold.apply(cap_announcement(0x43, 0x1000, 1, vec!["gpu"]))
        .expect("apply #2");
    fold.apply(cap_announcement(0x42, 0x2000, 1, vec!["tpu"]))
        .expect("apply #3");

    let snap = fold.snapshot();
    assert_eq!(snap.kind, CapFold::KIND_ID);
    assert_eq!(snap.entries.len(), 3);

    // Restore into a fresh fold.
    let restored: Fold<CapFold> = Fold::new();
    restored.restore(snap, false).expect("restore succeeds");

    assert_eq!(restored.metrics().entries(), 3);
    assert_eq!(restored.metrics().snapshots_restored(), 1);

    // Index is repopulated — tag query works against restored state.
    let h100_hits = restored.query(CapQuery {
        class: 0x1000,
        required_tag: Some("h100".into()),
    });
    assert_eq!(h100_hits, vec![(0x1000, 0x42)]);

    // Apply after restore advances generation past the restored
    // entry, exercising the "restored entries lose to newer live
    // applies" property the plan calls out.
    restored
        .apply(cap_announcement(0x42, 0x1000, 2, vec!["new-tag"]))
        .expect("post-restore apply");
    let new_tag = restored.query(CapQuery {
        class: 0x1000,
        required_tag: Some("new-tag".into()),
    });
    assert_eq!(new_tag, vec![(0x1000, 0x42)]);
}

#[test]
fn restore_drops_entries_whose_ttl_lapsed_during_downtime() {
    // Regression: rehydrate_entry used to add expires_offset_ns to
    // Instant::now() without consuming wall-clock elapsed since the
    // dump, so any pause between dump and restore extended an
    // entry's lifetime by exactly that pause. The fix aged each
    // entry by `now_unix_us - taken_at_unix_us`; entries whose
    // remaining TTL is non-positive are dropped at restore time
    // instead of being installed with a past expires_at.
    let fold: Fold<CapFold> = Fold::with_sweep_interval(Duration::ZERO);
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["gpu"]))
        .expect("apply");
    let mut snap = fold.snapshot();
    assert_eq!(snap.entries.len(), 1);
    // Each snap entry carries an expires_offset relative to
    // `taken_at_unix_us`. Pin `taken_at_unix_us` to a value far
    // enough in the past that the elapsed-since-dump exceeds every
    // entry's expires_offset.
    let max_expires_ns: u64 = snap
        .entries
        .iter()
        .map(|e| e.expires_offset_ns)
        .max()
        .unwrap();
    let max_expires_us = max_expires_ns / 1000 + 1;
    let now_us = crate::adapter::net::current_timestamp_micros();
    snap.taken_at_unix_us = now_us.saturating_sub(max_expires_us + 1_000_000);

    let restored: Fold<CapFold> = Fold::with_sweep_interval(Duration::ZERO);
    restored.restore(snap, false).expect("restore");
    assert_eq!(
        restored.metrics().entries(),
        0,
        "entries past their TTL by the restore moment must be dropped"
    );
    restored.with_state(|state| {
        assert!(state.entries.is_empty());
        assert!(state.by_node.is_empty());
    });
}

#[test]
fn restore_consumes_elapsed_downtime_out_of_remaining_ttl() {
    // Companion to the regression test above: a partial pause
    // (elapsed_since_dump < expires_offset_ns) must yield a
    // restored expires_at that's CLOSER to now than a naive
    // `Instant::now() + expires_offset_ns` would produce — the
    // entry's remaining TTL is `expires_offset - elapsed`, not
    // `expires_offset`.
    let fold: Fold<CapFold> = Fold::with_sweep_interval(Duration::ZERO);
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["gpu"]))
        .expect("apply");
    let mut snap = fold.snapshot();
    assert_eq!(snap.entries.len(), 1);

    // CapFold::DEFAULT_TTL is 60s. The original snap's expires_offset
    // anchors at ~60s; simulate a 30s pause between dump and
    // restore so the restored entry should have ~30s remaining.
    snap.taken_at_unix_us = snap.taken_at_unix_us.saturating_sub(30_000_000);

    let restored: Fold<CapFold> = Fold::with_sweep_interval(Duration::ZERO);
    let before_restore = std::time::Instant::now();
    restored.restore(snap, false).expect("restore");
    let after_restore = std::time::Instant::now();

    assert_eq!(restored.metrics().entries(), 1);
    restored.with_state(|state| {
        let entry = state.entries.values().next().expect("entry present");
        let remaining_lower = entry.expires_at.saturating_duration_since(after_restore);
        let remaining_upper = entry.expires_at.saturating_duration_since(before_restore);
        // Buggy code would yield ~60s remaining (the original TTL
        // re-anchored at restore-time `now`); the fixed code yields
        // ~30s after consuming the 30s of simulated downtime.
        assert!(
            remaining_upper <= Duration::from_secs(35),
            "restored TTL must consume elapsed downtime (got remaining {:?})",
            remaining_upper,
        );
        assert!(
            remaining_lower >= Duration::from_secs(25),
            "restored TTL should still carry ~30s (got remaining {:?})",
            remaining_lower,
        );
    });
}

#[test]
fn restore_clock_skew_backwards_treats_as_fresh_snapshot() {
    // A new process whose clock jumped backwards (now < taken_at)
    // saturates elapsed_since_dump to zero — same behavior as a
    // freshly-dumped snapshot. Locks in the "most permissive read
    // available without a monotonic source spanning processes"
    // contract the restore docstring pins.
    let fold: Fold<CapFold> = Fold::with_sweep_interval(Duration::ZERO);
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["gpu"]))
        .expect("apply");
    let mut snap = fold.snapshot();
    assert_eq!(snap.entries.len(), 1);
    snap.taken_at_unix_us = u64::MAX;

    let restored: Fold<CapFold> = Fold::with_sweep_interval(Duration::ZERO);
    restored.restore(snap, false).expect("restore");
    assert_eq!(restored.metrics().entries(), 1);
}

#[test]
fn restore_over_live_state_without_force_is_refused() {
    let fold: Fold<CapFold> = Fold::new();
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["gpu"]))
        .expect("apply");
    let snap = fold.snapshot();

    let live: Fold<CapFold> = Fold::new();
    live.apply(cap_announcement(0x43, 0x1000, 1, vec!["different"]))
        .expect("apply on live");

    match live.restore(snap, false) {
        Err(FoldError::RestoreOverLiveState { current_len }) => assert_eq!(current_len, 1),
        other => panic!("expected RestoreOverLiveState, got {other:?}"),
    }

    // Live state must NOT have been touched (the restore aborted
    // before mutating).
    live.with_state(|state| {
        assert_eq!(state.entries.len(), 1);
        assert!(state.entries.contains_key(&(0x1000, 0x43)));
    });
}

/// Routing-style fold: lower-metric wins, generation is just a
/// tiebreaker. Exercises the [`FoldKind::merge`] override path.
struct RoutingTestFold;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct RoutePayload {
    destination: NodeId,
    metric: u32,
}

impl FoldKind for RoutingTestFold {
    const KIND_ID: u16 = 0x0F01;
    const CHANNEL_PREFIX: &'static str = "test:route:";
    const DEFAULT_TTL: Duration = Duration::from_secs(300);
    type Key = NodeId;
    type Payload = RoutePayload;
    type Query = NodeId;
    type Result = Option<RoutePayload>;
    type Index = NoIndex;
    type KeyHasher = std::collections::hash_map::RandomState;

    fn key_for(_node_id: NodeId, payload: &RoutePayload) -> NodeId {
        payload.destination
    }

    fn build_index() -> NoIndex {
        NoIndex
    }

    fn merge(
        existing: Option<&FoldEntry<Self>>,
        incoming: &SignedAnnouncement<RoutePayload>,
    ) -> MergeAction {
        match existing {
            None => MergeAction::Insert,
            Some(e) if incoming.payload.metric < e.payload.metric => MergeAction::Replace,
            _ => MergeAction::Reject,
        }
    }

    fn query(state: &FoldState<Self>, _index: &NoIndex, dest: NodeId) -> Option<RoutePayload> {
        state.entries.get(&dest).map(|e| e.payload.clone())
    }
}

fn route_announcement(
    publisher: NodeId,
    dest: NodeId,
    metric: u32,
    generation: u64,
) -> SignedAnnouncement<RoutePayload> {
    SignedAnnouncement::placeholder(
        RoutingTestFold::KIND_ID,
        0,
        publisher,
        generation,
        EnvelopeMeta::default(),
        RoutePayload {
            destination: dest,
            metric,
        },
    )
}

#[test]
fn routing_merge_override_picks_lower_metric_across_publishers() {
    let fold: Fold<RoutingTestFold> = Fold::new();
    fold.apply(route_announcement(0xAA, 0x99, 50, 1))
        .expect("publisher AA accepted at metric 50");
    let route = fold.query(0x99).expect("destination present");
    assert_eq!(route.metric, 50);

    // Different publisher with LOWER metric wins.
    fold.apply(route_announcement(0xBB, 0x99, 20, 1))
        .expect("publisher BB accepted at metric 20");
    let route = fold.query(0x99).expect("destination still present");
    assert_eq!(route.metric, 20);

    // Higher metric loses, even if generation advances.
    let outcome = fold
        .apply(route_announcement(0xCC, 0x99, 100, 100))
        .expect("CC rejected by metric");
    assert_eq!(outcome, ApplyOutcome::Rejected);
    let route = fold.query(0x99).expect("destination still present");
    assert_eq!(route.metric, 20, "lower-metric route must stick");
}

#[test]
fn metrics_counts_track_apply_outcomes_and_query_count() {
    let fold: Fold<CapFold> = Fold::new();

    // 3 inserts, 1 replace, 1 reject.
    fold.apply(cap_announcement(0x1, 0x100, 1, vec!["a"]))
        .unwrap();
    fold.apply(cap_announcement(0x2, 0x100, 1, vec!["b"]))
        .unwrap();
    fold.apply(cap_announcement(0x3, 0x100, 1, vec!["c"]))
        .unwrap();
    fold.apply(cap_announcement(0x1, 0x100, 2, vec!["a2"]))
        .unwrap();
    fold.apply(cap_announcement(0x2, 0x100, 1, vec!["b-stale"]))
        .unwrap();

    let m = fold.metrics();
    assert_eq!(m.applies_inserted(), 3);
    assert_eq!(m.applies_replaced(), 1);
    assert_eq!(m.applies_rejected(), 1);
    assert_eq!(m.applies_total(), 5);
    assert_eq!(m.entries(), 3);
    assert_eq!(m.queries(), 0);

    fold.query(CapQuery {
        class: 0x100,
        required_tag: None,
    });
    assert_eq!(m.queries(), 1);
}

// ---------------------------------------------------------------------
// Wire codec + sign/verify + dispatch routing
// ---------------------------------------------------------------------

use std::sync::Arc;

use crate::adapter::net::identity::EntityKeypair;

use super::dispatch::{DispatchError, FoldRegistry};
use super::wire::placeholder_signature;
use super::wire::WireError;

/// Sign a capability envelope as an *honest* publisher would: the
/// envelope's `node_id` is the keypair's own node id. `verify`
/// binds the two, so a self-consistent envelope is the only shape
/// that survives the dispatch path. Tests that need to simulate a
/// node id distinct from the signing keypair (the forgery the
/// binding check rejects, or multi-node fold-keying via the
/// already-verified `apply` path) construct envelopes directly or
/// via the placeholder/`apply` helpers instead.
fn sign_cap_ann(
    keypair: &EntityKeypair,
    class: u64,
    generation: u64,
    tags: Vec<&str>,
) -> SignedAnnouncement<CapPayload> {
    SignedAnnouncement::sign(
        keypair,
        CapFold::KIND_ID,
        class,
        keypair.entity_id().node_id(),
        generation,
        EnvelopeMeta::default(),
        CapPayload {
            class_hash: class,
            tags: tags.into_iter().map(String::from).collect(),
        },
    )
    .expect("sign succeeds with valid payload")
}

#[test]
fn signed_announcement_round_trips_through_postcard_encode_decode() {
    let kp = EntityKeypair::generate();
    let ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu", "h100"]);

    let bytes = ann.encode().expect("encode");
    let decoded = SignedAnnouncement::<CapPayload>::decode(&bytes).expect("decode");

    assert_eq!(decoded.kind, ann.kind);
    assert_eq!(decoded.class, ann.class);
    assert_eq!(decoded.node_id, ann.node_id);
    assert_eq!(decoded.generation, ann.generation);
    assert_eq!(decoded.announced_at, ann.announced_at);
    assert_eq!(decoded.ttl_secs, ann.ttl_secs);
    assert_eq!(decoded.flags, ann.flags);
    assert_eq!(decoded.payload, ann.payload);
    assert_eq!(decoded.signature, ann.signature);
}

#[test]
fn signature_verifies_against_publisher_identity() {
    let kp = EntityKeypair::generate();
    let ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu"]);
    ann.verify(kp.entity_id())
        .expect("verify must accept untampered envelope");
}

#[test]
fn verify_rejects_signature_from_a_different_keypair() {
    let signer = EntityKeypair::generate();
    let imposter = EntityKeypair::generate();
    let ann = sign_cap_ann(&signer, 0x1000, 1, vec!["gpu"]);
    // Verifying against a DIFFERENT identity must fail —
    // otherwise impersonation is trivial.
    match ann.verify(imposter.entity_id()) {
        Err(WireError::InvalidSignature) => {}
        other => panic!("expected InvalidSignature, got {other:?}"),
    }
}

#[test]
fn verify_rejects_tampered_payload() {
    let kp = EntityKeypair::generate();
    let mut ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu"]);
    // Tamper: swap a tag. The signing bytes change but the
    // signature doesn't — verify must reject.
    ann.payload.tags = vec!["malicious-tag".into()];
    match ann.verify(kp.entity_id()) {
        Err(WireError::InvalidSignature) => {}
        other => panic!("expected InvalidSignature, got {other:?}"),
    }
}

#[test]
fn verify_rejects_placeholder_signature_sentinel() {
    // The Phase-1 placeholder constructor stamps an all-zero
    // signature. The Phase-2 verifier must catch this BEFORE
    // running the Ed25519 algorithm so unsigned envelopes can't
    // sneak through with a coincidentally-valid zero signature
    // (vanishingly unlikely but explicitly guarded).
    let kp = EntityKeypair::generate();
    let ann = cap_announcement(0x42, 0x1000, 1, vec!["gpu"]);
    assert_eq!(ann.signature, placeholder_signature());
    match ann.verify(kp.entity_id()) {
        Err(WireError::PlaceholderSignature) => {}
        other => panic!("expected PlaceholderSignature, got {other:?}"),
    }
}

/// PERF_AUDIT_2026_07_31_GANG_SCHEDULER §6 — the allocation-free
/// zero-check must be an EXACT replacement for the old
/// `== placeholder_signature()` comparison, not a loose one. A
/// signature that is all-zero except a single byte is NOT the
/// sentinel and must fall through to the real Ed25519 verify
/// (which then rejects it as invalid).
#[test]
fn verify_does_not_mistake_a_near_zero_signature_for_the_placeholder() {
    let kp = EntityKeypair::generate();
    let mut ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu"]);

    // Zero every byte but the last — length stays correct, so the
    // sentinel check is the next gate.
    ann.signature = vec![0u8; wire::SIGNATURE_LEN];
    ann.signature[wire::SIGNATURE_LEN - 1] = 1;
    match ann.verify(kp.entity_id()) {
        Err(WireError::PlaceholderSignature) => {
            panic!("a single non-zero byte must not read as the all-zero sentinel")
        }
        // Falls through to the algorithm, which rejects it.
        Err(_) => {}
        Ok(()) => panic!("a forged signature must not verify"),
    }

    // And the first byte, symmetrically — an `all(|b| b == 0)` that
    // short-circuits on the wrong end would still pass the check above.
    ann.signature = vec![0u8; wire::SIGNATURE_LEN];
    ann.signature[0] = 1;
    match ann.verify(kp.entity_id()) {
        Err(WireError::PlaceholderSignature) => {
            panic!("a single leading non-zero byte must not read as the sentinel")
        }
        Err(_) => {}
        Ok(()) => panic!("a forged signature must not verify"),
    }
}

#[test]
fn verify_rejects_signature_of_wrong_length() {
    let kp = EntityKeypair::generate();
    let mut ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu"]);
    // Truncate the signature.
    ann.signature.pop();
    match ann.verify(kp.entity_id()) {
        Err(WireError::BadSignatureLength(len)) => assert_eq!(len, 63),
        other => panic!("expected BadSignatureLength, got {other:?}"),
    }
}

#[test]
fn decode_and_verify_drives_the_dispatch_hot_path() {
    let kp = EntityKeypair::generate();
    let ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu"]);
    let bytes = ann.encode().expect("encode");
    let verified = SignedAnnouncement::<CapPayload>::decode_and_verify(&bytes, kp.entity_id())
        .expect("decode + verify must succeed for a freshly-signed envelope");
    assert_eq!(verified.node_id, kp.entity_id().node_id());
    assert_eq!(verified.payload.tags, vec!["gpu".to_string()]);
}

#[test]
fn fold_registry_routes_envelope_to_correct_fold_by_kind() {
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    let route_fold: Arc<Fold<RoutingTestFold>> = Arc::new(Fold::new());
    registry.register(cap_fold.clone());
    registry.register(route_fold.clone());

    assert_eq!(registry.len(), 2);
    assert!(registry.get(CapFold::KIND_ID).is_some());
    assert!(registry.get(RoutingTestFold::KIND_ID).is_some());
    assert!(registry.get(0xBADD).is_none());

    let kp = EntityKeypair::generate();
    let cap_ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu", "h100"]);
    let cap_bytes = cap_ann.encode().expect("encode");

    let outcome = registry
        .dispatch(&cap_bytes, kp.entity_id())
        .expect("dispatch succeeds");
    assert_eq!(outcome, ApplyOutcome::Inserted);

    // The capability fold saw the apply; the routing fold did NOT.
    assert_eq!(cap_fold.metrics().applies_inserted(), 1);
    assert_eq!(route_fold.metrics().applies_inserted(), 0);

    // Query against the cap fold confirms the dispatch reached
    // the right typed apply path.
    let hits = cap_fold.query(CapQuery {
        class: 0x1000,
        required_tag: Some("h100".into()),
    });
    assert_eq!(hits, vec![(0x1000, kp.entity_id().node_id())]);
}

#[test]
fn two_publishers_dispatch_into_distinct_by_node_entries() {
    // Multi-publisher coverage through the FULL dispatch path
    // (decode_and_verify → apply), not direct `apply`. Two distinct
    // keypairs each publish a self-consistent envelope; the fold must
    // key them under their own node_ids, so a query returns one hit per
    // publisher. This is the keying invariant `sign_cap_ann`'s old
    // explicit-node_id parameter used to exercise — pinned here so a
    // regression that collapsed per-publisher keying (e.g. keying on a
    // cached/routed node instead of the envelope's) can't pass silently.
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    registry.register(cap_fold.clone());

    let kp_a = EntityKeypair::generate();
    let kp_b = EntityKeypair::generate();
    let node_a = kp_a.entity_id().node_id();
    let node_b = kp_b.entity_id().node_id();
    assert_ne!(node_a, node_b, "distinct keypairs → distinct node ids");

    for (kp, eid) in [(&kp_a, kp_a.entity_id()), (&kp_b, kp_b.entity_id())] {
        let bytes = sign_cap_ann(kp, 0x1000, 1, vec!["gpu"])
            .encode()
            .expect("encode");
        let outcome = registry.dispatch(&bytes, eid).expect("dispatch succeeds");
        assert_eq!(outcome, ApplyOutcome::Inserted);
    }
    assert_eq!(cap_fold.metrics().applies_inserted(), 2);

    // The query returns one (class, node_id) hit per publisher, keyed on
    // each envelope's own node — order is map-dependent, so compare sets.
    let mut hits = cap_fold.query(CapQuery {
        class: 0x1000,
        required_tag: Some("gpu".into()),
    });
    hits.sort();
    let mut want = vec![(0x1000u64, node_a), (0x1000u64, node_b)];
    want.sort();
    assert_eq!(hits, want);
}

#[test]
fn registry_rejects_envelope_for_unknown_kind() {
    let registry = FoldRegistry::new();
    let kp = EntityKeypair::generate();
    let ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu"]);
    let bytes = ann.encode().expect("encode");

    // No fold registered → UnknownKind.
    match registry.dispatch(&bytes, kp.entity_id()) {
        Err(DispatchError::UnknownKind(k)) => assert_eq!(k, CapFold::KIND_ID),
        other => panic!("expected UnknownKind, got {other:?}"),
    }
}

#[test]
fn registry_rejects_truncated_envelope() {
    let registry = FoldRegistry::new();
    let kp = EntityKeypair::generate();

    // Empty buffer: no kind varint at all.
    match registry.dispatch(b"", kp.entity_id()) {
        Err(DispatchError::Truncated) => {}
        other => panic!("empty: expected Truncated, got {other:?}"),
    }

    // `0x80` is a varint continuation byte (high bit set)
    // promising at least one more byte that isn't there. postcard
    // refuses to take a u16 from this — Truncated.
    match registry.dispatch(b"\x80", kp.entity_id()) {
        Err(DispatchError::Truncated) => {}
        other => panic!("mid-varint: expected Truncated, got {other:?}"),
    }
}

#[test]
fn registry_rejects_envelope_whose_kind_disagrees_with_routed_fold() {
    // Construct an envelope whose wire `kind` bytes route to
    // the cap fold, but tamper the in-payload `kind` to claim a
    // different fold. After verify-and-decode the dispatch
    // adapter must catch the mismatch.
    //
    // We do this by signing two different kinds against the
    // same payload and shipping the WRONG bytes:
    //   - Envelope A: `kind = CapFold::KIND_ID`, payload tags
    //   - Decode body claims `kind = 0xFFFF` (mismatched)
    //
    // To keep verify happy we need to actually sign the
    // mismatched form. We do that by hand-constructing the
    // envelope with mismatched kind and signing over THOSE
    // bytes — then route via the cap-fold dispatcher by calling
    // its dispatch directly.
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    registry.register(cap_fold.clone());

    let kp = EntityKeypair::generate();
    // Sign an envelope whose `kind` field is NOT CapFold::KIND_ID.
    let foreign = SignedAnnouncement::sign(
        &kp,
        0xFFFF, // wrong kind
        0x1000,
        // Self-consistent node_id so the envelope clears the
        // publisher-binding check and actually reaches the
        // kind-mismatch arm this test exercises.
        kp.entity_id().node_id(),
        1,
        EnvelopeMeta::default(),
        CapPayload {
            class_hash: 0x1000,
            tags: vec!["gpu".into()],
        },
    )
    .expect("sign");
    let bytes = foreign.encode().expect("encode");

    // The registry's lookup keys on the wire `kind` u16 — since
    // the envelope claims 0xFFFF, the registry doesn't find a
    // fold and returns UnknownKind. The KindMismatch path fires
    // when the adapter is invoked directly with bytes whose
    // wire kind matches the dispatcher but whose envelope kind
    // doesn't — which is only constructable via a manual
    // adapter call:
    let adapter = registry.get(CapFold::KIND_ID).expect("cap fold registered");
    match adapter.dispatch(&bytes, kp.entity_id()) {
        Err(WireError::KindMismatch { got, expected }) => {
            assert_eq!(got, 0xFFFF);
            assert_eq!(expected, CapFold::KIND_ID);
        }
        other => panic!("expected KindMismatch, got {other:?}"),
    }
    // The cap fold's apply was NOT called (the mismatch caught
    // the envelope before handoff).
    assert_eq!(cap_fold.metrics().applies_inserted(), 0);
}

#[test]
fn registry_can_deregister_a_fold() {
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    registry.register(cap_fold);
    assert_eq!(registry.len(), 1);

    let removed = registry.deregister(CapFold::KIND_ID);
    assert!(removed.is_some());
    assert!(registry.is_empty());
}

// ---------------------------------------------------------------------
// Channel-router trait wiring (in-process publisher → router →
// registry → fold roundtrip). The mesh-level dispatch arm is
// exercised by integration tests; here we
// verify the router contract that arm is built against.
// ---------------------------------------------------------------------

use super::dispatch::FoldChannelRouter;
use crate::adapter::net::identity::EntityId;

#[test]
fn fold_registry_implements_channel_router_trait() {
    // The mesh dispatch arm stores routers as
    // `Arc<dyn FoldChannelRouter>`. Confirm `FoldRegistry`
    // round-trips through the trait object — a regression that
    // breaks the blanket impl would surface as a compile error
    // here.
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    registry.register(cap_fold.clone());
    let registry: Arc<dyn FoldChannelRouter> = Arc::new(registry);

    let kp = EntityKeypair::generate();
    let ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu"]);
    let bytes = ann.encode().expect("encode");

    let outcome = registry
        .try_route(kp.entity_id(), &bytes)
        .expect("router accepts signed envelope");
    assert_eq!(outcome, ApplyOutcome::Inserted);
    assert_eq!(cap_fold.metrics().applies_inserted(), 1);
}

#[test]
fn channel_router_surface_propagates_signature_failure() {
    // The router contract must NOT mask signature failures;
    // the mesh dispatch arm relies on the `DispatchError::Wire`
    // surface to log + drop tampered frames without crediting
    // them to a fold.
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    registry.register(cap_fold.clone());
    let router: Arc<dyn FoldChannelRouter> = Arc::new(registry);

    let signer = EntityKeypair::generate();
    let imposter = EntityKeypair::generate();
    let ann = sign_cap_ann(&signer, 0x1000, 1, vec!["gpu"]);
    let bytes = ann.encode().expect("encode");

    // Route claiming the imposter's identity → InvalidSignature.
    match router.try_route(imposter.entity_id(), &bytes) {
        Err(DispatchError::Wire(WireError::InvalidSignature)) => {}
        other => panic!("expected InvalidSignature, got {other:?}"),
    }
    // No apply credited to the fold.
    assert_eq!(cap_fold.metrics().applies_inserted(), 0);
}

#[test]
fn channel_router_drops_envelope_for_unknown_kind() {
    // The mesh dispatch arm relies on UnknownKind being a
    // recoverable error (not a panic) so a stray fold publish
    // for a kind this node doesn't host doesn't take down the
    // dispatch loop.
    let registry = FoldRegistry::new();
    let router: Arc<dyn FoldChannelRouter> = Arc::new(registry);

    let kp = EntityKeypair::generate();
    let ann = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu"]);
    let bytes = ann.encode().expect("encode");

    match router.try_route(kp.entity_id(), &bytes) {
        Err(DispatchError::UnknownKind(k)) => assert_eq!(k, CapFold::KIND_ID),
        other => panic!("expected UnknownKind, got {other:?}"),
    }
}

#[test]
fn subprotocol_fold_id_is_stable() {
    // Lock the wire-subprotocol byte. Operators trace fold
    // traffic by this value; bumping it is a wire-compat break
    // that needs an explicit migration. Catch any drift here.
    assert_eq!(super::dispatch::SUBPROTOCOL_FOLD, 0x1000);
}

#[test]
fn entity_id_is_what_the_router_trait_takes() {
    // The dispatch arm in `mesh.rs` looks up `EntityId` from
    // `peer_entity_ids`. Confirm the router accepts that exact
    // type so the dispatch arm can pass `&entity_id` without
    // adapter code.
    fn _accepts_entity_id<R: FoldChannelRouter>(
        r: &R,
        e: &EntityId,
        b: &[u8],
    ) -> Result<ApplyOutcome, DispatchError> {
        r.try_route(e, b)
    }
    let registry = FoldRegistry::new();
    let _registered: Arc<dyn FoldChannelRouter> = Arc::new(registry);
}

// ---------------------------------------------------------------------
// Publisher-side encode + simulated receive end-to-end.
// We can't boot real mesh sockets here, but we CAN exercise the full
// "publisher signs → encode → receive bytes → registry dispatch → fold
// apply" pipeline in-process. The mesh-level
// `publish_fold_to_peer` / `publish_fold_broadcast` helpers wrap
// `ann.encode()` + `send_subprotocol(_, SUBPROTOCOL_FOLD, &bytes)` —
// the encoding step is what this test pins, since the `send_subprotocol`
// hop is already covered by the substrate's existing transport tests.
// ---------------------------------------------------------------------

#[test]
fn publisher_to_receiver_full_pipeline_in_process() {
    // 1. Publisher side: sign an announcement with the publisher's
    //    keypair and produce the on-wire bytes.
    let publisher_kp = EntityKeypair::generate();
    let ann = sign_cap_ann(&publisher_kp, 0x1000, 1, vec!["gpu", "h100"]);
    let wire_bytes = ann.encode().expect("publisher: encode succeeds");

    // 2. Receiver side: install a FoldRegistry as the channel
    //    router. This is the same shape that
    //    `mesh.set_fold_router(Some(Arc::new(registry)))` produces.
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    registry.register(cap_fold.clone());
    let router: Arc<dyn FoldChannelRouter> = Arc::new(registry);

    // 3. Receiver dispatch arm: hands the bytes + resolved
    //    publisher EntityId to `router.try_route`. The mesh
    //    `dispatch_packet` arm at `SUBPROTOCOL_FOLD` does
    //    exactly this.
    let outcome = router
        .try_route(publisher_kp.entity_id(), &wire_bytes)
        .expect("receiver: dispatch succeeds for valid envelope");
    assert_eq!(outcome, ApplyOutcome::Inserted);

    // 4. Query against the fold confirms the apply landed and
    //    the secondary index was populated by the typed
    //    `Fold<CapFold>::apply` path.
    let hits = cap_fold.query(CapQuery {
        class: 0x1000,
        required_tag: Some("h100".into()),
    });
    assert_eq!(hits, vec![(0x1000, publisher_kp.entity_id().node_id())]);
    assert_eq!(cap_fold.metrics().applies_inserted(), 1);
}

#[test]
fn publisher_encode_is_stable_across_calls() {
    // The wire envelope is the load-bearing identity for
    // signatures, replay-window bookkeeping, and operator
    // diagnostics. A regression that introduces nondeterminism
    // (e.g. a HashMap iterating in random order inside the
    // payload encoder) would break every cross-node verify.
    //
    // We encode the same announcement twice and assert byte
    // equality. `SignedAnnouncement::sign` is also deterministic
    // for a given (keypair, payload) under Ed25519, so the
    // wire bytes are deterministic end-to-end.
    let kp = EntityKeypair::generate();
    let ann1 = sign_cap_ann(&kp, 0x1000, 1, vec!["gpu", "h100"]);
    let ann2 = ann1.clone();
    assert_eq!(
        ann1.encode().expect("first encode"),
        ann2.encode().expect("second encode"),
        "wire encoding must be deterministic across repeated encode() calls"
    );
}

#[test]
fn receiver_rejects_envelope_signed_for_a_different_publisher() {
    // The publisher → receiver pipeline must NOT credit an
    // apply to fold state when the inbound `EntityId` (resolved
    // by the mesh dispatch arm from `peer_entity_ids`) doesn't
    // match the key that signed the envelope. Without this
    // gate, a peer that hijacks a session_id could publish
    // announcements claiming any other peer's identity.
    let real_publisher = EntityKeypair::generate();
    let session_owner = EntityKeypair::generate(); // resolved by mesh

    let ann = sign_cap_ann(&real_publisher, 0x1000, 1, vec!["gpu"]);
    let wire_bytes = ann.encode().expect("encode");

    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    registry.register(cap_fold.clone());
    let router: Arc<dyn FoldChannelRouter> = Arc::new(registry);

    // Receiver dispatches with the session owner's identity (the
    // mesh arm resolves this from `peer_entity_ids`). The
    // signature was made with a different key, so verify rejects.
    match router.try_route(session_owner.entity_id(), &wire_bytes) {
        Err(DispatchError::Wire(WireError::InvalidSignature)) => {}
        other => panic!("expected InvalidSignature, got {other:?}"),
    }
    assert_eq!(
        cap_fold.metrics().applies_inserted(),
        0,
        "no apply may be credited to the fold when verify fails"
    );
}

#[test]
fn verify_rejects_envelope_claiming_a_foreign_node_id() {
    // Capability-injection / reservation-hijack regression.
    //
    // A peer signs a *validly* signed envelope with its OWN key
    // but stamps another node's `node_id` into the body. The
    // Ed25519 signature is genuine, so the signature check alone
    // passes — but `Fold::apply` keys all state on `node_id`, so
    // accepting this lets the attacker plant capability/reservation
    // entries under the victim's key. `verify` must bind the claim
    // to the signing publisher and reject the mismatch.
    let attacker = EntityKeypair::generate();
    let victim = EntityKeypair::generate();
    let victim_node = victim.entity_id().node_id();

    // Hand-sign with the attacker's key but claim the victim's
    // node_id. Signing over the forged bytes yields a genuine
    // signature, so this is NOT caught by the signature check.
    let forged = SignedAnnouncement::sign(
        &attacker,
        CapFold::KIND_ID,
        0x1000,
        victim_node,
        1,
        EnvelopeMeta::default(),
        CapPayload {
            class_hash: 0x1000,
            tags: vec!["nrpc:settlement".into()],
        },
    )
    .expect("sign over forged body succeeds");

    // Direct verify against the true signer rejects the mismatch.
    match forged.verify(attacker.entity_id()) {
        Err(WireError::NodeIdMismatch { claimed, publisher }) => {
            assert_eq!(claimed, victim_node);
            assert_eq!(publisher, attacker.entity_id().node_id());
        }
        other => panic!("expected NodeIdMismatch, got {other:?}"),
    }

    // Same rejection through the full dispatch path, and no apply
    // is credited to the fold.
    let bytes = forged.encode().expect("encode");
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> = Arc::new(Fold::new());
    registry.register(cap_fold.clone());
    let router: Arc<dyn FoldChannelRouter> = Arc::new(registry);
    match router.try_route(attacker.entity_id(), &bytes) {
        Err(DispatchError::Wire(WireError::NodeIdMismatch { .. })) => {}
        other => panic!("expected NodeIdMismatch through dispatch, got {other:?}"),
    }
    assert_eq!(
        cap_fold.metrics().applies_inserted(),
        0,
        "a node_id-forged envelope must never reach fold state"
    );
}

// ---------------------------------------------------------------------
// TTL expiry sweep + audit sink routing
// ---------------------------------------------------------------------

use super::audit::{NoopSink, VecFoldAuditSink};

/// Build a cap-fold announcement with `ttl_secs = 0` so the
/// computed `expires_at` is `now + 0s == now` — the next
/// `sweep_expired_now` call evicts it. The wire envelope's TTL
/// is at 1-second resolution; tests that need finer control
/// either drive `sweep_expired_now` synchronously or wait a beat
/// under the background sweeper.
fn sign_cap_ann_with_ttl(
    keypair: &EntityKeypair,
    node_id: NodeId,
    class: u64,
    generation: u64,
    ttl_secs: u32,
    tags: Vec<&str>,
) -> SignedAnnouncement<CapPayload> {
    SignedAnnouncement::sign(
        keypair,
        CapFold::KIND_ID,
        class,
        node_id,
        generation,
        EnvelopeMeta {
            ttl_secs: Some(ttl_secs),
            ..Default::default()
        },
        CapPayload {
            class_hash: class,
            tags: tags.into_iter().map(String::from).collect(),
        },
    )
    .expect("sign succeeds")
}

#[test]
fn sweep_expired_removes_entries_past_ttl() {
    // Disable the background task so we drive expiry
    // deterministically via `sweep_expired_now`.
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();

    // Insert three entries: two with ttl=0 (already expired by
    // the time `sweep_expired_now` runs) and one with ttl=300s
    // (still valid). The cap-fold default ttl is 60s, which the
    // ttl=0 override beats.
    fold.apply(sign_cap_ann_with_ttl(&kp, 0xA, 0x100, 1, 0, vec!["a"]))
        .expect("a accepted");
    fold.apply(sign_cap_ann_with_ttl(&kp, 0xB, 0x100, 1, 0, vec!["b"]))
        .expect("b accepted");
    fold.apply(sign_cap_ann_with_ttl(&kp, 0xC, 0x100, 1, 300, vec!["c"]))
        .expect("c accepted");
    assert_eq!(fold.metrics().entries(), 3);
    assert_eq!(fold.metrics().expiries(), 0);

    // Allow a beat so `Instant::now()` advances past the
    // `expires_at` stamped on the ttl=0 entries; the cmp inside
    // sweep is `<=`, so even on identical Instant the sweep
    // would catch them, but the explicit sleep makes the test
    // robust against monotonic clock quirks.
    std::thread::sleep(std::time::Duration::from_millis(10));

    let evicted = fold.sweep_expired_now();
    assert_eq!(evicted, 2, "two expired entries evicted, one remains");
    assert_eq!(fold.metrics().entries(), 1);
    assert_eq!(fold.metrics().expiries(), 2);

    // Surviving entry is `0xC` (ttl=300s).
    fold.with_state(|state| {
        assert!(state.entries.contains_key(&(0x100, 0xC)));
        assert!(!state.entries.contains_key(&(0x100, 0xA)));
        assert!(!state.entries.contains_key(&(0x100, 0xB)));
        // by_node reverse index cleaned up for the evicted nodes.
        assert!(!state.by_node.contains_key(&0xA));
        assert!(!state.by_node.contains_key(&0xB));
        assert!(state.by_node.contains_key(&0xC));
    });

    // Index hooks ran — querying for evicted entries' tags
    // returns nothing.
    assert!(fold
        .query(CapQuery {
            class: 0x100,
            required_tag: Some("a".into()),
        })
        .is_empty());
    assert!(fold
        .query(CapQuery {
            class: 0x100,
            required_tag: Some("b".into()),
        })
        .is_empty());
    // Surviving tag still resolves.
    assert_eq!(
        fold.query(CapQuery {
            class: 0x100,
            required_tag: Some("c".into()),
        }),
        vec![(0x100, 0xC)]
    );
}

#[test]
fn sweep_with_no_expired_entries_is_a_no_op() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    fold.apply(sign_cap_ann_with_ttl(&kp, 0xA, 0x100, 1, 300, vec!["a"]))
        .expect("a accepted");

    let evicted = fold.sweep_expired_now();
    assert_eq!(evicted, 0);
    assert_eq!(fold.metrics().expiries(), 0);
    assert_eq!(fold.metrics().entries(), 1);
}

#[test]
fn sweep_evicts_across_multiple_chunks_when_count_exceeds_chunk_size() {
    // Pin the chunked-sweep behavior: insert >SWEEP_CHUNK_SIZE
    // expired entries and confirm a single sweep call evicts all
    // of them. Earlier full-state-lock implementation would also
    // pass this; the chunked variant has to loop until the read
    // pass returns empty, which this test exercises directly.
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    // 1500 > SWEEP_CHUNK_SIZE (1024) — guarantees at least two
    // chunks plus a leftover batch.
    const N: u64 = 1500;
    for i in 0..N {
        fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 0, vec!["t"]))
            .expect("apply");
    }
    assert_eq!(fold.metrics().entries(), N);

    std::thread::sleep(std::time::Duration::from_millis(10));
    let evicted = fold.sweep_expired_now();
    assert_eq!(
        evicted, N as usize,
        "all expired entries evicted across chunks"
    );
    assert_eq!(fold.metrics().entries(), 0);
    assert_eq!(fold.metrics().expiries(), N);
}

#[test]
fn sweep_metrics_count_walks_and_visited_entries() {
    // Pins the counters CAPABILITY_FOLD_SCALE_PLAN.md reports. Since
    // Slice 8 a sweep visits expiry-wheel nodes, not the primary map: an
    // idle sweep over a live fold visits none, and a mass expiry visits
    // each due entry once, plus the read-locked probe's first hit.
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    const LIVE: u64 = 100;
    const EXPIRED: u64 = 1500; // > SWEEP_CHUNK_SIZE: two eviction chunks
    for i in 0..LIVE {
        fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 3600, vec!["t"]))
            .expect("apply live");
    }

    assert_eq!(fold.sweep_expired_now(), 0);
    assert_eq!(fold.metrics().sweep_walks(), 1, "one sweep, one walk");
    assert_eq!(
        fold.metrics().sweep_yielded(),
        0,
        "idle sweep visits nothing"
    );

    for i in LIVE..LIVE + EXPIRED {
        fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 0, vec!["t"]))
            .expect("apply expiring");
    }
    std::thread::sleep(std::time::Duration::from_millis(10));
    let walks_before = fold.metrics().sweep_walks();
    let yielded_before = fold.metrics().sweep_yielded();
    assert_eq!(fold.sweep_expired_now(), EXPIRED as usize);
    assert_eq!(fold.metrics().sweep_walks() - walks_before, 1);
    assert_eq!(
        fold.metrics().sweep_yielded() - yielded_before,
        EXPIRED + 1,
        "each due entry once across chunks, plus the probe's first hit"
    );
    fold.with_state(|s| s.assert_expiry_index());
}

/// CAPABILITY_FOLD_SCALE_PLAN.md Slice 2 witness, kept under Slice 8. A
/// mass expiry visits at most the entry count captured BEFORE the sweep.
/// The old restart-per-chunk walk yielded ~48k entries here against 20k
/// present.
#[test]
fn mass_expiry_yields_each_entry_once() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    const N: u64 = 20_000; // 2,000 expired: two eviction chunks
    for i in 0..N {
        // Every 10th entry expires at once; the rest stay live.
        let ttl = if i % 10 == 0 { 0 } else { 3600 };
        fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, ttl, vec!["t"]))
            .expect("apply");
    }
    std::thread::sleep(std::time::Duration::from_millis(10));

    let pre_sweep = fold.with_state(|s| s.entries.len()) as u64;
    let walks_before = fold.metrics().sweep_walks();
    let yielded_before = fold.metrics().sweep_yielded();
    let evicted = fold.sweep_expired_now();

    assert_eq!(
        evicted as u64,
        N / 10,
        "exact eviction of the expired tenth"
    );
    assert_eq!(fold.metrics().entries(), N - N / 10);
    assert_eq!(fold.metrics().sweep_walks() - walks_before, 1);
    let yielded = fold.metrics().sweep_yielded() - yielded_before;
    assert!(
        yielded <= pre_sweep,
        "yielded {yielded} entries, more than the {pre_sweep} present before the sweep"
    );
    fold.with_state(|s| s.assert_expiry_index());
}

/// Slice 8: one due slot larger than `SWEEP_CHUNK_SIZE`, drained one
/// chunk at a time. Between chunks (each a released write lock) the wheel
/// still holds exactly one node per entry, and the keys not yet drained
/// are still scheduled, not dropped.
#[test]
fn multi_chunk_drain_keeps_placement_invariant() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    let due = expiry::SWEEP_CHUNK_SIZE as u64 * 2 + 100;
    for i in 0..due {
        fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 0, vec!["t"]))
            .expect("apply expiring");
    }
    for i in due..due + 50 {
        fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 3600, vec!["t"]))
            .expect("apply live");
    }
    std::thread::sleep(std::time::Duration::from_millis(10));

    let now = std::time::Instant::now();
    let mut keys = Vec::new();
    let mut chunks = 0;
    let mut evicted = 0;
    loop {
        let chunk = expiry::evict_due_chunk(
            &fold.state,
            &fold.index,
            &fold.metrics,
            None,
            now,
            &mut keys,
        );
        chunks += 1;
        evicted += chunk.evicted;
        fold.with_state(|s| {
            s.assert_expiry_index();
            assert_eq!(
                s.entries.len() as u64,
                due + 50 - evicted as u64,
                "undrained keys are still resident and scheduled"
            );
        });
        if chunk.drain.exhausted {
            break;
        }
    }
    assert_eq!(chunks, 3, "two full chunks and a remainder");
    assert_eq!(evicted as u64, due);
}

/// Slice 8: a refresh before the old deadline moves the entry's one
/// placement to the new deadline's slot. Nothing is left at the old one.
#[test]
fn refresh_before_old_deadline_moves_placement() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    fold.apply(sign_cap_ann_with_ttl(&kp, 0xA, 0x100, 1, 300, vec!["t"]))
        .expect("apply");
    let key = fold.with_state(|s| s.keys_for(0xA).expect("A")[0]);
    let (before, _) = fold
        .with_state(|s| s.expiry_position(&key))
        .expect("placed");

    fold.apply(sign_cap_ann_with_ttl(&kp, 0xA, 0x100, 2, 450, vec!["t"]))
        .expect("refresh");
    let (linked, wanted) = fold
        .with_state(|s| s.expiry_position(&key))
        .expect("placed");
    assert_ne!(before, linked, "moved off the old slot");
    assert_eq!(linked, wanted, "linked at the new deadline's slot");
    fold.with_state(|s| {
        s.assert_expiry_index();
        assert_eq!(s.scheduled_len(), 1, "one placement, not two");
    });
}

/// Slice 8: eviction removes the entry's placement with it.
#[test]
fn evicted_entry_leaves_no_slot() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    for node in [0xA, 0xB] {
        fold.apply(sign_cap_ann_with_ttl(&kp, node, 0x100, 1, 300, vec!["t"]))
            .expect("apply");
    }
    fold.evict_node(0xA, "test");
    fold.with_state(|s| {
        s.assert_expiry_index();
        assert_eq!(s.scheduled_len(), 1);
    });
}

/// Slice 8: restore schedules every restored entry at its re-anchored
/// deadline. The first sweep after it evicts exactly what elapsed, and
/// nothing early.
#[test]
fn first_sweep_after_restore_evicts_exactly_elapsed() {
    let source: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    for (node, ttl) in [(0xA, 3600), (0xB, 3600), (0xC, 3600)] {
        source
            .apply(sign_cap_ann_with_ttl(&kp, node, 0x100, 1, ttl, vec!["t"]))
            .expect("apply");
    }
    let mut snap = source.snapshot();
    // A: 40 ms left. B: an hour. C: already gone (dropped at restore).
    for entry in &mut snap.entries {
        entry.expires_offset_ns = match entry.node_id {
            0xA => 40_000_000,
            0xB => 3_600_000_000_000,
            _ => 0,
        };
    }

    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    fold.restore(snap, false).expect("restore");
    fold.with_state(|s| s.assert_expiry_index());
    assert_eq!(
        fold.metrics().entries(),
        2,
        "C's TTL elapsed before restore"
    );
    assert_eq!(fold.sweep_expired_now(), 0, "nothing is due yet");

    std::thread::sleep(std::time::Duration::from_millis(60));
    assert_eq!(fold.sweep_expired_now(), 1, "exactly A");
    fold.with_state(|s| {
        assert!(s.keys_for(0xA).is_none());
        assert!(s.keys_for(0xB).is_some());
        s.assert_expiry_index();
    });
}

/// Slice 8: an idle sweep over a live fold visits no entry.
#[test]
fn idle_sweep_touches_no_live_entry() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    for i in 0..1000 {
        fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 300, vec!["t"]))
            .expect("apply");
    }
    let before = fold.metrics().sweep_yielded();
    for _ in 0..3 {
        assert_eq!(fold.sweep_expired_now(), 0);
    }
    assert_eq!(fold.metrics().sweep_yielded() - before, 0);
}

/// Slice 8: a sweep's cost is set by what is due, not by the fold's
/// size. Two folds hold 1k and 10k live entries and the same 100 expired
/// ones, and their sweeps visit the same number of nodes.
#[test]
fn sweep_cost_is_independent_of_live_entry_count() {
    let kp = EntityKeypair::generate();
    let visits = |live: u64| {
        let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
        for i in 0..live {
            fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 300, vec!["t"]))
                .expect("apply live");
        }
        for i in live..live + 100 {
            fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 0, vec!["t"]))
                .expect("apply expiring");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
        let before = fold.metrics().sweep_yielded();
        assert_eq!(fold.sweep_expired_now(), 100);
        fold.metrics().sweep_yielded() - before
    };
    assert_eq!(visits(1_000), visits(10_000));
}

/// A same-owner Replace re-lists the key in the publisher's record, so
/// a refresh repairs a reverse index that lost it. Without the repair
/// the entry is unreachable by `evict_node` and its publisher reads as
/// absent (revision 0) forever, which a revision-keyed cache would take
/// as "nothing changed".
#[test]
fn same_owner_refresh_repairs_a_missing_reverse_index_record() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    fold.apply(sign_cap_ann_with_ttl(&kp, 0xA, 0x100, 1, 3600, vec!["t"]))
        .expect("apply");
    // Drift: the record is gone while the entry stays.
    fold.state.write().by_node.remove(&0xA);
    assert_eq!(fold.with_state(|s| s.publisher_rev(0xA)), 0);

    let out = fold
        .apply(sign_cap_ann_with_ttl(&kp, 0xA, 0x100, 2, 3600, vec!["t"]))
        .expect("refresh");
    assert_eq!(out, ApplyOutcome::Replaced);
    fold.with_state(|s| {
        assert_eq!(s.keys_for(0xA).map(<[_]>::len), Some(1), "key re-listed");
        assert!(s.publisher_rev(0xA) > 0, "publisher present again");
    });

    fold.evict_node(0xA, "test");
    assert_eq!(
        fold.with_state(|s| s.entries.len()),
        0,
        "eviction reaches it"
    );
}

/// Audit-emitting `FoldKind` shim: identical to `CapFold` but
/// `audit_event` returns `Some(AuditEvent)` for every transition.
/// Audit emission is opt-in via the trait so folds that don't
/// audit pay nothing on the hot path.
struct AuditingCapFold;

impl FoldKind for AuditingCapFold {
    const KIND_ID: u16 = 0x0F02;
    const CHANNEL_PREFIX: &'static str = "test:audit-cap:";
    const DEFAULT_TTL: std::time::Duration = std::time::Duration::from_secs(60);
    type Key = (u64, NodeId);
    type Payload = CapPayload;
    type Query = CapQuery;
    type Result = Vec<(u64, NodeId)>;
    type Index = NoIndex;
    type KeyHasher = std::collections::hash_map::RandomState;

    fn key_for(node_id: NodeId, payload: &CapPayload) -> Self::Key {
        (payload.class_hash, node_id)
    }

    fn build_index() -> NoIndex {
        NoIndex
    }

    fn query(state: &FoldState<Self>, _index: &NoIndex, q: CapQuery) -> Vec<(u64, NodeId)> {
        state
            .entries
            .iter()
            .filter(|((class, _), _)| *class == q.class)
            .map(|(k, _)| *k)
            .collect()
    }

    fn audit_event(transition: super::EntryTransition<'_, Self>) -> Option<super::AuditEvent> {
        use super::AuditKind;
        let (kind, key_repr, detail) = match transition {
            super::EntryTransition::Created { key, .. } => {
                (AuditKind::Created, format!("{key:?}"), None)
            }
            super::EntryTransition::Replaced { key, old, new } => (
                AuditKind::Replaced,
                format!("{key:?}"),
                Some(format!("gen {} → {}", old.generation, new.generation)),
            ),
            super::EntryTransition::Rejected { key, .. } => {
                (AuditKind::Rejected, format!("{key:?}"), None)
            }
            super::EntryTransition::Evicted { key, reason, .. } => (
                AuditKind::Evicted,
                format!("{key:?}"),
                Some(reason.to_string()),
            ),
            super::EntryTransition::Expired { key, .. } => {
                (AuditKind::Expired, format!("{key:?}"), None)
            }
        };
        Some(super::AuditEvent {
            kind,
            key_repr,
            detail,
        })
    }
}

fn sign_audit_ann(
    kp: &EntityKeypair,
    node_id: NodeId,
    class: u64,
    generation: u64,
    ttl_secs: u32,
    tags: Vec<&str>,
) -> SignedAnnouncement<CapPayload> {
    SignedAnnouncement::sign(
        kp,
        AuditingCapFold::KIND_ID,
        class,
        node_id,
        generation,
        EnvelopeMeta {
            ttl_secs: Some(ttl_secs),
            ..Default::default()
        },
        CapPayload {
            class_hash: class,
            tags: tags.into_iter().map(String::from).collect(),
        },
    )
    .expect("sign")
}

#[test]
fn audit_sink_receives_create_replace_evict_and_expire_transitions() {
    let fold: Fold<AuditingCapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let sink: Arc<VecFoldAuditSink> = Arc::new(VecFoldAuditSink::new());
    fold.set_audit_sink(Some(sink.clone() as Arc<dyn super::FoldAuditSink>));
    assert!(fold.has_audit_sink());

    let kp = EntityKeypair::generate();

    // Create
    fold.apply(sign_audit_ann(&kp, 0xA, 0x100, 1, 300, vec!["a"]))
        .expect("create");
    assert_eq!(sink.snapshot().len(), 1);
    assert_eq!(sink.snapshot()[0].kind, super::AuditKind::Created);

    // Replace
    fold.apply(sign_audit_ann(&kp, 0xA, 0x100, 2, 300, vec!["a2"]))
        .expect("replace");
    assert_eq!(sink.snapshot().len(), 2);
    assert_eq!(sink.snapshot()[1].kind, super::AuditKind::Replaced);
    assert_eq!(sink.snapshot()[1].detail.as_deref(), Some("gen 1 → 2"));

    // Reject (stale generation)
    fold.apply(sign_audit_ann(&kp, 0xA, 0x100, 2, 300, vec!["bogus"]))
        .expect("reject");
    assert_eq!(sink.snapshot().len(), 3);
    assert_eq!(sink.snapshot()[2].kind, super::AuditKind::Rejected);

    // Evict
    fold.evict_node(0xA, "SWIM declared dead");
    assert_eq!(sink.snapshot().len(), 4);
    assert_eq!(sink.snapshot()[3].kind, super::AuditKind::Evicted);
    assert_eq!(
        sink.snapshot()[3].detail.as_deref(),
        Some("SWIM declared dead")
    );

    // Expire — insert a fresh entry with ttl=0 then sweep.
    fold.apply(sign_audit_ann(&kp, 0xB, 0x100, 1, 0, vec!["b"]))
        .expect("create-for-expire");
    std::thread::sleep(std::time::Duration::from_millis(10));
    let n = fold.sweep_expired_now();
    assert_eq!(n, 1);
    let trail = sink.snapshot();
    assert_eq!(
        trail.last().expect("trail non-empty").kind,
        super::AuditKind::Expired
    );
}

#[test]
fn audit_sink_can_be_uninstalled() {
    let fold: Fold<AuditingCapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let sink: Arc<VecFoldAuditSink> = Arc::new(VecFoldAuditSink::new());
    fold.set_audit_sink(Some(sink.clone() as Arc<dyn super::FoldAuditSink>));

    let kp = EntityKeypair::generate();
    fold.apply(sign_audit_ann(&kp, 0xA, 0x100, 1, 300, vec!["a"]))
        .expect("create");
    assert_eq!(sink.len(), 1);

    // Uninstall — subsequent events shouldn't reach the sink.
    fold.set_audit_sink(None);
    assert!(!fold.has_audit_sink());
    fold.apply(sign_audit_ann(&kp, 0xB, 0x100, 1, 300, vec!["b"]))
        .expect("create-2");
    assert_eq!(
        sink.len(),
        1,
        "post-uninstall events must not reach the sink"
    );
}

#[test]
fn noop_sink_swallows_events_without_storing() {
    let fold: Fold<AuditingCapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    fold.set_audit_sink(Some(Arc::new(NoopSink) as Arc<dyn super::FoldAuditSink>));
    let kp = EntityKeypair::generate();
    // Many applies, no panic, no allocation observed by the
    // (non-instrumented) sink. Effectively a smoke test that
    // NoopSink composes through the trait.
    for i in 0..16 {
        fold.apply(sign_audit_ann(&kp, i as u64, 0x100, 1, 300, vec!["t"]))
            .expect("apply");
    }
    assert_eq!(fold.metrics().applies_inserted(), 16);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn background_sweeper_evicts_expired_entries_on_tick() {
    // Construct a fold with a tight sweep interval. `start_paused`
    // + `tokio::time::advance` lets us cross the tick boundary
    // without actually sleeping — the sweeper task wakes when
    // we advance time past its `tokio::time::interval::tick`.
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::from_millis(50));
    let kp = EntityKeypair::generate();

    // ttl=0 → expires_at == apply time. The next sweep evicts.
    fold.apply(sign_cap_ann_with_ttl(&kp, 0xA, 0x100, 1, 0, vec!["a"]))
        .expect("apply");
    assert_eq!(fold.metrics().entries(), 1);
    assert_eq!(fold.metrics().expiries(), 0);

    // Skip the immediate first tick (the sweeper drops it
    // deliberately) and the next scheduled tick. After the second
    // tick fires the expired entry must be gone.
    tokio::time::advance(std::time::Duration::from_millis(60)).await;
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_millis(60)).await;
    tokio::task::yield_now().await;

    assert_eq!(fold.metrics().expiries(), 1);
    assert_eq!(fold.metrics().entries(), 0);
}

// ---------------------------------------------------------------------
// FoldStats + FoldRegistry::stats + RingFoldAuditSink
// ---------------------------------------------------------------------

use super::audit::RingFoldAuditSink;
use super::metrics::FoldStats;

#[test]
fn fold_stats_snapshot_reflects_live_counters() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);

    // 2 inserts, 1 replace, 1 reject.
    fold.apply(cap_announcement(0x1, 0x100, 1, vec!["a"]))
        .expect("ins-1");
    fold.apply(cap_announcement(0x2, 0x100, 1, vec!["b"]))
        .expect("ins-2");
    fold.apply(cap_announcement(0x1, 0x100, 2, vec!["a2"]))
        .expect("replace");
    let _ = fold
        .apply(cap_announcement(0x1, 0x100, 1, vec!["stale"]))
        .expect("reject"); // stale gen rejected
                           // Tag-filtered query bumps the query counter.
    let _ = fold.query(CapQuery {
        class: 0x100,
        required_tag: Some("a2".into()),
    });

    let snap = fold.stats();
    assert_eq!(snap.kind, CapFold::KIND_ID);
    assert_eq!(snap.channel_prefix, CapFold::CHANNEL_PREFIX);
    assert_eq!(snap.entries, 2);
    assert_eq!(snap.applies_inserted, 2);
    assert_eq!(snap.applies_replaced, 1);
    assert_eq!(snap.applies_rejected, 1);
    assert_eq!(snap.applies_total, 4);
    assert_eq!(snap.expiries, 0);
    assert_eq!(snap.evictions, 0);
    assert_eq!(snap.queries, 1);
    assert_eq!(snap.snapshots_taken, 0);
    assert_eq!(snap.snapshots_restored, 0);
    assert!(!snap.has_audit_sink);

    // Drive every counter and re-snapshot.
    fold.evict_node(0x2, "test");
    let _snap = fold.snapshot();
    let restored: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let s2 = fold.snapshot();
    restored.restore(s2, false).expect("restore");

    fold.set_audit_sink(Some(Arc::new(NoopSink) as Arc<dyn super::FoldAuditSink>));
    let snap = fold.stats();
    assert_eq!(snap.entries, 1, "after evict_node(0x2): only 0x1 remains");
    assert_eq!(snap.evictions, 1);
    assert_eq!(snap.snapshots_taken, 2);
    assert!(snap.has_audit_sink);
    assert_eq!(restored.stats().snapshots_restored, 1);
}

#[test]
fn fold_registry_stats_aggregates_across_kinds() {
    let registry = FoldRegistry::new();
    let cap: Arc<Fold<CapFold>> = Arc::new(Fold::with_sweep_interval(std::time::Duration::ZERO));
    let route: Arc<Fold<RoutingTestFold>> =
        Arc::new(Fold::with_sweep_interval(std::time::Duration::ZERO));
    registry.register(cap.clone());
    registry.register(route.clone());

    cap.apply(cap_announcement(0x42, 0x100, 1, vec!["gpu"]))
        .unwrap();
    cap.apply(cap_announcement(0x43, 0x100, 1, vec!["gpu"]))
        .unwrap();
    route.apply(route_announcement(0xAA, 0x99, 50, 1)).unwrap();

    let stats = registry.stats();
    assert_eq!(stats.len(), 2);

    // Find each by kind — order is unspecified.
    let cap_stats = stats
        .iter()
        .find(|s| s.kind == CapFold::KIND_ID)
        .expect("cap stats present");
    assert_eq!(cap_stats.entries, 2);
    assert_eq!(cap_stats.channel_prefix, CapFold::CHANNEL_PREFIX);

    let route_stats = stats
        .iter()
        .find(|s| s.kind == RoutingTestFold::KIND_ID)
        .expect("route stats present");
    assert_eq!(route_stats.entries, 1);
    assert_eq!(route_stats.channel_prefix, RoutingTestFold::CHANNEL_PREFIX);
}

#[test]
fn fold_stats_round_trips_through_serde_json() {
    // The CLI surface (`net fold list --output json`) serializes
    // this shape via `serde_json::to_string`. Pin the round-trip
    // so a regression in field naming / order doesn't silently
    // break operator tooling.
    let stats = FoldStats {
        kind: CapFold::KIND_ID,
        channel_prefix: "test:cap:".to_string(),
        entries: 12,
        applies_inserted: 10,
        applies_replaced: 3,
        applies_rejected: 1,
        applies_total: 14,
        expiries: 2,
        evictions: 0,
        queries: 7,
        snapshots_taken: 1,
        snapshots_restored: 0,
        sweep_walks: 4,
        sweep_yielded: 40,
        interned: 9,
        interned_bytes: 90,
        interned_overhead_bytes: 900,
        limit_rejections: 1,
        budget_rejections: 2,
        has_audit_sink: true,
    };
    let json = serde_json::to_string(&stats).expect("serialize");
    let parsed: FoldStats = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(parsed, stats);
}

/// The sweep counters reach the operator surface (`FoldStats`), not
/// only the in-process `FoldMetrics` accessors, and JSON written
/// before they existed still parses.
#[test]
fn fold_stats_carry_the_sweep_counters() {
    let fold: Fold<CapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let kp = EntityKeypair::generate();
    for i in 0..5 {
        fold.apply(sign_cap_ann_with_ttl(&kp, i, 0x100, 1, 0, vec!["t"]))
            .expect("apply");
    }
    std::thread::sleep(std::time::Duration::from_millis(10));
    assert_eq!(fold.sweep_expired_now(), 5);
    assert_eq!(fold.sweep_expired_now(), 0);
    let stats = fold.stats();
    assert_eq!(stats.sweep_walks, 2);
    // Five due nodes plus the probe's first hit; the idle second sweep
    // visits none.
    assert_eq!(stats.sweep_yielded, 6);

    let mut legacy = serde_json::to_value(&stats).expect("serialize");
    let obj = legacy.as_object_mut().expect("object");
    // JSON from before the sweep counters (Slice 2) and the admission
    // counters (Slice 6): every one of those fields absent.
    const LATER_FIELDS: [&str; 7] = [
        "sweep_walks",
        "sweep_yielded",
        "interned",
        "interned_bytes",
        "interned_overhead_bytes",
        "limit_rejections",
        "budget_rejections",
    ];
    for field in LATER_FIELDS {
        assert!(obj.remove(field).is_some(), "{field} was serialized");
    }
    let parsed: FoldStats = serde_json::from_value(legacy).expect("legacy JSON parses");
    assert_eq!(parsed.sweep_walks, 0);
    assert_eq!(parsed.sweep_yielded, 0);
    assert_eq!(parsed.interned, 0);
    assert_eq!(parsed.interned_bytes, 0);
    assert_eq!(parsed.interned_overhead_bytes, 0);
    assert_eq!(parsed.limit_rejections, 0);
    assert_eq!(parsed.budget_rejections, 0);
    assert_eq!(
        parsed.applies_total, stats.applies_total,
        "the rest is kept"
    );
}

#[test]
fn ring_audit_sink_drops_oldest_when_capacity_exceeded() {
    let sink = RingFoldAuditSink::new(3);
    for i in 0..5 {
        sink.record(super::AuditEvent {
            kind: super::AuditKind::Created,
            key_repr: format!("{}", i),
            detail: None,
        });
    }
    let snap = sink.snapshot();
    assert_eq!(snap.len(), 3);
    // Oldest two (`0`, `1`) were dropped; survivors are `2..=4`
    // in insertion order.
    let keys: Vec<&str> = snap.iter().map(|e| e.key_repr.as_str()).collect();
    assert_eq!(keys, vec!["2", "3", "4"]);
}

#[test]
fn audit_kind_custom_variant_round_trips_through_sink() {
    // Folds emit fold-specific transitions via AuditKind::Custom
    // without widening the enum. Pin that the variant compares
    // by string contents, not by reference identity.
    let sink = RingFoldAuditSink::new(2);
    sink.record(super::AuditEvent {
        kind: super::AuditKind::Custom("reservation_takeover"),
        key_repr: "0xCAFE".into(),
        detail: Some("expired holder 0xDEAD".into()),
    });
    let snap = sink.snapshot();
    assert_eq!(snap.len(), 1);
    assert_eq!(
        snap[0].kind,
        super::AuditKind::Custom("reservation_takeover")
    );
    // Custom variants with different tags compare unequal.
    assert_ne!(snap[0].kind, super::AuditKind::Custom("eviction"));
}

#[test]
fn ring_audit_sink_with_zero_capacity_stores_nothing() {
    let sink = RingFoldAuditSink::new(0);
    sink.record(super::AuditEvent {
        kind: super::AuditKind::Created,
        key_repr: "x".into(),
        detail: None,
    });
    assert!(sink.is_empty());
    assert_eq!(sink.len(), 0);
    assert!(sink.snapshot().is_empty());
}

#[test]
fn fold_channel_router_trait_object_exposes_stats() {
    // The mesh dispatch arm stores routers as
    // `Arc<dyn FoldChannelRouter>`. The CLI / Deck path reads
    // stats via the trait object — no concrete-type visibility
    // — so the `stats` method on the trait must route through
    // `FoldRegistry::stats` correctly.
    let registry = FoldRegistry::new();
    let cap_fold: Arc<Fold<CapFold>> =
        Arc::new(Fold::with_sweep_interval(std::time::Duration::ZERO));
    let route_fold: Arc<Fold<RoutingTestFold>> =
        Arc::new(Fold::with_sweep_interval(std::time::Duration::ZERO));
    registry.register(cap_fold.clone());
    registry.register(route_fold.clone());

    let kp = EntityKeypair::generate();
    cap_fold
        .apply(cap_announcement(0x42, 0x100, 1, vec!["gpu"]))
        .unwrap();
    route_fold
        .apply(route_announcement(0xAA, 0x99, 50, 1))
        .unwrap();
    let _ = kp;

    let router: Arc<dyn FoldChannelRouter> = Arc::new(registry);
    let stats = router.stats();
    assert_eq!(stats.len(), 2, "registry router reports both folds");

    let cap_stats = stats
        .iter()
        .find(|s| s.kind == CapFold::KIND_ID)
        .expect("cap stats present");
    assert_eq!(cap_stats.entries, 1);

    let route_stats = stats
        .iter()
        .find(|s| s.kind == RoutingTestFold::KIND_ID)
        .expect("route stats present");
    assert_eq!(route_stats.entries, 1);
}

#[test]
fn fold_channel_router_stub_returns_its_own_empty_stats() {
    // Routers that don't track per-fold stats must return an
    // empty Vec explicitly — the trait has no default impl, so
    // "no stats" is a deliberate choice the implementer makes
    // rather than something callers can silently inherit.
    struct StubRouter;
    impl FoldChannelRouter for StubRouter {
        fn try_route(
            &self,
            _publisher: &EntityId,
            _bytes: &[u8],
        ) -> Result<ApplyOutcome, DispatchError> {
            Ok(ApplyOutcome::Inserted)
        }
        fn stats(&self) -> Vec<FoldStats> {
            Vec::new()
        }
    }
    let stub: Arc<dyn FoldChannelRouter> = Arc::new(StubRouter);
    assert!(stub.stats().is_empty());
}

#[test]
fn ring_audit_sink_plugs_into_fold_and_captures_transitions() {
    let fold: Fold<AuditingCapFold> = Fold::with_sweep_interval(std::time::Duration::ZERO);
    let sink = Arc::new(RingFoldAuditSink::new(4));
    fold.set_audit_sink(Some(sink.clone() as Arc<dyn super::FoldAuditSink>));

    let kp = EntityKeypair::generate();
    // 5 distinct events — the 1st is dropped (capacity 4).
    for i in 0..5 {
        fold.apply(sign_audit_ann(&kp, 0x10 + i, 0x100, 1, 300, vec!["t"]))
            .expect("apply");
    }
    let snap = sink.snapshot();
    assert_eq!(snap.len(), 4);
    // All 4 retained events are "created"; the oldest "created
    // for 0x10" was dropped.
    for e in &snap {
        assert_eq!(e.kind, super::AuditKind::Created);
    }
}

// ---------------------------------------------------------------
// PERF_AUDIT_2026_07_31_GANG_SCHEDULER §5 — payload-move witness.
// ---------------------------------------------------------------

/// Global clone counter for [`CountingPayload`]. Only the single
/// `apply_moves_the_payload_instead_of_cloning_it` test constructs
/// this payload type, so no other test can perturb the count.
static PAYLOAD_CLONES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Payload whose `Clone` is counted, and whose contents are heap
/// data so a clone is a real allocation rather than a memcpy —
/// the shape `CapabilityMembership` / `IslandRecord` have.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct CountingPayload {
    id: u64,
    blob: Vec<String>,
}

impl Clone for CountingPayload {
    fn clone(&self) -> Self {
        PAYLOAD_CLONES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            id: self.id,
            blob: self.blob.clone(),
        }
    }
}

/// Minimal fold over [`CountingPayload`] — default LWW merge, no
/// secondary index, no audit. Anything this fold's `apply` does to
/// the payload beyond moving it shows up in [`PAYLOAD_CLONES`].
struct CountingFold;

impl FoldKind for CountingFold {
    const KIND_ID: u16 = 0x0F03;
    const CHANNEL_PREFIX: &'static str = "test:count:";
    const DEFAULT_TTL: Duration = Duration::from_secs(60);
    type Key = u64;
    type Payload = CountingPayload;
    type Query = ();
    type Result = usize;
    type Index = NoIndex;
    type KeyHasher = std::collections::hash_map::RandomState;

    fn key_for(_node_id: NodeId, payload: &CountingPayload) -> u64 {
        payload.id
    }

    fn build_index() -> NoIndex {
        NoIndex
    }

    fn query(state: &FoldState<Self>, _index: &NoIndex, _q: ()) -> usize {
        state.entries.len()
    }
}

fn counting_ann(node_id: NodeId, id: u64, generation: u64) -> SignedAnnouncement<CountingPayload> {
    SignedAnnouncement::placeholder(
        CountingFold::KIND_ID,
        0,
        node_id,
        generation,
        EnvelopeMeta::default(),
        CountingPayload {
            id,
            blob: vec!["a".repeat(64), "b".repeat(64), "c".repeat(64)],
        },
    )
}

/// §5: `Fold::apply` takes the announcement by value and drops it
/// immediately, so it must MOVE the payload into the entry rather
/// than deep-cloning it. Pre-fix, `build_entry(&ann)` cloned on
/// every accepted apply — once per capability announce, once per
/// island heartbeat, once per reservation CAS, on every fold.
///
/// Asserts zero clones across all three merge outcomes, and that
/// the moved payload is intact afterwards (a move that lost data
/// would be worse than the clone it replaced).
#[test]
fn apply_moves_the_payload_instead_of_cloning_it() {
    use std::sync::atomic::Ordering;

    let fold: Fold<CountingFold> = Fold::with_sweep_interval(Duration::ZERO);

    // Insert.
    let before = PAYLOAD_CLONES.load(Ordering::Relaxed);
    assert_eq!(
        fold.apply(counting_ann(0xAA, 0x10, 1)).expect("insert"),
        ApplyOutcome::Inserted,
    );
    assert_eq!(
        PAYLOAD_CLONES.load(Ordering::Relaxed) - before,
        0,
        "an inserting apply must not clone the payload",
    );

    // Replace (same publisher, strictly-higher generation).
    let before = PAYLOAD_CLONES.load(Ordering::Relaxed);
    assert_eq!(
        fold.apply(counting_ann(0xAA, 0x10, 2)).expect("replace"),
        ApplyOutcome::Replaced,
    );
    assert_eq!(
        PAYLOAD_CLONES.load(Ordering::Relaxed) - before,
        0,
        "a replacing apply must not clone the payload",
    );

    // Reject (stale generation) — the rejected path never built an
    // entry, so it never cloned either.
    let before = PAYLOAD_CLONES.load(Ordering::Relaxed);
    assert_eq!(
        fold.apply(counting_ann(0xAA, 0x10, 1)).expect("stale"),
        ApplyOutcome::Rejected,
    );
    assert_eq!(
        PAYLOAD_CLONES.load(Ordering::Relaxed) - before,
        0,
        "a rejected apply must not clone the payload",
    );

    // The moved payload survived the move intact.
    fold.with_state(|state| {
        let entry = state.entries.get(&0x10).expect("entry present");
        assert_eq!(entry.generation, 2);
        assert_eq!(entry.payload.id, 0x10);
        assert_eq!(
            entry.payload.blob,
            vec!["a".repeat(64), "b".repeat(64), "c".repeat(64)],
            "the moved payload must be byte-identical to what was announced",
        );
    });
}

// ---------------------------------------------------------------
// The fold-id mixer is not degenerate.
// ---------------------------------------------------------------

/// `BuildU64Hasher` builds a real mixer: distinct inputs, distinct
/// digests, and a non-zero digest for a non-zero input. (Its twin
/// capability-index alias was removed with Slice 7's bitmap buckets.)
#[test]
fn fold_id_hasher_is_a_real_mixer() {
    use std::hash::{BuildHasher, Hasher};

    // The mixer is not the degenerate one an accidental
    // `write_u64` no-op would leave behind: distinct inputs, distinct
    // digests, and a non-zero digest for a non-zero input.
    let once = |v: u64| {
        let mut h = BuildU64Hasher::default().build_hasher();
        h.write_u64(v);
        h.finish()
    };
    assert_ne!(once(1), once(2));
    assert_ne!(once(1), 1, "a pass-through would defeat the point");
}

/// Review §7 — the byte fallback's documented edge cases, pinned so
/// the doc comment on `FxU64Hasher::write` is checkable rather than
/// just asserted.
///
/// None of this is reachable from the `u64`-keyed sets the hasher
/// serves (`Hash for u64` and `Hash for (u64, u64)` both call
/// `write_u64` directly). It is pinned because the fallback exists
/// precisely for the day some other key type does route through it,
/// and that caller needs the behavior to be stated and stable.
#[test]
fn fx_u64_hasher_byte_fallback_matches_its_documented_edges() {
    use std::hash::{BuildHasher, Hasher};

    let via_bytes = |bytes: &[u8]| {
        let mut h = BuildU64Hasher::default().build_hasher();
        h.write(bytes);
        h.finish()
    };
    let via_u64 = |v: u64| {
        let mut h = BuildU64Hasher::default().build_hasher();
        h.write_u64(v);
        h.finish()
    };

    // Little-endian chunking, so a full 8-byte write is exactly the
    // `u64` step. This is the property that makes the fallback a
    // fallback rather than a second algorithm.
    let v = 0x0123_4567_89AB_CDEFu64;
    assert_eq!(via_bytes(&v.to_le_bytes()), via_u64(v));

    // Documented edge 1: an empty slice mixes nothing.
    assert_eq!(via_bytes(&[]), 0, "empty input leaves the Default state");

    // Documented edge 2: short chunks are zero-padded, so a single
    // zero byte is indistinguishable from `write_u64(0)` — the
    // fallback does not domain-separate by length.
    assert_eq!(via_bytes(&[0u8]), via_u64(0));
    assert_eq!(via_bytes(&[0u8]), via_bytes(&[0u8, 0, 0]));

    // But it does still MIX: a non-empty, non-zero input must not
    // collapse to the input or to the empty digest.
    assert_ne!(via_bytes(&[1u8]), 0);
    assert_ne!(via_bytes(&[1u8]), via_bytes(&[2u8]));

    // And multi-chunk input carries both chunks: 9 bytes is two
    // `write_u64` steps, so it cannot equal either chunk alone.
    let nine = [1u8, 2, 3, 4, 5, 6, 7, 8, 9];
    assert_ne!(via_bytes(&nine), via_bytes(&nine[..8]));
}

/// A sink may read `stats()` from `record` even while a `set_audit_sink`
/// writer is queued on the sink slot (cubic, PR #1210). The emitting path
/// used to hold the slot's read guard across `record`; `stats()` reads the
/// slot again, and parking_lot's fair lock parks that re-entrant read
/// behind the queued writer, which waits for the outer read: a deadlock.
/// The sink here queues the writer itself, from a second thread, waits
/// until the writer is observably at the lock, and only then reads
/// `stats()`; the apply runs under a deadline.
#[test]
fn a_sink_reading_stats_with_a_queued_sink_writer_does_not_deadlock() {
    struct QueueWriterThenReadStats {
        fold: std::sync::OnceLock<std::sync::Weak<Fold<AuditingCapFold>>>,
        done: std::sync::atomic::AtomicBool,
    }
    impl super::FoldAuditSink for QueueWriterThenReadStats {
        fn record(&self, _event: super::AuditEvent) {
            if self.done.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            let Some(fold) = self.fold.get().and_then(std::sync::Weak::upgrade) else {
                return;
            };
            let writer_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let writer = {
                let fold = Arc::clone(&fold);
                let done = Arc::clone(&writer_done);
                std::thread::spawn(move || {
                    fold.set_audit_sink(None);
                    done.store(true, std::sync::atomic::Ordering::SeqCst);
                })
            };
            // Wait until the writer is DEFINITELY at the slot's lock, not
            // for a guessed delay (cubic, PR #1210): parking_lot sets the
            // writer bit as soon as a writer is waiting, even while readers
            // still hold the lock, and a non-recursive `try_read` then
            // fails. So the writer is queued (or holding, or done) once
            // `try_read` fails or it has finished.
            while !writer_done.load(std::sync::atomic::Ordering::SeqCst)
                && fold.audit_sink.try_read().is_some()
            {
                std::thread::yield_now();
            }
            let _ = fold.stats();
            let _ = writer.join();
        }
    }

    let fold = Arc::new(Fold::<AuditingCapFold>::with_sweep_interval(
        std::time::Duration::ZERO,
    ));
    let sink = Arc::new(QueueWriterThenReadStats {
        fold: std::sync::OnceLock::new(),
        done: std::sync::atomic::AtomicBool::new(false),
    });
    let _ = sink.fold.set(Arc::downgrade(&fold));
    fold.set_audit_sink(Some(sink as Arc<dyn super::FoldAuditSink>));

    let (tx, rx) = std::sync::mpsc::channel();
    let worker = {
        let fold = Arc::clone(&fold);
        std::thread::spawn(move || {
            let kp = EntityKeypair::generate();
            let ok = fold
                .apply(sign_audit_ann(&kp, 0xA, 0x100, 1, 300, vec!["a"]))
                .is_ok();
            let _ = tx.send(ok);
        })
    };
    let applied = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the apply completed instead of deadlocking");
    worker.join().expect("worker");
    assert!(applied);
    assert!(!fold.has_audit_sink(), "the queued writer ran");
}

/// PR #1210 review: the expiry wheel's node handles are `u32` with
/// `u32::MAX` as the end-of-list sentinel, and only the capability fold's
/// slot table bounded the entry count; any other fold kind could schedule
/// a node at the sentinel itself. A full wheel now refuses a new entry
/// before anything changes (a Replace reuses its node and still lands),
/// and refuses a restore that would not fit.
#[test]
fn a_full_expiry_wheel_refuses_a_new_entry_before_any_change() {
    let fold: Fold<CapFold> = Fold::new();
    fold.state.write().set_schedule_limit(2);
    fold.apply(cap_announcement(0x42, 0x1000, 1, vec!["a"]))
        .expect("first");
    fold.apply(cap_announcement(0x43, 0x1000, 1, vec!["b"]))
        .expect("second");
    let snap = fold.snapshot();

    match fold.apply(cap_announcement(0x44, 0x1000, 1, vec!["c"])) {
        Err(FoldError::PayloadRejected {
            reason: PayloadRejection::IndexFull { slots: 2 },
            ..
        }) => {}
        other => panic!("expected IndexFull, got {other:?}"),
    }
    fold.with_state(|s| {
        assert_eq!(s.len(), 2, "nothing installed");
        assert_eq!(s.scheduled_len(), 2);
        assert!(s.keys_for(0x44).is_none(), "no by_node record");
    });
    assert!(fold
        .query(CapQuery {
            class: 0x1000,
            required_tag: Some("c".into()),
        })
        .is_empty());

    fold.apply(cap_announcement(0x42, 0x1000, 2, vec!["a2"]))
        .expect("a replacement reuses its node");

    // A restore that fits nowhere is refused, leaving the fold as it was.
    let unlimited: Fold<CapFold> = Fold::new();
    for node in 0x50..0x53 {
        unlimited
            .apply(cap_announcement(node, 0x1000, 1, vec!["d"]))
            .expect("unlimited");
    }
    match fold.restore(unlimited.snapshot(), true) {
        Err(FoldError::RestoreRefused {
            reason: PayloadRejection::IndexFull { slots: 2 },
        }) => {}
        other => panic!("expected RestoreRefused(IndexFull), got {other:?}"),
    }
    fold.with_state(|s| assert_eq!(s.len(), 2));
    fold.restore(snap, true).expect("a restore that fits");
}

/// cubic, PR #1210: a restore built and cloned every snapshot row before
/// checking this fold's capacity, so a snapshot from a much larger fold
/// was fully materialized just to be refused. It now stops at the first
/// row past the capacity.
#[test]
fn an_oversized_restore_is_refused_before_materializing_the_snapshot() {
    let big: Fold<CapFold> = Fold::new();
    for node in 0..50u64 {
        big.apply(cap_announcement(0x100 + node, 0x1000, 1, vec!["x"]))
            .expect("big");
    }
    let fold: Fold<CapFold> = Fold::new();
    fold.state.write().set_schedule_limit(2);
    super::snapshot::REHYDRATED.with(|n| n.set(0));
    match fold.restore(big.snapshot(), false) {
        Err(FoldError::RestoreRefused {
            reason: PayloadRejection::IndexFull { slots: 2 },
        }) => {}
        other => panic!("expected RestoreRefused(IndexFull), got {other:?}"),
    }
    assert_eq!(
        super::snapshot::REHYDRATED.with(|n| n.get()),
        3,
        "stopped at the first row past the capacity"
    );
    fold.with_state(|s| assert_eq!(s.len(), 0));
}
