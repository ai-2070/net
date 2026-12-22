//! The whole-set capability announcements a node holds for replay.
//!
//! A node keeps the latest signature-verified announcement of every OTHER
//! origin, exactly as it forwards it, so a peer that attaches later is not
//! blind to what was flooded before it arrived. What is held is bounded in
//! bytes ([`RELAY_ANNOUNCEMENT_BYTES`]): past that, the announcement
//! refreshed longest ago makes room, as in the relay part cache. An origin
//! that still announces comes back with its next keep-alive.

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;

use crate::adapter::net::behavior::capability::{announcement_expired, CapabilityAnnouncement};

/// The enrollment tenant of an origin; there is none without RTC.
#[cfg(feature = "webrtc")]
pub(crate) type Tenant = Option<crate::adapter::net::rtc::TenantId>;
#[cfg(not(feature = "webrtc"))]
pub(crate) type Tenant = Option<std::convert::Infallible>;

/// The most a node holds for replay: the relay part cache's budget.
pub(crate) const RELAY_ANNOUNCEMENT_BYTES: usize = 64 << 20;

/// Bookkeeping charged per held announcement on top of its bytes.
const HELD_OVERHEAD: usize = 128;

/// One announcement held for replay, with the tenant its origin was
/// enrolled for when it was held.
///
/// The tenant is recorded, not looked up at replay time: an origin whose
/// session has since closed is no longer in the peer table, so a lookup
/// would answer "no tenant" — "meets everyone" — and replay one game's
/// still-unexpired announcement to every other game's players.
struct Held {
    version: u64,
    timestamp_ns: u64,
    ttl_secs: u32,
    tenant: Tenant,
    /// The announcement as forwarded: hop count already incremented.
    bytes: Bytes,
    /// Its place in [`Inner::by_age`].
    seq: u64,
}

impl Held {
    fn is_expired(&self) -> bool {
        announcement_expired(self.timestamp_ns, self.ttl_secs)
    }

    fn cost(&self) -> usize {
        self.bytes.len() + HELD_OVERHEAD
    }
}

/// See the module docs.
pub(crate) struct RelayAnnouncements {
    budget: usize,
    inner: parking_lot::Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    by_origin: HashMap<u64, Held>,
    /// Origins by when they were last held, oldest first.
    by_age: BTreeMap<u64, u64>,
    next_seq: u64,
    bytes: usize,
}

impl Inner {
    fn remove(&mut self, origin: u64) {
        if let Some(held) = self.by_origin.remove(&origin) {
            self.by_age.remove(&held.seq);
            self.bytes -= held.cost();
        }
    }
}

impl RelayAnnouncements {
    pub(crate) fn new() -> Self {
        Self::with_budget(RELAY_ANNOUNCEMENT_BYTES)
    }

    pub(crate) fn with_budget(budget: usize) -> Self {
        Self {
            budget,
            inner: parking_lot::Mutex::new(Inner::default()),
        }
    }

    /// Hold `ann`, whose forwarded encoding is `bytes`, if it supersedes
    /// what is held for its origin.
    ///
    /// `tenant` is the origin's tenant as of now. One already recorded is
    /// kept when none resolves now (a newer version forwarded after its
    /// direct session closed): fail closed, never back to "meets
    /// everyone".
    pub(crate) fn hold(&self, ann: &CapabilityAnnouncement, bytes: Bytes, tenant: Tenant) {
        let mut inner = self.inner.lock();
        let mut tenant = tenant;
        if let Some(held) = inner.by_origin.get(&ann.node_id) {
            // DISC-03: an expired record never blocks its replacement. An
            // origin that restarted counts versions from the start again;
            // requiring an increase over a record that had already expired
            // kept replaying nothing (the record is filtered as expired)
            // while refusing every fresh, lower-numbered announcement.
            // Only a NEWER one by its signed timestamp, though: a delayed,
            // superseded announcement with a long ttl is not a restart and
            // must not take the slot.
            let supersedes = held.version < ann.version
                || (held.is_expired() && ann.timestamp_ns > held.timestamp_ns);
            if !supersedes {
                return;
            }
            tenant = tenant.or(held.tenant);
            inner.remove(ann.node_id);
        }
        let seq = inner.next_seq;
        inner.next_seq += 1;
        let held = Held {
            version: ann.version,
            timestamp_ns: ann.timestamp_ns,
            ttl_secs: ann.ttl_secs,
            tenant,
            bytes,
            seq,
        };
        inner.bytes += held.cost();
        inner.by_age.insert(seq, ann.node_id);
        inner.by_origin.insert(ann.node_id, held);
        while inner.bytes > self.budget {
            let Some((_, oldest)) = inner.by_age.first_key_value() else {
                break;
            };
            let oldest = *oldest;
            tracing::debug!(
                origin = format!("{oldest:#x}"),
                "capability: replay store full; dropped the announcement refreshed longest ago"
            );
            inner.remove(oldest);
        }
    }

    /// Drop every held announcement that has expired (DISC-03): replay
    /// already skips them, so keeping them only kept their version
    /// high-water and their memory for churned origins.
    pub(crate) fn prune_expired(&self) {
        let mut inner = self.inner.lock();
        let expired: Vec<u64> = inner
            .by_origin
            .iter()
            .filter(|(_, held)| held.is_expired())
            .map(|(origin, _)| *origin)
            .collect();
        for origin in expired {
            inner.remove(origin);
        }
    }

    /// Every unexpired announcement but `peer`'s own: its origin, the
    /// tenant recorded for it, and the bytes to send.
    pub(crate) fn for_replay(&self, peer: u64) -> Vec<(u64, Tenant, Bytes)> {
        self.inner
            .lock()
            .by_origin
            .iter()
            .filter(|(origin, held)| **origin != peer && !held.is_expired())
            .map(|(origin, held)| (*origin, held.tenant, held.bytes.clone()))
            .collect()
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.lock().by_origin.len()
    }

    /// The version held for `origin`.
    #[cfg(test)]
    pub(crate) fn version(&self, origin: u64) -> Option<u64> {
        self.inner.lock().by_origin.get(&origin).map(|h| h.version)
    }

    /// Make the record held for `origin` look issued `age_secs` before it
    /// was, with a `ttl_secs` lifetime.
    #[cfg(test)]
    pub(crate) fn age(&self, origin: u64, age_secs: u64, ttl_secs: u32) {
        if let Some(held) = self.inner.lock().by_origin.get_mut(&origin) {
            held.timestamp_ns = held.timestamp_ns.saturating_sub(age_secs * 1_000_000_000);
            held.ttl_secs = ttl_secs;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::capability::CapabilitySet;
    use crate::adapter::net::identity::EntityKeypair;

    fn ann(origin: &EntityKeypair, version: u64) -> CapabilityAnnouncement {
        CapabilityAnnouncement::new(
            origin.node_id(),
            origin.entity_id().clone(),
            version,
            CapabilitySet::new(),
        )
    }

    /// Audit issue 70: what is held stays within the budget. The origin
    /// refreshed longest ago goes first, and one that keeps announcing
    /// stays; replacing and expiring give their bytes back.
    #[test]
    fn the_store_stays_within_its_budget_oldest_refresh_first_out() {
        let cost = 1_000 + HELD_OVERHEAD;
        let store = RelayAnnouncements::with_budget(3 * cost);
        let body = || Bytes::from(vec![0u8; 1_000]);
        let origins: Vec<EntityKeypair> = (0..5).map(|_| EntityKeypair::generate()).collect();
        for origin in &origins[..3] {
            store.hold(&ann(origin, 1), body(), None);
        }
        assert_eq!((store.len(), store.inner.lock().bytes), (3, 3 * cost));

        // The first origin announces again, so the second is now oldest.
        store.hold(&ann(&origins[0], 2), body(), None);
        assert_eq!(store.inner.lock().bytes, 3 * cost, "replaced, not added");
        store.hold(&ann(&origins[3], 1), body(), None);
        let held = |i: usize| store.version(origins[i].node_id());
        assert_eq!(
            [held(0), held(1), held(2), held(3)],
            [Some(2), None, Some(1), Some(1)]
        );
        store.hold(&ann(&origins[4], 1), body(), None);
        assert_eq!([held(0), held(2), held(4)], [Some(2), None, Some(1)]);
        assert_eq!((store.len(), store.inner.lock().bytes), (3, 3 * cost));

        store.age(origins[0].node_id(), 10, 1);
        assert_eq!(store.for_replay(0).len(), 2, "an expired one is not sent");
        store.prune_expired();
        let inner = store.inner.lock();
        assert_eq!((inner.by_origin.len(), inner.by_age.len()), (2, 2));
        assert_eq!(inner.bytes, 2 * cost);
    }
}
