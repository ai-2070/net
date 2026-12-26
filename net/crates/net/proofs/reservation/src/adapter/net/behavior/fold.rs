//! Stands in for `fold/mod.rs`: the trait and the runtime, by the signatures the real files use.
use std::hash::Hash;
use std::time::Duration;

#[path = "../../../../../../src/adapter/net/behavior/fold/reservation.rs"]
pub mod reservation;
#[path = "../../../../../../src/adapter/net/behavior/fold/state.rs"]
pub mod state;
#[path = "../../../../../../src/adapter/net/behavior/fold/wheel.rs"]
mod wheel;
#[path = "../../../../../../src/adapter/net/behavior/fold/wire.rs"]
pub mod wire;

pub(crate) use reservation::reservation_ttl_secs;
pub use reservation::{ReservationAnnouncement, ReservationFold, ReservationQuery, ReservationState};
pub use state::{ApplyOutcome, FoldEntry, FoldError, FoldIndex, FoldState, MergeAction, NodeId};
pub use wire::{EnvelopeMeta, SignedAnnouncement, WireError};

#[cfg_attr(verus_only, vstd::prelude::verus_verify)]
pub trait FoldKind: Send + Sync + Sized + 'static {
    const KIND_ID: u16;
    const CHANNEL_PREFIX: &'static str;
    const DEFAULT_TTL: Duration;
    const MAX_TTL: Duration;
    type Key: Hash + Eq + Clone + std::fmt::Debug + Send + Sync;
    type Payload: Clone + std::fmt::Debug + Send + Sync;
    type Query: Send + Sync;
    type Result: Send + Sync;
    /// The real one is a `FoldIndex<Self>`: a cycle that Verus does not take.
    type Index;
    type KeyHasher: std::hash::BuildHasher + Default + Send + Sync;
    fn key_for(node_id: NodeId, payload: &Self::Payload) -> Self::Key;
    fn build_index() -> Self::Index;
    fn merge(existing: Option<&FoldEntry<Self>>, incoming: &SignedAnnouncement<Self::Payload>) -> MergeAction;
    fn merge_heard(existing: Option<&FoldEntry<Self>>, incoming: &SignedAnnouncement<Self::Payload>) -> MergeAction;
    fn query(state: &FoldState<Self>, index: &Self::Index, query: Self::Query) -> Self::Result;
}

pub struct Fold<K: FoldKind>(std::marker::PhantomData<K>);
impl<K: FoldKind> Fold<K> {
    pub fn apply(&self, _: SignedAnnouncement<K::Payload>) -> Result<ApplyOutcome, FoldError> {
        unimplemented!()
    }
    pub fn query(&self, _: K::Query) -> K::Result {
        unimplemented!()
    }
    pub fn with_state_query<R>(&self, _: impl FnOnce(&FoldState<K>) -> R) -> R {
        unimplemented!()
    }
}
