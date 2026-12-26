//! Contracts for what the proved code calls, and types that Verus has to know.
use crate::adapter::net::behavior::fold::reservation::*;
use crate::adapter::net::behavior::fold::state::*;
use crate::adapter::net::behavior::fold::wire::*;
use crate::adapter::net::behavior::fold::*;
use crate::adapter::net::identity::EntityKeypair;
use crate::rules::*;
use std::time::{Duration, Instant};
use vstd::prelude::*;
verus! {
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExInstant(Instant);
#[verifier::external_type_specification]
pub struct ExReservationState(ReservationState);
#[verifier::external_type_specification]
pub struct ExReservationAnnouncement(ReservationAnnouncement);
#[verifier::external_type_specification]
pub struct ExSignedAnnouncement<P>(SignedAnnouncement<P>);
#[verifier::external_type_specification]
pub struct ExEnvelopeMeta(EnvelopeMeta);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExReservationQuery(ReservationQuery);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExNoIndex(NoIndex);
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(K)]
pub struct ExFoldState<K: FoldKind>(FoldState<K>);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExEntityKeypair(EntityKeypair);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExWireError(WireError);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExFoldError(FoldError);
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(K)]
pub struct ExFold<K: FoldKind>(Fold<K>);

#[verifier::external_trait_specification]
pub trait ExSerialize { type ExternalTraitSpecificationFor: serde::Serialize; }
#[verifier::external_trait_specification]
pub trait ExDeserialize<'de>: Sized { type ExternalTraitSpecificationFor: serde::Deserialize<'de>; }
#[verifier::external_trait_specification]
pub trait ExDeserializeOwned: for<'de> serde::Deserialize<'de> { type ExternalTraitSpecificationFor: serde::de::DeserializeOwned; }

/// `apply` was once called with `ann`, and returned `r`. Nothing else is assumed of it.
pub uninterp spec fn told<K: FoldKind>(fold: Fold<K>, ann: SignedAnnouncement<K::Payload>, r: Result<ApplyOutcome, FoldError>) -> bool;
pub assume_specification<K: FoldKind> [Fold::<K>::apply] (fold: &Fold<K>, ann: SignedAnnouncement<K::Payload>) -> (r: Result<ApplyOutcome, FoldError>) ensures told(*fold, ann, r);

/// The seconds of a `Duration`.
pub uninterp spec fn secs_of(d: Duration) -> u64;
pub assume_specification [Duration::as_secs] (d: &Duration) -> (s: u64) ensures s == secs_of(*d);
pub assume_specification [u64::div_ceil] (a: u64, b: u64) -> (r: u64) requires b != 0 ensures r == (a + b - 1) / b as int;

pub assume_specification [crate::adapter::net::current_timestamp_micros] () -> (now: u64);
pub assume_specification<T> [bool::then_some] (b: bool, t: T) -> (r: Option<T>) ensures r == (if b { Some(t) } else { None });
}
