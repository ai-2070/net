// The real file, for `EntityId`. Its code is not checked.
#[path = "../../../../../../src/adapter/net/identity/entity.rs"]
mod entity;
pub use entity::{EntityError, EntityId};
/// `org.rs` names it. Nothing proved is about it.
pub const MAX_TOKEN_CLOCK_SKEW_SECS: u64 = 300;
