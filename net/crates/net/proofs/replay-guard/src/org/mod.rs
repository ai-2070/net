//! The leaf's modules, by the paths they have there.

use vstd::prelude::*;

/// The value is tied to the real one by an assertion in `window.rs`.
#[verus_verify]
pub const MAX_TOKEN_CLOCK_SKEW_SECS: u64 = 300;
// The real files, for the two id types. Their code is not checked.
#[path = "../../../../leaf/src/org/cert.rs"]
pub mod cert;
#[path = "../../../../leaf/src/org/entity.rs"]
pub mod entity;
#[path = "../../../../leaf/src/org/replay.rs"]
pub mod replay;
#[path = "../../../../leaf/src/org/window.rs"]
pub mod window;
/// The value is tied to the real one like the one above.
pub mod proof {
    use vstd::prelude::*;
    #[verus_verify]
    pub const MAX_ORG_PROOF_TTL_SECS: u64 = 30;
}
