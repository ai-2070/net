//! napi binding for exclusive island claims: `NetMesh.claimIslandExclusive`
//! and the [`ExclusiveIsland`] it returns. `@net-mesh/sdk` wraps it in a class
//! with `run`, an `AbortSignal` and typed errors.
//!
//! Errors carry a stable prefix: `island:claim_lost:<reason>` and
//! `island:too_few_voters`.

use ::net::adapter::net::behavior::gang::{
    ClaimLost, ClaimWatch, ExclusiveClaimError, ExclusiveIsland as Claim, LossReason,
};
use napi::bindgen_prelude::*;
use napi::threadsafe_function::ThreadsafeFunctionCallMode;
use napi_derive::napi;
use parking_lot::Mutex;

use crate::gang::{build_match_criteria, IslandCriteria};
use crate::NetMesh;

fn reason_str(reason: LossReason) -> &'static str {
    match reason {
        LossReason::NoMajority => "no_majority",
        LossReason::Refused => "refused",
        LossReason::Shutdown => "shutdown",
        LossReason::Released => "released",
    }
}

fn lost_error(lost: ClaimLost) -> Error {
    Error::from_reason(format!(
        "island:claim_lost:{}: {lost}",
        reason_str(lost.reason)
    ))
}

/// An island that this node holds and no other node does. It renews itself.
///
/// Call `release()` when the work is done. A claim that is garbage collected
/// releases its island as well, at some time or never.
#[napi]
pub struct ExclusiveIsland {
    /// `None` once released.
    claim: Mutex<Option<Claim>>,
    watch: ClaimWatch,
    island: u64,
    token: u64,
}

#[napi]
impl ExclusiveIsland {
    /// The island held.
    #[napi(getter)]
    pub fn island(&self) -> BigInt {
        BigInt::from(self.island)
    }

    /// A number that is higher for every later holder of the island.
    #[napi(getter)]
    pub fn fencing_token(&self) -> BigInt {
        BigInt::from(self.token)
    }

    /// Throws `island:claim_lost:..` unless the island is held right now.
    #[napi]
    pub fn check(&self) -> Result<()> {
        self.watch.check().map_err(lost_error)
    }

    /// Calls `callback` once, with the reason (`no_majority`, `refused`,
    /// `shutdown` or `released`), when the claim is lost or released. It does
    /// not keep the process alive.
    #[napi(ts_args_type = "callback: (reason: string) => void")]
    pub fn on_lost(&self, callback: Function<String, ()>) -> Result<()> {
        let callback = callback
            .build_threadsafe_function::<String>()
            .weak::<true>()
            .build()?;
        let watch = self.watch.clone();
        napi::bindgen_prelude::spawn(async move {
            let lost = watch.lost().await;
            callback.call(
                reason_str(lost.reason).to_owned(),
                ThreadsafeFunctionCallMode::NonBlocking,
            );
        });
        Ok(())
    }

    /// Give the island back. Rejects with `island:claim_lost:..` if the claim
    /// had been lost before, or released.
    #[napi]
    pub async fn release(&self) -> Result<()> {
        let held = self.claim.lock().take();
        match held {
            Some(held) => held.release().await.map_err(lost_error),
            None => self.check(),
        }
    }
}

#[napi]
impl NetMesh {
    /// Match islands and hold the first one that no other node holds. Resolves
    /// to `null` when nothing matched or all of it is taken, and rejects with
    /// `island:too_few_voters` if too few of the island's voters answered.
    ///
    /// A held claim is an outstanding reference to the node: `shutdown()`
    /// rejects until it is released.
    #[napi]
    pub async fn claim_island_exclusive(
        &self,
        criteria: IslandCriteria,
    ) -> Result<Option<ExclusiveIsland>> {
        let node = self.node_arc_clone()?;
        let criteria = build_match_criteria(criteria)?;
        match node.claim_island_exclusive(&criteria).await {
            Ok(claim) => Ok(claim.map(|claim| ExclusiveIsland {
                watch: claim.watch(),
                island: claim.island(),
                token: claim.fencing_token(),
                claim: Mutex::new(Some(claim)),
            })),
            Err(e @ ExclusiveClaimError::TooFewVoters { .. }) => {
                Err(Error::from_reason(format!("island:too_few_voters: {e}")))
            }
            Err(e) => Err(Error::from_reason(format!("gang: {e}"))),
        }
    }
}
