//! PyO3 binding for exclusive island claims:
//! ``NetMesh.claim_island_exclusive`` and the [`ExclusiveIsland`] it returns.
//! ``net_sdk`` wraps it in a class with an asyncio ``run`` and a warning for a
//! claim that was forgotten.

use std::sync::Arc;
use std::time::Duration;

use ::net::adapter::net::behavior::gang::{
    ClaimLost as Lost, ClaimWatch, ExclusiveClaimError, ExclusiveIsland as Claim, LossReason,
};
use parking_lot::Mutex;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

use crate::runtime_guard::GuardedRuntime;

pyo3::create_exception!(
    _net,
    ClaimLostError,
    PyRuntimeError,
    "An exclusive claim was lost: work on the island has to stop now. `island` \
     is its id, and `reason` is 'no_majority', 'refused', 'shutdown' or \
     'released'."
);

pyo3::create_exception!(
    _net,
    TooFewVotersError,
    PyRuntimeError,
    "Too few of an island's voters answered to say whether it is taken. A voter \
     that has just started answers nobody for 30 seconds."
);

fn lost_error(py: Python<'_>, lost: Lost) -> PyErr {
    let reason = match lost.reason {
        LossReason::NoMajority => "no_majority",
        LossReason::Refused => "refused",
        LossReason::Shutdown => "shutdown",
        LossReason::Released => "released",
    };
    let error = ClaimLostError::new_err(lost.to_string());
    let value = error.value(py);
    match value
        .setattr("island", lost.island)
        .and_then(|()| value.setattr("reason", reason))
    {
        Ok(()) => error,
        Err(e) => e,
    }
}

/// The error of a claim that did not come about.
pub(crate) fn claim_error(e: ExclusiveClaimError) -> PyErr {
    match e {
        ExclusiveClaimError::TooFewVoters { .. } => TooFewVotersError::new_err(e.to_string()),
        e => PyRuntimeError::new_err(format!("gang: {e}")),
    }
}

/// An island that this node holds and no other node does. It renews itself.
///
/// Use it as a context manager, or call ``release()`` when the work is done.
/// Ask ``check()`` between the steps of the work, or have a thread in
/// ``wait_lost()``: Python cannot stop a thread from outside.
#[pyclass]
pub struct ExclusiveIsland {
    /// `None` once released.
    claim: Mutex<Option<Claim>>,
    watch: ClaimWatch,
    island: u64,
    token: u64,
    /// The runtime that renews the claim lives at least as long.
    runtime: Arc<GuardedRuntime>,
}

impl ExclusiveIsland {
    pub(crate) fn new(claim: Claim, runtime: Arc<GuardedRuntime>) -> Self {
        Self {
            watch: claim.watch(),
            island: claim.island(),
            token: claim.fencing_token(),
            claim: Mutex::new(Some(claim)),
            runtime,
        }
    }
}

#[pymethods]
impl ExclusiveIsland {
    /// The island held.
    #[getter]
    fn island(&self) -> u64 {
        self.island
    }

    /// A number that is higher for every later holder of the island.
    #[getter]
    fn fencing_token(&self) -> u64 {
        self.token
    }

    /// Raise ``ClaimLostError`` unless the island is held right now.
    fn check(&self, py: Python<'_>) -> PyResult<()> {
        self.watch.check().map_err(|lost| lost_error(py, lost))
    }

    /// Wait until the claim is lost or released, for ``timeout`` seconds at
    /// most. ``True`` if it was, ``False`` if the island is still held.
    ///
    /// The GIL is released while waiting, and ``KeyboardInterrupt`` is
    /// answered.
    #[pyo3(signature = (timeout=None))]
    fn wait_lost(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        const SLICE: Duration = Duration::from_millis(200);
        let mut left = timeout
            .map(Duration::try_from_secs_f64)
            .transpose()
            .map_err(|e| PyValueError::new_err(format!("timeout: {e}")))?;
        loop {
            let slice = left.map_or(SLICE, |left| left.min(SLICE));
            let watch = self.watch.clone();
            let lost = py.detach(|| {
                self.runtime.block_on(async {
                    let _ = tokio::time::timeout(slice, watch.lost()).await;
                });
                watch.check().is_err()
            });
            if lost {
                return Ok(true);
            }
            if let Some(left) = &mut left {
                *left = left.saturating_sub(slice);
                if left.is_zero() {
                    return Ok(false);
                }
            }
            py.check_signals()?;
        }
    }

    /// Give the island back. Raises ``ClaimLostError`` if the claim had been lost
    /// before, or released.
    fn release(&self, py: Python<'_>) -> PyResult<()> {
        // The lock is not held while the GIL is given up.
        let held = self.claim.lock().take();
        match held {
            Some(held) => py
                .detach(|| self.runtime.block_on(held.release()))
                .map_err(|lost| lost_error(py, lost)),
            None => self.check(py),
        }
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Releases the claim. If it had been lost, the block raises ``ClaimLostError``,
    /// unless it raises something else already.
    #[pyo3(signature = (exc_type=None, _exc_value=None, _traceback=None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc_value: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        if self.claim.lock().is_some() {
            let released = self.release(py);
            if exc_type.is_none() {
                released?;
            }
        }
        Ok(false)
    }

    fn __repr__(&self) -> String {
        format!(
            "ExclusiveIsland(island={:#x}, held={})",
            self.island,
            self.watch.check().is_ok()
        )
    }
}
