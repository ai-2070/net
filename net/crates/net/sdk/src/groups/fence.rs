//! The runtime lifecycle fence for group operations that register hosts.
//!
//! BUG_AUDIT_2026_11_14 CGRP-07: group mutations (scale-up, replacement,
//! standby re-placement) registered hosts through the core registry
//! directly, without the readiness check and post-insert shutdown fence
//! that `DaemonRuntime::spawn` applies. After a runtime shutdown they
//! repopulated the drained registry with hosts `DaemonRuntime::deliver`
//! refuses to use; initial construction also raced a shutdown that began
//! after its first readiness check.

use ::net::adapter::net::compute::MemberInfo;

use crate::compute::{DaemonError, DaemonRuntime};
use crate::groups::error::GroupError;

/// Refuse a registering group operation unless the runtime is `Ready`.
pub(crate) fn require_ready(runtime: &DaemonRuntime) -> Result<(), GroupError> {
    if runtime.is_ready_pub() {
        Ok(())
    } else if runtime.is_shutting_down_pub() {
        // Not "not started yet": the same error the post-registration
        // fence reports for this state.
        Err(GroupError::Daemon(DaemonError::ShuttingDown))
    } else {
        Err(GroupError::NotReady)
    }
}

/// After a registering group operation: if the runtime began shutting
/// down meanwhile, unregister the group's members and fail.
///
/// A shutdown drains the whole registry, so nothing a group holds may
/// outlive it. This unregisters every member passed, the group's members
/// from before the operation included, not only what the operation
/// added: those are being drained by the shutdown anyway, so removing
/// them here changes nothing the shutdown would keep.
/// Same ordering argument as `spawn`'s fence: the shutdown marks its
/// state before listing the registry, so an insert it missed is caught
/// here.
pub(crate) fn fence_after_registration(
    runtime: &DaemonRuntime,
    members: &[MemberInfo],
) -> Result<(), GroupError> {
    if !runtime.is_shutting_down_pub() {
        return Ok(());
    }
    let registry = runtime.registry_arc();
    for member in members {
        let _ = registry.unregister(member.origin_hash);
    }
    Err(GroupError::Daemon(DaemonError::ShuttingDown))
}
