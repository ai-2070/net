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
    } else {
        Err(GroupError::NotReady)
    }
}

/// After a registering group operation: if the runtime began shutting
/// down meanwhile, unregister the group's members and fail.
///
/// A shutdown drains the whole registry, so nothing a group holds may
/// outlive it. Every group member still registered at this point was
/// put there by the group, or is about to be drained by the shutdown
/// anyway, so removing them all undoes exactly what the operation added.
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
