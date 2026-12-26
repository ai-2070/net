// SPDX-License-Identifier: MIT OR Apache-2.0
//! A unary response larger than one packet. The fold hands it to a pump of its
//! own, so that it holds up no other response. How it is cut is
//! [`net_wire::rpc_fragment`]'s business, as for every nRPC frame.
use super::{RpcResponsePayload, RpcStatus, RPC_FRAME_BODY_OFFSET};
use bytes::Bytes;
use std::sync::Arc;

/// The native sender owns this logical response until delivery stops. Keeping
/// the token in the server fold makes CANCEL effective after the handler.
pub(crate) struct Transfer {
    pub from_node: u64,
    pub session_id: u64,
    pub caller_origin: u64,
    pub call_id: u64,
    pub deadline_ns: u64,
    pub cancellation: super::RpcCancellationToken,
    pub response: RpcResponsePayload,
}

pub(crate) type Emitter =
    Arc<dyn Fn(Transfer) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

pub(crate) fn needs_transfer(response: &RpcResponsePayload) -> bool {
    response.encoded_len() + RPC_FRAME_BODY_OFFSET > net_wire::protocol::MAX_EVENT_SIZE
}

/// One monotonic deadline covers encoding and every send. The absolute request
/// deadline can shorten, never extend, the server's transfer ceiling.
pub(crate) fn transfer_deadline(deadline_ns: u64) -> tokio::time::Instant {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    let ceiling = TRANSFER_CEILING;
    let remaining = if deadline_ns == 0 {
        ceiling
    } else {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Duration::from_nanos(deadline_ns)
            .saturating_sub(now)
            .min(ceiling)
    };
    tokio::time::Instant::now() + remaining
}

/// 4 MiB at about 300 kbit/s.
pub(crate) const TRANSFER_CEILING: std::time::Duration = std::time::Duration::from_secs(120);

pub(crate) fn error(message: &str) -> RpcResponsePayload {
    RpcResponsePayload {
        status: RpcStatus::Internal,
        headers: vec![(super::HEADER_NRPC_HANDLER_RAN.into(), b"1".to_vec())],
        body: Bytes::from(format!(
            "large RPC response: {message}; handler may have completed; do not automatically retry"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transfer_deadline_caps_missing_or_far_future_deadlines_and_preserves_expiry() {
        use std::time::Duration;
        for deadline in [0, u64::MAX] {
            let before = tokio::time::Instant::now();
            let end = transfer_deadline(deadline);
            assert!(end >= before + TRANSFER_CEILING - Duration::from_secs(1));
            assert!(end <= tokio::time::Instant::now() + TRANSFER_CEILING);
        }
        assert!(transfer_deadline(1) <= tokio::time::Instant::now());
    }
}
