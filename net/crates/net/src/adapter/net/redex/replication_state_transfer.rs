//! Leader-side: serving the state of a typed store to replicas that need it.
//!
//! A replica whose store lacks events that retention has trimmed here asks for
//! the state after some event ([`SyncStateRequest`]), and for the log from the
//! next one. The state is written once, off the replication task, and every
//! replica that asks gets that one, a window at a time, for as long as the log
//! still has the event after it. The replica's side is a
//! [`RangePull`](super::replication_range::RangePull) and
//! [`RedexFile::install_state`].

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::time::Instant;

use super::file::RedexFile;
use super::replication::{
    ChannelId, SyncNackError, SyncStatePart, SyncStateRequest, SYNC_STATE_PART_MAX_BYTES,
};
use super::replication_range::RANGE_WINDOW_BYTES;
use super::store_state::StateSnapshot;

/// A snapshot that nobody asked for in this long is let go.
const IDLE: Duration = Duration::from_secs(30);

/// How long the reason for having none is given before it is looked at again.
const FAILED_FOR: Duration = Duration::from_secs(5);

/// The answer to one state request.
pub(super) enum StateOutcome {
    /// What to send, in order.
    Parts(Vec<SyncStatePart>),
    /// Refused, and why.
    Nack(SyncNackError, String),
}

/// The snapshot a leader serves on one channel.
#[derive(Default)]
pub(super) struct ServedState(Arc<Mutex<Served>>);

#[derive(Default)]
enum Served {
    #[default]
    Nothing,
    /// It is being written.
    Coming,
    /// It could not be, at that time.
    Failed(String, Instant),
    /// Here it is, last asked for at that time.
    Ready(StateSnapshot, Instant),
}

impl ServedState {
    /// Answer `request`, which asks about `file`, with at most `max_bytes`.
    pub(super) fn serve(
        &self,
        file: &RedexFile,
        request: &SyncStateRequest,
        max_bytes: u32,
    ) -> StateOutcome {
        use StateOutcome::{Nack, Parts};
        let now = Instant::now();
        let mut served = self.0.lock();
        if let Served::Ready(state, _) = &*served {
            // Retention has caught up with it: a replica that installed it
            // would be stuck again.
            let useful = state
                .through_seq
                .checked_add(1)
                .is_some_and(|n| file.holds_from(n));
            if !useful || state.kind != request.kind {
                *served = Served::Nothing;
            }
        }
        if let (Served::Ready(state, used), Some(wanted)) = (&mut *served, request.snapshot) {
            if state.digest == wanted {
                *used = now;
                return Parts(parts(state, file, request, max_bytes));
            }
        }
        if request.snapshot.is_some() {
            return Nack(SyncNackError::StateGone, String::new());
        }
        match std::mem::take(&mut *served) {
            Served::Ready(state, _) => {
                let parts = parts(&state, file, request, max_bytes);
                *served = Served::Ready(state, now);
                Parts(parts)
            }
            Served::Failed(why, at) if now.saturating_duration_since(at) < FAILED_FOR => {
                Nack(SyncNackError::NoState, why)
            }
            before => {
                if !matches!(before, Served::Coming) {
                    tokio::spawn(write(file.clone(), request.kind, self.0.clone()));
                }
                *served = Served::Coming;
                Nack(SyncNackError::Backpressure, String::new())
            }
        }
    }

    /// Let go of a snapshot that nobody needs any more, or that this node may
    /// not serve any more.
    pub(super) fn tidy(&self, leads: bool) {
        let mut served = self.0.lock();
        if let Served::Ready(_, used) = &*served {
            if !leads || used.elapsed() >= IDLE {
                *served = Served::Nothing;
            }
        }
    }
}

/// Write the snapshot, and say so in `served`.
async fn write(file: RedexFile, kind: u8, served: Arc<Mutex<Served>>) {
    let state = tokio::task::spawn_blocking(move || file.cut_state(kind)).await;
    let now = Instant::now();
    *served.lock() = match state {
        Ok(Ok(state)) => Served::Ready(state, now),
        Ok(Err(why)) => Served::Failed(why.to_string(), now),
        Err(e) => Served::Failed(format!("writing the state failed: {e}"), now),
    };
}

/// The bytes that `request` names, in packets.
fn parts(
    state: &StateSnapshot,
    file: &RedexFile,
    request: &SyncStateRequest,
    max_bytes: u32,
) -> Vec<SyncStatePart> {
    let total_len = state.bytes.len() as u64;
    let len = request.len.min(max_bytes).clamp(1, RANGE_WINDOW_BYTES);
    let start = request.offset.min(total_len);
    let end = start.saturating_add(u64::from(len)).min(total_len);
    let window = state.bytes.slice(start as usize..end as usize);
    let part = |offset, bytes: Bytes| SyncStatePart {
        channel_id: ChannelId::from_name(file.name()),
        request_id: request.request_id,
        through_seq: state.through_seq,
        chain_digest: state.chain_digest,
        total_len,
        digest: state.digest,
        offset,
        reply_end: end,
        bytes,
    };
    (0..window.len())
        .step_by(SYNC_STATE_PART_MAX_BYTES)
        .map(|at| {
            let to = window.len().min(at + SYNC_STATE_PART_MAX_BYTES);
            part(start + at as u64, window.slice(at..to))
        })
        .collect()
}
