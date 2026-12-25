//! Fetching chunks from peers: from whichever connected peer has one.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};

use super::error::BlobError;
use super::transfer::next_transfer_stream_id_to;
use crate::adapter::net::MeshNode;

/// Peers asked for a chunk at once while nobody is known to have it. More
/// would find a holder sooner and have more of them send the same chunk.
const PROBE_WIDTH: usize = 4;

/// When no peer asked has said that it has the chunk for this long, more are
/// asked. A peer without it says so within a round trip, so one that is
/// silent for longer may never answer.
const PROBE_PATIENCE: Duration = Duration::from_millis(500);

/// The most peers waited for at once, silent ones included.
const MAX_PROBES: usize = 32;

/// How long a peer has to say whether it has the chunk. Once it has begun
/// to send, only the transfer's own idle limit ends it.
const PROBE_ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

/// Fetch the chunk `hash` from the first of `candidates` to deliver it, and
/// say which that was. With `ask_first_alone`, the first is asked before the
/// others are: it had the last chunk, and most likely has this one.
pub(crate) async fn discover_chunk(
    node: &Arc<MeshNode>,
    candidates: Vec<u64>,
    ask_first_alone: bool,
    hash: [u8; 32],
) -> Option<(u64, Bytes)> {
    let mut candidates = candidates.into_iter();
    let mut width = if ask_first_alone { 1 } else { PROBE_WIDTH };
    let mut probes = FuturesUnordered::new();
    let mut streams: Vec<u64> = Vec::new();
    loop {
        // While a holder is sending, asking others would only have them send
        // the same bytes.
        let arriving = streams.iter().any(|id| node.blob_transfer_answered(*id));
        while !arriving && probes.len() < width {
            let Some(peer) = candidates.next() else {
                break;
            };
            let stream_id = next_transfer_stream_id_to(node.node_id(), peer);
            streams.push(stream_id);
            probes.push(async move {
                let result = probe(node, peer, stream_id, hash).await;
                (peer, stream_id, result)
            });
        }
        tokio::select! {
            answer = probes.next() => {
                let (peer, stream_id, result) = answer?;
                if let Ok(bytes) = result {
                    return Some((peer, bytes));
                }
                streams.retain(|id| *id != stream_id);
                width = width.max(PROBE_WIDTH);
            }
            _ = tokio::time::sleep(PROBE_PATIENCE), if !arriving => {
                width = (probes.len() + PROBE_WIDTH).min(MAX_PROBES);
            }
        }
    }
}

/// Ask `peer` for the chunk, and give up on it if it does not answer.
async fn probe(
    node: &Arc<MeshNode>,
    peer: u64,
    stream_id: u64,
    hash: [u8; 32],
) -> Result<Bytes, BlobError> {
    let mut fetch = std::pin::pin!(node.transfer_fetch_chunk_on(peer, stream_id, hash));
    match tokio::time::timeout(PROBE_ANSWER_TIMEOUT, &mut fetch).await {
        Ok(result) => result,
        Err(_) if node.blob_transfer_answered(stream_id) => fetch.await,
        Err(_) => Err(BlobError::NotFound(format!(
            "blob transfer: no answer from peer {peer:#x}"
        ))),
    }
}
