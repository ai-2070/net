//! Fetching blobs from peers: whole ones, several chunks at a time, and
//! single chunks from whichever connected peer has them.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::stream::{self, FuturesUnordered, Stream, StreamExt};

use super::blob_ref::{BlobRef, BLOB_CHUNK_SIZE_BYTES};
use super::error::BlobError;
use super::hex32;
use super::transfer::{is_holder_gave_up, is_length_mismatch, next_transfer_stream_id_to};
use crate::adapter::net::MeshNode;

/// Chunks of one blob fetched at once. A manifest's chunks are at most
/// [`BLOB_CHUNK_SIZE_BYTES`] and a holder that announces more than the
/// manifest says is refused, so the chunks on their way or waiting to be
/// taken hold at most 32 MiB.
pub const MAX_BLOB_CHUNKS_IN_FLIGHT: usize = 8;

/// How many times a chunk is asked for before the fetch fails. Chunks are
/// content-addressed, so a retry is always safe; it rides out a holder that
/// gave up on one stream under backpressure. Only that failure is retried
/// (see [`fetch_chunk_with_retry`]).
const CHUNK_FETCH_ATTEMPTS: u32 = 3;

/// Pause before retrying a chunk whose holder gave up, multiplied by the
/// attempt number. The holder gave up because it was overloaded, so
/// asking again at once would only meet the same full window.
const CHUNK_RETRY_BACKOFF: Duration = Duration::from_millis(250);

/// A chunk's hash, and its length if the reference declares it.
type ListedChunk = ([u8; 32], Option<u64>);

/// Where the chunks of a blob come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlobSource {
    /// The peer with this node id.
    Holder(u64),
    /// Whichever connected peers have them
    /// ([`MeshNode::transfer_fetch_chunk_discovered`]).
    AnyPeer,
}

/// Fetch a whole blob from `source`, verified, up to
/// [`MAX_BLOB_CHUNKS_IN_FLIGHT`] chunks at a time. [`BlobRef::Tree`] is not
/// supported.
///
/// The buffer grows with the chunks that arrive: what the reference says
/// about its size is a claim until then.
pub async fn fetch_blob(
    node: &Arc<MeshNode>,
    source: BlobSource,
    blob_ref: &BlobRef,
) -> Result<Bytes, BlobError> {
    let mut chunks = std::pin::pin!(fetch_blob_chunks(node, source, blob_ref));
    let first = match chunks.next().await {
        Some(first) => first?,
        None => return Ok(Bytes::new()),
    };
    let Some(second) = chunks.next().await else {
        return Ok(first);
    };
    let mut blob = BytesMut::with_capacity(initial_capacity(blob_ref.size()));
    blob.extend_from_slice(&first);
    blob.extend_from_slice(&second?);
    while let Some(chunk) = chunks.next().await {
        blob.extend_from_slice(&chunk?);
    }
    Ok(blob.freeze())
}

/// What is reserved for a blob of several chunks that claims to be `claimed`
/// bytes long.
fn initial_capacity(claimed: u64) -> usize {
    claimed.min(2 * BLOB_CHUNK_SIZE_BYTES) as usize
}

/// [`fetch_blob`], one verified chunk after the other in the blob's order.
/// The chunks behind the next one are already being fetched, so a consumer
/// that is slow to take them has up to [`MAX_BLOB_CHUNKS_IN_FLIGHT`] waiting.
/// The first error ends the stream and the fetches still under way.
pub fn fetch_blob_chunks(
    node: &Arc<MeshNode>,
    source: BlobSource,
    blob_ref: &BlobRef,
) -> impl Stream<Item = Result<Bytes, BlobError>> + Send + 'static {
    // A manifest declares each chunk's length. A `Small` reference's size is
    // not checked anywhere else either.
    let chunks: Result<Vec<ListedChunk>, BlobError> = match blob_ref {
        BlobRef::Small { hash, .. } => Ok(vec![(*hash, None)]),
        BlobRef::Manifest { chunks, .. } => Ok(chunks
            .iter()
            .map(|chunk| (chunk.hash, Some(u64::from(chunk.size))))
            .collect()),
        BlobRef::Tree { .. } => Err(BlobError::Backend(
            "transfer: BlobRef::Tree not supported by a whole-blob fetch".into(),
        )),
    };
    let (chunks, refused) = match chunks {
        Ok(chunks) => (chunks, None),
        Err(e) => (Vec::new(), Some(Err(e))),
    };
    let node = Arc::clone(node);
    let fetch = move |(hash, len)| {
        let node = Arc::clone(&node);
        async move {
            match source {
                BlobSource::Holder(holder) => {
                    fetch_chunk_with_retry(&node, holder, hash, len).await
                }
                BlobSource::AnyPeer => node.transfer_fetch_chunk_discovered_of(hash, len).await,
            }
        }
    };
    // Discovery starts with the peer that served the last chunk, so the
    // first one is fetched alone, to know whom to ask for the others.
    let alone = match source {
        BlobSource::Holder(_) => 0,
        BlobSource::AnyPeer => chunks.len().min(1),
    };
    let mut head = chunks;
    let rest = head.split_off(alone);
    let fetched = stream::iter(refused)
        .chain(stream::iter(head).map(fetch.clone()).buffered(1))
        .chain(
            stream::iter(rest)
                .map(fetch)
                .buffered(MAX_BLOB_CHUNKS_IN_FLIGHT),
        );
    stream::unfold(Some(Box::pin(fetched)), |fetched| async move {
        let mut fetched = fetched?;
        let chunk = fetched.next().await?;
        let more = chunk.is_ok().then_some(fetched);
        Some((chunk, more))
    })
}

/// Fetch one chunk from `holder`, attempting it up to
/// [`CHUNK_FETCH_ATTEMPTS`] times in all, and refusing one that is not
/// `declared_len` long.
///
/// Only a holder that gave up mid-chunk is retried, after a short
/// backoff: it has the chunk and was overloaded. Every other failure
/// fails at once — a `NotFound` or a hash mismatch won't change, and a
/// holder that went silent has already cost one full idle timeout, so
/// waiting out two more would only delay the error.
pub(crate) async fn fetch_chunk_with_retry(
    node: &Arc<MeshNode>,
    holder: u64,
    hash: [u8; 32],
    declared_len: Option<u64>,
) -> Result<Bytes, BlobError> {
    let mut attempt = 1;
    loop {
        let stream_id = next_transfer_stream_id_to(node.node_id(), holder);
        let fetched = node.transfer_fetch_chunk_on(holder, stream_id, hash, declared_len);
        match fetched.await {
            Err(e) if attempt < CHUNK_FETCH_ATTEMPTS && is_holder_gave_up(&e) => {
                tracing::debug!(error = %e, attempt, "blob fetch: holder gave up on a chunk, retrying");
                tokio::time::sleep(CHUNK_RETRY_BACKOFF * attempt).await;
                attempt += 1;
            }
            result => return result,
        }
    }
}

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
///
/// Once every candidate has failed, a holder that gave up mid-chunk is asked
/// again. The error is `NotFound`, unless a peer has the chunk and it is not
/// `declared_len` long.
pub(crate) async fn discover_chunk(
    node: &Arc<MeshNode>,
    candidates: Vec<u64>,
    ask_first_alone: bool,
    hash: [u8; 32],
    declared_len: Option<u64>,
) -> Result<(u64, Bytes), BlobError> {
    let mut candidates = candidates.into_iter();
    let mut width = if ask_first_alone { 1 } else { PROBE_WIDTH };
    let mut probes = FuturesUnordered::new();
    let mut streams: Vec<u64> = Vec::new();
    let mut overloaded = None;
    let mut wrong_length = None;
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
                let result = probe(node, peer, stream_id, hash, declared_len).await;
                (peer, stream_id, result)
            });
        }
        tokio::select! {
            answer = probes.next() => {
                let Some((peer, stream_id, result)) = answer else {
                    break;
                };
                match result {
                    Ok(bytes) => return Ok((peer, bytes)),
                    Err(e) if is_holder_gave_up(&e) => overloaded = Some(peer),
                    Err(e) if is_length_mismatch(&e) => wrong_length = Some(e),
                    Err(_) => {}
                }
                streams.retain(|id| *id != stream_id);
                width = width.max(PROBE_WIDTH);
            }
            _ = tokio::time::sleep(PROBE_PATIENCE), if !arriving => {
                width = (probes.len() + PROBE_WIDTH).min(MAX_PROBES);
            }
        }
    }
    if let Some(peer) = overloaded {
        tokio::time::sleep(CHUNK_RETRY_BACKOFF).await;
        if let Ok(bytes) = fetch_chunk_with_retry(node, peer, hash, declared_len).await {
            return Ok((peer, bytes));
        }
    }
    Err(wrong_length.unwrap_or_else(|| {
        BlobError::NotFound(format!(
            "blob transfer: no connected peer served mesh://{}",
            hex32(&hash)
        ))
    }))
}

/// Ask `peer` for the chunk, and give up on it if it does not answer.
async fn probe(
    node: &Arc<MeshNode>,
    peer: u64,
    stream_id: u64,
    hash: [u8; 32],
    declared_len: Option<u64>,
) -> Result<Bytes, BlobError> {
    let mut fetch =
        std::pin::pin!(node.transfer_fetch_chunk_on(peer, stream_id, hash, declared_len));
    match tokio::time::timeout(PROBE_ANSWER_TIMEOUT, &mut fetch).await {
        Ok(result) => result,
        Err(_) if node.blob_transfer_answered(stream_id) => fetch.await,
        Err(_) => Err(BlobError::NotFound(format!(
            "blob transfer: no answer from peer {peer:#x}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// BLOB-11 and SDK audit 2026-10-11: the size a reference claims is never
    /// reserved before its chunks verify.
    #[test]
    fn a_claimed_size_is_not_reserved() {
        assert_eq!(initial_capacity(1024), 1024);
        assert_eq!(initial_capacity(16 << 30), 8 * 1024 * 1024);
    }
}
