//! What small datagrams cost: a blob transfer, and a reliable stream of small
//! events or of large ones that have to be cut, between two nodes on loopback,
//! with datagrams of at most so many bytes.
//!
//! ```text
//! cargo build --release --features net,dataforts --example packet_size
//! /usr/bin/time -l target/release/examples/packet_size blob 1232 1024
//! /usr/bin/time -l target/release/examples/packet_size events 8210 256
//! /usr/bin/time -l target/release/examples/packet_size large 1232 512
//! ```
//!
//! The last argument is how many MiB go over. The processor time is for both nodes.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use net::adapter::net::behavior::capability::{CapabilityFilter, CapabilitySet};
use net::adapter::net::dataforts::blob::{BlobAdapter, BlobRef, MeshBlobAdapter};
use net::adapter::net::redex::Redex;
use net::adapter::net::{
    EntityKeypair, MeshNode, MeshNodeConfig, Reliability, SocketBufferConfig, StreamConfig,
    EVENT_PIECES_CAPABILITY_TAG,
};

const CHUNK: usize = 4 << 20;
const SMALL: usize = 200;
const LARGE: usize = 8_000;
const STREAM: u64 = 0x4000_0000_0000_0001;

type Error = Box<dyn std::error::Error + Send + Sync>;

async fn node(datagram: usize) -> Result<Arc<MeshNode>, Error> {
    let mut config = MeshNodeConfig::new("127.0.0.1:0".parse()?, [7; 32])
        .with_heartbeat_interval(Duration::from_millis(500))
        .with_max_datagram_bytes(datagram)
        .with_find_datagram_size(false);
    config.socket_buffers = SocketBufferConfig {
        send_buffer_size: 4 << 20,
        recv_buffer_size: 4 << 20,
    };
    Ok(Arc::new(
        MeshNode::new(EntityKeypair::generate(), config).await?,
    ))
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [what, datagram, mib] = &args[..] else {
        return Err("packet_size blob|events|large <datagram bytes> <MiB>".into());
    };
    let total = mib.parse::<usize>()? << 20;
    let (a, b) = (
        node(datagram.parse()?).await?,
        node(datagram.parse()?).await?,
    );
    let (accepting, b_id) = (a.clone(), b.node_id());
    let accept = tokio::spawn(async move { accepting.accept(b_id).await });
    b.connect(a.local_addr(), a.public_key(), a.node_id())
        .await?;
    accept.await??;
    a.start();
    b.start();
    // Events are cut for a peer that has said that it puts them together.
    let cuts = CapabilityFilter::new().require_tag(EVENT_PIECES_CAPABILITY_TAG);
    b.announce_capabilities(CapabilitySet::new()).await?;
    while !a.find_nodes_by_filter(&cuts).contains(&b_id) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    let start = match what.as_str() {
        "blob" => {
            let store = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
            a.serve_blob_transfer(store.clone());
            b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));
            let bytes: Vec<u8> = (0..CHUNK).map(|i| (i % 251) as u8).collect();
            let hash: [u8; 32] = blake3::hash(&bytes).into();
            let blob = BlobRef::small("mesh://size", hash, CHUNK as u64);
            store.store(&blob, &bytes).await?;
            let start = Instant::now();
            for _ in 0..total / CHUNK {
                b.transfer_fetch_chunk(a.node_id(), hash).await?;
            }
            start
        }
        "events" | "large" => {
            let size = if what == "large" { LARGE } else { SMALL };
            let inbox = b
                .open_stream_inbox(STREAM, 1 << 20)
                .ok_or("the stream is in use")?;
            let config = StreamConfig::new().with_reliability(Reliability::Reliable);
            let stream = a.open_stream(b_id, STREAM, config)?;
            let events = vec![Bytes::from(vec![5; size]); 6_400_usize.div_ceil(size)];
            let calls = total / (size * events.len());
            let mut left = calls * events.len();
            let start = Instant::now();
            let sender = tokio::spawn(async move {
                for _ in 0..calls {
                    a.send_with_retry(&stream, &events, 50).await?;
                }
                Ok::<_, Error>(a)
            });
            while left > 0 {
                match inbox.try_recv() {
                    Some(_) => left -= 1,
                    None => tokio::time::sleep(Duration::from_micros(200)).await,
                }
                if start.elapsed() > Duration::from_secs(120) {
                    return Err(format!("{left} events never came").into());
                }
            }
            sender.await??;
            start
        }
        other => return Err(format!("no {other}").into()),
    };
    let took = start.elapsed();
    println!(
        "{what}, datagrams up to {datagram}: {:.0} MB/s",
        total as f64 / 1e6 / took.as_secs_f64()
    );
    Ok(())
}
