//! Session lookup for an inbound frame without a routing header: the work the
//! receive task does per packet before it can authenticate anything.
//!
//! One node with N peers, no traffic. Three frames:
//!
//! - `direct`: from a direct peer's own address (found by source address);
//! - `routed`: from a peer attached through a routed handshake, as every
//!   keep-attached redial attaches. It owns no address, so it is found by
//!   session id;
//! - `unknown`: naming a session nobody holds. Any sender can produce these,
//!   so this one must not grow with N.
//!
//! `routed` and `unknown` used to scan every peer (5.5 us and 10.9 us at 1,000
//! peers, against 180 ns and 44 ns through the index). What growth `routed`
//! and `direct` still show is cache misses over a larger working set.
//!
//! Run with:
//!   cargo bench --features net,fixtures --bench direct_frame_resolve

use std::net::SocketAddr;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SessionKeys};

const PEERS: [u32; 4] = [10, 100, 1_000, 5_000];

/// A step through the peers that is coprime to every count above, so
/// consecutive lookups touch unrelated entries.
const STRIDE: usize = 7_919;

fn keys(session_id: u64) -> SessionKeys {
    SessionKeys {
        tx_key: [0x42; 32],
        rx_key: [0x24; 32],
        session_id,
        remote_static_pub: [0; 32],
        route_hop_tx_key: [0x51; 32],
        route_hop_rx_key: [0x15; 32],
    }
}

/// Spread over the id space, as derived session ids are.
fn session_id(i: u32) -> u64 {
    (u64::from(i) + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

fn addr(i: u32) -> SocketAddr {
    let [_, _, hi, lo] = i.to_be_bytes();
    SocketAddr::from(([10, 1, hi, lo], 9_000))
}

/// A node holding `n` peers, and the frame each would send.
fn node_with(
    rt: &tokio::runtime::Runtime,
    n: u32,
    routed: bool,
) -> (MeshNode, Vec<(SocketAddr, u64)>) {
    let mut config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x2A; 32]);
    // Every session preallocates its packet pool, which this never uses.
    config.packet_pool_size = 1;
    let node = rt
        .block_on(MeshNode::new(EntityKeypair::generate(), config))
        .expect("MeshNode::new");
    let frames = (0..n)
        .map(|i| {
            let frame = (addr(i), session_id(i));
            node.test_install_neighbour(0x1_0000 + u64::from(i), frame.0, keys(frame.1), routed);
            frame
        })
        .collect();
    (node, frames)
}

fn bench_resolve(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let mut group = c.benchmark_group("direct_frame_resolve");
    for n in PEERS {
        for (name, routed) in [("direct", false), ("routed", true)] {
            let (node, frames) = node_with(&rt, n, routed);
            let resolve = node.test_direct_frame_resolver();
            assert!(frames.iter().all(|&(from, id)| resolve(from, id).is_some()));
            let mut at = 0;
            group.bench_function(BenchmarkId::new(name, n), |b| {
                b.iter(|| {
                    at = (at + STRIDE) % frames.len();
                    let (from, id) = frames[at];
                    std::hint::black_box(resolve(from, id))
                })
            });

            if routed {
                // Session ids from past the installed range.
                let mut i = n;
                assert!(resolve(frames[0].0, session_id(n)).is_none());
                group.bench_function(BenchmarkId::new("unknown", n), |b| {
                    b.iter(|| {
                        i = i.wrapping_add(1).max(n);
                        std::hint::black_box(resolve(frames[0].0, session_id(i)))
                    })
                });
            }
        }
    }
    group.finish();
}

criterion_group!(benches, bench_resolve);
criterion_main!(benches);
