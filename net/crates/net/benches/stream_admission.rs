//! Stream send admission (`RELIABLE_SEND_ADMISSION_DESIGN.md`, slice C1).
//!
//! One `NetSession`, no socket: each iteration is the bookkeeping one stream
//! send pays around its packet build — admission, settlement, the retransmit
//! descriptors a reliable send registers, and the ack that frees them. The
//! packet build, the AEAD seal and the syscall are deliberately absent, so the
//! number is the cost of the admission path itself and nothing hides behind a
//! microsecond of socket time.
//!
//! Axes: 1/4/16 threads on one stream; fire-and-forget versus reliable; one
//! versus eight consecutive positions per admission.
//!
//! Run with:
//!   cargo bench --features net --bench stream_admission -- --save-baseline c0-pre

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use net::adapter::net::{NetSession, PacketFlags, RetransmitDescriptor};
use net_wire::crypto::SessionKeys;
use net_wire::session::TxSendAdmit;
use net_wire::PeerAddr;

const STREAM: u64 = 0xBE11;
/// One byte of credit per admission against the largest window: the byte
/// ledger is exercised and never refuses.
const BYTES: u32 = 1;

fn session(reliable: bool) -> Arc<NetSession> {
    let session = Arc::new(NetSession::new(
        SessionKeys {
            tx_key: [0x42; 32],
            rx_key: [0x24; 32],
            session_id: 0x1234_5678,
            remote_static_pub: [0; 32],
            route_hop_tx_key: [0x51; 32],
            route_hop_rx_key: [0x15; 32],
        },
        PeerAddr::Udp("127.0.0.1:9".parse().unwrap()),
        4,
        false,
    ));
    session.open_stream_full(STREAM, reliable, 1, u32::MAX);
    session
}

fn descriptor(seq: u64, flags: PacketFlags) -> Arc<RetransmitDescriptor> {
    Arc::new(RetransmitDescriptor {
        seq,
        stream_id: STREAM,
        events: vec![Bytes::from_static(b"payload")],
        flags,
        fragment: None,
        header: None,
    })
}

/// One send's bookkeeping, as `MeshNode::send_on_stream` performs it.
fn cycle(session: &Arc<NetSession>, epoch: u64, reliable: bool, positions: u32) {
    let (guard, first) = loop {
        {
            let state = session.try_stream(STREAM).expect("open");
            assert_eq!(state.epoch(), epoch);
            if reliable
                && (!state.with_reliability(|r| r.can_send())
                    || state
                        .with_reliability(|r| r.retransmit_headroom())
                        .is_some_and(|room| room < positions as usize))
            {
                drop(state);
                std::hint::spin_loop();
                continue;
            }
        }
        match session.try_admit_stream_send(
            STREAM,
            session.session_id(),
            epoch,
            BYTES,
            positions,
            reliable,
        ) {
            TxSendAdmit::Admitted {
                guard, first_seq, ..
            } => break (guard, first_seq),
            other => panic!("admission refused: {other:?}"),
        }
    };
    guard.commit();
    if reliable {
        for i in 0..u64::from(positions) {
            let descriptor = descriptor(first + i, PacketFlags::RELIABLE);
            let state = session.try_stream(STREAM).expect("open");
            assert_eq!(state.epoch(), epoch);
            state.with_reliability(|r| r.on_send(descriptor));
        }
        let state = session.try_stream(STREAM).expect("open");
        state.with_reliability(|r| r.on_ack(first + u64::from(positions)));
    }
}

fn bench_admission(c: &mut Criterion) {
    let mut group = c.benchmark_group("stream_admission");
    group.throughput(Throughput::Elements(1));
    group.measurement_time(Duration::from_secs(4));
    for reliable in [false, true] {
        for positions in [1u32, 8] {
            for threads in [1u64, 4, 16] {
                let mode = if reliable { "reliable" } else { "fnf" };
                let id =
                    BenchmarkId::new(format!("{mode}/p{positions}"), format!("{threads}threads"));
                group.bench_function(id, |b| {
                    b.iter_custom(|iters| {
                        let session = session(reliable);
                        let epoch = session.try_stream(STREAM).expect("open").epoch();
                        let per_thread = iters.div_ceil(threads);
                        let start = Instant::now();
                        std::thread::scope(|scope| {
                            for _ in 0..threads {
                                let session = &session;
                                scope.spawn(move || {
                                    for _ in 0..per_thread {
                                        cycle(session, epoch, reliable, positions);
                                    }
                                });
                            }
                        });
                        start.elapsed()
                    })
                });
            }
        }
    }
    group.finish();
}

criterion_group!(benches, bench_admission);
criterion_main!(benches);
