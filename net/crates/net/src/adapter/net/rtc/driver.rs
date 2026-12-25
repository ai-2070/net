//! The RTC driver: one task, one socket, every `str0m::Rtc`.
//!
//! Lifted from S0b's loop, which ran ~1 000 sessions against a real
//! headless Chromium in both ICE roles. The invariants it validated,
//! restated as this module's rules:
//!
//! 1. **Nothing outside this task ever touches an `Rtc`.** There is no
//!    lock around one, because there is no second toucher.
//! 2. **Single mutation, then a complete drain.** Every
//!    `handle_input` / `sdp_api` mutation is followed by
//!    [`Session::drain`] to `Output::Timeout` before the next one.
//! 3. **One `Channel::write` per drain.** str0m's contract; it is also
//!    why RTC packets are never batched in the scheduler drain.
//! 4. **Retain and retry.** A packet `write` refuses with `Ok(false)`
//!    is kept by the driver and re-offered. S0b's first version
//!    dropped it: the queue then never backs up, admission never
//!    refuses, and the loss is invisible — one run silently lost
//!    19 476 packets while reporting one refusal.
//! 5. **The driver never blocks.** A blocked driver stalls every
//!    peer's `poll_output`, so when the ingress input is full the
//!    driver holds what a reliable channel delivered and goes on. A
//!    session that is holding enough gets no more datagrams, which its
//!    peer's SCTP then sends again: see [`Ingress`].
//! 6. **`ConnectionReset` is swallowed and counted.** On Windows an
//!    ICMP port-unreachable from a peer that went away fails the
//!    *next* `recv_from` with `WSAECONNRESET`; treating it as fatal
//!    kills every session on the socket.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};

use str0m::change::{SdpAnswer, SdpOffer, SdpPendingOffer};
use str0m::channel::{ChannelConfig, ChannelId, Reliability};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, IceConnectionState, Input, Output, Rtc};

use super::config::RtcConfig;
use super::stats::RtcStats;
use super::stun;
use super::transport::RtcTransport;
use super::RtcPeerId;

/// Longest the driver parks in `recv_from` before servicing signals
/// and timeouts. S0b's value, long enough to not spin. A submit into
/// an empty queue ends the wait early, so outbound packets do not
/// wait it out.
const MAX_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// How long a session whose ICE path is lost may take to get it back. A
/// browser that closed or lost its network says nothing, and ICE reports it
/// well before the 90 s sweep of silent peers; but a path can also return,
/// so the report alone does not close the session.
const ICE_LOST_GRACE: Duration = Duration::from_secs(15);

/// Maximum datagram the RTC socket reads.
const RECV_BUF: usize = 2048;

/// Longest the **STUN-only** socket parks in `recv_from` before
/// re-checking the shutdown flag.
///
/// Two orders of magnitude slacker than [`MAX_POLL_INTERVAL`]
/// because it paces nothing: that socket has no queues to pump and
/// no session timers to fire, so this only bounds how long a
/// signal-only [`RtcDriverHandle::shutdown`] leaves the port bound.
/// A joining shutdown waits for the task's own exit, which is at
/// most one interval away.
const STUN_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Longest a joining shutdown waits for a task to exit on its own
/// before aborting it — and, for a caller that does not own the
/// join, longest it parks before re-checking whether the handle
/// came back to it.
///
/// The same number for both because it is the same fact: how long
/// this driver is prepared to wait for a socket to be released. It
/// is not a deadline on the release, which is recorded and
/// permanent; it bounds how long a caller blocks before escalating.
const TASK_JOIN_TIMEOUT: Duration = Duration::from_secs(2);

/// **Bounded service policy** (R6): the most `Channel::write`s one
/// peer may take in one outer turn of the driver loop.
///
/// The earlier claim — "one write per peer per iteration" — was not
/// what the code did: `pump_peer` looped until the peer's queue was
/// empty, its write refused, or its channel closed, so a
/// continuously-replenished producer could hold the phase and delay
/// every other peer's writes, the timer pass and the socket read.
/// str0m's mutate-then-drain ordering is preserved inside the
/// quantum: each write is still followed by a complete drain, and the
/// quantum only decides when the driver moves on.
const WRITE_QUANTUM_PER_TURN: usize = 8;

/// Same idea for signalling: a drain-until-empty loop over a channel
/// somebody else is filling is not a bound.
const SIGNAL_QUANTUM_PER_TURN: usize = 16;

/// How many datagrams one turn reads. The socket serves every session, so
/// one per turn made each of them wait for a whole turn; the bound is what
/// lets signals, timers and writes in.
const READ_QUANTUM_PER_TURN: usize = 64;

/// How much one session may hold for the node's input before the driver
/// stops reading its datagrams ([`Ingress`]).
const HELD_PACKETS: usize = 64;
/// The same bound in bytes.
const HELD_BYTES: usize = 256 * 1024;

/// One RTC socket and the address it is advertised as — the value a
/// session's host candidate carries and the destination every
/// datagram arriving on it is stamped with.
#[derive(Debug)]
struct RtcSocket {
    socket: UdpSocket,
    advertised: SocketAddr,
}

/// The RTC sockets a driver owns: the primary one, and on a
/// dual-stack anchor a second, IPv6 one (`RtcConfig::bind_addr_v6`).
///
/// **One family per socket** is what makes routing trivial: a
/// datagram leaves through the socket of its destination's family,
/// and one arriving is stamped with its own socket's advertised
/// address, which is the local candidate str0m matches it against.
/// Sessions, queues and stats are shared; only the wire is split.
#[derive(Debug)]
struct RtcSockets {
    primary: RtcSocket,
    v6: Option<RtcSocket>,
}

impl RtcSockets {
    /// The socket a datagram to `destination` leaves through: the
    /// IPv6 socket for an IPv6 destination when there is one, the
    /// primary otherwise. A single-socket driver always answers the
    /// primary, which is its behaviour before this type existed.
    fn for_destination(&self, destination: SocketAddr) -> &RtcSocket {
        match &self.v6 {
            Some(v6) if destination.is_ipv6() => v6,
            _ => &self.primary,
        }
    }

    /// Every advertised address, primary first: one host candidate
    /// per family.
    fn advertised(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        std::iter::once(self.primary.advertised).chain(self.v6.as_ref().map(|s| s.advertised))
    }

    /// Read a datagram that is already there. The socket that `last` did not
    /// come from is asked first, so neither keeps the other waiting.
    fn try_recv_from<'a>(
        &'a self,
        buf: &mut [u8],
        last: &'a RtcSocket,
    ) -> (std::io::Result<(usize, SocketAddr)>, &'a RtcSocket) {
        let other = match &self.v6 {
            Some(v6) if std::ptr::eq(last, v6) => Some(&self.primary),
            v6 => v6.as_ref(),
        };
        if let Some(other) = other {
            match other.socket.try_recv_from(buf) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                read => return (read, other),
            }
        }
        (last.socket.try_recv_from(buf), last)
    }

    /// Wait for a datagram on either socket, then read it.
    ///
    /// Readiness, then a non-blocking read, rather than two
    /// concurrent `recv_from`s: those would both need the one buffer.
    /// A readiness that turns out spurious surfaces as `WouldBlock`,
    /// which the loop already treats as "nothing this turn".
    async fn recv_from(
        &self,
        buf: &mut [u8],
    ) -> (std::io::Result<(usize, SocketAddr)>, &RtcSocket) {
        let Some(v6) = &self.v6 else {
            return (self.primary.socket.recv_from(buf).await, &self.primary);
        };
        let ready = tokio::select! {
            r = self.primary.socket.readable() => r.map(|()| &self.primary),
            r = v6.socket.readable() => r.map(|()| v6),
        };
        match ready {
            Ok(arrived) => (arrived.socket.try_recv_from(buf), arrived),
            Err(e) => (Err(e), &self.primary),
        }
    }
}

/// Bind the IPv6 RTC socket with `IPV6_V6ONLY` **set explicitly**.
///
/// Without it, a Linux `[::]:P` bind is dual-stack and collides with
/// the primary socket's `0.0.0.0:P`; with it left to the platform,
/// Windows and Linux disagree. Set, the socket carries IPv6 and only
/// IPv6, whatever the host's default.
fn bind_v6_only(addr: SocketAddr) -> std::io::Result<UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV6,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_only_v6(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    UdpSocket::from_std(socket.into())
}

/// One signalling instruction for the driver.
///
/// Stage 3 has no signalling subprotocol — `0x0D02` is Stage 4's — so
/// these are delivered in-process by the loopback harness. The shapes
/// are the ones a real signalling path would carry.
#[derive(Debug)]
pub enum RtcSignal {
    /// Create a session, add the DataChannel, and produce an offer.
    CreateOffer {
        /// Offer SDP and the handle the channel will open under.
        reply: oneshot::Sender<Result<(RtcPeerId, String), String>>,
    },
    /// Create a session from a remote offer and produce an answer.
    AcceptOffer {
        /// The remote offer's SDP.
        offer_sdp: String,
        /// Answer SDP and the handle the channel will open under.
        reply: oneshot::Sender<Result<(RtcPeerId, String), String>>,
    },
    /// Apply the answer to a pending offer.
    AcceptAnswer {
        /// Which session.
        peer: RtcPeerId,
        /// The remote answer's SDP.
        answer_sdp: String,
        /// Completion.
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Add a remote ICE candidate.
    RemoteCandidate {
        /// Which session.
        peer: RtcPeerId,
        /// Candidate in SDP form.
        candidate: String,
        /// Completion.
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Stage 4b: report the pair ICE actually selected.
    SelectedPair {
        /// Which session.
        peer: RtcPeerId,
        /// `(local, remote, how the remote address was learned)`.
        reply: oneshot::Sender<Option<(std::net::SocketAddr, std::net::SocketAddr, &'static str)>>,
    },
    /// Wait until the DataChannel is open (or the deadline passes).
    AwaitOpen {
        /// Which session.
        peer: RtcPeerId,
        /// Completion; `Err` on timeout or close.
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Close a session; the remainder of its queue is discarded and
    /// counted.
    Close {
        /// Which session.
        peer: RtcPeerId,
    },
}

/// Test-only fault injection on the driver.
///
/// Every hook here exists because the property it exercises cannot
/// be produced on demand from outside: a paused drain, a
/// `Channel::write` that refuses after a passing precheck, DataChannel
/// loss with `maxRetransmits: 0`, and an ICMP-induced
/// `ConnectionReset` are all environmental. They are
/// `cfg(any(test, feature = "fixtures"))`, so no production build can
/// reach them.
#[cfg(any(test, feature = "fixtures"))]
#[derive(Debug, Default)]
pub struct RtcTestHooks {
    /// Stop the outbound pump without closing anything: queued
    /// packets stay queued and the advisory reading goes stale,
    /// which is exactly the state the reserved-bytes bound has to
    /// hold on its own.
    pause_pump: AtomicBool,
    /// Treat every `Channel::write` as `Ok(false)` — a
    /// post-acceptance refusal after a passing precheck. Exercises
    /// retain-and-retry without needing a saturated peer.
    force_write_false: AtomicBool,
    /// Drop one in N inbound DataChannel messages (0 = no loss).
    /// With `maxRetransmits: 0` there is no SCTP recovery, so this
    /// is what makes `reliability.rs` the only recovery mechanism.
    ingress_drop_one_in: std::sync::atomic::AtomicU64,
    /// How often a turn did something for one session, or asked whether it
    /// had to.
    session_visits: std::sync::atomic::AtomicU64,
    /// Counter for the loss injector.
    ingress_seen: std::sync::atomic::AtomicU64,
    /// Drop the Nth inbound DataChannel message, counting from the
    /// moment it is armed (0 = disabled).
    ///
    /// Deterministic where [`Self::ingress_drop_one_in`] is
    /// periodic, and per-PACKET where
    /// [`Self::raw_egress_drop_at`] is per-datagram. That last
    /// difference is the one that matters for a fragment group: one
    /// 8 KiB Net packet is carried by ~7 DTLS datagrams, so the raw
    /// egress injector cannot name a PACKET at all — arming it at 3
    /// loses a chunk of the first piece, not the third piece. This
    /// drops a whole `Event::ChannelData`, which is exactly one Net
    /// packet, so "the third piece" is a thing a witness can say.
    ingress_drop_at: std::sync::atomic::AtomicU64,
    /// Inbound messages seen since [`Self::ingress_drop_at`] was
    /// armed, so a receipt can state that the drop happened rather
    /// than that it was requested.
    ingress_seen_since_arm: std::sync::atomic::AtomicU64,
    /// Drop the inbound Net packet whose header carries a given
    /// `fragment_offset`, stored as **offset + 1** so that `0` is
    /// "disabled" and the struct keeps its derived `Default`. Offset
    /// 0 is a legitimate target — it is the group's head — so it
    /// cannot double as the sentinel.
    ///
    /// # Why this exists beside `ingress_drop_at`
    ///
    /// `ingress_drop_at` names an ARRIVAL ORDINAL, and an ordinal is
    /// only the piece a witness means if nothing else arrives in
    /// between. Credit grants, ACKs and the peer's own traffic share
    /// this channel, so "the third inbound message" is the third
    /// fragment on one machine and something else on another. That
    /// is not a flake to retry: the instrument was naming a position
    /// in a sequence it does not control.
    ///
    /// `a_lost_middle_fragment_is_retransmitted_and_the_payload_arrives_once`
    /// passed on Windows and failed on the Linux runner with "held 0
    /// bytes", which its own message reads as the HEAD having been
    /// lost — the ordinal had selected a different packet. This
    /// injector names the piece by its own identity instead, so the
    /// witness drops the middle fragment on every machine.
    ingress_drop_frag_offset: std::sync::atomic::AtomicU32,
    /// Fragments the offset-targeted injector actually dropped,
    /// counted since it was armed.
    ingress_frag_dropped: std::sync::atomic::AtomicU64,
    /// Drop the inbound Net packet carrying this exact stream
    /// sequence, stored as **sequence + 1** so `0` is "disabled"
    /// (sequence 0 is a legitimate target — it is where a stream
    /// starts — so it cannot double as the sentinel). Paired with
    /// [`Self::ingress_drop_seq_stream`], which names the stream it
    /// belongs to.
    ///
    /// # Why this exists beside the other two
    ///
    /// Same reason as [`Self::ingress_drop_frag_offset`], one layer
    /// up: a mode-boundary witness means "the reliable packet the
    /// producer stated its boundary on", which is a SEQUENCE, not an
    /// arrival ordinal. Credit grants, ACKs and the peer's own
    /// traffic share the channel, so an ordinal names that packet on
    /// one machine and a grant on another. This names it by its own
    /// identity.
    ///
    /// **Fires exactly once, then disarms**, for the same reason:
    /// a retransmission carries the same sequence, and an injector
    /// that stayed armed would eat the recovery the witness is
    /// about.
    ingress_drop_seq: std::sync::atomic::AtomicU64,
    /// The stream id [`Self::ingress_drop_seq`] applies to.
    ingress_drop_seq_stream: std::sync::atomic::AtomicU64,
    /// Packets the sequence-targeted injector actually dropped,
    /// counted since it was armed.
    ingress_seq_dropped: std::sync::atomic::AtomicU64,
    /// Drop the Nth RAW outbound datagram carrying DTLS
    /// application data — i.e. below SCTP (0 = disabled).
    ///
    /// # Why this exists beside `ingress_drop_one_in`
    ///
    /// The two injectors lose a packet at **different layers**, and
    /// only one of them can say anything about SCTP.
    ///
    /// `ingress_drop_one_in` discards an `Event::ChannelData` —
    /// SCTP has already delivered it, so the loss is above SCTP and
    /// is terminal no matter how the DataChannel was negotiated.
    /// That is what makes it the right tool for "`reliability.rs`
    /// is the only recovery mechanism".
    ///
    /// This one discards the datagram on the socket, before the
    /// peer's SCTP ever sees the chunk. A reliable channel
    /// retransmits it; a `{ordered: false, maxRetransmits: 0}`
    /// channel does not. It therefore DISTINGUISHES the two
    /// negotiations, which the other hook cannot — and that
    /// difference is the whole of the Stage 5 §11.8 mDNS finding:
    /// Noise `msg1`/`msg2` are `build_handshake` packets outside
    /// the reliable-stream machinery, so SCTP is their only
    /// recovery, and a harness that switched SCTP recovery off made
    /// a single lost datagram terminal.
    ///
    /// Deterministic, never probabilistic: it drops the **Nth**
    /// qualifying datagram counted from the moment it is armed, so
    /// a receipt taken with it is reproducible. Only DTLS
    /// `application_data` records (content type `0x17`) are
    /// counted; STUN checks and the DTLS handshake are left alone,
    /// because losing those exercises ICE and DTLS recovery rather
    /// than SCTP's.
    raw_egress_drop_at: std::sync::atomic::AtomicU64,
    /// Qualifying datagrams seen since [`Self::set_raw_egress_drop_at`].
    raw_egress_seen: std::sync::atomic::AtomicU64,
    /// Make the next socket read fail with `ConnectionReset`.
    inject_conn_reset: AtomicBool,
    /// Park the loop in a long sleep so a caller can exercise the
    /// **timeout** arm of [`RtcDriverHandle::shutdown_and_join`]
    /// against a task that will not cooperate (H1).
    stall_loop: AtomicBool,
    /// Wedge the driver loop in a **synchronous** sleep, in
    /// milliseconds. `0` disables it.
    ///
    /// Distinct from [`Self::stall_loop`], and the distinction is
    /// the whole point: that one parks the loop at an `await`, where
    /// `abort()` lands. This one blocks the worker thread, where it
    /// does not — which is what a task in a blocking syscall looks
    /// like, and the case that turned a bounded shutdown into an
    /// unbounded one.
    block_loop_ms: std::sync::atomic::AtomicU64,
    /// Delay the driver task's teardown guard by this many
    /// milliseconds; `0` disables it.
    ///
    /// The instrument that makes "the join waited for the task" an
    /// **ordering** claim rather than a bet on the scheduler.
    /// Teardown — closing every slot, making the transport
    /// terminal, releasing the socket — is otherwise microseconds
    /// long, so a caller that returned immediately after `abort()`
    /// and a caller that genuinely waited for the task were
    /// indistinguishable from outside except by timing. Widening
    /// the guard makes the difference arithmetic: a join that did
    /// not wait cannot have seen the guard finish.
    ///
    /// A **synchronous** sleep, inside `Drop`, because that is what
    /// it has to model: teardown runs where nothing can await it.
    teardown_delay_ms: std::sync::atomic::AtomicU64,
    /// Make every socket read wait this many milliseconds, ignoring
    /// the sessions' timers and [`MAX_POLL_INTERVAL`]; `0` disables
    /// it.
    ///
    /// A driver held in a long read sends a queued packet promptly
    /// only if the submit woke it, so this is what makes that wake
    /// observable without timing a 5 ms gap.
    poll_wait_ms: std::sync::atomic::AtomicU64,
}

#[cfg(any(test, feature = "fixtures"))]
impl RtcTestHooks {
    /// Pause or resume the outbound pump.
    pub fn set_pump_paused(&self, paused: bool) {
        self.pause_pump.store(paused, Ordering::Release);
    }

    /// Force every `Channel::write` to report `Ok(false)`.
    pub fn set_force_write_false(&self, forced: bool) {
        self.force_write_false.store(forced, Ordering::Release);
    }

    /// Drop one in `n` inbound DataChannel messages; `0` disables.
    pub fn set_ingress_drop_one_in(&self, n: u64) {
        self.ingress_drop_one_in.store(n, Ordering::Release);
    }

    /// Arm the deterministic ABOVE-SCTP injector: drop the `nth`
    /// inbound DataChannel message, counting from this call. `0`
    /// disables and resets the counter.
    ///
    /// One message is one Net packet, which is what makes this the
    /// instrument for "lose exactly the third piece of this
    /// fragment group". A drop here is terminal for SCTP — it has
    /// already delivered — so whatever arrives afterwards was
    /// recovered by `reliability.rs` and nothing else.
    pub fn set_ingress_drop_at(&self, nth: u64) {
        self.ingress_seen_since_arm.store(0, Ordering::Release);
        self.ingress_drop_at.store(nth, Ordering::Release);
    }

    /// Inbound messages counted since [`Self::set_ingress_drop_at`].
    pub fn ingress_counted(&self) -> u64 {
        self.ingress_seen_since_arm.load(Ordering::Acquire)
    }

    /// Arm the ingress injector on a fragment's OWN identity: drop
    /// the inbound Net packet whose header carries this
    /// `fragment_offset`. `None` disables it.
    ///
    /// **Fires exactly once, then disarms.** A retransmission of the
    /// lost piece carries the same offset, so an injector that
    /// stayed armed would eat the recovery the witness exists to
    /// observe — the payload would never arrive and the failure
    /// would look like a broken reassembler rather than a greedy
    /// instrument. This is not hypothetical: the first version of
    /// this injector did exactly that.
    ///
    /// Prefer this to [`Self::set_ingress_drop_at`] whenever the
    /// witness means "that piece" rather than "that arrival". An
    /// ordinal is only the intended piece if nothing else shares the
    /// channel, and credit grants, ACKs and the peer's own traffic
    /// do share it — the ordinal form selected the group's head on a
    /// Linux runner and its middle piece on Windows for the very
    /// witness this was added for.
    pub fn set_ingress_drop_fragment_offset(&self, offset: Option<u16>) {
        self.ingress_frag_dropped.store(0, Ordering::Release);
        self.ingress_drop_frag_offset.store(
            offset.map_or(0, |o| u32::from(o).saturating_add(1)),
            Ordering::Release,
        );
    }

    /// Fragments dropped by
    /// [`Self::set_ingress_drop_fragment_offset`] since it was armed,
    /// so a witness can assert the loss HAPPENED rather than that it
    /// was requested — the difference between an injector that fired
    /// and one that silently matched nothing.
    pub fn ingress_fragment_dropped(&self) -> u64 {
        self.ingress_frag_dropped.load(Ordering::Acquire)
    }

    /// Arm the ingress injector on a packet's OWN stream identity:
    /// drop the inbound Net packet carrying `(stream_id, sequence)`.
    /// `None` disables it. Fires exactly once, then disarms.
    ///
    /// Prefer this to [`Self::set_ingress_drop_at`] whenever the
    /// witness means "that packet of that stream" — a mode-boundary
    /// or reliable-head witness does — for the reason spelled out on
    /// [`Self::set_ingress_drop_fragment_offset`]: an ordinal is
    /// only the intended packet if nothing else shares the channel,
    /// and grants, ACKs and the peer's traffic do.
    pub fn set_ingress_drop_stream_seq(&self, target: Option<(u64, u64)>) {
        self.ingress_seq_dropped.store(0, Ordering::Release);
        match target {
            Some((stream_id, seq)) => {
                self.ingress_drop_seq_stream
                    .store(stream_id, Ordering::Release);
                self.ingress_drop_seq
                    .store(seq.saturating_add(1), Ordering::Release);
            }
            None => self.ingress_drop_seq.store(0, Ordering::Release),
        }
    }

    /// Packets dropped by [`Self::set_ingress_drop_stream_seq`]
    /// since it was armed, so a witness can assert the loss HAPPENED
    /// rather than that it was requested.
    pub fn ingress_stream_seq_dropped(&self) -> u64 {
        self.ingress_seq_dropped.load(Ordering::Acquire)
    }

    /// Arm the PRE-SCTP injector: drop the `nth` outbound datagram
    /// that carries DTLS application data, counting from this call.
    /// `0` disables and resets the counter.
    ///
    /// A different instrument from
    /// [`Self::set_ingress_drop_one_in`]: this one loses the
    /// datagram below SCTP, so a reliable DataChannel recovers it
    /// and an unreliable one does not. That difference is the whole
    /// point — a drop above SCTP is terminal either way and cannot
    /// distinguish the two channel configurations.
    pub fn set_raw_egress_drop_at(&self, nth: u64) {
        self.raw_egress_seen.store(0, Ordering::Release);
        self.raw_egress_drop_at.store(nth, Ordering::Release);
    }

    /// How many qualifying datagrams the injector has counted since
    /// it was armed — so a receipt can state that the drop really
    /// happened rather than that it was merely requested.
    pub fn raw_egress_counted(&self) -> u64 {
        self.raw_egress_seen.load(Ordering::Acquire)
    }

    /// Make the driver's next socket read surface a
    /// `ConnectionReset`.
    pub fn inject_conn_reset(&self) {
        self.inject_conn_reset.store(true, Ordering::Release);
    }

    /// Park the driver loop, so shutdown must abort it.
    pub fn set_stall_loop(&self, stalled: bool) {
        self.stall_loop.store(stalled, Ordering::Release);
    }

    fn note_session_visit(&self) {
        self.session_visits.fetch_add(1, Ordering::Relaxed);
    }

    /// Sessions visited by all turns so far, a session once per visit.
    pub fn session_visits(&self) -> u64 {
        self.session_visits.load(Ordering::Relaxed)
    }

    fn loop_stalled(&self) -> bool {
        self.stall_loop.load(Ordering::Acquire)
    }

    /// Wedge the driver loop in a synchronous sleep of `ms`, where
    /// `abort()` cannot reach it. `0` disables.
    pub fn set_block_loop_ms(&self, ms: u64) {
        self.block_loop_ms.store(ms, Ordering::Release);
    }

    fn loop_blocked_for(&self) -> Option<Duration> {
        let ms = self.block_loop_ms.load(Ordering::Acquire);
        (ms > 0).then(|| Duration::from_millis(ms))
    }

    /// Make the driver task's teardown guard take `ms` to run, so a
    /// caller's claim to have waited for it is checkable. `0`
    /// disables.
    pub fn set_teardown_delay_ms(&self, ms: u64) {
        self.teardown_delay_ms.store(ms, Ordering::Release);
    }

    /// Hold every socket read for `ms`, whatever the sessions'
    /// timers say. `0` restores the normal wait.
    pub fn set_poll_wait_ms(&self, ms: u64) {
        self.poll_wait_ms.store(ms, Ordering::Release);
    }

    fn poll_wait(&self) -> Option<Duration> {
        let ms = self.poll_wait_ms.load(Ordering::Acquire);
        (ms > 0).then(|| Duration::from_millis(ms))
    }

    fn teardown_delay(&self) -> Option<Duration> {
        let ms = self.teardown_delay_ms.load(Ordering::Acquire);
        (ms > 0).then(|| Duration::from_millis(ms))
    }

    fn pump_paused(&self) -> bool {
        self.pause_pump.load(Ordering::Acquire)
    }

    fn write_forced_false(&self) -> bool {
        self.force_write_false.load(Ordering::Acquire)
    }

    fn take_conn_reset(&self) -> bool {
        self.inject_conn_reset.swap(false, Ordering::AcqRel)
    }

    fn drop_this_ingress(&self, data: &[u8]) -> bool {
        // The injectors keep independent counters, so arming one
        // does not perturb another's schedule, and an unarmed
        // injector counts nothing.
        let mut drop = false;
        let nth = self.ingress_drop_at.load(Ordering::Acquire);
        if nth != 0 {
            let seen = self.ingress_seen_since_arm.fetch_add(1, Ordering::Relaxed) + 1;
            drop = seen == nth;
        }
        // Targeted by the piece's own identity, and it fires ONCE.
        // The header is plaintext — it is the AAD the payload is
        // sealed against — so this reads the offset without touching
        // the ciphertext, and a datagram that is not a parseable Net
        // packet simply does not match.
        //
        // Disarming on the first match is the whole point: a
        // retransmission of the lost piece carries the SAME
        // `fragment_offset`, so an injector that stayed armed would
        // eat the recovery it exists to observe and the group would
        // never complete. `compare_exchange` rather than a store, so
        // two pieces arriving on different driver tasks cannot both
        // see themselves as the first.
        let armed = self.ingress_drop_frag_offset.load(Ordering::Acquire);
        if armed != 0 {
            let want = armed - 1;
            if let Some(header) = net_wire::protocol::NetHeader::from_bytes(data) {
                if header.frag_flags & net_wire::protocol::FRAG_FRAGMENTED != 0
                    && u32::from(header.fragment_offset) == want
                    && self
                        .ingress_drop_frag_offset
                        .compare_exchange(armed, 0, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    self.ingress_frag_dropped.fetch_add(1, Ordering::Relaxed);
                    drop = true;
                }
            }
        }
        // Targeted by the packet's own stream identity, and it fires
        // ONCE, for the same reasons as the offset form above. The
        // header is plaintext (it is the AAD the payload is sealed
        // against), so this reads the stream id and sequence without
        // touching the ciphertext.
        let armed_seq = self.ingress_drop_seq.load(Ordering::Acquire);
        if armed_seq != 0 {
            let want_seq = armed_seq - 1;
            let want_stream = self.ingress_drop_seq_stream.load(Ordering::Acquire);
            if let Some(header) = net_wire::protocol::NetHeader::from_bytes(data) {
                if header.stream_id == want_stream
                    && header.sequence == want_seq
                    && self
                        .ingress_drop_seq
                        .compare_exchange(armed_seq, 0, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    self.ingress_seq_dropped.fetch_add(1, Ordering::Relaxed);
                    drop = true;
                }
            }
        }
        let n = self.ingress_drop_one_in.load(Ordering::Acquire);
        if n != 0 {
            let seen = self.ingress_seen.fetch_add(1, Ordering::Relaxed) + 1;
            drop = drop || seen.is_multiple_of(n);
        }
        drop
    }

    /// Whether this raw outbound datagram is the armed one.
    ///
    /// Only DTLS `application_data` records (content type `0x17`)
    /// are counted: a STUN check or a DTLS handshake record lost
    /// here would exercise ICE or DTLS recovery, which is a
    /// different claim.
    fn drop_this_raw_egress(&self, datagram: &[u8]) -> bool {
        let nth = self.raw_egress_drop_at.load(Ordering::Acquire);
        if nth == 0 || datagram.first() != Some(&0x17) {
            return false;
        }
        let seen = self.raw_egress_seen.fetch_add(1, Ordering::Relaxed) + 1;
        seen == nth
    }
}

/// A pausable seam between "the RTC Noise exchange completed" and
/// "the install commits" (H2).
///
/// The install-race witnesses need that gap to be an observable
/// point, not a timing accident: arm the pause, start the exchange,
/// wait until the installer has *reached* it, interfere (close the
/// endpoint, install a competing incarnation, open a stream on the
/// incumbent), then release. Unarmed — which is every production
/// build path — it is one relaxed load.
#[cfg(any(test, feature = "fixtures"))]
#[derive(Debug, Default)]
pub struct RtcInstallPause {
    /// How many more arriving installs to park. A bound rather than
    /// a flag because a witness usually parks *one* attempt and
    /// then needs a second, competing attempt to run to completion.
    park_budget: std::sync::atomic::AtomicU32,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,

    arrivals: std::sync::atomic::AtomicU32,
}

#[cfg(any(test, feature = "fixtures"))]
impl RtcInstallPause {
    /// Park the **next** install that reaches the seam; later ones
    /// pass straight through.
    pub fn arm_once(&self) {
        self.park_budget.store(1, Ordering::Release);
    }

    /// Let parked installs through and stop parking new ones.
    pub fn release(&self) {
        self.park_budget.store(0, Ordering::Release);
        self.release.notify_waiters();
    }

    /// How many installs have reached the seam.
    pub fn arrivals(&self) -> u32 {
        self.arrivals.load(Ordering::Acquire)
    }

    /// Wait until an install is parked at the seam.
    pub async fn wait_until_reached(&self) {
        loop {
            let notified = self.reached.notified();
            if self.arrivals() > 0 {
                return;
            }
            notified.await;
        }
    }

    pub(crate) async fn wait_if_armed(&self) {
        let taken = self
            .park_budget
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n > 0).then(|| n - 1)
            })
            .is_ok();
        if !taken {
            return;
        }
        let released = self.release.notified();
        self.arrivals.fetch_add(1, Ordering::AcqRel);
        self.reached.notify_waiters();
        released.await;
    }
}

/// Mesh-side handle on the driver.
#[derive(Debug, Clone)]
pub struct RtcDriverHandle {
    signals: mpsc::Sender<RtcSignal>,
    transport: Arc<RtcTransport>,
    stats: Arc<RtcStats>,
    local_addr: SocketAddr,
    /// The IPv6 RTC socket's bound address, on a dual-stack anchor.
    local_addr_v6: Option<SocketAddr>,
    /// `IPV6_V6ONLY` as read back off the IPv6 socket after binding —
    /// the option itself, so a witness checks it rather than
    /// inferring it from a bind that happened not to collide.
    #[cfg(any(test, feature = "fixtures"))]
    v6_only: Option<bool>,
    shutdown: Arc<AtomicBool>,
    /// The driver task and its **release**, so shutdown can join it.
    /// Without this the task (and its bound UDP socket) outlived the
    /// node that created it for as long as the runtime ran — a
    /// successor could not rebind an explicit RTC port, and a
    /// shut-down node with `serve_stun` kept answering (R3-B).
    release: TaskRelease,
    /// The STUN-only endpoint, when `RtcConfig::stun_addr`
    /// configured one: the address to announce and the task
    /// answering on it.
    stun: Option<StunEndpoint>,
    /// The IPv6 STUN-only endpoint, on a dual-stack anchor
    /// (`RtcConfig::stun_addr_v6`).
    stun_v6: Option<StunEndpoint>,
    #[cfg(any(test, feature = "fixtures"))]
    hooks: Arc<RtcTestHooks>,
}

impl RtcDriverHandle {
    /// Test-only fault injection.
    #[cfg(any(test, feature = "fixtures"))]
    #[inline]
    pub fn hooks(&self) -> &Arc<RtcTestHooks> {
        &self.hooks
    }

    /// The admission side.
    #[inline]
    pub fn transport(&self) -> &Arc<RtcTransport> {
        &self.transport
    }

    /// The shared counters.
    #[inline]
    pub fn stats(&self) -> &Arc<RtcStats> {
        &self.stats
    }

    /// The address the RTC socket is bound to (§6: its own socket).
    #[inline]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// The address the **IPv6** RTC socket is bound to, when
    /// [`RtcConfig::bind_addr_v6`] configured one (a dual-stack
    /// anchor). Resolved post-bind, so a `:0` bind reports a real
    /// port.
    #[inline]
    pub fn local_addr_v6(&self) -> Option<SocketAddr> {
        self.local_addr_v6
    }

    /// Test-only: `IPV6_V6ONLY` as read back off the IPv6 socket, or
    /// `None` when there is no IPv6 socket.
    #[cfg(any(test, feature = "fixtures"))]
    #[inline]
    pub fn v6_only(&self) -> Option<bool> {
        self.v6_only
    }

    /// The address the **STUN-only** socket is bound to, when
    /// [`RtcConfig::stun_addr`] configured one.
    ///
    /// Resolved post-bind, so a `:0` bind reports a real port and
    /// the announcement never has to guess an adjacent one. `None`
    /// when no second socket was configured, which is what "off
    /// unless configured" means at the emission point.
    ///
    /// Always a different socket from [`Self::local_addr`], which is
    /// the point: a leaf pointing `iceServers` at its peer's RTC
    /// endpoint has libwebrtc eat that peer's connectivity checks.
    /// The operator's `stun_public_addr` override is applied by the
    /// announcer; this is the bind's own truth.
    #[inline]
    pub fn stun_local_addr(&self) -> Option<SocketAddr> {
        self.stun.as_ref().map(|stun| stun.local_addr)
    }

    /// The address the **IPv6** STUN-only socket is bound to, when
    /// [`RtcConfig::stun_addr_v6`] configured one.
    #[inline]
    pub fn stun_local_addr_v6(&self) -> Option<SocketAddr> {
        self.stun_v6.as_ref().map(|stun| stun.local_addr)
    }

    /// Send a signalling instruction to the driver.
    pub async fn signal(&self, signal: RtcSignal) -> Result<(), String> {
        self.signals
            .send(signal)
            .await
            .map_err(|_| "rtc driver is gone".to_string())
    }

    /// Create an offer and the session behind it.
    pub async fn create_offer(&self) -> Result<(RtcPeerId, String), String> {
        let (tx, rx) = oneshot::channel();
        self.signal(RtcSignal::CreateOffer { reply: tx }).await?;
        rx.await
            .map_err(|_| "driver dropped the reply".to_string())?
    }

    /// Accept a remote offer, producing an answer.
    pub async fn accept_offer(&self, offer_sdp: String) -> Result<(RtcPeerId, String), String> {
        let (tx, rx) = oneshot::channel();
        self.signal(RtcSignal::AcceptOffer {
            offer_sdp,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| "driver dropped the reply".to_string())?
    }

    /// Apply an answer to a pending offer.
    pub async fn accept_answer(&self, peer: RtcPeerId, answer_sdp: String) -> Result<(), String> {
        let (tx, rx) = oneshot::channel();
        self.signal(RtcSignal::AcceptAnswer {
            peer,
            answer_sdp,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| "driver dropped the reply".to_string())?
    }

    /// Add a remote ICE candidate.
    pub async fn remote_candidate(&self, peer: RtcPeerId, candidate: String) -> Result<(), String> {
        let (tx, rx) = oneshot::channel();
        self.signal(RtcSignal::RemoteCandidate {
            peer,
            candidate,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| "driver dropped the reply".to_string())?
    }

    /// Wait for the DataChannel to open.
    pub async fn await_open(&self, peer: RtcPeerId) -> Result<(), String> {
        let (tx, rx) = oneshot::channel();
        self.signal(RtcSignal::AwaitOpen { peer, reply: tx })
            .await?;
        rx.await
            .map_err(|_| "driver dropped the reply".to_string())?
    }

    /// **Stage 4b (§6).** The candidate pair ICE selected for
    /// `peer`, as `(local, remote, learned)`, once traffic is
    /// flowing on it. `learned` is `"signalled"` when the remote
    /// address arrived as a candidate over signalling, and
    /// `"peer-reflexive"` when it did not — the address was learned
    /// from the peer's own inbound binding request, which is the
    /// mechanism §6 names for a browser that hides its host IPs
    /// behind `<uuid>.local`.
    ///
    /// Reported from what the ICE stack is transmitting to: str0m
    /// 0.23.1 exposes no nominated-pair accessor and emits no event
    /// for one, so "the address it sends to" is the observable that
    /// exists. `None` before anything has been sent.
    pub async fn selected_pair(
        &self,
        peer: RtcPeerId,
    ) -> Option<(std::net::SocketAddr, std::net::SocketAddr, &'static str)> {
        let (tx, rx) = oneshot::channel();
        self.signal(RtcSignal::SelectedPair { peer, reply: tx })
            .await
            .ok()?;
        rx.await.ok().flatten()
    }

    /// Close a session.
    pub async fn close(&self, peer: RtcPeerId) -> Result<(), String> {
        self.signal(RtcSignal::Close { peer }).await
    }

    /// Ask the driver to stop after its current iteration.
    ///
    /// Signal-only: use [`Self::shutdown_and_join`] when the caller
    /// needs the socket to be released by the time it returns.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
    }

    /// Stop the driver from a destructor: signal, then abort the
    /// task.
    ///
    /// `Drop` cannot await, and detaching the task — which is what
    /// dropping the handle used to do — left it bound (R3-B). The
    /// abort itself no longer skips cleanup: the task's teardown
    /// guard runs on cancellation, closing every slot, counting what
    /// was queued and making the transport terminal (H1), so a
    /// retained handle cannot submit into a dead driver.
    pub fn shutdown_detached(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.release.abort();
        for stun in [&self.stun, &self.stun_v6].into_iter().flatten() {
            stun.release.abort();
        }
    }

    /// Stop the driver and wait until the task is **gone**, so the
    /// RTC socket is closed and the transport is terminal when this
    /// returns.
    ///
    /// # The guarantee, exactly
    ///
    /// **For any task that can be cancelled at all, the socket is
    /// released and the transport is terminal by the time this
    /// returns — with no yield, sleep or retry needed by the
    /// caller.** The task owns its socket outright (`SessionTable`,
    /// and before the first poll the `driver_loop` future itself),
    /// so nothing else can hold the port: the task being gone *is*
    /// the port being free, which is why joining the task is both
    /// necessary and sufficient.
    ///
    /// The one case it does not cover is a task that reaches no
    /// await point — wedged in a blocking syscall or a synchronous
    /// section. `abort()` is cooperative, so such a task cannot be
    /// cancelled by anyone, and its socket cannot be released by
    /// anyone either: it is borrowed by a thread still running.
    /// Waiting longer does not change that, it only converts a
    /// wedged task into a shutdown that never returns. So this
    /// returns after a bounded escalation instead, leaves the
    /// release UNRECORDED so a later join retries, and says so at
    /// `error!` — see `TaskRelease::join`.
    ///
    /// Concurrent callers all wait for the same recorded release,
    /// and a caller cancelled mid-join returns the handle rather
    /// than detaching the task.
    pub async fn shutdown_and_join(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.release.join().await;
        // The STUN-only socket is a second binding under the same
        // R3-B obligation: a shut-down anchor must not keep
        // answering, and a successor must be able to rebind an
        // explicit STUN port.
        for stun in [&self.stun, &self.stun_v6].into_iter().flatten() {
            stun.release.join().await;
        }
    }
}

/// A spawned task whose **release is a recorded fact**, not the
/// return of whichever caller happened to own its join handle.
///
/// Two tasks hold a bound UDP socket — the driver loop and the
/// STUN-only loop — and both are under the same R3-B obligation: by
/// the time a joining shutdown returns, the port must be free. The
/// mechanism is one because the obligation is one; the two owners
/// stay separately observable through [`RtcDriverHandle`] and
/// [`StunEndpoint`].
///
/// # Why completion is published, and published DURABLY
///
/// Ownership of the join is not completion of it: a second caller
/// that finds the handle taken must wait for the **task**, not for
/// the first caller's return. So the task's own teardown guard
/// records release, and every caller reads that record.
///
/// It is recorded with `send_replace`, which stores the value
/// whether or not anyone is subscribed. `send` does not: it returns
/// `Err` and **leaves the value untouched** when there are no live
/// receivers, and this driver retains none — the spawn-time receiver
/// is dropped immediately. A completion published while nobody was
/// listening was therefore lost, and a subscription taken *after*
/// the socket and the task were gone read `false` and waited for a
/// change that could never come again.
#[derive(Debug, Clone)]
struct TaskRelease {
    task: Arc<parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>>,
    done: tokio::sync::watch::Sender<bool>,
    /// What the task is, for the escalation log line.
    what: &'static str,
}

impl TaskRelease {
    /// Take ownership of a spawned task and the release channel its
    /// own guard publishes on.
    fn new(
        task: tokio::task::JoinHandle<()>,
        done: tokio::sync::watch::Sender<bool>,
        what: &'static str,
    ) -> Self {
        Self {
            task: Arc::new(parking_lot::Mutex::new(Some(task))),
            done,
            what,
        }
    }

    /// Signal-free abort, for a destructor.
    ///
    /// **The handle is left where it is.** Aborting through a
    /// borrow rather than taking it keeps a later [`Self::join`]
    /// able to own the join and record release — which matters most
    /// for a task aborted *before its first poll*, because such a
    /// task never runs its guard and so never publishes anything
    /// itself. Taking the handle here made that release
    /// unobservable for ever.
    fn abort(&self) {
        if let Some(task) = self.task.lock().as_ref() {
            task.abort();
        }
    }

    /// Wait until the task is gone and its socket released.
    ///
    /// Bounded: a task wedged in a syscall is aborted rather than
    /// hanging the caller's shutdown — and then awaited, because
    /// `abort()` requests cancellation, it does not perform it
    /// (H1). Concurrent callers all reach the same recorded
    /// release, and a caller cancelled mid-join returns the handle
    /// rather than detaching the task.
    async fn join(&self) {
        loop {
            // The recorded fact, first: repeated and late joins are
            // the ordinary case once a node has shut down, and
            // there is nothing left to own by then.
            if *self.done.borrow() {
                return;
            }
            let taken = self.task.lock().take();
            let Some(handle) = taken else {
                // Another caller owns the join. Wait for the task's
                // own release rather than for that caller's return
                // — and re-check, because a joiner cancelled
                // mid-await puts the handle back (`JoinSlot`) and
                // would otherwise leave nobody to escalate.
                let mut rx = self.done.subscribe();
                if *rx.borrow_and_update() {
                    return;
                }
                if tokio::time::timeout(TASK_JOIN_TIMEOUT, rx.changed())
                    .await
                    .is_err()
                {
                    continue;
                }
                continue;
            };
            // Cancel-safety: if this future is dropped mid-await the
            // handle goes back where it came from, so a later
            // `abort` can still cancel the task and a later `join`
            // can still own it.
            let mut slot = JoinSlot {
                home: Arc::clone(&self.task),
                handle: Some(handle),
            };
            // `slot.handle` is `Some` here by construction — it is
            // set immediately above and taken only after this block.
            if let Some(handle) = slot.handle.as_mut() {
                if tokio::time::timeout(TASK_JOIN_TIMEOUT, &mut *handle)
                    .await
                    .is_err()
                {
                    tracing::debug!(task = self.what, "rtc task did not exit in time; aborting");
                    handle.abort();
                    // **This wait is load-bearing, and bounding it
                    // is not the same as deleting it.** `abort()`
                    // requests cancellation; it does not perform
                    // it. Without a wait here the method returned
                    // while the task — and therefore the socket's
                    // release — was still pending, and the caller's
                    // immediate rebind raced the scheduler for it.
                    // Not a theoretical regression: bounding this
                    // join once landed as *removing* it, and this
                    // comment was left behind describing a wait the
                    // code no longer performed. Both witnesses of
                    // the strong guarantee went red on CI at that
                    // commit — `AddrInUse` on the rebind — and they
                    // go red on any machine, which is the whole
                    // reason this reads as a paragraph and not as a
                    // one-line "abort and return".
                    // `RtcTestHooks::teardown_delay_ms` keeps those
                    // witnesses from resting on how promptly a
                    // cancelled task happens to be dropped.
                    //
                    // **Bounded, because `abort()` is cooperative.**
                    // It takes effect at an await point, so a task
                    // wedged in a SYNCHRONOUS call — a blocking
                    // syscall, a `std::sync` wait, a test's blocking
                    // hook — never reaches one and the cancellation
                    // never lands. An unbounded wait here therefore
                    // did not protect the release; it converted "a
                    // task that cannot be cancelled" into "shutdown
                    // never returns", in production as well as under
                    // test. Nor could any other code release that
                    // socket: a thread still inside the loop is
                    // borrowing it. The wait is what the release
                    // record is for; when it cannot be had, saying
                    // so is strictly better than hanging the caller.
                    if tokio::time::timeout(TASK_JOIN_TIMEOUT, &mut *handle)
                        .await
                        .is_err()
                    {
                        // Loud: at this point a task is genuinely
                        // stuck, its socket is STILL BOUND, and the
                        // operator's successor will fail to rebind
                        // for a reason nothing else would explain.
                        tracing::error!(
                            task = self.what,
                            waited_secs = TASK_JOIN_TIMEOUT.as_secs() * 2,
                            "rtc task did not respond to cancellation; its socket is still \
                             bound and its release is NOT recorded. A successor binding this \
                             address will fail until the task unwedges. This is a stuck task, \
                             not a slow one: `abort` lands at an await point and this one \
                             reached none"
                        );
                        // Nothing was established, so record
                        // nothing: `done` stays false and a later
                        // join tries again. `slot`'s `Drop` returns
                        // the handle to its home on the way out, so
                        // that later join can own it.
                        return;
                    }
                }
            }
            // Joined: the task is gone, so drop the handle rather
            // than returning it, and record the release. The guard
            // records it too; a task aborted before its first poll
            // never ran one, which is why this is not a mere
            // backstop. Idempotent either way.
            let _ = slot.handle.take();
            self.done.send_replace(true);
            return;
        }
    }
}

/// Returns a taken [`tokio::task::JoinHandle`] to its home if the
/// joining future is cancelled (H1).
///
/// Without it a cancelled joiner detached the task: later shutdowns
/// found `None`, and `shutdown_detached` had nothing left to abort.
struct JoinSlot {
    home: Arc<parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for JoinSlot {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            *self.home.lock() = Some(handle);
        }
    }
}

/// The STUN-only endpoint: the address its socket bound, and the
/// task that answers binding requests on it.
///
/// Its own task rather than a second arm of the driver loop. That
/// loop's read is also its pacing — one bounded `recv_from` between
/// signalling, pumping, timers and reaping — so folding a second
/// socket into it would change *when* the RTC socket is read. The
/// diagnostic `UdpBlocked` probe targets that socket, and its
/// behaviour has to stay byte-identical.
#[derive(Debug, Clone)]
struct StunEndpoint {
    /// Post-bind, so a `:0` configuration yields a real port.
    local_addr: SocketAddr,
    /// The answering task and its recorded release — the same
    /// mechanism the driver task uses, for the same reason: a
    /// caller that finds the join taken must wait for the SOCKET to
    /// be free, not for another caller to return.
    release: TaskRelease,
}

/// One driver-owned session.
struct Session {
    rtc: Rtc,
    id: RtcPeerId,
    cid: Option<ChannelId>,
    /// The unordered, zero-retransmit channel (`net_wire::carrier`),
    /// once the peer opens one. Lossy packets ride it; nothing else does,
    /// and its closing ends only itself, never the session.
    lossy_cid: Option<ChannelId>,
    pending: Option<SdpPendingOffer>,
    /// A packet `Channel::write` refused; retained, never dropped.
    retry: Option<Bytes>,
    /// Packets received and waiting for room in the node's input, in
    /// order, and their bytes ([`Ingress`]).
    held: VecDeque<Bytes>,
    held_bytes: usize,
    timeout: Instant,
    /// This session's entry in [`Work::deadlines`].
    scheduled: Option<Instant>,
    open: bool,
    closed: bool,
    /// Deadline for reaching an open DataChannel.
    open_by: Instant,
    /// Set while ICE has no working path: when to give the peer up.
    lost_by: Option<Instant>,
    /// Waiters parked on [`RtcSignal::AwaitOpen`].
    open_waiters: Vec<oneshot::Sender<Result<(), String>>>,
    /// **Stage 4b (§6, the mDNS question).** The destination str0m
    /// is currently transmitting to — after nomination, that is the
    /// remote half of the selected candidate pair. str0m 0.23.1
    /// exposes no nominated-pair accessor and emits no event for
    /// it, so this is the observable that exists: what the ICE
    /// stack actually sends to.
    last_transmit: Option<std::net::SocketAddr>,
    /// Remote candidate addresses this session was *told* about
    /// through signalling. An address in `last_transmit` that is
    /// NOT in here was learned from the peer's own inbound binding
    /// request — i.e. peer-reflexive, which is precisely the answer
    /// §6 asks for when a browser hides its host IPs behind
    /// `<uuid>.local`.
    signalled_remotes: Vec<std::net::SocketAddr>,
}

/// The node's bounded input, shared by every session, and who is waiting
/// for room in it.
///
/// SCTP has delivered a packet by the time it gets here, so nothing below
/// Net sends it again: dropping it costs the stream a retransmit timeout.
/// A packet that finds the input full is therefore held in its session. The
/// sessions with something held take turns, so one busy peer cannot keep
/// the others out.
///
/// What is held is bounded by not reading. Past [`HELD_PACKETS`] or
/// [`HELD_BYTES`], or once all sessions together hold as much as the input
/// itself, a session with something held loses its datagrams *before* SCTP
/// sees them. Its peer's SCTP slows down and sends them again.
struct Ingress {
    tx: mpsc::Sender<(Bytes, RtcPeerId)>,
    /// Slots with something held, each once, in turn order.
    waiting: VecDeque<u32>,
    held_packets: usize,
}

impl Ingress {
    fn new(tx: mpsc::Sender<(Bytes, RtcPeerId)>) -> Self {
        Self {
            tx,
            waiting: VecDeque::new(),
            held_packets: 0,
        }
    }

    /// Hand over one packet that `session` received, or hold it. `lossy`
    /// packets are dropped instead: they are stale by the time there is room.
    fn deliver(&mut self, session: &mut Session, packet: Bytes, lossy: bool, stats: &RtcStats) {
        // While anyone waits, everyone does: a packet that found room now
        // would have passed the ones held before it.
        let refused = if self.waiting.is_empty() {
            match self.tx.try_send((packet, session.id)) {
                Ok(()) => {
                    stats.note_ingress_delivered();
                    return;
                }
                Err(mpsc::error::TrySendError::Full((packet, _))) => packet,
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    // The receive loop is gone; nothing left to deliver to.
                    session.closed = true;
                    return;
                }
            }
        } else {
            packet
        };
        if lossy {
            stats.note_ingress_dropped();
            return;
        }
        if session.held.is_empty() {
            self.waiting.push_back(session.id.slot);
        }
        session.held_bytes += refused.len();
        session.held.push_back(refused);
        self.held_packets += 1;
    }

    /// Move held packets into the input while it has room, one per session
    /// in turn.
    fn flush(
        &mut self,
        sessions: &mut HashMap<u32, Session>,
        touched: &mut Vec<u32>,
        stats: &RtcStats,
    ) {
        while let Some(slot) = self.waiting.pop_front() {
            let Some(session) = sessions.get_mut(&slot) else {
                continue;
            };
            let Some(packet) = session.held.pop_front() else {
                continue;
            };
            let bytes = packet.len();
            match self.tx.try_send((packet, session.id)) {
                Ok(()) => {
                    stats.note_ingress_delivered();
                    session.held_bytes -= bytes;
                    self.held_packets -= 1;
                    if !session.held.is_empty() {
                        self.waiting.push_back(slot);
                    }
                }
                Err(mpsc::error::TrySendError::Full((packet, _))) => {
                    session.held.push_front(packet);
                    self.waiting.push_front(slot);
                    return;
                }
                Err(mpsc::error::TrySendError::Closed((packet, _))) => {
                    session.held.push_front(packet);
                    session.closed = true;
                    touched.push(slot);
                }
            }
        }
    }

    /// Whether `session` must hold no more.
    fn is_over(&self, session: &Session) -> bool {
        !session.held.is_empty()
            && (session.held.len() >= HELD_PACKETS
                || session.held_bytes >= HELD_BYTES
                || self.held_packets >= self.tx.max_capacity())
    }

    /// `session` is gone, and what it still held with it.
    fn forget(&mut self, session: &Session, stats: &RtcStats) {
        if session.held.is_empty() {
            return;
        }
        self.held_packets -= session.held.len();
        self.waiting.retain(|slot| *slot != session.id.slot);
        for _ in 0..session.held.len() {
            stats.note_ingress_dropped();
        }
    }
}

/// Which sessions a turn has anything to do for. A turn that asked all of
/// them cost an anchor time for each connected browser, per datagram.
struct Work {
    ingress: Ingress,
    /// Slots that something happened to since [`Self::settle`], which is what
    /// can change when they are due or that they are finished.
    touched: Vec<u32>,
    /// Slots with something to send, or whose published buffer reading still
    /// has to fall to zero.
    sending: BTreeSet<u32>,
    /// When each session is due, as [`Session::scheduled`] says. It may be
    /// earlier than the session needs, never later.
    deadlines: BTreeSet<(Instant, u32)>,
    /// Slots to reap.
    finished: Vec<u32>,
}

impl Work {
    fn new(ingress: mpsc::Sender<(Bytes, RtcPeerId)>) -> Self {
        Self {
            ingress: Ingress::new(ingress),
            touched: Vec::new(),
            sending: BTreeSet::new(),
            deadlines: BTreeSet::new(),
            finished: Vec::new(),
        }
    }

    /// Schedule every touched session again, or mark it finished.
    fn settle(&mut self, sessions: &mut HashMap<u32, Session>) {
        for slot in self.touched.drain(..) {
            let Some(session) = sessions.get_mut(&slot) else {
                continue;
            };
            if session.is_finished() {
                self.finished.push(slot);
                continue;
            }
            let due = session.due();
            // Nearly every packet moves the time back a little. The entry
            // stays, and is corrected once when it comes up.
            if session.scheduled.is_some_and(|at| at <= due) {
                continue;
            }
            if let Some(at) = session.scheduled.replace(due) {
                self.deadlines.remove(&(at, slot));
            }
            self.deadlines.insert((due, slot));
        }
    }

    /// The next slot that is due at `now`. Its session has to be settled.
    fn next_due(&mut self, now: Instant) -> Option<u32> {
        let (at, slot) = *self.deadlines.first()?;
        if at > now {
            return None;
        }
        self.deadlines.pop_first();
        self.touched.push(slot);
        Some(slot)
    }

    /// `session` is gone.
    fn forget(&mut self, session: &Session, stats: &RtcStats) {
        if let Some(at) = session.scheduled {
            self.deadlines.remove(&(at, session.id.slot));
        }
        self.sending.remove(&session.id.slot);
        self.ingress.forget(session, stats);
    }
}

impl Session {
    fn is_finished(&self) -> bool {
        self.closed || !self.rtc.is_alive()
    }

    /// When this session needs the driver next, if nothing arrives.
    fn due(&self) -> Instant {
        let mut due = self.timeout;
        if !self.open {
            due = due.min(self.open_by);
        }
        self.lost_by.map_or(due, |by| due.min(by))
    }
}

/// The driver task.
pub struct RtcDriver;

impl RtcDriver {
    /// Bind the RTC socket and spawn the driver.
    ///
    /// The socket is the node's second: §6 rules out demultiplexing
    /// RTC traffic on the Net socket, so there is no discriminator to
    /// get wrong and no way for RTC traffic to reach the Net ingress.
    ///
    /// A **third, STUN-only** socket is bound when
    /// [`RtcConfig::stun_addr`] names one, so this anchor can
    /// announce a STUN endpoint that is not its own ICE address. It
    /// is additional: the RTC socket's behaviour, including the
    /// `serve_stun` responder the diagnostic `UdpBlocked` probe
    /// targets, is unchanged.
    ///
    /// Refuses **before binding anything** when the configuration
    /// announces a STUN endpoint no socket will serve or puts one
    /// UDP endpoint in both roles ([`RtcConfig::validate`]), and
    /// again **after binding** against the pair this anchor will
    /// actually advertise ([`RtcConfig::resolved_endpoint_conflict`])
    /// — which is the only check a `:0` bind can be held to. An
    /// anchor must not come up announcing a pairing that cannot
    /// work, because the peer's only symptom is an ICE timeout with
    /// no diagnostic.
    pub async fn spawn(
        config: RtcConfig,
        net_bind_addr: SocketAddr,
        stats: Arc<RtcStats>,
        ingress: mpsc::Sender<(Bytes, RtcPeerId)>,
        // R3-E: every channel the driver closes is announced here, so
        // the mesh can run its ordinary peer-removal transaction.
        // Without it a reaped channel left the peer, its addresses and
        // its routes installed until some unrelated failure detector
        // noticed.
        closed: mpsc::Sender<RtcPeerId>,
    ) -> std::io::Result<RtcDriverHandle> {
        if let Some(conflict) = config.validate() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                conflict,
            ));
        }
        let primary_bind = config.resolved_bind_addr(net_bind_addr);
        if let Some(conflict) = config.dual_stack_primary_conflict(primary_bind) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                conflict,
            ));
        }
        let socket = UdpSocket::bind(primary_bind).await?;
        let local_addr = socket.local_addr()?;
        let advertised = config.advertised_rtc_addr(local_addr);
        // The dual-stack socket, when configured. A bind that cannot
        // be taken is fatal for the same reason the STUN one is: the
        // alternative advertises an endpoint nothing answers on.
        let v6 = match config.bind_addr_v6 {
            Some(bind) => {
                let v6_socket = bind_v6_only(bind)?;
                let bound = v6_socket.local_addr()?;
                Some((v6_socket, bound))
            }
            None => None,
        };
        let local_addr_v6 = v6.as_ref().map(|(_, bound)| *bound);
        #[cfg(any(test, feature = "fixtures"))]
        let v6_only = match &v6 {
            Some((v6_socket, _)) => Some(socket2::SockRef::from(v6_socket).only_v6()?),
            None => None,
        };

        let transport = Arc::new(RtcTransport::new(&config, Arc::clone(&stats)));
        let (signal_tx, signal_rx) = mpsc::channel(64);
        let shutdown = Arc::new(AtomicBool::new(false));
        #[cfg(any(test, feature = "fixtures"))]
        let hooks = Arc::new(RtcTestHooks::default());

        // A configured STUN bind that cannot be taken is fatal
        // here: the alternative is an anchor that announces an
        // endpoint it is not listening on.
        //
        // Bound, then CHECKED, then served: the resolved pair is
        // known only once both sockets exist, and a refusal must
        // leave nothing spawned. Both sockets are dropped by the
        // early return below.
        let stun_bound = match config.stun_addr {
            Some(bind) => {
                let stun_socket = UdpSocket::bind(bind).await?;
                let bound = stun_socket.local_addr()?;
                Some((stun_socket, bound))
            }
            None => None,
        };
        // The IPv6 STUN-only socket, on a dual-stack anchor: bound
        // `IPV6_V6ONLY` like the IPv6 RTC socket, and fatal if it
        // cannot be taken, for the same reason as the first.
        let stun_v6_bound = match config.stun_addr_v6 {
            Some(bind) => {
                let stun_socket = bind_v6_only(bind)?;
                let bound = stun_socket.local_addr()?;
                Some((stun_socket, bound))
            }
            None => None,
        };
        let stun_bound_addr = stun_bound.as_ref().map(|(_, bound)| *bound);
        let stun_v6_bound_addr = stun_v6_bound.as_ref().map(|(_, bound)| *bound);
        if let Some(conflict) = config
            .resolved_endpoint_conflict(local_addr, stun_bound_addr)
            .or_else(|| config.resolved_v6_endpoint_conflict(local_addr_v6, stun_bound_addr))
            .or_else(|| config.resolved_v6_stun_conflict(local_addr_v6, stun_v6_bound_addr))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                conflict,
            ));
        }
        let serve_stun_only = |(stun_socket, bound): (UdpSocket, SocketAddr),
                               name: &'static str| {
            // No receiver is retained on purpose: release is a
            // RECORDED value, not a notification that needs a
            // listener — see `TaskRelease`.
            let (stun_done, _) = tokio::sync::watch::channel(false);
            let stun_task = tokio::spawn(stun_only_loop(
                stun_socket,
                Arc::clone(&shutdown),
                stun_done.clone(),
            ));
            StunEndpoint {
                // The bind's own truth. `stun_public_addr` is the
                // announcer's override, applied where the
                // announcement is built — one resolution rule, in
                // one place.
                local_addr: bound,
                release: TaskRelease::new(stun_task, stun_done, name),
            }
        };
        let stun = stun_bound.map(|bound| serve_stun_only(bound, "rtc stun socket"));
        let stun_v6 = stun_v6_bound.map(|bound| serve_stun_only(bound, "rtc stun socket (ipv6)"));

        let (done_tx, _) = tokio::sync::watch::channel(false);
        let v6 = v6.map(|(v6_socket, bound)| RtcSocket {
            socket: v6_socket,
            advertised: config.advertised_rtc_addr_v6(Some(bound)).unwrap_or(bound),
        });
        let sockets = RtcSockets {
            primary: RtcSocket { socket, advertised },
            v6,
        };
        let task = tokio::spawn(driver_loop(
            done_tx.clone(),
            config,
            sockets,
            Arc::clone(&transport),
            Arc::clone(&stats),
            ingress,
            closed,
            signal_rx,
            Arc::clone(&shutdown),
            #[cfg(any(test, feature = "fixtures"))]
            Arc::clone(&hooks),
        ));

        Ok(RtcDriverHandle {
            signals: signal_tx,
            transport: Arc::clone(&transport),
            stats: Arc::clone(&stats),
            local_addr,
            local_addr_v6,
            #[cfg(any(test, feature = "fixtures"))]
            v6_only,
            shutdown: Arc::clone(&shutdown),
            release: TaskRelease::new(task, done_tx, "rtc driver"),
            stun,
            stun_v6,
            #[cfg(any(test, feature = "fixtures"))]
            hooks,
        })
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the driver owns every piece of RTC state by design; bundling them into a struct would only move the argument list"
)]
async fn driver_loop(
    done: tokio::sync::watch::Sender<bool>,
    config: RtcConfig,
    sockets: RtcSockets,
    transport: Arc<RtcTransport>,
    stats: Arc<RtcStats>,
    ingress: mpsc::Sender<(Bytes, RtcPeerId)>,
    closed: mpsc::Sender<RtcPeerId>,
    mut signals: mpsc::Receiver<RtcSignal>,
    shutdown: Arc<AtomicBool>,
    #[cfg(any(test, feature = "fixtures"))] hooks: Arc<RtcTestHooks>,
) {
    // H1: the session table lives inside a guard whose `Drop` owns
    // teardown, so the **same** cleanup runs whether the loop exits
    // cooperatively or the task is aborted. Previously the cleanup
    // was the loop's tail: an abort — which is what `Drop` on the
    // node does — released the socket while leaving slots open,
    // queued packets uncounted and `submit` returning `Ok(())`.
    let mut table = SessionTable {
        sessions: HashMap::new(),
        sockets: Some(sockets),
        transport: Arc::clone(&transport),
        stats: Arc::clone(&stats),
        closed: closed.clone(),
        done,
        #[cfg(any(test, feature = "fixtures"))]
        hooks: Arc::clone(&hooks),
    };
    let sessions = &mut table.sessions;
    // Taken only by teardown, which runs after this borrow ends.
    let Some(sockets) = table.sockets.as_ref() else {
        return;
    };
    let mut claims = Claims::default();
    let mut work = Work::new(ingress);
    let mut buf = vec![0u8; RECV_BUF];

    while !shutdown.load(Ordering::Acquire) {
        // H1 witness support: a driver that will not notice the
        // shutdown flag, so `shutdown_and_join` has to take its
        // timeout/abort arm.
        #[cfg(any(test, feature = "fixtures"))]
        if hooks.loop_stalled() {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        // The same support for the case `abort()` cannot reach: a
        // worker thread blocked outside the async machinery, which
        // is what a task in a blocking syscall is.
        #[cfg(any(test, feature = "fixtures"))]
        if let Some(blocked) = hooks.loop_blocked_for() {
            std::thread::sleep(blocked);
        }
        // --- 1. signalling: each is one mutation plus a full drain ---
        //
        // A *disconnected* channel is terminal (R3-B): every sender is
        // gone, so no further instruction can arrive and the loop has
        // nothing left to serve. Treating it as "momentarily empty",
        // as this did, is what kept an orphaned driver — and its
        // socket — alive for the runtime's lifetime.
        let mut signals_served = 0usize;
        while signals_served < SIGNAL_QUANTUM_PER_TURN {
            signals_served += 1;
            let signal = match signals.try_recv() {
                Ok(signal) => signal,
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    shutdown.store(true, Ordering::Release);
                    break;
                }
            };
            handle_signal(
                &config,
                sessions,
                sockets,
                &transport,
                &stats,
                &mut work,
                #[cfg(any(test, feature = "fixtures"))]
                &hooks,
                &closed,
                signal,
            )
            .await;
        }
        if shutdown.load(Ordering::Acquire) {
            break;
        }

        work.ingress.flush(sessions, &mut work.touched, &stats);

        // --- 2. outbound pump: one write per drain, retain on refusal -
        transport.take_filled(&mut work.sending);
        let sending: Vec<u32> = work.sending.iter().copied().collect();
        #[cfg(any(test, feature = "fixtures"))]
        let pump_paused = hooks.pump_paused();
        #[cfg(not(any(test, feature = "fixtures")))]
        let pump_paused = false;
        if !pump_paused {
            for slot in &sending {
                #[cfg(any(test, feature = "fixtures"))]
                hooks.note_session_visit();
                pump_peer(
                    *slot,
                    sessions,
                    sockets,
                    &transport,
                    &stats,
                    &mut work,
                    #[cfg(any(test, feature = "fixtures"))]
                    &hooks,
                )
                .await;
            }
        }

        // --- 3. advisory refresh --------------------------------------
        //
        // For every peer whose queue is non-empty OR whose last
        // published reading is above zero, so an idle peer's stale
        // high reading decays to the truth instead of refusing
        // forever. (S0b §4b: the reading is only refreshed while the
        // driver is writing, which is exactly what made it advisory.)
        //
        // A peer that has neither, and no packet to retry, is done sending
        // until a submit fills its queue again.
        for slot in &sending {
            let Some(session) = sessions.get_mut(slot) else {
                work.sending.remove(slot);
                continue;
            };
            let stale_high = transport
                .published_buffered(session.id)
                .is_some_and(|b| b > 0);
            let queued = transport.queued_packets(session.id) > 0;
            if !(stale_high || queued) {
                if session.retry.is_none() {
                    work.sending.remove(slot);
                }
                continue;
            }
            let Some(cid) = session.cid else { continue };
            if let Some(mut channel) = session.rtc.channel(cid) {
                let amount = channel.buffered_amount();
                transport.publish_buffered(session.id.slot, amount);
            }
        }

        // --- 4. timeouts ----------------------------------------------
        work.settle(sessions);
        let now = Instant::now();
        while let Some(slot) = work.next_due(now) {
            #[cfg(any(test, feature = "fixtures"))]
            hooks.note_session_visit();
            let Some(session) = sessions.get_mut(&slot) else {
                continue;
            };
            session.scheduled = None;
            if session.timeout <= now {
                if session.rtc.handle_input(Input::Timeout(now)).is_err() {
                    session.closed = true;
                }
                drain_session(
                    session,
                    sockets,
                    &transport,
                    &stats,
                    &mut work,
                    #[cfg(any(test, feature = "fixtures"))]
                    &hooks,
                )
                .await;
            }
            // ICE/DataChannel establishment deadline.
            if !session.open && session.open_by <= now {
                session.closed = true;
            }
            if session.lost_by.is_some_and(|by| by <= now) {
                tracing::debug!(peer = ?session.id, "rtc: ICE path lost and not regained");
                session.closed = true;
            }
        }
        work.settle(sessions);

        // --- 5. reap ---------------------------------------------------
        reap(sessions, &transport, &stats, &mut work, &closed);

        // H3: re-offer closes the mesh never received. Still
        // non-blocking — a notification that cannot be delivered now
        // goes back on its slot and is offered again next turn.
        for id in transport.pending_evictions() {
            // R-A: the mark is cleared only once the notification
            // has been ACCEPTED. A refusal leaves every remaining
            // mark standing — the previous loop cleared them all up
            // front and abandoned the rest on the first refusal.
            if closed.try_send(id).is_err() {
                break;
            }
            transport.clear_pending_eviction(id);
            stats.note_close_notify_redelivered();
        }

        // --- 6. bounded socket reads -----------------------------------
        //
        // Wait for one datagram, then take those that are already there.
        // The wait also ends when `submit` puts a packet into an
        // empty queue, so a packet queued while the driver waits goes
        // out at once rather than after the wait, and when the node's
        // input has room again for what sessions are holding.
        let wait = work
            .deadlines
            .first()
            .map(|(at, _)| at.saturating_duration_since(Instant::now()))
            .unwrap_or(MAX_POLL_INTERVAL)
            .min(MAX_POLL_INTERVAL)
            .max(Duration::from_micros(500));
        #[cfg(any(test, feature = "fixtures"))]
        let wait = hooks.poll_wait().unwrap_or(wait);

        // R6: the injected reset is fed to the **same** read-result
        // handler a real `recv_from` error goes through. The earlier
        // hook incremented the counter on its own branch, so deleting
        // the production `ConnectionReset` arm would not have failed
        // the witness that claimed to cover it.
        #[cfg(any(test, feature = "fixtures"))]
        let injected_reset = hooks.take_conn_reset();
        #[cfg(not(any(test, feature = "fixtures")))]
        let injected_reset = false;
        // `None`: the wait ended, or a submit cut it short. Either way
        // the loop goes round to the pump.
        let (mut read, mut arrived) = if injected_reset {
            (
                Some(Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "injected ICMP port-unreachable",
                ))),
                &sockets.primary,
            )
        } else {
            tokio::select! {
                biased;
                read = tokio::time::timeout(wait, sockets.recv_from(&mut buf)) => match read {
                    Ok((read, arrived)) => (Some(read), arrived),
                    Err(_) => (None, &sockets.primary),
                },
                () = transport.outbound_queued() => (None, &sockets.primary),
                _ = work.ingress.tx.reserve(), if !work.ingress.waiting.is_empty() => {
                    (None, &sockets.primary)
                }
            }
        };

        for nth in 1..=READ_QUANTUM_PER_TURN {
            match read {
                Some(Ok((n, source))) => {
                    receive(
                        &config,
                        sessions,
                        &mut claims,
                        arrived,
                        sockets,
                        &transport,
                        &stats,
                        &mut work,
                        #[cfg(any(test, feature = "fixtures"))]
                        &hooks,
                        &buf[..n],
                        source,
                    )
                    .await;
                }
                // See rule 6: an ICMP port-unreachable about a peer that
                // went away says nothing about this socket's health.
                Some(Err(ref e)) if e.kind() == std::io::ErrorKind::ConnectionReset => {
                    stats.note_udp_conn_reset();
                }
                Some(Err(ref e)) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Some(Err(e)) => {
                    tracing::debug!(error = %e, "rtc socket read error");
                    break;
                }
                None => break, // timed out or woken: on to the pump
            }
            if nth < READ_QUANTUM_PER_TURN {
                let (next, from) = sockets.try_recv_from(&mut buf, arrived);
                (read, arrived) = (Some(next), from);
            }
        }
    }

    // Teardown is `SessionTable::drop`, below — one implementation
    // for the cooperative exit and the aborted one.
    drop(table);
}

/// The STUN-only socket's loop: answer uncredentialed binding
/// requests, and carry nothing else.
///
/// No session ever reads or writes this socket — it is not passed to
/// any `Rtc`, never appears as a host candidate, and never receives
/// a session's outbound packet. That is the whole point of it: a
/// leaf can point `iceServers` here without libwebrtc's
/// `UDPPort::OnReadPacket` consuming the anchor's connectivity
/// checks as STUN-server responses.
///
/// A **credentialed** binding request (an ICE connectivity check) is
/// ignored: no session on this socket could have negotiated those
/// credentials, and an unauthenticated response is something the
/// asking ICE agent must discard anyway.
async fn stun_only_loop(
    socket: UdpSocket,
    shutdown: Arc<AtomicBool>,
    done: tokio::sync::watch::Sender<bool>,
) {
    // Same shape as `SessionTable` (H1): release the port and
    // publish completion from a guard, so an aborted task does it
    // too.
    let guard = StunSocket {
        socket: Some(socket),
        done,
    };
    let Some(socket) = guard.socket.as_ref() else {
        return;
    };
    let mut buf = vec![0u8; RECV_BUF];

    while !shutdown.load(Ordering::Acquire) {
        match tokio::time::timeout(STUN_POLL_INTERVAL, socket.recv_from(&mut buf)).await {
            Ok(Ok((n, source))) => {
                let datagram = &buf[..n];
                if stun::is_binding_request(datagram) && !stun::has_username(datagram) {
                    answer_binding_request(socket, datagram, source).await;
                }
            }
            // Rule 6: an ICMP port-unreachable about a client that
            // went away says nothing about this socket's health, and
            // on Windows it fails the *next* `recv_from`.
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Ok(Err(e)) => {
                tracing::debug!(error = %e, "rtc stun socket read error");
            }
            Err(_) => {} // read timeout: re-check the shutdown flag
        }
    }

    drop(guard);
}

/// Releases the STUN-only socket and **records** its release,
/// whether [`stun_only_loop`] exits cooperatively or is aborted.
struct StunSocket {
    socket: Option<UdpSocket>,
    done: tokio::sync::watch::Sender<bool>,
}

impl Drop for StunSocket {
    fn drop(&mut self) {
        drop(self.socket.take());
        // `send_replace`, not `send`: this driver retains no
        // receiver, and `send` neither notifies nor STORES when
        // there is none — so the release of a socket nobody was
        // watching was lost, and a join taken afterwards read
        // `false` for ever. See `TaskRelease`.
        self.done.send_replace(true);
    }
}

/// The driver's session table plus the teardown its `Drop` owns
/// (H1).
///
/// Every remaining session's backlog is discarded and counted, each
/// close is announced to the mesh, and the transport is made
/// terminal so no historical handle can admit another packet. The
/// socket is a separate binding in `driver_loop`, dropped after
/// this one, so the transport contract is settled before the port
/// is free.
struct SessionTable {
    sessions: HashMap<u32, Session>,
    /// The RTC sockets, owned here so teardown order is explicit:
    /// slots closed and counted, transport terminal, **sockets
    /// released**, and only then release recorded. A joiner woken
    /// by `done` therefore always finds the ports free.
    sockets: Option<RtcSockets>,
    transport: Arc<RtcTransport>,
    stats: Arc<RtcStats>,
    closed: mpsc::Sender<RtcPeerId>,
    done: tokio::sync::watch::Sender<bool>,
    /// Witness support only: see `RtcTestHooks::teardown_delay_ms`.
    #[cfg(any(test, feature = "fixtures"))]
    hooks: Arc<RtcTestHooks>,
}

impl Drop for SessionTable {
    fn drop(&mut self) {
        // Before anything is released, so the whole guard is inside
        // the delay and a caller that returns early cannot have
        // seen its effects.
        #[cfg(any(test, feature = "fixtures"))]
        if let Some(delay) = self.hooks.teardown_delay() {
            std::thread::sleep(delay);
        }
        for session in self.sessions.values() {
            let retained = usize::from(session.retry.is_some());
            if retained > 0 {
                self.stats.note_unretained();
            }
            self.transport.close_peer(session.id, retained);
            let _ = self.closed.try_send(session.id);
        }
        // Slots the driver never had a `Session` for — an offer that
        // never opened — are closed here too, and the transport
        // becomes terminal.
        self.transport.shutdown_terminal();
        drop(self.sockets.take());
        // Recorded, not merely signalled: see `StunSocket::drop`.
        self.done.send_replace(true);
    }
}

/// Pump one peer: at most one `Channel::write` per drain.
async fn pump_peer(
    slot: u32,
    sessions: &mut HashMap<u32, Session>,
    sockets: &RtcSockets,
    transport: &Arc<RtcTransport>,
    stats: &Arc<RtcStats>,
    work: &mut Work,
    #[cfg(any(test, feature = "fixtures"))] hooks: &Arc<RtcTestHooks>,
) {
    // The quantum: a busy peer gets a bounded share of this turn, not
    // the whole of it (R6).
    for _ in 0..WRITE_QUANTUM_PER_TURN {
        let Some(session) = sessions.get_mut(&slot) else {
            return;
        };
        if !session.open || session.closed {
            return;
        }
        let Some(cid) = session.cid else { return };

        let packet = match session.retry.take() {
            Some(p) => {
                stats.note_unretained();
                p
            }
            None => match transport.pop(slot) {
                Some(p) => p,
                None => return,
            },
        };

        // **A lossy packet is never retained** (`net_wire::carrier`): it
        // goes out on the lossy channel now, or it is dropped and
        // counted — a stale position is worth nothing, and retaining it
        // would rebuild the head-of-line blocking the channel avoids.
        // Without a lossy channel it rides the reliable one below.
        if let Some(lossy_cid) = session.lossy_cid {
            if net_wire::carrier::rides_lossy_carrier(&packet) {
                match session
                    .rtc
                    .channel(lossy_cid)
                    .map(|mut c| c.write(true, &packet))
                {
                    Some(Ok(true)) => stats.note_lossy_written(),
                    _ => stats.note_lossy_dropped(),
                }
                drain_session(
                    session,
                    sockets,
                    transport,
                    stats,
                    work,
                    #[cfg(any(test, feature = "fixtures"))]
                    hooks,
                )
                .await;
                if sessions.get(&slot).is_some_and(|s| s.closed) {
                    return;
                }
                continue;
            }
        }

        // Publish the reading this write is about to invalidate: that
        // is what bounds the advisory's staleness to one packet
        // (S0b §4b measured max 8 089 B, mean 3 235 B).
        let Some(mut channel) = session.rtc.channel(cid) else {
            // The channel vanished between drains; the packet is
            // still ours, so retain it for the close accounting.
            stats.note_retained();
            session.retry = Some(packet);
            session.closed = true;
            work.touched.push(slot);
            return;
        };
        let amount = channel.buffered_amount();
        transport.publish_buffered(session.id.slot, amount);

        #[cfg(any(test, feature = "fixtures"))]
        let forced_false = hooks.write_forced_false();
        #[cfg(not(any(test, feature = "fixtures")))]
        let forced_false = false;
        let wrote = if forced_false {
            // The injected post-acceptance refusal: the precheck
            // above passed, so this is the path that must retain
            // rather than drop.
            Ok(false)
        } else {
            channel.write(true, &packet)
        };
        match wrote {
            Ok(true) => {
                stats.note_written();
            }
            Ok(false) => {
                // Rule 4: retain, stop this peer's pump for the
                // iteration, and let admission do the refusing.
                stats.note_write_false();
                stats.note_retained();
                session.retry = Some(packet);
                drain_session(
                    session,
                    sockets,
                    transport,
                    stats,
                    work,
                    #[cfg(any(test, feature = "fixtures"))]
                    hooks,
                )
                .await;
                return;
            }
            Err(e) => {
                tracing::debug!(error = %e, "rtc channel write failed; closing session");
                stats.note_retained();
                session.retry = Some(packet);
                session.closed = true;
                work.touched.push(slot);
                return;
            }
        }
        drain_session(
            session,
            sockets,
            transport,
            stats,
            work,
            #[cfg(any(test, feature = "fixtures"))]
            hooks,
        )
        .await;
        if sessions.get(&slot).is_some_and(|s| s.closed) {
            return;
        }
    }
}

/// Rule 2: drain to `Output::Timeout` after every mutation.
async fn drain_session(
    session: &mut Session,
    sockets: &RtcSockets,
    transport: &Arc<RtcTransport>,
    stats: &Arc<RtcStats>,
    work: &mut Work,
    #[cfg(any(test, feature = "fixtures"))] hooks: &Arc<RtcTestHooks>,
) {
    work.touched.push(session.id.slot);
    loop {
        match session.rtc.poll_output() {
            Ok(Output::Timeout(t)) => {
                session.timeout = t;
                return;
            }
            Ok(Output::Transmit(t)) => {
                session.last_transmit = Some(t.destination);
                // Injected PRE-SCTP loss: the datagram never leaves
                // the socket, so the peer's SCTP never sees the
                // chunk. A reliable DataChannel retransmits it; a
                // `maxRetransmits: 0` one does not — which is the
                // difference the `ChannelData` injector above
                // cannot express, because by then SCTP has already
                // delivered.
                #[cfg(any(test, feature = "fixtures"))]
                if hooks.drop_this_raw_egress(&t.contents) {
                    continue;
                }
                // The send result is NOT discarded. A datagram the
                // kernel refuses — no route, EPERM from a firewall,
                // an address the socket's namespace cannot reach —
                // is indistinguishable at the peer from a packet
                // that was never generated, and str0m will happily
                // go on nominating a pair whose every transmit
                // failed. That is the one boundary between "the
                // engine answered" and "the answer left the host".
                // Boundaries 5 and 6, per transaction: a STUN reply
                // the engine generated, and whether it actually left
                // the host. The transaction id ties it back to the
                // request logged on ingress, so one check can be
                // followed across every boundary without a browser
                // counter in the argument. Non-STUN egress (DTLS,
                // SCTP) is not traced: it only exists once ICE has
                // already succeeded.
                let reply_tid = (t.contents.len() >= 12
                    && t.contents[4..8] == [0x21, 0x12, 0xa4, 0x42])
                .then(|| {
                    (
                        u16::from_be_bytes([t.contents[0], t.contents[1]]),
                        u32::from_be_bytes([
                            t.contents[8],
                            t.contents[9],
                            t.contents[10],
                            t.contents[11],
                        ]),
                    )
                });
                match sockets
                    .for_destination(t.destination)
                    .socket
                    .send_to(&t.contents, t.destination)
                    .await
                {
                    Err(e) => tracing::debug!(
                        destination = %t.destination,
                        bytes = t.contents.len(),
                        error = %e,
                        "an RTC datagram could not be sent"
                    ),
                    Ok(sent) => {
                        if let Some((kind, tid)) = reply_tid {
                            tracing::debug!(
                                destination = %t.destination,
                                stun_type = format!("{kind:04x}"),
                                tid = format!("{tid:08x}"),
                                bytes = sent,
                                "a STUN message left the socket"
                            );
                        }
                    }
                }
            }
            Ok(Output::Event(event)) => match event {
                Event::ChannelOpen(cid, label)
                    if label == net_wire::carrier::LOSSY_CHANNEL_LABEL =>
                {
                    session.lossy_cid = Some(cid);
                }
                Event::ChannelOpen(cid, _label) => {
                    session.cid = Some(cid);
                    session.open = true;
                    let reliable = session.rtc.channel(cid).is_some_and(|channel| {
                        channel
                            .config()
                            .is_some_and(|config| config.reliability == Reliability::Reliable)
                    });
                    transport.publish_reliable(session.id.slot, reliable);
                    for waiter in session.open_waiters.drain(..) {
                        let _ = waiter.send(Ok(()));
                    }
                }
                Event::ChannelData(data) => {
                    let lossy = session.lossy_cid == Some(data.id);
                    if lossy {
                        stats.note_lossy_ingress();
                    }
                    // Injected DataChannel loss. With
                    // `maxRetransmits: 0` SCTP will not recover it,
                    // which is the point: `reliability.rs` is the
                    // only mechanism that can.
                    #[cfg(any(test, feature = "fixtures"))]
                    if hooks.drop_this_ingress(&data.data) {
                        continue;
                    }
                    // Rule 5: never block the driver.
                    work.ingress
                        .deliver(session, Bytes::from(data.data), lossy, stats);
                }
                Event::ChannelClose(id) if session.lossy_cid == Some(id) => {
                    // Lossy packets fall back to the reliable channel.
                    session.lossy_cid = None;
                }
                Event::ChannelClose(_) => {
                    session.open = false;
                    session.closed = true;
                }
                Event::IceConnectionStateChange(state) => {
                    session.lost_by = match state {
                        IceConnectionState::Disconnected => Some(Instant::now() + ICE_LOST_GRACE),
                        _ => None,
                    };
                }
                Event::Connected => {}
                _ => {}
            },
            Err(e) => {
                tracing::debug!(error = %e, "rtc poll_output failed; closing session");
                session.closed = true;
                let _ = transport;
                return;
            }
        }
    }
}

/// The driver's refusal when it already holds
/// [`RtcConfig::max_peers`] sessions. Named so a caller can tell "this
/// node is full" from every other reason an offer fails.
pub const MAX_PEERS_REACHED: &str = "rtc: max_peers reached";

/// Remove dead sessions, bumping the generation and counting whatever
/// was still owed.
fn reap(
    sessions: &mut HashMap<u32, Session>,
    transport: &Arc<RtcTransport>,
    stats: &Arc<RtcStats>,
    work: &mut Work,
    closed: &mpsc::Sender<RtcPeerId>,
) {
    for slot in std::mem::take(&mut work.finished) {
        // The slot may have a new session since.
        if !sessions.get(&slot).is_some_and(Session::is_finished) {
            continue;
        }
        let Some(mut session) = sessions.remove(&slot) else {
            continue;
        };
        work.forget(&session, stats);
        let retained = usize::from(session.retry.take().is_some());
        if retained > 0 {
            stats.note_unretained();
        }
        transport.close_peer(session.id, retained);
        for waiter in session.open_waiters.drain(..) {
            let _ = waiter.send(Err("rtc session closed before the channel opened".into()));
        }
        // R3-E: tell the mesh, which owns peer removal. Bounded and
        // non-blocking like every other driver output — a full
        // notification channel cannot be allowed to stall the
        // driver. H3: a `try_send` that fails is no longer a
        // discarded fact. The close is recorded on the slot and
        // re-offered on a later turn, so an exact lifetime's removal
        // does not depend on the failure detector noticing.
        if closed.try_send(session.id).is_err() {
            transport.mark_pending_eviction(session.id);
            stats.note_close_notify_deferred();
        }
    }
}

/// The bare STUN responder: answer one binding request, reporting
/// the sender's own address back to it. Returns whether a response
/// went out.
///
/// One implementation, shared by the RTC socket's dispatch and the
/// STUN-only socket, so the two cannot drift. Counting is the
/// caller's: `RtcStats::stun_binding_requests` is specifically "a
/// peer aimed at our published `rtc_addr`" (R8), which the
/// STUN-only socket's traffic is not.
async fn answer_binding_request(socket: &UdpSocket, datagram: &[u8], source: SocketAddr) -> bool {
    // `None` when the datagram is not a binding request, so no
    // caller can accidentally answer arbitrary traffic.
    let Some(response) = stun::binding_response(datagram, source) else {
        return false;
    };
    let _ = socket.send_to(&response, source).await;
    true
}

/// Which session last claimed traffic from each address.
///
/// Asking every session about every datagram made an anchor's receive cost
/// grow with its sessions. Once a connection is up its data comes from one
/// address, so the session that claimed the last datagram from there is asked
/// first. It IS asked: a stale entry costs one question, never a misroute.
///
/// STUN always asks every session. A connectivity check names its session by
/// its credentials, and a check for a new session may come from an address an
/// old one still claims.
#[derive(Default)]
struct Claims {
    by_source: HashMap<SocketAddr, u32>,
}

impl Claims {
    /// Entries kept before starting over. Only a claimed address gets one.
    const MAX: usize = 4_096;

    /// The session among `slots` that `accepts` this datagram.
    fn claimant(
        &mut self,
        source: SocketAddr,
        datagram: &[u8],
        mut slots: impl Iterator<Item = u32>,
        accepts: impl Fn(u32) -> bool,
    ) -> Option<u32> {
        // RFC 7983: a first byte of 0 to 3 is STUN.
        let stun = datagram.first().is_none_or(|b| *b < 4);
        if !stun {
            if let Some(slot) = self.by_source.get(&source).copied() {
                if accepts(slot) {
                    return Some(slot);
                }
            }
        }
        let found = slots.find(|slot| accepts(*slot));
        match found {
            Some(slot) => {
                if self.by_source.len() >= Self::MAX {
                    self.by_source.clear();
                }
                self.by_source.insert(source, slot);
            }
            None => {
                self.by_source.remove(&source);
            }
        }
        found
    }
}

/// Route one datagram: STUN first (it is not str0m's), then the
/// session that claims it.
#[expect(
    clippy::too_many_arguments,
    reason = "one call site; the alternative is a parameter struct that exists only for this call"
)]
async fn receive(
    config: &RtcConfig,
    sessions: &mut HashMap<u32, Session>,
    claims: &mut Claims,
    arrived: &RtcSocket,
    sockets: &RtcSockets,
    transport: &Arc<RtcTransport>,
    stats: &Arc<RtcStats>,
    work: &mut Work,
    #[cfg(any(test, feature = "fixtures"))] hooks: &Arc<RtcTestHooks>,
    datagram: &[u8],
    source: SocketAddr,
) {
    // R4-A: an **uncredentialed** binding request is a gathering
    // request and nothing else — no session negotiated it, so there
    // is nothing to intercept. A request carrying `USERNAME` is an
    // ICE connectivity check and belongs to whichever session
    // negotiated those credentials; it goes to `Rtc::accepts` first,
    // and reaches the bare responder only if no session claims it.
    if config.serve_stun && stun::is_binding_request(datagram) && !stun::has_username(datagram) {
        if answer_binding_request(&arrived.socket, datagram, source).await {
            // R8: a peer aiming at our published `rtc_addr` is
            // observable here, and nowhere else — an ICE check
            // carries `USERNAME` and never reaches this arm, and the
            // STUN-only socket is a different published endpoint.
            stats.note_stun_binding_request();
        }
        return;
    }

    let Ok(contents) = datagram.try_into() else {
        return;
    };
    let input = Input::Receive(
        Instant::now(),
        Receive {
            proto: Protocol::Udp,
            source,
            destination: arrived.advertised,
            contents,
        },
    );

    // R4-A: **sessions first, STUN second.** An ICE connectivity
    // check *is* a STUN Binding Request, so answering every Binding
    // Request before asking the sessions meant a node with
    // `serve_stun` intercepted its own (and its peers') ICE checks
    // and could never finish a session. `Rtc::accepts` is the real
    // discriminator: it matches the request's ICE credentials
    // (USERNAME/MESSAGE-INTEGRITY) against the session that
    // negotiated them. Only a request **no session claims** is an
    // unsolicited gathering request, and only that one is answered by
    // the bare responder.
    // R4-A trace, per TRANSACTION. Kyra's boundary list for the
    // Chromium NAT rows: request received → parsed → accepted by the
    // correct live session → authenticated response generated → sent.
    // Each boundary below records its own outcome, keyed by the
    // transaction's first four bytes, so one check can be followed
    // end to end without a browser counter in the argument and
    // without a credential in the log. The id prefix is opaque: it
    // identifies, it does not authenticate.
    let credentialed_check = stun::is_binding_request(datagram) && stun::has_username(datagram);
    let tid = if credentialed_check && datagram.len() >= 12 {
        Some(u32::from_be_bytes([
            datagram[8],
            datagram[9],
            datagram[10],
            datagram[11],
        ]))
    } else {
        None
    };

    let target = claims.claimant(source, datagram, sessions.keys().copied(), |slot| {
        sessions
            .get(&slot)
            .is_some_and(|s| !s.closed && s.rtc.accepts(&input))
    });
    let Some(slot) = target else {
        if config.serve_stun && stun::is_binding_request(datagram) {
            // A binding request carrying USERNAME that NO session
            // claims is the interesting case: it is an ICE check
            // addressed to credentials this anchor does not
            // recognise, and answering it as a gathering request
            // tells the peer nothing it can use. Name it — a check
            // that is silently unclaimed is indistinguishable, from
            // the peer's side, from a dropped packet.
            let credentialed = stun::has_username(datagram);
            if credentialed {
                tracing::debug!(
                    %source,
                    sessions = sessions.len(),
                    "an ICE connectivity check no session claimed"
                );
            }
            if answer_binding_request(&arrived.socket, datagram, source).await && !credentialed {
                // R8's counter is "a peer using us as their STUN
                // server" — unsolicited GATHERING requests only
                // (stats.rs: "ICE checks … are not counted here").
                // Counting unclaimed ICE checks here too inflated
                // the telemetry in proportion to failed ICE
                // attempts.
                stats.note_stun_binding_request();
            }
        }
        return;
    };
    let Some(session) = sessions.get_mut(&slot) else {
        return;
    };
    // Boundary 3: which live session claimed it. `accepts` matches the
    // request's ICE credentials, so this names the session that owns
    // them — the thing a "no such dialog" string could not.
    if let Some(tid) = tid {
        tracing::debug!(
            %source,
            slot,
            tid = format!("{tid:08x}"),
            "ICE check claimed by a live session"
        );
    }
    // DTLS only (RFC 7983), which here carries nothing but SCTP: ICE keeps
    // the path alive meanwhile.
    if work.ingress.is_over(session) && matches!(datagram.first(), Some(20..=63)) {
        return;
    }
    // Boundary 4: the engine's verdict on the parsed datagram.
    if let Err(e) = session.rtc.handle_input(input) {
        tracing::debug!(%source, slot, error = %e, "str0m refused a datagram; closing the session");
        session.closed = true;
    } else if let Some(tid) = tid {
        tracing::debug!(slot, tid = format!("{tid:08x}"), "str0m accepted the check");
    }
    // Boundary 5 and 6 are inside `drain_session`: it is what polls
    // the response out of the engine and puts it on the socket, and
    // it reports a refused send.
    drain_session(
        session,
        sockets,
        transport,
        stats,
        work,
        #[cfg(any(test, feature = "fixtures"))]
        hooks,
    )
    .await;
}

#[expect(
    clippy::too_many_arguments,
    reason = "the signalling handler mutates the same state set the loop owns; a struct would only rename the arguments"
)]
async fn handle_signal(
    config: &RtcConfig,
    sessions: &mut HashMap<u32, Session>,
    sockets: &RtcSockets,
    transport: &Arc<RtcTransport>,
    stats: &Arc<RtcStats>,
    work: &mut Work,
    #[cfg(any(test, feature = "fixtures"))] hooks: &Arc<RtcTestHooks>,
    closed: &mpsc::Sender<RtcPeerId>,
    signal: RtcSignal,
) {
    match signal {
        RtcSignal::CreateOffer { reply } => {
            if sessions.len() >= config.max_peers {
                let _ = reply.send(Err(MAX_PEERS_REACHED.into()));
                return;
            }
            let mut session = match new_session(config, transport, sockets) {
                Ok(s) => s,
                Err(e) => {
                    let _ = reply.send(Err(format!("rtc: {e}")));
                    return;
                }
            };
            let mut api = session.rtc.sdp_api();
            // §3: one DataChannel, unordered, zero retransmits — the
            // reliability that matters is `reliability.rs`'s, and two
            // retransmit mechanisms in series is worse than one.
            api.add_channel_with_config(ChannelConfig {
                label: net_wire::carrier::RELIABLE_CHANNEL_LABEL.to_string(),
                ordered: false,
                reliability: Reliability::MaxRetransmits { retransmits: 0 },
                negotiated: None,
                protocol: String::new(),
            });
            // The lossy carrier (`net_wire::carrier`), for packets their
            // sender stamped LOSSY.
            api.add_channel_with_config(ChannelConfig {
                label: net_wire::carrier::LOSSY_CHANNEL_LABEL.to_string(),
                ordered: false,
                reliability: Reliability::MaxRetransmits { retransmits: 0 },
                negotiated: None,
                protocol: String::new(),
            });
            match api.apply() {
                Some((offer, pending)) => {
                    session.pending = Some(pending);
                    let id = session.id;
                    let sdp = offer.to_sdp_string();
                    drain_session(
                        &mut session,
                        sockets,
                        transport,
                        stats,
                        work,
                        #[cfg(any(test, feature = "fixtures"))]
                        hooks,
                    )
                    .await;
                    sessions.insert(id.slot, session);
                    let _ = reply.send(Ok((id, sdp)));
                }
                None => {
                    transport.close_peer(session.id, 0);
                    let _ = reply.send(Err("rtc: no changes to apply".into()));
                }
            }
        }
        RtcSignal::AcceptOffer { offer_sdp, reply } => {
            if sessions.len() >= config.max_peers {
                let _ = reply.send(Err(MAX_PEERS_REACHED.into()));
                return;
            }
            let offer = match SdpOffer::from_sdp_string(&offer_sdp) {
                Ok(o) => o,
                Err(e) => {
                    let _ = reply.send(Err(format!("rtc: bad offer: {e}")));
                    return;
                }
            };
            let mut session = match new_session(config, transport, sockets) {
                Ok(s) => s,
                Err(e) => {
                    let _ = reply.send(Err(format!("rtc: {e}")));
                    return;
                }
            };
            match session.rtc.sdp_api().accept_offer(offer) {
                Ok(answer) => {
                    let id = session.id;
                    let sdp = answer.to_sdp_string();
                    drain_session(
                        &mut session,
                        sockets,
                        transport,
                        stats,
                        work,
                        #[cfg(any(test, feature = "fixtures"))]
                        hooks,
                    )
                    .await;
                    sessions.insert(id.slot, session);
                    let _ = reply.send(Ok((id, sdp)));
                }
                Err(e) => {
                    transport.close_peer(session.id, 0);
                    let _ = reply.send(Err(format!("rtc: accept_offer: {e}")));
                }
            }
        }
        RtcSignal::AcceptAnswer {
            peer,
            answer_sdp,
            reply,
        } => {
            let Some(session) = session_for(sessions, peer) else {
                let _ = reply.send(Err(STALE_HANDLE.into()));
                return;
            };
            let answer = match SdpAnswer::from_sdp_string(&answer_sdp) {
                Ok(a) => a,
                Err(e) => {
                    let _ = reply.send(Err(format!("rtc: bad answer: {e}")));
                    return;
                }
            };
            let Some(pending) = session.pending.take() else {
                let _ = reply.send(Err("rtc: no pending offer".into()));
                return;
            };
            match session.rtc.sdp_api().accept_answer(pending, answer) {
                Ok(()) => {
                    drain_session(
                        session,
                        sockets,
                        transport,
                        stats,
                        work,
                        #[cfg(any(test, feature = "fixtures"))]
                        hooks,
                    )
                    .await;
                    let _ = reply.send(Ok(()));
                }
                Err(e) => {
                    session.closed = true;
                    work.touched.push(peer.slot);
                    let _ = reply.send(Err(format!("rtc: accept_answer: {e}")));
                }
            }
        }
        RtcSignal::SelectedPair { peer, reply } => {
            // An unnamed socket cannot report a local half; the
            // unspecified address says "not known" without panicking
            // on a path an operator is only observing.
            let answer = session_for(sessions, peer).and_then(|session| {
                let remote = session.last_transmit?;
                // The local half is the socket this pair's traffic
                // leaves through, which on a dual-stack anchor is the
                // one of the remote's family.
                let socket_addr = sockets
                    .for_destination(remote)
                    .socket
                    .local_addr()
                    .unwrap_or(std::net::SocketAddr::new(
                        std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
                        0,
                    ));
                let learned = if session.signalled_remotes.contains(&remote) {
                    "signalled"
                } else {
                    "peer-reflexive"
                };
                Some((socket_addr, remote, learned))
            });
            let _ = reply.send(answer);
        }
        RtcSignal::RemoteCandidate {
            peer,
            candidate,
            reply,
        } => {
            let Some(session) = session_for(sessions, peer) else {
                let _ = reply.send(Err(STALE_HANDLE.into()));
                return;
            };
            match Candidate::from_sdp_string(&candidate) {
                Ok(c) => {
                    if let Some(addr) = c.addr().into() {
                        let addr: std::net::SocketAddr = addr;
                        if !session.signalled_remotes.contains(&addr) {
                            session.signalled_remotes.push(addr);
                        }
                    }
                    session.rtc.add_remote_candidate(c);
                    drain_session(
                        session,
                        sockets,
                        transport,
                        stats,
                        work,
                        #[cfg(any(test, feature = "fixtures"))]
                        hooks,
                    )
                    .await;
                    let _ = reply.send(Ok(()));
                }
                Err(e) => {
                    let _ = reply.send(Err(format!("rtc: bad candidate: {e}")));
                }
            }
        }
        RtcSignal::AwaitOpen { peer, reply } => {
            match session_for(sessions, peer) {
                Some(session) if session.open => {
                    let _ = reply.send(Ok(()));
                }
                Some(session) => session.open_waiters.push(reply),
                None => {
                    let _ = reply.send(Err(STALE_HANDLE.into()));
                }
            };
        }
        RtcSignal::Close { peer } => {
            // R3-C: a handle from a previous lifetime of this slot
            // must not be able to evict its successor. With slots
            // recycled (R3-D) that is no longer theoretical.
            if let Some(session) = session_for(sessions, peer) {
                session.closed = true;
                work.finished.push(peer.slot);
            }
            reap(sessions, transport, stats, work, closed);
        }
    }
}

/// What every signal arm says to a handle that is not the live
/// incarnation of its slot.
const STALE_HANDLE: &str = "rtc: unknown session (stale or wrong-generation handle)";

/// Resolve a signal's handle to the session **only** when the handle
/// names the live incarnation. Looking up by `slot` alone let a
/// wrong-generation `Close` kill a live successor and a
/// wrong-generation `AwaitOpen` report someone else's open (R3-C).
fn session_for(sessions: &mut HashMap<u32, Session>, peer: RtcPeerId) -> Option<&mut Session> {
    sessions.get_mut(&peer.slot).filter(|s| s.id == peer)
}

/// A fresh `Rtc` whose ICE agent already has a clock.
///
/// str0m's ICE agent (`is`) reports **no** timeout until its first
/// `handle_timeout` — it has no "now" to schedule against — and str0m
/// only calls that from `Input::Timeout`. This driver feeds
/// `Input::Timeout` only when a session's reported timeout is due, so
/// without a first tick an engine whose only pending work is ICE
/// sleeps forever: after `accept_offer` the answerer reported a
/// deadline ~10 years out and never sent a connectivity check.
///
/// Under str0m 0.24 an unrelated ~1 s timer happened to deliver that
/// first tick; 0.25 does not, which is what broke the natsim
/// NAT'd-anchor rows. Against an open network the answerer still
/// connected, because the offerer's checks reached it and the replies
/// drove it. Behind an address-restricted NAT nothing reaches the
/// answerer until it has sent first, so it never connected.
///
/// One `Input::Timeout(now)` at creation gives the agent its clock, so
/// every later `poll_output` schedules the first check as soon as pairs
/// exist. It cannot fail on a fresh engine; an error would surface at
/// the first real input anyway. Rule 2 still holds: the tick is
/// drained, and on an engine with no candidates or SDP the drain can
/// only yield the next `Output::Timeout`.
fn new_rtc(now: Instant) -> Rtc {
    let mut rtc = Rtc::new(now);
    if rtc.handle_input(Input::Timeout(now)).is_ok() {
        while let Ok(output) = rtc.poll_output() {
            if matches!(output, Output::Timeout(_)) {
                break;
            }
        }
    }
    rtc
}

fn new_session(
    config: &RtcConfig,
    transport: &Arc<RtcTransport>,
    sockets: &RtcSockets,
) -> Result<Session, super::transport::RtcError> {
    let mut rtc = new_rtc(Instant::now());
    // One host candidate per family: on a dual-stack anchor the
    // browser pairs with whichever its network can reach.
    for advertised in sockets.advertised() {
        if let Ok(candidate) = Candidate::host(advertised, "udp") {
            rtc.add_local_candidate(candidate);
        }
    }
    // R3-D: this is the recycling allocator now. It can refuse, and a
    // refusal is a real answer — silently reusing an identity is what
    // it exists to prevent.
    let id = transport.open_peer()?;
    Ok(Session {
        rtc,
        id,
        cid: None,
        lossy_cid: None,
        pending: None,
        retry: None,
        held: VecDeque::new(),
        held_bytes: 0,
        last_transmit: None,
        signalled_remotes: Vec::new(),
        timeout: Instant::now(),
        scheduled: None,
        open: false,
        closed: false,
        open_by: Instant::now() + config.ice_deadline,
        lost_by: None,
        open_waiters: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    //! `new_rtc` against the failure it exists for: a native answerer
    //! behind an address-restricted cone NAT (the natsim NAT'd-anchor
    //! rows), modelled in memory with a simulated clock so it runs on
    //! every OS and never flakes on timing.

    use std::collections::HashSet;

    use super::*;

    /// Data from a known address asks one session, STUN asks them all, and a
    /// remembered session that no longer claims the address is replaced.
    #[test]
    fn a_known_address_asks_only_the_session_that_claimed_it() {
        use std::cell::{Cell, RefCell};
        let from: SocketAddr = ANCHOR.parse().expect("addr");
        let (data, stun) = ([23u8, 0, 0], [0u8, 1, 0]);
        let mut claims = Claims::default();
        let owners = RefCell::new(vec![7u32]);
        let asked = Cell::new(0);
        let accepts = |slot: u32| {
            asked.set(asked.get() + 1);
            owners.borrow().contains(&slot)
        };
        let mut ask = |bytes: &[u8]| {
            asked.set(0);
            let found = claims.claimant(from, bytes, 0..10, accepts);
            (found, asked.get())
        };
        assert_eq!(ask(&data), (Some(7), 8), "first seen: in order");
        assert_eq!(ask(&data), (Some(7), 1), "then at once");

        // A new session's check arrives from the same address.
        *owners.borrow_mut() = vec![3, 7];
        assert_eq!(ask(&stun), (Some(3), 4), "STUN never takes the shortcut");
        assert_eq!(ask(&data), (Some(3), 1));

        *owners.borrow_mut() = vec![9];
        assert_eq!(ask(&data), (Some(9), 11), "the old claimant, then all");
        owners.borrow_mut().clear();
        assert_eq!(ask(&data), (None, 11));
        assert_eq!(ask(&data), (None, 10), "and nobody is remembered");
    }

    #[test]
    fn remembered_addresses_are_bounded() {
        let mut claims = Claims::default();
        for port in 0..=Claims::MAX as u16 {
            let from = SocketAddr::from(([10, 0, 0, 1], port));
            assert_eq!(claims.claimant(from, &[23], 0..1, |_| true), Some(0));
            assert!(claims.by_source.len() <= Claims::MAX);
        }
    }

    const ANCHOR: &str = "10.99.0.2:7101";
    const CLIENT: &str = "10.99.0.12:40000";

    /// Datagrams in flight: `(source, destination, contents)`.
    type Wire = Vec<(SocketAddr, SocketAddr, Vec<u8>)>;

    struct Peer {
        rtc: Rtc,
        addr: SocketAddr,
        timeout: Instant,
        open: bool,
    }

    impl Peer {
        fn new(addr: &str, now: Instant) -> Self {
            let addr: SocketAddr = addr.parse().expect("addr");
            let mut rtc = new_rtc(now);
            rtc.add_local_candidate(Candidate::host(addr, "udp").expect("host candidate"));
            Self {
                rtc,
                addr,
                timeout: now,
                open: false,
            }
        }

        /// Rule 2: drain to `Output::Timeout`, collecting transmits.
        fn drain(&mut self, wire: &mut Wire) {
            loop {
                match self.rtc.poll_output().expect("poll_output") {
                    Output::Timeout(t) => {
                        self.timeout = t;
                        return;
                    }
                    Output::Transmit(t) => {
                        wire.push((t.source, t.destination, t.contents.to_vec()));
                    }
                    Output::Event(Event::ChannelOpen(..)) => self.open = true,
                    Output::Event(_) => {}
                }
            }
        }
    }

    /// Offer from the client, answer from the anchor, both drained, as
    /// `RtcSignal::CreateOffer` / `AcceptOffer` / `AcceptAnswer` do.
    fn negotiate(now: Instant) -> (Peer, Peer, Wire) {
        let mut wire = Vec::new();
        let mut client = Peer::new(CLIENT, now);
        let mut api = client.rtc.sdp_api();
        api.add_channel("net".into());
        let (offer, pending) = api.apply().expect("offer");
        client.drain(&mut wire);
        let offer = SdpOffer::from_sdp_string(&offer.to_sdp_string()).expect("offer sdp");

        let mut anchor = Peer::new(ANCHOR, now);
        let answer = anchor
            .rtc
            .sdp_api()
            .accept_offer(offer)
            .expect("accept_offer");
        anchor.drain(&mut wire);
        let answer = SdpAnswer::from_sdp_string(&answer.to_sdp_string()).expect("answer sdp");
        client
            .rtc
            .sdp_api()
            .accept_answer(pending, answer)
            .expect("accept_answer");
        client.drain(&mut wire);
        (client, anchor, wire)
    }

    fn is_binding_request(datagram: &[u8]) -> bool {
        datagram.len() >= 20
            && datagram[..2] == [0x00, 0x01]
            && datagram[4..8] == [0x21, 0x12, 0xa4, 0x42]
    }

    /// The property that broke: with NOTHING arriving from the offerer,
    /// the answerer must still start its own connectivity checks, since
    /// behind a restricted NAT its outbound check is what opens the
    /// mapping the offerer's checks need. Unprimed, str0m 0.25 reported
    /// a deadline ~10 years out after `accept_offer` and never sent one.
    #[test]
    fn an_answerer_sends_its_own_check_with_nothing_inbound() {
        let start = Instant::now();
        let (_client, mut anchor, _wire) = negotiate(start);
        assert!(
            anchor.timeout <= start + Duration::from_secs(5),
            "after accept_offer the answerer must schedule ICE work, not park until {:?} from now",
            anchor.timeout.saturating_duration_since(start),
        );

        let client: SocketAddr = CLIENT.parse().expect("addr");
        let mut wire = Vec::new();
        let mut now = start;
        while now < start + Duration::from_secs(5) {
            now = anchor.timeout.max(now + Duration::from_millis(1));
            anchor
                .rtc
                .handle_input(Input::Timeout(now))
                .expect("timeout");
            anchor.drain(&mut wire);
            if wire
                .iter()
                .any(|(_, dst, data)| *dst == client && is_binding_request(data))
            {
                return;
            }
        }
        panic!("the answerer sent no binding request to the offerer within 5s of simulated time");
    }

    /// End to end through the NAT model: client->anchor datagrams are
    /// dropped until the anchor has sent to that client address (an
    /// address-restricted cone, as `setup.sh` installs for the RTC
    /// port). Both sides must end with an open DataChannel.
    #[test]
    fn a_session_opens_through_an_address_restricted_nat_in_front_of_the_answerer() {
        let start = Instant::now();
        let (mut client, mut anchor, mut wire) = negotiate(start);
        let mut opened: HashSet<SocketAddr> = HashSet::new();
        let deadline = start + Duration::from_secs(30);
        let mut now = start;
        while now < deadline && !(client.open && anchor.open) {
            while !wire.is_empty() {
                for (src, dst, data) in std::mem::take(&mut wire) {
                    let to = if dst == anchor.addr {
                        if !opened.contains(&src) {
                            continue; // unsolicited inbound: dropped by the NAT
                        }
                        &mut anchor
                    } else if dst == client.addr {
                        opened.insert(dst);
                        &mut client
                    } else {
                        continue;
                    };
                    let input = Input::Receive(
                        now,
                        Receive {
                            proto: Protocol::Udp,
                            source: src,
                            destination: dst,
                            contents: data.as_slice().try_into().expect("datagram"),
                        },
                    );
                    to.rtc.handle_input(input).expect("receive");
                    to.drain(&mut wire);
                }
            }
            now = client
                .timeout
                .min(anchor.timeout)
                .max(now + Duration::from_millis(1))
                .min(deadline);
            for peer in [&mut client, &mut anchor] {
                if peer.timeout <= now {
                    peer.rtc.handle_input(Input::Timeout(now)).expect("timeout");
                    peer.drain(&mut wire);
                }
            }
        }
        assert!(
            client.open && anchor.open,
            "the DataChannel must open behind the answerer's restricted NAT within 30s of \
             simulated time (client open: {}, anchor open: {})",
            client.open,
            anchor.open,
        );
    }

    /// One reliable, ordered channel to a driver over a real socket, as a
    /// browser opens it.
    struct Browser {
        rtc: Rtc,
        socket: UdpSocket,
        cid: Option<ChannelId>,
        timeout: Instant,
    }

    impl Browser {
        async fn connect(driver: &RtcDriverHandle) -> Self {
            let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let mut rtc = new_rtc(Instant::now());
            let host = Candidate::host(socket.local_addr().expect("addr"), "udp");
            rtc.add_local_candidate(host.expect("candidate"));
            let mut api = rtc.sdp_api();
            api.add_channel(net_wire::carrier::RELIABLE_CHANNEL_LABEL.into());
            let (offer, pending) = api.apply().expect("offer");
            let (_, answer) = driver
                .accept_offer(offer.to_sdp_string())
                .await
                .expect("accept_offer");
            let answer = SdpAnswer::from_sdp_string(&answer).expect("answer");
            rtc.sdp_api()
                .accept_answer(pending, answer)
                .expect("accept_answer");
            let mut browser = Self {
                rtc,
                socket,
                cid: None,
                timeout: Instant::now(),
            };
            let deadline = Instant::now() + Duration::from_secs(10);
            while browser.cid.is_none() {
                assert!(Instant::now() < deadline, "the channel must open");
                browser.turn().await;
            }
            browser
        }

        async fn drain(&mut self) {
            loop {
                match self.rtc.poll_output().expect("poll_output") {
                    Output::Timeout(t) => {
                        self.timeout = t;
                        return;
                    }
                    Output::Transmit(t) => {
                        let _ = self.socket.send_to(&t.contents, t.destination).await;
                    }
                    Output::Event(Event::ChannelOpen(cid, _)) => self.cid = Some(cid),
                    Output::Event(_) => {}
                }
            }
        }

        /// Handle one datagram, or the timers after at most 5 ms.
        async fn turn(&mut self) {
            self.drain().await;
            let mut buf = [0u8; RECV_BUF];
            let read = self.socket.recv_from(&mut buf);
            if let Ok(Ok((n, source))) = tokio::time::timeout(MAX_POLL_INTERVAL, read).await {
                let input = Input::Receive(
                    Instant::now(),
                    Receive {
                        proto: Protocol::Udp,
                        source,
                        destination: self.socket.local_addr().expect("addr"),
                        contents: buf[..n].try_into().expect("datagram"),
                    },
                );
                self.rtc.handle_input(input).expect("receive");
                self.drain().await;
            }
            if self.timeout <= Instant::now() {
                self.rtc
                    .handle_input(Input::Timeout(Instant::now()))
                    .expect("timeout");
                self.drain().await;
            }
        }

        fn write(&mut self, packet: &[u8]) -> bool {
            let cid = self.cid.expect("open");
            let mut channel = self.rtc.channel(cid).expect("channel");
            channel.write(true, packet).expect("write")
        }
    }

    /// The node's input is full and nobody reads it. SCTP has delivered what
    /// arrives, so the driver holds a bounded part and leaves the rest with
    /// the sender, and all of it arrives in order once there is room.
    #[tokio::test]
    async fn a_full_input_slows_the_sender_and_loses_nothing() {
        const PACKETS: u32 = 400;
        const BYTES: usize = 4 * 1024;
        let (tx, mut input) = mpsc::channel(4);
        let (closed, _closed) = mpsc::channel(4);
        let stats = Arc::new(RtcStats::default());
        let config = RtcConfig::new().with_bind_addr("127.0.0.1:0".parse().expect("addr"));
        let driver = RtcDriver::spawn(
            config,
            "127.0.0.1:0".parse().expect("addr"),
            Arc::clone(&stats),
            tx,
            closed,
        )
        .await
        .expect("driver");
        let mut browser = Browser::connect(&driver).await;
        let peer = RtcPeerId {
            slot: 0,
            generation: 0,
        };
        assert!(driver.transport().is_reliable(peer), "as a browser asks");

        let mut written = 0u32;
        let mut packet = vec![0u8; BYTES];
        let mut offer = |browser: &mut Browser| {
            while written < PACKETS {
                packet[..4].copy_from_slice(&written.to_le_bytes());
                if !browser.write(&packet) {
                    break;
                }
                written += 1;
            }
            written
        };
        let stalled_until = Instant::now() + Duration::from_millis(500);
        let mut accepted = 0;
        while Instant::now() < stalled_until {
            accepted = offer(&mut browser);
            browser.turn().await;
        }
        assert!(
            accepted < PACKETS,
            "a sender nobody reads from must be slowed down"
        );

        let mut next = 0u32;
        let deadline = Instant::now() + Duration::from_secs(60);
        while next < PACKETS {
            assert!(Instant::now() < deadline, "only {next} packets arrived");
            offer(&mut browser);
            browser.turn().await;
            while let Ok((data, _)) = input.try_recv() {
                assert_eq!(data[..4], next.to_le_bytes(), "packet {next} is missing");
                next += 1;
            }
        }
        assert_eq!(stats.ingress_dropped(), 0);
        driver.shutdown_and_join().await;
    }

    /// A turn costs time for the sessions that have something to do, not for
    /// every session there is. Each used to be asked at least every 5 ms.
    #[tokio::test]
    async fn an_idle_session_costs_a_turn_nothing() {
        const SESSIONS: usize = 64;
        let (tx, _input) = mpsc::channel(4);
        let (closed, _closed) = mpsc::channel(4);
        let config = RtcConfig::new().with_bind_addr("127.0.0.1:0".parse().expect("addr"));
        let driver = RtcDriver::spawn(
            config,
            "127.0.0.1:0".parse().expect("addr"),
            Arc::new(RtcStats::default()),
            tx,
            closed,
        )
        .await
        .expect("driver");
        for _ in 0..SESSIONS {
            driver.create_offer().await.expect("offer");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let before = driver.hooks().session_visits();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let visits = driver.hooks().session_visits() - before;
        assert!(
            visits < 10 * SESSIONS as u64,
            "{visits} visits to {SESSIONS} idle sessions in a second"
        );
        driver.shutdown_and_join().await;
    }
}
