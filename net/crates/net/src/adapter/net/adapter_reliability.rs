//! Acknowledgements and retransmission for the point-to-point [`NetAdapter`].
//!
//! [`NetAdapter`]: super::NetAdapter
//!
//! The adapter's packets have always taken a slot in the retransmit window
//! when `light` or `full` was asked for, but nothing acknowledged them, so the
//! window filled after 128 packets a shard and stayed full
//! (PERF_AUDIT_2026_12_23 issue 165). This drives the same reliability layer
//! with the same frames as the mesh does: a cumulative acknowledgement in a
//! [`StreamWindow`], a [`StreamNack`] and [`StreamAckRanges`] for a gap, and a
//! [`StreamReset`] once a packet has been resent as often as it may be.
//!
//! The byte credit in the [`StreamWindow`] is how a slow reader holds a sender
//! back. A receiver whose queue fills acknowledges what it takes but does not
//! report it consumed ([`InboundQueue::consumed_to_report`]), and a sender
//! admits no more once [`STREAM_CREDIT`] or [`LINK_CREDIT`] is out. It has
//! then nothing unacknowledged that it could give up on, so it waits as long
//! as the reader takes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use net_wire::reliability::RetransmitDescriptor;
use net_wire::stream_window::{
    StreamAckRanges, StreamNack, StreamReset, StreamWindow, MAX_ACK_RANGES, SUBPROTOCOL_STREAM_ACK,
    SUBPROTOCOL_STREAM_NACK, SUBPROTOCOL_STREAM_RESET, SUBPROTOCOL_STREAM_WINDOW,
};
use parking_lot::Mutex;
use tokio::sync::Notify;

use super::mesh::{admit_batch, pack_control_events, rebuild_packet, InboundQueue};
use super::protocol::{EventFrame, NackPayload, PacketFlags};
use super::session::{NetSession, CONTROL_STREAM_ID};
use super::transport::NetSocket;
use crate::error::AdapterError;

/// Between two looks for packets whose retransmit timeout has passed.
const TICK: Duration = Duration::from_millis(25);
/// The same while no reliable stream exists: only so that a missed wake-up
/// cannot hold up a shutdown.
const IDLE_TICK: Duration = Duration::from_secs(1);
/// Packets admitted to the retransmit window at a time. No more than the
/// smallest window, so that a batch of any size gets through.
const PACKETS_AT_ONCE: usize = 32;
/// Bytes a stream may have sent that the peer has not reported consumed: as
/// much as a full retransmit window of the largest packets.
const STREAM_CREDIT: u64 = 1 << 20;
/// The same for all streams together. Half of the default inbound queue has
/// room for it.
const LINK_CREDIT: u64 = 16 << 20;
/// Between two repeats of credit given back that the peer has made no use of,
/// after the queue has stopped repeating it.
const REGRANT: Duration = Duration::from_secs(5);

/// What one received packet asks of the task that sends.
#[derive(Default)]
pub(super) struct Feedback {
    /// The reliable stream it arrived on, which is owed an acknowledgement.
    pub owed: Option<u64>,
    /// Packets the peer is missing.
    pub resend: Vec<Arc<RetransmitDescriptor>>,
    /// The peer acknowledged something.
    pub acknowledged: bool,
}

/// The state the receiver, the senders and [`Self::run`] share.
pub(super) struct ReliableLink {
    session: Arc<NetSession>,
    /// Where received events wait for the application.
    inbound: Arc<InboundQueue>,
    /// The streams this side has sent reliable packets on.
    sending: Mutex<BTreeSet<u64>>,
    owed: Mutex<BTreeSet<u64>>,
    resend: Mutex<Vec<Arc<RetransmitDescriptor>>>,
    /// There is something to send.
    wake: Notify,
    /// The retransmit window may have room, or never will again.
    progress: Notify,
    /// Whether any stream is reliable, in either direction.
    active: AtomicBool,
    /// A packet was given up on: the peer lacks it and always will.
    failed: AtomicBool,
}

impl ReliableLink {
    pub fn new(session: Arc<NetSession>, inbound: Arc<InboundQueue>, reliable: bool) -> Self {
        Self {
            session,
            inbound,
            sending: Mutex::default(),
            owed: Mutex::default(),
            resend: Mutex::default(),
            wake: Notify::new(),
            progress: Notify::new(),
            active: AtomicBool::new(reliable),
            failed: AtomicBool::new(false),
        }
    }

    pub fn session(&self) -> &Arc<NetSession> {
        &self.session
    }

    pub fn has_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// The application has read from the queue: give the sender its credit
    /// back if that made room.
    pub fn queue_read(&self) {
        if self.inbound.may_release_credit() {
            self.wake.notify_one();
        }
    }

    /// Take what a received packet asked for.
    pub fn received(&self, feedback: Feedback) {
        if feedback.acknowledged {
            self.progress.notify_waiters();
        }
        if feedback.owed.is_none() && feedback.resend.is_empty() {
            return;
        }
        self.active.store(true, Ordering::Release);
        if let Some(stream_id) = feedback.owed {
            self.owed.lock().insert(stream_id);
        }
        if !feedback.resend.is_empty() {
            self.resend.lock().extend(feedback.resend);
        }
        self.wake.notify_one();
    }

    /// Admit part of a reliable batch, waiting for the peer to acknowledge
    /// earlier packets when the retransmit window is full, and for its reader
    /// when that has fallen behind ([`Self::has_credit`]). How long is the
    /// caller's to bound; it ends by itself when the peer is given up on.
    pub async fn admit(
        &self,
        stream_id: u64,
        packets: &[(Vec<Bytes>, u32)],
    ) -> Result<net_wire::session::TxTicket, AdapterError> {
        let bytes = packets.iter().map(|(_, bytes)| u64::from(*bytes)).sum();
        self.sending.lock().insert(stream_id);
        loop {
            let progress = self.progress.notified();
            tokio::pin!(progress);
            // Listening before looking: an acknowledgement in between counts.
            progress.as_mut().enable();
            if self.has_credit(stream_id, bytes) {
                match admit_batch(&self.session, stream_id, packets) {
                    Err(AdapterError::Backpressure) => {}
                    admitted => return admitted,
                }
            }
            self.check_alive()?;
            // The timeout is for a session that ends without a word.
            let _ = tokio::time::timeout(IDLE_TICK, progress).await;
        }
    }

    /// Whether `bytes` more may go out on `stream_id`, by what the peer has
    /// reported consumed. With nothing out, they may, however many they are.
    /// Streams that ask at the same time can go over by a part each.
    fn has_credit(&self, stream_id: u64, bytes: u64) -> bool {
        let out = |id: u64| {
            self.session.try_stream(id).map_or(0, |stream| {
                let consumed = stream.max_consumed_seen();
                stream.tx_bytes_sent().saturating_sub(consumed)
            })
        };
        let fits = |out: u64, credit| out == 0 || out.saturating_add(bytes) <= credit;
        fits(out(stream_id), STREAM_CREDIT)
            && fits(
                self.sending.lock().iter().map(|&id| out(id)).sum(),
                LINK_CREDIT,
            )
    }

    /// The parts of a batch to [`Self::admit`] one after the other.
    pub fn parts(packets: &[(Vec<Bytes>, u32)]) -> std::slice::Chunks<'_, (Vec<Bytes>, u32)> {
        packets.chunks(PACKETS_AT_ONCE)
    }

    /// Wait until the peer has acknowledged everything sent.
    pub async fn acknowledged(&self) -> Result<(), AdapterError> {
        loop {
            let progress = self.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            if self.has_failed() {
                return Err(gave_up());
            }
            if !self.session.has_unacked() {
                return Ok(());
            }
            self.check_alive()?;
            let _ = tokio::time::timeout(IDLE_TICK, progress).await;
        }
    }

    fn check_alive(&self) -> Result<(), AdapterError> {
        if self.has_failed() {
            return Err(gave_up());
        }
        if !self.session.is_active() {
            return Err(AdapterError::Connection("the session has ended".into()));
        }
        Ok(())
    }

    /// Send what is owed, resend what was lost, and give up on what cannot be
    /// delivered, until `shutdown`.
    pub async fn run(
        self: Arc<Self>,
        socket: Arc<NetSocket>,
        peer_addr: std::net::SocketAddr,
        shutdown: Arc<AtomicBool>,
        shutdown_notify: Arc<Notify>,
    ) {
        let mut ticked = Instant::now();
        // Credit given back, and the total it was given back at.
        let mut regrants = BTreeMap::new();
        let mut regranted = Instant::now();
        while !shutdown.load(Ordering::Acquire) {
            let tick = if self.active.load(Ordering::Acquire) {
                TICK
            } else {
                IDLE_TICK
            };
            tokio::select! {
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(tick.saturating_sub(ticked.elapsed())) => {}
                _ = shutdown_notify.notified() => {}
            }
            let owed = std::mem::take(&mut *self.owed.lock());
            let mut resend = std::mem::take(&mut *self.resend.lock());
            let mut control = Control::default();
            for stream_id in owed {
                self.acknowledge(stream_id, &mut control);
            }
            for (_, stream_id, consumed, ack_seq) in self.inbound.credit_to_release(Instant::now())
            {
                regrants.insert(stream_id, consumed);
                control.window(stream_id, consumed, ack_seq);
            }
            if regranted.elapsed() >= REGRANT {
                regranted = Instant::now();
                self.regrant(&mut regrants, &mut control);
            }
            if ticked.elapsed() >= tick {
                ticked = Instant::now();
                resend.extend(self.session.collect_timed_out_retransmits());
                self.repeat_gaps(&mut control);
                self.give_up(&mut control);
            }

            let pool = self.session.thread_local_pool();
            for packet in control.packets(&self.session) {
                if let Err(e) = socket.send_to(&packet, peer_addr).await {
                    tracing::debug!(error = %e, "acknowledgement send failed");
                }
            }
            for descriptor in resend {
                let packet = rebuild_packet(&mut pool.get(), &descriptor);
                if let Err(e) = socket.send_to(&packet, peer_addr).await {
                    tracing::debug!(error = %e, "retransmit failed");
                }
            }
        }
        // Nothing will be acknowledged any more.
        self.progress.notify_waiters();
    }

    fn acknowledge(&self, stream_id: u64, control: &mut Control) {
        let Some(stream) = self.session.try_stream(stream_id) else {
            return;
        };
        let (ack_seq, nack, ranges) = stream.with_reliability(|r| {
            let nack = r.take_gap_opened().then(|| r.build_nack()).flatten();
            (r.rx_ack_seq(), nack, r.build_ack_ranges(MAX_ACK_RANGES))
        });
        let consumed = stream.rx_credit().consumed();
        drop(stream);
        let reported =
            self.inbound
                .consumed_to_report(&self.session, stream_id, consumed, ack_seq, 0);
        control.window(stream_id, reported, ack_seq);
        control.gap(stream_id, nack, ack_seq, ranges);
    }

    /// Repeat the credit of streams that have not gone on since they were
    /// given it back. A sender with everything acknowledged does not ask, and
    /// would wait for good if every grant had been lost.
    fn regrant(&self, regrants: &mut BTreeMap<u64, u64>, control: &mut Control) {
        if self.inbound.holds_credit() {
            return;
        }
        regrants.retain(|&stream_id, at| {
            let Some(stream) = self.session.try_stream(stream_id) else {
                return false;
            };
            let (consumed, ack_seq) = (
                stream.rx_credit().consumed(),
                stream.with_reliability(|r| r.rx_ack_seq()),
            );
            let waiting = consumed == *at;
            if waiting {
                control.window(stream_id, consumed, ack_seq);
            }
            waiting
        });
    }

    /// Ask again for what is missing: the first request may have been lost,
    /// and with no further arrivals nothing else would ask.
    fn repeat_gaps(&self, control: &mut Control) {
        for gap in self.session.collect_gap_reports(true, MAX_ACK_RANGES) {
            control.gap(gap.stream_id, Some(gap.nack), gap.ack_seq, gap.ranges);
        }
    }

    fn give_up(&self, control: &mut Control) {
        for stream_id in self.session.take_failed_stream_ids() {
            tracing::error!(
                stream_id,
                "a packet was resent as often as it may be and never \
                 acknowledged; nothing more is sent on this shard"
            );
            self.session.latch_send_failed(stream_id);
            control.reset.push(Bytes::copy_from_slice(
                &self.session.stream_reset(stream_id).encode(),
            ));
            self.failed.store(true, Ordering::Release);
            self.progress.notify_waiters();
        }
    }
}

fn gave_up() -> AdapterError {
    AdapterError::Connection("the peer stopped acknowledging; events were not delivered".into())
}

/// Stream-control events waiting to be sent, by kind.
#[derive(Default)]
struct Control {
    window: Vec<Bytes>,
    nack: Vec<Bytes>,
    ranges: Vec<Bytes>,
    reset: Vec<Bytes>,
}

impl Control {
    fn window(&mut self, stream_id: u64, total_consumed: u64, ack_seq: u64) {
        self.window.push(Bytes::copy_from_slice(
            &StreamWindow {
                stream_id,
                total_consumed,
                ack_seq,
            }
            .encode(),
        ));
    }

    fn gap(
        &mut self,
        stream_id: u64,
        nack: Option<NackPayload>,
        ack_seq: u64,
        ranges: Vec<(u64, u64)>,
    ) {
        if let Some(nack) = nack {
            self.nack.push(Bytes::copy_from_slice(
                &StreamNack {
                    stream_id,
                    next_expected: nack.next_expected,
                    missing_bitmap: nack.missing_bitmap,
                }
                .encode(),
            ));
        }
        if !ranges.is_empty() {
            let ranges = StreamAckRanges {
                stream_id,
                ack_seq,
                ranges,
            };
            self.ranges.push(Bytes::from(ranges.encode()));
        }
    }

    fn packets(&self, session: &NetSession) -> Vec<Bytes> {
        let mut packets = Vec::new();
        // The ranges go before the NACK: what they name is not resent.
        for (subprotocol_id, events) in [
            (SUBPROTOCOL_STREAM_WINDOW, &self.window),
            (SUBPROTOCOL_STREAM_ACK, &self.ranges),
            (SUBPROTOCOL_STREAM_NACK, &self.nack),
            (SUBPROTOCOL_STREAM_RESET, &self.reset),
        ] {
            for range in pack_control_events(events, super::protocol::MAX_PAYLOAD_SIZE) {
                packets.push(session.thread_local_pool().get().build_subprotocol(
                    CONTROL_STREAM_ID,
                    session.next_control_tx_seq(),
                    &events[range],
                    PacketFlags::NONE,
                    subprotocol_id,
                ));
            }
        }
        packets
    }
}

/// Apply a stream-control packet from the peer. `None` when `subprotocol_id`
/// is not one, and the packet is the caller's.
pub(super) fn on_control(
    session: &NetSession,
    subprotocol_id: u16,
    event_count: u16,
    payload: &Bytes,
) -> Option<Feedback> {
    let mut feedback = Feedback::default();
    let events = || EventFrame::read_events(payload.clone(), event_count);
    match subprotocol_id {
        SUBPROTOCOL_STREAM_WINDOW => {
            for grant in events().iter().filter_map(|e| StreamWindow::decode(e).ok()) {
                let Some(stream) = session.try_stream(grant.stream_id) else {
                    continue;
                };
                stream.apply_grant(grant.total_consumed, grant.ack_seq);
                feedback.resend.extend(stream.with_reliability(|r| {
                    r.on_ack(grant.ack_seq, stream.current_tx_seq());
                    r.take_resends()
                }));
                feedback.acknowledged = true;
            }
        }
        SUBPROTOCOL_STREAM_ACK => {
            for ack in events()
                .iter()
                .filter_map(|e| StreamAckRanges::decode(e).ok())
            {
                let Some(stream) = session.try_stream(ack.stream_id) else {
                    continue;
                };
                feedback.resend.extend(stream.with_reliability(|r| {
                    r.on_ack_ranges(ack.ack_seq, &ack.ranges, stream.current_tx_seq());
                    r.take_resends()
                }));
                feedback.acknowledged = true;
            }
        }
        SUBPROTOCOL_STREAM_NACK => {
            for nack in events().iter().filter_map(|e| StreamNack::decode(e).ok()) {
                let Some(stream) = session.try_stream(nack.stream_id) else {
                    continue;
                };
                let missing = NackPayload {
                    next_expected: nack.next_expected,
                    missing_bitmap: nack.missing_bitmap,
                };
                feedback
                    .resend
                    .extend(stream.with_reliability(|r| r.on_nack(&missing)));
            }
        }
        SUBPROTOCOL_STREAM_RESET => {
            for reset in events().iter().filter_map(|e| StreamReset::decode(e).ok()) {
                tracing::error!(
                    stream_id = reset.stream_id,
                    "the peer gave up sending on this shard; events were lost"
                );
                session.apply_stream_reset(reset);
            }
        }
        _ => return None,
    }
    Some(feedback)
}
