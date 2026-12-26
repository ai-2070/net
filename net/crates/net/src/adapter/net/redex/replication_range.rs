//! Range sync: pulling a stretch of the leader's log as bytes.
//!
//! A [`SyncResponse`](super::replication::SyncResponse) is one packet, so it
//! can carry neither an event larger than a packet nor more than one packet
//! per round trip. A range request names bytes instead. Seen from a sequence
//! `since_seq`, the log is a byte stream: each event in order as
//! `event_seq (u64 LE) ‖ payload_len (u32 LE) ‖ payload`. The leader answers
//! with as many packets as the requested range needs, and the replica asks
//! again for whatever did not arrive.
//!
//! The stream from a given `since_seq` never changes, since events are never
//! rewritten. So the leader keeps no state between requests, and a byte means
//! the same thing whichever request brought it.
//!
//! The subprotocol transport neither retransmits nor paces. The replica does
//! both: it asks for one window of [`RANGE_WINDOW_BYTES`] at first, and for more
//! at a time, up to [`MAX_WINDOWS`], while they arrive whole. A gap
//! is asked for again as soon as the end of a reply shows it (several at once
//! if there are several), and a timer covers a reply whose end was lost.
//!
//! This module is the pure part: what a leader serves ([`serve_range`]) and
//! how a replica assembles it ([`RangePull`]). Sending, timers and applying
//! are the runtime's.

use std::collections::btree_map::{BTreeMap, Entry};
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Instant;

use super::file::RedexFile;
use super::replication::{
    ChannelId, SyncEvent, SyncNackError, SyncRangePart, SyncRangeRequest, SyncStatePart,
    SYNC_RANGE_PART_MAX_BYTES,
};
use super::replication_catchup::{
    check_join, leader_first_retained, SyncRequestOutcome, CHUNK_MAX_HARD_CEILING_BYTES,
};
use super::store_state::{StateSnapshot, MAX_STATE_BYTES};
use crate::adapter::net::behavior::placement::NodeId;

/// The most stream bytes one request may ask for, and what a replica asks for:
/// about 33 packets, the same amount the blob transfer engine keeps in flight.
pub(super) const RANGE_WINDOW_BYTES: u32 = 256 * 1024;

/// The most windows a pull asks for at once: about 100 packets, which a
/// runtime's priority inbox (128) can hold.
const MAX_WINDOWS: usize = 3;

/// An event's framing in the stream: `event_seq` and `payload_len`.
const RECORD_HEADER_BYTES: usize = 8 + 4;

/// The most gaps asked for at once.
const MAX_GAP_REQUESTS: usize = 16;

/// Times in a row a window may make no progress before the pull is dropped.
const MAX_STALLS: u32 = 6;

/// The leader's side of one range request.
pub(super) enum RangeOutcome {
    /// What to send, in order. Never empty: a range past the end of the log
    /// is answered by one part without bytes.
    Parts(Vec<SyncRangePart>),
    /// Refused; send a `SyncNack` with these fields.
    Nack {
        error_code: SyncNackError,
        leader_first_retained_seq: u64,
        detail: String,
    },
}

/// Read the bytes `request` names, at most `max_bytes` of them.
pub(super) fn serve_range(
    file: &RedexFile,
    request: &SyncRangeRequest,
    expected_channel: ChannelId,
    max_bytes: u32,
) -> RangeOutcome {
    if let Some(SyncRequestOutcome::Nack {
        error_code,
        leader_first_retained_seq,
        detail,
    }) = check_join(
        file,
        request.channel_id,
        request.since_seq,
        request.prefix_digest,
        expected_channel,
    ) {
        return RangeOutcome::Nack {
            error_code,
            leader_first_retained_seq,
            detail,
        };
    }
    let part = |offset: u64, reply_end: u64, bytes: Bytes| SyncRangePart {
        channel_id: expected_channel,
        request_id: request.request_id,
        since_seq: request.since_seq,
        offset,
        reply_end,
        prev_digest: file.chain_digest_before(request.since_seq),
        bytes,
    };
    let next = file.next_seq();
    if request.since_seq >= next {
        let at = request.offset;
        return RangeOutcome::Parts(vec![part(at, at, Bytes::new())]);
    }

    let len = request.len.min(max_bytes).clamp(1, RANGE_WINDOW_BYTES);
    let end = request.offset.saturating_add(u64::from(len));
    let events = file.read_range_covering(
        request.since_seq,
        next,
        request.offset..end,
        RECORD_HEADER_BYTES as u64,
    );
    let refuse = |error_code, detail| RangeOutcome::Nack {
        error_code,
        leader_first_retained_seq: leader_first_retained(file),
        detail,
    };
    if events.first().map(|e| e.entry.seq) != Some(request.since_seq) {
        return refuse(
            SyncNackError::BadRange,
            format!("the event at {} is not retained", request.since_seq),
        );
    }

    // Copy out just `[offset, end)`.
    let mut window = BytesMut::with_capacity(len as usize);
    let mut at = 0u64;
    for (event, seq) in events.iter().zip(request.since_seq..) {
        // A hole (an event that failed its checksum) ends the stream.
        if event.entry.seq != seq {
            break;
        }
        if event.payload.len() as u64 > u64::from(CHUNK_MAX_HARD_CEILING_BYTES) {
            if seq == request.since_seq {
                return refuse(
                    SyncNackError::EventTooLarge,
                    format!(
                        "event at seq {seq} is {} bytes; at most {CHUNK_MAX_HARD_CEILING_BYTES} replicate",
                        event.payload.len()
                    ),
                );
            }
            break;
        }
        let mut header = [0u8; RECORD_HEADER_BYTES];
        (&mut header[..8]).put_u64_le(seq);
        (&mut header[8..]).put_u32_le(event.payload.len() as u32);
        for piece in [&header[..], &event.payload[..]] {
            let piece_end = at + piece.len() as u64;
            let from = request.offset.clamp(at, piece_end) - at;
            let to = end.clamp(at, piece_end) - at;
            window.extend_from_slice(&piece[from as usize..to.max(from) as usize]);
            at = piece_end;
        }
        if at >= end {
            break;
        }
    }

    let mut window = window.freeze();
    let reply_end = request.offset + window.len() as u64;
    let mut parts = Vec::with_capacity(window.len() / SYNC_RANGE_PART_MAX_BYTES + 1);
    let mut offset = request.offset;
    loop {
        let bytes = window.split_to(window.len().min(SYNC_RANGE_PART_MAX_BYTES));
        let sent = bytes.len() as u64;
        parts.push(part(offset, reply_end, bytes));
        offset += sent;
        if window.is_empty() {
            return RangeOutcome::Parts(parts);
        }
    }
}

/// What a part did to a [`RangePull`].
#[derive(Debug, PartialEq, Eq)]
pub(super) enum RangeStep {
    /// Nothing to do yet.
    Wait,
    /// The reply ended with bytes missing: send [`RangePull::requests`] again.
    /// Only said of a reply that brought some of what was asked for. Asking
    /// again at once for what a reply did not bring could go on forever, so
    /// that is left to the timer, which gives up in the end.
    Gap,
    /// Everything the leader sent for this window is here: call
    /// [`RangePull::take_events`].
    WindowDone,
}

/// What a finished window held.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Taken {
    /// Whole events, the first at the pull's old `base_seq`.
    Events(Vec<SyncEvent>),
    /// Part of one large event: request the next window.
    Partial,
    /// No new bytes: the leader has nothing more here.
    Nothing,
    /// Bytes no correct leader sends.
    Malformed,
}

/// The state that a [`RangePull`] pulls.
#[derive(Debug)]
pub(super) struct StateStream {
    pub(super) kind: u8,
    /// What the first part said of it. Every other has to say the same.
    pub(super) offer: Option<StateOffer>,
}

/// What every [`SyncStatePart`] says of its snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StateOffer {
    through_seq: u64,
    chain_digest: u64,
    total_len: u64,
    pub(super) digest: [u8; 32],
}

/// What a part did to a [`RangePull`] of a state.
#[derive(Debug)]
pub(super) enum StateStep {
    /// As [`RangeStep::Wait`].
    Wait,
    /// As [`RangeStep::Gap`].
    Gap,
    /// A window is here, and there is more.
    WindowDone,
    /// All of it is here. It is not checked yet.
    #[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
    Whole(StateSnapshot),
    /// Something no correct leader sends, and what.
    Malformed(&'static str),
}

/// A replica's pull of the log from one leader, or of a store's state.
#[derive(Debug)]
pub(super) struct RangePull {
    pub(super) leader: NodeId,
    /// Set if the stream is not the log but a typed store's state.
    pub(super) state: Option<StateStream>,
    /// The stream ends here at the latest. Known for a state only.
    limit: u64,
    /// Echoed by every part, and the same for the whole pull: a late part is
    /// still good, because its bytes cannot have changed.
    pub(super) id: u64,
    /// The sequence the stream starts at: the local tail.
    pub(super) base_seq: u64,
    /// The local chain digest below `base_seq`.
    pub(super) prefix_digest: Option<u64>,
    /// The leader's chain digest below `base_seq`.
    pub(super) prev_digest: Option<u64>,
    /// When to ask again if nothing more arrives, or if the leader refused.
    pub(super) retry_at: Instant,
    /// This channel's share of what the node may have in flight at once
    /// (`NodeLimits`). Held while a window is outstanding.
    pub(super) turn: Option<OwnedSemaphorePermit>,
    /// Waiting for a turn. Nothing is asked for until it comes, and
    /// `retry_at` means nothing.
    pub(super) queued: bool,
    /// Stream bytes from offset 0, without gaps.
    contiguous: BytesMut,
    /// Parts past a gap, by offset.
    ahead: BTreeMap<u64, Bytes>,
    /// Where what is asked for now starts and may end.
    window_start: u64,
    window_end: u64,
    /// Where it does end: at `window_end`, or where a reply fell short of what
    /// was asked for, which is the end of the leader's log.
    end: u64,
    /// The furthest end of a reply that brought bytes.
    furthest: u64,
    /// The ranges last asked for, as `(offset, len)`.
    asked: Vec<(u64, u32)>,
    /// How many windows to ask for next time, and whether this time nothing
    /// was lost so far.
    width: usize,
    clean: bool,
    /// Where the last range asked for starts. Only the end of that one's
    /// answer shows what is still missing: the answers to the others before
    /// it may be on their way.
    last_asked: u64,
    /// Whether any new bytes arrived since the last request.
    progressed: bool,
    stalls: u32,
}

impl RangePull {
    pub(super) fn new(
        leader: NodeId,
        id: u64,
        base_seq: u64,
        prefix_digest: Option<u64>,
        now: Instant,
    ) -> Self {
        Self {
            leader,
            state: None,
            limit: u64::MAX,
            id,
            base_seq,
            prefix_digest,
            prev_digest: None,
            retry_at: now,
            turn: None,
            queued: false,
            contiguous: BytesMut::new(),
            ahead: BTreeMap::new(),
            window_start: 0,
            window_end: u64::from(RANGE_WINDOW_BYTES),
            end: u64::from(RANGE_WINDOW_BYTES),
            furthest: 0,
            asked: Vec::new(),
            width: 1,
            clean: true,
            last_asked: 0,
            progressed: false,
            stalls: 0,
        }
    }

    /// A pull of the state of a store of `kind`, by a replica whose log ends
    /// at `base_seq`.
    #[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
    pub(super) fn of_state(leader: NodeId, id: u64, base_seq: u64, kind: u8, now: Instant) -> Self {
        Self {
            state: Some(StateStream { kind, offer: None }),
            limit: MAX_STATE_BYTES,
            ..Self::new(leader, id, base_seq, None, now)
        }
    }

    /// Fold in one part of a state.
    pub(super) fn accept_state(&mut self, part: SyncStatePart) -> StateStep {
        let Some(stream) = &mut self.state else {
            return StateStep::Wait;
        };
        let offer = StateOffer {
            through_seq: part.through_seq,
            chain_digest: part.chain_digest,
            total_len: part.total_len,
            digest: part.digest,
        };
        if stream.offer.get_or_insert(offer) != &offer {
            return StateStep::Malformed("its parts are of different snapshots");
        }
        if !(1..=MAX_STATE_BYTES).contains(&offer.total_len) {
            return StateStep::Malformed("it is empty, or too large");
        }
        if offer.through_seq < self.base_seq {
            return StateStep::Malformed("it ends before the local log does");
        }
        if part.reply_end > offer.total_len {
            return StateStep::Malformed("a part lies outside it");
        }
        let kind = stream.kind;
        self.limit = offer.total_len;
        self.window_end = self.window_end.min(self.limit);
        self.end = self.end.min(self.limit);
        let step = self.accept(SyncRangePart {
            channel_id: part.channel_id,
            request_id: part.request_id,
            since_seq: self.base_seq,
            offset: part.offset,
            reply_end: part.reply_end,
            prev_digest: None,
            bytes: part.bytes,
        });
        match step {
            RangeStep::Wait => StateStep::Wait,
            RangeStep::Gap => StateStep::Gap,
            RangeStep::WindowDone if self.contiguous.len() as u64 == self.limit => {
                StateStep::Whole(StateSnapshot {
                    kind,
                    through_seq: offer.through_seq,
                    chain_digest: offer.chain_digest,
                    digest: offer.digest,
                    bytes: std::mem::take(&mut self.contiguous).freeze(),
                })
            }
            RangeStep::WindowDone if self.contiguous.len() as u64 == self.window_start => {
                StateStep::Malformed("the leader sends nothing more of it")
            }
            RangeStep::WindowDone => {
                self.next_window();
                StateStep::WindowDone
            }
        }
    }

    /// How many windows to go on with.
    pub(super) fn width(&self) -> usize {
        self.width
    }

    /// Go on with `windows` windows from what is here.
    pub(super) fn open(&mut self, windows: usize) {
        let have = self.contiguous.len() as u64;
        let end = have + windows as u64 * u64::from(RANGE_WINDOW_BYTES);
        self.window_end = end.min(self.limit);
        self.end = self.window_end;
        drop(self.ahead.split_off(&self.window_end));
    }

    /// The ranges to ask for now, as `(offset, len)`, none longer than
    /// [`RANGE_WINDOW_BYTES`]: everything up to the window's end, or the gaps
    /// in what arrived of it.
    pub(super) fn requests(&mut self) -> Vec<(u64, u32)> {
        let mut from = self.contiguous.len() as u64;
        let mut gaps = Vec::new();
        let held = self.ahead.iter().map(|(&at, b)| (at, at + b.len() as u64));
        for (start, end) in held.chain([(self.end, self.end)]) {
            let start = start.min(self.end);
            while start > from && gaps.len() < MAX_GAP_REQUESTS {
                let len = (start - from).min(u64::from(RANGE_WINDOW_BYTES)) as u32;
                gaps.push((from, len));
                from += u64::from(len);
            }
            from = from.max(end);
        }
        self.asked.clone_from(&gaps);
        self.last_asked = gaps.last().map_or(0, |&(offset, _)| offset);
        self.progressed = false;
        gaps
    }

    /// How long to wait for the next part before asking again.
    pub(super) fn patience(&self, rtt: Option<Duration>) -> Duration {
        let base = rtt.unwrap_or(Duration::from_millis(50)) * 4;
        base.clamp(Duration::from_millis(200), Duration::from_secs(2))
            .saturating_mul(1 << self.stalls.min(4))
    }

    /// The leader answered, but is out of bandwidth budget for now.
    pub(super) fn refused(&mut self) {
        self.stalls = 0;
        self.narrow();
    }

    /// The timer ran out. `false` once the pull should be given up.
    pub(super) fn stalled(&mut self) -> bool {
        self.stalls += 1;
        self.narrow();
        self.stalls <= MAX_STALLS
    }

    /// Something was lost: go on with one window.
    fn narrow(&mut self) {
        self.width = 1;
        self.clean = false;
    }

    /// Fold in one part. A part that is not for this stream position, or
    /// lies outside the window, changes nothing.
    pub(super) fn accept(&mut self, part: SyncRangePart) -> RangeStep {
        let end = part.offset.saturating_add(part.bytes.len() as u64);
        if part.since_seq != self.base_seq
            || end > part.reply_end
            || part.offset < self.window_start
            || part.reply_end > self.window_end
        {
            return RangeStep::Wait;
        }
        let ends_reply = end == part.reply_end && part.offset >= self.last_asked;
        if !part.bytes.is_empty() {
            self.furthest = self.furthest.max(part.reply_end);
        }
        // A reply that stops short of its range is the end of the leader's log,
        // unless there are bytes from further on.
        let asked = self
            .asked
            .iter()
            .find(|&&(offset, len)| (offset..offset + u64::from(len)).contains(&part.offset));
        if asked.is_some_and(|&(offset, len)| part.reply_end < offset + u64::from(len)) {
            self.end = self.end.min(part.reply_end.max(self.furthest));
        }
        if part.prev_digest.is_some() {
            self.prev_digest = part.prev_digest;
        }
        let had = self.contiguous.len() as u64;
        if end > had && !part.bytes.is_empty() {
            if let Entry::Vacant(slot) = self.ahead.entry(part.offset) {
                slot.insert(part.bytes);
                self.progressed = true;
            }
            while let Some(first) = self.ahead.first_entry() {
                let have = self.contiguous.len() as u64;
                if *first.key() > have {
                    break;
                }
                let (offset, bytes) = first.remove_entry();
                let seen = (have - offset).min(bytes.len() as u64) as usize;
                self.contiguous.extend_from_slice(&bytes[seen..]);
            }
        }
        let have = self.contiguous.len() as u64;
        if have > had {
            self.stalls = 0;
        }
        if have >= self.end {
            RangeStep::WindowDone
        } else if ends_reply && self.progressed {
            self.narrow();
            RangeStep::Gap
        } else {
            RangeStep::Wait
        }
    }

    /// Take the whole events a finished window completed, and move the pull
    /// on to the window after it.
    pub(super) fn take_events(&mut self) -> Taken {
        if self.contiguous.len() as u64 == self.window_start {
            return Taken::Nothing;
        }
        let mut events = Vec::new();
        while self.contiguous.len() >= RECORD_HEADER_BYTES {
            let mut header = &self.contiguous[..RECORD_HEADER_BYTES];
            let event_seq = header.get_u64_le();
            let len = header.get_u32_le();
            let expected = self.base_seq.checked_add(events.len() as u64);
            if Some(event_seq) != expected || len > CHUNK_MAX_HARD_CEILING_BYTES {
                return Taken::Malformed;
            }
            if self.contiguous.len() - RECORD_HEADER_BYTES < len as usize {
                break;
            }
            self.contiguous.advance(RECORD_HEADER_BYTES);
            let payload = self.contiguous.split_to(len as usize).freeze();
            events.push(SyncEvent { event_seq, payload });
        }
        self.base_seq += events.len() as u64;
        self.next_window();
        if events.is_empty() {
            Taken::Partial
        } else {
            self.prev_digest = None;
            Taken::Events(events)
        }
    }

    /// A window is here: move on to the one after it.
    fn next_window(&mut self) {
        self.ahead.clear();
        self.furthest = 0;
        self.asked.clear();
        self.window_start = self.contiguous.len() as u64;
        if self.clean {
            self.width = (self.width + 1).min(MAX_WINDOWS);
        }
        self.clean = true;
        self.open(1);
    }

    /// Whether the start of an event is already here.
    pub(super) fn mid_event(&self) -> bool {
        !self.contiguous.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::channel::ChannelName;
    use crate::adapter::net::redex::{Redex, RedexFileConfig};

    fn channel() -> ChannelName {
        ChannelName::new("test/range").unwrap()
    }

    fn file_with(payloads: &[Vec<u8>]) -> RedexFile {
        let file = Redex::new()
            .open_file(&channel(), RedexFileConfig::default())
            .unwrap();
        for payload in payloads {
            file.append(payload).unwrap();
        }
        file
    }

    fn request(pull: &mut RangePull) -> Vec<SyncRangeRequest> {
        let ranges = pull.requests();
        let message = |(offset, len)| SyncRangeRequest {
            channel_id: ChannelId::from_name(&channel()),
            since_seq: pull.base_seq,
            offset,
            len,
            request_id: pull.id,
            class: Default::default(),
            prefix_digest: pull.prefix_digest,
        };
        ranges.into_iter().map(message).collect()
    }

    fn serve(file: &RedexFile, requests: &[SyncRangeRequest]) -> Vec<SyncRangePart> {
        let expected = ChannelId::from_name(&channel());
        let answer = |request| match serve_range(file, request, expected, u32::MAX) {
            RangeOutcome::Parts(parts) => parts,
            RangeOutcome::Nack { error_code, .. } => panic!("refused: {error_code:?}"),
        };
        requests.iter().flat_map(answer).collect()
    }

    /// Pull `file` from seq 0, with `lossy` choosing and ordering which parts
    /// of each reply arrive. Returns the payloads and the requests it took.
    fn pull_all(
        file: &RedexFile,
        lossy: impl FnMut(Vec<SyncRangePart>) -> Vec<SyncRangePart>,
    ) -> (Vec<Bytes>, usize) {
        pull_all_within(file, 1, lossy)
    }

    /// [`pull_all`], with as many windows at a time as the pull wants, up to
    /// `windows`.
    fn pull_all_within(
        file: &RedexFile,
        windows: usize,
        mut lossy: impl FnMut(Vec<SyncRangePart>) -> Vec<SyncRangePart>,
    ) -> (Vec<Bytes>, usize) {
        let mut pull = RangePull::new(1, 7, 0, None, Instant::now());
        let mut out = Vec::new();
        for requests in 1..100_000 {
            let mut step = RangeStep::Wait;
            for part in lossy(serve(file, &request(&mut pull))) {
                // Through the codec, as a packet would carry it.
                let wire = part.to_bytes();
                assert!(wire.len() <= net_wire::protocol::MAX_EVENT_SIZE);
                step = pull.accept(SyncRangePart::from_bytes(&wire).unwrap());
                if step == RangeStep::WindowDone {
                    break;
                }
            }
            if step != RangeStep::WindowDone {
                if step == RangeStep::Wait {
                    // The timer. This leader never goes away.
                    pull.stalled();
                    pull.stalls = 0;
                    pull.open(pull.width().min(windows));
                }
                continue;
            }
            match pull.take_events() {
                Taken::Events(events) => {
                    for event in events {
                        assert_eq!(event.event_seq, out.len() as u64);
                        out.push(event.payload);
                    }
                }
                Taken::Partial => {}
                Taken::Nothing => return (out, requests),
                Taken::Malformed => panic!("malformed"),
            }
            pull.open(pull.width().min(windows));
        }
        panic!("the pull does not finish");
    }

    /// A large event is hashed for the window it begins in, not again for
    /// each of the windows it spans.
    #[test]
    fn a_large_event_is_checked_once() {
        use crate::adapter::net::redex::file::PAYLOAD_BYTES_CHECKED;
        let size = 16 * RANGE_WINDOW_BYTES as usize;
        let log = [vec![3u8; size], vec![4u8; 10]];
        let file = file_with(&log);
        PAYLOAD_BYTES_CHECKED.with(|n| n.set(0));
        let (pulled, requests) = pull_all(&file, |parts| parts);
        assert_eq!(pulled, log);
        assert!(requests > 16, "one window at a time, took {requests}");
        let checked = PAYLOAD_BYTES_CHECKED.with(|n| n.get());
        assert!(
            checked < 2 * size as u64,
            "hashed {checked} bytes to send {size}"
        );
    }

    /// ... and that one check is made: a corrupt event is refused, however
    /// large.
    #[test]
    fn a_corrupt_large_event_is_refused() {
        let file = file_with(&[vec![3u8; 2 * RANGE_WINDOW_BYTES as usize]]);
        file.corrupt_last_payload_byte_for_test();
        let mut pull = RangePull::new(1, 7, 0, None, Instant::now());
        let request = &request(&mut pull)[0];
        assert!(matches!(
            serve_range(&file, request, request.channel_id, u32::MAX),
            RangeOutcome::Nack {
                error_code: SyncNackError::BadRange,
                ..
            }
        ));
    }

    fn mixed_log() -> Vec<Vec<u8>> {
        // Empty, tiny, packet-sized, window-sized and several-window events.
        let sizes = [
            0, 1, 5, 8_000, 8_021, 9_000, 0, 262_144, 262_132, 262_131, 3, 1_500_000, 64, 64, 4096,
        ];
        let mut log: Vec<Vec<u8>> = sizes
            .iter()
            .enumerate()
            .map(|(i, &n)| (0..n).map(|b| (b * 31 + i * 7) as u8).collect())
            .collect();
        log.extend((0..2_000usize).map(|i| vec![i as u8; i % 300]));
        log
    }

    #[test]
    fn a_log_of_any_event_sizes_arrives_whole() {
        let log = mixed_log();
        let file = file_with(&log);
        let (got, requests) = pull_all(&file, |parts| parts);
        assert!(got.iter().map(|b| &b[..]).eq(log.iter().map(|b| &b[..])));
        let total: usize = log.iter().map(|p| p.len() + RECORD_HEADER_BYTES).sum();
        // One request a window, and one that finds the end.
        assert!(requests <= total / RANGE_WINDOW_BYTES as usize + 2);
    }

    /// Audit issue 196. While nothing is lost, a pull asks for more windows a
    /// round trip, and a loss takes it back to one.
    #[test]
    fn a_pull_that_loses_nothing_widens() {
        let log = vec![vec![7u8; 100_000]; 60];
        let file = file_with(&log);
        let (got, narrow) = pull_all_within(&file, 1, |parts| parts);
        assert_eq!(got, log);
        let (got, wide) = pull_all_within(&file, MAX_WINDOWS, |parts| parts);
        assert_eq!(got, log);
        assert!(wide * 2 < narrow, "{wide} round trips against {narrow}");

        let mut pull = RangePull::new(1, 7, 0, None, Instant::now());
        for width in [2, 3, 3] {
            for part in serve(&file, &request(&mut pull)) {
                pull.accept(part);
            }
            assert!(matches!(pull.take_events(), Taken::Events(_)));
            assert_eq!(pull.width(), width);
            pull.open(width);
        }
        assert_eq!(pull.requests().len(), 3, "none longer than a window");
        pull.stalled();
        assert_eq!(pull.width(), 1);
    }

    #[test]
    fn loss_reordering_and_duplicates_change_nothing() {
        let log = mixed_log();
        let file = file_with(&log);
        for seed in 1..=16u64 {
            let windows = 1 + (seed % 3) as usize;
            let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut next = move |below: usize| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng % below as u64) as usize
            };
            let (got, _) = pull_all_within(&file, windows, |parts| {
                let mut arrived = Vec::new();
                for part in parts {
                    if next(5) == 0 {
                        continue;
                    }
                    if next(7) == 0 {
                        arrived.push(part.clone());
                    }
                    let at = arrived.len() - next(arrived.len() + 1).min(3);
                    arrived.insert(at, part);
                }
                arrived
            });
            assert!(
                got.iter().map(|b| &b[..]).eq(log.iter().map(|b| &b[..])),
                "seed {seed}"
            );
        }
    }

    #[test]
    fn lost_packets_are_asked_for_again_and_nothing_else_is() {
        let file = file_with(&[vec![9u8; 200_000]]);
        let mut pull = RangePull::new(1, 7, 0, None, Instant::now());
        let parts = serve(&file, &request(&mut pull));
        assert!(parts.len() > 20);
        // Two apart, two together, and not the last.
        let is_lost = |i: &usize| [3, 7, 8].contains(i);
        let mut last = RangeStep::Wait;
        for (i, part) in parts.iter().enumerate() {
            if !is_lost(&i) {
                last = pull.accept(part.clone());
            }
        }
        assert_eq!(last, RangeStep::Gap, "the reply's end shows the gaps");
        let requests = request(&mut pull);
        assert_eq!(requests.len(), 2);
        let again = serve(&file, &requests);
        let lost: Vec<_> = (0..parts.len())
            .filter(is_lost)
            .map(|i| (parts[i].offset, parts[i].bytes.clone()))
            .collect();
        let sent: Vec<_> = again.iter().map(|p| (p.offset, p.bytes.clone())).collect();
        assert_eq!(sent, lost, "only what was lost");
        // The end of the first answer does not ask for the second again.
        assert_eq!(pull.accept(again[0].clone()), RangeStep::Wait);
        assert_eq!(pull.accept(again[1].clone()), RangeStep::Wait);
        assert_eq!(pull.accept(again[2].clone()), RangeStep::WindowDone);
        assert!(matches!(pull.take_events(), Taken::Events(e) if e.len() == 1));
    }

    /// Inline entries hold payload where others hold a length. Millisecond
    /// timestamps read as lengths of about 400, so the leader stopped reading
    /// short of the gap it was asked for and the two repeated themselves.
    #[test]
    fn a_gap_in_a_log_of_inline_events_is_filled() {
        let file = file_with(&[]);
        let stamp = |i: u64| (1_766_000_000_000 + i).to_le_bytes();
        for i in 0..2_000 {
            file.append_inline(&stamp(i)).unwrap();
        }
        let mut first = true;
        let (got, requests) = pull_all(&file, |mut parts| {
            if std::mem::take(&mut first) {
                assert!(parts.len() > 2);
                parts.remove(0);
            }
            parts
        });
        assert_eq!(got.len(), 2_000);
        assert!((0..).zip(&got).all(|(i, b)| b[..] == stamp(i)));
        assert_eq!(requests, 3, "the window, its gap, and the end");
    }

    /// A reply without any of the bytes asked for is not answered with the
    /// same request: the timer asks again, and in the end gives up.
    #[test]
    fn a_reply_that_brings_nothing_waits_for_the_timer() {
        let file = file_with(&[vec![3u8; 50_000]]);
        let mut pull = RangePull::new(1, 7, 0, None, Instant::now());
        let parts = serve(&file, &request(&mut pull));
        let last = parts.last().unwrap().clone();
        assert_eq!(pull.accept(last.clone()), RangeStep::Gap);
        assert_eq!(request(&mut pull).len(), 1);
        let mut empty = parts[0].clone();
        empty.bytes = Bytes::new();
        empty.reply_end = empty.offset;
        assert_eq!(pull.accept(empty), RangeStep::Wait);
        // Nor is a part that is here already.
        assert_eq!(pull.accept(last), RangeStep::Wait);
        let tries = std::iter::repeat_with(|| pull.stalled()).take_while(|&again| again);
        assert_eq!(tries.count() as u32, MAX_STALLS);
    }

    /// A leader is trusted to lead, not to be bug-free: nothing it sends may
    /// make the replica buffer without bound or accept a hole.
    #[test]
    fn parts_outside_the_window_and_bad_records_are_refused() {
        let file = file_with(&[vec![1u8; 100]]);
        let mut pull = RangePull::new(1, 7, 0, None, Instant::now());
        let good = serve(&file, &request(&mut pull)).remove(0);

        let mut other_base = good.clone();
        other_base.since_seq = 5;
        let mut beyond = good.clone();
        beyond.offset = u64::from(RANGE_WINDOW_BYTES);
        beyond.reply_end = beyond.offset + beyond.bytes.len() as u64;
        let mut overflowing = good.clone();
        overflowing.offset = u64::MAX;
        for bad in [other_base, beyond, overflowing] {
            assert_eq!(pull.accept(bad), RangeStep::Wait);
            assert!(pull.ahead.is_empty() && !pull.mid_event());
        }

        for (seq, len) in [(1u64, 4u32), (0, CHUNK_MAX_HARD_CEILING_BYTES + 1)] {
            let mut pull = RangePull::new(1, 7, 0, None, Instant::now());
            pull.requests();
            let mut record = Vec::new();
            record.put_u64_le(seq);
            record.put_u32_le(len);
            let mut bad = good.clone();
            bad.reply_end = record.len() as u64;
            bad.bytes = record.into();
            assert_eq!(pull.accept(bad), RangeStep::WindowDone);
            assert_eq!(pull.take_events(), Taken::Malformed);
        }
    }

    #[test]
    fn a_request_is_checked_like_any_sync_request() {
        let file = file_with(&[vec![1; 10], vec![2; 10]]);
        let expected = ChannelId::from_name(&channel());
        let ask = |since_seq, prefix_digest| SyncRangeRequest {
            channel_id: expected,
            since_seq,
            offset: 0,
            len: 100,
            request_id: 1,
            class: Default::default(),
            prefix_digest,
        };
        let code = |request: &SyncRangeRequest| match serve_range(&file, request, expected, 100) {
            RangeOutcome::Nack { error_code, .. } => Some(error_code),
            RangeOutcome::Parts(_) => None,
        };
        let digest = file.chain_digest_before(1);
        assert!(digest.is_some());
        assert_eq!(code(&ask(1, digest)), None);
        let wrong = digest.map(|d| d ^ 1);
        assert_eq!(code(&ask(1, wrong)), Some(SyncNackError::Diverged));
        assert_eq!(code(&ask(3, None)), Some(SyncNackError::Diverged));
        let mut misrouted = ask(0, None);
        misrouted.channel_id = ChannelId::from_bytes([0; 32]);
        assert_eq!(code(&misrouted), Some(SyncNackError::ChannelClosed));
        // Caught up: one empty part, which ends the pull.
        let RangeOutcome::Parts(parts) = serve_range(&file, &ask(2, None), expected, 100) else {
            panic!("refused");
        };
        assert_eq!(parts.len(), 1);
        assert!(parts[0].bytes.is_empty());
    }

    #[test]
    fn a_silent_leader_is_given_up_on() {
        let mut pull = RangePull::new(1, 7, 0, None, Instant::now());
        let rtt = Some(Duration::from_millis(100));
        assert_eq!(pull.patience(rtt), Duration::from_millis(400));
        let tries = std::iter::repeat_with(|| pull.stalled())
            .take_while(|&again| again)
            .count();
        assert_eq!(tries as u32, MAX_STALLS);
        assert!(pull.patience(rtt) > Duration::from_secs(2));
    }
}
