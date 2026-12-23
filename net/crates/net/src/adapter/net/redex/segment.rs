//! Payload storage segments for RedEX.
//!
//! v1 has one segment type: `HeapSegment`, a grow-only payload store
//! returning `(offset, len)` for each append. Range reads return `Bytes`
//! slices over the stored bytes.
//!
//! Reclamation (for retention) happens on the retention sweep, which drops
//! the head and advances a `base_offset` that callers subtract from stored
//! entry offsets. When to sweep is `RedexFile`'s business; this module just
//! provides the primitives.

use std::collections::VecDeque;

use bytes::{Bytes, BytesMut};

use super::error::RedexError;

/// Maximum heap segment size before `append` fails with
/// `PayloadTooLarge`. 32-bit offsets imply 4 GB hard max; we stay 1 GB
/// below to leave room for concurrent appends during a retention sweep.
pub(super) const MAX_SEGMENT_BYTES: usize = 3 * 1024 * 1024 * 1024; // 3 GB

/// The largest allocation made ahead of need. A segment grows by allocations
/// about as large as what it already holds, up to this, so a one-record file
/// costs about one record and a busy one is not reallocated as it grows.
const MAX_CHUNK_BYTES: usize = 1024 * 1024;

/// The smallest allocation made ahead of need.
const MIN_CHUNK_BYTES: usize = 256;

/// A run of payload bytes that will not change again. Every payload lies
/// whole inside one piece.
#[derive(Debug)]
struct Piece {
    /// Where the run starts, in the segment's internal positions.
    start: u64,
    bytes: Bytes,
    /// The allocation the run lives in (see [`HeapSegment::allocs`]).
    alloc: u64,
}

/// Reads `len` payload bytes back from disk. The offset counts from the first
/// live byte.
type ReadBack = Box<dyn Fn(u64, u32) -> Option<Bytes> + Send + Sync>;

/// The payloads a segment does not hold itself (see
/// [`HeapSegment::leave_on_disk`]).
struct OnDisk {
    /// The position up to which they go.
    until: u64,
    read: ReadBack,
}

impl std::fmt::Debug for OnDisk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OnDisk(until {})", self.until)
    }
}

/// In-memory payload segment.
///
/// Append-only from the caller's perspective. The retention sweep drops
/// evicted heads and advances `base_offset`; all live offsets stored in
/// `RedexEntry` records are absolute over the logical seq-space and
/// translated through `base_offset` on read.
///
/// `read` returns zero-copy `Bytes` slices — refcount bumps only (perf #51) —
/// and **an append never copies what is already here**, whoever still holds a
/// slice of it. The bytes are a list of immutable pieces and one active tail.
/// A read that reaches the tail splits off the written part, which becomes a
/// piece, and the tail goes on appending into the rest of the same
/// allocation.
///
/// It used to be one buffer, frozen by a read and thawed by the next append.
/// Thawing had to copy the whole live region when a reader still held a
/// slice, under the file's lock: 82 ms for a 1 KiB append to a 256 MiB
/// segment. Growing that one buffer also copied it each time it doubled.
///
/// An append-only burst still pays nothing but `extend_from_slice`, and
/// alternating reads and appends cost one piece (40 bytes) per alternation.
#[derive(Debug)]
pub struct HeapSegment {
    /// Immutable runs, oldest first, contiguous in position.
    pieces: VecDeque<Piece>,
    /// The tail: no reader can hold a slice of it.
    active: BytesMut,
    /// The position `active` starts at.
    active_start: u64,
    /// Allocations that may still be resident, oldest first, each with its
    /// size. The last is the active tail's.
    allocs: VecDeque<(u64, usize)>,
    /// The position of the first live byte. Positions only ever grow;
    /// [`Self::rebase_to_zero`] moves offsets, not positions.
    head: u64,
    /// The absolute offset of the first live byte.
    /// Starts at 0 and increases as eviction drops the head.
    base_offset: u64,
    /// Set when the payloads are kept on disk only.
    on_disk: Option<OnDisk>,
}

impl HeapSegment {
    /// Create an empty segment.
    pub fn new() -> Self {
        Self::with_capacity(0)
    }

    /// Create an empty segment with `capacity` bytes reserved.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            pieces: VecDeque::new(),
            active: BytesMut::with_capacity(capacity),
            active_start: 0,
            allocs: VecDeque::from([(0, capacity)]),
            head: 0,
            base_offset: 0,
            on_disk: None,
        }
    }

    /// Let go of every payload, and keep none that is appended from now on:
    /// all are on disk already, where `read` finds them.
    #[cfg(all(feature = "redex-disk", feature = "dataforts"))]
    pub(super) fn leave_on_disk(&mut self, read: ReadBack) {
        self.active_start += self.active.len() as u64;
        self.active = BytesMut::new();
        self.pieces.clear();
        self.allocs = VecDeque::from([(self.active_alloc() + 1, 0)]);
        self.on_disk = Some(OnDisk {
            until: self.active_start,
            read,
        });
    }

    /// Whether [`Self::leave_on_disk`] was called.
    #[cfg(all(feature = "redex-disk", feature = "dataforts"))]
    pub(super) fn is_on_disk(&self) -> bool {
        self.on_disk.is_some()
    }

    /// Account for `len` appended bytes that stay on disk. `false` if they
    /// belong in memory.
    fn append_on_disk(&mut self, len: usize) -> bool {
        let Some(on_disk) = &mut self.on_disk else {
            return false;
        };
        self.active_start += len as u64;
        on_disk.until = self.active_start;
        true
    }

    /// Build a segment from pre-existing payload bytes (e.g. replayed
    /// from disk). The bytes become the live region starting at
    /// absolute offset 0, without being copied.
    #[cfg(feature = "redex-disk")]
    pub(super) fn from_existing(buf: Vec<u8>) -> Self {
        let mut segment = Self::new();
        if !buf.is_empty() {
            segment.allocs = VecDeque::from([(0, buf.capacity()), (1, 0)]);
            segment.active_start = buf.len() as u64;
            segment.pieces.push_back(Piece {
                start: 0,
                bytes: Bytes::from(buf),
                alloc: 0,
            });
        }
        segment
    }

    /// The allocation the active tail lives in.
    fn active_alloc(&self) -> u64 {
        self.allocs.back().map_or(0, |&(id, _)| id)
    }

    /// Turn the written part of the tail into a piece. The tail keeps the
    /// rest of its allocation.
    fn seal_active(&mut self) {
        if self.active.is_empty() {
            return;
        }
        let bytes = self.active.split().freeze();
        let start = self.active_start;
        self.active_start += bytes.len() as u64;
        self.pieces.push_back(Piece {
            start,
            bytes,
            alloc: self.active_alloc(),
        });
    }

    /// Make room for `len` contiguous bytes in the tail, moving to a new
    /// allocation when this one is full. Nothing already stored moves.
    fn reserve_contiguous(&mut self, len: usize) {
        if self.active.capacity() - self.active.len() >= len {
            return;
        }
        let ahead = self.live_bytes().clamp(MIN_CHUNK_BYTES, MAX_CHUNK_BYTES);
        self.seal_active();
        let id = self.active_alloc() + 1;
        self.active = BytesMut::with_capacity(len.max(ahead));
        self.allocs.push_back((id, self.active.capacity()));
    }

    /// Append `payload` and return the absolute offset it was written
    /// at (offset in the logical seq-space, not in the backing buffer).
    pub fn append(&mut self, payload: &[u8]) -> Result<u64, RedexError> {
        let live = self.live_bytes();
        if live.saturating_add(payload.len()) > MAX_SEGMENT_BYTES {
            return Err(RedexError::PayloadTooLarge {
                size: payload.len(),
                max: MAX_SEGMENT_BYTES.saturating_sub(live),
            });
        }
        let offset = self.base_offset + live as u64;
        if self.append_on_disk(payload.len()) {
            return Ok(offset);
        }
        self.reserve_contiguous(payload.len());
        self.active.extend_from_slice(payload);
        Ok(offset)
    }

    /// Append every payload in `payloads` in order. Returns the
    /// absolute offset the FIRST payload was written at; subsequent
    /// payloads land at successive offsets.
    ///
    /// Performs one bounds check against the total size, so a batch that
    /// does not fit is refused whole.
    pub fn append_many(&mut self, payloads: &[Bytes]) -> Result<u64, RedexError> {
        let total: usize = payloads.iter().map(|p| p.len()).sum();
        let live = self.live_bytes();
        if live.saturating_add(total) > MAX_SEGMENT_BYTES {
            return Err(RedexError::PayloadTooLarge {
                size: total,
                max: MAX_SEGMENT_BYTES.saturating_sub(live),
            });
        }
        let first = self.base_offset + live as u64;
        if self.append_on_disk(total) {
            return Ok(first);
        }
        for p in payloads {
            self.reserve_contiguous(p.len());
            self.active.extend_from_slice(p);
        }
        Ok(first)
    }

    /// Read `len` bytes starting at absolute `offset`. Returns `None`
    /// if the slice is not fully contained in the live region
    /// (evicted or past end).
    ///
    /// Zero-copy for any range inside one payload, which is every range an
    /// index entry names: a [`Bytes`] slice that shares the segment's
    /// allocation (refcount bump only). A range across payloads that landed
    /// in different pieces is assembled.
    ///
    /// Takes `&mut self` because a read that reaches the tail splits it;
    /// callers already hold the `RedexFile` state lock exclusively, so
    /// this adds no contention.
    pub fn read(&mut self, offset: u64, len: u32) -> Option<Bytes> {
        let rel = offset.checked_sub(self.base_offset)?;
        let end = rel.checked_add(u64::from(len))?;
        if end > self.live_bytes() as u64 {
            return None;
        }
        if len == 0 {
            return Some(Bytes::new());
        }
        let (from, to) = (self.head + rel, self.head + end);
        if let Some(on_disk) = self.on_disk.as_ref().filter(|d| from < d.until) {
            return (on_disk.read)(rel, len);
        }
        if to > self.active_start {
            self.seal_active();
        }
        let mut idx = self.pieces.partition_point(|p| p.start <= from) - 1;
        let piece = self.pieces.get(idx)?;
        let at = (from - piece.start) as usize;
        if at + len as usize <= piece.bytes.len() {
            return Some(piece.bytes.slice(at..at + len as usize));
        }
        let mut out = BytesMut::with_capacity(len as usize);
        let mut pos = from;
        while pos < to {
            let piece = self.pieces.get(idx)?;
            let at = (pos - piece.start) as usize;
            let take = ((to - pos) as usize).min(piece.bytes.len() - at);
            out.extend_from_slice(&piece.bytes[at..at + take]);
            pos += take as u64;
            idx += 1;
        }
        Some(out.freeze())
    }

    /// Number of live bytes currently in the segment.
    pub fn live_bytes(&self) -> usize {
        (self.active_start - self.head) as usize + self.active.len()
    }

    /// Absolute offset of the first live byte. Anything below this has
    /// been evicted.
    pub fn base_offset(&self) -> u64 {
        self.base_offset
    }

    /// Test-only: forcibly set the absolute base offset without
    /// touching the buffer. Used to simulate a long-lifetime file
    /// where eviction has pushed `base_offset` near `u32::MAX`,
    /// triggering the overflow path in `file.rs::offset_to_u32` and
    /// the pre-validation in `append_batch` / `append_batch_ordered`.
    #[cfg(test)]
    pub(super) fn force_base_offset(&mut self, base: u64) {
        self.base_offset = base;
    }

    /// Reset `base_offset` to zero without touching the buffer.
    ///
    /// Used by `RedexFile` after every eviction. On a disk-backed file
    /// the on-disk dat is now rewritten to start at byte 0, so the
    /// in-memory segment must follow the same renormalization or
    /// subsequent appends will compute absolute offsets that index past
    /// the end of the new on-disk dat (BUG #92). On an in-memory file it
    /// keeps the offsets inside the `u32` an entry has for them. Caller is responsible for renormalizing any external
    /// offsets (e.g. `RedexEntry::payload_offset` values stored in
    /// the index) by the prior `base_offset` value before calling
    /// this — otherwise reads through `read_at` will misalign.
    pub(super) fn rebase_to_zero(&mut self) {
        self.base_offset = 0;
    }

    /// Test-only: mutate the live bytes in place, as one slice.
    /// Used by checksum-on-read regression tests to simulate
    /// on-disk corruption without going through a real I/O path.
    #[cfg(test)]
    pub(super) fn with_bytes_for_test_mut<F>(&mut self, f: F)
    where
        F: FnOnce(&mut [u8]),
    {
        assert!(self.on_disk.is_none());
        self.rewrite_live();
        f(&mut self.active[..]);
    }

    /// Test-only: address of the first live byte, for the zero-copy read
    /// pins. Splitting the tail does not move it, so an address taken
    /// before a read equals the one the read's slice has.
    #[cfg(test)]
    pub(super) fn buf_data_ptr(&self) -> *const u8 {
        match self.pieces.front() {
            Some(piece) => piece.bytes.as_ptr(),
            None => self.active.as_ptr(),
        }
    }

    /// Evict the prefix of the segment strictly below `new_base` in
    /// the absolute offset space.
    ///
    /// Returns the number of bytes evicted. Existing reader slices into
    /// the evicted prefix stay valid via their own refcounts.
    ///
    /// Whole pieces are dropped, so this usually copies nothing. The evicted
    /// part of an allocation that still holds live bytes stays resident, so
    /// once that waste exceeds the live bytes (and one chunk), the live
    /// bytes are copied out and the old allocations go.
    pub fn evict_prefix_to(&mut self, new_base: u64) -> u64 {
        if new_base <= self.base_offset {
            return 0;
        }
        let delta = (new_base - self.base_offset).min(self.live_bytes() as u64);
        self.head += delta;
        self.base_offset += delta;

        while let Some(piece) = self.pieces.front_mut() {
            let end = piece.start + piece.bytes.len() as u64;
            if end <= self.head {
                self.pieces.pop_front();
                continue;
            }
            if piece.start < self.head {
                piece.bytes = piece.bytes.slice((self.head - piece.start) as usize..);
                piece.start = self.head;
            }
            break;
        }
        if self.head > self.active_start {
            let _ = self
                .active
                .split_to((self.head - self.active_start) as usize);
            self.active_start = self.head;
        }

        let oldest = match self.pieces.front() {
            Some(piece) => piece.alloc,
            None => self.active_alloc(),
        };
        while self.allocs.front().is_some_and(|&(id, _)| id < oldest) {
            self.allocs.pop_front();
        }
        let resident: usize = self.allocs.iter().map(|&(_, size)| size).sum();
        let live = self.live_bytes();
        if self.on_disk.is_none()
            && resident > live.saturating_mul(2).saturating_add(MAX_CHUNK_BYTES)
        {
            self.rewrite_live();
        }
        delta
    }

    /// Copy the live bytes into one fresh allocation.
    fn rewrite_live(&mut self) {
        let mut live = BytesMut::with_capacity(self.live_bytes());
        for piece in &self.pieces {
            live.extend_from_slice(&piece.bytes);
        }
        live.extend_from_slice(&self.active);
        let id = self.active_alloc() + 1;
        self.allocs = VecDeque::from([(id, live.capacity())]);
        self.pieces.clear();
        self.active = live;
        self.active_start = self.head;
    }
}

impl Default for HeapSegment {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A segment that leaves its payloads on disk keeps the same offsets,
    /// through later appends and evictions.
    #[cfg(all(feature = "redex-disk", feature = "dataforts"))]
    #[test]
    fn payloads_left_on_disk_are_read_back_by_their_offsets() {
        let disk = std::sync::Arc::new(parking_lot::Mutex::new(b"hellobig world".to_vec()));
        let mut seg = HeapSegment::new();
        assert_eq!(seg.append(b"hello").unwrap(), 0);
        let held = seg.read(0, 5).unwrap();
        let file = disk.clone();
        seg.leave_on_disk(Box::new(move |offset, len| {
            let at = offset as usize;
            let bytes = file.lock().get(at..at + len as usize)?.to_vec();
            Some(Bytes::from(bytes))
        }));
        let batch = [Bytes::from_static(b"big "), Bytes::from_static(b"world")];
        assert_eq!(seg.append_many(&batch).unwrap(), 5);
        assert!(seg.pieces.is_empty() && seg.active.capacity() == 0);
        assert_eq!(seg.live_bytes(), 14);
        assert_eq!(held.as_ref(), b"hello", "a reader keeps what it has");
        assert_eq!(seg.read(0, 5).unwrap().as_ref(), b"hello");
        assert_eq!(seg.read(9, 5).unwrap().as_ref(), b"world");
        assert!(seg.read(9, 6).is_none(), "past the end");

        // A sweep compacts the file, then the segment.
        disk.lock().drain(..5);
        assert_eq!(seg.evict_prefix_to(5), 5);
        seg.rebase_to_zero();
        assert_eq!(seg.append(b"").unwrap(), 9);
        assert_eq!(seg.read(4, 5).unwrap().as_ref(), b"world");
    }

    #[test]
    fn test_append_and_read() {
        let mut seg = HeapSegment::new();
        let o1 = seg.append(b"hello").unwrap();
        let o2 = seg.append(b"world").unwrap();
        assert_eq!(o1, 0);
        assert_eq!(o2, 5);

        assert_eq!(seg.read(o1, 5).unwrap().as_ref(), b"hello");
        assert_eq!(seg.read(o2, 5).unwrap().as_ref(), b"world");
    }

    #[test]
    fn test_read_out_of_range_returns_none() {
        let mut seg = HeapSegment::new();
        seg.append(b"abc").unwrap();
        assert!(seg.read(10, 3).is_none()); // offset past end
        assert!(seg.read(0, 10).is_none()); // len overruns
    }

    #[test]
    fn test_evict_prefix() {
        let mut seg = HeapSegment::new();
        seg.append(b"aaaa").unwrap();
        let o2 = seg.append(b"bbbb").unwrap();
        assert_eq!(o2, 4);

        let evicted = seg.evict_prefix_to(4);
        assert_eq!(evicted, 4);
        assert_eq!(seg.base_offset(), 4);
        assert_eq!(seg.live_bytes(), 4);

        // Old offset 0 is now below base
        assert!(seg.read(0, 4).is_none());
        // New read from o2 still works
        assert_eq!(seg.read(o2, 4).unwrap().as_ref(), b"bbbb");
    }

    #[test]
    fn test_evict_below_base_is_noop() {
        let mut seg = HeapSegment::new();
        seg.append(b"abc").unwrap();
        seg.evict_prefix_to(10);
        assert_eq!(seg.base_offset(), 3);
        // Further eviction below current base does nothing.
        assert_eq!(seg.evict_prefix_to(1), 0);
    }

    #[test]
    fn test_evict_beyond_live_clamps() {
        let mut seg = HeapSegment::new();
        seg.append(b"xyz").unwrap();
        // Eviction beyond the tail should clamp to tail without panic.
        let evicted = seg.evict_prefix_to(100);
        assert_eq!(evicted, 3);
        assert_eq!(seg.base_offset(), 3);
        assert_eq!(seg.live_bytes(), 0);
    }

    #[test]
    fn test_append_many_basic() {
        let mut seg = HeapSegment::new();
        // Pre-fill so the returned offset isn't 0 — pins that
        // `append_many` honors the existing buffer length.
        let pre = seg.append(b"prefix").unwrap();
        assert_eq!(pre, 0);

        let payloads: Vec<Bytes> = vec![
            Bytes::from_static(b"alpha"),
            Bytes::from_static(b"beta"),
            Bytes::from_static(b"gamma"),
        ];
        let first = seg.append_many(&payloads).unwrap();
        assert_eq!(first, 6, "first payload offset == prefix len");

        // Each payload must be readable at first + sum(prev lens).
        assert_eq!(seg.read(6, 5).unwrap().as_ref(), b"alpha");
        assert_eq!(seg.read(11, 4).unwrap().as_ref(), b"beta");
        assert_eq!(seg.read(15, 5).unwrap().as_ref(), b"gamma");
        assert_eq!(seg.live_bytes(), 6 + 5 + 4 + 5);
    }

    #[test]
    fn test_append_many_capacity_exceeded() {
        let mut seg = HeapSegment::new();
        // One huge payload (1 GiB) so the first append succeeds, then
        // a batch whose total pushes us past `MAX_SEGMENT_BYTES` (3
        // GiB). This is the multi-payload bounds-check path that a
        // per-payload loop would not catch until partway through.
        let big = vec![0u8; 1024 * 1024 * 1024];
        seg.append(&big).unwrap();
        seg.append(&big).unwrap();
        seg.append(&big).unwrap();
        // Now at MAX exactly. A two-payload batch totaling 2 bytes
        // must still be rejected.
        let payloads: Vec<Bytes> = vec![Bytes::from_static(b"x"), Bytes::from_static(b"y")];
        assert!(matches!(
            seg.append_many(&payloads),
            Err(RedexError::PayloadTooLarge { .. })
        ));
        // And the buffer state stayed clean — no partial extension.
        assert_eq!(seg.live_bytes(), MAX_SEGMENT_BYTES);
    }

    /// Pin perf #51: `read` returns a zero-copy `Bytes` slice
    /// over the underlying buffer, not a copy. We observe this
    /// by computing the buffer's allocation identity (the raw
    /// pointer) and asserting `read` returns a slice into the
    /// same allocation.
    ///
    /// `Bytes::as_ptr()` points into the buffer's data; for a
    /// non-empty Bytes that's the address of byte 0. For a
    /// slice produced by `Bytes::slice(r)` that's the address
    /// of byte `r.start` IN THE SAME allocation — i.e., we can
    /// compute `slice.as_ptr() - r.start` and it must equal the
    /// original buffer's `as_ptr()`.
    ///
    /// A regression that re-introduces `Bytes::copy_from_slice`
    /// allocates a fresh buffer; the pointer arithmetic above
    /// would yield an unrelated address.
    #[test]
    fn read_returns_zero_copy_slice_of_underlying_buffer() {
        let mut seg = HeapSegment::new();
        let payload = b"the quick brown fox jumps over the lazy dog";
        seg.append(payload).unwrap();
        let buf_ptr = seg.buf_data_ptr();

        let slice = seg.read(0, payload.len() as u32).unwrap();
        // Full-range read returns a Bytes whose data pointer
        // matches the buffer's data pointer exactly.
        assert_eq!(
            slice.as_ptr(),
            buf_ptr,
            "read(0, len) must return a zero-copy slice of the segment buffer",
        );
        assert_eq!(slice.as_ref(), payload);

        // Sub-range read: data pointer is offset by the start of
        // the range within the SAME allocation. Pre-fix
        // `Bytes::copy_from_slice` would put `sub` in a fresh
        // allocation completely unrelated to `buf_ptr`.
        let sub = seg.read(4, 5).unwrap();
        // Compute the address delta via `usize::wrapping_sub`,
        // not `<*const u8>::offset_from`. `offset_from` is
        // documented UB when the two pointers are NOT from the
        // same allocation — which is exactly the regression case
        // this test is trying to detect (a re-introduced
        // `Bytes::copy_from_slice` would place `sub` in a fresh
        // allocation unrelated to `buf_ptr`). The integer-cast
        // form is well-defined for any pointer values: in the
        // zero-copy case it yields exactly 4; in the regression
        // case it yields some large unrelated number that fails
        // the equality assertion cleanly without invoking UB.
        let sub_offset = (sub.as_ptr() as usize).wrapping_sub(buf_ptr as usize);
        assert_eq!(
            sub_offset, 4,
            "sub-range read must be a slice into the original buffer at offset 4; \
             got offset {sub_offset} (a regression here means read deep-copies)",
        );
        assert_eq!(sub.as_ref(), b"quick");
    }

    /// Companion to the zero-copy pin above: prove the
    /// `wrapping_sub` comparison correctly detects the
    /// regression-case shape (a `Bytes` from a fresh allocation
    /// unrelated to the segment buffer). Pre-fix this test
    /// would have used `<*const u8>::offset_from`, which is
    /// documented UB across allocations — the very case the
    /// regression test is meant to detect. The integer-cast
    /// form (`(p as usize).wrapping_sub(q as usize)`) is
    /// well-defined for any pointer pair.
    ///
    /// We construct what a deep-copy regression WOULD return:
    /// a fresh `Bytes::copy_from_slice` of the bytes at offset
    /// 4, holding the same content as the sub-slice but in a
    /// new allocation. The wrapping_sub against the segment's
    /// `buf_ptr` must yield some non-4 value (with overwhelming
    /// probability — distinct heap allocations don't land at a
    /// fixed offset of each other).
    #[test]
    fn read_zero_copy_pin_detects_deep_copy_via_wrapping_sub() {
        let mut seg = HeapSegment::new();
        let payload = b"the quick brown fox jumps over the lazy dog";
        seg.append(payload).unwrap();
        let buf_ptr = seg.buf_data_ptr();

        // Simulate the regression: a fresh allocation carrying
        // the same five bytes the zero-copy `read(4, 5)` would
        // produce. `Bytes::copy_from_slice` allocates a brand
        // new buffer; its data pointer is unrelated to
        // `buf_ptr`.
        let fake_deep_copy = bytes::Bytes::copy_from_slice(&payload[4..9]);
        assert_eq!(fake_deep_copy.as_ref(), b"quick");
        let fake_offset = (fake_deep_copy.as_ptr() as usize).wrapping_sub(buf_ptr as usize);
        // The two addresses live in different allocations. The
        // wrapping_sub is some arbitrary non-4 value — we can't
        // predict it, but we can assert it isn't 4 (the rare
        // collision case where the allocator happens to lay the
        // fresh buffer exactly 4 bytes past the segment buffer
        // is vanishingly improbable on any real allocator, and
        // even a deliberate adversary couldn't arrange it
        // through public API).
        assert_ne!(
            fake_offset, 4,
            "wrapping_sub form must distinguish a fresh allocation \
             from a same-allocation sub-slice — if these collide \
             the zero-copy pin would no longer detect a deep-copy \
             regression",
        );

        // And confirm the wrapping_sub form is non-UB by running
        // it across the two unrelated pointers without exploding.
        let _well_defined: usize = fake_offset;
    }

    #[test]
    fn test_append_many_empty_returns_current_end() {
        let mut seg = HeapSegment::new();
        seg.append(b"xyz").unwrap();
        // Empty batch is a no-op that returns the current end offset.
        let off = seg.append_many(&[]).unwrap();
        assert_eq!(off, 3);
        assert_eq!(seg.live_bytes(), 3);
    }

    /// The point of the piece list: an append while a reader holds a slice
    /// neither copies the live region nor moves it, and the reader's bytes
    /// stay what they were.
    #[test]
    fn append_under_a_held_slice_extends_the_same_allocation() {
        let mut seg = HeapSegment::with_capacity(1 << 16);
        let start = seg.buf_data_ptr() as usize;
        let mut held = Vec::new();
        for i in 0..100u8 {
            let at = seg.append(&[i; 100]).unwrap();
            held.push(seg.read(at, 100).unwrap());
        }
        for (i, slice) in held.iter().enumerate() {
            assert_eq!(slice.as_ptr() as usize, start + i * 100, "moved");
            assert!(slice.iter().all(|&b| b == i as u8));
        }
        assert_eq!(seg.allocs.len(), 1, "one allocation throughout");
    }

    /// Every operation, interleaved at random and with slices held across
    /// them, against a plain byte vector.
    #[test]
    fn matches_a_flat_buffer_under_random_operations() {
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |below: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % below
        };
        for round in 0..20 {
            let mut seg = HeapSegment::with_capacity(next(5_000) as usize);
            // Every byte ever written; offsets below `base` are evicted.
            let mut model: Vec<u8> = Vec::new();
            let mut base = 0u64;
            let mut records: Vec<(u64, u32)> = Vec::new();
            let mut held: Vec<(Bytes, Vec<u8>)> = Vec::new();
            for step in 0..2_000u64 {
                match next(10) {
                    0..=3 => {
                        let payload = vec![next(256) as u8; next(3_000) as usize];
                        let at = seg.append(&payload).unwrap();
                        assert_eq!(at, model.len() as u64);
                        records.push((at, payload.len() as u32));
                        model.extend_from_slice(&payload);
                    }
                    4 => {
                        let batch: Vec<Bytes> = (0..next(5))
                            .map(|_| Bytes::from(vec![next(256) as u8; next(900) as usize]))
                            .collect();
                        let first = seg.append_many(&batch).unwrap();
                        assert_eq!(first, model.len() as u64);
                        for payload in &batch {
                            records.push((model.len() as u64, payload.len() as u32));
                            model.extend_from_slice(payload);
                        }
                    }
                    5..=7 if !records.is_empty() => {
                        let (at, len) = records[next(records.len() as u64) as usize];
                        let got = seg.read(at, len);
                        if at < base {
                            assert!(got.is_none(), "evicted");
                            continue;
                        }
                        let want = &model[at as usize..][..len as usize];
                        assert_eq!(got.as_deref(), Some(want), "round {round} step {step}");
                        if next(2) == 0 {
                            held.push((got.unwrap(), want.to_vec()));
                        }
                    }
                    8 if !model.is_empty() => {
                        // Any range at all, payload boundaries or not.
                        let at = next(model.len() as u64);
                        let len = next(model.len() as u64 - at + 1);
                        let want = (at >= base).then(|| &model[at as usize..][..len as usize]);
                        assert_eq!(seg.read(at, len as u32).as_deref(), want);
                    }
                    _ if step % 7 == 0 && !records.is_empty() => {
                        let (to, _) = records[next(records.len() as u64) as usize];
                        let evicted = seg.evict_prefix_to(to);
                        assert_eq!(evicted, to.saturating_sub(base));
                        base = base.max(to);
                    }
                    _ => {
                        held.truncate(next(held.len() as u64 + 1) as usize);
                    }
                }
                assert_eq!(seg.base_offset(), base);
                assert_eq!(seg.live_bytes() as u64, model.len() as u64 - base);
                for (slice, want) in held.iter().rev().take(3) {
                    assert_eq!(slice, want, "a held slice changed");
                }
            }
        }
    }

    /// Retention must give memory back: what stays resident is bounded by
    /// the live bytes, not by what was ever written or reserved.
    #[test]
    fn eviction_releases_the_allocations_behind_it() {
        let mut seg = HeapSegment::with_capacity(16 << 20);
        let payload = vec![7u8; 4_096];
        let keep = 64 * payload.len() as u64;
        for _ in 0..8_192 {
            let at = seg.append(&payload).unwrap();
            seg.evict_prefix_to((at + payload.len() as u64).saturating_sub(keep));
        }
        assert_eq!(seg.live_bytes() as u64, keep);
        let resident: usize = seg.allocs.iter().map(|&(_, size)| size).sum();
        assert!(resident <= 2 * seg.live_bytes() + 2 * MAX_CHUNK_BYTES);
    }
}
