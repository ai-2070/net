//! Linux-specific optimizations for Net.
//!
//! This module provides:
//! - sendmmsg/recvmmsg for batched I/O
//! - io_uring support (optional)
//! - Socket configuration for high-throughput
//!
//! # Safety
//!
//! This module is a thin wrapper over libc syscalls (sendmmsg,
//! recvmmsg, setsockopt) and POSIX socket-message primitives
//! (mmsghdr, msghdr, sockaddr_in / sockaddr_in6). Every `unsafe`
//! block in this file falls into one of two contracts:
//!
//! 1. `std::mem::zeroed::<T>()` for a libc message-header POD
//!    (`mmsghdr`, `msghdr`, `sockaddr_in`, …). These structs are
//!    plain-data and all-zero is a valid bit pattern; the
//!    individual fields are populated by the caller before the
//!    syscall consumes them. Matches the standard libc idiom used
//!    by `nix`, `socket2`, and tokio's UDP wrappers.
//!
//! 2. `libc::{sendmmsg, recvmmsg, setsockopt}` calls with a
//!    caller-owned `RawFd`, message-vector pointer + length pair,
//!    and option pointer + length pair. The fd is borrowed from
//!    the owning `UdpSocket`; message pointers point to vectors
//!    whose lifetime outlives the call; lengths are exact element
//!    counts; option pointers point at stack-allocated `i32`s
//!    paired with `size_of::<i32>()`.
//!
//! The one exception is `BytesMut::set_len` in `collect_recv_slots`,
//! which carries its own `// SAFETY:` comment: a receive buffer's
//! length is claimed only after `recvmmsg` reports writing those bytes
//! (BUG_AUDIT_2026_11_14 LBAT-01).
//!
//! Per-block `// SAFETY:` comments would repeat one of those two
//! contracts ~15 times. The module-level `#![expect]` below
//! covers both while keeping the lint enforced everywhere else.
#![expect(
    clippy::undocumented_unsafe_blocks,
    reason = "module-wide libc-syscall + POD-zero-init contract documented in the # Safety section above"
)]
#![expect(
    clippy::multiple_unsafe_ops_per_block,
    reason = "Linux syscall wrappers compose pointer arithmetic + libc calls in single semantic operations (one batched sendmmsg / recvmmsg / configure_socket call)"
)]

use bytes::{Bytes, BytesMut};
use std::io;
use std::net::SocketAddr;
use std::os::unix::io::RawFd;

use super::protocol::MAX_DATAGRAM_SIZE;

/// Maximum number of messages in a single sendmmsg/recvmmsg call
pub const MAX_BATCH_SIZE: usize = 64;

/// Batched transport using sendmmsg/recvmmsg.
///
/// This provides significantly higher throughput than individual
/// send/recv calls by amortizing syscall overhead.
pub struct BatchedTransport {
    /// Socket file descriptor
    socket_fd: RawFd,
    /// Pre-allocated iovec structures
    iovecs: Vec<libc::iovec>,
    /// Pre-allocated mmsghdr structures
    msgs: Vec<libc::mmsghdr>,
    /// Pre-allocated sockaddr_in structures
    addrs: Vec<libc::sockaddr_in>,
    /// Receive buffers
    recv_buffers: Vec<BytesMut>,
}

// SAFETY: `BatchedTransport` is auto-`!Send` only because `iovecs`/`msgs`
// hold raw `libc::iovec`/`mmsghdr` pointers. Those pointers are *scratch*:
// every `send_batch_chunk`/`recv_batch*` call overwrites them at the top of
// the call to point into that call's own buffers, uses them solely for the
// duration of one synchronous syscall, and never reads them between calls —
// between calls they are inert integers. All access is through `&mut self`,
// so a value is only ever touched by one thread at a time and never aliased.
// Transferring ownership across threads (what `Send` permits — e.g. a Tokio
// task resumed on a different worker after an `.await`) therefore moves only
// inert bits; no pointer is dereferenced on the basis of which thread owns
// the struct. The router's send loop relies on this to hold one reusable
// transport across its await points instead of reallocating the scratch per
// flush. Not `Sync`: nothing here is designed for concurrent shared access.
unsafe impl Send for BatchedTransport {}

// Compile-time guard for the `unsafe impl Send` above: the router's send loop
// is a `Send` Tokio task that owns one `BatchedTransport` across its `.await`
// points, so a refactor that drops the impl (or adds a `!Send` field) must
// fail to build right here rather than as an opaque "future is not Send"
// error deep in the router. The closure is only type-checked, never called.
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<BatchedTransport>();
};

impl BatchedTransport {
    /// Create a new batched transport from a socket file descriptor,
    /// allocating both send-side scratch (iovecs/msgs/addrs) and the
    /// full recv-side 8KB-per-slot buffer set. Use this when the
    /// transport will be used for recvmmsg.
    pub fn new(socket_fd: RawFd) -> Self {
        Self::new_inner(socket_fd, true)
    }

    /// Like `new`, but skips the recv_buffers allocation (64 × 8KB =
    /// 512 KiB) for callers that only ever call `send_batch`. The
    /// full struct is returned with an empty `recv_buffers`; any
    /// `recv_*` call that needs them must use `new` instead.
    pub fn new_send_only(socket_fd: RawFd) -> Self {
        Self::new_inner(socket_fd, false)
    }

    fn new_inner(socket_fd: RawFd, with_recv_buffers: bool) -> Self {
        let mut iovecs = Vec::with_capacity(MAX_BATCH_SIZE);
        let mut msgs = Vec::with_capacity(MAX_BATCH_SIZE);
        let mut addrs = Vec::with_capacity(MAX_BATCH_SIZE);
        let mut recv_buffers = if with_recv_buffers {
            Vec::with_capacity(MAX_BATCH_SIZE)
        } else {
            Vec::new()
        };

        for _ in 0..MAX_BATCH_SIZE {
            iovecs.push(libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: 0,
            });

            addrs.push(unsafe { std::mem::zeroed() });

            // `mem::zeroed` rather than struct-literal: musl's
            // `libc::msghdr` carries private `__pad1` / `__pad2`
            // fields that aren't constructible from a literal,
            // and zero-init is the correct initial state for all
            // fields we use here. Same applies to every
            // `self.msgs[i].msg_hdr = ...` assignment below.
            msgs.push(unsafe { std::mem::zeroed() });

            if with_recv_buffers {
                recv_buffers.push(BytesMut::with_capacity(MAX_DATAGRAM_SIZE));
            }
        }

        Self {
            socket_fd,
            iovecs,
            msgs,
            addrs,
            recv_buffers,
        }
    }

    /// Send multiple packets in a single syscall.
    ///
    /// Returns the number of packets successfully sent — equal to
    /// `packets.len().min(MAX_BATCH_SIZE)` on full success.
    ///
    /// Previously returned `Ok(sent as usize)` after a single
    /// `sendmmsg`. Linux can return `0 < sent < count` on partial
    /// sends; the caller in this crate just recorded `sent` without
    /// re-queueing the tail, so packets `[sent..count)` were silently
    /// lost. For reliable streams `on_send` had already stashed each
    /// packet's bytes for retransmit, so they sat in `pending` "in
    /// flight" without ever reaching the wire — eventually NACK'd,
    /// but with extra latency that didn't need to happen.
    ///
    /// The fix is a small inner loop: re-issue `sendmmsg` on the
    /// unsent tail until either all packets ship, or the syscall
    /// returns a hard error, or we make zero progress (which we
    /// return as `Ok(sent_so_far)` rather than spinning forever).
    pub fn send_batch(&mut self, packets: &[Bytes], target: SocketAddr) -> io::Result<usize> {
        if packets.is_empty() {
            return Ok(0);
        }

        // Convert target address once; reused across every chunk.
        let target_addr = match target {
            SocketAddr::V4(addr) => {
                let mut sockaddr: libc::sockaddr_in = unsafe { std::mem::zeroed() };
                sockaddr.sin_family = libc::AF_INET as u16;
                sockaddr.sin_port = addr.port().to_be();
                sockaddr.sin_addr.s_addr = u32::from_ne_bytes(addr.ip().octets());
                sockaddr
            }
            SocketAddr::V6(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "IPv6 not yet supported for batched I/O",
                ));
            }
        };

        // Chunk internally rather than silently truncating to the
        // first `MAX_BATCH_SIZE` packets. Pre-fix `total =
        // packets.len().min(MAX_BATCH_SIZE)` returned `Ok(64)` for
        // any `packets.len() > 64`, and the caller compared the
        // returned count against `packets.len()` to detect partial
        // sends — so the silent truncation looked like a fully
        // successful 64-packet send. Reliable streams already
        // stashed the unsent tail's bytes for retransmit, so they
        // sat "in flight" without ever reaching the wire until
        // NACK'd.
        let mut total_sent: usize = 0;
        for chunk_start in (0..packets.len()).step_by(MAX_BATCH_SIZE) {
            let chunk_end = (chunk_start + MAX_BATCH_SIZE).min(packets.len());
            let chunk_len = chunk_end - chunk_start;
            let chunk_sent =
                self.send_batch_chunk(&packets[chunk_start..chunk_end], &target_addr)?;
            total_sent += chunk_sent;
            // Partial chunk send means the kernel back-pressured;
            // surface the running total rather than re-queueing
            // the tail and risking another partial.
            if chunk_sent < chunk_len {
                return Ok(total_sent);
            }
        }
        Ok(total_sent)
    }

    /// Send up to `MAX_BATCH_SIZE` packets in a single `sendmmsg`,
    /// retrying the tail on benign errors. Caller is responsible
    /// for ensuring `packets.len() <= MAX_BATCH_SIZE`.
    fn send_batch_chunk(
        &mut self,
        packets: &[Bytes],
        target_addr: &libc::sockaddr_in,
    ) -> io::Result<usize> {
        debug_assert!(packets.len() <= MAX_BATCH_SIZE);
        let total = packets.len();
        if total == 0 {
            return Ok(0);
        }

        // Setup messages for the chunk up front. The retry loop
        // below issues sendmmsg against the tail starting at
        // `&self.msgs[sent_so_far]`, so the slot contents remain
        // valid for the entire call.
        // `iov_base: *mut c_void` is the Linux ABI shape; the
        // kernel reads through this pointer for sendmmsg and
        // never writes. The const→mut cast at `packet.as_ptr()
        // as *mut _` below is API-mandated (libc::iovec doesn't
        // expose a read-only variant) and the actual behavior is
        // sound — the `&[Bytes]` argument keeps the storage alive
        // for the syscall's duration, and the kernel's reads
        // through `iov_base` don't violate Rust's aliasing model.
        //
        // Strict-provenance / Miri does flag the const→mut cast
        // as "pointer laundering" because Miri can't know the
        // kernel won't write. Documenting the soundness argument
        // here is the static answer; a dynamic answer would need
        // `pointer::with_addr` or a similar provenance-explicit
        // API once stabilized.
        for (i, packet) in packets.iter().enumerate() {
            self.iovecs[i] = libc::iovec {
                iov_base: packet.as_ptr() as *mut _,
                iov_len: packet.len(),
            };

            self.addrs[i] = *target_addr;

            // See `new_inner` for the rationale: musl's `msghdr`
            // has private padding fields, so we zero the struct
            // and overwrite the public fields rather than using a
            // struct literal.
            self.msgs[i].msg_hdr = unsafe { std::mem::zeroed() };
            self.msgs[i].msg_hdr.msg_name = &mut self.addrs[i] as *mut _ as *mut _;
            self.msgs[i].msg_hdr.msg_namelen = std::mem::size_of::<libc::sockaddr_in>() as u32;
            self.msgs[i].msg_hdr.msg_iov = &mut self.iovecs[i];
            self.msgs[i].msg_hdr.msg_iovlen = 1;
            self.msgs[i].msg_len = 0;
        }

        // Retry tail until either all packets ship, the kernel
        // returns a hard error, or we make zero progress.
        let mut sent_so_far: usize = 0;
        while sent_so_far < total {
            let remaining = total - sent_so_far;
            let sent = unsafe {
                libc::sendmmsg(
                    self.socket_fd,
                    self.msgs.as_mut_ptr().add(sent_so_far),
                    remaining as u32,
                    0,
                )
            };

            if sent < 0 {
                let err = io::Error::last_os_error();
                // EINTR is benign — retry the tail. Same for
                // EAGAIN/EWOULDBLOCK only when *no* progress has
                // been made; otherwise we surface the partial
                // count and let the caller decide.
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if sent_so_far > 0 {
                    return Ok(sent_so_far);
                }
                return Err(err);
            }
            let sent = sent as usize;
            if sent == 0 {
                // Zero progress — bail with what we got. Should
                // not happen on a healthy socket; treating it as
                // an indefinite spin would be worse than
                // surfacing the partial count.
                break;
            }
            sent_so_far += sent;
        }

        Ok(sent_so_far)
    }

    /// Receive multiple packets in a single syscall.
    ///
    /// Returns a vector of (data, source_address) tuples.
    pub fn recv_batch(&mut self, max_count: usize) -> io::Result<Vec<(Bytes, SocketAddr)>> {
        let count = max_count.min(MAX_BATCH_SIZE);
        if count == 0 {
            return Ok(Vec::new());
        }

        // A `BatchedTransport` constructed via `new_send_only`
        // skips the `recv_buffers` allocation, so indexing into them
        // below would panic with index-out-of-bounds. Surface the
        // misuse as an explicit error instead.
        if self.recv_buffers.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "BatchedTransport constructed via `new_send_only` cannot \
                 receive packets — use `new` if recv is needed",
            ));
        }

        self.prepare_recv_slots(count);

        // Receive (non-blocking)
        let received = unsafe {
            libc::recvmmsg(
                self.socket_fd,
                self.msgs.as_mut_ptr(),
                count as u32,
                // `as _` so the constant matches `recvmmsg`'s
                // flags-arg type — `c_int` on glibc, `c_uint` on
                // musl.
                libc::MSG_DONTWAIT as _,
                std::ptr::null_mut(),
            )
        };

        if received < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::WouldBlock {
                return Ok(Vec::new());
            }
            return Err(err);
        }

        self.collect_recv_slots(received as usize)
    }

    /// Wait until the socket has something to receive (or an error to report),
    /// for at most `timeout`. Returns whether it has.
    ///
    /// `poll(2)`, so the wait is this call's alone: a blocking receive or
    /// `SO_RCVTIMEO` would put a mode on a socket that others share.
    pub fn wait_readable(&self, timeout: std::time::Duration) -> io::Result<bool> {
        let mut fd = libc::pollfd {
            fd: self.socket_fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let millis = libc::c_int::try_from(timeout.as_millis()).unwrap_or(libc::c_int::MAX);
        // SAFETY: `fd` is one valid, exclusively borrowed `pollfd`, and the
        // count passed is one.
        let ready = unsafe { libc::poll(&mut fd, 1, millis) };
        match ready {
            -1 => Err(io::Error::last_os_error()),
            0 => Ok(false),
            _ if fd.revents & libc::POLLNVAL != 0 => Err(io::Error::from_raw_os_error(libc::EBADF)),
            _ => Ok(true),
        }
    }

    /// Receive multiple packets, blocking until at least one is available.
    #[allow(dead_code)]
    pub fn recv_batch_blocking(
        &mut self,
        max_count: usize,
    ) -> io::Result<Vec<(Bytes, SocketAddr)>> {
        let count = max_count.min(MAX_BATCH_SIZE);
        if count == 0 {
            return Ok(Vec::new());
        }

        // See `recv_batch` for the rationale on this guard.
        if self.recv_buffers.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "BatchedTransport constructed via `new_send_only` cannot \
                 receive packets — use `new` if recv is needed",
            ));
        }

        self.prepare_recv_slots(count);

        // Receive (blocking)
        let received = unsafe {
            libc::recvmmsg(
                self.socket_fd,
                self.msgs.as_mut_ptr(),
                count as u32,
                // Blocking. `as _` for the same flags-arg type
                // mismatch between glibc/musl noted above.
                0_i32 as _,
                std::ptr::null_mut(),
            )
        };

        if received < 0 {
            return Err(io::Error::last_os_error());
        }

        self.collect_recv_slots(received as usize)
    }

    /// Point the first `count` msghdr/iovec slots at their receive
    /// buffers' spare capacity.
    ///
    /// Per crypto-session perf #131 (Issue A) the slots are not
    /// pre-zeroed: that cost a ~512 KiB memset per batch call
    /// (MAX_BATCH_SIZE × MAX_DATAGRAM_SIZE) only for the kernel to
    /// overwrite the bytes. The buffers stay at length 0 here, and the
    /// iovec points at their *uninitialized spare capacity*, which is
    /// what `recvmmsg` writes into.
    ///
    /// BUG_AUDIT_2026_11_14 LBAT-01: this used to `set_len(MAX_DATAGRAM_SIZE)`
    /// before the syscall and then take `as_mut_ptr()`, which goes
    /// through `DerefMut` and builds a `&mut [u8]` over uninitialized
    /// memory. That is undefined behaviour the moment the slice exists,
    /// whatever is read later, and it happened on every receive,
    /// including an empty `WouldBlock` one. A length is now claimed only
    /// in [`Self::collect_recv_slots`], and only for bytes the kernel
    /// reported writing.
    fn prepare_recv_slots(&mut self, count: usize) {
        for i in 0..count {
            let buffer = &mut self.recv_buffers[i];
            buffer.clear();
            buffer.reserve(MAX_DATAGRAM_SIZE);
            // `spare_capacity_mut` yields `&mut [MaybeUninit<u8>]`, so no
            // initialized-byte slice is ever formed over these bytes.
            let spare = buffer.spare_capacity_mut();
            debug_assert!(spare.len() >= MAX_DATAGRAM_SIZE);

            self.iovecs[i] = libc::iovec {
                iov_base: spare.as_mut_ptr() as *mut libc::c_void,
                iov_len: MAX_DATAGRAM_SIZE,
            };

            self.addrs[i] = unsafe { std::mem::zeroed() };

            // See `new_inner` for the zero-then-assign rationale.
            self.msgs[i].msg_hdr = unsafe { std::mem::zeroed() };
            self.msgs[i].msg_hdr.msg_name = &mut self.addrs[i] as *mut _ as *mut _;
            self.msgs[i].msg_hdr.msg_namelen = std::mem::size_of::<libc::sockaddr_in>() as u32;
            self.msgs[i].msg_hdr.msg_iov = &mut self.iovecs[i];
            self.msgs[i].msg_hdr.msg_iovlen = 1;
            self.msgs[i].msg_len = 0;
        }
    }

    /// Take the first `received` slots that `recvmmsg` filled, each set
    /// to exactly the length the kernel reported.
    fn collect_recv_slots(&mut self, received: usize) -> io::Result<Vec<(Bytes, SocketAddr)>> {
        let mut results = Vec::with_capacity(received);
        for i in 0..received {
            // The kernel never reports more than `iov_len`; clamp anyway
            // so the length claimed below can never exceed what the
            // iovec allowed it to write.
            let len = (self.msgs[i].msg_len as usize).min(MAX_DATAGRAM_SIZE);
            let mut buffer = std::mem::replace(
                &mut self.recv_buffers[i],
                BytesMut::with_capacity(MAX_DATAGRAM_SIZE),
            );
            // SAFETY: `prepare_recv_slots` pointed this slot's iovec at
            // the start of `buffer`'s spare capacity (its length was 0)
            // with `iov_len = MAX_DATAGRAM_SIZE`, and `recvmmsg` reported
            // writing `msg_len` bytes there. `len <= MAX_DATAGRAM_SIZE <=
            // capacity`, and bytes `[0, len)` are initialized.
            unsafe {
                buffer.set_len(len);
            }

            let addr = sockaddr_to_socket_addr(&self.addrs[i])?;
            results.push((buffer.freeze(), addr));
        }
        Ok(results)
    }
}

impl std::fmt::Debug for BatchedTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BatchedTransport")
            .field("socket_fd", &self.socket_fd)
            .field("max_batch_size", &MAX_BATCH_SIZE)
            .finish()
    }
}

/// Convert sockaddr_in to SocketAddr
fn sockaddr_to_socket_addr(addr: &libc::sockaddr_in) -> io::Result<SocketAddr> {
    let ip = std::net::Ipv4Addr::from(u32::from_be(addr.sin_addr.s_addr));
    let port = u16::from_be(addr.sin_port);
    Ok(SocketAddr::new(ip.into(), port))
}

/// Configure socket for high-throughput operation.
pub fn configure_socket_for_throughput(fd: RawFd) -> io::Result<()> {
    // Increase buffer sizes
    unsafe {
        let recv_buf: i32 = 64 * 1024 * 1024; // 64 MB
        let send_buf: i32 = 64 * 1024 * 1024; // 64 MB

        if libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            &recv_buf as *const _ as *const libc::c_void,
            std::mem::size_of::<i32>() as u32,
        ) < 0
        {
            return Err(io::Error::last_os_error());
        }

        if libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            &send_buf as *const _ as *const libc::c_void,
            std::mem::size_of::<i32>() as u32,
        ) < 0
        {
            return Err(io::Error::last_os_error());
        }

        // Enable busy polling (reduces latency)
        let busy_poll: i32 = 50; // microseconds
        let _ = libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            &busy_poll as *const _ as *const libc::c_void,
            std::mem::size_of::<i32>() as u32,
        );

        // Disable fragmentation
        let pmtu: i32 = libc::IP_PMTUDISC_DO;
        let _ = libc::setsockopt(
            fd,
            libc::IPPROTO_IP,
            libc::IP_MTU_DISCOVER,
            &pmtu as *const _ as *const libc::c_void,
            std::mem::size_of::<i32>() as u32,
        );
    }

    Ok(())
}

/// Enable nanosecond timestamps on the socket.
#[allow(dead_code)]
pub fn enable_timestamps(fd: RawFd) -> io::Result<()> {
    unsafe {
        let enable: i32 = 1;
        if libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_TIMESTAMPNS,
            &enable as *const _ as *const libc::c_void,
            std::mem::size_of::<i32>() as u32,
        ) < 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::UdpSocket;
    use std::os::unix::io::AsRawFd;

    /// Source pin: crypto-session perf #131 (Issue A) — the
    /// recvmmsg batched receive paths MUST NOT pre-zero the
    /// receive buffer slots. Pre-fix every batch call paid a
    /// ~512 KiB memset (MAX_BATCH_SIZE × MAX_DATAGRAM_SIZE) just for
    /// the kernel to overwrite the same bytes immediately. A
    /// regression that flips back to the legacy form would
    /// re-introduce that bandwidth waste. Pin via source
    /// inspection since the wasted memset is observable only as
    /// a microbenchmark regression at runtime.
    ///
    /// Per cubic-dev-ai code review: the search patterns are
    /// assembled at runtime (rather than written as inline
    /// string literals) so this test's own assertions don't
    /// match themselves in the inspected source — the file
    /// contains `"resize({}, 0)"` and `"MAX_DATAGRAM_SIZE"` as
    /// separate literals, neither of which equals the
    /// runtime-built needle `"resize(MAX_DATAGRAM_SIZE, 0)"`.
    #[test]
    fn batched_recv_must_use_set_len_not_resize_zero() {
        let src = include_str!("linux.rs");
        let src_no_comments: String = src
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        // Build the needle at runtime — the source contains the
        // template `"resize({}, 0)"` and the identifier
        // `"MAX_DATAGRAM_SIZE"` as separate string pieces; only
        // their interpolated combination matches actual
        // production code that pre-zeros the buffer.
        let bad_needle = format!("resize({}, 0)", "MAX_DATAGRAM_SIZE");
        assert!(
            !src_no_comments.contains(&bad_needle),
            "regression: recvmmsg batched recv must NOT pre-zero \
             slot buffers per crypto-session perf #131A; pre-fix \
             this memset ~512 KiB per batch call only for the \
             kernel to overwrite the bytes immediately."
        );
        // BUG_AUDIT_2026_11_14 LBAT-01: the no-memset path must hand
        // recvmmsg the buffers' spare capacity, NOT claim the whole slot
        // as initialized first. `set_len(MAX_DATAGRAM_SIZE)` before the
        // syscall built an initialized-byte slice over uninitialized
        // memory (undefined behaviour).
        let ub_needle = format!("{}({})", "set_len", "MAX_DATAGRAM_SIZE");
        assert!(
            !src_no_comments.contains(&ub_needle),
            "regression (LBAT-01): batched recv must not claim slot \
             capacity as initialized before recvmmsg writes it."
        );
        let good_needle = format!("{}()", "spare_capacity_mut");
        assert!(
            src_no_comments.contains(&good_needle),
            "regression: batched recv setup must point recvmmsg at \
             the buffers' spare capacity so it writes without a \
             pre-zero pass."
        );
    }

    /// BUG_AUDIT_2026_11_14 LBAT-01: a receive that writes nothing must
    /// leave every slot at length 0. Before the fix, each prepared slot
    /// was `set_len(MAX_DATAGRAM_SIZE)` before `recvmmsg`, so after an
    /// empty `WouldBlock` receive the slots claimed 8 KiB of
    /// uninitialized bytes as initialized.
    #[test]
    fn empty_recv_leaves_slots_uninitialized_and_unclaimed() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        let mut transport = BatchedTransport::new(socket.as_raw_fd());

        let received = transport.recv_batch(MAX_BATCH_SIZE).unwrap();
        assert!(received.is_empty());
        for (i, slot) in transport.recv_buffers.iter().enumerate() {
            assert_eq!(slot.len(), 0, "slot {i} claims bytes nobody wrote");
            assert!(slot.capacity() >= MAX_DATAGRAM_SIZE);
        }
    }

    /// LBAT-01: each received datagram comes back at exactly its sent
    /// length (including an empty one and a max-size one); slots the
    /// kernel did not fill stay unclaimed.
    #[test]
    fn recv_claims_exactly_the_received_lengths() {
        let rx = UdpSocket::bind("127.0.0.1:0").unwrap();
        rx.set_nonblocking(true).unwrap();
        let tx = UdpSocket::bind("127.0.0.1:0").unwrap();
        let rx_addr = rx.local_addr().unwrap();

        let big = vec![0xA5u8; MAX_DATAGRAM_SIZE];
        let payloads: [&[u8]; 3] = [b"", b"seven b", &big];
        for p in payloads {
            tx.send_to(p, rx_addr).unwrap();
        }
        std::thread::sleep(std::time::Duration::from_millis(20));

        let mut transport = BatchedTransport::new(rx.as_raw_fd());
        let received = transport.recv_batch(MAX_BATCH_SIZE).unwrap();
        assert_eq!(received.len(), payloads.len());
        for (got, want) in received.iter().zip(payloads) {
            assert_eq!(&got.0[..], want);
        }
        for slot in &transport.recv_buffers[payloads.len()..] {
            assert_eq!(slot.len(), 0);
        }
    }

    #[test]
    fn test_batched_transport_creation() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let fd = socket.as_raw_fd();
        let transport = BatchedTransport::new(fd);

        assert!(transport.iovecs.len() == MAX_BATCH_SIZE);
        assert!(transport.msgs.len() == MAX_BATCH_SIZE);
    }

    #[test]
    fn test_send_recv_batch() {
        let socket1 = UdpSocket::bind("127.0.0.1:0").unwrap();
        let socket2 = UdpSocket::bind("127.0.0.1:0").unwrap();

        socket1.set_nonblocking(true).unwrap();
        socket2.set_nonblocking(true).unwrap();

        let addr1 = socket1.local_addr().unwrap();
        let addr2 = socket2.local_addr().unwrap();

        let mut transport1 = BatchedTransport::new(socket1.as_raw_fd());
        let mut transport2 = BatchedTransport::new(socket2.as_raw_fd());

        // Send batch from transport2 to transport1
        let packets = vec![
            Bytes::from_static(b"packet1"),
            Bytes::from_static(b"packet2"),
            Bytes::from_static(b"packet3"),
        ];

        let sent = transport2.send_batch(&packets, addr1).unwrap();
        assert_eq!(sent, 3);

        // Small delay for packets to arrive
        std::thread::sleep(std::time::Duration::from_millis(10));

        // Receive batch on transport1
        let received = transport1.recv_batch(10).unwrap();
        assert_eq!(received.len(), 3);

        assert_eq!(&received[0].0[..], b"packet1");
        assert_eq!(&received[1].0[..], b"packet2");
        assert_eq!(&received[2].0[..], b"packet3");

        for (_, source) in &received {
            assert_eq!(*source, addr2);
        }
    }

    #[test]
    fn test_configure_socket() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let fd = socket.as_raw_fd();

        // Should not fail
        configure_socket_for_throughput(fd).unwrap();
    }

    /// Regression for BUG_AUDIT_2026_04_30_CORE.md #90:
    /// `BatchedTransport::new_send_only` skips the `recv_buffers`
    /// allocation, leaving the vector empty. Pre-fix, calling
    /// `recv_batch` on a send-only transport panicked with
    /// index-out-of-bounds at the first `self.recv_buffers[i]
    /// .resize(...)` line. The fix surfaces the misuse as an
    /// `io::ErrorKind::Unsupported` instead.
    #[test]
    fn recv_batch_returns_unsupported_for_send_only_transport() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let fd = socket.as_raw_fd();
        let mut transport = BatchedTransport::new_send_only(fd);

        let err = transport
            .recv_batch(8)
            .expect_err("send-only recv must surface Unsupported, not panic");
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);

        let err_blocking = transport
            .recv_batch_blocking(8)
            .expect_err("send-only recv_batch_blocking must also surface Unsupported");
        assert_eq!(err_blocking.kind(), io::ErrorKind::Unsupported);

        // Sanity: a `new()` (recv-capable) transport doesn't trip
        // the guard. We don't actually assert success of recv (no
        // packets are arriving), just that the guard isn't fired.
        let mut recv_transport = BatchedTransport::new(fd);
        // 0-count is the explicit no-op path before the guard.
        let zero = recv_transport.recv_batch(0).unwrap();
        assert!(zero.is_empty());
    }

    /// Empty-input fast path for `send_batch` (linux.rs:145-147).
    /// Returns `Ok(0)` without touching the kernel; coverage saw
    /// this branch as untested.
    #[test]
    fn send_batch_with_empty_input_returns_ok_zero() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let mut transport = BatchedTransport::new_send_only(socket.as_raw_fd());
        // Any target — the empty-input check returns before the
        // SocketAddr discriminant is read.
        let target: SocketAddr = "127.0.0.1:9999".parse().unwrap();
        let sent = transport.send_batch(&[], target).unwrap();
        assert_eq!(sent, 0, "empty input must short-circuit to Ok(0)");
    }

    /// IPv6 rejection (linux.rs:159-162). Pre-fix the IPv6 branch
    /// silently treated the address as IPv4 + got EINVAL deep in
    /// sendmmsg; the explicit `ErrorKind::Unsupported` surfaces
    /// the missing-feature contract at the API boundary.
    #[test]
    fn send_batch_rejects_ipv6_target_with_unsupported_kind() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let mut transport = BatchedTransport::new_send_only(socket.as_raw_fd());
        let target: SocketAddr = "[::1]:9999".parse().unwrap();
        let packets = vec![Bytes::from_static(b"x")];
        let err = transport
            .send_batch(&packets, target)
            .expect_err("IPv6 target must surface Unsupported");
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
    }

    /// Chunking path in `send_batch` (linux.rs:166-189). With more
    /// than `MAX_BATCH_SIZE` packets the helper splits the input
    /// into `MAX_BATCH_SIZE`-element chunks and sums the sent
    /// counts; pre-fix it silently truncated to the first 64.
    /// Sending 65 packets must report sending all 65 — or, if the
    /// kernel back-pressures, a count > 64 so the chunked second
    /// pass is observable.
    #[test]
    fn send_batch_chunks_inputs_larger_than_max_batch_size() {
        let socket1 = UdpSocket::bind("127.0.0.1:0").unwrap();
        let socket2 = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket1.set_nonblocking(true).unwrap();
        socket2.set_nonblocking(true).unwrap();
        let addr1 = socket1.local_addr().unwrap();

        let mut transport2 = BatchedTransport::new_send_only(socket2.as_raw_fd());

        // 65 packets = 1 + MAX_BATCH_SIZE → forces a second chunk
        // through `send_batch_chunk`.
        let total = MAX_BATCH_SIZE + 1;
        let packets: Vec<Bytes> = (0..total)
            .map(|i| Bytes::copy_from_slice(format!("chunk-{i:03}").as_bytes()))
            .collect();
        let sent = transport2
            .send_batch(&packets, addr1)
            .expect("chunked send_batch");
        // Loopback can back-pressure on bursts; we don't assert
        // exact equality with `total`, only that the chunked path
        // delivered MORE than `MAX_BATCH_SIZE` — which is only
        // possible if the second chunk ran.
        assert!(
            sent > MAX_BATCH_SIZE,
            "send_batch with {total} packets reported only {sent}; \
             chunking past MAX_BATCH_SIZE = {MAX_BATCH_SIZE} did not run"
        );
    }

    /// One transport, reused across calls to different targets — the exact
    /// shape the router's send loop now relies on (it owns a single
    /// `BatchedTransport` for its lifetime and flushes each dest group
    /// through it). Each `send_batch` rewrites the iovec/addr scratch from
    /// scratch, so a single transport must deliver each batch to the right
    /// peer, in order, with no bleed-through from a prior call's pointers.
    #[test]
    fn send_batch_reuses_one_transport_across_targets() {
        let recv_a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let recv_b = UdpSocket::bind("127.0.0.1:0").unwrap();
        let send_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        let timeout = std::time::Duration::from_secs(2);
        // Hard-bound each recv so a misroute (e.g. a stale target from the
        // previous call) surfaces as a timeout failure, not a hung test.
        recv_a.set_read_timeout(Some(timeout)).unwrap();
        recv_b.set_read_timeout(Some(timeout)).unwrap();
        let addr_a = recv_a.local_addr().unwrap();
        let addr_b = recv_b.local_addr().unwrap();

        let mut transport = BatchedTransport::new_send_only(send_sock.as_raw_fd());

        // Call 1 → A (two packets), call 2 → B, call 3 → A again. The
        // interleaving forces the scratch to retarget A→B→A across reuses.
        assert_eq!(
            transport
                .send_batch(
                    &[Bytes::from_static(b"a1"), Bytes::from_static(b"a2")],
                    addr_a
                )
                .unwrap(),
            2
        );
        assert_eq!(
            transport
                .send_batch(&[Bytes::from_static(b"b1")], addr_b)
                .unwrap(),
            1
        );
        assert_eq!(
            transport
                .send_batch(&[Bytes::from_static(b"a3")], addr_a)
                .unwrap(),
            1
        );

        // A receives a1, a2, a3 in send order (loopback preserves per-peer
        // order); B receives exactly b1 — proving the per-call rewrite.
        let mut buf = [0u8; 16];
        let recv = |s: &UdpSocket, b: &mut [u8]| {
            let n = s.recv(b).expect("recv within timeout");
            b[..n].to_vec()
        };
        assert_eq!(&recv(&recv_a, &mut buf)[..], &b"a1"[..]);
        assert_eq!(&recv(&recv_a, &mut buf)[..], &b"a2"[..]);
        assert_eq!(&recv(&recv_a, &mut buf)[..], &b"a3"[..]);
        assert_eq!(&recv(&recv_b, &mut buf)[..], &b"b1"[..]);
    }

    /// `recv_batch_blocking` happy path (linux.rs:370-440). The
    /// non-blocking `recv_batch` is exercised in
    /// `test_send_recv_batch`; the blocking variant has its own
    /// recvmmsg call (flags = 0 instead of MSG_DONTWAIT) and was
    /// completely uncovered. Send a packet, then poll the
    /// blocking recv with a small timeout via std-side
    /// `set_read_timeout` so the test can't hang.
    #[test]
    fn recv_batch_blocking_delivers_loopback_packets() {
        let recv_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        let send_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        let recv_addr = recv_sock.local_addr().unwrap();

        // Hard-bound the blocking recvmmsg so a regression where
        // it actually blocks forever surfaces as a test failure,
        // not a hung CI job.
        recv_sock
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();

        let mut transport = BatchedTransport::new(recv_sock.as_raw_fd());

        // Send three packets via the std socket first so the
        // kernel buffer is already populated when recv_batch_blocking
        // wakes up — keeps the test deterministic on loaded
        // runners.
        for i in 0u8..3 {
            send_sock
                .send_to(&[0xCC, i, 0xDD], recv_addr)
                .expect("send loopback");
        }

        let received = transport
            .recv_batch_blocking(8)
            .expect("recv_batch_blocking");
        // We expect 3 but accept anything >0 — recvmmsg may
        // return packets in multiple syscalls under loopback
        // and we only assert the path ran at least once.
        assert!(
            !received.is_empty(),
            "recv_batch_blocking returned 0 packets after 3 loopback sends"
        );
    }

    /// `enable_timestamps` (linux.rs:514-529). Setsockopt with
    /// SO_TIMESTAMPNS on a fresh loopback UDP socket; should
    /// succeed on any kernel >= 2.6.30 (i.e., every Linux runner
    /// CI uses). The body is short but was 100% uncovered.
    #[test]
    fn enable_timestamps_succeeds_on_fresh_socket() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        enable_timestamps(socket.as_raw_fd())
            .expect("SO_TIMESTAMPNS must accept on a fresh DGRAM socket");
    }

    #[test]
    fn wait_readable_reports_data_timeouts_and_a_closed_socket() {
        use std::time::{Duration, Instant};
        let recv = UdpSocket::bind("127.0.0.1:0").unwrap();
        let transport = BatchedTransport::new(recv.as_raw_fd());

        let started = Instant::now();
        let quiet = transport.wait_readable(Duration::from_millis(30)).unwrap();
        assert!(!quiet);
        assert!(started.elapsed() >= Duration::from_millis(25));

        let send = UdpSocket::bind("127.0.0.1:0").unwrap();
        send.send_to(b"x", recv.local_addr().unwrap()).unwrap();
        assert!(transport.wait_readable(Duration::from_secs(5)).unwrap());

        // Not an fd any process has open. (Closing a real one would race
        // other tests for its number.)
        let closed = BatchedTransport::new(i32::MAX);
        let error = closed.wait_readable(Duration::from_secs(5)).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EBADF));
    }
}
