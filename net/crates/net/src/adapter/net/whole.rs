//! Sending one datagram that IP must not cut up.
//!
//! Whether it may is an option of the socket and not of a datagram, and
//! everything else this node sends may be cut up: an event for a peer that
//! takes no pieces has no other way. So the option is on for one send at a time.
//! Another thread's datagram may go out meanwhile. If it is too large for this
//! host's link the send fails, and [`Whole::or_retry`] sends it again; if it is
//! too large for a later one it is lost, as any datagram can be.

use std::io;
use std::net::SocketAddr;

use tokio::net::UdpSocket;

/// The switch of one socket.
#[derive(Debug, Default)]
pub(super) struct Whole {
    /// Held while the option is on.
    on: parking_lot::Mutex<()>,
}

impl Whole {
    /// Send `packet` in one piece or not at all. An error that [`never_whole`]
    /// recognizes means that this host cannot.
    pub(super) fn try_send(
        &self,
        socket: &UdpSocket,
        packet: &[u8],
        to: SocketAddr,
    ) -> io::Result<usize> {
        let _on = self.on.lock();
        let v4 = is_v4(to);
        set_whole(socket, v4, true)
            .map_err(|error| io::Error::new(io::ErrorKind::Unsupported, error))?;
        let sent = socket.try_send_to(packet, to);
        let off = set_whole(socket, v4, false);
        sent.and_then(|bytes| off.map(|()| bytes))
    }

    /// `sent`, or if it failed because the option was on for another datagram,
    /// the same datagram again.
    #[inline]
    pub(super) fn or_retry(
        &self,
        sent: io::Result<usize>,
        socket: &UdpSocket,
        packet: &[u8],
        to: SocketAddr,
    ) -> io::Result<usize> {
        match sent {
            Err(error) if too_large(&error) => {
                let _off = self.on.lock();
                socket.try_send_to(packet, to)
            }
            sent => sent,
        }
    }

    /// [`Self::or_retry`] for a sender that waits while the socket is full.
    pub(super) async fn or_wait(
        &self,
        sent: io::Result<usize>,
        socket: &UdpSocket,
        packet: &[u8],
        to: SocketAddr,
    ) -> io::Result<usize> {
        let mut sent = self.or_retry(sent, socket, packet, to);
        while matches!(&sent, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
            socket.writable().await?;
            // The option may be on again.
            sent = self.or_retry(socket.try_send_to(packet, to), socket, packet, to);
        }
        sent
    }
}

/// Whether `error` says that a datagram is too large to go out.
pub(super) fn too_large(error: &io::Error) -> bool {
    #[cfg(unix)]
    const TOO_LARGE: i32 = libc::EMSGSIZE;
    #[cfg(windows)]
    const TOO_LARGE: i32 = windows_sys::Win32::Networking::WinSock::WSAEMSGSIZE;
    #[cfg(any(unix, windows))]
    return error.raw_os_error() == Some(TOO_LARGE);
    #[cfg(not(any(unix, windows)))]
    {
        let _ = error;
        false
    }
}

/// Whether `error`, from [`Whole::try_send`], is about the datagram's size: this
/// host's link does not take it, or the system cannot send one that must not be
/// cut up. Any other error may be gone the next time.
pub(super) fn never_whole(error: &io::Error) -> bool {
    too_large(error) || error.kind() == io::ErrorKind::Unsupported
}

/// Let IP cut up what `socket` sends, also in a system that finds the size
/// itself, as Linux does: where the routers' word does not arrive, that loses
/// every datagram that is too large.
pub(super) fn may_be_cut(socket: &socket2::Socket, local: SocketAddr) {
    // An IPv6 socket may send to IPv4 addresses too.
    for v4 in [true, false] {
        if v4 || local.is_ipv6() {
            if let Err(error) = set_whole(socket, v4, false) {
                tracing::debug!(%error, v4, "cannot let IP cut up datagrams");
            }
        }
    }
}

fn is_v4(addr: SocketAddr) -> bool {
    match addr {
        SocketAddr::V4(_) => true,
        SocketAddr::V6(addr) => addr.ip().to_ipv4_mapped().is_some(),
    }
}

#[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
fn set_whole(socket: &impl std::os::fd::AsRawFd, v4: bool, whole: bool) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let (level, name, value) = match (v4, whole) {
        // "Probe" also ignores what the system believes the path to take.
        (true, true) => (
            libc::IPPROTO_IP,
            libc::IP_MTU_DISCOVER,
            libc::IP_PMTUDISC_PROBE,
        ),
        (true, false) => (
            libc::IPPROTO_IP,
            libc::IP_MTU_DISCOVER,
            libc::IP_PMTUDISC_DONT,
        ),
        (false, true) => (
            libc::IPPROTO_IPV6,
            libc::IPV6_MTU_DISCOVER,
            libc::IPV6_PMTUDISC_PROBE,
        ),
        (false, false) => (
            libc::IPPROTO_IPV6,
            libc::IPV6_MTU_DISCOVER,
            libc::IPV6_PMTUDISC_DONT,
        ),
    };
    #[cfg(target_vendor = "apple")]
    let (level, name, value) = if v4 {
        (
            libc::IPPROTO_IP,
            libc::IP_DONTFRAG,
            libc::c_int::from(whole),
        )
    } else {
        (
            libc::IPPROTO_IPV6,
            libc::IPV6_DONTFRAG,
            libc::c_int::from(whole),
        )
    };
    // SAFETY: the socket is open for the whole call, and the value is a live
    // `c_int` of the length that is given.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            name,
            std::ptr::from_ref(&value).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(windows)]
fn set_whole(
    socket: &impl std::os::windows::io::AsRawSocket,
    v4: bool,
    whole: bool,
) -> io::Result<()> {
    use windows_sys::Win32::Networking::WinSock::{
        setsockopt, IPPROTO_IP, IPPROTO_IPV6, IPV6_DONTFRAG, IP_DONTFRAGMENT, SOCKET,
    };
    let (level, name) = if v4 {
        (IPPROTO_IP, IP_DONTFRAGMENT)
    } else {
        (IPPROTO_IPV6, IPV6_DONTFRAG)
    };
    let value = i32::from(whole);
    // SAFETY: the socket is open for the whole call, and the value is a live
    // `i32` of the length that is given.
    let result = unsafe {
        setsockopt(
            socket.as_raw_socket() as SOCKET,
            level,
            name,
            std::ptr::from_ref(&value).cast(),
            std::mem::size_of::<i32>() as i32,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_vendor = "apple",
    windows
)))]
fn set_whole<S>(_: &S, _: bool, whole: bool) -> io::Result<()> {
    if whole {
        Err(io::ErrorKind::Unsupported.into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(target_os = "linux", target_vendor = "apple", windows))]
    #[tokio::test]
    async fn one_datagram_goes_whole_and_the_next_need_not() {
        for bind in ["127.0.0.1:0", "[::1]:0"] {
            let (Ok(from), Ok(to)) = (UdpSocket::bind(bind).await, UdpSocket::bind(bind).await)
            else {
                continue;
            };
            let to_addr = to.local_addr().unwrap();
            from.writable().await.unwrap();
            let whole = Whole::default();
            assert_eq!(
                whole.try_send(&from, &[7; 1_472], to_addr).unwrap(),
                1_472,
                "{bind}"
            );
            let mut buf = [0; 2_000];
            assert_eq!(to.recv(&mut buf).await.unwrap(), 1_472);
            let sent = from.try_send_to(&[8; 1_000], to_addr);
            let sent = whole.or_retry(sent, &from, &[8; 1_000], to_addr);
            assert_eq!(sent.unwrap(), 1_000);
            assert_eq!(to.recv(&mut buf).await.unwrap(), 1_000);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_full_socket_is_waited_for() {
        let bind = || UdpSocket::bind("127.0.0.1:0");
        let (from, to) = (bind().await.unwrap(), bind().await.unwrap());
        let to_addr = to.local_addr().unwrap();
        for failed in [
            io::Error::from_raw_os_error(libc::EMSGSIZE),
            io::ErrorKind::WouldBlock.into(),
        ] {
            let whole = Whole::default();
            let sent = whole.or_wait(Err(failed), &from, &[9; 100], to_addr);
            assert_eq!(sent.await.unwrap(), 100);
            assert_eq!(to.recv(&mut [0; 200]).await.unwrap(), 100);
        }
        let down = Err(io::Error::from_raw_os_error(libc::ENETDOWN));
        let whole = Whole::default();
        let sent = whole.or_wait(down, &from, &[9; 100], to_addr).await;
        assert_eq!(sent.unwrap_err().raw_os_error(), Some(libc::ENETDOWN));
    }

    #[cfg(unix)]
    #[test]
    fn a_network_that_is_down_says_nothing_about_the_size() {
        let os = io::Error::from_raw_os_error;
        assert!(never_whole(&os(libc::EMSGSIZE)));
        assert!(never_whole(&io::ErrorKind::Unsupported.into()));
        for error in [
            libc::ENETUNREACH,
            libc::ENOBUFS,
            libc::ENETDOWN,
            libc::EPERM,
        ] {
            assert!(!never_whole(&os(error)), "{}", os(error));
        }
        assert!(!never_whole(&io::ErrorKind::WouldBlock.into()));
    }

    #[test]
    fn a_mapped_address_is_ipv4() {
        assert!(is_v4("10.0.0.1:1".parse().unwrap()));
        assert!(is_v4("[::ffff:10.0.0.1]:1".parse().unwrap()));
        assert!(!is_v4("[2001:db8::1]:1".parse().unwrap()));
    }
}
