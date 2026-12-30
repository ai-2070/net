// SPDX-License-Identifier: MIT OR Apache-2.0
//! Proof that somebody receives at the address a handshake came from.
//!
//! Source addresses in UDP can be forged, so on an open mesh one machine could
//! use up the handshakes a node answers each second, and no limit per address
//! would notice. A node that has spent half of them, or has sessions in half of
//! the places it has for them, answers the rest with a
//! [`Packet::Challenge`]: a cookie, for which it does no Noise work and keeps no
//! state. The initiator sends its handshake again behind the cookie
//! ([`Packet::Answer`]). Only somebody who gets mail at the address can do that,
//! and the other half is kept for them.
//!
//! The cookie is a MAC of the address under a secret that changes every two
//! minutes. The challenge names the handshake it answers, which nobody who did
//! not see that can do, and is smaller than it, so nothing is amplified.

use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};

use super::PeerAddr;

/// `"CK"`. No other packet starts with it.
const MAGIC: u16 = 0x4B43;
const CHALLENGE: u8 = 1;
const ANSWER: u8 = 2;
/// Magic, kind and a zero byte.
const HEAD: usize = 4;
const COOKIE: usize = 16;
/// How much of the initiator's ephemeral key names a handshake.
const NAME: usize = 16;
/// How long a secret is used for new cookies. They are taken for as long again.
const ROTATE: Duration = Duration::from_secs(120);

/// What names a handshake: the start of its initiator's ephemeral key.
pub(super) type HandshakeName = [u8; NAME];

pub(super) fn name_of(msg1: &[u8]) -> Option<HandshakeName> {
    msg1.first_chunk().copied()
}

pub(super) enum Packet {
    Challenge {
        cookie: [u8; COOKIE],
        handshake: HandshakeName,
    },
    /// A cookie, and the handshake packet as it was sent the first time.
    Answer { cookie: [u8; COOKIE], packet: Bytes },
}

impl Packet {
    pub(super) fn decode(data: &Bytes) -> Option<Self> {
        let head = data.first_chunk::<HEAD>()?;
        if u16::from_le_bytes([head[0], head[1]]) != MAGIC || head[3] != 0 {
            return None;
        }
        let cookie = *data.get(HEAD..)?.first_chunk()?;
        let rest = HEAD + COOKIE;
        match head[2] {
            CHALLENGE if data.len() == rest + NAME => Some(Self::Challenge {
                cookie,
                handshake: *data.get(rest..)?.first_chunk()?,
            }),
            ANSWER => Some(Self::Answer {
                cookie,
                packet: data.slice(rest..),
            }),
            _ => None,
        }
    }

    pub(super) fn encode(&self) -> Bytes {
        let (kind, cookie, rest): (_, _, &[u8]) = match self {
            Self::Challenge { cookie, handshake } => (CHALLENGE, cookie, handshake),
            Self::Answer { cookie, packet } => (ANSWER, cookie, packet),
        };
        let mut out = BytesMut::with_capacity(HEAD + COOKIE + rest.len());
        out.put_u16_le(MAGIC);
        out.put_slice(&[kind, 0]);
        out.put_slice(cookie);
        out.put_slice(rest);
        out.freeze()
    }
}

struct Secrets {
    now: [u8; 32],
    before: Option<[u8; 32]>,
    since: Instant,
}

/// The cookies of one node.
pub(super) struct Cookies(parking_lot::Mutex<Secrets>);

impl Cookies {
    pub(super) fn new() -> Result<Self, getrandom::Error> {
        Ok(Self(parking_lot::Mutex::new(Secrets {
            now: random()?,
            before: None,
            since: Instant::now(),
        })))
    }

    /// The cookie of `addr`.
    pub(super) fn of(&self, addr: PeerAddr, now: Instant) -> [u8; COOKIE] {
        mac(&self.current(now).0, addr)
    }

    pub(super) fn is_of(&self, cookie: &[u8; COOKIE], addr: PeerAddr, now: Instant) -> bool {
        use subtle::ConstantTimeEq;
        let (current, before) = self.current(now);
        let matches = |secret: &[u8; 32]| bool::from(mac(secret, addr).ct_eq(cookie));
        matches(&current) || before.as_ref().is_some_and(matches)
    }

    fn current(&self, now: Instant) -> ([u8; 32], Option<[u8; 32]>) {
        let mut secrets = self.0.lock();
        let age = now.saturating_duration_since(secrets.since);
        if age >= ROTATE {
            // Without a new secret the old one goes on: worse cookies are
            // better than none.
            if let Ok(next) = random() {
                secrets.before = (age < 2 * ROTATE).then_some(secrets.now);
                secrets.now = next;
                secrets.since = now;
            }
        }
        (secrets.now, secrets.before)
    }
}

fn random() -> Result<[u8; 32], getrandom::Error> {
    let mut secret = [0; 32];
    getrandom::fill(&mut secret)?;
    Ok(secret)
}

fn mac(secret: &[u8; 32], addr: PeerAddr) -> [u8; COOKIE] {
    use blake2::digest::{consts::U16, KeyInit, Mac};
    let mut mac = <blake2::Blake2sMac<U16> as KeyInit>::new(secret.into());
    // Every kind of endpoint writes itself differently.
    mac.update(addr.to_string().as_bytes());
    mac.finalize().into_bytes().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(addr: &str) -> PeerAddr {
        PeerAddr::Udp(addr.parse().unwrap())
    }

    #[test]
    fn a_cookie_is_good_for_its_address_and_not_for_long() {
        let (cookies, now) = (Cookies::new().unwrap(), Instant::now());
        let (here, port) = (at("192.0.2.1:7"), at("192.0.2.1:8"));
        let cookie = cookies.of(here, now);
        assert!(cookies.is_of(&cookie, here, now));
        assert!(!cookies.is_of(&cookie, port, now));
        assert!(cookies.is_of(&cookie, here, now + ROTATE), "one more round");
        assert!(!cookies.is_of(&cookie, here, now + 2 * ROTATE));
        let idle = Cookies::new().unwrap();
        let old = idle.of(here, now);
        assert!(!idle.is_of(&old, here, now + 3 * ROTATE), "after a pause");
    }

    #[test]
    fn packets_come_back_as_they_were_and_a_challenge_is_small() {
        let (cookie, handshake) = ([7; COOKIE], [9; NAME]);
        let challenge = Packet::Challenge { cookie, handshake }.encode();
        assert_eq!(challenge.len(), 36);
        let Some(Packet::Challenge {
            cookie: c,
            handshake: h,
        }) = Packet::decode(&challenge)
        else {
            panic!("a challenge")
        };
        assert_eq!((c, h), (cookie, handshake));
        let packet = Bytes::from_static(b"the first packet");
        let sent = packet.clone();
        let answer = Packet::Answer { cookie, packet }.encode();
        let Some(Packet::Answer { packet, .. }) = Packet::decode(&answer) else {
            panic!("an answer")
        };
        assert_eq!(packet, sent);
        for cut in 0..challenge.len() {
            assert!(Packet::decode(&challenge.slice(..cut)).is_none());
        }
    }
}
