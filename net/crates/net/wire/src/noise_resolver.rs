//! A Noise crypto resolver that offers exactly the primitives of
//! `Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s`.
//!
//! snow's `DefaultResolver` dispatches on the hash *name* at run time,
//! so enabling its `use-blake2` feature links BLAKE2b next to the
//! BLAKE2s the pattern uses: ~20 KiB of dead code on a 32-bit core,
//! measured on `riscv32imac-esp-espidf`. This resolver answers the hash
//! itself and returns `None` for anything but BLAKE2s, so BLAKE2b is
//! never reachable. DH, cipher and RNG still come from
//! `DefaultResolver`; their dispatch is already narrowed by the snow
//! features each target enables.
//!
//! The wire result is identical: BLAKE2s from the same `blake2` crate
//! snow uses. `tests::narrow_and_default_resolvers_interoperate` runs a
//! handshake with one resolver on each side.
//!
//! The size-constrained builds select it (see [`noise_builder`]):
//! ESP-IDF firmware and the wasm32 browser bundle. Native builds keep
//! `Builder::new`; a few KiB of dead code does not matter there.

use blake2::{Blake2s256, Digest};
use snow::params::{CipherChoice, DHChoice, HashChoice, NoiseParams};
use snow::resolvers::{CryptoResolver, DefaultResolver};
use snow::types::{Cipher, Dh, Hash, Random};
use snow::Builder;

/// The narrow resolver: BLAKE2s only, the rest delegated.
#[derive(Debug, Default, Clone, Copy)]
pub struct NarrowResolver;

impl CryptoResolver for NarrowResolver {
    fn resolve_rng(&self) -> Option<Box<dyn Random>> {
        DefaultResolver.resolve_rng()
    }

    fn resolve_dh(&self, choice: &DHChoice) -> Option<Box<dyn Dh>> {
        DefaultResolver.resolve_dh(choice)
    }

    fn resolve_hash(&self, choice: &HashChoice) -> Option<Box<dyn Hash>> {
        match choice {
            HashChoice::Blake2s => Some(Box::<HashBlake2s>::default()),
            _ => None,
        }
    }

    fn resolve_cipher(&self, choice: &CipherChoice) -> Option<Box<dyn Cipher>> {
        DefaultResolver.resolve_cipher(choice)
    }
}

/// BLAKE2s-256 as a snow [`Hash`]; HMAC and HKDF are the trait's.
#[derive(Default)]
struct HashBlake2s {
    hasher: Blake2s256,
}

impl Hash for HashBlake2s {
    fn name(&self) -> &'static str {
        "BLAKE2s"
    }

    fn block_len(&self) -> usize {
        64
    }

    fn hash_len(&self) -> usize {
        32
    }

    fn reset(&mut self) {
        self.hasher = Blake2s256::default();
    }

    fn input(&mut self, data: &[u8]) {
        self.hasher.update(data);
    }

    fn result(&mut self, out: &mut [u8]) {
        let hash = self.hasher.finalize_reset();
        out[..32].copy_from_slice(&hash);
    }
}

/// The handshake builder for this target: [`NarrowResolver`] on
/// ESP-IDF and wasm32, snow's default on native targets.
pub fn noise_builder<'b>(params: NoiseParams) -> Builder<'b> {
    #[cfg(any(target_os = "espidf", target_arch = "wasm32"))]
    {
        Builder::with_resolver(params, Box::new(NarrowResolver))
    }
    #[cfg(not(any(target_os = "espidf", target_arch = "wasm32")))]
    {
        Builder::new(params)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATTERN: &str = "Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s";

    fn handshake(initiator_narrow: bool) {
        let params = || PATTERN.parse::<NoiseParams>().unwrap();
        let build = |narrow: bool| {
            if narrow {
                Builder::with_resolver(params(), Box::new(NarrowResolver))
            } else {
                Builder::new(params())
            }
        };
        let psk = [7u8; 32];
        let responder_keys = Builder::new(params()).generate_keypair().unwrap();

        let mut init = build(initiator_narrow)
            .psk(0, &psk)
            .unwrap()
            .remote_public_key(&responder_keys.public)
            .unwrap()
            .build_initiator()
            .unwrap();
        let mut resp = build(!initiator_narrow)
            .psk(0, &psk)
            .unwrap()
            .local_private_key(&responder_keys.private)
            .unwrap()
            .build_responder()
            .unwrap();

        let (mut m1, mut m2, mut p) = ([0u8; 256], [0u8; 256], [0u8; 256]);
        let n1 = init.write_message(b"hello", &mut m1).unwrap();
        let r1 = resp.read_message(&m1[..n1], &mut p).unwrap();
        assert_eq!(&p[..r1], b"hello");
        let n2 = resp.write_message(b"world", &mut m2).unwrap();
        let r2 = init.read_message(&m2[..n2], &mut p).unwrap();
        assert_eq!(&p[..r2], b"world");
        assert!(init.is_handshake_finished() && resp.is_handshake_finished());
        assert_eq!(init.get_handshake_hash(), resp.get_handshake_hash());
    }

    #[test]
    fn narrow_and_default_resolvers_interoperate() {
        handshake(true);
        handshake(false);
    }

    #[test]
    fn narrow_resolver_refuses_every_other_hash() {
        for choice in [HashChoice::SHA256, HashChoice::SHA512, HashChoice::Blake2b] {
            assert!(NarrowResolver.resolve_hash(&choice).is_none());
        }
        assert!(NarrowResolver.resolve_hash(&HashChoice::Blake2s).is_some());
    }
}
