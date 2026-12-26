//! The sequences a NACK names.

#[cfg(verus_only)]
use vstd::prelude::*;

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them (`proof/README.md`).
#[cfg(verus_only)]
include!("../../proof/src/reliable_nack.rs");

/// Those a NACK still has to name: `next_expected` first, then the ones whose
/// bit is set, in order.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Missing {
    next_expected: u64,
    bits: u64,
    started: bool,
}

#[cfg_attr(verus_only, verus_verify)]
impl Missing {
    #[inline]
    #[cfg_attr(verus_only, verus_spec(m => ensures m.is_new(next_expected, bits)))]
    pub(crate) fn new(next_expected: u64, bits: u64) -> Self {
        Self {
            next_expected,
            bits,
            started: false,
        }
    }

    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures final(self).follows(*old(self), r)))]
    fn advance(&mut self) -> Option<u64> {
        if !self.started {
            self.started = true;
            return Some(self.next_expected);
        }
        if self.bits == 0 {
            return None;
        }
        let bit = self.bits.trailing_zeros();
        #[cfg(verus_only)]
        proof! { lowest(self.bits, bit); }
        self.bits &= self.bits - 1;
        // `next_expected + 1 + bit` cannot overflow in any realistic
        // stream (2^64 packets is far beyond any deployment).
        Some(
            self.next_expected
                .saturating_add(1)
                .saturating_add(bit as u64),
        )
    }
}

#[cfg_attr(verus_only, verifier::external)]
impl Iterator for Missing {
    type Item = u64;

    #[inline]
    fn next(&mut self) -> Option<u64> {
        self.advance()
    }
}
