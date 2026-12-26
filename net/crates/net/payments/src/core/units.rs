//! Atomic/minor-unit amounts: strings on the wire, checked math inside.
//!
//! Matching x402: amounts are strings of atomic units. No floats exist
//! anywhere in this crate's money path; no ambiguous decimal strings are
//! accepted. Display/decimal conversion is registry metadata for UX,
//! never an input to verification.

use serde::{Deserialize, Serialize};
#[cfg(verus_only)]
use vstd::prelude::*;

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. What they say and how to check them is in
// `../../proof/README.md`.
#[cfg(verus_only)]
include!("../../proof/src/amount.rs");

/// Errors from amount parsing and arithmetic.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AmountError {
    #[error("amount `{0}` is not an atomic-unit string: {1}")]
    Malformed(String, &'static str),
    #[error("amount arithmetic overflowed")]
    Overflow,
}

/// An amount in atomic/minor units.
///
/// Grammar (hard-rejected otherwise, never normalized):
/// - ASCII digits only — no sign, decimal point, exponent, whitespace,
///   underscores, or locale separators
/// - no leading zeros (`"0"` itself is the only string starting with 0)
/// - must fit in u128
///
/// Serializes as the canonical digit string.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AtomicAmount(u128);

#[cfg_attr(verus_only, verus_verify)]
impl AtomicAmount {
    /// Parse an atomic-unit string under the strict grammar.
    ///
    /// THEOREM. Accepts exactly the grammar above: ASCII digits, at least one,
    /// no leading zero unless it is the only digit, and not above `u128::MAX`.
    /// The value is the one the digits say.
    #[cfg_attr(verus_only, verus_spec(r => ensures match r { Ok(a) => amount(s@) == Some(a@), Err(_) => amount(s@) is None }))]
    pub fn parse(s: &str) -> Result<Self, AmountError> {
        let err = |reason: &'static str| AmountError::Malformed(s.to_string(), reason);
        if s.is_empty() {
            return Err(err("empty"));
        }
        if !all_ascii_digits(s) {
            return Err(err("non-digit character"));
        }
        if s.len() > 1 && s.as_bytes()[0] == b'0' {
            return Err(err("leading zero"));
        }
        #[cfg(verus_only)]
        proof! { if s@.len() > 1 && s@[0] == '0' { assert(s.spec_bytes()[0] == s@[0] as u8); } }
        match parse_digits(s) {
            Some(value) => Ok(Self(value)),
            None => Err(err("exceeds u128")),
        }
    }

    /// Construct from a raw integer (authoring side).
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == v))]
    pub fn from_u128(v: u128) -> Self {
        Self(v)
    }

    /// The numeric value.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self@))]
    pub fn value(&self) -> u128 {
        self.0
    }

    /// The canonical wire string.
    ///
    /// The contract is what the standard library's `u128: Display` is taken
    /// to do: the decimal digits, without a sign or a leading zero.
    #[cfg_attr(verus_only, verifier::external_body, verus_spec(r => ensures r@ == decimal(self@ as nat)))]
    pub fn to_canonical_string(&self) -> String {
        self.0.to_string()
    }

    /// Checked addition — spend counters use this; overflow is an error,
    /// never a wrap.
    ///
    /// THEOREM. The sum, or an error if it does not fit in a `u128`.
    #[cfg_attr(verus_only, verus_spec(r => ensures match r { Ok(a) => a@ == self@ + other@, Err(_) => self@ + other@ > u128::MAX }))]
    pub fn checked_add(&self, other: &Self) -> Result<Self, AmountError> {
        match self.0.checked_add(other.0) {
            Some(value) => Ok(Self(value)),
            None => Err(AmountError::Overflow),
        }
    }

    /// Checked subtraction.
    ///
    /// THEOREM. The difference, or an error if it is below zero.
    #[cfg_attr(verus_only, verus_spec(r => ensures match r { Ok(a) => a@ == self@ - other@, Err(_) => self@ < other@ }))]
    pub fn checked_sub(&self, other: &Self) -> Result<Self, AmountError> {
        match self.0.checked_sub(other.0) {
            Some(value) => Ok(Self(value)),
            None => Err(AmountError::Overflow),
        }
    }
}

/// Whether every byte is an ASCII digit.
#[cfg_attr(verus_only, verus_spec(r => ensures r == all_digits(s@), r ==> same_bytes(s), s.spec_bytes().len() <= usize::MAX))]
fn all_ascii_digits(s: &str) -> bool {
    let bytes = s.as_bytes();
    let digits = bytes.iter().all(
        #[cfg_attr(verus_only, verus_spec(r: bool => ensures r == vstd::std_specs::ascii::u8_is_ascii_digit(*b)))]
        |b: &u8| b.is_ascii_digit(),
    );
    #[cfg(verus_only)]
    proof! { digits_of_bytes(s, bytes@, digits); assert(bytes.len() == bytes@.len()); }
    digits
}

/// The value of a string of ASCII digits, if it fits.
///
/// The contract is what the standard library's `u128: FromStr` is taken to
/// do, on such strings alone.
#[cfg_attr(verus_only, verifier::external_body, verus_spec(r =>
    requires all_digits(s@), s@.len() > 0,
    ensures r == if value(s@) <= u128::MAX { Some(value(s@) as u128) } else { None }))]
fn parse_digits(s: &str) -> Option<u128> {
    s.parse().ok()
}

impl std::fmt::Display for AtomicAmount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for AtomicAmount {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_canonical_string())
    }
}

impl<'de> Deserialize<'de> for AtomicAmount {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_canonical_atomic_strings() {
        assert_eq!(AtomicAmount::parse("0").unwrap().value(), 0);
        assert_eq!(AtomicAmount::parse("10000").unwrap().value(), 10_000);
        assert_eq!(
            AtomicAmount::parse(&u128::MAX.to_string()).unwrap().value(),
            u128::MAX
        );
    }

    #[test]
    fn rejects_every_ambiguous_spelling() {
        for bad in [
            "",
            "01",
            "007",
            "-1",
            "+1",
            "1.0",
            "1e6",
            " 1",
            "1 ",
            "1_000",
            "0x10",
            "١٢٣",
            "340282366920938463463374607431768211456", // u128::MAX + 1
        ] {
            assert!(AtomicAmount::parse(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn checked_math_never_wraps() {
        let max = AtomicAmount::from_u128(u128::MAX);
        let one = AtomicAmount::from_u128(1);
        assert_eq!(max.checked_add(&one), Err(AmountError::Overflow));
        assert_eq!(one.checked_sub(&max), Err(AmountError::Overflow));
        assert_eq!(one.checked_add(&one).unwrap(), AtomicAmount::from_u128(2));
    }

    #[test]
    fn serde_is_the_canonical_string() {
        let a = AtomicAmount::parse("10000").unwrap();
        assert_eq!(serde_json::to_string(&a).unwrap(), "\"10000\"");
        let back: AtomicAmount = serde_json::from_str("\"10000\"").unwrap();
        assert_eq!(back, a);
        // JSON numbers are not amounts.
        assert!(serde_json::from_str::<AtomicAmount>("10000").is_err());
    }
}
