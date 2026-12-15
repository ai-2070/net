//! Selective re-request on `0x0C06` (§7 of the plan).
//!
//! ```text
//! Want    = 0x01 ‖ origin (u64) ‖ scope (u16) ‖ era (u64) ‖ revision (u32)
//!         ‖ n (u8, 1..=16) ‖ n × (first u16 ‖ last u16)
//! NotHeld = 0x02 ‖ origin ‖ scope ‖ era ‖ revision
//!         ‖ held_era (u64) ‖ held_revision (u32)
//! ```
//!
//! Little-endian. Both ride an authenticated session, so neither is
//! signed. A `Want` names at most [`MAX_WANT_RANGES`] ranges and
//! [`MAX_WANT_PARTS`] parts, in ascending, non-overlapping order; a
//! holder answers by resending the stored parts verbatim, or with
//! `NotHeld` naming what it does hold.

use super::{RepairError, MAX_WANT_PARTS, MAX_WANT_RANGES};

/// Tag byte of a [`Want`].
pub const REPAIR_TAG_WANT: u8 = 0x01;
/// Tag byte of a [`NotHeld`].
pub const REPAIR_TAG_NOT_HELD: u8 = 0x02;

/// The fixed size of the `(origin, scope, era, revision)` prefix both
/// messages carry after their tag.
const TARGET_SIZE: usize = 8 + 2 + 8 + 4;

/// One `(origin, scope, era, revision)`: the emission a repair message
/// is about. `origin` is the node id derived from the parts' entity id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RevisionId {
    /// The origin's node id.
    pub origin: u64,
    /// The announce stream.
    pub scope: u16,
    /// The era.
    pub era: u64,
    /// The revision within the era.
    pub revision: u32,
}

impl RevisionId {
    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.origin.to_le_bytes());
        out.extend_from_slice(&self.scope.to_le_bytes());
        out.extend_from_slice(&self.era.to_le_bytes());
        out.extend_from_slice(&self.revision.to_le_bytes());
    }

    fn read(bytes: &[u8]) -> Result<(Self, &[u8]), RepairError> {
        let Some((target, rest)) = bytes.split_first_chunk::<TARGET_SIZE>() else {
            return Err(RepairError::Truncated);
        };
        let mut origin = [0u8; 8];
        origin.copy_from_slice(&target[0..8]);
        let mut era = [0u8; 8];
        era.copy_from_slice(&target[10..18]);
        Ok((
            Self {
                origin: u64::from_le_bytes(origin),
                scope: u16::from_le_bytes([target[8], target[9]]),
                era: u64::from_le_bytes(era),
                revision: u32::from_le_bytes([target[18], target[19], target[20], target[21]]),
            },
            rest,
        ))
    }
}

/// An inclusive range of part numbers, `first ..= last`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartRange {
    /// The first part number.
    pub first: u16,
    /// The last part number (inclusive).
    pub last: u16,
}

impl PartRange {
    /// The range `first ..= last`.
    pub fn new(first: u16, last: u16) -> Self {
        Self { first, last }
    }

    /// One part.
    pub fn single(part: u16) -> Self {
        Self {
            first: part,
            last: part,
        }
    }

    /// Parts in the range; 0 for an inverted one.
    pub fn len(&self) -> usize {
        if self.last < self.first {
            0
        } else {
            usize::from(self.last - self.first) + 1
        }
    }

    /// Whether the range is inverted (names no part).
    pub fn is_empty(&self) -> bool {
        self.last < self.first
    }

    /// Whether `part` is in the range.
    pub fn contains(&self, part: u16) -> bool {
        self.first <= part && part <= self.last
    }
}

/// A request for specific parts of one `(origin, scope, era, revision)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Want {
    /// The emission the parts belong to.
    pub target: RevisionId,
    /// The parts wanted: 1 to [`MAX_WANT_RANGES`] ascending,
    /// non-overlapping ranges, at most [`MAX_WANT_PARTS`] parts in all.
    pub ranges: Vec<PartRange>,
}

impl Want {
    /// A checked `Want`.
    pub fn new(target: RevisionId, ranges: Vec<PartRange>) -> Result<Self, RepairError> {
        let want = Self { target, ranges };
        want.validate()?;
        Ok(want)
    }

    /// Parts named in all.
    pub fn part_total(&self) -> usize {
        self.ranges.iter().map(PartRange::len).sum()
    }

    /// Whether `part` is named.
    pub fn wants(&self, part: u16) -> bool {
        self.ranges.iter().any(|range| range.contains(part))
    }

    /// Check the bounds: 1..=16 ranges, each `first ≤ last`, ascending
    /// and disjoint, at most 64 parts in all.
    pub fn validate(&self) -> Result<(), RepairError> {
        if self.ranges.is_empty() {
            return Err(RepairError::NoRanges);
        }
        if self.ranges.len() > MAX_WANT_RANGES {
            return Err(RepairError::TooManyRanges(self.ranges.len()));
        }
        let mut previous: Option<u16> = None;
        for range in &self.ranges {
            if range.is_empty() {
                return Err(RepairError::InvertedRange);
            }
            if previous.is_some_and(|last| range.first <= last) {
                return Err(RepairError::RangesOutOfOrder);
            }
            previous = Some(range.last);
        }
        let total = self.part_total();
        if total > MAX_WANT_PARTS {
            return Err(RepairError::TooManyParts(total));
        }
        Ok(())
    }
}

/// A holder's answer that it does not hold what a `Want` asked for,
/// naming the `(era, revision)` it does hold for that origin and scope
/// (`(0, 0)` when it holds nothing).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotHeld {
    /// The emission the `Want` asked about.
    pub target: RevisionId,
    /// The era the holder holds.
    pub held_era: u64,
    /// The highest revision of `held_era` the holder holds.
    pub held_revision: u32,
}

/// A `0x0C06` message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepairMessage {
    /// A request for parts.
    Want(Want),
    /// "I do not hold that; here is what I hold."
    NotHeld(NotHeld),
}

impl RepairMessage {
    /// Encode. A `Want` is checked first.
    pub fn encode(&self) -> Result<Vec<u8>, RepairError> {
        let mut out = Vec::new();
        match self {
            Self::Want(want) => {
                want.validate()?;
                out.push(REPAIR_TAG_WANT);
                want.target.write(&mut out);
                // `validate` bounds the count at 16.
                out.push(want.ranges.len() as u8);
                for range in &want.ranges {
                    out.extend_from_slice(&range.first.to_le_bytes());
                    out.extend_from_slice(&range.last.to_le_bytes());
                }
            }
            Self::NotHeld(not_held) => {
                out.push(REPAIR_TAG_NOT_HELD);
                not_held.target.write(&mut out);
                out.extend_from_slice(&not_held.held_era.to_le_bytes());
                out.extend_from_slice(&not_held.held_revision.to_le_bytes());
            }
        }
        Ok(out)
    }

    /// Decode one message, which must fill `bytes` exactly.
    pub fn decode(bytes: &[u8]) -> Result<Self, RepairError> {
        let Some((&tag, rest)) = bytes.split_first() else {
            return Err(RepairError::Truncated);
        };
        match tag {
            REPAIR_TAG_WANT => {
                let (target, rest) = RevisionId::read(rest)?;
                let Some((&n, rest)) = rest.split_first() else {
                    return Err(RepairError::Truncated);
                };
                let n = usize::from(n);
                if n > MAX_WANT_RANGES {
                    return Err(RepairError::TooManyRanges(n));
                }
                if rest.len() < n * 4 {
                    return Err(RepairError::Truncated);
                }
                if rest.len() > n * 4 {
                    return Err(RepairError::TrailingBytes);
                }
                let ranges = rest
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|c| PartRange {
                        first: u16::from_le_bytes([c[0], c[1]]),
                        last: u16::from_le_bytes([c[2], c[3]]),
                    })
                    .collect();
                Ok(Self::Want(Want::new(target, ranges)?))
            }
            REPAIR_TAG_NOT_HELD => {
                let (target, rest) = RevisionId::read(rest)?;
                let Some((held, rest)) = rest.split_first_chunk::<12>() else {
                    return Err(RepairError::Truncated);
                };
                if !rest.is_empty() {
                    return Err(RepairError::TrailingBytes);
                }
                let mut era = [0u8; 8];
                era.copy_from_slice(&held[0..8]);
                Ok(Self::NotHeld(NotHeld {
                    target,
                    held_era: u64::from_le_bytes(era),
                    held_revision: u32::from_le_bytes([held[8], held[9], held[10], held[11]]),
                }))
            }
            other => Err(RepairError::UnknownTag(other)),
        }
    }
}
