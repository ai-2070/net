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

#[cfg(verus_only)]
use crate::repair::*;
#[cfg(verus_only)]
use vstd::{bytes::spec_u16_from_le_bytes, prelude::*, std_specs::iter::IteratorSpec};

use super::{RepairError, MAX_WANT_PARTS, MAX_WANT_RANGES};

/// Tag byte of a [`Want`].
#[cfg_attr(verus_only, verus_verify)]
pub const REPAIR_TAG_WANT: u8 = 0x01;
/// Tag byte of a [`NotHeld`].
#[cfg_attr(verus_only, verus_verify)]
pub const REPAIR_TAG_NOT_HELD: u8 = 0x02;

/// The fixed size of the `(origin, scope, era, revision)` prefix both
/// messages carry after their tag.
#[cfg_attr(verus_only, verus_verify)]
const TARGET_SIZE: usize = 8 + 2 + 8 + 4;

/// One `(origin, scope, era, revision)`: the emission a repair message
/// is about. `origin` is the node id derived from the parts' entity id.
#[cfg_attr(verus_only, verus_verify)]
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

#[cfg_attr(verus_only, verus_verify)]
impl RevisionId {
    #[cfg_attr(verus_only, verus_spec(ensures final(out)@ == old(out)@ + self.wire()))]
    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.origin.to_le_bytes());
        out.extend_from_slice(&self.scope.to_le_bytes());
        out.extend_from_slice(&self.era.to_le_bytes());
        out.extend_from_slice(&self.revision.to_le_bytes());
        #[cfg(verus_only)]
        proof! { assert(out@ =~= old(out)@ + self.wire()); }
    }

    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Ok <==> bytes@.len() >= TARGET_SIZE,
        r matches Ok((target, rest)) ==> bytes@ == target.wire() + rest@,
    ))]
    fn read(bytes: &[u8]) -> Result<(Self, &[u8]), RepairError> {
        let Some((target, rest)) = bytes.split_first_chunk::<TARGET_SIZE>() else {
            return Err(RepairError::Truncated);
        };
        let mut origin = [0u8; 8];
        origin.copy_from_slice(&target[0..8]);
        let mut era = [0u8; 8];
        era.copy_from_slice(&target[10..18]);
        #[cfg(verus_only)]
        proof! { target_read(target@, rest@, bytes@); }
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
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartRange {
    /// The first part number.
    pub first: u16,
    /// The last part number (inclusive).
    pub last: u16,
}

#[cfg_attr(verus_only, verus_verify)]
impl PartRange {
    /// The range `first ..= last`.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == (PartRange { first, last })))]
    pub fn new(first: u16, last: u16) -> Self {
        Self { first, last }
    }

    /// One part.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == (PartRange { first: part, last: part })))]
    pub fn single(part: u16) -> Self {
        Self {
            first: part,
            last: part,
        }
    }

    /// Parts in the range; 0 for an inverted one.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.size()))]
    pub fn len(&self) -> usize {
        if self.last < self.first {
            0
        } else {
            usize::from(self.last - self.first) + 1
        }
    }

    /// Whether the range is inverted (names no part).
    #[cfg_attr(verus_only, verus_spec(r => ensures r == (self.last < self.first)))]
    pub fn is_empty(&self) -> bool {
        self.last < self.first
    }

    /// Whether `part` is in the range.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.has(part as int)))]
    pub fn contains(&self, part: u16) -> bool {
        self.first <= part && part <= self.last
    }
}

/// A request for specific parts of one `(origin, scope, era, revision)`.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Want {
    /// The emission the parts belong to.
    pub target: RevisionId,
    /// The parts wanted: 1 to [`MAX_WANT_RANGES`] ascending,
    /// non-overlapping ranges, at most [`MAX_WANT_PARTS`] parts in all.
    pub ranges: Vec<PartRange>,
}

#[cfg_attr(verus_only, verus_verify)]
impl Want {
    /// A checked `Want`.
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Ok <==> (Want { target, ranges }).valid(),
        r matches Ok(want) ==> want.target == target && want.ranges@ == ranges@,
    ))]
    pub fn new(target: RevisionId, ranges: Vec<PartRange>) -> Result<Self, RepairError> {
        let want = Self { target, ranges };
        want.validate()?;
        Ok(want)
    }

    /// Parts named in all.
    #[cfg_attr(verus_only, verus_spec(total =>
        requires self.ranges@.len() * 0x1_0000 <= usize::MAX,
        ensures total == parts_in(self.ranges@),
    ))]
    pub fn part_total(&self) -> usize {
        let sizes = self.ranges.iter().map(PartRange::len);
        #[cfg(verus_only)]
        proof! { sizes_add_up(IteratorSpec::remaining(&sizes), IteratorSpec::produces(&sizes), self.ranges@); }
        sizes.sum()
    }

    /// Whether `part` is named.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == names(self.ranges@, part as int)))]
    pub fn wants(&self, part: u16) -> bool {
        self.ranges.iter().any(
            #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == range.has(part as int)))]
            |range: &PartRange| range.contains(part),
        )
    }

    /// Check the bounds: 1..=16 ranges, each `first ≤ last`, ascending
    /// and disjoint, at most 64 parts in all.
    #[cfg_attr(verus_only, verus_spec(r => ensures r is Ok <==> self.valid()))]
    pub fn validate(&self) -> Result<(), RepairError> {
        if self.ranges.is_empty() {
            return Err(RepairError::NoRanges);
        }
        if self.ranges.len() > MAX_WANT_RANGES {
            return Err(RepairError::TooManyRanges(self.ranges.len()));
        }
        let mut previous: Option<u16> = None;
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                it.seq().len() == self.ranges@.len(), forall|i: int| 0 <= i < it.seq().len() ==> *#[trigger] it.seq()[i] == self.ranges@[i],
                ascending(self.ranges@.take(it.index())),
                previous == (if it.index() == 0 { None } else { Some(self.ranges@[it.index() - 1].last) }),
        ))]
        for range in &self.ranges {
            if range.is_empty() {
                return Err(RepairError::InvertedRange);
            }
            if previous.is_some_and(
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (range.first <= last)))]
                |last: u16| range.first <= last,
            ) {
                return Err(RepairError::RangesOutOfOrder);
            }
            #[cfg(verus_only)]
            proof! { ascending_push(self.ranges@, it.index()); }
            previous = Some(range.last);
        }
        #[cfg(verus_only)]
        proof! { assert(self.ranges@.take(self.ranges@.len() as int) =~= self.ranges@); }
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
#[cfg_attr(verus_only, verus_verify)]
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
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepairMessage {
    /// A request for parts.
    Want(Want),
    /// "I do not hold that; here is what I hold."
    NotHeld(NotHeld),
}

#[cfg_attr(verus_only, verus_verify)]
impl RepairMessage {
    /// Encode. A `Want` is checked first.
    #[cfg_attr(verus_only, verus_spec(r => ensures r is Ok <==> self.valid(), r matches Ok(bytes) ==> bytes@ == self.wire()))]
    pub fn encode(&self) -> Result<Vec<u8>, RepairError> {
        let mut out = Vec::new();
        match self {
            Self::Want(want) => {
                want.validate()?;
                out.push(REPAIR_TAG_WANT);
                want.target.write(&mut out);
                // `validate` bounds the count at 16.
                out.push(want.ranges.len() as u8);
                #[cfg_attr(verus_only, verus_spec(it =>
                    invariant
                        it.seq().len() == want.ranges@.len(), forall|i: int| 0 <= i < it.seq().len() ==> *#[trigger] it.seq()[i] == want.ranges@[i],
                        out@ == seq![0x01u8] + want.target.wire() + seq![want.ranges@.len() as u8] + ranges_wire(want.ranges@.take(it.index())),
                ))]
                for range in &want.ranges {
                    out.extend_from_slice(&range.first.to_le_bytes());
                    out.extend_from_slice(&range.last.to_le_bytes());
                    #[cfg(verus_only)]
                    proof! {
                        let done = want.ranges@.take(it.index() + 1);
                        assert(done.drop_last() =~= want.ranges@.take(it.index()));
                        assert(out@ =~= seq![0x01u8] + want.target.wire() + seq![want.ranges@.len() as u8] + ranges_wire(done));
                    }
                }
                #[cfg(verus_only)]
                proof! { assert(want.ranges@.take(want.ranges@.len() as int) =~= want.ranges@); }
            }
            Self::NotHeld(not_held) => {
                out.push(REPAIR_TAG_NOT_HELD);
                not_held.target.write(&mut out);
                out.extend_from_slice(&not_held.held_era.to_le_bytes());
                out.extend_from_slice(&not_held.held_revision.to_le_bytes());
                #[cfg(verus_only)]
                proof! { assert(out@ =~= self.wire()); }
            }
        }
        Ok(out)
    }

    /// Decode one message, which must fill `bytes` exactly.
    ///
    /// THEOREM. This accepts `bytes` if and only if they are the layout at the top of
    /// this file, to the last byte, of a `NotHeld` or of a `Want` within its bounds, and
    /// gives that message. It ends, does not panic, and does not read outside `bytes`.
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r matches Ok(message) ==> message.valid() && message.wire() == bytes@,
        r is Err ==> forall|message: RepairMessage| message.valid() ==> #[trigger] message.wire() != bytes@,
    ))]
    pub fn decode(bytes: &[u8]) -> Result<Self, RepairError> {
        #[cfg(verus_only)]
        proof! {
            assert forall|m: RepairMessage| m.valid() && #[trigger] m.wire() == bytes@ implies laid_out(m, bytes@) by { wire_facts(m); }
        }
        let Some((&tag, rest)) = bytes.split_first() else {
            return Err(RepairError::Truncated);
        };
        match tag {
            REPAIR_TAG_WANT => {
                let (target, rest) = RevisionId::read(rest)?;
                #[cfg(verus_only)]
                proof! { after_target(target, rest@, bytes@); }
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
                let ranges: Vec<PartRange> = rest
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(
                        #[cfg_attr(verus_only, verus_spec(range: PartRange => ensures
                            range.first == spec_u16_from_le_bytes(seq![c@[0], c@[1]]), range.last == spec_u16_from_le_bytes(seq![c@[2], c@[3]]),
                        ))]
                        |c: &[u8; 4]| PartRange {
                            first: u16::from_le_bytes([c[0], c[1]]),
                            last: u16::from_le_bytes([c[2], c[3]]),
                        },
                    )
                    .collect();
                #[cfg(verus_only)]
                proof! { want_read(target, ranges@, bytes@); }
                Ok(Self::Want(Want::new(target, ranges)?))
            }
            REPAIR_TAG_NOT_HELD => {
                let (target, rest) = RevisionId::read(rest)?;
                #[cfg(verus_only)]
                proof! { after_target(target, rest@, bytes@); }
                let Some((held, rest)) = rest.split_first_chunk::<12>() else {
                    return Err(RepairError::Truncated);
                };
                if !rest.is_empty() {
                    return Err(RepairError::TrailingBytes);
                }
                let mut era = [0u8; 8];
                era.copy_from_slice(&held[0..8]);
                #[cfg(verus_only)]
                proof! { assert(held@ =~= bytes@.skip(23)); not_held_read(target, held@, bytes@); }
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
