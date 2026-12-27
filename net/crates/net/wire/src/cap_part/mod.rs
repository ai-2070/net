//! Capability announcements as signed entry **parts**: the codec.
//!
//! The wire half of `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`
//! ("refined option C"). An origin's announcement is a set of entries
//! (§1); each part is one datagram carrying whole entry records, or one
//! slice of an entry too large for a part, under a small fixed header
//! and its own Ed25519 signature (§2, §3). Repair messages (`Want`,
//! `NotHeld`) ride a second subprotocol (§7).
//!
//! What is here:
//!
//! - the part header, its slice framing and the signed-bytes function
//!   ([`Part`], [`PartHeader`], [`SliceFraming`], the `encode_*`
//!   functions and [`UnsignedPart`]);
//! - entry records with the tombstone flag, entry keys and the packing
//!   of a record list into part payloads ([`EntryRecord`],
//!   [`EntryKey`], [`pack_records`]);
//! - `Want` and `NotHeld` ([`RepairMessage`]);
//! - the sans-IO receiver ([`CapPartReceiver`]): eras, completeness,
//!   last-writer-wins with tombstones, multi-part entries under local
//!   budgets, and the missing parts that drive `Want`;
//! - the sans-IO emitter ([`PartEmitter`]): an origin's own entries as
//!   signed parts, era by era — eras, diffs with tombstones, refreshes,
//!   compaction — kept to answer `Want`s for its own parts. The native
//!   node and the leaf share it.
//!
//! What is not: signing and verification (the caller holds the keys
//! and the Ed25519 implementation; this crate has none), and the entry
//! bodies, which are JSON this module never parses.

mod emit;
mod header;
mod receiver;
mod record;
mod repair;

pub use emit::{
    EmitCounters, EmitEntry, Emitted, PartEmitter, SentMark, Signer, COMPACT_AFTER_REVISIONS,
    COMPACT_TOMBSTONE_DIVISOR,
};
pub use header::{
    encode_records_part, encode_records_payload, encode_refresh_part, encode_slice_part,
    part_hop_count, renew_part, set_part_hop_count, Part, PartHeader, PartPayload, SliceFraming,
    UnsignedPart,
};
pub use receiver::{
    revision_wants, CapPartReceiver, Entry, KindInterest, MissingRevision, Now, PartVerdict,
    ReceiverCounters, ReceiverEvent, ReceiverProfile, RemovalReason, StreamId, FLOW_PAUSE_MS,
};
pub use record::{
    decode_records, pack_records, EntryKey, EntryKind, EntryRecord, PackedPart, ENTRY_KEY_DOMAIN,
};
pub use repair::{
    NotHeld, PartRange, RepairMessage, RevisionId, Want, REPAIR_TAG_NOT_HELD, REPAIR_TAG_WANT,
};

#[cfg(verus_only)]
use vstd::prelude::*;

use crate::protocol::{EventFrame, HEADER_SIZE, TAG_SIZE};

/// The public announce stream's scope (§2): every bare `0x0C05` part.
pub const SCOPE_PUBLIC: u16 = 0;

/// The owner audience's announce stream (slice 11): an origin's
/// owner-scoped capabilities, readable only by the members of the org its
/// membership certificate names. Its parts are never sent bare: each is
/// the sealed plaintext of one version-2 `0x0C04` envelope, and a native
/// or leaf receiver refuses a bare part of any scope but
/// [`SCOPE_PUBLIC`].
pub const SCOPE_ORG_OWNER: u16 = 1;

/// Subprotocol id of a capability part (§2). The next free id in the
/// `0x0C` capability family after `0x0C04` (scoped announcements).
pub const SUBPROTOCOL_CAPABILITY_PART: u16 = 0x0C05;

/// Subprotocol id of the repair messages, `Want` and `NotHeld` (§7).
pub const SUBPROTOCOL_CAPABILITY_REPAIR: u16 = 0x0C06;

/// The largest datagram that carries one part (decision 8): the IPv6
/// minimum MTU of 1,280 less 48 bytes of IP and UDP headers, so no
/// part ever depends on IP fragmentation.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_PART_DATAGRAM: usize = 1_232;

/// The largest part: [`MAX_PART_DATAGRAM`] less the Net header, the
/// AEAD tag and the event-length prefix the part rides in.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_PART_BYTES: usize = MAX_PART_DATAGRAM - HEADER_SIZE - TAG_SIZE - EventFrame::LEN_SIZE;

/// The part format this module reads and writes.
#[cfg_attr(verus_only, verus_verify)]
pub const PART_FORMAT_V1: u8 = 0x01;

/// Flag: the part carries one slice of a multi-part entry.
#[cfg_attr(verus_only, verus_verify)]
pub const FLAG_SLICE: u8 = 0x01;

/// Flag: the part is a refresh — no entries, a keep-alive (§5).
#[cfg_attr(verus_only, verus_verify)]
pub const FLAG_REFRESH: u8 = 0x02;

/// The fixed header, `hop_count` included.
#[cfg_attr(verus_only, verus_verify)]
pub const PART_HEADER_SIZE: usize = 57;

/// The slice framing a SLICE part adds after the header.
#[cfg_attr(verus_only, verus_verify)]
pub const SLICE_FRAMING_SIZE: usize = 16;

/// The Ed25519 signature that ends every part.
#[cfg_attr(verus_only, verus_verify)]
pub const PART_SIGNATURE_SIZE: usize = 64;

/// Fixed cost of a part: header and signature (121 bytes; also the
/// whole size of a refresh part).
#[cfg_attr(verus_only, verus_verify)]
pub const PART_OVERHEAD: usize = PART_HEADER_SIZE + PART_SIGNATURE_SIZE;

/// Fixed cost of a slice part (137 bytes).
#[cfg_attr(verus_only, verus_verify)]
pub const SLICE_PART_OVERHEAD: usize = PART_OVERHEAD + SLICE_FRAMING_SIZE;

/// The most record bytes an unsliced part carries.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_PART_PAYLOAD: usize = MAX_PART_BYTES - PART_OVERHEAD;

/// The bytes of a record every slice but the last carries.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_SLICE_DATA: usize = MAX_PART_BYTES - SLICE_PART_OVERHEAD;

/// The domain string the part signature is computed under:
/// `signature = Ed25519(entity_key, "net.cap.part.v1" ‖ part[1 .. end−64])`.
pub const PART_SIGNING_DOMAIN: &[u8] = b"net.cap.part.v1";

/// Record flag: a tombstone (no body).
#[cfg_attr(verus_only, verus_verify)]
pub const RECORD_FLAG_TOMBSTONE: u8 = 0x01;

/// A record's fixed bytes: kind, flags, id length and body length.
#[cfg_attr(verus_only, verus_verify)]
pub const RECORD_FIXED_SIZE: usize = 7;

/// The longest entry id, in bytes.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_ENTRY_ID_LEN: usize = u8::MAX as usize;

/// The most ranges one `Want` names.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_WANT_RANGES: usize = 16;

/// The most parts one `Want` names, over all its ranges.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_WANT_PARTS: usize = 64;

const _: () = assert!(MAX_PART_BYTES == 1_144);
const _: () = assert!(PART_OVERHEAD == 121);
const _: () = assert!(SLICE_PART_OVERHEAD == 137);

/// Why a part or a record was refused.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PartError {
    /// Shorter than its header, framing and signature.
    #[error("capability part: truncated")]
    Truncated,
    /// Longer than [`MAX_PART_BYTES`].
    #[error("capability part: {0} bytes is over the {MAX_PART_BYTES}-byte limit")]
    PartTooLarge(usize),
    /// A format byte this build does not read.
    #[error("capability part: unknown format {0:#04x}")]
    UnknownFormat(u8),
    /// A flag bit this build does not know.
    #[error("capability part: unknown flags {0:#04x}")]
    UnknownFlags(u8),
    /// Both SLICE and REFRESH.
    #[error("capability part: both SLICE and REFRESH")]
    SliceAndRefresh,
    /// `part_count == 0`, `part_number ≥ part_count`, or a refresh with
    /// a nonzero `part_number`.
    #[error("capability part: part number out of range")]
    PartNumberOutOfRange,
    /// A refresh part with a payload.
    #[error("capability part: a refresh carries no payload")]
    RefreshWithPayload,
    /// An unsliced part with no records.
    #[error("capability part: no records")]
    EmptyPayload,
    /// A record whose declared length runs past the end of its part.
    #[error("capability part: a record straddles the end of the part")]
    RecordStraddles,
    /// A record flag bit this build does not know.
    #[error("capability part: unknown record flags {0:#04x}")]
    UnknownRecordFlags(u8),
    /// A tombstone that carries a body.
    #[error("capability part: a tombstone carries a body")]
    TombstoneWithBody,
    /// An upsert with an empty body.
    #[error("capability part: an upsert with an empty body")]
    EmptyBody,
    /// An entry id that is not UTF-8.
    #[error("capability part: entry id is not UTF-8")]
    IdNotUtf8,
    /// An entry id over [`MAX_ENTRY_ID_LEN`] bytes.
    #[error("capability part: entry id over {MAX_ENTRY_ID_LEN} bytes")]
    IdTooLong,
    /// `slice_index ≥ slice_count`.
    #[error("capability part: slice index out of range")]
    SliceIndexOutOfRange,
    /// Slice framing that disagrees with itself: a count that is not
    /// the canonical one for `entry_len` (including a record that would
    /// fit one part), or data of the wrong length for its index.
    #[error("capability part: inconsistent slice framing")]
    SliceFramingInconsistent,
    /// Reassembled bytes that hold more than one record.
    #[error("capability part: trailing bytes after the record")]
    TrailingBytes,
    /// A record too large to encode (a `u32` body length or `u16`
    /// slices).
    #[error("capability part: entry too large to encode")]
    EntryTooLarge,
    /// More than `u16::MAX` parts in one emission.
    #[error("capability part: more than 65535 parts")]
    TooManyParts,
}

/// Why a repair message was refused.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RepairError {
    /// Shorter than its fields.
    #[error("capability repair: truncated")]
    Truncated,
    /// Longer than its fields.
    #[error("capability repair: trailing bytes")]
    TrailingBytes,
    /// A tag byte this build does not know.
    #[error("capability repair: unknown message {0:#04x}")]
    UnknownTag(u8),
    /// A `Want` with no ranges.
    #[error("capability repair: a Want names no range")]
    NoRanges,
    /// A `Want` with more than [`MAX_WANT_RANGES`] ranges.
    #[error("capability repair: {0} ranges is over the {MAX_WANT_RANGES}-range limit")]
    TooManyRanges(usize),
    /// A `Want` naming more than [`MAX_WANT_PARTS`] parts.
    #[error("capability repair: {0} parts is over the {MAX_WANT_PARTS}-part limit")]
    TooManyParts(usize),
    /// A range with `first > last`.
    #[error("capability repair: an inverted range")]
    InvertedRange,
    /// Ranges not ascending and disjoint.
    #[error("capability repair: ranges out of order or overlapping")]
    RangesOutOfOrder,
}

#[cfg(test)]
mod emit_tests;
#[cfg(test)]
mod receiver_tests;
#[cfg(test)]
mod tests;
