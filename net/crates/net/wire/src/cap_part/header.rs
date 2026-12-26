//! The part datagram: header, slice framing, signed region, payload.
//!
//! ```text
//! offset size  field                       signed
//! 0      1     hop_count                   no
//! 1      1     format = 0x01               yes
//! 2      1     flags                       yes  0x01 SLICE, 0x02 REFRESH
//! 3      32    entity_id                   yes
//! 35     2     scope                       yes
//! 37     8     era                         yes
//! 45     4     revision                    yes
//! 49     2     part_number                 yes
//! 51     2     part_count                  yes
//! 53     4     expiry                      yes  unix seconds
//! 57     16    slice framing (SLICE only)  yes  entry_key ‖ slice_index ‖ slice_count ‖ entry_len
//! 57|73  …     payload                     yes
//! end−64 64    signature                   —    Ed25519
//! ```
//!
//! Integers are little-endian, as in every other `net-mesh-wire` codec.
//! The signature covers `"net.cap.part.v1" ‖ part[1 .. end−64]`: every
//! byte except `hop_count` and itself. This crate builds that message
//! and checks the layout; it never signs or verifies (it has no Ed25519
//! dependency) — the caller does both.

#[cfg(verus_only)]
use vstd::prelude::*;

use super::record::{decode_records, EntryKey, EntryRecord, PackedPart};
use super::{
    PartError, FLAG_REFRESH, FLAG_SLICE, MAX_PART_BYTES, MAX_PART_PAYLOAD, MAX_SLICE_DATA,
    PART_FORMAT_V1, PART_HEADER_SIZE, PART_SIGNATURE_SIZE, PART_SIGNING_DOMAIN, SLICE_FRAMING_SIZE,
};

/// The header fields of a part, `hop_count` included.
///
/// The flags are not a field here: they follow from what the part
/// carries ([`PartPayload`]), so a header cannot disagree with its
/// payload.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PartHeader {
    /// Hops this part has travelled. Bumped by forwarders; outside the
    /// signature.
    pub hop_count: u8,
    /// The origin's Ed25519 public key. The origin's node id is derived
    /// from it by the caller.
    pub entity_id: [u8; 32],
    /// The announce stream within the origin; 0 is the public one.
    pub scope: u16,
    /// The generation of rule 5: one full emission of the stream.
    pub era: u64,
    /// 0 for the era's full emission; ≥ 1 for a diff.
    pub revision: u32,
    /// This part's position in its `(era, revision)`. For a refresh
    /// part it is 0 and means nothing.
    pub part_number: u16,
    /// Parts in this `(era, revision)`; every part carries it. A refresh
    /// carries the count of the revision it names.
    pub part_count: u16,
    /// Absolute expiry, unix seconds.
    pub expiry: u32,
}

/// The framing of one slice of a multi-part entry.
///
/// Slicing is canonical: every slice but the last carries exactly
/// [`MAX_SLICE_DATA`] bytes, the last carries the rest, and a record
/// is sliced only when it does not fit one part's payload. So every
/// slice can be checked on its own against its framing, and its offset
/// in the record is `slice_index × MAX_SLICE_DATA`.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SliceFraming {
    /// The key of the entry this slice belongs to.
    pub entry_key: EntryKey,
    /// This slice's position, `0 .. slice_count`.
    pub slice_index: u16,
    /// Slices of this entry.
    pub slice_count: u16,
    /// The whole record's length: the declared size a receiver may
    /// skip on (rule 7).
    pub entry_len: u32,
}

#[cfg_attr(verus_only, verus_verify)]
impl SliceFraming {
    /// The number of slices a record of `entry_len` bytes takes, or
    /// `None` when it is not sliced (it fits one part) or needs more
    /// than `u16::MAX` slices.
    #[cfg_attr(verus_only, verus_spec())]
    pub fn slice_count_for(entry_len: usize) -> Option<u16> {
        if entry_len <= MAX_PART_PAYLOAD {
            return None;
        }
        u16::try_from(entry_len.div_ceil(MAX_SLICE_DATA)).ok()
    }

    /// The byte offset of this slice in the record.
    #[cfg_attr(verus_only, verus_spec())]
    pub fn offset(&self) -> usize {
        #[cfg(verus_only)]
        proof! { assert(MAX_SLICE_DATA == 1_007) by (compute); }
        usize::from(self.slice_index) * MAX_SLICE_DATA
    }

    /// The bytes this slice must carry.
    #[cfg_attr(verus_only, verus_spec())]
    pub fn data_len(&self) -> usize {
        let entry_len = self.entry_len as usize;
        entry_len.saturating_sub(self.offset()).min(MAX_SLICE_DATA)
    }

    /// Check the framing on its own: the index is in range, the count is
    /// the canonical one for `entry_len`.
    #[cfg_attr(verus_only, verus_spec(r => ensures r is Ok ==> self.slice_index < self.slice_count))]
    pub fn validate(&self) -> Result<(), PartError> {
        if self.slice_index >= self.slice_count {
            return Err(PartError::SliceIndexOutOfRange);
        }
        match Self::slice_count_for(self.entry_len as usize) {
            Some(count) if count == self.slice_count => Ok(()),
            _ => Err(PartError::SliceFramingInconsistent),
        }
    }

    #[cfg_attr(verus_only, verifier::external)]
    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.entry_key.0);
        out.extend_from_slice(&self.slice_index.to_le_bytes());
        out.extend_from_slice(&self.slice_count.to_le_bytes());
        out.extend_from_slice(&self.entry_len.to_le_bytes());
    }

    #[cfg_attr(verus_only, verus_spec())]
    fn read(bytes: &[u8; SLICE_FRAMING_SIZE]) -> Self {
        let mut key = [0u8; 8];
        key.copy_from_slice(&bytes[0..8]);
        Self {
            entry_key: EntryKey(key),
            slice_index: u16::from_le_bytes([bytes[8], bytes[9]]),
            slice_count: u16::from_le_bytes([bytes[10], bytes[11]]),
            entry_len: u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
        }
    }
}

/// What a part carries.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartPayload<'a> {
    /// Whole entry records (an unsliced part): at least one.
    Records(Vec<EntryRecord<'a>>),
    /// One slice of a multi-part entry.
    Slice {
        /// The slice's framing.
        framing: SliceFraming,
        /// The slice's bytes of the record.
        data: &'a [u8],
    },
    /// No entries: a keep-alive for the origin's current
    /// `(era, revision)` (§5).
    Refresh,
}

impl PartPayload<'_> {
    /// The flags byte this payload is carried under.
    pub fn flags(&self) -> u8 {
        match self {
            Self::Records(_) => 0,
            Self::Slice { .. } => FLAG_SLICE,
            Self::Refresh => FLAG_REFRESH,
        }
    }
}

/// A decoded part, borrowed from its datagram bytes.
///
/// Decoding checks the layout only. The caller verifies
/// [`Self::signature`] over [`Self::signing_message`] with the key in
/// `header.entity_id` before trusting anything in it.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part<'a> {
    /// The header.
    pub header: PartHeader,
    /// What the part carries.
    pub payload: PartPayload<'a>,
    #[cfg(not(verus_only))]
    bytes: &'a [u8],
    // Verus lets a public contract name the fields of a type only if all of
    // them are public.
    #[cfg(verus_only)]
    #[allow(missing_docs)]
    pub bytes: &'a [u8],
}

#[cfg_attr(verus_only, verus_verify)]
impl<'a> Part<'a> {
    /// Decode one part.
    ///
    /// Refused: shorter than a header and a signature, longer than
    /// [`MAX_PART_BYTES`], an unknown format or flag bit, both SLICE and
    /// REFRESH, `part_count == 0` or `part_number ≥ part_count`, a
    /// refresh with a payload or a nonzero `part_number`, a slice whose
    /// framing is inconsistent or whose data length disagrees with it,
    /// an unsliced part with no records, a record that straddles the
    /// end of the payload.
    ///
    /// THEOREM. A part this accepts has its part number and its slice index in
    /// range, which `CapPartReceiver::receive` requires. This does not panic.
    #[cfg_attr(verus_only, verus_spec(r => ensures r is Ok ==> r->Ok_0.in_range()))]
    pub fn decode(bytes: &'a [u8]) -> Result<Self, PartError> {
        if bytes.len() > MAX_PART_BYTES {
            return Err(PartError::PartTooLarge(bytes.len()));
        }
        if bytes.len() < PART_HEADER_SIZE + PART_SIGNATURE_SIZE {
            return Err(PartError::Truncated);
        }
        let format = bytes[1];
        if format != PART_FORMAT_V1 {
            return Err(PartError::UnknownFormat(format));
        }
        let flags = bytes[2];
        if flags & !(FLAG_SLICE | FLAG_REFRESH) != 0 {
            return Err(PartError::UnknownFlags(flags));
        }
        if flags == FLAG_SLICE | FLAG_REFRESH {
            return Err(PartError::SliceAndRefresh);
        }
        let header = read_header(bytes);
        if header.part_count == 0 || header.part_number >= header.part_count {
            return Err(PartError::PartNumberOutOfRange);
        }
        let body = &bytes[PART_HEADER_SIZE..bytes.len() - PART_SIGNATURE_SIZE];
        let payload = if flags & FLAG_REFRESH != 0 {
            if !body.is_empty() {
                return Err(PartError::RefreshWithPayload);
            }
            if header.part_number != 0 {
                return Err(PartError::PartNumberOutOfRange);
            }
            PartPayload::Refresh
        } else if flags & FLAG_SLICE != 0 {
            let Some((framing, data)) = body.split_first_chunk::<SLICE_FRAMING_SIZE>() else {
                return Err(PartError::Truncated);
            };
            let framing = SliceFraming::read(framing);
            framing.validate()?;
            if data.len() != framing.data_len() {
                return Err(PartError::SliceFramingInconsistent);
            }
            PartPayload::Slice { framing, data }
        } else {
            PartPayload::Records(decode_records(body)?)
        };
        Ok(Self {
            header,
            payload,
            bytes,
        })
    }

    /// The flags byte.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn flags(&self) -> u8 {
        self.payload.flags()
    }

    /// Whether this is a refresh part.
    #[cfg_attr(verus_only, verifier::external_body)]
    #[cfg_attr(verus_only, verus_spec())]
    pub fn is_refresh(&self) -> bool {
        matches!(self.payload, PartPayload::Refresh)
    }

    /// The datagram bytes this part was decoded from.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// The signed bytes: `part[1 .. end−64]`.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn signed_region(&self) -> &'a [u8] {
        &self.bytes[1..self.bytes.len() - PART_SIGNATURE_SIZE]
    }

    /// The message the signature is over:
    /// `"net.cap.part.v1" ‖ part[1 .. end−64]`.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn signing_message(&self) -> Vec<u8> {
        signing_message_for(self.signed_region())
    }

    /// The 64-byte Ed25519 signature.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn signature(&self) -> [u8; PART_SIGNATURE_SIZE] {
        let mut signature = [0u8; PART_SIGNATURE_SIZE];
        signature.copy_from_slice(&self.bytes[self.bytes.len() - PART_SIGNATURE_SIZE..]);
        signature
    }
}

fn signing_message_for(region: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(PART_SIGNING_DOMAIN.len() + region.len());
    message.extend_from_slice(PART_SIGNING_DOMAIN);
    message.extend_from_slice(region);
    message
}

#[cfg_attr(verus_only, verifier::external_body)]
#[cfg_attr(verus_only, verus_spec())]
fn read_header(bytes: &[u8]) -> PartHeader {
    let u16_at = |at: usize| u16::from_le_bytes([bytes[at], bytes[at + 1]]);
    let u32_at =
        |at: usize| u32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]]);
    let mut entity_id = [0u8; 32];
    entity_id.copy_from_slice(&bytes[3..35]);
    let mut era = [0u8; 8];
    era.copy_from_slice(&bytes[37..45]);
    PartHeader {
        hop_count: bytes[0],
        entity_id,
        scope: u16_at(35),
        era: u64::from_le_bytes(era),
        revision: u32_at(45),
        part_number: u16_at(49),
        part_count: u16_at(51),
        expiry: u32_at(EXPIRY_OFFSET),
    }
}

fn write_header(header: &PartHeader, flags: u8, out: &mut Vec<u8>) {
    out.push(header.hop_count);
    out.push(PART_FORMAT_V1);
    out.push(flags);
    out.extend_from_slice(&header.entity_id);
    out.extend_from_slice(&header.scope.to_le_bytes());
    out.extend_from_slice(&header.era.to_le_bytes());
    out.extend_from_slice(&header.revision.to_le_bytes());
    out.extend_from_slice(&header.part_number.to_le_bytes());
    out.extend_from_slice(&header.part_count.to_le_bytes());
    out.extend_from_slice(&header.expiry.to_le_bytes());
}

/// The `hop_count` of a part datagram, if it is long enough to have one.
pub fn part_hop_count(part: &[u8]) -> Option<u8> {
    part.first().copied()
}

/// Set the `hop_count` of a part datagram in place: the one byte a
/// forwarder changes. The signature is unaffected (it does not cover
/// the byte). Returns `false` for an empty buffer.
pub fn set_part_hop_count(part: &mut [u8], hop_count: u8) -> bool {
    match part.first_mut() {
        Some(byte) => {
            *byte = hop_count;
            true
        }
        None => false,
    }
}

/// An encoded part awaiting its signature: the 64 signature bytes are
/// zero until [`Self::with_signature`].
///
/// Built only by this module's encoders, which run the decoder over the
/// result, so an `UnsignedPart` always decodes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsignedPart(Vec<u8>);

impl UnsignedPart {
    /// The message to sign: `"net.cap.part.v1" ‖ part[1 .. end−64]`.
    pub fn signing_message(&self) -> Vec<u8> {
        signing_message_for(&self.0[1..self.0.len() - PART_SIGNATURE_SIZE])
    }

    /// The finished datagram, with `signature` in its last 64 bytes.
    pub fn with_signature(mut self, signature: [u8; PART_SIGNATURE_SIZE]) -> Vec<u8> {
        let at = self.0.len() - PART_SIGNATURE_SIZE;
        self.0[at..].copy_from_slice(&signature);
        self.0
    }

    /// Sign with `sign` (given [`Self::signing_message`]) and finish.
    pub fn sign_with(self, sign: impl FnOnce(&[u8]) -> [u8; PART_SIGNATURE_SIZE]) -> Vec<u8> {
        let signature = sign(&self.signing_message());
        self.with_signature(signature)
    }

    /// The encoded length.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Always `false`: a part has at least a header and a signature.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

fn finish(header: &PartHeader, flags: u8, body: &[u8]) -> Result<UnsignedPart, PartError> {
    let mut out = Vec::with_capacity(PART_HEADER_SIZE + body.len() + PART_SIGNATURE_SIZE);
    write_header(header, flags, &mut out);
    out.extend_from_slice(body);
    out.resize(out.len() + PART_SIGNATURE_SIZE, 0);
    // The decoder is the one definition of a well-formed part: an
    // encoder that could produce bytes it refuses would be a second.
    Part::decode(&out)?;
    Ok(UnsignedPart(out))
}

/// Encode an unsliced part carrying `records` (at least one), unsigned.
pub fn encode_records_part(
    header: &PartHeader,
    records: &[EntryRecord<'_>],
) -> Result<UnsignedPart, PartError> {
    let mut body = Vec::new();
    for record in records {
        record.encode_into(&mut body)?;
    }
    encode_records_payload(header, &body)
}

/// Encode an unsliced part whose payload is `records`, already encoded
/// back to back (a [`PackedPart::Records`]), unsigned.
pub fn encode_records_payload(
    header: &PartHeader,
    records: &[u8],
) -> Result<UnsignedPart, PartError> {
    finish(header, 0, records)
}

/// Encode one slice part, unsigned.
pub fn encode_slice_part(
    header: &PartHeader,
    framing: &SliceFraming,
    data: &[u8],
) -> Result<UnsignedPart, PartError> {
    let mut body = Vec::with_capacity(SLICE_FRAMING_SIZE + data.len());
    framing.write(&mut body);
    body.extend_from_slice(data);
    finish(header, FLAG_SLICE, &body)
}

/// Encode a refresh part, unsigned: no entries, the origin's current
/// `(era, revision)` and that revision's `part_count`, a new `expiry`.
/// `header.part_number` must be 0.
pub fn encode_refresh_part(header: &PartHeader) -> Result<UnsignedPart, PartError> {
    finish(header, FLAG_REFRESH, &[])
}

/// Where `expiry` sits in a part (see the layout in the module docs).
const EXPIRY_OFFSET: usize = 53;

/// The part `part` with its expiry set to `expiry`, unsigned: every other
/// byte as it was — `hop_count`, the header, the slice framing and the
/// payload — and the signature zeroed until it is signed again.
///
/// This is how an origin keeps the parts it holds obtainable past the
/// expiry they were first signed with (review after v0.48): a refresh
/// extends the entries a receiver already holds, but a receiver refuses a
/// part whose own expiry has passed before it looks at anything else, so
/// a part re-sent as first signed — to a new session, in a `Want` answer,
/// from a relay's cache — is useless one TTL into its era. A renewed part
/// keeps its place (`era`, `revision`, `part_number`), so a holder drops
/// it as a duplicate of the copy it holds, unverified.
///
/// Refused if `part` does not decode.
pub fn renew_part(part: &[u8], expiry: u32) -> Result<UnsignedPart, PartError> {
    Part::decode(part)?;
    let mut out = part.to_vec();
    out[EXPIRY_OFFSET..EXPIRY_OFFSET + 4].copy_from_slice(&expiry.to_le_bytes());
    let at = out.len() - PART_SIGNATURE_SIZE;
    out[at..].fill(0);
    Ok(UnsignedPart(out))
}

impl PackedPart {
    /// Encode this payload under `header`, unsigned.
    pub fn encode(&self, header: &PartHeader) -> Result<UnsignedPart, PartError> {
        match self {
            Self::Records(records) => encode_records_payload(header, records),
            Self::Slice { framing, data } => encode_slice_part(header, framing, data),
        }
    }
}
