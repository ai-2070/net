//! Entry records, entry keys and the packing of records into parts.
//!
//! An entry is one self-contained fact about an origin, identified by
//! `(scope, kind, id)` (§1 of the plan). On the wire it is a record:
//!
//! ```text
//! record = kind (u8) ‖ rflags (u8: 0x01 TOMBSTONE) ‖ id_len (u8) ‖ id
//!        ‖ body_len (u32 LE) ‖ body (absent for a tombstone)
//! ```
//!
//! The body is one JSON object. This module never parses it: bodies
//! are opaque bytes here, and the core and the leaf each decode the
//! kinds they use.

use blake2::{Blake2s256, Digest};
#[cfg(verus_only)]
use vstd::prelude::*;

use super::{
    PartError, MAX_PART_PAYLOAD, MAX_SLICE_DATA, RECORD_FIXED_SIZE, RECORD_FLAG_TOMBSTONE,
};

/// What an entry describes. A small enumeration, carried as one byte.
///
/// A newtype over `u8` rather than a closed `enum` on purpose: a kind
/// this build does not know still decodes, still forms an entry key,
/// and is skipped by a receiver that has no interest in it (rule 7).
/// Refusing it would make every new kind a hard break.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EntryKind(pub u8);

impl EntryKind {
    /// The origin's own fields: hardware, software and system tags,
    /// addresses, keys, allow-lists, owner cert. `id` is `""`.
    pub const NODE: Self = Self(0);
    /// One public nRPC service; `id` is the service name.
    pub const SERVICE: Self = Self(1);
    /// One tool and its descriptor; `id` is the tool id.
    pub const TOOL: Self = Self(2);
    /// One model; `id` is the model id.
    pub const MODEL: Self = Self(3);
    /// Untyped tags of one namespace; `id` is the namespace.
    pub const TAGS: Self = Self(4);
    /// One metadata key; `id` is the key.
    pub const META: Self = Self(5);

    /// Whether this build knows the kind.
    pub fn is_known(self) -> bool {
        self.0 <= Self::META.0
    }

    /// The kind's name, for diagnostics and fixtures.
    pub fn name(self) -> Option<&'static str> {
        Some(match self {
            Self::NODE => "node",
            Self::SERVICE => "service",
            Self::TOOL => "tool",
            Self::MODEL => "model",
            Self::TAGS => "tags",
            Self::META => "meta",
            _ => return None,
        })
    }

    /// The kind named `name` (the inverse of [`Self::name`]).
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "node" => Self::NODE,
            "service" => Self::SERVICE,
            "tool" => Self::TOOL,
            "model" => Self::MODEL,
            "tags" => Self::TAGS,
            "meta" => Self::META,
            _ => return None,
        })
    }
}

/// The domain string of [`EntryKey::derive`].
pub const ENTRY_KEY_DOMAIN: &[u8] = b"net.cap.entry.v1";

/// An entry's stable 8-byte key: the first 8 bytes of
/// `BLAKE2s-256("net.cap.entry.v1" ‖ scope (u16 LE) ‖ kind ‖ id)`.
///
/// It names an entry across every era and revision, so a slice of a
/// multi-part entry can say which entry it belongs to, and a receiver
/// can key its store on it. After reassembly a receiver recomputes it
/// from the record and drops the entry on a mismatch.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EntryKey(pub [u8; 8]);

impl EntryKey {
    /// Derive the key of entry `(scope, kind, id)`.
    pub fn derive(scope: u16, kind: EntryKind, id: &str) -> Self {
        let mut hasher = Blake2s256::new();
        hasher.update(ENTRY_KEY_DOMAIN);
        hasher.update(scope.to_le_bytes());
        hasher.update([kind.0]);
        hasher.update(id.as_bytes());
        let digest = hasher.finalize();
        let mut key = [0u8; 8];
        key.copy_from_slice(&digest[..8]);
        Self(key)
    }

    /// The key as a little-endian `u64` (for a fold's `u64` key slot).
    pub fn as_u64(self) -> u64 {
        u64::from_le_bytes(self.0)
    }
}

/// One entry record, borrowed from the bytes it was decoded from (or
/// from the caller, when encoding).
///
/// `body` is `None` for a tombstone, which removes the entry as of
/// the revision that carries it.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryRecord<'a> {
    /// The entry's kind.
    pub kind: EntryKind,
    /// The entry's stable id: at most [`MAX_ENTRY_ID_LEN`](super::MAX_ENTRY_ID_LEN) bytes of
    /// UTF-8.
    pub id: &'a str,
    /// The JSON body; `None` for a tombstone.
    pub body: Option<&'a [u8]>,
}

#[cfg_attr(verus_only, verus_verify)]
impl<'a> EntryRecord<'a> {
    /// An upsert: entry `(kind, id)` now has `body`.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn upsert(kind: EntryKind, id: &'a str, body: &'a [u8]) -> Self {
        Self {
            kind,
            id,
            body: Some(body),
        }
    }

    /// A tombstone: entry `(kind, id)` is gone as of this revision.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn tombstone(kind: EntryKind, id: &'a str) -> Self {
        Self {
            kind,
            id,
            body: None,
        }
    }

    /// Whether this record removes its entry.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn is_tombstone(&self) -> bool {
        self.body.is_none()
    }

    /// The entry key of this record under `scope`.
    #[cfg_attr(verus_only, verifier::external_body)]
    #[cfg_attr(verus_only, verus_spec())]
    pub fn entry_key(&self, scope: u16) -> EntryKey {
        EntryKey::derive(scope, self.kind, self.id)
    }

    /// The encoded size of this record.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn encoded_len(&self) -> usize {
        RECORD_FIXED_SIZE + self.id.len() + self.body.map_or(0, <[u8]>::len)
    }

    /// Append the encoded record to `out`.
    ///
    /// Refused when the id is over [`MAX_ENTRY_ID_LEN`](super::MAX_ENTRY_ID_LEN) bytes, the body
    /// is empty (an upsert always carries a JSON object), or the body
    /// does not fit a `u32` length. `out` is unchanged on refusal.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), PartError> {
        let id_len = u8::try_from(self.id.len()).map_err(|_| PartError::IdTooLong)?;
        let body = self.body.unwrap_or_default();
        if self.body.is_some() && body.is_empty() {
            return Err(PartError::EmptyBody);
        }
        let body_len = u32::try_from(body.len()).map_err(|_| PartError::EntryTooLarge)?;
        let rflags = if self.body.is_none() {
            RECORD_FLAG_TOMBSTONE
        } else {
            0
        };
        out.reserve(self.encoded_len());
        out.push(self.kind.0);
        out.push(rflags);
        out.push(id_len);
        out.extend_from_slice(self.id.as_bytes());
        out.extend_from_slice(&body_len.to_le_bytes());
        out.extend_from_slice(body);
        Ok(())
    }

    /// The encoded record.
    #[cfg_attr(verus_only, verifier::external)]
    pub fn to_bytes(&self) -> Result<Vec<u8>, PartError> {
        let mut out = Vec::with_capacity(self.encoded_len());
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Decode the record at the start of `bytes`, returning it and the
    /// number of bytes it occupies.
    ///
    /// A record whose declared length runs past the end of `bytes` is
    /// refused as [`PartError::RecordStraddles`]: a part never carries
    /// part of a record (rule 1).
    #[cfg_attr(verus_only, verifier::external)]
    pub fn decode_prefix(bytes: &'a [u8]) -> Result<(Self, usize), PartError> {
        let [kind, rflags, id_len, rest @ ..] = bytes else {
            return Err(PartError::RecordStraddles);
        };
        if rflags & !RECORD_FLAG_TOMBSTONE != 0 {
            return Err(PartError::UnknownRecordFlags(*rflags));
        }
        let id_len = usize::from(*id_len);
        let Some(id) = rest.get(..id_len) else {
            return Err(PartError::RecordStraddles);
        };
        let id = core::str::from_utf8(id).map_err(|_| PartError::IdNotUtf8)?;
        let Some(len_bytes) = rest.get(id_len..id_len + 4) else {
            return Err(PartError::RecordStraddles);
        };
        let mut len = [0u8; 4];
        len.copy_from_slice(len_bytes);
        let body_len = u32::from_le_bytes(len) as usize;
        let body_start = id_len + 4;
        let Some(body) = body_start
            .checked_add(body_len)
            .and_then(|end| rest.get(body_start..end))
        else {
            return Err(PartError::RecordStraddles);
        };
        let tombstone = rflags & RECORD_FLAG_TOMBSTONE != 0;
        let body = match (tombstone, body.is_empty()) {
            (true, true) => None,
            (true, false) => return Err(PartError::TombstoneWithBody),
            (false, true) => return Err(PartError::EmptyBody),
            (false, false) => Some(body),
        };
        let record = Self {
            kind: EntryKind(*kind),
            id,
            body,
        };
        Ok((record, 3 + body_start + body_len))
    }

    /// Decode `bytes` as exactly one record: the reassembled bytes of a
    /// multi-part entry. Trailing bytes are refused.
    #[cfg_attr(verus_only, verifier::external_body)]
    #[cfg_attr(verus_only, verus_spec())]
    pub fn decode_exact(bytes: &'a [u8]) -> Result<Self, PartError> {
        let (record, used) = Self::decode_prefix(bytes)?;
        if used != bytes.len() {
            return Err(PartError::TrailingBytes);
        }
        Ok(record)
    }
}

/// Decode an unsliced part's payload: one or more whole records,
/// back to back, filling it exactly.
#[cfg_attr(verus_only, verifier::external_body)]
#[cfg_attr(verus_only, verus_spec())]
pub fn decode_records(mut payload: &[u8]) -> Result<Vec<EntryRecord<'_>>, PartError> {
    if payload.is_empty() {
        return Err(PartError::EmptyPayload);
    }
    let mut records = Vec::new();
    while !payload.is_empty() {
        let (record, used) = EntryRecord::decode_prefix(payload)?;
        records.push(record);
        payload = &payload[used..];
    }
    Ok(records)
}

/// The payload of one part, as [`pack_records`] lays a set of records
/// out: whole records, or one slice of a record too large for a part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PackedPart {
    /// Whole records, back to back (an unsliced part's payload).
    Records(Vec<u8>),
    /// One slice of a multi-part entry.
    Slice {
        /// The slice's framing.
        framing: super::SliceFraming,
        /// The slice's bytes of the record.
        data: Vec<u8>,
    },
}

/// Lay `records` out as part payloads, in order.
///
/// Records are packed whole, as many to a part as fit in
/// [`MAX_PART_PAYLOAD`]. A record larger than that goes alone into
/// consecutive slice parts of [`MAX_SLICE_DATA`] bytes each (the last
/// one shorter). The caller numbers the result `0 .. len` and stamps
/// `part_count = len` into every header of that `(era, revision)`.
///
/// Refused when a record is invalid ([`EntryRecord::encode_into`]),
/// needs more than `u16::MAX` slices, or the result is more than
/// `u16::MAX` parts.
pub fn pack_records(scope: u16, records: &[EntryRecord<'_>]) -> Result<Vec<PackedPart>, PartError> {
    let mut parts = Vec::new();
    let mut current: Vec<u8> = Vec::new();
    for record in records {
        let len = record.encoded_len();
        if len <= MAX_PART_PAYLOAD {
            if current.len() + len > MAX_PART_PAYLOAD {
                parts.push(PackedPart::Records(core::mem::take(&mut current)));
            }
            record.encode_into(&mut current)?;
            continue;
        }
        if !current.is_empty() {
            parts.push(PackedPart::Records(core::mem::take(&mut current)));
        }
        let bytes = record.to_bytes()?;
        let entry_len = u32::try_from(bytes.len()).map_err(|_| PartError::EntryTooLarge)?;
        let slice_count =
            super::SliceFraming::slice_count_for(bytes.len()).ok_or(PartError::EntryTooLarge)?;
        let entry_key = record.entry_key(scope);
        for (index, chunk) in bytes.chunks(MAX_SLICE_DATA).enumerate() {
            let slice_index = u16::try_from(index).map_err(|_| PartError::EntryTooLarge)?;
            parts.push(PackedPart::Slice {
                framing: super::SliceFraming {
                    entry_key,
                    slice_index,
                    slice_count,
                    entry_len,
                },
                data: chunk.to_vec(),
            });
        }
    }
    if !current.is_empty() {
        parts.push(PackedPart::Records(current));
    }
    if parts.len() > usize::from(u16::MAX) {
        return Err(PartError::TooManyParts);
    }
    Ok(parts)
}
