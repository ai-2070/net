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
#[cfg(verus_only)]
verus! { broadcast use crate::models::kind_ops; }
#[cfg(verus_only)]
use super::header::codec::*;
// What `pack_records` lays out.
#[cfg(verus_only)]
#[path = "../../proof/src/pack.rs"]
pub(super) mod pack;
#[cfg(verus_only)]
use pack::*;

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
    #[cfg_attr(verus_only, verus_spec(r => ensures r.kind == kind, r.id == id, r.body == Some(body)))]
    pub fn upsert(kind: EntryKind, id: &'a str, body: &'a [u8]) -> Self {
        Self {
            kind,
            id,
            body: Some(body),
        }
    }

    /// A tombstone: entry `(kind, id)` is gone as of this revision.
    #[cfg_attr(verus_only, verus_spec(r => ensures r.kind == kind, r.id == id, r.body is None))]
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
    // Its body is not checked. The contract says that the key depends on
    // nothing but the scope, the kind and the id, which is so because it is a
    // hash of the three.
    #[cfg_attr(verus_only, verifier::external_body)]
    #[cfg_attr(verus_only, verus_spec(key => ensures key == key_of_entry(scope, self.kind.0, self.id@)))]
    pub fn entry_key(&self, scope: u16) -> EntryKey {
        EntryKey::derive(scope, self.kind, self.id)
    }

    /// The encoded size of this record.
    #[cfg_attr(verus_only, verus_spec(n =>
        requires 7 + vstd::utf8::encode_utf8(self.id@).len() + self.rec().body_bytes().len() <= usize::MAX,
        ensures n == 7 + vstd::utf8::encode_utf8(self.id@).len() + self.rec().body_bytes().len(),
    ))]
    pub fn encoded_len(&self) -> usize {
        RECORD_FIXED_SIZE + self.id.len() + self.body.map_or(0, <[u8]>::len)
    }

    /// Append the encoded record to `out`.
    ///
    /// Refused when the id is over [`MAX_ENTRY_ID_LEN`](super::MAX_ENTRY_ID_LEN) bytes, the body
    /// is empty (an upsert always carries a JSON object), or the body
    /// does not fit a `u32` length. `out` is unchanged on refusal.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r is Ok <==> self.rec().ok(),
            r is Ok ==> final(out)@ == old(out)@ + self.rec().bytes(),
            r is Err ==> final(out)@ == old(out)@,
    ))]
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), PartError> {
        #[cfg(verus_only)]
        str_fits(self.id);
        let id_len = u8::try_from(self.id.len()).map_err(|_| PartError::IdTooLong)?;
        let body = self.body.unwrap_or(&[]);
        if self.body.is_some() && body.is_empty() {
            return Err(PartError::EmptyBody);
        }
        let body_len = u32::try_from(body.len()).map_err(|_| PartError::EntryTooLarge)?;
        let rflags = if self.body.is_none() {
            RECORD_FLAG_TOMBSTONE
        } else {
            0
        };
        #[cfg(verus_only)]
        slice_fits(body);
        out.reserve(self.encoded_len());
        out.push(self.kind.0);
        out.push(rflags);
        out.push(id_len);
        out.extend_from_slice(self.id.as_bytes());
        out.extend_from_slice(&body_len.to_le_bytes());
        out.extend_from_slice(body);
        #[cfg(verus_only)]
        proof! { assert(out@ =~= old(out)@ + self.rec().bytes()); }
        Ok(())
    }

    /// The encoded record.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires fits(self.rec()),
        ensures r is Ok <==> self.rec().ok(), r matches Ok(b) ==> b@ == self.rec().bytes(),
    ))]
    pub fn to_bytes(&self) -> Result<Vec<u8>, PartError> {
        let mut out = Vec::with_capacity(self.encoded_len());
        self.encode_into(&mut out)?;
        #[cfg(verus_only)]
        proof! { assert(out@ =~= self.rec().bytes()); }
        Ok(out)
    }

    /// Decode the record at the start of `bytes`, returning it and the
    /// number of bytes it occupies.
    ///
    /// A record whose declared length runs past the end of `bytes` is
    /// refused as [`PartError::RecordStraddles`]: a part never carries
    /// part of a record (rule 1).
    ///
    /// THEOREM. Accepts bytes exactly if they begin with the encoding of a record,
    /// and then gives that record and the length of its encoding. For any other
    /// bytes it returns an error: it does not panic or read out of bounds.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r matches Ok((record, used)) ==> record.rec().ok() && starts(bytes@, record.rec().bytes())
                && used == record.rec().bytes().len(),
            r is Err ==> forall|x: Rec| x.ok() ==> !starts(bytes@, #[trigger] x.bytes()),
    ))]
    pub fn decode_prefix(bytes: &'a [u8]) -> Result<(Self, usize), PartError> {
        #[cfg(verus_only)]
        proof_decl! {
            let ghost x = choose|x: Rec| x.ok() && starts(bytes@, #[trigger] x.bytes());
            if x.ok() && starts(bytes@, x.bytes()) {
                rec_fields(x, bytes@);
            }
        }
        let Some(([kind, rflags, id_len], rest)) = bytes.split_first_chunk::<3>() else {
            return Err(PartError::RecordStraddles);
        };
        #[cfg(verus_only)]
        proof! {
            tombstone_bit(*rflags);
            assert forall|i: int, j: int| 0 <= i <= j <= rest@.len()
                implies #[trigger] rest@.subrange(i, j) == bytes@.subrange(3 + i, 3 + j) by {
                assert(rest@.subrange(i, j) =~= bytes@.subrange(3 + i, 3 + j));
            }
        }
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
        #[cfg(verus_only)]
        proof! { assert(rest.len() == rest@.len()); }
        let body_len = u32::from_le_bytes(len) as usize;
        let body_start = id_len + 4;
        let Some(body) = body_start
            .checked_add(body_len)
            .and_then(
                #[cfg_attr(verus_only, verus_spec(body =>
                    ensures
                        body is Some <==> body_start <= end <= rest@.len(),
                        body matches Some(b) ==> b@ == rest@.subrange(body_start as int, end as int),
                ))]
                |end: usize| -> Option<&'a [u8]> { rest.get(body_start..end) },
            )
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
        #[cfg(verus_only)]
        proof! {
            let (r, n, m) = (record.rec(), id_len as int, body_len as int);
            assert(r.body_bytes() =~= bytes@.subrange(7 + n, 7 + n + m));
            rec_from_fields(r, bytes@, m);
            assert(bytes.len() == bytes@.len());
        }
        Ok((record, 3 + body_start + body_len))
    }

    /// Decode `bytes` as exactly one record: the reassembled bytes of a
    /// multi-part entry. Trailing bytes are refused.
    #[cfg_attr(verus_only, verus_spec(r =>
        ensures
            r matches Ok(record) ==> record.rec().ok() && record.rec().bytes() == bytes@,
            r is Err ==> forall|x: Rec| x.ok() ==> #[trigger] x.bytes() != bytes@,
    ))]
    pub fn decode_exact(bytes: &'a [u8]) -> Result<Self, PartError> {
        #[cfg(verus_only)]
        proof! {
            assert forall|x: Rec| x.ok() && #[trigger] x.bytes() == bytes@ implies starts(bytes@, x.bytes()) by {
                assert(bytes@.take(bytes@.len() as int) =~= bytes@);
            }
        }
        let (record, used) = Self::decode_prefix(bytes)?;
        #[cfg(verus_only)]
        proof! {
            assert forall|x: Rec| x.ok() && #[trigger] x.bytes() == bytes@ implies x == record.rec() by {
                rec_unique(x, record.rec(), bytes@);
            }
            assert(bytes@.take(bytes@.len() as int) =~= bytes@);
        }
        if used != bytes.len() {
            return Err(PartError::TrailingBytes);
        }
        Ok(record)
    }
}

/// Decode an unsliced part's payload: one or more whole records,
/// back to back, filling it exactly.
///
/// THEOREM. Accepts a payload exactly if it is the encodings of one or more records
/// back to back, and then gives those records in order. For any other bytes it
/// returns an error: it ends, and does not panic or read out of bounds.
#[cfg_attr(verus_only, verus_spec(r =>
    ensures
        r matches Ok(v) ==> v@.len() > 0 && all_ok(recs(v@)) && recs_bytes(recs(v@)) == payload@,
        r is Err ==> forall|s: Seq<Rec>| s.len() > 0 && all_ok(s) ==> #[trigger] recs_bytes(s) != payload@,
))]
#[cfg_attr(verus_only, verifier::loop_isolation(false))]
pub fn decode_records(mut payload: &[u8]) -> Result<Vec<EntryRecord<'_>>, PartError> {
    #[cfg(verus_only)]
    proof_decl! {
        let ghost all = payload@;
        let ghost s = choose|s: Seq<Rec>| s.len() > 0 && all_ok(s) && #[trigger] recs_bytes(s) == all;
        let ghost some = s.len() > 0 && all_ok(s) && recs_bytes(s) == all;
        if some {
            recs_front(s);
            assert(s[0].ok());
            rec_len(s[0]);
        }
    }
    if payload.is_empty() {
        return Err(PartError::EmptyPayload);
    }
    let mut records = Vec::new();
    #[cfg(verus_only)]
    proof! { assert(recs_bytes(recs(records@)) + payload@ =~= all); }
    #[cfg_attr(verus_only, verus_spec(
            invariant
                all_ok(recs(records@)), recs_bytes(recs(records@)) + payload@ == all,
                records@.len() > 0 || payload@.len() > 0,
                some == (s.len() > 0 && all_ok(s) && recs_bytes(s) == all),
                some == exists|s: Seq<Rec>| s.len() > 0 && all_ok(s) && #[trigger] recs_bytes(s) == all,
            decreases payload@.len(),
    ))]
    while !payload.is_empty() {
        #[cfg(verus_only)]
        proof_decl! {
            let ghost (before, had) = (payload@, records@);
            if some {
                recs_next(recs(had), before, s);
            }
        }
        let (record, used) = EntryRecord::decode_prefix(payload)?;
        records.push(record);
        payload = &payload[used..];
        #[cfg(verus_only)]
        proof! {
            rec_len(record.rec());
            recs_push(recs(had), record.rec());
            assert(recs(records@) =~= recs(had).push(record.rec()));
            assert(recs_bytes(recs(records@)) + payload@ =~= recs_bytes(recs(had)) + before);
        }
    }
    #[cfg(verus_only)]
    proof! { assert(recs_bytes(recs(records@)) + payload@ =~= recs_bytes(recs(records@))); }
    Ok(records)
}

/// The payload of one part, as [`pack_records`] lays a set of records
/// out: whole records, or one slice of a record too large for a part.
#[cfg_attr(verus_only, verus_verify)]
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
///
/// THEOREM. The parts are the layout `packing` describes: they depend on
/// nothing but the scope and the records. There are at most 65,535, and there
/// is one at least if there is a record. Every record can be encoded. This does
/// not panic if the length of each encoding fits a `usize`.
#[cfg_attr(verus_only, verifier::rlimit(40))]
#[cfg_attr(verus_only, verus_spec(r =>
    requires forall|i: int| 0 <= i < records@.len() ==> fits((#[trigger] records@[i]).rec()),
    ensures r matches Ok(parts) ==> all_laid(parts@) == packing(scope, recs(records@)) && all_ok(recs(records@))
        && parts@.len() <= u16::MAX && (records@.len() > 0 ==> parts@.len() > 0),
))]
pub fn pack_records(scope: u16, records: &[EntryRecord<'_>]) -> Result<Vec<PackedPart>, PartError> {
    let mut parts = Vec::new();
    let mut current: Vec<u8> = Vec::new();
    #[cfg(verus_only)]
    proof! {
        assert(MAX_PART_PAYLOAD == 1_023 && MAX_SLICE_DATA == 1_007) by (compute);
        assert(recs(records@.take(0)) =~= Seq::<Rec>::empty());
        assert(current@ =~= Seq::empty()); assert(all_laid(parts@) =~= Seq::empty());
    }
    #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                MAX_PART_PAYLOAD == 1_023, MAX_SLICE_DATA == 1_007,
                forall|i: int| 0 <= i < records@.len() ==> fits((#[trigger] records@[i]).rec()),
                it.seq().len() == records@.len(), forall|i: int| 0 <= i < records@.len() ==> *#[trigger] it.seq()[i] == records@[i],
                all_ok(recs(records@.take(it.index() as int))), current@.len() <= MAX_PART_PAYLOAD,
                (Packing { done: all_laid(parts@), open: current@ }) == packed(scope, recs(records@.take(it.index() as int))),
                it.index() > 0 ==> parts@.len() > 0 || current@.len() > 0,
    ))]
    for record in records {
        #[cfg(verus_only)]
        proof_decl! {
            let ghost r = record.rec();
            let ghost n = it.index() as int;
            let ghost was = Packing { done: all_laid(parts@), open: current@ };
            assert(*record == records@[n]);
            assert(recs(records@.take(n + 1)) =~= recs(records@.take(n)).push(r));
            packed_push(scope, recs(records@.take(n)), r);
            if r.ok() { rec_len(r); }
        }
        let len = record.encoded_len();
        if len <= MAX_PART_PAYLOAD {
            if current.len() + len > MAX_PART_PAYLOAD {
                #[cfg(verus_only)]
                proof_decl! { let ghost before = parts@; }
                parts.push(PackedPart::Records(core::mem::take(&mut current)));
                #[cfg(verus_only)]
                proof! { assert(all_laid(parts@) =~= all_laid(before).push((false, was.open))); }
            }
            #[cfg(verus_only)]
            proof_decl! { let ghost opened = current@; }
            record.encode_into(&mut current)?;
            #[cfg(verus_only)]
            proof! { assert(opened.len() == 0 ==> current@ =~= r.bytes()); }
            continue;
        }
        if !current.is_empty() {
            #[cfg(verus_only)]
            proof_decl! { let ghost before = parts@; }
            parts.push(PackedPart::Records(core::mem::take(&mut current)));
            #[cfg(verus_only)]
            proof! { assert(all_laid(parts@) =~= all_laid(before).push((false, was.open))); }
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost whole = parts@; }
        #[cfg(verus_only)]
        proof! { assert(all_laid(whole) =~= was.closed()); assert(current@ =~= Seq::empty()); }
        let bytes = record.to_bytes()?;
        let entry_len = u32::try_from(bytes.len()).map_err(|_| PartError::EntryTooLarge)?;
        let slice_count =
            super::SliceFraming::slice_count_for(bytes.len()).ok_or(PartError::EntryTooLarge)?;
        let entry_key = record.entry_key(scope);
        #[cfg_attr(verus_only, verus_spec(nth =>
                invariant
                    MAX_SLICE_DATA == 1_007, bytes@ == r.bytes(), entry_len == bytes@.len(), slice_count == slices_for(bytes@.len() as int),
                    entry_key == key_of_entry(scope, r.kind, r.id), nth.seq().len() == slice_count,
                    forall|i: int| 0 <= i < slice_count ==> (#[trigger] nth.seq()[i]).0 == i && framing_bytes(framing_at(scope, r, i)) + nth.seq()[i].1@ == slice_of(scope, r, i).1,
                    parts@.len() == whole.len() + nth.index(), forall|i: int| 0 <= i < whole.len() ==> #[trigger] parts@[i] == whole[i],
                    forall|i: int| 0 <= i < nth.index() ==> (#[trigger] parts@[whole.len() + i]).laid() == slice_of(scope, r, i),
        ))]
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
            #[cfg(verus_only)]
            proof! {
                let i = nth.index() as int;
                assert(parts@.last() matches PackedPart::Slice { framing, data } && framing == framing_at(scope, r, i) && data@ =~= chunk@);
            }
        }
        #[cfg(verus_only)]
        proof! {
            let (got, all) = (all_laid(parts@), was.closed() + slices(scope, r));
            assert forall|i: int| 0 <= i < got.len() implies got[i] == all[i] by {
                if i < whole.len() { assert(parts@[i] == whole[i]); assert(all_laid(whole)[i] == was.closed()[i]); }
                else { assert(parts@[whole.len() + (i - whole.len())].laid() == slice_of(scope, r, i - whole.len())); }
            }
            assert(got =~= all);
        }
    }
    #[cfg(verus_only)]
    proof_decl! { let ghost last = Packing { done: all_laid(parts@), open: current@ }; }
    if !current.is_empty() {
        parts.push(PackedPart::Records(current));
    }
    #[cfg(verus_only)]
    proof! {
        assert(records@.take(records@.len() as int) =~= records@);
        assert(all_laid(parts@) =~= last.closed());
    }
    if parts.len() > usize::from(u16::MAX) {
        return Err(PartError::TooManyParts);
    }
    Ok(parts)
}
