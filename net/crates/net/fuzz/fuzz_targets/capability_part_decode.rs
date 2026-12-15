//! Fuzz target: `net_wire::cap_part::Part::decode` and the record
//! decoders (capability announcement parts, `0x0C05`; slice 1 of
//! `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! Every byte of a part reaches this decoder before its signature is
//! checked (the signed region is located by decoding), so it is
//! attacker-controlled.
//!
//! Invariants asserted:
//!
//! - No panic on any byte sequence.
//! - A part that decodes re-encodes, from its decoded fields alone, to
//!   exactly the input bytes: the decoder accepts only the canonical
//!   form the encoder writes.
//! - The signed region is the input less `hop_count` and the signature.
//! - The record decoders never panic on the same bytes taken as a
//!   payload or as one reassembled record.

#![no_main]

use libfuzzer_sys::fuzz_target;
use net_wire::cap_part::{
    decode_records, encode_records_part, encode_refresh_part, encode_slice_part, EntryRecord, Part,
    PartPayload, PART_SIGNATURE_SIZE,
};

fuzz_target!(|data: &[u8]| {
    let _ = decode_records(data);
    if let Ok(record) = EntryRecord::decode_exact(data) {
        assert_eq!(
            record.to_bytes().expect("a decoded record re-encodes"),
            data
        );
        let _ = record.entry_key(0);
    }

    let Ok(part) = Part::decode(data) else {
        return;
    };
    let signature = part.signature();
    let unsigned = match &part.payload {
        PartPayload::Records(records) => encode_records_part(&part.header, records),
        PartPayload::Slice { framing, data } => encode_slice_part(&part.header, framing, data),
        PartPayload::Refresh => encode_refresh_part(&part.header),
    }
    .expect("a decoded part re-encodes");
    assert_eq!(unsigned.with_signature(signature), data);
    assert_eq!(
        part.signed_region(),
        &data[1..data.len() - PART_SIGNATURE_SIZE]
    );
    let _ = part.signing_message();
});
