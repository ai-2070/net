//! The part codec's own witnesses (slice 1 of
//! `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`), and the golden
//! vectors replayed against it.

use super::*;

fn header(part_number: u16, part_count: u16) -> PartHeader {
    PartHeader {
        hop_count: 0,
        entity_id: [0xE1; 32],
        scope: 0,
        era: 1_765_700_000_123,
        revision: 0,
        part_number,
        part_count,
        expiry: 1_765_700_300,
    }
}

/// A stand-in signature: this crate does not sign. The bytes only
/// have to be recognisable.
fn signature() -> [u8; PART_SIGNATURE_SIZE] {
    let mut s = [0u8; PART_SIGNATURE_SIZE];
    for (i, b) in s.iter_mut().enumerate() {
        *b = i as u8 ^ 0x5A;
    }
    s
}

fn big_body(len: usize) -> Vec<u8> {
    let mut body = b"{\"input_schema\":\"".to_vec();
    while body.len() < len - 2 {
        body.push(b'a' + (body.len() % 26) as u8);
    }
    body.extend_from_slice(b"\"}");
    body
}

// ─────────────────────────── round trips ───────────────────────────

#[test]
fn a_records_part_round_trips() {
    let records = [
        EntryRecord::upsert(EntryKind::NODE, "", br#"{"tags":["nat:full-cone"]}"#),
        EntryRecord::upsert(EntryKind::SERVICE, "acme.search.v1", b"{}"),
        EntryRecord::tombstone(EntryKind::TOOL, "old_tool"),
        EntryRecord::upsert(EntryKind(0xC8), "future-kind", b"{}"),
    ];
    let h = header(0, 1);
    let bytes = encode_records_part(&h, &records)
        .expect("encode")
        .with_signature(signature());
    let part = Part::decode(&bytes).expect("decode");
    assert_eq!(part.header, h);
    assert_eq!(part.flags(), 0);
    assert_eq!(part.payload, PartPayload::Records(records.to_vec()));
    assert_eq!(part.signature(), signature());
    assert_eq!(part.bytes(), &bytes[..]);
    assert!(!EntryKind(0xC8).is_known(), "an unknown kind still decodes");
}

#[test]
fn a_refresh_part_round_trips_and_is_exactly_the_fixed_overhead() {
    let h = PartHeader {
        revision: 4,
        part_count: 3,
        ..header(0, 3)
    };
    let bytes = encode_refresh_part(&h)
        .expect("encode")
        .with_signature(signature());
    assert_eq!(bytes.len(), PART_OVERHEAD, "a refresh part is 121 bytes");
    let part = Part::decode(&bytes).expect("decode");
    assert!(part.is_refresh());
    assert_eq!(part.flags(), FLAG_REFRESH);
    assert_eq!(part.header, h);
}

#[test]
fn a_multi_part_entry_slices_and_reassembles() {
    let body = big_body(2_500);
    let record = EntryRecord::upsert(EntryKind::TOOL, "huge_tool", &body);
    let packed = pack_records(7, &[record]).expect("pack");
    assert_eq!(
        packed.len(),
        3,
        "2.5 KB is three slices of {MAX_SLICE_DATA}"
    );

    let count = packed.len() as u16;
    let mut reassembled = Vec::new();
    for (i, payload) in packed.iter().enumerate() {
        let h = PartHeader {
            scope: 7,
            ..header(i as u16, count)
        };
        let bytes = payload
            .encode(&h)
            .expect("encode")
            .with_signature(signature());
        assert!(bytes.len() <= MAX_PART_BYTES);
        let part = Part::decode(&bytes).expect("decode");
        assert_eq!(part.flags(), FLAG_SLICE);
        let PartPayload::Slice { framing, data } = part.payload else {
            panic!("not a slice");
        };
        assert_eq!(framing.slice_index, i as u16);
        assert_eq!(framing.slice_count, 3);
        assert_eq!(framing.entry_len as usize, record.encoded_len());
        assert_eq!(framing.entry_key, record.entry_key(7));
        assert_eq!(framing.offset(), reassembled.len());
        reassembled.extend_from_slice(data);
    }
    let back = EntryRecord::decode_exact(&reassembled).expect("one whole record");
    assert_eq!(back, record);
    assert_eq!(back.entry_key(7), record.entry_key(7));
}

#[test]
fn packing_keeps_records_whole_and_in_order() {
    let bodies: Vec<Vec<u8>> = (0..40)
        .map(|i| format!("{{\"n\":{i},\"pad\":\"{}\"}}", "p".repeat(90)).into_bytes())
        .collect();
    let ids: Vec<String> = (0..40).map(|i| format!("svc-{i:02}")).collect();
    let mut records: Vec<EntryRecord<'_>> = ids
        .iter()
        .zip(&bodies)
        .map(|(id, body)| EntryRecord::upsert(EntryKind::SERVICE, id, body))
        .collect();
    let big = big_body(1_500);
    records.insert(17, EntryRecord::upsert(EntryKind::TOOL, "big", &big));

    let packed = pack_records(0, &records).expect("pack");
    let as_owned = |r: &EntryRecord<'_>| (r.kind, r.id.to_string(), r.body.map(<[u8]>::to_vec));
    let mut seen = Vec::new();
    let mut slices = Vec::new();
    for payload in &packed {
        match payload {
            PackedPart::Records(bytes) => {
                assert!(bytes.len() <= MAX_PART_PAYLOAD);
                assert!(slices.is_empty(), "a slice run is contiguous and whole");
                seen.extend(
                    decode_records(bytes)
                        .expect("whole records")
                        .iter()
                        .map(as_owned),
                );
            }
            PackedPart::Slice { framing, data } => {
                slices.extend_from_slice(data);
                if framing.slice_index + 1 == framing.slice_count {
                    seen.push(as_owned(
                        &EntryRecord::decode_exact(&slices).expect("record"),
                    ));
                    slices.clear();
                }
            }
        }
    }
    assert_eq!(
        seen,
        records.iter().map(as_owned).collect::<Vec<_>>(),
        "every record arrives whole, in order"
    );
}

#[test]
fn want_and_not_held_round_trip() {
    let target = RevisionId {
        origin: 0x1122_3344_5566_7788,
        scope: 0,
        era: 1_765_700_000_123,
        revision: 2,
    };
    let want = RepairMessage::Want(
        Want::new(
            target,
            vec![
                PartRange::single(3),
                PartRange::new(10, 20),
                PartRange::new(40, 41),
            ],
        )
        .expect("within bounds"),
    );
    let bytes = want.encode().expect("encode");
    assert_eq!(bytes[0], REPAIR_TAG_WANT);
    assert_eq!(bytes.len(), 1 + 22 + 1 + 3 * 4);
    assert_eq!(RepairMessage::decode(&bytes).expect("decode"), want);

    let not_held = RepairMessage::NotHeld(NotHeld {
        target,
        held_era: 1_765_700_999_000,
        held_revision: 0,
    });
    let bytes = not_held.encode().expect("encode");
    assert_eq!(bytes[0], REPAIR_TAG_NOT_HELD);
    assert_eq!(bytes.len(), 1 + 22 + 12);
    assert_eq!(RepairMessage::decode(&bytes).expect("decode"), not_held);
}

#[test]
fn hop_count_is_read_and_set_in_place() {
    let mut bytes = encode_records_part(
        &header(0, 1),
        &[EntryRecord::upsert(EntryKind::SERVICE, "s", b"{}")],
    )
    .expect("encode")
    .with_signature(signature());
    assert_eq!(part_hop_count(&bytes), Some(0));
    assert!(set_part_hop_count(&mut bytes, 5));
    assert_eq!(Part::decode(&bytes).expect("decode").header.hop_count, 5);
    assert!(!set_part_hop_count(&mut [], 1));
}

/// Review after v0.48: renewing a part changes its expiry and nothing
/// else it signs — so it keeps its place (`era`, `revision`,
/// `part_number`, the dedup key) and its payload — and leaves it to be
/// signed again. A records part, a slice part and a refresh all renew;
/// bytes that do not decode do not.
#[test]
fn a_renewed_part_differs_only_in_its_expiry_and_signature() {
    let mut h = header(0, 3);
    h.hop_count = 2;
    let records = [EntryRecord::upsert(EntryKind::SERVICE, "s", b"{}")];
    let body = big_body(3_000);
    let big = EntryRecord::upsert(EntryKind::TOOL, "big", &body);
    let mut parts = vec![encode_records_part(&h, &records)
        .expect("encode")
        .with_signature(signature())];
    for packed in pack_records(0, &[big]).expect("pack").iter().take(1) {
        parts.push(
            packed
                .encode(&PartHeader {
                    part_number: 1,
                    ..h
                })
                .expect("encode")
                .with_signature(signature()),
        );
    }
    parts.push(
        encode_refresh_part(&header(0, 3))
            .expect("encode")
            .with_signature(signature()),
    );
    for bytes in &parts {
        let was = Part::decode(bytes).expect("decode");
        let renewed = renew_part(bytes, was.header.expiry + 600)
            .expect("renew")
            .with_signature(signature());
        let now = Part::decode(&renewed).expect("a renewed part decodes");
        assert_eq!(
            now.header,
            PartHeader {
                expiry: was.header.expiry + 600,
                ..was.header
            }
        );
        assert_eq!(now.payload, was.payload);
        assert_eq!(renewed.len(), bytes.len());
        let differing: Vec<usize> = (0..bytes.len())
            .filter(|&i| bytes[i] != renewed[i])
            .collect();
        assert!(
            differing.iter().all(|i| (53..57).contains(i)),
            "only the expiry changed, the signature restored: {differing:?}"
        );
        let unsigned = renew_part(bytes, was.header.expiry + 600).expect("renew");
        assert_ne!(
            unsigned.signing_message(),
            was.signing_message(),
            "the expiry is signed: the renewed part needs a new signature"
        );
    }
    assert_eq!(renew_part(&[0u8; 10], 1), Err(PartError::Truncated));
}

// ─────────────────────────── the signed bytes ───────────────────────────

/// A one-byte change in any signed field changes the signed bytes, and
/// changing `hop_count` does not. Field by field through the encoder
/// (format and flags have no encoder input, so they are flipped in
/// place), then byte by byte over a whole slice part.
#[test]
fn every_signed_field_is_in_the_signed_bytes_and_hop_count_is_not() {
    let body = big_body(2_100);
    let record = EntryRecord::upsert(EntryKind::TOOL, "t", &body);
    let packed = pack_records(0, &[record]).expect("pack");
    let PackedPart::Slice { framing, data } = &packed[1] else {
        panic!("a slice");
    };
    let h = header(1, packed.len() as u16);
    let base = encode_slice_part(&h, framing, data).expect("encode");
    let message = base.signing_message();
    assert!(message.starts_with(PART_SIGNING_DOMAIN));

    let header_variants: Vec<(&str, PartHeader)> = vec![
        (
            "entity",
            PartHeader {
                entity_id: [0xE2; 32],
                ..h
            },
        ),
        ("scope", PartHeader { scope: 1, ..h }),
        (
            "era",
            PartHeader {
                era: h.era + 1,
                ..h
            },
        ),
        ("revision", PartHeader { revision: 1, ..h }),
        (
            "part_number",
            PartHeader {
                part_number: 0,
                ..h
            },
        ),
        (
            "part_count",
            PartHeader {
                part_count: h.part_count + 1,
                ..h
            },
        ),
        (
            "expiry",
            PartHeader {
                expiry: h.expiry + 1,
                ..h
            },
        ),
    ];
    for (field, variant) in header_variants {
        let other = encode_slice_part(&variant, framing, data).expect(field);
        assert_ne!(other.signing_message(), message, "{field} is not signed");
    }
    // Slice framing: the entry key and the index are free to vary while
    // staying canonical; count and length are coupled to the data, so
    // a neighbour of the same shape stands in for them below.
    let framing_variants = [
        (
            "entry_key",
            SliceFraming {
                entry_key: EntryKey([9; 8]),
                ..*framing
            },
        ),
        (
            "slice_index",
            SliceFraming {
                slice_index: 0,
                ..*framing
            },
        ),
    ];
    for (field, variant) in framing_variants {
        let data = vec![0u8; variant.data_len()];
        let a = encode_slice_part(&h, &variant, &data).expect(field);
        let b = encode_slice_part(&h, framing, &vec![0u8; framing.data_len()]).expect("base");
        assert_ne!(
            a.signing_message(),
            b.signing_message(),
            "{field} is not signed"
        );
    }
    // Payload.
    let mut other_data = data.clone();
    other_data[0] ^= 1;
    let other = encode_slice_part(&h, framing, &other_data).expect("payload");
    assert_ne!(
        other.signing_message(),
        message,
        "the payload is not signed"
    );

    // hop_count is the one field outside.
    let hopped = encode_slice_part(&PartHeader { hop_count: 9, ..h }, framing, data).expect("hop");
    assert_eq!(
        hopped.signing_message(),
        message,
        "hop_count must not be signed"
    );

    // Byte by byte: every byte but the first and the signature is in the
    // signed region, at its own offset — format, flags, the whole slice
    // framing (count and length included) and the data among them.
    let bytes = base.with_signature(signature());
    let part = Part::decode(&bytes).expect("decode");
    let region = part.signed_region();
    assert_eq!(region.len(), bytes.len() - 1 - PART_SIGNATURE_SIZE);
    for at in 1..bytes.len() - PART_SIGNATURE_SIZE {
        let mut tampered = bytes.clone();
        tampered[at] ^= 0x01;
        assert_ne!(
            &tampered[1..tampered.len() - PART_SIGNATURE_SIZE],
            region,
            "byte {at} is outside the signed region"
        );
    }
    let mut hopped = bytes.clone();
    hopped[0] = 3;
    assert_eq!(
        Part::decode(&hopped).expect("decode").signing_message(),
        part.signing_message()
    );
}

// ─────────────────────────── refusals ───────────────────────────

#[test]
fn a_record_that_straddles_the_end_of_a_part_is_refused() {
    let h = header(0, 1);
    let good = encode_records_part(
        &h,
        &[
            EntryRecord::upsert(EntryKind::SERVICE, "a", b"{}"),
            EntryRecord::upsert(EntryKind::SERVICE, "b", br#"{"x":1}"#),
        ],
    )
    .expect("encode")
    .with_signature(signature());
    // Cut the last record's body short by moving the signature up one
    // byte: the second record now declares a body longer than what is
    // left of the payload.
    let mut short = good[..good.len() - PART_SIGNATURE_SIZE - 1].to_vec();
    short.extend_from_slice(&signature());
    assert_eq!(Part::decode(&short), Err(PartError::RecordStraddles));

    // A body length that points past the end.
    let mut long = good.clone();
    let body_len_at = PART_HEADER_SIZE + 3 + 1; // kind, rflags, id_len, "a"
    long[body_len_at] = 0xFF;
    assert_eq!(Part::decode(&long), Err(PartError::RecordStraddles));

    // A record header cut in the middle.
    let mut stub = good[..PART_HEADER_SIZE].to_vec();
    stub.extend_from_slice(&[EntryKind::SERVICE.0, 0]);
    stub.extend_from_slice(&signature());
    assert_eq!(Part::decode(&stub), Err(PartError::RecordStraddles));
}

#[test]
fn an_inconsistent_slice_is_refused() {
    let body = big_body(2_500);
    let record = EntryRecord::upsert(EntryKind::TOOL, "t", &body);
    let packed = pack_records(0, &[record]).expect("pack");
    let PackedPart::Slice { framing, data } = &packed[0] else {
        panic!("a slice");
    };
    let h = header(0, 3);
    let encode = |f: &SliceFraming, d: &[u8]| encode_slice_part(&h, f, d).map(|_| ());

    // slice_index ≥ slice_count.
    let f = SliceFraming {
        slice_index: 3,
        ..*framing
    };
    assert_eq!(encode(&f, data), Err(PartError::SliceIndexOutOfRange));
    // A count that is not the canonical one for entry_len.
    let f = SliceFraming {
        slice_count: 4,
        ..*framing
    };
    assert_eq!(encode(&f, data), Err(PartError::SliceFramingInconsistent));
    // entry_len that disagrees with the slice sizes: a full first slice
    // of an entry the framing says is shorter than one slice.
    let f = SliceFraming {
        entry_len: 600,
        slice_count: 1,
        ..*framing
    };
    assert_eq!(encode(&f, data), Err(PartError::SliceFramingInconsistent));
    // …or a middle slice one byte short.
    assert_eq!(
        encode(framing, &data[..data.len() - 1]),
        Err(PartError::SliceFramingInconsistent)
    );
    // The decoder refuses the same bytes the encoder does: flip the
    // index past the count in a well-formed part.
    let mut bytes = encode_slice_part(&h, framing, data)
        .expect("well formed")
        .with_signature(signature());
    let index_at = PART_HEADER_SIZE + 8;
    bytes[index_at] = 3;
    assert_eq!(Part::decode(&bytes), Err(PartError::SliceIndexOutOfRange));
    // A record small enough for one part is never sliced.
    let small = SliceFraming {
        entry_len: MAX_PART_PAYLOAD as u32,
        slice_count: 1,
        slice_index: 0,
        ..*framing
    };
    assert_eq!(
        encode(&small, &vec![0u8; MAX_PART_PAYLOAD.min(MAX_SLICE_DATA)]),
        Err(PartError::SliceFramingInconsistent)
    );
}

#[test]
fn header_level_refusals() {
    let h = header(0, 1);
    let rec = [EntryRecord::upsert(EntryKind::SERVICE, "s", b"{}")];
    let good = encode_records_part(&h, &rec)
        .expect("encode")
        .with_signature(signature());

    let mut bad = good.clone();
    bad[1] = 0x02;
    assert_eq!(Part::decode(&bad), Err(PartError::UnknownFormat(0x02)));
    let mut bad = good.clone();
    bad[2] = 0x04;
    assert_eq!(Part::decode(&bad), Err(PartError::UnknownFlags(0x04)));
    let mut bad = good.clone();
    bad[2] = FLAG_SLICE | FLAG_REFRESH;
    assert_eq!(Part::decode(&bad), Err(PartError::SliceAndRefresh));
    assert_eq!(
        encode_records_part(&header(1, 1), &rec).map(|_| ()),
        Err(PartError::PartNumberOutOfRange)
    );
    assert_eq!(
        encode_records_part(&header(0, 0), &rec).map(|_| ()),
        Err(PartError::PartNumberOutOfRange)
    );
    assert_eq!(
        encode_records_part(&h, &[]).map(|_| ()),
        Err(PartError::EmptyPayload)
    );
    assert_eq!(
        encode_refresh_part(&header(1, 2)).map(|_| ()),
        Err(PartError::PartNumberOutOfRange),
        "a refresh's part number is 0"
    );
    let mut refresh_with_payload = good.clone();
    refresh_with_payload[2] = FLAG_REFRESH;
    assert_eq!(
        Part::decode(&refresh_with_payload),
        Err(PartError::RefreshWithPayload)
    );
    assert_eq!(Part::decode(&good[..100]), Err(PartError::Truncated));
    assert_eq!(
        Part::decode(&vec![0u8; MAX_PART_BYTES + 1]),
        Err(PartError::PartTooLarge(MAX_PART_BYTES + 1))
    );
    // Too many records for one part.
    let body = vec![b'x'; 600];
    let two = [
        EntryRecord::upsert(EntryKind::META, "a", &body),
        EntryRecord::upsert(EntryKind::META, "b", &body),
    ];
    assert!(matches!(
        encode_records_part(&h, &two),
        Err(PartError::PartTooLarge(_))
    ));
}

#[test]
fn record_level_refusals() {
    let long_id = "i".repeat(MAX_ENTRY_ID_LEN + 1);
    assert_eq!(
        EntryRecord::upsert(EntryKind::META, &long_id, b"{}").to_bytes(),
        Err(PartError::IdTooLong)
    );
    assert_eq!(
        EntryRecord::upsert(EntryKind::META, "k", b"").to_bytes(),
        Err(PartError::EmptyBody)
    );
    let mut tomb = EntryRecord::tombstone(EntryKind::META, "k")
        .to_bytes()
        .expect("encode");
    // A tombstone that carries a body.
    let mut with_body = tomb.clone();
    let len_at = 3 + 1;
    with_body[len_at] = 2;
    with_body.extend_from_slice(b"{}");
    assert_eq!(
        EntryRecord::decode_exact(&with_body),
        Err(PartError::TombstoneWithBody)
    );
    // An unknown record flag.
    tomb[1] = 0x02;
    assert_eq!(
        EntryRecord::decode_exact(&tomb),
        Err(PartError::UnknownRecordFlags(0x02))
    );
    // A non-UTF-8 id.
    let mut bad_id = EntryRecord::upsert(EntryKind::META, "k", b"{}")
        .to_bytes()
        .expect("encode");
    bad_id[3] = 0xFF;
    assert_eq!(
        EntryRecord::decode_exact(&bad_id),
        Err(PartError::IdNotUtf8)
    );
    // Two records where exactly one is expected.
    let one = EntryRecord::upsert(EntryKind::META, "k", b"{}")
        .to_bytes()
        .expect("encode");
    let two = [one.clone(), one].concat();
    assert_eq!(
        EntryRecord::decode_exact(&two),
        Err(PartError::TrailingBytes)
    );
}

/// A `Want` with more than 16 ranges or more than 64 parts is refused,
/// at construction and on the wire.
#[test]
fn want_bounds_are_enforced() {
    let target = RevisionId {
        origin: 1,
        scope: 0,
        era: 2,
        revision: 0,
    };
    let seventeen: Vec<PartRange> = (0..17).map(|i| PartRange::single(i * 2)).collect();
    assert_eq!(
        Want::new(target, seventeen.clone()),
        Err(RepairError::TooManyRanges(17))
    );
    assert_eq!(
        Want::new(target, vec![PartRange::new(0, 64)]),
        Err(RepairError::TooManyParts(65))
    );
    assert!(Want::new(target, vec![PartRange::new(0, 63)]).is_ok());
    assert_eq!(
        Want::new(target, vec![PartRange::new(0, 40), PartRange::new(41, 65)]),
        Err(RepairError::TooManyParts(66))
    );
    assert_eq!(Want::new(target, vec![]), Err(RepairError::NoRanges));
    assert_eq!(
        Want::new(target, vec![PartRange::new(5, 4)]),
        Err(RepairError::InvertedRange)
    );
    assert_eq!(
        Want::new(target, vec![PartRange::new(5, 9), PartRange::new(9, 10)]),
        Err(RepairError::RangesOutOfOrder)
    );

    // On the wire: hand-build what `encode` would refuse to write.
    let mut wire = vec![REPAIR_TAG_WANT];
    wire.extend_from_slice(&[0u8; 22]);
    wire.push(17);
    for range in &seventeen {
        wire.extend_from_slice(&range.first.to_le_bytes());
        wire.extend_from_slice(&range.last.to_le_bytes());
    }
    assert_eq!(
        RepairMessage::decode(&wire),
        Err(RepairError::TooManyRanges(17))
    );
    let mut wire = vec![REPAIR_TAG_WANT];
    wire.extend_from_slice(&[0u8; 22]);
    wire.push(1);
    wire.extend_from_slice(&0u16.to_le_bytes());
    wire.extend_from_slice(&0xFFFFu16.to_le_bytes());
    assert_eq!(
        RepairMessage::decode(&wire),
        Err(RepairError::TooManyParts(65_536))
    );
    // Truncated, trailing, unknown.
    assert_eq!(
        RepairMessage::decode(&wire[..wire.len() - 1]),
        Err(RepairError::Truncated)
    );
    let mut trailing = wire.clone();
    trailing.push(0);
    assert_eq!(
        RepairMessage::decode(&trailing),
        Err(RepairError::TrailingBytes)
    );
    assert_eq!(
        RepairMessage::decode(&[0x03]),
        Err(RepairError::UnknownTag(3))
    );
    assert_eq!(RepairMessage::decode(&[]), Err(RepairError::Truncated));
}

#[test]
fn the_constants_are_the_plans() {
    assert_eq!(SUBPROTOCOL_CAPABILITY_PART, 0x0C05);
    assert_eq!(SUBPROTOCOL_CAPABILITY_REPAIR, 0x0C06);
    assert_eq!(MAX_PART_DATAGRAM, 1_232);
    assert_eq!(MAX_PART_BYTES, 1_144);
    assert_eq!(PART_HEADER_SIZE, 57);
    assert_eq!(PART_OVERHEAD, 121);
    assert_eq!(SLICE_PART_OVERHEAD, 137);
    assert_eq!(MAX_PART_PAYLOAD, 1_023);
    assert_eq!(MAX_SLICE_DATA, 1_007);
}

#[test]
fn the_entry_key_is_blake2s_over_the_domain_scope_kind_and_id() {
    use blake2::{Blake2s256, Digest};
    let mut h = Blake2s256::new();
    h.update(b"net.cap.entry.v1");
    h.update(3u16.to_le_bytes());
    h.update([EntryKind::TOOL.0]);
    h.update(b"search");
    let digest = h.finalize();
    assert_eq!(
        EntryKey::derive(3, EntryKind::TOOL, "search").0,
        digest[..8]
    );
    assert_ne!(
        EntryKey::derive(3, EntryKind::TOOL, "search"),
        EntryKey::derive(4, EntryKind::TOOL, "search"),
        "scope is in the key"
    );
    assert_ne!(
        EntryKey::derive(3, EntryKind::TOOL, "search"),
        EntryKey::derive(3, EntryKind::SERVICE, "search"),
        "kind is in the key"
    );
}

// ─────────────────────────── golden vectors ───────────────────────────

/// The `capability_part_*.json` vectors, carried in this package. They
/// are generated and signed by the core's `tests/cross_lang_wire.rs`
/// (which has the Ed25519 key this crate does not) and mirrored to
/// `tests/cross_lang_wire/` and the leaf. Read here with `include_str!`
/// rather than through `test_vectors`, so the suite CI runs
/// (`--features json`) replays them.
const VECTORS: [(&str, &str); 6] = [
    (
        "capability_part_single.json",
        include_str!("../test_vectors/capability_part_single.json"),
    ),
    (
        "capability_part_packed.json",
        include_str!("../test_vectors/capability_part_packed.json"),
    ),
    (
        "capability_part_slices.json",
        include_str!("../test_vectors/capability_part_slices.json"),
    ),
    (
        "capability_part_tombstone.json",
        include_str!("../test_vectors/capability_part_tombstone.json"),
    ),
    (
        "capability_part_refresh.json",
        include_str!("../test_vectors/capability_part_refresh.json"),
    ),
    (
        "capability_part_repair.json",
        include_str!("../test_vectors/capability_part_repair.json"),
    ),
];

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn hexs(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn num(v: &serde_json::Value, key: &str) -> u64 {
    v[key]
        .as_u64()
        .unwrap_or_else(|| panic!("fixture field {key}"))
}

fn text<'v>(v: &'v serde_json::Value, key: &str) -> &'v str {
    v[key]
        .as_str()
        .unwrap_or_else(|| panic!("fixture field {key}"))
}

fn target(v: &serde_json::Value) -> RevisionId {
    RevisionId {
        origin: text(v, "origin").parse().expect("origin"),
        scope: num(v, "scope") as u16,
        era: num(v, "era"),
        revision: num(v, "revision") as u32,
    }
}

/// Every part vector decodes to exactly the fields it names, re-encodes
/// from those fields alone to the same bytes, and names the signing
/// message this codec builds; the slices reassemble to the record whose
/// key they carry; the repair messages encode and decode both ways.
#[test]
fn the_capability_part_vectors_decode_and_re_encode_byte_for_byte() {
    let mut parts_checked = 0;
    for (name, source) in VECTORS {
        let doc: serde_json::Value = serde_json::from_str(source).expect(name);
        if let Some(parts) = doc["parts"].as_array() {
            let mut entity_id = [0u8; 32];
            entity_id.copy_from_slice(&unhex(text(&doc["signing_key"], "entity_id_hex")));
            let mut reassembled = Vec::new();
            for described in parts {
                let bytes = unhex(text(described, "hex"));
                let part = Part::decode(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
                let h = &described["header"];
                let header = PartHeader {
                    hop_count: num(h, "hop_count") as u8,
                    entity_id,
                    scope: num(h, "scope") as u16,
                    era: num(h, "era"),
                    revision: num(h, "revision") as u32,
                    part_number: num(h, "part_number") as u16,
                    part_count: num(h, "part_count") as u16,
                    expiry: num(h, "expiry") as u32,
                };
                assert_eq!(part.header, header, "{name}: header");
                assert_eq!(u64::from(part.flags()), num(h, "flags"), "{name}: flags");
                assert_eq!(
                    hexs(&part.signing_message()),
                    text(described, "signing_message_hex"),
                    "{name}: signing message"
                );
                let mut signature = [0u8; PART_SIGNATURE_SIZE];
                signature.copy_from_slice(&unhex(text(described, "signature_hex")));
                assert_eq!(part.signature(), signature, "{name}: signature");

                let owned: Vec<(EntryKind, String, Option<Vec<u8>>, String)> = described["records"]
                    .as_array()
                    .map(|records| {
                        records
                            .iter()
                            .map(|r| {
                                let kind = EntryKind(num(r, "kind_code") as u8);
                                assert_eq!(kind.name(), Some(text(r, "kind")), "{name}: kind");
                                let body = r["body"].as_str().map(|b| b.as_bytes().to_vec());
                                assert_eq!(
                                    body.is_none(),
                                    r["tombstone"].as_bool().expect("tombstone"),
                                    "{name}: a tombstone has no body"
                                );
                                (
                                    kind,
                                    text(r, "id").to_string(),
                                    body,
                                    text(r, "entry_key_hex").to_string(),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let records: Vec<EntryRecord<'_>> = owned
                    .iter()
                    .map(|(kind, id, body, key)| {
                        let record = EntryRecord {
                            kind: *kind,
                            id,
                            body: body.as_deref(),
                        };
                        assert_eq!(hexs(&record.entry_key(header.scope).0), *key, "{name}: key");
                        record
                    })
                    .collect();

                let unsigned = if !records.is_empty() {
                    assert_eq!(part.payload, PartPayload::Records(records.clone()));
                    encode_records_part(&header, &records)
                } else if described["slice"].is_object() {
                    let s = &described["slice"];
                    let mut key = [0u8; 8];
                    key.copy_from_slice(&unhex(text(s, "entry_key_hex")));
                    let framing = SliceFraming {
                        entry_key: EntryKey(key),
                        slice_index: num(s, "slice_index") as u16,
                        slice_count: num(s, "slice_count") as u16,
                        entry_len: num(s, "entry_len") as u32,
                    };
                    let data = unhex(text(s, "data_hex"));
                    assert_eq!(
                        part.payload,
                        PartPayload::Slice {
                            framing,
                            data: &data
                        }
                    );
                    reassembled.extend_from_slice(&data);
                    encode_slice_part(&header, &framing, &data)
                } else {
                    assert!(part.is_refresh(), "{name}: neither records nor a slice");
                    assert_eq!(bytes.len(), PART_OVERHEAD);
                    encode_refresh_part(&header)
                };
                assert_eq!(
                    unsigned.expect(name).with_signature(signature),
                    bytes,
                    "{name}: re-encoding from the fields"
                );
                // hop_count is outside the signed bytes.
                let mut hopped = bytes.clone();
                set_part_hop_count(&mut hopped, header.hop_count.wrapping_add(1));
                assert_eq!(
                    Part::decode(&hopped).expect("decode").signing_message(),
                    part.signing_message()
                );
                parts_checked += 1;
            }
            if let Some(record_hex) = doc["record_hex"].as_str() {
                assert_eq!(hexs(&reassembled), record_hex, "{name}: reassembly");
                let record = EntryRecord::decode_exact(&reassembled).expect("one record");
                assert_eq!(record.encoded_len() as u64, num(&doc, "entry_len"));
                assert_eq!(
                    hexs(&record.entry_key(0).0),
                    text(&doc, "entry_key_hex"),
                    "{name}: the record hashes to the slices' key"
                );
            }
        }
        if doc["want"].is_object() {
            let w = &doc["want"];
            let ranges = w["ranges"]
                .as_array()
                .expect("ranges")
                .iter()
                .map(|r| {
                    PartRange::new(
                        r[0].as_u64().expect("first") as u16,
                        r[1].as_u64().expect("last") as u16,
                    )
                })
                .collect();
            let want = RepairMessage::Want(Want::new(target(&w["target"]), ranges).expect("want"));
            let bytes = unhex(text(w, "hex"));
            assert_eq!(want.encode().expect("encode"), bytes, "{name}: Want");
            assert_eq!(RepairMessage::decode(&bytes).expect("decode"), want);

            let n = &doc["not_held"];
            let not_held = RepairMessage::NotHeld(NotHeld {
                target: target(&n["target"]),
                held_era: num(n, "held_era"),
                held_revision: num(n, "held_revision") as u32,
            });
            let bytes = unhex(text(n, "hex"));
            assert_eq!(not_held.encode().expect("encode"), bytes, "{name}: NotHeld");
            assert_eq!(RepairMessage::decode(&bytes).expect("decode"), not_held);
        }
    }
    assert_eq!(
        parts_checked, 7,
        "single, packed, three slices, tombstone, refresh"
    );
}
