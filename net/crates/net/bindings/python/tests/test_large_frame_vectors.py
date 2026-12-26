# SPDX-License-Identifier: MIT OR Apache-2.0
"""Independent byte-layout check, not native-mesh interoperability."""
import json
import struct
from pathlib import Path


def test_shared_large_frame_layout():
    fixture = json.loads((Path(__file__).resolve().parents[3] / "tests" /
                          "cross_lang_nrpc" / "golden_vectors_large_frame.json").read_text())
    assert fixture["fragment_dispatch"] == 0x17
    prefix = bytes.fromhex(fixture["frame_prefix_hex"])
    assert len(prefix) == 32
    assert fixture["max_slice_bytes"] == fixture["max_packet_event_bytes"] - 32 - 13
    body = bytes([fixture["body_byte"]]) * fixture["body_length"]
    payload = bytes.fromhex(fixture["payload_prefix_hex"]) + body
    # Status, header count, body length: an ordinary RESPONSE payload.
    assert struct.unpack("<HBI", payload[:7]) == (0, 0, len(body))
    assert len(payload) == fixture["payload_bytes"]
    size = fixture["max_slice_bytes"]
    assert len(fixture["fragments"]) == (len(payload) + size - 1) // size
    assembled = bytearray()
    for index, fragment in enumerate(fixture["fragments"]):
        assert fragment["offset"] == index * size
        header = struct.pack("<BIII", prefix[0], fixture["item"], len(payload), index * size)
        assert header.hex() == fragment["header_hex"]
        piece = payload[index * size:(index + 1) * size]
        assert len(piece) == fragment["slice_bytes"]
        assembled.extend(piece)
    assert assembled == payload
