// SPDX-License-Identifier: MIT OR Apache-2.0
// Independent byte-layout check, not native-mesh interoperability.
package net

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

func TestLargeFrameWireVector(t *testing.T) {
	data, err := os.ReadFile("../net/crates/net/tests/cross_lang_nrpc/golden_vectors_large_frame.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Dispatch      int    `json:"fragment_dispatch"`
		Packet        int    `json:"max_packet_event_bytes"`
		Slice         int    `json:"max_slice_bytes"`
		FramePrefix   string `json:"frame_prefix_hex"`
		Item          uint32 `json:"item"`
		PayloadPrefix string `json:"payload_prefix_hex"`
		Byte          byte   `json:"body_byte"`
		Length        int    `json:"body_length"`
		Payload       int    `json:"payload_bytes"`
		Fragments     []struct {
			Offset int    `json:"offset"`
			Header string `json:"header_hex"`
			Length int    `json:"slice_bytes"`
		} `json:"fragments"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	prefix, err := hex.DecodeString(fixture.FramePrefix)
	if err != nil {
		t.Fatal(err)
	}
	if fixture.Dispatch != 0x17 || len(prefix) != 32 || fixture.Slice != fixture.Packet-32-13 {
		t.Fatal("frame constants mismatch")
	}
	payload, err := hex.DecodeString(fixture.PayloadPrefix)
	if err != nil {
		t.Fatal(err)
	}
	// Status, header count, body length: an ordinary RESPONSE payload.
	if len(payload) != 7 || payload[0] != 0 || payload[1] != 0 || payload[2] != 0 ||
		binary.LittleEndian.Uint32(payload[3:]) != uint32(fixture.Length) {
		t.Fatal("payload prefix mismatch")
	}
	payload = append(payload, bytes.Repeat([]byte{fixture.Byte}, fixture.Length)...)
	if len(payload) != fixture.Payload || len(fixture.Fragments) != (len(payload)+fixture.Slice-1)/fixture.Slice {
		t.Fatal("payload length mismatch")
	}
	var assembled []byte
	for i, fragment := range fixture.Fragments {
		start := i * fixture.Slice
		slice := payload[start:min(start+fixture.Slice, len(payload))]
		header := []byte{prefix[0]}
		header = binary.LittleEndian.AppendUint32(header, fixture.Item)
		header = binary.LittleEndian.AppendUint32(header, uint32(len(payload)))
		header = binary.LittleEndian.AppendUint32(header, uint32(start))
		if fragment.Offset != start || fragment.Header != hex.EncodeToString(header) || fragment.Length != len(slice) {
			t.Fatalf("fragment %d mismatch", i)
		}
		assembled = append(assembled, slice...)
	}
	if !bytes.Equal(assembled, payload) {
		t.Fatal("slices do not tile the payload in order")
	}
}
