package net

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"
)

func redexRecord(seq uint64, checksum, flags uint32, payload []byte) []byte {
	var b []byte
	b = binary.LittleEndian.AppendUint64(b, seq)
	b = binary.LittleEndian.AppendUint32(b, checksum)
	b = binary.LittleEndian.AppendUint32(b, flags)
	b = binary.LittleEndian.AppendUint64(b, uint64(len(payload)))
	return append(b, payload...)
}

func TestDecodeRedexRecords(t *testing.T) {
	big := bytes.Repeat([]byte{0, 255, 7}, 30_000)
	first := redexRecord(1<<63+5, 0xDEADBEEF, 1, []byte("inline"))
	buf := append(append(append([]byte{}, first...), redexRecord(9, 0, 0, nil)...), redexRecord(10, 3, 0, big)...)
	events, err := decodeRedexRecords(buf)
	if err != nil || len(events) != 3 {
		t.Fatalf("got %d events, %v", len(events), err)
	}
	if e := events[0]; e.Seq != 1<<63+5 || e.Checksum != 0xDEADBEEF || !e.IsInline || string(e.Payload) != "inline" {
		t.Fatalf("first: %+v", e)
	}
	if e := events[1]; e.Payload == nil || len(e.Payload) != 0 || e.IsInline {
		t.Fatalf("an empty payload is empty, not nil: %+v", e)
	}
	// The events outlive the C buffer they were read from.
	clear(buf)
	if string(events[0].Payload) != "inline" || !bytes.Equal(events[2].Payload, big) {
		t.Fatal("a payload shares the buffer")
	}
	for cut := 1; cut < len(first); cut++ {
		if _, err := decodeRedexRecords(redexRecord(1, 2, 1, []byte("inline"))[:cut]); !errors.Is(err, errShortRecord) {
			t.Fatalf("cut at %d: %v", cut, err)
		}
	}
	if events, err := decodeRedexRecords(nil); err != nil || events == nil || len(events) != 0 {
		t.Fatalf("no records: %v, %v", events, err)
	}
	// A length no buffer could hold must not be allocated.
	huge := redexRecord(1, 2, 0, nil)
	binary.LittleEndian.PutUint64(huge[16:], 1<<63)
	if _, err := decodeRedexRecords(huge); !errors.Is(err, errShortRecord) {
		t.Fatalf("huge length: %v", err)
	}
}

func TestDecodeShardRecords(t *testing.T) {
	// The bytes pinned by shard_records_have_the_documented_layout in
	// net/crates/net/src/ffi/mesh.rs.
	buf := []byte{8, 7, 6, 5, 4, 3, 2, 1, 0x0B, 0x0A, 4, 0, 4, 0, 0, 0}
	buf = append(buf, "12:0\x00\xffab"...)
	buf = append(buf, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0)
	events, err := decodeShardRecords(buf)
	if err != nil || len(events) != 2 {
		t.Fatalf("got %d events, %v", len(events), err)
	}
	e := events[0]
	if e.InsertionTs != 0x0102030405060708 || e.ShardID != 0x0A0B || e.ID != "12:0" || string(e.Payload) != "\x00\xffab" {
		t.Fatalf("first: %+v", e)
	}
	if e := events[1]; e.InsertionTs != 1 || e.ShardID != 2 || e.ID != "" || e.Payload == nil {
		t.Fatalf("second: %+v", e)
	}
	for cut := 1; cut < 24; cut++ {
		if _, err := decodeShardRecords(buf[:cut]); !errors.Is(err, errShortRecord) {
			t.Fatalf("cut at %d: %v", cut, err)
		}
	}
}

func BenchmarkRedexRecords(b *testing.B) {
	type wireEvent struct {
		Seq        uint64 `json:"seq"`
		PayloadHex string `json:"payload_hex"`
		Checksum   uint32 `json:"checksum"`
		IsInline   bool   `json:"is_inline"`
	}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 64)
	var buf []byte
	var wire []wireEvent
	for i := uint64(0); i < 100; i++ {
		buf = append(buf, redexRecord(i, 1, 0, payload)...)
		wire = append(wire, wireEvent{Seq: i, PayloadHex: hex.EncodeToString(payload), Checksum: 1})
	}
	text, err := json.Marshal(wire)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("bytes", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := decodeRedexRecords(buf); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var got []wireEvent
			if err := json.Unmarshal(text, &got); err != nil {
				b.Fatal(err)
			}
			for _, e := range got {
				if _, err := hex.DecodeString(e.PayloadHex); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
