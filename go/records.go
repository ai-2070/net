package net

// Decoding the event records of the C functions whose names end in `_bytes`
// (net_cortex.h and net.h describe the layouts). Each payload is copied once,
// out of the C buffer, into memory of its own: keeping one event of a large
// batch does not keep the batch.
//
// Plain Go (no `import "C"`), so the tests can reach it.

import (
	"encoding/binary"
	"errors"
	"fmt"
)

var errShortRecord = errors.New("event record cut short")

// recordReader takes fields off the front of a buffer. A field the buffer
// does not hold sets err, and everything after it reads as empty.
type recordReader struct {
	buf []byte
	err error
}

func (r *recordReader) next(n uint64) []byte {
	if r.err != nil || n > uint64(len(r.buf)) {
		if r.err == nil {
			r.err = fmt.Errorf("%w: %d bytes wanted, %d left", errShortRecord, n, len(r.buf))
		}
		r.buf = nil
		return nil
	}
	field := r.buf[:n]
	r.buf = r.buf[n:]
	return field
}

func (r *recordReader) copied(n uint64) []byte {
	field := r.next(n)
	out := make([]byte, len(field))
	copy(out, field)
	return out
}

func decodeRedexRecords(buf []byte) ([]RedexEvent, error) {
	events := []RedexEvent{}
	r := recordReader{buf: buf}
	for len(r.buf) > 0 {
		head := r.next(24)
		if r.err != nil {
			break
		}
		events = append(events, RedexEvent{
			Seq:      binary.LittleEndian.Uint64(head),
			Checksum: binary.LittleEndian.Uint32(head[8:]),
			IsInline: binary.LittleEndian.Uint32(head[12:])&1 != 0,
			Payload:  r.copied(binary.LittleEndian.Uint64(head[16:])),
		})
	}
	if r.err != nil {
		return nil, r.err
	}
	return events, nil
}

func decodeShardRecords(buf []byte) ([]RecvdEvent, error) {
	events := []RecvdEvent{}
	r := recordReader{buf: buf}
	for len(r.buf) > 0 {
		head := r.next(16)
		if r.err != nil {
			break
		}
		idLen := uint64(binary.LittleEndian.Uint16(head[10:]))
		payloadLen := uint64(binary.LittleEndian.Uint32(head[12:]))
		events = append(events, RecvdEvent{
			InsertionTs: binary.LittleEndian.Uint64(head),
			ShardID:     binary.LittleEndian.Uint16(head[8:]),
			ID:          string(r.next(idLen)),
			Payload:     r.copied(payloadLen),
		})
	}
	if r.err != nil {
		return nil, r.err
	}
	return events, nil
}
