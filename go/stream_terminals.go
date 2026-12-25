// Stream terminals — being told when a stream ends for good.
//
// A send half that failed shows otherwise only as the refusal of the next
// Send, and a receive half that was abandoned not at all. Pull-based like
// StreamInbox: no Go callback runs on the mesh's timer.

package net

/*
#include "net.h"
*/
import "C"

import (
	"runtime"
	"sync"
	"time"
)

// StreamTerminalCause says which half of a stream ended, and why.
type StreamTerminalCause int

const (
	// StreamEnded is a cause that this version of the binding does not know.
	StreamEnded StreamTerminalCause = 0
	// StreamSendFailed: resends ran out, or the stream was closed with
	// reliable data unacknowledged. Sends and reopens are refused on this
	// session.
	StreamSendFailed StreamTerminalCause = C.NET_STREAM_SEND_FAILED
	// StreamReceiveAbandoned: a reliable message that this side had
	// acknowledged was given up. No more data is taken until the peer resets
	// its send half.
	StreamReceiveAbandoned StreamTerminalCause = C.NET_STREAM_RECEIVE_ABANDONED
)

func (c StreamTerminalCause) String() string {
	switch c {
	case StreamSendFailed:
		return "send_failed"
	case StreamReceiveAbandoned:
		return "receive_abandoned"
	default:
		return "ended"
	}
}

// StreamTerminal is the end of a stream with one peer.
type StreamTerminal struct {
	PeerNodeID uint64
	StreamID   uint64
	Cause      StreamTerminalCause
}

// StreamTerminals reports the ends of one stream id, with any peer: each
// once per session and cause.
type StreamTerminals struct {
	mu       sync.RWMutex
	handle   *C.net_mesh_stream_terminals_t
	streamID uint64
}

// OpenStreamTerminals starts watching streamID. One watcher per stream id per
// node: a second returns ErrStreamOccupied.
func (m *MeshNode) OpenStreamTerminals(streamID uint64) (*StreamTerminals, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.handle == nil {
		return nil, ErrShuttingDown
	}
	var handle *C.net_mesh_stream_terminals_t
	code := C.net_mesh_open_stream_terminals(m.handle, C.uint64_t(streamID), &handle)
	if err := meshErrorFromCode(code); err != nil {
		return nil, err
	}
	terminals := &StreamTerminals{handle: handle, streamID: streamID}
	runtime.SetFinalizer(terminals, (*StreamTerminals).Close)
	return terminals, nil
}

// StreamID is the stream this watches.
func (s *StreamTerminals) StreamID() uint64 { return s.streamID }

// Recv returns the next end, waiting up to timeout. It returns (nil, nil) on
// timeout and once closed — Close wakes a waiting Recv at once.
func (s *StreamTerminals) Recv(timeout time.Duration) (*StreamTerminal, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.handle == nil {
		return nil, nil
	}
	ms := min(max(timeout.Milliseconds(), 0), int64(^uint32(0)))
	var (
		peer  C.uint64_t
		cause C.int
	)
	if ms > 0 {
		if err := waitingStreams.enter(); err != nil {
			return nil, err
		}
		defer waitingStreams.leave()
	}
	code := C.net_mesh_stream_terminals_recv(s.handle, C.uint32_t(ms), &peer, &cause)
	if code == 0 {
		return nil, nil
	}
	if code < 0 {
		return nil, meshErrorFromCode(code)
	}
	return &StreamTerminal{
		PeerNodeID: uint64(peer),
		StreamID:   s.streamID,
		Cause:      StreamTerminalCause(cause),
	}, nil
}

// Close stops watching and releases the handle. Idempotent.
func (s *StreamTerminals) Close() {
	// Wake any Recv first, under the read lock it also holds.
	s.mu.RLock()
	if s.handle != nil {
		C.net_mesh_stream_terminals_close(s.handle)
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handle != nil {
		C.net_mesh_stream_terminals_free(s.handle)
		s.handle = nil
		runtime.SetFinalizer(s, nil)
	}
}
