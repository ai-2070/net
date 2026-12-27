package net

import (
	"errors"
	"sync/atomic"
)

// A goroutine that waits in native code holds an operating system thread
// for as long as it waits, and the Go runtime ends the process when it
// needs more than 10,000 of them (debug.SetMaxThreads). The defaults leave
// a fifth of those for everything else.
const (
	// DefaultWaitingCalls is the default WaitLimits.Calls.
	DefaultWaitingCalls = 4000
	// DefaultWaitingStreams is the default WaitLimits.Streams.
	DefaultWaitingStreams = 4000
)

// ErrTooManyWaiting is returned by an operation that would have to wait
// while as many as SetWaitLimits allows already do. Nothing was sent and
// nothing was read: the stream or watch it was called on is unchanged, and
// the operation can be tried again once others have finished.
var ErrTooManyWaiting = errors.New("net: too many calls or stream reads waiting at once (see SetWaitLimits)")

// WaitLimits is how many goroutines may wait in native code at once, over
// the whole process. Each one holds an operating system thread, and Go ends
// a process that needs more than 10,000 of them.
type WaitLimits struct {
	// Calls covers what waits for a call to proceed: Call, CallService and
	// their typed, protected and sensed forms, opening a streaming call,
	// Send and Finish on one, and ClaimIslandExclusive.
	Calls int
	// Streams covers what waits for something to arrive, which an idle
	// stream does indefinitely: Recv on a streaming call, a StreamInbox or a
	// StreamTerminals, SensingWatch.Changed, and every open Tail,
	// SnapshotAndWatch and WatchTools.
	Streams int
}

// SetWaitLimits replaces the process-wide limits and returns the previous
// ones. Past a limit, operations fail with ErrTooManyWaiting. A field that
// is zero sets its default (DefaultWaitingCalls, DefaultWaitingStreams) and
// a negative one removes the limit. To wait on more than the defaults allow,
// raise the runtime's own limit as well, with debug.SetMaxThreads.
//
// Handlers served by this process and other operations that block (blob
// transfers, WaitForSeq, mesh sends) are not counted.
func SetWaitLimits(limits WaitLimits) WaitLimits {
	return WaitLimits{
		Calls:   int(waitingCalls.setLimit(limits.Calls, DefaultWaitingCalls)),
		Streams: int(waitingStreams.setLimit(limits.Streams, DefaultWaitingStreams)),
	}
}

var (
	waitingCalls   = newWaitGate(DefaultWaitingCalls)
	waitingStreams = newWaitGate(DefaultWaitingStreams)
)

// waitGate counts the goroutines waiting in native code against a limit.
type waitGate struct {
	limit   atomic.Int64 // negative: none
	waiting atomic.Int64
}

func newWaitGate(limit int64) *waitGate {
	g := &waitGate{}
	g.limit.Store(limit)
	return g
}

func (g *waitGate) setLimit(limit int, def int64) int64 {
	if limit == 0 {
		return g.limit.Swap(def)
	}
	return g.limit.Swap(int64(limit))
}

// enter takes a place, or returns ErrTooManyWaiting. Every successful enter
// is paired with one leave.
func (g *waitGate) enter() error {
	waiting := g.waiting.Add(1)
	if limit := g.limit.Load(); limit >= 0 && waiting > limit {
		g.waiting.Add(-1)
		return ErrTooManyWaiting
	}
	return nil
}

func (g *waitGate) leave() { g.waiting.Add(-1) }
