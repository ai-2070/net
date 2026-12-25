package net

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWaitGateRefusesPastItsLimitAndOnlyThen(t *testing.T) {
	gate := newWaitGate(2)
	for i := 0; i < 2; i++ {
		if err := gate.enter(); err != nil {
			t.Fatalf("enter %d: %v", i, err)
		}
	}
	for i := 0; i < 3; i++ {
		if err := gate.enter(); !errors.Is(err, ErrTooManyWaiting) {
			t.Fatalf("enter past the limit: %v", err)
		}
	}
	// A refused enter takes no place.
	gate.leave()
	if err := gate.enter(); err != nil {
		t.Fatalf("enter after a leave: %v", err)
	}
	if old := gate.setLimit(-1, 7); old != 2 {
		t.Fatalf("previous limit = %d, want 2", old)
	}
	if err := gate.enter(); err != nil {
		t.Fatalf("enter without a limit: %v", err)
	}
	gate.setLimit(0, 7)
	if got := gate.limit.Load(); got != 7 {
		t.Fatalf("zero must restore the default, got %d", got)
	}
}

func TestSetWaitLimitsReturnsThePreviousLimits(t *testing.T) {
	old := SetWaitLimits(WaitLimits{Calls: 5, Streams: -1})
	defer SetWaitLimits(old)
	if want := (WaitLimits{Calls: DefaultWaitingCalls, Streams: DefaultWaitingStreams}); old != want {
		t.Fatalf("limits at start = %+v, want the defaults %+v", old, want)
	}
	if got := SetWaitLimits(WaitLimits{}); got != (WaitLimits{Calls: 5, Streams: -1}) {
		t.Fatalf("previous limits = %+v", got)
	}
}

// Failure-mode audit issue 133: every waiting call and stream read holds an
// OS thread, and Go ends the process past 10,000 of them. Past the limit an
// operation fails, idle streams do not use up the places calls need, and
// what was refused works once a place is free.
func TestWaitLimitsRefuseCallsAndStreamReadsSeparately(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)
	release := make(chan struct{})
	slow, err := TypedServe(rpcB, "limits.slow", func(v int) (int, error) {
		<-release
		return v, nil
	})
	if err != nil {
		t.Fatalf("TypedServe: %v", err)
	}
	defer slow.Close()
	ticks, err := TypedServeStreaming[int, int](rpcB, "limits.ticks",
		func(v int, sink *TypedResponseSink[int]) error {
			<-release
			return sink.Send(v)
		})
	if err != nil {
		t.Fatalf("TypedServeStreaming: %v", err)
	}
	defer ticks.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	open := func(v int) *TypedRpcStream[int] {
		stream, err := TypedCallStreaming[int, int](ctx, rpcA, b.NodeID(), "limits.ticks", v, StreamOptions{})
		if err != nil {
			t.Fatalf("TypedCallStreaming: %v", err)
		}
		t.Cleanup(stream.Close)
		return stream
	}
	first, second := open(1), open(2)
	type answer struct {
		value int
		err   error
	}
	recv := func(s *TypedRpcStream[int]) answer {
		v, _, err := s.Recv()
		return answer{v, err}
	}
	call := func(v int) answer {
		got, err := TypedCall[int, int](ctx, rpcA, b.NodeID(), "limits.slow", v)
		return answer{got, err}
	}
	waitFor := func(gate *waitGate, n int64) {
		pollUntil(t, 10*time.Second, "a waiting operation", nil, func() (bool, string) {
			return gate.waiting.Load() == n, ""
		})
	}

	defer SetWaitLimits(SetWaitLimits(WaitLimits{Calls: 1, Streams: 1}))
	reading := make(chan answer, 1)
	go func() { reading <- recv(first) }()
	waitFor(waitingStreams, 1)
	if got := recv(second); !errors.Is(got.err, ErrTooManyWaiting) {
		t.Fatalf("a read past the limit: %+v", got)
	}

	// The idle stream does not take the place of a call.
	calling := make(chan answer, 1)
	go func() { calling <- call(3) }()
	waitFor(waitingCalls, 1)
	if got := call(4); !errors.Is(got.err, ErrTooManyWaiting) {
		t.Fatalf("a call past the limit: %+v", got)
	}

	close(release)
	if got := <-reading; got != (answer{1, nil}) {
		t.Fatalf("the first read: %+v", got)
	}
	if got := <-calling; got != (answer{3, nil}) {
		t.Fatalf("the first call: %+v", got)
	}
	// The refused read left its stream usable.
	if got := recv(second); got != (answer{2, nil}) {
		t.Fatalf("the refused read, tried again: %+v", got)
	}
	if calls, streams := waitingCalls.waiting.Load(), waitingStreams.waiting.Load(); calls != 0 || streams != 0 {
		t.Fatalf("places still taken: %d calls, %d streams", calls, streams)
	}
}

func TestATailHoldsAPlaceUntilItEnds(t *testing.T) {
	redex := NewRedex("")
	defer redex.Free()
	file, err := redex.OpenFile("limits/tail", nil)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer file.Close()
	defer SetWaitLimits(SetWaitLimits(WaitLimits{Streams: 1}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events, _, err := file.Tail(ctx, 0)
	if err != nil {
		t.Fatalf("Tail: %v", err)
	}
	if _, _, err := file.Tail(ctx, 0); !errors.Is(err, ErrTooManyWaiting) {
		t.Fatalf("a second Tail: %v", err)
	}
	cancel()
	for range events {
	}
	pollUntil(t, 5*time.Second, "the place", nil, func() (bool, string) {
		return waitingStreams.waiting.Load() == 0, ""
	})
	again, stop := context.WithCancel(context.Background())
	defer stop()
	if _, _, err := file.Tail(again, 0); err != nil {
		t.Fatalf("Tail after the first ended: %v", err)
	}
}
