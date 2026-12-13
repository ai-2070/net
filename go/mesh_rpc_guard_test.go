package net

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Regression tests for streamHandleGuard — the quiesce primitive that
// lets streaming Close/Finish/Split/ctx-watcher request teardown
// without holding a lock across a blocking cgo call (and without ever
// freeing while an op is in flight). Pure-Go; no cgo.

func TestStreamHandleGuard_FreesOnceWhenIdle(t *testing.T) {
	var freed atomic.Int32
	g := newStreamHandleGuard(func() { freed.Add(1) })

	g.requestFree()
	if got := freed.Load(); got != 1 {
		t.Fatalf("idle requestFree: free ran %d times, want 1", got)
	}
	// Idempotent: a second requestFree (e.g. the ctx watcher after an
	// explicit Close) must not double-free.
	g.requestFree()
	if got := freed.Load(); got != 1 {
		t.Fatalf("double requestFree: free ran %d times, want 1", got)
	}
	// New ops must be refused once teardown has been requested.
	if g.enter() {
		t.Fatal("enter() returned true after teardown was requested")
	}
}

func TestStreamHandleGuard_FreesAfterInflightLeaves(t *testing.T) {
	var freed atomic.Int32
	g := newStreamHandleGuard(func() { freed.Add(1) })

	if !g.enter() {
		t.Fatal("first enter() failed on a fresh guard")
	}
	// Teardown requested while an op is in flight: must NOT free yet.
	g.requestFree()
	if got := freed.Load(); got != 0 {
		t.Fatalf("requestFree with an op in flight freed %d times, want 0", got)
	}
	// And no new op may start.
	if g.enter() {
		t.Fatal("enter() succeeded after teardown was requested")
	}
	// The last op leaving runs the free exactly once.
	g.leave()
	if got := freed.Load(); got != 1 {
		t.Fatalf("after the last op left: free ran %d times, want 1", got)
	}
}

// The core safety property: free runs exactly once, and never while any
// op is still in flight, under heavy concurrency between ops and several
// teardown requesters.
func TestStreamHandleGuard_ConcurrentSingleFreeAfterDrain(t *testing.T) {
	var freed atomic.Int32
	var inUse atomic.Int32
	var freedWhileInUse atomic.Int32
	g := newStreamHandleGuard(func() {
		if inUse.Load() != 0 {
			freedWhileInUse.Add(1)
		}
		freed.Add(1)
	})

	const ops = 256
	var wg sync.WaitGroup
	for i := 0; i < ops; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if g.enter() {
				inUse.Add(1)
				inUse.Add(-1)
				g.leave()
			}
		}()
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.requestFree()
		}()
	}
	wg.Wait()

	// Ensure teardown has been requested at least once and settled.
	g.requestFree()
	if got := freed.Load(); got != 1 {
		t.Fatalf("free ran %d times under concurrency, want exactly 1", got)
	}
	if got := freedWhileInUse.Load(); got != 0 {
		t.Fatalf("free ran while %d ops were in flight, want 0 (use-after-free risk)", got)
	}
}

// Code review on PR #1585: RpcStream.Recv used to decide "the caller's ctx
// tore this down" from ctx.Err() at Recv time, so a ctx cancelled AFTER an
// explicit Close or a clean end rewrote ErrStreamDone into
// context.Canceled. The guard now records the cause when teardown happens;
// these pin who wins.
func TestStreamHandleGuard_TeardownCauseIsRecordedOnce(t *testing.T) {
	cases := []struct {
		name   string
		events func(g *streamHandleGuard)
		byCtx  bool
	}{
		{"ctx teardown", func(g *streamHandleGuard) { g.requestFreeByCtx() }, true},
		{"close then ctx", func(g *streamHandleGuard) { g.requestFree(); g.requestFreeByCtx() }, false},
		{"ctx then close", func(g *streamHandleGuard) { g.requestFreeByCtx(); g.requestFree() }, true},
		{"split then ctx", func(g *streamHandleGuard) { g.requestFreeQuiet(); g.requestFreeByCtx() }, false},
		{"clean end then ctx", func(g *streamHandleGuard) { g.markEnded(); g.requestFreeByCtx() }, false},
		// The terminal frame arrived: the stream was delivered in full,
		// whatever teardown raced it.
		{"ctx then clean end", func(g *streamHandleGuard) { g.requestFreeByCtx(); g.markEnded() }, false},
		{"mid-stream error then ctx", func(g *streamHandleGuard) { g.markFailed(); g.requestFreeByCtx() }, false},
		// The error is the cancellation the ctx teardown caused.
		{"ctx then mid-stream error", func(g *streamHandleGuard) { g.requestFreeByCtx(); g.markFailed() }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := newStreamHandleGuard(func() {})
			tc.events(g)
			if got := g.tornDownByCtx(); got != tc.byCtx {
				t.Fatalf("tornDownByCtx = %v, want %v", got, tc.byCtx)
			}
		})
	}
}

// A requester that observes the closing bit must also observe the cause:
// the woken Recv (and any Recv after it) decides from it.
func TestStreamHandleGuard_CauseIsVisibleOnceClosing(t *testing.T) {
	g := newStreamHandleGuard(func() {})
	if !g.enter() {
		t.Fatal("enter() failed on a fresh guard")
	}
	woke := make(chan bool, 1)
	g.wake = func() { woke <- g.tornDownByCtx() }
	g.requestFreeByCtx()
	select {
	case byCtx := <-woke:
		if !byCtx {
			t.Fatal("the wake ran before the ctx cause was recorded")
		}
	default:
		t.Fatal("requestFreeByCtx with an op in flight did not fire wake")
	}
	g.leave()
	if g.enter() || !g.tornDownByCtx() {
		t.Fatal("after teardown: want enter() refused and the ctx cause kept")
	}
}

// The watcher counts as a ctx teardown only when the caller's ctx fired,
// not when the owner's Close / Split stops it by cancelling its private
// child ctx.
func TestSpawnCtxCancelWatcher_RecordsCtxOnlyForTheCallersCtx(t *testing.T) {
	waitWatcher := func(t *testing.T, done chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("ctx-cancel watcher did not exit")
		}
	}

	t.Run("caller ctx", func(t *testing.T) {
		g := newStreamHandleGuard(func() {})
		ctx, cancel := context.WithCancel(context.Background())
		stop, done := spawnCtxCancelWatcher(ctx, g)
		defer stop()
		cancel()
		waitWatcher(t, done)
		if !g.closing() || !g.tornDownByCtx() {
			t.Fatalf("closing = %v, tornDownByCtx = %v; want true, true", g.closing(), g.tornDownByCtx())
		}
	})

	t.Run("owner stop", func(t *testing.T) {
		g := newStreamHandleGuard(func() {})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stop, done := spawnCtxCancelWatcher(ctx, g)
		stop() // what Close / Split do after requesting their own teardown
		waitWatcher(t, done)
		cancel() // the caller's ctx going away later changes nothing
		if g.tornDownByCtx() {
			t.Fatal("the owner stopping the watcher was recorded as a ctx teardown")
		}
	})
}
