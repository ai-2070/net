// SDK audit 2026-10-11: MeshRpc.Close must not deadlock against the ctx
// cancel watcher of an in-flight Call.
//
// The call holds the client's read lock across the blocking cgo call. The
// watcher used to re-take that read lock to fire the cancel — but a queued
// Close (waiting for the write lock) makes Go's RWMutex refuse new readers,
// so the watcher, the call and Close all blocked for good against a server
// that never answers. The cancel now fires against the handle the call
// itself publishes (inflightCancel), with no lock.

package net

import (
	"context"
	"errors"
	"testing"
	"time"
	"unsafe"
)

func TestMeshRpc_CloseThenCancelDoesNotDeadlockAnInflightCall(t *testing.T) {
	a, b, cleanup := meshHandshakePair(t)
	defer cleanup()

	rpcA, err := NewMeshRpc(a)
	if err != nil {
		t.Fatalf("NewMeshRpc(a): %v", err)
	}
	rpcB, err := NewMeshRpc(b)
	if err != nil {
		t.Fatalf("NewMeshRpc(b): %v", err)
	}
	defer rpcB.Close()

	release := make(chan struct{})
	defer close(release)
	serve, err := rpcB.Serve("audit.silent", func(req []byte) ([]byte, error) {
		<-release // a server that never answers while the test runs
		return req, nil
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	defer serve.Close()

	ctx, cancel := context.WithCancel(context.Background()) // no deadline
	defer cancel()
	callDone := make(chan error, 1)
	go func() {
		_, err := rpcA.Call(ctx, b.NodeID(), "audit.silent", []byte("x"))
		callDone <- err
	}()
	time.Sleep(300 * time.Millisecond) // let the call park in native code

	// Queue Close for the write lock FIRST, then cancel: the order that
	// left the watcher unable to take the read lock.
	closeDone := make(chan struct{})
	go func() {
		rpcA.Close()
		close(closeDone)
	}()
	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case err := <-callDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("call returned %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight Call never returned after cancel with Close queued (deadlock)")
	}
	select {
	case <-closeDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Close never returned")
	}
}

func TestInflightCancel_DeliversBeforeAndDuringTheCall(t *testing.T) {
	var fired []uint64
	ic := newInflightCancel(7, func(_ unsafe.Pointer, tok uint64) { fired = append(fired, tok) })

	// Not in flight: remembered, delivered on enter.
	ic.cancel()
	if len(fired) != 0 {
		t.Fatalf("cancel with no call in flight must not fire yet: %v", fired)
	}
	var h int
	ic.enter(unsafe.Pointer(&h))
	if len(fired) != 1 || fired[0] != 7 {
		t.Fatalf("enter after cancel must fire once: %v", fired)
	}
	ic.leave()

	// In flight: fired immediately; after leave, never again.
	ic2 := newInflightCancel(9, func(_ unsafe.Pointer, tok uint64) { fired = append(fired, tok) })
	ic2.enter(unsafe.Pointer(&h))
	ic2.cancel()
	ic2.leave()
	ic2.cancel()
	if len(fired) != 2 || fired[1] != 9 {
		t.Fatalf("in-flight cancel must fire exactly once: %v", fired)
	}
	var nilIC *inflightCancel
	nilIC.enter(unsafe.Pointer(&h)) // nil-safe: no watcher installed
	nilIC.leave()
}

// SDK audit 2026-10-11: the streaming constructors used the
// non-cancellable C exports, so ctx cancel / Close could not wake a Recv
// parked in native code — it stayed blocked until the server's handler
// timeout, holding an OS thread and the call slot, with no CANCEL sent.
func TestMeshRpc_CtxCancelWakesAParkedStreamRecv(t *testing.T) {
	for _, viaClose := range []bool{false, true} {
		name := "ctx-cancel"
		if viaClose {
			name = "close"
		}
		t.Run(name, func(t *testing.T) {
			a, b, cleanup := meshHandshakePair(t)
			defer cleanup()
			rpcA, err := NewMeshRpc(a)
			if err != nil {
				t.Fatalf("NewMeshRpc(a): %v", err)
			}
			defer rpcA.Close()
			rpcB, err := NewMeshRpc(b)
			if err != nil {
				t.Fatalf("NewMeshRpc(b): %v", err)
			}
			defer rpcB.Close()

			release := make(chan struct{})
			defer close(release)
			serve, err := rpcB.ServeStreaming("audit.silent.stream", func(_ []byte, _ *ResponseSinkSend) error {
				<-release // never sends a chunk while the test runs
				return nil
			})
			if err != nil {
				t.Fatalf("ServeStreaming: %v", err)
			}
			defer serve.Close()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stream, err := rpcA.CallStreaming(ctx, b.NodeID(), "audit.silent.stream", []byte("x"), StreamOptions{})
			if err != nil {
				t.Fatalf("CallStreaming: %v", err)
			}
			recvDone := make(chan error, 1)
			go func() {
				_, err := stream.Recv()
				recvDone <- err
			}()
			time.Sleep(300 * time.Millisecond) // let Recv park in native code
			if viaClose {
				stream.Close()
			} else {
				cancel()
			}
			select {
			case err := <-recvDone:
				if err == nil {
					t.Fatal("Recv returned a chunk from a silent server")
				}
				// The caller's own cancel is the caller's ctx error, as on
				// the unary path — never the mesh-side `cancelled` kind, and
				// never a clean end. Close leaves ctx live, so it does not
				// get that error.
				if got := errors.Is(err, context.Canceled); got != !viaClose {
					t.Fatalf("Recv err = %v; is context.Canceled = %v, want %v", err, got, !viaClose)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("parked Recv was not woken by teardown")
			}
			// A Recv after the teardown: a cancelled stream was truncated,
			// so it must not read as ErrStreamDone; a closed one does.
			_, again := stream.Recv()
			if viaClose {
				if !errors.Is(again, ErrStreamDone) {
					t.Fatalf("Recv after Close = %v, want ErrStreamDone", again)
				}
			} else if !errors.Is(again, context.Canceled) {
				t.Fatalf("Recv after ctx cancel = %v, want context.Canceled", again)
			}
			if viaClose {
				// The ctx going away after the Close did not truncate the
				// stream; Close did. Recv must not start blaming the ctx
				// (code review on PR #1585).
				cancel()
				if _, late := stream.Recv(); !errors.Is(late, ErrStreamDone) {
					t.Fatalf("Recv after Close and a later ctx cancel = %v, want ErrStreamDone", late)
				}
			}
			stream.Close()
		})
	}
}

// Code review on PR #1585: a stream that ended cleanly was delivered in
// full. A ctx cancelled afterwards (the usual `defer cancel()` ordering, or
// a deadline passing while the caller still holds the stream) tears the
// handle down through the watcher, but Recv must keep reporting the clean
// end, not context.Canceled.
func TestMeshRpc_StreamRecvAfterCleanEndIgnoresALaterCtxCancel(t *testing.T) {
	a, b, cleanup := meshHandshakePair(t)
	defer cleanup()
	rpcA, err := NewMeshRpc(a)
	if err != nil {
		t.Fatalf("NewMeshRpc(a): %v", err)
	}
	defer rpcA.Close()
	rpcB, err := NewMeshRpc(b)
	if err != nil {
		t.Fatalf("NewMeshRpc(b): %v", err)
	}
	defer rpcB.Close()

	serve, err := rpcB.ServeStreaming("audit.one.chunk", func(req []byte, sink *ResponseSinkSend) error {
		return sink.Send(req)
	})
	if err != nil {
		t.Fatalf("ServeStreaming: %v", err)
	}
	defer serve.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := rpcA.CallStreaming(ctx, b.NodeID(), "audit.one.chunk", []byte("x"), StreamOptions{})
	if err != nil {
		t.Fatalf("CallStreaming: %v", err)
	}
	defer stream.Close()
	chunk, err := stream.Recv()
	if err != nil || string(chunk) != "x" {
		t.Fatalf("first Recv = %q, %v; want \"x\", nil", chunk, err)
	}
	if _, err := stream.Recv(); !errors.Is(err, ErrStreamDone) {
		t.Fatalf("Recv at the end = %v, want ErrStreamDone", err)
	}

	cancel()
	// Let the watcher finish its teardown, so the next Recv meets a
	// closed guard (the path that used to consult ctx.Err()).
	select {
	case <-stream.watcherDone:
	case <-time.After(10 * time.Second):
		t.Fatal("ctx-cancel watcher did not run")
	}
	if _, err := stream.Recv(); !errors.Is(err, ErrStreamDone) {
		t.Fatalf("Recv after the clean end and a later ctx cancel = %v, want ErrStreamDone", err)
	}
}

// SDK audit 2026-10-11: a goroutine a server handler spawned could still be
// parked in native `next` (or past the old "invalidated" check) when the
// handler returned, and Rust frees the handle the moment the trampoline
// returns — the next chunk, END or CANCEL then wrote through freed memory.
// The trampoline now retires the wrapper: the parked Recv is woken with
// ErrStreamDone and waited for before control goes back to Rust.
func TestServerStream_ParkedRecvIsRetiredBeforeTheHandleIsFreed(t *testing.T) {
	a, b, cleanup := meshHandshakePair(t)
	defer cleanup()
	rpcA, err := NewMeshRpc(a)
	if err != nil {
		t.Fatalf("NewMeshRpc(a): %v", err)
	}
	defer rpcA.Close()
	rpcB, err := NewMeshRpc(b)
	if err != nil {
		t.Fatalf("NewMeshRpc(b): %v", err)
	}
	defer rpcB.Close()

	parked := make(chan struct{})
	reader := make(chan error, 1)
	serve, err := rpcB.ServeDuplex("audit.escaping.reader", func(stream *RequestStreamRecv, _ *ResponseSinkSend) error {
		go func() {
			close(parked)
			for { // drain the opening chunk, then park on the next
				if _, err := stream.Recv(); err != nil {
					reader <- err
					return
				}
			}
		}()
		<-parked
		time.Sleep(100 * time.Millisecond) // let the goroutine reach native next
		return nil                         // returns while the reader is parked
	})
	if err != nil {
		t.Fatalf("ServeDuplex: %v", err)
	}
	defer serve.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	call, err := rpcA.CallDuplex(ctx, b.NodeID(), "audit.escaping.reader", DuplexOptions{})
	if err != nil {
		t.Fatalf("CallDuplex: %v", err)
	}
	defer call.Close()
	if err := call.Send([]byte("open")); err != nil {
		t.Fatalf("first Send: %v", err)
	}

	select {
	case err := <-reader:
		if !errors.Is(err, ErrStreamDone) {
			t.Fatalf("escaped Recv returned %v, want ErrStreamDone", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a Recv parked past its handler's return was not retired")
	}
	// Traffic after the handler returned must not touch a freed handle.
	_ = call.Send([]byte("late"))
	_ = call.FinishSending()
	time.Sleep(200 * time.Millisecond)
}

func TestServerHandleGate_RetireWaitsForInflightOps(t *testing.T) {
	var g serverHandleGate
	if !g.enter() {
		t.Fatal("enter on a fresh gate")
	}
	woken := make(chan struct{})
	done := make(chan struct{})
	go func() {
		g.retire(func() { close(woken) })
		close(done)
	}()
	<-woken
	select {
	case <-done:
		t.Fatal("retire returned while an op was still in flight")
	case <-time.After(50 * time.Millisecond):
	}
	g.leave()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("retire did not return after the op left")
	}
	if g.enter() {
		t.Fatal("enter after retire must refuse")
	}
}

// SDK audit 2026-10-11: Split while a Recv was parked on the same call
// blocked until that Recv returned — forever, on a quiet stream. It now
// refuses at once and leaves the call usable.
func TestDuplexSplitDoesNotParkBehindRecv(t *testing.T) {
	a, b, cleanup := meshHandshakePair(t)
	defer cleanup()
	rpcA, err := NewMeshRpc(a)
	if err != nil {
		t.Fatalf("NewMeshRpc(a): %v", err)
	}
	defer rpcA.Close()
	rpcB, err := NewMeshRpc(b)
	if err != nil {
		t.Fatalf("NewMeshRpc(b): %v", err)
	}
	defer rpcB.Close()

	release := make(chan struct{})
	serve, err := rpcB.ServeDuplex("audit.split.quiet", func(_ *RequestStreamRecv, _ *ResponseSinkSend) error {
		<-release // never answers while the test runs
		return nil
	})
	if err != nil {
		t.Fatalf("ServeDuplex: %v", err)
	}
	defer serve.Close()
	defer close(release)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	call, err := rpcA.CallDuplex(ctx, b.NodeID(), "audit.split.quiet", DuplexOptions{})
	if err != nil {
		t.Fatalf("CallDuplex: %v", err)
	}
	defer call.Close()

	recvDone := make(chan error, 1)
	readerEntered := make(chan struct{})
	go func() {
		close(readerEntered)
		_, err := call.Recv()
		recvDone <- err
	}()
	// Synchronize on the reader rather than sleeping: a sleep does not
	// establish the Recv is in flight, and a Split that ran first would
	// succeed and fail this test for the wrong reason. recvActive is the
	// exact counter Split consults.
	<-readerEntered
	waitUntil := time.Now().Add(5 * time.Second)
	for call.recvActive.Load() == 0 {
		if time.Now().After(waitUntil) {
			t.Fatal("Recv never registered itself as in flight")
		}
		select {
		case err := <-recvDone:
			t.Fatalf("Recv on a quiet stream returned before Split: %v", err)
		default:
		}
		time.Sleep(time.Millisecond)
	}

	split := make(chan error, 1)
	go func() {
		_, _, err := call.Split()
		split <- err
	}()
	select {
	case err := <-split:
		if !errors.Is(err, ErrSplitWhileReceiving) {
			t.Fatalf("Split with a parked Recv returned %v, want ErrSplitWhileReceiving", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Split parked behind an in-flight Recv")
	}
	// The call is still usable: Close wakes the parked Recv.
	call.Close()
	select {
	case <-recvDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not wake the parked Recv")
	}
}

// Code review 2026-10-11 GO-1: Split ran requestFree while its own
// enter() was counted in flight, so the guard always fired the wake —
// a substrate cancel of the call the split halves had just taken over.
// Every DuplexStream.Recv then saw a cancellation instead of the reply.
func TestDuplexSplitHalvesStillCarryTheCall(t *testing.T) {
	a, b, cleanup := meshHandshakePair(t)
	defer cleanup()
	rpcA, err := NewMeshRpc(a)
	if err != nil {
		t.Fatalf("NewMeshRpc(a): %v", err)
	}
	defer rpcA.Close()
	rpcB, err := NewMeshRpc(b)
	if err != nil {
		t.Fatalf("NewMeshRpc(b): %v", err)
	}
	defer rpcB.Close()

	serve, err := rpcB.ServeDuplex("audit.split.echo", func(in *RequestStreamRecv, out *ResponseSinkSend) error {
		for {
			msg, err := in.Recv()
			if err != nil {
				return nil
			}
			if err := out.Send(msg); err != nil {
				return err
			}
		}
	})
	if err != nil {
		t.Fatalf("ServeDuplex: %v", err)
	}
	defer serve.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	call, err := rpcA.CallDuplex(ctx, b.NodeID(), "audit.split.echo", DuplexOptions{})
	if err != nil {
		t.Fatalf("CallDuplex: %v", err)
	}
	sink, stream, err := call.Split()
	if err != nil {
		t.Fatalf("Split: %v", err)
	}
	defer sink.Close()
	defer stream.Close()

	for i := 0; i < 3; i++ {
		want := []byte{'p', 'i', 'n', 'g', byte('0' + i)}
		if err := sink.Send(want); err != nil {
			t.Fatalf("sink.Send #%d: %v", i, err)
		}
		got, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv #%d after Split: %v (the split cancelled its own call)", i, err)
		}
		if string(got) != string(want) {
			t.Fatalf("stream.Recv #%d = %q, want %q", i, got, want)
		}
	}
	if err := sink.Finish(); err != nil {
		t.Fatalf("sink.Finish: %v", err)
	}
	if _, err := stream.Recv(); !errors.Is(err, ErrStreamDone) {
		t.Fatalf("Recv after Finish = %v, want ErrStreamDone", err)
	}
}

// Bug audit 2026-11-14 GRPC-02: a stream's wake hook fired its cancel token
// through the parent MeshRpc's current handle, taken with TryRLock. Once
// the parent was closed the handle was nil and the wake did nothing, so a
// Recv parked in native code stayed parked after Close or a ctx cancel.
func TestMeshRpc_StreamTeardownWakesARecvAfterItsMeshRpcCloses(t *testing.T) {
	for _, viaClose := range []bool{false, true} {
		name := "ctx-cancel"
		if viaClose {
			name = "close"
		}
		t.Run(name, func(t *testing.T) {
			a, b, cleanup := meshHandshakePair(t)
			defer cleanup()
			rpcA, err := NewMeshRpc(a)
			if err != nil {
				t.Fatalf("NewMeshRpc(a): %v", err)
			}
			defer rpcA.Close()
			rpcB, err := NewMeshRpc(b)
			if err != nil {
				t.Fatalf("NewMeshRpc(b): %v", err)
			}
			defer rpcB.Close()

			release := make(chan struct{})
			defer close(release)
			serve, err := rpcB.ServeStreaming("audit.parent.stream", func(_ []byte, _ *ResponseSinkSend) error {
				<-release
				return nil
			})
			if err != nil {
				t.Fatalf("ServeStreaming: %v", err)
			}
			defer serve.Close()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stream, err := rpcA.CallStreaming(ctx, b.NodeID(), "audit.parent.stream", []byte("x"), StreamOptions{})
			if err != nil {
				t.Fatalf("CallStreaming: %v", err)
			}
			recvDone := make(chan error, 1)
			go func() {
				_, err := stream.Recv()
				recvDone <- err
			}()
			time.Sleep(300 * time.Millisecond) // let Recv park in native code
			rpcA.Close()                       // the parent goes first
			if viaClose {
				stream.Close()
			} else {
				cancel()
			}
			select {
			case err := <-recvDone:
				if err == nil {
					t.Fatal("Recv returned a chunk from a silent server")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("parked Recv was not woken after its MeshRpc closed")
			}
		})
	}
}

// Bug audit 2026-11-14 GRPC-01: Split stopped the call's ctx watcher and gave
// the halves no wake, so neither a ctx cancel after Split nor closing both
// halves reached a Recv parked on the stream half.
func TestMeshRpc_SplitHalvesKeepCtxCancelAndTeardownWakes(t *testing.T) {
	for _, viaClose := range []bool{false, true} {
		name := "ctx-cancel"
		if viaClose {
			name = "close-both-halves"
		}
		t.Run(name, func(t *testing.T) {
			a, b, cleanup := meshHandshakePair(t)
			defer cleanup()
			rpcA, err := NewMeshRpc(a)
			if err != nil {
				t.Fatalf("NewMeshRpc(a): %v", err)
			}
			defer rpcA.Close()
			rpcB, err := NewMeshRpc(b)
			if err != nil {
				t.Fatalf("NewMeshRpc(b): %v", err)
			}
			defer rpcB.Close()

			release := make(chan struct{})
			defer close(release)
			serve, err := rpcB.ServeDuplex("audit.split.silent", func(_ *RequestStreamRecv, _ *ResponseSinkSend) error {
				<-release // reads nothing, answers nothing while the test runs
				return nil
			})
			if err != nil {
				t.Fatalf("ServeDuplex: %v", err)
			}
			defer serve.Close()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			call, err := rpcA.CallDuplex(ctx, b.NodeID(), "audit.split.silent", DuplexOptions{})
			if err != nil {
				t.Fatalf("CallDuplex: %v", err)
			}
			if err := call.Send([]byte("open")); err != nil {
				t.Fatalf("Send: %v", err)
			}
			sink, stream, err := call.Split()
			if err != nil {
				t.Fatalf("Split: %v", err)
			}
			recvDone := make(chan error, 1)
			go func() {
				_, err := stream.Recv()
				recvDone <- err
			}()
			time.Sleep(300 * time.Millisecond) // let Recv park in native code
			if viaClose {
				sink.Close()
				stream.Close()
			} else {
				cancel()
			}
			select {
			case err := <-recvDone:
				if err == nil {
					t.Fatal("Recv returned a chunk from a silent server")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("a Recv parked on a split stream half was not woken")
			}
			if !viaClose {
				// A ctx cancel tears both halves down.
				if err := sink.Send([]byte("late")); err == nil {
					t.Fatal("Send on a split sink after its ctx was cancelled succeeded")
				}
				sink.Close()
				stream.Close()
			}
		})
	}
}
