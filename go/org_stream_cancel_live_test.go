// Code review on PR #1585: an org stream could not wake a Recv parked in
// native code. OrgClient.CallStreaming reserved a cancel token only for
// the construction and gave the handle's guard no wake hook, so Close and
// a ctx cancel marked the stream closing but left Recv blocked until the
// protected call's deadline (300 s by default). The token now lives for the
// whole call and the guard fires it on teardown, as the plain nRPC streams
// do (TestMeshRpc_CtxCancelWakesAParkedStreamRecv).
//
// Rides org_test.go's live scenario (setupGrantedLive), so like its
// siblings it is gated on RUN_INTEGRATION_TESTS=1 and mints the scenario
// with `cargo run`.

package net

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestLiveOrgStreamTeardownWakesAParkedRecv(t *testing.T) {
	skipIfNotEnabled(t)
	p := setupGrantedLive(t)

	release := make(chan struct{})
	defer close(release)
	serve, err := ServeOrgStreamingBytes(p.provider, p.service, OrgAccessGranted,
		func(c OrgCaller, _ []byte, _ *ResponseSinkSend) error {
			p.facts.record(c)
			<-release // never sends a chunk while the test runs
			return nil
		})
	if err != nil {
		t.Fatalf("ServeOrgStreamingBytes: %v", err)
	}
	defer serve.Close()

	for _, viaClose := range []bool{false, true} {
		name := "ctx-cancel"
		if viaClose {
			name = "close"
		}
		t.Run(name, func(t *testing.T) {
			// No deadline: the only thing that may end this Recv is the
			// teardown under test.
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var stream *RpcStream
			convergeOrgCall(t, 60*time.Second, func() error {
				var err error
				stream, err = p.client.CallStreaming(ctx, p.service, []byte("x"))
				return err
			})
			defer stream.Close()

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
					t.Fatal("Recv returned a chunk from a silent provider")
				}
				if got := errors.Is(err, context.Canceled); got != !viaClose {
					t.Fatalf("Recv err = %v; is context.Canceled = %v, want %v", err, got, !viaClose)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("parked org stream Recv was not woken by teardown")
			}

			_, again := stream.Recv()
			if viaClose {
				if !errors.Is(again, ErrStreamDone) {
					t.Fatalf("Recv after Close = %v, want ErrStreamDone", again)
				}
				// A ctx cancelled after the Close changes nothing.
				cancel()
				if _, late := stream.Recv(); !errors.Is(late, ErrStreamDone) {
					t.Fatalf("Recv after Close and a later ctx cancel = %v, want ErrStreamDone", late)
				}
			} else if !errors.Is(again, context.Canceled) {
				t.Fatalf("Recv after ctx cancel = %v, want context.Canceled", again)
			}
		})
	}
}

// Code review on PR #1599: OrgClient.Close put off freeing the native
// client until every stream it opened let go of its cancel lease. Freeing
// the client is what releases its consumer-audience lease, so a stream left
// open kept the node's ingest authority for the client's grants alive past
// Close, until a finalizer happened to run. The streams now lease a
// canceller of their own, and Close frees the client at once.
func TestLiveOrgClientCloseFreesTheClientWhileAStreamIsOpen(t *testing.T) {
	skipIfNotEnabled(t)
	p := setupGrantedLive(t)

	release := make(chan struct{})
	defer close(release)
	serve, err := ServeOrgStreamingBytes(p.provider, p.service, OrgAccessGranted,
		func(c OrgCaller, _ []byte, _ *ResponseSinkSend) error {
			p.facts.record(c)
			<-release // never sends a chunk while the test runs
			return nil
		})
	if err != nil {
		t.Fatalf("ServeOrgStreamingBytes: %v", err)
	}
	defer serve.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stream *RpcStream
	convergeOrgCall(t, 60*time.Second, func() error {
		var err error
		stream, err = p.client.CallStreaming(ctx, p.service, []byte("x"))
		return err
	})
	defer stream.Close()

	recvDone := make(chan error, 1)
	go func() {
		_, err := stream.Recv()
		recvDone <- err
	}()
	time.Sleep(300 * time.Millisecond) // let Recv park in native code

	var freed atomic.Bool
	orgClientFreedHook = func() { freed.Store(true) }
	defer func() { orgClientFreedHook = nil }()
	p.client.Close()
	if !freed.Load() {
		t.Fatal("OrgClient.Close left the native client (and its consumer-audience lease) alive while a stream it opened was open")
	}

	// The stream outlives its client and can still wake its parked Recv.
	stream.Close()
	select {
	case err := <-recvDone:
		if err == nil {
			t.Fatal("Recv returned a chunk from a silent provider")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("parked org stream Recv was not woken by Close after its client closed")
	}
}
